//! OpenAI 兼容的本地 HTTP 网关：鉴权、路由、并发上限，把请求交给对应模型的 Provider。

mod chat;
mod stop;
mod stream;

use std::{
    borrow::Cow,
    collections::BTreeMap,
    convert::Infallible,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use http_body_util::{BodyExt, Full, LengthLimitError, Limited, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{
        ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
        ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, AUTHORIZATION,
        CACHE_CONTROL, CONTENT_TYPE, HeaderName, HeaderValue, ORIGIN, VARY,
    },
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet};

use self::{chat::ChatRequest, stream::Generation};
use crate::provider::{Provider, ProviderError};

const MAX_BODY: usize = 2 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 128;
pub const MAX_GENERATIONS: usize = 8;
const BODY_TIMEOUT: Duration = Duration::from_secs(15);
/// 整次生成的兜底上限；卡住的上游由传输层的 120 秒无数据超时先切断，长推理不会被这里截断。
const GENERATION_TIMEOUT: Duration = Duration::from_secs(30 * 60);

type Body = UnsyncBoxBody<Bytes, Infallible>;
type HttpResponse = Response<Body>;

pub struct Gateway {
    key_hash: [u8; 32],
    models: BTreeMap<String, Arc<dyn Provider>>,
    generations: Arc<Semaphore>,
}

impl Gateway {
    /// `selected` 为 `Some` 时只暴露该模型。
    pub fn new(
        key: &str,
        providers: Vec<Arc<dyn Provider>>,
        selected: Option<&str>,
    ) -> Result<Self, String> {
        let mut models = BTreeMap::new();
        for provider in providers {
            for model in provider.models() {
                if selected.is_none_or(|selected| selected == model) {
                    models.insert(model.to_owned(), provider.clone());
                }
            }
        }
        if models.is_empty() {
            return Err("No model matches --model.".into());
        }
        Ok(Self {
            key_hash: Sha256::digest(key.as_bytes()).into(),
            models,
            generations: Arc::new(Semaphore::new(MAX_GENERATIONS)),
        })
    }
}

pub async fn run(bind: SocketAddr, gateway: Gateway) -> Result<(), String> {
    let listener = TcpListener::bind(bind)
        .await
        .map_err(|error| format!("Cannot listen on {bind}: {error}"))?;
    let bound = listener.local_addr().map_err(|error| error.to_string())?;
    println!("modelgate listening on http://{bound}");
    serve(listener, Arc::new(gateway))
        .await
        .map_err(|error| error.to_string())
}

async fn serve(listener: TcpListener, gateway: Arc<Gateway>) -> std::io::Result<()> {
    let mut connections = JoinSet::new();
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut shutdown => {
                for provider in gateway.models.values() {
                    provider.shutdown().await;
                }
                return result;
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            stream = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                // 单次 accept 失败（如 EMFILE、ECONNABORTED）不能拖垮整个网关。
                let stream = match stream {
                    Ok((stream, _)) => stream,
                    Err(error) => {
                        eprintln!("modelgate accept failed: {error}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let gateway = gateway.clone();
                connections.spawn(async move {
                    let service = service_fn(move |request| {
                        let gateway = gateway.clone();
                        async move { Ok::<_, Infallible>(gateway.handle(request).await) }
                    });
                    let _ = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(BODY_TIMEOUT)
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        }
    }
}

impl Gateway {
    async fn handle(&self, request: Request<Incoming>) -> HttpResponse {
        let has_origin = request.headers().contains_key(ORIGIN);
        let result = if has_origin
            && request.method() == Method::OPTIONS
            && request
                .headers()
                .contains_key(ACCESS_CONTROL_REQUEST_METHOD)
        {
            preflight(&request)
        } else {
            self.route(request).await
        };
        let mut response = match result {
            Ok(response) => response,
            Err(error) => json_response(error.status, error.json()),
        };
        if has_origin {
            response
                .headers_mut()
                .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
        }
        response
    }

    async fn route(&self, request: Request<Incoming>) -> Result<HttpResponse, ApiError> {
        let mut auth = request.headers().get_all(AUTHORIZATION).iter();
        let authorized = auth
            .next()
            .is_some_and(|header| matches_key(header.as_bytes(), &self.key_hash));
        if !authorized || auth.next().is_some() {
            return Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "A valid gateway Bearer key is required.",
            ));
        }
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/v1/models") => {
                let models: Vec<_> = self
                    .models
                    .iter()
                    .map(|(id, provider)| {
                        json!({"id":id,"object":"model","created":0,"owned_by":provider.owner()})
                    })
                    .collect();
                Ok(json_response(
                    StatusCode::OK,
                    json!({"object":"list","data":models}),
                ))
            }
            (&Method::POST, "/v1/chat/completions") => self.complete(request).await,
            (_, "/v1/models" | "/v1/chat/completions") => Err(ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "The method is not valid for this endpoint.",
            )),
            _ => Err(ApiError::new(
                StatusCode::NOT_FOUND,
                "not_found",
                "Unknown gateway endpoint.",
            )),
        }
    }

    async fn complete(&self, request: Request<Incoming>) -> Result<HttpResponse, ApiError> {
        let body = tokio::time::timeout(
            BODY_TIMEOUT,
            Limited::new(request.into_body(), MAX_BODY).collect(),
        )
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "Reading the request timed out.",
            )
        })?
        .map_err(|error| {
            if error.is::<LengthLimitError>() {
                ApiError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request_too_large",
                    "The request exceeds 2 MiB.",
                )
            } else {
                ApiError::bad_request("Could not read the request body.")
            }
        })?
        .to_bytes();
        // serde 的类型错误只描述客户端自己的输入，原样带回，方便定位是哪个字段。
        let request: ChatRequest = serde_json::from_slice(&body).map_err(|error| {
            if error.is_data() {
                ApiError::bad_request(format!("Invalid Chat Completions request: {error}"))
            } else {
                ApiError::bad_request("Expected a Chat Completions JSON request.")
            }
        })?;

        let model = request.model.clone();
        let provider = self.models.get(&model).cloned().ok_or(ApiError::new(
            StatusCode::NOT_FOUND,
            "model_not_found",
            "The requested model is not exposed by this gateway.",
        ))?;
        let request = request.prepare()?;
        let streaming = request.stream;
        let include_usage = request.include_usage;
        let permit = self.generations.clone().try_acquire_owned().map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_exceeded",
                "The gateway is at its concurrent request limit.",
            )
        })?;
        let generation = Generation::new(provider, request, permit, GENERATION_TIMEOUT);
        let metadata = Completion {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            model,
        };
        if streaming {
            return stream::response(generation, metadata, include_usage).await;
        }
        let output = generation.finish().await?;
        Ok(json_response(
            StatusCode::OK,
            json!({
                "id":metadata.id, "object":"chat.completion", "created":metadata.created,
                "model":metadata.model,
                "choices":[{"index":0,"message":output.message(),"finish_reason":output.finish,"logprobs":null}],
                "usage":output.usage,
            }),
        ))
    }
}

fn preflight(request: &Request<Incoming>) -> Result<HttpResponse, ApiError> {
    let method = match request.uri().path() {
        "/v1/models" => "GET",
        "/v1/chat/completions" => "POST",
        _ => {
            return Err(ApiError::new(
                StatusCode::NOT_FOUND,
                "not_found",
                "Unknown gateway endpoint.",
            ));
        }
    };
    if request.headers()[ACCESS_CONTROL_REQUEST_METHOD].as_bytes() != method.as_bytes() {
        return Err(ApiError::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "The method is not valid for this endpoint.",
        ));
    }
    let mut response = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header(ACCESS_CONTROL_ALLOW_METHODS, method)
        .header(
            VARY,
            "Access-Control-Request-Method, Access-Control-Request-Headers",
        );
    if let Some(headers) = request.headers().get(ACCESS_CONTROL_REQUEST_HEADERS) {
        let valid = headers.to_str().is_ok_and(|value| {
            value
                .split(',')
                .all(|name| HeaderName::from_bytes(name.trim().as_bytes()).is_ok())
        });
        if !valid {
            return Err(ApiError::bad_request("Invalid CORS request header names."));
        }
        response = response.header(ACCESS_CONTROL_ALLOW_HEADERS, headers);
    }
    Ok(response
        .body(Full::new(Bytes::new()).boxed_unsync())
        .expect("validated response headers"))
}

fn matches_key(header: &[u8], key_hash: &[u8; 32]) -> bool {
    let Some((scheme, value)) = header.split_at_checked(7) else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case(b"bearer ") {
        return false;
    }
    let digest: [u8; 32] = Sha256::digest(value).into();
    bool::from(digest.ct_eq(key_hash))
}

struct Completion {
    id: String,
    created: u64,
    model: String,
}

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: Cow<'static, str>,
    param: Option<&'static str>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            param: None,
        }
    }

    fn bad_request(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    /// 指明出错字段的 400，对应 OpenAI 错误体里的 `param`。
    fn invalid(param: &'static str, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            param: Some(param),
            ..Self::bad_request(message)
        }
    }

    fn incomplete() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "upstream_error",
            "The upstream generation did not complete.",
        )
    }

    fn timed_out() -> Self {
        Self::new(
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            "The upstream generation timed out.",
        )
    }

    fn from_provider(error: ProviderError) -> Self {
        match error {
            ProviderError::Unsupported(message) => Self::bad_request(message),
            ProviderError::ModelUnavailable => Self::new(
                StatusCode::NOT_FOUND,
                "model_not_found",
                "The requested model is unavailable for this account. Choose a model from /v1/models.",
            ),
            ProviderError::AuthenticationRequired => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "subscription_authentication_required",
                "Sign in again on the gateway host.",
            ),
            ProviderError::AccessDenied => Self::new(
                StatusCode::FORBIDDEN,
                "subscription_access_denied",
                "The account cannot access this model.",
            ),
            ProviderError::LimitReached => Self::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_exceeded",
                "The upstream account has reached a limit.",
            ),
            ProviderError::Timeout => Self::timed_out(),
            ProviderError::Upstream => Self::incomplete(),
        }
    }

    fn json(&self) -> Value {
        let kind = if self.status == StatusCode::TOO_MANY_REQUESTS {
            "rate_limit_error"
        } else if self.status.is_client_error() {
            "invalid_request_error"
        } else {
            "server_error"
        };
        json!({"error":{"message":self.message,"type":kind,"param":self.param,"code":self.code}})
    }
}

fn json_response(status: StatusCode, value: Value) -> HttpResponse {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .header(CACHE_CONTROL, "no-store")
        .body(Full::new(Bytes::from(value.to_string())).boxed_unsync())
        .expect("fixed response headers")
}
