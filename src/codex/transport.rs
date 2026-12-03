//! Codex Responses 传输：优先 WebSocket（连接池复用，省掉每次 TLS 与升级），早期失败回退 HTTP SSE。

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpStream, sync::mpsc::UnboundedSender};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{self, Message, client::IntoClientRequest, http::HeaderValue},
};
use tokio_util::sync::CancellationToken;

use super::{auth::Credentials, auth::ORIGINATOR, events::Accumulator, events::classify};
use crate::provider::{Output, ProviderError};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
const POOL_IDLE: Duration = Duration::from_secs(5 * 60);
const POOL_AGE: Duration = Duration::from_secs(55 * 60);
const WEBSOCKET_BACKOFF: Duration = Duration::from_secs(5 * 60);
const MAX_EVENT_BYTES: usize = 8 * 1024 * 1024;
const MAX_STREAM_BYTES: usize = 64 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 16 * 1024;
const USER_AGENT: &str = concat!("modelgate/", env!("CARGO_PKG_VERSION"));

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Pooled {
    socket: Socket,
    account_id: String,
    token: [u8; 32],
    created: Instant,
    last_used: Instant,
}

/// 失败发生在哪一步，决定能否重发：请求一旦被服务端收下（收到任何一帧），就绝不重发。
#[derive(Clone, Copy, PartialEq)]
enum Stage {
    /// 建连或升级失败，请求还没发出：可以回退 SSE。
    Connect,
    /// 请求已写出，但连接在任何一帧到达前就断了：只允许池里的旧连接换新连接重试一次。
    NoReply,
    Final,
}

struct Failure {
    error: ProviderError,
    stage: Stage,
}

impl Failure {
    fn connect() -> Self {
        Self {
            error: ProviderError::Upstream,
            stage: Stage::Connect,
        }
    }

    fn no_reply() -> Self {
        Self {
            error: ProviderError::Upstream,
            stage: Stage::NoReply,
        }
    }

    fn upstream(error: ProviderError) -> Self {
        Self {
            error,
            stage: Stage::Final,
        }
    }
}

pub(super) struct Transport {
    endpoint: Url,
    http: reqwest::Client,
    websocket: bool,
    websocket_paused_until: Mutex<Option<Instant>>,
    pool: Mutex<Vec<Pooled>>,
    pool_limit: usize,
}

impl Transport {
    pub fn new(endpoint: Url, pool_limit: usize) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(IDLE_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("static HTTP client configuration");
        // WebSocket 直连不走代理；配置了代理时只用 SSE（reqwest 会走代理）。
        let proxied = ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
            .iter()
            .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
        Self {
            endpoint,
            http,
            websocket: !proxied,
            websocket_paused_until: Mutex::new(None),
            pool: Mutex::new(Vec::new()),
            pool_limit,
        }
    }

    pub async fn complete(
        &self,
        body: &Value,
        credentials: &Credentials,
        text: &UnboundedSender<String>,
        cancel: &CancellationToken,
    ) -> Result<Output, ProviderError> {
        if self.websocket_allowed() {
            match self.websocket(body, credentials, text, cancel).await {
                Ok(output) => return Ok(output),
                Err(failure) if failure.stage == Stage::Connect && !cancel.is_cancelled() => {}
                Err(failure) => return Err(failure.error),
            }
        }
        self.sse(body, credentials, text, cancel)
            .await
            .map_err(|failure| failure.error)
    }

    fn websocket_allowed(&self) -> bool {
        self.websocket
            && self
                .websocket_paused_until
                .lock()
                .unwrap()
                .is_none_or(|until| Instant::now() >= until)
    }

    async fn websocket(
        &self,
        body: &Value,
        credentials: &Credentials,
        text: &UnboundedSender<String>,
        cancel: &CancellationToken,
    ) -> Result<Output, Failure> {
        let token: [u8; 32] = Sha256::digest(credentials.access_token.as_bytes()).into();
        let account_id = credentials.account_id.clone();
        let pooled = self.take(&account_id, &token);
        let reused = pooled.is_some();
        let mut entry = match pooled {
            Some(entry) => entry,
            None => self.open(credentials, &token, cancel).await?,
        };
        let mut result = exchange(&mut entry.socket, body, text, cancel).await;
        // 池里的旧连接可能已被服务端关掉：一帧都没收到才换新连接重试，且只试一次。
        if reused
            && matches!(&result, Err(failure) if failure.stage == Stage::NoReply)
            && !cancel.is_cancelled()
        {
            // 请求已在旧连接上写出过：新连接建不起来也不能再回退 SSE 重发。
            entry = self
                .open(credentials, &token, cancel)
                .await
                .map_err(|failure| Failure::upstream(failure.error))?;
            result = exchange(&mut entry.socket, body, text, cancel).await;
        }
        match result {
            Ok(output) => {
                entry.last_used = Instant::now();
                self.give_back(entry);
                Ok(output)
            }
            Err(failure) => Err(Failure::upstream(failure.error)),
        }
    }

    async fn open(
        &self,
        credentials: &Credentials,
        token: &[u8; 32],
        cancel: &CancellationToken,
    ) -> Result<Pooled, Failure> {
        let created = Instant::now();
        let socket = self.connect(credentials, cancel).await?;
        Ok(Pooled {
            socket,
            account_id: credentials.account_id.clone(),
            token: *token,
            created,
            last_used: Instant::now(),
        })
    }

    /// 取一条同账号同令牌的空闲连接；还有残留帧（上一次响应的尾巴、服务端的关闭通知）的连接直接丢弃。
    fn take(&self, account_id: &str, token: &[u8; 32]) -> Option<Pooled> {
        let mut pool = self.pool.lock().unwrap();
        let now = Instant::now();
        pool.retain(|entry| {
            now.duration_since(entry.created) < POOL_AGE
                && now.duration_since(entry.last_used) < POOL_IDLE
        });
        while let Some(index) = pool
            .iter()
            .rposition(|entry| entry.account_id == account_id && &entry.token == token)
        {
            let mut entry = pool.swap_remove(index);
            if idle_and_open(&mut entry.socket) {
                return Some(entry);
            }
        }
        None
    }

    fn give_back(&self, entry: Pooled) {
        let mut pool = self.pool.lock().unwrap();
        if pool.len() < self.pool_limit {
            pool.push(entry);
        }
    }

    async fn connect(
        &self,
        credentials: &Credentials,
        cancel: &CancellationToken,
    ) -> Result<Socket, Failure> {
        let mut url = self.endpoint.clone();
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|()| Failure::upstream(ProviderError::Upstream))?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| Failure::upstream(ProviderError::Upstream))?;
        let headers = request.headers_mut();
        let mut bearer = HeaderValue::from_str(&format!("Bearer {}", credentials.access_token))
            .map_err(|_| Failure::upstream(ProviderError::AuthenticationRequired))?;
        bearer.set_sensitive(true);
        headers.insert("authorization", bearer);
        headers.insert(
            "chatgpt-account-id",
            HeaderValue::from_str(&credentials.account_id)
                .map_err(|_| Failure::upstream(ProviderError::AuthenticationRequired))?,
        );
        headers.insert("originator", HeaderValue::from_static(ORIGINATOR));
        headers.insert(
            "OpenAI-Beta",
            HeaderValue::from_static("responses_websockets=2026-02-06"),
        );
        headers.insert("user-agent", HeaderValue::from_static(USER_AGENT));
        let connected = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(Failure::upstream(ProviderError::Upstream)),
            result = tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(request)) => result,
        };
        match connected {
            Ok(Ok((socket, _))) => Ok(socket),
            Ok(Err(tungstenite::Error::Http(response))) => {
                let status = response.status().as_u16();
                let body = response.body().as_deref().unwrap_or_default();
                // 服务端不支持 WebSocket 时退回 SSE，其它拒绝按普通上游错误处理。
                if body.is_empty() && matches!(status, 400 | 404 | 405 | 426 | 501) {
                    self.pause_websocket();
                    return Err(Failure::connect());
                }
                let body = serde_json::from_slice::<Value>(body).ok();
                Err(Failure::upstream(classify(status, body.as_ref())))
            }
            Ok(Err(_)) | Err(_) => {
                self.pause_websocket();
                Err(Failure::connect())
            }
        }
    }

    fn pause_websocket(&self) {
        *self.websocket_paused_until.lock().unwrap() = Some(Instant::now() + WEBSOCKET_BACKOFF);
    }

    async fn sse(
        &self,
        body: &Value,
        credentials: &Credentials,
        text: &UnboundedSender<String>,
        cancel: &CancellationToken,
    ) -> Result<Output, Failure> {
        let mut bearer =
            reqwest::header::HeaderValue::from_str(&format!("Bearer {}", credentials.access_token))
                .map_err(|_| Failure::upstream(ProviderError::AuthenticationRequired))?;
        bearer.set_sensitive(true);
        let request = self
            .http
            .post(self.endpoint.clone())
            .header(reqwest::header::AUTHORIZATION, bearer)
            .header("chatgpt-account-id", &credentials.account_id)
            .header("originator", ORIGINATOR)
            .header("OpenAI-Beta", "responses=experimental")
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .json(body);
        let response = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(Failure::upstream(ProviderError::Upstream)),
            result = request.send() => result.map_err(|error| {
                Failure::upstream(if error.is_timeout() { ProviderError::Timeout } else { ProviderError::Upstream })
            })?,
        };
        let status = response.status().as_u16();
        let mut stream = response.bytes_stream();
        if !(200..300).contains(&status) {
            let mut bytes = Vec::new();
            while let Ok(Some(Ok(chunk))) = tokio::time::timeout(IDLE_TIMEOUT, stream.next()).await
            {
                bytes.extend_from_slice(&chunk);
                if bytes.len() > MAX_ERROR_BYTES {
                    break;
                }
            }
            let body = serde_json::from_slice::<Value>(&bytes).ok();
            return Err(Failure::upstream(classify(status, body.as_ref())));
        }
        let mut events = Accumulator::default();
        let mut buffer = Vec::new();
        let mut received = 0_usize;
        loop {
            let chunk = tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(Failure::upstream(ProviderError::Upstream)),
                chunk = tokio::time::timeout(IDLE_TIMEOUT, stream.next()) => chunk,
            };
            let chunk = match chunk {
                Err(_) => return Err(Failure::upstream(ProviderError::Timeout)),
                Ok(None) | Ok(Some(Err(_))) => {
                    return Err(Failure::upstream(ProviderError::Upstream));
                }
                Ok(Some(Ok(chunk))) => chunk,
            };
            received = received.saturating_add(chunk.len());
            buffer.extend_from_slice(&chunk);
            if received > MAX_STREAM_BYTES || buffer.len() > MAX_EVENT_BYTES {
                return Err(Failure::upstream(ProviderError::Upstream));
            }
            while let Some(end) = find_event_end(&buffer) {
                let event: Vec<u8> = buffer.drain(..end.1).take(end.0).collect();
                let Some(data) = sse_data(&event) else {
                    continue;
                };
                let value: Value = serde_json::from_str(&data)
                    .map_err(|_| Failure::upstream(ProviderError::Upstream))?;
                if let Some(output) = events.accept(&value, text).map_err(Failure::upstream)? {
                    return Ok(output);
                }
            }
        }
    }
}

/// 空闲连接上没有待读的数据帧、也没被关闭；只有心跳帧时消费掉它们。
fn idle_and_open(socket: &mut Socket) -> bool {
    use futures_util::FutureExt;
    loop {
        match socket.next().now_or_never() {
            None => return true,
            Some(Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)))) => continue,
            Some(_) => return false,
        }
    }
}

/// 在一条已建好的 WebSocket 上发一次 `response.create` 并读到响应结束。
///
/// 只认本次 `response.created` 给出的 id：带着别的 response id 的事件（上一次响应的残留）一律跳过。
async fn exchange(
    socket: &mut Socket,
    body: &Value,
    text: &UnboundedSender<String>,
    cancel: &CancellationToken,
) -> Result<Output, Failure> {
    let mut frame = body.clone();
    frame["type"] = json!("response.create");
    tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(Failure::upstream(ProviderError::Upstream)),
        result = tokio::time::timeout(IDLE_TIMEOUT, socket.send(Message::Text(frame.to_string().into()))) => {
            if !matches!(result, Ok(Ok(()))) {
                return Err(Failure::no_reply());
            }
        }
    }
    let mut events = Accumulator::default();
    // None：还没收到本次的 response.created；Some(None)：收到了但没有 id，此后不再按 id 过滤。
    let mut response_id: Option<Option<String>> = None;
    let mut replied = false;
    let mut received = 0_usize;
    loop {
        let incoming = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(Failure::upstream(ProviderError::Upstream)),
            result = tokio::time::timeout(IDLE_TIMEOUT, socket.next()) => result,
        };
        let message = match incoming {
            Err(_) => return Err(Failure::upstream(ProviderError::Timeout)),
            Ok(None) | Ok(Some(Err(_))) if !replied => return Err(Failure::no_reply()),
            Ok(None) | Ok(Some(Err(_))) => return Err(Failure::upstream(ProviderError::Upstream)),
            Ok(Some(Ok(message))) => message,
        };
        let bytes = match message {
            Message::Text(text) => text.as_bytes().to_vec(),
            Message::Binary(bytes) => bytes.to_vec(),
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
            Message::Close(_) if !replied => return Err(Failure::no_reply()),
            Message::Close(_) => return Err(Failure::upstream(ProviderError::Upstream)),
        };
        replied = true;
        received = received.saturating_add(bytes.len());
        if bytes.len() > MAX_EVENT_BYTES || received > MAX_STREAM_BYTES {
            return Err(Failure::upstream(ProviderError::Upstream));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| Failure::upstream(ProviderError::Upstream))?;
        let event_id = value["response"]["id"].as_str();
        if value["type"] == "response.created" && response_id.is_none() {
            response_id = Some(event_id.map(str::to_owned));
        } else if let Some(id) = event_id {
            let ours = match &response_id {
                None => false,
                Some(None) => true,
                Some(Some(ours)) => ours == id,
            };
            if !ours {
                continue;
            }
        }
        if let Some(output) = events.accept(&value, text).map_err(Failure::upstream)? {
            return Ok(output);
        }
    }
}

/// 返回（事件内容长度，含分隔符的总长度）。
fn find_event_end(buffer: &[u8]) -> Option<(usize, usize)> {
    let lf = buffer.windows(2).position(|window| window == b"\n\n");
    let crlf = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    match (lf, crlf) {
        (Some(a), Some(b)) if b < a => Some((b, b + 4)),
        (Some(a), _) => Some((a, a + 2)),
        (None, Some(b)) => Some((b, b + 4)),
        (None, None) => None,
    }
}

fn sse_data(event: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(event).ok()?;
    let data: Vec<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|value| value.strip_prefix(' ').unwrap_or(value))
        .collect();
    (!data.is_empty() && data != ["[DONE]"]).then(|| data.join("\n"))
}
