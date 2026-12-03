//! Codex 订阅登录：浏览器 OAuth（PKCE）、凭证落盘与临期刷新。
//!
//! 凭证只属于 modelgate，不与 Codex CLI 共用：OpenAI 刷新时会轮换 refresh token，两边共用会互相踢掉。

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
};
use tokio_util::sync::CancellationToken;

use crate::home;

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
pub const PRODUCTION_ORIGIN: &str = "https://auth.openai.com";
pub const ORIGINATOR: &str = "modelgate";
pub const CALLBACK_PORT: u16 = 1455;
const CALLBACK_PATH: &str = "/auth/callback";
const SCOPE: &str = "openid profile email offline_access";
const CREDENTIAL_FILE: &str = "credentials.json";
const LOCK_FILE: &str = "credentials.lock";
const REFRESH_WINDOW_MS: u64 = 5 * 60 * 1000;
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const MAX_CREDENTIAL_BYTES: u64 = 64 * 1024;
const MAX_CALLBACK_REQUEST: usize = 16 * 1024;

#[derive(Debug, Eq, PartialEq)]
pub enum AuthError {
    NotLoggedIn,
    RefreshRejected,
    Cancelled,
    TimedOut,
    CallbackPortBusy,
    Denied,
    Network,
    Http(u16),
    InvalidResponse,
    Storage(&'static str),
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLoggedIn => write!(
                formatter,
                "Not signed in to Codex. Run modelgate login codex."
            ),
            Self::RefreshRejected => write!(
                formatter,
                "The Codex sign-in expired. Run modelgate login codex."
            ),
            Self::Cancelled => write!(formatter, "Codex sign-in was cancelled."),
            Self::TimedOut => write!(formatter, "Codex sign-in timed out."),
            Self::CallbackPortBusy => write!(
                formatter,
                "The local OAuth callback port is busy. Finish or close the other Codex sign-in and retry."
            ),
            Self::Denied => write!(formatter, "Codex sign-in was denied in the browser."),
            Self::Network => write!(formatter, "Cannot reach the OpenAI sign-in service."),
            Self::Http(status) => write!(
                formatter,
                "The OpenAI sign-in service returned HTTP {status}."
            ),
            Self::InvalidResponse => write!(
                formatter,
                "The OpenAI sign-in service returned an invalid response."
            ),
            Self::Storage(operation) => {
                write!(formatter, "Codex credential storage failed: {operation}.")
            }
        }
    }
}

pub struct Credentials {
    pub access_token: String,
    pub account_id: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct Stored {
    access_token: String,
    refresh_token: String,
    account_id: String,
    expires_at_ms: u64,
}

impl Stored {
    fn fresh(&self) -> bool {
        self.expires_at_ms > now_ms().saturating_add(REFRESH_WINDOW_MS)
    }

    fn public(&self) -> Credentials {
        Credentials {
            access_token: self.access_token.clone(),
            account_id: self.account_id.clone(),
        }
    }
}

pub struct CodexAuth {
    inner: Arc<Inner>,
}

struct Inner {
    dir: PathBuf,
    origin: String,
    callback_port: u16,
    http: reqwest::Client,
    /// 内存缓存；`rejected` 记下上游拒绝过的访问令牌，下次取凭证时必须刷新。
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    cached: Option<Stored>,
    rejected: Option<String>,
}

impl CodexAuth {
    pub fn new(dir: PathBuf, origin: String, callback_port: u16) -> Self {
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("static HTTP client configuration");
        Self {
            inner: Arc::new(Inner {
                dir,
                origin,
                callback_port,
                http,
                state: Mutex::new(CacheState::default()),
            }),
        }
    }

    /// 返回可用的访问凭证；临近过期或被上游拒绝过时在文件锁内刷新，并发调用只刷新一次。
    ///
    /// 刷新在独立任务里完成：调用方被取消（客户端断开）也不会丢掉 OpenAI 已轮换的新 refresh token。
    pub async fn credentials(&self) -> Result<Credentials, AuthError> {
        self.resolve(false).await
    }

    /// 上游拒绝了这个访问令牌（例如服务端已吊销）：下次取凭证时强制刷新。
    pub async fn reject(&self, access_token: &str) {
        let mut state = self.inner.state.lock().await;
        state.rejected = Some(access_token.to_owned());
    }

    async fn resolve(&self, force: bool) -> Result<Credentials, AuthError> {
        let inner = self.inner.clone();
        tokio::spawn(async move { inner.resolve(force).await })
            .await
            .map_err(|_| AuthError::Storage("refresh task"))?
    }

    /// 等进行中的刷新写完盘再返回；进程退出前调用，免得丢掉 OpenAI 已轮换的 refresh token。
    pub async fn settle(&self) {
        let _ = tokio::time::timeout(HTTP_TIMEOUT * 2, self.inner.state.lock()).await;
    }

    /// 确认登录可用，否则走浏览器登录。`verify` 为真时先向服务端刷新一次（显式 `login`），
    /// 能发现本地未过期但已被吊销的令牌；为假时只看本地凭证（`start` / `restart`）。
    /// 刷新被拒、未登录或凭证文件损坏时走浏览器登录。
    pub async fn ensure_signed_in(
        &self,
        verify: bool,
        cancel: &CancellationToken,
        open_browser: impl FnOnce(&str),
    ) -> Result<(), AuthError> {
        match self.resolve(verify).await {
            Ok(_) => return Ok(()),
            Err(AuthError::NotLoggedIn | AuthError::RefreshRejected | AuthError::Storage(_)) => {}
            // 认证服务暂时不可用：本地令牌仍有效就先用着，不因此挡住启动。
            Err(AuthError::Network | AuthError::Http(408 | 429 | 500..=599)) => {
                return self.resolve(false).await.map(|_| ());
            }
            Err(error) => return Err(error),
        }
        self.browser_login(cancel, open_browser).await
    }

    pub async fn browser_login(
        &self,
        cancel: &CancellationToken,
        open_browser: impl FnOnce(&str),
    ) -> Result<(), AuthError> {
        let inner = &self.inner;
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, inner.callback_port))
            .await
            .map_err(|_| AuthError::CallbackPortBusy)?;
        let port = listener
            .local_addr()
            .map_err(|_| AuthError::CallbackPortBusy)?
            .port();
        let redirect_uri = format!("http://localhost:{port}{CALLBACK_PATH}");
        let verifier = random_token(64);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let state = random_token(32);
        let mut url = reqwest::Url::parse(&format!("{}/oauth/authorize", inner.origin))
            .map_err(|_| AuthError::InvalidResponse)?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", CLIENT_ID)
            .append_pair("redirect_uri", &redirect_uri)
            .append_pair("scope", SCOPE)
            .append_pair("code_challenge", &challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", &state)
            .append_pair("id_token_add_organizations", "true")
            .append_pair("codex_cli_simplified_flow", "true")
            .append_pair("originator", ORIGINATOR);
        open_browser(url.as_str());
        let code = tokio::select! {
            () = cancel.cancelled() => return Err(AuthError::Cancelled),
            () = tokio::time::sleep(LOGIN_TIMEOUT) => return Err(AuthError::TimedOut),
            code = receive_code(&listener, &state) => code?,
        };
        drop(listener);
        let stored = inner
            .token_request(
                &[
                    ("grant_type", "authorization_code"),
                    ("client_id", CLIENT_ID),
                    ("code", &code),
                    ("code_verifier", &verifier),
                    ("redirect_uri", &redirect_uri),
                ],
                None,
            )
            .await?;
        let mut cache = inner.state.lock().await;
        let _lock = inner.lock().await?;
        inner.save(&stored).await?;
        *cache = CacheState {
            cached: Some(stored),
            rejected: None,
        };
        Ok(())
    }
}

impl Inner {
    async fn resolve(&self, force: bool) -> Result<Credentials, AuthError> {
        let mut state = self.state.lock().await;
        // 只在成功换到新令牌后才清掉拒绝标记；刷新失败时保留，下次继续尝试。
        let rejected = state.rejected.clone();
        let usable = |stored: &Stored| {
            !force && stored.fresh() && rejected.as_deref() != Some(stored.access_token.as_str())
        };
        if let Some(stored) = state.cached.as_ref().filter(|stored| usable(stored)) {
            return Ok(stored.public());
        }
        let _lock = self.lock().await?;
        // 重新读文件：另一个进程可能已经刷新或重新登录过。
        let stored = self.read().await?.ok_or(AuthError::NotLoggedIn)?;
        let stored = if usable(&stored) {
            stored
        } else {
            let refreshed = self.refresh(&stored.refresh_token).await?;
            self.save(&refreshed).await?;
            refreshed
        };
        if rejected.as_deref() != Some(stored.access_token.as_str()) {
            state.rejected = None;
        }
        state.cached = Some(stored.clone());
        Ok(stored.public())
    }

    async fn refresh(&self, refresh_token: &str) -> Result<Stored, AuthError> {
        self.token_request(
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
                ("client_id", CLIENT_ID),
            ],
            Some(refresh_token),
        )
        .await
        .map_err(|error| match error {
            AuthError::Http(400 | 401) => AuthError::RefreshRejected,
            other => other,
        })
    }

    /// `previous_refresh` 用于刷新响应省略 refresh_token 时沿用旧值（RFC 6749 §6 允许省略）。
    async fn token_request(
        &self,
        form: &[(&str, &str)],
        previous_refresh: Option<&str>,
    ) -> Result<Stored, AuthError> {
        let response = self
            .http
            .post(format!("{}/oauth/token", self.origin))
            .form(form)
            .send()
            .await
            .map_err(|_| AuthError::Network)?;
        let status = response.status();
        if !status.is_success() {
            return Err(AuthError::Http(status.as_u16()));
        }
        let value: Value = response
            .json()
            .await
            .map_err(|_| AuthError::InvalidResponse)?;
        let text = |key: &str| {
            value[key]
                .as_str()
                .filter(|text| !text.is_empty())
                .map(str::to_owned)
        };
        let access_token = text("access_token").ok_or(AuthError::InvalidResponse)?;
        let refresh_token = text("refresh_token")
            .or_else(|| previous_refresh.map(str::to_owned))
            .ok_or(AuthError::InvalidResponse)?;
        let expires_in = value["expires_in"]
            .as_u64()
            .filter(|seconds| *seconds > 0)
            .ok_or(AuthError::InvalidResponse)?;
        let account_id = account_id_from_jwt(&access_token).ok_or(AuthError::InvalidResponse)?;
        Ok(Stored {
            access_token,
            refresh_token,
            account_id,
            expires_at_ms: now_ms().saturating_add(expires_in.saturating_mul(1000)),
        })
    }

    async fn lock(&self) -> Result<home::Lock, AuthError> {
        home::private_dir(&self.dir)
            .map_err(|_| AuthError::Storage("open credential directory"))?;
        let path = self.dir.join(LOCK_FILE);
        tokio::task::spawn_blocking(move || home::lock(&path))
            .await
            .map_err(|_| AuthError::Storage("lock credentials"))?
            .map_err(|_| AuthError::Storage("lock credentials"))
    }

    /// 文件读写放到阻塞线程，`sync_all` 不占用异步运行时。
    async fn read(&self) -> Result<Option<Stored>, AuthError> {
        let path = self.dir.join(CREDENTIAL_FILE);
        let bytes =
            tokio::task::spawn_blocking(move || home::read_private(&path, MAX_CREDENTIAL_BYTES))
                .await
                .map_err(|_| AuthError::Storage("read credentials"))?
                .map_err(|_| AuthError::Storage("read credentials"))?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| AuthError::Storage("parse credentials"))
    }

    async fn save(&self, stored: &Stored) -> Result<(), AuthError> {
        let bytes = serde_json::to_vec_pretty(stored).expect("credential JSON");
        let path = self.dir.join(CREDENTIAL_FILE);
        tokio::task::spawn_blocking(move || home::write_private(&path, &bytes))
            .await
            .map_err(|_| AuthError::Storage("write credentials"))?
            .map_err(|_| AuthError::Storage("write credentials"))
    }
}

/// 在回调端口上等浏览器带着 `code` 回来；state 不符的请求回 400 并继续等。
async fn receive_code(listener: &TcpListener, state: &str) -> Result<String, AuthError> {
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 2048];
        let complete = tokio::time::timeout(Duration::from_secs(5), async {
            while !buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut chunk).await.ok()?;
                if read == 0 || buffer.len() + read > MAX_CALLBACK_REQUEST {
                    return None;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            Some(())
        })
        .await;
        if !matches!(complete, Ok(Some(()))) {
            continue;
        }
        let request = String::from_utf8_lossy(&buffer);
        let target = request
            .lines()
            .next()
            .and_then(|line| line.strip_prefix("GET "))
            .and_then(|rest| rest.split(' ').next())
            .unwrap_or_default();
        let parsed = reqwest::Url::parse(&format!("http://localhost{target}")).ok();
        let Some(url) = parsed.filter(|url| url.path() == CALLBACK_PATH) else {
            respond(&mut stream, "404 Not Found", "Not found.").await;
            continue;
        };
        let param = |key: &str| {
            url.query_pairs()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.into_owned())
        };
        if param("state").as_deref() != Some(state) {
            respond(
                &mut stream,
                "400 Bad Request",
                "This sign-in link is stale. Return to the terminal and retry.",
            )
            .await;
            continue;
        }
        if param("error").is_some() {
            respond(
                &mut stream,
                "200 OK",
                "Sign-in was not completed. You can close this tab.",
            )
            .await;
            return Err(AuthError::Denied);
        }
        let Some(code) = param("code").filter(|code| !code.is_empty()) else {
            respond(
                &mut stream,
                "400 Bad Request",
                "The sign-in response has no code.",
            )
            .await;
            continue;
        };
        respond(
            &mut stream,
            "200 OK",
            "modelgate is signed in to Codex. You can close this tab.",
        )
        .await;
        return Ok(code);
    }
}

async fn respond(stream: &mut tokio::net::TcpStream, status: &str, message: &str) {
    let body =
        format!("<!doctype html><meta charset=utf-8><title>modelgate</title><p>{message}</p>");
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\ncache-control: no-store\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn random_token(bytes: usize) -> String {
    let mut buffer = vec![0_u8; bytes];
    rand::rng().fill_bytes(&mut buffer);
    URL_SAFE_NO_PAD.encode(buffer)
}

fn account_id_from_jwt(access_token: &str) -> Option<String> {
    let payload = access_token.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    value["https://api.openai.com/auth"]["chatgpt_account_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn token(account: &str) -> String {
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::json!({"https://api.openai.com/auth":{"chatgpt_account_id":account}})
                .to_string(),
        );
        format!("h.{payload}.s")
    }

    /// 假 OAuth token 端点：按顺序回复，返回收到的表单。
    async fn token_server(replies: Vec<(u16, Value)>) -> (String, Arc<Mutex<Vec<String>>>) {
        token_server_after(replies, Duration::ZERO).await
    }

    async fn token_server_after(
        replies: Vec<(u16, Value)>,
        delay: Duration,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let forms = Arc::new(Mutex::new(Vec::new()));
        let captured = forms.clone();
        tokio::spawn(async move {
            for (status, body) in replies {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0_u8; 4096];
                loop {
                    let read = stream.read(&mut chunk).await.unwrap();
                    request.extend_from_slice(&chunk[..read]);
                    let text = String::from_utf8_lossy(&request);
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let length: usize = head
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|value| value.trim().parse().unwrap())
                            })
                            .unwrap_or(0);
                        if body.len() >= length {
                            captured.lock().await.push(body.to_owned());
                            break;
                        }
                    }
                }
                tokio::time::sleep(delay).await;
                let body = body.to_string();
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        (origin, forms)
    }

    fn form(body: &str) -> HashMap<String, String> {
        reqwest::Url::parse(&format!("http://x/?{body}"))
            .unwrap()
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect()
    }

    #[tokio::test]
    async fn browser_login_exchanges_the_code_and_saves_private_credentials() {
        let home = tempfile::tempdir().unwrap();
        let (origin, forms) = token_server(vec![(
            200,
            serde_json::json!({"access_token":token("acct-9"),"refresh_token":"r1","expires_in":3600}),
        )])
        .await;
        let auth = CodexAuth::new(home.path().join("codex"), origin, 0);
        let (sent, status) = tokio::sync::oneshot::channel();
        auth.browser_login(&CancellationToken::new(), |url| {
            let url = reqwest::Url::parse(url).unwrap();
            let params: HashMap<_, _> = url.query_pairs().into_owned().collect();
            assert_eq!(params["originator"], ORIGINATOR);
            assert_eq!(params["code_challenge_method"], "S256");
            let mut callback = reqwest::Url::parse(&params["redirect_uri"]).unwrap();
            callback.set_host(Some("127.0.0.1")).unwrap();
            let stale = callback.clone();
            callback
                .query_pairs_mut()
                .append_pair("code", "browser-code")
                .append_pair("state", &params["state"]);
            tokio::spawn(async move {
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                let mut stale = stale;
                stale
                    .query_pairs_mut()
                    .append_pair("code", "x")
                    .append_pair("state", "wrong");
                assert_eq!(client.get(stale).send().await.unwrap().status(), 400);
                let _ = sent.send(client.get(callback).send().await.unwrap().status());
            });
        })
        .await
        .unwrap();
        assert_eq!(status.await.unwrap(), 200);
        let exchanged = form(&forms.lock().await[0]);
        assert_eq!(exchanged["grant_type"], "authorization_code");
        assert_eq!(exchanged["code"], "browser-code");
        assert!(exchanged["code_verifier"].len() >= 43);

        let file = home.path().join("codex").join(CREDENTIAL_FILE);
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let reloaded = CodexAuth::new(home.path().join("codex"), "http://127.0.0.1:9".into(), 0);
        assert_eq!(reloaded.credentials().await.unwrap().account_id, "acct-9");
    }

    #[tokio::test]
    async fn expiring_credentials_refresh_once_and_rejected_refresh_asks_to_sign_in() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("codex");
        home::private_dir(&dir).unwrap();
        let expiring = Stored {
            access_token: token("acct-1"),
            refresh_token: "old".into(),
            account_id: "acct-1".into(),
            expires_at_ms: now_ms() + 1000,
        };
        home::write_private(
            &dir.join(CREDENTIAL_FILE),
            &serde_json::to_vec(&expiring).unwrap(),
        )
        .unwrap();
        let (origin, forms) = token_server(vec![
            (200, serde_json::json!({"access_token":token("acct-2"),"refresh_token":"new","expires_in":3600})),
        ])
        .await;
        let auth = CodexAuth::new(dir.clone(), origin, 0);
        let (first, second) = tokio::join!(auth.credentials(), auth.credentials());
        assert_eq!(first.unwrap().account_id, "acct-2");
        assert_eq!(second.unwrap().account_id, "acct-2");
        assert_eq!(forms.lock().await.len(), 1);
        assert_eq!(form(&forms.lock().await[0])["refresh_token"], "old");

        home::write_private(
            &dir.join(CREDENTIAL_FILE),
            &serde_json::to_vec(&expiring).unwrap(),
        )
        .unwrap();
        let (origin, _) =
            token_server(vec![(400, serde_json::json!({"error":"invalid_grant"}))]).await;
        let rejected = CodexAuth::new(dir.clone(), origin, 0);
        assert!(matches!(
            rejected.credentials().await,
            Err(AuthError::RefreshRejected)
        ));

        // 本地未过期、但上游拒绝过的令牌：下一次取凭证会刷新，而不是继续用它。
        let valid = Stored {
            expires_at_ms: now_ms() + 3_600_000,
            ..expiring.clone()
        };
        home::write_private(
            &dir.join(CREDENTIAL_FILE),
            &serde_json::to_vec(&valid).unwrap(),
        )
        .unwrap();
        let (origin, forms) = token_server(vec![(
            200,
            serde_json::json!({"access_token":token("acct-3"),"expires_in":3600}),
        )])
        .await;
        let revoked = CodexAuth::new(dir.clone(), origin, 0);
        let first = revoked.credentials().await.unwrap();
        assert_eq!(first.account_id, "acct-1");
        revoked.reject(&first.access_token).await;
        assert_eq!(revoked.credentials().await.unwrap().account_id, "acct-3");
        assert_eq!(forms.lock().await.len(), 1);
        let saved: Stored =
            serde_json::from_slice(&std::fs::read(dir.join(CREDENTIAL_FILE)).unwrap()).unwrap();
        assert_eq!(
            saved.refresh_token, "old",
            "an omitted refresh_token keeps the previous one"
        );
    }

    #[test]
    fn account_id_comes_from_the_openai_auth_claim() {
        let payload = URL_SAFE_NO_PAD
            .encode(br#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct-1"}}"#);
        assert_eq!(
            account_id_from_jwt(&format!("h.{payload}.s")).as_deref(),
            Some("acct-1")
        );
        assert_eq!(account_id_from_jwt("not-a-jwt"), None);
    }

    #[tokio::test]
    async fn a_refresh_finishes_and_is_saved_even_when_the_caller_gives_up() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("codex");
        home::private_dir(&dir).unwrap();
        let expiring = Stored {
            access_token: token("acct-1"),
            refresh_token: "old".into(),
            account_id: "acct-1".into(),
            expires_at_ms: now_ms() + 1000,
        };
        home::write_private(
            &dir.join(CREDENTIAL_FILE),
            &serde_json::to_vec(&expiring).unwrap(),
        )
        .unwrap();
        let (origin, _) = token_server_after(
            vec![(200, serde_json::json!({"access_token":token("acct-1"),"refresh_token":"rotated","expires_in":3600}))],
            Duration::from_millis(300),
        )
        .await;
        let auth = CodexAuth::new(dir.clone(), origin, 0);
        // 客户端断开：调用方在刷新途中被丢弃。
        assert!(
            tokio::time::timeout(Duration::from_millis(50), auth.credentials())
                .await
                .is_err()
        );
        auth.settle().await;
        let saved: Stored =
            serde_json::from_slice(&std::fs::read(dir.join(CREDENTIAL_FILE)).unwrap()).unwrap();
        assert_eq!(saved.refresh_token, "rotated");
    }
}
