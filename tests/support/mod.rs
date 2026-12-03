#![allow(dead_code)]

use std::{
    collections::VecDeque,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, handshake::derive_accept_key, protocol::Role},
};

pub const KEY: &str = "modelgate-test-key";

pub fn access_token(account: &str) -> String {
    let payload = URL_SAFE_NO_PAD
        .encode(json!({"https://api.openai.com/auth":{"chatgpt_account_id":account}}).to_string());
    format!("header.{payload}.signature")
}

/// 在临时 MODELGATE_HOME 里放一份长期有效的 Codex 凭证。
pub fn home_with_credentials() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let dir = home.path().join("codex");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let file = dir.join("credentials.json");
    std::fs::write(
        &file,
        json!({
            "access_token": access_token("acct-test"),
            "refresh_token": "refresh-test",
            "account_id": "acct-test",
            "expires_at_ms": 4_102_444_800_000_u64
        })
        .to_string(),
    )
    .unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    home
}

pub fn text_events(id: &str, text: &str) -> Vec<Value> {
    let (head, tail) = text.split_at(text.len() / 2);
    vec![
        json!({"type":"response.created","response":{"id":id,"status":"in_progress"}}),
        json!({"type":"response.output_text.delta","delta":head}),
        json!({"type":"response.output_text.delta","delta":tail}),
        json!({"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}}),
        json!({"type":"response.completed","response":{"id":id,"status":"completed","usage":{"input_tokens":11,"output_tokens":7,"input_tokens_details":{"cached_tokens":4},"output_tokens_details":{"reasoning_tokens":2}}}}),
    ]
}

pub fn tool_events(call_id: &str, name: &str, arguments: &str) -> Vec<Value> {
    vec![
        json!({"type":"response.created","response":{"id":"r-tool","status":"in_progress"}}),
        json!({"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","call_id":call_id,"name":name,"arguments":arguments}}),
        json!({"type":"response.completed","response":{"id":"r-tool","status":"completed","usage":{"input_tokens":5,"output_tokens":3}}}),
    ]
}

#[derive(Default)]
pub struct Upstream {
    pub upgrades: usize,
    pub sse_posts: usize,
    /// 每条 WebSocket 连接上收到的 response.create 次数。
    pub frames_per_connection: Vec<usize>,
    pub bodies: Vec<Value>,
    pub headers: Vec<String>,
}

#[derive(Clone, Default)]
pub struct Behavior {
    pub reject_websocket: bool,
    pub close_after_each_response: bool,
    /// 同一连接上的第二个及以后的请求：回一帧 response.created 后直接断开（服务端已受理后连接中断）。
    pub drop_after_created_on_reuse: bool,
    /// 每次响应后在空闲连接上追加一帧错误再关闭（上一次响应的残留）。
    pub trailing_error_then_close: bool,
    /// 回复前等待的毫秒数。
    pub delay_ms: u64,
    /// 同一连接上的第二个及以后的请求：收下后一帧不回就断开 TCP。
    pub silent_drop_on_reuse: bool,
    /// 每次回复前先发一帧带着旧 response id 的 response.completed（上一次响应的残留）。
    pub stale_completed_first: bool,
    /// 第一次 WebSocket 升级回 401（令牌已被服务端吊销）。
    pub unauthorized_first_upgrade: bool,
}

pub struct FakeCodex {
    pub url: String,
    pub state: Arc<Mutex<Upstream>>,
}

/// 假 Codex 端点：同一个端口既接 WebSocket 升级，也接 SSE POST；按顺序消费脚本。
pub async fn fake_codex(scripts: Vec<Vec<Value>>, behavior: Behavior) -> FakeCodex {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/backend-api/codex/responses",
        listener.local_addr().unwrap()
    );
    let state = Arc::new(Mutex::new(Upstream::default()));
    let scripts = Arc::new(Mutex::new(VecDeque::from(scripts)));
    let shared = state.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let state = shared.clone();
            let scripts = scripts.clone();
            let behavior = behavior.clone();
            tokio::spawn(async move { handle(stream, state, scripts, behavior).await });
        }
    });
    FakeCodex { url, state }
}

async fn handle(
    mut stream: TcpStream,
    state: Arc<Mutex<Upstream>>,
    scripts: Arc<Mutex<VecDeque<Vec<Value>>>>,
    behavior: Behavior,
) {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).await.unwrap_or(0) == 0 {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let header = |name: &str| {
        head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    state.lock().unwrap().headers.push(head.clone());
    if header("upgrade").is_some_and(|value| value.eq_ignore_ascii_case("websocket")) {
        let first_upgrade = state.lock().unwrap().upgrades == 0;
        if behavior.unauthorized_first_upgrade && first_upgrade {
            state.lock().unwrap().upgrades += 1;
            state.lock().unwrap().frames_per_connection.push(0);
            let body = r#"{"error":{"code":"invalid_token"}}"#;
            let _ = stream
                .write_all(format!("HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes())
                .await;
            return;
        }
        if behavior.reject_websocket {
            let _ = stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await;
            return;
        }
        let accept = derive_accept_key(header("sec-websocket-key").unwrap().as_bytes());
        stream
            .write_all(
                format!("HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let connection = {
            let mut state = state.lock().unwrap();
            state.upgrades += 1;
            state.frames_per_connection.push(0);
            state.frames_per_connection.len() - 1
        };
        let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
        while let Some(Ok(message)) = socket.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            let body: Value = serde_json::from_str(&text).unwrap();
            {
                let mut state = state.lock().unwrap();
                state.frames_per_connection[connection] += 1;
                state.bodies.push(body);
            }
            let reused = state.lock().unwrap().frames_per_connection[connection] > 1;
            if behavior.silent_drop_on_reuse && reused {
                return;
            }
            if behavior.drop_after_created_on_reuse && reused {
                let created = json!({"type":"response.created","response":{"id":"accepted","status":"in_progress"}});
                let _ = socket.send(Message::Text(created.to_string().into())).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(behavior.delay_ms)).await;
            if behavior.stale_completed_first {
                let stale = json!({"type":"response.completed","response":{"id":"stale","status":"completed","output":[]}});
                socket
                    .send(Message::Text(stale.to_string().into()))
                    .await
                    .unwrap();
            }
            let events = scripts
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request");
            for event in events {
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
            if behavior.trailing_error_then_close {
                let error = json!({"type":"error","status":429,"error":{"type":"usage_limit_reached","code":"websocket_connection_limit_reached"}});
                let _ = socket.send(Message::Text(error.to_string().into())).await;
                let _ = socket.close(None).await;
                return;
            }
            if behavior.close_after_each_response {
                let _ = socket.close(None).await;
                return;
            }
        }
        return;
    }
    let length: usize = header("content-length").unwrap().parse().unwrap();
    let mut body = vec![0_u8; length];
    stream.read_exact(&mut body).await.unwrap();
    {
        let mut state = state.lock().unwrap();
        state.sse_posts += 1;
        state.bodies.push(serde_json::from_slice(&body).unwrap());
    }
    let events = scripts
        .lock()
        .unwrap()
        .pop_front()
        .expect("unexpected request");
    let payload: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    let _ = stream
        .write_all(
            format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}", payload.len())
                .as_bytes(),
        )
        .await;
}

pub async fn start_gateway(home: &Path, upstream: &str) -> (Child, String) {
    start_gateway_with(home, upstream, &[]).await
}

pub async fn start_gateway_with(
    home: &Path,
    upstream: &str,
    env: &[(&str, &str)],
) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_modelgate"))
        .args(["serve", "--bind", "127.0.0.1:0", "--model", "gpt-6-luna"])
        .env("MODELGATE_HOME", home)
        .env("MODELGATE_API_KEY", KEY)
        .env("MODELGATE_CODEX_ENDPOINT", upstream)
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut line = String::new();
    timeout(
        Duration::from_secs(10),
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("modelgate listening on ")
        .unwrap_or_else(|| panic!("unexpected startup output: {line:?}"))
        .to_owned();
    (child, base)
}

pub fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

/// 发一次流式请求，返回所有 `data:` 负载（含 `[DONE]`）。
pub async fn stream_chat(base: &str, body: Value) -> (u16, Vec<String>) {
    let response = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    let data = text
        .split("\n\n")
        .filter_map(|event| event.strip_prefix("data: "))
        .map(str::to_owned)
        .collect();
    (status, data)
}

/// 假 OAuth token 端点：按顺序回复；回复用完后再来的请求一律 500。返回 (origin, 已收到的请求数)。
pub async fn fake_oauth(replies: Vec<Value>) -> (String, Arc<Mutex<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(Mutex::new(0_usize));
    let seen = count.clone();
    tokio::spawn(async move {
        let mut replies = VecDeque::from(replies);
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let read = stream.read(&mut chunk).await.unwrap_or(0);
                if read == 0 {
                    break;
                }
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
                        break;
                    }
                }
            }
            *seen.lock().unwrap() += 1;
            let (status, body) = match replies.pop_front() {
                Some(body) => (200, body.to_string()),
                None => (500, "{}".to_owned()),
            };
            let reply = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });
    (origin, count)
}

pub fn write_credentials(home: &Path, expires_at_ms: u64) {
    let file = home.join("codex").join("credentials.json");
    std::fs::write(
        &file,
        json!({
            "access_token": access_token("acct-test"),
            "refresh_token": "refresh-test",
            "account_id": "acct-test",
            "expires_at_ms": expires_at_ms
        })
        .to_string(),
    )
    .unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
}
