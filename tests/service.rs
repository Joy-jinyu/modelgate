mod support;

use std::{os::unix::fs::PermissionsExt, path::Path, process::Output};

use serde_json::json;
use support::*;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn refreshed_token() -> serde_json::Value {
    json!({"access_token": access_token("acct-test"), "refresh_token": "rotated", "expires_in": 3600})
}

async fn modelgate(home: &Path, env: &[(&str, &str)], arguments: &[&str]) -> Output {
    modelgate_in(home.parent().unwrap(), home, env, arguments).await
}

/// `home` 可以是相对于 `cwd` 的路径。
async fn modelgate_in(cwd: &Path, home: &Path, env: &[(&str, &str)], arguments: &[&str]) -> Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_modelgate"))
        .args(arguments)
        .current_dir(cwd)
        .env("MODELGATE_HOME", home)
        .env_remove("MODELGATE_PORT")
        .env_remove("MODELGATE_API_KEY")
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .envs(env.iter().copied())
        .output()
        .await
        .unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test]
async fn two_processes_refreshing_at_once_rotate_the_token_only_once() {
    let home = home_with_credentials();
    write_credentials(home.path(), now_ms() + 1000);
    let (origin, requests) = fake_oauth(vec![refreshed_token()]).await;
    let env = [("MODELGATE_CODEX_AUTH_ORIGIN", origin.as_str())];

    let (first, second) = tokio::join!(
        modelgate(home.path(), &env, &["check", "codex"]),
        modelgate(home.path(), &env, &["check", "codex"]),
    );
    assert!(first.status.success(), "{first:?}");
    assert!(second.status.success(), "{second:?}");
    assert_eq!(*requests.lock().unwrap(), 1);
    let saved = std::fs::read_to_string(home.path().join("codex/credentials.json")).unwrap();
    assert!(saved.contains("rotated"));
}

/// 服务结束时无论断言成败都停掉后台进程。
struct StopOnDrop<'a>(&'a Path, Vec<(String, String)>);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        let _ = std::process::Command::new(env!("CARGO_BIN_EXE_modelgate"))
            .arg("stop")
            .env("MODELGATE_HOME", self.0)
            .envs(self.1.iter().map(|(key, value)| (key, value)))
            .output();
    }
}

#[tokio::test]
async fn background_service_starts_answers_benchmarks_and_stops() {
    let home = home_with_credentials();
    let (origin, _) = fake_oauth(vec![refreshed_token()]).await;
    let upstream = fake_codex(
        vec![
            text_events("r1", "Through the service"),
            text_events("r2", "Bench one"),
            text_events("r3", "Bench two"),
        ],
        Behavior::default(),
    )
    .await;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let env = [
        ("MODELGATE_CODEX_AUTH_ORIGIN", origin.as_str()),
        ("MODELGATE_CODEX_ENDPOINT", upstream.url.as_str()),
        ("MODELGATE_PORT", port.as_str()),
    ];
    let _guard = StopOnDrop(
        home.path(),
        env.iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    );

    let stopped = modelgate(home.path(), &env, &["status"]).await;
    assert!(stdout(&stopped).contains("stopped"), "{stopped:?}");

    let started = modelgate(home.path(), &env, &["start"]).await;
    assert!(started.status.success(), "{started:?}");
    assert!(stdout(&started).contains(&format!("http://127.0.0.1:{port}/v1")));
    let again = modelgate(home.path(), &env, &["start"]).await;
    assert!(stdout(&again).contains("already running"), "{again:?}");

    let status = modelgate(home.path(), &env, &["status"]).await;
    assert!(status.status.success(), "{status:?}");
    let key = stdout(&modelgate(home.path(), &env, &["key"]).await)
        .trim()
        .to_owned();
    assert_eq!(key.len(), 48);
    let key_file = home.path().join("service/api-key");
    assert_eq!(
        std::fs::metadata(key_file).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let response: serde_json::Value = http()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&json!({"model":"gpt-6-luna","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        response["choices"][0]["message"]["content"],
        "Through the service"
    );

    let bench = modelgate(home.path(), &env, &["bench", "--runs", "2"]).await;
    assert!(bench.status.success(), "{bench:?}");
    let report = stdout(&bench);
    assert!(
        report.contains("gpt-6-luna · 2 streaming request(s)"),
        "{report}"
    );
    assert!(report.contains("Median"), "{report}");

    let stop = modelgate(home.path(), &env, &["stop"]).await;
    assert!(stdout(&stop).contains("Stopped modelgate"), "{stop:?}");
    let after = modelgate(home.path(), &env, &["status"]).await;
    assert!(stdout(&after).contains("stopped"), "{after:?}");
    assert_eq!(
        upstream.state.lock().unwrap().upgrades,
        1,
        "bench requests reuse the pooled connection"
    );
}

#[tokio::test]
async fn a_relative_home_and_the_recorded_port_work_from_any_shell() {
    let home = home_with_credentials();
    let parent = home.path().parent().unwrap().to_owned();
    let relative = Path::new(home.path().file_name().unwrap()).to_owned();
    let upstream = fake_codex(
        vec![text_events("r1", "Signed in"), text_events("r2", "Still")],
        Behavior::default(),
    )
    .await;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let base = [("MODELGATE_CODEX_ENDPOINT", upstream.url.as_str())];
    let _guard = StopOnDrop(home.path(), vec![]);

    let started = modelgate_in(&parent, &relative, &base, &["start", "--port", &port]).await;
    assert!(started.status.success(), "{started:?}");
    let other = if port == "1" { "2" } else { "1" };
    let elsewhere = modelgate_in(&parent, &relative, &base, &["start", "--port", other]).await;
    assert!(!elsewhere.status.success(), "{elsewhere:?}");
    assert!(
        String::from_utf8_lossy(&elsewhere.stderr).contains("restart --port"),
        "{elsewhere:?}"
    );
    // 另一个 shell：不带端口，也要找到记录里的端口。
    let status = modelgate_in(&parent, &relative, &base, &["status"]).await;
    assert!(status.status.success(), "{status:?}");
    assert!(
        stdout(&status).contains(&format!("127.0.0.1:{port}")),
        "{status:?}"
    );
    let key = stdout(&modelgate_in(&parent, &relative, &base, &["key"]).await)
        .trim()
        .to_owned();
    let chat = |text: &'static str| {
        let key = key.clone();
        let port = port.clone();
        async move {
            let response: serde_json::Value = http()
                .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .bearer_auth(&key)
                .json(&json!({"model":"gpt-6-luna","messages":[{"role":"user","content":"hi"}]}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                response["choices"][0]["message"]["content"], text,
                "{response}"
            );
        }
    };
    chat("Signed in").await;
    let restarted = modelgate_in(&parent, &relative, &base, &["restart"]).await;
    assert!(restarted.status.success(), "{restarted:?}");
    assert!(
        stdout(&restarted).contains(&format!("127.0.0.1:{port}")),
        "{restarted:?}"
    );
    chat("Still").await;
    assert!(
        !home.path().join("service").join(&relative).exists(),
        "the child must not create a nested home"
    );
}
