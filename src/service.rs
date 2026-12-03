//! 后台服务管理：`start` / `stop` / `restart` / `status` / `key`，状态放在 `<home>/service/`。

use std::{
    fs,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use rand::RngCore;
use serde::{Deserialize, Serialize};

use crate::home;

const DEFAULT_PORT: u16 = 8878;
const PORT_ENV: &str = "MODELGATE_PORT";
const READY_TIMEOUT: Duration = Duration::from_secs(12);
const STOP_TIMEOUT: Duration = Duration::from_secs(8);
const RECORD_FILE: &str = "service.json";

pub struct Service {
    root: PathBuf,
    dir: PathBuf,
    /// 用户指定的端口（`--port` 优先于 MODELGATE_PORT）；没指定时新启动用默认端口，已在运行的沿用记录里的端口。
    configured_port: Option<u16>,
}

/// 启动时的完整命令行用来确认 PID 没被别的进程复用；端口跟着记录走，换个 shell 也能找到。
#[derive(Deserialize, Serialize)]
struct Record {
    pid: i32,
    command: String,
    port: u16,
}

fn url_for(port: u16) -> String {
    format!("http://127.0.0.1:{port}/v1")
}

impl Service {
    pub fn open(root: &Path, port: Option<u16>) -> Result<Self, String> {
        let configured_port = match (port, std::env::var(PORT_ENV)) {
            (Some(port), _) => Some(port),
            (None, Ok(value)) => {
                Some(parse_port(&value).map_err(|error| format!("{PORT_ENV} {error}"))?)
            }
            (None, Err(_)) => None,
        };
        let dir = root.join("service");
        home::private_dir(&dir)
            .map_err(|error| format!("Cannot open {}: {error}", dir.display()))?;
        Ok(Self {
            root: root.to_owned(),
            dir,
            configured_port,
        })
    }

    /// 正在运行的网关地址；没在运行时是下次启动会用的地址。
    pub fn url(&self) -> Result<String, String> {
        Ok(url_for(match self.running()? {
            Some(record) => record.port,
            None => self.configured_port.unwrap_or(DEFAULT_PORT),
        }))
    }

    fn lock(&self) -> Result<home::Lock, String> {
        home::lock(&self.dir.join("service.lock"))
            .map_err(|error| format!("Cannot lock the service state: {error}"))
    }

    pub fn key(&self) -> Result<Option<String>, String> {
        let bytes = home::read_private(&self.dir.join("api-key"), 4096)
            .map_err(|error| format!("Cannot read the API key file: {error}"))?;
        Ok(bytes
            .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_owned())
            .filter(|key| !key.is_empty()))
    }

    fn key_or_create(&self) -> Result<String, String> {
        if let Some(key) = self.key()? {
            return Ok(key);
        }
        let mut bytes = [0_u8; 24];
        rand::rng().fill_bytes(&mut bytes);
        let key: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        home::write_private(&self.dir.join("api-key"), format!("{key}\n").as_bytes())
            .map_err(|error| format!("Cannot write the API key file: {error}"))?;
        Ok(key)
    }

    /// 只读判断，不删记录：删记录只在持锁的 start / stop 里做，避免和并发的 start 打架。
    fn running(&self) -> Result<Option<Record>, String> {
        let path = self.dir.join(RECORD_FILE);
        let Some(bytes) = home::read_private(&path, 64 * 1024)
            .map_err(|error| format!("Cannot read {}: {error}", path.display()))?
        else {
            return Ok(None);
        };
        let Ok(record) = serde_json::from_slice::<Record>(&bytes) else {
            return Ok(None);
        };
        Ok(
            (process_command(record.pid)?.as_deref() == Some(record.command.as_str()))
                .then_some(record),
        )
    }

    pub fn is_running(&self) -> Result<bool, String> {
        Ok(self.running()?.is_some())
    }

    async fn ready(&self, port: u16) -> bool {
        let Ok(Some(key)) = self.key() else {
            return false;
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(500))
            .build()
            .expect("static client");
        let Ok(response) = client
            .get(format!("{}/models", url_for(port)))
            .bearer_auth(key)
            .send()
            .await
        else {
            return false;
        };
        response.status().is_success()
            && response
                .json::<serde_json::Value>()
                .await
                .is_ok_and(|value| value["object"] == "list")
    }

    pub async fn start(&self) -> Result<(), String> {
        let _lock = self.lock()?;
        if let Some(record) = self.running()? {
            if let Some(port) = self.configured_port.filter(|port| *port != record.port) {
                return Err(format!(
                    "modelgate is already running at {} (PID {}). Move it with: modelgate restart --port {port}",
                    url_for(record.port),
                    record.pid
                ));
            }
            println!(
                "modelgate is already running at {} (PID {}).",
                url_for(record.port),
                record.pid
            );
            return Ok(());
        }
        self.start_locked(self.configured_port.unwrap_or(DEFAULT_PORT))
            .await
    }

    /// 以独立进程组启动 `modelgate serve`，一启动就写记录，等它能应答再返回。
    async fn start_locked(&self, port: u16) -> Result<(), String> {
        let key = self.key_or_create()?;
        let address = format!("127.0.0.1:{port}");
        std::net::TcpListener::bind(&address)
            .map_err(|error| format!("Cannot listen on {address}: {error}"))?;
        let executable = std::env::current_exe()
            .map_err(|error| format!("Cannot locate the modelgate binary: {error}"))?;
        let log_path = self.dir.join("modelgate.log");
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .map_err(|error| format!("Cannot open {}: {error}", log_path.display()))?;
        let mut child = Command::new(&executable)
            .args(["serve", "--bind", &address])
            .env("MODELGATE_API_KEY", &key)
            // 传解析后的绝对路径：子进程的工作目录不同，相对的 MODELGATE_HOME 会指到别处。
            .env("MODELGATE_HOME", &self.root)
            .current_dir(&self.dir)
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(|error| error.to_string())?)
            .stderr(log)
            .process_group(0)
            .spawn()
            .map_err(|error| format!("Cannot start modelgate: {error}"))?;
        let pid = child.id() as i32;
        let record_path = self.dir.join(RECORD_FILE);
        let recorded = match process_command(pid) {
            Ok(Some(command)) => {
                let record = serde_json::to_vec(&Record { pid, command, port }).expect("JSON");
                home::write_private(&record_path, &record)
                    .map_err(|error| format!("Cannot record the service PID: {error}"))
            }
            Ok(None) => Err("modelgate exited at once.".into()),
            Err(error) => Err(error),
        };
        let outcome = match recorded {
            Ok(()) => wait_ready(self, &mut child, port).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(()) => {
                println!("modelgate running at {} (PID {pid}).", url_for(port));
                println!("Show the API key with: modelgate key");
                Ok(())
            }
            Err(error) => {
                let _ = signal(pid, libc::SIGINT);
                let _ = child.wait();
                let _ = fs::remove_file(&record_path);
                Err(format!("{error} See {}.", log_path.display()))
            }
        }
    }

    pub async fn stop(&self) -> Result<(), String> {
        let _lock = self.lock()?;
        self.stop_locked().await.map(|_| ())
    }

    /// 返回被停掉的网关所用的端口。
    async fn stop_locked(&self) -> Result<Option<u16>, String> {
        let Some(record) = self.running()? else {
            let _ = fs::remove_file(self.dir.join(RECORD_FILE));
            println!("modelgate is stopped.");
            return Ok(None);
        };
        signal(record.pid, libc::SIGINT)?;
        let deadline = Instant::now() + STOP_TIMEOUT;
        while Instant::now() < deadline {
            if process_command(record.pid)?.as_deref() != Some(record.command.as_str()) {
                let _ = fs::remove_file(self.dir.join(RECORD_FILE));
                println!("Stopped modelgate (PID {}).", record.pid);
                return Ok(Some(record.port));
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(50)) => {}
                _ = tokio::signal::ctrl_c() => return Err("Interrupted while stopping modelgate.".into()),
            }
        }
        Err(format!(
            "modelgate PID {} did not stop after SIGINT.",
            record.pid
        ))
    }

    /// 停掉再启动；端口沿用原来的，除非用 `--port` 或 MODELGATE_PORT 指定了新端口。
    pub async fn restart(&self) -> Result<(), String> {
        let _lock = self.lock()?;
        let previous = self.stop_locked().await?;
        let port = self.configured_port.or(previous).unwrap_or(DEFAULT_PORT);
        self.start_locked(port).await
    }

    pub async fn status(&self) -> Result<(), String> {
        let Some(record) = self.running()? else {
            println!("modelgate is stopped.");
            return Ok(());
        };
        println!(
            "modelgate PID {} at {}. Log: {}",
            record.pid,
            url_for(record.port),
            self.dir.join("modelgate.log").display()
        );
        if !self.ready(record.port).await {
            return Err("modelgate is not answering an authenticated request.".into());
        }
        Ok(())
    }
}

async fn wait_ready(
    service: &Service,
    child: &mut std::process::Child,
    port: u16,
) -> Result<(), String> {
    let deadline = Instant::now() + READY_TIMEOUT;
    while Instant::now() < deadline {
        if child.try_wait().ok().flatten().is_some() {
            return Err("modelgate exited during startup.".into());
        }
        if service.ready(port).await {
            return Ok(());
        }
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
            _ = tokio::signal::ctrl_c() => return Err("Interrupted; stopped the new gateway.".into()),
        }
    }
    Err("modelgate did not become ready.".into())
}

/// `--port` 和 MODELGATE_PORT 共用的校验。
pub fn parse_port(value: &str) -> Result<u16, String> {
    value
        .parse::<u16>()
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| "must be between 1 and 65535.".into())
}

fn signal(pid: i32, signal: i32) -> Result<(), String> {
    if unsafe { libc::kill(pid, signal) } == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(format!("Cannot signal PID {pid}: {error}"))
}

/// 进程还活着（非僵尸）时返回它的完整命令行；`ps` 本身跑不起来时报错，而不是当成“已停止”。
fn process_command(pid: i32) -> Result<Option<String>, String> {
    let output = Command::new("ps")
        .args([
            "-ww",
            "-p",
            &pid.to_string(),
            "-o",
            "stat=",
            "-o",
            "command=",
        ])
        .stderr(Stdio::null())
        .output()
        .map_err(|error| format!("Cannot run ps: {error}"))?;
    let text = String::from_utf8_lossy(&output.stdout);
    Ok(text
        .trim()
        .split_once(char::is_whitespace)
        .filter(|(state, _)| !state.starts_with('Z'))
        .map(|(_, command)| command.trim().to_owned()))
}
