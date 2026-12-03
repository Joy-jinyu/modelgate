mod bench;
mod codex;
mod gateway;
mod home;
mod provider;
mod service;

use std::{net::SocketAddr, process::Stdio, sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;

use crate::provider::Provider;

const DEFAULT_BIND: &str = "127.0.0.1:8787";
const API_KEY_ENV: &str = "MODELGATE_API_KEY";
const HELP: &str = "modelgate: a local OpenAI-compatible gateway in front of your model subscriptions.

Background service (http://127.0.0.1:8878/v1 unless --port or MODELGATE_PORT says otherwise):
  modelgate start [--port N]   Sign in if needed, then run the gateway in the background
  modelgate stop               Stop it
  modelgate restart [--port N] Restart it (picks up a newly installed binary; keeps its port)
  modelgate status             Show PID, address, log file and whether it answers
  modelgate key                Print the API key clients send as Bearer token
  modelgate bench [--model MODEL] [--runs N]
                               Time real streaming requests: latency, TTFT, TPS, usage

Sign-in:
  modelgate login codex        Sign in to the Codex subscription in the browser
  modelgate check codex        Verify and refresh the saved sign-in without a browser

Foreground:
  modelgate serve [--bind ADDRESS:PORT] [--model MODEL]
                               Run in the foreground; needs MODELGATE_API_KEY (default 127.0.0.1:8787)

State lives in ~/.modelgate (override with MODELGATE_HOME). Upgrade by re-running install.sh.";

#[tokio::main]
async fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    // 管理命令的输出被 `| head` 截断时安静退出；serve 要写网络连接，保持 Rust 默认的忽略 SIGPIPE。
    if arguments.first().map(String::as_str) != Some("serve") {
        unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    }
    let rest = arguments.get(1..).unwrap_or_default();
    let result = match arguments.first().map(String::as_str) {
        None | Some("-h" | "--help" | "help") => {
            println!("{HELP}");
            Ok(())
        }
        Some("-V" | "--version") => {
            println!("modelgate {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("serve") => serve(rest).await,
        Some(command @ ("login" | "check")) => match rest {
            [provider] if provider == "codex" => {
                sign_in(if command == "login" {
                    SignIn::Login
                } else {
                    SignIn::Check
                })
                .await
            }
            _ => Err(format!("Usage: modelgate {command} codex")),
        },
        Some(command @ ("start" | "restart")) => match rest {
            [] => manage(command, None).await,
            [flag, value] if flag == "--port" => match service::parse_port(value) {
                Ok(port) => manage(command, Some(port)).await,
                Err(error) => Err(format!("--port {error}")),
            },
            _ => Err(format!("Usage: modelgate {command} [--port N]")),
        },
        Some(command @ ("stop" | "status" | "key")) if rest.is_empty() => {
            manage(command, None).await
        }
        Some("bench") => bench(rest).await,
        Some(_) => Err("Unknown command or option. Run modelgate --help.".into()),
    };
    if let Err(message) = result {
        eprintln!("{message}");
        std::process::exit(1);
    }
}

async fn manage(command: &str, port: Option<u16>) -> Result<(), String> {
    let service = service::Service::open(&home::root()?, port)?;
    match command {
        "start" => {
            if !service.is_running()? {
                sign_in(SignIn::Ensure).await?;
            }
            service.start().await
        }
        "restart" => {
            sign_in(SignIn::Ensure).await?;
            service.restart().await
        }
        "stop" => service.stop().await,
        "status" => service.status().await,
        _ => {
            let key = service
                .key()?
                .ok_or("No API key yet. Run modelgate start to create one.")?;
            println!("{key}");
            Ok(())
        }
    }
}

async fn bench(arguments: &[String]) -> Result<(), String> {
    let mut model = None;
    let mut runs = 1_usize;
    let mut arguments = arguments.iter();
    while let Some(flag) = arguments.next() {
        let value = arguments
            .next()
            .ok_or_else(|| format!("{flag} requires a value."))?;
        match flag.as_str() {
            "--model" => model = Some(value.as_str()),
            "--runs" => {
                runs = value
                    .parse()
                    .ok()
                    .filter(|runs| *runs > 0)
                    .ok_or("--runs must be a positive integer.")?;
            }
            _ => return Err("Usage: modelgate bench [--model MODEL] [--runs N]".into()),
        }
    }
    let service = service::Service::open(&home::root()?, None)?;
    let key = service
        .key()?
        .ok_or("No API key yet. Run modelgate start first.")?;
    bench::run(&service.url()?, &key, model, runs).await
}

async fn serve(arguments: &[String]) -> Result<(), String> {
    let (bind, model) = parse_serve_arguments(arguments)?;
    let key = std::env::var(API_KEY_ENV)
        .ok()
        .filter(|key| !key.is_empty() && key.bytes().all(|byte| byte.is_ascii_graphic()))
        .ok_or_else(|| format!("Set {API_KEY_ENV} to a nonempty ASCII Bearer token."))?;
    let root = home::root()?;
    let providers: Vec<Arc<dyn Provider>> = vec![Arc::new(codex::CodexProvider::new(
        &root,
        gateway::MAX_GENERATIONS,
    )?)];
    let gateway = gateway::Gateway::new(&key, providers, model)?;
    gateway::run(bind, gateway).await
}

fn parse_serve_arguments(arguments: &[String]) -> Result<(SocketAddr, Option<&str>), String> {
    let mut arguments = arguments.iter();
    let mut bind = None;
    let mut model = None;
    while let Some(name) = arguments.next() {
        let (flag, slot) = match name.as_str() {
            "--bind" => ("--bind", &mut bind),
            "--model" => ("--model", &mut model),
            _ => return Err("Unknown serve option. Run modelgate --help.".into()),
        };
        if slot.is_some() {
            return Err(format!("{flag} may only be specified once."));
        }
        *slot = Some(
            arguments
                .next()
                .map(String::as_str)
                .filter(|value| !value.is_empty() && !value.starts_with('-'))
                .ok_or_else(|| format!("{flag} requires a value."))?,
        );
    }
    let address = bind
        .unwrap_or(DEFAULT_BIND)
        .parse()
        .map_err(|_| "--bind requires an IP address and port, for example 127.0.0.1:8787.")?;
    Ok((address, model))
}

#[derive(Clone, Copy, PartialEq)]
enum SignIn {
    /// `login codex`：向服务端确认，必要时打开浏览器。
    Login,
    /// `start` / `restart`：本地凭证可用就不打扰，否则打开浏览器。
    Ensure,
    /// `check codex`：只检查和刷新，不打开浏览器。
    Check,
}

async fn sign_in(mode: SignIn) -> Result<(), String> {
    let auth = codex::auth_for(&home::root()?)?;
    let cancel = CancellationToken::new();
    let work = async {
        match mode {
            SignIn::Login => auth.ensure_signed_in(true, &cancel, open_browser).await,
            SignIn::Ensure => auth.ensure_signed_in(false, &cancel, open_browser).await,
            SignIn::Check => auth.credentials().await.map(|_| ()),
        }
    };
    let result = tokio::select! {
        result = work => result,
        _ = tokio::signal::ctrl_c() => {
            cancel.cancel();
            auth.settle().await;
            Err(codex::auth::AuthError::Cancelled)
        }
    };
    result.map_err(|error| error.to_string())?;
    println!("Codex subscription sign-in is ready.");
    Ok(())
}

fn open_browser(url: &str) {
    eprintln!(
        "Approve Codex subscription access in your browser. If it does not open, visit:\n{url}"
    );
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    let url = url.to_owned();
    tokio::spawn(async move {
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::process::Command::new(opener)
                .arg(url)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .status(),
        )
        .await;
    });
}
