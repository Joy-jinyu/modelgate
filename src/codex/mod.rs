//! Codex 订阅 Provider：把统一请求编码成 Codex Responses 请求，用订阅凭证发往官方端点。

pub mod auth;
mod events;
mod transport;

use std::path::Path;

use futures_util::future::BoxFuture;
use reqwest::Url;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

use self::{
    auth::{AuthError, CodexAuth},
    transport::Transport,
};
use crate::provider::{Item, Output, OutputFormat, Provider, ProviderError, Request, ToolChoice};

const RESPONSES_URL: &str = "https://chatgpt.com/backend-api/codex/responses";
const ENDPOINT_ENV: &str = "MODELGATE_CODEX_ENDPOINT";
const AUTH_ORIGIN_ENV: &str = "MODELGATE_CODEX_AUTH_ORIGIN";
const CALLBACK_PORT_ENV: &str = "MODELGATE_CODEX_CALLBACK_PORT";
/// 2026-12-01 实测：订阅端点拒绝 15，接受 16。
const MIN_OUTPUT_TOKENS: u32 = 16;
const EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

struct Model {
    id: &'static str,
    /// 思考可关闭的模型才接受 `none`。
    thinking_toggle: bool,
}

/// 订阅端点当前接受的模型；`gpt-5.5` 这类旧目录项会被固定端点拒绝，不列出。
const MODELS: &[Model] = &[
    Model {
        id: "gpt-6.1-sol",
        thinking_toggle: false,
    },
    Model {
        id: "gpt-6-astra",
        thinking_toggle: false,
    },
    Model {
        id: "gpt-6.1-terra",
        thinking_toggle: true,
    },
    Model {
        id: "gpt-6-luna",
        thinking_toggle: true,
    },
    Model {
        id: "gpt-5.6-sol",
        thinking_toggle: true,
    },
    Model {
        id: "gpt-5.6-terra",
        thinking_toggle: true,
    },
    Model {
        id: "gpt-5.6-luna",
        thinking_toggle: true,
    },
];

pub struct CodexProvider {
    auth: CodexAuth,
    transport: Transport,
}

impl CodexProvider {
    pub fn new(root: &Path, pool_limit: usize) -> Result<Self, String> {
        let endpoint = loopback_override(ENDPOINT_ENV)?.unwrap_or_else(|| RESPONSES_URL.to_owned());
        let endpoint = Url::parse(&endpoint).map_err(|_| format!("Invalid {ENDPOINT_ENV}."))?;
        Ok(Self {
            auth: auth_for(root)?,
            transport: Transport::new(endpoint, pool_limit),
        })
    }

    async fn run(
        &self,
        request: Request,
        text: UnboundedSender<String>,
        cancel: CancellationToken,
    ) -> Result<Output, ProviderError> {
        let body = encode(request)?;
        let credentials = self.auth.credentials().await.map_err(|error| match error {
            AuthError::Network | AuthError::Http(408 | 429 | 500..=599) => ProviderError::Upstream,
            _ => ProviderError::AuthenticationRequired,
        })?;
        let result = self
            .transport
            .complete(&body, &credentials, &text, &cancel)
            .await;
        if result.as_ref().err() == Some(&ProviderError::AuthenticationRequired) {
            self.auth.reject(&credentials.access_token).await;
        }
        result
    }
}

impl Provider for CodexProvider {
    fn owner(&self) -> &'static str {
        "openai"
    }

    fn models(&self) -> Vec<&'static str> {
        MODELS.iter().map(|model| model.id).collect()
    }

    fn complete(
        &self,
        request: Request,
        text: UnboundedSender<String>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Output, ProviderError>> {
        Box::pin(self.run(request, text, cancel))
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.auth.settle())
    }
}

/// 登录命令与 Provider 共用同一份凭证目录 `<root>/codex`。
pub fn auth_for(root: &Path) -> Result<CodexAuth, String> {
    let origin =
        loopback_override(AUTH_ORIGIN_ENV)?.unwrap_or_else(|| auth::PRODUCTION_ORIGIN.to_owned());
    let port = match std::env::var(CALLBACK_PORT_ENV) {
        Ok(port) => port
            .parse()
            .map_err(|_| format!("{CALLBACK_PORT_ENV} must be a port number."))?,
        Err(_) => auth::CALLBACK_PORT,
    };
    Ok(CodexAuth::new(
        root.join("codex"),
        origin.trim_end_matches('/').to_owned(),
        port,
    ))
}

/// 测试用端点覆盖只接受本机 http 地址，凭证不会被发往别处。
fn loopback_override(name: &str) -> Result<Option<String>, String> {
    let Some(value) = std::env::var(name).ok().filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let url = Url::parse(&value).map_err(|_| format!("Invalid {name}."))?;
    if url.scheme() != "http" || url.host_str() != Some("127.0.0.1") {
        return Err(format!("{name} must be an http://127.0.0.1 address."));
    }
    Ok(Some(value))
}

fn encode(request: Request) -> Result<Value, ProviderError> {
    let model = MODELS
        .iter()
        .find(|model| model.id == request.model)
        .ok_or(ProviderError::ModelUnavailable)?;
    let effort = match request.reasoning_effort.as_deref() {
        None => None,
        Some("none" | "off") if model.thinking_toggle => Some("none"),
        Some(effort) if EFFORTS.contains(&effort) => Some(effort),
        Some(_) => {
            return Err(ProviderError::Unsupported(
                "The selected model does not support this reasoning effort.",
            ));
        }
    };
    let input: Vec<Value> = request
        .items
        .into_iter()
        .map(|item| match item {
            Item::User(text) => json!({"type":"message","role":"user","content":text}),
            Item::Assistant(text) => json!({"type":"message","role":"assistant","content":text}),
            Item::ToolCall {
                id,
                name,
                arguments,
            } => {
                json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments})
            }
            Item::ToolResult { id, output } => {
                json!({"type":"function_call_output","call_id":id,"output":output})
            }
        })
        .collect();
    let instructions = if request.instructions.is_empty() {
        "You are a helpful assistant.".to_owned()
    } else {
        request.instructions.join("\n\n")
    };
    let tool_choice = match request.tool_choice {
        ToolChoice::Auto => json!("auto"),
        ToolChoice::Required => json!("required"),
        ToolChoice::Function(name) => json!({"type": "function", "name": name}),
    };
    let mut text = json!({ "verbosity": request.verbosity.as_deref().unwrap_or("low") });
    match request.format {
        OutputFormat::Text => {}
        OutputFormat::JsonObject => text["format"] = json!({"type": "json_object"}),
        OutputFormat::JsonSchema {
            name,
            description,
            schema,
            strict,
        } => {
            text["format"] =
                json!({"type": "json_schema", "name": name, "schema": schema, "strict": strict});
            if let Some(description) = description {
                text["format"]["description"] = json!(description);
            }
        }
    }
    let mut body = json!({
        "model": model.id,
        "instructions": instructions,
        "input": input,
        "store": false,
        "stream": true,
        "text": text,
        "tool_choice": tool_choice,
        "parallel_tool_calls": request.parallel_tool_calls,
    });
    if !request.tools.is_empty() {
        body["tools"] = request
            .tools
            .into_iter()
            .map(|tool| {
                json!({"type":"function","name":tool.name,"description":tool.description,"parameters":tool.parameters,"strict":tool.strict.then_some(true)})
            })
            .collect();
    }
    if let Some(key) = request.prompt_cache_key {
        body["prompt_cache_key"] = json!(key);
    }
    if let Some(limit) = request.max_output_tokens {
        if limit < MIN_OUTPUT_TOKENS {
            return Err(ProviderError::Unsupported(
                "max_tokens must be at least 16 for this model.",
            ));
        }
        body["max_output_tokens"] = json!(limit);
    }
    if let Some(effort) = effort {
        body["reasoning"] = json!({ "effort": effort });
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::Tool;

    fn request(model: &str, effort: Option<&str>) -> Request {
        Request {
            model: model.into(),
            instructions: vec!["Be brief.".into()],
            items: vec![
                Item::User("hi".into()),
                Item::ToolCall {
                    id: "call_1".into(),
                    name: "lookup".into(),
                    arguments: "{}".into(),
                },
                Item::ToolResult {
                    id: "call_1".into(),
                    output: "ok".into(),
                },
            ],
            tools: vec![Tool {
                name: "lookup".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
                strict: false,
            }],
            reasoning_effort: effort.map(str::to_owned),
            max_output_tokens: None,
            format: OutputFormat::Text,
            tool_choice: ToolChoice::Auto,
            parallel_tool_calls: true,
            verbosity: None,
            prompt_cache_key: None,
        }
    }

    #[test]
    fn encodes_a_stateless_responses_request() {
        let body = encode(request("gpt-6-luna", Some("none"))).unwrap();
        assert_eq!(body["instructions"], "Be brief.");
        assert_eq!(body["store"], false);
        assert_eq!(body["input"][1]["type"], "function_call");
        assert_eq!(body["input"][2]["call_id"], "call_1");
        assert_eq!(body["tools"][0]["name"], "lookup");
        assert_eq!(body["reasoning"]["effort"], "none");
        assert!(body.get("prompt_cache_key").is_none());
    }

    #[test]
    fn forwards_the_output_limit_the_endpoint_accepts() {
        let limited = |limit| {
            encode(Request {
                max_output_tokens: Some(limit),
                ..request("gpt-6.1-sol", None)
            })
        };
        assert_eq!(limited(4096).unwrap()["max_output_tokens"], 4096);
        assert!(limited(15).is_err());
        assert!(
            encode(request("gpt-6.1-sol", None))
                .unwrap()
                .get("max_output_tokens")
                .is_none()
        );
    }

    #[test]
    fn encodes_output_formats_and_tool_options_the_endpoint_accepts() {
        let schema = json!({"type":"object","properties":{},"additionalProperties":false});
        let body = encode(Request {
            format: OutputFormat::JsonSchema {
                name: "cat".into(),
                description: None,
                schema: schema.clone(),
                strict: true,
            },
            tool_choice: ToolChoice::Function("lookup".into()),
            parallel_tool_calls: false,
            verbosity: Some("high".into()),
            prompt_cache_key: Some("session-1".into()),
            ..request("gpt-6-luna", None)
        })
        .unwrap();
        assert_eq!(
            body["text"],
            json!({"verbosity":"high","format":{"type":"json_schema","name":"cat","schema":schema,"strict":true}})
        );
        assert_eq!(
            body["tool_choice"],
            json!({"type":"function","name":"lookup"})
        );
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["prompt_cache_key"], "session-1");
        let json_mode = encode(Request {
            format: OutputFormat::JsonObject,
            ..request("gpt-6-luna", None)
        })
        .unwrap();
        assert_eq!(
            json_mode["text"],
            json!({"verbosity":"low","format":{"type":"json_object"}})
        );
        assert_eq!(json_mode["tools"][0]["strict"], Value::Null);
    }

    #[test]
    fn rejects_efforts_the_model_does_not_take() {
        assert!(encode(request("gpt-6-astra", Some("none"))).is_err());
        assert!(encode(request("gpt-6-astra", Some("minimal"))).is_err());
        assert!(encode(request("gpt-6-astra", Some("max"))).is_ok());
    }
}
