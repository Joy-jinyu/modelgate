//! Responses 事件流（SSE 与 WebSocket 共用）累积成一次完整输出，以及上游错误分类。

use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;

use crate::provider::{Finish, Output, ProviderError, ToolCall, Usage};

#[derive(Default)]
pub(super) struct Accumulator {
    streamed: String,
    messages: Option<String>,
    tool_calls: Vec<ToolCall>,
}

impl Accumulator {
    /// 吃进一个事件；返回 `Some` 表示响应已结束。
    pub fn accept(
        &mut self,
        event: &Value,
        text: &UnboundedSender<String>,
    ) -> Result<Option<Output>, ProviderError> {
        let kind = event["type"].as_str().unwrap_or_default();
        match kind {
            "response.output_text.delta" => {
                if let Some(delta) = event["delta"].as_str().filter(|delta| !delta.is_empty()) {
                    self.streamed.push_str(delta);
                    let _ = text.send(delta.to_owned());
                }
            }
            "response.output_item.done" => self.item(&event["item"])?,
            "response.completed" => return self.finish(&event["response"], Finish::Stop).map(Some),
            "response.incomplete" => {
                let finish = match event["response"]["incomplete_details"]["reason"].as_str() {
                    Some("content_filter") => Finish::ContentFilter,
                    _ => Finish::Length,
                };
                if !self.tool_calls.is_empty() {
                    return Err(ProviderError::Upstream);
                }
                return self.finish(&event["response"], finish).map(Some);
            }
            "response.done" => {
                let mut renamed = event.clone();
                let status = event["response"]["status"].as_str().unwrap_or_default();
                renamed["type"] = Value::from(format!("response.{status}"));
                return match status {
                    "completed" | "incomplete" | "failed" => self.accept(&renamed, text),
                    _ => Err(ProviderError::Upstream),
                };
            }
            "error" | "response.failed" => return Err(event_error(event)),
            _ => {}
        }
        Ok(None)
    }

    fn item(&mut self, item: &Value) -> Result<(), ProviderError> {
        match item["type"].as_str() {
            Some("message") => {
                let text: String = item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "output_text")
                    .filter_map(|part| part["text"].as_str())
                    .collect();
                self.messages.get_or_insert_default().push_str(&text);
            }
            Some("function_call") => {
                let field = |key: &str| item[key].as_str().map(str::to_owned);
                let (Some(id), Some(name)) = (field("call_id"), field("name")) else {
                    return Err(ProviderError::Upstream);
                };
                self.tool_calls.push(ToolCall {
                    id,
                    name,
                    arguments: field("arguments").unwrap_or_default(),
                });
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(&mut self, response: &Value, finish: Finish) -> Result<Output, ProviderError> {
        let usage = &response["usage"];
        let usage = match (
            usage["input_tokens"].as_u64(),
            usage["output_tokens"].as_u64(),
        ) {
            (Some(input), Some(output)) => Some(Usage {
                input,
                output,
                cached: usage["input_tokens_details"]["cached_tokens"].as_u64(),
                reasoning: usage["output_tokens_details"]["reasoning_tokens"].as_u64(),
            }),
            _ => None,
        };
        Ok(Output {
            text: self
                .messages
                .take()
                .unwrap_or_else(|| std::mem::take(&mut self.streamed)),
            tool_calls: std::mem::take(&mut self.tool_calls),
            finish,
            usage,
        })
    }
}

/// 把 HTTP 状态码与错误体映射成 Provider 错误；不透传上游原文。
pub(super) fn classify(status: u16, body: Option<&Value>) -> ProviderError {
    let error = body.and_then(|body| {
        body.get("error")
            .filter(|error| error.is_object())
            .or_else(|| body.is_object().then_some(body))
    });
    let codes: Vec<&str> = ["code", "type"]
        .into_iter()
        .filter_map(|key| error.and_then(|error| error[key].as_str()))
        .collect();
    let has = |names: &[&str]| codes.iter().any(|code| names.contains(code));
    debug(status, &codes);
    if status == 401 || has(&["authentication_error", "invalid_token", "invalid_api_key"]) {
        return ProviderError::AuthenticationRequired;
    }
    if status == 404
        || has(&[
            "model_not_found",
            "model_not_available",
            "unsupported_model",
            "model_not_supported",
        ])
    {
        return ProviderError::ModelUnavailable;
    }
    if has(&[
        "context_length_exceeded",
        "model_context_window_exceeded",
        "prompt_too_long",
    ]) {
        return ProviderError::Unsupported("The conversation exceeds the model's context window.");
    }
    if has(&["invalid_json_schema", "invalid_function_parameters"]) {
        return ProviderError::Unsupported(
            "The upstream model rejected a JSON Schema in response_format or tools. Strict schemas need additionalProperties: false and every property listed in required.",
        );
    }
    if status == 403 || has(&["usage_not_included"]) {
        return ProviderError::AccessDenied;
    }
    if status == 429
        || has(&[
            "usage_limit_reached",
            "insufficient_quota",
            "quota_exceeded",
            "GoUsageLimitError",
            "FreeUsageLimitError",
            "rate_limit_exceeded",
            "rate_limit_error",
        ])
    {
        return ProviderError::LimitReached;
    }
    ProviderError::Upstream
}

fn event_error(event: &Value) -> ProviderError {
    let error = event
        .get("error")
        .or_else(|| event["response"].get("error"));
    let status = error
        .and_then(|error| error["status"].as_u64())
        .or_else(|| event["status"].as_u64())
        .unwrap_or(500)
        .min(u64::from(u16::MAX)) as u16;
    let body = error.map(|error| serde_json::json!({ "error": error }));
    classify(status, body.as_ref())
}

fn debug(status: u16, codes: &[&str]) {
    if std::env::var("MODELGATE_DEBUG").as_deref() == Ok("1") {
        eprintln!("modelgate upstream failure status={status} codes={codes:?}");
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn upstream_codes_map_to_gateway_errors() {
        let body = |code: &str| json!({"error":{"code":code,"message":"secret"}});
        assert_eq!(
            classify(400, Some(&body("model_not_found"))),
            ProviderError::ModelUnavailable
        );
        assert_eq!(
            classify(400, Some(&body("usage_limit_reached"))),
            ProviderError::LimitReached
        );
        assert!(matches!(
            classify(400, Some(&body("invalid_json_schema"))),
            ProviderError::Unsupported(_)
        ));
        assert_eq!(classify(403, None), ProviderError::AccessDenied);
        assert_eq!(classify(401, None), ProviderError::AuthenticationRequired);
        assert_eq!(classify(500, None), ProviderError::Upstream);
    }

    #[test]
    fn completed_stream_prefers_final_message_text_and_reads_usage() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut stream = Accumulator::default();
        for event in [
            json!({"type":"response.created","response":{"id":"r"}}),
            json!({"type":"response.output_text.delta","delta":"Hel"}),
            json!({"type":"response.output_text.delta","delta":"lo"}),
            json!({"type":"response.output_item.done","item":{"type":"message","content":[{"type":"output_text","text":"Hello"}]}}),
        ] {
            assert!(stream.accept(&event, &sender).unwrap().is_none());
        }
        let output = stream
            .accept(&json!({"type":"response.completed","response":{"usage":{"input_tokens":3,"output_tokens":2,"output_tokens_details":{"reasoning_tokens":1}}}}), &sender)
            .unwrap()
            .unwrap();
        assert_eq!(output.text, "Hello");
        assert_eq!(output.finish, Finish::Stop);
        assert_eq!(output.usage.unwrap().reasoning, Some(1));
        assert_eq!(receiver.try_recv().unwrap(), "Hel");
        assert_eq!(receiver.try_recv().unwrap(), "lo");
    }
}
