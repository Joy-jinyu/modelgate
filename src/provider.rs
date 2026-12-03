//! 上游 Provider 的统一接口：网关只认这里的类型，不认任何具体厂商。

use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

pub struct Request {
    pub model: String,
    pub instructions: Vec<String>,
    pub items: Vec<Item>,
    pub tools: Vec<Tool>,
    pub reasoning_effort: Option<String>,
    /// 输出 token 上限（含推理 token）。
    pub max_output_tokens: Option<u32>,
    pub format: OutputFormat,
    pub tool_choice: ToolChoice,
    pub parallel_tool_calls: bool,
    /// `low` / `medium` / `high`；`None` 时由 Provider 取默认值。
    pub verbosity: Option<String>,
    pub prompt_cache_key: Option<String>,
}

/// 回复正文的格式，对应 Chat Completions 的 `response_format`。
#[derive(Clone, Debug, PartialEq)]
pub enum OutputFormat {
    Text,
    JsonObject,
    JsonSchema {
        name: String,
        description: Option<String>,
        schema: Value,
        strict: bool,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolChoice {
    Auto,
    Required,
    Function(String),
}

pub enum Item {
    User(String),
    Assistant(String),
    ToolCall {
        id: String,
        name: String,
        arguments: String,
    },
    ToolResult {
        id: String,
        output: String,
    },
}

pub struct Tool {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub strict: bool,
}

pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Finish {
    Stop,
    Length,
    ContentFilter,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    pub cached: Option<u64>,
    pub reasoning: Option<u64>,
}

pub struct Output {
    pub text: String,
    pub tool_calls: Vec<ToolCall>,
    pub finish: Finish,
    pub usage: Option<Usage>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProviderError {
    Unsupported(&'static str),
    ModelUnavailable,
    AuthenticationRequired,
    AccessDenied,
    LimitReached,
    Timeout,
    Upstream,
}

/// 一个上游来源（订阅或 API Token）。`complete` 把可见文本增量逐段发到 `text`，结束时返回完整结果。
pub trait Provider: Send + Sync {
    fn owner(&self) -> &'static str;
    fn models(&self) -> Vec<&'static str>;
    fn complete(
        &self,
        request: Request,
        text: UnboundedSender<String>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Output, ProviderError>>;
    /// 网关退出前调用：把必须落盘的工作（如令牌刷新）做完。
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}
