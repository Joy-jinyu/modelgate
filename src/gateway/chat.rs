use std::collections::{HashMap, HashSet};

use serde::Deserialize;
use serde_json::{Value, json};

use super::ApiError;
use crate::provider::{Finish, Item, Output, OutputFormat, Request, Tool, ToolChoice, Usage};

/// Chat Completions 请求。规范外的顶层字段（各家 SDK 的扩展）一律忽略；
/// 规范内的字段要么照办，要么校验后忽略，要么在做不到时拒绝并指明字段。
#[derive(Deserialize)]
pub(super) struct ChatRequest {
    pub model: String,
    messages: Vec<ChatMessage>,
    #[serde(default)]
    pub stream: bool,
    stream_options: Option<StreamOptions>,
    tools: Option<Vec<ChatTool>>,
    tool_choice: Option<ChatToolChoice>,
    parallel_tool_calls: Option<bool>,
    response_format: Option<ResponseFormat>,
    stop: Option<Stop>,
    verbosity: Option<String>,
    reasoning_effort: Option<String>,
    max_tokens: Option<u32>,
    max_completion_tokens: Option<u32>,
    prompt_cache_key: Option<String>,
    n: Option<u32>,
    store: Option<bool>,
    logprobs: Option<bool>,
    top_logprobs: Option<u32>,
    modalities: Option<Vec<String>>,
    audio: Option<Value>,
    web_search_options: Option<Value>,
    functions: Option<Value>,
    function_call: Option<Value>,
    #[serde(flatten)]
    ignored: Ignored,
}

/// 订阅端点不接受、又不改变输出契约的字段：只校验类型和范围，然后忽略。
#[derive(Deserialize)]
#[allow(dead_code)]
struct Ignored {
    temperature: Option<f64>,
    top_p: Option<f64>,
    presence_penalty: Option<f64>,
    frequency_penalty: Option<f64>,
    logit_bias: Option<HashMap<String, f64>>,
    seed: Option<i64>,
    user: Option<String>,
    safety_identifier: Option<String>,
    service_tier: Option<String>,
    metadata: Option<HashMap<String, String>>,
    prediction: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamOptions {
    #[serde(default)]
    include_usage: bool,
    #[allow(dead_code)]
    include_obfuscation: Option<bool>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ChatToolChoice {
    Mode(String),
    Named(NamedToolChoice),
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum NamedToolChoice {
    Function { function: NamedFunction },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedFunction {
    name: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum ResponseFormat {
    Text,
    JsonObject,
    JsonSchema { json_schema: JsonSchemaFormat },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonSchemaFormat {
    name: String,
    description: Option<String>,
    schema: Option<Value>,
    strict: Option<bool>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Stop {
    One(String),
    Many(Vec<String>),
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum ChatRole {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

/// 历史消息里其他字段（如回放 OpenAI 回复带的 `annotations`）忽略。
#[derive(Deserialize)]
struct ChatMessage {
    role: ChatRole,
    content: Option<ChatContent>,
    tool_calls: Option<Vec<ChatToolCall>>,
    tool_call_id: Option<String>,
    refusal: Option<String>,
    /// 参与者名字；上游没有对应字段，忽略。
    #[allow(dead_code)]
    name: Option<String>,
    /// 旧式函数调用和音频回复无法转成上游输入，非 null 时拒绝。
    function_call: Option<Value>,
    audio: Option<Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ChatContent {
    Text(String),
    Parts(Vec<TextPart>),
}

/// 只认文本片段；片段上的附加键（如 `cache_control`）忽略。
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TextPart {
    Text { text: String },
}

impl ChatContent {
    fn into_text(self) -> String {
        match self {
            Self::Text(text) => text,
            Self::Parts(parts) => parts
                .into_iter()
                .map(|TextPart::Text { text }| text)
                .collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum ChatTool {
    Function { function: FunctionDefinition },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FunctionDefinition {
    name: String,
    #[serde(default)]
    description: String,
    parameters: Option<Value>,
    strict: Option<bool>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum ChatToolCall {
    Function { id: String, function: FunctionCall },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FunctionCall {
    name: String,
    arguments: String,
}

pub(super) struct PreparedChat {
    pub request: Request,
    pub allowed_tools: HashSet<String>,
    pub stream: bool,
    pub include_usage: bool,
    /// 网关自己执行的停止序列（订阅端点不接受 `stop`）。
    pub stop: Vec<String>,
}

const MAX_STOP_SEQUENCES: usize = 4;

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn within(value: Option<f64>, range: std::ops::RangeInclusive<f64>) -> bool {
    value.is_none_or(|value| range.contains(&value))
}

impl Ignored {
    fn validate(&self) -> Result<(), ApiError> {
        if !within(self.temperature, 0.0..=2.0) {
            return Err(ApiError::invalid(
                "temperature",
                "temperature must be between 0 and 2.",
            ));
        }
        if !within(self.top_p, 0.0..=1.0) {
            return Err(ApiError::invalid("top_p", "top_p must be between 0 and 1."));
        }
        if !within(self.presence_penalty, -2.0..=2.0) {
            return Err(ApiError::invalid(
                "presence_penalty",
                "presence_penalty must be between -2 and 2.",
            ));
        }
        if !within(self.frequency_penalty, -2.0..=2.0) {
            return Err(ApiError::invalid(
                "frequency_penalty",
                "frequency_penalty must be between -2 and 2.",
            ));
        }
        if self
            .logit_bias
            .iter()
            .flatten()
            .any(|(_, bias)| !(-100.0..=100.0).contains(bias))
        {
            return Err(ApiError::invalid(
                "logit_bias",
                "logit_bias values must be between -100 and 100.",
            ));
        }
        Ok(())
    }
}

impl ChatRequest {
    /// 拒绝订阅端点做不到、忽略会让客户端拿到错误结果的字段。
    fn reject_unavailable(&self) -> Result<(), ApiError> {
        if self.n.is_some_and(|count| count != 1) {
            return Err(ApiError::invalid("n", "Only n=1 is supported."));
        }
        if self.store == Some(true) {
            return Err(ApiError::invalid(
                "store",
                "Stored completions are not supported.",
            ));
        }
        if self.logprobs == Some(true) || self.top_logprobs.is_some_and(|count| count > 0) {
            return Err(ApiError::invalid(
                if self.logprobs == Some(true) {
                    "logprobs"
                } else {
                    "top_logprobs"
                },
                "Log probabilities are not available from this model.",
            ));
        }
        if self
            .modalities
            .iter()
            .flatten()
            .any(|modality| modality != "text")
            || self.audio.as_ref().is_some_and(|audio| !audio.is_null())
        {
            return Err(ApiError::invalid(
                "modalities",
                "Only text output is supported.",
            ));
        }
        if self
            .web_search_options
            .as_ref()
            .is_some_and(|value| !value.is_null())
        {
            return Err(ApiError::invalid(
                "web_search_options",
                "Web search is not supported.",
            ));
        }
        for (param, value) in [
            ("functions", &self.functions),
            ("function_call", &self.function_call),
        ] {
            if value.as_ref().is_some_and(|value| !value.is_null()) {
                return Err(ApiError::invalid(
                    param,
                    "Use tools and tool_choice instead.",
                ));
            }
        }
        if self.stream_options.is_some() && !self.stream {
            return Err(ApiError::invalid(
                "stream_options",
                "stream_options requires stream=true.",
            ));
        }
        Ok(())
    }

    pub fn prepare(self) -> Result<PreparedChat, ApiError> {
        if self.messages.is_empty() {
            return Err(ApiError::invalid("messages", "messages must not be empty."));
        }
        self.reject_unavailable()?;
        self.ignored.validate()?;
        if self
            .verbosity
            .as_deref()
            .is_some_and(|verbosity| !matches!(verbosity, "low" | "medium" | "high"))
        {
            return Err(ApiError::invalid(
                "verbosity",
                "verbosity must be low, medium or high.",
            ));
        }
        let stop = match self.stop {
            None => Vec::new(),
            Some(Stop::One(stop)) => vec![stop],
            Some(Stop::Many(stops)) => stops,
        };
        if stop.len() > MAX_STOP_SEQUENCES || stop.iter().any(String::is_empty) {
            return Err(ApiError::invalid(
                "stop",
                "stop takes up to 4 nonempty sequences.",
            ));
        }
        let (tools, allowed_tools) = tools(self.tools.unwrap_or_default())?;
        let (tool_choice, offer_tools) = match self.tool_choice {
            None => (ToolChoice::Auto, true),
            Some(ChatToolChoice::Mode(mode)) => match mode.as_str() {
                "auto" => (ToolChoice::Auto, true),
                "none" => (ToolChoice::Auto, false),
                "required" => (ToolChoice::Required, true),
                _ => {
                    return Err(ApiError::invalid(
                        "tool_choice",
                        "tool_choice must be none, auto, required or a named function.",
                    ));
                }
            },
            Some(ChatToolChoice::Named(NamedToolChoice::Function { function })) => {
                (ToolChoice::Function(function.name), true)
            }
        };
        let required = match &tool_choice {
            ToolChoice::Auto => None,
            ToolChoice::Required => Some(!allowed_tools.is_empty()),
            ToolChoice::Function(name) => Some(allowed_tools.contains(name)),
        };
        if required == Some(false) {
            return Err(ApiError::invalid(
                "tool_choice",
                "tool_choice names a tool that is not in tools.",
            ));
        }
        let (tools, allowed_tools) = if offer_tools {
            (tools, allowed_tools)
        } else {
            (Vec::new(), HashSet::new())
        };
        let (instructions, items) =
            history(self.messages).map_err(|message| ApiError::invalid("messages", message))?;
        let format = match self.response_format {
            None | Some(ResponseFormat::Text) => OutputFormat::Text,
            Some(ResponseFormat::JsonObject) => {
                if !mentions_json(&instructions, &items) {
                    return Err(ApiError::invalid(
                        "response_format",
                        "'messages' must contain the word 'json' in some form to use 'response_format' of type 'json_object'.",
                    ));
                }
                OutputFormat::JsonObject
            }
            Some(ResponseFormat::JsonSchema { json_schema }) => json_schema_format(json_schema)?,
        };
        Ok(PreparedChat {
            request: Request {
                model: self.model,
                instructions,
                items,
                tools,
                reasoning_effort: self.reasoning_effort,
                max_output_tokens: self.max_completion_tokens.or(self.max_tokens),
                format,
                tool_choice,
                parallel_tool_calls: self.parallel_tool_calls.unwrap_or(true),
                verbosity: self.verbosity,
                prompt_cache_key: self.prompt_cache_key,
            },
            allowed_tools,
            stream: self.stream,
            include_usage: self
                .stream_options
                .is_some_and(|options| options.include_usage),
            stop,
        })
    }
}

fn tools(input: Vec<ChatTool>) -> Result<(Vec<Tool>, HashSet<String>), ApiError> {
    let mut tools = Vec::with_capacity(input.len());
    let mut names = HashSet::new();
    for ChatTool::Function { function } in input {
        let FunctionDefinition {
            name,
            description,
            parameters,
            strict,
        } = function;
        if !valid_name(&name) || !names.insert(name.clone()) {
            return Err(ApiError::invalid(
                "tools",
                "function names must be unique and contain 1–64 letters, digits, underscores or hyphens.",
            ));
        }
        let mut parameters = parameters.unwrap_or_else(|| json!({}));
        // `{}` 是无参函数的常见写法，按 object 处理。
        if let Some(schema) = parameters.as_object_mut() {
            schema.entry("type").or_insert_with(|| json!("object"));
        }
        if parameters["type"] != "object" {
            return Err(ApiError::invalid(
                "tools",
                "function parameters must be a JSON Schema with type object.",
            ));
        }
        tools.push(Tool {
            name,
            description,
            parameters,
            strict: strict == Some(true),
        });
    }
    Ok((tools, names))
}

fn json_schema_format(format: JsonSchemaFormat) -> Result<OutputFormat, ApiError> {
    if !valid_name(&format.name) {
        return Err(ApiError::invalid(
            "response_format",
            "response_format.json_schema.name must contain 1–64 letters, digits, underscores or hyphens.",
        ));
    }
    let schema = format.schema.unwrap_or_else(|| json!({"type": "object"}));
    if !schema.is_object() {
        return Err(ApiError::invalid(
            "response_format",
            "response_format.json_schema.schema must be a JSON Schema object.",
        ));
    }
    Ok(OutputFormat::JsonSchema {
        name: format.name,
        description: format.description,
        schema,
        strict: format.strict == Some(true),
    })
}

/// OpenAI 对 json_object 模式的要求：对话里必须出现 "json"（不区分大小写）。
fn mentions_json(instructions: &[String], items: &[Item]) -> bool {
    let has = |text: &str| text.to_ascii_lowercase().contains("json");
    instructions.iter().any(|text| has(text))
        || items.iter().any(|item| match item {
            Item::User(text) | Item::Assistant(text) => has(text),
            Item::ToolResult { output, .. } => has(output),
            Item::ToolCall { .. } => false,
        })
}

fn history(input: Vec<ChatMessage>) -> Result<(Vec<String>, Vec<Item>), &'static str> {
    let mut seen = HashSet::new();
    let mut pending = HashSet::new();
    let mut instructions = Vec::new();
    let mut items = Vec::with_capacity(input.len());
    for message in input {
        if [&message.function_call, &message.audio]
            .into_iter()
            .any(|value| value.as_ref().is_some_and(|value| !value.is_null()))
        {
            return Err("messages with function_call or audio are not supported; use tool_calls");
        }
        let text = message.content.map(ChatContent::into_text);
        let tool_calls = message.tool_calls.unwrap_or_default();
        if message.role == ChatRole::Tool {
            let id = message
                .tool_call_id
                .ok_or("tool messages require tool_call_id")?;
            if !tool_calls.is_empty() || message.refusal.is_some() || !pending.remove(&id) {
                return Err("tool message does not match a pending assistant tool call");
            }
            let output = text.ok_or("tool messages require content")?;
            items.push(Item::ToolResult { id, output });
            continue;
        }
        if !pending.is_empty() || message.tool_call_id.is_some() {
            return Err(
                "all assistant tool calls need matching tool messages before the next message",
            );
        }
        if message.role != ChatRole::Assistant
            && (!tool_calls.is_empty() || message.refusal.is_some())
        {
            return Err("only assistant messages may contain tool calls or a refusal");
        }
        match message.role {
            ChatRole::System | ChatRole::Developer => {
                if !items.is_empty() {
                    return Err("system and developer messages must precede conversation history");
                }
                instructions.push(text.ok_or("message requires text or assistant tool calls")?);
            }
            ChatRole::User => {
                items.push(Item::User(
                    text.ok_or("message requires text or assistant tool calls")?,
                ));
            }
            ChatRole::Assistant => {
                let text = text.or(message.refusal);
                if text.is_none() && tool_calls.is_empty() {
                    return Err("message requires text or assistant tool calls");
                }
                if let Some(text) = text {
                    items.push(Item::Assistant(text));
                }
                for ChatToolCall::Function { id, function } in tool_calls {
                    if !valid_name(&id) || !seen.insert(id.clone()) || !valid_name(&function.name) {
                        return Err(
                            "assistant tool call IDs must be unique and function names valid",
                        );
                    }
                    let arguments = serde_json::from_str::<Value>(&function.arguments)
                        .ok()
                        .filter(Value::is_object)
                        .ok_or("function arguments must be a JSON-encoded object")?;
                    pending.insert(id.clone());
                    items.push(Item::ToolCall {
                        id,
                        name: function.name,
                        arguments: arguments.to_string(),
                    });
                }
            }
            ChatRole::Tool => unreachable!(),
        }
    }
    if !pending.is_empty() {
        return Err("all assistant tool calls need matching tool messages");
    }
    if items.is_empty() {
        return Err("messages require at least one conversation message");
    }
    Ok((instructions, items))
}

pub(super) struct ChatOutput {
    pub text: String,
    pub tools: Vec<Value>,
    pub finish: &'static str,
    pub usage: Option<Value>,
}

impl ChatOutput {
    pub fn from_output(output: Output, allowed: &HashSet<String>) -> Result<Self, &'static str> {
        let mut tools = Vec::new();
        let mut seen = HashSet::new();
        for call in output.tool_calls {
            let arguments_are_object = serde_json::from_str::<Value>(&call.arguments)
                .ok()
                .is_some_and(|value| value.is_object());
            if !valid_name(&call.id)
                || !seen.insert(call.id.clone())
                || !allowed.contains(&call.name)
                || !arguments_are_object
            {
                return Err("the upstream model returned an invalid tool call");
            }
            tools.push(json!({
                "id": call.id,
                "type": "function",
                "function": {"name": call.name, "arguments": call.arguments}
            }));
        }
        let finish = if !tools.is_empty() {
            "tool_calls"
        } else {
            match output.finish {
                Finish::Stop => "stop",
                Finish::Length => "length",
                Finish::ContentFilter => "content_filter",
            }
        };
        Ok(Self {
            text: output.text,
            tools,
            finish,
            usage: output.usage.map(usage),
        })
    }

    /// 命中停止序列时的结果：上游已取消，没有用量。
    pub fn stopped(text: String) -> Self {
        Self {
            text,
            tools: Vec::new(),
            finish: "stop",
            usage: None,
        }
    }

    /// 在停止序列处截断；停止序列之后本不会再有工具调用。
    pub fn stop_at(&mut self, position: usize) {
        self.text.truncate(position);
        self.tools.clear();
        self.finish = "stop";
    }

    pub fn message(&self) -> Value {
        let text = (!self.text.is_empty() || self.tools.is_empty()).then_some(&self.text);
        let mut message = json!({"role":"assistant", "content":text});
        if !self.tools.is_empty() {
            message["tool_calls"] = json!(self.tools);
        }
        message
    }
}

fn usage(input: Usage) -> Value {
    let mut value = json!({
        "prompt_tokens": input.input,
        "completion_tokens": input.output,
        "total_tokens": input.input.saturating_add(input.output)
    });
    if let Some(cached) = input.cached {
        value["prompt_tokens_details"] = json!({"cached_tokens": cached});
    }
    if let Some(reasoning) = input.reasoning {
        value["completion_tokens_details"] = json!({"reasoning_tokens": reasoning});
    }
    value
}
