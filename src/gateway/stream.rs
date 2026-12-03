use std::{collections::VecDeque, convert::Infallible, sync::Arc, time::Duration};

use futures_util::{future::BoxFuture, stream};
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    Response, StatusCode,
    body::{Bytes, Frame},
    header::{CACHE_CONTROL, CONTENT_TYPE},
};
use serde_json::{Value, json};
use tokio::{
    sync::{OwnedSemaphorePermit, mpsc},
    time::timeout,
};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    ApiError, Completion, HttpResponse,
    chat::{ChatOutput, PreparedChat},
    stop::{StopScan, first_stop},
};
use crate::provider::Provider;

type ResultOutput = Result<ChatOutput, ApiError>;

/// 一次上游生成：客户端断开时丢弃本对象即取消上游请求。
pub(super) struct Generation {
    future: Option<BoxFuture<'static, ResultOutput>>,
    events: mpsc::UnboundedReceiver<String>,
    output: Option<ResultOutput>,
    stop: StopScan,
    cancel: CancellationToken,
    _cancel_on_disconnect: DropGuard,
}

enum Event {
    Text(String),
    Complete(ChatOutput),
}

impl Generation {
    pub fn new(
        provider: Arc<dyn Provider>,
        chat: PreparedChat,
        permit: OwnedSemaphorePermit,
        deadline: Duration,
    ) -> Self {
        let (sender, events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let request_cancel = cancel.clone();
        let stops = chat.stop.clone();
        let future = async move {
            let _permit = permit;
            let output = timeout(
                deadline,
                provider.complete(chat.request, sender, request_cancel),
            )
            .await
            .map_err(|_| ApiError::timed_out())?
            .map_err(ApiError::from_provider)?;
            let mut output =
                ChatOutput::from_output(output, &chat.allowed_tools).map_err(|message| {
                    ApiError::new(
                        StatusCode::BAD_GATEWAY,
                        "invalid_upstream_response",
                        message,
                    )
                })?;
            if let Some(position) = first_stop(&output.text, &stops) {
                output.stop_at(position);
            }
            Ok(output)
        };
        Self {
            future: Some(Box::pin(future)),
            events,
            output: None,
            stop: StopScan::new(chat.stop),
            cancel: cancel.clone(),
            _cancel_on_disconnect: cancel.drop_guard(),
        }
    }

    /// 过一遍停止序列；命中时取消仍在生成的上游。
    fn scan(&mut self, text: &str) -> Option<Event> {
        let emitted = self.stop.push(text);
        if self.stop.hit() {
            // 上游可能已结束（甚至失败）而增量还没读完：停止序列已满足，一律以已放行的文本收尾。
            if self.future.take().is_some() {
                self.cancel.cancel();
            }
            self.output = Some(Ok(ChatOutput::stopped(self.stop.emitted().to_owned())));
        }
        (!emitted.is_empty()).then_some(Event::Text(emitted))
    }

    async fn next(&mut self) -> Option<Result<Event, ApiError>> {
        loop {
            if let Some(future) = &mut self.future {
                tokio::select! {
                    biased;
                    event = self.events.recv(), if !self.events.is_closed() || !self.events.is_empty() => {
                        if let Some(text) = event
                            && let Some(event) = self.scan(&text)
                        {
                            return Some(Ok(event));
                        }
                    }
                    result = future => {
                        self.future = None;
                        self.output = Some(result);
                    }
                }
            } else {
                while !self.stop.hit()
                    && let Ok(text) = self.events.try_recv()
                {
                    if let Some(event) = self.scan(&text) {
                        return Some(Ok(event));
                    }
                }
                return self.output.take().map(|result| result.map(Event::Complete));
            }
        }
    }

    pub async fn finish(mut self) -> ResultOutput {
        while let Some(event) = self.next().await {
            if let Event::Complete(output) = event? {
                return Ok(output);
            }
        }
        Err(ApiError::incomplete())
    }
}

/// 拿到第一段非空文本（或完整结果）后才发响应头，首段前的上游错误仍以普通 HTTP 错误返回。
pub(super) async fn response(
    mut generation: Generation,
    metadata: Completion,
    include_usage: bool,
) -> Result<HttpResponse, ApiError> {
    let first = generation.next().await.ok_or_else(ApiError::incomplete)??;
    let mut response = Streaming {
        generation,
        metadata,
        include_usage,
        sent_text: String::new(),
        frames: VecDeque::new(),
        finished: false,
    };
    response.push_delta(json!({"role":"assistant","content":""}), None);
    response.push_event(first);
    let frames = stream::unfold(response, |mut response| async move {
        while response.frames.is_empty() && !response.finished {
            match response.generation.next().await {
                Some(Ok(event)) => response.push_event(event),
                Some(Err(error)) => response.push_error(error),
                None => response.push_error(ApiError::incomplete()),
            }
        }
        let bytes = response.frames.pop_front()?;
        Some((Ok::<_, Infallible>(Frame::data(bytes)), response))
    });
    Ok(Response::builder()
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-store")
        .header("x-accel-buffering", "no")
        .body(StreamBody::new(frames).boxed_unsync())
        .expect("fixed response headers"))
}

struct Streaming {
    generation: Generation,
    metadata: Completion,
    include_usage: bool,
    sent_text: String,
    frames: VecDeque<Bytes>,
    finished: bool,
}

impl Streaming {
    fn chunk(&self, choices: Value, usage: Option<Value>) -> Value {
        let mut chunk = json!({
            "id": self.metadata.id,
            "object": "chat.completion.chunk",
            "created": self.metadata.created,
            "model": self.metadata.model,
            "choices": choices,
        });
        if self.include_usage {
            chunk["usage"] = usage.unwrap_or(Value::Null);
        }
        chunk
    }

    fn push_delta(&mut self, delta: Value, finish: Option<&str>) {
        let choices = json!([{"index":0,"delta":delta,"finish_reason":finish,"logprobs":null}]);
        let chunk = self.chunk(choices, None);
        self.push_json(&chunk);
    }

    fn push_json(&mut self, value: &Value) {
        self.frames
            .push_back(Bytes::from(format!("data: {value}\n\n")));
    }

    fn push_error(&mut self, error: ApiError) {
        self.push_json(&error.json());
        self.finished = true;
    }

    fn push_event(&mut self, event: Event) {
        match event {
            Event::Text(text) => {
                self.sent_text.push_str(&text);
                self.push_delta(json!({"content":text}), None);
            }
            Event::Complete(output) => {
                let Some(remaining) = output.text.strip_prefix(&self.sent_text) else {
                    self.push_error(ApiError::new(
                        StatusCode::BAD_GATEWAY,
                        "invalid_upstream_response",
                        "The completion did not match its streamed text.",
                    ));
                    return;
                };
                if !remaining.is_empty() {
                    self.push_delta(json!({"content":remaining}), None);
                }
                if !output.tools.is_empty() {
                    let tool_calls: Vec<_> = output
                        .tools
                        .into_iter()
                        .enumerate()
                        .map(|(index, mut tool)| {
                            tool["index"] = json!(index);
                            tool
                        })
                        .collect();
                    self.push_delta(json!({"tool_calls":tool_calls}), None);
                }
                self.push_delta(json!({}), Some(output.finish));
                if self.include_usage && output.usage.is_some() {
                    let usage = self.chunk(json!([]), output.usage);
                    self.push_json(&usage);
                }
                self.frames
                    .push_back(Bytes::from_static(b"data: [DONE]\n\n"));
                self.finished = true;
            }
        }
    }
}
