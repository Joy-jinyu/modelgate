mod support;

use serde_json::{Value, json};
use support::*;

fn chat(stream: bool) -> Value {
    json!({
        "model": "gpt-6-luna",
        "messages": [{"role":"system","content":"Be brief."},{"role":"user","content":"hi"}],
        "stream": stream,
        "stream_options": if stream { json!({"include_usage": true}) } else { Value::Null },
    })
}

fn streamed_text(data: &[String]) -> String {
    data.iter()
        .filter(|item| *item != "[DONE]")
        .filter_map(|item| serde_json::from_str::<Value>(item).ok())
        .filter_map(|chunk| {
            chunk["choices"][0]["delta"]["content"]
                .as_str()
                .map(str::to_owned)
        })
        .collect()
}

#[tokio::test]
async fn gateway_requires_its_key_answers_cors_and_lists_models() {
    let home = home_with_credentials();
    let upstream = fake_codex(vec![], Behavior::default()).await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let http = http();

    let preflight = http
        .request(
            reqwest::Method::OPTIONS,
            format!("{base}/v1/chat/completions"),
        )
        .header("origin", "http://localhost:3000")
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "authorization,content-type",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), 204);
    assert_eq!(preflight.headers()["access-control-allow-origin"], "*");

    for key in [None, Some("wrong-key")] {
        let mut request = http.get(format!("{base}/v1/models"));
        if let Some(key) = key {
            request = request.bearer_auth(key);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 401);
        let error: Value = response.json().await.unwrap();
        assert_eq!(error["error"]["code"], "invalid_api_key");
    }

    let listing: Value = http
        .get(format!("{base}/v1/models"))
        .bearer_auth(KEY)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listing["data"],
        json!([{"id":"gpt-6-luna","object":"model","created":0,"owned_by":"openai"}])
    );

    let unknown = http
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({"model":"gpt-5.5","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), 404);
}

#[tokio::test]
async fn consecutive_requests_reuse_one_websocket_connection() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![
            text_events("r1", "Hello there"),
            text_events("r2", "Second answer"),
        ],
        Behavior::default(),
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Hello there");
    assert_eq!(data.last().unwrap(), "[DONE]");
    let usage: Value = serde_json::from_str(&data[data.len() - 2]).unwrap();
    assert_eq!(usage["usage"]["prompt_tokens"], 11);
    assert_eq!(usage["usage"]["prompt_tokens_details"]["cached_tokens"], 4);
    assert_eq!(
        usage["usage"]["completion_tokens_details"]["reasoning_tokens"],
        2
    );

    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Second answer");

    let state = upstream.state.lock().unwrap();
    assert_eq!(
        state.upgrades, 1,
        "the second request must reuse the pooled WebSocket"
    );
    assert_eq!(state.frames_per_connection, vec![2]);
    assert_eq!(state.sse_posts, 0);
    assert_eq!(state.bodies[0]["type"], "response.create");
    assert_eq!(state.bodies[0]["instructions"], "Be brief.");
    assert!(
        state.headers[0]
            .to_ascii_lowercase()
            .contains("originator: modelgate")
    );
}

#[tokio::test]
async fn a_pooled_connection_closed_by_the_server_is_replaced_transparently() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "First"), text_events("r2", "Again")],
        Behavior {
            close_after_each_response: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    assert_eq!(
        streamed_text(&stream_chat(&base, chat(true)).await.1),
        "First"
    );
    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Again");
    assert_eq!(upstream.state.lock().unwrap().upgrades, 2);
}

#[tokio::test]
async fn rejected_websocket_upgrade_falls_back_to_sse() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "Over SSE")],
        Behavior {
            reject_websocket: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let limited = |limit: u32| {
        let mut body = chat(false);
        body["max_tokens"] = json!(limit);
        http()
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth(KEY)
            .json(&body)
            .send()
    };

    let too_small = limited(8).await.unwrap();
    assert_eq!(too_small.status(), 400);
    let response: Value = limited(4096).await.unwrap().json().await.unwrap();
    assert_eq!(response["choices"][0]["message"]["content"], "Over SSE");
    assert_eq!(response["choices"][0]["finish_reason"], "stop");
    let state = upstream.state.lock().unwrap();
    assert_eq!(state.sse_posts, 1);
    assert_eq!(state.bodies[0]["stream"], true);
    assert_eq!(state.bodies[0]["max_output_tokens"], 4096);
    assert!(state.bodies[0].get("type").is_none());
}

#[tokio::test]
async fn tool_calls_round_trip_through_the_chat_contract() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![
            tool_events("call_7", "lookup", r#"{"q":"rust"}"#),
            text_events("r2", "Done"),
        ],
        Behavior::default(),
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let tools = json!([{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}}]);

    let first: Value = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({"model":"gpt-6-luna","messages":[{"role":"user","content":"find"}],"tools":tools}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let message = &first["choices"][0]["message"];
    assert_eq!(first["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(message["content"], Value::Null);
    assert_eq!(message["tool_calls"][0]["id"], "call_7");
    assert_eq!(
        message["tool_calls"][0]["function"]["arguments"],
        r#"{"q":"rust"}"#
    );

    let (status, data) = stream_chat(
        &base,
        json!({"model":"gpt-6-luna","stream":true,"tools":tools,"messages":[
            {"role":"user","content":"find"},
            message,
            {"role":"tool","tool_call_id":"call_7","content":"found"}
        ]}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Done");
    let state = upstream.state.lock().unwrap();
    let input = &state.bodies[1]["input"];
    assert_eq!(input[1]["type"], "function_call");
    assert_eq!(
        input[2],
        json!({"type":"function_call_output","call_id":"call_7","output":"found"})
    );
}

#[tokio::test]
async fn upstream_limits_before_any_text_return_an_http_error() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![vec![
            json!({"type":"error","error":{"type":"usage_limit_reached","message":"private"}}),
        ]],
        Behavior::default(),
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    let response = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&chat(true))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    let body = response.text().await.unwrap();
    assert!(body.contains("rate_limit_exceeded"));
    assert!(!body.contains("private"));
}

#[tokio::test]
async fn missing_sign_in_is_reported_without_contacting_upstream() {
    let home = tempfile::tempdir().unwrap();
    let upstream = fake_codex(vec![], Behavior::default()).await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    let response = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let error: Value = response.json().await.unwrap();
    assert_eq!(
        error["error"]["code"],
        "subscription_authentication_required"
    );
    assert!(upstream.state.lock().unwrap().headers.is_empty());
}

#[tokio::test]
async fn a_request_the_server_accepted_is_never_sent_again() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "First")],
        Behavior {
            drop_after_created_on_reuse: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    assert_eq!(
        streamed_text(&stream_chat(&base, chat(true)).await.1),
        "First"
    );
    // 第二个请求走池里的连接：服务端已回 response.created 再断开，网关不能换连接或回退 SSE 重发。
    let (status, _) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 502);
    let state = upstream.state.lock().unwrap();
    assert_eq!(
        state.bodies.len(),
        2,
        "the accepted request must reach upstream exactly once"
    );
    assert_eq!((state.upgrades, state.sse_posts), (1, 0));
}

#[tokio::test]
async fn leftover_frames_on_an_idle_connection_never_reach_the_next_request() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "First"), text_events("r2", "Clean")],
        Behavior {
            trailing_error_then_close: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    assert_eq!(
        streamed_text(&stream_chat(&base, chat(true)).await.1),
        "First"
    );
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Clean");
    let state = upstream.state.lock().unwrap();
    assert_eq!(state.upgrades, 2);
    assert_eq!(state.bodies.len(), 2);
}

#[tokio::test]
async fn a_configured_proxy_routes_every_request_over_sse() {
    let home = home_with_credentials();
    let upstream = fake_codex(vec![text_events("r1", "Via SSE")], Behavior::default()).await;
    // HTTPS_PROXY 只作用于 https 地址；本地 http 假端点仍直连，借此观察是否跳过了 WebSocket。
    let (_child, base) = start_gateway_with(
        home.path(),
        &upstream.url,
        &[("HTTPS_PROXY", "http://127.0.0.1:9")],
    )
    .await;

    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Via SSE");
    let state = upstream.state.lock().unwrap();
    assert_eq!((state.upgrades, state.sse_posts), (0, 1));
}

#[tokio::test]
async fn requests_beyond_the_concurrency_limit_are_refused_immediately() {
    let home = home_with_credentials();
    let scripts = (0..8)
        .map(|index| text_events(&format!("r{index}"), "slow"))
        .collect();
    let upstream = fake_codex(
        scripts,
        Behavior {
            delay_ms: 1500,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    let busy: Vec<_> = (0..8)
        .map(|_| {
            let base = base.clone();
            tokio::spawn(async move { stream_chat(&base, chat(true)).await.0 })
        })
        .collect();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let started = std::time::Instant::now();
    let refused = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(&chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 429);
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    for request in busy {
        assert_eq!(request.await.unwrap(), 200);
    }
}

#[tokio::test]
async fn a_pooled_connection_that_dies_silently_is_retried_once_on_a_fresh_one() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "First"), text_events("r2", "Retried")],
        Behavior {
            silent_drop_on_reuse: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    assert_eq!(
        streamed_text(&stream_chat(&base, chat(true)).await.1),
        "First"
    );
    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Retried");
    let state = upstream.state.lock().unwrap();
    // 第一次请求 + 旧连接上没回音的那次 + 新连接上的一次重试，没有更多。
    assert_eq!(state.bodies.len(), 3);
    assert_eq!((state.upgrades, state.sse_posts), (2, 0));
}

#[tokio::test]
async fn events_for_another_response_id_are_ignored() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![text_events("r1", "Only mine")],
        Behavior {
            stale_completed_first: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;

    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Only mine");
}

#[tokio::test]
async fn a_revoked_token_is_refreshed_after_upstream_rejects_it() {
    let home = home_with_credentials();
    let (origin, refreshes) = fake_oauth(vec![json!({
        "access_token": access_token("acct-test"), "refresh_token": "rotated", "expires_in": 3600
    })])
    .await;
    let upstream = fake_codex(
        vec![text_events("r1", "Back again")],
        Behavior {
            unauthorized_first_upgrade: true,
            ..Behavior::default()
        },
    )
    .await;
    let (_child, base) = start_gateway_with(
        home.path(),
        &upstream.url,
        &[("MODELGATE_CODEX_AUTH_ORIGIN", origin.as_str())],
    )
    .await;

    let (status, _) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 503);
    assert_eq!(*refreshes.lock().unwrap(), 0);
    let (status, data) = stream_chat(&base, chat(true)).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Back again");
    assert_eq!(*refreshes.lock().unwrap(), 1);
}

async fn post_chat(base: &str, body: &Value) -> (u16, Value) {
    let response = http()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(KEY)
        .json(body)
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.json().await.unwrap())
}

#[tokio::test]
async fn output_formats_and_tool_options_reach_the_upstream_and_sampling_is_ignored() {
    let home = home_with_credentials();
    let upstream = fake_codex(
        vec![
            text_events("r1", r#"{"name":"Milo"}"#),
            text_events("r2", r#"{"name":"Tom"}"#),
        ],
        Behavior::default(),
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let schema = json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false});
    let mut body = chat(false);
    body["response_format"] =
        json!({"type":"json_schema","json_schema":{"name":"cat","strict":true,"schema":schema}});
    body["tools"] = json!([{"type":"function","function":{"name":"lookup","strict":true,"parameters":{"type":"object","properties":{},"additionalProperties":false}}}]);
    body["tool_choice"] = json!({"type":"function","function":{"name":"lookup"}});
    body["parallel_tool_calls"] = json!(false);
    body["verbosity"] = json!("high");
    body["prompt_cache_key"] = json!("session-1");
    for (key, value) in [
        ("temperature", json!(0.2)),
        ("top_p", json!(1)),
        ("seed", json!(7)),
        ("user", json!("someone")),
        ("metadata", json!({"trace":"1"})),
        ("service_tier", json!("auto")),
        ("n", json!(1)),
        ("logprobs", json!(false)),
        ("top_k", json!(40)),
    ] {
        body[key] = value;
    }

    let (status, response) = post_chat(&base, &body).await;
    assert_eq!(status, 200, "{response}");
    assert_eq!(
        response["choices"][0]["message"]["content"],
        r#"{"name":"Milo"}"#
    );
    let mut json_mode = chat(false);
    json_mode["messages"][1]["content"] = json!("Reply in JSON.");
    json_mode["response_format"] = json!({"type":"json_object"});
    json_mode["tool_choice"] = json!("required");
    json_mode["tools"] = json!([{"type":"function","function":{"name":"lookup","parameters":{}}}]);
    // 回放 OpenAI 回复时常带的字段不能让请求失败。
    json_mode["messages"] = json!([
        {"role":"user","content":[{"type":"text","text":"Reply in JSON.","cache_control":{"type":"ephemeral"}}]},
        {"role":"assistant","content":"{}","annotations":[],"audio":null,"function_call":null},
        {"role":"user","content":"Again."}
    ]);
    let (status, response) = post_chat(&base, &json_mode).await;
    assert_eq!(status, 200, "{response}");

    let state = upstream.state.lock().unwrap();
    let sent = &state.bodies[0];
    assert_eq!(
        sent["text"],
        json!({"verbosity":"high","format":{"type":"json_schema","name":"cat","schema":schema,"strict":true}})
    );
    assert_eq!(
        sent["tool_choice"],
        json!({"type":"function","name":"lookup"})
    );
    assert_eq!(sent["tools"][0]["strict"], true);
    assert_eq!(sent["parallel_tool_calls"], false);
    assert_eq!(sent["prompt_cache_key"], "session-1");
    for ignored in [
        "temperature",
        "top_p",
        "seed",
        "user",
        "metadata",
        "service_tier",
        "n",
        "logprobs",
        "top_k",
    ] {
        assert!(
            sent.get(ignored).is_none(),
            "{ignored} must not reach the upstream"
        );
    }
    assert_eq!(
        state.bodies[1]["text"]["format"],
        json!({"type":"json_object"})
    );
    assert_eq!(state.bodies[1]["tool_choice"], "required");
    assert_eq!(
        state.bodies[1]["tools"][0]["parameters"],
        json!({"type":"object"})
    );
}

#[tokio::test]
async fn stop_sequences_cut_the_reply_streamed_or_not() {
    let home = home_with_credentials();
    // text_events 把正文从中间切成两段增量，停止序列正好跨在两段之间。
    let upstream = fake_codex(
        vec![
            text_events("r1", "Hello END world"),
            text_events("r2", "Hello END world"),
            // 没有增量、只给最终消息的回复也要截断。
            text_events("r3", "Hello END world")
                .into_iter()
                .filter(|event| event["type"] != "response.output_text.delta")
                .collect(),
        ],
        Behavior::default(),
    )
    .await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let mut body = chat(false);
    body["stop"] = json!(["END", "never"]);

    let (status, response) = post_chat(&base, &body).await;
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["choices"][0]["message"]["content"], "Hello ");
    assert_eq!(response["choices"][0]["finish_reason"], "stop");

    let mut streaming = chat(true);
    streaming["stop"] = json!("END");
    let (status, data) = stream_chat(&base, streaming).await;
    assert_eq!(status, 200);
    assert_eq!(streamed_text(&data), "Hello ");
    assert!(
        data.iter()
            .any(|item| item.contains(r#""finish_reason":"stop""#))
    );
    assert_eq!(data.last().map(String::as_str), Some("[DONE]"));
    assert!(
        upstream.state.lock().unwrap().bodies[0]
            .get("stop")
            .is_none()
    );
}

#[tokio::test]
async fn fields_the_model_cannot_honor_are_rejected_by_name() {
    let home = home_with_credentials();
    let upstream = fake_codex(vec![], Behavior::default()).await;
    let (_child, base) = start_gateway(home.path(), &upstream.url).await;
    let tools = json!([{"type":"function","function":{"name":"lookup"}}]);
    let cases = [
        (json!({"n": 2}), "n"),
        (json!({"logprobs": true}), "logprobs"),
        (json!({"top_logprobs": 3}), "top_logprobs"),
        (json!({"modalities": ["text", "audio"]}), "modalities"),
        (
            json!({"response_format": {"type":"json_object"}}),
            "response_format",
        ),
        (
            json!({"tools": tools, "tool_choice": {"type":"function","function":{"name":"other"}}}),
            "tool_choice",
        ),
        (json!({"tool_choice": "required"}), "tool_choice"),
        (json!({"stop": ["a","b","c","d","e"]}), "stop"),
        (json!({"temperature": 3}), "temperature"),
        (json!({"verbosity": "loud"}), "verbosity"),
        (json!({"functions": [{"name":"lookup"}]}), "functions"),
        (
            json!({"messages": [{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{}"}},{"role":"user","content":"hi"}]}),
            "messages",
        ),
    ];
    for (patch, param) in cases {
        let mut body = chat(false);
        for (key, value) in patch.as_object().unwrap() {
            body[key] = value.clone();
        }
        let (status, response) = post_chat(&base, &body).await;
        assert_eq!(status, 400, "{patch}: {response}");
        assert_eq!(response["error"]["param"], param, "{patch}: {response}");
    }
    let mut wrong_type = chat(false);
    wrong_type["max_tokens"] = json!("many");
    let (status, response) = post_chat(&base, &wrong_type).await;
    assert_eq!(status, 400);
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid type"),
        "{response}"
    );
    assert!(upstream.state.lock().unwrap().bodies.is_empty());
}
