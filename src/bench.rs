//! `modelgate bench`：对运行中的网关发真实流式请求，统计客户端看到的耗时与用量。
//!
//! TTFT 从发出 POST 计到收到第一个非空 `delta.content`。

use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::{Value, json};

const PROMPT: &str = "Write approximately 180 words in four short paragraphs about how a public library \
can help a new resident get to know their neighborhood. Start directly with the prose.";
const DEFAULT_MODEL: &str = "gpt-6-luna";

#[derive(Default)]
struct Sample {
    latency: f64,
    ttft: f64,
    tps: Option<f64>,
    prompt: Option<u64>,
    completion: Option<u64>,
    reasoning: Option<u64>,
    cached: Option<u64>,
}

pub async fn run(url: &str, key: &str, model: Option<&str>, runs: usize) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(120))
        .build()
        .expect("static client");
    let listing: Value = client
        .get(format!("{url}/models"))
        .bearer_auth(key)
        .send()
        .await
        .map_err(|_| {
            format!("Cannot reach modelgate at {url}. Is it running? Try modelgate status.")
        })?
        .json()
        .await
        .map_err(|_| "modelgate returned an invalid model list.".to_owned())?;
    let models: Vec<&str> = listing["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|model| model["id"].as_str())
        .collect();
    let model = match model {
        Some(model) if models.contains(&model) => model.to_owned(),
        Some(model) => return Err(format!("Model {model} is not listed by modelgate.")),
        None if models.contains(&DEFAULT_MODEL) => DEFAULT_MODEL.to_owned(),
        None => models
            .first()
            .ok_or("modelgate lists no models.")?
            .to_string(),
    };
    println!("{model} · {runs} streaming request(s)");
    println!(
        "{:>6}  {:>7}  {:>7}  {:>9}  {:>8}  {:>8}  {:>8}  {:>8}",
        "Run", "Lat.", "TTFT", "TPS", "Input", "Output", "Reason", "Cached"
    );
    let mut samples = Vec::new();
    for index in 0..runs {
        let sample = sample(&client, url, key, &model).await?;
        print_sample(&(index + 1).to_string(), &sample);
        samples.push(sample);
    }
    if runs > 1 {
        let tps: Vec<f64> = samples.iter().filter_map(|sample| sample.tps).collect();
        print_sample(
            "Median",
            &Sample {
                latency: median(samples.iter().map(|sample| sample.latency).collect()),
                ttft: median(samples.iter().map(|sample| sample.ttft).collect()),
                tps: (!tps.is_empty()).then(|| median(tps)),
                ..Sample::default()
            },
        );
    }
    println!(
        "Lat. = request to [DONE]. TTFT = request to first text. TPS estimates visible output speed from stream timing and provider usage. — means no usable estimate."
    );
    Ok(())
}

async fn sample(
    client: &reqwest::Client,
    url: &str,
    key: &str,
    model: &str,
) -> Result<Sample, String> {
    let started = Instant::now();
    let response = client
        .post(format!("{url}/chat/completions"))
        .bearer_auth(key)
        .json(&json!({
            "model": model,
            "messages": [{"role": "user", "content": PROMPT}],
            "stream": true,
            "stream_options": {"include_usage": true},
        }))
        .send()
        .await
        .map_err(|error| format!("Request failed: {error}"))?;
    if !response.status().is_success() {
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or_default();
        let code = body["error"]["code"]
            .as_str()
            .map(|code| format!(" ({code})"))
            .unwrap_or_default();
        return Err(format!("modelgate returned HTTP {status}{code}."));
    }
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    let (mut first, mut last, mut done) = (None, None, None);
    let mut finish = None;
    let mut usage = Value::Null;
    'read: while let Some(chunk) = stream.next().await {
        buffer.extend_from_slice(&chunk.map_err(|error| format!("The stream broke: {error}"))?);
        while let Some(end) = buffer.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = buffer.drain(..=end).collect();
            let Some(data) = line.strip_prefix(b"data:") else {
                continue;
            };
            let at = started.elapsed().as_secs_f64();
            let data = String::from_utf8_lossy(data).trim().to_owned();
            if data == "[DONE]" {
                done = Some(at);
                break 'read;
            }
            let event: Value = serde_json::from_str(&data)
                .map_err(|_| "The stream sent invalid JSON.".to_owned())?;
            if let Some(code) = event["error"]["code"].as_str() {
                return Err(format!("modelgate stream returned {code}."));
            }
            if event["usage"].is_object() {
                usage = event["usage"].clone();
            }
            for choice in event["choices"].as_array().into_iter().flatten() {
                if choice["delta"]["content"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
                {
                    first.get_or_insert(at);
                    last = Some(at);
                }
                if let Some(reason) = choice["finish_reason"].as_str() {
                    finish = Some(reason.to_owned());
                }
            }
        }
    }
    let (Some(done), Some(finish)) = (done, finish) else {
        return Err("The stream ended before modelgate confirmed completion.".into());
    };
    let (Some(first), Some(last)) = (first, last) else {
        return Err(format!(
            "The model returned no text (finish reason {finish})."
        ));
    };
    let completion = usage["completion_tokens"].as_u64();
    let reasoning = usage["completion_tokens_details"]["reasoning_tokens"].as_u64();
    let tps = match (completion, reasoning) {
        (Some(completion), Some(reasoning)) if completion > reasoning + 1 && last > first => {
            Some((completion - reasoning - 1) as f64 / (last - first))
        }
        _ => None,
    };
    Ok(Sample {
        latency: done,
        ttft: first,
        tps,
        prompt: usage["prompt_tokens"].as_u64(),
        completion,
        reasoning,
        cached: usage["prompt_tokens_details"]["cached_tokens"].as_u64(),
    })
}

fn print_sample(label: &str, sample: &Sample) {
    let number = |value: Option<u64>| value.map_or("—".to_owned(), |value| value.to_string());
    let tps = sample
        .tps
        .map_or("—".to_owned(), |value| format!("{value:.1}t/s"));
    println!(
        "{label:>6}  {:>6.2}s  {:>6.2}s  {tps:>9}  {:>8}  {:>8}  {:>8}  {:>8}",
        sample.latency,
        sample.ttft,
        number(sample.prompt),
        number(sample.completion),
        number(sample.reasoning),
        number(sample.cached),
    );
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    }
}
