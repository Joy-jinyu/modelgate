# modelgate

A local OpenAI-compatible gateway in front of your model subscriptions. It currently serves the Codex (ChatGPT) subscription; other subscriptions and API tokens plug in as further providers.

[中文说明](./README.zh-CN.md)

## Install

```sh
./install.sh            # builds with cargo and installs ~/.local/bin/modelgate
modelgate start         # signs in to Codex in the browser if needed, runs in the background
modelgate key           # the API key clients send
```

Point any OpenAI-compatible client at `http://127.0.0.1:8878/v1` with that key. `GET /v1/models` lists the model IDs.

Re-run `./install.sh` after pulling changes to upgrade; a running gateway is restarted on the new binary, and the previous binary comes back if the restart fails. `./install.sh --reinstall` rebuilds from a clean build directory. Set `MODELGATE_INSTALL_DIR` to install elsewhere.

## Commands

| Command | Purpose |
| --- | --- |
| `modelgate start [--port N]` | Sign in if needed, then run the gateway in the background (default port 8878). |
| `modelgate stop` | Stop it. |
| `modelgate restart [--port N]` | Restart it, on the same port unless given a new one. |
| `modelgate status` | Show the PID, address, log file and whether it answers. |
| `modelgate key` | Print the gateway API key. |
| `modelgate bench [--model MODEL] [--runs N]` | Send real streaming requests and print latency, time to first text, output speed and token usage. |
| `modelgate login codex` | Sign in to the Codex subscription in the browser. |
| `modelgate check codex` | Verify and refresh the saved sign-in without a browser. |
| `modelgate serve [--bind ADDRESS:PORT] [--model MODEL]` | Run in the foreground with `MODELGATE_API_KEY` as the key (default `127.0.0.1:8787`). |

State lives in `~/.modelgate` (override with `MODELGATE_HOME`): the Codex sign-in under `codex/`, and the background service's key, PID record and log under `service/`. Pick another service port with `modelgate start --port N` (or `MODELGATE_PORT`); `restart` keeps the running port unless given a new one. modelgate keeps its own Codex sign-in and never reads or changes the Codex CLI's.

## API

`POST /v1/chat/completions` supports text input, SSE streaming, usage and function calling. Clients run their own functions and send the results back with `role: "tool"`. Requests past the concurrency limit (8) get HTTP 429 immediately.

Output formats are switched with `response_format`:

| `response_format` | Reply |
| --- | --- |
| omitted or `{"type":"text"}` | Plain text |
| `{"type":"json_object"}` | A JSON object; the messages must mention "json" |
| `{"type":"json_schema","json_schema":{"name":…,"schema":…,"strict":true}}` | JSON that matches the schema; strict schemas need `additionalProperties: false` and every property in `required` |

How each Chat Completions field is handled:

| Fields | Handling |
| --- | --- |
| `max_tokens`, `max_completion_tokens` (at least 16), `reasoning_effort`, `verbosity`, `tools` (including `strict`), `tool_choice` (`auto`, `none`, `required` or a named function), `parallel_tool_calls`, `prompt_cache_key`, `stream_options.include_usage` | Passed to the model |
| `stop` (up to 4 sequences) | Applied by the gateway: the reply is cut before the first match, with `finish_reason: "stop"` |
| `temperature`, `top_p`, `presence_penalty`, `frequency_penalty`, `logit_bias`, `seed`, `user`, `safety_identifier`, `service_tier`, `metadata`, `prediction`, message `name` | Range-checked, then ignored: the subscription endpoint does not accept them |
| `n` other than 1, `logprobs`/`top_logprobs`, audio output, `web_search_options`, `store: true`, `functions`/`function_call` | HTTP 400 naming the field in `error.param` |
| Fields outside the Chat Completions spec | Ignored |

The gateway keeps WebSocket connections to Codex open and reuses them, so consecutive requests skip the TLS and upgrade handshakes. A request the server has accepted is never sent twice. It falls back to HTTP SSE when the WebSocket cannot be opened, and uses SSE only when `HTTPS_PROXY` or `ALL_PROXY` is set.

To reach the gateway from another machine, run `modelgate serve --bind` on a reachable address. It speaks plain HTTP, so use a trusted network or put an HTTPS reverse proxy in front.

## Development

```sh
make check  # Format check, clippy, install.sh syntax check and tests
```

See [Contributing](CONTRIBUTING.md) for code and review conventions. modelgate is released under the [MIT License](LICENSE).
