# modelgate

挡在模型订阅前面的本地 OpenAI 兼容网关。目前接入 Codex（ChatGPT）订阅，其它订阅和 API Token 之后作为新的 Provider 接入。

## 安装

```sh
./install.sh            # 用 cargo 构建，安装到 ~/.local/bin/modelgate
modelgate start         # 需要时打开浏览器登录 Codex，在后台运行
modelgate key           # 客户端使用的 API Key
```

在任意 OpenAI 兼容客户端里把 Base URL 设为 `http://127.0.0.1:8878/v1`，填上这个 Key。`GET /v1/models` 列出可用模型 ID。

拉取新代码后重新执行 `./install.sh` 即升级：正在运行的网关会换到新二进制重启，重启失败时自动换回上一版。`./install.sh --reinstall` 在干净的构建目录重新构建。设置 `MODELGATE_INSTALL_DIR` 可安装到别的目录。

## 命令

| 命令 | 用途 |
| --- | --- |
| `modelgate start [--port N]` | 需要时先登录，然后在后台运行网关（默认端口 8878）。 |
| `modelgate stop` | 停止网关。 |
| `modelgate restart [--port N]` | 重启网关，默认沿用原端口。 |
| `modelgate status` | 查看 PID、地址、日志位置以及是否响应。 |
| `modelgate key` | 显示网关 API Key。 |
| `modelgate bench [--model MODEL] [--runs N]` | 发真实流式请求，显示总耗时、首字延迟、输出速度和 token 用量。 |
| `modelgate login codex` | 在浏览器里登录 Codex 订阅。 |
| `modelgate check codex` | 不开浏览器，检查并按需刷新已保存的登录。 |
| `modelgate serve [--bind ADDRESS:PORT] [--model MODEL]` | 前台运行，Key 取自 `MODELGATE_API_KEY`（默认 `127.0.0.1:8787`）。 |

状态在 `~/.modelgate`（可用 `MODELGATE_HOME` 改）：Codex 登录在 `codex/`，后台服务的 Key、PID 记录和日志在 `service/`。后台服务换端口用 `modelgate start --port N`（或 `MODELGATE_PORT`）；`restart` 沿用当前端口，除非指定新端口。modelgate 使用自己的 Codex 登录，不读也不改 Codex CLI 的登录。

## 接口

`POST /v1/chat/completions` 支持文本输入、SSE 流式、用量和函数调用。函数由客户端自己执行，结果用 `role: "tool"` 回传。超过并发上限（8）的请求立即返回 HTTP 429。

输出格式用 `response_format` 切换：

| `response_format` | 回复 |
| --- | --- |
| 不传或 `{"type":"text"}` | 纯文本 |
| `{"type":"json_object"}` | 一个 JSON 对象；对话里必须出现 "json" 字样 |
| `{"type":"json_schema","json_schema":{"name":…,"schema":…,"strict":true}}` | 符合该 Schema 的 JSON；strict 模式要求 `additionalProperties: false`，且所有属性都列进 `required` |

Chat Completions 各字段的处理方式：

| 字段 | 处理 |
| --- | --- |
| `max_tokens`、`max_completion_tokens`（至少 16）、`reasoning_effort`、`verbosity`、`tools`（含 `strict`）、`tool_choice`（`auto`、`none`、`required` 或指定函数）、`parallel_tool_calls`、`prompt_cache_key`、`stream_options.include_usage` | 传给模型 |
| `stop`（最多 4 个） | 网关自己执行：在第一个匹配处截断，`finish_reason` 为 `stop` |
| `temperature`、`top_p`、`presence_penalty`、`frequency_penalty`、`logit_bias`、`seed`、`user`、`safety_identifier`、`service_tier`、`metadata`、`prediction`、消息的 `name` | 校验取值范围后忽略：订阅端点不接受这些字段 |
| `n` 不为 1、`logprobs`/`top_logprobs`、音频输出、`web_search_options`、`store: true`、`functions`/`function_call` | 返回 HTTP 400，`error.param` 写明是哪个字段 |
| Chat Completions 规范以外的字段 | 忽略 |

网关会保持并复用到 Codex 的 WebSocket 连接，连续请求省掉 TLS 和升级握手。服务端已经受理的请求绝不会重发。WebSocket 建不起来时回退 HTTP SSE；设置了 `HTTPS_PROXY` 或 `ALL_PROXY` 时只用 SSE。

要让其它机器访问，用 `modelgate serve --bind` 绑定可达地址。网关是明文 HTTP，跨机器请走可信网络，或在前面加 HTTPS 反向代理。

## 开发

```sh
make check  # 格式检查、clippy、install.sh 语法检查和测试
```

代码与评审约定见 [Contributing](CONTRIBUTING.md)。modelgate 以 [MIT 协议](LICENSE) 开源。
