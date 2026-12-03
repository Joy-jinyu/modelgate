# modelgate implementation guidelines

> Scope covers the Rust crate (`src/`, `tests/`) and `install.sh`.

## 1. General conventions

### 1.1 Naming

| Item | Convention | Example |
|------|------------|---------|
| Types and traits | PascalCase | `Provider`, `FakeCodex` |
| Functions, variables, and modules | snake_case | `start_gateway()`, `codex/auth.rs` |
| Constants | UPPER_SNAKE | `MAX_GENERATIONS` |
| Tests | `<topic>.rs` under `tests/`, shared helpers in `tests/support/` | `tests/gateway.rs` |

### 1.2 Size and complexity

- Aim for 200–400 lines per file, with a hard limit of 800. Keep functions to 50 lines or fewer and nesting to four levels or fewer.
- Split a module by responsibility when it grows too long, as `src/gateway/` and `src/codex/` already do.

### 1.3 Comments

Omit comments by default. Use them for conventions callers must follow, counterintuitive decisions someone might otherwise reverse, sources for magic numbers, and one-line pointers to the authoritative definition. Public items may have a one-line doc comment describing their purpose.

### 1.4 Immutability

- Prefer building new values over mutating shared ones. Keep shared state behind the types that own it and expose functions instead of public mutable fields.
- Name limits and timeouts as constants next to the code that uses them, such as `MAX_BODY` and `BODY_TIMEOUT` in `src/gateway/mod.rs`.

## 2. Rust

### 2.1 Structure

- `src/gateway/` serves the OpenAI-compatible HTTP API. `src/codex/` talks to the Codex subscription. `src/provider.rs` is the boundary between them; new subscriptions and API tokens plug in as further providers.
- `src/service.rs` runs the background service, and `src/home.rs` owns the state directory (`~/.modelgate`, or `MODELGATE_HOME`).

### 2.2 Error handling

- Do not swallow errors. Return them with context, and give users a message with a next step, such as signing in again with `modelgate login codex`.
- Avoid `unwrap()` and `expect()` on input from clients, upstream responses, and files. Return an OpenAI-style error that names the field in `error.param` for bad requests.

### 2.3 Dependencies

Check existing dependencies in `Cargo.toml` first. State the reason when adding a new one.

## 3. Tests

- Put integration tests in `tests/`. They start the real binary with `start_gateway` against `fake_codex` from `tests/support/`, so tests never contact OpenAI or ChatGPT.
- Use `home_with_credentials()` for a temporary state directory. Tests never read or write the real `~/.modelgate`.
- Assert on what a client can observe: HTTP status, response body, and streamed events.
- Run `make check` before submitting. It runs `cargo fmt --check`, `cargo clippy` with warnings as errors, `sh -n install.sh`, and `cargo test --locked`.

## 4. Git

- Format commits as `<type>(<scope>): <description>`. Use feat, fix, refactor, docs, test, chore, perf, or ci as the type, and a module name such as gateway, codex, service, or install as the scope.
- Stage only the files changed for the task and exclude `target/` from commits.
- Write commit subjects and bodies, PR titles and descriptions, review comments, and replies to review comments in English only.

## 5. Security

- Keep secrets out of the repository. Credentials live only in the state directory, created with `0700` directories and `0600` files.
- Keep tokens and API keys out of logs, error messages, and test output.
- Compare API keys in constant time, as `src/gateway/mod.rs` does.
- modelgate keeps its own Codex sign-in and never reads or changes the Codex CLI's.

## 6. AI-assisted development

- Read this file and `README.md` before starting.
- For changes that follow the same pattern in several places, implement and verify the change in one place before applying it elsewhere.
