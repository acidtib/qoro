# Qoro

Qoro is a local Rust proxy that lets Qoder Desktop use your OpenCode Go subscription. It adds the stable session header Go expects for each conversation, forwards your requests and API key, and streams replies back to Qoder.

![Direct requests to OpenCode Go fail with 400 MissingSessionID. With Qoro on 127.0.0.1:8787, Qoder sends Session-Id, Qoro adds x-opencode-session, and OpenCode Go streams the reply back.](docs/session-flow.jpg)

Tested with OpenCode Go in Qoder Desktop using Agent Teams.

## Build and install

Build the release binary with stable Rust (1.85+) and Cargo, then install it into `~/.local/bin`:

```bash
cargo build --release --locked
mkdir -p ~/.local/bin
install -m755 target/release/qoro ~/.local/bin/qoro
```

Ensure `~/.local/bin` is in your `PATH` to run `qoro` from any directory. If you prefer Cargo's bin directory (`~/.cargo/bin`), run `cargo install --path . --locked` instead.

You can also run `./target/release/qoro` directly from the repository without installing it.

## Set up Qoder

1. Start Qoro:

   ```bash
   qoro
   ```

2. In another terminal, list the available Go model IDs (`jq` extracts the IDs from the JSON response):

   ```bash
   curl -fsS http://127.0.0.1:8787/v1/models | jq -r '.data[].id'
   ```

3. In Qoder Desktop, open **Settings → Models → Add model** and enter:

   | Field | Value |
   | --- | --- |
   | Provider | OpenAI Compatible |
   | API type | Chat Completions API |
   | Base URL | `http://127.0.0.1:8787/v1` |
   | API key | Your OpenCode Go key |
   | Model ID | An ID from the list above, without the `opencode-go/` prefix |

4. Validate and save the model, then select it in chat.

Configure the key in Qoder. Qoro forwards the caller’s key on each request and does not store it.

## Configuration

Qoro binds only to `127.0.0.1` and forwards only to the official Go endpoints. Run it as your regular user. Any local process can reach `127.0.0.1:8787`, but chat inference requires a valid caller-supplied OpenCode Go key. On `Ctrl-C` or `SIGTERM`, Qoro stops accepting new connections and waits up to 10 seconds for active requests to drain.

| Environment variable | Default | What it controls |
| --- | --- | --- |
| `PROXY_PORT` | `8787` | Local port. Update the Qoder base URL if you change it. |
| `PROXY_MAX_BODY_BYTES` | `33554432` | Max chat request size (32 MiB). |
| `PROXY_BODY_TIMEOUT_SECS` | `30` | Time allowed to receive a chat request body. |
| `PROXY_CONNECT_TIMEOUT_SECS` | `10` | Upstream connect timeout. |
| `PROXY_READ_TIMEOUT_SECS` | `300` | Upstream read-idle timeout. |
| `PROXY_DIAGNOSTICS` | `false` | Log header names and redacted session fingerprints. |
| `RUST_LOG` | `warn,qoro=info` | Log filter. Set `RUST_LOG=qoro=debug` for per-request logs. |

## Logs

Qoro logs startup, shutdown, and upstream transport and stream warnings. It prints one request summary per minute when there is activity and reports any remaining counts on shutdown. Successful health checks do not count.

```text
INFO request summary chat_requests=24 model_lookups=2 rejected_requests=1 upstream_errors=0 stream_errors=0
```

Request and error counts can overlap. A chat can fail upstream, and a stream can fail after the response headers arrive.

For per-request logs, run `RUST_LOG=qoro=debug qoro`. To troubleshoot session headers, start Qoro with `PROXY_DIAGNOSTICS=true` to log header names and redacted session fingerprints.

![Terminal output showing Qoro running with RUST_LOG=qoro=debug on 127.0.0.1:8787, forwarding /v1/models and a qodercli chat request with session_source=qoder_session_id.](docs/console.png)

## Session handling

Verified with Qoder Desktop `0.6.11` (`qodercli 1.2.3`):

- Qoder sends a stable per-conversation `Session-Id` header on chat turns. Qoro derives a deterministic `x-opencode-session` value (`ses_qoder_<sha256>`) so the raw Qoder ID is not sent upstream.
- If a caller already sends a valid `x-opencode-session`, Qoro preserves it unchanged.
- Qoder's model validation check runs outside a conversation and omits `Session-Id`. Qoro recognizes its request shape and assigns a unique `ses_qoro_probe_<uuid>` per check. Ordinary sessionless chat requests return `400 missing_session`.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Qoder cannot connect | Run `curl -fsS http://127.0.0.1:8787/healthz`. If it works, check that the Qoder base URL includes `/v1`. |
| `400 missing_session` | If model validation fails, check your Qoder version against the version above. For chat, rerun with `PROXY_DIAGNOSTICS=true` and check whether Qoder sent `Session-Id`. |
| `401` or `403` from Go | Check the key, its workspace, and Go subscription access. Qoro passes through Go's error response. |
| `408 request_body_timeout` or `413 payload_too_large` | Check the upload deadline or body size limit in the configuration table. |
| `502 upstream_unreachable` or `504 upstream_timeout` | Check access to `opencode.ai`. Qoro does not use HTTP proxies from the environment. |

## Run as a systemd user service

The included unit runs `~/.local/bin/qoro`. After building, install the binary (if not already installed) and enable the service:

```bash
install -Dm755 target/release/qoro ~/.local/bin/qoro
install -Dm644 contrib/qoro.service ~/.config/systemd/user/qoro.service
systemctl --user daemon-reload
systemctl --user enable --now qoro
journalctl --user -u qoro -f
```

## Development

The tests use a local mock server and synthetic credentials.

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
```
