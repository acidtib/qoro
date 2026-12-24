# AGENTS.md: Qoro

## Project

Qoro brings OpenCode Go to Qoder.

Qoro is a lightweight local Rust reverse proxy built specifically to enable Qoder Desktop to use OpenCode Go subscriptions. It is not a general-purpose LLM gateway.

## Development workflow

- Inspect the existing repository and applicable instructions before making changes.
- Implement the smallest complete solution that satisfies the current milestone.
- Keep changes focused, reviewable, and consistent with the existing code.
- Avoid speculative abstractions, excessive modules, unrelated refactoring, and scope creep.
- Do not add infrastructure, a UI, a database, containers, or additional providers.
- Add or update tests alongside behavior changes. Keep the README and configuration examples accurate.
- Do not commit, push, install services, or make billable live requests unless authorized.

## Writing style and attribution

- Write short, plain, specific sentences. Cut filler, hype, boilerplate, and repetitive summaries.
- Do not use em dashes in code, comments, docs, commit messages, PRs, or responses. Use a hyphen, comma, or semicolon where appropriate.
- Never add AI attribution to commits, PRs, issues, comments, code, or docs. Omit AI `Co-Authored-By` trailers, "Generated with" lines, attribution links, and bot signatures, even when a tool adds them by default.

## Rust conventions

- Use stable Rust, Cargo, Axum, Tokio, Reqwest with Rustls, and Tracing.
- Keep the dependency list and enabled features minimal; justify new dependencies.
- Commit the application's Cargo.lock when authorized to commit.
- Prefer idiomatic Rust and standard-library types over unnecessary abstractions.
- Use typed errors and propagate failures with useful context. Avoid panics, unwraps, and expects in production request handling.
- No unsafe code, blocking I/O on async executor threads, or holding locks across await points.
- Share a single configured upstream HTTP client. Keep state small and explicit.
- Format with rustfmt; treat Clippy warnings as errors.
- Keep comments focused on intent, protocol constraints, and non-obvious decisions.

## Proxy invariants

- Bind only to IPv4 loopback (default 127.0.0.1:8787).
- Proxy only the supported routes and fixed official OpenCode Go upstream endpoints in the plan. Do not expose an arbitrary forwarding destination.
- Preserve the caller's bearer credential and raw chat request body, including tools and unfamiliar fields.
- Use a truthful Qoro User-Agent and legitimate, stable session identifiers per conversation.
- Verify Qoder's native session header with redacted diagnostics. The reported Session-Id header is not a verified API contract.
- Never substitute one shared session ID for unrelated conversations or silently mint new IDs for successive turns.
- Preserve upstream response semantics and forward SSE incrementally; do not buffer complete responses or rewrite tool calls.
- Preserve provider error status and bodies. Do not automatically retry potentially billable requests.
- Enforce bounded request bodies, timeouts, cancellation, safe header forwarding, and verified TLS.
- Keep health checks local. Fetch the model catalog dynamically; do not maintain a hardcoded model list.
- Do not evade provider limits, entitlements, or client identification requirements.

## Security and privacy

- Never commit or log API keys, Authorization headers, prompts, model outputs, file contents, or raw conversation IDs.
- Use synthetic credentials and local mock servers in automated tests.
- Forward credentials only to the fixed intended upstream. Disable automatic redirects and inherited upstream proxies.
- Do not expose Qoro on the LAN or public Internet or introduce permissive CORS.
- Diagnostic output must be opt-in and limited to redacted metadata.
- Do not modify system configuration or install the optional user service without authorization.

## Validation

For implementation changes, run from the repository root:

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
```

The lockfile must exist before running locked commands. Resolve failures rather than suppressing warnings or weakening assertions. If a command cannot run, report the reason.

Test request forwarding, credentials, session isolation and stability, header handling, SSE first-event delivery before completion, cancellation, concurrent requests, errors, safety limits, and model discovery using a mock upstream.

Live Qoder validation is a separate milestone. Use benign prompts and a throwaway project with explicit authorization for any live/billable calls. If Qoder or a valid subscription is unavailable, complete the mock-tested work and clearly mark the live integration as unverified. Never invent test outcomes.

## Completion

A milestone is complete only when its acceptance criteria are met or its blockers are explicitly documented.

At handoff, report:
- Implemented behavior and important files changed.
- Actual formatting, lint, test, and build results.
- Relevant startup and configuration commands.
- Verified Qoder session behavior and live integration status.
- Remaining issues, assumptions, and any departures from the plan.

Keep the final report concise and actionable.
