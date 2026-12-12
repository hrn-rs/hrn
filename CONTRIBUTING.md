# Contributing to `hrn`

Thanks for your interest in contributing to `hrn`!

`hrn` is a multi-agent ConPTY terminal multiplexer (`hrn-mux`) and modular Rust coding harness (whose standalone agent loop was originally inspired by [`oh-my-pi`](https://github.com/can1357/oh-my-pi)). The workspace enforces strict architectural boundaries and code hygiene checks so the codebase stays fast to build, easy to reason about, and safe to extend. See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the crate layout, [`docs/HRN_MUX_SPEC.md`](docs/HRN_MUX_SPEC.md) for ConPTY driver contracts, and [`docs/DAEMON_HTTP_API.md`](docs/DAEMON_HTTP_API.md) for the daemon HTTP contract.

## Prerequisites

- **Rust stable** (Edition 2024; see `rust-version` in [`Cargo.toml`](Cargo.toml)) with `rustfmt` and `clippy` components.
- **`git`** (required by `cargo xtask check` and worktree/checkpoint tests).

## Workspace Architecture & Rules

All architectural invariants are enforced mechanically by `cargo xtask check`:

1. **Layered dependency graph** ([`xtask/src/graph.rs`](xtask/src/graph.rs); external crates must be listed in [`deps.allow`](deps.allow)):
   - `hrn-kernel` - zero-I/O canonical IR, DAG types, and port traits. External deps: `serde`, `serde_json` only.
   - `hrn-harness` - core agent loop, compaction, subagents, discovery, scope enforcement. Depends on the kernel only.
   - `hrn-edge-*` - I/O adapters (HTTP, LLM, MCP, OAuth, IPC, AST, SQLite store, processes). `hrn-edge-ipc` holds the daemon wire contract.
   - `hrn-agents`, `hrn-mux` (`crates/engine/*`) - structured agent protocol clients and the multiplexer engine. May depend on kernel, harness, edge and each other; never on modules, frontends or binaries.
   - `hrn-mod-*` - removable feature modules registering tools/hooks/commands via `pub fn register(&mut Registry)`. Depend on kernel and edge only.
   - `hrn-tui` - terminal frontend. Depends on the kernel and `hrn-edge-ipc` only.
   - `crates/bins/*` - binary wiring (`hrn`, `hrn-ast`, `hrn-relay`).
2. **Removable modules:**
   - Never wire optional module features manually outside `crates/bins/harness/src/modules.rs`.
   - Use `cargo xtask module new <id>` and `cargo xtask module remove <id>` to add or remove modules.
   - If you add or change a module's wiring, verify `cargo xtask removability` and `cargo check -p hrn --no-default-features`.

## Before Opening a Pull Request

Run `just ci` (needs [`just`](https://github.com/casey/just)) or the same checks by hand from the repository root:

```bash
# 1. Formatting
cargo fmt --all --check

# 2. Architectural gate (crate graph, deps.allow, module feature isolation)
cargo xtask check

# 3. Clippy with default and all features (zero warnings)
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings

# 4. Minimal core build, workspace tests, rustdoc
cargo check -p hrn --no-default-features
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
```

`just ci` ends with `cargo xtask clean --auto`, which removes scratch files under `target/` and prunes `target/debug` once it grows past 8 GiB (plain `cargo xtask clean` always removes `target/debug`; `--all` empties `target/`). CI also runs `cargo xtask removability` as its own job; run it locally when you touch module wiring.

### Cross-Platform Tips (Windows & Linux)

- Tests run on both `ubuntu-latest` and `windows-latest` in GitHub Actions.
- For temporary `git init` test repositories, explicitly configure `core.autocrlf false` and `core.eol lf` so tests do not fail under Windows CRLF defaults.
- Avoid timing-dependent sleeps in async tests; wait on explicit state transitions or notifications instead.

## Security & Hygiene Guidelines

- **Respect credential & ToS guardrails:** as many providers are starting to ban users for such activities, it's best not to steal credentials from third-party CLI stores (`.gemini/`, `.claude/`, `.codex/`). Do not add consumer Google Gemini CLI / Antigravity OAuth client IDs or endpoints, as that would lead to the account getting banned (`crates/edge/http/src/guard.rs`).
- **Keep PRs focused:** one logical change per pull request, with unit or integration tests covering the behavior or bug fix.
- **Commit messages:** prefer [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `chore:`).

## Pull Request Process

1. Fork the repository and create a branch off `main`.
2. Make your changes and add/update tests.
3. Ensure `just ci` passes (and `cargo xtask removability` if you touched module wiring).
4. Open a pull request describing what changed, why, and how it was verified.
