//! `hrn-mux` loopback `hrn tool` bridge exposing `hrn`'s read-only tools (plus `check` for
//! write-capable tabs) to external CLI tabs (`claude`, `codex`, `agy`, `shell`) over per-tab
//! bearer-authenticated `HRN_TOOL_SOCK`.
//!
//! Security & scoping invariants:
//! - Loopback-only (`127.0.0.1:0`) with a per-tab random bearer token (`ct_eq`).
//! - Read-only tabs/leaves receive `read_only_view()` only (never `check`, `edit`, `write`, `bash`).
//! - RW tabs receive `read_only_view()` + `check` (never `edit`, `write`, `apply_patch`, `bash`).
//! - `read` and `grep` run with `hashline_anchors = false` so external CLIs without hashline `edit`
//!   never pay anchor noise.
//! - Every call routes through [`AgentRuntime::call_tool_gated`] so permission mode, approval
//!   policy (`Deny` / critical command `force_prompt` / restricted folders), and hooks apply.

use hrn_edge_ipc::tool_cli::{self, Invocation};
use hrn_edge_ipc::{BridgeServer, Reply, ToolBridge, ct_eq, generate_token};
use hrn_edge_tools::args::{blocking, opt_str, required_str, summary_of};
use hrn_edge_tools::{
    FileReadTracker, GrepRequest, GrepStyle, is_web_url, read_sync_with_anchors, run_grep,
};
use hrn_harness::{AgentRuntime, ToolRegistry};
use hrn_kernel::serde_json::Value;
use hrn_kernel::{
    BoxFuture, CancelFlag, HrnError, PermissionMode, Result, Tool, ToolApproval, ToolContext,
    ToolEffect, ToolOutput, ToolSpec,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

/// Internal harness-loop tools that make no sense when invoked as standalone shell commands from
/// external CLI tabs.
const INTERNAL_LOOP_TOOLS: &[&str] = &[
    "ask",
    "goal",
    "task",
    "think",
    "tool_search",
    "wait",
    "yield",
];

struct TabToolBinding {
    token: String,
    cwd: PathBuf,
    read_only: bool,
}

type BindingMap = Arc<Mutex<HashMap<String, TabToolBinding>>>;

/// RAII handle representing one tab's or Tier C leaf's published `HRN_TOOL_SOCK` binding.
/// Dropping it immediately revokes the tab's bearer token.
pub(crate) struct TabToolPublication {
    id: String,
    token: String,
    sock: String,
    bindings: BindingMap,
}

impl TabToolPublication {
    /// Value to export in `HRN_TOOL_SOCK` (`<port>:<token>:<id>`).
    #[must_use]
    pub(crate) fn sock(&self) -> &str {
        &self.sock
    }
}

impl Drop for TabToolPublication {
    fn drop(&mut self) {
        let mut guard = self
            .bindings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard
            .get(&self.id)
            .is_some_and(|b| ct_eq(b.token.as_bytes(), self.token.as_bytes()))
        {
            guard.remove(&self.id);
        }
    }
}

/// Process-wide mux `hrn tool` bridge owning one loopback [`BridgeServer`] and a live table of
/// per-tab tool scopes and tokens.
pub(crate) struct MuxToolBridge {
    server: BridgeServer,
    bindings: BindingMap,
}

impl MuxToolBridge {
    /// Bind the loopback `hrn tool` bridge listener on `127.0.0.1:0`, or on the fixed port in
    /// `HRN_TOOL_BRIDGE_PORT` when a firewall only lets known loopback ports through.
    pub(crate) fn start(runtime: Arc<RwLock<AgentRuntime>>) -> Result<Self> {
        let bindings: BindingMap = Arc::new(Mutex::new(HashMap::new()));
        let handler = Arc::new(MuxBridgeHandler {
            runtime,
            bindings: Arc::clone(&bindings),
        });
        let port = std::env::var("HRN_TOOL_BRIDGE_PORT")
            .ok()
            .and_then(|v| v.trim().parse::<u16>().ok())
            .unwrap_or(0);
        let server = BridgeServer::start_per_request_auth(
            SocketAddr::from(([127, 0, 0, 1], port)),
            handler,
        )?;
        Ok(Self { server, bindings })
    }

    /// Publish a per-tab tool scope with a fresh random bearer token. Dropping the returned
    /// [`TabToolPublication`] revokes the token immediately.
    pub(crate) fn publish_tab(
        &self,
        id: &str,
        cwd: PathBuf,
        read_only: bool,
    ) -> Result<TabToolPublication> {
        let token = generate_token()?;
        let sock = format!("{}:{token}:{id}", self.server.addr().port());
        let mut guard = self
            .bindings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(
            id.to_owned(),
            TabToolBinding {
                token: token.clone(),
                cwd,
                read_only,
            },
        );
        Ok(TabToolPublication {
            id: id.to_owned(),
            token,
            sock,
            bindings: Arc::clone(&self.bindings),
        })
    }
}

/// Build the narrowed tool registry exposed over `hrn tool` for one mux tab or Tier C leaf.
fn build_tab_tool_registry(full: &ToolRegistry, read_only: bool) -> ToolRegistry {
    let mut reg = full.read_only_view();
    for internal in INTERNAL_LOOP_TOOLS {
        reg.remove(internal);
    }
    // Strip hashline anchors on `read` and `grep` so external CLIs (Claude/Codex/AGY) that lack
    // hrn's hashline `edit` tool receive clean file/match output.
    if let Some(orig_read) = reg.get("read") {
        reg.register(Arc::new(PlainReadTool {
            spec: orig_read.spec(),
            inner: orig_read,
            tracker: Arc::new(FileReadTracker::new()),
        }));
    }
    if let Some(orig_grep) = reg.get("grep") {
        reg.register(Arc::new(PlainGrepTool {
            spec: orig_grep.spec(),
        }));
    }
    if !read_only && let Some(check_tool) = full.get("check") {
        reg.register(check_tool);
    }
    reg
}

/// Build the narrowed MCP-only registry for `hrn acp-worker --mcp=daemon` over `HRN_TOOL_SOCK`.
///
/// Built strictly on top of [`build_tab_tool_registry`]:
/// - Read-only tabs (`read_only == true`) only see read-only `mcp__*` tools (mutating MCP tools
///   are never listed or callable).
/// - Write-capable tabs (`read_only == false`) see all `mcp__*` tools (never built-in `edit`,
///   `write`, or `bash`), with approval executed once inside the ACP worker before dialing.
fn build_tab_mcp_registry(full: &ToolRegistry, read_only: bool) -> ToolRegistry {
    let tab_reg = build_tab_tool_registry(full, read_only);
    let mut mcp = ToolRegistry::new();
    for name in tab_reg.names() {
        if name.starts_with("mcp__")
            && let Some(tool) = tab_reg.get(&name)
        {
            mcp.register(tool);
        }
    }
    if !read_only {
        for name in full.names() {
            if name.starts_with("mcp__")
                && mcp.get(&name).is_none()
                && let Some(tool) = full.get(&name)
            {
                mcp.register(tool);
            }
        }
    }
    mcp
}

async fn handle_mcp_proxy_request(
    current: AgentRuntime,
    cid: &str,
    default_cwd: PathBuf,
    read_only: bool,
    mode: &str,
    line: &Value,
    cancel: CancelFlag,
) -> Reply {
    let mcp_reg = build_tab_mcp_registry(current.tools(), read_only);
    if mode == "mcp_list" {
        let mut items: Vec<Value> = mcp_reg
            .specs()
            .into_iter()
            .filter_map(|spec| {
                let tool = mcp_reg.get(&spec.name)?;
                Some(serde_json::json!({
                    "name": spec.name,
                    "description": spec.description,
                    "parameters": spec.parameters,
                    "mutating": !matches!(tool.effect(), ToolEffect::ReadOnly),
                }))
            })
            .collect();
        items.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        return match serde_json::to_vec(&items) {
            Ok(stdout) => Reply {
                code: 0,
                stdout,
                stderr: Vec::new(),
            },
            Err(err) => Reply::err(1, format!("serialize mcp_list: {err}\n")),
        };
    }

    let name = line.get("tool").and_then(Value::as_str).unwrap_or("");
    if !name.starts_with("mcp__") || mcp_reg.get(name).is_none() {
        return Reply::err(
            2,
            format!("hrn mcp proxy: `{name}` is not permitted for this tab\n"),
        );
    }
    let args = line
        .get("args")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let call_cwd = line
        .get("cwd")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or(default_cwd);
    let perm = if read_only {
        PermissionMode::Plan
    } else {
        PermissionMode::Yolo
    };
    let runtime = current.with_tools(mcp_reg);
    let session_id = format!("mux-mcp-{cid}");
    let output = runtime
        .call_tool_gated(&session_id, &call_cwd, perm, name, args, cancel)
        .await
        .unwrap_or_else(|err| ToolOutput::err(err.to_string()));
    let payload = serde_json::json!({
        "content": output.content,
        "is_error": output.is_error,
        "notice": output.notice,
    });
    match serde_json::to_vec(&payload) {
        Ok(stdout) => Reply {
            code: u8::from(output.is_error),
            stdout,
            stderr: Vec::new(),
        },
        Err(err) => Reply::err(1, format!("serialize mcp_call output: {err}\n")),
    }
}

/// `read` wrapper that delegates web URLs to the registered `read` tool and reads local files /
/// internal URLs with `hashline_anchors = false`.
struct PlainReadTool {
    spec: ToolSpec,
    inner: Arc<dyn Tool>,
    tracker: Arc<FileReadTracker>,
}

impl Tool for PlainReadTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn approval(&self, _args: &Value) -> ToolApproval {
        ToolApproval::read()
    }

    fn summarize_call(&self, args: &Value) -> String {
        summary_of(args, "path")
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let tracker = Arc::clone(&self.tracker);
        let inner = Arc::clone(&self.inner);
        let ctx = ctx.clone();
        Box::pin(async move {
            let raw = required_str(&args, "path", "read")?.to_owned();
            if is_web_url(&raw) {
                return inner.execute(&ctx, args).await;
            }
            blocking("read", move || {
                read_sync_with_anchors(&tracker, &ctx, &raw, false)
            })
            .await
        })
    }
}

/// `grep` wrapper that always runs with `hashline: false`.
struct PlainGrepTool {
    spec: ToolSpec,
}

impl Tool for PlainGrepTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn summarize_call(&self, args: &Value) -> String {
        summary_of(args, "pattern")
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let cwd = ctx.cwd.clone();
        let cancel = ctx.cancel.clone();
        Box::pin(async move {
            let pattern = required_str(&args, "pattern", "grep")?.to_owned();
            let path = opt_str(&args, "path").map(str::to_owned);
            let skip = match args.get("skip") {
                None | Some(Value::Null) => 0,
                Some(Value::Number(n)) => n
                    .as_u64()
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or_else(|| HrnError::Tool("Skip must be a whole number of files".into()))?,
                Some(_) => return Err(HrnError::Tool("Skip must be a number".into())),
            };
            let case_sensitive = args.get("case").and_then(Value::as_bool).unwrap_or(true);
            let gitignore = args
                .get("gitignore")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let style = GrepStyle {
                hashline: false,
                context_before: 0,
                context_after: 0,
            };
            blocking("grep", move || {
                let req = GrepRequest {
                    pattern: &pattern,
                    path: path.as_deref(),
                    case_sensitive,
                    gitignore,
                    skip,
                };
                run_grep(&cwd, &req, style, &cancel)
            })
            .await
        })
    }
}

struct MuxBridgeHandler {
    runtime: Arc<RwLock<AgentRuntime>>,
    bindings: BindingMap,
}

impl ToolBridge for MuxBridgeHandler {
    fn handle(&self, request: String, cancel: CancelFlag) -> BoxFuture<Result<Reply>> {
        let runtime = Arc::clone(&self.runtime);
        let bindings = Arc::clone(&self.bindings);
        Box::pin(async move {
            let line = serde_json::from_str::<Value>(&request)
                .map_err(|e| HrnError::Tool(format!("bad tool-bridge request: {e}")))?;
            Ok(answer_request(&runtime, &bindings, &line, cancel).await)
        })
    }
}

async fn answer_request(
    shared_runtime: &Arc<RwLock<AgentRuntime>>,
    bindings: &BindingMap,
    line: &Value,
    cancel: CancelFlag,
) -> Reply {
    let cid = line
        .get("cid_str")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            line.get("cid")
                .and_then(Value::as_u64)
                .map(|n| n.to_string())
        })
        .unwrap_or_default();
    let token = line.get("token").and_then(Value::as_str).unwrap_or("");
    let auth = {
        let guard = bindings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(&cid).and_then(|b| {
            ct_eq(token.as_bytes(), b.token.as_bytes()).then(|| (b.cwd.clone(), b.read_only))
        })
    };
    let Some((default_cwd, read_only)) = auth else {
        return Reply::err(2, "hrn tool: missing or invalid token\n");
    };
    // Read the latest shared `AgentRuntime` so tabs created before async MCP warmup still observe
    // warmed-up MCP tools on subsequent `hrn tool` and `--mcp=daemon` proxy calls.
    let current = shared_runtime
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some(mode) = line.get("mode").and_then(Value::as_str)
        && matches!(mode, "mcp_list" | "mcp_call")
    {
        return handle_mcp_proxy_request(current, &cid, default_cwd, read_only, mode, line, cancel)
            .await;
    }
    let runtime = {
        let tools = build_tab_tool_registry(current.tools(), read_only);
        current.with_tools(tools)
    };

    let name = line.get("tool").and_then(Value::as_str).unwrap_or("");
    if name.is_empty() {
        return render_tool_list(runtime.tools());
    }
    let Some(tool) = runtime.tools().get(name) else {
        let mut names = runtime.tools().names();
        names.sort();
        return Reply::err(
            2,
            format!(
                "hrn tool: `{name}` is not available in this tab. Available: {}\n",
                names.join(", ")
            ),
        );
    };
    let spec = tool.spec();
    let argv: Vec<String> = line
        .get("argv")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    let files: BTreeMap<usize, String> = line
        .get("files")
        .and_then(Value::as_object)
        .map(|map| {
            map.iter()
                .filter_map(|(k, v)| Some((k.parse().ok()?, v.as_str()?.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let fields = match tool_cli::parse(&spec.parameters, &argv, &files) {
        Ok(Invocation::Help) => {
            return Reply {
                code: 0,
                stdout: tool_cli::help(name, &spec.description, &spec.parameters).into_bytes(),
                stderr: Vec::new(),
            };
        }
        Ok(Invocation::Call(fields)) => fields,
        Err(err) => return Reply::err(2, format!("hrn tool {name}: {err}\n")),
    };

    let call_cwd = line
        .get("cwd")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or(default_cwd);
    let perm = if read_only {
        PermissionMode::Plan
    } else {
        PermissionMode::Yolo
    };
    let session_id = format!("mux-tool-{cid}");
    let output = runtime
        .call_tool_gated(&session_id, &call_cwd, perm, name, fields, cancel)
        .await
        .unwrap_or_else(|err| ToolOutput::err(err.to_string()));
    render_output(&output)
}

fn render_tool_list(tools: &ToolRegistry) -> Reply {
    let mut specs = tools.specs();
    specs.sort_by(|a, b| a.name.cmp(&b.name));
    let mut out = String::from("usage: hrn tool <tool> [arguments]\n\nAvailable tools:\n");
    for spec in specs {
        let summary = spec.description.lines().next().unwrap_or_default().trim();
        let _ = writeln!(out, "  {:<20} {summary}", spec.name);
    }
    out.push_str("\nRun `hrn tool <tool> --help` for flags.\n");
    Reply {
        code: 0,
        stdout: out.into_bytes(),
        stderr: Vec::new(),
    }
}

fn render_output(output: &ToolOutput) -> Reply {
    let mut text = output.content.clone();
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    if let Some(notice) = output.notice.as_deref()
        && !notice.trim().is_empty()
    {
        let _ = writeln!(text, "{notice}");
    }
    let body = text.into_bytes();
    if output.is_error {
        Reply {
            code: 1,
            stdout: Vec::new(),
            stderr: body,
        }
    } else {
        Reply {
            code: 0,
            stdout: body,
            stderr: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_edge_ipc::call_bridge;
    use hrn_edge_store::SqliteStore;
    use hrn_edge_tools::StdWorkspaceFs;
    use hrn_harness::HarnessConfig;
    use hrn_kernel::{LlmProvider, LlmRequest, LlmResponse, ModelInfo, ScopedFuture};
    use serde_json::json;
    use std::path::Path;

    struct DummyLlm;
    impl LlmProvider for DummyLlm {
        fn stream_chat<'a>(
            &'a self,
            _req: &'a LlmRequest,
            _cancel: &'a CancelFlag,
            _sink: &'a dyn hrn_kernel::ChunkSink,
        ) -> ScopedFuture<'a, Result<LlmResponse>> {
            Box::pin(async { Err(HrnError::Internal("unused".into())) })
        }
        fn models(&self) -> Vec<ModelInfo> {
            Vec::new()
        }
    }

    struct StubTool {
        name: &'static str,
        effect: ToolEffect,
        reply: &'static str,
    }

    impl Tool for StubTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.name.to_owned(),
                description: format!("Stub {} tool.", self.name),
                parameters: json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" },
                        "pattern": { "type": "string" },
                        "command": { "type": "string" }
                    }
                }),
            }
        }
        fn effect(&self) -> ToolEffect {
            self.effect
        }
        fn execute(&self, _ctx: &ToolContext, _args: Value) -> BoxFuture<Result<ToolOutput>> {
            let reply = self.reply.to_owned();
            Box::pin(async move { Ok(ToolOutput::ok(reply)) })
        }
    }

    fn make_runtime() -> AgentRuntime {
        let mut reg = ToolRegistry::new();
        reg.register(Arc::new(StubTool {
            name: "read",
            effect: ToolEffect::ReadOnly,
            reply: "unused-plain-override",
        }));
        reg.register(Arc::new(StubTool {
            name: "grep",
            effect: ToolEffect::ReadOnly,
            reply: "unused-plain-override",
        }));
        reg.register(Arc::new(StubTool {
            name: "check",
            effect: ToolEffect::Mutating,
            reply: "PASS (1ms): stub check",
        }));
        reg.register(Arc::new(StubTool {
            name: "edit",
            effect: ToolEffect::Mutating,
            reply: "edited",
        }));
        reg.register(Arc::new(StubTool {
            name: "write",
            effect: ToolEffect::Mutating,
            reply: "written",
        }));
        reg.register(Arc::new(StubTool {
            name: "bash",
            effect: ToolEffect::Mutating,
            reply: "ran bash",
        }));
        reg.register(Arc::new(StubTool {
            name: "think",
            effect: ToolEffect::ReadOnly,
            reply: "thought",
        }));
        AgentRuntime::new(
            Arc::new(DummyLlm),
            Arc::new(SqliteStore::open_in_memory().expect("mem store")),
            reg,
            Arc::new(StdWorkspaceFs),
            HarnessConfig::default(),
        )
    }

    fn dial(sock: &str, tool: &str, argv: &[&str], cwd: &Path) -> Reply {
        let parts: Vec<&str> = sock.splitn(3, ':').collect();
        let [port_s, token, cid] = parts.as_slice() else {
            panic!("invalid sock: {sock}");
        };
        let port: u16 = port_s.parse().expect("port");
        let req = json!({
            "token": token,
            "cid": 0,
            "cid_str": cid,
            "cwd": cwd.to_string_lossy(),
            "tool": tool,
            "argv": argv,
            "files": {},
        });
        call_bridge(SocketAddr::from(([127, 0, 0, 1], port)), &req.to_string()).expect("bridge")
    }

    #[test]
    fn rw_and_ro_tabs_enforce_tool_scope_plain_read_and_per_tab_tokens() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio rt");
        let dir = std::env::temp_dir().join(format!("hrn-tool-bridge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(dir.join("sample.rs"), "fn alpha() {}\nfn beta() {}\n").expect("write");

        let shared = Arc::new(RwLock::new(make_runtime()));
        let bridge =
            rt.block_on(async { MuxToolBridge::start(Arc::clone(&shared)).expect("bridge") });
        let rw = bridge
            .publish_tab("tab_1", dir.clone(), false)
            .expect("publish rw");
        let ro = bridge
            .publish_tab("tab_1:sub_01", dir.clone(), true)
            .expect("publish ro");

        // Bare `hrn tool` lists allowed tools (`check` in RW, absent in RO; `edit`/`bash`/`think` never).
        let rw_list = dial(rw.sock(), "", &[], &dir);
        assert_eq!(rw_list.code, 0);
        let rw_list_txt = String::from_utf8_lossy(&rw_list.stdout);
        assert!(rw_list_txt.contains("check"), "{rw_list_txt}");
        assert!(rw_list_txt.contains("read"), "{rw_list_txt}");
        assert!(!rw_list_txt.contains("edit"), "{rw_list_txt}");
        assert!(!rw_list_txt.contains("bash"), "{rw_list_txt}");
        assert!(!rw_list_txt.contains("think"), "{rw_list_txt}");

        let leaf_list = dial(ro.sock(), "", &[], &dir);
        assert_eq!(leaf_list.code, 0);
        let leaf_list_txt = String::from_utf8_lossy(&leaf_list.stdout);
        assert!(!leaf_list_txt.contains("check"), "{leaf_list_txt}");
        assert!(leaf_list_txt.contains("read"), "{leaf_list_txt}");

        // Plain read has line numbers (`1|...`) but NO hashline `#tag` anchors (`1#ab|`).
        let read_out = dial(rw.sock(), "read", &["--path", "sample.rs"], &dir);
        assert_eq!(
            read_out.code,
            0,
            "{}",
            String::from_utf8_lossy(&read_out.stderr)
        );
        let read_txt = String::from_utf8_lossy(&read_out.stdout);
        assert!(read_txt.contains("1|fn alpha()"), "{read_txt}");
        assert!(
            !read_txt.contains("1#"),
            "must omit hashline anchors: {read_txt}"
        );

        // RW tab can call `check`, cannot call `edit`/`write`/`bash`.
        let chk = dial(rw.sock(), "check", &["--command", "cargo test"], &dir);
        assert_eq!(chk.code, 0, "{}", String::from_utf8_lossy(&chk.stderr));
        assert!(String::from_utf8_lossy(&chk.stdout).contains("PASS"));
        for blocked in ["edit", "write", "bash"] {
            let resp = dial(rw.sock(), blocked, &[], &dir);
            assert_eq!(resp.code, 2, "{blocked} must be refused");
        }

        // RO leaf cannot call `check`.
        let ro_chk = dial(ro.sock(), "check", &["--command", "cargo test"], &dir);
        assert_eq!(ro_chk.code, 2, "RO leaf must not access check");

        // Cross-tab token is refused with exit 2.
        let rw_parts: Vec<&str> = rw.sock().splitn(3, ':').collect();
        let leaf_parts: Vec<&str> = ro.sock().splitn(3, ':').collect();
        let ([rw_port, _, rw_cid], [_, leaf_tok, _]) = (rw_parts.as_slice(), leaf_parts.as_slice())
        else {
            panic!("invalid sock format");
        };
        let forged = format!("{rw_port}:{leaf_tok}:{rw_cid}");
        let denied = dial(&forged, "read", &["--path", "sample.rs"], &dir);
        assert_eq!(denied.code, 2);
        assert!(String::from_utf8_lossy(&denied.stderr).contains("token"));

        // Dropping publication revokes access immediately.
        let rw_sock = rw.sock().to_owned();
        drop(rw);
        let revoked = dial(&rw_sock, "read", &["--path", "sample.rs"], &dir);
        assert_eq!(revoked.code, 2);

        rt.shutdown_background();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn published_tab_sees_mcp_tools_after_async_runtime_swap() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio rt");
        let dir = std::env::temp_dir().join(format!("hrn-tool-bridge-mcp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");

        let shared = Arc::new(RwLock::new(make_runtime()));
        let bridge =
            rt.block_on(async { MuxToolBridge::start(Arc::clone(&shared)).expect("bridge") });
        let rw = bridge
            .publish_tab("tab_warm", dir.clone(), false)
            .expect("publish tab");

        // Before async MCP warmup, `mcp__docs__search` is absent.
        let before = dial(rw.sock(), "mcp__docs__search", &[], &dir);
        assert_eq!(before.code, 2);

        // Simulate daemon MCP warmup swapping the shared `AgentRuntime`.
        let mut updated_tools = make_runtime().tools().clone();
        updated_tools.register(Arc::new(StubTool {
            name: "mcp__docs__search",
            effect: ToolEffect::ReadOnly,
            reply: "mcp-doc-hit",
        }));
        let rebuilt = make_runtime().with_tools(updated_tools);
        *shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rebuilt;

        // Already-published tab sees the newly registered read-only MCP tool immediately.
        let after = dial(rw.sock(), "mcp__docs__search", &[], &dir);
        assert_eq!(after.code, 0, "{}", String::from_utf8_lossy(&after.stderr));
        assert!(
            String::from_utf8_lossy(&after.stdout).contains("mcp-doc-hit"),
            "{}",
            String::from_utf8_lossy(&after.stdout)
        );

        rt.shutdown_background();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mcp_proxy_mode_enforces_per_tab_read_only_scope_and_blocks_non_mcp_tools() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio rt");
        let dir = std::env::temp_dir().join(format!("hrn-tool-bridge-p02-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");

        let mut tools = make_runtime().tools().clone();
        tools.register(Arc::new(StubTool {
            name: "mcp__docs__read",
            effect: ToolEffect::ReadOnly,
            reply: "ro-doc",
        }));
        tools.register(Arc::new(StubTool {
            name: "mcp__gh__create_issue",
            effect: ToolEffect::Mutating,
            reply: "created-issue",
        }));
        let shared = Arc::new(RwLock::new(make_runtime().with_tools(tools)));
        let bridge =
            rt.block_on(async { MuxToolBridge::start(Arc::clone(&shared)).expect("bridge") });
        let rw = bridge
            .publish_tab("tab_rw", dir.clone(), false)
            .expect("publish rw");
        let ro = bridge
            .publish_tab("tab_ro", dir.clone(), true)
            .expect("publish ro");

        let call_raw = |sock: &str, mut body: Value| -> Reply {
            let parts: Vec<&str> = sock.splitn(3, ':').collect();
            let [port, tok, cid] = parts.as_slice() else {
                panic!("bad sock");
            };
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
            body["token"] = json!(tok);
            body["cid_str"] = json!(cid);
            body["cwd"] = json!(dir.to_string_lossy());
            call_bridge(addr, &body.to_string()).expect("call_bridge")
        };

        // RO tab only sees read-only MCP tool and cannot call mutating MCP tool.
        let readonly_list = call_raw(ro.sock(), json!({ "mode": "mcp_list" }));
        assert_eq!(readonly_list.code, 0);
        let readonly_items: Vec<Value> =
            serde_json::from_slice(&readonly_list.stdout).expect("parse ro list");
        assert_eq!(readonly_items.len(), 1);
        assert_eq!(readonly_items[0]["name"], "mcp__docs__read");
        assert_eq!(readonly_items[0]["mutating"], false);

        let readonly_mut_resp = call_raw(
            ro.sock(),
            json!({ "mode": "mcp_call", "tool": "mcp__gh__create_issue", "args": {} }),
        );
        assert_eq!(
            readonly_mut_resp.code, 2,
            "RO tab must refuse mutating MCP tool"
        );

        // RW tab sees both MCP tools, executes mutating MCP, and still blocks built-in `bash`.
        let writable_list = call_raw(rw.sock(), json!({ "mode": "mcp_list" }));
        assert_eq!(writable_list.code, 0);
        let writable_items: Vec<Value> =
            serde_json::from_slice(&writable_list.stdout).expect("parse rw list");
        assert_eq!(writable_items.len(), 2);

        let writable_mut_resp = call_raw(
            rw.sock(),
            json!({ "mode": "mcp_call", "tool": "mcp__gh__create_issue", "args": {} }),
        );
        assert_eq!(writable_mut_resp.code, 0);
        let parsed_out: Value =
            serde_json::from_slice(&writable_mut_resp.stdout).expect("parse mcp_call");
        assert_eq!(parsed_out["content"], "created-issue");
        assert_eq!(parsed_out["is_error"], false);

        let rw_bash = call_raw(
            rw.sock(),
            json!({ "mode": "mcp_call", "tool": "bash", "args": {} }),
        );
        assert_eq!(rw_bash.code, 2, "mcp_call must never expose built-in bash");

        rt.shutdown_background();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
