//! Configuration schema and validation for `~/.harness/relay.toml`.

use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Delivery policy governing how a relay source acts on routed `side-query` answers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeliveryMode {
    /// Observe, route, and record side-query digests locally without creating drafts or posting.
    Passive,
    /// Default safe mode: persist redacted answers into `relay_drafts` until human approval.
    #[default]
    Assisted,
    /// Explicit opt-in: automatically post redacted answers after lease, policy, and DLP checks.
    #[serde(alias = "auto_reply")]
    AutoReply,
}

impl DeliveryMode {
    /// Canonical lowercase label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Passive => "passive",
            Self::Assisted => "assisted",
            Self::AutoReply => "auto-reply",
        }
    }
}

/// Supported external chat/tracker adapter implementations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    /// Universal SSE + HTTP REST/JSON-RPC tracker connector.
    #[default]
    SseTracker,
    /// Local loopback/in-memory or JSONL-file mock adapter for testing and offline demos.
    LoopbackMock,
}

/// Explicit keyword/label routing rule evaluated at Router Level 3.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillRouteRule {
    /// Case-insensitive keywords matched against event title + body.
    #[serde(default)]
    pub keywords: Vec<String>,
    /// Case-insensitive labels matched against event/thread labels.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Target workspace identifier (must also appear in `workspace_allowlist`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Optional `SKILL.md` name passed to `side-query`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill: Option<String>,
    /// Optional case-insensitive substring matched against candidate tab titles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tab_title_contains: Option<String>,
}

const fn default_true() -> bool {
    true
}

fn default_events_path() -> String {
    "/events".to_owned()
}

fn default_thread_path_template() -> String {
    "/threads/{thread_id}".to_owned()
}

fn default_claim_path_template() -> String {
    "/threads/{thread_id}/claim".to_owned()
}

fn default_reply_path_template() -> String {
    "/threads/{thread_id}/replies".to_owned()
}

fn default_auth_header() -> String {
    "Authorization".to_owned()
}

fn default_auth_prefix() -> String {
    "Bearer ".to_owned()
}

fn default_bot_author_id() -> String {
    "hrn-relay".to_owned()
}

fn default_self_marker() -> String {
    "[hrn-relay]".to_owned()
}

const fn default_max_replies_per_thread() -> u32 {
    3
}

const fn default_thread_cooldown_secs() -> u64 {
    60
}

const fn default_max_replies_per_minute() -> u32 {
    10
}

const fn default_lease_ttl_secs() -> u64 {
    120
}

const fn default_reconnect_base_ms() -> u64 {
    500
}

const fn default_reconnect_max_ms() -> u64 {
    30_000
}

const fn default_sse_idle_timeout_secs() -> u64 {
    90
}

/// Configuration for one chat/tracker source in `[[sources]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique stable identifier for this source (e.g. `keel-work`).
    pub id: String,
    /// Adapter implementation (`sse_tracker` or `loopback_mock`).
    #[serde(default)]
    pub kind: SourceKind,
    /// Whether this source is enabled during `hrn relay run`.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Base HTTP/HTTPS URL for `sse_tracker`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// SSE events path relative to `base_url` (default `/events`).
    #[serde(default = "default_events_path")]
    pub events_path: String,
    /// REST path template for `fetch_thread` (default `/threads/{thread_id}`).
    #[serde(default = "default_thread_path_template")]
    pub thread_path_template: String,
    /// REST path template for `claim_reply` (default `/threads/{thread_id}/claim`).
    #[serde(default = "default_claim_path_template")]
    pub claim_path_template: String,
    /// REST path template for `post_reply` (default `/threads/{thread_id}/replies`).
    #[serde(default = "default_reply_path_template")]
    pub reply_path_template: String,
    /// Optional JSON-RPC 2.0 endpoint path (when set, `fetch_thread`/`claim_reply`/`post_reply`
    /// use JSON-RPC 2.0 POST requests instead of REST templates).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_path: Option<String>,
    /// Environment variable holding the source API token (never stored verbatim in config).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// HTTP header carrying credentials (default `Authorization`).
    #[serde(default = "default_auth_header")]
    pub auth_header: String,
    /// Prefix prepended to the token value (default `"Bearer "`).
    #[serde(default = "default_auth_prefix")]
    pub auth_prefix: String,
    /// Optional JSONL events file for `loopback_mock`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mock_events_file: Option<PathBuf>,
    /// Bot/agent author identifier whose own messages are always ignored (anti-loop).
    #[serde(default = "default_bot_author_id")]
    pub bot_author_id: String,
    /// Delivery policy (`passive`, `assisted` [default], or `auto-reply`).
    #[serde(default)]
    pub delivery_mode: DeliveryMode,
    /// Strict per-source workspace allowlist; **empty fails closed** (denies all workspaces).
    #[serde(default)]
    pub workspace_allowlist: Vec<String>,
    /// Allow Level 4 fallback to L3 Global Director `#0` (default `false` to prevent cross-workspace
    /// leakage).
    #[serde(default)]
    pub allow_director_fallback: bool,
    /// Maximum local read-only tool calls passed to `side-query` (default `0`, capped at `4`).
    #[serde(default)]
    pub max_tool_calls: usize,
    /// Optional model/provider override passed to `side-query`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_override: Option<String>,
    /// Maximum replies permitted per thread (anti-loop budget).
    #[serde(default = "default_max_replies_per_thread")]
    pub max_replies_per_thread: u32,
    /// Minimum seconds between consecutive replies in the same thread.
    #[serde(default = "default_thread_cooldown_secs")]
    pub thread_cooldown_secs: u64,
    /// Maximum replies permitted per rolling 60-second window across this source.
    #[serde(default = "default_max_replies_per_minute")]
    pub max_replies_per_minute: u32,
    /// Upstream `claim_reply` lease TTL in seconds.
    #[serde(default = "default_lease_ttl_secs")]
    pub lease_ttl_secs: u64,
    /// Ignore messages flagged `author_is_bot = true` (default `true`).
    #[serde(default = "default_true")]
    pub ignore_bots: bool,
    /// Additional author IDs always ignored.
    #[serde(default)]
    pub ignore_authors: Vec<String>,
    /// Marker string identifying relay-authored replies so echo loops are dropped.
    #[serde(default = "default_self_marker")]
    pub self_marker: String,
    /// Initial SSE reconnect backoff delay in milliseconds.
    #[serde(default = "default_reconnect_base_ms")]
    pub reconnect_base_ms: u64,
    /// Maximum SSE reconnect backoff delay in milliseconds.
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
    /// Idle read timeout in seconds on an open SSE stream before triggering reconnect.
    #[serde(default = "default_sse_idle_timeout_secs")]
    pub sse_idle_timeout_secs: u64,
    /// Explicit keyword/label routing rules evaluated at Router Level 3.
    #[serde(default)]
    pub skill_routes: Vec<SkillRouteRule>,
}

impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            id: "default".to_owned(),
            kind: SourceKind::SseTracker,
            enabled: true,
            base_url: None,
            events_path: default_events_path(),
            thread_path_template: default_thread_path_template(),
            claim_path_template: default_claim_path_template(),
            reply_path_template: default_reply_path_template(),
            rpc_path: None,
            token_env: None,
            auth_header: default_auth_header(),
            auth_prefix: default_auth_prefix(),
            mock_events_file: None,
            bot_author_id: default_bot_author_id(),
            delivery_mode: DeliveryMode::Assisted,
            workspace_allowlist: Vec::new(),
            allow_director_fallback: false,
            max_tool_calls: 0,
            provider_override: None,
            max_replies_per_thread: default_max_replies_per_thread(),
            thread_cooldown_secs: default_thread_cooldown_secs(),
            max_replies_per_minute: default_max_replies_per_minute(),
            lease_ttl_secs: default_lease_ttl_secs(),
            ignore_bots: true,
            ignore_authors: Vec::new(),
            self_marker: default_self_marker(),
            reconnect_base_ms: default_reconnect_base_ms(),
            reconnect_max_ms: default_reconnect_max_ms(),
            sse_idle_timeout_secs: default_sse_idle_timeout_secs(),
            skill_routes: Vec::new(),
        }
    }
}

/// Loopback connection settings for reaching `hrn daemon`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonConnectionConfig {
    /// Optional explicit path to daemon `run.json` (defaults to `<app_data_dir>/run.json`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_file: Option<PathBuf>,
    /// Optional explicit loopback URL (e.g. `http://127.0.0.1:41234`), used together with `token_env`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Environment variable holding the bearer token (`HRN_MUX_ADMIN_TOKEN` or `HRN_WS_TOKEN`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// Optional fixed workspace scope when authenticating with a per-workspace `HRN_WS_TOKEN`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
}

/// Optional loopback HTTP control API settings (for `hrn-desk` draft approve/reject).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlServerConfig {
    /// Loopback bind address (e.g. `127.0.0.1:8791` or `127.0.0.1:0`). Disabled when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<String>,
    /// Environment variable holding the bearer token for the control API (random if unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
}

/// Additional DLP redaction settings layered atop built-in secret patterns.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlpConfig {
    /// Extra `(LABEL, RUST_REGEX)` pairs masked as `[REDACTED:<LABEL>]`.
    #[serde(default)]
    pub extra_patterns: Vec<(String, String)>,
    /// Additional sensitive path prefixes scrubbed as `[REDACTED:WORKSPACE_PATH]`.
    #[serde(default)]
    pub redact_paths: Vec<String>,
}

/// Root configuration loaded from `~/.harness/relay.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayFileConfig {
    /// Optional explicit SQLite database path (defaults to `<app_data_dir>/relay.db`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_path: Option<PathBuf>,
    /// Daemon IPC connection configuration.
    #[serde(default)]
    pub daemon: DaemonConnectionConfig,
    /// Optional loopback HTTP control server for `hrn-desk`.
    #[serde(default)]
    pub control: ControlServerConfig,
    /// Additional DLP redaction rules.
    #[serde(default)]
    pub dlp: DlpConfig,
    /// Configured chat/tracker sources.
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
}

impl RelayFileConfig {
    /// Load and validate a `relay.toml` file from disk.
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            HrnError::Config(format!("read relay config `{}`: {e}", path.display()))
        })?;
        Self::parse_toml(&raw)
    }

    /// Parse and validate a `relay.toml` document from text.
    pub fn parse_toml(raw: &str) -> Result<Self> {
        let cfg: Self =
            toml::from_str(raw).map_err(|e| HrnError::Config(format!("parse relay.toml: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate structural invariants (unique source IDs, required base URLs, valid regexes).
    pub fn validate(&self) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for src in &self.sources {
            let id = src.id.trim();
            if id.is_empty() {
                return Err(HrnError::Config(
                    "relay source `id` must not be empty".to_owned(),
                ));
            }
            if !seen.insert(id.to_owned()) {
                return Err(HrnError::Config(format!(
                    "duplicate relay source id `{id}`"
                )));
            }
            if src.enabled && src.kind == SourceKind::SseTracker {
                let has_url = src
                    .base_url
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|u| !u.is_empty());
                if !has_url {
                    return Err(HrnError::Config(format!(
                        "sse_tracker source `{id}` requires `base_url`"
                    )));
                }
            }
        }
        if let Some(listen) = self
            .control
            .listen
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let addr: std::net::SocketAddr = listen
                .parse()
                .map_err(|e| HrnError::Config(format!("invalid control.listen `{listen}`: {e}")))?;
            if !addr.ip().is_loopback() {
                return Err(HrnError::Auth(format!(
                    "refusing to bind relay control server to non-loopback `{addr}`"
                )));
            }
        }
        for (label, pattern) in &self.dlp.extra_patterns {
            if label.trim().is_empty() || pattern.trim().is_empty() {
                return Err(HrnError::Config(
                    "dlp.extra_patterns entries must have non-empty label and regex".to_owned(),
                ));
            }
            grep_regex::RegexMatcherBuilder::new()
                .build(pattern.trim())
                .map_err(|e| HrnError::Config(format!("invalid dlp regex for `{label}`: {e}")))?;
        }
        Ok(())
    }
}
