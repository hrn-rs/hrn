//! Persistent `hrn-mux` session storage (`mux-sessions.json`) and safe native CLI resume checks.
//!
//! Snapshots live tabs (Director, Sub-directors, and L1 Sessions) atomically inside the daemon's
//! local data directory so `hrn daemon` restores workspaces, tabs, titles, models, and native
//! driver session IDs (`--resume` / `codex resume`) across restarts.

use hrn_edge_ipc::auth::now_unix_ms;
use hrn_edge_ipc::{AgentDriverKind, TabRole, TabTransport};
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn atomic_write_file(path: &Path, content: &str) -> Result<()> {
    let target = if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
        && let Ok(real) = std::fs::canonicalize(path)
    {
        real
    } else {
        path.to_path_buf()
    };
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| HrnError::Io(format!("create `{}`: {e}", parent.display())))?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp-{}-{seq}",
        target
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("mux-sessions.json"),
        std::process::id()
    );
    let tmp_path = target.with_file_name(tmp_name);
    std::fs::write(&tmp_path, content)
        .map_err(|e| HrnError::Io(format!("write temp `{}`: {e}", tmp_path.display())))?;
    if let Err(rename_err) = std::fs::rename(&tmp_path, &target) {
        let _ = std::fs::remove_file(&tmp_path);
        std::fs::write(&target, content).map_err(|write_err| {
            HrnError::Io(format!(
                "write `{}` failed (rename: {rename_err}; fallback: {write_err})",
                target.display()
            ))
        })?;
    }
    Ok(())
}

/// On-disk schema version for `mux-sessions.json`.
pub(crate) const PERSISTED_MUX_SCHEMA_VERSION: u32 = 1;
/// Filename inside the daemon `data_dir` storing persisted mux tabs.
pub(crate) const MUX_SESSIONS_FILENAME: &str = "mux-sessions.json";
/// Maximum number of recently closed L1 sessions retained for history/recovery.
pub(crate) const MAX_RECENT_CLOSED_SESSIONS: usize = 20;

const fn default_cols() -> u16 {
    120
}

const fn default_rows() -> u16 {
    36
}

/// Persisted snapshot of `hrn-mux` tabs and orchestrator/session history stored in
/// `<data_dir>/mux-sessions.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedMuxState {
    /// Schema version (`PERSISTED_MUX_SCHEMA_VERSION`).
    #[serde(default = "default_schema_version")]
    pub(crate) version: u32,
    /// Unix timestamp in milliseconds when the snapshot was written.
    #[serde(default)]
    pub(crate) saved_at_ms: u64,
    /// Ordered list of live tabs to restore on daemon boot (sorted by tab index).
    #[serde(default)]
    pub(crate) tabs: Vec<PersistedTabRecord>,
    /// Last known Global Director (`#0`) snapshot — preserved across exit and close so
    /// re-launching the Director can resume its conversation and original `cwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_director: Option<PersistedTabRecord>,
    /// Last known Sub-director snapshot per workspace (`workspace_cwd`) — preserved across exit
    /// and close so re-launching a workspace Sub-director resumes its conversation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) last_subdirectors: Vec<PersistedTabRecord>,
    /// Bounded ring of recently closed L1 sessions with recoverable native session IDs
    /// (newest first).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) recent_closed: Vec<PersistedTabRecord>,
}

const fn default_schema_version() -> u32 {
    PERSISTED_MUX_SCHEMA_VERSION
}

impl Default for PersistedMuxState {
    fn default() -> Self {
        Self {
            version: PERSISTED_MUX_SCHEMA_VERSION,
            saved_at_ms: 0,
            tabs: Vec::new(),
            last_director: None,
            last_subdirectors: Vec::new(),
            recent_closed: Vec::new(),
        }
    }
}

/// One persisted `hrn-mux` tab entry sufficient to respawn and natively resume its CLI session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedTabRecord {
    /// Orchestration role (`director`, `subdirector`, or `session`).
    pub(crate) role: TabRole,
    /// Stable workspace identifier (`ws_...`) persisted alongside `workspace_cwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) workspace_id: Option<String>,
    /// Root working directory of the owning workspace (fallback key for legacy snapshots).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) workspace_cwd: Option<String>,
    /// User-visible tab title.
    pub(crate) title: String,
    /// Driver kind (`claude`, `codex`, `agy`, `hrn`, or `shell`).
    pub(crate) driver: AgentDriverKind,
    /// Backing transport (`Pty` omitted on disk for backward compatibility; prepared for W3
    /// structured tabs).
    #[serde(default, skip_serializing_if = "TabTransport::is_pty")]
    pub(crate) transport: TabTransport,
    /// Tab working directory.
    pub(crate) cwd: String,
    /// Optional model override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) model: Option<String>,
    /// Native driver session / conversation ID learned from CLI hooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cli_session_id: Option<String>,
    /// Native transcript file path learned from CLI hooks (verified on disk before resuming).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) transcript_path: Option<String>,
    /// Last known terminal column count.
    #[serde(default = "default_cols")]
    pub(crate) cols: u16,
    /// Last known terminal row count.
    #[serde(default = "default_rows")]
    pub(crate) rows: u16,
    /// Whether this session was watched by its workspace Sub-director prior to restart.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) watched_by_subdirector: bool,
    /// Whether this session was watched by the Global Director prior to restart.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) watched_by_director: bool,
}

/// Return `<data_dir>/mux-sessions.json`.
#[must_use]
pub(crate) fn session_store_path(data_dir: &Path) -> PathBuf {
    data_dir.join(MUX_SESSIONS_FILENAME)
}

/// Load persisted tabs from `<data_dir>/mux-sessions.json`.
///
/// Missing, unreadable, or corrupted files return an empty [`PersistedMuxState`] so daemon boot
/// never fails due to a stale state file.
#[must_use]
pub(crate) fn load_persisted_sessions(data_dir: &Path) -> PersistedMuxState {
    let path = session_store_path(data_dir);
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return PersistedMuxState::default();
    };
    serde_json::from_str::<PersistedMuxState>(&raw).unwrap_or_default()
}

/// Atomically persist a full [`PersistedMuxState`] snapshot into `<data_dir>/mux-sessions.json`.
pub(crate) fn save_persisted_state(data_dir: &Path, mut state: PersistedMuxState) -> Result<()> {
    let path = session_store_path(data_dir);
    state.version = PERSISTED_MUX_SCHEMA_VERSION;
    state.saved_at_ms = now_unix_ms();
    let json = serde_json::to_string_pretty(&state)?;
    atomic_write_file(&path, &format!("{json}\n"))
}

/// Atomically persist `tabs` into `<data_dir>/mux-sessions.json`.
#[cfg(test)]
pub(crate) fn save_persisted_sessions(
    data_dir: &Path,
    tabs: Vec<PersistedTabRecord>,
) -> Result<()> {
    save_persisted_state(
        data_dir,
        PersistedMuxState {
            tabs,
            ..PersistedMuxState::default()
        },
    )
}

/// Return `true` when `raw` matches the canonical 36-char hyphenated UUID format
/// (`8-4-4-4-12` ASCII hex digits).
#[must_use]
pub(crate) fn is_canonical_uuid(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, b) in bytes.iter().enumerate() {
        let is_dash = matches!(idx, 8 | 13 | 18 | 23);
        if is_dash {
            if *b != b'-' {
                return false;
            }
        } else if !b.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

/// Check whether `cli_session_id` has a format compatible with `driver`.
///
/// - `Shell` never has a resumable session ID.
/// - `Claude`, `Codex`, and `Agy` reject `hrn`-native `sess_...` IDs so a nested `hrn` command
///   cannot poison a foreign agent tab's resume state.
/// - `Hrn` rejects bare canonical UUIDs from foreign CLIs.
#[must_use]
pub(crate) fn is_valid_session_id_for_driver(driver: AgentDriverKind, raw: &str) -> bool {
    let sid = raw.trim();
    if sid.is_empty() {
        return false;
    }
    match driver {
        AgentDriverKind::Shell => false,
        AgentDriverKind::Claude | AgentDriverKind::Codex | AgentDriverKind::Agy => {
            !sid.starts_with("sess_")
        }
        AgentDriverKind::Hrn => !is_canonical_uuid(sid),
    }
}

/// Derive a native CLI session/conversation UUID from a recorded `transcript_path` when possible:
/// - `Agy`: `.../brain/<uuid>/...`
/// - `Claude`: `.../<uuid>.jsonl`
/// - `Codex`: `.../rollout-...-<uuid>.jsonl`
#[must_use]
pub(crate) fn extract_session_id_from_transcript(
    driver: AgentDriverKind,
    transcript_path: &str,
) -> Option<String> {
    let trimmed = transcript_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.replace('\\', "/");
    let parts: Vec<&str> = normalized.split('/').filter(|s| !s.is_empty()).collect();
    match driver {
        AgentDriverKind::Agy => {
            for win in parts.windows(2) {
                if let [parent, child] = win
                    && parent.eq_ignore_ascii_case("brain")
                    && is_canonical_uuid(child)
                {
                    return Some((*child).to_owned());
                }
            }
            None
        }
        AgentDriverKind::Claude => {
            let file = parts.last()?;
            let stem = file.strip_suffix(".jsonl").unwrap_or(file);
            is_canonical_uuid(stem).then(|| stem.to_owned())
        }
        AgentDriverKind::Codex => {
            let file = parts.last()?;
            let stem = file.strip_suffix(".jsonl").unwrap_or(file);
            if let Some(tail) = stem
                .len()
                .checked_sub(36)
                .and_then(|start| stem.get(start..))
                && is_canonical_uuid(tail)
            {
                return Some(tail.to_owned());
            }
            None
        }
        AgentDriverKind::Hrn | AgentDriverKind::Shell => None,
    }
}

/// Resolve the best driver-compatible native CLI session ID from `(cli_session_id, transcript_path)`.
///
/// Falls back to extracting the UUID from `transcript_path` whenever `cli_session_id` is absent
/// or poisoned with a foreign driver's ID (such as `sess_...` on an `agy` tab).
#[must_use]
pub(crate) fn resolve_session_id(
    driver: AgentDriverKind,
    cli_session_id: Option<&str>,
    transcript_path: Option<&str>,
) -> Option<String> {
    if driver == AgentDriverKind::Shell {
        return None;
    }
    if let Some(sid) = cli_session_id
        .map(str::trim)
        .filter(|s| is_valid_session_id_for_driver(driver, s))
    {
        return Some(sid.to_owned());
    }
    transcript_path.and_then(|tp| extract_session_id_from_transcript(driver, tp))
}

/// Validate whether a persisted native CLI session ID is safe to pass via `--resume` / `resume`.
///
/// - `AgentDriverKind::Shell` never resumes.
/// - Empty, whitespace-only, or cross-driver-poisoned IDs fall back to `transcript_path` UUID
///   extraction (or return `None`).
/// - When `transcript_path` is recorded, verifies that the transcript file still exists on disk;
///   missing/deleted transcripts gracefully fall back to a fresh session instead of failing launch.
#[must_use]
pub(crate) fn validate_resume_id(
    driver: AgentDriverKind,
    cli_session_id: Option<&str>,
    transcript_path: Option<&str>,
) -> Option<String> {
    if driver == AgentDriverKind::Shell {
        return None;
    }
    if let Some(tp) = transcript_path.map(str::trim).filter(|s| !s.is_empty())
        && !Path::new(tp).is_file()
    {
        return None;
    }
    resolve_session_id(driver, cli_session_id, transcript_path)
}

/// Find the saved live Global Director record from `saved.tabs`, if any.
#[must_use]
pub(crate) fn find_saved_director(saved: &PersistedMuxState) -> Option<&PersistedTabRecord> {
    saved.tabs.iter().find(|r| r.role == TabRole::Director)
}

/// Find the most recent Global Director record (live `saved.tabs` first, then `last_director`).
#[must_use]
pub(crate) fn find_last_director(saved: &PersistedMuxState) -> Option<&PersistedTabRecord> {
    find_saved_director(saved).or(saved.last_director.as_ref())
}

/// Driver, model and saved record chosen for restoring a Director or Sub-director at boot.
#[derive(Debug)]
pub(crate) struct OrchestratorRestorePlan<'a> {
    pub(crate) driver: AgentDriverKind,
    pub(crate) model: Option<String>,
    /// Saved record whose session, title, geometry and transport are reused, if any.
    pub(crate) record: Option<&'a PersistedTabRecord>,
    pub(crate) resume_session_id: Option<String>,
}

/// Configured driver/model for one orchestrator slot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OrchestratorDefaults<'a> {
    pub(crate) auto_start: bool,
    /// Per-workspace `subdirector_driver` / `subdirector_model`; `None` for the Director.
    pub(crate) override_driver: Option<AgentDriverKind>,
    pub(crate) override_model: Option<&'a str>,
    pub(crate) global_driver: AgentDriverKind,
    pub(crate) global_model: Option<&'a str>,
}

/// Decide how to restore an orchestrator slot from config and the saved snapshot.
///
/// Driver: workspace override, then the live tab saved at shutdown, then the global default.
/// Closed-tab history is reused only when its driver matches, so editing the global driver
/// still takes effect once no live orchestrator is left.
#[must_use]
pub(crate) fn plan_orchestrator_restore<'a>(
    defaults: OrchestratorDefaults<'_>,
    saved_live: Option<&'a PersistedTabRecord>,
    saved_hist: Option<&'a PersistedTabRecord>,
) -> Option<OrchestratorRestorePlan<'a>> {
    let (driver, model, record) = if defaults.auto_start {
        let driver = defaults
            .override_driver
            .or_else(|| saved_live.map(|r| r.driver))
            .unwrap_or(defaults.global_driver);
        let record = saved_hist.filter(|r| r.driver == driver);
        let live_model = saved_live
            .filter(|r| r.driver == driver)
            .and_then(|r| r.model.clone());
        let global_model = defaults
            .global_model
            .filter(|_| driver == defaults.global_driver)
            .map(str::to_owned);
        let model = defaults
            .override_model
            .map(str::to_owned)
            .or(live_model)
            .or(global_model)
            .or_else(|| record.and_then(|r| r.model.clone()));
        (driver, model, record)
    } else {
        let r = saved_live?;
        (r.driver, r.model.clone(), Some(r))
    };
    let resume_session_id = record.and_then(|r| {
        validate_resume_id(
            driver,
            r.cli_session_id.as_deref(),
            r.transcript_path.as_deref(),
        )
    });
    Some(OrchestratorRestorePlan {
        driver,
        model,
        record,
        resume_session_id,
    })
}

/// Return `true` when `record` matches a workspace by stable `workspace_id` first, falling back
/// to normalized `workspace_cwd` / `cwd` for legacy records written before `workspace_id`.
pub(crate) fn record_matches_workspace(
    record: &PersistedTabRecord,
    workspace_id: Option<&str>,
    workspace_cwd_key: &str,
    normalize_fn: &impl Fn(&Path) -> String,
) -> bool {
    if let (Some(want_id), Some(rec_id)) = (
        workspace_id.map(str::trim).filter(|s| !s.is_empty()),
        record
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        return rec_id == want_id;
    }
    let candidate = record
        .workspace_cwd
        .as_deref()
        .unwrap_or(record.cwd.as_str());
    normalize_fn(Path::new(candidate)) == workspace_cwd_key
}

/// Find the saved live Sub-director record in `saved.tabs` matching `workspace_id` or `workspace_cwd_key`.
#[must_use]
pub(crate) fn find_saved_subdirector<'a>(
    saved: &'a PersistedMuxState,
    workspace_id: Option<&str>,
    workspace_cwd_key: &str,
    normalize_fn: impl Fn(&Path) -> String,
) -> Option<&'a PersistedTabRecord> {
    saved.tabs.iter().find(|r| {
        r.role == TabRole::Subdirector
            && record_matches_workspace(r, workspace_id, workspace_cwd_key, &normalize_fn)
    })
}

/// Find the most recent Sub-director record matching `workspace_id` or `workspace_cwd_key` (live
/// `saved.tabs` first, then `last_subdirectors`).
#[must_use]
pub(crate) fn find_last_subdirector<'a>(
    saved: &'a PersistedMuxState,
    workspace_id: Option<&str>,
    workspace_cwd_key: &str,
    normalize_fn: impl Fn(&Path) -> String,
) -> Option<&'a PersistedTabRecord> {
    find_saved_subdirector(saved, workspace_id, workspace_cwd_key, &normalize_fn).or_else(|| {
        saved
            .last_subdirectors
            .iter()
            .find(|r| record_matches_workspace(r, workspace_id, workspace_cwd_key, &normalize_fn))
    })
}

/// Insert or update a Sub-director history entry keyed by stable `workspace_id` (falling back to
/// normalized `workspace_cwd`).
pub(crate) fn upsert_subdirector_history(
    list: &mut Vec<PersistedTabRecord>,
    record: PersistedTabRecord,
    normalize_fn: impl Fn(&Path) -> String,
) {
    let key = normalize_fn(Path::new(
        record
            .workspace_cwd
            .as_deref()
            .unwrap_or(record.cwd.as_str()),
    ));
    let ws_id = record.workspace_id.as_deref();
    if let Some(slot) = list
        .iter_mut()
        .find(|r| record_matches_workspace(r, ws_id, &key, &normalize_fn))
    {
        *slot = record;
    } else {
        list.push(record);
    }
}

/// Push a closed L1 session to the front of `recent_closed`, deduplicating by `(driver, sid)` and
/// bounding length to [`MAX_RECENT_CLOSED_SESSIONS`].
pub(crate) fn push_recent_closed(
    list: &mut Vec<PersistedTabRecord>,
    mut record: PersistedTabRecord,
) {
    let Some(valid_sid) = resolve_session_id(
        record.driver,
        record.cli_session_id.as_deref(),
        record.transcript_path.as_deref(),
    ) else {
        return;
    };
    record.cli_session_id = Some(valid_sid.clone());
    list.retain(|r| {
        !(r.driver == record.driver && r.cli_session_id.as_deref() == Some(valid_sid.as_str()))
    });
    list.insert(0, record);
    list.truncate(MAX_RECENT_CLOSED_SESSIONS);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hrn-mux-session-store-{tag}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn save_and_load_roundtrip_preserves_order_and_fields() {
        let dir = temp_dir("roundtrip");
        let records = vec![
            PersistedTabRecord {
                role: TabRole::Director,
                workspace_id: None,
                workspace_cwd: None,
                title: "Director".to_owned(),
                driver: AgentDriverKind::Agy,
                transport: TabTransport::Pty,
                cwd: "C:/work/assistant".to_owned(),
                model: None,
                cli_session_id: Some("conv-001".to_owned()),
                transcript_path: Some("C:/tmp/conv-001.jsonl".to_owned()),
                cols: 140,
                rows: 42,
                watched_by_subdirector: false,
                watched_by_director: false,
            },
            PersistedTabRecord {
                role: TabRole::Subdirector,
                workspace_id: Some("ws_proj_a".to_owned()),
                workspace_cwd: Some("C:/work/project-a".to_owned()),
                title: "Sub-director".to_owned(),
                driver: AgentDriverKind::Claude,
                transport: TabTransport::Pty,
                cwd: "C:/work/project-a".to_owned(),
                model: Some("opus".to_owned()),
                cli_session_id: Some("claude-sd-1".to_owned()),
                transcript_path: None,
                cols: 120,
                rows: 36,
                watched_by_subdirector: false,
                watched_by_director: false,
            },
            PersistedTabRecord {
                role: TabRole::Session,
                workspace_id: Some("ws_proj_a".to_owned()),
                workspace_cwd: Some("C:/work/project-a".to_owned()),
                title: "dev".to_owned(),
                driver: AgentDriverKind::Codex,
                transport: TabTransport::Pty,
                cwd: "C:/work/project-a".to_owned(),
                model: Some("gpt-5".to_owned()),
                cli_session_id: Some("codex-sess-9".to_owned()),
                transcript_path: None,
                cols: 120,
                rows: 36,
                watched_by_subdirector: true,
                watched_by_director: false,
            },
        ];

        save_persisted_sessions(&dir, records.clone()).expect("save mux-sessions.json");
        let loaded = load_persisted_sessions(&dir);
        assert_eq!(loaded.version, PERSISTED_MUX_SCHEMA_VERSION);
        assert!(loaded.saved_at_ms > 0);
        assert_eq!(loaded.tabs, records);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_or_corrupt_store_falls_back_to_empty_state() {
        let dir = temp_dir("corrupt");
        let empty = load_persisted_sessions(&dir);
        assert!(empty.tabs.is_empty(), "{:?}", empty.tabs);

        std::fs::write(session_store_path(&dir), "{ not valid json").expect("write corrupt");
        let recovered = load_persisted_sessions(&dir);
        assert!(recovered.tabs.is_empty(), "{:?}", recovered.tabs);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_resume_id_checks_driver_empty_and_transcript_existence() {
        let dir = temp_dir("validate");
        let existing = dir.join("transcript.jsonl");
        std::fs::write(&existing, "{}\n").expect("write transcript");
        let missing = dir.join("deleted.jsonl");

        assert_eq!(
            validate_resume_id(AgentDriverKind::Shell, Some("abc"), existing.to_str(),),
            None
        );
        assert_eq!(
            validate_resume_id(AgentDriverKind::Claude, Some("   "), None),
            None
        );
        assert_eq!(
            validate_resume_id(AgentDriverKind::Claude, Some("sess-1"), None),
            Some("sess-1".to_owned())
        );
        assert_eq!(
            validate_resume_id(AgentDriverKind::Claude, Some("sess-2"), existing.to_str(),),
            Some("sess-2".to_owned())
        );
        assert_eq!(
            validate_resume_id(AgentDriverKind::Claude, Some("sess-3"), missing.to_str(),),
            None
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_foreign_hrn_session_id_and_recovers_uuid_from_transcript_path() {
        let dir = temp_dir("repair");
        let agy_uuid = "11111111-2222-3333-4444-555555555555";
        let agy_dir = dir.join("brain").join(agy_uuid).join(".system_generated");
        std::fs::create_dir_all(&agy_dir).expect("mkdir agy");
        let agy_tp = agy_dir.join("transcript.jsonl");
        std::fs::write(&agy_tp, "{}\n").expect("write agy transcript");

        assert!(!is_valid_session_id_for_driver(
            AgentDriverKind::Agy,
            "sess_abc123"
        ));
        assert!(!is_valid_session_id_for_driver(
            AgentDriverKind::Claude,
            "sess_abc123"
        ));
        assert!(is_valid_session_id_for_driver(
            AgentDriverKind::Hrn,
            "sess_abc123"
        ));
        assert!(!is_valid_session_id_for_driver(
            AgentDriverKind::Hrn,
            agy_uuid
        ));

        // Poisoned `sess_...` on an AGY tab self-heals to the real AGY UUID from transcript_path.
        assert_eq!(
            resolve_session_id(AgentDriverKind::Agy, Some("sess_deadbeef"), agy_tp.to_str())
                .as_deref(),
            Some(agy_uuid)
        );
        assert_eq!(
            validate_resume_id(AgentDriverKind::Agy, Some("sess_deadbeef"), agy_tp.to_str())
                .as_deref(),
            Some(agy_uuid)
        );

        // Claude and Codex transcript UUID extraction.
        let claude_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        assert_eq!(
            extract_session_id_from_transcript(
                AgentDriverKind::Claude,
                &format!("C:\\Users\\dev\\.claude\\projects\\proj\\{claude_uuid}.jsonl")
            )
            .as_deref(),
            Some(claude_uuid)
        );
        let codex_uuid = "019a2b3c-4d5e-7f89-abcd-1234567890ef";
        assert_eq!(
            extract_session_id_from_transcript(
                AgentDriverKind::Codex,
                &format!("/home/user/.codex/sessions/rollout-2026-12-03-{codex_uuid}.jsonl")
            )
            .as_deref(),
            Some(codex_uuid)
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn sample_history_record(
        role: TabRole,
        ws: Option<(&str, &str)>,
        title: &str,
        driver: AgentDriverKind,
        cwd: &str,
        sid: &str,
    ) -> PersistedTabRecord {
        PersistedTabRecord {
            role,
            workspace_id: ws.map(|(id, _)| id.to_owned()),
            workspace_cwd: ws.map(|(_, c)| c.to_owned()),
            title: title.to_owned(),
            driver,
            transport: TabTransport::Pty,
            cwd: cwd.to_owned(),
            model: (role == TabRole::Subdirector).then(|| "opus".to_owned()),
            cli_session_id: Some(sid.to_owned()),
            transcript_path: None,
            cols: 120,
            rows: 36,
            watched_by_subdirector: false,
            watched_by_director: false,
        }
    }

    #[test]
    fn history_roundtrip_preserves_last_orchestrators_and_recent_closed_ring() {
        let dir = temp_dir("history");
        let dir_rec = sample_history_record(
            TabRole::Director,
            None,
            "Director",
            AgentDriverKind::Agy,
            "C:/work/assistant",
            "11111111-2222-3333-4444-555555555555",
        );
        let ws = Some(("ws_proj_b", "C:/work/project-b"));
        let mut sds = Vec::new();
        for sid in ["old-sd", "new-sd"] {
            upsert_subdirector_history(
                &mut sds,
                sample_history_record(
                    TabRole::Subdirector,
                    ws,
                    "Sub-director",
                    AgentDriverKind::Claude,
                    "C:/work/project-b",
                    sid,
                ),
                |p| p.to_string_lossy().to_ascii_lowercase(),
            );
        }
        assert_eq!(sds.len(), 1);
        assert_eq!(sds[0].cli_session_id.as_deref(), Some("new-sd"));

        let mut recent = Vec::new();
        for i in 0..25 {
            push_recent_closed(
                &mut recent,
                sample_history_record(
                    TabRole::Session,
                    ws,
                    &format!("tab-{i}"),
                    AgentDriverKind::Claude,
                    "C:/work/project-b",
                    &format!("claude-id-{i}"),
                ),
            );
        }
        assert_eq!(recent.len(), MAX_RECENT_CLOSED_SESSIONS);
        assert_eq!(recent[0].cli_session_id.as_deref(), Some("claude-id-24"));

        let state = PersistedMuxState {
            tabs: Vec::new(),
            last_director: Some(dir_rec.clone()),
            last_subdirectors: sds,
            recent_closed: recent,
            ..PersistedMuxState::default()
        };
        save_persisted_state(&dir, state).expect("save full state");
        let loaded = load_persisted_sessions(&dir);
        assert_eq!(find_last_director(&loaded), Some(&dir_rec));
        assert_eq!(
            find_last_subdirector(&loaded, Some("ws_proj_b"), "c:/work/project-b", |p| p
                .to_string_lossy()
                .to_ascii_lowercase())
            .and_then(|r| r.cli_session_id.as_deref()),
            Some("new-sd")
        );
        assert_eq!(loaded.recent_closed.len(), MAX_RECENT_CLOSED_SESSIONS);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persisted_tab_record_transport_backward_and_forward_compat() {
        // Legacy snapshot omitting `transport` defaults cleanly to `TabTransport::Pty`.
        let legacy = r#"{"role":"session","title":"dev","driver":"codex","cwd":"C:/repo"}"#;
        let rec: PersistedTabRecord = serde_json::from_str(legacy).expect("legacy record");
        assert_eq!(rec.transport, TabTransport::Pty);
        let serialized = serde_json::to_value(&rec).expect("re-serialize");
        assert!(serialized.get("transport").is_none());

        // W3 structured transport round-trips cleanly.
        let structured = r#"{"role":"session","title":"dev","driver":"codex","transport":{"kind":"structured","protocol":"codex_app_server"},"cwd":"C:/repo"}"#;
        let structured_rec: PersistedTabRecord =
            serde_json::from_str(structured).expect("structured record");
        assert_eq!(
            structured_rec.transport,
            TabTransport::Structured {
                protocol: hrn_edge_ipc::StructuredProtocol::CodexAppServer,
            }
        );

        // Truly unknown future transport and protocol variants still deserialize safely without failing boot.
        let future_kind = r#"{"role":"session","title":"dev","driver":"codex","transport":{"kind":"future_rpc"},"cwd":"C:/repo"}"#;
        let future_kind_rec: PersistedTabRecord =
            serde_json::from_str(future_kind).expect("future kind record");
        assert_eq!(future_kind_rec.transport, TabTransport::Unknown);

        let future_proto = r#"{"role":"session","title":"dev","driver":"codex","transport":{"kind":"structured","protocol":"future_proto"},"cwd":"C:/repo"}"#;
        let future_proto_rec: PersistedTabRecord =
            serde_json::from_str(future_proto).expect("future protocol record");
        assert_eq!(
            future_proto_rec.transport,
            TabTransport::Structured {
                protocol: hrn_edge_ipc::StructuredProtocol::Unknown,
            }
        );
    }

    const AGY_SID: &str = "fe6404ca-ca03-418a-8a08-2c4f9e95c64a";

    fn live_orchestrator(
        role: TabRole,
        driver: AgentDriverKind,
        model: Option<&str>,
    ) -> PersistedTabRecord {
        let mut r = sample_history_record(
            role,
            (role == TabRole::Subdirector).then_some(("ws_setup", "C:/ws_setup")),
            "orch",
            driver,
            "C:/ws_setup",
            AGY_SID,
        );
        r.model = model.map(str::to_owned);
        r
    }

    fn claude_defaults(
        override_driver: Option<AgentDriverKind>,
        override_model: Option<&str>,
    ) -> OrchestratorDefaults<'_> {
        OrchestratorDefaults {
            auto_start: true,
            override_driver,
            override_model,
            global_driver: AgentDriverKind::Claude,
            global_model: Some("opus"),
        }
    }

    #[test]
    fn restore_keeps_live_subdirector_driver_and_session_over_global_default() {
        let live = live_orchestrator(
            TabRole::Subdirector,
            AgentDriverKind::Agy,
            Some("gemini-3-pro"),
        );
        let plan = plan_orchestrator_restore(claude_defaults(None, None), Some(&live), Some(&live))
            .expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Agy);
        assert_eq!(plan.model.as_deref(), Some("gemini-3-pro"));
        assert_eq!(plan.resume_session_id.as_deref(), Some(AGY_SID));
        assert!(plan.record.is_some());

        let live_no_model = live_orchestrator(TabRole::Subdirector, AgentDriverKind::Agy, None);
        let plan = plan_orchestrator_restore(
            claude_defaults(None, None),
            Some(&live_no_model),
            Some(&live_no_model),
        )
        .expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Agy);
        assert_eq!(
            plan.model, None,
            "global claude model must not leak onto agy"
        );
    }

    #[test]
    fn restore_workspace_override_beats_live_subdirector() {
        let live = live_orchestrator(
            TabRole::Subdirector,
            AgentDriverKind::Agy,
            Some("gemini-3-pro"),
        );
        let plan = plan_orchestrator_restore(
            claude_defaults(Some(AgentDriverKind::Codex), Some("gpt-5")),
            Some(&live),
            Some(&live),
        )
        .expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Codex);
        assert_eq!(plan.model.as_deref(), Some("gpt-5"));
        assert!(plan.record.is_none());
        assert_eq!(plan.resume_session_id, None);

        let plan = plan_orchestrator_restore(
            claude_defaults(Some(AgentDriverKind::Codex), None),
            Some(&live),
            Some(&live),
        )
        .expect("plan");
        assert_eq!(plan.model, None);
    }

    #[test]
    fn restore_without_saved_record_uses_global_default() {
        let plan =
            plan_orchestrator_restore(claude_defaults(None, None), None, None).expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Claude);
        assert_eq!(plan.model.as_deref(), Some("opus"));
        assert!(plan.record.is_none());
        assert_eq!(plan.resume_session_id, None);

        let off = OrchestratorDefaults {
            auto_start: false,
            ..claude_defaults(None, None)
        };
        assert!(plan_orchestrator_restore(off, None, None).is_none());
    }

    #[test]
    fn restore_closed_history_follows_global_driver() {
        let hist = live_orchestrator(TabRole::Subdirector, AgentDriverKind::Agy, None);
        let plan = plan_orchestrator_restore(claude_defaults(None, None), None, Some(&hist))
            .expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Claude);
        assert!(plan.record.is_none());

        let hist = live_orchestrator(
            TabRole::Subdirector,
            AgentDriverKind::Claude,
            Some("sonnet"),
        );
        let plan = plan_orchestrator_restore(claude_defaults(None, None), None, Some(&hist))
            .expect("plan");
        assert_eq!(plan.model.as_deref(), Some("opus"));
        assert_eq!(plan.resume_session_id.as_deref(), Some(AGY_SID));
    }

    #[test]
    fn restore_keeps_live_director_driver_and_session_over_global_default() {
        let live = live_orchestrator(TabRole::Director, AgentDriverKind::Agy, None);
        let plan = plan_orchestrator_restore(claude_defaults(None, None), Some(&live), Some(&live))
            .expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Agy);
        assert_eq!(plan.model, None);
        assert_eq!(plan.resume_session_id.as_deref(), Some(AGY_SID));

        let off = OrchestratorDefaults {
            auto_start: false,
            ..claude_defaults(None, None)
        };
        let plan = plan_orchestrator_restore(off, Some(&live), Some(&live)).expect("plan");
        assert_eq!(plan.driver, AgentDriverKind::Agy);
        assert_eq!(plan.resume_session_id.as_deref(), Some(AGY_SID));
    }
}
