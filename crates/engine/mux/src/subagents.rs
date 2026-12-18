//! Flat (`depth = 1`) leaf subagent routing and execution for `hrn-mux`:
//! - **Tier A (`hrn NativeLoop`)**: in-daemon execution (0 PTY) built through the shared
//!   [`DelegationSpec`], unified tool filter, `TaskConfig::max_steps_for`, and `runtime.isolator()`.
//! - **Tier C (cross-family `ConPTY`)**: live inspectable child `PtyPane` inside the parent tab's
//!   `ProcessJob`, with `HRN_SUB_LEAF=1`, `HRN_SUB_RETURN`, real CLI read-only flags, and the
//!   exact same `prepare_isolation` / `finalize_delegation_isolation` envelope.

use crate::drivers::{
    CleanupGuard, TabLaunchContext, TabLaunchRole, build_launch_spec, graceful_exit_pane,
    spawn_claude_trust_watcher, submit_prompt_to_pane,
};
use crate::tool_bridge::{MuxToolBridge, TabToolPublication};
use hrn_edge_ipc::auth::now_unix_ms;
use hrn_edge_ipc::{AgentDriverKind, SubagentPaneDto, SubagentStatus, SubagentTier};
use hrn_edge_proc::{ProcessJob, PtyPane};
use hrn_edge_tools::StdWorkspaceFs;
use hrn_harness::profiles::{SubagentProfile, load_subagent_profiles, lookup_profile};
use hrn_harness::{
    AgentRuntime, ArtifactStore, DelegationSpec, IsolationFinalize, JobIsolation, ScopePolicy,
    SessionControl, TurnIo, finalize_delegation_isolation, prepare_isolation,
};
use hrn_kernel::{
    AgentEvent, ApprovalDecision, ApprovalGate, ApprovalRequest, BoxFuture, CancelFlag, EventSink,
    HrnError, PermissionMode, Result,
};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const MAX_SUMMARY_CHARS: usize = 600;
const TIER_A_HARD_TIMEOUT: Duration = Duration::from_mins(20);
const TIER_C_STARTUP_SETTLE: Duration = Duration::from_secs(3);
const TIER_C_HARD_TIMEOUT: Duration = Duration::from_mins(20);

/// Shared atomic ownership slot for an active leaf worktree [`JobIsolation`] so either normal
/// leaf completion or tab close/restart finalizes it cleanly exactly once.
pub(crate) type SharedIsolation = Arc<tokio::sync::Mutex<Option<JobIsolation>>>;

/// Resolved execution target for a flat (`depth = 1`) leaf subagent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LeafRuntimeTarget {
    /// In-daemon `hrn NativeLoop` (0 PTY).
    TierA { profile_name: String },
    /// Cross-family child `ConPTY` pane nested inside the parent tab's `ProcessJob`.
    TierC { driver: AgentDriverKind },
}

/// Resolve whether a leaf subagent request runs as Tier A (`hrn NativeLoop`) or Tier C (child
/// `ConPTY`).
pub(crate) fn resolve_leaf_target(
    role: &str,
    runtime_override: Option<&str>,
) -> Result<LeafRuntimeTarget> {
    if let Some(rt) = runtime_override.map(str::trim).filter(|s| !s.is_empty()) {
        return match rt.to_ascii_lowercase().as_str() {
            "hrn" | "native" | "local" => Ok(LeafRuntimeTarget::TierA {
                profile_name: normalize_tier_a_role(role),
            }),
            "claude" | "claude-code" => Ok(LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Claude,
            }),
            "codex" => Ok(LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Codex,
            }),
            "agy" | "antigravity" => Ok(LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Agy,
            }),
            other => Err(HrnError::Config(format!(
                "unknown leaf subagent runtime `{other}` (expected: hrn, claude, codex, agy)"
            ))),
        };
    }

    let lower = role.trim().to_ascii_lowercase();
    if lower == "claude" || lower == "opus" || lower == "sonnet" || lower.starts_with("claude-") {
        return Ok(LeafRuntimeTarget::TierC {
            driver: AgentDriverKind::Claude,
        });
    }
    if lower == "codex" || lower.starts_with("codex-") {
        return Ok(LeafRuntimeTarget::TierC {
            driver: AgentDriverKind::Codex,
        });
    }
    if lower == "agy" || lower == "antigravity" || lower == "neon" || lower.starts_with("agy-") {
        return Ok(LeafRuntimeTarget::TierC {
            driver: AgentDriverKind::Agy,
        });
    }
    Ok(LeafRuntimeTarget::TierA {
        profile_name: normalize_tier_a_role(role),
    })
}

fn normalize_tier_a_role(role: &str) -> String {
    match role.trim().to_ascii_lowercase().as_str() {
        "implementer" | "worker" | "hrn" | "local" | "" => "task".to_owned(),
        other => other.to_owned(),
    }
}

/// Final outcome produced by either a Tier A or Tier C leaf subagent task.
pub(crate) struct LeafOutcome {
    pub(crate) status: SubagentStatus,
    pub(crate) summary: Option<String>,
    pub(crate) artifact_path: Option<String>,
    pub(crate) worktree_path: Option<String>,
    pub(crate) patch_path: Option<String>,
    pub(crate) branch: Option<String>,
    pub(crate) error: Option<String>,
}

/// Shared inputs for launching a Tier A in-daemon leaf subagent.
pub(crate) struct TierALeafInput {
    pub(crate) runtime: AgentRuntime,
    pub(crate) data_dir: PathBuf,
    pub(crate) tab_id: String,
    pub(crate) sub_id: String,
    pub(crate) tab_cwd: PathBuf,
    pub(crate) artifacts_dir: PathBuf,
    pub(crate) role: String,
    pub(crate) profile_name: String,
    pub(crate) prompt: String,
    pub(crate) model_override: Option<String>,
    pub(crate) worktree: bool,
    pub(crate) apply: Option<bool>,
    pub(crate) checks: Vec<String>,
    pub(crate) scope: ScopePolicy,
    pub(crate) active_isolation: SharedIsolation,
    pub(crate) cancel: CancelFlag,
}

/// Resolve the subagent profile for a mux leaf, falling back to `task` or a default worker profile.
fn resolve_leaf_profile(cwd: &Path, profile_name: &str) -> SubagentProfile {
    let profiles = load_subagent_profiles(&StdWorkspaceFs, cwd).unwrap_or_default();
    lookup_profile(&profiles, profile_name)
        .or_else(|| lookup_profile(&profiles, "task"))
        .cloned()
        .unwrap_or_else(|| SubagentProfile {
            name: profile_name.to_owned(),
            aliases: Vec::new(),
            description: String::new(),
            read_only: false,
            model: None,
            thinking: None,
            tools: Vec::new(),
            deny_tools: Vec::new(),
            spawns: Some(Vec::new()),
            output: None,
            blocking: false,
            structured: false,
            advisor: Some(false),
            max_steps: None,
            instructions: "Execute the delegated subtask directly and summarize your findings."
                .to_owned(),
            source: hrn_harness::DiscoverySource::BuiltIn,
        })
}

fn has_path_scope(scope: &ScopePolicy) -> bool {
    !scope.allowed_paths.is_empty() || !scope.denied_paths.is_empty()
}

/// Finalize any active [`JobIsolation`] owned by a leaf subagent (running authoritative checks,
/// capturing `<sub_id>.patch` in `ArtifactStore` outside `artifacts_dir`, committing branch when
/// green, optionally applying, and cleaning up the worktree directory).
async fn finalize_leaf_isolation(
    runtime: &AgentRuntime,
    data_dir: &Path,
    tab_id: &str,
    sub_id: &str,
    shared_iso: &SharedIsolation,
    child_succeeded: bool,
    cancel: &CancelFlag,
) -> (Option<String>, Option<String>, bool, Vec<String>) {
    let Some(mut iso) = shared_iso.lock().await.take() else {
        return (None, None, true, Vec::new());
    };
    "branch".clone_into(&mut iso.config.merge);
    let artifacts = Some(Arc::new(ArtifactStore::new(data_dir.to_path_buf())));
    let finalized = finalize_delegation_isolation(
        runtime,
        &format!("mux-{tab_id}"),
        sub_id,
        &iso,
        child_succeeded,
        artifacts,
        cancel,
    )
    .await;
    let mut notes = finalized.notes;
    if let Err(err) = iso.isolator.cleanup(&iso.worktree).await {
        notes.push(format!("worktree cleanup warning: {err}"));
    }
    let patch_path = finalized
        .outcome
        .as_ref()
        .and_then(|o| o.patch_path.as_ref())
        .map(|p| p.to_string_lossy().into_owned());
    let branch = finalized
        .outcome
        .as_ref()
        .and_then(|o| o.branch.clone())
        .or_else(|| Some(iso.worktree.branch.clone()));
    (patch_path, branch, finalized.checks_passed, notes)
}

/// Salvage any unfinalized leaf worktree before a parent tab closes or restarts: captures patch
/// into `ArtifactStore` (outside `artifacts_dir`) and commits the branch without applying to the
/// parent working tree, then removes the temporary checkout directory.
pub(crate) async fn salvage_leaf_isolation(
    data_dir: &Path,
    tab_id: &str,
    sub_id: &str,
    shared_iso: &SharedIsolation,
) {
    let Some(mut iso) = shared_iso.lock().await.take() else {
        return;
    };
    "branch".clone_into(&mut iso.config.merge);
    iso.config.apply = false;
    let artifacts = Some(Arc::new(ArtifactStore::new(data_dir.to_path_buf())));
    let req = IsolationFinalize {
        root_session_id: format!("mux-{tab_id}"),
        agent_id: sub_id.to_owned(),
        allowed_paths: iso.allowed_paths.clone(),
        denied_paths: iso.denied_paths.clone(),
        config: iso.config.clone(),
        child_succeeded: true,
        artifacts,
    };
    let _ = iso.isolator.finalize(&iso.worktree, req).await;
    let _ = iso.isolator.cleanup(&iso.worktree).await;
}

/// Execute one Tier A (`hrn NativeLoop`, 0 PTY) leaf subagent via the unified [`DelegationSpec`],
/// shared tool filter, `TaskConfig::max_steps_for`, `prepare_isolation` /
/// `finalize_delegation_isolation`, and guaranteed markdown artifact persistence (including
/// partial results on failure or cancellation).
pub(crate) async fn run_tier_a_leaf(input: TierALeafInput) -> LeafOutcome {
    let profile = resolve_leaf_profile(&input.tab_cwd, &input.profile_name);
    let effective_read_only = input.scope.read_only || profile.read_only;
    let isolated = input.worktree || has_path_scope(&input.scope);
    let model = input
        .model_override
        .clone()
        .or_else(|| profile.model.clone());
    let thinking = profile.thinking.unwrap_or_default();
    let spec = DelegationSpec::for_delegation(
        profile.clone(),
        input.prompt.clone(),
        model.clone(),
        input.scope.clone(),
        isolated,
        input.apply,
        input.checks.clone(),
    );
    let agent_slug = format!("{}-{}", input.tab_id, input.sub_id);
    let (work_cwd, iso_opt) =
        match prepare_isolation(&input.runtime, &input.tab_cwd, &agent_slug, &spec).await {
            Ok(pair) => pair,
            Err(err) => return failed_outcome(None, err.to_string()),
        };
    let worktree_path = iso_opt
        .as_ref()
        .map(|i| i.worktree.path.to_string_lossy().into_owned());
    if let Some(iso) = iso_opt {
        *input.active_isolation.lock().await = Some(iso);
    }

    let child_runtime =
        spec.build_child_runtime(&input.runtime, &work_cwd, 0, effective_read_only, false);
    let perm = if effective_read_only {
        PermissionMode::Plan
    } else {
        PermissionMode::Yolo
    };
    let session = match child_runtime.create_session(
        format!("mux:{}:{}:{}", input.tab_id, input.sub_id, input.role),
        &work_cwd,
        model,
        thinking,
        perm,
    ) {
        Ok(meta) => meta,
        Err(err) => {
            let (patch_path, branch, _, _) = finalize_leaf_isolation(
                &input.runtime,
                &input.data_dir,
                &input.tab_id,
                &input.sub_id,
                &input.active_isolation,
                false,
                &input.cancel,
            )
            .await;
            return LeafOutcome {
                status: SubagentStatus::Failed,
                summary: Some(truncate_summary(&err.to_string())),
                artifact_path: None,
                worktree_path,
                patch_path,
                branch,
                error: Some(err.to_string()),
            };
        }
    };

    let collector = Arc::new(LeafTextCollector::default());
    let full_prompt = compose_leaf_prompt(&input.role, Some(&profile), &input.prompt);
    let turn_cancel = input.cancel.child();
    let io = TurnIo {
        cancel: turn_cancel.clone(),
        events: Arc::clone(&collector) as Arc<dyn EventSink>,
        approval: Some(Arc::new(LeafApprovalGate {
            read_only: effective_read_only,
        })),
        ask: None,
    };

    let turn_res = if let Ok(res) = tokio::time::timeout(
        TIER_A_HARD_TIMEOUT,
        child_runtime.run_turn(&session.id, &full_prompt, &SessionControl::default(), io),
    )
    .await
    {
        res
    } else {
        turn_cancel.cancel();
        Err(HrnError::Tool(format!(
            "Tier A subagent timed out after {}s",
            TIER_A_HARD_TIMEOUT.as_secs()
        )))
    };
    finish_tier_a_leaf(&input, worktree_path, &collector, turn_res).await
}

async fn finish_tier_a_leaf(
    input: &TierALeafInput,
    worktree_path: Option<String>,
    collector: &LeafTextCollector,
    turn_res: Result<hrn_harness::TurnResult>,
) -> LeafOutcome {
    let (patch_path, branch, checks_passed, iso_notes) = finalize_leaf_isolation(
        &input.runtime,
        &input.data_dir,
        &input.tab_id,
        &input.sub_id,
        &input.active_isolation,
        turn_res.is_ok(),
        &input.cancel,
    )
    .await;
    let (raw_body, status, error) = match turn_res {
        Ok(turn) => {
            if checks_passed {
                (turn.final_text, SubagentStatus::Completed, None)
            } else {
                (
                    turn.final_text,
                    SubagentStatus::Failed,
                    Some("verification checks failed; patch and branch preserved".to_owned()),
                )
            }
        }
        Err(HrnError::Cancelled) => {
            let partial = collector.text();
            let text = if partial.trim().is_empty() {
                "Cancelled before producing output.".to_owned()
            } else {
                partial.trim().to_owned()
            };
            (text, SubagentStatus::Cancelled, None)
        }
        Err(err) => {
            let partial = collector.text();
            let text = if partial.trim().is_empty() {
                format!("Error: {err}")
            } else {
                format!("[partial output before error: {err}]\n\n{}", partial.trim())
            };
            (text, SubagentStatus::Failed, Some(err.to_string()))
        }
    };
    let body = append_isolation_notes(&raw_body, &iso_notes);
    let artifact_path = write_leaf_artifact(
        &input.artifacts_dir,
        &input.sub_id,
        &input.role,
        "hrn",
        &input.prompt,
        worktree_path.as_deref(),
        &body,
    );
    LeafOutcome {
        status,
        summary: Some(truncate_summary(&body)),
        artifact_path,
        worktree_path,
        patch_path,
        branch,
        error,
    }
}

/// Shared inputs for launching a Tier C cross-family `ConPTY` child pane.
pub(crate) struct TierCLeafInput {
    pub(crate) runtime: AgentRuntime,
    pub(crate) data_dir: PathBuf,
    pub(crate) tab_id: String,
    pub(crate) sub_id: String,
    pub(crate) tab_cwd: PathBuf,
    pub(crate) artifacts_dir: PathBuf,
    pub(crate) role: String,
    pub(crate) driver: AgentDriverKind,
    pub(crate) prompt: String,
    pub(crate) model_override: Option<String>,
    pub(crate) worktree: bool,
    pub(crate) apply: Option<bool>,
    pub(crate) checks: Vec<String>,
    pub(crate) scope: ScopePolicy,
    pub(crate) active_isolation: SharedIsolation,
    pub(crate) hook_url: String,
    pub(crate) hook_token: String,
    pub(crate) tool_bridge: Option<Arc<MuxToolBridge>>,
    pub(crate) tab_job: Arc<ProcessJob>,
    pub(crate) cancel: CancelFlag,
    pub(crate) ready_rx: oneshot::Receiver<()>,
    pub(crate) done_rx: oneshot::Receiver<Option<String>>,
}

/// Spawned Tier C child pane returned immediately so `MuxManager` can register it for live
/// inspection/steering while [`await_tier_c_leaf`] drives it to completion.
pub(crate) struct SpawnedTierCLeaf {
    pub(crate) pane: Arc<PtyPane>,
    pub(crate) work_cwd: PathBuf,
    pub(crate) worktree_path: Option<String>,
    pub(crate) return_file: PathBuf,
    pub(crate) cleanup_guards: Vec<CleanupGuard>,
    pub(crate) tool_publication: Option<TabToolPublication>,
}

/// Prepare worktree (via shared `prepare_isolation`) + spawn the Tier C child `ConPTY` inside
/// `tab_job` with real CLI read-only flags and `HRN_SUB_RETURN`.
pub(crate) async fn spawn_tier_c_leaf(input: &TierCLeafInput) -> Result<SpawnedTierCLeaf> {
    let profile = resolve_leaf_profile(&input.tab_cwd, &input.role);
    let effective_read_only = input.scope.read_only || profile.read_only;
    // Path-scoped leaves and read-only `agy` leaves (no native CLI read-only flag) require a
    // dedicated worktree so the parent working tree can never be mutated directly.
    let isolated = input.worktree
        || has_path_scope(&input.scope)
        || (input.driver == AgentDriverKind::Agy && effective_read_only);
    let apply = if effective_read_only {
        Some(false)
    } else {
        input.apply
    };
    let spec = DelegationSpec::for_delegation(
        profile,
        input.prompt.clone(),
        input.model_override.clone(),
        input.scope.clone(),
        isolated,
        apply,
        input.checks.clone(),
    );
    let agent_slug = format!("{}-{}", input.tab_id, input.sub_id);
    let (work_cwd, iso_opt) =
        prepare_isolation(&input.runtime, &input.tab_cwd, &agent_slug, &spec).await?;
    let worktree_path = iso_opt
        .as_ref()
        .map(|i| i.worktree.path.to_string_lossy().into_owned());
    if let Some(iso) = iso_opt {
        *input.active_isolation.lock().await = Some(iso);
    }

    let _ = std::fs::create_dir_all(&input.artifacts_dir);
    let return_file = input
        .artifacts_dir
        .join(format!("{}.return.md", input.sub_id));
    let _ = std::fs::remove_file(&return_file);

    let tool_publication = input.tool_bridge.as_ref().and_then(|bridge| {
        let binding_id = format!("{}:{}", input.tab_id, input.sub_id);
        bridge
            .publish_tab(&binding_id, work_cwd.clone(), effective_read_only)
            .ok()
    });
    let launch_spec = build_launch_spec(&TabLaunchContext {
        driver: input.driver,
        cwd: work_cwd.clone(),
        model: input.model_override.clone(),
        auto_approve: false,
        resume_session_id: None,
        cols: 120,
        rows: 36,
        hook_url: input.hook_url.clone(),
        hook_token: input.hook_token.clone(),
        tool_sock: tool_publication.as_ref().map(|p| p.sock().to_owned()),
        job: Arc::clone(&input.tab_job),
        role: TabLaunchRole::LeafSubagent {
            sub_id: input.sub_id.clone(),
            role: input.role.clone(),
            instructions: "Return a concise final answer suitable for your parent agent."
                .to_owned(),
            read_only: effective_read_only,
            return_file: Some(return_file.clone()),
        },
    })?;
    let pane = Arc::new(PtyPane::spawn(launch_spec.pty_config)?);
    if input.driver == AgentDriverKind::Claude {
        spawn_claude_trust_watcher(Arc::clone(&pane));
    }
    Ok(SpawnedTierCLeaf {
        pane,
        work_cwd,
        worktree_path,
        return_file,
        cleanup_guards: launch_spec.cleanup_guards,
        tool_publication,
    })
}

/// Drive a spawned Tier C child `ConPTY` pane through prompt submission, completion/cancel wait,
/// `HRN_SUB_RETURN` capture, authoritative worktree checks/finalization, artifact persistence, and
/// isolated child teardown (never terminating the parent `tab_job`).
pub(crate) async fn await_tier_c_leaf(
    mut input: TierCLeafInput,
    spawned: SpawnedTierCLeaf,
) -> LeafOutcome {
    let SpawnedTierCLeaf {
        pane,
        work_cwd,
        worktree_path,
        return_file,
        cleanup_guards,
        tool_publication,
    } = spawned;

    wait_for_child_ready(&pane, &mut input.ready_rx, &input.cancel).await;
    if input.cancel.is_cancelled() {
        teardown_tier_c_child(input.driver, &pane, cleanup_guards).await;
        let (patch_path, branch, _, _) = finalize_leaf_isolation(
            &input.runtime,
            &input.data_dir,
            &input.tab_id,
            &input.sub_id,
            &input.active_isolation,
            false,
            &input.cancel,
        )
        .await;
        return LeafOutcome {
            status: SubagentStatus::Cancelled,
            summary: Some("Cancelled".to_owned()),
            artifact_path: None,
            worktree_path,
            patch_path,
            branch,
            error: None,
        };
    }

    if let Err(err) =
        submit_prompt_to_pane(input.driver, &work_cwd, &pane, None, false, &input.prompt).await
    {
        teardown_tier_c_child(input.driver, &pane, cleanup_guards).await;
        let (patch_path, branch, _, _) = finalize_leaf_isolation(
            &input.runtime,
            &input.data_dir,
            &input.tab_id,
            &input.sub_id,
            &input.active_isolation,
            false,
            &input.cancel,
        )
        .await;
        return LeafOutcome {
            status: SubagentStatus::Failed,
            summary: Some(truncate_summary(&err.to_string())),
            artifact_path: None,
            worktree_path,
            patch_path,
            branch,
            error: Some(err.to_string()),
        };
    }

    let (status, hook_or_screen, error) = tokio::select! {
        biased;
        () = input.cancel.cancelled() => (SubagentStatus::Cancelled, pane.screen_text(), None),
        hook_res = &mut input.done_rx => {
            let text = hook_res
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| pane.screen_text());
            (SubagentStatus::Completed, text, None)
        }
        exit = pane.wait() => {
            let text = pane.screen_text();
            if exit.exit_code.unwrap_or(0) == 0 {
                (SubagentStatus::Completed, text, None)
            } else {
                (
                    SubagentStatus::Failed,
                    text,
                    Some(format!("child `{}` exited with code {:?}", input.driver, exit.exit_code)),
                )
            }
        }
        () = tokio::time::sleep(TIER_C_HARD_TIMEOUT) => (
            SubagentStatus::Failed,
            pane.screen_text(),
            Some("Tier C subagent timed out".to_owned()),
        ),
    };

    teardown_tier_c_child(input.driver, &pane, cleanup_guards).await;
    drop(tool_publication);
    finish_tier_c_leaf(
        &input,
        &return_file,
        worktree_path,
        status,
        hook_or_screen,
        error,
    )
    .await
}

async fn finish_tier_c_leaf(
    input: &TierCLeafInput,
    return_file: &Path,
    worktree_path: Option<String>,
    mut status: SubagentStatus,
    hook_or_screen: String,
    mut error: Option<String>,
) -> LeafOutcome {
    // Prefer structured `$HRN_SUB_RETURN` file over hook payload / raw terminal capture.
    let return_text = std::fs::read_to_string(return_file)
        .ok()
        .filter(|s| !s.trim().is_empty());
    let _ = std::fs::remove_file(return_file);
    let raw_output = return_text.unwrap_or(hook_or_screen);

    let (patch_path, branch, checks_passed, iso_notes) = finalize_leaf_isolation(
        &input.runtime,
        &input.data_dir,
        &input.tab_id,
        &input.sub_id,
        &input.active_isolation,
        status == SubagentStatus::Completed,
        &input.cancel,
    )
    .await;
    if status == SubagentStatus::Completed && !checks_passed {
        status = SubagentStatus::Failed;
        error = Some("verification checks failed; patch and branch preserved".to_owned());
    }

    let body = append_isolation_notes(&raw_output, &iso_notes);
    let artifact_path = (!body.trim().is_empty()).then(|| {
        write_leaf_artifact(
            &input.artifacts_dir,
            &input.sub_id,
            &input.role,
            input.driver.as_str(),
            &input.prompt,
            worktree_path.as_deref(),
            &body,
        )
    });
    let artifact_path = artifact_path.flatten();
    let summary = if body.trim().is_empty() {
        (status == SubagentStatus::Cancelled).then(|| "Cancelled".to_owned())
    } else {
        Some(truncate_summary(&body))
    };

    LeafOutcome {
        status,
        summary,
        artifact_path,
        worktree_path,
        patch_path,
        branch,
        error,
    }
}

async fn wait_for_child_ready(
    pane: &PtyPane,
    ready_rx: &mut oneshot::Receiver<()>,
    cancel: &CancelFlag,
) {
    let deadline = Instant::now() + TIER_C_STARTUP_SETTLE;
    loop {
        if cancel.is_cancelled() || !pane.is_alive() {
            return;
        }
        if ready_rx.try_recv().is_ok() {
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }
        if Instant::now() >= deadline {
            return;
        }
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = &mut *ready_rx => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                return;
            }
            () = tokio::time::sleep(Duration::from_millis(120)) => {}
        }
    }
}

async fn teardown_tier_c_child(
    driver: AgentDriverKind,
    pane: &PtyPane,
    cleanup_guards: Vec<CleanupGuard>,
) {
    graceful_exit_pane(driver, pane).await;
    let _ = tokio::time::timeout(Duration::from_millis(1200), pane.wait()).await;
    let _ = pane.kill();
    drop(cleanup_guards);
}

fn compose_leaf_prompt(role: &str, profile: Option<&SubagentProfile>, prompt: &str) -> String {
    let instructions = profile.map_or(
        "Execute the delegated subtask directly and summarize your findings.",
        |p| p.instructions.as_str(),
    );
    format!(
        "[hrn-mux flat leaf subagent | role: {role} | depth=1]\n\
         {instructions}\n\
         Do not attempt nested subagent delegation.\n\n\
         Task:\n{prompt}"
    )
}

fn append_isolation_notes(base: &str, notes: &[String]) -> String {
    let trimmed = base.trim();
    if notes.is_empty() {
        return trimmed.to_owned();
    }
    if trimmed.is_empty() {
        format!("[isolation]\n{}", notes.join("\n"))
    } else {
        format!("{trimmed}\n\n[isolation]\n{}", notes.join("\n"))
    }
}

fn write_leaf_artifact(
    artifacts_dir: &Path,
    sub_id: &str,
    role: &str,
    runtime: &str,
    prompt: &str,
    worktree_path: Option<&str>,
    body: &str,
) -> Option<String> {
    std::fs::create_dir_all(artifacts_dir).ok()?;
    let path = artifacts_dir.join(format!("{sub_id}.md"));
    let wt_line = worktree_path
        .map(|p| format!("- Worktree: `{p}`\n"))
        .unwrap_or_default();
    let content = format!(
        "# Subagent `{sub_id}` (`{role}` / `{runtime}`)\n\n\
         {wt_line}- Prompt:\n\n> {}\n\n\
         ## Output\n\n{}\n",
        prompt.replace('\n', "\n> "),
        body.trim()
    );
    std::fs::write(&path, content).ok()?;
    Some(path.to_string_lossy().into_owned())
}

/// Parameters for constructing an initial [`SubagentPaneDto`].
pub(crate) struct InitialSubagentSpec<'a> {
    pub(crate) id: String,
    pub(crate) tab_id: String,
    pub(crate) pane_id: Option<String>,
    pub(crate) role: String,
    pub(crate) runtime: String,
    pub(crate) model: Option<String>,
    pub(crate) tier: SubagentTier,
    pub(crate) prompt: &'a str,
}

/// Build an initial [`SubagentPaneDto`] in [`SubagentStatus::Running`] state.
pub(crate) fn initial_subagent_dto(spec: InitialSubagentSpec<'_>) -> SubagentPaneDto {
    SubagentPaneDto {
        id: spec.id,
        tab_id: spec.tab_id,
        pane_id: spec.pane_id,
        role: spec.role,
        runtime: spec.runtime,
        model: spec.model,
        tier: spec.tier,
        status: SubagentStatus::Running,
        prompt_preview: preview_text(spec.prompt, 120),
        summary: None,
        artifact_path: None,
        worktree_path: None,
        patch_path: None,
        branch: None,
        started_at_ms: now_unix_ms(),
        finished_at_ms: None,
        error: None,
    }
}

/// Truncate arbitrary text cleanly on a UTF-8 char boundary for concise previews/summaries.
pub(crate) fn preview_text(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    let mut out: String = trimmed.chars().take(max_chars).collect();
    if trimmed.chars().count() > max_chars {
        out.push('…');
    }
    out
}

fn truncate_summary(raw: &str) -> String {
    preview_text(raw, MAX_SUMMARY_CHARS)
}

fn failed_outcome(worktree_path: Option<String>, message: String) -> LeafOutcome {
    LeafOutcome {
        status: SubagentStatus::Failed,
        summary: Some(truncate_summary(&message)),
        artifact_path: None,
        worktree_path,
        patch_path: None,
        branch: None,
        error: Some(message),
    }
}

#[derive(Default)]
struct LeafTextCollector(Mutex<String>);

impl LeafTextCollector {
    fn text(&self) -> String {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl EventSink for LeafTextCollector {
    fn emit(&self, event: AgentEvent) -> BoxFuture<bool> {
        if let AgentEvent::TextDelta { delta } = event {
            let mut guard = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.push_str(&delta);
        }
        Box::pin(async { true })
    }
}

struct LeafApprovalGate {
    read_only: bool,
}

impl ApprovalGate for LeafApprovalGate {
    fn await_decision(
        &self,
        _req: ApprovalRequest,
        _cancel: CancelFlag,
    ) -> BoxFuture<Result<ApprovalDecision>> {
        let decision = if self.read_only {
            ApprovalDecision::Deny
        } else {
            ApprovalDecision::once()
        };
        Box::pin(async move { Ok(decision) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_leaf_target_routes_cross_family_to_tier_c_and_hrn_to_tier_a() {
        assert_eq!(
            resolve_leaf_target("scout", None).expect("scout"),
            LeafRuntimeTarget::TierA {
                profile_name: "scout".to_owned()
            }
        );
        assert_eq!(
            resolve_leaf_target("implementer", None).expect("implementer"),
            LeafRuntimeTarget::TierA {
                profile_name: "task".to_owned()
            }
        );
        assert_eq!(
            resolve_leaf_target("codex", None).expect("codex"),
            LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Codex
            }
        );
        assert_eq!(
            resolve_leaf_target("claude-opus", None).expect("claude"),
            LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Claude
            }
        );
        assert_eq!(
            resolve_leaf_target("agy", None).expect("agy"),
            LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Agy
            }
        );
        assert_eq!(
            resolve_leaf_target("reviewer", Some("codex")).expect("override"),
            LeafRuntimeTarget::TierC {
                driver: AgentDriverKind::Codex
            }
        );
        assert!(resolve_leaf_target("scout", Some("invalid-rt")).is_err());
    }
}
