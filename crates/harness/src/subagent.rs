//! Subagent delegation tool (`task`): starts isolated child agents (async in background or
//! synchronous when `!async_mode` / `profile.blocking`), with bounded recursion depth and
//! concurrency from `[task]` (`TaskConfig`), multi-step chains, structured output validation,
//! per-call model gating, and optional git worktree isolation.

use crate::agents::run as run_agent_job;
use crate::agents::{AgentRecord, GuardSlot, JobStatus, LiveHandle, NewAgent, ReviveSpec};
use crate::agents::{Job, JobIsolation};
use crate::join::join_all;
use crate::pinned::PinnedTool;
use crate::registry::ToolRegistry;
use crate::runtime::AgentRuntime;
use crate::scope::filter_tools;
use crate::think_yield::YieldTool;
use crate::wait::WaitTool;
use hrn_kernel::{
    BoxFuture, CancelFlag, HrnError, PermissionMode, Result, SessionMeta, Tool, ToolApproval,
    ToolContext, ToolEffect, ToolOutput, ToolSpec,
};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

pub use crate::profiles::{
    SubagentProfile, default_subagent_profiles, format_agents_catalog, load_subagent_profiles,
    lookup_profile,
};

const TOOL_NAME: &str = "task";
/// The `task` description, as data.
const DESCRIPTION: &str = include_str!("../prompts/tools/task.md");

/// Tool allowing an agent to delegate scoped subtasks to isolated child sessions.
pub struct SubagentTool {
    runtime: AgentRuntime,
    depth: usize,
    parent_profile: Option<SubagentProfile>,
}

impl SubagentTool {
    /// Construct a root-level `task` tool bound to `runtime` (whose registry tracks the
    /// agents it starts).
    pub fn new(runtime: AgentRuntime) -> Self {
        runtime.agents().attach_host(&runtime);
        Self {
            runtime,
            depth: 0,
            parent_profile: None,
        }
    }

    fn nested(runtime: AgentRuntime, depth: usize, parent_profile: SubagentProfile) -> Self {
        Self {
            runtime,
            depth,
            parent_profile: Some(parent_profile),
        }
    }
}

fn preview(task: &str) -> String {
    if task.len() > 80 {
        format!(
            "{}...",
            task.get(..task.floor_char_boundary(80)).unwrap_or_default()
        )
    } else {
        task.to_owned()
    }
}

pub(crate) fn filter_child_tools(
    runtime: &AgentRuntime,
    profile: &SubagentProfile,
    depth: usize,
    force_read_only: bool,
) -> ToolRegistry {
    let effective_read_only = profile.read_only || force_read_only;
    let mut child_tools = filter_tools(
        runtime.tools(),
        effective_read_only,
        &profile.tools,
        &profile.deny_tools,
        false,
    );
    // The child never sees `ask` (no UI); it gets nested `task` (and `wait`) only when allowed.
    child_tools.remove(TOOL_NAME);
    child_tools.remove("ask");
    child_tools.remove("wait");
    let allows_nested = profile.tools.is_empty() || profile.tools.iter().any(|t| t == TOOL_NAME);
    let denies_nested = profile.deny_tools.iter().any(|t| t == TOOL_NAME);
    let spawns_forbids_all = profile.spawns.as_deref() == Some(&[]);
    let max_depth = runtime.task_config().max_recursion_depth;
    if depth + 1 < max_depth
        && !effective_read_only
        && allows_nested
        && !denies_nested
        && !spawns_forbids_all
    {
        let nested = SubagentTool::nested(
            runtime.with_tools(child_tools.clone()),
            depth + 1,
            profile.clone(),
        );
        child_tools.register(Arc::new(nested));
        child_tools.register(Arc::new(WaitTool::with_agents(
            Arc::clone(runtime.procs()),
            Arc::clone(runtime.agents()),
        )));
    }
    child_tools
}

/// Prepare git worktree isolation for a [`DelegationSpec`] when `spec.isolated` is set.
/// Shared by `task`, `hrn-mux` Tier A/C leaves, and `hrn mcp serve`.
///
/// # Errors
/// Returns an error when isolation is requested but no [`crate::WorktreeIsolator`] is configured,
/// or when preparing the worktree fails.
pub async fn prepare_isolation(
    runtime: &AgentRuntime,
    repo_cwd: &std::path::Path,
    agent_id: &str,
    spec: &DelegationSpec,
) -> Result<(std::path::PathBuf, Option<JobIsolation>)> {
    if !spec.isolated {
        return Ok((repo_cwd.to_path_buf(), None));
    }
    let isolator = runtime.isolator().cloned().ok_or_else(|| {
        HrnError::Tool("worktree isolation is not configured in this runtime".into())
    })?;
    let wt = isolator.prepare(repo_cwd, agent_id).await?;
    let cwd = wt.path.clone();
    let mut config = runtime.task_config().isolation.clone();
    if let Some(apply) = spec.apply {
        config.apply = apply;
    }
    Ok((
        cwd,
        Some(JobIsolation {
            isolator,
            worktree: wt,
            allowed_paths: spec.scope.allowed_paths.clone(),
            denied_paths: spec.scope.denied_paths.clone(),
            config,
            checks: spec.checks.clone(),
        }),
    ))
}

/// What happened to one prepared item.
enum Started {
    Running {
        id: String,
        profile: String,
    },
    Sync {
        record: Arc<AgentRecord>,
        job: Box<Job>,
    },
    Refused(String),
}

/// The fixed parts of one `task` call, shared by all of its items.
struct Launch<'a> {
    runtime: &'a AgentRuntime,
    ctx: &'a ToolContext,
    depth: usize,
    parent: &'a SessionMeta,
    context: Option<&'a str>,
}

impl Launch<'_> {
    /// Register, set up (including worktree isolation if requested), and spawn or stage one agent.
    async fn start(&self, p: PreparedSubagentItem) -> Result<Started> {
        let sync = !self.runtime.task_config().async_mode || p.profile.blocking;
        self.start_inner(p, sync).await
    }

    async fn start_inner(&self, p: PreparedSubagentItem, sync: bool) -> Result<Started> {
        let agents = self.runtime.agents();
        agents.attach_host(self.runtime);
        let max_concurrency = self.runtime.task_config().max_concurrency;
        let parent_agent = agents.agent_id_for_session(&self.ctx.session_id);
        let cancel = if self.depth == 0 && !sync {
            CancelFlag::new()
        } else {
            self.ctx.cancel.child()
        };
        let mut guard = match agents.register(
            NewAgent {
                name: p.name.clone(),
                profile: p.profile.name.clone(),
                owner: self.ctx.session_id.clone(),
                root: self.ctx.root_session_id.clone(),
                parent: parent_agent,
                task: preview(&p.task),
                cancel,
            },
            max_concurrency,
        ) {
            Ok(guard) => guard,
            Err(running) => {
                return Ok(Started::Refused(format!(
                    "max concurrent subagents ({max_concurrency}) reached \
                     ({running} running); `wait` for one to finish, then spawn again"
                )));
            }
        };
        if sync {
            guard.suppress_delivery();
        }
        let record = Arc::clone(guard.record());
        let slot: GuardSlot = Arc::new(Mutex::new(Some(guard)));
        let job = match self.prepare_job(p, &record, &slot).await {
            Ok(job) => job,
            Err(err) => {
                discard(&slot, &err);
                return Err(err);
            }
        };
        if sync {
            return Ok(Started::Sync {
                record,
                job: Box::new(job),
            });
        }
        if let Err(err) = agents.spawn(Box::pin(run_agent_job(job))) {
            discard(&slot, &err);
            return Err(err);
        }
        Ok(Started::Running {
            id: record.id.clone(),
            profile: record.profile.clone(),
        })
    }

    async fn prepare_isolation(
        &self,
        p: &PreparedSubagentItem,
        record: &AgentRecord,
    ) -> Result<(std::path::PathBuf, Option<JobIsolation>)> {
        let (cwd, iso) = prepare_isolation(self.runtime, &self.ctx.cwd, &record.id, p).await?;
        if let Some(ref job_iso) = iso {
            record.set_worktree(job_iso.worktree.clone());
        }
        Ok((cwd, iso))
    }

    async fn prepare_job(
        &self,
        p: PreparedSubagentItem,
        record: &AgentRecord,
        slot: &GuardSlot,
    ) -> Result<Job> {
        let (child_cwd, isolation) = self.prepare_isolation(&p, record).await?;
        let plan_mode = self.ctx.permission_mode == PermissionMode::Plan;
        let child_runtime =
            p.build_child_runtime(self.runtime, &child_cwd, self.depth, plan_mode, true);
        let profile = p.profile;

        let mode = if plan_mode || profile.read_only || p.scope.read_only {
            PermissionMode::Plan
        } else {
            self.ctx.permission_mode
        };
        let mut session = child_runtime.create_child_session_in(
            self.parent,
            &child_cwd,
            self.parent.head_node_id.clone(),
            format!("subagent:{}", profile.name),
            p.model.clone(),
            mode,
        )?;
        if let Some(thinking) = resolve_child_thinking(
            self.runtime,
            session.model.as_deref(),
            p.effort,
            p.model_level,
            profile.thinking,
        ) {
            session.thinking = thinking;
            child_runtime.store.update_session(&session)?;
        }
        record.set_session(&session.id);

        let instructions = profile.instructions.clone();
        let revive_spec = ReviveSpec {
            profile,
            scope: p.scope,
            depth: self.depth,
            parent_model: self.parent.model.clone(),
            model_from_profile: p.model_from_profile,
            approval: self.ctx.approval.clone(),
            cwd: child_cwd,
        };
        record.set_live(
            LiveHandle {
                runtime: child_runtime.clone(),
                session: session.clone(),
                parent_model: self.parent.model.clone(),
                model_from_profile: p.model_from_profile,
                approval: self.ctx.approval.clone(),
            },
            Some(revive_spec),
        );

        let (prompt, extra_steps) = build_job_prompts(
            &instructions,
            self.context,
            &p.task,
            p.steps,
            &p.solution_space,
            p.output_schema.as_ref(),
        );
        Ok(Job {
            runtime: child_runtime,
            session,
            parent_model: self.parent.model.clone(),
            model_from_profile: p.model_from_profile,
            prompt,
            extra_steps,
            output_schema: p.output_schema,
            schema_mode: p.schema_mode,
            isolation,
            approval: self.ctx.approval.clone(),
            slot: Arc::clone(slot),
        })
    }
}

fn discard(slot: &GuardSlot, err: &HrnError) {
    let guard = slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(guard) = guard {
        guard.discard(err.to_string());
    }
}

fn report(
    async_started: &[(String, String)],
    sync_settled: &[Arc<AgentRecord>],
    notes: &[String],
) -> ToolOutput {
    let mut out = String::new();
    let any_started = !async_started.is_empty() || !sync_settled.is_empty();
    if !any_started {
        out.push_str("No agent was started:");
    }
    if !async_started.is_empty() {
        let _ = write!(
            out,
            "Spawned {} background agent{} (results arrive on their own as a follow-up message):",
            async_started.len(),
            if async_started.len() == 1 { "" } else { "s" }
        );
        for (id, profile) in async_started {
            let _ = write!(out, "\n- `{id}` [{profile}]");
        }
        out.push_str(
            "\nCall `wait` only when you have nothing else to do. `read agent://<id>` shows an \
             agent's status and output, `write agent://<id>` messages a running agent, \
             `write proc://<id>/kill` (empty content) cancels it.",
        );
    }
    for rec in sync_settled {
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&rec.format_summary());
    }
    for note in notes {
        out.push_str("\n- ");
        out.push_str(note);
    }
    if !any_started {
        return ToolOutput::err(out);
    }
    if async_started.is_empty()
        && !sync_settled.is_empty()
        && sync_settled
            .iter()
            .all(|r| r.snapshot().status == JobStatus::Failed)
    {
        return ToolOutput::err(out);
    }
    ToolOutput::ok(out)
}

impl Tool for SubagentTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TOOL_NAME.to_owned(),
            description: DESCRIPTION.to_owned(),
            parameters: build_spec_parameters(self.runtime.task_config()),
        }
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Mutating
    }

    fn approval(&self, _args: &Value) -> ToolApproval {
        ToolApproval::read()
    }

    fn summarize_call(&self, args: &Value) -> String {
        if let Some(items) = args.get("tasks").and_then(Value::as_array) {
            let first = items
                .first()
                .and_then(|i| {
                    i.get("task").and_then(Value::as_str).or_else(|| {
                        i.get("steps")
                            .and_then(Value::as_array)
                            .and_then(|s| s.first())
                            .and_then(Value::as_str)
                    })
                })
                .unwrap_or("");
            return match items.len() {
                0 => String::new(),
                1 => preview(first),
                n => format!("{n} agents: {}", preview(first)),
            };
        }
        let flat = args
            .get("task")
            .and_then(Value::as_str)
            .or_else(|| {
                args.get("steps")
                    .and_then(Value::as_array)
                    .and_then(|s| s.first())
                    .and_then(Value::as_str)
            })
            .unwrap_or("");
        preview(flat)
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let runtime = self.runtime.clone();
        let depth = self.depth;
        let parent_profile = self.parent_profile.clone();
        let ctx = ctx.clone();

        Box::pin(async move {
            let max_depth = runtime.task_config().max_recursion_depth;
            if depth >= max_depth {
                return Ok(ToolOutput::err(format!(
                    "subagent recursion depth limit ({max_depth}) reached"
                )));
            }
            let batch = prepare_subagent_batch(&runtime, &ctx, &args, parent_profile.as_ref())?;
            let parent = runtime.store.get_session(&ctx.session_id)?.ok_or_else(|| {
                HrnError::NotFound(format!("unknown parent session `{}`", ctx.session_id))
            })?;
            let launch = Launch {
                runtime: &runtime,
                ctx: &ctx,
                depth,
                parent: &parent,
                context: batch.context.as_deref(),
            };
            let mut async_started = Vec::new();
            let mut sync_records = Vec::new();
            let mut sync_futs: Vec<BoxFuture<()>> = Vec::new();
            let mut notes = Vec::new();
            for mut p in batch.items {
                notes.append(&mut p.warnings);
                let label = p.name.clone().unwrap_or_else(|| p.profile.name.clone());
                match launch.start(p).await {
                    Ok(Started::Running { id, profile }) => async_started.push((id, profile)),
                    Ok(Started::Sync { record, job }) => {
                        sync_records.push(record);
                        sync_futs.push(Box::pin(run_agent_job(*job)));
                    }
                    Ok(Started::Refused(why)) => {
                        notes.push(format!("`{label}` not started: {why}"));
                    }
                    Err(err) => notes.push(format!("`{label}` failed to start: {err}")),
                }
            }
            if !sync_futs.is_empty() {
                let _ = join_all(sync_futs).await;
            }
            Ok(report(&async_started, &sync_records, &notes))
        })
    }
}

#[cfg(test)]
#[path = "subagent_tests.rs"]
mod tests;

// ===== merged from subagent_prepare.rs =====
// `task` tool call-shape normalization (batch vs flat), per-call model gating, parent
// `spawns` / self-recursion policy, and per-item validation.

use crate::profiles::available_profile_names;
use crate::scope::ScopePolicy;
use crate::task_config::TaskConfig;
use hrn_kernel::{LevelSuffix, ThinkingLevel, split_level_suffix};
use std::collections::BTreeMap;

/// Unified delegation specification shared across `task`, `hrn-mux` leaves, and `hrn mcp serve`.
pub type DelegationSpec = PreparedSubagentItem;

/// One validated `task` / delegation item ready to launch.
#[derive(Clone, Debug)]
pub struct PreparedSubagentItem {
    /// Optional user-chosen unique agent name.
    pub name: Option<String>,
    /// Primary task prompt text (or step summary when `steps` is non-empty).
    pub task: String,
    /// Bucketed prompt chain (`len <= 4`); empty when a plain `task` string was given.
    pub steps: Vec<String>,
    /// Verbatim `solutionSpace` string passed to the `auto` thinking classifier.
    pub solution_space: String,
    /// Optional explicit reasoning effort override (`lo` -> Low, `med` -> Medium, `hi` -> High).
    pub effort: Option<ThinkingLevel>,
    /// Effective structured JSON Schema (`item.outputSchema -> profile.output -> None`).
    pub output_schema: Option<Value>,
    /// How structured schema failures are handled (`Permissive` vs `Strict`).
    pub schema_mode: SchemaMode,
    /// Whether this item runs in a dedicated git worktree.
    pub isolated: bool,
    /// Optional per-call override for whether to apply the captured patch into the parent repo.
    pub apply: Option<bool>,
    /// Caller-pinned verification commands run inside the worker (`PinnedTool`) and authoritatively
    /// in `finalize_delegation_isolation` before apply/commit.
    pub checks: Vec<String>,
    /// Resolved subagent profile.
    pub profile: SubagentProfile,
    /// Resolved model override selector (without trailing `:level` suffix), if any.
    pub model: Option<String>,
    /// Whether `model` originated from the profile front matter rather than config or per-call args.
    pub model_from_profile: bool,
    /// Optional thinking level extracted from a `:level` suffix on the model selector.
    pub model_level: Option<ThinkingLevel>,
    /// Path, tool, read-only, and step-limit scope constraints for this item.
    pub scope: ScopePolicy,
    /// Non-fatal lenient-validation warnings (e.g. blank `solutionSpace` fallback).
    pub warnings: Vec<String>,
}

impl PreparedSubagentItem {
    /// Build a flat (`depth = 1`) [`DelegationSpec`] for an `hrn-mux` leaf or MCP delegation.
    #[must_use]
    pub fn for_delegation(
        profile: SubagentProfile,
        task: String,
        model: Option<String>,
        scope: ScopePolicy,
        isolated: bool,
        apply: Option<bool>,
        checks: Vec<String>,
    ) -> Self {
        Self {
            name: None,
            task,
            steps: Vec::new(),
            solution_space: String::new(),
            effort: None,
            output_schema: None,
            schema_mode: SchemaMode::Permissive,
            isolated,
            apply,
            checks,
            profile,
            model,
            model_from_profile: false,
            model_level: None,
            scope,
            warnings: Vec::new(),
        }
    }

    /// Build the scoped child [`AgentRuntime`] for this delegation spec using the single shared
    /// tool filter, step budget (`TaskConfig::max_steps_for`), [`ScopePolicy`], and post-filter
    /// [`PinnedTool`] registration for `self.checks`.
    #[must_use]
    pub fn build_child_runtime(
        &self,
        base_runtime: &AgentRuntime,
        child_cwd: &std::path::Path,
        depth: usize,
        plan_mode: bool,
        allow_nested: bool,
    ) -> AgentRuntime {
        let effective_read_only = plan_mode || self.profile.read_only || self.scope.read_only;
        let mut child_tools = if allow_nested {
            filter_child_tools(base_runtime, &self.profile, depth, plan_mode)
        } else {
            let mut tools = filter_tools(
                base_runtime.tools(),
                effective_read_only,
                &self.profile.tools,
                &self.profile.deny_tools,
                false,
            );
            tools.remove(TOOL_NAME);
            tools.remove("ask");
            tools.remove("wait");
            tools
        };
        if self.output_schema.is_some() && child_tools.get("yield").is_none() {
            child_tools.register(Arc::new(YieldTool));
        }

        let mut child_runtime = base_runtime.with_tools(child_tools).as_subagent();
        if !allow_nested {
            let mut task_cfg = base_runtime.task_config().clone();
            task_cfg.max_recursion_depth = 1;
            child_runtime = child_runtime.with_task_config(task_cfg);
        }
        if self.profile.advisor != Some(true) {
            child_runtime = child_runtime.without_advisor();
        }
        let max_steps = base_runtime.task_config().max_steps_for(
            &self.profile.name,
            &self.profile.aliases,
            self.profile.max_steps,
        );
        child_runtime = child_runtime.with_max_steps(max_steps);
        if !self.scope.is_empty() {
            child_runtime = self
                .scope
                .apply_to_runtime(&child_runtime, child_cwd.to_path_buf());
        }
        // Re-register caller-pinned `check` AFTER path-scope filtering strips arbitrary `check`.
        if !self.checks.is_empty()
            && !effective_read_only
            && let Some(check_tool) = base_runtime.tools().get("check")
        {
            let mut tools = child_runtime.tools().clone();
            tools.register(Arc::new(PinnedTool::pinned_check(check_tool, &self.checks)));
            child_runtime = child_runtime.with_tools(tools);
        }
        child_runtime
    }
}

/// Validated `task` invocation (either batch `{ context, tasks[] }` or flat single item).
#[derive(Clone, Debug)]
pub struct PreparedSubagentBatch {
    /// Optional shared context prepended to every item in the batch.
    pub context: Option<String>,
    /// Validated subagent items ready for launch.
    pub items: Vec<PreparedSubagentItem>,
}

/// Parse and validate a `task` tool call in either batch (`{ context, tasks[] }`) or flat
/// single-item (`{ agent?, task|steps, solutionSpace?, ... }`) shape using an active
/// [`ToolContext`].
///
/// # Errors
/// Returns an error if the call shape, profile, spawn policy, effort, structured schema,
/// isolation flag, or per-call model override is invalid.
pub fn prepare_subagent_batch(
    runtime: &AgentRuntime,
    ctx: &ToolContext,
    args: &Value,
    parent_profile: Option<&SubagentProfile>,
) -> Result<PreparedSubagentBatch> {
    prepare_subagent_batch_for_cwd(
        runtime,
        &ctx.cwd,
        ctx.permission_mode,
        Some(ctx.session_id.as_str()),
        args,
        parent_profile,
    )
}

/// Parse and validate a subagent batch or flat single-item spec against `cwd`, `permission_mode`,
/// and an optional parent `session_id` (shared by [`SubagentTool`] and CLI entrypoints).
///
/// # Errors
/// Returns an error if the call shape, profile, spawn policy, effort, structured schema,
/// isolation flag, or per-call model override is invalid.
pub fn prepare_subagent_batch_for_cwd(
    runtime: &AgentRuntime,
    cwd: &std::path::Path,
    permission_mode: PermissionMode,
    session_id: Option<&str>,
    args: &Value,
    parent_profile: Option<&SubagentProfile>,
) -> Result<PreparedSubagentBatch> {
    let (context, raw_items) = extract_shape(args)?;
    let profiles = load_subagent_profiles(runtime.fs.as_ref(), cwd)?;
    let effective_parent = parent_profile.cloned().or_else(|| {
        let sid = session_id?;
        let parent_id = runtime.agents().agent_id_for_session(sid)?;
        let rec = runtime.agents().get(&parent_id)?;
        lookup_profile(&profiles, &rec.profile).cloned()
    });

    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(raw_items.len());
    for (i, item) in raw_items.iter().enumerate() {
        out.push(prepare_item(
            runtime,
            permission_mode,
            item,
            i,
            &profiles,
            effective_parent.as_ref(),
            &mut seen,
        )?);
    }
    Ok(PreparedSubagentBatch {
        context,
        items: out,
    })
}

fn extract_shape(args: &Value) -> Result<(Option<String>, Vec<&Value>)> {
    if args.get("tasks").is_some() {
        if args.get("agent").is_some() || args.get("task").is_some() || args.get("steps").is_some()
        {
            return Err(HrnError::Tool(
                "task: cannot mix top-level `agent`, `task`, or `steps` with `tasks`".into(),
            ));
        }
        let context = args
            .get("context")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .ok_or_else(|| {
                HrnError::Tool(
                    "task: `context` is required (non-empty string) when using batched `tasks`"
                        .into(),
                )
            })?
            .to_owned();
        let items = args
            .get("tasks")
            .and_then(Value::as_array)
            .filter(|items| !items.is_empty())
            .ok_or_else(|| {
                HrnError::Tool(
                    "task requires a non-empty `tasks` array of `{ name?, agent?, task, solutionSpace }`"
                        .into(),
                )
            })?;
        return Ok((Some(context), items.iter().collect()));
    }
    if args.get("task").is_none() && args.get("steps").is_none() {
        return Err(HrnError::Tool(
            "task requires `{ context, tasks: [...] }` or a flat `{ task, ... }` object".into(),
        ));
    }
    let context = args
        .get("context")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .map(str::to_owned);
    Ok((context, vec![args]))
}

fn prepare_item(
    runtime: &AgentRuntime,
    permission_mode: PermissionMode,
    item: &Value,
    idx: usize,
    profiles: &BTreeMap<String, SubagentProfile>,
    parent_profile: Option<&SubagentProfile>,
    seen_names: &mut BTreeSet<String>,
) -> Result<PreparedSubagentItem> {
    let cfg = runtime.task_config();
    let name = parse_unique_name(item, seen_names)?;
    let profile = resolve_item_profile(item, profiles, cfg, parent_profile)?;
    let (task, steps) = parse_task_and_steps(item, idx, cfg)?;
    let label = name.as_deref().unwrap_or(&profile.name);
    let mut warnings = Vec::new();
    let solution_space = parse_solution_space(item, &task, label, &mut warnings)?;
    let effort = parse_effort(item, cfg)?;
    let (output_schema, schema_mode) = parse_structured(item, cfg, &profile)?;
    let isolated = parse_isolated(item, permission_mode, runtime, cfg)?;
    let apply = item.get("apply").and_then(Value::as_bool);
    let checks = parse_checks(item);
    let (model, model_from_profile, model_level) = parse_model(item, runtime, cfg, &profile)?;

    Ok(PreparedSubagentItem {
        name,
        task,
        steps,
        solution_space,
        effort,
        output_schema,
        schema_mode,
        isolated,
        apply,
        checks,
        profile,
        model,
        model_from_profile,
        model_level,
        scope: ScopePolicy::from_tool_args(item),
        warnings,
    })
}

fn parse_checks(item: &Value) -> Vec<String> {
    if let Some(arr) = item.get("checks").and_then(Value::as_array) {
        return arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
    }
    if let Some(single) = item
        .get("check")
        .or_else(|| item.get("checks"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return vec![single.to_owned()];
    }
    Vec::new()
}

fn parse_unique_name(item: &Value, seen: &mut BTreeSet<String>) -> Result<Option<String>> {
    let name = item
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_owned);
    if let Some(name) = &name
        && !seen.insert(name.to_ascii_lowercase())
    {
        return Err(HrnError::Tool(format!(
            "task: the name `{name}` is used twice in one call"
        )));
    }
    Ok(name)
}

fn resolve_item_profile(
    item: &Value,
    profiles: &BTreeMap<String, SubagentProfile>,
    cfg: &TaskConfig,
    parent_profile: Option<&SubagentProfile>,
) -> Result<SubagentProfile> {
    let profile_name = item.get("agent").and_then(Value::as_str).unwrap_or("scout");
    let profile = lookup_profile(profiles, profile_name)
        .cloned()
        .ok_or_else(|| {
            let known = available_profile_names(profiles);
            HrnError::Tool(format!(
                "unknown subagent profile `{profile_name}` (available: {})",
                known.join(", ")
            ))
        })?;
    if cfg.is_agent_disabled(&profile.name)
        || cfg.is_agent_disabled(profile_name)
        || profile.aliases.iter().any(|a| cfg.is_agent_disabled(a))
    {
        return Err(HrnError::Tool(format!(
            "subagent profile `{}` is disabled by `[task] disabled_agents`",
            profile.name
        )));
    }
    if let Some(parent) = parent_profile {
        check_spawn_policy(parent, &profile)?;
    }
    Ok(profile)
}

fn profiles_same(a: &SubagentProfile, b: &SubagentProfile) -> bool {
    a.name.eq_ignore_ascii_case(&b.name)
        || a.aliases.iter().any(|x| x.eq_ignore_ascii_case(&b.name))
        || b.aliases.iter().any(|x| x.eq_ignore_ascii_case(&a.name))
}

fn check_spawn_policy(parent: &SubagentProfile, target: &SubagentProfile) -> Result {
    let is_self = profiles_same(parent, target);
    if let Some(allow) = &parent.spawns {
        if allow.is_empty() {
            return Err(HrnError::Tool(format!(
                "agent `{}` is not permitted to spawn subagents (`spawns` is empty)",
                parent.name
            )));
        }
        let explicitly_named = allow.iter().any(|entry| {
            entry.eq_ignore_ascii_case(&target.name)
                || target.aliases.iter().any(|a| entry.eq_ignore_ascii_case(a))
        });
        let wildcard = allow.iter().any(|entry| entry == "*");
        if !explicitly_named && !wildcard {
            return Err(HrnError::Tool(format!(
                "agent `{}` cannot spawn `{}` (allowed `spawns`: {})",
                parent.name,
                target.name,
                allow.join(", ")
            )));
        }
        if is_self && !explicitly_named {
            return Err(HrnError::Tool(format!(
                "self-recursion blocked (`blocked_agent`): agent `{}` cannot spawn itself",
                parent.name
            )));
        }
        return Ok(());
    }
    if is_self {
        return Err(HrnError::Tool(format!(
            "self-recursion blocked (`blocked_agent`): agent `{}` cannot spawn itself",
            parent.name
        )));
    }
    Ok(())
}

fn parse_task_and_steps(
    item: &Value,
    idx: usize,
    cfg: &TaskConfig,
) -> Result<(String, Vec<String>)> {
    let raw_task = item
        .get("task")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned);
    if let Some(raw_steps) = item.get("steps") {
        if !cfg.steps {
            return Err(HrnError::Tool(
                "task: `steps` is disabled (enable `[task] steps = true`)".into(),
            ));
        }
        let arr = raw_steps
            .as_array()
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                HrnError::Tool(format!(
                    "task: tasks[{idx}].steps must be a non-empty array of strings"
                ))
            })?;
        let mut parsed = Vec::with_capacity(arr.len());
        for (si, val) in arr.iter().enumerate() {
            let text = val
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    HrnError::Tool(format!(
                        "task: tasks[{idx}].steps[{si}] must be a non-empty string"
                    ))
                })?;
            parsed.push(text.to_owned());
        }
        let mut bucketed = bucket_steps(&parsed);
        let summary = raw_task
            .clone()
            .unwrap_or_else(|| parsed.first().cloned().unwrap_or_default());
        if let Some(intro) = raw_task
            && let Some(first) = bucketed.first_mut()
        {
            *first = format!("{intro}\n\n{first}");
        }
        return Ok((summary, bucketed));
    }
    let task = raw_task.ok_or_else(|| {
        HrnError::Tool(format!(
            "task: tasks[{idx}] needs a non-empty string `task`"
        ))
    })?;
    Ok((task, Vec::new()))
}

fn parse_solution_space(
    item: &Value,
    fallback_task: &str,
    label: &str,
    warnings: &mut Vec<String>,
) -> Result<String> {
    match item
        .get("solutionSpace")
        .or_else(|| item.get("solution_space"))
    {
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.trim().to_owned()),
        None | Some(Value::Null | Value::String(_)) => {
            warnings.push(format!(
                "`{label}`: `solutionSpace` was blank or missing; fell back to `task` text"
            ));
            Ok(fallback_task.to_owned())
        }
        Some(_) => Err(HrnError::Tool(
            "task: `solutionSpace` must be a string".into(),
        )),
    }
}

fn parse_effort(item: &Value, cfg: &TaskConfig) -> Result<Option<ThinkingLevel>> {
    let Some(raw) = item.get("effort") else {
        return Ok(None);
    };
    if !cfg.enable_effort {
        return Err(HrnError::Tool(
            "task: `effort` is disabled (enable `[task] enable_effort = true`)".into(),
        ));
    }
    let s = raw
        .as_str()
        .ok_or_else(|| HrnError::Tool("task: `effort` must be one of `lo`, `med`, `hi`".into()))?;
    match s.trim().to_ascii_lowercase().as_str() {
        "lo" => Ok(Some(ThinkingLevel::Low)),
        "med" => Ok(Some(ThinkingLevel::Medium)),
        "hi" => Ok(Some(ThinkingLevel::High)),
        other => Err(HrnError::Tool(format!(
            "task: invalid `effort` `{other}` (expected `lo`, `med`, or `hi`)"
        ))),
    }
}

fn parse_structured(
    item: &Value,
    cfg: &TaskConfig,
    profile: &SubagentProfile,
) -> Result<(Option<Value>, SchemaMode)> {
    let raw_schema = item.get("outputSchema");
    let raw_mode = item.get("schemaMode");
    if (raw_schema.is_some() || raw_mode.is_some()) && !cfg.structured && !profile.structured {
        return Err(HrnError::Tool(
            "task: `outputSchema`/`schemaMode` require `[task] structured = true` or a profile with `structured: true`"
                .into(),
        ));
    }
    let mode = match raw_mode {
        None => SchemaMode::Permissive,
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "permissive" => SchemaMode::Permissive,
            "strict" => SchemaMode::Strict,
            other => {
                return Err(HrnError::Tool(format!(
                    "task: invalid `schemaMode` `{other}` (expected `permissive` or `strict`)"
                )));
            }
        },
        Some(_) => {
            return Err(HrnError::Tool(
                "task: `schemaMode` must be `permissive` or `strict`".into(),
            ));
        }
    };
    let item_schema = match raw_schema {
        None => None,
        Some(v @ (Value::Object(_) | Value::Bool(_))) => Some(v.clone()),
        Some(_) => {
            return Err(HrnError::Tool(
                "task: `outputSchema` must be a JSON Schema object".into(),
            ));
        }
    };
    Ok((item_schema.or_else(|| profile.output.clone()), mode))
}

fn parse_isolated(
    item: &Value,
    permission_mode: PermissionMode,
    runtime: &AgentRuntime,
    cfg: &TaskConfig,
) -> Result<bool> {
    let isolated = match item.get("isolated") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(HrnError::Tool("task: `isolated` must be a boolean".into())),
    };
    if isolated {
        if permission_mode == PermissionMode::Plan {
            return Err(HrnError::Tool(
                "task: `isolated: true` is rejected in Plan mode".into(),
            ));
        }
        if !cfg.isolation.enabled {
            return Err(HrnError::Tool(
                "task: `isolated: true` requires `[task.isolation] enabled = true`".into(),
            ));
        }
        if runtime.isolator().is_none() {
            return Err(HrnError::Tool(
                "task: worktree isolation is not configured in this runtime".into(),
            ));
        }
    }
    Ok(isolated)
}

fn resolve_child_thinking(
    runtime: &AgentRuntime,
    model: Option<&str>,
    effort: Option<ThinkingLevel>,
    model_level: Option<ThinkingLevel>,
    profile_thinking: Option<ThinkingLevel>,
) -> Option<ThinkingLevel> {
    if let Some(eff) = effort {
        let caps = runtime.llm.capabilities(model);
        return Some(if caps.thinking {
            eff
        } else {
            ThinkingLevel::Off
        });
    }
    model_level.or(profile_thinking)
}

fn build_job_prompts(
    instructions: &str,
    context: Option<&str>,
    task: &str,
    steps: Vec<String>,
    solution_space: &str,
    output_schema: Option<&Value>,
) -> (String, Vec<String>) {
    let shared = context
        .map(|c| format!("Context:\n{}\n\n", c.trim()))
        .unwrap_or_default();
    let schema_block = output_schema
        .and_then(|s| serde_json::to_string_pretty(s).ok())
        .map(|pretty| {
            format!(
                "\n\nStructured Output:\nReturn your final answer by calling the `yield` tool \
                 with `result` conforming to this JSON Schema:\n```json\n{pretty}\n```"
            )
        })
        .unwrap_or_default();
    let trailer = format!(
        "{}{solution_space}]",
        crate::thinking::SOLUTION_SPACE_PREFIX
    );

    if steps.len() > 1 {
        let total = steps.len();
        let mut iter = steps.into_iter();
        let first = iter.next().unwrap_or_default();
        let prompt = format!(
            "{instructions}\n\n{shared}Task (step 1/{total}):\n{first}{schema_block}{trailer}"
        );
        (prompt, iter.collect())
    } else {
        let body = steps.into_iter().next().unwrap_or_else(|| task.to_owned());
        let prompt = format!("{instructions}\n\n{shared}Task:\n{body}{schema_block}{trailer}");
        (prompt, Vec::new())
    }
}

fn parse_model(
    item: &Value,
    runtime: &AgentRuntime,
    cfg: &TaskConfig,
    profile: &SubagentProfile,
) -> Result<(Option<String>, bool, Option<ThinkingLevel>)> {
    let agent_override = cfg.model_override_for(&profile.name, &profile.aliases);
    if let Some(raw_val) = item.get("model") {
        return validate_per_call_model(raw_val, runtime, cfg, profile, agent_override);
    }
    if let Some(override_sel) = agent_override {
        let (base, level) = split_selector(override_sel);
        return Ok((Some(base), false, level));
    }
    if let Some(prof_sel) = &profile.model {
        let (base, level) = split_selector(prof_sel);
        return Ok((Some(base), true, level));
    }
    Ok((None, false, None))
}

fn validate_per_call_model(
    raw_val: &Value,
    runtime: &AgentRuntime,
    cfg: &TaskConfig,
    profile: &SubagentProfile,
    agent_override: Option<&str>,
) -> Result<(Option<String>, bool, Option<ThinkingLevel>)> {
    let raw = raw_val
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HrnError::Tool("task: `model` must be a non-empty string".into()))?;
    if cfg.per_call_model == "off" {
        return Err(HrnError::Tool(
            "task: per-call `model` override is disabled (`[task] per_call_model = \"off\"`)"
                .into(),
        ));
    }
    if agent_override.is_some() {
        return Err(HrnError::Tool(format!(
            "task: per-call `model` conflicts with `[task.agent_models]` override for `{}`",
            profile.name
        )));
    }
    if profile
        .model
        .as_deref()
        .is_some_and(|m| split_level_suffix(m).1 != LevelSuffix::None)
    {
        return Err(HrnError::Tool(format!(
            "task: per-call `model` conflicts with level-tagged profile `{}`",
            profile.name
        )));
    }
    let (base, level) = split_selector(raw);
    let valid_shape = base.split_once('/').is_some_and(|(prov, id)| {
        !prov.is_empty()
            && !id.is_empty()
            && !prov.starts_with('@')
            && !base.contains(',')
            && !base.chars().any(char::is_whitespace)
    });
    if !valid_shape {
        return Err(HrnError::Tool(format!(
            "task: per-call `model` `{raw}` must use exact `provider/id[:level]` format"
        )));
    }
    let granted = runtime
        .llm
        .models()
        .iter()
        .any(|m| format!("{}/{}", m.provider, m.id).eq_ignore_ascii_case(&base));
    if !granted {
        return Err(HrnError::Tool(format!(
            "task: per-call `model` `{raw}` is not an available model"
        )));
    }
    if !cfg.per_call_model_allow.is_empty()
        && !matches_model_allow(&cfg.per_call_model_allow, &base, raw)
    {
        return Err(HrnError::Tool(format!(
            "task: per-call `model` `{raw}` is not allowed by `[task] per_call_model_allow`"
        )));
    }
    Ok((Some(base), false, level))
}

fn split_selector(raw: &str) -> (String, Option<ThinkingLevel>) {
    let (base, suffix) = split_level_suffix(raw.trim());
    let level = match suffix {
        LevelSuffix::Level(l) => Some(l),
        LevelSuffix::None | LevelSuffix::Inherit => None,
    };
    (base.to_owned(), level)
}

fn matches_model_allow(allow: &[String], base: &str, raw: &str) -> bool {
    allow.iter().any(|rule| {
        let trimmed = rule.trim();
        if let Some(prefix) = trimmed.strip_suffix('*') {
            let low = prefix.to_ascii_lowercase();
            base.to_ascii_lowercase().starts_with(&low)
                || raw.to_ascii_lowercase().starts_with(&low)
        } else {
            base.eq_ignore_ascii_case(trimmed) || raw.eq_ignore_ascii_case(trimmed)
        }
    })
}

// ===== merged from subagent_schema.rs =====
// Dynamic JSON Schema builder for `task` tool parameters, `SchemaMode`, and `steps[]`
// prompt bucketing (`<= 4` prompts; `> 4` steps merged evenly into 4 buckets).

use serde_json::{Map, json};

/// Maximum prompt buckets for multi-step `steps[]` chains (`> 4` steps are merged into 4 buckets).
pub(crate) const MAX_STEP_BUCKETS: usize = 4;

/// How structured `outputSchema` mismatches are handled after yield reminders are exhausted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SchemaMode {
    /// Accept non-conforming output with a warning note (default).
    #[default]
    Permissive,
    /// Fail the agent with a validation error when output does not conform.
    Strict,
}

/// Build the dynamic JSON Schema for `task` tool parameters from [`TaskConfig`].
/// Disabled fields (`effort`, `steps`, `outputSchema`/`schemaMode`, `isolated`, `model`) are
/// omitted from the schema so the model only sees active capabilities.
#[must_use]
pub(crate) fn build_spec_parameters(cfg: &TaskConfig) -> Value {
    let mut item_props = Map::new();
    insert_core_schema(&mut item_props, cfg);
    insert_scope_schema(&mut item_props);

    let item_required = if cfg.steps {
        json!(["solutionSpace"])
    } else {
        json!(["task", "solutionSpace"])
    };

    if cfg.batch {
        json!({
            "type": "object",
            "properties": {
                "context": {
                    "type": "string",
                    "description": "Required shared background given to every agent of this call."
                },
                "tasks": {
                    "type": "array",
                    "minItems": 1,
                    "description": "One child agent per item; they run concurrently.",
                    "items": {
                        "type": "object",
                        "properties": item_props,
                        "required": item_required
                    }
                }
            },
            "required": ["context", "tasks"]
        })
    } else {
        item_props.insert(
            "context".to_owned(),
            json!({
                "type": "string",
                "description": "Optional background context for the agent."
            }),
        );
        json!({
            "type": "object",
            "properties": item_props,
            "required": item_required
        })
    }
}

fn insert_core_schema(item_props: &mut Map<String, Value>, cfg: &TaskConfig) {
    item_props.insert(
        "name".to_owned(),
        json!({"type": "string", "description": "Short unique name (<=32 chars)."}),
    );
    item_props.insert(
        "agent".to_owned(),
        json!({"type": "string", "description": "Profile (`scout`, `task`, `sonic`, `plan`, `reviewer`, `security-reviewer`, or custom). Default `scout`."}),
    );
    item_props.insert(
        "task".to_owned(),
        json!({"type": "string", "description": "Self-contained instructions for this agent."}),
    );
    item_props.insert(
        "solutionSpace".to_owned(),
        json!({"type": "string", "description": "Brief summary of the solution space and complexity."}),
    );
    if cfg.steps {
        item_props.insert(
            "steps".to_owned(),
            json!({"type": "array", "items": {"type": "string"}, "description": "Sequential step prompts (<=4; >4 bucketed into 4)."}),
        );
    }
    if cfg.enable_effort {
        item_props.insert(
            "effort".to_owned(),
            json!({"type": "string", "enum": ["lo", "med", "hi"], "description": "Reasoning effort override."}),
        );
    }
    if cfg.structured {
        item_props.insert(
            "outputSchema".to_owned(),
            json!({"type": "object", "description": "JSON Schema enforced on the child's hidden yield result."}),
        );
        item_props.insert(
            "schemaMode".to_owned(),
            json!({"type": "string", "enum": ["permissive", "strict"], "description": "Schema enforcement mode (default permissive)."}),
        );
    }
    if cfg.isolation.enabled {
        item_props.insert(
            "isolated".to_owned(),
            json!({"type": "boolean", "description": "Run child in a dedicated git worktree."}),
        );
        item_props.insert(
            "apply".to_owned(),
            json!({"type": "boolean", "description": "Apply captured patch to parent working tree when checks pass."}),
        );
        item_props.insert(
            "checks".to_owned(),
            json!({"type": "array", "items": {"type": "string"}, "description": "Pinned verification commands run in the worktree before apply/commit."}),
        );
    }
    if cfg.per_call_model != "off" {
        item_props.insert(
            "model".to_owned(),
            json!({"type": "string", "description": "Exact `provider/id[:level]` model override."}),
        );
    }
}

fn insert_scope_schema(props: &mut Map<String, Value>) {
    props.insert(
        "allowed_paths".to_owned(),
        json!({"type": "array", "items": {"type": "string"}, "description": "Allowed relative path globs/prefixes for file edits."}),
    );
    props.insert(
        "denied_paths".to_owned(),
        json!({"type": "array", "items": {"type": "string"}, "description": "Blocked relative path globs/prefixes (overrides allowed_paths)."}),
    );
    props.insert(
        "read_only".to_owned(),
        json!({"type": "boolean", "description": "Force read-only mode."}),
    );
    props.insert(
        "allow_tools".to_owned(),
        json!({"type": "array", "items": {"type": "string"}, "description": "Explicit tool allowlist."}),
    );
    props.insert(
        "deny_tools".to_owned(),
        json!({"type": "array", "items": {"type": "string"}, "description": "Explicit tool denylist."}),
    );
    props.insert(
        "allow_bash_with_paths".to_owned(),
        json!({"type": "boolean", "description": "Keep `bash` enabled when `allowed_paths` is set."}),
    );
    props.insert(
        "max_steps".to_owned(),
        json!({"type": "integer", "description": "Optional step limit for this run; overrides `[task] max_steps` / `[task.agent_max_steps]` (0 = unlimited)."}),
    );
}

/// Bucket `steps` into at most [`MAX_STEP_BUCKETS`] (4) prompts.
/// When `steps.len() <= 4`, each step stays its own prompt; when `> 4`, steps are evenly
/// front-loaded into 4 buckets (e.g. `5 -> 2-1-1-1`, `6 -> 2-2-1-1`).
#[must_use]
pub(crate) fn bucket_steps(steps: &[String]) -> Vec<String> {
    let n = steps.len();
    if n <= MAX_STEP_BUCKETS {
        return steps.to_vec();
    }
    let base = n / MAX_STEP_BUCKETS;
    let rem = n % MAX_STEP_BUCKETS;
    let mut out = Vec::with_capacity(MAX_STEP_BUCKETS);
    let mut cursor = 0usize;
    for bucket_idx in 0..MAX_STEP_BUCKETS {
        let count = base + usize::from(bucket_idx < rem);
        let slice = steps.get(cursor..cursor + count).unwrap_or_default();
        cursor += count;
        if slice.len() == 1 {
            if let Some(only) = slice.first() {
                out.push(only.clone());
            }
        } else {
            let mut combined = String::new();
            for (i, s) in slice.iter().enumerate() {
                if i > 0 {
                    combined.push_str("\n\n");
                }
                let step_num = cursor - count + i + 1;
                combined.push_str("Step ");
                combined.push_str(&step_num.to_string());
                combined.push_str(":\n");
                combined.push_str(s);
            }
            out.push(combined);
        }
    }
    out
}
