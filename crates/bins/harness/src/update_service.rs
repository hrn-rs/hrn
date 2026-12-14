//! Daemon side of `/v1/update*` plus the background check loop.

use super::UpdateChannel;
use super::check::{
    self, CACHE_FILE, Endpoints, InstallMethod, NO_UPDATE_CHECK_ENV, UpdateCache, env_opts_out,
};
use crate::config::UpdateConfig;
use hrn_edge_http::HttpClient;
use hrn_edge_ipc::{StageError, UpdateBackend, UpdateStatusDto};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, watch};

/// Wait after daemon start before the first background check.
const FIRST_CHECK_DELAY: Duration = Duration::from_mins(2);
/// Shortest pause between background attempts, failed ones included.
const MIN_RETRY: Duration = Duration::from_hours(1);
/// A manual check within this many seconds of the last one is answered from the cache.
const CHECK_MIN_INTERVAL_SECS: i64 = 60;
/// Shortest pause between two stage downloads.
const STAGE_MIN_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

pub(crate) struct UpdateService {
    repo: String,
    channel: UpdateChannel,
    interval_secs: u64,
    auto_check: bool,
    cache_path: PathBuf,
    exe: Option<PathBuf>,
    method: InstallMethod,
    current: String,
    client: HttpClient,
    endpoints: Endpoints,
    check_min_interval_secs: i64,
    stage_min_interval: Duration,
    /// Held across every network round trip; the value is the start of the last stage download.
    busy: Mutex<Option<Instant>>,
}

impl UpdateService {
    /// `exe` is the binary a stage writes `.new` beside; `env_opt_out` is `HRN_NO_UPDATE_CHECK`.
    pub(crate) fn new(
        cfg: &UpdateConfig,
        data_dir: &Path,
        exe: Option<PathBuf>,
        env_opt_out: Option<&str>,
    ) -> Result<Self> {
        super::validate_repo_slug(&cfg.repo)?;
        Ok(Self {
            repo: cfg.repo.clone(),
            channel: UpdateChannel::from_config(&cfg.channel)?,
            interval_secs: cfg.check_interval_secs(),
            auto_check: cfg.auto_check && !env_opts_out(env_opt_out),
            cache_path: data_dir.join(CACHE_FILE),
            method: InstallMethod::detect(exe.as_deref()),
            exe,
            current: env!("CARGO_PKG_VERSION").to_owned(),
            client: HttpClient::new()?,
            endpoints: Endpoints::github(),
            check_min_interval_secs: CHECK_MIN_INTERVAL_SECS,
            stage_min_interval: STAGE_MIN_INTERVAL,
            busy: Mutex::new(None),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_endpoints(mut self, endpoints: Endpoints, current: &str) -> Self {
        self.endpoints = endpoints;
        current.clone_into(&mut self.current);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_throttle(mut self, check_secs: i64, stage: Duration) -> Self {
        self.check_min_interval_secs = check_secs;
        self.stage_min_interval = stage;
        self
    }

    fn source(&self) -> String {
        format!("{}@{}", self.repo, self.channel.label())
    }

    /// Daemon wiring: reads `HRN_NO_UPDATE_CHECK` and the running executable.
    pub(crate) fn for_daemon(cfg: &UpdateConfig, data_dir: &Path) -> Result<Self> {
        let opt_out = std::env::var(NO_UPDATE_CHECK_ENV).ok();
        Self::new(
            cfg,
            data_dir,
            std::env::current_exe().ok(),
            opt_out.as_deref(),
        )
    }

    fn snapshot(&self) -> UpdateStatusDto {
        let cache = UpdateCache::load(&self.cache_path);
        check::status_dto(
            &cache,
            &self.current,
            self.method,
            self.auto_check,
            self.exe.as_deref(),
        )
    }

    pub(crate) async fn check_now(&self) -> Result<UpdateStatusDto> {
        let _guard = self.busy.lock().await;
        let mut cache = UpdateCache::load(&self.cache_path);
        let now = unix_now();
        let fresh = cache.source.as_deref() == Some(self.source().as_str())
            && cache.checked_at.is_some_and(|at| {
                (0..self.check_min_interval_secs).contains(&now.saturating_sub(at))
            });
        if fresh {
            return Ok(self.snapshot());
        }
        check::refresh_cache(
            &self.client,
            &self.endpoints,
            &self.repo,
            self.channel,
            &mut cache,
            now,
        )
        .await?;
        cache.save(&self.cache_path)?;
        Ok(self.snapshot())
    }

    pub(crate) async fn stage_now(&self) -> std::result::Result<UpdateStatusDto, StageError> {
        if let Some(command) = self.method.managed_command() {
            return Err(StageError::Managed {
                command: command.to_owned(),
            });
        }
        let exe = self
            .exe
            .as_deref()
            .ok_or_else(|| HrnError::Tool("cannot locate the running hrn executable".to_owned()))?;
        let mut last_stage = self.busy.lock().await;
        let current = self.snapshot();
        if let Some(staged) = &current.staged
            && current.latest.as_deref() == Some(staged.version.as_str())
        {
            return Ok(current);
        }
        if let Some(at) = *last_stage
            && at.elapsed() < self.stage_min_interval
        {
            return Err(HrnError::InvalidState(format!(
                "an update download started {}s ago; try again shortly",
                at.elapsed().as_secs()
            ))
            .into());
        }
        *last_stage = Some(Instant::now());
        let (version, _path) = check::stage_latest(
            &self.client,
            &self.endpoints,
            &self.repo,
            self.channel,
            &self.current,
            exe,
        )
        .await?;
        let mut cache = UpdateCache::load(&self.cache_path);
        cache.staged_version = Some(version.clone());
        if cache.latest_version.is_none() {
            cache.latest_version = Some(version);
        }
        cache.save(&self.cache_path)?;
        Ok(self.snapshot())
    }

    /// Seconds until the next background check is due (0 = now).
    fn secs_until_due(&self, now: i64) -> u64 {
        let Some(checked) = UpdateCache::load(&self.cache_path).checked_at else {
            return 0;
        };
        let next = checked.saturating_add(i64::try_from(self.interval_secs).unwrap_or(i64::MAX));
        u64::try_from(next.saturating_sub(now)).unwrap_or(0)
    }

    /// Background loop: first check after [`FIRST_CHECK_DELAY`], then once per interval, until
    /// `shutdown` flips. `None` when checks are off.
    pub(crate) fn spawn_background(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if !self.auto_check {
            return None;
        }
        Some(tokio::spawn(async move {
            let mut wait = FIRST_CHECK_DELAY;
            loop {
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    _ = shutdown.changed() => return,
                }
                if *shutdown.borrow() {
                    return;
                }
                if self.secs_until_due(unix_now()) == 0 {
                    let _ = self.check_now().await;
                }
                wait = Duration::from_secs(self.secs_until_due(unix_now()))
                    .clamp(MIN_RETRY, Duration::from_secs(self.interval_secs));
            }
        }))
    }
}

/// `/v1/update*` adapter over a shared [`UpdateService`].
pub(crate) struct UpdateApi(pub(crate) Arc<UpdateService>);

impl UpdateBackend for UpdateApi {
    fn status(&self) -> BoxFuture<Result<UpdateStatusDto>> {
        let dto = self.0.snapshot();
        Box::pin(async move { Ok(dto) })
    }

    fn check(&self) -> BoxFuture<Result<UpdateStatusDto>> {
        let svc = Arc::clone(&self.0);
        Box::pin(async move { svc.check_now().await })
    }

    fn stage(&self) -> BoxFuture<std::result::Result<UpdateStatusDto, StageError>> {
        let svc = Arc::clone(&self.0);
        Box::pin(async move { svc.stage_now().await })
    }
}
