//! Host integration callbacks injected by the binary shell (`hrn`) into [`crate::MuxManager`].
//!
//! Keeps `hrn-mux` decoupled from `toml_edit`/`Config` file editing and git-worktree
//! implementations while still letting the daemon persist `[mux]` settings and isolate subagents.

use hrn_edge_ipc::MuxConfigDto;
use hrn_harness::{ArtifactStore, WorktreeIsolator};
use hrn_kernel::Result;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Host callbacks supplied to [`crate::MuxManager`] by the embedding binary.
pub trait MuxHost: Send + Sync + 'static {
    /// Persist the `[mux]` section into `config_path`.
    fn save_mux_config(&self, config_path: &Path, cfg: &MuxConfigDto) -> Result<()>;

    /// Optionally build a git worktree isolator for leaf subagent isolation.
    fn create_worktree_isolator(
        &self,
        _artifacts: Option<Arc<ArtifactStore>>,
    ) -> Option<Arc<dyn WorktreeIsolator>> {
        None
    }

    /// Resolve the current `hrn` executable path (used for `hrn hook-sink` and ACP workers).
    fn resolve_self_exe(&self) -> Result<PathBuf> {
        crate::drivers::resolve_hrn_binary()
    }

    /// Active configuration profile (`HRN_PROFILE`), if any.
    fn active_profile(&self) -> Option<String> {
        std::env::var("HRN_PROFILE")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    }
}

/// Default no-op [`MuxHost`] used by tests and standalone embeddings without a `config.toml`.
#[derive(Debug, Default)]
pub struct NoopMuxHost;

impl MuxHost for NoopMuxHost {
    fn save_mux_config(&self, _config_path: &Path, _cfg: &MuxConfigDto) -> Result<()> {
        Ok(())
    }
}
