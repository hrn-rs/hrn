//! `[commit]` and `[update]` configuration blocks lowered by `config.rs`.

use super::{Result, bad};
use serde::Deserialize;

/// `[commit]` block: attributed commit workflow settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CommitConfig {
    /// Enable `/commit` and `hrn commit` (default `true`).
    #[serde(default = "default_commit_enabled")]
    pub(crate) enabled: bool,
    /// Append a bullet under `## [Unreleased]` in `CHANGELOG.md` when committing (default `false`).
    #[serde(default)]
    pub(crate) changelog: bool,
}

const fn default_commit_enabled() -> bool {
    true
}

impl Default for CommitConfig {
    fn default() -> Self {
        Self {
            enabled: default_commit_enabled(),
            changelog: false,
        }
    }
}

/// `[update]` block: self-update repository and release channel (operator-only).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateConfig {
    /// GitHub `owner/repo` slug queried for releases (default `"hrn-rs/hrn"`).
    #[serde(default = "default_update_repo")]
    pub(crate) repo: String,
    /// Release channel: `"stable"` (default) or `"canary"`.
    #[serde(default = "default_update_channel")]
    pub(crate) channel: String,
    /// Check for new releases in the background daemon (default `true`).
    #[serde(default = "default_auto_check")]
    pub(crate) auto_check: bool,
    /// Hours between background checks (default 24, clamped to 12..=168).
    #[serde(default = "default_check_interval_hours")]
    pub(crate) check_interval_hours: u64,
}

const fn default_auto_check() -> bool {
    true
}

const fn default_check_interval_hours() -> u64 {
    24
}

fn default_update_repo() -> String {
    "hrn-rs/hrn".to_owned()
}

fn default_update_channel() -> String {
    "stable".to_owned()
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            repo: default_update_repo(),
            channel: default_update_channel(),
            auto_check: default_auto_check(),
            check_interval_hours: default_check_interval_hours(),
        }
    }
}

impl UpdateConfig {
    /// Background check interval in seconds, clamped to 12 hours ..= 7 days.
    pub(crate) fn check_interval_secs(&self) -> u64 {
        self.check_interval_hours.clamp(12, 168) * 3600
    }

    /// Validate `[update]` fields when lowering `config.toml`.
    pub(crate) fn validate(&self) -> Result {
        if !matches!(self.channel.as_str(), "stable" | "canary") {
            return Err(bad(format!(
                "[update] channel `{}` is not one of stable, canary",
                self.channel
            )));
        }
        Ok(())
    }
}
