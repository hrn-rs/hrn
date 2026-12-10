//! Environment sanitization for spawned agent worker processes.
//!
//! Strips every inherited `HRN_*` variable from the parent daemon/supervisor environment except
//! [`PRESERVED_HRN_ENV_KEYS`] so daemon admin tokens, workspace tokens, parent hook credentials,
//! and nested mux state can never leak into a worker process, then injects explicit per-tab
//! `extra` variables.

use std::collections::BTreeMap;

/// `HRN_*` environment variables preserved across worker spawns.
pub const PRESERVED_HRN_ENV_KEYS: &[&str] = &["HRN_CONFIG", "HRN_PROFILE"];

/// Build a strictly sanitized environment map for an agent worker child process.
///
/// Removes every `HRN_*` variable from `parent_env` except [`PRESERVED_HRN_ENV_KEYS`], then
/// applies `extra`.
#[must_use]
pub fn build_sanitized_worker_env<I, K>(
    parent_env: I,
    extra: &[(K, String)],
) -> BTreeMap<String, String>
where
    I: IntoIterator<Item = (String, String)>,
    K: AsRef<str>,
{
    let mut env = BTreeMap::new();
    for (k, v) in parent_env {
        let upper = k.to_ascii_uppercase();
        if upper.starts_with("HRN_") && !PRESERVED_HRN_ENV_KEYS.iter().any(|keep| upper == *keep) {
            continue;
        }
        env.insert(k, v);
    }
    for (k, v) in extra {
        env.insert(k.as_ref().to_owned(), v.clone());
    }
    env
}

/// Apply [`build_sanitized_worker_env`] to a `tokio::process::Command` by clearing inherited
/// environment variables and repopulating only sanitized variables plus `extra`.
pub fn apply_sanitized_worker_env<K: AsRef<str>>(
    cmd: &mut tokio::process::Command,
    extra: &[(K, String)],
) {
    let sanitized = build_sanitized_worker_env(std::env::vars(), extra);
    cmd.env_clear();
    cmd.envs(sanitized);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_worker_env_strips_all_privileged_hrn_vars_and_keeps_config_profile() {
        let parent = vec![
            ("PATH".to_owned(), "C:\\Windows\\System32".to_owned()),
            ("HRN_HUB_ADMIN".to_owned(), "1".to_owned()),
            ("HRN_MUX_ADMIN_TOKEN".to_owned(), "supersecret".to_owned()),
            ("HRN_WS_TOKEN".to_owned(), "wssecret".to_owned()),
            (
                "HRN_HOOK_URL".to_owned(),
                "http://127.0.0.1:9999".to_owned(),
            ),
            ("HRN_HOOK_TOKEN".to_owned(), "hooksecret".to_owned()),
            ("HRN_TAB_ID".to_owned(), "tab_0".to_owned()),
            ("HRN_TAB_TOKEN".to_owned(), "tabsecret".to_owned()),
            ("HRN_MUX_URL".to_owned(), "http://127.0.0.1:1234".to_owned()),
            (
                "HRN_CONFIG".to_owned(),
                "C:\\custom\\config.toml".to_owned(),
            ),
            ("HRN_PROFILE".to_owned(), "work".to_owned()),
        ];
        let extra = [
            ("HRN_ROLE", "session".to_owned()),
            ("HRN_TAB_ID", "acp_s1".to_owned()),
            ("HRN_TAB_TOKEN", "local_sec".to_owned()),
            ("HRN_MUX_URL", "http://127.0.0.1:5555".to_owned()),
            ("HRN_MUX_NATIVE_HOOKS", "0".to_owned()),
        ];
        let out = build_sanitized_worker_env(parent, &extra);

        assert!(!out.contains_key("HRN_HUB_ADMIN"));
        assert!(!out.contains_key("HRN_MUX_ADMIN_TOKEN"));
        assert!(!out.contains_key("HRN_WS_TOKEN"));
        assert!(!out.contains_key("HRN_HOOK_URL"));
        assert!(!out.contains_key("HRN_HOOK_TOKEN"));
        assert_eq!(
            out.get("HRN_CONFIG").map(String::as_str),
            Some("C:\\custom\\config.toml")
        );
        assert_eq!(out.get("HRN_PROFILE").map(String::as_str), Some("work"));
        assert_eq!(out.get("HRN_ROLE").map(String::as_str), Some("session"));
        assert_eq!(out.get("HRN_TAB_ID").map(String::as_str), Some("acp_s1"));
        assert_eq!(
            out.get("HRN_TAB_TOKEN").map(String::as_str),
            Some("local_sec")
        );
        assert_eq!(
            out.get("HRN_MUX_NATIVE_HOOKS").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            out.get("PATH").map(String::as_str),
            Some("C:\\Windows\\System32")
        );
    }
}
