//! Zero-token Antigravity quota reader (`agy --print /usage --output-format json`).

use crate::usage::{AccountUsage, UsageWindow};
use crate::usage_claude::iso_to_epoch;
use hrn_edge_proc::{RunSpec, run_streaming};
use hrn_kernel::{CancelFlag, HrnError, Result};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Default timeout for `agy --print /usage --output-format json`.
pub const DEFAULT_USAGE_TIMEOUT: Duration = Duration::from_secs(30);

/// Run `agy --print /usage --output-format json` (0 tokens) and convert into [`AccountUsage`].
pub async fn fetch_agy_usage(binary: &Path, timeout: Duration) -> AccountUsage {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let spec = RunSpec {
        program: binary.to_string_lossy().into_owned(),
        args: vec![
            "--print".to_owned(),
            "/usage".to_owned(),
            "--output-format".to_owned(),
            "json".to_owned(),
        ],
        cwd,
        env: BTreeMap::new(),
        timeout,
        max_output_bytes: 256 * 1024,
    };
    let out = match run_streaming(&spec, &CancelFlag::new(), |_| {}).await {
        Ok(out) => out,
        Err(err) => {
            return AccountUsage {
                identity: "Antigravity".to_owned(),
                problem: Some(format!("failed to invoke `agy /usage`: {err}")),
                windows: Vec::new(),
            };
        }
    };
    if out.timed_out {
        return AccountUsage {
            identity: "Antigravity".to_owned(),
            problem: Some("`agy /usage` timed out".to_owned()),
            windows: Vec::new(),
        };
    }
    if out.exit_code != Some(0) {
        let detail = if out.stderr.trim().is_empty() {
            out.stdout.trim()
        } else {
            out.stderr.trim()
        };
        return AccountUsage {
            identity: "Antigravity".to_owned(),
            problem: Some(format!(
                "`agy /usage` failed (exit {:?}): {detail}",
                out.exit_code
            )),
            windows: Vec::new(),
        };
    }
    match parse_agy_usage_json(&out.stdout, now_epoch_secs()) {
        Ok(acct) => acct,
        Err(err) => AccountUsage {
            identity: "Antigravity".to_owned(),
            problem: Some(err.to_string()),
            windows: Vec::new(),
        },
    }
}

/// Parse the JSON payload produced by `agy --print /usage --output-format json`.
///
/// Unused quota buckets report `"reset_time": "1970-01-01T00:00:00Z"` (Unix epoch `0`); those are
/// mapped to `resets_in_secs: None` rather than `Some(0)`.
pub fn parse_agy_usage_json(raw: &str, now_secs: u64) -> Result<AccountUsage> {
    let trimmed = raw.trim();
    let payload: Value = serde_json::from_str(trimmed).map_err(|e| HrnError::Provider {
        message: format!("invalid `agy /usage` JSON: {e}"),
        retryable: false,
        retry_after_secs: None,
    })?;

    if let Some(status) = payload.get("status").and_then(Value::as_str)
        && !status.eq_ignore_ascii_case("SUCCESS")
    {
        let resp = payload
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or(status);
        return Ok(AccountUsage {
            identity: "Antigravity".to_owned(),
            problem: Some(resp.to_owned()),
            windows: Vec::new(),
        });
    }

    let groups = payload
        .get("command")
        .and_then(|c| c.get("data"))
        .and_then(|d| d.get("groups"))
        .and_then(Value::as_array)
        .ok_or_else(|| HrnError::Provider {
            message: "`agy /usage` JSON missing `command.data.groups`".to_owned(),
            retryable: false,
            retry_after_secs: None,
        })?;

    let mut windows = Vec::new();
    for group in groups {
        let group_name = group
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("Antigravity")
            .trim();
        let Some(buckets) = group.get("buckets").and_then(Value::as_array) else {
            continue;
        };
        for bucket in buckets {
            let window_tag = bucket
                .get("window")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let bucket_name = bucket
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let label = match (window_tag, bucket_name) {
                (Some(w), _) => format!("{group_name} ({w})"),
                (None, Some(b)) => format!("{group_name} — {b}"),
                (None, None) => group_name.to_owned(),
            };
            let used_percent = bucket
                .get("remaining_fraction")
                .and_then(Value::as_f64)
                .filter(|f| f.is_finite())
                .map(|rem| (1.0 - rem).clamp(0.0, 1.0) * 100.0);
            let resets_in_secs = bucket
                .get("reset_time")
                .and_then(Value::as_str)
                .and_then(iso_to_epoch)
                .filter(|&epoch| epoch > 0 && epoch > now_secs)
                .map(|epoch| epoch - now_secs);

            windows.push(UsageWindow {
                label,
                used_percent,
                resets_in_secs,
            });
        }
    }

    Ok(AccountUsage {
        identity: "Antigravity CLI".to_owned(),
        problem: None,
        windows,
    })
}

fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    type TestResult = std::result::Result<(), Box<dyn Error>>;

    #[test]
    fn parse_live_agy_usage_json_including_epoch_zero() -> TestResult {
        let fixture = r#"{
          "response": "Usage data retrieved",
          "status": "SUCCESS",
          "command": {
            "name": "usage",
            "data": {
              "groups": [
                {
                  "name": "Gemini Models",
                  "buckets": [
                    {
                      "name": "Weekly",
                      "window": "weekly",
                      "remaining_fraction": 0.884,
                      "reset_time": "2026-12-01T12:00:00Z"
                    },
                    {
                      "name": "Session",
                      "window": "5h",
                      "remaining_fraction": 1.0,
                      "reset_time": "1970-01-01T00:00:00Z"
                    }
                  ]
                }
              ]
            }
          }
        }"#;

        let now = 1_796_122_800_u64;
        let acct = parse_agy_usage_json(fixture, now)?;
        assert!(acct.problem.is_none());
        assert_eq!(acct.windows.len(), 2);

        let first = acct.windows.first().ok_or("missing first window")?;
        assert_eq!(first.label, "Gemini Models (weekly)");
        let used = first.used_percent.ok_or("missing used_percent")?;
        assert!((used - 11.6).abs() < 0.01);
        assert_eq!(first.resets_in_secs, Some(3600));

        let second = acct.windows.get(1).ok_or("missing second window")?;
        assert_eq!(second.label, "Gemini Models (5h)");
        assert_eq!(second.used_percent, Some(0.0));
        assert_eq!(second.resets_in_secs, None);

        let err_status =
            parse_agy_usage_json(r#"{"status":"ERROR","response":"Not authenticated"}"#, now)?;
        assert_eq!(err_status.problem.as_deref(), Some("Not authenticated"));
        assert!(err_status.windows.is_empty(), "{:?}", err_status.windows);

        assert!(parse_agy_usage_json("{not json", now).is_err());
        Ok(())
    }
}
