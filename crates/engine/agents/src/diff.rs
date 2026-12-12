//! Unified diff synthesis for backends that report edits as old/new text instead of patches.

use serde_json::Value;
use similar::TextDiff;
use std::fmt::Write as _;

/// Unified diff (3 lines of context) between `old` and `new`; empty when they are equal.
pub(crate) fn synth_unified_diff(path: &str, old: &str, new: &str) -> String {
    let from = if old.is_empty() {
        "/dev/null".to_owned()
    } else {
        format!("a/{path}")
    };
    TextDiff::from_lines(old, new)
        .unified_diff()
        .context_radius(3)
        .header(&from, &format!("b/{path}"))
        .to_string()
}

/// Render Claude `tool_use_result.structuredPatch` hunks
/// (`[{oldStart, oldLines, newStart, newLines, lines: [" ctx", "-old", "+new"]}]`).
pub(crate) fn render_structured_patch(path: &str, hunks: &[Value]) -> Option<String> {
    if hunks.is_empty() {
        return None;
    }
    let mut out = format!("--- a/{path}\n+++ b/{path}\n");
    for hunk in hunks {
        let num = |key: &str| hunk.get(key).and_then(Value::as_u64);
        let _ = writeln!(
            out,
            "@@ -{},{} +{},{} @@",
            num("oldStart")?,
            num("oldLines")?,
            num("newStart")?,
            num("newLines")?
        );
        for line in hunk.get("lines")?.as_array()? {
            out.push_str(line.as_str()?);
            out.push('\n');
        }
    }
    Some(out)
}

/// File path named in the first `+++` (or `---` for deletions) header of a unified diff.
pub(crate) fn path_from_diff_header(diff: &str) -> Option<String> {
    let strip = |raw: &str| {
        let raw = raw.split('\t').next().unwrap_or(raw).trim();
        (!raw.is_empty() && raw != "/dev/null")
            .then(|| {
                raw.strip_prefix("b/")
                    .or_else(|| raw.strip_prefix("a/"))
                    .unwrap_or(raw)
            })
            .map(str::to_owned)
    };
    let mut minus = None;
    for line in diff.lines() {
        if let Some(rest) = line.strip_prefix("+++ ") {
            return strip(rest).or(minus);
        }
        if let Some(rest) = line.strip_prefix("--- ") {
            minus = strip(rest);
        } else if line.starts_with("@@") {
            break;
        }
    }
    minus
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn synth_diff_marks_new_files_and_skips_noop() {
        let created = synth_unified_diff("src/a.rs", "", "fn a() {}\n");
        assert!(created.starts_with("--- /dev/null\n+++ b/src/a.rs\n"));
        assert!(created.contains("+fn a() {}"));
        let diff = synth_unified_diff("x", "same\n", "same\n");
        assert!(diff.is_empty(), "{diff:?}");
    }

    #[test]
    fn structured_patch_renders_hunks() {
        let diff = render_structured_patch(
            "C:/w/a.txt",
            &[json!({
                "oldStart": 2, "oldLines": 2, "newStart": 2, "newLines": 2,
                "lines": [" keep", "-old", "+new"]
            })],
        )
        .expect("diff");
        assert_eq!(
            diff,
            "--- a/C:/w/a.txt\n+++ b/C:/w/a.txt\n@@ -2,2 +2,2 @@\n keep\n-old\n+new\n"
        );
        assert!(render_structured_patch("a", &[]).is_none());
    }

    #[test]
    fn header_path_prefers_new_side() {
        assert_eq!(
            path_from_diff_header("--- a/src/x.rs\n+++ b/src/x.rs\n@@ -1 +1 @@\n-a\n+b\n")
                .as_deref(),
            Some("src/x.rs")
        );
        assert_eq!(
            path_from_diff_header("--- a/gone.rs\n+++ /dev/null\n@@ -1 +0,0 @@\n-a\n").as_deref(),
            Some("gone.rs")
        );
        assert!(path_from_diff_header("@@ -1 +1 @@\n-a\n+b\n").is_none());
    }
}
