//! Unified diff line statistics shared by the tool output cap and the mux event stream.

/// Marker of the trailer a capped diff carries with the counts of the full diff.
const FULL_STAT_PREFIX: &str = "\\ hrn: full diff +";

/// Trailer line appended to a middle-truncated diff so its counts survive the cut. It starts
/// with `\`, which diff readers already skip (`\ No newline at end of file`).
#[must_use]
pub fn diff_stat_trailer(added: u64, removed: u64) -> String {
    format!("{FULL_STAT_PREFIX}{added} -{removed}")
}

/// Count `(added, removed)` lines in a unified diff, ignoring `+++` / `---` file headers.
/// A [`diff_stat_trailer`] wins over counting, because the lines it describes were cut out.
#[must_use]
pub fn diff_line_counts(unified_diff: &str) -> (u64, u64) {
    if let Some(stat) = unified_diff.lines().rev().find_map(parse_stat_trailer) {
        return stat;
    }
    let mut added = 0u64;
    let mut removed = 0u64;
    let mut old_left = 0u64;
    let mut new_left = 0u64;
    for line in unified_diff.lines() {
        if old_left == 0 && new_left == 0 {
            if let Some((o, n)) = parse_hunk_header(line) {
                old_left = o;
                new_left = n;
            }
            continue;
        }
        if line.starts_with('+') {
            added += 1;
            new_left = new_left.saturating_sub(1);
        } else if line.starts_with('-') {
            removed += 1;
            old_left = old_left.saturating_sub(1);
        } else if !line.starts_with('\\') {
            old_left = old_left.saturating_sub(1);
            new_left = new_left.saturating_sub(1);
        }
    }
    (added, removed)
}

fn parse_stat_trailer(line: &str) -> Option<(u64, u64)> {
    let (added, removed) = line.strip_prefix(FULL_STAT_PREFIX)?.split_once(" -")?;
    Some((added.parse().ok()?, removed.trim_end().parse().ok()?))
}

fn parse_hunk_header(line: &str) -> Option<(u64, u64)> {
    let rest = line.strip_prefix("@@ -")?;
    let (ranges, _) = rest.split_once(" @@")?;
    let (old, new) = ranges.split_once(" +")?;
    let len = |r: &str| r.split_once(',').map_or(Some(1), |(_, n)| n.parse().ok());
    Some((len(old)?, len(new)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_skip_headers_across_files() {
        let diff = "--- a/x\n+++ b/x\n@@ -1,3 +1,3 @@\n ctx\n--- old dashes\n+++ new pluses\n ctx\n\
                    --- a/y\n+++ b/y\n@@ -0,0 +1,2 @@\n+one\n+two\n\\ No newline at end of file\n";
        assert_eq!(diff_line_counts(diff), (3, 1));
        assert_eq!(diff_line_counts("@@ -1 +1 @@\n-a\n+b\n"), (1, 1));
        assert_eq!(diff_line_counts(""), (0, 0));
    }

    #[test]
    fn trailer_overrides_counts_of_a_truncated_diff() {
        let cut = format!(
            "--- a/big\n+++ b/big\n@@ -0,0 +1,2000 @@\n+l1\n... [99 bytes omitted] ...\n+l2000\n{}\n",
            diff_stat_trailer(2000, 0)
        );
        assert_eq!(diff_line_counts(&cut), (2000, 0));
        assert_eq!(
            diff_line_counts("@@ -1 +1 @@\n-a\n+b\n\\ hrn: full diff +x -1\n"),
            (1, 1)
        );
    }
}
