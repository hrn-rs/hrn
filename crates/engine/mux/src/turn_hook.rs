//! Runs an external program each time a mux tab finishes a turn (`HRN_TURN_DONE_CMD`).
//!
//! The program gets two arguments: the tab label and the first line of its last message.

use hrn_edge_ipc::{MuxEvent, MuxEventEnvelope, TabDto};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::sync::broadcast;

const MAX_LINE_CHARS: usize = 200;
const HOOK_TIMEOUT: Duration = Duration::from_secs(30);

/// Env var naming the program to run on turn-done.
pub const TURN_DONE_CMD_ENV: &str = "HRN_TURN_DONE_CMD";

/// Spawn a background task invoking `program` once per completed tab turn.
pub fn spawn_turn_done_hook(
    mut rx: broadcast::Receiver<MuxEventEnvelope>,
    program: PathBuf,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen: HashMap<String, u64> = HashMap::new();
        loop {
            let env = match rx.recv().await {
                Ok(env) => env,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return,
            };
            match env.event {
                MuxEvent::TabUpdated { tab } => {
                    if let Some((label, line)) = turn_done_args(&mut seen, &tab) {
                        run_hook(&program, label, line);
                    }
                }
                MuxEvent::TabClosed { tab_id } => {
                    seen.remove(&tab_id);
                }
                _ => {}
            }
        }
    })
}

fn turn_done_args(seen: &mut HashMap<String, u64>, tab: &TabDto) -> Option<(String, String)> {
    let at = tab.turn_done_at_ms?;
    if seen.insert(tab.id.clone(), at) == Some(at) {
        return None;
    }
    let label = if tab.title.trim().is_empty() {
        format!("#{}", tab.index)
    } else {
        tab.title.trim().to_owned()
    };
    let line = tab
        .last_message
        .as_deref()
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or_default()
        .chars()
        .take(MAX_LINE_CHARS)
        .collect();
    Some((label, line))
}

fn run_hook(program: &PathBuf, label: String, line: String) {
    let child = tokio::process::Command::new(program)
        .arg(label)
        .arg(line)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn();
    if let Ok(mut child) = child {
        tokio::spawn(async move {
            let _ = tokio::time::timeout(HOOK_TIMEOUT, child.wait()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tab(at: Option<u64>, title: &str, msg: Option<&str>) -> TabDto {
        let mut tab: TabDto = serde_json::from_value(serde_json::json!({
            "id": "t1", "index": 3, "title": title, "driver": "claude", "transport": {"kind": "pty"},
            "cwd": "/tmp", "pane_id": "p1", "is_conductor": false, "status": "idle",
            "cols": 80, "rows": 24, "created_at_ms": 1, "updated_at_ms": 1
        }))
        .expect("tab dto");
        tab.turn_done_at_ms = at;
        tab.last_message = msg.map(str::to_owned);
        tab
    }

    #[test]
    fn fires_once_per_turn_done_stamp() {
        let mut seen = HashMap::new();
        assert_eq!(turn_done_args(&mut seen, &tab(None, "x", None)), None);
        let first = turn_done_args(
            &mut seen,
            &tab(Some(5), "aitu", Some("\n  done: tests pass\nmore")),
        );
        assert_eq!(
            first,
            Some(("aitu".to_owned(), "done: tests pass".to_owned()))
        );
        assert_eq!(
            turn_done_args(&mut seen, &tab(Some(5), "aitu", Some("x"))),
            None
        );
        let second = turn_done_args(&mut seen, &tab(Some(9), " ", None));
        assert_eq!(second, Some(("#3".to_owned(), String::new())));
    }
}
