//! Reproducible release-mode benchmarks for [`crate::pty_pane`] `read_loop` (`vt100` +
//! `TerminalQueryScanner` + raw broadcast) and live `ConPTY` burst throughput.
//!
//! Run with:
//! `cargo test -p hrn-edge-proc --release pty_pane_bench -- --ignored --nocapture`

use crate::pty_pane::{PaneOutput, PtyPane, PtyPaneConfig, read_loop};
use std::io::{Cursor, Write};
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

fn report_throughput(name: &str, bytes: usize, elapsed: Duration) {
    let secs = elapsed.as_secs_f64().max(1e-9);
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let mib = (bytes as f64) / (1024.0 * 1024.0);
    let mib_s = mib / secs;
    let ms = elapsed.as_secs_f64() * 1000.0;
    eprintln!("[bench] {name:<44} {mib:5.2} MiB in {ms:7.2} ms  ({mib_s:7.1} MiB/s)");
}

fn make_ansi_payload(total_bytes: usize) -> Vec<u8> {
    let line = b"\x1b[38;5;244m17:28:01.123\x1b[0m \x1b[1;32mINFO\x1b[0m \x1b[36mharness::pty\x1b[0m chunk=00042 status=ok payload=abcdefghijklmnopqrstuvwxyz0123456789\r\n";
    let mut out = Vec::with_capacity(total_bytes + line.len());
    while out.len() < total_bytes {
        out.extend_from_slice(line);
    }
    out.truncate(total_bytes);
    out
}

fn bench_read_loop_case(name: &str, payload: &[u8], with_subscriber: bool) {
    let parser = Mutex::new(crate::vt::parser(40, 120, 1000));
    let writer: Mutex<Option<Box<dyn Write + Send>>> = Mutex::new(Some(Box::new(std::io::sink())));
    let output = PaneOutput::new(256);
    let mut rx = output.bytes.subscribe();
    if !with_subscriber {
        drop(rx);
        let reply_queries = AtomicBool::new(true);
        let reader = Box::new(Cursor::new(payload.to_vec()));
        let t0 = Instant::now();
        read_loop(reader, &parser, &writer, &output, &reply_queries);
        report_throughput(name, payload.len(), t0.elapsed());
        return;
    }

    let drain = std::thread::spawn(move || {
        let mut total = 0usize;
        loop {
            match rx.blocking_recv() {
                Ok(chunk) => total += chunk.len(),
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        total
    });

    let reply_queries = AtomicBool::new(true);
    let reader = Box::new(Cursor::new(payload.to_vec()));
    let t0 = Instant::now();
    read_loop(reader, &parser, &writer, &output, &reply_queries);
    let elapsed = t0.elapsed();
    drop(output);
    let _ = drain.join();
    report_throughput(name, payload.len(), elapsed);
}

#[test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
fn bench_pty_pane_read_loop_suite() {
    let payload = make_ansi_payload(4 * 1024 * 1024);
    bench_read_loop_case("pty read_loop 4 MiB ANSI (0 subscribers)", &payload, false);
    bench_read_loop_case("pty read_loop 4 MiB ANSI (1 subscriber)", &payload, true);
}

#[tokio::test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
async fn bench_pty_pane_live_conpty_burst() -> Result<(), String> {
    #[cfg(windows)]
    let cfg = {
        let mut c = PtyPaneConfig::new("powershell.exe", std::env::temp_dir());
        c.args = vec![
            "-NoProfile".to_owned(),
            "-NonInteractive".to_owned(),
            "-Command".to_owned(),
            "$line = \"`e[32mINFO`e[0m \" + ('x' * 80); 1..4000 | ForEach-Object { $line }"
                .to_owned(),
        ];
        c
    };
    #[cfg(not(windows))]
    let cfg = {
        let mut c = PtyPaneConfig::new("sh", std::env::temp_dir());
        c.args = vec![
            "-c".to_owned(),
            "yes \"$(printf '\\033[32mINFO\\033[0m xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')\" | head -n 4000"
                .to_owned(),
        ];
        c
    };

    let t0 = Instant::now();
    let pane = PtyPane::spawn(cfg).map_err(|e| format!("spawn burst pane: {e}"))?;
    let mut rx = pane.subscribe();
    let collector = tokio::spawn(async move {
        let mut bytes = 0usize;
        let mut lagged = 0u64;
        loop {
            match rx.recv().await {
                Ok(chunk) => bytes += chunk.len(),
                Err(broadcast::error::RecvError::Lagged(n)) => lagged += n,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        (bytes, lagged)
    });
    let _ = tokio::time::timeout(Duration::from_secs(30), pane.wait())
        .await
        .map_err(|_| "live ConPTY burst timed out".to_owned())?;
    let elapsed = t0.elapsed();
    drop(pane);
    let (bytes, lagged) = collector
        .await
        .map_err(|e| format!("join burst collector: {e}"))?;
    report_throughput(
        &format!("live ConPTY 4k ANSI lines (lagged={lagged})"),
        bytes,
        elapsed,
    );
    Ok(())
}
