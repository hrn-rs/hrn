//! `hrn remote pair`: pair a phone through the daemon and confirm it in this terminal (3.4, 11).

use crate::term::{err_line, out};
use hrn_edge_ipc::remote_e2ee::pairing::{PairingRequestDto, PairingStatusDto};
use hrn_edge_ipc::{
    CreatePairingRequest, DecidePairingRequest, EcLevel, IpcClient, MobileRole, PairingDto,
    QrMatrix,
};
use hrn_kernel::{HrnError, Result};
use std::io::IsTerminal as _;
use std::path::Path;
use std::time::Duration;

const POLL: Duration = Duration::from_secs(25);

/// Mint a pairing on the running daemon, show its QR, and ask Allow/Deny when a phone scans it.
pub(crate) async fn run(run_file_path: &Path, role: MobileRole, ttl: Duration) -> Result<()> {
    if !std::io::stdin().is_terminal() {
        return Err(HrnError::InvalidState(
            "hrn remote pair needs a terminal: every new phone must be confirmed, so it cannot \
             run unattended (confirm in hrn-desk instead)"
                .to_owned(),
        ));
    }
    let client = IpcClient::from_run_file(run_file_path)?;
    let pairing = client
        .remote_create_pairing(&CreatePairingRequest {
            role: Some(role),
            ttl_secs: Some(ttl.as_secs()),
        })
        .await
        .map_err(|err| match err {
            HrnError::InvalidState(msg) => HrnError::InvalidState(format!(
                "{msg} (hrn-desk Settings, or `[remote] enabled = true`; `--bind` starts the \
                 older foreground server)"
            )),
            other => other,
        })?;
    print_pairing(&pairing)?;

    let outcome = tokio::select! {
        r = confirm_loop(&client, &pairing.id) => r,
        _ = tokio::signal::ctrl_c() => {
            let _ = client.remote_cancel_pairing(&pairing.id).await;
            out("\nPairing cancelled.\n");
            return Ok(());
        }
    };
    match outcome {
        Ok(()) => Ok(()),
        Err(err) => {
            let _ = client.remote_cancel_pairing(&pairing.id).await;
            Err(err)
        }
    }
}

async fn confirm_loop(client: &IpcClient, id: &str) -> Result<()> {
    let mut seen: Option<String> = None;
    loop {
        let st = client
            .remote_pairing_status(id, POLL, seen.as_deref())
            .await?;
        if seen.as_deref() == Some(st.state.as_str()) {
            continue;
        }
        seen = Some(st.state.clone());
        match st.state.as_str() {
            "waiting" => {}
            "interrupted" => out("The phone disconnected; the QR is still valid.\n"),
            "confirm" => {
                let Some(req) = st.request.clone() else {
                    continue;
                };
                let allow = ask(&prompt(&req)).await?;
                let decided = client
                    .remote_decide_pairing(
                        id,
                        &DecidePairingRequest {
                            req_id: req.req_id,
                            allow,
                        },
                    )
                    .await?;
                seen = Some("confirm".to_owned());
                if decided.state != "confirm" {
                    return finish(&PairingStatusDto {
                        state: decided.state,
                        request: None,
                        device_id: None,
                    });
                }
            }
            _ => return finish(&st),
        }
    }
}

fn finish(st: &PairingStatusDto) -> Result<()> {
    match st.state.as_str() {
        "granted" => {
            out("Paired. Manage devices in hrn-desk or with the daemon admin API.\n");
            Ok(())
        }
        "denied" => {
            out("Denied. The QR is burned; run `hrn remote pair` again for a new one.\n");
            Ok(())
        }
        "contested" => Err(HrnError::InvalidState(
            "a second device used the same QR, so it was burned; pair again".to_owned(),
        )),
        "expired" => Err(HrnError::InvalidState(
            "the pairing QR expired; run `hrn remote pair` again".to_owned(),
        )),
        other => Err(HrnError::Internal(format!(
            "unexpected pairing state `{other}`"
        ))),
    }
}

fn print_pairing(p: &PairingDto) -> Result<()> {
    let qr = QrMatrix::encode_with(&p.url, EcLevel::M)?;
    let role = match p.role {
        MobileRole::Control => "control (interactive)",
        MobileRole::View => "view-only (read-only)",
    };
    out(&format!(
        "\nhrn phone pairing - {role} - via {}\n{}\n\nURL:  {}\n",
        p.route,
        qr.render_ansi_dark_on_light(),
        p.url
    ));
    for alt in &p.alt_urls {
        out(&format!("Alt:  {alt}\n"));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let mins = p.expires_ms.saturating_sub(now).div_ceil(60_000).max(1);
    out(&format!(
        "Scan with the phone camera. The QR expires in {mins} min. Ctrl+C cancels.\n"
    ));
    Ok(())
}

fn prompt(req: &PairingRequestDto) -> String {
    format!(
        "Allow \"{}\" (code {})? [y/N] ",
        req.label,
        spaced_code(&req.code)
    )
}

/// `482913` -> `482 913`, as both screens show it.
fn spaced_code(code: &str) -> String {
    match (code.get(..3), code.get(3..)) {
        (Some(a), Some(b)) if code.len() == 6 => format!("{a} {b}"),
        _ => code.to_owned(),
    }
}

fn is_yes(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

async fn ask(question: &str) -> Result<bool> {
    out(question);
    let line = tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).map(|_| line)
    })
    .await
    .map_err(|e| HrnError::Internal(format!("stdin reader: {e}")))?
    .map_err(|e| HrnError::Io(format!("read answer: {e}")))?;
    if line.is_empty() {
        err_line("no answer (stdin closed); denying");
    }
    Ok(is_yes(&line))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_shows_label_and_spaced_code() {
        let req = PairingRequestDto {
            req_id: "rq_1".to_owned(),
            label: "iPhone - Safari".to_owned(),
            platform: "ios-pwa".to_owned(),
            code: "482913".to_owned(),
        };
        assert_eq!(
            prompt(&req),
            "Allow \"iPhone - Safari\" (code 482 913)? [y/N] "
        );
        assert_eq!(spaced_code("007"), "007");
    }

    #[test]
    fn only_an_explicit_yes_allows() {
        for yes in ["y", "Y\n", " yes \r\n", "YES"] {
            assert!(is_yes(yes), "{yes:?}");
        }
        for no in ["", "\n", "n", "no", "yep", "1", "ok"] {
            assert!(!is_yes(no), "{no:?}");
        }
    }

    #[test]
    fn final_states_map_to_exit_status() {
        let st = |s: &str| PairingStatusDto {
            state: s.to_owned(),
            request: None,
            device_id: None,
        };
        assert!(finish(&st("granted")).is_ok());
        assert!(finish(&st("denied")).is_ok());
        assert!(finish(&st("contested")).is_err());
        assert!(finish(&st("expired")).is_err());
    }
}
