//! Daemon-side FIFO prompt queue for structured tabs.
//!
//! A prompt sent to a structured (or external ACP) tab that is mid-turn waits in
//! `TabDto::queued_prompts` and goes out when the turn ends. PTY tabs keep type-ahead: the CLI
//! itself holds what is typed while it works.

use super::{MuxManager, TabBacking, TabEntry};
use hrn_edge_ipc::{
    MuxEvent, PromptDelivery, PromptMode, QueuedPromptDto, SendPromptRequest, SendPromptResponse,
    TabDto, TabStatus,
};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{HrnError, Result};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio::sync::broadcast::error::RecvError;

static NEXT_QUEUED_ID: AtomicU64 = AtomicU64::new(1);

pub(super) enum PromptSource {
    Request(SendPromptRequest),
    /// Send the oldest queued prompt if the tab is free.
    Drain,
}

pub(super) struct PromptParts {
    pub(super) prompt: String,
    pub(super) client_msg_id: Option<String>,
    pub(super) notify: Option<String>,
    pub(super) mode: PromptMode,
    pub(super) attachments: Vec<String>,
}

pub(super) enum QueueTake {
    Next(PromptParts),
    Empty,
    /// The tab died with prompts still queued; they were dropped.
    Dropped,
}

pub(super) enum Enqueue {
    SendNow(PromptParts),
    Queued {
        response: SendPromptResponse,
        interrupt: bool,
    },
}

const fn is_busy(status: TabStatus) -> bool {
    matches!(status, TabStatus::Working | TabStatus::WaitingInput)
}

const fn queues_prompts(backing: &TabBacking) -> bool {
    matches!(
        backing,
        TabBacking::Structured { .. } | TabBacking::ExternalAcp { .. }
    )
}

/// A structured turn that failed leaves the tab in `Error` but still able to take a prompt.
fn can_drain(tab: &TabEntry) -> bool {
    match tab.dto.status {
        TabStatus::Idle => true,
        TabStatus::Error => tab.backing.is_structured(),
        _ => false,
    }
}

pub(super) fn take_queued(tab: &mut TabEntry) -> QueueTake {
    if tab.dto.queued_prompts.is_empty() {
        return QueueTake::Empty;
    }
    if !tab.backing.is_alive() {
        tab.dto.queued_prompts.clear();
        tab.queued_notify.clear();
        return QueueTake::Dropped;
    }
    if !can_drain(tab) {
        return QueueTake::Empty;
    }
    let item = tab.dto.queued_prompts.remove(0);
    let notify = tab.queued_notify.remove(&item.id);
    QueueTake::Next(PromptParts {
        prompt: item.prompt,
        client_msg_id: item.client_msg_id,
        notify,
        mode: PromptMode::Queue,
        attachments: item.attachments,
    })
}

pub(super) fn enqueue_if_busy(tab: &mut TabEntry, parts: PromptParts) -> Enqueue {
    if !queues_prompts(&tab.backing) {
        return Enqueue::SendNow(parts);
    }
    let busy = is_busy(tab.dto.status);
    if !busy && tab.dto.queued_prompts.is_empty() {
        return Enqueue::SendNow(parts);
    }
    let steer = parts.mode == PromptMode::Steer;
    let item = QueuedPromptDto {
        id: format!("qp_{}", NEXT_QUEUED_ID.fetch_add(1, Ordering::Relaxed)),
        prompt: parts.prompt,
        client_msg_id: parts.client_msg_id,
        queued_at_ms: super::now_unix_ms(),
        steer,
        attachments: parts.attachments,
    };
    if let Some(observer) = parts.notify {
        tab.queued_notify.insert(item.id.clone(), observer);
    }
    let position = if steer {
        tab.dto.queued_prompts.insert(0, item.clone());
        1
    } else {
        tab.dto.queued_prompts.push(item.clone());
        tab.dto.queued_prompts.len()
    };
    tab.dto.updated_at_ms = item.queued_at_ms;
    Enqueue::Queued {
        response: queued_response(item, position),
        interrupt: steer && busy && tab.backing.is_structured(),
    }
}

const fn queued_response(item: QueuedPromptDto, position: usize) -> SendPromptResponse {
    SendPromptResponse {
        ok: true,
        delivery: PromptDelivery::Queued,
        queued: Some(item),
        position: Some(position),
    }
}

/// Answer a repeated `client_msg_id` with where that prompt is now.
pub(super) fn response_for_known_client_msg(tab: &TabEntry, cid: &str) -> SendPromptResponse {
    tab.dto
        .queued_prompts
        .iter()
        .enumerate()
        .find(|(_, q)| q.client_msg_id.as_deref() == Some(cid))
        .map_or_else(SendPromptResponse::sent, |(i, q)| {
            queued_response(q.clone(), i + 1)
        })
}

impl MuxManager {
    pub(super) async fn send_prompt_inner(
        &self,
        tab_id: String,
        req: SendPromptRequest,
    ) -> Result<SendPromptResponse> {
        Ok(self
            .dispatch_prompt(tab_id, PromptSource::Request(req))
            .await?
            .unwrap_or_else(SendPromptResponse::sent))
    }

    pub(super) fn cancel_queued_prompt_inner(
        &self,
        tab_id: &str,
        queued_id: &str,
    ) -> Result<TabDto> {
        let snap = {
            let mut guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get_mut(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            let pos = queued_position(tab, queued_id)?;
            tab.dto.queued_prompts.remove(pos);
            tab.queued_notify.remove(queued_id);
            tab.dto.updated_at_ms = super::now_unix_ms();
            tab.snapshot_dto()
        };
        self.emit(MuxEvent::TabUpdated { tab: snap.clone() });
        self.tab_notify.notify_waiters();
        Ok(snap)
    }

    pub(super) async fn steer_queued_prompt_inner(
        &self,
        tab_id: &str,
        queued_id: &str,
    ) -> Result<TabDto> {
        let (snap, interrupt) = {
            let mut guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get_mut(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            let pos = queued_position(tab, queued_id)?;
            let mut item = tab.dto.queued_prompts.remove(pos);
            item.steer = true;
            tab.dto.queued_prompts.insert(0, item);
            tab.dto.updated_at_ms = super::now_unix_ms();
            let interrupt = is_busy(tab.dto.status) && tab.backing.is_structured();
            (tab.snapshot_dto(), interrupt)
        };
        self.emit(MuxEvent::TabUpdated { tab: snap.clone() });
        self.tab_notify.notify_waiters();
        if interrupt {
            self.cancel_tab_inner(tab_id).await?;
        }
        Ok(snap)
    }

    /// Start the task that sends queued prompts once their tab is free (idempotent).
    pub(super) fn ensure_prompt_queue_drainer(self: &Arc<Self>) {
        if tokio::runtime::Handle::try_current().is_err()
            || self
                .prompt_drainer_started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        let rx = self.mux_events.subscribe();
        tokio::spawn(run_prompt_queue_drainer(Arc::downgrade(self), rx));
    }

    fn tabs_with_queued_prompts(&self) -> Vec<String> {
        lock_unpoisoned(&self.state)
            .tabs
            .iter()
            .filter(|(_, t)| !t.dto.queued_prompts.is_empty())
            .map(|(id, _)| id.clone())
            .collect()
    }
}

fn queued_position(tab: &TabEntry, queued_id: &str) -> Result<usize> {
    tab.dto
        .queued_prompts
        .iter()
        .position(|q| q.id == queued_id)
        .ok_or_else(|| {
            HrnError::NotFound(format!(
                "no queued prompt `{queued_id}` on tab `{}`",
                tab.dto.id
            ))
        })
}

async fn run_prompt_queue_drainer(
    weak: Weak<MuxManager>,
    mut rx: tokio::sync::broadcast::Receiver<hrn_edge_ipc::MuxEventEnvelope>,
) {
    loop {
        let tab_ids = match rx.recv().await {
            Ok(env) => match env.event {
                MuxEvent::TabUpdated { tab }
                    if !tab.queued_prompts.is_empty() && !is_busy(tab.status) =>
                {
                    vec![tab.id]
                }
                _ => continue,
            },
            Err(RecvError::Lagged(_)) => match weak.upgrade() {
                Some(mgr) => mgr.tabs_with_queued_prompts(),
                None => return,
            },
            Err(RecvError::Closed) => return,
        };
        let Some(mgr) = weak.upgrade() else {
            return;
        };
        for tab_id in tab_ids {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move {
                let _ = mgr.dispatch_prompt(tab_id, PromptSource::Drain).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{
        MockStructuredSession, insert_mock_structured_tab, make_test_manager,
    };
    use super::super::*;
    use hrn_edge_ipc::{
        ApproveRequest, CreateSessionRequest, DaemonBackend, DaemonEvent, DaemonHandle,
        DaemonServer, IpcClient, QueuedPromptDto, SessionSummaryDto, StartTurnRequest,
    };
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const TOKEN: &str = "admin-test-token";

    struct NoSessions;

    impl DaemonBackend for NoSessions {
        fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn create_session(
            &self,
            _req: CreateSessionRequest,
        ) -> BoxFuture<Result<SessionSummaryDto>> {
            Box::pin(async { Err(HrnError::Config("unused".to_owned())) })
        }
        fn start_turn(&self, _id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn steer(&self, _id: String, _text: String) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt(&self, _id: String) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn approve(&self, _id: String, _req: ApproveRequest) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn subscribe(&self, _id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
            let (_tx, rx) = broadcast::channel(1);
            Box::pin(async move { Ok(rx) })
        }
    }

    async fn serve(mgr: &Arc<MuxManager>) -> DaemonHandle {
        let handle = DaemonServer::bind_with_mux(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            TOKEN.to_owned(),
            "host-fp".to_owned(),
            Arc::new(NoSessions),
            Some(Arc::new(MuxBackendHandle(Arc::clone(mgr))) as Arc<dyn MuxBackend>),
        )
        .await
        .expect("bind");
        mgr.set_daemon_addr(handle.addr());
        mgr.ensure_notification_dispatcher();
        handle
    }

    async fn http(
        addr: SocketAddr,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, serde_json::Value) {
        let mut sock = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {TOKEN}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        sock.write_all(req.as_bytes()).await.expect("write");
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), sock.read_to_end(&mut buf))
            .await
            .expect("response in time")
            .expect("read");
        let text = String::from_utf8_lossy(&buf);
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .expect("status");
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        let body = if text
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
        {
            body.split("\r\n").nth(1).unwrap_or("").to_owned()
        } else {
            body.to_owned()
        };
        (status, serde_json::from_str(&body).unwrap_or_default())
    }

    fn prompts(mock: &MockStructuredSession) -> Vec<String> {
        lock_unpoisoned(&mock.prompts)
            .iter()
            .map(|(p, _)| p.clone())
            .collect()
    }

    async fn wait_until(what: &str, mut ok: impl FnMut() -> bool) {
        for _ in 0..200 {
            if ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    fn finish_turn(tx: &mpsc::UnboundedSender<AgentSessionUpdate>) {
        let _ = tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event: TabEvent::TurnDone {
                turn_id: "turn-1".to_owned(),
                model: None,
                text: "done".to_owned(),
                usage: None,
                context_window: None,
                context_used: None,
            },
            replaying: false,
        });
    }

    fn status(mgr: &MuxManager, tab_id: &str) -> TabStatus {
        lock_unpoisoned(&mgr.state).tabs[tab_id].dto.status
    }

    #[tokio::test]
    async fn prompts_to_a_working_tab_wait_their_turn_in_fifo_order() {
        let (mgr, base) = make_test_manager("queue-fifo", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let addr = handle.addr();

        let (code, _) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"first"}"#,
        )
        .await;
        assert_eq!(code, 202);
        wait_until("first turn to start", || {
            status(&mgr, "tab_1") == TabStatus::Working
        })
        .await;

        let (code, _) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"second","client_msg_id":"c-2"}"#,
        )
        .await;
        assert_eq!(code, 202);
        let client = IpcClient::new(addr, TOKEN.to_owned(), None).expect("client");
        client
            .send_tab_prompt("tab_1", "third".to_owned())
            .await
            .expect("hrn mux send path");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            prompts(&mock),
            ["first"],
            "a busy tab must not start a second turn"
        );
        assert_eq!(status(&mgr, "tab_1"), TabStatus::Working);

        finish_turn(&tx);
        wait_until("second prompt", || prompts(&mock).len() == 2).await;
        assert_eq!(prompts(&mock), ["first", "second"]);
        assert_eq!(
            lock_unpoisoned(&mock.prompts)[1].1.as_deref(),
            Some("c-2"),
            "the queued prompt keeps its client_msg_id"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(prompts(&mock).len(), 2, "third waits for the second turn");

        finish_turn(&tx);
        wait_until("third prompt", || prompts(&mock).len() == 3).await;
        assert_eq!(prompts(&mock), ["first", "second", "third"]);

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    fn queued(mgr: &MuxManager, tab_id: &str) -> Vec<QueuedPromptDto> {
        lock_unpoisoned(&mgr.state).tabs[tab_id]
            .dto
            .queued_prompts
            .clone()
    }

    async fn start_busy_tab(
        tag: &str,
    ) -> (
        Arc<MuxManager>,
        PathBuf,
        DaemonHandle,
        Arc<MockStructuredSession>,
        mpsc::UnboundedSender<AgentSessionUpdate>,
    ) {
        let (mgr, base) = make_test_manager(tag, MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let (code, body) = http(
            handle.addr(),
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"first"}"#,
        )
        .await;
        assert_eq!(code, 202);
        assert_eq!(body["delivery"], "sent", "{body}");
        wait_until("first turn to start", || {
            status(&mgr, "tab_1") == TabStatus::Working
        })
        .await;
        (mgr, base, handle, mock, tx)
    }

    #[tokio::test]
    async fn queued_prompts_show_on_the_tab_and_in_the_response() {
        let (mgr, base, handle, _mock, _tx) = start_busy_tab("queue-visible").await;
        let addr = handle.addr();
        let mut events = mgr.subscribe_events();

        let (code, body) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"second","client_msg_id":"c-2"}"#,
        )
        .await;
        assert_eq!(code, 202);
        assert_eq!(body["ok"], true);
        assert_eq!(body["delivery"], "queued", "{body}");
        assert_eq!(body["position"], 1);
        let id = body["queued"]["id"].as_str().expect("queue id").to_owned();
        assert_eq!(body["queued"]["client_msg_id"], "c-2");

        let (code, tab) = http(addr, "GET", "/v1/mux/tabs/tab_1", "").await;
        assert_eq!(code, 200);
        assert_eq!(tab["queued_prompts"][0]["id"], id.as_str());
        assert_eq!(tab["queued_prompts"][0]["prompt"], "second");

        let mut saw_event = false;
        while let Ok(env) = events.try_recv() {
            if let MuxEvent::TabUpdated { tab } = env.event
                && tab.queued_prompts.iter().any(|q| q.id == id)
            {
                saw_event = true;
            }
        }
        assert!(saw_event, "a TabUpdated event carries the queue");

        let (code, again) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"second","client_msg_id":"c-2"}"#,
        )
        .await;
        assert_eq!(code, 202);
        assert_eq!(
            again["queued"]["id"],
            id.as_str(),
            "a retry is not queued twice"
        );
        assert_eq!(queued(&mgr, "tab_1").len(), 1);

        let (code, health) = http(addr, "GET", "/v1/health", "").await;
        assert_eq!(code, 200);
        assert!(
            health["capabilities"]
                .as_array()
                .is_some_and(|caps| caps.iter().any(|c| c == "prompt_queue")),
            "{health}"
        );

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn a_cancelled_queued_prompt_is_never_sent() {
        let (mgr, base, handle, mock, tx) = start_busy_tab("queue-cancel").await;
        let addr = handle.addr();
        let client = IpcClient::new(addr, TOKEN.to_owned(), None).expect("client");
        let second = client
            .send_tab_prompt("tab_1", "second".to_owned())
            .await
            .expect("queue second");
        client
            .send_tab_prompt("tab_1", "third".to_owned())
            .await
            .expect("queue third");
        let id = second.queued.expect("queued").id;

        let (code, tab) = http(
            addr,
            "DELETE",
            &format!("/v1/mux/tabs/tab_1/queue/{id}"),
            "",
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(tab["queued_prompts"].as_array().map(Vec::len), Some(1));
        let (code, err) = http(
            addr,
            "DELETE",
            &format!("/v1/mux/tabs/tab_1/queue/{id}"),
            "",
        )
        .await;
        assert_eq!(code, 404, "{err}");

        finish_turn(&tx);
        wait_until("third prompt", || prompts(&mock).len() == 2).await;
        assert_eq!(prompts(&mock), ["first", "third"]);
        assert_eq!(queued(&mgr, "tab_1"), Vec::new());

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn steering_a_queued_prompt_interrupts_the_turn_and_sends_it_next() {
        let (mgr, base, handle, mock, tx) = start_busy_tab("queue-steer").await;
        let addr = handle.addr();
        let client = IpcClient::new(addr, TOKEN.to_owned(), None).expect("client");
        client
            .send_tab_prompt("tab_1", "second".to_owned())
            .await
            .expect("queue second");
        let third = client
            .send_tab_prompt("tab_1", "third".to_owned())
            .await
            .expect("queue third");
        let id = third.queued.expect("queued").id;

        let tab = client
            .steer_queued_prompt("tab_1", &id)
            .await
            .expect("steer");
        assert_eq!(tab.queued_prompts[0].id, id);
        assert!(tab.queued_prompts[0].steer);
        assert_eq!(mock.cancels.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            prompts(&mock),
            ["first"],
            "nothing is sent before the turn ends"
        );

        finish_turn(&tx);
        wait_until("steered prompt", || prompts(&mock).len() == 2).await;
        assert_eq!(prompts(&mock), ["first", "third"]);
        finish_turn(&tx);
        wait_until("second prompt", || prompts(&mock).len() == 3).await;
        assert_eq!(prompts(&mock), ["first", "third", "second"]);
        assert_eq!(queued(&mgr, "tab_1"), Vec::new());

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn a_steer_prompt_jumps_the_queue_and_an_idle_tab_takes_it_at_once() {
        let (mgr, base, handle, mock, tx) = start_busy_tab("queue-steer-mode").await;
        let addr = handle.addr();
        let (_, body) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"later"}"#,
        )
        .await;
        assert_eq!(body["delivery"], "queued");
        let (code, body) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"now","mode":"steer"}"#,
        )
        .await;
        assert_eq!(code, 202);
        assert_eq!(body["position"], 1, "{body}");
        assert_eq!(body["queued"]["steer"], true);
        assert_eq!(mock.cancels.load(std::sync::atomic::Ordering::SeqCst), 1);

        finish_turn(&tx);
        wait_until("steered prompt", || prompts(&mock).len() == 2).await;
        finish_turn(&tx);
        wait_until("queued prompt", || prompts(&mock).len() == 3).await;
        assert_eq!(prompts(&mock), ["first", "now", "later"]);
        finish_turn(&tx);
        wait_until("idle", || status(&mgr, "tab_1") == TabStatus::Idle).await;

        let (_, body) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            r#"{"prompt":"idle steer","mode":"steer"}"#,
        )
        .await;
        assert_eq!(body["delivery"], "sent", "{body}");
        assert_eq!(mock.cancels.load(std::sync::atomic::Ordering::SeqCst), 1);
        wait_until("idle steer", || prompts(&mock).len() == 4).await;

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn a_failed_turn_still_lets_the_queue_move() {
        let (mgr, base, handle, mock, tx) = start_busy_tab("queue-error").await;
        let client = IpcClient::new(handle.addr(), TOKEN.to_owned(), None).expect("client");
        client
            .send_tab_prompt("tab_1", "after error".to_owned())
            .await
            .expect("queue");
        let _ = tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event: TabEvent::TurnError {
                turn_id: "turn-1".to_owned(),
                code: "cancelled".to_owned(),
                message: "interrupted".to_owned(),
            },
            replaying: false,
        });
        wait_until("queued prompt after error", || prompts(&mock).len() == 2).await;
        assert_eq!(queued(&mgr, "tab_1"), Vec::new());

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    async fn http_bytes(
        addr: SocketAddr,
        path: &str,
        bearer: Option<&str>,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        let mut sock = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let auth = bearer.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}\
             Content-Type: application/octet-stream\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        );
        sock.write_all(head.as_bytes()).await.expect("write head");
        let _ = sock.write_all(body).await;
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(20), sock.read_to_end(&mut buf)).await;
        let text = String::from_utf8_lossy(&buf);
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .expect("status");
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        let json = body
            .find('{')
            .and_then(|i| body[i..].rfind('}').map(|j| &body[i..=i + j]))
            .and_then(|b| serde_json::from_str(b).ok())
            .unwrap_or_default();
        (status, json)
    }

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";

    #[tokio::test]
    async fn attachment_upload_checks_auth_type_size_and_tab() {
        let (mgr, base) = make_test_manager("att-upload", MuxConfigDto::default());
        let work_dir = base.join("work");
        let _mock = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let addr = handle.addr();
        let route = "/v1/mux/tabs/tab_1/attachments";

        let (code, body) = http_bytes(addr, route, Some(TOKEN), PNG).await;
        assert_eq!(code, 201, "{body}");
        let id = body["id"].as_str().expect("id").to_owned();
        assert!(hrn_edge_ipc::is_valid_attachment_id(&id));
        assert_eq!(body["mime"], "image/png");
        let path = PathBuf::from(body["path"].as_str().expect("path"));
        assert_eq!(std::fs::read(&path).expect("stored"), PNG);
        assert!(path.starts_with(base.join("data").join("mux-attachments").join("tab_1")));

        assert_eq!(http_bytes(addr, route, None, PNG).await.0, 401);
        assert_eq!(http_bytes(addr, route, Some("wrong"), PNG).await.0, 401);
        assert_eq!(
            http_bytes(addr, route, Some(TOKEN), b"<svg onload=x>")
                .await
                .0,
            415
        );
        let mut big = PNG.to_vec();
        big.resize(hrn_edge_ipc::MAX_ATTACHMENT_BYTES + 1, 0);
        assert_eq!(http_bytes(addr, route, Some(TOKEN), &big).await.0, 413);
        assert_eq!(
            http_bytes(addr, "/v1/mux/tabs/tab_9/attachments", Some(TOKEN), PNG)
                .await
                .0,
            404
        );
        assert_eq!(
            http_bytes(addr, "/v1/mux/tabs/..%2f/attachments", Some(TOKEN), PNG)
                .await
                .0,
            400
        );

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn prompt_attachments_reach_the_session_and_die_with_the_tab() {
        let (mgr, base) = make_test_manager("att-prompt", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let addr = handle.addr();
        let (_, a) = http_bytes(addr, "/v1/mux/tabs/tab_1/attachments", Some(TOKEN), PNG).await;
        let id = a["id"].as_str().expect("id");
        let path = a["path"].as_str().expect("path");

        let (code, _) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            &format!(r#"{{"prompt":"what is this","attachments":["{id}"]}}"#),
        )
        .await;
        assert_eq!(code, 202);
        wait_until("image prompt", || prompts(&mock).len() == 1).await;
        assert_eq!(prompts(&mock)[0], format!("what is this\n[image: {path}]"));
        finish_turn(&tx);
        wait_until("idle", || status(&mgr, "tab_1") == TabStatus::Idle).await;

        let (code, _) = http(
            addr,
            "POST",
            "/v1/mux/tabs/tab_1/prompt",
            &format!(r#"{{"prompt":"","attachments":["{id}"]}}"#),
        )
        .await;
        assert_eq!(code, 202, "an image alone is a prompt");
        wait_until("image-only prompt", || prompts(&mock).len() == 2).await;
        assert_eq!(prompts(&mock)[1], format!("[image: {path}]"));
        finish_turn(&tx);
        wait_until("idle", || status(&mgr, "tab_1") == TabStatus::Idle).await;

        let unknown = r#"{"prompt":"x","attachments":["att_00000000000000000000000000000000"]}"#;
        assert_eq!(
            http(addr, "POST", "/v1/mux/tabs/tab_1/prompt", unknown)
                .await
                .0,
            404
        );
        let bad = r#"{"prompt":"x","attachments":["../../etc/passwd"]}"#;
        assert_eq!(
            http(addr, "POST", "/v1/mux/tabs/tab_1/prompt", bad).await.0,
            400
        );
        let nine = serde_json::json!({ "prompt": "x", "attachments": vec![id; 9] }).to_string();
        assert_eq!(
            http(addr, "POST", "/v1/mux/tabs/tab_1/prompt", &nine)
                .await
                .0,
            400
        );
        let ws = format!(r#"{{"prompt":"x","attachments":["{id}"]}}"#);
        assert_eq!(
            http(addr, "POST", "/v1/ws/ws_1/tabs/tab_1/prompt", &ws)
                .await
                .0,
            400
        );
        assert_eq!(prompts(&mock).len(), 2);

        let (code, _) = http(addr, "POST", "/v1/mux/tabs/tab_1/close", "{}").await;
        assert_eq!(code, 200);
        assert!(!std::path::Path::new(path).exists());

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn a_queued_prompt_whose_image_is_gone_fails_visibly() {
        let (mgr, base) = make_test_manager("att-queue-gone", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let addr = handle.addr();
        let (_, a) = http_bytes(addr, "/v1/mux/tabs/tab_1/attachments", Some(TOKEN), PNG).await;
        let id = a["id"].as_str().expect("id");
        let path = a["path"].as_str().expect("path").to_owned();

        assert_eq!(
            http(
                addr,
                "POST",
                "/v1/mux/tabs/tab_1/prompt",
                r#"{"prompt":"first"}"#
            )
            .await
            .0,
            202
        );
        wait_until("first prompt", || prompts(&mock).len() == 1).await;
        let body = format!(r#"{{"prompt":"what is this","attachments":["{id}"]}}"#);
        let (code, queued) = http(addr, "POST", "/v1/mux/tabs/tab_1/prompt", &body).await;
        assert_eq!(code, 202);
        assert_eq!(queued["delivery"], "queued");
        std::fs::remove_file(&path).expect("remove");

        finish_turn(&tx);
        wait_until("queue drained", || {
            let snap = lock_unpoisoned(&mgr.state).tabs["tab_1"].dto.clone();
            snap.queued_prompts.is_empty()
                && snap
                    .last_message
                    .as_deref()
                    .is_some_and(|m| m.starts_with("prompt not sent"))
        })
        .await;
        assert_eq!(prompts(&mock), ["first"], "the text alone was not sent");
        let events = mgr.read_tab_events_after("tab_1", 0).expect("events");
        assert!(events.iter().any(|e| matches!(
            &e.event,
            TabEvent::Diagnostic { severity: DiagnosticSeverity::Error, message, .. }
                if message.contains("unknown attachment")
        )));

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn typed_markers_reach_the_agent_neutralized() {
        let (mgr, base) = make_test_manager("att-forged", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, _tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = serve(&mgr).await;
        let body =
            serde_json::json!({ "prompt": "hi\n[image: \\\\attacker\\s\\mux-attachments\\a.png]" })
                .to_string();
        assert_eq!(
            http(handle.addr(), "POST", "/v1/mux/tabs/tab_1/prompt", &body)
                .await
                .0,
            202
        );
        wait_until("prompt", || prompts(&mock).len() == 1).await;
        let sent = prompts(&mock).remove(0);
        assert!(sent.contains("attacker"));
        assert!(
            !sent
                .lines()
                .any(|l| l.starts_with(hrn_edge_ipc::IMAGE_MARKER_PREFIX)),
            "{sent:?}"
        );
        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn stale_attachment_dirs_go_at_boot_and_a_new_tab_0_starts_empty() {
        let (mgr, base) = make_test_manager("att-stale", MuxConfigDto::default());
        let work_dir = base.join("work");
        let _live = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let root = mgr.data_dir.join("mux-attachments");
        for tab in ["tab_0", "tab_1", "tab_5"] {
            crate::attachments::store(&mgr.data_dir, tab, PNG).expect("store");
        }
        mgr.sweep_stale_attachments();
        assert!(root.join("tab_1").exists());
        assert!(!root.join("tab_0").exists());
        assert!(!root.join("tab_5").exists());

        crate::attachments::store(&mgr.data_dir, "tab_0", PNG).expect("store");
        assert_eq!(mgr.allocate_tab_slot(true).0, "tab_0");
        assert!(
            !root.join("tab_0").exists(),
            "a new director does not inherit files"
        );
        let _ = std::fs::remove_dir_all(&base);
    }
}
