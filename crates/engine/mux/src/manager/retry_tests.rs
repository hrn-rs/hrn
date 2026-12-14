use super::tests::{insert_mock_structured_tab, make_test_manager};
use super::*;

fn approve(id: &str, decision: ApprovalDecision) -> TabApproveRequest {
    TabApproveRequest {
        id: id.to_owned(),
        decision,
    }
}

fn cancel(turn_id: Option<&str>) -> TabCancelRequest {
    TabCancelRequest {
        turn_id: turn_id.map(str::to_owned),
    }
}

async fn wait_for_status(handle: &MuxBackendHandle, tab_id: &str, status: TabStatus) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let dto = handle.get_tab(tab_id.to_owned()).await.expect("get_tab");
        if dto.status == status {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn repeat_approve_and_ask_answer_already_and_conflict() {
    let (mgr, base) = make_test_manager("retry-approve", MuxConfigDto::default());
    let (mock, _tx) =
        insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &base.join("work"));
    let handle = MuxBackendHandle(Arc::clone(&mgr));

    let first = handle
        .approve_tab_once(
            "tab_1".to_owned(),
            approve("appr-1", ApprovalDecision::once()),
        )
        .await
        .expect("first approve");
    assert_eq!(first, TabMutationOutcome::Applied);
    let repeat = handle
        .approve_tab_once(
            "tab_1".to_owned(),
            approve("appr-1", ApprovalDecision::once()),
        )
        .await
        .expect("repeat approve");
    assert_eq!(repeat, TabMutationOutcome::Already);
    let other = handle
        .approve_tab_once(
            "tab_1".to_owned(),
            approve("appr-1", ApprovalDecision::Deny),
        )
        .await
        .expect("different decision");
    assert_eq!(other, TabMutationOutcome::AlreadyResolved);
    assert_eq!(
        lock_unpoisoned(&mock.approvals).len(),
        1,
        "a repeated approval must reach the backend once"
    );

    let ask = |answers: serde_json::Value| TabAskAnswerRequest {
        id: "ask-1".to_owned(),
        answers: Some(answers),
    };
    let answers = serde_json::json!({"choice": "a"});
    assert_eq!(
        handle
            .answer_tab_ask_once("tab_1".to_owned(), ask(answers.clone()))
            .await
            .expect("first ask"),
        TabMutationOutcome::Applied
    );
    assert_eq!(
        handle
            .answer_tab_ask_once("tab_1".to_owned(), ask(answers))
            .await
            .expect("repeat ask"),
        TabMutationOutcome::Already
    );
    assert_eq!(
        handle
            .answer_tab_ask_once("tab_1".to_owned(), ask(serde_json::json!({"choice": "b"})))
            .await
            .expect("different ask"),
        TabMutationOutcome::AlreadyResolved
    );

    drop(handle);
    drop(mgr);
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn cancel_with_stale_turn_id_is_a_noop() {
    let (mgr, base) = make_test_manager("retry-cancel", MuxConfigDto::default());
    let (mock, tx) =
        insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &base.join("work"));
    let handle = MuxBackendHandle(Arc::clone(&mgr));
    let cancels = || mock.cancels.load(Ordering::SeqCst);

    assert_eq!(
        handle
            .cancel_tab_turn("tab_1".to_owned(), cancel(Some("turn-1")))
            .await
            .expect("cancel while idle"),
        TabMutationOutcome::Noop
    );
    assert_eq!(cancels(), 0);

    handle
        .send_prompt(
            "tab_1".to_owned(),
            SendPromptRequest {
                prompt: "run tests".to_owned(),
                notify_tab_id: None,
                client_msg_id: None,
                mode: hrn_edge_ipc::PromptMode::Queue,
                attachments: Vec::new(),
            },
        )
        .await
        .expect("send_prompt");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !mgr.is_turn_running("tab_1", "turn-1").expect("tab") {
        assert!(Instant::now() < deadline, "timed out waiting for TurnStart");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
        handle
            .cancel_tab_turn("tab_1".to_owned(), cancel(Some("turn-0")))
            .await
            .expect("stale cancel"),
        TabMutationOutcome::Noop
    );
    assert_eq!(
        cancels(),
        0,
        "a stale turn_id must not cancel the running turn"
    );
    assert_eq!(
        handle
            .cancel_tab_turn("tab_1".to_owned(), cancel(Some("turn-1")))
            .await
            .expect("matching cancel"),
        TabMutationOutcome::Applied
    );
    assert_eq!(cancels(), 1);

    let _ = tx.send(AgentSessionUpdate::Event {
        turn_id: Some("turn-1".to_owned()),
        step_id: None,
        sub_id: None,
        event: TabEvent::TurnDone {
            turn_id: "turn-1".to_owned(),
            model: None,
            text: String::new(),
            usage: None,
            context_window: None,
            context_used: None,
        },
        replaying: false,
    });
    wait_for_status(&handle, "tab_1", TabStatus::Idle).await;
    assert_eq!(
        handle
            .cancel_tab_turn("tab_1".to_owned(), cancel(Some("turn-1")))
            .await
            .expect("retried cancel"),
        TabMutationOutcome::Noop
    );
    assert_eq!(
        handle
            .cancel_tab_turn("tab_1".to_owned(), cancel(None))
            .await
            .expect("unscoped cancel"),
        TabMutationOutcome::Applied
    );
    assert_eq!(
        cancels(),
        2,
        "a cancel without turn_id keeps the legacy behaviour"
    );
    assert!(matches!(
        handle
            .cancel_tab_turn("tab_x".to_owned(), cancel(Some("turn-1")))
            .await,
        Err(HrnError::NotFound(_))
    ));

    drop(handle);
    drop(mgr);
    let _ = std::fs::remove_dir_all(&base);
}
