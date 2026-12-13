use super::*;

#[test]
fn pairing_is_single_use_and_respects_roles() {
    let store = PairingStore::new();
    let code_ctrl = store
        .create_pairing(MobileRole::Control, Duration::from_mins(1))
        .expect("ctrl code");
    let code_view = store
        .create_pairing(MobileRole::View, Duration::from_mins(1))
        .expect("view code");
    assert_eq!(code_ctrl.len(), 43);
    assert_ne!(code_ctrl, code_view);

    let (tok_ctrl, role_ctrl) = store.redeem_pairing(&code_ctrl).expect("redeem ctrl");
    assert_eq!(role_ctrl, MobileRole::Control);
    assert!(role_ctrl.can_control());
    assert_eq!(tok_ctrl.len(), 43);
    // Single-use: second redemption must fail.
    assert!(store.redeem_pairing(&code_ctrl).is_none());

    let (tok_view, role_view) = store.redeem_pairing(&code_view).expect("redeem view");
    assert_eq!(role_view, MobileRole::View);
    assert!(!role_view.can_control());

    assert_eq!(store.verify_session(&tok_ctrl), Some(MobileRole::Control));
    assert_eq!(store.verify_session(&tok_view), Some(MobileRole::View));
    assert_eq!(store.verify_session("wrong-token"), None);
    assert_eq!(store.connected_count(), 2);

    store.revoke_all();
    assert_eq!(store.connected_count(), 0);
    assert_eq!(store.verify_session(&tok_ctrl), None);
}

#[test]
fn expired_pairing_and_eviction_bounds_enforced() {
    let store = PairingStore::new();
    let expired = store
        .create_pairing(MobileRole::Control, Duration::ZERO)
        .expect("zero ttl");
    assert!(store.redeem_pairing(&expired).is_none());

    // Creating more than MAX_ACTIVE_PAIRINGS evicts oldest codes cleanly.
    let mut codes = Vec::new();
    for _ in 0..(MAX_ACTIVE_PAIRINGS + 5) {
        codes.push(
            store
                .create_pairing(MobileRole::View, Duration::from_mins(1))
                .expect("code"),
        );
    }
    assert!(store.redeem_pairing(&codes[0]).is_none());
    assert!(store.redeem_pairing(codes.last().expect("last")).is_some());
}

#[test]
fn tailscale_ip_classification_and_lan_discovery_are_safe() {
    assert!(is_tailscale_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))));
    assert!(is_tailscale_ip(IpAddr::V4(Ipv4Addr::new(
        100, 127, 255, 254
    ))));
    assert!(!is_tailscale_ip(IpAddr::V4(Ipv4Addr::new(100, 63, 0, 1))));
    assert!(!is_tailscale_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))));
    assert!(!is_usable_lan_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    assert!(!is_usable_lan_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 2))));

    let addrs = discover_lan_addrs();
    for ip in addrs {
        assert!(!ip.is_loopback());
        assert!(!ip.is_unspecified());
    }
}

const DAY_MS: u64 = 86_400_000;
const T0: u64 = 1_800_000_000_000;

fn device_store() -> PairingStore {
    PairingStore::with_policy(SessionPolicy::DEVICE)
}

fn pair_device(store: &PairingStore, name: &str, now_ms: u64) -> RedeemedDevice {
    let code = store
        .create_pairing(MobileRole::Control, Duration::from_mins(5))
        .expect("code");
    store
        .redeem_device_at(&code, name, None, now_ms)
        .expect("redeem")
}

#[test]
fn redeem_creates_named_device_and_lists_it_without_token() {
    let store = device_store();
    let dev = pair_device(&store, "Test Phone", T0);
    assert!(dev.device_id.starts_with("dev_"), "{}", dev.device_id);
    assert_eq!(dev.role, MobileRole::Control);

    let list = store.list_devices_at(T0);
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, dev.device_id);
    assert_eq!(list[0].name, "Test Phone");
    assert_eq!(list[0].created_ms, T0);
    assert_eq!(list[0].expires_ms, T0 + 30 * DAY_MS);
    let json = serde_json::to_string(&list).expect("json");
    assert!(
        !json.contains(&dev.token),
        "device list must not leak the bearer"
    );

    let authed = store.authenticate_at(&dev.token, T0).expect("auth");
    assert_eq!(authed.device_id, dev.device_id);
    assert_eq!(authed.role, MobileRole::Control);
}

#[test]
fn empty_device_name_falls_back_and_long_names_are_clipped() {
    let store = device_store();
    assert_eq!(pair_device(&store, "  ", T0).name, "Phone");
    let long = "x".repeat(200);
    assert_eq!(pair_device(&store, &long, T0).name.chars().count(), 64);
}

#[test]
fn sliding_expiry_extends_on_use_up_to_hard_cap() {
    let store = device_store();
    let dev = pair_device(&store, "p", T0);

    let t1 = T0 + 20 * DAY_MS;
    assert!(store.authenticate_at(&dev.token, t1).is_some());
    assert_eq!(store.list_devices_at(t1)[0].expires_ms, t1 + 30 * DAY_MS);

    let t2 = T0 + 45 * DAY_MS;
    assert!(store.authenticate_at(&dev.token, t2).is_some());
    let t3 = T0 + 70 * DAY_MS;
    assert!(store.authenticate_at(&dev.token, t3).is_some());
    assert_eq!(
        store.list_devices_at(t3)[0].expires_ms,
        T0 + 90 * DAY_MS,
        "hard cap"
    );
    assert!(
        store
            .authenticate_at(&dev.token, T0 + 90 * DAY_MS)
            .is_none()
    );
    assert_eq!(store.list_devices_at(T0 + 90 * DAY_MS), Vec::new());
}

#[test]
fn idle_device_expires_after_idle_ttl() {
    let store = device_store();
    let dev = pair_device(&store, "p", T0);
    assert!(
        store
            .authenticate_at(&dev.token, T0 + 31 * DAY_MS)
            .is_none()
    );
}

#[test]
fn revoke_device_drops_only_that_device_and_signals_watchers() {
    let store = device_store();
    let a = pair_device(&store, "a", T0);
    let b = pair_device(&store, "b", T0);
    let mut watch_a = store.revocation_watch(&a.device_id);
    let watch_b = store.revocation_watch(&b.device_id);

    assert!(store.revoke_device(&a.device_id));
    assert!(
        !store.revoke_device(&a.device_id),
        "second revoke is a no-op"
    );
    assert!(store.authenticate_at(&a.token, T0).is_none());
    assert!(store.authenticate_at(&b.token, T0).is_some());
    assert!(*watch_a.borrow_and_update());
    assert!(!*watch_b.borrow());

    store.revoke_all();
    assert!(*watch_b.borrow());
    assert!(store.authenticate_at(&b.token, T0).is_none());
}

#[test]
fn watch_for_unknown_device_is_already_revoked() {
    let store = device_store();
    assert!(*store.revocation_watch("dev_missing").borrow());
}

#[test]
fn persisted_devices_survive_reload_and_never_store_the_token() {
    let dir = std::env::temp_dir().join(format!("hrn-devices-{}-{}", std::process::id(), T0));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.join("remote-devices.json");

    let store = PairingStore::persistent(&path, SessionPolicy::DEVICE).expect("open");
    let dev = pair_device(&store, "Saved Phone", T0);
    let raw = std::fs::read_to_string(&path).expect("file");
    assert!(!raw.contains(&dev.token), "token must be stored hashed");
    assert!(raw.contains("Saved Phone"));

    let reloaded = PairingStore::persistent(&path, SessionPolicy::DEVICE).expect("reopen");
    let authed = reloaded.authenticate_at(&dev.token, T0 + 1).expect("auth");
    assert_eq!(authed.device_id, dev.device_id);

    assert!(reloaded.revoke_device(&dev.device_id));
    let again = PairingStore::persistent(&path, SessionPolicy::DEVICE).expect("reopen");
    assert!(again.authenticate_at(&dev.token, T0 + 2).is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn corrupt_device_file_is_an_error_not_an_empty_store() {
    let dir = std::env::temp_dir().join(format!("hrn-devices-bad-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("remote-devices.json");
    std::fs::write(&path, b"{not json").expect("write");
    assert!(PairingStore::persistent(&path, SessionPolicy::DEVICE).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rename_device_updates_name() {
    let store = device_store();
    let dev = pair_device(&store, "old", T0);
    assert!(store.rename_device(&dev.device_id, "new"));
    assert_eq!(store.list_devices_at(T0)[0].name, "new");
    assert!(!store.rename_device("dev_missing", "x"));
}

#[test]
fn peer_limiter_blocks_one_ip_and_not_another() {
    let limiter = PairLimiter::default();
    let a = IpAddr::V4(Ipv4Addr::new(192, 168, 7, 10));
    let b = IpAddr::V4(Ipv4Addr::new(192, 168, 7, 11));
    let now = Instant::now();
    for _ in 0..PER_PEER_FAIL_LIMIT {
        assert!(!limiter.is_limited_at(Some(a), now));
        limiter.record_failure_at(Some(a), now);
    }
    assert!(limiter.is_limited_at(Some(a), now));
    assert!(!limiter.is_limited_at(Some(b), now));
    assert!(!limiter.is_limited_at(Some(a), now + PAIR_FAIL_WINDOW));
}

#[test]
fn global_limiter_still_applies_across_peers() {
    let limiter = PairLimiter::default();
    let now = Instant::now();
    for i in 0..GLOBAL_FAIL_LIMIT {
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, u8::try_from(i % 250).expect("u8")));
        limiter.record_failure_at(Some(ip), now);
    }
    assert!(limiter.is_limited_at(Some(IpAddr::V4(Ipv4Addr::new(10, 9, 9, 9))), now));
}
