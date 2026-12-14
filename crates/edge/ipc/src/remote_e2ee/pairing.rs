//! Host pairing state machine (3.4), one entry per QR `pair_secret`.
//!
//! ```text
//! CREATED --CH--> HANDSHAKING --CF--> AWAIT_HELLO --HELLO--> AWAIT_REVEAL --REVEAL--> AWAIT_DECISION
//! CREATED --TTL--> EXPIRED      any live phase --session drops--> CREATED (interrupted)
//! any live phase --second valid CH--> CONTESTED      AWAIT_DECISION --> GRANTED | DENIED
//! ```
//!
//! The tunnel session drives the transitions with the generation it got from [`PairingBook::begin`],
//! so a stale session cannot move a pairing another session now owns.

use super::devices::random_id;
use crate::auth::now_unix_ms;
use crate::mobile_web_auth::MobileRole;
use hrn_edge_e2ee::HostKey;
use hrn_edge_e2ee::suite::PAIR_SECRET_LEN;
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;
use zeroize::Zeroizing;

/// Pairings that may be live at once.
pub const MAX_LIVE_PAIRINGS: usize = 4;
/// Default and bounds of the QR lifetime.
pub const DEFAULT_TTL: Duration = Duration::from_mins(5);
/// Lower TTL bound.
pub const MIN_TTL: Duration = Duration::from_secs(30);
/// Upper TTL bound.
pub const MAX_TTL: Duration = Duration::from_hours(1);
/// `AWAIT_HELLO` and `AWAIT_REVEAL` timeouts.
pub const STEP_TIMEOUT: Duration = Duration::from_secs(10);
/// `AWAIT_DECISION` timeout.
pub const DECISION_TIMEOUT: Duration = Duration::from_mins(2);
/// Finished pairings stay queryable this long.
const KEEP_FINISHED: Duration = Duration::from_mins(10);

/// Phase of one pairing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// QR shown, no session.
    Created,
    /// A pairing CH matched; waiting for CF.
    Handshaking,
    /// Waiting for HELLO.
    AwaitHello,
    /// Waiting for `PAIR_REVEAL`.
    AwaitReveal,
    /// Code shown on both screens; waiting for Allow or Deny.
    AwaitDecision,
    /// Device persisted and GRANT sent.
    Granted,
    /// Denied, timed out, or the reveal did not match the commit.
    Denied,
    /// TTL ran out, or the pairing was cancelled.
    Expired,
    /// Two devices used the same QR.
    Contested,
}

impl Phase {
    /// Whether the QR is burned or gone.
    pub const fn is_final(self) -> bool {
        matches!(
            self,
            Self::Granted | Self::Denied | Self::Expired | Self::Contested
        )
    }

    const fn is_session(self) -> bool {
        matches!(
            self,
            Self::Handshaking | Self::AwaitHello | Self::AwaitReveal | Self::AwaitDecision
        )
    }
}

/// Why a phone got DENIED.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenyReason {
    /// The desk or CLI said Deny.
    Denied,
    /// Nobody decided within [`DECISION_TIMEOUT`].
    Timeout,
    /// A second device used the same QR.
    Contested,
}

impl DenyReason {
    /// Wire value in `DENIED {"reason"}`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::Timeout => "timeout",
            Self::Contested => "contested",
        }
    }
}

/// How a pairing session ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// GRANT sent for this device id.
    Granted(String),
    /// DENIED sent.
    Denied(DenyReason),
    /// `PAIR_REVEAL` did not match the HELLO commit.
    Failed,
}

/// The phone waiting for a decision, as the desk shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingRequestDto {
    /// Ties a decision to this exact request.
    pub req_id: String,
    /// `iPhone - Safari`.
    pub label: String,
    /// `ios-pwa`, `android`, ...
    pub platform: String,
    /// The six digits both screens show, as a string with leading zeros.
    pub code: String,
}

/// `GET /v1/remote/pairings/{id}` response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingStatusDto {
    /// `waiting|confirm|granted|denied|expired|contested|interrupted`.
    pub state: String,
    /// Present while `confirm`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<PairingRequestDto>,
    /// Present once `granted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
}

/// A freshly minted pairing. Holds the live QR secret.
pub struct NewPairing {
    /// Pairing id for the admin API.
    pub id: String,
    /// QR secret; goes into the link fragment only.
    pub secret: Zeroizing<[u8; PAIR_SECRET_LEN]>,
    /// Role the phone will get.
    pub role: MobileRole,
    /// Unix ms after which the QR stops working.
    pub expires_ms: u64,
}

/// What [`PairingBook::begin`] decided for a matched pairing CH.
pub enum Begin {
    /// This session owns the pairing now.
    Session(Ticket),
    /// Another session owned it: the pairing is burned, reject this CH with BUSY.
    Contested,
    /// Expired, finished or cancelled meanwhile: reject with `UNKNOWN_KEY`.
    Gone,
}

/// A session's claim on a pairing.
pub struct Ticket {
    /// Pairing id.
    pub id: String,
    /// Role to grant.
    pub role: MobileRole,
    generation: u64,
    /// Fires when another device contests the QR or the pairing is cancelled.
    pub kick: oneshot::Receiver<DenyReason>,
}

impl Ticket {
    /// Session generation, for the book's transition calls.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

struct Entry {
    key: Option<Arc<HostKey>>,
    role: MobileRole,
    expires_at: Instant,
    phase: Phase,
    interrupted: bool,
    request: Option<PairingRequestDto>,
    device_id: Option<String>,
    generation: u64,
    kick: Option<oneshot::Sender<DenyReason>>,
    decision: Option<oneshot::Sender<bool>>,
    changed: watch::Sender<u64>,
    reported: &'static str,
    finished_at: Option<Instant>,
}

impl Entry {
    fn bump(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }

    fn burn(&mut self, phase: Phase) {
        self.key = None;
        self.decision = None;
        self.phase = phase;
        self.finished_at = Some(Instant::now());
        self.bump();
    }

    fn expire_if_due(&mut self, now: Instant) {
        if self.phase == Phase::Created && now >= self.expires_at {
            self.burn(Phase::Expired);
        }
    }

    fn state(&self) -> &'static str {
        match self.phase {
            Phase::Created if self.interrupted => "interrupted",
            Phase::Created | Phase::Handshaking | Phase::AwaitHello | Phase::AwaitReveal => {
                "waiting"
            }
            Phase::AwaitDecision => "confirm",
            Phase::Granted => "granted",
            Phase::Denied => "denied",
            Phase::Expired => "expired",
            Phase::Contested => "contested",
        }
    }

    fn status(&self) -> PairingStatusDto {
        PairingStatusDto {
            state: self.state().to_owned(),
            request: (self.phase == Phase::AwaitDecision)
                .then(|| self.request.clone())
                .flatten(),
            device_id: self.device_id.clone(),
        }
    }
}

/// Every pairing the daemon knows, live or recently finished.
#[derive(Default)]
pub struct PairingBook {
    inner: Mutex<HashMap<String, Entry>>,
}

impl PairingBook {
    /// An empty book.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mint a QR secret for `role`, valid for `ttl` (clamped to 30 s..1 h).
    pub fn create(&self, role: MobileRole, ttl: Duration) -> Result<NewPairing> {
        let ttl = ttl.clamp(MIN_TTL, MAX_TTL);
        let mut secret = Zeroizing::new([0u8; PAIR_SECRET_LEN]);
        getrandom::getrandom(secret.as_mut_slice())
            .map_err(|e| HrnError::Internal(format!("pair secret rng: {e}")))?;
        let id = random_id("pr_")?;
        let mut map = self.lock();
        gc(&mut map);
        if map.values().filter(|e| !e.phase.is_final()).count() >= MAX_LIVE_PAIRINGS {
            return Err(HrnError::Conflict(format!(
                "at most {MAX_LIVE_PAIRINGS} pairing codes can be live; cancel one first"
            )));
        }
        let key = Arc::new(HostKey::pairing(&secret));
        map.insert(
            id.clone(),
            Entry {
                key: Some(key),
                role,
                expires_at: Instant::now() + ttl,
                phase: Phase::Created,
                interrupted: false,
                request: None,
                device_id: None,
                generation: 0,
                kick: None,
                decision: None,
                changed: watch::channel(0).0,
                reported: "waiting",
                finished_at: None,
            },
        );
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        Ok(NewPairing {
            id,
            secret,
            role,
            expires_ms: now_unix_ms().saturating_add(ttl_ms),
        })
    }

    /// Handshake candidates for `mode = pairing`: every pairing whose QR still works. Pairings
    /// owned by a session are included so a second device is detected as a contest.
    pub fn candidates(&self) -> Vec<(String, Arc<HostKey>)> {
        let mut map = self.lock();
        gc(&mut map);
        map.iter()
            .filter(|(_, e)| !e.phase.is_final())
            .filter_map(|(id, e)| e.key.as_ref().map(|k| (id.clone(), Arc::clone(k))))
            .collect()
    }

    /// A pairing CH matched `id`.
    pub fn begin(&self, id: &str) -> Begin {
        let mut map = self.lock();
        let Some(e) = map.get_mut(id) else {
            return Begin::Gone;
        };
        e.expire_if_due(Instant::now());
        match e.phase {
            Phase::Created => {
                let (tx, rx) = oneshot::channel();
                e.generation += 1;
                e.phase = Phase::Handshaking;
                e.interrupted = false;
                e.kick = Some(tx);
                e.bump();
                Begin::Session(Ticket {
                    id: id.to_owned(),
                    role: e.role,
                    generation: e.generation,
                    kick: rx,
                })
            }
            p if p.is_session() => {
                if let Some(kick) = e.kick.take() {
                    let _ = kick.send(DenyReason::Contested);
                }
                e.burn(Phase::Contested);
                Begin::Contested
            }
            _ => Begin::Gone,
        }
    }

    /// Move a session-owned pairing to `phase` (`AwaitHello`, `AwaitReveal`).
    pub fn advance(&self, ticket: &Ticket, phase: Phase) -> bool {
        self.with_session(ticket, |e| {
            e.phase = phase;
            e.bump();
        })
    }

    /// Enter `AWAIT_DECISION`; the receiver yields Allow (`true`) or Deny.
    pub fn await_decision(
        &self,
        ticket: &Ticket,
        label: &str,
        platform: &str,
        code: u32,
    ) -> Result<oneshot::Receiver<bool>> {
        let req_id = random_id("rq_")?;
        let (tx, rx) = oneshot::channel();
        let ok = self.with_session(ticket, |e| {
            e.phase = Phase::AwaitDecision;
            e.request = Some(PairingRequestDto {
                req_id,
                label: label.to_owned(),
                platform: platform.to_owned(),
                code: format!("{:06}", code % 1_000_000),
            });
            e.decision = Some(tx);
            e.bump();
        });
        if ok {
            Ok(rx)
        } else {
            Err(HrnError::InvalidState(
                "pairing is no longer live".to_owned(),
            ))
        }
    }

    /// The session ended the pairing; the QR is burned.
    pub fn finish(&self, ticket: &Ticket, outcome: Outcome) {
        self.with_session(ticket, |e| {
            e.kick = None;
            match outcome {
                Outcome::Granted(dev) => {
                    e.device_id = Some(dev);
                    e.burn(Phase::Granted);
                }
                Outcome::Denied(_) | Outcome::Failed => e.burn(Phase::Denied),
            }
        });
    }

    /// The session dropped before an outcome: back to `CREATED` while TTL is left.
    pub fn dropped(&self, ticket: &Ticket) {
        self.with_session(ticket, |e| {
            e.kick = None;
            e.decision = None;
            e.request = None;
            if Instant::now() < e.expires_at {
                e.phase = Phase::Created;
                e.interrupted = true;
                e.bump();
            } else {
                e.burn(Phase::Expired);
            }
        });
    }

    /// Allow or deny the request `req_id`. Returns the resulting state, which may still be
    /// `confirm` for a moment while the session persists the device.
    pub fn decide(&self, id: &str, req_id: &str, allow: bool) -> Result<String> {
        let mut map = self.lock();
        let Some(e) = map.get_mut(id) else {
            return Err(HrnError::NotFound(format!("pairing `{id}` not found")));
        };
        if e.phase != Phase::AwaitDecision || e.request.as_ref().is_none_or(|r| r.req_id != req_id)
        {
            return Err(HrnError::Conflict(format!(
                "pairing `{id}` has no pending request `{req_id}` (state {})",
                e.state()
            )));
        }
        let Some(tx) = e.decision.take() else {
            return Err(HrnError::Conflict("already decided".to_owned()));
        };
        if tx.send(allow).is_err() {
            return Err(HrnError::Conflict("the phone already left".to_owned()));
        }
        Ok(e.state().to_owned())
    }

    /// Cancel `id`: the secret is wiped and a session on it is told `denied`.
    pub fn cancel(&self, id: &str) -> bool {
        let mut map = self.lock();
        let Some(e) = map.get_mut(id) else {
            return false;
        };
        if let Some(kick) = e.kick.take() {
            let _ = kick.send(DenyReason::Denied);
        }
        if !e.phase.is_final() {
            e.burn(Phase::Expired);
        }
        true
    }

    /// [`Self::cancel`] every pairing; returns how many were still live.
    pub fn cancel_all(&self) -> usize {
        let mut map = self.lock();
        let mut live = 0;
        for e in map.values_mut() {
            if let Some(kick) = e.kick.take() {
                let _ = kick.send(DenyReason::Denied);
            }
            if !e.phase.is_final() {
                e.burn(Phase::Expired);
                live += 1;
            }
        }
        live
    }

    /// Current status.
    pub fn status(&self, id: &str) -> Option<PairingStatusDto> {
        let mut map = self.lock();
        let e = map.get_mut(id)?;
        e.expire_if_due(Instant::now());
        Some(e.status())
    }

    /// Long-poll: wait up to `timeout` for the state to differ from `seen` (default: the state
    /// last returned by a long-poll for this pairing, which starts as `waiting`). Final states
    /// return at once.
    pub async fn wait(
        &self,
        id: &str,
        seen: Option<&str>,
        timeout: Duration,
    ) -> Option<PairingStatusDto> {
        let deadline = Instant::now() + timeout;
        loop {
            let (status, mut rx, expires_at) = {
                let mut map = self.lock();
                let e = map.get_mut(id)?;
                e.expire_if_due(Instant::now());
                let status = e.status();
                let baseline = seen.unwrap_or(e.reported);
                if e.phase.is_final() || status.state != baseline || Instant::now() >= deadline {
                    e.reported = e.state();
                    return Some(status);
                }
                (status, e.changed.subscribe(), e.expires_at)
            };
            let wake = if status.state == "waiting" || status.state == "interrupted" {
                deadline.min(expires_at)
            } else {
                deadline
            };
            tokio::select! {
                _ = rx.changed() => {}
                () = tokio::time::sleep_until(wake) => {}
            }
        }
    }

    fn with_session(&self, ticket: &Ticket, f: impl FnOnce(&mut Entry)) -> bool {
        let mut map = self.lock();
        match map.get_mut(&ticket.id) {
            Some(e) if e.generation == ticket.generation && e.phase.is_session() => {
                f(e);
                true
            }
            _ => false,
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn gc(map: &mut HashMap<String, Entry>) {
    let now = Instant::now();
    for e in map.values_mut() {
        e.expire_if_due(now);
    }
    map.retain(|_, e| {
        e.finished_at
            .is_none_or(|t| now.duration_since(t) < KEEP_FINISHED)
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(book: &PairingBook, id: &str) -> Ticket {
        match book.begin(id) {
            Begin::Session(t) => t,
            _ => panic!("expected a session"),
        }
    }

    #[tokio::test]
    async fn allow_path_reaches_granted() {
        let book = PairingBook::new();
        let p = book
            .create(MobileRole::Control, DEFAULT_TTL)
            .expect("create");
        assert_eq!(book.candidates().len(), 1);
        let t = session(&book, &p.id);
        assert!(book.advance(&t, Phase::AwaitHello));
        assert!(book.advance(&t, Phase::AwaitReveal));
        let rx = book
            .await_decision(&t, "iPhone - Safari", "ios-pwa", 42)
            .expect("await");
        let st = book
            .wait(&p.id, None, Duration::from_secs(1))
            .await
            .expect("st");
        assert_eq!(st.state, "confirm");
        let req = st.request.expect("request");
        assert_eq!(req.code, "000042");
        assert!(book.decide(&p.id, "rq_wrong", true).is_err());
        book.decide(&p.id, &req.req_id, true).expect("decide");
        assert!(rx.await.expect("decision"));
        book.finish(&t, Outcome::Granted("dev_1".into()));
        let st = book.status(&p.id).expect("st");
        assert_eq!(st.state, "granted");
        assert_eq!(st.device_id.as_deref(), Some("dev_1"));
        assert!(book.candidates().is_empty());
        assert!(matches!(book.begin(&p.id), Begin::Gone));
    }

    #[tokio::test]
    async fn second_device_contests_and_burns() {
        let book = PairingBook::new();
        let p = book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        let first = session(&book, &p.id);
        assert!(matches!(book.begin(&p.id), Begin::Contested));
        assert_eq!(first.kick.await.expect("kick"), DenyReason::Contested);
        assert_eq!(book.status(&p.id).expect("st").state, "contested");
        assert!(book.candidates().is_empty());
    }

    #[tokio::test]
    async fn interrupted_session_returns_to_created() {
        let book = PairingBook::new();
        let p = book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        let t = session(&book, &p.id);
        assert!(book.advance(&t, Phase::AwaitHello));
        book.dropped(&t);
        assert_eq!(book.status(&p.id).expect("st").state, "interrupted");
        let again = session(&book, &p.id);
        assert!(!book.advance(&t, Phase::AwaitReveal), "stale ticket");
        assert!(book.advance(&again, Phase::AwaitHello));
        assert_eq!(book.status(&p.id).expect("st").state, "waiting");
    }

    #[tokio::test]
    async fn ttl_expires_and_long_poll_wakes() {
        let book = Arc::new(PairingBook::new());
        let p = book.create(MobileRole::View, MIN_TTL).expect("create");
        book.lock().get_mut(&p.id).expect("entry").expires_at =
            Instant::now() + Duration::from_millis(50);
        let st = book
            .wait(&p.id, None, Duration::from_mins(2))
            .await
            .expect("st");
        assert_eq!(st.state, "expired");
        assert!(matches!(book.begin(&p.id), Begin::Gone));
    }

    #[tokio::test]
    async fn deny_and_cancel() {
        let book = PairingBook::new();
        let p = book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        let t = session(&book, &p.id);
        let rx = book.await_decision(&t, "x", "android", 1).expect("await");
        let req = book.status(&p.id).expect("st").request.expect("req");
        book.decide(&p.id, &req.req_id, false).expect("deny");
        assert!(!rx.await.expect("decision"));
        book.finish(&t, Outcome::Denied(DenyReason::Denied));
        assert_eq!(book.status(&p.id).expect("st").state, "denied");

        let q = book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        let t2 = session(&book, &q.id);
        assert!(book.cancel(&q.id));
        assert_eq!(t2.kick.await.expect("kick"), DenyReason::Denied);
        assert_eq!(book.status(&q.id).expect("st").state, "expired");
    }

    #[tokio::test]
    async fn cancel_all_kicks_sessions_and_burns_every_qr() {
        let book = PairingBook::new();
        let idle = book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        let busy = book
            .create(MobileRole::Control, DEFAULT_TTL)
            .expect("create");
        let t = session(&book, &busy.id);
        let rx = book.await_decision(&t, "x", "android", 7).expect("await");
        assert_eq!(book.cancel_all(), 2);
        assert_eq!(t.kick.await.expect("kick"), DenyReason::Denied);
        assert!(rx.await.is_err(), "decision channel must be dropped");
        assert!(book.candidates().is_empty());
        for id in [&idle.id, &busy.id] {
            assert_eq!(book.status(id).expect("st").state, "expired");
            assert!(matches!(book.begin(id), Begin::Gone));
        }
        assert_eq!(book.cancel_all(), 0);
    }

    #[test]
    fn at_most_four_live() {
        let book = PairingBook::new();
        for _ in 0..MAX_LIVE_PAIRINGS {
            book.create(MobileRole::View, DEFAULT_TTL).expect("create");
        }
        assert!(book.create(MobileRole::View, DEFAULT_TTL).is_err());
    }
}
