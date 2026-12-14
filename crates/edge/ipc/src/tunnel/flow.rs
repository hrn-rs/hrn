//! Host-to-client scheduling (3.6): per-stream credit, round-robin across streams in records of
//! at most 16 KiB, and coalescing of streamed bytes (flush after 50 ms or 16 KiB).

use bytes::{Buf as _, Bytes};
use hrn_edge_e2ee::record::kind;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Initial credit of every stream, in each direction.
pub const STREAM_WINDOW: u32 = 262_144;
/// Concurrent client streams per session.
pub const MAX_STREAMS: usize = 16;
/// Largest `RES_DATA` payload the host sends.
pub const CHUNK: usize = 16 * 1024;
/// Coalescing delay for streamed bytes.
pub const COALESCE: Duration = Duration::from_millis(50);
/// Bytes a producer may queue per stream before it waits for the writer.
const HIGH_WATER: usize = 4 * CHUNK;

/// One record for the writer to seal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutRecord {
    /// Record kind.
    pub kind: u8,
    /// Stream id.
    pub stream: u32,
    /// Plaintext payload.
    pub payload: Vec<u8>,
}

impl OutRecord {
    /// A record.
    pub fn new(kind: u8, stream: u32, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            kind,
            stream,
            payload: payload.into(),
        }
    }
}

struct OutStream {
    heads: VecDeque<OutRecord>,
    data: VecDeque<Bytes>,
    buffered: usize,
    framed: bool,
    first_at: Option<Instant>,
    credit: u64,
    end: Option<OutRecord>,
}

#[derive(Default)]
struct State {
    ctrl: VecDeque<OutRecord>,
    streams: BTreeMap<u32, OutStream>,
    cursor: u32,
    closed: bool,
}

enum Pick {
    Record(OutRecord),
    Wait(Option<Instant>),
    Closed,
}

/// The outbound queue of one session: producers push, the single writer pulls.
#[derive(Default)]
pub struct Outbox {
    state: Mutex<State>,
    ready: Notify,
    space: Notify,
}

impl Outbox {
    /// An empty outbox.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register stream `id`. `framed` streams send each pushed chunk as its own record (PTY
    /// `op || data` messages); other streams are byte streams that get coalesced.
    pub fn open(&self, id: u32, framed: bool) {
        self.lock().streams.insert(
            id,
            OutStream {
                heads: VecDeque::new(),
                data: VecDeque::new(),
                buffered: 0,
                framed,
                first_at: None,
                credit: u64::from(STREAM_WINDOW),
                end: None,
            },
        );
    }

    /// Queue a stream-0 or WINDOW record ahead of stream data.
    pub fn control(&self, rec: OutRecord) {
        let mut st = self.lock();
        if st.closed {
            return;
        }
        st.ctrl.push_back(rec);
        drop(st);
        self.ready.notify_one();
    }

    /// Queue `RES_HEAD` on `id`.
    pub fn head(&self, id: u32, payload: Vec<u8>) {
        self.with_stream(id, |s| {
            s.heads
                .push_back(OutRecord::new(kind::RES_HEAD, id, payload));
        });
    }

    /// Queue body bytes on `id`, waiting while the stream already has a lot queued. Returns
    /// `false` once the stream is gone (cancelled, session closed).
    pub async fn data(&self, id: u32, bytes: Bytes) -> bool {
        if bytes.is_empty() {
            return self.lock().streams.contains_key(&id);
        }
        loop {
            let space = self.space.notified();
            tokio::pin!(space);
            space.as_mut().enable();
            {
                let mut st = self.lock();
                let closed = st.closed;
                let Some(s) = st.streams.get_mut(&id) else {
                    return false;
                };
                if closed {
                    return false;
                }
                if s.buffered < HIGH_WATER {
                    s.buffered += bytes.len();
                    if s.first_at.is_none() {
                        s.first_at = Some(Instant::now());
                    }
                    s.data.push_back(bytes);
                    drop(st);
                    self.ready.notify_one();
                    return true;
                }
            }
            space.await;
        }
    }

    /// Finish `id` with `RES_END`, or with `RES_ERR` when `err` is set. Queued data goes first.
    pub fn end(&self, id: u32, err: Option<Vec<u8>>) {
        self.with_stream(id, |s| {
            s.end = Some(match err {
                Some(payload) => OutRecord::new(kind::RES_ERR, id, payload),
                None => OutRecord::new(kind::RES_END, id, Vec::new()),
            });
        });
    }

    /// Answer a stream that was never opened (too many streams, bad head) with `RES_ERR`.
    pub fn reject(&self, id: u32, payload: Vec<u8>) {
        self.control(OutRecord::new(kind::RES_ERR, id, payload));
    }

    /// Client WINDOW for `id`.
    pub fn credit(&self, id: u32, n: u32) {
        let mut st = self.lock();
        if let Some(s) = st.streams.get_mut(&id) {
            s.credit = s.credit.saturating_add(u64::from(n));
            drop(st);
            self.ready.notify_one();
        }
    }

    /// Drop everything queued for `id` (CANCEL).
    pub fn forget(&self, id: u32) {
        self.lock().streams.remove(&id);
        self.space.notify_waiters();
    }

    /// Whether `id` is still queued.
    pub fn has_stream(&self, id: u32) -> bool {
        self.lock().streams.contains_key(&id)
    }

    /// Stop accepting stream data; the writer drains control records, then ends.
    pub fn close(&self) {
        let mut st = self.lock();
        st.closed = true;
        st.streams.clear();
        drop(st);
        self.ready.notify_one();
        self.space.notify_waiters();
    }

    /// Next record to send, or `None` once closed and drained.
    pub async fn next(&self) -> Option<OutRecord> {
        loop {
            let pick = {
                let mut st = self.lock();
                pick(&mut st, Instant::now())
            };
            match pick {
                Pick::Record(rec) => {
                    if rec.kind == kind::RES_DATA {
                        self.space.notify_waiters();
                    }
                    return Some(rec);
                }
                Pick::Closed => return None,
                Pick::Wait(Some(at)) => {
                    tokio::select! {
                        () = self.ready.notified() => {}
                        () = tokio::time::sleep_until(at) => {}
                    }
                }
                Pick::Wait(None) => self.ready.notified().await,
            }
        }
    }

    fn with_stream(&self, id: u32, f: impl FnOnce(&mut OutStream)) {
        let mut st = self.lock();
        if let Some(s) = st.streams.get_mut(&id) {
            f(s);
            drop(st);
            self.ready.notify_one();
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn pick(st: &mut State, now: Instant) -> Pick {
    if let Some(rec) = st.ctrl.pop_front() {
        return Pick::Record(rec);
    }
    if st.closed {
        return Pick::Closed;
    }
    let cursor = st.cursor;
    let order: Vec<u32> = st
        .streams
        .range(cursor.saturating_add(1)..)
        .chain(st.streams.range(..=cursor))
        .map(|(id, _)| *id)
        .collect();
    let mut wake: Option<Instant> = None;
    for id in order {
        let Some(s) = st.streams.get_mut(&id) else {
            continue;
        };
        if let Some(rec) = s.heads.pop_front() {
            st.cursor = id;
            return Pick::Record(rec);
        }
        if s.buffered > 0 {
            match take_data(s, now) {
                Ok(payload) => {
                    st.cursor = id;
                    return Pick::Record(OutRecord::new(kind::RES_DATA, id, payload));
                }
                Err(Some(at)) => wake = Some(wake.map_or(at, |w| w.min(at))),
                Err(None) => {}
            }
            continue;
        }
        if s.end.is_some() {
            let rec = st.streams.remove(&id).and_then(|s| s.end);
            if let Some(rec) = rec {
                st.cursor = id;
                return Pick::Record(rec);
            }
        }
    }
    Pick::Wait(wake)
}

/// The next `RES_DATA` payload of `s`, or why not yet: `Err(Some(t))` = coalescing until `t`,
/// `Err(None)` = no credit.
fn take_data(s: &mut OutStream, now: Instant) -> Result<Vec<u8>, Option<Instant>> {
    if s.framed {
        let len = s.data.front().map_or(0, Bytes::len);
        if s.credit < len as u64 {
            return Err(None);
        }
        let seg = s.data.pop_front().unwrap_or_default();
        s.buffered -= seg.len();
        s.credit -= seg.len() as u64;
        if s.buffered == 0 {
            s.first_at = None;
        }
        return Ok(seg.to_vec());
    }
    let due = s.first_at.map(|t| t + COALESCE);
    let ready = s.buffered >= CHUNK || s.end.is_some() || due.is_some_and(|d| d <= now);
    if !ready {
        return Err(due);
    }
    let n = usize::try_from(s.credit)
        .unwrap_or(usize::MAX)
        .min(CHUNK)
        .min(s.buffered);
    if n == 0 {
        return Err(None);
    }
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let Some(front) = s.data.front_mut() else {
            break;
        };
        let take = (n - out.len()).min(front.len());
        out.extend_from_slice(front.get(..take).unwrap_or_default());
        front.advance(take);
        if front.is_empty() {
            s.data.pop_front();
        }
    }
    s.buffered -= out.len();
    s.credit -= out.len() as u64;
    if s.buffered == 0 {
        s.first_at = None;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn drain_ready(out: &Outbox) -> Vec<OutRecord> {
        let mut recs = Vec::new();
        while let Ok(Some(r)) = tokio::time::timeout(Duration::from_millis(5), out.next()).await {
            recs.push(r);
        }
        recs
    }

    #[tokio::test]
    async fn small_response_is_not_stuck_behind_a_big_one() {
        let out = std::sync::Arc::new(Outbox::new());
        out.open(1, false);
        out.head(1, b"{\"s\":200}".to_vec());
        let big = std::sync::Arc::clone(&out);
        let producer = tokio::spawn(async move {
            for _ in 0..(5 * 1024 * 1024 / CHUNK) {
                if !big.data(1, Bytes::from(vec![7u8; CHUNK])).await {
                    break;
                }
            }
            big.end(1, None);
        });
        assert_eq!(out.next().await.expect("head").kind, kind::RES_HEAD);
        assert_eq!(out.next().await.expect("data").stream, 1);
        out.open(3, false);
        out.head(3, b"{\"s\":200}".to_vec());
        out.data(3, Bytes::from_static(b"{\"ok\":true}")).await;
        out.end(3, None);
        let mut big_records_before_small_end = 0;
        loop {
            let rec = out.next().await.expect("rec");
            if rec.stream == 3 && rec.kind == kind::RES_END {
                break;
            }
            if rec.stream == 1 {
                big_records_before_small_end += 1;
            }
        }
        assert!(
            big_records_before_small_end <= 2,
            "{big_records_before_small_end} big records went first"
        );
        producer.abort();
    }

    #[tokio::test]
    async fn credit_limits_and_window_resumes() {
        let out = std::sync::Arc::new(Outbox::new());
        out.open(1, false);
        let p = std::sync::Arc::clone(&out);
        let producer = tokio::spawn(async move {
            for _ in 0..32 {
                p.data(1, Bytes::from(vec![1u8; CHUNK])).await;
            }
            p.end(1, None);
        });
        let mut sent = 0usize;
        loop {
            let recs = drain_ready(&out).await;
            if recs.is_empty() {
                break;
            }
            sent += recs.iter().map(|r| r.payload.len()).sum::<usize>();
        }
        assert_eq!(sent, STREAM_WINDOW as usize);
        out.credit(1, STREAM_WINDOW);
        let mut ended = false;
        while let Some(rec) = out.next().await {
            sent += rec.payload.len();
            if rec.kind == kind::RES_END {
                ended = true;
                break;
            }
        }
        assert!(ended);
        assert_eq!(sent, 32 * CHUNK);
        producer.await.expect("producer");
    }

    #[tokio::test]
    async fn trickled_bytes_coalesce_for_fifty_ms() {
        let out = Outbox::new();
        out.open(1, false);
        let first = Instant::now();
        out.data(1, Bytes::from_static(b"a")).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        out.data(1, Bytes::from_static(b"b")).await;
        let rec = out.next().await.expect("rec");
        assert_eq!(rec.payload, b"ab");
        assert!(first.elapsed() >= Duration::from_millis(49));
    }

    #[tokio::test]
    async fn framed_streams_keep_message_boundaries() {
        let out = Outbox::new();
        out.open(1, true);
        out.data(1, Bytes::from_static(b"\x02one")).await;
        out.data(1, Bytes::from_static(b"\x01two")).await;
        assert_eq!(out.next().await.expect("1").payload, b"\x02one");
        assert_eq!(out.next().await.expect("2").payload, b"\x01two");
        out.close();
        assert!(out.next().await.is_none());
        assert!(!out.data(1, Bytes::from_static(b"x")).await);
    }
}
