//! Bounded in-memory log of [`MuxEventEnvelope`]s behind `GET /v1/mux/events`: numbers each
//! event, keeps the newest ones for `after_seq` / `Last-Event-ID` resumes, and broadcasts
//! them live.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::broadcast;

use crate::mux_protocol::{
    MuxEvent, MuxEventEnvelope, MuxEventsAttachment, MuxResync, MuxResyncReason,
};

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Envelopes kept for resuming subscribers.
pub const MUX_EVENT_RETAINED: usize = 1024;

struct Ring {
    next_seq: u64,
    retained: VecDeque<MuxEventEnvelope>,
    capacity: usize,
}

/// Sequencer, replay window and live channel of the mux event stream.
pub struct MuxEventLog {
    ring: Mutex<Ring>,
    tx: broadcast::Sender<MuxEventEnvelope>,
}

impl MuxEventLog {
    /// `first_seq` should differ per daemon run so a cursor from an earlier run never lands
    /// inside this run's window; `capacity` envelopes are kept for replay and
    /// `channel_capacity` bounds how far a live subscriber may fall behind.
    #[must_use]
    pub fn new(first_seq: u64, capacity: usize, channel_capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(channel_capacity);
        Self {
            ring: Mutex::new(Ring {
                next_seq: first_seq.max(1),
                retained: VecDeque::with_capacity(capacity.min(MUX_EVENT_RETAINED)),
                capacity: capacity.max(1),
            }),
            tx,
        }
    }

    /// Number `event`, retain it and broadcast it.
    pub fn emit(&self, event: MuxEvent, timestamp_ms: u64) {
        // Numbering, retaining and sending under one lock keeps the broadcast in seq order
        // and lets `subscribe_after` split replay from live without a gap or an overlap.
        let mut ring = lock_unpoisoned(&self.ring);
        let env = MuxEventEnvelope {
            seq: ring.next_seq,
            timestamp_ms,
            event,
        };
        ring.next_seq += 1;
        if ring.retained.len() == ring.capacity {
            ring.retained.pop_front();
        }
        ring.retained.push_back(env.clone());
        let _ = self.tx.send(env);
    }

    /// Live-only subscription.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<MuxEventEnvelope> {
        self.tx.subscribe()
    }

    /// Subscription resumed after `after_seq` (`0` = live only); asks for a resync when the
    /// cursor is outside the retained window.
    #[must_use]
    pub fn subscribe_after(&self, after_seq: u64) -> MuxEventsAttachment {
        let ring = lock_unpoisoned(&self.ring);
        let live_rx = self.tx.subscribe();
        if after_seq == 0 {
            return MuxEventsAttachment {
                replay: Vec::new(),
                resync: None,
                live_rx,
            };
        }
        let latest = ring.next_seq - 1;
        let oldest = ring.retained.front().map_or(ring.next_seq, |env| env.seq);
        if after_seq > latest || after_seq + 1 < oldest {
            return MuxEventsAttachment {
                replay: Vec::new(),
                resync: Some(MuxResync {
                    reason: MuxResyncReason::CursorUnknown,
                    missed: None,
                    latest_seq: Some(latest),
                }),
                live_rx,
            };
        }
        let replay = ring
            .retained
            .iter()
            .filter(|env| env.seq > after_seq)
            .cloned()
            .collect();
        MuxEventsAttachment {
            replay,
            resync: None,
            live_rx,
        }
    }

    /// Seq of the newest emitted envelope (`first_seq - 1` before any).
    #[must_use]
    pub fn latest_seq(&self) -> u64 {
        lock_unpoisoned(&self.ring).next_seq - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(n: u64) -> MuxEvent {
        MuxEvent::WorkspaceClosed {
            workspace_id: format!("ws_{n}"),
        }
    }

    fn seqs(envs: &[MuxEventEnvelope]) -> Vec<u64> {
        envs.iter().map(|e| e.seq).collect()
    }

    #[test]
    fn resume_replays_only_what_follows_the_cursor_then_goes_live() {
        let log = MuxEventLog::new(100, 8, 16);
        for n in 0..5 {
            log.emit(ev(n), 0);
        }
        let mut att = log.subscribe_after(102);
        assert!(att.resync.is_none());
        assert_eq!(seqs(&att.replay), [103, 104]);
        log.emit(ev(9), 0);
        assert_eq!(att.live_rx.try_recv().expect("live").seq, 105);
    }

    #[test]
    fn a_cursor_at_the_newest_event_replays_nothing() {
        let log = MuxEventLog::new(1, 8, 16);
        log.emit(ev(0), 0);
        let att = log.subscribe_after(1);
        assert!(att.resync.is_none());
        assert!(att.replay.is_empty());
    }

    #[test]
    fn an_evicted_or_foreign_cursor_asks_for_a_resync() {
        let log = MuxEventLog::new(10, 3, 16);
        for n in 0..6 {
            log.emit(ev(n), 0);
        }
        // Retained: 13, 14, 15.
        assert_eq!(seqs(&log.subscribe_after(12).replay), [13, 14, 15]);
        let evicted = log.subscribe_after(11);
        assert_eq!(
            evicted.resync,
            Some(MuxResync {
                reason: MuxResyncReason::CursorUnknown,
                missed: None,
                latest_seq: Some(15),
            })
        );
        assert!(evicted.replay.is_empty());
        assert!(log.subscribe_after(16).resync.is_some());
        assert!(log.subscribe_after(0).resync.is_none());
    }

    #[test]
    fn a_fresh_log_rejects_any_cursor_but_its_own_start() {
        let log = MuxEventLog::new(50, 4, 16);
        assert_eq!(log.latest_seq(), 49);
        assert!(log.subscribe_after(49).resync.is_none());
        assert!(log.subscribe_after(7).resync.is_some());
    }
}
