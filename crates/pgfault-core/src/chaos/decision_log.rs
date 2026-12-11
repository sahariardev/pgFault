//! The chaos decision log: a bounded, cursor-paginated record of why a fault
//! was (or was not) injected.
//!
//! "It failed once in CI" is not a finding. A seed, the draw, the rule that won,
//! and the exact frames that were suppressed are what turn it into a test case.
//! The log is intentionally a ring buffer: chaos is high-volume and an unbounded
//! log would become the outage.

#![allow(dead_code)] // task 7 scaffolding: exposed by the control plane in task 8

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// Outcome of applying one rule to one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DecisionResult {
    /// The action was applied to the wire.
    Injected,
    /// The action was well-formed but unsafe for this message (safe mode).
    Refused,
    /// The action could not be applied to this body; it degraded to a delay.
    Degraded,
    /// A semantic predicate could not be evaluated (reserved for v2).
    Unevaluable,
}

impl DecisionResult {
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Injected => "injected",
            Self::Refused => "refused",
            Self::Degraded => "degraded",
            Self::Unevaluable => "unevaluable",
        }
    }

    #[must_use]
    pub(crate) fn is_injected(self) -> bool {
        self == Self::Injected
    }
}

/// One decision. Field names are the contract the control plane and task 16
/// build on; keep them stable.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct DecisionEntry {
    pub id: u64,
    pub ts_ms: u64,
    pub session: u64,
    pub rule: String,
    pub epoch: u64,
    pub direction: String,
    pub message_type: String,
    pub phase: String,
    pub action: String,
    pub mode: String,
    pub result: DecisionResult,
    pub seed: u64,
    pub draw: f64,
    pub hit_index: u64,
    pub suppressed_backend_messages: u64,
    pub synthesized: Vec<String>,
    pub also_matched: Vec<String>,
    pub bytes: usize,
    pub streamed: bool,
}

#[derive(Debug)]
struct Inner {
    next_id: u64,
    entries: VecDeque<DecisionEntry>,
    capacity: usize,
}

/// Thread-safe ring buffer. The per-message critical section is tiny (a push or
/// a single in-place increment), so a `Mutex` is cheaper than a lock-free queue
/// and keeps ordering obvious.
#[derive(Debug)]
pub(crate) struct DecisionLog {
    inner: Mutex<Inner>,
}

impl DecisionLog {
    #[must_use]
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                next_id: 0,
                entries: VecDeque::new(),
                capacity: capacity.max(1),
            }),
        }
    }

    /// Append an entry. `id` and `ts_ms` are assigned here; callers leave them
    /// at zero. Returns the assigned id so a suppression window can update the
    /// entry later.
    pub(crate) fn push(&self, mut entry: DecisionEntry) -> u64 {
        let mut inner = self.lock();
        let id = inner.next_id;
        inner.next_id = inner.next_id.saturating_add(1);
        entry.id = id;
        entry.ts_ms = now_ms();

        if inner.entries.len() == inner.capacity {
            inner.entries.pop_front();
        }
        inner.entries.push_back(entry);
        id
    }

    /// Record one backend message hidden by a suppression window. Called once
    /// per suppressed message, so the entry tells the truth about how many
    /// bytes the rule removed from the stream.
    pub(crate) fn bump_suppressed(&self, id: u64) {
        let mut inner = self.lock();
        if let Some(entry) = inner.entries.iter_mut().rev().find(|entry| entry.id == id) {
            entry.suppressed_backend_messages = entry.suppressed_backend_messages.saturating_add(1);
        }
    }

    /// Cursor pagination: entries with `id > cursor`, oldest first.
    #[must_use]
    pub(crate) fn page_after(&self, cursor: Option<u64>, limit: usize) -> Vec<DecisionEntry> {
        let inner = self.lock();
        let limit = limit.max(1);
        inner
            .entries
            .iter()
            .filter(|entry| cursor.map_or(true, |cursor| entry.id > cursor))
            .take(limit)
            .cloned()
            .collect()
    }

    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }

    #[must_use]
    pub(crate) fn capacity(&self) -> usize {
        self.lock().capacity
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A poisoned lock only means a previous pusher panicked. The ring is
        // still structurally valid, so recovering beats propagating the panic
        // into every other session.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(rule: &str) -> DecisionEntry {
        DecisionEntry {
            id: 0,
            ts_ms: 0,
            session: 1,
            rule: rule.to_owned(),
            epoch: 3,
            direction: "frontend_to_backend".to_owned(),
            message_type: "Q".to_owned(),
            phase: "query".to_owned(),
            action: "delay".to_owned(),
            mode: "safe".to_owned(),
            result: DecisionResult::Injected,
            seed: 42,
            draw: 0.5,
            hit_index: 0,
            suppressed_backend_messages: 0,
            synthesized: Vec::new(),
            also_matched: Vec::new(),
            bytes: 16,
            streamed: false,
        }
    }

    #[test]
    fn ring_evicts_the_oldest_entries() {
        let log = DecisionLog::new(3);
        for i in 0..5 {
            log.push(entry(&format!("r{i}")));
        }

        assert_eq!(log.len(), 3);
        let page = log.page_after(None, 10);
        assert_eq!(
            page.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        assert_eq!(page[0].rule, "r2");
    }

    #[test]
    fn cursor_pagination_returns_newer_entries_in_order() {
        let log = DecisionLog::new(10);
        for i in 0..5 {
            log.push(entry(&format!("r{i}")));
        }

        let page = log.page_after(Some(2), 2);
        assert_eq!(
            page.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            vec![3, 4]
        );

        let last = log.page_after(Some(4), 10);
        assert!(last.is_empty());
    }

    #[test]
    fn suppression_count_is_attached_to_the_originating_entry() {
        let log = DecisionLog::new(10);
        let id = log.push(entry("r"));
        log.bump_suppressed(id);
        log.bump_suppressed(id);

        let page = log.page_after(None, 10);
        assert_eq!(page[0].suppressed_backend_messages, 2);
        assert!(page[0].ts_ms > 0);
    }

    #[test]
    fn capacity_of_zero_is_clamped_to_one() {
        let log = DecisionLog::new(0);
        assert_eq!(log.capacity(), 1);
        log.push(entry("a"));
        log.push(entry("b"));
        assert_eq!(log.len(), 1);
        assert_eq!(log.page_after(None, 10)[0].rule, "b");
    }
}
