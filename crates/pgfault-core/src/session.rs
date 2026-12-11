//! Live session registry: what the control plane lists, and how it kills.
//!
//! The registry holds one small entry per live proxy connection. The entry owns
//! the kill signal and the shared counters the relay updates; the data path
//! never takes the registry lock to do I/O.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::watch;

#[derive(Debug, Clone, Serialize)]
pub struct SessionInfo {
    pub user: Option<String>,
    pub database: Option<String>,
    pub application_name: Option<String>,
    pub peer: String,
    pub backend: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionSnapshot {
    pub id: u64,
    pub user: Option<String>,
    pub database: Option<String>,
    pub application_name: Option<String>,
    pub peer: String,
    pub backend: String,
    pub started_ms: u64,
    pub messages_in: u64,
    pub messages_out: u64,
    pub chaos_hits: u64,
    pub txn_status: String,
    pub phase: String,
    pub mode: String,
    pub last_query: Option<String>,
}

#[derive(Debug)]
pub(crate) struct SessionStats {
    id: u64,
    started_ms: u64,
    messages_in: AtomicU64,
    messages_out: AtomicU64,
    chaos_hits: AtomicU64,
    txn: AtomicU8,
    phase: AtomicU8,
    mode: AtomicU8,
    last_query: Mutex<Option<String>>,
    capture_query: bool,
}

impl SessionStats {
    fn new(id: u64, capture_query: bool) -> Self {
        Self {
            id,
            started_ms: now_ms(),
            messages_in: AtomicU64::new(0),
            messages_out: AtomicU64::new(0),
            chaos_hits: AtomicU64::new(0),
            txn: AtomicU8::new(0),
            phase: AtomicU8::new(0),
            mode: AtomicU8::new(0),
            last_query: Mutex::new(None),
            capture_query,
        }
    }

    pub(crate) fn record_message(&self, inbound: bool) {
        if inbound {
            self.messages_in.fetch_add(1, Ordering::Relaxed);
        } else {
            self.messages_out.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_chaos_hit(&self) {
        self.chaos_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn set_state(&self, txn: u8, phase: u8, mode: u8) {
        self.txn.store(txn, Ordering::Relaxed);
        self.phase.store(phase, Ordering::Relaxed);
        self.mode.store(mode, Ordering::Relaxed);
    }

    pub(crate) fn set_last_query(&self, query: Option<&str>) {
        if !self.capture_query {
            return;
        }
        let mut slot = self
            .last_query
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = query.map(ToOwned::to_owned);
    }

    fn snapshot(&self, info: &SessionInfo) -> SessionSnapshot {
        SessionSnapshot {
            id: self.id,
            user: info.user.clone(),
            database: info.database.clone(),
            application_name: info.application_name.clone(),
            peer: info.peer.clone(),
            backend: info.backend.clone(),
            started_ms: self.started_ms,
            messages_in: self.messages_in.load(Ordering::Relaxed),
            messages_out: self.messages_out.load(Ordering::Relaxed),
            chaos_hits: self.chaos_hits.load(Ordering::Relaxed),
            txn_status: txn_name(self.txn.load(Ordering::Relaxed)),
            phase: phase_name(self.phase.load(Ordering::Relaxed)),
            mode: mode_name(self.mode.load(Ordering::Relaxed)),
            last_query: self
                .last_query
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        }
    }
}

struct Entry {
    info: SessionInfo,
    stats: Arc<SessionStats>,
    kill: watch::Sender<bool>,
    admin_killed: Arc<AtomicBool>,
}

pub struct SessionHandle {
    pub(crate) id: u64,
    pub(crate) shutdown: watch::Receiver<bool>,
    pub(crate) stats: Arc<SessionStats>,
    pub(crate) admin_killed: Arc<AtomicBool>,
    registry: Arc<SessionRegistry>,
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        self.registry.remove(self.id);
    }
}

#[derive(Default)]
pub struct SessionRegistry {
    inner: Mutex<HashMap<u64, Entry>>,
    next_id: AtomicU64,
}

impl SessionRegistry {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        info: SessionInfo,
        capture_query: bool,
    ) -> SessionHandle {
        let id = self
            .next_id
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let (kill, shutdown) = watch::channel(false);
        let stats = Arc::new(SessionStats::new(id, capture_query));
        let admin_killed = Arc::new(AtomicBool::new(false));

        self.lock().insert(
            id,
            Entry {
                info,
                stats: Arc::clone(&stats),
                kill,
                admin_killed: Arc::clone(&admin_killed),
            },
        );

        SessionHandle {
            id,
            shutdown,
            stats,
            admin_killed,
            registry: Arc::clone(self),
        }
    }

    fn remove(&self, id: u64) {
        self.lock().remove(&id);
    }

    #[must_use]
    pub fn list(&self) -> Vec<SessionSnapshot> {
        self.lock()
            .values()
            .map(|entry| entry.stats.snapshot(&entry.info))
            .collect()
    }

    #[must_use]
    pub fn get(&self, id: u64) -> Option<SessionSnapshot> {
        self.lock()
            .get(&id)
            .map(|entry| entry.stats.snapshot(&entry.info))
    }

    /// Ask one session to stop. The relay notices the watch change on its next
    /// select and tears the connection down; the registry entry is removed when
    /// the session task drops its handle.
    #[must_use]
    pub fn kill(&self, id: u64) -> bool {
        let guard = self.lock();
        let Some(entry) = guard.get(&id) else {
            return false;
        };
        entry.admin_killed.store(true, Ordering::Relaxed);
        entry.kill.send(true).is_ok()
    }

    #[must_use]
    pub fn active(&self) -> usize {
        self.lock().len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Entry>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn txn_name(code: u8) -> String {
    match code {
        1 => "in_transaction",
        2 => "failed",
        _ => "idle",
    }
    .to_owned()
}

fn phase_name(code: u8) -> String {
    match code {
        1 => "startup",
        2 => "auth",
        3 => "query",
        4 => "copy",
        5 => "ready",
        6 => "terminate",
        _ => "unknown",
    }
    .to_owned()
}

fn mode_name(code: u8) -> String {
    match code {
        1 => "framed",
        _ => "raw",
    }
    .to_owned()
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

    fn info() -> SessionInfo {
        SessionInfo {
            user: Some("alice".to_owned()),
            database: Some("appdb".to_owned()),
            application_name: Some("psql".to_owned()),
            peer: "127.0.0.1:5000".to_owned(),
            backend: "127.0.0.1:5432".to_owned(),
        }
    }

    #[test]
    fn register_list_and_unregister() {
        let registry = SessionRegistry::new();
        let handle = registry.register(info(), true);
        let id = handle.id;

        let listed = registry.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, id);
        assert_eq!(listed[0].user.as_deref(), Some("alice"));

        drop(handle);
        assert_eq!(registry.active(), 0);
        assert!(registry.get(id).is_none());
    }

    #[test]
    fn stats_are_visible_in_the_snapshot() {
        let registry = SessionRegistry::new();
        let handle = registry.register(info(), true);

        handle.stats.record_message(true);
        handle.stats.record_message(false);
        handle.stats.record_chaos_hit();
        handle.stats.set_state(1, 3, 1);
        handle.stats.set_last_query(Some("select 1"));

        let snapshot = registry.get(handle.id).expect("session");
        assert_eq!(snapshot.messages_in, 1);
        assert_eq!(snapshot.messages_out, 1);
        assert_eq!(snapshot.chaos_hits, 1);
        assert_eq!(snapshot.txn_status, "in_transaction");
        assert_eq!(snapshot.phase, "query");
        assert_eq!(snapshot.mode, "framed");
        assert_eq!(snapshot.last_query.as_deref(), Some("select 1"));
    }

    #[test]
    fn query_text_is_hidden_when_capture_is_off() {
        let registry = SessionRegistry::new();
        let handle = registry.register(info(), false);
        handle.stats.set_last_query(Some("secret"));

        assert!(registry
            .get(handle.id)
            .expect("session")
            .last_query
            .is_none());
    }

    #[test]
    fn kill_signals_the_session_and_is_idempotent_for_unknown_ids() {
        let registry = SessionRegistry::new();
        let mut handle = registry.register(info(), true);
        let id = handle.id;

        assert!(registry.kill(id));
        assert!(*handle.shutdown.borrow_and_update());
        assert!(handle.admin_killed.load(Ordering::Relaxed));
        assert!(!registry.kill(id.saturating_add(999)));
    }
}
