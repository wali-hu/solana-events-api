//! Listener status counters shared with `/health` (R8, R9, R10).

use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ListenerState {
    Disabled,
    Connecting,
    Connected,
}

impl ListenerState {
    fn to_u8(self) -> u8 {
        match self {
            ListenerState::Disabled => 0,
            ListenerState::Connecting => 1,
            ListenerState::Connected => 2,
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            0 => ListenerState::Disabled,
            1 => ListenerState::Connecting,
            _ => ListenerState::Connected,
        }
    }
}

/// Lock-free counters updated by the listener and read by `/health`.
#[derive(Debug)]
pub struct ListenerStats {
    state: AtomicU8,
    pub reconnects: AtomicU64,
    pub dropped: AtomicU64,
    pub fetch_failed: AtomicU64,
    pub unresolved_mint: AtomicU64,
    last_event_at: Mutex<Option<DateTime<Utc>>>,
}

/// Serializable copy of the counters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ListenerSnapshot {
    pub state: ListenerState,
    pub reconnects: u64,
    pub dropped: u64,
    pub fetch_failed: u64,
    pub unresolved_mint: u64,
    pub last_event_at: Option<DateTime<Utc>>,
}

impl ListenerStats {
    pub fn new(state: ListenerState) -> Self {
        ListenerStats {
            state: AtomicU8::new(state.to_u8()),
            reconnects: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            fetch_failed: AtomicU64::new(0),
            unresolved_mint: AtomicU64::new(0),
            last_event_at: Mutex::new(None),
        }
    }

    pub fn state(&self) -> ListenerState {
        ListenerState::from_u8(self.state.load(Ordering::Relaxed))
    }

    pub fn set_state(&self, s: ListenerState) {
        self.state.store(s.to_u8(), Ordering::Relaxed);
    }

    pub fn mark_event(&self, at: DateTime<Utc>) {
        let mut guard = self.last_event_at.lock().unwrap_or_else(|p| p.into_inner());
        *guard = Some(at);
    }

    pub fn snapshot(&self) -> ListenerSnapshot {
        let last_event_at = *self.last_event_at.lock().unwrap_or_else(|p| p.into_inner());
        ListenerSnapshot {
            state: self.state(),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            fetch_failed: self.fetch_failed.load(Ordering::Relaxed),
            unresolved_mint: self.unresolved_mint.load(Ordering::Relaxed),
            last_event_at,
        }
    }
}
