//! In-memory ledger of cards issued to CDS clients.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(12 * 60 * 60);
const CAP: usize = 100_000;

/// One issued card, ids only.
#[derive(Debug, Clone)]
pub struct LedgerEntry {
    pub tenant: String,
    pub service_id: String,
    pub hook_instance: String,
    pub patient_id: String,
    pub encounter_id: Option<String>,
    pub user_id: String,
    pub plan_definition: String,
    pub plan_action_id: String,
    pub suggestions: HashMap<String, String>,
    pub draft_orders_digest: Option<String>,
    issued_at: Instant,
}

/// Card-uuid → issuance record. Lost on restart.
#[derive(Debug)]
pub struct InvocationLedger {
    inner: Mutex<LedgerInner>,
    ttl: Duration,
}

impl Default for InvocationLedger {
    fn default() -> Self {
        Self::with_ttl(TTL)
    }
}

#[derive(Debug, Default)]
struct LedgerInner {
    by_uuid: HashMap<String, LedgerEntry>,
    order: VecDeque<String>,
}

impl InvocationLedger {
    pub fn new() -> Self {
        Self::default()
    }

    fn with_ttl(ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(LedgerInner::default()),
            ttl,
        }
    }

    pub fn record(&self, card_uuid: String, mut entry: LedgerEntry) {
        entry.issued_at = Instant::now();
        let mut inner = self.inner.lock().expect("ledger lock");
        inner.evict_expired(self.ttl);
        if let std::collections::hash_map::Entry::Occupied(mut occupied) =
            inner.by_uuid.entry(card_uuid.clone())
        {
            occupied.insert(entry);
            return;
        }
        while inner.by_uuid.len() >= CAP {
            if let Some(oldest) = inner.order.pop_front() {
                inner.by_uuid.remove(&oldest);
            } else {
                break;
            }
        }
        inner.order.push_back(card_uuid.clone());
        inner.by_uuid.insert(card_uuid, entry);
    }

    pub fn get(&self, card_uuid: &str) -> Option<LedgerEntry> {
        let mut inner = self.inner.lock().expect("ledger lock");
        inner.evict_expired(self.ttl);
        inner.by_uuid.get(card_uuid).cloned()
    }

    /// Number of live entries.
    pub fn len(&self) -> usize {
        let mut inner = self.inner.lock().expect("ledger lock");
        inner.evict_expired(self.ttl);
        inner.by_uuid.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl LedgerInner {
    fn evict_expired(&mut self, ttl: Duration) {
        let now = Instant::now();
        while let Some(id) = self.order.front() {
            let expired = self
                .by_uuid
                .get(id)
                .is_none_or(|e| now.duration_since(e.issued_at) >= ttl);
            if !expired {
                break;
            }
            if let Some(id) = self.order.pop_front() {
                self.by_uuid.remove(&id);
            }
        }
    }
}

impl LedgerEntry {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant: String,
        service_id: String,
        hook_instance: String,
        patient_id: String,
        encounter_id: Option<String>,
        user_id: String,
        plan_definition: String,
        plan_action_id: String,
    ) -> Self {
        Self {
            tenant,
            service_id,
            hook_instance,
            patient_id,
            encounter_id,
            user_id,
            plan_definition,
            plan_action_id,
            suggestions: HashMap::new(),
            draft_orders_digest: None,
            issued_at: Instant::now(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> LedgerEntry {
        LedgerEntry::new(
            "t".into(),
            "svc".into(),
            "hook".into(),
            "p".into(),
            None,
            "Practitioner/1".into(),
            "https://example/PlanDefinition/x|1".into(),
            "act".into(),
        )
    }

    #[test]
    fn hit_and_miss() {
        let ledger = InvocationLedger::new();
        ledger.record("c1".into(), entry());
        assert!(ledger.get("c1").is_some());
        assert!(ledger.get("missing").is_none());
    }

    #[test]
    fn cap_evicts_oldest() {
        let ledger = InvocationLedger::new();
        for i in 0..(CAP + 3) {
            ledger.record(format!("c{i}"), entry());
        }
        assert_eq!(ledger.len(), CAP);
        assert!(ledger.get("c0").is_none());
        assert!(ledger.get(&format!("c{}", CAP + 2)).is_some());
    }

    #[test]
    fn expired_entries_are_dropped() {
        let ledger = InvocationLedger::with_ttl(Duration::from_millis(20));
        ledger.record("c1".into(), entry());
        assert!(ledger.get("c1").is_some());
        std::thread::sleep(Duration::from_millis(40));
        assert!(ledger.get("c1").is_none());
        assert!(ledger.is_empty());
    }
}
