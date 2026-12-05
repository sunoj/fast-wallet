//! Retires the ledger attempts a nonce rewind declares dead.
//! Exports: `InflightNonceLedger::rewind_and_retire`.
//! Deps: the parent ledger's records.

use super::{is_unresolved, InflightNonceLedger, InflightNonceStatus};

impl InflightNonceLedger {
    /// Run `rewind` under the ledger lock and, when it rewinds, mark every
    /// unresolved record at or above `nonce` released (reason `"recovered"`).
    /// A ledger update that races the rewind waits for the lock and lands after
    /// the release: a new signature starts a new attempt, an acceptance reopens
    /// the record, and a handoff alone leaves it released. `rewind` must not
    /// touch the ledger.
    pub(crate) fn rewind_and_retire(&self, nonce: u64, rewind: impl FnOnce() -> bool) -> bool {
        let mut records = self.records.lock();
        if !rewind() {
            return false;
        }
        for record in records.range_mut(nonce..).map(|(_, record)| record) {
            if is_unresolved(record.status) {
                record.status = InflightNonceStatus::Released;
                record.release_reason = Some("recovered".to_string());
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::B256;

    fn ledger_with_4_5_6() -> InflightNonceLedger {
        let ledger = InflightNonceLedger::default();
        for (nonce, byte) in [(4, 1), (5, 2), (6, 3)] {
            ledger.record_signed(nonce, B256::repeat_byte(byte), None, None);
        }
        ledger.mark_broadcast_accepted(6, B256::repeat_byte(3));
        ledger
    }

    #[test]
    fn a_rewind_retires_the_records_at_and_above_its_nonce() {
        let ledger = ledger_with_4_5_6();
        assert!(ledger.rewind_and_retire(5, || true));
        assert_eq!(
            ledger.lowest_unresolved_at_or_above(0).map(|s| s.nonce),
            Some(4)
        );
        assert_eq!(ledger.lowest_unresolved_at_or_above(5), None);
    }

    #[test]
    fn no_rewind_retires_nothing() {
        let ledger = ledger_with_4_5_6();
        assert!(!ledger.rewind_and_retire(5, || false));
        assert_eq!(
            ledger.lowest_unresolved_at_or_above(5).map(|s| s.nonce),
            Some(5)
        );
    }

    #[test]
    fn a_retired_nonce_signed_again_is_a_new_attempt() {
        let ledger = ledger_with_4_5_6();
        assert!(ledger.rewind_and_retire(5, || true));
        ledger.record_signed(5, B256::repeat_byte(2), None, None);
        ledger.mark_handed(5);
        assert_eq!(ledger.highest_handed_unresolved(), Some(5));
    }
}
