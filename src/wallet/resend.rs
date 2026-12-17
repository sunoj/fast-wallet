//! Re-send of a transaction's exact signed bytes, gated on the nonce allocator and the ledger.
//! Exports ResendOutcome and FastWallet::resend_signed, plus the three hand-out helpers that start
//! a nonce's allocation in the ledger. resend_signed never changes the state of the resent nonce.

use super::FastWallet;
use crate::error::WalletResult;
use crate::inflight::ResendRefusal;
use crate::nonce::ReservedNonce;
use crate::rpc::SendResult;
use crate::transaction::Transaction;
use std::ops::Range;
use std::time::Duration;

/// What `FastWallet::resend_signed` did.
#[derive(Debug, Clone)]
pub enum ResendOutcome {
    /// At least one endpoint accepted the copy.
    Sent(SendResult),
    /// The ledger gate refused; nothing was sent.
    Refused(ResendRefusal),
}

impl FastWallet {
    /// Broadcast `tx`'s exact signed bytes again, for a send whose first copy may have been
    /// dropped from a sequencer queue. Identical bytes carry one hash, so at most one copy is
    /// included.
    ///
    /// Refused without a network call unless the ledger holds `tx`'s nonce, unresolved, with
    /// this hash, every unresolved nonce at or below it is younger than `max_age`, and the
    /// wallet's allocator still holds the nonce as handed out. Pick `max_age` so a copy and its
    /// send timeout end before the caller's stall recovery may rewind or cancel by unresolved
    /// age. Only hashes signed since the wallet last handed the nonce out qualify, so a
    /// released, dropped or rewound nonce never carries its previous owner's bytes, before or
    /// after it is handed out again. Bytes signed at a nonce the wallet never handed out, as
    /// `sign_alternatives` does, are refused.
    /// Unlike `send_signed`, no outcome changes the resent nonce's state: recycling the nonce of
    /// a rejected copy would hand out a nonce whose first copy may still be queued. An accepted
    /// copy is recorded as a rebroadcast only if its record is still the one it was cleared on.
    /// Like every send, the copy fills a released gap below a sent nonce beside its broadcast,
    /// through the [`start_background_gap_fill`](Self::start_background_gap_fill) worker when one runs.
    pub async fn resend_signed(
        &self,
        tx: &Transaction,
        max_age: Duration,
    ) -> WalletResult<ResendOutcome> {
        if let Err(refusal) = self
            .inflight_nonces
            .resend_eligible(tx.nonce(), tx.hash(), max_age)
        {
            return Ok(ResendOutcome::Refused(refusal));
        }
        if !self.nonce_manager.is_allocated(tx.nonce()) {
            return Ok(ResendOutcome::Refused(ResendRefusal::NotAllocated));
        }
        let result = self.broadcast_signed_result(tx, 0.0).await?;
        self.inflight_nonces
            .mark_resend_accepted(tx.nonce(), tx.hash());
        Ok(ResendOutcome::Sent(result))
    }

    /// Hand out the next nonce. Every automatic hand-out goes through here,
    /// `reserve_allocation` or `claim_gap_allocation`, so the ledger retires hashes signed
    /// under the nonce's last allocation.
    pub(super) fn allocate_nonce(&self) -> u64 {
        let nonce = self.nonce_manager.get_nonce();
        self.inflight_nonces.start_allocation(nonce);
        nonce
    }

    /// Reserve the next nonce; see `allocate_nonce`.
    pub(super) fn reserve_allocation(&self) -> ReservedNonce {
        let reservation = self.nonce_manager.reserve();
        self.inflight_nonces.start_allocation(reservation.nonce());
        reservation
    }

    /// Claim the lowest released gap in `range` for a gap fill; see `allocate_nonce`. The
    /// claim retires the previous owner's hashes before the fill reads its fees, so those
    /// bytes cannot be re-sent against the fill.
    pub(super) fn claim_gap_allocation(&self, range: Range<u64>) -> Option<ReservedNonce> {
        let claim = self.nonce_manager.reserve_gap_in(range)?;
        self.inflight_nonces.start_allocation(claim.nonce());
        Some(claim)
    }
}

#[cfg(test)]
mod tests {
    use crate::inflight::ResendRefusal;
    use crate::transaction::TransactionRequest;
    use crate::FastWalletBuilder;
    use alloy::primitives::{Address, U256};
    use std::time::Duration;

    const KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

    fn request() -> TransactionRequest {
        TransactionRequest::new()
            .to(Address::repeat_byte(1))
            .gas_limit(21_000)
            .max_fee_per_gas(U256::from(100u64))
            .max_priority_fee_per_gas(U256::from(1u64))
    }

    #[test]
    fn a_gap_claim_retires_the_bytes_of_the_released_owner() {
        let wallet = FastWalletBuilder::new(KEY, "http://localhost:8545")
            .chain_id(1)
            .build_with_nonce(42)
            .unwrap();
        let mut held = wallet.reserve_nonce();
        let stale = wallet.sign_with_nonce(request(), held.nonce()).unwrap();
        let above = wallet.reserve_nonce();
        let sent = wallet.sign_with_nonce(request(), above.nonce()).unwrap();
        wallet.inflight_nonces.mark_handed(sent.nonce());
        assert!(held.release(), "42 sits below 43, so it becomes a gap");

        let claim = wallet.claim_gap_allocation(42..43).expect("gap 42");

        assert_eq!(claim.nonce(), 42);
        assert!(
            wallet.nonce_manager.is_allocated(42),
            "claimed for the fill"
        );
        assert_eq!(
            wallet
                .inflight_nonces
                .resend_eligible(42, stale.hash(), Duration::from_secs(30)),
            Err(ResendRefusal::UnknownHash),
            "the released owner's bytes must not race the fill"
        );
        drop(above);
    }
}
