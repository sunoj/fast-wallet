//! Fills released nonce gaps that sit below a nonce already handed to an RPC.
//! Such a gap blocks every later nonce of the sender in the node's queue; the fill
//! is a 0-value self-transfer at the gap. Deps: tracker gap claims, in-flight ledger.

use super::{compute_cancel_fees, is_definitive_precheck_rejection, FastWallet, ReplaceOutcome};
use crate::error::WalletResult;
use crate::nonce::ReservedNonce;
use crate::transaction::{TransactionRequest, RBF_MIN_BUMP_BPS};
use alloy::primitives::{B256, U256};

/// Gaps filled per call. One is the usual case: a release raced one send.
const MAX_FILLS_PER_CALL: usize = 4;
const SELF_TRANSFER_GAS: u64 = 21_000;

/// EIP-1559 fees of a gap fill.
#[derive(Clone, Copy, Debug)]
struct FillFees {
    tip: U256,
    max_fee: U256,
}

/// True when the chain's next nonce is a released local gap and a nonce above
/// it went to an RPC: that nonce cannot be included until the gap is used.
pub(super) fn gap_stalled(
    gap_count: u64,
    effective_next: u64,
    chain_next: u64,
    handed_above: bool,
) -> bool {
    gap_count > 0 && effective_next == chain_next && handed_above
}

impl FastWallet {
    /// Fill each released nonce gap that sits below a nonce already handed to an
    /// RPC, with a 0-value 21k-gas EIP-1559 self-transfer at the gap.
    ///
    /// A released nonce (`release_nonce`, `release_preheat`, `cancel_preheat`, a
    /// dropped held reservation, a definitive broadcast rejection) becomes a gap
    /// that only the next reservation reuses. A nonce above it that is already in
    /// a pool is not included before the gap is used. Call this after such a
    /// release; the wallet's own send methods call it beside every broadcast and
    /// after a definitive rejection.
    ///
    /// A fill bids the fees of the lowest sent nonce above its gap, so it is not
    /// the slower transaction in the queue; for a legacy transaction above it,
    /// the network's fees. "Sent" means broadcast through the wallet's send
    /// methods or acknowledged with `commit_preheat`.
    ///
    /// Returns the hashes of accepted fills, at most four per call. Without a
    /// released gap below a sent nonce it returns at once, with no RPC request.
    /// A definitively rejected fill returns its nonce to the gap set; any other
    /// broadcast error leaves the fill in flight for chain reconciliation, so
    /// [`replace_stalled_nonce`](Self::replace_stalled_nonce) can replace it.
    /// The first error is returned; fills accepted before it stay in flight.
    pub async fn fill_nonce_gaps(&self) -> WalletResult<Vec<B256>> {
        let mut filled = Vec::new();
        for _ in 0..MAX_FILLS_PER_CALL {
            if self.nonce_manager.gap_count() == 0 {
                break;
            }
            let Some(upper) = self.inflight_nonces.highest_handed_unresolved() else {
                break;
            };
            let Some(mut claim) = self.nonce_manager.reserve_gap_in(0..upper) else {
                break;
            };
            let fees = match self.stranded_fill_fees(claim.nonce()).await {
                Ok(Some(fees)) => fees,
                Ok(None) => {
                    claim.release();
                    break;
                }
                Err(error) => {
                    claim.release();
                    return Err(error);
                }
            };
            filled.push(self.broadcast_gap_fill(claim, fees).await?);
        }
        Ok(filled)
    }

    /// [`fill_nonce_gaps`](Self::fill_nonce_gaps) beside a send, bounded by the
    /// broadcast send timeout. Its errors are logged and never reach the send.
    pub(super) async fn fill_gaps_beside_send(&self) {
        if self.nonce_manager.gap_count() == 0 {
            return;
        }
        let bound = self.config.broadcast_send_timeout;
        match tokio::time::timeout(bound, self.fill_nonce_gaps()).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(%error, "nonce gap fill failed; the gap waits for the next reservation");
            }
            Err(_) => tracing::warn!("nonce gap fill timed out; the fill is left to chain sync"),
        }
    }

    /// The stall-replace step when `chain_next` is a released gap. The claim keeps
    /// any reservation from handing the gap out while the fill is in flight.
    /// `None` when `chain_next` is not a released gap.
    pub(super) async fn replace_gap_at_head(
        &self,
        chain_next: u64,
        tip_bump_bps: u32,
    ) -> WalletResult<Option<ReplaceOutcome>> {
        let Some(end) = chain_next.checked_add(1) else {
            return Ok(None);
        };
        let Some(mut claim) = self.nonce_manager.reserve_gap_in(chain_next..end) else {
            return Ok(None);
        };
        let Some(stranded) = self
            .inflight_nonces
            .lowest_handed_unresolved_above(chain_next)
        else {
            claim.release();
            return Ok(Some(ReplaceOutcome::NoCandidate));
        };
        let (network_tip, network_gas) =
            match tokio::try_join!(self.get_priority_fee(), self.get_gas_price()) {
                Ok(fees) => fees,
                Err(error) => {
                    claim.release();
                    return Err(error);
                }
            };
        let (tip, max_fee) = compute_cancel_fees(
            network_tip,
            network_gas,
            stranded.max_priority_seen,
            stranded.max_fee_seen,
            tip_bump_bps.max(RBF_MIN_BUMP_BPS),
        );
        let tx_hash = self
            .broadcast_gap_fill(claim, FillFees { tip, max_fee })
            .await?;
        *self.last_stall_replace.lock() = Some((chain_next, self.inflight_nonces.ledger_now()));
        Ok(Some(ReplaceOutcome::Cancelled {
            nonce: chain_next,
            tx_hash,
        }))
    }

    /// Fees of the lowest sent nonce above `gap`; `None` when nothing above it was sent.
    async fn stranded_fill_fees(&self, gap: u64) -> WalletResult<Option<FillFees>> {
        let Some(stranded) = self.inflight_nonces.lowest_handed_unresolved_above(gap) else {
            return Ok(None);
        };
        if let (Some(tip), Some(max_fee)) = (stranded.max_priority_seen, stranded.max_fee_seen) {
            let max_fee = max_fee.max(tip);
            return Ok(Some(FillFees { tip, max_fee }));
        }
        let (tip, gas) = tokio::try_join!(self.get_priority_fee(), self.get_gas_price())?;
        let max_fee = gas.saturating_add(gas).saturating_add(tip);
        Ok(Some(FillFees { tip, max_fee }))
    }

    /// Sign and broadcast the self-transfer at a claimed gap.
    async fn broadcast_gap_fill(
        &self,
        mut claim: ReservedNonce,
        fees: FillFees,
    ) -> WalletResult<B256> {
        let nonce = claim.nonce();
        let mut request = TransactionRequest::new()
            .to(self.address())
            .value(U256::ZERO)
            .gas_limit(SELF_TRANSFER_GAS)
            .max_priority_fee_per_gas(fees.tip)
            .max_fee_per_gas(fees.max_fee);
        request.nonce = nonce;
        request.chain_id = self.config.chain_id;
        let tx = match request.build_and_sign(&self.signer) {
            Ok(tx) => tx,
            Err(error) => {
                claim.release();
                return Err(error);
            }
        };
        let tx_hash = tx.hash();
        claim.mark_broadcasting();
        // The claim proves the previous attempt at this nonce ended, even when it
        // left its record `Signed` (a held reservation dropped): the fill is a new
        // attempt and its age starts now.
        self.inflight_nonces.mark_released(nonce, "gap_claimed");
        self.inflight_nonces
            .record_signed(nonce, tx_hash, Some(fees.max_fee), Some(fees.tip));
        self.inflight_nonces.mark_handed(nonce);

        let hex_tx = tx.to_hex();
        let result = if let Some(batch_client) = &self.batch_client {
            batch_client.broadcast_transaction(&hex_tx).await
        } else {
            self.rpc_client.send_raw_transaction(&hex_tx).await
        };
        match result {
            Ok(_) => {
                claim.commit();
                self.inflight_nonces.mark_broadcast_accepted(nonce, tx_hash);
                tracing::warn!(nonce, %tx_hash, tip_wei = %fees.tip,
                    "filled a released nonce gap below a sent nonce with a self-transfer");
                Ok(tx_hash)
            }
            Err(error) => {
                if is_definitive_precheck_rejection(&error) && claim.release_rejected_broadcast() {
                    self.inflight_nonces
                        .mark_released(nonce, "gap_fill_rejected");
                } else {
                    self.recover_nonce_error(&error).await;
                }
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::gap_stalled;

    #[test]
    fn a_gap_at_the_chain_head_stalls_only_a_sent_nonce_above_it() {
        assert!(gap_stalled(1, 42, 42, true));
        assert!(
            !gap_stalled(1, 42, 42, false),
            "a held presign above sits in no pool"
        );
        assert!(
            !gap_stalled(0, 42, 42, true),
            "no gap: the head is a fresh nonce"
        );
        assert!(!gap_stalled(1, 43, 42, true), "the gap is above the head");
    }
}
