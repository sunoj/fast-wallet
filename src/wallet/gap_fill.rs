//! Fills released nonce gaps that sit below a nonce already handed to an RPC.
//! Such a gap blocks every later nonce of the sender in the node's queue; the fill
//! is a 0-value self-transfer at the gap. Deps: tracker gap claims, in-flight ledger.

use super::{compute_cancel_fees, is_definitive_precheck_rejection, FastWallet, ReplaceOutcome};
use crate::error::WalletResult;
use crate::nonce::ReservedNonce;
use crate::transaction::{TransactionRequest, RBF_MIN_BUMP_BPS};
use alloy::primitives::{B256, U256};
use std::time::Duration;

/// Gaps filled per call. One is the usual case: a release raced one send.
const MAX_FILLS_PER_CALL: usize = 4;
/// Intrinsic gas of a 0-value transfer; the floor of a self-transfer's gas limit.
const SELF_TRANSFER_GAS: u64 = 21_000;
/// Ceiling of a self-transfer's gas limit; a larger estimate is clamped to it.
const SELF_TRANSFER_GAS_CAP: u64 = 500_000;
/// Bound on the self-transfer `eth_estimateGas` read.
const SELF_TRANSFER_ESTIMATE_TIMEOUT: Duration = Duration::from_secs(3);

/// Gas limit of a self-transfer from an `eth_estimateGas` answer: 25% above it,
/// rounded up, within `[21_000, 500_000]`. On chains that meter L1 data in L2 gas
/// (Arbitrum and Orbit chains) the estimate includes that component, which moves
/// between blocks; a limit of exactly 21,000 is refused with `intrinsic gas too low`
/// whenever the component is above zero.
pub(super) fn padded_self_transfer_gas(estimate: u64) -> u64 {
    estimate
        .saturating_mul(5)
        .div_ceil(4)
        .clamp(SELF_TRANSFER_GAS, SELF_TRANSFER_GAS_CAP)
}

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
    /// RPC, with a 0-value EIP-1559 self-transfer at the gap. Its gas limit comes
    /// from [`self_transfer_gas_limit`](Self::self_transfer_gas_limit), read once per
    /// call and only when a gap is claimed.
    ///
    /// A released nonce (`release_nonce`, `release_preheat`, `cancel_preheat`, a
    /// dropped held reservation, a definitive broadcast rejection) becomes a gap
    /// that only the next reservation reuses. A nonce above it that is already in
    /// a pool is not included before the gap is used. Call this after such a
    /// release; the wallet's own send methods call it beside every broadcast and
    /// after a definitive rejection. The
    /// [`start_background_gap_fill`](Self::start_background_gap_fill) worker runs it
    /// off the send path, and after the releases above other than a dropped reservation.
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
        let mut gas_limit = None;
        for _ in 0..MAX_FILLS_PER_CALL {
            if self.nonce_manager.gap_count() == 0 {
                break;
            }
            let Some(upper) = self.inflight_nonces.highest_handed_unresolved() else {
                break;
            };
            let Some(mut claim) = self.claim_gap_allocation(0..upper) else {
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
            let gas = match gas_limit {
                Some(gas) => gas,
                None => *gas_limit.insert(self.self_transfer_gas_limit().await),
            };
            filled.push(self.broadcast_gap_fill(claim, fees, gas).await?);
        }
        Ok(filled)
    }

    /// [`fill_nonce_gaps`](Self::fill_nonce_gaps) for a send: a wake of the background
    /// worker when one runs, else [`fill_gaps_bounded`](Self::fill_gaps_bounded) here.
    pub(super) async fn fill_gaps_beside_send(&self) {
        if self.nonce_manager.gap_count() == 0 || self.gap_fill_worker.wake() {
            return;
        }
        self.fill_gaps_bounded().await;
    }

    /// [`fill_nonce_gaps`](Self::fill_nonce_gaps) bounded by the broadcast send timeout.
    /// Its errors are logged and never reach a send. True when the call filled its
    /// per-call maximum, so more gaps may be waiting.
    pub(super) async fn fill_gaps_bounded(&self) -> bool {
        if self.nonce_manager.gap_count() == 0 {
            return false;
        }
        let bound = self.config.broadcast_send_timeout;
        match tokio::time::timeout(bound, self.fill_nonce_gaps()).await {
            Ok(Ok(filled)) => filled.len() == MAX_FILLS_PER_CALL,
            Ok(Err(error)) => {
                tracing::warn!(%error, "nonce gap fill failed; the gap waits for the next reservation");
                false
            }
            Err(_) => {
                tracing::warn!("nonce gap fill timed out; the fill is left to chain sync");
                false
            }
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
        let Some(mut claim) = self.claim_gap_allocation(chain_next..end) else {
            return Ok(None);
        };
        let Some(stranded) = self
            .inflight_nonces
            .lowest_handed_unresolved_above(chain_next)
        else {
            claim.release();
            return Ok(Some(ReplaceOutcome::NoCandidate));
        };
        let (fees, gas_limit) = tokio::join!(
            async { tokio::try_join!(self.get_priority_fee(), self.get_gas_price()) },
            self.self_transfer_gas_limit(),
        );
        let (network_tip, network_gas) = match fees {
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
            .broadcast_gap_fill(claim, FillFees { tip, max_fee }, gas_limit)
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

    /// Gas limit of a 0-value self-transfer from this wallet:
    /// [`padded_self_transfer_gas`] of `eth_estimateGas` on the primary RPC, or
    /// 21,000 when the estimate fails or takes longer than 3 seconds.
    pub(super) async fn self_transfer_gas_limit(&self) -> u64 {
        let address = self.address();
        let estimate = self
            .rpc_client
            .estimate_gas(address, Some(address), Some(U256::ZERO), None);
        match tokio::time::timeout(SELF_TRANSFER_ESTIMATE_TIMEOUT, estimate).await {
            Ok(Ok(estimate)) => padded_self_transfer_gas(estimate),
            Ok(Err(error)) => {
                tracing::warn!(%error, "self-transfer gas estimate failed; using 21000");
                SELF_TRANSFER_GAS
            }
            Err(_) => {
                tracing::warn!("self-transfer gas estimate timed out; using 21000");
                SELF_TRANSFER_GAS
            }
        }
    }

    /// Sign and broadcast the self-transfer at a claimed gap.
    async fn broadcast_gap_fill(
        &self,
        mut claim: ReservedNonce,
        fees: FillFees,
        gas_limit: u64,
    ) -> WalletResult<B256> {
        let nonce = claim.nonce();
        let mut request = TransactionRequest::new()
            .to(self.address())
            .value(U256::ZERO)
            .gas_limit(gas_limit)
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
        // The fill is a new attempt at this nonce, even when the previous one left
        // its record `Signed` (a held reservation dropped): its age starts now.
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
                tracing::warn!(nonce, %tx_hash, tip_wei = %fees.tip, gas_limit,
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
    use super::{gap_stalled, padded_self_transfer_gas};

    #[test]
    fn a_self_transfer_limit_pads_the_estimate_within_its_floor_and_cap() {
        assert_eq!(padded_self_transfer_gas(0), 21_000, "floor");
        assert_eq!(padded_self_transfer_gas(1), 21_000, "floor");
        assert_eq!(padded_self_transfer_gas(21_000), 26_250);
        assert_eq!(padded_self_transfer_gas(21_259), 26_574, "rounded up");
        assert_eq!(padded_self_transfer_gas(34_213), 42_767, "rounded up");
        assert_eq!(padded_self_transfer_gas(400_000), 500_000, "cap");
        assert_eq!(padded_self_transfer_gas(u64::MAX), 500_000, "no overflow");
    }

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
