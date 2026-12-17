//! Broadcast of signed bytes at a nonce the wallet may have handed to another transaction.
//! Exports FastWallet::send_replacement, which never recycles or releases the nonce.

use super::FastWallet;
use crate::error::WalletResult;
use crate::transaction::Transaction;
use alloy::primitives::B256;

impl FastWallet {
    /// Broadcast a transaction signed at a nonce the wallet did not allocate for it, such as a
    /// replacement from [`sign_with_nonce`](Self::sign_with_nonce) at the account's next nonce.
    ///
    /// Like [`send_signed`](Self::send_signed), it records the bytes in the in-flight ledger,
    /// fills released gaps beside the broadcast (see [`send_signed`](Self::send_signed)), marks an accepted
    /// send, and resyncs the tracker on a nonce-too-low or nonce-too-high error. Unlike it, no
    /// error recycles the nonce or marks it released, a definitive rejection included: the
    /// rejection covers these bytes only, and another transaction at the nonce may still mine.
    /// Releasing the nonce stays with the caller.
    pub async fn send_replacement(&self, tx: &Transaction) -> WalletResult<B256> {
        self.record_broadcast_candidate(tx);
        let result = self.broadcast_signed_hash(tx).await;
        match &result {
            Ok(tx_hash) => self
                .inflight_nonces
                .mark_broadcast_accepted(tx.nonce(), *tx_hash),
            Err(error) => self.recover_nonce_error(error).await,
        }
        result
    }
}
