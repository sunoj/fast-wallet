//! Shared setup for released-gap tests: a nonce released below one already sent.
//! The chain nonce of the loopback RPC is fixed at NONCE.
//! Deps: support/presigned_rpc.rs, mounted as `crate::rpc`.

use crate::rpc::{decode_1559, request, send, wallet, Decoded1559, Reply, Rpc, NONCE};
use alloy::primitives::{Address, U256};
use fast_wallet::{FastWallet, TransactionRequest};
use std::sync::Arc;

pub const STRANDED_TIP: u64 = 30;
pub const STRANDED_MAX_FEE: u64 = 300;

/// The send that a gap below it would strand.
pub fn stranded_request() -> TransactionRequest {
    TransactionRequest::new()
        .to(Address::repeat_byte(9))
        .gas_limit(50_000)
        .max_fee_per_gas(U256::from(STRANDED_MAX_FEE))
        .max_priority_fee_per_gas(U256::from(STRANDED_TIP))
}

/// Signs NONCE and holds it, sends NONCE + 1, then releases NONCE.
pub async fn released_below_sent(rpc: &mut Rpc) -> Arc<FastWallet> {
    let wallet = wallet(rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    assert_eq!((held.nonce(), above.nonce()), (NONCE, NONCE + 1));
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    wallet.release_nonce(held.nonce());
    wallet
}

/// `raw` is a 0-value self-transfer at `nonce` with the 21,000 gas floor (the
/// loopback RPC answers `eth_estimateGas` with `0x1` unless told otherwise).
pub fn assert_fill(wallet: &FastWallet, raw: &str, nonce: u64) -> Decoded1559 {
    let fill = decode_1559(raw);
    assert_eq!(fill.nonce, nonce, "{fill:?}");
    assert_eq!(fill.to, wallet.address());
    assert_eq!(fill.value, U256::ZERO);
    assert_eq!(fill.gas_limit, 21_000);
    fill
}
