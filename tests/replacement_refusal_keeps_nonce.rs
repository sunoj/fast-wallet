//! A definitively refused `send_replacement` keeps a nonce another transaction owns.
//! Uses loopback JSON-RPC broadcasts; a `send_signed` first broadcast is covered elsewhere.

#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use alloy::primitives::U256;
use fast_wallet::FastWalletBuilder;
use rpc::{request, send, Reply, Rpc, KEY};
use std::sync::Arc;

#[tokio::test]
async fn a_refused_replacement_keeps_the_nonce() {
    let mut first = Rpc::start().await;
    let mut second = Rpc::start().await;
    let wallet = Arc::new(
        FastWalletBuilder::new(KEY, &first.url)
            .chain_id(1)
            .broadcast_rpcs_exclusive(vec![first.url.clone(), second.url.clone()])
            .build_with_nonce(0)
            .unwrap(),
    );

    let original = wallet.sign(request()).unwrap();
    assert_eq!(original.nonce(), 0);
    let sending = send(&wallet, &original, false);
    assert!(first.next_send().await.send(Reply::Accept).is_ok());
    assert!(second.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();

    // A private replacement at the same nonce, signed without the allocator.
    let replacement = wallet
        .sign_with_nonce(
            request()
                .max_fee_per_gas(U256::from(200u64))
                .max_priority_fee_per_gas(U256::from(20u64)),
            0,
        )
        .unwrap();
    let sending = tokio::spawn({
        let wallet = wallet.clone();
        async move { wallet.send_replacement(&replacement).await }
    });
    assert!(first.next_send().await.send(Reply::Revert).is_ok());
    assert!(second.next_send().await.send(Reply::Revert).is_ok());
    let error = sending.await.unwrap().unwrap_err();
    assert!(error.is_definitive_rejection());

    // The original may still mine, so nonce 0 stays allocated and unresolved.
    assert_eq!(wallet.inflight_count(), 1);
    assert_eq!(wallet.sign(request()).unwrap().nonce(), 1);
}
