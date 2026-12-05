//! FastWallet::fill_nonce_gaps: fills a released gap below a sent nonce at the
//! sent nonce's fees, does nothing without one, and returns a rejected fill's gap.
//! Deps: loopback JSON-RPC in support/ (chain nonce fixed at NONCE).

#[allow(dead_code)]
#[path = "support/gap.rs"]
mod gap;
#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use alloy::primitives::{keccak256, U256};
use fast_wallet::TransactionRequest;
use gap::{assert_fill, released_below_sent, stranded_request, STRANDED_MAX_FEE, STRANDED_TIP};
use rpc::{request, send, wallet, Reply, Rpc, DEFINITIVE, NONCE};
use std::sync::Arc;

fn fill(
    wallet: &Arc<fast_wallet::FastWallet>,
) -> tokio::task::JoinHandle<fast_wallet::WalletResult<Vec<alloy::primitives::B256>>> {
    let wallet = wallet.clone();
    tokio::spawn(async move { wallet.fill_nonce_gaps().await })
}

#[tokio::test]
async fn a_release_below_a_sent_nonce_is_filled_at_the_sent_fees() {
    let mut rpc = Rpc::start().await;
    let wallet = released_below_sent(&mut rpc).await;

    let filling = fill(&wallet);
    let sent = rpc.next_sent().await;
    let decoded = assert_fill(&wallet, &sent.raw, NONCE);
    assert_eq!(
        decoded.tip,
        U256::from(STRANDED_TIP),
        "bids what queues behind it"
    );
    assert_eq!(decoded.max_fee, U256::from(STRANDED_MAX_FEE));
    let raw = hex::decode(sent.raw.strip_prefix("0x").unwrap()).unwrap();
    assert!(sent.reply.send(Reply::Accept).is_ok());

    assert_eq!(filling.await.unwrap().unwrap(), vec![keccak256(raw)]);
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
    assert!(!wallet.nonce_health_check().await.unwrap().stalled);
}

#[tokio::test]
async fn without_a_sent_nonce_above_a_gap_there_is_nothing_to_fill() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let _held_above = wallet.sign(stranded_request()).unwrap();
    wallet.release_nonce(held.nonce());

    assert!(wallet.fill_nonce_gaps().await.unwrap().is_empty());
    rpc.assert_no_send().await;
    assert_eq!(wallet.effective_next_nonce(), NONCE);
}

#[tokio::test]
async fn a_rejected_fill_returns_the_gap() {
    let mut rpc = Rpc::start().await;
    let wallet = released_below_sent(&mut rpc).await;

    let filling = fill(&wallet);
    assert!(rpc.next_send().await.send(Reply::Error(DEFINITIVE)).is_ok());

    let error = filling.await.unwrap().unwrap_err();
    assert!(error.is_definitive_rejection(), "{error}");
    assert_eq!(wallet.effective_next_nonce(), NONCE);
    let health = wallet.nonce_health_check().await.unwrap();
    assert_eq!(health.gap_count, 1);
    assert!(health.stalled, "{health:?}");
}

#[tokio::test]
async fn a_legacy_send_above_a_gap_prices_the_fill_from_the_network() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let legacy = TransactionRequest::new()
        .to(alloy::primitives::Address::repeat_byte(9))
        .gas_limit(50_000)
        .gas_price(U256::from(50u64));
    let above = wallet.sign(legacy).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    wallet.release_nonce(held.nonce());

    let filling = fill(&wallet);
    let sent = rpc.next_sent().await;
    let decoded = assert_fill(&wallet, &sent.raw, NONCE);
    // The loopback RPC answers 1 wei for both the gas price and the priority fee.
    assert_eq!(
        (decoded.tip, decoded.max_fee),
        (U256::from(1u64), U256::from(3u64))
    );
    assert!(sent.reply.send(Reply::Accept).is_ok());
    assert_eq!(filling.await.unwrap().unwrap().len(), 1);
}
