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
use std::time::Duration;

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

/// A held preheat dropped below a sent nonce leaves its ledger record `Signed`;
/// the fill at that nonce is a new attempt whose age starts at the fill.
#[tokio::test]
async fn a_dropped_signed_preheat_below_a_sent_nonce_is_filled_as_a_new_attempt() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let ctx = wallet.preheat(false).await.unwrap();
    wallet.sign_with_preheat(&ctx, request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(ctx);

    let filling = fill(&wallet);
    let sent = rpc.next_sent().await;
    assert_fill(&wallet, &sent.raw, NONCE);
    assert!(sent.reply.send(Reply::Accept).is_ok());
    assert_eq!(filling.await.unwrap().unwrap().len(), 1);

    let entry = wallet.lowest_unresolved_inflight(NONCE).unwrap();
    assert_eq!(entry.nonce, NONCE);
    assert!(
        entry.age < Duration::from_millis(300),
        "inherited the dropped attempt's age: {entry:?}"
    );
}

/// A presigned nonce broadcast outside the wallet counts as sent once it is
/// marked broadcasting, so a gap released below it is reported and filled.
#[tokio::test]
async fn a_nonce_marked_broadcasting_counts_as_sent() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let below = wallet.preheat(false).await.unwrap();
    wallet.sign_with_preheat(&below, request()).unwrap();
    let above = wallet.preheat(false).await.unwrap();
    wallet
        .sign_with_preheat(&above, stranded_request())
        .unwrap();
    wallet.mark_preheat_broadcasting(&above).unwrap();
    wallet.release_preheat(&below);

    assert!(wallet.nonce_health_check().await.unwrap().stalled);
    let filling = fill(&wallet);
    let sent = rpc.next_sent().await;
    let decoded = assert_fill(&wallet, &sent.raw, NONCE);
    assert_eq!(decoded.tip, U256::from(STRANDED_TIP));
    assert!(sent.reply.send(Reply::Accept).is_ok());
    assert_eq!(filling.await.unwrap().unwrap().len(), 1);
}

/// Records marked sent before a rewind are dead by the rewind's proof: a gap
/// released after it, below a nonce held but never sent, is not filled.
#[tokio::test]
async fn a_rewind_retires_the_records_marked_sent_above_it() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    for _ in 0..2 {
        let ctx = wallet.preheat(false).await.unwrap();
        wallet.sign_with_preheat(&ctx, request()).unwrap();
        wallet.mark_preheat_broadcasting(&ctx).unwrap();
    }
    assert!(wallet.recover_stalled(NONCE));

    let below = wallet.preheat(false).await.unwrap();
    let held = wallet.preheat(false).await.unwrap();
    wallet.release_preheat(&below);
    assert_eq!(wallet.effective_next_nonce(), NONCE);

    assert!(!wallet.nonce_health_check().await.unwrap().stalled);
    assert!(fill(&wallet).await.unwrap().unwrap().is_empty());
    rpc.assert_no_send().await;
    drop(held);
}

/// A nonce signed and sent again after a rewind is a new attempt, even with
/// byte-identical bytes: a gap released below it is filled.
#[tokio::test]
async fn a_nonce_sent_again_after_a_rewind_counts_as_sent() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let first = wallet.preheat(false).await.unwrap();
    wallet.sign_with_preheat(&first, request()).unwrap();
    wallet.mark_preheat_broadcasting(&first).unwrap();
    let second = wallet.preheat(false).await.unwrap();
    let dead = wallet
        .sign_with_preheat(&second, stranded_request())
        .unwrap();
    wallet.mark_preheat_broadcasting(&second).unwrap();
    assert!(wallet.recover_stalled(NONCE));

    let below = wallet.preheat(false).await.unwrap();
    let above = wallet.preheat(false).await.unwrap();
    let again = wallet
        .sign_with_preheat(&above, stranded_request())
        .unwrap();
    assert_eq!(again.hash(), dead.hash());
    wallet.mark_preheat_broadcasting(&above).unwrap();
    let sending = send(&wallet, &again, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    wallet.commit_preheat(&above);
    wallet.release_preheat(&below);

    assert!(wallet.nonce_health_check().await.unwrap().stalled);
    let filling = fill(&wallet);
    let sent = rpc.next_sent().await;
    assert_fill(&wallet, &sent.raw, NONCE);
    assert!(sent.reply.send(Reply::Accept).is_ok());
    assert_eq!(filling.await.unwrap().unwrap().len(), 1);
}
