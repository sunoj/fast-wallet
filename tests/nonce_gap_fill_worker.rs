//! FastWallet::start_background_gap_fill: while the worker runs, a send returns when its own
//! broadcast ends and the worker fills the gap below it, and a release wakes the fill.
//! Deps: loopback JSON-RPC in support/ (chain nonce fixed at NONCE).

#[allow(dead_code)]
#[path = "support/gap.rs"]
mod gap;
#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use alloy::primitives::keccak256;
use fast_wallet::{FastWallet, WalletError};
use gap::{assert_fill, stranded_request};
use rpc::{decode_1559, request, send, wallet, Estimate, Reply, Rpc, Sent, DEFINITIVE, NONCE};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

/// Well inside the default broadcast send timeout that bounds a fill run beside a send.
const PROMPT: Duration = Duration::from_secs(1);

/// Signs NONCE and NONCE + 1, releases NONCE, then starts sending NONCE + 1.
fn send_above_a_released_gap(wallet: &Arc<FastWallet>) -> JoinHandle<Result<(), WalletError>> {
    let held = wallet.sign(request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    assert_eq!((held.nonce(), above.nonce()), (NONCE, NONCE + 1));
    wallet.release_nonce(held.nonce());
    send(wallet, &above, false)
}

/// The send at NONCE + 1 and the fill at NONCE, whichever reaches the RPC first.
async fn stranded_and_fill(rpc: &mut Rpc) -> (Sent, Sent) {
    let (first, second) = (rpc.next_sent().await, rpc.next_sent().await);
    if decode_1559(&first.raw).nonce == NONCE {
        (second, first)
    } else {
        (first, second)
    }
}

/// Accepts `fill` and waits until the wallet records it as an accepted broadcast at NONCE.
async fn accept_fill(wallet: &FastWallet, fill: Sent) {
    assert_fill(wallet, &fill.raw, NONCE);
    let hash = keccak256(hex::decode(fill.raw.strip_prefix("0x").unwrap()).unwrap());
    assert!(fill.reply.send(Reply::Accept).is_ok());
    for _ in 0..100 {
        let entry = wallet.lowest_unresolved_inflight(NONCE).unwrap();
        if entry.tx_hashes.contains(&hash) && entry.accepted_broadcasts > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "fill not recorded: {:?}",
        wallet.lowest_unresolved_inflight(NONCE)
    );
}

#[tokio::test]
async fn a_send_returns_while_the_worker_fills_the_gap_below_it() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let sending = send_above_a_released_gap(&wallet);

    let (stranded, fill) = stranded_and_fill(&mut rpc).await;
    assert!(stranded.reply.send(Reply::Accept).is_ok());
    tokio::time::timeout(PROMPT, sending)
        .await
        .expect("the send waited for the fill")
        .unwrap()
        .unwrap();
    accept_fill(&wallet, fill).await;
}

#[tokio::test]
async fn a_definitive_rejection_returns_while_the_worker_fills_its_gap() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let low = wallet.sign(request()).unwrap();
    let high = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &high, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();

    let rejected = send(&wallet, &low, true);
    assert!(rpc.next_send().await.send(Reply::Error(DEFINITIVE)).is_ok());
    let error = tokio::time::timeout(PROMPT, rejected)
        .await
        .expect("the rejection waited for the fill");
    let error = error.unwrap().unwrap_err();
    assert!(error.is_definitive_rejection(), "{error}");
    accept_fill(&wallet, rpc.next_sent().await).await;
}

#[tokio::test]
async fn the_worker_fills_a_release_below_a_sent_nonce() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let held = wallet.sign(request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    rpc.assert_no_send().await;

    wallet.release_nonce(held.nonce());
    accept_fill(&wallet, rpc.next_sent().await).await;
}

#[tokio::test]
async fn the_worker_fills_a_released_preheat_below_a_sent_nonce() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let ctx = wallet.preheat(false).await.unwrap();
    wallet.sign_with_preheat(&ctx, request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();

    wallet.release_preheat(&ctx);
    accept_fill(&wallet, rpc.next_sent().await).await;
}

#[tokio::test]
async fn a_dropped_send_leaves_the_workers_fill_running() {
    let mut rpc = Rpc::start_with_estimate(Estimate::Hang).await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let sending = send_above_a_released_gap(&wallet);
    let stranded = rpc.next_sent().await;
    assert_eq!(decode_1559(&stranded.raw).nonce, NONCE + 1);
    sending.abort();

    // The estimate hangs; the fill goes out at 21,000 gas once its 3 s bound passes.
    accept_fill(&wallet, rpc.next_sent_within(Duration::from_secs(5)).await).await;
}

#[tokio::test]
async fn a_stopped_worker_leaves_the_fill_beside_the_send() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let worker = wallet.start_background_gap_fill().unwrap();
    assert!(
        wallet.start_background_gap_fill().is_none(),
        "one worker per wallet"
    );
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());

    let sending = send_above_a_released_gap(&wallet);
    let (stranded, fill) = stranded_and_fill(&mut rpc).await;
    assert!(stranded.reply.send(Reply::Accept).is_ok());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "without a worker the send returns after its fill"
    );
    accept_fill(&wallet, fill).await;
    sending.await.unwrap().unwrap();
    assert!(
        wallet.start_background_gap_fill().is_some(),
        "a stopped worker starts again"
    );
}

#[tokio::test]
async fn the_worker_ends_when_its_wallet_is_dropped() {
    let rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let worker = wallet.start_background_gap_fill().unwrap();
    drop(wallet);
    tokio::time::timeout(PROMPT, worker)
        .await
        .expect("worker outlived its wallet")
        .unwrap();
}

#[tokio::test]
async fn the_worker_fills_a_release_burst_beyond_one_pass() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let _worker = wallet.start_background_gap_fill().unwrap();
    let held: Vec<_> = (0..9).map(|_| wallet.sign(request()).unwrap()).collect();
    let above = wallet.sign(stranded_request()).unwrap();
    assert_eq!(above.nonce(), NONCE + 9);
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();

    // Nine wakes in a row collapse into one or two; one pass fills at most four gaps.
    for tx in &held {
        wallet.release_nonce(tx.nonce());
    }
    for nonce in NONCE..NONCE + 9 {
        let fill = rpc.next_sent().await;
        assert_eq!(decode_1559(&fill.raw).nonce, nonce);
        assert!(fill.reply.send(Reply::Accept).is_ok());
    }
    rpc.assert_no_send().await;
    let health = wallet.nonce_health_check().await.unwrap();
    assert_eq!(health.gap_count, 0, "{health:?}");
}
