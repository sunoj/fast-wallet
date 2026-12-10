//! The self-transfers the wallet signs itself (a stall cancel at a stranded head, a
//! fill of a released gap at the head, a gap fill) take their gas limit from
//! `eth_estimateGas` padded by 25%, so a chain that meters L1 data in L2 gas accepts
//! them. A failed, hung or absurd estimate never blocks the self-transfer.
//! Deps: loopback JSON-RPC in support/ (chain nonce fixed at NONCE).

#[allow(dead_code)]
#[path = "support/gap.rs"]
mod gap;
#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use fast_wallet::{FastWallet, ReplaceOutcome};
use gap::released_below_sent;
use rpc::{decode_1559, Estimate, Reply, Rpc, Sent, NONCE};
use std::sync::Arc;
use std::time::Duration;

/// Gas of a 0-value self-transfer on a chain whose L1 data component is 259 gas.
const REQUIRED: u64 = 21_259;
/// REQUIRED padded by 25%, rounded up.
const PADDED: u64 = 26_574;

/// Answers a send the way that chain does, refusing a limit below REQUIRED, and
/// returns the limit it was given.
fn answer_like_the_chain(sent: Sent) -> u64 {
    let gas = decode_1559(&sent.raw).gas_limit;
    let reply = if gas < REQUIRED {
        Reply::Error("intrinsic gas too low")
    } else {
        Reply::Accept
    };
    assert!(sent.reply.send(reply).is_ok());
    gas
}

fn replace_head(
    wallet: &Arc<FastWallet>,
) -> tokio::task::JoinHandle<fast_wallet::WalletResult<ReplaceOutcome>> {
    let wallet = wallet.clone();
    tokio::spawn(async move { wallet.replace_stalled_nonce(NONCE, 0).await })
}

/// The gas limit of the fill `replace_stalled_nonce` sends at a released gap at the head.
async fn gap_at_head_fill_gas(estimate: Estimate, within: Duration) -> (u64, ReplaceOutcome) {
    let mut rpc = Rpc::start_with_estimate(estimate).await;
    let wallet = released_below_sent(&mut rpc).await;
    let replacing = replace_head(&wallet);
    let sent = rpc.next_sent_within(within).await;
    let gas = decode_1559(&sent.raw).gas_limit;
    assert!(sent.reply.send(Reply::Accept).is_ok());
    (gas, replacing.await.unwrap().unwrap())
}

#[tokio::test]
async fn a_gap_at_the_head_is_filled_with_the_padded_estimate() {
    let mut rpc = Rpc::start_with_estimate(Estimate::Gas(REQUIRED)).await;
    let wallet = released_below_sent(&mut rpc).await;

    let replacing = replace_head(&wallet);
    let gas = answer_like_the_chain(rpc.next_sent().await);

    assert_eq!(gas, PADDED);
    let outcome = replacing.await.unwrap().unwrap();
    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { nonce: NONCE, .. }),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_gap_fill_uses_the_padded_estimate() {
    let mut rpc = Rpc::start_with_estimate(Estimate::Gas(REQUIRED)).await;
    let wallet = released_below_sent(&mut rpc).await;

    let filling = tokio::spawn({
        let wallet = wallet.clone();
        async move { wallet.fill_nonce_gaps().await }
    });
    let gas = answer_like_the_chain(rpc.next_sent().await);

    assert_eq!(gas, PADDED);
    assert_eq!(filling.await.unwrap().unwrap().len(), 1);
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}

#[tokio::test]
async fn a_failed_estimate_falls_back_to_21000() {
    let (gas, outcome) = gap_at_head_fill_gas(Estimate::Error, Duration::from_secs(3)).await;

    assert_eq!(gas, 21_000);
    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { .. }),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_hung_estimate_falls_back_to_21000_after_its_bound() {
    let started = std::time::Instant::now();
    let (gas, outcome) = gap_at_head_fill_gas(Estimate::Hang, Duration::from_secs(8)).await;

    assert_eq!(gas, 21_000);
    assert!(started.elapsed() < Duration::from_secs(6), "bounded at 3 s");
    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { .. }),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn an_absurd_estimate_is_capped() {
    let (gas, _) = gap_at_head_fill_gas(Estimate::Gas(u64::MAX / 2), Duration::from_secs(3)).await;

    assert_eq!(gas, 500_000);
}

/// A stranded in-flight tx at the head is cancelled with the padded estimate.
#[cfg(feature = "test-util")]
#[tokio::test]
async fn a_stall_cancel_at_a_stranded_head_uses_the_padded_estimate() {
    let mut rpc = Rpc::start_with_estimate(Estimate::Gas(REQUIRED)).await;
    let wallet = rpc::wallet(&rpc, vec![]);
    let stranded = wallet.sign(rpc::request()).unwrap();
    assert_eq!(stranded.nonce(), NONCE);
    let sending = rpc::send(&wallet, &stranded, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    wallet.advance_ledger_clock(Duration::from_secs(31));

    let replacing = replace_head(&wallet);
    let gas = answer_like_the_chain(rpc.next_sent().await);

    assert_eq!(gas, PADDED);
    let outcome = replacing.await.unwrap().unwrap();
    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { nonce: NONCE, .. }),
        "{outcome:?}"
    );
}
