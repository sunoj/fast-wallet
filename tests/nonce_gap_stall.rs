//! A nonce released below one already sent: the health check reports the stall,
//! the stall-replace fills the gap, and the send methods fill it beside a send.
//! Deps: loopback JSON-RPC in support/ (chain nonce fixed at NONCE).

#[allow(dead_code)]
#[path = "support/gap.rs"]
mod gap;
#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use alloy::primitives::U256;
use fast_wallet::ReplaceOutcome;
use gap::{assert_fill, released_below_sent, stranded_request, STRANDED_MAX_FEE, STRANDED_TIP};
use rpc::{decode_1559, request, send, wallet, Reply, Rpc, Sent, DEFINITIVE, NONCE};

/// Splits two sends into (the fill at NONCE, the other one).
fn fill_first(first: Sent, second: Sent) -> (Sent, Sent) {
    if decode_1559(&first.raw).nonce == NONCE {
        (first, second)
    } else {
        (second, first)
    }
}

#[tokio::test]
async fn health_reports_a_released_gap_below_a_sent_nonce_as_stalled() {
    let mut rpc = Rpc::start().await;
    let wallet = released_below_sent(&mut rpc).await;

    let health = wallet.nonce_health_check().await.unwrap();

    assert_eq!(
        (health.chain_next, health.effective_next, health.gap_count),
        (NONCE, NONCE, 1)
    );
    assert!(health.stalled, "{health:?}");
}

#[tokio::test]
async fn a_held_presign_above_a_released_gap_is_neither_a_stall_nor_a_candidate() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let _held_above = wallet.sign(stranded_request()).unwrap();
    wallet.release_nonce(held.nonce());

    assert!(!wallet.nonce_health_check().await.unwrap().stalled);
    let outcome = wallet.replace_stalled_nonce(NONCE, 0).await.unwrap();

    assert_eq!(outcome, ReplaceOutcome::NoCandidate);
    rpc.assert_no_send().await;
    assert_eq!(
        wallet.effective_next_nonce(),
        NONCE,
        "the gap is back for the next reservation"
    );
}

#[tokio::test]
async fn replace_stalled_nonce_fills_a_released_gap_at_the_head() {
    let mut rpc = Rpc::start().await;
    let wallet = released_below_sent(&mut rpc).await;

    let replacing = tokio::spawn({
        let wallet = wallet.clone();
        async move { wallet.replace_stalled_nonce(NONCE, 0).await }
    });
    let sent = rpc.next_sent().await;
    let fill = assert_fill(&wallet, &sent.raw, NONCE);
    assert!(
        fill.tip > U256::from(STRANDED_TIP),
        "bumps over the stranded tip: {fill:?}"
    );
    assert!(fill.max_fee >= U256::from(STRANDED_MAX_FEE), "{fill:?}");
    assert!(sent.reply.send(Reply::Accept).is_ok());
    let outcome = replacing.await.unwrap().unwrap();

    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { nonce: NONCE, .. }),
        "{outcome:?}"
    );
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
    assert!(!wallet.nonce_health_check().await.unwrap().stalled);
}

#[tokio::test]
async fn a_send_above_a_released_gap_fills_the_gap_beside_it() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    wallet.release_nonce(held.nonce());
    rpc.assert_no_send().await;

    let sending = send(&wallet, &above, false);
    let (fill, sent) = fill_first(rpc.next_sent().await, rpc.next_sent().await);
    let decoded = assert_fill(&wallet, &fill.raw, NONCE);
    assert_eq!(
        decoded.tip,
        U256::from(STRANDED_TIP),
        "bids what queues behind it"
    );
    assert_eq!(decoded.max_fee, U256::from(STRANDED_MAX_FEE));
    assert_eq!(decode_1559(&sent.raw).nonce, NONCE + 1);
    assert!(fill.reply.send(Reply::Accept).is_ok());
    assert!(sent.reply.send(Reply::Accept).is_ok());

    sending.await.unwrap().unwrap();
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}

#[tokio::test]
async fn a_preheated_send_above_a_released_gap_fills_the_gap_beside_it() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let ctx = wallet.preheat(false).await.unwrap();
    wallet.release_nonce(held.nonce());

    let sending = tokio::spawn({
        let wallet = wallet.clone();
        async move {
            wallet
                .send_with_preheat_detailed(&ctx, stranded_request())
                .await
                .map(|_| ())
        }
    });
    let (fill, sent) = fill_first(rpc.next_sent().await, rpc.next_sent().await);
    assert_fill(&wallet, &fill.raw, NONCE);
    assert_eq!(decode_1559(&sent.raw).nonce, NONCE + 1);
    assert!(fill.reply.send(Reply::Accept).is_ok());
    assert!(sent.reply.send(Reply::Accept).is_ok());

    sending.await.unwrap().unwrap();
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}

/// How the nonce below the sent one goes out and is definitively rejected.
#[derive(Clone, Copy)]
enum RejectedSend {
    Signed,
    SignedDetailed,
    Preheated,
}

/// NONCE + 1 is sent and accepted; NONCE then goes out by `path` and is
/// definitively rejected. The gap it leaves is filled before the send returns.
async fn rejection_below_a_sent_nonce_is_filled(path: RejectedSend) {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let (below, ctx) = match path {
        RejectedSend::Preheated => (None, Some(wallet.preheat(false).await.unwrap())),
        _ => (Some(wallet.sign(request()).unwrap()), None),
    };
    let above = wallet.sign(stranded_request()).unwrap();
    assert_eq!(above.nonce(), NONCE + 1);
    let sending_above = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending_above.await.unwrap().unwrap();

    let sending_below = match (path, below, ctx) {
        (RejectedSend::Preheated, None, Some(ctx)) => tokio::spawn({
            let wallet = wallet.clone();
            async move { wallet.send_with_preheat(&ctx, request()).await.map(|_| ()) }
        }),
        (_, Some(below), None) => send(
            &wallet,
            &below,
            matches!(path, RejectedSend::SignedDetailed),
        ),
        _ => unreachable!(),
    };
    assert!(rpc.next_send().await.send(Reply::Error(DEFINITIVE)).is_ok());
    let fill = rpc.next_sent().await;
    assert_fill(&wallet, &fill.raw, NONCE);
    assert!(fill.reply.send(Reply::Accept).is_ok());

    let error = sending_below.await.unwrap().unwrap_err();
    assert!(error.is_definitive_rejection(), "{error}");
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}

#[tokio::test]
async fn a_definitive_rejection_below_a_sent_nonce_is_filled() {
    rejection_below_a_sent_nonce_is_filled(RejectedSend::Signed).await;
}

#[tokio::test]
async fn a_definitive_detailed_rejection_below_a_sent_nonce_is_filled() {
    rejection_below_a_sent_nonce_is_filled(RejectedSend::SignedDetailed).await;
}

#[tokio::test]
async fn a_definitive_preheated_rejection_below_a_sent_nonce_is_filled() {
    rejection_below_a_sent_nonce_is_filled(RejectedSend::Preheated).await;
}

/// A held preheat dropped below a sent nonce: the tracker holds a gap, but the
/// ledger still reads `Signed` at that nonce.
#[tokio::test]
async fn a_dropped_signed_preheat_below_a_sent_nonce_is_replaced_at_the_head() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let ctx = wallet.preheat(false).await.unwrap();
    let held = wallet.sign_with_preheat(&ctx, request()).unwrap();
    assert_eq!(held.nonce(), NONCE);
    let above = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    drop(ctx);

    assert!(wallet.nonce_health_check().await.unwrap().stalled);
    let replacing = tokio::spawn({
        let wallet = wallet.clone();
        async move { wallet.replace_stalled_nonce(NONCE, 0).await }
    });
    let sent = rpc.next_sent().await;
    assert_fill(&wallet, &sent.raw, NONCE);
    assert!(sent.reply.send(Reply::Accept).is_ok());

    let outcome = replacing.await.unwrap().unwrap();
    assert!(
        matches!(outcome, ReplaceOutcome::Cancelled { nonce: NONCE, .. }),
        "{outcome:?}"
    );
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}
