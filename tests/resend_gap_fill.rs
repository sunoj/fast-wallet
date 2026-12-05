//! resend_signed above a released gap: the copy is a send, so like every send it fills the gap
//! below it beside the broadcast. The resent nonce itself keeps its state.
//! Deps: loopback JSON-RPC in support/ (chain nonce fixed at NONCE).

#[allow(dead_code)]
#[path = "support/gap.rs"]
mod gap;
#[allow(dead_code)]
#[path = "support/presigned_rpc.rs"]
mod rpc;

use fast_wallet::ResendOutcome;
use gap::{assert_fill, stranded_request};
use rpc::{decode_1559, request, send, wallet, Reply, Rpc, NONCE};
use std::time::Duration;

const MAX_AGE: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_resend_above_a_released_gap_fills_the_gap_beside_it() {
    let mut rpc = Rpc::start().await;
    let wallet = wallet(&rpc, vec![]);
    let held = wallet.sign(request()).unwrap();
    let above = wallet.sign(stranded_request()).unwrap();
    let sending = send(&wallet, &above, false);
    assert!(rpc.next_send().await.send(Reply::Accept).is_ok());
    sending.await.unwrap().unwrap();
    wallet.release_nonce(held.nonce());

    let copy = tokio::spawn({
        let (wallet, above) = (wallet.clone(), above.clone());
        async move { wallet.resend_signed(&above, MAX_AGE).await }
    });
    let (first, second) = (rpc.next_sent().await, rpc.next_sent().await);
    let (fill, resent) = if decode_1559(&first.raw).nonce == NONCE {
        (first, second)
    } else {
        (second, first)
    };
    assert_fill(&wallet, &fill.raw, NONCE);
    assert_eq!(decode_1559(&resent.raw).nonce, NONCE + 1);
    assert!(fill.reply.send(Reply::Accept).is_ok());
    assert!(resent.reply.send(Reply::Accept).is_ok());

    match copy.await.unwrap().unwrap() {
        ResendOutcome::Sent(result) => assert_eq!(result.tx_hash, format!("{}", above.hash())),
        ResendOutcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
    assert_eq!(wallet.effective_next_nonce(), NONCE + 2);
}
