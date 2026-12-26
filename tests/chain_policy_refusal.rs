// A sequencer's chain-policy refusal of a send recycles the nonce, bare or relayed by an RPC proxy.
// Drives send_signed against loopback JSON-RPC servers; depends on tokio and serde_json.
use alloy::primitives::{Address, Bytes, U256};
use fast_wallet::wallet::FastWalletBuilder;
use fast_wallet::{FastWallet, Transaction};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const REFUSAL: &str = "Transaction rejected by chain policy";

/// The error object a sequencer or a forwarding node returns.
fn bare() -> Value {
    json!({"code": -32000, "message": REFUSAL})
}

/// The same refusal as an RPC proxy returns it: its own envelope sits in `data`.
fn proxied() -> Value {
    json!({
        "code": -32000,
        "message": REFUSAL,
        "data": {
            "code": "ErrUpstreamsExhausted",
            "message": "all upstream attempts failed (1 upstream server errors)",
            "details": {"networkId": "evm:1", "upstreams": 1},
            "cause": [{
                "code": "ErrUpstreamRequest",
                "message": "failed to make request to upstream",
                "cause": {"code": "ErrEndpointServerSideException", "message": "an internal error on remote endpoint"}
            }]
        }
    })
}

/// Answers every request on every connection with `error`.
async fn refusing_server(error: Value) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let body = json!({"jsonrpc": "2.0", "id": 1, "error": error}).to_string();
            tokio::spawn(async move {
                let mut buf = [0u8; 8192];
                let _ = stream.read(&mut buf).await;
                let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close";
                let answer = format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                let _ = stream.write_all(answer.as_bytes()).await;
            });
        }
    });
    url
}

fn sign(wallet: &FastWallet) -> Transaction {
    let (fee, tip) = (U256::from(1_000_000_000u64), U256::ZERO);
    wallet
        .sign_eip1559(
            Address::repeat_byte(1),
            U256::ZERO,
            Bytes::new(),
            21_000,
            fee,
            tip,
        )
        .unwrap()
}

/// Sends once through `errors` (primary first) and returns (definitive, next signed nonce).
async fn send_refused_by(errors: Vec<Value>) -> (bool, u64) {
    let mut urls = Vec::new();
    for error in errors {
        urls.push(refusing_server(error).await);
    }
    let primary = urls.remove(0);
    let wallet = FastWalletBuilder::new(KEY, &primary)
        .chain_id(1)
        .broadcast_rpcs(urls)
        .build_with_nonce(0)
        .unwrap();
    let error = wallet.send_signed(&sign(&wallet)).await.unwrap_err();
    (error.is_definitive_rejection(), sign(&wallet).nonce())
}

#[tokio::test]
async fn a_refusal_from_one_endpoint_recycles_the_nonce() {
    assert_eq!(send_refused_by(vec![bare()]).await, (true, 0));
    assert_eq!(send_refused_by(vec![proxied()]).await, (true, 0));
}

#[tokio::test]
async fn a_refusal_from_every_endpoint_recycles_the_nonce() {
    assert_eq!(send_refused_by(vec![bare(), proxied()]).await, (true, 0));
}

#[tokio::test]
async fn a_refusal_beside_an_ambiguous_endpoint_keeps_the_nonce() {
    let ambiguous = json!({"code": -32603, "message": "bad gateway"});
    assert_eq!(
        send_refused_by(vec![proxied(), ambiguous]).await,
        (false, 1)
    );
}
