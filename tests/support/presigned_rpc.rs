//! Controlled loopback JSON-RPC for presigned rejection regressions.
//! Sends wait for a test-provided response to exercise single and batch outcomes.
//! Exports RPC, wallet, request, and send helpers using synthetic fixtures.

use alloy::primitives::{keccak256, Address, U256};
use alloy::rlp::{Decodable, Header};
use fast_wallet::{FastWallet, FastWalletBuilder, Transaction, TransactionRequest, WalletError};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub const NONCE: u64 = 42;
pub const KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
pub const DEFINITIVE: &str = "insufficient funds for gas * price + value";
pub const AMBIGUOUS: &str = "replacement transaction underpriced";

pub enum Reply {
    Error(&'static str),
    Revert,
    Disconnect,
    Accept,
}

/// How `eth_estimateGas` answers; without one it answers `0x1` like any other read.
#[derive(Clone, Copy)]
pub enum Estimate {
    Gas(u64),
    Error,
    Hang,
}

/// One `eth_sendRawTransaction`: its raw transaction and the reply the test gives.
pub struct Sent {
    pub raw: String,
    pub reply: oneshot::Sender<Reply>,
}

pub struct Rpc {
    pub url: String,
    calls: mpsc::UnboundedReceiver<Sent>,
    task: JoinHandle<()>,
}

impl Rpc {
    pub async fn start() -> Self {
        Self::start_with(None).await
    }

    /// An RPC whose `eth_estimateGas` answers `estimate`.
    pub async fn start_with_estimate(estimate: Estimate) -> Self {
        Self::start_with(Some(estimate)).await
    }

    async fn start_with(estimate: Option<Estimate>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (sender, calls) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, sender.clone(), estimate));
            }
        });
        Self { url, calls, task }
    }

    pub async fn next_send(&mut self) -> oneshot::Sender<Reply> {
        self.next_sent().await.reply
    }

    pub async fn next_sent(&mut self) -> Sent {
        self.next_sent_within(Duration::from_secs(3)).await
    }

    pub async fn next_sent_within(&mut self, deadline: Duration) -> Sent {
        tokio::time::timeout(deadline, self.calls.recv())
            .await
            .expect("RPC send deadline")
            .expect("RPC send")
    }

    /// No `eth_sendRawTransaction` arrives within 100 ms.
    pub async fn assert_no_send(&mut self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            self.calls.try_recv().is_err(),
            "unexpected eth_sendRawTransaction"
        );
    }
}

impl Drop for Rpc {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(stream: TcpStream, sends: mpsc::UnboundedSender<Sent>, estimate: Option<Estimate>) {
    let mut stream = BufReader::new(stream);
    let Some(request) = read_request(&mut stream).await else {
        return;
    };
    let id = request["id"].clone();
    let body = match request["method"].as_str().unwrap() {
        "eth_sendRawTransaction" => {
            let (sender, receiver) = oneshot::channel();
            let raw = request["params"][0]
                .as_str()
                .unwrap_or_default()
                .to_string();
            if sends.send(Sent { raw, reply: sender }).is_err() {
                return;
            }
            match receiver.await {
                Ok(Reply::Error(message)) => serde_json::json!({"jsonrpc":"2.0", "id":id,
                    "error":{"code":-32000, "message":message}}),
                Ok(Reply::Revert) => serde_json::json!({"jsonrpc":"2.0", "id":id,
                    "error":{"code":3, "message":"execution reverted", "data":"0x08c379a0…"}}),
                Ok(Reply::Accept) => {
                    let raw = request["params"][0].as_str().unwrap();
                    serde_json::json!({"jsonrpc":"2.0", "id":id,
                        "result":format!("{}", keccak256(hex::decode(&raw[2..]).unwrap()))})
                }
                _ => return,
            }
        }
        "eth_getTransactionCount" => serde_json::json!({"jsonrpc":"2.0", "id":id,
            "result":format!("0x{:x}", NONCE)}),
        "eth_getTransactionByHash" => serde_json::json!({"jsonrpc":"2.0", "id":id, "result":null}),
        "eth_estimateGas" if estimate.is_some() => match estimate {
            Some(Estimate::Gas(gas)) => {
                serde_json::json!({"jsonrpc":"2.0", "id":id, "result":format!("0x{gas:x}")})
            }
            Some(Estimate::Hang) => return std::future::pending().await,
            _ => serde_json::json!({"jsonrpc":"2.0", "id":id,
                "error":{"code":-32000, "message":"estimate unavailable"}}),
        },
        _ => serde_json::json!({"jsonrpc":"2.0", "id":id, "result":"0x1"}),
    }
    .to_string();
    let reply = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    let _ = stream.get_mut().write_all(reply.as_bytes()).await;
}

async fn read_request(stream: &mut BufReader<TcpStream>) -> Option<serde_json::Value> {
    let mut length = 0;
    loop {
        let mut line = String::new();
        if stream.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().ok()?;
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.ok()?;
    serde_json::from_slice(&body).ok()
}

pub fn wallet(rpc: &Rpc, batch: Vec<String>) -> Arc<FastWallet> {
    let mut builder = FastWalletBuilder::new(KEY, &rpc.url).chain_id(1);
    if !batch.is_empty() {
        builder = builder.broadcast_rpcs_exclusive(batch);
    }
    Arc::new(builder.build_with_nonce(NONCE).unwrap())
}

pub fn request() -> TransactionRequest {
    TransactionRequest::new()
        .to(Address::repeat_byte(7))
        .gas_limit(21_000)
        .max_fee_per_gas(U256::from(100u64))
        .max_priority_fee_per_gas(U256::from(10u64))
}

pub fn send(
    wallet: &Arc<FastWallet>,
    tx: &Transaction,
    detailed: bool,
) -> JoinHandle<Result<(), WalletError>> {
    let (wallet, tx) = (wallet.clone(), tx.clone());
    tokio::spawn(async move {
        if detailed {
            wallet.send_signed_detailed(&tx, 0.0).await.map(|_| ())
        } else {
            wallet.send_signed(&tx).await.map(|_| ())
        }
    })
}

/// Fields of a raw EIP-1559 transaction.
#[derive(Debug)]
pub struct Decoded1559 {
    pub nonce: u64,
    pub tip: U256,
    pub max_fee: U256,
    pub gas_limit: u64,
    pub to: Address,
    pub value: U256,
}

/// Decode `0x02 || rlp([chainId, nonce, tip, maxFee, gas, to, value, ...])`.
pub fn decode_1559(raw: &str) -> Decoded1559 {
    let bytes = hex::decode(raw.strip_prefix("0x").unwrap()).unwrap();
    assert_eq!(bytes[0], 0x02, "not an EIP-1559 transaction");
    let mut buf: &[u8] = &bytes[1..];
    assert!(Header::decode(&mut buf).unwrap().list);
    let _chain_id = u64::decode(&mut buf).unwrap();
    Decoded1559 {
        nonce: u64::decode(&mut buf).unwrap(),
        tip: U256::decode(&mut buf).unwrap(),
        max_fee: U256::decode(&mut buf).unwrap(),
        gas_limit: u64::decode(&mut buf).unwrap(),
        to: Address::decode(&mut buf).unwrap(),
        value: U256::decode(&mut buf).unwrap(),
    }
}
