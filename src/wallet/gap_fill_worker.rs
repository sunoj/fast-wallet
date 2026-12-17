//! Background worker that runs the nonce-gap fill off the send path, so a send returns when
//! its own broadcast ends. Opt-in: a spawned fill needs an owned wallet, and sends take `&self`.
//! Deps: tokio `Notify`; the bounded fill in gap_fill.rs.

use super::FastWallet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Wake signal and liveness of the worker [`FastWallet::start_background_gap_fill`] spawns.
#[derive(Default)]
pub(super) struct GapFillWorker {
    wake: Arc<Notify>,
    running: Arc<AtomicBool>,
}

impl GapFillWorker {
    /// Wakes the worker. False when none runs: the caller fills in place.
    pub(super) fn wake(&self) -> bool {
        if !self.running.load(Ordering::Acquire) {
            return false;
        }
        self.wake.notify_one();
        // A worker that stopped after the first check never takes this wake.
        self.running.load(Ordering::Acquire)
    }
}

impl Drop for GapFillWorker {
    /// The wallet is gone: wake the worker so it sees that and ends.
    fn drop(&mut self) {
        self.wake.notify_one();
    }
}

/// Clears `running` when the worker's task ends: aborted, panicked, or its wallet dropped.
struct Running(Arc<AtomicBool>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl FastWallet {
    /// Start a task that fills released nonce gaps (see
    /// [`fill_nonce_gaps`](Self::fill_nonce_gaps)) off the send path. While it runs:
    /// - every send method wakes it beside its broadcast, and again after a definitive
    ///   rejection, and returns when its own broadcast ends instead of after the fill;
    /// - [`release_nonce`](Self::release_nonce), [`release_preheat`](Self::release_preheat)
    ///   and [`cancel_preheat`](Self::cancel_preheat) wake it, so a gap they leave below a
    ///   sent nonce is filled without a further call.
    ///
    /// Each pass is bounded by the broadcast send timeout, like the fill beside a send. A pass
    /// that fills its per-call maximum is followed at once by another, and wakes that arrive
    /// during a pass run one more pass. A fill that is refused or times out leaves its gap to
    /// the next wake, the next reservation, or
    /// [`replace_stalled_nonce`](Self::replace_stalled_nonce); the worker never retries on its own.
    /// Without a worker, or once it stops, each send fills beside its broadcast and returns
    /// after that fill.
    ///
    /// Returns `None` when a worker already runs. The task holds the wallet weakly and ends
    /// when the wallet is dropped; abort the handle to stop it sooner. A wake the worker took
    /// just before an abort is lost: its gap waits for the next send or release, which fill in
    /// place once the worker has stopped.
    pub fn start_background_gap_fill(self: &Arc<Self>) -> Option<JoinHandle<()>> {
        let worker = &self.gap_fill_worker;
        if worker.running.swap(true, Ordering::AcqRel) {
            return None;
        }
        let running = Running(Arc::clone(&worker.running));
        let wake = Arc::clone(&worker.wake);
        let wallet = Arc::downgrade(self);
        Some(tokio::spawn(async move {
            let _running = running;
            loop {
                wake.notified().await;
                let Some(wallet) = wallet.upgrade() else {
                    return;
                };
                while wallet.fill_gaps_bounded().await {}
            }
        }))
    }
}
