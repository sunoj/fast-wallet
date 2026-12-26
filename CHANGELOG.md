# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Started at 0.2.1; earlier releases are recorded only in git tags and commit messages.

## [0.3.6] - 2026-12-26

### Added

- `WalletError::is_chain_policy_refusal` reports whether an endpoint relayed the sequencer's
  `Transaction rejected by chain policy` answer.

### Fixed

- `Transaction rejected by chain policy`, the answer of a sequencer that screens addresses
  (Arbitrum Nitro's transaction filter), was not a definitive rejection, so each refused send
  kept its nonce and the next send waited behind the hole. It now recycles the nonce when
  every endpoint answers definitively. The whole node message must match; the error's `data`
  is ignored, because an RPC proxy puts its own envelope there.

## [0.3.5] - 2026-12-17

### Added

- `FastWallet::start_background_gap_fill()` (on `Arc<FastWallet>`) starts a task that runs the
  nonce-gap fill off the send path. Until now every send method ran `fill_nonce_gaps` beside
  its broadcast and returned only after that fill: up to `broadcast_send_timeout` after its
  own broadcast, and a definitive rejection added a second fill. While the worker runs:
  - a send wakes it beside its broadcast, and again after a definitive rejection, and returns
    when its own broadcast ends;
  - `release_nonce`, `release_preheat` and `cancel_preheat` wake it as well, so a gap they
    leave below a sent nonce is filled without a call to `fill_nonce_gaps`.

  Each pass keeps the `broadcast_send_timeout` bound. A pass that fills its per-call maximum
  of four is followed at once by another. A refused or timed-out fill leaves its gap to the
  next wake, so the worker never retries on its own, and it sends no request while no gap
  sits below a sent nonce. It holds the wallet weakly and ends when the wallet is dropped.
  Aborting it can drop a wake it has already taken; once it has stopped, sends fill beside
  their broadcast as before. Nothing changes for a wallet that does not start the worker.

### Changed

- The manifest no longer sets `repository` or `homepage`, and the README's dependency
  examples use a path to a checkout of this repository.

## [0.3.4] - 2026-12-10

### Fixed

- The self-transfers the wallet signs on its own carried a fixed 21,000 gas limit: the
  cancel `replace_stalled_nonce` sends at a stranded head, the fill it sends at a released
  gap at the head, and each fill of `fill_nonce_gaps`. On chains that charge L1 data as L2
  gas (Arbitrum and other Nitro chains) a 0-value transfer needs more than 21,000 gas
  whenever that component is non-zero, and every endpoint refused these transactions with
  `intrinsic gas too low`. Their gas limit is now `eth_estimateGas` for the self-transfer
  on the primary RPC, padded by 25% and kept within 21,000 and 500,000. The read is bounded
  at 3 seconds; when it fails or times out the limit is 21,000, as before.
  `replace_stalled_nonce` runs it beside its fee reads. `fill_nonce_gaps` runs it after the
  fill's fees, at most once per call and only after it has claimed a gap, so a call without
  a gap still makes no RPC request. The fill that runs beside a send shares
  `broadcast_send_timeout` between the estimate and its broadcast, so a slow estimate leaves
  less time for that broadcast.

## [0.3.3] - 2026-12-05

### Added

- `FastWallet::resend_signed(tx, max_age)` broadcasts a transaction's exact signed bytes
  again, for a send whose first copy may have been dropped from a sequencer queue. It
  returns `ResendOutcome::Sent` or `ResendOutcome::Refused(ResendRefusal)`; no outcome
  changes the resent nonce's state. Like every send, it runs `fill_nonce_gaps` beside its
  broadcast. It refuses without a network call unless the in-flight ledger holds the nonce
  unresolved with this hash signed since the nonce was last handed out, every unresolved
  nonce at or below it is younger than `max_age`, and the allocator still holds the nonce
  as handed out (`NotTracked`, `Resolved`, `UnknownHash`, `TooOld`, `NotAllocated`). Every
  hand-out (signing with an automatic nonce, `reserve_nonce`, `preheat`, `preheat_batch`,
  the lazy reservation of `sign_with_preheat`, and the gap claims of `fill_nonce_gaps` and
  `replace_stalled_nonce`) retires the hashes signed under the nonce's previous
  allocation. `NonceTracker::is_allocated` and `SingleAddressNonceManager::is_allocated`
  report whether a nonce is handed out.
  Previously released only on the `keep/native-resend-0.2.14` branch.
- `FastWallet::send_replacement(tx)` broadcasts a transaction signed at a nonce the wallet
  did not allocate for it, such as a replacement from `sign_with_nonce` at the account's next
  nonce. It records the bytes, fills gaps beside the broadcast, marks an accepted send and
  resyncs on a nonce-too-low or nonce-too-high error, like `send_signed`. No error recycles
  or releases the nonce, a definitive rejection included, because another transaction at the
  nonce may still mine. `send_signed` keeps recycling a definitively rejected first
  broadcast; a replacement sent through it, refused with `execution reverted` (definitive
  since 0.2.15), released a nonce the in-flight original still owned.

## [0.3.2] - 2026-12-05

### Added

- `FastWallet::fill_nonce_gaps` fills each released nonce gap that sits below a sent nonce
  with a 0-value 21k-gas EIP-1559 self-transfer at the gap. The fill bids the fees of the
  lowest sent nonce above the gap, or the network's fees when that transaction is legacy.
  "Sent" means broadcast through the wallet's send methods or acknowledged with
  `commit_preheat`. Without such a gap the call returns without an RPC request. A
  definitively rejected fill returns its nonce to the gap set; any other broadcast error
  leaves the fill in flight for chain reconciliation. `release_nonce`, `release_preheat`,
  `cancel_preheat` and a dropped held reservation are synchronous, so a caller that
  releases a nonce through one of them calls `fill_nonce_gaps` afterwards.

### Fixed

- A nonce released below a sent nonce stayed a gap that only the next reservation reused,
  and the sent nonce waited behind it in the node's queue. `nonce_health_check` reported
  the sender as healthy (`effective_next == chain_next`), and `replace_stalled_nonce`
  returned `NoCandidate`, since no in-flight entry sat at `chain_next`.
  - `nonce_health_check` reports `stalled` when `chain_next` is a released gap and an
    unresolved sent nonce sits above it. A signed nonce that was never sent does not count.
  - `replace_stalled_nonce` first claims a released gap at `chain_next`, so no reservation
    can hand it out, and broadcasts its cancel there when a sent nonce sits above it.
    Otherwise the gap goes back and the outcome is `NoCandidate`.
  - `send_signed`, `send_signed_detailed`, `send_with_preheat`,
    `send_with_preheat_detailed`, `send_optimistic_with_preheat` and the methods built on
    them run `fill_nonce_gaps` beside each broadcast and again after a definitive
    rejection. Each fill is bounded by `broadcast_send_timeout`, so a definitively rejected
    send can return up to two such bounds after its own broadcast ends; a fill's outcome
    does not change the send's result.
  - `mark_preheat_broadcasting` records the nonce as sent, so a nonce broadcast outside
    the wallet counts for the health check and for fills.
  - A `recover_stalled` rewind marks the in-flight records at and above the rewound nonce
    released, so a rewound attempt no longer counts in `inflight_count`,
    `lowest_unresolved` or as sent for fills.
  - `stalled` can now be true while `gap_count > 0` and `chain_latest == chain_next`.
    `replace_stalled_nonce` clears that state. A `recover_stalled` rewind in that state
    moves the counter below the sent nonce queued in the node, so the wallet hands that
    nonce out again.

## [0.3.1] - 2026-11-14

### Changed

- An `eth_sendRawTransaction` answered with the whole node message "already known" or
  "known transaction" (any case), or "known transaction: <hash>" whose hash is the submitted
  transaction's, is a successful send that returns the locally computed hash of the signed
  bytes. Such answers are keyed by transaction hash, so the endpoint already holds these
  exact bytes. This applies to
  `RpcClient::send_raw_transaction*`, every `BatchRpcClient` endpoint, and every
  `TransactionBroadcaster` endpoint. `FastWallet::send_signed*` therefore returns
  `Ok(tx.hash())` and records the nonce as broadcast instead of returning `BroadcastFailed`.
  A batch returns at the first such answer instead of waiting for a hung endpoint's send
  timeout. Messages that only contain the phrase, such as a revert reason
  ("execution reverted: already known") or "unknown transaction", and errors that carry
  `data`, are still errors. The endpoint's observation is `client_success` and keeps the
  endpoint's `rpc_code`.

### Fixed

- `TransactionBroadcaster` `RaceAll` and `PrivateFirst` (and the public fallback of
  `PrivateFirst`) ran every endpoint's send on the caller's task and dropped the losers when
  the first success returned, so a slower endpoint's request was cancelled mid-flight with
  its connection. Each send now runs on its own task to its end, and the call still returns
  on the first success. A send that completes after the return logs
  `late broadcast endpoint accepted` or `late broadcast endpoint rejected` with its endpoint
  host and redacted error. The sends of a cancelled caller also run to their end, without
  logging their verdicts. A loser costs its endpoint the warmup window only when it ends
  without a whole answer. `BatchRpcClient` already ran its losing sends to their end.

## [0.3.0] - 2026-10-17

### Added

- Endpoint completion observations include HTTP status, integer JSON-RPC code, and a fixed
  cause label, including detached completions. Missing and non-integer RPC codes are
  classified as RPC errors in observations; returned errors remain URL-redacted reqwest
  decode errors because the response envelope requires an integer code.
  Observations contain no response bodies, headers, URLs, or free-form error messages.

### Changed

- `EndpointObservation` is now non-exhaustive and has three additional fields. This breaks
  external struct construction and exhaustive destructuring. Dispatch and first-success
  summaries have no response metadata; completion observations carry the response details.
- Broadcast requests, first-success selection, returned errors, and detached execution retain
  their existing behavior. HTTP status is observed without imposing an HTTP rejection policy.

## [0.2.15] - 2026-10-15

### Changed

- Sends now release their nonce when every broadcast endpoint refuses with
  `execution reverted`, regardless of RPC error code or revert data. Mixed or
  ambiguous outcomes still retain the nonce. Callers that release the nonce
  themselves on a revert refusal must stop: `release` is not idempotent, and a
  second release can hand the nonce out twice.

## [0.2.14] - 2026-10-14

### Added

- `FastWallet::set_endpoint_observer` (and `BatchRpcClient::set_observer`) installs an
  optional, nonblocking `EndpointObserver` that receives one `EndpointObservation` per
  endpoint attempt of a batch broadcast: endpoint index in the deduplicated route list,
  phase, result, UTC start/finish, elapsed time, whether it was the first result, and a
  passive connection-reuse hint. Observations carry no URLs, error bodies or signed bytes.
  The observer can be set once; sends behave as before when none is set.

### Fixed

- The RPC benchmark initialises the RPC transport before its Anvil preflight and requires
  chain 31337 before sending; it still skips when Anvil is absent.

## [0.2.13] - 2026-10-14

### Fixed

- `RpcClient` (and so `BatchRpcClient` and every wallet broadcast) and `TransactionBroadcaster`
  no longer follow HTTP redirects. reqwest's default policy followed up to ten, and a 307/308
  resends the POST body: a send endpoint answering with a redirect forwarded the signed
  transaction to the `Location` URL, outside the configured endpoint set, including an
  exclusive (`broadcast_rpcs_exclusive`) private set. A redirect now surfaces as that
  endpoint's failure. Regression: `tests/redirect_isolation.rs`.

### Removed

- `RpcClient::with_client`. It stored a caller-built `reqwest::Client` unchanged and used it for
  signed sends, so a client with the default redirect policy reopened the leak above. It had no
  callers in this crate.

## [0.2.12] - 2026-10-09

### Fixed

- `RpcClient::wait_for_receipt` (and so `FastWallet::wait_for_confirmation`) no longer ends
  the wait on the first receipt-fetch error. A garbled body, connection reset or HTTP error
  is logged at WARN and polling continues; the last error is returned only after
  `MAX_CONSECUTIVE_RECEIPT_ERRORS` (3) consecutive failures, and any successful poll resets
  the count. The overall timeout still returns `WalletError::Timeout`.

## [0.2.11] - 2026-10-08

### Added

- An opt-in `test-util` feature provides a per-wallet advanceable nonce-ledger clock
  for age-gated recovery tests; normal wallet timing remains unchanged.
- Configurable wallet RPC request timeout, defaulting to 30 seconds.

## [0.2.10] - 2026-10-07

### Added

- `WalletError::is_definitive_rejection()`. `send_signed` and `send_signed_detailed`
  release the nonce exactly when the returned error satisfies it; release recycles only a
  nonce this wallet reserved that is still above the synced nonce. On `false` the reservation
  is retained and the caller settles it with a bounded receipt check plus reconciliation:
  `false` does not mean any endpoint received the bytes (a permit timeout or connect failure
  also returns it). It is the same predicate the send paths use, so callers no longer need to
  infer the outcome from error variants. A variant-only mapping
  misreads a single-endpoint `RpcError` whose text is definitive, and an aggregate
  `BroadcastFailed` whose every verdict is a definitive rejection.

## [0.2.9] - 2026-10-07

### Fixed

- Node fee-floor, intrinsic-gas-too-low, and configured fee-cap pre-check rejections now recycle nonces when every endpoint definitively rejects the transaction.
- `send_signed` and `send_signed_detailed` now recycle the nonce when every endpoint
  definitively rejects the transaction during pre-check. Mixed, ambiguous, transport,
  and timeout errors retain the nonce and use the existing nonce recovery; rejection
  of a `verify_broadcast` rebroadcast also retains it because an earlier send may be live.
- Recycling matches the preheated path's plain release: a nonce sync between send and
  error can make the release stale. The tracker reuses the gap and nonce-too-low recovery
  resyncs. This is narrower than presigned sends' release-on-every-error policy in 0.2.6
  and earlier; it does not add reservation identity checks.
- Recycling assumes a first broadcast of the nonce. A definitively rejected replacement
  at a nonce whose original was accepted would recycle a live nonce; send replacements
  through `replace_stalled_nonce`.

## [0.2.8] - 2026-10-07

### Added

- `examples/h2_idle_probe.rs`: measures whether a pooled connection survives idle gaps
  (reused vs newly dialled, warm vs cold latency) for URLs from arguments or `PROBE_URLS`.

### Changed

- `RpcClient` and `TransactionBroadcaster` pools no longer evict idle connections
  (`pool_idle_timeout(None)`); the unchanged HTTP/2 keep-alive pings (10 s interval,
  20 s timeout, while idle) still drop a connection whose peer stops answering.
- The warmup throttle window runs on tokio's clock and depends on the URL scheme:
  4 minutes for `https://` endpoints (HTTP/2 with keep-alive pings), 60 s as before for
  every other URL (plain `http://` speaks HTTP/1.1, has no pings, and an idle close by
  the server goes unseen). The `https://` window sits below the shortest idle survival
  measured with `examples/h2_idle_probe.rs`: QuickNode closes idle HTTP/2 connections
  between 5 and 10 minutes despite pings (four keyless public RPCs kept them for 30
  minutes); a warmup per `https://` endpoint now runs at most 15 times an hour instead
  of 60. The endpoint's warm state is cleared, so the next warmup probes again, whenever
  a request ends without its whole answer: a transport error, a response body cut short
  after its headers, an `RpcClient` request its caller drops (the caller's own timeout,
  a lost race, a batch send abandoned at its timeout), or a `TransactionBroadcaster`
  send dropped as a `RaceAll` / `PrivateFirst` race loser.
- A wallet holds one `RpcClient` per endpoint URL: a broadcast entry for the primary URL
  reuses the primary's client, a URL repeated in the broadcast list is sent once, and a
  gas RPC URL reuses a matching client. URLs match when they parse to the same request
  target (scheme and host case, default port, empty path). Nothing is trimmed beyond what
  URL parsing itself strips (leading and trailing ASCII spaces and control characters), so
  a URL with a trailing NBSP is a distinct endpoint.
- Deduplication shifts broadcast endpoint indexes and counts: a dropped duplicate no
  longer occupies a slot, so `SendResult::first_success_endpoint_index`,
  `BatchRpcClient::endpoint_count()`, the `batch_count` returned by
  `FastWallet::warmup_connections()` and the entries of `SendResult::per_endpoint_ms`
  count each endpoint once. Callers that map an endpoint index to a label will see later
  indexes shift down by one per removed duplicate.

## [0.2.7] - 2026-09-15

### Added

- Public `endpoint_host` and `redact_urls` helpers and structured per-endpoint broadcast
  verdicts, including next-hop transport classification and error-text parsing.

### Changed

- Merge the 0.1.x maintenance line, including untagged 0.1.45–0.1.47 changes.
- Keep `broadcast_rpcs_exclusive` as the exclusive-send API; maintenance consumers must
  rename `send_rpcs_exclusive`. Empty exclusive lists remain invalid.
- Broadcast results expose endpoint hosts instead of credential-bearing URLs.

### Fixed

- Bound each batch broadcast endpoint to six seconds (configurable), preserve every
  failure verdict, and recycle nonces only when every endpoint definitively rejects.
- Detect aged nonce stalls even at a gap of one and reset ledger age on nonce reuse,
  while retaining the head-cancel freshness guard and authoritative nonce parsing.
- Redact HTTP(S) and WS(S) URLs case-insensitively at RPC error construction.

## [0.2.1] - 2026-07-26

### Changed

- **`reqwest` 0.12 → 0.13, and the ring `CryptoProvider` is now installed by this library.**

  reqwest 0.13 offers only two rustls options and **removed `rustls-tls-webpki-roots`**:

  | feature | provider | roots |
  |---|---|---|
  | `rustls` | `aws-lc-rs` → `aws-lc-sys` (C/asm, **hostile to cross-compilation**) | platform verifier |
  | `rustls-no-provider` | none — the process must install one or `Client::build()` **panics** | platform verifier |

  We take `rustls-no-provider` to stay cross-compile clean (macOS → Linux) and install `ring` in
  the new `tls` module. `ensure_provider()` is `Once`-guarded, idempotent and thread-safe, and is
  called before every client this crate builds: `TransactionBroadcaster::new` and `RpcClient::new`.

  **The library installs it, not the caller**, deliberately: both constructors build a
  `reqwest::Client` internally, so requiring a caller-side install would make this bump panic at
  construction for every existing consumer.

### Breaking

- **Root certificates now come from the OS trust store** (`rustls-platform-verifier`) rather than a
  bundled `webpki-roots` set, because reqwest 0.13 deleted that feature. **Hosts must have a CA
  bundle** (e.g. `ca-certificates`). Verify before deploying — this crate signs and broadcasts
  transactions, so a TLS failure is a missed send.
- **This crate no longer enables a provider-selecting reqwest feature.** A consumer that leaned on
  our old `rustls-tls` (which implied `__rustls-ring`) for *its own* clients must now enable one
  itself or call `fast_wallet::tls::ensure_provider()`.

### Verification

- 125 tests pass, 0 fail.
- Built from a clean clone of the release branch (an earlier commit had omitted `src/tls.rs` —
  `git commit -a` does not stage new files).

### Note for consumers on the 0.1.x line

`smart-router` pins `v0.1.42`. This release sits on top of `v0.2.0`, so adopting it also takes
`v0.1.43` (`broadcast_rpcs_exclusive`) and `v0.2.0` (`KeySource::Credential` + zeroize hardening).
The change here was **not** backported onto 0.1.x: doing so would have meant releasing from a base
7 commits behind `main` and silently reverting that upstream work.
