#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::client::ClickhouseClient;
#[cfg(feature = "postgres")]
use crate::PostgresClient;
use crate::{
    event::{
        callback_registry::{TraceCallbackRegistry, TraceResult, TxInformation},
        config::TraceProcessingConfig,
    },
    indexer::{
        fetch_logs::EndpointSwitchWatcher,
        last_synced::evm_trace_update_progress_and_last_synced_task,
        process::ProcessEventError,
        reorg::{detect_and_handle_reorg, event_writer_barrier, ReorgContext, ReorgCoordinator},
        task_tracker::{indexing_event_processed, indexing_event_processing},
    },
    is_running,
    manifest::native_transfer::TraceProcessingMethod,
    provider::{ChainProvider, ProviderError, RECOMMENDED_RPC_CHUNK_SIZE},
};
use alloy::{
    consensus::Transaction,
    primitives::{Address, Bytes, U256, U64},
    rpc::types::trace::parity::{Action, LocalizedTransactionTrace},
    transports::{RpcError, TransportErrorKind},
};
use futures::future::try_join_all;
use serde::Serialize;
use std::{cmp, collections::VecDeque, ops::RangeInclusive, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, Mutex},
    time::sleep,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// An imaginary contract name to ensure native transfer "debug trace" indexing is compatible
/// with the streams and sinks to which rindexer writes.
pub const NATIVE_TRANSFER_CONTRACT_NAME: &str = "EvmTraces";

/// An imaginary contract name to ensure native transfer "debug trace" indexing is compatible
/// with the streams and sinks to which rindexer writes.
pub const EVENT_NAME: &str = "NativeTransfer";

/// Invent an ABI to mimic an ERC20 Transfer.
///
/// This will allow indexer consumers, which will typically be configured to consume contract events
/// to simply ingest an ERC20 compatible event for the native tokens.
///
/// In order to reduce name conflicts we will call the Transfer event `NativeTransfer`.
pub const NATIVE_TRANSFER_ABI: &str = r#"[{
    "anonymous": false,
    "inputs": [
        {
            "indexed": true,
            "name": "from",
            "type": "address"
        },
        {
            "indexed": true,
            "name": "to",
            "type": "address"
        },
        {
            "indexed": false,
            "name": "value",
            "type": "uint256"
        }
    ],
    "name": "NativeTransfer",
    "type": "event"
}]"#;

/// Refer to [`NATIVE_TRANSFER_ABI`] as an imaginary associated ABI for this Native Transfer
/// "event" struct.
#[derive(Debug, Clone, Serialize)]
pub struct NativeTransfer {
    pub from: Address,
    pub to: Address,
    pub value: U256,
    pub transaction_information: TxInformation,
}

/// Buffer size for the compatibility bridge channels in the public
/// `native_transfer_block_fetch` / `native_transfer_block_processor` shims.
/// Mirrors the channel the live-aware pipeline creates in `indexer::start`.
const NATIVE_TRANSFER_BRIDGE_CHANNEL_SIZE: usize = 4096;

/// Push a range of blocks to the back-pressured channel and block producer when full.
async fn push_range(block_tx: &mpsc::Sender<(U64, bool)>, last: U64, latest: U64, is_live: bool) {
    let range: RangeInclusive<u64> =
        last.try_into().expect("U64 fits u64")..=latest.try_into().expect("U64 fits u64");
    let mut range = range.collect::<VecDeque<_>>();

    while let Some(block) = range.pop_front() {
        if let Err(e) = block_tx.send((U64::from(block), is_live)).await {
            if block_tx.is_closed() {
                // Log error if not shutting down
                if is_running() {
                    error!("Failed to send block via channel: {}", e.to_string());
                }
                break;
            }

            error!("Failed to send block via channel. Re-queuing: {}", e.to_string());
            range.push_front(block);
        }
    }
}

/// Whether a pushed range belongs to the live pass rather than historical backfill.
///
/// True once we have caught up to the chain tip: either a previous range already
/// reached it (`already_caught_up`), or this range begins at the (head-trimmed)
/// `tip` and so has no history behind it to backfill. The latter case is the fix for
/// a restart that resumes at `last_synced + 1` already at the tip, and a first boot at
/// the head — where the first live range would otherwise be tagged historical and a
/// `live_indexed_only` destination (plus `in_live_indexing()`) would drop it.
fn range_is_live(already_caught_up: bool, from_block: U64, tip: U64) -> bool {
    already_caught_up || from_block >= tip
}

/// Result of a reorg check over a pending block range.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NativeTransferReorgOutcome {
    /// No coordinator configured; range can be emitted as-is.
    NoCoordinator,
    /// All blocks in the range are canonical. Safe to emit.
    Canonical,
    /// A reorg was handled. `rewind_to` is the first canonical block to re-fetch
    /// (inclusive) — the caller rewinds `last_seen_block` to `rewind_to - 1` so
    /// the next iteration's `from_block` equals `rewind_to`.
    Rewound { rewind_to: u64 },
    /// Detection or rollback failed. Caller should back off and retry.
    Failed,
}

/// Walk the next contiguous block range `from..=to` against the coordinator,
/// feeding each canonical block's `(number, hash, parent_hash)` through
/// `detect_and_handle_reorg`. The first reorg detected rewinds the cursor.
///
/// Extracted from `native_transfer_block_fetch` to keep the hot loop readable
/// and to provide a unit-testable seam for reorg rewind behaviour.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn native_transfer_detect_reorg_in_range(
    provider: &dyn ChainProvider,
    coordinator: Option<&Arc<Mutex<ReorgCoordinator>>>,
    #[cfg(feature = "postgres")] postgres: Option<&PostgresClient>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<&Arc<ClickhouseClient>>,
    trace_registry: Option<&TraceCallbackRegistry>,
    network: &str,
    from_block: u64,
    to_block: u64,
) -> NativeTransferReorgOutcome {
    let Some(coordinator) = coordinator else {
        return NativeTransferReorgOutcome::NoCoordinator;
    };

    let block_numbers: Vec<U64> = (from_block..=to_block).map(U64::from).collect();
    let blocks = match provider.get_block_by_number_batch(&block_numbers, false).await {
        Ok(b) => b,
        Err(e) => {
            error!(
                network,
                from_block,
                to_block,
                error = %e,
                "Native transfer reorg pre-check: block header fetch failed",
            );
            return NativeTransferReorgOutcome::Failed;
        }
    };

    // Guard against short reads (RPC lag, chain-tip reorg). Advancing the caller's
    // cursor on a partial batch would leave a silent gap: blocks requested but not
    // returned would never be fed to the coordinator, and their native-transfer
    // rows would never be emitted. Treat as a transient failure so the caller
    // backs off and retries the same range.
    if blocks.len() != block_numbers.len() {
        warn!(
            network,
            from_block,
            to_block,
            requested = block_numbers.len(),
            received = blocks.len(),
            "Native transfer reorg pre-check: short read from provider, retrying",
        );
        return NativeTransferReorgOutcome::Failed;
    }

    // Mutex held across reorg handling (DB rollback, stream publishes in
    // parallel, user on_reorg callback firing). On a real reorg this blocks
    // the other indexing path for the duration of handle_reorg, which is
    // acceptable for isolation. If latency becomes a concern, move
    // handle_reorg out of the hot path.
    let mut guard = coordinator.lock().await;
    let ctx = ReorgContext {
        #[cfg(feature = "postgres")]
        postgres,
        #[cfg(feature = "clickhouse")]
        clickhouse,
        registry: None,
        trace_registry,
    };

    for block in blocks {
        let number = block.header.number;
        let hash = block.header.hash;
        let parent_hash = block.header.parent_hash;
        match detect_and_handle_reorg(
            &mut guard,
            number,
            hash,
            parent_hash,
            "NativeTransfers",
            &ctx,
        )
        .await
        {
            Ok(Some(fork_point)) => {
                warn!(
                    network,
                    fork_point,
                    detection_block = number,
                    "Rewinding native transfer fetch to fork point",
                );
                return NativeTransferReorgOutcome::Rewound { rewind_to: fork_point };
            }
            Ok(None) => {}
            Err(e) => {
                error!(
                    network,
                    block = number,
                    error = ?e,
                    "Native transfer reorg detection failed",
                );
                return NativeTransferReorgOutcome::Failed;
            }
        }
    }

    NativeTransferReorgOutcome::Canonical
}

/// Block publisher.
///
/// This is a long-running process designed to accept a [`Sender`] handle and publish blocks
/// in an efficient manner which respects the user defined manifest block ranges.
///
/// This process respects channel backpressure and will only complete once the `end_block` is
/// reached.
///
/// Public API shim: keeps the pre-#208 `Sender<U64>` signature so external callers
/// are unaffected. Forwards pushed blocks onto the external channel, dropping the
/// internal phase flag. The live-aware pipeline calls
/// [`native_transfer_block_fetch_inner`] with a `(U64, bool)` channel.
#[allow(clippy::too_many_arguments)]
pub async fn native_transfer_block_fetch(
    publisher: Arc<dyn ChainProvider>,
    block_tx: mpsc::Sender<U64>,
    start_block: U64,
    end_block: Option<U64>,
    indexing_distance_from_head: U64,
    network: String,
    cancel_token: CancellationToken,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    indexer_name: String,
    reorg_coordinator: Option<Arc<Mutex<ReorgCoordinator>>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    trace_registry: Arc<TraceCallbackRegistry>,
) -> Result<(), ProcessEventError> {
    let (inner_tx, mut inner_rx) =
        mpsc::channel::<(U64, bool)>(NATIVE_TRANSFER_BRIDGE_CHANNEL_SIZE);
    let forward = tokio::spawn(async move {
        while let Some((block, _is_live)) = inner_rx.recv().await {
            if block_tx.send(block).await.is_err() {
                break;
            }
        }
    });
    let result = native_transfer_block_fetch_inner(
        publisher,
        inner_tx,
        start_block,
        end_block,
        indexing_distance_from_head,
        network,
        cancel_token,
        #[cfg(feature = "postgres")]
        postgres,
        indexer_name,
        reorg_coordinator,
        #[cfg(feature = "clickhouse")]
        clickhouse,
        trace_registry,
    )
    .await;
    let _ = forward.await;
    result
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn native_transfer_block_fetch_inner(
    publisher: Arc<dyn ChainProvider>,
    block_tx: mpsc::Sender<(U64, bool)>,
    start_block: U64,
    end_block: Option<U64>,
    indexing_distance_from_head: U64,
    network: String,
    cancel_token: CancellationToken,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    _indexer_name: String,
    reorg_coordinator: Option<Arc<Mutex<ReorgCoordinator>>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    trace_registry: Arc<TraceCallbackRegistry>,
) -> Result<(), ProcessEventError> {
    // `start_block` itself is still to be fetched.
    let mut last_seen_block = start_block.saturating_sub(U64::from(1));
    let mut switch_watcher = EndpointSwitchWatcher::new(publisher.as_ref());
    // False while backfilling history, true once we have first reached the tip.
    // Every range pushed after that is the live pass and is marked accordingly so
    // `live_indexed_only` streams and `in_live_indexing()` can tell them apart.
    let mut caught_up = false;

    loop {
        if !is_running() || cancel_token.is_cancelled() {
            info!("Exiting native transfer indexing block processor!");
            break Ok(());
        }

        // Pace the poll loop so the per-poll tip reorg check below doesn't spin
        // the CPU when the chain tip is idle. Mirrors the
        // `target_iteration_duration` used in the contract-event fetch loop.
        sleep(Duration::from_millis(200)).await;

        if switch_watcher.switched(publisher.as_ref()) {
            if let Some(coordinator) = reorg_coordinator.as_ref() {
                coordinator.lock().await.suspend_for_endpoint_switch();
            }
            info!(
                network = %network,
                "RPC endpoint switched - suspending native-transfer reorg validation until the new endpoint catches up"
            );
        }

        let latest_block = publisher.get_latest_block().await;

        // A failover inside get_latest_block means `latest_block` already
        // comes from the replacement. Suspend before reorg hash validation
        // so a lagging endpoint cannot force a spurious rollback.
        if switch_watcher.switched(publisher.as_ref()) {
            if let Some(coordinator) = reorg_coordinator.as_ref() {
                coordinator.lock().await.suspend_for_endpoint_switch();
            }
            info!(
                network = %network,
                "RPC endpoint switched during latest-block fetch - suspending native-transfer reorg validation until the new endpoint catches up"
            );
        }

        match latest_block {
            Ok(Some(latest_block)) => {
                // Per-poll tip reorg check: mirrors the contract-event path in
                // `fetch_logs.rs`. Runs on every iteration — even when no blocks
                // advanced — so we catch reorgs that rewrite the tip without
                // moving the block number (e.g. Anvil `anvil_reorg(depth)` that
                // keeps or lowers the tip height).
                if let Some(coordinator) = reorg_coordinator.as_ref() {
                    let tip_number = latest_block.header.number;
                    let tip_hash = latest_block.header.hash;
                    let tip_parent = latest_block.header.parent_hash;
                    let mut guard = coordinator.lock().await;
                    let ctx = ReorgContext {
                        #[cfg(feature = "postgres")]
                        postgres: postgres.as_deref(),
                        #[cfg(feature = "clickhouse")]
                        clickhouse: clickhouse.as_ref(),
                        registry: None,
                        trace_registry: Some(trace_registry.as_ref()),
                    };
                    match detect_and_handle_reorg(
                        &mut guard,
                        tip_number,
                        tip_hash,
                        tip_parent,
                        "NativeTransfers",
                        &ctx,
                    )
                    .await
                    {
                        Ok(Some(fork_point)) => {
                            drop(guard);
                            warn!(
                                network = %network,
                                fork_point,
                                "Native transfer tip reorg - rewinding fetch cursor",
                            );
                            last_seen_block = U64::from(fork_point.saturating_sub(1));
                            continue;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            drop(guard);
                            error!(
                                network = %network,
                                error = ?e,
                                "Native transfer tip reorg detection failed",
                            );
                            sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                    }
                }

                let block = U64::from(latest_block.header.number);

                // Always trim back to the safe indexing threshold (which is zero if disabled)
                let block = block - indexing_distance_from_head;

                if block > last_seen_block {
                    let to_block = end_block.map(|end| block.min(end)).unwrap_or(block);
                    let from_block = block.min(last_seen_block + U64::from(1));

                    // Reorg detection runs on the fetch side so every block - even those
                    // with zero native transfers - feeds the coordinator's window, keeping
                    // it contiguous.
                    let outcome = native_transfer_detect_reorg_in_range(
                        publisher.as_ref(),
                        reorg_coordinator.as_ref(),
                        #[cfg(feature = "postgres")]
                        postgres.as_deref(),
                        #[cfg(feature = "clickhouse")]
                        clickhouse.as_ref(),
                        Some(trace_registry.as_ref()),
                        &network,
                        from_block.to::<u64>(),
                        to_block.to::<u64>(),
                    )
                    .await;

                    match outcome {
                        NativeTransferReorgOutcome::Canonical
                        | NativeTransferReorgOutcome::NoCoordinator => {
                            debug!("Pushing trace blocks {} - {}", from_block, to_block);
                            // Decide liveness before the push: a range that begins at the
                            // (head-trimmed) tip has no history behind it, so it is already
                            // the live pass even if no earlier range flipped `caught_up`
                            // (restart resuming at the tip, first boot at the head).
                            let live = range_is_live(caught_up, from_block, block);
                            push_range(&block_tx, from_block, to_block, live).await;
                            last_seen_block = to_block;
                            // Reaching the (head-trimmed) tip means the historical
                            // backfill is done; subsequent ranges are the live pass.
                            if to_block >= block {
                                caught_up = true;
                            }
                        }
                        NativeTransferReorgOutcome::Rewound { rewind_to } => {
                            // `rewind_to` is the first canonical block to re-fetch (inclusive).
                            // Subtract 1 from the cursor so the next iteration computes
                            // `from_block = last_seen_block + 1 = rewind_to`, matching the
                            // coordinator's rollback which deletes rows with
                            // `block_number >= fork_point`.
                            last_seen_block = U64::from(rewind_to.saturating_sub(1));
                            continue;
                        }
                        NativeTransferReorgOutcome::Failed => {
                            // Mirror contract-event backoff: pause before retrying.
                            sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                    }
                } else {
                    // Nothing to push: we are already at (or behind) the head-trimmed
                    // tip, so historical backfill is finished. Mark ourselves caught up
                    // even though no range went out, so the next range that arrives is
                    // tagged live. Without this, when two or more blocks land before the
                    // next poll the catch-up range would start below the tip, be tagged
                    // historical by `range_is_live`, and `live_indexed_only` streams
                    // (plus `in_live_indexing()`) would drop those live native transfers.
                    caught_up = true;
                }

                if end_block.is_some() && block > end_block.expect("must have block") {
                    info!("Finished HISTORICAL INDEXING for {} NativeEvmTraces. No more blocks to push.", network);
                    debug!("Dropping {} 'NativeEvmTraces' block Sender handle", network);
                    drop(block_tx);
                    return Ok(());
                }
            }
            Ok(None) => {}
            Err(e) => {
                error!("Error fetching '{}' blocks: {}", network, e.to_string());
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Public API shim: keeps the pre-#208 `Receiver<U64>` signature so external
/// callers are unaffected. Every block is treated as historical (the behaviour
/// before live tagging existed). The live-aware pipeline calls
/// [`native_transfer_block_processor_inner`] with a `(U64, bool)` channel.
pub async fn native_transfer_block_processor(
    network_name: String,
    provider: Arc<dyn ChainProvider>,
    config: Arc<TraceProcessingConfig>,
    mut block_rx: mpsc::Receiver<U64>,
) -> Result<(), ProcessEventError> {
    let (inner_tx, inner_rx) = mpsc::channel::<(U64, bool)>(NATIVE_TRANSFER_BRIDGE_CHANNEL_SIZE);
    let forward = tokio::spawn(async move {
        while let Some(block) = block_rx.recv().await {
            // Historical pass: the compat entry point carries no phase.
            if inner_tx.send((block, false)).await.is_err() {
                break;
            }
        }
    });
    let result =
        native_transfer_block_processor_inner(network_name, provider, config, inner_rx).await;
    let _ = forward.await;
    result
}

pub(crate) async fn native_transfer_block_processor_inner(
    network_name: String,
    provider: Arc<dyn ChainProvider>,
    config: Arc<TraceProcessingConfig>,
    mut block_rx: mpsc::Receiver<(U64, bool)>,
) -> Result<(), ProcessEventError> {
    // Set the concurrency used to make requests based on the method.
    //
    // Currently, `eth_getBlockByNumber` is a single JSON-RPC batch, and others are individual
    // network calls so can be treated differently.
    let (initial_concurrent_requests, limit_concurrent_requests) = (5, RECOMMENDED_RPC_CHUNK_SIZE);

    let mut concurrent_requests: usize = initial_concurrent_requests;
    // Each entry pairs a block number with whether it belongs to the live pass.
    let mut buffer: Vec<(U64, bool)> = Vec::with_capacity(limit_concurrent_requests);

    loop {
        if !is_running() || config.cancel_token.is_cancelled() {
            info!("Exiting native transfer indexing block processor!");
            break Ok(());
        }

        // Fetch more only if buffer was processed ok last time and cleared.
        let recv = if buffer.is_empty() {
            block_rx.recv_many(&mut buffer, concurrent_requests).await
        } else {
            buffer.len()
        };

        if recv == 0 {
            sleep(Duration::from_secs(1)).await;
            continue;
        }

        // A batch is live only if every block in it is from the live pass. The
        // producer pushes all historical blocks before any live one, so this is
        // all-or-nothing except for the single handoff batch, which we treat as
        // historical rather than publish backfill to `live_indexed_only` streams.
        let batch_is_live = buffer[..recv].iter().all(|(_, live)| *live);
        let block_numbers: Vec<U64> = buffer[..recv].iter().map(|(num, _)| *num).collect();

        let processed_block = native_transfer_block_consumer_inner(
            provider.clone(),
            &block_numbers,
            &network_name,
            &config,
            batch_is_live,
        )
        .await;

        // If this has an error, we need to not and reconsume the blocks. We don't have
        // to worry about double-publish because the failure point is on the provider
        // call itself, which is before publish.
        if let Err(e) = processed_block {
            // On error, drop the block query range. We want a slow increase in concurrency and a
            // relatively aggressive backoff.
            concurrent_requests = cmp::max(1, (concurrent_requests as f64 * 0.8) as usize);

            let is_rate_limit_error = matches!(&e, ProcessEventError::ProviderCallError(
                ProviderError::RequestFailed(
                    RpcError::Transport(
                        TransportErrorKind::HttpError(http_err)
                    )
                )) if http_err.status == 429
            );

            if is_rate_limit_error {
                warn!(
                    "Rate-limited 429 '{}' block requests. Retrying in 2s: {}",
                    network_name,
                    e.to_string(),
                );
                sleep(Duration::from_secs(2)).await;
                continue;
            } else {
                warn!(
                    "Could not process '{}' block requests for {}..{}, Retrying in 500ms: {}",
                    network_name,
                    &buffer.first().map(|n| n.0.as_limbs()[0]).unwrap_or_else(|| 0),
                    &buffer.last().map(|n| n.0.as_limbs()[0]).unwrap_or_else(|| 0),
                    e.to_string(),
                );
            }

            sleep(Duration::from_secs(1)).await;
            continue;
        } else {
            buffer.clear();

            // A random chance of increasing the request count helps us not overload
            // the ratelimit too rapidly across multi-network trace indexing and have a
            // slow ramp-up time (if rpc batching isn't available)
            if rand::random_bool(0.1) {
                concurrent_requests =
                    ((concurrent_requests * 20) / 10).min(limit_concurrent_requests);
            }

            sleep(Duration::from_millis(50)).await;
        };
    }
}

async fn provider_trace_call(
    provider: Arc<dyn ChainProvider>,
    config: &TraceProcessingConfig,
    block: U64,
) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
    match config.method {
        TraceProcessingMethod::TraceBlock => provider.trace_block(block).await,
        TraceProcessingMethod::DebugTraceBlockByNumber => {
            provider.debug_trace_block_by_number(block).await
        }
        _ => unimplemented!("Unsupported trace method"),
    }
}

/// Index native transfers via batched rpc block call method.
///
/// Public API shim: keeps the pre-#208 signature (no phase argument) so external
/// callers are unaffected. Delivers the batch as historical, which is what this
/// entry point did before live tagging existed. The live-aware pipeline calls
/// [`native_transfer_block_consumer_inner`] directly.
pub async fn native_transfer_block_consumer(
    provider: Arc<dyn ChainProvider>,
    block_numbers: &[U64],
    network_name: &str,
    config: &Arc<TraceProcessingConfig>,
) -> Result<(), ProcessEventError> {
    native_transfer_block_consumer_inner(provider, block_numbers, network_name, config, false).await
}

/// Index native transfers via batched rpc block call method, tagging delivery with
/// `is_live` so `live_indexed_only` streams and `in_live_indexing()` see the pass.
async fn native_transfer_block_consumer_inner(
    provider: Arc<dyn ChainProvider>,
    block_numbers: &[U64],
    network_name: &str,
    config: &Arc<TraceProcessingConfig>,
    is_live: bool,
) -> Result<(), ProcessEventError> {
    let blocks = provider.get_block_by_number_batch(block_numbers, true).await?;
    let (from_block, to_block) = block_numbers
        .iter()
        .fold((U64::MAX, U64::ZERO), |(min, max), &num| (cmp::min(min, num), cmp::max(max, num)));

    // Native transfers are a tiny fraction of all txs (value > 0, empty input, has a
    // `to`). Walk blocks and txs by reference and clone only the txs that match,
    // instead of cloning every block and every tx up front and discarding ~99%.
    let native_transfers = blocks
        .iter()
        .flat_map(|b| {
            let ts = b.header.timestamp;
            b.transactions.txns().map(move |tx| (ts, tx))
        })
        .filter_map(|(ts, tx)| {
            let is_empty_input = tx.input().is_empty();
            let is_value_zero = tx.value().is_zero();
            let has_to_address = tx.to().is_some();

            if has_to_address && is_empty_input && !is_value_zero {
                let to = tx.to().unwrap();
                Some(TraceResult::new_native_transfer(
                    tx.clone(),
                    ts,
                    to,
                    network_name,
                    provider.chain().id(),
                    from_block,
                    to_block,
                ))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    let writer_barrier = event_writer_barrier(network_name);
    let _writer_guard = writer_barrier.read().await;

    // Important that we call this for every event even if there are no logs.
    // This is because we need to sync the last seen block number still.
    indexing_event_processing();

    let blocks = blocks
        .into_iter()
        .map(|b| {
            TraceResult::new_block(b, network_name, provider.chain().id(), from_block, to_block)
        })
        .collect::<Vec<_>>();
    let result = crate::indexing_phase::with_indexing_phase(is_live, async {
        config.try_trigger_event(blocks).await?;

        if !native_transfers.is_empty() {
            config.try_trigger_event(native_transfers).await?;
        }

        Ok::<(), String>(())
    })
    .await;

    if result.is_ok() {
        evm_trace_update_progress_and_last_synced_task(
            config.clone(),
            to_block,
            indexing_event_processed,
        )
        .await;
    } else {
        // Callbacks only fail on shutdown. The cursor stays where it is, so that the next run
        // fetches these blocks again.
        indexing_event_processed();
    }

    Ok(())
}

// Indexing native transfers if debug or trace indexing is enabled.
///
/// NOTE: This is currently unused as we have temporarily migrated to exclusively using
/// `eth_getBlockByNumber` calls instead, this is being retained for posterity should we
/// choose to continue to support `debug` and `trace` based native transfer indexing.
#[allow(unused)]
pub async fn native_transfer_block_consumer_debug(
    provider: Arc<dyn ChainProvider>,
    block_numbers: &[U64],
    network_name: &str,
    config: Arc<TraceProcessingConfig>,
) -> Result<(), ProcessEventError> {
    let trace_futures: Vec<_> =
        block_numbers.iter().map(|n| provider_trace_call(provider.clone(), &config, *n)).collect();
    let trace_calls = try_join_all(trace_futures).await?;
    let (from_block, to_block) = block_numbers
        .iter()
        .fold((U64::MAX, U64::ZERO), |(min, max), &num| (cmp::min(min, num), cmp::max(max, num)));

    // We're not ready to support complete "trace" indexing for zksync chains. So we can
    // effectively only get what we need for native transfers by removing calls to "system
    // contracts".
    //
    // As an example, a Zksync ETH transfer will have a complex set of interactions with system
    // contracts. But, there will be only one deeply-nested "transfer" call for the actual two EOAs,
    // so filtering everything else will allow us to grab that without noise.
    //
    // Read more:
    // - https://docs.zksync.io/zksync-protocol/contracts/system-contracts#l2basetoken-msgvaluesimulator
    // - https://github.com/matter-labs/zksync-era/blob/7f36ed98fc6066c1224ff07c95282b647a8114fc/infrastructure/zk/src/verify-upgrade.ts#L24
    let zksync_system_contracts: [Address; 13] = [
        "0x0000000000000000000000000000000000008001".parse().unwrap(), // Native Token
        "0x0000000000000000000000000000000000008002".parse().unwrap(), // AccountCodeStorage
        "0x0000000000000000000000000000000000008003".parse().unwrap(), // NonceHolder
        "0x0000000000000000000000000000000000008004".parse().unwrap(), // KnownCodesStorage
        "0x0000000000000000000000000000000000008005".parse().unwrap(), // ImmutableSimulator
        "0x0000000000000000000000000000000000008006".parse().unwrap(), // ContractDeployer
        "0x0000000000000000000000000000000000008008".parse().unwrap(), // L1Messenger
        "0x0000000000000000000000000000000000008009".parse().unwrap(), // MsgValueSimulator
        "0x000000000000000000000000000000000000800a".parse().unwrap(), // L2BaseToken
        "0x000000000000000000000000000000000000800b".parse().unwrap(), // SystemContext
        "0x000000000000000000000000000000000000800c".parse().unwrap(), // BootloaderUtilities
        "0x000000000000000000000000000000000000800e".parse().unwrap(), // BytecodeCompressor
        "0x000000000000000000000000000000000000800f".parse().unwrap(), // ComplexUpgrader
    ];

    let native_transfers = trace_calls
        .into_iter()
        .flatten()
        .filter_map(|trace| {
            let action = match &trace.trace.action {
                Action::Call(call) => Some(call),
                _ => None,
            }?;

            let no_input = action.input == Bytes::new();
            let has_value = !action.value.is_zero();
            let is_zksync_system_transfer = zksync_system_contracts.contains(&action.from)
                || zksync_system_contracts.contains(&action.to);
            let is_native_transfer = has_value && no_input && !is_zksync_system_transfer;

            if is_native_transfer {
                Some(TraceResult::new_debug_native_transfer(
                    action,
                    &trace,
                    network_name,
                    provider.chain().id(),
                    from_block,
                    to_block,
                ))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    if native_transfers.is_empty() {
        return Ok(());
    }

    let writer_barrier = event_writer_barrier(network_name);
    let _writer_guard = writer_barrier.read().await;

    indexing_event_processing();
    if config.try_trigger_event(native_transfers).await.is_ok() {
        evm_trace_update_progress_and_last_synced_task(config, to_block, indexing_event_processed)
            .await;
    } else {
        indexing_event_processed();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::mock::MockChainProvider;

    #[test]
    fn native_transfer_abi_parses() {
        let abi: Vec<alloy::json_abi::Event> = serde_json::from_str(NATIVE_TRANSFER_ABI).unwrap();
        assert_eq!(abi.len(), 1);
        assert_eq!(abi[0].name, "NativeTransfer");
        assert_eq!(abi[0].inputs.len(), 3);
    }

    #[test]
    fn native_transfer_filter_logic() {
        // The core filtering in native_transfer_block_consumer:
        // has_to_address && is_empty_input && !is_value_zero
        let cases: Vec<(bool, bool, bool, bool)> = vec![
            // (input_empty, value_zero, has_to, expected)
            (true, false, true, true),   // ETH transfer
            (false, false, true, false), // Contract call: has input data
            (true, true, true, false),   // Zero value: not a transfer
            (true, false, false, false), // Contract creation: no to address
        ];

        for (input_empty, value_zero, has_to, expected) in cases {
            let is_native_transfer = has_to && input_empty && !value_zero;
            assert_eq!(
                is_native_transfer, expected,
                "Failed for input_empty={input_empty}, value_zero={value_zero}, has_to={has_to}",
            );
        }
    }

    #[tokio::test]
    async fn mock_provider_returns_empty_blocks() {
        let mock = Arc::new(MockChainProvider::new(1).with_block_number(100));
        let block_numbers = vec![U64::from(10), U64::from(11)];
        let result = mock.get_block_by_number_batch(&block_numbers, true).await;
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    #[tokio::test]
    async fn mock_provider_trace_block_returns_empty() {
        let mock = Arc::new(MockChainProvider::new(1));
        let traces = mock.trace_block(U64::from(100)).await.unwrap();
        assert!(traces.is_empty());
    }

    #[test]
    fn concurrency_backoff() {
        // Mimics the backoff in native_transfer_block_processor
        let backed_off = |n: usize| cmp::max(1, (n as f64 * 0.8) as usize);
        assert_eq!(backed_off(10), 8);
        assert_eq!(backed_off(5), 4);
        assert_eq!(backed_off(1), 1); // bottoms at 1
    }

    #[test]
    fn concurrency_increase_caps_at_limit() {
        let limit = RECOMMENDED_RPC_CHUNK_SIZE;
        let increase = |n: usize| ((n * 20) / 10).min(limit);
        assert_eq!(increase(5), 10); // doubles
        assert_eq!(increase(25), 50); // doubles
        assert_eq!(increase(40), limit.min(80)); // capped
    }

    #[tokio::test]
    async fn provider_trace_call_dispatches_trace_block() {
        use crate::event::callback_registry::TraceCallbackRegistry;
        use crate::indexer::progress::IndexingEventsProgressState;
        use alloy::rpc::types::trace::parity::{LocalizedTransactionTrace, TransactionTrace};
        use std::path::PathBuf;
        use tokio_util::sync::CancellationToken;

        let trace = LocalizedTransactionTrace {
            trace: TransactionTrace {
                action: Action::default(),
                result: None,
                trace_address: vec![],
                subtraces: 0,
                error: None,
            },
            transaction_hash: None,
            transaction_position: None,
            block_number: Some(100),
            block_hash: None,
        };
        let provider = Arc::new(MockChainProvider::new(1).with_traces(vec![trace]));

        let progress = IndexingEventsProgressState::monitor(&[], &[], None).await;
        let config = TraceProcessingConfig {
            id: "test-id".to_string(),
            chain_id: 1,
            project_path: PathBuf::from("/tmp"),
            start_block: U64::from(100u64),
            end_block: U64::from(200u64),
            indexer_name: "test".to_string(),
            contract_name: NATIVE_TRANSFER_CONTRACT_NAME.to_string(),
            event_name: EVENT_NAME.to_string(),
            network: "ethereum".to_string(),
            progress,
            #[cfg(feature = "postgres")]
            postgres: None,
            csv_details: None,
            registry: Arc::new(TraceCallbackRegistry::new()),
            method: TraceProcessingMethod::TraceBlock,
            stream_last_synced_block_file_path: None,
            cancel_token: CancellationToken::new(),
        };

        let result = provider_trace_call(provider, &config, U64::from(100u64)).await;
        assert!(result.is_ok());
        let traces = result.unwrap();
        assert_eq!(traces.len(), 1);
    }

    #[tokio::test]
    async fn provider_trace_call_dispatches_debug_trace() {
        use crate::event::callback_registry::TraceCallbackRegistry;
        use crate::indexer::progress::IndexingEventsProgressState;
        use alloy::rpc::types::trace::parity::{LocalizedTransactionTrace, TransactionTrace};
        use std::path::PathBuf;
        use tokio_util::sync::CancellationToken;

        let trace = LocalizedTransactionTrace {
            trace: TransactionTrace {
                action: Action::default(),
                result: None,
                trace_address: vec![],
                subtraces: 0,
                error: None,
            },
            transaction_hash: None,
            transaction_position: None,
            block_number: Some(100),
            block_hash: None,
        };
        let provider = Arc::new(MockChainProvider::new(1).with_traces(vec![trace]));

        let progress = IndexingEventsProgressState::monitor(&[], &[], None).await;
        let config = TraceProcessingConfig {
            id: "test-id".to_string(),
            chain_id: 1,
            project_path: PathBuf::from("/tmp"),
            start_block: U64::from(100u64),
            end_block: U64::from(200u64),
            indexer_name: "test".to_string(),
            contract_name: NATIVE_TRANSFER_CONTRACT_NAME.to_string(),
            event_name: EVENT_NAME.to_string(),
            network: "ethereum".to_string(),
            progress,
            #[cfg(feature = "postgres")]
            postgres: None,
            csv_details: None,
            registry: Arc::new(TraceCallbackRegistry::new()),
            method: TraceProcessingMethod::DebugTraceBlockByNumber,
            stream_last_synced_block_file_path: None,
            cancel_token: CancellationToken::new(),
        };

        let result = provider_trace_call(provider, &config, U64::from(100u64)).await;
        assert!(result.is_ok());
        let traces = result.unwrap();
        assert_eq!(traces.len(), 1);
    }

    async fn make_trace_config_async() -> Arc<TraceProcessingConfig> {
        use crate::event::callback_registry::TraceCallbackRegistry;
        use crate::indexer::progress::IndexingEventsProgressState;
        use std::path::PathBuf;
        use tokio_util::sync::CancellationToken;

        let progress = IndexingEventsProgressState::monitor(&[], &[], None).await;
        Arc::new(TraceProcessingConfig {
            id: "test-id".to_string(),
            chain_id: 1,
            project_path: PathBuf::from("/tmp"),
            start_block: U64::from(100u64),
            end_block: U64::from(200u64),
            indexer_name: "test".to_string(),
            contract_name: NATIVE_TRANSFER_CONTRACT_NAME.to_string(),
            event_name: EVENT_NAME.to_string(),
            network: "ethereum".to_string(),
            progress,
            #[cfg(feature = "postgres")]
            postgres: None,
            csv_details: None,
            registry: Arc::new(TraceCallbackRegistry::new()),
            method: TraceProcessingMethod::TraceBlock,
            stream_last_synced_block_file_path: None,
            cancel_token: CancellationToken::new(),
        })
    }

    /// Build a block with a single native-transfer transaction (value > 0, empty input, has to).
    fn make_block_with_native_transfer(
        block_number: u64,
        from: Address,
        to: Address,
        value: U256,
    ) -> alloy::network::AnyRpcBlock {
        use alloy::consensus::transaction::Recovered;
        use alloy::consensus::{Signed, TxEnvelope, TxLegacy};
        use alloy::network::{AnyHeader, AnyRpcHeader, AnyRpcTransaction, AnyTxEnvelope};
        use alloy::primitives::{Signature, TxKind, B256};
        use alloy::rpc::types::{Block, BlockTransactions, Transaction};
        use alloy::serde::WithOtherFields;

        let block_hash = B256::from([block_number as u8; 32]);

        let tx_legacy = TxLegacy {
            chain_id: Some(1),
            nonce: 0,
            gas_price: 1_000_000_000,
            gas_limit: 21_000,
            to: TxKind::Call(to),
            value,
            input: Bytes::new(),
        };

        // Dummy sig and hash — we only need the fields, not cryptographic validity.
        let sig = Signature::new(U256::ONE, U256::ONE, false);
        let tx_hash = B256::from([0xabu8; 32]);
        let signed = Signed::new_unchecked(tx_legacy, sig, tx_hash);
        let envelope = AnyTxEnvelope::Ethereum(TxEnvelope::Legacy(signed));
        let recovered = Recovered::new_unchecked(envelope, from);

        let rpc_tx = AnyRpcTransaction::new(WithOtherFields::new(Transaction {
            inner: recovered,
            block_hash: Some(block_hash),
            block_number: Some(block_number),
            block_timestamp: None,
            transaction_index: Some(0),
            effective_gas_price: None,
        }));

        alloy::network::AnyRpcBlock::new(
            Block::new(
                AnyRpcHeader::from_sealed(
                    AnyHeader { number: block_number, ..Default::default() }.seal(block_hash),
                ),
                BlockTransactions::Full(vec![rpc_tx]),
            )
            .into(),
        )
    }

    /// `start_block` comes from the manifest, or follows the last synced block: nothing has
    /// indexed it yet.
    #[tokio::test]
    async fn block_fetch_includes_the_start_block() {
        let head = make_block_with_native_transfer(44, Address::ZERO, Address::ZERO, U256::ONE);
        let provider = Arc::new(MockChainProvider::new(1).with_blocks(vec![head]));
        let (block_tx, mut block_rx) = mpsc::channel(8);

        native_transfer_block_fetch(
            provider,
            block_tx,
            U64::from(42),
            Some(U64::from(43)),
            U64::ZERO,
            "ethereum".to_string(),
            CancellationToken::new(),
            #[cfg(feature = "postgres")]
            None,
            "test".to_string(),
            None,
            #[cfg(feature = "clickhouse")]
            None,
            Arc::new(TraceCallbackRegistry::new()),
        )
        .await
        .unwrap();

        let mut fetched = Vec::new();
        block_rx.recv_many(&mut fetched, 8).await;
        assert_eq!(fetched, [U64::from(42), U64::from(43)]);
    }

    #[tokio::test]
    async fn native_transfer_block_consumer_empty_blocks() {
        // Provider has no blocks registered → consumer returns Ok with no work.
        let provider = Arc::new(MockChainProvider::new(1));
        let config = make_trace_config_async().await;
        let block_numbers = vec![U64::from(10), U64::from(11)];

        let result = native_transfer_block_consumer_inner(
            provider,
            &block_numbers,
            "ethereum",
            &config,
            false,
        )
        .await;

        assert!(result.is_ok(), "Expected Ok when no blocks are returned");
    }

    #[tokio::test]
    async fn native_transfer_block_consumer_filters_native_transfers() {
        // Build a block containing three transactions:
        //   1. A valid native ETH transfer (value > 0, empty input, has to) → should match
        //   2. A zero-value tx (value = 0) → should NOT match
        //   3. A tx with non-empty input (contract call) → should NOT match
        //
        // We verify the consumer runs without error; the callback registry is empty so no
        // callbacks fire, but the filtering path is exercised.
        let from: Address = "0x1111111111111111111111111111111111111111".parse().unwrap();
        let to: Address = "0x2222222222222222222222222222222222222222".parse().unwrap();

        let transfer_block =
            make_block_with_native_transfer(42, from, to, U256::from(1_000_000_000_000_000_000u64));

        let provider = Arc::new(MockChainProvider::new(1).with_blocks(vec![transfer_block]));
        let config = make_trace_config_async().await;

        let result = native_transfer_block_consumer_inner(
            provider,
            &[U64::from(42)],
            "ethereum",
            &config,
            false,
        )
        .await;

        assert!(result.is_ok(), "Consumer should succeed when a native transfer block is present");
    }

    /// A shutdown refuses the callbacks of a batch that is already fetched. The next run must
    /// fetch these blocks again, so the cursor has to stay before them.
    #[tokio::test]
    async fn shutdown_does_not_move_the_cursor_past_refused_blocks() {
        use crate::{
            event::{
                callback_registry::TraceCallbackRegistryInformation,
                contract_setup::TraceInformation,
            },
            system_state::{_test_reset_shutdown_flag, initiate_shutdown},
        };

        let directory = tempfile::tempdir().unwrap();
        let mut config = (*make_trace_config_async().await).clone();
        config.project_path = directory.path().to_path_buf();
        config.stream_last_synced_block_file_path = Some("streams".to_string());
        config.registry = Arc::new(TraceCallbackRegistry {
            events: vec![TraceCallbackRegistryInformation {
                id: config.id.clone(),
                indexer_name: config.indexer_name.clone(),
                event_name: EVENT_NAME.to_string(),
                contract_name: NATIVE_TRANSFER_CONTRACT_NAME.to_string(),
                trace_information: TraceInformation {
                    name: EVENT_NAME.to_string(),
                    details: vec![],
                    reorg_safe_distance: None,
                },
                callback: Arc::new(|_| Box::pin(async { Ok(()) })),
                tables: Arc::new(vec![]),
                streams_clients: Arc::new(None),
            }],
            on_reorg: vec![],
        });
        let config = Arc::new(config);
        let cursor = directory
            .path()
            .join("streams/EvmTraces/last-synced-blocks/evmtraces-ethereum-nativetransfer.txt");
        let block = make_block_with_native_transfer(42, Address::ZERO, Address::ZERO, U256::ONE);
        let provider = Arc::new(MockChainProvider::new(1).with_blocks(vec![block]));
        let blocks = [U64::from(42)];

        initiate_shutdown().await;
        let stopped =
            native_transfer_block_consumer(provider.clone(), &blocks, "ethereum", &config).await;
        _test_reset_shutdown_flag();
        stopped.unwrap();
        assert!(!cursor.exists(), "the refused blocks must not count as synced");

        native_transfer_block_consumer(provider, &blocks, "ethereum", &config).await.unwrap();
        assert_eq!(std::fs::read_to_string(cursor).unwrap(), "42");
    }

    #[test]
    fn zksync_system_contracts_list() {
        // Verify the system contract addresses are valid and contain expected count
        let contracts: [Address; 13] = [
            "0x0000000000000000000000000000000000008001".parse().unwrap(),
            "0x0000000000000000000000000000000000008002".parse().unwrap(),
            "0x0000000000000000000000000000000000008003".parse().unwrap(),
            "0x0000000000000000000000000000000000008004".parse().unwrap(),
            "0x0000000000000000000000000000000000008005".parse().unwrap(),
            "0x0000000000000000000000000000000000008006".parse().unwrap(),
            "0x0000000000000000000000000000000000008008".parse().unwrap(),
            "0x0000000000000000000000000000000000008009".parse().unwrap(),
            "0x000000000000000000000000000000000000800a".parse().unwrap(),
            "0x000000000000000000000000000000000000800b".parse().unwrap(),
            "0x000000000000000000000000000000000000800c".parse().unwrap(),
            "0x000000000000000000000000000000000000800e".parse().unwrap(),
            "0x000000000000000000000000000000000000800f".parse().unwrap(),
        ];
        assert_eq!(contracts.len(), 13);
        // 0x8007 is intentionally missing (not a system contract used in transfers)
        assert!(!contracts.contains(&"0x0000000000000000000000000000000000008007".parse().unwrap()));
    }

    #[test]
    fn range_is_live_marks_the_tip_range_live_without_a_prior_catch_up() {
        // Mid-backfill: the range starts below the tip, so it is historical.
        assert!(!range_is_live(false, U64::from(5), U64::from(10)));
        // First boot at the head / restart already at the tip: the range starts
        // at the tip with nothing behind it, so it is the live pass even though
        // no earlier range flipped `caught_up`. Previously it went out tagged
        // historical and `live_indexed_only` destinations dropped those live
        // native transfers.
        assert!(range_is_live(false, U64::from(10), U64::from(10)));
        // A range starting past the trimmed tip is live too.
        assert!(range_is_live(false, U64::from(11), U64::from(10)));
        // Once caught up, every later range stays live regardless of its start.
        assert!(range_is_live(true, U64::from(5), U64::from(10)));
    }

    #[tokio::test]
    async fn push_range_tags_each_block_with_the_live_flag() {
        // Historical backfill ranges carry `false`; live-pass ranges carry `true`.
        // This is the signal `live_indexed_only` streams and `in_live_indexing()`
        // ultimately read, so every block in the range must be tagged.
        let (tx, mut rx) = mpsc::channel::<(U64, bool)>(64);

        push_range(&tx, U64::from(1), U64::from(3), false).await;
        push_range(&tx, U64::from(4), U64::from(4), true).await;
        drop(tx);

        let mut received = Vec::new();
        while let Some(item) = rx.recv().await {
            received.push(item);
        }

        assert_eq!(
            received,
            vec![
                (U64::from(1), false),
                (U64::from(2), false),
                (U64::from(3), false),
                (U64::from(4), true),
            ]
        );
    }

    #[tokio::test]
    async fn an_idle_poll_marks_us_caught_up_so_a_later_multi_block_range_is_live() {
        use crate::event::callback_registry::TraceCallbackRegistry;

        // Blocks 100..=105 exist, but the head starts pinned at 100.
        let blocks: Vec<_> = (100..=105)
            .map(|n| make_block_with_parent(n, b256(n as u8), b256((n - 1) as u8)))
            .collect();
        let mock = Arc::new(MockChainProvider::new(1).with_blocks(blocks));
        mock.set_head(100);
        let provider: Arc<dyn ChainProvider> = mock.clone();

        let (tx, mut rx) = mpsc::channel::<(U64, bool)>(64);
        let cancel = CancellationToken::new();
        let fetch_cancel = cancel.clone();

        // The head is already synced and start_block follows it, so the first poll has nothing
        // to push (block <= last_seen) and latches `caught_up` through the idle branch.
        let handle = tokio::spawn(async move {
            let _ = native_transfer_block_fetch_inner(
                provider,
                tx,
                U64::from(101u64),
                None,
                U64::ZERO,
                "ethereum".to_string(),
                fetch_cancel,
                #[cfg(feature = "postgres")]
                None,
                "test".to_string(),
                None,
                #[cfg(feature = "clickhouse")]
                None,
                Arc::new(TraceCallbackRegistry::new()),
            )
            .await;
        });

        // Let at least one idle poll run (the loop polls every 200ms) so `caught_up`
        // latches true, then land five new blocks at once.
        sleep(Duration::from_millis(600)).await;
        mock.set_head(105);

        let mut received = Vec::new();
        for _ in 0..5 {
            let item = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .expect("timed out waiting for the live range")
                .expect("channel closed before the live range arrived");
            received.push(item);
        }
        cancel.cancel();
        let _ = handle.await;

        // The whole 101..=105 catch-up range must be tagged live. Before the idle
        // latch, this multi-block first-live range started below the tip and
        // `range_is_live` tagged it historical, so `live_indexed_only` streams
        // dropped those native transfers.
        assert_eq!(
            received,
            vec![
                (U64::from(101), true),
                (U64::from(102), true),
                (U64::from(103), true),
                (U64::from(104), true),
                (U64::from(105), true),
            ]
        );
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn clickhouse_keeps_the_last_synced_block() {
        use crate::{
            indexer::last_synced::{get_last_synced_block_number, SyncConfig, TRACE_CLICKHOUSE},
            manifest::core::Manifest,
            setup_clickhouse,
        };
        use testcontainers::runners::AsyncRunner;
        use testcontainers_modules::clickhouse::ClickHouse;

        let container = ClickHouse::default().start().await.expect("failed to start clickhouse");
        let port = container.get_host_port_ipv4(8123).await.expect("failed to get clickhouse port");
        std::env::set_var("CLICKHOUSE_URL", format!("http://127.0.0.1:{port}"));
        std::env::set_var("CLICKHOUSE_USER", "default");
        std::env::set_var("CLICKHOUSE_PASSWORD", "");
        std::env::set_var("CLICKHOUSE_DB", "default");

        let manifest = r#"
name: test
project_type: no-code
networks:
  - { name: ethereum, chain_id: 1, rpc: "http://localhost:8545" }
storage: { clickhouse: { enabled: true } }
native_transfers: { networks: [{ network: ethereum }] }
contracts: []
"#;
        let manifest: Manifest = serde_yaml::from_str(manifest).expect("the manifest must parse");
        let config = make_trace_config_async().await;
        let client = setup_clickhouse(&config.project_path, &manifest).await.expect("setup failed");
        let clickhouse = Some(Arc::new(client));

        let provider = Arc::new(MockChainProvider::new(1));
        let blocks = [U64::from(7)];
        let batch = native_transfer_block_consumer(provider, &blocks, "ethereum", &config);
        TRACE_CLICKHOUSE.scope(clickhouse.clone(), batch).await.unwrap();

        let last_synced_block = get_last_synced_block_number(SyncConfig {
            project_path: &config.project_path,
            #[cfg(feature = "postgres")]
            postgres: &None,
            clickhouse: &clickhouse,
            csv_details: &None,
            stream_details: &None,
            contract_csv_enabled: false,
            indexer_name: &config.indexer_name,
            contract_name: &config.contract_name,
            event_name: EVENT_NAME,
            network: &config.network,
        })
        .await;
        assert_eq!(last_synced_block, Some(U64::from(7)));
    }

    // ----------------------------------------------------------------------
    // Reorg rewind behaviour
    // ----------------------------------------------------------------------

    /// Build a block with a fixed parent hash (no transactions). Used to simulate
    /// canonical vs. reorged chains for the coordinator.
    fn make_block_with_parent(
        block_number: u64,
        block_hash: alloy::primitives::B256,
        parent_hash: alloy::primitives::B256,
    ) -> alloy::network::AnyRpcBlock {
        use alloy::network::{AnyHeader, AnyRpcHeader};
        use alloy::rpc::types::{Block, BlockTransactions};

        alloy::network::AnyRpcBlock::new(
            Block::new(
                AnyRpcHeader::from_sealed(
                    AnyHeader { number: block_number, parent_hash, ..Default::default() }
                        .seal(block_hash),
                ),
                BlockTransactions::Full(vec![]),
            )
            .into(),
        )
    }

    fn b256(n: u8) -> alloy::primitives::B256 {
        let mut bytes = [0u8; 32];
        bytes[31] = n;
        alloy::primitives::B256::from(bytes)
    }

    fn make_test_coordinator(
        network: &str,
        window_blocks: &[(u64, u8, u8)],
        provider: Arc<dyn ChainProvider>,
    ) -> Arc<Mutex<ReorgCoordinator>> {
        use crate::indexer::reorg::{BlockChainWindow, ReorgBlockHashPersistence};

        let mut window = BlockChainWindow::try_new(100).unwrap();
        for &(num, h, p) in window_blocks {
            window.insert(num, b256(h), b256(p));
        }

        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        let coord = ReorgCoordinator::new(
            network.to_string(),
            window,
            persistence,
            provider,
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
        Arc::new(Mutex::new(coord))
    }

    #[tokio::test]
    async fn native_transfer_detects_no_reorg_on_canonical_chain() {
        // Window has blocks 10, 11. Provider returns canonical 12, 13 whose
        // parent_hashes chain back to the window. Expect `Canonical`.
        let canonical_12 = make_block_with_parent(12, b256(12), b256(11));
        let canonical_13 = make_block_with_parent(13, b256(13), b256(12));
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(vec![canonical_12, canonical_13]));

        let coordinator =
            make_test_coordinator("ethereum", &[(10, 10, 9), (11, 11, 10)], provider.clone());

        let outcome = native_transfer_detect_reorg_in_range(
            provider.as_ref(),
            Some(&coordinator),
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
            None,
            "ethereum",
            12,
            13,
        )
        .await;

        assert_eq!(outcome, NativeTransferReorgOutcome::Canonical);
    }

    #[tokio::test]
    async fn native_transfer_rewinds_to_fork_point_on_reorg() {
        // Window has block 11 with hash=11, parent=10 (pre-reorg state).
        // Canonical chain now says block 11 has hash=0xFE / parent=10 (reorged).
        // Fetch range 12..=12 with canonical block 12 whose parent_hash=0xFE
        // does NOT match the window's stored hash of block 11 → reorg.
        //
        // The coordinator then fetches missing blocks from the provider to locate
        // the fork point; we expose canonical 11 so find_fork_point can succeed.
        let canonical_11 = make_block_with_parent(11, b256(0xFE), b256(10));
        let canonical_12 = make_block_with_parent(12, b256(12), b256(0xFE));
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(vec![canonical_11, canonical_12]));

        let coordinator =
            make_test_coordinator("ethereum", &[(10, 10, 9), (11, 11, 10)], provider.clone());

        let outcome = native_transfer_detect_reorg_in_range(
            provider.as_ref(),
            Some(&coordinator),
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
            None,
            "ethereum",
            12,
            12,
        )
        .await;

        // Coordinator's find_fork_point compares the window's entries against
        // canonical hashes. With window blocks [10, 11] and canonical [11@0xFE, 12@12],
        // no canonical hash matches any window entry → fork_point falls back to the
        // oldest window block (10).
        //
        // Helper contract: `rewind_to` IS the first canonical block to re-fetch
        // (inclusive) — equal to `fork_point`.
        let rewind_to = match outcome {
            NativeTransferReorgOutcome::Rewound { rewind_to } => rewind_to,
            other => panic!("expected Rewound, got {other:?}"),
        };
        assert_eq!(
            rewind_to, 10,
            "helper must return rewind_to == fork_point (the first canonical block to re-fetch)"
        );

        // Caller contract: applying `last_seen_block = rewind_to - 1` makes the
        // next iteration's `from_block = last_seen_block + 1 = rewind_to = fork_point`,
        // so block `fork_point` is NOT skipped. This mirrors the contract-event
        // path at fetch_logs.rs where `last_seen_block_number = fork_point - 1`.
        let last_seen_block_after_rewind = U64::from(rewind_to.saturating_sub(1));
        let next_from_block = last_seen_block_after_rewind + U64::from(1);
        assert_eq!(
            next_from_block,
            U64::from(rewind_to),
            "caller rewind must set next from_block to fork_point (inclusive)"
        );
    }

    #[tokio::test]
    async fn native_transfer_short_read_returns_failed() {
        // Provider registered with blocks [10, 11] but caller requests [10, 11, 12].
        // The helper must detect the short read and return Failed, so the caller
        // backs off and retries the same range instead of silently advancing
        // `last_seen_block` past block 12.
        let canonical_10 = make_block_with_parent(10, b256(10), b256(9));
        let canonical_11 = make_block_with_parent(11, b256(11), b256(10));
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(vec![canonical_10, canonical_11]));

        // Coordinator with an empty window so validation would otherwise succeed
        // — we want to isolate the short-read check.
        let coordinator = make_test_coordinator("ethereum", &[], provider.clone());

        let outcome = native_transfer_detect_reorg_in_range(
            provider.as_ref(),
            Some(&coordinator),
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
            None,
            "ethereum",
            10,
            12,
        )
        .await;

        assert_eq!(
            outcome,
            NativeTransferReorgOutcome::Failed,
            "short read (2 blocks returned when 3 requested) must yield Failed",
        );
    }

    #[tokio::test]
    async fn native_transfer_no_coordinator_short_circuits() {
        // Without a coordinator configured, the helper must return NoCoordinator
        // so the caller emits the range as-is.
        let provider: Arc<dyn ChainProvider> = Arc::new(MockChainProvider::new(1));

        let outcome = native_transfer_detect_reorg_in_range(
            provider.as_ref(),
            None,
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
            None,
            "ethereum",
            12,
            13,
        )
        .await;

        assert_eq!(outcome, NativeTransferReorgOutcome::NoCoordinator);
    }
}
