use crate::{
    event::{
        callback_registry::{EventResult, TraceCallbackRegistry},
        config::EventProcessingConfig,
        BuildRindexerFilterError, RindexerEventFilter,
    },
    helpers::is_relevant_block,
    indexer::{
        dependency::{ContractEventsDependenciesConfig, EventDependencies},
        fetch_logs::{
            covered_to_block, fetch_logs_stream, EndpointSwitchWatcher, FetchLogsResult,
            FetchedBatch,
        },
        heartbeat::{HeartbeatAction, HeartbeatTracker},
        last_synced::update_progress_and_last_synced_task,
        progress::IndexingEventProgressStatus,
        reorg::{
            detect_and_handle_reorg, event_writer_barrier, reorg_safe_distance_for_chain,
            ReorgContext, ReorgCoordinator,
        },
        task_tracker::{indexing_event_processed, indexing_event_processing},
    },
    is_running,
    metrics::indexing as metrics,
    provider::{ChainProvider, ProviderError},
};
use alloy::primitives::{B256, U64};
use futures::{future::join_all, poll, stream::FuturesUnordered, FutureExt, StreamExt};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, Semaphore},
    task::{JoinError, JoinHandle},
    time::Instant,
};
use tracing::{debug, error, info, warn};

#[derive(thiserror::Error, Debug)]
pub enum ProcessEventError {
    #[error("Could not process logs: {0}")]
    ProcessLogs(#[from] Box<ProviderError>),

    #[error("Could not build filter: {0}")]
    BuildFilterError(#[from] BuildRindexerFilterError),

    #[error("Could not get block number from provider: {0}")]
    ProviderCallError(#[from] ProviderError),
}

/// Processes an event that doesn't have dependencies.
/// First processes historical logs, then starts live indexing if the event is configured for live indexing.
/// This function returns immediately without waiting for the indexing to complete.
pub async fn process_non_blocking_event(
    config: EventProcessingConfig,
    reorg_coordinator: Option<Arc<Mutex<ReorgCoordinator>>>,
    trace_registry: Option<Arc<TraceCallbackRegistry>>,
) -> Result<(), ProcessEventError> {
    debug!("{} - Processing non blocking event", config.info_log_name());

    process_event_logs(Arc::new(config), false, false, reorg_coordinator, trace_registry).await?;

    Ok(())
}

/// Processes historical logs for a blocking event that has dependencies.
/// This function waits for the indexing to complete before returning.
pub async fn process_blocking_event_historical_data(
    config: Arc<EventProcessingConfig>,
) -> Result<(), Box<ProviderError>> {
    debug!("{} - Processing blocking event historical data", config.info_log_name());

    // Historical data processing does not use reorg coordinator — reorgs are only
    // handled during live indexing.
    process_event_logs(config, true, true, None, None).await?;

    Ok(())
}

/// note block_until_indexed:
/// Whether to wait for all indexing tasks to complete for an event before returning
//  (needed for dependency indexing)
async fn process_event_logs(
    config: Arc<EventProcessingConfig>,
    force_no_live_indexing: bool,
    block_until_indexed: bool,
    reorg_coordinator: Option<Arc<Mutex<ReorgCoordinator>>>,
    trace_registry: Option<Arc<TraceCallbackRegistry>>,
) -> Result<(), Box<ProviderError>> {
    // The concurrency with which we can call the trigger. If the indexer is running in-order
    // we can only call one at a time, otherwise we can call multiple in parallel based on what is
    // best for the application.
    //
    // We default to `2`, but the user will ideally override this based on the logic in the handler.
    // TODO: this feature is not safe need to review it
    let callback_concurrency = if config.index_event_in_order() {
        1usize
    } else {
        config.config().callback_concurrency.unwrap_or(1)
    };

    let callback_permits = Arc::new(Semaphore::new(callback_concurrency));

    let mut logs_stream = fetch_logs_stream(
        Arc::clone(&config),
        force_no_live_indexing,
        reorg_coordinator,
        trace_registry,
    );
    // Drain inline so handles don't accumulate during infinite live indexing.
    let mut in_flight: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();
    let mut pending_error: Option<Box<dyn std::error::Error + Send>> = None;

    // Spawn the callback task and either await it (dependency mode) or push
    // it onto `in_flight` for end-of-stream joining. Extracted because we do
    // this 3× (normal coalesced flush, mid-coalesce reorg flush, standalone
    // reorg forward) with byte-identical bodies. In non-blocking mode, drain
    // any already-completed handles inline so they don't accumulate during
    // infinite live indexing.
    async fn dispatch_batch(
        config: &Arc<EventProcessingConfig>,
        permits: &Arc<Semaphore>,
        result: FetchLogsResult,
        is_live: bool,
        block_until_indexed: bool,
        in_flight: &mut FuturesUnordered<JoinHandle<()>>,
    ) -> Result<(), Box<ProviderError>> {
        let task = handle_logs_result(Arc::clone(config), permits.clone(), Ok(result), is_live)
            .await
            .map_err(|e| Box::new(ProviderError::CustomError(e.to_string())))?;
        if block_until_indexed {
            task.await.map_err(|e| Box::new(ProviderError::BatchRequestFailed(e)))?;
        } else {
            in_flight.push(task);
            while let std::task::Poll::Ready(Some(joined)) = poll!(in_flight.next()) {
                joined.map_err(|e| Box::new(ProviderError::BatchRequestFailed(e)))?;
            }
        }
        Ok(())
    }

    'outer: while let Some(result) = logs_stream.next().await {
        if let Some(e) = pending_error.take() {
            return Err(Box::new(ProviderError::CustomError(e.to_string())));
        }

        // Reorg-bearing batches bypass coalescing — the coordinator's rollback
        // semantics require standalone delivery in order.
        let (mut coalesced_logs, mut final_from_block, mut final_to_block, batch_is_live) =
            match result {
                Ok(FetchedBatch { result: fetch_result, is_live }) => {
                    if fetch_result.reorg.is_some() {
                        dispatch_batch(
                            &config,
                            &callback_permits,
                            fetch_result,
                            is_live,
                            block_until_indexed,
                            &mut in_flight,
                        )
                        .await?;
                        continue;
                    }
                    (fetch_result.logs, fetch_result.from_block, fetch_result.to_block, is_live)
                }
                Err(e) => {
                    return Err(Box::new(ProviderError::CustomError(e.to_string())));
                }
            };

        // Drain any additional READY results (non-blocking via now_or_never).
        // SAFETY: tokio mpsc Receiver::recv/poll_recv is cancel-safe — dropping
        // the future without completion does not consume any item from the channel.
        const MAX_COALESCE_LOGS: usize = 5000;
        let mut coalesced_count = 1usize;
        while coalesced_logs.len() < MAX_COALESCE_LOGS {
            match logs_stream.next().now_or_never() {
                Some(Some(Ok(FetchedBatch { result: fetch_result, is_live }))) => {
                    if fetch_result.reorg.is_some() {
                        // Flush coalesced + reorg, then `continue 'outer` to
                        // rebuild coalescing state with fresh block-range vars
                        // (otherwise the stale min/max would poison the next
                        // batch's reported range).
                        dispatch_batch(
                            &config,
                            &callback_permits,
                            FetchLogsResult {
                                logs: std::mem::take(&mut coalesced_logs),
                                from_block: final_from_block,
                                to_block: final_to_block,
                                reorg: None,
                            },
                            batch_is_live,
                            block_until_indexed,
                            &mut in_flight,
                        )
                        .await?;
                        dispatch_batch(
                            &config,
                            &callback_permits,
                            fetch_result,
                            is_live,
                            block_until_indexed,
                            &mut in_flight,
                        )
                        .await?;
                        continue 'outer;
                    }
                    // Never coalesce across the historical→live boundary: a
                    // merged batch carries a single `is_live`, and `live_indexed_only`
                    // streams must not misclassify its events. The producer enqueues
                    // all historical results before any live one, so in practice this
                    // only trips at the single handoff batch. Flush what we have, then
                    // dispatch the phase-changed result standalone.
                    if is_live != batch_is_live {
                        dispatch_batch(
                            &config,
                            &callback_permits,
                            FetchLogsResult {
                                logs: std::mem::take(&mut coalesced_logs),
                                from_block: final_from_block,
                                to_block: final_to_block,
                                reorg: None,
                            },
                            batch_is_live,
                            block_until_indexed,
                            &mut in_flight,
                        )
                        .await?;
                        dispatch_batch(
                            &config,
                            &callback_permits,
                            fetch_result,
                            is_live,
                            block_until_indexed,
                            &mut in_flight,
                        )
                        .await?;
                        continue 'outer;
                    }
                    final_from_block = final_from_block.min(fetch_result.from_block);
                    final_to_block = final_to_block.max(fetch_result.to_block);
                    coalesced_logs.extend(fetch_result.logs);
                    coalesced_count += 1;
                }
                Some(Some(Err(e))) => {
                    pending_error = Some(e);
                    break;
                }
                _ => break,
            }
        }

        if coalesced_count > 1 {
            debug!(
                "{} - Coalesced {} batches into {} logs (blocks {} - {})",
                config.info_log_name(),
                coalesced_count,
                coalesced_logs.len(),
                final_from_block,
                final_to_block
            );
        }

        dispatch_batch(
            &config,
            &callback_permits,
            FetchLogsResult {
                logs: coalesced_logs,
                from_block: final_from_block,
                to_block: final_to_block,
                reorg: None,
            },
            batch_is_live,
            block_until_indexed,
            &mut in_flight,
        )
        .await?;
    }

    // Check for any remaining pending error after stream ends
    if let Some(e) = pending_error.take() {
        return Err(Box::new(ProviderError::CustomError(e.to_string())));
    }

    while let Some(joined) = in_flight.next().await {
        joined.map_err(|e| Box::new(ProviderError::BatchRequestFailed(e)))?;
    }

    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum ProcessContractsEventsWithDependenciesError {
    #[error("{0}")]
    ProcessContractEventsWithDependenciesError(#[from] ProcessContractEventsWithDependenciesError),

    #[error("{0}")]
    JoinError(#[from] JoinError),
}

pub async fn process_contracts_events_with_dependencies(
    contracts_events_config: Vec<ContractEventsDependenciesConfig>,
    trace_registry: Arc<TraceCallbackRegistry>,
) -> Result<(), ProcessContractsEventsWithDependenciesError> {
    let mut handles: Vec<JoinHandle<Result<(), ProcessContractEventsWithDependenciesError>>> =
        Vec::new();

    for contract_events in contracts_events_config {
        let trace_registry = Arc::clone(&trace_registry);
        let handle = tokio::spawn(async move {
            process_contract_events_with_dependencies(
                contract_events.event_dependencies,
                Arc::new(contract_events.events_config),
                contract_events.reorg_coordinators,
                trace_registry,
            )
            .await
        });
        handles.push(handle);
    }

    let results = join_all(handles).await;

    for result in results {
        match result {
            Ok(inner_result) => inner_result?,
            Err(join_error) => {
                return Err(ProcessContractsEventsWithDependenciesError::JoinError(join_error))
            }
        }
    }

    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum ProcessContractEventsWithDependenciesError {
    #[error("Could not process logs: {0}")]
    ProcessLogs(#[from] Box<ProviderError>),

    #[error("Could not build filter: {0}")]
    BuildFilterError(#[from] BuildRindexerFilterError),

    #[error("Event config not found for contract: {0} and event: {1}")]
    EventConfigNotFound(String, String),

    #[error("Could not run all the logs processes {0}")]
    JoinError(#[from] JoinError),
}

#[derive(Clone)]
pub struct OrderedLiveIndexingDetails {
    pub filter: RindexerEventFilter,
    pub last_seen_block_number: U64,
}

async fn process_contract_events_with_dependencies(
    dependencies: EventDependencies,
    events_processing_config: Arc<Vec<Arc<EventProcessingConfig>>>,
    mut reorg_coordinators: HashMap<String, Arc<Mutex<ReorgCoordinator>>>,
    trace_registry: Arc<TraceCallbackRegistry>,
) -> Result<(), ProcessContractEventsWithDependenciesError> {
    let mut stack = vec![dependencies.tree];

    let live_indexing_events =
        Arc::new(Mutex::new(HashMap::<String, EventDependenciesIndexingConfig>::new()));

    while let Some(current_tree) = stack.pop() {
        let mut tasks = vec![];

        for dependency in &current_tree.contract_events {
            // multi network can have many of the same event names so we need to get them all
            let event_processing_configs = events_processing_config
                .iter()
                .filter(|e| {
                    // TODO - this is a hacky way to check if it's a filter event
                    (e.contract_name() == dependency.contract_name
                        || e.contract_name().replace("Filter", "") == dependency.contract_name)
                        && e.event_name() == dependency.event_name
                })
                .cloned()
                .collect::<Vec<Arc<EventProcessingConfig>>>();

            for event_processing_config in event_processing_configs {
                let task = tokio::spawn({
                    let live_indexing_events = Arc::clone(&live_indexing_events);
                    async move {
                        process_blocking_event_historical_data(Arc::clone(
                            &event_processing_config,
                        ))
                        .await?;

                        if event_processing_config.live_indexing() {
                            let network_contract = event_processing_config.network_contract();

                            let mut live_indexing_events = live_indexing_events.lock().await;
                            let entry = live_indexing_events
                                .entry(network_contract.network.clone())
                                .or_insert_with(|| EventDependenciesIndexingConfig {
                                    network: network_contract.network.clone(),
                                    cached_provider: network_contract.cached_provider.clone(),
                                    events: Vec::new(),
                                    reorg_coordinator: None,
                                    trace_registry: None,
                                });

                            let rindexer_event_filter =
                                event_processing_config.to_event_filter()?;

                            entry.events.push((
                                Arc::clone(&event_processing_config),
                                rindexer_event_filter,
                            ));
                        }

                        Ok::<(), ProcessContractEventsWithDependenciesError>(())
                    }
                });
                tasks.push(task);
            }
        }

        let results = join_all(tasks).await;
        for result in results {
            match result {
                Ok(result) => match result {
                    Ok(_) => {}
                    Err(e) => {
                        error!("Error processing logs due to dependencies error: {:?}", e);
                        return Err(e);
                    }
                },
                Err(e) => {
                    error!("Error processing logs: {:?}", e);
                    return Err(ProcessContractEventsWithDependenciesError::JoinError(e));
                }
            }
        }

        // If there are more dependencies to process, push the next level onto the stack
        if let Some(next_tree) = &*current_tree.then {
            stack.push(Arc::clone(next_tree));
        }
    }

    let mut live_indexing_events = live_indexing_events.lock().await;
    if live_indexing_events.is_empty() {
        return Ok(());
    }

    // Inject per-network reorg coordinators into the live indexing configs
    for (network, coordinator) in reorg_coordinators.drain() {
        if let Some(config) = live_indexing_events.get_mut(&network) {
            config.reorg_coordinator = Some(coordinator);
        }
    }

    // Share the trace registry so contract-event reorg detection also fires any
    // `on_reorg` callbacks registered on the trace path.
    for config in live_indexing_events.values_mut() {
        config.trace_registry = Some(Arc::clone(&trace_registry));
    }

    let live_indexing_tasks = live_indexing_events
        .drain()
        .map(|(_, config)| tokio::spawn(live_indexing_for_contract_event_dependencies(config)))
        .collect::<Vec<_>>();

    futures::future::try_join_all(live_indexing_tasks).await?;

    Ok(())
}

pub struct EventDependenciesIndexingConfig {
    pub network: String,
    pub cached_provider: Arc<dyn ChainProvider>,
    pub events: Vec<(Arc<EventProcessingConfig>, RindexerEventFilter)>,
    pub reorg_coordinator: Option<Arc<Mutex<ReorgCoordinator>>>,
    /// Trace registry so `on_reorg` callbacks registered on the trace path also
    /// fire when a reorg is detected by the contract-event pipeline.
    pub trace_registry: Option<Arc<TraceCallbackRegistry>>,
}

// TODO - this is a similar to live_indexing_stream but has to be a bit different we should merge
// code
#[allow(clippy::type_complexity)]
async fn live_indexing_for_contract_event_dependencies(
    EventDependenciesIndexingConfig {
        cached_provider,
        events,
        network,
        reorg_coordinator,
        trace_registry,
    }: EventDependenciesIndexingConfig,
) {
    debug!(
        "Live indexing events on {} in order: {}",
        network,
        events
            .iter()
            .map(|(config, _)| format!("{}::{}", config.contract_name(), config.event_name()))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let mut ordering_live_indexing_details_map: HashMap<
        B256,
        Arc<Mutex<OrderedLiveIndexingDetails>>,
    > = HashMap::with_capacity(events.len());

    for (config, event_filter) in events.iter() {
        let mut filter = event_filter.clone();
        let next_block_number =
            std::cmp::max(filter.from_block(), filter.to_block().saturating_add(U64::from(1)));
        let last_seen_block_number = next_block_number.saturating_sub(U64::from(1));

        filter = filter.set_from_block(next_block_number).set_to_block(next_block_number);

        ordering_live_indexing_details_map.insert(
            config.processor_id(),
            Arc::new(Mutex::new(OrderedLiveIndexingDetails { filter, last_seen_block_number })),
        );
    }

    let mut heartbeat = HeartbeatTracker::new(cached_provider.block_poll_frequency());
    let mut switch_watcher = EndpointSwitchWatcher::new(cached_provider.as_ref());
    let target_iteration_duration = Duration::from_millis(200);
    let callback_permits = Arc::new(Semaphore::new(1));

    // Use the first event's cancel_token -- all events in this generation share the same token.
    let generation_cancel = events.first().map(|(config, _)| config.cancel_token().clone());

    let reorg_coordinator = reorg_coordinator;
    let writer_barrier = event_writer_barrier(&network);

    let (config, _) = events
        .first()
        .expect("live_indexing_for_contract_event_dependencies called with no events");
    #[cfg(feature = "postgres")]
    let pg_client = config.postgres();
    #[cfg(feature = "clickhouse")]
    let ch_client = config.clickhouse();
    let event_registry = config.registry();

    loop {
        if !is_running() {
            break;
        }
        if generation_cancel.as_ref().is_some_and(|t| t.is_cancelled()) {
            info!("Hot-reload: generation cancelled, stopping live indexing for {}", network);
            break;
        }

        let iteration_start = Instant::now();

        // A probe can fail the transport over between iterations. Suspend
        // reorg hash validation before the next tip is compared against the
        // window the previous endpoint built.
        if switch_watcher.switched(cached_provider.as_ref()) {
            if let Some(coordinator) = reorg_coordinator.as_ref() {
                coordinator.lock().await.suspend_for_endpoint_switch();
            }
            info!(
                "{} - RPC endpoint switched - suspending reorg window validation until the new endpoint catches up",
                network
            );
        }

        // a consistent latest block number across all events in the batch is required to avoid race conditions
        let latest_block = match cached_provider.get_latest_block().await {
            Ok(Some(block)) => block,
            Ok(None) => {
                error!("Empty latest block returned from provider, will try again in 200ms");

                tokio::time::sleep(Duration::from_millis(200)).await;

                continue;
            }
            Err(error) => {
                error!(
                    "Failed to get latest block, will try again in 1 second - error: {}",
                    error.to_string()
                );

                tokio::time::sleep(Duration::from_secs(1)).await;

                continue;
            }
        };

        // The call above can itself fail over. Suspend before reorg
        // validation so a lagging replacement's tip is not compared against
        // the previous endpoint's window.
        if switch_watcher.switched(cached_provider.as_ref()) {
            if let Some(coordinator) = reorg_coordinator.as_ref() {
                coordinator.lock().await.suspend_for_endpoint_switch();
            }
            info!(
                "{} - RPC endpoint switched during latest-block fetch - suspending reorg window validation until the new endpoint catches up",
                network
            );
        }

        // Reorg detection: validate head and parent hashes via coordinator
        if let Some(coordinator) = reorg_coordinator.as_ref() {
            let log_prefix = format!("{} - {}", network, IndexingEventProgressStatus::live_log());
            let reorg_ctx = ReorgContext {
                #[cfg(feature = "postgres")]
                postgres: pg_client.as_deref(),
                #[cfg(feature = "clickhouse")]
                clickhouse: ch_client.as_ref(),
                registry: Some(&event_registry),
                trace_registry: trace_registry.as_deref(),
            };
            // Mutex held across reorg handling (DB rollback, stream publishes
            // in parallel, user on_reorg callback firing). On a real reorg
            // this blocks the other indexing path for the duration of
            // handle_reorg, which is acceptable for isolation. If latency
            // becomes a concern, move handle_reorg out of the hot path.
            let mut guard = coordinator.lock().await;
            match detect_and_handle_reorg(
                &mut guard,
                latest_block.header.number,
                latest_block.header.hash,
                latest_block.header.parent_hash,
                &log_prefix,
                &reorg_ctx,
            )
            .await
            {
                Ok(Some(fork_point)) => {
                    // Rewind all event filters to re-fetch logs for the corrected blocks
                    for (config, _) in events.iter() {
                        let mut details = ordering_live_indexing_details_map
                            .get(&config.processor_id())
                            .expect("Failed to get ordering_live_indexing_details_map")
                            .lock()
                            .await;
                        details.filter =
                            details.filter.clone().set_from_block(U64::from(fork_point));
                        details.last_seen_block_number = U64::from(fork_point.saturating_sub(1));
                    }
                    continue;
                }
                Ok(None) => {}
                Err(e) => {
                    error!("{} - Reorg handling failed, pausing before retry: {:?}", network, e);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            }
        }

        let latest_block_number = U64::from(latest_block.header.number);

        match heartbeat.tick(latest_block_number) {
            HeartbeatAction::Silent => {}
            HeartbeatAction::Alive => {
                info!(
                    "{} - {} - Indexing alive - chain tip {}",
                    network,
                    IndexingEventProgressStatus::live_log(),
                    latest_block_number
                );
            }
            HeartbeatAction::Stalled => {
                warn!(
                    "{} - {} - RPC tip has not advanced past block {} in the last {} seconds",
                    network,
                    IndexingEventProgressStatus::live_log(),
                    latest_block_number,
                    heartbeat.stall_timeout().as_secs()
                );
                cached_provider.flag_active_endpoint_degraded(&format!(
                    "chain tip stalled at block {latest_block_number} for 5 minutes"
                ));
            }
        }

        for (config, _) in events.iter() {
            let mut ordering_live_indexing_details = ordering_live_indexing_details_map
                .get(&config.processor_id())
                .expect("Failed to get ordering_live_indexing_details_map")
                .lock()
                .await
                .clone();

            if ordering_live_indexing_details.last_seen_block_number == latest_block_number {
                debug!(
                    "{} - {} - No new blocks to process...",
                    &config.info_log_name(),
                    IndexingEventProgressStatus::live_log()
                );
                continue;
            }
            debug!(
                "{} - {} - New block seen {} - Last seen block {}",
                &config.info_log_name(),
                IndexingEventProgressStatus::live_log(),
                latest_block_number,
                ordering_live_indexing_details.last_seen_block_number
            );
            let reorg_safe_distance = &config.indexing_distance_from_head();
            let safe_block_number = latest_block_number.saturating_sub(*reorg_safe_distance);
            let from_block = ordering_live_indexing_details.filter.from_block();

            // check reorg distance and skip if not safe
            if from_block > safe_block_number {
                if reorg_safe_distance.is_zero() {
                    let block_distance = from_block - latest_block_number;
                    let is_outside_reorg_range = block_distance
                        > reorg_safe_distance_for_chain(cached_provider.chain().id());

                    // it should never get under normal conditions outside the reorg range,
                    // therefore, we log an error as means RPC state is not in sync with the blockchain
                    if is_outside_reorg_range {
                        error!(
                            "{} - {} - RPC has gone back on latest block: rpc returned {}, last seen: {}",
                            &config.info_log_name(),
                            IndexingEventProgressStatus::live_log(),
                            latest_block_number,
                            from_block
                        );
                    } else {
                        info!(
                            "{} - {} - RPC has gone back on latest block: rpc returned {}, last seen: {}",
                            &config.info_log_name(),
                            IndexingEventProgressStatus::live_log(),
                            latest_block_number,
                            from_block
                        );
                    }

                    continue;
                } else {
                    debug!(
                        "{} - {} - not in safe reorg block range yet block: {} > range: {}",
                        &config.info_log_name(),
                        IndexingEventProgressStatus::live_log(),
                        from_block,
                        safe_block_number
                    );
                    continue;
                }
            }

            let to_block = safe_block_number;
            // The bloom-filter shortcut only applies when the single block
            // we're about to fetch IS `latest_block`. With
            // `reorg_safe_distance > 0` the processed block lags behind the
            // tip, so using `latest_block`'s bloom is wrong — and if the tip
            // happens to be empty it would falsely skip a block that actually
            // has matching logs.
            let bloom_check_applies = from_block == U64::from(latest_block.header.number)
                && from_block == to_block
                && !config.network_contract().disable_logs_bloom_checks;
            if bloom_check_applies
                && !is_relevant_block(
                    &ordering_live_indexing_details.filter.contract_addresses().await,
                    &config.topic_id(),
                    &latest_block,
                )
            {
                debug!(
                    "{} - {} - Skipping block {} as it's not relevant",
                    &config.info_log_name(),
                    IndexingEventProgressStatus::live_log(),
                    from_block
                );
                debug!(
                    "{} - {} - Did not need to hit RPC as no events in {} block - LogsBloom for block checked",
                    &config.info_log_name(),
                    IndexingEventProgressStatus::live_log(),
                    from_block
                );

                ordering_live_indexing_details.filter =
                    ordering_live_indexing_details.filter.set_from_block(to_block + U64::from(1));

                ordering_live_indexing_details.last_seen_block_number = to_block;
                *ordering_live_indexing_details_map
                    .get(&config.processor_id())
                    .expect("Failed to get ordering_live_indexing_details_map")
                    .lock()
                    .await = ordering_live_indexing_details;

                // No event task spawns on this skip path, but the checkpoint write below
                // must still be tracked so graceful shutdown waits for it.
                let _writer_guard = writer_barrier.read().await;
                indexing_event_processing();
                update_progress_and_last_synced_task(
                    Arc::clone(config),
                    to_block,
                    indexing_event_processed,
                )
                .await;
                continue;
            }

            ordering_live_indexing_details.filter =
                ordering_live_indexing_details.filter.set_to_block(to_block);

            debug!(
                "{} - {} - Processing live filter: {:?}",
                &config.info_log_name(),
                IndexingEventProgressStatus::live_log(),
                ordering_live_indexing_details.filter
            );

            let logs_result =
                cached_provider.get_logs(&ordering_live_indexing_details.filter).await;
            // The range was sized from the tip at the start of this iteration.
            // A failover inside get_logs can return an empty set for blocks the
            // replacement has not reached. Discard it and leave every event's
            // cursor where it is; the next iteration recomputes from the new tip.
            // Breaking also stops later events in this batch from accepting a
            // range that was computed against the old tip after the switch.
            if switch_watcher.switched(cached_provider.as_ref()) {
                if let Some(coordinator) = reorg_coordinator.as_ref() {
                    coordinator.lock().await.suspend_for_endpoint_switch();
                }
                info!(
                    "{} - RPC endpoint switched during eth_getLogs for blocks {}-{}; discarding the result and retrying",
                    config.info_log_name(),
                    from_block,
                    to_block
                );
                break;
            }

            match logs_result {
                Ok(logs) => {
                    debug!(
                        "{} - {} - Live id {} topic_id {}, Logs: {} from {} to {}",
                        &config.info_log_name(),
                        IndexingEventProgressStatus::live_log(),
                        &config.processor_id(),
                        &config.topic_id(),
                        logs.len(),
                        from_block,
                        to_block
                    );

                    debug!(
                        "{} - {} - Fetched {} event logs - blocks: {} - {}",
                        &config.info_log_name(),
                        IndexingEventProgressStatus::live_log(),
                        logs.len(),
                        from_block,
                        to_block
                    );

                    // Filter out removed logs — the coordinator handles reorg detection.
                    let logs: Vec<_> = logs.into_iter().filter(|l| !l.removed).collect();

                    let logs_empty = logs.is_empty();
                    // clone here over the full logs way less overhead
                    let last_log = logs.last().cloned();
                    let covered_to = covered_to_block(&logs, to_block);

                    let fetched_logs =
                        Ok(FetchLogsResult { logs, from_block, to_block: covered_to, reorg: None });

                    // Dependency-ordered live indexing: this path only runs for the
                    // live pass, so tag the batch live.
                    let result = handle_logs_result(
                        Arc::clone(config),
                        callback_permits.clone(),
                        fetched_logs,
                        true,
                    )
                    .await;

                    match result {
                        Ok(task) => {
                            let complete = task.await;
                            if let Err(e) = complete {
                                error!(
                                    "{} - {} - Error indexing task: {} - will try again in 200ms",
                                    &config.info_log_name(),
                                    IndexingEventProgressStatus::live_log(),
                                    e
                                );
                                break;
                            }
                            ordering_live_indexing_details.last_seen_block_number = to_block;
                            if logs_empty {
                                ordering_live_indexing_details.filter =
                                    ordering_live_indexing_details
                                        .filter
                                        .set_from_block(to_block + U64::from(1));
                                debug!(
                                    "{} - {} - No events found between blocks {} - {}",
                                    &config.info_log_name(),
                                    IndexingEventProgressStatus::live_log(),
                                    from_block,
                                    to_block
                                );
                            } else if let Some(last_log) = last_log {
                                if let Some(last_log_block_number) = last_log.block_number {
                                    ordering_live_indexing_details.filter =
                                        ordering_live_indexing_details
                                            .filter
                                            .set_from_block(U64::from(last_log_block_number + 1));
                                } else {
                                    error!("Failed to get last log block number the provider returned null (should never happen) - try again in 200ms");
                                }
                            }

                            *ordering_live_indexing_details_map
                                .get(&config.processor_id())
                                .expect("Failed to get ordering_live_indexing_details_map")
                                .lock()
                                .await = ordering_live_indexing_details;
                        }
                        Err(err) => {
                            error!(
                                "{} - {} - Error fetching logs: {} - will try again in 200ms",
                                &config.info_log_name(),
                                IndexingEventProgressStatus::live_log(),
                                err
                            );
                            break;
                        }
                    }
                }
                Err(err) => {
                    error!(
                        "{} - {} - Error fetching logs: {} - will try again in 200ms",
                        &config.info_log_name(),
                        IndexingEventProgressStatus::live_log(),
                        err
                    );
                    break;
                }
            }
        }

        let elapsed = iteration_start.elapsed();
        if elapsed < target_iteration_duration {
            tokio::time::sleep(target_iteration_duration - elapsed).await;
        }
    }
}

async fn trigger_event(
    config: Arc<EventProcessingConfig>,
    fn_data: Vec<EventResult>,
    to_block: U64,
) {
    indexing_event_processing();

    // Record events processed metric
    let event_count = fn_data.len() as u64;
    if event_count > 0 {
        metrics::record_events_indexed(
            &config.network_contract().network,
            &config.contract_name(),
            &config.event_name(),
            event_count,
            to_block.to::<u64>(),
            None, // Latest chain block updated elsewhere
        );
    }

    let should_update_progress = if fn_data.is_empty() {
        #[allow(clippy::needless_bool)]
        if !is_running() || config.cancel_token().is_cancelled() {
            false
        } else {
            true
        }
    } else {
        config.trigger_event(fn_data.clone()).await.is_ok()
    };

    if should_update_progress {
        // Double-index race NOTE: for the no-code POSTGRES-sole-sink path this is
        // closed — no_code_callback commits [batch + rindexer_internal cursor] in
        // ONE transaction (insert_bulk_with_cursor), so this async advance is only
        // the empty-range / tail bump (monotonic guard makes it a no-op otherwise).
        // The race window still exists for: ClickHouse/CSV(-alongside-PG) and
        // streams/chat configs (deliberately kept legacy — see atomic_pg_cursor
        // in no_code.rs), custom Rust handlers, the trace path (its outer
        // advance ignores the callback result), and factory discovery events
        // (child-address bookkeeping commits after the callback).
        update_progress_and_last_synced_task(config, to_block, indexing_event_processed).await;
    } else {
        indexing_event_processed();
    }
}

async fn handle_logs_result(
    config: Arc<EventProcessingConfig>,
    callback_permits: Arc<Semaphore>,
    result: Result<FetchLogsResult, Box<dyn std::error::Error + Send>>,
    // Phase of this specific batch, carried alongside the result by the producer:
    // historical backfill is `false`, the live-indexing pass is `true`. This is NOT
    // `config.live_indexing()` — that is a static property that is already `true`
    // during a live contract's historical backfill.
    is_live: bool,
) -> Result<JoinHandle<()>, Box<dyn std::error::Error + Send>> {
    match result {
        Ok(result) => {
            // Reorg signal from reth ExEx — the coordinator handles rollback,
            // so we just skip processing these empty results.
            if result.reorg.is_some() {
                return Ok(tokio::spawn(async {}));
            }

            let live = is_live;

            let writer_guard =
                event_writer_barrier(&config.network_contract().network).read_owned().await;

            debug!("{} - Processing {} logs", config.info_log_name(), result.logs.len());

            let fn_data = result
                .logs
                .into_iter()
                .map(|log| {
                    EventResult::new(
                        Arc::clone(&config.network_contract()),
                        log,
                        result.from_block,
                        result.to_block,
                    )
                })
                .collect::<Vec<_>>();

            if let Ok(permit) = callback_permits.clone().acquire_owned().await {
                let task = tokio::spawn(async move {
                    let _writer_guard = writer_guard;
                    crate::indexing_phase::with_indexing_phase(live, async move {
                        trigger_event(config, fn_data, result.to_block).await;
                        drop(permit);
                    })
                    .await;
                });

                Ok(task)
            } else {
                let _writer_guard = writer_guard;
                crate::indexing_phase::with_indexing_phase(live, async move {
                    trigger_event(config, fn_data, result.to_block).await;
                })
                .await;
                Ok(tokio::spawn(async {}))
            }
        }
        Err(e) => {
            error!(
                "[{}] - {} - {} - Error fetching logs: {}",
                config.network_contract().network,
                config.event_name(),
                IndexingEventProgressStatus::live_log(),
                e
            );
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    //! Regression tests for the in-flight `JoinHandle` handling in
    //! `process_event_logs`. Each test exercises the exact pattern used
    //! there (push + non-blocking drain + final await-drain) so a future
    //! refactor that silently reintroduces the leak will trip a test.

    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::task::Poll;

    #[tokio::test]
    async fn inline_drain_keeps_queue_bounded_under_live_indexing() {
        let mut in_flight: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();
        let completed = Arc::new(AtomicUsize::new(0));
        let mut drained_inline = 0usize;

        for _ in 0..500 {
            let completed = Arc::clone(&completed);
            in_flight.push(tokio::spawn(async move {
                completed.fetch_add(1, Ordering::SeqCst);
            }));
            tokio::task::yield_now().await;
            while let Poll::Ready(Some(joined)) = poll!(in_flight.next()) {
                joined.expect("task should not fail");
                drained_inline += 1;
            }
        }

        while let Some(joined) = in_flight.next().await {
            joined.expect("task should not fail");
        }

        assert!(
            drained_inline > 0,
            "inline drain never observed a completed task; test did not exercise the live drain path"
        );
        assert_eq!(completed.load(Ordering::SeqCst), 500, "all spawned tasks should complete");
        assert_eq!(in_flight.len(), 0, "final drain should empty the queue");
    }

    #[tokio::test]
    async fn final_drain_awaits_pending_tasks_after_stream_ends() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut in_flight: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();
        in_flight.push(tokio::spawn(async move {
            rx.await.expect("oneshot sender dropped");
        }));

        while let Poll::Ready(Some(joined)) = poll!(in_flight.next()) {
            joined.expect("task should not fail");
        }
        assert_eq!(in_flight.len(), 1, "non-blocking drain must leave pending tasks in place");

        tx.send(()).expect("receiver dropped");
        while let Some(joined) = in_flight.next().await {
            joined.expect("task should not fail");
        }
        assert_eq!(in_flight.len(), 0);
    }

    #[tokio::test]
    async fn panic_in_spawned_task_surfaces_as_join_error() {
        let mut in_flight: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();
        in_flight.push(tokio::spawn(async { panic!("boom") }));

        let result = in_flight.next().await.expect("task should complete");
        let err = result.expect_err("panicking task should yield a JoinError");
        assert!(err.is_panic(), "expected panic cause, got: {err:?}");
    }

    /// The mid-coalesce reorg flush (2cd5c7de) does two dispatches back-to-back
    /// on the same `in_flight` queue, then `continue 'outer` to reset the
    /// coalescing block-range state. This test exercises that exact pattern:
    /// push the pre-reorg coalesced batch, push the reorg batch, then enter a
    /// fresh outer iteration that continues pushing on the same queue. No
    /// task may be lost, duplicated, or surface in the wrong order.
    #[tokio::test]
    async fn mid_coalesce_reorg_flush_drains_both_dispatches_and_continues() {
        // Mirrors `dispatch_batch`'s non-blocking branch: push a task, then
        // drain whatever's already ready inline. Free helper so each callsite
        // below reads as one `dispatch(...)` call.
        async fn dispatch(
            queue: &mut FuturesUnordered<JoinHandle<()>>,
            order: Arc<std::sync::Mutex<Vec<u32>>>,
            tag: u32,
        ) {
            queue.push(tokio::spawn(async move {
                // Yield so the scheduler has a chance to interleave pushes
                // and drains — this is what makes the drain-path realistic.
                tokio::task::yield_now().await;
                order.lock().unwrap().push(tag);
            }));
            while let Poll::Ready(Some(joined)) = poll!(queue.next()) {
                joined.expect("dispatched task should not fail");
            }
        }

        let mut in_flight: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();
        let order: Arc<std::sync::Mutex<Vec<u32>>> = Arc::new(std::sync::Mutex::new(Vec::new()));

        // ---- Pre-reorg coalesced window: 5 dispatches. ----
        for tag in 0..5u32 {
            dispatch(&mut in_flight, Arc::clone(&order), tag).await;
        }

        // ---- Mid-coalesce reorg: flush the coalesced batch, then the reorg.
        // Both pushes hit the SAME in_flight queue with the inline drain in
        // between — exactly what the `continue 'outer` path does. ----
        dispatch(&mut in_flight, Arc::clone(&order), 100).await; // coalesced flush
        dispatch(&mut in_flight, Arc::clone(&order), 101).await; // reorg forward

        // ---- `continue 'outer`: a fresh outer iteration starts, reusing
        // the same in_flight queue but with fresh coalescing state. ----
        for tag in 200..205u32 {
            dispatch(&mut in_flight, Arc::clone(&order), tag).await;
        }

        // Final drain after the outer loop exits.
        while let Some(joined) = in_flight.next().await {
            joined.expect("final-drain task should not fail");
        }

        let completed = order.lock().unwrap().clone();
        assert_eq!(in_flight.len(), 0, "final drain must empty the queue");
        assert_eq!(
            completed.len(),
            12,
            "all 5 pre-reorg + 2 reorg-flush + 5 post-reset dispatches must complete, got {completed:?}"
        );

        // Every dispatched tag must appear exactly once — duplicates would
        // mean a handle surfaced twice; omissions would mean a handle was
        // dropped by the drain.
        let seen: std::collections::BTreeSet<u32> = completed.iter().copied().collect();
        assert_eq!(seen.len(), completed.len(), "duplicate completions: {completed:?}");
        for expected in (0..5).chain([100, 101]).chain(200..205) {
            assert!(seen.contains(&expected), "missing dispatch for tag {expected}: {completed:?}");
        }
    }

    /// `(found_in_request.from_block, found_in_request.to_block, log block)` per result.
    type Reported = Arc<std::sync::Mutex<Vec<(U64, U64, u64)>>>;

    /// A mock chain with a block for each of `blocks` and a log in each of `log_blocks`.
    fn chain_with_logs(
        blocks: std::ops::RangeInclusive<u64>,
        log_blocks: &[u64],
    ) -> Arc<crate::provider::mock::MockChainProvider> {
        use alloy::{
            network::{AnyHeader, AnyRpcBlock, AnyRpcHeader},
            primitives::{Address, Bytes, Log as PrimitiveLog, LogData},
            rpc::types::{Block, BlockTransactions, Log},
        };

        let logs = log_blocks
            .iter()
            .map(|&block| Log {
                inner: PrimitiveLog {
                    address: Address::ZERO,
                    data: LogData::new_unchecked(vec![], Bytes::new()),
                },
                block_hash: Some(B256::repeat_byte(1)),
                block_number: Some(block),
                block_timestamp: None,
                transaction_hash: Some(B256::repeat_byte(2)),
                transaction_index: Some(0),
                log_index: Some(0),
                removed: false,
            })
            .collect();
        let blocks = blocks
            .map(|number| {
                AnyRpcBlock::new(
                    Block::new(
                        AnyRpcHeader::from_sealed(
                            AnyHeader { number, ..Default::default() }.seal(B256::repeat_byte(3)),
                        ),
                        BlockTransactions::Full(vec![]),
                    )
                    .into(),
                )
            })
            .collect();
        Arc::new(
            crate::provider::mock::MockChainProvider::new(1).with_blocks(blocks).with_logs(logs),
        )
    }

    /// One event over `start_block..=end_block` on `provider`. The handler records
    /// what it is handed into `reported` and cancels the generation once it sees a
    /// log at or after `stop_at`.
    async fn test_event(
        provider: Arc<dyn ChainProvider>,
        start_block: u64,
        end_block: u64,
        live_indexing: bool,
        index_event_in_order: bool,
        reported: &Reported,
        stop_at: u64,
    ) -> EventProcessingConfig {
        use crate::{
            blockclock::BlockClock,
            event::{
                callback_registry::{EventCallbackRegistry, EventCallbackRegistryInformation},
                config::ContractEventProcessingConfig,
                contract_setup::{
                    AddressDetails, ContractInformation, IndexingContractSetup, NetworkContract,
                },
            },
            indexer::IndexingEventsProgressState,
            manifest::config::Config,
            types::single_or_array::StringOrArray,
        };
        use alloy::{primitives::Address, rpc::types::ValueOrArray};
        use std::path::PathBuf;
        use tokio_util::sync::CancellationToken;

        let network_contract = NetworkContract {
            id: "test-network-contract".to_string(),
            network: "test-network".to_string(),
            indexing_contract_setup: IndexingContractSetup::Address(AddressDetails {
                address: ValueOrArray::Value(Address::ZERO),
                indexed_filters: None,
            }),
            cached_provider: Arc::clone(&provider),
            block_clock: BlockClock::new(None, None, Arc::clone(&provider)),
            decoder: Arc::new(|_, _| Arc::new(()) as Arc<dyn std::any::Any + Send + Sync>),
            start_block: Some(U64::from(start_block)),
            end_block: None,
            // The mock blocks carry no logs bloom.
            disable_logs_bloom_checks: true,
        };

        let cancel_token = CancellationToken::new();
        let mut registry = EventCallbackRegistry::new();
        registry.register_event(EventCallbackRegistryInformation {
            id: "test-event".to_string(),
            indexer_name: "test-indexer".to_string(),
            topic_id: B256::ZERO,
            event_name: "TestEvent".to_string(),
            index_event_in_order,
            contract: ContractInformation {
                name: "test-contract".to_string(),
                details: vec![network_contract.clone()],
                abi: StringOrArray::Single(String::new()),
                reorg_safe_distance: None,
            },
            callback: {
                let reported = Arc::clone(reported);
                let cancel_token = cancel_token.clone();
                Arc::new(move |results: Vec<EventResult>| {
                    let delivered: Vec<_> = results
                        .iter()
                        .map(|r| {
                            (
                                r.found_in_request.from_block,
                                r.found_in_request.to_block,
                                r.tx_information.block_number,
                            )
                        })
                        .collect();
                    if delivered.iter().any(|(_, _, block)| *block >= stop_at) {
                        cancel_token.cancel();
                    }
                    reported.lock().unwrap().extend(delivered);
                    Box::pin(async { Ok(()) })
                })
            },
            tables: Arc::new(vec![]),
            reorg_sender: None,
            streams_clients: Arc::new(None),
            providers: Arc::new(HashMap::new()),
            constants: Arc::new(HashMap::new()),
            multicall_addresses: Arc::new(HashMap::new()),
        });

        EventProcessingConfig::ContractEventProcessing(ContractEventProcessingConfig {
            id: "test-event".to_string(),
            project_path: PathBuf::new(),
            indexer_name: "test-indexer".to_string(),
            contract_name: "test-contract".to_string(),
            topic_id: B256::ZERO,
            event_name: "TestEvent".to_string(),
            config: Config::default(),
            network_contract: Arc::new(network_contract),
            timestamps: false,
            start_block: U64::from(start_block),
            end_block: U64::from(end_block),
            registry: Arc::new(registry),
            progress: IndexingEventsProgressState::monitor(&[], &[], None).await,
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            csv_details: None,
            stream_last_synced_block_file_path: None,
            index_event_in_order,
            live_indexing,
            indexing_distance_from_head: U64::ZERO,
            cancel_token,
            tables: Arc::new(vec![]),
            reorg_sender: None,
            streams_clients: Arc::new(None),
            contract_abi: None,
            providers: Arc::new(HashMap::new()),
            constants: Arc::new(HashMap::new()),
            multicall_addresses: Arc::new(HashMap::new()),
        })
    }

    fn single_event_dependencies() -> EventDependencies {
        EventDependencies {
            tree: Arc::new(crate::indexer::dependency::EventsDependencyTree::new(vec![
                crate::event::contract_setup::ContractEventMapping {
                    contract_name: "test-contract".to_string(),
                    event_name: "TestEvent".to_string(),
                },
            ])),
            dependency_events: vec![],
        }
    }

    fn delivered_log_blocks(reported: &Reported) -> Vec<u64> {
        reported.lock().unwrap().iter().map(|(_, _, block)| *block).collect()
    }

    /// The window ends at `TIP` but its last log is in `TIP - 2`, so the next fetch
    /// starts from `TIP - 1`. The handler must not be told the batch covers `TIP`.
    #[tokio::test(start_paused = true)]
    async fn ordered_live_batch_with_logs_reports_only_through_its_last_log_block() {
        const TIP: u64 = 603;
        let provider = chain_with_logs(TIP..=TIP, &[TIP - 2]);
        let reported = Reported::default();
        let config = Arc::new(
            test_event(provider.clone(), TIP - 4, TIP - 4, true, true, &reported, 0).await,
        );
        let filter = RindexerEventFilter::empty_for_test()
            .set_from_block(U64::from(TIP - 4))
            .set_to_block(U64::from(TIP - 4));

        tokio::time::timeout(
            Duration::from_secs(10),
            live_indexing_for_contract_event_dependencies(EventDependenciesIndexingConfig {
                network: "test-network".to_string(),
                cached_provider: provider,
                events: vec![(config, filter)],
                reorg_coordinator: None,
                trace_registry: None,
            }),
        )
        .await
        .expect("the loop stops once the handler cancels the generation");

        assert_eq!(
            *reported.lock().unwrap(),
            vec![(U64::from(TIP - 3), U64::from(TIP - 2), TIP - 2)]
        );
    }

    // Historic resync ends at the head `N`; the live pass then starts at `N + 1`,
    // which does not exist yet. Across both passes the handler must get the log
    // in `N` once, nothing while the head stays at `N`, then the log in `N + 1`.
    const N: u64 = 156;

    #[tokio::test(start_paused = true)]
    async fn ordered_historic_then_live_hands_each_block_over_once() {
        let provider = chain_with_logs(N - 1..=N + 1, &[N, N + 1]);
        provider.set_head(N);
        let reported = Reported::default();

        let historic = test_event(provider.clone(), N - 1, N, false, true, &reported, N + 1).await;
        process_contract_events_with_dependencies(
            single_event_dependencies(),
            Arc::new(vec![Arc::new(historic)]),
            HashMap::new(),
            Arc::new(TraceCallbackRegistry::new()),
        )
        .await
        .expect("historic pass");
        assert_eq!(delivered_log_blocks(&reported), vec![N]);

        let live = test_event(provider.clone(), N + 1, N, true, true, &reported, N + 1).await;
        let live_pass = tokio::spawn(process_contract_events_with_dependencies(
            single_event_dependencies(),
            Arc::new(vec![Arc::new(live)]),
            HashMap::new(),
            Arc::new(TraceCallbackRegistry::new()),
        ));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!live_pass.is_finished(), "live pass waits for the next block");
        assert_eq!(delivered_log_blocks(&reported), vec![N]);

        provider.set_head(N + 1);
        tokio::time::timeout(Duration::from_secs(10), live_pass)
            .await
            .expect("the live pass stops once the handler cancels the generation")
            .expect("live pass task")
            .expect("live pass");
        assert_eq!(delivered_log_blocks(&reported), vec![N, N + 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn plain_historic_then_live_hands_each_block_over_once() {
        let provider = chain_with_logs(N - 1..=N + 1, &[N, N + 1]);
        provider.set_head(N);
        let reported = Reported::default();

        let historic = test_event(provider.clone(), N - 1, N, false, false, &reported, N + 1).await;
        process_non_blocking_event(historic, None, None).await.expect("historic pass");
        assert_eq!(delivered_log_blocks(&reported), vec![N]);

        let live = test_event(provider.clone(), N + 1, N, true, false, &reported, N + 1).await;
        let live_pass = tokio::spawn(process_non_blocking_event(live, None, None));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!live_pass.is_finished(), "live pass waits for the next block");
        assert_eq!(delivered_log_blocks(&reported), vec![N]);

        provider.set_head(N + 1);
        tokio::time::timeout(Duration::from_secs(10), live_pass)
            .await
            .expect("the live pass stops once the handler cancels the generation")
            .expect("live pass task")
            .expect("live pass");
        assert_eq!(delivered_log_blocks(&reported), vec![N, N + 1]);
    }

    /// A pass whose start is past its end (the head lagged the stored start) has
    /// nothing to backfill. Live indexing starts at that start, not at `end + 1`.
    #[tokio::test(start_paused = true)]
    async fn ordered_live_starts_at_its_start_when_the_range_ends_before_it() {
        let provider = chain_with_logs(N..=N + 2, &[N + 1, N + 2]);
        let reported = Reported::default();
        let live = test_event(provider, N + 2, N, true, true, &reported, N + 2).await;

        tokio::time::timeout(
            Duration::from_secs(10),
            process_contract_events_with_dependencies(
                single_event_dependencies(),
                Arc::new(vec![Arc::new(live)]),
                HashMap::new(),
                Arc::new(TraceCallbackRegistry::new()),
            ),
        )
        .await
        .expect("the live pass stops once the handler cancels the generation")
        .expect("live pass");
        assert_eq!(delivered_log_blocks(&reported), vec![N + 2]);
    }

    /// A custom-table batch that cannot resolve `$rindexer_block_timestamp` must not let a
    /// later successful or empty batch advance `last_synced` past it. The miss is a normal
    /// callback error, so the retry loop holds the callback permit until a later attempt
    /// succeeds; only then does progress move, through the failed range and on to the
    /// following batch. A terminal error would return immediately, skip that range's
    /// checkpoint, and let the empty batch commit a higher block.
    #[tokio::test(start_paused = true)]
    async fn timestamp_miss_does_not_let_a_later_batch_advance_last_synced() {
        use crate::events::{RindexerEventEmitter, RindexerEventStream};
        use crate::indexer::tables::{prepare_table_event_timestamps, TableRuntime, TxMetadata};
        use crate::manifest::contract::{
            OperationType, SetAction, SetColumn, Table, TableEventMapping, TableOperation,
        };
        use crate::provider::mock::{LogsHoldGate, MockChainProvider};
        use crate::RindexerEvent;
        use alloy::{
            network::{AnyHeader, AnyRpcBlock, AnyRpcHeader},
            primitives::{Address, Bytes},
            rpc::types::{Block, BlockTransactions, Log},
        };
        use std::path::PathBuf;
        use std::sync::atomic::AtomicUsize;
        use tokio_util::sync::CancellationToken;

        const START: u64 = 100;
        const LOG_BLOCK: u64 = 101;
        const END: u64 = 103;
        // Far past the historic end so the last checkpoint still emits
        // `BlockIndexingCompleted` instead of being filtered out as Completed.
        const PROGRESS_HORIZON: u64 = 10_000;
        const EVENT_ID: &str = "timestamp-pipeline";

        let timestamped = AnyRpcBlock::new(
            Block::new(
                AnyRpcHeader::from_sealed(
                    AnyHeader { number: LOG_BLOCK, timestamp: 1_700_000_101, ..Default::default() }
                        .seal(B256::repeat_byte(3)),
                ),
                BlockTransactions::Full(vec![]),
            )
            .into(),
        );
        let chain_blocks = (START..=END)
            .map(|number| {
                AnyRpcBlock::new(
                    Block::new(
                        AnyRpcHeader::from_sealed(
                            AnyHeader { number, ..Default::default() }.seal(B256::repeat_byte(3)),
                        ),
                        BlockTransactions::Full(vec![]),
                    )
                    .into(),
                )
            })
            .collect();
        let log = Log {
            inner: alloy::primitives::Log {
                address: Address::ZERO,
                data: alloy::primitives::LogData::new_unchecked(vec![], Bytes::new()),
            },
            block_hash: Some(B256::repeat_byte(1)),
            block_number: Some(LOG_BLOCK),
            block_timestamp: None,
            transaction_hash: Some(B256::repeat_byte(2)),
            transaction_index: Some(0),
            log_index: Some(0),
            removed: false,
        };
        let gate = Arc::new(LogsHoldGate::new());
        // The first timestamp fetch misses. The retry finds the block. Extra copies
        // cover any additional batch read during the retry.
        let provider = Arc::new(
            MockChainProvider::new(1)
                .with_block_number(PROGRESS_HORIZON)
                .with_max_block_range(0)
                .with_blocks(chain_blocks)
                .with_logs(vec![log])
                .with_block_batches(vec![
                    vec![],
                    vec![timestamped.clone()],
                    vec![timestamped.clone()],
                    vec![timestamped],
                ])
                .with_logs_hold_after(LOG_BLOCK, Arc::clone(&gate)),
        );
        let provider_dyn: Arc<dyn ChainProvider> = Arc::clone(&provider) as Arc<dyn ChainProvider>;

        let table = TableRuntime::new(
            Table {
                name: "observed".to_string(),
                global: false,
                cross_chain: false,
                columns: vec![],
                events: vec![TableEventMapping {
                    event: "TestEvent".to_string(),
                    iterate: vec![],
                    operations: vec![TableOperation {
                        operation_type: OperationType::Insert,
                        where_clause: HashMap::new(),
                        if_condition: None,
                        filter: None,
                        set: vec![SetColumn {
                            column: "observed_at".to_string(),
                            action: SetAction::Set,
                            value: Some("$rindexer_block_timestamp".to_string()),
                        }],
                    }],
                }],
                cron: None,
                timestamp: false,
                database: None,
            },
            "test-indexer",
            "test-contract",
        );
        let tables = Arc::new(vec![table]);
        let attempts = Arc::new(AtomicUsize::new(0));

        let network_contract = crate::event::contract_setup::NetworkContract {
            id: "test-network-contract".to_string(),
            network: "test-network".to_string(),
            indexing_contract_setup: crate::event::contract_setup::IndexingContractSetup::Address(
                crate::event::contract_setup::AddressDetails {
                    address: alloy::rpc::types::ValueOrArray::Value(Address::ZERO),
                    indexed_filters: None,
                },
            ),
            cached_provider: Arc::clone(&provider_dyn),
            block_clock: crate::blockclock::BlockClock::new(None, None, Arc::clone(&provider_dyn)),
            decoder: Arc::new(|_, _| Arc::new(()) as Arc<dyn std::any::Any + Send + Sync>),
            start_block: Some(U64::from(START)),
            end_block: Some(U64::from(PROGRESS_HORIZON)),
            disable_logs_bloom_checks: true,
        };

        let mut providers = HashMap::new();
        providers.insert("test-network".to_string(), Arc::clone(&provider_dyn));
        let providers = Arc::new(providers);

        let callback_attempts = Arc::clone(&attempts);
        let callback_gate = Arc::clone(&gate);
        let callback_providers = Arc::clone(&providers);
        let callback_tables = Arc::clone(&tables);
        let mut registry = crate::event::callback_registry::EventCallbackRegistry::new();
        let event_info = crate::event::callback_registry::EventCallbackRegistryInformation {
            id: EVENT_ID.to_string(),
            indexer_name: "test-indexer".to_string(),
            topic_id: B256::ZERO,
            event_name: "TestEvent".to_string(),
            index_event_in_order: true,
            contract: crate::event::contract_setup::ContractInformation {
                name: "test-contract".to_string(),
                details: vec![network_contract.clone()],
                abi: crate::types::single_or_array::StringOrArray::Single(String::new()),
                reorg_safe_distance: None,
            },
            callback: Arc::new(move |results: Vec<EventResult>| {
                let attempts = Arc::clone(&callback_attempts);
                let gate = Arc::clone(&callback_gate);
                let providers = Arc::clone(&callback_providers);
                let tables = Arc::clone(&callback_tables);
                Box::pin(async move {
                    // Let the following empty range be fetched while this batch is still
                    // failing, which is when a terminal error would checkpoint past it.
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        gate.release();
                    }
                    let events_data: Vec<_> = results
                        .iter()
                        .map(|result| {
                            let tx = &result.tx_information;
                            (
                                Vec::new(),
                                tx.network.clone(),
                                TxMetadata {
                                    block_number: tx.block_number,
                                    block_timestamp: tx.block_timestamp,
                                    tx_hash: tx.transaction_hash,
                                    block_hash: tx.block_hash,
                                    contract_address: tx.address,
                                    log_index: tx.log_index,
                                    tx_index: tx.transaction_index,
                                },
                            )
                        })
                        .collect();
                    prepare_table_event_timestamps(&tables, "TestEvent", &events_data, &providers)
                        .await?;
                    Ok(())
                })
            }),
            tables: Arc::clone(&tables),
            reorg_sender: None,
            streams_clients: Arc::new(None),
            providers: Arc::clone(&providers),
            constants: Arc::new(HashMap::new()),
            multicall_addresses: Arc::new(HashMap::new()),
        };

        let stream = RindexerEventStream::new();
        let mut checkpoints = stream.subscribe();
        let progress = crate::indexer::IndexingEventsProgressState::monitor(
            std::slice::from_ref(&event_info),
            &[],
            Some(RindexerEventEmitter::from_stream(stream)),
        )
        .await;
        registry.register_event(event_info);

        let config = EventProcessingConfig::ContractEventProcessing(
            crate::event::config::ContractEventProcessingConfig {
                id: EVENT_ID.to_string(),
                project_path: PathBuf::new(),
                indexer_name: "test-indexer".to_string(),
                contract_name: "test-contract".to_string(),
                topic_id: B256::ZERO,
                event_name: "TestEvent".to_string(),
                config: crate::manifest::config::Config {
                    callback_concurrency: Some(1),
                    ..crate::manifest::config::Config::default()
                },
                network_contract: Arc::new(network_contract),
                timestamps: false,
                start_block: U64::from(START),
                end_block: U64::from(END),
                registry: Arc::new(registry),
                progress: Arc::clone(&progress),
                #[cfg(feature = "postgres")]
                postgres: None,
                #[cfg(feature = "clickhouse")]
                clickhouse: None,
                csv_details: None,
                stream_last_synced_block_file_path: None,
                index_event_in_order: true,
                live_indexing: false,
                indexing_distance_from_head: U64::ZERO,
                cancel_token: CancellationToken::new(),
                tables: Arc::clone(&tables),
                reorg_sender: None,
                streams_clients: Arc::new(None),
                contract_abi: None,
                providers,
                constants: Arc::new(HashMap::new()),
                multicall_addresses: Arc::new(HashMap::new()),
            },
        );

        tokio::time::timeout(Duration::from_secs(10), process_non_blocking_event(config, None, None))
            .await
            .expect("timestamp retry should finish; a hang means the later batch or the retry never completed")
            .expect("historic pass");

        let mut checkpointed = Vec::new();
        while let Ok(event) = checkpoints.try_recv() {
            if let RindexerEvent::BlockIndexingCompleted { block_number, .. } = event {
                checkpointed.push(block_number);
            }
        }

        let failed_at = checkpointed.iter().position(|block| *block == LOG_BLOCK).unwrap_or_else(
            || panic!("unresolved timestamp range {LOG_BLOCK} was never checkpointed: {checkpointed:?}"),
        );
        assert!(
            checkpointed[..failed_at].iter().all(|block| *block <= LOG_BLOCK),
            "last_synced advanced past the unresolved timestamp range: {checkpointed:?}"
        );
        assert!(
            checkpointed.iter().any(|block| *block > LOG_BLOCK),
            "the following batch should checkpoint after the retried range, got {checkpointed:?}"
        );
        assert_eq!(
            progress.last_synced_block(1, EVENT_ID).await,
            Some(U64::from(END)),
            "progress should reach the end of the range once the retry succeeds"
        );
        assert!(
            attempts.load(Ordering::SeqCst) >= 2,
            "timestamp resolution must be retried with backoff, attempts={}",
            attempts.load(Ordering::SeqCst)
        );
    }
}
