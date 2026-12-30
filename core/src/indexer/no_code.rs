#[cfg(feature = "postgres")]
use super::tables::{apply_table_operations, prepare_table_operations, PreparedTableOps};
use super::{
    cron_scheduler::{manifest_has_cron_tables, CronScheduler},
    native_transfer::{NATIVE_TRANSFER_ABI, NATIVE_TRANSFER_CONTRACT_NAME},
    tables::{
        prepare_table_event_timestamps, process_table_operations, ProgressCheckpointConfig,
        TableRuntime, TxMetadata,
    },
};
#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::{
    client::ClickhouseClient,
    setup::{setup_clickhouse, SetupClickhouseError},
};
use crate::{
    abi::{ABIItem, CreateCsvFileForEvent, EventInfo, ParamTypeError, ReadAbiError},
    chat::ChatClients,
    database::{
        generate::generate_event_table_full_name,
        postgres::generate::generate_column_names_only_with_base_properties,
        sql_type_wrapper::{
            map_ethereum_wrapper_to_json, map_log_params_to_ethereum_wrapper_binary,
            EthereumSqlTypeWrapper,
        },
    },
    event::{
        callback_registry::{
            noop_decoder, CallbackResult, EventCallbackRegistry, EventCallbackRegistryInformation,
            EventCallbackType, TraceCallbackRegistry, TraceCallbackRegistryInformation,
            TraceCallbackType, TraceResult, TxInformation,
        },
        contract_setup::{ContractInformation, CreateContractInformationError, TraceInformation},
        EventMessage,
    },
    generate_random_id,
    helpers::{log_parser, map_log_params_to_raw_values},
    manifest::{
        contract::{Contract, ParseAbiError, Table},
        core::{Constants, Manifest},
        yaml::{read_manifest, ReadManifestError},
    },
    provider::{
        validate_manifest_network_rpc_urls, ChainProvider, CreateNetworkProvider, RetryClientError,
    },
    setup_info_logger,
    streams::StreamsClients,
    types::core::LogParam,
    AsyncCsvAppender, FutureExt, IndexingDetails, StartDetails, StartNoCodeDetails,
};
#[cfg(feature = "postgres")]
use crate::{
    database::{
        generate::generate_indexer_contract_schema_name,
        postgres::{
            client::{pg_error_to_string, BulkCursorUpdate, CursorAdvance, PostgresClient},
            generate::generate_internal_event_table_name,
            setup::{setup_postgres, SetupPostgresError},
            write_mode::PgWriteMode,
        },
    },
    metrics::database as db_metrics,
    system_state::is_running,
};
use alloy::{
    dyn_abi::DynSolValue,
    json_abi::{Event, JsonAbi},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
#[cfg(feature = "postgres")]
use tokio_postgres::types::Type as PgType;
use tracing::{debug, error, info, warn};

#[derive(thiserror::Error, Debug)]
pub enum SetupNoCodeError {
    #[error("Could not work out project path from the parent of the manifest")]
    NoProjectPathFoundUsingParentOfManifestPath,

    #[error("Could not read manifest: {0}")]
    CouldNotReadManifest(#[from] ReadManifestError),

    #[error("Could not setup postgres: {0}")]
    #[cfg(feature = "postgres")]
    SetupPostgresError(#[from] SetupPostgresError),

    #[error("{0}")]
    RetryClientError(#[from] RetryClientError),

    #[error("Could not process indexers: {0}")]
    ProcessIndexersError(#[from] ProcessIndexersError),

    #[error("Could not setup clickhouse: {0}")]
    #[cfg(feature = "clickhouse")]
    SetupClickhouseError(#[from] SetupClickhouseError),

    #[error("You have graphql disabled as well as indexer so nothing can startup")]
    NothingToStartNoCode,
}

/// Resolves column types in custom tables from the event ABI.
/// This must be called before database table generation.
#[allow(clippy::result_large_err)]
pub fn resolve_table_column_types(
    project_path: &Path,
    manifest: &mut Manifest,
) -> Result<(), SetupNoCodeError> {
    for contract in &mut manifest.contracts {
        if contract.tables.is_none() {
            continue;
        }

        // Get ABI items to build event type map
        let is_filter = contract.identify_and_modify_filter();
        let abi_items = match ABIItem::get_abi_items(project_path, contract, is_filter) {
            Ok(items) => items,
            Err(e) => return Err(SetupNoCodeError::ProcessIndexersError(e.into())),
        };
        let event_abi_types = build_event_abi_types(abi_items)?;

        // Resolve column types in custom tables
        if let Some(tables) = &mut contract.tables {
            resolve_tables_against_abi(tables, &event_abi_types)?;
            for table in tables.iter() {
                super::tables::warn_on_unusable_arithmetic_defaults(
                    table,
                    &format!("{}.{}", contract.name, table.name),
                );
            }
        }
    }

    // Resolve column types for native-transfer custom tables against the synthetic
    // NativeTransfer ABI so they reach `get_column_type()` fully resolved.
    if manifest.has_enabled_native_transfers() {
        if let Some(tables) = manifest.native_transfers.tables.as_mut() {
            let abi_items: Vec<ABIItem> = serde_json::from_str(NATIVE_TRANSFER_ABI)
                .map_err(|e| SetupNoCodeError::ProcessIndexersError(e.into()))?;
            let event_abi_types = build_event_abi_types(abi_items)?;
            resolve_tables_against_abi(tables, &event_abi_types)?;
            for table in tables.iter() {
                super::tables::warn_on_unusable_arithmetic_defaults(
                    table,
                    &format!("native_transfers.{}", table.name),
                );
            }
        }
    }

    Ok(())
}

/// The ABI overload whose canonical signature matches `event_info`.
/// Duplicate Solidity names live in one `JsonAbi` vec; `.first()` would decode
/// every copy with the first overload's inputs.
fn json_abi_event(abi: &JsonAbi, event_info: &EventInfo) -> Option<Event> {
    let signature = event_info.signature();
    abi.events
        .get(event_info.abi_name())
        .and_then(|events| events.iter().find(|event| event.signature() == signature).cloned())
}

/// Build an `event_name -> field_name -> solidity_type` map from a list of ABI items.
#[allow(clippy::result_large_err)]
fn build_event_abi_types(
    abi_items: Vec<ABIItem>,
) -> Result<HashMap<String, HashMap<String, String>>, SetupNoCodeError> {
    let event_infos = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)
        .map_err(|e| SetupNoCodeError::ProcessIndexersError(e.into()))?;

    Ok(event_infos
        .iter()
        .map(|event_info| {
            let column_types: HashMap<String, String> = event_info
                .inputs
                .iter()
                .map(|input| (input.name.clone(), input.type_.clone()))
                .collect();
            (event_info.abi_name().to_string(), column_types)
        })
        .collect())
}

#[allow(clippy::result_large_err)]
fn resolve_tables_against_abi(
    tables: &mut [Table],
    event_abi_types: &HashMap<String, HashMap<String, String>>,
) -> Result<(), SetupNoCodeError> {
    for table in tables.iter_mut() {
        if let Err(e) = table.resolve_column_types(event_abi_types) {
            return Err(SetupNoCodeError::ProcessIndexersError(
                ProcessIndexersError::TableColumnTypeResolutionError(e),
            ));
        }
    }
    Ok(())
}

#[allow(clippy::result_large_err, reason = "preserve existing error API")]
pub async fn setup_no_code(
    details: StartNoCodeDetails<'_>,
) -> Result<StartDetails<'_>, SetupNoCodeError> {
    if !details.indexing_details.enabled && !details.graphql_details.enabled {
        return Err(SetupNoCodeError::NothingToStartNoCode);
    }
    let project_path = details.manifest_path.parent();

    match project_path {
        Some(project_path) => {
            let mut manifest = read_manifest(details.manifest_path)?;
            setup_info_logger();

            info!("Starting rindexer no code");

            if details.indexing_details.enabled {
                validate_manifest_network_rpc_urls(&manifest)?;
            }

            // Configure view call concurrency limit if specified
            if let Some(limit) = manifest.config.max_concurrent_view_calls {
                crate::indexer::tables::configure_view_call_limit(limit).await;
            }

            // Resolve table column types from ABI before database setup
            resolve_table_column_types(project_path, &mut manifest)?;

            #[cfg(feature = "postgres")]
            let mut postgres: Option<Arc<PostgresClient>> = None;
            #[cfg(feature = "postgres")]
            if manifest.storage.postgres_enabled() {
                postgres = Some(Arc::new(setup_postgres(project_path, &manifest).await?));
            }

            #[cfg(feature = "clickhouse")]
            let mut clickhouse: Option<Arc<ClickhouseClient>> = None;
            #[cfg(feature = "clickhouse")]
            if manifest.storage.clickhouse_enabled() {
                clickhouse = Some(Arc::new(setup_clickhouse(project_path, &manifest).await?));
            }

            if !details.indexing_details.enabled {
                return Ok(StartDetails {
                    manifest_path: details.manifest_path,
                    indexing_details: None,
                    graphql_details: details.graphql_details,
                    cron_scheduler_handle: None,
                    watch: details.watch,
                    manage_process_signals: true,
                    disable_health_server: false,
                    rpc_endpoint_events: details.rpc_endpoint_events,
                });
            }

            let network_providers = CreateNetworkProvider::create(&manifest).await?;
            info!(
                "Networks enabled: {}",
                network_providers
                    .iter()
                    .map(|result| result.network_name.as_str())
                    .collect::<Vec<&str>>()
                    .join(", ")
            );

            let events = process_events(
                project_path,
                &manifest,
                #[cfg(feature = "postgres")]
                postgres.clone(),
                #[cfg(feature = "clickhouse")]
                clickhouse.clone(),
                &network_providers,
            )
            .await?;

            let registry = EventCallbackRegistry { events, on_reorg: Vec::new() };
            info!(
                "Events registered to index:{}",
                registry
                    .events
                    .iter()
                    .map(|event| event.info_log_name())
                    .collect::<Vec<String>>()
                    .join(", ")
            );

            let trace_events = process_trace_events(
                project_path,
                &mut manifest,
                #[cfg(feature = "postgres")]
                postgres.clone(),
                #[cfg(feature = "clickhouse")]
                clickhouse.clone(),
                &network_providers,
            )
            .await?;
            let trace_registry = TraceCallbackRegistry { events: trace_events, on_reorg: vec![] };

            if manifest.has_enabled_native_transfers() {
                info!(
                    "Native token transfers to index: {}",
                    manifest
                        .native_transfers
                        .networks
                        .as_ref()
                        .map(|nets| nets.iter().map(|n| n.network.clone()).collect::<Vec<_>>())
                        .unwrap_or_default()
                        .join(", ")
                );
            }

            // Start cron scheduler if any tables have cron triggers
            if manifest_has_cron_tables(&manifest) {
                let providers_map: Arc<HashMap<String, Arc<dyn ChainProvider>>> = Arc::new(
                    network_providers
                        .iter()
                        .map(|p| {
                            (p.network_name.clone(), p.client.clone() as Arc<dyn ChainProvider>)
                        })
                        .collect(),
                );

                let scheduler = CronScheduler::new(
                    &manifest,
                    #[cfg(feature = "postgres")]
                    postgres.clone(),
                    #[cfg(feature = "clickhouse")]
                    clickhouse.clone(),
                    providers_map,
                );

                let cron_scheduler_handle = if scheduler.has_tasks() {
                    info!("Starting cron scheduler with {} tasks", scheduler.tasks.len());
                    Some(tokio::spawn(async move {
                        scheduler.run().await.map_err(|e| {
                            error!("Cron scheduler error: {}", e);
                            e.to_string()
                        })
                    }))
                } else {
                    None
                };

                return Ok(StartDetails {
                    manifest_path: details.manifest_path,
                    indexing_details: Some(IndexingDetails {
                        registry,
                        trace_registry,
                        event_stream: None,
                    }),
                    graphql_details: details.graphql_details,
                    cron_scheduler_handle,
                    watch: details.watch,
                    manage_process_signals: true,
                    disable_health_server: false,
                    rpc_endpoint_events: details.rpc_endpoint_events,
                });
            }

            Ok(StartDetails {
                manifest_path: details.manifest_path,
                indexing_details: Some(IndexingDetails {
                    registry,
                    trace_registry,
                    event_stream: None,
                }),
                graphql_details: details.graphql_details,
                cron_scheduler_handle: None,
                watch: details.watch,
                manage_process_signals: true,
                disable_health_server: false,
                rpc_endpoint_events: details.rpc_endpoint_events,
            })
        }
        None => Err(SetupNoCodeError::NoProjectPathFoundUsingParentOfManifestPath),
    }
}

#[derive(Clone)]
struct NoCodeCallbackParams {
    event_info: EventInfo,
    indexer_name: String,
    contract_name: String,
    event: Event,
    index_event_in_order: bool,
    csv: Option<Arc<AsyncCsvAppender>>,
    #[cfg(feature = "postgres")]
    postgres: Option<Arc<PostgresClient>>,
    sql_event_table_name: String,
    sql_column_names: Vec<String>,
    #[cfg(feature = "clickhouse")]
    clickhouse: Option<Arc<ClickhouseClient>>,
    streams_clients: Arc<Option<StreamsClients>>,
    chat_clients: Arc<Option<ChatClients>>,
    /// Custom tables for aggregation operations
    tables: Arc<Vec<TableRuntime>>,
    /// Whether to store raw events in the event table.
    /// False when event is only used for custom tables (not in include_events).
    store_raw_events: bool,
    /// When true, binary-capable event values (addresses and large `int`/`uint`)
    /// are persisted as raw `BYTEA` instead of hex strings, matching the `BYTEA`
    /// columns created under `storage.postgres.binary_storage`. Postgres-only.
    binary_storage: bool,
    /// RPC providers for view calls in custom tables (keyed by network name)
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    /// User-defined constants from the manifest (can be network-scoped)
    constants: Arc<Constants>,
    /// Custom Multicall3 addresses per network (keyed by network name)
    multicall_addresses: Arc<HashMap<String, Option<String>>>,
    /// Factory discovery event: child-address bookkeeping persists only AFTER
    /// the callback returns (FactoryEventProcessingConfig::trigger_event), so
    /// these events must stay on the legacy cursor path — an atomically
    /// committed cursor + crash before the address persist would permanently
    /// skip re-discovery of child contracts.
    is_factory_event: bool,
    /// Effective callback concurrency is 1 (event indexed in order, or global
    /// callback_concurrency <= 1). The atomic cursor is only ordering-safe when
    /// batches of one stream commit serially — with concurrency > 1 a later
    /// batch's monotonic cursor commit can leapfrog an uncommitted earlier
    /// batch and a crash then permanently skips it.
    atomic_safe_concurrency: bool,
}

struct EventCallbacks {
    event_callback: EventCallbackType,
    trace_callback: TraceCallbackType,
}

fn no_code_callback(params: Arc<NoCodeCallbackParams>) -> EventCallbacks {
    let shared_callback = Arc::new(move |results| {
        let params = Arc::clone(&params);

        async move {
            let event_length = match &results {
                CallbackResult::Event(event) => event.len(),
                CallbackResult::Trace(event) => event.len(),
            };

            if event_length == 0 {
                debug!(
                    "{} {}: {} - {}",
                    params.indexer_name, params.contract_name, params.event_info.name, "NO EVENTS"
                );

                return Ok(());
            }

            //guarantees non empty batch
            let (_from_block, _to_block, _network) =
                results.first_metadata().expect("event_length > 0 guarantees at least one entry");

            // Determine block range and network.
            // For Trace results, NativeTransfer entries carry the batch metadata; if
            // a batch has only Block entries (no-op blocks), there's nothing for this
            // callback to process, so short-circuit.
            let batch_meta = match &results {
                CallbackResult::Event(event) => {
                    let first = event.first().expect("event_length > 0 verified above");
                    Some((
                        first.found_in_request.from_block,
                        first.found_in_request.to_block,
                        first.tx_information.network.clone(),
                    ))
                }
                CallbackResult::Trace(event) => event.iter().find_map(|result| match result {
                    TraceResult::NativeTransfer { found_in_request, tx_information, .. } => Some((
                        found_in_request.from_block,
                        found_in_request.to_block,
                        tx_information.network.clone(),
                    )),
                    TraceResult::Block { .. } => None,
                }),
            };

            let (from_block, to_block, network) = match batch_meta {
                Some(meta) => meta,
                None => {
                    debug!(
                        "{} {}: {} - {}",
                        params.indexer_name,
                        params.contract_name,
                        params.event_info.name,
                        "NO NATIVE TRANSFER EVENTS IN TRACE BATCH"
                    );
                    return Ok(());
                }
            };

            let mut indexed_count = 0;
            #[cfg(feature = "clickhouse")]
            let has_clickhouse = params.clickhouse.is_some();
            #[cfg(not(feature = "clickhouse"))]
            let has_clickhouse = false;
            let has_database = [
                #[cfg(feature = "postgres")]
                params.postgres.is_some(),
                has_clickhouse,
            ].into_iter().any(|enabled| enabled);
            let mut sql_bulk_data: Vec<Vec<EthereumSqlTypeWrapper>> = Vec::new();
            #[cfg(feature = "postgres")]
            let mut sql_bulk_column_types: Vec<PgType> = Vec::new();
            let mut csv_bulk_data: Vec<Vec<String>> = Vec::new();

            // stream and chat info, paired with source block_number so the
            // streams dispatch can split per-block for finalized delivery.
            let mut event_message_data: Vec<(u64, Value)> = Vec::new();

            // table operations data: (log_params, network, tx_metadata)
            let mut table_events_data: Vec<(Vec<LogParam>, String, TxMetadata)> = Vec::new();

            let inputs = &params.event_info.inputs;
            // Copied out so the `move` closures below don't need to capture `params`
            // (which `inputs` still borrows).
            let binary_storage = params.binary_storage;
            let mut parse = log_parser(&params.event);
            let owned_results = match &results {
                CallbackResult::Event(events) => events
                    .iter()
                    .filter_map(move |result| {
                        let log = parse(&result.log)?;

                        let address = result.tx_information.address;
                        let transaction_hash = result.tx_information.transaction_hash;
                        let block_number = result.tx_information.block_number;
                        let block_timestamp = result
                            .tx_information
                            .block_timestamp
                            .and_then(|ts| chrono::DateTime::from_timestamp(ts.to(), 0));
                        let block_hash = result.tx_information.block_hash;
                        let network = result.tx_information.network.to_string();
                        let chain_id = result.tx_information.chain_id;
                        let transaction_index = result.tx_information.transaction_index;
                        let log_index = result.tx_information.log_index;

                        let event_parameters: Vec<EthereumSqlTypeWrapper> =
                            map_log_params_to_ethereum_wrapper_binary(
                                inputs,
                                &log.params,
                                binary_storage,
                            );

                        let contract_address = EthereumSqlTypeWrapper::Address(address);
                        let end_global_parameters = vec![
                            EthereumSqlTypeWrapper::B256(transaction_hash),
                            EthereumSqlTypeWrapper::U64(block_number),
                            EthereumSqlTypeWrapper::DateTimeNullable(block_timestamp),
                            EthereumSqlTypeWrapper::B256(block_hash),
                            EthereumSqlTypeWrapper::String(network.to_string()),
                            EthereumSqlTypeWrapper::U64(transaction_index),
                            EthereumSqlTypeWrapper::U256(log_index),
                        ];

                        Some((
                            log.params,
                            address,
                            transaction_hash,
                            log_index,
                            transaction_index,
                            block_number,
                            result.tx_information.block_timestamp,
                            block_hash,
                            network,
                            chain_id,
                            contract_address,
                            event_parameters,
                            end_global_parameters,
                        ))
                    })
                    .collect::<Vec<_>>(),
                CallbackResult::Trace(events) => events
                    .iter()
                    .filter_map(|result| {
                        match result {
                            TraceResult::NativeTransfer {
                                from, to, value, tx_information, ..
                            } => {
                                let log_params = vec![
                                    LogParam::new("from".to_string(), DynSolValue::Address(*from)),
                                    LogParam::new("to".to_string(), DynSolValue::Address(*to)),
                                    LogParam::new(
                                        "value".to_string(),
                                        DynSolValue::Uint(*value, 256),
                                    ),
                                ];

                                let address = tx_information.address;
                                let transaction_hash = tx_information.transaction_hash;
                                let block_number = tx_information.block_number;
                                let block_timestamp = tx_information
                                    .block_timestamp
                                    .and_then(|ts| chrono::DateTime::from_timestamp(ts.to(), 0));
                                let block_hash = tx_information.block_hash;
                                let network = tx_information.network.to_string();
                                let chain_id = tx_information.chain_id;
                                let transaction_index = tx_information.transaction_index;
                                let log_index = tx_information.log_index;

                                let event_parameters: Vec<EthereumSqlTypeWrapper> =
                                    map_log_params_to_ethereum_wrapper_binary(
                                        &params.event_info.inputs,
                                        &log_params,
                                        binary_storage,
                                    );

                                let contract_address = EthereumSqlTypeWrapper::Address(address);
                                let end_global_parameters = vec![
                                    EthereumSqlTypeWrapper::B256(transaction_hash),
                                    EthereumSqlTypeWrapper::U64(block_number),
                                    EthereumSqlTypeWrapper::DateTimeNullable(block_timestamp),
                                    EthereumSqlTypeWrapper::B256(block_hash),
                                    EthereumSqlTypeWrapper::String(network.to_string()),
                                    EthereumSqlTypeWrapper::U64(transaction_index),
                                    EthereumSqlTypeWrapper::U256(log_index),
                                ];

                                Some((
                                    log_params,
                                    address,
                                    transaction_hash,
                                    log_index,
                                    transaction_index,
                                    block_number,
                                    tx_information.block_timestamp,
                                    block_hash,
                                    network,
                                    chain_id,
                                    contract_address,
                                    event_parameters,
                                    end_global_parameters,
                                ))
                            }
                            TraceResult::Block { .. } => None, // Skip block events in no-code mode
                        }
                    })
                    .collect::<Vec<_>>(),
            };

            for (
                log_params,
                address,
                transaction_hash,
                log_index,
                transaction_index,
                block_number,
                block_timestamp,
                block_hash,
                network,
                chain_id,
                contract_address,
                event_parameters,
                end_global_parameters,
            ) in owned_results
            {
                if params.streams_clients.is_some() || params.chat_clients.is_some() {
                    let event_result = map_ethereum_wrapper_to_json(
                        &params.event_info.inputs,
                        &event_parameters,
                        &TxInformation {
                            network: network.clone(),
                            chain_id,
                            address,
                            block_hash,
                            block_number,
                            transaction_hash,
                            block_timestamp,
                            log_index,
                            transaction_index,
                        },
                        false,
                    );
                    event_message_data.push((block_number, event_result));
                }

                let mut all_params: Vec<EthereumSqlTypeWrapper> = vec![contract_address];
                all_params.extend(event_parameters);
                all_params.extend(end_global_parameters);

                // Set column types dynamically based on first result
                #[cfg(feature = "postgres")]
                if sql_bulk_column_types.is_empty() {
                    sql_bulk_column_types =
                        all_params.iter().map(|param| param.to_type()).collect();
                }

                if has_database {
                    sql_bulk_data.push(all_params);
                }

                if params.csv.is_some() {
                    let mut csv_data: Vec<String> = vec![format!("{:?}", address)];

                    let raw_values = map_log_params_to_raw_values(&log_params);

                    for param in raw_values {
                        csv_data.push(param);
                    }

                    csv_data.push(format!("{transaction_hash:?}"));
                    csv_data.push(format!("{block_number:?}"));
                    csv_data.push(format!("{block_hash:?}"));
                    csv_data.push(network.clone());
                    csv_data.push(transaction_index.to_string());
                    csv_data.push(log_index.to_string());

                    csv_bulk_data.push(csv_data);
                }

                // Collect data for table operations
                if !params.tables.is_empty() {
                    let tx_metadata = TxMetadata {
                        block_number,
                        block_timestamp,
                        tx_hash: transaction_hash,
                        block_hash,
                        contract_address: address,
                        log_index,
                        tx_index: transaction_index,
                    };
                    table_events_data.push((log_params, network, tx_metadata));
                }

                indexed_count += 1;
            }

            let run_table_ops = !params.tables.is_empty() && !table_events_data.is_empty();
            let hydrated_table_events_data = if run_table_ops {
                prepare_table_event_timestamps(
                    &params.tables,
                    params.event_info.abi_name(),
                    &table_events_data,
                    &params.providers,
                )
                .await?
            } else {
                None
            };
            let table_events_data =
                hydrated_table_events_data.as_deref().unwrap_or(&table_events_data);

            // Atomic-cursor eligibility: ONLY when Postgres is the SOLE raw-event
            // sink. With ClickHouse/CSV alongside, committing the cursor at the PG
            // write would turn their crash-recovery from at-least-once into silent
            // at-most-once (a committed cursor skips the range on restart before
            // the other sinks ever saw it) — those configs keep the legacy path
            // (plain insert_bulk; the async task advances the cursor only after
            // the whole callback succeeds). The exactly-once contract additionally
            // requires a SINGLE writer process and effective callback concurrency 1
            // (the default; see trigger_event in process.rs).
            #[cfg(feature = "postgres")]
            let atomic_pg_cursor = params.store_raw_events
                && params.postgres.is_some()
                && !has_clickhouse
                && params.csv.is_none()
                // streams/chat dispatch AFTER the storage write — with the
                // cursor already committed, a crash in that window would skip
                // their messages on restart (at-most-once). Legacy keeps them
                // at-least-once: a crash re-fetches and re-dispatches.
                && params.streams_clients.is_none()
                && params.chat_clients.is_none()
                // factory discovery events: child-address bookkeeping persists
                // AFTER the callback — atomic cursor would make a crash there
                // permanently skip re-discovery (see field docs).
                && !params.is_factory_event
                // exactly-once needs serialized batch commits (see field docs).
                && params.atomic_safe_concurrency;

            // ORDERING CONTRACT (two arms):
            //   ATOMIC arm (postgres sole raw sink, non-factory, serialized
            //   commits): table operations are PREPARED first (RPC prefetch,
            //   iterate fan-out, value resolution; no database access), then
            //   ONE shutdown check, then ONE Postgres transaction covers, in
            //   order: the per-log claim, every custom-table statement, its
            //   reorg journal row (under a savepoint, best-effort), the raw
            //   event rows and the last_synced_block cursor. A retried log
            //   whose claim is already committed is not applied again.
            //   No checkpoint and no shutdown check sits inside the
            //   transaction: once BEGIN happened the batch either commits
            //   whole or rolls back whole. A failure anywhere before COMMIT
            //   (crash, SIGTERM, deadlock, pool timeout, missing cursor row)
            //   leaves nothing behind, so trigger_event's whole-batch retry
            //   is exactly-once. Documented residual: a COMMIT whose
            //   acknowledgement is lost on the wire (the server committed,
            //   the client saw an error and retries) is at-least-once for
            //   that window only, and the claim keeps the arithmetic from
            //   applying twice.
            //   LEGACY arm (CH/CSV alongside PG, factory discovery events,
            //   concurrency > 1, or no PG): the ORIGINAL ordering, raw sinks
            //   first and table ops after, so a transient raw-sink failure
            //   retries BEFORE table ops ran. Insert-type table ops are
            //   append-only (no dedup) and arithmetic upserts are not
            //   idempotent, so re-running them on every callback retry would
            //   duplicate/double-apply. Cursor advance stays with the async
            //   task after the callback succeeds (at-least-once, pre-existing
            //   semantics).
            // Streams/chat run after either arm and deliberately never propagate
            // errors (see the stream error arm below).
            #[cfg(not(feature = "postgres"))]
            let atomic_pg_cursor = false;
            match atomic_pg_cursor {
            #[cfg(feature = "postgres")]
            true => {
                // Prepare (RPC, fan-out, value resolution); nothing is written yet.
                let prepared = if run_table_ops {
                    match prepare_table_operations(
                        &params.tables,
                        params.event_info.abi_name(),
                        table_events_data,
                        params.providers.clone(),
                        &params.constants,
                        &params.multicall_addresses,
                    )
                    .await
                    {
                        Ok(prepared) => prepared,
                        Err(e) => {
                            // Don't log as error if it's a graceful shutdown
                            if e.contains("Shutdown") {
                                info!(
                                    "{}::{} - Graceful shutdown during table processing",
                                    params.contract_name, params.event_info.name
                                );
                            } else {
                                error!(
                                    "{}::{} - Error processing table operations: {}",
                                    params.contract_name, params.event_info.name, e
                                );
                            }
                            return Err(e);
                        }
                    }
                } else {
                    PreparedTableOps { ops: Vec::new() }
                };

                let write_raw_rows = params.store_raw_events && !sql_bulk_data.is_empty();

                if !prepared.ops.is_empty() || write_raw_rows {
                    // The ONLY shutdown check after prepare; none after BEGIN.
                    if !is_running() {
                        return Err("Shutdown requested".to_string());
                    }

                    // Never expect()/unwrap() here: a panic skips
                    // indexing_event_processed() and hangs shutdown.
                    let Some(postgres) = params.postgres.as_ref() else {
                        return Err("atomic arm requires a Postgres client".to_string());
                    };

                    let schema = generate_indexer_contract_schema_name(
                        &params.indexer_name,
                        &params.contract_name,
                    );
                    let cursor = BulkCursorUpdate {
                        internal_table_name: generate_internal_event_table_name(
                            &schema,
                            &params.event_info.name,
                        ),
                        network: network.clone(),
                        to_block: to_block.to(),
                    };

                    // `conn` is declared before `tx`: the transaction drops first
                    // (enqueuing ROLLBACK) and only then does bb8 get the
                    // connection back.
                    let mut conn = postgres.raw_connection().await.map_err(|e| e.to_string())?;
                    let tx = conn.transaction().await.map_err(|e| pg_error_to_string(&e))?;

                    // The crash-test hook needs the table transaction committed
                    // and the cursor not yet advanced. Production leaves the
                    // env var unset and keeps table effects, raw rows and the
                    // cursor in this one transaction.
                    let pause_between_table_ops_and_cursor = !prepared.ops.is_empty()
                        && std::env::var("RINDEXER_TEST_ONLY_PAUSE_AFTER_TABLE_OPS")
                            .ok()
                            .is_some_and(|path| !path.is_empty());
                    if pause_between_table_ops_and_cursor {
                        if let Err(e) = apply_table_operations(
                            &prepared,
                            Some(PgWriteMode::Tx(&tx)),
                            #[cfg(feature = "clickhouse")]
                            None,
                            None,
                        )
                        .await
                        {
                            drop(tx);
                            return Err(e);
                        }
                        tx.commit().await.map_err(|e| pg_error_to_string(&e))?;
                        pause_after_table_ops().await?;
                        if write_raw_rows {
                            let mut cursor_conn =
                                postgres.raw_connection().await.map_err(|e| e.to_string())?;
                            let cursor_tx = cursor_conn
                                .transaction()
                                .await
                                .map_err(|e| pg_error_to_string(&e))?;
                            let advance = PostgresClient::insert_bulk_with_cursor_in(
                                &cursor_tx,
                                &params.sql_event_table_name,
                                &params.sql_column_names,
                                &sql_bulk_data,
                                &cursor,
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                            cursor_tx.commit().await.map_err(|e| pg_error_to_string(&e))?;
                            let _ = advance;
                        }
                    } else {

                    let staged: Result<Option<CursorAdvance>, String> = async {
                        if let Err(e) = apply_table_operations(
                            &prepared,
                            #[cfg(feature = "postgres")]
Some(PgWriteMode::Tx(&tx)),
                            #[cfg(feature = "clickhouse")]
                            None,
                            None,
                        )
                        .await
                        {
                            error!(
                                "{}::{} - Error processing table operations: {}",
                                params.contract_name, params.event_info.name, e
                            );
                            return Err(e);
                        }

                        if !write_raw_rows {
                            return Ok(None);
                        }

                        // Raw rows + last-synced cursor in the same transaction
                        // as the table effects staged above.
                        PostgresClient::insert_bulk_with_cursor_in(
                            &tx,
                            &params.sql_event_table_name,
                            &params.sql_column_names,
                            &sql_bulk_data,
                            &cursor,
                        )
                        .await
                        .map(Some)
                        .map_err(|e| {
                            error!(
                                "{}::{} - Error performing postgres bulk insert: {}",
                                params.contract_name, params.event_info.name, e
                            );
                            e
                        })
                    }
                    .await;

                    let (committed, advance) = match staged {
                        Ok(advance) => {
                            (tx.commit().await.map_err(|e| pg_error_to_string(&e)), advance)
                        }
                        Err(e) => {
                            // Dropping an uncommitted transaction enqueues ROLLBACK.
                            drop(tx);
                            (Err(e), None)
                        }
                    };
                    db_metrics::record_atomic_batch(&committed);
                    committed?;

                    match advance {
                        Some(CursorAdvance::Advanced { updated_rows }) => debug!(
                            "ATOMIC-CURSOR commit: {} rows={} cursor[{}]={} (updated={})",
                            params.sql_event_table_name,
                            sql_bulk_data.len(),
                            cursor.internal_table_name,
                            cursor.to_block,
                            updated_rows
                        ),
                        Some(CursorAdvance::AlreadyAhead { current }) => debug!(
                            "ATOMIC-CURSOR commit: {} rows={} cursor[{}] to_block={} not advanced (already at {} — concurrent live/historic loop ahead)",
                            params.sql_event_table_name,
                            sql_bulk_data.len(),
                            cursor.internal_table_name,
                            cursor.to_block,
                            current
                        ),
                        None => {}
                    }
                    }
                }
            }
            _ => {
                // LEGACY arm — original ordering + original semantics.
                if params.store_raw_events {
                    #[cfg(feature = "postgres")]
if let Some(postgres) = &params.postgres {
                        if !sql_bulk_data.is_empty() {
                            if let Err(e) = postgres
                                .insert_bulk(
                                    &params.sql_event_table_name,
                                    &params.sql_column_names,
                                    &sql_bulk_data,
                                )
                                .await
                            {
                                error!(
                                    "{}::{} - Error performing postgres bulk insert: {}",
                                    params.contract_name, params.event_info.name, e
                                );
                                return Err(e.to_string());
                            }
                        }
                    }

                    #[cfg(feature = "clickhouse")]
if let Some(clickhouse) = &params.clickhouse {
                        if !sql_bulk_data.is_empty() {
                            if let Err(e) = clickhouse
                                .insert_bulk(
                                    &params.sql_event_table_name,
                                    &params.sql_column_names,
                                    &sql_bulk_data,
                                )
                                .await
                            {
                                error!(
                                    "{}::{} - Error performing clickhouse bulk insert: {}",
                                    params.contract_name, params.event_info.name, e
                                );
                                return Err(e.to_string());
                            };
                        }
                    }

                    if let Some(csv) = &params.csv {
                        if !csv_bulk_data.is_empty() {
                            if let Err(e) = csv.append_bulk(csv_bulk_data).await {
                                return Err(e.to_string());
                            }
                        }
                    }
                }

                if run_table_ops {
                    // Create checkpoint config for saving progress on shutdown
                    let checkpoint_config = ProgressCheckpointConfig::new(
                        params.indexer_name.clone(),
                        params.contract_name.clone(),
                        params.event_info.name.clone(),
                        #[cfg(feature = "postgres")]
params.postgres.clone(),
                    );
                    if let Err(e) = process_table_operations(
                        &params.tables,
                        params.event_info.abi_name(),
                        table_events_data,
                        #[cfg(feature = "postgres")]
                        params.postgres.clone(),
                        #[cfg(feature = "clickhouse")]
                        params.clickhouse.clone(),
                        params.providers.clone(),
                        &params.constants,
                        &params.multicall_addresses,
                        Some(&checkpoint_config),
                    )
                    .await
                    {
                        // Don't log as error if it's a graceful shutdown
                        if e.contains("Shutdown") {
                            info!(
                                "{}::{} - Graceful shutdown during table processing",
                                params.contract_name, params.event_info.name
                            );
                        } else {
                            error!(
                                "{}::{} - Error processing table operations: {}",
                                params.contract_name, params.event_info.name, e
                            );
                        }
                        return Err(e);
                    }
                }
            }
            }
            // Build the cross-block chat payload first (one clone per event)
            // so the streams path can consume `event_message_data` into
            // per-block buckets without a second clone pass. Finalized
            // delivery keys its buffer by `EventMessage.block_number`, so
            // streams must split per-block; chat dispatch does not consult
            // the finalized buffer so it keeps the aggregated shape.
            let chat_event_data: Vec<Value> =
                event_message_data.iter().map(|(_, v)| v.clone()).collect();

            let mut events_by_block: std::collections::BTreeMap<u64, Vec<Value>> =
                std::collections::BTreeMap::new();
            for (blk, ev) in event_message_data {
                events_by_block.entry(blk).or_default().push(ev);
            }

            if let Some(streams_clients) = params.streams_clients.as_ref() {
                let is_trace_event = match results {
                    CallbackResult::Event(_) => false,
                    CallbackResult::Trace(_) => true,
                };

                for (block_number, block_events) in events_by_block {
                    let event_message = EventMessage {
                        event_name: params.event_info.abi_name().to_string(),
                        event_data: Value::Array(block_events),
                        event_signature_hash: params.event.selector(),
                        network: network.clone(),
                        block_number,
                    };

                    let stream_id = format!(
                        "{}-{}-{}-{}-{}-blk{}",
                        params.contract_name,
                        params.event_info.name,
                        network,
                        from_block,
                        to_block,
                        block_number
                    );

                    match streams_clients
                        .stream(
                            stream_id,
                            &event_message,
                            params.index_event_in_order,
                            is_trace_event,
                        )
                        .await
                    {
                        Ok(streamed) => {
                            if streamed > 0 {
                                info!(
                                    "{}::{} - {} - {} events {}",
                                    params.contract_name,
                                    params.event_info.name,
                                    "STREAMED",
                                    streamed,
                                    format!("- block: {} - network: {}", block_number, network)
                                );
                            }
                        }
                        Err(e) => {
                            // Don't propagate: callback retry would re-run
                            // PG/CH/CSV inserts and duplicate rows (see
                            // `streams::publish_with_retry` header).
                            // Instant-mode consumers lose this message;
                            // Finalized-mode buffers are unaffected.
                            error!(
                                contract = %params.contract_name,
                                event = %params.event_info.name,
                                %network,
                                block_number,
                                error = %e,
                                "Stream publish failed after retries, dropping to avoid \
                                 re-running PG inserts on callback retry"
                            );
                        }
                    }
                }
            }

            let event_message = EventMessage {
                event_name: params.event_info.abi_name().to_string(),
                event_data: Value::Array(chat_event_data),
                event_signature_hash: params.event.selector(),
                network: network.clone(),
                block_number: from_block.to::<u64>(),
            };

            if let Some(chat_clients) = params.chat_clients.as_ref() {
                if !chat_clients.is_in_block_range_to_send(&from_block, &to_block) {
                    warn!(
                        "{}::{} - {} - messages has a max 10 block range due the rate limits - {}",
                        params.contract_name,
                        params.event_info.name,
                        "CHAT_MESSAGES_DISABLED",
                        format!("- blocks: {} - {} - network: {}", from_block, to_block, network)
                    );
                } else {
                    match chat_clients
                        .send_message(
                            &event_message,
                            params.index_event_in_order,
                            &from_block,
                            &to_block,
                        )
                        .await
                    {
                        Ok(messages_sent) => {
                            if messages_sent > 0 {
                                info!(
                                    "{}::{} - {} - {} events {}",
                                    params.contract_name,
                                    params.event_info.name,
                                    "CHAT_MESSAGES_SENT",
                                    messages_sent,
                                    format!(
                                        "- blocks: {} - {} - network: {}",
                                        from_block, to_block, network
                                    )
                                );
                            }
                        }
                        Err(e) => {
                            // Same rationale as the stream-publish branch
                            // above: do not propagate so the callback-level
                            // retry doesn't re-run PG/ClickHouse/CSV inserts.
                            error!(
                                contract = %params.contract_name,
                                event = %params.event_info.name,
                                %network,
                                from_block = %from_block,
                                to_block = %to_block,
                                error = %e,
                                "Chat message send failed, dropping to avoid re-running \
                                 PG inserts on callback retry"
                            );
                        }
                    }
                }
            }

            info!(
                "{}::{} - {} - {} events {}",
                params.contract_name,
                params.event_info.name,
                "INDEXED",
                indexed_count,
                format!("- blocks: {} - {} - network: {}", from_block, to_block, network)
            );

            Ok(())
        }
        .boxed()
    });

    let callback = Arc::clone(&shared_callback);
    let event_callback: EventCallbackType =
        Arc::new(move |events| callback(CallbackResult::Event(events)));

    let callback = Arc::clone(&shared_callback);
    let trace_callback: TraceCallbackType =
        Arc::new(move |traces| callback(CallbackResult::Trace(traces)));

    EventCallbacks { trace_callback, event_callback }
}

#[derive(thiserror::Error, Debug)]
pub enum ProcessIndexersError {
    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(#[from] io::Error),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("Could not read ABI items: {0}")]
    CouldNotReadAbiItems(#[from] ReadAbiError),

    #[error("Could not append headers to csv: {0}")]
    CsvHeadersAppendError(#[from] csv::Error),

    #[error("{0}")]
    CreateContractInformationError(#[from] CreateContractInformationError),

    #[error("{0}")]
    CreateCsvFileForEventError(#[from] CreateCsvFileForEvent),

    #[error("{0}")]
    ParamTypeError(#[from] ParamTypeError),

    #[error("Event name not found in ABI for contract: {0} - event: {1}")]
    EventNameNotFoundInAbi(String, String),

    #[error("Contract name is reserved: {0}. Please use another contract name.")]
    ContractNameConflict(String),

    #[error("{0}")]
    ParseAbiError(#[from] ParseAbiError),

    #[error("Table column type resolution error: {0}")]
    TableColumnTypeResolutionError(String),
}

/// Test-only crash-recovery hook. Exists only so crash-recovery tests can
/// kill the process after a custom-table transaction commits and before the
/// cursor advances. Must never be set in production.
///
/// When `RINDEXER_TEST_ONLY_PAUSE_AFTER_TABLE_OPS` is a file path, write that
/// file after the table-operation transaction commits and block until the
/// file is removed. Unset, this returns immediately and does no other work.
async fn pause_after_table_ops() -> Result<(), String> {
    // Production path: the variable is unset. Return before any other work.
    let Ok(path) = std::env::var("RINDEXER_TEST_ONLY_PAUSE_AFTER_TABLE_OPS") else {
        return Ok(());
    };
    if path.is_empty() {
        return Ok(());
    }

    // The hook stalls indexing on purpose. Say so once, loudly, if it is on.
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        warn!(
            "TEST-ONLY HOOK ACTIVE: RINDEXER_TEST_ONLY_PAUSE_AFTER_TABLE_OPS is set to '{}'. Indexing pauses after each custom-table commit until that file is removed. This exists only for crash-recovery tests and must never be set in production.",
            path
        );
    });

    let flag = std::path::PathBuf::from(&path);
    if let Some(parent) = flag.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    std::fs::write(&flag, b"table-ops-committed").map_err(|e| e.to_string())?;
    loop {
        if !crate::system_state::is_running() {
            return Err("Shutdown requested".to_string());
        }
        if !flag.exists() {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

pub async fn process_events(
    project_path: &Path,
    manifest: &Manifest,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    network_providers: &[CreateNetworkProvider],
) -> Result<Vec<EventCallbackRegistryInformation>, ProcessIndexersError> {
    // Rust hosts (rflow) read the manifest straight off disk, where column
    // types are still inferred. Fill those before the storage callbacks clone
    // the tables. No-code already resolved on this manifest, so this is a
    // no-op there — and it must NOT rename filter contracts (that rename
    // already happened, and doing it again would double the `Filter` suffix).
    let mut manifest = manifest.clone();
    ensure_table_column_types(project_path, &mut manifest)?;

    let mut events: Vec<EventCallbackRegistryInformation> = vec![];

    for mut contract in manifest.all_contracts().clone() {
        let contract_events = process_contract(
            project_path,
            &manifest,
            #[cfg(feature = "postgres")]
            postgres.clone(),
            #[cfg(feature = "clickhouse")]
            clickhouse.clone(),
            network_providers,
            &mut contract,
        )
        .await?;

        events.extend(contract_events);
    }

    Ok(events)
}

/// Fills custom-table column types that the yaml left for ABI inference.
/// Does not rename contracts.
fn ensure_table_column_types(
    project_path: &Path,
    manifest: &mut Manifest,
) -> Result<(), ProcessIndexersError> {
    for contract in &mut manifest.contracts {
        let needs = contract.tables.as_ref().is_some_and(|tables| tables_need_column_types(tables));
        if !needs {
            continue;
        }
        let is_filter = contract.is_filter();
        let abi_items = ABIItem::get_abi_items(project_path, contract, is_filter)?;
        let event_abi_types = build_event_abi_types(abi_items).map_err(|error| {
            ProcessIndexersError::TableColumnTypeResolutionError(error.to_string())
        })?;
        if let Some(tables) = &mut contract.tables {
            resolve_tables_against_abi(tables, &event_abi_types).map_err(|error| {
                ProcessIndexersError::TableColumnTypeResolutionError(error.to_string())
            })?;
        }
    }
    Ok(())
}

fn tables_need_column_types(tables: &[crate::manifest::contract::Table]) -> bool {
    tables.iter().any(|table| table.columns.iter().any(|column| column.column_type.is_none()))
}

async fn process_contract(
    project_path: &Path,
    manifest: &Manifest,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    network_providers: &[CreateNetworkProvider],
    contract: &mut Contract,
) -> Result<Vec<EventCallbackRegistryInformation>, ProcessIndexersError> {
    if contract.name.to_lowercase() == NATIVE_TRANSFER_CONTRACT_NAME.to_lowercase() {
        return Err(ProcessIndexersError::ContractNameConflict(contract.name.to_string()));
    }

    // Build providers map for view calls
    let providers: Arc<HashMap<String, Arc<dyn ChainProvider>>> = Arc::new(
        network_providers
            .iter()
            .map(|p| (p.network_name.clone(), p.client.clone() as Arc<dyn ChainProvider>))
            .collect(),
    );

    // Build multicall3 addresses map from network configs
    let multicall_addresses: Arc<HashMap<String, Option<String>>> = Arc::new(
        manifest.networks.iter().map(|n| (n.name.clone(), n.multicall3_address.clone())).collect(),
    );

    // TODO - this could be shared with `get_abi_items`
    let abi_str = contract.parse_abi(project_path)?;
    let abi: JsonAbi = serde_json::from_str(&abi_str)?;
    let is_filter = contract.identify_and_modify_filter();
    let abi_items = ABIItem::get_abi_items(project_path, contract, is_filter)?;
    let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;

    let mut events: Vec<EventCallbackRegistryInformation> = vec![];

    for event_info in event_names {
        let event_name = event_info.abi_name().to_string();
        let event = json_abi_event(&abi, &event_info).ok_or_else(|| {
            ProcessIndexersError::EventNameNotFoundInAbi(contract.name.clone(), event_name.clone())
        })?;

        let contract_information = ContractInformation::create(
            project_path,
            contract,
            network_providers,
            noop_decoder(),
            manifest,
        )?;

        let mut csv: Option<Arc<AsyncCsvAppender>> = None;
        if contract.generate_csv.unwrap_or(true) && manifest.storage.csv_enabled() {
            let csv_path =
                manifest.storage.csv.as_ref().map_or(PathBuf::from("generated_csv"), |c| {
                    crate::generator::csv_path(&c.path)
                });

            let headers: Vec<String> = event_info.csv_headers_for_event();
            let csv_path_str = csv_path.to_str().expect("Failed to convert csv path to string");
            let csv_path =
                event_info.create_csv_file_for_event(project_path, &contract.name, csv_path_str)?;
            let csv_appender = AsyncCsvAppender::new(&csv_path);
            if !Path::new(&csv_path).exists() {
                csv_appender.append_header(headers).await?;
            }

            csv = Some(Arc::new(csv_appender));
        }

        let sql_column_names = generate_column_names_only_with_base_properties(&event_info.inputs);
        let sql_event_table_name =
            generate_event_table_full_name(&manifest.name, &contract.name, &event_info.name);

        let streams_client = if let Some(streams) = &contract.streams {
            Some(StreamsClients::new(streams.clone()).await)
        } else {
            None
        };

        let chat_clients = if let Some(chats) = &contract.chat {
            Some(ChatClients::new(chats.clone()).await)
        } else {
            None
        };

        let index_event_in_order =
            contract.index_event_in_order.as_ref().is_some_and(|vec| vec.contains(&event_name));

        // Build custom tables for this contract
        let contract_tables: Vec<TableRuntime> = contract
            .tables
            .as_ref()
            .map(|tables| {
                tables
                    .iter()
                    .map(|table| TableRuntime::new(table.clone(), &manifest.name, &contract.name))
                    .collect()
            })
            .unwrap_or_default();

        // Store raw events when this event's raw event table exists — same
        // predicate the DDL and migrations use (include_events plus events
        // that drive custom tables, the reorg recomputation source of truth)
        let store_raw_events = contract.stores_raw_events(&event_name);

        let is_factory_event = contract.is_factory_only_event(&event_name);
        let atomic_safe_concurrency =
            index_event_in_order || manifest.config.callback_concurrency.unwrap_or(1) <= 1;

        let tables_arc = Arc::new(contract_tables);
        let streams_arc = Arc::new(streams_client);
        let event = EventCallbackRegistryInformation {
            id: generate_random_id(10),
            indexer_name: manifest.name.clone(),
            event_name: event_name.clone(),
            index_event_in_order,
            topic_id: event_info.topic_id(),
            contract: contract_information,
            callback: no_code_callback(Arc::new(NoCodeCallbackParams {
                event_info,
                indexer_name: manifest.name.clone(),
                contract_name: contract.name.clone(),
                event: event.clone(),
                index_event_in_order,
                csv,
                #[cfg(feature = "postgres")]
                postgres: postgres.clone(),
                #[cfg(feature = "clickhouse")]
                clickhouse: clickhouse.clone(),
                sql_event_table_name,
                sql_column_names,
                streams_clients: Arc::clone(&streams_arc),
                chat_clients: Arc::new(chat_clients),
                tables: Arc::clone(&tables_arc),
                store_raw_events,
                binary_storage: manifest.storage.postgres_binary_storage(),
                providers: providers.clone(),
                constants: Arc::new(manifest.constants.clone()),
                multicall_addresses: multicall_addresses.clone(),
                is_factory_event,
                atomic_safe_concurrency,
            }))
            .event_callback,
            tables: tables_arc,
            reorg_sender: None,
            streams_clients: streams_arc,
            providers: providers.clone(),
            constants: Arc::new(manifest.constants.clone()),
            multicall_addresses: multicall_addresses.clone(),
        };

        events.push(event);
    }

    Ok(events)
}

pub async fn process_trace_events(
    project_path: &Path,
    manifest: &mut Manifest,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    network_providers: &[CreateNetworkProvider],
) -> Result<Vec<TraceCallbackRegistryInformation>, ProcessIndexersError> {
    let mut events: Vec<TraceCallbackRegistryInformation> = vec![];

    if !manifest.has_enabled_native_transfers() {
        return Ok(events);
    }

    let abi_str = NATIVE_TRANSFER_ABI;
    let abi: JsonAbi = serde_json::from_str(abi_str)?;

    #[allow(clippy::useless_conversion)]
    let abi_items: Vec<ABIItem> = serde_json::from_str(abi_str)?;
    let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;

    let contract = &manifest.native_transfers;
    let contract_name = NATIVE_TRANSFER_CONTRACT_NAME.to_string();

    for event_info in event_names {
        let event_name = event_info.abi_name().to_string();
        let event = json_abi_event(&abi, &event_info).ok_or_else(|| {
            ProcessIndexersError::EventNameNotFoundInAbi(contract_name.clone(), event_name.clone())
        })?;

        let trace_information =
            TraceInformation::create(manifest.native_transfers.clone(), network_providers)?;

        let nt_tables: Vec<TableRuntime> = manifest
            .native_transfers
            .tables
            .as_ref()
            .map(|tables| {
                tables
                    .iter()
                    .map(|table| TableRuntime::new(table.clone(), &manifest.name, &contract_name))
                    .collect()
            })
            .unwrap_or_default();
        let nt_tables_arc = Arc::new(nt_tables);

        let mut csv: Option<Arc<AsyncCsvAppender>> = None;
        if contract.generate_csv.unwrap_or(true) && manifest.storage.csv_enabled() {
            let csv_path =
                manifest.storage.csv.as_ref().map_or(PathBuf::from("generated_csv"), |c| {
                    crate::generator::csv_path(&c.path)
                });

            let headers: Vec<String> = event_info.csv_headers_for_event();
            let csv_path_str = csv_path.to_str().expect("Failed to convert csv path to string");
            let csv_path =
                event_info.create_csv_file_for_event(project_path, &contract_name, csv_path_str)?;
            let csv_appender = AsyncCsvAppender::new(&csv_path);
            if !Path::new(&csv_path).exists() {
                csv_appender.append_header(headers).await?;
            }

            csv = Some(Arc::new(csv_appender));
        }

        let sql_column_names = generate_column_names_only_with_base_properties(&event_info.inputs);
        let sql_event_table_name =
            generate_event_table_full_name(&manifest.name, &contract_name, &event_info.name);

        let streams_client = if let Some(streams) = &contract.streams {
            Some(StreamsClients::new(streams.clone()).await)
        } else {
            None
        };
        let streams_arc = Arc::new(streams_client);

        let chat_clients = if let Some(chats) = &contract.chat {
            Some(ChatClients::new(chats.clone()).await)
        } else {
            None
        };

        // Build providers map for view calls (native transfers don't use them but need for struct)
        let providers: Arc<HashMap<String, Arc<dyn ChainProvider>>> = Arc::new(
            network_providers
                .iter()
                .map(|p| (p.network_name.clone(), p.client.clone() as Arc<dyn ChainProvider>))
                .collect(),
        );

        // Build multicall3 addresses map from network configs
        let multicall_addresses: Arc<HashMap<String, Option<String>>> = Arc::new(
            manifest
                .networks
                .iter()
                .map(|n| (n.name.clone(), n.multicall3_address.clone()))
                .collect(),
        );

        let callback_params = Arc::new(NoCodeCallbackParams {
            event_info: event_info.clone(),
            indexer_name: manifest.name.clone(),
            contract_name: contract_name.clone(),
            event: event.clone(),
            index_event_in_order: false,
            csv,
            #[cfg(feature = "postgres")]
            postgres: postgres.clone(),
            #[cfg(feature = "clickhouse")]
            clickhouse: clickhouse.clone(),
            sql_event_table_name,
            sql_column_names,
            streams_clients: Arc::clone(&streams_arc),
            chat_clients: Arc::new(chat_clients),
            tables: nt_tables_arc.clone(),
            store_raw_events: true, // Native transfers always store raw events
            binary_storage: manifest.storage.postgres_binary_storage(),
            providers,
            constants: Arc::new(manifest.constants.clone()),
            multicall_addresses,
            is_factory_event: false,
            // Trace/native-transfer streams keep legacy cursor semantics: their
            // OUTER cursor advance is unconditional (evm_trace_update_progress…
            // ignores the callback result), so the atomic path buys nothing and
            // must not engage.
            atomic_safe_concurrency: false,
        });

        let event = TraceCallbackRegistryInformation {
            id: generate_random_id(10),
            indexer_name: manifest.name.clone(),
            event_name: event_name.clone(),
            contract_name: contract_name.clone(),
            trace_information: trace_information.clone(),
            callback: no_code_callback(callback_params).trace_callback,
            tables: nt_tables_arc,
            streams_clients: streams_arc,
        };

        events.push(event);
    }

    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::contract::ColumnType;
    use std::path::PathBuf;

    const NT_TABLES_YAML: &str = r#"
name: test-indexer
project_type: no-code
networks:
  - name: ethereum
    chain_id: 1
    rpc: https://eth.rpc.example.com
native_transfers:
  enabled: true
  tables:
    - name: balances
      columns:
        - name: account
        - name: total_sent
      events:
        - event: NativeTransfer
          operations:
            - type: upsert
              where:
                account: "$from"
              set:
                - column: total_sent
                  action: add
                  value: "$value"
contracts: []
storage:
  postgres:
    enabled: true
"#;

    #[test]
    fn resolve_table_column_types_resolves_native_transfer_tables() {
        let mut manifest: Manifest =
            serde_yaml::from_str(NT_TABLES_YAML).expect("parse manifest yaml");

        // Any path is fine — contracts vector is empty, so no ABI file is read.
        resolve_table_column_types(&PathBuf::from("/tmp"), &mut manifest)
            .expect("native-transfer table columns resolve against synthetic ABI");

        let tables = manifest
            .native_transfers
            .tables
            .as_ref()
            .expect("native_transfers.tables retained after resolution");
        assert_eq!(tables.len(), 1);
        let table = &tables[0];
        assert_eq!(table.name, "balances");

        let account =
            table.columns.iter().find(|c| c.name == "account").expect("account column present");
        assert_eq!(account.resolved_type(), &ColumnType::Address);

        let total_sent = table
            .columns
            .iter()
            .find(|c| c.name == "total_sent")
            .expect("total_sent column present");
        assert_eq!(total_sent.resolved_type(), &ColumnType::Uint256);
    }

    #[test]
    fn duplicate_event_names_resolve_to_their_own_abi_overload() {
        let abi_json = r#"[
            {"type":"event","name":"Foo","inputs":[{"name":"a","type":"uint256","indexed":false}],"anonymous":false},
            {"type":"event","name":"Foo","inputs":[{"name":"b","type":"address","indexed":true}],"anonymous":false}
        ]"#;
        let abi: alloy::json_abi::JsonAbi = serde_json::from_str(abi_json).unwrap();
        let items: Vec<crate::abi::ABIItem> = serde_json::from_str(abi_json).unwrap();
        let events =
            crate::abi::ABIItem::extract_event_names_and_signatures_from_abi(items).unwrap();

        let first = super::json_abi_event(&abi, &events[0]).unwrap();
        let second = super::json_abi_event(&abi, &events[1]).unwrap();
        assert_eq!(first.signature(), "Foo(uint256)");
        assert_eq!(second.signature(), "Foo(address)");
        assert_ne!(first.selector(), second.selector());
    }
}
