//! Tables support for no-code aggregation tables.
//!
//! This module provides runtime processing of table operations
//! defined in the rindexer.yaml configuration, allowing upsert, update,
//! and delete operations on custom tables without writing Rust code.
//!
//! ## Auto-Injected Columns
//!
//! Every custom table automatically gets these metadata columns:
//!
//! - `rindexer_sequence_id` (NUMERIC) - Unique ID for deterministic ordering
//!   computed as: `block_number * 100_000_000 + tx_index * 100_000 + log_index`
//! - `rindexer_block_number` (BIGINT NOT NULL) - The block number of the event
//! - `rindexer_block_timestamp` (TIMESTAMPTZ NOT NULL) - The block timestamp of the event
//!   **Only added when `timestamp: true` is set on the table.**
//!   When enabled but metadata lacks the timestamp, it's batch-fetched from RPC and cached.
//! - `rindexer_tx_hash` (CHAR(66) NOT NULL) - The transaction hash of the event
//! - `rindexer_block_hash` (CHAR(66) NOT NULL) - The block hash of the event
//! - `rindexer_contract_address` (CHAR(42) NOT NULL) - The contract address that emitted the event
//!
//! These columns are automatically set by rindexer and do NOT need to be defined
//! in your YAML configuration.
//!
//! ## Supported Value References
//!
//! In the YAML config, you can reference values using the `$` prefix:
//!
//! - **Explicit NULL**: `$null` - Set a column to SQL NULL (only works if column is nullable)
//! - **Conditional values**: `$if(condition, trueValue, falseValue)` - Conditionally set value
//!   - Example: `$if($amount > 0, $amount, $null)` - Use amount if positive, else null
//!   - Supports all condition operators: `==`, `!=`, `>`, `<`, `>=`, `<=`, `&&`, `||`
//! - **Event fields**: `$from`, `$to`, `$value`, etc. (any field from the event)
//! - **Nested tuple fields**: `$data.amount`, `$info.token.address` (for events with tuples/structs)
//! - **Array indexing**: `$ids[0]`, `$data.tokens[1]` (access specific array elements)
//! - **Post-array field access**: `$transfers[0].amount`, `$orders[1].maker` (array element then named field)
//! - **String templates**: `"Pool: $token0/$token1"`, `"$from-$to"` (embed fields in strings)
//! - **View calls**: `$call($rindexer_contract_address, "balanceOf(address)", $holder)` (on-chain data)
//!   - **Position-based access**: `$call($addr, "getReserves()")[0]` - access tuple/array elements by index
//!   - **Named field access**: `$call($addr, "getReserves() returns (uint112 reserve0, uint112 reserve1)").reserve0`
//!   - **Chained access**: `$call($addr, "getData() returns ((uint256 x, uint256 y) point)").point.x`
//! - **Constants**: `$constant(name)` - Reference user-defined constants from the YAML config
//!   - **Simple constants**: Same value for all networks
//!   - **Network-scoped constants**: Different value per network (auto-resolved based on current network)
//! - **Transaction metadata** (all prefixed with `rindexer_` to avoid conflicts with event fields):
//!   - `$rindexer_block_number` - The block number
//!   - `$rindexer_block_timestamp` - The block timestamp (as TIMESTAMPTZ)
//!   - `$rindexer_tx_hash` - The transaction hash (as hex string)
//!   - `$rindexer_block_hash` - The block hash (as hex string)
//!   - `$rindexer_contract_address` - The contract address that emitted the event
//!   - `$rindexer_log_index` - The log index within the transaction
//!   - `$rindexer_tx_index` - The transaction index within the block
//!
//! ## Filter Expressions
//!
//! The `filter` field supports powerful expressions for filtering events:
//!
//! - **Comparison operators**: `==`, `!=`, `>`, `<`, `>=`, `<=`
//! - **Logical operators**: `&&` (and), `||` (or)
//! - **Nested field access**: `data.amount`, `info.token.address`
//!
//! Examples:
//! ```yaml
//! # Simple comparison
//! filter: "to != 0x0000000000000000000000000000000000000000"
//!
//! # Multiple conditions with AND
//! filter: "value > 0 && from != 0x0000000000000000000000000000000000000000"
//!
//! # Complex expression with OR
//! filter: "value >= 1000000 || (from == 0x1234... && to != 0x5678...)"
//!
//! # Nested field access
//! filter: "data.amount > 0 && data.recipient != 0x0000..."
//! ```
//!
//! ## Global Tables
//!
//! For aggregate/counter tables that need only one row per network, use `global: true`.
//! Global tables don't require a `where` clause - the primary key is just `network`.
//!
//! ## Array Iteration
//!
//! For events with parallel arrays (like ERC1155 `TransferBatch`), use `iterate` to process
//! each array element as a separate operation:
//!
//! ```yaml
//! events:
//!   - event: TransferBatch
//!     iterate:
//!       - "$ids as token_id"       # First array to iterate
//!       - "$values as amount"      # Second array (must be same length)
//!     operations:
//!       - type: upsert
//!         where:
//!           holder: $to
//!           token_id: $token_id    # Use the aliased value
//!         set:
//!           - column: balance
//!             action: add
//!             value: $amount       # Use the aliased value
//! ```
//!
//! This creates one operation per array element, with `$token_id` and `$amount` bound to
//! the corresponding elements at each index.
//!
//! ## Example YAML
//!
//! ```yaml
//! tables:
//!   # Regular table with per-address rows
//!   - name: token_balances
//!     columns:
//!       - name: holder         # Will be primary key (used in 'where')
//!       - name: balance
//!         default: "0"
//!     events:
//!       - event: Transfer
//!         operations:
//!           - type: upsert
//!             where:
//!               holder: $to    # This makes 'holder' the primary key
//!             filter: "to != 0x0000000000000000000000000000000000000000"
//!             set:
//!               - column: balance
//!                 action: add
//!                 value: $value
//!
//!   # Global table for aggregate counters (one row per network)
//!   - name: token_supply
//!     global: true             # No 'where' clause needed
//!     columns:
//!       - name: total_supply
//!         default: "0"
//!     events:
//!       - event: Transfer
//!         operations:
//!           - type: upsert
//!             filter: "from == 0x0000..."  # Mint events
//!             set:
//!               - column: total_supply
//!                 action: add
//!                 value: $value
//! ```

#[cfg(any(feature = "postgres", feature = "clickhouse"))]
use crate::database::batch_operations::{BatchOperationColumnBehavior, DynamicColumnDefinition};
#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::{
    batch_operations::execute_dynamic_batch_operation as execute_clickhouse_dynamic_batch_operation,
    client::ClickhouseClient,
};
#[cfg(feature = "postgres")]
use crate::database::{
    generate::generate_indexer_contract_schema_name,
    postgres::{
        batch_operations::execute_dynamic_batch_operation,
        client::{pg_error_to_string, PostgresClient},
        generate::{generate_internal_event_table_name, generate_table_op_claim_table_sql},
        write_mode::PgWriteMode,
    },
};
#[cfg(feature = "postgres")]
use crate::indexer::reorg::task::{is_numeric_pg_type, journal_where_key};
use crate::{
    adaptive_concurrency::ADAPTIVE_CONCURRENCY,
    database::{
        batch_operations::{BatchOperationAction, BatchOperationSqlType, BatchOperationType},
        generate::generate_table_full_name,
        sql_type_wrapper::EthereumSqlTypeWrapper,
    },
    event::{evaluate_arithmetic, filter_by_expression, parse_filter_expression, ComputedValue},
    manifest::{
        contract::{
            compute_sequence_id, injected_columns, ColumnType, IterateBinding, OperationType,
            SetAction, SetColumn, Table, TableOperation,
        },
        core::Constants,
    },
    provider::ChainProvider,
    system_state::is_running,
    types::core::LogParam,
};
use alloy::{
    dyn_abi::{DynSolType, DynSolValue},
    json_abi::Param,
    primitives::{Address, Bytes, B256, I256, U256, U64},
};
use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::RwLock;
#[cfg(feature = "postgres")]
use tokio_postgres::Transaction as PgTransaction;
use tracing::{debug, info, warn};

/// Configuration for tracking and checkpointing progress during table operations.
#[derive(Clone)]
pub struct ProgressCheckpointConfig {
    pub indexer_name: String,
    pub contract_name: String,
    pub event_name: String,
    #[cfg(feature = "postgres")]
    pub postgres: Option<Arc<PostgresClient>>,
}

impl ProgressCheckpointConfig {
    pub fn new(
        indexer_name: String,
        contract_name: String,
        event_name: String,
        #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    ) -> Self {
        Self {
            indexer_name,
            contract_name,
            event_name,
            #[cfg(feature = "postgres")]
            postgres,
        }
    }

    /// Save the last synced block for a specific network.
    /// Only updates if the new block is higher than the current value.
    pub async fn checkpoint(&self, network: &str, block_number: u64) {
        #[cfg(feature = "postgres")]
        if let Some(postgres) = &self.postgres {
            let schema =
                generate_indexer_contract_schema_name(&self.indexer_name, &self.contract_name);
            let table_name = generate_internal_event_table_name(&schema, &self.event_name);
            let query = format!(
                "UPDATE rindexer_internal.{table_name} SET last_synced_block = {block_number} WHERE network = '{network}' AND {block_number} > last_synced_block"
            );
            if let Err(e) = postgres.batch_execute(&query).await {
                warn!("Failed to checkpoint progress at block {}: {:?}", block_number, e);
            } else {
                info!("Checkpointed {}::{} at block {}", self.event_name, network, block_number);
            }
        }
    }
}

/// Cache key type for view calls: (network, contract_address, calldata, block_number).
type ViewCallCacheKey = (String, Address, Bytes, u64);

/// Maximum entries in VIEW_CALL_CACHE before eviction.
/// Old block entries are removed since they won't be needed again.
const VIEW_CALL_CACHE_MAX_SIZE: usize = 10_000;

/// Global cache for view call results. Key is (network, contract, calldata, block_number).
/// Uses block_number for determinism - same call at same block always returns same result.
/// Evicts oldest block entries when exceeding VIEW_CALL_CACHE_MAX_SIZE.
static VIEW_CALL_CACHE: Lazy<RwLock<HashMap<ViewCallCacheKey, DynSolValue>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Cache key type for static view calls: (network, contract_address, calldata).
/// No block_number - static calls are for immutable data like token symbol/decimals.
type StaticCallCacheKey = (String, Address, Bytes);

/// Global cache for static view call results. Key is (network, contract, calldata).
/// For immutable onchain data (symbol, decimals, name) - cached forever, called at latest block.
static STATIC_CALL_CACHE: Lazy<RwLock<HashMap<StaticCallCacheKey, DynSolValue>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Cache key type for block timestamps: (network, block_number).
type BlockTimestampCacheKey = (String, u64);

/// Maximum entries in BLOCK_TIMESTAMP_CACHE before eviction.
const BLOCK_TIMESTAMP_CACHE_MAX_SIZE: usize = 10_000;

/// Global cache for block timestamps. Key is (network, block_number).
/// Block timestamps are immutable. Evicts oldest block entries when full.
static BLOCK_TIMESTAMP_CACHE: Lazy<RwLock<HashMap<BlockTimestampCacheKey, u64>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Evicts oldest entries from VIEW_CALL_CACHE when it exceeds max size.
/// Removes entries with the lowest block numbers since they won't be needed again.
async fn evict_old_view_call_cache_entries() {
    let mut cache = VIEW_CALL_CACHE.write().await;
    if cache.len() <= VIEW_CALL_CACHE_MAX_SIZE {
        return;
    }

    // Find the median block number and remove everything below it
    let mut block_numbers: Vec<u64> = cache.keys().map(|(_, _, _, block)| *block).collect();
    block_numbers.sort_unstable();

    if let Some(&cutoff_block) = block_numbers.get(block_numbers.len() / 2) {
        let before_len = cache.len();
        cache.retain(|(_, _, _, block), _| *block > cutoff_block);
        let removed = before_len - cache.len();
        if removed > 0 {
            info!(
                "VIEW_CALL_CACHE eviction: removed {} entries (blocks <= {}), {} remaining",
                removed,
                cutoff_block,
                cache.len()
            );
        }
    }
}

/// Evicts oldest entries from BLOCK_TIMESTAMP_CACHE when it exceeds max size.
async fn evict_old_block_timestamp_cache_entries() {
    let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
    if cache.len() <= BLOCK_TIMESTAMP_CACHE_MAX_SIZE {
        return;
    }

    let mut block_numbers: Vec<u64> = cache.keys().map(|(_, block)| *block).collect();
    block_numbers.sort_unstable();

    if let Some(&cutoff_block) = block_numbers.get(block_numbers.len() / 2) {
        let before_len = cache.len();
        cache.retain(|(_, block), _| *block > cutoff_block);
        let removed = before_len - cache.len();
        if removed > 0 {
            info!(
                "BLOCK_TIMESTAMP_CACHE eviction: removed {} entries (blocks <= {}), {} remaining",
                removed,
                cutoff_block,
                cache.len()
            );
        }
    }
}

/// Progress tracking key: (event_name, network)
type ProgressKey = (String, String);

/// Global counter for events fetched per (event_name, network).
/// Incremented when eth_getLogs returns events.
static EVENTS_FETCHED: Lazy<RwLock<HashMap<ProgressKey, std::sync::atomic::AtomicUsize>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Global counter for events processed per (event_name, network).
/// Incremented when view calls are resolved and event is ready for DB insert.
static EVENTS_PROCESSED: Lazy<RwLock<HashMap<ProgressKey, std::sync::atomic::AtomicUsize>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Resets progress counters for a fresh indexing run.
pub async fn reset_progress_counters() {
    EVENTS_FETCHED.write().await.clear();
    EVENTS_PROCESSED.write().await.clear();
}

/// Increments the fetched events counter for a (event_name, network) pair.
pub async fn increment_events_fetched(event_name: &str, network: &str, count: usize) {
    let key = (event_name.to_string(), network.to_string());
    let mut counters = EVENTS_FETCHED.write().await;
    counters
        .entry(key)
        .or_insert_with(|| std::sync::atomic::AtomicUsize::new(0))
        .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
}

/// Gets the current fetched count for a (event_name, network) pair.
async fn get_events_fetched(event_name: &str, network: &str) -> usize {
    let key = (event_name.to_string(), network.to_string());
    let counters = EVENTS_FETCHED.read().await;
    counters.get(&key).map(|c| c.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0)
}

/// Increments the processed events counter for a (event_name, network) pair.
async fn increment_events_processed(event_name: &str, network: &str, count: usize) {
    let key = (event_name.to_string(), network.to_string());
    let mut counters = EVENTS_PROCESSED.write().await;
    counters
        .entry(key)
        .or_insert_with(|| std::sync::atomic::AtomicUsize::new(0))
        .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
}

/// Gets the current processed count for a (event_name, network) pair.
async fn get_events_processed(event_name: &str, network: &str) -> usize {
    let key = (event_name.to_string(), network.to_string());
    let counters = EVENTS_PROCESSED.read().await;
    counters.get(&key).map(|c| c.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0)
}

/// Default limit for concurrent individual eth_call requests.
const DEFAULT_MAX_CONCURRENT_VIEW_CALLS: usize = 10;

/// Semaphore to limit concurrent individual view calls.
static VIEW_CALL_SEMAPHORE: Lazy<RwLock<Arc<tokio::sync::Semaphore>>> = Lazy::new(|| {
    RwLock::new(Arc::new(tokio::sync::Semaphore::new(DEFAULT_MAX_CONCURRENT_VIEW_CALLS)))
});

/// Configure the maximum number of concurrent view calls.
/// Should be called once at startup before any view calls are made.
/// If not called, defaults to 10 concurrent calls.
pub async fn configure_view_call_limit(limit: usize) {
    let mut semaphore = VIEW_CALL_SEMAPHORE.write().await;
    *semaphore = Arc::new(tokio::sync::Semaphore::new(limit));
    info!("View call concurrency limit set to {}", limit);
}

/// Default Multicall3 contract address - same on almost all EVM chains
/// See: https://www.multicall3.com/deployments
const DEFAULT_MULTICALL3_ADDRESS: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";

// Note: Batch size is now adaptive (5-100) via ADAPTIVE_CONCURRENCY.current_batch_size()
// It starts at 50 and scales down to 5 on rate limits, back up to 100 on consecutive successes.

/// Networks where Multicall3 is known to not be available.
/// This is populated at runtime when a Multicall3 call fails.
static NETWORKS_WITHOUT_MULTICALL3: Lazy<RwLock<std::collections::HashSet<String>>> =
    Lazy::new(|| RwLock::new(std::collections::HashSet::new()));

/// Represents a pending view call to be batched
#[derive(Debug, Clone)]
struct PendingViewCall {
    target: Address,
    calldata: Bytes,
    block_number: u64,
    network: String,
}

/// Gets the Multicall3 address for a network.
/// Uses custom address if provided, otherwise returns default.
fn get_multicall3_address(network_config: Option<&str>) -> Address {
    match network_config {
        Some(addr) if !addr.is_empty() => {
            addr.parse().unwrap_or_else(|_| DEFAULT_MULTICALL3_ADDRESS.parse().unwrap())
        }
        _ => DEFAULT_MULTICALL3_ADDRESS.parse().unwrap(),
    }
}

/// Helper to detect if an error looks like the Multicall3 contract isn't deployed.
fn result_hex_looks_like_no_contract(error: &str) -> bool {
    // Empty result often means no contract at that address
    error == "0x" || error.is_empty() || error.contains("0x0")
}

/// Prefetches view calls for a batch of events using Multicall3.
/// This batches multiple eth_call requests into a single RPC call per network/block.
/// Results are stored in VIEW_CALL_CACHE (for regular calls) or STATIC_CALL_CACHE (for static calls).
/// Falls back to individual calls if Multicall3 is not available on a network.
async fn prefetch_view_calls(
    tables: &[TableRuntime],
    event_name: &str,
    events_data: &[(Vec<LogParam>, String, TxMetadata)],
    providers: &HashMap<String, Arc<dyn ChainProvider>>,
    constants: &Constants,
    multicall_addresses: &HashMap<String, Option<String>>,
) {
    use std::collections::HashSet;

    // Exit early if shutdown requested
    if !is_running() {
        return;
    }

    // Count events per network and track block ranges for progress tracking
    let mut events_per_network: HashMap<String, usize> = HashMap::new();
    let mut block_range_per_network: HashMap<String, (u64, u64)> = HashMap::new(); // (min, max)
    for (_, network, tx_metadata) in events_data {
        *events_per_network.entry(network.clone()).or_default() += 1;
        let block = tx_metadata.block_number;
        block_range_per_network
            .entry(network.clone())
            .and_modify(|(min, max)| {
                if block < *min {
                    *min = block;
                }
                if block > *max {
                    *max = block;
                }
            })
            .or_insert((block, block));
    }

    // Collect all unique view calls needed - separate regular and static calls
    let mut pending_calls: Vec<PendingViewCall> = Vec::new();
    let mut pending_static_calls: Vec<PendingViewCall> = Vec::new();
    let mut seen_cache_keys: HashSet<ViewCallCacheKey> = HashSet::new();
    let mut seen_static_keys: HashSet<StaticCallCacheKey> = HashSet::new();

    // Track how many events are at each (network, block) for progress
    let mut events_per_block: HashMap<(String, u64), usize> = HashMap::new();
    for (_, network, tx_metadata) in events_data {
        *events_per_block.entry((network.clone(), tx_metadata.block_number)).or_default() += 1;
    }

    // Check what's already in cache
    {
        let cache = VIEW_CALL_CACHE.read().await;
        for key in cache.keys() {
            seen_cache_keys.insert(key.clone());
        }
    }
    {
        let cache = STATIC_CALL_CACHE.read().await;
        for key in cache.keys() {
            seen_static_keys.insert(key.clone());
        }
    }

    // Scan all table operations for $call patterns
    for table_runtime in tables {
        let event_mapping = match table_runtime.table.events.iter().find(|e| e.event == event_name)
        {
            Some(em) => em,
            None => continue,
        };

        for operation in &event_mapping.operations {
            // Collect value refs that might contain $call
            let mut value_refs: Vec<&str> = Vec::new();

            for value_ref in operation.where_clause.values() {
                value_refs.push(value_ref.as_str());
            }
            for set_col in &operation.set {
                value_refs.push(set_col.effective_value());
            }

            // For each event, try to resolve calls
            for (log_params, network, tx_metadata) in events_data {
                // Expand iterate bindings
                let expanded_params_list =
                    match expand_iterate_bindings(&event_mapping.iterate, log_params) {
                        Some(params) => params,
                        None => continue,
                    };

                for expanded_log_params in &expanded_params_list {
                    for value_ref in &value_refs {
                        // Find all $call patterns in this value
                        let call_patterns = find_call_patterns(value_ref);
                        for (_, _, call_expr) in call_patterns {
                            if let Some(view_call) = parse_view_call(&call_expr) {
                                // Try to resolve the call to concrete values
                                if let Some(pending) = resolve_view_call_to_pending(
                                    &view_call,
                                    expanded_log_params,
                                    tx_metadata,
                                    network,
                                    constants,
                                ) {
                                    if view_call.is_static {
                                        // Static calls use (network, target, calldata) as key - no block
                                        let static_key = (
                                            pending.network.clone(),
                                            pending.target,
                                            pending.calldata.clone(),
                                        );
                                        if !seen_static_keys.contains(&static_key) {
                                            seen_static_keys.insert(static_key);
                                            pending_static_calls.push(pending);
                                        }
                                    } else {
                                        // Regular calls include block in the key
                                        let cache_key = (
                                            pending.network.clone(),
                                            pending.target,
                                            pending.calldata.clone(),
                                            pending.block_number,
                                        );
                                        if !seen_cache_keys.contains(&cache_key) {
                                            seen_cache_keys.insert(cache_key);
                                            pending_calls.push(pending);
                                        }
                                    }
                                }
                            }
                        }

                        // Also check if the value itself is a direct $call
                        if is_view_call(value_ref) {
                            if let Some(view_call) = parse_view_call(value_ref) {
                                if let Some(pending) = resolve_view_call_to_pending(
                                    &view_call,
                                    expanded_log_params,
                                    tx_metadata,
                                    network,
                                    constants,
                                ) {
                                    if view_call.is_static {
                                        let static_key = (
                                            pending.network.clone(),
                                            pending.target,
                                            pending.calldata.clone(),
                                        );
                                        if !seen_static_keys.contains(&static_key) {
                                            seen_static_keys.insert(static_key);
                                            pending_static_calls.push(pending);
                                        }
                                    } else {
                                        let cache_key = (
                                            pending.network.clone(),
                                            pending.target,
                                            pending.calldata.clone(),
                                            pending.block_number,
                                        );
                                        if !seen_cache_keys.contains(&cache_key) {
                                            seen_cache_keys.insert(cache_key);
                                            pending_calls.push(pending);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let total_calls = pending_calls.len() + pending_static_calls.len();
    if total_calls == 0 {
        return;
    }

    let start = std::time::Instant::now();
    let total_events: usize = events_per_network.values().sum();

    // Execute static calls first (grouped by network only, use latest block)
    if !pending_static_calls.is_empty() {
        prefetch_static_calls_via_multicall(pending_static_calls, providers, multicall_addresses)
            .await;
    }

    // Then execute regular calls (grouped by network+block)
    if pending_calls.is_empty() {
        return;
    }

    // Check which networks have multicall disabled at runtime
    let networks_without_multicall = NETWORKS_WITHOUT_MULTICALL3.read().await;

    // Group calls by (network, block_number) for batching
    let mut grouped: HashMap<(String, u64), Vec<PendingViewCall>> = HashMap::new();
    for call in &pending_calls {
        grouped.entry((call.network.clone(), call.block_number)).or_default().push(call.clone());
    }

    // Create atomic counters for events processed per network
    let processed_per_network: HashMap<String, Arc<std::sync::atomic::AtomicUsize>> =
        events_per_network
            .keys()
            .map(|net| (net.clone(), Arc::new(std::sync::atomic::AtomicUsize::new(0))))
            .collect();

    // Execute batches in parallel with adaptive concurrency
    let mut batch_futures = Vec::new();

    // Create a shared semaphore based on initial adaptive limit
    let initial_limit = ADAPTIVE_CONCURRENCY.current();
    let initial_batch_size = ADAPTIVE_CONCURRENCY.current_batch_size();
    let adaptive_semaphore = Arc::new(tokio::sync::Semaphore::new(initial_limit));
    info!(
        "Starting $call resolution: {} concurrent batches, {} calls/batch (adaptive)",
        initial_limit, initial_batch_size
    );

    for ((network, block_number), calls) in grouped {
        if networks_without_multicall.contains(&network) {
            continue;
        }

        let multicall_config = multicall_addresses.get(&network).and_then(|v| v.as_deref());
        let multicall_address = get_multicall3_address(multicall_config);

        let provider = match providers.get(&network) {
            Some(p) => Arc::clone(p),
            None => continue,
        };

        // Get event count for this (network, block)
        let events_at_block = *events_per_block.get(&(network.clone(), block_number)).unwrap_or(&0);
        let processed_counter = processed_per_network.get(&network).cloned();

        // Use adaptive batch size
        let batch_size = ADAPTIVE_CONCURRENCY.current_batch_size();
        for chunk in calls.chunks(batch_size) {
            let chunk_vec: Vec<PendingViewCall> = chunk.to_vec();
            let network_clone = network.clone();
            let provider_clone = Arc::clone(&provider);
            let semaphore = adaptive_semaphore.clone();
            let counter = processed_counter.clone();
            let block_num = block_number;

            batch_futures.push(tokio::spawn(async move {
                let _permit = semaphore.acquire().await.ok()?;
                // Wait for backoff if rate limited (for free nodes)
                ADAPTIVE_CONCURRENCY.wait_for_backoff().await;
                let result = execute_multicall3_batch(
                    &provider_clone,
                    &network_clone,
                    block_num,
                    &chunk_vec,
                    multicall_address,
                )
                .await;

                // Report to adaptive concurrency controller
                match &result {
                    Ok(_) => {
                        ADAPTIVE_CONCURRENCY.record_success();
                    }
                    Err(e) => {
                        let err_str = e.to_string().to_lowercase();
                        if err_str.contains("429")
                            || err_str.contains("rate limit")
                            || err_str.contains("too many")
                        {
                            ADAPTIVE_CONCURRENCY.record_rate_limit();
                        } else {
                            ADAPTIVE_CONCURRENCY.record_error();
                        }
                    }
                }

                // Add events for this block to processed count
                if let Some(c) = counter {
                    c.fetch_add(events_at_block, std::sync::atomic::Ordering::Relaxed);
                }
                result.ok()
            }));
        }
    }

    drop(networks_without_multicall);

    // Increment global fetched counters for this batch
    for (network, count) in &events_per_network {
        increment_events_fetched(event_name, network, *count).await;
    }

    // Spawn progress reporter (logs every 2 seconds per network, sorted alphabetically)
    let mut networks: Vec<String> = events_per_network.keys().cloned().collect();
    networks.sort();
    let processed_for_reporter: HashMap<String, Arc<std::sync::atomic::AtomicUsize>> =
        processed_per_network.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let event_name_clone = event_name.to_string();
    let block_ranges = block_range_per_network.clone();
    let stop_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_signal_clone = stop_signal.clone();

    let progress_handle = tokio::spawn(async move {
        loop {
            // Sleep in small intervals, checking stop signal and global shutdown frequently
            for _ in 0..20 {
                if stop_signal_clone.load(std::sync::atomic::Ordering::Relaxed) || !is_running() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }

            let mut all_done = true;
            let mut total_processed: usize = 0;

            for network in &networks {
                let fetched = get_events_fetched(&event_name_clone, network).await;

                if let Some(batch_counter) = processed_for_reporter.get(network) {
                    let batch_done = batch_counter.load(std::sync::atomic::Ordering::Relaxed);
                    let global_processed =
                        get_events_processed(&event_name_clone, network).await + batch_done;
                    total_processed += global_processed;

                    if global_processed < fetched {
                        all_done = false;
                        let block_range = block_ranges
                            .get(network)
                            .map(|(min, max)| format!("blocks {}-{}", min, max))
                            .unwrap_or_default();
                        info!(
                            "{}::{} - IN-PROGRESS - {} - {} events - $call {}/{} ({:.0}%) - (total: {})",
                            event_name_clone,
                            network,
                            block_range,
                            fetched,
                            global_processed,
                            fetched,
                            (global_processed as f64 / fetched as f64) * 100.0,
                            total_processed
                        );
                    }
                }
            }
            if all_done {
                break;
            }
        }
    });

    // Wait for batches with shutdown check - abort immediately if shutdown requested
    // Convert to JoinHandles we can abort
    let handles: Vec<_> = batch_futures;

    // Poll for completion while checking shutdown signal
    let mut completed = 0;
    let total_batches = handles.len();

    loop {
        // Check for shutdown - abort all remaining tasks immediately
        if !is_running() {
            info!(
                "Shutdown requested - aborting {} remaining RPC batches",
                total_batches - completed
            );
            for handle in &handles {
                handle.abort();
            }
            stop_signal.store(true, std::sync::atomic::Ordering::Relaxed);
            progress_handle.abort();
            // Don't update progress counters - this batch wasn't completed
            return;
        }

        // Check if all done
        let all_done = handles.iter().all(|h| h.is_finished());
        if all_done {
            break;
        }

        // Count completed for logging
        completed = handles.iter().filter(|h| h.is_finished()).count();

        // Brief sleep to avoid busy-waiting
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    stop_signal.store(true, std::sync::atomic::Ordering::Relaxed);
    progress_handle.abort();

    // Collect results from completed handles
    let mut failed_count = 0;
    for handle in handles {
        if handle.await.is_err() {
            failed_count += 1;
        }
    }
    if failed_count > 0 {
        warn!("{} RPC batches failed (will fallback to individual calls)", failed_count);
    }

    // Increment global processed counters for this batch
    for (network, count) in &events_per_network {
        increment_events_processed(event_name, network, *count).await;
    }

    info!("{} - {} events resolved in {:?}", event_name, total_events, start.elapsed());
}

/// Prefetches static view calls (symbol, decimals, etc.) using Multicall3.
/// Groups ALL static calls by network and executes in large batches.
/// Uses "latest" block since static data doesn't change.
/// Results are stored in STATIC_CALL_CACHE.
async fn prefetch_static_calls_via_multicall(
    pending_calls: Vec<PendingViewCall>,
    providers: &HashMap<String, Arc<dyn ChainProvider>>,
    multicall_addresses: &HashMap<String, Option<String>>,
) {
    if pending_calls.is_empty() {
        return;
    }

    // Check which networks have multicall disabled
    let networks_without_multicall = NETWORKS_WITHOUT_MULTICALL3.read().await;

    // Group ALL calls by network only (not by block - static calls use latest)
    let mut grouped: HashMap<String, Vec<PendingViewCall>> = HashMap::new();
    for call in pending_calls {
        grouped.entry(call.network.clone()).or_default().push(call);
    }

    let mut batch_futures = Vec::new();

    // Create a shared semaphore based on adaptive limit
    let adaptive_semaphore = Arc::new(tokio::sync::Semaphore::new(ADAPTIVE_CONCURRENCY.current()));

    for (network, calls) in grouped {
        if networks_without_multicall.contains(&network) {
            debug!("Skipping static Multicall3 for {} (not available)", network);
            continue;
        }

        let multicall_config = multicall_addresses.get(&network).and_then(|v| v.as_deref());
        let multicall_address = get_multicall3_address(multicall_config);

        let provider = match providers.get(&network) {
            Some(p) => Arc::clone(p),
            None => continue,
        };

        // Batch ALL calls for this network together (using adaptive batch size)
        let batch_size = ADAPTIVE_CONCURRENCY.current_batch_size();
        for chunk in calls.chunks(batch_size) {
            let chunk_vec: Vec<PendingViewCall> = chunk.to_vec();
            let network_clone = network.clone();
            let provider_clone = Arc::clone(&provider);
            let semaphore = adaptive_semaphore.clone();

            batch_futures.push(tokio::spawn(async move {
                let _permit = semaphore.acquire().await.ok()?;
                // Wait for backoff if rate limited (for free nodes)
                ADAPTIVE_CONCURRENCY.wait_for_backoff().await;
                let result = execute_static_multicall3_batch(
                    &provider_clone,
                    &network_clone,
                    &chunk_vec,
                    multicall_address,
                )
                .await;

                // Report to adaptive concurrency controller
                match &result {
                    Ok(_) => {
                        ADAPTIVE_CONCURRENCY.record_success();
                    }
                    Err(e) => {
                        let err_str = e.to_string().to_lowercase();
                        if err_str.contains("429")
                            || err_str.contains("rate limit")
                            || err_str.contains("too many")
                        {
                            ADAPTIVE_CONCURRENCY.record_rate_limit();
                        } else {
                            ADAPTIVE_CONCURRENCY.record_error();
                        }
                    }
                }

                result.ok()
            }));
        }
    }

    drop(networks_without_multicall);

    if batch_futures.is_empty() {
        return;
    }

    // Wait for batches with shutdown check - abort immediately if shutdown requested
    let handles: Vec<_> = batch_futures;

    loop {
        // Check for shutdown - abort all remaining tasks immediately
        if !is_running() {
            info!("Shutdown requested - aborting {} static RPC batches", handles.len());
            for handle in &handles {
                handle.abort();
            }
            return;
        }

        // Check if all done
        if handles.iter().all(|h| h.is_finished()) {
            break;
        }

        // Brief sleep to avoid busy-waiting
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    // Collect results
    let mut failed = 0;
    for handle in handles {
        if handle.await.is_err() {
            failed += 1;
        }
    }
    if failed > 0 {
        warn!("Static batches: {} failed (will fallback to individual calls)", failed);
    }
}

/// Executes a batch of STATIC view calls using Multicall3 at "latest" block.
/// Results are stored in STATIC_CALL_CACHE (no block number in key).
async fn execute_static_multicall3_batch(
    provider: &dyn ChainProvider,
    network: &str,
    calls: &[PendingViewCall],
    multicall_address: Address,
) -> Result<(), String> {
    if calls.is_empty() {
        return Ok(());
    }

    debug!("Multicall3::{} - static batch of {} calls", network, calls.len());

    // Build aggregate3 calldata
    let selector = hex::decode("82ad56cb").unwrap();

    let call3_tuples: Vec<DynSolValue> = calls
        .iter()
        .map(|c| {
            DynSolValue::Tuple(vec![
                DynSolValue::Address(c.target),
                DynSolValue::Bool(true),
                DynSolValue::Bytes(c.calldata.to_vec()),
            ])
        })
        .collect();

    let encoded_calls = DynSolValue::Array(call3_tuples).abi_encode_params();
    let mut calldata = selector;
    calldata.extend(encoded_calls);

    // Execute at LATEST block using eth_call_latest
    let result_hex = match provider.eth_call_latest(multicall_address, Bytes::from(calldata)).await
    {
        Ok(r) => r,
        Err(e) => {
            let error_str = e.to_string();
            if error_str.contains("execution reverted")
                || error_str.contains("contract")
                || error_str.is_empty()
                || result_hex_looks_like_no_contract(&error_str)
            {
                warn!("Multicall3 not available on {} - falling back to individual calls", network);
                let mut no_multicall = NETWORKS_WITHOUT_MULTICALL3.write().await;
                no_multicall.insert(network.to_string());
            }
            return Err(format!("Static Multicall3 failed on {}: {}", network, e));
        }
    };

    // Skip cache work if shutdown requested - RPC completed but we're exiting
    if !is_running() {
        return Ok(());
    }

    // Decode results
    let result_bytes = hex::decode(result_hex.trim_start_matches("0x"))
        .map_err(|e| format!("Hex decode: {}", e))?;

    let result_type =
        DynSolType::Array(Box::new(DynSolType::Tuple(vec![DynSolType::Bool, DynSolType::Bytes])));

    let decoded =
        result_type.abi_decode(&result_bytes).map_err(|e| format!("ABI decode failed: {}", e))?;

    let results = match decoded {
        DynSolValue::Array(arr) => arr,
        _ => return Err("Unexpected result type".to_string()),
    };

    // Store results in STATIC cache (no block number in key)
    let mut cache = STATIC_CALL_CACHE.write().await;
    let mut cached_count = 0;

    for (i, result) in results.into_iter().enumerate() {
        if i >= calls.len() {
            break;
        }

        let call = &calls[i];
        // Static cache key: (network, target, calldata) - NO block number
        let cache_key = (call.network.clone(), call.target, call.calldata.clone());

        if let DynSolValue::Tuple(fields) = result {
            if fields.len() >= 2 {
                let success = matches!(fields[0], DynSolValue::Bool(true));
                if success {
                    if let DynSolValue::Bytes(return_data) = &fields[1] {
                        if let Some(decoded_value) = try_decode_return_value(return_data) {
                            cache.insert(cache_key, decoded_value);
                            cached_count += 1;
                        }
                    }
                }
            }
        }
    }

    debug!("Multicall3::{} - cached {}/{} static results", network, cached_count, calls.len());

    Ok(())
}

/// Resolves a ViewCall to a PendingViewCall with concrete address and calldata.
fn resolve_view_call_to_pending(
    view_call: &ViewCall,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    network: &str,
    constants: &Constants,
) -> Option<PendingViewCall> {
    use alloy::primitives::keccak256;

    // Resolve contract address
    let contract_address: Address = if view_call.contract_address.starts_with("$constant(") {
        let resolved = resolve_constants_in_value(&view_call.contract_address, constants, network)?;
        resolved.parse().ok()?
    } else if view_call.contract_address.starts_with('$') {
        let field_name = &view_call.contract_address[1..];
        if field_name == "rindexer_contract_address" {
            tx_metadata.contract_address
        } else {
            let value = resolve_field_path(field_name, log_params)?;
            match value {
                DynSolValue::Address(addr) => addr,
                _ => return None,
            }
        }
    } else {
        view_call.contract_address.parse().ok()?
    };

    // Parse function signature
    let (_, param_types) = parse_function_signature(&view_call.function_sig)?;

    // Build function selector
    let selector = &keccak256(view_call.function_sig.as_bytes())[..4];

    // Encode arguments
    let mut encoded_args = Vec::new();
    for (i, arg_str) in view_call.args.iter().enumerate() {
        let param_type = param_types.get(i)?;
        let value =
            resolve_arg_value(arg_str, log_params, tx_metadata, param_type, constants, network)?;
        encoded_args.push(value);
    }

    // Build calldata
    let calldata = if encoded_args.is_empty() {
        Bytes::copy_from_slice(selector)
    } else {
        let encoded = DynSolValue::Tuple(encoded_args).abi_encode_params();
        let mut data = selector.to_vec();
        data.extend(encoded);
        Bytes::from(data)
    };

    Some(PendingViewCall {
        target: contract_address,
        calldata,
        block_number: tx_metadata.block_number,
        network: network.to_string(),
    })
}

/// Executes a batch of view calls using Multicall3's aggregate3 function.
/// Results are stored in the VIEW_CALL_CACHE.
/// If the call fails (e.g., Multicall3 not deployed), marks the network as not having Multicall3.
async fn execute_multicall3_batch(
    provider: &dyn ChainProvider,
    network: &str,
    block_number: u64,
    calls: &[PendingViewCall],
    multicall_address: Address,
) -> Result<(), String> {
    if calls.is_empty() {
        return Ok(());
    }

    debug!("Multicall3::{} - batch of {} calls at block {}", network, calls.len(), block_number);

    // Build aggregate3 calldata
    // aggregate3((address,bool,bytes)[]) selector = 0x82ad56cb
    let selector = hex::decode("82ad56cb").unwrap();

    // Encode Call3 array: [(address target, bool allowFailure, bytes callData), ...]
    let call3_tuples: Vec<DynSolValue> = calls
        .iter()
        .map(|c| {
            DynSolValue::Tuple(vec![
                DynSolValue::Address(c.target),
                DynSolValue::Bool(true), // allowFailure = true so one failure doesn't fail all
                DynSolValue::Bytes(c.calldata.to_vec()),
            ])
        })
        .collect();

    let encoded_calls = DynSolValue::Array(call3_tuples).abi_encode_params();
    let mut calldata = selector;
    calldata.extend(encoded_calls);

    // Execute the multicall
    let result_hex = match provider
        .eth_call(multicall_address, Bytes::from(calldata), block_number)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            let error_str = e.to_string();
            // Check if this looks like a "contract not found" error
            // Common error messages: "execution reverted", "contract not deployed", empty response
            if error_str.contains("execution reverted")
                || error_str.contains("contract")
                || error_str.is_empty()
                || result_hex_looks_like_no_contract(&error_str)
            {
                warn!("Multicall3 not available on {} - falling back to individual calls", network);
                // Mark this network as not having Multicall3
                let mut no_multicall = NETWORKS_WITHOUT_MULTICALL3.write().await;
                no_multicall.insert(network.to_string());
            }
            return Err(format!("Multicall3 failed on {}: {}", network, e));
        }
    };

    // Decode the results: Result[] = [(bool success, bytes returnData), ...]
    let result_bytes = hex::decode(result_hex.trim_start_matches("0x"))
        .map_err(|e| format!("Hex decode: {}", e))?;

    // The result is ABI encoded as: bytes[] (dynamic array of bytes)
    // aggregate3 returns (Result[] memory returnData) where Result = (bool success, bytes returnData)
    let result_type =
        DynSolType::Array(Box::new(DynSolType::Tuple(vec![DynSolType::Bool, DynSolType::Bytes])));

    // Skip cache work if shutdown requested - RPC completed but we're exiting
    if !is_running() {
        return Ok(());
    }

    let decoded =
        result_type.abi_decode(&result_bytes).map_err(|e| format!("ABI decode failed: {}", e))?;

    let results = match decoded {
        DynSolValue::Array(arr) => arr,
        _ => return Err("Unexpected result type".to_string()),
    };

    // Store results in cache
    let mut cache = VIEW_CALL_CACHE.write().await;
    let mut cached_count = 0;

    for (i, result) in results.into_iter().enumerate() {
        if i >= calls.len() {
            break;
        }

        let call = &calls[i];
        let cache_key =
            (call.network.clone(), call.target, call.calldata.clone(), call.block_number);

        // Extract (success, returnData) from the tuple
        if let DynSolValue::Tuple(fields) = result {
            if fields.len() >= 2 {
                let success = matches!(fields[0], DynSolValue::Bool(true));
                if success {
                    if let DynSolValue::Bytes(return_data) = &fields[1] {
                        // Try to decode the return value
                        if let Some(decoded_value) = try_decode_return_value(return_data) {
                            cache.insert(cache_key, decoded_value);
                            cached_count += 1;
                        }
                    }
                }
            }
        }
    }

    drop(cache);

    debug!("Multicall3::{} - cached {}/{} results", network, cached_count, calls.len());

    // Skip eviction if shutdown requested
    if !is_running() {
        return Ok(());
    }

    // Evict old entries if cache is getting large
    evict_old_view_call_cache_entries().await;

    Ok(())
}

/// Prefetches block timestamps for a batch of events that need them.
/// This is called once at the start of table processing to batch all RPC calls together.
/// Results are stored in the global BLOCK_TIMESTAMP_CACHE.
async fn prefetch_block_timestamps(
    events_data: &[(Vec<LogParam>, String, TxMetadata)],
    providers: &HashMap<String, Arc<dyn ChainProvider>>,
    needs_timestamp: bool,
) {
    if !needs_timestamp {
        return;
    }

    // Exit early if shutdown requested
    if !is_running() {
        return;
    }

    // Collect unique (network, block_number) pairs that need fetching
    let mut blocks_to_fetch: HashMap<String, Vec<u64>> = HashMap::new();

    {
        let cache = BLOCK_TIMESTAMP_CACHE.read().await;
        for (_, network, tx_metadata) in events_data {
            // Skip if we already have the timestamp in metadata
            if tx_metadata.block_timestamp.is_some() {
                continue;
            }

            // Skip if already cached
            let cache_key = (network.clone(), tx_metadata.block_number);
            if cache.contains_key(&cache_key) {
                continue;
            }

            // Add to fetch list
            blocks_to_fetch.entry(network.clone()).or_default().push(tx_metadata.block_number);
        }
    }

    // Deduplicate block numbers per network
    for blocks in blocks_to_fetch.values_mut() {
        blocks.sort_unstable();
        blocks.dedup();
    }

    // Spawn tasks for parallel fetching with adaptive concurrency
    let mut handles = Vec::new();

    // Create adaptive semaphore based on current concurrency level
    let adaptive_semaphore = Arc::new(tokio::sync::Semaphore::new(ADAPTIVE_CONCURRENCY.current()));

    for (network, block_numbers) in blocks_to_fetch {
        if block_numbers.is_empty() {
            continue;
        }

        let Some(provider) = providers.get(&network).cloned() else {
            warn!("No provider for network {} to fetch block timestamps", network);
            continue;
        };

        // Split into batches using adaptive batch size
        let batch_size = ADAPTIVE_CONCURRENCY.current_batch_size();
        for chunk in block_numbers.chunks(batch_size) {
            let network_clone = network.clone();
            let provider_clone = Arc::clone(&provider);
            let block_numbers_u64: Vec<U64> = chunk.iter().map(|&n| U64::from(n)).collect();
            let semaphore = adaptive_semaphore.clone();

            let rpc_batch_size = batch_size;
            handles.push(tokio::spawn(async move {
                let _permit = semaphore.acquire().await.ok()?;
                // Wait for backoff if rate limited (for free nodes)
                ADAPTIVE_CONCURRENCY.wait_for_backoff().await;

                match provider_clone
                    .get_block_by_number_batch_with_size(
                        &block_numbers_u64,
                        false,
                        Some(rpc_batch_size),
                    )
                    .await
                {
                    Ok(blocks) => {
                        ADAPTIVE_CONCURRENCY.record_success();
                        Some((network_clone, blocks))
                    }
                    Err(e) => {
                        let err_str = e.to_string().to_lowercase();
                        if err_str.contains("429")
                            || err_str.contains("rate limit")
                            || err_str.contains("too many")
                        {
                            ADAPTIVE_CONCURRENCY.record_rate_limit();
                        } else {
                            ADAPTIVE_CONCURRENCY.record_error();
                        }
                        crate::metrics::definitions::BLOCK_TIMESTAMP_FETCH_FAILURES_TOTAL
                            .with_label_values(&[&network_clone])
                            .inc();
                        tracing::error!(
                            "Failed to batch fetch block timestamps for {}: {} — downstream writes will retry",
                            network_clone, e
                        );
                        None
                    }
                }
            }));
        }
    }

    if handles.is_empty() {
        return;
    }

    // Wait for completion with shutdown check - abort immediately if requested
    loop {
        if !is_running() {
            info!("Shutdown requested - aborting {} timestamp fetch tasks", handles.len());
            for handle in &handles {
                handle.abort();
            }
            return;
        }

        if handles.iter().all(|h| h.is_finished()) {
            break;
        }

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    // Collect results and insert into cache (skip eviction if shutdown)
    for handle in handles {
        if let Ok(Some((network, blocks))) = handle.await {
            // Skip cache work if shutdown requested
            if !is_running() {
                continue;
            }
            {
                let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
                for block in blocks {
                    let block_num = block.header.number;
                    let timestamp = block.header.timestamp;
                    cache.insert((network.clone(), block_num), timestamp);
                }
            }
            // Evict old entries if cache is getting large (skip during shutdown)
            if is_running() {
                evict_old_block_timestamp_cache_entries().await;
            }
        }
    }
}

/// Gets a block timestamp from the cache, or returns None if not cached.
/// Should be called after prefetch_block_timestamps has populated the cache.
async fn get_cached_block_timestamp(network: &str, block_number: u64) -> Option<u64> {
    let cache = BLOCK_TIMESTAMP_CACHE.read().await;
    cache.get(&(network.to_string(), block_number)).copied()
}

/// Returns a copy of the event batch with every missing block timestamp resolved from the
/// prefetch cache. Timestamp-dependent table operations must use this hydrated batch so all
/// expression forms see the same metadata and a cache miss cannot silently become NULL or zero.
async fn hydrate_block_timestamps(
    events_data: &[(Vec<LogParam>, String, TxMetadata)],
) -> Result<Vec<(Vec<LogParam>, String, TxMetadata)>, String> {
    let cache = BLOCK_TIMESTAMP_CACHE.read().await;
    let mut hydrated_events = Vec::with_capacity(events_data.len());

    for (log_params, network, tx_metadata) in events_data {
        let mut hydrated_metadata = tx_metadata.clone();
        if hydrated_metadata.block_timestamp.is_none() {
            let timestamp = cache
                .get(&(network.clone(), tx_metadata.block_number))
                .copied()
                .ok_or_else(|| {
                    format!(
                        "block_timestamp unavailable for block {} on {} after RPC prefetch",
                        tx_metadata.block_number, network
                    )
                })?;
            hydrated_metadata.block_timestamp = Some(U256::from(timestamp));
        }

        hydrated_events.push((log_params.clone(), network.clone(), hydrated_metadata));
    }

    Ok(hydrated_events)
}

/// Transaction metadata available for table value references.
#[derive(Clone, Debug)]
pub struct TxMetadata {
    pub block_number: u64,
    pub block_timestamp: Option<U256>,
    pub tx_hash: B256,
    pub block_hash: B256,
    pub contract_address: Address,
    pub log_index: U256,
    pub tx_index: u64,
}

/// Runtime representation of a table with resolved table name.
#[derive(Clone, Debug)]
pub struct TableRuntime {
    pub table: Table,
    pub full_table_name: String,
    pub indexer_name: String,
    pub contract_name: String,
}

impl TableRuntime {
    pub fn new(table: Table, indexer_name: &str, contract_name: &str) -> Self {
        let full_table_name = generate_table_full_name(
            indexer_name,
            contract_name,
            &table.name,
            table.database.as_deref(),
        );
        Self {
            table,
            full_table_name,
            indexer_name: indexer_name.to_string(),
            contract_name: contract_name.to_string(),
        }
    }
}

/// Warns when a column used by an add/subtract upsert has a `default` that
/// can't be canonicalized to a numeric literal (e.g. `1e18`). Postgres may
/// accept such a default in DDL, but rows created by the arithmetic upsert
/// would start from 0 instead — surfacing the divergence beats silently
/// computing wrong balances. Called once per table during manifest column
/// resolution; requires column types to be resolved first.
pub(crate) fn warn_on_unusable_arithmetic_defaults(table: &Table, table_label: &str) {
    for operation in table.all_operations() {
        // Only upserts create rows via the arithmetic insert path
        if operation.operation_type != OperationType::Upsert {
            continue;
        }
        for set_col in &operation.set {
            if !matches!(
                set_col.action,
                SetAction::Add | SetAction::Subtract | SetAction::Increment | SetAction::Decrement
            ) {
                continue;
            }
            let Some(column) = table.columns.iter().find(|c| c.name == set_col.column) else {
                continue;
            };
            let Some(default) = column.default.as_deref() else { continue };
            if arithmetic_insert_default(default, column.resolved_type()).is_none() {
                warn!(
                    "{}: column '{}' has default '{}' which is not a plain numeric literal; \
                     rows created by the '{:?}' operation will start from 0 instead of the \
                     default. Use a plain decimal value (e.g. \"1000000000000000000\").",
                    table_label, column.name, default, set_col.action
                );
            }
        }
    }
}

/// Data for a single table row to be processed.
#[derive(Clone, Debug)]
pub struct TableRowData {
    /// Column values keyed by column name
    pub columns: HashMap<String, EthereumSqlTypeWrapper>,
    /// Network for this row
    pub network: String,
    /// Log identity. The arithmetic claim is keyed on these so a retried log
    /// does not apply again. Empty `tx_hash` means "no identity" and the row
    /// is applied without a claim (cron runs and tests that predate the claim).
    pub tx_hash: String,
    pub log_index: i64,
    pub block_number: i64,
}

/// Checks if a value string contains arithmetic operators indicating it's a computed expression.
/// Computed expressions like "$value * 2", "$amount + $fee", "$ratio / 100", "10 ^ $decimals" will return true.
/// Also supports $call() in arithmetic: "$amount / (10 ^ $call($asset, \"decimals()\"))"
fn is_arithmetic_expression(value: &str) -> bool {
    // Must contain at least one arithmetic operator
    // Check for operators that are not part of comparison (==, !=, >=, <=)
    let has_operator = value.chars().enumerate().any(|(i, c)| {
        if c == '*' || c == '/' || c == '^' {
            true
        } else if c == '+' || c == '-' {
            // Check it's not a unary operator at the start
            i > 0
        } else {
            false
        }
    });

    // Must have operators AND contain either $field or $call references
    has_operator && (value.contains('$'))
}

/// Checks if an arithmetic expression contains $call() or $call_static() patterns that need async resolution.
fn arithmetic_has_calls(value: &str) -> bool {
    value.contains("$call(") || value.contains("$call_static(")
}

/// Checks if a value string is a conditional expression like `$if(condition, trueValue, falseValue)`.
fn is_conditional_value(value: &str) -> bool {
    value.starts_with("$if(") && value.ends_with(')')
}

/// Parses a conditional expression `$if(condition, trueValue, falseValue)`.
/// Returns (condition, true_value, false_value) or an error.
fn parse_conditional_value(value: &str) -> Result<(String, String, String), String> {
    // Strip "$if(" prefix and ")" suffix
    let inner = value
        .strip_prefix("$if(")
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| "Invalid $if() syntax".to_string())?;

    // Split by commas, but respect nested parentheses
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0;

    for c in inner.chars() {
        match c {
            '(' => {
                depth += 1;
                current.push(c);
            }
            ')' => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current = String::new();
            }
            _ => current.push(c),
        }
    }
    parts.push(current.trim().to_string());

    if parts.len() != 3 {
        return Err(format!(
            "Invalid $if() syntax: expected 3 arguments (condition, trueValue, falseValue), got {}",
            parts.len()
        ));
    }

    Ok((parts[0].clone(), parts[1].clone(), parts[2].clone()))
}

/// Finds all $call(...) and $call_static(...) patterns in a string, handling nested parentheses.
/// Returns a vector of (start_index, end_index, call_expression) for each match.
fn find_call_patterns(value: &str) -> Vec<(usize, usize, String)> {
    let mut results = Vec::new();
    let mut search_start = 0;

    while search_start < value.len() {
        // Find the next $call( or $call_static( pattern
        let remaining = &value[search_start..];
        let (absolute_start, prefix_len) =
            match (remaining.find("$call_static("), remaining.find("$call(")) {
                (Some(static_pos), Some(regular_pos)) => {
                    // Check if $call( is actually part of $call_static(
                    if regular_pos < static_pos {
                        // Make sure this isn't a prefix of $call_static
                        if remaining[regular_pos..].starts_with("$call_static(") {
                            (search_start + static_pos, 13) // "$call_static("
                        } else {
                            (search_start + regular_pos, 6) // "$call("
                        }
                    } else {
                        (search_start + static_pos, 13) // "$call_static("
                    }
                }
                (Some(static_pos), None) => (search_start + static_pos, 13),
                (None, Some(regular_pos)) => (search_start + regular_pos, 6),
                (None, None) => break,
            };

        let call_start = absolute_start + prefix_len;

        // Find matching closing paren, handling nested parens
        let mut depth = 1;
        let mut end_pos = None;

        for (i, c) in value[call_start..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end_pos = Some(call_start + i);
                        break;
                    }
                }
                _ => {}
            }
        }

        if let Some(end) = end_pos {
            let call_expr = value[absolute_start..=end].to_string();
            results.push((absolute_start, end + 1, call_expr));
            search_start = end + 1;
        } else {
            // Malformed - no closing paren, skip this match
            search_start = call_start;
        }
    }

    results
}

/// Checks if a value string is a string template with embedded field references.
/// String templates like "Pool: $token0/$token1" or "$from-$to" will return true.
/// A single field reference like "$value" is NOT a template - it's a direct field access.
fn is_string_template(value: &str) -> bool {
    if !value.contains('$') {
        return false;
    }

    // Pure field reference starts with $ and has no other content before it
    // e.g., "$from" or "$data.amount" or "$ids[0]"
    if let Some(after_dollar) = value.strip_prefix('$') {
        // Simple heuristic: if it's a pure field reference, it should only contain
        // alphanumeric, dots, underscores, and brackets
        // String templates have extra characters like spaces, colons, slashes, etc.
        let is_pure_field = after_dollar
            .chars()
            .all(|c| c.is_alphanumeric() || c == '.' || c == '_' || c == '[' || c == ']');

        if is_pure_field {
            return false;
        }
    }

    // Has $ somewhere but isn't a pure field reference - it's a template
    true
}

/// Expands a string template by replacing all `$field` references with their values.
/// Returns None if any field reference cannot be resolved.
fn expand_string_template(
    template: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
) -> Option<String> {
    let mut result = String::with_capacity(template.len() * 2);
    let mut chars = template.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '$' {
            // Extract the field name/path
            let mut field_name = String::new();

            while let Some(&next_c) = chars.peek() {
                if next_c.is_alphanumeric()
                    || next_c == '.'
                    || next_c == '_'
                    || next_c == '['
                    || next_c == ']'
                {
                    field_name.push(chars.next().unwrap());
                } else {
                    break;
                }
            }

            if field_name.is_empty() {
                // Lone $ sign, keep it as is
                result.push('$');
                continue;
            }

            // Resolve the field value
            let value_str = resolve_field_to_string(&field_name, log_params, tx_metadata)?;
            result.push_str(&value_str);
        } else {
            result.push(c);
        }
    }

    Some(result)
}

/// Resolves a field reference to its string representation.
fn resolve_field_to_string(
    field_name: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
) -> Option<String> {
    // Check for built-in transaction metadata fields first (all prefixed with rindexer_)
    match field_name {
        "rindexer_block_number" => return Some(tx_metadata.block_number.to_string()),
        "rindexer_block_timestamp" => {
            return tx_metadata.block_timestamp.map(|ts| ts.to_string());
        }
        "rindexer_tx_hash" => return Some(format!("{:?}", tx_metadata.tx_hash)),
        "rindexer_block_hash" => return Some(format!("{:?}", tx_metadata.block_hash)),
        "rindexer_contract_address" => return Some(format!("{:?}", tx_metadata.contract_address)),
        "rindexer_log_index" => return Some(tx_metadata.log_index.to_string()),
        "rindexer_tx_index" => return Some(tx_metadata.tx_index.to_string()),
        _ => {}
    }

    // Resolve from log params
    let value = resolve_field_path(field_name, log_params)?;
    Some(dyn_sol_value_to_string(&value))
}

/// Converts a DynSolValue to a string representation suitable for concatenation.
fn dyn_sol_value_to_string(value: &DynSolValue) -> String {
    match value {
        DynSolValue::Address(addr) => format!("{:?}", addr),
        DynSolValue::Uint(val, _) => val.to_string(),
        DynSolValue::Int(val, _) => val.to_string(),
        DynSolValue::Bool(b) => b.to_string(),
        DynSolValue::String(s) => s.clone(),
        DynSolValue::Bytes(b) => format!("0x{}", hex::encode(b)),
        DynSolValue::FixedBytes(b, _) => format!("0x{}", hex::encode(b)),
        _ => format!("{:?}", value),
    }
}

/// Checks if a value string is a view call expression like `$call(address, "signature", args...)`.
/// May have accessor after: `$call(...)[0]` or `$call(...).fieldName`
/// Also supports `$call_static(...)` for static data cached forever.
fn is_view_call(value: &str) -> bool {
    // Must start with $call( or $call_static( and have at least one closing paren
    (value.starts_with("$call(") || value.starts_with("$call_static(")) && value.contains(')')
}

/// Checks if a value string is a constant reference like `$constant(name)`.
fn is_constant_ref(value: &str) -> bool {
    value.starts_with("$constant(") && value.ends_with(')')
}

/// Parses a `$constant(name)` expression and returns the constant name.
fn parse_constant_ref(value: &str) -> Option<&str> {
    if !is_constant_ref(value) {
        return None;
    }
    // Extract the constant name between $constant( and )
    let start = "$constant(".len();
    let end = value.len() - 1; // Exclude the closing )
    if start >= end {
        return None;
    }
    Some(value[start..end].trim())
}

/// Resolves a constant reference to its value for the given network.
/// Returns the resolved string value, or None if the constant doesn't exist
/// or isn't defined for this network.
fn resolve_constant<'a>(
    constant_name: &str,
    constants: &'a Constants,
    network: &str,
) -> Option<&'a str> {
    constants.get(constant_name).and_then(|c| c.resolve(network))
}

/// Resolves all `$constant(name)` references in a string value.
/// If the entire value is a constant reference, returns the resolved value.
/// This does NOT do string interpolation - constants must be the entire value.
fn resolve_constants_in_value<'a>(
    value: &'a str,
    constants: &'a Constants,
    network: &str,
) -> Option<String> {
    if is_constant_ref(value) {
        let name = parse_constant_ref(value)?;
        resolve_constant(name, constants, network).map(|s| s.to_string())
    } else {
        // Not a constant reference, return as-is
        Some(value.to_string())
    }
}

/// Resolves all `$constant(name)` references embedded anywhere in a string value.
/// Unlike `resolve_constants_in_value`, this handles constants inside larger expressions.
/// e.g., "$call($constant(oracle), \"getPrice()\")" -> "$call(0x1234..., \"getPrice()\")"
fn resolve_all_constants_in_value(
    value: &str,
    constants: &Constants,
    network: &str,
) -> Option<String> {
    let mut result = value.to_string();
    let mut search_start = 0;

    while let Some(start) = result[search_start..].find("$constant(") {
        let absolute_start = search_start + start;
        let const_start = absolute_start + 10; // Skip "$constant("

        // Find closing paren
        if let Some(end_offset) = result[const_start..].find(')') {
            let end = const_start + end_offset;
            let const_name = &result[const_start..end];

            // Resolve the constant
            if let Some(resolved) = resolve_constant(const_name, constants, network) {
                // Replace $constant(name) with the resolved value
                result.replace_range(absolute_start..=end, resolved);
                // Continue searching from after the replacement
                search_start = absolute_start + resolved.len();
            } else {
                // Constant not found, skip this one
                search_start = end + 1;
            }
        } else {
            // Malformed - no closing paren
            break;
        }
    }

    Some(result)
}

/// Parsed view call expression.
#[derive(Debug)]
struct ViewCall {
    contract_address: String, // Either literal address or $field reference
    function_sig: String,     // e.g., "balanceOf(address)" or "decimals()"
    args: Vec<String>,        // Argument values (can be $field references)
    accessor: Option<String>, // Optional accessor like "[0]" or ".fieldName" or ".field[0].nested"
    return_fields: Vec<ReturnField>, // Parsed from "returns (type name, ...)" if present
    is_static: bool, // If true, use latest block and cache forever (for immutable data like symbol/decimals)
}

/// A parsed return field from "returns (type name, ...)" syntax.
#[derive(Debug, Clone)]
struct ReturnField {
    name: String,
    type_str: String,
    children: Vec<ReturnField>, // For nested tuples like "(uint256 x, uint256 y) coords"
}

/// Parses a `$call(address, "signature", args...)` or `$call_static(...)` expression with optional accessor.
/// Supports:
/// - `$call($addr, "totalSupply()")` - simple, returns value directly
/// - `$call($addr, "getReserves()")[0]` - position-based access
/// - `$call($addr, "getReserves() returns (uint112 reserve0, uint112 reserve1)").reserve0` - named access
/// - `$call_static($addr, "symbol()")` - static call, uses latest block and caches forever
fn parse_view_call(value: &str) -> Option<ViewCall> {
    // Determine if this is a static call
    let is_static = value.starts_with("$call_static(");
    let prefix = if is_static { "$call_static(" } else { "$call(" };
    let start = prefix.len();

    // Find the matching closing paren
    let mut paren_depth = 1;
    let mut call_end = None;

    // `char_indices` on the slice after the prefix yields byte offsets, which is
    // what the `value[..]` slicing below needs; a character index would land in
    // the wrong place (or inside a character) for any multi-byte input.
    for (offset, c) in value[start..].char_indices() {
        match c {
            '(' => paren_depth += 1,
            ')' => {
                paren_depth -= 1;
                if paren_depth == 0 {
                    call_end = Some(start + offset);
                    break;
                }
            }
            _ => {}
        }
    }

    let call_end = call_end?;
    let inner = &value[start..call_end];

    // Extract accessor if present (everything after the closing paren)
    let accessor = if call_end + 1 < value.len() {
        let acc = value[call_end + 1..].trim();
        if acc.is_empty() {
            None
        } else {
            Some(acc.to_string())
        }
    } else {
        None
    };

    // Split by comma, respecting quoted strings
    let parts = split_call_args(inner);
    if parts.len() < 2 {
        return None;
    }

    let contract_address = parts[0].trim().to_string();
    let full_sig = parts[1].trim().trim_matches('"').to_string();
    let args: Vec<String> = parts[2..].iter().map(|s| s.trim().to_string()).collect();

    // Parse "returns (...)" if present
    let (function_sig, return_fields) = parse_function_sig_with_returns(&full_sig);

    Some(ViewCall { contract_address, function_sig, args, accessor, return_fields, is_static })
}

/// Parses a function signature that may include "returns (type name, ...)".
/// Returns (clean_sig, return_fields).
fn parse_function_sig_with_returns(sig: &str) -> (String, Vec<ReturnField>) {
    if let Some(returns_idx) = sig.to_lowercase().find(" returns ") {
        let clean_sig = sig[..returns_idx].trim().to_string();
        let returns_part = &sig[returns_idx + 9..].trim(); // skip " returns "
        let return_fields = parse_return_fields(returns_part);
        (clean_sig, return_fields)
    } else {
        (sig.to_string(), vec![])
    }
}

/// Parses return fields from "(type name, type name, ...)" syntax.
/// Supports nested tuples like "(uint256 x, uint256 y) coords".
fn parse_return_fields(s: &str) -> Vec<ReturnField> {
    let s = s.trim();
    if !s.starts_with('(') || !s.ends_with(')') {
        return vec![];
    }

    // Strip outer parens
    let inner = &s[1..s.len() - 1];
    parse_return_field_list(inner)
}

/// Parses a comma-separated list of return fields.
fn parse_return_field_list(s: &str) -> Vec<ReturnField> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut paren_depth = 0;

    for c in s.chars() {
        match c {
            '(' => {
                paren_depth += 1;
                current.push(c);
            }
            ')' => {
                paren_depth -= 1;
                current.push(c);
            }
            ',' if paren_depth == 0 => {
                if let Some(field) = parse_single_return_field(current.trim()) {
                    fields.push(field);
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }

    // Don't forget the last field
    if !current.trim().is_empty() {
        if let Some(field) = parse_single_return_field(current.trim()) {
            fields.push(field);
        }
    }

    fields
}

/// Parses a single return field like "uint256 amount" or "(uint256 x, uint256 y) coords".
fn parse_single_return_field(s: &str) -> Option<ReturnField> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }

    // Check for nested tuple: "(type name, ...) fieldName"
    if s.starts_with('(') {
        // Find matching closing paren
        let mut paren_depth = 0;
        let mut tuple_end = None;
        // Byte offsets, not character indices: the slicing below indexes bytes.
        for (offset, c) in s.char_indices() {
            match c {
                '(' => paren_depth += 1,
                ')' => {
                    paren_depth -= 1;
                    if paren_depth == 0 {
                        tuple_end = Some(offset);
                        break;
                    }
                }
                _ => {}
            }
        }

        if let Some(end) = tuple_end {
            let tuple_part = &s[..=end];
            let name = s[end + 1..].trim().to_string();
            let children = parse_return_fields(tuple_part);
            return Some(ReturnField { name, type_str: "tuple".to_string(), children });
        }
    }

    // Simple field: "type name" or just "type" (unnamed)
    let parts: Vec<&str> = s.split_whitespace().collect();
    match parts.len() {
        1 => Some(ReturnField {
            name: String::new(), // Unnamed, must use position
            type_str: parts[0].to_string(),
            children: vec![],
        }),
        2 => Some(ReturnField {
            name: parts[1].to_string(),
            type_str: parts[0].to_string(),
            children: vec![],
        }),
        _ => None,
    }
}

/// Applies an accessor path to a DynSolValue.
/// Supports: [0], .fieldName, and chains like [0].field.nested
fn apply_accessor(
    value: DynSolValue,
    accessor: &str,
    return_fields: &[ReturnField],
) -> Option<DynSolValue> {
    if accessor.is_empty() {
        return Some(value);
    }

    let segments = parse_accessor_segments(accessor);
    let mut current = value;
    let mut current_fields = return_fields.to_vec();

    for segment in segments {
        match segment {
            AccessorSegment::Index(idx) => {
                // Array/tuple index access
                current = match &current {
                    DynSolValue::Tuple(items)
                    | DynSolValue::Array(items)
                    | DynSolValue::FixedArray(items) => items.get(idx)?.clone(),
                    _ => return None,
                };
                // Update current_fields for nested access
                if idx < current_fields.len() {
                    current_fields = current_fields[idx].children.clone();
                } else {
                    current_fields = vec![];
                }
            }
            AccessorSegment::Field(name) => {
                // Named field access - look up position from return_fields
                let (idx, field) =
                    current_fields.iter().enumerate().find(|(_, f)| f.name == name)?;

                current = match &current {
                    DynSolValue::Tuple(items)
                    | DynSolValue::Array(items)
                    | DynSolValue::FixedArray(items) => items.get(idx)?.clone(),
                    _ => return None,
                };
                current_fields = field.children.clone();
            }
        }
    }

    Some(current)
}

#[derive(Debug)]
enum AccessorSegment {
    Index(usize),
    Field(String),
}

/// Parses accessor string into segments.
/// "[0].field[1].nested" -> [Index(0), Field("field"), Index(1), Field("nested")]
fn parse_accessor_segments(accessor: &str) -> Vec<AccessorSegment> {
    let mut segments = Vec::new();
    let mut remaining = accessor.trim();

    while !remaining.is_empty() {
        if remaining.starts_with('[') {
            // Index access
            if let Some(end) = remaining.find(']') {
                if let Ok(idx) = remaining[1..end].parse::<usize>() {
                    segments.push(AccessorSegment::Index(idx));
                }
                remaining = &remaining[end + 1..];
            } else {
                break;
            }
        } else if remaining.starts_with('.') {
            // Field access
            remaining = &remaining[1..]; // skip the dot
                                         // Find end of field name (next . or [ or end)
            let end = remaining.find(['.', '[']).unwrap_or(remaining.len());
            let field_name = &remaining[..end];
            if !field_name.is_empty() {
                segments.push(AccessorSegment::Field(field_name.to_string()));
            }
            remaining = &remaining[end..];
        } else {
            // Unexpected character, stop parsing
            break;
        }
    }

    segments
}

/// Splits comma-separated arguments, respecting quoted strings.
fn split_call_args(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut paren_depth = 0;

    for c in s.chars() {
        match c {
            '"' => {
                in_quotes = !in_quotes;
                current.push(c);
            }
            '(' => {
                paren_depth += 1;
                current.push(c);
            }
            ')' => {
                paren_depth -= 1;
                current.push(c);
            }
            ',' if !in_quotes && paren_depth == 0 => {
                parts.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        parts.push(current);
    }
    parts
}

/// Executes a view call against the blockchain and applies any accessor.
/// For static calls ($call_static), uses latest block and caches forever.
/// For regular calls ($call), uses the event's block number and caches per-block.
/// Note: Does NOT check is_running() - individual fallback calls should complete
/// to avoid partial data. Shutdown is handled at the batch level.
async fn execute_view_call(
    view_call: &ViewCall,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    provider: &dyn ChainProvider,
    network: &str,
    constants: &Constants,
) -> Option<DynSolValue> {
    use alloy::primitives::keccak256;

    // Resolve contract address - may be a constant, field reference, or literal
    let contract_address: Address = if view_call.contract_address.starts_with("$constant(") {
        // Resolve constant reference
        let resolved = resolve_constants_in_value(&view_call.contract_address, constants, network)?;
        resolved.parse().ok()?
    } else if view_call.contract_address.starts_with('$') {
        let field_name = &view_call.contract_address[1..];
        if field_name == "rindexer_contract_address" {
            tx_metadata.contract_address
        } else {
            let value = resolve_field_path(field_name, log_params)?;
            match value {
                DynSolValue::Address(addr) => addr,
                _ => return None,
            }
        }
    } else {
        view_call.contract_address.parse().ok()?
    };

    // Parse function signature to get types
    // e.g., "balanceOf(address)" -> selector + encode args
    let (func_name, param_types) = parse_function_signature(&view_call.function_sig)?;

    // Build function selector (first 4 bytes of keccak256 of signature)
    let selector = &keccak256(view_call.function_sig.as_bytes())[..4];

    // Encode arguments
    let mut encoded_args = Vec::new();
    for (i, arg_str) in view_call.args.iter().enumerate() {
        let param_type = param_types.get(i)?;
        let value =
            resolve_arg_value(arg_str, log_params, tx_metadata, param_type, constants, network)?;
        encoded_args.push(value);
    }

    // Build calldata: selector + encoded args
    let calldata = if encoded_args.is_empty() {
        Bytes::copy_from_slice(selector)
    } else {
        let encoded = DynSolValue::Tuple(encoded_args).abi_encode_params();
        let mut data = selector.to_vec();
        data.extend(encoded);
        Bytes::from(data)
    };

    // For static calls, check the static cache first (no block number in key)
    if view_call.is_static {
        let static_cache_key = (network.to_string(), contract_address, calldata.clone());
        {
            let cache = STATIC_CALL_CACHE.read().await;
            if let Some(cached) = cache.get(&static_cache_key) {
                debug!("Static call cache hit for {}::{}", contract_address, func_name);
                return apply_accessor_if_present(cached.clone(), view_call);
            }
        }

        // Acquire semaphore permit
        let semaphore = VIEW_CALL_SEMAPHORE.read().await.clone();
        let _permit = semaphore.acquire().await.ok()?;

        // Double-check cache after acquiring permit
        {
            let cache = STATIC_CALL_CACHE.read().await;
            if let Some(cached) = cache.get(&static_cache_key) {
                return apply_accessor_if_present(cached.clone(), view_call);
            }
        }

        // Execute static call at latest block
        let result_bytes: String =
            match provider.eth_call_latest(contract_address, calldata.clone()).await {
                Ok(r) => r,
                Err(e) => {
                    warn!("Static view call failed for {}::{}: {}", contract_address, func_name, e);
                    return None;
                }
            };

        let result_bytes = hex::decode(result_bytes.trim_start_matches("0x")).ok()?;
        let decoded = decode_view_call_result(&result_bytes, view_call)?;

        // Cache in static cache (forever)
        {
            let mut cache = STATIC_CALL_CACHE.write().await;
            cache.insert(static_cache_key, decoded.clone());
        }

        return apply_accessor_if_present(decoded, view_call);
    }

    // Regular call - check block-specific cache
    let cache_key =
        (network.to_string(), contract_address, calldata.clone(), tx_metadata.block_number);
    {
        let cache = VIEW_CALL_CACHE.read().await;
        if let Some(cached) = cache.get(&cache_key) {
            debug!("View call cache hit for {}::{}", contract_address, func_name);
            return apply_accessor_if_present(cached.clone(), view_call);
        }
    }

    // Acquire semaphore permit to limit concurrent RPC calls
    let semaphore = VIEW_CALL_SEMAPHORE.read().await.clone();
    let _permit = semaphore.acquire().await.ok()?;

    // Double-check cache after acquiring permit
    {
        let cache = VIEW_CALL_CACHE.read().await;
        if let Some(cached) = cache.get(&cache_key) {
            return apply_accessor_if_present(cached.clone(), view_call);
        }
    }

    // Execute the call at the event's block number
    let result_bytes: String =
        match provider.eth_call(contract_address, calldata.clone(), tx_metadata.block_number).await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("View call failed for {}::{}: {}", contract_address, func_name, e);
                return None;
            }
        };

    let result_bytes = hex::decode(result_bytes.trim_start_matches("0x")).ok()?;
    let decoded = decode_view_call_result(&result_bytes, view_call)?;

    // Cache the full result (before accessor is applied)
    {
        let mut cache = VIEW_CALL_CACHE.write().await;
        cache.insert(cache_key, decoded.clone());
    }

    // Evict old entries if cache is getting large (skip during shutdown)
    if is_running() {
        evict_old_view_call_cache_entries().await;
    }

    apply_accessor_if_present(decoded, view_call)
}

/// Decodes the raw bytes from a view call result.
fn decode_view_call_result(result_bytes: &[u8], view_call: &ViewCall) -> Option<DynSolValue> {
    if !view_call.return_fields.is_empty() {
        let return_type = build_return_type_from_fields(&view_call.return_fields);
        match return_type.abi_decode(result_bytes) {
            Ok(decoded) => Some(decoded),
            Err(_) => {
                // Fallback for string type: some tokens (MKR) return bytes32 for symbol()/name()
                if result_bytes.len() == 32 {
                    try_bytes32_as_string(result_bytes).map(DynSolValue::String)
                } else {
                    None
                }
            }
        }
    } else {
        // Auto-detect the return type from the raw bytes
        try_decode_return_value(result_bytes)
    }
}

/// Resolves all $call(...) patterns in an arithmetic expression, replacing them with their values.
/// Returns the modified expression string with calls replaced by their numeric values.
async fn resolve_calls_in_arithmetic_expression(
    expression: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    provider: &dyn ChainProvider,
    network: &str,
    constants: &Constants,
) -> Option<String> {
    let call_patterns = find_call_patterns(expression);
    if call_patterns.is_empty() {
        return Some(expression.to_string());
    }

    let mut result = expression.to_string();

    // Process calls in reverse order so indices remain valid after replacements
    for (start, end, call_expr) in call_patterns.into_iter().rev() {
        // Parse and execute the view call
        let view_call = parse_view_call(&call_expr)?;
        let call_result =
            execute_view_call(&view_call, log_params, tx_metadata, provider, network, constants)
                .await?;

        // Convert result to string for substitution
        let value_str = match call_result {
            DynSolValue::Uint(val, _) => val.to_string(),
            DynSolValue::Int(val, _) => val.to_string(),
            DynSolValue::Bool(b) => if b { "1" } else { "0" }.to_string(),
            _ => {
                warn!("View call in arithmetic returned non-numeric value: {:?}", call_result);
                return None;
            }
        };

        // Replace the call expression with the value
        result.replace_range(start..end, &value_str);
    }

    Some(result)
}

/// Applies accessor to a view call result if one is specified.
fn apply_accessor_if_present(value: DynSolValue, view_call: &ViewCall) -> Option<DynSolValue> {
    match &view_call.accessor {
        Some(accessor) => apply_accessor(value, accessor, &view_call.return_fields),
        None => Some(value),
    }
}

/// Builds a DynSolType from parsed return fields.
/// This allows proper ABI decoding when "returns (...)" syntax is used.
fn build_return_type_from_fields(fields: &[ReturnField]) -> DynSolType {
    if fields.len() == 1 && fields[0].children.is_empty() {
        // Single return value - parse type directly
        fields[0].type_str.parse().unwrap_or(DynSolType::Uint(256))
    } else {
        // Multiple return values or nested tuple - build tuple type
        let inner_types: Vec<DynSolType> = fields
            .iter()
            .map(|f| {
                if !f.children.is_empty() {
                    // Nested tuple
                    build_return_type_from_fields(&f.children)
                } else {
                    f.type_str.parse().unwrap_or(DynSolType::Uint(256))
                }
            })
            .collect();
        DynSolType::Tuple(inner_types)
    }
}

/// Parses a function signature like "balanceOf(address)" into (name, param_types).
fn parse_function_signature(sig: &str) -> Option<(String, Vec<DynSolType>)> {
    let open_paren = sig.find('(')?;
    let close_paren = sig.rfind(')')?;

    let name = sig[..open_paren].to_string();
    let params_str = &sig[open_paren + 1..close_paren];

    let param_types: Vec<DynSolType> = if params_str.is_empty() {
        vec![]
    } else {
        params_str.split(',').filter_map(|p| p.trim().parse::<DynSolType>().ok()).collect()
    };

    Some((name, param_types))
}

/// Resolves an argument value from a string (literal, $field reference, or $constant).
fn resolve_arg_value(
    arg_str: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    expected_type: &DynSolType,
    constants: &Constants,
    network: &str,
) -> Option<DynSolValue> {
    let arg_str = arg_str.trim();

    // Check for constant reference first
    if is_constant_ref(arg_str) {
        let resolved = resolve_constants_in_value(arg_str, constants, network)?;
        return parse_literal_as_type(&resolved, expected_type);
    }

    if let Some(field_name) = arg_str.strip_prefix('$') {
        // Check tx metadata (all prefixed with rindexer_)
        match field_name {
            "rindexer_contract_address" => {
                return Some(DynSolValue::Address(tx_metadata.contract_address))
            }
            "rindexer_block_number" => {
                return Some(DynSolValue::Uint(U256::from(tx_metadata.block_number), 256))
            }
            _ => {}
        }

        // Resolve from log params
        resolve_field_path(field_name, log_params)
    } else {
        // Parse literal value based on expected type
        parse_literal_as_type(arg_str, expected_type)
    }
}

/// Parses a literal string as the expected DynSolType.
fn parse_literal_as_type(value: &str, sol_type: &DynSolType) -> Option<DynSolValue> {
    match sol_type {
        DynSolType::Address => {
            let addr: Address = value.parse().ok()?;
            Some(DynSolValue::Address(addr))
        }
        DynSolType::Uint(bits) => {
            let num: U256 = value.parse().ok()?;
            Some(DynSolValue::Uint(num, *bits))
        }
        DynSolType::Bool => {
            let b = value.to_lowercase() == "true" || value == "1";
            Some(DynSolValue::Bool(b))
        }
        DynSolType::String => Some(DynSolValue::String(value.to_string())),
        DynSolType::Bytes => {
            let bytes = hex::decode(value.trim_start_matches("0x")).ok()?;
            Some(DynSolValue::Bytes(bytes))
        }
        _ => None,
    }
}

/// Try to decode return value bytes with intelligent type detection.
/// Tries multiple ABI decodings and returns the first successful one.
fn try_decode_return_value(bytes: &[u8]) -> Option<DynSolValue> {
    // Empty or too short - can't decode
    if bytes.is_empty() {
        return None;
    }

    // Try to detect ABI-encoded string/bytes (dynamic types)
    // Dynamic types have: [offset (32 bytes)][length (32 bytes)][data...]
    // The offset for a single return value is typically 0x20 (32)
    if bytes.len() >= 64 {
        let offset = U256::from_be_slice(&bytes[0..32]);
        if offset == U256::from(32) && bytes.len() >= 64 {
            let length = U256::from_be_slice(&bytes[32..64]);
            let length_usize = length.to::<usize>();

            // Sanity check: length should be reasonable and data should exist
            if length_usize < 10000 && bytes.len() >= 64 + length_usize {
                // Try decoding as string
                if let Ok(decoded) = DynSolType::String.abi_decode(bytes) {
                    if let DynSolValue::String(s) = &decoded {
                        // Validate it's actually valid UTF-8 text (not random bytes)
                        if s.chars()
                            .all(|c| c.is_ascii_graphic() || c.is_ascii_whitespace() || c == '/')
                        {
                            return Some(decoded);
                        }
                    }
                }

                // Try decoding as bytes
                if let Ok(decoded) = DynSolType::Bytes.abi_decode(bytes) {
                    return Some(decoded);
                }
            }
        }
    }

    // Handle bytes32 as string fallback (for tokens like MKR that return bytes32 for symbol/name)
    // bytes32 is encoded as exactly 32 bytes, right-padded with zeros
    if bytes.len() == 32 {
        if let Some(string_value) = try_bytes32_as_string(bytes) {
            return Some(DynSolValue::String(string_value));
        }
    }

    // Handle multi-slot returns (e.g., slot0() returns 7 values)
    // When bytes are a multiple of 32 and contain more than one slot,
    // decode as a tuple of uint256 values to support accessor like [1]
    if bytes.len() > 32 && bytes.len().is_multiple_of(32) {
        let num_slots = bytes.len() / 32;
        let tuple_types: Vec<DynSolType> = vec![DynSolType::Uint(256); num_slots];
        let tuple_type = DynSolType::Tuple(tuple_types);
        if let Ok(decoded) = tuple_type.abi_decode(bytes) {
            return Some(decoded);
        }
    }

    // NOTE: We intentionally do NOT auto-detect addresses or bools here because:
    // - Any uint256 value < 2^160 has 12+ leading zeros (same as address encoding)
    // - Values 0 and 1 are common numeric returns (like balanceOf returning 0)
    // - The caller's column_type will guide proper conversion in dyn_sol_value_to_wrapper
    // - When column is bool, uint 0/1 will be converted appropriately

    // Default: decode as uint256
    DynSolType::Uint(256).abi_decode(bytes).ok()
}

/// Try to interpret bytes32 as a string.
/// Some older tokens (like MKR) return bytes32 for symbol() and name() instead of string.
/// The bytes are left-aligned and right-padded with zeros.
fn try_bytes32_as_string(bytes: &[u8]) -> Option<String> {
    if bytes.len() != 32 {
        return None;
    }

    // Find the end of the string (first zero byte or end of array)
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    let trimmed = &bytes[..end];

    // Try to convert to UTF-8 string
    if let Ok(s) = String::from_utf8(trimmed.to_vec()) {
        // Validate it looks like a reasonable string (letters, numbers, common symbols)
        if !s.is_empty() && s.chars().all(|c| c.is_ascii_graphic() || c.is_ascii_whitespace()) {
            return Some(s);
        }
    }

    None
}

/// Async version of extract_value_from_event that supports view calls and constants.
/// Falls back to sync extraction for non-view-call values.
async fn extract_value_from_event_async(
    value_ref: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    column_type: &ColumnType,
    provider: Option<&dyn ChainProvider>,
    network: &str,
    constants: &Constants,
) -> Option<EthereumSqlTypeWrapper> {
    // Check for explicit null value first
    if value_ref == "$null" {
        return Some(EthereumSqlTypeWrapper::Null);
    }

    // Check for conditional expression: $if(condition, trueValue, falseValue)
    if is_conditional_value(value_ref) {
        match parse_conditional_value(value_ref) {
            Ok((condition, true_value, false_value)) => {
                // Evaluate the condition against event data
                let json_data = log_params_to_json(log_params);
                match filter_by_expression(&condition, &json_data) {
                    Ok(true) => {
                        // Condition is true, evaluate true_value (async for potential $call)
                        return Box::pin(extract_value_from_event_async(
                            &true_value,
                            log_params,
                            tx_metadata,
                            column_type,
                            provider,
                            network,
                            constants,
                        ))
                        .await;
                    }
                    Ok(false) => {
                        // Condition is false, evaluate false_value (async for potential $call)
                        return Box::pin(extract_value_from_event_async(
                            &false_value,
                            log_params,
                            tx_metadata,
                            column_type,
                            provider,
                            network,
                            constants,
                        ))
                        .await;
                    }
                    Err(e) => {
                        debug!("$if condition evaluation failed: {}. Condition: {}", e, condition);
                        return None;
                    }
                }
            }
            Err(e) => {
                debug!("Failed to parse $if expression: {}. Expression: {}", e, value_ref);
                return None;
            }
        }
    }

    // First resolve any constants in the value (handles $constant(...) anywhere in string)
    let resolved_constants: String;
    let after_constants = if value_ref.contains("$constant(") {
        resolved_constants = resolve_all_constants_in_value(value_ref, constants, network)?;
        resolved_constants.as_str()
    } else {
        value_ref
    };

    // Check for arithmetic expression with $call() patterns
    // e.g., "$amount / (10 ^ $call($asset, \"decimals()\")) * $call($oracle, \"getAssetPrice(address)\", $asset)"
    if is_arithmetic_expression(after_constants) && arithmetic_has_calls(after_constants) {
        let provider = provider?;
        // Resolve all $call() patterns first, then evaluate arithmetic
        let resolved_expr = resolve_calls_in_arithmetic_expression(
            after_constants,
            log_params,
            tx_metadata,
            provider,
            network,
            constants,
        )
        .await?;

        // Now evaluate the arithmetic with calls resolved to values
        let mut json_data = log_params_to_json(log_params);
        if let Value::Object(ref mut map) = json_data {
            map.insert("rindexer_block_number".to_string(), json!(tx_metadata.block_number));
            map.insert("rindexer_tx_index".to_string(), json!(tx_metadata.tx_index));
            map.insert("rindexer_log_index".to_string(), json!(tx_metadata.log_index.to::<u64>()));
        }
        return match evaluate_arithmetic(&resolved_expr, &json_data) {
            Ok(ComputedValue::U256(val)) => Some(uint_to_wrapper(val, column_type)),
            Ok(ComputedValue::String(s)) => Some(EthereumSqlTypeWrapper::String(s)),
            Err(e) => {
                debug!(
                    "Arithmetic expression with calls evaluation failed: {}. Expression: {}",
                    e, resolved_expr
                );
                None
            }
        };
    }

    // Check for standalone view call (not in arithmetic)
    if is_view_call(after_constants) {
        let provider = provider?;
        let view_call = parse_view_call(after_constants)?;
        let result =
            execute_view_call(&view_call, log_params, tx_metadata, provider, network, constants)
                .await?;
        return Some(dyn_sol_value_to_wrapper(&result, column_type));
    }

    // BlockClock cache fallback for $rindexer_block_timestamp when RPC didn't include it
    // in eth_getLogs. The prefetch_block_timestamps call earlier in the pipeline will have
    // fetched it via eth_getBlockByNumber if any table references this field.
    if after_constants == "$rindexer_block_timestamp" && tx_metadata.block_timestamp.is_none() {
        if let Some(epoch) = get_cached_block_timestamp(network, tx_metadata.block_number).await {
            return Some(uint_to_wrapper(U256::from(epoch), column_type));
        }
        warn!(
            "block_timestamp unavailable for block {} on {} — RPC may not include \
             blockTimestamp in eth_getLogs and BlockClock cache miss",
            tx_metadata.block_number, network,
        );
    }

    // Fall back to sync extraction for everything else
    extract_value_from_event(after_constants, log_params, tx_metadata, column_type)
}

/// Resolves a field path from event log parameters, supporting:
/// - Simple field access: `from` -> find param named "from"
/// - Nested tuple access: `data.amount` -> uses LogParam.get_param_value for named access
/// - Array indexing: `ids[0]` -> find param "ids", access element 0
/// - Combined paths: `data.ids[0]` -> get "data.ids" via nested access, then index
/// - Post-array field access: `transfers[0].amount` -> array element then named field
///
/// Strategy:
/// 1. Split the path at array indices: `transfers[0].amount` -> ["transfers", "[0]", "amount"]
/// 2. Track both the value AND the ABI components as we traverse
/// 3. For array access, components describe each element's structure
/// 4. For named field access after arrays, use components to find tuple position
fn resolve_field_path(field_path: &str, log_params: &[LogParam]) -> Option<DynSolValue> {
    resolve_field(field_path, log_params).map(|(value, _)| value)
}

/// Same as [`resolve_field_path`], with the ABI components of the value.
fn resolve_field(field_path: &str, log_params: &[LogParam]) -> Option<(DynSolValue, Vec<Param>)> {
    // Parse the path into segments, separating array indices
    let segments = parse_path_segments(field_path);
    if segments.is_empty() {
        return None;
    }

    // First segment is the field path (may include dots for nested access)
    let first_segment = &segments[0];
    if first_segment.starts_with('[') {
        // Can't start with an array index
        return None;
    }

    // Track both the value and the ABI components for named field resolution
    let (mut current_value, mut current_components): (DynSolValue, Vec<Param>) =
        if first_segment.contains('.') {
            // Nested path like "data.tokens" - need to traverse and get final components
            let (root, rest) = first_segment.split_once('.')?;
            let param = log_params.iter().find(|p| p.name == root)?;

            // Traverse the nested path to get value and final components
            let mut value = param.value.clone();
            let mut components = param.components.clone();

            for part in rest.split('.') {
                let (idx, nested_param) =
                    components.iter().enumerate().find(|(_, p)| p.name == part)?;

                value = value.as_fixed_seq()?.get(idx)?.clone();
                components = nested_param.components.clone();
            }

            (value, components)
        } else {
            // Simple field access
            let param = log_params.iter().find(|p| p.name == *first_segment)?;
            (param.value.clone(), param.components.clone())
        };

    // Process remaining segments (array indices and post-index field access)
    for segment in &segments[1..] {
        if segment.starts_with('[') && segment.ends_with(']') {
            // Array index segment
            let index_str = &segment[1..segment.len() - 1];
            let index: usize = index_str.parse().ok()?;

            current_value = match &current_value {
                DynSolValue::Array(arr) | DynSolValue::FixedArray(arr) => arr.get(index)?.clone(),
                _ => return None, // Not an array
            };
            // Components stay the same - they describe each element's structure
        } else {
            // Field name segment - could be after array index or nested access
            // First try numeric index for raw tuple access
            if let Ok(idx) = segment.parse::<usize>() {
                current_value = match &current_value {
                    DynSolValue::Tuple(items) | DynSolValue::CustomStruct { tuple: items, .. } => {
                        items.get(idx)?.clone()
                    }
                    _ => return None,
                };
                // Update components to the nested field's components
                if let Some(nested) = current_components.get(idx) {
                    current_components = nested.components.clone();
                } else {
                    current_components = vec![];
                }
            } else {
                // Named field access - use components to find position
                let (idx, nested_param) =
                    current_components.iter().enumerate().find(|(_, p)| p.name == *segment)?;

                current_value = match &current_value {
                    DynSolValue::Tuple(items) | DynSolValue::CustomStruct { tuple: items, .. } => {
                        items.get(idx)?.clone()
                    }
                    _ => return None,
                };
                // Update components to the nested field's components
                current_components = nested_param.components.clone();
            }
        }
    }

    Some((current_value, current_components))
}

/// Parses a field path into segments, grouping field paths together and separating array indices.
/// Examples:
///   "from" -> ["from"]
///   "ids[0]" -> ["ids", "[0]"]
///   "data.ids[0]" -> ["data.ids", "[0]"]
///   "data[0]" -> ["data", "[0]"]
///   "a[0][1]" -> ["a", "[0]", "[1]"]
///   "data.nested.field" -> ["data.nested.field"]
fn parse_path_segments(path: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut chars = path.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            '[' => {
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                // Collect the array index including brackets
                current.push('[');
                while let Some(&next_c) = chars.peek() {
                    current.push(chars.next().unwrap());
                    if next_c == ']' {
                        break;
                    }
                }
                segments.push(std::mem::take(&mut current));
            }
            '.' if segments.iter().any(|s| s.starts_with('[')) => {
                // After an array index, dot separates new segments
                // (but before array index, dots are part of nested path)
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
            }
            _ => {
                current.push(c);
            }
        }
    }

    if !current.is_empty() {
        segments.push(current);
    }

    segments
}

/// Extracts a value from event log parameters, transaction metadata, or returns a literal value.
///
/// Supported `$` references:
/// - `$null` - Explicit SQL NULL value (for nullable columns)
/// - `$block_number` - Block number (uint64)
/// - `$block_timestamp` - Block timestamp as TIMESTAMPTZ (may be None if not available)
/// - `$tx_hash` - Transaction hash (bytes32)
/// - `$contract_address` - Contract address (address)
/// - `$log_index` - Log index (uint256)
/// - `$tx_index` - Transaction index (uint64)
/// - `$<event_field>` - Any field from the event (e.g., `$from`, `$to`, `$value`)
/// - `$field.nested` - Nested tuple/struct access (e.g., `$data.amount`)
/// - `$field[0]` - Array indexing (e.g., `$ids[0]`, `$tokens[1]`)
/// - `$field[0].nested` - Combined array and field access (e.g., `$transfers[0].amount`)
///
/// Also supports computed columns with arithmetic expressions:
/// - `$value * 2` - Multiply event field by 2
/// - `$amount + $fee` - Add two event fields
/// - `$ratio / 100` - Divide event field by 100
/// - `($a + $b) * $c` - Complex expressions with parentheses
fn extract_value_from_event(
    value_ref: &str,
    log_params: &[LogParam],
    tx_metadata: &TxMetadata,
    column_type: &ColumnType,
) -> Option<EthereumSqlTypeWrapper> {
    // Check for explicit null value first
    if value_ref == "$null" {
        return Some(EthereumSqlTypeWrapper::Null);
    }

    // Check for conditional expression: $if(condition, trueValue, falseValue)
    if is_conditional_value(value_ref) {
        return match parse_conditional_value(value_ref) {
            Ok((condition, true_value, false_value)) => {
                // Evaluate the condition against event data
                let json_data = log_params_to_json(log_params);
                match filter_by_expression(&condition, &json_data) {
                    Ok(true) => {
                        // Condition is true, evaluate true_value
                        extract_value_from_event(&true_value, log_params, tx_metadata, column_type)
                    }
                    Ok(false) => {
                        // Condition is false, evaluate false_value
                        extract_value_from_event(&false_value, log_params, tx_metadata, column_type)
                    }
                    Err(e) => {
                        debug!("$if condition evaluation failed: {}. Condition: {}", e, condition);
                        None
                    }
                }
            }
            Err(e) => {
                debug!("Failed to parse $if expression: {}. Expression: {}", e, value_ref);
                None
            }
        };
    }

    // Check for arithmetic expression first (e.g., "$value * 2", "$amount + $fee")
    if is_arithmetic_expression(value_ref) {
        let mut json_data = log_params_to_json(log_params);
        if let Value::Object(ref mut map) = json_data {
            map.insert("rindexer_block_number".to_string(), json!(tx_metadata.block_number));
            map.insert("rindexer_tx_index".to_string(), json!(tx_metadata.tx_index));
            map.insert("rindexer_log_index".to_string(), json!(tx_metadata.log_index.to::<u64>()));
            if let Some(ts) = tx_metadata.block_timestamp {
                map.insert("rindexer_block_timestamp".to_string(), json!(ts.to::<u64>()));
            }
        }
        return match evaluate_arithmetic(value_ref, &json_data) {
            Ok(ComputedValue::U256(val)) => Some(uint_to_wrapper(val, column_type)),
            Ok(ComputedValue::String(s)) => Some(EthereumSqlTypeWrapper::String(s)),
            Err(e) => {
                warn!("Arithmetic expression evaluation failed: {}. Expression: '{}'. Row will be skipped.", e, value_ref);
                None
            }
        };
    }

    // Check for string template (e.g., "Pool: $token0/$token1", "$from-$to")
    if is_string_template(value_ref) {
        return expand_string_template(value_ref, log_params, tx_metadata)
            .map(EthereumSqlTypeWrapper::String);
    }

    if let Some(field_name) = value_ref.strip_prefix('$') {
        // Check for built-in transaction metadata fields first (all prefixed with rindexer_)
        match field_name {
            "rindexer_block_number" => {
                return Some(u64_to_wrapper(tx_metadata.block_number, column_type));
            }
            "rindexer_block_timestamp" => {
                return tx_metadata.block_timestamp.map(|ts| uint_to_wrapper(ts, column_type));
            }
            "rindexer_tx_hash" => {
                // Store as hex string in CHAR(66) column
                return Some(EthereumSqlTypeWrapper::StringChar(format!(
                    "{:?}",
                    tx_metadata.tx_hash
                )));
            }
            "rindexer_block_hash" => {
                // Store as hex string in CHAR(66) column
                return Some(EthereumSqlTypeWrapper::StringChar(format!(
                    "{:?}",
                    tx_metadata.block_hash
                )));
            }
            "rindexer_contract_address" => {
                return Some(EthereumSqlTypeWrapper::Address(tx_metadata.contract_address));
            }
            "rindexer_log_index" => {
                return Some(uint_to_wrapper(tx_metadata.log_index, column_type));
            }
            "rindexer_tx_index" => {
                return Some(u64_to_wrapper(tx_metadata.tx_index, column_type));
            }
            _ => {}
        }

        // Handle nested tuple access (e.g., $value.amount.token) and array indexing (e.g., $ids[0])
        // Split into root field and nested path
        let value = resolve_field_path(field_name, log_params)?;

        Some(dyn_sol_value_to_wrapper(&value, column_type))
    } else {
        // Literal value
        Some(literal_to_wrapper(value_ref, column_type))
    }
}

/// Converts the elements of a `T[]` / `T[N]` value to the wrapper of a native SQL array, matching
/// `ColumnType::to_postgres_type` and `ColumnType::to_clickhouse_type` for the element type.
///
/// Nested arrays (`T[N][M]`) are flattened, as their column type is a one dimensional array.
fn array_to_wrapper(items: &[DynSolValue], inner_type: &ColumnType) -> EthereumSqlTypeWrapper {
    fn flatten<'a>(items: &'a [DynSolValue], out: &mut Vec<&'a DynSolValue>) {
        for item in items {
            match item {
                DynSolValue::Array(nested) | DynSolValue::FixedArray(nested) => {
                    flatten(nested, out)
                }
                _ => out.push(item),
            }
        }
    }

    let mut elements = Vec::with_capacity(items.len());
    flatten(items, &mut elements);

    // Elements go through the scalar conversion, so `uint64[]` accepts what `uint64` accepts.
    macro_rules! collect {
        ($vec:ident, $scalar:ident) => {
            EthereumSqlTypeWrapper::$vec(
                elements
                    .iter()
                    .filter_map(|item| match dyn_sol_value_to_wrapper(item, inner_type) {
                        EthereumSqlTypeWrapper::$scalar(value) => Some(value),
                        _ => None,
                    })
                    .collect(),
            )
        };
    }

    match inner_type {
        ColumnType::Address => collect!(VecAddress, Address),
        ColumnType::Bool => collect!(VecBool, Bool),
        ColumnType::String => collect!(VecString, String),
        ColumnType::Uint8 => collect!(VecU8, U8),
        ColumnType::Uint16 => collect!(VecU16, U16),
        ColumnType::Uint32 => collect!(VecU32, U32),
        ColumnType::Uint64 => collect!(VecU64, U64BigInt),
        ColumnType::Uint128 | ColumnType::Uint256 => collect!(VecU256Numeric, U256Numeric),
        ColumnType::Int8 => collect!(VecI8, I8),
        ColumnType::Int16 => collect!(VecI16, I16),
        ColumnType::Int32 => collect!(VecI32, I32),
        ColumnType::Int64 => collect!(VecI64, I64),
        ColumnType::Int128 | ColumnType::Int256 => collect!(VecI256Numeric, I256Numeric),
        ColumnType::Bytes | ColumnType::Bytes32 => EthereumSqlTypeWrapper::VecBytes(
            elements
                .iter()
                .filter_map(|item| match item {
                    DynSolValue::Bytes(bytes) => Some(Bytes::copy_from_slice(bytes)),
                    DynSolValue::FixedBytes(word, size) => {
                        Some(Bytes::copy_from_slice(&word[..*size]))
                    }
                    _ => None,
                })
                .collect(),
        ),
        // There is no wrapper for an array of timestamps, and no Solidity type is inferred as one.
        // `flatten` leaves no nested arrays.
        ColumnType::Timestamp | ColumnType::Array(_) => EthereumSqlTypeWrapper::VecString(
            elements.iter().map(|item| format!("{item:?}")).collect(),
        ),
    }
}

/// Converts a number that is not an event param (a `$rindexer_*` field or an arithmetic result)
/// to the wrapper of its column type, as Postgres reads the binary value of a parameter as that type.
pub(super) fn uint_to_wrapper(value: U256, column_type: &ColumnType) -> EthereumSqlTypeWrapper {
    match column_type {
        // These numbers are never negative, so 2^255 and above stay positive
        ColumnType::Int128 | ColumnType::Int256 => EthereumSqlTypeWrapper::U256Numeric(value),
        _ => dyn_sol_value_to_wrapper(&DynSolValue::Uint(value, 256), column_type),
    }
}

/// Same as [`uint_to_wrapper`] for a block number or a transaction index, which a bytes column
/// stores as 8 bytes in Postgres.
pub(super) fn u64_to_wrapper(value: u64, column_type: &ColumnType) -> EthereumSqlTypeWrapper {
    match column_type {
        ColumnType::Bytes | ColumnType::Bytes32 => EthereumSqlTypeWrapper::U64BigInt(value),
        _ => uint_to_wrapper(U256::from(value), column_type),
    }
}

/// Converts a DynSolValue to the appropriate EthereumSqlTypeWrapper.
/// Uses PostgreSQL-compatible types (U256Numeric for NUMERIC, U64BigInt for BIGINT).
fn dyn_sol_value_to_wrapper(
    value: &DynSolValue,
    column_type: &ColumnType,
) -> EthereumSqlTypeWrapper {
    match (value, column_type) {
        (DynSolValue::Address(addr), ColumnType::Address) => EthereumSqlTypeWrapper::Address(*addr),
        (DynSolValue::Uint(val, _), ColumnType::Uint256) => {
            // Use U256Numeric for NUMERIC columns in PostgreSQL
            EthereumSqlTypeWrapper::U256Numeric(*val)
        }
        (DynSolValue::Uint(val, _), ColumnType::Uint64) => {
            // Use U64BigInt for BIGINT columns in PostgreSQL
            EthereumSqlTypeWrapper::U64BigInt(val.to::<u64>())
        }
        (DynSolValue::Int(val, _), ColumnType::Int256) => {
            // Use I256Numeric for NUMERIC columns in PostgreSQL
            EthereumSqlTypeWrapper::I256Numeric(*val)
        }
        (DynSolValue::Bool(b), ColumnType::Bool) => EthereumSqlTypeWrapper::Bool(*b),
        // Uint to Bool conversion (for when view call returns 0/1 but column is bool)
        (DynSolValue::Uint(val, _), ColumnType::Bool) => {
            EthereumSqlTypeWrapper::Bool(!val.is_zero())
        }
        (DynSolValue::String(s), ColumnType::String) => {
            // Sanitize string: remove null bytes which PostgreSQL doesn't accept in VARCHAR
            let sanitized = s.replace('\0', "");
            EthereumSqlTypeWrapper::String(sanitized)
        }
        (DynSolValue::FixedBytes(bytes, _), ColumnType::Bytes32) => {
            if bytes.len() == 32 {
                EthereumSqlTypeWrapper::B256(B256::from_slice(bytes.as_slice()))
            } else {
                EthereumSqlTypeWrapper::Bytes(Bytes::copy_from_slice(bytes.as_slice()))
            }
        }
        // `bytes` and `bytes1` to `bytes31`, a short `bytesN` keeps only its N bytes
        (DynSolValue::Bytes(bytes), ColumnType::Bytes | ColumnType::Bytes32) => {
            EthereumSqlTypeWrapper::Bytes(Bytes::copy_from_slice(bytes))
        }
        (DynSolValue::FixedBytes(word, size), ColumnType::Bytes) => {
            EthereumSqlTypeWrapper::Bytes(Bytes::copy_from_slice(&word[..*size]))
        }
        (DynSolValue::Uint(val, _), ColumnType::Timestamp) => {
            // Convert Unix timestamp uint256 to DateTime
            if let Some(dt) = DateTime::from_timestamp(val.to::<i64>(), 0) {
                EthereumSqlTypeWrapper::DateTime(dt.with_timezone(&Utc))
            } else {
                EthereumSqlTypeWrapper::U256Numeric(*val)
            }
        }
        // Alloy decodes `T[]` as `Array` and `T[N]` as `FixedArray`
        (
            DynSolValue::Array(items) | DynSolValue::FixedArray(items),
            ColumnType::Array(inner_type),
        ) => array_to_wrapper(items, inner_type),
        // Small integer types - use proper wrapper for binary serialization
        (DynSolValue::Uint(val, _), ColumnType::Uint8) => {
            EthereumSqlTypeWrapper::U8(val.to::<u8>())
        }
        (DynSolValue::Uint(val, _), ColumnType::Uint16) => {
            EthereumSqlTypeWrapper::U16(val.to::<u16>())
        }
        (DynSolValue::Uint(val, _), ColumnType::Uint32) => {
            EthereumSqlTypeWrapper::U32(val.to::<u32>())
        }
        (DynSolValue::Int(val, _), ColumnType::Int8) => EthereumSqlTypeWrapper::I8(val.as_i8()),
        (DynSolValue::Int(val, _), ColumnType::Int16) => EthereumSqlTypeWrapper::I16(val.as_i16()),
        (DynSolValue::Int(val, _), ColumnType::Int32) => EthereumSqlTypeWrapper::I32(val.as_i32()),
        (DynSolValue::Int(val, _), ColumnType::Int64) => EthereumSqlTypeWrapper::I64(val.as_i64()),
        // Cross-type conversions: when auto-detected type differs from column type
        // This happens because try_decode_return_value defaults to uint256 for unknown types
        (DynSolValue::Uint(val, _), ColumnType::Int256) => {
            // Reinterpret uint256 as int256 (same byte representation, different sign interpretation)
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I256Numeric(i256)
        }
        (DynSolValue::Uint(val, _), ColumnType::Int128) => {
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I256Numeric(i256)
        }
        (DynSolValue::Uint(val, _), ColumnType::Int64) => {
            // For smaller signed types, convert via i256 to handle potential negative values
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I64(i256.as_i64())
        }
        (DynSolValue::Uint(val, _), ColumnType::Int32) => {
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I32(i256.as_i32())
        }
        (DynSolValue::Uint(val, _), ColumnType::Int16) => {
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I16(i256.as_i16())
        }
        (DynSolValue::Uint(val, _), ColumnType::Int8) => {
            let i256 = alloy::primitives::I256::from_raw(*val);
            EthereumSqlTypeWrapper::I8(i256.as_i8())
        }
        // Address conversion: uint256 values can be converted to addresses (lower 20 bytes)
        (DynSolValue::Uint(val, _), ColumnType::Address) => {
            // Take lower 20 bytes of uint256 as address
            let bytes: [u8; 32] = val.to_be_bytes();
            let addr = Address::from_slice(&bytes[12..32]);
            EthereumSqlTypeWrapper::Address(addr)
        }
        // Uint/Int → String: store as decimal string (e.g., token IDs, amounts)
        (DynSolValue::Uint(val, _), ColumnType::String) => {
            EthereumSqlTypeWrapper::String(val.to_string())
        }
        (DynSolValue::Int(val, _), ColumnType::String) => {
            EthereumSqlTypeWrapper::String(val.to_string())
        }
        // Fallback conversions - use PostgreSQL-compatible types
        (DynSolValue::Uint(val, _), _) => EthereumSqlTypeWrapper::U256Numeric(*val),
        (DynSolValue::Int(val, _), _) => EthereumSqlTypeWrapper::I256Numeric(*val),
        // Bool to numeric conversions (true=1, false=0)
        (DynSolValue::Bool(b), ColumnType::Uint256 | ColumnType::Uint128) => {
            EthereumSqlTypeWrapper::U256Numeric(if *b { U256::from(1) } else { U256::ZERO })
        }
        (DynSolValue::Bool(b), ColumnType::Uint64) => {
            EthereumSqlTypeWrapper::U64BigInt(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Uint32) => {
            EthereumSqlTypeWrapper::U32(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Uint16) => {
            EthereumSqlTypeWrapper::U16(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Uint8) => {
            EthereumSqlTypeWrapper::U8(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Int256 | ColumnType::Int128) => {
            EthereumSqlTypeWrapper::I256Numeric(if *b {
                alloy::primitives::I256::try_from(1).unwrap()
            } else {
                alloy::primitives::I256::ZERO
            })
        }
        (DynSolValue::Bool(b), ColumnType::Int64) => {
            EthereumSqlTypeWrapper::I64(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Int32) => {
            EthereumSqlTypeWrapper::I32(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Int16) => {
            EthereumSqlTypeWrapper::I16(if *b { 1 } else { 0 })
        }
        (DynSolValue::Bool(b), ColumnType::Int8) => {
            EthereumSqlTypeWrapper::I8(if *b { 1 } else { 0 })
        }
        (DynSolValue::Address(addr), _) => EthereumSqlTypeWrapper::Address(*addr),
        (DynSolValue::Bool(b), _) => EthereumSqlTypeWrapper::Bool(*b),
        (DynSolValue::String(s), _) => EthereumSqlTypeWrapper::String(s.clone()),
        // FixedBytes/Bytes → String: store as 0x-prefixed hex (standard blockchain representation)
        (DynSolValue::FixedBytes(bytes, _), ColumnType::String) => {
            EthereumSqlTypeWrapper::String(format!("0x{}", alloy::hex::encode(bytes)))
        }
        (DynSolValue::Bytes(bytes), ColumnType::String) => {
            EthereumSqlTypeWrapper::String(format!("0x{}", alloy::hex::encode(bytes)))
        }
        _ => EthereumSqlTypeWrapper::String(format!("{:?}", value)),
    }
}

/// Converts a literal string value to the appropriate EthereumSqlTypeWrapper.
/// Uses PostgreSQL-compatible types (U256Numeric for NUMERIC, U64BigInt for BIGINT).
fn literal_to_wrapper(value: &str, column_type: &ColumnType) -> EthereumSqlTypeWrapper {
    match column_type {
        ColumnType::String => EthereumSqlTypeWrapper::String(value.to_string()),
        // 8-bit integers -> U8/I8 (serialized as INT2/SMALLINT)
        ColumnType::Uint8 => {
            if let Ok(num) = value.parse::<u8>() {
                EthereumSqlTypeWrapper::U8(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // 16-bit integers -> U16/I16 (serialized as INT2/SMALLINT)
        ColumnType::Uint16 => {
            if let Ok(num) = value.parse::<u16>() {
                EthereumSqlTypeWrapper::U16(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // 32-bit integers -> U32/I32 (serialized as INT4/INTEGER)
        ColumnType::Uint32 => {
            if let Ok(num) = value.parse::<u32>() {
                EthereumSqlTypeWrapper::U32(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Uint64 => {
            if let Ok(num) = value.parse::<u64>() {
                EthereumSqlTypeWrapper::U64BigInt(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Uint128 | ColumnType::Uint256 => {
            if let Ok(num) = value.parse::<U256>() {
                EthereumSqlTypeWrapper::U256Numeric(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // Signed 8-bit integers -> I8 (serialized as INT2/SMALLINT)
        ColumnType::Int8 => {
            if let Ok(num) = value.parse::<i8>() {
                EthereumSqlTypeWrapper::I8(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // Signed 16-bit integers -> I16 (serialized as INT2/SMALLINT)
        ColumnType::Int16 => {
            if let Ok(num) = value.parse::<i16>() {
                EthereumSqlTypeWrapper::I16(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // Signed 32-bit integers -> I32 (serialized as INT4/INTEGER)
        ColumnType::Int32 => {
            if let Ok(num) = value.parse::<i32>() {
                EthereumSqlTypeWrapper::I32(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Int64 => {
            if let Ok(num) = value.parse::<i64>() {
                EthereumSqlTypeWrapper::I64(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Int128 | ColumnType::Int256 => {
            if let Ok(num) = value.parse::<alloy::primitives::I256>() {
                EthereumSqlTypeWrapper::I256Numeric(num)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Bool => {
            let b = value.to_lowercase() == "true" || value == "1";
            EthereumSqlTypeWrapper::Bool(b)
        }
        ColumnType::Address => {
            if let Ok(addr) = value.parse::<Address>() {
                EthereumSqlTypeWrapper::Address(addr)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Bytes => {
            if let Ok(bytes) = value.parse::<Bytes>() {
                EthereumSqlTypeWrapper::Bytes(bytes)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Bytes32 => {
            if let Ok(bytes) = value.parse::<B256>() {
                EthereumSqlTypeWrapper::B256(bytes)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        ColumnType::Timestamp => {
            // Try parsing as Unix timestamp first, then as ISO 8601
            if let Ok(ts) = value.parse::<i64>() {
                if let Some(dt) = DateTime::from_timestamp(ts, 0) {
                    EthereumSqlTypeWrapper::DateTime(dt.with_timezone(&Utc))
                } else {
                    EthereumSqlTypeWrapper::String(value.to_string())
                }
            } else if let Ok(dt) = value.parse::<DateTime<Utc>>() {
                EthereumSqlTypeWrapper::DateTime(dt)
            } else {
                EthereumSqlTypeWrapper::String(value.to_string())
            }
        }
        // Arrays from literals are stored as JSON strings
        // (arrays from event data are handled in dyn_sol_value_to_wrapper)
        ColumnType::Array(_) => EthereumSqlTypeWrapper::String(value.to_string()),
    }
}

/// Converts log parameters to a JSON object for filter evaluation.
fn log_params_to_json(log_params: &[LogParam]) -> Value {
    let mut map = serde_json::Map::new();
    for param in log_params {
        let mut value = dyn_sol_value_to_json(&param.value);
        name_struct_fields(&mut value, &param.components);
        map.insert(param.name.clone(), value);
    }
    Value::Object(map)
}

/// Adds the fields of a struct under their ABI names, next to their positions.
fn name_struct_fields(value: &mut Value, components: &[Param]) {
    match value {
        Value::Array(elements) => {
            for element in elements {
                name_struct_fields(element, components);
            }
        }
        Value::Object(fields) => {
            for (position, component) in components.iter().enumerate() {
                if let Some(field) = fields.get_mut(&position.to_string()) {
                    name_struct_fields(field, &component.components);
                    let field = field.clone();
                    fields.insert(component.name.clone(), field);
                }
            }
        }
        _ => {}
    }
}

/// Converts a DynSolValue to a JSON Value for filter evaluation.
fn dyn_sol_value_to_json(value: &DynSolValue) -> Value {
    match value {
        DynSolValue::Address(addr) => json!(format!("{:?}", addr)),
        DynSolValue::Uint(val, _) => {
            // For large values, use string to preserve precision
            if *val > U256::from(u64::MAX) {
                json!(val.to_string())
            } else {
                json!(val.to::<u64>())
            }
        }
        DynSolValue::Int(val, _) => json!(val.to_string()),
        DynSolValue::Bool(b) => json!(*b),
        DynSolValue::String(s) => json!(s),
        DynSolValue::Bytes(b) => json!(format!("0x{}", hex::encode(b))),
        DynSolValue::FixedBytes(b, _) => json!(format!("0x{}", hex::encode(b))),
        DynSolValue::Tuple(values) | DynSolValue::CustomStruct { tuple: values, .. } => {
            // Convert tuple to object with index keys
            let obj: serde_json::Map<String, Value> = values
                .iter()
                .enumerate()
                .map(|(i, v)| (i.to_string(), dyn_sol_value_to_json(v)))
                .collect();
            Value::Object(obj)
        }
        DynSolValue::Array(values) | DynSolValue::FixedArray(values) => {
            json!(values.iter().map(dyn_sol_value_to_json).collect::<Vec<_>>())
        }
        _ => json!(format!("{:?}", value)),
    }
}

/// Evaluates a filter expression against log parameters and optional tx metadata.
fn evaluate_filter(
    filter_expr: &str,
    log_params: &[LogParam],
    tx_metadata: Option<&TxMetadata>,
) -> bool {
    let mut json_data = log_params_to_json(log_params);

    // Inject rindexer metadata fields into the evaluation context
    if let (Value::Object(ref mut map), Some(meta)) = (&mut json_data, tx_metadata) {
        map.insert("rindexer_block_number".to_string(), json!(meta.block_number));
        map.insert("rindexer_tx_index".to_string(), json!(meta.tx_index));
        map.insert("rindexer_log_index".to_string(), json!(meta.log_index.to::<u64>()));
        map.insert("rindexer_tx_hash".to_string(), json!(format!("{:?}", meta.tx_hash)));
        map.insert("rindexer_block_hash".to_string(), json!(format!("{:?}", meta.block_hash)));
        map.insert(
            "rindexer_contract_address".to_string(),
            json!(format!("{:?}", meta.contract_address)),
        );
        if let Some(ts) = meta.block_timestamp {
            map.insert("rindexer_block_timestamp".to_string(), json!(ts.to::<u64>()));
        }
    }

    match filter_by_expression(filter_expr, &json_data) {
        Ok(result) => result,
        Err(e) => {
            debug!("Filter evaluation failed: {}. Expression: {}", e, filter_expr);
            // On filter error, default to not matching (skip this event)
            false
        }
    }
}

/// Expands iterate bindings by extracting arrays and creating virtual log params for each element.
///
/// For example, with bindings `[$ids as id, $values as amount]` and arrays of length 3,
/// this returns 3 sets of log_params, each with additional synthetic params for `id` and `amount`.
///
/// Returns None if:
/// - Any binding references a non-existent field
/// - Any binding references a non-array field
/// - Parallel arrays have different lengths
fn expand_iterate_bindings(
    bindings: &[IterateBinding],
    log_params: &[LogParam],
) -> Option<Vec<Vec<LogParam>>> {
    if bindings.is_empty() {
        // No iteration - return the original params as a single iteration
        return Some(vec![log_params.to_vec()]);
    }

    // Extract arrays for each binding
    let mut arrays: Vec<(&IterateBinding, Vec<DynSolValue>, Vec<Param>)> = Vec::new();

    for binding in bindings {
        // Find the field in log_params (supports nested paths like "data.ids")
        let (value, components) = resolve_field(&binding.array_field, log_params)?;

        // Extract array elements
        let elements = match value {
            DynSolValue::Array(arr) | DynSolValue::FixedArray(arr) => arr,
            _ => {
                debug!("iterate binding '{}' references non-array field", binding.array_field);
                return None;
            }
        };

        arrays.push((binding, elements, components));
    }

    // Verify all arrays have the same length
    if arrays.is_empty() {
        return Some(vec![log_params.to_vec()]);
    }

    let expected_len = arrays[0].1.len();
    for (binding, arr, _) in &arrays {
        if arr.len() != expected_len {
            debug!(
                "iterate binding '{}' has length {} but expected {} (arrays must have equal length)",
                binding.array_field,
                arr.len(),
                expected_len
            );
            return None;
        }
    }

    // Generate expanded params for each index
    let mut result: Vec<Vec<LogParam>> = Vec::with_capacity(expected_len);

    for idx in 0..expected_len {
        // Clone the original params
        let mut expanded_params = log_params.to_vec();

        // Add synthetic params for each binding
        for (binding, arr, components) in &arrays {
            expanded_params.push(LogParam {
                name: binding.alias.clone(),
                value: arr[idx].clone(),
                components: components.clone(),
            });
        }

        result.push(expanded_params);
    }

    Some(result)
}

fn operation_needs_block_timestamp(operation: &TableOperation) -> bool {
    const BLOCK_TIMESTAMP_REF: &str = "rindexer_block_timestamp";

    operation.where_clause.values().any(|value| value.contains(BLOCK_TIMESTAMP_REF))
        || operation
            .set
            .iter()
            .any(|set_column| set_column.effective_value().contains(BLOCK_TIMESTAMP_REF))
        || operation.condition().is_some_and(|condition| condition.contains(BLOCK_TIMESTAMP_REF))
}

/// Resolves timestamp metadata before any sink writes run for this callback.
///
/// A miss after prefetch is a normal callback error, same as a `timestamp: true` table
/// whose built-in column cannot be filled. The callback retry loop keeps trying it with
/// backoff, and progress is not advanced past the batch until resolution succeeds.
/// Returning `None` avoids cloning event data when no matching table operation needs a timestamp.
pub async fn prepare_table_event_timestamps(
    tables: &[TableRuntime],
    event_name: &str,
    events_data: &[(Vec<LogParam>, String, TxMetadata)],
    providers: &HashMap<String, Arc<dyn ChainProvider>>,
) -> Result<Option<Vec<(Vec<LogParam>, String, TxMetadata)>>, String> {
    let any_table_needs_timestamp = tables.iter().any(|table_runtime| {
        let handles_event =
            table_runtime.table.events.iter().any(|event| event.event == event_name);
        if !handles_event {
            return false;
        }

        table_runtime.table.timestamp
            || table_runtime.table.events.iter().any(|event| {
                event.event == event_name
                    && event.operations.iter().any(operation_needs_block_timestamp)
            })
    });

    if !any_table_needs_timestamp {
        return Ok(None);
    }

    prefetch_block_timestamps(events_data, providers, true).await;
    if !is_running() {
        info!("Shutdown during block timestamp resolution - no sink data written");
        return Err("Shutdown requested".to_string());
    }

    hydrate_block_timestamps(events_data).await.map(Some)
}

/// One custom-table operation with its rows fully resolved, ready to be written.
///
/// Built by [`prepare_table_operations`] without touching the database and consumed by
/// [`apply_table_operations`] in either write mode.
pub(crate) struct PreparedOperation<'t> {
    /// The table the operation targets.
    pub(crate) table: &'t TableRuntime,
    /// The manifest operation (upsert, insert, update or delete) to run.
    pub(crate) operation: &'t TableOperation,
    /// Rows materialized from the event batch (`iterate` fan-out and filters applied).
    pub(crate) rows: Vec<TableRowData>,
    /// SQL condition for `@table` references, evaluated by the database at apply time.
    pub(crate) sql_condition: Option<String>,
    /// Position of the operation in the manifest table, the same in every batch: the claims
    /// are keyed on it.
    pub(crate) ordinal: i32,
}

/// Every operation of a batch that produced rows, in manifest order.
pub(crate) struct PreparedTableOps<'t> {
    pub(crate) ops: Vec<PreparedOperation<'t>>,
}

/// Resolves the rows of every table operation for a batch of events.
///
/// Does the RPC work (block timestamps, `$call` / `$call_static` via Multicall3), the
/// `iterate` fan-out, filters and value resolution. No database access and no progress
/// checkpoints: nothing is written here, so a shutdown returns `Err("Shutdown requested")`
/// with nothing to record.
///
/// # Arguments
/// * `tables` - The table configurations
/// * `event_name` - The name of the event being processed
/// * `events_data` - Batch of events with (log_params, network, tx_metadata)
/// * `providers` - RPC providers for view calls (keyed by network name)
/// * `constants` - User-defined constants from the manifest (can be network-scoped)
/// * `multicall_addresses` - Custom Multicall3 addresses per network (None = use default address)
pub(crate) async fn prepare_table_operations<'t>(
    tables: &'t [TableRuntime],
    event_name: &str,
    events_data: &[(Vec<LogParam>, String, TxMetadata)], // (log_params, network, tx_metadata)
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    constants: &Constants,
    multicall_addresses: &HashMap<String, Option<String>>,
) -> Result<PreparedTableOps<'t>, String> {
    // Exit early if shutdown requested before we start - no progress to save
    if !is_running() {
        info!("Shutdown requested - skipping table processing");
        return Err("Shutdown requested".to_string());
    }

    // Check if any table has $call or $call_static patterns and prefetch using Multicall3
    let any_table_has_calls = tables.iter().any(|t| {
        t.table.events.iter().any(|e| {
            e.event == event_name
                && e.operations.iter().any(|op| {
                    let has_call = |v: &str| v.contains("$call(") || v.contains("$call_static(");
                    op.where_clause.values().any(|v| has_call(v))
                        || op.set.iter().any(|s| has_call(s.effective_value()))
                })
        })
    });

    if any_table_has_calls {
        prefetch_view_calls(
            tables,
            event_name,
            events_data,
            &providers,
            constants,
            multicall_addresses,
        )
        .await;

        // Check if shutdown happened during prefetch - no DB writes yet, nothing to checkpoint
        if !is_running() {
            info!("Shutdown during $call resolution - no data written, skipping checkpoint");
            return Err("Shutdown requested".to_string());
        }
    } else if !events_data.is_empty() {
        // No $call patterns - just log that we're processing tables (this is fast)
        let mut events_per_network: HashMap<String, usize> = HashMap::new();
        for (_, network, _) in events_data {
            *events_per_network.entry(network.clone()).or_default() += 1;
        }
        for (network, count) in &events_per_network {
            info!("{}::{} - {} events - resolving tables", event_name, network, count);
        }
    }

    let mut ops: Vec<PreparedOperation<'t>> = Vec::new();

    for table_runtime in tables {
        // Check for shutdown before resolving each table - nothing has been written yet
        if !is_running() {
            info!("Shutdown during table processing - no data written yet, skipping checkpoint");
            return Err("Shutdown requested".to_string());
        }

        // Find operations for this event
        let Some(event_mapping) = table_runtime.table.events.iter().find(|e| e.event == event_name)
        else {
            continue;
        };

        for (ordinal, operation) in event_mapping.operations.iter().enumerate() {
            let mut rows_to_process: Vec<TableRowData> = Vec::new();

            // Check if condition has @table references - push to SQL instead of Rust evaluation
            let (should_filter_in_rust, sql_condition) =
                if let Some(condition_expr) = operation.condition() {
                    match parse_filter_expression(condition_expr) {
                        Ok(expr) => {
                            if expr.has_table_references() {
                                let sql = expr.to_sql_condition(&table_runtime.full_table_name);
                                (false, Some(sql))
                            } else {
                                (true, None)
                            }
                        }
                        Err(e) => {
                            debug!("Failed to parse condition for SQL generation: {}", e);
                            (true, None)
                        }
                    }
                } else {
                    (false, None)
                };

            for (log_params, network, tx_metadata) in events_data {
                // Check for shutdown before resolving each event - exit quickly, nothing written yet
                if !is_running() {
                    return Err("Shutdown requested".to_string());
                }

                // Expand iterate bindings - creates multiple virtual events from array fields
                let expanded_params_list =
                    match expand_iterate_bindings(&event_mapping.iterate, log_params) {
                        Some(params) => params,
                        None => {
                            debug!("Failed to expand iterate bindings for event {}", event_name);
                            continue;
                        }
                    };

                for expanded_log_params in &expanded_params_list {
                    if should_filter_in_rust {
                        if let Some(condition_expr) = operation.condition() {
                            if !evaluate_filter(
                                condition_expr,
                                expanded_log_params,
                                Some(tx_metadata),
                            ) {
                                continue;
                            }
                        }
                    }

                    let mut columns: HashMap<String, EthereumSqlTypeWrapper> = HashMap::new();

                    // Get provider for this network (for view calls)
                    let provider = providers.get(network).map(|p| p.as_ref());

                    // Add where clause columns
                    for (column_name, value_ref) in &operation.where_clause {
                        let column_def =
                            table_runtime.table.columns.iter().find(|c| &c.name == column_name);

                        if let Some(column_def) = column_def {
                            if let Some(value) = extract_value_from_event_async(
                                value_ref,
                                expanded_log_params,
                                tx_metadata,
                                column_def.resolved_type(),
                                provider,
                                network,
                                constants,
                            )
                            .await
                            {
                                columns.insert(column_name.clone(), value);
                            }
                        }
                    }

                    // Add set columns with their values
                    for set_col in &operation.set {
                        let column_def =
                            table_runtime.table.columns.iter().find(|c| c.name == set_col.column);

                        if let Some(column_def) = column_def {
                            if let Some(value) = extract_value_from_event_async(
                                set_col.effective_value(),
                                expanded_log_params,
                                tx_metadata,
                                column_def.resolved_type(),
                                provider,
                                network,
                                constants,
                            )
                            .await
                            {
                                columns.insert(set_col.column.clone(), value);
                            }
                        }
                    }

                    if !columns.is_empty() {
                        // Auto-injected metadata columns
                        let sequence_id = compute_sequence_id(
                            tx_metadata.block_number,
                            tx_metadata.tx_index,
                            tx_metadata.log_index.to::<u64>(),
                        );
                        columns.insert(
                            injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                            EthereumSqlTypeWrapper::U128(sequence_id),
                        );
                        columns.insert(
                            injected_columns::BLOCK_NUMBER.to_string(),
                            EthereumSqlTypeWrapper::U64BigInt(tx_metadata.block_number),
                        );
                        // Only insert block_timestamp if table.timestamp is true
                        if table_runtime.table.timestamp {
                            let block_timestamp = if let Some(ts) = tx_metadata.block_timestamp {
                                // Use timestamp from metadata if available
                                Some(ts.to::<u64>())
                            } else {
                                // Look up from cache (prefetched at start of processing)
                                get_cached_block_timestamp(network, tx_metadata.block_number).await
                            };

                            // block_timestamp is required (NOT NULL column) — if missing after
                            // prefetch + cache lookup, the RPC was unreachable. Return error so
                            // the batch retries instead of writing NULLs. (fix: #320 cascade)
                            let ts = block_timestamp.ok_or_else(|| {
                                format!(
                                    "block_timestamp unavailable for block {} on {} — RPC may be down",
                                    tx_metadata.block_number, network
                                )
                            })?;

                            let dt = DateTime::from_timestamp(ts as i64, 0).ok_or_else(|| {
                                format!(
                                    "block_timestamp {} out of DateTime range for block {} on {}",
                                    ts, tx_metadata.block_number, network
                                )
                            })?;
                            columns.insert(
                                injected_columns::BLOCK_TIMESTAMP.to_string(),
                                EthereumSqlTypeWrapper::DateTime(dt.with_timezone(&Utc)),
                            );
                        }
                        columns.insert(
                            injected_columns::TX_HASH.to_string(),
                            EthereumSqlTypeWrapper::StringChar(format!(
                                "{:?}",
                                tx_metadata.tx_hash
                            )),
                        );
                        columns.insert(
                            injected_columns::BLOCK_HASH.to_string(),
                            EthereumSqlTypeWrapper::StringChar(format!(
                                "{:?}",
                                tx_metadata.block_hash
                            )),
                        );
                        columns.insert(
                            injected_columns::CONTRACT_ADDRESS.to_string(),
                            EthereumSqlTypeWrapper::Address(tx_metadata.contract_address),
                        );

                        rows_to_process.push(TableRowData {
                            columns,
                            network: network.clone(),
                            tx_hash: format!("{:?}", tx_metadata.tx_hash),
                            log_index: tx_metadata.log_index.to::<u64>() as i64,
                            block_number: tx_metadata.block_number as i64,
                        });
                    }
                } // end for expanded_log_params
            }

            if rows_to_process.is_empty() {
                continue;
            }

            ops.push(PreparedOperation {
                table: table_runtime,
                operation,
                rows: rows_to_process,
                sql_condition,
                ordinal: i32::try_from(ordinal).unwrap_or(i32::MAX),
            });
        }
    }

    Ok(PreparedTableOps { ops })
}

/// Writes prepared operations to the configured databases.
///
/// `Eager` commits each operation on its own.
///
/// `Tx` stages every statement in the caller's open transaction, without ClickHouse
/// (rejected with `Err`); the caller commits or drops the transaction.
///
/// Neither checks for a shutdown: stopping between two operations would leave the batch
/// half applied.
pub(crate) async fn apply_table_operations(
    prepared: &PreparedTableOps<'_>,
    #[cfg(feature = "postgres")] pg: Option<PgWriteMode<'_>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
) -> Result<(), String> {
    #[cfg(feature = "postgres")]
    let postgres = match pg {
        Some(PgWriteMode::Tx(tx)) => {
            #[cfg(feature = "clickhouse")]
            if clickhouse.is_some() {
                return Err("apply_table_operations: ClickHouse operations cannot join a Postgres transaction".to_string());
            }
            return apply_table_operations_in_tx(prepared, tx).await;
        }
        Some(PgWriteMode::Eager(postgres)) => Some(postgres),
        None => None,
    };

    for op in &prepared.ops {
        // Execute the operation
        #[cfg(feature = "postgres")]
        if let Some(postgres) = postgres {
            // The claim, the write and the set/max/min journal commit together
            // inside execute_postgres_operation. A retried log finds the claim
            // and does not apply again.
            execute_postgres_operation(
                PgWriteMode::Eager(postgres),
                &op.table.full_table_name,
                &op.table.table,
                op.operation,
                &op.rows,
                op.sql_condition.as_deref(),
                op.ordinal,
            )
            .await?;
        }

        #[cfg(feature = "clickhouse")]
        if let Some(clickhouse) = &clickhouse {
            execute_clickhouse_operation(
                clickhouse,
                &op.table.full_table_name,
                &op.table.table,
                op.operation,
                &op.rows,
            )
            .await?;

            journal_non_reversible_ops_clickhouse(
                clickhouse,
                &op.table.full_table_name,
                &op.table.table,
                op.operation,
                &op.rows,
            )
            .await;
        }
    }

    Ok(())
}

/// Stages every prepared operation and its journal row in `tx`; nothing commits here.
#[cfg(feature = "postgres")]
async fn apply_table_operations_in_tx(
    prepared: &PreparedTableOps<'_>,
    tx: &PgTransaction<'_>,
) -> Result<(), String> {
    for op in &prepared.ops {
        // Journaling of fresh rows happens inside execute, on this same
        // transaction, so a claim that skips a retried log also skips the journal.
        execute_postgres_operation(
            PgWriteMode::Tx(tx),
            &op.table.full_table_name,
            &op.table.table,
            op.operation,
            &op.rows,
            op.sql_condition.as_deref(),
            op.ordinal,
        )
        .await?;
    }

    Ok(())
}

/// Processes table operations for a batch of events: prepare, then apply with
/// per-operation commits (`PgWriteMode::Eager`).
///
/// # Arguments
/// * `tables` - The table configurations
/// * `event_name` - The name of the event being processed
/// * `events_data` - Batch of events with (log_params, network, tx_metadata)
/// * `postgres` - Optional PostgreSQL client
/// * `clickhouse` - Optional ClickHouse client
/// * `providers` - RPC providers for view calls (keyed by network name)
/// * `constants` - User-defined constants from the manifest (can be network-scoped)
/// * `multicall_addresses` - Custom Multicall3 addresses per network (None = use default address)
/// * `_checkpoint_config` - No longer used: a shutdown does not stop a batch halfway, so there is
///   nothing to checkpoint
#[allow(clippy::too_many_arguments)]
pub async fn process_table_operations(
    tables: &[TableRuntime],
    event_name: &str,
    events_data: &[(Vec<LogParam>, String, TxMetadata)], // (log_params, network, tx_metadata)
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    constants: &Constants,
    multicall_addresses: &HashMap<String, Option<String>>,
    _checkpoint_config: Option<&ProgressCheckpointConfig>,
) -> Result<(), String> {
    let prepared = prepare_table_operations(
        tables,
        event_name,
        events_data,
        providers,
        constants,
        multicall_addresses,
    )
    .await?;

    apply_table_operations(
        &prepared,
        #[cfg(feature = "postgres")]
        postgres.as_deref().map(PgWriteMode::Eager),
        #[cfg(feature = "clickhouse")]
        clickhouse,
    )
    .await
}

/// Maps ColumnType to BatchOperationSqlType.
fn column_type_to_batch_sql_type(column_type: &ColumnType) -> BatchOperationSqlType {
    match column_type {
        ColumnType::Address => BatchOperationSqlType::Address,
        // 8-bit and 16-bit integers -> SMALLINT (INT2)
        ColumnType::Uint8 | ColumnType::Uint16 | ColumnType::Int8 | ColumnType::Int16 => {
            BatchOperationSqlType::Smallint
        }
        // 32-bit integers -> INTEGER (INT4)
        ColumnType::Uint32 | ColumnType::Int32 => BatchOperationSqlType::Integer,
        // 64-bit integers
        ColumnType::Uint64 | ColumnType::Int64 => BatchOperationSqlType::Bigint,
        // Large integers -> NUMERIC
        ColumnType::Uint128 | ColumnType::Uint256 | ColumnType::Int128 | ColumnType::Int256 => {
            BatchOperationSqlType::Numeric
        }
        // Bytes types
        ColumnType::Bytes | ColumnType::Bytes32 => BatchOperationSqlType::Bytea,
        ColumnType::String => BatchOperationSqlType::Text,
        ColumnType::Bool => BatchOperationSqlType::Bool,
        ColumnType::Timestamp => BatchOperationSqlType::DateTime,
        // Must match `ColumnType::to_postgres_type`, Postgres has no implicit cast between arrays
        ColumnType::Array(inner) => match **inner {
            ColumnType::Uint8 | ColumnType::Uint16 | ColumnType::Int8 | ColumnType::Int16 => {
                BatchOperationSqlType::SmallintArray
            }
            ColumnType::Uint32 | ColumnType::Int32 => BatchOperationSqlType::IntegerArray,
            ColumnType::Uint64 | ColumnType::Int64 => BatchOperationSqlType::BigintArray,
            ColumnType::Uint128 | ColumnType::Uint256 | ColumnType::Int128 | ColumnType::Int256 => {
                BatchOperationSqlType::NumericArray
            }
            ColumnType::Bytes | ColumnType::Bytes32 => BatchOperationSqlType::ByteaArray,
            ColumnType::Bool => BatchOperationSqlType::BoolArray,
            ColumnType::Address
            | ColumnType::String
            | ColumnType::Timestamp
            | ColumnType::Array(_) => BatchOperationSqlType::TextArray,
        },
    }
}

/// Canonicalizes a column's YAML `default` into a numeric SQL literal usable as
/// the starting value of an arithmetic upsert (a row created by `subtract` must
/// begin at `default - value`, not `+value`). Returns None for non-numeric
/// types or unparseable values (callers fall back to 0), so no raw YAML string
/// ever reaches the SQL text.
fn arithmetic_insert_default(default: &str, column_type: &ColumnType) -> Option<String> {
    let default = default.trim();
    match column_type {
        ColumnType::Uint8 | ColumnType::Uint16 | ColumnType::Uint32 | ColumnType::Uint64 => {
            default.parse::<u64>().ok().map(|v| v.to_string())
        }
        ColumnType::Int8 | ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            default.parse::<i64>().ok().map(|v| v.to_string())
        }
        ColumnType::Uint128 | ColumnType::Uint256 => {
            default.parse::<U256>().ok().map(|v| v.to_string())
        }
        ColumnType::Int128 | ColumnType::Int256 => {
            default.parse::<I256>().ok().map(|v| v.to_string())
        }
        _ => None,
    }
}

/// Maps SetAction to BatchOperationAction.
fn set_action_to_batch_action(action: &SetAction) -> BatchOperationAction {
    match action {
        SetAction::Set => BatchOperationAction::Set,
        SetAction::Add => BatchOperationAction::Add,
        SetAction::Subtract => BatchOperationAction::Subtract,
        SetAction::Max => BatchOperationAction::Max,
        SetAction::Min => BatchOperationAction::Min,
        // Increment/Decrement are syntactic sugar for Add/Subtract with value "1"
        SetAction::Increment => BatchOperationAction::Add,
        SetAction::Decrement => BatchOperationAction::Subtract,
    }
}

/// Maps OperationType to BatchOperationType.
fn operation_type_to_batch_type(op_type: &OperationType) -> BatchOperationType {
    match op_type {
        OperationType::Upsert => BatchOperationType::Upsert,
        OperationType::Insert => BatchOperationType::Insert,
        OperationType::Update => BatchOperationType::Update,
        OperationType::Delete => BatchOperationType::Delete,
    }
}

/// Inserts one claim per log and returns the rows whose claim was new, plus
/// any row with no log identity (cron). The caller applies those rows on the
/// same transaction and then commits.
#[cfg(feature = "postgres")]
async fn claim_fresh_rows<'a>(
    tx: &PgTransaction<'_>,
    table_name: &str,
    op_ordinal: i32,
    rows: &'a [TableRowData],
) -> Result<Vec<&'a TableRowData>, String> {
    let mut fresh = Vec::new();
    let mut pending: Vec<&TableRowData> = Vec::new();
    for row in rows {
        if row.tx_hash.is_empty() {
            fresh.push(row);
        } else {
            pending.push(row);
        }
    }
    if pending.is_empty() {
        return Ok(fresh);
    }

    let mut claimed: HashSet<(String, String, i64)> = HashSet::new();
    for chunk in pending.chunks(5000) {
        let mut values = Vec::with_capacity(chunk.len());
        let mut params: Vec<EthereumSqlTypeWrapper> = Vec::with_capacity(chunk.len() * 6);
        for (index, row) in chunk.iter().enumerate() {
            let base = index * 6;
            values.push(format!(
                "(${}::varchar, ${}::char(66), ${}::bigint, ${}::varchar, ${}::int, ${}::bigint)",
                base + 1,
                base + 2,
                base + 3,
                base + 4,
                base + 5,
                base + 6
            ));
            params.push(EthereumSqlTypeWrapper::String(row.network.clone()));
            params.push(EthereumSqlTypeWrapper::String(row.tx_hash.clone()));
            params.push(EthereumSqlTypeWrapper::I64(row.log_index));
            params.push(EthereumSqlTypeWrapper::String(table_name.to_string()));
            params.push(EthereumSqlTypeWrapper::I32(op_ordinal));
            params.push(EthereumSqlTypeWrapper::I64(row.block_number));
        }
        let sql = format!(
            "INSERT INTO rindexer_internal.table_op_claim \
             (network, tx_hash, log_index, derived_table, op_ordinal, block_number) \
             VALUES {} \
             ON CONFLICT (network, tx_hash, log_index, derived_table, op_ordinal) DO NOTHING \
             RETURNING network, btrim(tx_hash::text), log_index",
            values.join(", ")
        );
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
            params.iter().map(|param| param as _).collect();
        let returned = tx.query(&sql, &refs).await.map_err(|e| pg_error_to_string(&e))?;
        for row in returned {
            let network: String = row.get(0);
            let tx_hash: String = row.get(1);
            let log_index: i64 = row.get(2);
            claimed.insert((network, tx_hash, log_index));
        }
    }

    fresh.extend(pending.into_iter().filter(|row| {
        claimed.contains(&(row.network.clone(), row.tx_hash.clone(), row.log_index))
    }));
    Ok(fresh)
}

/// Executes a PostgreSQL operation for tables using the batch operations infrastructure.
///
/// # Arguments
/// * `sql_where` - Optional SQL WHERE condition for upsert operations.
///   Used when the `if`/`filter` condition contains `@table` references.
///   E.g., conditions like `$value > @balance` become SQL `EXCLUDED.value > table.balance`.
#[cfg(feature = "postgres")]
async fn execute_postgres_operation(
    mode: PgWriteMode<'_>,
    table_name: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
    sql_where: Option<&str>,
    op_ordinal: i32,
) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }

    // Eager writes own a transaction so the claim, the statement and the
    // journal commit together. Tx writes join the caller's transaction
    // (the atomic cursor arm).
    if let PgWriteMode::Eager(client) = mode {
        client
            .batch_execute(&generate_table_op_claim_table_sql())
            .await
            .map_err(|e| e.to_string())?;
        let mut conn = client.raw_connection().await.map_err(|e| e.to_string())?;
        let tx = conn.transaction().await.map_err(|e| pg_error_to_string(&e))?;
        let result = Box::pin(execute_postgres_operation(
            PgWriteMode::Tx(&tx),
            table_name,
            table_def,
            operation,
            rows,
            sql_where,
            op_ordinal,
        ))
        .await;
        if result.is_ok() {
            tx.commit().await.map_err(|e| pg_error_to_string(&e))?;
        }
        return result;
    }

    let PgWriteMode::Tx(tx) = mode else {
        return Ok(());
    };
    tx.batch_execute(&generate_table_op_claim_table_sql())
        .await
        .map_err(|e| pg_error_to_string(&e))?;
    let fresh = claim_fresh_rows(tx, table_name, op_ordinal, rows).await?;
    if fresh.is_empty() {
        return Ok(());
    }
    let fresh_rows: Vec<TableRowData> = fresh.into_iter().cloned().collect();

    // Build rows of DynamicColumnDefinition for the batch operation
    let mut batch_rows: Vec<Vec<DynamicColumnDefinition>> = Vec::with_capacity(fresh_rows.len());

    // For Insert operations, don't use Distinct behavior (no deduplication)
    let is_insert = operation.operation_type == OperationType::Insert;

    for row in &fresh_rows {
        let mut columns: Vec<DynamicColumnDefinition> = Vec::new();

        if !table_def.cross_chain {
            // For Insert, network is just a normal column (no dedup)
            let network_behavior = if is_insert {
                BatchOperationColumnBehavior::Normal
            } else {
                BatchOperationColumnBehavior::Distinct
            };
            columns.push(DynamicColumnDefinition::new(
                "network".to_string(),
                EthereumSqlTypeWrapper::String(row.network.clone()),
                BatchOperationSqlType::Varchar,
                network_behavior,
                BatchOperationAction::Where,
            ));
        }

        if table_def.is_single_row() {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::RINDEXER_ID.to_string(),
                EthereumSqlTypeWrapper::I64(1),
                BatchOperationSqlType::Bigint,
                BatchOperationColumnBehavior::Distinct,
                BatchOperationAction::Where,
            ));
        }

        for column in &table_def.columns {
            let column_type = column.resolved_type();
            let value = if let Some(v) = row.columns.get(&column.name) {
                v.clone()
            } else if let Some(default) = &column.default {
                literal_to_wrapper(default, column_type)
            } else {
                // No value and no default - use NULL
                // This handles cases like failed view calls where we don't have a value
                EthereumSqlTypeWrapper::Null
            };

            // Determine behavior - primary key columns come from where clauses
            // For Insert, no columns should be Distinct (no deduplication)
            let is_pk = table_def.is_primary_key_column(&column.name);
            let behavior = if is_insert {
                BatchOperationColumnBehavior::Normal
            } else if is_pk {
                BatchOperationColumnBehavior::Distinct
            } else {
                BatchOperationColumnBehavior::Normal
            };

            // Determine action
            let action = if is_pk && !is_insert {
                BatchOperationAction::Where
            } else if let Some(set_col) = operation.set.iter().find(|s| s.column == column.name) {
                set_action_to_batch_action(&set_col.action)
            } else {
                BatchOperationAction::Nothing
            };

            // Arithmetic upserts start new rows from the column default
            let insert_default =
                if matches!(action, BatchOperationAction::Add | BatchOperationAction::Subtract) {
                    column
                        .default
                        .as_deref()
                        .and_then(|d| arithmetic_insert_default(d, column_type))
                } else {
                    None
                };

            columns.push(
                DynamicColumnDefinition::new(
                    column.name.clone(),
                    value,
                    column_type_to_batch_sql_type(column_type),
                    behavior,
                    action,
                )
                .with_insert_default(insert_default),
            );
        }

        // Auto-injected metadata columns
        if let Some(seq_id) = row.columns.get(injected_columns::RINDEXER_SEQUENCE_ID) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                seq_id.clone(),
                BatchOperationSqlType::Numeric,
                BatchOperationColumnBehavior::Sequence,
                BatchOperationAction::Set,
            ));
        }
        if let Some(block) = row.columns.get(injected_columns::BLOCK_NUMBER) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_NUMBER.to_string(),
                block.clone(),
                BatchOperationSqlType::Bigint,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }
        if let Some(ts) = row.columns.get(injected_columns::BLOCK_TIMESTAMP) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_TIMESTAMP.to_string(),
                ts.clone(),
                BatchOperationSqlType::DateTime,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }
        if let Some(hash) = row.columns.get(injected_columns::TX_HASH) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::TX_HASH.to_string(),
                hash.clone(),
                BatchOperationSqlType::Custom("CHAR(66)"),
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }
        if let Some(hash) = row.columns.get(injected_columns::BLOCK_HASH) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_HASH.to_string(),
                hash.clone(),
                BatchOperationSqlType::Custom("CHAR(66)"),
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }
        if let Some(addr) = row.columns.get(injected_columns::CONTRACT_ADDRESS) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::CONTRACT_ADDRESS.to_string(),
                addr.clone(),
                BatchOperationSqlType::Address,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        batch_rows.push(columns);
    }

    let op_type = operation_type_to_batch_type(&operation.operation_type);
    // Extract short table name (after the schema prefix)
    let short_table_name = table_name.split('.').next_back().unwrap_or(table_name);
    let event_name = format!("Tables::{}", short_table_name);

    let journal = build_journal_inserts(table_name, operation, &fresh_rows, &batch_rows);
    execute_dynamic_batch_operation(
        PgWriteMode::Tx(tx),
        table_name,
        op_type,
        batch_rows,
        &event_name,
        sql_where,
    )
    .await?;

    journal_non_reversible_ops_in_tx(tx, table_name, journal).await?;

    let op_label = match operation.operation_type {
        OperationType::Upsert => "UPSERT",
        OperationType::Insert => "INSERT",
        OperationType::Update => "UPDATE",
        OperationType::Delete => "DELETE",
    };

    info!("Tables::{} - {} - {} rows", short_table_name, op_label, rows.len());

    Ok(())
}

/// Executes a ClickHouse operation for tables using the batch operations infrastructure.
#[cfg(feature = "clickhouse")]
async fn execute_clickhouse_operation(
    clickhouse: &ClickhouseClient,
    table_name: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }

    let mut batch_rows: Vec<Vec<DynamicColumnDefinition>> = Vec::with_capacity(rows.len());

    // For Insert operations, don't use Distinct behavior (no deduplication)
    let is_insert = operation.operation_type == OperationType::Insert;

    for row in rows {
        let mut columns: Vec<DynamicColumnDefinition> = Vec::new();

        if !table_def.cross_chain {
            // For Insert, network is just a normal column (no dedup)
            let network_behavior = if is_insert {
                BatchOperationColumnBehavior::Normal
            } else {
                BatchOperationColumnBehavior::Distinct
            };
            columns.push(DynamicColumnDefinition::new(
                "network".to_string(),
                EthereumSqlTypeWrapper::String(row.network.clone()),
                BatchOperationSqlType::Varchar,
                network_behavior,
                BatchOperationAction::Where,
            ));
        }

        for column in &table_def.columns {
            let column_type = column.resolved_type();
            let value = if let Some(v) = row.columns.get(&column.name) {
                v.clone()
            } else if let Some(default) = &column.default {
                literal_to_wrapper(default, column_type)
            } else {
                // No value and no default - use NULL
                // This handles cases like failed view calls where we don't have a value
                EthereumSqlTypeWrapper::Null
            };

            // Determine behavior - primary key columns come from where clauses
            // For Insert, no columns should be Distinct (no deduplication)
            let is_pk = table_def.is_primary_key_column(&column.name);
            let behavior = if is_insert {
                BatchOperationColumnBehavior::Normal
            } else if is_pk {
                BatchOperationColumnBehavior::Distinct
            } else {
                BatchOperationColumnBehavior::Normal
            };

            let action = if is_pk && !is_insert {
                BatchOperationAction::Where
            } else if let Some(set_col) = operation.set.iter().find(|s| s.column == column.name) {
                set_action_to_batch_action(&set_col.action)
            } else {
                BatchOperationAction::Nothing
            };

            columns.push(DynamicColumnDefinition::new(
                column.name.clone(),
                value,
                column_type_to_batch_sql_type(column_type),
                behavior,
                action,
            ));
        }

        // Add auto-injected metadata columns

        // rindexer_sequence_id - used for ordering
        if let Some(seq_id) = row.columns.get(injected_columns::RINDEXER_SEQUENCE_ID) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                seq_id.clone(),
                BatchOperationSqlType::Numeric,
                BatchOperationColumnBehavior::Sequence,
                BatchOperationAction::Set,
            ));
        }

        // last_updated_block
        if let Some(block) = row.columns.get(injected_columns::BLOCK_NUMBER) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_NUMBER.to_string(),
                block.clone(),
                BatchOperationSqlType::Bigint,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        // last_updated_at
        if let Some(ts) = row.columns.get(injected_columns::BLOCK_TIMESTAMP) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_TIMESTAMP.to_string(),
                ts.clone(),
                BatchOperationSqlType::DateTime,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        // tx_hash
        if let Some(hash) = row.columns.get(injected_columns::TX_HASH) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::TX_HASH.to_string(),
                hash.clone(),
                BatchOperationSqlType::Custom("CHAR(66)"),
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        // block_hash
        if let Some(hash) = row.columns.get(injected_columns::BLOCK_HASH) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::BLOCK_HASH.to_string(),
                hash.clone(),
                BatchOperationSqlType::Custom("CHAR(66)"),
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        // contract_address
        if let Some(addr) = row.columns.get(injected_columns::CONTRACT_ADDRESS) {
            columns.push(DynamicColumnDefinition::new(
                injected_columns::CONTRACT_ADDRESS.to_string(),
                addr.clone(),
                BatchOperationSqlType::Address,
                BatchOperationColumnBehavior::Normal,
                BatchOperationAction::Set,
            ));
        }

        batch_rows.push(columns);
    }

    let op_type = operation_type_to_batch_type(&operation.operation_type);
    // Extract short table name (after the schema prefix)
    let short_table_name = table_name.split('.').next_back().unwrap_or(table_name);
    let event_name = format!("Tables::{}", short_table_name);

    execute_clickhouse_dynamic_batch_operation(
        clickhouse,
        table_name,
        op_type,
        batch_rows,
        &event_name,
    )
    .await?;

    let op_label = match operation.operation_type {
        OperationType::Upsert => "UPSERT",
        OperationType::Insert => "INSERT",
        OperationType::Update => "UPDATE",
        OperationType::Delete => "DELETE",
    };

    info!("Tables::{} - {} - {} rows", short_table_name, op_label, rows.len());

    Ok(())
}

// =============================================================================
// Public helper functions for cron scheduler
// =============================================================================

/// Internal PostgreSQL operation execution - used by cron scheduler.
/// This is a public wrapper around `execute_postgres_operation`.
#[cfg(feature = "postgres")]
pub async fn execute_postgres_operation_internal(
    postgres: &PostgresClient,
    table_name: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
    sql_where: Option<&str>,
) -> Result<(), String> {
    // Cron operations run outside event callbacks and always commit on their own.
    execute_postgres_operation(
        PgWriteMode::Eager(postgres),
        table_name,
        table_def,
        operation,
        rows,
        sql_where,
        0,
    )
    .await
}

/// Internal ClickHouse operation execution - used by cron scheduler.
/// This is a public wrapper around `execute_clickhouse_operation`.
#[cfg(feature = "clickhouse")]
pub async fn execute_clickhouse_operation_internal(
    clickhouse: &ClickhouseClient,
    table_name: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
) -> Result<(), String> {
    execute_clickhouse_operation(clickhouse, table_name, table_def, operation, rows).await
}

/// Execute a view call for cron operations (no event data available).
///
/// This function parses and executes view calls like `$call($contract, "balanceOf(address)", "0x...")`.
/// It's similar to `execute_view_call` but uses contract_address instead of event data.
pub async fn execute_view_call_for_cron(
    value_ref: &str,
    tx_metadata: &TxMetadata,
    contract_address: &Address,
    column_type: &ColumnType,
    provider: &dyn ChainProvider,
    network: &str,
) -> Option<EthereumSqlTypeWrapper> {
    // Parse the view call
    let view_call = parse_view_call(value_ref)?;

    // Execute the view call with empty log_params (cron has no event data)
    // We need to modify arg resolution to handle $contract and other cron-specific values
    let result = execute_view_call_for_cron_internal(
        &view_call,
        tx_metadata,
        contract_address,
        provider,
        network,
    )
    .await?;

    Some(dyn_sol_value_to_wrapper(&result, column_type))
}

/// Internal function to execute a view call for cron operations.
/// Note: Does NOT check is_running() - individual calls should complete
/// to avoid partial data. Shutdown is handled at higher levels.
async fn execute_view_call_for_cron_internal(
    view_call: &ViewCall,
    tx_metadata: &TxMetadata,
    contract_address: &Address,
    provider: &dyn ChainProvider,
    network: &str,
) -> Option<DynSolValue> {
    use alloy::primitives::keccak256;

    // Resolve contract address
    let resolved_address: Address = if view_call.contract_address.starts_with('$') {
        let field_name = &view_call.contract_address[1..];
        match field_name {
            "contract" | "rindexer_contract_address" => *contract_address,
            _ => {
                warn!("Unknown contract reference in cron view call: {}", field_name);
                return None;
            }
        }
    } else {
        view_call.contract_address.parse().ok()?
    };

    // Parse function signature to get types
    let (func_name, param_types) = parse_function_signature(&view_call.function_sig)?;

    // Build function selector (first 4 bytes of keccak256 of signature)
    let selector = &keccak256(view_call.function_sig.as_bytes())[..4];

    // Encode arguments (for cron, we only support literals and $contract)
    let mut encoded_args = Vec::new();
    for (i, arg_str) in view_call.args.iter().enumerate() {
        let param_type = param_types.get(i)?;
        let value = resolve_cron_arg_value(arg_str.trim(), contract_address, param_type)?;
        encoded_args.push(value);
    }

    // Build calldata: selector + encoded args
    let calldata = if encoded_args.is_empty() {
        Bytes::copy_from_slice(selector)
    } else {
        let encoded = DynSolValue::Tuple(encoded_args).abi_encode_params();
        let mut data = selector.to_vec();
        data.extend(encoded);
        Bytes::from(data)
    };

    // Check cache first
    let cache_key =
        (network.to_string(), resolved_address, calldata.clone(), tx_metadata.block_number);
    {
        let cache = VIEW_CALL_CACHE.read().await;
        if let Some(cached) = cache.get(&cache_key) {
            debug!("View call cache hit for {}::{}", resolved_address, func_name);
            return apply_accessor_if_present(cached.clone(), view_call);
        }
    }

    // Acquire semaphore permit to limit concurrent RPC calls
    let semaphore = VIEW_CALL_SEMAPHORE.read().await.clone();
    let _permit = semaphore.acquire().await.ok()?;

    // Double-check cache after acquiring permit
    {
        let cache = VIEW_CALL_CACHE.read().await;
        if let Some(cached) = cache.get(&cache_key) {
            return apply_accessor_if_present(cached.clone(), view_call);
        }
    }

    // Execute the call
    let result_bytes: String =
        match provider.eth_call(resolved_address, calldata.clone(), tx_metadata.block_number).await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("View call failed for {}::{}: {}", resolved_address, func_name, e);
                return None;
            }
        };

    // Decode the result
    let result_bytes = hex::decode(result_bytes.trim_start_matches("0x")).ok()?;

    // Determine return type - use explicit return_fields if provided, otherwise auto-detect
    let decoded = if !view_call.return_fields.is_empty() {
        let return_type = build_return_type_from_fields(&view_call.return_fields);
        match return_type.abi_decode(&result_bytes) {
            Ok(decoded) => decoded,
            Err(_) => {
                // Fallback for string type: some tokens (MKR) return bytes32 for symbol()/name()
                // Try to decode as bytes32 and convert to string
                if result_bytes.len() == 32 {
                    let s = try_bytes32_as_string(&result_bytes)?;
                    DynSolValue::String(s)
                } else {
                    return None;
                }
            }
        }
    } else {
        // Auto-detect the return type from the raw bytes
        try_decode_return_value(&result_bytes)?
    };

    // Cache the result
    {
        let mut cache = VIEW_CALL_CACHE.write().await;
        cache.insert(cache_key, decoded.clone());
    }

    // Evict old entries if cache is getting large (skip during shutdown)
    if is_running() {
        evict_old_view_call_cache_entries().await;
    }

    apply_accessor_if_present(decoded, view_call)
}

/// Resolves an argument value for cron operations (no event data).
/// Only supports literals and $contract.
fn resolve_cron_arg_value(
    arg_str: &str,
    contract_address: &Address,
    expected_type: &DynSolType,
) -> Option<DynSolValue> {
    if let Some(field_name) = arg_str.strip_prefix('$') {
        return match field_name {
            "contract" | "rindexer_contract_address" => {
                Some(DynSolValue::Address(*contract_address))
            }
            _ => {
                warn!("Unknown cron argument reference: {}", arg_str);
                None
            }
        };
    }

    // Parse literal value
    parse_literal_to_dyn_sol_value(arg_str, expected_type)
}

/// Parse a literal value to a DynSolValue based on expected type.
fn parse_literal_to_dyn_sol_value(value: &str, expected_type: &DynSolType) -> Option<DynSolValue> {
    match expected_type {
        DynSolType::Address => {
            let addr: Address = value.trim_matches('"').parse().ok()?;
            Some(DynSolValue::Address(addr))
        }
        DynSolType::Uint(bits) => {
            let num: U256 = value.parse().ok()?;
            Some(DynSolValue::Uint(num, *bits))
        }
        DynSolType::Int(bits) => {
            let num: alloy::primitives::I256 = value.parse().ok()?;
            Some(DynSolValue::Int(num, *bits))
        }
        DynSolType::Bool => {
            let b: bool = value.parse().ok()?;
            Some(DynSolValue::Bool(b))
        }
        DynSolType::String => Some(DynSolValue::String(value.trim_matches('"').to_string())),
        DynSolType::Bytes => {
            let bytes = hex::decode(value.trim_start_matches("0x")).ok()?;
            Some(DynSolValue::Bytes(bytes))
        }
        DynSolType::FixedBytes(size) => {
            let bytes = hex::decode(value.trim_start_matches("0x")).ok()?;
            if bytes.len() != *size {
                return None;
            }
            Some(DynSolValue::FixedBytes(alloy::primitives::FixedBytes::from_slice(&bytes), *size))
        }
        _ => None,
    }
}

/// Parse a literal value for a column type.
/// This is used by the cron scheduler to convert literal values to EthereumSqlTypeWrapper.
pub fn parse_literal_value_for_column(
    value: &str,
    column_type: &ColumnType,
) -> Option<EthereumSqlTypeWrapper> {
    Some(literal_to_wrapper(value, column_type))
}

/// Extract block_number, tx_index, log_index from a table row.
fn extract_row_metadata(row: &TableRowData) -> Option<(u64, u64, u64)> {
    use crate::manifest::contract::injected_columns;

    let block_number = match row.columns.get(injected_columns::BLOCK_NUMBER) {
        Some(EthereumSqlTypeWrapper::U64BigInt(n)) => *n,
        _ => return None,
    };
    // `rindexer_sequence_id` also holds the position of the event in its block
    let position = match row.columns.get(injected_columns::RINDEXER_SEQUENCE_ID) {
        Some(EthereumSqlTypeWrapper::U128(id)) => {
            id.saturating_sub(compute_sequence_id(block_number, 0, 0)) as u64
        }
        _ => 0,
    };
    Some((block_number, position / 100_000, position % 100_000))
}

/// Build where_key string and collect journal value rows for non-reversible operations.
/// Returns a list of SQL VALUES tuples ready to be joined into a batch INSERT.
#[cfg(feature = "clickhouse")]
fn collect_journal_values(
    derived_table: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
) -> Vec<String> {
    let non_reversible: Vec<&SetColumn> =
        operation.set.iter().filter(|sc| sc.action.reverse().is_none()).collect();

    if non_reversible.is_empty() || rows.is_empty() {
        return vec![];
    }

    let mut where_keys: Vec<&String> = operation.where_clause.keys().collect();
    where_keys.sort(); // deterministic ordering for where_key string matching during recalculation
    let mut value_tuples: Vec<String> = Vec::new();

    for row in rows {
        let Some((block_number, tx_index, log_index)) = extract_row_metadata(row) else {
            continue;
        };

        let mut where_clauses: Vec<String> = Vec::new();
        for col in &where_keys {
            if let Some(v) = row.columns.get(col.as_str()) {
                where_clauses.push(format!("{}={}", col, format_wrapper_for_sql(v)));
            }
        }
        if table_def.is_single_row() {
            where_clauses.push(format!("{}=1", injected_columns::RINDEXER_ID));
        }
        if where_clauses.is_empty() {
            continue;
        }
        let where_key_str = where_clauses.join(",").replace('\'', "\\'");

        for sc in &non_reversible {
            let value_str = match row.columns.get(sc.column.as_str()) {
                Some(v) => format_wrapper_for_sql(v),
                None => continue,
            };

            value_tuples.push(format!(
                "('{derived_table}', '{network}', '{where_key}', '{column}', {value}, {block}, {tx_idx}, {log_idx})",
                derived_table = derived_table,
                network = row.network,
                where_key = where_key_str,
                column = sc.column,
                value = value_str,
                block = block_number,
                tx_idx = tx_index,
                log_idx = log_index,
            ));
        }
    }

    value_tuples
}

/// Builds the Postgres `rindexer_internal.derived_op_log` INSERTs for non-reversible
/// (Set/Max/Min) operations, with their parameters.
///
/// `written` holds the columns of each row as the table write binds them: with the same
/// values and types, Postgres prints them here as it prints the columns of the table.
#[cfg(feature = "postgres")]
fn build_journal_inserts(
    derived_table: &str,
    operation: &TableOperation,
    rows: &[TableRowData],
    written: &[Vec<DynamicColumnDefinition>],
) -> Vec<(String, Vec<EthereumSqlTypeWrapper>)> {
    let non_reversible: Vec<&SetColumn> =
        operation.set.iter().filter(|sc| sc.action.reverse().is_none()).collect();
    let is_journaled =
        |column: &DynamicColumnDefinition| non_reversible.iter().any(|sc| sc.column == column.name);
    let is_restorable =
        matches!(operation.operation_type, OperationType::Upsert | OperationType::Update);
    if !is_restorable || !written.first().is_some_and(|columns| columns.iter().any(is_journaled)) {
        return vec![];
    }

    // Postgres accepts 32767 parameters, and the table write binds more of them for each row
    let max_rows = (32767 / written[0].len()).max(1);
    rows.chunks(max_rows)
        .zip(written.chunks(max_rows))
        .map(|(rows, written)| {
            let mut params: Vec<EthereumSqlTypeWrapper> = Vec::new();
            let mut tuples: Vec<String> = Vec::new();
            for (row, columns) in rows.iter().zip(written) {
                let Some((block, tx_index, log_index)) = extract_row_metadata(row) else {
                    continue;
                };
                let mut bind = |column: &DynamicColumnDefinition| {
                    params.push(column.value.clone());
                    format!("${}::{}", params.len(), column.sql_type.as_str())
                };

                let mut keys: Vec<_> = columns
                    .iter()
                    .filter(|column| {
                        // The key of a single-row table is a column that rindexer adds
                        operation.where_clause.contains_key(&column.name)
                            || column.name == injected_columns::RINDEXER_ID
                    })
                    .map(|column| (column.name.as_str(), bind(column), column.sql_type.as_str()))
                    .collect();
                keys.sort(); // the reorg rebuilds the key in the same order
                let where_key = journal_where_key(&keys);

                for column in columns.iter().filter(|column| is_journaled(column)) {
                    let value = bind(column);
                    let (value, value_text) = if is_numeric_pg_type(column.sql_type.as_str()) {
                        (value, "NULL".to_string())
                    } else {
                        ("NULL".to_string(), format!("{value}::TEXT"))
                    };
                    tuples.push(format!(
                        "('{derived_table}', '{network}', {where_key}, '{column}', {value}, \
                         {value_text}, {block}, {tx_index}, {log_index})",
                        network = row.network,
                        column = column.name,
                    ));
                }
            }
            let sql = format!(
                "INSERT INTO rindexer_internal.derived_op_log \
                 (derived_table, network, where_key, column_name, value, value_text, \
                 block_number, tx_index, log_index) VALUES {}",
                tuples.join(", ")
            );
            (sql, params)
        })
        .filter(|(_, params)| !params.is_empty())
        .collect()
}

/// Journals non-reversible operations inside the caller's transaction, under a SQL savepoint.
///
/// Only the INSERT is best-effort: on failure it is logged with the eager path's text and
/// rolled back to the savepoint so the batch continues. An error from `SAVEPOINT`,
/// `ROLLBACK TO` or `RELEASE` propagates because the transaction is unusable after it.
/// Separate round trips on purpose: in one simple-query string a failing INSERT would
/// stop before `RELEASE` and leave the transaction aborted. One savepoint per operation,
/// released on both paths: `ROLLBACK TO` keeps the savepoint defined, and a stale one
/// would nest the next operation's `SAVEPOINT` one subtransaction deeper.
#[cfg(feature = "postgres")]
async fn journal_non_reversible_ops_in_tx(
    tx: &PgTransaction<'_>,
    derived_table: &str,
    inserts: Vec<(String, Vec<EthereumSqlTypeWrapper>)>,
) -> Result<(), String> {
    if inserts.is_empty() {
        return Ok(());
    }

    tx.batch_execute("SAVEPOINT rindexer_journal").await.map_err(|e| pg_error_to_string(&e))?;
    for (sql, params) in &inserts {
        let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
            params.iter().map(|param| param as _).collect();
        if let Err(e) = tx.execute(sql.as_str(), &params).await {
            tracing::error!(
                table = %derived_table,
                "Failed to journal non-reversible ops: {:?}", e
            );
            tx.batch_execute("ROLLBACK TO SAVEPOINT rindexer_journal")
                .await
                .map_err(|e| pg_error_to_string(&e))?;
            break;
        }
    }
    tx.batch_execute("RELEASE SAVEPOINT rindexer_journal").await.map_err(|e| pg_error_to_string(&e))
}

/// Journal non-reversible (Set/Max/Min) operations to ClickHouse `rindexer_internal.derived_op_log`.
/// Batches all rows into a single INSERT statement.
#[cfg(feature = "clickhouse")]
async fn journal_non_reversible_ops_clickhouse(
    clickhouse: &ClickhouseClient,
    derived_table: &str,
    table_def: &Table,
    operation: &TableOperation,
    rows: &[TableRowData],
) {
    let values = collect_journal_values(derived_table, table_def, operation, rows);
    if values.is_empty() {
        return;
    }

    let sql = format!(
        "INSERT INTO rindexer_internal.derived_op_log \
         (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
         VALUES {}",
        values.join(", ")
    );

    if let Err(e) = clickhouse.execute(&sql).await {
        tracing::error!(
            table = %derived_table,
            "ClickHouse: failed to journal non-reversible ops: {:?}", e
        );
    }
}

/// Format an EthereumSqlTypeWrapper as a SQL literal for WHERE clauses.
#[cfg(feature = "clickhouse")]
fn format_wrapper_for_sql(w: &EthereumSqlTypeWrapper) -> String {
    match w {
        EthereumSqlTypeWrapper::String(s) => format!("'{}'", s.replace('\'', "''")),
        EthereumSqlTypeWrapper::Address(a) => format!("'{:#x}'", a),
        EthereumSqlTypeWrapper::Bool(b) => format!("{}", b),
        EthereumSqlTypeWrapper::U8(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U16(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U32(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U64(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U64BigInt(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U128(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U256(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I8(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I16(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I32(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I64(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I128(n) => format!("{}", n),
        EthereumSqlTypeWrapper::I256(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U64Nullable(n) => format!("{}", n),
        EthereumSqlTypeWrapper::U256Numeric(n) | EthereumSqlTypeWrapper::U256Nullable(n) => {
            format!("{}", n)
        }
        EthereumSqlTypeWrapper::U256NumericNullable(n) => match n {
            Some(n) => format!("{}", n),
            None => "NULL".to_string(),
        },
        EthereumSqlTypeWrapper::I256Numeric(n) | EthereumSqlTypeWrapper::I256Nullable(n) => {
            format!("{}", n)
        }
        EthereumSqlTypeWrapper::Bytes(b) => format!("'\\x{}'", hex::encode(b)),
        // Fallback: use Debug formatting (safe for SQL numerics)
        other => format!("'{:?}'", other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "clickhouse")]
    #[test]
    fn format_wrapper_for_sql_renders_numeric_wrappers_as_numbers() {
        let negative = I256::try_from(-568538358510333668745i128).unwrap();
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::I256Numeric(negative)),
            "-568538358510333668745"
        );
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::I256Nullable(negative)),
            "-568538358510333668745"
        );
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::U256Numeric(U256::from(42u64))),
            "42"
        );
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::U256Nullable(U256::from(42u64))),
            "42"
        );
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::U256NumericNullable(Some(U256::from(
                42u64
            )))),
            "42"
        );
        assert_eq!(
            format_wrapper_for_sql(&EthereumSqlTypeWrapper::U256NumericNullable(None)),
            "NULL"
        );
        assert_eq!(format_wrapper_for_sql(&EthereumSqlTypeWrapper::U64Nullable(7)), "7");
    }

    #[test]
    fn test_evaluate_filter_equals() {
        let params = vec![LogParam::new("from".to_string(), DynSolValue::Address(Address::ZERO))];

        assert!(evaluate_filter(
            "from == 0x0000000000000000000000000000000000000000",
            &params,
            None
        ));
        assert!(!evaluate_filter(
            "from == 0x1111111111111111111111111111111111111111",
            &params,
            None
        ));
    }

    #[test]
    fn test_evaluate_filter_not_equals() {
        let params = vec![LogParam::new("to".to_string(), DynSolValue::Address(Address::ZERO))];

        assert!(!evaluate_filter(
            "to != 0x0000000000000000000000000000000000000000",
            &params,
            None
        ));
        assert!(evaluate_filter("to != 0x1111111111111111111111111111111111111111", &params, None));
    }

    #[test]
    fn test_evaluate_filter_complex() {
        let params = vec![
            LogParam::new("from".to_string(), DynSolValue::Address(Address::ZERO)),
            LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1000u64), 256)),
        ];

        // Complex AND expression
        assert!(evaluate_filter(
            "from == 0x0000000000000000000000000000000000000000 && value > 500",
            &params,
            None
        ));
        assert!(!evaluate_filter(
            "from == 0x0000000000000000000000000000000000000000 && value > 2000",
            &params,
            None
        ));

        // Complex OR expression
        assert!(evaluate_filter(
            "from != 0x0000000000000000000000000000000000000000 || value > 500",
            &params,
            None
        ));
    }

    // =========================================================================
    // Tests for fixes #4/#5: rindexer metadata in filter evaluation
    // =========================================================================

    #[test]
    fn test_evaluate_filter_with_metadata_block_number() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(100u64), 256))];
        let meta = TxMetadata {
            block_number: 80114147,
            block_timestamp: Some(U256::from(1700000000u64)),
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(5u64),
            tx_index: 3,
        };

        // Block number filter should work with metadata
        assert!(evaluate_filter("rindexer_block_number > 80114146", &params, Some(&meta)));
        assert!(!evaluate_filter("rindexer_block_number > 90000000", &params, Some(&meta)));
    }

    #[test]
    fn test_evaluate_filter_with_metadata_log_index() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(100u64), 256))];
        let meta = TxMetadata {
            block_number: 100,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(5u64),
            tx_index: 3,
        };

        assert!(evaluate_filter("rindexer_log_index == 5", &params, Some(&meta)));
        assert!(evaluate_filter("rindexer_tx_index == 3", &params, Some(&meta)));
    }

    #[test]
    fn test_evaluate_filter_metadata_combined_with_event_fields() {
        let params = vec![LogParam::new(
            "stakeholder".to_string(),
            DynSolValue::Address(alloy::primitives::address!(
                "0000000000000000000000000000000000000001"
            )),
        )];
        let meta = TxMetadata {
            block_number: 80114147,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // Combined: event field + metadata
        assert!(evaluate_filter(
            "stakeholder != 0x0000000000000000000000000000000000000000 && rindexer_block_number > 80114146",
            &params,
            Some(&meta)
        ));
    }

    #[test]
    fn test_evaluate_filter_without_metadata_still_works() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(100u64), 256))];
        // Without metadata, rindexer_* fields won't be found — filter should return false
        assert!(!evaluate_filter("rindexer_block_number > 0", &params, None));
        // But event-field-only filters still work
        assert!(evaluate_filter("value > 50", &params, None));
    }

    // =========================================================================
    // Tests for fix #2: is_arithmetic_expression
    // =========================================================================

    #[test]
    fn test_is_arithmetic_expression_basic() {
        assert!(is_arithmetic_expression("$amount / 1000000"));
        assert!(is_arithmetic_expression("$a * $b"));
        assert!(is_arithmetic_expression("$x + $y"));
        assert!(is_arithmetic_expression("$price ^ 2"));
        assert!(!is_arithmetic_expression("$fieldName"));
        assert!(!is_arithmetic_expression("TRADE"));
        assert!(!is_arithmetic_expression("$if($x == 0, a, b)"));
    }

    #[test]
    fn test_is_string_template() {
        // Pure field references - NOT templates
        assert!(!is_string_template("$from"));
        assert!(!is_string_template("$data.amount"));
        assert!(!is_string_template("$ids[0]"));
        assert!(!is_string_template("$transfers[0].value"));
        assert!(!is_string_template("global")); // No $ at all

        // String templates - ARE templates
        assert!(is_string_template("$from-$to"));
        assert!(is_string_template("Pool: $token0/$token1"));
        assert!(is_string_template("Transfer from $from"));
        assert!(is_string_template("Value: $value"));
        assert!(is_string_template("$from to $to"));
    }

    #[test]
    fn test_expand_string_template() {
        let params = vec![
            LogParam::new(
                "from".to_string(),
                DynSolValue::Address("0x1111111111111111111111111111111111111111".parse().unwrap()),
            ),
            LogParam::new(
                "to".to_string(),
                DynSolValue::Address("0x2222222222222222222222222222222222222222".parse().unwrap()),
            ),
            LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1000u64), 256)),
        ];

        let tx_metadata = TxMetadata {
            block_number: 12345,
            block_timestamp: Some(U256::from(1700000000u64)),
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // Simple concatenation
        let result = expand_string_template("$from-$to", &params, &tx_metadata).unwrap();
        assert_eq!(
            result,
            "0x1111111111111111111111111111111111111111-0x2222222222222222222222222222222222222222"
        );

        // With prefix text
        let result = expand_string_template("Transfer: $value", &params, &tx_metadata).unwrap();
        assert_eq!(result, "Transfer: 1000");

        // Multiple fields with separators
        let result = expand_string_template("$from -> $to: $value", &params, &tx_metadata).unwrap();
        assert_eq!(
            result,
            "0x1111111111111111111111111111111111111111 -> 0x2222222222222222222222222222222222222222: 1000"
        );

        // With tx metadata (uses rindexer_ prefix)
        let result =
            expand_string_template("Block $rindexer_block_number", &params, &tx_metadata).unwrap();
        assert_eq!(result, "Block 12345");

        // Non-existent field returns None
        let result = expand_string_template("$nonexistent", &params, &tx_metadata);
        assert!(result.is_none());
    }

    #[test]
    fn test_resolve_field_path_post_array_access() {
        use alloy::json_abi::Param;

        // Create an array of transfer structs: [{from, to, amount}, {from, to, amount}]
        let transfer1 = DynSolValue::Tuple(vec![
            DynSolValue::Address("0x1111111111111111111111111111111111111111".parse().unwrap()),
            DynSolValue::Address("0x2222222222222222222222222222222222222222".parse().unwrap()),
            DynSolValue::Uint(U256::from(100u64), 256),
        ]);
        let transfer2 = DynSolValue::Tuple(vec![
            DynSolValue::Address("0x3333333333333333333333333333333333333333".parse().unwrap()),
            DynSolValue::Address("0x4444444444444444444444444444444444444444".parse().unwrap()),
            DynSolValue::Uint(U256::from(200u64), 256),
        ]);

        // Create the array
        let transfers_array = DynSolValue::Array(vec![transfer1, transfer2]);

        // Create ABI components describing the struct fields
        let components = vec![
            Param {
                name: "from".to_string(),
                ty: "address".to_string(),
                internal_type: None,
                components: vec![],
            },
            Param {
                name: "to".to_string(),
                ty: "address".to_string(),
                internal_type: None,
                components: vec![],
            },
            Param {
                name: "amount".to_string(),
                ty: "uint256".to_string(),
                internal_type: None,
                components: vec![],
            },
        ];

        // Create LogParam with components
        let params =
            vec![LogParam { name: "transfers".to_string(), value: transfers_array, components }];

        // Test post-array field access: $transfers[0].amount
        let result = resolve_field_path("transfers[0].amount", &params);
        assert!(result.is_some());
        assert_eq!(result.unwrap(), DynSolValue::Uint(U256::from(100u64), 256));

        // Test post-array field access: $transfers[1].from
        let result = resolve_field_path("transfers[1].from", &params);
        assert!(result.is_some());
        assert_eq!(
            result.unwrap(),
            DynSolValue::Address("0x3333333333333333333333333333333333333333".parse().unwrap())
        );

        // Test post-array field access: $transfers[0].to
        let result = resolve_field_path("transfers[0].to", &params);
        assert!(result.is_some());
        assert_eq!(
            result.unwrap(),
            DynSolValue::Address("0x2222222222222222222222222222222222222222".parse().unwrap())
        );

        // Test numeric index still works: $transfers[1].1 (second field = to)
        let result = resolve_field_path("transfers[1].1", &params);
        assert!(result.is_some());
        assert_eq!(
            result.unwrap(),
            DynSolValue::Address("0x4444444444444444444444444444444444444444".parse().unwrap())
        );

        // Test non-existent field returns None
        let result = resolve_field_path("transfers[0].nonexistent", &params);
        assert!(result.is_none());

        // Test out of bounds returns None
        let result = resolve_field_path("transfers[5].amount", &params);
        assert!(result.is_none());
    }

    #[test]
    fn test_is_view_call() {
        // Valid view call expressions
        assert!(is_view_call("$call(0x1234, \"balanceOf(address)\", $holder)"));
        assert!(is_view_call("$call($contract_address, \"decimals()\")"));
        assert!(is_view_call("$call($token, \"totalSupply()\")"));

        // Not view calls
        assert!(!is_view_call("$from"));
        assert!(!is_view_call("$value"));
        assert!(!is_view_call("call(something)"));
        assert!(!is_view_call("$call("));
        assert!(!is_view_call("$call"));
    }

    /// Both loops below used to report a character index and then slice the
    /// string by it as though it were a byte offset. With any multi-byte
    /// character before the closing paren the slice was short - silently
    /// mis-parsing the expression - and it panicked outright
    /// ("byte index is not a char boundary") when the offset landed inside a
    /// character.
    #[test]
    fn multi_byte_view_call_parses_at_byte_offsets() {
        let vc = parse_view_call("$call($assét, \"decimals()\")").unwrap();
        assert_eq!(vc.contract_address, "$assét");
        assert_eq!(vc.function_sig, "decimals()");
        assert_eq!(vc.accessor, None);

        let vc = parse_view_call("$call($a🚀b, \"f()\")[0]").unwrap();
        assert_eq!(vc.contract_address, "$a🚀b");
        assert_eq!(vc.accessor, Some("[0]".to_string()));
    }

    #[test]
    fn multi_byte_nested_return_field_parses_at_byte_offsets() {
        let field = parse_single_return_field("(uint256 amoünt) data").unwrap();
        assert_eq!(field.name, "data");
        assert_eq!(field.type_str, "tuple");

        let field = parse_single_return_field("(uint256 a🚀b) data").unwrap();
        assert_eq!(field.name, "data");

        // ASCII must be untouched.
        let field = parse_single_return_field("(uint256 amount) data").unwrap();
        assert_eq!(field.name, "data");
    }

    #[test]
    fn test_parse_view_call() {
        // Simple call with no args
        let result = parse_view_call("$call(0x1234, \"decimals()\")");
        assert!(result.is_some());
        let vc = result.unwrap();
        assert_eq!(vc.contract_address, "0x1234");
        assert_eq!(vc.function_sig, "decimals()");
        assert!(vc.args.is_empty());

        // Call with one argument
        let result = parse_view_call("$call($contract_address, \"balanceOf(address)\", $holder)");
        assert!(result.is_some());
        let vc = result.unwrap();
        assert_eq!(vc.contract_address, "$contract_address");
        assert_eq!(vc.function_sig, "balanceOf(address)");
        assert_eq!(vc.args, vec!["$holder"]);

        // Call with multiple arguments
        let result =
            parse_view_call("$call(0xABCD, \"allowance(address,address)\", $owner, $spender)");
        assert!(result.is_some());
        let vc = result.unwrap();
        assert_eq!(vc.contract_address, "0xABCD");
        assert_eq!(vc.function_sig, "allowance(address,address)");
        assert_eq!(vc.args, vec!["$owner", "$spender"]);

        // Invalid - missing signature
        let result = parse_view_call("$call(0x1234)");
        assert!(result.is_none());
    }

    #[test]
    fn test_split_call_args() {
        // Simple arguments
        let result = split_call_args("a, b, c");
        assert_eq!(result, vec!["a", " b", " c"]);

        // Quoted strings
        let result = split_call_args("0x1234, \"balanceOf(address)\", $holder");
        assert_eq!(result, vec!["0x1234", " \"balanceOf(address)\"", " $holder"]);

        // Commas inside quotes
        let result = split_call_args("$addr, \"transfer(address,uint256)\", $to, $amount");
        assert_eq!(result, vec!["$addr", " \"transfer(address,uint256)\"", " $to", " $amount"]);

        // Nested parentheses
        let result = split_call_args("foo(1,2), bar");
        assert_eq!(result, vec!["foo(1,2)", " bar"]);
    }

    #[test]
    fn test_parse_function_signature() {
        // No params
        let result = parse_function_signature("decimals()");
        assert!(result.is_some());
        let (name, params) = result.unwrap();
        assert_eq!(name, "decimals");
        assert!(params.is_empty());

        // Single param
        let result = parse_function_signature("balanceOf(address)");
        assert!(result.is_some());
        let (name, params) = result.unwrap();
        assert_eq!(name, "balanceOf");
        assert_eq!(params.len(), 1);

        // Multiple params
        let result = parse_function_signature("transfer(address,uint256)");
        assert!(result.is_some());
        let (name, params) = result.unwrap();
        assert_eq!(name, "transfer");
        assert_eq!(params.len(), 2);

        // Invalid - no parens
        let result = parse_function_signature("invalid");
        assert!(result.is_none());
    }

    #[test]
    fn test_try_decode_return_value() {
        // Empty bytes returns None
        assert!(try_decode_return_value(&[]).is_none());

        // uint256 value (32 bytes, big-endian)
        let mut uint_bytes = [0u8; 32];
        uint_bytes[31] = 42; // value = 42
        let result = try_decode_return_value(&uint_bytes);
        assert!(result.is_some());
        if let Some(DynSolValue::Uint(val, 256)) = result {
            assert_eq!(val, U256::from(42));
        } else {
            panic!("Expected Uint(256)");
        }

        // ABI-encoded string "ETH"
        // Format: [offset=32][length=3]["ETH" + padding]
        let string_bytes = hex::decode(
            "0000000000000000000000000000000000000000000000000000000000000020\
             0000000000000000000000000000000000000000000000000000000000000003\
             4554480000000000000000000000000000000000000000000000000000000000",
        )
        .unwrap();
        let result = try_decode_return_value(&string_bytes);
        assert!(result.is_some());
        if let Some(DynSolValue::String(s)) = result {
            assert_eq!(s, "ETH");
        } else {
            panic!("Expected String");
        }
    }

    // =========================================================================
    // Tests for block_timestamp BlockClock cache fallback
    // =========================================================================

    /// When tx_metadata.block_timestamp is Some, $rindexer_block_timestamp resolves
    /// from metadata directly (no cache needed).
    #[test]
    fn test_block_timestamp_resolves_from_metadata_when_present() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 84988630,
            block_timestamp: Some(U256::from(1700000000u64)),
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // uint256 column type — should return epoch as U256Numeric
        let result = extract_value_from_event(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Uint256,
        );
        assert!(result.is_some(), "Should resolve from metadata");
        match result.unwrap() {
            EthereumSqlTypeWrapper::U256Numeric(val) => {
                assert_eq!(val, U256::from(1700000000u64));
            }
            other => panic!("Expected U256Numeric, got: {:?}", other),
        }

        // Timestamp column type — should return DateTime
        let result = extract_value_from_event(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Timestamp,
        );
        assert!(result.is_some(), "Should resolve as DateTime");
        match result.unwrap() {
            EthereumSqlTypeWrapper::DateTime(dt) => {
                assert_eq!(dt.timestamp(), 1700000000);
            }
            other => panic!("Expected DateTime, got: {:?}", other),
        }
    }

    /// Postgres reads a parameter as the type of its column, so another type fails or stores
    /// another number.
    #[cfg(feature = "postgres")]
    #[test]
    fn test_computed_numbers_have_the_type_of_their_column() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 20_000_000,
            block_timestamp: Some(U256::from(1700000000u64)),
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(3u64),
            tx_index: 5,
        };

        for value in [
            "$rindexer_block_number",
            "$rindexer_block_timestamp",
            "$rindexer_log_index",
            "$rindexer_tx_index",
            "$rindexer_block_timestamp + $value",
        ] {
            for column_type in [
                ColumnType::Uint32,
                ColumnType::Uint64,
                ColumnType::Int64,
                ColumnType::Uint256,
                ColumnType::Int256,
                ColumnType::String,
                ColumnType::Timestamp,
            ] {
                let wrapper =
                    extract_value_from_event(value, &params, &meta, &column_type).unwrap();
                assert_eq!(
                    wrapper.to_type(),
                    column_type_to_batch_sql_type(&column_type).to_pg_type(),
                    "{value} in a {column_type:?} column"
                );
            }
        }
    }

    /// These values were already stored correctly, so they must not change.
    #[test]
    fn test_computed_numbers_keep_their_stored_value() {
        let half = U256::from(1u64) << 254usize;
        // The first number that is negative when it is read as an int256
        let expected_sum = half + half;
        let params = vec![LogParam::new("value".to_string(), DynSolValue::Uint(half, 256))];
        let meta = TxMetadata {
            block_number: 20_000_000,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(3u64),
            tx_index: 5,
        };
        let extract = |value: &str, column_type: &ColumnType| {
            extract_value_from_event(value, &params, &meta, column_type).unwrap()
        };

        for column_type in [ColumnType::Int128, ColumnType::Int256] {
            let sum = extract("$value + $value", &column_type);
            assert!(
                matches!(sum, EthereumSqlTypeWrapper::U256Numeric(sum) if sum == expected_sum),
                "2^255 in a {column_type:?} column: {sum:?}"
            );
        }

        for column_type in [ColumnType::Bytes, ColumnType::Bytes32] {
            let block = extract("$rindexer_block_number", &column_type);
            let index = extract("$rindexer_tx_index", &column_type);
            assert!(
                matches!(block, EthereumSqlTypeWrapper::U64BigInt(20_000_000)),
                "block number in a {column_type:?} column: {block:?}"
            );
            assert!(
                matches!(index, EthereumSqlTypeWrapper::U64BigInt(5)),
                "tx index in a {column_type:?} column: {index:?}"
            );
        }
    }

    /// When tx_metadata.block_timestamp is None (RPC didn't include blockTimestamp
    /// in eth_getLogs), the sync extraction returns None. The async path should
    /// fall back to BlockClock cache — tested separately via tokio runtime.
    #[test]
    fn test_block_timestamp_returns_none_when_metadata_missing_sync() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 84988630,
            block_timestamp: None, // RPC didn't include blockTimestamp
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        let result = extract_value_from_event(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Uint256,
        );
        assert!(result.is_none(), "Sync path should return None when metadata missing");
    }

    /// Async extraction falls back to BlockClock cache when tx_metadata.block_timestamp
    /// is None. This is the fix for the PayoutRedemption NULL block_timestamp bug.
    #[tokio::test]
    async fn test_block_timestamp_async_falls_back_to_cache() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 99999999, // Unique block to avoid cache collision
            block_timestamp: None,  // Simulate missing timestamp from RPC
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // Pre-populate the BlockClock cache (simulating prefetch_block_timestamps)
        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.insert(("polygon".to_string(), 99999999), 1700000042);
        }

        let constants = Constants::default();
        let result = extract_value_from_event_async(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Uint256,
            None,
            "polygon",
            &constants,
        )
        .await;

        assert!(result.is_some(), "Async path should resolve from BlockClock cache");
        match result.unwrap() {
            EthereumSqlTypeWrapper::U256Numeric(val) => {
                assert_eq!(val, U256::from(1700000042u64));
            }
            other => panic!("Expected U256Numeric from cache fallback, got: {:?}", other),
        }

        // Clean up cache entry
        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.remove(&("polygon".to_string(), 99999999));
        }
    }

    /// Async extraction with Timestamp column type returns DateTime from cache.
    #[tokio::test]
    async fn test_block_timestamp_async_cache_returns_datetime() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 99999998,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.insert(("polygon".to_string(), 99999998), 1700000000);
        }

        let constants = Constants::default();
        let result = extract_value_from_event_async(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Timestamp,
            None,
            "polygon",
            &constants,
        )
        .await;

        assert!(result.is_some(), "Should return DateTime from cache");
        match result.unwrap() {
            EthereumSqlTypeWrapper::DateTime(dt) => {
                assert_eq!(dt.timestamp(), 1700000000);
            }
            other => panic!("Expected DateTime from cache, got: {:?}", other),
        }

        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.remove(&("polygon".to_string(), 99999998));
        }
    }

    /// When both metadata and cache miss, async extraction returns None (same as
    /// sync) but we emit a warning (tested by observing return value only).
    #[tokio::test]
    async fn test_block_timestamp_async_returns_none_on_total_miss() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 88888888, // Not in cache
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        let constants = Constants::default();
        let result = extract_value_from_event_async(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Uint256,
            None,
            "polygon",
            &constants,
        )
        .await;

        assert!(result.is_none(), "Should return None when both metadata and cache miss");
    }

    #[tokio::test]
    async fn test_hydrate_block_timestamps_populates_missing_metadata() {
        let block_number = 88_888_889;
        let metadata = TxMetadata {
            block_number,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::ZERO,
            tx_index: 0,
        };
        let events = vec![(Vec::new(), "polygon".to_string(), metadata)];

        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.insert(("polygon".to_string(), block_number), 1_700_000_042);
        }

        let hydrated = hydrate_block_timestamps(&events).await.unwrap();

        assert_eq!(hydrated[0].2.block_timestamp, Some(U256::from(1_700_000_042u64)));

        let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
        cache.remove(&("polygon".to_string(), block_number));
    }

    #[tokio::test]
    async fn test_hydrate_block_timestamps_fails_on_total_miss() {
        let block_number = 88_888_890;
        let metadata = TxMetadata {
            block_number,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::ZERO,
            tx_index: 0,
        };
        let events = vec![(Vec::new(), "polygon".to_string(), metadata)];

        let error = hydrate_block_timestamps(&events).await.unwrap_err();

        assert!(error.contains("block_timestamp unavailable"));
        assert!(error.contains("88888890"));
        assert!(error.contains("polygon"));
    }

    #[test]
    fn test_timestamp_dependency_detection_supports_aliases_and_conditions() {
        let alias_operation = TableOperation {
            operation_type: OperationType::Insert,
            where_clause: HashMap::new(),
            if_condition: None,
            filter: None,
            set: vec![SetColumn {
                column: "observed_at".to_string(),
                action: SetAction::Set,
                value: Some("$rindexer_block_timestamp".to_string()),
            }],
        };
        assert!(operation_needs_block_timestamp(&alias_operation));

        let condition_operation = TableOperation {
            operation_type: OperationType::Delete,
            where_clause: HashMap::new(),
            if_condition: Some("rindexer_block_timestamp > 0".to_string()),
            filter: None,
            set: Vec::new(),
        };
        assert!(operation_needs_block_timestamp(&condition_operation));
    }

    /// When metadata IS present, the async path should use it directly (not touch cache).
    #[tokio::test]
    async fn test_block_timestamp_async_prefers_metadata_over_cache() {
        let params =
            vec![LogParam::new("value".to_string(), DynSolValue::Uint(U256::from(1u64), 256))];
        let meta = TxMetadata {
            block_number: 77777777,
            block_timestamp: Some(U256::from(1700000001u64)), // Has metadata
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // Put a DIFFERENT value in cache to prove metadata wins
        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.insert(("polygon".to_string(), 77777777), 9999999999);
        }

        let constants = Constants::default();
        let result = extract_value_from_event_async(
            "$rindexer_block_timestamp",
            &params,
            &meta,
            &ColumnType::Uint256,
            None,
            "polygon",
            &constants,
        )
        .await;

        assert!(result.is_some());
        match result.unwrap() {
            EthereumSqlTypeWrapper::U256Numeric(val) => {
                // Should be metadata value (1700000001), NOT cache value (9999999999)
                assert_eq!(val, U256::from(1700000001u64));
            }
            other => panic!("Expected metadata value, got: {:?}", other),
        }

        {
            let mut cache = BLOCK_TIMESTAMP_CACHE.write().await;
            cache.remove(&("polygon".to_string(), 77777777));
        }
    }

    // =========================================================================
    // Tests for is_conditional_value
    // =========================================================================

    #[test]
    fn test_is_conditional_value_valid() {
        assert!(is_conditional_value("$if($amount > 0, $amount, $null)"));
        assert!(is_conditional_value("$if(a == b, yes, no)"));
        assert!(is_conditional_value("$if(x, y, z)"));
    }

    #[test]
    fn test_is_conditional_value_invalid() {
        assert!(!is_conditional_value("$if("));
        assert!(!is_conditional_value("$if(a, b, c"));
        assert!(!is_conditional_value("if(a, b, c)"));
        assert!(!is_conditional_value("$from"));
        assert!(!is_conditional_value(""));
        assert!(!is_conditional_value("$if"));
    }

    // =========================================================================
    // Tests for parse_conditional_value
    // =========================================================================

    #[test]
    fn test_parse_conditional_value_basic() {
        let result = parse_conditional_value("$if($amount > 0, $amount, $null)");
        assert!(result.is_ok());
        let (cond, true_val, false_val) = result.unwrap();
        assert_eq!(cond, "$amount > 0");
        assert_eq!(true_val, "$amount");
        assert_eq!(false_val, "$null");
    }

    #[test]
    fn test_parse_conditional_value_quoted() {
        let result = parse_conditional_value("$if($x == 1, \"yes\", \"no\")");
        assert!(result.is_ok());
        let (cond, true_val, false_val) = result.unwrap();
        assert_eq!(cond, "$x == 1");
        assert_eq!(true_val, "\"yes\"");
        assert_eq!(false_val, "\"no\"");
    }

    #[test]
    fn test_parse_conditional_value_nested_parens() {
        // Nested call inside condition — comma inside nested parens should not split
        let result = parse_conditional_value("$if($call(0x1234, \"decimals()\") > 0, $a, $b)");
        assert!(result.is_ok());
        let (cond, true_val, false_val) = result.unwrap();
        assert_eq!(cond, "$call(0x1234, \"decimals()\") > 0");
        assert_eq!(true_val, "$a");
        assert_eq!(false_val, "$b");
    }

    #[test]
    fn test_parse_conditional_value_wrong_arg_count() {
        // Only 2 args — should fail
        let result = parse_conditional_value("$if(a, b)");
        assert!(result.is_err());
        // 4 args — should also fail
        let result = parse_conditional_value("$if(a, b, c, d)");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_conditional_value_invalid_prefix() {
        let result = parse_conditional_value("if(a, b, c)");
        assert!(result.is_err());
    }

    // =========================================================================
    // Tests for is_view_call (edge cases beyond what already exists)
    // =========================================================================

    #[test]
    fn test_is_view_call_static_variant() {
        assert!(is_view_call("$call_static($addr, \"decimals()\")"));
        assert!(is_view_call("$call_static(0xABCD, \"totalSupply()\")"));
    }

    #[test]
    fn test_is_view_call_with_accessor() {
        // Call followed by array index or field access
        assert!(is_view_call("$call($addr, \"getReserves()\")[0]"));
        assert!(is_view_call(
            "$call($addr, \"getReserves() returns (uint112 r0, uint112 r1)\").r0"
        ));
    }

    #[test]
    fn test_is_view_call_missing_close_paren() {
        // No closing paren anywhere (not even inside a quoted sig)
        assert!(!is_view_call("$call($addr, \"decimals\""));
        // Starts with $call( but has no ) at all
        assert!(!is_view_call("$call("));
    }

    // =========================================================================
    // Tests for is_constant_ref
    // =========================================================================

    #[test]
    fn test_is_constant_ref_valid() {
        assert!(is_constant_ref("$constant(myConst)"));
        assert!(is_constant_ref("$constant(fee_rate)"));
        assert!(is_constant_ref("$constant(x)"));
    }

    #[test]
    fn test_is_constant_ref_invalid() {
        assert!(!is_constant_ref("$const_myConst")); // old prefix style
        assert!(!is_constant_ref("$constant("));
        assert!(!is_constant_ref("$constant"));
        assert!(!is_constant_ref("constant(x)"));
        assert!(!is_constant_ref(""));
        assert!(!is_constant_ref("$from"));
    }

    // =========================================================================
    // Tests for parse_constant_ref
    // =========================================================================

    #[test]
    fn test_parse_constant_ref_valid() {
        assert_eq!(parse_constant_ref("$constant(myConst)"), Some("myConst"));
        assert_eq!(parse_constant_ref("$constant(fee_rate)"), Some("fee_rate"));
        assert_eq!(parse_constant_ref("$constant(  spaced  )"), Some("spaced"));
    }

    #[test]
    fn test_parse_constant_ref_invalid() {
        assert!(parse_constant_ref("not_a_constant").is_none());
        assert!(parse_constant_ref("$from").is_none());
        assert!(parse_constant_ref("$constant(").is_none());
        // Empty name: $constant() — start >= end, returns None
        assert!(parse_constant_ref("$constant()").is_none());
    }

    // =========================================================================
    // Tests for dyn_sol_value_to_json
    // =========================================================================

    #[test]
    fn test_fixed_size_array_to_wrapper() {
        let uint = |v: u64| DynSolValue::Uint(U256::from(v), 256);
        let uints = ColumnType::Array(Box::new(ColumnType::Uint256));

        // `uint256[2]`, with the ClickHouse literal it is inserted as
        let wrapper =
            dyn_sol_value_to_wrapper(&DynSolValue::FixedArray(vec![uint(1), uint(2)]), &uints);
        assert!(matches!(&wrapper, EthereumSqlTypeWrapper::VecU256Numeric(v) if v.len() == 2));
        assert_eq!(wrapper.to_clickhouse_value(), "[1, 2]");

        // `uint256[2][2]` is stored flat, its column type is `uint256[]`
        let nested = DynSolValue::FixedArray(vec![
            DynSolValue::FixedArray(vec![uint(1), uint(2)]),
            DynSolValue::FixedArray(vec![uint(3), uint(4)]),
        ]);
        assert_eq!(dyn_sol_value_to_wrapper(&nested, &uints).to_clickhouse_value(), "[1, 2, 3, 4]");

        // `bytes4[1]` keeps only its 4 bytes
        let mut word = B256::ZERO;
        word[..4].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let selectors = DynSolValue::FixedArray(vec![DynSolValue::FixedBytes(word, 4)]);
        assert_eq!(
            dyn_sol_value_to_wrapper(&selectors, &ColumnType::Array(Box::new(ColumnType::Bytes)))
                .to_clickhouse_value(),
            "['0xdeadbeef']"
        );
    }

    #[test]
    fn test_bytes_to_wrapper() {
        let mut word = B256::ZERO;
        word[..4].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let selector =
            dyn_sol_value_to_wrapper(&DynSolValue::FixedBytes(word, 4), &ColumnType::Bytes);
        assert_eq!(selector.to_clickhouse_value(), "'0xdeadbeef'");

        let data =
            dyn_sol_value_to_wrapper(&DynSolValue::Bytes(vec![0xca, 0xfe]), &ColumnType::Bytes);
        assert_eq!(data.to_clickhouse_value(), "'0xcafe'");
    }

    #[test]
    fn test_dyn_sol_value_to_json_address() {
        let addr: Address = "0x1111111111111111111111111111111111111111".parse().unwrap();
        let result = dyn_sol_value_to_json(&DynSolValue::Address(addr));
        assert_eq!(result, json!("0x1111111111111111111111111111111111111111"));
    }

    #[test]
    fn test_dyn_sol_value_to_json_uint_small() {
        let result = dyn_sol_value_to_json(&DynSolValue::Uint(U256::from(42u64), 256));
        assert_eq!(result, json!(42u64));
    }

    #[test]
    fn test_dyn_sol_value_to_json_uint_large() {
        // Value larger than u64::MAX should be serialized as string
        let large = U256::from(u64::MAX) + U256::from(1u64);
        let result = dyn_sol_value_to_json(&DynSolValue::Uint(large, 256));
        assert_eq!(result, json!(large.to_string()));
    }

    #[test]
    fn test_dyn_sol_value_to_json_uint_boundary() {
        // Exactly u64::MAX — fits, so emitted as number
        let result = dyn_sol_value_to_json(&DynSolValue::Uint(U256::from(u64::MAX), 256));
        assert_eq!(result, json!(u64::MAX));
    }

    #[test]
    fn test_dyn_sol_value_to_json_int() {
        use alloy::primitives::I256;
        let neg = I256::try_from(-100i64).unwrap();
        let result = dyn_sol_value_to_json(&DynSolValue::Int(neg, 256));
        assert_eq!(result, json!(neg.to_string()));
    }

    #[test]
    fn test_dyn_sol_value_to_json_bool() {
        assert_eq!(dyn_sol_value_to_json(&DynSolValue::Bool(true)), json!(true));
        assert_eq!(dyn_sol_value_to_json(&DynSolValue::Bool(false)), json!(false));
    }

    #[test]
    fn test_dyn_sol_value_to_json_string() {
        let result = dyn_sol_value_to_json(&DynSolValue::String("hello".to_string()));
        assert_eq!(result, json!("hello"));
    }

    #[test]
    fn test_dyn_sol_value_to_json_bytes() {
        let result = dyn_sol_value_to_json(&DynSolValue::Bytes(vec![0xde, 0xad]));
        assert_eq!(result, json!("0xdead"));
    }

    #[test]
    fn test_dyn_sol_value_to_json_fixed_bytes() {
        // DynSolValue::FixedBytes takes a B256 (Word/32-byte) with a declared size
        let word = B256::from_slice(&[
            0xbe, 0xef, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0,
        ]);
        let result = dyn_sol_value_to_json(&DynSolValue::FixedBytes(word, 2));
        assert_eq!(result, json!(format!("0x{}", hex::encode(&word[..]))));
    }

    #[test]
    fn test_dyn_sol_value_to_json_tuple() {
        let tuple = DynSolValue::Tuple(vec![
            DynSolValue::Uint(U256::from(1u64), 256),
            DynSolValue::Bool(true),
        ]);
        let result = dyn_sol_value_to_json(&tuple);
        if let Value::Object(map) = result {
            assert_eq!(map["0"], json!(1u64));
            assert_eq!(map["1"], json!(true));
        } else {
            panic!("Expected Object");
        }
    }

    #[test]
    fn test_dyn_sol_value_to_json_array() {
        let arr = DynSolValue::Array(vec![
            DynSolValue::Uint(U256::from(10u64), 256),
            DynSolValue::Uint(U256::from(20u64), 256),
        ]);
        let result = dyn_sol_value_to_json(&arr);
        assert_eq!(result, json!([10u64, 20u64]));
    }

    // =========================================================================
    // Tests for parse_accessor_segments
    // =========================================================================

    #[test]
    fn test_parse_accessor_segments_empty() {
        let segs = parse_accessor_segments("");
        assert!(segs.is_empty());
    }

    #[test]
    fn test_parse_accessor_segments_index_only() {
        let segs = parse_accessor_segments("[0]");
        assert_eq!(segs.len(), 1);
        assert!(matches!(segs[0], AccessorSegment::Index(0)));
    }

    #[test]
    fn test_parse_accessor_segments_field_only() {
        let segs = parse_accessor_segments(".reserve0");
        assert_eq!(segs.len(), 1);
        assert!(matches!(segs[0], AccessorSegment::Field(ref s) if s == "reserve0"));
    }

    #[test]
    fn test_parse_accessor_segments_mixed() {
        // "[0].field[1].nested"
        let segs = parse_accessor_segments("[0].field[1].nested");
        assert_eq!(segs.len(), 4);
        assert!(matches!(segs[0], AccessorSegment::Index(0)));
        assert!(matches!(segs[1], AccessorSegment::Field(ref s) if s == "field"));
        assert!(matches!(segs[2], AccessorSegment::Index(1)));
        assert!(matches!(segs[3], AccessorSegment::Field(ref s) if s == "nested"));
    }

    #[test]
    fn test_parse_accessor_segments_multiple_indices() {
        let segs = parse_accessor_segments("[2][3]");
        assert_eq!(segs.len(), 2);
        assert!(matches!(segs[0], AccessorSegment::Index(2)));
        assert!(matches!(segs[1], AccessorSegment::Index(3)));
    }

    #[test]
    fn test_parse_accessor_segments_leading_dot_multiple_fields() {
        let segs = parse_accessor_segments(".point.x");
        assert_eq!(segs.len(), 2);
        assert!(matches!(segs[0], AccessorSegment::Field(ref s) if s == "point"));
        assert!(matches!(segs[1], AccessorSegment::Field(ref s) if s == "x"));
    }

    #[test]
    fn test_parse_accessor_segments_invalid_start_stops() {
        // Starts with a plain character that is neither '[' nor '.' — should return empty
        let segs = parse_accessor_segments("fieldname");
        assert!(segs.is_empty());
    }

    // =========================================================================
    // Tests for dyn_sol_value_to_string
    // =========================================================================

    #[test]
    fn test_dyn_sol_value_to_string_address() {
        let addr: Address = "0x1111111111111111111111111111111111111111".parse().unwrap();
        let result = dyn_sol_value_to_string(&DynSolValue::Address(addr));
        assert_eq!(result, "0x1111111111111111111111111111111111111111");
    }

    #[test]
    fn test_dyn_sol_value_to_string_uint() {
        let result = dyn_sol_value_to_string(&DynSolValue::Uint(U256::from(999u64), 256));
        assert_eq!(result, "999");
    }

    #[test]
    fn test_dyn_sol_value_to_string_int() {
        use alloy::primitives::I256;
        let neg = I256::try_from(-7i64).unwrap();
        let result = dyn_sol_value_to_string(&DynSolValue::Int(neg, 256));
        assert_eq!(result, neg.to_string());
    }

    #[test]
    fn test_dyn_sol_value_to_string_bool() {
        assert_eq!(dyn_sol_value_to_string(&DynSolValue::Bool(true)), "true");
        assert_eq!(dyn_sol_value_to_string(&DynSolValue::Bool(false)), "false");
    }

    #[test]
    fn test_dyn_sol_value_to_string_string() {
        let result = dyn_sol_value_to_string(&DynSolValue::String("world".to_string()));
        assert_eq!(result, "world");
    }

    #[test]
    fn test_dyn_sol_value_to_string_bytes() {
        let result = dyn_sol_value_to_string(&DynSolValue::Bytes(vec![0xca, 0xfe]));
        assert_eq!(result, "0xcafe");
    }

    #[test]
    fn test_dyn_sol_value_to_string_fixed_bytes() {
        let word = B256::from_slice(&[
            0xab, 0xcd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0,
        ]);
        let result = dyn_sol_value_to_string(&DynSolValue::FixedBytes(word, 2));
        assert_eq!(result, format!("0x{}", hex::encode(&word[..])));
    }

    // =========================================================================
    // Edge-case tests for is_arithmetic_expression
    // =========================================================================

    #[test]
    fn test_is_arithmetic_expression_edge_cases() {
        // Subtraction at position > 0
        assert!(is_arithmetic_expression("$a - $b"));
        // Unary minus at start — operator at index 0, should NOT count
        assert!(!is_arithmetic_expression("-$value"));
        // No $ reference — not an arithmetic expression even with operator
        assert!(!is_arithmetic_expression("100 + 200"));
        // Nested $call in arithmetic
        assert!(is_arithmetic_expression("$amount / $call($asset, \"decimals()\")"));
        // Comparison operators are NOT arithmetic operators
        assert!(!is_arithmetic_expression("$x == $y"));
        assert!(!is_arithmetic_expression("$x != $y"));
        assert!(!is_arithmetic_expression("$x >= $y"));
    }

    // =========================================================================
    // Edge-case tests for is_string_template
    // =========================================================================

    #[test]
    fn test_is_string_template_edge_cases() {
        // Lone '$' — treated as pure field (empty identifier), so NOT a template
        assert!(!is_string_template("$"));
        // Empty string — no $, not a template
        assert!(!is_string_template(""));
        // $call(...) starts with $ but the part after $ contains '(' which is not
        // alphanumeric/dot/underscore/bracket — so it IS treated as a template
        assert!(is_string_template("$call($addr, \"decimals()\")"));
        // $if(...) similarly contains '(' after $, so it is a template
        assert!(is_string_template("$if($x > 0, a, b)"));
    }

    // =========================================================================
    // Edge-case tests for expand_string_template
    // =========================================================================

    #[test]
    fn test_expand_string_template_lone_dollar() {
        let params: Vec<LogParam> = vec![];
        let meta = TxMetadata {
            block_number: 1,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(0u64),
            tx_index: 0,
        };

        // A lone '$' with no field name should be kept as '$'
        let result = expand_string_template("prefix $ suffix", &params, &meta);
        assert_eq!(result, Some("prefix $ suffix".to_string()));
    }

    #[test]
    fn test_expand_string_template_metadata_fields() {
        let params: Vec<LogParam> = vec![];
        let meta = TxMetadata {
            block_number: 42,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: Address::ZERO,
            log_index: U256::from(3u64),
            tx_index: 1,
        };

        let result = expand_string_template(
            "blk=$rindexer_block_number,log=$rindexer_log_index",
            &params,
            &meta,
        );
        assert_eq!(result, Some("blk=42,log=3".to_string()));
    }

    #[test]
    fn arithmetic_insert_default_canonicalizes_numeric_literals() {
        // Accepted: plain decimals (trimmed), hex via alloy FromStr, signed values
        assert_eq!(arithmetic_insert_default("0", &ColumnType::Uint256), Some("0".to_string()));
        assert_eq!(arithmetic_insert_default(" 50 ", &ColumnType::Uint256), Some("50".to_string()));
        assert_eq!(arithmetic_insert_default("0x10", &ColumnType::Uint256), Some("16".to_string()));
        assert_eq!(
            arithmetic_insert_default("1_000", &ColumnType::Uint256),
            Some("1000".to_string())
        );
        assert_eq!(arithmetic_insert_default("-5", &ColumnType::Int64), Some("-5".to_string()));
        assert_eq!(arithmetic_insert_default("-5", &ColumnType::Int256), Some("-5".to_string()));
        assert_eq!(arithmetic_insert_default("255", &ColumnType::Uint8), Some("255".to_string()));

        // Rejected (callers fall back to 0 and TableRuntime::new warns):
        // negatives on unsigned types, scientific notation, non-numeric types
        assert_eq!(arithmetic_insert_default("-5", &ColumnType::Uint64), None);
        assert_eq!(arithmetic_insert_default("1e18", &ColumnType::Uint256), None);
        assert_eq!(arithmetic_insert_default("abc", &ColumnType::Uint256), None);
        assert_eq!(arithmetic_insert_default("0", &ColumnType::String), None);
        assert_eq!(arithmetic_insert_default("true", &ColumnType::Bool), None);
    }

    /// End-to-end check of the YAML-declared upsert path against a real
    /// Postgres: a `subtract` operation that creates the row must start from
    /// the column default (`default - value`), and later deltas accumulate.
    ///
    /// Requires Docker.
    #[tokio::test]
    async fn yaml_subtract_upsert_creates_rows_from_column_default() {
        use testcontainers::runners::AsyncRunner;
        use testcontainers_modules::postgres::Postgres;

        let _ = rustls::crypto::ring::default_provider().install_default();

        let table: Table = serde_yaml::from_str(
            r#"
name: balances
columns:
  - name: holder
    type: string
  - name: balance
    type: uint256
    default: "50"
events:
  - event: Transfer
    operations:
      - type: upsert
        where:
          holder: $from
        set:
          - column: balance
            action: subtract
            value: $value
"#,
        )
        .expect("table yaml should parse");
        let operation = &table.events[0].operations[0];

        let container = Postgres::default().start().await.expect("failed to start postgres");
        let port = container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
        #[cfg(feature = "postgres")]
        let postgres = {
            let _guard = crate::database::postgres::client::TEST_DATABASE_URL_LOCK.lock().await;
            std::env::set_var(
                "DATABASE_URL",
                format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres?sslmode=disable"),
            );
            PostgresClient::new().await.expect("failed to create postgres client")
        };

        postgres
            .batch_execute(
                "CREATE TABLE yaml_balances (
                    network VARCHAR(50) NOT NULL,
                    holder TEXT NOT NULL,
                    balance NUMERIC NOT NULL DEFAULT 50,
                    rindexer_sequence_id NUMERIC,
                    PRIMARY KEY (network, holder)
                )",
            )
            .await
            .expect("failed to create yaml_balances table");

        let row = |value: u64, seq: u128| TableRowData {
            columns: HashMap::from([
                ("holder".to_string(), EthereumSqlTypeWrapper::String("0xsender".to_string())),
                ("balance".to_string(), EthereumSqlTypeWrapper::U256Numeric(U256::from(value))),
                (
                    injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                    EthereumSqlTypeWrapper::U128(seq),
                ),
            ]),
            network: "ethereum".to_string(),
            tx_hash: format!("0x{seq:064x}"),
            log_index: seq as i64,
            block_number: seq as i64,
        };

        // First touch is a debit: row must be created at 50 - 30 = 20
        execute_postgres_operation(
            #[cfg(feature = "postgres")]
            PgWriteMode::Eager(&postgres),
            "yaml_balances",
            &table,
            operation,
            &[row(30, 1)],
            None,
            0,
        )
        .await
        .expect("first debit failed");
        // Second debit accumulates: 20 - 25 = -5
        execute_postgres_operation(
            #[cfg(feature = "postgres")]
            PgWriteMode::Eager(&postgres),
            "yaml_balances",
            &table,
            operation,
            &[row(25, 2)],
            None,
            0,
        )
        .await
        .expect("second debit failed");
        // The same log again must not subtract a second time.
        execute_postgres_operation(
            #[cfg(feature = "postgres")]
            PgWriteMode::Eager(&postgres),
            "yaml_balances",
            &table,
            operation,
            &[row(25, 2)],
            None,
            0,
        )
        .await
        .expect("replayed debit failed");

        let stored = postgres
            .query_one("SELECT balance::TEXT AS balance FROM yaml_balances", &[])
            .await
            .expect("failed to query yaml_balances");
        let balance: String = stored.get("balance");
        assert_eq!(balance, "-5", "debits must apply against the column default");
    }
}
