//! Cron scheduler for table operations.
//!
//! This module provides scheduled (cron) triggers for custom tables,
//! allowing operations to run on a time-based schedule instead of
//! (or in addition to) event triggers.

use super::tables::{u64_to_wrapper, uint_to_wrapper, TableRowData, TxMetadata};
#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::client::ClickhouseClient;
#[cfg(feature = "postgres")]
use crate::database::postgres::client::PostgresClient;
use crate::{
    database::sql_type_wrapper::EthereumSqlTypeWrapper,
    event::{get_factory_addresses_with_birth_blocks, GetFactoryAddressesWithBirthBlocksParams},
    helpers::to_pascal_case,
    indexer::last_synced::{
        get_last_synced_cron_block, update_last_synced_cron_block, CronSyncConfig,
    },
    is_running,
    manifest::{
        contract::{parse_interval, ColumnType, Table, TableCronMapping},
        core::Manifest,
    },
    provider::ChainProvider,
};
use alloy::primitives::{Address, B256, U256, U64};
use chrono::{DateTime, Utc};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tracing::{debug, error, info, warn};

// ============================================================================
// Adaptive Rate Limiter - Scales both concurrency AND batch size
// ============================================================================

/// Maximum concurrent RPC calls. Paid nodes handle 100+ easily.
const MAX_RPC_CONCURRENCY: usize = 100;

/// Starting concurrent RPC calls. Start tiny so free nodes can complete.
const INITIAL_RPC_CONCURRENCY: usize = 2;

/// Minimum concurrent RPC calls.
const MIN_RPC_CONCURRENCY: usize = 1;

/// Maximum batch size (blocks per batch). Enterprise nodes work great at 1000+.
const MAX_BATCH_SIZE: u64 = 1000;

/// Starting batch size. Start small so free nodes complete quickly.
const INITIAL_BATCH_SIZE: u64 = 50;

/// Minimum batch size.
const MIN_BATCH_SIZE: u64 = 25;

/// Delay between batches when rate limited (milliseconds).
const RATE_LIMIT_DELAY_MS: u64 = 1000;

/// Expected average RPC call latency in milliseconds (for healthy nodes).
/// Used to detect rate limiting by timing.
const EXPECTED_CALL_LATENCY_MS: u64 = 150;

/// If batch takes longer than this multiplier of expected time, it's rate limited.
const RATE_LIMIT_TIME_MULTIPLIER: f64 = 3.0;

/// Number of successful batches required before scaling up after a rate limit event.
/// Prevents oscillation between scaling up and down.
const COOLDOWN_BATCHES_AFTER_RATE_LIMIT: u32 = 5;

/// Adaptive rate limiter that adjusts BOTH concurrency AND batch size.
///
/// Detects rate limiting by TIMING - if a batch takes much longer than expected
/// (based on batch_size / concurrency * expected_latency), we're being throttled.
/// This works even when the provider retries internally and eventually succeeds.
pub struct AdaptiveRateLimiter {
    /// Current concurrency level.
    concurrency: AtomicU32,
    /// Current batch size.
    batch_size: AtomicU64,
    /// Whether we've logged the initial throttle warning.
    logged_throttle_warning: AtomicU32,
    /// Cooldown counter - must be 0 before we can scale up again.
    /// Prevents oscillation after rate limiting.
    cooldown_remaining: AtomicU32,
}

impl AdaptiveRateLimiter {
    /// Create a new adaptive rate limiter starting small.
    pub fn new() -> Self {
        Self {
            concurrency: AtomicU32::new(INITIAL_RPC_CONCURRENCY as u32),
            batch_size: AtomicU64::new(INITIAL_BATCH_SIZE),
            logged_throttle_warning: AtomicU32::new(0),
            cooldown_remaining: AtomicU32::new(0),
        }
    }

    /// Get current concurrency level.
    pub fn concurrency(&self) -> usize {
        self.concurrency.load(Ordering::Relaxed) as usize
    }

    /// Get current batch size.
    pub fn batch_size(&self) -> u64 {
        self.batch_size.load(Ordering::Relaxed)
    }

    /// Call after each batch completes with the actual duration.
    /// Detects rate limiting by timing - if batch took much longer than expected,
    /// we're being throttled (even if provider retried internally and succeeded).
    /// Returns delay before next batch.
    pub fn after_batch_with_duration(&self, actual_duration: Duration) -> Duration {
        let current_conc = self.concurrency.load(Ordering::Relaxed) as usize;
        let current_batch = self.batch_size.load(Ordering::Relaxed);

        // Calculate expected duration: (batch_size / concurrency) * call_latency
        // This is how many "waves" of concurrent calls times the latency per wave
        let waves = (current_batch as f64 / current_conc as f64).ceil();
        let expected_ms = waves * EXPECTED_CALL_LATENCY_MS as f64;
        let actual_ms = actual_duration.as_millis() as f64;

        // If actual time is much greater than expected, we're rate limited
        let is_rate_limited = actual_ms > expected_ms * RATE_LIMIT_TIME_MULTIPLIER;

        if is_rate_limited {
            // Rate limited - scale DOWN both concurrency and batch size
            let new_conc = (current_conc / 2).max(MIN_RPC_CONCURRENCY);
            let new_batch = (current_batch / 2).max(MIN_BATCH_SIZE);

            self.concurrency.store(new_conc as u32, Ordering::Relaxed);
            self.batch_size.store(new_batch, Ordering::Relaxed);

            // Set cooldown - require N successful batches before scaling up again
            self.cooldown_remaining.store(COOLDOWN_BATCHES_AFTER_RATE_LIMIT, Ordering::Relaxed);

            // Only log the first throttle warning with full context
            if self.logged_throttle_warning.swap(1, Ordering::Relaxed) == 0 {
                warn!(
                    "⚠️  RPC rate limited (batch took {:.1}s, expected {:.1}s) - scaling down to concurrency={}, batch_size={} (free nodes throttle, paid nodes scale up)",
                    actual_ms / 1000.0, expected_ms / 1000.0, new_conc, new_batch
                );
            } else {
                warn!(
                    "⚠️  Rate limited ({:.1}s vs {:.1}s expected) - concurrency={}, batch_size={} (cooldown {} batches)",
                    actual_ms / 1000.0, expected_ms / 1000.0, new_conc, new_batch, COOLDOWN_BATCHES_AFTER_RATE_LIMIT
                );
            }

            Duration::from_millis(RATE_LIMIT_DELAY_MS)
        } else {
            // Successful batch - check cooldown before scaling up
            let cooldown = self.cooldown_remaining.load(Ordering::Relaxed);

            if cooldown > 0 {
                // Still in cooldown period - don't scale up yet
                self.cooldown_remaining.store(cooldown - 1, Ordering::Relaxed);
                return Duration::ZERO;
            }

            // Cooldown complete - can scale up
            let at_max_conc = current_conc >= MAX_RPC_CONCURRENCY;
            let at_max_batch = current_batch >= MAX_BATCH_SIZE;

            if !at_max_conc || !at_max_batch {
                // Double both
                let new_conc = if !at_max_conc {
                    (current_conc * 2).min(MAX_RPC_CONCURRENCY)
                } else {
                    current_conc
                };
                let new_batch = if !at_max_batch {
                    (current_batch * 2).min(MAX_BATCH_SIZE)
                } else {
                    current_batch
                };

                self.concurrency.store(new_conc as u32, Ordering::Relaxed);
                self.batch_size.store(new_batch, Ordering::Relaxed);

                if new_conc == MAX_RPC_CONCURRENCY && new_batch == MAX_BATCH_SIZE {
                    info!(
                        "🚀 Reached maximum speed: concurrency={}, batch_size={}",
                        new_conc, new_batch
                    );
                }
            }

            Duration::ZERO
        }
    }
}

impl Default for AdaptiveRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================================
// Cron Scheduler Types
// ============================================================================

/// Enum representing the type of schedule for cron tasks.
#[derive(Debug, Clone)]
pub enum CronSchedule {
    /// Fixed interval (e.g., every 5 minutes)
    Interval(Duration),
    /// Cron expression (e.g., "*/5 * * * *")
    Cron(Box<croner::Cron>),
}

/// Factory configuration for cron tasks that operate on factory-indexed contracts.
#[derive(Debug, Clone)]
pub struct FactoryCronConfig {
    /// The factory contract name (e.g., "UniswapV3Factory")
    pub factory_name: String,
    /// The factory event name (e.g., "PoolCreated")
    pub event_name: String,
    /// The input names from the factory event (e.g., ["pool"] or ["token0", "token1"])
    pub input_names: Vec<String>,
}

/// A single cron task configuration
#[derive(Debug, Clone)]
pub struct CronTask {
    pub contract_name: String,
    pub table: Table,
    pub full_table_name: String,
    pub cron_entry: TableCronMapping,
    pub cron_index: usize,
    pub network: String,
    /// Static contract address (Address::ZERO if using factory)
    pub contract_address: Address,
    pub schedule: CronSchedule,
    pub indexer_name: String,
    /// Factory configuration (if contract uses factory indexing)
    pub factory_config: Option<FactoryCronConfig>,
}

/// The cron scheduler manages and executes scheduled table operations.
pub struct CronScheduler {
    pub tasks: Vec<CronTask>,
    #[cfg(feature = "postgres")]
    pub postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")]
    pub clickhouse: Option<Arc<ClickhouseClient>>,
    pub providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    /// Indexer name for factory address lookup
    pub indexer_name: String,
}

impl CronScheduler {
    /// Create a new cron scheduler from the manifest.
    ///
    /// This scans all contracts and tables for cron configurations and
    /// builds a list of tasks to execute.
    pub fn new(
        manifest: &Manifest,
        #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
        #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
        providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    ) -> Self {
        let mut tasks = Vec::new();

        for contract in &manifest.contracts {
            let Some(tables) = &contract.tables else {
                continue;
            };

            for table in tables {
                let Some(cron_entries) = &table.cron else {
                    continue;
                };

                for (cron_index, cron_entry) in cron_entries.iter().enumerate() {
                    // Determine which networks to run on
                    let networks: Vec<String> = if let Some(network) = &cron_entry.network {
                        vec![network.clone()]
                    } else {
                        contract.details.iter().map(|d| d.network.clone()).collect()
                    };

                    // Parse the schedule (only required for live cron, not historical sync)
                    // Historical sync with start_block doesn't need interval/schedule
                    let schedule = if cron_entry.start_block.is_some()
                        && cron_entry.interval.is_none()
                        && cron_entry.schedule.is_none()
                    {
                        // Historical sync only - use a dummy schedule (won't be used for live)
                        CronSchedule::Interval(Duration::from_secs(60))
                    } else if let Some(interval_str) = &cron_entry.interval {
                        match parse_interval(interval_str) {
                            Ok(duration) => CronSchedule::Interval(duration),
                            Err(e) => {
                                error!(
                                    "Invalid interval '{}' for table '{}': {}",
                                    interval_str, table.name, e
                                );
                                continue;
                            }
                        }
                    } else if let Some(cron_expr) = &cron_entry.schedule {
                        match cron_expr.parse::<croner::Cron>() {
                            Ok(cron) => CronSchedule::Cron(Box::new(cron)),
                            Err(e) => {
                                error!(
                                    "Invalid cron expression '{}' for table '{}': {}",
                                    cron_expr, table.name, e
                                );
                                continue;
                            }
                        }
                    } else {
                        error!(
                            "Cron entry for table '{}' has neither interval nor schedule",
                            table.name
                        );
                        continue;
                    };

                    for network in networks {
                        // Find the contract details for this network
                        let detail = contract.details.iter().find(|d| d.network == network);

                        // Check if this is a factory-indexed contract
                        let (contract_address, factory_config) =
                            if let Some(factory) = detail.and_then(|d| d.factory.as_ref()) {
                                // Factory contract - use Address::ZERO as sentinel
                                let config = FactoryCronConfig {
                                    factory_name: factory.name.clone(),
                                    event_name: factory.event_name.clone(),
                                    input_names: factory.input_names(),
                                };
                                (Address::ZERO, Some(config))
                            } else {
                                // Static address contract
                                let addr = detail
                                    .and_then(|d| d.address.as_ref())
                                    .and_then(|addr| match addr {
                                        alloy::rpc::types::ValueOrArray::Value(a) => Some(*a),
                                        alloy::rpc::types::ValueOrArray::Array(arr) => {
                                            arr.first().copied()
                                        }
                                    })
                                    .unwrap_or_default();
                                (addr, None)
                            };

                        let full_table_name = crate::database::generate::generate_table_full_name(
                            &manifest.name,
                            &contract.name,
                            &table.name,
                            table.database.as_deref(),
                        );

                        if factory_config.is_some() {
                            info!(
                                "Cron task for table '{}' on network '{}' uses factory indexing",
                                table.name, network
                            );
                        }

                        tasks.push(CronTask {
                            contract_name: contract.name.clone(),
                            table: table.clone(),
                            full_table_name,
                            cron_entry: cron_entry.clone(),
                            cron_index,
                            network,
                            contract_address,
                            schedule: schedule.clone(),
                            indexer_name: manifest.name.clone(),
                            factory_config,
                        });
                    }
                }
            }
        }

        info!("Cron scheduler initialized with {} tasks", tasks.len());

        Self {
            tasks,
            #[cfg(feature = "postgres")]
            postgres,
            #[cfg(feature = "clickhouse")]
            clickhouse,
            providers,
            indexer_name: manifest.name.clone(),
        }
    }

    /// Check if there are any cron tasks to run.
    pub fn has_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    /// Start the cron scheduler - runs until shutdown.
    ///
    /// This spawns a task for each cron configuration and waits for all to complete.
    pub async fn run(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.tasks.is_empty() {
            info!("No cron tasks configured, scheduler exiting");
            return Ok(());
        }

        #[cfg(feature = "postgres")]
        let postgres = self.postgres;
        #[cfg(feature = "clickhouse")]
        let clickhouse = self.clickhouse;
        let providers = self.providers;

        // Create shared context for factory address lookup
        let context = CronContext { indexer_name: self.indexer_name };

        let mut handles = Vec::new();

        for task in self.tasks {
            #[cfg(feature = "postgres")]
            let postgres = postgres.clone();
            #[cfg(feature = "clickhouse")]
            let clickhouse = clickhouse.clone();
            let providers = providers.clone();
            let context = context.clone();

            let handle = tokio::spawn(async move {
                run_cron_task(
                    task,
                    #[cfg(feature = "postgres")]
                    postgres,
                    #[cfg(feature = "clickhouse")]
                    clickhouse,
                    providers,
                    context,
                )
                .await;
            });

            handles.push(handle);
        }

        // Wait for all tasks (they run until shutdown)
        futures::future::join_all(handles).await;

        info!("Cron scheduler stopped");
        Ok(())
    }
}

/// Maximum number of retry attempts for failed cron operations.
const MAX_RETRIES: u32 = 3;

/// Initial backoff delay for retries (doubles each attempt).
const INITIAL_BACKOFF_SECS: u64 = 2;

/// Shared context for cron task execution (needed for factory address lookup).
#[derive(Clone)]
struct CronContext {
    indexer_name: String,
}

/// Get all discovered factory addresses with their birth blocks for a factory-indexed contract.
/// Returns HashMap<Address, u64> where the value is the birth block (0 for static contracts).
async fn get_factory_addresses_with_blocks(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: &Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: &Option<Arc<ClickhouseClient>>,
    context: &CronContext,
) -> Result<HashMap<Address, u64>, Box<dyn std::error::Error + Send + Sync>> {
    let Some(factory_config) = &task.factory_config else {
        // Not a factory contract - return the static address with birth block 0
        let mut result = HashMap::new();
        result.insert(task.contract_address, 0);
        return Ok(result);
    };

    // Generate the wrapper contract name used by the factory indexing system
    // Pattern: {factory_name}{event_name_pascal}{input_names_pascal_joined}
    // e.g., "UniswapV3Factory" + "PoolCreated" + "Pool" = "UniswapV3FactoryPoolCreatedPool"
    let wrapper_contract_name = format!(
        "{}{}{}",
        factory_config.factory_name,
        to_pascal_case(&factory_config.event_name),
        factory_config.input_names.iter().map(|v| to_pascal_case(v)).collect::<Vec<_>>().join("")
    );

    let params = GetFactoryAddressesWithBirthBlocksParams {
        indexer_name: context.indexer_name.clone(),
        contract_name: wrapper_contract_name.clone(),
        event_name: factory_config.event_name.clone(),
        input_names: factory_config.input_names.clone(),
        network: task.network.clone(),
        #[cfg(feature = "postgres")]
        postgres: postgres.clone(),
        #[cfg(feature = "clickhouse")]
        clickhouse: clickhouse.clone(),
    };

    match get_factory_addresses_with_birth_blocks(&params).await {
        Ok(addresses) => {
            if addresses.is_empty() {
                warn!(
                    "No factory addresses discovered yet for {}.{} - cron will wait for addresses",
                    task.contract_name, task.network
                );
            } else {
                info!(
                    "Found {} factory addresses for {}.{}",
                    addresses.len(),
                    task.contract_name,
                    task.network
                );
            }
            Ok(addresses)
        }
        Err(e) => {
            error!(
                "Failed to get factory addresses for {}.{}: {}",
                task.contract_name, task.network, e
            );
            Err(Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        }
    }
}

/// Get factory addresses as a simple Vec (for compatibility with wait_for_factory_sync).
async fn get_factory_addresses(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: &Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: &Option<Arc<ClickhouseClient>>,
    context: &CronContext,
) -> Result<Vec<Address>, Box<dyn std::error::Error + Send + Sync>> {
    let addresses_with_blocks = get_factory_addresses_with_blocks(
        task,
        #[cfg(feature = "postgres")]
        postgres,
        #[cfg(feature = "clickhouse")]
        clickhouse,
        context,
    )
    .await?;
    Ok(addresses_with_blocks.keys().copied().collect())
}

/// Wait for factory event indexing to discover addresses.
///
/// For factory contracts, the cron historical sync depends on the factory
/// event indexing to discover addresses first. This waits until at least
/// one factory address is available before proceeding.
async fn wait_for_factory_sync(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: &Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: &Option<Arc<ClickhouseClient>>,
    context: &CronContext,
    _start_block: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if task.factory_config.is_none() {
        // Not a factory contract - no waiting needed
        return Ok(());
    }

    info!(
        "Waiting for factory event indexing to discover addresses for {}.{}...",
        task.contract_name, task.network
    );

    let mut logged_waiting = false;
    let mut logged_db_error = false;
    loop {
        if !is_running() {
            return Err("Shutdown requested".into());
        }

        // Check if any factory addresses have been discovered
        // DB errors are expected early on (tables may not exist yet), so treat them as "not ready"
        let addresses = match get_factory_addresses(
            task,
            #[cfg(feature = "postgres")]
            postgres,
            #[cfg(feature = "clickhouse")]
            clickhouse,
            context,
        )
        .await
        {
            Ok(addrs) => addrs,
            Err(e) => {
                if !logged_db_error {
                    debug!(
                        "Factory addresses table not ready yet for {}.{}: {} - will retry",
                        task.contract_name, task.network, e
                    );
                    logged_db_error = true;
                }
                // Treat DB errors as "no addresses yet" - the table may not exist
                vec![]
            }
        };

        if !addresses.is_empty() {
            info!(
                "Factory indexing discovered {} addresses for {}.{}, proceeding with cron",
                addresses.len(),
                task.contract_name,
                task.network
            );
            return Ok(());
        }

        if !logged_waiting {
            info!(
                "No factory addresses discovered yet for {}.{}, waiting for factory event indexing...",
                task.contract_name, task.network
            );
            logged_waiting = true;
        }

        // Wait before checking again (short interval for responsiveness)
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Run a single cron task until shutdown.
///
/// If the cron has `start_block` configured, historical sync runs first,
/// iterating through blocks from start_block (or last synced) to end_block (or latest).
/// After historical sync completes:
/// - If `end_block` was specified, the task stops (no live cron).
/// - Otherwise, live cron continues with the configured schedule.
async fn run_cron_task(
    task: CronTask,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    context: CronContext,
) {
    let is_factory = task.factory_config.is_some();

    info!(
        "Starting cron task for table '{}' on network '{}' with schedule {:?}{}",
        task.table.name,
        task.network,
        task.cron_entry.interval.as_ref().or(task.cron_entry.schedule.as_ref()),
        if is_factory { " (factory-indexed)" } else { "" }
    );

    // Check if historical sync is needed
    if let Some(start_block_value) = &task.cron_entry.start_block {
        // For factory contracts, wait for factory event indexing to discover addresses
        if is_factory {
            let start_block = start_block_value.to::<u64>();
            if let Err(e) = wait_for_factory_sync(
                &task,
                #[cfg(feature = "postgres")]
                &postgres,
                #[cfg(feature = "clickhouse")]
                &clickhouse,
                &context,
                start_block,
            )
            .await
            {
                error!(
                    "Failed waiting for factory sync for table '{}' on network '{}': {}",
                    task.table.name, task.network, e
                );
                return;
            }
        }

        let historical_completed = run_historical_sync(
            &task,
            #[cfg(feature = "postgres")]
            postgres.clone(),
            #[cfg(feature = "clickhouse")]
            clickhouse.clone(),
            providers.clone(),
            &context,
        )
        .await;

        if !historical_completed {
            debug!(
                "Historical sync for table '{}' on network '{}' interrupted by shutdown",
                task.table.name, task.network
            );
            return;
        }

        // If end_block was specified, stop here (no live cron)
        if task.cron_entry.end_block.is_some() {
            info!(
                "Historical cron sync completed for table '{}' on network '{}' - end_block reached, stopping",
                task.table.name, task.network
            );
            return;
        }

        info!(
            "Historical cron sync completed for table '{}' on network '{}' - switching to live mode",
            task.table.name, task.network
        );
    }

    // Live cron mode
    run_live_cron_loop(
        &task,
        #[cfg(feature = "postgres")]
        postgres,
        #[cfg(feature = "clickhouse")]
        clickhouse,
        providers,
        &context,
    )
    .await;
}

/// Run historical sync for a cron task using batched operations.
///
/// This batches multiple blocks together for efficient RPC calls via multicall3
/// and batched database writes. Returns true if completed successfully, false if interrupted.
async fn run_historical_sync(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    context: &CronContext,
) -> bool {
    let start_block = task.cron_entry.start_block.unwrap().to::<u64>();
    let block_interval = task.cron_entry.block_interval.map(|b| b.to::<u64>()).unwrap_or(1); // Default to every block

    // Get contract addresses (1 for static, N for factory)
    // Get addresses with their birth blocks (for factory contracts, only process blocks >= birth)
    let addresses_with_blocks = match get_factory_addresses_with_blocks(
        task,
        #[cfg(feature = "postgres")]
        &postgres,
        #[cfg(feature = "clickhouse")]
        &clickhouse,
        context,
    )
    .await
    {
        Ok(addrs) => addrs,
        Err(e) => {
            error!(
                "Failed to get contract addresses for table '{}' on network '{}': {}",
                task.table.name, task.network, e
            );
            return false;
        }
    };

    if addresses_with_blocks.is_empty() {
        warn!(
            "No contract addresses for table '{}' on network '{}', skipping historical sync",
            task.table.name, task.network
        );
        return true; // Not a failure, just nothing to do yet
    }

    let is_factory = task.factory_config.is_some();
    if is_factory {
        info!("Historical sync for {} discovered factory addresses", addresses_with_blocks.len());
        for (addr, birth_block) in &addresses_with_blocks {
            info!("  Address {:?} birth_block={}", addr, birth_block);
        }
    }

    // Get end block (either specified or latest)
    let provider = providers.get(&task.network);
    let end_block = if let Some(end) = task.cron_entry.end_block {
        end.to::<u64>()
    } else if let Some(p) = provider {
        p.get_block_number().await.ok().map(|b| b.to::<u64>()).unwrap_or(start_block)
    } else {
        start_block
    };

    // Get last synced block from database
    let sync_config = CronSyncConfig {
        #[cfg(feature = "postgres")]
        postgres: &postgres,
        #[cfg(feature = "clickhouse")]
        clickhouse: &clickhouse,
        indexer_name: &task.indexer_name,
        contract_name: &task.contract_name,
        table_name: &task.table.name,
        cron_index: task.cron_index,
        network: &task.network,
    };

    let last_synced = get_last_synced_cron_block(sync_config).await;

    // Determine starting point
    let mut current_block = match last_synced {
        Some(last) => {
            // Resume from last synced block + interval
            let next = last.to::<u64>() + block_interval;
            if next > end_block {
                info!(
                    "Historical cron sync for table '{}' on network '{}' already complete (last synced: {}, end: {})",
                    task.table.name, task.network, last, end_block
                );
                return true;
            }
            next
        }
        None => start_block,
    };

    info!(
        "Starting historical cron sync for table '{}' on network '{}' from block {} to {} (interval: {})",
        task.table.name, task.network, current_block, end_block, block_interval
    );

    let start_time = std::time::Instant::now();

    // Create adaptive rate limiter for this sync
    let rate_limiter = Arc::new(AdaptiveRateLimiter::new());

    // Process blocks in batches
    while current_block <= end_block {
        if !is_running() {
            return false;
        }

        // Collect blocks for this batch (batch size is dynamic based on rate limiting)
        let current_batch_size = rate_limiter.batch_size() as usize;
        let mut batch_blocks: Vec<u64> = Vec::with_capacity(current_batch_size);
        let mut block = current_block;
        while block <= end_block && batch_blocks.len() < current_batch_size {
            batch_blocks.push(block);
            block += block_interval;
        }

        if batch_blocks.is_empty() {
            break;
        }

        let batch_start = batch_blocks[0];
        let batch_end = *batch_blocks.last().unwrap();

        // Track batch timing to detect rate limiting
        let batch_start_time = std::time::Instant::now();

        // Execute batch and get last successful block
        let result = execute_cron_operations_batch(
            task,
            #[cfg(feature = "postgres")]
            postgres.clone(),
            #[cfg(feature = "clickhouse")]
            clickhouse.clone(),
            providers.clone(),
            &batch_blocks,
            &addresses_with_blocks,
            rate_limiter.clone(),
        )
        .await;

        let batch_duration = batch_start_time.elapsed();

        match result {
            Ok(last_block) => {
                // Save progress after batch
                if let Some(b) = last_block {
                    let concurrency = rate_limiter.concurrency();
                    let batch_sz = rate_limiter.batch_size();
                    let addr_info = if is_factory {
                        format!(", {} addresses", addresses_with_blocks.len())
                    } else {
                        String::new()
                    };
                    info!(
                        "Cron batch complete: table='{}', blocks {}-{} ({} ops{}), concurrency={}, batch_size={}, {:.1}s, saved at block {}",
                        task.table.name, batch_start, batch_end, batch_blocks.len(), addr_info, concurrency, batch_sz, batch_duration.as_secs_f64(), b
                    );
                    update_last_synced_cron_block(
                        #[cfg(feature = "postgres")]
                        &postgres,
                        #[cfg(feature = "clickhouse")]
                        &clickhouse,
                        &task.indexer_name,
                        &task.contract_name,
                        &task.table.name,
                        task.cron_index,
                        &task.network,
                        U64::from(b),
                    )
                    .await;
                }
            }
            Err(e) => {
                error!(
                    "Historical cron batch failed for table '{}' on network '{}' blocks {}-{}: {}",
                    task.table.name, task.network, batch_start, batch_end, e
                );
            }
        }

        // Check timing to detect rate limiting and adjust concurrency/batch size
        let delay = rate_limiter.after_batch_with_duration(batch_duration);
        if !delay.is_zero() {
            debug!("Rate limit backoff: sleeping {:?}", delay);
            tokio::time::sleep(delay).await;
        }

        current_block = batch_end + block_interval;
    }

    let elapsed = start_time.elapsed();
    info!(
        "Historical cron sync completed for table '{}' on network '{}' in {:?}",
        task.table.name, task.network, elapsed
    );

    true
}

/// Execute cron operations for a batch of blocks with parallel RPC calls.
///
/// This executes all $call operations in parallel, then writes results to the
/// database in a batch. Returns the last successful block number.
///
/// For factory-indexed contracts, `addresses_with_blocks` maps each address to its birth block.
/// Only (block, address) pairs where block >= birth_block are processed.
/// For static contracts, birth_block is 0.
async fn execute_cron_operations_batch(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    blocks: &[u64],
    addresses_with_blocks: &HashMap<Address, u64>,
    rate_limiter: Arc<AdaptiveRateLimiter>,
) -> Result<Option<u64>, String> {
    use futures::stream::{FuturesUnordered, StreamExt};

    if blocks.is_empty() || addresses_with_blocks.is_empty() {
        return Ok(None);
    }

    let provider = match providers.get(&task.network) {
        Some(p) => p.clone(),
        None => return Err(format!("No provider for network '{}'", task.network)),
    };

    // Step 1: Collect all unique $call patterns and their column mappings
    let mut call_patterns: Vec<(String, String, ColumnType)> = Vec::new(); // (value_ref, column_name, column_type)

    for operation in &task.cron_entry.operations {
        for (column_name, value_ref) in &operation.where_clause {
            if value_ref.starts_with("$call(") {
                if let Some(col) = task.table.columns.iter().find(|c| &c.name == column_name) {
                    call_patterns.push((
                        value_ref.clone(),
                        column_name.clone(),
                        col.resolved_type().clone(),
                    ));
                }
            }
        }
        for set_col in &operation.set {
            let val = set_col.effective_value();
            if val.starts_with("$call(") {
                if let Some(col) = task.table.columns.iter().find(|c| c.name == set_col.column) {
                    call_patterns.push((
                        val.to_string(),
                        set_col.column.clone(),
                        col.resolved_type().clone(),
                    ));
                }
            }
        }
    }

    // Deduplicate call patterns (same call might be used for multiple columns)
    let unique_calls: HashSet<String> = call_patterns.iter().map(|(v, _, _)| v.clone()).collect();

    // Count valid (block, address) pairs after birth block filtering
    let mut valid_pairs = 0;
    for &block_number in blocks {
        for (&_addr, &birth_block) in addresses_with_blocks {
            if block_number >= birth_block {
                valid_pairs += 1;
            }
        }
    }

    info!(
        "Cron batch: {} blocks, {} addresses, {} valid pairs (after birth filter), {} call patterns, {} unique calls",
        blocks.len(),
        addresses_with_blocks.len(),
        valid_pairs,
        call_patterns.len(),
        unique_calls.len()
    );

    if unique_calls.is_empty() {
        debug!("No $call patterns found in cron operations - only non-RPC values");
    }

    // Step 2: Execute all RPC calls in parallel for all (block, address) combinations
    // Only process (block, address) pairs where block >= birth_block
    // Key: (block_number, address, call_pattern) -> Result
    #[allow(clippy::type_complexity)]
    let call_cache: Arc<
        tokio::sync::RwLock<HashMap<(u64, Address, String), Option<EthereumSqlTypeWrapper>>>,
    > = Arc::new(tokio::sync::RwLock::new(HashMap::new()));

    // Use adaptive concurrency from rate limiter
    let current_concurrency = rate_limiter.concurrency();
    let semaphore = Arc::new(tokio::sync::Semaphore::new(current_concurrency));
    let mut futures = FuturesUnordered::new();

    // Iterate over all (block, address, call_pattern) combinations
    // Skip blocks before the address's birth block (contract didn't exist yet)
    for &block_number in blocks {
        for (&contract_address, &birth_block) in addresses_with_blocks {
            // Skip if this block is before the contract was created
            if block_number < birth_block {
                continue;
            }

            for call_pattern in &unique_calls {
                let provider = provider.clone();
                let network = task.network.clone();
                let call_pattern = call_pattern.clone();
                let cache = call_cache.clone();
                let sem = semaphore.clone();

                // Find the column type for this call pattern
                let column_type = call_patterns
                    .iter()
                    .find(|(v, _, _)| v == &call_pattern)
                    .map(|(_, _, t)| t.clone())
                    .unwrap_or(ColumnType::String);

                futures.push(async move {
                    let _permit = sem.acquire().await.unwrap();

                    let timestamp = U256::from(Utc::now().timestamp() as u64);
                    let tx_metadata = TxMetadata {
                        block_number,
                        block_timestamp: Some(timestamp),
                        tx_hash: B256::ZERO,
                        block_hash: B256::ZERO,
                        contract_address,
                        log_index: U256::ZERO,
                        tx_index: 0,
                    };

                    let result = extract_cron_value(
                        &call_pattern,
                        &tx_metadata,
                        &contract_address,
                        &column_type,
                        Some(provider.as_ref()),
                        &network,
                    )
                    .await;

                    let mut cache_guard = cache.write().await;
                    cache_guard
                        .insert((block_number, contract_address, call_pattern.clone()), result);
                    debug!(
                        "RPC call done: block={}, addr={:?}, pattern={}",
                        block_number,
                        contract_address,
                        call_pattern.chars().take(30).collect::<String>()
                    );
                });
            }
        }
    }

    // Wait for all RPC calls to complete
    let mut completed_calls = 0;
    let total_expected_calls = valid_pairs * unique_calls.len();
    info!("Queued {} RPC call futures, waiting for completion...", total_expected_calls);
    while futures.next().await.is_some() {
        completed_calls += 1;
        if !is_running() {
            info!(
                "RPC calls interrupted by shutdown after {}/{} calls",
                completed_calls, total_expected_calls
            );
            return Ok(None);
        }
    }
    info!("All RPC calls completed: {}", completed_calls);

    // Step 3: Build all rows using cached results (one row per block per address)
    let cache = call_cache.read().await;

    // Log cache stats for debugging
    let total_calls = cache.len();
    let successful_calls = cache.values().filter(|v| v.is_some()).count();
    debug!(
        "RPC calls completed: {}/{} successful ({}%)",
        successful_calls,
        total_calls,
        (successful_calls * 100).checked_div(total_calls).unwrap_or(0)
    );
    let mut all_rows: Vec<TableRowData> =
        Vec::with_capacity(blocks.len() * addresses_with_blocks.len());
    let mut last_successful_block: Option<u64> = None;

    for &block_number in blocks {
        if !is_running() {
            break;
        }

        for (&contract_address, &birth_block) in addresses_with_blocks {
            // Skip if this block is before the contract was created
            if block_number < birth_block {
                continue;
            }
            let timestamp = U256::from(Utc::now().timestamp() as u64);
            let tx_metadata = TxMetadata {
                block_number,
                block_timestamp: Some(timestamp),
                tx_hash: B256::ZERO,
                block_hash: B256::ZERO,
                contract_address,
                log_index: U256::ZERO,
                tx_index: 0,
            };

            for operation in &task.cron_entry.operations {
                let mut columns: HashMap<String, EthereumSqlTypeWrapper> = HashMap::new();

                // Add where clause columns
                for (column_name, value_ref) in &operation.where_clause {
                    if value_ref.starts_with("$call(") {
                        if let Some(value) = cache
                            .get(&(block_number, contract_address, value_ref.clone()))
                            .and_then(|v| v.clone())
                        {
                            columns.insert(column_name.clone(), value);
                        }
                    } else {
                        // Handle non-$call values
                        let column_def = task.table.columns.iter().find(|c| &c.name == column_name);
                        if let Some(column_def) = column_def {
                            if let Some(value) = extract_cron_value_sync(
                                value_ref,
                                &tx_metadata,
                                &contract_address,
                                column_def.resolved_type(),
                            ) {
                                columns.insert(column_name.clone(), value);
                            }
                        }
                    }
                }

                // Add set columns
                for set_col in &operation.set {
                    let val = set_col.effective_value();
                    if val.starts_with("$call(") {
                        if let Some(value) = cache
                            .get(&(block_number, contract_address, val.to_string()))
                            .and_then(|v| v.clone())
                        {
                            columns.insert(set_col.column.clone(), value);
                        }
                    } else {
                        // Handle non-$call values
                        let column_def =
                            task.table.columns.iter().find(|c| c.name == set_col.column);
                        if let Some(column_def) = column_def {
                            if let Some(value) = extract_cron_value_sync(
                                val,
                                &tx_metadata,
                                &contract_address,
                                column_def.resolved_type(),
                            ) {
                                columns.insert(set_col.column.clone(), value);
                            }
                        }
                    }
                }

                if columns.is_empty() {
                    debug!(
                        "No columns extracted for block {} address {:?} - skipping row",
                        block_number, contract_address
                    );
                    continue;
                }

                // Check that all required user columns are present (where clause + set columns)
                let mut required_columns: Vec<String> = operation
                    .where_clause
                    .keys()
                    .cloned()
                    .chain(operation.set.iter().map(|s| s.column.clone()))
                    .collect();
                required_columns.sort();
                required_columns.dedup();

                let missing_columns: Vec<&String> =
                    required_columns.iter().filter(|col| !columns.contains_key(*col)).collect();

                if !missing_columns.is_empty() {
                    warn!(
                        "Skipping row for block {} address {:?} - missing columns: {:?} (have: {:?})",
                        block_number, contract_address, missing_columns, columns.keys().collect::<Vec<_>>()
                    );
                    continue;
                }

                // Add auto-injected metadata columns
                let sequence_id =
                    crate::manifest::contract::compute_sequence_id(block_number, 0, 0);
                columns.insert(
                    crate::manifest::contract::injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                    EthereumSqlTypeWrapper::U128(sequence_id),
                );
                columns.insert(
                    crate::manifest::contract::injected_columns::BLOCK_NUMBER.to_string(),
                    EthereumSqlTypeWrapper::U64BigInt(block_number),
                );

                if task.table.timestamp {
                    if let Some(ts) = tx_metadata.block_timestamp {
                        if let Some(dt) = DateTime::from_timestamp(ts.to::<i64>(), 0) {
                            columns.insert(
                                crate::manifest::contract::injected_columns::BLOCK_TIMESTAMP
                                    .to_string(),
                                EthereumSqlTypeWrapper::DateTime(dt.with_timezone(&Utc)),
                            );
                        }
                    }
                }

                columns.insert(
                    crate::manifest::contract::injected_columns::TX_HASH.to_string(),
                    EthereumSqlTypeWrapper::StringChar(format!("{:?}", B256::ZERO)),
                );
                columns.insert(
                    crate::manifest::contract::injected_columns::BLOCK_HASH.to_string(),
                    EthereumSqlTypeWrapper::StringChar(format!("{:?}", B256::ZERO)),
                );
                columns.insert(
                    crate::manifest::contract::injected_columns::CONTRACT_ADDRESS.to_string(),
                    EthereumSqlTypeWrapper::Address(contract_address),
                );

                all_rows.push(TableRowData {
                    columns,
                    network: task.network.clone(),
                    // Cron rows are not chain logs. An empty hash skips the
                    // idempotency claim so each scheduled run still applies.
                    tx_hash: String::new(),
                    log_index: 0,
                    block_number: 0,
                });
            }
        }

        last_successful_block = Some(block_number);
    }

    drop(cache); // Release the read lock

    if all_rows.is_empty() {
        return Ok(last_successful_block);
    }

    // Step 4: Write all rows to database in batch
    let operation = &task.cron_entry.operations[0];

    info!("Tables::{} - {:?} - {} rows", task.table.name, operation.operation_type, all_rows.len());

    #[cfg(feature = "postgres")]
    if let Some(postgres) = &postgres {
        super::tables::execute_postgres_operation_internal(
            postgres,
            &task.full_table_name,
            &task.table,
            operation,
            &all_rows,
            None,
        )
        .await?;
    }

    #[cfg(feature = "clickhouse")]
    if let Some(clickhouse) = &clickhouse {
        super::tables::execute_clickhouse_operation_internal(
            clickhouse,
            &task.full_table_name,
            &task.table,
            operation,
            &all_rows,
        )
        .await?;
    }

    Ok(last_successful_block)
}

// Note: Prefetching is handled by the VIEW_CALL_CACHE in extract_cron_value
// The batch processing collects rows and writes them in one database operation

/// Run live cron loop for a task.
async fn run_live_cron_loop(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    context: &CronContext,
) {
    loop {
        if !is_running() {
            debug!("Cron task for table '{}' stopping due to shutdown", task.table.name);
            break;
        }

        // Wait for next trigger
        let wait_duration = match &task.schedule {
            CronSchedule::Interval(duration) => *duration,
            CronSchedule::Cron(cron) => {
                // Calculate next occurrence from now
                let now = Utc::now();
                match cron.find_next_occurrence(&now, false) {
                    Ok(next) => {
                        let duration = next - now;
                        duration.to_std().unwrap_or(Duration::from_secs(60))
                    }
                    Err(e) => {
                        warn!(
                            "Could not find next cron occurrence for table '{}': {}, using 60s default",
                            task.table.name, e
                        );
                        Duration::from_secs(60)
                    }
                }
            }
        };

        debug!(
            "Cron task for table '{}' waiting {:?} until next execution",
            task.table.name, wait_duration
        );

        // Sleep in chunks to check for shutdown
        let sleep_chunk = Duration::from_secs(1);
        let mut remaining = wait_duration;

        while remaining > Duration::ZERO {
            if !is_running() {
                debug!("Cron task for table '{}' stopping due to shutdown", task.table.name);
                return;
            }

            let sleep_time = remaining.min(sleep_chunk);
            tokio::time::sleep(sleep_time).await;
            remaining = remaining.saturating_sub(sleep_time);
        }

        if !is_running() {
            break;
        }

        // Get factory addresses (refreshed on each tick to pick up new contracts)
        // For live cron, birth blocks don't matter (latest block >= all birth blocks)
        let addresses_with_blocks = match get_factory_addresses_with_blocks(
            task,
            #[cfg(feature = "postgres")]
            &postgres,
            #[cfg(feature = "clickhouse")]
            &clickhouse,
            context,
        )
        .await
        {
            Ok(addrs) => addrs,
            Err(e) => {
                error!(
                    "Failed to get contract addresses for table '{}' on network '{}': {}",
                    task.table.name, task.network, e
                );
                continue; // Skip this tick, try again next time
            }
        };
        let addresses: Vec<Address> = addresses_with_blocks.keys().copied().collect();

        if addresses.is_empty() {
            debug!(
                "No contract addresses for table '{}' on network '{}', skipping this tick",
                task.table.name, task.network
            );
            continue;
        }

        // Execute the cron operations with retry and exponential backoff
        let mut retry_count = 0;
        let mut last_error: Option<String> = None;

        while retry_count <= MAX_RETRIES {
            if !is_running() {
                break;
            }

            match execute_cron_operations(
                task,
                #[cfg(feature = "postgres")]
                postgres.clone(),
                #[cfg(feature = "clickhouse")]
                clickhouse.clone(),
                providers.clone(),
                &addresses,
            )
            .await
            {
                Ok(()) => {
                    // Success - clear any previous error state
                    if retry_count > 0 {
                        info!(
                            "Cron task for table '{}' succeeded after {} retry attempt(s)",
                            task.table.name, retry_count
                        );
                    }
                    break;
                }
                Err(e) => {
                    last_error = Some(e.clone());
                    retry_count += 1;

                    if retry_count <= MAX_RETRIES {
                        // Calculate exponential backoff: 2s, 4s, 8s
                        let backoff_secs = INITIAL_BACKOFF_SECS * (1 << (retry_count - 1));
                        let backoff = Duration::from_secs(backoff_secs);

                        warn!(
                            "Cron task failed for table '{}' on network '{}': {}. Retrying in {:?} (attempt {}/{})",
                            task.table.name, task.network, e, backoff, retry_count, MAX_RETRIES
                        );

                        // Sleep with shutdown check
                        let mut backoff_remaining = backoff;
                        while backoff_remaining > Duration::ZERO {
                            if !is_running() {
                                return;
                            }
                            let sleep_time = backoff_remaining.min(Duration::from_secs(1));
                            tokio::time::sleep(sleep_time).await;
                            backoff_remaining = backoff_remaining.saturating_sub(sleep_time);
                        }
                    }
                }
            }
        }

        // If we exhausted all retries, log the final error
        if retry_count > MAX_RETRIES {
            if let Some(e) = last_error {
                error!(
                    "Cron task failed for table '{}' on network '{}' after {} retries: {}",
                    task.table.name, task.network, MAX_RETRIES, e
                );
            }
        }
    }
}

/// Execute the cron operations for a task (for all addresses).
async fn execute_cron_operations(
    task: &CronTask,
    #[cfg(feature = "postgres")] postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")] clickhouse: Option<Arc<ClickhouseClient>>,
    providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    addresses: &[Address],
) -> Result<(), String> {
    let provider = providers.get(&task.network);

    // Get latest block number for this network
    let latest_block = if let Some(p) = provider {
        p.get_block_number().await.ok().map(|b| b.to::<u64>()).unwrap_or(0)
    } else {
        warn!(
            "No provider found for network '{}' in cron task for table '{}'",
            task.network, task.table.name
        );
        0
    };

    let now = Utc::now();

    let is_factory = task.factory_config.is_some();
    if is_factory {
        debug!(
            "Executing cron operations for table '{}' on network '{}' at block {} for {} addresses",
            task.table.name,
            task.network,
            latest_block,
            addresses.len()
        );
    } else {
        debug!(
            "Executing cron operations for table '{}' on network '{}' at block {}",
            task.table.name, task.network, latest_block
        );
    }

    // Process each operation
    for operation in &task.cron_entry.operations {
        let mut all_rows: Vec<TableRowData> = Vec::with_capacity(addresses.len());

        // Get provider for view calls
        let provider_ref = provider.map(|p| p.as_ref());

        // Process each address
        for (addr_idx, &contract_address) in addresses.iter().enumerate() {
            // Create synthetic metadata for this address
            let tx_metadata = TxMetadata {
                block_number: latest_block,
                block_timestamp: Some(U256::from(now.timestamp() as u64)),
                tx_hash: B256::ZERO,
                block_hash: B256::ZERO,
                contract_address,
                log_index: U256::ZERO,
                tx_index: 0,
            };

            let mut columns: HashMap<String, EthereumSqlTypeWrapper> = HashMap::new();

            // Add where clause columns
            for (column_name, value_ref) in &operation.where_clause {
                let column_def = task.table.columns.iter().find(|c| &c.name == column_name);

                if let Some(column_def) = column_def {
                    if let Some(value) = extract_cron_value(
                        value_ref,
                        &tx_metadata,
                        &contract_address,
                        column_def.resolved_type(),
                        provider_ref,
                        &task.network,
                    )
                    .await
                    {
                        columns.insert(column_name.clone(), value);
                    }
                }
            }

            // Add set columns with their values
            for set_col in &operation.set {
                let column_def = task.table.columns.iter().find(|c| c.name == set_col.column);

                if let Some(column_def) = column_def {
                    if let Some(value) = extract_cron_value(
                        set_col.effective_value(),
                        &tx_metadata,
                        &contract_address,
                        column_def.resolved_type(),
                        provider_ref,
                        &task.network,
                    )
                    .await
                    {
                        columns.insert(set_col.column.clone(), value);
                    }
                }
            }

            if columns.is_empty() {
                debug!(
                    "No columns extracted for cron operation on table '{}' address {}, skipping",
                    task.table.name, contract_address
                );
                continue;
            }

            // Add auto-injected metadata columns
            // For cron with multiple addresses, include addr_idx to ensure unique sequence_id
            let sequence_id = crate::manifest::contract::compute_sequence_id(
                latest_block,
                addr_idx as u64, // Use address index for uniqueness
                0,
            );

            columns.insert(
                crate::manifest::contract::injected_columns::RINDEXER_SEQUENCE_ID.to_string(),
                EthereumSqlTypeWrapper::U128(sequence_id),
            );
            columns.insert(
                crate::manifest::contract::injected_columns::BLOCK_NUMBER.to_string(),
                EthereumSqlTypeWrapper::U64BigInt(latest_block),
            );
            // Only add timestamp if table has timestamp: true
            if task.table.timestamp {
                columns.insert(
                    crate::manifest::contract::injected_columns::BLOCK_TIMESTAMP.to_string(),
                    EthereumSqlTypeWrapper::DateTime(now),
                );
            }
            columns.insert(
                crate::manifest::contract::injected_columns::TX_HASH.to_string(),
                EthereumSqlTypeWrapper::StringChar(format!("{:?}", B256::ZERO)),
            );
            columns.insert(
                crate::manifest::contract::injected_columns::BLOCK_HASH.to_string(),
                EthereumSqlTypeWrapper::StringChar(format!("{:?}", B256::ZERO)),
            );
            columns.insert(
                crate::manifest::contract::injected_columns::CONTRACT_ADDRESS.to_string(),
                EthereumSqlTypeWrapper::Address(contract_address),
            );

            all_rows.push(TableRowData {
                columns,
                network: task.network.clone(),
                // Cron rows are not chain logs. An empty hash skips the
                // idempotency claim so each scheduled run still applies.
                tx_hash: String::new(),
                log_index: 0,
                block_number: 0,
            });
        }

        if all_rows.is_empty() {
            debug!("No rows extracted for cron operation on table '{}', skipping", task.table.name);
            continue;
        }

        // Execute the operation for all rows
        #[cfg(feature = "postgres")]
        if let Some(postgres) = &postgres {
            super::tables::execute_postgres_operation_internal(
                postgres,
                &task.full_table_name,
                &task.table,
                operation,
                &all_rows,
                None, // No SQL condition for cron
            )
            .await?;
        }

        #[cfg(feature = "clickhouse")]
        if let Some(clickhouse) = &clickhouse {
            super::tables::execute_clickhouse_operation_internal(
                clickhouse,
                &task.full_table_name,
                &task.table,
                operation,
                &all_rows,
            )
            .await?;
        }
    }

    let addr_info = if task.factory_config.is_some() {
        format!(" ({} addresses)", addresses.len())
    } else {
        String::new()
    };
    info!(
        "Cron operations completed for table '{}' on network '{}' at block {}{}",
        task.table.name, task.network, latest_block, addr_info
    );

    Ok(())
}

/// Extract value for cron operations (no event data available).
///
/// This is similar to `extract_value_from_event_async` but only supports:
/// - $call(...) - view function calls
/// - $contract - contract address
/// - $rindexer_* - built-in metadata
/// - Literals
async fn extract_cron_value(
    value_ref: &str,
    tx_metadata: &TxMetadata,
    contract_address: &Address,
    column_type: &ColumnType,
    provider: Option<&dyn ChainProvider>,
    network: &str,
) -> Option<EthereumSqlTypeWrapper> {
    // Handle $call(...) - view function calls
    if value_ref.starts_with("$call(") {
        let provider = provider?;
        // Use existing view call infrastructure from tables module
        return super::tables::execute_view_call_for_cron(
            value_ref,
            tx_metadata,
            contract_address,
            column_type,
            provider,
            network,
        )
        .await;
    }

    // Handle $contract - contract address
    if value_ref == "$contract" {
        return Some(EthereumSqlTypeWrapper::Address(*contract_address));
    }

    // Handle $rindexer_* built-ins
    if let Some(field_name) = value_ref.strip_prefix('$') {
        return match field_name {
            "rindexer_block_number" => Some(u64_to_wrapper(tx_metadata.block_number, column_type)),
            "rindexer_block_timestamp" | "rindexer_timestamp" => {
                cron_timestamp(tx_metadata.block_timestamp?, column_type)
            }
            "rindexer_tx_hash" => {
                Some(EthereumSqlTypeWrapper::StringChar(format!("{:?}", tx_metadata.tx_hash)))
            }
            "rindexer_block_hash" => {
                Some(EthereumSqlTypeWrapper::StringChar(format!("{:?}", tx_metadata.block_hash)))
            }
            "rindexer_contract_address" => {
                Some(EthereumSqlTypeWrapper::Address(tx_metadata.contract_address))
            }
            _ => {
                // Unknown $ reference - this shouldn't happen after validation
                warn!("Unknown cron value reference: {}", value_ref);
                None
            }
        };
    }

    // Handle literal values
    super::tables::parse_literal_value_for_column(value_ref, column_type)
}

/// Extract value for cron operations synchronously (no RPC calls).
///
/// This handles all non-$call values:
/// - $contract - contract address
/// - $rindexer_* - built-in metadata
/// - Literals
fn extract_cron_value_sync(
    value_ref: &str,
    tx_metadata: &TxMetadata,
    contract_address: &Address,
    column_type: &ColumnType,
) -> Option<EthereumSqlTypeWrapper> {
    // $call requires async - should not be passed here
    if value_ref.starts_with("$call(") {
        return None;
    }

    // Handle $contract - contract address
    if value_ref == "$contract" {
        return Some(EthereumSqlTypeWrapper::Address(*contract_address));
    }

    // Handle $rindexer_* built-ins
    if let Some(field_name) = value_ref.strip_prefix('$') {
        return match field_name {
            "rindexer_block_number" => Some(u64_to_wrapper(tx_metadata.block_number, column_type)),
            "rindexer_block_timestamp" | "rindexer_timestamp" => {
                cron_timestamp(tx_metadata.block_timestamp?, column_type)
            }
            "rindexer_tx_hash" => {
                Some(EthereumSqlTypeWrapper::StringChar(format!("{:?}", tx_metadata.tx_hash)))
            }
            "rindexer_block_hash" => {
                Some(EthereumSqlTypeWrapper::StringChar(format!("{:?}", tx_metadata.block_hash)))
            }
            "rindexer_contract_address" => {
                Some(EthereumSqlTypeWrapper::Address(tx_metadata.contract_address))
            }
            _ => {
                // Unknown $ reference
                None
            }
        };
    }

    // Handle literal values
    super::tables::parse_literal_value_for_column(value_ref, column_type)
}

/// Converts the timestamp of a cron operation to the wrapper of its column type. A column that holds
/// text or bytes keeps the date.
fn cron_timestamp(epoch: U256, column_type: &ColumnType) -> Option<EthereumSqlTypeWrapper> {
    let date = DateTime::from_timestamp(epoch.to::<i64>(), 0)?;

    Some(match column_type {
        // The text that ClickHouse stores for a `DateTime`
        ColumnType::String => {
            EthereumSqlTypeWrapper::String(date.format("%Y-%m-%dT%H:%M:%S").to_string())
        }
        ColumnType::Bytes | ColumnType::Bytes32 | ColumnType::Address => {
            EthereumSqlTypeWrapper::DateTime(date)
        }
        _ => uint_to_wrapper(epoch, column_type),
    })
}

/// Check if any tables in the manifest have cron triggers.
pub fn manifest_has_cron_tables(manifest: &Manifest) -> bool {
    manifest.contracts.iter().filter_map(|c| c.tables.as_ref()).flatten().any(|t| t.has_cron())
}

#[cfg(test)]
mod cron_value_tests {
    use super::*;

    /// The values of a live and of a historical run.
    async fn values(field: &str, column_type: &ColumnType) -> [EthereumSqlTypeWrapper; 2] {
        let address = Address::ZERO;
        let meta = TxMetadata {
            block_number: 20_000_000,
            block_timestamp: Some(U256::from(1700000000u64)),
            tx_hash: B256::ZERO,
            block_hash: B256::ZERO,
            contract_address: address,
            log_index: U256::ZERO,
            tx_index: 0,
        };

        [
            extract_cron_value(field, &meta, &address, column_type, None, "ethereum").await,
            extract_cron_value_sync(field, &meta, &address, column_type),
        ]
        .map(Option::unwrap)
    }

    #[tokio::test]
    async fn built_in_numbers_have_the_type_of_their_column() {
        for field in ["$rindexer_block_number", "$rindexer_block_timestamp", "$rindexer_timestamp"]
        {
            for column_type in
                [ColumnType::Uint64, ColumnType::Uint256, ColumnType::String, ColumnType::Timestamp]
            {
                for value in values(field, &column_type).await {
                    let matches_column = match column_type {
                        ColumnType::Uint64 => matches!(value, EthereumSqlTypeWrapper::U64BigInt(_)),
                        ColumnType::Uint256 => {
                            matches!(value, EthereumSqlTypeWrapper::U256Numeric(_))
                        }
                        ColumnType::String => matches!(value, EthereumSqlTypeWrapper::String(_)),
                        _ => matches!(value, EthereumSqlTypeWrapper::DateTime(_)),
                    };
                    assert!(matches_column, "{field} in a {column_type:?} column: {value:?}");
                }
            }
        }
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn timestamps_keep_their_date_in_clickhouse_text_columns() {
        for field in ["$rindexer_block_timestamp", "$rindexer_timestamp"] {
            for column_type in [ColumnType::String, ColumnType::Bytes, ColumnType::Bytes32] {
                for value in values(field, &column_type).await {
                    assert_eq!(
                        value.to_clickhouse_value(),
                        "'2023-11-14T22:13:20'",
                        "{field} in a {column_type:?} column"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod cron_parsing_tests {
    //! Locks down the croner contract we depend on, in particular the v2→v3
    //! migration. Our user-facing docs (`documentation/.../tables/index.mdx`)
    //! only advertise standard 5-field cron expressions and reference these
    //! examples verbatim:
    //!
    //!   - `"*/5 * * * *"` — every 5 minutes
    //!   - `"0 * * * *"`   — every hour at minute 0
    //!
    //! These tests pin (a) parsing of the documented surface and (b) the
    //! `find_next_occurrence` semantics the scheduler relies on at runtime.
    //!
    //! v3 default-config note: croner 3.0 widened the parser to also accept
    //! 7-field patterns with an optional year — patterns that errored under
    //! v2. We assert the new behavior explicitly so any future revert is
    //! caught.
    //!
    //! TODO: extend coverage if/when documentation/.../tables/index.mdx
    //! starts advertising additional shorthands (e.g. `@hourly`, `@daily`,
    //! 6-field with seconds, the new v3 7-field-with-year shape). Today the
    //! docs only show the two 5-field examples covered here.
    use chrono::{DateTime, TimeZone, Utc};

    fn parse(expr: &str) -> Result<croner::Cron, croner::errors::CronError> {
        expr.parse::<croner::Cron>()
    }

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, s).unwrap()
    }

    // ---- Parsing: documented patterns ---------------------------------------

    #[test]
    fn docs_example_every_5_minutes_parses() {
        // Verbatim from documentation/.../tables/index.mdx.
        assert!(parse("*/5 * * * *").is_ok());
    }

    #[test]
    fn docs_example_hourly_parses() {
        // Verbatim from documentation/.../tables/index.mdx.
        assert!(parse("0 * * * *").is_ok());
    }

    // ---- Parsing: full 5-field surface --------------------------------------

    #[test]
    fn five_field_basic_patterns_parse() {
        for expr in [
            "* * * * *",          // every minute
            "0 0 * * *",          // midnight daily
            "30 2 * * *",         // 02:30 daily
            "0 12 1 * *",         // noon on day 1 of every month
            "0 9 * * 1-5",        // 09:00 on weekdays (numeric range)
            "0 9 * * MON-FRI",    // 09:00 on weekdays (named range)
            "*/15 * * * *",       // every 15 minutes (step)
            "0,15,30,45 * * * *", // every quarter hour (list)
            "0 0 1,15 * *",       // 1st & 15th at midnight (DOM list)
            "0 0 * 1,7 *",        // Jan & Jul at midnight (month list)
            "0 0 * 1-3 *",        // Jan-Mar at midnight (month range)
            "59 23 31 12 *",      // last minute of the year
        ] {
            assert!(parse(expr).is_ok(), "expected `{expr}` to parse");
        }
    }

    #[test]
    fn invalid_patterns_reject() {
        for expr in [
            "",            // empty
            "not a cron",  // garbage
            "60 * * * *",  // minute out of range (0-59)
            "* 24 * * *",  // hour out of range (0-23)
            "* * 32 * *",  // DOM out of range (1-31)
            "* * * 13 *",  // month out of range (1-12)
            "* * * * 8",   // DOW out of range (0-7 / 0-6 with both Sun)
            "* * *",       // too few fields
            "*/0 * * * *", // zero step is nonsense
        ] {
            assert!(parse(expr).is_err(), "expected `{expr}` to fail to parse");
        }
    }

    // ---- Parsing: 6- and 7-field shapes -------------------------------------

    #[test]
    fn six_field_with_seconds_parses() {
        // 6-field (with seconds) was supported in v2 and remains valid in v3.
        assert!(parse("0 */5 * * * *").is_ok());
        assert!(parse("30 0 12 * * *").is_ok());
    }

    #[test]
    fn seven_field_with_year_parses_in_v3() {
        // Behavior change vs. croner v2: the 7-field pattern (seconds + year)
        // was rejected by v2 and is now accepted by default in v3.
        // We don't advertise this in docs, but we lock in the new parser
        // behavior so a future regression is caught.
        assert!(
            parse("0 30 23 * * FRI 2026-2030").is_ok(),
            "croner v3 default config should accept 7-field patterns with year",
        );
    }

    // ---- Runtime: find_next_occurrence --------------------------------------

    #[test]
    fn next_occurrence_every_5_minutes() {
        // From 12:01:00 the next */5 boundary is 12:05:00.
        let cron = parse("*/5 * * * *").unwrap();
        let now = at(2026, 5, 1, 12, 1, 0);
        let next = cron.find_next_occurrence(&now, false).unwrap();
        assert_eq!(next, at(2026, 5, 1, 12, 5, 0));
    }

    #[test]
    fn next_occurrence_hourly_on_zero() {
        // From 14:30:00 the next "0 * * * *" boundary is 15:00:00.
        let cron = parse("0 * * * *").unwrap();
        let now = at(2026, 5, 1, 14, 30, 0);
        let next = cron.find_next_occurrence(&now, false).unwrap();
        assert_eq!(next, at(2026, 5, 1, 15, 0, 0));
    }

    #[test]
    fn next_occurrence_weekday_morning() {
        // 0 9 * * MON-FRI from a Saturday should land on the following Monday.
        let cron = parse("0 9 * * MON-FRI").unwrap();
        // 2026-05-02 is a Saturday.
        let saturday = at(2026, 5, 2, 12, 0, 0);
        let next = cron.find_next_occurrence(&saturday, false).unwrap();
        // Monday 2026-05-04 09:00:00 UTC.
        assert_eq!(next, at(2026, 5, 4, 9, 0, 0));
    }

    #[test]
    fn next_occurrence_inclusive_flag_returns_now_when_matching() {
        // The `inclusive=true` flag: if `now` itself matches, return `now`.
        // The scheduler currently passes `inclusive=false`, but we lock in
        // both semantics so a flip in croner defaults would surface here.
        let cron = parse("0 * * * *").unwrap();
        let on_the_hour = at(2026, 5, 1, 14, 0, 0);
        assert_eq!(cron.find_next_occurrence(&on_the_hour, true).unwrap(), on_the_hour);
        // With `inclusive=false`, we should advance to the next hour.
        assert_eq!(
            cron.find_next_occurrence(&on_the_hour, false).unwrap(),
            at(2026, 5, 1, 15, 0, 0),
        );
    }

    #[test]
    fn next_occurrence_advances_across_month_boundary() {
        // "0 0 1 * *" from 31 Jan 2026 23:59:59 should jump to 1 Feb 2026 00:00.
        let cron = parse("0 0 1 * *").unwrap();
        let now = at(2026, 1, 31, 23, 59, 59);
        let next = cron.find_next_occurrence(&now, false).unwrap();
        assert_eq!(next, at(2026, 2, 1, 0, 0, 0));
    }

    #[test]
    fn next_occurrence_advances_across_year_boundary() {
        // From 31 Dec 2026 23:55, `*/10 * * * *` next fires at 1 Jan 2027 00:00.
        let cron = parse("*/10 * * * *").unwrap();
        let now = at(2026, 12, 31, 23, 55, 0);
        let next = cron.find_next_occurrence(&now, false).unwrap();
        assert_eq!(next, at(2027, 1, 1, 0, 0, 0));
    }
}
