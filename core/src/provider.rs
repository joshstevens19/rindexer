use crate::adaptive_concurrency::ADAPTIVE_CONCURRENCY;
use crate::notifications::ChainStateNotification;
use alloy::network::{AnyNetwork, AnyRpcBlock, AnyTransactionReceipt};
use alloy::rpc::types::{Filter, ValueOrArray};
#[cfg(test)]
use alloy::transports::mock::Asserter;
use alloy::{
    eips::{BlockId, BlockNumberOrTag},
    primitives::{Address, Bytes, TxHash, B256, U256, U64},
    providers::{
        ext::TraceApi,
        fillers::{BlobGasFiller, ChainIdFiller, FillProvider, GasFiller, JoinFill, NonceFiller},
        Identity, IpcConnect, Provider, ProviderBuilder, RootProvider,
    },
    rpc::{
        client::RpcClient,
        types::{
            trace::parity::{
                Action, CallAction, CallType, LocalizedTransactionTrace, TransactionTrace,
            },
            Log,
        },
    },
    transports::{
        http::{
            reqwest::{header::HeaderMap, Client, Error as ReqwestError},
            Http,
        },
        layers::RetryBackoffLayer,
        RpcError, TransportErrorKind,
    },
};
use alloy_chains::{Chain, NamedChain};
use futures::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashSet;
use std::fmt::Debug;
use std::future::IntoFuture;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::sync::{broadcast::Sender, Mutex, Semaphore};
use tokio::task::JoinError;
use tower::Layer;
use tracing::{debug, debug_span, error, info, warn, Instrument};
use url::Url;

use async_trait::async_trait;

use crate::endpoint_failover::{
    redact_rpc_url, rpc_endpoint_event_sender, spawn_lag_prober, EndpointHealth,
    EndpointHealthSnapshot, FailoverService, FailoverState, PROBE_INTERVAL,
};
use crate::helpers::chunk_hashset;
use crate::indexer::reorg::reorg_safe_distance_for_chain;
use crate::indexer::tip_logs::{BlockLinks, BlockLogsSource, SharedTipLogs, SharedTipLogsSettings};
use crate::layer_extensions::{RpcLoggingLayer, RpcLoggingService};
use crate::manifest::network::{AddressFiltering, BlockPollFrequency};
use crate::metrics::rpc as rpc_metrics;
use crate::{event::RindexerEventFilter, manifest::core::Manifest};

/// Trait abstracting the chain-facing RPC operations that rindexer needs.
///
/// `JsonRpcCachedProvider` is the production implementation (with caching,
/// batching, metrics, etc.).  Tests can supply a [`MockChainProvider`] that
/// returns canned data without touching the network.
// `async_trait` expands every `async fn` into a `#[must_use]` boxed future; the methods already
// return `Result`, which clippy on Rust 1.99 reports as a double `must_use`.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait ChainProvider: Send + Sync + Debug {
    fn chain(&self) -> Chain;
    fn max_block_range(&self) -> Option<U64>;
    fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>>;

    /// Signal from the indexing loops that the active rpc endpoint looks
    /// unhealthy (stalled chain tip, repeated `get_latest_block` failures).
    /// Providers backed by a failover transport mark the endpoint degraded
    /// and switch to an alternative when one exists; the default is a no-op.
    fn flag_active_endpoint_degraded(&self, _reason: &str) {}

    /// Monotonic count of endpoint failovers performed by the underlying
    /// transport since boot. The indexing loops poll this to notice a switch
    /// and reset endpoint-specific state (block range shrink state, the
    /// reorg hash window). Always 0 for single-endpoint providers.
    fn endpoint_switches(&self) -> u64 {
        0
    }

    /// Per-endpoint health snapshots (active endpoint, gate state, chain-id
    /// verification status, observed tip, last error) for the transport
    /// backing this provider. Urls are credential-redacted. Empty for
    /// providers without a failover transport (IPC/reth, mocks).
    fn rpc_health(&self) -> Vec<EndpointHealthSnapshot> {
        Vec::new()
    }

    /// How long the provider may cache the latest block; zero means no caching.
    fn block_poll_frequency(&self) -> Duration {
        Duration::ZERO
    }

    /// The network's shared tip-block log cache; `None` keeps the per-stream tip `eth_getLogs`.
    fn shared_tip_logs(&self) -> Option<Arc<SharedTipLogs>> {
        None
    }

    async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError>;
    async fn get_block_number(&self) -> Result<U64, ProviderError>;
    async fn get_logs(&self, event_filter: &RindexerEventFilter)
        -> Result<Vec<Log>, ProviderError>;
    async fn get_block_by_number_batch(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError>;
    async fn get_block_by_number_batch_with_size(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
        rpc_batch_size: Option<usize>,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError>;
    async fn get_tx_receipts_batch(
        &self,
        hashes: &[TxHash],
    ) -> Result<Vec<AnyTransactionReceipt>, ProviderError>;
    async fn trace_block(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError>;
    async fn debug_trace_block_by_number(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError>;
    async fn eth_call(
        &self,
        to: Address,
        data: Bytes,
        block_number: u64,
    ) -> Result<String, ProviderError>;
    async fn eth_call_latest(&self, to: Address, data: Bytes) -> Result<String, ProviderError>;
}

/// An alias type for a complex alloy Provider
pub type RindexerProvider = FillProvider<
    JoinFill<
        Identity,
        JoinFill<GasFiller, JoinFill<BlobGasFiller, JoinFill<NonceFiller, ChainIdFiller>>>,
    >,
    RootProvider<AnyNetwork>,
    AnyNetwork,
>;

// RPC providers have maximum supported addresses that can be provided in a filter
// We play safe and limit to 1000 by default, but that can be overridden in the configuration
const DEFAULT_RPC_SUPPORTED_ACCOUNT_FILTERS: usize = 1000;

/// Maximum RPC batching size available for the provider.
pub const RPC_CHUNK_SIZE: usize = 1000;

/// Maximum retries the transport-level retry layer performs on retryable
/// (rate-limit shaped) errors before surfacing the error.
///
/// This used to be 5000, which meant a sick endpoint could spin inside the
/// retry layer for hours and neither the failover transport nor the indexing
/// loops (which have their own recovery: range halving, 1s poll retries)
/// ever saw the error. Kept in single digits so persistent failure surfaces
/// quickly; the failover layer owns persistence across endpoints.
pub(crate) const MAX_RATE_LIMIT_RETRIES: u32 = 5;

// Compile-time guard on the retune: single digits or the failover layer and
// the indexing loops never see persistent endpoint failure.
const _: () = assert!(MAX_RATE_LIMIT_RETRIES <= 9);

/// Recommended chunk sizes for batch RPC requests.
/// See: https://www.alchemy.com/docs/best-practices-when-using-alchemy#2-avoid-high-batch-cardinality
pub const RECOMMENDED_RPC_CHUNK_SIZE: usize = 50;

#[derive(Debug)]
pub struct JsonRpcCachedProvider {
    provider: Arc<RindexerProvider>,
    client: RpcClient,
    cache: Mutex<Option<(Instant, Arc<AnyRpcBlock>)>>,
    is_zk_chain: bool,
    pub chain: Chain,
    /// The network name as configured in `rindexer.yaml` (`networks[].name`). Used as the
    /// `network` label on RPC metrics so it matches the indexing metrics, instead of alloy's
    /// `Chain::to_string()` which resolves to a built-in name (e.g. `arbitrum`) for known chains
    /// and the numeric chain id for unknown ones. See issue #462.
    network_name: String,
    block_poll_frequency: Option<BlockPollFrequency>,
    address_filtering: Option<AddressFiltering>,
    pub max_block_range: Option<U64>,
    pub chain_state_notification: Option<Sender<ChainStateNotification>>,
    /// Present when the provider dials more than one HTTP endpoint through
    /// the failover transport. `None` for IPC/reth and single-purpose mock
    /// providers.
    failover: Option<Arc<FailoverState>>,
    shared_tip_logs: Option<Arc<SharedTipLogs>>,
}

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("Failed to make rpc request: {0}")]
    RequestFailed(#[from] RpcError<TransportErrorKind>),

    #[error("Failed to make batched rpc request: {0}")]
    BatchRequestFailed(#[from] JoinError),

    #[error("Failed to serialize rpc request data: {0}")]
    SerializationError(#[from] serde_json::Error),

    #[error("Unknown error: {0}")]
    CustomError(String),
}

/// TODO: This is a temporary type until we migrate to alloy
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WrappedLog {
    #[serde(flatten)]
    pub inner: Log,
    #[serde(rename = "blockTimestamp")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_timestamp: Option<U256>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceCall {
    pub from: Address,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas: Option<String>,
    #[serde(rename = "gasUsed")]
    pub gas_used: U256,
    pub to: Option<Address>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub input: Bytes,
    #[serde(default)]
    pub value: U256,
    #[serde(rename = "type")]
    pub typ: String,
    #[serde(default)]
    pub calls: Vec<TraceCall>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceCallFrame {
    /// Zksync chains do not return `tx_hash` in their call trace response.
    #[serde(rename = "txHash")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_hash: Option<TxHash>,
    pub result: TraceCall,
}

/// A faster than network-call method for determining if a chain is Zk-Rollup.
fn is_known_zk_evm_compatible_chain(chain: Chain) -> Option<bool> {
    if let Some(name) = chain.named() {
        match name {
            // Known zkEVM-compatible chains
            NamedChain::Lens
            | NamedChain::ZkSync
            | NamedChain::Sophon
            | NamedChain::Abstract
            | NamedChain::Scroll
            | NamedChain::Linea => Some(true),

            // Known non-zkEVM chains
            NamedChain::Mainnet
            | NamedChain::Sepolia
            | NamedChain::Arbitrum
            | NamedChain::Soneium
            | NamedChain::Avalanche
            | NamedChain::Polygon
            | NamedChain::Hyperliquid
            | NamedChain::Blast
            | NamedChain::World
            | NamedChain::Unichain
            | NamedChain::Base
            | NamedChain::Optimism
            | NamedChain::ApeChain
            | NamedChain::BinanceSmartChain
            | NamedChain::Fantom
            | NamedChain::Cronos
            | NamedChain::Gnosis
            | NamedChain::BaseSepolia
            | NamedChain::Sonic
            | NamedChain::Metis
            | NamedChain::Celo
            | NamedChain::Plasma => Some(false),

            // Fallback for unknown chains
            _ => None,
        }
    } else {
        None
    }
}

impl JsonRpcCachedProvider {
    /// The configured `networks[].name` for this provider, used as the `network` label on RPC
    /// metrics so it stays consistent with the indexing metrics (#462).
    pub fn network_name(&self) -> &str {
        &self.network_name
    }

    /// Return a duration for block poll caching based on user configuration.
    fn block_poll_frequency(&self) -> Duration {
        let Some(block_poll_frequency) = self.block_poll_frequency else {
            return Duration::from_millis(50);
        };

        match block_poll_frequency {
            BlockPollFrequency::Rapid => Duration::from_millis(50),
            BlockPollFrequency::PollRateMs { millis } => Duration::from_millis(millis),
            BlockPollFrequency::Division { divisor } => self
                .chain
                .average_blocktime_hint()
                .and_then(|t| t.checked_div(divisor))
                .unwrap_or(Duration::from_millis(50)),
            BlockPollFrequency::RpcOptimized => self
                .chain
                .average_blocktime_hint()
                .and_then(|t| t.checked_div(3))
                .map(|t| t.max(Duration::from_millis(500)))
                .unwrap_or(Duration::from_millis(1000)),
        }
    }

    #[tracing::instrument(skip_all)]
    pub async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError> {
        let mut cache_guard = self.cache.lock().await;
        let cache_time = self.block_poll_frequency();

        // Fetches the latest block only if it is likely that a new block has been produced for
        // this specific network. Consider this to be equal to half the block-time.
        //
        // If we want to reduce RPC calls further at the cost of we could consider indexing delay we
        // could set this to block-time directly.
        if let Some((timestamp, block)) = &*cache_guard {
            if timestamp.elapsed() < cache_time {
                return Ok(Some(Arc::clone(block)));
            }
        }

        let start = Instant::now();
        let network = self.network_name.as_str();

        let result = self
            .provider
            .get_block(BlockId::Number(BlockNumberOrTag::Latest))
            .into_future()
            .instrument(debug_span!("fetching latest block", name = ?self.chain.named()))
            .await;

        // Record RPC metrics for both success and failure (only when we actually call RPC, not from cache)
        let duration = start.elapsed().as_secs_f64();
        rpc_metrics::record_rpc_request(network, "eth_getBlockByNumber", result.is_ok(), duration);

        // Now propagate the error if any
        let latest_block = result?;

        if let Some(block) = latest_block {
            let arc_block = Arc::new(block);
            *cache_guard = Some((Instant::now(), Arc::clone(&arc_block)));
            return Ok(Some(arc_block));
        } else {
            *cache_guard = None;
        }

        Ok(None)
    }

    #[tracing::instrument(skip_all)]
    pub async fn get_block_number(&self) -> Result<U64, ProviderError> {
        let number = self.provider.get_block_number().await?;
        Ok(U64::from(number))
    }

    /// Prefer using `trace_block` where possible as it returns more information.
    ///
    /// The current ethers version does not allow batching, we should upgrade to alloy.
    ///
    /// # Example of `alloy` supported fetch
    ///
    /// ```rs
    ///  let options = if self.is_zk_chain {
    ///       GethDebugTracingOptions::call_tracer(CallConfig::default())
    ///   } else {
    ///       GethDebugTracingOptions::call_tracer(CallConfig::default().only_top_call())
    ///   };
    ///
    ///   let valid_traces = self.provider.debug_trace_block_by_number(
    ///       BlockNumberOrTag::Number(block_number.as_limbs()[0]),
    ///       options,
    ///   ).await?;
    /// ```
    #[tracing::instrument(skip_all)]
    pub async fn debug_trace_block_by_number(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        // TODO: Consider the need to use `arbtrace_block` for early arbitrum blocks?
        let block = json!(serde_json::to_string_pretty(&block_number)?.replace("\"", ""));
        let options = if self.is_zk_chain {
            json!({ "tracer": "callTracer" })
        } else {
            json!({ "tracer": "callTracer", "tracerConfig": { "onlyTopCall": true } })
        };

        let valid_traces: Vec<TraceCallFrame> =
            self.provider.raw_request("debug_traceBlockByNumber".into(), [block, options]).await?;

        let mut flattened_calls = Vec::new();

        for trace in valid_traces {
            flattened_calls.push(TraceCallFrame {
                tx_hash: trace.tx_hash,
                result: TraceCall { calls: vec![], ..trace.result },
            });

            let mut stack = vec![];
            stack.extend(trace.result.calls.into_iter());

            while let Some(call) = stack.pop() {
                flattened_calls.push(TraceCallFrame {
                    tx_hash: None,
                    result: TraceCall { calls: vec![], ..call },
                });
                stack.extend(call.calls.into_iter());
            }
        }

        let traces = flattened_calls
            .into_iter()
            .filter_map(|frame| {
                // It's not clear in what situation this is None, but it does happen so it's
                // better to avoid deserialization errors for now and remove them from the list.
                //
                // We know they cannot be a valid native token transfer.
                if let Some(to) = frame.result.to {
                    Some(LocalizedTransactionTrace {
                        trace: TransactionTrace {
                            action: Action::Call(CallAction {
                                from: frame.result.from,
                                to,
                                value: frame.result.value,
                                gas: frame
                                    .result
                                    .gas
                                    .and_then(|a| {
                                        U64::from_str_radix(a.trim_start_matches("0x"), 16).ok()
                                    })
                                    .unwrap_or_default()
                                    .as_limbs()[0],
                                input: frame.result.input,
                                call_type: CallType::Call,
                            }),
                            result: None,
                            trace_address: vec![],
                            subtraces: 0,
                            error: frame.result.error,
                        },
                        transaction_hash: frame.tx_hash,
                        transaction_position: None, // not provided by debug_trace
                        block_number: Some(block_number.as_limbs()[0]),
                        block_hash: None, // not provided by debug_trace
                    })
                } else {
                    None
                }
            })
            .collect();

        Ok(traces)
    }

    /// Request `trace_block` information. This currently does not support batched multi-calls.
    #[tracing::instrument(skip_all)]
    pub async fn trace_block(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        let traces = self
            .provider
            .trace_block(BlockId::Number(BlockNumberOrTag::Number(block_number.as_limbs()[0])))
            .await?;

        Ok(traces)
    }

    /// Makes an `eth_call` request at a specific block for view function calls.
    ///
    /// # Arguments
    /// * `to` - The contract address to call
    /// * `data` - The encoded calldata
    /// * `block_number` - The block number at which to execute the call
    ///
    /// # Returns
    /// The raw hex-encoded result bytes from the call
    #[tracing::instrument(skip_all)]
    pub async fn eth_call(
        &self,
        to: Address,
        data: Bytes,
        block_number: u64,
    ) -> Result<String, ProviderError> {
        let result: String = self
            .provider
            .raw_request(
                "eth_call".into(),
                (
                    json!({
                        "to": format!("{:?}", to),
                        "data": format!("0x{}", hex::encode(&data)),
                    }),
                    format!("0x{:x}", block_number),
                ),
            )
            .await?;

        Ok(result)
    }

    /// Executes eth_call at the "latest" block.
    /// Use this for immutable data (symbol, decimals, name) that doesn't change.
    #[tracing::instrument(skip_all)]
    pub async fn eth_call_latest(&self, to: Address, data: Bytes) -> Result<String, ProviderError> {
        let result: String = self
            .provider
            .raw_request(
                "eth_call".into(),
                (
                    json!({
                        "to": format!("{:?}", to),
                        "data": format!("0x{}", hex::encode(&data)),
                    }),
                    "latest",
                ),
            )
            .await?;

        Ok(result)
    }

    /// Fetches blocks in concurrent rpc batches.
    #[tracing::instrument(skip_all, fields(len = block_numbers.len()))]
    pub async fn get_block_by_number_batch(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        self.get_block_by_number_batch_with_size(block_numbers, include_txs, None).await
    }

    /// Fetch blocks by number in a batch RPC call with configurable batch size.
    /// If `rpc_batch_size` is None, uses the adaptive batch size (auto-scales on rate limits).
    pub async fn get_block_by_number_batch_with_size(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
        rpc_batch_size: Option<usize>,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        let chain_id = self.chain.id();
        // Use adaptive batch size (auto-scales down on rate limits for free nodes)
        let batch_size =
            rpc_batch_size.unwrap_or_else(|| ADAPTIVE_CONCURRENCY.current_batch_size());

        if block_numbers.is_empty() {
            return Ok(Vec::new());
        }

        let mut block_numbers = block_numbers.to_vec();
        block_numbers.dedup();

        // Max concurrency within an oversized batch request
        let semaphore = Arc::new(Semaphore::new(2));

        let futures = block_numbers
            .chunks(batch_size)
            .map(|chunk| {
                let client = self.client.clone();
                let owned_chunk = chunk.to_vec();
                let semaphore = semaphore.clone();

                tokio::spawn(async move {
                    let _permit = semaphore.acquire_owned().await.expect("Semaphore closed");
                    let mut batch = client.new_batch();
                    let mut request_futures = Vec::with_capacity(owned_chunk.len());

                    for block_num in owned_chunk {
                        let params = (BlockNumberOrTag::Number(block_num.to()), include_txs);
                        let call = batch.add_call("eth_getBlockByNumber", &params)?;
                        request_futures.push(call)
                    }

                    if let Err(e) = batch.send().await {
                        error!(
                            "Failed to send {} batch 'eth_getBlockByNumber' request for {}: {:?}",
                            request_futures.len(),
                            chain_id,
                            e
                        );
                        return Err(e);
                    }

                    // Use Option<AnyRpcBlock> to handle null responses (node doesn't have block)
                    let results: Vec<Option<AnyRpcBlock>> = try_join_all(request_futures).await?;
                    Ok(results)
                })
            })
            .collect::<Vec<_>>();

        let chunk_results: Vec<Result<Vec<Option<AnyRpcBlock>>, _>> = try_join_all(futures).await?;
        let results = chunk_results
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .flatten() // Filter out None values (blocks the node doesn't have)
            .collect();

        Ok(results)
    }

    /// Fetch tx receipts in a batch rpc call
    #[tracing::instrument(skip_all)]
    pub async fn get_tx_receipts_batch(
        &self,
        hashes: &[TxHash],
    ) -> Result<Vec<AnyTransactionReceipt>, ProviderError> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }

        // Use adaptive batch size (scales down on rate limits for free nodes)
        // Cap at RPC_CHUNK_SIZE for efficiency on paid nodes
        let batch_size =
            std::cmp::min(RPC_CHUNK_SIZE, ADAPTIVE_CONCURRENCY.current_batch_size() * 10);
        let futures = hashes
            .chunks(batch_size)
            .map(|chunk| {
                let client = self.client.clone();
                let owned_chunk = chunk.to_vec();

                tokio::spawn(async move {
                    let mut batch = client.new_batch();
                    let mut request_futures = Vec::with_capacity(owned_chunk.len());

                    for hash in owned_chunk {
                        let call = batch.add_call(
                            "eth_getTransactionReceipt",
                            &(
                                hash,
                                /* one element tuple from dangling comma */
                            ),
                        )?;
                        request_futures.push(call)
                    }

                    if let Err(e) = batch.send().await {
                        error!("Failed to send batch tx receipt request: {:?}", e);
                        return Err(e);
                    }

                    try_join_all(request_futures).await
                })
            })
            .collect::<Vec<_>>();

        let chunk_results: Vec<Result<Vec<AnyTransactionReceipt>, _>> =
            try_join_all(futures).await?;
        let results = chunk_results
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect();

        Ok(results)
    }

    #[tracing::instrument(skip_all)]
    pub async fn get_logs(
        &self,
        event_filter: &RindexerEventFilter,
    ) -> Result<Vec<Log>, ProviderError> {
        let start = Instant::now();
        let network = self.network_name.as_str();

        let addresses = event_filter.contract_addresses().await;

        let base_filter = Filter::new()
            .event_signature(event_filter.event_signature())
            .topic1(event_filter.topic1())
            .topic2(event_filter.topic2())
            .topic3(event_filter.topic3())
            .from_block(event_filter.from_block())
            .to_block(event_filter.to_block());

        let logs = match addresses {
            // no addresses, which means nothing to get
            // different rpc providers implement an empty array differently,
            // therefore, we assume an empty addresses array means no events to fetch
            Some(addresses) if addresses.is_empty() => Ok(vec![]),
            Some(addresses) => match self.address_filtering {
                Some(AddressFiltering::InMemory) => {
                    self.get_logs_for_address_in_memory(&base_filter, addresses).await
                }
                Some(AddressFiltering::MaxAddressPerGetLogsRequest(
                    max_address_per_get_logs_request,
                )) => {
                    self.get_logs_for_address_in_batches(
                        &base_filter,
                        addresses,
                        max_address_per_get_logs_request,
                    )
                    .await
                }
                None => {
                    self.get_logs_for_address_in_batches(
                        &base_filter,
                        addresses,
                        DEFAULT_RPC_SUPPORTED_ACCOUNT_FILTERS,
                    )
                    .await
                }
            },
            None => Ok(self.provider.get_logs(&base_filter).await?),
        };

        // Record RPC metrics
        let duration = start.elapsed().as_secs_f64();
        rpc_metrics::record_rpc_request(network, "eth_getLogs", logs.is_ok(), duration);

        logs
    }

    /// Get logs by chunking addresses and fetching asynchronously in batches
    #[tracing::instrument(skip_all)]
    async fn get_logs_for_address_in_batches(
        &self,
        filter: &Filter,
        addresses: HashSet<Address>,
        chunk_size: usize,
    ) -> Result<Vec<Log>, ProviderError> {
        let address_chunks = chunk_hashset(addresses, chunk_size);

        let logs_futures = address_chunks.into_iter().map(|chunk| async move {
            let filter =
                filter.clone().address(ValueOrArray::Array(chunk.into_iter().collect::<Vec<_>>()));
            self.provider.get_logs(&filter).await
        });

        let mut logs = try_join_all(logs_futures).await?.concat();
        // Chunks can have different last matching blocks, so order them before callers read `last()`.
        logs.sort_unstable_by_key(|log| (log.block_number, log.transaction_index, log.log_index));

        Ok(logs)
    }

    /// Gets all logs for a given filter and then filters by addresses in memory
    #[tracing::instrument(skip_all)]
    async fn get_logs_for_address_in_memory(
        &self,
        filter: &Filter,
        addresses: HashSet<Address>,
    ) -> Result<Vec<Log>, ProviderError> {
        let logs = self.provider.get_logs(filter).await?;

        let filtered_logs =
            logs.into_iter().filter(|log| addresses.contains(&log.address())).collect::<Vec<_>>();

        Ok(filtered_logs)
    }

    pub fn get_inner_provider(&self) -> Arc<RindexerProvider> {
        Arc::clone(&self.provider)
    }

    pub fn get_chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
        self.chain_state_notification.clone()
    }

    /// Per-endpoint health snapshots for the failover transport backing this
    /// provider. Empty for single-endpoint (IPC/reth) providers.
    pub fn rpc_health(&self) -> Vec<EndpointHealthSnapshot> {
        self.failover.as_ref().map(|failover| failover.snapshot()).unwrap_or_default()
    }

    /// Monotonic count of endpoint failovers performed by the underlying
    /// transport since boot. Always 0 for single-endpoint providers.
    pub fn endpoint_switches(&self) -> u64 {
        self.failover.as_ref().map(|failover| failover.endpoint_switches()).unwrap_or(0)
    }

    /// Signal from the indexing loops that the active endpoint looks
    /// unhealthy (stalled chain tip, repeated `get_latest_block` failures).
    /// Marks the endpoint degraded and fails over when an alternative
    /// endpoint is available. No-op for single-endpoint providers.
    pub fn flag_active_endpoint_degraded(&self, reason: &str) {
        if let Some(failover) = &self.failover {
            failover.flag_active_degraded(reason);
        }
    }

    #[cfg(test)]
    pub fn mock(chain_id: u64) -> Arc<Self> {
        let (provider, _asserter) = Self::mock_with_asserter(chain_id);
        provider
    }

    /// Creates a mock provider backed by alloy's [`Asserter`] transport.
    ///
    /// Push canned JSON-RPC responses into the returned [`Asserter`] before
    /// calling provider methods — responses are consumed FIFO.
    ///
    /// ```rust,ignore
    /// let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
    /// asserter.push_success(&42u64); // next RPC call returns 42
    /// let num = provider.get_block_number().await.unwrap();
    /// ```
    #[cfg(test)]
    pub fn mock_with_asserter(chain_id: u64) -> (Arc<Self>, Asserter) {
        Self::mock_with_asserter_and_filtering(chain_id, None)
    }

    #[cfg(test)]
    pub fn mock_with_asserter_and_address_filtering(
        chain_id: u64,
        address_filtering: AddressFiltering,
    ) -> (Arc<Self>, Asserter) {
        Self::mock_with_asserter_and_filtering(chain_id, Some(address_filtering))
    }

    #[cfg(all(test, feature = "hypersync"))]
    pub fn mock_with_shared_tip_logs(
        chain_id: u64,
        shared_tip_logs: Arc<SharedTipLogs>,
    ) -> (Arc<Self>, Asserter) {
        let (cached, asserter) = Self::mock_with_asserter(chain_id);
        let mut cached = Arc::into_inner(cached).expect("a freshly built mock has one owner");
        cached.shared_tip_logs = Some(shared_tip_logs);
        (Arc::new(cached), asserter)
    }

    #[cfg(test)]
    fn mock_with_asserter_and_filtering(
        chain_id: u64,
        address_filtering: Option<AddressFiltering>,
    ) -> (Arc<Self>, Asserter) {
        let chain = Chain::from(chain_id);
        let asserter = Asserter::new();
        let client = RpcClient::mocked(asserter.clone());
        let provider =
            ProviderBuilder::new().network::<AnyNetwork>().connect_client(client.clone());
        let is_zk_chain = is_known_zk_evm_compatible_chain(chain).unwrap_or(false);

        let cached = Arc::new(Self {
            provider: Arc::new(provider),
            client,
            cache: Mutex::new(None),
            is_zk_chain,
            chain,
            network_name: chain.to_string(),
            block_poll_frequency: None,
            address_filtering,
            max_block_range: None,
            chain_state_notification: None,
            failover: None,
            shared_tip_logs: None,
        });

        (cached, asserter)
    }
}

/// The shared tip-block fetcher's source: one unfiltered `eth_getLogs` per block through the raw
/// provider, counted like every other `eth_getLogs`.
#[derive(Debug)]
pub struct RpcBlockLogsSource {
    network: String,
    provider: Arc<RindexerProvider>,
}

#[async_trait]
impl BlockLogsSource for RpcBlockLogsSource {
    async fn block_logs(&self, block: u64) -> Result<Vec<Log>, ProviderError> {
        let start = Instant::now();
        let filter = Filter::new().from_block(block).to_block(block);
        let logs = self.provider.get_logs(&filter).await.map_err(ProviderError::from);
        rpc_metrics::record_rpc_request(
            &self.network,
            "eth_getLogs",
            logs.is_ok(),
            start.elapsed().as_secs_f64(),
        );
        logs
    }

    async fn block_header(&self, hash: B256) -> Result<Option<BlockLinks>, ProviderError> {
        let start = Instant::now();
        let block = self.provider.get_block_by_hash(hash).await.map_err(ProviderError::from);
        rpc_metrics::record_rpc_request(
            &self.network,
            "eth_getBlockByHash",
            block.is_ok(),
            start.elapsed().as_secs_f64(),
        );
        Ok(block?.map(|block| BlockLinks {
            number: block.header.number,
            parent_hash: block.header.parent_hash,
            logs_bloom: block.header.logs_bloom,
        }))
    }
}

#[async_trait]
impl ChainProvider for JsonRpcCachedProvider {
    fn chain(&self) -> Chain {
        self.chain
    }

    fn max_block_range(&self) -> Option<U64> {
        self.max_block_range
    }

    fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
        self.chain_state_notification.clone()
    }

    fn flag_active_endpoint_degraded(&self, reason: &str) {
        JsonRpcCachedProvider::flag_active_endpoint_degraded(self, reason)
    }

    fn endpoint_switches(&self) -> u64 {
        JsonRpcCachedProvider::endpoint_switches(self)
    }

    fn rpc_health(&self) -> Vec<EndpointHealthSnapshot> {
        JsonRpcCachedProvider::rpc_health(self)
    }

    fn block_poll_frequency(&self) -> Duration {
        JsonRpcCachedProvider::block_poll_frequency(self)
    }

    fn shared_tip_logs(&self) -> Option<Arc<SharedTipLogs>> {
        self.shared_tip_logs.clone()
    }

    async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError> {
        self.get_latest_block().await
    }

    async fn get_block_number(&self) -> Result<U64, ProviderError> {
        self.get_block_number().await
    }

    async fn get_logs(
        &self,
        event_filter: &RindexerEventFilter,
    ) -> Result<Vec<Log>, ProviderError> {
        self.get_logs(event_filter).await
    }

    async fn get_block_by_number_batch(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        self.get_block_by_number_batch(block_numbers, include_txs).await
    }

    async fn get_block_by_number_batch_with_size(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
        rpc_batch_size: Option<usize>,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        self.get_block_by_number_batch_with_size(block_numbers, include_txs, rpc_batch_size).await
    }

    async fn get_tx_receipts_batch(
        &self,
        hashes: &[TxHash],
    ) -> Result<Vec<AnyTransactionReceipt>, ProviderError> {
        self.get_tx_receipts_batch(hashes).await
    }

    async fn trace_block(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        self.trace_block(block_number).await
    }

    async fn debug_trace_block_by_number(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        self.debug_trace_block_by_number(block_number).await
    }

    async fn eth_call(
        &self,
        to: Address,
        data: Bytes,
        block_number: u64,
    ) -> Result<String, ProviderError> {
        self.eth_call(to, data, block_number).await
    }

    async fn eth_call_latest(&self, to: Address, data: Bytes) -> Result<String, ProviderError> {
        self.eth_call_latest(to, data).await
    }
}

/// Blanket implementation so that `Arc<T>` can be used wherever `T: ChainProvider`.
///
/// This lets callers that hold `Arc<JsonRpcCachedProvider>` (or any other
/// `ChainProvider` impl) pass `&arc_value` to generic functions without
/// having to dereference manually.
#[async_trait]
impl<T: ChainProvider + ?Sized> ChainProvider for Arc<T> {
    fn chain(&self) -> Chain {
        (**self).chain()
    }

    fn max_block_range(&self) -> Option<U64> {
        (**self).max_block_range()
    }

    fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
        (**self).chain_state_notification()
    }

    fn flag_active_endpoint_degraded(&self, reason: &str) {
        (**self).flag_active_endpoint_degraded(reason)
    }

    fn endpoint_switches(&self) -> u64 {
        (**self).endpoint_switches()
    }

    fn rpc_health(&self) -> Vec<EndpointHealthSnapshot> {
        (**self).rpc_health()
    }

    fn block_poll_frequency(&self) -> Duration {
        (**self).block_poll_frequency()
    }

    fn shared_tip_logs(&self) -> Option<Arc<SharedTipLogs>> {
        (**self).shared_tip_logs()
    }

    async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError> {
        (**self).get_latest_block().await
    }

    async fn get_block_number(&self) -> Result<U64, ProviderError> {
        (**self).get_block_number().await
    }

    async fn get_logs(
        &self,
        event_filter: &RindexerEventFilter,
    ) -> Result<Vec<Log>, ProviderError> {
        (**self).get_logs(event_filter).await
    }

    async fn get_block_by_number_batch(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        (**self).get_block_by_number_batch(block_numbers, include_txs).await
    }

    async fn get_block_by_number_batch_with_size(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
        rpc_batch_size: Option<usize>,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        (**self)
            .get_block_by_number_batch_with_size(block_numbers, include_txs, rpc_batch_size)
            .await
    }

    async fn get_tx_receipts_batch(
        &self,
        hashes: &[TxHash],
    ) -> Result<Vec<AnyTransactionReceipt>, ProviderError> {
        (**self).get_tx_receipts_batch(hashes).await
    }

    async fn trace_block(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        (**self).trace_block(block_number).await
    }

    async fn debug_trace_block_by_number(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        (**self).debug_trace_block_by_number(block_number).await
    }

    async fn eth_call(
        &self,
        to: Address,
        data: Bytes,
        block_number: u64,
    ) -> Result<String, ProviderError> {
        (**self).eth_call(to, data, block_number).await
    }

    async fn eth_call_latest(&self, to: Address, data: Bytes) -> Result<String, ProviderError> {
        (**self).eth_call_latest(to, data).await
    }
}

/// A mock implementation of [`ChainProvider`] for testing.
///
/// Use the builder methods to configure canned responses, then pass to
/// functions that accept `impl ChainProvider`. Compiled unconditionally so
/// embedders (e.g. rflow) can drive registry/callback tests without a chain.
pub mod mock {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Blocks `get_logs` for ranges that start after a configured block until
    /// [`LogsHoldGate::release`]. Pipeline tests use this so a later batch cannot
    /// be coalesced into the batch that is still resolving a timestamp.
    #[derive(Debug)]
    pub struct LogsHoldGate {
        released: AtomicBool,
        notify: tokio::sync::Notify,
    }

    impl Default for LogsHoldGate {
        fn default() -> Self {
            Self::new()
        }
    }

    impl LogsHoldGate {
        pub fn new() -> Self {
            Self { released: AtomicBool::new(false), notify: tokio::sync::Notify::new() }
        }

        pub fn release(&self) {
            self.released.store(true, Ordering::Release);
            self.notify.notify_waiters();
        }

        async fn wait(&self) {
            loop {
                if self.released.load(Ordering::Acquire) {
                    return;
                }
                let notified = self.notify.notified();
                if self.released.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
            }
        }
    }

    #[derive(Debug)]
    pub struct MockChainProvider {
        chain: Chain,
        max_block_range: Option<U64>,
        logs: Vec<Log>,
        blocks: Vec<Arc<AnyRpcBlock>>,
        block_batches: Option<std::sync::Mutex<VecDeque<Vec<AnyRpcBlock>>>>,
        block_number: U64,
        receipts: Vec<AnyTransactionReceipt>,
        traces: Vec<LocalizedTransactionTrace>,
        flagged_endpoint_reasons: std::sync::Mutex<Vec<String>>,
        endpoint_switches: std::sync::atomic::AtomicU64,
        shared_tip_logs: Option<Arc<SharedTipLogs>>,
        head_limit: std::sync::atomic::AtomicU64,
        /// When set, `get_logs` whose `from_block` is strictly greater than this waits
        /// on `logs_gate`.
        logs_hold_after: Option<u64>,
        logs_gate: Option<Arc<LogsHoldGate>>,
    }

    impl MockChainProvider {
        pub fn new(chain_id: u64) -> Self {
            Self {
                chain: Chain::from(chain_id),
                max_block_range: None,
                logs: vec![],
                blocks: vec![],
                block_batches: None,
                block_number: U64::ZERO,
                receipts: vec![],
                traces: vec![],
                flagged_endpoint_reasons: std::sync::Mutex::new(vec![]),
                endpoint_switches: std::sync::atomic::AtomicU64::new(0),
                shared_tip_logs: None,
                head_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
                logs_hold_after: None,
                logs_gate: None,
            }
        }

        /// Hide blocks above `number` from `get_latest_block`, so a test can
        /// hold the head and then let new blocks land.
        pub fn set_head(&self, number: u64) {
            self.head_limit.store(number, std::sync::atomic::Ordering::Release);
        }

        /// Reasons passed to `flag_active_endpoint_degraded`, in call order.
        pub fn flagged_endpoint_reasons(&self) -> Vec<String> {
            self.flagged_endpoint_reasons.lock().expect("mutex poisoned").clone()
        }

        /// Simulate an endpoint failover on this provider (bumps the counter
        /// returned by `ChainProvider::endpoint_switches`).
        pub fn bump_endpoint_switches(&self) {
            self.endpoint_switches.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }

        pub fn with_block_number(mut self, n: u64) -> Self {
            self.block_number = U64::from(n);
            self
        }

        pub fn with_logs(mut self, logs: Vec<Log>) -> Self {
            self.logs = logs;
            self
        }

        pub fn with_blocks(mut self, blocks: Vec<AnyRpcBlock>) -> Self {
            self.blocks = blocks.into_iter().map(Arc::new).collect();
            self
        }

        /// Return successive block batches from `get_block_by_number_batch` calls.
        pub fn with_block_batches(mut self, batches: Vec<Vec<AnyRpcBlock>>) -> Self {
            self.block_batches = Some(std::sync::Mutex::new(batches.into_iter().collect()));
            self
        }

        pub fn with_traces(mut self, traces: Vec<LocalizedTransactionTrace>) -> Self {
            self.traces = traces;
            self
        }

        pub fn with_max_block_range(mut self, range: u64) -> Self {
            self.max_block_range = Some(U64::from(range));
            self
        }

        /// Hold `get_logs` for filters that start after `after` until `gate` is released.
        pub fn with_logs_hold_after(mut self, after: u64, gate: Arc<LogsHoldGate>) -> Self {
            self.logs_hold_after = Some(after);
            self.logs_gate = Some(gate);
            self
        }

        pub fn with_shared_tip_logs(mut self, handle: Arc<SharedTipLogs>) -> Self {
            self.shared_tip_logs = Some(handle);
            self
        }
    }

    #[async_trait]
    impl ChainProvider for MockChainProvider {
        fn chain(&self) -> Chain {
            self.chain
        }

        fn max_block_range(&self) -> Option<U64> {
            self.max_block_range
        }

        fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
            None
        }

        fn flag_active_endpoint_degraded(&self, reason: &str) {
            self.flagged_endpoint_reasons.lock().expect("mutex poisoned").push(reason.to_string());
        }

        fn endpoint_switches(&self) -> u64 {
            self.endpoint_switches.load(std::sync::atomic::Ordering::Acquire)
        }

        fn shared_tip_logs(&self) -> Option<Arc<SharedTipLogs>> {
            self.shared_tip_logs.clone()
        }

        async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError> {
            let head_limit = self.head_limit.load(std::sync::atomic::Ordering::Acquire);
            Ok(self
                .blocks
                .iter()
                .filter(|b| b.inner.number() <= head_limit)
                .max_by_key(|b| b.inner.number())
                .cloned())
        }

        async fn get_block_number(&self) -> Result<U64, ProviderError> {
            Ok(self.block_number)
        }

        async fn get_logs(
            &self,
            event_filter: &RindexerEventFilter,
        ) -> Result<Vec<Log>, ProviderError> {
            let from = event_filter.from_block().to::<u64>();
            let to = event_filter.to_block().to::<u64>();
            if let (Some(after), Some(gate)) = (self.logs_hold_after, self.logs_gate.as_ref()) {
                if from > after {
                    gate.wait().await;
                }
            }
            let topic_id = event_filter.event_signature();
            let addresses = event_filter.contract_addresses().await;
            Ok(self
                .logs
                .iter()
                .filter(|log| match log.block_number {
                    Some(n) => n >= from && n <= to,
                    // Logs without a block number are always included
                    None => true,
                })
                .filter(|log| {
                    // If topic_id is zero (e.g. empty_for_test), skip topic filtering
                    if topic_id.is_zero() {
                        return true;
                    }
                    log.topics().first().is_some_and(|t| *t == topic_id)
                })
                .filter(|log| {
                    // If no contract addresses are specified, include all logs
                    match &addresses {
                        Some(addrs) => addrs.contains(&log.address()),
                        None => true,
                    }
                })
                .cloned()
                .collect())
        }

        async fn get_block_by_number_batch(
            &self,
            block_numbers: &[U64],
            _include_txs: bool,
        ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
            use std::collections::HashSet;
            let requested: HashSet<u64> = block_numbers.iter().map(|n| n.to::<u64>()).collect();
            let blocks = match &self.block_batches {
                Some(batches) => batches
                    .lock()
                    .expect("mock block batches lock should not be poisoned")
                    .pop_front()
                    .unwrap_or_default(),
                None => self.blocks.iter().map(|block| (**block).clone()).collect(),
            };
            Ok(blocks
                .into_iter()
                .filter(|block| requested.contains(&block.inner.number()))
                .collect())
        }

        async fn get_block_by_number_batch_with_size(
            &self,
            block_numbers: &[U64],
            include_txs: bool,
            _rpc_batch_size: Option<usize>,
        ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
            self.get_block_by_number_batch(block_numbers, include_txs).await
        }

        async fn get_tx_receipts_batch(
            &self,
            hashes: &[TxHash],
        ) -> Result<Vec<AnyTransactionReceipt>, ProviderError> {
            let requested: HashSet<TxHash> = hashes.iter().copied().collect();
            Ok(self
                .receipts
                .iter()
                .filter(|r| requested.contains(&r.transaction_hash))
                .cloned()
                .collect())
        }

        async fn trace_block(
            &self,
            _block_number: U64,
        ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
            Ok(self.traces.clone())
        }

        async fn debug_trace_block_by_number(
            &self,
            _block_number: U64,
        ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
            Ok(self.traces.clone())
        }

        async fn eth_call(
            &self,
            _to: Address,
            _data: Bytes,
            _block_number: u64,
        ) -> Result<String, ProviderError> {
            Ok(String::new())
        }

        async fn eth_call_latest(
            &self,
            _to: Address,
            _data: Bytes,
        ) -> Result<String, ProviderError> {
            Ok(String::new())
        }
    }
}

#[derive(Error, Debug)]
pub enum RetryClientError {
    #[error("Provider can't be created for {0}: {1}")]
    ProviderCantBeCreated(String, String),

    #[error("RPC URL for {label} is empty. Set the network `rpc` value or the referenced environment variable in `.env` before starting rindexer. Foundry imports leave non-local `CHAIN_<id>_RPC_URL` values empty by default.")]
    RpcUrlEmpty { label: String },

    #[error("Invalid client chain id for {0}. Expected {1}, received {2}")]
    InvalidClientChainId(String, u64, u64),

    #[error("Could not build client: {0}")]
    CouldNotBuildClient(#[from] ReqwestError),

    #[error("Could not connect to client for chain_id: {0}")]
    CouldNotConnectClient(#[from] RpcError<TransportErrorKind>),

    #[error("Could not start reth node for network {0}: {1}")]
    RethNodeStartError(String, String),

    #[error("Could not create hypersync client for network {0}: {1}")]
    HypersyncClientCantBeCreated(String, String),
}

fn ensure_rpc_url_not_empty(
    label: impl Into<String>,
    rpc_url: &str,
) -> Result<(), RetryClientError> {
    if rpc_url.trim().is_empty() {
        return Err(RetryClientError::RpcUrlEmpty { label: label.into() });
    }

    Ok(())
}

pub fn validate_manifest_network_rpc_urls(manifest: &Manifest) -> Result<(), RetryClientError> {
    for network in &manifest.networks {
        for rpc_url in network.rpc.iter() {
            ensure_rpc_url_not_empty(
                format!("`{}` (chain_id {})", network.name, network.chain_id),
                rpc_url,
            )?;
        }
    }

    Ok(())
}

/// The per-endpoint transport used inside the failover service for HTTP
/// networks: the logging layer (which feeds endpoint health) over a plain
/// HTTP transport.
type HttpEndpointTransport = RpcLoggingService<Http<Client>>;

/// Creates a network provider without the shared tip-block log fetch: its live streams issue
/// their own tip `eth_getLogs`. Same multi-url signature this branch already publishes;
/// regenerated typings call [`create_client_with_shared_tip_logs`].
#[allow(clippy::too_many_arguments)]
pub async fn create_client(
    network: &str,
    rpc_urls: &[String],
    chain_id: u64,
    compute_units_per_second: Option<u64>,
    max_block_range: Option<U64>,
    block_poll_frequency: Option<BlockPollFrequency>,
    custom_headers: HeaderMap,
    address_filtering: Option<AddressFiltering>,
    chain_state_notification: Option<Sender<ChainStateNotification>>,
) -> Result<Arc<JsonRpcCachedProvider>, RetryClientError> {
    create_client_with_shared_tip_logs(
        network,
        rpc_urls,
        chain_id,
        compute_units_per_second,
        max_block_range,
        block_poll_frequency,
        custom_headers,
        address_filtering,
        chain_state_notification,
        None,
    )
    .await
}

/// [`create_client`] plus the network's resolved `shared_tip_logs` settings (`None` disables the
/// shared tip-block log fetch for this provider).
#[allow(clippy::too_many_arguments)]
pub async fn create_client_with_shared_tip_logs(
    network: &str,
    rpc_urls: &[String],
    chain_id: u64,
    compute_units_per_second: Option<u64>,
    max_block_range: Option<U64>,
    block_poll_frequency: Option<BlockPollFrequency>,
    custom_headers: HeaderMap,
    address_filtering: Option<AddressFiltering>,
    chain_state_notification: Option<Sender<ChainStateNotification>>,
    shared_tip_logs: Option<SharedTipLogsSettings>,
) -> Result<Arc<JsonRpcCachedProvider>, RetryClientError> {
    for rpc_url in rpc_urls {
        ensure_rpc_url_not_empty(format!("chain_id {chain_id}"), rpc_url)?;
    }

    let chain = Chain::from(chain_id);

    let Some(primary_url) = rpc_urls.first() else {
        return Err(RetryClientError::ProviderCantBeCreated(
            network.to_string(),
            "no rpc urls configured".to_string(),
        ));
    };

    let retry_layer = RetryBackoffLayer::new(
        MAX_RATE_LIMIT_RETRIES,
        1000,
        compute_units_per_second.unwrap_or(660),
    );

    let (client, provider, failover) = if primary_url.ends_with(".ipc") {
        // IPC endpoints (usually a local reth node) are excluded from
        // failover pools - there is no meaningful fallback for a node the
        // indexer is co-located with.
        if rpc_urls.len() > 1 {
            warn!(
                "network {} uses an IPC endpoint; ignoring {} additional rpc url(s) - IPC networks are excluded from failover",
                network,
                rpc_urls.len() - 1
            );
        }

        let ipc = IpcConnect::new(primary_url.to_string());
        let logging_layer = RpcLoggingLayer::new(chain_id, redact_rpc_url(primary_url));

        let rpc_client =
            RpcClient::builder().layer(retry_layer).layer(logging_layer).ipc(ipc.clone()).await?;

        let provider =
            ProviderBuilder::new().network::<AnyNetwork>().connect_ipc(ipc).await.map_err(|e| {
                RetryClientError::ProviderCantBeCreated(
                    primary_url.to_string(),
                    format!("IPC connection failed: {e}"),
                )
            })?;

        (rpc_client, provider, None)
    } else {
        let client_with_auth = Client::builder()
            .default_headers(custom_headers)
            .timeout(Duration::from_secs(90))
            .build()?;

        let mut healths: Vec<Arc<EndpointHealth>> = Vec::with_capacity(rpc_urls.len());
        let mut transports: Vec<HttpEndpointTransport> = Vec::with_capacity(rpc_urls.len());
        let mut verifiers: Vec<RpcClient> = Vec::with_capacity(rpc_urls.len());

        for rpc_url in rpc_urls {
            if rpc_url.ends_with(".ipc") {
                warn!(
                    "network {} mixes an IPC url into its rpc fallbacks; ignoring {} - IPC endpoints are excluded from failover pools",
                    network,
                    redact_rpc_url(rpc_url)
                );
                continue;
            }

            let parsed_url = Url::parse(rpc_url).map_err(|e| {
                RetryClientError::ProviderCantBeCreated(redact_rpc_url(rpc_url), e.to_string())
            })?;

            let health = Arc::new(EndpointHealth::new(rpc_url));
            // The logging layer must not see the raw url. Fallback endpoints
            // are probed continuously, so a key in the path or query would
            // otherwise land in slow-call and error logs even when the
            // endpoint never serves indexing traffic. `with_health` also
            // scrubs transport errors, which embed the request url.
            let transport = RpcLoggingLayer::new(chain_id, health.redacted_url().to_string())
                .with_health(Arc::clone(&health))
                .layer(Http::with_client(client_with_auth.clone(), parsed_url));

            // A thin per-endpoint client reused for lazy chain-id
            // verification and background tip probing.
            verifiers.push(RpcClient::new(transport.clone(), false));
            transports.push(transport);
            healths.push(health);
        }

        if transports.is_empty() {
            return Err(RetryClientError::ProviderCantBeCreated(
                network.to_string(),
                "no usable http rpc urls configured".to_string(),
            ));
        }

        let failover_state = Arc::new(FailoverState::new(
            network.to_string(),
            chain_id,
            healths,
            rpc_endpoint_event_sender(),
        ));

        // Multi-endpoint networks get a background prober: it polls
        // eth_blockNumber on every endpoint so a lagging-but-alive endpoint
        // is evicted (and later restored) even when requests keep
        // succeeding. The lag threshold defaults to the chain's reorg safe
        // distance - beyond that a lagging endpoint endangers the reorg
        // window, not just freshness.
        if transports.len() > 1 {
            spawn_lag_prober(
                &failover_state,
                verifiers.clone(),
                reorg_safe_distance_for_chain(chain_id),
                PROBE_INTERVAL,
            );
        }

        let failover_service =
            FailoverService::new(Arc::clone(&failover_state), transports, verifiers);

        let rpc_client = RpcClient::builder().layer(retry_layer).transport(failover_service, false);
        let provider =
            ProviderBuilder::new().network::<AnyNetwork>().connect_client(rpc_client.clone());

        (rpc_client, provider, Some(failover_state))
    };

    // Endpoints are lazily chain-id verified inside the failover transport,
    // so this first call both confirms connectivity and - because only
    // verified endpoints may serve - that the answering endpoint is on the
    // configured chain. Boot only fails when no endpoint can serve at all.
    let real_rpc_chain_id = provider.get_chain_id().await.map_err(|e| {
        RetryClientError::CouldNotConnectClient(RpcError::LocalUsageError(Box::new(e)))
    })?;

    if real_rpc_chain_id != chain_id {
        return Err(RetryClientError::InvalidClientChainId(
            redact_rpc_url(primary_url),
            chain_id,
            real_rpc_chain_id,
        ));
    }

    let is_zk_chain = match is_known_zk_evm_compatible_chain(chain) {
        Some(zk) => zk,
        None => {
            let response: Result<String, _> =
                provider.raw_request("zks_L1ChainId".into(), [&()]).await;
            let is_zk_chain = response.is_ok();
            if is_zk_chain {
                debug!("Chain {} is zk chain. Trace indexing adjusted if enabled.", chain_id);
            }

            is_zk_chain
        }
    };

    let provider = Arc::new(provider);
    let shared_tip_logs = match shared_tip_logs {
        Some(settings) => Some(shared_tip_logs_handle(network, Arc::clone(&provider), settings)),
        None => {
            info!("shared tip logs disabled for {chain}");
            None
        }
    };

    Ok(Arc::new(JsonRpcCachedProvider {
        provider,
        cache: Mutex::new(None),
        max_block_range,
        client,
        chain,
        network_name: network.to_string(),
        is_zk_chain,
        block_poll_frequency,
        address_filtering,
        chain_state_notification,
        failover,
        shared_tip_logs,
    }))
}

/// Builds the network's shared tip-block cache and logs the boot line operators grep for.
///
/// `network` is the configured `networks[].name`, so the shared tip-log `eth_getLogs` /
/// `eth_getBlockByHash` metrics carry the same `network` label as the rest of the provider (#462).
fn shared_tip_logs_handle(
    network: &str,
    provider: Arc<RindexerProvider>,
    settings: SharedTipLogsSettings,
) -> Arc<SharedTipLogs> {
    info!(
        "shared tip logs enabled for {network} (empty_retry_deadline_ms={}, cache_blocks={}, bloom_trusted={})",
        settings.empty_retry_deadline_ms, settings.cache_blocks, settings.bloom_trusted
    );
    let source = RpcBlockLogsSource { network: network.to_string(), provider };
    SharedTipLogs::new(network, Arc::new(source), settings)
}

pub async fn get_chain_id(rpc_url: &str) -> Result<U256, RpcError<TransportErrorKind>> {
    let url = Url::parse(rpc_url).map_err(|e| RpcError::LocalUsageError(Box::new(e)))?;
    let provider = ProviderBuilder::new().connect_http(url);
    let call = provider.get_chain_id().await?;

    Ok(U256::from(call))
}

#[derive(Debug)]
pub struct CreateNetworkProvider {
    pub network_name: String,
    pub disable_logs_bloom_checks: bool,
    pub client: Arc<dyn ChainProvider>,
}

impl CreateNetworkProvider {
    pub async fn create(
        manifest: &Manifest,
    ) -> Result<Vec<CreateNetworkProvider>, RetryClientError> {
        let provider_futures = manifest.networks.iter().map(|network| async move {
            #[cfg(not(feature = "reth"))]
            let provider_urls: Vec<String> = network.rpc.all().to_vec();

            #[cfg(not(feature = "reth"))]
            let reth_tx: Option<Sender<ChainStateNotification>> = None;

            #[cfg(feature = "reth")]
            // if reth is enabled for this network, we need to start the reth node.
            // once reth is started, we can use the reth ipc path to create a provider.
            let reth_tx = network.try_start_reth_node().await.map_err(|e| {
                RetryClientError::RethNodeStartError(network.name.clone(), e.to_string())
            })?;

            // if reth is enabled and started successfully, we can use the reth ipc path to create a provider.
            // else, we will use the rpc urls provided in the manifest.
            #[cfg(feature = "reth")]
            let provider_urls: Vec<String> = if reth_tx.is_some() {
                vec![network.get_reth_ipc_path().unwrap()]
            } else {
                network.rpc.all().to_vec()
            };

            for provider_url in &provider_urls {
                ensure_rpc_url_not_empty(
                    format!("`{}` (chain_id {})", network.name, network.chain_id),
                    provider_url,
                )?;
            }

            // create the provider
            let provider = create_client_with_shared_tip_logs(
                &network.name,
                &provider_urls,
                network.chain_id,
                network.compute_units_per_second,
                network.max_block_range,
                network.block_poll_frequency,
                manifest.get_custom_headers(),
                network.get_logs_settings.clone().map(|settings| settings.address_filtering),
                reth_tx.clone(),
                SharedTipLogsSettings::resolve(network),
            )
            .await?;

            // When hypersync is configured, historical log fetching is served by
            // HyperSync with the RPC provider handling everything else.
            let client: Arc<dyn ChainProvider> = match &network.hypersync {
                #[cfg(feature = "hypersync")]
                Some(hypersync_config) => {
                    crate::hypersync::create_hypersync_provider(
                        hypersync_config,
                        &network.name,
                        network.chain_id,
                        network.max_block_range,
                        provider,
                    )
                    .await?
                }
                #[cfg(not(feature = "hypersync"))]
                Some(_) => {
                    return Err(RetryClientError::HypersyncClientCantBeCreated(
                        network.name.clone(),
                        "enable the hypersync Cargo feature".into(),
                    ))
                }
                None => provider,
            };

            Ok::<_, RetryClientError>(CreateNetworkProvider {
                network_name: network.name.clone(),
                disable_logs_bloom_checks: network.disable_logs_bloom_checks.unwrap_or_default(),
                client,
            })
        });

        try_join_all(provider_futures).await
    }

    /// Get the chain state notification for this network
    pub fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
        self.client.chain_state_notification()
    }
}

/// Get a provider for a specific network
pub fn get_network_provider<'a>(
    network: &str,
    providers: &'a [CreateNetworkProvider],
) -> Option<&'a CreateNetworkProvider> {
    providers.iter().find(|item| item.network_name == network)
}

#[cfg(test)]
mod tests {
    use super::mock::MockChainProvider;
    use super::*;
    use crate::event::contract_setup::AddressDetails;
    use crate::manifest::network::AddressFiltering;
    use alloy::primitives::{Log as PrimitiveLog, B256};
    use alloy::rpc::types::ValueOrArray;

    #[test]
    fn block_poll_frequency_survives_provider_wrapping() {
        let (mut provider, _) = JsonRpcCachedProvider::mock_with_asserter(1);
        Arc::get_mut(&mut provider).unwrap().block_poll_frequency =
            Some(BlockPollFrequency::PollRateMs { millis: 600_000 });
        assert_eq!(ChainProvider::block_poll_frequency(&provider), Duration::from_secs(600));
        let provider: Arc<dyn ChainProvider> = provider;
        assert_eq!(provider.block_poll_frequency(), Duration::from_secs(600));
        assert_eq!(MockChainProvider::new(1).block_poll_frequency(), Duration::ZERO);
    }

    #[test]
    fn mock_chain_provider_defaults() {
        let mock = MockChainProvider::new(1);
        assert_eq!(mock.chain(), Chain::from(1));
        assert_eq!(mock.max_block_range(), None);
    }

    #[test]
    fn mock_chain_provider_builder() {
        let mock = MockChainProvider::new(137).with_block_number(12345);
        assert_eq!(mock.chain(), Chain::from(137));
        assert_eq!(mock.chain().id(), 137);
    }

    #[tokio::test]
    async fn mock_chain_provider_get_block_number() {
        let mock = MockChainProvider::new(1).with_block_number(42);
        let num = ChainProvider::get_block_number(&mock).await.unwrap();
        assert_eq!(num, U64::from(42));
    }

    #[tokio::test]
    async fn mock_chain_provider_empty_logs() {
        let mock = MockChainProvider::new(1);
        let logs =
            ChainProvider::get_logs(&mock, &RindexerEventFilter::empty_for_test()).await.unwrap();
        assert!(logs.is_empty());
    }

    #[tokio::test]
    async fn mock_with_asserter_get_block_number() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        asserter.push_success(&U64::from(99));
        let num = provider.get_block_number().await.unwrap();
        assert_eq!(num, U64::from(99));
    }

    #[tokio::test]
    async fn chain_provider_trait_is_object_safe() {
        let mock: Box<dyn ChainProvider> = Box::new(MockChainProvider::new(1).with_block_number(7));
        let num = mock.get_block_number().await.unwrap();
        assert_eq!(num, U64::from(7));
    }

    #[tokio::test]
    async fn create_client_rejects_empty_rpc_url_before_url_parsing() {
        let error = create_client(
            "unichain_sepolia",
            &["".to_string()],
            1301,
            None,
            None,
            None,
            HeaderMap::new(),
            None,
            None,
        )
        .await
        .unwrap_err();

        assert!(matches!(error, RetryClientError::RpcUrlEmpty { .. }));
        let message = error.to_string();
        assert!(message.contains("chain_id 1301"));
        assert!(message.contains(".env"));
        assert!(!message.contains("relative URL without a base"));
    }

    #[tokio::test]
    async fn create_network_provider_rejects_empty_rpc_url_with_network_context() {
        let manifest: Manifest = serde_yaml::from_str(
            r#"
            name: foundry
            project_type: no-code
            networks:
              - name: unichain_sepolia
                chain_id: 1301
                rpc: ""
            contracts: []
            "#,
        )
        .unwrap();

        let error = CreateNetworkProvider::create(&manifest).await.unwrap_err();

        assert!(matches!(error, RetryClientError::RpcUrlEmpty { .. }));
        let message = error.to_string();
        assert!(message.contains("`unichain_sepolia` (chain_id 1301)"));
        assert!(message.contains(".env"));
        assert!(!message.contains("relative URL without a base"));
    }

    #[test]
    fn validate_manifest_network_rpc_urls_rejects_empty_rpc_url_with_network_context() {
        let manifest: Manifest = serde_yaml::from_str(
            r#"
            name: foundry
            project_type: no-code
            networks:
              - name: unichain_sepolia
                chain_id: 1301
                rpc: "   "
            contracts: []
            "#,
        )
        .unwrap();

        let error = validate_manifest_network_rpc_urls(&manifest).unwrap_err();

        assert!(matches!(error, RetryClientError::RpcUrlEmpty { .. }));
        let message = error.to_string();
        assert!(message.contains("`unichain_sepolia` (chain_id 1301)"));
        assert!(message.contains(".env"));
    }

    fn make_block(number: u64) -> AnyRpcBlock {
        use alloy::network::{AnyHeader, AnyRpcHeader};
        use alloy::primitives::B256;
        use alloy::rpc::types::{Block, BlockTransactions};
        AnyRpcBlock::new(
            Block::new(
                AnyRpcHeader::from_sealed(
                    AnyHeader { number, ..Default::default() }.seal(B256::ZERO),
                ),
                BlockTransactions::Full(vec![]),
            )
            .into(),
        )
    }

    #[tokio::test]
    async fn mock_chain_provider_filters_blocks_by_number() {
        let block_100 = make_block(100);
        let block_200 = make_block(200);
        let mock = MockChainProvider::new(1).with_blocks(vec![block_100, block_200]);

        let result = mock.get_block_by_number_batch(&[U64::from(100)], false).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].inner.number(), 100);
    }

    #[test]
    fn mock_chain_provider_with_max_block_range() {
        let mock = MockChainProvider::new(1).with_max_block_range(500);
        assert_eq!(mock.max_block_range(), Some(U64::from(500)));
    }

    #[test]
    fn known_zk_chains_return_true() {
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::ZkSync)),
            Some(true)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Scroll)),
            Some(true)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Linea)),
            Some(true)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Lens)),
            Some(true)
        );
    }

    #[test]
    fn known_non_zk_chains_return_false() {
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Mainnet)),
            Some(false)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Arbitrum)),
            Some(false)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Base)),
            Some(false)
        );
        assert_eq!(
            is_known_zk_evm_compatible_chain(Chain::from_named(NamedChain::Polygon)),
            Some(false)
        );
    }

    #[test]
    fn unknown_chain_id_returns_none() {
        let unknown = Chain::from_id(999999);
        assert_eq!(is_known_zk_evm_compatible_chain(unknown), None);
    }

    // ── JsonRpcCachedProvider::mock / mock_with_asserter tests ──────────────

    #[test]
    fn mock_returns_correct_chain() {
        let provider = JsonRpcCachedProvider::mock(42);
        assert_eq!(provider.chain, Chain::from(42));
    }

    #[test]
    fn mock_chain_state_notification_is_none() {
        let provider = JsonRpcCachedProvider::mock(1);
        assert!(provider.get_chain_state_notification().is_none());
    }

    #[test]
    fn mock_max_block_range_is_none() {
        let provider = JsonRpcCachedProvider::mock(1);
        assert!(provider.max_block_range.is_none());
    }

    #[tokio::test]
    async fn mock_with_asserter_get_block_number_error_on_empty_queue() {
        let (provider, _asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        // No response pushed — should return Err
        let result = provider.get_block_number().await;
        assert!(result.is_err(), "expected Err when asserter queue is empty");
    }

    #[tokio::test]
    async fn mock_with_asserter_eth_call_returns_hex_string() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        let expected = "0x000000000000000000000000000000000000000000000000000000000000002a";
        asserter.push_success(&expected);

        let to = Address::ZERO;
        let data = Bytes::from(vec![0xde, 0xad, 0xbe, 0xef]);
        let result = provider.eth_call(to, data, 12345).await.unwrap();
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn mock_with_asserter_eth_call_latest_returns_hex_string() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        let expected = "0x0000000000000000000000000000000000000000000000000000000000000001";
        asserter.push_success(&expected);

        let to = Address::ZERO;
        let data = Bytes::from(vec![0x12, 0x34]);
        let result = provider.eth_call_latest(to, data).await.unwrap();
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn mock_with_asserter_get_latest_block_caches_second_call() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        let block = make_block(500);
        // Wrap in Some because get_block returns Option<AnyRpcBlock>
        asserter.push_success(&Some(&block));

        // First call fetches from the mock RPC
        let first = provider.get_latest_block().await.unwrap();
        assert!(first.is_some());
        assert_eq!(first.unwrap().inner.number(), 500);

        // Second call within the cache TTL (50ms) should return the cached block
        // without consuming another response from the asserter queue.
        let second = provider.get_latest_block().await.unwrap();
        assert!(second.is_some());
        assert_eq!(second.unwrap().inner.number(), 500);
    }

    #[tokio::test]
    async fn mock_with_asserter_get_latest_block_error_on_empty_queue() {
        let (provider, _asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        // No response pushed — should return Err
        let result = provider.get_latest_block().await;
        assert!(result.is_err(), "expected Err when asserter queue is empty");
    }

    // Regression test for #462: RPC metrics must be labelled with the configured
    // `networks[].name`, not alloy's `Chain::to_string()` (which is a built-in name such as
    // `arbitrum` for known chains and the numeric id for unknown ones). Otherwise the `network`
    // label is inconsistent with the indexing metrics and unusable as a single Grafana variable.
    #[tokio::test]
    async fn rpc_metrics_use_configured_network_name_not_chain_name() {
        use crate::metrics::definitions::RPC_REQUESTS_TOTAL;

        // chain id 42161 (Arbitrum) has a built-in alloy name that differs from a configured one.
        let (mut provider, asserter) = JsonRpcCachedProvider::mock_with_asserter(42161);
        let configured = "metrics-cfg-462";
        Arc::get_mut(&mut provider).unwrap().network_name = configured.to_string();

        let chain_label = provider.chain.to_string();
        assert_ne!(
            chain_label, configured,
            "test needs alloy's chain name to differ from the configured name"
        );

        let labels_configured = [configured, "eth_getBlockByNumber", "success"];
        let labels_chain = [chain_label.as_str(), "eth_getBlockByNumber", "success"];
        let configured_before = RPC_REQUESTS_TOTAL.with_label_values(&labels_configured).get();
        let chain_before = RPC_REQUESTS_TOTAL.with_label_values(&labels_chain).get();

        let block = make_block(500);
        asserter.push_success(&Some(&block));
        provider.get_latest_block().await.unwrap();

        assert_eq!(
            RPC_REQUESTS_TOTAL.with_label_values(&labels_configured).get(),
            configured_before + 1.0,
            "RPC metrics must be labelled with the configured network name"
        );
        assert_eq!(
            RPC_REQUESTS_TOTAL.with_label_values(&labels_chain).get(),
            chain_before,
            "RPC metrics must not fall back to alloy's Chain::to_string() name"
        );

        // The cached second read must not record another RPC request under any label.
        provider.get_latest_block().await.unwrap();
        assert_eq!(
            RPC_REQUESTS_TOTAL.with_label_values(&labels_configured).get(),
            configured_before + 1.0,
            "a cached latest-block read must not record a new RPC request"
        );
    }

    fn make_log_at(block_number: u64, log_index: u64) -> Log {
        Log {
            inner: PrimitiveLog { address: Address::ZERO, data: Default::default() },
            block_hash: None,
            block_number: Some(block_number),
            block_timestamp: None,
            transaction_hash: None,
            transaction_index: None,
            log_index: Some(log_index),
            removed: false,
        }
    }

    fn address_filter(addresses: Vec<Address>) -> RindexerEventFilter {
        RindexerEventFilter::new_address_filter(
            &B256::ZERO,
            "TestEvent",
            &AddressDetails { address: ValueOrArray::Array(addresses), indexed_filters: None },
            U64::from(100),
            U64::from(500),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn mock_with_asserter_get_logs_sorts_address_chunks() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter_and_address_filtering(
            1,
            AddressFiltering::MaxAddressPerGetLogsRequest(1),
        );
        asserter.push_success(&vec![make_log_at(100, 0), make_log_at(500, 1)]);
        asserter.push_success(&vec![make_log_at(200, 0)]);

        let filter = address_filter(vec![Address::from([1u8; 20]), Address::from([2u8; 20])]);
        let logs = provider.get_logs(&filter).await.unwrap();

        let positions = logs
            .iter()
            .map(|log| (log.block_number.unwrap(), log.log_index.unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(positions, vec![(100, 0), (200, 0), (500, 1)]);
    }

    #[tokio::test]
    async fn mock_with_asserter_get_logs_sorts_address_chunks_by_log_index() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter_and_address_filtering(
            1,
            AddressFiltering::MaxAddressPerGetLogsRequest(1),
        );
        asserter.push_success(&vec![make_log_at(100, 1)]);
        asserter.push_success(&vec![make_log_at(100, 0)]);

        let filter = address_filter(vec![Address::from([1u8; 20]), Address::from([2u8; 20])]);
        let logs = provider.get_logs(&filter).await.unwrap();

        let positions = logs
            .iter()
            .map(|log| (log.block_number.unwrap(), log.log_index.unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(positions, vec![(100, 0), (100, 1)]);
    }

    #[tokio::test]
    async fn mock_with_asserter_get_logs_sorts_single_address_chunk_by_position() {
        let (provider, asserter) = JsonRpcCachedProvider::mock_with_asserter_and_address_filtering(
            1,
            AddressFiltering::MaxAddressPerGetLogsRequest(10),
        );
        let log = |block_number, transaction_index, log_index| {
            let mut log = make_log_at(block_number, log_index);
            log.transaction_index = Some(transaction_index);
            log
        };
        asserter.push_success(&vec![
            log(500, 0, 1),
            log(100, 1, 0),
            log(100, 0, 0),
            log(300, 0, 0),
        ]);

        let filter = address_filter(vec![Address::from([1u8; 20])]);
        let logs = provider.get_logs(&filter).await.unwrap();

        let positions = logs
            .iter()
            .map(|log| (log.block_number, log.transaction_index, log.log_index))
            .collect::<Vec<_>>();
        assert_eq!(
            positions,
            vec![
                (Some(100), Some(0), Some(0)),
                (Some(100), Some(1), Some(0)),
                (Some(300), Some(0), Some(0)),
                (Some(500), Some(0), Some(1)),
            ]
        );
    }
}
