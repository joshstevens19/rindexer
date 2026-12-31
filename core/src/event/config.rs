#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::client::ClickhouseClient;
#[cfg(feature = "postgres")]
use crate::PostgresClient;
use crate::{
    event::{
        callback_registry::{
            EventCallbackRegistry, EventResult, TraceCallbackRegistry, TraceResult,
        },
        contract_setup::{AddressDetails, IndexingContractSetup, NetworkContract},
        factory_event_filter_sync::update_known_factory_deployed_addresses,
        rindexer_event_filter::FactoryFilter,
        BuildRindexerFilterError, RindexerEventFilter,
    },
    indexer::{reorg::ReorgEvent, tables::TableRuntime, IndexingEventsProgressState},
    manifest::{
        config::Config, contract::EventInputIndexedFilters, core::Constants,
        native_transfer::TraceProcessingMethod, storage::CsvDetails,
    },
    provider::ChainProvider,
    streams::StreamsClients,
    types::single_or_array::StringOrArray,
};
use alloy::{
    json_abi::Event,
    primitives::{keccak256, Address, B256, U64},
    rpc::types::ValueOrArray,
};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::sync::broadcast::Sender;
use tokio_util::sync::CancellationToken;

pub struct ContractEventProcessingConfig {
    pub id: String,
    pub project_path: PathBuf,
    pub indexer_name: String,
    pub contract_name: String,
    pub topic_id: B256,
    pub event_name: String,
    pub config: Config,
    pub network_contract: Arc<NetworkContract>,
    pub timestamps: bool,
    pub start_block: U64,
    pub end_block: U64,
    pub registry: Arc<EventCallbackRegistry>,
    pub progress: Arc<IndexingEventsProgressState>,
    #[cfg(feature = "postgres")]
    pub postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")]
    pub clickhouse: Option<Arc<ClickhouseClient>>,
    pub csv_details: Option<CsvDetails>,
    pub stream_last_synced_block_file_path: Option<String>,
    pub index_event_in_order: bool,
    pub live_indexing: bool,
    pub indexing_distance_from_head: U64,
    /// Per-generation cancellation token for hot-reload support.
    pub cancel_token: CancellationToken,
    /// Derived/custom tables associated with this event (for reorg cleanup).
    pub tables: Arc<Vec<TableRuntime>>,
    /// Broadcast sender for reorg events (code-gen mode).
    pub reorg_sender: Option<Sender<ReorgEvent>>,
    /// Streams clients for reorg retraction (no-code mode).
    pub streams_clients: Arc<Option<StreamsClients>>,
    /// ABI path(s) for reconstructing raw events during replay.
    pub contract_abi: Option<StringOrArray>,
    /// Providers by network for replay parity with no-code table execution.
    pub providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    /// Constants for replay parity with no-code table execution.
    pub constants: Arc<Constants>,
    /// Multicall overrides by network for replay parity.
    pub multicall_addresses: Arc<HashMap<String, Option<String>>>,
}

impl ContractEventProcessingConfig {
    pub fn info_log_name(&self) -> String {
        format!("{}::{}::{}", self.contract_name, self.event_name, self.network_contract.network)
    }

    pub fn to_event_filter(&self) -> Result<RindexerEventFilter, BuildRindexerFilterError> {
        match &self.network_contract.indexing_contract_setup {
            IndexingContractSetup::Address(details) => RindexerEventFilter::new_address_filter(
                &self.topic_id,
                &self.event_name,
                details,
                self.start_block,
                self.end_block,
            ),
            IndexingContractSetup::Filter(details) => RindexerEventFilter::new_filter(
                &self.topic_id,
                &self.event_name,
                details,
                self.start_block,
                self.end_block,
            ),
            IndexingContractSetup::Factory(details) => {
                let index_filter = details.indexed_filters.iter().find_map(|indexed_filters| {
                    indexed_filters.iter().find(|&n| n.event_name == self.event_name)
                });

                Ok(RindexerEventFilter::Factory(FactoryFilter {
                    project_path: self.project_path.clone(),
                    indexer_name: self.indexer_name.clone(),
                    factory_contract_name: details.contract_name.clone(),
                    factory_address: details.address.clone(),
                    factory_event_name: details.event.name.clone(),
                    factory_input_name: details.input_name.clone(),
                    network: self.network_contract.network.clone(),
                    topic_id: self.topic_id,
                    topics: index_filter.cloned().map(Into::into).unwrap_or_default(),
                    #[cfg(feature = "clickhouse")]
                    clickhouse: self.clickhouse.clone(),
                    #[cfg(feature = "postgres")]
                    postgres: self.postgres.clone(),
                    csv_details: self.csv_details.clone(),

                    current_block: self.start_block,
                    next_block: self.end_block,
                }))
            }
        }
    }

    pub async fn trigger_event(&self, fn_data: Vec<EventResult>) -> Result<(), String> {
        self.registry.trigger_event(&self.id, fn_data).await
    }
}

pub struct FactoryEventProcessingConfig {
    pub id: String,
    pub project_path: PathBuf,
    pub indexer_name: String,
    pub contract_name: String,
    pub address: ValueOrArray<Address>,
    pub input_name: ValueOrArray<String>,
    pub event: Event,
    pub config: Config,
    pub network_contract: Arc<NetworkContract>,
    pub timestamps: bool,
    pub start_block: U64,
    pub end_block: U64,
    pub registry: Arc<EventCallbackRegistry>,
    pub progress: Arc<IndexingEventsProgressState>,
    #[cfg(feature = "postgres")]
    pub postgres: Option<Arc<PostgresClient>>,
    #[cfg(feature = "clickhouse")]
    pub clickhouse: Option<Arc<ClickhouseClient>>,
    pub csv_details: Option<CsvDetails>,
    pub stream_last_synced_block_file_path: Option<String>,
    pub index_event_in_order: bool,
    pub live_indexing: bool,
    pub indexing_distance_from_head: U64,
    /// Per-generation cancellation token for hot-reload support.
    pub cancel_token: CancellationToken,
    /// Derived/custom tables associated with this event (for reorg cleanup).
    pub tables: Arc<Vec<TableRuntime>>,
    /// Broadcast sender for reorg events (code-gen mode).
    pub reorg_sender: Option<Sender<ReorgEvent>>,
    /// Streams clients for reorg retraction (no-code mode).
    pub streams_clients: Arc<Option<StreamsClients>>,
    /// ABI path(s) for reconstructing raw events during replay.
    pub contract_abi: Option<StringOrArray>,
    /// Providers by network for replay parity with no-code table execution.
    pub providers: Arc<HashMap<String, Arc<dyn ChainProvider>>>,
    /// Constants for replay parity with no-code table execution.
    pub constants: Arc<Constants>,
    /// Multicall overrides by network for replay parity.
    pub multicall_addresses: Arc<HashMap<String, Option<String>>>,
}

impl FactoryEventProcessingConfig {
    pub fn input_names(&self) -> Vec<String> {
        match &self.input_name {
            ValueOrArray::Value(name) => vec![name.clone()],
            ValueOrArray::Array(names) => names.clone(),
        }
    }

    pub fn to_event_filter(&self) -> Result<RindexerEventFilter, BuildRindexerFilterError> {
        let event_name = self.event.name.clone();
        let event_selector = self.event.selector();

        let details = AddressDetails {
            address: self.address.clone(),
            indexed_filters: Some(vec![EventInputIndexedFilters {
                event_name: event_name.clone(),
                indexed_1: None,
                indexed_2: None,
                indexed_3: None,
            }]),
        };

        RindexerEventFilter::new_address_filter(
            &event_selector,
            &event_name,
            &details,
            self.start_block,
            self.end_block,
        )
    }

    pub async fn trigger_event(&self, events: Vec<EventResult>) -> Result<(), String> {
        self.registry.trigger_event(&self.id, events.clone()).await?;

        update_known_factory_deployed_addresses(self, &events).await.map_err(|e| e.to_string())
    }

    pub fn info_log_name(&self) -> String {
        format!("{}::{}::{}", self.contract_name, self.event.name, self.network_contract.network)
    }
}

pub enum EventProcessingConfig {
    ContractEventProcessing(ContractEventProcessingConfig),
    FactoryEventProcessing(FactoryEventProcessingConfig),
}

impl From<ContractEventProcessingConfig> for EventProcessingConfig {
    fn from(config: ContractEventProcessingConfig) -> Self {
        Self::ContractEventProcessing(config)
    }
}

impl From<FactoryEventProcessingConfig> for EventProcessingConfig {
    fn from(config: FactoryEventProcessingConfig) -> Self {
        Self::FactoryEventProcessing(config)
    }
}

impl EventProcessingConfig {
    pub fn is_factory_event(&self) -> bool {
        match self {
            Self::ContractEventProcessing(_) => false,
            Self::FactoryEventProcessing(_) => true,
        }
    }

    pub fn topic_id(&self) -> B256 {
        match self {
            Self::ContractEventProcessing(config) => config.topic_id,
            Self::FactoryEventProcessing(config) => config.event.selector(),
        }
    }

    pub fn processor_id(&self) -> B256 {
        let topic_id = self.topic_id();
        let contract_name = self.contract_name();
        let network = self.network_contract().network.to_string();

        let combined = format!("{topic_id}{contract_name}{network}");
        keccak256(combined.as_bytes())
    }

    pub fn config(&self) -> &Config {
        match self {
            Self::ContractEventProcessing(config) => &config.config,
            Self::FactoryEventProcessing(config) => &config.config,
        }
    }

    pub fn timestamps(&self) -> bool {
        match self {
            Self::ContractEventProcessing(config) => config.timestamps,
            Self::FactoryEventProcessing(config) => config.timestamps,
        }
    }

    pub fn info_log_name(&self) -> String {
        match self {
            Self::ContractEventProcessing(config) => config.info_log_name(),
            Self::FactoryEventProcessing(config) => config.info_log_name(),
        }
    }

    pub fn network_contract(&self) -> Arc<NetworkContract> {
        match self {
            Self::ContractEventProcessing(config) => config.network_contract.clone(),
            Self::FactoryEventProcessing(config) => config.network_contract.clone(),
        }
    }

    pub fn index_event_in_order(&self) -> bool {
        match self {
            Self::ContractEventProcessing(config) => config.index_event_in_order,
            Self::FactoryEventProcessing(config) => config.index_event_in_order,
        }
    }

    pub fn contract_name(&self) -> String {
        match self {
            Self::ContractEventProcessing(config) => config.contract_name.clone(),
            Self::FactoryEventProcessing(config) => config.contract_name.clone(),
        }
    }

    pub fn indexer_name(&self) -> String {
        match self {
            Self::ContractEventProcessing(config) => config.indexer_name.clone(),
            Self::FactoryEventProcessing(config) => config.indexer_name.clone(),
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::ContractEventProcessing(config) => &config.id,
            Self::FactoryEventProcessing(config) => &config.id,
        }
    }

    pub fn event_name(&self) -> String {
        match self {
            Self::ContractEventProcessing(config) => config.event_name.clone(),
            Self::FactoryEventProcessing(config) => config.event.name.clone(),
        }
    }

    pub fn live_indexing(&self) -> bool {
        match self {
            Self::ContractEventProcessing(config) => config.live_indexing,
            Self::FactoryEventProcessing(config) => config.live_indexing,
        }
    }

    pub fn indexing_distance_from_head(&self) -> U64 {
        match self {
            Self::ContractEventProcessing(config) => config.indexing_distance_from_head,
            Self::FactoryEventProcessing(config) => config.indexing_distance_from_head,
        }
    }

    pub fn progress(&self) -> Arc<IndexingEventsProgressState> {
        match self {
            Self::ContractEventProcessing(config) => config.progress.clone(),
            Self::FactoryEventProcessing(config) => config.progress.clone(),
        }
    }

    pub fn registry(&self) -> Arc<EventCallbackRegistry> {
        match self {
            Self::ContractEventProcessing(config) => config.registry.clone(),
            Self::FactoryEventProcessing(config) => config.registry.clone(),
        }
    }

    #[cfg(feature = "postgres")]
    pub fn postgres(&self) -> Option<Arc<PostgresClient>> {
        match self {
            Self::ContractEventProcessing(config) => config.postgres.clone(),
            Self::FactoryEventProcessing(config) => config.postgres.clone(),
        }
    }

    #[cfg(feature = "clickhouse")]
    pub fn clickhouse(&self) -> Option<Arc<ClickhouseClient>> {
        match self {
            Self::ContractEventProcessing(config) => config.clickhouse.clone(),
            Self::FactoryEventProcessing(config) => config.clickhouse.clone(),
        }
    }

    pub fn tables(&self) -> Arc<Vec<TableRuntime>> {
        match self {
            Self::ContractEventProcessing(config) => config.tables.clone(),
            Self::FactoryEventProcessing(config) => config.tables.clone(),
        }
    }

    pub fn reorg_sender(&self) -> Option<Sender<ReorgEvent>> {
        match self {
            Self::ContractEventProcessing(config) => config.reorg_sender.clone(),
            Self::FactoryEventProcessing(config) => config.reorg_sender.clone(),
        }
    }

    pub fn streams_clients(&self) -> Arc<Option<StreamsClients>> {
        match self {
            Self::ContractEventProcessing(config) => config.streams_clients.clone(),
            Self::FactoryEventProcessing(config) => config.streams_clients.clone(),
        }
    }

    pub fn contract_abi(&self) -> Option<StringOrArray> {
        match self {
            Self::ContractEventProcessing(config) => config.contract_abi.clone(),
            Self::FactoryEventProcessing(config) => config.contract_abi.clone(),
        }
    }

    pub fn providers(&self) -> Arc<HashMap<String, Arc<dyn ChainProvider>>> {
        match self {
            Self::ContractEventProcessing(config) => config.providers.clone(),
            Self::FactoryEventProcessing(config) => config.providers.clone(),
        }
    }

    pub fn constants(&self) -> Arc<Constants> {
        match self {
            Self::ContractEventProcessing(config) => config.constants.clone(),
            Self::FactoryEventProcessing(config) => config.constants.clone(),
        }
    }

    pub fn multicall_addresses(&self) -> Arc<HashMap<String, Option<String>>> {
        match self {
            Self::ContractEventProcessing(config) => config.multicall_addresses.clone(),
            Self::FactoryEventProcessing(config) => config.multicall_addresses.clone(),
        }
    }

    pub fn csv_details(&self) -> Option<CsvDetails> {
        match self {
            Self::ContractEventProcessing(config) => config.csv_details.clone(),
            Self::FactoryEventProcessing(config) => config.csv_details.clone(),
        }
    }

    pub fn stream_last_synced_block_file_path(&self) -> Option<String> {
        match self {
            Self::ContractEventProcessing(config) => {
                config.stream_last_synced_block_file_path.clone()
            }
            Self::FactoryEventProcessing(config) => {
                config.stream_last_synced_block_file_path.clone()
            }
        }
    }

    pub fn project_path(&self) -> PathBuf {
        match self {
            Self::ContractEventProcessing(config) => config.project_path.clone(),
            Self::FactoryEventProcessing(config) => config.project_path.clone(),
        }
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        match self {
            Self::ContractEventProcessing(config) => &config.cancel_token,
            Self::FactoryEventProcessing(config) => &config.cancel_token,
        }
    }

    pub fn to_event_filter(&self) -> Result<RindexerEventFilter, BuildRindexerFilterError> {
        match self {
            Self::ContractEventProcessing(config) => config.to_event_filter(),
            Self::FactoryEventProcessing(config) => config.to_event_filter(),
        }
    }

    pub async fn trigger_event(&self, fn_data: Vec<EventResult>) -> Result<(), String> {
        match self {
            Self::ContractEventProcessing(config) => config.trigger_event(fn_data).await,
            Self::FactoryEventProcessing(config) => config.trigger_event(fn_data).await,
        }
    }
}

#[derive(Clone)]
pub struct TraceProcessingConfig {
    pub id: String,
    pub chain_id: u64,
    pub project_path: PathBuf,
    pub start_block: U64,
    pub end_block: U64,
    pub indexer_name: String,
    pub contract_name: String,
    pub event_name: String,
    pub network: String,
    pub progress: Arc<IndexingEventsProgressState>,
    #[cfg(feature = "postgres")]
    pub postgres: Option<Arc<PostgresClient>>,
    pub csv_details: Option<CsvDetails>,
    pub registry: Arc<TraceCallbackRegistry>,
    pub method: TraceProcessingMethod,
    pub stream_last_synced_block_file_path: Option<String>,
    /// Per-generation cancellation token for hot-reload support.
    pub cancel_token: CancellationToken,
}

impl TraceProcessingConfig {
    pub async fn trigger_event(&self, fn_data: Vec<TraceResult>) {
        // Trigger events for all registered events in this network's registry
        for event in &self.registry.events {
            let _ = self.registry.trigger_event(&event.id, fn_data.clone()).await;
        }
    }

    /// Like `trigger_event`, but returns the error of a refused callback, so that the caller can
    /// leave the last synced block where it is.
    pub(crate) async fn try_trigger_event(&self, fn_data: Vec<TraceResult>) -> Result<(), String> {
        for event in &self.registry.events {
            self.registry.trigger_event(&event.id, fn_data.clone()).await?;
        }

        Ok(())
    }
}
