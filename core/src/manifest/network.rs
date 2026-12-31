use std::fmt;
use std::time::Duration;

use alloy::primitives::U64;
use serde::de::{SeqAccess, Visitor};
use serde::ser::Serializer;
use serde::{de, Deserialize, Deserializer, Serialize};

#[cfg(feature = "reth")]
use tokio::sync::broadcast::Sender;

use tokio::time::sleep;

use super::core::{deserialize_option_u64_from_string, serialize_option_u64_as_string};
#[cfg(feature = "reth")]
use super::reth::RethConfig;

#[cfg(feature = "reth")]
use crate::notifications::ChainStateNotification;

#[cfg(feature = "reth")]
use crate::reth::node::start_reth_node_with_exex;

#[cfg(feature = "reth")]
use reth::cli::Commands;

/// Configuration for using an Envio HyperSync endpoint as the log data source for a network.
///
/// When present, historical `eth_getLogs` traffic is served by HyperSync while everything
/// else (`eth_call`, receipts, traces, latest-block polling and near-tip log fetches)
/// continues to use the network `rpc` endpoint, which therefore remains required.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HypersyncConfig {
    /// Custom HyperSync endpoint URL. Defaults to `https://{chain_id}.hypersync.xyz`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,

    /// HyperSync API token (see https://envio.dev/app/api-tokens). Supports `${ENV_VAR}`
    /// substitution. Falls back to the `HYPERSYNC_API_TOKEN` or `ENVIO_API_TOKEN`
    /// environment variables when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_token: Option<String>,

    /// Maximum block range per HyperSync logs request during historical sync.
    /// Overrides the network-level `max_block_range` for HyperSync-served requests.
    /// Defaults to 50,000 blocks when neither is set.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_lenient",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub max_block_range: Option<U64>,

    /// Number of concurrent requests the HyperSync client makes internally while
    /// serving a single logs request. Defaults to 20. Lower this to reduce burst
    /// load on the HyperSync endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_concurrency: Option<usize>,

    /// Initial block span per internal HyperSync request, used before the client
    /// has measured data density. Defaults to the client default (1,000 blocks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u64>,

    /// Cap on the block span of a single internal HyperSync request. Unset by
    /// default. On wide sparse ranges *with data*, a cap (e.g. 100000) keeps
    /// multiple requests in flight instead of one serialised scan (~25-30%
    /// faster measured); on ranges dominated by empty blocks it hurts, because
    /// unbounded requests skip empty space in a single round trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_batch_size: Option<u64>,

    /// Response size (bytes) each internal HyperSync request is sized towards.
    /// Defaults to the client default (400 KB). Lower values produce more,
    /// smaller, more parallel requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_bytes_target: Option<u64>,

    /// Which part of indexing HyperSync serves logs for. Defaults to `backfill`.
    #[serde(default, rename = "for", skip_serializing_if = "Option::is_none")]
    pub r#for: Option<HypersyncFor>,
}

/// What `hypersync.for` selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HypersyncFor {
    /// Historical sync only; live indexing at the chain head stays on the `rpc`
    /// endpoint. The default.
    Backfill,
    /// Historical sync and the chain head. rindexer subscribes to the endpoint's
    /// `/height/sse` stream and waits (bounded) for HyperSync to ingest a block before
    /// fetching its logs, so live ranges it serves come from root-validated blocks. RPC
    /// still supplies the tip header and serves any range HyperSync cannot (stream
    /// disconnected, wait timed out, query error).
    Realtime,
}

/// Accepts both plain numbers and strings. The `hypersync` field deserializes through a
/// `serde_yaml::Value`, which is strict about numbers, unlike the raw YAML parser used by
/// `deserialize_option_u64_from_string`.
fn deserialize_option_u64_lenient<'de, D>(deserializer: D) -> Result<Option<U64>, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::Error;
    use std::str::FromStr;

    let value = Option::<serde_yaml::Value>::deserialize(deserializer)?;
    match value {
        None | Some(serde_yaml::Value::Null) => Ok(None),
        Some(serde_yaml::Value::Number(number)) => number
            .as_u64()
            .map(|n| Some(U64::from(n)))
            .ok_or_else(|| D::Error::custom(format!("invalid u64: {number}"))),
        Some(serde_yaml::Value::String(string)) => {
            U64::from_str(&string).map(Some).map_err(D::Error::custom)
        }
        Some(other) => Err(D::Error::custom(format!("expected a number, got: {other:?}"))),
    }
}

/// Supports `hypersync: true` shorthand alongside the full config map form.
fn deserialize_option_hypersync<'de, D>(
    deserializer: D,
) -> Result<Option<HypersyncConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::Error;

    let value = serde_yaml::Value::deserialize(deserializer)?;
    match value {
        serde_yaml::Value::Bool(true) => Ok(Some(HypersyncConfig::default())),
        serde_yaml::Value::Bool(false) | serde_yaml::Value::Null => Ok(None),
        other => HypersyncConfig::deserialize(other).map(Some).map_err(D::Error::custom),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReorgHandlingConfig {
    #[serde(default = "default_reorg_enabled")]
    pub enabled: bool,

    /// Optional override for the block hash window size. When `None`, the
    /// window size is derived from `reorg_safe_distance_for_chain(chain_id)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_size: Option<usize>,
}

fn default_reorg_enabled() -> bool {
    true
}

/// Shared per-network tip-block log fetch: every live stream whose window ends at the chain tip
/// takes its logs from one unfiltered `eth_getLogs` per block instead of issuing its own call.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedTipLogsConfig {
    /// `false` keeps the per-stream tip `eth_getLogs` path on this network.
    #[serde(default = "default_shared_tip_logs_enabled")]
    pub enabled: bool,

    /// Budget, from the first observation of a head block, for a block whose header has a
    /// non-zero logs bloom but answers empty.
    #[serde(default = "default_shared_tip_logs_empty_retry_deadline_ms")]
    pub empty_retry_deadline_ms: u64,

    /// Recent tip blocks kept resident per network.
    #[serde(default = "default_shared_tip_logs_cache_blocks")]
    pub cache_blocks: usize,
}

impl Default for SharedTipLogsConfig {
    fn default() -> Self {
        Self {
            enabled: default_shared_tip_logs_enabled(),
            empty_retry_deadline_ms: default_shared_tip_logs_empty_retry_deadline_ms(),
            cache_blocks: default_shared_tip_logs_cache_blocks(),
        }
    }
}

fn default_shared_tip_logs_enabled() -> bool {
    true
}

fn default_shared_tip_logs_empty_retry_deadline_ms() -> u64 {
    7000
}

fn default_shared_tip_logs_cache_blocks() -> usize {
    32
}

/// The RPC endpoints configured for a network.
///
/// Accepts either a single url string (the historic form) or a list of urls
/// where the first entry is the primary endpoint and the rest are ordered
/// fallbacks:
///
/// ```yaml
/// rpc: https://mainnet.gateway.tenderly.co
/// ```
///
/// ```yaml
/// rpc:
///   - ${ETH_RPC_PRIMARY}
///   - ${ETH_RPC_FALLBACK}
/// ```
///
/// A single url serializes back to the plain string form so existing
/// manifests round-trip unchanged.
///
/// Individual urls are NOT checked for emptiness at parse time - Foundry
/// imports leave non-local `CHAIN_<id>_RPC_URL` values empty, and those
/// manifests must still parse so `validate_manifest_network_rpc_urls` can
/// produce its actionable error. Only a structurally empty list is rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcUrls(Vec<String>);

impl RpcUrls {
    /// Create from a list of urls. Returns `None` when the list is empty.
    pub fn try_new(urls: Vec<String>) -> Option<Self> {
        if urls.is_empty() {
            return None;
        }
        Some(Self(urls))
    }

    /// The primary (first) endpoint url.
    pub fn primary(&self) -> &str {
        &self.0[0]
    }

    /// All endpoint urls in failover order (primary first).
    pub fn all(&self) -> &[String] {
        &self.0
    }

    pub fn iter(&self) -> std::slice::Iter<'_, String> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<String> for RpcUrls {
    fn from(url: String) -> Self {
        Self(vec![url])
    }
}

impl From<&str> for RpcUrls {
    fn from(url: &str) -> Self {
        Self(vec![url.to_string()])
    }
}

impl fmt::Display for RpcUrls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.join(", "))
    }
}

impl Serialize for RpcUrls {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Keep the historic single-string form for single-endpoint networks
        // so serialized manifests stay backwards compatible.
        if self.0.len() == 1 {
            serializer.serialize_str(&self.0[0])
        } else {
            self.0.serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for RpcUrls {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RpcUrlsVisitor;

        impl<'de> Visitor<'de> for RpcUrlsVisitor {
            type Value = RpcUrls;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("an rpc url string or a non-empty list of rpc url strings")
            }

            fn visit_str<E>(self, value: &str) -> Result<RpcUrls, E>
            where
                E: de::Error,
            {
                Ok(RpcUrls(vec![value.to_string()]))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<RpcUrls, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut urls = Vec::new();
                while let Some(url) = seq.next_element::<String>()? {
                    urls.push(url);
                }
                RpcUrls::try_new(urls)
                    .ok_or_else(|| de::Error::custom("rpc must contain at least one url"))
            }
        }

        deserializer.deserialize_any(RpcUrlsVisitor)
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Network {
    pub name: String,

    pub chain_id: u64,

    pub rpc: RpcUrls,

    /// Poll the latest block at a defined frequency. It is recommended that this frequency be a
    /// multiple faster than the networks block time to ensure fast indexing.
    ///
    /// If RPC use is a concern, this can be reduced at the cost of slower indexing of new logs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_poll_frequency: Option<BlockPollFrequency>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_units_per_second: Option<u64>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub max_block_range: Option<U64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub get_logs_settings: Option<GetLogsSettings>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_logs_bloom_checks: Option<bool>,

    /// Use an Envio HyperSync endpoint for historical log fetching on this network.
    /// The `rpc` endpoint is still required for everything HyperSync cannot serve.
    ///
    /// Accepts `hypersync: true` as shorthand for the default endpoint
    /// (`https://{chain_id}.hypersync.xyz`) or a config map for customisation.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_hypersync"
    )]
    pub hypersync: Option<HypersyncConfig>,

    /// Custom Multicall3 contract address for this network.
    /// If not specified, uses the standard address 0xcA11bde05977b3631167028862bE2a173976CA11.
    /// Set to "disabled" to disable Multicall3 batching for this network.
    /// See https://www.multicall3.com/deployments for supported chains.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multicall3_address: Option<String>,

    /// Reth configuration for this network
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg(feature = "reth")]
    pub reth: Option<RethConfig>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg(not(feature = "reth"))]
    pub reth: Option<()>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reorg_handling: Option<ReorgHandlingConfig>,

    /// Shared per-network tip-block log fetch. Omitted means enabled with the defaults of
    /// [`SharedTipLogsConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_tip_logs: Option<SharedTipLogsConfig>,
}

#[cfg(feature = "reth")]
impl Network {
    /// Get the IPC path for the Reth node
    pub fn get_reth_ipc_path(&self) -> Option<String> {
        let reth = self.reth.as_ref()?;
        let cli = reth.to_cli().ok()?;

        match &cli.command {
            Commands::Node(node_cmd) => Some(node_cmd.rpc.ipcpath.clone()),
            _ => None,
        }
    }
    /// Check if Reth is enabled for this network
    pub fn is_reth_enabled(&self) -> bool {
        self.reth.is_some()
    }

    /// Try to start the Reth node for this network
    ///
    /// Returns a Sender for the Reth node if it was started successfully.
    ///
    /// If Reth is not enabled, the function will return None.
    ///
    /// If the Reth node fails to start, the function will return an error.
    pub async fn try_start_reth_node(
        &self,
    ) -> Result<Option<Sender<ChainStateNotification>>, eyre::Error> {
        if !self.is_reth_enabled() {
            return Ok(None);
        }

        let reth_cli = self.reth.as_ref().unwrap().to_cli().map_err(|e| eyre::eyre!(e))?;
        let reth_tx = start_reth_node_with_exex(reth_cli)?;

        // Wait for IPC path to be ready if specified
        if let Some(ipc_path) = self.get_reth_ipc_path() {
            wait_for_ipc_ready(&ipc_path).await?;
        }
        println!("started reth node");

        Ok(Some(reth_tx))
    }
}

#[derive(Debug, Serialize, Clone)]
pub enum AddressFiltering {
    InMemory,
    MaxAddressPerGetLogsRequest(usize),
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct AddressFilteringConfig {
    pub max_address_per_get_logs_request: usize,
}

impl<'de> Deserialize<'de> for AddressFiltering {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error;

        let value = serde_yaml::Value::deserialize(deserializer)?;

        if let Some(s) = value.as_str() {
            if s == "in-memory" {
                return Ok(AddressFiltering::InMemory);
            }
        }

        // Try to deserialize as AddressFilteringConfig
        match AddressFilteringConfig::deserialize(value) {
            Ok(config) => Ok(AddressFiltering::MaxAddressPerGetLogsRequest(
                config.max_address_per_get_logs_request,
            )),
            Err(_) => Err(Error::custom("Invalid AddressFiltering format")),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct GetLogsSettings {
    pub address_filtering: AddressFiltering,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockPollFrequency {
    /// Poll the latest block a defined rate for a network. E.g. 500ms.
    PollRateMs { millis: u64 },
    /// Poll the latest block at factor of the networks block time. E.g. 1/5th of a 2s block time.
    Division { divisor: u32 },
    /// Use very fast block polling designed to index blocks as close to realtime as possible.
    /// This will be at the expense of more RPC calls.
    Rapid,
    /// This will use an RPC balanced / optimised poll rate, it is currently defined as 1/3 of the
    /// networks block rate and is shorthand for `/3`, however may change in the future to represent
    /// use cases where we want to balance speed of indexing with rpc use automatically.
    RpcOptimized,
}

/// Writes the same string forms `Deserialize` accepts, so a manifest written back to disk
/// (`rindexer add contract`, `rindexer phantom`, ...) can still be read.
impl Serialize for BlockPollFrequency {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            BlockPollFrequency::Rapid => serializer.serialize_str("rapid"),
            BlockPollFrequency::RpcOptimized => serializer.serialize_str("optimized"),
            BlockPollFrequency::Division { divisor } => {
                serializer.serialize_str(&format!("/{divisor}"))
            }
            BlockPollFrequency::PollRateMs { millis } => {
                serializer.serialize_str(&millis.to_string())
            }
        }
    }
}

impl<'de> Deserialize<'de> for BlockPollFrequency {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BlockPollFrequencyVisitor;

        impl<'de> Visitor<'de> for BlockPollFrequencyVisitor {
            type Value = BlockPollFrequency;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string representing block poll frequency")
            }

            fn visit_str<E>(self, value: &str) -> Result<BlockPollFrequency, E>
            where
                E: de::Error,
            {
                match value {
                    "rapid" => Ok(BlockPollFrequency::Rapid),
                    "optimized" => Ok(BlockPollFrequency::RpcOptimized),
                    _ if value.starts_with('/') => {
                        let divisor = value[1..].parse::<u32>().map_err(E::custom)?;
                        Ok(BlockPollFrequency::Division { divisor })
                    }
                    _ => {
                        let millis = value.parse::<u64>().map_err(E::custom)?;
                        Ok(BlockPollFrequency::PollRateMs { millis })
                    }
                }
            }
        }

        deserializer.deserialize_str(BlockPollFrequencyVisitor)
    }
}

/// Wait for IPC socket file to be ready
pub async fn wait_for_ipc_ready(ipc_path: &str) -> Result<(), eyre::Error> {
    use alloy::providers::{IpcConnect, Provider, ProviderBuilder};

    let max_retries = 60; // 60 seconds max wait
    let mut last_error = None;

    for i in 0..max_retries {
        // Try to connect to the IPC socket
        let ipc = IpcConnect::new(ipc_path.to_string());
        match ProviderBuilder::new().connect_ipc(ipc).await {
            Ok(provider) => {
                // Try a simple call to ensure it's really ready
                match provider.get_chain_id().await {
                    Ok(_) => {
                        tracing::info!("IPC socket at {} is ready", ipc_path);
                        return Ok(());
                    }
                    Err(e) => {
                        last_error = Some(format!("Connected but get_chain_id failed: {e}"));
                    }
                }
            }
            Err(e) => {
                last_error = Some(format!("Connection failed: {e}"));
            }
        }

        if i == 0 {
            tracing::info!("Waiting for IPC socket at {} to be ready...", ipc_path);
        } else if i % 5 == 0 {
            tracing::info!(
                "Still waiting for IPC socket at {} to be ready... ({}/{})",
                ipc_path,
                i,
                max_retries
            );
        }

        sleep(Duration::from_secs(1)).await;
    }

    Err(eyre::eyre!(
        "IPC socket at {} did not become ready after {} seconds. Last error: {:?}",
        ipc_path,
        max_retries,
        last_error
    ))
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "reth")]
    use reth::cli::Commands;

    use serde_yaml;

    use super::*;

    #[test]
    fn test_network_defaults() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            "#,
        )
        .unwrap();

        assert_eq!(network.name, "ethereum");
        assert_eq!(network.chain_id, 1);
        assert_eq!(network.rpc.primary(), "https://mainnet.gateway.tenderly.co");
        assert_eq!(network.max_block_range, None);
        assert_eq!(network.compute_units_per_second, None);
        assert_eq!(network.block_poll_frequency, None);
    }

    #[test]
    fn test_network_serialization_omits_empty_reth_config() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            "#,
        )
        .unwrap();

        let yaml = serde_yaml::to_string(&network).unwrap();

        assert!(!yaml.contains("reth:"));
    }

    #[test]
    fn test_network_hypersync_absent_by_default() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            "#,
        )
        .unwrap();

        assert!(network.hypersync.is_none());

        let yaml = serde_yaml::to_string(&network).unwrap();
        assert!(!yaml.contains("hypersync"));
    }

    #[test]
    fn test_network_hypersync_bool_shorthand() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            hypersync: true
            "#,
        )
        .unwrap();

        let hypersync = network.hypersync.expect("hypersync should be enabled");
        assert!(hypersync.url.is_none());
        assert!(hypersync.api_token.is_none());
        assert!(hypersync.max_block_range.is_none());
        assert!(hypersync.r#for.is_none());

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            hypersync: false
            "#,
        )
        .unwrap();

        assert!(network.hypersync.is_none());
    }

    #[test]
    fn test_network_hypersync_full_config() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            hypersync:
                url: https://eth.hypersync.xyz
                api_token: test-token
                max_block_range: 100000
                for: realtime
            "#,
        )
        .unwrap();

        let hypersync = network.hypersync.clone().expect("hypersync should be enabled");
        assert_eq!(hypersync.url.as_deref(), Some("https://eth.hypersync.xyz"));
        assert_eq!(hypersync.api_token.as_deref(), Some("test-token"));
        assert_eq!(hypersync.max_block_range, Some(U64::from(100000)));
        assert_eq!(hypersync.r#for, Some(HypersyncFor::Realtime));

        // Round-trips through the manifest writer (`rindexer add contract` etc.).
        let yaml = serde_yaml::to_string(&network).unwrap();
        assert!(yaml.contains("for: realtime"));

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            hypersync:
                for: backfill
            "#,
        )
        .unwrap();
        assert_eq!(network.hypersync.unwrap().r#for, Some(HypersyncFor::Backfill));
    }

    #[test]
    fn test_network_shared_tip_logs_defaults() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            "#,
        )
        .unwrap();

        assert!(network.shared_tip_logs.is_none());
        let yaml = serde_yaml::to_string(&network).unwrap();
        assert!(!yaml.contains("shared_tip_logs"));

        assert_eq!(
            SharedTipLogsConfig::default(),
            SharedTipLogsConfig { enabled: true, empty_retry_deadline_ms: 7000, cache_blocks: 32 }
        );

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            shared_tip_logs:
                cache_blocks: 8
            "#,
        )
        .unwrap();

        let config = network.shared_tip_logs.expect("the stanza is parsed");
        assert_eq!(
            config,
            SharedTipLogsConfig { enabled: true, empty_retry_deadline_ms: 7000, cache_blocks: 8 }
        );

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            shared_tip_logs:
                enabled: false
            "#,
        )
        .unwrap();

        let config = network.shared_tip_logs.expect("the stanza is parsed");
        assert_eq!(
            config,
            SharedTipLogsConfig { enabled: false, empty_retry_deadline_ms: 7000, cache_blocks: 32 }
        );
    }

    /// A user manifest may set only `empty_retry_deadline_ms: 1500`.
    /// That value is a YAML integer. `enabled` and `cache_blocks` stay at their defaults.
    #[test]
    fn shared_tip_logs_integer_deadline_keeps_other_defaults() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            shared_tip_logs:
                empty_retry_deadline_ms: 1500
            "#,
        )
        .unwrap();

        let config = network.shared_tip_logs.expect("the stanza is parsed");
        assert_eq!(
            config,
            SharedTipLogsConfig { enabled: true, empty_retry_deadline_ms: 1500, cache_blocks: 32 }
        );
    }

    #[test]
    fn test_network_block_poll_frequency() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            block_poll_frequency: "rapid"
            "#,
        )
        .unwrap();

        assert_eq!(network.block_poll_frequency, Some(BlockPollFrequency::Rapid));

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            block_poll_frequency: "/3"
            "#,
        )
        .unwrap();

        assert_eq!(network.block_poll_frequency, Some(BlockPollFrequency::Division { divisor: 3 }));

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            block_poll_frequency: "1500"
            "#,
        )
        .unwrap();

        assert_eq!(
            network.block_poll_frequency,
            Some(BlockPollFrequency::PollRateMs { millis: 1500 })
        );

        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            block_poll_frequency: 100
            "#,
        )
        .unwrap();

        assert_eq!(
            network.block_poll_frequency,
            Some(BlockPollFrequency::PollRateMs { millis: 100 })
        );
    }

    #[test]
    fn block_poll_frequency_survives_a_manifest_round_trip() {
        for value in ["rapid", "optimized", "/3", "1500"] {
            let network: Network = serde_yaml::from_str(&format!(
                "name: ethereum\nchain_id: 1\nrpc: https://mainnet.gateway.tenderly.co\nblock_poll_frequency: \"{value}\"\n"
            ))
            .unwrap();

            let written = serde_yaml::to_string(&network).unwrap();
            let reread: Network = serde_yaml::from_str(&written).unwrap_or_else(|e| {
                panic!("`{value}` written as:\n{written}\nfailed to re-read: {e}")
            });

            assert_eq!(reread.block_poll_frequency, network.block_poll_frequency);
        }
    }

    #[cfg(feature = "reth")]
    #[test]
    fn test_network_with_reth_config() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            reth:
                enabled: true
                cli_args:
                    - --ipcpath /custom/reth.ipc
            "#,
        )
        .unwrap();

        assert!(network.reth.is_some());
        let reth = network.reth.as_ref().unwrap();
        assert!(reth.enabled);
        assert_eq!(reth.cli_args, vec!["--ipcpath /custom/reth.ipc"]);

        // Test get_reth_ipc_path
        let ipc_path = network.get_reth_ipc_path();
        assert_eq!(ipc_path, Some("/custom/reth.ipc".to_string()));
    }

    #[cfg(feature = "reth")]
    #[test]
    fn test_network_with_reth_config_no_ipc_path() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            reth:
                enabled: true
                cli_args:
                    - --authrpc.jwtsecret /Users/skanda/secrets/jwt.hex
                    - --authrpc.addr 127.0.0.1
                    - --authrpc.port 8551
                    - --datadir /Volumes/T9/reth
                    - --metrics 127.0.0.1:9001
                    - --chain sepolia
                    - --http
            "#,
        )
        .unwrap();

        assert!(network.reth.is_some());
        let reth = network.reth.as_ref().unwrap();
        assert!(reth.enabled);

        // Test get_reth_ipc_path
        let cli = reth.to_cli().unwrap();
        match &cli.command {
            Commands::Node(node_cmd) => {
                println!("node_cmd: {:?}", node_cmd.rpc.ipcpath);
                // Default IPC path when not specified
                assert!(!node_cmd.rpc.ipcdisable);
            }
            _ => panic!("Expected Node command"),
        }
    }

    #[cfg(feature = "reth")]
    #[test]
    fn test_network_reth_ipc_disabled() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            reth:
                enabled: true
                cli_args:
                    - --ipcdisable
            "#,
        )
        .unwrap();

        // Should return None when IPC is disabled
        let cli = network.reth.as_ref().unwrap().to_cli().unwrap();
        if let Commands::Node(node_cmd) = &cli.command {
            assert!(node_cmd.rpc.ipcdisable);
        }
        // Note: get_reth_ipc_path might still return a default path even with ipcdisable
    }

    #[cfg(feature = "reth")]
    #[test]
    fn test_network_no_reth_config() {
        let network: Network = serde_yaml::from_str(
            r#"
            name: ethereum
            chain_id: 1
            rpc: https://mainnet.gateway.tenderly.co
            "#,
        )
        .unwrap();

        assert!(network.reth.is_none());
        assert_eq!(network.get_reth_ipc_path(), None);
    }
}
