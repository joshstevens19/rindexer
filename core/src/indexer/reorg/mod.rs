pub mod coordinator;
pub mod persistence;
pub mod task;
pub mod window;

#[cfg(feature = "clickhouse")]
use crate::database::clickhouse::client::ClickhouseClient;
#[cfg(feature = "postgres")]
use crate::database::postgres::client::PostgresClient;
use crate::{
    event::callback_registry::{EventCallbackRegistry, TraceCallbackRegistry},
    indexer::fetch_logs::ReorgInfo,
    metrics::indexing as metrics,
    notifications::ChainStateNotification,
};
use alloy::primitives::{B256, U64};
use anyhow::Context;
pub use coordinator::ReorgCoordinator;
pub use persistence::ReorgBlockHashPersistence;
use serde::Serialize;
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex as StdMutex},
};
pub use task::{
    AffectedTable, DerivedColumnJournal, DerivedColumnRollback, DerivedTableInfo,
    DerivedTableRollbackOp, DerivedTableRollbackPlan, EventTableInfo,
};
use tokio::sync::RwLock;
use tracing::{debug, warn};
pub use window::BlockChainWindow;

static EVENT_WRITER_BARRIERS: LazyLock<StdMutex<HashMap<String, Arc<RwLock<()>>>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));

/// One read/write barrier per network: event callbacks hold a read guard while
/// writing, and reorg recovery holds the write guard from snapshot through rollback.
pub(crate) fn event_writer_barrier(network: &str) -> Arc<RwLock<()>> {
    let mut barriers = EVENT_WRITER_BARRIERS.lock().unwrap_or_else(|e| e.into_inner());
    barriers.entry(network.to_string()).or_default().clone()
}

/// Validates that a string is safe to use as a SQL identifier (table name, column name, schema).
/// Rejects anything that doesn't match `[a-zA-Z_][a-zA-Z0-9_]*`.
pub fn validate_sql_identifier(name: &str, kind: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!name.is_empty(), "{kind} must not be empty");
    let first = name.as_bytes()[0];
    anyhow::ensure!(
        first.is_ascii_alphabetic() || first == b'_',
        "{kind} '{name}' must start with a letter or underscore"
    );
    anyhow::ensure!(
        name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "{kind} '{name}' contains invalid characters (only alphanumeric and underscore allowed)"
    );
    Ok(())
}

/// Validates that a SQL condition expression (from YAML `if`/`filter` field) is safe
/// to interpolate into a WHERE clause. Rejects strings containing characters or patterns
/// that could be used for SQL injection: semicolons, comments, quotes, UNION, etc.
pub fn validate_sql_condition(condition: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!condition.is_empty(), "SQL condition must not be empty");
    // Reject injection patterns (comments, statement terminators, string literals)
    for pattern in ["--", "/*", "*/", ";", "'", "\""] {
        anyhow::ensure!(
            !condition.contains(pattern),
            "SQL condition contains forbidden pattern '{pattern}': {condition}"
        );
    }
    // Reject dangerous SQL keywords (case-insensitive)
    let upper = condition.to_ascii_uppercase();
    for keyword in ["UNION", "DROP", "DELETE", "INSERT", "UPDATE", "ALTER", "EXEC", "SLEEP"] {
        anyhow::ensure!(
            !upper.contains(keyword),
            "SQL condition contains forbidden keyword '{keyword}': {condition}"
        );
    }
    Ok(())
}

/// Validates that a string is safe to use as a SQL string literal value
/// (e.g. network names in `WHERE network = '...'`).
/// Allows alphanumeric, underscore, and hyphen.
pub fn validate_sql_value(value: &str, kind: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!value.is_empty(), "{kind} must not be empty");
    anyhow::ensure!(
        value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "{kind} '{value}' contains invalid characters (only alphanumeric, underscore, and hyphen allowed)"
    );
    Ok(())
}

/// Bundles the optional DB clients and callback registries that reorg recovery
/// needs, avoiding parameter sprawl. Stream-retraction fan-out lives on the
/// `ReorgCoordinator` itself so a single detection covers every pipeline on
/// the network.
pub struct ReorgContext<'a> {
    #[cfg(feature = "postgres")]
    pub postgres: Option<&'a PostgresClient>,
    #[cfg(feature = "clickhouse")]
    pub clickhouse: Option<&'a Arc<ClickhouseClient>>,
    pub registry: Option<&'a EventCallbackRegistry>,
    pub trace_registry: Option<&'a TraceCallbackRegistry>,
}

/// Returns `Some(fork_point)` if a reorg was detected and handled (caller should rewind and `continue`),
/// or `None` if no reorg was detected. Returns `Err` if detection or rollback failed.
pub async fn detect_and_handle_reorg(
    coordinator: &mut ReorgCoordinator,
    block_number: u64,
    block_hash: B256,
    parent_hash: B256,
    log_prefix: &str,
    ctx: &ReorgContext<'_>,
) -> anyhow::Result<Option<u64>> {
    let Some(reorg_task) =
        coordinator.on_new_block(block_number, block_hash, parent_hash).await.with_context(
            || format!("{} - Reorg detection failed on block {}", log_prefix, block_number),
        )?
    else {
        return Ok(None);
    };

    let fork_point = reorg_task.fork_point;
    let depth = reorg_task.detection_point.saturating_sub(fork_point) + 1;
    warn!(
        "{} - REORG DETECTED by coordinator on block {} (fork_point: {}, depth: {}). Executing rollback.",
        log_prefix, block_number, fork_point, depth,
    );

    coordinator.handle_reorg(reorg_task, ctx).await.with_context(|| {
        format!("{} - Reorg rollback failed for fork_point {}", log_prefix, fork_point)
    })?;

    Ok(Some(fork_point))
}

/// Broadcast event sent when a reorg is detected and recovery is complete.
/// Available in code-gen mode via `EventContext::reorg_receiver()`.
#[derive(Debug, Clone, Serialize)]
pub struct ReorgEvent {
    pub network: String,
    pub fork_block: u64,
    pub depth: u64,
    pub affected_tx_hashes: Vec<B256>,
    pub indexer_name: String,
    pub contract_name: String,
    pub event_name: String,
}

/// Handles chain state notifications (reorgs, reverts, commits).
/// Used by reth feature-gated providers that emit chain state events.
/// Returns `Some(ReorgInfo)` when a reorg/revert is detected, so the caller
/// can forward it to the main indexing loop for recovery.
pub fn handle_chain_notification(
    notification: ChainStateNotification,
    info_log_name: &str,
    network: &str,
) -> Option<ReorgInfo> {
    match notification {
        ChainStateNotification::Reorged {
            revert_from_block,
            revert_to_block,
            new_from_block,
            new_to_block,
            new_tip_hash,
        } => {
            // reth's `old_range.start()/end()` — `revert_from` is the lowest
            // reverted block, `revert_to` the highest, both inclusive. The
            // reverted span is `[revert_from, revert_to]`.
            let depth = revert_to_block.saturating_sub(revert_from_block) + 1;
            metrics::record_reorg(network, depth);

            warn!(
                "{} - REORG (reth): revert blocks {} to {}, re-index {} to {} (new tip: {})",
                info_log_name,
                revert_from_block,
                revert_to_block,
                new_from_block,
                new_to_block,
                new_tip_hash
            );

            Some(ReorgInfo {
                fork_block: U64::from(revert_from_block),
                depth,
                affected_tx_hashes: vec![],
            })
        }
        ChainStateNotification::Reverted { from_block, to_block } => {
            let depth = to_block.saturating_sub(from_block) + 1;
            metrics::record_reorg(network, depth);

            warn!(
                "{} - CHAIN REVERTED (reth): blocks {} to {} have been reverted",
                info_log_name, from_block, to_block
            );

            Some(ReorgInfo { fork_block: U64::from(from_block), depth, affected_tx_hashes: vec![] })
        }
        ChainStateNotification::Committed { from_block, to_block, tip_hash } => {
            debug!(
                "{} - Chain committed: blocks {} to {} (tip: {})",
                info_log_name, from_block, to_block, tip_hash
            );
            None
        }
    }
}

/// Effective `reorg_safe_distance` (in blocks) for the finalized-delivery
/// buffer on `network`. Equal to the maximum distance demanded by any contract
/// or native-transfer config that touches the network: a contract that sets
/// `reorg_safe_distance: custom(2)` wants a tighter finality window, so we
/// honor it by not holding events longer. Any source that leaves
/// `reorg_safe_distance` unset (or sets `false`, meaning disabled) contributes
/// the chain default to the max, so unset configs never shrink the buffer
/// below the safe chain-level value.
///
/// Returns the chain default when no contract or NT config touches the
/// network (unusual — would mean the network has no indexing targets).
pub fn finalized_buffer_distance_for_network(
    manifest: &crate::manifest::core::Manifest,
    network: &str,
    chain_id: u64,
) -> u64 {
    let chain_default = reorg_safe_distance_for_chain(chain_id);
    let mut observed: Vec<u64> = Vec::new();

    for contract in manifest.all_contracts() {
        if contract.details.iter().any(|d| d.network == network) {
            let d = contract
                .reorg_safe_distance
                .and_then(|rsd| rsd.resolve(chain_id))
                .unwrap_or(chain_default);
            observed.push(d);
        }
    }

    if manifest.native_transfers.enabled {
        let touches = match &manifest.native_transfers.networks {
            Some(nets) => nets.iter().any(|n| n.network == network),
            None => manifest.networks.iter().any(|n| n.name == network),
        };
        if touches {
            let d = manifest
                .native_transfers
                .reorg_safe_distance
                .and_then(|rsd| rsd.resolve(chain_id))
                .unwrap_or(chain_default);
            observed.push(d);
        }
    }

    observed.into_iter().max().unwrap_or(chain_default)
}

/// Returns the default safe reorg distance (in blocks) for a given chain.
/// Used when `reorg_safe_distance: true` in YAML (no custom override).
pub fn reorg_safe_distance_for_chain(chain_id: u64) -> u64 {
    match chain_id {
        // Ethereum mainnet — Casper FFG finality (~13 min, 2 epochs)
        1 => 20,
        // Polygon PoS — historically deep reorgs (157-block in Feb 2023)
        137 => 200,
        // Arbitrum One — sequencer-ordered, no observed reorgs
        42161 => 24,
        // Optimism — sequencer-ordered, no observed reorgs
        10 => 24,
        // Base — sequencer-ordered (Coinbase), no observed reorgs
        8453 => 24,
        // BNB Smart Chain — 3s blocks, DPoS
        56 => 24,
        // Avalanche C-Chain — sub-second finality with Snowman consensus
        43114 => 12,
        // Gnosis Chain (xDai) — POSDAO/AuRa consensus
        100 => 24,
        // HyperEVM mainnet / testnet — secured by HyperBFT (HotStuff-based), one-block finality;
        // ~1s small blocks, so 24 also leaves headroom for lagging RPC endpoints
        999 | 998 => 24,
        // All other chains — conservative default
        _ => 64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::manifest::contract::ReorgSafeDistance;

    // ======================================================================
    // validate_sql_identifier / validate_sql_value
    // ======================================================================

    #[test]
    fn test_validate_sql_identifier_valid() {
        assert!(validate_sql_identifier("users", "test").is_ok());
        assert!(validate_sql_identifier("_private", "test").is_ok());
        assert!(validate_sql_identifier("table_123", "test").is_ok());
        assert!(validate_sql_identifier("CamelCase", "test").is_ok());
    }

    #[test]
    fn test_validate_sql_identifier_rejects_invalid() {
        assert!(validate_sql_identifier("", "test").is_err());
        assert!(validate_sql_identifier("123start", "test").is_err());
        assert!(validate_sql_identifier("has space", "test").is_err());
        assert!(validate_sql_identifier("has-hyphen", "test").is_err());
        assert!(validate_sql_identifier("drop;--", "test").is_err());
        assert!(validate_sql_identifier("table'name", "test").is_err());
    }

    #[test]
    fn test_validate_sql_value_valid() {
        assert!(validate_sql_value("ethereum", "test").is_ok());
        assert!(validate_sql_value("polygon-mainnet", "test").is_ok());
        assert!(validate_sql_value("bsc_testnet", "test").is_ok());
        assert!(validate_sql_value("chain123", "test").is_ok());
    }

    #[test]
    fn test_validate_sql_value_rejects_invalid() {
        assert!(validate_sql_value("", "test").is_err());
        assert!(validate_sql_value("has space", "test").is_err());
        assert!(validate_sql_value("net'; DROP TABLE --", "test").is_err());
        assert!(validate_sql_value("name'quote", "test").is_err());
    }

    #[test]
    fn test_reorg_safe_distance_for_chain() {
        assert_eq!(reorg_safe_distance_for_chain(1), 20); // Ethereum
        assert_eq!(reorg_safe_distance_for_chain(137), 200); // Polygon
        assert_eq!(reorg_safe_distance_for_chain(42161), 24); // Arbitrum
        assert_eq!(reorg_safe_distance_for_chain(10), 24); // Optimism
        assert_eq!(reorg_safe_distance_for_chain(8453), 24); // Base
        assert_eq!(reorg_safe_distance_for_chain(56), 24); // BNB
        assert_eq!(reorg_safe_distance_for_chain(43114), 12); // Avalanche
        assert_eq!(reorg_safe_distance_for_chain(100), 24); // Gnosis
        assert_eq!(reorg_safe_distance_for_chain(999), 24); // HyperEVM
        assert_eq!(reorg_safe_distance_for_chain(998), 24); // HyperEVM testnet
        assert_eq!(reorg_safe_distance_for_chain(123_456), 64); // Unknown chain
    }

    // ======================================================================
    // ReorgSafeDistance serde (untagged enum: bool | u64)
    // ======================================================================

    #[test]
    fn test_reorg_safe_distance_serde_true() {
        let yaml = "true";
        let val: ReorgSafeDistance = serde_yaml::from_str(yaml).unwrap();
        assert!(matches!(val, ReorgSafeDistance::Enabled(true)));
    }

    #[test]
    fn test_reorg_safe_distance_serde_false() {
        let yaml = "false";
        let val: ReorgSafeDistance = serde_yaml::from_str(yaml).unwrap();
        assert!(matches!(val, ReorgSafeDistance::Enabled(false)));
    }

    #[test]
    fn test_reorg_safe_distance_serde_custom_u64() {
        let yaml = "200";
        let val: ReorgSafeDistance = serde_yaml::from_str(yaml).unwrap();
        assert!(matches!(val, ReorgSafeDistance::Custom(200)));
    }

    #[test]
    fn test_reorg_safe_distance_serde_roundtrip() {
        let variants = vec![
            ReorgSafeDistance::Enabled(true),
            ReorgSafeDistance::Enabled(false),
            ReorgSafeDistance::Custom(42),
        ];
        for original in variants {
            let yaml = serde_yaml::to_string(&original).unwrap();
            let parsed: ReorgSafeDistance = serde_yaml::from_str(&yaml).unwrap();
            assert_eq!(original.resolve(1), parsed.resolve(1));
        }
    }

    // ======================================================================
    // ReorgSafeDistance::resolve()
    // ======================================================================

    #[test]
    fn test_resolve_enabled_true_uses_chain_default() {
        let rsd = ReorgSafeDistance::Enabled(true);
        assert_eq!(rsd.resolve(137), Some(200)); // Polygon default
        assert_eq!(rsd.resolve(1), Some(20)); // Ethereum default
        assert_eq!(rsd.resolve(123_456), Some(64)); // Unknown chain fallback
    }

    #[test]
    fn test_resolve_enabled_false_returns_none() {
        let rsd = ReorgSafeDistance::Enabled(false);
        assert_eq!(rsd.resolve(137), None);
        assert_eq!(rsd.resolve(1), None);
    }

    #[test]
    fn test_resolve_custom_overrides_chain_default() {
        let rsd = ReorgSafeDistance::Custom(500);
        assert_eq!(rsd.resolve(137), Some(500));
        assert_eq!(rsd.resolve(1), Some(500));
        assert_eq!(rsd.resolve(999), Some(500));
    }

    // ======================================================================
    // handle_chain_notification()
    // ======================================================================

    #[test]
    fn test_handle_chain_notification_reorged() {
        // reth emits `revert_from_block = old_range.start()` (lowest reverted)
        // and `revert_to_block = old_range.end()` (highest reverted), both
        // inclusive. Blocks 101..=110 reverted → 10 blocks, fork_block=101.
        let notification = ChainStateNotification::Reorged {
            revert_from_block: 101,
            revert_to_block: 110,
            new_from_block: 101,
            new_to_block: 112,
            new_tip_hash: B256::from([0xab; 32]),
        };
        let result = handle_chain_notification(notification, "test", "polygon");
        assert!(result.is_some());
        let reorg = result.unwrap();
        assert_eq!(reorg.fork_block, U64::from(101));
        assert_eq!(reorg.depth, 10);
        assert!(reorg.affected_tx_hashes.is_empty());
    }

    #[test]
    fn test_handle_chain_notification_reverted() {
        // Blocks 196..=200 reverted → 5 blocks, fork_block=196.
        let notification = ChainStateNotification::Reverted { from_block: 196, to_block: 200 };
        let result = handle_chain_notification(notification, "test", "ethereum");
        assert!(result.is_some());
        let reorg = result.unwrap();
        assert_eq!(reorg.fork_block, U64::from(196));
        assert_eq!(reorg.depth, 5);
    }

    #[test]
    fn test_handle_chain_notification_committed_returns_none() {
        let notification = ChainStateNotification::Committed {
            from_block: 100,
            to_block: 200,
            tip_hash: B256::ZERO,
        };
        let result = handle_chain_notification(notification, "test", "polygon");
        assert!(result.is_none());
    }

    // ======================================================================
    // ReorgEvent serialization
    // ======================================================================

    #[test]
    fn test_reorg_event_serialization() {
        let tx_hash = B256::from([0xde; 32]);
        let event = ReorgEvent {
            network: "polygon".to_string(),
            fork_block: 1000,
            depth: 3,
            affected_tx_hashes: vec![tx_hash],
            indexer_name: "TestIndexer".to_string(),
            contract_name: "USDC".to_string(),
            event_name: "Transfer".to_string(),
        };

        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["network"], "polygon");
        assert_eq!(json["fork_block"], 1000);
        assert_eq!(json["depth"], 3);
        assert_eq!(json["indexer_name"], "TestIndexer");
        assert_eq!(json["contract_name"], "USDC");
        assert_eq!(json["event_name"], "Transfer");

        let hashes = json["affected_tx_hashes"].as_array().unwrap();
        assert_eq!(hashes.len(), 1);
        let hash_str = hashes[0].as_str().unwrap();
        assert!(hash_str.starts_with("0x"));
        assert_eq!(hash_str.len(), 66); // "0x" + 64 hex chars
    }

    #[test]
    fn test_reorg_event_empty_tx_hashes() {
        let event = ReorgEvent {
            network: "ethereum".to_string(),
            fork_block: 5000,
            depth: 1,
            affected_tx_hashes: vec![],
            indexer_name: "Idx".to_string(),
            contract_name: "DAI".to_string(),
            event_name: "Approval".to_string(),
        };

        let json = serde_json::to_value(&event).unwrap();
        assert!(json["affected_tx_hashes"].as_array().unwrap().is_empty());
    }
}
