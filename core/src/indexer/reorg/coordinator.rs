use super::{
    event_writer_barrier,
    persistence::ReorgBlockHashPersistence,
    task::{DerivedTableInfo, DerivedTableRollbackPlan, EventTableInfo, ReorgTask},
    window::{BlockChainWindow, ParentValidation},
    ReorgContext,
};
use crate::{
    event::callback_registry::ReorgNotification, metrics::indexing as metrics,
    provider::ChainProvider, streams::StreamsClients,
};
use alloy::primitives::{B256, U64};
use anyhow::Context;
use std::{str::FromStr, sync::Arc};
use tokio::sync::OwnedRwLockWriteGuard;
use tracing::{debug, info, warn};

/// Number of blocks between periodic flushes of the in-memory block window to the database.
/// Balances write frequency against data-loss risk on crash.
const FLUSH_INTERVAL: u64 = 50;

enum MismatchKind {
    HeadReplaced,
    ParentMismatch,
}

impl MismatchKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            MismatchKind::HeadReplaced => "Head",
            MismatchKind::ParentMismatch => "Parent",
        }
    }
}

pub struct ReorgCoordinator {
    network: String,
    window: BlockChainWindow,
    persistence: Arc<ReorgBlockHashPersistence>,
    provider: Option<Arc<dyn ChainProvider>>,
    event_tables: Vec<EventTableInfo>,
    derived_tables: Vec<DerivedTableInfo>,
    rollback_plan: DerivedTableRollbackPlan,
    /// Retained after a failed rollback so no event writer can race ahead of its retry.
    rollback_writer_guard: Option<OwnedRwLockWriteGuard<()>>,
    /// All `StreamsClients` configured for this network across every indexing
    /// pipeline (contract events + native transfers). When a reorg is handled
    /// we fan the retraction notification across all of them so consumers
    /// receive it regardless of which pipeline detected the reorg first.
    /// The outer `Arc<Option<...>>` matches the registry-side ownership; only
    /// entries whose inner `Option` is `Some` are iterated. The caller is
    /// expected to pre-filter out `None`-valued entries at construction time.
    streams_clients: Vec<Arc<Option<StreamsClients>>>,
    blocks_since_flush: u64,
    /// When `Some(watermark)`, reorg hash validation is suspended following
    /// an RPC endpoint switch. A lagging replacement endpoint can serve
    /// different-but-canonical hashes for blocks the previous endpoint
    /// already validated; treating those as hash mismatches would
    /// trigger a spurious rollback (DB deletes + stream retractions). While
    /// suspended, tips at or below the watermark (the last validated window
    /// block at switch time) are ignored; the first tip past it revalidates
    /// the whole window against the new endpoint and either resumes cleanly
    /// or reports the divergence as a real reorg.
    suspended_below: Option<u64>,
}

impl ReorgCoordinator {
    pub fn new(
        network: String,
        window: BlockChainWindow,
        persistence: Arc<ReorgBlockHashPersistence>,
        provider: Arc<dyn ChainProvider>,
        event_tables: Vec<EventTableInfo>,
        derived_tables: Vec<DerivedTableInfo>,
        streams_clients: Vec<Arc<Option<StreamsClients>>>,
    ) -> anyhow::Result<Self> {
        super::validate_sql_value(&network, "network name")?;
        Ok(Self {
            network,
            window,
            persistence,
            provider: Some(provider),
            event_tables,
            derived_tables,
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients,
            blocks_since_flush: 0,
            suspended_below: None,
        })
    }

    /// Suspend reorg hash validation because the provider failed over to a
    /// different RPC endpoint. The watermark is the last validated window
    /// block: tips at or below it are ignored (a lagging replacement
    /// endpoint must not be compared against blocks the previous endpoint
    /// validated), and the first tip past it triggers a full window
    /// revalidation against the new endpoint before validation resumes.
    ///
    /// No-op when the window is empty (nothing validated yet) or validation
    /// is already suspended (the watermark cannot move while suspended -
    /// nothing is inserted).
    pub fn suspend_for_endpoint_switch(&mut self) {
        if self.suspended_below.is_some() {
            return;
        }
        let Some(watermark) = self.window.latest_block() else {
            return;
        };
        self.suspended_below = Some(watermark);
        warn!(
            network = %self.network,
            watermark,
            "RPC endpoint switched - suspending reorg hash validation until the new endpoint's tip passes the last validated block"
        );
    }

    pub(crate) fn with_rollback_plan(mut self, rollback_plan: DerivedTableRollbackPlan) -> Self {
        self.rollback_plan = rollback_plan;
        self
    }

    /// Called on each new block during live indexing.
    /// Returns `Some(ReorgTask)` if a reorg is detected, `None` otherwise.
    pub async fn on_new_block(
        &mut self,
        block_number: u64,
        block_hash: B256,
        parent_hash: B256,
    ) -> anyhow::Result<Option<ReorgTask>> {
        if let Some(watermark) = self.suspended_below {
            if block_number <= watermark {
                // The replacement endpoint is still behind the blocks the
                // previous endpoint validated. Its (possibly
                // different-but-canonical) hashes must not be compared
                // against the window - ignore the tip until it passes the
                // watermark.
                debug!(
                    network = %self.network,
                    block_number,
                    watermark,
                    "Ignoring tip at/below the validated watermark while reorg validation is suspended (endpoint switch)"
                );
                return Ok(None);
            }
            if let Some(task) = self.resume_after_endpoint_switch(watermark).await? {
                return Ok(Some(task));
            }
        }

        // Only a height the window already holds matters: a new height (`None`) or the same
        // hash again falls through to parent validation, while a different hash at a stored
        // height means the head was replaced, which is a reorg.
        if let Some(&(stored_block_hash, _)) = self.window.get(block_number) {
            if block_hash != stored_block_hash {
                return self
                    .handle_mismatch(
                        block_number,
                        stored_block_hash,
                        block_hash,
                        MismatchKind::HeadReplaced,
                    )
                    .await;
            }
        }

        match self.window.validate_parent(block_number, parent_hash) {
            ParentValidation::Valid => {
                self.window.insert(block_number, block_hash, parent_hash);
                self.persist_and_maybe_prune(block_number, block_hash, parent_hash).await?;
                self.flush_finalized_buffers(block_number).await;
                Ok(None)
            }
            ParentValidation::NoPreviousBlock => {
                if self.window.is_empty() || block_number == 0 {
                    self.window.insert(block_number, block_hash, parent_hash);
                    self.persist_and_maybe_prune(block_number, block_hash, parent_hash).await?;
                    self.flush_finalized_buffers(block_number).await;
                    return Ok(None);
                }

                // Gap detected: the poller skipped one or more blocks. Fetch the
                // missing blocks from the canonical chain, then validate each one
                // against the window to detect reorgs that happened during the gap.
                let window_latest = self.window.latest_block().unwrap(); // safe: window non-empty
                let gap_start = window_latest + 1;
                let gap_end = block_number; // exclusive — we don't fetch block_number itself
                if gap_start < gap_end {
                    info!(
                        network = %self.network,
                        block_number,
                        window_latest,
                        gap_size = gap_end - gap_start,
                        "Filling block gap in reorg window"
                    );
                    if let Some(provider) = &self.provider {
                        let missing: Vec<U64> = (gap_start..gap_end).map(U64::from).collect();
                        if let Ok(blocks) =
                            provider.get_block_by_number_batch(&missing, false).await
                        {
                            // Validate each fetched block against the window in order.
                            // The first fetched block's parent_hash must match the
                            // window's latest block hash — if it doesn't, a reorg
                            // happened during the gap.
                            for b in &blocks {
                                match self
                                    .window
                                    .validate_parent(b.header.number, b.header.parent_hash)
                                {
                                    ParentValidation::Mismatch { expected, got } => {
                                        return self
                                            .handle_mismatch(
                                                block_number,
                                                expected,
                                                got,
                                                MismatchKind::ParentMismatch,
                                            )
                                            .await;
                                    }
                                    _ => {
                                        self.window.insert(
                                            b.header.number,
                                            b.header.hash,
                                            b.header.parent_hash,
                                        );
                                        self.persist_and_maybe_prune(
                                            b.header.number,
                                            b.header.hash,
                                            b.header.parent_hash,
                                        )
                                        .await?;
                                    }
                                }
                            }
                        }
                    }
                }

                // Re-validate the incoming block now that the gap is filled.
                self.insert_or_detect_reorg(block_number, block_hash, parent_hash).await
            }
            ParentValidation::Mismatch { expected, got } => {
                self.handle_mismatch(block_number, expected, got, MismatchKind::ParentMismatch)
                    .await
            }
        }
    }

    /// The new endpoint's tip passed the suspension watermark: revalidate the
    /// whole window against its canonical view before resuming reorg hash
    /// validation.
    ///
    /// - Every window hash the new endpoint confirms → resume cleanly.
    /// - A divergent hash at or below the watermark → the blocks we indexed
    ///   from the previous endpoint were orphaned: that is a REAL reorg from
    ///   this indexer's perspective, so a `ReorgTask` rolling back from the
    ///   first divergent block is returned.
    /// - Window cannot be refetched (or no provider) → rebuild the window
    ///   from scratch: conservative, no rollback without evidence, at the
    ///   cost of a shallow-reorg detection blind spot for blocks at or below
    ///   the watermark.
    async fn resume_after_endpoint_switch(
        &mut self,
        watermark: u64,
    ) -> anyhow::Result<Option<ReorgTask>> {
        self.suspended_below = None;

        let block_numbers = self.window.block_numbers();
        if block_numbers.is_empty() {
            return Ok(None);
        }

        let Some(provider) = &self.provider else {
            warn!(
                network = %self.network,
                watermark,
                "No provider available to revalidate the reorg window after an endpoint switch - rebuilding the window from scratch"
            );
            self.window.clear();
            return Ok(None);
        };

        let block_numbers_u64: Vec<U64> = block_numbers.iter().map(|&n| U64::from(n)).collect();
        let blocks = match provider.get_block_by_number_batch(&block_numbers_u64, false).await {
            Ok(blocks) => blocks,
            Err(e) => {
                warn!(
                    network = %self.network,
                    watermark,
                    error = %e,
                    "Failed to refetch the reorg window from the new endpoint - rebuilding the window from scratch (shallow reorgs at or below the watermark will not be detected)"
                );
                self.window.clear();
                return Ok(None);
            }
        };

        // Compare the window against the new endpoint's canonical view.
        // Blocks the endpoint did not return are inconclusive and skipped
        // rather than treated as divergence.
        let canonical: std::collections::BTreeMap<u64, B256> =
            blocks.iter().map(|b| (b.header.number, b.header.hash)).collect();

        let divergence = block_numbers.iter().copied().find(|number| {
            match (canonical.get(number), self.window.get(*number)) {
                (Some(canonical_hash), Some((stored_hash, _))) => canonical_hash != stored_hash,
                _ => false,
            }
        });

        let Some(fork_point) = divergence else {
            info!(
                network = %self.network,
                watermark,
                "Reorg window revalidated after endpoint switch - resuming reorg hash validation"
            );
            return Ok(None);
        };

        // The new endpoint disagrees about blocks we already validated and
        // indexed: those blocks were orphaned while (or before) we switched.
        let depth = watermark.saturating_sub(fork_point) + 1;
        warn!(
            network = %self.network,
            fork_point,
            watermark,
            depth,
            "Endpoint switch revealed a reorg - window hashes diverge from the new endpoint's canonical chain"
        );
        metrics::record_reorg_detection_source(&self.network, "endpoint_switch");
        metrics::record_reorg(&self.network, depth);

        let canonical_blocks: Vec<(u64, B256, B256)> =
            blocks.iter().map(|b| (b.header.number, b.header.hash, b.header.parent_hash)).collect();

        Ok(Some(ReorgTask {
            network: self.network.clone(),
            fork_point,
            detection_point: watermark,
            event_tables: self.event_tables.clone(),
            derived_tables: self.derived_tables.clone(),
            canonical_blocks,
        }))
    }

    /// Insert a block after validation, or trigger reorg detection on mismatch.
    async fn insert_or_detect_reorg(
        &mut self,
        block_number: u64,
        block_hash: B256,
        parent_hash: B256,
    ) -> anyhow::Result<Option<ReorgTask>> {
        match self.window.validate_parent(block_number, parent_hash) {
            ParentValidation::Valid | ParentValidation::NoPreviousBlock => {
                self.window.insert(block_number, block_hash, parent_hash);
                self.persist_and_maybe_prune(block_number, block_hash, parent_hash).await?;
                self.flush_finalized_buffers(block_number).await;
                Ok(None)
            }
            ParentValidation::Mismatch { expected, got } => {
                self.handle_mismatch(block_number, expected, got, MismatchKind::ParentMismatch)
                    .await
            }
        }
    }

    /// Fan `StreamsClients::flush_finalized` out in parallel across every
    /// `StreamsClients` on this network, awaiting all results. Errors are
    /// logged but not propagated — a flush failure must not stop live
    /// indexing; the next block will retry any still-buffered events.
    ///
    /// Fanning out in parallel matches the shape of the `stream_reorg` fanout
    /// in `handle_reorg`: with N streams configured at ~RTT each, serial
    /// awaits stack to N*RTT and block the indexing pipeline.
    async fn flush_finalized_buffers(&self, block_number: u64) {
        if self.streams_clients.is_empty() {
            return;
        }
        let snapshot: Vec<Arc<Option<StreamsClients>>> =
            self.streams_clients.iter().map(Arc::clone).collect();
        let network = self.network.clone();
        let futures = snapshot.into_iter().filter_map(|clients_arc| {
            clients_arc.as_ref().as_ref()?;
            let network = network.clone();
            Some(async move {
                let clients = clients_arc.as_ref().as_ref().expect("filter_map above ensures Some");
                (network.clone(), clients.flush_finalized(&network, block_number).await)
            })
        });
        let results = futures::future::join_all(futures).await;
        for (network, res) in results {
            if let Err(e) = res {
                warn!(
                    network = %network,
                    block_number,
                    error = ?e,
                    "Finalized buffer flush failed"
                );
            }
        }
    }

    /// Common path for hash mismatch: log, find fork point, return ReorgTask.
    async fn handle_mismatch(
        &mut self,
        block_number: u64,
        expected: B256,
        got: B256,
        kind: MismatchKind,
    ) -> anyhow::Result<Option<ReorgTask>> {
        let Some((fork_point, canonical_blocks)) = self.find_fork_point().await? else {
            warn!(
                network = %self.network,
                block_number,
                %expected,
                %got,
                "{} hash mismatch from inconsistent RPC response - ignoring",
                kind.as_str()
            );
            return Ok(None);
        };

        warn!(
            network = %self.network,
            block_number,
            %expected,
            %got,
            "{} hash mismatch — reorg detected",
            kind.as_str()
        );
        metrics::record_reorg_detection_source(&self.network, "rpc");

        let depth = block_number.saturating_sub(fork_point) + 1;
        metrics::record_reorg(&self.network, depth);

        Ok(Some(ReorgTask {
            network: self.network.clone(),
            fork_point,
            detection_point: block_number,
            event_tables: self.event_tables.clone(),
            derived_tables: self.derived_tables.clone(),
            canonical_blocks,
        }))
    }

    /// Called once on restart before indexing resumes.
    /// Checks whether any blocks in the window were reorged while offline.
    pub async fn validate_on_startup(&self) -> anyhow::Result<Option<ReorgTask>> {
        let block_numbers = self.window.block_numbers();
        if block_numbers.is_empty() {
            return Ok(None);
        }

        let provider = self
            .provider
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No provider configured for startup validation"))?;

        let block_numbers_u64: Vec<U64> = block_numbers.iter().map(|&n| U64::from(n)).collect();
        let blocks = provider
            .get_block_by_number_batch(&block_numbers_u64, false)
            .await
            .context("Failed to fetch blocks for startup validation")?;

        let canonical: Vec<(u64, B256)> =
            blocks.iter().map(|b| (b.header.number, b.header.hash)).collect();

        match self.window.find_fork_point(&canonical) {
            Some(last_match) => {
                // Check if the last match is the latest block — all good, no reorg
                let latest = self.window.latest_block().unwrap_or(0);
                if last_match >= latest {
                    info!(
                        network = %self.network,
                        "Startup validation: all blocks match canonical chain"
                    );
                    return Ok(None);
                }

                // last_match is the highest block whose hash still matches the canonical chain.
                // The fork therefore starts at last_match + 1 (the first divergent block).
                let fork_point = last_match + 1;
                let detection_point = latest;
                let depth = detection_point.saturating_sub(fork_point) + 1;
                warn!(
                    network = %self.network,
                    fork_point,
                    detection_point,
                    depth,
                    "Startup validation: offline reorg detected"
                );
                metrics::record_reorg_detection_source(&self.network, "startup");
                metrics::record_reorg(&self.network, depth);

                Ok(Some(ReorgTask {
                    network: self.network.clone(),
                    fork_point,
                    detection_point,
                    event_tables: self.event_tables.clone(),
                    derived_tables: self.derived_tables.clone(),
                    canonical_blocks: vec![],
                }))
            }
            None => {
                // Entire window reorged
                let oldest = self.window.oldest_block().unwrap_or(0);
                let latest = self.window.latest_block().unwrap_or(0);
                let depth = latest.saturating_sub(oldest) + 1;
                warn!(
                    network = %self.network,
                    oldest,
                    latest,
                    depth,
                    "Startup validation: entire window reorged"
                );
                metrics::record_reorg_detection_source(&self.network, "startup");
                metrics::record_reorg(&self.network, depth);

                Ok(Some(ReorgTask {
                    network: self.network.clone(),
                    fork_point: oldest,
                    detection_point: latest,
                    event_tables: self.event_tables.clone(),
                    derived_tables: self.derived_tables.clone(),
                    canonical_blocks: vec![],
                }))
            }
        }
    }

    /// Create a ReorgTask for a known block range (e.g. from removed-logs detection).
    /// The caller is responsible for executing the task via `handle_reorg`.
    pub fn try_create_reorg_task_for_block_range(
        &self,
        fork_point: u64,
        detection_point: u64,
    ) -> anyhow::Result<ReorgTask> {
        anyhow::ensure!(
            fork_point <= detection_point,
            "fork_point ({}) must be <= detection_point ({})",
            fork_point,
            detection_point
        );
        metrics::record_reorg_detection_source(&self.network, "removed_logs");
        Ok(ReorgTask {
            network: self.network.clone(),
            fork_point,
            detection_point,
            event_tables: self.event_tables.clone(),
            derived_tables: self.derived_tables.clone(),
            canonical_blocks: vec![],
        })
    }

    /// Handle reth ExEx notification — fork point provided directly. Matches
    /// reth's `old_range.start()/end()` convention: `revert_from_block` is
    /// the lowest reverted block (first reorged), `revert_to_block` is the
    /// highest. Both are inclusive; the reverted span is
    /// `[revert_from_block, revert_to_block]`.
    pub fn on_exex_reorg(
        &self,
        revert_from_block: u64,
        revert_to_block: u64,
    ) -> anyhow::Result<ReorgTask> {
        anyhow::ensure!(
            revert_from_block <= revert_to_block,
            "revert_from_block ({}) must be <= revert_to_block ({})",
            revert_from_block,
            revert_to_block
        );
        metrics::record_reorg_detection_source(&self.network, "exex");
        metrics::record_reorg(&self.network, revert_to_block - revert_from_block + 1);
        Ok(ReorgTask {
            network: self.network.clone(),
            fork_point: revert_from_block,
            detection_point: revert_to_block,
            event_tables: self.event_tables.clone(),
            derived_tables: self.derived_tables.clone(),
            canonical_blocks: vec![],
        })
    }

    /// Find the fork point by comparing window entries against canonical chain from RPC.
    /// Returns `Some((fork_point, canonical_blocks))` where canonical_blocks are the
    /// `(block_number, block_hash, parent_hash)` tuples fetched from the RPC,
    /// so callers can reuse them without a second fetch. Returns `None` when every
    /// window entry matches the RPC, i.e. there is no fork.
    async fn find_fork_point(&self) -> anyhow::Result<Option<(u64, Vec<(u64, B256, B256)>)>> {
        let block_numbers = self.window.block_numbers();
        anyhow::ensure!(!block_numbers.is_empty(), "Cannot find fork point: window is empty");

        let provider = self
            .provider
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No provider configured for fork point detection"))?;

        let block_numbers_u64: Vec<U64> = block_numbers.iter().map(|&n| U64::from(n)).collect();
        let blocks = provider
            .get_block_by_number_batch(&block_numbers_u64, false)
            .await
            .context("Failed to fetch blocks for fork point detection")?;

        let canonical: Vec<(u64, B256)> =
            blocks.iter().map(|b| (b.header.number, b.header.hash)).collect();

        let canonical_blocks: Vec<(u64, B256, B256)> =
            blocks.iter().map(|b| (b.header.number, b.header.hash, b.header.parent_hash)).collect();

        Ok(match self.window.find_fork_point(&canonical) {
            Some(last_match) if Some(last_match) == self.window.latest_block() => None,
            Some(last_match) => Some((last_match + 1, canonical_blocks)),
            None => Some((block_numbers[0], canonical_blocks)),
        })
    }

    /// Execute a reorg task through the coordinator, keeping internals encapsulated.
    pub async fn handle_reorg(
        &mut self,
        reorg_task: ReorgTask,
        ctx: &ReorgContext<'_>,
    ) -> anyhow::Result<()> {
        let writer_guard = match self.rollback_writer_guard.take() {
            Some(guard) => guard,
            None => event_writer_barrier(&self.network).write_owned().await,
        };
        let result = match reorg_task
            .execute_with_rollback_plan(
                &mut self.window,
                #[cfg(feature = "postgres")]
                ctx.postgres,
                #[cfg(feature = "clickhouse")]
                ctx.clickhouse,
                self.provider.as_ref(),
                &self.rollback_plan,
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                self.rollback_writer_guard = Some(writer_guard);
                return Err(error);
            }
        };
        drop(writer_guard);

        let affected_tx_hashes: Vec<B256> =
            result.affected_tx_hashes.iter().filter_map(|h| B256::from_str(h).ok()).collect();

        if ctx.registry.is_some() || ctx.trace_registry.is_some() {
            let notification = ReorgNotification {
                network: reorg_task.network.clone(),
                fork_block: reorg_task.fork_point,
                detection_block: reorg_task.detection_point,
                invalidated_tx_hashes: affected_tx_hashes.clone(),
            };
            if let Some(registry) = ctx.registry {
                registry.fire_on_reorg(notification.clone()).await;
            }
            if let Some(trace_registry) = ctx.trace_registry {
                trace_registry.fire_on_reorg(notification).await;
            }
        }

        // Discard any finalized-delivery events buffered for the invalidated
        // range BEFORE publishing the reorg notification. If we reversed the
        // order, a concurrent `flush_finalized` from a subsequent
        // `on_new_block` could drain invalidated events between the notify and
        // the discard. `handle_reorg` runs serially inside the coordinator, so
        // this block also fences any later flush until we return.
        for clients_arc in &self.streams_clients {
            if let Some(clients) = clients_arc.as_ref().as_ref() {
                clients
                    .discard_finalized(
                        &reorg_task.network,
                        reorg_task.fork_point,
                        reorg_task.detection_point,
                    )
                    .await;
            }
        }

        // Publish reorg retraction through every configured stream on the network
        // so notifications reach consumers regardless of which indexing pipeline
        // (contract events vs native transfers) detected the reorg first.
        //
        // Fan out in parallel: with N streams configured at ~RTT each, serial
        // awaits stack to N*RTT of stall blocking both indexing pipelines. Cheap
        // Arc clones snapshot the stream set so each future owns its inputs.
        let streams_snapshot: Vec<Arc<Option<StreamsClients>>> =
            self.streams_clients.iter().map(Arc::clone).collect();
        let network = reorg_task.network.clone();
        let fork_point = reorg_task.fork_point;
        let depth = reorg_task.detection_point.saturating_sub(reorg_task.fork_point) + 1;
        let events_deleted = result.events_deleted;
        let affected_tables = result.affected_tables.clone();

        let futures = streams_snapshot.into_iter().filter_map(|clients_arc| {
            // Skip slots whose inner `Option` is `None`.
            clients_arc.as_ref().as_ref()?;
            let network = network.clone();
            let tx_hashes = affected_tx_hashes.clone();
            let affected_tables = affected_tables.clone();
            Some(async move {
                let clients = clients_arc.as_ref().as_ref().expect("filter_map above ensures Some");
                clients
                    .stream_reorg(
                        &network,
                        fork_point,
                        depth,
                        events_deleted,
                        &tx_hashes,
                        &affected_tables,
                    )
                    .await
            })
        });

        let results = futures::future::join_all(futures).await;
        for res in results {
            if let Err(e) = res {
                tracing::error!(
                    network = %network,
                    fork_point,
                    "Failed to publish reorg notification to streams: {}",
                    e
                );
            }
        }

        Ok(())
    }

    /// Persist the new block to DB and periodically prune old entries.
    /// The insert is awaited directly to ensure block hashes are persisted before
    /// any reorg detection that depends on them. Pruning is fire-and-forget since
    /// a missed prune is harmless.
    async fn persist_and_maybe_prune(
        &mut self,
        block_number: u64,
        block_hash: B256,
        parent_hash: B256,
    ) -> anyhow::Result<()> {
        self.blocks_since_flush += 1;

        self.persistence
            .insert_block(
                &self.network,
                block_number,
                &format!("{:#x}", block_hash),
                &format!("{:#x}", parent_hash),
            )
            .await
            .with_context(|| format!("Failed to persist block {} hash to DB", block_number))?;

        if self.blocks_since_flush >= FLUSH_INTERVAL {
            self.blocks_since_flush = 0;
            if let Some(oldest) = self.window.oldest_block() {
                let persistence = Arc::clone(&self.persistence);
                let network = self.network.clone();
                tokio::spawn(async move {
                    if let Err(e) = persistence.prune(&network, oldest).await {
                        tracing::error!("Background DB prune failed: {}", e);
                    }
                });
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(n: u8) -> B256 {
        let mut bytes = [0u8; 32];
        bytes[31] = n;
        B256::from(bytes)
    }

    fn make_window_with_blocks(blocks: &[(u64, u8, u8)]) -> BlockChainWindow {
        let mut window = BlockChainWindow::try_new(100).unwrap();
        for &(num, h, p) in blocks {
            window.insert(num, hash(h), hash(p));
        }
        window
    }

    fn make_coordinator(window: BlockChainWindow) -> ReorgCoordinator {
        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        ReorgCoordinator {
            network: "test".to_string(),
            window,
            persistence,
            provider: None,
            event_tables: vec![],
            derived_tables: vec![],
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients: vec![],
            blocks_since_flush: 0,
            suspended_below: None,
        }
    }

    #[tokio::test]
    async fn test_on_new_block_valid_chain() {
        // Build a window with blocks 10, 11, 12
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator(window);

        // Block 13 with parent_hash matching block 12's hash
        let result = coordinator.on_new_block(13, hash(13), hash(12)).await.unwrap();

        assert!(result.is_none(), "Expected no reorg for valid chain continuation");
        assert!(coordinator.window.get(13).is_some(), "Block 13 should be in window");
    }

    #[tokio::test]
    async fn test_on_new_block_no_previous_block() {
        // Empty window — NoPreviousBlock path
        let window = BlockChainWindow::try_new(100).unwrap();
        let mut coordinator = make_coordinator(window);

        let result = coordinator.on_new_block(100, hash(1), hash(0)).await.unwrap();

        assert!(result.is_none(), "Expected None for NoPreviousBlock");
        assert!(coordinator.window.get(100).is_some(), "Block should be inserted");
    }

    #[tokio::test]
    async fn reorg_drains_writers_and_blocks_them_until_retry_succeeds() {
        const NETWORK: &str = "writer-barrier-test";
        let mut coordinator = make_coordinator(BlockChainWindow::try_new(100).unwrap());
        coordinator.network = NETWORK.to_string();
        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: None,
        };
        let task = |network: &str| ReorgTask {
            network: network.to_string(),
            fork_point: 10,
            detection_point: 11,
            event_tables: vec![],
            derived_tables: vec![],
            canonical_blocks: vec![],
        };

        let barrier = event_writer_barrier(NETWORK);
        let writer = barrier.clone().read_owned().await;
        let mut rollback = Box::pin(coordinator.handle_reorg(task("invalid network"), &ctx));
        assert!(futures::poll!(&mut rollback).is_pending(), "rollback must drain active writers");
        drop(writer);
        rollback.await.expect_err("invalid network must fail rollback");
        assert!(barrier.try_read().is_err(), "failed rollback must keep event writers blocked");

        coordinator
            .handle_reorg(task(NETWORK), &ctx)
            .await
            .expect("retry should release the writer barrier");
        assert!(barrier.try_read().is_ok(), "successful retry must release event writers");
    }

    #[tokio::test]
    async fn test_on_new_block_idempotent_for_same_hash() {
        // Simulate two concurrent detectors (contract events + native transfers)
        // calling on_new_block with identical (number, hash, parent_hash) after the
        // Mutex serializes them. The second call must be idempotent — the window
        // already contains the block with a matching hash, so validation passes
        // and no reorg is reported.
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10)]);
        let mut coordinator = make_coordinator(window);

        // First call inserts block 12.
        let first = coordinator.on_new_block(12, hash(12), hash(11)).await.unwrap();
        assert!(first.is_none(), "first insert should be clean");
        assert!(coordinator.window.get(12).is_some(), "block 12 should be in window");

        // Second call with the SAME (number, hash, parent_hash) must not panic or
        // fabricate a reorg. The window's `validate_parent` sees matching parent
        // hash on block 11 and the insert is a no-op overwrite.
        let second = coordinator.on_new_block(12, hash(12), hash(11)).await.unwrap();
        assert!(second.is_none(), "second identical insert must be idempotent");
        assert!(coordinator.window.get(12).is_some(), "block 12 still in window");
    }

    #[tokio::test]
    async fn test_on_new_block_concurrent_same_block_through_arc_mutex() {
        // Regression test for the shared-coordinator wiring (contract events +
        // native transfers observe the same tip via Arc<Mutex<ReorgCoordinator>>).
        // Spawn two tokio tasks that both race to call `on_new_block(12, 12, 11)`.
        // The Mutex must serialize them; the second caller sees the block already
        // in the window with a matching hash → validation passes → Ok(None).
        use tokio::sync::Mutex as AsyncMutex;

        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10)]);
        let coordinator = Arc::new(AsyncMutex::new(make_coordinator(window)));

        let c1 = Arc::clone(&coordinator);
        let c2 = Arc::clone(&coordinator);

        let h1 = tokio::spawn(async move {
            let mut guard = c1.lock().await;
            guard.on_new_block(12, hash(12), hash(11)).await
        });
        let h2 = tokio::spawn(async move {
            let mut guard = c2.lock().await;
            guard.on_new_block(12, hash(12), hash(11)).await
        });

        let r1 = h1.await.expect("task 1 panicked").expect("task 1 returned Err");
        let r2 = h2.await.expect("task 2 panicked").expect("task 2 returned Err");

        assert!(r1.is_none(), "first caller must see no reorg");
        assert!(r2.is_none(), "second caller must see no reorg (idempotent)");

        let guard = coordinator.lock().await;
        assert!(guard.window.get(12).is_some(), "block 12 should remain in the window");
    }

    // ======================================================================
    // Endpoint-switch suspension of reorg hash validation
    //
    // Failing over near the tip can hand the window different-but-canonical
    // hashes from a lagging replacement endpoint. These tests lock in the
    // mitigation: no rollback while suspended, full window revalidation on
    // resume, and real reorgs still detected (both below the watermark via
    // the revalidation and above it via reorg hash validation).
    // ======================================================================

    use crate::provider::mock::MockChainProvider;
    use alloy::network::AnyRpcBlock;

    fn make_canonical_block(number: u64, block_hash: B256, parent_hash: B256) -> AnyRpcBlock {
        use alloy::network::{AnyHeader, AnyRpcHeader};
        use alloy::rpc::types::{Block, BlockTransactions};
        AnyRpcBlock::new(
            Block::new(
                AnyRpcHeader::from_sealed(
                    AnyHeader { number, parent_hash, ..Default::default() }.seal(block_hash),
                ),
                BlockTransactions::Full(vec![]),
            )
            .into(),
        )
    }

    fn make_coordinator_with_provider(
        window: BlockChainWindow,
        provider: Arc<dyn ChainProvider>,
    ) -> ReorgCoordinator {
        let persistence = Arc::new(ReorgBlockHashPersistence::new(None, None));
        ReorgCoordinator {
            network: "test".to_string(),
            window,
            persistence,
            provider: Some(provider),
            event_tables: vec![],
            derived_tables: vec![],
            rollback_plan: Default::default(),
            rollback_writer_guard: None,
            streams_clients: vec![],
            blocks_since_flush: 0,
            suspended_below: None,
        }
    }

    fn window_100_to(latest: u64) -> BlockChainWindow {
        let mut window = BlockChainWindow::try_new(1000).unwrap();
        for n in 100..=latest {
            window.insert(n, hash(n as u8), hash(n as u8 - 1));
        }
        window
    }

    #[tokio::test]
    async fn test_switch_suspension_ignores_lagging_endpoint_tips() {
        // Window validated up to 110 on the old endpoint. After the switch
        // the new (lagging) endpoint reports tips at/below the watermark
        // whose hashes differ from the window - different-but-canonical is
        // indistinguishable from a fork at this point, so NOTHING may roll
        // back.
        let provider: Arc<dyn ChainProvider> = Arc::new(MockChainProvider::new(1));
        let mut coordinator = make_coordinator_with_provider(window_100_to(110), provider);

        coordinator.suspend_for_endpoint_switch();

        // Block 108 from the lagging endpoint: parent hash does NOT match
        // the window's block 107 - pre-mitigation this was a "reorg".
        let result = coordinator.on_new_block(108, hash(208), hash(207)).await.unwrap();
        assert!(result.is_none(), "no rollback may be triggered while suspended");
        assert_eq!(
            coordinator.window.get(108),
            Some(&(hash(108), hash(107))),
            "the validated window must stay untouched while suspended"
        );

        // Still suspended for further lagging tips, including the watermark itself.
        let result = coordinator.on_new_block(110, hash(210), hash(209)).await.unwrap();
        assert!(result.is_none());
        assert_eq!(coordinator.window.get(110), Some(&(hash(110), hash(109))));
    }

    #[tokio::test]
    async fn test_switch_resume_revalidates_and_continues_when_canonical_matches() {
        // The new endpoint catches up and agrees with every window hash:
        // validation resumes with no rollback and the new tip is inserted.
        let canonical: Vec<AnyRpcBlock> = (100..=106)
            .map(|n| make_canonical_block(n, hash(n as u8), hash(n as u8 - 1)))
            .collect();
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));
        let mut coordinator = make_coordinator_with_provider(window_100_to(105), provider);

        coordinator.suspend_for_endpoint_switch();

        // Lagging tip first - ignored.
        assert!(coordinator.on_new_block(104, hash(204), hash(203)).await.unwrap().is_none());

        // Tip passes the watermark: window revalidates against the new
        // endpoint (all hashes match) and normal validation resumes.
        let result = coordinator.on_new_block(106, hash(106), hash(105)).await.unwrap();
        assert!(result.is_none(), "matching canonical view must not produce a rollback");
        assert_eq!(coordinator.window.get(106), Some(&(hash(106), hash(105))));
        assert!(coordinator.suspended_below.is_none(), "suspension must be lifted");
    }

    #[tokio::test]
    async fn test_real_reorg_above_watermark_detected_after_window_rebuild() {
        // After a clean resume, a REAL reorg on the new endpoint (parent-hash
        // mismatch above the validated watermark) must still be detected.
        // The RPC's chain after the reorg: 100..=105 unchanged, 106 replaced by 106' (hash(230)).
        let mut canonical: Vec<AnyRpcBlock> = (100..=105)
            .map(|n| make_canonical_block(n, hash(n as u8), hash(n as u8 - 1)))
            .collect();
        // 106'
        canonical.push(make_canonical_block(106, hash(230), hash(105)));
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));
        let mut coordinator = make_coordinator_with_provider(window_100_to(105), provider);

        coordinator.suspend_for_endpoint_switch();
        // We saw the original 106 before it was reorged out.
        let result = coordinator.on_new_block(106, hash(106), hash(105)).await.unwrap();
        assert!(result.is_none(), "clean resume first");

        // 107' whose parent (106') does not match the stored 106 → fork at 106.
        let result = coordinator.on_new_block(107, hash(231), hash(230)).await.unwrap();
        let task = result.expect("a real reorg above the watermark must still be detected");
        assert_eq!(task.fork_point, 106, "window matches canonical through 105");
        assert_eq!(task.detection_point, 107);
    }

    #[tokio::test]
    async fn test_switch_resume_detects_real_reorg_below_watermark() {
        // The blocks we validated (and indexed) from the old endpoint were
        // orphaned: once the new endpoint passes the watermark and disagrees
        // about hashes at/below it, that is a REAL reorg and must roll back
        // from the first divergent block.
        let canonical: Vec<AnyRpcBlock> = (100..=105)
            .map(|n| {
                if n < 103 {
                    make_canonical_block(n, hash(n as u8), hash(n as u8 - 1))
                } else {
                    // Canonical chain diverges at 103.
                    let parent = if n == 103 { hash(102) } else { hash(n as u8 - 1 + 100) };
                    make_canonical_block(n, hash(n as u8 + 100), parent)
                }
            })
            .collect();
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));
        let mut coordinator = make_coordinator_with_provider(window_100_to(105), provider);

        coordinator.suspend_for_endpoint_switch();

        let result = coordinator.on_new_block(106, hash(206), hash(205)).await.unwrap();
        let task = result.expect("divergence below the watermark is a real reorg");
        assert_eq!(task.fork_point, 103, "rollback must start at the first divergent block");
        assert_eq!(task.detection_point, 105, "detected at the suspension watermark");
        assert_eq!(task.canonical_blocks.len(), 6, "canonical blocks reused from the refetch");
    }

    #[tokio::test]
    async fn test_suspend_with_empty_window_is_a_noop() {
        let provider: Arc<dyn ChainProvider> = Arc::new(MockChainProvider::new(1));
        let mut coordinator =
            make_coordinator_with_provider(BlockChainWindow::try_new(1000).unwrap(), provider);

        coordinator.suspend_for_endpoint_switch();
        assert!(coordinator.suspended_below.is_none(), "nothing validated - nothing to protect");

        // Normal processing continues untouched.
        let result = coordinator.on_new_block(100, hash(1), hash(0)).await.unwrap();
        assert!(result.is_none());
        assert!(coordinator.window.get(100).is_some());
    }

    #[tokio::test]
    async fn test_switch_resume_rebuilds_window_when_refetch_impossible() {
        // No provider to revalidate against: rebuild from scratch rather
        // than risk a spurious rollback (honest trade-off: shallow reorgs
        // at/below the watermark go undetected).
        let window = window_100_to(105);
        let mut coordinator = make_coordinator(window);
        coordinator.suspended_below = Some(105);

        let result = coordinator.on_new_block(106, hash(106), hash(105)).await.unwrap();
        assert!(result.is_none(), "no rollback without evidence");
        assert_eq!(coordinator.window.get(106), Some(&(hash(106), hash(105))));
        assert!(coordinator.window.get(105).is_none(), "old window rebuilt from scratch");
    }

    #[tokio::test]
    async fn test_on_new_block_reorg_detected() {
        // Build a window with blocks 10, 11, 12
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator(window);

        // Block 13 with a parent_hash that does NOT match block 12's hash → mismatch
        let result = coordinator.on_new_block(13, hash(13), hash(99)).await;

        // Without a provider, find_fork_point will return an error,
        // confirming we entered the Mismatch branch (not Valid or NoPreviousBlock)
        match result {
            Err(err) => assert!(
                err.to_string().contains("No provider configured"),
                "Expected provider-related error, got: {}",
                err
            ),
            Ok(_) => panic!("Expected error from mismatch branch (no provider for fork point)"),
        }
    }

    #[tokio::test]
    async fn test_handle_reorg_fires_on_reorg_callback() {
        use crate::event::callback_registry::{EventCallbackRegistry, ReorgNotification};
        use std::sync::Mutex;

        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator(window);

        let task = ReorgTask {
            network: "test".to_string(),
            fork_point: 11,
            detection_point: 12,
            event_tables: vec![],
            derived_tables: vec![],
            canonical_blocks: vec![],
        };

        // Set up a callback that captures the notification
        let captured: Arc<Mutex<Option<ReorgNotification>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);
        let mut registry = EventCallbackRegistry::new();
        registry.register_on_reorg(Arc::new(move |notification| {
            let captured = Arc::clone(&captured_clone);
            Box::pin(async move {
                *captured.lock().unwrap() = Some(notification);
            })
        }));

        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: Some(&registry),
            trace_registry: None,
        };

        coordinator.handle_reorg(task, &ctx).await.unwrap();

        let notification =
            captured.lock().unwrap().take().expect("on_reorg callback was not fired");
        assert_eq!(notification.network, "test");
        assert_eq!(notification.fork_block, 11);
        assert_eq!(notification.detection_block, 12);
        assert!(notification.invalidated_tx_hashes.is_empty(), "no PG → no affected hashes");
    }

    #[tokio::test]
    async fn test_handle_reorg_fires_on_reorg_callback_on_trace_registry() {
        use crate::event::callback_registry::{ReorgNotification, TraceCallbackRegistry};
        use std::sync::Mutex;

        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator(window);

        let task = ReorgTask {
            network: "test".to_string(),
            fork_point: 11,
            detection_point: 12,
            event_tables: vec![],
            derived_tables: vec![],
            canonical_blocks: vec![],
        };

        let captured: Arc<Mutex<Option<ReorgNotification>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);
        let mut trace_registry = TraceCallbackRegistry::new();
        trace_registry.register_on_reorg(Arc::new(move |notification| {
            let captured = Arc::clone(&captured_clone);
            Box::pin(async move {
                *captured.lock().unwrap() = Some(notification);
            })
        }));

        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: Some(&trace_registry),
        };

        coordinator.handle_reorg(task, &ctx).await.unwrap();

        let notification = captured
            .lock()
            .unwrap()
            .take()
            .expect("trace_registry on_reorg callback was not fired");
        assert_eq!(notification.network, "test");
        assert_eq!(notification.fork_block, 11);
        assert_eq!(notification.detection_block, 12);
        assert!(notification.invalidated_tx_hashes.is_empty(), "no PG → no affected hashes");
    }

    #[tokio::test]
    async fn test_trace_registry_fire_on_reorg_direct() {
        use crate::event::callback_registry::{ReorgNotification, TraceCallbackRegistry};
        use std::sync::Mutex;

        let captured: Arc<Mutex<Option<ReorgNotification>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);
        let mut trace_registry = TraceCallbackRegistry::new();
        trace_registry.register_on_reorg(Arc::new(move |notification| {
            let captured = Arc::clone(&captured_clone);
            Box::pin(async move {
                *captured.lock().unwrap() = Some(notification);
            })
        }));

        let notification = ReorgNotification {
            network: "test".to_string(),
            fork_block: 11,
            detection_block: 12,
            invalidated_tx_hashes: vec![],
        };
        trace_registry.fire_on_reorg(notification).await;

        let observed = captured.lock().unwrap().take().expect("callback was not fired");
        assert_eq!(observed.network, "test");
        assert_eq!(observed.fork_block, 11);
        assert_eq!(observed.detection_block, 12);
    }

    #[test]
    fn test_derived_tables_propagate_to_tasks() {
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        let coordinator = ReorgCoordinator {
            network: "test".to_string(),
            window,
            persistence,
            provider: None,
            event_tables: vec![],
            derived_tables: vec![
                DerivedTableInfo {
                    full_table_name: "schema.balances".to_string(),
                    cross_chain: false,
                    rollback_ops: vec![],
                    journal_columns: vec![],
                },
                DerivedTableInfo {
                    full_table_name: "schema.global_stats".to_string(),
                    cross_chain: true,
                    rollback_ops: vec![],
                    journal_columns: vec![],
                },
            ],
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients: vec![],
            blocks_since_flush: 0,
            suspended_below: None,
        };

        // on_exex_reorg creates a task — verify derived_tables are included
        let task = coordinator.on_exex_reorg(10, 12).unwrap();
        assert_eq!(task.derived_tables.len(), 2);
        assert_eq!(task.derived_tables[0].full_table_name, "schema.balances");
        assert!(!task.derived_tables[0].cross_chain);
        assert_eq!(task.derived_tables[1].full_table_name, "schema.global_stats");
        assert!(task.derived_tables[1].cross_chain);
    }

    #[test]
    fn test_derived_tables_propagate_to_removed_logs_task() {
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10)]);
        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        let coordinator = ReorgCoordinator {
            network: "test".to_string(),
            window,
            persistence,
            provider: None,
            event_tables: vec![],
            derived_tables: vec![DerivedTableInfo {
                full_table_name: "schema.totals".to_string(),
                cross_chain: false,
                rollback_ops: vec![],
                journal_columns: vec![],
            }],
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients: vec![],
            blocks_since_flush: 0,
            suspended_below: None,
        };

        let task = coordinator.try_create_reorg_task_for_block_range(10, 11).unwrap();
        assert_eq!(task.derived_tables.len(), 1);
        assert_eq!(task.derived_tables[0].full_table_name, "schema.totals");
    }

    #[test]
    fn test_on_exex_reorg() {
        let window = BlockChainWindow::try_new(100).unwrap();
        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        let coordinator = ReorgCoordinator {
            network: "test".to_string(),
            window,
            persistence,
            provider: None,
            event_tables: vec![EventTableInfo::try_new(
                "schema".to_string(),
                "table".to_string(),
                "schema_table".to_string(),
                "test_indexer".to_string(),
                "TestContract".to_string(),
                "TestEvent".to_string(),
            )
            .unwrap()],
            derived_tables: vec![],
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients: vec![],
            blocks_since_flush: 0,
            suspended_below: None,
        };

        let task = coordinator.on_exex_reorg(101, 110).unwrap();
        assert_eq!(task.network, "test");
        assert_eq!(task.fork_point, 101);
        assert_eq!(task.detection_point, 110);
        assert_eq!(task.event_tables.len(), 1);
    }

    // ======================================================================
    // Same-height head replacement
    //
    // A head at a height already in the window is replaced by a sibling with
    // the same parent. Parent-hash validation alone cannot see this, so the
    // stored hash at that height must be compared too.
    // ======================================================================

    #[tokio::test]
    async fn test_same_height_different_hash_is_detected_as_reorg() {
        // A later poll reports a different hash at a height the window already
        // holds, with the same parent: a 1-block sibling reorg where 12 = A is
        // replaced by 12 = B, both children of 11. `validate_parent` only checks
        // block 11, so before the fix this passed as Valid and `window.insert`
        // silently overwrote A with B, keeping A's rows in the database.
        //
        // The provider's canonical chain is 10, 11, 12 = B (hash(12)).
        let canonical: Vec<AnyRpcBlock> =
            (10..=12).map(|n| make_canonical_block(n, hash(n as u8), hash(n as u8 - 1))).collect();
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));

        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10)]);
        let mut coordinator = make_coordinator_with_provider(window, provider);

        // Two sibling heads at height 12, both children of 11: A was seen first,
        // B is the canonical one the provider now returns.
        let head_a = hash(13);
        let head_b = hash(12);

        // First poll sees head 12 = A; its parent matches 11, so it is clean.
        let first = coordinator.on_new_block(12, head_a, hash(11)).await.unwrap();
        assert!(first.is_none(), "first insert should be clean");
        assert!(coordinator.window.get(12).is_some(), "block 12 should be in window");

        // Second poll at the SAME height and parent, but a different head (B).
        // It must not be an idempotent overwrite: a reorg is reported, the fork
        // point is 12 (11 still matches canonical), and A is not overwritten
        // before the rollback runs.
        let second = coordinator.on_new_block(12, head_b, hash(11)).await.unwrap();
        let task = second.expect("a replaced head must be detected");
        assert_eq!(task.fork_point, 12, "window matches canonical through 11");
        assert_eq!(task.detection_point, 12);
        assert_eq!(coordinator.window.get(12), Some(&(head_a, hash(11))));
    }

    #[tokio::test]
    async fn test_replaced_head_finds_deeper_fork_point() {
        // A replaced head is not always a one-block reorg. The window holds
        // 10, 11, 12, and the chain then replaces both 11 and 12 (11' and 12').
        // The poll for 12' hits the head-replaced check first, and the fork
        // point must still come from comparing the window with the chain: 11,
        // not the polled height 12.
        let new_11 = hash(21);
        let new_12 = hash(22);
        let canonical: Vec<AnyRpcBlock> = vec![
            make_canonical_block(10, hash(10), hash(9)),
            make_canonical_block(11, new_11, hash(10)),
            make_canonical_block(12, new_12, new_11),
        ];
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));

        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator_with_provider(window, provider);

        let result = coordinator.on_new_block(12, new_12, new_11).await.unwrap();
        let task = result.expect("a deep reorg (2 blocks) must be detected");
        assert_eq!(task.fork_point, 11, "only 10 still matches canonical");
        assert_eq!(task.detection_point, 12);
        assert_eq!(coordinator.window.get(12), Some(&(hash(12), hash(11))));
    }

    #[tokio::test]
    async fn test_inconsistent_rpc_head_is_not_a_reorg() {
        // Memory and the RPC agree on blocks 10, 11, 12.
        let canonical: Vec<AnyRpcBlock> =
            (10..=12).map(|n| make_canonical_block(n, hash(n as u8), hash(n as u8 - 1))).collect();
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator_with_provider(window, provider);

        // But one call to the RPC somehow returns a different hash for block 12.
        let result = coordinator.on_new_block(12, hash(13), hash(11)).await.unwrap();
        // We don't treat this as an reorg.
        assert!(
            result.is_none(),
            "got a reorg task: {:?}",
            result.map(|t| (t.fork_point, t.detection_point))
        );
        assert_eq!(coordinator.window.get(12), Some(&(hash(12), hash(11))));
    }

    #[tokio::test]
    async fn test_inconsistent_rpc_parent_is_not_a_reorg() {
        // Memory and the RPC agree on blocks 10, 11, 12.
        let canonical: Vec<AnyRpcBlock> =
            (10..=12).map(|n| make_canonical_block(n, hash(n as u8), hash(n as u8 - 1))).collect();
        let provider: Arc<dyn ChainProvider> =
            Arc::new(MockChainProvider::new(1).with_blocks(canonical));
        let window = make_window_with_blocks(&[(10, 10, 9), (11, 11, 10), (12, 12, 11)]);
        let mut coordinator = make_coordinator_with_provider(window, provider);

        // But one call to the RPC returns block 13 with a parent that isn't 12.
        // That looks like 12 was replaced (a reorg), but re-fetching the window
        // shows 12 unchanged, so the poll was just inconsistent.
        let result = coordinator.on_new_block(13, hash(13), hash(99)).await.unwrap();
        // We don't treat this as a reorg, and 13 isn't stored.
        assert!(
            result.is_none(),
            "got a reorg task: {:?}",
            result.map(|t| (t.fork_point, t.detection_point))
        );
        assert_eq!(coordinator.window.get(13), None);
    }

    // ======================================================================
    // End-to-end: reth reorg notification → coordinator → FinalizedBuffer
    //
    // Locks in the post-fix invariant that a reth-shaped reorg notification
    // (`revert_from < revert_to`) drives `discard_finalized` across the
    // exact span of reverted blocks. Before the fix the chain collapsed to a
    // single-block discard, leaking reverted events to downstream consumers.
    // ======================================================================

    fn make_coordinator_with_streams(
        window: BlockChainWindow,
        streams_clients: Vec<Arc<Option<StreamsClients>>>,
    ) -> ReorgCoordinator {
        let persistence = Arc::new(ReorgBlockHashPersistence::new(
            #[cfg(feature = "postgres")]
            None,
            #[cfg(feature = "clickhouse")]
            None,
        ));
        ReorgCoordinator {
            network: "ethereum".to_string(),
            window,
            persistence,
            provider: None,
            event_tables: vec![],
            derived_tables: vec![],
            rollback_plan: DerivedTableRollbackPlan::default(),
            rollback_writer_guard: None,
            streams_clients,
            blocks_since_flush: 0,
            suspended_below: None,
        }
    }

    #[tokio::test]
    async fn test_handle_reorg_discards_exact_reverted_span_from_buffer() {
        // Seed the finalized buffer with blocks 95..=115. A reth reorg of
        // blocks 101..=110 (inclusive on both ends) must leave exactly
        // [95..=100] ∪ [111..=115] in the buffer.
        let clients = StreamsClients::empty_for_test();
        let blocks: Vec<u64> = (95..=115).collect();
        clients.test_seed_finalized_buffer("ethereum", "Transfer", &blocks, 10).await;
        let streams = vec![Arc::new(Some(clients))];

        let window = make_window_with_blocks(&[(99, 99, 98), (100, 100, 99)]);
        let mut coordinator = make_coordinator_with_streams(window, streams.clone());

        let task = coordinator.on_exex_reorg(101, 110).unwrap();
        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: None,
        };
        coordinator.handle_reorg(task, &ctx).await.unwrap();

        let remaining =
            streams[0].as_ref().as_ref().unwrap().test_buffered_blocks("ethereum").await;
        let expected: Vec<u64> = (95..=100).chain(111..=115).collect();
        assert_eq!(
            remaining, expected,
            "handle_reorg must discard exactly the [fork_point, detection_point] span"
        );
    }

    #[tokio::test]
    async fn test_handle_reorg_full_roundtrip_from_reth_notification() {
        // Drives the full chain: ChainStateNotification::Reorged (as reth
        // emits it) → handle_chain_notification → ReorgInfo → the arithmetic
        // applied by `fetch_logs.rs` (fork_block + depth - 1 = last_reverted)
        // → on_exex_reorg → handle_reorg → FinalizedBuffer::discard_range.
        //
        // This is the one test that would have caught the original
        // inverted-semantic bug end-to-end. Pre-fix: depth saturated to 0
        // and fork_block pointed at the highest reverted block, so the
        // discard collapsed to a single block and 101..=109 leaked.
        use crate::indexer::reorg::handle_chain_notification;
        use crate::notifications::ChainStateNotification;
        use alloy::primitives::B256;

        let clients = StreamsClients::empty_for_test();
        let blocks: Vec<u64> = (95..=115).collect();
        clients.test_seed_finalized_buffer("ethereum", "Transfer", &blocks, 10).await;
        let streams = vec![Arc::new(Some(clients))];
        let mut coordinator = make_coordinator_with_streams(
            make_window_with_blocks(&[(99, 99, 98), (100, 100, 99)]),
            streams.clone(),
        );

        // Reth's native range form: start=lowest, end=highest (both inclusive).
        let notification = ChainStateNotification::Reorged {
            revert_from_block: 101,
            revert_to_block: 110,
            new_from_block: 101,
            new_to_block: 112,
            new_tip_hash: B256::from([0xab; 32]),
        };

        let reorg_info =
            handle_chain_notification(notification, "roundtrip", "ethereum").expect("reorg");
        assert_eq!(reorg_info.fork_block.to::<u64>(), 101);
        assert_eq!(reorg_info.depth, 10);

        // The same arithmetic the `fetch_logs` reth consumer applies.
        let fork_block = reorg_info.fork_block.to::<u64>();
        let last_reverted = fork_block + reorg_info.depth.saturating_sub(1);
        assert_eq!(last_reverted, 110);

        let task = coordinator.on_exex_reorg(fork_block, last_reverted).unwrap();
        assert_eq!(task.fork_point, 101);
        assert_eq!(task.detection_point, 110);

        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: None,
        };
        coordinator.handle_reorg(task, &ctx).await.unwrap();

        let remaining =
            streams[0].as_ref().as_ref().unwrap().test_buffered_blocks("ethereum").await;
        let expected: Vec<u64> = (95..=100).chain(111..=115).collect();
        assert_eq!(remaining, expected);
    }

    #[tokio::test]
    async fn test_handle_reorg_single_block_depth_discards_only_that_block() {
        // Minimum-depth reorg (`revert_from == revert_to`). fetch_logs'
        // `depth.saturating_sub(1)` must produce `last_reverted == fork`,
        // so the discard range is [n, n].
        let clients = StreamsClients::empty_for_test();
        clients.test_seed_finalized_buffer("ethereum", "Transfer", &[99, 100, 101], 10).await;
        let streams = vec![Arc::new(Some(clients))];
        let mut coordinator = make_coordinator_with_streams(
            make_window_with_blocks(&[(99, 99, 98), (100, 100, 99)]),
            streams.clone(),
        );

        let task = coordinator.on_exex_reorg(100, 100).unwrap();
        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: None,
        };
        coordinator.handle_reorg(task, &ctx).await.unwrap();

        let remaining =
            streams[0].as_ref().as_ref().unwrap().test_buffered_blocks("ethereum").await;
        assert_eq!(remaining, vec![99, 101]);
    }

    #[tokio::test]
    async fn test_handle_reorg_fans_out_across_all_streams_on_network() {
        // Reorg-discard fanout: two independent StreamsClients (e.g. the
        // contract-events and native-transfers pipelines) on the same
        // network must both see the discard. Verifies the coordinator
        // iterates `streams_clients` rather than touching only the first.
        let a = StreamsClients::empty_for_test();
        let b = StreamsClients::empty_for_test();
        a.test_seed_finalized_buffer("ethereum", "Transfer", &[100, 101, 102], 10).await;
        b.test_seed_finalized_buffer("ethereum", "Transfer", &[100, 101, 102], 10).await;
        let streams = vec![Arc::new(Some(a)), Arc::new(Some(b))];
        let mut coordinator = make_coordinator_with_streams(
            make_window_with_blocks(&[(99, 99, 98), (100, 100, 99)]),
            streams.clone(),
        );

        let task = coordinator.on_exex_reorg(101, 102).unwrap();
        let ctx = ReorgContext {
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "clickhouse")]
            clickhouse: None,
            registry: None,
            trace_registry: None,
        };
        coordinator.handle_reorg(task, &ctx).await.unwrap();

        for s in &streams {
            assert_eq!(
                s.as_ref().as_ref().unwrap().test_buffered_blocks("ethereum").await,
                vec![100]
            );
        }
    }
}
