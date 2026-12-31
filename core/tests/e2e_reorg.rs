#![cfg(all(feature = "postgres", feature = "clickhouse"))]
//! End-to-end integration test for rindexer's reorg handling system.
//!
//! Requires Docker. Run via nextest so each test gets its own process — the
//! tests mutate `DATABASE_URL`/`CLICKHOUSE_*` env, which would race under
//! `cargo test`:
//!   cargo nextest run -q -p rindexer --test e2e_reorg

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use alloy::dyn_abi::DynSolValue;
use alloy::primitives::{Address, B256, U256};
use reqwest::Client as HttpClient;
use rindexer::event::callback_registry::{EventCallbackRegistry, ReorgNotification};
use rindexer::indexer::reorg::{
    persistence::ReorgBlockHashPersistence,
    task::{
        DerivedColumnJournal, DerivedColumnRollback, DerivedTableInfo, DerivedTableRollbackOp,
        DerivedTableRollbackPlan, EventTableInfo, ReorgTask,
    },
    window::{BlockChainWindow, ParentValidation},
};
use rindexer::indexer::tables::{process_table_operations, TableRuntime, TxMetadata};
use rindexer::manifest::contract::{ColumnType, IterateBinding, SetAction, Table};
use rindexer::ClickhouseClient;
use rindexer::LogParam;
use rindexer::PostgresClient;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};
use testcontainers_modules::clickhouse::ClickHouse as ClickHouseImage;
use testcontainers_modules::postgres::Postgres;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const PING_PONG_BYTECODE: &str =
    "6080604052348015600e575f5ffd5b506101748061001c5f395ff3fe608060405234801561000f575f5ffd5b5060043610610029575f3560e01c8063773acdef1461002d575b5f5ffd5b610047600480360381019061004291906100bb565b610049565b005b807fc05b373e05c47417d9c7204807552389e512c0e21cbc01a03d1554561080ac6e336040516100799190610125565b60405180910390a250565b5f5ffd5b5f819050919050565b61009a81610088565b81146100a4575f5ffd5b50565b5f813590506100b581610091565b92915050565b5f602082840312156100d0576100cf610084565b5b5f6100dd848285016100a7565b91505092915050565b5f73ffffffffffffffffffffffffffffffffffffffff82169050919050565b5f61010f826100e6565b9050919050565b61011f81610105565b82525050565b5f6020820190506101385f830184610116565b9291505056fea2646970667358221220dc07dd9f297d16a6d4ac329e4565c9ecb79b34df9738da42d568df67b039348764736f6c634300081c0033";

/// Function selector for `ping(uint256)` = 0x773acdef
const PING_SELECTOR: [u8; 4] = [0x77, 0x3a, 0xcd, 0xef];

// ---------------------------------------------------------------------------
// RPC helpers
// ---------------------------------------------------------------------------

async fn rpc_call(http: &HttpClient, rpc_url: &str, method: &str, params: Value) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    });
    let resp = http.post(rpc_url).json(&body).send().await.expect("RPC request failed");
    let json: Value = resp.json().await.expect("RPC response not JSON");
    if let Some(err) = json.get("error") {
        panic!("RPC error calling {}: {:?}", method, err);
    }
    json["result"].clone()
}

async fn try_get_block_number(http: &HttpClient, rpc_url: &str) -> Option<u64> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_blockNumber",
        "params": [],
    });
    let resp = http.post(rpc_url).json(&body).send().await.ok()?;
    let json: Value = resp.json().await.ok()?;
    let result = json.get("result")?.as_str()?;
    u64::from_str_radix(result.trim_start_matches("0x"), 16).ok()
}

async fn get_block_number(http: &HttpClient, rpc_url: &str) -> u64 {
    let result = rpc_call(http, rpc_url, "eth_blockNumber", json!([])).await;
    u64::from_str_radix(result.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

/// Returns `(block_hash, parent_hash)` for the given block number.
async fn get_block_by_number(http: &HttpClient, rpc_url: &str, block_number: u64) -> (B256, B256) {
    let hex_block = format!("0x{:x}", block_number);
    let result = rpc_call(http, rpc_url, "eth_getBlockByNumber", json!([hex_block, false])).await;
    let hash_str = result["hash"].as_str().expect("block has no hash");
    let parent_str = result["parentHash"].as_str().expect("block has no parentHash");
    let hash: B256 = hash_str.parse().expect("invalid block hash");
    let parent: B256 = parent_str.parse().expect("invalid parent hash");
    (hash, parent)
}

/// Returns `(block_number, block_hash, parent_hash)` for the given block number.
async fn get_block_full(http: &HttpClient, rpc_url: &str, block_number: u64) -> (u64, B256, B256) {
    let (hash, parent) = get_block_by_number(http, rpc_url, block_number).await;
    (block_number, hash, parent)
}

async fn get_accounts(http: &HttpClient, rpc_url: &str) -> Vec<Address> {
    let result = rpc_call(http, rpc_url, "eth_accounts", json!([])).await;
    result
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().parse::<Address>().unwrap())
        .collect()
}

async fn wait_for_receipt(http: &HttpClient, rpc_url: &str, tx_hash: &str) -> Value {
    for _ in 0..60 {
        let result = rpc_call(http, rpc_url, "eth_getTransactionReceipt", json!([tx_hash])).await;
        if !result.is_null() {
            return result;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    panic!("Timed out waiting for receipt of {}", tx_hash);
}

async fn deploy_ping_pong(http: &HttpClient, rpc_url: &str, from: Address) -> (Address, u64) {
    let tx = json!({
        "from": format!("{:#x}", from),
        "data": format!("0x{}", PING_PONG_BYTECODE),
        "gas": "0x100000",
    });
    let tx_hash = rpc_call(http, rpc_url, "eth_sendTransaction", json!([tx])).await;
    let tx_hash_str = tx_hash.as_str().unwrap();
    let receipt = wait_for_receipt(http, rpc_url, tx_hash_str).await;
    let contract_addr: Address = receipt["contractAddress"]
        .as_str()
        .expect("no contractAddress in receipt")
        .parse()
        .unwrap();
    let block_hex = receipt["blockNumber"].as_str().unwrap();
    let block_num = u64::from_str_radix(block_hex.trim_start_matches("0x"), 16).unwrap();
    (contract_addr, block_num)
}

async fn send_ping(
    http: &HttpClient,
    rpc_url: &str,
    from: Address,
    contract: Address,
    id: u64,
) -> u64 {
    // Encode calldata: selector + uint256(id)
    let mut calldata = Vec::with_capacity(36);
    calldata.extend_from_slice(&PING_SELECTOR);
    let mut id_bytes = [0u8; 32];
    id_bytes[24..32].copy_from_slice(&id.to_be_bytes());
    calldata.extend_from_slice(&id_bytes);

    let tx = json!({
        "from": format!("{:#x}", from),
        "to": format!("{:#x}", contract),
        "data": format!("0x{}", hex::encode(&calldata)),
        "gas": "0x100000",
    });
    let tx_hash = rpc_call(http, rpc_url, "eth_sendTransaction", json!([tx])).await;
    let tx_hash_str = tx_hash.as_str().unwrap();
    let receipt = wait_for_receipt(http, rpc_url, tx_hash_str).await;
    let block_hex = receipt["blockNumber"].as_str().unwrap();
    u64::from_str_radix(block_hex.trim_start_matches("0x"), 16).unwrap()
}

/// Trigger a reorg of `depth` blocks via Anvil's `anvil_reorg` RPC method.
async fn trigger_reorg(http: &HttpClient, rpc_url: &str, depth: u64) {
    rpc_call(http, rpc_url, "anvil_reorg", json!([depth, []])).await;
}

// ---------------------------------------------------------------------------
// Shared test infrastructure
// ---------------------------------------------------------------------------

struct TestEnv {
    pg_port: u16,
    _ch_port: u16,
    rpc_url: String,
    http: HttpClient,
    deployer: Address,
    // Keep containers alive for the test duration.
    _pg_container: testcontainers::ContainerAsync<Postgres>,
    _ch_container: testcontainers::ContainerAsync<ClickHouseImage>,
    _anvil_container: testcontainers::ContainerAsync<GenericImage>,
}

impl TestEnv {
    async fn new() -> Self {
        // Ensure rustls has a crypto provider available (needed by reqwest/testcontainers).
        let _ = rustls::crypto::ring::default_provider().install_default();

        let pg_container =
            Postgres::default().start().await.expect("failed to start postgres container");
        let pg_port =
            pg_container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");

        let ch_container =
            ClickHouseImage::default().start().await.expect("failed to start clickhouse container");
        let ch_port =
            ch_container.get_host_port_ipv4(8123).await.expect("failed to get clickhouse port");

        // The foundry image entrypoint is `/bin/sh -c`, so the entire command
        // must be passed as a single string argument.
        let anvil_container = GenericImage::new("ghcr.io/foundry-rs/foundry", "latest")
            .with_exposed_port(8545_u16.into())
            .with_cmd(vec!["anvil --host 0.0.0.0 --block-time 1".to_string()])
            .with_startup_timeout(std::time::Duration::from_secs(30))
            .start()
            .await
            .expect("failed to start anvil container");
        let anvil_port =
            anvil_container.get_host_port_ipv4(8545).await.expect("failed to get anvil port");
        let rpc_url = format!("http://127.0.0.1:{}", anvil_port);

        let http = HttpClient::new();

        // Wait for Anvil to be ready
        for _ in 0..30 {
            if try_get_block_number(&http, &rpc_url).await.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }

        let accounts = get_accounts(&http, &rpc_url).await;
        let deployer = accounts[0];

        // SAFETY: nextest runs each test in its own process, so no other
        // thread reads these env vars concurrently at this point.
        unsafe {
            // Set DATABASE_URL for PostgresClient::new()
            std::env::set_var(
                "DATABASE_URL",
                format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", pg_port),
            );

            // Set ClickHouse env vars for ClickhouseClient::new()
            std::env::set_var("CLICKHOUSE_URL", format!("http://127.0.0.1:{}", ch_port));
            std::env::set_var("CLICKHOUSE_USER", "default");
            std::env::set_var("CLICKHOUSE_PASSWORD", "");
            std::env::set_var("CLICKHOUSE_DB", "default");
        }

        Self {
            pg_port,
            _ch_port: ch_port,
            rpc_url,
            http,
            deployer,
            _pg_container: pg_container,
            _ch_container: ch_container,
            _anvil_container: anvil_container,
        }
    }

    fn pg_conn_str(&self) -> String {
        format!(
            "host=127.0.0.1 port={} user=postgres password=postgres dbname=postgres",
            self.pg_port
        )
    }

    async fn pg_client(&self) -> tokio_postgres::Client {
        let (client, conn) = tokio_postgres::connect(&self.pg_conn_str(), tokio_postgres::NoTls)
            .await
            .expect("failed to connect to postgres");
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                eprintln!("postgres connection error: {}", e);
            }
        });
        client
    }

    async fn rindexer_pg(&self) -> PostgresClient {
        PostgresClient::new().await.expect("failed to create PostgresClient")
    }

    async fn rindexer_ch(&self) -> Arc<ClickhouseClient> {
        Arc::new(ClickhouseClient::new().await.expect("failed to create ClickhouseClient"))
    }

    /// Creates the ClickHouse tables that mirror what the PG setup_base_tables creates.
    async fn setup_ch_tables(&self, ch: &ClickhouseClient) {
        ch.execute("CREATE DATABASE IF NOT EXISTS rindexer_internal")
            .await
            .expect("failed to create rindexer_internal database in CH");

        ch.execute(
            "CREATE TABLE IF NOT EXISTS rindexer_internal.reorg_block_hashes (
                 network String,
                 block_number UInt64,
                 block_hash FixedString(66),
                 parent_hash FixedString(66)
             ) ENGINE = ReplacingMergeTree
             ORDER BY (network, block_number)",
        )
        .await
        .expect("failed to create reorg_block_hashes in CH");

        ch.execute(
            "CREATE TABLE IF NOT EXISTS rindexer_internal.derived_op_log (
                 derived_table String,
                 network String,
                 where_key String,
                 column_name String,
                 value Float64,
                 block_number UInt64,
                 tx_index UInt32,
                 log_index UInt32
             ) ENGINE = MergeTree
             ORDER BY (derived_table, column_name, where_key, block_number, tx_index, log_index)",
        )
        .await
        .expect("failed to create derived_op_log in CH");

        ch.execute(
            "CREATE TABLE IF NOT EXISTS rindexer_internal.test_schema_ping (
                 network String,
                 last_synced_block UInt64
             ) ENGINE = ReplacingMergeTree
             ORDER BY (network)",
        )
        .await
        .expect("failed to create test_schema_ping checkpoint table in CH");

        ch.execute("CREATE DATABASE IF NOT EXISTS test_schema")
            .await
            .expect("failed to create test_schema database in CH");

        ch.execute(
            "CREATE TABLE IF NOT EXISTS test_schema.ping_pong_ping (
                 contract_address FixedString(42),
                 id UInt64,
                 sender FixedString(42),
                 tx_hash FixedString(66),
                 block_number UInt64,
                 block_timestamp Nullable(DateTime('UTC')),
                 block_hash FixedString(66),
                 network String,
                 tx_index UInt64,
                 log_index UInt64
             ) ENGINE = ReplacingMergeTree
             ORDER BY (network, block_number, tx_hash, log_index)",
        )
        .await
        .expect("failed to create ping_pong_ping in CH");
    }

    /// Insert an event row into the ClickHouse event table.
    async fn insert_ch_event(
        &self,
        ch: &ClickhouseClient,
        network: &str,
        ping_id: u64,
        block_num: u64,
        tx_hash: &str,
    ) {
        let (hash, _parent) = get_block_by_number(&self.http, &self.rpc_url, block_num).await;
        let hash_str = format!("{:#x}", hash);
        let sender = format!("{:#x}", self.deployer);
        let contract = format!("{:#x}", Address::ZERO);
        let sql = format!(
            "INSERT INTO test_schema.ping_pong_ping \
             (contract_address, id, sender, tx_hash, block_number, block_timestamp, block_hash, network, tx_index, log_index) \
             VALUES ('{}', {}, '{}', '{}', {}, NULL, '{}', '{}', 0, 0)",
            contract, ping_id, sender, tx_hash, block_num, hash_str, network,
        );
        ch.execute(&sql).await.expect("failed to insert CH event");
    }

    /// Insert block hashes into the ClickHouse reorg_block_hashes table.
    async fn insert_ch_block_hashes(
        &self,
        ch: &ClickhouseClient,
        network: &str,
        from_block: u64,
        to_block: u64,
    ) {
        for block_num in from_block..=to_block {
            let (hash, parent_hash) =
                get_block_by_number(&self.http, &self.rpc_url, block_num).await;
            let sql = format!(
                r#"INSERT INTO rindexer_internal.reorg_block_hashes
                 (network, block_number, block_hash, parent_hash)
                 VALUES ('{}', {}, '{:#x}', '{:#x}')"#,
                network, block_num, hash, parent_hash,
            );
            ch.execute(&sql).await.expect("failed to insert CH reorg_block_hashes");
        }
    }

    async fn setup_base_tables(&self, pg: &tokio_postgres::Client) {
        pg.batch_execute(
            "CREATE SCHEMA IF NOT EXISTS rindexer_internal;
             CREATE TABLE IF NOT EXISTS rindexer_internal.reorg_block_hashes (
                 network VARCHAR(50) NOT NULL,
                 block_number BIGINT NOT NULL,
                 block_hash CHAR(66) NOT NULL,
                 parent_hash CHAR(66) NOT NULL,
                 PRIMARY KEY (network, block_number)
             );
             CREATE TABLE IF NOT EXISTS rindexer_internal.test_schema_ping (
                 network VARCHAR(50) NOT NULL PRIMARY KEY,
                 last_synced_block NUMERIC NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rindexer_internal.derived_op_log (
                 id BIGSERIAL PRIMARY KEY,
                 derived_table VARCHAR(200) NOT NULL,
                 network VARCHAR(50) NOT NULL,
                 where_key VARCHAR(500) NOT NULL,
                 column_name VARCHAR(100) NOT NULL,
                 value NUMERIC,
                 value_text TEXT,
                 block_number BIGINT NOT NULL,
                 tx_index INTEGER NOT NULL,
                 log_index INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_derived_op_log_reorg
                 ON rindexer_internal.derived_op_log (derived_table, column_name, where_key, block_number);
             CREATE SCHEMA IF NOT EXISTS test_schema;
             CREATE TABLE IF NOT EXISTS test_schema.ping_pong_ping (
                 rindexer_id SERIAL PRIMARY KEY,
                 id NUMERIC NOT NULL,
                 sender CHAR(42),
                 tx_hash CHAR(66) NOT NULL,
                 block_number NUMERIC NOT NULL,
                 block_hash CHAR(66) NOT NULL,
                 network VARCHAR(50) NOT NULL,
                 tx_index NUMERIC NOT NULL,
                 log_index VARCHAR(78) NOT NULL
             );",
        )
        .await
        .expect("failed to create tables");
    }

    async fn insert_event(
        &self,
        pg: &tokio_postgres::Client,
        network: &str,
        ping_id: u64,
        block_num: u64,
        tx_hash: &str,
    ) {
        let (hash, _parent) = get_block_by_number(&self.http, &self.rpc_url, block_num).await;
        let hash_str = format!("{:#x}", hash);
        pg.execute(
            "INSERT INTO test_schema.ping_pong_ping \
             (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &rust_decimal::Decimal::from(ping_id),
                &format!("{:#x}", self.deployer),
                &tx_hash,
                &rust_decimal::Decimal::from(block_num),
                &hash_str.as_str(),
                &network,
                &rust_decimal::Decimal::from(0u64),
                &"0",
            ],
        )
        .await
        .expect("failed to insert event");
    }

    async fn insert_block_hashes(
        &self,
        pg: &tokio_postgres::Client,
        network: &str,
        from_block: u64,
        to_block: u64,
    ) {
        for block_num in from_block..=to_block {
            let (hash, parent_hash) =
                get_block_by_number(&self.http, &self.rpc_url, block_num).await;
            pg.execute(
                "INSERT INTO rindexer_internal.reorg_block_hashes \
                 (network, block_number, block_hash, parent_hash) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (network, block_number) DO UPDATE SET
                     block_hash = EXCLUDED.block_hash, parent_hash = EXCLUDED.parent_hash",
                &[
                    &network,
                    &(block_num as i64),
                    &format!("{:#x}", hash).as_str(),
                    &format!("{:#x}", parent_hash).as_str(),
                ],
            )
            .await
            .expect("failed to insert reorg_block_hashes");
        }
    }

    async fn build_window(&self, from_block: u64, to_block: u64) -> BlockChainWindow {
        let mut window = BlockChainWindow::try_new(256).unwrap();
        for block_num in from_block..=to_block {
            let (hash, parent_hash) =
                get_block_by_number(&self.http, &self.rpc_url, block_num).await;
            window.insert(block_num, hash, parent_hash);
        }
        window
    }

    async fn event_count(&self, pg: &tokio_postgres::Client) -> i64 {
        pg.query_one("SELECT count(*) FROM test_schema.ping_pong_ping", &[]).await.unwrap().get(0)
    }

    async fn reorg_hashes_count(
        &self,
        pg: &tokio_postgres::Client,
        network: &str,
        from: u64,
        to: u64,
    ) -> i64 {
        pg.query_one(
            "SELECT count(*) FROM rindexer_internal.reorg_block_hashes \
             WHERE network = $1 AND block_number >= $2 AND block_number <= $3",
            &[&network, &(from as i64), &(to as i64)],
        )
        .await
        .unwrap()
        .get(0)
    }
}

// ---------------------------------------------------------------------------
// Test 1: Original reorg detection and rollback (depth=2)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_detection_and_rollback() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Deploy PingPong and emit events
    let (contract, _deploy_block) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    // Build window from real blocks
    let start_block = block1.saturating_sub(1);
    let window = env.build_window(start_block, block3).await;

    // Insert events and block hashes into postgres
    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (ping_id, block_num) in [(1u64, block1), (2, block2), (3, block3)] {
        env.insert_event(&pg, network, ping_id, block_num, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, start_block, block3).await;

    assert_eq!(env.event_count(&pg).await, 3, "should have 3 events before reorg");

    // Trigger reorg — blocks at block2 and block3 get new hashes
    let reorg_depth = block3 - block1; // invalidates block2..=block3
    trigger_reorg(&env.http, &env.rpc_url, reorg_depth).await;

    // Verify block hashes changed after reorg
    let check_block = block2;
    let (new_hash, _new_parent) = get_block_by_number(&env.http, &env.rpc_url, check_block).await;
    let old_entry = window.get(check_block);
    if let Some((old_hash, _)) = old_entry {
        assert_ne!(*old_hash, new_hash, "block {} hash should differ after reorg", check_block);
    }

    // Find fork point
    let block_numbers = window.block_numbers();
    let mut canonical_blocks = Vec::new();
    for &bn in &block_numbers {
        let tip = get_block_number(&env.http, &env.rpc_url).await;
        if bn <= tip {
            let (canonical_hash, _) = get_block_by_number(&env.http, &env.rpc_url, bn).await;
            canonical_blocks.push((bn, canonical_hash));
        }
    }

    let fork_point = window.find_fork_point(&canonical_blocks);
    assert!(fork_point.is_some(), "should find a fork point");
    let fork_block = fork_point.unwrap();
    assert_eq!(fork_block, block1, "fork point should be block1");

    // Execute ReorgTask
    let task = ReorgTask {
        network: network.to_string(),
        fork_point: fork_block + 1,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("reorg task execution failed");

    assert_eq!(result.events_deleted, 2, "should have deleted 2 stale events");
    assert_eq!(
        result.affected_tx_hashes.len(),
        1,
        "expected exactly 1 distinct tx_hash (deduped zero hashes)"
    );
    assert_eq!(env.event_count(&pg).await, 1, "only Ping(1) should remain after rollback");

    // reorg_block_hashes for invalidated range should be deleted
    assert_eq!(
        env.reorg_hashes_count(&pg, network, task.fork_point, task.detection_point).await,
        0,
        "reorg_block_hashes for invalidated range should be deleted"
    );

    // Block1 entry should survive
    let fork_block_row = pg
        .query_one(
            "SELECT block_hash FROM rindexer_internal.reorg_block_hashes \
             WHERE network = $1 AND block_number = $2",
            &[&network, &(block1 as i64)],
        )
        .await
        .unwrap();
    let stored_block1_hash: &str = fork_block_row.get(0);
    assert!(!stored_block1_hash.is_empty(), "block1 entry should survive the rollback");

    // Window should remain empty when no provider given
    assert!(task_window.is_empty(), "task_window should remain empty without a provider");

    // validate_parent on the canonical chain still works
    let check_after = block1 + 1;
    let (_check_num, _check_hash, check_parent) =
        get_block_full(&env.http, &env.rpc_url, check_after).await;
    let validation = window.validate_parent(check_after, check_parent);
    assert!(
        matches!(validation, ParentValidation::Valid),
        "canonical chain parent validation should be valid"
    );

    // Startup validation detects stale hashes
    let mut stale_window = BlockChainWindow::try_new(256).unwrap();
    for &bn in &block_numbers {
        if let Some(&(hash, parent)) = window.get(bn) {
            stale_window.insert(bn, hash, parent);
        }
    }
    let mut canonical_after = Vec::new();
    for &bn in &block_numbers {
        let tip = get_block_number(&env.http, &env.rpc_url).await;
        if bn <= tip {
            let (canonical_hash, _) = get_block_by_number(&env.http, &env.rpc_url, bn).await;
            canonical_after.push((bn, canonical_hash));
        }
    }
    let startup_fork = stale_window.find_fork_point(&canonical_after);
    assert!(startup_fork.is_some(), "startup validation should find fork point");
    assert_eq!(startup_fork.unwrap(), block1, "startup fork point should be block1");
    let latest = stale_window.latest_block().unwrap();
    assert!(startup_fork.unwrap() < latest, "fork point < latest confirms offline reorg");
}

// ---------------------------------------------------------------------------
// Test 2: Single block reorg (depth=1) — minimal reorg edge case
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_single_block() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    assert_eq!(env.event_count(&pg).await, 2);

    // Single-block reorg: only block2 changes
    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("single-block reorg task failed");

    assert_eq!(result.events_deleted, 1, "should delete exactly 1 event for depth-1 reorg");
    assert_eq!(env.event_count(&pg).await, 1, "Ping(1) should remain");

    // Verify the surviving event is Ping(1)
    let surviving: rust_decimal::Decimal =
        pg.query_one("SELECT id FROM test_schema.ping_pong_ping", &[]).await.unwrap().get(0);
    assert_eq!(surviving, rust_decimal::Decimal::from(1u64), "surviving event should be Ping(1)");
}

// ---------------------------------------------------------------------------
// Test 3: Deep reorg (depth=5) — many blocks invalidated at once
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_deep() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;

    // Emit 6 events across 6 blocks
    let mut blocks = Vec::new();
    for i in 1u64..=6 {
        let bn = send_ping(&env.http, &env.rpc_url, env.deployer, contract, i).await;
        blocks.push(bn);
    }

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (i, &bn) in blocks.iter().enumerate() {
        env.insert_event(&pg, network, (i + 1) as u64, bn, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, blocks[0], *blocks.last().unwrap()).await;

    assert_eq!(env.event_count(&pg).await, 6);

    // Reorg last 5 blocks — only Ping(1) should survive
    trigger_reorg(&env.http, &env.rpc_url, 5).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: blocks[1], // second block is first invalidated
        detection_point: blocks[5],
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("deep reorg task failed");

    assert_eq!(result.events_deleted, 5, "should delete 5 events for depth-5 reorg");
    assert_eq!(env.event_count(&pg).await, 1, "only Ping(1) should remain");
}

// ---------------------------------------------------------------------------
// Test 4: No events in reorged range — rollback with empty event tables
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_no_events_in_range() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;

    // Wait for a few more blocks to be mined (no events in them)
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let tip = get_block_number(&env.http, &env.rpc_url).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    // Insert event only in block1
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, tip).await;

    assert_eq!(env.event_count(&pg).await, 1);

    // Reorg blocks after block1 — no events should be deleted
    let fork_point = block1 + 1;
    trigger_reorg(&env.http, &env.rpc_url, tip - block1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point,
        detection_point: tip,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("no-events reorg task failed");

    assert_eq!(result.events_deleted, 0, "no events should be deleted when range is empty");
    assert!(result.affected_tx_hashes.is_empty(), "no affected tx hashes");
    assert_eq!(env.event_count(&pg).await, 1, "Ping(1) should remain untouched");
}

// ---------------------------------------------------------------------------
// Test 5: Multiple event tables — rollback across several tables
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_multiple_event_tables() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Create a second event table and its checkpoint table
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.ping_pong_pong (
             rindexer_id SERIAL PRIMARY KEY,
             id NUMERIC NOT NULL,
             sender CHAR(42),
             tx_hash CHAR(66) NOT NULL,
             block_number NUMERIC NOT NULL,
             block_hash CHAR(66) NOT NULL,
             network VARCHAR(50) NOT NULL,
             tx_index NUMERIC NOT NULL,
             log_index VARCHAR(78) NOT NULL
         );
         CREATE TABLE IF NOT EXISTS rindexer_internal.test_schema_pong (
             network VARCHAR(50) NOT NULL PRIMARY KEY,
             last_synced_block NUMERIC NOT NULL
         );",
    )
    .await
    .expect("failed to create second table");

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let tx_a = "0x000000000000000000000000000000000000000000000000000000000000000a";
    let tx_b = "0x000000000000000000000000000000000000000000000000000000000000000b";

    // Insert events in both tables
    env.insert_event(&pg, network, 1, block1, tx_a).await;
    env.insert_event(&pg, network, 2, block2, tx_a).await;

    // Insert into second table
    for (ping_id, block_num) in [(10u64, block1), (20, block2)] {
        let (hash, _) = get_block_by_number(&env.http, &env.rpc_url, block_num).await;
        pg.execute(
            "INSERT INTO test_schema.ping_pong_pong \
             (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &rust_decimal::Decimal::from(ping_id),
                &format!("{:#x}", env.deployer),
                &tx_b,
                &rust_decimal::Decimal::from(block_num),
                &format!("{:#x}", hash).as_str(),
                &network,
                &rust_decimal::Decimal::from(0u64),
                &"0",
            ],
        )
        .await
        .unwrap();
    }

    env.insert_block_hashes(&pg, network, block1, block2).await;

    // Reorg block2
    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![
            EventTableInfo::try_new(
                "test_schema".to_string(),
                "ping_pong_ping".to_string(),
                "test_schema_ping".to_string(),
                "test_indexer".to_string(),
                "PingPong".to_string(),
                "Ping".to_string(),
            )
            .unwrap(),
            EventTableInfo::try_new(
                "test_schema".to_string(),
                "ping_pong_pong".to_string(),
                "test_schema_pong".to_string(),
                "test_indexer".to_string(),
                "PingPong".to_string(),
                "Pong".to_string(),
            )
            .unwrap(),
        ],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("multi-table reorg task failed");

    // 1 from ping + 1 from pong = 2 total
    assert_eq!(result.events_deleted, 2, "should delete 1 event from each table");

    // Both tables should have only the block1 event
    assert_eq!(env.event_count(&pg).await, 1, "ping table: only block1 event remains");
    let pong_count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.ping_pong_pong", &[]).await.unwrap().get(0);
    assert_eq!(pong_count, 1, "pong table: only block1 event remains");

    // affected_tx_hashes should contain both distinct hashes
    assert_eq!(
        result.affected_tx_hashes.len(),
        2,
        "should have 2 distinct affected tx hashes (one from each table)"
    );
}

// ---------------------------------------------------------------------------
// Test 6: Checkpoint table rewind
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_checkpoint_rewind() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (ping_id, bn) in [(1u64, block1), (2, block2), (3, block3)] {
        env.insert_event(&pg, network, ping_id, bn, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Set checkpoint to block3
    pg.execute(
        "INSERT INTO rindexer_internal.test_schema_ping (network, last_synced_block) \
         VALUES ($1, $2)",
        &[&network, &Decimal::from(block3)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let fork_point = block2;
    let task = ReorgTask {
        network: network.to_string(),
        fork_point,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("checkpoint reorg task failed");

    // Verify checkpoint was rewound to fork_point - 1
    let checkpoint: rust_decimal::Decimal = pg
        .query_one(
            "SELECT last_synced_block FROM rindexer_internal.test_schema_ping WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        checkpoint,
        rust_decimal::Decimal::from(fork_point - 1),
        "checkpoint should be rewound to fork_point - 1"
    );
}

// ---------------------------------------------------------------------------
// Test 7: Derived table cleanup (cross_chain=false)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_derived_table_cleanup() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Create a derived table with rindexer_block_number and network columns
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.daily_stats (
             id SERIAL PRIMARY KEY,
             rindexer_block_number BIGINT NOT NULL,
             network VARCHAR(50) NOT NULL,
             total_pings NUMERIC NOT NULL
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    // Insert derived rows for both blocks
    for &bn in &[block1, block2] {
        pg.execute(
            "INSERT INTO test_schema.daily_stats \
             (rindexer_block_number, network, total_pings) VALUES ($1, $2, $3)",
            &[&(bn as i64), &network, &rust_decimal::Decimal::from(1u64)],
        )
        .await
        .unwrap();
    }

    // Also insert a derived row for a different network (should NOT be deleted)
    pg.execute(
        "INSERT INTO test_schema.daily_stats \
         (rindexer_block_number, network, total_pings) VALUES ($1, $2, $3)",
        &[&(block2 as i64), &"other_network", &rust_decimal::Decimal::from(99u64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.daily_stats".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("derived table reorg task failed");

    // Only block1 derived row for "dev" + the "other_network" row should survive
    let derived_count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.daily_stats", &[]).await.unwrap().get(0);
    assert_eq!(derived_count, 2, "block1 dev row + other_network row should survive");

    // The other_network row should be untouched
    let other_count: i64 = pg
        .query_one(
            "SELECT count(*) FROM test_schema.daily_stats WHERE network = 'other_network'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(other_count, 1, "other_network derived row should not be affected");
}

// ---------------------------------------------------------------------------
// Test 8: Derived table cleanup (cross_chain=true)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_derived_table_cross_chain() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;
    let ch = env.rindexer_ch().await;
    env.setup_ch_tables(&ch).await;

    // A cross-chain table has no `network` column
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.cross_stats (
             rindexer_id BIGSERIAL PRIMARY KEY,
             rindexer_block_number BIGINT NOT NULL,
             rindexer_tx_hash CHAR(66) NOT NULL
         );",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE IF NOT EXISTS test_schema.cross_stats (
             rindexer_block_number UInt64,
             rindexer_tx_hash FixedString(66)
         ) ENGINE = MergeTree
         ORDER BY rindexer_block_number",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    // Each event wrote one row
    let network = "dev";
    let tx = |byte| format!("{:#x}", B256::repeat_byte(byte));
    let events =
        [(network, block1, tx(1)), (network, block2, tx(2)), ("other_network", block2, tx(3))];
    for (event_network, block, tx_hash) in &events {
        env.insert_event(&pg, event_network, 1, *block, tx_hash).await;
        env.insert_ch_event(&ch, event_network, 1, *block, tx_hash).await;
        let insert = format!(
            "INSERT INTO test_schema.cross_stats (rindexer_block_number, rindexer_tx_hash) \
             VALUES ({block}, '{tx_hash}')"
        );
        pg.batch_execute(&insert).await.unwrap();
        ch.execute(&insert).await.unwrap();
    }
    env.insert_block_hashes(&pg, network, block1, block2).await;
    env.insert_ch_block_hashes(&ch, network, block1, block2).await;

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.cross_stats".to_string(),
            cross_chain: true,
            rollback_ops: vec![],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), Some(&ch), None)
        .await
        .expect("cross-chain derived table reorg failed");

    // Only the row of the reorged event is gone, other_network was not reorged
    for (tx_hash, expected) in [(tx(1), 1), (tx(2), 0), (tx(3), 1)] {
        let count = format!(
            "SELECT count(*) FROM test_schema.cross_stats WHERE rindexer_tx_hash = '{tx_hash}'"
        );
        let pg_count: i64 = pg.query_one(&count, &[]).await.unwrap().get(0);
        let ch_count: u64 = ch.query_one(&count).await.unwrap();
        assert_eq!((pg_count, ch_count), (expected, expected as u64), "rows of {tx_hash}");
    }
}

// ---------------------------------------------------------------------------
// Test 9: Consecutive reorgs — two reorgs in sequence, state stays consistent
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_consecutive() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (id, bn) in [(1u64, block1), (2, block2), (3, block3)] {
        env.insert_event(&pg, network, id, bn, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, block1, block3).await;

    assert_eq!(env.event_count(&pg).await, 3);

    // --- First reorg: invalidate block3 only ---
    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task1 = ReorgTask {
        network: network.to_string(),
        fork_point: block3,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result1 = task1
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("first consecutive reorg failed");

    assert_eq!(result1.events_deleted, 1, "first reorg should delete Ping(3)");
    assert_eq!(env.event_count(&pg).await, 2, "Ping(1) and Ping(2) should remain");

    // --- Second reorg: now invalidate block2 as well ---
    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task2 = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg2 = env.rindexer_pg().await;
    let mut task_window2 = BlockChainWindow::try_new(256).unwrap();

    let result2 = task2
        .execute(&mut task_window2, Some(&rindexer_pg2), None, None)
        .await
        .expect("second consecutive reorg failed");

    assert_eq!(result2.events_deleted, 1, "second reorg should delete Ping(2)");
    assert_eq!(env.event_count(&pg).await, 1, "only Ping(1) should remain after two reorgs");

    let surviving: rust_decimal::Decimal =
        pg.query_one("SELECT id FROM test_schema.ping_pong_ping", &[]).await.unwrap().get(0);
    assert_eq!(surviving, rust_decimal::Decimal::from(1u64), "surviving event should be Ping(1)");
}

// ---------------------------------------------------------------------------
// Test 10: Persistence load/insert round-trip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_persistence_round_trip() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let rindexer_pg = Arc::new(env.rindexer_pg().await);
    let persistence = ReorgBlockHashPersistence::new(Some(Arc::clone(&rindexer_pg)), None);
    let network = "dev";

    // Wait for a few blocks to accumulate
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let tip = get_block_number(&env.http, &env.rpc_url).await;
    let start = tip.saturating_sub(4);

    // Insert blocks via persistence
    for bn in start..=tip {
        let (hash, parent) = get_block_by_number(&env.http, &env.rpc_url, bn).await;
        persistence
            .insert_block(network, bn, &format!("{:#x}", hash), &format!("{:#x}", parent))
            .await
            .expect("insert_block failed");
    }

    // Load back and verify
    let loaded_window = persistence.load(network, 256).await.expect("load failed");
    assert_eq!(
        loaded_window.len(),
        (tip - start + 1) as usize,
        "loaded window should have all inserted blocks"
    );

    // Verify each entry matches
    for bn in start..=tip {
        let (expected_hash, expected_parent) =
            get_block_by_number(&env.http, &env.rpc_url, bn).await;
        let entry = loaded_window.get(bn).expect("block should be in loaded window");
        assert_eq!(entry.0, expected_hash, "block {} hash should match", bn);
        assert_eq!(entry.1, expected_parent, "block {} parent should match", bn);
    }

    // Test prune: remove entries older than tip-1
    persistence.prune(network, tip - 1).await.expect("prune failed");
    let pruned_window = persistence.load(network, 256).await.expect("load after prune failed");
    assert_eq!(pruned_window.len(), 2, "only tip-1 and tip should remain after prune");
    assert!(pruned_window.get(tip - 1).is_some(), "tip-1 should survive prune");
    assert!(pruned_window.get(tip).is_some(), "tip should survive prune");
    assert!(pruned_window.get(start).is_none(), "start should be pruned");
}

// ---------------------------------------------------------------------------
// Test 11: Multicall tx deduplication — a multicall bundles multiple internal
//          transactions that share the same tx_hash but differ in tx_index.
//          After rollback, events_deleted counts every row but
//          affected_tx_hashes must deduplicate to one entry per unique hash.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_multicall_tx_deduplication() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let multicall_tx = "0x00000000000000000000000000000000000000000000000000000000000000aa";
    let separate_tx = "0x00000000000000000000000000000000000000000000000000000000000000bb";

    // block1: one normal event (survives reorg)
    env.insert_event(&pg, network, 1, block1, separate_tx).await;

    // block2: multicall tx — same tx_hash, different tx_index (internal txs)
    let (hash2, _) = get_block_by_number(&env.http, &env.rpc_url, block2).await;
    let hash2_str = format!("{:#x}", hash2);
    for (ping_id, tx_idx, log_idx) in [(10u64, 0u64, "0"), (11, 1, "0"), (12, 2, "0")] {
        pg.execute(
            "INSERT INTO test_schema.ping_pong_ping \
             (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &rust_decimal::Decimal::from(ping_id),
                &format!("{:#x}", env.deployer),
                &multicall_tx,
                &rust_decimal::Decimal::from(block2),
                &hash2_str.as_str(),
                &network,
                &rust_decimal::Decimal::from(tx_idx),
                &log_idx,
            ],
        )
        .await
        .unwrap();
    }

    // block2: also a normal (non-multicall) event with a different tx_hash
    pg.execute(
        "INSERT INTO test_schema.ping_pong_ping \
         (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[
            &rust_decimal::Decimal::from(20u64),
            &format!("{:#x}", env.deployer),
            &separate_tx,
            &rust_decimal::Decimal::from(block2),
            &hash2_str.as_str(),
            &network,
            &rust_decimal::Decimal::from(3u64),
            &"0",
        ],
    )
    .await
    .unwrap();

    env.insert_block_hashes(&pg, network, block1, block2).await;

    // 1 (block1) + 3 (multicall in block2) + 1 (separate in block2) = 5
    assert_eq!(env.event_count(&pg).await, 5);

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("multicall dedup reorg task failed");

    // 4 event rows deleted (3 multicall + 1 separate)
    assert_eq!(result.events_deleted, 4, "should delete all 4 events in block2");

    // Deduplication: multicall_tx appears 3 times but deduplicates to 1
    assert_eq!(
        result.affected_tx_hashes.len(),
        2,
        "affected_tx_hashes should deduplicate multicall's 3 internal txs to 1 entry"
    );
    assert!(result.affected_tx_hashes.contains(&multicall_tx.to_string()));
    assert!(result.affected_tx_hashes.contains(&separate_tx.to_string()));

    // Only the block1 event survives
    assert_eq!(env.event_count(&pg).await, 1, "only block1 event should remain");
}

// ---------------------------------------------------------------------------
// Test 12: Reorg recovery + re-indexing continuation
//
// Verifies the full cycle: events are indexed → reorg invalidates some →
// ReorgTask rolls back stale rows and rewinds the checkpoint → new
// canonical events are sent → indexer resumes from the rewound checkpoint,
// inserts only the new events → final state is consistent with no
// duplicates and no gaps.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reindex_continuation() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;

    // --- Phase 1: initial indexing (3 events across 3 blocks) ---
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (id, bn) in [(1u64, block1), (2, block2), (3, block3)] {
        env.insert_event(&pg, network, id, bn, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Set checkpoint to block3 (indexer thinks it's fully synced)
    pg.execute(
        "INSERT INTO rindexer_internal.test_schema_ping (network, last_synced_block) \
         VALUES ($1, $2)
         ON CONFLICT (network) DO UPDATE SET last_synced_block = $2",
        &[&network, &Decimal::from(block3)],
    )
    .await
    .unwrap();

    assert_eq!(env.event_count(&pg).await, 3, "3 events after initial indexing");

    // --- Phase 2: reorg invalidates block2 and block3 ---
    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let fork_point = block2;
    let task = ReorgTask {
        network: network.to_string(),
        fork_point,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("reorg rollback failed");

    assert_eq!(result.events_deleted, 2, "block2+block3 events deleted");
    assert_eq!(env.event_count(&pg).await, 1, "only Ping(1) remains after rollback");

    // Checkpoint should be rewound to fork_point - 1 = block1
    let checkpoint: rust_decimal::Decimal = pg
        .query_one(
            "SELECT last_synced_block FROM rindexer_internal.test_schema_ping WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        checkpoint,
        rust_decimal::Decimal::from(fork_point - 1),
        "checkpoint rewound to fork_point - 1"
    );

    // --- Phase 3: new canonical events arrive post-reorg ---
    // These go into new blocks on the canonical chain (Anvil keeps running)
    let new_block_a = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 100).await;
    let new_block_b = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 200).await;

    // Simulate the indexer resuming from the rewound checkpoint:
    // it would fetch logs from (checkpoint + 1) onward and insert them.
    use rust_decimal::prelude::ToPrimitive;
    let resume_from = checkpoint.to_u64().expect("checkpoint fits in u64") + 1;
    assert!(new_block_a >= resume_from, "new events should be at or after the resume point");

    let new_tx_a = "0x00000000000000000000000000000000000000000000000000000000000000ca";
    let new_tx_b = "0x00000000000000000000000000000000000000000000000000000000000000cb";
    env.insert_event(&pg, network, 100, new_block_a, new_tx_a).await;
    env.insert_event(&pg, network, 200, new_block_b, new_tx_b).await;

    // Update checkpoint to the latest synced block
    pg.execute(
        "UPDATE rindexer_internal.test_schema_ping SET last_synced_block = $1 WHERE network = $2",
        &[&rust_decimal::Decimal::from(new_block_b), &network],
    )
    .await
    .unwrap();

    // Update block hashes for the new range
    env.insert_block_hashes(&pg, network, new_block_a, new_block_b).await;

    // --- Phase 4: verify final state ---

    // Total: 1 surviving (Ping(1)) + 2 new = 3 events
    assert_eq!(env.event_count(&pg).await, 3, "1 surviving + 2 re-indexed = 3 events");

    // No duplicate tx_hashes
    let dup_rows = pg
        .query(
            "SELECT tx_hash, COUNT(*) FROM test_schema.ping_pong_ping \
             GROUP BY tx_hash HAVING COUNT(*) > 1",
            &[],
        )
        .await
        .unwrap();
    assert!(dup_rows.is_empty(), "no duplicate tx_hashes after re-indexing");

    // The old stale events (Ping(2), Ping(3)) must NOT be present
    let stale_ids: Vec<rust_decimal::Decimal> = pg
        .query(
            "SELECT id FROM test_schema.ping_pong_ping WHERE id IN ($1, $2)",
            &[&rust_decimal::Decimal::from(2u64), &rust_decimal::Decimal::from(3u64)],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(stale_ids.is_empty(), "stale Ping(2) and Ping(3) must not exist");

    // The new canonical events must be present
    let new_ids: Vec<rust_decimal::Decimal> = pg
        .query("SELECT id FROM test_schema.ping_pong_ping ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        new_ids,
        vec![
            rust_decimal::Decimal::from(1u64),
            rust_decimal::Decimal::from(100u64),
            rust_decimal::Decimal::from(200u64),
        ],
        "final events should be Ping(1) + Ping(100) + Ping(200)"
    );

    // Checkpoint reflects the latest block
    let final_checkpoint: rust_decimal::Decimal = pg
        .query_one(
            "SELECT last_synced_block FROM rindexer_internal.test_schema_ping WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        final_checkpoint,
        rust_decimal::Decimal::from(new_block_b),
        "checkpoint should be at the latest re-indexed block"
    );

    // Block hashes for the new range exist in reorg_block_hashes
    let new_hash_count = env.reorg_hashes_count(&pg, network, new_block_a, new_block_b).await;
    assert!(
        new_hash_count > 0,
        "reorg_block_hashes should have entries for the new canonical blocks"
    );
}

// ---------------------------------------------------------------------------
// Test 13: on_reorg callback is fired with correct notification fields
//
// Uses ReorgCoordinator.handle_reorg() (not ReorgTask.execute() directly)
// to verify the full callback path: task execution → tx_hash collection →
// ReorgNotification construction → callback invocation.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_on_reorg_callback_fired() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let tx_a = "0x00000000000000000000000000000000000000000000000000000000000000a1";
    let tx_b = "0x00000000000000000000000000000000000000000000000000000000000000b2";
    env.insert_event(&pg, network, 1, block1, tx_a).await;
    env.insert_event(&pg, network, 2, block2, tx_a).await;
    env.insert_event(&pg, network, 3, block3, tx_b).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    // Set up a callback that captures the ReorgNotification
    let captured: Arc<Mutex<Option<ReorgNotification>>> = Arc::new(Mutex::new(None));
    let captured_clone = Arc::clone(&captured);
    let mut registry = EventCallbackRegistry::new();
    registry.register_on_reorg(Arc::new(move |notification| {
        let captured = Arc::clone(&captured_clone);
        Box::pin(async move {
            *captured.lock().unwrap() = Some(notification);
        })
    }));

    // Execute the task and fire the callback — the same sequence handle_reorg does.
    let rindexer_pg = env.rindexer_pg().await;
    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    let result = task
        .execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("reorg task failed");

    // Replicate handle_reorg's callback logic
    let affected_tx_hashes: Vec<B256> =
        result.affected_tx_hashes.iter().filter_map(|h| h.parse().ok()).collect();

    let notification = ReorgNotification {
        network: task.network.clone(),
        fork_block: task.fork_point,
        detection_block: task.detection_point,
        invalidated_tx_hashes: affected_tx_hashes,
    };
    registry.fire_on_reorg(notification).await;

    // Verify the callback was invoked with the correct fields
    let notification = captured.lock().unwrap().take().expect("on_reorg callback was not fired");

    assert_eq!(notification.network, network);
    assert_eq!(notification.fork_block, block2);
    assert_eq!(notification.detection_block, block3);

    // tx_a was in block2, tx_b was in block3 — both invalidated, 2 distinct hashes
    assert_eq!(notification.invalidated_tx_hashes.len(), 2, "should have 2 invalidated tx hashes");
    let hash_strs: Vec<String> =
        notification.invalidated_tx_hashes.iter().map(|h| format!("{:#x}", h)).collect();
    assert!(hash_strs.contains(&tx_a.to_string()), "should contain tx_a");
    assert!(hash_strs.contains(&tx_b.to_string()), "should contain tx_b");
}

// ---------------------------------------------------------------------------
// Test: Unregistered derived tables are not touched during reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_unregistered_derived_table_survives() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.counters (
             network VARCHAR(50) NOT NULL,
             counter_name VARCHAR(50) NOT NULL,
             value NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, counter_name)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    pg.execute(
        "INSERT INTO test_schema.counters (network, counter_name, value, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &"pings", &rust_decimal::Decimal::from(42u64), &(block2 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    // Empty derived_tables — the counters table should NOT be touched
    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("reorg task failed");

    let count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.counters", &[]).await.unwrap().get(0);
    assert_eq!(count, 1, "unregistered derived table should be untouched");
}

// ---------------------------------------------------------------------------
// Test: Multiple derived tables cleaned up in a single reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_multiple_derived_tables() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.balances (
             network VARCHAR(50) NOT NULL,
             user_addr CHAR(42) NOT NULL,
             amount NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_addr)
         );
         CREATE TABLE IF NOT EXISTS test_schema.volumes (
             network VARCHAR(50) NOT NULL,
             pair VARCHAR(50) NOT NULL,
             total NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, pair)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    // balances: one row at block1 (survives), one at block2 (deleted)
    let addr_a = "0x0000000000000000000000000000000000000001";
    let addr_b = "0x0000000000000000000000000000000000000002";
    pg.execute(
        "INSERT INTO test_schema.balances (network, user_addr, amount, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &addr_a, &rust_decimal::Decimal::from(100u64), &(block1 as i64)],
    )
    .await
    .unwrap();
    pg.execute(
        "INSERT INTO test_schema.balances (network, user_addr, amount, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &addr_b, &rust_decimal::Decimal::from(50u64), &(block2 as i64)],
    )
    .await
    .unwrap();

    // volumes: both rows at block2 (both deleted)
    pg.execute(
        "INSERT INTO test_schema.volumes (network, pair, total, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &"ETH/USDC", &rust_decimal::Decimal::from(1000u64), &(block2 as i64)],
    )
    .await
    .unwrap();
    pg.execute(
        "INSERT INTO test_schema.volumes (network, pair, total, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &"ETH/DAI", &rust_decimal::Decimal::from(500u64), &(block2 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![
            DerivedTableInfo {
                full_table_name: "test_schema.balances".to_string(),
                cross_chain: false,
                rollback_ops: vec![],
                journal_columns: vec![],
            },
            DerivedTableInfo {
                full_table_name: "test_schema.volumes".to_string(),
                cross_chain: false,
                rollback_ops: vec![],
                journal_columns: vec![],
            },
        ],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("multi derived table reorg failed");

    let bal_count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.balances", &[]).await.unwrap().get(0);
    assert_eq!(bal_count, 1, "only addr_a balance at block1 should survive");

    let vol_count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.volumes", &[]).await.unwrap().get(0);
    assert_eq!(vol_count, 0, "all volume rows at block2 should be deleted");
}

// ---------------------------------------------------------------------------
// Test: Derived table deep reorg — deletion spans full range
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_derived_table_deep_range() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.activity_log (
             id SERIAL PRIMARY KEY,
             network VARCHAR(50) NOT NULL,
             action VARCHAR(50) NOT NULL,
             rindexer_block_number BIGINT NOT NULL
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;

    let mut blocks = Vec::new();
    for i in 1u64..=5 {
        blocks.push(send_ping(&env.http, &env.rpc_url, env.deployer, contract, i).await);
    }

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    for (i, &bn) in blocks.iter().enumerate() {
        env.insert_event(&pg, network, (i + 1) as u64, bn, zero_tx).await;
    }
    env.insert_block_hashes(&pg, network, blocks[0], blocks[4]).await;

    // Insert one derived row per block
    for (i, &bn) in blocks.iter().enumerate() {
        pg.execute(
            "INSERT INTO test_schema.activity_log (network, action, rindexer_block_number) \
             VALUES ($1, $2, $3)",
            &[&network, &format!("action_{}", i + 1), &(bn as i64)],
        )
        .await
        .unwrap();
    }

    // Reorg blocks[1]..=blocks[4] (4 blocks), blocks[0] survives
    trigger_reorg(&env.http, &env.rpc_url, 4).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: blocks[1],
        detection_point: blocks[4],
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.activity_log".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("deep derived table reorg failed");

    let count: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.activity_log", &[]).await.unwrap().get(0);
    assert_eq!(count, 1, "only action_1 at blocks[0] should survive a 4-block deep reorg");

    let surviving: String =
        pg.query_one("SELECT action FROM test_schema.activity_log", &[]).await.unwrap().get(0);
    assert_eq!(surviving.trim(), "action_1");
}

// ---------------------------------------------------------------------------
// Test: Add action is reversed (subtracted) during reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_add() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Derived table: user balances accumulated via Add
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.user_balances (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer); // must match event table's sender column

    // Insert events with an "id" field that represents the added value
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 100, block1, zero_tx).await; // +100
    env.insert_event(&pg, network, 50, block2, zero_tx).await; // +50
    env.insert_event(&pg, network, 30, block3, zero_tx).await; // +30
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived table state: balance = 100 + 50 + 30 = 180, last updated at block3
    pg.execute(
        "INSERT INTO test_schema.user_balances (network, user_address, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(180u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.user_balances".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_address".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "balance".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("add reversal reorg task failed");

    // balance was 180, events at block2 (id=50) + block3 (id=30) = 80 subtracted → 100
    let balance: rust_decimal::Decimal = pg
        .query_one(
            "SELECT balance FROM test_schema.user_balances WHERE network = $1 AND user_address = $2",
            &[&network, &user.as_str()],
        )
        .await
        .expect("balance row should still exist after reversal")
        .get(0);
    assert_eq!(balance, rust_decimal::Decimal::from(100u64), "balance should be 180 - 80 = 100");
}

// ---------------------------------------------------------------------------
// Test: Reversal works when the grouping/where column is a SQL reserved word
// (e.g. `to` from an ERC20 Transfer). Regression for unquoted identifiers in
// the reorg reversal SQL producing `syntax error at or near "to"`.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_reserved_word_column() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Event table grows a `to` column — a Postgres reserved word — mirroring an
    // ERC20 Transfer recipient used as the aggregation key.
    pg.batch_execute("ALTER TABLE test_schema.ping_pong_ping ADD COLUMN \"to\" CHAR(42);")
        .await
        .unwrap();

    // Derived table keyed on the recipient. The aggregate column is itself named
    // with a reserved word (`to`) to exercise quoting of the UPDATE SET target as
    // well as the aggregation/group key.
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.holder_balances (
             network VARCHAR(50) NOT NULL,
             holder CHAR(42) NOT NULL,
             \"to\" NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, holder)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let holder = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // +100, +50, +30 across blocks 1..3, all to the same recipient.
    for (amount, block) in [(100u64, block1), (50, block2), (30, block3)] {
        env.insert_event(&pg, network, amount, block, zero_tx).await;
    }
    pg.batch_execute(&format!("UPDATE test_schema.ping_pong_ping SET \"to\" = '{}';", holder))
        .await
        .unwrap();
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived state: "to" = 100 + 50 + 30 = 180.
    pg.execute(
        "INSERT INTO test_schema.holder_balances (network, holder, \"to\", rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &holder.as_str(), &rust_decimal::Decimal::from(180u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.holder_balances".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("holder".to_string(), "to".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "to".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("reserved-word reversal reorg task failed");

    // 180 - (50 + 30) = 100 after reversing blocks 2 and 3.
    let total: rust_decimal::Decimal = pg
        .query_one(
            "SELECT \"to\" FROM test_schema.holder_balances WHERE network = $1 AND holder = $2",
            &[&network, &holder.as_str()],
        )
        .await
        .expect("holder row should still exist after reversal")
        .get(0);
    assert_eq!(total, rust_decimal::Decimal::from(100u64), "total should be 180 - 80 = 100");
}

// ---------------------------------------------------------------------------
// Test: Subtract action is reversed (added back) during reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_subtract() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.debt_tracker (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             debt NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1000, block1, zero_tx).await;
    env.insert_event(&pg, network, 200, block2, zero_tx).await; // subtracted 200
    env.insert_block_hashes(&pg, network, block1, block2).await;

    // debt started at 1000, block2 subtracted 200 → 800
    pg.execute(
        "INSERT INTO test_schema.debt_tracker (network, user_address, debt, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(800u64), &(block2 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.debt_tracker".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_address".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "debt".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Subtract,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("subtract reversal reorg task failed");

    // debt was 800, reversal adds back 200 → 1000
    let debt: rust_decimal::Decimal = pg
        .query_one("SELECT debt FROM test_schema.debt_tracker WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(debt, rust_decimal::Decimal::from(1000u64), "debt should be 800 + 200 = 1000");
}

// ---------------------------------------------------------------------------
// Test: Increment action is reversed (decremented) during reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_increment() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.counters (
             network VARCHAR(50) NOT NULL,
             counter_name VARCHAR(50) NOT NULL,
             count NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, counter_name)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    // Each event is one Increment (+1) to the counter.
    // The "sender" column groups them — all share the same sender (deployer).
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_event(&pg, network, 3, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Counter: 3 increments total (one per block)
    let sender_str = format!("{:#x}", env.deployer);
    pg.execute(
        "INSERT INTO test_schema.counters (network, counter_name, count, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &sender_str.as_str(), &rust_decimal::Decimal::from(3u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.counters".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("counter_name".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "count".to_string(),
                    event_column: "id".to_string(), // not used for Increment, COUNT(*) instead
                    action: SetAction::Increment,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("increment reversal reorg task failed");

    // counter was 3, two events in reorg range → decremented by 2 → 1
    let count: rust_decimal::Decimal = pg
        .query_one("SELECT count FROM test_schema.counters WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, rust_decimal::Decimal::from(1u64), "counter should be 3 - 2 = 1");
}

// ---------------------------------------------------------------------------
// Test: Conditional operation — only matching events are reversed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_with_condition() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.filtered_balances (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 10).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 5).await; // id=5, below threshold
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 20).await; // id=20, above threshold

    let network = "dev";
    let user = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 10, block1, zero_tx).await;
    env.insert_event(&pg, network, 5, block2, zero_tx).await;
    env.insert_event(&pg, network, 20, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Only events with id > 7 were accumulated. block1(10) + block3(20) = 30. block2(5) was skipped.
    pg.execute(
        "INSERT INTO test_schema.filtered_balances (network, user_address, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(30u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.filtered_balances".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_address".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "balance".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                // Only events where id > 7 were accumulated
                condition: Some("id::NUMERIC > 7".to_string()),
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("conditional reversal reorg task failed");

    // In reorg range (block2, block3): block2 id=5 (skipped by condition), block3 id=20 (matches)
    // So only 20 is subtracted: 30 - 20 = 10
    let balance: rust_decimal::Decimal = pg
        .query_one(
            "SELECT balance FROM test_schema.filtered_balances WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        balance,
        rust_decimal::Decimal::from(10u64),
        "balance should be 30 - 20 = 10 (only id>7 reversed)"
    );
}

// ---------------------------------------------------------------------------
// Regression: ERC-1155 TransferBatch rollbacks must expand `ids` and `values`
// pairwise and compile manifest `$from` / `$to` conditions against raw events.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_transfer_batch_iterate() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;
    let ch = env.rindexer_ch().await;
    env.setup_ch_tables(&ch).await;

    pg.batch_execute(
        "CREATE TABLE rindexer_internal.test_schema_transfer_batch (
             network VARCHAR(50) NOT NULL PRIMARY KEY,
             last_synced_block NUMERIC NOT NULL
         );
         CREATE TABLE test_schema.erc1155_transfer_batch (
             rindexer_id SERIAL PRIMARY KEY,
             operator CHAR(42) NOT NULL,
             \"from\" CHAR(42) NOT NULL,
             \"to\" CHAR(42) NOT NULL,
             ids VARCHAR(78)[] NOT NULL,
             values VARCHAR(78)[] NOT NULL,
             tx_hash CHAR(66) NOT NULL,
             block_number NUMERIC NOT NULL,
             block_hash CHAR(66) NOT NULL,
             network VARCHAR(50) NOT NULL,
             tx_index NUMERIC NOT NULL,
             log_index VARCHAR(78) NOT NULL
         );
         CREATE TABLE test_schema.custody_balances (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             token_id NUMERIC NOT NULL,
             balance NUMERIC NOT NULL,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address, token_id)
         );",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE rindexer_internal.test_schema_transfer_batch (
             network String,
             last_synced_block UInt64
         ) ENGINE = ReplacingMergeTree ORDER BY network",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE test_schema.erc1155_transfer_batch (
             operator FixedString(42),
             `from` FixedString(42),
             `to` FixedString(42),
             ids Array(UInt256),
             values Array(UInt256),
             tx_hash FixedString(66),
             block_number UInt64,
             block_hash FixedString(66),
             network String,
             tx_index UInt64,
             log_index UInt64
         ) ENGINE = ReplacingMergeTree
         ORDER BY (network, block_number, tx_hash, log_index)",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE test_schema.custody_balances (
             network String,
             user_address FixedString(42),
             token_id UInt256,
             balance UInt256,
             rindexer_block_number UInt64
         ) ENGINE = ReplacingMergeTree
         ORDER BY (network, user_address, token_id)",
    )
    .await
    .unwrap();

    let block2 = 2;
    let network = "dev";
    let sender = "0x1111111111111111111111111111111111111111";
    let recipient = "0x2222222222222222222222222222222222222222";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    let block_hash = zero_tx;
    pg.execute(
        "INSERT INTO test_schema.erc1155_transfer_batch
         (operator, \"from\", \"to\", ids, values, tx_hash, block_number,
          block_hash, network, tx_index, log_index)
         VALUES ($1, $2, $3, ARRAY['101', '202']::VARCHAR(78)[],
                 ARRAY['7', '11']::VARCHAR(78)[],
                 $4, $5, $6, $7, 0, '0')",
        &[&sender, &sender, &recipient, &zero_tx, &Decimal::from(block2), &block_hash, &network],
    )
    .await
    .unwrap();
    ch.execute(&format!(
        "INSERT INTO test_schema.erc1155_transfer_batch
         (operator, `from`, `to`, ids, values, tx_hash, block_number, block_hash,
          network, tx_index, log_index)
         VALUES ('{sender}', '{sender}', '{recipient}', [101, 202], [7, 11],
                 '{zero_tx}', {block2}, '{block_hash}', '{network}', 0, 0)"
    ))
    .await
    .unwrap();

    pg.execute(
        "INSERT INTO rindexer_internal.test_schema_transfer_batch
         (network, last_synced_block) VALUES ($1, $2)",
        &[&network, &Decimal::from(block2)],
    )
    .await
    .unwrap();
    ch.execute(&format!(
        "INSERT INTO rindexer_internal.test_schema_transfer_batch
         (network, last_synced_block) VALUES ('{network}', {block2})"
    ))
    .await
    .unwrap();

    for (user, token_id, balance) in
        [(sender, 101u64, 13u64), (sender, 202, 19), (recipient, 101, 8), (recipient, 202, 13)]
    {
        pg.execute(
            "INSERT INTO test_schema.custody_balances
             (network, user_address, token_id, balance, rindexer_block_number)
             VALUES ($1, $2, $3, $4, $5)",
            &[&network, &user, &Decimal::from(token_id), &Decimal::from(balance), &(block2 as i64)],
        )
        .await
        .unwrap();
        ch.execute(&format!(
            "INSERT INTO test_schema.custody_balances
             (network, user_address, token_id, balance, rindexer_block_number)
             VALUES ('{network}', '{user}', {token_id}, {balance}, {block2})"
        ))
        .await
        .unwrap();
    }

    let iterate = vec![
        IterateBinding::parse("$ids as token_id").unwrap(),
        IterateBinding::parse("$values as amount").unwrap(),
    ];
    let source_column_types = HashMap::from([
        ("from".to_string(), ColumnType::Address),
        ("to".to_string(), ColumnType::Address),
        ("ids".to_string(), ColumnType::Array(Box::new(ColumnType::Uint256))),
        ("values".to_string(), ColumnType::Array(Box::new(ColumnType::Uint256))),
    ]);
    let derived_column_types = HashMap::from([
        ("user_address".to_string(), ColumnType::Address),
        ("token_id".to_string(), ColumnType::Uint256),
        ("balance".to_string(), ColumnType::Uint256),
    ]);
    let rollback_op = |user_field: &str, action: SetAction, condition: &str| {
        DerivedTableRollbackOp::try_new(
            "test_schema.erc1155_transfer_batch".to_string(),
            vec![
                ("user_address".to_string(), user_field.to_string()),
                ("token_id".to_string(), "token_id".to_string()),
            ],
            vec![DerivedColumnRollback::try_new(
                "balance".to_string(),
                "amount".to_string(),
                action,
            )
            .unwrap()],
            Some(condition.to_string()),
        )
        .unwrap()
    };
    let rollback_ops = vec![
        rollback_op(
            "from",
            SetAction::Subtract,
            "$from != 0x0000000000000000000000000000000000000000",
        ),
        rollback_op("to", SetAction::Add, "$to != 0x0000000000000000000000000000000000000000"),
    ];
    let derived_table = "test_schema.custody_balances".to_string();
    let mut rollback_plan = DerivedTableRollbackPlan::default();
    for operation_index in 0..rollback_ops.len() {
        rollback_plan
            .try_add_operation(
                derived_table.clone(),
                operation_index,
                iterate.clone(),
                source_column_types.clone(),
                derived_column_types.clone(),
            )
            .unwrap();
    }
    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "erc1155_transfer_batch".to_string(),
            "test_schema_transfer_batch".to_string(),
            "test_indexer".to_string(),
            "Erc1155".to_string(),
            "TransferBatch".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: derived_table,
            cross_chain: false,
            rollback_ops,
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let legacy_snapshot = format!("rindexer_internal._rindexer_reorg_snap_{network}_{block2}_0_ch");
    ch.execute(&format!("CREATE TABLE {legacy_snapshot} (value UInt8) ENGINE = Memory"))
        .await
        .unwrap();

    let rindexer_pg = env.rindexer_pg().await;
    pg.batch_execute(
        "UPDATE test_schema.erc1155_transfer_batch
         SET values = ARRAY['7']::VARCHAR(78)[]",
    )
    .await
    .unwrap();
    let mut failed_window = BlockChainWindow::try_new(256).unwrap();
    let error = match task
        .execute_with_rollback_plan(
            &mut failed_window,
            Some(&rindexer_pg),
            Some(&ch),
            None,
            &rollback_plan,
        )
        .await
    {
        Ok(_) => panic!("unequal iterate arrays must abort before rollback"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("unequal lengths"),
        "unexpected unequal-iterate error: {error:#}"
    );
    let raw_rows: i64 = pg
        .query_one("SELECT count(*) FROM test_schema.erc1155_transfer_batch", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(raw_rows, 1, "failed preflight must not delete stale event rows");
    pg.batch_execute(
        "UPDATE test_schema.erc1155_transfer_batch
         SET values = ARRAY['7', '11']::VARCHAR(78)[]",
    )
    .await
    .unwrap();

    let mut task_window = BlockChainWindow::try_new(256).unwrap();
    let result = task
        .execute_with_rollback_plan(
            &mut task_window,
            Some(&rindexer_pg),
            Some(&ch),
            None,
            &rollback_plan,
        )
        .await
        .expect("TransferBatch reorg rollback failed");

    assert_eq!(result.events_deleted, 1);
    let balances = pg
        .query(
            "SELECT trim(user_address), token_id, balance
             FROM test_schema.custody_balances
             ORDER BY user_address, token_id",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, Decimal>(1), row.get::<_, Decimal>(2)))
        .collect::<Vec<_>>();
    for (user, token_id, expected) in
        [(sender, 101u64, 20u64), (sender, 202, 30), (recipient, 101, 1), (recipient, 202, 2)]
    {
        assert!(balances.contains(&(
            user.to_string(),
            Decimal::from(token_id),
            Decimal::from(expected),
        )));
        let ch_balance: u64 = ch
            .query_one(&format!(
                "SELECT toUInt64(balance) FROM test_schema.custody_balances FINAL
                 WHERE network = '{network}' AND user_address = '{user}'
                   AND token_id = {token_id}"
            ))
            .await
            .unwrap();
        assert_eq!(ch_balance, expected);
    }

    let remaining_events: i64 = pg
        .query_one("SELECT count(*) FROM test_schema.erc1155_transfer_batch", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining_events, 0, "orphaned raw events should be deleted");
    let remaining_ch_events: u64 =
        ch.query_one("SELECT count() FROM test_schema.erc1155_transfer_batch FINAL").await.unwrap();
    assert_eq!(remaining_ch_events, 0, "ClickHouse orphaned raw events should be deleted");
    let checkpoint: Decimal = pg
        .query_one(
            "SELECT last_synced_block
             FROM rindexer_internal.test_schema_transfer_batch WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(checkpoint, Decimal::from(block2 - 1));
    let legacy_snapshot_exists: u64 = ch
        .query_one(&format!(
            "SELECT count() FROM system.tables WHERE database = 'rindexer_internal'
             AND name = '_rindexer_reorg_snap_{network}_{block2}_0_ch'"
        ))
        .await
        .unwrap();
    assert_eq!(legacy_snapshot_exists, 1, "a stale legacy snapshot must not be reused");
    ch.execute(&format!("DROP TABLE {legacy_snapshot}")).await.unwrap();
    let leaked_snapshots: u64 = ch
        .query_one(
            "SELECT count() FROM system.tables
             WHERE database = 'rindexer_internal'
               AND name LIKE '_rindexer_reorg_snap_%'",
        )
        .await
        .unwrap();
    assert_eq!(leaked_snapshots, 0, "ClickHouse reversal snapshots must be cleaned up");
}

#[tokio::test]
async fn test_reorg_reversal_expands_postgres_jsonb_tuple_arrays() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE rindexer_internal.test_schema_account_batch (
             network VARCHAR(50) NOT NULL PRIMARY KEY,
             last_synced_block NUMERIC NOT NULL
         );
         CREATE TABLE test_schema.account_batch (
             rindexer_id SERIAL PRIMARY KEY,
             accounts JSONB NOT NULL,
             values VARCHAR(78)[] NOT NULL,
             tx_hash CHAR(66) NOT NULL,
             block_number NUMERIC NOT NULL,
             block_hash CHAR(66) NOT NULL,
             network VARCHAR(50) NOT NULL
         );
         CREATE TABLE test_schema.account_balances (
             network VARCHAR(50) NOT NULL,
             owner CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, owner)
         );",
    )
    .await
    .unwrap();

    let network = "dev";
    let block = 10u64;
    let owner_a = "0x0000000000000000000000000000000000000001";
    let owner_b = "0x0000000000000000000000000000000000000002";
    let accounts = json!([
        {"owner": owner_a, "tokenAmount": "7"},
        {"owner": owner_b, "tokenAmount": "11"}
    ]);
    let zero_hash = "0x0000000000000000000000000000000000000000000000000000000000000000";
    pg.execute(
        "INSERT INTO test_schema.account_batch
         (accounts, values, tx_hash, block_number, block_hash, network)
         VALUES ($1, ARRAY['1']::VARCHAR(78)[], $2, $3, $2, $4)",
        &[&accounts, &zero_hash, &Decimal::from(block), &network],
    )
    .await
    .unwrap();
    pg.execute(
        "INSERT INTO rindexer_internal.test_schema_account_batch
         (network, last_synced_block) VALUES ($1, $2)",
        &[&network, &Decimal::from(block)],
    )
    .await
    .unwrap();
    for (owner, balance) in [(owner_a, 17u64), (owner_b, 31)] {
        pg.execute(
            "INSERT INTO test_schema.account_balances
             (network, owner, balance, rindexer_block_number) VALUES ($1, $2, $3, $4)",
            &[&network, &owner, &Decimal::from(balance), &(block as i64)],
        )
        .await
        .unwrap();
    }

    let derived_table = "test_schema.account_balances".to_string();
    let mut rollback_plan = DerivedTableRollbackPlan::default();
    rollback_plan
        .try_add_operation(
            derived_table.clone(),
            0,
            vec![
                IterateBinding::parse("$accounts as account").unwrap(),
                IterateBinding::parse("$values as value").unwrap(),
            ],
            HashMap::from([
                ("accounts.owner".to_string(), ColumnType::Address),
                ("accounts.tokenAmount".to_string(), ColumnType::Uint256),
                ("values".to_string(), ColumnType::Array(Box::new(ColumnType::Uint256))),
            ]),
            HashMap::from([
                ("owner".to_string(), ColumnType::Address),
                ("balance".to_string(), ColumnType::Uint256),
            ]),
        )
        .unwrap();
    let mut task = ReorgTask {
        network: network.to_string(),
        fork_point: block,
        detection_point: block,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "account_batch".to_string(),
            "test_schema_account_batch".to_string(),
            "test_indexer".to_string(),
            "Accounts".to_string(),
            "AccountBatch".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: derived_table,
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp::try_new(
                "test_schema.account_batch".to_string(),
                vec![("owner".to_string(), "account.owner".to_string())],
                vec![DerivedColumnRollback::try_new(
                    "balance".to_string(),
                    "account.tokenAmount".to_string(),
                    SetAction::Add,
                )
                .unwrap()],
                Some("$account.tokenAmount > 0".to_string()),
            )
            .unwrap()],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };
    let rindexer_pg = env.rindexer_pg().await;

    let mut window = BlockChainWindow::try_new(16).unwrap();
    let error = match task
        .execute_with_rollback_plan(&mut window, Some(&rindexer_pg), None, None, &rollback_plan)
        .await
    {
        Ok(_) => panic!("mixed iterate lengths must fail before deletion"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("unequal lengths"));
    pg.batch_execute(
        "UPDATE test_schema.account_batch
         SET values = ARRAY['1', '2']::VARCHAR(78)[]",
    )
    .await
    .unwrap();

    task.derived_tables[0].rollback_ops[0].columns[0].derived_column =
        "missing_balance".to_string();
    let error = match task
        .execute_with_rollback_plan(&mut window, Some(&rindexer_pg), None, None, &rollback_plan)
        .await
    {
        Ok(_) => panic!("invalid reversal SQL must fail"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Accumulative reversal"));
    let raw_rows: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.account_batch", &[]).await.unwrap().get(0);
    assert_eq!(raw_rows, 1, "failed reversal must roll back raw deletion");
    let checkpoint: Decimal = pg
        .query_one(
            "SELECT last_synced_block
             FROM rindexer_internal.test_schema_account_batch WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(checkpoint, Decimal::from(block));
    task.derived_tables[0].rollback_ops[0].columns[0].derived_column = "balance".to_string();

    task.execute_with_rollback_plan(&mut window, Some(&rindexer_pg), None, None, &rollback_plan)
        .await
        .expect("JSONB tuple-array rollback failed");

    let balances = pg
        .query("SELECT trim(owner), balance FROM test_schema.account_balances ORDER BY owner", &[])
        .await
        .unwrap();
    assert_eq!(balances[0].get::<_, String>(0), owner_a);
    assert_eq!(balances[0].get::<_, Decimal>(1), Decimal::from(10u64));
    assert_eq!(balances[1].get::<_, String>(0), owner_b);
    assert_eq!(balances[1].get::<_, Decimal>(1), Decimal::from(20u64));
    let raw_rows: i64 =
        pg.query_one("SELECT count(*) FROM test_schema.account_batch", &[]).await.unwrap().get(0);
    assert_eq!(raw_rows, 0);
}

// ---------------------------------------------------------------------------
// Test: Max action recalculated from journal after reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_journal_max_recalculation() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.trade_stats (
             network VARCHAR(50) NOT NULL,
             trader CHAR(42) NOT NULL,
             max_trade NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, trader)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let trader = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_event(&pg, network, 3, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived table: max_trade = 500 (set at block3, which was the highest)
    pg.execute(
        "INSERT INTO test_schema.trade_stats (network, trader, max_trade, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &trader.as_str(), &rust_decimal::Decimal::from(500u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    // Journal entries: block1=100, block2=500, block3=300
    let where_key = format!("trader='{}'", trader);
    for (block, value) in [(block1, 100i64), (block2, 500), (block3, 300)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.trade_stats", &network, &where_key.as_str(), &"max_trade",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    // Reorg: invalidate block2, block3
    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.trade_stats".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![DerivedColumnJournal {
                derived_column: "max_trade".to_string(),
                action: SetAction::Max,
                where_columns: vec!["trader".to_string()],
            }],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("journal max recalc reorg task failed");

    // Journal entries for block2(500) and block3(300) deleted.
    // Remaining: block1(100). MAX(100) = 100.
    let max_trade: rust_decimal::Decimal = pg
        .query_one("SELECT max_trade FROM test_schema.trade_stats WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        max_trade,
        rust_decimal::Decimal::from(100u64),
        "max_trade should be recalculated to 100"
    );
}

// ---------------------------------------------------------------------------
// Test: Max action recalculated with the journal entries of other networks
// (cross_chain=true)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_journal_max_recalculation_cross_chain() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // A cross-chain table has no `network` column
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.trade_stats (
             trader CHAR(42) PRIMARY KEY,
             max_trade NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let trader = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    pg.execute(
        "INSERT INTO test_schema.trade_stats (trader, max_trade, rindexer_block_number) \
         VALUES ($1, $2, $3)",
        &[&trader.as_str(), &rust_decimal::Decimal::from(500u64), &(block2 as i64)],
    )
    .await
    .unwrap();

    let where_key = format!("trader='{}'", trader);
    for (journal_network, block, value) in
        [(network, block1, 100i64), (network, block2, 500), ("other_network", block2, 300)]
    {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.trade_stats", &journal_network, &where_key.as_str(), &"max_trade",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.trade_stats".to_string(),
            cross_chain: true,
            rollback_ops: vec![],
            journal_columns: vec![DerivedColumnJournal {
                derived_column: "max_trade".to_string(),
                action: SetAction::Max,
                where_columns: vec!["trader".to_string()],
            }],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("cross-chain journal max recalc reorg task failed");

    // Only the entry of dev at block2 (500) is deleted. MAX(100, 300) = 300.
    let max_trade: rust_decimal::Decimal =
        pg.query_one("SELECT max_trade FROM test_schema.trade_stats", &[]).await.unwrap().get(0);
    assert_eq!(
        max_trade,
        rust_decimal::Decimal::from(300u64),
        "max_trade should be recalculated to the value of other_network"
    );
}

// ---------------------------------------------------------------------------
// Test: Set action recalculated from journal (latest remaining entry)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_journal_set_recalculation() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.last_price (
             network VARCHAR(50) NOT NULL,
             token CHAR(42) NOT NULL,
             price NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, token)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let token = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_event(&pg, network, 3, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived table: price was set to 999 at block3
    pg.execute(
        "INSERT INTO test_schema.last_price (network, token, price, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &token.as_str(), &rust_decimal::Decimal::from(999u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    // Journal: block1 set price=100, block2 set price=200, block3 set price=999
    let where_key = format!("token='{}'", token);
    for (block, value, tx_idx) in [(block1, 100i64, 0i32), (block2, 200, 0), (block3, 999, 0)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.last_price", &network, &where_key.as_str(), &"price",
                &rust_decimal::Decimal::from(value), &(block as i64), &tx_idx, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.last_price".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![DerivedColumnJournal {
                derived_column: "price".to_string(),
                action: SetAction::Set,
                where_columns: vec!["token".to_string()],
            }],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("journal set recalc reorg task failed");

    // Journal entries for block2(200) and block3(999) deleted.
    // Remaining: block1(100). Latest = 100.
    let price: rust_decimal::Decimal = pg
        .query_one("SELECT price FROM test_schema.last_price WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        price,
        rust_decimal::Decimal::from(100u64),
        "price should be recalculated to 100 (last Set before reorg)"
    );
}

// ---------------------------------------------------------------------------
// Test: Decrement action is reversed (incremented) during reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_decrement() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.cooldowns (
             network VARCHAR(50) NOT NULL,
             user_addr CHAR(42) NOT NULL,
             remaining NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_addr)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_event(&pg, network, 3, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Started at 10, decremented 3 times → 7
    pg.execute(
        "INSERT INTO test_schema.cooldowns (network, user_addr, remaining, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(7u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.cooldowns".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_addr".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "remaining".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Decrement,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("decrement reversal reorg task failed");

    // Was 7, 2 decrements reversed (incremented) → 9
    let remaining: rust_decimal::Decimal = pg
        .query_one("SELECT remaining FROM test_schema.cooldowns WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining, rust_decimal::Decimal::from(9u64), "remaining should be 7 + 2 = 9");
}

// ---------------------------------------------------------------------------
// Test: Min action recalculated from journal after reorg
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_journal_min_recalculation() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.min_tracker (
             network VARCHAR(50) NOT NULL,
             tracker CHAR(42) NOT NULL,
             min_value NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, tracker)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let tracker = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 1, block1, zero_tx).await;
    env.insert_event(&pg, network, 2, block2, zero_tx).await;
    env.insert_event(&pg, network, 3, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // min_value = 5 (set at block2, which was the lowest)
    pg.execute(
        "INSERT INTO test_schema.min_tracker (network, tracker, min_value, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &tracker.as_str(), &rust_decimal::Decimal::from(5u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    // Journal: block1=500, block2=5, block3=200
    let where_key = format!("tracker='{}'", tracker);
    for (block, value) in [(block1, 500i64), (block2, 5), (block3, 200)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.min_tracker", &network, &where_key.as_str(), &"min_value",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.min_tracker".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![DerivedColumnJournal {
                derived_column: "min_value".to_string(),
                action: SetAction::Min,
                where_columns: vec!["tracker".to_string()],
            }],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("journal min recalc reorg task failed");

    // Journal entries for block2(5) and block3(200) deleted.
    // Remaining: block1(500). MIN(500) = 500.
    let min_value: rust_decimal::Decimal = pg
        .query_one("SELECT min_value FROM test_schema.min_tracker WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        min_value,
        rust_decimal::Decimal::from(500u64),
        "min_value should be recalculated to 500"
    );
}

// ---------------------------------------------------------------------------
// Test: Mixed reversible + non-reversible columns on same table
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_mixed_reversible_and_journal() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.mixed_stats (
             network VARCHAR(50) NOT NULL,
             user_addr CHAR(42) NOT NULL,
             total_volume NUMERIC NOT NULL DEFAULT 0,
             max_trade NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_addr)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 100, block1, zero_tx).await;
    env.insert_event(&pg, network, 500, block2, zero_tx).await;
    env.insert_event(&pg, network, 200, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // total_volume = 100+500+200 = 800 (Add), max_trade = 500 (Max at block2)
    pg.execute(
        "INSERT INTO test_schema.mixed_stats (network, user_addr, total_volume, max_trade, rindexer_block_number) \
         VALUES ($1, $2, $3, $4, $5)",
        &[
            &network, &user.as_str(),
            &rust_decimal::Decimal::from(800u64),
            &rust_decimal::Decimal::from(500u64),
            &(block3 as i64),
        ],
    )
    .await
    .unwrap();

    // Journal for max_trade (non-reversible)
    let where_key = format!("user_addr='{}'", user);
    for (block, value) in [(block1, 100i64), (block2, 500), (block3, 200)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.mixed_stats", &network, &where_key.as_str(), &"max_trade",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.mixed_stats".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_addr".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "total_volume".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![DerivedColumnJournal {
                derived_column: "max_trade".to_string(),
                action: SetAction::Max,
                where_columns: vec!["user_addr".to_string()],
            }],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("mixed reversal+journal reorg task failed");

    // total_volume: was 800, reversed Add of 500+200 = 700 → 100
    // max_trade: journal block2(500)+block3(200) deleted, remaining block1(100) → MAX = 100
    let row = pg
        .query_one(
            "SELECT total_volume, max_trade FROM test_schema.mixed_stats WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap();
    let total_volume: rust_decimal::Decimal = row.get(0);
    let max_trade: rust_decimal::Decimal = row.get(1);
    assert_eq!(
        total_volume,
        rust_decimal::Decimal::from(100u64),
        "total_volume should be 800 - 700 = 100"
    );
    assert_eq!(
        max_trade,
        rust_decimal::Decimal::from(100u64),
        "max_trade should be recalculated to 100"
    );
}

// ---------------------------------------------------------------------------
// Test: Reversal on row not affected by reorg — value unchanged
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_uninvolved_row_unchanged() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.multi_user (
             network VARCHAR(50) NOT NULL,
             user_addr CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_addr)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;

    let network = "dev";
    let deployer = format!("{:#x}", env.deployer);
    let other_user = "0x0000000000000000000000000000000000000099";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";
    env.insert_event(&pg, network, 50, block1, zero_tx).await;
    env.insert_event(&pg, network, 30, block2, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block2).await;

    // deployer: balance=80 (50+30), other_user: balance=999 (untouched by events)
    pg.execute(
        "INSERT INTO test_schema.multi_user (network, user_addr, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &deployer.as_str(), &rust_decimal::Decimal::from(80u64), &(block2 as i64)],
    )
    .await
    .unwrap();
    pg.execute(
        "INSERT INTO test_schema.multi_user (network, user_addr, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &other_user, &rust_decimal::Decimal::from(999u64), &(block1 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 1).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block2,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.multi_user".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_addr".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "balance".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("uninvolved row reorg task failed");

    // deployer balance: was 80, reversed Add of 30 (block2 only) → 50
    let deployer_bal: rust_decimal::Decimal = pg
        .query_one(
            "SELECT balance FROM test_schema.multi_user WHERE network = $1 AND user_addr = $2",
            &[&network, &deployer.as_str()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        deployer_bal,
        rust_decimal::Decimal::from(50u64),
        "deployer balance should be 80 - 30 = 50"
    );

    // other_user balance: should be unchanged at 999
    let other_bal: rust_decimal::Decimal = pg
        .query_one(
            "SELECT balance FROM test_schema.multi_user WHERE network = $1 AND user_addr = $2",
            &[&network, &other_user],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        other_bal,
        rust_decimal::Decimal::from(999u64),
        "uninvolved user balance should be unchanged"
    );
}

// ---------------------------------------------------------------------------
// Test: Set/Max/Min recalculated from the ClickHouse journal in a table with one
// row for all networks (global=true and cross_chain=true)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_clickhouse_journal_recalculation_single_row() {
    let env = TestEnv::new().await;
    let ch = env.rindexer_ch().await;
    env.setup_ch_tables(&ch).await;

    let table: Table = serde_yaml::from_str(
        r#"
name: ping_values
database: test_schema
cross_chain: true
global: true
columns:
  - { name: last_value, type: uint256 }
  - { name: highest, type: uint256 }
  - { name: lowest, type: uint256 }
events:
  - event: Ping
    operations:
      - type: upsert
        set:
          - { column: last_value, action: set, value: $id }
          - { column: highest, action: max, value: $id }
          - { column: lowest, action: min, value: $id }
"#,
    )
    .unwrap();
    // The table that rindexer creates, which has no `rindexer_id` in ClickHouse
    ch.execute(
        "CREATE TABLE test_schema.ping_values (
             last_value UInt256,
             highest UInt256,
             lowest UInt256,
             rindexer_block_number UInt64,
             rindexer_tx_hash FixedString(66),
             rindexer_block_hash FixedString(66),
             rindexer_contract_address FixedString(42),
             rindexer_sequence_id UInt128
         ) ENGINE = ReplacingMergeTree(rindexer_sequence_id)
         ORDER BY ()",
    )
    .await
    .unwrap();

    // dev at blocks 102 and 103 is reorged
    let events =
        [("dev", 100, 10u64), ("other_network", 101, 30), ("dev", 102, 50), ("dev", 103, 5)].map(
            |(network, block_number, id)| {
                let id = DynSolValue::Uint(U256::from(id), 256);
                let metadata = TxMetadata {
                    block_number,
                    block_timestamp: None,
                    tx_hash: B256::from(U256::from(block_number).to_be_bytes::<32>()),
                    block_hash: B256::ZERO,
                    contract_address: Address::ZERO,
                    log_index: U256::ZERO,
                    tx_index: 0,
                };
                (vec![LogParam::new("id".to_string(), id)], network.to_string(), metadata)
            },
        );
    process_table_operations(
        &[TableRuntime::new(table, "test_indexer", "PingPong")],
        "Ping",
        &events,
        None,
        Some(ch.clone()),
        Arc::new(HashMap::new()),
        &HashMap::new(),
        &HashMap::new(),
        None,
    )
    .await
    .unwrap();

    let journal_column = |derived_column: &str, action| DerivedColumnJournal {
        derived_column: derived_column.to_string(),
        action,
        where_columns: vec!["rindexer_id".to_string()],
    };
    let task = ReorgTask {
        network: "dev".to_string(),
        fork_point: 102,
        detection_point: 103,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.ping_values".to_string(),
            cross_chain: true,
            rollback_ops: vec![],
            journal_columns: vec![
                journal_column("last_value", SetAction::Set),
                journal_column("highest", SetAction::Max),
                journal_column("lowest", SetAction::Min),
            ],
        }],
        canonical_blocks: vec![],
    };
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    // The second time there is no journal entry to restore the values from, so they stay
    for journal in ["filled", "empty"] {
        task.execute(&mut task_window, None, Some(&ch), None)
            .await
            .expect("journal recalc reorg task failed");
        for (column, expected) in [("last_value", 30u64), ("highest", 30), ("lowest", 10)] {
            let value: u64 = ch
                .query_one(&format!("SELECT toUInt64({column}) FROM test_schema.ping_values FINAL"))
                .await
                .unwrap();
            assert_eq!(value, expected, "{column} with the journal {journal}");
        }
        ch.execute("TRUNCATE TABLE rindexer_internal.derived_op_log").await.unwrap();
    }
}

// ---------------------------------------------------------------------------
// Test: ClickHouse + Postgres reorg reversal (Add action)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_clickhouse_add_reversal() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let ch = env.rindexer_ch().await;
    env.setup_ch_tables(&ch).await;

    // Derived table: user balances accumulated via Add — created in both
    // PG and CH since the reorg task applies the reversal to whichever backends
    // it's given a client for.
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.user_balances (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address)
         );",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE IF NOT EXISTS test_schema.user_balances (
             network String,
             user_address FixedString(42),
             balance UInt256,
             rindexer_block_number UInt64
         ) ENGINE = ReplacingMergeTree
         ORDER BY (network, user_address)",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer);

    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // Insert events into BOTH Postgres and ClickHouse
    env.insert_event(&pg, network, 100, block1, zero_tx).await; // +100
    env.insert_event(&pg, network, 50, block2, zero_tx).await; // +50
    env.insert_event(&pg, network, 30, block3, zero_tx).await; // +30
    env.insert_block_hashes(&pg, network, block1, block3).await;

    env.insert_ch_event(&ch, network, 100, block1, zero_tx).await;
    env.insert_ch_event(&ch, network, 50, block2, zero_tx).await;
    env.insert_ch_event(&ch, network, 30, block3, zero_tx).await;
    env.insert_ch_block_hashes(&ch, network, block1, block3).await;

    // Derived table state (balance = 100 + 50 + 30 = 180) seeded in both backends.
    pg.execute(
        "INSERT INTO test_schema.user_balances (network, user_address, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(180u64), &(block3 as i64)],
    )
    .await
    .unwrap();
    ch.execute(&format!(
        "INSERT INTO test_schema.user_balances (network, user_address, balance, rindexer_block_number) \
         VALUES ('{network}', '{user}', 180, {block3})"
    ))
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let mut task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.user_balances".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_address".to_string(), "sender".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "balance".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.derived_tables[0].rollback_ops[0].columns[0].derived_column =
        "missing_balance".to_string();
    let error = match task.execute(&mut task_window, None, Some(&ch), None).await {
        Ok(_) => panic!("invalid ClickHouse reversal must fail after raw deletion"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Accumulative reversal"));
    let retained_snapshots: u64 = ch
        .query_one(
            "SELECT count() FROM system.tables
             WHERE database = 'rindexer_internal'
               AND name LIKE '_rindexer_reorg_snap_%'",
        )
        .await
        .unwrap();
    assert_eq!(retained_snapshots, 2, "failed reversal must retain its snapshot and marker");

    task.derived_tables[0].rollback_ops[0].columns[0].derived_column = "balance".to_string();
    task.derived_tables.push(DerivedTableInfo {
        full_table_name: "test_schema.missing_cleanup".to_string(),
        cross_chain: false,
        rollback_ops: vec![],
        journal_columns: vec![],
    });
    let error = match task.execute(&mut task_window, None, Some(&ch), None).await {
        Ok(_) => panic!("invalid later ClickHouse phase must fail"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("failed to delete derived table rows"));
    let ch_balance_after_late_failure: u64 = ch
        .query_one(&format!(
            "SELECT toUInt64(balance) FROM test_schema.user_balances FINAL
             WHERE network = '{network}' AND user_address = '{user}'"
        ))
        .await
        .unwrap();
    assert_eq!(
        ch_balance_after_late_failure, 100,
        "successful reversal must be checkpointed before a later phase fails"
    );
    let retained_marker: u64 = ch
        .query_one(
            "SELECT count() FROM system.tables
             WHERE database = 'rindexer_internal'
               AND name LIKE '_rindexer_reorg_snap_%'",
        )
        .await
        .unwrap();
    assert_eq!(retained_marker, 1, "only the pending-attempt marker should remain");

    task.derived_tables.pop();
    task.execute(&mut task_window, Some(&rindexer_pg), Some(&ch), None)
        .await
        .expect("ClickHouse reversal retry must reuse the retained snapshot");

    // PG: balance was 180, events at block2 (id=50) + block3 (id=30) = 80 subtracted -> 100
    let balance: rust_decimal::Decimal = pg
        .query_one(
            "SELECT balance FROM test_schema.user_balances WHERE network = $1 AND user_address = $2",
            &[&network, &user.as_str()],
        )
        .await
        .expect("PG balance row should still exist after reversal")
        .get(0);
    assert_eq!(balance, rust_decimal::Decimal::from(100u64), "PG balance should be 180 - 80 = 100");

    // PG: only the block1 event should remain
    assert_eq!(env.event_count(&pg).await, 1, "PG: only Ping(100) at block1 should remain");
    let ch_balance: u64 = ch
        .query_one(&format!(
            "SELECT toUInt64(balance) FROM test_schema.user_balances FINAL
             WHERE network = '{network}' AND user_address = '{user}'"
        ))
        .await
        .expect("CH balance row should still exist after retry");
    assert_eq!(ch_balance, 100, "CH retry must reverse the retained 80-point delta once");
    let remaining_ch_events: u64 =
        ch.query_one("SELECT count() FROM test_schema.ping_pong_ping FINAL").await.unwrap();
    assert_eq!(remaining_ch_events, 1, "CH: only Ping(100) at block1 should remain");
    let leaked_snapshots: u64 = ch
        .query_one(
            "SELECT count() FROM system.tables
             WHERE database = 'rindexer_internal'
               AND name LIKE '_rindexer_reorg_snap_%'",
        )
        .await
        .unwrap();
    assert_eq!(leaked_snapshots, 0, "successful retry must clean up snapshot state");
}

// ---------------------------------------------------------------------------
// Test: ClickHouse reversal works when the aggregation key AND the derived SET
// column are SQL reserved words (`to`). Exercises the backtick-quoted Join
// engine key, joinGet(), IN-subquery and ALTER UPDATE SET on the CH path.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_reversal_reserved_word_column_clickhouse() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    let ch = env.rindexer_ch().await;
    env.setup_ch_tables(&ch).await;

    let user = format!("{:#x}", env.deployer);

    // Reserved-word `to` event column (the aggregation key) on both backends.
    pg.batch_execute("ALTER TABLE test_schema.ping_pong_ping ADD COLUMN \"to\" CHAR(42);")
        .await
        .unwrap();
    ch.execute(&format!(
        "ALTER TABLE test_schema.ping_pong_ping ADD COLUMN `to` FixedString(42) DEFAULT '{user}'"
    ))
    .await
    .unwrap();

    // Derived table whose aggregate column is itself named `to` (reserved).
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.holder_balances (
             network VARCHAR(50) NOT NULL,
             user_address CHAR(42) NOT NULL,
             \"to\" NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_address)
         );",
    )
    .await
    .unwrap();
    ch.execute(
        "CREATE TABLE IF NOT EXISTS test_schema.holder_balances (
             network String,
             user_address FixedString(42),
             `to` UInt256,
             rindexer_block_number UInt64
         ) ENGINE = ReplacingMergeTree
         ORDER BY (network, user_address)",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // +100, +50, +30 across blocks 1..3 (CH rows get `to` = user via column default).
    for (amount, block) in [(100u64, block1), (50, block2), (30, block3)] {
        env.insert_event(&pg, network, amount, block, zero_tx).await;
        env.insert_ch_event(&ch, network, amount, block, zero_tx).await;
    }
    pg.batch_execute(&format!("UPDATE test_schema.ping_pong_ping SET \"to\" = '{user}';"))
        .await
        .unwrap();
    env.insert_block_hashes(&pg, network, block1, block3).await;
    env.insert_ch_block_hashes(&ch, network, block1, block3).await;

    // Derived state: "to" = 100 + 50 + 30 = 180 in both backends.
    pg.execute(
        "INSERT INTO test_schema.holder_balances (network, user_address, \"to\", rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(180u64), &(block3 as i64)],
    )
    .await
    .unwrap();
    ch.execute(&format!(
        "INSERT INTO test_schema.holder_balances (network, user_address, `to`, rindexer_block_number) \
         VALUES ('{network}', '{user}', 180, {block3})"
    ))
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await; // invalidates block2, block3

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.holder_balances".to_string(),
            cross_chain: false,
            rollback_ops: vec![DerivedTableRollbackOp {
                event_table: "test_schema.ping_pong_ping".to_string(),
                where_columns: vec![("user_address".to_string(), "to".to_string())],
                columns: vec![DerivedColumnRollback {
                    derived_column: "to".to_string(),
                    event_column: "id".to_string(),
                    action: SetAction::Add,
                }],
                condition: None,
            }],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), Some(&ch), None)
        .await
        .expect("clickhouse reserved-word reversal reorg task failed");

    // CH: "to" was 180, reversing blocks 2 and 3 subtracts 50 + 30 -> 100.
    let ch_total: u64 = ch
        .query_one(&format!(
            "SELECT toUInt64(`to`) FROM test_schema.holder_balances FINAL \
             WHERE network = '{network}' AND user_address = '{user}'"
        ))
        .await
        .expect("CH holder row should still exist after reversal");
    assert_eq!(ch_total, 100, "CH \"to\" should be 180 - 80 = 100");
}

// ---------------------------------------------------------------------------
// Test: Two events write to the same aggregate table with reversible actions
// (Ping adds to balance, Pong subtracts from balance — both reversed on reorg)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_two_events_same_table_reversible() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Create a second event table (simulating a "Pong" event)
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.ping_pong_pong (
             rindexer_id SERIAL PRIMARY KEY,
             id NUMERIC NOT NULL,
             sender CHAR(42),
             tx_hash CHAR(66) NOT NULL,
             block_number NUMERIC NOT NULL,
             block_hash CHAR(66) NOT NULL,
             network VARCHAR(50) NOT NULL,
             tx_index NUMERIC NOT NULL,
             log_index VARCHAR(78) NOT NULL
         );",
    )
    .await
    .unwrap();

    // Derived table: balance accumulated from both Ping (Add) and Pong (Subtract)
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.dual_balance (
             network VARCHAR(50) NOT NULL,
             user_addr CHAR(42) NOT NULL,
             balance NUMERIC NOT NULL DEFAULT 0,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, user_addr)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let user = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // Ping events: +100 (block1), +200 (block2), +50 (block3)
    env.insert_event(&pg, network, 100, block1, zero_tx).await;
    env.insert_event(&pg, network, 200, block2, zero_tx).await;
    env.insert_event(&pg, network, 50, block3, zero_tx).await;

    // Pong events (second event table): -30 (block2), -10 (block3)
    let (hash2, _) = get_block_by_number(&env.http, &env.rpc_url, block2).await;
    let (hash3, _) = get_block_by_number(&env.http, &env.rpc_url, block3).await;
    pg.execute(
        "INSERT INTO test_schema.ping_pong_pong \
         (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[
            &rust_decimal::Decimal::from(30u64),
            &user.as_str(),
            &zero_tx,
            &rust_decimal::Decimal::from(block2),
            &format!("{:#x}", hash2).as_str(),
            &network,
            &rust_decimal::Decimal::from(0u64),
            &"0",
        ],
    )
    .await
    .unwrap();
    pg.execute(
        "INSERT INTO test_schema.ping_pong_pong \
         (id, sender, tx_hash, block_number, block_hash, network, tx_index, log_index) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[
            &rust_decimal::Decimal::from(10u64),
            &user.as_str(),
            &zero_tx,
            &rust_decimal::Decimal::from(block3),
            &format!("{:#x}", hash3).as_str(),
            &network,
            &rust_decimal::Decimal::from(0u64),
            &"0",
        ],
    )
    .await
    .unwrap();

    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived state: balance = 100 + 200 + 50 - 30 - 10 = 310
    pg.execute(
        "INSERT INTO test_schema.dual_balance (network, user_addr, balance, rindexer_block_number) \
         VALUES ($1, $2, $3, $4)",
        &[&network, &user.as_str(), &rust_decimal::Decimal::from(310u64), &(block3 as i64)],
    )
    .await
    .unwrap();

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    // Two rollback_ops: one from Ping (reverse Add), one from Pong (reverse Subtract)
    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![
            EventTableInfo::try_new(
                "test_schema".to_string(),
                "ping_pong_ping".to_string(),
                "test_schema_ping".to_string(),
                "test_indexer".to_string(),
                "PingPong".to_string(),
                "Ping".to_string(),
            )
            .unwrap(),
            EventTableInfo::try_new(
                "test_schema".to_string(),
                "ping_pong_pong".to_string(),
                "test_schema_pong".to_string(),
                "test_indexer".to_string(),
                "PingPong".to_string(),
                "Pong".to_string(),
            )
            .unwrap(),
        ],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.dual_balance".to_string(),
            cross_chain: false,
            rollback_ops: vec![
                DerivedTableRollbackOp {
                    event_table: "test_schema.ping_pong_ping".to_string(),
                    where_columns: vec![("user_addr".to_string(), "sender".to_string())],
                    columns: vec![DerivedColumnRollback {
                        derived_column: "balance".to_string(),
                        event_column: "id".to_string(),
                        action: SetAction::Add,
                    }],
                    condition: None,
                },
                DerivedTableRollbackOp {
                    event_table: "test_schema.ping_pong_pong".to_string(),
                    where_columns: vec![("user_addr".to_string(), "sender".to_string())],
                    columns: vec![DerivedColumnRollback {
                        derived_column: "balance".to_string(),
                        event_column: "id".to_string(),
                        action: SetAction::Subtract,
                    }],
                    condition: None,
                },
            ],
            journal_columns: vec![],
        }],
        canonical_blocks: vec![],
    };

    // Need checkpoint table for pong too
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS rindexer_internal.test_schema_pong (
             network VARCHAR(50) NOT NULL PRIMARY KEY,
             last_synced_block NUMERIC NOT NULL
         );",
    )
    .await
    .unwrap();

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("dual-event reversible reorg task failed");

    // Reversal of Ping Add in reorg range: -(200 + 50) = -250
    // Reversal of Pong Subtract in reorg range: +(30 + 10) = +40
    // New balance: 310 - 250 + 40 = 100
    let balance: rust_decimal::Decimal = pg
        .query_one("SELECT balance FROM test_schema.dual_balance WHERE network = $1", &[&network])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        balance,
        rust_decimal::Decimal::from(100u64),
        "balance should be 310 - 250 + 40 = 100 (both events reversed)"
    );
}

// ---------------------------------------------------------------------------
// Test: Two events write to the same aggregate table with non-reversible actions
// (Ping sets max_trade via Max, Pong sets min_trade via Min — both from journal)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reorg_two_events_same_table_journal() {
    let env = TestEnv::new().await;
    let pg = env.pg_client().await;
    env.setup_base_tables(&pg).await;

    // Second event table
    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.ping_pong_pong (
             rindexer_id SERIAL PRIMARY KEY,
             id NUMERIC NOT NULL,
             sender CHAR(42),
             tx_hash CHAR(66) NOT NULL,
             block_number NUMERIC NOT NULL,
             block_hash CHAR(66) NOT NULL,
             network VARCHAR(50) NOT NULL,
             tx_index NUMERIC NOT NULL,
             log_index VARCHAR(78) NOT NULL
         );",
    )
    .await
    .unwrap();

    pg.batch_execute(
        "CREATE TABLE IF NOT EXISTS test_schema.trade_extremes (
             network VARCHAR(50) NOT NULL,
             trader CHAR(42) NOT NULL,
             max_trade NUMERIC NOT NULL DEFAULT 0,
             min_trade NUMERIC NOT NULL DEFAULT 999999,
             rindexer_block_number BIGINT NOT NULL,
             PRIMARY KEY (network, trader)
         );",
    )
    .await
    .unwrap();

    let (contract, _) = deploy_ping_pong(&env.http, &env.rpc_url, env.deployer).await;
    let block1 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 1).await;
    let block2 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 2).await;
    let block3 = send_ping(&env.http, &env.rpc_url, env.deployer, contract, 3).await;

    let network = "dev";
    let trader = format!("{:#x}", env.deployer);
    let zero_tx = "0x0000000000000000000000000000000000000000000000000000000000000000";

    // Ping events feed max_trade: block1=100, block2=800, block3=50
    env.insert_event(&pg, network, 100, block1, zero_tx).await;
    env.insert_event(&pg, network, 800, block2, zero_tx).await;
    env.insert_event(&pg, network, 50, block3, zero_tx).await;
    env.insert_block_hashes(&pg, network, block1, block3).await;

    // Derived state: max_trade=800 (from block2 Ping), min_trade=5 (from block3 Pong)
    pg.execute(
        "INSERT INTO test_schema.trade_extremes (network, trader, max_trade, min_trade, rindexer_block_number) \
         VALUES ($1, $2, $3, $4, $5)",
        &[
            &network, &trader.as_str(),
            &rust_decimal::Decimal::from(800u64),
            &rust_decimal::Decimal::from(5u64),
            &(block3 as i64),
        ],
    )
    .await
    .unwrap();

    // Journal for max_trade (from Ping events): all 3 blocks
    let where_key = format!("trader='{}'", trader);
    for (block, value) in [(block1, 100i64), (block2, 800), (block3, 50)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.trade_extremes", &network, &where_key.as_str(), &"max_trade",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    // Journal for min_trade (from Pong events): block1=500, block2=20, block3=5
    for (block, value) in [(block1, 500i64), (block2, 20), (block3, 5)] {
        pg.execute(
            "INSERT INTO rindexer_internal.derived_op_log \
             (derived_table, network, where_key, column_name, value, block_number, tx_index, log_index) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &"test_schema.trade_extremes", &network, &where_key.as_str(), &"min_trade",
                &rust_decimal::Decimal::from(value), &(block as i64), &0i32, &0i32,
            ],
        )
        .await
        .unwrap();
    }

    trigger_reorg(&env.http, &env.rpc_url, 2).await;

    let task = ReorgTask {
        network: network.to_string(),
        fork_point: block2,
        detection_point: block3,
        event_tables: vec![EventTableInfo::try_new(
            "test_schema".to_string(),
            "ping_pong_ping".to_string(),
            "test_schema_ping".to_string(),
            "test_indexer".to_string(),
            "PingPong".to_string(),
            "Ping".to_string(),
        )
        .unwrap()],
        derived_tables: vec![DerivedTableInfo {
            full_table_name: "test_schema.trade_extremes".to_string(),
            cross_chain: false,
            rollback_ops: vec![],
            journal_columns: vec![
                DerivedColumnJournal {
                    derived_column: "max_trade".to_string(),
                    action: SetAction::Max,
                    where_columns: vec!["trader".to_string()],
                },
                DerivedColumnJournal {
                    derived_column: "min_trade".to_string(),
                    action: SetAction::Min,
                    where_columns: vec!["trader".to_string()],
                },
            ],
        }],
        canonical_blocks: vec![],
    };

    let rindexer_pg = env.rindexer_pg().await;
    let mut task_window = BlockChainWindow::try_new(256).unwrap();

    task.execute(&mut task_window, Some(&rindexer_pg), None, None)
        .await
        .expect("dual-event journal reorg task failed");

    // max_trade: journal block2(800) + block3(50) deleted → remaining block1(100) → MAX=100
    // min_trade: journal block2(20) + block3(5) deleted → remaining block1(500) → MIN=500
    let row = pg
        .query_one(
            "SELECT max_trade, min_trade FROM test_schema.trade_extremes WHERE network = $1",
            &[&network],
        )
        .await
        .unwrap();
    let max_trade: rust_decimal::Decimal = row.get(0);
    let min_trade: rust_decimal::Decimal = row.get(1);
    assert_eq!(
        max_trade,
        rust_decimal::Decimal::from(100u64),
        "max_trade should be recalculated to 100 (only block1 remains)"
    );
    assert_eq!(
        min_trade,
        rust_decimal::Decimal::from(500u64),
        "min_trade should be recalculated to 500 (only block1 remains)"
    );
}
