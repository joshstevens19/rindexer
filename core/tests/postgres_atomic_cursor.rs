#![cfg(feature = "postgres")]
//! Integration tests for `PostgresClient::insert_bulk_with_cursor` — the
//! atomic [event batch + `rindexer_internal` last-synced cursor] commit that
//! closes the double-index race.
//!
//! Requires Docker (testcontainers). Mutates process-global state
//! (`DATABASE_URL`) — safe under `cargo nextest` (process per test), which is
//! what CI runs.

use rindexer::{BulkCursorUpdate, EthereumSqlTypeWrapper, PostgresClient};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

const NETWORK: &str = "ethereum";
const EVENT_TABLE: &str = "test_events";
const CURSOR_TABLE: &str = "test_indexer_events";

async fn setup() -> (testcontainers::ContainerAsync<Postgres>, PostgresClient) {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let pg_container = Postgres::default().start().await.expect("failed to start postgres");
    let pg_port = pg_container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{pg_port}/postgres"),
    );

    let client = PostgresClient::new().await.expect("failed to build postgres client");
    client
        .batch_execute(&format!(
            r#"CREATE TABLE {EVENT_TABLE} ("value" NUMERIC NOT NULL);
               CREATE SCHEMA rindexer_internal;
               CREATE TABLE rindexer_internal.{CURSOR_TABLE} ("network" TEXT PRIMARY KEY, "last_synced_block" NUMERIC);
               INSERT INTO rindexer_internal.{CURSOR_TABLE} VALUES ('{NETWORK}', 0);"#
        ))
        .await
        .expect("failed to create test tables");

    (pg_container, client)
}

fn rows(n: u64) -> Vec<Vec<EthereumSqlTypeWrapper>> {
    (0..n).map(|i| vec![EthereumSqlTypeWrapper::U64(i)]).collect()
}

fn cursor(to_block: u64) -> BulkCursorUpdate {
    BulkCursorUpdate {
        internal_table_name: CURSOR_TABLE.to_string(),
        network: NETWORK.to_string(),
        to_block,
    }
}

async fn event_count(client: &PostgresClient) -> i64 {
    let row = client
        .query_one(&format!("SELECT count(*) FROM {EVENT_TABLE}"), &[])
        .await
        .expect("failed to count events");
    row.get(0)
}

async fn cursor_block(client: &PostgresClient) -> i64 {
    let row = client
        .query_one(
            &format!(
                "SELECT last_synced_block::bigint FROM rindexer_internal.{CURSOR_TABLE} WHERE network = $1"
            ),
            &[&NETWORK],
        )
        .await
        .expect("failed to read cursor");
    row.get(0)
}

#[tokio::test]
async fn rows_and_cursor_commit_together_via_both_insert_paths() {
    let (_pg, client) = setup().await;
    let columns = vec!["value".to_string()];

    // empty batch: early-return, nothing changes
    client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &[], &cursor(10))
        .await
        .expect("empty batch must be a no-op");
    assert_eq!(event_count(&client).await, 0, "empty batch inserted rows");
    assert_eq!(cursor_block(&client).await, 0, "empty batch advanced cursor");

    // <= 100 rows: multi-row INSERT path
    client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(5), &cursor(100))
        .await
        .expect("insert path failed");
    assert_eq!(event_count(&client).await, 5);
    assert_eq!(cursor_block(&client).await, 100, "insert path must advance the cursor");

    // > 100 rows: binary COPY path, same transaction shape
    client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(150), &cursor(200))
        .await
        .expect("copy path failed");
    assert_eq!(event_count(&client).await, 155);
    assert_eq!(cursor_block(&client).await, 200, "copy path must advance the cursor");

    // monotonic guard: a lower to_block commits its rows but never rewinds the
    // cursor (the updated-0-rows warn arm)
    client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(3), &cursor(50))
        .await
        .expect("out-of-order batch failed");
    assert_eq!(event_count(&client).await, 158);
    assert_eq!(cursor_block(&client).await, 200, "cursor must never move backwards");
}

#[tokio::test]
async fn failed_cursor_update_rolls_back_the_event_batch() {
    let (_pg, client) = setup().await;
    let columns = vec!["value".to_string()];

    // Point the cursor at a missing internal table: the UPDATE errors AFTER the
    // batch insert succeeded inside the transaction — the whole commit must
    // roll back, leaving neither rows nor cursor (the atomicity contract).
    let broken = BulkCursorUpdate {
        internal_table_name: "does_not_exist".to_string(),
        network: NETWORK.to_string(),
        to_block: 300,
    };
    let insert_result =
        client.insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(150), &broken).await;
    // Preserve the UPDATE's undefined_table SQLSTATE, not the aborted-transaction
    // error a subsequent cursor probe would return if the UPDATE error were ignored.
    let err = insert_result.unwrap_err();
    assert!(err.ends_with("(42P01)"), "unexpected cursor error: {err}");
    assert_eq!(event_count(&client).await, 0, "failed cursor update must roll back the rows");
    assert_eq!(cursor_block(&client).await, 0, "cursor must be untouched");

    // same property on the INSERT (<100 rows) path
    let insert_result =
        client.insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(3), &broken).await;
    assert!(insert_result.is_err());
    assert_eq!(event_count(&client).await, 0);
}

#[tokio::test]
async fn missing_cursor_row_rolls_back_while_cursor_ahead_commits() {
    let (_pg, client) = setup().await;
    let columns = vec!["value".to_string()];

    // cursor TABLE exists but holds no row for this network: the batch must
    // roll back and error loudly — committing rows whose cursor can never
    // advance would re-index from the manifest start forever.
    let other_network = BulkCursorUpdate {
        internal_table_name: CURSOR_TABLE.to_string(),
        network: "base".to_string(),
        to_block: 100,
    };
    let result =
        client.insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(150), &other_network).await;
    assert!(result.is_err(), "missing cursor row must fail");
    assert!(
        result.unwrap_err().contains("seeded row missing"),
        "error must name the missing seeded row"
    );
    assert_eq!(event_count(&client).await, 0, "missing cursor row must roll back the rows");

    // cursor row present but already AHEAD (the live loop of the same event
    // committed at head while historic backfill is behind): rows MUST commit
    // and the cursor must stay put — erroring here would retry the historic
    // batch forever against a cursor that stays ahead.
    client
        .batch_execute(&format!(
            "UPDATE rindexer_internal.{CURSOR_TABLE} SET last_synced_block = 1000 WHERE network = '{NETWORK}'"
        ))
        .await
        .expect("failed to pre-advance cursor");
    client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(5), &cursor(100))
        .await
        .expect("cursor-ahead batch must still commit its rows");
    assert_eq!(event_count(&client).await, 5);
    assert_eq!(cursor_block(&client).await, 1000, "cursor must not rewind");
}

#[tokio::test]
async fn reorg_inserts_corrected_hashes_in_one_statement() {
    let (_container, client) = setup().await;
    client
        .batch_execute(
            "CREATE TABLE rindexer_internal.reorg_block_hashes (
             network TEXT NOT NULL, block_number BIGINT NOT NULL,
             block_hash CHAR(66) NOT NULL, parent_hash CHAR(66) NOT NULL,
             PRIMARY KEY (network, block_number)
         );
         CREATE TABLE hash_inserts ();
         CREATE FUNCTION count_hash_insert() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO hash_inserts DEFAULT VALUES; RETURN NULL; END; $$;
         CREATE TRIGGER count_inserts AFTER INSERT ON rindexer_internal.reorg_block_hashes
             FOR EACH STATEMENT EXECUTE FUNCTION count_hash_insert();",
        )
        .await
        .unwrap();

    let hashes: Vec<_> = (0..=400).map(|i| format!("0x{i:064x}")).collect();
    let blocks: Vec<_> = hashes
        .windows(2)
        .enumerate()
        .map(|(i, pair)| (i as u64 + 1, pair[1].as_str(), pair[0].as_str()))
        .collect();
    client
        .reorg_rollback_transaction(&[], NETWORK, 1, blocks.len() as u64, &blocks, &[])
        .await
        .unwrap();
    let inserts: i64 =
        client.query_one("SELECT count(*) FROM hash_inserts", &[]).await.unwrap().get(0);
    assert_eq!(inserts, 1);
    let stored = client.query(
        "SELECT block_number, block_hash, parent_hash FROM rindexer_internal.reorg_block_hashes \
         WHERE network = $1 ORDER BY block_number",
        &[&NETWORK],
    ).await.unwrap();
    assert_eq!(stored.len(), blocks.len());
    for (row, (number, hash, parent)) in stored.iter().zip(blocks) {
        assert_eq!(row.get::<_, i64>(0), number as i64);
        assert_eq!(row.get::<_, &str>(1), hash);
        assert_eq!(row.get::<_, &str>(2), parent);
    }
}

#[tokio::test]
async fn cursor_update_binds_before_the_first_sync_when_supported() {
    use bb8_postgres::PostgresConnectionManager;
    use openssl::ssl::{SslConnector, SslMethod};
    use postgres_openssl::MakeTlsConnector;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    let (pg, direct) = setup().await;
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    // Probe the linked driver independently of the cursor code. On 0.7.17+
    // the inherent method wins and SELECT returns one row; older versions
    // resolve to this sentinel and prepare the cursor UPDATE separately.
    #[allow(dead_code)]
    trait BeforeExecuteTyped {
        async fn execute_typed(&self, _: &str, _: &[()]) -> Result<u64, tokio_postgres::Error> {
            Ok(0)
        }
    }
    impl BeforeExecuteTyped for tokio_postgres::Transaction<'_> {}

    let mut connection = direct.raw_connection().await.unwrap();
    let transaction = connection.transaction().await.unwrap();
    let expect_bind = transaction.execute_typed("SELECT 1", &[]).await.unwrap() == 1;
    transaction.rollback().await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let (tx, mut updates) = tokio::sync::mpsc::unbounded_channel();
    let proxy = tokio::spawn(async move {
        let (mut frontend, _) = listener.accept().await.unwrap();
        let mut backend = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        backend.set_nodelay(true).unwrap();
        let (mut requests, mut replies) = frontend.split();
        let (mut responses, mut forward) = backend.split();
        // Only the startup packet lacks a tag. Inspect frontend frames, not TCP reads.
        let inspect = async {
            let mut tag = None;
            let mut update = false;
            let mut bound = false;
            loop {
                let len = requests.read_u32().await.unwrap();
                let mut body = vec![0; len as usize - 4];
                requests.read_exact(&mut body).await.unwrap();
                if let Some(tag) = tag {
                    match tag {
                        b'P' => {
                            let sql = body.split(|b| *b == 0).nth(1).unwrap();
                            update = sql.starts_with(b"UPDATE rindexer_internal.");
                            bound = false;
                        }
                        b'B' => bound = true,
                        b'S' if update => {
                            tx.send(bound).unwrap();
                            update = false;
                        }
                        _ => {}
                    }
                    forward.write_u8(tag).await.unwrap();
                }
                forward.write_u32(len).await.unwrap();
                forward.write_all(&body).await.unwrap();
                tag = Some(requests.read_u8().await.unwrap());
            }
        };
        tokio::select! {
            _ = inspect => (),
            _ = tokio::io::copy(&mut responses, &mut replies) => (),
        }
    });

    let config =
        format!("postgresql://postgres:postgres@127.0.0.1:{proxy_port}/postgres?sslmode=disable")
            .parse()
            .unwrap();
    let tls = MakeTlsConnector::new(SslConnector::builder(SslMethod::tls()).unwrap().build());
    let pool = bb8::Pool::builder()
        .max_size(1)
        .build(PostgresConnectionManager::new(config, tls))
        .await
        .unwrap();
    let client = PostgresClient::from_connection(pool).await.unwrap();
    let columns = ["value".to_string()];
    for block in [100, 50] {
        client
            .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(1), &cursor(block))
            .await
            .unwrap();
        assert_eq!(updates.try_recv().unwrap(), expect_bind, "Bind before cursor Sync");
    }
    let missing = BulkCursorUpdate { network: "base".into(), ..cursor(200) };
    let err = client
        .insert_bulk_with_cursor(EVENT_TABLE, &columns, &rows(1), &missing)
        .await
        .unwrap_err();
    assert!(err.contains("seeded row missing"));
    assert_eq!(updates.try_recv().unwrap(), expect_bind);
    assert_eq!(cursor_block(&client).await, 100);
    assert_eq!(event_count(&client).await, 2);
    proxy.abort();
}
