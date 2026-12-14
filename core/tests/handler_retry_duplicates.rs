#![cfg(feature = "postgres")]
//! Issue #220: a Rust-project event handler that fails after its first write is
//! retried by `EventCallbackRegistry::trigger_event` with the whole batch, so
//! the writes that already landed before the failure are written again.
//!
//! `PostgresClient::transaction` lets a handler make its writes atomic, so a
//! retry starts clean. The second table rejects its first INSERT once (a
//! statement trigger counted by a sequence, which is not rolled back), so the
//! retry loop runs the handler a second time.
//!
//! Requires Docker (testcontainers). Mutates process-global state
//! (`DATABASE_URL`) — safe under `cargo nextest` (process per test), which is
//! what CI runs.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use alloy::{
    primitives::{Address, B256, U256, U64},
    rpc::types::Log,
};
use rindexer::{
    event::{
        callback_registry::{
            EventCallbackRegistry, EventCallbackRegistryInformation, EventCallbackType,
            EventResult, LogFoundInRequest, TxInformation,
        },
        contract_setup::ContractInformation,
    },
    AsyncCsvAppender, EthereumSqlTypeWrapper, FutureExt, PostgresClient, StringOrArray,
};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::time::timeout;

const EVENT_ID: &str = "issue-220-event";

async fn setup() -> (testcontainers::ContainerAsync<Postgres>, Arc<PostgresClient>) {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let pg_container = Postgres::default().start().await.expect("failed to start postgres");
    let pg_port = pg_container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{pg_port}/postgres"),
    );

    let client = PostgresClient::new().await.expect("failed to build postgres client");
    client
        .batch_execute(
            r#"CREATE TABLE transfers ("value" NUMERIC NOT NULL);
               CREATE TABLE balances ("value" NUMERIC NOT NULL);
               CREATE SEQUENCE balances_insert_attempts;
               CREATE FUNCTION fail_first_balances_insert() RETURNS trigger
               LANGUAGE plpgsql AS $$
               BEGIN
                   IF nextval('balances_insert_attempts') = 1 THEN
                       RAISE EXCEPTION 'injected transient failure on balances';
                   END IF;
                   RETURN NULL;
               END $$;
               CREATE TRIGGER fail_first_balances_insert BEFORE INSERT ON balances
                   FOR EACH STATEMENT EXECUTE FUNCTION fail_first_balances_insert();"#,
        )
        .await
        .expect("failed to create test tables");

    (pg_container, Arc::new(client))
}

/// Empties both tables and re-arms the one-shot failure on `balances`.
async fn reset(client: &PostgresClient) {
    client
        .batch_execute(
            "TRUNCATE transfers, balances; ALTER SEQUENCE balances_insert_attempts RESTART;",
        )
        .await
        .expect("failed to reset test tables");
}

async fn count(client: &PostgresClient, table: &str) -> i64 {
    client
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .await
        .expect("failed to count rows")
        .get(0)
}

fn events(n: u64) -> Vec<EventResult> {
    (1..=n)
        .map(|block| EventResult {
            log: Log::default(),
            decoded_data: Arc::new(()),
            tx_information: TxInformation {
                chain_id: 1,
                network: "ethereum".to_string(),
                address: Address::ZERO,
                block_hash: B256::ZERO,
                block_number: block,
                block_timestamp: None,
                transaction_hash: B256::ZERO,
                log_index: U256::ZERO,
                transaction_index: 0,
            },
            found_in_request: LogFoundInRequest {
                from_block: U64::from(1),
                to_block: U64::from(n),
            },
        })
        .collect()
}

fn rows(results: &[EventResult]) -> Vec<Vec<EthereumSqlTypeWrapper>> {
    results
        .iter()
        .map(|r| vec![EthereumSqlTypeWrapper::U64(r.tx_information.block_number)])
        .collect()
}

fn registry(callback: EventCallbackType) -> EventCallbackRegistry {
    let mut registry = EventCallbackRegistry::new();
    registry.register_event(EventCallbackRegistryInformation {
        id: EVENT_ID.to_string(),
        indexer_name: "issue_220".to_string(),
        topic_id: B256::ZERO,
        event_name: "Transfer".to_string(),
        index_event_in_order: false,
        contract: ContractInformation {
            name: "Token".to_string(),
            details: vec![],
            abi: StringOrArray::Single(String::new()),
            reorg_safe_distance: None,
        },
        callback,
        tables: Arc::new(vec![]),
        reorg_sender: None,
        streams_clients: Arc::new(None),
        providers: Arc::new(HashMap::new()),
        constants: Arc::new(HashMap::new()),
        multicall_addresses: Arc::new(HashMap::new()),
    });
    registry
}

/// Runs one batch through the real retry loop and returns how many times the
/// handler was called.
async fn trigger(registry: &EventCallbackRegistry, calls: &AtomicUsize, n: u64) -> usize {
    timeout(Duration::from_secs(30), registry.trigger_event(&EVENT_ID.to_string(), events(n)))
        .await
        .expect("the retry loop should finish once the injected failure has passed")
        .expect("the batch should succeed on retry");
    calls.load(Ordering::SeqCst)
}

/// Two Postgres writes per batch, like a handler that fills an event table and
/// a derived table. The second write fails once; with both writes in one
/// `transaction`, the failed attempt leaves nothing behind for the retry to
/// duplicate.
#[tokio::test]
async fn retried_handler_in_a_transaction_does_not_duplicate_its_first_insert() {
    let (_pg, db) = setup().await;
    let calls = Arc::new(AtomicUsize::new(0));

    let handler_db = Arc::clone(&db);
    let handler_calls = Arc::clone(&calls);
    let registry = registry(Arc::new(move |results: Vec<EventResult>| {
        let db = Arc::clone(&handler_db);
        let calls = Arc::clone(&handler_calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            let columns = vec!["value".to_string()];
            let rows = rows(&results);
            db.transaction(async |tx| {
                tx.insert_bulk("transfers", &columns, &rows).await?;
                tx.insert_bulk("balances", &columns, &rows).await?;
                Ok(())
            })
            .await
        }
        .boxed()
    }));

    // 5 rows: multi-row INSERT path; 150 rows: binary COPY path.
    for n in [5_u64, 150] {
        reset(&db).await;
        calls.store(0, Ordering::SeqCst);

        let handler_calls = trigger(&registry, &calls, n).await;

        assert_eq!(handler_calls, 2, "the injected failure should cause exactly one retry");
        assert_eq!(count(&db, "balances").await, n as i64);
        assert_eq!(
            count(&db, "transfers").await,
            n as i64,
            "{n}-row batch: the retry re-inserted the rows the failed attempt had already written"
        );
    }
}

/// The write step rindexer generates when CSV and Postgres are both enabled
/// (`generate_bulk_write_code`): the Postgres insert, then the CSV append,
/// inside one transaction. Whichever of the two fails once, the retry leaves
/// the batch in each sink exactly once:
/// - `balances` rejects its first insert: an append before the insert would
///   reach the CSV file on both attempts.
/// - the CSV directory is missing on the first attempt: an insert committed
///   outside the transaction would reach `transfers` on both attempts.
#[tokio::test]
async fn generated_csv_and_postgres_handler_does_not_duplicate_on_retry() {
    let (_pg, db) = setup().await;
    let n = 5;

    for (table, csv_dir_on_first_attempt) in [("balances", true), ("transfers", false)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let root = tempfile::tempdir().expect("failed to create temp dir");
        let csv_dir = root.path().join("csv");
        if csv_dir_on_first_attempt {
            std::fs::create_dir(&csv_dir).expect("failed to create csv dir");
        }
        let csv_path = csv_dir.join("rows.csv");
        let csv = Arc::new(AsyncCsvAppender::new(csv_path.to_str().expect("utf-8 temp path")));

        let handler_db = Arc::clone(&db);
        let handler_csv = Arc::clone(&csv);
        let handler_calls = Arc::clone(&calls);
        let handler_csv_dir = csv_dir.clone();
        let registry = registry(Arc::new(move |results: Vec<EventResult>| {
            let db = Arc::clone(&handler_db);
            let csv = Arc::clone(&handler_csv);
            let calls = Arc::clone(&handler_calls);
            let csv_dir = handler_csv_dir.clone();
            async move {
                if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                    std::fs::create_dir_all(&csv_dir).expect("failed to create csv dir");
                }
                let postgres_bulk_data = rows(&results);
                let csv_bulk_data: Vec<Vec<String>> = results
                    .iter()
                    .map(|r| vec![r.tx_information.block_number.to_string()])
                    .collect();
                let columns = ["value".to_string()];
                db.transaction(async |tx| {
                    tx.insert_bulk(table, &columns, &postgres_bulk_data).await?;
                    if !csv_bulk_data.is_empty() {
                        csv.append_bulk(csv_bulk_data).await.map_err(|e| e.to_string())?;
                    }
                    Ok(())
                })
                .await
            }
            .boxed()
        }));

        reset(&db).await;
        let handler_calls = trigger(&registry, &calls, n).await;

        assert_eq!(
            handler_calls, 2,
            "{table}: the injected failure should cause exactly one retry"
        );
        assert_eq!(
            count(&db, table).await,
            n as i64,
            "{table}: the retry inserted the batch into Postgres a second time"
        );
        let csv_lines =
            std::fs::read_to_string(&csv_path).expect("failed to read csv").lines().count();
        assert_eq!(csv_lines, n as usize, "{table}: the retry appended the batch to the CSV again");
    }
}

#[tokio::test]
async fn transaction_commits_on_ok_and_rolls_back_on_closure_error() {
    let (_pg, db) = setup().await;
    let columns = vec!["value".to_string()];
    let rows = rows(&events(5));

    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &rows).await?;
            Err::<(), _>("handler failed after its insert".to_string())
        })
        .await;
    assert_eq!(result, Err("handler failed after its insert".to_string()));
    assert_eq!(count(&db, "transfers").await, 0, "a closure error must roll back its writes");

    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &[]).await?;
            tx.insert_bulk("transfers", &columns, &rows).await?;
            let inserted = tx
                .execute("INSERT INTO transfers VALUES ($1)", &[&EthereumSqlTypeWrapper::U64(6)])
                .await?;
            assert_eq!(inserted, 1);
            // reads inside the transaction see its own uncommitted rows
            let seen: i64 = tx.query("SELECT count(*) FROM transfers", &[]).await?[0].get(0);
            Ok(seen)
        })
        .await;
    assert_eq!(result, Ok(6), "the closure's value should be returned after commit");
    assert_eq!(count(&db, "transfers").await, 6);
}

/// A constraint checked at COMMIT fails the commit itself: the batch must come
/// back as an error (and be retried), not as success with nothing stored.
#[tokio::test]
async fn failed_commit_is_returned_as_an_error() {
    let (_pg, db) = setup().await;
    db.batch_execute(
        "CREATE TABLE parents (id INT PRIMARY KEY);
         CREATE TABLE children (parent_id INT REFERENCES parents (id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .await
    .expect("failed to create deferred-constraint tables");

    let result = db
        .transaction(async |tx| {
            // the deferred constraint lets the INSERT itself succeed
            assert_eq!(tx.execute("INSERT INTO children VALUES (1)", &[]).await, Ok(1));
            Ok(())
        })
        .await;
    let error = result.expect_err("a COMMIT that fails must not be reported as success");
    assert!(error.contains("23503"), "expected the foreign-key SQLSTATE, got: {error}");
    assert_eq!(count(&db, "children").await, 0);
}

/// After a failed statement Postgres refuses the rest of the transaction and
/// answers COMMIT with a silent ROLLBACK. A closure that ignores the error, or
/// drops a statement before it finishes, and returns `Ok` must still get an
/// `Err`, so the batch is retried, not lost.
#[tokio::test]
async fn ignored_or_unfinished_statement_is_not_reported_as_success() {
    let (_pg, db) = setup().await;
    let columns = vec!["value".to_string()];
    let rows = rows(&events(5));

    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &rows).await?;
            let _ = tx.insert_bulk("balances", &columns, &rows).await;
            Ok(())
        })
        .await;
    let error = result.expect_err("an ignored insert_bulk error was reported as success");
    assert!(
        error.contains("injected transient failure on balances"),
        "the error should carry the ignored statement's cause, got: {error}"
    );
    assert_eq!(count(&db, "transfers").await, 0);

    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &rows).await?;
            let _ = tx.execute("INSERT INTO missing_table VALUES (1)", &[]).await;
            Ok(())
        })
        .await;
    assert!(result.is_err(), "an ignored execute error was reported as success");
    assert_eq!(count(&db, "transfers").await, 0);

    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &rows).await?;
            let _ = tx.query("SELECT * FROM missing_table", &[]).await;
            Ok(())
        })
        .await;
    assert!(result.is_err(), "an ignored query error was reported as success");
    assert_eq!(count(&db, "transfers").await, 0);

    // A statement abandoned mid-flight (here by a timeout) may still fail on
    // the server after the closure has returned.
    let result = db
        .transaction(async |tx| {
            tx.insert_bulk("transfers", &columns, &rows).await?;
            let slow_failure = tx.execute(
                "DO $$ BEGIN PERFORM pg_sleep(1); RAISE EXCEPTION 'late failure'; END $$",
                &[],
            );
            let outcome = timeout(Duration::from_millis(100), slow_failure).await;
            assert!(outcome.is_err(), "the statement should still be running at the timeout");
            Ok(())
        })
        .await;
    let error = result.expect_err("a statement dropped before it finished was reported as success");
    assert!(error.contains("did not finish"), "unexpected error: {error}");
    assert_eq!(count(&db, "transfers").await, 0);
}
