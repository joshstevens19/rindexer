#![cfg(feature = "postgres")]
//! 64-bit integers go into NUMERIC columns in event tables and into BIGINT columns in others.
//! `insert_bulk` has to write both, with an INSERT up to 100 rows and a binary COPY above.
//!
//! Requires Docker:
//!   cargo test -p rindexer --test postgres_int64_columns

use rindexer::{EthereumSqlTypeWrapper, PostgresClient};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

#[tokio::test]
async fn int64_values_roundtrip_through_numeric_and_bigint_columns() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let pg_container = Postgres::default().start().await.expect("failed to start postgres");
    let pg_port = pg_container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{pg_port}/postgres"),
    );
    let client = PostgresClient::new().await.expect("failed to build postgres client");

    let columns = ["small", "large", "negative", "ints", "uints"].map(String::from);
    let row = vec![
        EthereumSqlTypeWrapper::I64(5),
        EthereumSqlTypeWrapper::I64(65_536),
        EthereumSqlTypeWrapper::I64(-5),
        EthereumSqlTypeWrapper::VecI64(vec![-5, 65_536]),
        EthereumSqlTypeWrapper::VecU64(vec![5, 65_536]),
    ];

    for column_type in ["NUMERIC", "BIGINT"] {
        for row_count in [100, 101] {
            let case = format!("{row_count} rows into {column_type} columns");
            client
                .batch_execute(&format!(
                    "DROP TABLE IF EXISTS numbers;
                     CREATE TABLE numbers (
                         small {column_type}, large {column_type}, negative {column_type},
                         ints {column_type}[], uints {column_type}[]
                     );"
                ))
                .await
                .expect("failed to create test table");

            let rows = vec![row.clone(); row_count];
            client
                .insert_bulk("numbers", &columns, &rows)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            client
                .transaction(async |tx| tx.insert_bulk("numbers", &columns, &rows).await)
                .await
                .unwrap_or_else(|error| panic!("{case}, in a transaction: {error}"));

            let stored: Vec<(String, i64)> = client
                .query(
                    "SELECT concat_ws(' ', small, large, negative, ints, uints), count(*)
                     FROM numbers GROUP BY 1",
                    &[],
                )
                .await
                .expect("failed to read the rows back")
                .iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect();
            let expected = "5 65536 -5 {-5,65536} {5,65536}".to_string();
            assert_eq!(stored, [(expected, 2 * row_count as i64)], "{case}");
        }
    }
}
