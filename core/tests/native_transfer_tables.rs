#![cfg(all(feature = "postgres", feature = "clickhouse"))]
//! rindexer must create every table that native transfers write to, and check the schema of
//! `native_transfers.tables` like the one of a contract's tables.
//!
//! Requires Docker. Run via nextest so each test gets its own process:
//!   cargo nextest run -p rindexer --test native_transfer_tables

use std::path::Path;

use rindexer::{
    detect_clickhouse_schema_changes, detect_schema_changes, manifest::core::Manifest,
    setup_clickhouse, setup_postgres, ClickhouseSchemaChange, SchemaChange,
};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::{clickhouse::ClickHouse, postgres::Postgres};

const MANIFEST: &str = r#"
name: demo
project_type: no-code
networks:
  - name: ethereum
    chain_id: 1
    rpc: http://localhost:8545
storage:
  DATABASE:
    enabled: true
native_transfers:
  networks:
    - network: ethereum
  tables:
    - name: received
      columns:
        - { name: holder, type: address }
        - { name: amount, type: uint256 }
      events:
        - event: NativeTransfer
          operations:
            - type: upsert
              where: { holder: $to }
              set:
                - { column: amount, action: add, value: $value }
contracts: []
"#;

fn manifest(database: &str) -> Manifest {
    let yaml = MANIFEST.replace("DATABASE", database);
    serde_yaml::from_str(&yaml).expect("the manifest must parse")
}

/// The same manifest with the column `last_amount` added to `received`.
fn manifest_with_a_new_column(database: &str) -> Manifest {
    let two_columns = "name: amount, type: uint256 }\n        - { name: last_amount,";
    let yaml = MANIFEST.replace("DATABASE", database).replace("name: amount,", two_columns);
    serde_yaml::from_str(&yaml).expect("the manifest must parse")
}

#[tokio::test]
async fn postgres_has_the_tables_of_native_transfers() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let container = Postgres::default().start().await.expect("failed to start postgres");
    let port = container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres"),
    );

    let project = manifest("postgres");
    let client = setup_postgres(Path::new("."), &project).await.expect("setup failed");
    for table in ["demo_evm_traces.native_transfer", "demo_evm_traces.received"] {
        let rows = client.query(&format!("SELECT * FROM {table}"), &[]).await;
        assert!(rows.expect("the table must exist").is_empty());
    }

    let changes = detect_schema_changes(&client, &manifest_with_a_new_column("postgres")).await;
    let changes = changes.expect("check failed");
    assert!(
        matches!(changes.as_slice(), [SchemaChange::AddColumn { column_name, .. }] if column_name == "last_amount"),
        "{changes:?}"
    );
}

#[tokio::test]
async fn clickhouse_has_the_tables_of_native_transfers() {
    let container = ClickHouse::default().start().await.expect("failed to start clickhouse");
    let port = container.get_host_port_ipv4(8123).await.expect("failed to get clickhouse port");
    std::env::set_var("CLICKHOUSE_URL", format!("http://127.0.0.1:{port}"));
    std::env::set_var("CLICKHOUSE_USER", "default");
    std::env::set_var("CLICKHOUSE_PASSWORD", "");
    std::env::set_var("CLICKHOUSE_DB", "default");

    let project = manifest("clickhouse");
    let client = setup_clickhouse(Path::new("."), &project).await.expect("setup failed");
    for table in [
        "demo_evm_traces.native_transfer",
        "demo_evm_traces.received",
        "rindexer_internal.demo_evm_traces_native_transfer",
    ] {
        client.execute(&format!("SELECT * FROM {table}")).await.expect("the table must exist");
    }

    let project = manifest_with_a_new_column("clickhouse");
    let changes = detect_clickhouse_schema_changes(&client, &project).await;
    let changes = changes.expect("check failed");
    assert!(
        matches!(changes.as_slice(), [ClickhouseSchemaChange::AddColumn { column_name, .. }] if column_name == "last_amount"),
        "{changes:?}"
    );
}
