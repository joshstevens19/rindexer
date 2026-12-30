#![cfg(all(feature = "postgres", feature = "clickhouse"))]
//! The schema check of `rindexer start` must find nothing to change in the tables that rindexer
//! created from the same manifest, and must still report a key that did change.
//!
//! Requires Docker. Run via nextest so each test gets its own process:
//!   cargo nextest run -p rindexer --test schema_sync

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
  - name: polygon
    chain_id: 137
    rpc: http://localhost:8545
storage:
  DATABASE:
    enabled: true
contracts:
  - name: Exchange
    details:
      - network: polygon
        address: "0x0000000000000000000000000000000000000001"
    abi: exchange_v1_minimal.json
    tables:
      - name: fills
        columns:
          - { name: fee, type: uint256 }
        events:
          - event: OrderFilled
            operations:
              - type: insert
                set:
                  - { column: fee, action: set, value: $fee }
      - name: last_fees
        columns:
          - { name: maker, type: address }
          - { name: taker, type: address }
          - { name: asset, type: uint256 }
          - { name: fee, type: uint256 }
        events:
          - event: OrderFilled
            operations:
              - type: upsert
                where: { maker: $maker, taker: $taker, asset: $makerAssetId }
                set:
                  - { column: fee, action: set, value: $fee }
"#;

/// Reads the manifest again. Its `where` columns can have another order every time.
fn manifest(database: &str) -> Manifest {
    let yaml = MANIFEST.replace("DATABASE", database);
    serde_yaml::from_str(&yaml).expect("the manifest must parse")
}

/// The same manifest with one `where` column less in `last_fees`.
fn manifest_with_another_key(database: &str) -> Manifest {
    let yaml = MANIFEST.replace("DATABASE", database).replace(", asset: $makerAssetId", "");
    serde_yaml::from_str(&yaml).expect("the manifest must parse")
}

fn project_path() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures"))
}

#[tokio::test]
async fn postgres_reports_only_real_key_changes() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let container = Postgres::default().start().await.expect("failed to start postgres");
    let port = container.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres"),
    );

    let project = manifest("postgres");
    let client = setup_postgres(project_path(), &project).await.expect("setup failed");
    for _ in 0..10 {
        let changes = detect_schema_changes(&client, &manifest("postgres")).await;
        let changes = changes.expect("check failed");
        assert!(changes.is_empty(), "{changes:?}");
    }

    let changes = detect_schema_changes(&client, &manifest_with_another_key("postgres")).await;
    let changes = changes.expect("check failed");
    assert!(matches!(changes.as_slice(), [SchemaChange::ChangePrimaryKey { .. }]), "{changes:?}");
}

#[tokio::test]
async fn clickhouse_reports_only_real_key_changes() {
    let container = ClickHouse::default().start().await.expect("failed to start clickhouse");
    let port = container.get_host_port_ipv4(8123).await.expect("failed to get clickhouse port");
    std::env::set_var("CLICKHOUSE_URL", format!("http://127.0.0.1:{port}"));
    std::env::set_var("CLICKHOUSE_USER", "default");
    std::env::set_var("CLICKHOUSE_PASSWORD", "");
    std::env::set_var("CLICKHOUSE_DB", "default");

    let project = manifest("clickhouse");
    let client = setup_clickhouse(project_path(), &project).await.expect("setup failed");
    for _ in 0..10 {
        let changes = detect_clickhouse_schema_changes(&client, &manifest("clickhouse")).await;
        let changes = changes.expect("check failed");
        assert!(changes.is_empty(), "{changes:?}");
    }

    let project = manifest_with_another_key("clickhouse");
    let changes = detect_clickhouse_schema_changes(&client, &project).await;
    let changes = changes.expect("check failed");
    assert!(
        matches!(changes.as_slice(), [ClickhouseSchemaChange::ChangeOrderBy { .. }]),
        "{changes:?}"
    );
}
