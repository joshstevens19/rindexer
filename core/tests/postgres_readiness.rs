#![cfg(feature = "postgres")]
//! `PostgresClient::is_ready` — the probe `rindexer start` uses to wait for the
//! docker-compose Postgres container (#230).
//!
//! Requires Docker (testcontainers). Mutates process-global `DATABASE_URL` —
//! safe under `cargo nextest` (process per test), which is what CI runs.

use rindexer::PostgresClient;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

#[tokio::test]
async fn is_ready_once_postgres_accepts_queries() {
    let pg = Postgres::default().start().await.expect("failed to start postgres");
    let port = pg.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres"),
    );

    assert!(PostgresClient::is_ready().await);

    // Up but refusing these credentials: ready, so startup reports the auth error instead of waiting.
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:wrong-password@127.0.0.1:{port}/postgres"),
    );
    assert!(PostgresClient::is_ready().await);
}
