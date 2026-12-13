#![cfg(feature = "postgres")]
//! `PostgresClient::is_ready` — the probe `rindexer start` uses to wait for the
//! docker-compose Postgres container (#230).
//!
//! The SQLSTATE and silent-server cases use an in-process fake server; the rest requires Docker
//! (testcontainers). Mutates process-global `DATABASE_URL` —
//! safe under `cargo nextest` (process per test), which is what CI runs.

use std::time::Duration;

use rindexer::PostgresClient;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn rejecting_server(sqlstate: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                loop {
                    let len = socket.read_i32().await? as usize;
                    let mut body = vec![0; len - 4];
                    socket.read_exact(&mut body).await?;
                    if body[..4] != 80877103i32.to_be_bytes() {
                        break;
                    }
                    socket.write_all(b"N").await?;
                }
                let fields = format!("SFATAL\0C{sqlstate}\0Mrejected by test server\0\0");
                let mut msg = vec![b'E'];
                msg.extend((fields.len() as i32 + 4).to_be_bytes());
                msg.extend(fields.as_bytes());
                socket.write_all(&msg).await
            });
        }
    });
    format!("postgresql://postgres:postgres@{addr}/postgres")
}

#[tokio::test]
async fn is_ready_once_postgres_accepts_queries() {
    let pg = Postgres::default().start().await.expect("failed to start postgres");
    let port = pg.get_host_port_ipv4(5432).await.expect("failed to get postgres port");
    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres"),
    );

    assert!(PostgresClient::is_ready().await);

    std::env::set_var(
        "DATABASE_URL",
        format!("postgresql://postgres:wrong-password@127.0.0.1:{port}/postgres"),
    );
    assert!(PostgresClient::is_ready().await);
}

#[tokio::test]
async fn starting_up_is_not_ready_but_login_rejection_is() {
    std::env::set_var("DATABASE_URL", rejecting_server("57P03").await);
    assert!(!PostgresClient::is_ready().await);

    std::env::set_var("DATABASE_URL", rejecting_server("28P01").await);
    assert!(PostgresClient::is_ready().await);
}

// Paused clock: the probe's timers fire deterministically, so this pins the 3s cap exactly
// without depending on how fast the machine is.
#[tokio::test(start_paused = true)]
async fn a_server_that_never_answers_is_not_ready_after_three_seconds() {
    // Accepts connections and never replies, like a half-open or stalled server.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    std::env::set_var("DATABASE_URL", format!("postgresql://postgres:postgres@{addr}/postgres"));

    let started = tokio::time::Instant::now();
    assert!(!PostgresClient::is_ready().await);
    // Capped at 3s like `pg_isready`, not `new()`'s 5s connect timeout.
    assert_eq!(started.elapsed(), Duration::from_secs(3));
}
