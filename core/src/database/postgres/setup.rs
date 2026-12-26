use std::path::Path;

use tracing::{debug, info};

use crate::database::generate::{
    drop_tables_for_indexer_sql, generate_tables_for_indexer_sql,
    generate_tables_for_indexer_sql_with_binary, GenerateTablesForIndexerSqlError,
};
use crate::database::postgres::migrations::execute_migrations_for_indexer_sql;
use crate::{
    database::postgres::client::{PostgresClient, PostgresConnectionError, PostgresError},
    manifest::core::Manifest,
};

#[derive(thiserror::Error, Debug)]
pub enum SetupPostgresError {
    #[error("{0}")]
    PostgresConnection(#[from] PostgresConnectionError),

    #[error("{0}")]
    PostgresError(#[from] PostgresError),

    #[error("Error creating tables for indexer: {0}")]
    GeneratingTables(#[from] GenerateTablesForIndexerSqlError),
}

pub async fn setup_postgres(
    project_path: &Path,
    manifest: &Manifest,
) -> Result<PostgresClient, SetupPostgresError> {
    info!("Setting up postgres");

    let client = PostgresClient::new().await?;
    let disable_event_tables = manifest.storage.postgres_disable_create_tables();

    if manifest.storage.postgres_drop_each_run() {
        info!(
            "`drop_each_run` enabled so dropping all data for {} before starting",
            &manifest.name
        );
        let sql = drop_tables_for_indexer_sql(project_path, &manifest.to_indexer());
        client.batch_execute(sql.as_str()).await?;
        info!("Dropped all data for {}", manifest.name);
    }

    if disable_event_tables {
        info!("Creating internal rindexer tables for {}", manifest.name);
    } else {
        info!("Creating tables for {}", manifest.name);
    }

    let indexer = manifest.to_indexer();
    let sql = if manifest.storage.postgres_binary_storage() {
        generate_tables_for_indexer_sql_with_binary(
            project_path,
            &indexer,
            disable_event_tables,
            true,
        )?
    } else {
        generate_tables_for_indexer_sql(project_path, &indexer, disable_event_tables)?
    };

    debug!("{}", sql);
    if let Err(e) = client.batch_execute(sql.as_str()).await {
        tracing::error!("Failed to execute SQL:\n{}", sql);
        tracing::error!("Error: {:?}", e);
        return Err(e.into());
    }

    if disable_event_tables {
        info!("Created tables for {}", manifest.name);
    } else {
        info!("Created internal rindexer tables for {}", manifest.name);
    }

    let version_applied = execute_migrations_for_indexer_sql(
        &client,
        project_path,
        &manifest.to_indexer(),
        disable_event_tables,
    )
    .await?;

    for version in version_applied {
        info!("Applied migration V{} for {}", version.as_u32(), manifest.name);
    }

    Ok(client)
}
