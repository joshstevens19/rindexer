use std::{env, path::PathBuf, process::Command, thread, time::Duration};

use colored::Colorize;
use rindexer::{
    apply_clickhouse_schema_change, apply_schema_change, detect_clickhouse_schema_changes,
    detect_schema_changes,
    manifest::{
        core::ProjectType,
        yaml::{read_manifest, YAML_CONFIG_NAME},
    },
    provider::validate_manifest_network_rpc_urls,
    resolve_table_column_types, rindexer_error, rindexer_info, setup_info_logger,
    start_rindexer_no_code, ClickhouseClient, ClickhouseSchemaChange, GraphqlOverrideSettings,
    IndexerNoCodeDetails, PostgresClient, SchemaChange, StartNoCodeDetails,
};

use crate::{
    cli_interface::StartSubcommands,
    console::{print_error_message, print_warn_message, prompt_yes_no},
    rindexer_yaml::validate_rindexer_yaml_exist,
};

async fn check_postgres_connection(max_retries: u32) -> Result<(), String> {
    let mut retries = 0;

    while retries < max_retries {
        if PostgresClient::is_ready().await {
            return Ok(());
        }

        retries += 1;
        tokio::time::sleep(Duration::from_millis(500)).await;
        rindexer_info!(
            "Waiting for Postgres to become available this may take a few attempts... attempt: {}",
            retries
        );
    }

    // `is_ready` polls silently, so it can't say why postgres never answered (e.g. a
    // `DATABASE_URL` without its password). One last logged attempt shows the real cause.
    if PostgresClient::new().await.is_ok() {
        return Ok(());
    }

    Err("Postgres did not become available within the given retries.".into())
}

async fn check_docker_compose_status(
    project_path: &PathBuf,
    max_retries: u32,
) -> Result<(), String> {
    let mut retries = 0;

    while retries < max_retries {
        let ps_status = Command::new("docker")
            .args(["compose", "ps"])
            .current_dir(project_path)
            .output()
            .map_err(|e| {
                let error = format!("Failed to check docker compose status: {e}");
                print_error_message(&error);
                error
            })?;

        if ps_status.status.success() {
            let output = String::from_utf8_lossy(&ps_status.stdout);
            if !output.contains("Exit") && output.contains("Up") {
                rindexer_info!("All containers are up and running.");

                return if env::var("DATABASE_URL").is_ok() {
                    check_postgres_connection(max_retries).await.map_err(|e| {
                        let error = format!("Failed to connect to PostgresSQL: {e}");
                        rindexer_error!(error);
                        error
                    })
                } else {
                    let error = "DATABASE_URL not set.".to_string();
                    rindexer_error!(error);
                    Err(error)
                };
            }
        } else {
            let error = format!("docker compose ps exited with status: {}", ps_status.status);
            rindexer_error!(error);
        }

        retries += 1;
        tokio::time::sleep(Duration::from_millis(200)).await;
        rindexer_info!("Waiting for docker compose containers to start...");
    }

    Err("Docker containers did not start successfully within the given retries.".into())
}

/// Handles schema synchronization for custom tables.
/// Returns Ok(true) if we should continue, Ok(false) if user cancelled.
async fn handle_schema_sync(
    client: &PostgresClient,
    manifest: &rindexer::manifest::core::Manifest,
    auto_yes: bool,
) -> Result<bool, String> {
    let changes = detect_schema_changes(client, manifest).await?;

    if changes.is_empty() {
        return Ok(true);
    }

    println!("\n{}", "[rindexer] Schema changes detected:".cyan().bold());

    for change in &changes {
        match change {
            SchemaChange::AddColumn {
                table_full_name,
                column_name,
                column_type,
                default_value,
            } => {
                // Auto-apply new columns
                let default_str = match default_value {
                    Some(v) => format!(" DEFAULT {}", v),
                    None => " DEFAULT NULL".to_string(),
                };
                println!(
                    "  {} Adding column '{}' ({}){} to table '{}'",
                    "✓".green(),
                    column_name.yellow(),
                    column_type,
                    default_str.cyan(),
                    table_full_name
                );

                if let Err(e) = apply_schema_change(client, change).await {
                    println!("    {} Failed to add column: {}", "✗".red(), e);
                    return Err(e);
                }
                println!("    {} Column added successfully", "→".green());
            }
            SchemaChange::RemoveColumn { table_full_name, column_name } => {
                println!(
                    "\n  {} Column '{}' exists in database but not in YAML for table '{}'",
                    "?".yellow(),
                    column_name.yellow(),
                    table_full_name
                );

                let should_delete = if auto_yes {
                    println!("    {} Auto-confirming deletion (--yes flag)", "→".cyan());
                    true
                } else {
                    prompt_yes_no(
                        "    Delete this column? This will permanently remove data",
                        false,
                    )
                };

                if should_delete {
                    if let Err(e) = apply_schema_change(client, change).await {
                        println!("    {} Failed to delete column: {}", "✗".red(), e);
                        print_warn_message(&format!("    Column kept. Error: {}", e));
                    } else {
                        println!("    {} Column deleted", "→".green());
                    }
                } else {
                    println!("    {} Column kept (rindexer will ignore it)", "→".cyan());
                }
            }
            SchemaChange::ChangePrimaryKey {
                table_full_name,
                current_pk_columns,
                new_pk_columns,
            } => {
                println!(
                    "\n  {} Primary key change detected for table '{}':",
                    "?".yellow(),
                    table_full_name
                );
                println!("    Current: ({})", current_pk_columns.join(", ").red());
                println!("    New:     ({})", new_pk_columns.join(", ").green());

                let should_change = if auto_yes {
                    println!("    {} Auto-confirming PK change (--yes flag)", "→".cyan());
                    true
                } else {
                    prompt_yes_no(
                        "    Change primary key? This may fail if data has duplicates",
                        false,
                    )
                };

                if should_change {
                    match apply_schema_change(client, change).await {
                        Ok(_) => {
                            println!("    {} Primary key updated successfully", "→".green());
                        }
                        Err(e) => {
                            println!("    {} Failed to change primary key: {}", "✗".red(), e);
                            print_error_message(
                                "    Hint: Existing data may have duplicate values for the new PK columns.",
                            );
                            print_error_message(
                                "    You may need to manually clean up data or adjust your schema.",
                            );
                            return Err(e);
                        }
                    }
                } else {
                    print_warn_message(
                        "    Primary key change skipped. Schema mismatch may cause issues.",
                    );
                }
            }
            SchemaChange::ColumnTypeChanged {
                table_full_name,
                column_name,
                current_type,
                new_type,
            } => {
                println!(
                    "\n  {} Column type change detected for '{}' in table '{}':",
                    "!".red().bold(),
                    column_name.yellow(),
                    table_full_name
                );
                println!("    Current: {}", current_type.red());
                println!("    New:     {}", new_type.green());
                print_warn_message(
                    "    Type changes require manual migration. Please backup your data and handle this manually.",
                );
            }
        }
    }

    println!();
    Ok(true)
}

/// Handles schema synchronization for custom tables in ClickHouse.
/// Returns Ok(true) if we should continue, Ok(false) if user cancelled.
async fn handle_clickhouse_schema_sync(
    client: &ClickhouseClient,
    manifest: &rindexer::manifest::core::Manifest,
    auto_yes: bool,
) -> Result<bool, String> {
    let changes = detect_clickhouse_schema_changes(client, manifest).await?;

    if changes.is_empty() {
        return Ok(true);
    }

    println!("\n{}", "[rindexer] ClickHouse schema changes detected:".cyan().bold());

    for change in &changes {
        match change {
            ClickhouseSchemaChange::AddColumn {
                table_full_name,
                column_name,
                column_type,
                default_value,
            } => {
                // Auto-apply new columns
                let default_str = match default_value {
                    Some(v) => format!(" DEFAULT {}", v),
                    None => String::new(),
                };
                println!(
                    "  {} Adding column '{}' ({}){} to table '{}'",
                    "✓".green(),
                    column_name.yellow(),
                    column_type,
                    default_str.cyan(),
                    table_full_name
                );

                if let Err(e) = apply_clickhouse_schema_change(client, change).await {
                    println!("    {} Failed to add column: {}", "✗".red(), e);
                    return Err(e);
                }
                println!("    {} Column added successfully", "→".green());
            }
            ClickhouseSchemaChange::RemoveColumn { table_full_name, column_name } => {
                println!(
                    "\n  {} Column '{}' exists in database but not in YAML for table '{}'",
                    "?".yellow(),
                    column_name.yellow(),
                    table_full_name
                );

                let should_delete = if auto_yes {
                    println!("    {} Auto-confirming deletion (--yes flag)", "→".cyan());
                    true
                } else {
                    prompt_yes_no(
                        "    Delete this column? This will permanently remove data",
                        false,
                    )
                };

                if should_delete {
                    if let Err(e) = apply_clickhouse_schema_change(client, change).await {
                        println!("    {} Failed to delete column: {}", "✗".red(), e);
                        print_warn_message(&format!("    Column kept. Error: {}", e));
                    } else {
                        println!("    {} Column deleted", "→".green());
                    }
                } else {
                    println!("    {} Column kept (rindexer will ignore it)", "→".cyan());
                }
            }
            ClickhouseSchemaChange::ChangeOrderBy {
                table_full_name,
                current_order_by,
                new_order_by,
            } => {
                println!(
                    "\n  {} ORDER BY change detected for table '{}':",
                    "?".yellow(),
                    table_full_name
                );
                println!("    Current: ({})", current_order_by.join(", ").red());
                println!("    New:     ({})", new_order_by.join(", ").green());

                let should_change = if auto_yes {
                    println!("    {} Auto-confirming ORDER BY change (--yes flag)", "→".cyan());
                    true
                } else {
                    prompt_yes_no(
                        "    Change ORDER BY? This may fail if data has duplicates",
                        false,
                    )
                };

                if should_change {
                    match apply_clickhouse_schema_change(client, change).await {
                        Ok(_) => {
                            println!("    {} ORDER BY updated successfully", "→".green());
                        }
                        Err(e) => {
                            println!("    {} Failed to change ORDER BY: {}", "✗".red(), e);
                            print_error_message(
                                "    Hint: Existing data may have duplicate values for the new ORDER BY columns.",
                            );
                            print_error_message(
                                "    You may need to manually clean up data or adjust your schema.",
                            );
                            return Err(e);
                        }
                    }
                } else {
                    print_warn_message(
                        "    ORDER BY change skipped. Schema mismatch may cause issues.",
                    );
                }
            }
            ClickhouseSchemaChange::ColumnTypeChanged {
                table_full_name,
                column_name,
                current_type,
                new_type,
            } => {
                println!(
                    "\n  {} Column type change detected for '{}' in table '{}':",
                    "!".red().bold(),
                    column_name.yellow(),
                    table_full_name
                );
                println!("    Current: {}", current_type.red());
                println!("    New:     {}", new_type.green());
                print_warn_message(
                    "    Type changes require manual migration. Please backup your data and handle this manually.",
                );
            }
        }
    }

    println!();
    Ok(true)
}

async fn start_docker_compose(project_path: &PathBuf) -> Result<(), String> {
    if !project_path.exists() {
        return Err(format!("Project path does not exist: {project_path:?}"));
    }

    let status = Command::new("docker")
        .args(["compose", "up", "-d"])
        .current_dir(project_path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(|e| {
            let error = format!("Docker command could not be executed make sure docker is running on the machine: {e}");
            print_error_message(&error);
            error
        })?;

    if !status.success() {
        let error = "Docker compose could not startup the postgres container, please make sure docker is running on the machine".to_string();
        rindexer_error!(error);
        return Err(error);
    }

    rindexer_info!("Docker starting up the postgres container..");

    check_docker_compose_status(project_path, 200).await
}

/// When `--watch` is enabled, the outer process acts as a restart loop.
/// The actual indexing runs in a child process that exits with code 75
/// when a config change requires a restart.
fn run_restart_loop() -> Result<(), Box<dyn std::error::Error>> {
    let exe = env::current_exe()?;
    let args: Vec<String> = env::args().skip(1).collect();

    loop {
        rindexer_info!("Hot-reload: starting rindexer process...");

        let status = Command::new(&exe)
            .args(&args)
            .env("_RINDEXER_RESTART_LOOP", "1")
            .status()
            .map_err(|e| format!("Failed to start rindexer process: {}", e))?;

        match status.code() {
            Some(code) if code == rindexer::RELOAD_EXIT_CODE => {
                rindexer_info!("Hot-reload: config change detected, restarting...");
                thread::sleep(Duration::from_millis(200));
                continue;
            }
            Some(0) => return Ok(()),
            Some(code) => {
                return Err(format!("rindexer exited with code {}", code).into());
            }
            None => {
                // Terminated by signal (e.g., SIGKILL)
                return Ok(());
            }
        }
    }
}

pub async fn start(
    project_path: PathBuf,
    command: &StartSubcommands,
    auto_yes: bool,
    watch: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // When --watch is enabled and we're the outer process, enter the restart loop.
    // The child process does the actual indexing and exits with code 75 on config change.
    if watch && env::var("_RINDEXER_RESTART_LOOP").is_err() {
        return run_restart_loop();
    }

    setup_info_logger();

    validate_rindexer_yaml_exist(&project_path);

    let mut manifest = read_manifest(&project_path.join(YAML_CONFIG_NAME)).map_err(|e| {
        print_error_message(&format!("Could not read the rindexer.yaml file: {e}"));
        e
    })?;

    if matches!(command, StartSubcommands::Indexer | StartSubcommands::All { .. }) {
        if let Err(e) = validate_manifest_network_rpc_urls(&manifest) {
            print_error_message(&format!("Error starting the server: {e}"));
            std::process::exit(1);
        }
    }

    if manifest.storage.postgres_enabled() {
        let client = PostgresClient::new().await;
        if client.is_err() {
            // find if docker-compose.yml is present in parent
            let docker_compose_path = project_path.join("docker-compose.yml");
            if !docker_compose_path.exists() {
                return Err(
                    "The DATABASE_URL mapped is not running please make sure it is correct".into(),
                );
            }

            match start_docker_compose(&project_path).await {
                Ok(_) => {
                    rindexer_info!("Docker postgres containers started up successfully");
                }
                Err(e) => {
                    return Err(e.into());
                }
            }
        }

        // Schema sync for no-code projects with custom tables
        if manifest.project_type == ProjectType::NoCode {
            let has_tables = manifest.contracts.iter().any(|c| c.tables.is_some());
            if has_tables {
                // Resolve column types from ABI before schema sync
                if let Err(e) = resolve_table_column_types(&project_path, &mut manifest) {
                    print_error_message(&format!("Could not resolve column types: {e}"));
                    return Err(e.to_string().into());
                }

                // Need to get a fresh client for schema sync
                let client = PostgresClient::new().await.map_err(|e| {
                    print_error_message(&format!("Could not connect to postgres: {e}"));
                    e
                })?;

                if let Err(e) = handle_schema_sync(&client, &manifest, auto_yes).await {
                    print_error_message(&format!("Schema sync failed: {e}"));
                    return Err(e.into());
                }
            }
        }
    }

    // ClickHouse schema sync for no-code projects with custom tables
    if manifest.storage.clickhouse_enabled() && manifest.project_type == ProjectType::NoCode {
        let has_tables = manifest.contracts.iter().any(|c| c.tables.is_some());
        if has_tables {
            // Resolve column types from ABI before schema sync (if not already done for postgres)
            if !manifest.storage.postgres_enabled() {
                if let Err(e) = resolve_table_column_types(&project_path, &mut manifest) {
                    print_error_message(&format!("Could not resolve column types: {e}"));
                    return Err(e.to_string().into());
                }
            }

            let client = ClickhouseClient::new().await.map_err(|e| {
                print_error_message(&format!("Could not connect to ClickHouse: {e}"));
                e
            })?;

            if let Err(e) = handle_clickhouse_schema_sync(&client, &manifest, auto_yes).await {
                print_error_message(&format!("ClickHouse schema sync failed: {e}"));
                return Err(e.into());
            }
        }
    }

    if watch && manifest.project_type == ProjectType::Rust {
        print_warn_message(
            "Hot-reload (--watch) is only supported for no-code projects. Flag will be ignored.",
        );
    }
    if watch && manifest.project_type == ProjectType::NoCode {
        rindexer_info!("Hot-reload mode enabled: watching rindexer.yaml for changes");
    }

    match manifest.project_type {
        ProjectType::Rust => {
            let project_cargo_manifest_path = project_path.join("Cargo.toml");
            let status = Command::new("cargo")
                .arg("run")
                .arg("--manifest-path")
                .arg(project_cargo_manifest_path)
                .arg(match command {
                    StartSubcommands::Indexer => "-- --indexer".to_string(),
                    StartSubcommands::Graphql { port } => match port {
                        Some(port) => format!("-- --graphql --port={port}"),
                        None => "-- --graphql".to_string(),
                    },
                    StartSubcommands::All { port } => match port {
                        Some(port) => format!("-- --graphql --indexer --port={port}"),
                        None => "-- --graphql --indexer".to_string(),
                    },
                })
                .status()
                .expect("Failed to execute cargo run.");

            if !status.success() {
                panic!("cargo run failed with status: {status:?}");
            }
        }
        ProjectType::NoCode => match command {
            StartSubcommands::Indexer => {
                let details = StartNoCodeDetails {
                    manifest_path: &project_path.join(YAML_CONFIG_NAME),
                    indexing_details: IndexerNoCodeDetails { enabled: true },
                    graphql_details: GraphqlOverrideSettings {
                        enabled: false,
                        override_port: None,
                    },
                    watch,
                    rpc_endpoint_events: None,
                };

                start_rindexer_no_code(details).await.map_err(|e| {
                    print_error_message(&format!("Error starting the server: {e}"));
                    e
                })?;
            }
            StartSubcommands::Graphql { port } => {
                let details = StartNoCodeDetails {
                    manifest_path: &project_path.join(YAML_CONFIG_NAME),
                    indexing_details: IndexerNoCodeDetails { enabled: false },
                    graphql_details: GraphqlOverrideSettings {
                        enabled: true,
                        override_port: port.as_ref().and_then(|port| port.parse().ok()),
                    },
                    watch,
                    rpc_endpoint_events: None,
                };

                start_rindexer_no_code(details).await.map_err(|e| {
                    print_error_message(&format!("Error starting the indexer: {e}"));
                    e
                })?;
            }
            StartSubcommands::All { port } => {
                let details = StartNoCodeDetails {
                    manifest_path: &project_path.join(YAML_CONFIG_NAME),
                    indexing_details: IndexerNoCodeDetails { enabled: true },
                    graphql_details: GraphqlOverrideSettings {
                        enabled: true,
                        override_port: port.as_ref().and_then(|port| port.parse().ok()),
                    },
                    watch,
                    rpc_endpoint_events: None,
                };

                start_rindexer_no_code(details).await.map_err(|e| {
                    print_error_message(&format!("Error starting the server: {e}"));
                    e
                })?;
            }
        },
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    // Both tests set process-wide env vars; serialize them so plain `cargo test` threads can't
    // swap each other's `DATABASE_URL` (nextest already runs each test in its own process).
    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn postgres_wait_does_not_need_host_tools() {
        let _env = ENV_LOCK.lock().await;
        let closed_port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        env::set_var("PATH", "");
        env::set_var(
            "DATABASE_URL",
            format!("postgresql://postgres:postgres@{closed_port}/postgres"),
        );

        let err = check_postgres_connection(2).await.unwrap_err();

        assert_eq!(err, "Postgres did not become available within the given retries.");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut startup = vec![0; socket.read_i32().await? as usize - 4];
            socket.read_exact(&mut startup).await?;
            let fields = b"SFATAL\0C28P01\0Mpassword authentication failed\0\0";
            let mut msg = vec![b'E'];
            msg.extend((fields.len() as i32 + 4).to_be_bytes());
            msg.extend(fields);
            socket.write_all(&msg).await
        });
        env::set_var(
            "DATABASE_URL",
            format!("postgresql://postgres:postgres@{addr}/postgres?sslmode=disable"),
        );

        assert_eq!(check_postgres_connection(2).await, Ok(()));
    }

    #[tokio::test]
    async fn postgres_wait_logs_the_real_error_when_it_gives_up() {
        let _env = ENV_LOCK.lock().await;
        #[derive(Clone, Default)]
        struct Logs(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Logs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let logs = Logs::default();
        let writer = logs.clone();
        let _logger = tracing::subscriber::set_default(
            tracing_subscriber::fmt().with_writer(move || writer.clone()).with_ansi(false).finish(),
        );

        // A server that asks for a password, so a `DATABASE_URL` without one fails client-side.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut startup = vec![0; socket.read_i32().await? as usize - 4];
                socket.read_exact(&mut startup).await?;
                // AuthenticationCleartextPassword: 'R', length 8, auth type 3
                socket.write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]).await?;
            }
            Ok::<_, std::io::Error>(())
        });
        env::set_var(
            "DATABASE_URL",
            format!("postgresql://postgres@{addr}/postgres?sslmode=disable"),
        );

        let err = check_postgres_connection(2).await.unwrap_err();

        assert_eq!(err, "Postgres did not become available within the given retries.");
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        // Logged once, by the final attempt only (the probes stay quiet), with the usual prefix.
        let line = "Error connecting to database: invalid configuration: password missing";
        assert_eq!(logs.matches(line).count(), 1, "expected `{line}` once in:\n{logs}");
    }
}
