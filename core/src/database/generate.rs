#![cfg_attr(not(feature = "postgres"), allow(dead_code))]
#[cfg(feature = "postgres")]
use crate::database::postgres::client::PostgresError;
use crate::{
    abi::{EventInfo, ParamTypeError, ReadAbiError},
    database::postgres::generate::{
        generate_columns_with_data_types, generate_columns_with_data_types_binary,
        generate_derived_op_log_table_sql, generate_internal_cron_table_name,
        generate_internal_event_table_name, generate_reorg_block_hashes_table_sql,
        generate_table_op_claim_table_sql, GenerateInternalFactoryEventTableNameParams,
    },
    helpers::{camel_to_snake, snake_to_camel},
    indexer::{
        native_transfer::{NATIVE_TRANSFER_ABI, NATIVE_TRANSFER_CONTRACT_NAME},
        Indexer,
    },
    manifest::contract::{injected_columns, Contract, FactoryDetailsYaml, Table},
    types::code::Code,
    ABIItem,
};
use alloy::primitives::keccak256;
use std::path::Path;
use tracing::{error, info};

fn generate_event_table_sql_with_comments(
    abi_inputs: &[EventInfo],
    contract_name: &str,
    schema_name: &str,
    apply_full_name_comment_for_events: Vec<String>,
    binary_storage: bool,
) -> String {
    abi_inputs
        .iter()
        .map(|event_info| {
            let table_name = format!("{}.{}", schema_name, camel_to_snake(&event_info.name));
            info!("Creating table if not exists: {}", table_name);
            let event_columns = if event_info.inputs.is_empty() {
                "".to_string()
            } else if binary_storage {
                generate_columns_with_data_types_binary(&event_info.inputs).join(", ") + ","
            } else {
                generate_columns_with_data_types(&event_info.inputs).join(", ") + ","
            };

            let create_table_sql = format!(
                "CREATE TABLE IF NOT EXISTS {table_name} (\
                    rindexer_id SERIAL PRIMARY KEY NOT NULL, \
                    contract_address CHAR(42) NOT NULL, \
                    {event_columns} \
                    tx_hash CHAR(66) NOT NULL, \
                    block_number NUMERIC NOT NULL, \
                    block_timestamp TIMESTAMPTZ, \
                    block_hash CHAR(66) NOT NULL, \
                    network VARCHAR(50) NOT NULL, \
                    tx_index NUMERIC NOT NULL, \
                    log_index VARCHAR(78) NOT NULL\
                );"
            );

            if !apply_full_name_comment_for_events.contains(&event_info.name) {
                return create_table_sql;
            }

            // smart comments needed to avoid clashing of graphql type names
            let graphql_name = format!("{}{}", contract_name, event_info.name);
            let table_comment =
                format!("COMMENT ON TABLE {} IS E'@name {}';", table_name, graphql_name);

            format!("{create_table_sql}\n{table_comment}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn generate_internal_factory_event_table_sql(
    indexer_name: &str,
    factories: &[FactoryDetailsYaml],
) -> String {
    factories.iter().map(|factory| {
        let params = GenerateInternalFactoryEventTableNameParams {
            indexer_name: indexer_name.to_string(),
            contract_name: factory.name.to_string(),
            event_name: factory.event_name.to_string(),
            input_names: factory.input_names(),
        };
        let table_name = generate_internal_factory_event_table_name(&params);

        let create_table_query = format!(
            r#"CREATE TABLE IF NOT EXISTS rindexer_internal.{table_name} ("factory_address" CHAR(42), "factory_deployed_address" CHAR(42), "network" TEXT, PRIMARY KEY ("factory_address", "factory_deployed_address", "network"));"#
        );

        create_table_query
    }).collect::<Vec<_>>().join("\n")
}

fn generate_internal_event_table_sql(
    abi_inputs: &[EventInfo],
    schema_name: &str,
    networks: Vec<&str>,
) -> String {
    abi_inputs.iter().map(|event_info| {
        let table_name = generate_internal_event_table_name(schema_name, &event_info.name);

        let create_table_query = format!(
            r#"CREATE TABLE IF NOT EXISTS rindexer_internal.{table_name} ("network" TEXT PRIMARY KEY, "last_synced_block" NUMERIC);"#
        );

        let insert_queries = networks.iter().map(|network| {
            format!(
                r#"INSERT INTO rindexer_internal.{table_name} ("network", "last_synced_block") VALUES ('{network}', 0) ON CONFLICT ("network") DO NOTHING;"#,
            )
        }).collect::<Vec<_>>().join("\n");

        let create_latest_block_query = r#"CREATE TABLE IF NOT EXISTS rindexer_internal.latest_block ("network" TEXT PRIMARY KEY, "block" NUMERIC);"#.to_string();

        let latest_block_insert_queries = networks.iter().map(|network| {
            format!(
                r#"INSERT INTO rindexer_internal.latest_block ("network", "block") VALUES ('{network}', 0) ON CONFLICT ("network") DO NOTHING;"#
            )
        }).collect::<Vec<_>>().join("\n");

        format!("{create_table_query}\n{insert_queries}\n{create_latest_block_query}\n{latest_block_insert_queries}")
    }).collect::<Vec<_>>().join("\n")
}

/// Generate SQL for internal cron sync state tracking tables.
/// Creates a table per cron entry in each table to track the last synced block.
fn generate_internal_cron_table_sql(
    tables: &[Table],
    schema_name: &str,
    networks: Vec<&str>,
) -> String {
    let mut sql_statements = Vec::new();

    for table in tables.iter().filter(|t| t.has_cron()) {
        let cron_entries = table.cron.as_ref().unwrap();

        for (cron_index, cron) in cron_entries.iter().enumerate() {
            // Only generate for cron entries with start_block (historical sync)
            if cron.start_block.is_none() {
                continue;
            }

            let internal_table_name =
                generate_internal_cron_table_name(schema_name, &table.name, cron_index);

            let create_table_query = format!(
                r#"CREATE TABLE IF NOT EXISTS rindexer_internal.{internal_table_name} ("network" TEXT PRIMARY KEY, "last_synced_block" NUMERIC);"#
            );

            // Determine which networks this cron runs on
            let cron_networks: Vec<&str> = if let Some(network) = &cron.network {
                vec![network.as_str()]
            } else {
                networks.clone()
            };

            let insert_queries = cron_networks
                .iter()
                .map(|network| {
                    format!(
                        r#"INSERT INTO rindexer_internal.{internal_table_name} ("network", "last_synced_block") VALUES ('{network}', 0) ON CONFLICT ("network") DO NOTHING;"#
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");

            sql_statements.push(format!("{create_table_query}\n{insert_queries}"));
        }
    }

    sql_statements.join("\n")
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateTablesForIndexerSqlError {
    #[error("{0}")]
    ReadAbiError(#[from] ReadAbiError),

    #[error("{0}")]
    ParamTypeError(#[from] ParamTypeError),

    #[error("failed to execute {0}")]
    #[cfg(feature = "postgres")]
    Postgres(#[from] PostgresError),
}

/// Generate SQL for custom tables
pub(crate) fn generate_tables_sql(
    tables: &[Table],
    contract_name: &str,
    schema_name: &str,
    clashing_table_names: &[String],
) -> String {
    tables
        .iter()
        .map(|table| {
            let table_name = format!("{}.{}", schema_name, camel_to_snake(&table.name));
            info!("Creating custom table if not exists: {}", table_name);

            // Build column definitions
            let mut columns: Vec<String> = vec![];

            // Add network column (part of primary key unless cross_chain is true)
            if !table.cross_chain {
                columns.push("network VARCHAR(50) NOT NULL".to_string());
            }

            // Add user-defined columns
            for column in &table.columns {
                let column_type = column.resolved_type().to_postgres_type();
                let mut column_def = format!("\"{}\" {}", column.name, column_type);

                // Add NOT NULL constraint by default (unless nullable: true is set)
                if !column.nullable {
                    column_def.push_str(" NOT NULL");
                }

                if let Some(default) = &column.default {
                    // Handle default values - numeric values don't need quotes
                    let default_value = if column_type == "NUMERIC"
                        || column_type == "BIGINT"
                        || column_type == "BOOLEAN"
                    {
                        default.clone()
                    } else {
                        format!("'{}'", default.replace('\'', "''"))
                    };
                    column_def.push_str(&format!(" DEFAULT {}", default_value));
                }

                columns.push(column_def);
            }

            // Auto-injected metadata columns (always populated by rindexer, no defaults needed)
            columns.push(format!("\"{}\" BIGINT NOT NULL", injected_columns::BLOCK_NUMBER));
            // Only add block timestamp column if table.timestamp is true
            if table.timestamp {
                columns.push(format!(
                    "\"{}\" TIMESTAMPTZ NOT NULL",
                    injected_columns::BLOCK_TIMESTAMP
                ));
            }
            columns.push(format!("\"{}\" CHAR(66) NOT NULL", injected_columns::TX_HASH));
            columns.push(format!("\"{}\" CHAR(66) NOT NULL", injected_columns::BLOCK_HASH));
            columns.push(format!("\"{}\" CHAR(42) NOT NULL", injected_columns::CONTRACT_ADDRESS));
            columns
                .push(format!("\"{}\" NUMERIC NOT NULL", injected_columns::RINDEXER_SEQUENCE_ID));

            // For insert-only tables, add auto-incrementing ID column
            if table.is_insert_only() {
                columns.push(format!("\"{}\" BIGSERIAL", injected_columns::RINDEXER_ID));
            } else if table.is_single_row() {
                columns.push(format!("\"{}\" BIGINT DEFAULT 1", injected_columns::RINDEXER_ID));
            }

            // Build primary key constraint
            let mut primary_keys: Vec<String> = vec![];
            if !table.cross_chain {
                primary_keys.push("network".to_string());
            }

            // For insert-only and single-row tables, use rindexer_id as PK
            // For other tables, use the where clause columns as PK
            if table.is_insert_only() || table.is_single_row() {
                primary_keys.push(format!("\"{}\"", injected_columns::RINDEXER_ID));
            } else {
                for pk_col in table.primary_key_columns() {
                    primary_keys.push(format!("\"{}\"", pk_col));
                }
            }
            let primary_key_constraint = format!("PRIMARY KEY ({})", primary_keys.join(", "));

            columns.push(primary_key_constraint);

            let create_table_sql =
                format!("CREATE TABLE IF NOT EXISTS {} ({});", table_name, columns.join(", "));

            // Add table comment for GraphQL naming
            // If table name clashes with another contract's table, prefix with contract name
            let table_comment = if clashing_table_names.contains(&table.name) {
                let graphql_name = format!("{}{}", contract_name, snake_to_camel(&table.name));
                format!("COMMENT ON TABLE {} IS E'@name {}';", table_name, graphql_name)
            } else {
                let graphql_name = snake_to_camel(&table.name);
                format!("COMMENT ON TABLE {} IS E'@name {}';", table_name, graphql_name)
            };

            format!("{}\n{}", create_table_sql, table_comment)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Generate table name for a custom table
pub fn generate_table_full_name(
    indexer_name: &str,
    contract_name: &str,
    table_name: &str,
    database_override: Option<&str>,
) -> String {
    let schema_name = match database_override {
        Some(db) => db.to_string(),
        None => generate_indexer_contract_schema_name(indexer_name, contract_name),
    };
    format!("{}.{}", schema_name, camel_to_snake(table_name))
}

/// If any event names match the whole table name should be exposed differently on graphql
/// to avoid clashing of graphql namings
pub fn find_clashing_event_names(
    project_path: &Path,
    current_contract_name: &str,
    other_contracts: &[Contract],
    current_event_names: &[EventInfo],
) -> Result<Vec<String>, GenerateTablesForIndexerSqlError> {
    let mut clashing_events = Vec::new();

    for other_contract in other_contracts {
        if other_contract.name == current_contract_name {
            continue;
        }

        let other_abi_items = ABIItem::read_abi_items(project_path, other_contract)?;
        let other_event_names =
            ABIItem::extract_event_names_and_signatures_from_abi(other_abi_items)?;

        for event_name in current_event_names {
            if other_event_names.iter().any(|e| e.name == event_name.name)
                && !clashing_events.contains(&event_name.name)
            {
                clashing_events.push(event_name.name.clone());
            }
        }
    }

    Ok(clashing_events)
}

/// Find custom table names that clash across different contracts
/// to avoid GraphQL type naming conflicts
pub fn find_clashing_table_names(
    current_contract_name: &str,
    current_tables: &[Table],
    all_contracts: &[Contract],
) -> Vec<String> {
    let mut clashing_tables = Vec::new();

    for other_contract in all_contracts {
        if other_contract.name == current_contract_name {
            continue;
        }

        if let Some(other_tables) = &other_contract.tables {
            for current_table in current_tables {
                if other_tables.iter().any(|t| t.name == current_table.name)
                    && !clashing_tables.contains(&current_table.name)
                {
                    clashing_tables.push(current_table.name.clone());
                }
            }
        }
    }

    clashing_tables
}

pub fn generate_tables_for_indexer_sql(
    project_path: &Path,
    indexer: &Indexer,
    disable_event_tables: bool,
) -> Result<Code, GenerateTablesForIndexerSqlError> {
    generate_tables_for_indexer_sql_with_binary(project_path, indexer, disable_event_tables, false)
}

/// Variant of [`generate_tables_for_indexer_sql`] that also lets no-code Postgres
/// storage create binary (`BYTEA`) columns when `binary_storage` is enabled. Kept
/// as a separate function so the original signature stays stable for existing
/// Rust callers.
pub fn generate_tables_for_indexer_sql_with_binary(
    project_path: &Path,
    indexer: &Indexer,
    disable_event_tables: bool,
    binary_storage: bool,
) -> Result<Code, GenerateTablesForIndexerSqlError> {
    let mut sql = "CREATE SCHEMA IF NOT EXISTS rindexer_internal;".to_string();
    sql.push_str(&generate_reorg_block_hashes_table_sql());
    sql.push_str(&generate_derived_op_log_table_sql());
    sql.push_str(&generate_table_op_claim_table_sql());

    for contract in &indexer.contracts {
        let contract_name = contract.before_modify_name_if_filter_readonly();
        let abi_items = ABIItem::read_abi_items(project_path, contract)?;
        let events = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;
        let schema_name = generate_indexer_contract_schema_name(&indexer.name, &contract_name);
        let networks: Vec<&str> = contract.details.iter().map(|d| d.network.as_str()).collect();
        let factories = contract.details.iter().flat_map(|d| d.factory.clone()).collect::<Vec<_>>();

        if !disable_event_tables {
            sql.push_str(format!("CREATE SCHEMA IF NOT EXISTS {schema_name};").as_str());
            info!("Creating schema if not exists: {}", schema_name);

            // Create raw event tables for every event whose raw events the
            // runtime stores (include_events plus table-driving events)
            let raw_events: Vec<_> = events
                .iter()
                .filter(|e| contract.stores_raw_events(e.abi_name()))
                .cloned()
                .collect();

            if !raw_events.is_empty() {
                let event_matching_name_on_other = find_clashing_event_names(
                    project_path,
                    &contract_name,
                    &indexer.contracts,
                    &raw_events,
                )?;

                sql.push_str(&generate_event_table_sql_with_comments(
                    &raw_events,
                    &contract.name,
                    &schema_name,
                    event_matching_name_on_other,
                    binary_storage,
                ));
            }

            // Generate custom tables if defined
            if let Some(tables) = &contract.tables {
                let clashing_table_names =
                    find_clashing_table_names(&contract_name, tables, &indexer.contracts);
                sql.push_str(&generate_tables_sql(
                    tables,
                    &contract.name,
                    &schema_name,
                    &clashing_table_names,
                ));
            }
        }

        // we still need to create the internal tables for the contract
        sql.push_str(&generate_internal_event_table_sql(&events, &schema_name, networks.clone()));

        // generate internal tables for contract factories indexing
        sql.push_str(&generate_internal_factory_event_table_sql(&indexer.name, &factories));

        // generate internal tables for cron sync state tracking
        if let Some(tables) = &contract.tables {
            sql.push_str(&generate_internal_cron_table_sql(tables, &schema_name, networks));
        }
    }

    if indexer.native_transfers.enabled {
        let contract_name = NATIVE_TRANSFER_CONTRACT_NAME.to_string();
        let abi_str = NATIVE_TRANSFER_ABI;
        let abi_items: Vec<ABIItem> =
            serde_json::from_str(abi_str).expect("JSON was not well-formatted");
        let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;
        let schema_name = generate_indexer_contract_schema_name(&indexer.name, &contract_name);
        let networks = indexer.clone().native_transfers.networks.unwrap();
        let networks: Vec<&str> = networks.iter().map(|d| d.network.as_str()).collect();

        if !disable_event_tables {
            sql.push_str(format!("CREATE SCHEMA IF NOT EXISTS {schema_name};").as_str());
            info!("Creating schema if not exists: {}", schema_name);

            let event_matching_name_on_other = find_clashing_event_names(
                project_path,
                &contract_name,
                &indexer.contracts,
                &event_names,
            )?;

            sql.push_str(&generate_event_table_sql_with_comments(
                &event_names,
                &contract_name,
                &schema_name,
                event_matching_name_on_other,
                binary_storage,
            ));

            if let Some(tables) = &indexer.native_transfers.tables {
                let clashing_table_names =
                    find_clashing_table_names(&contract_name, tables, &indexer.contracts);
                sql.push_str(&generate_tables_sql(
                    tables,
                    &contract_name,
                    &schema_name,
                    &clashing_table_names,
                ));
            }
        }
        sql.push_str(&generate_internal_event_table_sql(&event_names, &schema_name, networks));
    }

    sql.push_str(&format!(
        r#"
        CREATE TABLE IF NOT EXISTS rindexer_internal.{indexer_name}_last_known_relationship_dropping_sql (
            key INT PRIMARY KEY,
            value TEXT NOT NULL
        );
    "#,
        indexer_name = camel_to_snake(&indexer.name)
    ));

    sql.push_str(&format!(
        r#"
        CREATE TABLE IF NOT EXISTS rindexer_internal.{indexer_name}_last_known_indexes_dropping_sql (
            key INT PRIMARY KEY,
            value TEXT NOT NULL
        );
    "#,
        indexer_name = camel_to_snake(&indexer.name)
    ));

    sql.push_str(&format!(
        r#"
        CREATE TABLE IF NOT EXISTS rindexer_internal.{indexer_name}_last_run_migrations_sql (
            version INT PRIMARY KEY,
            migration_applied BOOL NOT NULL
        );
    "#,
        indexer_name = camel_to_snake(&indexer.name)
    ));

    Ok(Code::new(sql))
}

pub fn generate_event_table_full_name(
    indexer_name: &str,
    contract_name: &str,
    event_name: &str,
) -> String {
    let schema_name = generate_indexer_contract_schema_name(indexer_name, contract_name);
    format!("{}.{}", schema_name, camel_to_snake(event_name))
}

pub fn generate_event_table_columns_names_sql(column_names: &[String]) -> String {
    column_names.iter().map(|name| format!("\"{name}\"")).collect::<Vec<String>>().join(", ")
}

pub fn generate_indexer_contract_schema_name(indexer_name: &str, contract_name: &str) -> String {
    format!("{}_{}", camel_to_snake(indexer_name), camel_to_snake(contract_name))
}
pub fn generate_internal_factory_event_table_name(
    params: &GenerateInternalFactoryEventTableNameParams,
) -> String {
    let schema_name =
        generate_indexer_contract_schema_name(&params.indexer_name, &params.contract_name);
    let table_name = format!(
        "{}_{}_{}",
        schema_name,
        camel_to_snake(&params.event_name),
        params.input_names.iter().map(|v| camel_to_snake(v)).collect::<Vec<String>>().join("-")
    );

    compact_table_name_if_needed(table_name)
}

pub fn generate_internal_factory_event_table_name_no_shorten(
    params: &GenerateInternalFactoryEventTableNameParams,
) -> String {
    let schema_name =
        generate_indexer_contract_schema_name(&params.indexer_name, &params.contract_name);
    format!(
        "{}_{}_{}",
        schema_name,
        camel_to_snake(&params.event_name),
        params.input_names.iter().map(|v| camel_to_snake(v)).collect::<Vec<String>>().join("_")
    )
}

pub fn compact_table_name_if_needed(table_name: String) -> String {
    // sql table names cant be as long as 63
    if table_name.len() > 63 {
        let hash_bytes = keccak256(table_name.as_bytes());
        let hash = hash_bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        let hash_prefix = &hash[0..10];

        // Preserve the beginning of the original name, but leave room for the hash.
        // Walk back to a char boundary so a multi-byte name (a non-ASCII contract,
        // event or input name reaches here unchanged) never slices mid-character and
        // panics; `63` is a byte budget, so the prefix stays within it either way.
        let mut preserved_length = 63 - 11; // 10 for hash plus 1 for underscore
        while !table_name.is_char_boundary(preserved_length) {
            preserved_length -= 1;
        }
        let prefix = &table_name[0..preserved_length];

        return format!("{prefix}_{hash_prefix}");
    }

    table_name
}

pub fn drop_tables_for_indexer_sql(project_path: &Path, indexer: &Indexer) -> Code {
    let mut sql = format!(
        "DROP TABLE IF EXISTS rindexer_internal.{}_last_known_indexes_dropping_sql CASCADE;",
        camel_to_snake(&indexer.name)
    );
    sql.push_str(format!("DROP TABLE IF EXISTS rindexer_internal.{}_last_known_relationship_dropping_sql CASCADE;", camel_to_snake(&indexer.name)).as_str());

    sql.push_str("DROP TABLE IF EXISTS rindexer_internal.latest_block;");

    // Shared by every project of the database, and missing before the first run
    sql.push_str(&generate_table_op_claim_table_sql());
    sql.push_str(&generate_derived_op_log_table_sql());

    for contract in &indexer.contracts {
        let contract_name = contract.before_modify_name_if_filter_readonly();
        let schema_name = generate_indexer_contract_schema_name(&indexer.name, &contract_name);
        sql.push_str(format!("DROP SCHEMA IF EXISTS {schema_name} CASCADE;").as_str());

        // drop the claims and the reorg journal of the custom tables: a claim left behind
        // would stop the next run from applying the same log to the new table
        for table in ["table_op_claim", "derived_op_log"] {
            sql.push_str(
                format!(
                    "DELETE FROM rindexer_internal.{table} WHERE split_part(derived_table, '.', 1) = '{schema_name}';"
                )
                .as_str(),
            );
        }

        // drop last synced blocks for contracts
        let abi_items = ABIItem::read_abi_items(project_path, contract);
        if let Ok(abi_items) = abi_items {
            for abi_item in abi_items.iter() {
                let table_name = generate_internal_event_table_name(&schema_name, &abi_item.name);
                sql.push_str(
                    format!("DROP TABLE IF EXISTS rindexer_internal.{table_name} CASCADE;")
                        .as_str(),
                );
            }
        } else {
            error!(
                "Could not read ABI items for contract moving on clearing the other data up: {}",
                contract.name
            );
        }

        // drop factory indexing tables
        for factory in contract.details.iter().flat_map(|d| d.factory.as_ref()) {
            let params = GenerateInternalFactoryEventTableNameParams {
                indexer_name: indexer.name.clone(),
                contract_name: factory.name.clone(),
                event_name: factory.event_name.clone(),
                input_names: factory.input_names(),
            };
            let table_name = generate_internal_factory_event_table_name(&params);
            sql.push_str(
                format!("DROP TABLE IF EXISTS rindexer_internal.{table_name} CASCADE;").as_str(),
            )
        }

        // drop cron internal tables
        if let Some(tables) = &contract.tables {
            for table in tables {
                if let Some(cron_entries) = &table.cron {
                    for (cron_index, cron) in cron_entries.iter().enumerate() {
                        // Only drop tables for crons that have historical sync (start_block)
                        if cron.start_block.is_some() {
                            let table_name = generate_internal_cron_table_name(
                                &schema_name,
                                &table.name,
                                cron_index,
                            );
                            sql.push_str(
                                format!(
                                    "DROP TABLE IF EXISTS rindexer_internal.{table_name} CASCADE;"
                                )
                                .as_str(),
                            );
                        }
                    }
                }
            }
        }
    }

    Code::new(sql)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indexer::Indexer;
    use crate::manifest::native_transfer::NativeTransfers;

    #[test]
    fn compact_table_name_if_needed_handles_multibyte_names() {
        // Short names pass through untouched.
        assert_eq!(compact_table_name_if_needed("short_table".to_string()), "short_table");

        // Long ASCII names compact to a 52-byte prefix + '_' + 10-char hash = 63 bytes.
        let compacted = compact_table_name_if_needed("a".repeat(100));
        assert_eq!(compacted.len(), 63);
        assert!(compacted.starts_with(&"a".repeat(52)));

        // A long name with multi-byte characters reaches this function unchanged
        // (camel_to_snake keeps non-ASCII alphanumerics). The 52-byte cut lands inside
        // a 3-byte char here, which previously panicked on a non-char-boundary slice.
        let compacted = compact_table_name_if_needed("\u{4f60}".repeat(30)); // 90 bytes
        assert!(compacted.len() <= 63, "must stay within the 63-byte identifier budget");
        assert_eq!(compacted.matches('_').count(), 1, "only the hash separator underscore");
    }

    /// Raw event tables must be created for events that drive custom tables
    /// even without include_events — the runtime stores raw events for them
    /// (reorg source of truth), so skipping the DDL breaks every bulk insert.
    #[test]
    fn raw_event_tables_created_for_table_only_events() {
        let dir = std::env::temp_dir().join(format!("rindexer-ddl-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("abis")).unwrap();
        std::fs::write(
            dir.join("abis/ERC20.abi.json"),
            r#"[{"anonymous":false,"inputs":[{"indexed":true,"name":"from","type":"address"},{"indexed":true,"name":"to","type":"address"},{"indexed":false,"name":"value","type":"uint256"}],"name":"Transfer","type":"event"},
                {"anonymous":false,"inputs":[{"indexed":true,"name":"owner","type":"address"},{"indexed":true,"name":"spender","type":"address"},{"indexed":false,"name":"value","type":"uint256"}],"name":"Approval","type":"event"}]"#,
        )
        .unwrap();

        let contract: Contract = serde_yaml::from_str(
            r#"
name: USDC
details:
  - network: ethereum
    address: "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
    start_block: "1"
abi: ./abis/ERC20.abi.json
tables:
  - name: balances
    columns:
      - name: holder
        type: address
      - name: balance
        type: uint256
        default: "0"
    events:
      - event: Transfer
        operations:
          - type: upsert
            where:
              holder: $to
            set:
              - column: balance
                action: add
                value: $value
"#,
        )
        .unwrap();

        let indexer = Indexer {
            name: "ddltest".to_string(),
            contracts: vec![contract],
            native_transfers: NativeTransfers::default(),
        };

        let sql = generate_tables_for_indexer_sql(&dir, &indexer, false).unwrap();
        let sql = sql.to_string();

        assert!(
            sql.contains("ddltest_usdc.transfer"),
            "raw event table for the table-driving event must be created: {sql}"
        );
        assert!(
            !sql.contains("ddltest_usdc.approval"),
            "events neither included nor used by tables must not get raw tables: {sql}"
        );

        std::fs::remove_dir_all(&dir).ok();
    }
}
