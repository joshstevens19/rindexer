#![cfg_attr(not(feature = "clickhouse"), allow(dead_code))]
use crate::{
    abi::{ABIInput, ABIItem, EventInfo, GenerateAbiPropertiesType},
    database::{
        generate::{
            generate_indexer_contract_schema_name, generate_internal_factory_event_table_name,
            generate_internal_factory_event_table_name_no_shorten,
            GenerateTablesForIndexerSqlError,
        },
        postgres::generate::{
            generate_internal_event_table_name_no_shorten,
            GenerateInternalFactoryEventTableNameParams,
        },
    },
    helpers::camel_to_snake,
    indexer::{
        native_transfer::{NATIVE_TRANSFER_ABI, NATIVE_TRANSFER_CONTRACT_NAME},
        Indexer,
    },
    manifest::contract::{injected_columns, FactoryDetailsYaml, Table},
    types::code::Code,
};
use std::path::Path;
use tracing::{error, info};

pub fn generate_reorg_block_hashes_table_clickhouse_sql() -> String {
    r#"CREATE TABLE IF NOT EXISTS rindexer_internal.reorg_block_hashes (
        network String,
        block_number UInt64,
        block_hash FixedString(66),
        parent_hash FixedString(66)
    ) ENGINE = ReplacingMergeTree
    ORDER BY (network, block_number);"#
        .to_string()
}

pub fn generate_derived_op_log_table_clickhouse_sql() -> String {
    r#"CREATE TABLE IF NOT EXISTS rindexer_internal.derived_op_log (
        derived_table String,
        network String,
        where_key String,
        column_name String,
        value Float64,
        block_number UInt64,
        tx_index UInt32,
        log_index UInt32
    ) ENGINE = MergeTree
    ORDER BY (derived_table, column_name, where_key, block_number, tx_index, log_index);"#
        .to_string()
}

pub fn generate_tables_for_indexer_clickhouse(
    project_path: &Path,
    indexer: &Indexer,
    disable_event_tables: bool,
) -> Result<Code, GenerateTablesForIndexerSqlError> {
    let mut sql = "CREATE DATABASE IF NOT EXISTS rindexer_internal;".to_string();
    sql.push_str(&generate_reorg_block_hashes_table_clickhouse_sql());
    sql.push_str(&generate_derived_op_log_table_clickhouse_sql());

    for contract in &indexer.contracts {
        let contract_name = contract.before_modify_name_if_filter_readonly();
        let abi_items = ABIItem::read_abi_items(project_path, contract)?;
        let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;
        let schema_name = generate_indexer_contract_schema_name(&indexer.name, &contract_name);
        let networks: Vec<&str> = contract.details.iter().map(|d| d.network.as_str()).collect();
        let factories = contract.details.iter().flat_map(|d| d.factory.clone()).collect::<Vec<_>>();

        if !disable_event_tables {
            sql.push_str(format!("CREATE DATABASE IF NOT EXISTS {};", schema_name).as_str());
            info!("Creating database if not exists: {}", schema_name);

            // Create raw event tables for every event whose raw events the
            // runtime stores (include_events plus table-driving events)
            let raw_events: Vec<_> = event_names
                .iter()
                .filter(|e| contract.stores_raw_events(e.abi_name()))
                .cloned()
                .collect();

            if !raw_events.is_empty() {
                sql.push_str(&generate_event_table_clickhouse(&raw_events, &schema_name));
            }

            // Generate custom tables if defined
            if let Some(tables) = &contract.tables {
                sql.push_str(&generate_tables_clickhouse(tables, &schema_name));
            }
        }

        sql.push_str(&generate_internal_event_table_clickhouse(
            &event_names,
            &schema_name,
            networks,
        ));

        sql.push_str(&generate_internal_factory_event_table_sql(&indexer.name, &factories));
    }

    if indexer.native_transfers.enabled {
        let abi_items: Vec<ABIItem> =
            serde_json::from_str(NATIVE_TRANSFER_ABI).expect("JSON was not well-formatted");
        let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;
        let schema_name =
            generate_indexer_contract_schema_name(&indexer.name, NATIVE_TRANSFER_CONTRACT_NAME);
        let networks = indexer.native_transfers.networks.iter().flatten();
        let networks: Vec<&str> = networks.map(|d| d.network.as_str()).collect();

        if !disable_event_tables {
            sql.push_str(format!("CREATE DATABASE IF NOT EXISTS {};", schema_name).as_str());
            info!("Creating database if not exists: {}", schema_name);

            sql.push_str(&generate_event_table_clickhouse(&event_names, &schema_name));

            if let Some(tables) = &indexer.native_transfers.tables {
                sql.push_str(&generate_tables_clickhouse(tables, &schema_name));
            }
        }

        sql.push_str(&generate_internal_event_table_clickhouse(
            &event_names,
            &schema_name,
            networks,
        ));
    }

    Ok(Code::new(sql))
}

fn generate_event_table_clickhouse(abi_inputs: &[EventInfo], schema_name: &str) -> String {
    abi_inputs
        .iter()
        .map(|event_info| {
            let table_name = format!("{}.{}", schema_name, camel_to_snake(&event_info.name));
            info!("Creating table if not exists: {}", table_name);
            let event_columns = if event_info.inputs.is_empty() {
                "".to_string()
            } else {
                generate_columns_with_data_types(&event_info.inputs).join(", ") + ","
            };

            let create_table_sql = format!(
                r#"CREATE TABLE IF NOT EXISTS {} (
                    contract_address FixedString(42),
                    {}
                    tx_hash FixedString(66),
                    block_number UInt64,
                    block_timestamp Nullable(DateTime('UTC')),
                    block_hash FixedString(66),
                    network String,
                    tx_index UInt64,
                    log_index UInt64,

                    index idx_block_num (block_number) type minmax granularity 1,
                    index idx_timestamp (block_timestamp) type minmax granularity 1,
                    index idx_network (network) type bloom_filter granularity 1,
                    index idx_tx_hash (tx_hash) type bloom_filter granularity 1
                )
                ENGINE = ReplacingMergeTree
                ORDER BY (network, block_number, tx_hash, log_index);"#,
                table_name, event_columns
            );

            create_table_sql
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Generate ClickHouse SQL for custom tables
fn generate_tables_clickhouse(tables: &[Table], schema_name: &str) -> String {
    tables
        .iter()
        .map(|table| {
            let effective_db = table.database.as_deref().unwrap_or(schema_name);
            let table_name = format!("{}.{}", effective_db, camel_to_snake(&table.name));

            // Create database if using a custom override (the default per-contract DB is created above)
            let mut create_db = String::new();
            if table.database.is_some() {
                create_db = format!("CREATE DATABASE IF NOT EXISTS {};", effective_db);
                info!("Creating database if not exists: {} (custom table override)", effective_db);
            }
            info!("Creating custom table if not exists: {}", table_name);

            // Build column definitions
            let mut columns: Vec<String> = vec![];

            // Add network column (part of ORDER BY unless cross_chain is true)
            if !table.cross_chain {
                columns.push("`network` String".to_string());
            }

            // Add user-defined columns
            for column in &table.columns {
                let column_type = column.resolved_type().to_clickhouse_type();
                let mut column_def = format!("`{}` {}", column.name, column_type);

                if let Some(default) = &column.default {
                    // Handle default values
                    let default_value = if column_type == "Bool" {
                        default.clone()
                    } else if column_type == "Int64" || column_type == "String" {
                        // ClickHouse needs proper quoting for defaults
                        if column_type == "String" {
                            format!("'{}'", default.replace('\'', "\\'"))
                        } else {
                            default.clone()
                        }
                    } else {
                        format!("'{}'", default.replace('\'', "\\'"))
                    };
                    column_def.push_str(&format!(" DEFAULT {}", default_value));
                }

                columns.push(column_def);
            }

            // Auto-injected metadata columns (always populated by rindexer, no defaults needed)
            columns.push(format!("`{}` UInt64", injected_columns::BLOCK_NUMBER));
            // Only add block timestamp column if table.timestamp is true
            if table.timestamp {
                columns.push(format!("`{}` DateTime('UTC')", injected_columns::BLOCK_TIMESTAMP));
            }
            columns.push(format!("`{}` FixedString(66)", injected_columns::TX_HASH));
            columns.push(format!("`{}` FixedString(66)", injected_columns::BLOCK_HASH));
            columns.push(format!("`{}` FixedString(42)", injected_columns::CONTRACT_ADDRESS));
            columns.push(format!("`{}` UInt128", injected_columns::RINDEXER_SEQUENCE_ID));

            // Build ORDER BY clause
            let mut order_by: Vec<String> = vec![];
            if !table.cross_chain {
                order_by.push("`network`".to_string());
            }

            // For insert-only tables, use rindexer_sequence_id in ORDER BY (each row is unique)
            // For other tables, use the where clause columns
            if table.is_insert_only() {
                order_by.push(format!("`{}`", injected_columns::RINDEXER_SEQUENCE_ID));
            } else {
                for pk_col in table.primary_key_columns() {
                    order_by.push(format!("`{}`", pk_col));
                }
            }

            // Insert-only tables use MergeTree (no dedup needed — each row is unique).
            // Tables with upsert/update/delete use ReplacingMergeTree for deduplication.
            let engine = if table.is_insert_only() {
                "MergeTree()".to_string()
            } else {
                format!("ReplacingMergeTree(`{}`)", injected_columns::RINDEXER_SEQUENCE_ID)
            };

            format!(
                "{}CREATE TABLE IF NOT EXISTS {} ({}) ENGINE = {} ORDER BY ({});",
                create_db,
                table_name,
                columns.join(", "),
                engine,
                order_by.join(", ")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn generate_internal_event_table_clickhouse(
    abi_inputs: &[EventInfo],
    schema_name: &str,
    networks: Vec<&str>,
) -> String {
    abi_inputs.iter().map(|event_info| {
        let table_name = format!(
            "rindexer_internal.{}_{}",
            schema_name,
            camel_to_snake(&event_info.name)
        );

        let create_table_query = format!(
            r#"
                CREATE TABLE IF NOT EXISTS {} (
                    "network" String,
                    "last_synced_block" UInt64
                )
                    ENGINE = ReplacingMergeTree(last_synced_block)
                    ORDER BY network;"#,
            table_name
        );

        let insert_queries = networks.iter().map(|network| {
            format!(
                r#"INSERT INTO {} ("network", "last_synced_block") VALUES ('{}', 0);"#,
                table_name,
                network
            )
        }).collect::<Vec<_>>().join("\n");

        let create_latest_block_query = r#"
            CREATE TABLE IF NOT EXISTS rindexer_internal.latest_block (
                "network" String,
                "block" UInt64
              )
              ENGINE = ReplacingMergeTree(block)
                ORDER BY network;
        "#.to_string();

        let latest_block_insert_queries = networks.iter().map(|network| {
            format!(
                r#"INSERT INTO rindexer_internal.latest_block ("network", "block") VALUES ('{network}', 0);"#
            )
        }).collect::<Vec<_>>().join("\n");


        format!("{} {} {} {}", create_table_query, insert_queries, create_latest_block_query, latest_block_insert_queries)
    }).collect::<Vec<_>>().join("\n")
}

fn generate_internal_factory_event_table_sql(
    indexer_name: &str,
    factories: &[FactoryDetailsYaml],
) -> String {
    factories
        .iter()
        .map(|factory| {
            let params = GenerateInternalFactoryEventTableNameParams {
                indexer_name: indexer_name.to_string(),
                contract_name: factory.name.to_string(),
                event_name: factory.event_name.to_string(),
                input_names: factory.input_names(),
            };
            let table_name = generate_internal_factory_event_table_name_no_shorten(&params);

            let create_table_query = format!(
                r#"
                CREATE TABLE IF NOT EXISTS rindexer_internal.{table_name} (
                    "factory_address" FixedString(42),
                    "factory_deployed_address" FixedString(42),
                    "network" String
                )
                ENGINE = ReplacingMergeTree()
                    ORDER BY ("network", "factory_address", "factory_deployed_address");
                "#
            );

            create_table_query
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn generate_columns(inputs: &[ABIInput], property_type: &GenerateAbiPropertiesType) -> Vec<String> {
    ABIInput::generate_abi_name_properties(inputs, property_type, None)
        .into_iter()
        .map(|m| m.value)
        .collect()
}

pub fn generate_columns_with_data_types(inputs: &[ABIInput]) -> Vec<String> {
    generate_columns(inputs, &GenerateAbiPropertiesType::ClickhouseWithDataTypes)
}

pub fn drop_tables_for_indexer_clickhouse(project_path: &Path, indexer: &Indexer) -> Code {
    let mut sql = String::new();

    sql.push_str("DROP TABLE IF EXISTS rindexer_internal.latest_block;");

    for contract in &indexer.contracts {
        let contract_name = contract.before_modify_name_if_filter_readonly();
        let schema_name = generate_indexer_contract_schema_name(&indexer.name, &contract_name);
        sql.push_str(format!("DROP DATABASE IF EXISTS {schema_name};").as_str());

        // drop last synced blocks for contracts
        let abi_items = ABIItem::read_abi_items(project_path, contract);
        if let Ok(abi_items) = abi_items {
            for abi_item in abi_items.iter() {
                let table_name =
                    generate_internal_event_table_name_no_shorten(&schema_name, &abi_item.name);
                sql.push_str(
                    format!("DROP TABLE IF EXISTS rindexer_internal.{table_name};").as_str(),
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
            sql.push_str(format!("DROP TABLE IF EXISTS rindexer_internal.{table_name};").as_str())
        }
    }

    Code::new(sql)
}

#[allow(clippy::manual_strip)]
pub fn solidity_type_to_clickhouse_type(abi_type: &str) -> String {
    // covers dynamic `T[]` and fixed size `T[N]` arrays
    let (base_type, is_array) =
        abi_type.split_once('[').map_or((abi_type, false), |(base, _)| (base, true));

    let sql_type = match base_type {
        "address" => "FixedString(42)",
        "bool" => "Bool",
        "string" => "String",
        t if t.starts_with("bytes") => "String",
        t if t.starts_with("int") || t.starts_with("uint") => {
            let (prefix, size): (&str, usize) = if t.starts_with("int") {
                ("int", t[3..].parse().unwrap_or(256))
            } else {
                ("uint", t[4..].parse().unwrap_or(256))
            };

            let rounded_size = match size {
                0..=8 => 8,
                9..=16 => 16,
                17..=32 => 32,
                33..=64 => 64,
                65..=128 => 128,
                129..=256 => 256,
                _ => 512, // fallback to String
            };

            let int = match rounded_size {
                8 => "Int8",
                16 => "Int16",
                32 => "Int32",
                64 => "Int64",
                128 => "Int128",
                256 => "Int256",
                512 => "String",
                _ => unreachable!(),
            };

            if prefix == "uint" && rounded_size <= 256 {
                &format!("U{}", int)
            } else {
                int
            }
        }
        "tuple" => panic!(
            "Tuple arrays (tuple[]) are not yet supported for ClickHouse storage. \
             This feature is only available for PostgreSQL. \
             Consider using PostgreSQL or excluding events with tuple[] fields."
        ),
        _ => panic!("Unsupported type: {}", base_type),
    };

    // Return the SQL type, appending array brackets if necessary
    if is_array {
        // ClickHouse does not have native array types with specific sizes like PostgreSQL
        // Represent arrays as Array(T) where T is the base type
        format!("Array({})", sql_type)
    } else {
        sql_type.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::solidity_type_to_clickhouse_type;

    #[test]
    fn fixed_size_arrays_map_to_array_columns() {
        assert_eq!(solidity_type_to_clickhouse_type("uint256[2]"), "Array(UInt256)");
        assert_eq!(solidity_type_to_clickhouse_type("uint8[3]"), "Array(UInt8)");
        assert_eq!(solidity_type_to_clickhouse_type("address[2]"), "Array(FixedString(42))");
        assert_eq!(solidity_type_to_clickhouse_type("uint8[]"), "Array(UInt8)");
        assert_eq!(solidity_type_to_clickhouse_type("uint8"), "UInt8");
    }
}
