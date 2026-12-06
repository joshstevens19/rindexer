#![cfg_attr(not(feature = "postgres"), allow(dead_code))]
use crate::{
    abi::{ABIInput, GenerateAbiPropertiesType},
    database::generate::compact_table_name_if_needed,
    helpers::{camel_to_snake, parse_solidity_integer_type},
};

fn generate_columns(inputs: &[ABIInput], property_type: &GenerateAbiPropertiesType) -> Vec<String> {
    ABIInput::generate_abi_name_properties(inputs, property_type, None)
        .into_iter()
        .map(|m| m.value)
        .collect()
}

pub fn generate_columns_with_data_types(inputs: &[ABIInput]) -> Vec<String> {
    generate_columns(inputs, &GenerateAbiPropertiesType::PostgresWithDataTypes)
}

fn generate_columns_names_only(inputs: &[ABIInput]) -> Vec<String> {
    generate_columns(inputs, &GenerateAbiPropertiesType::PostgresColumnsNamesOnly)
}

pub fn generate_column_names_only_with_base_properties(inputs: &[ABIInput]) -> Vec<String> {
    let mut column_names: Vec<String> = vec!["contract_address".to_string()];
    column_names.extend(generate_columns_names_only(inputs));
    column_names.extend(vec![
        "tx_hash".to_string(),
        "block_number".to_string(),
        "block_timestamp".to_string(),
        "block_hash".to_string(),
        "network".to_string(),
        "tx_index".to_string(),
        "log_index".to_string(),
    ]);
    column_names
}

pub fn generate_reorg_block_hashes_table_sql() -> String {
    r#"CREATE TABLE IF NOT EXISTS rindexer_internal.reorg_block_hashes (
        network TEXT NOT NULL,
        block_number BIGINT NOT NULL,
        block_hash CHAR(66) NOT NULL,
        parent_hash CHAR(66) NOT NULL,
        PRIMARY KEY (network, block_number)
    );"#
    .to_string()
}

/// One row per table operation applied to one log. The insert and the
/// arithmetic commit together (`ON CONFLICT DO NOTHING`), so a crash that
/// retries the log does not add or subtract again. `derived_table` and
/// `op_ordinal` are part of the key because one log drives several
/// operations (a transfer both credits `$to` and debits `$from`).
/// `block_number` is not part of the key; a reorg deletes the range so the
/// same log can be applied again if it is re-included.
pub fn generate_table_op_claim_table_sql() -> String {
    // `setup_postgres` also creates the schema. The claim path runs on its
    // own in tests and on a database created before custom tables existed,
    // so the schema has to be created here too.
    r#"CREATE SCHEMA IF NOT EXISTS rindexer_internal;
    CREATE TABLE IF NOT EXISTS rindexer_internal.table_op_claim (
        network VARCHAR(50) NOT NULL,
        tx_hash CHAR(66) NOT NULL,
        log_index BIGINT NOT NULL,
        derived_table VARCHAR(200) NOT NULL,
        op_ordinal INTEGER NOT NULL,
        block_number BIGINT NOT NULL,
        PRIMARY KEY (network, tx_hash, log_index, derived_table, op_ordinal)
    );
    CREATE INDEX IF NOT EXISTS idx_table_op_claim_reorg
        ON rindexer_internal.table_op_claim (network, block_number);"#
        .to_string()
}

pub fn generate_derived_op_log_table_sql() -> String {
    r#"CREATE TABLE IF NOT EXISTS rindexer_internal.derived_op_log (
        id BIGSERIAL PRIMARY KEY,
        derived_table VARCHAR(200) NOT NULL,
        network VARCHAR(50) NOT NULL,
        where_key VARCHAR(500) NOT NULL,
        column_name VARCHAR(100) NOT NULL,
        value NUMERIC NOT NULL,
        block_number BIGINT NOT NULL,
        tx_index INTEGER NOT NULL,
        log_index INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_derived_op_log_reorg
        ON rindexer_internal.derived_op_log (derived_table, column_name, where_key, block_number);"#
        .to_string()
}

pub fn generate_internal_event_table_name(schema_name: &str, event_name: &str) -> String {
    let table_name = format!("{}_{}", schema_name, camel_to_snake(event_name));

    compact_table_name_if_needed(table_name)
}

pub fn generate_internal_event_table_name_no_shorten(
    schema_name: &str,
    event_name: &str,
) -> String {
    format!("{}_{}", schema_name, camel_to_snake(event_name))
}

/// Generate internal table name for tracking cron sync state.
/// Format: {schema_name}_{table_name}_cron_{cron_index}
pub fn generate_internal_cron_table_name(
    schema_name: &str,
    table_name: &str,
    cron_index: usize,
) -> String {
    let table_name = format!("{}_{}_cron_{}", schema_name, camel_to_snake(table_name), cron_index);
    compact_table_name_if_needed(table_name)
}

/// Generate internal table name for tracking cron sync state (without shortening).
#[cfg(feature = "clickhouse")]
pub fn generate_internal_cron_table_name_no_shorten(
    schema_name: &str,
    table_name: &str,
    cron_index: usize,
) -> String {
    format!("{}_{}_cron_{}", schema_name, camel_to_snake(table_name), cron_index)
}

pub struct GenerateInternalFactoryEventTableNameParams {
    pub indexer_name: String,
    pub contract_name: String,
    pub event_name: String,
    pub input_names: Vec<String>,
}

#[allow(clippy::manual_strip)]
pub fn solidity_type_to_db_type(abi_type: &str) -> String {
    // covers dynamic `T[]` and fixed size `T[N]` arrays
    let (base_type, is_array) =
        abi_type.split_once('[').map_or((abi_type, false), |(base, _)| (base, true));

    // Handle tuple arrays as JSONB (both dynamic tuple[] and fixed-size tuple[N])
    // Arrays of tuples cannot be flattened into columns since array length varies
    if abi_type.starts_with("tuple[") {
        return "JSONB".to_string();
    }

    let sql_type = match base_type {
        "address" => "CHAR(42)",
        "bool" => "BOOLEAN",
        "string" => "TEXT",
        t if t.starts_with("bytes") => "BYTEA",
        t if t.starts_with("int") || t.starts_with("uint") => {
            // Handling fixed-size integers (intN and uintN where N can be 8 to 256 in steps of 8)
            let (prefix, size) = parse_solidity_integer_type(t);

            match size {
                8 | 16 => "SMALLINT",
                24 | 32 => "INTEGER",
                40 | 48 | 56 | 64 | 72 | 80 | 88 | 96 | 104 | 112 | 120 | 128 => "NUMERIC",
                136 | 144 | 152 | 160 | 168 | 176 | 184 | 192 | 200 | 208 | 216 | 224 | 232
                | 240 | 248 | 256 => "VARCHAR(78)",
                _ => panic!("Unsupported {prefix}N size: {size}"),
            }
        }
        _ => panic!("Unsupported type: {base_type}"),
    };

    // Return the SQL type, appending array brackets if necessary
    if is_array {
        // CHAR(42)[] does not work nicely with parsers so using
        // TEXT[] works out the box and CHAR(42) doesnt protect much anyway
        // as its already in type Address
        if base_type == "address" {
            return "TEXT[]".to_string();
        }
        format!("{sql_type}[]")
    } else {
        sql_type.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::solidity_type_to_db_type;

    #[test]
    fn fixed_size_arrays_map_to_array_columns() {
        // e.g. Curve AddLiquidity(address,uint256[2],uint256[2],uint256,uint256)
        assert_eq!(solidity_type_to_db_type("uint256[2]"), "VARCHAR(78)[]");
        assert_eq!(solidity_type_to_db_type("uint8[3]"), "SMALLINT[]");
        assert_eq!(solidity_type_to_db_type("address[2]"), "TEXT[]");
        assert_eq!(solidity_type_to_db_type("bool[4]"), "BOOLEAN[]");
        assert_eq!(solidity_type_to_db_type("uint256[]"), "VARCHAR(78)[]");
        assert_eq!(solidity_type_to_db_type("uint256"), "VARCHAR(78)");
    }
}
