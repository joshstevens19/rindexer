use std::{borrow::Cow, collections::HashMap, collections::HashSet, fs, path::Path};

use alloy::rpc::types::Topic;
use alloy::{
    primitives::{Address, U64},
    rpc::types::ValueOrArray,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::core::{deserialize_option_u64_from_string, serialize_option_u64_as_string};
use crate::event::contract_setup::FactoryDetails;
use crate::helpers::parse_topic;
use crate::{
    event::contract_setup::{
        AddressDetails, ContractEventMapping, FilterDetails, IndexingContractSetup,
    },
    helpers::get_full_path,
    manifest::{chat::ChatConfig, stream::StreamsConfig},
    types::single_or_array::StringOrArray,
};

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct EventInputIndexedFilters {
    pub event_name: String,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_1: Option<Vec<String>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_2: Option<Vec<String>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_3: Option<Vec<String>>,
}

impl From<EventInputIndexedFilters> for [Topic; 4] {
    fn from(input: EventInputIndexedFilters) -> Self {
        let mut topics: [Topic; 4] = Default::default();

        if let Some(indexed_1) = &input.indexed_1 {
            topics[1] = indexed_1.iter().map(|i| parse_topic(i)).collect::<Vec<_>>().into();
        }
        if let Some(indexed_2) = &input.indexed_2 {
            topics[2] = indexed_2.iter().map(|i| parse_topic(i)).collect::<Vec<_>>().into();
        }
        if let Some(indexed_3) = &input.indexed_3 {
            topics[3] = indexed_3.iter().map(|i| parse_topic(i)).collect::<Vec<_>>().into();
        }

        topics
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct FilterDetailsYaml {
    pub event_name: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct FactoryDetailsYaml {
    pub name: String,

    pub address: ValueOrArray<Address>,

    pub event_name: String,

    pub input_name: ValueOrArray<String>,

    pub abi: String,
}

impl FactoryDetailsYaml {
    pub fn input_names(&self) -> Vec<String> {
        match &self.input_name {
            ValueOrArray::Value(name) => vec![name.clone()],
            ValueOrArray::Array(names) => names.clone(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ContractDetails {
    pub network: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<ValueOrArray<Address>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<ValueOrArray<FilterDetailsYaml>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexed_filters: Option<Vec<EventInputIndexedFilters>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory: Option<FactoryDetailsYaml>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub start_block: Option<U64>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub end_block: Option<U64>,
}

impl ContractDetails {
    pub fn indexing_contract_setup(&self, project_path: &Path) -> IndexingContractSetup {
        if let Some(address) = &self.address {
            IndexingContractSetup::Address(AddressDetails {
                address: address.clone(),
                indexed_filters: self.indexed_filters.clone(),
            })
        } else if let Some(factory) = &self.factory {
            IndexingContractSetup::Factory(
                FactoryDetails::from_abi(
                    project_path,
                    factory.abi.clone(),
                    factory.name.clone(),
                    factory.address.clone(),
                    factory.event_name.clone(),
                    factory.input_name.clone(),
                    self.indexed_filters.clone(),
                )
                .unwrap_or_else(|_| panic!("Could not parse ABI from path: {}", factory.abi)),
            )
        } else if let Some(filter) = &self.filter {
            match filter {
                ValueOrArray::Value(filter) => IndexingContractSetup::Filter(FilterDetails {
                    events: ValueOrArray::Value(filter.event_name.clone()),
                    indexed_filters: self.indexed_filters.as_ref().and_then(|f| f.first().cloned()),
                }),
                ValueOrArray::Array(filters) => IndexingContractSetup::Filter(FilterDetails {
                    events: ValueOrArray::Array(
                        filters.iter().map(|f| f.event_name.clone()).collect(),
                    ),
                    indexed_filters: self.indexed_filters.as_ref().and_then(|f| f.first().cloned()),
                }),
            }
        } else {
            panic!("Contract details must have an address, factory or filter");
        }
    }

    pub fn address(&self) -> Option<&ValueOrArray<Address>> {
        if let Some(address) = &self.address {
            return Some(address);
        }
        None
    }

    pub fn new_with_address(
        network: String,
        address: ValueOrArray<Address>,
        indexed_filters: Option<Vec<EventInputIndexedFilters>>,
        start_block: Option<U64>,
        end_block: Option<U64>,
    ) -> Self {
        Self {
            network,
            address: Some(address),
            filter: None,
            indexed_filters,
            factory: None,
            start_block,
            end_block,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SimpleEventOrContractEvent {
    SimpleEvent(String),
    ContractEvent(ContractEventMapping),
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DependencyEventTreeYaml {
    pub events: Vec<SimpleEventOrContractEvent>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<Box<DependencyEventTreeYaml>>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DependencyEventTree {
    pub contract_events: Vec<ContractEventMapping>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<Box<DependencyEventTree>>,
}

impl DependencyEventTree {
    pub fn collect_dependency_events(&self) -> Vec<ContractEventMapping> {
        let mut dependencies = Vec::new();

        dependencies.extend(self.contract_events.clone());

        if let Some(children) = &self.then {
            dependencies.extend(children.collect_dependency_events());
        }

        dependencies
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ContractEventDeserializer {
    String(String),
    Struct(ContractEvent),
}

fn deserialize_events<'de, D>(deserializer: D) -> Result<Option<Vec<ContractEvent>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let defs = Vec::<ContractEventDeserializer>::deserialize(deserializer)?;
    Ok(Some(
        defs.into_iter()
            .map(|def| match def {
                ContractEventDeserializer::String(s) => ContractEvent { name: s, timestamps: None },
                ContractEventDeserializer::Struct(ev) => ev,
            })
            .collect(),
    ))
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ContractEvent {
    /// The name of the event.
    pub name: String,
    /// Enable or disable timestamps for the event. This will override the global timestamp
    /// setting with either the true or false state if set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamps: Option<bool>,
}

// ============================================================================
// Tables (Custom Aggregation Tables)
// ============================================================================

/// Auto-injected column names for custom tables.
/// These columns are automatically added to all custom tables and managed by rindexer.
pub mod injected_columns {
    /// Unique sequence ID computed from block_number, tx_index, and log_index.
    /// Formula: block_number * 100_000_000 + tx_index * 100_000 + log_index
    /// Used for deterministic ordering and deduplication in ReplacingMergeTree.
    pub const RINDEXER_SEQUENCE_ID: &str = "rindexer_sequence_id";

    /// Auto-incrementing ID for insert-only tables (BIGSERIAL in PostgreSQL).
    /// Used as primary key for tables that only use INSERT operations.
    /// Always `1` in tables with one row for all networks, which have no other key.
    pub const RINDEXER_ID: &str = "rindexer_id";

    /// The block number of the event that last updated this row.
    pub const BLOCK_NUMBER: &str = "rindexer_block_number";

    /// The block timestamp of the event that last updated this row.
    pub const BLOCK_TIMESTAMP: &str = "rindexer_block_timestamp";

    /// The transaction hash of the event that last updated this row.
    pub const TX_HASH: &str = "rindexer_tx_hash";

    /// The block hash of the event that last updated this row.
    pub const BLOCK_HASH: &str = "rindexer_block_hash";

    /// The contract address that emitted the event.
    pub const CONTRACT_ADDRESS: &str = "rindexer_contract_address";
}

/// Computes a unique sequence ID from block number, transaction index, and log index.
/// This provides deterministic ordering for events within and across blocks.
///
/// Formula: block_number * 100_000_000 + tx_index * 100_000 + log_index
///
/// This allows for:
/// - Up to 100,000 transactions per block
/// - Up to 100,000 logs per transaction
pub fn compute_sequence_id(block_number: u64, tx_index: u64, log_index: u64) -> u128 {
    (block_number as u128) * 100_000_000 + (tx_index as u128) * 100_000 + log_index as u128
}

/// Defines a custom table for aggregated indexing.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Table {
    /// The table name (will be prefixed with {indexer}_{contract}_)
    pub name: String,

    /// If true, this is a global/aggregate table with a single row per network.
    /// Global tables don't require a `where` clause in operations - the primary key
    /// is just `network`, giving one row per network for aggregate counters.
    #[serde(default)]
    pub global: bool,

    /// If true, this table aggregates data across all networks.
    /// The `network` column will NOT be created, and data from all chains
    /// contributes to the same rows. Use this for cross-chain aggregation
    /// like total token balance across Ethereum, Arbitrum, Optimism, etc.
    #[serde(default)]
    pub cross_chain: bool,

    /// Column definitions for the table
    pub columns: Vec<TableColumn>,

    /// Event-to-table mappings. Optional if using cron triggers only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<TableEventMapping>,

    /// Cron-triggered operations. Optional if using event triggers only.
    /// Tables can have events, cron, or both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<Vec<TableCronMapping>>,

    /// Whether to include the `rindexer_block_timestamp` column.
    /// Default is false - the column will not be created.
    /// When true, the column is created as `TIMESTAMPTZ NOT NULL` and rindexer will
    /// fetch the block timestamp from the RPC if not available in the event metadata.
    /// Note: This may impact indexing performance as it requires additional RPC calls.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timestamp: bool,

    /// Optional database/schema override for this table.
    /// When set, this table is created in the specified database (CH) or schema (PG)
    /// instead of the default `{indexer_name}_{contract_name}` schema.
    /// Useful for directing custom tables from multiple contracts into a shared database
    /// (e.g., `database: indexer` puts all activities_raw tables in `indexer.activities_raw`).
    /// Raw event tables are NOT affected — they always use the per-contract schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

impl Table {
    /// Returns true if this table has at least one trigger (event or cron).
    pub fn has_triggers(&self) -> bool {
        !self.events.is_empty() || self.has_cron()
    }

    /// Returns true if this table has cron triggers.
    pub fn has_cron(&self) -> bool {
        self.cron.as_ref().is_some_and(|c| !c.is_empty())
    }

    /// Returns true if all operations in this table are Insert type.
    /// Insert-only tables use rindexer_sequence_id as primary key.
    pub fn is_insert_only(&self) -> bool {
        let ops: Vec<_> = self.all_operations().collect();
        !ops.is_empty() && ops.iter().all(|op| op.operation_type == OperationType::Insert)
    }

    /// Get all operations (from both events and cron).
    pub fn all_operations(&self) -> impl Iterator<Item = &TableOperation> {
        let event_ops = self.events.iter().flat_map(|e| e.operations.iter());
        let cron_ops =
            self.cron.iter().flat_map(|crons| crons.iter().flat_map(|c| c.operations.iter()));
        event_ops.chain(cron_ops)
    }

    /// Whether the table has one row for all networks: no `network` column and no `where` column
    /// to identify it.
    pub fn is_single_row(&self) -> bool {
        self.global && self.cross_chain
    }

    /// Get all primary key column names derived from `where` clauses.
    /// Primary key = all unique column names used in `where` across all operations.
    pub fn primary_key_columns(&self) -> Vec<&str> {
        let mut pk_columns: Vec<&str> = Vec::new();
        for operation in self.all_operations() {
            for column_name in operation.where_clause.keys() {
                if !pk_columns.contains(&column_name.as_str()) {
                    pk_columns.push(column_name.as_str());
                }
            }
        }
        pk_columns
    }

    /// Check if a column is part of the primary key (used in any where clause)
    pub fn is_primary_key_column(&self, column_name: &str) -> bool {
        self.all_operations().any(|op| op.where_clause.contains_key(column_name))
    }

    /// Validate that all operations use the same where clause columns.
    /// Returns an error message if inconsistent.
    /// For global tables, where clause is optional (primary key is just network).
    /// For Insert operations, where clause is optional (uses rindexer_sequence_id).
    pub fn validate_where_columns(&self) -> Result<(), String> {
        // Global tables don't need where clauses - they have one row per network
        if self.global {
            // Verify all operations have empty where clauses for global tables
            for operation in self.all_operations() {
                if !operation.where_clause.is_empty() {
                    return Err(format!(
                        "Global table '{}' should not have 'where' clauses. \
                         Global tables have a single row per network.",
                        self.name
                    ));
                }
                // Global tables should not use insert - they're single-row aggregates
                if operation.operation_type == OperationType::Insert {
                    return Err(format!(
                        "Global table '{}' cannot use 'insert' operation type. \
                         Global tables maintain a single row per network - use 'upsert' instead. \
                         For time-series data that inserts new rows, remove 'global: true'.",
                        self.name
                    ));
                }
            }
            return Ok(());
        }

        let mut expected_columns: Option<Vec<String>> = None;
        let mut has_non_insert_operations = false;

        for operation in self.all_operations() {
            // Insert operations don't require where clauses - each row is unique via sequence_id
            if operation.operation_type == OperationType::Insert {
                // Insert operations should NOT have where clauses
                if !operation.where_clause.is_empty() {
                    return Err(format!(
                        "Insert operation in table '{}' should not have a 'where' clause. \
                         Insert always creates new rows (identified by rindexer_sequence_id).",
                        self.name
                    ));
                }
                continue;
            }

            has_non_insert_operations = true;
            let mut op_columns: Vec<String> = operation.where_clause.keys().cloned().collect();
            op_columns.sort();

            match &expected_columns {
                None => expected_columns = Some(op_columns),
                Some(expected) => {
                    if &op_columns != expected {
                        return Err(format!(
                            "Inconsistent 'where' columns in table '{}'. \
                             Expected {:?} but found {:?}. \
                             All operations must use the same where columns.",
                            self.name, expected, op_columns
                        ));
                    }
                }
            }
        }

        // Only require where columns if there are non-insert operations
        if has_non_insert_operations
            && (expected_columns.is_none() || expected_columns.as_ref().unwrap().is_empty())
        {
            return Err(format!(
                "Table '{}' has no 'where' clause in upsert/update/delete operations. \
                 At least one column must be specified in 'where' to identify rows. \
                 For single-row aggregate tables, use 'global: true' instead. \
                 For time-series data, use 'type: insert' which doesn't require 'where'.",
                self.name
            ));
        }

        Ok(())
    }

    /// Validates that `$null` values are only used on columns marked as `nullable: true`.
    ///
    /// # Returns
    /// Ok(()) if all `$null` usages are valid, Err with description otherwise.
    pub fn validate_null_values(&self) -> Result<(), String> {
        // Build a set of nullable column names for quick lookup
        let nullable_columns: HashSet<&str> =
            self.columns.iter().filter(|c| c.nullable).map(|c| c.name.as_str()).collect();

        // Check all operations for $null values
        for operation in self.all_operations() {
            // Check where clause values
            for (column_name, value) in &operation.where_clause {
                if value == "$null" && !nullable_columns.contains(column_name.as_str()) {
                    return Err(format!(
                        "Cannot use '$null' for column '{}' in table '{}' because it is not nullable. \
                         Add 'nullable: true' to the column definition to allow NULL values.",
                        column_name, self.name
                    ));
                }
            }

            // Check set clause values
            for set_col in &operation.set {
                let effective_value = set_col.effective_value();
                if effective_value == "$null" && !nullable_columns.contains(set_col.column.as_str())
                {
                    return Err(format!(
                        "Cannot use '$null' for column '{}' in table '{}' because it is not nullable. \
                         Add 'nullable: true' to the column definition to allow NULL values.",
                        set_col.column, self.name
                    ));
                }
            }
        }

        Ok(())
    }

    /// Validates that all non-nullable columns without defaults are set in operations.
    ///
    /// For insert operations, every non-nullable column must either:
    /// - Be set in the operation
    /// - Have a default value
    /// - Be nullable
    /// - Be an auto-generated column (rindexer_sequence_id, network, timestamp columns)
    ///
    /// # Returns
    /// Ok(()) if all required columns are set, Err with description otherwise.
    pub fn validate_required_columns(&self) -> Result<(), String> {
        // Auto-generated columns that don't need to be set
        let auto_columns: HashSet<&str> = [
            "rindexer_sequence_id",
            "network",
            "rindexer_block_number",
            "rindexer_block_hash",
            "rindexer_tx_hash",
            "rindexer_tx_index",
            "rindexer_log_index",
            "rindexer_contract_address",
            "rindexer_block_timestamp",
        ]
        .into_iter()
        .collect();

        // Columns that have defaults or are nullable don't need to be set
        let optional_columns: HashSet<&str> = self
            .columns
            .iter()
            .filter(|c| c.nullable || c.default.is_some())
            .map(|c| c.name.as_str())
            .collect();

        // For each insert operation, check that all required columns are set
        for event_mapping in &self.events {
            for operation in &event_mapping.operations {
                if operation.operation_type == OperationType::Insert {
                    let set_columns: HashSet<&str> =
                        operation.set.iter().map(|s| s.column.as_str()).collect();

                    for column in &self.columns {
                        let col_name = column.name.as_str();

                        // Skip if it's auto-generated, optional, or already set
                        if auto_columns.contains(col_name)
                            || optional_columns.contains(col_name)
                            || set_columns.contains(col_name)
                        {
                            continue;
                        }

                        return Err(format!(
                            "Column '{}' in table '{}' is not nullable and has no default value, \
                             but is not set in the insert operation for event '{}'. \
                             Either set the column, add a default value, or mark it as nullable.",
                            col_name, self.name, event_mapping.event
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    /// Resolve column types from the event ABI.
    ///
    /// This method looks at all operations to find value sources for each column and
    /// infers the type from:
    /// - Event field references ($fieldname or $tuple.nested.field) -> ABI type
    /// - Transaction metadata ($block_number, $tx_hash, etc.) -> known types
    /// - Literal values -> requires explicit type (error if missing)
    ///
    /// # Arguments
    /// * `event_abi_types` - Map of event_name -> field_name -> solidity_type
    ///
    /// # Returns
    /// Ok(()) if all types could be resolved, Err with description otherwise.
    pub fn resolve_column_types(
        &mut self,
        event_abi_types: &HashMap<String, HashMap<String, String>>,
    ) -> Result<(), String> {
        // Build a map of column_name -> inferred_type for each column
        let mut inferred_types: HashMap<String, ColumnType> = HashMap::new();

        // Iterate through all events and operations to find value sources
        for event_mapping in &self.events {
            let event_types = event_abi_types.get(&event_mapping.event);

            for operation in &event_mapping.operations {
                // Check where clause columns
                for (column_name, value_ref) in &operation.where_clause {
                    if let Some(inferred) = Self::infer_type_from_value(value_ref, event_types) {
                        inferred_types.entry(column_name.clone()).or_insert(inferred);
                    }
                }

                // Check set columns
                for set_col in &operation.set {
                    let effective_value = set_col.effective_value();
                    if !effective_value.is_empty() {
                        if let Some(inferred) =
                            Self::infer_type_from_value(effective_value, event_types)
                        {
                            inferred_types.entry(set_col.column.clone()).or_insert(inferred);
                        }
                    }
                }
            }
        }

        // Now apply the inferred types to columns that don't have explicit types
        for column in &mut self.columns {
            if column.column_type.is_none() {
                if let Some(inferred) = inferred_types.get(&column.name) {
                    column.column_type = Some(inferred.clone());
                } else {
                    // Check if column has a default value - we can try to infer from that
                    if let Some(default) = &column.default {
                        // Try to infer from the default value pattern
                        if default == "0" || default.parse::<u64>().is_ok() {
                            column.column_type = Some(ColumnType::Uint256);
                        } else if default == "true" || default == "false" {
                            column.column_type = Some(ColumnType::Bool);
                        } else if default.starts_with("0x") && default.len() == 42 {
                            column.column_type = Some(ColumnType::Address);
                        } else {
                            column.column_type = Some(ColumnType::String);
                        }
                    } else {
                        return Err(format!(
                            "Cannot infer type for column '{}' in table '{}'. \
                             Please specify the type explicitly.",
                            column.name, self.name
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    /// Infer the column type from a value reference.
    fn infer_type_from_value(
        value_ref: &str,
        event_types: Option<&HashMap<String, String>>,
    ) -> Option<ColumnType> {
        if Self::value_contains_arithmetic(value_ref) {
            return Some(ColumnType::Uint256);
        }

        if value_ref.starts_with("$if(") {
            return Some(ColumnType::String);
        }

        if let Some(field_name) = value_ref.strip_prefix('$') {
            // Check for tx metadata fields first
            if let Some(column_type) = ColumnType::from_tx_metadata_field(field_name) {
                return Some(column_type);
            }

            // Check event ABI types
            if let Some(event_types) = event_types {
                // Handle nested fields like $data.amount - use the root field's type
                // (for tuples, we'd need the full ABI to resolve nested types)
                let root_field = field_name.split('.').next().unwrap_or(field_name);
                if let Some(solidity_type) = event_types.get(root_field) {
                    return ColumnType::from_solidity_type(solidity_type);
                }
            }
        }

        // Literal values - can't infer without explicit type
        None
    }

    /// Check if a value contains arithmetic operators (*, /, ^, +, -).
    fn value_contains_arithmetic(value: &str) -> bool {
        value.contains('$')
            && value
                .chars()
                .enumerate()
                .any(|(i, c)| c == '*' || c == '/' || c == '^' || ((c == '+' || c == '-') && i > 0))
    }
}

/// A single column in a table.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TableColumn {
    /// Column name
    pub name: String,

    /// Data type. Optional - if not specified, will be inferred from the event ABI
    /// when the column value references an event field ($fieldname) or tx metadata.
    /// Required for literal values.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub column_type: Option<ColumnType>,

    /// Whether this column allows NULL values.
    /// Default is false (NOT NULL) for data integrity.
    /// Set to true to allow NULL values.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nullable: bool,

    /// Default value for new rows (as a string)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
}

impl TableColumn {
    /// Get the resolved column type.
    ///
    /// # Panics
    /// Panics if the column type has not been resolved. Call `Table::resolve_column_types`
    /// before using this method.
    pub fn resolved_type(&self) -> &ColumnType {
        self.column_type
            .as_ref()
            .expect("Column type not resolved. Call resolve_column_types() first.")
    }
}

/// Supported column types for tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    // Integer types
    Uint8,
    Uint16,
    Uint32,
    Uint64,
    Uint128,
    Uint256,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    Int256,

    // Address
    Address,

    // Bytes types
    Bytes,
    Bytes32,

    // Other types
    String,
    Bool,
    Timestamp,

    // Array type (wraps any base type)
    Array(Box<ColumnType>),
}

// Custom serde implementation to handle array syntax like "address[]"
impl<'de> serde::Deserialize<'de> for ColumnType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        ColumnType::from_type_string(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("Unknown column type: {}", s)))
    }
}

impl serde::Serialize for ColumnType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_type_string())
    }
}

impl ColumnType {
    /// Convert to PostgreSQL type
    pub fn to_postgres_type(&self) -> String {
        match self {
            ColumnType::Uint8 | ColumnType::Int8 => "SMALLINT".to_string(),
            ColumnType::Uint16 | ColumnType::Int16 => "SMALLINT".to_string(),
            ColumnType::Uint32 | ColumnType::Int32 => "INTEGER".to_string(),
            ColumnType::Uint64 | ColumnType::Int64 => "BIGINT".to_string(),
            ColumnType::Uint128 | ColumnType::Int128 | ColumnType::Uint256 | ColumnType::Int256 => {
                "NUMERIC".to_string()
            }
            ColumnType::Address => "CHAR(42)".to_string(),
            ColumnType::Bytes | ColumnType::Bytes32 => "BYTEA".to_string(),
            ColumnType::String => "TEXT".to_string(),
            ColumnType::Bool => "BOOLEAN".to_string(),
            ColumnType::Timestamp => "TIMESTAMPTZ".to_string(),
            ColumnType::Array(inner) => {
                // Use TEXT[] for address arrays (CHAR(42)[] doesn't work well with parsers)
                if **inner == ColumnType::Address {
                    "TEXT[]".to_string()
                } else {
                    format!("{}[]", inner.to_postgres_type())
                }
            }
        }
    }

    /// Convert to ClickHouse type.
    /// Uses native CH types matching `solidity_type_to_clickhouse_type()` for raw event tables.
    pub fn to_clickhouse_type(&self) -> String {
        match self {
            ColumnType::Uint8 => "UInt8".to_string(),
            ColumnType::Uint16 => "UInt16".to_string(),
            ColumnType::Uint32 => "UInt32".to_string(),
            ColumnType::Uint64 => "UInt64".to_string(),
            ColumnType::Uint128 => "UInt128".to_string(),
            ColumnType::Uint256 => "UInt256".to_string(),
            ColumnType::Int8 => "Int8".to_string(),
            ColumnType::Int16 => "Int16".to_string(),
            ColumnType::Int32 => "Int32".to_string(),
            ColumnType::Int64 => "Int64".to_string(),
            ColumnType::Int128 => "Int128".to_string(),
            ColumnType::Int256 => "Int256".to_string(),
            ColumnType::Address => "FixedString(42)".to_string(),
            ColumnType::Bytes | ColumnType::Bytes32 => "String".to_string(),
            ColumnType::String => "String".to_string(),
            ColumnType::Bool => "Bool".to_string(),
            ColumnType::Timestamp => "DateTime('UTC')".to_string(),
            ColumnType::Array(inner) => format!("Array({})", inner.to_clickhouse_type()),
        }
    }

    /// Parse from a type string (used for YAML deserialization)
    pub fn from_type_string(s: &str) -> Option<Self> {
        let is_array = s.ends_with("[]");
        let base_type = s.trim_end_matches("[]");

        let base = match base_type {
            "uint8" => ColumnType::Uint8,
            "uint16" => ColumnType::Uint16,
            "uint32" => ColumnType::Uint32,
            "uint64" => ColumnType::Uint64,
            "uint128" => ColumnType::Uint128,
            "uint256" => ColumnType::Uint256,
            "int8" => ColumnType::Int8,
            "int16" => ColumnType::Int16,
            "int32" => ColumnType::Int32,
            "int64" => ColumnType::Int64,
            "int128" => ColumnType::Int128,
            "int256" => ColumnType::Int256,
            "address" => ColumnType::Address,
            "bytes" => ColumnType::Bytes,
            "bytes32" => ColumnType::Bytes32,
            "string" => ColumnType::String,
            "bool" => ColumnType::Bool,
            "timestamp" => ColumnType::Timestamp,
            _ => return None,
        };

        if is_array {
            Some(ColumnType::Array(Box::new(base)))
        } else {
            Some(base)
        }
    }

    /// Convert to type string (used for YAML serialization)
    pub fn to_type_string(&self) -> String {
        match self {
            ColumnType::Uint8 => "uint8".to_string(),
            ColumnType::Uint16 => "uint16".to_string(),
            ColumnType::Uint32 => "uint32".to_string(),
            ColumnType::Uint64 => "uint64".to_string(),
            ColumnType::Uint128 => "uint128".to_string(),
            ColumnType::Uint256 => "uint256".to_string(),
            ColumnType::Int8 => "int8".to_string(),
            ColumnType::Int16 => "int16".to_string(),
            ColumnType::Int32 => "int32".to_string(),
            ColumnType::Int64 => "int64".to_string(),
            ColumnType::Int128 => "int128".to_string(),
            ColumnType::Int256 => "int256".to_string(),
            ColumnType::Address => "address".to_string(),
            ColumnType::Bytes => "bytes".to_string(),
            ColumnType::Bytes32 => "bytes32".to_string(),
            ColumnType::String => "string".to_string(),
            ColumnType::Bool => "bool".to_string(),
            ColumnType::Timestamp => "timestamp".to_string(),
            ColumnType::Array(inner) => format!("{}[]", inner.to_type_string()),
        }
    }

    /// Infer column type from a Solidity ABI type string (e.g., "uint256", "address", "address[]").
    pub fn from_solidity_type(solidity_type: &str) -> Option<Self> {
        // covers dynamic `T[]` and fixed size `T[N]` arrays
        let (base_type, is_array) =
            solidity_type.split_once('[').map_or((solidity_type, false), |(base, _)| (base, true));

        let base = match base_type {
            "address" => ColumnType::Address,
            "bool" => ColumnType::Bool,
            "string" => ColumnType::String,
            "bytes" => ColumnType::Bytes,
            "bytes32" => ColumnType::Bytes32,
            t if t.starts_with("bytes") => ColumnType::Bytes,
            "uint8" => ColumnType::Uint8,
            "uint16" => ColumnType::Uint16,
            "uint24" | "uint32" => ColumnType::Uint32,
            "uint40" | "uint48" | "uint56" | "uint64" => ColumnType::Uint64,
            "uint72" | "uint80" | "uint88" | "uint96" | "uint104" | "uint112" | "uint120"
            | "uint128" => ColumnType::Uint128,
            t if t.starts_with("uint") => ColumnType::Uint256,
            "int8" => ColumnType::Int8,
            "int16" => ColumnType::Int16,
            "int24" | "int32" => ColumnType::Int32,
            "int40" | "int48" | "int56" | "int64" => ColumnType::Int64,
            "int72" | "int80" | "int88" | "int96" | "int104" | "int112" | "int120" | "int128" => {
                ColumnType::Int128
            }
            t if t.starts_with("int") => ColumnType::Int256,
            _ => return None,
        };

        if is_array {
            Some(ColumnType::Array(Box::new(base)))
        } else {
            Some(base)
        }
    }

    /// Get the column type for transaction metadata fields.
    /// All metadata fields are prefixed with rindexer_ to avoid conflicts with event fields.
    pub fn from_tx_metadata_field(field_name: &str) -> Option<Self> {
        Some(match field_name {
            "rindexer_block_number" => ColumnType::Uint64,
            "rindexer_block_timestamp" => ColumnType::Timestamp,
            // tx_hash and block_hash are stored as hex strings for readability
            "rindexer_tx_hash" => ColumnType::String,
            "rindexer_block_hash" => ColumnType::String,
            "rindexer_contract_address" => ColumnType::Address,
            "rindexer_log_index" => ColumnType::Uint256,
            "rindexer_tx_index" => ColumnType::Uint64,
            _ => return None,
        })
    }
}

/// Specifies an array to iterate over and the alias to use for each element.
/// Format in YAML: "$arrayField as alias" (e.g., "$ids as id")
#[derive(Debug, Clone)]
pub struct IterateBinding {
    /// The event field containing the array (e.g., "ids" from "$ids")
    pub array_field: String,
    /// The alias to use for each element (e.g., "id")
    pub alias: String,
}

impl IterateBinding {
    /// Parse a binding from string format: "$field as alias"
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        let parts: Vec<&str> = s.split(" as ").collect();
        if parts.len() != 2 {
            return None;
        }
        let array_field = parts[0].trim();
        let alias = parts[1].trim();

        // Array field must start with $
        if !array_field.starts_with('$') {
            return None;
        }

        Some(Self {
            array_field: array_field[1..].to_string(), // Remove the $ prefix
            alias: alias.to_string(),
        })
    }
}

impl Serialize for IterateBinding {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&format!("${} as {}", self.array_field, self.alias))
    }
}

impl<'de> Deserialize<'de> for IterateBinding {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).ok_or_else(|| {
            serde::de::Error::custom(format!(
                "Invalid iterate binding '{}'. Expected format: '$field as alias'",
                s
            ))
        })
    }
}

/// Maps an event to operations on a table.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TableEventMapping {
    /// The event name (must exist in contract ABI)
    pub event: String,

    /// Optional array iteration - execute operations once per array element.
    /// Specify one or more parallel arrays to iterate over.
    /// Format: ["$arrayField as alias", "$anotherArray as anotherAlias"]
    ///
    /// Example for ERC1155 TransferBatch:
    /// ```yaml
    /// iterate:
    ///   - "$ids as token_id"
    ///   - "$values as amount"
    /// ```
    /// This will execute operations for each (token_id, amount) pair.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub iterate: Vec<IterateBinding>,

    /// Operations to perform when this event is received
    pub operations: Vec<TableOperation>,
}

/// Cron-triggered operations for a table.
/// Allows operations to run on a time-based schedule instead of (or in addition to) events.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TableCronMapping {
    /// Simple interval like "5m", "1h", "30s", "1d".
    /// Either `interval` or `schedule` must be specified, but not both.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval: Option<String>,

    /// Cron expression like "*/5 * * * *".
    /// Either `interval` or `schedule` must be specified, but not both.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,

    /// Optional network filter - if omitted, runs on all networks defined in contract details.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,

    /// Starting block for historical sync.
    /// If specified, the cron will replay operations from this block forward
    /// before running live. Similar to event indexing start_block.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub start_block: Option<U64>,

    /// Ending block for historical sync.
    /// If specified, the cron will stop after reaching this block and will NOT
    /// continue with live cron execution. Use "latest" or a block number.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub end_block: Option<U64>,

    /// Block interval for historical sync.
    /// How many blocks between each cron execution during historical sync.
    /// If not specified, the cron will run at every block.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_u64_from_string",
        serialize_with = "serialize_option_u64_as_string"
    )]
    pub block_interval: Option<U64>,

    /// Operations to perform on each cron tick.
    /// Note: Event fields ($from, $to, etc.) are NOT available in cron operations.
    /// Available: $call(...), $contract, $rindexer_block_number, $rindexer_timestamp, literals.
    pub operations: Vec<TableOperation>,
}

/// Parse interval string like "5m", "1h", "30s", "1d" into Duration.
///
/// Supported units:
/// - `s` - seconds (e.g., "30s" = 30 seconds)
/// - `m` - minutes (e.g., "5m" = 5 minutes)
/// - `h` - hours (e.g., "1h" = 1 hour)
/// - `d` - days (e.g., "1d" = 1 day)
pub fn parse_interval(interval: &str) -> Result<std::time::Duration, String> {
    let interval = interval.trim();
    if interval.is_empty() {
        return Err("Interval cannot be empty".to_string());
    }

    // Find where the numeric part ends
    let split_idx = interval.chars().position(|c| !c.is_ascii_digit()).ok_or_else(|| {
        format!("Invalid interval '{}': no unit specified. Use s/m/h/d", interval)
    })?;

    let (num_str, unit) = interval.split_at(split_idx);
    let num: u64 = num_str.parse().map_err(|_| format!("Invalid interval number: {}", num_str))?;

    if num == 0 {
        return Err("Interval must be greater than 0".to_string());
    }

    match unit {
        "s" => Ok(std::time::Duration::from_secs(num)),
        "m" => Ok(std::time::Duration::from_secs(num * 60)),
        "h" => Ok(std::time::Duration::from_secs(num * 60 * 60)),
        "d" => Ok(std::time::Duration::from_secs(num * 60 * 60 * 24)),
        _ => Err(format!(
            "Invalid interval unit: '{}'. Use s (seconds), m (minutes), h (hours), or d (days)",
            unit
        )),
    }
}

/// A single operation to perform when an event is received.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TableOperation {
    /// The type of operation
    #[serde(rename = "type")]
    pub operation_type: OperationType,

    /// Columns to match for finding/creating the row (column_name -> event_field or literal).
    /// Required for regular tables, must be empty for global tables.
    #[serde(rename = "where", default, skip_serializing_if = "HashMap::is_empty")]
    pub where_clause: HashMap<String, String>,

    /// Conditional expression - only execute this operation if the condition evaluates to true.
    /// Use `if` for clearer intent (recommended) or `filter` (legacy alias).
    ///
    /// Supports complex expressions with && (and), || (or), comparisons (>, <, >=, <=, ==, !=),
    /// arithmetic (+, -, *, /), nested field access (data.amount), and more.
    ///
    /// Example: "from != to && value > 0"
    /// Example: "value > balance * 2"
    #[serde(rename = "if", skip_serializing_if = "Option::is_none")]
    pub if_condition: Option<String>,

    /// Legacy alias for `if`. Use `if` for new configurations.
    /// If both `if` and `filter` are specified, `if` takes precedence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,

    /// Columns to set/update (optional for delete operations)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set: Vec<SetColumn>,
}

impl TableOperation {
    /// Returns the condition expression (from `if` or `filter` field).
    /// The `if` field takes precedence if both are specified.
    pub fn condition(&self) -> Option<&str> {
        self.if_condition.as_deref().or(self.filter.as_deref())
    }
}

/// The type of database operation.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OperationType {
    /// Insert or update row (creates if not exists)
    Upsert,
    /// Insert a new row (for time-series/history data)
    Insert,
    /// Update existing row only
    Update,
    /// Delete row
    Delete,
}

/// A column to set/update in an operation.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SetColumn {
    /// The column name to update
    pub column: String,

    /// The action to perform
    pub action: SetAction,

    /// The value (event field reference with $ prefix, or literal).
    /// Optional for increment/decrement actions (defaults to 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

impl SetColumn {
    /// Get the effective value for this set column.
    /// Returns "1" for increment/decrement if no value specified.
    pub fn effective_value(&self) -> &str {
        match &self.value {
            Some(v) => v.as_str(),
            None if self.action.is_counter_action() => "1",
            None => "",
        }
    }

    /// Check if value is an event field reference (starts with $)
    pub fn is_event_field_reference(&self) -> bool {
        self.effective_value().starts_with('$')
    }

    /// Get the event field name (without $ prefix)
    pub fn event_field_name(&self) -> Option<&str> {
        let value = self.effective_value();
        value.strip_prefix('$')
    }
}

/// Action to perform when setting a column value.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SetAction {
    /// Replace the existing value
    Set,
    /// Add to the existing value
    Add,
    /// Subtract from the existing value
    Subtract,
    /// Keep the maximum (higher) value
    Max,
    /// Keep the minimum (lower) value
    Min,
    /// Increment by 1 (shorthand for add with value "1")
    Increment,
    /// Decrement by 1 (shorthand for subtract with value "1")
    Decrement,
}

impl SetAction {
    /// Returns true if this action doesn't require a value (increment/decrement)
    pub fn is_counter_action(&self) -> bool {
        matches!(self, SetAction::Increment | SetAction::Decrement)
    }

    /// Returns the reverse action for reorg rollback, or None if not reversible.
    pub fn reverse(&self) -> Option<SetAction> {
        match self {
            SetAction::Add => Some(SetAction::Subtract),
            SetAction::Subtract => Some(SetAction::Add),
            SetAction::Increment => Some(SetAction::Decrement),
            SetAction::Decrement => Some(SetAction::Increment),
            SetAction::Set | SetAction::Max | SetAction::Min => None,
        }
    }
}

// ============================================================================
// Reorg Safe Distance
// ============================================================================

/// Reorg safety configuration.
/// - `false` / omitted: index at head with active reorg detection
/// - `true`: use chain-specific default safe distance
/// - integer (u64): override with custom block distance
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ReorgSafeDistance {
    Enabled(bool),
    Custom(u64),
}

impl Default for ReorgSafeDistance {
    fn default() -> Self {
        ReorgSafeDistance::Enabled(false)
    }
}

impl ReorgSafeDistance {
    /// Resolve to a concrete block distance, or None if disabled.
    pub fn resolve(&self, chain_id: u64) -> Option<u64> {
        match self {
            ReorgSafeDistance::Enabled(true) => {
                Some(crate::indexer::reorg::reorg_safe_distance_for_chain(chain_id))
            }
            ReorgSafeDistance::Custom(blocks) => Some(*blocks),
            ReorgSafeDistance::Enabled(false) => None,
        }
    }
}

// ============================================================================
// Contract Struct
// ============================================================================

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Contract {
    pub name: String,

    pub details: Vec<ContractDetails>,

    pub abi: StringOrArray,

    #[serde(
        default,
        deserialize_with = "deserialize_events",
        skip_serializing_if = "Option::is_none"
    )]
    pub include_events: Option<Vec<ContractEvent>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_event_in_order: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency_events: Option<DependencyEventTreeYaml>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reorg_safe_distance: Option<ReorgSafeDistance>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generate_csv: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams: Option<StreamsConfig>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat: Option<ChatConfig>,

    /// Custom indexing tables for aggregations (upsert, update, delete operations)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tables: Option<Vec<Table>>,
}

#[derive(thiserror::Error, Debug)]
pub enum ParseAbiError {
    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(String),

    #[error("Could not get full path: {0}")]
    CouldNotGetFullPath(#[from] std::io::Error),

    #[error("Invalid ABI format: {0}")]
    InvalidAbiFormat(String),

    #[error("Could not merge ABI: {0}")]
    CouldNotMergeAbis(#[from] serde_json::Error),
}

impl Contract {
    pub fn override_name(&mut self, name: String) {
        self.name = name;
    }

    /// True when `event_name` exists on this contract ONLY as a factory
    /// discovery event — every detail is a factory binding pointing at this
    /// contract's name + this event. Discovery events do child-address
    /// bookkeeping after the callback (`FactoryEventProcessingConfig::trigger_event`),
    /// so exactly-once storage paths must keep them at-least-once: an atomic
    /// cursor commit plus a crash there would permanently skip child
    /// re-discovery. Mirrors `EventCallbackRegistryInformation::is_factory_filter_event`.
    pub fn is_factory_only_event(&self, event_name: &str) -> bool {
        self.details.iter().all(|d| {
            d.factory.as_ref().is_some_and(|f| f.name == self.name && f.event_name == event_name)
        })
    }

    pub fn parse_abi(&self, project_path: &Path) -> Result<String, ParseAbiError> {
        match &self.abi {
            StringOrArray::Single(abi_path) => {
                let full_path = get_full_path(project_path, abi_path)?;
                let abi_str = fs::read_to_string(full_path)?;
                Ok(abi_str)
            }
            StringOrArray::Multiple(abis) => {
                let mut unique_entries = HashSet::new();
                let mut merged_abi_value = Vec::new();

                for abi_path in abis {
                    let full_path = get_full_path(project_path, abi_path)?;
                    let abi_str = fs::read_to_string(full_path)?;
                    let abi_value: Value = serde_json::from_str(&abi_str)?;

                    if let Value::Array(abi_arr) = abi_value {
                        for entry in abi_arr {
                            let entry_str = serde_json::to_string(&entry)?;
                            if unique_entries.insert(entry_str) {
                                merged_abi_value.push(entry);
                            }
                        }
                    } else {
                        return Err(ParseAbiError::InvalidAbiFormat(format!(
                            "Expected an array but got a single value: {abi_value}"
                        )));
                    }
                }

                let merged_abi_str = serde_json::to_string(&json!(merged_abi_value))?;
                Ok(merged_abi_str)
            }
        }
    }

    pub fn convert_dependency_event_tree_yaml(
        &self,
        yaml: DependencyEventTreeYaml,
    ) -> DependencyEventTree {
        DependencyEventTree {
            contract_events: yaml
                .events
                .into_iter()
                .map(|event| match event {
                    SimpleEventOrContractEvent::ContractEvent(contract_event) => contract_event,
                    SimpleEventOrContractEvent::SimpleEvent(event_name) => {
                        ContractEventMapping { contract_name: self.name.clone(), event_name }
                    }
                })
                .collect(),
            then: yaml
                .then
                .map(|then_event| Box::new(self.convert_dependency_event_tree_yaml(*then_event))),
        }
    }

    pub fn is_filter(&self) -> bool {
        let filter_count = self.details.iter().filter(|details| details.filter.is_some()).count();

        if filter_count > 0 && filter_count != self.details.len() {
            // panic as this should never happen as validation has already happened
            panic!("Cannot mix and match address and filter for the same contract definition.");
        }

        filter_count > 0
    }

    fn contract_name_to_filter_name(&self) -> String {
        format!("{}Filter", self.name)
    }

    pub fn raw_name(&self) -> String {
        if self.is_filter() {
            self.name.split("Filter").collect::<Vec<&str>>()[0].to_string()
        } else {
            self.name.clone()
        }
    }

    pub fn before_modify_name_if_filter_readonly(&'_ self) -> Cow<'_, str> {
        if self.is_filter() {
            Cow::Owned(self.contract_name_to_filter_name())
        } else {
            Cow::Borrowed(&self.name)
        }
    }

    pub fn identify_and_modify_filter(&mut self) -> bool {
        if self.is_filter() {
            self.override_name(self.contract_name_to_filter_name());
            true
        } else {
            false
        }
    }

    /// Get all unique event names referenced in custom tables.
    pub fn get_table_event_names(&self) -> Vec<String> {
        self.tables
            .as_ref()
            .map(|tables| {
                tables
                    .iter()
                    .flat_map(|table| table.events.iter().map(|e| e.event.clone()))
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Check if any table has cron triggers.
    pub fn has_any_table_cron(&self) -> bool {
        self.tables.as_ref().is_some_and(|tables| tables.iter().any(|table| table.has_cron()))
    }

    /// Check if an event name is in include_events.
    /// Returns true if include_events is None (meaning all events are included for raw storage).
    pub fn is_event_in_include_events(&self, event_name: &str) -> bool {
        match &self.include_events {
            Some(events) => events.iter().any(|e| e.name == event_name),
            None => false, // No include_events means no raw event storage
        }
    }

    /// Whether raw events for this event are stored, and therefore whether its
    /// raw event table exists: either the event is in `include_events`, or it
    /// drives a custom table (raw events are the source of truth for reorg
    /// recomputation). DDL creation, migrations, and the runtime bulk insert
    /// must all agree on this predicate.
    pub fn stores_raw_events(&self, event_name: &str) -> bool {
        self.is_event_in_include_events(event_name)
            || self.tables.as_ref().is_some_and(|tables| {
                tables.iter().any(|t| t.events.iter().any(|e| e.event == event_name))
            })
    }
}

#[cfg(test)]
mod tests {
    use serde_yaml;

    use super::*;

    #[test]
    fn is_factory_only_event_false_for_plain_address_contract() {
        let yaml = r#"
            name: Token
            abi: ./abi.json
            details:
              - network: ethereum
                address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                start_block: 1
        "#;
        let contract: Contract = serde_yaml::from_str(yaml).unwrap();
        assert!(!contract.is_factory_only_event("Transfer"));
    }

    #[test]
    fn is_factory_only_event_true_for_discovery_event_only() {
        let yaml = r#"
            name: PoolFactory
            abi: ./abi.json
            details:
              - network: ethereum
                factory:
                  name: PoolFactory
                  address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                  event_name: PoolCreated
                  input_name: pool
                  abi: ./abi.json
        "#;
        let contract: Contract = serde_yaml::from_str(yaml).unwrap();
        assert!(contract.is_factory_only_event("PoolCreated"));
        // any other event on the same contract is not the discovery event
        assert!(!contract.is_factory_only_event("Transfer"));
    }

    #[test]
    fn is_factory_only_event_false_for_factory_child_contract() {
        // Child contract shape: the factory binding names a DIFFERENT contract.
        let yaml = r#"
            name: Pool
            abi: ./abi.json
            details:
              - network: ethereum
                factory:
                  name: PoolFactory
                  address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                  event_name: PoolCreated
                  input_name: pool
                  abi: ./abi.json
        "#;
        let contract: Contract = serde_yaml::from_str(yaml).unwrap();
        assert!(!contract.is_factory_only_event("PoolCreated"));
    }

    #[test]
    fn is_factory_only_event_false_when_any_detail_is_not_factory() {
        // Mixed details: one factory binding + one plain address — the event
        // does not exist ONLY as a discovery event.
        let yaml = r#"
            name: PoolFactory
            abi: ./abi.json
            details:
              - network: ethereum
                factory:
                  name: PoolFactory
                  address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                  event_name: PoolCreated
                  input_name: pool
                  abi: ./abi.json
              - network: base
                address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                start_block: 1
        "#;
        let contract: Contract = serde_yaml::from_str(yaml).unwrap();
        assert!(!contract.is_factory_only_event("PoolCreated"));
    }

    #[test]
    fn test_contract_include_events_simple() {
        let yaml = r#"
            name: ERC20
            abi: ./abis/ERC20.abi.json
            details:
              - network: ethereum
                start_block: 20090000
                filter:
                  - event_name: Transfer
                  - event_name: Approval
            include_events:
              - Transfer
              - Approval
        "#;

        let contract: Contract = serde_yaml::from_str(yaml).unwrap();

        assert_eq!(
            contract.include_events,
            Some(vec![
                ContractEvent { name: "Transfer".to_string(), timestamps: None },
                ContractEvent { name: "Approval".to_string(), timestamps: None }
            ])
        );
    }

    #[test]
    fn test_contract_include_events_complex() {
        let yaml = r#"
            name: ERC20
            abi: ./abis/ERC20.abi.json
            details:
              - network: ethereum
                start_block: 20090000
                filter:
                  - event_name: Transfer
                  - event_name: Approval
            include_events:
              - name: Transfer
                timestamps: true
              - name: Approval
                timestamps: false
        "#;

        let contract: Contract = serde_yaml::from_str(yaml).unwrap();

        assert_eq!(
            contract.include_events,
            Some(vec![
                ContractEvent { name: "Transfer".to_string(), timestamps: Some(true) },
                ContractEvent { name: "Approval".to_string(), timestamps: Some(false) }
            ])
        );
    }

    #[test]
    fn test_value_contains_arithmetic() {
        assert!(Table::value_contains_arithmetic("$amount / 1000000"));
        assert!(Table::value_contains_arithmetic("$a * $b"));
        assert!(Table::value_contains_arithmetic("$x + $y"));
        assert!(Table::value_contains_arithmetic(
            "$rindexer_block_number * 10000000000 + $rindexer_tx_index * 100000"
        ));
        assert!(!Table::value_contains_arithmetic("$fieldName"));
        assert!(!Table::value_contains_arithmetic("TRADE"));
        assert!(!Table::value_contains_arithmetic("hello world"));
    }

    #[test]
    fn test_infer_type_arithmetic_returns_uint256() {
        let result = Table::infer_type_from_value("$amount / 1000000", None);
        assert_eq!(result, Some(ColumnType::Uint256));
    }

    #[test]
    fn test_infer_type_if_returns_string() {
        let result = Table::infer_type_from_value("$if($x == '0', 'BUY', 'SELL')", None);
        assert_eq!(result, Some(ColumnType::String));
    }

    #[test]
    fn test_infer_type_simple_field_no_abi() {
        // Without ABI types, can't infer from $fieldName
        let result = Table::infer_type_from_value("$someField", None);
        assert_eq!(result, None);
    }

    #[test]
    fn test_infer_type_metadata_field() {
        let result = Table::infer_type_from_value("$rindexer_block_number", None);
        // Should return the metadata field's type (u64 → Uint64)
        assert!(result.is_some());
    }

    // =========================================================================
    // ClickHouse type mapping — native types instead of String fallback
    // =========================================================================

    #[test]
    fn test_ch_type_uint256_is_native() {
        assert_eq!(ColumnType::Uint256.to_clickhouse_type(), "UInt256");
    }

    #[test]
    fn test_ch_type_uint128_is_native() {
        assert_eq!(ColumnType::Uint128.to_clickhouse_type(), "UInt128");
    }

    #[test]
    fn test_ch_type_int256_is_native() {
        assert_eq!(ColumnType::Int256.to_clickhouse_type(), "Int256");
    }

    #[test]
    fn test_ch_type_int128_is_native() {
        assert_eq!(ColumnType::Int128.to_clickhouse_type(), "Int128");
    }

    #[test]
    fn test_ch_type_address_is_fixed_string() {
        assert_eq!(ColumnType::Address.to_clickhouse_type(), "FixedString(42)");
    }

    #[test]
    fn test_ch_type_uint64_unchanged() {
        assert_eq!(ColumnType::Uint64.to_clickhouse_type(), "UInt64");
    }

    #[test]
    fn test_ch_type_int64_unchanged() {
        assert_eq!(ColumnType::Int64.to_clickhouse_type(), "Int64");
    }

    #[test]
    fn test_ch_type_bool_unchanged() {
        assert_eq!(ColumnType::Bool.to_clickhouse_type(), "Bool");
    }

    #[test]
    fn test_ch_type_string_unchanged() {
        assert_eq!(ColumnType::String.to_clickhouse_type(), "String");
    }

    #[test]
    fn test_ch_type_array_uses_native_inner() {
        let arr = ColumnType::Array(Box::new(ColumnType::Uint256));
        assert_eq!(arr.to_clickhouse_type(), "Array(UInt256)");
    }

    #[test]
    fn test_ch_type_matches_solidity_raw_event_mapping() {
        // Custom table types must match raw event table types for consistency.
        // Raw events: solidity_type_to_clickhouse_type("uint256") → "UInt256"
        // Custom tables: ColumnType::Uint256.to_clickhouse_type() → should also be "UInt256"
        assert_eq!(ColumnType::Uint256.to_clickhouse_type(), "UInt256");
        assert_eq!(ColumnType::Uint128.to_clickhouse_type(), "UInt128");
        assert_eq!(ColumnType::Int256.to_clickhouse_type(), "Int256");
        assert_eq!(ColumnType::Int128.to_clickhouse_type(), "Int128");
    }

    // =========================================================================
    // PostgreSQL type mapping — sanity checks (shouldn't change)
    // =========================================================================

    #[test]
    fn test_pg_type_uint256_is_numeric() {
        assert_eq!(ColumnType::Uint256.to_postgres_type(), "NUMERIC");
    }

    #[test]
    fn test_pg_type_address_is_char42() {
        assert_eq!(ColumnType::Address.to_postgres_type(), "CHAR(42)");
    }

    // =========================================================================
    // compute_sequence_id
    // =========================================================================

    #[test]
    fn test_compute_sequence_id_basic() {
        // block * 100_000_000 + tx * 100_000 + log
        assert_eq!(compute_sequence_id(1, 0, 0), 100_000_000);
        assert_eq!(compute_sequence_id(0, 1, 0), 100_000);
        assert_eq!(compute_sequence_id(0, 0, 1), 1);
    }

    #[test]
    fn test_compute_sequence_id_combined() {
        // block=2, tx=3, log=4 → 2*100_000_000 + 3*100_000 + 4
        assert_eq!(compute_sequence_id(2, 3, 4), 200_300_004);
    }

    #[test]
    fn test_compute_sequence_id_zero() {
        assert_eq!(compute_sequence_id(0, 0, 0), 0);
    }

    #[test]
    fn test_compute_sequence_id_large_block() {
        // Use a realistic large block number (20_000_000) to verify no overflow
        let id = compute_sequence_id(20_000_000, 0, 0);
        assert_eq!(id, 20_000_000u128 * 100_000_000);
    }

    #[test]
    fn test_compute_sequence_id_deterministic() {
        // Same inputs always produce same output
        let a = compute_sequence_id(100, 50, 25);
        let b = compute_sequence_id(100, 50, 25);
        assert_eq!(a, b);
    }

    #[test]
    fn test_compute_sequence_id_ordering() {
        // The encoding is: block * 100_000_000 + tx * 100_000 + log
        // tx_index has a 1000-wide slot (0..999), log_index has 100_000-wide slot (0..99_999).
        // Within these bounds, later blocks always produce higher IDs.
        let block1 = compute_sequence_id(100, 999, 99_999);
        let block2 = compute_sequence_id(101, 0, 0);
        assert!(block2 > block1);

        // Same block, higher tx_index wins
        let a = compute_sequence_id(100, 5, 99_999);
        let b = compute_sequence_id(100, 6, 0);
        assert!(b > a);

        // Same block+tx, higher log_index wins
        let c = compute_sequence_id(100, 5, 0);
        let d = compute_sequence_id(100, 5, 1);
        assert!(d > c);
    }

    #[test]
    fn test_compute_sequence_id_slot_overflow() {
        // tx_index >= 1000 overflows into the block number's space.
        // This documents the known limitation of the encoding.
        let normal = compute_sequence_id(101, 0, 0); // 10_100_000_000
        let overflow = compute_sequence_id(100, 1000, 0); // 10_100_000_000
        assert_eq!(normal, overflow, "tx_index=1000 aliases with next block");
    }

    // =========================================================================
    // ColumnType::from_solidity_type
    // =========================================================================

    #[test]
    fn test_from_solidity_type_address() {
        assert_eq!(ColumnType::from_solidity_type("address"), Some(ColumnType::Address));
    }

    #[test]
    fn test_from_solidity_type_bool() {
        assert_eq!(ColumnType::from_solidity_type("bool"), Some(ColumnType::Bool));
    }

    #[test]
    fn test_from_solidity_type_string() {
        assert_eq!(ColumnType::from_solidity_type("string"), Some(ColumnType::String));
    }

    #[test]
    fn test_from_solidity_type_uint8() {
        assert_eq!(ColumnType::from_solidity_type("uint8"), Some(ColumnType::Uint8));
    }

    #[test]
    fn test_from_solidity_type_uint16() {
        assert_eq!(ColumnType::from_solidity_type("uint16"), Some(ColumnType::Uint16));
    }

    #[test]
    fn test_from_solidity_type_uint32() {
        assert_eq!(ColumnType::from_solidity_type("uint32"), Some(ColumnType::Uint32));
    }

    #[test]
    fn test_from_solidity_type_uint24_maps_to_uint32() {
        assert_eq!(ColumnType::from_solidity_type("uint24"), Some(ColumnType::Uint32));
    }

    #[test]
    fn test_from_solidity_type_uint64() {
        assert_eq!(ColumnType::from_solidity_type("uint64"), Some(ColumnType::Uint64));
    }

    #[test]
    fn test_from_solidity_type_uint128() {
        assert_eq!(ColumnType::from_solidity_type("uint128"), Some(ColumnType::Uint128));
    }

    #[test]
    fn test_from_solidity_type_uint256() {
        assert_eq!(ColumnType::from_solidity_type("uint256"), Some(ColumnType::Uint256));
    }

    #[test]
    fn test_from_solidity_type_large_uint_maps_to_uint256() {
        // uint160, uint192, uint224 etc. should all map to Uint256
        assert_eq!(ColumnType::from_solidity_type("uint160"), Some(ColumnType::Uint256));
    }

    #[test]
    fn test_from_solidity_type_int8() {
        assert_eq!(ColumnType::from_solidity_type("int8"), Some(ColumnType::Int8));
    }

    #[test]
    fn test_from_solidity_type_int256() {
        assert_eq!(ColumnType::from_solidity_type("int256"), Some(ColumnType::Int256));
    }

    #[test]
    fn test_from_solidity_type_bytes() {
        assert_eq!(ColumnType::from_solidity_type("bytes"), Some(ColumnType::Bytes));
    }

    #[test]
    fn test_from_solidity_type_bytes32() {
        assert_eq!(ColumnType::from_solidity_type("bytes32"), Some(ColumnType::Bytes32));
    }

    #[test]
    fn test_from_solidity_type_bytes_other_maps_to_bytes() {
        // bytes16, bytes4, etc. should map to Bytes
        assert_eq!(ColumnType::from_solidity_type("bytes16"), Some(ColumnType::Bytes));
    }

    #[test]
    fn test_from_solidity_type_array_address() {
        assert_eq!(
            ColumnType::from_solidity_type("address[]"),
            Some(ColumnType::Array(Box::new(ColumnType::Address)))
        );
    }

    #[test]
    fn test_from_solidity_type_array_uint256() {
        assert_eq!(
            ColumnType::from_solidity_type("uint256[]"),
            Some(ColumnType::Array(Box::new(ColumnType::Uint256)))
        );
    }

    #[test]
    fn test_from_solidity_type_fixed_size_array() {
        // e.g. `uint256[2] token_amounts` in Curve `AddLiquidity`
        assert_eq!(
            ColumnType::from_solidity_type("uint256[2]"),
            Some(ColumnType::Array(Box::new(ColumnType::Uint256)))
        );
        assert_eq!(
            ColumnType::from_solidity_type("address[2]"),
            Some(ColumnType::Array(Box::new(ColumnType::Address)))
        );
        assert_eq!(
            ColumnType::from_solidity_type("bytes32[3]"),
            Some(ColumnType::Array(Box::new(ColumnType::Bytes32)))
        );
    }

    #[test]
    fn test_from_solidity_type_unknown_returns_none() {
        assert_eq!(ColumnType::from_solidity_type("tuple"), None);
        assert_eq!(ColumnType::from_solidity_type(""), None);
        assert_eq!(ColumnType::from_solidity_type("unknown"), None);
    }

    // =========================================================================
    // ColumnType::to_postgres_type — full coverage
    // =========================================================================

    #[test]
    fn test_pg_type_uint8_is_smallint() {
        assert_eq!(ColumnType::Uint8.to_postgres_type(), "SMALLINT");
    }

    #[test]
    fn test_pg_type_int8_is_smallint() {
        assert_eq!(ColumnType::Int8.to_postgres_type(), "SMALLINT");
    }

    #[test]
    fn test_pg_type_uint32_is_integer() {
        assert_eq!(ColumnType::Uint32.to_postgres_type(), "INTEGER");
    }

    #[test]
    fn test_pg_type_int32_is_integer() {
        assert_eq!(ColumnType::Int32.to_postgres_type(), "INTEGER");
    }

    #[test]
    fn test_pg_type_uint64_is_bigint() {
        assert_eq!(ColumnType::Uint64.to_postgres_type(), "BIGINT");
    }

    #[test]
    fn test_pg_type_int64_is_bigint() {
        assert_eq!(ColumnType::Int64.to_postgres_type(), "BIGINT");
    }

    #[test]
    fn test_pg_type_uint128_is_numeric() {
        assert_eq!(ColumnType::Uint128.to_postgres_type(), "NUMERIC");
    }

    #[test]
    fn test_pg_type_int128_is_numeric() {
        assert_eq!(ColumnType::Int128.to_postgres_type(), "NUMERIC");
    }

    #[test]
    fn test_pg_type_int256_is_numeric() {
        assert_eq!(ColumnType::Int256.to_postgres_type(), "NUMERIC");
    }

    #[test]
    fn test_pg_type_bytes_is_bytea() {
        assert_eq!(ColumnType::Bytes.to_postgres_type(), "BYTEA");
    }

    #[test]
    fn test_pg_type_bytes32_is_bytea() {
        assert_eq!(ColumnType::Bytes32.to_postgres_type(), "BYTEA");
    }

    #[test]
    fn test_pg_type_string_is_text() {
        assert_eq!(ColumnType::String.to_postgres_type(), "TEXT");
    }

    #[test]
    fn test_pg_type_bool_is_boolean() {
        assert_eq!(ColumnType::Bool.to_postgres_type(), "BOOLEAN");
    }

    #[test]
    fn test_pg_type_timestamp_is_timestamptz() {
        assert_eq!(ColumnType::Timestamp.to_postgres_type(), "TIMESTAMPTZ");
    }

    #[test]
    fn test_pg_type_array_uint256() {
        let arr = ColumnType::Array(Box::new(ColumnType::Uint256));
        assert_eq!(arr.to_postgres_type(), "NUMERIC[]");
    }

    #[test]
    fn test_pg_type_array_address_uses_text() {
        // Special case: address arrays use TEXT[] not CHAR(42)[]
        let arr = ColumnType::Array(Box::new(ColumnType::Address));
        assert_eq!(arr.to_postgres_type(), "TEXT[]");
    }

    // =========================================================================
    // ColumnType::to_clickhouse_type — remaining types
    // =========================================================================

    #[test]
    fn test_ch_type_uint8() {
        assert_eq!(ColumnType::Uint8.to_clickhouse_type(), "UInt8");
    }

    #[test]
    fn test_ch_type_uint16() {
        assert_eq!(ColumnType::Uint16.to_clickhouse_type(), "UInt16");
    }

    #[test]
    fn test_ch_type_uint32() {
        assert_eq!(ColumnType::Uint32.to_clickhouse_type(), "UInt32");
    }

    #[test]
    fn test_ch_type_int8() {
        assert_eq!(ColumnType::Int8.to_clickhouse_type(), "Int8");
    }

    #[test]
    fn test_ch_type_int16() {
        assert_eq!(ColumnType::Int16.to_clickhouse_type(), "Int16");
    }

    #[test]
    fn test_ch_type_int32() {
        assert_eq!(ColumnType::Int32.to_clickhouse_type(), "Int32");
    }

    #[test]
    fn test_ch_type_bytes_is_string() {
        assert_eq!(ColumnType::Bytes.to_clickhouse_type(), "String");
    }

    #[test]
    fn test_ch_type_bytes32_is_string() {
        assert_eq!(ColumnType::Bytes32.to_clickhouse_type(), "String");
    }

    #[test]
    fn test_ch_type_timestamp_is_datetime_utc() {
        assert_eq!(ColumnType::Timestamp.to_clickhouse_type(), "DateTime('UTC')");
    }

    #[test]
    fn test_ch_type_array_address() {
        let arr = ColumnType::Array(Box::new(ColumnType::Address));
        assert_eq!(arr.to_clickhouse_type(), "Array(FixedString(42))");
    }

    // =========================================================================
    // ColumnType::from_type_string
    // =========================================================================

    #[test]
    fn test_from_type_string_all_base_types() {
        assert_eq!(ColumnType::from_type_string("uint8"), Some(ColumnType::Uint8));
        assert_eq!(ColumnType::from_type_string("uint16"), Some(ColumnType::Uint16));
        assert_eq!(ColumnType::from_type_string("uint32"), Some(ColumnType::Uint32));
        assert_eq!(ColumnType::from_type_string("uint64"), Some(ColumnType::Uint64));
        assert_eq!(ColumnType::from_type_string("uint128"), Some(ColumnType::Uint128));
        assert_eq!(ColumnType::from_type_string("uint256"), Some(ColumnType::Uint256));
        assert_eq!(ColumnType::from_type_string("int8"), Some(ColumnType::Int8));
        assert_eq!(ColumnType::from_type_string("int16"), Some(ColumnType::Int16));
        assert_eq!(ColumnType::from_type_string("int32"), Some(ColumnType::Int32));
        assert_eq!(ColumnType::from_type_string("int64"), Some(ColumnType::Int64));
        assert_eq!(ColumnType::from_type_string("int128"), Some(ColumnType::Int128));
        assert_eq!(ColumnType::from_type_string("int256"), Some(ColumnType::Int256));
        assert_eq!(ColumnType::from_type_string("address"), Some(ColumnType::Address));
        assert_eq!(ColumnType::from_type_string("bytes"), Some(ColumnType::Bytes));
        assert_eq!(ColumnType::from_type_string("bytes32"), Some(ColumnType::Bytes32));
        assert_eq!(ColumnType::from_type_string("string"), Some(ColumnType::String));
        assert_eq!(ColumnType::from_type_string("bool"), Some(ColumnType::Bool));
        assert_eq!(ColumnType::from_type_string("timestamp"), Some(ColumnType::Timestamp));
    }

    #[test]
    fn test_from_type_string_array_suffix() {
        assert_eq!(
            ColumnType::from_type_string("address[]"),
            Some(ColumnType::Array(Box::new(ColumnType::Address)))
        );
        assert_eq!(
            ColumnType::from_type_string("uint256[]"),
            Some(ColumnType::Array(Box::new(ColumnType::Uint256)))
        );
        assert_eq!(
            ColumnType::from_type_string("bool[]"),
            Some(ColumnType::Array(Box::new(ColumnType::Bool)))
        );
    }

    #[test]
    fn test_from_type_string_unknown_returns_none() {
        assert_eq!(ColumnType::from_type_string("UINT256"), None); // case-sensitive
        assert_eq!(ColumnType::from_type_string(""), None);
        assert_eq!(ColumnType::from_type_string("float"), None);
    }

    // =========================================================================
    // ColumnType::to_type_string — roundtrip with from_type_string
    // =========================================================================

    #[test]
    fn test_to_type_string_all_base_types() {
        let types = [
            (ColumnType::Uint8, "uint8"),
            (ColumnType::Uint16, "uint16"),
            (ColumnType::Uint32, "uint32"),
            (ColumnType::Uint64, "uint64"),
            (ColumnType::Uint128, "uint128"),
            (ColumnType::Uint256, "uint256"),
            (ColumnType::Int8, "int8"),
            (ColumnType::Int16, "int16"),
            (ColumnType::Int32, "int32"),
            (ColumnType::Int64, "int64"),
            (ColumnType::Int128, "int128"),
            (ColumnType::Int256, "int256"),
            (ColumnType::Address, "address"),
            (ColumnType::Bytes, "bytes"),
            (ColumnType::Bytes32, "bytes32"),
            (ColumnType::String, "string"),
            (ColumnType::Bool, "bool"),
            (ColumnType::Timestamp, "timestamp"),
        ];

        for (col_type, expected) in types {
            assert_eq!(col_type.to_type_string(), expected);
        }
    }

    #[test]
    fn test_to_type_string_array() {
        let arr = ColumnType::Array(Box::new(ColumnType::Uint256));
        assert_eq!(arr.to_type_string(), "uint256[]");
    }

    #[test]
    fn test_type_string_roundtrip() {
        let original = ColumnType::Array(Box::new(ColumnType::Address));
        let s = original.to_type_string();
        let parsed = ColumnType::from_type_string(&s).unwrap();
        assert_eq!(parsed, original);
    }

    // =========================================================================
    // ColumnType::from_tx_metadata_field
    // =========================================================================

    #[test]
    fn test_from_tx_metadata_field_block_number() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_block_number"),
            Some(ColumnType::Uint64)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_block_timestamp() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_block_timestamp"),
            Some(ColumnType::Timestamp)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_tx_hash() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_tx_hash"),
            Some(ColumnType::String)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_block_hash() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_block_hash"),
            Some(ColumnType::String)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_contract_address() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_contract_address"),
            Some(ColumnType::Address)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_log_index() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_log_index"),
            Some(ColumnType::Uint256)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_tx_index() {
        assert_eq!(
            ColumnType::from_tx_metadata_field("rindexer_tx_index"),
            Some(ColumnType::Uint64)
        );
    }

    #[test]
    fn test_from_tx_metadata_field_unknown_returns_none() {
        assert_eq!(ColumnType::from_tx_metadata_field("tx_hash"), None); // missing prefix
        assert_eq!(ColumnType::from_tx_metadata_field("block_number"), None);
        assert_eq!(ColumnType::from_tx_metadata_field(""), None);
        assert_eq!(ColumnType::from_tx_metadata_field("unknown"), None);
    }

    // =========================================================================
    // IterateBinding::parse
    // =========================================================================

    #[test]
    fn test_iterate_binding_parse_valid() {
        let binding = IterateBinding::parse("$ids as id").unwrap();
        assert_eq!(binding.array_field, "ids");
        assert_eq!(binding.alias, "id");
    }

    #[test]
    fn test_iterate_binding_parse_strips_dollar_prefix() {
        let binding = IterateBinding::parse("$amounts as amount").unwrap();
        assert_eq!(binding.array_field, "amounts");
        assert_eq!(binding.alias, "amount");
    }

    #[test]
    fn test_iterate_binding_parse_trims_whitespace() {
        let binding = IterateBinding::parse("  $values as val  ").unwrap();
        assert_eq!(binding.array_field, "values");
        assert_eq!(binding.alias, "val");
    }

    #[test]
    fn test_iterate_binding_parse_no_dollar_returns_none() {
        assert!(IterateBinding::parse("ids as id").is_none());
    }

    #[test]
    fn test_iterate_binding_parse_no_as_returns_none() {
        assert!(IterateBinding::parse("$ids").is_none());
    }

    #[test]
    fn test_iterate_binding_parse_empty_returns_none() {
        assert!(IterateBinding::parse("").is_none());
    }

    #[test]
    fn test_iterate_binding_parse_multiple_as_returns_none() {
        // "as" appears more than once → too many parts
        assert!(IterateBinding::parse("$ids as id as extra").is_none());
    }

    // =========================================================================
    // parse_interval
    // =========================================================================

    #[test]
    fn test_parse_interval_seconds() {
        assert_eq!(parse_interval("30s").unwrap(), std::time::Duration::from_secs(30));
    }

    #[test]
    fn test_parse_interval_minutes() {
        assert_eq!(parse_interval("5m").unwrap(), std::time::Duration::from_secs(300));
    }

    #[test]
    fn test_parse_interval_hours() {
        assert_eq!(parse_interval("1h").unwrap(), std::time::Duration::from_secs(3600));
    }

    #[test]
    fn test_parse_interval_days() {
        assert_eq!(parse_interval("1d").unwrap(), std::time::Duration::from_secs(86400));
    }

    #[test]
    fn test_parse_interval_large_value() {
        assert_eq!(parse_interval("24h").unwrap(), std::time::Duration::from_secs(86400));
    }

    #[test]
    fn test_parse_interval_empty_is_error() {
        assert!(parse_interval("").is_err());
    }

    #[test]
    fn test_parse_interval_no_unit_is_error() {
        assert!(parse_interval("60").is_err());
    }

    #[test]
    fn test_parse_interval_zero_is_error() {
        assert!(parse_interval("0s").is_err());
    }

    #[test]
    fn test_parse_interval_invalid_unit_is_error() {
        assert!(parse_interval("5x").is_err());
        assert!(parse_interval("5ms").is_err());
    }

    #[test]
    fn test_parse_interval_whitespace_trimmed() {
        assert_eq!(parse_interval("  10m  ").unwrap(), std::time::Duration::from_secs(600));
    }

    // =========================================================================
    // Table::is_insert_only
    // =========================================================================

    fn make_operation(op_type: OperationType, where_cols: &[(&str, &str)]) -> TableOperation {
        TableOperation {
            operation_type: op_type,
            where_clause: where_cols.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            if_condition: None,
            filter: None,
            set: vec![],
        }
    }

    fn make_table_with_event_ops(ops: Vec<TableOperation>) -> Table {
        Table {
            name: "test_table".to_string(),
            global: false,
            cross_chain: false,
            columns: vec![],
            events: vec![TableEventMapping {
                event: "Transfer".to_string(),
                iterate: vec![],
                operations: ops,
            }],
            cron: None,
            timestamp: false,
            database: None,
        }
    }

    #[test]
    fn test_is_insert_only_true_when_all_insert() {
        let table = make_table_with_event_ops(vec![
            make_operation(OperationType::Insert, &[]),
            make_operation(OperationType::Insert, &[]),
        ]);
        assert!(table.is_insert_only());
    }

    #[test]
    fn test_is_insert_only_false_when_mixed() {
        let table = make_table_with_event_ops(vec![
            make_operation(OperationType::Insert, &[]),
            make_operation(OperationType::Upsert, &[("id", "$id")]),
        ]);
        assert!(!table.is_insert_only());
    }

    #[test]
    fn test_is_insert_only_false_when_all_upsert() {
        let table = make_table_with_event_ops(vec![make_operation(
            OperationType::Upsert,
            &[("id", "$id")],
        )]);
        assert!(!table.is_insert_only());
    }

    #[test]
    fn test_is_insert_only_false_when_no_ops() {
        let table = Table {
            name: "empty".to_string(),
            global: false,
            cross_chain: false,
            columns: vec![],
            events: vec![],
            cron: None,
            timestamp: false,
            database: None,
        };
        assert!(!table.is_insert_only());
    }

    // =========================================================================
    // Table::primary_key_columns
    // =========================================================================

    #[test]
    fn test_primary_key_columns_from_upsert_where() {
        let table = make_table_with_event_ops(vec![make_operation(
            OperationType::Upsert,
            &[("user", "$from"), ("token_id", "$id")],
        )]);
        let mut pk = table.primary_key_columns();
        pk.sort();
        assert_eq!(pk, vec!["token_id", "user"]);
    }

    #[test]
    fn test_primary_key_columns_deduped_across_operations() {
        let table = make_table_with_event_ops(vec![
            make_operation(OperationType::Upsert, &[("user", "$from")]),
            make_operation(OperationType::Upsert, &[("user", "$from")]),
        ]);
        let pk = table.primary_key_columns();
        assert_eq!(pk, vec!["user"]);
    }

    #[test]
    fn test_primary_key_columns_empty_for_insert_only() {
        let table = make_table_with_event_ops(vec![make_operation(OperationType::Insert, &[])]);
        let pk = table.primary_key_columns();
        assert!(pk.is_empty());
    }

    // =========================================================================
    // Table::validate_where_columns
    // =========================================================================

    #[test]
    fn test_validate_where_columns_consistent_ok() {
        let table = make_table_with_event_ops(vec![
            make_operation(OperationType::Upsert, &[("user", "$from")]),
            make_operation(OperationType::Upsert, &[("user", "$from")]),
        ]);
        assert!(table.validate_where_columns().is_ok());
    }

    #[test]
    fn test_validate_where_columns_inconsistent_err() {
        let table = make_table_with_event_ops(vec![
            make_operation(OperationType::Upsert, &[("user", "$from")]),
            make_operation(OperationType::Upsert, &[("token", "$id")]),
        ]);
        assert!(table.validate_where_columns().is_err());
    }

    #[test]
    fn test_validate_where_columns_insert_no_where_ok() {
        let table = make_table_with_event_ops(vec![make_operation(OperationType::Insert, &[])]);
        assert!(table.validate_where_columns().is_ok());
    }

    #[test]
    fn test_validate_where_columns_insert_with_where_err() {
        let table = make_table_with_event_ops(vec![make_operation(
            OperationType::Insert,
            &[("id", "$id")],
        )]);
        assert!(table.validate_where_columns().is_err());
    }

    #[test]
    fn test_validate_where_columns_upsert_without_where_err() {
        // Non-global table with upsert but no where clause → error
        let op = TableOperation {
            operation_type: OperationType::Upsert,
            where_clause: HashMap::new(),
            if_condition: None,
            filter: None,
            set: vec![],
        };
        let table = make_table_with_event_ops(vec![op]);
        assert!(table.validate_where_columns().is_err());
    }

    #[test]
    fn test_validate_where_columns_global_with_where_err() {
        let mut table = make_table_with_event_ops(vec![make_operation(
            OperationType::Upsert,
            &[("user", "$from")],
        )]);
        table.global = true;
        assert!(table.validate_where_columns().is_err());
    }

    #[test]
    fn test_validate_where_columns_global_insert_err() {
        let mut table = make_table_with_event_ops(vec![make_operation(OperationType::Insert, &[])]);
        table.global = true;
        assert!(table.validate_where_columns().is_err());
    }

    #[test]
    fn test_validate_where_columns_global_upsert_no_where_ok() {
        let mut table = make_table_with_event_ops(vec![make_operation(OperationType::Upsert, &[])]);
        table.global = true;
        assert!(table.validate_where_columns().is_ok());
    }

    #[test]
    fn test_set_action_reverse() {
        assert_eq!(SetAction::Add.reverse(), Some(SetAction::Subtract));
        assert_eq!(SetAction::Subtract.reverse(), Some(SetAction::Add));
        assert_eq!(SetAction::Increment.reverse(), Some(SetAction::Decrement));
        assert_eq!(SetAction::Decrement.reverse(), Some(SetAction::Increment));
        assert_eq!(SetAction::Set.reverse(), None);
        assert_eq!(SetAction::Max.reverse(), None);
        assert_eq!(SetAction::Min.reverse(), None);
    }
}
