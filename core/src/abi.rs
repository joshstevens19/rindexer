use std::{
    collections::{HashMap, HashSet},
    fs,
    path::Path,
};

use alloy::{
    primitives::{keccak256, B256},
    rpc::types::ValueOrArray,
};
use serde::{Deserialize, Serialize};

use crate::database::clickhouse::generate::solidity_type_to_clickhouse_type;
use crate::database::sql_type_wrapper::{
    solidity_type_to_ethereum_sql_type_wrapper, EthereumSqlTypeWrapper,
};
use crate::{
    database::postgres::generate::{solidity_type_to_db_type, solidity_type_to_db_type_binary},
    helpers::camel_to_snake,
    manifest::contract::{Contract, ParseAbiError},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ABIInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexed: Option<bool>,

    pub name: String,

    #[serde(rename = "type")]
    pub type_: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub components: Option<Vec<ABIInput>>,
}

#[derive(thiserror::Error, Debug)]
pub enum ParamTypeError {
    #[error("tuple type specified but no components found")]
    MissingComponents,
}

#[derive(PartialEq)]
pub enum GenerateAbiPropertiesType {
    PostgresWithDataTypes,
    /// Like `PostgresWithDataTypes` but binary-capable types use `BYTEA`
    /// (no-code `storage.postgres.binary_storage`).
    PostgresWithDataTypesBinary,
    PostgresColumnsNamesOnly,
    CsvHeaderNames,
    Object,
    ClickhouseWithDataTypes,
}

#[derive(Debug, Clone)]
pub struct AbiNamePropertiesPath {
    pub abi_type: String,
    pub abi_name: String,
}

impl AbiNamePropertiesPath {
    pub fn new(abi_name: &str, abi_type: &str) -> Self {
        Self { abi_type: abi_type.to_string(), abi_name: abi_name.to_string() }
    }
}

#[derive(Debug)]
pub struct AbiProperty {
    pub value: String,
    pub abi_type: String,
    pub abi_name: String,
    /// The path to the property, none if the property is at the root level.
    pub path: Option<Vec<AbiNamePropertiesPath>>,
    pub ethereum_sql_type_wrapper: Option<EthereumSqlTypeWrapper>,
}

impl AbiProperty {
    pub fn new(
        value: String,
        name: &str,
        abi_type: &str,
        path: Option<Vec<AbiNamePropertiesPath>>,
    ) -> Self {
        let has_array_in_path =
            path.as_ref().is_some_and(|p| p.iter().any(|pp| pp.abi_type.ends_with("[]")));
        let adjusted_abi_type =
            if has_array_in_path { format!("{abi_type}[]") } else { abi_type.to_string() };

        Self {
            value,
            ethereum_sql_type_wrapper: solidity_type_to_ethereum_sql_type_wrapper(
                &adjusted_abi_type,
            ),
            abi_type: abi_type.to_string(),
            abi_name: name.to_string(),
            path,
        }
    }
}

impl ABIInput {
    pub fn format_param_type(&self) -> Result<String, ParamTypeError> {
        match self.type_.as_str() {
            "tuple" => {
                let components =
                    self.components.as_ref().ok_or(ParamTypeError::MissingComponents)?;
                let formatted_components = components
                    .iter()
                    .map(|component| component.format_param_type())
                    .collect::<Result<Vec<_>, ParamTypeError>>()?
                    .join(",");
                Ok(format!("({formatted_components})"))
            }
            _ => Ok(self.type_.to_string()),
        }
    }

    pub fn generate_abi_name_properties(
        inputs: &[ABIInput],
        properties_type: &GenerateAbiPropertiesType,
        path: Option<Vec<AbiNamePropertiesPath>>,
    ) -> Vec<AbiProperty> {
        inputs
            .iter()
            .flat_map(|input| {
                // For tuple arrays (both dynamic tuple[] and fixed-size tuple[N]),
                // don't flatten - store as JSONB since array length varies
                let is_tuple_array = input.type_.starts_with("tuple[");

                // Regular tuples with components get flattened into columns via recursion
                // Tuple arrays skip this and are treated as leaf nodes for JSONB storage
                if let Some(components) = &input.components {
                    if !is_tuple_array {
                        let new_path = path.clone().map_or_else(
                            || vec![AbiNamePropertiesPath::new(&input.name, &input.type_)],
                            |mut p| {
                                p.push(AbiNamePropertiesPath::new(&input.name, &input.type_));
                                p
                            },
                        );

                        return ABIInput::generate_abi_name_properties(
                            components,
                            properties_type,
                            Some(new_path),
                        );
                    }
                }

                // Leaf node (primitive type, or tuple[] which is stored as JSONB)
                {
                    let prefix = path.as_ref().map(|p| {
                        p.iter()
                            .map(|pp| camel_to_snake(&pp.abi_name))
                            .collect::<Vec<_>>()
                            .join("_")
                    });

                    match properties_type {
                        GenerateAbiPropertiesType::PostgresWithDataTypes => {
                            let value = format!(
                                "\"{}{}\" {}",
                                prefix.map_or_else(|| "".to_string(), |p| format!("{p}_")),
                                camel_to_snake(&input.name),
                                solidity_type_to_db_type(&input.type_)
                            );

                            vec![AbiProperty::new(value, &input.name, &input.type_, path.clone())]
                        }
                        GenerateAbiPropertiesType::PostgresWithDataTypesBinary => {
                            let value = format!(
                                "\"{}{}\" {}",
                                prefix.map_or_else(|| "".to_string(), |p| format!("{p}_")),
                                camel_to_snake(&input.name),
                                solidity_type_to_db_type_binary(&input.type_)
                            );

                            vec![AbiProperty::new(value, &input.name, &input.type_, path.clone())]
                        }
                        GenerateAbiPropertiesType::PostgresColumnsNamesOnly
                        | GenerateAbiPropertiesType::CsvHeaderNames => {
                            let value = format!(
                                "{}{}",
                                prefix.map_or_else(|| "".to_string(), |p| format!("{p}_")),
                                camel_to_snake(&input.name),
                            );

                            vec![AbiProperty::new(value, &input.name, &input.type_, path.clone())]
                        }
                        GenerateAbiPropertiesType::Object => {
                            let value = format!(
                                "{}{}",
                                prefix.map_or_else(|| "".to_string(), |p| format!("{p}.")),
                                camel_to_snake(&input.name),
                            );

                            vec![AbiProperty::new(value, &input.name, &input.type_, path.clone())]
                        }
                        GenerateAbiPropertiesType::ClickhouseWithDataTypes => {
                            let value = format!(
                                "\"{}{}\" {}",
                                prefix.map_or_else(|| "".to_string(), |p| format!("{}_", p)),
                                camel_to_snake(&input.name),
                                solidity_type_to_clickhouse_type(&input.type_)
                            );

                            vec![AbiProperty::new(value, &input.name, &input.type_, path.clone())]
                        }
                    }
                }
            })
            .collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ABIItem {
    #[serde(default)]
    pub inputs: Vec<ABIInput>,

    #[serde(default)]
    pub name: String,

    #[serde(rename = "type", default)]
    pub type_: String,
}

#[derive(thiserror::Error, Debug)]
pub enum ReadAbiError {
    #[error("Could not find ABI path: {0}")]
    AbiPathDoesNotExist(String),

    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(#[from] std::io::Error),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("{0}")]
    ParseAbiError(#[from] ParseAbiError),
}

impl ABIItem {
    pub fn format_event_signature(&self) -> Result<String, ParamTypeError> {
        let name = &self.name;
        let params = self
            .inputs
            .iter()
            .map(Self::format_param_type)
            .collect::<Result<Vec<_>, _>>()?
            .join(",");

        Ok(format!("{name}({params})"))
    }

    fn format_param_type(input: &ABIInput) -> Result<String, ParamTypeError> {
        let base_type = input.type_.split('[').next().unwrap_or(&input.type_);
        let array_suffix = input.type_.strip_prefix(base_type).unwrap_or("");

        let type_str = match base_type {
            "tuple" => {
                let inner = input
                    .components
                    .as_ref()
                    .ok_or(ParamTypeError::MissingComponents)?
                    .iter()
                    .map(Self::format_param_type)
                    .collect::<Result<Vec<_>, _>>()?
                    .join(",");
                format!("({inner})")
            }
            _ => base_type.to_string(),
        };

        Ok(format!("{type_str}{array_suffix}"))
    }

    pub fn extract_event_names_and_signatures_from_abi(
        abi_json: Vec<ABIItem>,
    ) -> Result<Vec<EventInfo>, ParamTypeError> {
        let mut events = Vec::new();
        for item in abi_json.into_iter() {
            if item.type_ == "event" {
                events.push(EventInfo::new(item)?);
            }
        }
        disambiguate_duplicate_event_names(&mut events);
        Ok(events)
    }

    pub fn read_abi_items(
        project_path: &Path,
        contract: &Contract,
    ) -> Result<Vec<ABIItem>, ReadAbiError> {
        let abi_str = contract.parse_abi(project_path)?;
        let abi_items: Vec<ABIItem> = serde_json::from_str(&abi_str)?;

        // Get events from include_events
        let include_event_names: Vec<String> = contract
            .include_events
            .as_ref()
            .map(|events| events.iter().map(|a| a.name.clone()).collect())
            .unwrap_or_default();

        // Get events from tables
        let table_event_names = contract.get_table_event_names();

        // If both are empty, return all events (backward compatible behavior)
        if include_event_names.is_empty() && table_event_names.is_empty() {
            return Ok(abi_items);
        }

        // Combine both sets of event names
        let all_needed_events: HashSet<String> =
            include_event_names.into_iter().chain(table_event_names).collect();

        // Filter to only include needed events (keep all non-event items)
        let filtered_abi_items = abi_items
            .into_iter()
            .filter(|item| item.type_ != "event" || all_needed_events.contains(&item.name))
            .collect();

        Ok(filtered_abi_items)
    }

    pub fn get_abi_items(
        project_path: &Path,
        contract: &Contract,
        is_filter: bool,
    ) -> Result<Vec<ABIItem>, ReadAbiError> {
        let mut abi_items = ABIItem::read_abi_items(project_path, contract)?;

        if is_filter {
            let filter_event_names: HashSet<String> = contract
                .details
                .iter()
                .filter_map(|detail| detail.filter.clone())
                .flat_map(|events| match events {
                    ValueOrArray::Value(event) => vec![event.event_name],
                    ValueOrArray::Array(event_array) => {
                        event_array.into_iter().map(|e| e.event_name).collect()
                    }
                })
                .collect();

            abi_items = abi_items
                .iter()
                .filter(|item| item.type_ == "event" && filter_event_names.contains(&item.name))
                .cloned()
                .collect();
        }

        Ok(abi_items)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventInfo {
    /// Rust type name and SQL identifier. Equals [`Self::abi_name`] when that
    /// name is unique in the ABI. Overloaded copies are `Name_0`, `Name_1`, …
    /// (alloy's suffix), because generated structs and tables cannot share a name.
    pub name: String,
    /// Solidity event name, before disambiguation. YAML (`include_events`,
    /// filters, streams, `index_event_in_order`) refers to this.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    abi_name: String,
    pub inputs: Vec<ABIInput>,
    signature: String,
    struct_result: String,
    struct_data: String,
}

/// Alloy suffixes every overload (`Swap_0`, `Swap_1`), not just the second
/// copy. A name that appears once is left exactly as written. A candidate that
/// is already taken (the ABI also has an event literally named `Foo_0`) skips
/// to the next free index.
fn disambiguate_duplicate_event_names(events: &mut [EventInfo]) {
    let mut counts: HashMap<String, usize> = HashMap::new();
    for event in events.iter() {
        *counts.entry(event.abi_name().to_string()).or_insert(0) += 1;
    }

    let mut taken: HashSet<String> = events
        .iter()
        .filter(|event| counts.get(event.abi_name()).copied().unwrap_or(0) <= 1)
        .map(|event| event.name.clone())
        .collect();

    let mut next_index: HashMap<String, usize> = HashMap::new();
    for event in events.iter_mut() {
        let abi_name = event.abi_name().to_string();
        if counts.get(&abi_name).copied().unwrap_or(0) <= 1 {
            continue;
        }
        let index = next_index.entry(abi_name.clone()).or_insert(0);
        loop {
            let candidate = format!("{abi_name}_{index}");
            *index += 1;
            if taken.insert(candidate.clone()) {
                event.apply_unique_name(candidate);
                break;
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum CreateCsvFileForEvent {
    #[error("Could not create the dir {0}")]
    CreateDirFailed(std::io::Error),
}

impl EventInfo {
    pub fn new(item: ABIItem) -> Result<Self, ParamTypeError> {
        let struct_result = format!("{}Result", item.name);
        let struct_data = format!("{}Data", item.name);
        let signature = item.format_event_signature()?;
        Ok(EventInfo {
            abi_name: item.name.clone(),
            name: item.name,
            inputs: item.inputs,
            signature,
            struct_result,
            struct_data,
        })
    }

    /// Solidity name. YAML and stream filters use this, not [`Self::name`].
    pub fn abi_name(&self) -> &str {
        if self.abi_name.is_empty() {
            &self.name
        } else {
            &self.abi_name
        }
    }

    /// Canonical `Name(type,type)` preimage. Unchanged by disambiguation, so
    /// topic0 still matches the chain.
    pub fn signature(&self) -> &str {
        &self.signature
    }

    fn apply_unique_name(&mut self, unique: String) {
        self.struct_result = format!("{unique}Result");
        self.struct_data = format!("{unique}Data");
        self.name = unique;
    }

    pub fn topic_id(&self) -> B256 {
        let event_signature = self.signature.clone();

        keccak256(event_signature)
    }

    pub fn topic_id_as_hex_string(&self) -> String {
        format!("{:x}", self.topic_id())
    }

    pub fn struct_result(&self) -> &str {
        &self.struct_result
    }

    pub fn struct_data(&self) -> &str {
        &self.struct_data
    }

    pub fn csv_headers_for_event(&self) -> Vec<String> {
        let mut headers: Vec<String> = ABIInput::generate_abi_name_properties(
            &self.inputs,
            &GenerateAbiPropertiesType::CsvHeaderNames,
            None,
        )
        .into_iter()
        .map(|m| m.value)
        .collect();

        headers.insert(0, r#"contract_address"#.to_string());
        headers.push(r#"tx_hash"#.to_string());
        headers.push(r#"block_number"#.to_string());
        headers.push(r#"block_hash"#.to_string());
        headers.push(r#"network"#.to_string());
        headers.push(r#"tx_index"#.to_string());
        headers.push(r#"log_index"#.to_string());

        headers
    }

    pub fn create_csv_file_for_event(
        &self,
        project_path: &Path,
        contract_name: &str,
        csv_path: &str,
    ) -> Result<String, CreateCsvFileForEvent> {
        let csv_file_name = format!("{}-{}.csv", contract_name, self.name).to_lowercase();
        let csv_folder = project_path.join(csv_path).join(contract_name);

        // Create directory if it does not exist.
        if let Err(e) = fs::create_dir_all(&csv_folder) {
            return Err(CreateCsvFileForEvent::CreateDirFailed(e));
        }

        // Create last-synced-blocks if it does not exist.
        if let Err(e) = fs::create_dir_all(csv_folder.join("last-synced-blocks")) {
            return Err(CreateCsvFileForEvent::CreateDirFailed(e));
        }

        Ok(csv_folder.join(csv_file_name).display().to_string())
    }
}

pub struct GetAbiItemWithDbMap {
    pub abi_item: ABIInput,
    pub db_column_name: String,
}

#[derive(thiserror::Error, Debug)]
pub enum GetAbiItemWithDbMapError {
    #[error("Parameter not found: {0}")]
    ParameterNotFound(String),
}

pub fn get_abi_item_with_db_map(
    abi_items: &[ABIItem],
    event_name: &str,
    parameter_mapping: &[&str],
) -> Result<GetAbiItemWithDbMap, GetAbiItemWithDbMapError> {
    let event_item = abi_items.iter().find(|item| item.name == event_name && item.type_ == "event");

    match event_item {
        Some(item) => {
            let mut current_inputs = &item.inputs;
            let mut db_column_name = String::new();

            for param in parameter_mapping {
                match current_inputs.iter().find(|input| input.name == *param) {
                    Some(input) => {
                        if !db_column_name.is_empty() {
                            db_column_name.push('_');
                        }
                        db_column_name.push_str(&camel_to_snake(&input.name));

                        if param
                            == parameter_mapping
                                .last()
                                .expect("Parameter mapping should have at least one element")
                        {
                            return Ok(GetAbiItemWithDbMap {
                                abi_item: input.clone(),
                                db_column_name,
                            });
                        } else {
                            current_inputs = match input.type_.as_str() {
                                "tuple" => {
                                    if let Some(ref components) = input.components {
                                        components
                                    } else {
                                        return Err(GetAbiItemWithDbMapError::ParameterNotFound(format!(
                                            "Parameter {param} is not a nested structure in event {event_name} of contract"
                                        )));
                                    }
                                },
                                _ => return Err(GetAbiItemWithDbMapError::ParameterNotFound(format!(
                                    "Parameter {param} is not a nested structure in event {event_name} of contract"
                                ))),
                            };
                        }
                    }
                    None => {
                        return Err(GetAbiItemWithDbMapError::ParameterNotFound(format!(
                            "Parameter {param} not found in event {event_name} of contract"
                        )));
                    }
                }
            }

            Err(GetAbiItemWithDbMapError::ParameterNotFound(format!(
                "Parameter {} not found in event {} of contract",
                parameter_mapping.join("."),
                event_name
            )))
        }
        None => Err(GetAbiItemWithDbMapError::ParameterNotFound(format!(
            "Event {event_name} not found in contract ABI"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events_from(json: serde_json::Value) -> Vec<EventInfo> {
        let items: Vec<ABIItem> = serde_json::from_value(json).expect("abi json");
        ABIItem::extract_event_names_and_signatures_from_abi(items).expect("events")
    }

    #[test]
    fn duplicate_event_names_get_distinct_rust_type_names() {
        // Two events can share a Solidity name and differ by inputs. Generated
        // structs are named after `EventInfo::name`, so a shared name does not compile.
        let events = events_from(serde_json::json!([
            {"type":"event","name":"Lens_Account_MetadataURISet","inputs":[{"name":"metadataURI","type":"string"}],"anonymous":false},
            {"type":"event","name":"Bar","inputs":[],"anonymous":false},
            {"type":"event","name":"Lens_Account_MetadataURISet","inputs":[{"name":"metadataURI","type":"string"},{"name":"source","type":"address"}],"anonymous":false}
        ]));

        assert_eq!(events[0].name, "Lens_Account_MetadataURISet_0");
        assert_eq!(events[0].abi_name(), "Lens_Account_MetadataURISet");
        assert_eq!(events[0].struct_data(), "Lens_Account_MetadataURISet_0Data");
        assert_eq!(events[0].struct_result(), "Lens_Account_MetadataURISet_0Result");
        assert!(events[0].signature().starts_with("Lens_Account_MetadataURISet("));
        assert!(!events[0].signature().contains("_0"));
        assert_eq!(events[1].name, "Bar");
        assert_eq!(events[1].abi_name(), "Bar");
        assert_eq!(events[1].struct_data(), "BarData");
        assert_eq!(events[2].name, "Lens_Account_MetadataURISet_1");
        assert_eq!(events[2].abi_name(), "Lens_Account_MetadataURISet");
        assert_eq!(events[2].struct_data(), "Lens_Account_MetadataURISet_1Data");
        assert_ne!(events[0].topic_id(), events[2].topic_id());
    }

    #[test]
    fn duplicate_suffix_skips_a_name_the_abi_already_uses() {
        let events = events_from(serde_json::json!([
            {"type":"event","name":"Foo","inputs":[{"name":"a","type":"uint256"}],"anonymous":false},
            {"type":"event","name":"Foo_0","inputs":[],"anonymous":false},
            {"type":"event","name":"Foo","inputs":[{"name":"a","type":"address"}],"anonymous":false}
        ]));
        assert_eq!(events[0].name, "Foo_1");
        assert_eq!(events[0].abi_name(), "Foo");
        assert_eq!(events[1].name, "Foo_0");
        assert_eq!(events[1].abi_name(), "Foo_0");
        assert_eq!(events[2].name, "Foo_2");
        assert_eq!(events[2].abi_name(), "Foo");
    }

    #[test]
    fn unique_event_name_is_left_alone() {
        let events = events_from(serde_json::json!([
            {"type":"event","name":"Transfer","inputs":[
                {"name":"from","type":"address"},
                {"name":"to","type":"address"},
                {"name":"value","type":"uint256"}
            ],"anonymous":false}
        ]));
        assert_eq!(events[0].name, "Transfer");
        assert_eq!(events[0].abi_name(), "Transfer");
        assert_eq!(events[0].signature(), "Transfer(address,address,uint256)");
        assert_eq!(events[0].struct_result(), "TransferResult");
        assert_eq!(events[0].struct_data(), "TransferData");
    }
}
