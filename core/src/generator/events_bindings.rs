use std::path::{Path, PathBuf};

use serde_json::Value;

use super::{
    generate_bulk_write_code, GENERATED_ALLOW_ATTRS, GENERATED_FILE_HEADER, TRANSACTION_HINT,
};
use crate::abi::AbiProperty;
use crate::helpers::{is_irregular_width_solidity_integer_type, is_solidity_static_bytes_type};
use crate::{
    abi::{
        ABIInput, ABIItem, CreateCsvFileForEvent, EventInfo, GenerateAbiPropertiesType,
        ParamTypeError, ReadAbiError,
    },
    database::{
        generate::generate_event_table_full_name,
        postgres::generate::generate_column_names_only_with_base_properties,
    },
    helpers::camel_to_snake,
    manifest::{
        contract::{Contract, ParseAbiError},
        storage::{CsvDetails, Storage},
    },
    types::code::Code,
    EthereumSqlTypeWrapper,
};

pub fn abigen_contract_name(contract: &Contract) -> String {
    format!("Rindexer{}Gen", contract.name)
}

pub fn abigen_contract_file_name(contract: &Contract) -> String {
    format!("{}_abi_gen", camel_to_snake(&contract.name))
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateStructsError {
    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(#[from] std::io::Error),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("Invalid ABI JSON format")]
    InvalidAbiJsonFormat,

    #[error("{0}")]
    ParseAbiError(#[from] ParseAbiError),
}

fn generate_structs(
    project_path: &Path,
    contract: &Contract,
) -> Result<Code, GenerateStructsError> {
    // TODO - this could be shared with `get_abi_items`
    let abi_str = contract.parse_abi(project_path)?;

    let abi_json: Value = serde_json::from_str(&abi_str)?;

    let mut structs = Code::blank();

    for item in abi_json.as_array().ok_or(GenerateStructsError::InvalidAbiJsonFormat)?.iter() {
        if item["type"] == "event" {
            let event_name = item["name"].as_str().unwrap_or_default();
            let struct_result = format!("{event_name}Result");
            let struct_data = format!("{event_name}Data");

            structs.push_str(&Code::new(format!(
                r#"
                    pub type {struct_data} = {abigen_name}::{event_name};

                    #[derive(Debug, Clone)]
                    pub struct {struct_result} {{
                        pub event_data: {struct_data},
                        pub tx_information: TxInformation
                    }}

                    impl HasTxInformation for {struct_result} {{
                        fn tx_information(&self) -> &TxInformation {{
                            &self.tx_information
                        }}
                    }}
                "#,
                struct_result = struct_result,
                struct_data = struct_data,
                abigen_name = abigen_contract_name(contract),
            )));
        }
    }

    Ok(structs)
}

fn generate_event_enums_code(event_info: &[EventInfo]) -> Code {
    Code::new(
        event_info
            .iter()
            .map(|info| format!("{}({}Event<TExtensions>),", info.name, info.name))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn generate_event_type_name(name: &str) -> String {
    format!("{name}EventType")
}

fn generate_topic_ids_match_arms_code(event_type_name: &str, event_info: &[EventInfo]) -> Code {
    Code::new(
        event_info
            .iter()
            .map(|info| {
                format!(
                    "{}::{}(_) => \"0x{}\",",
                    event_type_name,
                    info.name,
                    info.topic_id_as_hex_string()
                )
            })
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn generate_event_names_match_arms_code(event_type_name: &str, event_info: &[EventInfo]) -> Code {
    Code::new(
        event_info
            .iter()
            .map(|info| {
                format!("{}::{}(_) => \"{}\",", event_type_name, info.name, info.abi_name())
            })
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn generate_register_match_arms_code(event_type_name: &str, event_info: &[EventInfo]) -> Code {
    Code::new(
        event_info
            .iter()
            .map(|info| {
                format!(
                    r#"
                    {}::{}(event) => {{
                        let reorg_sender = Some(event.context.reorg_tx.clone());
                        let event = Arc::new(event);
                        let callback = Arc::new(move |result| {{
                            let event = Arc::clone(&event);
                            async move {{ event.call(result).await }}.boxed()
                        }});
                        (callback, reorg_sender)
                    }},
                "#,
                    event_type_name, info.name
                )
            })
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn generate_decoder_match_arms_code(event_type_name: &str, event_info: &[EventInfo]) -> Code {
    Code::new(
        event_info
            .iter()
            .map(|info| {
                format!(
                    r#"
                    {event_type_name}::{event_info_name}(_) => {{
                        Arc::new(move |topics: Vec<B256>, data: Bytes| {{
                            match {event_info_name}Data::decode_raw_log(topics, &data[0..]) {{
                                Ok(event) => {{
                                    let result: {event_info_name}Data = event;
                                    Arc::new(result) as Arc<dyn Any + Send + Sync>
                                }}
                                Err(error) => Arc::new(error) as Arc<dyn Any + Send + Sync>,
                            }}
                        }})
                    }}
                "#,
                    event_type_name = event_type_name,
                    event_info_name = info.name
                )
            })
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn generate_csv_instance(
    project_path: &Path,
    contract: &Contract,
    event_info: &EventInfo,
    csv: &Option<CsvDetails>,
) -> Result<Code, CreateCsvFileForEvent> {
    let csv_relative =
        csv.as_ref().map_or(PathBuf::from("generated_csv"), |c| super::csv_path(&c.path));

    let csv_path = project_path.join(&csv_relative);

    if !contract.generate_csv.unwrap_or(true) {
        return Ok(Code::new(format!(
            r#"let csv_path = std::env::current_dir().expect("Failed to get current directory").join(r"{}");
            let csv = AsyncCsvAppender::new(csv_path.to_str().expect("Failed to convert csv path"));"#,
            csv_relative.display(),
        )));
    }

    let csv_path_str = csv_path.to_str().expect("Failed to convert csv path to string");
    // create_csv_file_for_event creates directories at code-gen time as a convenience
    event_info.create_csv_file_for_event(project_path, &contract.name, csv_path_str)?;

    let csv_file_name = format!("{}-{}.csv", contract.name, event_info.name).to_lowercase();
    let relative_csv_file = csv_relative.join(&contract.name).join(&csv_file_name);

    let headers: Vec<String> =
        event_info.csv_headers_for_event().iter().map(|h| format!("\"{h}\"")).collect();

    let headers_with_into: Vec<String> = headers.iter().map(|h| format!("{h}.into()")).collect();

    Ok(Code::new(format!(
        r#"
        let csv_path = std::env::current_dir().expect("Failed to get current directory").join(r"{relative_path}");
        let csv = AsyncCsvAppender::new(csv_path.to_str().expect("Failed to convert csv path"));
        if !csv_path.exists() {{
            csv.append_header(vec![{headers}].into())
                .await
                .expect("Failed to write CSV header");
        }}
    "#,
        relative_path = relative_csv_file.display(),
        headers = headers_with_into.join(", ")
    )))
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateEventCallbackStructsError {
    #[error("{0}")]
    CreateCsvFileForEvent(#[from] CreateCsvFileForEvent),
}

fn generate_event_callback_structs_code(
    project_path: &Path,
    event_info: &[EventInfo],
    contract: &Contract,
    storage: &Storage,
) -> Result<Code, GenerateEventCallbackStructsError> {
    let csv_enabled = storage.csv_enabled();
    let is_filter = contract.is_filter();

    let mut parts = Vec::new();

    for info in event_info {
        let csv_generator = if csv_enabled {
            generate_csv_instance(project_path, contract, info, &storage.csv)?
        } else {
            Code::blank()
        };

        let part = format!(
            r#"
            pub fn {lower_name}_handler<TExtensions, F, Fut>(
                custom_logic: F,
            ) -> {name}EventCallbackType<TExtensions>
            where
                {struct_result}: Clone + 'static,
                F: for<'a> Fn(Vec<{struct_result}>, Arc<EventContext<TExtensions>>) -> Fut
                    + Send
                    + Sync
                    + 'static
                    + Clone,
                Fut: Future<Output = EventCallbackResult<()>> + Send + 'static,
                TExtensions: Send + Sync + 'static,
            {{
                Arc::new(move |results, context| {{
                    let custom_logic = custom_logic.clone();
                    let results = results.clone();
                    let context = Arc::clone(&context);
                    async move {{ (custom_logic)(results, context).await }}.boxed()
                }})
            }}

            type {name}EventCallbackType<TExtensions> = Arc<
                dyn for<'a> Fn(&'a Vec<{struct_result}>, Arc<EventContext<TExtensions>>) -> BoxFuture<'a, EventCallbackResult<()>>
                    + Send
                    + Sync,
                >;

            pub struct {name}Event<TExtensions> where TExtensions: Send + Sync + 'static {{
                callback: {name}EventCallbackType<TExtensions>,
                context: Arc<EventContext<TExtensions>>,
            }}

            impl<TExtensions> {name}Event<TExtensions> where TExtensions: Send + Sync + 'static {{
                pub async fn handler<F, Fut>(closure: F, extensions: TExtensions) -> Self
                where
                    {struct_result}: Clone + 'static,
                    F: for<'a> Fn(Vec<{struct_result}>, Arc<EventContext<TExtensions>>) -> Fut
                        + Send
                        + Sync
                        + 'static
                        + Clone,
                    Fut: Future<Output = EventCallbackResult<()>> + Send + 'static,
                {{
                    {csv_generator}

                    let (reorg_tx, _) = tokio::sync::broadcast::channel(16);
                    Self {{
                        callback: {lower_name}_handler(closure),
                        context: Arc::new(EventContext {{
                            {database}
                            {csv}
                            extensions: Arc::new(extensions),
                            reorg_tx,
                        }}),
                    }}
                }}
            }}

            #[async_trait]
            impl<TExtensions> EventCallback for {name}Event<TExtensions> where TExtensions: Send + Sync {{
                async fn call(&self, events: Vec<EventResult>) -> EventCallbackResult<()> {{
                    {event_callback_events_len}

                    // note some can not downcast because it cant decode
                    // this happens on events which failed decoding due to
                    // not having the right abi for example
                    // transfer events with 2 indexed topics cant decode
                    // transfer events with 3 indexed topics
                    let result: Vec<{struct_result}> = events.into_iter()
                        .filter_map(|item| {{
                            item.decoded_data.downcast::<{struct_data}>()
                                .ok()
                                .map(|arc| {struct_result} {{
                                    event_data: (*arc).clone(),
                                    tx_information: item.tx_information
                                }})
                        }})
                        .collect();

                    {event_callback_return}
                }}
            }}
            "#,
            name = info.name,
            lower_name = info.name.to_lowercase(),
            struct_result = info.struct_result(),
            struct_data = info.struct_data(),
            database = if storage.postgres_enabled() {
                "database: get_or_init_postgres_client().await,"
            } else if storage.clickhouse_enabled() {
                "database: get_or_init_clickhouse_client().await,"
            } else {
                ""
            },
            csv = if csv_enabled { r#"csv: Arc::new(csv),"# } else { "" },
            csv_generator = csv_generator,
            event_callback_events_len =
                if !is_filter { "let events_len = events.len();" } else { "" },
            event_callback_return = if !is_filter {
                format!(
                    r#"
                    if result.len() == events_len {{
                        (self.callback)(&result, Arc::clone(&self.context)).await
                    }} else {{
                        panic!("{name}Event: Unexpected data type - expected: {struct_data}")
                    }}
                    "#,
                    name = info.name,
                    struct_data = info.struct_data()
                )
            } else {
                "(self.callback)(&result, Arc::clone(&self.context)).await".to_string()
            }
        );

        parts.push(part);
    }

    Ok(Code::new(parts.join("\n")))
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateEventBindingCodeError {
    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(#[from] std::io::Error),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("{0}")]
    GenerateStructsError(#[from] GenerateStructsError),

    #[error("{0}")]
    GenerateEventCallbackStructsError(#[from] GenerateEventCallbackStructsError),
}

fn generate_event_bindings_code(
    project_path: &Path,
    indexer_name: &str,
    contract: &Contract,
    storage: &Storage,
    event_info: Vec<EventInfo>,
) -> Result<Code, GenerateEventBindingCodeError> {
    let event_type_name = generate_event_type_name(&contract.name);
    let code = Code::new(format!(
        r#"{GENERATED_ALLOW_ATTRS}
{GENERATED_FILE_HEADER}

use super::{abigen_file_name}::{{
    {abigen_name}::{{self, {abigen_name}Instance, {abigen_name}Events}}
}};
use std::{{any::Any, sync::Arc}};
use std::error::Error;
use std::future::Future;
use std::collections::HashMap;
use std::pin::Pin;
use std::path::{{Path, PathBuf}};
use alloy::primitives::{{Address, Bytes, B256}};
use alloy::sol_types::{{SolEvent, SolEventInterface, SolType}};
use rindexer::{{
    async_trait,
    {csv_import}
    generate_random_id,
    FutureExt,
    blockclock::BlockClock,
    event::{{
        callback_registry::{{
            EventCallbackRegistry, EventCallbackRegistryInformation, EventCallbackResult,
            EventResult, TxInformation, HasTxInformation
        }},
        contract_setup::{{ContractInformation, NetworkContract}},
    }},
    manifest::{{
        contract::{{Contract, ContractDetails}},
        yaml::read_manifest,
    }},
    provider::{{ChainProvider, JsonRpcCachedProvider}},
    {postgres_client_import}
}};
use super::super::super::super::typings::networks::get_provider_cache_for_network;
{postgres_import}

{structs}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[async_trait]
trait EventCallback {{
    async fn call(&self, events: Vec<EventResult>) -> EventCallbackResult<()>;
}}

pub struct EventContext<TExtensions> where TExtensions: Send + Sync {{
    {event_context_database}
    {event_context_csv}
    pub extensions: Arc<TExtensions>,
    reorg_tx: tokio::sync::broadcast::Sender<rindexer::ReorgEvent>,
}}

impl<TExtensions> EventContext<TExtensions> where TExtensions: Send + Sync {{
    /// Subscribe to reorg events. Returns a receiver that will get notified
    /// whenever a reorg is detected and recovery is complete.
    pub fn reorg_receiver(&self) -> tokio::sync::broadcast::Receiver<rindexer::ReorgEvent> {{
        self.reorg_tx.subscribe()
    }}
}}

// didn't want to use option or none made harder DX
// so a blank struct makes interface nice
pub struct NoExtensions {{}}
pub fn no_extensions() -> NoExtensions {{
    NoExtensions {{}}
}}

{event_callback_structs}

pub enum {event_type_name}<TExtensions> where TExtensions: 'static + Send + Sync {{
    {event_enums}
}}

impl<TExtensions> {event_type_name}<TExtensions> where TExtensions: 'static + Send + Sync {{
    pub fn topic_id(&self) -> &'static str {{
        match self {{
            {topic_ids_match_arms}
        }}
    }}

    pub fn event_name(&self) -> &'static str {{
        match self {{
            {event_names_match_arms}
        }}
    }}

    pub fn contract_name(&self) -> String {{
        "{raw_contract_name}".to_string()
    }}

    async fn get_provider(&self, network: &str) -> Arc<dyn ChainProvider> {{
        get_provider_cache_for_network(network).await
    }}

    fn decoder(&self, network: &str) -> Arc<dyn Fn(Vec<B256>, Bytes) -> Arc<dyn Any + Send + Sync> + Send + Sync> {{
        match self {{
            {decoder_match_arms}
        }}
    }}

    pub async fn register(self, manifest_path: &PathBuf, registry: &mut EventCallbackRegistry) {{
        let rindexer_yaml = read_manifest(manifest_path).expect("Failed to read rindexer.yaml");
        let topic_id = self.topic_id();
        let contract_name = self.contract_name();
        let event_name = self.event_name();

        let contract_details = rindexer_yaml
            .all_contracts()
            .iter()
            .find(|c| c.name == contract_name)
            .unwrap_or_else(|| panic!("Contract {{}} not found please make sure its defined in the rindexer.yaml",
                contract_name))
            .clone();

          let index_event_in_order = contract_details
            .index_event_in_order
            .as_ref()
            .is_some_and(|vec| vec.contains(&event_name.to_string()));

        // Expect providers to have been initialized, but it's an async init so this should
        // be fast but for correctness we must await each future.
        let mut providers = HashMap::new();
        for n in contract_details.details.iter() {{
            let provider: Arc<dyn ChainProvider> = self.get_provider(&n.network).await;
            providers.insert(n.network.clone(), provider);
        }}

        let contract = ContractInformation {{
            name: contract_details.before_modify_name_if_filter_readonly().into_owned(),
            details: contract_details
                .details
                .iter()
                .map(|c| {{
                    let provider = providers.get(&c.network).expect("must have a provider").clone();

                    NetworkContract {{
                        id: generate_random_id(10),
                        network: c.network.clone(),
                        cached_provider: provider.clone(),
                        block_clock: BlockClock::new(
                            rindexer_yaml.timestamps,
                            rindexer_yaml.config.timestamp_sample_rate,
                            provider.clone(),
                        ),
                        decoder: self.decoder(&c.network),
                        indexing_contract_setup: c.indexing_contract_setup(manifest_path),
                        start_block: c.start_block,
                        end_block: c.end_block,
                        disable_logs_bloom_checks: rindexer_yaml
                                                    .networks
                                                    .iter()
                                                    .find(|n| n.name == c.network)
                                                    .is_some_and(|n| n.disable_logs_bloom_checks.unwrap_or_default()),
                    }}
                }})
                .collect(),
            abi: contract_details.abi,
            reorg_safe_distance: contract_details.reorg_safe_distance,
        }};

        let (callback, reorg_sender): (
            Arc<dyn Fn(Vec<EventResult>) -> BoxFuture<'static, EventCallbackResult<()>> + Send + Sync>,
            Option<tokio::sync::broadcast::Sender<rindexer::ReorgEvent>>,
        ) = match self {{
            {register_match_arms}
        }};

       registry.register_event(EventCallbackRegistryInformation {{
            id: generate_random_id(10),
            indexer_name: "{indexer_name}".to_string(),
            event_name: event_name.to_string(),
            index_event_in_order,
            topic_id: topic_id.parse::<B256>().unwrap(),
            contract,
            callback,
            tables: Arc::new(vec![]),
            reorg_sender,
            streams_clients: Arc::new(None),
            providers: Arc::new(providers),
            constants: Arc::new(rindexer_yaml.constants.clone()),
            multicall_addresses: Arc::new(
                rindexer_yaml.networks.iter()
                    .map(|n| (n.name.clone(), n.multicall3_address.clone()))
                    .collect(),
            ),
        }});
    }}
}}
"#,
        postgres_import = if storage.postgres_enabled() {
            "use super::super::super::super::typings::database::get_or_init_postgres_client;"
        } else if storage.clickhouse_enabled() {
            "use super::super::super::super::typings::database::get_or_init_clickhouse_client;"
        } else {
            ""
        },
        postgres_client_import = if storage.postgres_enabled() {
            "PostgresClient,"
        } else if storage.clickhouse_enabled() {
            "ClickhouseClient,"
        } else {
            ""
        },
        csv_import = if storage.csv_enabled() { "AsyncCsvAppender," } else { "" },
        abigen_file_name = abigen_contract_file_name(contract),
        abigen_name = abigen_contract_name(contract),
        structs = generate_structs(project_path, contract)?,
        event_type_name = event_type_name,
        event_context_database = if storage.postgres_enabled() {
            "pub database: Arc<PostgresClient>,"
        } else if storage.clickhouse_enabled() {
            "pub database: Arc<ClickhouseClient>,"
        } else {
            ""
        },
        event_context_csv =
            if storage.csv_enabled() { "pub csv: Arc<AsyncCsvAppender>," } else { "" },
        event_callback_structs =
            generate_event_callback_structs_code(project_path, &event_info, contract, storage)?,
        event_enums = generate_event_enums_code(&event_info),
        topic_ids_match_arms = generate_topic_ids_match_arms_code(&event_type_name, &event_info),
        event_names_match_arms =
            generate_event_names_match_arms_code(&event_type_name, &event_info),
        raw_contract_name = contract.raw_name(),
        decoder_match_arms = generate_decoder_match_arms_code(&event_type_name, &event_info),
        register_match_arms = generate_register_match_arms_code(&event_type_name, &event_info)
    ));

    Ok(code)
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateEventBindingsError {
    #[error("{0}")]
    ReadAbi(#[from] ReadAbiError),

    #[error("{0}")]
    GenerateEventBindingCode(#[from] GenerateEventBindingCodeError),

    #[error("{0}")]
    ParamType(#[from] ParamTypeError),
}

pub fn generate_event_bindings(
    project_path: &Path,
    indexer_name: &str,
    contract: &Contract,
    is_filter: bool,
    storage: &Storage,
) -> Result<Code, GenerateEventBindingsError> {
    let abi_items = ABIItem::get_abi_items(project_path, contract, is_filter)?;
    let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;

    generate_event_bindings_code(project_path, indexer_name, contract, storage, event_names)
        .map_err(GenerateEventBindingsError::GenerateEventBindingCode)
}

pub fn generate_event_input_path(property: &AbiProperty) -> (String, bool) {
    let mut path = "result.event_data".to_string();
    let mut is_array = false;

    for current_path in property.path.clone().unwrap_or_default() {
        path = match (current_path.abi_type.ends_with("[]"), is_array) {
            (false, false) => format!("{}.{}", path, current_path.abi_name),
            (true, false) => {
                is_array = true;
                format!("{}.{}.iter().cloned()", path, current_path.abi_name)
            }
            (false, true) => format!("{}.map(|v| v.{})", path, current_path.abi_name),
            (true, true) => format!("{}.flat_map(|v| v.{})", path, current_path.abi_name),
        }
    }

    let full_path = match (property.abi_type.ends_with("[]"), is_array) {
        (_, false) => {
            format!("{}.{}", path, property.abi_name)
        }
        (false, true) => {
            format!("{}.map(|v| v.{})", path, property.abi_name)
        }
        (true, true) => {
            format!("{}.flat_map(|v| v.{})", path, property.abi_name)
        }
    };

    (full_path, is_array)
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateEventHandlersError {
    #[error("{0}")]
    ReadAbiError(#[from] ReadAbiError),

    #[error("{0}")]
    ParamTypeError(#[from] ParamTypeError),
}

pub fn generate_event_handlers(
    project_path: &Path,
    indexer_name: &str,
    is_filter: bool,
    contract: &Contract,
    storage: &Storage,
) -> Result<Code, GenerateEventHandlersError> {
    let abi_items = ABIItem::get_abi_items(project_path, contract, is_filter)?;
    let event_names = ABIItem::extract_event_names_and_signatures_from_abi(abi_items)?;

    let mut imports = String::new();
    let postgres_import = if storage.postgres_enabled() { "PgType, " } else { "" };
    imports.push_str(&format!(
        r#"#![allow(non_snake_case)]
{GENERATED_FILE_HEADER}
use rindexer::{{
    event::callback_registry::EventCallbackRegistry,
    EthereumSqlTypeWrapper, {postgres_import}rindexer_error, rindexer_info
}};
"#
    ));
    imports.push_str("use std::sync::Arc;\n");
    imports.push_str(&format!(
        r#"use std::path::PathBuf;
use alloy::primitives::{{U64, U256, I256}};
use super::super::super::typings::{indexer_name_formatted}::events::{handler_registry_name}::{{no_extensions, {event_type_name}"#,
        indexer_name_formatted = camel_to_snake(indexer_name),
        handler_registry_name = camel_to_snake(&contract.name),
        event_type_name = generate_event_type_name(&contract.name)
    ));

    let mut handlers = String::new();

    let mut registry_fn = String::new();
    registry_fn.push_str(&format!(
        r#"pub async fn {handler_registry_fn_name}_handlers(manifest_path: &PathBuf, registry: &mut EventCallbackRegistry) {{"#,
        handler_registry_fn_name = camel_to_snake(&contract.name),
    ));

    for event in event_names {
        let event_type_name = generate_event_type_name(&contract.name);

        imports.push_str(&format!(r#",{handler_name}Event"#, handler_name = event.name,));

        let abi_name_properties = ABIInput::generate_abi_name_properties(
            &event.inputs,
            &GenerateAbiPropertiesType::Object,
            None,
        );

        let mut csv_write = String::new();
        // this checks storage enabled as well
        if !storage.csv_disable_create_headers() {
            let mut csv_data = String::new();
            csv_data.push_str(r#"result.tx_information.address.to_string(),"#);

            for property in &abi_name_properties {
                let (path, is_array) = generate_event_input_path(property);

                let formatted_path = match is_array {
                    true => {
                        format!(r#"{path}.map(|v| v.to_string()).collect::<Vec<_>>().join(",")"#)
                    }
                    false => format!("{path}.to_string()"),
                };

                csv_data.push_str(&format!(r#"{formatted_path}, "#));

                csv_data.push('\n')
            }

            csv_data.push_str(r#"result.tx_information.transaction_hash.to_string(),"#);
            csv_data.push_str(r#"result.tx_information.block_number.to_string(),"#);
            csv_data.push_str(r#"result.tx_information.block_hash.to_string(),"#);
            csv_data.push_str(r#"result.tx_information.network.to_string(),"#);
            csv_data.push_str(r#"result.tx_information.transaction_index.to_string(),"#);
            csv_data.push_str(r#"result.tx_information.log_index.to_string()"#);

            csv_write = format!(r#"csv_bulk_data.push(vec![{csv_data}]);"#,);

            if storage.postgres_disable_create_tables() {
                csv_write = format!(
                    r#"
                      let mut csv_bulk_data: Vec<Vec<String>> = vec![];
                      for result in &results {{
                        {inner_csv_write}
                      }}

                      if !csv_bulk_data.is_empty() {{
                        let csv_result = context.csv.append_bulk(csv_bulk_data).await;
                        if let Err(e) = csv_result {{
                            rindexer_error!("{event_type_name}::{handler_name} inserting csv data: {{:?}}", e);
                            return Err(e.to_string());
                        }}
                      }}
                    "#,
                    inner_csv_write = csv_write,
                    event_type_name = event_type_name,
                    handler_name = event.name,
                );
            }
        }

        let mut postgres_write = String::new();
        // Postgres is written and CSV rows are built (`csv_write` above): both go
        // in one transaction.
        let postgres_and_csv =
            !storage.postgres_disable_create_tables() && !storage.csv_disable_create_headers();

        // this checks storage enabled as well
        if !storage.postgres_disable_create_tables() || !storage.clickhouse_disable_create_tables()
        {
            let mut data = "vec![\nEthereumSqlTypeWrapper::Address(result.tx_information.address),"
                .to_string();

            let formatter =
                |path: &str, abi_type: &str, wrapper: &Option<EthereumSqlTypeWrapper>| {
                    format!(
                        "{}{}{}",
                        match wrapper {
                            Some(EthereumSqlTypeWrapper::U256(_)) => "U256::from(",
                            Some(EthereumSqlTypeWrapper::I256(_)) => "I256::from(",
                            _ => "",
                        },
                        path,
                        if is_solidity_static_bytes_type(abi_type) {
                            ".into()"
                        } else if matches!(
                            wrapper,
                            Some(EthereumSqlTypeWrapper::I256(_) | EthereumSqlTypeWrapper::U256(_))
                        ) {
                            ")"
                        } else if abi_type.starts_with("int")
                            && is_irregular_width_solidity_integer_type(abi_type)
                        {
                            ".unchecked_into()"
                        } else if abi_type.starts_with("uint")
                            && is_irregular_width_solidity_integer_type(abi_type)
                        {
                            ".to()"
                        } else if abi_type == "string" || abi_type == "bytes" {
                            ".clone()"
                        } else {
                            ""
                        }
                    )
                };

            for property in &abi_name_properties {
                let (path, is_array) = generate_event_input_path(property);

                let wrapper = property.ethereum_sql_type_wrapper.as_ref().unwrap_or_else(|| {
                    panic!("No EthereumSqlTypeWrapper found for: {:?}", property.abi_type)
                });

                let formatted_path = if is_array {
                    format!(
                        r#"{}.map(|item| {}).collect::<Vec<_>>()"#,
                        path,
                        formatter("item", &property.abi_type, &property.ethereum_sql_type_wrapper)
                    )
                } else {
                    formatter(&path, &property.abi_type, &property.ethereum_sql_type_wrapper)
                };

                data.push_str(&format!(
                    "\nEthereumSqlTypeWrapper::{}({}),",
                    wrapper.raw_name(),
                    formatted_path
                ));
            }

            data.push_str(
                "\nEthereumSqlTypeWrapper::B256(result.tx_information.transaction_hash),",
            );
            data.push_str("\nEthereumSqlTypeWrapper::U64(result.tx_information.block_number),");
            data.push_str("\nEthereumSqlTypeWrapper::DateTimeNullable(result.tx_information.block_timestamp_to_datetime()),");
            data.push_str("\nEthereumSqlTypeWrapper::B256(result.tx_information.block_hash),");
            data.push_str(
                "\nEthereumSqlTypeWrapper::String(result.tx_information.network.to_string()),",
            );
            data.push_str(
                "\nEthereumSqlTypeWrapper::U64(result.tx_information.transaction_index),",
            );
            data.push_str("\nEthereumSqlTypeWrapper::U256(result.tx_information.log_index)");
            data.push_str("\n]");

            postgres_write = format!(
                r#"
                    let mut postgres_bulk_data: Vec<Vec<EthereumSqlTypeWrapper>> = vec![];
                    {csv_bulk_data}
                    for result in results.iter() {{
                        {csv_write}
                        let data = {data};
                        postgres_bulk_data.push(data);
                    }}

                    {csv_bulk_insert}

                    if postgres_bulk_data.is_empty() {{
                        return Ok(());
                    }}

                    let rows = [{columns_names}];

                    {insert_call}
                "#,
                insert_call = {
                    // Generated handlers always emit the legacy at-least-once
                    // insert, even for Postgres-only projects: users own these
                    // files and add custom logic inside the handler, and an
                    // atomic cursor commit baked in here would silently skip
                    // that logic on a crash between the commit and the handler
                    // returning (a later yaml `callback_concurrency` bump would
                    // also invalidate any codegen-time safety check). Exactly-once
                    // storage is an explicit opt-in via the public
                    // `insert_bulk_with_cursor` API — the emitted hint points
                    // storage-only handlers at it when their config qualifies
                    // (Postgres sole sink, not a factory discovery event).
                    let atomic_optin_hint = if storage.postgres_enabled()
                        && !storage.csv_enabled()
                        && !contract.is_factory_only_event(event.abi_name())
                    {
                        "// Storage-only handler? `context.database.insert_bulk_with_cursor(...)`\n                    // commits this batch and the last-synced cursor in ONE transaction\n                    // (exactly-once raw events; see the rindexer changelog). Requires\n                    // `callback_concurrency` <= 1 and NO side effects after the call —\n                    // the cursor commits with the rows, so a crash after it will not\n                    // re-run this handler for the batch.\n                    "
                    } else {
                        ""
                    };
                    let transaction_hint = if !storage.postgres_disable_create_tables() {
                        TRANSACTION_HINT
                    } else {
                        ""
                    };
                    generate_bulk_write_code(
                        &format!("{event_type_name}::{}", event.name),
                        &generate_event_table_full_name(indexer_name, &contract.name, &event.name),
                        "&rows",
                        postgres_and_csv,
                        &format!("{transaction_hint}{atomic_optin_hint}"),
                    )
                },
                columns_names = generate_column_names_only_with_base_properties(&event.inputs)
                    .iter()
                    .map(|item| format!("\"{item}\".to_string()"))
                    .collect::<Vec<String>>()
                    .join(", "),
                data = data,
                csv_write = csv_write,
                csv_bulk_data = if storage.csv_enabled() {
                    "let mut csv_bulk_data: Vec<Vec<String>> = vec![];"
                } else {
                    ""
                },
                csv_bulk_insert = if storage.csv_enabled() && !postgres_and_csv {
                    format!(
                        r#"if !csv_bulk_data.is_empty() {{
                        let csv_result = context.csv.append_bulk(csv_bulk_data).await;
                        if let Err(e) = csv_result {{
                            rindexer_error!("{event_type_name}::{handler_name} inserting csv data: {{:?}}", e);
                            return Err(e.to_string());
                        }}
                    }}"#,
                        event_type_name = event_type_name,
                        handler_name = event.name
                    )
                } else {
                    "".to_string()
                }
            );
        }

        let handler = format!(
            r#"
            async fn {handler_fn_name}_handler(manifest_path: &PathBuf, registry: &mut EventCallbackRegistry) {{
                let handler = {handler_name}Event::handler(|results, context| async move {{
                                if results.is_empty() {{
                                    return Ok(());
                                }}

                                {csv_write}
                                {postgres_write}

                                rindexer_info!(
                                    "{contract_name}::{handler_name} - INDEXED - {{}} events",
                                    results.len(),
                                );

                                Ok(())
                            }},
                            no_extensions(),
                          )
                          .await;

                {event_type_name}::{handler_name}(handler).register(manifest_path, registry).await;
            }}
        "#,
            handler_fn_name = camel_to_snake(&event.name),
            handler_name = event.name,
            event_type_name = event_type_name,
            contract_name = contract.name,
            csv_write = if !postgres_write.is_empty() { String::new() } else { csv_write },
            postgres_write = postgres_write,
        );

        handlers.push_str(&handler);

        registry_fn.push_str(&format!(
            r#"
                {handler_fn_name}_handler(manifest_path, registry).await;
            "#,
            handler_fn_name = camel_to_snake(&event.name)
        ));
    }

    imports.push_str("};\n");

    registry_fn.push('}');

    let mut code = String::new();
    code.push_str(&imports);
    code.push_str(&handlers);
    code.push_str(&registry_fn);

    Ok(Code::new(code))
}

#[cfg(test)]
mod tests {
    use super::{generate_event_handlers, generate_event_input_path};
    use crate::{
        abi::{AbiNamePropertiesPath, AbiProperty},
        generator::{
            tests::{assert_postgres_then_csv_in_one_transaction, code_only},
            TRANSACTION_HINT,
        },
        manifest::{contract::Contract, storage::Storage},
    };

    const TRANSFER_ABI: &str = r#"[{"anonymous":false,"inputs":[{"indexed":true,"internalType":"address","name":"from","type":"address"},{"indexed":true,"internalType":"address","name":"to","type":"address"},{"indexed":false,"internalType":"uint256","name":"value","type":"uint256"}],"name":"Transfer","type":"event"}]"#;

    const PLAIN_CONTRACT: &str = r#"
        name: Token
        abi: ./abi.json
        details:
          - network: ethereum
            address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
            start_block: 1
    "#;

    /// Generate handlers for `contract_yaml` against a tempdir project holding
    /// the Transfer ABI, returning the emitted source.
    fn generated_handlers(contract_yaml: &str, storage_yaml: &str) -> String {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("abi.json"), TRANSFER_ABI).expect("write abi");
        let contract: Contract = serde_yaml::from_str(contract_yaml).expect("contract yaml");
        let storage: Storage = serde_yaml::from_str(storage_yaml).expect("storage yaml");
        generate_event_handlers(dir.path(), "TestIndexer", false, &contract, &storage)
            .expect("generate handlers")
            .as_string()
    }

    const OPTIN_HINT: &str = "insert_bulk_with_cursor";

    /// Generated handlers are always the legacy at-least-once insert — users own
    /// these files and add logic inside them, so exactly-once storage is an
    /// explicit per-handler opt-in, not a codegen default.
    fn assert_legacy(code: &str) {
        // the plain insert, or the CSV + Postgres one inside `transaction`
        let calls = code_only(code);
        let insert =
            calls.contains("context.database.insert_bulk(") || calls.contains("tx.insert_bulk(");
        assert!(insert, "expected legacy insert:\n{code}");
        // the opt-in hint COMMENT may name the API — only a real call is a failure
        let atomic_call = code
            .lines()
            .any(|l| l.contains("insert_bulk_with_cursor") && !l.trim_start().starts_with("//"));
        assert!(!atomic_call, "atomic call must never be emitted:\n{code}");
    }

    #[test]
    fn handlers_without_postgres_do_not_import_pg_types() {
        let code = generated_handlers(PLAIN_CONTRACT, "csv:\n  enabled: true");
        assert!(!code.contains("PgType"));
        assert!(!code_only(&code).contains(".transaction("), "csv-only has no database:\n{code}");
    }

    #[test]
    fn postgres_only_emits_legacy_insert_with_atomic_optin_hint() {
        let code = generated_handlers(PLAIN_CONTRACT, "postgres:\n  enabled: true");
        assert_legacy(&code);
        assert!(code.contains(OPTIN_HINT), "expected the opt-in hint comment:\n{code}");
        // one insert is already atomic: no transaction, only a hint for added writes
        assert!(!code_only(&code).contains(".transaction("), "one insert needs none:\n{code}");
        assert!(code.contains(TRANSACTION_HINT), "expected the transaction hint:\n{code}");
    }

    #[test]
    fn csv_without_rows_keeps_the_plain_insert() {
        // `disable_create_headers` builds no CSV rows, so there is nothing to
        // write alongside the insert.
        let storage = "postgres:\n  enabled: true\ncsv:\n  enabled: true\n  path: ./generated_csv\n  disable_create_headers: true";
        let code = generated_handlers(PLAIN_CONTRACT, storage);
        assert_legacy(&code);
        assert!(!code_only(&code).contains(".transaction("), "no csv rows, no tx:\n{code}");
        assert!(code.contains(TRANSACTION_HINT), "expected the transaction hint:\n{code}");
    }

    #[test]
    fn csv_alongside_postgres_writes_both_in_one_transaction() {
        // csv alongside postgres: the cursor must not commit before the csv
        // append, so the cursor opt-in does not apply — no hint. The Postgres
        // insert and then the CSV append run in one transaction, so a failed
        // attempt leaves nothing for the retry to repeat.
        let storage = "postgres:\n  enabled: true\ncsv:\n  enabled: true\n  path: ./generated_csv";
        let code = generated_handlers(PLAIN_CONTRACT, storage);
        assert_legacy(&code);
        assert!(!code.contains(OPTIN_HINT), "csv configs must not get the hint:\n{code}");
        assert!(!code.contains(TRANSACTION_HINT), "the transaction is already emitted:\n{code}");
        assert_postgres_then_csv_in_one_transaction(&code);
    }

    #[test]
    fn clickhouse_with_csv_gets_no_transaction() {
        // `context.database` is a ClickhouseClient here, which has no transaction.
        let storage =
            "clickhouse:\n  enabled: true\ncsv:\n  enabled: true\n  path: ./generated_csv";
        let code = generated_handlers(PLAIN_CONTRACT, storage);
        let insert = code_only(&code).contains("context.database.insert_bulk(");
        assert!(insert, "expected the insert:\n{code}");
        assert!(!code_only(&code).contains(".transaction("), "clickhouse has none:\n{code}");
        assert!(!code.contains(TRANSACTION_HINT), "clickhouse must not get the hint:\n{code}");
    }

    #[test]
    fn factory_discovery_event_emits_legacy_insert_without_hint() {
        // The synthesized discovery contract: every detail is a factory binding
        // for this contract name + event — child-address bookkeeping happens
        // after the callback, so the opt-in is unsafe and must not be suggested.
        let contract = r#"
            name: PoolFactory
            abi: ./abi.json
            details:
              - network: ethereum
                factory:
                  name: PoolFactory
                  address: "0x1F98431c8aD98523631AE4a59f267346ea31F984"
                  event_name: Transfer
                  input_name: pool
                  abi: ./abi.json
        "#;
        let code = generated_handlers(contract, "postgres:\n  enabled: true");
        assert_legacy(&code);
        assert!(!code.contains(OPTIN_HINT), "discovery events must not get the hint:\n{code}");
    }

    #[test]
    fn factory_child_contract_gets_the_optin_hint() {
        // A child contract discovered via a factory: the factory binding points
        // at a DIFFERENT contract name/event, so its own events qualify.
        let contract = r#"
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
        let code = generated_handlers(contract, "postgres:\n  enabled: true");
        assert_legacy(&code);
        assert!(code.contains(OPTIN_HINT), "child contracts should get the hint:\n{code}");
    }

    #[test]
    fn test_top_level_property() {
        let property = AbiProperty::new("test".to_string(), "key", "uint256", None);
        let (path, is_array) = generate_event_input_path(&property);
        assert_eq!(path, "result.event_data.key");
        assert!(!is_array);
    }

    #[test]
    fn test_one_level_deep() {
        let property = AbiProperty::new(
            "test".to_string(),
            "value",
            "string",
            Some(vec![AbiNamePropertiesPath::new("values", "tuple[]")]),
        );

        let (path, is_array) = generate_event_input_path(&property);
        assert_eq!(path, "result.event_data.values.iter().cloned().map(|v| v.value)");
        assert!(is_array);
    }

    #[test]
    fn test_nested_arrays() {
        let property = AbiProperty::new(
            "test".to_string(),
            "value",
            "string",
            Some(vec![
                AbiNamePropertiesPath::new("result", "tuple[]"),
                AbiNamePropertiesPath::new("values", "tuple[]"),
            ]),
        );

        let (path, is_array) = generate_event_input_path(&property);
        assert_eq!(
            path,
            "result.event_data.result.iter().cloned().flat_map(|v| v.values).map(|v| v.value)"
        );
        assert!(is_array);
    }

    /// Verify that the event bindings template uses `Arc<dyn ChainProvider>` for provider types.
    ///
    /// The format template in `generate_event_bindings_code` emits the `get_provider` method
    /// and the `providers` HashMap construction. Both must use the trait object, not the
    /// concrete `JsonRpcCachedProvider`, so the generated code compiles against
    /// `EventCallbackRegistryInformation.providers: HashMap<String, Arc<dyn ChainProvider>>`.
    #[test]
    fn event_bindings_template_uses_dyn_chain_provider() {
        // Read our own source file and verify the template strings
        let source = include_str!("events_bindings.rs");

        // The get_provider method in the template must return Arc<dyn ChainProvider>
        assert!(
            source
                .contains("async fn get_provider(&self, network: &str) -> Arc<dyn ChainProvider>"),
            "events_bindings template must declare get_provider returning Arc<dyn ChainProvider>"
        );

        // The provider variable in register() must be typed as Arc<dyn ChainProvider>
        assert!(
            source.contains("let provider: Arc<dyn ChainProvider> = self.get_provider"),
            "events_bindings template must annotate provider as Arc<dyn ChainProvider>"
        );

        // The import must include ChainProvider
        assert!(
            source.contains("provider::{{ChainProvider,"),
            "events_bindings template must import ChainProvider"
        );
    }

    #[test]
    fn test_complex_path() {
        let property = AbiProperty::new(
            "test".to_string(),
            "name",
            "string",
            Some(vec![
                AbiNamePropertiesPath::new("result", "tuple"),
                AbiNamePropertiesPath::new("data", "tuple[]"),
                AbiNamePropertiesPath::new("values", "tuple[]"),
                AbiNamePropertiesPath::new("value", "tuple"),
            ]),
        );

        let (path, is_array) = generate_event_input_path(&property);
        assert_eq!(
            path,
            "result.event_data.result.data.iter().cloned().flat_map(|v| v.values).map(|v| v.value).map(|v| v.name)"
        );
        assert!(is_array);
    }
}
