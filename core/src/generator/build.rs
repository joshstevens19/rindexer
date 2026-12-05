use std::{
    fs,
    path::{Path, PathBuf},
};

use super::{
    context_bindings::generate_context_code,
    events_bindings::{
        abigen_contract_file_name, abigen_contract_name, generate_event_bindings,
        generate_event_handlers, GenerateEventBindingsError, GenerateEventHandlersError,
    },
    networks_bindings::generate_networks_code,
};
use crate::manifest::contract::Contract;
use crate::{
    generator::database_bindings::{generate_clickhouse_code, generate_postgres_code},
    generator::trace_bindings::{
        generate_trace_bindings, generate_trace_handlers, trace_abigen_contract_file_name,
        GenerateTraceBindingsError, GenerateTraceHandlersError,
    },
    helpers::{
        camel_to_snake, create_mod_file, format_all_files_for_project, write_file,
        CreateModFileError, WriteFileError,
    },
    indexer::{
        native_transfer::{NATIVE_TRANSFER_ABI, NATIVE_TRANSFER_CONTRACT_NAME},
        Indexer,
    },
    manifest::{
        contract::ParseAbiError,
        core::Manifest,
        network::Network,
        storage::Storage,
        yaml::{read_manifest, ReadManifestError, YAML_CONFIG_NAME},
    },
    types::code::Code,
};

fn generate_file_location(output: &Path, location: &str) -> PathBuf {
    let mut path = PathBuf::from(output);
    path.push(format!("{location}.rs"));
    path
}

#[derive(thiserror::Error, Debug)]
pub enum WriteNetworksError {
    #[error("{0}")]
    CanNotWriteNetworksCode(#[from] WriteFileError),
}

fn write_networks(output: &Path, networks: &[Network]) -> Result<(), WriteNetworksError> {
    let networks_code = generate_networks_code(networks);
    write_file(&generate_file_location(output, "networks"), networks_code.as_str())?;

    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum WriteGlobalError {
    #[error("{0}")]
    CanNotWriteGlobalCode(#[from] WriteFileError),

    #[error("{0}")]
    CouldNotDeleteGlobalContractFile(#[from] std::io::Error),
}

fn write_global(
    output: &Path,
    global_contracts: &[Contract],
    networks: &[Network],
) -> Result<(), WriteGlobalError> {
    let global_contract_file_path = generate_file_location(output, "global_contracts");
    if global_contract_file_path.exists() {
        fs::remove_file(&global_contract_file_path)?;
    }

    let context_code = generate_context_code(global_contracts, networks);
    write_file(&global_contract_file_path, context_code.as_str())?;

    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum WriteIndexerEvents {
    #[error("Could not write events code: {0}")]
    CouldNotWriteEventsCode(#[from] WriteFileError),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("Could not generate Abigen instance")]
    CouldNotCreateAbigenInstance,

    #[error("Could not generate ABI")]
    CouldNotGenerateAbi,

    #[error("Could not write abigen code: {0}")]
    CouldNotWriteAbigenCodeCode(WriteFileError),

    #[error("{0}")]
    GenerateEventBindingCodeError(#[from] GenerateEventBindingsError),

    #[error("{0}")]
    GenerateTraceBindingCodeError(#[from] GenerateTraceBindingsError),

    #[error("Could not parse ABI: {0}")]
    CouldNotParseAbi(#[from] ParseAbiError),
}

fn write_indexer_events(
    project_path: &Path,
    output: &Path,
    indexer: Indexer,
    storage: &Storage,
) -> Result<(), WriteIndexerEvents> {
    for mut contract in indexer.contracts {
        let is_filter = contract.identify_and_modify_filter();
        let events_code =
            generate_event_bindings(project_path, &indexer.name, &contract, is_filter, storage)?;

        let event_path =
            format!("{}/events/{}", camel_to_snake(&indexer.name), camel_to_snake(&contract.name));
        write_file(&generate_file_location(output, &event_path), events_code.as_str())?;

        let abi_string = contract.parse_abi(project_path)?;

        let code = format!(
            r##"use alloy::sol;

sol!(
    #[sol(rpc, all_derives)]
    {contract_name},
    r#"{contract_path}"#
);
"##,
            contract_name = abigen_contract_name(&contract),
            contract_path = abi_string,
        );
        let code = Code::new(code);

        write_file(
            &generate_file_location(
                output,
                &format!(
                    "{}/events/{}",
                    camel_to_snake(&indexer.name),
                    abigen_contract_file_name(&contract)
                ),
            ),
            &code.to_string(),
        )
        .map_err(WriteIndexerEvents::CouldNotWriteAbigenCodeCode)?;
    }

    if indexer.native_transfers.enabled {
        let events_code = generate_trace_bindings(
            project_path,
            &indexer.name,
            NATIVE_TRANSFER_CONTRACT_NAME,
            &indexer.native_transfers,
            false,
            storage,
        )?;

        let event_path = format!(
            "{}/events/{}",
            camel_to_snake(&indexer.name),
            camel_to_snake(NATIVE_TRANSFER_CONTRACT_NAME)
        );
        write_file(&generate_file_location(output, &event_path), events_code.as_str())?;

        let abi_string = NATIVE_TRANSFER_ABI;
        let abigen_contract_name = format!("Rindexer{NATIVE_TRANSFER_CONTRACT_NAME}Gen");

        let code = format!(
            r##"use alloy::sol;

sol!(
    #[sol(rpc, all_derives)]
    {abigen_contract_name},
    r#"{abi_string}"#
);
"##,
        );
        let code = Code::new(code);

        write_file(
            &generate_file_location(
                output,
                &format!(
                    "{}/events/{}",
                    camel_to_snake(&indexer.name),
                    trace_abigen_contract_file_name(NATIVE_TRANSFER_CONTRACT_NAME)
                ),
            ),
            &code.to_string(),
        )
        .map_err(WriteIndexerEvents::CouldNotWriteAbigenCodeCode)?;
    }

    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateRindexerTypingsError {
    #[error("Manifest location does not have a parent - {0}")]
    ManifestLocationDoesNotHaveAParent(String),

    #[error("Manifest location can not be resolved")]
    ManifestLocationCanNotBeResolved,

    #[error("{0}")]
    WriteNetworksError(#[from] WriteNetworksError),

    #[error("{0}")]
    WriteGlobalError(#[from] WriteGlobalError),

    #[error("{0}")]
    WriteIndexerEventsError(#[from] WriteIndexerEvents),

    #[error("{0}")]
    CreateModFileError(#[from] CreateModFileError),
}

pub fn generate_rindexer_typings(
    manifest: &Manifest,
    manifest_location: &Path,
    format_after_generation: bool,
) -> Result<(), GenerateRindexerTypingsError> {
    let project_path = manifest_location.parent();
    match project_path {
        Some(project_path) => {
            let output = project_path.join("./src/rindexer_lib/typings");

            write_networks(&output, &manifest.networks)?;

            if let Some(global_contracts) = &manifest.global.contracts {
                write_global(&output, global_contracts, &manifest.networks)?;
            }

            if manifest.storage.postgres_enabled() {
                write_file(
                    &generate_file_location(&output, "database"),
                    generate_postgres_code().as_str(),
                )
                .map_err(WriteGlobalError::from)?;
            }

            if manifest.storage.clickhouse_enabled() {
                write_file(
                    &generate_file_location(&output, "database"),
                    generate_clickhouse_code().as_str(),
                )
                .map_err(WriteGlobalError::from)?;
            }

            write_indexer_events(project_path, &output, manifest.to_indexer(), &manifest.storage)?;

            create_mod_file(output.as_path(), true)?;

            if format_after_generation {
                format_all_files_for_project(project_path);
            }

            Ok(())
        }
        None => {
            let manifest_location = manifest_location.to_str();
            match manifest_location {
                Some(manifest_location) => {
                    Err(GenerateRindexerTypingsError::ManifestLocationDoesNotHaveAParent(
                        manifest_location.to_string(),
                    ))
                }
                None => Err(GenerateRindexerTypingsError::ManifestLocationCanNotBeResolved),
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateRindexerHandlersError {
    #[error("Manifest location does not have a parent")]
    ManifestLocationDoesNotHaveAParent,

    #[error("Could not read ABI string: {0}")]
    CouldNotReadAbiString(#[from] std::io::Error),

    #[error("Could not read ABI JSON: {0}")]
    CouldNotReadAbiJson(#[from] serde_json::Error),

    #[error("{0}")]
    GenerateEventBindingCodeError(#[from] GenerateEventHandlersError),

    #[error("{0}")]
    GenerateTraceBindingCodeError(#[from] GenerateTraceHandlersError),

    #[error("Could not write event handler code: {0}")]
    CouldNotWriteEventHandlerCode(#[from] WriteFileError),

    #[error("Could not write event handlers code: {0}")]
    CouldNotWriteEventHandlersCode(WriteFileError),

    #[error("{0}")]
    CreateModFileError(#[from] CreateModFileError),

    #[error(
        "No contract found matching '{filter}' in the rindexer.yaml, available contracts: {available}"
    )]
    ContractNotFound { filter: String, available: String },
}

/// Outcome of a handler generation run.
#[derive(Debug, Default)]
pub struct GeneratedHandlersOutcome {
    /// Snake_case handler file names that were (re)generated in this run, e.g.
    /// `erc_20_filter`.
    pub generated: Vec<String>,

    /// Handler files referenced by `all_handlers.rs` that do not exist on disk.
    /// Only populated when generating a subset of contracts, as `all_handlers.rs`
    /// always registers every contract in the manifest.
    pub missing_handlers: Vec<String>,
}

/// Normalises a contract name for comparison so matching is case and
/// punctuation insensitive: `RocketPoolETH`, `rocketpooleth` and
/// `rocket_pool_eth` all normalise to `rocketpooleth`.
fn normalise_contract_name(name: &str) -> String {
    name.chars().filter(|c| c.is_ascii_alphanumeric()).map(|c| c.to_ascii_lowercase()).collect()
}

/// Every name a contract can be referred to by in `rindexer codegen indexer <name>`:
/// the manifest name, the `Filter`-suffixed name filters are renamed to before
/// their handler path is computed, and the snake_case handler file name of both.
///
/// Must be called after [`Contract::identify_and_modify_filter`] so the
/// `Filter`-suffixed variant is included.
fn contract_name_candidates(contract: &Contract) -> Vec<String> {
    let mut candidates = vec![contract.name.clone(), camel_to_snake(&contract.name)];
    let raw_name = contract.raw_name();
    if raw_name != contract.name {
        candidates.push(raw_name.clone());
        candidates.push(camel_to_snake(&raw_name));
    }
    candidates
}

fn contract_matches_filter(filter: &str, contract: &Contract) -> bool {
    let filter = normalise_contract_name(filter);
    contract_name_candidates(contract)
        .iter()
        .any(|candidate| normalise_contract_name(candidate) == filter)
}

fn native_transfer_matches_filter(filter: &str) -> bool {
    let filter = normalise_contract_name(filter);
    [NATIVE_TRANSFER_CONTRACT_NAME, "native_transfers"]
        .iter()
        .any(|candidate| normalise_contract_name(candidate) == filter)
}

pub fn generate_rindexer_handlers(
    manifest: Manifest,
    manifest_location: &Path,
    format_after_generation: bool,
) -> Result<(), GenerateRindexerHandlersError> {
    generate_rindexer_handlers_filtered(manifest, manifest_location, format_after_generation, None)
        .map(|_| ())
}

/// Generates the rindexer rust indexers handlers based on the rindexer.yaml file.
///
/// When `contract_filter` is `Some`, only the handler file of the matching
/// contract is (re)generated - every other contract's handler file, where your
/// custom logic lives, is left untouched. Matching is case and punctuation
/// insensitive against the manifest name, its `Filter` suffix variant and the
/// generated snake_case file name (see [`contract_matches_filter`]); when
/// nothing matches, [`GenerateRindexerHandlersError::ContractNotFound`] lists
/// the available contracts.
///
/// `all_handlers.rs` is always rebuilt from the full manifest so every contract
/// stays registered - contracts whose handler file is not on disk yet are
/// reported in [`GeneratedHandlersOutcome::missing_handlers`].
pub fn generate_rindexer_handlers_filtered(
    manifest: Manifest,
    manifest_location: &Path,
    format_after_generation: bool,
    contract_filter: Option<&str>,
) -> Result<GeneratedHandlersOutcome, GenerateRindexerHandlersError> {
    let project_path = manifest_location.parent();
    match project_path {
        None => Err(GenerateRindexerHandlersError::ManifestLocationDoesNotHaveAParent),
        Some(project_path) => {
            let output = project_path.join("./src/rindexer_lib");

            let mut handlers = String::new();
            handlers.push_str(
                r#"
            use std::path::PathBuf;
            use rindexer::event::callback_registry::EventCallbackRegistry;
            "#,
            );

            if manifest.native_transfers.enabled {
                handlers.push_str(
                    r#"
                use rindexer::event::callback_registry::TraceCallbackRegistry;
                "#,
                )
            }

            handlers.push_str(
                r#"
            pub async fn register_all_handlers(manifest_path: &PathBuf) -> EventCallbackRegistry {
                 let mut registry = EventCallbackRegistry::new();
            "#,
            );

            let indexer = manifest.to_indexer();
            let indexer_name = camel_to_snake(&manifest.name);

            let mut outcome = GeneratedHandlersOutcome::default();
            let mut available_contracts = Vec::new();
            let mut expected_handlers = Vec::new();
            let mut matched = false;

            for mut contract in indexer.contracts {
                let is_filter = contract.identify_and_modify_filter();

                let contract_name = camel_to_snake(&contract.name);
                let handler_fn_name = format!("{contract_name}_handlers");

                // `all_handlers.rs` is always built from the full manifest so a
                // contract added to the yaml stays registered no matter which
                // handler files this run regenerates.
                handlers.insert_str(
                    0,
                    &format!(r#"use super::{indexer_name}::{contract_name}::{handler_fn_name};"#,),
                );

                handlers.push_str(&format!(
                    r#"{handler_fn_name}(manifest_path, &mut registry).await;"#
                ));

                available_contracts.push(contract.raw_name());
                expected_handlers.push(contract_name.clone());

                if contract_filter.is_none_or(|filter| contract_matches_filter(filter, &contract)) {
                    matched = true;

                    let handler_path = format!("indexers/{indexer_name}/{contract_name}");

                    write_file(
                        &generate_file_location(&output, &handler_path),
                        generate_event_handlers(
                            project_path,
                            &manifest.name,
                            is_filter,
                            &contract,
                            &manifest.storage,
                        )?
                        .as_str(),
                    )?;

                    outcome.generated.push(contract_name);
                }
            }

            if manifest.native_transfers.enabled {
                handlers.push_str("let mut trace_registry = TraceCallbackRegistry::new();");

                let contract_name = camel_to_snake(NATIVE_TRANSFER_CONTRACT_NAME);
                let handler_fn_name = format!("{contract_name}_handlers");

                handlers.insert_str(
                    0,
                    &format!(r#"use super::{indexer_name}::{contract_name}::{handler_fn_name};"#,),
                );

                handlers.push_str(&format!(
                    r#"{handler_fn_name}(manifest_path, &mut registry).await;"#
                ));

                available_contracts.push(NATIVE_TRANSFER_CONTRACT_NAME.to_string());
                expected_handlers.push(contract_name.clone());

                if contract_filter.is_none_or(native_transfer_matches_filter) {
                    matched = true;

                    let handler_path = format!("indexers/{indexer_name}/{contract_name}");

                    write_file(
                        &generate_file_location(&output, &handler_path),
                        generate_trace_handlers(&indexer_name, &contract_name, &manifest.storage)?
                            .as_str(),
                    )?;

                    outcome.generated.push(contract_name);
                }
            }

            // Fail before writing anything when the filter matches no contract,
            // so a typo cannot leave a half generated project behind.
            if let Some(filter) = contract_filter.filter(|_| !matched) {
                return Err(GenerateRindexerHandlersError::ContractNotFound {
                    filter: filter.to_string(),
                    available: available_contracts.join(", "),
                });
            }

            for handler_name in &expected_handlers {
                let handler_file = generate_file_location(
                    &output,
                    &format!("indexers/{indexer_name}/{handler_name}"),
                );
                if !handler_file.exists() {
                    outcome.missing_handlers.push(handler_name.clone());
                }
            }

            handlers.push_str("registry");
            handlers.push('}');
            write_file(&generate_file_location(&output, "indexers/all_handlers"), &handlers)
                .map_err(GenerateRindexerHandlersError::CouldNotWriteEventHandlersCode)?;

            create_mod_file(output.as_path(), true)?;

            if format_after_generation {
                format_all_files_for_project(project_path);
            }

            Ok(outcome)
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateError {
    #[error("{0}")]
    ReadManifestError(#[from] ReadManifestError),

    #[error("{0}")]
    GenerateRindexerTypingsError(#[from] GenerateRindexerTypingsError),

    #[error("{0}")]
    GenerateRindexerHandlersError(#[from] GenerateRindexerHandlersError),

    #[error("Manifest location does not have a parent - {0}")]
    ManifestLocationDoesNotHaveAParent(String),

    #[error("Manifest location can not be resolved")]
    ManifestLocationCanNotBeResolved,
}

/// Generates all the rindexer project typings and handlers
#[allow(clippy::result_large_err)]
pub fn generate_rindexer_typings_and_handlers(
    manifest_location: &PathBuf,
) -> Result<(), GenerateError> {
    let manifest = read_manifest(manifest_location)?;

    generate_rindexer_typings(&manifest, manifest_location, false)?;
    generate_rindexer_handlers(manifest, manifest_location, false)?;

    let parent = manifest_location.parent();
    match parent {
        Some(parent) => {
            format_all_files_for_project(parent);
            Ok(())
        }
        None => {
            let manifest_location = manifest_location.to_str();
            match manifest_location {
                Some(manifest_location) => Err(GenerateError::ManifestLocationDoesNotHaveAParent(
                    manifest_location.to_string(),
                )),
                None => Err(GenerateError::ManifestLocationCanNotBeResolved),
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum GenerateRustProjectError {
    #[error("{0}")]
    ReadManifestError(#[from] ReadManifestError),

    #[error("Could not create the dir :{0}")]
    CouldNotCreateDir(#[from] std::io::Error),

    #[error("Could not write the file: {0}")]
    WriteFileError(#[from] WriteFileError),

    #[error("{0}")]
    GenerateError(#[from] GenerateError),
}

#[allow(clippy::result_large_err)]
pub fn generate_rust_project(
    project_path: &Path,
    is_reth_project: bool,
) -> Result<(), GenerateRustProjectError> {
    let manifest_location = project_path.join(YAML_CONFIG_NAME);
    let manifest = read_manifest(&project_path.join(&manifest_location))?;

    let abi_path = project_path.join("abis");

    fs::create_dir_all(abi_path)?;

    let reth_dep = if is_reth_project { ", features = [\"reth\"]" } else { "" };

    let cargo = format!(
        r#"
[package]
name = "{project_name}"
version = "0.1.0"
edition = "2021"

[dependencies]
rindexer = {{ git = "https://github.com/joshstevens19/rindexer", branch = "master" {reth_dep}}}
tokio = {{ version = "1", features = ["full"] }}
alloy = {{ version = "1.0.41", features = ["full"] }}
serde = {{ version = "1.0", features = ["derive"] }}
"#,
        project_name = manifest.name,
        reth_dep = reth_dep,
    );

    let cargo_path = project_path.join("Cargo.toml");
    write_file(&cargo_path, &cargo)?;

    fs::create_dir_all(project_path.join("src"))?;

    let main_code = r#"
            use std::env;

            use self::rindexer_lib::indexers::all_handlers::register_all_handlers;
            use rindexer::{
                event::callback_registry::TraceCallbackRegistry,
                start_rindexer, GraphqlOverrideSettings, IndexingDetails, StartDetails,
            };

            mod rindexer_lib;

            #[tokio::main]
            async fn main() {
                let args: Vec<String> = env::args().collect();

                let mut enable_graphql = false;
                let mut enable_indexer = false;

                let mut port: Option<u16> = None;

                let args = args.iter();
                if args.len() == 1 {
                    enable_graphql = true;
                    enable_indexer = true;
                }

                for arg in args {
                    match arg.as_str() {
                        "--graphql" => enable_graphql = true,
                        "--indexer" => enable_indexer = true,
                        _ if arg.starts_with("--port=") || arg.starts_with("--p") => {
                            if let Some(value) = arg.split('=').nth(1) {
                                let overridden_port = value.parse::<u16>();
                                match overridden_port {
                                    Ok(overridden_port) => port = Some(overridden_port),
                                    Err(_) => {
                                        println!("Invalid port number");
                                        return;
                                    }
                                }
                            }
                        },
                        _ => {}
                    }
                }

                let path = env::current_dir();
                match path {
                    Ok(path) => {
                        let manifest_path = path.join("rindexer.yaml");
                        let result = start_rindexer(StartDetails {
                            manifest_path: &manifest_path,
                            indexing_details: if enable_indexer {
                                Some(IndexingDetails {
                                    registry: register_all_handlers(&manifest_path).await,
                                    trace_registry: TraceCallbackRegistry {
                                        events: vec![],
                                        on_reorg: vec![],
                                    },
                                    event_stream: None,
                                })
                            } else {
                                None
                            },
                            graphql_details: GraphqlOverrideSettings {
                                enabled: enable_graphql,
                                override_port: port,
                            },
                            cron_scheduler_handle: None,
                            watch: false,
                            manage_process_signals: true,
                            disable_health_server: false,
                            rpc_endpoint_events: None,
                        })
                        .await;

                        match result {
                            Ok(_) => {}
                            Err(e) => {
                                println!("Error starting rindexer: {:?}", e);
                            }
                        }
                    }
                    Err(e) => {
                        println!("Error getting current directory: {:?}", e);
                    }
                }
            }
          "#;

    let main_path = project_path.join("src").join("main.rs");
    write_file(&main_path, main_code)?;

    generate_rindexer_typings_and_handlers(&manifest_location)
        .map_err(GenerateRustProjectError::GenerateError)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_file_location_appends_rs_extension() {
        let output = Path::new("/some/output");
        let result = generate_file_location(output, "networks");
        assert_eq!(result, PathBuf::from("/some/output/networks.rs"));
    }

    #[test]
    fn generate_file_location_handles_nested_location() {
        let output = Path::new("/some/output");
        let result = generate_file_location(output, "my_indexer/events/transfer");
        assert_eq!(result, PathBuf::from("/some/output/my_indexer/events/transfer.rs"));
    }

    #[test]
    fn write_global_replaces_existing_file() {
        let dir = tempfile::tempdir().expect("could not create temp dir");
        let stale_path = dir.path().join("global_contracts.rs");
        fs::write(&stale_path, "// stale content").expect("could not write stale file");
        assert!(stale_path.exists());

        write_global(dir.path(), &[], &[]).expect("write_global failed");

        let content = fs::read_to_string(&stale_path).expect("global_contracts.rs was not created");
        assert!(!content.contains("stale content"), "old file content should have been replaced");
    }

    #[test]
    fn write_networks_creates_file_with_network_name() {
        let dir = tempfile::tempdir().expect("could not create temp dir");
        let network = Network {
            name: "ethereum".to_string(),
            chain_id: 1,
            rpc: "https://eth.example.com".into(),
            block_poll_frequency: None,
            compute_units_per_second: None,
            max_block_range: None,
            get_logs_settings: None,
            disable_logs_bloom_checks: None,
            multicall3_address: None,
            reth: None,
            reorg_handling: None,
            hypersync: None,
            shared_tip_logs: None,
        };

        write_networks(dir.path(), &[network]).expect("write_networks failed");

        let written = fs::read_to_string(dir.path().join("networks.rs"))
            .expect("networks.rs was not created");
        assert!(written.contains("ethereum"), "expected network name in generated file");
    }

    const TEST_ERC20_ABI: &str = r#"[
      {
        "type": "event",
        "name": "Transfer",
        "inputs": [
          { "indexed": true, "name": "from", "type": "address" },
          { "indexed": true, "name": "to", "type": "address" },
          { "name": "value", "type": "uint256" }
        ]
      },
      {
        "type": "event",
        "name": "Approval",
        "inputs": [
          { "indexed": true, "name": "owner", "type": "address" },
          { "indexed": true, "name": "spender", "type": "address" },
          { "name": "value", "type": "uint256" }
        ]
      }
    ]"#;

    const TEST_MANIFEST_YAML: &str = r#"
name: TwoContracts
project_type: rust
networks:
  - name: ethereum
    chain_id: 1
    rpc: http://localhost:8545
contracts:
  - name: RocketPoolETH
    details:
      - network: ethereum
        address: "0x0000000000000000000000000000000000000001"
    abi: ./abis/erc20.json
    include_events:
      - Transfer
  - name: ERC20
    details:
      - network: ethereum
        filter:
          event_name: Transfer
    abi: ./abis/erc20.json
    include_events:
      - Transfer
"#;

    /// Writes a minimal two contract rust project (one address contract, one
    /// filter contract) and returns the manifest path.
    fn write_test_project(dir: &Path) -> PathBuf {
        fs::create_dir_all(dir.join("abis")).expect("abis dir created");
        fs::write(dir.join("abis").join("erc20.json"), TEST_ERC20_ABI).expect("abi file written");

        let manifest_path = dir.join(YAML_CONFIG_NAME);
        fs::write(&manifest_path, TEST_MANIFEST_YAML).expect("manifest written");
        manifest_path
    }

    fn test_indexer_dir(dir: &Path) -> PathBuf {
        dir.join("src").join("rindexer_lib").join("indexers").join("two_contracts")
    }

    #[test]
    fn contract_filter_matches_manifest_name_snake_case_and_filter_suffix() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest_path = write_test_project(dir.path());
        let manifest = read_manifest(&manifest_path).expect("manifest reads");

        let indexer = manifest.to_indexer();
        let mut erc20 = indexer
            .contracts
            .iter()
            .find(|contract| contract.name == "ERC20")
            .expect("ERC20 contract present")
            .clone();
        assert!(erc20.identify_and_modify_filter());
        assert_eq!(erc20.name, "ERC20Filter");

        for filter in ["ERC20", "erc20", "ERC20Filter", "erc20filter", "erc_20_filter"] {
            assert!(contract_matches_filter(filter, &erc20), "`{filter}` should match ERC20");
        }
        for filter in ["RocketPoolETH", "rocket_pool_eth"] {
            assert!(!contract_matches_filter(filter, &erc20), "`{filter}` should not match ERC20");
        }

        let mut rocket_pool_eth = indexer
            .contracts
            .iter()
            .find(|contract| contract.name == "RocketPoolETH")
            .expect("RocketPoolETH contract present")
            .clone();
        assert!(!rocket_pool_eth.identify_and_modify_filter());

        for filter in ["RocketPoolETH", "rocket_pool_eth", "rocketpooleth", "ROCKETPOOL-ETH"] {
            assert!(
                contract_matches_filter(filter, &rocket_pool_eth),
                "`{filter}` should match RocketPoolETH"
            );
        }
    }

    #[test]
    fn filtered_handler_generation_only_rewrites_the_matching_contract() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest_path = write_test_project(dir.path());

        let manifest = read_manifest(&manifest_path).expect("manifest reads");
        let outcome = generate_rindexer_handlers_filtered(manifest, &manifest_path, false, None)
            .expect("full generation");
        assert_eq!(outcome.generated, vec!["rocket_pool_eth", "erc_20_filter"]);
        assert!(outcome.missing_handlers.is_empty());

        let indexer_dir = test_indexer_dir(dir.path());
        let rocket_pool_eth_handler = indexer_dir.join("rocket_pool_eth.rs");
        let erc20_handler = indexer_dir.join("erc_20_filter.rs");
        assert!(rocket_pool_eth_handler.exists());
        assert!(erc20_handler.exists());

        // customise both handlers; regenerating one must not touch the other
        let custom_logic = "// custom logic - must not be overwritten";
        let custom_erc20_logic = "// custom erc20 logic - must be overwritten";
        fs::write(&rocket_pool_eth_handler, custom_logic).expect("custom handler written");
        fs::write(&erc20_handler, custom_erc20_logic).expect("custom handler written");

        let manifest = read_manifest(&manifest_path).expect("manifest reads");
        let outcome =
            generate_rindexer_handlers_filtered(manifest, &manifest_path, false, Some("ERC20"))
                .expect("filtered generation");

        assert_eq!(outcome.generated, vec!["erc_20_filter"]);
        assert!(outcome.missing_handlers.is_empty());
        assert_eq!(
            fs::read_to_string(&rocket_pool_eth_handler).expect("custom handler read"),
            custom_logic,
            "the untouched contract handler must keep its custom logic"
        );
        let erc20_content = fs::read_to_string(&erc20_handler).expect("erc20 handler read");
        assert!(
            erc20_content.contains("erc_20_filter_handlers"),
            "the filtered contract handler must be regenerated"
        );
        assert!(
            !erc20_content.contains(custom_erc20_logic),
            "the filtered contract handler must lose its custom logic"
        );

        // all_handlers.rs is always rebuilt from the full manifest so both
        // contracts stay registered
        let all_handlers = fs::read_to_string(
            dir.path().join("src").join("rindexer_lib").join("indexers").join("all_handlers.rs"),
        )
        .expect("all_handlers.rs read");
        assert!(all_handlers.contains("rocket_pool_eth_handlers"));
        assert!(all_handlers.contains("erc_20_filter_handlers"));
    }

    #[test]
    fn filtered_handler_generation_reports_missing_sibling_handlers() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest_path = write_test_project(dir.path());

        let manifest = read_manifest(&manifest_path).expect("manifest reads");
        let outcome =
            generate_rindexer_handlers_filtered(manifest, &manifest_path, false, Some("ERC20"))
                .expect("filtered generation");

        assert_eq!(outcome.generated, vec!["erc_20_filter"]);
        assert_eq!(
            outcome.missing_handlers,
            vec!["rocket_pool_eth"],
            "the contract that was not generated must be reported as missing"
        );

        let all_handlers = fs::read_to_string(
            dir.path().join("src").join("rindexer_lib").join("indexers").join("all_handlers.rs"),
        )
        .expect("all_handlers.rs read");
        assert!(all_handlers.contains("rocket_pool_eth_handlers"));
    }

    #[test]
    fn filtered_handler_generation_errors_when_no_contract_matches() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest_path = write_test_project(dir.path());

        let manifest = read_manifest(&manifest_path).expect("manifest reads");
        let error = generate_rindexer_handlers_filtered(
            manifest,
            &manifest_path,
            false,
            Some("DoesNotExist"),
        )
        .expect_err("unknown contract name should error");

        let message = error.to_string();
        assert!(message.contains("DoesNotExist"), "error should name the filter: {message}");
        assert!(message.contains("RocketPoolETH"), "error should list contracts: {message}");
        assert!(message.contains("ERC20"), "error should list contracts: {message}");

        assert!(!dir.path().join("src").exists(), "a failed filter match must not write any files");
    }
}
