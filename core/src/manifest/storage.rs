#[cfg(feature = "postgres")]
use crate::{
    database::postgres::{
        indexes::{
            drop_last_known_indexes, prepare_indexes, DropLastKnownIndexesError,
            PostgresIndexResult, PrepareIndexesError,
        },
        relationship::{
            create_relationships, drop_last_known_relationships, CreateRelationshipError,
            DropLastKnownRelationshipsError, Relationship,
        },
    },
    manifest::contract::Contract,
};
use serde::{de::Error, Deserialize, Deserializer, Serialize};
#[cfg(feature = "postgres")]
use std::path::Path;
#[cfg(feature = "postgres")]
use tracing::info;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ForeignKey {
    pub contract_name: String,

    pub event_name: String,

    pub event_input_name: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ForeignKeys {
    pub contract_name: String,

    pub event_name: String,

    pub event_input_name: String,

    #[serde(rename = "linked_to")]
    pub foreign_keys: Vec<ForeignKey>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct EventIndex {
    pub event_input_names: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ContractEventsIndexes {
    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub injected_parameters: Option<Vec<String>>,

    pub events: Vec<EventIndexes>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct EventIndexes {
    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub injected_parameters: Option<Vec<String>>,

    pub indexes: Vec<EventIndex>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PostgresIndexes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_injected_parameters: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contracts: Option<Vec<ContractEventsIndexes>>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[non_exhaustive]
pub struct PostgresDetails {
    pub enabled: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_each_run: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relationships: Option<Vec<ForeignKeys>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexes: Option<PostgresIndexes>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_create_tables: Option<bool>,

    /// When enabled, no-code indexing stores values that would otherwise be
    /// written as hex strings (addresses and large `int`/`uint` types) as raw
    /// `BYTEA` instead, which roughly halves on-disk size for those columns.
    /// Opt-in and Postgres-only. See issue #141.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_storage: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ClickhouseDetails {
    pub enabled: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_each_run: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_create_tables: Option<bool>,
}

fn default_csv_path() -> String {
    "./generated_csv".to_string()
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CsvDetails {
    pub enabled: bool,

    #[serde(default = "default_csv_path")]
    pub path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_create_headers: Option<bool>,
}

#[derive(Debug, Serialize, Default, Clone)]
pub struct Storage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postgres: Option<PostgresDetails>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clickhouse: Option<ClickhouseDetails>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub csv: Option<CsvDetails>,
}

impl<'de> Deserialize<'de> for Storage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct StorageRaw {
            #[serde(default)]
            postgres: Option<PostgresDetails>,
            #[serde(default)]
            clickhouse: Option<ClickhouseDetails>,
            #[serde(default)]
            csv: Option<CsvDetails>,
        }

        let raw = StorageRaw::deserialize(deserializer)?;

        if raw.postgres.is_some() && raw.clickhouse.is_some() {
            return Err(Error::custom(
                "cannot specify both `postgres` and `clickhouse` at the same time",
            ));
        }

        Ok(Storage { postgres: raw.postgres, clickhouse: raw.clickhouse, csv: raw.csv })
    }
}

#[derive(thiserror::Error, Debug)]
pub enum RelationshipsAndIndexersError {
    #[error("{0}")]
    #[cfg(feature = "postgres")]
    DropLastKnownRelationshipsError(#[from] DropLastKnownRelationshipsError),

    #[error("Yaml relationship error: {0}")]
    #[cfg(feature = "postgres")]
    RelationshipError(#[from] CreateRelationshipError),

    #[error("{0}")]
    #[cfg(feature = "postgres")]
    DropLastKnownIndexesError(#[from] DropLastKnownIndexesError),

    #[error("Could not prepare and drop indexes: {0}")]
    #[cfg(feature = "postgres")]
    FailedToPrepareAndDropIndexes(#[from] PrepareIndexesError),
}

impl PostgresDetails {
    /// Build an enabled Postgres storage config with every optional field unset.
    /// Provided so other crates can construct this `#[non_exhaustive]` struct
    /// without a struct literal.
    pub fn new_enabled() -> Self {
        Self {
            enabled: true,
            drop_each_run: None,
            relationships: None,
            indexes: None,
            disable_create_tables: None,
            binary_storage: None,
        }
    }
}

impl Storage {
    pub fn postgres_enabled(&self) -> bool {
        match &self.postgres {
            Some(details) => details.enabled,
            None => false,
        }
    }

    pub fn postgres_disable_create_tables(&self) -> bool {
        let enabled = self.postgres_enabled();
        if !enabled {
            return true;
        }

        self.postgres
            .as_ref()
            .is_some_and(|details| details.disable_create_tables.unwrap_or_default())
    }

    pub fn postgres_drop_each_run(&self) -> bool {
        let enabled = self.postgres_enabled();
        if !enabled {
            return false;
        }

        self.postgres.as_ref().is_some_and(|details| details.drop_each_run.unwrap_or_default())
    }

    /// Whether no-code Postgres storage should persist binary-capable values as
    /// `BYTEA` instead of hex strings (opt-in via `storage.postgres.binary_storage`).
    pub fn postgres_binary_storage(&self) -> bool {
        if !self.postgres_enabled() {
            return false;
        }

        self.postgres.as_ref().is_some_and(|details| details.binary_storage.unwrap_or_default())
    }

    pub fn clickhouse_enabled(&self) -> bool {
        match &self.clickhouse {
            Some(details) => details.enabled,
            None => false,
        }
    }

    pub fn clickhouse_disable_create_tables(&self) -> bool {
        if !self.clickhouse_enabled() {
            return true;
        }

        self.clickhouse
            .as_ref()
            .is_some_and(|details| details.disable_create_tables.unwrap_or_default())
    }

    pub fn clickhouse_drop_each_run(&self) -> bool {
        if !self.clickhouse_enabled() {
            return false;
        }

        self.clickhouse.as_ref().is_some_and(|details| details.drop_each_run.unwrap_or_default())
    }

    pub fn csv_enabled(&self) -> bool {
        match &self.csv {
            Some(details) => details.enabled,
            None => false,
        }
    }

    pub fn csv_disable_create_headers(&self) -> bool {
        let enabled = self.csv_enabled();
        if !enabled {
            return true;
        }

        self.csv.as_ref().is_some_and(|details| details.disable_create_headers.unwrap_or_default())
    }

    #[cfg(feature = "postgres")]
    pub async fn create_relationships_and_indexes(
        &self,
        project_path: &Path,
        manifest_name: &str,
        contracts: &[Contract],
    ) -> Result<(Vec<Relationship>, Vec<PostgresIndexResult>), RelationshipsAndIndexersError> {
        if self.postgres_enabled() && !self.postgres_disable_create_tables() {
            if let Some(storage) = &self.postgres {
                // setup relationships
                let mut relationships: Vec<Relationship> = vec![];
                // setup postgres indexes
                let mut postgres_indexes: Vec<PostgresIndexResult> = vec![];

                info!("Temp dropping constraints relationships from the database for historic indexing for speed reasons");
                drop_last_known_relationships(manifest_name).await?;

                let mapped_relationships = &storage.relationships;
                if let Some(mapped_relationships) = mapped_relationships {
                    let relationships_result = create_relationships(
                        project_path,
                        manifest_name,
                        contracts,
                        mapped_relationships,
                    )
                    .await;
                    match relationships_result {
                        Ok(result) => {
                            relationships = result;
                        }
                        Err(e) => {
                            return Err(RelationshipsAndIndexersError::RelationshipError(e));
                        }
                    }
                }

                info!("Temp dropping indexes from the database for historic indexing for speed reasons");
                drop_last_known_indexes(manifest_name).await?;

                if let Some(indexes) = &storage.indexes {
                    let indexes_result =
                        prepare_indexes(project_path, manifest_name, indexes, contracts).await;

                    match indexes_result {
                        Ok(result) => {
                            postgres_indexes = result;
                        }
                        Err(e) => {
                            return Err(
                                RelationshipsAndIndexersError::FailedToPrepareAndDropIndexes(e),
                            );
                        }
                    }
                }

                return Ok((relationships, postgres_indexes));
            }
        }

        Ok((vec![], vec![]))
    }
}
