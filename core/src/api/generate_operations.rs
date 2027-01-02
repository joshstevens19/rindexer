use std::{
    fs::{self, File},
    io::Write,
    path::Path,
};

use serde_json::Value;

#[derive(thiserror::Error, Debug)]
pub enum GenerateOperationsError {
    #[error("File system error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Schema generation error: {0}")]
    SchemaGeneration(String),
}

/// The type of the `condition` argument, which only the paged queries have.
///
/// It is named after the row type (`allSupplies` takes a `SupplyCondition`), so it gives the
/// singular name without guessing it from the plural.
fn condition_type(field: &Value) -> Option<&str> {
    field["args"].as_array()?.iter().find(|arg| arg["name"] == "condition")?["type"]["name"]
        .as_str()
}

/// `condition_type` is `None` for the queries that return a single row.
fn generate_query(name: &str, condition_type: Option<&str>, fields: &[String]) -> String {
    // yes it is meant to be formatted like the below to make the graphql query readable
    let args = if let Some(condition_type) = condition_type {
        let base_name = name.trim_start_matches("all");
        let order_by_type = format!("{base_name}OrderBy");
        format!(
            r#"$after: Cursor,
    $first: Int = 50,
    $condition: {condition_type} = {{}},
    $orderBy: [{order_by_type}!] = BLOCK_NUMBER_DESC"#
        )
    } else {
        "$nodeId: ID!".to_string()
    };

    // yes it is meant to be formatted like the below to make the graphql query readable
    if condition_type.is_some() {
        format!(
            r#"query {}Query(
    {}
) {{
    {}(
        first: $first,
        after: $after,
        condition: $condition,
        orderBy: $orderBy
    ) {{
        nodes {{
            {}
        }}
        pageInfo {{
            endCursor
            hasNextPage
            hasPreviousPage
            startCursor
        }}
    }}
}}"#,
            name,
            args,
            name,
            fields.join("\n            ")
        )
    } else {
        format!(
            r#"query {}Query({}) {{
    {}(nodeId: $nodeId) {{
        {}
    }}
}}"#,
            name,
            args,
            name,
            fields.join("\n        ")
        )
    }
}

fn extract_node_fields(singular_type_name: &str, schema: &Value) -> Vec<String> {
    if let Some(types) = schema["types"].as_array() {
        for type_obj in types {
            if let Some(type_name) = type_obj["name"].as_str() {
                if type_name.eq_ignore_ascii_case(singular_type_name) {
                    if let Some(fields) = type_obj["fields"].as_array() {
                        return fields
                            .iter()
                            .filter_map(|field| field["name"].as_str().map(|s| s.to_string()))
                            .collect();
                    }
                }
            }
        }
    }
    vec![]
}

pub fn generate_operations(
    schema: &Value,
    generate_path: &Path,
) -> Result<(), GenerateOperationsError> {
    let queries_path = generate_path.join("queries");
    fs::create_dir_all(&queries_path)?;

    let types = schema["types"].as_array().ok_or_else(|| {
        GenerateOperationsError::SchemaGeneration("Invalid schema format".to_string())
    })?;

    for type_obj in types {
        if let Some(type_name) = type_obj["name"].as_str() {
            if type_name == "Query" {
                let fields = type_obj["fields"].as_array().ok_or_else(|| {
                    GenerateOperationsError::SchemaGeneration("Invalid fields format".to_string())
                })?;
                for field in fields {
                    if let Some(field_name) = field["name"].as_str() {
                        let condition_type = condition_type(field);
                        let singular_type_name = condition_type
                            .and_then(|name| name.strip_suffix("Condition"))
                            .unwrap_or(field_name);

                        let node_fields = extract_node_fields(singular_type_name, schema);
                        if node_fields.is_empty() {
                            continue;
                        }

                        let query = generate_query(field_name, condition_type, &node_fields);

                        let file_path = queries_path.join(format!("{field_name}.graphql"));

                        let mut file = File::create(file_path)?;
                        file.write_all(query.as_bytes())?;
                    }
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_generate_query_single() {
        let query = generate_query("node", None, &["id".to_string(), "name".to_string()]);
        let expected = r#"query nodeQuery($nodeId: ID!) {
    node(nodeId: $nodeId) {
        id
        name
    }
}"#;
        assert_eq!(query, expected);
    }

    #[test]
    fn test_extract_node_fields() {
        let schema = json!({
            "types": [
                {
                    "name": "Node",
                    "fields": [
                        {"name": "id"},
                        {"name": "name"}
                    ]
                }
            ]
        });

        let fields = extract_node_fields("Node", &schema);
        assert_eq!(fields, vec!["id".to_string(), "name".to_string()]);
    }

    #[test]
    fn test_extract_node_fields_case_insensitive() {
        let schema = json!({
            "types": [
                {
                    "name": "node",
                    "fields": [
                        {"name": "id"},
                        {"name": "name"}
                    ]
                }
            ]
        });

        let fields = extract_node_fields("Node", &schema);
        assert_eq!(fields, vec!["id".to_string(), "name".to_string()]);
    }

    #[test]
    fn test_extract_node_fields_not_found() {
        let schema = json!({
            "types": [
                {
                    "name": "Node",
                    "fields": [
                        {"name": "id"},
                        {"name": "name"}
                    ]
                }
            ]
        });

        let fields = extract_node_fields("NonExistentNode", &schema);
        assert!(fields.is_empty());
    }

    /// The part of a PostGraphile schema that one event table adds.
    fn event_table_schema(tables: &[(&str, &str, &str)]) -> Value {
        let mut query_fields = vec![];
        let mut types = vec![];
        for (row_type, single_query, plural) in tables {
            query_fields.push(json!({
                "name": format!("all{plural}"),
                "args": [
                    {"name": "first", "type": {"name": "Int"}},
                    {"name": "orderBy", "type": {"name": null, "ofType": {"name": null}}},
                    {"name": "condition", "type": {"name": format!("{row_type}Condition")}}
                ]
            }));
            query_fields.push(json!({
                "name": single_query,
                "args": [{"name": "nodeId", "type": {"name": null, "ofType": {"name": "ID"}}}]
            }));
            types.push(json!({
                "name": row_type,
                "fields": [{"name": "nodeId"}, {"name": "amount"}]
            }));
        }
        types.push(json!({"name": "Query", "fields": query_fields}));
        json!({ "types": types })
    }

    #[test]
    fn test_generate_operations_for_every_plural_form() {
        // names as PostGraphile gives them to the tables of these events
        let schema = event_table_schema(&[
            ("Transfer", "transfer", "Transfers"),
            ("Supply", "supply", "Supplies"),
            ("Batch", "batch", "Batches"),
            ("ReserveDatum", "reserveDatum", "ReserveData"),
            ("Allocated", "allocated", "Allocateds"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        generate_operations(&schema, dir.path()).unwrap();

        let read = |name: &str| {
            fs::read_to_string(dir.path().join("queries").join(format!("{name}.graphql")))
                .unwrap_or_else(|_| panic!("{name}.graphql was not generated"))
        };

        for (name, condition, order_by) in [
            ("allTransfers", "TransferCondition", "TransfersOrderBy"),
            ("allSupplies", "SupplyCondition", "SuppliesOrderBy"),
            ("allBatches", "BatchCondition", "BatchesOrderBy"),
            ("allReserveData", "ReserveDatumCondition", "ReserveDataOrderBy"),
            ("allAllocateds", "AllocatedCondition", "AllocatedsOrderBy"),
        ] {
            let query = read(name);
            assert!(query.contains(&format!("$condition: {condition} = {{}}")), "{query}");
            assert!(query.contains(&format!("$orderBy: [{order_by}!]")), "{query}");
            assert!(query.contains("amount"), "{query}");
        }
        for name in ["transfer", "supply", "batch", "reserveDatum", "allocated"] {
            assert!(read(name).contains(&format!("{name}(nodeId: $nodeId)")));
        }
    }
}
