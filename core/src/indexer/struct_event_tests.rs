//! A struct parameter decodes to `DynSolValue::CustomStruct` when its ABI entry carries the
//! `internalType` that solc writes, and to `DynSolValue::Tuple` without it. Every test runs
//! the same logs through both ABIs and expects the same result.

use super::tables::{prepare_table_operations, TableRuntime, TxMetadata};
use crate::{
    abi::ABIInput,
    database::sql_type_wrapper::{map_log_params_to_ethereum_wrapper, EthereumSqlTypeWrapper},
    helpers::{log_parser, map_log_params_to_raw_values},
    types::core::LogParam,
};
use alloy::{
    dyn_abi::DynSolValue,
    json_abi::Event,
    primitives::{Address, LogData, B256, U256},
    rpc::types::Log,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};

/// `event Filled(uint256 indexed id, Order order, Leg[] legs, uint256 fee)`, with
/// `Order { address maker; uint256 amount; Asset asset; }`, `Leg { uint256 amount; Asset asset; }`
/// and `Asset { address token; uint256 chainId; }`.
fn inputs(internal_types: bool) -> Value {
    let param = |name: &str, ty: &str, internal_type: &str, components: Value| {
        let mut param = json!({ "name": name, "type": ty });
        if !components.is_null() {
            param["components"] = components;
        }
        if internal_types {
            param["internalType"] = json!(internal_type);
        }
        param
    };
    let uint = |name: &str| param(name, "uint256", "uint256", Value::Null);
    let address = |name: &str| param(name, "address", "address", Value::Null);
    let asset =
        || param("asset", "tuple", "struct Shop.Asset", json!([address("token"), uint("chainId")]));

    let mut id = uint("id");
    id["indexed"] = json!(true);
    let order = json!([address("maker"), uint("amount"), asset()]);
    let legs = json!([uint("amount"), asset()]);
    json!([
        id,
        param("order", "tuple", "struct Shop.Order", order),
        param("legs", "tuple[]", "struct Shop.Leg[]", legs),
        uint("fee"),
    ])
}

fn uint(value: u64) -> DynSolValue {
    DynSolValue::Uint(U256::from(value), 256)
}

fn address(last_byte: u8) -> DynSolValue {
    DynSolValue::Address(Address::with_last_byte(last_byte))
}

/// Two `Filled` logs, with order amounts 500 and 900, as the no-code indexer decodes them.
fn filled(internal_types: bool) -> Vec<Vec<LogParam>> {
    let event: Event = serde_json::from_value(json!({
        "type": "event", "name": "Filled", "anonymous": false, "inputs": inputs(internal_types)
    }))
    .unwrap();
    let mut parse = log_parser(&event);

    [(1, 500), (2, 900)]
        .map(|(id, amount)| {
            let asset = |token, chain_id| DynSolValue::Tuple(vec![address(token), uint(chain_id)]);
            let data = DynSolValue::Tuple(vec![
                DynSolValue::Tuple(vec![address(0xaa), uint(amount), asset(0xbb, 10)]),
                DynSolValue::Array(vec![
                    DynSolValue::Tuple(vec![uint(amount + 1), asset(0xcc, 20)]),
                    DynSolValue::Tuple(vec![uint(amount + 2), asset(0xdd, 30)]),
                ]),
                uint(7),
            ]);
            let topics = vec![event.selector(), B256::with_last_byte(id)];
            let mut log = Log::default();
            log.inner.data = LogData::new(topics, data.abi_encode_params().into()).unwrap();

            let params = parse(&log).expect("log should decode").params;
            assert_eq!(params[1].value.as_custom_struct().is_some(), internal_types);
            params
        })
        .to_vec()
}

fn wrappers(internal_types: bool, params: &[LogParam], skip: usize) -> Vec<EthereumSqlTypeWrapper> {
    let inputs: Vec<ABIInput> = serde_json::from_value(inputs(internal_types)).unwrap();
    map_log_params_to_ethereum_wrapper(&inputs[skip..], &params[skip..])
}

#[test]
fn struct_fields_map_to_database_values() {
    for internal_types in [false, true] {
        let values: Vec<String> = filled(internal_types)
            .iter()
            .flat_map(|params| wrappers(internal_types, params, 0))
            .filter(|value| !matches!(value, EthereumSqlTypeWrapper::JSONB(_)))
            .map(|value| format!("{value:?}"))
            .collect();

        let expected = |id: u64, amount: u64| {
            [
                format!("U256({id})"),
                "Address(0x00000000000000000000000000000000000000aa)".to_string(),
                format!("U256({amount})"),
                "Address(0x00000000000000000000000000000000000000bb)".to_string(),
                "U256(10)".to_string(),
                "U256(7)".to_string(),
            ]
        };
        assert_eq!(values, [expected(1, 500), expected(2, 900)].concat());
    }
}

#[test]
fn struct_fields_map_to_csv_values() {
    for internal_types in [false, true] {
        assert_eq!(
            map_log_params_to_raw_values(&filled(internal_types)[0]),
            [
                "1",
                "0x00000000000000000000000000000000000000aa",
                "500",
                "0x00000000000000000000000000000000000000bb",
                "10",
                "[501, 0x00000000000000000000000000000000000000cc, 20, \
                 502, 0x00000000000000000000000000000000000000dd, 30]",
                "7",
            ]
        );
    }
}

#[test]
fn struct_inside_a_struct_array_is_stored_as_json() {
    for internal_types in [false, true] {
        let values = wrappers(internal_types, &filled(internal_types)[0], 2);
        let EthereumSqlTypeWrapper::JSONB(legs) = &values[0] else {
            panic!("expected JSONB, got {:?}", values[0]);
        };
        assert_eq!(
            legs,
            &json!([
                {
                    "amount": "501",
                    "asset": {
                        "token": "0x00000000000000000000000000000000000000cc", "chainId": "20"
                    }
                },
                {
                    "amount": "502",
                    "asset": {
                        "token": "0x00000000000000000000000000000000000000dd", "chainId": "30"
                    }
                },
            ])
        );
    }
}

/// The `amount` column of every row that a custom table insert resolves from the two logs.
async fn table_amounts(internal_types: bool, value: &str, condition: &str) -> Vec<Option<String>> {
    iterated_table_amounts(internal_types, "", value, condition).await
}

/// Same as [`table_amounts`], with an `iterate` binding.
async fn iterated_table_amounts(
    internal_types: bool,
    iterate: &str,
    value: &str,
    condition: &str,
) -> Vec<Option<String>> {
    let table = serde_yaml::from_str(&format!(
        r#"
name: fills
columns:
  - name: id
    type: uint256
  - name: amount
    type: uint256
events:
  - event: Filled
    iterate: [{iterate}]
    operations:
      - type: insert
        if: "{condition}"
        set:
          - column: id
            action: set
            value: $id
          - column: amount
            action: set
            value: {value}
"#
    ))
    .expect("table yaml should parse");
    let tables = [TableRuntime::new(table, "shop", "Shop")];
    let metadata = TxMetadata {
        block_number: 1,
        block_timestamp: None,
        tx_hash: B256::ZERO,
        block_hash: B256::ZERO,
        contract_address: Address::ZERO,
        log_index: U256::ZERO,
        tx_index: 0,
    };
    let events: Vec<_> = filled(internal_types)
        .into_iter()
        .map(|params| (params, "anvil".to_string(), metadata.clone()))
        .collect();

    let prepared = prepare_table_operations(
        &tables,
        "Filled",
        &events,
        Arc::new(HashMap::new()),
        &Default::default(),
        &HashMap::new(),
    )
    .await
    .expect("operations should resolve");

    prepared
        .ops
        .iter()
        .flat_map(|operation| &operation.rows)
        .map(|row| row.columns.get("amount").map(|value| format!("{value:?}")))
        .collect()
}

#[tokio::test]
async fn custom_table_reads_a_struct_array_element_by_field_name() {
    for internal_types in [false, true] {
        assert_eq!(
            table_amounts(internal_types, "$legs[1].asset.chainId", "id > 0").await,
            [Some("U256Numeric(30)".to_string()), Some("U256Numeric(30)".to_string())]
        );
    }
}

#[tokio::test]
async fn custom_table_reads_a_struct_array_element_by_position() {
    for internal_types in [false, true] {
        assert_eq!(
            table_amounts(internal_types, "$legs[0].0", "id > 0").await,
            [Some("U256Numeric(501)".to_string()), Some("U256Numeric(901)".to_string())]
        );
    }
}

#[tokio::test]
async fn custom_table_condition_reads_a_struct_field() {
    for internal_types in [false, true] {
        assert_eq!(
            table_amounts(internal_types, "$order.amount", "order.1 > 600").await,
            [Some("U256Numeric(900)".to_string())]
        );
    }
}

/// The `amount` values as the table stores them.
fn amounts(values: &[u64]) -> Vec<Option<String>> {
    values.iter().map(|value| Some(format!("U256Numeric({value})"))).collect()
}

#[tokio::test]
async fn custom_table_expressions_read_struct_fields_by_name() {
    for internal_types in [false, true] {
        for (value, condition, expected) in [
            ("$order.amount", "$order.amount > 600", [900].as_slice()),
            ("$order.amount", "$order.asset.chainId == 10 && $legs[1].amount == 502", &[500]),
            ("$order.amount * 2", "$id > 0", &[1000, 1800]),
            ("$if($order.amount > 600, $order.amount, 1)", "$id > 0", &[1, 900]),
        ] {
            assert_eq!(
                table_amounts(internal_types, value, condition).await,
                amounts(expected),
                "{value} if {condition}"
            );
        }
    }
}

#[tokio::test]
async fn custom_table_iterates_over_a_struct_array() {
    for internal_types in [false, true] {
        for (condition, expected) in [
            ("$id > 0", [501, 502, 901, 902].as_slice()),
            ("$leg.asset.chainId == 30", &[502, 902]),
        ] {
            assert_eq!(
                iterated_table_amounts(internal_types, "$legs as leg", "$leg.amount", condition)
                    .await,
                amounts(expected),
                "{condition}"
            );
        }
    }
}
