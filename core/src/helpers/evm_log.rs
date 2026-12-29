use std::collections::HashSet;
use std::str::FromStr;

use alloy::network::AnyRpcBlock;
use alloy::{
    dyn_abi::{DecodedEvent, DynSolValue, EventExt, Specifier},
    json_abi::Event,
    primitives::{keccak256, Address, Bloom, B256, I256, U256, U64},
    rpc::types::{FilterSet, FilteredParams, Log, ValueOrArray},
};
use tracing::error;

use crate::types::core::{LogParam, ParsedLog};

pub fn parse_log(event: &Event, log: &Log) -> Option<ParsedLog> {
    // as topic[0] is the event signature
    let topics_length = log.topics().len() - 1;
    let indexed_inputs_abi_length = event.inputs.iter().filter(|param| param.indexed).count();

    if topics_length != indexed_inputs_abi_length {
        return None;
    }
    Some(parsed_log(event, event.decode_log(&log.inner).ok()?))
}

pub(crate) fn log_parser(event: &Event) -> impl FnMut(&Log) -> Option<ParsedLog> + '_ {
    let indexed = event.inputs.iter().filter(|input| input.indexed).count();
    let mut resolved = None;
    move |log| {
        // As in parse_log, skip mismatched logs before resolving the ABI.
        if log.topics().len() - 1 != indexed {
            return None;
        }
        let decoder = resolved.get_or_insert_with(|| event.resolve().ok()).as_ref()?;
        Some(parsed_log(event, decoder.decode_log_data(&log.inner.data).ok()?))
    }
}

fn parsed_log(event: &Event, decoded: DecodedEvent) -> ParsedLog {
    let mut indexed_iter = decoded.indexed.into_iter();
    let mut body_iter = decoded.body.into_iter();

    let params = event
        .inputs
        .iter()
        .map(|input| {
            let value = if input.indexed {
                indexed_iter.next().expect("Not enough indexed values")
            } else {
                body_iter.next().expect("Not enough body values")
            };
            LogParam { name: input.name.clone(), value, components: input.components.clone() }
        })
        .collect();

    ParsedLog { params }
}

fn map_token_to_raw_values(token: &DynSolValue) -> Vec<String> {
    match token {
        DynSolValue::Address(addr) => vec![format!("{:?}", addr)],
        DynSolValue::FixedBytes(bytes, _) => vec![format!("{:?}", bytes)],
        // Dynamic `bytes` wraps a `Vec<u8>`; its `Debug` is a decimal array
        // (e.g. `[222, 173, 190, 239]`), so hex-encode it to match `bytesN`
        // above, Postgres storage, and the stream/JSON mappers (all `0x`-hex).
        DynSolValue::Bytes(bytes) => vec![format!("0x{}", hex::encode(bytes))],
        DynSolValue::Int(int, _) => {
            vec![int.to_string()]
        }
        DynSolValue::Uint(uint, _) => {
            vec![uint.to_string()]
        }
        DynSolValue::Bool(b) => vec![b.to_string()],
        DynSolValue::String(s) => vec![s.clone()],
        DynSolValue::FixedArray(tokens) | DynSolValue::Array(tokens) => {
            let values: Vec<String> = tokens.iter().flat_map(map_token_to_raw_values).collect();
            vec![format!("[{}]", values.join(", "))]
        }
        DynSolValue::Tuple(tokens) | DynSolValue::CustomStruct { tuple: tokens, .. } => {
            let mut values = vec![];
            for token in tokens {
                values.extend(map_token_to_raw_values(token));
            }
            values
        }
        _ => {
            error!("Error parsing unsupported token {:?}", token);
            unimplemented!("Functions are not supported yet for `map_token_to_raw_values`");
        }
    }
}

pub fn map_log_params_to_raw_values(params: &[LogParam]) -> Vec<String> {
    let mut raw_values = vec![];
    for param in params {
        raw_values.extend(map_token_to_raw_values(&param.value));
    }
    raw_values
}

pub fn parse_topic(input: &str) -> B256 {
    match input.to_lowercase().as_str() {
        "true" => B256::from(U256::from(1)),
        "false" => B256::ZERO,
        _ => {
            if let Ok(address) = Address::from_str(input) {
                B256::from(address.into_word())
            } else if let Ok(num) = U256::from_str(input) {
                B256::from(num)
            } else if let Ok(num) = I256::from_str(input) {
                // signed indexed values (e.g. int24 ticks) are two's complement words
                B256::from(num.into_raw())
            } else {
                B256::from(keccak256(input))
            }
        }
    }
}

pub fn contract_in_bloom(contract_address: Address, logs_bloom: Bloom) -> bool {
    let filter = FilterSet::from(ValueOrArray::Value(contract_address));
    let address_filter = FilteredParams::address_filter(&filter);
    FilteredParams::matches_address(logs_bloom, &address_filter)
}

pub fn topic_in_bloom(topic_id: B256, logs_bloom: Bloom) -> bool {
    let filter = FilterSet::from(ValueOrArray::Value(Some(topic_id)));
    let topic_filter = FilteredParams::topics_filter(&[filter]);
    FilteredParams::matches_topics(logs_bloom, &topic_filter)
}

pub fn is_relevant_block(
    contract_address: &Option<HashSet<Address>>,
    topic_id: &B256,
    latest_block: &AnyRpcBlock,
) -> bool {
    let logs_bloom = latest_block.header.logs_bloom;

    if let Some(contract_address) = contract_address {
        if contract_address.iter().all(|addr| !contract_in_bloom(*addr, logs_bloom)) {
            return false;
        }
    }

    topic_in_bloom(*topic_id, logs_bloom)
}

/// Take either the halved block range, or 2 blocks from the current. This is to prevent possible
/// stalling risk and ensure we always make progress.
pub fn halved_block_number(to_block: U64, from_block: U64) -> U64 {
    let halved_range = (to_block - from_block) / U64::from(2);
    (from_block + halved_range).max(from_block + U64::from(2))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_parser_matches_parse_log() {
        use alloy::primitives::LogData;

        let mut event: Event = serde_json::from_value(serde_json::json!({
            "type":"event", "name":"Trade", "anonymous":false,
            "inputs":[
                {"type":"tuple", "name":"order", "internalType":"struct Order", "indexed":false,
                 "components":[{"type":"tuple", "name":"item", "internalType":"struct Item",
                    "components":[{"type":"uint256", "name":"amount"}]}]},
                {"type":"address", "name":"buyer", "indexed":true}
            ]
        }))
        .unwrap();
        let topics = vec![event.selector(), B256::with_last_byte(1)];
        let mut log = Log::default();
        log.inner.data = LogData::new(topics, B256::with_last_byte(2).to_vec().into()).unwrap();
        let mut wrong_count = log.clone();
        wrong_count.inner.data =
            LogData::new(vec![event.selector()], log.inner.data.data.clone()).unwrap();
        let mut wrong_signature = log.clone();
        wrong_signature.inner.data.topics_mut()[0] = B256::ZERO;
        let mut truncated = log.clone();
        truncated.inner.data.data = Default::default();

        let mut parse = log_parser(&event);
        for input in [&wrong_count, &log, &wrong_signature, &truncated, &log] {
            let expected = parse_log(&event, input);
            assert_eq!(expected.is_some(), input == &log);
            assert_eq!(parse(input), expected);
        }
        drop(parse);

        event.inputs[1].ty = "invalid".into();
        assert!(event.resolve().is_err());
        let mut parse = log_parser(&event);
        assert_eq!(parse(&log), parse_log(&event, &log));
        assert!(parse(&log).is_none());
    }

    #[test]
    fn dynamic_bytes_map_to_hex_not_a_decimal_array() {
        // Dynamic `bytes` must serialize as `0x`-hex, consistent with `bytesN`,
        // Postgres, and the JSON mappers — not a Rust debug array.
        assert_eq!(
            map_token_to_raw_values(&DynSolValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])),
            vec!["0xdeadbeef".to_string()]
        );
        // Empty `bytes` is `0x`, not `[]`.
        assert_eq!(map_token_to_raw_values(&DynSolValue::Bytes(vec![])), vec!["0x".to_string()]);
        // A `bytes` array hex-encodes each element.
        assert_eq!(
            map_token_to_raw_values(&DynSolValue::Array(vec![
                DynSolValue::Bytes(vec![0x01, 0x02]),
                DynSolValue::Bytes(vec![0xff]),
            ])),
            vec!["[0x0102, 0xff]".to_string()]
        );
        // Fixed `bytesN` was already `0x`-hex and stays that way.
        assert_eq!(
            map_token_to_raw_values(&DynSolValue::FixedBytes(B256::with_last_byte(1), 32)),
            vec![format!("0x{}", "00".repeat(31) + "01")]
        );
    }

    #[test]
    fn parse_topic_encodes_negative_integers_as_twos_complement() {
        // int24 indexed tickLower of a Uniswap V3 Mint
        assert_eq!(parse_topic("-1"), B256::repeat_byte(0xff));
        assert_eq!(
            parse_topic("-887220"),
            B256::from(I256::from_str("-887220").unwrap().into_raw())
        );
        assert_eq!(parse_topic("887220"), B256::from(U256::from(887220u64)));
    }
}
