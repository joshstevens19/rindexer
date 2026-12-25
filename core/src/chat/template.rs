use std::str::FromStr;

use alloy::primitives::U256;
use regex::Regex;
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct Template {
    value: String,
}

impl Template {
    pub fn new(value: String) -> Self {
        Self { value }
    }

    pub fn parse_template_inline(&self, event_data: &Value) -> String {
        let mut template = self.value.clone();
        let placeholders = self.extract_placeholders(&template);

        for placeholder in placeholders {
            if placeholder.contains('(') {
                if let Some(value) = self.evaluate_function(&placeholder, event_data) {
                    template = template.replace(&format!("{{{{{placeholder}}}}}"), &value);
                }
            } else if let Some(value) = self.get_nested_value(event_data, &placeholder) {
                template = template.replace(&format!("{{{{{placeholder}}}}}"), &value);
            }
        }
        template
    }

    fn extract_placeholders(&self, template: &str) -> Vec<String> {
        let mut placeholders = Vec::new();
        let mut start = 0;
        while let Some(start_index) = template[start..].find("{{") {
            if let Some(end_index) = template[start + start_index + 2..].find("}}") {
                let placeholder =
                    &template[start + start_index + 2..start + start_index + 2 + end_index];
                placeholders.push(placeholder.to_string());
                start += start_index + 2 + end_index + 2;
            } else {
                break;
            }
        }
        placeholders
    }

    fn get_nested_value(&self, data: &Value, path: &str) -> Option<String> {
        let keys: Vec<&str> = path.split('.').collect();
        let mut current = data;
        for key in keys {
            let value = current.get(key)?;
            current = value;
        }
        match current {
            // Insert strings as they are: their JSON form escapes `"`, `\` and control characters.
            Value::String(value) => Some(value.clone()),
            _ => Some(current.to_string().replace('"', "")),
        }
    }

    fn evaluate_function(&self, function_call: &str, event_data: &Value) -> Option<String> {
        let re = Regex::new(r"(\w+)\(([^)]+)\)").unwrap();
        if let Some(captures) = re.captures(function_call) {
            let function_name = &captures[1];
            let args: Vec<&str> = captures[2].split(',').map(|s| s.trim()).collect();
            if function_name == "format_value" && args.len() == 2 {
                if let Some(value_str) = self.get_nested_value(event_data, args[0]) {
                    if let Ok(decimals) = args[1].parse::<u32>() {
                        return Some(self.format_value(&value_str, decimals));
                    }
                }
            }
        }
        None
    }

    fn format_value(&self, value: &str, decimals: u32) -> String {
        let (sign, digits) = match value.strip_prefix('-') {
            Some(digits) => ("-", digits),
            None => ("", value),
        };
        let (Ok(v), Some(divisor)) =
            (U256::from_str(digits), U256::from(10).checked_pow(U256::from(decimals)))
        else {
            return value.to_string();
        };
        let integer_part = v / divisor;
        let fractional_part = v % divisor;
        if fractional_part.is_zero() {
            return format!("{sign}{integer_part}");
        }
        let fraction =
            format!("{:0>width$}", fractional_part.to_string(), width = decimals as usize);
        format!("{sign}{integer_part}.{}", fraction.trim_end_matches('0'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn render(template: &str, data: Value) -> String {
        Template::new(template.to_string()).parse_template_inline(&data)
    }

    #[test]
    fn format_value_keeps_leading_zeros_of_the_fraction() {
        let data = json!({ "value": "1050000000000000000" });
        assert_eq!(render("{{format_value(value, 18)}}", data), "1.05");
    }

    #[test]
    fn format_value_handles_amounts_above_u64() {
        let data = json!({ "value": "20000000000000000000" });
        assert_eq!(render("{{format_value(value, 18)}}", data), "20");

        let data = json!({ "value": "123456789012345678901234" });
        assert_eq!(render("{{format_value(value, 18)}}", data), "123456.789012345678901234");
    }

    #[test]
    fn format_value_handles_negative_amounts() {
        // A Uniswap V3 `Swap` has one negative and one positive amount.
        let data = json!({ "amount0": "-1500000000000000000", "amount1": "4200000000" });
        assert_eq!(
            render("{{format_value(amount0, 18)}} WETH, {{format_value(amount1, 6)}} USDC", data),
            "-1.5 WETH, 4200 USDC"
        );
        assert_eq!(render("{{format_value(value, 6)}}", json!({ "value": "-42" })), "-0.000042");
        assert_eq!(render("{{format_value(value, 6)}}", json!({ "value": "-2000000" })), "-2");
        assert_eq!(render("{{format_value(value, 6)}}", json!({ "value": "-abc" })), "-abc");
    }

    #[test]
    fn string_values_are_inserted_verbatim() {
        let data = json!({
            "name": "say \"gm\"",
            "path": "C:\\vault",
            "memo": "line 1\nline 2",
        });
        assert_eq!(render("{{name}}", data.clone()), "say \"gm\"");
        assert_eq!(render("{{path}}", data.clone()), "C:\\vault");
        assert_eq!(render("{{memo}}", data), "line 1\nline 2");
    }

    #[test]
    fn non_string_values_keep_their_rendering() {
        let data =
            json!({ "flag": true, "count": 7, "ids": ["1", "2"], "nested": { "to": "0xabc" } });
        assert_eq!(render("{{flag}} {{count}} {{ids}} {{nested.to}}", data), "true 7 [1,2] 0xabc");
    }

    #[test]
    fn format_value_small_amounts() {
        assert_eq!(render("{{format_value(value, 6)}}", json!({ "value": "1500000" })), "1.5");
        assert_eq!(render("{{format_value(value, 6)}}", json!({ "value": "42" })), "0.000042");
        assert_eq!(render("{{format_value(value, 0)}}", json!({ "value": "42" })), "42");
    }
}
