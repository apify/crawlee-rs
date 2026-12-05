//! `util.inspect` of Node.js for JSON values, with the options Crawlee for JS uses for the body of
//! an error status (`{ depth: 1, maxArrayLength: 10 }`).

use crawlee_utils::js::number_to_string;
use serde_json::Value;

const DEPTH: usize = 1;
const MAX_ARRAY_LENGTH: usize = 10;
const MAX_STRING_LENGTH: usize = 10_000;
const BREAK_LENGTH: usize = 80;
/// `compact: 3`: the innermost three levels may share a line.
const COMPACT: usize = 3;
/// Strings longer than this may be split at their line breaks.
const MIN_LINE_WIDTH: usize = 16;

/// `util.inspect(value, { depth: 1, maxArrayLength: 10 })`.
pub(crate) fn inspect(value: &Value) -> String {
    Inspector { indentation: 0, current_depth: 0 }.value(value, 0)
}

/// `${value}` of JavaScript, for a value read from JSON.
pub(crate) fn template_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => number(n),
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => template_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
    }
}

/// Whether JavaScript takes `value` as false.
pub(crate) fn is_falsy(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Bool(b) => !b,
        Value::Number(n) => n.as_f64() == Some(0.0),
        Value::String(s) => s.is_empty(),
        Value::Array(_) | Value::Object(_) => false,
    }
}

fn number(n: &serde_json::Number) -> String {
    number_to_string(n.as_f64().unwrap_or(f64::NAN))
}

struct Inspector {
    indentation: usize,
    current_depth: usize,
}

impl Inspector {
    fn value(&mut self, value: &Value, depth: usize) -> String {
        match value {
            Value::Null => "null".to_owned(),
            Value::Bool(b) => b.to_string(),
            // `formatNumber` writes a negative zero as `-0`.
            Value::Number(n) if n.as_f64() == Some(0.0) && n.as_f64().is_some_and(f64::is_sign_negative) => {
                "-0".to_owned()
            }
            Value::Number(n) => number(n),
            Value::String(s) => self.string(s),
            Value::Array(items) if depth > DEPTH => {
                if items.is_empty() { "[]" } else { "[Array]" }.to_owned()
            }
            Value::Object(entries) if depth > DEPTH => {
                if entries.is_empty() { "{}" } else { "[Object]" }.to_owned()
            }
            Value::Array(items) => {
                if items.is_empty() {
                    return "[]".to_owned();
                }
                self.current_depth = depth;
                let mut output: Vec<String> =
                    items.iter().take(MAX_ARRAY_LENGTH).map(|item| self.nested(item, depth)).collect();
                let more = items.len().saturating_sub(MAX_ARRAY_LENGTH);
                if more > 0 {
                    output.push(format!("... {more} more item{}", if more > 1 { "s" } else { "" }));
                }
                let entries = output.len();
                if entries > 6 {
                    output = self.group_array_elements(output, more > 0, items);
                }
                self.reduce(output, entries, depth, ('[', ']'))
            }
            Value::Object(object) => {
                if object.is_empty() {
                    return "{}".to_owned();
                }
                self.current_depth = depth;
                let output: Vec<String> = object
                    .iter()
                    .map(|(key, value)| format!("{}: {}", property_name(key), self.nested(value, depth)))
                    .collect();
                let entries = output.len();
                self.reduce(output, entries, depth, ('{', '}'))
            }
        }
    }

    /// A member, indented one level deeper (`formatProperty`).
    fn nested(&mut self, value: &Value, depth: usize) -> String {
        self.indentation += 2;
        let formatted = self.value(value, depth + 1);
        self.indentation -= 2;
        formatted
    }

    /// `formatPrimitive` of a string: quoted, and split at its line breaks when it is long.
    fn string(&self, value: &str) -> String {
        let length = value.encode_utf16().count();
        let (value, trailer) = if length > MAX_STRING_LENGTH {
            let kept: String = value.chars().take(MAX_STRING_LENGTH).collect();
            let more = length - MAX_STRING_LENGTH;
            (kept, format!("... {more} more character{}", if more > 1 { "s" } else { "" }))
        } else {
            (value.to_owned(), String::new())
        };
        let length = value.encode_utf16().count();
        if length > MIN_LINE_WIDTH && length + self.indentation + 4 > BREAK_LENGTH {
            let lines: Vec<String> = value.split_inclusive('\n').map(quote).collect();
            return lines.join(&format!(" +\n{}", " ".repeat(self.indentation + 2))) + &trailer;
        }
        quote(&value) + &trailer
    }

    /// `reduceToSingleString`: on one line when it fits, else one entry per line.
    fn reduce(&self, output: Vec<String>, entries: usize, depth: usize, braces: (char, char)) -> String {
        if self.current_depth - depth < COMPACT && entries == output.len() {
            let start = output.len() + self.indentation + 1 + 10;
            let total = output.len() + start + output.iter().map(|entry| width(entry)).sum::<usize>();
            if total <= BREAK_LENGTH {
                let joined = output.join(", ");
                if !joined.contains('\n') {
                    return format!("{} {joined} {}", braces.0, braces.1);
                }
            }
        }
        let indentation = format!("\n{}", " ".repeat(self.indentation));
        format!("{}{indentation}  {}{indentation}{}", braces.0, output.join(&format!(",{indentation}  ")), braces.1)
    }

    /// `groupArrayElements`: short items of a long array in aligned columns.
    fn group_array_elements(&self, output: Vec<String>, has_more: bool, items: &[Value]) -> Vec<String> {
        const SEPARATOR: usize = 2;
        let output_length = if has_more { output.len() - 1 } else { output.len() };
        let lengths: Vec<usize> = output[..output_length].iter().map(|entry| width(entry)).collect();
        let total: usize = lengths.iter().map(|length| length + SEPARATOR).sum();
        let max_length = lengths.iter().copied().max().unwrap_or(0);
        let actual_max = max_length + SEPARATOR;
        if actual_max * 3 + self.indentation >= BREAK_LENGTH
            || (total as f64 / actual_max as f64 <= 5.0 && max_length > 6)
        {
            return output;
        }
        let average_bias = (actual_max as f64 - total as f64 / output.len() as f64).sqrt();
        let biased_max = (actual_max as f64 - 3.0 - average_bias).max(1.0);
        let columns = [
            ((2.5 * biased_max * output_length as f64).sqrt() / biased_max).round() as usize,
            (BREAK_LENGTH - self.indentation) / actual_max,
            COMPACT * 4,
            15,
        ]
        .into_iter()
        .min()
        .unwrap_or(1);
        if columns <= 1 {
            return output;
        }
        let max_line_lengths: Vec<usize> = (0..columns)
            .map(|column| {
                lengths.iter().skip(column).step_by(columns).copied().max().unwrap_or(0) + SEPARATOR
            })
            .collect();
        // Numbers are aligned to the right, anything else to the left.
        let pad_start = items.iter().take(output.len()).all(Value::is_number);
        let mut grouped = Vec::new();
        for row in (0..output_length).step_by(columns) {
            let end = (row + columns).min(output_length);
            let mut line = String::new();
            for (j, entry) in output.iter().enumerate().take(end - 1).skip(row) {
                line.push_str(&pad(&format!("{entry}, "), max_line_lengths[j - row], pad_start));
            }
            let last = &output[end - 1];
            if pad_start {
                line.push_str(&pad(last, max_line_lengths[end - 1 - row] - SEPARATOR, true));
            } else {
                line.push_str(last);
            }
            grouped.push(line);
        }
        if has_more {
            grouped.push(output[output_length].clone());
        }
        grouped
    }
}

fn pad(text: &str, to: usize, start: bool) -> String {
    let fill = " ".repeat(to.saturating_sub(width(text)));
    if start { fill + text } else { text.to_owned() + &fill }
}

/// The width of `text` as `getStringWidth` counts it, for the ASCII and the common characters of
/// error bodies: one column each.
fn width(text: &str) -> usize {
    text.chars().count()
}

/// The key of a property: bare when it is an identifier, else quoted.
fn property_name(key: &str) -> String {
    let mut chars = key.chars();
    let identifier = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if identifier { key.to_owned() } else { quote(key) }
}

/// `strEscape`: single quotes, unless the string holds some and no double quotes (then double
/// quotes), or both but no backticks or `${` (then backticks).
fn quote(text: &str) -> String {
    let quote = if !text.contains('\'') {
        '\''
    } else if !text.contains('"') {
        '"'
    } else if !text.contains('`') && !text.contains("${") {
        '`'
    } else {
        '\''
    };
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for c in text.chars() {
        match c {
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\\' => out.push_str("\\\\"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c == '\u{7f}' => out.push_str(&format!("\\x{:02X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// What Node.js 22 writes.
    #[test]
    fn values_are_written_as_node_inspects_them() {
        let cases = [
            (json!({ "error": "x", "code": 5 }), "{ error: 'x', code: 5 }"),
            (json!({ "message": "" }), "{ message: '' }"),
            (
                json!({ "a": { "b": { "c": 1 } }, "l": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12] }),
                "{\n  a: { b: [Object] },\n  l: [\n    1, 2, 3, 4,  5,\n    6, 7, 8, 9, 10,\n    ... 2 more items\n  ]\n}",
            ),
            (json!("str"), "'str'"),
            (json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]), "[\n  1, 2, 3, 4,  5,\n  6, 7, 8, 9, 10,\n  ... 1 more item\n]"),
            (
                json!({ "a-b": "it's", "x": null, "y": true, "z": 1e21, "w": 1.5e-7,
                        "longer_key_name_for_breaking": "a".repeat(79) }),
                &format!(
                    "{{\n  'a-b': \"it's\",\n  x: null,\n  y: true,\n  z: 1e+21,\n  w: 1.5e-7,\n  \
                     longer_key_name_for_breaking: '{}'\n}}",
                    "a".repeat(79)
                ),
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(inspect(&value), expected, "{value}");
        }
    }

    #[test]
    fn template_strings_and_falsy_values_follow_javascript() {
        assert_eq!(template_string(&json!(5)), "5");
        assert_eq!(template_string(&json!({ "a": 1 })), "[object Object]");
        assert_eq!(template_string(&json!([1, null, [2, 3], "x"])), "1,,2,3,x");
        for falsy in [json!(null), json!(false), json!(0), json!(""), json!(-0.0)] {
            assert!(is_falsy(&falsy), "{falsy}");
        }
        assert!(!is_falsy(&json!([])) && !is_falsy(&json!("0")));
    }
}
