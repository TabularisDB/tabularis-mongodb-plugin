//! Reads the query text a user types the way the Mongo
//! shell accepts it: `{ status: 'active', createdAt: { $gt: ISODate('2026-01-01') } }`.
//!
//! The text is rewritten into Extended JSON (shell helpers such as `ObjectId(...)`
//! and regex literals become `{"$oid": ...}` / `{"$regularExpression": ...}`) and
//! parsed as JSON5, which allows unquoted keys, single quotes and trailing commas.

use serde_json::{json, Value as JsonValue};

/// Parses relaxed query text into JSON, with shell helpers turned into Extended JSON.
pub fn parse_relaxed(text: &str) -> Result<JsonValue, String> {
    let rewritten = rewrite_shell_syntax(text)?;
    json5::from_str::<JsonValue>(&rewritten).map_err(|e| clean_json5_error(&e.to_string()))
}

fn clean_json5_error(message: &str) -> String {
    // json5 prefixes its position with " --> 1:5"; keep it, drop the noise around it.
    message.lines().next().unwrap_or(message).trim().to_string()
}

fn is_word_start(chars: &[char], i: usize) -> bool {
    chars[i].is_ascii_alphabetic() && (i == 0 || !is_word_char(chars[i - 1]))
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Rewrites shell helpers and regex literals outside strings into Extended JSON.
fn rewrite_shell_syntax(text: &str) -> Result<String, String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        match c {
            '\'' | '"' => {
                let end = string_end(&chars, i)?;
                out.extend(&chars[i..end]);
                i = end;
            }
            '/' if matches!(chars.get(i + 1), Some('*') | Some('/')) => {
                let end = comment_end(&chars, i);
                out.extend(&chars[i..end]);
                i = end;
            }
            '/' if starts_regex_literal(&out) => {
                let (pattern, options, end) = read_regex(&chars, i)?;
                out.push_str(
                    &json!({ "$regularExpression": { "pattern": pattern, "options": options } })
                        .to_string(),
                );
                i = end;
            }
            _ if is_word_start(&chars, i) => {
                let name_end = (i..chars.len())
                    .find(|&j| !is_word_char(chars[j]))
                    .unwrap_or(chars.len());
                let name: String = chars[i..name_end].iter().collect();
                let after = skip_spaces(&chars, name_end);
                if let Some(helper) = Helper::from_name(&name) {
                    if chars.get(after) == Some(&'(') {
                        let (args, end) = read_call_args(&chars, after)?;
                        out.push_str(&helper.to_extended_json(&name, &args)?);
                        i = end;
                        continue;
                    }
                }
                if name == "new" {
                    // `new Date(...)`: drop the keyword and let `Date(...)` take over.
                    i = after;
                    continue;
                }
                if chars.get(after) != Some(&':') {
                    check_finite(&name)?;
                }
                out.push_str(&name);
                i = name_end;
            }
            '0'..='9' | '.' => {
                let end = number_end(&chars, i);
                let number: String = chars[i..end].iter().collect();
                check_finite(&number)?;
                out.push_str(&number);
                i = end;
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    Ok(out)
}

enum Helper {
    ObjectId,
    Uuid,
    Date,
    NumberLong,
    NumberInt,
    NumberDecimal,
}

impl Helper {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "ObjectId" => Some(Self::ObjectId),
            "UUID" => Some(Self::Uuid),
            "ISODate" | "Date" => Some(Self::Date),
            "NumberLong" => Some(Self::NumberLong),
            "NumberInt" => Some(Self::NumberInt),
            "NumberDecimal" => Some(Self::NumberDecimal),
            _ => None,
        }
    }

    fn to_extended_json(&self, name: &str, args: &str) -> Result<String, String> {
        let arg = args.trim();
        if arg.is_empty() {
            return Err(format!("{name}() needs a value"));
        }
        // The argument is a string or number literal; json5 normalises either.
        let value = json5::from_str::<JsonValue>(arg)
            .map_err(|_| format!("{name}({arg}) is not a valid value"))?;
        let text = match &value {
            JsonValue::String(s) => s.clone(),
            JsonValue::Number(n) => n.to_string(),
            _ => return Err(format!("{name}({arg}) needs a string or a number")),
        };
        Ok(match self {
            Self::ObjectId => json!({ "$oid": text }),
            Self::Uuid => json!({ "$uuid": text }),
            Self::Date => match &value {
                JsonValue::Number(millis) if millis.is_i64() => {
                    json!({ "$date": { "$numberLong": text } })
                }
                JsonValue::String(_) => json!({ "$date": complete_date(name, &text)? }),
                _ => return Err(format!("{name}({arg}) is not a valid date")),
            },
            Self::NumberLong => json!({ "$numberLong": text }),
            Self::NumberDecimal => json!({ "$numberDecimal": text }),
            Self::NumberInt => json!({ "$numberInt": text }),
        }
        .to_string())
    }
}

/// Completes a date the shell accepts, such as `2026-01-01`, to the full form
/// Extended JSON needs.
fn complete_date(name: &str, text: &str) -> Result<String, String> {
    let (day, time) = text.split_once(['T', ' ']).unwrap_or((text, "00:00:00Z"));
    let (clock, zone) = time.split_at(time.find(['Z', '+', '-']).unwrap_or(time.len()));
    let zone = match zone {
        // `ISODate` reads it as UTC, `new Date` in the local time of the shell.
        "" if name == "Date" => {
            return Err(format!(
                "{name}('{text}') needs a time zone, e.g. '{text}Z' for UTC"
            ));
        }
        "" => "Z",
        zone => zone,
    };
    let seconds = if clock.len() == "00:00".len() {
        ":00"
    } else {
        ""
    };
    let date = format!("{day}T{clock}{seconds}{zone}");
    match bson::DateTime::parse_rfc3339_str(&date) {
        Ok(_) => Ok(date),
        Err(_) => Err(format!("{name}('{text}') is not a valid date")),
    }
}

/// Refuses a number JSON cannot hold, which would otherwise be read as `null`.
fn check_finite(number: &str) -> Result<(), String> {
    match number.parse::<f64>() {
        Ok(value) if !value.is_finite() => Err(format!(
            "{number} is not supported here. Write {{ $numberDouble: 'Infinity' }}, \
             '-Infinity' or 'NaN'"
        )),
        _ => Ok(()),
    }
}

/// The index just after the number that starts at `start`.
fn number_end(chars: &[char], start: usize) -> usize {
    let is_hex = matches!(chars.get(start + 1), Some('x' | 'X'));
    let mut i = start;
    while i < chars.len() {
        let is_exponent_sign = matches!(chars[i], '+' | '-')
            && !is_hex
            && i > start
            && matches!(chars[i - 1], 'e' | 'E');
        if !is_word_char(chars[i]) && chars[i] != '.' && !is_exponent_sign {
            break;
        }
        i += 1;
    }
    i
}

/// The index just after the `//` or `/* */` comment that starts at `start`.
fn comment_end(chars: &[char], start: usize) -> usize {
    if chars[start + 1] == '/' {
        return (start..chars.len())
            .find(|&j| chars[j] == '\n')
            .unwrap_or(chars.len());
    }
    (start + 2..chars.len().saturating_sub(1))
        .find(|&j| chars[j] == '*' && chars[j + 1] == '/')
        .map(|j| j + 2)
        .unwrap_or(chars.len())
}

fn skip_spaces(chars: &[char], mut i: usize) -> usize {
    while i < chars.len() && chars[i].is_whitespace() {
        i += 1;
    }
    i
}

/// The index just after the string that starts at `start`.
fn string_end(chars: &[char], start: usize) -> Result<usize, String> {
    let quote = chars[start];
    let mut i = start + 1;
    while i < chars.len() {
        match chars[i] {
            '\\' => i += 2,
            c if c == quote => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err("Unterminated string".to_string())
}

/// The text between the parentheses of a call that opens at `open`, and the index after `)`.
fn read_call_args(chars: &[char], open: usize) -> Result<(String, usize), String> {
    let mut i = open + 1;
    let start = i;
    while i < chars.len() {
        match chars[i] {
            '\'' | '"' => i = string_end(chars, i)?,
            ')' => return Ok((chars[start..i].iter().collect(), i + 1)),
            _ => i += 1,
        }
    }
    Err("Missing closing parenthesis".to_string())
}

/// A `/` starts a regex literal where a value can start: after `:`, `,`, `[` or `(`.
fn starts_regex_literal(written: &str) -> bool {
    matches!(
        written.trim_end().chars().last(),
        Some(':') | Some(',') | Some('[') | Some('(')
    )
}

/// Reads `/pattern/flags` starting at `start`, and returns the pattern, the flags and the end index.
fn read_regex(chars: &[char], start: usize) -> Result<(String, String, usize), String> {
    let mut i = start + 1;
    let mut in_class = false;
    let mut pattern = String::new();
    while i < chars.len() {
        match chars[i] {
            '\\' if i + 1 < chars.len() => {
                pattern.push('\\');
                pattern.push(chars[i + 1]);
                i += 2;
                continue;
            }
            '/' if !in_class => {
                let mut end = i + 1;
                let mut options = String::new();
                while end < chars.len() && "imsxu".contains(chars[end]) {
                    options.push(chars[end]);
                    end += 1;
                }
                return Ok((pattern, options, end));
            }
            c => {
                match c {
                    '[' => in_class = true,
                    ']' => in_class = false,
                    _ => {}
                }
                pattern.push(c);
            }
        }
        i += 1;
    }
    Err("Unterminated regular expression".to_string())
}

#[cfg(test)]
mod tests;
