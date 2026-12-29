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

/// Splits the text after a call's `(` into its arguments and what follows the
/// matching `)`. `None` when the call is never closed.
pub fn split_call_args(text: &str) -> Option<(&str, &str)> {
    let close = find_top_level(text, ')')?;
    Some((&text[..close], &text[close + 1..]))
}

/// Splits the arguments of a call at the commas between them.
pub fn split_top_level_args(text: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut rest = text;
    while let Some(comma) = find_top_level(rest, ',') {
        args.push(rest[..comma].trim().to_string());
        rest = &rest[comma + 1..];
    }
    let last = rest.trim();
    if !last.is_empty() {
        args.push(last.to_string());
    }
    args
}

/// The byte position of the first `wanted` outside brackets, strings, comments
/// and regular expressions. These are recognised as in [`parse_relaxed`]: read
/// differently, a quote in the text would move the end of an argument.
fn find_top_level(text: &str, wanted: char) -> Option<usize> {
    let chars: Vec<char> = text.chars().collect();
    let mut depth = 0usize;
    let mut previous = None;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if starts_comment(&chars, i) {
            i = comment_end(&chars, i).ok()?;
            continue;
        }
        if matches!(c, '\'' | '"') {
            i = string_end(&chars, i).ok()?;
        } else if c == '/' && regex_can_follow(previous) {
            i = read_regex(&chars, i).ok()?.2;
        } else {
            if depth == 0 && c == wanted {
                return Some(chars[..i].iter().map(|c| c.len_utf8()).sum());
            }
            match c {
                '{' | '[' | '(' => depth += 1,
                '}' | ']' | ')' => depth = depth.saturating_sub(1),
                _ => {}
            }
            i += 1;
        }
        if !c.is_whitespace() {
            previous = Some(c);
        }
    }
    None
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
            '/' if starts_comment(&chars, i) => {
                out.push(' ');
                i = comment_end(&chars, i)?;
            }
            '/' if regex_can_follow(out.trim_end().chars().last()) => {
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
                if name == "new" && starts_helper_call(&chars, after) {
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

/// Whether a helper such as `Date(...)` starts at `i`.
fn starts_helper_call(chars: &[char], i: usize) -> bool {
    let end = (i..chars.len())
        .find(|&j| !is_word_char(chars[j]))
        .unwrap_or(chars.len());
    let name: String = chars[i..end].iter().collect();
    Helper::from_name(&name).is_some() && chars.get(skip_spaces(chars, end)) == Some(&'(')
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

fn starts_comment(chars: &[char], i: usize) -> bool {
    chars[i] == '/' && matches!(chars.get(i + 1), Some('*' | '/'))
}

/// The index just after the `//` or `/* */` comment that starts at `start`.
fn comment_end(chars: &[char], start: usize) -> Result<usize, String> {
    if chars[start + 1] == '/' {
        return Ok((start..chars.len())
            .find(|&j| chars[j] == '\n')
            .unwrap_or(chars.len()));
    }
    (start + 2..chars.len().saturating_sub(1))
        .find(|&j| chars[j] == '*' && chars[j + 1] == '/')
        .map(|j| j + 2)
        .ok_or_else(|| "Unterminated comment".to_string())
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

/// A `/` starts a regex literal where a value can start: at the beginning or
/// after `:`, `,`, `[` or `(`.
fn regex_can_follow(previous: Option<char>) -> bool {
    matches!(previous, None | Some(':' | ',' | '[' | '('))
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
