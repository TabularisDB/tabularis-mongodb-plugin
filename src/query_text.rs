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

/// The `WHERE`, `ORDER BY` and `LIMIT` parts of a `SELECT * FROM coll ...` statement.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SqlClauses {
    pub filter: Option<String>,
    pub sort: Option<String>,
    pub limit: Option<String>,
}

/// Splits what follows the collection name in a `SELECT` into its clauses. A
/// keyword only counts at the top level, outside strings and brackets, so
/// `{ note: 'order by me' }` stays in one piece.
pub fn split_sql_clauses(rest: &str) -> SqlClauses {
    #[derive(Clone, Copy, PartialEq)]
    enum Clause {
        Filter,
        Sort,
        Limit,
    }

    let chars: Vec<char> = rest.chars().collect();
    let mut found: Vec<(usize, usize, Clause)> = Vec::new(); // (keyword start, text start, kind)
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        match c {
            '\'' | '"' => quote = Some(c),
            '{' | '[' | '(' => depth += 1,
            '}' | ']' | ')' => depth = (depth - 1).max(0),
            _ if depth == 0 && is_word_start(&chars, i) => {
                for (keyword, kind) in [
                    ("WHERE", Clause::Filter),
                    ("ORDER BY", Clause::Sort),
                    ("LIMIT", Clause::Limit),
                ] {
                    if let Some(end) = keyword_end(&chars, i, keyword) {
                        found.push((i, end, kind));
                        i = end - 1;
                        break;
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }

    let mut clauses = SqlClauses::default();
    for (index, (_, text_start, kind)) in found.iter().enumerate() {
        let text_end = found
            .get(index + 1)
            .map(|(keyword_start, _, _)| *keyword_start)
            .unwrap_or(chars.len());
        let text: String = chars[*text_start..text_end].iter().collect();
        let text = text.trim();
        if text.is_empty() {
            continue;
        }
        let slot = match kind {
            Clause::Filter => &mut clauses.filter,
            Clause::Sort => &mut clauses.sort,
            Clause::Limit => &mut clauses.limit,
        };
        *slot = Some(text.to_string());
    }
    clauses
}

fn is_word_start(chars: &[char], i: usize) -> bool {
    chars[i].is_ascii_alphabetic() && (i == 0 || !is_word_char(chars[i - 1]))
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// The index just after `keyword` (case-insensitive, spaces inside it may repeat)
/// when it starts at `i` and is followed by a non-word character.
fn keyword_end(chars: &[char], i: usize, keyword: &str) -> Option<usize> {
    let mut at = i;
    let mut first = true;
    for word in keyword.split(' ') {
        if !first {
            let start = at;
            while at < chars.len() && chars[at].is_whitespace() {
                at += 1;
            }
            if at == start {
                return None;
            }
        }
        first = false;
        for expected in word.chars() {
            if at >= chars.len() || !chars[at].eq_ignore_ascii_case(&expected) {
                return None;
            }
            at += 1;
        }
    }
    if at < chars.len() && is_word_char(chars[at]) {
        return None;
    }
    Some(at)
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
                out.push_str(&name);
                i = name_end;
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
            Self::Date => json!({ "$date": text }),
            Self::NumberLong => json!({ "$numberLong": text }),
            Self::NumberDecimal => json!({ "$numberDecimal": text }),
            Self::NumberInt => value,
        }
        .to_string())
    }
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
