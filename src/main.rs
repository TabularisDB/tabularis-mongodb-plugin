mod aws;
mod documentdb;
mod legacy;
mod query_text;
mod requests;
mod sessions;
mod tunnel;

use bson::{doc, Bson, Document};
use futures::StreamExt;
use mongodb::{
    options::{AggregateOptions, ClientOptions, FindOptions, ReplaceOptions, UpdateOptions},
    Client,
};
use query_text::{split_call_args, split_top_level_args};
use serde_json::{json, Value as JsonValue};
use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead, Write};

/// Documents inspected when inferring the shape of a collection.
const SAMPLE_SIZE: i64 = 100;

// ---------------------------------------------------------------------------
// Main loop
// ---------------------------------------------------------------------------

fn main() {
    let rt = tokio::runtime::Runtime::new().expect("Failed to create Tokio runtime");
    let requests = requests::take_stdin().expect("Failed to read standard input");
    let mut stdout = io::stdout();
    let own_app_name = sessions::plugin_app_name();
    let mut clients: HashMap<ClientKey, Client> = HashMap::new();

    for line in io::BufReader::new(requests).lines() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("Error reading from stdin: {}", e);
                break;
            }
        };

        if line.trim().is_empty() {
            continue;
        }

        let req: JsonValue = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Failed to parse request: {}", e);
                continue;
            }
        };

        let id = req["id"].clone();
        let method = match req["method"].as_str() {
            Some(m) => m.to_string(),
            None => {
                send_error(&mut stdout, id, -32600, "Method not specified");
                continue;
            }
        };

        let params = &req["params"];
        let conn_params = &params["params"];

        // Answered from the text alone: classifying needs no connection.
        if method == "classify_query" {
            let query = params.get("query").and_then(|q| q.as_str()).unwrap_or("");
            send_success(&mut stdout, id, json!({ "kind": classify_query(query) }));
            continue;
        }

        let uri = match build_uri(conn_params) {
            Ok(uri) => uri,
            Err(error) => {
                send_error(&mut stdout, id, -32602, &error);
                continue;
            }
        };
        let explicit_database = match get_database_param(conn_params) {
            Ok(database) => database,
            Err(error) => {
                send_error(&mut stdout, id, -32602, &error);
                continue;
            }
        };
        // Multi-database navigation: the host sends the database the user
        // selected in the request-level `schema` field, which outranks the
        // database stored on the connection.
        let request_database = match get_string_param(params, "schema") {
            Ok(database) => database.map(str::to_owned),
            Err(error) => {
                send_error(&mut stdout, id, -32602, &error);
                continue;
            }
        };

        if method == "terminate_server_session" {
            send_error(
                &mut stdout,
                id,
                -32601,
                "MongoDB does not support terminating a client session; use cancel_server_session to stop an active operation with killOp",
            );
            continue;
        }

        let pending_op_id = match method.as_str() {
            "cancel_server_session" => match sessions::extract_op_id_param(params) {
                Ok(op_id) => Some(op_id),
                Err(error) => {
                    send_error(&mut stdout, id, -32602, &error);
                    continue;
                }
            },
            _ => None,
        };

        let documentdb = match documentdb::profile(conn_params, &uri) {
            Ok(profile) => profile,
            Err(error) => {
                send_error(&mut stdout, id, -32602, &error);
                continue;
            }
        };
        // Failures of a DocumentDB connection get a hint where one helps.
        let send_error =
            |stdout: &mut io::Stdout, id: JsonValue, code: i32, message: &str| match &documentdb {
                Some(profile) => send_error(
                    stdout,
                    id,
                    code,
                    &documentdb::explain(profile, message.to_string()),
                ),
                None => send_error(stdout, id, code, message),
            };

        let client = match get_or_create_client(&rt, &mut clients, &uri, &own_app_name, &documentdb) {
            Ok(c) => c,
            Err(e) => {
                send_error(
                    &mut stdout,
                    id,
                    -32000,
                    &format!("Failed to connect to MongoDB: {}", e),
                );
                continue;
            }
        };
        let default_database = client.default_database();
        let db_name = resolve_database_name(
            request_database.as_deref().or(explicit_database.as_deref()),
            default_database.as_ref().map(|database| database.name()),
        );

        match method.as_str() {
            "test_connection" => match rt.block_on(test_connection(client, &db_name)) {
                Ok(v) => send_success(&mut stdout, id, v),
                Err(e) => send_error(&mut stdout, id, -32000, &e),
            },
            "get_databases" => {
                let result = rt.block_on(get_databases(client, &db_name));
                send_success(&mut stdout, id, result);
            }
            "get_schemas" => {
                send_success(&mut stdout, id, json!([]));
            }
            "get_tables" => match rt.block_on(get_collections(client, &db_name)) {
                Ok(v) => send_success(&mut stdout, id, v),
                Err(e) => send_error(&mut stdout, id, -32001, &e),
            },
            "get_columns" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                match rt.block_on(get_columns(client, &db_name, table)) {
                    Ok(v) => send_success(&mut stdout, id, v),
                    Err(e) => send_error(&mut stdout, id, -32002, &e),
                }
            }
            "get_foreign_keys" => {
                send_success(&mut stdout, id, json!([]));
            }
            "get_indexes" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                match rt.block_on(get_indexes(client, &db_name, table)) {
                    Ok(v) => send_success(&mut stdout, id, v),
                    Err(e) => send_error(&mut stdout, id, -32004, &e),
                }
            }
            "get_views" | "get_view_definition" | "get_view_columns" => {
                send_success(&mut stdout, id, json!([]));
            }
            "create_view" | "alter_view" | "drop_view" => {
                send_error(
                    &mut stdout,
                    id,
                    -32601,
                    "Views are not supported in this driver",
                );
            }
            "get_routines" | "get_routine_parameters" => {
                send_success(&mut stdout, id, json!([]));
            }
            "get_routine_definition" => {
                send_error(
                    &mut stdout,
                    id,
                    -32601,
                    "MongoDB does not support stored routines",
                );
            }
            "execute_query" | "execute_read_only_query" => {
                let query = params.get("query").and_then(|q| q.as_str()).unwrap_or("");
                let limit = params
                    .get("limit")
                    .and_then(|l| l.as_u64())
                    .map(|l| l as u32);
                let page = params
                    .get("page")
                    .and_then(|p| p.as_u64())
                    .map(|p| p as u32)
                    .unwrap_or(1);
                let result = if method == "execute_read_only_query" {
                    rt.block_on(execute_read_only_query(
                        client, &db_name, query, limit, page,
                    ))
                } else {
                    rt.block_on(execute_query(client, &db_name, query, limit, page))
                };
                match result {
                    Ok(v) => send_success(&mut stdout, id, v),
                    Err(e) => send_error(&mut stdout, id, -32012, &e),
                }
            }
            "insert_record" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let data = params
                    .get("data")
                    .and_then(|d| d.as_object())
                    .cloned()
                    .unwrap_or_default();
                match rt.block_on(insert_record(client, &db_name, table, &data)) {
                    Ok(n) => send_success(&mut stdout, id, json!(n)),
                    Err(e) => send_error(&mut stdout, id, -32013, &e),
                }
            }
            "update_record" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let col_name = params
                    .get("col_name")
                    .and_then(|c| c.as_str())
                    .unwrap_or("");
                let new_val = params.get("new_val").cloned().unwrap_or(JsonValue::Null);
                let filter = match build_pk_filter(params) {
                    Ok(filter) => filter,
                    Err(e) => {
                        send_error(&mut stdout, id, -32014, &e);
                        continue;
                    }
                };
                match rt.block_on(update_record(
                    client, &db_name, table, filter, col_name, &new_val,
                )) {
                    Ok(n) => send_success(&mut stdout, id, json!(n)),
                    Err(e) => send_error(&mut stdout, id, -32014, &e),
                }
            }
            "delete_record" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let filter = match build_pk_filter(params) {
                    Ok(filter) => filter,
                    Err(e) => {
                        send_error(&mut stdout, id, -32015, &e);
                        continue;
                    }
                };
                match rt.block_on(delete_record(client, &db_name, table, filter)) {
                    Ok(n) => send_success(&mut stdout, id, json!(n)),
                    Err(e) => send_error(&mut stdout, id, -32015, &e),
                }
            }
            "get_schema_snapshot" => match rt.block_on(get_schema_snapshot(client, &db_name)) {
                Ok(v) => send_success(&mut stdout, id, v),
                Err(e) => send_error(&mut stdout, id, -32016, &e),
            },
            "get_all_columns_batch" => match rt.block_on(get_all_columns_batch(client, &db_name)) {
                Ok(v) => send_success(&mut stdout, id, v),
                Err(e) => send_error(&mut stdout, id, -32017, &e),
            },
            "get_all_foreign_keys_batch" => {
                send_success(&mut stdout, id, json!({}));
            }
            "get_create_table_sql" => {
                let table_name = params
                    .get("table_name")
                    .and_then(|t| t.as_str())
                    .unwrap_or("");
                send_success(
                    &mut stdout,
                    id,
                    json!([format!("db.createCollection(\"{}\")", table_name)]),
                );
            }
            "get_add_column_sql" => {
                send_success(
                    &mut stdout,
                    id,
                    json!(["// MongoDB is schemaless — fields are added automatically on insert"]),
                );
            }
            "get_alter_column_sql" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let old_name = params
                    .get("old_column")
                    .and_then(|c| c.get("name"))
                    .and_then(|n| n.as_str())
                    .unwrap_or("");
                let new_name = params
                    .get("new_column")
                    .and_then(|c| c.get("name"))
                    .and_then(|n| n.as_str())
                    .unwrap_or("");
                if old_name != new_name && !old_name.is_empty() {
                    send_success(
                        &mut stdout,
                        id,
                        json!([format!(
                            "db.{}.updateMany({{}}, {{\"$rename\": {{\"{}\" : \"{}\"}}}})",
                            table, old_name, new_name
                        )]),
                    );
                } else {
                    send_success(&mut stdout, id, json!(["// No rename needed in MongoDB"]));
                }
            }
            "get_create_index_sql" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let index_name = params
                    .get("index_name")
                    .and_then(|n| n.as_str())
                    .unwrap_or("");
                let columns: Vec<String> = params
                    .get("columns")
                    .and_then(|c| c.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let is_unique = params
                    .get("is_unique")
                    .and_then(|u| u.as_bool())
                    .unwrap_or(false);
                send_success(
                    &mut stdout,
                    id,
                    json!([create_index_command(table, index_name, &columns, is_unique)]),
                );
            }
            "get_create_foreign_key_sql" => {
                send_success(
                    &mut stdout,
                    id,
                    json!(["// MongoDB does not support foreign key constraints"]),
                );
            }
            "drop_index" => {
                let table = params.get("table").and_then(|t| t.as_str()).unwrap_or("");
                let index_name = params
                    .get("index_name")
                    .and_then(|n| n.as_str())
                    .unwrap_or("");
                match rt.block_on(drop_index(client, &db_name, table, index_name)) {
                    Ok(_) => send_success(&mut stdout, id, json!(null)),
                    Err(e) => send_error(&mut stdout, id, -32024, &e),
                }
            }
            "drop_foreign_key" => {
                send_error(
                    &mut stdout,
                    id,
                    -32601,
                    "MongoDB does not support foreign key constraints",
                );
            }
            "list_server_sessions" => {
                match rt.block_on(sessions::list_server_sessions(client, Some(&own_app_name))) {
                    Ok(v) => send_success(&mut stdout, id, v),
                    Err(e) => send_error(&mut stdout, id, -32025, &e),
                }
            }
            "cancel_server_session" => {
                let op_id = pending_op_id.expect("validated before connecting");
                match rt.block_on(sessions::kill_server_session(client, &op_id)) {
                    Ok(v) => send_success(&mut stdout, id, v),
                    Err(e) => send_error(&mut stdout, id, -32026, &e),
                }
            }
            _ => {
                // The host only sees the message, and falls back to its own
                // dialect-neutral implementation when it reads "method not
                // found" — so the standard wording has to be in the text.
                send_error(
                    &mut stdout,
                    id,
                    -32601,
                    &format!("Method not found: '{}' is not implemented", method),
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Connection management
// ---------------------------------------------------------------------------

fn build_uri(params: &JsonValue) -> Result<String, String> {
    let mut uri = build_base_uri(params)?;
    if let Some(database) = form_auth_source(params)? {
        if !uri_has_option(&uri, "authSource") {
            append_uri_options(
                &mut uri,
                &format!("authSource={}", encode_uri_component(database)),
            );
        }
    }
    apply_socks5_proxy(uri, params)
}

/// Adds `name=value` pairs, already encoded, to the options of a URI.
fn append_uri_options(uri: &mut String, options: &str) {
    match uri.find('?') {
        Some(_) if uri.ends_with('?') || uri.ends_with('&') => {}
        Some(_) => uri.push('&'),
        None => {
            let authority_start = uri.find("://").map(|index| index + 3).unwrap_or(0);
            if !uri[authority_start..].contains('/') {
                uri.push('/');
            }
            uri.push('?');
        }
    }
    uri.push_str(options);
}

/// URI options that configure the driver's own SOCKS5 proxy.
const URI_PROXY_OPTIONS: [&str; 4] = ["proxyHost", "proxyPort", "proxyUsername", "proxyPassword"];

/// Routes the driver through the SOCKS5 proxy the host opens over SSH
/// (`socks5_proxy_host` / `socks5_proxy_port`, plus
/// `socks5_proxy_username` / `socks5_proxy_password` when the listener
/// requires them), so every node the driver connects to, including the
/// nodes discovered through SRV, goes through the tunnel. Hostnames are
/// passed to the proxy unresolved, so the SSH server resolves them. SRV and
/// TXT lookups for `mongodb+srv://` still use the local resolver.
///
/// A URI that already configures a proxy is rejected: honouring it would
/// silently bypass the SSH tunnel the connection has enabled.
fn apply_socks5_proxy(mut uri: String, params: &JsonValue) -> Result<String, String> {
    let Some(host) = get_string_param(params, "socks5_proxy_host")? else {
        return Ok(uri);
    };
    let port = match params.get("socks5_proxy_port") {
        Some(JsonValue::Number(port)) => port
            .as_u64()
            .filter(|port| (1..=65535).contains(port))
            .ok_or("Parameter 'socks5_proxy_port' must be a port number")?,
        _ => {
            return Err(
                "Parameter 'socks5_proxy_port' is required with 'socks5_proxy_host'".to_string(),
            )
        }
    };
    let credentials = match (
        get_string_param(params, "socks5_proxy_username")?,
        get_string_param(params, "socks5_proxy_password")?,
    ) {
        (Some(username), Some(password)) => Some((username, password)),
        (None, None) => None,
        _ => {
            return Err(
                "Parameters 'socks5_proxy_username' and 'socks5_proxy_password' \
                 must be provided together"
                    .to_string(),
            )
        }
    };
    if let Some(option) = URI_PROXY_OPTIONS
        .into_iter()
        .find(|option| uri_has_option(&uri, option))
    {
        return Err(format!(
            "The connection URI sets '{option}', but SSH is enabled for this connection \
             and Tabularis routes it through the SSH tunnel's SOCKS5 proxy. Remove the \
             proxy options from the URI or disable SSH."
        ));
    }

    append_uri_options(
        &mut uri,
        &format!(
            "proxyHost={}&proxyPort={}",
            encode_uri_component(host),
            port
        ),
    );
    if let Some((username, password)) = credentials {
        uri.push_str(&format!(
            "&proxyUsername={}&proxyPassword={}",
            encode_uri_component(username),
            encode_uri_component(password)
        ));
    }
    Ok(uri)
}

fn uri_has_option(uri: &str, name: &str) -> bool {
    uri.split_once('?').is_some_and(|(_, query)| {
        query.split('&').any(|option| {
            option
                .split('=')
                .next()
                .unwrap_or("")
                .eq_ignore_ascii_case(name)
        })
    })
}

fn build_base_uri(params: &JsonValue) -> Result<String, String> {
    const URI_KEYS: [&str; 7] = [
        "connection_string",
        "connectionString",
        "connection_uri",
        "connectionUri",
        "uri",
        "url",
        "dsn",
    ];

    for key in URI_KEYS {
        if let Some(uri) = get_string_param(params, key)? {
            validate_mongo_scheme(uri)?;
            return Ok(uri.to_string());
        }
    }

    let host = get_string_param(params, "host")?.unwrap_or("localhost");
    let port = params.get("port").and_then(|p| p.as_u64()).unwrap_or(27017);
    let database = get_database_param(params)?.unwrap_or_else(|| "admin".to_string());
    let username = get_string_param(params, "username")?.unwrap_or("");
    let password = get_string_param(params, "password")?.unwrap_or("");

    let mut uri = if !username.is_empty() {
        format!(
            "mongodb://{}:{}@{}:{}/{}",
            encode_uri_component(username),
            encode_uri_component(password),
            host,
            port,
            database
        )
    } else {
        format!("mongodb://{}:{}/{}", host, port, database)
    };

    append_query_options(&mut uri, params)?;
    Ok(uri)
}

/// The host stores `database` as a string for single-database drivers and as
/// an array of selected names for multi-database ones. Accept both; for an
/// array the first entry is the initial database, and an empty array means
/// none was chosen yet.
fn get_database_param(params: &JsonValue) -> Result<Option<String>, String> {
    match params.get("database") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) if value.trim().is_empty() => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value.clone())),
        Some(JsonValue::Array(values)) => match values.first() {
            None => Ok(None),
            Some(JsonValue::String(value)) if value.trim().is_empty() => Ok(None),
            Some(JsonValue::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err("Parameter 'database' must contain strings".to_string()),
        },
        Some(_) => Err("Parameter 'database' must be a string or an array of strings".to_string()),
    }
}

fn get_string_param<'a>(params: &'a JsonValue, key: &str) -> Result<Option<&'a str>, String> {
    match params.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) if value.trim().is_empty() => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value)),
        Some(_) => Err(format!("Parameter '{key}' must be a string")),
    }
}

fn resolve_database_name(explicit_database: Option<&str>, uri_database: Option<&str>) -> String {
    explicit_database
        .or(uri_database.filter(|database| !database.is_empty()))
        .unwrap_or("admin")
        .to_string()
}

fn validate_mongo_scheme(uri: &str) -> Result<(), String> {
    if uri.starts_with("mongodb://") || uri.starts_with("mongodb+srv://") {
        Ok(())
    } else {
        Err("Unsupported MongoDB URI scheme; expected mongodb:// or mongodb+srv://".to_string())
    }
}

fn get_bool_param(params: &JsonValue, key: &str) -> Result<Option<bool>, String> {
    match params.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Bool(value)) => Ok(Some(*value)),
        Some(JsonValue::String(value)) if value.trim().is_empty() => Ok(None),
        Some(JsonValue::String(value)) if value.eq_ignore_ascii_case("true") => Ok(Some(true)),
        Some(JsonValue::String(value)) if value.eq_ignore_ascii_case("false") => Ok(Some(false)),
        Some(_) => Err(format!("Parameter '{key}' must be a boolean")),
    }
}

/// The "Authentication database" of the connection form. The form only shows it
/// for plain MongoDB, so a value left from there does not apply to DocumentDB.
fn form_auth_source(params: &JsonValue) -> Result<Option<&str>, String> {
    if documentdb::extra(params, "connection_profile")? == Some("documentdb") {
        return Ok(None);
    }
    documentdb::extra(params, "auth_source")
}

fn append_query_options(uri: &mut String, params: &JsonValue) -> Result<(), String> {
    let mut options = Vec::new();
    let mut names = HashSet::new();

    for key in ["tls", "ssl"] {
        if let Some(value) = get_bool_param(params, key)? {
            push_query_option(&mut options, &mut names, key, value.to_string())?;
        }
    }

    for key in ["authSource", "replicaSet"] {
        if let Some(value) = get_string_param(params, key)? {
            push_query_option(&mut options, &mut names, key, value.to_string())?;
        }
    }

    if let Some(value) = get_bool_param(params, "retryWrites")? {
        push_query_option(&mut options, &mut names, "retryWrites", value.to_string())?;
    }

    if let Some(value) = get_write_concern(params)? {
        push_query_option(&mut options, &mut names, "w", value)?;
    }

    if let Some(value) = get_string_param(params, "appName")? {
        push_query_option(&mut options, &mut names, "appName", value.to_string())?;
    }

    if let Some(value) = get_bool_param(params, "directConnection")? {
        push_query_option(
            &mut options,
            &mut names,
            "directConnection",
            value.to_string(),
        )?;
    }

    append_extra_options(params, &mut options, &mut names)?;

    if !options.is_empty() {
        uri.push('?');
        uri.push_str(
            &options
                .into_iter()
                .map(|(key, value)| {
                    format!(
                        "{}={}",
                        encode_uri_component(&key),
                        encode_uri_component(&value)
                    )
                })
                .collect::<Vec<_>>()
                .join("&"),
        );
    }

    Ok(())
}

fn get_write_concern(params: &JsonValue) -> Result<Option<String>, String> {
    match params.get("w") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) if value.trim().is_empty() => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value.clone())),
        Some(JsonValue::Number(value)) => Ok(Some(value.to_string())),
        Some(_) => Err("Parameter 'w' must be a string or number".to_string()),
    }
}

fn append_extra_options(
    params: &JsonValue,
    options: &mut Vec<(String, String)>,
    names: &mut HashSet<String>,
) -> Result<(), String> {
    let Some(extra_options) = params.get("extra_options") else {
        return Ok(());
    };

    match extra_options {
        JsonValue::Null => Ok(()),
        JsonValue::Object(values) => {
            let mut entries: Vec<_> = values.iter().collect();
            entries.sort_by(|(left, _), (right, _)| left.cmp(right));

            for (key, value) in entries {
                let value = query_scalar_to_string(value, key)?;
                push_query_option(options, names, key, value)?;
            }
            Ok(())
        }
        JsonValue::String(value) => append_extra_options_string(value, options, names),
        _ => Err("Parameter 'extra_options' must be an object or query string".to_string()),
    }
}

fn append_extra_options_string(
    value: &str,
    options: &mut Vec<(String, String)>,
    names: &mut HashSet<String>,
) -> Result<(), String> {
    let query = value.trim().strip_prefix('?').unwrap_or(value.trim());
    if query.is_empty() {
        return Ok(());
    }

    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return Err("Parameter 'extra_options' must contain key=value query pairs".to_string());
        };
        if key.is_empty()
            || value.is_empty()
            || key.chars().any(char::is_whitespace)
            || value.chars().any(char::is_whitespace)
            || key.contains(['?', '#'])
            || value.contains(['?', '#'])
        {
            return Err("Parameter 'extra_options' contains an invalid query pair".to_string());
        }
        push_query_option(options, names, key, value.to_string())?;
    }

    Ok(())
}

fn query_scalar_to_string(value: &JsonValue, key: &str) -> Result<String, String> {
    match value {
        JsonValue::String(value) if !value.is_empty() => Ok(value.clone()),
        JsonValue::Bool(value) => Ok(value.to_string()),
        JsonValue::Number(value) => Ok(value.to_string()),
        _ => Err(format!(
            "Extra option '{key}' must have a non-empty scalar value"
        )),
    }
}

fn push_query_option(
    options: &mut Vec<(String, String)>,
    names: &mut HashSet<String>,
    key: &str,
    value: String,
) -> Result<(), String> {
    if key.is_empty() {
        return Err("MongoDB query option names cannot be empty".to_string());
    }
    if !names.insert(key.to_string()) {
        return Err(format!(
            "MongoDB query option '{key}' was provided more than once"
        ));
    }
    options.push((key.to_string(), value));
    Ok(())
}

fn encode_uri_component(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());

    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push(HEX[(byte >> 4) as usize] as char);
            encoded.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }

    encoded
}

fn mask_mongo_uri(value: &str) -> String {
    const SCHEMES: [&str; 2] = ["mongodb+srv://", "mongodb://"];
    let mut masked = String::with_capacity(value.len());
    let mut cursor = 0;

    loop {
        let next_scheme = SCHEMES
            .iter()
            .filter_map(|scheme| value[cursor..].find(scheme).map(|index| (index, *scheme)))
            .min_by_key(|(index, _)| *index);

        let Some((scheme_index, scheme)) = next_scheme else {
            masked.push_str(&value[cursor..]);
            break;
        };

        let uri_start = cursor + scheme_index;
        let uri_body_start = uri_start + scheme.len();
        masked.push_str(&value[cursor..uri_start]);
        masked.push_str(scheme);
        masked.push_str("<redacted>");

        let opening_quote = value[..uri_start]
            .chars()
            .next_back()
            .filter(|character| matches!(character, '"' | '\''));
        let token_end = match opening_quote {
            Some(quote) => value[uri_body_start..]
                .find(quote)
                .map(|index| uri_body_start + index)
                .unwrap_or(value.len()),
            None => value[uri_body_start..]
                .find(|character: char| {
                    character.is_whitespace() || matches!(character, '"' | '\'')
                })
                .map(|index| uri_body_start + index)
                .unwrap_or(value.len()),
        };
        cursor = token_end;
    }

    masked
}

fn safe_mongo_error(error: impl std::fmt::Display) -> String {
    mask_mongo_uri(&error.to_string())
}

/// What makes two requests share a client: the URI and, for a DocumentDB
/// connection, its profile.
type ClientKey = (String, Option<documentdb::Profile>);

fn get_or_create_client<'a>(
    rt: &tokio::runtime::Runtime,
    clients: &'a mut HashMap<ClientKey, Client>,
    uri: &str,
    own_app_name: &str,
    documentdb: &Option<documentdb::Profile>,
) -> Result<&'a Client, String> {
    let key = (uri.to_string(), documentdb.clone());
    if !clients.contains_key(&key) {
        let mut options = rt
            .block_on(async { ClientOptions::parse(uri).await })
            .map_err(|error| {
                format!(
                    "Failed to parse MongoDB connection options: {}",
                    safe_mongo_error(error)
                )
            })?;
        if options.app_name.is_none() {
            options.app_name = Some(own_app_name.to_string());
        }
        let client = rt
            .block_on(async {
                match documentdb {
                    Some(profile) => documentdb::connect(options, profile).await,
                    None => Client::with_options(options).map_err(safe_mongo_error),
                }
            })
            .map_err(|error| format!("Failed to create MongoDB client: {error}"))?;
        clients.insert(key.clone(), client);
    }
    Ok(clients.get(&key).unwrap())
}

// ---------------------------------------------------------------------------
// JSON-RPC helpers
// ---------------------------------------------------------------------------

fn send_success(stdout: &mut io::Stdout, id: JsonValue, result: JsonValue) {
    let response = json!({
        "jsonrpc": "2.0",
        "result": result,
        "id": id
    });
    let mut res_str = serde_json::to_string(&response).unwrap();
    res_str.push('\n');
    stdout.write_all(res_str.as_bytes()).unwrap();
    stdout.flush().unwrap();
}

fn send_error(stdout: &mut io::Stdout, id: JsonValue, code: i32, message: &str) {
    let response = json!({
        "jsonrpc": "2.0",
        "error": {
            "code": code,
            "message": message
        },
        "id": id
    });
    let mut res_str = serde_json::to_string(&response).unwrap();
    res_str.push('\n');
    stdout.write_all(res_str.as_bytes()).unwrap();
    stdout.flush().unwrap();
}

// ---------------------------------------------------------------------------
// Schema discovery
// ---------------------------------------------------------------------------

async fn test_connection(client: &Client, db_name: &str) -> Result<JsonValue, String> {
    let db = client.database(db_name);
    db.run_command(doc! { "ping": 1 })
        .await
        .map(|_| json!({ "success": true }))
        .map_err(safe_mongo_error)
}

async fn get_databases(client: &Client, db_name: &str) -> JsonValue {
    match client.list_database_names().await {
        Ok(names) => json!(names),
        Err(_) => json!([db_name]),
    }
}

async fn get_collections(client: &Client, db_name: &str) -> Result<JsonValue, String> {
    let db = client.database(db_name);
    let names = db.list_collection_names().await.map_err(safe_mongo_error)?;
    let result: Vec<JsonValue> = names
        .iter()
        .map(|name| json!({ "name": name, "schema": db_name, "comment": null }))
        .collect();
    Ok(json!(result))
}

/// Infers the schema of a collection by sampling up to 100 documents.
/// Returns columns with `_id` first, then other fields sorted alphabetically.
async fn get_columns(
    client: &Client,
    db_name: &str,
    collection_name: &str,
) -> Result<JsonValue, String> {
    let db = client.database(db_name);
    let collection: mongodb::Collection<Document> = db.collection(collection_name);

    let options = FindOptions::builder().limit(SAMPLE_SIZE).build();
    let mut cursor = collection
        .find(doc! {})
        .with_options(options)
        .await
        .map_err(safe_mongo_error)?;

    // field name → list of observed BSON type names
    let mut field_types: HashMap<String, Vec<&'static str>> = HashMap::new();
    // field name → number of documents containing it
    let mut field_seen: HashMap<String, usize> = HashMap::new();
    let mut total_docs = 0usize;

    while let Some(result) = cursor.next().await {
        let doc: Document = result.map_err(safe_mongo_error)?;
        total_docs += 1;
        for (key, value) in &doc {
            *field_seen.entry(key.clone()).or_insert(0) += 1;
            field_types
                .entry(key.clone())
                .or_default()
                .push(bson_type_name(value));
        }
    }

    let mut columns: Vec<JsonValue> = Vec::new();

    // _id is always primary key
    let id_type = field_types
        .get("_id")
        .and_then(|types| types.first().copied())
        .unwrap_or("ObjectId");
    columns.push(json!({
        "name": "_id",
        "data_type": id_type,
        "is_pk": true,
        "is_nullable": false,
        "is_auto_increment": true,
        "default_value": null,
    }));

    // Collect remaining fields, sorted alphabetically
    let mut other_fields: Vec<(String, &'static str, bool)> = field_types
        .iter()
        .filter(|(k, _)| k.as_str() != "_id")
        .map(|(name, types)| {
            // Pick the most frequent type
            let mut counts: HashMap<&str, usize> = HashMap::new();
            for t in types {
                *counts.entry(t).or_insert(0) += 1;
            }
            let dominant = counts
                .into_iter()
                .max_by_key(|(_, c)| *c)
                .map(|(t, _)| t)
                .unwrap_or("Mixed");
            let seen_count = *field_seen.get(name.as_str()).unwrap_or(&0);
            let is_nullable = seen_count < total_docs;
            (name.clone(), dominant, is_nullable)
        })
        .collect();

    other_fields.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, type_name, is_nullable) in other_fields {
        columns.push(json!({
            "name": name,
            "data_type": type_name,
            "is_pk": false,
            "is_nullable": is_nullable,
            "is_auto_increment": false,
            "default_value": null,
        }));
    }

    Ok(json!(columns))
}

/// Lists indexes for a collection using the raw `listIndexes` command.
async fn get_indexes(
    client: &Client,
    db_name: &str,
    collection_name: &str,
) -> Result<JsonValue, String> {
    let db = client.database(db_name);

    let cmd_result = db
        .run_command(doc! { "listIndexes": collection_name })
        .await
        .map_err(safe_mongo_error)?;

    let cursor_doc = cmd_result
        .get_document("cursor")
        .map_err(|_| "No cursor in listIndexes response".to_string())?;
    let first_batch = cursor_doc
        .get_array("firstBatch")
        .map_err(|_| "No firstBatch in listIndexes response".to_string())?;

    let mut indexes: Vec<JsonValue> = Vec::new();
    for item in first_batch {
        if let Bson::Document(idx_doc) = item {
            let name = idx_doc
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let key_doc = idx_doc.get_document("key").ok();
            let is_unique = idx_doc
                .get("unique")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let is_primary = name == "_id_";
            let columns: Vec<String> = key_doc
                .map(|kd| kd.keys().cloned().collect())
                .unwrap_or_default();

            indexes.push(json!({
                "name": name,
                "columns": columns,
                "is_unique": is_unique,
                "is_primary": is_primary,
            }));
        }
    }
    Ok(json!(indexes))
}

// ---------------------------------------------------------------------------
// Query execution
// ---------------------------------------------------------------------------

/// Holds a parsed `db.collection.operation(args)` query.
#[derive(Debug)]
struct ParsedShellQuery {
    collection: String,
    operation: String,
    args: Vec<String>,
    cursor: CursorModifiers,
}

/// What the cursor methods chained after a `find(...)` ask for.
#[derive(Debug, Default, PartialEq)]
struct CursorModifiers {
    sort: Option<Document>,
    skip: Option<u64>,
    limit: Option<u64>,
}

/// Reads `db.collection.operation(args)`, `Ok(None)` when the text has another
/// shape. Anything after the call that would not run is an error: ignoring it
/// would answer a different question than the one the user asked.
fn parse_shell_query(query: &str) -> Result<Option<ParsedShellQuery>, String> {
    let Some((mut parsed, rest)) = parse_shell_call(query)? else {
        return Ok(None);
    };
    parsed.cursor = parse_cursor_modifiers(&parsed.operation, rest)?;
    check_arguments(&parsed.operation, &parsed.args)?;
    Ok(Some(parsed))
}

/// Splits the first call of the query from the text that follows it.
fn parse_shell_call(query: &str) -> Result<Option<(ParsedShellQuery, &str)>, String> {
    let q = query.trim().trim_end_matches(';');

    let Some((collection, after_coll)) =
        q.strip_prefix("db.").and_then(|rest| rest.split_once('.'))
    else {
        return Ok(None);
    };
    let Some((operation, after_paren)) = after_coll.split_once('(') else {
        return Ok(None);
    };
    let operation = operation.trim().to_string();
    let (args, rest) =
        split_call_args(after_paren).ok_or_else(|| format!("Missing ')' after '{operation}('"))?;

    let parsed = ParsedShellQuery {
        collection: collection.trim().to_string(),
        operation,
        args: split_top_level_args(args),
        cursor: CursorModifiers::default(),
    };
    Ok(Some((parsed, rest)))
}

/// Reads the methods chained after the call: `.sort()`, `.skip()` and
/// `.limit()` on a `find`, plus `.toArray()` and `.pretty()`, which change
/// nothing here because results are always returned as rows.
fn parse_cursor_modifiers(operation: &str, text: &str) -> Result<CursorModifiers, String> {
    let mut cursor = CursorModifiers::default();
    let mut rest = skip_blanks_and_comments(text);

    while let Some(chained) = rest.strip_prefix('.') {
        let (method, after_paren) = chained
            .split_once('(')
            .ok_or_else(|| format!("Expected a method call at '{}'", excerpt(rest)))?;
        let method = method.trim();
        let (args, after_call) = split_call_args(after_paren)
            .ok_or_else(|| format!("Missing ')' after '.{method}('"))?;
        let args = split_top_level_args(args);

        match (operation, method) {
            ("find", "sort") => cursor.sort = Some(sort_argument(&args)?),
            ("find", "skip") => cursor.skip = Some(count_argument(method, &args)?),
            // As in the shell, `limit(0)` is the same as no limit.
            ("find", "limit") => {
                cursor.limit = Some(count_argument(method, &args)?).filter(|limit| *limit > 0)
            }
            ("find" | "aggregate", "toArray" | "pretty") if args.is_empty() => {}
            ("find" | "aggregate", "toArray" | "pretty") => {
                return Err(format!("'.{method}()' takes no arguments"));
            }
            ("find", _) => {
                return Err(format!(
                    "Unsupported cursor method '.{method}()'. Supported after find: \
                     sort, skip, limit, toArray, pretty"
                ));
            }
            ("aggregate", _) => {
                return Err(format!(
                    "Unsupported cursor method '.{method}()' after aggregate. \
                     Use pipeline stages such as $sort, $skip and $limit"
                ));
            }
            _ => {
                return Err(format!(
                    "'.{method}()' cannot follow '{operation}()'. Nothing was run"
                ));
            }
        }
        rest = skip_blanks_and_comments(after_call);
    }

    while let Some(after) = rest.strip_prefix(';') {
        rest = skip_blanks_and_comments(after);
    }
    if rest.is_empty() {
        Ok(cursor)
    } else {
        Err(format!(
            "Unexpected text after the statement: '{}'. Run one statement at a time",
            excerpt(rest)
        ))
    }
}

fn sort_argument(args: &[String]) -> Result<Document, String> {
    match args {
        [sort] => parse_filter_str(sort).map_err(|e| format!("Invalid '.sort()' argument: {e}")),
        _ => Err("'.sort()' takes one document, e.g. .sort({\"name\": 1})".to_string()),
    }
}

fn count_argument(method: &str, args: &[String]) -> Result<u64, String> {
    match args {
        [count] => count.parse().ok(),
        _ => None,
    }
    .ok_or_else(|| format!("'.{method}()' takes one non-negative integer"))
}

/// Skips whitespace and `//` comments.
fn skip_blanks_and_comments(text: &str) -> &str {
    let mut rest = text.trim_start();
    while rest.starts_with("//") {
        rest = rest
            .split_once('\n')
            .map_or("", |(_, after)| after.trim_start());
    }
    rest
}

/// The start of `text`, short enough for an error message.
fn excerpt(text: &str) -> String {
    text.chars().take(40).collect()
}

/// The part of a cursor one result page reads.
#[derive(Debug, PartialEq)]
struct FindWindow {
    skip: u64,
    /// Documents to request, `None` for all of them.
    fetch: Option<u64>,
}

/// Applies the page the host asks for inside the window the query itself
/// selects. A page requests one document more than it shows, which tells
/// whether another page follows.
fn find_window(page_size: Option<u32>, page: u32, cursor: &CursorModifiers) -> FindWindow {
    let pages_before = u64::from(page.max(1)) - 1;
    let offset = page_size.map_or(0, |size| pages_before * u64::from(size));
    let page_fetch = page_size.map(|size| u64::from(size) + 1);
    let remaining = cursor.limit.map(|limit| limit.saturating_sub(offset));

    FindWindow {
        skip: cursor.skip.unwrap_or(0).saturating_add(offset),
        fetch: match (page_fetch, remaining) {
            (Some(page), Some(remaining)) => Some(page.min(remaining)),
            (page, remaining) => page.or(remaining),
        },
    }
}

/// Parses a JSON object string into a BSON Document.
fn parse_filter_str(s: &str) -> Result<Document, String> {
    let s = s.trim();
    if s.is_empty() || s == "{}" {
        return Ok(doc! {});
    }
    let json_val = query_text::parse_relaxed(s).map_err(|e| format!("Invalid filter: {}", e))?;
    match query_value_to_bson(&json_val)? {
        Bson::Document(doc) => Ok(doc),
        _ => Err("Filter must be a query document, e.g. { status: 'active' }".to_string()),
    }
}

/// Parses a JSON array string into a BSON aggregation pipeline.
fn parse_pipeline_str(s: &str) -> Result<Vec<Document>, String> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(vec![]);
    }
    let json_val = query_text::parse_relaxed(s).map_err(|e| format!("Invalid pipeline: {}", e))?;
    match json_val {
        JsonValue::Array(arr) => arr
            .iter()
            .map(|item| match query_value_to_bson(item)? {
                Bson::Document(doc) => Ok(doc),
                _ => Err("Pipeline stage must be a JSON object".to_string()),
            })
            .collect(),
        _ => Err("Pipeline must be a JSON array".to_string()),
    }
}

fn parse_arg_as_doc(arg: Option<&String>) -> Result<Document, String> {
    match arg {
        None => Ok(doc! {}),
        Some(s) => {
            let s = s.trim();
            if s.is_empty() {
                Ok(doc! {})
            } else {
                parse_filter_str(s)
            }
        }
    }
}

fn parse_projection(arg: Option<&String>) -> Result<Option<Document>, String> {
    let projection = parse_arg_as_doc(arg)?;
    Ok(Some(projection).filter(|projection| !projection.is_empty()))
}

fn parse_arg_as_pipeline(arg: Option<&String>) -> Result<Vec<Document>, String> {
    match arg {
        None => Ok(vec![]),
        Some(s) => {
            let s = s.trim();
            if s.is_empty() {
                Ok(vec![])
            } else {
                parse_pipeline_str(s)
            }
        }
    }
}

/// Tries to extract a collection name from a SQL-like `SELECT ... FROM collection` query.
fn parse_sql_from_clause(query: &str) -> Option<String> {
    let upper = query.trim().to_uppercase();
    let from_pos = upper.find(" FROM ")?;
    let rest = query[from_pos + 6..].trim();
    let name: &str = rest.split_whitespace().next()?;
    // The host quotes identifiers (`SELECT * FROM "plans"`); the quotes are
    // not part of the collection name.
    let name = name.trim_matches(|c| c == '"' || c == '`' || c == '\'');
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Tries to extract a collection name from `db.createCollection("name")`,
/// which is what the host runs when a table is created.
fn parse_create_collection(query: &str) -> Option<String> {
    let rest = query.trim().trim_end_matches(';').strip_prefix("db.")?;
    let args = rest
        .strip_prefix("createCollection")?
        .trim()
        .strip_prefix('(')?;
    let name = split_call_args(args)
        .map_or(args, |(name, _)| name)
        .trim()
        .trim_matches(|c| c == '"' || c == '\'');
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Tries to extract a collection name from a SQL-like `DROP TABLE collection`
/// statement, which is what the explorer sidebar sends to delete a collection.
fn parse_sql_drop_table(query: &str) -> Option<String> {
    let q = query.trim().trim_end_matches(';');
    let (head, rest) = q.split_at_checked(10)?;
    if !head.eq_ignore_ascii_case("DROP TABLE") {
        return None;
    }
    let name = rest.split_whitespace().next()?;
    let name = name.trim_matches(|c| c == '"' || c == '`' || c == '\'');
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Renders the shell command that creates an index, keeping the name and the
/// uniqueness the user chose. Options are emitted as strict JSON so the same
/// plugin can parse the statement back when the host executes it.
fn create_index_command(
    table: &str,
    index_name: &str,
    columns: &[String],
    is_unique: bool,
) -> String {
    let keys = columns
        .iter()
        .map(|c| format!("\"{}\": 1", c))
        .collect::<Vec<_>>()
        .join(", ");

    let mut options: Vec<String> = Vec::new();
    if !index_name.is_empty() {
        options.push(format!("\"name\": \"{}\"", index_name));
    }
    if is_unique {
        options.push("\"unique\": true".to_string());
    }

    if options.is_empty() {
        format!("db.{}.createIndex({{{}}})", table, keys)
    } else {
        format!(
            "db.{}.createIndex({{{}}}, {{{}}})",
            table,
            keys,
            options.join(", ")
        )
    }
}

/// Picks one representative value per field from a sample of documents, using
/// the type that appears most often. Write paths use it to keep the type a
/// field already has when the data grid sends the value as text.
fn field_type_samples(docs: &[Document]) -> Document {
    // field → type name → (occurrences, first value seen with that type)
    let mut seen: HashMap<&str, HashMap<&'static str, (usize, Bson)>> = HashMap::new();

    for doc in docs {
        for (key, value) in doc {
            let entry = seen
                .entry(key.as_str())
                .or_default()
                .entry(bson_type_name(value))
                .or_insert_with(|| (0, value.clone()));
            entry.0 += 1;
        }
    }

    seen.into_iter()
        .filter_map(|(key, types)| {
            types
                .into_values()
                .max_by_key(|(count, _)| *count)
                .map(|(_, sample)| (key.to_string(), sample))
        })
        .collect()
}

/// Reads a sample of the collection to learn the BSON type of each field.
async fn sample_collection_types(
    collection: &mongodb::Collection<Document>,
) -> Result<Document, String> {
    let options = FindOptions::builder().limit(SAMPLE_SIZE).build();
    let mut cursor = collection
        .find(doc! {})
        .with_options(options)
        .await
        .map_err(safe_mongo_error)?;

    let mut docs: Vec<Document> = Vec::new();
    while let Some(result) = cursor.next().await {
        docs.push(result.map_err(safe_mongo_error)?);
    }

    Ok(field_type_samples(&docs))
}

/// Drops `//` comment lines so a statement made only of comments reads as empty.
fn strip_comment_lines(query: &str) -> String {
    query
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Builds the response for a statement that writes instead of returning rows.
fn write_result(affected: u64) -> JsonValue {
    json!({
        "columns": [],
        "rows": [],
        "affected_rows": affected,
        "truncated": false,
        "has_more": false,
        "pagination": null,
    })
}

/// A query as the driver understands it. Execution and classification both
/// start from this value, so they can never read the same text differently.
#[derive(Debug)]
enum Statement {
    /// Only comments. Schema changes MongoDB does not need (adding a field,
    /// keeping a name) are reported by this driver as a comment, so there is
    /// nothing to run.
    Empty,
    CreateCollection(String),
    DropCollection(String),
    Shell(ParsedShellQuery),
    /// SQL-like text naming a collection, run as `find({})` on it.
    Browse {
        collection: String,
        /// The text is one `SELECT`, not another statement with a `FROM`.
        is_select: bool,
    },
}

fn parse_statement(query: &str) -> Result<Statement, String> {
    let q = strip_comment_lines(query);
    let q = q.trim();

    if q.is_empty() {
        return Ok(Statement::Empty);
    }
    if let Some(collection) = parse_create_collection(q) {
        return Ok(Statement::CreateCollection(collection));
    }
    if let Some(collection) = parse_sql_drop_table(q) {
        return Ok(Statement::DropCollection(collection));
    }
    if let Some(parsed) = parse_shell_query(q)? {
        return Ok(Statement::Shell(parsed));
    }
    if let Some(collection) = parse_sql_from_clause(q) {
        let is_select = q
            .split_whitespace()
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("select"))
            && !q.trim_end_matches(';').contains(';');
        return Ok(Statement::Browse {
            collection,
            is_select,
        });
    }

    Err(
        "Invalid query format. Use MongoDB shell syntax:\n  db.collection.find({})\n  db.collection.aggregate([...])"
            .to_string(),
    )
}

async fn execute_query(
    client: &Client,
    db_name: &str,
    query: &str,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    run_statement(client, db_name, parse_statement(query)?, limit, page).await
}

/// Runs a query only if it is a read.
///
/// MongoDB has no read-only session to delegate this to, so the guarantee is
/// that the statement checked here is the very value that runs, and that a read
/// can only reach the driver's `find`, `count` and `aggregate` calls, the last
/// one with stages from [`READ_STAGES`].
async fn execute_read_only_query(
    client: &Client,
    db_name: &str,
    query: &str,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    let statement = parse_read_only_statement(query)?;
    run_statement(client, db_name, statement, limit, page).await
}

async fn run_statement(
    client: &Client,
    db_name: &str,
    statement: Statement,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    match statement {
        Statement::Empty => Ok(write_result(0)),
        Statement::CreateCollection(name) => {
            client
                .database(db_name)
                .create_collection(&name)
                .await
                .map_err(safe_mongo_error)?;
            Ok(write_result(0))
        }
        Statement::DropCollection(name) => {
            let collection: mongodb::Collection<Document> =
                client.database(db_name).collection(&name);
            collection.drop().await.map_err(safe_mongo_error)?;
            Ok(write_result(0))
        }
        Statement::Shell(parsed) => {
            dispatch_shell_query(client, db_name, parsed, limit, page).await
        }
        Statement::Browse { collection, .. } => {
            execute_find(
                client.database(db_name).collection(&collection),
                doc! {},
                None,
                &CursorModifiers::default(),
                limit,
                page,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// Query classification
// ---------------------------------------------------------------------------

/// Aggregation stages that only read. A stage missing here is not trusted, so
/// one added by a future server asks for approval until it is reviewed.
const READ_STAGES: [&str; 32] = [
    "$addFields",
    "$bucket",
    "$bucketAuto",
    "$collStats",
    "$count",
    "$densify",
    "$documents",
    "$facet",
    "$fill",
    "$geoNear",
    "$graphLookup",
    "$group",
    "$indexStats",
    "$limit",
    "$lookup",
    "$match",
    "$project",
    "$redact",
    "$replaceRoot",
    "$replaceWith",
    "$sample",
    "$search",
    "$searchMeta",
    "$set",
    "$setWindowFields",
    "$skip",
    "$sort",
    "$sortByCount",
    "$unionWith",
    "$unset",
    "$unwind",
    "$vectorSearch",
];

/// Operators that run JavaScript on the server.
const JAVASCRIPT_OPERATORS: [&str; 3] = ["$where", "$function", "$accumulator"];

/// The kind of `query` for the host's read-only policies: `select`, `write`,
/// `ddl`, or `unknown` for anything not known to be safe.
fn classify_query(query: &str) -> &'static str {
    parse_statement(query).map_or("unknown", |statement| statement_kind(&statement))
}

fn parse_read_only_statement(query: &str) -> Result<Statement, String> {
    let statement = parse_statement(query)?;
    match statement_kind(&statement) {
        "select" => Ok(statement),
        kind => Err(format!(
            "Refused by the read-only execution: this statement is not a known read \
             (classified as '{kind}'). Nothing was run"
        )),
    }
}

fn statement_kind(statement: &Statement) -> &'static str {
    match statement {
        Statement::CreateCollection(_) | Statement::DropCollection(_) => "ddl",
        Statement::Shell(parsed) => shell_query_kind(parsed),
        Statement::Browse {
            is_select: true, ..
        } => "select",
        Statement::Browse { .. } | Statement::Empty => "unknown",
    }
}

fn shell_query_kind(parsed: &ParsedShellQuery) -> &'static str {
    let args = &parsed.args;
    // Arguments go through the parsers the execution uses.
    let is_read = match parsed.operation.as_str() {
        "find" | "findOne" => {
            is_read_document(args.first())
                && is_read_document(args.get(1))
                && !parsed.cursor.sort.as_ref().is_some_and(runs_javascript)
        }
        "count" | "countDocuments" => is_read_document(args.first()),
        "estimatedDocumentCount" => true,
        "aggregate" => match parse_arg_as_pipeline(args.first()) {
            Ok(pipeline) if pipeline.iter().any(is_writing_stage) => return "write",
            Ok(pipeline) => is_read_pipeline(&pipeline),
            Err(_) => false,
        },
        "insertOne" | "insertMany" | "updateOne" | "updateMany" | "replaceOne" | "deleteOne"
        | "deleteMany" => return "write",
        "createIndex" | "dropIndex" | "drop" => return "ddl",
        _ => false,
    };
    if is_read {
        "select"
    } else {
        "unknown"
    }
}

fn is_read_document(arg: Option<&String>) -> bool {
    parse_arg_as_doc(arg).is_ok_and(|document| !runs_javascript(&document))
}

fn is_writing_stage(stage: &Document) -> bool {
    matches!(
        stage.keys().next().map(String::as_str),
        Some("$out" | "$merge")
    ) && stage.len() == 1
}

fn is_read_pipeline(pipeline: &[Document]) -> bool {
    pipeline.iter().all(is_read_stage)
}

fn is_read_stage(stage: &Document) -> bool {
    let mut fields = stage.iter();
    let (Some((name, body)), None) = (fields.next(), fields.next()) else {
        return false;
    };
    if !READ_STAGES.contains(&name.as_str()) || runs_javascript(stage) {
        return false;
    }
    // Stages that carry pipelines of their own.
    match (name.as_str(), body) {
        ("$facet", Bson::Document(facets)) => facets.values().all(is_read_pipeline_value),
        ("$facet", _) => false,
        ("$lookup" | "$unionWith", Bson::Document(body)) => {
            body.get("pipeline").is_none_or(is_read_pipeline_value)
        }
        _ => true,
    }
}

fn is_read_pipeline_value(value: &Bson) -> bool {
    value.as_array().is_some_and(|stages| {
        stages
            .iter()
            .all(|stage| stage.as_document().is_some_and(is_read_stage))
    })
}

fn runs_javascript(document: &Document) -> bool {
    fn in_value(value: &Bson) -> bool {
        match value {
            Bson::Document(document) => runs_javascript(document),
            Bson::Array(values) => values.iter().any(in_value),
            _ => false,
        }
    }
    document
        .iter()
        .any(|(key, value)| JAVASCRIPT_OPERATORS.contains(&key.as_str()) || in_value(value))
}

/// Rejects arguments the execution would not use. Dropping one silently runs
/// something else than what was asked, e.g. an update without its `upsert`.
fn check_arguments(operation: &str, args: &[String]) -> Result<(), String> {
    let used = match operation {
        "estimatedDocumentCount" | "drop" => 0,
        "count" | "countDocuments" | "insertOne" | "insertMany" | "deleteOne" | "deleteMany"
        | "dropIndex" => 1,
        "find" | "findOne" | "aggregate" | "createIndex" => 2,
        "updateOne" | "updateMany" | "replaceOne" => 3,
        // Not an operation this driver runs: the execution names it.
        _ => return Ok(()),
    };
    // An empty document asks for nothing, so there is nothing to lose.
    let ignored = args
        .iter()
        .skip(used)
        .find(|arg| !parse_filter_str(arg).is_ok_and(|document| document.is_empty()));
    if let Some(arg) = ignored {
        return Err(format!(
            "Unsupported argument of '{operation}()': '{}'. Nothing was run",
            excerpt(arg)
        ));
    }

    match operation {
        "aggregate" => parse_allow_disk_use(args.get(1)).map(|_| ()),
        "updateOne" | "updateMany" => parse_update_options(args.get(2), true).map(|_| ()),
        "replaceOne" => parse_update_options(args.get(2), false).map(|_| ()),
        _ => Ok(()),
    }
}

/// The options of an update this driver supports.
#[derive(Debug, Default, PartialEq)]
struct UpdateChoices {
    upsert: Option<bool>,
    array_filters: Option<Vec<Document>>,
}

/// Reads the third argument of an update. `replaceOne` takes no array filters.
fn parse_update_options(
    arg: Option<&String>,
    takes_array_filters: bool,
) -> Result<UpdateChoices, String> {
    let mut choices = UpdateChoices::default();
    for (name, value) in parse_arg_as_doc(arg)? {
        match (name.as_str(), value) {
            ("upsert", Bson::Boolean(upsert)) => choices.upsert = Some(upsert),
            ("arrayFilters", Bson::Array(filters)) if takes_array_filters => {
                let filters = filters
                    .into_iter()
                    .map(|filter| match filter {
                        Bson::Document(filter) => Ok(filter),
                        _ => Err(unsupported_option("arrayFilters")),
                    })
                    .collect::<Result<_, _>>()?;
                choices.array_filters = Some(filters);
            }
            (name, _) => return Err(unsupported_option(name)),
        }
    }
    Ok(choices)
}

/// Reads the second argument of an aggregation.
fn parse_allow_disk_use(arg: Option<&String>) -> Result<Option<bool>, String> {
    let mut allow_disk_use = None;
    for (name, value) in parse_arg_as_doc(arg)? {
        match (name.as_str(), value) {
            ("allowDiskUse", Bson::Boolean(allow)) => allow_disk_use = Some(allow),
            (name, _) => return Err(unsupported_option(name)),
        }
    }
    Ok(allow_disk_use)
}

fn unsupported_option(name: &str) -> String {
    format!("Unsupported option or value for '{name}'. Nothing was run")
}

/// Documents an update changed, counting the one an upsert inserted.
fn changed_documents(result: mongodb::results::UpdateResult) -> u64 {
    result.modified_count + u64::from(result.upserted_id.is_some())
}

async fn dispatch_shell_query(
    client: &Client,
    db_name: &str,
    parsed: ParsedShellQuery,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    let coll = &parsed.collection;
    let args = &parsed.args;

    match parsed.operation.as_str() {
        "find" => {
            let filter = parse_arg_as_doc(args.first())?;
            let projection = parse_projection(args.get(1))?;
            execute_find(
                client.database(db_name).collection(coll),
                filter,
                projection,
                &parsed.cursor,
                limit,
                page,
            )
            .await
        }
        "findOne" => {
            let filter = parse_arg_as_doc(args.first())?;
            execute_find(
                client.database(db_name).collection(coll),
                filter,
                parse_projection(args.get(1))?,
                &parsed.cursor,
                Some(1),
                1,
            )
            .await
        }
        "aggregate" => {
            let pipeline = parse_arg_as_pipeline(args.first())?;
            let options = AggregateOptions::builder()
                .allow_disk_use(parse_allow_disk_use(args.get(1))?)
                .build();
            let collection = client.database(db_name).collection(coll);
            execute_aggregate(collection, pipeline, options, limit, page).await
        }
        "count" | "countDocuments" => {
            let filter = parse_arg_as_doc(args.first())?;
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            let count = collection
                .count_documents(filter)
                .await
                .map_err(safe_mongo_error)?;
            Ok(json!({
                "columns": ["count"],
                "rows": [[count]],
                "affected_rows": 0,
                "truncated": false,
                "has_more": false,
                "pagination": null,
            }))
        }
        "estimatedDocumentCount" => {
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            let count = collection
                .estimated_document_count()
                .await
                .map_err(safe_mongo_error)?;
            Ok(json!({
                "columns": ["count"],
                "rows": [[count]],
                "affected_rows": 0,
                "truncated": false,
                "has_more": false,
                "pagination": null,
            }))
        }
        "insertOne" => {
            let document = parse_arg_as_doc(args.first())?;
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            collection
                .insert_one(document)
                .await
                .map_err(safe_mongo_error)?;
            Ok(write_result(1))
        }
        "insertMany" => {
            let documents = parse_arg_as_pipeline(args.first())?;
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            let result = collection
                .insert_many(documents)
                .await
                .map_err(safe_mongo_error)?;
            Ok(write_result(result.inserted_ids.len() as u64))
        }
        "updateOne" | "updateMany" | "replaceOne" => {
            let filter = parse_arg_as_doc(args.first())?;
            let update = parse_arg_as_doc(args.get(1))?;
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            let is_replace = parsed.operation == "replaceOne";
            let choices = parse_update_options(args.get(2), !is_replace)?;
            let result = if is_replace {
                let options = ReplaceOptions::builder().upsert(choices.upsert).build();
                collection
                    .replace_one(filter, update)
                    .with_options(options)
                    .await
            } else {
                let options = UpdateOptions::builder()
                    .upsert(choices.upsert)
                    .array_filters(choices.array_filters)
                    .build();
                if parsed.operation == "updateOne" {
                    collection
                        .update_one(filter, update)
                        .with_options(options)
                        .await
                } else {
                    collection
                        .update_many(filter, update)
                        .with_options(options)
                        .await
                }
            };
            let modified = changed_documents(result.map_err(safe_mongo_error)?);
            Ok(write_result(modified))
        }
        "deleteOne" | "deleteMany" => {
            let filter = parse_arg_as_doc(args.first())?;
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            let deleted = if parsed.operation == "deleteOne" {
                collection
                    .delete_one(filter)
                    .await
                    .map_err(safe_mongo_error)?
                    .deleted_count
            } else {
                collection
                    .delete_many(filter)
                    .await
                    .map_err(safe_mongo_error)?
                    .deleted_count
            };
            Ok(write_result(deleted))
        }
        "createIndex" => {
            let keys = parse_arg_as_doc(args.first())?;
            let options = parse_arg_as_doc(args.get(1))?;
            if keys.is_empty() {
                return Err("createIndex requires at least one key".to_string());
            }
            let mut command = doc! { "key": &keys };
            for (key, value) in &options {
                command.insert(key.clone(), value.clone());
            }
            // The raw `createIndexes` command always needs a name; mirror the
            // one the shell derives from the keys when the caller omits it.
            command.entry("name".to_string()).or_insert_with(|| {
                Bson::String(
                    keys.keys()
                        .map(|k| format!("{}_1", k))
                        .collect::<Vec<_>>()
                        .join("_"),
                )
            });
            client
                .database(db_name)
                .run_command(doc! { "createIndexes": coll, "indexes": [command] })
                .await
                .map_err(safe_mongo_error)?;
            Ok(write_result(0))
        }
        "dropIndex" => {
            let name = args
                .first()
                .map(|a| a.trim().trim_matches(|c| c == '"' || c == '\''))
                .filter(|name| !name.is_empty())
                .ok_or_else(|| "dropIndex requires an index name".to_string())?;
            drop_index(client, db_name, coll, name).await?;
            Ok(write_result(0))
        }
        "drop" => {
            let db = client.database(db_name);
            let collection: mongodb::Collection<Document> = db.collection(coll);
            collection.drop().await.map_err(safe_mongo_error)?;
            Ok(write_result(0))
        }
        op => Err(format!(
            "Unsupported operation '{}'. Supported: find, findOne, aggregate, count, \
             countDocuments, insertOne, insertMany, updateOne, updateMany, replaceOne, \
             deleteOne, deleteMany, createIndex, dropIndex, drop",
            op
        )),
    }
}

async fn execute_find(
    collection: mongodb::Collection<Document>,
    filter: Document,
    projection: Option<Document>,
    cursor_modifiers: &CursorModifiers,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    let page = page.max(1);
    let window = find_window(limit, page, cursor_modifiers);

    let mut all_docs: Vec<Document> = Vec::new();
    // A page past the end of the query's own limit is empty. It must not reach
    // the server, where a limit of 0 means "no limit".
    if window.fetch != Some(0) {
        let options = FindOptions::builder()
            .skip(window.skip)
            .limit(
                window
                    .fetch
                    .map(|fetch| i64::try_from(fetch).unwrap_or(i64::MAX)),
            )
            .sort(cursor_modifiers.sort.clone())
            .projection(projection)
            .build();

        let mut cursor = collection
            .find(filter)
            .with_options(options)
            .await
            .map_err(safe_mongo_error)?;
        while let Some(result) = cursor.next().await {
            let doc: Document = result.map_err(safe_mongo_error)?;
            all_docs.push(doc);
        }
    }

    let has_more = limit.map(|l| all_docs.len() > l as usize).unwrap_or(false);
    if has_more {
        all_docs.truncate(limit.unwrap() as usize);
    }

    let columns = collect_columns(&all_docs);
    let rows = docs_to_rows(&all_docs, &columns);

    Ok(json!({
        "columns": columns,
        "rows": rows,
        "affected_rows": 0,
        "truncated": has_more,
        "has_more": has_more,
        "pagination": if limit.is_some() {
            json!({
                "page": page,
                "page_size": limit.unwrap(),
                "total_rows": null,
                "has_more": has_more,
            })
        } else {
            JsonValue::Null
        },
    }))
}

/// Adds the stages that make the server return only the requested page, plus
/// one document that tells whether another page follows. `$out` and `$merge`
/// must stay last and return no documents, so those pipelines are left alone.
fn page_pipeline(mut pipeline: Vec<Document>, page_size: Option<u32>, page: u32) -> Vec<Document> {
    let Some(size) = page_size.map(i64::from) else {
        return pipeline;
    };
    let writes = pipeline
        .last()
        .is_some_and(|stage| stage.contains_key("$out") || stage.contains_key("$merge"));
    if writes {
        return pipeline;
    }

    let offset = (i64::from(page.max(1)) - 1).saturating_mul(size);
    if offset > 0 {
        pipeline.push(doc! { "$skip": offset });
    }
    pipeline.push(doc! { "$limit": size + 1 });
    pipeline
}

/// The size of the whole result, known without counting only when this page
/// reaches its end.
fn known_total(page_size: Option<u32>, page: u32, rows: usize, has_more: bool) -> Option<u64> {
    if has_more || (rows == 0 && page > 1) {
        return None;
    }
    let offset = page_size.map_or(0, |size| (u64::from(page.max(1)) - 1) * u64::from(size));
    Some(offset + rows as u64)
}

async fn execute_aggregate(
    collection: mongodb::Collection<Document>,
    pipeline: Vec<Document>,
    options: AggregateOptions,
    limit: Option<u32>,
    page: u32,
) -> Result<JsonValue, String> {
    let page = page.max(1);
    let mut cursor = collection
        .aggregate(page_pipeline(pipeline, limit, page))
        .with_options(options)
        .await
        .map_err(safe_mongo_error)?;

    let mut docs: Vec<Document> = Vec::new();
    while let Some(result) = cursor.next().await {
        let doc: Document = result.map_err(safe_mongo_error)?;
        docs.push(doc);
    }

    let has_more = limit.is_some_and(|size| docs.len() > size as usize);
    if let Some(size) = limit {
        docs.truncate(size as usize);
    }
    let columns = collect_columns(&docs);
    let rows = docs_to_rows(&docs, &columns);
    let pagination = limit.map(|size| {
        json!({
            "page": page,
            "page_size": size,
            "total_rows": known_total(limit, page, rows.len(), has_more),
            "has_more": has_more,
        })
    });

    Ok(json!({
        "columns": columns,
        "rows": rows,
        "affected_rows": 0,
        "truncated": has_more,
        "has_more": has_more,
        "pagination": pagination,
    }))
}

// ---------------------------------------------------------------------------
// CRUD operations
// ---------------------------------------------------------------------------

async fn insert_record(
    client: &Client,
    db_name: &str,
    collection_name: &str,
    data: &serde_json::Map<String, JsonValue>,
) -> Result<u64, String> {
    let db = client.database(db_name);
    let collection: mongodb::Collection<Document> = db.collection(collection_name);

    // The data grid sends every field as text, so values are matched against
    // the types the collection already uses instead of being stored as strings.
    let samples = sample_collection_types(&collection).await?;

    let mut doc = Document::new();
    for (key, value) in data {
        // Skip null _id so MongoDB auto-generates it
        if key == "_id" && value.is_null() {
            continue;
        }
        let bval = if key == "_id" {
            parse_bson_id(value)
        } else {
            coerce_to_field_type(value, samples.get(key))?
        };
        doc.insert(key.clone(), bval);
    }

    collection.insert_one(doc).await.map_err(safe_mongo_error)?;
    Ok(1)
}

async fn update_record(
    client: &Client,
    db_name: &str,
    collection_name: &str,
    filter: Document,
    col_name: &str,
    new_val: &JsonValue,
) -> Result<u64, String> {
    if col_name.is_empty() {
        return Err("No column provided to update".to_string());
    }

    let db = client.database(db_name);
    let collection: mongodb::Collection<Document> = db.collection(collection_name);

    let current = collection
        .find_one(filter.clone())
        .await
        .map_err(safe_mongo_error)?
        .ok_or_else(|| "No document matches the primary key of this row".to_string())?;
    let value = coerce_to_field_type(new_val, current.get(col_name))?;

    let update = doc! { "$set": { col_name: value } };
    let result = collection
        .update_one(filter, update)
        .await
        .map_err(safe_mongo_error)?;
    Ok(result.modified_count)
}

async fn delete_record(
    client: &Client,
    db_name: &str,
    collection_name: &str,
    filter: Document,
) -> Result<u64, String> {
    let db = client.database(db_name);
    let collection: mongodb::Collection<Document> = db.collection(collection_name);

    let result = collection
        .delete_one(filter)
        .await
        .map_err(safe_mongo_error)?;
    Ok(result.deleted_count)
}

async fn drop_index(
    client: &Client,
    db_name: &str,
    collection_name: &str,
    index_name: &str,
) -> Result<(), String> {
    let db = client.database(db_name);
    db.run_command(doc! {
        "dropIndexes": collection_name,
        "index": index_name,
    })
    .await
    .map(|_| ())
    .map_err(safe_mongo_error)
}

// ---------------------------------------------------------------------------
// Batch / snapshot
// ---------------------------------------------------------------------------

async fn get_schema_snapshot(client: &Client, db_name: &str) -> Result<JsonValue, String> {
    let collections = get_collections(client, db_name).await?;
    let names: Vec<String> = collections
        .as_array()
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|c| c["name"].as_str().map(String::from))
        .collect();

    let mut snapshots = Vec::new();
    for name in &names {
        let columns = get_columns(client, db_name, name)
            .await
            .unwrap_or(json!([]));
        snapshots.push(json!({
            "name": name,
            "schema": db_name,
            "comment": null,
            "columns": columns,
            "foreign_keys": [],
        }));
    }
    Ok(json!(snapshots))
}

async fn get_all_columns_batch(client: &Client, db_name: &str) -> Result<JsonValue, String> {
    let db = client.database(db_name);
    let names = db.list_collection_names().await.map_err(safe_mongo_error)?;

    let mut result = serde_json::Map::new();
    for name in names {
        let cols = get_columns(client, db_name, &name)
            .await
            .unwrap_or(json!([]));
        result.insert(name, cols);
    }
    Ok(JsonValue::Object(result))
}

// ---------------------------------------------------------------------------
// Value conversion helpers
// ---------------------------------------------------------------------------

/// Returns a canonical BSON type name for display purposes.
fn bson_type_name(bson: &Bson) -> &'static str {
    match bson {
        Bson::Double(_) => "Double",
        Bson::String(_) => "String",
        Bson::Array(_) => "Array",
        Bson::Document(_) => "Object",
        Bson::Boolean(_) => "Boolean",
        Bson::Null => "Null",
        Bson::RegularExpression(_) => "RegExp",
        Bson::JavaScriptCode(_) => "JavaScript",
        Bson::Int32(_) => "Int32",
        Bson::Int64(_) => "Int64",
        Bson::Timestamp(_) => "Timestamp",
        Bson::Binary(_) => "Binary",
        Bson::ObjectId(_) => "ObjectId",
        Bson::DateTime(_) => "Date",
        Bson::Decimal128(_) => "Decimal128",
        _ => "Unknown",
    }
}

/// Converts a BSON value to a JSON value for transport.
fn bson_to_json(bson: &Bson) -> JsonValue {
    match bson {
        Bson::Double(f) => json!(f),
        Bson::String(s) => json!(s),
        Bson::Array(arr) => JsonValue::Array(arr.iter().map(bson_to_json).collect()),
        Bson::Document(doc) => {
            let obj: serde_json::Map<String, JsonValue> = doc
                .iter()
                .map(|(k, v)| (k.clone(), bson_to_json(v)))
                .collect();
            JsonValue::Object(obj)
        }
        Bson::Boolean(b) => json!(b),
        Bson::Null => JsonValue::Null,
        Bson::RegularExpression(re) => json!(format!("/{}/{}", re.pattern, re.options)),
        Bson::JavaScriptCode(code) => json!(code),
        Bson::Int32(i) => json!(i),
        Bson::Int64(i) => json!(i),
        Bson::Timestamp(ts) => json!(ts.time),
        Bson::Binary(b) => json!(format!("Binary({} bytes)", b.bytes.len())),
        Bson::ObjectId(oid) => json!(oid.to_hex()),
        Bson::DateTime(dt) => json!(dt.timestamp_millis()),
        Bson::Symbol(s) => json!(s),
        Bson::Decimal128(d) => json!(d.to_string()),
        Bson::Undefined | Bson::MinKey | Bson::MaxKey => JsonValue::Null,
        _ => json!(bson.to_string()),
    }
}

/// Converts a JSON value to a BSON value.
fn json_to_bson(val: &JsonValue) -> Bson {
    match val {
        JsonValue::Null => Bson::Null,
        JsonValue::Bool(b) => Bson::Boolean(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Bson::Int64(i)
            } else if let Some(f) = n.as_f64() {
                Bson::Double(f)
            } else {
                Bson::Null
            }
        }
        JsonValue::String(s) => Bson::String(s.clone()),
        JsonValue::Array(arr) => Bson::Array(arr.iter().map(json_to_bson).collect()),
        JsonValue::Object(obj) => {
            let doc: Document = obj
                .iter()
                .map(|(k, v)| (k.clone(), json_to_bson(v)))
                .collect();
            Bson::Document(doc)
        }
    }
}

/// Keys that mark an object as an Extended JSON value. None of them is also a
/// query or aggregation operator.
const EXTENDED_JSON_KEYS: [&str; 16] = [
    "$oid",
    "$symbol",
    "$regularExpression",
    "$numberInt",
    "$numberLong",
    "$numberDouble",
    "$numberDecimal",
    "$binary",
    "$uuid",
    "$code",
    "$timestamp",
    "$date",
    "$minKey",
    "$maxKey",
    "$dbPointer",
    "$undefined",
];

/// Converts a value written in a query to BSON. Unlike [`json_to_bson`], which
/// reads the values the host sends for a record, it understands Extended JSON
/// (`{"$oid": ...}`, `{"$date": ...}`, `{"$uuid": ...}`...).
///
/// A value it cannot read is an error. Kept as a document, a mistyped date in
/// `deleteMany({ at: { $ne: ... } })` would match nearly every record.
fn query_value_to_bson(val: &JsonValue) -> Result<Bson, String> {
    match val {
        JsonValue::Array(arr) => arr
            .iter()
            .map(query_value_to_bson)
            .collect::<Result<_, _>>()
            .map(Bson::Array),
        JsonValue::Object(obj) => {
            if EXTENDED_JSON_KEYS.iter().any(|key| obj.contains_key(*key)) {
                return Bson::try_from(val.clone()).map_err(|e| {
                    format!("'{}' is not a valid value: {e}", excerpt(&val.to_string()))
                });
            }
            obj.iter()
                .map(|(k, v)| Ok((k.clone(), query_value_to_bson(v)?)))
                .collect::<Result<_, String>>()
                .map(Bson::Document)
        }
        scalar => Ok(json_to_bson(scalar)),
    }
}

/// Converts a JSON `_id` value to a BSON value, trying ObjectId first.
fn parse_bson_id(val: &JsonValue) -> Bson {
    if let JsonValue::String(s) = val {
        if let Ok(oid) = bson::oid::ObjectId::parse_str(s) {
            return Bson::ObjectId(oid);
        }
        return Bson::String(s.clone());
    }
    json_to_bson(val)
}

/// Builds the document filter that locates the record a write targets.
///
/// The host sends the primary key as `pk_map` so composite keys survive the
/// round trip; the legacy `pk_col`/`pk_val` pair is still accepted for older
/// hosts. Requests without a key are rejected instead of silently matching
/// nothing.
fn build_pk_filter(params: &JsonValue) -> Result<Document, String> {
    let entries: Vec<(String, JsonValue)> = match params.get("pk_map").and_then(|m| m.as_object()) {
        Some(map) if !map.is_empty() => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        _ => {
            let pk_col = params
                .get("pk_col")
                .and_then(|c| c.as_str())
                .filter(|c| !c.is_empty())
                .ok_or_else(|| "No primary key provided to locate the record".to_string())?;
            let pk_val = params.get("pk_val").cloned().unwrap_or(JsonValue::Null);
            vec![(pk_col.to_string(), pk_val)]
        }
    };

    Ok(entries
        .into_iter()
        .map(|(key, value)| {
            let bson = if key == "_id" {
                parse_bson_id(&value)
            } else {
                json_to_bson(&value)
            };
            (key, bson)
        })
        .collect())
}

/// Converts an edited value to the BSON type the field already holds.
///
/// The data grid commits every edit as text, so writing it verbatim would turn
/// an `Int32` field into a `String`. Fields that are absent, string typed, or
/// edited to `null` are stored as sent.
fn coerce_to_field_type(new_val: &JsonValue, current: Option<&Bson>) -> Result<Bson, String> {
    let (text, current) = match (new_val, current) {
        (JsonValue::String(text), Some(current)) => (text, current),
        _ => return Ok(json_to_bson(new_val)),
    };

    let invalid = |type_name: &str| format!("'{}' is not a valid {} value", text, type_name);

    match current {
        Bson::Int32(_) => text
            .trim()
            .parse::<i32>()
            .map(Bson::Int32)
            .map_err(|_| invalid("Int32")),
        Bson::Int64(_) => text
            .trim()
            .parse::<i64>()
            .map(Bson::Int64)
            .map_err(|_| invalid("Int64")),
        Bson::Double(_) => text
            .trim()
            .parse::<f64>()
            .map(Bson::Double)
            .map_err(|_| invalid("Double")),
        Bson::Boolean(_) => match text.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(Bson::Boolean(true)),
            "false" | "0" => Ok(Bson::Boolean(false)),
            _ => Err(invalid("Boolean")),
        },
        Bson::DateTime(_) => text
            .trim()
            .parse::<i64>()
            .map(|millis| Bson::DateTime(bson::DateTime::from_millis(millis)))
            .map_err(|_| invalid("Date")),
        Bson::Decimal128(_) => text
            .trim()
            .parse::<bson::Decimal128>()
            .map(Bson::Decimal128)
            .map_err(|_| invalid("Decimal128")),
        Bson::ObjectId(_) => bson::oid::ObjectId::parse_str(text.trim())
            .map(Bson::ObjectId)
            .map_err(|_| invalid("ObjectId")),
        _ => Ok(json_to_bson(new_val)),
    }
}

/// Collects unique column names from a slice of documents,
/// placing `_id` first and preserving insertion order for the rest.
fn collect_columns(docs: &[Document]) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut columns: Vec<String> = Vec::new();

    // _id first if present in any document
    for doc in docs {
        if doc.contains_key("_id") && !seen.contains("_id") {
            seen.insert("_id".to_string());
            columns.push("_id".to_string());
            break;
        }
    }

    for doc in docs {
        for k in doc.keys() {
            if !seen.contains(k.as_str()) {
                seen.insert(k.clone());
                columns.push(k.clone());
            }
        }
    }

    columns
}

/// Converts a slice of BSON documents to a JSON row matrix.
fn docs_to_rows(docs: &[Document], columns: &[String]) -> Vec<JsonValue> {
    docs.iter()
        .map(|doc| {
            let row: Vec<JsonValue> = columns
                .iter()
                .map(|k| {
                    doc.get(k.as_str())
                        .map(bson_to_json)
                        .unwrap_or(JsonValue::Null)
                })
                .collect();
            JsonValue::Array(row)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_from_clause_strips_identifier_quotes() {
        assert_eq!(
            parse_sql_from_clause("SELECT * FROM \"plans\""),
            Some("plans".to_string())
        );
        assert_eq!(
            parse_sql_from_clause("SELECT * FROM `plans` LIMIT 10"),
            Some("plans".to_string())
        );
        assert_eq!(
            parse_sql_from_clause("SELECT * FROM plans"),
            Some("plans".to_string())
        );
    }

    #[test]
    fn extended_json_values_in_a_query_become_bson() {
        let uuid = bson::Uuid::parse_str("00f5cca7-0987-4c5f-87d4-5671e95697c8").unwrap();
        let oid = bson::oid::ObjectId::parse_str("65f0c0ffee0123456789abcd").unwrap();
        let date = bson::DateTime::from_millis(1_777_068_224_845);

        assert_eq!(
            parse_filter_str(
                r#"{
                    "_id": {"$oid": "65f0c0ffee0123456789abcd"},
                    "owners": {"$in": [{"$uuid": "00f5cca7-0987-4c5f-87d4-5671e95697c8"}]},
                    "at": {"$gt": {"$date": "2026-04-24T22:03:44.845Z"}}
                }"#
            )
            .unwrap(),
            doc! { "_id": oid, "owners": { "$in": [uuid] }, "at": { "$gt": date } }
        );
    }

    #[test]
    fn shell_find_filters_accept_the_relaxed_syntax() {
        let parsed = parse_shell_query("db.plans.find({ status: 'active' })")
            .unwrap()
            .unwrap();

        assert_eq!(
            parse_arg_as_doc(parsed.args.first()).unwrap(),
            doc! { "status": "active" }
        );
    }

    #[test]
    fn unreadable_values_are_errors_instead_of_documents() {
        for value in [
            "ObjectId('nope')",
            "UUID('nope')",
            "ISODate('nope')",
            "NumberLong('nope')",
            "NumberDecimal('nope')",
            r#"{"$oid": "nope"}"#,
            r#"{"$date": "2026-01-01"}"#,
            r#"{"$oid": "65f0c0ffee0123456789abcd", "other": 1}"#,
        ] {
            // As a document, this filter would match nearly every record.
            let filter = format!("{{ at: {{ $ne: {value} }} }}");
            assert!(parse_filter_str(&filter).is_err(), "{filter}");
            let pipeline = format!("[{{ $match: {filter} }}]");
            assert!(parse_pipeline_str(&pipeline).is_err(), "{pipeline}");
        }
    }

    #[test]
    fn number_helpers_keep_the_type_they_name() {
        assert_eq!(
            parse_filter_str("{ i: NumberInt(5), t: NumberInt('5'), l: NumberLong(5), n: 5 }")
                .unwrap(),
            doc! { "i": 5_i32, "t": 5_i32, "l": 5_i64, "n": 5_i64 }
        );
        assert!(parse_filter_str("{ n: NumberInt(5000000000) }").is_err());
    }

    #[test]
    fn query_operators_are_not_taken_for_extended_json() {
        assert_eq!(
            parse_filter_str("{ name: { $regex: '^a', $options: 'i' }, n: { $type: 'int' } }")
                .unwrap(),
            doc! { "name": { "$regex": "^a", "$options": "i" }, "n": { "$type": "int" } }
        );
        assert_eq!(
            parse_filter_str(
                "{ owner: { $ref: 'users', $id: ObjectId('65f0c0ffee0123456789abcd') } }"
            )
            .unwrap()
            .get_document("owner")
            .unwrap()
            .get_object_id("$id")
            .unwrap()
            .to_hex(),
            "65f0c0ffee0123456789abcd"
        );
    }

    #[test]
    fn a_plain_object_with_dollar_free_keys_stays_a_document() {
        let value = json!({ "a": 1, "b": { "c": "d" } });

        assert!(matches!(query_value_to_bson(&value), Ok(Bson::Document(_))));
    }

    #[test]
    fn socks5_proxy_is_appended_to_an_srv_uri_with_options() {
        let params = json!({
            "connection_uri": "mongodb+srv://u:p@cluster0.example.mongodb.net/admin?authSource=admin",
            "socks5_proxy_host": "127.0.0.1",
            "socks5_proxy_port": 40000
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb+srv://u:p@cluster0.example.mongodb.net/admin?authSource=admin&proxyHost=127.0.0.1&proxyPort=40000"
        );
    }

    #[test]
    fn socks5_proxy_adds_the_slash_before_the_query_when_there_is_no_path() {
        let params = json!({
            "connection_uri": "mongodb+srv://u:p@cluster0.example.mongodb.net",
            "socks5_proxy_host": "127.0.0.1",
            "socks5_proxy_port": 40000
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb+srv://u:p@cluster0.example.mongodb.net/?proxyHost=127.0.0.1&proxyPort=40000"
        );
    }

    #[test]
    fn socks5_proxy_rejects_a_proxy_already_in_the_uri() {
        for (query, option) in [
            ("PROXYHOST=10.0.0.1&proxyPort=1080", "proxyHost"),
            ("proxyPort=1080", "proxyPort"),
            ("w=majority&proxyUsername=u", "proxyUsername"),
            ("proxypassword=p", "proxyPassword"),
        ] {
            let params = json!({
                "connection_uri": format!("mongodb://h1:27017,h2:27017/db?{query}"),
                "socks5_proxy_host": "127.0.0.1",
                "socks5_proxy_port": 40000
            });

            let error = build_uri(&params).unwrap_err();
            assert!(error.contains(&format!("'{option}'")), "{error}");
            assert!(error.contains("SSH"), "{error}");
        }
    }

    #[test]
    fn uri_proxy_is_kept_without_ssh() {
        let uri = "mongodb://h1:27017/db?proxyHost=10.0.0.1&proxyPort=1080";
        let params = json!({ "connection_uri": uri });

        assert_eq!(build_uri(&params).unwrap(), uri);
    }

    #[test]
    fn socks5_proxy_credentials_are_appended_encoded() {
        let params = json!({
            "connection_uri": "mongodb+srv://u:p@cluster0.example.mongodb.net/admin",
            "socks5_proxy_host": "127.0.0.1",
            "socks5_proxy_port": 40000,
            "socks5_proxy_username": "tabularis-1",
            "socks5_proxy_password": "p@ss&word="
        });

        let uri = build_uri(&params).unwrap();
        assert_eq!(
            uri,
            "mongodb+srv://u:p@cluster0.example.mongodb.net/admin?proxyHost=127.0.0.1&proxyPort=40000&proxyUsername=tabularis-1&proxyPassword=p%40ss%26word%3D"
        );
        let parsed = mongodb::options::ConnectionString::parse(uri.replace(
            "mongodb+srv://u:p@cluster0.example.mongodb.net",
            "mongodb://u:p@h1:27017",
        ));
        let proxy = parsed.unwrap().socks5_proxy.unwrap();
        assert_eq!(
            proxy.authentication,
            Some(("tabularis-1".into(), "p@ss&word=".into()))
        );
    }

    #[test]
    fn socks5_proxy_credentials_must_come_together() {
        for (username, password) in [(json!("user"), json!(null)), (json!(null), json!("secret"))] {
            let params = json!({
                "connection_uri": "mongodb://h1:27017/db",
                "socks5_proxy_host": "127.0.0.1",
                "socks5_proxy_port": 40000,
                "socks5_proxy_username": username,
                "socks5_proxy_password": password
            });

            assert!(build_uri(&params)
                .unwrap_err()
                .contains("provided together"));
        }
    }

    #[test]
    fn masked_errors_hide_the_proxy_password() {
        let message = safe_mongo_error(
            "bad uri mongodb://h1:27017/db?proxyHost=127.0.0.1&proxyPort=1&proxyUsername=u&proxyPassword=hunter2",
        );

        assert!(!message.contains("hunter2"), "{message}");
    }

    #[test]
    fn socks5_proxy_also_applies_to_legacy_fields() {
        let params = json!({
            "host": "db.internal",
            "socks5_proxy_host": "127.0.0.1",
            "socks5_proxy_port": 40000
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://db.internal:27017/admin?proxyHost=127.0.0.1&proxyPort=40000"
        );
    }

    #[test]
    fn socks5_proxy_requires_a_valid_port() {
        let uri = "mongodb+srv://u:p@cluster0.example.mongodb.net/admin";
        for port in [json!(null), json!(0), json!(70000), json!("1080")] {
            let params = json!({
                "connection_uri": uri,
                "socks5_proxy_host": "127.0.0.1",
                "socks5_proxy_port": port
            });
            assert!(build_uri(&params)
                .unwrap_err()
                .contains("socks5_proxy_port"));
        }
    }

    #[test]
    fn uri_is_unchanged_without_a_socks5_proxy() {
        let uri = "mongodb+srv://u:p@cluster0.example.mongodb.net/admin";
        let params = json!({ "connection_uri": uri, "socks5_proxy_port": 40000 });

        assert_eq!(build_uri(&params).unwrap(), uri);
    }

    #[test]
    fn full_srv_uri_is_returned_unchanged() {
        let uri = "mongodb+srv://user:password@cluster0.example.mongodb.net/mydb?retryWrites=true&w=majority&authSource=admin";
        let params = json!({ "connection_string": uri });

        assert_eq!(build_uri(&params).unwrap(), uri);
    }

    #[test]
    fn full_standard_uri_with_multiple_hosts_is_returned_unchanged() {
        let uri = "mongodb://host1:27017,host2:27017,host3:27017/mydb?tls=true&authSource=admin&replicaSet=atlas-example-shard-0";
        let params = json!({ "connectionUri": uri });

        assert_eq!(build_uri(&params).unwrap(), uri);
    }

    #[test]
    fn database_array_uses_first_entry() {
        // Multi-database drivers receive `database` as an array of selected
        // names; the first one is the initial database.
        let params = json!({ "host": "localhost", "database": ["finance", "audit"] });
        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://localhost:27017/finance"
        );

        let empty = json!({ "host": "localhost", "database": [] });
        assert_eq!(
            build_uri(&empty).unwrap(),
            "mongodb://localhost:27017/admin"
        );
    }

    #[test]
    fn connection_uri_param_wins_over_decomposed_fields() {
        // `connection_uri` is the exact key the Tabularis host forwards for
        // URI-passthrough drivers; the decomposed fields it sends alongside are
        // display-only and must not influence the URI.
        let uri = "mongodb+srv://user:password@cluster0.example.mongodb.net/?tls=true&retryWrites=true&w=majority&appName=Cluster0";
        let params = json!({
            "connection_uri": uri,
            "host": "cluster0.example.mongodb.net",
            "port": 27017,
            "username": "user",
            "database": "",
        });

        assert_eq!(build_uri(&params).unwrap(), uri);
    }

    #[test]
    fn uri_database_is_used_when_explicit_database_is_absent() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let client = runtime
            .block_on(Client::with_uri_str("mongodb://localhost/finance"))
            .unwrap();
        let default_database = client.default_database();

        assert_eq!(
            resolve_database_name(
                None,
                default_database.as_ref().map(|database| database.name())
            ),
            "finance"
        );
    }

    #[test]
    fn explicit_database_overrides_uri_database() {
        assert_eq!(
            resolve_database_name(Some("reporting"), Some("finance")),
            "reporting"
        );
    }

    #[test]
    fn admin_is_used_when_no_database_is_configured() {
        assert_eq!(resolve_database_name(None, None), "admin");
    }

    #[test]
    fn non_string_database_is_rejected() {
        let params = json!({ "database": 42 });
        let error = get_string_param(&params, "database").unwrap_err();

        assert_eq!(error, "Parameter 'database' must be a string");
    }

    #[test]
    fn host_port_credentials_and_database_build_a_compatible_uri() {
        let params = json!({
            "host": "localhost",
            "port": 27018,
            "database": "finance",
            "username": "analyst",
            "password": "secret"
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://analyst:secret@localhost:27018/finance"
        );
    }

    #[test]
    fn credentials_are_percent_encoded_when_building_a_uri() {
        let params = json!({
            "host": "localhost",
            "username": "bank/user",
            "password": "p@ss/w#rd:$",
            "database": "finance"
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://bank%2Fuser:p%40ss%2Fw%23rd%3A%24@localhost:27017/finance"
        );
    }

    #[test]
    fn auth_source_is_appended_to_a_built_uri() {
        let params = json!({
            "host": "localhost",
            "database": "finance",
            "authSource": "admin"
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://localhost:27017/finance?authSource=admin"
        );
    }

    #[test]
    fn the_form_sets_the_authentication_database() {
        let uri = |extra: JsonValue| {
            build_uri(&json!({
                "host": "localhost", "username": "app", "password": "pw",
                "database": ["shop", "admin"], "extra": extra
            }))
            .unwrap()
        };
        let base = "mongodb://app:pw@localhost:27017/shop";

        assert_eq!(uri(json!({})), base);
        assert_eq!(uri(json!({"auth_source": "  "})), base);
        assert_eq!(
            uri(json!({"auth_source": " admin "})),
            format!("{base}?authSource=admin")
        );
        assert_eq!(
            uri(json!({"auth_source": "admin", "connection_profile": "documentdb"})),
            base
        );
    }

    #[test]
    fn the_form_completes_a_connection_string_without_an_auth_source() {
        let uri = |uri: &str| {
            let params = json!({"connection_uri": uri, "extra": {"auth_source": "admin"}});
            build_uri(&params).unwrap()
        };

        for (given, expected) in [
            ("mongodb://u:p@h/shop", "mongodb://u:p@h/shop?authSource=admin"),
            ("mongodb://u:p@h", "mongodb://u:p@h/?authSource=admin"),
            (
                "mongodb://u:p@h/shop?tls=true",
                "mongodb://u:p@h/shop?tls=true&authSource=admin",
            ),
            (
                "mongodb://u:p@h/shop?authsource=other",
                "mongodb://u:p@h/shop?authsource=other",
            ),
        ] {
            assert_eq!(uri(given), expected);
        }
    }

    #[test]
    fn tls_is_appended_to_a_built_uri() {
        let params = json!({ "host": "localhost", "tls": true });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://localhost:27017/admin?tls=true"
        );
    }

    #[test]
    fn replica_set_is_appended_to_a_built_uri() {
        let params = json!({
            "host": "localhost",
            "replicaSet": "atlas-xxxxx-shard-0"
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://localhost:27017/admin?replicaSet=atlas-xxxxx-shard-0"
        );
    }

    #[test]
    fn unsupported_uri_scheme_returns_a_secret_free_error() {
        let params = json!({
            "connection_string": "postgresql://banker:top-secret@example.com/finance"
        });

        let error = build_uri(&params).unwrap_err();

        assert_eq!(
            error,
            "Unsupported MongoDB URI scheme; expected mongodb:// or mongodb+srv://"
        );
        assert!(!error.contains("top-secret"));
    }

    #[test]
    fn extra_options_are_sorted_and_percent_encoded() {
        let params = json!({
            "host": "localhost",
            "extra_options": {
                "zOption": "value with spaces",
                "compressors": "zstd"
            }
        });

        assert_eq!(
            build_uri(&params).unwrap(),
            "mongodb://localhost:27017/admin?compressors=zstd&zOption=value%20with%20spaces"
        );
    }

    #[test]
    fn mongo_uri_is_fully_redacted() {
        let uri = "connection failed for mongodb+srv://banker:top-secret@cluster.example.mongodb.net/finance";

        let masked = mask_mongo_uri(uri);

        assert_eq!(masked, "connection failed for mongodb+srv://<redacted>");
        assert!(!masked.contains("banker"));
        assert!(!masked.contains("top-secret"));
    }

    #[test]
    fn malformed_uri_delimiters_and_query_values_are_redacted() {
        let uri = "mongodb://banker:pa/ss?token=secret#fragment@host/finance?apiKey=hidden";

        let masked = mask_mongo_uri(uri);

        assert_eq!(masked, "mongodb://<redacted>");
        assert!(!masked.contains("secret"));
        assert!(!masked.contains("hidden"));
    }

    #[test]
    fn quoted_uri_with_whitespace_is_redacted_through_the_closing_quote() {
        let error =
            "failure: \"mongodb://user:bad password@host/finance?apiKey=hidden\" retry later";

        assert_eq!(
            mask_mongo_uri(error),
            "failure: \"mongodb://<redacted>\" retry later"
        );
    }

    #[test]
    fn multiple_uris_and_percent_encoded_credentials_are_redacted() {
        let error = "first mongodb://banker:p%40ss@host/finance?token=one second mongodb+srv://user:secret@cluster/ledger?token=two";
        let masked = mask_mongo_uri(error);

        assert_eq!(
            masked,
            "first mongodb://<redacted> second mongodb+srv://<redacted>"
        );
        for secret in ["banker", "p%40ss", "one", "user", "secret", "two"] {
            assert!(!masked.contains(secret));
        }
    }

    #[test]
    fn pk_filter_uses_the_pk_map_sent_by_the_host() {
        // The host serialises the primary key as `pk_map` (see the plugin
        // driver in the desktop app), not as a `pk_col`/`pk_val` pair.
        let params = json!({
            "table": "people",
            "pk_map": { "_id": "507f1f77bcf86cd799439011" },
            "col_name": "name",
            "new_val": "Grace"
        });

        let filter = build_pk_filter(&params).unwrap();

        assert_eq!(
            filter.get("_id").unwrap(),
            &Bson::ObjectId(bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap())
        );
    }

    #[test]
    fn pk_filter_accepts_composite_keys() {
        let params = json!({ "pk_map": { "tenant": "acme", "code": 7 } });

        let filter = build_pk_filter(&params).unwrap();

        assert_eq!(filter.get("tenant").unwrap(), &Bson::String("acme".into()));
        assert_eq!(filter.get("code").unwrap(), &Bson::Int64(7));
    }

    #[test]
    fn pk_filter_falls_back_to_the_legacy_pk_col_pair() {
        let params = json!({ "pk_col": "_id", "pk_val": "507f1f77bcf86cd799439011" });

        let filter = build_pk_filter(&params).unwrap();

        assert_eq!(
            filter.get("_id").unwrap(),
            &Bson::ObjectId(bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap())
        );
    }

    #[test]
    fn pk_filter_rejects_a_request_without_a_primary_key() {
        // Without this guard the filter would be `{ "_id": null }`, which
        // silently matches nothing and reports zero rows updated.
        assert!(build_pk_filter(&json!({ "table": "people" })).is_err());
        assert!(build_pk_filter(&json!({ "pk_map": {} })).is_err());
    }

    #[test]
    fn edited_values_keep_the_bson_type_of_the_stored_field() {
        // The data grid commits every edit as text, so a numeric field would
        // turn into a string without this coercion.
        assert_eq!(
            coerce_to_field_type(&json!("42"), Some(&Bson::Int32(1))).unwrap(),
            Bson::Int32(42)
        );
        assert_eq!(
            coerce_to_field_type(&json!("36.5"), Some(&Bson::Double(0.0))).unwrap(),
            Bson::Double(36.5)
        );
        assert_eq!(
            coerce_to_field_type(&json!("true"), Some(&Bson::Boolean(false))).unwrap(),
            Bson::Boolean(true)
        );
        assert_eq!(
            coerce_to_field_type(
                &json!("1700000000000"),
                Some(&Bson::DateTime(bson::DateTime::from_millis(0)))
            )
            .unwrap(),
            Bson::DateTime(bson::DateTime::from_millis(1_700_000_000_000))
        );
    }

    #[test]
    fn unparsable_edits_report_an_error_instead_of_changing_the_field_type() {
        assert!(coerce_to_field_type(&json!("abc"), Some(&Bson::Int32(1))).is_err());
    }

    #[test]
    fn edits_on_unknown_or_string_fields_are_stored_as_sent() {
        assert_eq!(
            coerce_to_field_type(&json!("42"), None).unwrap(),
            Bson::String("42".into())
        );
        assert_eq!(
            coerce_to_field_type(&json!("42"), Some(&Bson::String(String::new()))).unwrap(),
            Bson::String("42".into())
        );
        assert_eq!(
            coerce_to_field_type(&JsonValue::Null, Some(&Bson::Int32(1))).unwrap(),
            Bson::Null
        );
    }

    #[test]
    fn create_collection_command_is_recognised() {
        assert_eq!(
            parse_create_collection("db.createCollection(\"orders\")"),
            Some("orders".to_string())
        );
        assert_eq!(
            parse_create_collection("db.createCollection('orders');"),
            Some("orders".to_string())
        );
        assert_eq!(parse_create_collection("db.orders.find({})"), None);
    }

    #[test]
    fn drop_table_statement_is_recognised() {
        // The explorer sidebar deletes a collection by sending plain SQL.
        assert_eq!(
            parse_sql_drop_table("DROP TABLE `orders`"),
            Some("orders".to_string())
        );
        assert_eq!(
            parse_sql_drop_table("drop table \"orders\";"),
            Some("orders".to_string())
        );
        assert_eq!(parse_sql_drop_table("SELECT * FROM orders"), None);
    }

    #[test]
    fn field_samples_expose_the_dominant_type_of_each_field() {
        let docs = vec![
            doc! { "age": 30i32, "name": "Ada" },
            doc! { "age": 31i32, "name": "Grace" },
            doc! { "age": "unknown", "score": 1.5 },
        ];

        let samples = field_type_samples(&docs);

        assert_eq!(bson_type_name(samples.get("age").unwrap()), "Int32");
        assert_eq!(bson_type_name(samples.get("name").unwrap()), "String");
        assert_eq!(bson_type_name(samples.get("score").unwrap()), "Double");
    }

    #[test]
    fn inserted_values_keep_the_type_the_collection_already_uses() {
        let samples = doc! { "age": 0i32 };

        assert_eq!(
            coerce_to_field_type(&json!("52"), samples.get("age")).unwrap(),
            Bson::Int32(52)
        );
    }

    #[test]
    fn index_creation_keeps_the_name_and_uniqueness_chosen_by_the_user() {
        let statement = create_index_command("people", "idx_name", &["name".to_string()], true);

        assert_eq!(
            statement,
            "db.people.createIndex({\"name\": 1}, {\"name\": \"idx_name\", \"unique\": true})"
        );
        assert!(parse_shell_query(&statement).unwrap().is_some());
    }

    #[test]
    fn comment_only_statements_are_treated_as_no_ops() {
        // Schemaless drivers answer some DDL requests with a comment; the host
        // still runs it, so it has to be recognised as "nothing to do".
        assert_eq!(strip_comment_lines("// nothing to do").trim(), "");
        assert_eq!(
            strip_comment_lines("// note\ndb.people.find({})").trim(),
            "db.people.find({})"
        );
    }

    #[test]
    fn get_or_create_client_runs_inside_tokio_runtime_and_sets_app_name() {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        let mut clients = HashMap::new();
        let uri = "mongodb://127.0.0.1:27017/admin";
        let _ = get_or_create_client(
            &rt,
            &mut clients,
            uri,
            "tabularis-mongodb-plugin-test",
            &None,
        )
        .expect("client creation must run inside the Tokio runtime");
        assert!(clients.contains_key(&(uri.to_string(), None)));
    }

    fn shell(query: &str) -> ParsedShellQuery {
        parse_shell_query(query)
            .expect("the query should be accepted")
            .expect("the query should be read as shell syntax")
    }

    #[test]
    fn cursor_methods_chained_after_find_are_read() {
        let parsed = shell(
            "db.users.find({\"a\": \")\"}, {\"b\": 1})\n  .sort({\"z\": -1, \"a\": 1})\n  .skip(20)\n  .limit(5);",
        );

        assert_eq!(parsed.operation, "find");
        assert_eq!(parsed.args, ["{\"a\": \")\"}", "{\"b\": 1}"]);
        assert_eq!(
            parsed.cursor,
            CursorModifiers {
                sort: Some(doc! { "z": -1_i64, "a": 1_i64 }),
                skip: Some(20),
                limit: Some(5),
            }
        );
        // Sort precedence follows the order the user wrote.
        let sort = parsed.cursor.sort.unwrap();
        assert_eq!(sort.keys().collect::<Vec<_>>(), ["z", "a"]);
    }

    #[test]
    fn a_find_without_cursor_methods_has_no_modifiers() {
        assert_eq!(
            shell("db.users.find({});").cursor,
            CursorModifiers::default()
        );
    }

    #[test]
    fn a_zero_limit_means_no_limit_as_in_the_shell() {
        assert_eq!(shell("db.users.find({}).limit(0)").cursor.limit, None);
    }

    #[test]
    fn cursor_methods_that_only_format_the_result_are_accepted() {
        for query in [
            "db.users.find({}).toArray()",
            "db.users.find({}).pretty()",
            "db.users.aggregate([]).toArray()",
        ] {
            assert_eq!(shell(query).cursor, CursorModifiers::default(), "{query}");
        }
        assert_eq!(
            shell("db.users.find({}).limit(3).toArray()").cursor.limit,
            Some(3)
        );
    }

    #[test]
    fn a_trailing_line_comment_is_not_part_of_the_statement() {
        let parsed = shell("db.users.find({}) // everyone\n  .limit(5) // but only five");
        assert_eq!(parsed.cursor.limit, Some(5));
        assert_eq!(
            shell("db.users.find({}).limit(5); // done").cursor.limit,
            Some(5)
        );
    }

    #[test]
    fn text_after_the_call_is_rejected_instead_of_ignored() {
        for query in [
            "db.users.find({}); db.users.drop()",
            "db.users.find({}) db.users.drop()",
            "db.users.deleteMany({\"a\": 1}).limit(1)",
            "db.users.findOne({}).sort({\"a\": 1})",
            "db.users.aggregate([]).limit(5)",
            "db.users.find({}).count()",
            "db.users.find({}).maxTimeMS(100)",
            "db.users.find({}).limit",
            "db.users.find({}).limit(5",
        ] {
            assert!(parse_shell_query(query).is_err(), "accepted: {query}");
        }
    }

    #[test]
    fn cursor_methods_with_unusable_arguments_are_rejected() {
        for query in [
            "db.users.find({}).limit()",
            "db.users.find({}).limit(-1)",
            "db.users.find({}).limit(\"5\")",
            "db.users.find({}).limit(1, 2)",
            "db.users.find({}).skip(1.5)",
            "db.users.find({}).sort()",
            "db.users.find({}).sort(\"name\")",
            "db.users.find({}).toArray(1)",
        ] {
            assert!(parse_shell_query(query).is_err(), "accepted: {query}");
        }
    }

    #[test]
    fn an_unsupported_cursor_method_is_named_in_the_error() {
        let error = parse_shell_query("db.users.find({}).maxTimeMS(100)").unwrap_err();
        assert!(error.contains("maxTimeMS"), "{error}");
        assert!(error.contains("sort"), "{error}");
    }

    fn window(
        page_size: Option<u32>,
        page: u32,
        skip: u64,
        limit: Option<u64>,
    ) -> (u64, Option<u64>) {
        let cursor = CursorModifiers {
            sort: None,
            skip: (skip > 0).then_some(skip),
            limit,
        };
        let window = find_window(page_size, page, &cursor);
        (window.skip, window.fetch)
    }

    #[test]
    fn a_page_reads_one_extra_document_to_detect_the_next_page() {
        assert_eq!(window(Some(100), 1, 0, None), (0, Some(101)));
        assert_eq!(window(Some(100), 3, 0, None), (200, Some(101)));
        assert_eq!(window(None, 1, 0, None), (0, None));
        assert_eq!(window(Some(100), 0, 0, None), (0, Some(101)));
    }

    #[test]
    fn the_limit_of_the_query_caps_the_pages() {
        assert_eq!(window(Some(100), 1, 0, Some(5)), (0, Some(5)));
        assert_eq!(window(None, 1, 0, Some(5)), (0, Some(5)));
        assert_eq!(window(Some(10), 1, 0, Some(25)), (0, Some(11)));
        assert_eq!(window(Some(10), 3, 0, Some(25)), (20, Some(5)));
        // Past the end: zero documents, never "no limit".
        assert_eq!(window(Some(10), 4, 0, Some(25)), (30, Some(0)));
    }

    #[test]
    fn the_skip_of_the_query_is_added_to_the_page_offset() {
        assert_eq!(window(Some(10), 2, 7, None), (17, Some(11)));
        assert_eq!(window(None, 1, 7, Some(3)), (7, Some(3)));
    }

    #[test]
    fn deep_pages_do_not_overflow() {
        assert_eq!(
            window(Some(u32::MAX), u32::MAX, 0, None).0,
            (u64::from(u32::MAX) - 1) * u64::from(u32::MAX)
        );
    }

    fn assert_kind(kind: &str, queries: &[&str]) {
        for query in queries {
            assert_eq!(classify_query(query), kind, "{query}");
            // The protected execution accepts exactly what is called a read.
            assert_eq!(
                parse_read_only_statement(query).is_ok(),
                kind == "select",
                "{query}"
            );
        }
    }

    #[test]
    fn reads_are_classified_as_select() {
        assert_kind(
            "select",
            &[
                "db.users.find()",
                "db.users.find({ status: 'active' })",
                "db.users.find({\"age\": {\"$gt\": 18}}, {\"name\": 1}).sort({\"age\": -1}).limit(5);",
                "// who is active\ndb.users.find({\"active\": true})",
                "db.users.findOne({\"note\": \"$out\"})",
                "db.users.count({})",
                "db.users.countDocuments({\"role\": \"admin\"})",
                "db.users.estimatedDocumentCount()",
                "SELECT * FROM \"users\"",
                "select * from users;",
            ],
        );
    }

    #[test]
    fn aggregations_made_of_reading_stages_are_select() {
        assert_kind(
            "select",
            &[
                "db.orders.aggregate([])",
                "db.orders.aggregate([{\"$match\": {\"a\": 1}}, {\"$group\": {\"_id\": \"$b\", \"n\": {\"$sum\": 1}}}, {\"$sort\": {\"n\": -1}}]).toArray()",
                "db.orders.aggregate([{\"$lookup\": {\"from\": \"u\", \"pipeline\": [{\"$match\": {}}], \"as\": \"u\"}}])",
                "db.orders.aggregate([{\"$unionWith\": \"old\"}])",
                "db.orders.aggregate([{\"$unionWith\": {\"coll\": \"old\", \"pipeline\": [{\"$limit\": 1}]}}])",
                "db.orders.aggregate([{\"$facet\": {\"a\": [{\"$count\": \"n\"}], \"b\": [{\"$limit\": 1}]}}])",
                "db.orders.aggregate([{\"$set\": {\"all\": {\"$mergeObjects\": [\"$a\", \"$b\"]}}}])",
            ],
        );
    }

    #[test]
    fn aggregations_that_write_a_collection_are_writes() {
        assert_kind(
            "write",
            &[
                "db.orders.aggregate([{\"$match\": {}}, {\"$out\": \"copy\"}])",
                "db.orders.aggregate([{\"$merge\": {\"into\": \"copy\"}}])",
                "db.orders.aggregate([{\"\\u0024out\": \"copy\"}])",
            ],
        );
    }

    #[test]
    fn aggregations_the_driver_does_not_know_to_be_reads_are_unknown() {
        assert_kind(
            "unknown",
            &[
                "db.orders.aggregate([{\"$someFutureStage\": {}}])",
                "db.orders.aggregate([{\"$changeStream\": {}}])",
                "db.orders.aggregate([{\"$match\": {}, \"$out\": \"copy\"}])",
                "db.orders.aggregate([{}])",
                "db.orders.aggregate([{\"$lookup\": {\"from\": \"u\", \"pipeline\": [{\"$out\": \"x\"}], \"as\": \"u\"}}])",
                "db.orders.aggregate([{\"$unionWith\": {\"coll\": \"u\", \"pipeline\": [{\"$merge\": \"x\"}]}}])",
                "db.orders.aggregate([{\"$facet\": {\"a\": [{\"$out\": \"x\"}]}}])",
                "db.orders.aggregate([{\"$facet\": {\"a\": \"not a pipeline\"}}])",
            ],
        );
    }

    #[test]
    fn server_side_javascript_is_not_trusted_as_a_read() {
        assert_kind(
            "unknown",
            &[
                "db.users.find({\"$where\": \"sleep(1000)\"})",
                "db.users.find({}).sort({\"$where\": \"1\"})",
                "db.users.find({}).sort({\"a\": {\"$function\": {\"body\": \"f\"}}})",
                "db.users.countDocuments({\"$or\": [{\"$where\": \"true\"}]})",
                "db.users.find({}, {\"x\": {\"$function\": {\"body\": \"f\", \"args\": [], \"lang\": \"js\"}}})",
                "db.users.aggregate([{\"$group\": {\"_id\": null, \"x\": {\"$accumulator\": {}}}}])",
            ],
        );
    }

    #[test]
    fn the_shell_syntax_does_not_change_what_is_a_read() {
        assert_kind(
            "select",
            &[
                "db.users.find({ _id: ObjectId('65f0c0ffee0123456789abcd') })",
                "db.users.find({ at: { $gte: ISODate('2026-01-01') } }, { name: 1 }).sort({ at: -1 })",
                "db.users.find({ name: /^ana/i, note: '$where' })",
                "db.users.countDocuments({ role: 'admin', })",
                "db.users.aggregate([{ $match: { note: 'use $out, or $merge' } }, { $limit: 5 }])",
            ],
        );
        assert_kind(
            "write",
            &[
                "db.users.aggregate([{ $out: 'copy' }])",
                "db.users.aggregate([{ $match: { a: /x/ } }, { '$merge': { into: 'copy' } }])",
                r"db.users.aggregate([{ '$\u006fut': 'copy' }])",
                "db.users.aggregate([/* { $limit: 1 } */ { $out: 'copy' }])",
                "db.users.deleteMany({ at: { $lt: ISODate('2026-01-01') } })",
            ],
        );
        assert_kind(
            "unknown",
            &[
                "db.users.find({ $where: 'sleep(1000)' })",
                "db.users.find({ '$where': 'sleep(1000)' })",
                r"db.users.find({ '$wh\u0065re': 'sleep(1000)' })",
                "db.users.find({ /* note */ $where: 'sleep(1000)' })",
                "db.users.find({ $where: { $code: 'sleep(1000)' } })",
                "db.users.find({ $or: [{ a: 1 }, { $where: 'sleep(1000)' }] })",
                // A quote in a string or a regular expression hides nothing.
                "db.users.find({ a: '\"' }, { $where: 'sleep(1000)' })",
                "db.users.find({ a: /[\"')]/, $where: 'sleep(1000)' })",
                "db.users.find({ $expr: { $function: { body: 'f', args: [], lang: 'js' } } })",
                "db.users.aggregate([{ $facet: { a: [{ $out: 'copy' }] } }])",
                "db.users.aggregate([{ $lookup: { from: 'b', as: 'c', pipeline: [{ $merge: 'd' }] } }])",
                "db.users.find({ a: 'x' }); db.users.drop()",
                "db.users.find({ at: ISODate('nope') })",
            ],
        );
    }

    #[test]
    fn data_changes_are_writes() {
        assert_kind(
            "write",
            &[
                "db.users.insertOne({\"a\": 1})",
                "db.users.insertMany([{\"a\": 1}])",
                "db.users.updateOne({}, {\"$set\": {\"a\": 1}})",
                "db.users.updateMany({}, {\"$set\": {\"a\": 1}})",
                "db.users.replaceOne({}, {\"a\": 1})",
                "db.users.deleteOne({})",
                "db.users.deleteMany({})",
            ],
        );
    }

    #[test]
    fn structure_changes_are_ddl() {
        assert_kind(
            "ddl",
            &[
                "db.createCollection(\"orders\")",
                "db.users.createIndex({\"a\": 1})",
                "db.users.dropIndex(\"a_1\")",
                "db.users.drop()",
                "DROP TABLE \"users\"",
            ],
        );
    }

    #[test]
    fn anything_the_driver_cannot_read_is_unknown() {
        assert_kind(
            "unknown",
            &[
                "",
                "// only a comment",
                "db.users.find({}); db.users.drop()",
                "db.users.find({a: })",
                "db.users.find([])",
                "db.users.find({}",
                "db.users.aggregate({})",
                "db.users.mapReduce({})",
                "db.users.FIND({})",
                "SELECT * FROM users; DROP TABLE users",
                "DELETE FROM users",
                "SELECT 1",
                "hello",
            ],
        );
    }

    #[test]
    fn a_refused_statement_says_that_nothing_was_run() {
        let error = parse_read_only_statement("db.users.drop()").unwrap_err();
        assert!(error.contains("read-only"), "{error}");
    }

    #[test]
    fn the_manifest_declares_the_read_only_contract() {
        let manifest: JsonValue = serde_json::from_str(include_str!("../.tabularium")).unwrap();
        for capability in ["query_classification", "read_only_queries"] {
            assert_eq!(manifest["capabilities"][capability], true, "{capability}");
        }
    }

    #[test]
    fn arguments_that_would_be_ignored_are_rejected() {
        for query in [
            "db.x.find({}, {}, {\"hint\": \"a_1\"})",
            "db.x.countDocuments({}, {\"limit\": 5})",
            "db.x.estimatedDocumentCount({\"a\": 1})",
            "db.x.aggregate([], {\"collation\": {\"locale\": \"it\"}})",
            "db.x.insertOne({}, {\"writeConcern\": {\"w\": 0}})",
            "db.x.insertMany([], {\"ordered\": false})",
            "db.x.updateOne({}, {}, {\"upsertt\": true})",
            "db.x.updateMany({}, {}, {\"upsert\": \"yes\"})",
            "db.x.updateOne({}, {}, {\"arrayFilters\": {}})",
            "db.x.replaceOne({}, {}, {\"arrayFilters\": []})",
            "db.x.deleteOne({}, {\"collation\": {}})",
            "db.x.deleteMany({\"a\": 1}, {\"b\": 1})",
            "db.x.drop({\"writeConcern\": {}})",
        ] {
            let error = parse_statement(query).expect_err(query);
            assert!(error.contains("Nothing was run"), "{query}: {error}");
            assert_eq!(classify_query(query), "unknown", "{query}");
        }
    }

    #[test]
    fn empty_trailing_arguments_ask_for_nothing_and_are_accepted() {
        for query in [
            "db.x.find({}, {}, {})",
            "db.x.countDocuments({}, {})",
            "db.x.estimatedDocumentCount({})",
            "db.x.aggregate([], {})",
            "db.x.updateOne({}, {\"$set\": {\"a\": 1}}, {})",
        ] {
            assert!(parse_statement(query).is_ok(), "{query}");
        }
    }

    #[test]
    fn update_options_are_read() {
        let args =
            shell("db.x.updateOne({}, {}, {\"upsert\": true, \"arrayFilters\": [{\"i.a\": 1}]})")
                .args;
        let options = parse_update_options(args.get(2), true).unwrap();
        assert_eq!(options.upsert, Some(true));
        assert_eq!(options.array_filters, Some(vec![doc! { "i.a": 1_i64 }]));

        assert_eq!(
            parse_update_options(None, true).unwrap(),
            UpdateChoices::default()
        );
    }

    #[test]
    fn aggregate_accepts_allow_disk_use() {
        let query = "db.x.aggregate([], {\"allowDiskUse\": true})";
        assert_eq!(classify_query(query), "select");
        assert_eq!(
            parse_allow_disk_use(shell(query).args.get(1)),
            Ok(Some(true))
        );
    }

    #[test]
    fn a_find_one_projection_is_checked_like_the_one_of_find() {
        assert_kind("select", &["db.x.findOne({}, {\"a\": 1})"]);
        assert_kind(
            "unknown",
            &[
                "db.x.findOne({}, {\"a\": {\"$function\": {}}})",
                "db.x.findOne({}, [])",
            ],
        );
    }

    #[test]
    fn a_result_page_is_cut_by_the_server() {
        let pipeline = vec![doc! { "$sort": { "n": 1 } }];
        assert_eq!(
            page_pipeline(pipeline.clone(), Some(100), 1),
            [doc! { "$sort": { "n": 1 } }, doc! { "$limit": 101_i64 }]
        );
        assert_eq!(
            page_pipeline(pipeline, Some(100), 3),
            [
                doc! { "$sort": { "n": 1 } },
                doc! { "$skip": 200_i64 },
                doc! { "$limit": 101_i64 },
            ]
        );
    }

    #[test]
    fn page_zero_is_the_first_page() {
        assert_eq!(
            page_pipeline(vec![], Some(10), 0),
            [doc! { "$limit": 11_i64 }]
        );
    }

    #[test]
    fn an_unpaged_aggregation_is_left_alone() {
        let pipeline = vec![doc! { "$match": {} }];
        assert_eq!(page_pipeline(pipeline.clone(), None, 1), pipeline);
    }

    #[test]
    fn nothing_is_added_after_a_stage_that_must_be_last() {
        for last in [doc! { "$out": "copy" }, doc! { "$merge": "copy" }] {
            let pipeline = vec![doc! { "$match": {} }, last];
            assert_eq!(page_pipeline(pipeline.clone(), Some(100), 1), pipeline);
        }
    }

    #[test]
    fn the_total_is_known_only_on_the_last_page() {
        assert_eq!(known_total(Some(10), 1, 10, true), None);
        assert_eq!(known_total(Some(10), 1, 4, false), Some(4));
        assert_eq!(known_total(Some(10), 1, 0, false), Some(0));
        assert_eq!(known_total(Some(10), 3, 4, false), Some(24));
        // An empty page past the end says nothing about where the end is.
        assert_eq!(known_total(Some(10), 3, 0, false), None);
        assert_eq!(known_total(None, 1, 7, false), Some(7));
    }
}
