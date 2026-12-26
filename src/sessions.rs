//! MongoDB server session inspection and operation cancellation/termination
//! (`list_server_sessions`, `cancel_server_session`, and
//! `terminate_server_session`).
//!
//! Uses MongoDB's `admin` commands `{ currentOp: 1, active: true }` and
//! `{ killOp: 1, op: <opid> }`.

use bson::{doc, Bson, Document};
use mongodb::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};

use crate::safe_mongo_error;

const OBSERVER_COMMENT: &str = "__tabularis_list_server_sessions__";

/// Unique `appName` stamped onto this plugin process's MongoDB connections so
/// `list_server_sessions` can flag our own operations with `is_current: true`.
pub(crate) fn plugin_app_name() -> String {
    format!("tabularis-mongodb-plugin-{}", std::process::id())
}

/// Active MongoDB operation mapped to the Tabularis host `ServerSession` contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSession {
    pub id: String,
    pub user: String,
    pub host: Option<String>,
    pub database: Option<String>,
    pub command: Option<String>,
    pub duration_ms: Option<u64>,
    pub state: Option<String>,
    pub query: Option<String>,
    #[serde(default)]
    pub is_current: bool,
}

/// Validated MongoDB `opid` for `killOp`: either a positive integer (standalone
/// / replica set) or `<shard>:<positive_int>` (sharded `mongos` cluster).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MongoOpId {
    Numeric(i64),
    Sharded(String),
}

impl MongoOpId {
    pub(crate) fn to_bson(&self) -> Bson {
        match self {
            MongoOpId::Numeric(n) => Bson::Int64(*n),
            MongoOpId::Sharded(s) => Bson::String(s.clone()),
        }
    }
}

pub(crate) fn parse_mongo_op_id(session_id: &str) -> Result<MongoOpId, String> {
    let trimmed = session_id.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(format!("Invalid MongoDB operation ID: '{session_id}'"));
    }

    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let id = trimmed
            .parse::<i64>()
            .map_err(|_| format!("Invalid MongoDB operation ID: '{session_id}'"))?;
        if id <= 0 {
            return Err(format!("Invalid MongoDB operation ID: '{session_id}'"));
        }
        return Ok(MongoOpId::Numeric(id));
    }

    if let Some((shard, num)) = trimmed.split_once(':') {
        let valid_shard = !shard.is_empty()
            && shard
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
        let valid_num = !num.is_empty()
            && num.bytes().all(|b| b.is_ascii_digit())
            && num.parse::<i64>().is_ok_and(|n| n > 0);
        if valid_shard && valid_num {
            return Ok(MongoOpId::Sharded(trimmed.to_string()));
        }
    }

    Err(format!("Invalid MongoDB operation ID: '{session_id}'"))
}

pub(crate) fn extract_op_id_param(params: &JsonValue) -> Result<MongoOpId, String> {
    let raw = params
        .get("session_id")
        .or_else(|| params.get("sessionId"))
        .and_then(JsonValue::as_str)
        .ok_or_else(|| "Missing required parameter 'session_id'".to_string())?;
    parse_mongo_op_id(raw)
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn format_opid(doc: &Document) -> Option<String> {
    match doc.get("opid")? {
        Bson::Int32(n) => Some(n.to_string()),
        Bson::Int64(n) => Some(n.to_string()),
        Bson::String(s) => non_empty(Some(s)),
        _ => None,
    }
}

fn extract_user(doc: &Document) -> String {
    doc.get_array("effectiveUsers")
        .ok()
        .and_then(|users| users.first())
        .and_then(Bson::as_document)
        .and_then(|u| u.get_str("user").ok())
        .map(|u| u.trim().to_owned())
        .unwrap_or_default()
}

fn extract_database(doc: &Document) -> Option<String> {
    if let Ok(cmd) = doc.get_document("command") {
        if let Some(db) = non_empty(cmd.get_str("$db").ok()) {
            return Some(db);
        }
    }
    let ns = non_empty(doc.get_str("ns").ok())?;
    let db = ns.split('.').next().unwrap_or("");
    non_empty(Some(db))
}

fn extract_duration_ms(doc: &Document) -> Option<u64> {
    if let Some(micros) = doc
        .get("microsecs_running")
        .and_then(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))
    {
        return u64::try_from(micros.max(0) / 1000).ok();
    }
    if let Some(secs) = doc
        .get("secs_running")
        .and_then(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))
    {
        return u64::try_from(secs.max(0))
            .ok()
            .map(|s| s.saturating_mul(1000));
    }
    None
}

fn is_internal_or_monitoring_op(doc: &Document) -> bool {
    let Ok(cmd) = doc.get_document("command") else {
        return false;
    };
    if cmd.get_str("comment").ok() == Some(OBSERVER_COMMENT) {
        return true;
    }
    cmd.contains_key("currentOp")
        || cmd.contains_key("hello")
        || cmd.contains_key("isMaster")
        || cmd.contains_key("ismaster")
}

pub(crate) fn map_inprog_doc(doc: &Document, own_app_name: Option<&str>) -> Option<ServerSession> {
    if is_internal_or_monitoring_op(doc) {
        return None;
    }
    // Internal server threads (FTDC, oplog applier, TTL monitor, etc.) have no
    // client address; exclude them so users cannot attempt to stop them.
    let host = non_empty(doc.get_str("client").ok())
        .or_else(|| non_empty(doc.get_str("client_s").ok()))?;
    let id = format_opid(doc)?;
    let active = doc.get_bool("active").unwrap_or(false);
    let waiting_for_lock = doc.get_bool("waitingForLock").unwrap_or(false);
    let op = non_empty(doc.get_str("op").ok());
    let is_active_op = active
        && op
            .as_deref()
            .is_none_or(|o| !o.eq_ignore_ascii_case("none"));

    let command = if is_active_op {
        op.or_else(|| Some("command".to_string()))
    } else {
        None
    };

    let state = if waiting_for_lock {
        Some("waiting for lock".to_string())
    } else if is_active_op {
        Some("active".to_string())
    } else {
        Some("idle".to_string())
    };

    let query = if is_active_op {
        doc.get_document("command")
            .ok()
            .filter(|cmd| !cmd.is_empty())
            .and_then(|cmd| serde_json::to_string(&Bson::Document(cmd.clone())).ok())
    } else {
        None
    };

    let is_current =
        own_app_name.is_some_and(|expected| doc.get_str("appName").ok() == Some(expected));

    Some(ServerSession {
        id,
        user: extract_user(doc),
        host: Some(host),
        database: extract_database(doc),
        command,
        duration_ms: extract_duration_ms(doc),
        state,
        query,
        is_current,
    })
}

pub(crate) fn map_current_op_response(
    response: &Document,
    own_app_name: Option<&str>,
) -> Vec<ServerSession> {
    let Ok(inprog) = response.get_array("inprog") else {
        return Vec::new();
    };
    let mut sessions: Vec<ServerSession> = inprog
        .iter()
        .filter_map(Bson::as_document)
        .filter_map(|doc| map_inprog_doc(doc, own_app_name))
        .collect();
    sessions.sort_by(|a, b| {
        b.duration_ms
            .cmp(&a.duration_ms)
            .then_with(|| a.id.cmp(&b.id))
    });
    sessions
}

pub async fn list_server_sessions(
    client: &Client,
    own_app_name: Option<&str>,
) -> Result<JsonValue, String> {
    let cmd = doc! {
        "currentOp": 1,
        "active": true,
        "comment": OBSERVER_COMMENT,
    };
    let response = client
        .database("admin")
        .run_command(cmd)
        .await
        .map_err(safe_mongo_error)?;
    let sessions = map_current_op_response(&response, own_app_name);
    serde_json::to_value(sessions).map_err(|e| format!("Failed to serialize sessions: {e}"))
}

pub async fn kill_server_session(client: &Client, op_id: &MongoOpId) -> Result<JsonValue, String> {
    let cmd = doc! {
        "killOp": 1,
        "op": op_id.to_bson(),
    };
    client
        .database("admin")
        .run_command(cmd)
        .await
        .map_err(safe_mongo_error)?;
    Ok(json!(null))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_numeric_and_sharded_mongo_op_ids() {
        assert_eq!(
            parse_mongo_op_id("12345").unwrap(),
            MongoOpId::Numeric(12345)
        );
        assert_eq!(
            parse_mongo_op_id(" 9876543210 ").unwrap(),
            MongoOpId::Numeric(9_876_543_210)
        );
        assert_eq!(
            parse_mongo_op_id("shard01:4201").unwrap(),
            MongoOpId::Sharded("shard01:4201".to_string())
        );
    }

    #[test]
    fn rejects_invalid_mongo_op_ids() {
        for bad in [
            "",
            "   ",
            "0",
            "-5",
            "shard01:0",
            "shard01:-1",
            "shard01:abc",
            ":123",
            "shard$bad:123",
            "123; drop",
        ] {
            assert!(
                parse_mongo_op_id(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn maps_current_op_response_excludes_internal_monitoring_and_marks_current() {
        let own_app = "tabularis-mongodb-plugin-999";
        let response = doc! {
            "inprog": [
                {
                    "opid": 100,
                    "active": true,
                    "op": "command",
                    "ns": "admin.$cmd",
                    "client": "127.0.0.1:50000",
                    "appName": own_app,
                    "microsecs_running": 1500_i64,
                    "command": { "currentOp": 1, "active": true, "comment": OBSERVER_COMMENT }
                },
                {
                    "opid": 101,
                    "active": true,
                    "op": "command",
                    "ns": "admin.$cmd",
                    "client": "127.0.0.1:50001",
                    "appName": own_app,
                    "command": { "hello": 1, "maxAwaitTimeMS": 10000 }
                },
                {
                    "opid": 102,
                    "active": true,
                    "op": "none",
                    "desc": "OplogApplier-0",
                    "ns": "local.oplog.rs"
                },
                {
                    "opid": 200,
                    "active": true,
                    "waitingForLock": true,
                    "op": "query",
                    "ns": "shop.orders",
                    "client": "10.0.0.5:54321",
                    "effectiveUsers": [{ "user": "alice", "db": "admin" }],
                    "microsecs_running": 2_500_000_i64,
                    "command": { "find": "orders", "$db": "shop" }
                },
                {
                    "opid": 250,
                    "active": true,
                    "op": "query",
                    "ns": "shop.users",
                    "client": "127.0.0.1:54325",
                    "appName": own_app,
                    "microsecs_running": 1_000_000_i64,
                    "command": { "find": "users", "$db": "shop" }
                },
                {
                    "opid": "shard01:300",
                    "active": false,
                    "op": "none",
                    "ns": "shop.orders",
                    "client": "10.0.0.6:54322",
                    "command": { "find": "stale" }
                }
            ]
        };

        let sessions = map_current_op_response(&response, Some(own_app));
        assert_eq!(sessions.len(), 3);

        assert_eq!(sessions[0].id, "200");
        assert_eq!(sessions[0].user, "alice");
        assert_eq!(sessions[0].host.as_deref(), Some("10.0.0.5:54321"));
        assert_eq!(sessions[0].database.as_deref(), Some("shop"));
        assert_eq!(sessions[0].command.as_deref(), Some("query"));
        assert_eq!(sessions[0].state.as_deref(), Some("waiting for lock"));
        assert_eq!(sessions[0].duration_ms, Some(2500));
        assert!(sessions[0].query.as_deref().unwrap().contains("orders"));
        assert!(!sessions[0].is_current);

        // Plugin's own non-monitoring operation is marked is_current=true.
        assert_eq!(sessions[1].id, "250");
        assert!(sessions[1].is_current);

        // Idle op has command=None and query=None so Active-only filter excludes it.
        assert_eq!(sessions[2].id, "shard01:300");
        assert_eq!(sessions[2].command, None);
        assert_eq!(sessions[2].query, None);
        assert_eq!(sessions[2].state.as_deref(), Some("idle"));
        assert!(!sessions[2].is_current);
    }

    #[test]
    fn manifest_declares_server_sessions_capability() {
        let manifest: JsonValue =
            serde_json::from_str(include_str!("../.tabularium")).expect("valid .tabularium");
        assert_eq!(manifest["capabilities"]["server_sessions"], json!(true));
        assert_eq!(
            manifest["capabilities"]["server_session_cancel"],
            json!(true)
        );
    }
}
