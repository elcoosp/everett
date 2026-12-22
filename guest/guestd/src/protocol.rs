//! Framed JSON protocol between the host (everettd/everett-host) and guestd.
//!
//! Framing: 4-byte little-endian u32 length prefix followed by that many bytes
//! of a JSON message. Maximum message size is 16 MiB.
//!
//! Request (host -> guest):
//!   {"id": <u64>, "op": "exec",   "argv": [...], "env": {...}, "cwd": "?", "timeout_ms": ?}
//!   {"id": <u64>, "op": "health"}
//!   {"id": <u64>, "op": "reseed", "seed": <u64>}
//!   {"id": <u64>, "op": "clock",  "action": "read" | "set_monotonic", "value_ns": ?}
//!
//! Response (guest -> host):
//!   {"id": <u64>, "ok": true,  "result": <op-specific JSON>}
//!   {"id": <u64>, "ok": false, "error": "<message>"}
//!
//! The host deserializes `result` into the typed result for the op.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const MAX_FRAME: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum Request {
    Exec {
        id: u64,
        argv: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    Health { id: u64 },
    Reseed { id: u64, seed: u64 },
    Clock {
        id: u64,
        action: ClockAction,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_ns: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ClockAction {
    Read,
    SetMonotonic,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub id: u64,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Response {
    pub fn ok(id: u64, result: impl Serialize) -> Response {
        Response {
            id,
            ok: true,
            result: Some(serde_json::to_value(result).expect("serialize result")),
            error: None,
        }
    }

    pub fn err(id: u64, error: impl AsRef<str>) -> Response {
        Response {
            id,
            ok: false,
            result: None,
            error: Some(error.as_ref().to_string()),
        }
    }
}

// Typed results (guest builds these; host deserializes them from `result`).

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResult {
    pub ok: bool,
    pub pid: u32,
    pub uptime_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReseedResult {
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClockResult {
    pub monotonic_ns: u64,
}
