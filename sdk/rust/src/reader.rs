use super::{decode, encode, Error, QueryResult, Result, RhizaBuffer, RhizaReader};
use super::{managed_request_selector, ManagedKVRead, ManagedRequestStatus, MutationKind};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// Trusted JSON object matching Go's rhiza.ManagedReplicaConfig, including
/// the immutable voter profile. Do not log it: it contains credentials.
#[derive(Clone, Deserialize, Serialize)]
#[serde(transparent)]
pub struct ManagedReplicaConfig(Map<String, Value>);

impl ManagedReplicaConfig {
    pub fn from_json(config: &[u8]) -> Result<Self> {
        serde_json::from_slice(config).map_err(|_| Error {
            code: "invalid_request".into(),
            message: "invalid managed reader configuration".into(),
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ReplicaStatus {
    pub mode: String,
    pub source: String,
    pub applied_slot: u64,
    pub source_tip: u64,
    pub lag_slots: u64,
    pub last_sync: String,
    pub last_error: String,
    pub checkpoint_base_slot: u64,
    pub checkpoint_root_hash: String,
    pub checkpoint_state_hash: String,
    pub checkpoint_prefix_hash: String,
    pub recovery_pins_created: u64,
    pub recovery_pins_released: u64,
}

/// A permanent nonvoting managed reader. SQL queries are local and may be
/// stale. Background synchronization starts on open and stops on close/drop.
///
/// ```compile_fail
/// fn write(r: &rhizadb::ManagedReadReplica) {
///     r.execute("DELETE FROM accounts", serde_json::json!([]));
/// }
/// ```
pub struct ManagedReadReplica {
    handle: u64,
}

fn invoke<T: DeserializeOwned>(handle: u64, operation: &str, request: Value) -> Result<T> {
    let mut input = encode(json!({"operation":operation, "request":request}))?;
    let mut len = 0;
    // Go copies input during this call. decode takes ownership of the native
    // allocation via BufferGuard and releases it even on a malformed response.
    let data = unsafe { RhizaReader(handle, input.as_mut_ptr().cast(), input.len(), &mut len) };
    decode(RhizaBuffer { data, len })
}

impl ManagedReadReplica {
    pub fn open(config: ManagedReplicaConfig) -> Result<Self> {
        let handle = invoke(0, "open", Value::Object(config.0))?;
        Ok(Self { handle })
    }

    pub fn ready(&self) -> Result<bool> {
        invoke(self.handle, "ready", json!({}))
    }

    pub fn status(&self) -> Result<ReplicaStatus> {
        invoke(self.handle, "status", json!({}))
    }

    pub fn sync(&self) -> Result<()> {
        invoke(self.handle, "sync", json!({}))
    }

    pub fn query(&self, sql: &str, args: Value) -> Result<QueryResult> {
        invoke(
            self.handle,
            "query",
            json!({"sql":sql, "args":args, "consistency":"local"}),
        )
    }

    /// Reads the local materialized value without contacting a voter.
    pub fn kv_get(&self, key: &[u8]) -> Result<ManagedKVRead> {
        let wire = invoke(
            self.handle,
            "kv_get",
            json!({"key_b64":STANDARD.encode(key)}),
        )?;
        ManagedKVRead::from_wire(wire)
    }

    /// Local SQL or KV receipt observation, not a retry permit or a fresh ACK.
    pub fn request_status(
        &self,
        kind: MutationKind,
        request_id: &[u8],
    ) -> Result<ManagedRequestStatus> {
        let wire = invoke(
            self.handle,
            "request_status",
            managed_request_selector(kind, request_id),
        )?;
        ManagedRequestStatus::from_wire(kind, wire)
    }

    pub fn close(&mut self) -> Result<()> {
        if self.handle == 0 {
            return Ok(());
        }
        invoke(std::mem::take(&mut self.handle), "close", json!({}))
    }
}

impl Drop for ManagedReadReplica {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
