//! Synchronous embedded access to Rhiza. For async applications, call this SDK from
//! the runtime's blocking facility (for example, `tokio::task::spawn_blocking`).

use std::{ffi::c_void, fmt, path::Path};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};

mod app;
pub use app::{App, AppEphemeralSubscription, AppTipSubscription};
mod guard;
pub use guard::GuardProbeResponse;
mod reader;
pub use reader::{ManagedReadReplica, ManagedReplicaConfig, ReplicaStatus};
mod managed_graph;
pub use managed_graph::{
    ManagedGraphCommand, ManagedGraphEvent, ManagedGraphOffset, ManagedGraphOffsetRead,
    ManagedGraphReceipt, ManagedGraphStreamRead, ManagedGraphStreamRecord,
    ManagedGraphStreamRequest, ManagedGraphTrim, ManagedGraphValue,
};

const MAX_INPUT_BYTES: usize = 16 << 20;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;

#[repr(C)]
#[derive(Clone, Copy)]
struct RhizaBuffer {
    data: *mut c_void,
    len: usize,
}

extern "C" {
    fn RhizaReader(handle: u64, data: *mut c_void, len: usize, size: *mut usize) -> *mut c_void;
    fn RhizaOpen(data: *mut c_void, len: usize) -> RhizaBuffer;
    fn RhizaOpenManaged(data: *mut c_void, len: usize) -> RhizaBuffer;
    fn RhizaOpenFromEnv() -> RhizaBuffer;
    fn RhizaCall(handle: u64, data: *mut c_void, len: usize, timeout_ms: u64) -> RhizaBuffer;
    fn RhizaStartOperator(handle: u64, address: *mut c_void, len: usize) -> RhizaBuffer;
    fn RhizaClose(handle: u64) -> RhizaBuffer;
    fn RhizaFree(buffer: RhizaBuffer);
}

/// An error returned by Rhiza. `code` preserves transport-independent Go API
/// semantics, including `commit_unknown`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Error {
    pub code: String,
    pub message: String,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Error {}

type Result<T> = std::result::Result<T, Error>;

/// The authoritative original's namespace, not a permission to retry it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MutationKind {
    Sql,
    Kv,
    Graph,
}
impl MutationKind {
    fn wire(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Kv => "kv",
            Self::Graph => "graph",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MutationContext {
    kind: MutationKind,
    request_id: Vec<u8>,
    slot: u64,
    retry_through_slot: u64,
}
impl MutationContext {
    pub fn kind(&self) -> MutationKind {
        self.kind
    }
    pub fn request_id(&self) -> &[u8] {
        &self.request_id
    }
    pub fn slot(&self) -> u64 {
        self.slot
    }
    pub fn retry_through_slot(&self) -> u64 {
        self.retry_through_slot
    }
}

/// Preserves a captured original identity without changing the existing Error
/// struct. Missing context, including on commit_unknown, never permits retry.
#[derive(Clone, Debug)]
pub struct ManagedMutationError {
    error: Error,
    context: Option<MutationContext>,
}
impl ManagedMutationError {
    pub fn error(&self) -> &Error {
        &self.error
    }
    pub fn mutation_context(&self) -> Option<&MutationContext> {
        self.context.as_ref()
    }
    pub fn into_error(self) -> Error {
        self.error
    }
}
impl From<Error> for ManagedMutationError {
    fn from(error: Error) -> Self {
        Self {
            error,
            context: None,
        }
    }
}
impl fmt::Display for ManagedMutationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}
impl std::error::Error for ManagedMutationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// All caller intent fields are retained, including fields ignored by an
/// operation. None and Some(empty) remain distinct on the original wire.
#[derive(Clone, Debug)]
pub struct ManagedKVRequest {
    pub request_id: Vec<u8>,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub expected: Option<Vec<u8>>,
    pub expected_exists: bool,
    pub ttl_ms: i64,
}
impl ManagedKVRequest {
    fn wire(&self, operation: &str) -> Value {
        json!({"request_id_b64": STANDARD.encode(&self.request_id), "operation": operation,
            "key_b64": STANDARD.encode(&self.key), "value": self.value.as_ref().map(|v| STANDARD.encode(v)),
            "expected": self.expected.as_ref().map(|v| STANDARD.encode(v)),
            "expected_exists": self.expected_exists, "ttl_ms": self.ttl_ms})
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct ManagedKVReceipt {
    pub slot: u64,
    pub status: String,
    pub applied: bool,
    pub error_code: Option<String>,
    pub retry_through_slot: Option<u64>,
}
impl ManagedKVReceipt {
    pub fn require_committed(&self) -> Result<()> {
        if self.status == "committed" {
            return Ok(());
        }
        Err(Error {
            code: self
                .error_code
                .clone()
                .unwrap_or_else(|| self.status.clone()),
            message: "managed KV mutation is not committed".into(),
        })
    }
}

#[derive(Clone, Debug)]
pub struct ManagedKVRead {
    pub found: bool,
    pub value: Option<Vec<u8>>,
    pub applied_slot: u64,
    pub consensus_tip: u64,
}
#[derive(Clone, Debug)]
pub enum ManagedRequestReceipt {
    Sql(MutationReceipt),
    Kv(ManagedKVReceipt),
    Graph(ManagedGraphReceipt),
}
#[derive(Clone, Debug)]
pub struct ManagedRequestStatus {
    pub state: String,
    pub tip: u64,
    pub receipt: Option<ManagedRequestReceipt>,
}
#[derive(Clone, Debug)]
pub enum ManagedRecoveryResult {
    None,
    Sql {
        request_id: Vec<u8>,
        result: ExecuteReturningResult,
    },
    Kv {
        request_id: Vec<u8>,
        receipt: ManagedKVReceipt,
    },
    Graph {
        request_id: Vec<u8>,
        receipt: ManagedGraphReceipt,
    },
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum ManagedRecoveryWire {
    None,
    Sql {
        request_id_b64: String,
        sql: ExecuteReturningResult,
    },
    Kv {
        request_id_b64: String,
        kv: ManagedKVReceipt,
    },
    Graph {
        request_id_b64: String,
        graph: ManagedGraphReceipt,
    },
}
impl ManagedRecoveryWire {
    fn result(self) -> Result<ManagedRecoveryResult> {
        Ok(match self {
            Self::None => ManagedRecoveryResult::None,
            Self::Sql {
                request_id_b64,
                sql,
            } => ManagedRecoveryResult::Sql {
                request_id: managed_base64(&request_id_b64)?,
                result: sql,
            },
            Self::Kv { request_id_b64, kv } => ManagedRecoveryResult::Kv {
                request_id: managed_base64(&request_id_b64)?,
                receipt: kv,
            },
            Self::Graph {
                request_id_b64,
                graph,
            } => ManagedRecoveryResult::Graph {
                request_id: managed_base64(&request_id_b64)?,
                receipt: graph,
            },
        })
    }
}

fn managed_base64(value: &str) -> Result<Vec<u8>> {
    let decoded = STANDARD.decode(value).map_err(internal)?;
    if STANDARD.encode(&decoded) != value {
        return Err(internal("noncanonical managed base64"));
    }
    Ok(decoded)
}

/// JSON-backed Go `rhiza.Config`. Keys are Go exported field names such as
/// `DataDir`, `NodeID`, and `ObjStoreAccessKey`.
pub struct Config {
    fields: Map<String, Value>,
}
impl Config {
    /// Run without peer replication or peer/operator listeners. Object storage
    /// is optional and can be configured with Go fields via `set_option`.
    pub fn local(mut self) -> Self {
        self.fields.insert("Local".into(), Value::Bool(true));
        self
    }
    pub fn new(data_dir: impl AsRef<Path>) -> Self {
        let mut fields = Map::new();
        fields.insert(
            "DataDir".into(),
            Value::String(data_dir.as_ref().display().to_string()),
        );
        Self { fields }
    }
    pub fn node_id(mut self, value: impl Into<String>) -> Self {
        self.fields
            .insert("NodeID".into(), Value::String(value.into()));
        self
    }
    pub fn cluster_id(mut self, value: impl Into<String>) -> Self {
        self.fields
            .insert("ClusterID".into(), Value::String(value.into()));
        self
    }
    pub fn bind_addr(mut self, value: impl Into<String>) -> Self {
        self.fields
            .insert("BindAddr".into(), Value::String(value.into()));
        self
    }
    pub fn peer_addr(mut self, value: impl Into<String>) -> Self {
        self.fields
            .insert("PeerAddr".into(), Value::String(value.into()));
        self
    }
    /// Sets another documented Go config field. Unknown field names are rejected
    /// by the native bridge when the DB is opened.
    pub fn set_option(mut self, field: impl Into<String>, value: Value) -> Self {
        self.fields.insert(field.into(), value);
        self
    }
    fn into_json(self) -> Value {
        Value::Object(self.fields)
    }
}
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let fields: Vec<_> = self.fields.keys().collect();
        f.debug_struct("Config")
            .field("field_names", &fields)
            .finish()
    }
}

/// Paths for opening the verified in-cluster managed SQL runtime. Cluster and
/// Pod identity are read from the process environment by the native runtime.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ManagedOpenConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handoff_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair_handoff_file: Option<String>,
}
impl ManagedOpenConfig {
    pub fn runtime_profile(mut self, path: impl Into<String>) -> Self {
        self.runtime_profile = Some(path.into());
        self
    }
    pub fn identity_file(mut self, path: impl Into<String>) -> Self {
        self.identity_file = Some(path.into());
        self
    }
    pub fn handoff_file(mut self, path: impl Into<String>) -> Self {
        self.handoff_file = Some(path.into());
        self
    }
    pub fn repair_handoff_file(mut self, path: impl Into<String>) -> Self {
        self.repair_handoff_file = Some(path.into());
        self
    }
    fn into_json(self) -> Value {
        serde_json::to_value(self).expect("managed open config is serializable")
    }
}

/// An opened embedded database. It is not `Clone`; wrap it in `Arc` when a
/// shared handle is required. It is `Send + Sync` because the Go registry owns
/// the opaque handle and serializes lifetime transitions.
pub struct Db {
    handle: u64,
    closed: bool,
}
impl Db {
    pub fn open(config: Config) -> Result<Self> {
        let value = native_open(config.into_json())?;
        let handle = value
            .get("handle")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error {
                code: "invalid_response".into(),
                message: "open response has no handle".into(),
            })?;
        Ok(Self {
            handle,
            closed: false,
        })
    }
    /// Opens from the process `RHIZA_*` configuration used by the Rhiza server.
    /// Read the environment before starting this process; changes do not alter an
    /// already-open DB.
    pub fn open_from_env() -> Result<Self> {
        let value = native_open_from_env()?;
        let handle = value
            .get("handle")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error {
                code: "invalid_response".into(),
                message: "open response has no handle".into(),
            })?;
        Ok(Self {
            handle,
            closed: false,
        })
    }
    /// Starts a private recovery-only HTTP listener and returns its bound address.
    /// It serves recovery status and authenticated archive/membership operations;
    /// it is closed when this `Db` closes and cannot be started twice.
    pub fn start_operator(&mut self, address: &str) -> Result<String> {
        if self.closed {
            return Err(Error {
                code: "closed".into(),
                message: "Rhiza DB is closed".into(),
            });
        }
        native_start_operator(self.handle, address)
    }
    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        let result = native_close(self.handle);
        self.closed = true;
        result
    }
    pub fn call<T: DeserializeOwned>(&self, operation: &str, request: Value) -> Result<T> {
        self.call_timeout(operation, request, DEFAULT_TIMEOUT_MS)
    }
    pub fn call_with_durability<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        durability: WriteDurability,
    ) -> Result<T> {
        self.call_timeout_with_durability(operation, request, DEFAULT_TIMEOUT_MS, durability)
    }
    pub fn call_timeout<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        timeout_ms: u64,
    ) -> Result<T> {
        self.call_detailed(operation, request, timeout_ms, None)
            .map_err(ManagedMutationError::into_error)
    }
    pub fn call_timeout_with_durability<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        timeout_ms: u64,
        durability: WriteDurability,
    ) -> Result<T> {
        self.call_detailed(operation, request, timeout_ms, Some(durability))
            .map_err(ManagedMutationError::into_error)
    }
    fn call_detailed<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        timeout_ms: u64,
        durability: Option<WriteDurability>,
    ) -> std::result::Result<T, ManagedMutationError> {
        if self.closed {
            return Err(Error {
                code: "closed".into(),
                message: "Rhiza DB is closed".into(),
            }
            .into());
        }
        let mut envelope = json!({"operation": operation, "request": request});
        if let Some(mode) = durability {
            envelope["durability"] = Value::String(mode.as_wire().into());
        }
        native_call_detailed(self.handle, envelope, timeout_ms)
    }
    pub fn execute(&self, request_id: &str, sql: &str, args: Value) -> Result<MutationReceipt> {
        self.mutation("execute", request_id, sql, args, None)
    }
    pub fn execute_with_durability(
        &self,
        request_id: &str,
        sql: &str,
        args: Value,
        durability: WriteDurability,
    ) -> Result<MutationReceipt> {
        self.mutation("execute", request_id, sql, args, Some(durability))
    }
    pub fn execute_returning(
        &self,
        request_id: &str,
        sql: &str,
        args: Value,
    ) -> Result<ExecuteReturningResult> {
        self.call(
            "execute_returning",
            json!({"request_id":request_id,"sql":sql,"args":args}),
        )
    }
    pub fn execute_returning_with_durability(
        &self,
        request_id: &str,
        sql: &str,
        args: Value,
        durability: WriteDurability,
    ) -> Result<ExecuteReturningResult> {
        self.call_with_durability(
            "execute_returning",
            json!({"request_id":request_id,"sql":sql,"args":args}),
            durability,
        )
    }
    fn mutation(
        &self,
        operation: &str,
        request_id: &str,
        sql: &str,
        args: Value,
        durability: Option<WriteDurability>,
    ) -> Result<MutationReceipt> {
        let request = json!({"request_id":request_id,"sql":sql,"args":args});
        match durability {
            Some(mode) => self.call_with_durability(operation, request, mode),
            None => self.call(operation, request),
        }
    }
    pub fn query(&self, sql: &str, args: Value) -> Result<QueryResult> {
        self.call(
            "query",
            json!({"sql":sql,"args":args,"consistency":"local"}),
        )
    }
    pub fn kv_get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let response: KVGetResponse =
            self.call("kv_get", json!({"key":key,"consistency":"local"}))?;
        if !response.found {
            return Ok(None);
        }
        match response.value {
            Some(value) => STANDARD
                .decode(value)
                .map_err(|e| Error {
                    code: "invalid_response".into(),
                    message: e.to_string(),
                })
                .map(Some),
            None => Ok(Some(Vec::new())),
        }
    }
    pub fn kv_put(&self, request_id: &str, key: &str, value: &[u8]) -> Result<MutationReceipt> {
        self.kv_mutation("kv_put", request_id, key, value, None, None)
    }
    pub fn kv_put_with_durability(
        &self,
        request_id: &str,
        key: &str,
        value: &[u8],
        durability: WriteDurability,
    ) -> Result<MutationReceipt> {
        self.kv_mutation("kv_put", request_id, key, value, None, Some(durability))
    }
    pub fn kv_delete(&self, request_id: &str, key: &str) -> Result<MutationReceipt> {
        self.call("kv_delete", json!({"request_id":request_id,"key":key}))
    }
    pub fn kv_delete_with_durability(
        &self,
        request_id: &str,
        key: &str,
        durability: WriteDurability,
    ) -> Result<MutationReceipt> {
        self.call_with_durability(
            "kv_delete",
            json!({"request_id":request_id,"key":key}),
            durability,
        )
    }
    pub fn kv_cas(
        &self,
        request_id: &str,
        key: &str,
        expected: &[u8],
        value: &[u8],
    ) -> Result<MutationReceipt> {
        self.kv_mutation("kv_cas", request_id, key, value, Some(expected), None)
    }
    pub fn kv_cas_with_durability(
        &self,
        request_id: &str,
        key: &str,
        expected: &[u8],
        value: &[u8],
        durability: WriteDurability,
    ) -> Result<MutationReceipt> {
        self.kv_mutation(
            "kv_cas",
            request_id,
            key,
            value,
            Some(expected),
            Some(durability),
        )
    }
    fn kv_mutation(
        &self,
        operation: &str,
        request_id: &str,
        key: &str,
        value: &[u8],
        expected: Option<&[u8]>,
        durability: Option<WriteDurability>,
    ) -> Result<MutationReceipt> {
        let mut request = json!({"request_id":request_id,"key":key,"value":STANDARD.encode(value)});
        if let Some(expected) = expected {
            request["expected"] = Value::String(STANDARD.encode(expected));
            request["expected_exists"] = Value::Bool(true);
        }
        match durability {
            Some(mode) => self.call_with_durability(operation, request, mode),
            None => self.call(operation, request),
        }
    }
    pub fn graph_execute(
        &self,
        request_id: &str,
        cypher: &str,
        args: Value,
    ) -> Result<MutationReceipt> {
        self.call(
            "graph_execute",
            json!({"request_id":request_id,"cypher":cypher,"args":args}),
        )
    }
    pub fn graph_execute_with_durability(
        &self,
        request_id: &str,
        cypher: &str,
        args: Value,
        durability: WriteDurability,
    ) -> Result<MutationReceipt> {
        self.call_with_durability(
            "graph_execute",
            json!({"request_id":request_id,"cypher":cypher,"args":args}),
            durability,
        )
    }
    pub fn graph_query(&self, cypher: &str, args: Value) -> Result<QueryResult> {
        self.call("graph_query", graph_query_wire(cypher, args, "local", None))
    }
    /// Requires the exact local graph slot used by this read snapshot.
    pub fn graph_query_at(
        &self,
        cypher: &str,
        args: Value,
        require_applied_slot: u64,
    ) -> Result<QueryResult> {
        self.call(
            "graph_query",
            graph_query_wire(cypher, args, "local", Some(require_applied_slot)),
        )
    }
    pub fn graph_reachable(&self, request: GraphReachableRequest) -> Result<Value> {
        self.call(
            "graph_reachable",
            serde_json::to_value(request).map_err(internal)?,
        )
    }
    pub fn graph_reachable_directed(
        &self,
        request: GraphReachableRequest,
        direction: GraphReachableDirection,
    ) -> Result<Value> {
        self.call(
            "graph_reachable",
            graph_reachable_request_value(request, direction)?,
        )
    }
    pub fn request_status(&self, kind: &str, request_id: &str) -> Result<RequestStatus> {
        self.call(
            "request_status",
            json!({"kind":kind,"request_id":request_id}),
        )
    }
    pub fn ready(&self) -> Result<bool> {
        self.call("ready", json!({}))
    }
    pub fn object_store_stats(&self) -> Result<Value> {
        self.call("object_store_stats", json!({}))
    }
    /// Requests a membership configuration change (add or remove a voter/learner).
    pub fn change_membership(&self, change: &MembershipChange) -> Result<()> {
        self.call(
            "membership_change",
            serde_json::to_value(change).map_err(internal)?,
        )
    }
    /// Terminates a pending addition under its original voter quorum.
    pub fn abort_membership(&self, change: &MembershipChange) -> Result<()> {
        self.call(
            "membership_abort",
            serde_json::to_value(change).map_err(internal)?,
        )
    }
    /// Returns the current membership status of this node.
    pub fn membership_status(&self) -> Result<MembershipStatus> {
        self.call("membership_status", json!({}))
    }
    /// Publishes one replicated notification. `payload` is binary data, encoded
    /// as base64 through the same FFI JSON boundary as KV values.
    pub fn notify_publish(
        &self,
        request_id: &str,
        topic: &str,
        payload: &[u8],
    ) -> Result<MutationReceipt> {
        self.call(
            "notify_publish",
            json!({"request_id":request_id,"topic":topic,"payload":STANDARD.encode(payload)}),
        )
    }
    /// Starts a bounded, live notification subscription for this DB handle.
    pub fn notify_subscribe(&self, topic: &str) -> Result<NotificationSubscription<'_>> {
        let response: NotificationSubscriptionResponse =
            self.call("notify_subscribe", json!({"topic":topic}))?;
        Ok(NotificationSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Reports node-local notification deliveries dropped by saturated queues.
    pub fn notification_drops(&self) -> Result<u64> {
        self.call("notification_drops", json!({}))
    }
    /// Subscribes to local materializer tip advances with zero consensus or S3 overhead.
    pub fn watch_tip(&self) -> Result<TipSubscription<'_>> {
        let response: NotificationSubscriptionResponse = self.call("watch_tip", json!({}))?;
        Ok(TipSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Subscribes to local materializer tip advances filtered to one or more SQL tables.
    pub fn watch_tables(&self, tables: &[&str]) -> Result<TipSubscription<'_>> {
        let response: NotificationSubscriptionResponse =
            self.call("watch_tables", json!({"tables": tables}))?;
        Ok(TipSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Broadcasts a best-effort ephemeral message over QUIC with zero consensus or S3 overhead.
    pub fn ephemeral_publish(&self, topic: &str, payload: &[u8]) -> Result<()> {
        self.call(
            "ephemeral_publish",
            json!({"topic": topic, "payload": STANDARD.encode(payload)}),
        )
    }
    /// Starts a bounded, live subscription for ephemeral pub/sub messages on `topic`.
    pub fn ephemeral_subscribe(&self, topic: &str) -> Result<EphemeralSubscription<'_>> {
        let response: NotificationSubscriptionResponse =
            self.call("ephemeral_subscribe", json!({"topic": topic}))?;
        Ok(EphemeralSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Reports node-local ephemeral deliveries dropped by saturated subscriber queues.
    pub fn ephemeral_drops(&self) -> Result<u64> {
        self.call("ephemeral_drops", json!({}))
    }
}

#[derive(Deserialize)]
struct KVReadWire {
    found: bool,
    value: Option<String>,
    applied_slot: u64,
    consensus_tip: u64,
}
impl ManagedKVRead {
    fn from_wire(wire: KVReadWire) -> Result<Self> {
        let value = match wire.value {
            Some(v) => Some(managed_base64(&v)?),
            None => None,
        };
        Ok(ManagedKVRead {
            found: wire.found,
            value: if wire.found {
                Some(value.unwrap_or_default())
            } else {
                None
            },
            applied_slot: wire.applied_slot,
            consensus_tip: wire.consensus_tip,
        })
    }
}

#[derive(Deserialize)]
struct RequestStatusWire {
    state: String,
    tip: u64,
    receipt: Option<Value>,
}
impl ManagedRequestStatus {
    fn from_wire(kind: MutationKind, wire: RequestStatusWire) -> Result<Self> {
        let receipt = wire
            .receipt
            .map(|value| match kind {
                MutationKind::Sql => serde_json::from_value(value).map(ManagedRequestReceipt::Sql),
                MutationKind::Kv => serde_json::from_value(value).map(ManagedRequestReceipt::Kv),
                MutationKind::Graph => {
                    serde_json::from_value(value).map(ManagedRequestReceipt::Graph)
                }
            })
            .transpose()
            .map_err(internal)?;
        Ok(ManagedRequestStatus {
            state: wire.state,
            tip: wire.tip,
            receipt,
        })
    }
}

/// An in-cluster managed SQL handle. Unlike [`Db`], it exposes only the
/// managed SQL operations and never the generic local/legacy call surface.
pub struct ManagedDb {
    handle: u64,
    closed: bool,
}
impl ManagedDb {
    pub fn graph_execute(
        &self,
        original: &ManagedGraphCommand,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        let frame = original
            .encode_execution()
            .map_err(ManagedMutationError::from)?;
        self.call_detailed(
            "graph_execute",
            json!({"frame_b64": STANDARD.encode(frame)}),
        )
    }

    pub fn graph_execute_with_durability(
        &self,
        original: &ManagedGraphCommand,
        durability: WriteDurability,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        let frame = original
            .encode_execution()
            .map_err(ManagedMutationError::from)?;
        self.call_detailed_with_durability(
            "graph_execute",
            json!({"frame_b64": STANDARD.encode(frame)}),
            durability,
        )
    }

    /// Query arguments follow the existing ordinary read JSON semantics; they
    /// are not a mutation original or input to the intent fingerprint.
    pub fn graph_query(&self, cypher: &str, args: Value, consistency: &str) -> Result<QueryResult> {
        self.call(
            "graph_query",
            graph_query_wire(cypher, args, consistency, None),
        )
    }

    /// Requires the exact local graph slot used by this read snapshot.
    pub fn graph_query_at(
        &self,
        cypher: &str,
        args: Value,
        consistency: &str,
        require_applied_slot: u64,
    ) -> Result<QueryResult> {
        self.call(
            "graph_query",
            graph_query_wire(cypher, args, consistency, Some(require_applied_slot)),
        )
    }

    pub fn graph_reachable(&self, request: GraphReachableRequest) -> Result<Value> {
        self.call(
            "graph_reachable",
            serde_json::to_value(request).map_err(internal)?,
        )
    }

    pub fn graph_reachable_directed(
        &self,
        request: GraphReachableRequest,
        direction: GraphReachableDirection,
    ) -> Result<Value> {
        self.call(
            "graph_reachable",
            graph_reachable_request_value(request, direction)?,
        )
    }

    pub fn graph_changes(
        &self,
        request: &ManagedGraphStreamRequest,
    ) -> Result<ManagedGraphStreamRead> {
        self.call(
            "graph_changes",
            serde_json::to_value(request).map_err(internal)?,
        )
    }

    pub fn graph_stream_read(
        &self,
        request: &ManagedGraphStreamRequest,
    ) -> Result<ManagedGraphStreamRead> {
        self.call(
            "graph_stream_read",
            serde_json::to_value(request).map_err(internal)?,
        )
    }

    pub fn graph_stream_offset(
        &self,
        stream: &str,
        consumer: &str,
        consistency: &str,
    ) -> Result<ManagedGraphOffsetRead> {
        self.call(
            "graph_stream_offset",
            json!({"stream":stream,"consumer":consumer,"consistency":consistency}),
        )
    }

    pub fn set_graph_stream_offset(
        &self,
        request_id: &[u8],
        stream: &str,
        consumer: &str,
        sequence: u64,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        self.graph_execute(&ManagedGraphCommand {
            request_id: request_id.to_vec(),
            stream_offset: Some(ManagedGraphOffset {
                stream: stream.as_bytes().to_vec(),
                consumer: consumer.as_bytes().to_vec(),
                sequence,
            }),
            ..Default::default()
        })
    }

    pub fn trim_graph_stream(
        &self,
        request_id: &[u8],
        stream: &str,
        through_sequence: u64,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        self.graph_execute(&ManagedGraphCommand {
            request_id: request_id.to_vec(),
            stream_trim: Some(ManagedGraphTrim {
                stream: stream.as_bytes().to_vec(),
                through_sequence,
            }),
            ..Default::default()
        })
    }

    pub fn open(config: ManagedOpenConfig) -> Result<Self> {
        let value = native_open_managed(config.into_json())?;
        let handle = value
            .get("handle")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error {
                code: "invalid_response".into(),
                message: "managed open response has no handle".into(),
            })?;
        Ok(Self {
            handle,
            closed: false,
        })
    }
    /// Uses the standard installed profile and handoff paths. Pod and cluster
    /// identity come from the Rhiza environment variables in this process.
    pub fn open_from_env() -> Result<Self> {
        Self::open(ManagedOpenConfig::default())
    }
    /// Source-compatible SQL entry point; use [`Self::execute_detailed`] when a
    /// `commit_unknown` result must retain its original mutation context.
    pub fn execute(&self, request: &ManagedExecuteRequest) -> Result<ExecuteReturningResult> {
        self.call("execute", serde_json::to_value(request).map_err(internal)?)
    }
    pub fn execute_with_durability(
        &self,
        request: &ManagedExecuteRequest,
        durability: WriteDurability,
    ) -> Result<ExecuteReturningResult> {
        self.call_with_durability(
            "execute",
            serde_json::to_value(request).map_err(internal)?,
            durability,
        )
    }
    /// Executes a managed SQL request while preserving `mutation_context` on
    /// `commit_unknown` failures.
    pub fn execute_detailed(
        &self,
        request: &ManagedExecuteRequest,
    ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> {
        self.call_detailed("execute", serde_json::to_value(request).map_err(internal)?)
    }
    pub fn execute_detailed_with_durability(
        &self,
        request: &ManagedExecuteRequest,
        durability: WriteDurability,
    ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> {
        self.call_detailed_with_durability(
            "execute",
            serde_json::to_value(request).map_err(internal)?,
            durability,
        )
    }
    pub fn query(&self, request: &ManagedQueryRequest) -> Result<QueryResult> {
        self.call("query", serde_json::to_value(request).map_err(internal)?)
    }
    pub fn ready(&self) -> Result<bool> {
        self.call("ready", json!({}))
    }
    /// Checks managed admission with a caller-selected bound, capped at the
    /// native bridge's 30-second default so managed calls cannot extend it.
    pub fn ready_with_timeout(&self, timeout: std::time::Duration) -> Result<bool> {
        let timeout_ms = timeout.as_millis().clamp(1, DEFAULT_TIMEOUT_MS as u128) as u64;
        self.call_with_timeout("ready", json!({}), timeout_ms)
    }
    /// Resolves only the retained original pending request; it does not submit
    /// a replacement write.
    pub fn recover_pending(&self) -> Result<()> {
        self.call("recover_pending", json!({}))
    }
    pub fn kv_put(
        &self,
        request: &ManagedKVRequest,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("put", request, None)
    }
    pub fn kv_put_with_durability(
        &self,
        request: &ManagedKVRequest,
        durability: WriteDurability,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("put", request, Some(durability))
    }
    pub fn kv_delete(
        &self,
        request: &ManagedKVRequest,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("delete", request, None)
    }
    pub fn kv_delete_with_durability(
        &self,
        request: &ManagedKVRequest,
        durability: WriteDurability,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("delete", request, Some(durability))
    }
    pub fn kv_cas(
        &self,
        request: &ManagedKVRequest,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("cas", request, None)
    }
    pub fn kv_cas_with_durability(
        &self,
        request: &ManagedKVRequest,
        durability: WriteDurability,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        self.kv_mutate("cas", request, Some(durability))
    }
    fn kv_mutate(
        &self,
        operation: &str,
        request: &ManagedKVRequest,
        durability: Option<WriteDurability>,
    ) -> std::result::Result<ManagedKVReceipt, ManagedMutationError> {
        match durability {
            Some(mode) => self.call_detailed_with_durability(
                &format!("kv_{operation}"),
                request.wire(operation),
                mode,
            ),
            None => self.call_detailed(&format!("kv_{operation}"), request.wire(operation)),
        }
    }
    pub fn kv_get(&self, key: &[u8], consistency: &str) -> Result<ManagedKVRead> {
        let wire = self.call(
            "kv_get",
            json!({"key_b64":STANDARD.encode(key),"consistency":consistency}),
        )?;
        ManagedKVRead::from_wire(wire)
    }
    /// Observational status is not a durability acknowledgement or retry permit.
    pub fn request_status(
        &self,
        kind: MutationKind,
        request_id: &[u8],
    ) -> Result<ManagedRequestStatus> {
        let wire = self.call("request_status", managed_request_selector(kind, request_id))?;
        ManagedRequestStatus::from_wire(kind, wire)
    }
    /// Resolves the authoritative retained original, never a replacement write.
    pub fn recover_pending_detailed(
        &self,
    ) -> std::result::Result<ManagedRecoveryResult, ManagedMutationError> {
        let wire: ManagedRecoveryWire =
            self.call_detailed("recover_pending_detailed", json!({}))?;
        wire.result().map_err(Into::into)
    }
    /// Resolve one exact engine-retained original. The selector is not a retry
    /// permit and no replacement payload is submitted.
    pub fn recover_request(
        &self,
        kind: MutationKind,
        request_id: &[u8],
    ) -> std::result::Result<ManagedRecoveryResult, ManagedMutationError> {
        let wire: ManagedRecoveryWire = self.call_detailed(
            "recover_pending_detailed",
            managed_request_selector(kind, request_id),
        )?;
        wire.result().map_err(Into::into)
    }
    /// Subscribes to local materializer tip advances with zero consensus or S3 overhead.
    pub fn watch_tip(&self) -> Result<ManagedTipSubscription<'_>> {
        let response: NotificationSubscriptionResponse = self.call("watch_tip", json!({}))?;
        Ok(ManagedTipSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Subscribes to local materializer tip advances filtered to one or more SQL tables.
    pub fn watch_tables(&self, tables: &[&str]) -> Result<ManagedTipSubscription<'_>> {
        let response: NotificationSubscriptionResponse =
            self.call("watch_tables", json!({"tables": tables}))?;
        Ok(ManagedTipSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Broadcasts a best-effort ephemeral message over QUIC with zero consensus or S3 overhead.
    pub fn ephemeral_publish(&self, topic: &str, payload: &[u8]) -> Result<()> {
        self.call(
            "ephemeral_publish",
            json!({"topic": topic, "payload": STANDARD.encode(payload)}),
        )
    }
    /// Starts a bounded, live subscription for ephemeral pub/sub messages on `topic`.
    pub fn ephemeral_subscribe(&self, topic: &str) -> Result<ManagedEphemeralSubscription<'_>> {
        let response: NotificationSubscriptionResponse =
            self.call("ephemeral_subscribe", json!({"topic": topic}))?;
        Ok(ManagedEphemeralSubscription {
            db: self,
            id: response.subscription_id,
            closed: false,
        })
    }
    /// Reports node-local ephemeral deliveries dropped by saturated subscriber queues.
    pub fn ephemeral_drops(&self) -> Result<u64> {
        self.call("ephemeral_drops", json!({}))
    }
    fn call_detailed<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
    ) -> std::result::Result<T, ManagedMutationError> {
        self.call_detailed_inner(operation, request, None)
    }
    fn call_detailed_with_durability<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        durability: WriteDurability,
    ) -> std::result::Result<T, ManagedMutationError> {
        self.call_detailed_inner(operation, request, Some(durability))
    }
    fn call_detailed_inner<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        durability: Option<WriteDurability>,
    ) -> std::result::Result<T, ManagedMutationError> {
        if self.closed {
            return Err(Error {
                code: "closed".into(),
                message: "Rhiza managed DB is closed".into(),
            }
            .into());
        }
        let mut envelope = json!({"operation": operation, "request": request});
        if let Some(mode) = durability {
            envelope["durability"] = Value::String(mode.as_wire().into());
        }
        native_call_detailed(self.handle, envelope, DEFAULT_TIMEOUT_MS)
    }
    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        let result = native_close(self.handle);
        self.closed = true;
        result
    }
    fn call<T: DeserializeOwned>(&self, operation: &str, request: Value) -> Result<T> {
        self.call_with_timeout(operation, request, DEFAULT_TIMEOUT_MS)
    }
    fn call_with_durability<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        durability: WriteDurability,
    ) -> Result<T> {
        if self.closed {
            return Err(Error {
                code: "closed".into(),
                message: "Rhiza managed DB is closed".into(),
            });
        }
        native_call(
            self.handle,
            json!({
                "operation": operation,
                "request": request,
                "durability": durability.as_wire(),
            }),
            DEFAULT_TIMEOUT_MS,
        )
    }
    fn call_with_timeout<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: Value,
        timeout_ms: u64,
    ) -> Result<T> {
        if self.closed {
            return Err(Error {
                code: "closed".into(),
                message: "Rhiza managed DB is closed".into(),
            });
        }
        native_call(
            self.handle,
            json!({"operation": operation, "request": request}),
            timeout_ms,
        )
    }
}
impl Drop for ManagedDb {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedExecuteRequest {
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<Value>,
    #[serde(skip_serializing_if = "is_false")]
    pub want_rows: bool,
    #[serde(skip_serializing_if = "is_false")]
    pub require_one: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub statements: Vec<ManagedSqlStatement>,
}
impl ManagedExecuteRequest {
    pub fn sql(request_id: impl Into<String>, sql: impl Into<String>) -> Self {
        Self {
            request_id: request_id.into(),
            sql: Some(sql.into()),
            args: Vec::new(),
            want_rows: false,
            require_one: false,
            statements: Vec::new(),
        }
    }
    pub fn args(mut self, args: impl IntoIterator<Item = Value>) -> Self {
        self.args = args.into_iter().collect();
        self
    }
    pub fn want_rows(mut self, yes: bool) -> Self {
        self.want_rows = yes;
        self
    }
    pub fn require_one(mut self, yes: bool) -> Self {
        self.require_one = yes;
        self
    }
    pub fn statements(mut self, statements: Vec<ManagedSqlStatement>) -> Self {
        self.sql = None;
        self.args.clear();
        self.statements = statements;
        self
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedSqlStatement {
    pub sql: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<Value>,
    #[serde(skip_serializing_if = "is_false")]
    pub want_rows: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_rows_affected: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_returned_rows: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub output_refs: Vec<ManagedSqlStatementOutputRef>,
}
impl ManagedSqlStatement {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            args: Vec::new(),
            want_rows: false,
            expected_rows_affected: None,
            expected_returned_rows: None,
            output_refs: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedSqlStatementOutputRef {
    pub arg_index: usize,
    pub statement_index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_index: Option<usize>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedQueryRequest {
    pub sql: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<Value>,
    pub consistency: String,
}
impl ManagedQueryRequest {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            args: Vec::new(),
            consistency: managed_local_consistency(),
        }
    }
    pub fn args(mut self, args: impl IntoIterator<Item = Value>) -> Self {
        self.args = args.into_iter().collect();
        self
    }
    pub fn consistency(mut self, consistency: impl Into<String>) -> Self {
        self.consistency = consistency.into();
        self
    }
}
fn managed_local_consistency() -> String {
    "local".into()
}
fn is_false(value: &bool) -> bool {
    !value
}
impl Drop for Db {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Per-request archive durability override for a single replicated write.
///
/// Overrides the node's default archive mode for that write:
/// - `WriteDurability::Async`: commits via quorum consensus without blocking
///   on synchronous object-store archival (still archived in the background).
/// - `WriteDurability::BeforeAck`: waits for synchronous object-store archival
///   before returning (requires an enabled archive sink on the node).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteDurability {
    Async,
    BeforeAck,
}
impl WriteDurability {
    fn as_wire(self) -> &'static str {
        match self {
            Self::Async => "async",
            Self::BeforeAck => "before-ack",
        }
    }
}

/// A borrowed, pull-based live notification subscription. It has no replay;
/// callers must reconcile missed events from durable application state. Safe
/// Rust serializes receive and unsubscribe with `&mut self`; raw FFI users can
/// still receive an already queued payload while unsubscribing concurrently.
pub struct NotificationSubscription<'a> {
    db: &'a Db,
    id: u64,
    closed: bool,
}
impl NotificationSubscription<'_> {
    /// Waits for one payload. A deadline expiry returns `Error { code: "timeout", .. }`.
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<Vec<u8>> {
        let response: NotificationResponse = self.db.call_timeout(
            "notify_recv",
            json!({"subscription_id":self.id}),
            timeout_ms,
        )?;
        STANDARD.decode(response.payload).map_err(|error| Error {
            code: "invalid_response".into(),
            message: error.to_string(),
        })
    }
    /// Stops the subscription. It is also stopped when dropped.
    pub fn unsubscribe(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.db
            .call::<()>("notify_unsubscribe", json!({"subscription_id":self.id}))?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for NotificationSubscription<'_> {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

/// A borrowed, coalesced local materializer tip subscription on [`Db`].
/// Emits monotonically increasing applied slots whenever the local node
/// commits a slot (or a watched table is mutated).
pub struct TipSubscription<'a> {
    db: &'a Db,
    id: u64,
    closed: bool,
}
impl TipSubscription<'_> {
    /// Waits for the next tip advance. A deadline expiry returns `Error { code: "timeout", .. }`.
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<u64> {
        let response: TipResponse =
            self.db
                .call_timeout("tip_recv", json!({"subscription_id": self.id}), timeout_ms)?;
        Ok(response.tip)
    }
    /// Stops the subscription. It is also stopped when dropped.
    pub fn unsubscribe(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.db
            .call::<()>("tip_unsubscribe", json!({"subscription_id": self.id}))?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for TipSubscription<'_> {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

/// A borrowed, coalesced local materializer tip subscription on [`ManagedDb`].
pub struct ManagedTipSubscription<'a> {
    db: &'a ManagedDb,
    id: u64,
    closed: bool,
}
impl ManagedTipSubscription<'_> {
    /// Waits for the next tip advance. A deadline expiry returns `Error { code: "timeout", .. }`.
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<u64> {
        let response: TipResponse = self.db.call_with_timeout(
            "tip_recv",
            json!({"subscription_id": self.id}),
            timeout_ms,
        )?;
        Ok(response.tip)
    }
    /// Stops the subscription. It is also stopped when dropped.
    pub fn unsubscribe(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.db
            .call::<()>("tip_unsubscribe", json!({"subscription_id": self.id}))?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for ManagedTipSubscription<'_> {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

/// A borrowed, pull-based best-effort ephemeral pub/sub subscription on [`Db`].
pub struct EphemeralSubscription<'a> {
    db: &'a Db,
    id: u64,
    closed: bool,
}
impl EphemeralSubscription<'_> {
    /// Waits for one payload. A deadline expiry returns `Error { code: "timeout", .. }`.
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<Vec<u8>> {
        let response: NotificationResponse = self.db.call_timeout(
            "ephemeral_recv",
            json!({"subscription_id": self.id}),
            timeout_ms,
        )?;
        STANDARD.decode(response.payload).map_err(|error| Error {
            code: "invalid_response".into(),
            message: error.to_string(),
        })
    }
    /// Stops the subscription. It is also stopped when dropped.
    pub fn unsubscribe(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.db
            .call::<()>("ephemeral_unsubscribe", json!({"subscription_id": self.id}))?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for EphemeralSubscription<'_> {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

/// A borrowed, pull-based best-effort ephemeral pub/sub subscription on [`ManagedDb`].
pub struct ManagedEphemeralSubscription<'a> {
    db: &'a ManagedDb,
    id: u64,
    closed: bool,
}
impl ManagedEphemeralSubscription<'_> {
    /// Waits for one payload. A deadline expiry returns `Error { code: "timeout", .. }`.
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<Vec<u8>> {
        let response: NotificationResponse = self.db.call_with_timeout(
            "ephemeral_recv",
            json!({"subscription_id": self.id}),
            timeout_ms,
        )?;
        STANDARD.decode(response.payload).map_err(|error| Error {
            code: "invalid_response".into(),
            message: error.to_string(),
        })
    }
    /// Stops the subscription. It is also stopped when dropped.
    pub fn unsubscribe(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.db
            .call::<()>("ephemeral_unsubscribe", json!({"subscription_id": self.id}))?;
        self.closed = true;
        Ok(())
    }
}
impl Drop for ManagedEphemeralSubscription<'_> {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct MutationReceipt {
    pub slot: Option<u64>,
    pub status: Option<String>,
    pub applied: Option<bool>,
    pub error_code: Option<String>,
    pub rows_affected: Option<i64>,
    pub last_insert_id: Option<i64>,
    pub retry_through_slot: Option<u64>,
}
impl MutationReceipt {
    pub fn require_committed(&self) -> Result<()> {
        match self.status.as_deref() {
            Some("committed") => Ok(()),
            Some("rejected") => Err(Error {
                code: self.error_code.clone().unwrap_or_else(|| "rejected".into()),
                message: "mutation was rejected".into(),
            }),
            Some(status) => Err(Error {
                code: "invalid_response".into(),
                message: format!("unknown mutation status {status}"),
            }),
            None => Err(Error {
                code: "invalid_response".into(),
                message: "mutation response has no status".into(),
            }),
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
pub struct ExecuteReturningResult {
    #[serde(flatten)]
    pub receipt: MutationReceipt,
    #[serde(default)]
    pub statements: Vec<SQLStatementResult>,
}
impl ExecuteReturningResult {
    pub fn require_committed(&self) -> Result<()> {
        self.receipt.require_committed()
    }
}
#[derive(Clone, Debug, Deserialize)]
pub struct SQLStatementResult {
    pub rows_affected: Option<i64>,
    pub last_insert_id: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub columns: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub rows: Vec<Vec<Value>>,
}
#[derive(Clone, Debug, Deserialize)]
pub struct QueryResult {
    #[serde(default, deserialize_with = "null_default")]
    pub columns: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub rows: Vec<Vec<Value>>,
    pub applied_slot: Option<u64>,
    pub consensus_tip: Option<u64>,
}
#[derive(Clone, Debug, Deserialize)]
struct KVGetResponse {
    found: bool,
    value: Option<String>,
}
#[derive(Clone, Debug, Deserialize)]
struct NotificationSubscriptionResponse {
    subscription_id: u64,
}
#[derive(Clone, Debug, Deserialize)]
struct NotificationResponse {
    payload: String,
}
#[derive(Clone, Debug, Deserialize)]
struct TipResponse {
    tip: u64,
}
#[derive(Clone, Debug, Deserialize)]
pub struct RequestStatus {
    pub state: String,
    pub tip: u64,
    pub receipt: Option<MutationReceipt>,
}
#[derive(Clone, Debug, Serialize)]
pub struct GraphReachableRequest {
    pub start_label: String,
    pub start_property: String,
    pub start_value: Value,
    pub edge_type: String,
    pub node_label: Option<String>,
    pub node_filters: Option<Map<String, Value>>,
    pub result_property: String,
    pub max_depth: u32,
    pub max_results: u64,
    pub max_scanned_edges: u64,
    pub max_bytes: u64,
    pub require_applied_slot: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GraphReachableDirection {
    #[default]
    Outgoing,
    Incoming,
}

fn graph_reachable_request_value(
    request: GraphReachableRequest,
    direction: GraphReachableDirection,
) -> Result<Value> {
    let mut value = serde_json::to_value(request).map_err(internal)?;
    value
        .as_object_mut()
        .ok_or_else(|| Error {
            code: "internal".into(),
            message: "Graph reachable request did not serialize as an object".into(),
        })?
        .insert(
            "direction".into(),
            serde_json::to_value(direction).map_err(internal)?,
        );
    Ok(value)
}

struct BufferGuard(RhizaBuffer);
impl BufferGuard {
    unsafe fn bytes(&self) -> &[u8] {
        if self.0.data.is_null() {
            &[]
        } else {
            std::slice::from_raw_parts(self.0.data.cast(), self.0.len)
        }
    }
}
impl Drop for BufferGuard {
    fn drop(&mut self) {
        unsafe { RhizaFree(self.0) }
    }
}
fn encode(value: Value) -> Result<Vec<u8>> {
    let data = serde_json::to_vec(&value).map_err(internal)?;
    if data.len() > MAX_INPUT_BYTES {
        return Err(Error {
            code: "invalid_request".into(),
            message: "encoded FFI input exceeds 16 MiB".into(),
        });
    }
    Ok(data)
}
fn decode<T: DeserializeOwned>(buffer: RhizaBuffer) -> Result<T> {
    decode_detailed(buffer).map_err(ManagedMutationError::into_error)
}
fn decode_detailed<T: DeserializeOwned>(
    buffer: RhizaBuffer,
) -> std::result::Result<T, ManagedMutationError> {
    let guard = BufferGuard(buffer);
    decode_detailed_bytes(unsafe { guard.bytes() })
}
fn decode_detailed_bytes<T: DeserializeOwned>(
    bytes: &[u8],
) -> std::result::Result<T, ManagedMutationError> {
    let mut envelope: Map<String, Value> = serde_json::from_slice(bytes).map_err(internal)?;
    match (envelope.remove("data"), envelope.remove("error")) {
        (Some(data), None) => serde_json::from_value(data).map_err(|e| internal(e).into()),
        (None, Some(value)) => {
            let error: Error = serde_json::from_value(value.clone()).map_err(internal)?;
            // Context is optional: malformed context must not erase the received
            // commit_unknown classification or turn it into retry permission.
            let context = value
                .get("mutation_context")
                .and_then(parse_mutation_context);
            Err(ManagedMutationError { error, context })
        }
        _ => Err(Error {
            code: "invalid_response".into(),
            message: "native response must contain exactly one of data or error".into(),
        }
        .into()),
    }
}
fn parse_mutation_context(value: &Value) -> Option<MutationContext> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wire {
        kind: MutationKind,
        request_id_b64: String,
        slot: u64,
        retry_through_slot: u64,
    }
    let wire: Wire = serde_json::from_value(value.clone()).ok()?;
    let request_id = managed_base64(&wire.request_id_b64).ok()?;
    if request_id.is_empty() || request_id.len() > 64 {
        return None;
    }
    Some(MutationContext {
        kind: wire.kind,
        request_id,
        slot: wire.slot,
        retry_through_slot: wire.retry_through_slot,
    })
}

fn managed_request_selector(kind: MutationKind, request_id: &[u8]) -> Value {
    json!({"kind":kind.wire(),"request_id_b64":STANDARD.encode(request_id)})
}

fn graph_query_wire(
    cypher: &str,
    args: Value,
    consistency: &str,
    require_applied_slot: Option<u64>,
) -> Value {
    let mut request = json!({"cypher":cypher,"args":args,"consistency":consistency});
    if let Some(slot) = require_applied_slot {
        request["require_applied_slot"] = json!(slot);
    }
    request
}

#[cfg(test)]
mod managed_kv_wire_tests {
    use super::*;

    #[test]
    fn exact_recovery_selector_preserves_kind_and_raw_id() {
        assert_eq!(
            managed_request_selector(MutationKind::Sql, b"X"),
            json!({"kind":"sql","request_id_b64":"WA=="})
        );
        assert_eq!(
            managed_request_selector(MutationKind::Kv, &[0xff]),
            json!({"kind":"kv","request_id_b64":"/w=="})
        );
        assert_ne!(
            managed_request_selector(MutationKind::Kv, &[0xff]),
            managed_request_selector(MutationKind::Kv, "\u{fffd}".as_bytes())
        );
        let _: fn(
            &ManagedDb,
            MutationKind,
            &[u8],
        ) -> std::result::Result<ManagedRecoveryResult, ManagedMutationError> =
            ManagedDb::recover_request;
    }

    #[test]
    fn graph_query_at_is_additive_and_pins_the_wire_slot() {
        assert_eq!(
            graph_query_wire("RETURN 1", json!({}), "local", None),
            json!({"cypher":"RETURN 1","args":{},"consistency":"local"})
        );
        assert_eq!(
            graph_query_wire("RETURN 1", json!({}), "linearizable", Some(7)),
            json!({"cypher":"RETURN 1","args":{},"consistency":"linearizable","require_applied_slot":7})
        );
        let _: fn(&Db, &str, Value, u64) -> Result<QueryResult> = Db::graph_query_at;
        let _: fn(&ManagedDb, &str, Value, &str, u64) -> Result<QueryResult> =
            ManagedDb::graph_query_at;
    }

    #[test]
    fn original_has_seven_lossless_fields() {
        let request = ManagedKVRequest {
            request_id: vec![0xff],
            key: vec![0xfe],
            value: Some(vec![]),
            expected: None,
            expected_exists: false,
            ttl_ms: 7,
        };
        for operation in ["put", "delete", "cas"] {
            let value = request.wire(operation);
            assert_eq!(value.as_object().unwrap().len(), 7);
            assert_eq!(value["request_id_b64"], "/w==");
            assert_eq!(value["key_b64"], "/g==");
            assert_eq!(value["value"], "");
            assert!(value["expected"].is_null());
            assert_eq!(value["expected_exists"], false);
            assert_eq!(value["operation"], operation);
            assert_eq!(value["ttl_ms"], 7);
        }
        let mut distinct = request.clone();
        distinct.request_id = "\u{fffd}".as_bytes().to_vec();
        assert_ne!(
            request.wire("put")["request_id_b64"],
            distinct.wire("put")["request_id_b64"]
        );
        distinct.value = None;
        distinct.expected = Some(vec![]);
        distinct.expected_exists = true;
        assert!(distinct.wire("cas")["value"].is_null());
        assert_eq!(distinct.wire("cas")["expected"], "");
        assert_eq!(distinct.wire("cas")["expected_exists"], true);
    }

    #[test]
    fn detailed_error_keeps_unknown_even_with_missing_or_bad_context() {
        for context in [
            Value::Null,
            json!({"kind":"kv"}),
            json!({"kind":"kv","request_id_b64":"/w","slot":0,"retry_through_slot":5}),
        ] {
            let raw=serde_json::to_vec(&json!({"error":{"code":"commit_unknown","message":"managed operation rejected","mutation_context":context}})).unwrap();
            let error = decode_detailed_bytes::<Value>(&raw).unwrap_err();
            assert_eq!(error.error().code, "commit_unknown");
            assert!(error.mutation_context().is_none());
            assert_eq!(error.into_error().code, "commit_unknown");
        }
        let raw=br#"{"error":{"code":"commit_unknown","message":"managed operation rejected","mutation_context":{"kind":"kv","request_id_b64":"/w==","slot":0,"retry_through_slot":1040}}}"#;
        let error = decode_detailed_bytes::<Value>(raw).unwrap_err();
        let context = error.mutation_context().unwrap();
        assert_eq!(context.kind(), MutationKind::Kv);
        assert_eq!(context.request_id(), &[0xff]);
        assert_eq!(context.slot(), 0);
        assert_eq!(context.retry_through_slot(), 1040);
        let old =
            decode_detailed_bytes::<Value>(br#"{"error":{"code":"closed","message":"closed"}}"#)
                .unwrap_err();
        assert_eq!(old.error().code, "closed");
        assert!(old.mutation_context().is_none());
    }

    #[test]
    fn execute_detailed_ffi_decoder_keeps_unknown_context() {
        // Decoder-only: there is no Rust FFI injection point for invoking the method.
        let request = ManagedExecuteRequest::sql("sql-original", "INSERT INTO t VALUES (1)");
        let request_wire = serde_json::to_value(&request).unwrap();
        let raw = serde_json::to_vec(&json!({
            "error": {
                "code": "commit_unknown",
                "message": "managed operation rejected",
                "mutation_context": {
                    "kind": "sql",
                    "request_id_b64": STANDARD.encode(request_wire["request_id"].as_str().unwrap()),
                    "slot": 17,
                    "retry_through_slot": 1040
                }
            }
        }))
        .unwrap();

        let failure = decode_detailed_bytes::<ExecuteReturningResult>(&raw).unwrap_err();
        let context = failure.mutation_context().unwrap();
        assert_eq!(failure.error().code, "commit_unknown");
        assert_eq!(context.kind(), MutationKind::Sql);
        assert_eq!(context.request_id(), b"sql-original");
        assert_eq!(context.slot(), 17);
        assert_eq!(context.retry_through_slot(), 1040);
        let _: fn(
            &ManagedDb,
            &ManagedExecuteRequest,
        ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> =
            ManagedDb::execute_detailed;
    }

    #[test]
    fn false_receipts_and_original_recovery_results_are_explicit() {
        let receipt =
            json!({"slot":17,"status":"committed","applied":false,"retry_through_slot":900});
        let decoded: ManagedKVReceipt = serde_json::from_value(receipt.clone()).unwrap();
        decoded.require_committed().unwrap();
        assert!(!decoded.applied);
        let mut missing = receipt.clone();
        missing.as_object_mut().unwrap().remove("applied");
        assert!(serde_json::from_value::<ManagedKVReceipt>(missing).is_err());
        let raw =
            serde_json::to_vec(&json!({"data":{"kind":"kv","request_id_b64":"/w==","kv":receipt}}))
                .unwrap();
        let wire: ManagedRecoveryWire = decode_detailed_bytes(&raw).unwrap();
        match wire.result().unwrap() {
            ManagedRecoveryResult::Kv {
                request_id,
                receipt,
            } => {
                assert_eq!(request_id, vec![0xff]);
                assert!(!receipt.applied);
                assert_eq!(receipt.slot, 17)
            }
            _ => panic!("wrong original kind"),
        }
        let raw=br#"{"data":{"kind":"sql","request_id_b64":"c3FsLWlk","sql":{"slot":18,"status":"committed","statements":[{"columns":["value"],"rows":[[123]]}]}}}"#;
        let wire: ManagedRecoveryWire = decode_detailed_bytes(raw).unwrap();
        match wire.result().unwrap() {
            ManagedRecoveryResult::Sql { request_id, result } => {
                assert_eq!(request_id, b"sql-id");
                assert_eq!(result.statements[0].rows[0][0], 123)
            }
            _ => panic!("SQL result lost"),
        }
        let wire: ManagedRecoveryWire =
            decode_detailed_bytes(br#"{"data":{"kind":"none"}}"#).unwrap();
        assert!(matches!(
            wire.result().unwrap(),
            ManagedRecoveryResult::None
        ));
        assert!(decode_detailed_bytes::<Value>(
            br#"{"data":null,"error":{"code":"x","message":"x"}}"#
        )
        .is_err());
    }
}
fn native_open(value: Value) -> Result<Value> {
    let mut input = encode(value)?;
    decode(unsafe { RhizaOpen(input.as_mut_ptr().cast(), input.len()) })
}
fn native_open_managed(value: Value) -> Result<Value> {
    let mut input = encode(value)?;
    decode(unsafe { RhizaOpenManaged(input.as_mut_ptr().cast(), input.len()) })
}
fn native_open_from_env() -> Result<Value> {
    decode(unsafe { RhizaOpenFromEnv() })
}
fn native_start_operator(handle: u64, address: &str) -> Result<String> {
    if address.len() > MAX_INPUT_BYTES {
        return Err(Error {
            code: "invalid_request".into(),
            message: "operator address exceeds 16 MiB".into(),
        });
    }
    let mut input = address.as_bytes().to_vec();
    let value: Value =
        decode(unsafe { RhizaStartOperator(handle, input.as_mut_ptr().cast(), input.len()) })?;
    value
        .get("address")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Error {
            code: "invalid_response".into(),
            message: "operator start response has no address".into(),
        })
}
fn native_call<T: DeserializeOwned>(handle: u64, value: Value, timeout_ms: u64) -> Result<T> {
    native_call_detailed(handle, value, timeout_ms).map_err(ManagedMutationError::into_error)
}
fn native_call_detailed<T: DeserializeOwned>(
    handle: u64,
    value: Value,
    timeout_ms: u64,
) -> std::result::Result<T, ManagedMutationError> {
    let mut input = encode(value)?;
    decode_detailed(unsafe {
        RhizaCall(handle, input.as_mut_ptr().cast(), input.len(), timeout_ms)
    })
}
fn native_close(handle: u64) -> Result<()> {
    decode(unsafe { RhizaClose(handle) })
}
fn internal(error: impl fmt::Display) -> Error {
    Error {
        code: "invalid_response".into(),
        message: error.to_string(),
    }
}
fn null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

// A membership fence attesting external exclusion.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MembershipFence {
    pub node_id: String,
    pub wal_identity: String,
    pub workload_uid: String,
    pub confirmed: bool,
    pub evidence: String,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct MembershipMember {
    #[serde(rename = "node_id")]
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    pub peer_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub log_url: String,
    /// Base64 Ed25519 peer identity key. The matching private token never
    /// leaves the owning process configuration.
    pub public_key: String,
    pub wal_identity: String,
}

impl std::fmt::Debug for MembershipMember {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("MembershipMember")
            .field("id", &self.id)
            .field("peer_url", &self.peer_url)
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MembershipChange {
    pub operation_id: String,
    pub cluster_id: String,
    pub expected_config_id: u64,
    #[serde(default)]
    pub expected_abort_slot: u64,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub remove: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub add: Option<MembershipMember>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub fence: Option<MembershipFence>,
}

// Observational membership snapshot; never a fencing authorization.
#[derive(Clone, Debug, Deserialize)]
pub struct MembershipStatus {
    pub node_id: String,
    pub cluster_id: String,
    pub config_id: u64,
    #[serde(default)]
    pub voters: Vec<String>,
    pub wal_identity: String,
    pub voting: bool,
    #[serde(default)]
    pub pending: bool,
    #[serde(default)]
    pub abort_slot: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_reachable_direction_is_additive_and_typed() {
        assert_eq!(
            GraphReachableDirection::default(),
            GraphReachableDirection::Outgoing
        );
        assert_eq!(
            serde_json::to_value(GraphReachableDirection::Outgoing).unwrap(),
            json!("outgoing")
        );
        assert_eq!(
            serde_json::to_value(GraphReachableDirection::Incoming).unwrap(),
            json!("incoming")
        );

        let request = GraphReachableRequest {
            start_label: "Concept".into(),
            start_property: "key".into(),
            start_value: json!("child"),
            edge_type: "REL".into(),
            node_label: Some("Concept".into()),
            node_filters: None,
            result_property: "key".into(),
            max_depth: 1,
            max_results: 10,
            max_scanned_edges: 10,
            max_bytes: 1024,
            require_applied_slot: None,
        };
        let legacy = serde_json::to_value(request.clone()).unwrap();
        assert!(legacy.get("direction").is_none());

        let directed =
            graph_reachable_request_value(request, GraphReachableDirection::Incoming).unwrap();
        assert_eq!(directed["direction"], "incoming");
        let mut without_direction = directed;
        without_direction
            .as_object_mut()
            .unwrap()
            .remove("direction");
        assert_eq!(without_direction, legacy);

        let _: fn(
            &Db,
            GraphReachableRequest,
            GraphReachableDirection,
        ) -> std::result::Result<Value, Error> = Db::graph_reachable_directed;
        let _: fn(
            &ManagedDb,
            GraphReachableRequest,
            GraphReachableDirection,
        ) -> std::result::Result<Value, Error> = ManagedDb::graph_reachable_directed;
    }

    #[test]
    fn managed_requests_match_managed_ffi_wire() {
        assert_eq!(ManagedOpenConfig::default().into_json(), json!({}));
        assert_eq!(
            ManagedOpenConfig::default()
                .runtime_profile("/profile")
                .identity_file("/identity")
                .handoff_file("/handoff")
                .repair_handoff_file("/repair")
                .into_json(),
            json!({"runtime_profile":"/profile","identity_file":"/identity","handoff_file":"/handoff","repair_handoff_file":"/repair"})
        );
        let request = ManagedExecuteRequest::sql("write-1", "INSERT INTO t VALUES (?)")
            .args([json!(7)])
            .require_one(true);
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"request_id":"write-1","sql":"INSERT INTO t VALUES (?)","args":[7],"require_one":true})
        );
        assert_eq!(
            serde_json::to_value(
                ManagedQueryRequest::new("SELECT value FROM t WHERE id = ?")
                    .args([json!(7)])
                    .consistency("linearizable")
            )
            .unwrap(),
            json!({"sql":"SELECT value FROM t WHERE id = ?","args":[7],"consistency":"linearizable"})
        );
    }

    #[test]
    fn local_mode_reopens_without_operator_listener() {
        let dir = path();
        let mut db = Db::open(Config::new(&dir).node_id("local").local()).unwrap();
        db.kv_put("put", "key", b"value")
            .unwrap()
            .require_committed()
            .unwrap();
        assert!(db.start_operator("127.0.0.1:0").is_err());
        db.close().unwrap();
        let mut reopened = Db::open(Config::new(&dir).node_id("local").local()).unwrap();
        assert_eq!(reopened.kv_get("key").unwrap(), Some(b"value".to_vec()));
        assert_eq!(
            reopened.query("SELECT 1", json!([])).unwrap().rows[0][0],
            json!(1)
        );
        reopened.close().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn membership_wire_carries_only_the_public_identity() {
        let member = MembershipMember {
            id: "new-voter".into(),
            peer_url: "quic://127.0.0.1:9000".into(),
            public_key: "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=".into(),
            wal_identity: "ab".repeat(32),
            ..Default::default()
        };
        let change = MembershipChange {
            operation_id: "replace".into(),
            cluster_id: "cluster".into(),
            expected_config_id: 2,
            expected_abort_slot: 17,
            remove: String::new(),
            add: Some(member),
            fence: None,
        };
        let wire = serde_json::to_value(&change).unwrap();
        assert_eq!(wire["add"]["node_id"], "new-voter");
        assert_eq!(
            wire["add"]["public_key"],
            "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
        );
        assert_eq!(wire["add"]["wal_identity"], "ab".repeat(32));
        assert_eq!(wire["expected_abort_slot"], 17);
        assert!(wire["add"].get("id").is_none());
        assert!(wire["add"].get("token").is_none());
    }
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
        thread,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    pub(super) fn path() -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "rhiza-rust-{}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    fn db() -> Db {
        Db::open(Config::new(path()).node_id("rust-test")).unwrap()
    }
    #[test]
    fn sql_kv_graph_and_reopen() {
        let mut db = db();
        db.execute(
            "schema",
            "CREATE TABLE values_test (id INTEGER PRIMARY KEY)",
            json!([]),
        )
        .unwrap()
        .require_committed()
        .unwrap();
        db.execute(
            "integer",
            "INSERT INTO values_test VALUES (?)",
            json!([9007199254740993_i64]),
        )
        .unwrap()
        .require_committed()
        .unwrap();
        assert_eq!(
            db.query("SELECT id FROM values_test", json!([]))
                .unwrap()
                .rows[0][0]
                .as_i64(),
            Some(9007199254740993)
        );
        assert!(db
            .query("SELECT id FROM values_test WHERE 1 = 0", json!([]))
            .unwrap()
            .rows
            .is_empty());
        db.kv_put("binary", "nul", &[0, 255])
            .unwrap()
            .require_committed()
            .unwrap();
        assert_eq!(db.kv_get("nul").unwrap(), Some(vec![0, 255]));
        db.kv_put("empty", "empty", &[])
            .unwrap()
            .require_committed()
            .unwrap();
        assert_eq!(db.kv_get("empty").unwrap(), Some(vec![]));
        let returning = db
            .execute_returning(
                "returning",
                "INSERT INTO values_test VALUES (?) RETURNING id",
                json!([7]),
            )
            .unwrap();
        returning.require_committed().unwrap();
        assert_eq!(returning.statements[0].rows[0][0].as_i64(), Some(7));
        db.graph_execute("graph", "CREATE (:Item {name: 'rust'})", json!({}))
            .unwrap()
            .require_committed()
            .unwrap();
        assert_eq!(
            db.graph_query("MATCH (n:Item) RETURN n.name", json!({}))
                .unwrap()
                .rows
                .len(),
            1
        );
        let exact = db
            .graph_query("MATCH (n:Item) RETURN n.name", json!({}))
            .unwrap()
            .applied_slot
            .unwrap();
        assert_eq!(
            db.graph_query_at("MATCH (n:Item) RETURN n.name", json!({}), exact)
                .unwrap()
                .applied_slot,
            Some(exact)
        );
        assert_eq!(
            db.graph_query_at("MATCH (n:Item) RETURN n.name", json!({}), exact - 1)
                .unwrap_err()
                .code,
            "read_version_mismatch"
        );
        assert!(db
            .graph_query("MATCH (n:Item {name: 'missing'}) RETURN n.name", json!({}))
            .unwrap()
            .rows
            .is_empty());
        db.call::<()>(
            "set_graph_stream_offset",
            json!({"request_id":"offset","stream":"events","consumer":"rust","sequence":0}),
        )
        .unwrap();
        assert_eq!(
            db.request_status("sql", "integer").unwrap().state,
            "committed"
        );
        let rejected = db
            .execute("bad", "INSERT INTO no_table VALUES (1)", json!([]))
            .unwrap();
        assert!(rejected.require_committed().is_err());
        assert!(MutationReceipt {
            slot: None,
            status: None,
            applied: None,
            error_code: None,
            rows_affected: None,
            last_insert_id: None,
            retry_through_slot: None
        }
        .require_committed()
        .is_err());
        assert_eq!(
            db.call::<Value>("unknown", json!({})).unwrap_err().code,
            "invalid_request"
        );
        db.close().unwrap();
    }
    #[test]
    fn drop_and_reopen_preserve_committed_data() {
        let path = path();
        {
            let db = Db::open(Config::new(&path).node_id("rust-reopen")).unwrap();
            db.execute(
                "schema",
                "CREATE TABLE persisted (value INTEGER)",
                json!([]),
            )
            .unwrap()
            .require_committed()
            .unwrap();
            db.execute("value", "INSERT INTO persisted VALUES (1)", json!([]))
                .unwrap()
                .require_committed()
                .unwrap();
        }
        let reopened = Db::open(Config::new(path).node_id("rust-reopen")).unwrap();
        assert_eq!(
            reopened
                .query("SELECT value FROM persisted", json!([]))
                .unwrap()
                .rows[0][0]
                .as_i64(),
            Some(1)
        );
    }
    #[test]
    fn close_and_concurrent_calls() {
        let db = Arc::new(db());
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let db = db.clone();
                thread::spawn(move || assert!(db.ready().unwrap()))
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let mut db = match Arc::try_unwrap(db) {
            Ok(db) => db,
            Err(_) => panic!("workers retained Db"),
        };
        db.close().unwrap();
        assert_eq!(db.ready().unwrap_err().code, "closed");
    }
    #[test]
    fn operator_listener_is_recovery_only_and_closes_with_db() {
        let mut instance = db();
        let address = instance.start_operator("127.0.0.1:0").unwrap();
        let mut stream = TcpStream::connect(&address).unwrap();
        stream
            .write_all(
                b"GET /recovery/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let mut stream = TcpStream::connect(&address).unwrap();
        stream
            .write_all(b"GET /sql/query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");
        assert_eq!(
            instance.start_operator("127.0.0.1:0").unwrap_err().code,
            "invalid_request"
        );

        instance.close().unwrap();
        assert!(
            TcpStream::connect_timeout(&address.parse().unwrap(), Duration::from_millis(100))
                .is_err()
        );

        let blocked = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut other = db();
        assert_eq!(
            other
                .start_operator(&blocked.local_addr().unwrap().to_string())
                .unwrap_err()
                .code,
            "internal"
        );
    }
    #[test]
    fn notifications_deliver_binary_payloads_and_drop_unsubscribes() {
        let db = db();
        {
            let mut subscription = db.notify_subscribe("jobs").unwrap();
            db.notify_publish("notice", "jobs", &[0, 255, b'o', b'k'])
                .unwrap()
                .require_committed()
                .unwrap();
            assert_eq!(
                subscription.recv_timeout(1_000).unwrap(),
                vec![0, 255, b'o', b'k']
            );
        }
        let mut replacement = db.notify_subscribe("jobs").unwrap();
        replacement.unsubscribe().unwrap();
        assert_eq!(db.notification_drops().unwrap(), 0);
    }
    #[test]
    fn missed_notifications_reconcile_from_durable_state() {
        let db = db();
        db.execute(
            "schema",
            "CREATE TABLE revision (value INTEGER NOT NULL)",
            json!([]),
        )
        .unwrap()
        .require_committed()
        .unwrap();
        db.execute("initial", "INSERT INTO revision VALUES (0)", json!([]))
            .unwrap()
            .require_committed()
            .unwrap();
        let snapshot = || {
            db.call::<QueryResult>(
                "query",
                json!({
                    "sql": "SELECT value FROM revision", "consistency": "linearizable"
                }),
            )
            .unwrap()
            .rows[0][0]
                .as_i64()
                .unwrap()
        };
        // A marker on a separate, drained topic waits for this node's FIFO
        // dispatcher; a committed receipt alone does not mean delivery finished.
        let mut dispatched = db.notify_subscribe("dispatch-check").unwrap();
        let mut wait_for_dispatch = |id: &str| {
            db.notify_publish(id, "dispatch-check", b"dispatched")
                .unwrap()
                .require_committed()
                .unwrap();
            assert_eq!(dispatched.recv_timeout(5_000).unwrap(), b"dispatched");
        };
        let mut subscription = db.notify_subscribe("revision").unwrap();
        assert_eq!(snapshot(), 0);
        let drops = db.notification_drops().unwrap();
        for version in 1..=2 {
            db.execute(
                &format!("update-{version}"),
                "UPDATE revision SET value = ?",
                json!([version]),
            )
            .unwrap()
            .require_committed()
            .unwrap();
            db.notify_publish(&format!("hint-{version}"), "revision", b"changed")
                .unwrap()
                .require_committed()
                .unwrap();
        }
        wait_for_dispatch("after-live-hints");
        // The live queue retains one hint; the other is deliberately lost.
        assert!(db.notification_drops().unwrap() > drops);
        assert_eq!(subscription.recv_timeout(1_000).unwrap(), b"changed");
        assert_eq!(snapshot(), 2);
        drop(subscription);
        db.execute("offline-update", "UPDATE revision SET value = 3", json!([]))
            .unwrap()
            .require_committed()
            .unwrap();
        db.notify_publish("offline-hint", "revision", b"changed")
            .unwrap()
            .require_committed()
            .unwrap();
        wait_for_dispatch("after-offline-hint");
        let mut reconnected = db.notify_subscribe("revision").unwrap();
        assert_eq!(snapshot(), 3);
        assert_eq!(reconnected.recv_timeout(1).unwrap_err().code, "timeout");
    }
}
