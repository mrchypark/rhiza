use super::*;

// Direct JSON uses text identifiers. Never use a lossy conversion: two
// different callers' byte IDs could otherwise become the same request.
fn direct_text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| Error {
        code: "invalid_request".into(),
        message: "direct mode requires UTF-8 request IDs and keys".into(),
    })
}

// The direct Go receipt omits applied=false, unlike the managed wire.
fn direct_receipt<T: DeserializeOwned>(mut receipt: Value) -> Result<T> {
    if let Some(fields) = receipt.as_object_mut() {
        fields.entry("applied").or_insert(Value::Bool(false));
    }
    serde_json::from_value(receipt).map_err(internal)
}

/// A single handle for applications deployed either directly or as a managed
/// voter. Opening never falls back to another mode. Operations supported by a
/// particular deployment still depend on its configured application protocol.
///
/// Mutations are submitted once. Keep the exact original ID and payload;
/// neither a missing error context nor an absent receipt permits a retry.
pub enum App {
    Direct(Db),
    Managed(ManagedDb),
}

impl App {
    /// Select the managed runtime by default, or direct mode explicitly.
    /// Configure the process environment before startup.
    pub fn open_from_env() -> Result<Self> {
        let opened = native_open(json!({"app_from_env": true}))?;
        let invalid = || Error {
            code: "invalid_response".into(),
            message: "app open requires a handle and an explicit runtime mode".into(),
        };
        let handle = opened["handle"]
            .as_u64()
            .filter(|h| *h != 0)
            .ok_or_else(invalid)?;
        match opened["mode"].as_str() {
            Some("direct") => Ok(Self::Direct(Db {
                handle,
                closed: false,
            })),
            Some("managed") => Ok(Self::Managed(ManagedDb {
                handle,
                closed: false,
            })),
            _ => {
                let _ = native_close(handle);
                Err(invalid())
            }
        }
    }

    pub fn ready(&self) -> Result<bool> {
        match self {
            Self::Direct(db) => db.ready(),
            Self::Managed(db) => db.ready(),
        }
    }

    pub fn close(&mut self) -> Result<()> {
        match self {
            Self::Direct(db) => db.close(),
            Self::Managed(db) => db.close(),
        }
    }

    pub fn execute(
        &self,
        request: &ManagedExecuteRequest,
    ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> {
        self.execute_inner(request, None)
    }

    pub fn execute_with_durability(
        &self,
        request: &ManagedExecuteRequest,
        durability: WriteDurability,
    ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> {
        self.execute_inner(request, Some(durability))
    }

    fn execute_inner(
        &self,
        request: &ManagedExecuteRequest,
        durability: Option<WriteDurability>,
    ) -> std::result::Result<ExecuteReturningResult, ManagedMutationError> {
        match self {
            Self::Direct(db) => db.call_detailed(
                "execute",
                serde_json::to_value(request).map_err(internal)?,
                DEFAULT_TIMEOUT_MS,
                durability,
            ),
            Self::Managed(db) => match durability {
                Some(mode) => db.execute_detailed_with_durability(request, mode),
                None => db.execute_detailed(request),
            },
        }
    }

    pub fn query(&self, request: &ManagedQueryRequest) -> Result<QueryResult> {
        match self {
            Self::Direct(db) => db.call("query", serde_json::to_value(request).map_err(internal)?),
            Self::Managed(db) => db.query(request),
        }
    }

    /// Direct mode requires UTF-8 keys. Values remain arbitrary bytes.
    pub fn kv_get(&self, key: &[u8], consistency: &str) -> Result<ManagedKVRead> {
        match self {
            Self::Direct(db) => {
                let key = direct_text(key)?;
                let wire = db.call("kv_get", json!({"key":key, "consistency":consistency}))?;
                ManagedKVRead::from_wire(wire)
            }
            Self::Managed(db) => db.kv_get(key, consistency),
        }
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
        match self {
            Self::Direct(db) => {
                let id = direct_text(&request.request_id)?;
                let key = direct_text(&request.key)?;
                let wire = json!({
                    "request_id":id, "key":key,
                    "value":request.value.as_ref().map(|v| STANDARD.encode(v)),
                    "expected":request.expected.as_ref().map(|v| STANDARD.encode(v)),
                    "expected_exists":request.expected_exists, "ttl_ms":request.ttl_ms,
                });
                let receipt = db.call_detailed(
                    &format!("kv_{operation}"),
                    wire,
                    DEFAULT_TIMEOUT_MS,
                    durability,
                )?;
                Ok(direct_receipt(receipt)?)
            }
            Self::Managed(db) => db.kv_mutate(operation, request, durability),
        }
    }

    /// An observation is neither a durability confirmation nor permission to retry.
    pub fn request_status(
        &self,
        kind: MutationKind,
        request_id: &[u8],
    ) -> Result<ManagedRequestStatus> {
        match self {
            Self::Direct(db) => {
                let id = direct_text(request_id)?;
                let mut wire: RequestStatusWire = db.call(
                    "request_status",
                    json!({"kind":kind.wire(),"request_id":id}),
                )?;
                if kind != MutationKind::Sql {
                    wire.receipt = wire.receipt.map(direct_receipt).transpose()?;
                }
                ManagedRequestStatus::from_wire(kind, wire)
            }
            Self::Managed(db) => db.request_status(kind, request_id),
        }
    }

    /// Execute plain Cypher without arguments. Use the underlying handle for
    /// parameters, typed values or stream mutations: the two wire formats
    /// cannot represent all such commands losslessly.
    pub fn graph_execute(
        &self,
        request_id: &str,
        cypher: &str,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        self.graph_execute_inner(request_id, cypher, None)
    }

    pub fn graph_execute_with_durability(
        &self,
        request_id: &str,
        cypher: &str,
        durability: WriteDurability,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        self.graph_execute_inner(request_id, cypher, Some(durability))
    }

    fn graph_execute_inner(
        &self,
        request_id: &str,
        cypher: &str,
        durability: Option<WriteDurability>,
    ) -> std::result::Result<ManagedGraphReceipt, ManagedMutationError> {
        match self {
            Self::Direct(db) => {
                let receipt = db.call_detailed(
                    "graph_execute",
                    json!({"request_id":request_id,"cypher":cypher}),
                    DEFAULT_TIMEOUT_MS,
                    durability,
                )?;
                Ok(direct_receipt(receipt)?)
            }
            Self::Managed(db) => {
                let cmd = ManagedGraphCommand {
                    request_id: request_id.as_bytes().to_vec(),
                    cypher: cypher.as_bytes().to_vec(),
                    ..Default::default()
                };
                match durability {
                    Some(mode) => db.graph_execute_with_durability(&cmd, mode),
                    None => db.graph_execute(&cmd),
                }
            }
        }
    }

    pub fn graph_query(&self, cypher: &str, args: Value, consistency: &str) -> Result<QueryResult> {
        match self {
            Self::Direct(db) => db.call(
                "graph_query",
                graph_query_wire(cypher, args, consistency, None),
            ),
            Self::Managed(db) => db.graph_query(cypher, args, consistency),
        }
    }

    pub fn graph_query_at(
        &self,
        cypher: &str,
        args: Value,
        consistency: &str,
        require_applied_slot: u64,
    ) -> Result<QueryResult> {
        match self {
            Self::Direct(db) => db.call(
                "graph_query",
                graph_query_wire(cypher, args, consistency, Some(require_applied_slot)),
            ),
            Self::Managed(db) => db.graph_query_at(cypher, args, consistency, require_applied_slot),
        }
    }

    pub fn graph_reachable(&self, request: GraphReachableRequest) -> Result<Value> {
        match self {
            Self::Direct(db) => db.graph_reachable(request),
            Self::Managed(db) => db.graph_reachable(request),
        }
    }

    pub fn graph_reachable_directed(
        &self,
        request: GraphReachableRequest,
        direction: GraphReachableDirection,
    ) -> Result<Value> {
        match self {
            Self::Direct(db) => db.graph_reachable_directed(request, direction),
            Self::Managed(db) => db.graph_reachable_directed(request, direction),
        }
    }

    pub fn graph_stream_read(
        &self,
        request: &ManagedGraphStreamRequest,
    ) -> Result<ManagedGraphStreamRead> {
        match self {
            Self::Direct(db) => db.call(
                "graph_stream_read",
                serde_json::to_value(request).map_err(internal)?,
            ),
            Self::Managed(db) => db.graph_stream_read(request),
        }
    }

    pub fn graph_stream_offset(
        &self,
        stream: &str,
        consumer: &str,
        consistency: &str,
    ) -> Result<ManagedGraphOffsetRead> {
        match self {
            Self::Direct(db) => db.call(
                "graph_stream_offset",
                json!({"stream":stream,"consumer":consumer,"consistency":consistency}),
            ),
            Self::Managed(db) => db.graph_stream_offset(stream, consumer, consistency),
        }
    }

    /// Subscribes to local materializer tip advances with zero consensus or S3 overhead.
    pub fn watch_tip(&self) -> Result<AppTipSubscription<'_>> {
        match self {
            Self::Direct(db) => Ok(AppTipSubscription::Direct(db.watch_tip()?)),
            Self::Managed(db) => Ok(AppTipSubscription::Managed(db.watch_tip()?)),
        }
    }

    /// Subscribes to local materializer tip advances filtered to one or more SQL tables.
    pub fn watch_tables(&self, tables: &[&str]) -> Result<AppTipSubscription<'_>> {
        match self {
            Self::Direct(db) => Ok(AppTipSubscription::Direct(db.watch_tables(tables)?)),
            Self::Managed(db) => Ok(AppTipSubscription::Managed(db.watch_tables(tables)?)),
        }
    }

    /// Broadcasts a best-effort ephemeral message over QUIC with zero consensus or S3 overhead.
    pub fn ephemeral_publish(&self, topic: &str, payload: &[u8]) -> Result<()> {
        match self {
            Self::Direct(db) => db.ephemeral_publish(topic, payload),
            Self::Managed(db) => db.ephemeral_publish(topic, payload),
        }
    }

    /// Starts a bounded, live subscription for ephemeral pub/sub messages on `topic`.
    pub fn ephemeral_subscribe(&self, topic: &str) -> Result<AppEphemeralSubscription<'_>> {
        match self {
            Self::Direct(db) => Ok(AppEphemeralSubscription::Direct(
                db.ephemeral_subscribe(topic)?,
            )),
            Self::Managed(db) => Ok(AppEphemeralSubscription::Managed(
                db.ephemeral_subscribe(topic)?,
            )),
        }
    }

    /// Reports node-local ephemeral deliveries dropped by saturated subscriber queues.
    pub fn ephemeral_drops(&self) -> Result<u64> {
        match self {
            Self::Direct(db) => db.ephemeral_drops(),
            Self::Managed(db) => db.ephemeral_drops(),
        }
    }
}

pub enum AppTipSubscription<'a> {
    Direct(TipSubscription<'a>),
    Managed(ManagedTipSubscription<'a>),
}

impl AppTipSubscription<'_> {
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<u64> {
        match self {
            Self::Direct(sub) => sub.recv_timeout(timeout_ms),
            Self::Managed(sub) => sub.recv_timeout(timeout_ms),
        }
    }

    pub fn unsubscribe(&mut self) -> Result<()> {
        match self {
            Self::Direct(sub) => sub.unsubscribe(),
            Self::Managed(sub) => sub.unsubscribe(),
        }
    }
}

pub enum AppEphemeralSubscription<'a> {
    Direct(EphemeralSubscription<'a>),
    Managed(ManagedEphemeralSubscription<'a>),
}

impl AppEphemeralSubscription<'_> {
    pub fn recv_timeout(&mut self, timeout_ms: u64) -> Result<Vec<u8>> {
        match self {
            Self::Direct(sub) => sub.recv_timeout(timeout_ms),
            Self::Managed(sub) => sub.recv_timeout(timeout_ms),
        }
    }

    pub fn unsubscribe(&mut self) -> Result<()> {
        match self {
            Self::Direct(sub) => sub.unsubscribe(),
            Self::Managed(sub) => sub.unsubscribe(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_app_sql_kv_graph_and_status() {
        let dir = crate::tests::path();
        let db = Db::open(Config::new(&dir).node_id("local").local()).unwrap();
        let mut app = App::Direct(db);
        assert!(app.ready().unwrap());
        app.execute(&ManagedExecuteRequest::sql(
            "schema",
            "CREATE TABLE items (n INTEGER PRIMARY KEY)",
        ))
        .unwrap()
        .require_committed()
        .unwrap();
        let row = app
            .execute(
                &ManagedExecuteRequest::sql("row", "INSERT INTO items VALUES (?) RETURNING n")
                    .args([json!(42)])
                    .want_rows(true),
            )
            .unwrap();
        row.require_committed().unwrap();
        assert_eq!(row.statements[0].rows[0][0], json!(42));
        assert_eq!(
            app.query(&ManagedQueryRequest::new("SELECT n FROM items"))
                .unwrap()
                .rows[0][0],
            json!(42)
        );
        let status = app.request_status(MutationKind::Sql, b"row").unwrap();
        assert!(
            matches!(status.receipt, Some(ManagedRequestReceipt::Sql(r)) if r.slot == row.receipt.slot)
        );

        let mut req = ManagedKVRequest {
            request_id: b"put".to_vec(),
            key: b"k".to_vec(),
            value: Some(vec![0, 255]),
            expected: None,
            expected_exists: false,
            ttl_ms: 60_000,
        };
        app.kv_put(&req).unwrap().require_committed().unwrap();
        assert_eq!(app.kv_get(&req.key, "local").unwrap().value, req.value);
        req.request_id = b"cas".to_vec();
        req.expected_exists = true;
        req.expected = req.value.replace(vec![1, 2]);
        req.ttl_ms = 0;
        assert!(app.kv_cas(&req).unwrap().applied);
        req.request_id = b"miss".to_vec();
        let miss = app.kv_cas(&req).unwrap();
        assert!(!miss.applied);
        assert_eq!(app.kv_get(&req.key, "local").unwrap().value, req.value);
        let status = app
            .request_status(MutationKind::Kv, &req.request_id)
            .unwrap();
        assert!(
            matches!(status.receipt, Some(ManagedRequestReceipt::Kv(r)) if r.slot == miss.slot && !r.applied)
        );
        req.request_id = vec![255];
        assert_eq!(
            app.kv_delete(&req).unwrap_err().error().code,
            "invalid_request"
        );
        req.request_id = b"delete".to_vec();
        req.expected = None;
        req.expected_exists = false;
        req.value = None;
        app.kv_delete(&req).unwrap().require_committed().unwrap();
        assert!(!app.kv_get(&req.key, "local").unwrap().found);

        let graph = app
            .graph_execute("graph", "CREATE (:Item {name:'rust'})")
            .unwrap();
        graph.require_committed().unwrap();
        let q = "MATCH (n:Item) RETURN n.name";
        let result = app.graph_query(q, json!({}), "local").unwrap();
        assert_eq!(result.rows[0][0], json!("rust"));
        assert_eq!(
            app.graph_query_at(q, json!({}), "local", result.applied_slot.unwrap())
                .unwrap()
                .rows,
            result.rows
        );
        let status = app.request_status(MutationKind::Graph, b"graph").unwrap();
        assert!(
            matches!(status.receipt, Some(ManagedRequestReceipt::Graph(r)) if r.slot == graph.slot)
        );
        app.close().unwrap();
        assert_eq!(app.ready().unwrap_err().code, "closed");
        app.close().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
