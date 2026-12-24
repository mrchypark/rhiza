use rhizadb::{
    App, Config, Db, ManagedDb, ManagedExecuteRequest, ManagedGraphCommand, ManagedKVRequest,
    WriteDurability,
};
use serde_json::json;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("rhiza-rust-{prefix}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path_str(&self) -> String {
        self.0.to_string_lossy().into_owned()
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn watch_tip_and_watch_tables() {
    let data = TempDir::new("watch");
    let db = Db::open(Config::new(&data.0).node_id("rust-watch").local()).unwrap();

    db.execute(
        "schema-items",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)",
        json!([]),
    )
    .unwrap()
    .require_committed()
    .unwrap();
    db.execute(
        "schema-other",
        "CREATE TABLE other (id INTEGER PRIMARY KEY, val TEXT)",
        json!([]),
    )
    .unwrap()
    .require_committed()
    .unwrap();

    // Empty table list is rejected.
    let err = db
        .watch_tables(&[])
        .err()
        .expect("empty watch_tables must fail");
    assert_eq!(err.code, "invalid_request");

    let mut tip_sub = db.watch_tip().unwrap();
    let mut table_sub = db.watch_tables(&["items"]).unwrap();

    db.execute(
        "ins-other",
        "INSERT INTO other (id, val) VALUES (1, 'x')",
        json!([]),
    )
    .unwrap()
    .require_committed()
    .unwrap();

    let tip1 = tip_sub.recv_timeout(2000).unwrap();
    assert!(tip1 > 0);
    let timeout_err = table_sub.recv_timeout(80).unwrap_err();
    assert_eq!(timeout_err.code, "timeout");

    db.execute(
        "ins-items",
        "INSERT INTO items (id, val) VALUES (1, 'y')",
        json!([]),
    )
    .unwrap()
    .require_committed()
    .unwrap();

    let tip2 = table_sub.recv_timeout(2000).unwrap();
    assert!(tip2 > tip1);

    tip_sub.unsubscribe().unwrap();
    table_sub.unsubscribe().unwrap();
}

#[test]
fn ephemeral_pubsub_and_drops() {
    let data = TempDir::new("ephemeral");
    let db = Db::open(Config::new(&data.0).node_id("rust-eph").local()).unwrap();

    let mut sub = db.ephemeral_subscribe("chat:general").unwrap();
    let payload = b"\x00hello-ephemeral\xff";
    db.ephemeral_publish("chat:general", payload).unwrap();

    let got = sub.recv_timeout(2000).unwrap();
    assert_eq!(got, payload);
    let _drops = db.ephemeral_drops().unwrap();
    sub.unsubscribe().unwrap();
}

#[test]
fn per_request_durability_overrides() {
    let data_no_arch = TempDir::new("dur-no-arch");
    let db_no_arch = Db::open(Config::new(&data_no_arch.0).node_id("rust-dur-1").local()).unwrap();

    db_no_arch
        .execute_with_durability(
            "async-no-arch",
            "CREATE TABLE t (id INTEGER PRIMARY KEY)",
            json!([]),
            WriteDurability::Async,
        )
        .unwrap()
        .require_committed()
        .unwrap();

    let err = db_no_arch
        .execute_with_durability(
            "before-ack-no-arch",
            "INSERT INTO t (id) VALUES (1)",
            json!([]),
            WriteDurability::BeforeAck,
        )
        .unwrap_err();
    assert_eq!(err.code, "commit_unknown");

    let data_arch = TempDir::new("dur-arch");
    let archive_dir = TempDir::new("dur-arch-store");
    let db_arch = Db::open(
        Config::new(&data_arch.0)
            .node_id("rust-dur-2")
            .local()
            .set_option("ObjStoreProvider", json!("filesystem"))
            .set_option("ObjStoreDir", json!(archive_dir.path_str()))
            .set_option("ObjStoreDurability", json!("before-ack")),
    )
    .unwrap();

    db_arch
        .execute_with_durability(
            "arch-sql-before-ack",
            "CREATE TABLE t (id INTEGER PRIMARY KEY)",
            json!([]),
            WriteDurability::BeforeAck,
        )
        .unwrap()
        .require_committed()
        .unwrap();
    db_arch
        .execute_with_durability(
            "arch-sql-async",
            "INSERT INTO t (id) VALUES (1)",
            json!([]),
            WriteDurability::Async,
        )
        .unwrap()
        .require_committed()
        .unwrap();
    db_arch
        .kv_put_with_durability("kv-put-async", "k1", b"v1", WriteDurability::Async)
        .unwrap()
        .require_committed()
        .unwrap();
    db_arch
        .kv_cas_with_durability(
            "kv-cas-before-ack",
            "k1",
            b"v1",
            b"v2",
            WriteDurability::BeforeAck,
        )
        .unwrap()
        .require_committed()
        .unwrap();
    db_arch
        .kv_delete_with_durability("kv-del-async", "k1", WriteDurability::Async)
        .unwrap()
        .require_committed()
        .unwrap();
    assert_eq!(db_arch.kv_get("k1").unwrap(), None);
}

#[test]
fn app_handle_watch_ephemeral_and_durability() {
    let data = TempDir::new("app-all");
    let db = Db::open(Config::new(&data.0).node_id("rust-app").local()).unwrap();
    let app = App::Direct(db);

    let mut tip = app.watch_tip().unwrap();
    app.execute_with_durability(
        &ManagedExecuteRequest::sql("s1", "CREATE TABLE t (id INTEGER PRIMARY KEY)"),
        WriteDurability::Async,
    )
    .unwrap()
    .require_committed()
    .unwrap();
    assert!(tip.recv_timeout(2000).unwrap() > 0);
    tip.unsubscribe().unwrap();

    let mut sub = app.ephemeral_subscribe("room:app").unwrap();
    app.ephemeral_publish("room:app", b"ping").unwrap();
    assert_eq!(sub.recv_timeout(2000).unwrap(), b"ping");
    let _ = app.ephemeral_drops().unwrap();
    sub.unsubscribe().unwrap();
}

#[allow(dead_code)]
fn managed_db_new_apis_compile_check(
    db: &ManagedDb,
    sql_req: &ManagedExecuteRequest,
    kv_req: &ManagedKVRequest,
    graph_cmd: &ManagedGraphCommand,
) {
    let _ = db.execute_with_durability(sql_req, WriteDurability::Async);
    let _ = db.execute_detailed_with_durability(sql_req, WriteDurability::BeforeAck);
    let _ = db.kv_put_with_durability(kv_req, WriteDurability::Async);
    let _ = db.kv_delete_with_durability(kv_req, WriteDurability::Async);
    let _ = db.kv_cas_with_durability(kv_req, WriteDurability::BeforeAck);
    let _ = db.graph_execute_with_durability(graph_cmd, WriteDurability::Async);
    let _ = db.watch_tip();
    let _ = db.watch_tables(&["items"]);
    let _ = db.ephemeral_publish("topic", b"hi");
    let _ = db.ephemeral_subscribe("topic");
    let _ = db.ephemeral_drops();
}
