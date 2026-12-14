use rhizadb::{
    App, ManagedExecuteRequest, ManagedKVReceipt, ManagedKVRequest, ManagedQueryRequest,
    ManagedRequestReceipt, MutationKind,
};
use serde_json::json;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

// Environment selection happens at process startup, including in the Go runtime.
// Never change the test harness's RHIZA_* variables or inherit cloud credentials.
struct Sandbox(PathBuf);

impl Sandbox {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let parent = std::env::temp_dir().canonicalize().unwrap();
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = parent.join(format!("rhiza-app-{}-{nonce}-{id}", std::process::id()));
            match fs::create_dir(&root) {
                Ok(()) => return Self(root),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("create sandbox {}: {err}", root.display()),
            }
        }
    }

    fn run(&self, case: &str, data: &str, vars: &[(&str, &str)]) {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "app_child", "--ignored", "--nocapture"])
            .current_dir(&self.0)
            .env_clear()
            .env("RHIZA_APP_TEST_CASE", case)
            .env("RHIZA_DATA_DIR", self.0.join(data))
            .envs(vars.iter().copied())
            .output()
            .unwrap();
        assert!(output.status.success(), "{case}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("app-child-complete"),
            "child did not run"
        );
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn kv_request(id: &str, value: Option<&[u8]>, expected: Option<&[u8]>) -> ManagedKVRequest {
    ManagedKVRequest {
        request_id: id.as_bytes().to_vec(),
        key: b"color".to_vec(),
        value: value.map(<[u8]>::to_vec),
        expected: expected.map(<[u8]>::to_vec),
        expected_exists: expected.is_some(),
        ttl_ms: 0,
    }
}

fn kv_receipt(app: &App, id: &str) -> ManagedKVReceipt {
    let status = app.request_status(MutationKind::Kv, id.as_bytes()).unwrap();
    assert_eq!(status.state, "committed");
    let Some(ManagedRequestReceipt::Kv(receipt)) = status.receipt else {
        panic!("missing KV receipt for {id}")
    };
    receipt.require_committed().unwrap();
    receipt
}

fn receipt_fields(receipt: &ManagedKVReceipt) -> serde_json::Value {
    json!([
        receipt.slot,
        receipt.status,
        receipt.applied,
        receipt.error_code,
        receipt.retry_through_slot
    ])
}

#[test]
#[ignore = "only invoked by Sandbox with an isolated environment"]
fn app_child() {
    let case = std::env::var("RHIZA_APP_TEST_CASE").unwrap();
    if case == "guard" {
        // Distinguish the guarded native entry from an older bridge rejecting
        // an unknown field (also invalid_request).
        let guarded = App::open_guarded_from_env().err().unwrap();
        let expected = if std::env::var("RHIZA_GENERATION_GUARD").unwrap().is_empty() {
            "guarded environment required"
        } else {
            "managed configuration required"
        };
        assert_eq!(guarded.message, expected);
        for result in [
            Some(guarded),
            App::open_from_env().err(),
            rhizadb::ManagedDb::open_from_env().err(),
            rhizadb::Db::open_from_env().err(),
        ] {
            assert_eq!(result.unwrap().code, "invalid_request");
        }
    } else if case == "reject" {
        assert!(
            App::open_from_env().is_err(),
            "invalid config opened a writer"
        );
    } else {
        let mut app = App::open_from_env().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !app.ready().unwrap() {
            assert!(std::time::Instant::now() < deadline, "voter not ready");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(matches!(&app, App::Direct(_)));
        if case == "seed" {
            app.execute(&ManagedExecuteRequest::sql(
                "schema",
                "CREATE TABLE demo(id INTEGER PRIMARY KEY)",
            ))
            .unwrap()
            .require_committed()
            .unwrap();
            app.execute(
                &ManagedExecuteRequest::sql("insert", "INSERT INTO demo VALUES (?)")
                    .args([json!(42)]),
            )
            .unwrap()
            .require_committed()
            .unwrap();
            let put = app.kv_put(&kv_request("put", Some(b"blue"), None)).unwrap();
            put.require_committed().unwrap();
            assert!(put.applied);
            // The parent-owned sandbox is separate from both database and archive.
            fs::write("put-receipt.json", receipt_fields(&put).to_string()).unwrap();
        } else {
            assert_eq!(case, "read");
        }
        assert_eq!(
            app.query(&ManagedQueryRequest::new("SELECT id FROM demo").consistency("local"))
                .unwrap()
                .rows,
            vec![vec![json!(42)]]
        );
        let sql = app.request_status(MutationKind::Sql, b"insert").unwrap();
        assert_eq!(sql.state, "committed");
        let Some(ManagedRequestReceipt::Sql(insert)) = sql.receipt else {
            panic!("missing SQL receipt")
        };
        insert.require_committed().unwrap();
        let read = || app.kv_get(b"color", "local").unwrap();
        assert_eq!(read().value.as_deref(), Some(b"blue".as_slice()));
        if case == "read" {
            let miss = app
                .kv_cas(&kv_request("miss", Some(b"red"), Some(b"green")))
                .unwrap();
            miss.require_committed().unwrap();
            assert!(!miss.applied);
            assert_eq!(read().value.as_deref(), Some(b"blue".as_slice()));

            let hit = app
                .kv_cas(&kv_request("hit", Some(b"red"), Some(b"blue")))
                .unwrap();
            hit.require_committed().unwrap();
            assert!(hit.applied);
            assert_eq!(read().value.as_deref(), Some(b"red".as_slice()));

            let delete = app.kv_delete(&kv_request("delete", None, None)).unwrap();
            delete.require_committed().unwrap();
            assert!(delete.applied);
            let missing = read();
            assert!(!missing.found && missing.value.is_none());

            for (id, ack) in [("miss", miss), ("hit", hit), ("delete", delete)] {
                assert_eq!(
                    receipt_fields(&kv_receipt(&app, id)),
                    receipt_fields(&ack),
                    "{id}"
                );
            }
        }
        assert_eq!(
            receipt_fields(&kv_receipt(&app, "put")).to_string(),
            fs::read_to_string("put-receipt.json").unwrap()
        );
        app.close().unwrap();
        assert_eq!(app.ready().unwrap_err().code, "closed");
    }
    println!("app-child-complete");
}

#[test]
fn direct_local_reopens_on_disk() {
    let sandbox = Sandbox::new();
    let vars = [("RHIZA_APP_MODE", "direct"), ("RHIZA_LOCAL", "true")];
    sandbox.run("seed", "data", &vars);
    sandbox.run("read", "data", &vars);
}

#[test]
fn direct_single_voter_reopens_on_disk() {
    let sandbox = Sandbox::new();
    let vars = [
        ("RHIZA_APP_MODE", "direct"),
        ("RHIZA_LOCAL", "false"),
        ("RHIZA_PEER_ADDR", "127.0.0.1:0"),
        ("RHIZA_BIND_ADDR", "127.0.0.1:0"),
    ];
    sandbox.run("seed", "voter", &vars);
    sandbox.run("read", "voter", &vars);
}

#[test]
fn direct_local_restores_from_filesystem_backup() {
    let sandbox = Sandbox::new();
    let archive = sandbox.0.join("archive");
    fs::create_dir(&archive).unwrap();
    let vars = [
        ("RHIZA_APP_MODE", "direct"),
        ("RHIZA_LOCAL", "true"),
        ("RHIZA_OBJSTORE_PROVIDER", "filesystem"),
        ("RHIZA_OBJSTORE_DIR", archive.to_str().unwrap()),
        ("RHIZA_OBJSTORE_DURABILITY", "before-ack"),
    ];
    sandbox.run("seed", "original", &vars);
    assert!(!sandbox.0.join("restored").exists());
    sandbox.run("read", "restored", &vars);
}

#[test]
fn guarded_open_never_falls_back_or_accepts_direct() {
    let sandbox = Sandbox::new();
    for guard in ["", "before-ack-guard-v1"] {
        sandbox.run(
            "guard",
            "unexpected",
            &[
                ("RHIZA_GENERATION_GUARD", guard),
                ("RHIZA_APP_MODE", "direct"),
                ("RHIZA_LOCAL", "true"),
            ],
        );
    }
    assert!(!sandbox.0.join("unexpected").exists());
}

#[test]
fn invalid_modes_never_fall_back_to_direct() {
    let sandbox = Sandbox::new();
    for mode in ["", "managed", "unknown"] {
        sandbox.run(
            "reject",
            "unexpected",
            &[("RHIZA_APP_MODE", mode), ("RHIZA_LOCAL", "true")],
        );
    }
    sandbox.run("reject", "unexpected", &[("RHIZA_LOCAL", "true")]);
    for key in [
        "RHIZA_CLUSTER_UID",
        "RHIZA_CLUSTER_NAME",
        "POD_NAME",
        "POD_UID",
        "POD_NAMESPACE",
    ] {
        for value in ["", "partial"] {
            sandbox.run(
                "reject",
                "unexpected",
                &[
                    ("RHIZA_APP_MODE", "direct"),
                    ("RHIZA_LOCAL", "true"),
                    (key, value),
                ],
            );
        }
    }
    fs::write(sandbox.0.join("invalid.json"), "{}").unwrap();
    fs::write(sandbox.0.join("trailing.json"), "{}{}").unwrap();
    for path in ["", "missing.json", "invalid.json", "trailing.json"] {
        sandbox.run(
            "reject",
            "unexpected",
            &[
                ("RHIZA_APP_MODE", "direct"),
                ("RHIZA_LOCAL", "true"),
                ("RHIZA_PVC_CONFIG", path),
            ],
        );
    }
    assert!(!sandbox.0.join("unexpected").exists());
}
