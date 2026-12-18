use rhizadb::{ManagedReadReplica, ManagedReplicaConfig, ManagedRequestReceipt, MutationKind};
use serde_json::json;

#[test]
#[ignore = "requires the Go TestManagedReadReplicaBridge archive fixture"]
fn read_certified_go_archive() {
    let path = std::env::var_os("RHIZA_TEST_READER_CONFIG").unwrap();
    let raw = std::fs::read(path).unwrap();
    let config = ManagedReplicaConfig::from_json(&raw).unwrap();
    let mut reader = ManagedReadReplica::open(config.clone()).unwrap();
    assert!(reader.ready().unwrap());
    let status = reader.status().unwrap();
    assert_eq!(status.mode, "managed-read-only");
    assert_eq!(status.source, "object-store");
    assert_eq!(status.applied_slot, 3);
    assert_eq!(status.recovery_pins_created, 0);
    let kv = reader.kv_get(&[0xfe, 2]).unwrap();
    assert_eq!(kv.value, Some(vec![0, 255]));
    assert!(!reader.kv_get(b"absent").unwrap().found);
    let sql = reader.request_status(MutationKind::Sql, b"insert").unwrap();
    assert_eq!(sql.state, "committed");
    assert!(matches!(sql.receipt, Some(ManagedRequestReceipt::Sql(r)) if r.slot == Some(2)));
    let status = reader.request_status(MutationKind::Kv, &[0xff, 1]).unwrap();
    assert_eq!(status.state, "committed");
    assert!(matches!(status.receipt, Some(ManagedRequestReceipt::Kv(r)) if r.slot == 3));
    assert_eq!(
        reader
            .request_status(MutationKind::Graph, b"unsupported")
            .unwrap_err()
            .code,
        "invalid_request"
    );
    let rows = reader
        .query("SELECT id FROM items WHERE id = ?", json!([42]))
        .unwrap();
    assert_eq!(rows.rows, vec![vec![json!(42)]]);
    assert!(reader.query("DELETE FROM items", json!([])).is_err());
    reader.sync().unwrap();
    assert_eq!(reader.status().unwrap().lag_slots, 0);
    reader.close().unwrap();
    reader.close().unwrap();
    assert_eq!(reader.ready().unwrap_err().code, "invalid_handle");
    {
        let reopened = ManagedReadReplica::open(config.clone()).unwrap();
        let rows = reopened.query("SELECT id FROM items", json!([])).unwrap();
        assert_eq!(rows.rows, vec![vec![json!(42)]]);
    }
    let mut reopened = ManagedReadReplica::open(config).unwrap();
    reopened.close().unwrap();
}
