use rhizadb::{ManagedReadReplica, ManagedReplicaConfig};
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
    assert_eq!(status.applied_slot, 2);
    assert_eq!(status.recovery_pins_created, 0);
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
