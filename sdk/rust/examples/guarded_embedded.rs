//! Isolated Kind fixture only. Unauthenticated SQL; not a production HTTP server.
//! One request per connection, fixed worker count, no proxy or retries.
use rhizadb::{GuardProbeResponse, ManagedDb, ManagedExecuteRequest, ManagedQueryRequest};
use serde::Deserialize;
use serde_json::json;
use std::{
    io::{self, BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

type Reply = (u16, String);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Execute {
    request_id: String,
    sql: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    sql: String,
    consistency: String,
}

fn unavailable(err: rhizadb::Error) -> Reply {
    if err.is_archive_sealed() {
        return (503, "archive sealed\n".into());
    }
    (503, "operation failed or outcome unknown\n".into())
}

fn route(db: &ManagedDb, method: &str, target: &str, auth: &[&str], body: &[u8]) -> Reply {
    let invalid = || (400, "invalid request or missing request_id\n".into());
    match (method, target) {
        ("GET", "/readyz") => match db.ready_with_timeout(Duration::from_secs(2)) {
            Ok(true) => (200, String::new()),
            _ => (503, "database not ready\n".into()),
        },
        (_, path) if path.split('?').next() == Some("/recovery/probe") => {
            match db.guard_probe(method, target, auth) {
                Ok(GuardProbeResponse { status, body }) => (status, body),
                Err(_) => (503, "probe unavailable\n".into()),
            }
        }
        ("POST", "/execute") => {
            let Ok(req) = serde_json::from_slice::<Execute>(body) else {
                return invalid();
            };
            if req.request_id.is_empty() {
                return invalid();
            }
            let result = match db.execute(&ManagedExecuteRequest::sql(req.request_id, req.sql)) {
                Ok(result) => result,
                Err(err) => return unavailable(err),
            };
            let r = result.receipt;
            (
                200,
                json!({
                    "slot": r.slot, "status": r.status, "applied": r.applied,
                    "error_code": r.error_code, "rows_affected": r.rows_affected,
                    "last_insert_id": r.last_insert_id, "retry_through_slot": r.retry_through_slot
                })
                .to_string(),
            )
        }
        ("POST", "/query") => {
            let Ok(req) = serde_json::from_slice::<Query>(body) else {
                return invalid();
            };
            if !matches!(req.consistency.as_str(), "local" | "linearizable") {
                return invalid();
            }
            let q = match db.query(&ManagedQueryRequest::new(req.sql).consistency(req.consistency))
            {
                Ok(q) => q,
                Err(err) => return unavailable(err),
            };
            (
                200,
                json!({
                    "columns": q.columns, "rows": q.rows,
                    "applied_slot": q.applied_slot, "consensus_tip": q.consensus_tip
                })
                .to_string(),
            )
        }
        _ => (404, String::new()),
    }
}

struct Request {
    method: String,
    target: String,
    auth: Vec<String>,
    body: Vec<u8>,
}

fn read_request(reader: impl BufRead) -> Option<Request> {
    let mut headers = reader.take(16 << 10);
    let mut line = String::new();
    headers.read_line(&mut line).ok()?;
    let mut parts = line.strip_suffix("\r\n")?.split(' ');
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    if parts.next()? != "HTTP/1.1" || parts.next().is_some() {
        return None;
    }
    let mut auth = Vec::new();
    let mut length = None;
    loop {
        line.clear();
        headers.read_line(&mut line).ok()?;
        let field = line.strip_suffix("\r\n")?;
        if field.is_empty() {
            break;
        }
        let (name, value) = field.split_once(':')?;
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            return None;
        }
        let value = value.trim_matches([' ', '\t']);
        match name.to_ascii_lowercase().as_str() {
            "authorization" => auth.push(value.to_owned()),
            "transfer-encoding" => return None,
            "content-length" if length.is_some() => return None,
            "content-length" => length = Some(value.parse::<usize>().ok()?),
            _ => {}
        }
    }
    let size = length.unwrap_or(0);
    if size > 1 << 20 {
        return None;
    }
    let mut body = vec![0; size];
    headers.into_inner().read_exact(&mut body).ok()?;
    Some(Request {
        method,
        target,
        auth,
        body,
    })
}

fn serve(db: &ManagedDb, mut stream: TcpStream) -> io::Result<()> {
    let timeout = Some(Duration::from_secs(5));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    let (status, body) = match read_request(BufReader::new(&stream)) {
        Some(req) => {
            let auth: Vec<_> = req.auth.iter().map(String::as_str).collect();
            route(db, &req.method, &req.target, &auth, &req.body)
        }
        None => (400, String::new()),
    };
    let mime = if status == 200 {
        "application/json"
    } else {
        "text/plain"
    };
    write!(stream, "HTTP/1.1 {status} Response\r\nConnection: close\r\nCache-Control: no-store\r\nContent-Type: {mime}\r\nContent-Length: {}\r\n\r\n{body}", body.len())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = ManagedDb::open_guarded_from_env()?;
    let listener = TcpListener::bind("0.0.0.0:8080")?;
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for stream in listener.incoming().flatten() {
                    let _ = serve(&db, stream);
                }
            });
        }
    });
    db.close()?;
    Ok(())
}

#[test]
fn preserve_duplicate_credentials_and_reject_ambiguous_framing() {
    let request = b"GET /recovery/probe?nonce=test HTTP/1.1\r\nAuthorization: first\r\nauthorization: second\r\n\r\n";
    let req = read_request(&request[..]).unwrap();
    assert_eq!(req.auth, ["first", "second"]);
    assert_eq!(req.target, "/recovery/probe?nonce=test");
    assert!(read_request(
        &b"POST /query HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 0\r\n\r\nX"[..]
    )
    .is_none());
}
