//! Use a dedicated development database. The same binary runs in both modes.
use rhizadb::{App, ManagedExecuteRequest, ManagedQueryRequest};
use std::error::Error;
use std::time::{Duration, Instant};

fn run(app: &App) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !app.ready()? {
        if Instant::now() >= deadline {
            return Err("initial readiness timed out".into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    // Keep the ID and payload stable for this one logical operation. An
    // uncertain result is not permission to retry with another ID.
    let id = "app-demo-schema-v1";
    let ddl = "CREATE TABLE IF NOT EXISTS app_demo (id INTEGER PRIMARY KEY)";
    let sql = "SELECT COUNT(*) FROM app_demo";
    app.execute(&ManagedExecuteRequest::sql(id, ddl))?
        .require_committed()?;
    // A local read observes this host's applied state, not a quorum barrier.
    let rows = app.query(&ManagedQueryRequest::new(sql).consistency("local"))?;
    println!("rows: {:?}", rows.rows);
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut app = App::open_from_env()?;
    let result = run(&app);
    if let Err(err) = app.close() {
        if result.is_ok() {
            return Err(err.into());
        }
        eprintln!("close also failed: {}", err.code);
    }
    result
}
