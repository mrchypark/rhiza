use super::*;

impl Error {
    /// A guarded SQL operation encountered a sealed archive. This does not
    /// authorize retries. Commit-unknown errors retain their original code.
    pub fn is_archive_sealed(&self) -> bool {
        self.code == "archive_sealed"
    }
}

/// Send verbatim with Cache-Control: no-store. Only status 200 is JSON.
#[derive(Deserialize)]
pub struct GuardProbeResponse {
    pub status: u16,
    pub body: String,
}

impl ManagedDb {
    /// Forward the original method, raw origin-form target (including query)
    /// and every Authorization header from the private /recovery/probe route.
    /// For both Async and BeforeAck, keep this route private to the trusted
    /// operator. Never send the admin bearer to another service or log it.
    /// On Err return 503, never a cached response.
    /// The application still owns /readyz and must check its dependencies.
    pub fn guard_probe(
        &self,
        method: &str,
        target: &str,
        authorization: &[&str],
    ) -> Result<GuardProbeResponse> {
        self.call(
            "guard_probe",
            json!({
                "method": method, "target": target, "authorization": authorization
            }),
        )
    }
}

impl App {
    /// See [ManagedDb::guard_probe]. Never use this as application readiness.
    ///
    /// ```no_run
    /// use rhizadb::{App, GuardProbeResponse};
    /// // Open once with App::open_from_env() and share that same handle.
    /// // In your private router, before app middleware, on /recovery/probe:
    /// fn probe(app: &App, method: &str, raw_target: &str, auth: &[&str])
    ///     -> GuardProbeResponse {
    ///     app.guard_probe(method, raw_target, auth).unwrap_or_else(|_| {
    ///         GuardProbeResponse { status: 503, body: String::new() }
    ///     })
    /// }
    /// // Send status and body unchanged with Cache-Control: no-store.
    /// ```
    pub fn guard_probe(
        &self,
        method: &str,
        target: &str,
        authorization: &[&str],
    ) -> Result<GuardProbeResponse> {
        match self {
            Self::Managed(db) => db.guard_probe(method, target, authorization),
            Self::Direct(_) => Err(Error {
                code: "invalid_request".into(),
                message: "guarded runtime required".into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_classification_uses_decoded_code_not_message() {
        for code in ["archive_sealed", "commit_unknown", "durability_unavailable"] {
            let raw = json!({"error": {"code": code, "message": "archive sealed"}});
            let failure = decode_detailed_bytes::<Value>(raw.to_string().as_bytes()).unwrap_err();
            let error = failure.into_error();
            assert_eq!(error.code, code);
            assert_eq!(error.is_archive_sealed(), code == "archive_sealed");
        }
    }
}
