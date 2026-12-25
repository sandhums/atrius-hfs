//! FHIR OperationOutcome bodies for every cds-server error response.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use helios_cds_hooks::CdsHooksError;
use serde_json::{Value, json};

/// Build an OperationOutcome JSON value for one issue.
#[must_use]
pub fn operation_outcome(severity: &str, code: &str, diagnostics: &str) -> Value {
    json!({
        "resourceType": "OperationOutcome",
        "issue": [{
            "severity": severity,
            "code": code,
            "diagnostics": diagnostics
        }]
    })
}

fn issue_for_status(status: StatusCode) -> (&'static str, &'static str) {
    match status.as_u16() {
        400 => ("error", "invalid"),
        401 => ("error", "login"),
        403 => ("error", "forbidden"),
        404 => ("error", "not-found"),
        409 => ("error", "conflict"),
        412 => ("error", "business-rule"),
        422 => ("error", "processing"),
        502..=504 => ("error", "transient"),
        _ => ("error", "exception"),
    }
}

/// HTTP response: status + `application/fhir+json` OperationOutcome.
pub fn outcome_response(status: StatusCode, diagnostics: impl AsRef<str>) -> Response {
    let (severity, code) = issue_for_status(status);
    let body = operation_outcome(severity, code, diagnostics.as_ref());
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/fhir+json")],
        body.to_string(),
    )
        .into_response()
}

/// Map a [`CdsHooksError`] to an OperationOutcome response.
pub fn cds_error_response(err: CdsHooksError) -> Response {
    let status =
        StatusCode::from_u16(err.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    outcome_response(status, err.to_string())
}

/// Map a raw status + message (webhook, admin, middleware) to an OperationOutcome.
pub fn status_error(status: StatusCode, diagnostics: impl AsRef<str>) -> Response {
    outcome_response(status, diagnostics)
}
