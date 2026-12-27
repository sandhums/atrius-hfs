//! FHIR OperationOutcome bodies for every cds-server error response.

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use helios_cds_hooks::CdsHooksError;
use serde_json::{Value, json};

const FHIR_JSON: &str = "application/fhir+json";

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
    fhir_json(status, body.to_string())
}

fn fhir_json(status: StatusCode, body: String) -> Response {
    (
        status,
        [(axum::http::header::CONTENT_TYPE, FHIR_JSON)],
        body,
    )
        .into_response()
}

/// Map a [`CdsHooksError`] to an OperationOutcome response. An upstream
/// OperationOutcome is returned as the engine produced it.
pub fn cds_error_response(err: CdsHooksError) -> Response {
    let status =
        StatusCode::from_u16(err.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match err {
        CdsHooksError::UpstreamOutcome(outcome) => fhir_json(status, outcome.to_string()),
        other => outcome_response(status, other.to_string()),
    }
}

/// Map a raw status + message (webhook, admin, middleware) to an OperationOutcome.
pub fn status_error(status: StatusCode, diagnostics: impl AsRef<str>) -> Response {
    outcome_response(status, diagnostics)
}

/// Largest framework error body carried into `diagnostics`.
const MAX_DIAGNOSTICS_BYTES: usize = 4096;

/// Middleware: rewrites an error response that is not already FHIR JSON (Axum's
/// JSON and path rejections, the unmatched-route 404, the 405) as an
/// OperationOutcome, so every error cds-server returns has one shape.
pub async fn ensure_outcome(request: Request, next: Next) -> Response {
    let response = next.run(request).await;
    let status = response.status();
    let is_fhir = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with(FHIR_JSON));
    if !(status.is_client_error() || status.is_server_error()) || is_fhir {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let text = axum::body::to_bytes(body, MAX_DIAGNOSTICS_BYTES)
        .await
        .map(|b| String::from_utf8_lossy(&b).trim().to_string())
        .unwrap_or_default();
    let diagnostics = if text.is_empty() {
        status.canonical_reason().unwrap_or("error").to_string()
    } else {
        text
    };
    let (severity, code) = issue_for_status(status);
    parts.headers.remove(header::CONTENT_LENGTH);
    parts
        .headers
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(FHIR_JSON));
    Response::from_parts(
        parts,
        Body::from(operation_outcome(severity, code, &diagnostics).to_string()),
    )
}
