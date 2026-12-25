//! Inbound BFF JWT gate for cds-server routes.

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::Response;

use crate::AppState;
use crate::catalog::constant_time_eq;
use crate::client_jwt::JwtVerifyError;
use crate::operation_outcome::status_error;

pub async fn require_client_jwt(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    if is_open_path(&path) {
        return next.run(request).await;
    }
    if path == "/internal/cds/fhir-notifications" {
        return next.run(request).await;
    }
    if path == "/admin/catalog/reload" {
        return authorize_admin(&state, request, next).await;
    }

    let auth = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    match state.jwt.verify(auth, &path).await {
        Ok(_) => next.run(request).await,
        Err(JwtVerifyError::Unauthorized(msg)) => status_error(StatusCode::UNAUTHORIZED, msg),
        Err(JwtVerifyError::Forbidden(msg)) => status_error(StatusCode::FORBIDDEN, msg),
    }
}

fn is_open_path(path: &str) -> bool {
    matches!(path, "/health" | "/ready" | "/metrics")
}

async fn authorize_admin(state: &AppState, request: Request, next: Next) -> Response {
    let Some(expected) = state.admin_token.as_deref().filter(|s| !s.is_empty()) else {
        return status_error(
            StatusCode::UNAUTHORIZED,
            "CDS_ADMIN_TOKEN is not configured",
        );
    };
    let provided = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|h| {
            h.strip_prefix("Bearer ")
                .or_else(|| h.strip_prefix("bearer "))
        })
        .map(str::trim)
        .unwrap_or("");
    if !constant_time_eq(provided, expected) {
        return status_error(StatusCode::UNAUTHORIZED, "invalid admin bearer");
    }
    next.run(request).await
}
