//! HTTP handlers for CDS Hooks discovery, invocation, feedback, and catalog reload.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use helios_cds_hooks::{CdsRequest, CdsResponse, DiscoveryResponse};

use crate::AppState;
use crate::feedback_store::AtriusFeedbackRequest;
use crate::operation_outcome::{cds_error_response, status_error};

pub async fn health() -> &'static str {
    "ok"
}

/// Readiness: KR library + PlanDefinition pins probed at startup when `CDS_VALIDATE_KR_LIBRARIES` is enabled.
pub async fn ready(State(state): State<AppState>) -> Response {
    let snapshot = state.catalog.load();
    match &snapshot.kr_readiness {
        None => Json(serde_json::json!({
            "status": "ready",
            "krLibraries": "not_checked",
            "krPlanDefinitions": "not_checked"
        }))
        .into_response(),
        Some(report) if report.ok => Json(serde_json::json!({
            "status": "ready",
            "krLibraries": "ok",
            "krPlanDefinitions": if report.plan_definition_pins.is_empty() { "none" } else { "ok" },
            "libraryPins": report.library_pins.len(),
            "planDefinitionPins": report.plan_definition_pins.len(),
            "pins": report.library_pins.len(),
            "message": report.message
        }))
        .into_response(),
        Some(report) => status_error(StatusCode::SERVICE_UNAVAILABLE, report.message.clone()),
    }
}

pub async fn discovery(State(state): State<AppState>) -> Json<DiscoveryResponse> {
    let snapshot = state.catalog.load();
    Json(DiscoveryResponse {
        services: snapshot.registry.discovery_services(),
    })
}

pub async fn invoke_service(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<CdsRequest>,
) -> Response {
    let snapshot = state.catalog.load();
    let Some(svc) = snapshot.registry.by_id(&id) else {
        return status_error(
            StatusCode::NOT_FOUND,
            format!("unknown CDS service id: {id}"),
        );
    };

    let def = svc.definition();
    if req.hook != def.hook {
        return status_error(
            StatusCode::BAD_REQUEST,
            format!(
                "request hook `{}` does not match service `{}` hook `{}`",
                req.hook, id, def.hook
            ),
        );
    }

    match svc.invoke(&req).await {
        Ok(resp) => Json::<CdsResponse>(resp).into_response(),
        Err(e) => cds_error_response(e),
    }
}

pub async fn feedback(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<AtriusFeedbackRequest>,
) -> Response {
    let snapshot = state.catalog.load();
    let Some(svc) = snapshot.registry.by_id(&id) else {
        return status_error(
            StatusCode::NOT_FOUND,
            format!("unknown CDS service id: {id}"),
        );
    };

    match svc.feedback(&body).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => cds_error_response(e),
    }
}

pub async fn reload_catalog(State(state): State<AppState>) -> Response {
    let Some(reloader) = state.reloader.as_ref() else {
        return status_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "catalog reload is not configured",
        );
    };
    match reloader.reload().await {
        Ok(version) => Json(serde_json::json!({ "catalogVersion": version })).into_response(),
        Err(reason) => status_error(StatusCode::UNPROCESSABLE_ENTITY, reason),
    }
}
