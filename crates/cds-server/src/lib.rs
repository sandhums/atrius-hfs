//! CDS Hooks HTTP server library (router builder for the `cds-server` binary).
//!
//! # Architecture
//!
//! `cds-server` sits between **CDS Clients** (EHR apps) and the **JVM clinical reasoning sidecar**:
//!
//! 1. **Discovery** — `GET /cds-services` returns services from a KR [`Binary`](crate::kr_manifest)
//!    manifest or local JSON file.
//! 2. **Invocation** — `POST /cds-services/{id}` maps hook context →
//!    [`clinical_reasoning::EvaluateExpressionRequest`] → sidecar evaluate / `$apply` → CDS [`Card`]s.
//!
//! Analytics (`/v1/measure/evaluate`, `/v1/cohorts`, `/v1/nl-views`) live in the `cr-analytics` binary.
//!
//! See `docs/clinical-reasoning/README.md` in the repo root.

pub mod analytics;
pub mod apply_context;
pub mod canonicals;
pub mod card_identity;
pub mod catalog;
pub mod client_jwt;
pub mod clinical_reasoning;
pub mod config;
pub mod cr_error;
pub mod draft_orders_digest;
pub mod feedback_store;
pub mod fhir_authorization;
pub mod fhir_write_auth;
pub mod handlers;
pub mod hook_context;
pub mod invocation_ledger;
pub mod invoke_metrics;
pub mod jwt_middleware;
pub mod kr_manifest;
pub mod kr_readiness;
pub mod library_version;
pub mod measurement_period;
pub mod operation_outcome;
pub mod services;
pub mod subscription_notifications;
pub mod test_support;

use std::sync::Arc;

use axum::{
    Router, middleware,
    routing::{get, post},
};
use helios_observability::api_token::{self, ApiToken};

use crate::catalog::{CatalogHandle, CatalogReloader};
use crate::client_jwt::SharedJwtVerifier;
use crate::subscription_notifications::SubscriptionNotifyConfig;

/// Shared Axum state.
#[derive(Clone)]
pub struct AppState {
    pub catalog: Arc<CatalogHandle>,
    pub jwt: SharedJwtVerifier,
    pub admin_token: Option<String>,
    /// Bearer for `GET /metrics` (`CDS_METRICS_TOKEN`).
    pub metrics_token: ApiToken,
    /// HFS rest-hook → critical-labs pipeline (`POST /internal/cds/fhir-notifications`).
    pub subscription_notify: Option<Arc<SubscriptionNotifyConfig>>,
    pub reloader: Option<Arc<CatalogReloader>>,
}

/// Axum router with CDS Hooks routes (state applied; ready for [`axum::serve`]).
pub fn build_router(state: AppState) -> Router {
    let metrics_token = state.metrics_token.clone();
    let metrics = helios_observability::metrics::router().route_layer(middleware::from_fn(
        move |request, next| api_token::require(metrics_token.clone(), &[], request, next),
    ));
    Router::new()
        .route("/health", get(handlers::health))
        .route("/ready", get(handlers::ready))
        .route("/cds-services", get(handlers::discovery))
        .route("/cds-services/{id}", post(handlers::invoke_service))
        .route("/cds-services/{id}/feedback", post(handlers::feedback))
        .route(
            "/internal/cds/fhir-notifications",
            post(subscription_notifications::receive_fhir_notification),
        )
        .route("/admin/catalog/reload", post(handlers::reload_catalog))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            jwt_middleware::require_client_jwt,
        ))
        .with_state(state)
        .merge(metrics)
        .layer(middleware::from_fn(helios_observability::middleware::track))
        .layer(middleware::from_fn(operation_outcome::ensure_outcome))
}
