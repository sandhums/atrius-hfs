//! HTTP tests for CDS Hooks feedback persistence.

use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use cds_server::{
    AppState, build_router,
    feedback_store::{FeedbackStore, guidance_response_id},
    fhir_write_auth::{NoFhirWriteAuth, StaticBearerAuth},
    kr_manifest::demo_manifest,
    services::{CdsEvalBackend, registry_from_manifest},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{header, method, path_regex};
use wiremock::{Mock, MockServer, Request as MockRequest, ResponseTemplate};

fn ensure_test_metrics() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        helios_observability::metrics::init("cds-server-feedback-test");
    });
}

fn feedback_body(hook: &str, tenant: &str) -> Value {
    json!({
        "feedback": [{
            "card": "card-1",
            "outcome": "overridden",
            "overrideReason": {
                "reason": {
                    "code": "clinical-judgment",
                    "system": "https://atrius.in/fhir/CodeSystem/atrius-in-cds-override-reason",
                    "display": "Clinical judgment"
                },
                "userComment": "secret-comment-do-not-log"
            },
            "outcomeTimestamp": "2026-07-11T10:00:00Z"
        }],
        "atriusContext": {
            "patientId": "pat-1",
            "practitionerId": "prac-1",
            "hookInstance": hook,
            "tenantId": tenant,
            "encounterId": "enc-1"
        }
    })
}

fn state_with_store(store: Option<Arc<FeedbackStore>>) -> AppState {
    ensure_test_metrics();
    AppState {
        registry: registry_from_manifest(&demo_manifest(), CdsEvalBackend::Demo, store),
        kr_readiness: None,
        subscription_notify: None,
        analytics: cds_server::analytics::AnalyticsState::default(),
    }
}

async fn post_feedback(app: axum::Router, body: Value) -> (StatusCode, String) {
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cds-services/atrius-patient-view/feedback")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn unset_feedback_store_is_502() {
    let (status, _) = post_feedback(
        build_router(state_with_store(None), false),
        feedback_body("hook-1", "atrius-gurugram"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn feedback_request_without_atrius_context_is_400() {
    let mock = MockServer::start().await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let body = json!({
        "feedback": [{
            "card": "card-1",
            "outcome": "accepted",
            "outcomeTimestamp": "2026-07-11T10:00:00Z"
        }]
    });
    let (status, text) =
        post_feedback(build_router(state_with_store(Some(store)), false), body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn tenant_mismatch_is_400() {
    let mock = MockServer::start().await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let (status, _) = post_feedback(
        build_router(state_with_store(Some(store)), false),
        feedback_body("hook-1", "other-hospital"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn success_puts_one_guidance_response_and_retry_replaces() {
    let mock = MockServer::start().await;
    let stored: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let stored_clone = stored.clone();
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .respond_with(move |req: &MockRequest| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            stored_clone.lock().unwrap().push(body);
            ResponseTemplate::new(200)
        })
        .mount(&mock)
        .await;

    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let app_state = state_with_store(Some(store));
    let body = feedback_body("hook-1", "atrius-gurugram");
    let (status, _) = post_feedback(build_router(app_state.clone(), false), body.clone()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = post_feedback(build_router(app_state, false), body).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let writes = stored.lock().unwrap();
    assert_eq!(writes.len(), 2);
    let expected_id =
        guidance_response_id("atrius-gurugram", "atrius-patient-view", "hook-1", "card-1");
    assert_eq!(writes[0]["id"], expected_id);
    assert_eq!(writes[0]["subject"]["reference"], "Patient/pat-1");
    assert_eq!(writes[1]["id"], expected_id);
}

#[tokio::test]
async fn two_hook_instances_write_two_ids() {
    let mock = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let state = state_with_store(Some(store));
    post_feedback(
        build_router(state.clone(), false),
        feedback_body("hook-a", "atrius-gurugram"),
    )
    .await;
    post_feedback(
        build_router(state, false),
        feedback_body("hook-b", "atrius-gurugram"),
    )
    .await;
    let reqs = mock.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 2);
    assert_ne!(reqs[0].url.path(), reqs[1].url.path());
}

#[tokio::test]
async fn failed_write_logs_omit_user_comment() {
    let mock = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({
            "resourceType": "OperationOutcome",
            "issue": [{ "diagnostics": "write failed" }]
        })))
        .mount(&mock)
        .await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
    let writer_logs = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || LogWriter(writer_logs.clone()))
        .with_max_level(tracing::Level::TRACE)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let (status, _) = post_feedback(
        build_router(state_with_store(Some(store)), false),
        feedback_body("hook-1", "atrius-gurugram"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let captured = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
    assert!(
        !captured.contains("secret-comment-do-not-log"),
        "failed-write logs leaked userComment: {captured}"
    );
}

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn persist_failure_is_502_and_stops_later_entries() {
    let mock = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({
            "resourceType": "OperationOutcome",
            "issue": [{ "diagnostics": "write failed" }]
        })))
        .mount(&mock)
        .await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let mut body = feedback_body("hook-1", "atrius-gurugram");
    body["feedback"].as_array_mut().unwrap().push(json!({
        "card": "card-2",
        "outcome": "accepted",
        "outcomeTimestamp": "2026-07-11T10:00:00Z"
    }));
    let (status, _) = post_feedback(build_router(state_with_store(Some(store)), false), body).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(mock.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn unauthenticated_write_against_401_is_502() {
    let mock = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&mock)
        .await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        Some("atrius-gurugram".into()),
    ));
    let (status, _) = post_feedback(
        build_router(state_with_store(Some(store)), false),
        feedback_body("hook-1", "atrius-gurugram"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn bearer_write_succeeds() {
    let mock = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(r"^/GuidanceResponse/[0-9a-f-]+$"))
        .and(header("authorization", "Bearer test-token"))
        .and(header("X-Tenant-ID", "atrius-gurugram"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(StaticBearerAuth::new("test-token")),
        Some("atrius-gurugram".into()),
    ));
    let (status, _) = post_feedback(
        build_router(state_with_store(Some(store)), false),
        feedback_body("hook-1", "atrius-gurugram"),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn unset_tenant_is_502() {
    let mock = MockServer::start().await;
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(NoFhirWriteAuth),
        None,
    ));
    let (status, _) = post_feedback(
        build_router(state_with_store(Some(store)), false),
        feedback_body("hook-1", "atrius-gurugram"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}
