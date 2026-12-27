//! HTTP tests for CDS Hooks feedback persistence.

use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use cds_server::{
    build_router,
    feedback_store::{FeedbackStore, guidance_response_id},
    fhir_write_auth::FixedBearerAuth,
    invocation_ledger::{InvocationLedger, LedgerEntry},
    kr_manifest::demo_manifest,
    services::CdsEvalBackend,
    test_support::{TEST_TENANT, app_state, demo_invoke_body, sign_jwt},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, Request as MockRequest, ResponseTemplate};

fn ensure_test_metrics() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        helios_observability::metrics::init("cds-server-feedback-test");
    });
}

fn feedback_body(hook: &str, tenant: &str, card: &str) -> Value {
    json!({
        "feedback": [{
            "card": card,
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
            "practitionerId": "1",
            "hookInstance": hook,
            "tenantId": tenant,
            "encounterId": "enc-1"
        }
    })
}

fn state_with_store(
    store: Option<Arc<FeedbackStore>>,
    ledger: Arc<InvocationLedger>,
) -> cds_server::AppState {
    ensure_test_metrics();
    app_state(&demo_manifest(), CdsEvalBackend::Demo, store, ledger)
}

async fn post_json(app: axum::Router, path: &str, body: Value) -> (StatusCode, String) {
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {}", sign_jwt(path)))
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

async fn invoke_card(state: cds_server::AppState) -> String {
    let (status, text) = post_json(
        build_router(state),
        "/cds-services/atrius-patient-view",
        demo_invoke_body("pat-1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let v: Value = serde_json::from_str(&text).unwrap();
    v["cards"][0]["uuid"].as_str().unwrap().to_string()
}

fn store_for(mock: &MockServer, ledger: Arc<InvocationLedger>) -> Arc<FeedbackStore> {
    Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        mock.uri(),
        Arc::new(FixedBearerAuth::new("test-token")),
        TEST_TENANT.into(),
        ledger,
    ))
}

#[tokio::test]
async fn unset_feedback_store_is_502() {
    let ledger = Arc::new(InvocationLedger::new());
    let state = state_with_store(None, ledger.clone());
    let card = invoke_card(state.clone()).await;
    let (status, _) = post_json(
        build_router(state),
        "/cds-services/atrius-patient-view/feedback",
        feedback_body("550e8400-e29b-41d4-a716-446655440000", TEST_TENANT, &card),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn unknown_card_is_404() {
    let mock = MockServer::start().await;
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let (status, text) = post_json(
        build_router(state_with_store(Some(store), ledger)),
        "/cds-services/atrius-patient-view/feedback",
        feedback_body("hook-1", TEST_TENANT, "missing-card"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{text}");
}

#[tokio::test]
async fn feedback_request_without_atrius_context_is_400() {
    let mock = MockServer::start().await;
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let body = json!({
        "feedback": [{
            "card": "card-1",
            "outcome": "accepted",
            "outcomeTimestamp": "2026-07-11T10:00:00Z"
        }]
    });
    let (status, text) = post_json(
        build_router(state_with_store(Some(store), ledger)),
        "/cds-services/atrius-patient-view/feedback",
        body,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn tenant_mismatch_is_400() {
    let mock = MockServer::start().await;
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let (status, _) = post_json(
        build_router(state_with_store(Some(store), ledger)),
        "/cds-services/atrius-patient-view/feedback",
        feedback_body("hook-1", "other-hospital", "card-1"),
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

    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let state = state_with_store(Some(store), ledger);
    let card = invoke_card(state.clone()).await;
    let body = feedback_body("550e8400-e29b-41d4-a716-446655440000", TEST_TENANT, &card);
    let (status, text) = post_json(
        build_router(state.clone()),
        "/cds-services/atrius-patient-view/feedback",
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{text}");
    let (status, _) = post_json(
        build_router(state),
        "/cds-services/atrius-patient-view/feedback",
        body,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let writes = stored.lock().unwrap();
    assert_eq!(writes.len(), 2);
    let expected_id = guidance_response_id(
        TEST_TENANT,
        "atrius-patient-view",
        "550e8400-e29b-41d4-a716-446655440000",
        &card,
    );
    assert_eq!(writes[0]["id"], expected_id);
    assert_eq!(writes[0]["subject"]["reference"], "Patient/pat-1");
    assert_eq!(writes[1]["id"], expected_id);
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
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let state = state_with_store(Some(store), ledger);
    let card = invoke_card(state.clone()).await;
    let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
    let writer_logs = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || LogWriter(writer_logs.clone()))
        .with_max_level(tracing::Level::TRACE)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let (status, _) = post_json(
        build_router(state),
        "/cds-services/atrius-patient-view/feedback",
        feedback_body("550e8400-e29b-41d4-a716-446655440000", TEST_TENANT, &card),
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
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(&mock, ledger.clone());
    let state = state_with_store(Some(store), ledger);
    let card = invoke_card(state.clone()).await;
    let second = invoke_card(state.clone()).await;
    let mut body = feedback_body(HOOK, TEST_TENANT, &card);
    body["feedback"].as_array_mut().unwrap().push(json!({
        "card": second,
        "outcome": "accepted",
        "outcomeTimestamp": "2026-07-11T10:00:00Z"
    }));
    let (status, _) = post_json(
        build_router(state),
        "/cds-services/atrius-patient-view/feedback",
        body,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(mock.received_requests().await.unwrap().len(), 1);
}

const HOOK: &str = "550e8400-e29b-41d4-a716-446655440000";

async fn feedback_status(
    state: cds_server::AppState,
    path: &str,
    body: Value,
) -> (StatusCode, Value) {
    let (status, text) = post_json(build_router(state), path, body).await;
    let outcome = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, outcome)
}

fn put_mock_state(mock: &MockServer) -> (cds_server::AppState, Arc<InvocationLedger>) {
    let ledger = Arc::new(InvocationLedger::new());
    let store = store_for(mock, ledger.clone());
    (state_with_store(Some(store), ledger.clone()), ledger)
}

#[tokio::test]
async fn one_unknown_entry_writes_nothing() {
    let mock = MockServer::start().await;
    let (state, _) = put_mock_state(&mock);
    let card = invoke_card(state.clone()).await;
    let mut body = feedback_body(HOOK, TEST_TENANT, &card);
    body["feedback"].as_array_mut().unwrap().push(json!({
        "card": "not-issued",
        "outcome": "accepted",
        "outcomeTimestamp": "2026-07-11T10:00:00Z"
    }));
    let (status, outcome) =
        feedback_status(state, "/cds-services/atrius-patient-view/feedback", body).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(outcome["resourceType"], "OperationOutcome");
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn card_issued_by_another_service_is_404() {
    let mock = MockServer::start().await;
    let (state, ledger) = put_mock_state(&mock);
    ledger.record(
        "other-card".into(),
        LedgerEntry::new(
            TEST_TENANT.into(),
            "other-service".into(),
            HOOK.into(),
            "pat-1".into(),
            None,
            "Practitioner/1".into(),
            "https://atrius.in/fhir/PlanDefinition/x|1".into(),
            "act".into(),
        ),
    );
    let (status, _) = feedback_status(
        state,
        "/cds-services/atrius-patient-view/feedback",
        feedback_body(HOOK, TEST_TENANT, "other-card"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn context_that_differs_from_the_ledger_is_409() {
    let mock = MockServer::start().await;
    let (state, _) = put_mock_state(&mock);
    let card = invoke_card(state.clone()).await;
    let mut other_patient = feedback_body(HOOK, TEST_TENANT, &card);
    other_patient["atriusContext"]["patientId"] = json!("pat-2");
    let mut other_hook = feedback_body(HOOK, TEST_TENANT, &card);
    other_hook["atriusContext"]["hookInstance"] = json!("6f1c2d3e-0000-4000-8000-000000000000");
    let mut other_clinician = feedback_body(HOOK, TEST_TENANT, &card);
    other_clinician["atriusContext"]["practitionerId"] = json!("2");
    for body in [other_patient, other_hook, other_clinician] {
        let (status, outcome) = feedback_status(
            state.clone(),
            "/cds-services/atrius-patient-view/feedback",
            body,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{outcome}");
    }
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn suggestion_not_on_the_card_is_400() {
    let mock = MockServer::start().await;
    let (state, _) = put_mock_state(&mock);
    let card = invoke_card(state.clone()).await;
    let mut body = feedback_body(HOOK, TEST_TENANT, &card);
    body["feedback"][0]["outcome"] = json!("accepted");
    body["feedback"][0]
        .as_object_mut()
        .unwrap()
        .remove("overrideReason");
    body["feedback"][0]["acceptedSuggestions"] = json!([{ "id": "someone-elses-suggestion" }]);
    let (status, outcome) =
        feedback_status(state, "/cds-services/atrius-patient-view/feedback", body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        outcome.to_string().contains("acceptedSuggestions"),
        "{outcome}"
    );
    assert!(mock.received_requests().await.unwrap().is_empty());
}
