//! Integration smoke tests for CDS router.

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use cds_server::{
    build_router,
    kr_manifest::parse_manifest_json,
    services::CdsEvalBackend,
    test_support::{TEST_METRICS_TOKEN, app_state, demo_invoke_body, demo_state, sign_jwt},
};
use serde_json::json;
use std::sync::{Arc, Once};
use tower::ServiceExt;

fn ensure_test_metrics() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        helios_observability::metrics::init("cds-server-test");
    });
}

fn authed(method: &str, path: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {}", sign_jwt(path)))
        .header("content-type", "application/json")
        .body(body)
        .unwrap()
}

#[tokio::test]
async fn health_ok() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let res = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn unauthenticated_discovery_is_401() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let res = app
        .oneshot(
            Request::builder()
                .uri("/cds-services")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["resourceType"], "OperationOutcome");
}

#[tokio::test]
async fn discovery_includes_service_id() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let res = app
        .oneshot(authed("GET", "/cds-services", Body::empty()))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let services = v["services"].as_array().expect("services array");
    assert!(
        services.iter().any(|s| s["id"] == "atrius-patient-view"),
        "{services:?}"
    );
}

#[tokio::test]
async fn patient_view_hook_returns_cards() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let payload = demo_invoke_body("1288992");
    let res = app
        .oneshot(authed(
            "POST",
            "/cds-services/atrius-patient-view",
            Body::from(payload.to_string()),
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let cards = v["cards"].as_array().expect("cards");
    assert!(!cards.is_empty());
    let uuid = cards[0]["uuid"].as_str().expect("uuid");
    assert_ne!(uuid, "atrius-patient-view");
    assert_eq!(
        cards[0]["extension"]["https://atrius.in/fhir/cds-hooks/extension/plan-action-id"],
        "atrius-patient-view"
    );
    let provenance =
        &cards[0]["extension"]["https://atrius.in/fhir/cds-hooks/extension/provenance"];
    assert!(
        provenance["catalogVersion"]
            .as_str()
            .is_some_and(|v| !v.is_empty()),
        "{provenance}"
    );
    assert!(provenance.get("planDefinition").is_some(), "{provenance}");
    assert!(provenance.get("libraryVersion").is_some(), "{provenance}");
}

#[tokio::test]
async fn discovery_advertises_fhir_scopes() {
    ensure_test_metrics();
    let m = parse_manifest_json(
        br#"{"services":[{
            "id":"scoped","hook":"patient-view","description":"d",
            "libraryId":"L","expression":"E",
            "fhirScopes":["user/Patient.rs","user/Observation.rs"]
        }]}"#,
    )
    .unwrap();
    let app = build_router(app_state(
        &m,
        CdsEvalBackend::Demo,
        None,
        Arc::new(cds_server::invocation_ledger::InvocationLedger::new()),
    ));
    let res = app
        .oneshot(authed("GET", "/cds-services", Body::empty()))
        .await
        .unwrap();
    let (status, v) = json_body(res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v["services"][0]["extension"]["https://atrius.in/fhir/cds-hooks/extension/fhir-scopes"],
        json!(["user/Patient.rs", "user/Observation.rs"])
    );
}

async fn json_body(res: axum::response::Response) -> (StatusCode, serde_json::Value) {
    let status = res.status();
    let content_type = res
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    if status.is_client_error() || status.is_server_error() {
        assert!(
            content_type.starts_with("application/fhir+json"),
            "{status} content-type {content_type}"
        );
    }
    (status, v)
}

#[tokio::test]
async fn axum_rejections_are_operation_outcomes() {
    ensure_test_metrics();
    let cases = [
        authed(
            "POST",
            "/cds-services/atrius-patient-view",
            Body::from("{not json"),
        ),
        authed(
            "POST",
            "/cds-services/atrius-patient-view",
            Body::from("{}"),
        ),
        authed("GET", "/cds-services/atrius-patient-view", Body::empty()),
        authed("GET", "/no-such-route", Body::empty()),
    ];
    let expected = [
        StatusCode::BAD_REQUEST,
        StatusCode::UNPROCESSABLE_ENTITY,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_FOUND,
    ];
    for (req, want) in cases.into_iter().zip(expected) {
        let uri = req.uri().to_string();
        let res = build_router(demo_state()).oneshot(req).await.unwrap();
        let (status, v) = json_body(res).await;
        assert_eq!(status, want, "{uri}: {v}");
        assert_eq!(v["resourceType"], "OperationOutcome", "{uri}: {v}");
        assert_eq!(v["issue"][0]["severity"], "error", "{uri}: {v}");
    }
}

#[tokio::test]
async fn encounter_start_hook_returns_cards() {
    let json = r#"{"services":[{
        "id":"er-chest-pain",
        "hook":"encounter-start",
        "description":"ER chest pain pathway",
        "libraryId":"L",
        "expression":"E"
    }]}"#;
    let m = parse_manifest_json(json.as_bytes()).unwrap();
    ensure_test_metrics();
    let app = build_router(app_state(
        &m,
        CdsEvalBackend::Demo,
        None,
        Arc::new(cds_server::invocation_ledger::InvocationLedger::new()),
    ));
    let payload = json!({
        "hook": "encounter-start",
        "hookInstance": "550e8400-e29b-41d4-a716-446655440000",
        "fhirServer": "http://127.0.0.1:8082",
        "fhirAuthorization": {
            "access_token": "tok",
            "token_type": "Bearer",
            "expires_in": 300,
            "scope": "openid",
            "subject": "Practitioner/1",
            "patient": "1288992"
        },
        "context": {
            "userId": "Practitioner/1",
            "patientId": "1288992",
            "encounterId": "enc-1"
        }
    });
    let res = app
        .oneshot(authed(
            "POST",
            "/cds-services/er-chest-pain",
            Body::from(payload.to_string()),
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn discovery_lists_multiple_kr_manifest_services() {
    let json = r#"{"services":[
        {"id":"svc-a","hook":"patient-view","description":"A","libraryId":"L1","expression":"E1"},
        {"id":"svc-b","hook":"patient-view","description":"B","libraryId":"L2","expression":"E2"}
    ]}"#;
    let m = parse_manifest_json(json.as_bytes()).unwrap();
    ensure_test_metrics();
    let app = build_router(app_state(
        &m,
        CdsEvalBackend::Demo,
        None,
        Arc::new(cds_server::invocation_ledger::InvocationLedger::new()),
    ));
    let res = app
        .oneshot(authed("GET", "/cds-services", Body::empty()))
        .await
        .unwrap();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let ids: Vec<_> = v["services"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    assert!(ids.contains(&"svc-a"));
    assert!(ids.contains(&"svc-b"));
}

#[tokio::test]
async fn analytics_routes_are_absent() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let res = app
        .oneshot(authed("POST", "/v1/measure/evaluate", Body::from("{}")))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn metrics_without_the_metrics_token_is_401() {
    ensure_test_metrics();
    for auth in [None, Some(format!("Bearer {}", sign_jwt("/metrics")))] {
        let mut req = Request::builder().uri("/metrics");
        if let Some(ref auth) = auth {
            req = req.header("authorization", auth);
        }
        let res = build_router(demo_state())
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "auth={auth:?}");
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["resourceType"], "OperationOutcome");
    }
}

#[tokio::test]
async fn metrics_endpoint_exposes_prometheus_text() {
    ensure_test_metrics();
    let app = build_router(demo_state());
    let res = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header("authorization", format!("Bearer {TEST_METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("uptime_seconds") || text.contains("#"),
        "unexpected metrics body: {text}"
    );
}
