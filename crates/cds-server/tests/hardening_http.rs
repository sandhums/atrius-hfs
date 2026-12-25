//! HTTP tests for invoke budget, sidecar version pin, webhook durability, and catalog reload.

use std::sync::{Arc, Once};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use cds_server::catalog::{CatalogHandle, CatalogReloader, SnapshotInput, snapshot_from_manifest};
use cds_server::clinical_reasoning::{
    ClinicalReasoningClient, ClinicalReasoningConfig, FhirServiceEndpoints,
};
use cds_server::fhir_write_auth::FixedBearerAuth;
use cds_server::invocation_ledger::InvocationLedger;
use cds_server::kr_manifest::parse_manifest_json;
use cds_server::library_version::LibraryVersionPolicy;
use cds_server::services::CdsEvalBackend;
use cds_server::subscription_notifications::SubscriptionNotifyConfig;
use cds_server::test_support::{TEST_FHIR_SERVER, TEST_TENANT, app_state, sign_jwt, test_jwt};
use cds_server::{AppState, build_router};
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn ensure_test_metrics() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        helios_observability::metrics::init("cds-server-hardening-test");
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

fn apply_manifest() -> cds_server::kr_manifest::CdsServicesManifestFile {
    parse_manifest_json(
        br#"{
          "services":[{
            "id":"svc-apply",
            "hook":"patient-view",
            "description":"apply",
            "planDefinitionId":"pd1",
            "planDefinitionUrl":"https://atrius.in/fhir/PlanDefinition/pd1",
            "planDefinitionVersion":"1.0.0",
            "fhirScopes":["user/Patient.rs"]
          }]
        }"#,
    )
    .unwrap()
}

fn invoke_body() -> Value {
    json!({
        "hook": "patient-view",
        "hookInstance": "550e8400-e29b-41d4-a716-446655440000",
        "fhirServer": TEST_FHIR_SERVER,
        "fhirAuthorization": {
            "access_token": "tok",
            "token_type": "Bearer",
            "expires_in": 300,
            "scope": "openid user/Patient.rs",
            "subject": "Practitioner/1",
            "patient": "p1"
        },
        "context": { "userId": "Practitioner/1", "patientId": "p1" }
    })
}

fn sidecar_backend(uri: &str, budget: Duration) -> CdsEvalBackend {
    let client = ClinicalReasoningClient::new(
        ClinicalReasoningConfig::new(uri).request_timeout(Duration::from_secs(5)),
    )
    .unwrap();
    CdsEvalBackend::Sidecar {
        client: Arc::new(client),
        endpoints: Arc::new(FhirServiceEndpoints::new(
            TEST_FHIR_SERVER,
            "http://hts.test",
        )),
        measurement_period: None,
        fhir_server: TEST_FHIR_SERVER.into(),
        library_version_policy: LibraryVersionPolicy::default(),
        invoke_budget: budget,
        record_ledger: true,
    }
}

fn apply_ok(version: Option<&str>) -> Value {
    let mut body = json!({
        "planDefinitionId": "pd1",
        "carePlan": { "resourceType": "CarePlan", "status": "draft", "intent": "proposal" },
        "requestGroup": { "resourceType": "RequestGroup", "status": "active", "intent": "proposal", "action": [] }
    });
    if let Some(v) = version {
        body["planDefinitionVersion"] = json!(v);
    }
    body
}

async fn json_status(res: axum::response::Response) -> (StatusCode, Value) {
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, v)
}

#[tokio::test]
async fn invoke_past_budget_is_504() {
    ensure_test_metrics();
    let sidecar = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/plandefinition/apply"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(400))
                .set_body_json(apply_ok(Some("1.0.0"))),
        )
        .mount(&sidecar)
        .await;

    let app = build_router(app_state(
        &apply_manifest(),
        sidecar_backend(&sidecar.uri(), Duration::from_millis(80)),
        None,
        Arc::new(InvocationLedger::new()),
    ));
    let res = app
        .oneshot(authed(
            "POST",
            "/cds-services/svc-apply",
            Body::from(invoke_body().to_string()),
        ))
        .await
        .unwrap();
    let (status, body) = json_status(res).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert_eq!(body["resourceType"], "OperationOutcome");
}

#[tokio::test]
async fn sidecar_version_mismatch_is_502() {
    ensure_test_metrics();
    let sidecar = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/plandefinition/apply"))
        .respond_with(ResponseTemplate::new(200).set_body_json(apply_ok(Some("9.9.9"))))
        .mount(&sidecar)
        .await;

    let app = build_router(app_state(
        &apply_manifest(),
        sidecar_backend(&sidecar.uri(), Duration::from_secs(5)),
        None,
        Arc::new(InvocationLedger::new()),
    ));
    let res = app
        .oneshot(authed(
            "POST",
            "/cds-services/svc-apply",
            Body::from(invoke_body().to_string()),
        ))
        .await
        .unwrap();
    let (status, body) = json_status(res).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert_eq!(body["resourceType"], "OperationOutcome");
}

fn critical_labs_manifest() -> cds_server::kr_manifest::CdsServicesManifestFile {
    parse_manifest_json(
        br#"{
          "services":[{
            "id":"atrius-critical-labs",
            "hook":"patient-view",
            "description":"labs",
            "libraryId":"_demo_",
            "expression":"_demo_",
            "fhirScopes":["user/Patient.rs","user/Observation.rs"]
          }]
        }"#,
    )
    .unwrap()
}

fn notification_bundle() -> Value {
    json!({
        "resourceType": "Bundle",
        "type": "history",
        "entry": [
            {
                "resource": {
                    "resourceType": "Parameters",
                    "parameter": [
                        { "name": "type", "valueCode": "event-notification" },
                        {
                            "name": "notification-event",
                            "part": [{
                                "name": "focus",
                                "valueReference": { "reference": "Observation/obs-1" }
                            }]
                        }
                    ]
                }
            }
        ]
    })
}

fn webhook_state(
    hfs: &MockServer,
    persist_flags: bool,
    deadline: Duration,
    fetch_delay: Duration,
) -> AppState {
    let ledger = Arc::new(InvocationLedger::new());
    let mut state = app_state(
        &critical_labs_manifest(),
        CdsEvalBackend::Demo,
        None,
        ledger,
    );
    state.subscription_notify = Some(Arc::new(SubscriptionNotifyConfig {
        webhook_secret: "hook-secret".into(),
        fhir_http: reqwest::Client::new(),
        fhir_base_url: hfs.uri(),
        fhir_server: TEST_FHIR_SERVER.into(),
        fhir_auth: Arc::new(FixedBearerAuth::new("svc-token")),
        persist_flags,
        invoke_budget: Duration::from_secs(5),
        deadline,
    }));
    let _ = fetch_delay;
    state
}

async fn mount_observation(hfs: &MockServer, delay: Duration) {
    Mock::given(method("GET"))
        .and(path("/Observation/obs-1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(delay)
                .set_body_json(json!({
                    "resourceType": "Observation",
                    "id": "obs-1",
                    "status": "final",
                    "effectiveDateTime": "2026-03-04T11:22:33Z",
                    "subject": { "reference": "Patient/p1" }
                })),
        )
        .mount(hfs)
        .await;
}

#[tokio::test]
async fn webhook_success_puts_flag_with_observation_date() {
    ensure_test_metrics();
    let hfs = MockServer::start().await;
    mount_observation(&hfs, Duration::from_millis(0)).await;
    Mock::given(method("PUT"))
        .and(path("/Flag/flag-obs-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "resourceType": "Flag",
            "id": "flag-obs-1"
        })))
        .expect(1)
        .mount(&hfs)
        .await;

    let app = build_router(webhook_state(
        &hfs,
        true,
        Duration::from_secs(5),
        Duration::from_millis(0),
    ));
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/cds/fhir-notifications")
                .header("authorization", "Bearer hook-secret")
                .header("content-type", "application/json")
                .body(Body::from(notification_bundle().to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let reqs = hfs.received_requests().await.unwrap();
    let put = reqs
        .iter()
        .find(|r| r.method.as_str() == "PUT")
        .expect("flag put");
    let flag: Value = serde_json::from_slice(&put.body).unwrap();
    assert_eq!(flag["period"]["start"], "2026-03-04");
}

#[tokio::test]
async fn webhook_flag_failure_is_503() {
    ensure_test_metrics();
    let hfs = MockServer::start().await;
    mount_observation(&hfs, Duration::from_millis(0)).await;
    Mock::given(method("PUT"))
        .and(path("/Flag/flag-obs-1"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&hfs)
        .await;

    let app = build_router(webhook_state(
        &hfs,
        true,
        Duration::from_secs(5),
        Duration::from_millis(0),
    ));
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/cds/fhir-notifications")
                .header("authorization", "Bearer hook-secret")
                .header("content-type", "application/json")
                .body(Body::from(notification_bundle().to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = json_status(res).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["resourceType"], "OperationOutcome");
}

#[tokio::test]
async fn webhook_deadline_is_503() {
    ensure_test_metrics();
    let hfs = MockServer::start().await;
    mount_observation(&hfs, Duration::from_millis(400)).await;

    let app = build_router(webhook_state(
        &hfs,
        false,
        Duration::from_millis(80),
        Duration::from_millis(400),
    ));
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/cds/fhir-notifications")
                .header("authorization", "Bearer hook-secret")
                .header("content-type", "application/json")
                .body(Body::from(notification_bundle().to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = json_status(res).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

fn write_manifest(path: &std::path::Path, id: &str) {
    std::fs::write(
        path,
        format!(
            r#"{{"services":[{{"id":"{id}","hook":"patient-view","description":"d","libraryId":"_demo_","expression":"_demo_"}}]}}"#
        ),
    )
    .unwrap();
}

fn reload_state(path: std::path::PathBuf) -> AppState {
    let raw = std::fs::read(&path).unwrap();
    let manifest = parse_manifest_json(&raw).unwrap();
    let ledger = Arc::new(InvocationLedger::new());
    let snapshot = snapshot_from_manifest(SnapshotInput {
        manifest,
        raw,
        backend: CdsEvalBackend::Demo,
        feedback_store: None,
        tenant_id: TEST_TENANT.into(),
        fhir_server: TEST_FHIR_SERVER.into(),
        ledger: ledger.clone(),
        kr_readiness: None,
    });
    let catalog = Arc::new(CatalogHandle::new(snapshot));
    let reloader = Arc::new(CatalogReloader {
        manifest_path: Some(path),
        kr_binary_id: None,
        library_base_url: None,
        kr_http: reqwest::Client::new(),
        library_version_policy: LibraryVersionPolicy::default(),
        sidecar_configured: false,
        backend: CdsEvalBackend::Demo,
        feedback_store: None,
        tenant_id: TEST_TENANT.into(),
        fhir_server: TEST_FHIR_SERVER.into(),
        ledger,
        handle: catalog.clone(),
    });
    AppState {
        catalog,
        jwt: test_jwt(),
        admin_token: Some("admin-token".into()),
        subscription_notify: None,
        reloader: Some(reloader),
    }
}

#[tokio::test]
async fn catalog_reload_swaps_and_keeps_old_on_failure() {
    ensure_test_metrics();
    let dir = std::env::temp_dir().join(format!("cds-reload-{}", uuid_like()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("manifest.json");
    write_manifest(&path, "svc-old");
    let state = reload_state(path.clone());
    let app = build_router(state.clone());

    write_manifest(&path, "svc-new");
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/catalog/reload")
                .header("authorization", "Bearer admin-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let discovery = app
        .clone()
        .oneshot(authed("GET", "/cds-services", Body::empty()))
        .await
        .unwrap();
    let (_, body) = json_status(discovery).await;
    let ids: Vec<_> = body["services"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["svc-new"]);

    std::fs::write(&path, b"{not-json").unwrap();
    let failed = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/catalog/reload")
                .header("authorization", "Bearer admin-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, outcome) = json_status(failed).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{outcome}");
    let discovery = app
        .oneshot(authed("GET", "/cds-services", Body::empty()))
        .await
        .unwrap();
    let (_, body) = json_status(discovery).await;
    let ids: Vec<_> = body["services"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["svc-new"]);
    let _ = std::fs::remove_dir_all(dir);
}

fn uuid_like() -> String {
    format!(
        "{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}
