//! Helpers for cds-server HTTP tests.

use std::sync::Arc;

use helios_observability::api_token::ApiToken;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::Serialize;
use uuid::Uuid;

use crate::AppState;
use crate::catalog::{CatalogHandle, SnapshotInput, snapshot_from_manifest};
use crate::client_jwt::ClientJwtVerifier;
use crate::feedback_store::FeedbackStore;
use crate::invocation_ledger::InvocationLedger;
use crate::kr_manifest::{CdsServicesManifestFile, demo_manifest};
use crate::services::CdsEvalBackend;

pub const TEST_TENANT: &str = "atrius-gurugram";
pub const TEST_FHIR_SERVER: &str = "http://127.0.0.1:8082";
pub const TEST_ISSUER: &str = "http://bff.test";
pub const TEST_AUDIENCE_BASE: &str = "http://cds.test";
pub const TEST_JWKS: &str = r#"{"keys":[{"kty":"EC","crv":"P-384","kid":"bff-cds-1","alg":"ES384","use":"sig","x":"netZt9cMxhqcWqkc-qG8BrPFwM1aX793Xoy84dd2tmoFmjpqj98aRsjfq60DSBn8","y":"4Thv3w1MORccddVrqzhuSVkUhKcMOBIAoAEFlEnefPKJdKL1ZefSMhNaUN-xCMQg"}]}"#;
const PRIV: &str = include_str!("../tests/fixtures/bff-cds-es384.pem");

#[derive(Serialize)]
struct TestClaims<'a> {
    iss: &'a str,
    sub: &'a str,
    aud: String,
    exp: u64,
    iat: u64,
    jti: String,
    tenant: &'a str,
}

pub fn sign_jwt(path: &str) -> String {
    let now = chrono::Utc::now().timestamp() as u64;
    let mut header = Header::new(Algorithm::ES384);
    header.kid = Some("bff-cds-1".into());
    encode(
        &header,
        &TestClaims {
            iss: TEST_ISSUER,
            sub: "atrius-clinical-bff",
            aud: format!("{TEST_AUDIENCE_BASE}{path}"),
            exp: now + 60,
            iat: now,
            jti: Uuid::new_v4().to_string(),
            tenant: TEST_TENANT,
        },
        &EncodingKey::from_ec_pem(PRIV.as_bytes()).expect("test key"),
    )
    .expect("sign jwt")
}

pub fn test_jwt() -> Arc<ClientJwtVerifier> {
    Arc::new(
        ClientJwtVerifier::from_jwks_json(TEST_JWKS, TEST_ISSUER, TEST_AUDIENCE_BASE, TEST_TENANT)
            .expect("jwks"),
    )
}

pub const TEST_METRICS_TOKEN: &str = "metrics-token";

pub fn test_metrics_token() -> ApiToken {
    ApiToken::from_config(Some(TEST_METRICS_TOKEN)).expect("metrics token")
}

pub fn demo_invoke_body(patient_id: &str) -> serde_json::Value {
    serde_json::json!({
        "hook": "patient-view",
        "hookInstance": "550e8400-e29b-41d4-a716-446655440000",
        "fhirServer": TEST_FHIR_SERVER,
        "fhirAuthorization": {
            "access_token": "tok",
            "token_type": "Bearer",
            "expires_in": 300,
            "scope": "openid",
            "subject": "Practitioner/1",
            "patient": patient_id
        },
        "context": {
            "userId": "Practitioner/1",
            "patientId": patient_id
        }
    })
}

pub fn app_state(
    manifest: &CdsServicesManifestFile,
    backend: CdsEvalBackend,
    store: Option<Arc<FeedbackStore>>,
    ledger: Arc<InvocationLedger>,
) -> AppState {
    let snapshot = snapshot_from_manifest(SnapshotInput {
        manifest: manifest.clone(),
        raw: b"test-manifest".to_vec(),
        backend,
        feedback_store: store,
        tenant_id: TEST_TENANT.into(),
        fhir_server: TEST_FHIR_SERVER.into(),
        ledger,
        kr_readiness: None,
    });
    AppState {
        catalog: Arc::new(CatalogHandle::new(snapshot)),
        jwt: test_jwt(),
        admin_token: Some("admin-token".into()),
        metrics_token: test_metrics_token(),
        subscription_notify: None,
        reloader: None,
    }
}

pub fn demo_state() -> AppState {
    app_state(
        &demo_manifest(),
        CdsEvalBackend::Demo,
        None,
        Arc::new(InvocationLedger::new()),
    )
}
