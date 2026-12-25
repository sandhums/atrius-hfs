//! Feedback persistence against a real `hfs` process on SQLite.
//!
//! The wiremock tests in `feedback_http.rs` pin what cds-server sends. This ring
//! pins what HFS does with it: PUT-as-create, replace on retry, profile
//! validation in `enforce` mode against the Atrius package, `patient` search,
//! and bearer writes with and without a token when `HFS_AUTH_ENABLED=true`.
//!
//! Ignored by default because it needs the `hfs` binary:
//!
//! ```text
//! cargo build -p helios-hfs
//! cargo test -p cds-server --test feedback_hfs_ring -- --ignored
//! ```
//!
//! `HFS_BIN` overrides the binary path; `HFS_FHIR_PACKAGE_CACHE` overrides the
//! package cache (default: this checkout's `data/fhir-packages`).

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use cds_server::{
    AppState, build_router,
    feedback_store::{FeedbackStore, guidance_response_id},
    fhir_write_auth::{FhirWriteAuth, FixedBearerAuth},
    invocation_ledger::InvocationLedger,
    kr_manifest::demo_manifest,
    services::CdsEvalBackend,
    test_support::{app_state, demo_invoke_body, sign_jwt},
};
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "atrius-gurugram";
const SERVICE: &str = "atrius-patient-view";

struct Hfs {
    child: Child,
    base: String,
    data: PathBuf,
}

impl Drop for Hfs {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.data);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root")
}

fn hfs_binary() -> PathBuf {
    if let Ok(path) = std::env::var("HFS_BIN") {
        return PathBuf::from(path);
    }
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let path = PathBuf::from(target).join("debug/hfs");
        if path.exists() {
            return path;
        }
    }
    let root = workspace_root();
    for candidate in ["target/debug/hfs", "target/release/hfs"] {
        let path = root.join(candidate);
        if path.exists() {
            return path;
        }
    }
    panic!("hfs binary not found; run `cargo build -p helios-hfs` or set HFS_BIN");
}

async fn start_hfs(name: &str, extra_env: &[(&str, String)]) -> Hfs {
    let port = free_port();
    let data =
        std::env::temp_dir().join(format!("cds-feedback-ring-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    std::fs::create_dir_all(&data).expect("data dir");
    // hfs loads the spec SearchParameters from HFS_DATA_DIR; without them the
    // registry falls back to `_id`-only and `patient` is silently ignored.
    for spec in [
        "search-parameters-r4.json",
        "compartment-definitions-r4.json",
    ] {
        let source = workspace_root().join("data").join(spec);
        if source.exists() {
            std::fs::copy(&source, data.join(spec)).expect("copy spec file");
        }
    }
    let cache = std::env::var("HFS_FHIR_PACKAGE_CACHE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| workspace_root().join("data/fhir-packages"));

    let mut cmd = Command::new(hfs_binary());
    cmd.env_remove("HFS_AUTH_ENABLED")
        .env("HFS_SERVER_HOST", "127.0.0.1")
        .env("HFS_SERVER_PORT", port.to_string())
        .env("HFS_DATA_DIR", &data)
        .env("HFS_STORAGE_BACKEND", "sqlite")
        .env("HFS_DEFAULT_TENANT", TENANT)
        .env("HFS_FHIR_PACKAGES", "atrius.fhir.india.r4@0.1.0")
        .env("HFS_FHIR_PACKAGE_CACHE", &cache)
        .env("HFS_VALIDATION_MODE", "enforce")
        .env("HFS_VALIDATION_TERMINOLOGY", "embedded")
        .env(
            "HFS_DATABASE_URL",
            data.join("fhir.db").display().to_string(),
        )
        .env("HFS_LOG_LEVEL", "warn")
        .current_dir(&data)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    let child = cmd.spawn().expect("start hfs");
    let hfs = Hfs {
        child,
        base: format!("http://127.0.0.1:{port}"),
        data,
    };

    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(90);
    while Instant::now() < deadline {
        if let Ok(resp) = http.get(format!("{}/health", hfs.base)).send().await
            && resp.status().is_success()
        {
            return hfs;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("hfs did not become healthy on {}", hfs.base);
}

fn state_with_store(hfs: &Hfs, auth: Arc<dyn FhirWriteAuth>) -> AppState {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        helios_observability::metrics::init("cds-server-feedback-ring");
    });
    let ledger = Arc::new(InvocationLedger::new());
    let store = Arc::new(FeedbackStore::new(
        reqwest::Client::new(),
        hfs.base.clone(),
        auth,
        TENANT.into(),
        ledger.clone(),
    ));
    app_state(&ring_manifest(), CdsEvalBackend::Demo, Some(store), ledger)
}

fn ring_manifest() -> cds_server::kr_manifest::CdsServicesManifestFile {
    let mut manifest = demo_manifest();
    manifest.services[0].plan_definition_url =
        Some("https://atrius.in/fhir/PlanDefinition/atrius-patient-view".into());
    manifest.services[0].plan_definition_version = Some("1.0.0".into());
    manifest
}

fn feedback_body(hook: &str, card: &str, outcome: &str) -> Value {
    let mut entry = json!({
        "card": card,
        "outcome": outcome,
        "outcomeTimestamp": "2026-07-11T10:00:00Z"
    });
    if outcome == "overridden" {
        entry["overrideReason"] = json!({
            "reason": {
                "code": "clinical-judgment",
                "system": "https://atrius.in/fhir/CodeSystem/atrius-in-cds-override-reason"
            },
            "userComment": "Not applicable for this stay"
        });
    }
    json!({
        "feedback": [entry],
        "atriusContext": {
            "patientId": "pat-ring",
            "practitionerId": "1",
            "hookInstance": hook,
            "tenantId": TENANT,
            "encounterId": "enc-ring"
        }
    })
}

async fn invoke_card(state: AppState, hook: &str) -> String {
    let mut body = demo_invoke_body("pat-ring");
    body["hookInstance"] = json!(hook);
    body["context"]["userId"] = json!("Practitioner/1");
    body["context"]["encounterId"] = json!("enc-ring");
    let path = format!("/cds-services/{SERVICE}");
    let res = build_router(state)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("authorization", format!("Bearer {}", sign_jwt(&path)))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    v["cards"][0]["uuid"].as_str().unwrap().to_string()
}

async fn post_feedback(state: AppState, body: Value) -> StatusCode {
    let path = format!("/cds-services/{SERVICE}/feedback");
    build_router(state)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("authorization", format!("Bearer {}", sign_jwt(&path)))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

async fn hfs_get(hfs: &Hfs, path: &str) -> (StatusCode, Value) {
    hfs_get_as(hfs, path, None).await
}

async fn hfs_get_as(hfs: &Hfs, path: &str, bearer: Option<&str>) -> (StatusCode, Value) {
    let mut req = reqwest::Client::new()
        .get(format!("{}{path}", hfs.base))
        .header("X-Tenant-ID", TENANT);
    if let Some(token) = bearer {
        req = req.bearer_auth(token);
    }
    let resp = req.send().await.expect("hfs get");
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

fn bundle_ids(bundle: &Value) -> Vec<String> {
    bundle["entry"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| e["resource"]["id"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
#[ignore = "needs the hfs binary; see module docs"]
async fn feedback_is_stored_validated_replaced_and_searchable_on_hfs() {
    let hfs = start_hfs("store", &[]).await;
    let state = state_with_store(&hfs, Arc::new(FixedBearerAuth::new("unused")));
    let card_1 = invoke_card(state.clone(), "hook-1").await;

    // Overridden: HFS validates the write against AtriusInGuidanceResponse.
    assert_eq!(
        post_feedback(
            state.clone(),
            feedback_body("hook-1", &card_1, "overridden")
        )
        .await,
        StatusCode::NO_CONTENT
    );
    let id = guidance_response_id(TENANT, SERVICE, "hook-1", &card_1);
    let (status, stored) = hfs_get(&hfs, &format!("/GuidanceResponse/{id}")).await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    assert_eq!(stored["subject"]["reference"], "Patient/pat-ring");
    assert_eq!(stored["encounter"]["reference"], "Encounter/enc-ring");
    assert_eq!(stored["identifier"][0]["value"], card_1);
    assert_eq!(stored["requestIdentifier"]["value"], "urn:uuid:hook-1");
    assert_eq!(
        stored["moduleCanonical"],
        "https://atrius.in/fhir/PlanDefinition/atrius-patient-view|1.0.0"
    );
    assert_eq!(
        stored["reasonCode"][0]["coding"][0]["display"],
        "Clinical judgment — not applicable"
    );
    let version = stored["meta"]["versionId"].clone();

    // An identical retry replaces the same resource.
    assert_eq!(
        post_feedback(
            state.clone(),
            feedback_body("hook-1", &card_1, "overridden")
        )
        .await,
        StatusCode::NO_CONTENT
    );
    let (_, again) = hfs_get(&hfs, &format!("/GuidanceResponse/{id}")).await;
    assert_ne!(again["meta"]["versionId"], version);

    // Accepted feedback without encounter-independent fields also validates.
    let card_2 = invoke_card(state.clone(), "hook-1b").await;
    assert_eq!(
        post_feedback(state.clone(), feedback_body("hook-1b", &card_2, "accepted")).await,
        StatusCode::NO_CONTENT
    );
    // A second hook instance of the same card is a second resource.
    let card_3 = invoke_card(state.clone(), "hook-2").await;
    assert_eq!(
        post_feedback(state.clone(), feedback_body("hook-2", &card_3, "accepted")).await,
        StatusCode::NO_CONTENT
    );

    let (status, bundle) = hfs_get(&hfs, "/GuidanceResponse?patient=pat-ring").await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle_ids(&bundle).len(), 3, "{bundle}");
    let (status, bundle) = hfs_get(&hfs, "/GuidanceResponse?patient=someone-else").await;
    assert_eq!(status, StatusCode::OK);
    assert!(bundle_ids(&bundle).is_empty(), "{bundle}");

    // HFS enforces the profile: an overridden resource without reasonCode is refused.
    let bad_id = "11111111-1111-5111-8111-111111111111";
    let mut invalid = stored.clone();
    invalid["id"] = json!(bad_id);
    invalid.as_object_mut().unwrap().remove("reasonCode");
    invalid.as_object_mut().unwrap().remove("meta");
    invalid["meta"] = json!({ "profile": ["https://atrius.in/fhir/StructureDefinition/atrius-in-guidanceresponse"] });
    let resp = reqwest::Client::new()
        .put(format!("{}/GuidanceResponse/{bad_id}", hfs.base))
        .header("X-Tenant-ID", TENANT)
        .json(&invalid)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status().as_u16(),
        422,
        "{}",
        resp.text().await.unwrap()
    );
}

// ---------------------------------------------------------------------------
// Auth-enabled HFS: client-credentials token with a tenant_id claim.
// ---------------------------------------------------------------------------

const KID: &str = "ring-key-1";
const ISSUER: &str = "https://idp.ring.test/realms/fhir";
/// RSA public key parameters matching `crates/auth/tests/data/test_rsa_key.pem`.
const JWK_N: &str = "zbeWVBfqrPsdF1phb2EB5hxjz1EMb5WT4MnhMatFnNFquEZIcgXG1DBAUICEZLQM8gRj9kZ83YA1cFhUtkgUx1qMio8YkKweLV6r8RAqnuxrS5Khm4a25M85qB5MhGoCLZgGtla9lJ79mjVN5XBqD7sPL0ENN1GPcnus1I6WF-E-5Uiih-QWsQVlGeUqMH81vTBLemDxvMQv-TiKZP3LHH_T41G1FfyF-rlbkj7WXGkbqG_WvR4FKeRm1X2_RRVw87h2j1lfK4AiUKs4h_DqwqZju3fgOH_0MHj2RKCu0wo0cTx8mQGbLCNSb-sRoWRnWGpGPphI9xVS8znuPB1JYQ";
const JWK_E: &str = "AQAB";

fn sign(claims: &Value) -> String {
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    let pem = include_bytes!("../../auth/tests/data/test_rsa_key.pem");
    let key = EncodingKey::from_rsa_pem(pem).expect("valid test RSA key");
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(KID.to_string());
    encode(&header, claims, &key).expect("token encodes")
}

/// Mock Keycloak: JWKS for `hfs`, token endpoint for cds-server. The minted
/// token carries `tenant_id` only when `with_tenant` is set.
async fn mock_idp(with_tenant: bool) -> wiremock::MockServer {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let idp = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/jwks"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "keys": [{ "kty": "RSA", "kid": KID, "use": "sig", "alg": "RS256", "n": JWK_N, "e": JWK_E }]
        })))
        .mount(&idp)
        .await;
    let mut claims = json!({
        "sub": "service-account-cds-backend-client",
        "iss": ISSUER,
        "exp": jsonwebtoken::get_current_timestamp() as i64 + 3600,
        "scope": "system/*.cruds"
    });
    if with_tenant {
        claims["tenant_id"] = json!(TENANT);
    }
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": sign(&claims),
            "token_type": "Bearer",
            "expires_in": 300
        })))
        .mount(&idp)
        .await;
    idp
}

async fn start_auth_hfs(name: &str, idp: &wiremock::MockServer) -> Hfs {
    start_hfs(
        name,
        &[
            ("HFS_AUTH_ENABLED", "true".into()),
            ("HFS_AUTH_JWKS_URL", format!("{}/jwks", idp.uri())),
            ("HFS_AUTH_ISSUER", ISSUER.into()),
            ("HFS_AUTH_TENANT_CLAIM", "tenant_id".into()),
            ("HFS_AUTH_REQUIRE_TENANT_CLAIM", "true".into()),
            ("HFS_AUTH_JTI_REVOCATION", "false".into()),
        ],
    )
    .await
}

fn client_credentials(idp: &wiremock::MockServer) -> Arc<dyn FhirWriteAuth> {
    Arc::new(cds_server::fhir_write_auth::ClientCredentialsAuth::new(
        reqwest::Client::new(),
        format!("{}/token", idp.uri()),
        "cds-backend-client",
        "secret",
        None,
    ))
}

#[tokio::test]
#[ignore = "needs the hfs binary; see module docs"]
async fn client_credentials_with_tenant_claim_stores_the_resource() {
    let idp = mock_idp(true).await;
    let hfs = start_auth_hfs("auth-claim", &idp).await;

    let state = state_with_store(&hfs, client_credentials(&idp));
    let card = invoke_card(state.clone(), "hook-1").await;
    assert_eq!(
        post_feedback(state, feedback_body("hook-1", &card, "overridden")).await,
        StatusCode::NO_CONTENT
    );
    let id = guidance_response_id(TENANT, SERVICE, "hook-1", &card);
    let token = client_credentials_token(&idp).await;
    let (status, bundle) =
        hfs_get_as(&hfs, "/GuidanceResponse?patient=pat-ring", Some(&token)).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle_ids(&bundle), vec![id]);
}

async fn client_credentials_token(idp: &wiremock::MockServer) -> String {
    let body: Value = reqwest::Client::new()
        .post(format!("{}/token", idp.uri()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["access_token"].as_str().unwrap().to_string()
}

#[tokio::test]
#[ignore = "needs the hfs binary; see module docs"]
async fn auth_enabled_hfs_refuses_missing_or_claimless_tokens_with_502() {
    // No token at all.
    let idp = mock_idp(true).await;
    let hfs = start_auth_hfs("auth-none", &idp).await;
    let state = state_with_store(&hfs, Arc::new(FixedBearerAuth::new("")));
    let card = invoke_card(state.clone(), "hook-1").await;
    assert_eq!(
        post_feedback(state, feedback_body("hook-1", &card, "overridden")).await,
        StatusCode::BAD_GATEWAY
    );
    drop(hfs);

    // A valid token without the tenant claim is refused when the claim is required.
    let idp = mock_idp(false).await;
    let hfs = start_auth_hfs("auth-claimless", &idp).await;
    let state = state_with_store(&hfs, client_credentials(&idp));
    let card = invoke_card(state.clone(), "hook-1").await;
    assert_eq!(
        post_feedback(state, feedback_body("hook-1", &card, "overridden")).await,
        StatusCode::BAD_GATEWAY
    );
}
