//! cr-analytics HTTP router: Keycloak bearer, tenant, and write-scope checks.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use helios_auth::{AuthProvider, JwksBearerAuthProvider, ScopeSet, SmartPermissions};

use crate::analytics::AnalyticsState;
use crate::operation_outcome::status_error;

/// Auth wiring for the analytics binary.
#[derive(Clone)]
pub struct AnalyticsAuth {
    pub auth: Arc<JwksBearerAuthProvider>,
    pub tenant_id: String,
}

#[derive(Clone)]
struct AnalyticsHttpState {
    analytics: AnalyticsState,
    auth: AnalyticsAuth,
}

/// Analytics routes with Keycloak bearer middleware.
pub fn build_analytics_router(analytics: AnalyticsState, auth: AnalyticsAuth) -> Router {
    let state = AnalyticsHttpState { analytics, auth };
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/v1/measure/evaluate",
            post(crate::analytics::handlers::evaluate_measure),
        )
        .route(
            "/v1/cohorts",
            post(crate::analytics::handlers::materialize_cohort),
        )
        .route("/v1/nl-views", post(crate::analytics::handlers::nl_views))
        .with_state(state.analytics.clone())
        .layer(middleware::from_fn_with_state(
            state.auth,
            require_analytics_auth,
        ))
        .merge(helios_observability::metrics::router())
}

async fn require_analytics_auth(
    State(state): State<AnalyticsAuth>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    if matches!(path.as_str(), "/health" | "/metrics") {
        return next.run(request).await;
    }
    let Some(header) = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return status_error(StatusCode::UNAUTHORIZED, "missing Authorization bearer");
    };
    let principal = match state.auth.authenticate(header).await {
        Ok(p) => p,
        Err(_) => return status_error(StatusCode::UNAUTHORIZED, "invalid bearer"),
    };
    if principal.tenant_id.as_deref() != Some(state.tenant_id.as_str()) {
        return status_error(
            StatusCode::FORBIDDEN,
            "token tenant does not match CR_ANALYTICS_TENANT_ID",
        );
    }
    if path == "/v1/measure/evaluate" && !scope_allows(&principal.scopes, "MeasureReport") {
        return status_error(StatusCode::FORBIDDEN, "system/MeasureReport.cu is required");
    }
    if path == "/v1/cohorts" && !scope_allows(&principal.scopes, "Group") {
        return status_error(StatusCode::FORBIDDEN, "system/Group.cu is required");
    }
    next.run(request).await
}

fn scope_allows(scopes: &ScopeSet, resource: &str) -> bool {
    scopes.is_permitted(
        resource,
        SmartPermissions::CREATE | SmartPermissions::UPDATE,
    ) || scopes
        .raw()
        .iter()
        .any(|s| s == &format!("system/{resource}.cu") || s == "system/*.cu")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde::Serialize;
    use tower::ServiceExt;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const PRIV: &str = include_str!("../../tests/fixtures/cr-analytics-rs256.pem");
    const JWKS: &str = include_str!("../../tests/fixtures/cr-analytics-jwks.json");

    #[derive(Serialize)]
    struct Claims<'a> {
        iss: &'a str,
        sub: &'a str,
        aud: &'a str,
        exp: u64,
        tenant_id: &'a str,
        scope: &'a str,
    }

    fn sign(tenant: &str, scope: &str) -> String {
        let now = chrono::Utc::now().timestamp() as u64;
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("cr-analytics-1".into());
        encode(
            &header,
            &Claims {
                iss: "http://keycloak.test",
                sub: "svc",
                aud: "cr-analytics",
                exp: now + 60,
                tenant_id: tenant,
                scope,
            },
            &EncodingKey::from_rsa_pem(PRIV.as_bytes()).expect("rsa"),
        )
        .expect("sign")
    }

    fn ensure_test_metrics() {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            helios_observability::metrics::init("cr-analytics-auth-test");
        });
    }

    async fn analytics_app() -> axum::Router {
        ensure_test_metrics();
        let jwks = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(JWKS, "application/json"))
            .mount(&jwks)
            .await;
        let url = format!("{}/jwks", jwks.uri());
        let cache = Arc::new(helios_auth::JwksCache::new(&url, 60));
        cache.initial_fetch().await.expect("jwks");
        let cfg = helios_auth::AuthConfig {
            enabled: true,
            jwks_url: Some(url),
            expected_issuer: Some("http://keycloak.test".into()),
            expected_audience: Some("cr-analytics".into()),
            require_tenant_claim: true,
            ..Default::default()
        };
        let auth = Arc::new(JwksBearerAuthProvider::new(
            cache,
            Arc::new(helios_auth::NoOpJtiRevocation),
            &cfg,
        ));
        std::mem::forget(jwks);
        build_analytics_router(
            AnalyticsState::default(),
            AnalyticsAuth {
                auth,
                tenant_id: "atrius-gurugram".into(),
            },
        )
    }

    #[tokio::test]
    async fn missing_bearer_is_401() {
        let app = analytics_app().await;
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/nl-views")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"text":"hba1c"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn wrong_tenant_is_403() {
        let app = analytics_app().await;
        let token = sign("atrius-goa", "system/MeasureReport.cu");
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/nl-views")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"text":"hba1c"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn measure_without_cu_scope_is_403() {
        let app = analytics_app().await;
        let token = sign("atrius-gurugram", "openid");
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/measure/evaluate")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"measureId":"AtriusCMS165ControllingHighBP","patientId":"p1"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn cohorts_without_group_scope_is_403() {
        let app = analytics_app().await;
        let token = sign("atrius-gurugram", "system/MeasureReport.cu");
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/cohorts")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"libraryId":"L","expression":"E","patientIds":["p1"]}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn nl_views_accepts_any_valid_tenant_token() {
        let app = analytics_app().await;
        let token = sign("atrius-gurugram", "openid");
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/nl-views")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"text":"latest hba1c per patient"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
}
