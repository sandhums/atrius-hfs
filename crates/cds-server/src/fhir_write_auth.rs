//! Outbound auth for cds-server → clinical HFS writes (GuidanceResponse / Flag).
//!
//! Only OAuth2 `client_credentials` is accepted. Startup fails when the
//! `CDS_FEEDBACK_OAUTH_*` triple is incomplete.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Deserialize;
use tokio::sync::Mutex;
use tracing::debug;

/// Resolves a bearer access token for FHIR write requests.
#[async_trait]
pub trait FhirWriteAuth: Send + Sync {
    /// Human-readable mode for startup logs.
    fn mode(&self) -> &'static str;

    /// Current access token.
    async fn bearer_token(&self) -> Result<Option<String>, String>;
}

/// OAuth2 client-credentials grant with in-memory cache.
pub struct ClientCredentialsAuth {
    http: reqwest::Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    scope: Option<String>,
    cache: Mutex<Option<CachedToken>>,
}

struct CachedToken {
    access_token: String,
    expires_at: Instant,
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: u64,
}

impl ClientCredentialsAuth {
    pub fn new(
        http: reqwest::Client,
        token_url: impl Into<String>,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
    ) -> Self {
        Self {
            http,
            token_url: token_url.into(),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            scope: scope.filter(|s| !s.trim().is_empty()),
            cache: Mutex::new(None),
        }
    }

    async fn fetch_token(&self) -> Result<CachedToken, String> {
        let mut form = vec![
            ("grant_type", "client_credentials".to_string()),
            ("client_id", self.client_id.clone()),
            ("client_secret", self.client_secret.clone()),
        ];
        if let Some(ref scope) = self.scope {
            form.push(("scope", scope.clone()));
        }

        let resp = self
            .http
            .post(&self.token_url)
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("client_credentials token request failed: {e}"))?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| format!("client_credentials token body: {e}"))?;
        if !status.is_success() {
            return Err(format!(
                "client_credentials → {status}: {}",
                body.chars().take(300).collect::<String>()
            ));
        }

        let parsed: TokenResponse = serde_json::from_str(&body).map_err(|e| {
            format!(
                "client_credentials JSON: {e}: {}",
                body.chars().take(200).collect::<String>()
            )
        })?;

        let expires_in = if parsed.expires_in == 0 {
            300
        } else {
            parsed.expires_in
        };
        let ttl = expires_in.saturating_sub(30).max(1);
        debug!(
            client_id = %self.client_id,
            expires_in,
            cache_ttl_secs = ttl,
            "cds feedback client_credentials token minted"
        );
        Ok(CachedToken {
            access_token: parsed.access_token,
            expires_at: Instant::now() + Duration::from_secs(ttl),
        })
    }
}

#[async_trait]
impl FhirWriteAuth for ClientCredentialsAuth {
    fn mode(&self) -> &'static str {
        "client-credentials"
    }

    async fn bearer_token(&self) -> Result<Option<String>, String> {
        {
            let guard = self.cache.lock().await;
            if let Some(ref cached) = *guard
                && Instant::now() < cached.expires_at
            {
                return Ok(Some(cached.access_token.clone()));
            }
        }

        let minted = self.fetch_token().await?;
        let token = minted.access_token.clone();
        *self.cache.lock().await = Some(minted);
        Ok(Some(token))
    }
}

/// Require a complete `CDS_FEEDBACK_OAUTH_*` triple.
pub fn build_fhir_write_auth(
    http: reqwest::Client,
    token_url: Option<&str>,
    client_id: Option<&str>,
    client_secret: Option<&str>,
    scope: Option<&str>,
) -> anyhow::Result<Arc<dyn FhirWriteAuth>> {
    let token_url = token_url.map(str::trim).filter(|s| !s.is_empty());
    let client_id = client_id.map(str::trim).filter(|s| !s.is_empty());
    let client_secret = client_secret.map(str::trim).filter(|s| !s.is_empty());
    match (token_url, client_id, client_secret) {
        (Some(url), Some(id), Some(secret)) => Ok(Arc::new(ClientCredentialsAuth::new(
            http,
            url,
            id,
            secret,
            scope
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        ))),
        _ => anyhow::bail!(
            "CDS_FEEDBACK_OAUTH_TOKEN_URL, CDS_FEEDBACK_OAUTH_CLIENT_ID and \
             CDS_FEEDBACK_OAUTH_CLIENT_SECRET are required"
        ),
    }
}

/// Attach bearer to a request builder.
pub async fn authorize_request(
    auth: &dyn FhirWriteAuth,
    mut req: reqwest::RequestBuilder,
) -> Result<reqwest::RequestBuilder, String> {
    if let Some(token) = auth.bearer_token().await? {
        req = req.bearer_auth(token);
    }
    Ok(req)
}

/// Fixed bearer used by HTTP tests. Production startup never constructs this.
pub struct FixedBearerAuth {
    token: String,
}

impl FixedBearerAuth {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }
}

#[async_trait]
impl FhirWriteAuth for FixedBearerAuth {
    fn mode(&self) -> &'static str {
        "fixed-bearer"
    }

    async fn bearer_token(&self) -> Result<Option<String>, String> {
        Ok(Some(self.token.clone()))
    }
}

/// Decode `tenant_id` from a JWT payload without verifying the signature.
pub fn jwt_tenant_claim(token: &str) -> Option<String> {
    let payload = token.split('.').nth(1)?;
    let decoded =
        base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, payload).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    value
        .get("tenant_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Startup check: the service token must carry `tenant_id` equal to `CDS_TENANT_ID`
/// (or `CR_ANALYTICS_TENANT_ID`), because HFS selects the hospital database from it.
pub fn require_token_tenant(token: &str, expected: &str) -> Result<(), String> {
    let tenant = jwt_tenant_claim(token).ok_or("service token is missing tenant_id")?;
    if tenant != expected {
        return Err(format!(
            "service token tenant_id `{tenant}` does not match the configured tenant `{expected}`"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token_with(payload: serde_json::Value) -> String {
        let body = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            payload.to_string(),
        );
        format!("e30.{body}.sig")
    }

    #[test]
    fn service_token_tenant_must_match() {
        let token = token_with(serde_json::json!({"tenant_id": "atrius-goa"}));
        assert!(require_token_tenant(&token, "atrius-goa").is_ok());
        let err = require_token_tenant(&token, "atrius-gurugram").unwrap_err();
        assert!(err.contains("does not match"), "{err}");
        let claimless = token_with(serde_json::json!({"sub": "svc"}));
        let err = require_token_tenant(&claimless, "atrius-goa").unwrap_err();
        assert!(err.contains("missing tenant_id"), "{err}");
    }
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn client_credentials_mints_and_caches() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(body_string_contains("grant_type=client_credentials"))
            .and(body_string_contains(
                "client_id=cds-backend-atrius-gurugram",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "access-1",
                "expires_in": 300,
                "token_type": "Bearer"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let auth = ClientCredentialsAuth::new(
            reqwest::Client::new(),
            format!("{}/token", server.uri()),
            "cds-backend-atrius-gurugram",
            "cds-backend-secret",
            None,
        );

        assert_eq!(
            auth.bearer_token().await.unwrap().as_deref(),
            Some("access-1")
        );
        assert_eq!(
            auth.bearer_token().await.unwrap().as_deref(),
            Some("access-1")
        );
    }

    #[test]
    fn incomplete_oauth_is_rejected() {
        let err = match build_fhir_write_auth(
            reqwest::Client::new(),
            Some("http://example/token"),
            Some("cds-backend-atrius-gurugram"),
            None,
            None,
        ) {
            Ok(_) => panic!("incomplete oauth must fail"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("CDS_FEEDBACK_OAUTH"));
    }
}
