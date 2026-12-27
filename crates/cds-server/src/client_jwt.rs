//! Verify BFF-signed CDS Hooks JWTs (ES384) against a pinned JWKS.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use tokio::sync::Mutex;

const JTI_TTL: Duration = Duration::from_secs(90);
const JWKS_REFETCH_INTERVAL: Duration = Duration::from_secs(30);

/// Claims the BFF puts on every cds-server request.
#[derive(Debug, Clone, Deserialize)]
pub struct CdsClientClaims {
    pub iss: String,
    pub aud: AudClaim,
    pub exp: u64,
    pub iat: u64,
    pub jti: String,
    pub tenant: String,
    #[serde(default)]
    pub sub: Option<String>,
}

/// `aud` may be a string or a single-element array.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum AudClaim {
    One(String),
    Many(Vec<String>),
}

impl AudClaim {
    fn matches(&self, expected: &str) -> bool {
        match self {
            Self::One(v) => v == expected,
            Self::Many(vs) => vs.iter().any(|v| v == expected),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct Jwk {
    kid: Option<String>,
    kty: String,
    crv: Option<String>,
    x: Option<String>,
    y: Option<String>,
    alg: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct JwkSet {
    keys: Vec<Jwk>,
}

struct CachedJwks {
    keys: HashMap<String, DecodingKey>,
}

/// In-process JWT verifier with JWKS cache and jti replay set.
pub struct ClientJwtVerifier {
    jwks_url: String,
    issuer: String,
    audience_base: String,
    tenant_id: String,
    http: reqwest::Client,
    jwks: Mutex<Option<CachedJwks>>,
    last_refetch: Mutex<Option<Instant>>,
    seen_jti: Mutex<HashMap<String, Instant>>,
}

/// Outcome of verifying one request JWT.
#[derive(Debug)]
pub enum JwtVerifyError {
    Unauthorized(String),
    Forbidden(String),
}

impl ClientJwtVerifier {
    pub fn new(
        jwks_url: impl Into<String>,
        issuer: impl Into<String>,
        audience_base: impl Into<String>,
        tenant_id: impl Into<String>,
        http: reqwest::Client,
    ) -> Self {
        Self {
            jwks_url: jwks_url.into(),
            issuer: issuer.into(),
            audience_base: audience_base.into().trim_end_matches('/').to_string(),
            tenant_id: tenant_id.into(),
            http,
            jwks: Mutex::new(None),
            last_refetch: Mutex::new(None),
            seen_jti: Mutex::new(HashMap::new()),
        }
    }

    /// Build a verifier from an already-fetched JWKS (tests).
    pub fn from_jwks_json(
        jwks_json: &str,
        issuer: impl Into<String>,
        audience_base: impl Into<String>,
        tenant_id: impl Into<String>,
    ) -> Result<Self, String> {
        let keys = parse_jwks(jwks_json)?;
        Ok(Self {
            jwks_url: String::new(),
            issuer: issuer.into(),
            audience_base: audience_base.into().trim_end_matches('/').to_string(),
            tenant_id: tenant_id.into(),
            http: reqwest::Client::new(),
            jwks: Mutex::new(Some(CachedJwks { keys })),
            last_refetch: Mutex::new(None),
            seen_jti: Mutex::new(HashMap::new()),
        })
    }

    pub async fn initial_fetch(&self) -> Result<(), String> {
        if self.jwks_url.is_empty() {
            return Ok(());
        }
        let keys = fetch_jwks(&self.http, &self.jwks_url).await?;
        *self.jwks.lock().await = Some(CachedJwks { keys });
        Ok(())
    }

    /// Verify `Authorization: Bearer` for `request_path` (e.g. `/cds-services`).
    pub async fn verify(
        &self,
        authorization: Option<&str>,
        request_path: &str,
    ) -> Result<CdsClientClaims, JwtVerifyError> {
        let token = bearer_token(authorization).map_err(JwtVerifyError::Unauthorized)?;
        let header = decode_header(token).map_err(|e| {
            JwtVerifyError::Unauthorized(format!("invalid CDS client JWT header: {e}"))
        })?;
        if header.alg != Algorithm::ES384 {
            return Err(JwtVerifyError::Unauthorized(
                "CDS client JWT must use ES384".into(),
            ));
        }
        let kid = header.kid.unwrap_or_default();
        let key = self.decoding_key(&kid).await?;
        let mut validation = Validation::new(Algorithm::ES384);
        validation.set_issuer(&[&self.issuer]);
        validation.validate_aud = false;
        validation.set_required_spec_claims(&["exp", "iat", "iss"]);
        let data = decode::<CdsClientClaims>(token, &key, &validation)
            .map_err(|e| JwtVerifyError::Unauthorized(format!("CDS client JWT rejected: {e}")))?;
        let claims = data.claims;
        let expected_aud = format!("{}{request_path}", self.audience_base);
        if !claims.aud.matches(&expected_aud) {
            return Err(JwtVerifyError::Unauthorized(
                "CDS client JWT aud does not match this endpoint".into(),
            ));
        }
        if claims.jti.trim().is_empty() {
            return Err(JwtVerifyError::Unauthorized(
                "CDS client JWT missing jti".into(),
            ));
        }
        if claims.tenant.trim() != self.tenant_id {
            return Err(JwtVerifyError::Forbidden(
                "CDS client JWT tenant does not match CDS_TENANT_ID".into(),
            ));
        }
        self.remember_jti(&claims.jti).await?;
        Ok(claims)
    }

    /// An unknown `kid` refetches the JWKS (BFF key rotation), at most once per
    /// [`JWKS_REFETCH_INTERVAL`] and one fetch at a time, so tokens with made-up
    /// kids cannot turn cds-server into a load generator against the BFF.
    async fn decoding_key(&self, kid: &str) -> Result<DecodingKey, JwtVerifyError> {
        if let Some(key) = self.lookup_key(kid).await {
            return Ok(key);
        }
        if !self.jwks_url.is_empty() {
            let mut last_refetch = self.last_refetch.lock().await;
            if let Some(key) = self.lookup_key(kid).await {
                return Ok(key);
            }
            let due = last_refetch.is_none_or(|at| at.elapsed() >= JWKS_REFETCH_INTERVAL);
            if due {
                *last_refetch = Some(Instant::now());
                let keys = fetch_jwks(&self.http, &self.jwks_url)
                    .await
                    .map_err(JwtVerifyError::Unauthorized)?;
                *self.jwks.lock().await = Some(CachedJwks { keys });
                if let Some(key) = self.lookup_key(kid).await {
                    return Ok(key);
                }
            }
        }
        Err(JwtVerifyError::Unauthorized(
            "CDS client JWT kid is not in the pinned JWKS".into(),
        ))
    }

    async fn lookup_key(&self, kid: &str) -> Option<DecodingKey> {
        let guard = self.jwks.lock().await;
        let cached = guard.as_ref()?;
        if !kid.is_empty() {
            return cached.keys.get(kid).cloned();
        }
        if cached.keys.len() == 1 {
            return cached.keys.values().next().cloned();
        }
        None
    }

    async fn remember_jti(&self, jti: &str) -> Result<(), JwtVerifyError> {
        let mut seen = self.seen_jti.lock().await;
        let now = Instant::now();
        seen.retain(|_, exp| now < *exp);
        if seen.contains_key(jti) {
            return Err(JwtVerifyError::Unauthorized(
                "CDS client JWT jti was already used".into(),
            ));
        }
        seen.insert(jti.to_string(), now + JTI_TTL);
        Ok(())
    }
}

fn bearer_token(authorization: Option<&str>) -> Result<&str, String> {
    let header = authorization
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing Authorization bearer".to_string())?;
    header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Authorization must be a Bearer token".to_string())
}

async fn fetch_jwks(
    http: &reqwest::Client,
    url: &str,
) -> Result<HashMap<String, DecodingKey>, String> {
    let resp = http
        .get(url)
        .send()
        .await
        .map_err(|e| format!("JWKS fetch failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("JWKS fetch HTTP {}", resp.status()));
    }
    let body = resp.text().await.map_err(|e| format!("JWKS body: {e}"))?;
    parse_jwks(&body)
}

fn parse_jwks(raw: &str) -> Result<HashMap<String, DecodingKey>, String> {
    let set: JwkSet = serde_json::from_str(raw).map_err(|e| format!("JWKS JSON: {e}"))?;
    let mut keys = HashMap::new();
    for jwk in set.keys {
        if jwk.kty != "EC" || jwk.crv.as_deref() != Some("P-384") {
            continue;
        }
        if jwk.alg.as_deref().is_some_and(|a| a != "ES384") {
            continue;
        }
        let (Some(x), Some(y)) = (jwk.x.as_deref(), jwk.y.as_deref()) else {
            continue;
        };
        let key = DecodingKey::from_ec_components(x, y).map_err(|e| format!("JWKS EC key: {e}"))?;
        let kid = jwk.kid.unwrap_or_else(|| "default".into());
        keys.insert(kid, key);
    }
    if keys.is_empty() {
        return Err("JWKS contains no ES384 P-384 keys".into());
    }
    Ok(keys)
}

/// Shared verifier handle.
pub type SharedJwtVerifier = Arc<ClientJwtVerifier>;

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde::Serialize;

    const PRIV: &str = include_str!("../tests/fixtures/bff-cds-es384.pem");
    const JWKS: &str = r#"{"keys":[{"kty":"EC","crv":"P-384","kid":"bff-cds-1","alg":"ES384","use":"sig","x":"netZt9cMxhqcWqkc-qG8BrPFwM1aX793Xoy84dd2tmoFmjpqj98aRsjfq60DSBn8","y":"4Thv3w1MORccddVrqzhuSVkUhKcMOBIAoAEFlEnefPKJdKL1ZefSMhNaUN-xCMQg"}]}"#;

    #[derive(Serialize)]
    struct TestClaims<'a> {
        iss: &'a str,
        sub: &'a str,
        aud: &'a str,
        exp: u64,
        iat: u64,
        jti: &'a str,
        tenant: &'a str,
    }

    fn sign(jti: &str, aud: &str, tenant: &str, exp_delta: i64) -> String {
        sign_as("bff-cds-1", "http://bff.test", jti, aud, tenant, exp_delta)
    }

    fn sign_as(kid: &str, iss: &str, jti: &str, aud: &str, tenant: &str, exp_delta: i64) -> String {
        let now = chrono::Utc::now().timestamp() as u64;
        let exp = (now as i64 + exp_delta) as u64;
        let mut header = Header::new(Algorithm::ES384);
        header.kid = Some(kid.into());
        encode(
            &header,
            &TestClaims {
                iss,
                sub: "atrius-clinical-bff",
                aud,
                exp,
                iat: now,
                jti,
                tenant,
            },
            &EncodingKey::from_ec_pem(PRIV.as_bytes()).unwrap(),
        )
        .unwrap()
    }

    fn verifier() -> ClientJwtVerifier {
        ClientJwtVerifier::from_jwks_json(
            JWKS,
            "http://bff.test",
            "http://cds.test",
            "atrius-gurugram",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn valid_token_accepted() {
        let v = verifier();
        let tok = sign("j1", "http://cds.test/cds-services", "atrius-gurugram", 60);
        v.verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn expired_token_is_unauthorized() {
        let v = verifier();
        let tok = sign(
            "j-exp",
            "http://cds.test/cds-services",
            "atrius-gurugram",
            -120,
        );
        let err = v
            .verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap_err();
        assert!(matches!(err, JwtVerifyError::Unauthorized(_)));
    }

    #[tokio::test]
    async fn wrong_aud_path_is_unauthorized() {
        let v = verifier();
        let tok = sign(
            "j-aud",
            "http://cds.test/cds-services/other",
            "atrius-gurugram",
            60,
        );
        let err = v
            .verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap_err();
        assert!(matches!(err, JwtVerifyError::Unauthorized(_)));
    }

    #[tokio::test]
    async fn replayed_jti_is_unauthorized() {
        let v = verifier();
        let tok = sign(
            "j-replay",
            "http://cds.test/cds-services",
            "atrius-gurugram",
            60,
        );
        v.verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap();
        let err = v
            .verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap_err();
        assert!(matches!(err, JwtVerifyError::Unauthorized(_)));
    }

    #[tokio::test]
    async fn tenant_mismatch_is_forbidden() {
        let v = verifier();
        let tok = sign("j-ten", "http://cds.test/cds-services", "other-tenant", 60);
        let err = v
            .verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap_err();
        assert!(matches!(err, JwtVerifyError::Forbidden(_)));
    }

    #[tokio::test]
    async fn wrong_tenant_does_not_burn_the_jti() {
        let v = verifier();
        let aud = "http://cds.test/cds-services";
        let wrong = sign("j-shared", aud, "other-tenant", 60);
        assert!(matches!(
            v.verify(Some(&format!("Bearer {wrong}")), "/cds-services")
                .await
                .unwrap_err(),
            JwtVerifyError::Forbidden(_)
        ));
        let right = sign("j-shared", aud, "atrius-gurugram", 60);
        v.verify(Some(&format!("Bearer {right}")), "/cds-services")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn wrong_issuer_is_unauthorized() {
        let v = verifier();
        let tok = sign_as(
            "bff-cds-1",
            "http://someone-else.test",
            "j-iss",
            "http://cds.test/cds-services",
            "atrius-gurugram",
            60,
        );
        let err = v
            .verify(Some(&format!("Bearer {tok}")), "/cds-services")
            .await
            .unwrap_err();
        assert!(matches!(err, JwtVerifyError::Unauthorized(_)));
    }

    #[tokio::test]
    async fn unknown_kid_refetches_the_jwks_once_per_interval() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let rotated_out = JWKS.replace("bff-cds-1", "bff-cds-0");
        let bff = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_string(rotated_out))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&bff)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_string(JWKS))
            .with_priority(2)
            .mount(&bff)
            .await;

        let v = ClientJwtVerifier::new(
            format!("{}/jwks", bff.uri()),
            "http://bff.test",
            "http://cds.test",
            "atrius-gurugram",
            reqwest::Client::new(),
        );
        v.initial_fetch().await.unwrap();

        let aud = "http://cds.test/cds-services";
        let rotated = sign("j-rot", aud, "atrius-gurugram", 60);
        v.verify(Some(&format!("Bearer {rotated}")), "/cds-services")
            .await
            .unwrap();

        let unknown = sign_as(
            "made-up",
            "http://bff.test",
            "j-unk",
            aud,
            "atrius-gurugram",
            60,
        );
        for _ in 0..3 {
            let err = v
                .verify(Some(&format!("Bearer {unknown}")), "/cds-services")
                .await
                .unwrap_err();
            assert!(matches!(err, JwtVerifyError::Unauthorized(_)));
        }
        let fetches = bff.received_requests().await.unwrap().len();
        assert_eq!(fetches, 2, "startup fetch plus one rotation refetch");
    }
}
