//! Configuration for `cds-server` (CLI + env).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::clinical_reasoning::{
    ClinicalReasoningClient, ClinicalReasoningConfig, FhirServiceEndpoints,
};
use anyhow::Context as _;
use clap::Parser;

use crate::library_version::LibraryVersionPolicy;
use crate::measurement_period::MeasurementPeriod;

/// CDS Hooks HTTP server.
#[derive(Debug, Parser)]
#[command(name = "cds-server")]
pub struct Args {
    /// Listen host.
    #[arg(long, env = "CDS_SERVER_HOST", default_value = "127.0.0.1")]
    pub host: String,

    /// Listen port.
    #[arg(long, env = "CDS_SERVER_PORT", default_value = "8095")]
    pub port: u16,

    /// Log level (RUST_LOG style supported via tracing-subscriber env filter).
    #[arg(long, env = "CDS_LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    /// Hospital tenant this process serves.
    #[arg(long, env = "CDS_TENANT_ID")]
    pub tenant_id: String,

    /// Expected `fhirServer` on every invoke.
    #[arg(long, env = "CDS_FHIR_SERVER")]
    pub fhir_server: String,

    /// Pinned BFF JWKS URL.
    #[arg(long, env = "CDS_CLIENT_JWKS_URL")]
    pub client_jwks_url: String,

    /// Expected BFF JWT `iss`.
    #[arg(long, env = "CDS_CLIENT_ISSUER")]
    pub client_issuer: String,

    /// Public base URL used to build the expected JWT `aud` (`{base}{path}`).
    #[arg(long, env = "CDS_AUDIENCE_BASE_URL")]
    pub audience_base_url: String,

    /// Bearer for `POST /admin/catalog/reload`.
    #[arg(long, env = "CDS_ADMIN_TOKEN")]
    pub admin_token: String,

    /// Bearer Prometheus sends to scrape `GET /metrics`. Required.
    #[arg(long, env = "CDS_METRICS_TOKEN")]
    pub metrics_token: String,

    /// Invoke budget in milliseconds. Required.
    #[arg(long, env = "CDS_INVOKE_BUDGET_MS")]
    pub invoke_budget_ms: u64,

    /// Caller bearer for the shared JVM sidecar.
    #[arg(long, env = "CDS_SIDECAR_CLIENT_TOKEN")]
    pub sidecar_client_token: Option<String>,

    /// JVM clinical reasoning sidecar base URL. Unset or empty → demo mode (no ELM evaluation).
    #[arg(
        long,
        env = "CDS_CLINICAL_REASONING_URL",
        default_value = "http://127.0.0.1:8088"
    )]
    pub clinical_reasoning_url: Option<String>,

    /// Clinical FHIR REST base (`hfsBaseUrl` → sidecar).
    #[arg(
        long,
        env = "CDS_HFS_BASE_URL",
        default_value = "http://127.0.0.1:8082"
    )]
    pub hfs_base_url: String,

    /// Terminology FHIR REST base (`htsBaseUrl` → sidecar).
    #[arg(
        long,
        env = "CDS_HTS_BASE_URL",
        default_value = "http://127.0.0.1:9091"
    )]
    pub hts_base_url: String,

    /// Knowledge repo base URL.
    #[arg(
        long,
        env = "CDS_LIBRARY_BASE_URL",
        default_value = "http://127.0.0.1:8079"
    )]
    pub library_base_url: Option<String>,

    /// Local JSON manifest path.
    #[arg(long, env = "CDS_SERVICES_MANIFEST_PATH")]
    pub services_manifest_path: Option<PathBuf>,

    /// FHIR `Binary.id` on the KR holding the JSON manifest.
    #[arg(long, env = "CDS_KR_SERVICES_BINARY_ID")]
    pub kr_services_binary_id: Option<String>,

    /// HTTP timeout when fetching KR Binary (seconds).
    #[arg(long, env = "CDS_KR_MANIFEST_HTTP_TIMEOUT_SECS", default_value = "30")]
    pub kr_manifest_http_timeout_secs: u64,

    /// eCQM measure reporting period start (inclusive).
    #[arg(long, env = "CDS_MEASUREMENT_PERIOD_LOW")]
    pub measurement_period_low: Option<String>,

    /// eCQM measure reporting period end (inclusive).
    #[arg(long, env = "CDS_MEASUREMENT_PERIOD_HIGH")]
    pub measurement_period_high: Option<String>,

    /// Require explicit `libraryVersion` on manifest services that use legacy CQL evaluate.
    #[arg(long, env = "CDS_REQUIRE_LIBRARY_VERSION", default_value = "false")]
    pub require_library_version: bool,

    /// Probe KR for manifest library pins and `planDefinitionId` at startup; expose on `GET /ready`.
    #[arg(long, env = "CDS_VALIDATE_KR_LIBRARIES", default_value = "false")]
    pub validate_kr_libraries: bool,

    /// Clinical FHIR base where CDS feedback is persisted as `GuidanceResponse`.
    #[arg(long, env = "CDS_FEEDBACK_FHIR_BASE_URL")]
    pub feedback_fhir_base_url: Option<String>,

    /// OAuth2 token endpoint for client-credentials.
    #[arg(long, env = "CDS_FEEDBACK_OAUTH_TOKEN_URL")]
    pub feedback_oauth_token_url: Option<String>,

    /// Confidential client id (`cds-backend-{tenant}`).
    #[arg(long, env = "CDS_FEEDBACK_OAUTH_CLIENT_ID")]
    pub feedback_oauth_client_id: Option<String>,

    /// Confidential client secret.
    #[arg(long, env = "CDS_FEEDBACK_OAUTH_CLIENT_SECRET")]
    pub feedback_oauth_client_secret: Option<String>,

    /// Optional space-separated scopes for the token request.
    #[arg(long, env = "CDS_FEEDBACK_OAUTH_SCOPE")]
    pub feedback_oauth_scope: Option<String>,

    /// Accept invalid TLS certs when calling the token URL (local Keycloak self-signed only).
    #[arg(long, env = "CDS_FEEDBACK_OAUTH_TLS_INSECURE", default_value = "false")]
    pub feedback_oauth_tls_insecure: bool,

    /// Shared secret for `POST /internal/cds/fhir-notifications` (`Authorization: Bearer`).
    #[arg(long, env = "CDS_SUBSCRIPTION_WEBHOOK_SECRET")]
    pub subscription_webhook_secret: String,
}

impl Args {
    pub fn socket_addr(&self) -> SocketAddr {
        format!("{}:{}", self.host, self.port)
            .parse()
            .expect("valid listen address")
    }

    pub fn require_startup(&self) -> anyhow::Result<()> {
        if self.tenant_id.trim().is_empty() {
            anyhow::bail!("CDS_TENANT_ID is required");
        }
        if self.fhir_server.trim().is_empty() {
            anyhow::bail!("CDS_FHIR_SERVER is required");
        }
        if self.client_jwks_url.trim().is_empty() {
            anyhow::bail!("CDS_CLIENT_JWKS_URL is required");
        }
        if self.client_issuer.trim().is_empty() {
            anyhow::bail!("CDS_CLIENT_ISSUER is required");
        }
        if self.audience_base_url.trim().is_empty() {
            anyhow::bail!("CDS_AUDIENCE_BASE_URL is required");
        }
        if self.admin_token.trim().is_empty() {
            anyhow::bail!("CDS_ADMIN_TOKEN is required");
        }
        if self.metrics_token.trim().is_empty() {
            anyhow::bail!("CDS_METRICS_TOKEN is required");
        }
        if self.invoke_budget_ms == 0 {
            anyhow::bail!("CDS_INVOKE_BUDGET_MS is required");
        }
        if self.subscription_webhook_secret.trim().is_empty() {
            anyhow::bail!("CDS_SUBSCRIPTION_WEBHOOK_SECRET is required");
        }
        if self.sidecar_configured()
            && self
                .sidecar_client_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
        {
            anyhow::bail!("CDS_SIDECAR_CLIENT_TOKEN is required when the sidecar is configured");
        }
        Ok(())
    }

    pub fn invoke_budget(&self) -> Duration {
        Duration::from_millis(self.invoke_budget_ms)
    }

    pub fn kr_http_client(&self) -> anyhow::Result<reqwest::Client> {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(self.kr_manifest_http_timeout_secs))
            .build()
            .context("reqwest client for KR manifest fetch")
    }

    /// Shared sidecar client + FHIR endpoints when `CDS_CLINICAL_REASONING_URL` is non-empty.
    pub fn shared_sidecar(
        &self,
    ) -> anyhow::Result<Option<(Arc<ClinicalReasoningClient>, Arc<FhirServiceEndpoints>)>> {
        let Some(ref url) = self.clinical_reasoning_url else {
            return Ok(None);
        };
        let url = url.trim();
        if url.is_empty() {
            return Ok(None);
        }

        let mut cfg = ClinicalReasoningConfig::new(url).request_timeout(self.invoke_budget());
        if let Some(ref token) = self.sidecar_client_token {
            cfg = cfg.client_token(token.clone());
        }
        let client = ClinicalReasoningClient::new(cfg)?;

        let mut endpoints =
            FhirServiceEndpoints::new(self.hfs_base_url.trim(), self.hts_base_url.trim());
        if let Some(ref lb) = self.library_base_url
            && !lb.trim().is_empty()
        {
            endpoints = endpoints.with_library_base_url(lb.trim());
        }

        Ok(Some((Arc::new(client), Arc::new(endpoints))))
    }

    pub fn sidecar_configured(&self) -> bool {
        self.clinical_reasoning_url
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    }

    /// Configured eCQM reporting interval for this cds-server process (both bounds required).
    pub fn measurement_period(&self) -> Option<MeasurementPeriod> {
        let low = self.measurement_period_low.as_deref()?;
        let high = self.measurement_period_high.as_deref()?;
        MeasurementPeriod::parse_bounds(low.trim(), high.trim())
    }

    pub fn library_version_policy(&self) -> LibraryVersionPolicy {
        LibraryVersionPolicy::from_config(self.require_library_version, self.validate_kr_libraries)
    }

    pub fn kr_base_url(&self) -> Option<&str> {
        self.library_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    fn feedback_http_client(&self) -> anyhow::Result<reqwest::Client> {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("reqwest client for feedback FHIR writes")
    }

    fn feedback_oauth_http_client(&self) -> anyhow::Result<reqwest::Client> {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .danger_accept_invalid_certs(self.feedback_oauth_tls_insecure)
            .build()
            .context("reqwest client for feedback OAuth token")
    }

    /// Shared write-auth for GuidanceResponse + Flag POSTs.
    pub fn feedback_write_auth(
        &self,
    ) -> anyhow::Result<Arc<dyn crate::fhir_write_auth::FhirWriteAuth>> {
        let oauth_http = self.feedback_oauth_http_client()?;
        crate::fhir_write_auth::build_fhir_write_auth(
            oauth_http,
            self.feedback_oauth_token_url.as_deref(),
            self.feedback_oauth_client_id.as_deref(),
            self.feedback_oauth_client_secret.as_deref(),
            self.feedback_oauth_scope.as_deref(),
        )
    }

    /// Feedback persistence store when `CDS_FEEDBACK_FHIR_BASE_URL` is configured.
    pub fn feedback_store(
        &self,
        auth: Arc<dyn crate::fhir_write_auth::FhirWriteAuth>,
        ledger: Arc<crate::invocation_ledger::InvocationLedger>,
    ) -> anyhow::Result<Option<Arc<crate::feedback_store::FeedbackStore>>> {
        let Some(base) = self
            .feedback_fhir_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };
        let http = self.feedback_http_client()?;
        Ok(Some(Arc::new(crate::feedback_store::FeedbackStore::new(
            http,
            base,
            auth,
            self.tenant_id.clone(),
            ledger,
        ))))
    }

    /// Rest-hook receiver config (Observation fetch + Flag writes).
    pub fn subscription_notify_config(
        &self,
        auth: Arc<dyn crate::fhir_write_auth::FhirWriteAuth>,
    ) -> anyhow::Result<Option<Arc<crate::subscription_notifications::SubscriptionNotifyConfig>>>
    {
        let fhir_base = self
            .feedback_fhir_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.hfs_base_url.trim());
        if fhir_base.is_empty() {
            return Ok(None);
        }

        let http = self.feedback_http_client()?;
        let persist_flags = self
            .feedback_fhir_base_url
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());

        Ok(Some(Arc::new(
            crate::subscription_notifications::SubscriptionNotifyConfig {
                webhook_secret: self.subscription_webhook_secret.trim().to_string(),
                fhir_http: http,
                fhir_base_url: fhir_base.to_string(),
                fhir_server: self.fhir_server.clone(),
                fhir_auth: auth,
                persist_flags,
                deadline: std::time::Duration::from_secs(30),
            },
        )))
    }
}

#[derive(Debug, Clone)]
pub struct EvalTargets {
    pub library_id: String,
    pub expression: String,
    pub library_version: Option<String>,
    pub resolve_from_fhir: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn parse(extra: &[&str]) -> Args {
        let mut args = vec![
            "cds-server",
            "--tenant-id",
            "atrius-gurugram",
            "--fhir-server",
            "http://127.0.0.1:8082",
            "--client-jwks-url",
            "http://127.0.0.1:8084/jwks",
            "--client-issuer",
            "http://localhost:8084",
            "--audience-base-url",
            "http://127.0.0.1:8095",
            "--admin-token",
            "admin",
            "--metrics-token",
            "metrics",
            "--invoke-budget-ms",
            "1000",
            "--subscription-webhook-secret",
            "secret",
            "--clinical-reasoning-url",
            "",
        ];
        args.extend_from_slice(extra);
        Args::try_parse_from(args).expect("args")
    }

    #[test]
    fn missing_tenant_is_refused() {
        let mut args = parse(&[]);
        args.tenant_id.clear();
        let err = args.require_startup().unwrap_err().to_string();
        assert!(err.contains("CDS_TENANT_ID"), "{err}");
    }

    #[test]
    fn missing_metrics_token_is_refused() {
        let mut args = parse(&[]);
        args.metrics_token.clear();
        let err = args.require_startup().unwrap_err().to_string();
        assert!(err.contains("CDS_METRICS_TOKEN"), "{err}");
    }

    #[test]
    fn incomplete_oauth_triple_is_refused() {
        let args = parse(&[
            "--feedback-oauth-token-url",
            "http://kc/token",
            "--feedback-oauth-client-id",
            "cds-backend-atrius-gurugram",
        ]);
        let err = match args.feedback_write_auth() {
            Ok(_) => panic!("incomplete oauth must fail"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("CDS_FEEDBACK_OAUTH"), "{err}");
    }
}
