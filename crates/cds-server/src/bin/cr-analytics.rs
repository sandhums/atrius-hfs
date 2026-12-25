//! Clinical reasoning analytics HTTP server (`cr-analytics`).

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context as _;
use cds_server::analytics::catalog::ViewCatalog;
use cds_server::analytics::http::{AnalyticsAuth, build_analytics_router};
use cds_server::analytics::persist::FhirPersister;
use cds_server::analytics::{AnalyticsEngine, AnalyticsState, cohort};
use cds_server::clinical_reasoning::{
    ClinicalReasoningClient, ClinicalReasoningConfig, FhirServiceEndpoints,
};
use cds_server::fhir_write_auth::{build_fhir_write_auth, jwt_tenant_claim};
use cds_server::measurement_period::MeasurementPeriod;
use clap::Parser;
use helios_auth::{AuthConfig, JwksBearerAuthProvider, JwksCache, NoOpJtiRevocation};

#[derive(Debug, Parser)]
#[command(name = "cr-analytics")]
struct Args {
    #[arg(long, env = "CR_ANALYTICS_HOST", default_value = "127.0.0.1")]
    host: String,
    #[arg(long, env = "CR_ANALYTICS_PORT", default_value = "8096")]
    port: u16,
    #[arg(long, env = "CR_ANALYTICS_LOG_LEVEL", default_value = "info")]
    log_level: String,
    #[arg(long, env = "CR_ANALYTICS_TENANT_ID")]
    tenant_id: String,
    #[arg(long, env = "CR_ANALYTICS_JWKS_URL")]
    jwks_url: String,
    #[arg(long, env = "CR_ANALYTICS_ISSUER")]
    issuer: Option<String>,
    #[arg(long, env = "CR_ANALYTICS_AUDIENCE")]
    audience: Option<String>,
    #[arg(long, env = "CDS_CLINICAL_REASONING_URL")]
    clinical_reasoning_url: String,
    #[arg(long, env = "CR_ANALYTICS_SIDECAR_CLIENT_TOKEN")]
    sidecar_client_token: String,
    #[arg(long, env = "CDS_HFS_BASE_URL")]
    hfs_base_url: String,
    #[arg(
        long,
        env = "CDS_HTS_BASE_URL",
        default_value = "http://127.0.0.1:9091"
    )]
    hts_base_url: String,
    #[arg(long, env = "CDS_LIBRARY_BASE_URL")]
    library_base_url: Option<String>,
    #[arg(long, env = "CDS_MEASUREMENT_PERIOD_LOW")]
    measurement_period_low: Option<String>,
    #[arg(long, env = "CDS_MEASUREMENT_PERIOD_HIGH")]
    measurement_period_high: Option<String>,
    #[arg(long, env = "CDS_ANALYTICS_CATALOG_PATH")]
    analytics_catalog_path: Option<std::path::PathBuf>,
    #[arg(long, env = "CR_ANALYTICS_OAUTH_TOKEN_URL")]
    oauth_token_url: String,
    #[arg(long, env = "CR_ANALYTICS_OAUTH_CLIENT_ID")]
    oauth_client_id: String,
    #[arg(long, env = "CR_ANALYTICS_OAUTH_CLIENT_SECRET")]
    oauth_client_secret: String,
    #[arg(long, env = "CR_ANALYTICS_OAUTH_SCOPE")]
    oauth_scope: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    if args.tenant_id.trim().is_empty() {
        anyhow::bail!("CR_ANALYTICS_TENANT_ID is required");
    }

    helios_observability::uptime::init();
    let log_level = format!("cds_server={},tower_http=info", args.log_level);
    helios_observability::telemetry::init("cr-analytics", &log_level);
    helios_observability::metrics::init("cr-analytics");

    let write_auth = build_fhir_write_auth(
        reqwest::Client::new(),
        Some(&args.oauth_token_url),
        Some(&args.oauth_client_id),
        Some(&args.oauth_client_secret),
        args.oauth_scope.as_deref(),
    )?;
    let token = write_auth
        .bearer_token()
        .await
        .map_err(|e| anyhow::anyhow!("mint cr-analytics token: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("cr-analytics token mint returned empty"))?;
    let token_tenant = jwt_tenant_claim(&token)
        .ok_or_else(|| anyhow::anyhow!("service token is missing tenant_id"))?;
    if token_tenant != args.tenant_id {
        anyhow::bail!(
            "service token tenant_id `{token_tenant}` does not match CR_ANALYTICS_TENANT_ID `{}`",
            args.tenant_id
        );
    }

    let catalog = if let Some(path) = &args.analytics_catalog_path {
        ViewCatalog::load_file(path).map_err(anyhow::Error::msg)?
    } else {
        ViewCatalog::embedded()
    };
    catalog.validate().map_err(anyhow::Error::msg)?;

    let mut cfg = ClinicalReasoningConfig::new(args.clinical_reasoning_url.trim())
        .client_token(args.sidecar_client_token.clone());
    cfg = cfg.request_timeout(std::time::Duration::from_secs(120));
    let client = ClinicalReasoningClient::new(cfg)?;
    let mut endpoints =
        FhirServiceEndpoints::new(args.hfs_base_url.trim(), args.hts_base_url.trim());
    if let Some(ref lb) = args.library_base_url
        && !lb.trim().is_empty()
    {
        endpoints = endpoints.with_library_base_url(lb.trim());
    }
    let persist = FhirPersister::new(reqwest::Client::new(), args.hfs_base_url.trim(), write_auth);
    let measurement_period = match (
        args.measurement_period_low.as_deref(),
        args.measurement_period_high.as_deref(),
    ) {
        (Some(low), Some(high)) => MeasurementPeriod::parse_bounds(low.trim(), high.trim()),
        _ => None,
    };
    let analytics = AnalyticsState {
        catalog: Arc::new(catalog),
        engine: Some(Arc::new(AnalyticsEngine {
            client: Arc::new(client),
            endpoints: Arc::new(endpoints),
            persist: Some(Arc::new(persist)),
            measurement_period,
            cohort_concurrency: cohort::DEFAULT_COHORT_CONCURRENCY,
        })),
    };

    let mut auth_config = AuthConfig::from_env();
    auth_config.enabled = true;
    auth_config.jwks_url = Some(args.jwks_url.clone());
    auth_config.expected_issuer = args.issuer.clone();
    auth_config.expected_audience = args.audience.clone();
    auth_config.require_tenant_claim = true;
    let cache = Arc::new(JwksCache::new(&args.jwks_url, 60));
    cache
        .initial_fetch()
        .await
        .context("fetch cr-analytics JWKS")?;
    let auth = Arc::new(JwksBearerAuthProvider::new(
        cache,
        Arc::new(NoOpJtiRevocation),
        &auth_config,
    ));

    let app = build_analytics_router(
        analytics,
        AnalyticsAuth {
            auth,
            tenant_id: args.tenant_id.clone(),
        },
    );

    let addr: SocketAddr = format!("{}:{}", args.host, args.port)
        .parse()
        .context("listen address")?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, tenant = %args.tenant_id, "cr-analytics listening");
    axum::serve(listener, app).await?;
    helios_observability::telemetry::shutdown();
    Ok(())
}
