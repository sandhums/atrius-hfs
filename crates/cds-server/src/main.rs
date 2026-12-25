//! CDS Hooks HTTP server (`cds-server`).
//!
//! Bridges CDS Clients (EHR) to the JVM clinical reasoning sidecar via
//! [`cds_server::clinical_reasoning`]. CDS service definitions load from a **KR `Binary`**
//! or local JSON manifest.

use std::sync::Arc;

use anyhow::Context as _;
use cds_server::{
    AppState, build_router,
    catalog::{CatalogHandle, CatalogReloader, SnapshotInput, snapshot_from_manifest},
    client_jwt::ClientJwtVerifier,
    config::Args,
    fhir_write_auth::jwt_tenant_claim,
    invocation_ledger::InvocationLedger,
    kr_manifest,
    kr_readiness::probe_kr_readiness,
    library_version::validate_manifest_versions,
    services::CdsEvalBackend,
};
use clap::Parser as _;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    args.require_startup()?;

    helios_observability::uptime::init();
    let log_level = format!("cds_server={},tower_http=info", args.log_level);
    helios_observability::telemetry::init("cds-server", &log_level);
    helios_observability::metrics::init("cds-server");

    let (manifest, raw) = resolve_manifest(&args).await?;
    let library_version_policy = args.library_version_policy();

    validate_manifest_versions(&manifest, &library_version_policy)
        .context("CDS manifest library version validation")?;

    if args.sidecar_configured() {
        let used_file = args.services_manifest_path.is_some();
        let used_binary = args
            .kr_services_binary_id
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false);
        if !used_file && !used_binary {
            anyhow::bail!(
                "CDS_CLINICAL_REASONING_URL is set; configure CDS_SERVICES_MANIFEST_PATH \
                 or CDS_KR_SERVICES_BINARY_ID (with CDS_LIBRARY_BASE_URL)"
            );
        }
    }

    let measurement_period = args.measurement_period();
    if measurement_period.is_none() && args.sidecar_configured() {
        tracing::warn!(
            "CDS_MEASUREMENT_PERIOD_LOW/HIGH not set; eCQM CQL needs Measurement Period on each \
             hook invoke via context.measurementPeriod (or extension fallback)"
        );
    }

    let kr_readiness = if args.sidecar_configured()
        && library_version_policy.validate_kr_on_startup
        && let Some(kr_base) = args.kr_base_url()
    {
        let http = args.kr_http_client()?;
        let report = probe_kr_readiness(&http, kr_base, &manifest).await;
        if !report.ok {
            tracing::error!(
                library_pins = report.library_pins.len(),
                plan_definition_pins = report.plan_definition_pins.len(),
                message = %report.message,
                "KR readiness probe failed"
            );
            anyhow::bail!("KR readiness probe failed: {}", report.message);
        }
        tracing::info!(
            library_pins = report.library_pins.len(),
            plan_definition_pins = report.plan_definition_pins.len(),
            message = %report.message,
            "KR readiness probe ok"
        );
        Some(report)
    } else {
        None
    };

    let sidecar = args.shared_sidecar()?;
    let invoke_budget = args.invoke_budget();
    let backend = match sidecar.clone() {
        None => CdsEvalBackend::Demo,
        Some((client, endpoints)) => CdsEvalBackend::Sidecar {
            client,
            endpoints,
            measurement_period: measurement_period.clone(),
            fhir_server: args.fhir_server.clone(),
            library_version_policy: library_version_policy.clone(),
            invoke_budget,
            record_ledger: true,
        },
    };

    tracing::info!(
        tenant = %args.tenant_id,
        demo_only = matches!(backend, CdsEvalBackend::Demo),
        service_count = manifest.services.len(),
        require_library_version = library_version_policy.require_version_on_manifest,
        validate_kr_libraries = library_version_policy.validate_kr_on_startup,
        "cds-server configuration"
    );

    let write_auth = args.feedback_write_auth()?;
    let token = write_auth
        .bearer_token()
        .await
        .map_err(|e| anyhow::anyhow!("mint cds-server service token: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("cds-server service token mint returned empty"))?;
    let token_tenant = jwt_tenant_claim(&token)
        .ok_or_else(|| anyhow::anyhow!("service token is missing tenant_id"))?;
    if token_tenant != args.tenant_id {
        anyhow::bail!(
            "service token tenant_id `{token_tenant}` does not match CDS_TENANT_ID `{}`",
            args.tenant_id
        );
    }
    tracing::info!(
        auth_mode = write_auth.mode(),
        tenant = %args.tenant_id,
        "cds-server → clinical HFS write auth"
    );

    let ledger = Arc::new(InvocationLedger::new());
    let feedback_store = args.feedback_store(write_auth.clone(), ledger.clone())?;
    if feedback_store.is_none() {
        tracing::info!("CDS_FEEDBACK_FHIR_BASE_URL not set; card feedback will return 502");
    }

    let subscription_notify = args.subscription_notify_config(write_auth.clone())?;
    tracing::info!(
        persist_flags = subscription_notify
            .as_ref()
            .map(|c| c.persist_flags)
            .unwrap_or(false),
        "subscription rest-hook enabled at /internal/cds/fhir-notifications"
    );

    let snapshot = snapshot_from_manifest(SnapshotInput {
        manifest,
        raw,
        backend: backend.clone(),
        feedback_store: feedback_store.clone(),
        tenant_id: args.tenant_id.clone(),
        fhir_server: args.fhir_server.clone(),
        ledger: ledger.clone(),
        kr_readiness,
    });
    let catalog = Arc::new(CatalogHandle::new(snapshot));

    let jwt = Arc::new(ClientJwtVerifier::new(
        args.client_jwks_url.clone(),
        args.client_issuer.clone(),
        args.audience_base_url.clone(),
        args.tenant_id.clone(),
        reqwest::Client::new(),
    ));
    jwt.initial_fetch()
        .await
        .map_err(|e| anyhow::anyhow!("fetch CDS client JWKS: {e}"))?;

    let reloader = Arc::new(CatalogReloader {
        manifest_path: args.services_manifest_path.clone(),
        kr_binary_id: args.kr_services_binary_id.clone(),
        library_base_url: args.library_base_url.clone(),
        kr_http: args.kr_http_client()?,
        library_version_policy,
        sidecar_configured: args.sidecar_configured(),
        backend,
        feedback_store,
        tenant_id: args.tenant_id.clone(),
        fhir_server: args.fhir_server.clone(),
        ledger,
        handle: catalog.clone(),
    });

    let app = build_router(AppState {
        catalog,
        jwt,
        admin_token: Some(args.admin_token.clone()),
        subscription_notify,
        reloader: Some(reloader),
    });

    let listener = tokio::net::TcpListener::bind(args.socket_addr()).await?;
    tracing::info!(addr = %args.socket_addr(), tenant = %args.tenant_id, "cds-server listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    helios_observability::telemetry::shutdown();
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "failed to install CTRL+C handler");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => tracing::error!(error = %e, "failed to install SIGTERM handler"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received ctrl-c, shutting down"),
        _ = terminate => tracing::info!("received SIGTERM, shutting down"),
    }
}

async fn resolve_manifest(
    args: &Args,
) -> anyhow::Result<(kr_manifest::CdsServicesManifestFile, Vec<u8>)> {
    if let Some(ref path) = args.services_manifest_path {
        let raw = tokio::fs::read(path)
            .await
            .with_context(|| format!("read manifest {path:?}"))?;
        let manifest = kr_manifest::parse_manifest_json(&raw)?;
        return Ok((manifest, raw));
    }

    if let Some(ref bid) = args.kr_services_binary_id {
        let bid = bid.trim();
        if !bid.is_empty() {
            let lb = args
                .library_base_url
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .context("CDS_KR_SERVICES_BINARY_ID requires a non-empty CDS_LIBRARY_BASE_URL")?;
            let http = args.kr_http_client()?;
            let manifest = kr_manifest::fetch_manifest_from_kr_binary(&http, lb, bid).await?;
            let raw =
                serde_json::to_vec(&serde_json::json!({ "services": [] })).unwrap_or_default();
            return Ok((manifest, raw));
        }
    }

    let manifest = kr_manifest::demo_manifest();
    let raw = b"demo".to_vec();
    Ok((manifest, raw))
}
