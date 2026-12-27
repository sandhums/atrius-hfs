//! Hot-reloadable CDS catalog behind `ArcSwap`.

use std::sync::Arc;

use arc_swap::ArcSwap;
use serde_json::json;

use crate::draft_orders_digest::catalog_version;
use crate::feedback_store::FeedbackStore;
use crate::invocation_ledger::InvocationLedger;
use crate::kr_manifest::{self, CdsServicesManifestFile};
use crate::kr_readiness::{KrReadinessReport, probe_kr_readiness};
use crate::library_version::{LibraryVersionPolicy, validate_manifest_versions};
use crate::services::{CdsEvalBackend, ServiceRegistry, registry_from_manifest_with};

/// One catalog generation. Invokes clone the `Arc` so a reload does not change
/// a request that already started.
#[derive(Clone)]
pub struct CatalogSnapshot {
    pub registry: ServiceRegistry,
    pub version: String,
    pub manifest: CdsServicesManifestFile,
    pub kr_readiness: Option<KrReadinessReport>,
}

pub struct CatalogHandle {
    inner: ArcSwap<CatalogSnapshot>,
}

impl CatalogHandle {
    pub fn new(snapshot: CatalogSnapshot) -> Self {
        Self {
            inner: ArcSwap::from_pointee(snapshot),
        }
    }

    pub fn load(&self) -> Arc<CatalogSnapshot> {
        self.inner.load_full()
    }

    pub fn store(&self, snapshot: CatalogSnapshot) {
        self.inner.store(Arc::new(snapshot));
    }
}

pub struct SnapshotInput {
    pub manifest: CdsServicesManifestFile,
    pub raw: Vec<u8>,
    pub backend: CdsEvalBackend,
    pub feedback_store: Option<Arc<FeedbackStore>>,
    pub tenant_id: String,
    pub fhir_server: String,
    pub ledger: Arc<InvocationLedger>,
    pub kr_readiness: Option<KrReadinessReport>,
}

pub fn snapshot_from_manifest(input: SnapshotInput) -> CatalogSnapshot {
    let SnapshotInput {
        manifest,
        raw,
        backend,
        feedback_store,
        tenant_id,
        fhir_server,
        ledger,
        kr_readiness,
    } = input;
    let version = catalog_version(&raw);
    let registry = registry_from_manifest_with(
        &manifest,
        backend,
        feedback_store,
        version.clone(),
        tenant_id,
        fhir_server,
        ledger,
    );
    CatalogSnapshot {
        registry,
        version,
        manifest,
        kr_readiness,
    }
}

/// Where the catalog manifest comes from: a file, a KR `Binary`, or the demo
/// manifest. Startup and reload read it the same way, so the catalog version is
/// always the hash of the bytes the manifest was parsed from.
#[derive(Clone)]
pub struct ManifestSource {
    pub manifest_path: Option<std::path::PathBuf>,
    pub kr_binary_id: Option<String>,
    pub library_base_url: Option<String>,
    pub kr_http: reqwest::Client,
}

impl ManifestSource {
    /// The parsed manifest and the raw bytes it was parsed from.
    pub async fn load(&self) -> Result<(CdsServicesManifestFile, Vec<u8>), String> {
        if let Some(ref path) = self.manifest_path {
            let raw = tokio::fs::read(path)
                .await
                .map_err(|e| format!("read manifest {}: {e}", path.display()))?;
            let manifest = kr_manifest::parse_manifest_json(&raw).map_err(|e| e.to_string())?;
            return Ok((manifest, raw));
        }
        if let Some(bid) = self
            .kr_binary_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let lb = self
                .library_base_url
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    "CDS_KR_SERVICES_BINARY_ID requires CDS_LIBRARY_BASE_URL".to_string()
                })?;
            let raw = fetch_kr_binary_bytes(&self.kr_http, lb, bid).await?;
            let manifest = kr_manifest::parse_manifest_json(&raw).map_err(|e| e.to_string())?;
            return Ok((manifest, raw));
        }
        let manifest = kr_manifest::demo_manifest();
        let raw = serde_json::to_vec(&json!({
            "services": [{
                "id": "atrius-patient-view",
                "hook": "patient-view"
            }]
        }))
        .unwrap_or_default();
        Ok((manifest, raw))
    }
}

/// Reload source and validation knobs captured at startup.
#[derive(Clone)]
pub struct CatalogReloader {
    pub source: ManifestSource,
    pub library_version_policy: LibraryVersionPolicy,
    pub sidecar_configured: bool,
    pub backend: CdsEvalBackend,
    pub feedback_store: Option<Arc<FeedbackStore>>,
    pub tenant_id: String,
    pub fhir_server: String,
    pub ledger: Arc<InvocationLedger>,
    pub handle: Arc<CatalogHandle>,
}

impl CatalogReloader {
    pub async fn reload(&self) -> Result<String, String> {
        let (manifest, raw) = self.source.load().await?;
        validate_manifest_versions(&manifest, &self.library_version_policy)
            .map_err(|e| e.to_string())?;
        let kr_readiness = if self.sidecar_configured
            && self.library_version_policy.validate_kr_on_startup
            && let Some(kr_base) = self
                .source
                .library_base_url
                .as_deref()
                .filter(|s| !s.is_empty())
        {
            let report = probe_kr_readiness(&self.source.kr_http, kr_base, &manifest).await;
            if !report.ok {
                return Err(report.message);
            }
            Some(report)
        } else {
            self.handle.load().kr_readiness.clone()
        };
        let snapshot = snapshot_from_manifest(SnapshotInput {
            manifest,
            raw,
            backend: self.backend.clone(),
            feedback_store: self.feedback_store.clone(),
            tenant_id: self.tenant_id.clone(),
            fhir_server: self.fhir_server.clone(),
            ledger: self.ledger.clone(),
            kr_readiness,
        });
        let version = snapshot.version.clone();
        self.handle.store(snapshot);
        Ok(version)
    }
}

async fn fetch_kr_binary_bytes(
    http: &reqwest::Client,
    kr_base: &str,
    binary_id: &str,
) -> Result<Vec<u8>, String> {
    use base64::Engine as _;
    let kr_base = kr_base.trim_end_matches('/');
    let url = format!("{kr_base}/Binary/{}", binary_id.trim_matches('/'));
    let resp = http
        .get(url)
        .header(reqwest::header::ACCEPT, "application/fhir+json")
        .send()
        .await
        .map_err(|e| format!("KR Binary GET: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("KR Binary read failed: HTTP {}", resp.status()));
    }
    let val: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| format!("KR Binary JSON: {e}"))?;
    let data_b64 = val
        .get("data")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "Binary.resource missing base64 data".to_string())?;
    base64::engine::general_purpose::STANDARD
        .decode(data_b64.trim())
        .map_err(|e| format!("decode Binary.data: {e}"))
}

pub fn constant_time_eq(left: &str, right: &str) -> bool {
    use subtle::ConstantTimeEq;
    if left.len() != right.len() {
        return false;
    }
    left.as_bytes().ct_eq(right.as_bytes()).into()
}
