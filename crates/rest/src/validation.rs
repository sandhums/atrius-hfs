//! Resource validation service: the REST layer's bridge to
//! `helios-fhir-validator`.
//!
//! Owns the per-version core validators (embedded schema packs), the
//! FHIRPath constraint evaluator, the optional terminology provider,
//! per-tenant profile registries fed from stored StructureDefinitions, and
//! the mapping from validator issues onto FHIR `OperationOutcome` issues.
//!
//! The `$validate` operation uses [`ValidationService::validate_resource`]
//! unconditionally; a client-supplied body on the write path
//! (create/update/batch/transaction/bulk-submit) goes through
//! [`ValidationService::prepare_write`], which removes empty elements (#2554)
//! and runs [`ValidationService::check_write`], gated by
//! `HFS_VALIDATION_MODE` (`off` | `log` | `enforce`). Relative `Type/id`
//! references are prefetched from the tenant store before the synchronous
//! validator runs ([`ValidationService::with_storage_resolve`]); the engine
//! itself never performs I/O.

use crate::config::ValidationConfig;
use crate::error::RestError;
use crate::responses::operation_outcome::{
    Issue, IssueSeverity, IssueType, OperationOutcomeBuilder,
};
use async_trait::async_trait;
use dashmap::DashMap;
use helios_fhir::FhirVersion;
use helios_fhir_validator::fhirpath_effects::FhirPathConstraintEvaluator;
use helios_fhir_validator::{
    CodedValue, CompositeResolver, EffectHandlers, ErrorKind, OfflineTerminology, PackageCache,
    PackageId, PackageManifest, PackageRef, PackageTerminology, SchemaRegistry, SchemaResolver,
    Severity, TerminologyError, TerminologyProvider, UnknownProfilePolicy, ValidationError,
    ValidationOptions, Validator, dotted_to_fhirpath, materialize_package_layers,
    terminology_layers,
};
use helios_persistence::core::ResourceStorage;
use helios_persistence::core::bulk_submit_input::redact_urls_in;
use helios_persistence::core::{SearchProvider, drop_empty_elements};
use helios_persistence::sof::reference_resolver::{
    StorageBackedResolver, StorageReferenceResolver, collect_missing_references,
};
use helios_persistence::tenant::{TenantContext, TenantId, TenantPermissions};
use helios_persistence::types::SearchQuery;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// A resource with more JSON values than this is validated off the async
/// workers (see [`ValidationService::validate_resource`]). Below it a
/// validation is a few milliseconds at most and moving it costs more than
/// it gives back.
const OFF_WORKER_VALUES: usize = 2_000;

/// Whether validating `resource` should leave the async worker it is on:
/// it is large, and the runtime has other workers to hand this one's tasks
/// to (`block_in_place` panics on a current-thread runtime).
fn runs_off_the_async_workers(resource: &Value) -> bool {
    /// Counts the values of `value` down from `budget`; `false` once more
    /// than `budget` were seen, without visiting the rest.
    fn within(value: &Value, budget: &mut usize) -> bool {
        if *budget == 0 {
            return false;
        }
        *budget -= 1;
        match value {
            Value::Array(items) => items.iter().all(|item| within(item, budget)),
            Value::Object(map) => map.values().all(|item| within(item, budget)),
            _ => true,
        }
    }

    let multi_threaded = tokio::runtime::Handle::try_current().is_ok_and(|runtime| {
        runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
    });
    let mut budget = OFF_WORKER_VALUES;
    multi_threaded && !within(resource, &mut budget)
}

/// The FHIRPath constraint evaluator with `HFS_VALIDATION_CONSTRAINT_BUDGET_MS`
/// applied (`0` = no limit).
fn constraint_evaluator(budget_ms: u64) -> FhirPathConstraintEvaluator {
    FhirPathConstraintEvaluator::new()
        .with_time_budget((budget_ms > 0).then(|| Duration::from_millis(budget_ms)))
}

/// Per-tenant, per-version profile registries fed from stored
/// StructureDefinitions.
type TenantProfileMap = DashMap<(String, FhirVersion), Arc<RwLock<SchemaRegistry>>>;

/// A tenant's profile registry for one FHIR version.
type ProfileKey = (String, FhirVersion);

/// What a load read from storage: the registry (`None` when nothing
/// registered) and the reference each StructureDefinition id is known by.
type ReadProfiles = (Option<Arc<RwLock<SchemaRegistry>>>, HashMap<String, String>);

/// A StructureDefinition change this process handled: when, and what the
/// resource became (`None` = deleted).
type RecentChange = (Instant, Option<(FhirVersion, Value)>);

/// StructureDefinitions asked for per page when a tenant's stored profiles
/// are loaded.
const STORED_PROFILE_PAGE: u32 = 50;

/// How often a load is repeated when StructureDefinition writes land while
/// it reads. Past that the validation proceeds and the next one loads.
const STORED_PROFILE_LOAD_ATTEMPTS: usize = 3;

/// How long a failed load is left alone before a validation retries it.
const STORED_PROFILE_RETRY: Duration = Duration::from_secs(30);

/// How long after a StructureDefinition write or delete the storage read of
/// a load is not trusted to show it. The source reads through the backend's
/// search, which on a backend with a separate search index trails the write
/// by the index's refresh interval. Within this time a load takes the
/// definitions this process wrote or deleted from its own record instead,
/// and is repeated once the time has passed.
const STORED_PROFILE_SETTLE: Duration = Duration::from_secs(30);

/// One page of a tenant's stored StructureDefinitions.
pub struct StoredProfilePage {
    /// The StructureDefinition resources of this page.
    pub definitions: Vec<Value>,
    /// The cursor of the next page, `None` on the last one.
    pub next: Option<String>,
}

/// Where the validation service reads a tenant's stored StructureDefinitions
/// from, so its profile registry reflects storage rather than only the
/// writes this process handled.
#[async_trait]
pub trait StoredProfileSource: Send + Sync {
    /// One page of the current (not deleted) StructureDefinitions stored for
    /// `tenant` under `version`, starting at `cursor` (`None` = the first
    /// page).
    async fn page(
        &self,
        tenant: &str,
        version: FhirVersion,
        cursor: Option<String>,
    ) -> Result<StoredProfilePage, String>;
}

/// [`StoredProfileSource`] over a storage backend's search.
pub struct StorageProfileSource<S> {
    storage: Arc<S>,
}

impl<S> StorageProfileSource<S> {
    /// A source reading StructureDefinitions from `storage`.
    pub fn new(storage: Arc<S>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl<S> StoredProfileSource for StorageProfileSource<S>
where
    S: SearchProvider + Send + Sync + 'static,
{
    async fn page(
        &self,
        tenant: &str,
        version: FhirVersion,
        cursor: Option<String>,
    ) -> Result<StoredProfilePage, String> {
        let context = TenantContext::new(
            TenantId::new(tenant.to_string()),
            TenantPermissions::full_access(),
        );
        let mut query = SearchQuery::new("StructureDefinition")
            .with_fhir_version(version)
            .with_count(STORED_PROFILE_PAGE);
        query.cursor = cursor;
        let result = self
            .storage
            .search(&context, &query)
            .await
            .map_err(|e| e.to_string())?;
        let (items, page_info) = (result.resources.items, result.resources.page_info);
        Ok(StoredProfilePage {
            definitions: items
                .into_iter()
                .filter(|stored| stored.fhir_version() == version)
                .map(|stored| stored.into_content())
                .collect(),
            next: page_info.next_cursor.filter(|_| page_info.has_next),
        })
    }
}

/// What the service knows about how its tenant registries relate to storage.
#[derive(Default)]
struct ProfileSync {
    /// Bumped by every StructureDefinition write and removal the service is
    /// told about; a load that read storage across a bump is discarded.
    generation: u64,
    /// Registries loaded from storage and not invalidated since.
    loaded: HashSet<ProfileKey>,
    /// Per registry, the reference (`url`, else `name`) each stored
    /// StructureDefinition id was last registered under.
    references: HashMap<ProfileKey, HashMap<String, String>>,
    /// Registries whose last load failed, and when to try again.
    retry_after: HashMap<ProfileKey, Instant>,
    /// Per tenant, the StructureDefinition writes and deletes this process
    /// handled within the settle time, by resource id. A load prefers these
    /// to what storage returns for the same id.
    recent: HashMap<String, HashMap<String, RecentChange>>,
    /// Per tenant, when its stored StructureDefinitions last changed through
    /// this process.
    changed_at: HashMap<String, Instant>,
    /// Loaded registries whose load ran within the settle time of a change,
    /// and when to load them again.
    recheck_at: HashMap<ProfileKey, Instant>,
}

impl ProfileSync {
    /// Whether the registry for `key` should be loaded from storage now.
    fn load_is_due(&self, key: &ProfileKey) -> bool {
        let now = Instant::now();
        let wanted =
            !self.loaded.contains(key) || self.recheck_at.get(key).is_some_and(|at| now >= *at);
        wanted && self.retry_after.get(key).is_none_or(|at| now >= *at)
    }

    /// Notes that `tenant`'s StructureDefinition `id` became `change` just
    /// now (`None` = deleted; no `id` = a change that names none), and
    /// forgets changes older than `settle`.
    fn note_change(
        &mut self,
        tenant: &str,
        id: Option<&str>,
        change: Option<(FhirVersion, Value)>,
        settle: Duration,
    ) {
        let now = Instant::now();
        self.changed_at.insert(tenant.to_string(), now);
        let recent = self.recent.entry(tenant.to_string()).or_default();
        recent.retain(|_, (at, _)| now.duration_since(*at) < settle);
        if let Some(id) = id {
            recent.insert(id.to_string(), (now, change));
        }
    }

    /// The tenant's changes younger than `settle`, by resource id.
    fn recent_changes(
        &self,
        tenant: &str,
        settle: Duration,
    ) -> HashMap<String, Option<(FhirVersion, Value)>> {
        let now = Instant::now();
        self.recent
            .get(tenant)
            .into_iter()
            .flatten()
            .filter(|(_, (at, _))| now.duration_since(*at) < settle)
            .map(|(id, (_, change))| (id.clone(), change.clone()))
            .collect()
    }
}

/// The reference a stored StructureDefinition is known by: its `url`, else
/// its `name`.
fn profile_reference(sd: &Value) -> Option<String> {
    ["url", "name"]
        .into_iter()
        .find_map(|key| {
            sd.get(key)
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
        })
        .map(str::to_string)
}

/// Write-path behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValidationMode {
    /// Skip write-path validation entirely.
    #[default]
    Off,
    /// Validate, log issues, and proceed.
    Log,
    /// Reject invalid resources with `422 Unprocessable Entity`.
    Enforce,
}

/// The validation service. Cheap to construct (core registries load lazily,
/// once per process); hold one in `AppState` for the AST cache to pay off.
pub struct ValidationService {
    mode: ValidationMode,
    constraint_evaluator: Option<FhirPathConstraintEvaluator>,
    /// `remote` mode: every version uses the terminology server.
    terminology_remote: Option<Arc<dyn TerminologyProvider>>,
    /// `embedded` and `tiered`: one provider per enabled FHIR version.
    terminology_by_version: HashMap<FhirVersion, Arc<dyn TerminologyProvider>>,
    /// Package layers then the core pack, per FHIR version. Slice
    /// discriminators and embedded/tiered binding checks share these.
    offline_by_version: HashMap<FhirVersion, Arc<OfflineTerminology>>,
    /// Test override from [`Self::with_terminology`], used for every version.
    terminology_override: Option<Arc<dyn TerminologyProvider>>,
    /// Constraint ids never evaluated (default: `dom-6`, the narrative
    /// warning that fires on almost every machine-generated resource).
    suppress_constraints: Vec<String>,
    /// Escalate terminology-service failures to errors.
    terminology_fail_closed: bool,
    /// `HFS_VALIDATION_EXTENSIBLE_BINDINGS`.
    check_extensible_bindings: bool,
    /// Validate against `meta.profile` claims.
    use_meta_profiles: bool,
    unknown_profile: UnknownProfilePolicy,
    /// Per-tenant profile overlays, fed from stored StructureDefinition
    /// writes. `None` disables the feature.
    tenant_profiles: Option<TenantProfileMap>,
    /// Server-wide IG/NPM package registry layers (`HFS_FHIR_PACKAGES`
    /// list order; earlier wins). Empty when the env var is unset.
    package_layers: Vec<Arc<SchemaRegistry>>,
    /// Optional tenant-store prefetch for FHIRPath / slice `resolve()`.
    /// When set, relative `Type/id` references are batch-read before the
    /// synchronous validator runs. The engine itself never performs I/O.
    reference_resolver: Option<Arc<dyn StorageReferenceResolver>>,
    /// Where a tenant's stored StructureDefinitions are loaded from on its
    /// first validation. Unset, registries hold only what
    /// [`Self::upsert_stored_profile`] was handed.
    profile_source: OnceLock<Arc<dyn StoredProfileSource>>,
    profile_sync: RwLock<ProfileSync>,
    /// Serializes loads, so concurrent first validations read storage once.
    profile_load: tokio::sync::Mutex<()>,
    /// See [`STORED_PROFILE_SETTLE`].
    profile_settle: Duration,
}

impl Default for ValidationService {
    fn default() -> Self {
        Self {
            mode: ValidationMode::Off,
            constraint_evaluator: Some(constraint_evaluator(
                ValidationConfig::default().constraint_budget_ms,
            )),
            terminology_remote: None,
            terminology_by_version: HashMap::new(),
            offline_by_version: HashMap::new(),
            terminology_override: None,
            suppress_constraints: vec!["dom-6".to_string()],
            terminology_fail_closed: false,
            check_extensible_bindings: false,
            use_meta_profiles: true,
            unknown_profile: UnknownProfilePolicy::Warn,
            tenant_profiles: Some(DashMap::new()),
            package_layers: Vec::new(),
            reference_resolver: None,
            profile_source: OnceLock::new(),
            profile_sync: RwLock::default(),
            profile_load: tokio::sync::Mutex::new(()),
            profile_settle: STORED_PROFILE_SETTLE,
        }
    }
}

impl ValidationService {
    /// A service with the default posture: write path off, constraints on
    /// (dom-6 suppressed, the default time budget), meta.profile honored,
    /// unresolvable profiles warned, stored profiles on, no terminology
    /// provider.
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a service from `HFS_VALIDATION_*` / `HFS_FHIR_*` configuration.
    /// `terminology_server` is `HFS_TERMINOLOGY_SERVER` (required for
    /// `terminology = remote` or `tiered`; the config validator enforces the pairing).
    ///
    /// Fails when `HFS_FHIR_PACKAGES` is set and a listed package is missing
    /// from the cache or materialization fails — never boots with a silently
    /// empty overlay. `package.json` dependencies are not required.
    pub fn from_config(
        config: &ValidationConfig,
        terminology_server: Option<&str>,
        version: helios_fhir::FhirVersion,
    ) -> Result<Self, String> {
        let mode = match config.mode.as_str() {
            "log" => ValidationMode::Log,
            "enforce" => ValidationMode::Enforce,
            _ => ValidationMode::Off,
        };
        let unknown_profile = match config.unknown_profile.as_str() {
            "error" => UnknownProfilePolicy::Error,
            "ignore" => UnknownProfilePolicy::Ignore,
            _ => UnknownProfilePolicy::Warn,
        };
        if matches!(config.terminology.as_str(), "remote" | "tiered")
            && terminology_server.is_none()
        {
            return Err(format!(
                "HFS_VALIDATION_TERMINOLOGY={} requires HFS_TERMINOLOGY_SERVER",
                config.terminology
            ));
        }

        let package_layers = load_package_layers(config)?;
        let offline_by_version = load_offline_terminology(config)?;
        let (terminology_remote, terminology_by_version) =
            bind_terminology(config, terminology_server, &offline_by_version)?;
        info!(
            default_fhir_version = %version.as_str(),
            terminology = %config.terminology,
            versions = offline_by_version.len(),
            "validation terminology is keyed by FHIR version"
        );

        Ok(Self {
            mode,
            constraint_evaluator: config
                .constraints
                .then(|| constraint_evaluator(config.constraint_budget_ms)),
            terminology_remote,
            terminology_by_version,
            offline_by_version,
            terminology_override: None,
            suppress_constraints: config.suppress_constraints.clone(),
            terminology_fail_closed: config.terminology_fail == "closed",
            check_extensible_bindings: config.extensible_bindings,
            use_meta_profiles: config.meta_profiles,
            unknown_profile,
            tenant_profiles: config.stored_profiles.then(DashMap::new),
            package_layers,
            reference_resolver: None,
            profile_source: OnceLock::new(),
            profile_sync: RwLock::default(),
            profile_load: tokio::sync::Mutex::new(()),
            profile_settle: STORED_PROFILE_SETTLE,
        })
    }

    /// Prefetch relative `Type/id` references from `storage` into the
    /// validator's `resolve()` pool. No-op when the caller never attaches this.
    pub fn with_storage_resolve(mut self, storage: Arc<dyn ResourceStorage>) -> Self {
        self.reference_resolver = Some(Arc::new(StorageBackedResolver::new(
            storage,
            StorageBackedResolver::DEFAULT_MAX_FANOUT,
        )));
        self
    }

    /// Replace the terminology provider for every FHIR version (bindings stay
    /// unchecked without one).
    pub fn with_terminology(mut self, provider: Arc<dyn TerminologyProvider>) -> Self {
        self.terminology_override = Some(provider);
        self.terminology_remote = None;
        self.terminology_by_version.clear();
        self
    }

    fn terminology_for(&self, version: FhirVersion) -> Option<Arc<dyn TerminologyProvider>> {
        if let Some(provider) = &self.terminology_override {
            return Some(Arc::clone(provider));
        }
        if let Some(provider) = &self.terminology_remote {
            return Some(Arc::clone(provider));
        }
        self.terminology_by_version.get(&version).cloned()
    }

    /// The configured write-path mode.
    pub fn mode(&self) -> ValidationMode {
        self.mode
    }

    /// Validate a resource against the core pack for `version` (overlaid
    /// with package layers and the tenant's stored profiles) plus any extra
    /// profile canonicals. Structural issues first, then constraint issues,
    /// then binding issues.
    pub async fn validate_resource(
        &self,
        version: FhirVersion,
        resource: &Value,
        profiles: Vec<String>,
        tenant: Option<&str>,
    ) -> Vec<ValidationError> {
        self.validate_resource_with(version, resource, profiles, tenant, self.use_meta_profiles)
            .await
    }

    /// Like [`Self::validate_resource`], with an explicit `meta.profile` switch
    /// (`$validate` `mode=profile` ignores claimed profiles).
    pub async fn validate_resource_with(
        &self,
        version: FhirVersion,
        resource: &Value,
        profiles: Vec<String>,
        tenant: Option<&str>,
        use_meta_profiles: bool,
    ) -> Vec<ValidationError> {
        if let Some(tenant) = tenant {
            self.ensure_stored_profiles_loaded(tenant, version).await;
        }
        let resolution_resources = match self.prefetch_resolve(version, resource, tenant).await {
            Ok(resources) => resources,
            Err(error) => {
                return vec![ValidationError::new(
                    ErrorKind::ReferenceTarget,
                    String::new(),
                    format!("Could not resolve referenced resources: {error}"),
                )];
            }
        };
        let resolver = self.resolver_for(version, tenant);
        let validator = Validator::new(resolver);
        let terminology = self.terminology_for(version);
        let opts = ValidationOptions {
            profiles,
            use_meta_profiles,
            unknown_profile: self.unknown_profile,
            // Package layers, then the core value sets for this version.
            // `upsert_stored_profile` emits the binding matchers that read
            // them, and `resolution_resources` is the store prefetch
            // `resolve()` matchers search.
            slice_terminology: self.offline_by_version.get(&version).cloned(),
            slice_binding_version: Some(version),
            resolution_resources,
            ..Default::default()
        };
        let handlers = EffectHandlers {
            constraints: self
                .constraint_evaluator
                .as_ref()
                .map(|e| e as &dyn helios_fhir_validator::ConstraintEvaluator),
            terminology: terminology.as_deref(),
            suppress_constraints: &self.suppress_constraints,
            terminology_fail_closed: self.terminology_fail_closed,
            check_extensible_bindings: self.check_extensible_bindings,
        };
        let validation = validator.validate(resource, version, &opts, &handlers);
        if runs_off_the_async_workers(resource) {
            // The walk and the constraint evaluation are synchronous CPU
            // work, and a large resource has seconds of it (bounded by
            // `HFS_VALIDATION_CONSTRAINT_BUDGET_MS`). `block_in_place` hands
            // this worker's other tasks to another thread for the duration,
            // so the requests queued behind this one keep being served.
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(validation))
        } else {
            validation.await
        }
    }

    async fn prefetch_resolve(
        &self,
        version: FhirVersion,
        resource: &Value,
        tenant: Option<&str>,
    ) -> Result<Vec<Value>, helios_persistence::core::SofError> {
        let (Some(resolver), Some(tenant_id)) = (&self.reference_resolver, tenant) else {
            return Ok(Vec::new());
        };
        let refs = collect_missing_references(std::slice::from_ref(resource));
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let ctx = TenantContext::new(TenantId::new(tenant_id), TenantPermissions::full_access());
        resolver.resolve(&ctx, version, &refs).await
    }

    /// The one entry point for a client-supplied resource body on a REST
    /// write (create, update, conditional update, batch and transaction
    /// `POST`/`PUT` entries): removes its empty objects, arrays, strings and
    /// `null` members (#2554, see [`drop_empty_elements`]) and runs the
    /// write-path gate, [`Self::check_write`].
    ///
    /// The order follows the mode. Under `enforce` the client asked for
    /// strict checking, so the body is validated as sent and an empty element
    /// the validator flags (an empty object, array or string) is a `422`;
    /// what passes is cleaned afterwards, so the stored copy carries none of
    /// the empty members the validator does not flag (`null`). Under `off`
    /// and `log` the body is cleaned first, so `log` reports what is actually
    /// stored.
    ///
    /// `Ok(())` = proceed with the write, `resource` cleaned; `Err` = reject.
    pub async fn prepare_write(
        &self,
        tenant: &str,
        version: FhirVersion,
        resource_type: &str,
        resource: &mut Value,
    ) -> Result<(), RestError> {
        if self.mode == ValidationMode::Enforce {
            self.check_write(tenant, version, resource_type, resource)
                .await?;
            drop_empty_elements(resource);
        } else {
            drop_empty_elements(resource);
            self.check_write(tenant, version, resource_type, resource)
                .await?;
        }
        Ok(())
    }

    /// Write-path gate. `Ok(())` = proceed with the write; `Err` = reject
    /// (enforce mode with error-severity issues → `422` carrying the full
    /// OperationOutcome).
    ///
    /// A client-supplied body goes through [`Self::prepare_write`] instead;
    /// this is called directly only for content the server already cleaned,
    /// such as a PATCH result.
    pub async fn check_write(
        &self,
        tenant: &str,
        version: FhirVersion,
        resource_type: &str,
        resource: &Value,
    ) -> Result<(), RestError> {
        if self.mode == ValidationMode::Off {
            return Ok(());
        }
        let issues = self
            .validate_resource(version, resource, Vec::new(), Some(tenant))
            .await;
        if issues.is_empty() {
            return Ok(());
        }
        match self.mode {
            ValidationMode::Off => Ok(()),
            ValidationMode::Log => {
                for issue in &issues {
                    warn!(
                        tenant = %tenant,
                        resource_type = %resource_type,
                        path = %issue.path,
                        kind = ?issue.kind,
                        "validation (log mode): {}",
                        issue.message
                    );
                }
                Ok(())
            }
            ValidationMode::Enforce => {
                if has_errors(&issues) {
                    debug!(
                        tenant = %tenant,
                        resource_type = %resource_type,
                        issues = issues.len(),
                        "rejecting write: validation failed"
                    );
                    Err(RestError::ValidationFailed {
                        outcome: validation_outcome(&issues),
                    })
                } else {
                    // Warnings only: proceed, but leave a trace.
                    for issue in &issues {
                        warn!(
                            tenant = %tenant,
                            resource_type = %resource_type,
                            path = %issue.path,
                            "validation warning on write: {}",
                            issue.message
                        );
                    }
                    Ok(())
                }
            }
        }
    }

    /// Sets where tenants' stored StructureDefinitions are loaded from. The
    /// first source set stays; later calls change nothing.
    pub fn attach_profile_source(&self, source: Arc<dyn StoredProfileSource>) {
        let _ = self.profile_source.set(source);
    }

    /// Fold a stored StructureDefinition into the tenant's profile registry
    /// (called after successful StructureDefinition writes), in place of what
    /// the previous version of the same resource registered. Conversion
    /// failures are logged, never fatal — the write itself already
    /// succeeded.
    ///
    /// The profile is resolvable by its canonical `url` only, never by its
    /// `name`. A StructureDefinition whose `url` is a key of the core pack
    /// (a core canonical, or a bare core type or resource name) is not
    /// registered, so core names and canonicals always resolve to the core
    /// pack.
    pub fn upsert_stored_profile(&self, tenant: &str, version: FhirVersion, sd: &Value) {
        let Some(registries) = &self.tenant_profiles else {
            return;
        };
        self.supersede_stored_profile(registries, tenant, version, sd);
        Self::register_stored_profile(registries, tenant, version, sd);
    }

    /// Withdraw a deleted StructureDefinition from the tenant's profile
    /// registries (called after a successful delete or purge of
    /// `StructureDefinition/{id}`). The tenant's registries are loaded from
    /// storage again on its next validation, which restores a definition the
    /// deleted one shadowed.
    pub fn remove_stored_profile(&self, tenant: &str, id: &str) {
        let Some(registries) = &self.tenant_profiles else {
            return;
        };
        let mut sync = self
            .profile_sync
            .write()
            .expect("stored profile state lock");
        sync.generation += 1;
        sync.note_change(tenant, Some(id), None, self.profile_settle);
        sync.loaded.retain(|(held, _)| held.as_str() != tenant);
        let mut retired = Vec::new();
        for ((held, version), known) in sync.references.iter_mut() {
            if held.as_str() == tenant
                && let Some(reference) = known.remove(id)
            {
                retired.push((*version, reference));
            }
        }
        for (version, reference) in retired {
            let Some(registry) = registries
                .get(&(tenant.to_string(), version))
                .map(|held| Arc::clone(held.value()))
            else {
                continue;
            };
            registry
                .write()
                .expect("tenant profile registry lock")
                .remove(&reference);
            debug!(tenant = %tenant, id = %id, "tenant profile withdrawn");
        }
    }

    /// Drop everything registered for the tenant (called when its stored
    /// StructureDefinitions changed in a way that names no single id, such as
    /// a type-level purge). The registries are loaded from storage again on
    /// the tenant's next validation.
    pub fn reset_stored_profiles(&self, tenant: &str) {
        let Some(registries) = &self.tenant_profiles else {
            return;
        };
        let mut sync = self
            .profile_sync
            .write()
            .expect("stored profile state lock");
        sync.generation += 1;
        sync.recent.remove(tenant);
        sync.note_change(tenant, None, None, self.profile_settle);
        sync.recheck_at
            .retain(|(held, _), _| held.as_str() != tenant);
        sync.loaded.retain(|(held, _)| held.as_str() != tenant);
        sync.references
            .retain(|(held, _), _| held.as_str() != tenant);
        sync.retry_after
            .retain(|(held, _), _| held.as_str() != tenant);
        registries.retain(|(held, _), _| held.as_str() != tenant);
    }

    /// Records the reference `sd` is registered under and withdraws the
    /// schema the previous version of the same resource registered. A
    /// changed reference also schedules a reload, which restores a definition
    /// the previous one shadowed.
    fn supersede_stored_profile(
        &self,
        registries: &TenantProfileMap,
        tenant: &str,
        version: FhirVersion,
        sd: &Value,
    ) {
        let key = (tenant.to_string(), version);
        let mut sync = self
            .profile_sync
            .write()
            .expect("stored profile state lock");
        sync.generation += 1;
        let id = sd.get("id").and_then(Value::as_str);
        sync.note_change(tenant, id, Some((version, sd.clone())), self.profile_settle);
        let Some(id) = id else {
            return;
        };
        let reference = profile_reference(sd);
        let known = sync.references.entry(key.clone()).or_default();
        let previous = match &reference {
            Some(reference) => known.insert(id.to_string(), reference.clone()),
            None => known.remove(id),
        };
        let Some(previous) = previous else {
            return;
        };
        if let Some(registry) = registries.get(&key).map(|held| Arc::clone(held.value())) {
            registry
                .write()
                .expect("tenant profile registry lock")
                .remove(&previous);
        }
        if reference.as_deref() != Some(previous.as_str()) {
            sync.loaded.remove(&key);
        }
    }

    /// Loads the tenant's stored StructureDefinitions into its registry when
    /// that has not happened since the service started or since the registry
    /// was last invalidated. A failed load is logged and retried after
    /// [`STORED_PROFILE_RETRY`]; the validation proceeds with what is
    /// registered.
    async fn ensure_stored_profiles_loaded(&self, tenant: &str, version: FhirVersion) {
        let (Some(registries), Some(source)) = (&self.tenant_profiles, self.profile_source.get())
        else {
            return;
        };
        let key = (tenant.to_string(), version);
        if !self
            .profile_sync
            .read()
            .expect("stored profile state lock")
            .load_is_due(&key)
        {
            return;
        }
        let _loading = self.profile_load.lock().await;
        for _ in 0..STORED_PROFILE_LOAD_ATTEMPTS {
            let (generation, recent) = {
                let sync = self.profile_sync.read().expect("stored profile state lock");
                if !sync.load_is_due(&key) {
                    return;
                }
                (
                    sync.generation,
                    sync.recent_changes(tenant, self.profile_settle),
                )
            };
            let (registry, references) = match Self::read_stored_profiles(
                &**source, tenant, version, &recent,
            )
            .await
            {
                Ok(read) => read,
                Err(error) => {
                    warn!(
                        tenant = %tenant,
                        "stored StructureDefinitions could not be loaded into the profile registry: {error}"
                    );
                    self.profile_sync
                        .write()
                        .expect("stored profile state lock")
                        .retry_after
                        .insert(key, Instant::now() + STORED_PROFILE_RETRY);
                    return;
                }
            };
            let mut sync = self
                .profile_sync
                .write()
                .expect("stored profile state lock");
            if sync.generation != generation {
                continue;
            }
            debug!(
                tenant = %tenant,
                definitions = references.len(),
                "tenant profile registry loaded from storage"
            );
            match registry {
                Some(registry) => {
                    registries.insert(key.clone(), registry);
                }
                None => {
                    registries.remove(&key);
                }
            }
            sync.references.insert(key.clone(), references);
            sync.retry_after.remove(&key);
            // A load this soon after a change may have read storage before
            // the change was visible there: it stands for now and is
            // repeated once the settle time has passed.
            match sync
                .changed_at
                .get(tenant)
                .map(|changed| *changed + self.profile_settle)
                .filter(|settled| Instant::now() < *settled)
            {
                Some(settled) => {
                    sync.recheck_at.insert(key.clone(), settled);
                }
                None => {
                    sync.recheck_at.remove(&key);
                }
            }
            sync.loaded.insert(key);
            return;
        }
        debug!(
            tenant = %tenant,
            "StructureDefinition writes kept interrupting the profile registry load; the next validation retries"
        );
    }

    /// Reads every StructureDefinition `source` holds for the tenant into a
    /// fresh registry (`None` when none registered), with the reference each
    /// resource id is known by.
    ///
    /// `recent` holds the changes this process handled within the settle
    /// time, by resource id. They replace what `source` returns for the same
    /// id, which may predate them: a deleted id is left out, a written one is
    /// registered as it was written.
    async fn read_stored_profiles(
        source: &dyn StoredProfileSource,
        tenant: &str,
        version: FhirVersion,
        recent: &HashMap<String, Option<(FhirVersion, Value)>>,
    ) -> Result<ReadProfiles, String> {
        let scratch = TenantProfileMap::new();
        let mut references = HashMap::new();
        let mut register = |sd: &Value| {
            Self::register_stored_profile(&scratch, tenant, version, sd);
            if let (Some(id), Some(reference)) =
                (sd.get("id").and_then(Value::as_str), profile_reference(sd))
            {
                references.insert(id.to_string(), reference);
            }
        };
        let mut cursor: Option<String> = None;
        loop {
            let page = source.page(tenant, version, cursor.clone()).await?;
            for sd in &page.definitions {
                let changed_here = sd
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| recent.contains_key(id));
                if !changed_here {
                    register(sd);
                }
            }
            match page.next {
                Some(next) if cursor.as_ref() != Some(&next) => cursor = Some(next),
                _ => break,
            }
        }
        for (written_as, sd) in recent.values().flatten() {
            if *written_as == version {
                register(sd);
            }
        }
        let registry = scratch
            .remove(&(tenant.to_string(), version))
            .map(|(_, registry)| registry);
        Ok((registry, references))
    }

    /// Converts `sd` and registers its schema in `registries` for the tenant.
    ///
    /// A conversion that panics is contained and treated as a failed one.
    /// The definition is already stored, and a load converts it again on
    /// every start: left to unwind, one such definition would end every
    /// request that validates for its tenant.
    fn register_stored_profile(
        registries: &TenantProfileMap,
        tenant: &str,
        version: FhirVersion,
        sd: &Value,
    ) {
        let converted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // Required-binding slices read the terminology
            // `validate_resource` hands the engine. `resolve()` slices read
            // the resources that same walk prefetches into
            // `resolution_resources`. Both matchers stay on.
            helios_fhir_validator::converter::convert_with(
                sd,
                &helios_fhir_validator::converter::ConvertOptions {
                    binding_matchers: true,
                    resolve_matchers: true,
                },
            )
        }));
        let converted = match converted {
            Ok(converted) => converted,
            Err(_) => {
                let id = sd.get("id").and_then(Value::as_str).unwrap_or_default();
                warn!(
                    tenant = %tenant,
                    id = %id,
                    "stored StructureDefinition could not be converted (the conversion panicked); not registered"
                );
                return;
            }
        };
        match converted {
            Ok(conversion) => {
                for w in &conversion.warnings {
                    warn!(tenant = %tenant, "profile conversion warning: {w}");
                }
                if let Some(url) = conversion.schema.url.as_deref()
                    && helios_fhir_validator::packs::core_registry(version)
                        .resolve(url)
                        .is_some()
                {
                    warn!(
                        tenant = %tenant,
                        url = %url,
                        "stored StructureDefinition uses a core definition's url; not registered"
                    );
                    return;
                }
                let registry = registries
                    .entry((tenant.to_string(), version))
                    .or_insert_with(|| Arc::new(RwLock::new(SchemaRegistry::new())))
                    .clone();
                let inserted = registry
                    .write()
                    .expect("tenant profile registry lock")
                    .insert_by_url(conversion.schema);
                if inserted {
                    debug!(tenant = %tenant, url = ?sd.get("url"), "tenant profile registered");
                } else {
                    warn!(tenant = %tenant, "stored StructureDefinition has no url; not registered");
                }
            }
            Err(e) => {
                warn!(tenant = %tenant, "stored StructureDefinition failed to convert: {e}");
            }
        }
    }

    fn tenant_overlay(
        &self,
        tenant: Option<&str>,
        version: FhirVersion,
    ) -> Option<Arc<dyn SchemaResolver>> {
        let registries = self.tenant_profiles.as_ref()?;
        let tenant = tenant?;
        let registry = registries.get(&(tenant.to_string(), version))?.clone();
        Some(Arc::new(LockedRegistryResolver(registry)))
    }

    /// `CompositeResolver` layers: tenant overlay, package layers (dependents
    /// before deps), then the embedded core pack.
    fn resolver_for(&self, version: FhirVersion, tenant: Option<&str>) -> Arc<dyn SchemaResolver> {
        let core = helios_fhir_validator::packs::core_registry(version);
        let mut layers: Vec<Arc<dyn SchemaResolver>> = Vec::new();
        if let Some(overlay) = self.tenant_overlay(tenant, version) {
            layers.push(overlay);
        }
        for pkg in &self.package_layers {
            layers.push(Arc::clone(pkg) as Arc<dyn SchemaResolver>);
        }
        if layers.is_empty() {
            return core;
        }
        layers.push(core);
        Arc::new(CompositeResolver::new(layers))
    }
}

fn load_package_layers(config: &ValidationConfig) -> Result<Vec<Arc<SchemaRegistry>>, String> {
    if config.packages.is_empty() {
        return Ok(Vec::new());
    }
    let cache_root = config.package_cache.as_deref().ok_or_else(|| {
        "HFS_FHIR_PACKAGES is set but HFS_FHIR_PACKAGE_CACHE is unset".to_string()
    })?;
    let cache = PackageCache::new(cache_root);
    let mut roots = Vec::with_capacity(config.packages.len());
    for raw in &config.packages {
        roots.push(
            PackageRef::parse(raw).map_err(|e| format!("HFS_FHIR_PACKAGES entry '{raw}': {e}"))?,
        );
    }
    let layers = materialize_package_layers(&cache, &roots)
        .map_err(|e| format!("FHIR package materialization failed: {e}"))?;

    let mut out = Vec::with_capacity(layers.len());
    for (id, registry, report) in layers {
        info!(
            package = %id,
            inserted = report.inserted,
            skipped_abstract = report.skipped_abstract,
            convert_errors = report.convert_errors.len(),
            code_systems = report.code_systems_seen,
            value_sets = report.value_sets_seen,
            "loaded FHIR package schema layer"
        );
        for w in &report.warnings {
            warn!(package = %id, "package materialization warning: {w}");
        }
        for e in &report.convert_errors {
            warn!(package = %id, "package StructureDefinition convert error: {e}");
        }
        out.push(registry);
    }
    Ok(out)
}

fn enabled_fhir_versions() -> Vec<FhirVersion> {
    let versions: &[FhirVersion] = &[
        #[cfg(feature = "R4")]
        FhirVersion::R4,
        #[cfg(feature = "R4B")]
        FhirVersion::R4B,
        #[cfg(feature = "R5")]
        FhirVersion::R5,
        #[cfg(feature = "R6")]
        FhirVersion::R6,
    ];
    versions.to_vec()
}

fn load_offline_terminology(
    config: &ValidationConfig,
) -> Result<HashMap<FhirVersion, Arc<OfflineTerminology>>, String> {
    let needs_cache = !config.packages.is_empty()
        || !config.terminology_packages.is_empty()
        || config
            .terminology_packages_pinned
            .iter()
            .any(|(_, packages)| !packages.is_empty());
    let cache = if needs_cache {
        let root = config.package_cache.as_deref().ok_or_else(|| {
            "terminology packages are set but HFS_FHIR_PACKAGE_CACHE is unset".to_string()
        })?;
        Some(PackageCache::new(root))
    } else {
        None
    };

    if let Some(cache) = &cache {
        warn_unattached_packages(config, cache)?;
    }
    let mut by_version = HashMap::new();
    for version in enabled_fhir_versions() {
        let ids = match &cache {
            Some(cache) => packages_for_version(config, cache, version)?,
            None => Vec::new(),
        };
        let packages = if ids.is_empty() {
            Vec::new()
        } else {
            let cache = cache.as_ref().ok_or_else(|| {
                "terminology packages are set but HFS_FHIR_PACKAGE_CACHE is unset".to_string()
            })?;
            let (terminology, report) = PackageTerminology::from_packages(cache, &ids)
                .map_err(|e| format!("package terminology failed: {e}"))?;
            for package in &report.packages {
                info!(
                    fhir_version = %version.as_str(),
                    package = %package.package,
                    expanded = package.expanded.len(),
                    skipped = package.skipped.len(),
                    "loaded package terminology"
                );
                if !package.skipped.is_empty() {
                    let skipped = package
                        .skipped
                        .iter()
                        .map(|skipped| format!("{} ({})", skipped.url, skipped.reason))
                        .collect::<Vec<_>>()
                        .join(", ");
                    info!(
                        fhir_version = %version.as_str(),
                        package = %package.package,
                        skipped,
                        "package terminology skipped ValueSets"
                    );
                }
            }
            vec![Arc::new(terminology)]
        };
        by_version.insert(
            version,
            Arc::new(OfflineTerminology {
                packages,
                core: Some(helios_fhir_validator::core_terminology(version)),
            }),
        );
    }
    Ok(by_version)
}

fn packages_for_version(
    config: &ValidationConfig,
    cache: &PackageCache,
    version: FhirVersion,
) -> Result<Vec<PackageId>, String> {
    let mut ids = Vec::new();
    let mut push = |raw: &str, source: &str| -> Result<(), String> {
        let id = PackageRef::parse(raw).map_err(|e| format!("{source} entry '{raw}': {e}"))?;
        if !ids.contains(&id) {
            ids.push(id);
        }
        Ok(())
    };
    for raw in &config.packages {
        let id =
            PackageRef::parse(raw).map_err(|e| format!("HFS_FHIR_PACKAGES entry '{raw}': {e}"))?;
        if manifest_targets(cache, &id)?.contains(&version) {
            push(raw, "HFS_FHIR_PACKAGES")?;
        }
    }
    for raw in &config.terminology_packages {
        let id = PackageRef::parse(raw)
            .map_err(|e| format!("HFS_TERMINOLOGY_PACKAGES entry '{raw}': {e}"))?;
        let targets = manifest_targets(cache, &id)?;
        if targets.contains(&version) {
            push(raw, "HFS_TERMINOLOGY_PACKAGES")?;
        }
    }
    for (pinned, packages) in &config.terminology_packages_pinned {
        if *pinned != version {
            continue;
        }
        for raw in packages {
            push(
                raw,
                &format!("HFS_TERMINOLOGY_PACKAGES_{}", version.as_str()),
            )?;
        }
    }
    Ok(ids)
}

fn manifest_targets(cache: &PackageCache, id: &PackageId) -> Result<Vec<FhirVersion>, String> {
    let path = cache
        .get(id)
        .map_err(|e| format!("package {id} not found in cache: {e}"))?;
    let manifest = PackageManifest::load(&path.join("package.json"))
        .map_err(|e| format!("package {id}: {e}"))?;
    Ok(terminology_layers(&manifest.fhir_versions, None))
}

fn warn_unattached_packages(config: &ValidationConfig, cache: &PackageCache) -> Result<(), String> {
    let mut listed = config.packages.clone();
    listed.extend(config.terminology_packages.iter().cloned());
    for raw in listed {
        let id = match PackageRef::parse(&raw) {
            Ok(id) => id,
            Err(_) => continue,
        };
        let pinned = config
            .terminology_packages_pinned
            .iter()
            .any(|(_, packages)| {
                packages
                    .iter()
                    .any(|pkg| PackageRef::parse(pkg).ok().as_ref() == Some(&id))
            });
        if pinned {
            continue;
        }
        if manifest_targets(cache, &id)?.is_empty() {
            warn!(
                package = %id,
                "package declares no FHIR version this build enables; its terminology is not loaded"
            );
        }
    }
    Ok(())
}

type BoundProviders = (
    Option<Arc<dyn TerminologyProvider>>,
    HashMap<FhirVersion, Arc<dyn TerminologyProvider>>,
);

fn bind_terminology(
    config: &ValidationConfig,
    terminology_server: Option<&str>,
    offline: &HashMap<FhirVersion, Arc<OfflineTerminology>>,
) -> Result<BoundProviders, String> {
    match config.terminology.as_str() {
        "remote" => {
            let base = terminology_server.ok_or_else(|| {
                "HFS_VALIDATION_TERMINOLOGY=remote requires HFS_TERMINOLOGY_SERVER".to_string()
            })?;
            let remote: Arc<dyn TerminologyProvider> = Arc::new(RemoteTerminologyProvider::new(
                base.to_string(),
                Duration::from_millis(config.terminology_timeout_ms),
            ));
            Ok((Some(remote), HashMap::new()))
        }
        "tiered" => {
            let base = terminology_server.ok_or_else(|| {
                "HFS_VALIDATION_TERMINOLOGY=tiered requires HFS_TERMINOLOGY_SERVER".to_string()
            })?;
            let remote: Arc<dyn TerminologyProvider> = Arc::new(RemoteTerminologyProvider::new(
                base.to_string(),
                Duration::from_millis(config.terminology_timeout_ms),
            ));
            let mut by_version = HashMap::new();
            for (version, offline) in offline {
                let provider: Arc<dyn TerminologyProvider> = Arc::new(
                    TieredTerminologyProvider::new(Arc::clone(offline), Arc::clone(&remote)),
                );
                by_version.insert(*version, provider);
            }
            Ok((None, by_version))
        }
        "embedded" => {
            let mut by_version = HashMap::new();
            for (version, offline) in offline {
                let offline = Arc::clone(offline);
                let provider: Arc<dyn TerminologyProvider> = offline;
                by_version.insert(*version, provider);
            }
            Ok((None, by_version))
        }
        _ => Ok((None, HashMap::new())),
    }
}

/// Resolver adapter over a shared, mutable registry.
struct LockedRegistryResolver(Arc<RwLock<SchemaRegistry>>);

impl SchemaResolver for LockedRegistryResolver {
    fn resolve(&self, reference: &str) -> Option<Arc<helios_fhir_validator::FhirSchema>> {
        self.0
            .read()
            .expect("tenant profile registry lock")
            .resolve(reference)
    }
}

// ---------------------------------------------------------------------
// Tiered terminology provider
// ---------------------------------------------------------------------

/// Offline package layers and the embedded core pack first; HTS
/// `$validate-code` only when neither knows the ValueSet
/// ([`OfflineTerminology::member`] returns `None`).
///
/// A definite hit (`Some(true)`) or miss (`Some(false)`) never calls HTS.
/// The service keeps one of these per FHIR version, so an R5 request is not
/// judged by the R4 pack.
pub struct TieredTerminologyProvider {
    offline: Arc<OfflineTerminology>,
    remote: Arc<dyn TerminologyProvider>,
}

impl TieredTerminologyProvider {
    /// `remote` is typically [`RemoteTerminologyProvider`].
    pub fn new(offline: Arc<OfflineTerminology>, remote: Arc<dyn TerminologyProvider>) -> Self {
        Self { offline, remote }
    }
}

#[async_trait]
impl TerminologyProvider for TieredTerminologyProvider {
    async fn validate_code(
        &self,
        value_set: &str,
        coded: &CodedValue,
    ) -> Result<bool, TerminologyError> {
        match self.offline.member(value_set, coded) {
            Some(verdict) => Ok(verdict),
            None => self.remote.validate_code(value_set, coded).await,
        }
    }
}

// ---------------------------------------------------------------------
// Remote terminology provider
// ---------------------------------------------------------------------

/// `TerminologyProvider` backed by a FHIR terminology server's
/// `ValueSet/$validate-code`. Verdicts are cached process-wide (300s TTL) so
/// search, FHIRPath, and validation share hits.
pub struct RemoteTerminologyProvider {
    client: helios_terminology_client::TerminologyClient,
}

impl RemoteTerminologyProvider {
    /// `base_url` is the terminology server root (e.g. `http://hts:9091`).
    pub fn new(base_url: String, timeout: Duration) -> Self {
        let mut options = helios_terminology_client::ClientOptions::validation(timeout);
        // `$validate-code` answers are a small Parameters resource. A body over
        // 1 MiB, or over `HFS_TERMINOLOGY_MAX_RESPONSE_BYTES` when that is
        // smaller, fails the check instead of being read (#3716).
        let configured = helios_terminology_client::parse_max_response_bytes(
            std::env::var("HFS_TERMINOLOGY_MAX_RESPONSE_BYTES")
                .ok()
                .as_deref(),
        );
        options.max_response_bytes = options.max_response_bytes.min(configured);
        Self {
            client: helios_terminology_client::TerminologyClient::new(base_url, options),
        }
    }

    #[cfg(test)]
    fn max_response_bytes(&self) -> u64 {
        self.client.max_response_bytes()
    }

    #[cfg(test)]
    fn set_max_response_bytes(&mut self, bytes: u64) {
        self.client.set_max_response_bytes(bytes);
    }

    fn payload(value_set: &str, coded: &CodedValue) -> Value {
        let mut parameter = vec![json!({ "name": "url", "valueUri": value_set })];
        match coded {
            CodedValue::Code(code) => {
                parameter.push(json!({ "name": "inferSystem", "valueBoolean": true }));
                parameter.push(json!({ "name": "code", "valueCode": code }));
            }
            CodedValue::Coding(coding) => {
                parameter.push(json!({ "name": "coding", "valueCoding": coding }));
            }
            CodedValue::CodeableConcept(concept) => {
                parameter
                    .push(json!({ "name": "codeableConcept", "valueCodeableConcept": concept }));
            }
        }
        json!({ "resourceType": "Parameters", "parameter": parameter })
    }
}

#[async_trait]
impl TerminologyProvider for RemoteTerminologyProvider {
    async fn validate_code(
        &self,
        value_set: &str,
        coded: &CodedValue,
    ) -> Result<bool, TerminologyError> {
        let key = format!("{value_set}|{coded:?}");
        let body = Self::payload(value_set, coded);
        self.client
            .validate_code_bool(&key, &body)
            .await
            .map_err(|e| {
                let text = if let helios_terminology_client::TerminologyError::ResponseTooLarge {
                    limit,
                } = &e
                {
                    format!("$validate-code response is larger than the {limit}-byte limit")
                } else {
                    redact_urls_in(&e.to_string())
                };
                TerminologyError(text)
            })
    }
}

// ---------------------------------------------------------------------
// OperationOutcome mapping
// ---------------------------------------------------------------------

/// Map one validator issue onto an OperationOutcome issue.
pub fn to_outcome_issue(error: &ValidationError) -> Issue {
    let code = match error.kind {
        ErrorKind::Required => IssueType::Required,
        ErrorKind::FixedValue
        | ErrorKind::PatternValue
        | ErrorKind::PrimitiveValue
        | ErrorKind::MaxLength
        | ErrorKind::MinValue
        | ErrorKind::MaxValue => IssueType::Value,
        ErrorKind::FhirpathConstraint | ErrorKind::Questionnaire => IssueType::Invariant,
        // A known extension outside its declared context (#615): invalid
        // content by placement, not a structural malformation.
        ErrorKind::ExtensionContext => IssueType::Invalid,
        // A reference to a resource type the element does not allow
        // (#3612): well-formed content that breaks a rule of the element.
        ErrorKind::ReferenceTarget => IssueType::Invalid,
        ErrorKind::TerminologyBinding => IssueType::CodeInvalid,
        ErrorKind::UnknownSchema | ErrorKind::UnknownProfile => IssueType::NotSupported,
        // Everything structural: unknown-element, shape, cardinality,
        // slicing, choices, wrong container type.
        ErrorKind::UnknownElement
        | ErrorKind::NotArray
        | ErrorKind::NotSingular
        | ErrorKind::Type
        | ErrorKind::Excluded
        | ErrorKind::Min
        | ErrorKind::Max
        | ErrorKind::SliceCardinality
        | ErrorKind::SliceUnmatched
        | ErrorKind::SliceOrder
        | ErrorKind::Choice
        | ErrorKind::ChoiceExcluded
        | ErrorKind::EmptyObject
        | ErrorKind::EmptyArray => IssueType::Structure,
    };
    let severity = match error.severity {
        Severity::Error => IssueSeverity::Error,
        Severity::Warning => IssueSeverity::Warning,
    };
    Issue::new(severity, code, error.message.clone())
        .with_expression(dotted_to_fhirpath(&error.path))
}

/// Build the `$validate` OperationOutcome: the mapped issues, or the
/// canonical all-clear information issue when there are none.
pub fn validation_outcome(errors: &[ValidationError]) -> Value {
    validation_outcome_from_parts(errors, Vec::new())
}

/// Structural validator issues plus extra OperationOutcome issues (mode
/// checks). All-clear is emitted only when both are empty.
pub fn validation_outcome_from_parts(errors: &[ValidationError], extra: Vec<Issue>) -> Value {
    let mut builder = OperationOutcomeBuilder::new();
    if errors.is_empty() && extra.is_empty() {
        builder = builder.information(IssueType::Informational, "Validation successful");
    } else {
        for error in errors {
            builder = builder.add_issue(to_outcome_issue(error));
        }
        for issue in extra {
            builder = builder.add_issue(issue);
        }
    }
    builder.build()
}

/// Whether any issue is error severity (drives `$validate` reporting and
/// enforce-mode rejection).
pub fn has_errors(errors: &[ValidationError]) -> bool {
    errors.iter().any(|e| e.severity == Severity::Error)
}

#[async_trait]
impl helios_persistence::core::IngestValidator for ValidationService {
    async fn check(
        &self,
        tenant_id: &str,
        fhir_version: FhirVersion,
        resource_type: &str,
        resource: &Value,
    ) -> Result<(), Value> {
        match self
            .check_write(tenant_id, fhir_version, resource_type, resource)
            .await
        {
            Ok(()) => Ok(()),
            Err(RestError::ValidationFailed { outcome }) => Err(outcome),
            Err(e) => Err(json!({
                "resourceType": "OperationOutcome",
                "issue": [{
                    "severity": "error",
                    "code": "processing",
                    "diagnostics": e.to_string()
                }]
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct RecordingRemote {
        calls: Mutex<Vec<(String, String)>>,
        verdict: bool,
        fail: bool,
    }

    #[async_trait]
    impl TerminologyProvider for RecordingRemote {
        async fn validate_code(
            &self,
            value_set: &str,
            coded: &CodedValue,
        ) -> Result<bool, TerminologyError> {
            let token = match coded {
                CodedValue::Code(c) => c.clone(),
                other => format!("{other:?}"),
            };
            self.calls
                .lock()
                .expect("lock")
                .push((value_set.to_string(), token));
            if self.fail {
                return Err(TerminologyError("hts down".into()));
            }
            Ok(self.verdict)
        }
    }

    fn tiered(remote: RecordingRemote) -> (TieredTerminologyProvider, Arc<RecordingRemote>) {
        let remote = Arc::new(remote);
        let offline = Arc::new(OfflineTerminology {
            packages: Vec::new(),
            core: Some(helios_fhir_validator::core_terminology(FhirVersion::R4)),
        });
        (
            TieredTerminologyProvider::new(
                offline,
                Arc::clone(&remote) as Arc<dyn TerminologyProvider>,
            ),
            remote,
        )
    }

    #[tokio::test]
    async fn tiered_answers_core_enums_without_hts() {
        let (tx, remote) = tiered(RecordingRemote {
            calls: Mutex::new(Vec::new()),
            verdict: false,
            fail: false,
        });
        let vs = "http://hl7.org/fhir/ValueSet/administrative-gender";
        assert!(
            tx.validate_code(vs, &CodedValue::Code("male".into()))
                .await
                .unwrap()
        );
        assert!(
            !tx.validate_code(vs, &CodedValue::Code("masculino".into()))
                .await
                .unwrap()
        );
        assert!(
            remote.calls.lock().unwrap().is_empty(),
            "core pack hit/miss must not call HTS"
        );
    }

    #[tokio::test]
    async fn tiered_falls_through_to_hts_for_unembedded_valueset() {
        let (tx, remote) = tiered(RecordingRemote {
            calls: Mutex::new(Vec::new()),
            verdict: true,
            fail: false,
        });
        let vs = "https://atrius.in/fhir/ValueSet/atrius-in-composition-section-codes";
        assert!(
            tx.validate_code(vs, &CodedValue::Code("422843007".into()))
                .await
                .unwrap()
        );
        let calls = remote.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, vs);
        assert_eq!(calls[0].1, "422843007");
    }

    #[tokio::test]
    async fn tiered_propagates_hts_errors() {
        let (tx, _) = tiered(RecordingRemote {
            calls: Mutex::new(Vec::new()),
            verdict: true,
            fail: true,
        });
        let err = tx
            .validate_code(
                "http://hl7.org/fhir/ValueSet/marital-status",
                &CodedValue::Code("M".into()),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("hts down"), "{err}");
    }

    fn demo_package(root: &std::path::Path) {
        let dir = root.join("example.term").join("1.0.0");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("package.json"),
            r#"{"name":"example.term","version":"1.0.0","fhirVersions":["4.0.1"]}"#,
        )
        .unwrap();
        std::fs::write(
            dir.join("ValueSet-demo.json"),
            r#"{
                "resourceType":"ValueSet",
                "url":"https://atrius.in/fhir/ValueSet/atrius-in-demo",
                "version":"0.1.0",
                "name":"AtriusInDemo",
                "compose":{"include":[{
                    "system":"https://atrius.in/fhir/CodeSystem/demo",
                    "concept":[{"code":"in-set","display":"In set"}]
                }]}
            }"#,
        )
        .unwrap();
        std::fs::write(
            dir.join("ValueSet-filter.json"),
            r#"{
                "resourceType":"ValueSet",
                "url":"https://atrius.in/fhir/ValueSet/needs-filter",
                "version":"0.1.0",
                "name":"NeedsFilter",
                "compose":{"include":[{
                    "system":"http://snomed.info/sct",
                    "filter":[{"property":"concept","op":"is-a","value":"404684003"}]
                }]}
            }"#,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn package_code_is_answered_offline_and_a_filter_goes_to_hts() {
        let tmp = tempfile::tempdir().unwrap();
        demo_package(tmp.path());
        let mut cfg = ValidationConfig::default();
        cfg.terminology = "tiered".to_string();
        cfg.package_cache = Some(tmp.path().display().to_string());
        cfg.terminology_packages = vec!["example.term@1.0.0".into()];
        let remote = Arc::new(RecordingRemote {
            calls: Mutex::new(Vec::new()),
            verdict: true,
            fail: false,
        });
        let service =
            ValidationService::from_config(&cfg, Some("http://127.0.0.1:9"), FhirVersion::R4)
                .unwrap();
        let offline = Arc::clone(
            service
                .offline_by_version
                .get(&FhirVersion::R4)
                .expect("R4 offline"),
        );
        let tx = TieredTerminologyProvider::new(
            offline,
            Arc::clone(&remote) as Arc<dyn TerminologyProvider>,
        );
        let demo = "https://atrius.in/fhir/ValueSet/atrius-in-demo";
        assert!(
            tx.validate_code(demo, &CodedValue::Code("in-set".into()))
                .await
                .unwrap()
        );
        assert!(
            !tx.validate_code(demo, &CodedValue::Code("out-of-set".into()))
                .await
                .unwrap()
        );
        assert!(
            remote.calls.lock().unwrap().is_empty(),
            "a package ValueSet must not call HTS"
        );
        let filter = "https://atrius.in/fhir/ValueSet/needs-filter";
        assert!(
            tx.validate_code(filter, &CodedValue::Code("404684003".into()))
                .await
                .unwrap()
        );
        assert_eq!(remote.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_r5_request_uses_r5_core_not_the_default_version() {
        let cfg = ValidationConfig::default();
        let service = ValidationService::from_config(&cfg, None, FhirVersion::R4).unwrap();
        let vs = "http://hl7.org/fhir/ValueSet/FHIR-version";
        let code = CodedValue::Code("4.0".into());
        let r4 = service.terminology_for(FhirVersion::R4).unwrap();
        assert!(!r4.validate_code(vs, &code).await.unwrap());
        #[cfg(feature = "R5")]
        {
            let r5 = service.terminology_for(FhirVersion::R5).unwrap();
            assert!(r5.validate_code(vs, &code).await.unwrap());
        }
    }

    /// `Condition.category` is extensible to the core `condition-category` set,
    /// which the embedded pack expands (most v2/v3-based sets it does not).
    fn condition_category(code: &str) -> Value {
        json!({
            "resourceType": "Condition",
            "subject": { "reference": "Patient/p1" },
            "category": [{ "coding": [{
                "system": "http://terminology.hl7.org/CodeSystem/condition-category",
                "code": code
            }] }]
        })
    }

    fn binding_issues(issues: &[ValidationError]) -> Vec<&ValidationError> {
        issues
            .iter()
            .filter(|e| e.kind == ErrorKind::TerminologyBinding)
            .collect()
    }

    #[tokio::test]
    async fn extensible_bindings_are_unchecked_unless_configured() {
        let service =
            ValidationService::from_config(&ValidationConfig::default(), None, FhirVersion::R4)
                .unwrap();
        let issues = service
            .validate_resource(
                FhirVersion::R4,
                &condition_category("xyz"),
                Vec::new(),
                None,
            )
            .await;
        assert!(binding_issues(&issues).is_empty(), "{issues:?}");
    }

    #[tokio::test]
    async fn configured_extensible_bindings_warn_and_never_reject() {
        let config = ValidationConfig {
            extensible_bindings: true,
            ..Default::default()
        };
        let service = ValidationService::from_config(&config, None, FhirVersion::R4).unwrap();
        let outside = service
            .validate_resource(
                FhirVersion::R4,
                &condition_category("xyz"),
                Vec::new(),
                None,
            )
            .await;
        let found = binding_issues(&outside);
        assert_eq!(found.len(), 1, "{outside:?}");
        assert_eq!(found[0].severity, Severity::Warning);
        assert!(found[0].message.contains("condition-category"), "{found:?}");
        let inside = service
            .validate_resource(
                FhirVersion::R4,
                &condition_category("problem-list-item"),
                Vec::new(),
                None,
            )
            .await;
        assert!(binding_issues(&inside).is_empty(), "{inside:?}");
    }

    const PROBE_PROFILE: &str = "http://example.org/StructureDefinition/rest-slice-probe";

    /// A stored Observation profile with two slices REST must keep live:
    /// `category:lab`, told apart only by a required binding (no constant), and
    /// `hasMember:obs`, told apart by `type` through `resolve()`.
    fn slice_probe_profile() -> Value {
        json!({
            "resourceType": "StructureDefinition",
            "id": "rest-slice-probe",
            "url": PROBE_PROFILE,
            "name": "RestSliceProbe",
            "status": "active",
            "kind": "resource",
            "abstract": false,
            "type": "Observation",
            "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Observation",
            "derivation": "constraint",
            "differential": { "element": [
                { "id": "Observation", "path": "Observation" },
                {
                    "id": "Observation.category", "path": "Observation.category",
                    "slicing": { "discriminator": [{ "type": "value", "path": "$this" }],
                                 "rules": "open" }
                },
                {
                    "id": "Observation.category:lab", "path": "Observation.category",
                    "sliceName": "lab", "min": 1, "max": "1",
                    "type": [{ "code": "CodeableConcept" }],
                    "binding": { "strength": "required",
                                 "valueSet": "http://hl7.org/fhir/ValueSet/observation-category" }
                },
                {
                    "id": "Observation.hasMember", "path": "Observation.hasMember",
                    "slicing": { "discriminator": [{ "type": "type", "path": "resolve()" }],
                                 "rules": "open" }
                },
                {
                    "id": "Observation.hasMember:obs", "path": "Observation.hasMember",
                    "sliceName": "obs", "min": 1,
                    "type": [{ "code": "Reference", "targetProfile":
                        ["http://hl7.org/fhir/StructureDefinition/Observation"] }]
                }
            ] }
        })
    }

    /// An Observation claiming the probe profile, with one category coded as
    /// `category` and one `hasMember` pointing at a contained resource of
    /// `member_type`.
    fn slice_probe_instance(category: &str, member_type: &str) -> Value {
        let mut member = json!({ "resourceType": member_type, "id": "m1" });
        if member_type == "Observation" {
            member["status"] = json!("final");
            member["code"] = json!({ "text": "member" });
        }
        json!({
            "resourceType": "Observation",
            "meta": { "profile": [PROBE_PROFILE] },
            "contained": [member],
            "status": "final",
            "code": { "text": "probe" },
            "category": [{ "coding": [{
                "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                "code": category
            }] }],
            "hasMember": [{ "reference": "#m1" }]
        })
    }

    /// The `slice-cardinality` issues, as `(path, message)`.
    async fn slice_cardinality(service: &ValidationService, resource: &Value) -> Vec<String> {
        service
            .validate_resource(FhirVersion::R4, resource, Vec::new(), Some("t1"))
            .await
            .into_iter()
            .filter(|e| e.kind == ErrorKind::SliceCardinality)
            .map(|e| e.path)
            .collect()
    }

    /// Guards the fork decision that `resolve()` and required-binding slice
    /// matchers stay on in REST (see `docs/clinical-reasoning/upstream-merge.md`,
    /// "Slice matchers"). A merge that takes upstream's gated `build_match` and
    /// leaves `upsert_stored_profile` on `convert(sd)`, or stops passing
    /// `slice_terminology` / `slice_binding_version`, silently drops the
    /// matchers: the slices lose their `min` and every case below passes as
    /// valid. Only a live matcher reports the out-of-slice items.
    #[tokio::test]
    async fn stored_profiles_keep_resolve_and_required_binding_slice_matchers() {
        let service =
            ValidationService::from_config(&ValidationConfig::default(), None, FhirVersion::R4)
                .unwrap();
        service.upsert_stored_profile("t1", FhirVersion::R4, &slice_probe_profile());

        let valid = slice_probe_instance("laboratory", "Observation");
        assert_eq!(
            slice_cardinality(&service, &valid).await,
            Vec::<String>::new(),
            "both slices are filled"
        );

        let not_in_value_set = slice_probe_instance("not-a-category", "Observation");
        assert_eq!(
            slice_cardinality(&service, &not_in_value_set).await,
            vec!["Observation.category".to_string()],
            "the binding matcher must judge the code against the ValueSet"
        );

        let wrong_member = slice_probe_instance("laboratory", "Patient");
        assert_eq!(
            slice_cardinality(&service, &wrong_member).await,
            vec!["Observation.hasMember".to_string()],
            "the resolve() matcher must judge the referenced resource's type"
        );
    }

    #[test]
    fn from_config_tiered_requires_server() {
        let mut cfg = ValidationConfig::default();
        cfg.terminology = "tiered".to_string();
        match ValidationService::from_config(&cfg, None, FhirVersion::R4) {
            Ok(_) => panic!("expected error when HFS_TERMINOLOGY_SERVER is unset"),
            Err(err) => assert!(err.contains("HFS_TERMINOLOGY_SERVER"), "{err}"),
        }
    }
}

#[cfg(test)]
mod large_resource_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    fn patient(contacts: usize) -> Value {
        let contacts: Vec<_> = (0..contacts)
            .map(|i| {
                json!({
                    "name": {"family": format!("c{i}"), "given": ["a"]},
                    "telecom": [{"system": "phone", "value": "555"}],
                    "address": {"line": ["1 Main St"], "city": "X"},
                    "period": {"start": "2020-01-01"}
                })
            })
            .collect();
        json!({"resourceType": "Patient", "contact": contacts})
    }

    /// The configured budget reaches the evaluator: a resource that runs it
    /// out is reported invalid, with the constraints that did not run.
    #[tokio::test]
    async fn a_resource_that_runs_out_the_constraint_budget_is_an_error() {
        let config = ValidationConfig {
            constraint_budget_ms: 1,
            ..Default::default()
        };
        let service = ValidationService::from_config(&config, None, FhirVersion::R4)
            .expect("validation service from config");
        let issues = service
            .validate_resource(FhirVersion::R4, &patient(3000), Vec::new(), None)
            .await;

        assert!(has_errors(&issues), "{issues:?}");
        assert!(
            issues.iter().any(|issue| {
                issue.path == "Patient"
                    && issue
                        .message
                        .contains("FHIRPath constraints were not evaluated")
                    && issue.message.contains("(1 ms)")
            }),
            "{issues:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn only_a_large_resource_leaves_the_worker() {
        assert!(!runs_off_the_async_workers(&patient(10)));
        assert!(runs_off_the_async_workers(&patient(1000)));
    }

    #[tokio::test]
    async fn nothing_leaves_a_current_thread_runtime() {
        assert!(!runs_off_the_async_workers(&patient(1000)));
    }

    /// With one worker, a task validating a large resource used to be the
    /// only thing that worker did until it finished (#3207). Another task
    /// now keeps running meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn other_tasks_run_while_a_large_resource_is_validated() {
        let service = Arc::new(ValidationService::new());
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker = tokio::spawn({
            let ticks = Arc::clone(&ticks);
            async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        let resource = patient(1500);
        let (issues, took, ticked) = tokio::spawn({
            let ticks = Arc::clone(&ticks);
            async move {
                let before = ticks.load(Ordering::Relaxed);
                let started = Instant::now();
                let issues = service
                    .validate_resource(FhirVersion::R4, &resource, Vec::new(), None)
                    .await;
                let took = started.elapsed();
                (issues, took, ticks.load(Ordering::Relaxed) - before)
            }
        })
        .await
        .unwrap();
        ticker.abort();

        assert_eq!(issues, vec![], "the resource is valid");
        assert!(
            took < Duration::from_millis(20) || ticked > 0,
            "no other task ran in the {took:?} the validation took"
        );
    }
}

#[cfg(test)]
mod remote_terminology_redaction_tests {
    use super::*;

    /// A terminology-server failure reaches the client in the validation
    /// OperationOutcome, so its message must not carry the configured URL's
    /// credentials or query (#2149).
    fn assert_redacted(message: &str, host: &str) {
        assert!(!message.contains("SECRET"), "credential leaked: {message}");
        assert!(message.contains(host), "host missing: {message}");
    }

    #[tokio::test]
    async fn unreachable_server_error_omits_the_url_credentials() {
        // Port 1 on loopback refuses the connection immediately.
        let provider = RemoteTerminologyProvider::new(
            "http://tx:PASS-SECRET@127.0.0.1:1?token=QUERY-SECRET".to_string(),
            Duration::from_secs(5),
        );
        let err = provider
            .validate_code(
                "http://hl7.org/fhir/ValueSet/administrative-gender",
                &CodedValue::Code("male".to_string()),
            )
            .await
            .expect_err("nothing listens on port 1");
        assert_redacted(&err.0, "127.0.0.1:1");
    }

    #[tokio::test]
    async fn error_status_message_omits_the_url_credentials() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app =
            axum::Router::new().fallback(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE });
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let provider = RemoteTerminologyProvider::new(
            format!("http://tx:PASS-SECRET@{addr}/fhir"),
            Duration::from_secs(5),
        );
        let err = provider
            .validate_code(
                "http://hl7.org/fhir/ValueSet/administrative-gender",
                &CodedValue::Code("male".to_string()),
            )
            .await
            .expect_err("the server answers 503");
        // The shared client reports status without repeating the configured
        // URL, so there is no host to redact — only that credentials stayed
        // out of the message (#2149).
        assert!(!err.0.contains("SECRET"), "credential leaked: {}", err.0);
        assert!(err.0.contains("503"), "{}", err.0);
    }

    #[tokio::test]
    async fn a_redirect_to_another_origin_is_not_followed() {
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let other = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "resourceType": "Parameters",
                "parameter": [{"name": "result", "valueBoolean": true}]
            })))
            .mount(&other)
            .await;
        let location = format!("{}/elsewhere", other.uri());
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(307).insert_header("Location", location.as_str()))
            .mount(&server)
            .await;

        let provider = RemoteTerminologyProvider::new(server.uri(), Duration::from_secs(5));
        let coded = CodedValue::Code("male".to_string());
        let value_set = "http://hl7.org/fhir/ValueSet/administrative-gender";
        for _ in 0..2 {
            let err = provider
                .validate_code(value_set, &coded)
                .await
                .expect_err("the redirect is not followed");
            assert!(err.0.contains("307"), "{}", err.0);
        }

        assert_eq!(other.received_requests().await.unwrap().len(), 0);
        // The refusal is not cached as a verdict.
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}

#[cfg(test)]
mod remote_terminology_response_limit_tests {
    use super::*;

    const VALUE_SET: &str = "http://hl7.org/fhir/ValueSet/administrative-gender";

    fn male() -> CodedValue {
        CodedValue::Code("male".to_string())
    }

    fn cap(configured: u64) -> u64 {
        helios_terminology_client::VALIDATE_CODE_MAX_RESPONSE_BYTES.min(configured)
    }

    #[test]
    fn the_limit_never_exceeds_the_configured_terminology_limit() {
        let one_mib = helios_terminology_client::VALIDATE_CODE_MAX_RESPONSE_BYTES;
        assert_eq!(cap(64 * 1024 * 1024), one_mib);
        assert_eq!(cap(u64::MAX), one_mib);
        assert_eq!(cap(4096), 4096);
    }

    #[tokio::test]
    async fn a_body_declared_above_the_limit_fails_the_check() {
        helios_terminology_client::clear_caches();
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let answer = json!({
            "resourceType": "Parameters",
            "parameter": [{"name": "result", "valueBoolean": true}]
        });
        let length = serde_json::to_vec(&answer).unwrap().len() as u64;
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(200).set_body_json(answer))
            .mount(&server)
            .await;

        let mut provider = RemoteTerminologyProvider::new(server.uri(), Duration::from_secs(5));
        assert!(
            provider.max_response_bytes()
                <= helios_terminology_client::VALIDATE_CODE_MAX_RESPONSE_BYTES
        );

        provider.set_max_response_bytes(length - 1);
        let err = provider
            .validate_code(VALUE_SET, &male())
            .await
            .expect_err("the body is above the limit");
        assert!(
            err.0
                .contains(&format!("larger than the {}-byte limit", length - 1)),
            "{}",
            err.0
        );
        assert!(err.0.contains("$validate-code"), "{}", err.0);

        provider.set_max_response_bytes(length);
        assert!(provider.validate_code(VALUE_SET, &male()).await.unwrap());
    }

    /// Serves one connection: answers `200` with a chunked body, without a
    /// `Content-Length`, of up to `total` bytes of JSON whitespace. The handle
    /// yields how many body bytes were written before the peer closed the
    /// connection.
    async fn chunked_body_server(total: usize) -> (String, tokio::task::JoinHandle<usize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = socket.read(&mut buffer).await.unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/fhir+json\r\n\
                        Transfer-Encoding: chunked\r\n\r\n";
            socket.write_all(head.as_bytes()).await.unwrap();

            const CHUNK: usize = 16 * 1024;
            let mut frame = format!("{CHUNK:x}\r\n").into_bytes();
            frame.resize(frame.len() + CHUNK, b' ');
            frame.extend_from_slice(b"\r\n");
            let mut sent = 0;
            while sent < total {
                if socket.write_all(&frame).await.is_err() {
                    return sent;
                }
                sent += CHUNK;
            }
            let _ = socket.write_all(b"0\r\n\r\n").await;
            sent
        });
        (uri, handle)
    }

    #[tokio::test]
    async fn a_streamed_body_is_dropped_once_it_passes_the_limit() {
        helios_terminology_client::clear_caches();
        const STREAMED_BODY_BYTES: usize = 32 * 1024 * 1024;

        let (uri, served) = chunked_body_server(STREAMED_BODY_BYTES).await;
        let provider = RemoteTerminologyProvider::new(uri, Duration::from_secs(30));
        let limit = provider.max_response_bytes();
        assert!(limit <= helios_terminology_client::VALIDATE_CODE_MAX_RESPONSE_BYTES);

        let err = provider
            .validate_code("http://example.org/ValueSet/streamed-over-limit", &male())
            .await
            .expect_err("the body is above the limit");

        assert!(
            err.0
                .contains(&format!("larger than the {limit}-byte limit")),
            "{}",
            err.0
        );
        let sent = served.await.unwrap();
        assert!(sent < STREAMED_BODY_BYTES, "the whole body was read");
    }
}

#[cfg(test)]
mod slice_binding_tests {
    use super::*;

    const PROFILE: &str = "http://example.org/StructureDefinition/lab-observation";

    /// An Observation profile whose `category` slice `lab` (1..*) is told
    /// apart only by the required `observation-category` binding.
    fn lab_observation_profile() -> Value {
        json!({
            "resourceType": "StructureDefinition",
            "id": "lab-observation",
            "url": PROFILE,
            "name": "LabObservation",
            "status": "active",
            "kind": "resource",
            "abstract": false,
            "type": "Observation",
            "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Observation",
            "derivation": "constraint",
            "differential": { "element": [
                { "id": "Observation", "path": "Observation" },
                { "id": "Observation.category", "path": "Observation.category",
                  "slicing": { "discriminator": [{ "type": "value", "path": "$this" }],
                               "rules": "open" } },
                { "id": "Observation.category:lab", "path": "Observation.category",
                  "sliceName": "lab", "min": 1,
                  "type": [{ "code": "CodeableConcept" }],
                  "binding": { "strength": "required",
                               "valueSet": "http://hl7.org/fhir/ValueSet/observation-category" } }
            ] }
        })
    }

    fn observation(category_code: &str) -> Value {
        json!({
            "resourceType": "Observation",
            "status": "final",
            "code": { "text": "probe" },
            "category": [{ "coding": [{
                "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                "code": category_code
            }] }]
        })
    }

    async fn slice_issues(code: &str) -> Vec<ValidationError> {
        let service = ValidationService::new();
        service.upsert_stored_profile("t", FhirVersion::R4, &lab_observation_profile());
        service
            .validate_resource(
                FhirVersion::R4,
                &observation(code),
                vec![PROFILE.to_string()],
                Some("t"),
            )
            .await
            .into_iter()
            .filter(|issue| issue.kind == helios_fhir_validator::ErrorKind::SliceCardinality)
            .collect()
    }

    /// A stored profile that slices by a required binding sorts items with the
    /// core value set for the request's version: a code in the set fills the
    /// slice, a code outside it leaves the slice short of its minimum.
    #[tokio::test]
    async fn a_stored_required_binding_slice_uses_the_core_value_set() {
        assert_eq!(slice_issues("laboratory").await, vec![]);
        let short = slice_issues("not-in-the-value-set").await;
        assert_eq!(short.len(), 1, "{short:?}");
    }
}

#[cfg(test)]
mod value_bound_tests {
    use super::*;
    use helios_fhir_validator::ErrorKind;

    const PROFILE: &str = "http://example.org/StructureDefinition/bounded-patient";

    /// A Patient profile that bounds a name's length, the birth date and the
    /// number of births.
    fn bounded_patient_profile() -> Value {
        json!({
            "resourceType": "StructureDefinition",
            "id": "bounded-patient",
            "url": PROFILE,
            "name": "BoundedPatient",
            "status": "active",
            "kind": "resource",
            "abstract": false,
            "type": "Patient",
            "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Patient",
            "derivation": "constraint",
            "differential": { "element": [
                { "id": "Patient", "path": "Patient" },
                { "id": "Patient.name.family", "path": "Patient.name.family", "maxLength": 5 },
                { "id": "Patient.birthDate", "path": "Patient.birthDate",
                  "minValueDate": "1900-01-01" },
                { "id": "Patient.multipleBirth[x]", "path": "Patient.multipleBirth[x]",
                  "type": [{ "code": "integer" }], "maxValueInteger": 9 }
            ] }
        })
    }

    /// Each bound a stored profile sets is reported as a `value` issue.
    #[tokio::test]
    async fn a_stored_profile_reports_its_bounds_as_value_issues() {
        let service = ValidationService::new();
        service.upsert_stored_profile("t", FhirVersion::R4, &bounded_patient_profile());
        let patient = json!({
            "resourceType": "Patient",
            "name": [{ "family": "Abcdef" }],
            "birthDate": "1899-12-31",
            "multipleBirthInteger": 10
        });
        let issues = service
            .validate_resource(
                FhirVersion::R4,
                &patient,
                vec![PROFILE.to_string()],
                Some("t"),
            )
            .await;

        for kind in [
            ErrorKind::MaxLength,
            ErrorKind::MinValue,
            ErrorKind::MaxValue,
        ] {
            let issue = issues
                .iter()
                .find(|issue| issue.kind == kind)
                .unwrap_or_else(|| panic!("no {kind:?} issue in {issues:?}"));
            assert_eq!(to_outcome_issue(issue).code, IssueType::Value, "{kind:?}");
        }
    }
}

#[cfg(test)]
mod stored_profile_tests {
    use super::*;

    const TENANT: &str = "t1";
    const PROFILE: &str = "http://example.org/StructureDefinition/birthdate-required";

    fn invalid_patient() -> Value {
        json!({"resourceType": "Patient", "birthDate": "not-a-date", "gender": 5})
    }

    fn permissive_patient(url: &str, name: &str) -> Value {
        json!({
            "resourceType": "StructureDefinition",
            "id": "shadow",
            "url": url,
            "name": name,
            "status": "active",
            "kind": "resource",
            "abstract": false,
            "type": "Patient",
            "derivation": "specialization",
            "differential": {"element": [
                {"id": "Patient", "path": "Patient"},
                {"id": "Patient.birthDate", "path": "Patient.birthDate",
                 "type": [{"code": "string"}]},
                {"id": "Patient.gender", "path": "Patient.gender",
                 "type": [{"code": "integer"}]}
            ]}
        })
    }

    async fn issues_for(service: &ValidationService, resource: &Value) -> Vec<ValidationError> {
        service
            .validate_resource(FhirVersion::R4, resource, Vec::new(), Some(TENANT))
            .await
    }

    /// A stored StructureDefinition whose `name` is a core resource name does
    /// not replace the core schema of that name.
    #[tokio::test]
    async fn a_profile_named_like_a_core_type_does_not_replace_it() {
        let service = ValidationService::new();
        assert!(has_errors(&issues_for(&service, &invalid_patient()).await));

        service.upsert_stored_profile(
            TENANT,
            FhirVersion::R4,
            &permissive_patient(
                "https://example.invalid/StructureDefinition/anything",
                "Patient",
            ),
        );

        let issues = issues_for(&service, &invalid_patient()).await;
        assert!(has_errors(&issues), "{issues:?}");
        assert!(
            issues.iter().any(|issue| issue.path == "Patient.birthDate"),
            "{issues:?}"
        );
    }

    /// A stored StructureDefinition whose `url` is a core canonical, or a bare
    /// core name, is not registered.
    #[tokio::test]
    async fn a_profile_with_a_core_url_is_not_registered() {
        for url in ["http://hl7.org/fhir/StructureDefinition/Patient", "Patient"] {
            let service = ValidationService::new();
            service.upsert_stored_profile(
                TENANT,
                FhirVersion::R4,
                &permissive_patient(url, "Shadow"),
            );

            let overlay_hit = service
                .tenant_overlay(Some(TENANT), FhirVersion::R4)
                .and_then(|overlay| overlay.resolve(url));
            assert!(overlay_hit.is_none(), "{url} was registered");

            let issues = issues_for(&service, &invalid_patient()).await;
            assert!(has_errors(&issues), "{url}: {issues:?}");
        }
    }

    /// A stored profile is still applied when a resource claims its canonical
    /// url, and is reachable under that url only.
    #[tokio::test]
    async fn a_profile_is_resolved_by_its_canonical_url() {
        let service = ValidationService::new();
        service.upsert_stored_profile(
            TENANT,
            FhirVersion::R4,
            &json!({
                "resourceType": "StructureDefinition",
                "id": "birthdate-required",
                "url": PROFILE,
                "name": "BirthDateRequired",
                "status": "active",
                "kind": "resource",
                "abstract": false,
                "type": "Patient",
                "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Patient",
                "derivation": "constraint",
                "differential": {"element": [
                    {"id": "Patient", "path": "Patient"},
                    {"id": "Patient.birthDate", "path": "Patient.birthDate", "min": 1}
                ]}
            }),
        );

        let overlay = service
            .tenant_overlay(Some(TENANT), FhirVersion::R4)
            .expect("tenant overlay");
        assert!(overlay.resolve(PROFILE).is_some());
        assert!(overlay.resolve("BirthDateRequired").is_none());

        let plain = json!({"resourceType": "Patient"});
        assert!(!has_errors(&issues_for(&service, &plain).await));

        let claiming = json!({"resourceType": "Patient", "meta": {"profile": [PROFILE]}});
        let issues = issues_for(&service, &claiming).await;
        assert!(has_errors(&issues), "{issues:?}");
    }

    /// Serves whatever `definitions` holds, on one page.
    #[derive(Default)]
    struct MutableSource {
        definitions: std::sync::Mutex<Vec<Value>>,
    }

    #[async_trait]
    impl StoredProfileSource for MutableSource {
        async fn page(
            &self,
            _tenant: &str,
            _version: FhirVersion,
            _cursor: Option<String>,
        ) -> Result<StoredProfilePage, String> {
            Ok(StoredProfilePage {
                definitions: self.definitions.lock().unwrap().clone(),
                next: None,
            })
        }
    }

    fn birthdate_required() -> Value {
        json!({
            "resourceType": "StructureDefinition",
            "id": "birthdate-required",
            "url": PROFILE,
            "name": "BirthdateRequired",
            "status": "active",
            "kind": "resource",
            "abstract": false,
            "type": "Patient",
            "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Patient",
            "derivation": "constraint",
            "differential": {"element": [
                {"id": "Patient", "path": "Patient"},
                {"id": "Patient.birthDate", "path": "Patient.birthDate", "min": 1}
            ]}
        })
    }

    /// A load that ran within the settle time of a change is repeated once
    /// that time has passed, so a storage read that trailed the change (here
    /// a purge that names no id) does not stand.
    #[tokio::test]
    async fn a_load_soon_after_a_change_is_repeated_when_storage_has_settled() {
        let source = Arc::new(MutableSource::default());
        *source.definitions.lock().unwrap() = vec![birthdate_required()];
        let service = ValidationService {
            profile_settle: Duration::from_millis(200),
            ..Default::default()
        };
        service.attach_profile_source(source.clone());
        let claiming = json!({"resourceType": "Patient", "meta": {"profile": [PROFILE]}});
        assert!(has_errors(&issues_for(&service, &claiming).await));

        // Purged, but the source still returns the definition for a while.
        service.reset_stored_profiles(TENANT);
        assert!(has_errors(&issues_for(&service, &claiming).await));

        source.definitions.lock().unwrap().clear();
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert!(!has_errors(&issues_for(&service, &claiming).await));
    }
}
