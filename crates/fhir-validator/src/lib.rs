//! # helios-fhir-validator
//!
//! FHIR resource validation for the Helios FHIR server, built on the
//! [FHIR Schema](https://fhir-schema.github.io/fhir-schema/) approach: a
//! JSON-Schema-like, differential-by-design compiled form of FHIR
//! StructureDefinitions, validated via **cooperative schema sets** rather
//! than snapshot flattening.
//!
//! ## Quick start
//!
//! ```
//! use helios_fhir_validator::{FhirSchema, SchemaRegistry, ValidationOptions, Validator};
//! use std::sync::Arc;
//!
//! let mut registry = SchemaRegistry::new();
//! registry.insert_named(
//!     "string",
//!     serde_json::from_str::<FhirSchema>(r#"{ "kind": "primitive-type" }"#).unwrap(),
//! );
//! registry.insert_named(
//!     "Patient",
//!     serde_json::from_str::<FhirSchema>(
//!         r#"{ "kind": "resource", "type": "Patient", "elements": { "resourceType": {"type": "string"}, "status": {"type": "string"} } }"#,
//!     )
//!     .unwrap(),
//! );
//!
//! let validator = Validator::new(Arc::new(registry));
//! let resource = serde_json::json!({ "resourceType": "Patient", "status": "active" });
//! let outcome = validator.validate_sync(&resource, &ValidationOptions::default());
//! assert!(outcome.errors.is_empty());
//! ```
//!
//! The engine walks raw `serde_json::Value` — deliberately, since the typed
//! `helios-fhir` models deserialize leniently and cannot surface unknown
//! elements. Structural validation is pure and synchronous; FHIRPath
//! constraints and terminology bindings are collected as [`Deferred`]
//! obligations for an async effects pass.
//!
//! The behavioral contract is the vendored FHIR Schema conformance suite in
//! `tests/fixtures/upstream/` (exact ordered error matching), plus Helios
//! extended fixtures in `tests/fixtures/extended/`.
//!
//! ## Current limitations (hardening backlog)
//!
//! - Slice matchers: `pattern` (both FHIR `value` and `pattern` discriminators
//!   compile to it), `type`, `profile`, `binding`, `exists`, and
//!   `extension('url')` paths are evaluated (`engine/slicing.rs`). A pattern
//!   path through a repeating element matches when one array item does.
//!   `resolve()` follows References in the instance (`contained`, Bundle
//!   entries) and in `ValidationOptions::resolution_resources` (store prefetch
//!   from REST). An unresolved reference does not match. The engine never hits
//!   storage itself. `binding` comes from a `value`/`pattern` discriminator
//!   whose slice has a required binding and no constant (the R5/R6 definition;
//!   FHIR has no binding discriminator type). `type`, `profile`, and `binding`
//!   paths may step through `extension('url')`. An R5/R6 `position` discriminator
//!   (`$this`) becomes a `position` matcher with the slice's index range, derived
//!   from `min = max` on every slice but the last. A binding matcher that names a
//!   ValueSet canonical
//!   expands against `ValidationOptions::slice_terminology` (package layers,
//!   then core). With only `slice_binding_version` set, the walk uses that
//!   version's embedded core pack. A slice whose ValueSet no layer can expand,
//!   or that a terminology source cannot judge for an item, does not enforce
//!   `min` (a short count proves nothing); `max` still applies. A choice key
//!   names the type (`valueQuantity` is a Quantity whatever it carries). A
//!   profile the resolver does not know leaves the slice undecided the same
//!   way, and a constraining profile slice matches only a resource that
//!   validates against that profile. `ConvertOptions` defaults both
//!   `resolve_matchers` and `binding_matchers` on.
//!   HFS write/`$validate` passes the request
//!   version's offline terminology. Mixed-kind discriminator sets AND as
//!   `type: "all"`. `resolve()` is in-scope plus optional store prefetch.
//! - `refers` (reference target types) is enforced only where the reference
//!   names its target type (`Type/id`, an absolute URL ending in one, or
//!   `Reference.type`). `canonical` targets, and whether the target exists
//!   or conforms to a target *profile*, are not checked.
//! - `minValue[x]` / `maxValue[x]` report only when the order is certain.
//!   Dates of different precision that agree as far as both go, date-times in
//!   different time zones, and Quantities with a `comparator` or another unit
//!   than the bound are not compared (`engine/bounds.rs`).
//! - `extensible`-strength bindings warn when
//!   `EffectHandlers::check_extensible_bindings` is set (HFS:
//!   `HFS_VALIDATION_EXTENSIBLE_BINDINGS`); only `required` is checked by
//!   default. Offline, only ValueSets a package layer or the core pack expands
//!   are judged; most v2/v3-based core sets are not in the pack and pass.
//! - Constraint evaluation uses per-node invariant evaluation (see
//!   `fhirpath_effects`); `%resource`/`%rootResource`/`%context` resolve to
//!   the root resource, so invariants relying on
//!   nested-resource `%resource` semantics can misfire (helios-fhirpath
//!   limitation; see `fhirpath_effects`).
//! - Schema sets are assembled per node without cross-resource memoization;
//!   structural validation of a typical Patient measures ~300µs in debug
//!   builds (see `tests/pack_smoke.rs`), so this has not been worth it yet.
//! - Core extension definitions (`extension-definitions.json`) are not in
//!   the vendored spec bundles, so pack profiles whose `extensions` sugar
//!   references core extension URLs report `unknown-schema` when exercised.

pub mod converter;
pub mod editor;
pub mod effects;
pub mod engine;
pub mod packages;
pub mod packs;
pub mod resolver;
pub mod schema;
pub mod terminology;

#[cfg(feature = "fhirpath")]
pub mod fhirpath_effects;

pub use editor::{
    Addable, AddableKind, ElementChild, Path, Present, Step, add_element, add_extension, addable,
    choose_type, element_children, node_at, path_from_string, path_to_string, present_children,
    remove_at, schema_at, set_value,
};
pub use effects::{
    CodedValue, ConstraintEvaluator, ConstraintOutcome, Deferred, DeferredConstraint,
    EffectHandlers, TerminologyError, TerminologyProvider,
};
pub use engine::{
    ErrorKind, Severity, SyncOutcome, UnknownProfilePolicy, ValidationError, ValidationOptions,
    Validator, dotted_to_fhirpath,
};
pub use packages::{
    BoundSource, ExpandedValueSet, MaterializeReport, OfflineTerminology, PackageCache,
    PackageError, PackageId, PackageManifest, PackageRef, PackageReport, PackageTerminology,
    ResolvedPackage, ScannedPackage, SkippedValueSet, TerminologyCode, TerminologyReport,
    fhir_version_for_package, materialize_package, materialize_package_layers, materialize_tgz,
    resolve_packages, scan_package_dir, terminology_layers,
};
pub use resolver::{CompositeResolver, SchemaRegistry, SchemaResolver, strip_canonical_version};
pub use schema::{Binding, Constraint, FhirSchema, Match, Slice, Slicing};
pub use terminology::{CoreTerminology, SliceTerminology, core_terminology};
