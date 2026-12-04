# Merging Helios `main` into Atrius feature branches

This guide describes how to keep **Atrius clinical-reasoning feature branches** aligned with [Helios HFS](https://github.com/HeliosSoftware/hfs) without repeating the painful merge we hit when `feat-clinical-reasoning` fell ~250 commits behind upstream.

Use it whenever you sync `upstream/main` → your fork `main` → `feat-clinical-reasoning` (or related feat branches).

There is **one** validation engine: `helios-fhir-validator`, reached through `ValidationService`. Atrius IG profiles load as listed `HFS_FHIR_PACKAGES` overlays. The `fhir-validation*` crates, `HFS_PROFILE_MANIFEST`, `ProfileValidationService`, and `enforce_profile_on_write` were removed on 1 Aug 2026 (`f257914a8`). Do not restore them on conflict. Operator config: [validation-cutover.md](../validation-cutover.md).

---

## Branch roles

| Branch | Purpose | Allowed merges |
|--------|---------|----------------|
| **`main`** | Helios sync + fork hygiene only | `upstream/main` → `main` |
| **`feat-clinical-reasoning`** (and siblings) | All Atrius product code | `main` → feat only |
| **`feat-clinical-reasoning-v2`** | Clean rebuild base (optional) | Same as feat |

**Rules**

1. Never merge `upstream/main` directly into a feature branch — always through your synced `main`.
2. Do not land Atrius feature crates on `main` (keep `main` mergeable with Helios).
3. Sync **weekly** while a feature branch is active; if you are **> ~80 commits** behind `main`, prefer a **rebuild** (see below) over a heroic merge.

---

## Weekly sync workflow

### Step 1 — Update fork `main`

```bash
git fetch upstream origin
git checkout main
git merge upstream/main
# Expect tiny diffs: .gitattributes, .gitignore, occasional generated FHIR test fixtures.
cargo build
git push origin main
```

### Step 2 — Merge `main` into the feature branch

```bash
git checkout feat-clinical-reasoning
git fetch origin
git merge origin/main
```

If Git reports conflicts, use the [conflict resolution table](#conflict-resolution-cheat-sheet) below.

### Step 3 — Verify

```bash
cargo build
cargo build -p cds-server
# Matches `.github/workflows/atrius-ci.yml`. Includes `--lib`: Helios
# PATCH-501 unit tests can merge independently of feat's three-entry
# bundle fixture (14 Sep 2026).
cargo test -p helios-rest --features R4,sqlite
# Full HTS suite, not `--lib`: Helios's instance-identity and CRUD contract
# tests are integration tests (25 Oct 2026).
cargo test -p helios-hts --features R4,sqlite
```

The Postgres and Elasticsearch persistence suites are not in the commands above
(their features are off by default). After a merge that touches
`crates/persistence/`, run them, or let `.github/workflows/atrius-docker-tests.yml`
do it (Actions → "Atrius Docker-backed persistence tests" → Run workflow). Needs Docker:

```bash
cargo test -p helios-persistence --features R4,sqlite,postgres      --no-fail-fast
cargo test -p helios-persistence --features R4,sqlite,elasticsearch --no-fail-fast
```

Optional (requires running stack):

```bash
./scripts/cds-cms165-prefetch-smoke.sh
./scripts/cds-er-chest-pain-smoke.sh
```

### Step 4 — How far behind am I?

```bash
git fetch origin
git log --oneline origin/main..HEAD | wc -l    # commits ahead (your work)
git log --oneline HEAD..origin/main | wc -l    # commits behind main — keep this small
```

| Commits behind `main` | Recommended action |
|----------------------|-------------------|
| 0–30 | Normal merge |
| 30–80 | Merge + careful conflict triage |
| **> 80** | **Rebuild** feature branch on `main` (see [Rebuild procedure](#rebuild-procedure-when-merge-is-too-painful)) |

---

## What is Atrius-only vs Helios-owned

### Atrius-only (keep yours on conflict)

These paths rarely conflict with Helios and should stay on feature branches:

```
.github/workflows/atrius-ci.yml
.github/workflows/atrius-docker-tests.yml
crates/cds-server/
crates/fhir-valueset-gen/
crates/fhir-terminology/
docs/clinical-reasoning/
docs/his/
docs/validation-cutover.md
manifests/
deploy/
scripts/cds-*.sh
scripts/cds_manifest_common.py
scripts/generate-*.py
scripts/import-*.py
scripts/run-kr-hfs.sh
scripts/setup-plandefinition-cds-catalog.sh
scripts/setup-atrius-profile-registry.sh
scripts/validate-manifest-kr-pins.sh
data/clinical-reasoning/
```

**Do not commit:** `org/opencds/**/*.class` (JVM bytecode belongs in the sidecar JAR, not git).

**Do not resurrect:** `crates/fhir-validation/`, `crates/fhir-validation-gen/`, `crates/fhir-validation-types/`, `crates/rest/src/profile_validation.rs`. Those trees are gone.

**`docs/` is gitignored upstream since Helios `#1654` (4 Nov 2026).** Helios deleted the top-level `docs/` and ignores `/docs/` entirely; their docs now live under `crates/<crate>/docs/` and `book/`. The Atrius docs (`docs/clinical-reasoning/`, `docs/his/`, `docs/validation-cutover.md`, the merge addenda, and the rest of the 196 tracked files) stay tracked in `docs/` anyway — force-add with `git add -f`. On every merge, Git's rename detection misreads the deletion as a rename into whatever crate directory Helios touched (4 Nov: `crates/persistence/`); resolve by `git checkout HEAD -- docs/` then `git add -f docs/`, and let Helios's genuine relocations (mongodb docs, UI docs, benchmark notes) merge normally.

### Helios-owned (take `main` on conflict)

Default to **Helios `main`** for shared infrastructure you did not intentionally extend:

```
crates/rest/src/handlers/bulk_*.rs
crates/rest/src/handlers/sof/
crates/rest/src/bulk_submit_*.rs
crates/rest/src/export/
crates/persistence/
crates/sof/
crates/hts/          # take main, then re-apply the HTS keep-list. Never `checkout --theirs` on sqlite/value_set.rs
crates/hfs/          # ValidationService is constructed inside helios-rest build_app
crates/fhir/src/r4.rs
crates/fhir/src/r4b.rs
crates/fhir/src/r5.rs
crates/fhir/src/r6.rs
crates/fhirpath/     # except terminology_client extensions listed below
crates/audit/
crates/subscriptions/
docker/
.github/
```

Generated FHIR models are Helios flat files (`r4.rs`, `r4b.rs`, `r5.rs`, `r6.rs`) as of 3 Dec 2026. Nothing Atrius-specific lives in them. Do not bring back `crates/fhir/src/r4/` (or `r4b/`, `r5/`, `r6/`) beside the flat file — rustc error E0761. A merge that offers both: delete the directory and take the flat file. Regeneration, when a generator change needs it, already writes the flat file. See [fhir-model-regen.md](../fhir-model-regen.md).

Taking an old feat version of these files **removes** upstream features (bulk-submit, SOF REST, FHIRPath `resolve()`, HTS import performance, etc.).

---

## Surgical integration in shared crates

After taking `main` for a conflicted shared file, re-apply only these **Atrius touch points**.

### `crates/rest`

One engine. Writes go through `ValidationService::check_write` (`HFS_VALIDATION_MODE`: `off` / `log` / `enforce`). `$validate` uses `ValidationService::validate_resource`. Atrius IG profiles are **not** a second validator; they are extra `SchemaRegistry` layers on `CompositeResolver`.

| File | Atrius change |
|------|----------------|
| `src/validation.rs` | `package_layers` from `HFS_FHIR_PACKAGES` (listed packages only; do not walk `package.json` deps) on `CompositeResolver` with the tenant overlay and embedded core pack |
| `src/config.rs` | `HFS_FHIR_PACKAGE_CACHE`, `HFS_FHIR_PACKAGES` (Helios already owns `HFS_VALIDATION_MODE`) |
| `src/state.rs` | `validation: Arc<ValidationService>` — **not** a `profile_validation` field |
| `src/handlers/create.rs` / `update.rs` / `patch.rs` | `state.validation().check_write(...)` before persist |
| `src/handlers/batch.rs` | `check_write` on batch POST/PUT/PATCH; transaction pre-flight for instance POST/PUT/PATCH and DELETE existence (missing id → 404, bundle intact). Batch and transaction PATCH decode with `bundle_patch_format` (merge-patch object or JSON Patch array), **not** Helios `decode_bundle_patch_resource` (Parameters/Binary only). Batch PUT honours `ifNoneMatch` through `check_entry_entity_tag_preconditions` + `bundle_if_none_match_gate` (`4a875313d`). Unit test `refused_methods_are_answered_per_entry_and_never_reach_storage` keeps the fork's three-entry bundle (no PATCH entry; codes `["not-supported", "value", "required"]`). Conditional URL criteria are Helios `#859` (resolved inside the transaction; do not 400 them). Take Helios `write_event::report` (including PATCH success). Do **not** take Helios's 501 PATCH-in-bundle arm. Accept Helios's delete of `handlers/subscription_event.rs` once batch no longer calls it |
| `tests/token_code_system.rs` | `in_modifier_ignores_another_systems_codes` asserts **1** `$expand` call, not Helios's 2: the fork's `helios-terminology-client` caches expansions process-wide per server + ValueSet URL, so the chained search reuses the direct search's |
| `src/handlers/validate.rs` | `$validate` `mode` enforcement (create/update/delete/profile); do not restore the deleted Atrius handler |
| `tests/validation_enforcement_tests.rs` | Write-path `HFS_VALIDATION_MODE` tests |

`check_write` **does** run on batch and transaction POST/PUT/PATCH. Transaction
DELETE of a missing instance fails the bundle. A type-level DELETE or PATCH
that already carries criteria is Helios `#859` and is not refused up front.
Bulk-submit ingest calls `IngestValidator` (`check_write`) when the worker is
wired with `ValidationService`. Do not restore the old crates.

`$validate` `mode` changes enforcement: `create` (duplicate id), `update` (id
required / not found), `delete` (id, existence, AuditEvent immutability; no
referential integrity), `profile` (ignore `meta.profile`).

Slice `type` / `profile` / `binding` / `exists` / `extension` matchers are
evaluated. Remaining limitations (not a second engine):

- `resolve()` only follows References already in the instance (`contained`,
  Bundle entries). It does not hit storage; an unresolved reference does not
  match.
- Binding discriminators do not expand a ValueSet at mark time.
- Conditional PATCH is **resolved in a batch** (one match `200`, none `404`,
  several `412`) and **in a transaction** (Helios `#859`: criteria resolve
  inside the open transaction). Keep feat `bundle_patch_format` and the
  unsupported-capability fallback to `conditional_patch`. Instance PATCH and
  Bundle instance-url PATCH are implemented; do not take Helios's 501
  PATCH-in-bundle arm.

### `crates/persistence`

| File | Atrius change |
|------|----------------|
| `src/core/schema_ledger.rs` | Named `schema_migrations` ledger; fork vs upstream integer classification |
| `src/backends/{sqlite,postgres}/schema.rs` | Dispatch by step **name**; `subscription_outbox` is `OUTBOX_STEP`; `subscription_outbox_dead_letter` is the tip step. Do not restore a pure integer `migrate_schema` loop |
| `src/backends/*/subscription_outbox.rs` | Durable outbox store (`mark_dead` / `dead_at`; claim skips dead rows; SQLite process mutex + `BEGIN IMMEDIATE` + CAS so one file cannot double-claim — not a cluster outbox) |
| `src/composite/storage.rs` | After search, resolve `_include`/`_revinclude` with `resolve_includes_iterative` (Helios `#1103` is the shared resolver; do not keep a search backend's partial `included` list). Do not invent a persistence `TerminologySearchProvider` — REST expands `:in` via `HFS_TERMINOLOGY_SERVER`. After Helios `#1406`, do **not** keep a feat `conditional_patch` override — the trait default uses composite `update` so secondary sync + durable `secondary_sync_failures` stay on the write path. Keep `conditional_matches` → `resolve_conditional_matches` for Bundle PATCH. |
| `src/core/patch.rs` | Take Helios `#1393` FHIRPath via `apply_patch_for_version` (a version is required; `apply_patch` without one still returns `UnsupportedFormat`). Keep feat JSON-array and merge-object Bundle PATCH in `bundle_patch_format`. `decode_bundle_patch_resource` stays Parameters / R5–R6 Binary. |

`SCHEMA_VERSION` (43 SQLite / 55 Postgres) is an operator stamp. Clinical restart after the ledger lands creates `schema_migrations` and backfills names; it must not replay the full Postgres index ladder. SQLite 20/21 are Helios `#903` `idx_resources_reindex` and `#944` partial family indexes (Helios numbered those v19/v20). SQLite 22–24 are Helios `#947`/`#967` (drop `idx_search_resource`, late partial indexes, `resource_fts_map`; Helios numbered those v21–v23). SQLite 25–26 are Helios `#959`/`#953` (`idx_resources_live_type`, manifest `phase`/`files_*`; Helios numbered those v24–v25). SQLite 27–28 are Helios manifest publication and export `types_*` (Helios numbered those v26–v27). SQLite 29 is Helios v28 (partial `idx_search_string_folded`). SQLite 30 is Helios v29 (`idx_search_token_display` drop, `#945`). SQLite 31 is Helios v30 (`bulk_manifests.index_pending`, `#1125`). SQLite 32 is Helios v31 (`search_index.resource_key`, `#945`). SQLite 33 is Helios v32 (`bulk_manifest_file_progress` / `skipped_entries`, `#1127`). SQLite 34 is Helios v33 (`bulk_export_jobs.attempts`, `#1041`). SQLite 35 is Helios v34 (`secondary_sync_failures`, `#1334`). SQLite 36 is Helios v35 (`search_index_date_range`, `#1391`). SQLite 37 is Helios v36 (`login_sessions`, `#1481`). SQLite 38 is Helios v37 (`bulk_manifest_file_progress_completed`, `#1610`). SQLite 39 is Helios v38 (`search_index_composite_slot`, `#1407`). SQLite 40 is Helios v39 (`search_index_date_start`, `#1506`). SQLite 41 is Helios v40 (`history_updated_index`, `#2107`). SQLite 42 is Helios v41 (`sof_terminology_tables`, `#1824`). `OUTBOX_DEAD_LETTER_STEP` is the SQLite tip (v43) so an upstream-numbered Helios v41 DB does not imply `dead_at` already applied (`implied_applied_indices` maps Helios v29 onto fork indices 16..=28, Helios v30 onto 16..=29, Helios v31 onto 16..=30, Helios v32 onto 16..=31, Helios v33 onto 16..=32, Helios v34 onto 16..=33, Helios v35 onto 16..=34, Helios v36 onto 16..=35, Helios v37 onto 16..=36, Helios v38 onto 16..=37, Helios v39 onto 16..=38, Helios v40 onto 16..=39, and Helios v41 onto 16..=40). New Helios SQLite steps must sit **immediately after** `sof_terminology_tables` and **before** `OUTBOX_DEAD_LETTER_STEP`. `migrate_v38_to_v39` / `migrate_v39_to_v40` / `migrate_v40_to_v41` (SQLite) must **not** `set_schema_version` to 39, 40, or 41. Postgres 37–38 are the same publication/`types_*` steps (Helios numbered those v37–v38), Postgres 39 is Helios v39 file-progress, Postgres 40 is Helios v40 attempts (`#1041`, already on feat as `bulk_export_jobs_attempts`), Postgres 41 is Helios v41 `secondary_sync_failures` (`#1334`), Postgres 42 is Helios v42 `idx_search_reference_target_id` (`#1414`), Postgres 43 is Helios v43 `search_index_date_range` (`#1391`), Postgres 44 is Helios v44 `login_sessions` (`#1481`), Postgres 45 is Helios v45 `patient_export_references`, Postgres 46 is Helios v46 `bulk_manifest_file_progress_completed` (`#1610`), Postgres 47 is Helios v47 `resources_reindex_id` (`#1767`), Postgres 48 is Helios v48 `search_index_composite_slot` (`#1407`), Postgres 49 is Helios v49 `resources_live_tenant` (`#1911`, `idx_resources_live_tenant`), Postgres 50 is Helios v50 `search_index_date_recent_end` (`idx_search_date_recent_end`), then fork-only slot-2, `bulk_manifests_phase_progress`, and `dead_at` (tip v54). New Helios named steps must sit **immediately after** `search_index_date_recent_end` and **before** fork-only slot-2/phase, otherwise Upstream implied-applied would mark slot-2 as the next Helios version. `migrate_v42_to_v43` / `migrate_v43_to_v44` / `migrate_v44_to_v45` / `migrate_v46_to_v47` / `migrate_v47_to_v48` / `migrate_v48_to_v49` / `migrate_v49_to_v50` must **not** `set_schema_version` to Helios's 43, 44, 45, 47, 48, 49, or 50. Do not restore hourly retry of exhausted outbox rows.

### `crates/hts`

SQLite URL→`system_id` and CodeSystem language memos live on `SqliteTerminologyBackend` (`cs_system_id_cache`, `cs_language_cache`). `invalidate_caches` is exhaustive and is the only invalidation. Do not restore process-wide `OnceLock` maps (`SYSTEM_ID_CACHE`, `invalidate_cs_id_cache`, `invalidate_cs_language_cache`). Helios keys a static by database path and skips in-memory databases; this fork does not. `resolve_system_id_cached` in `sqlite/value_set.rs` must call `backend.cs_system_id_cache()`. A field that is only cleared, while lookups read a static, is the bug from 26 Nov 2026 (`5240cca91` took main's file whole).

Already upstream. Do not re-apply these on a conflict; taking `main` is the whole fix:

- ICD dotted-code `is-a` fast path — Helios `#2114` `ecl::evaluate_hierarchy` (18 Oct 2026).
- Hierarchical `$expand` cycle guard and `/import` closure rebuild — Helios `#2125` (19 Oct 2026). Chunked loaders still pass `defer_closure=true` on non-final chunks and poll `finalize=true`.
- DELETE of an import-only resource returning 204 — Helios instance identity (25 Oct 2026). An id that exists nowhere is Helios's 404.

Still re-apply: the BCP 47 calls below, ECL + FTS typeahead, `:in` expand paging in `helios-terminology-client`, and RF2 `--extends`.

`crates/hts/src/backends/sqlite/value_set.rs` conflicts often. Do not `git checkout --theirs` or `git checkout MERGE_HEAD --` that file. Take Helios's new hunks (for example `expansion_too_costly`) onto the fork file and keep the Atrius `crate::bcp47::` calls. All eleven:

- `validate_code`: `validate_all_languages_code` before the stored-ValueSet lookup
- `expand_inline_plain_fts`: unbounded include → `unbounded_expansion_error`
- `expand_inline_filtered`: unbounded include → that error; enumerated include → `enumerated_bcp47_expansion`, then `matches_text_filter`
- `expand_single_include_local`: after the version-mismatch check, unbounded → error, enumerated → those codes. A resolved CodeSystem id still wins
- `load_plain_corpus_and_cache`: unbounded include returns `None` so the caller falls through to `expand_inline_plain_fts`

Postgres `value_set.rs` usually auto-merges; keep its `bcp47::` calls too. Detail: `crates/hts/docs/fork-bcp47-languages.md`. After the merge:

```bash
cargo test -p helios-hts --lib --features sqlite -- \
  expand_enumerated_bcp47 expand_all_languages_is_too_costly \
  validate_languages_uses_enumerated_codes \
  validate_all_languages_accepts_well_formed_tag
```

### `crates/fhirpath`

| File | Atrius change |
|------|----------------|
| `src/lib.rs` | `pub mod terminology_client;` |
| `src/terminology_client.rs` | `validate_code_with_parameters`, local ValueSet URL routing. `RequestError` is `pub` (Helios has `pub(crate)`): the public `validate_code_with_parameters` returns `RequestResult`, which a crate-private error type would leak. Gateway retries (HTTP 502/503/504/530) live in `helios-terminology-client` (`send_with_retry`). Map `HtsError::ServerError` with `reqwest::StatusCode` display so Helios tests see `504 Gateway Timeout` |
| `src/handlers.rs` | `pub fn json_value_to_evaluation_result` |
| `src/evaluator.rs` | `pub fn convert_resource_to_result` |

Merge carefully — do **not** replace the whole file with an old feat copy (you will lose `resolve()` and resource visibility fixes from Helios).

### `crates/fhir-validator`

| File | Atrius change |
|------|----------------|
| `src/packages/resolve.rs` | Listed `HFS_FHIR_PACKAGES` only — do not walk `package.json` dependencies (that pulls `ndhm.in` and fails offline) |
| `src/converter/slicing.rs` (+ `converter/tree.rs`, `converter/mod.rs`, `engine/slicing.rs`) | Slice matchers: `value`/`pattern` (a constant, or with no constant a required binding → `binding` matcher), `type`, `profile`, `exists`, `extension('url')`, `resolve()` (REST prefetch fills `resolution_resources`). Ordered slice ordinals. A slice keeps `min` only when the engine can fill it (`can_match`). Helios **#3402** (slice discriminators through repeating elements) does **not** replace this file: keep the fork matchers. Port the repeating-shape fix into `insert_nested` (resolved keys, `schema.array` → one array item, siblings merge into it) and match `pattern` with `is_slice_match`. Typed matchers stay objects and fan out over an instance array in `typed_match`. Take Helios's regenerated core packs and `is_partial_match` any-order array rule (FHIR pattern[x]). **Decisions, and what a merge must not undo: [Slice matchers](#slice-matchers-fork-decisions).** |

### Slice matchers (fork decisions)

Decided 3–4 Dec 2026. Helios at `ec97e3493` (#3402) evaluates **only** `pattern` slice matchers and emits only `pattern`; its `lib.rs` says `type`, `profile`, `binding` and `resolve-ref` are "parsed but inert". The fork evaluates and emits all of them. These are the rules to keep on a merge.

**Keep (fork behaviour that Helios does not have):**

- **No `binding` discriminator type.** FHIR has none (`value | exists | pattern | type | profile`, plus `position` in R5/R6; checked against `crates/fhir-gen/resources/*/valuesets.json`). R5/R6 define `value`/`pattern` as "fixed value, pattern, or required ValueSet binding". The converter compiles a `value`/`pattern` discriminator with **no** fixed/pattern constant and a **required** binding to the `binding` matcher; a constant wins; weaker bindings do not discriminate. A discriminator typed `"binding"` is not translated. The engine's `binding` *match type* stays (it is the schema matcher, not a discriminator). Fixture `tests/fixtures/structuredefinitions/binding-slice.json` uses `value`.
- **`min` only when the engine can fill the slice.** `can_match` mirrors `slice_matches_with_reslice`: a plain slice needs its own matcher; a `sliceIsConstraining` slice with no matcher matches nothing (no inheritance); a `parent/child` reslice needs a parent that can match (cycles and missing parents cannot). Otherwise: warning, no `min`. Never restore `min: if reslice/constraining` unconditionally.
- **Typed matchers refuse `extension('url')`.** `type` / `profile` through `extension('u').value[x]` are not translated (dormant, warning); the step used to be dropped, matching the wrong node. `value`/`pattern` and `exists` through an extension stay supported (`extension` matcher). Follow-up, not done.
- **`$this` / `resolve()` read the slice root's type.** `Node.declared: Option<Box<DeclaredType>>` carries the slice ED's type and `targetProfile`s. It **must stay one boxed field**: `the_deepest_accepted_element_id_converts_on_half_a_worker_stack` pins the `finalize` frame, and two plain fields overflowed it. `type@resolve()` compares against the resolved resource's core type (not `Reference`); `profile@resolve()` against the `targetProfile`s. A type the engine cannot infer from JSON (`Identifier`, `Period`, `BackboneElement`, ...) is not translated.
- **Several candidates are any-of.** `Match.value` for `type` / `profile` / `binding` is a string **or an array of strings**; `typed_match` has an `Array` first arm. Do not cut to the first target or profile.
- **Canonical versus code by scheme.** `binding_matches` uses `is_canonical` (`http://`, `https://`, `urn:`), not `contains('/')`; `mg/dL` is a code.
- **`position` (R5/R6) is not translated.** Dormant with a warning. Follow-up.
- **REST supplies the data the matchers need.** `ValidationService::validate_resource` sets `slice_terminology` (per-version `OfflineTerminology`, package layers then core), `slice_binding_version` and `resolution_resources` (`prefetch_resolve`, `ee173489a`). Without them a `binding` ValueSet canonical matches only a literal URL, and `resolve()` sees only `contained` and Bundle entries.

**Where it lives.** `dce0f4891` and `a323f7123`, **currently only on `chore/flat-fhir-models`** (not yet on `feat-clinical-reasoning`): the `min` rule, extension refusal, slice-root type, any-of, binding via `value`/`pattern`, scheme-based canonicals. Merge that branch into feat before the next Helios sync, or the keep-list above is not on the branch being merged.

**Upstream PR (paused).** `feat/validator-slice-matchers` in the sibling worktree `atrius-hfs-upstream-slice-matchers`, one unpushed commit `0bef3add8` on `ec97e3493`. It is the upstream-shaped version of the same feature and differs from the fork on purpose:

| | Fork | Upstream PR |
|---|---|---|
| `resolve()` matchers | on; REST prefetch fills `resolution_resources` | **off** (`ConvertOptions::resolve_matchers`, default false); no prefetch upstream |
| `binding` matchers | on; `slice_terminology` + core | on **only in REST** (`ConvertOptions::binding_matchers`, `slice_binding_version` set per request); default false for `convert()` |
| `convert()` | always emits both | unchanged signature; `convert_with(sd, &ConvertOptions)` takes the flags |
| IG package terminology (`packages/`, `OfflineTerminology`) | fork-only | not in the PR (upstream has no IG packages) |

The PR gates `resolve()` and binding because upstream REST gives the engine nothing to resolve or expand against, so a slice with `min >= 1` would reject valid resources. The fork does not take the gate.

**If the upstream PR (or its gate) reaches `main`:** a merge brings `ConvertOptions`, `convert_with`, `FinalizeCx` (in `tree.rs`) and a gated `build_match`. Keep the fork's matchers **on**: either default both flags to `true` in the fork or make `upsert_stored_profile` in `crates/rest/src/validation.rs` call `convert_with` with both flags set. A merge that takes the gate and leaves REST on `convert(sd)` compiles, but every `resolve()` and required-binding slice silently loses its matcher and `min`; only the converter/REST slice tests notice. Do not merge `converter/slicing.rs` whole in either direction.

**Follow-ups planned upstream (not done):** REST prefetch for `resolve()` (the fork's `ee173489a` is the source); an engine rule that a slice whose ValueSet cannot be expanded does not enforce `min` (today a stored upstream profile that slices by a required binding to a non-core ValueSet reports `slice-cardinality`); typed discriminators through `extension('url')`; `position`.

### `crates/cds-hooks`

| File | Atrius change |
|------|----------------|
| `src/hooks.rs` | `MeasurementPeriodContext`, `measurement_period` on `PatientViewContext`, `LIBRARY_HOOK_NAMES`, `is_library_hook` |
| `src/lib.rs` | Re-exports for the above |
| `src/service.rs` | `CdsHooksError::BadGateway` |

### `crates/auth`

| File | Atrius change |
|------|----------------|
| `src/discovery.rs` | Expanded SMART scopes/capabilities when authorize endpoint is configured |
| `src/principal.rs` | `fhirUser` is Helios `LaunchContext.fhir_user` on both sides (`Principal` derives `Default`). Do not restore a top-level `fhir_user` field or `#[non_exhaustive]`. Keep `Principal::stub`, `with_issuer`, `with_tenant_id`, `with_fhir_user` (writes the launch context), and `audit_agent_identity`. Helios tests use `stub()` chains, not field-by-field literals. |
| `src/config.rs` | Keep `HFS_AUTH_REQUIRE_TENANT_CLAIM`: a token with no usable tenant claim is rejected. That is not Helios `HFS_TENANT_STRICT_VALIDATION` (URL and header tenant disagree). Keep Redis JTI settings and `HFS_AUTH_INSECURE_TLS`. |
| `src/jti/revocation.rs` | Keep Redis deny-list: `ConnectionManager`, per-request timeout, `requires_jti`, fail-closed `RevocationUnavailable`. Do not restore a replay cache. |

### `crates/subscriptions`

Keep Atrius outbox, heartbeat, and `fhirPathCriteria` evaluation. Take Helios `with_status_store` — do not restore `SubscriptionStatusStore`. Take Helios `SubscriptionWriteObserver` (`#1078`) **and** keep the outbox: `on_write` must call `SubscriptionEngine::enqueue_resource_event` (same-TX outbox row already written; enqueue only `notify_one()`). Do **not** spawn `on_resource_event` from the observer — that double-notifies or skips the outbox. Without a Tokio runtime, the in-process fallback is dropped rather than panicked. In outbox mode `on_write` also calls `SubscriptionEngine::observe_topic_write` first (30 Nov): topic writes (SubscriptionTopic / backport `Basic`) register synchronously, because Helios's Subscription authority check judges the next write against the topic registry. Subscriptions themselves stay outbox-only (one activation / handshake). Guarded by Helios's `crates/rest/tests/subscription_operation_route_type_live.rs`.

`evaluator/filter_match.rs`: Helios `Token { system, code }` (`#2965`) for codings/identifiers; the fork's Reference matching uses its own `FieldValue::References(Vec<&str>)` with whole-string equality — do not fold references into `Tokens` (a `|` in a versioned canonical would be read as a system separator).

`crates/rest/src/handlers/subscriptions.rs` `$events`: take Helios's IG range query (`#2547`, `eventsSinceNumber`/`eventsUntilNumber` over in-memory history) **and** keep the Atrius outbox cursor. When an outbox is attached and neither range parameter is given, `outbox_events` pages `list_processed` by `after`/`count` and returns entries carrying `request.method`/`url` and the resource. HIS inbox recovery and the BFF platform-subscriptions handler depend on it. The 12 Nov merge dropped it and the audit restored it; `crates/rest/tests/subscription_events_outbox.rs` guards it.

### `crates/hfs`

`build_bulk_submit` takes `(config, jobs, storage, reindex_hook, write_observer)`. Keep the `storage` clone for `IngestValidator`. Take Helios `automatic_reindex_hook` / `with_bulk_index_rebuild`. `spawn_submit_workers` takes **both** `ingest_validator` and `write_observer`; the worker chains `.with_ingest_validator` and `.with_write_observer` as separate methods.

`src/env_names.rs` `KNOWN` (Helios `#2707`, startup warns about a set `HFS_*` nothing reads): keep the fork-only names in it (auth JTI/Redis/insecure-TLS/require-tenant-claim, `HFS_FHIR_PACKAGE*`, `HFS_TERMINOLOGY_PACKAGES*`, outbox/retry `HFS_SUBSCRIPTION_*`, `HFS_REINDEX_ENABLED`, and the removed `HFS_PROFILE_*` that `reject_removed_profile_env` names). `cargo test -p helios-hfs --bin hfs env_names` prints exactly what to add.

### Root workspace

| File | Atrius change |
|------|----------------|
| `Cargo.toml` | Keep Atrius `default-members` (`cds-server`, `crates/terminology-client`; do **not** restore `fhir-valueset-gen` / `fhir-terminology` — they live on `backup/fhir-terminology-and-valueset-gen`). Helios version / serde pins from `main` |

**Note:** `ValidationService` is wired in `helios-rest` `AppState` from `ServerConfig`. `crates/hfs/src/main.rs` also constructs one for bulk-submit workers (`IngestValidator`). Do not restore a second engine.

---

## Conflict resolution cheat sheet

| Conflict location | Resolution |
|-------------------|------------|
| `crates/fhir/src/r4.rs` (and `r4b.rs`, `r5.rs`, `r6.rs`) | Take **Helios's flat file**. Delete a leftover `r4/` (or `r4b/`, `r5/`, `r6/`) directory — E0761 if it sits beside the flat file. Do not regenerate into directories. [fhir-model-regen.md](../fhir-model-regen.md) |
| `crates/hts/src/backends/sqlite/value_set.rs` | Do **not** take `main` whole. Re-apply the [HTS keep-list](#crateshts): lookups stay on `backend.cs_system_id_cache()` (no `SYSTEM_ID_CACHE` / `invalidate_cs_id_cache`) and all 11 `crate::bcp47::` call sites stay. Take Helios hunks such as `expansion_too_costly` onto the fork file. 26 Nov 2026 `5240cca91` took main's blob and dropped both |
| `crates/rest/**` | Take **`main`**, re-apply [REST touch points](#cratesrest) |
| `crates/persistence/**` | Take **`main`**, re-apply named ledger + outbox |
| `crates/hfs/**` | Take **`main`**, re-apply [HFS touch points](#crateshfs) (`storage` + ingest validator + write observer) |
| `crates/cds-hooks/**` | **Merge** — keep measurement period + BadGateway |
| `crates/subscriptions/src/observer.rs` | Take Helios observer; `on_write` must `enqueue_resource_event`, not spawn `on_resource_event` |
| `crates/rest/src/handlers/subscription_event.rs` | Accept Helios **delete** once batch uses `write_event` |
| `Cargo.toml` | Take **`main`** pins/version, keep Atrius `default-members` |
| `Cargo.lock` | Do not hand-merge — take feat, run `cargo build`. If Helios only bumped the lock (e.g. rustls), `cargo update -p rustls@OLD --precise NEW`; `cargo build` will not pick a newer locked crate by itself |
| `crates/persistence/src/backends/sqlite/schema.rs` | Keep named `SQLITE_STEPS`. Insert new Helios migrate fns **immediately after** `sof_terminology_tables` and **before** `OUTBOX_DEAD_LETTER_STEP`; bump `SCHEMA_VERSION` to `len+1`. Discard Helios integer `migrate_schema`. Helios v29 is `search_index_drop_token_display` (`#945`); v30 is `bulk_manifests_index_pending` (`#1125`); v31 is `search_index_resource_key` (`#945`); v32 is `bulk_manifest_file_progress` (`#1127`); v33 is `bulk_export_jobs_attempts` (`#1041`); v34 is `secondary_sync_failures` (`#1334`); v35 is `search_index_date_range` (`#1391`); v36 is `login_sessions` (`#1481`); v37 is `bulk_manifest_file_progress_completed` (`#1610`); v38 is `search_index_composite_slot` (`#1407`); v39 is `search_index_date_start` (`#1506`); v40 is `history_updated_index` (`#2107`); v41 is `sof_terminology_tables` (`#1824`). `migrate_v38_to_v39` / `migrate_v39_to_v40` / `migrate_v40_to_v41` must not stamp integers 39, 40, or 41. Postgres Helios v39 is file-progress (feat already used `migrate_v38_to_v39` for dead-letter — rename the Helios fn); v40 is attempts (already on feat — do **not** duplicate); v41 is `secondary_sync_failures`; v42 is `search_index_reference_target_id` (`#1414`); v43 is `search_index_date_range`; v44 is `login_sessions`; v45 is `patient_export_references`; v46 is `bulk_manifest_file_progress_completed` (`#1610`); v47 is `resources_reindex_id` (`#1767`); v48 is `search_index_composite_slot` (`#1407`); v49 is `resources_live_tenant` (`#1911`); v50 is `search_index_date_recent_end`; v51 is `sof_terminology_tables` (`#2185`). Place new Helios steps **immediately after** `sof_terminology_tables` and **before** fork-only slot-2/phase/dead-letter (sqlite v42 `search_index_covering_value_indexes` through v46 `search_index_token_code_first`; postgres v52 `bulk_manifests_added_at_index_pending`, v53 `search_index_composite_partial_fast_path`). Replay tests that lower `schema_version` call `unrecord_steps_completing_after` before `initialize_schema`. Do not stamp Helios integers inside `migrate_v42_to_v43`, `migrate_v43_to_v44`, `migrate_v44_to_v45`, `migrate_v45_to_v46`, `migrate_v46_to_v47`, `migrate_v49_to_v50`, `migrate_v50_to_v51`, or `migrate_v51_to_v52`. Fresh init runs the named steps so `create_indexes` may still CREATE `idx_search_token_display` / composite-on-`resource_id` and later named steps drop/rekey them. Integer stamp collision (feat tip vs Helios tip) is expected — names distinguish. Helios sqlite v50 / postgres v57 is `bulk_manifests_attempts` (`#2664`), placed right after `search_index_quantity_high` (Helios sqlite v49 / postgres v56): Helios vN maps through step index N−1. On Postgres, keep Helios's `migrate_vN_to_vN+1` fn when discarding its `migrate_schema` ladder — new migrate fns sit inside that conflict hunk. Helios's `postgres_integration_v55_to_v56_backfills_quantity_high` / `fresh_database_has_no_quantity_high_trigger` use `force_schema_version` (not in the fork) and stay out; `postgres_tests` covers the trigger |
| `crates/persistence/src/core/patch.rs` | Take Helios `#1393` FHIRPath (`apply_patch_for_version`). Keep feat JSON/merge Bundle PATCH via `bundle_patch_format`. Refused-methods fixture stays three codes `["not-supported", "value", "required"]` |
| `crates/persistence/src/composite/storage.rs` | Take Helios `#1406` (drop feat `conditional_patch` override). Keep `conditional_matches` + `resolve_includes_iterative` |
| `crates/persistence/src/backends/sqlite/storage.rs` | Take Helios `resource_key` search-index DELETE SQL **and** the `#1197` `tenant_id`/`resource_type` prefix so the delete seeks `idx_search_composite`; keep feat **`tx.execute`**, not Helios `conn.execute`, so the delete and `maybe_enqueue_on_conn` share one transaction. Purge-after-row-delete still uses `resource_id` (Helios does too — the subquery would miss) |
| `crates/persistence/src/backends/sqlite/bulk_submit.rs` | Keep **both**: feat `ingest_validation_error` **then** Helios `EntryClone` span around `entry.resource.clone()`. Taking only feat leaves `resource` undefined on `create_prepared`. Validation failure returns `(failed, None, None)` (Helios 3-tuple). Do not redeclare `content` after Helios `skip_unchanged` — it is already bound |
| `.gitattributes` | Take **Helios**. Do not add `helios_fhir/** merge=ours` — that path is not `crates/fhir`, and the rule is not in the tree |
| `.gitignore` | Keep fork entries (e.g. `/crates/fhir/tests/`, `/data/fhir-packages/`) |

---

## Rebuild procedure (when merge is too painful)

Use when `HEAD..origin/main` is large (e.g. **> 80 commits**) or merges re-delete bulk-submit / SOF / HTS fixes.

```bash
git fetch origin upstream
git checkout origin/main -b feat-clinical-reasoning-v2

# 1. Copy Atrius-only trees from the old branch
git checkout origin/feat-clinical-reasoning -- \
  crates/cds-server \
  crates/fhir-valueset-gen \
  crates/fhir-terminology \
  docs/clinical-reasoning \
  docs/his \
  docs/validation-cutover.md \
  manifests \
  data/clinical-reasoning \
  deploy \
  scripts/cds-cms165-prefetch-smoke.sh \
  scripts/cds-er-chest-pain-smoke.sh \
  scripts/cds_manifest_common.py \
  scripts/generate-cds-hooks-manifest.py \
  scripts/import-cms165-demo.py \
  scripts/import-synthea-atrius.py \
  scripts/run-kr-hfs.sh \
  scripts/setup-plandefinition-cds-catalog.sh \
  scripts/setup-atrius-profile-registry.sh \
  scripts/validate-manifest-kr-pins.sh

# 2. Do NOT copy fhir-validation*, profile_validation.rs, or HFS_PROFILE_* config.

# 3. Re-port surgical shared-crate patches (see tables above) onto current main files
#    — or diff against feat-clinical-reasoning-v2 from a prior successful rebuild.
#    Persistence: named schema_migrations ledger + subscription_outbox.
#    REST: HFS_FHIR_PACKAGES overlay on ValidationService.

# 4. Build and test
cargo build
cargo build -p cds-server
cargo test -p helios-rest --features R4,sqlite

# 5. When validated, rename branches
git branch -m feat-clinical-reasoning feat-clinical-reasoning-archive
git branch -m feat-clinical-reasoning-v2 feat-clinical-reasoning
```

---

## `.gitattributes` (fork hygiene on `main`)

Take Helios's file. It is line-ending rules for templates, locales, and goldens. There is no `merge=ours` rule.

Do not add `helios_fhir/** merge=ours`. The 26 Feb 2026 "protect generated FHIR library" line used a path that does not match `crates/fhir`, and it is not in `main` or `feat-clinical-reasoning` today. Generated models are the flat `r*.rs` files; take those from `main` on conflict. Do not add a `fhir-validation-gen/generated/**` rule; that crate is gone.

---

## Splitting work across branches (optional)

To reduce merge conflict surface:

| Branch | Scope |
|--------|--------|
| `feat/cds-stack` | `cds-server`, terminology/valueset generators |
| `feat/clinical-reasoning` | REST/HFS package overlay, docs, manifests, smokes |

Merge order: `main` → cds-stack → clinical-reasoning integration.

---

## Pre-merge checklist

**Before merging `main` into feat:**

- [ ] `origin/main` is up to date with `upstream/main`
- [ ] Clean working tree on feature branch
- [ ] Checked commits behind: `git log --oneline HEAD..origin/main | wc -l`
- [ ] If behind > 80, scheduled a rebuild instead of merge

**After merge:**

- [ ] `cargo build` (default workspace)
- [ ] `cargo build -p cds-server`
- [ ] `cargo test -p helios-rest --features R4,sqlite` (includes `--lib`; do not skip — Helios 501 PATCH unit tests)
- [ ] `cargo test -p helios-rest --features R4,sqlite,subscriptions` (the line above compiles out subscription handlers and `$events` tests)
- [ ] `cargo test -p helios-hts --features R4,sqlite` (full suite, not `--lib`; Helios HTS contract tests are integration tests)
- [ ] `cargo test -p helios-fhir-validator --features R4,fhirpath` — `converter_tests` and the engine `slice_match_tests` pin the [slice matcher decisions](#slice-matchers-fork-decisions); the stack-depth test `the_deepest_accepted_element_id_converts_on_half_a_worker_stack` must pass. If `ConvertOptions` arrived in the merge, confirm `crates/rest/src/validation.rs` still turns both flags on
- [ ] No accidental deletion of `handlers/sof/`, `bulk_submit`, or `persistence/src/sof/`
- [ ] No resurrection of `fhir-validation*` or `HFS_PROFILE_MANIFEST`
- [ ] `schema_migrations` dispatch still present in SQLite and Postgres schema.rs
- [ ] For every shared file resolved by taking `main` whole (`git checkout MERGE_HEAD -- <file>` or `--theirs`), check the keep-list rows for that file and the fork commits behind them (`git log --oneline <pre-merge-tag> -- <file>` limited to non-merge Atrius commits). Re-apply anything lost before running the suite. The 2 Nov 2026 merge lost batch `ifNoneMatch`, merge-patch Bundle PATCH, and the transaction DELETE/PATCH preflight this way

---

## Anti-patterns (what went wrong before)

1. **Merging `upstream/main` directly into feat** — skips fork hygiene; doubles conflict noise.
2. **Letting feat sit months behind** — forces rebuild; old feat deleted bulk-submit and SOF handlers.
3. **Replacing entire `rest/` or `hfs/` from old feat** — regresses Helios 0.2.0 features.
4. **Hand-editing `Cargo.lock`** — regenerate via `cargo build`.
5. **Committing `org/*.class` or local terminology zips** — huge diffs and merge noise.
6. **Keeping “dual validators” on the sync keep-list** — there is no second engine; restoring `fhir-validation` undoes the 1 Aug cutover.
7. **Taking a shared file from `main` whole without re-checking the keep-list** — the merge compiles and `--lib` passes, but fork behaviour disappears silently and only integration tests notice (2 Nov 2026: `batch.rs`; 26 Nov 2026: `sqlite/value_set.rs`, which lost the per-backend system-id cache lookups and the 11 BCP 47 call sites).
8. **Accepting Git's suggested move of `docs/` into a crate directory** — since Helios `#1654` ignores `/docs/`, rename detection offers to relocate the tracked Atrius docs on every merge (4 Nov 2026: into `crates/persistence/`). Keep them in `docs/` and `git add -f`.
9. **Re-applying a fork side Helios already replaced** — directory-layout FHIR models, a top-level `Principal.fhir_user` or `#[non_exhaustive]`, the ICD dotted-code `is-a` fast path, hierarchical-expand / closure-rebuild forks, and DELETE-204. Take `main` for those. The 3 Dec 2026 corrections above are the list.

---

## Related docs

- [*HELIOS vs Atrius.docx* addenda (paste into Word)](../helios-feat-merge-aug2026.md) — Aug 2026; [Oct–Nov 2026 (30 Oct–18 Nov feat syncs)](../helios-feat-merge-oct-nov2026.md); iCloud Word doc appended 18 Nov via `scripts/append-helios-docx-nov13-18.py`
- [Clinical reasoning stack overview](./README.md)
- [Single-engine validation cutover](../validation-cutover.md)
- [SQL-on-FHIR layering (`persistence` vs `sof`)](../sof-layering.md)
- [Startup guide](./startup-guide.md) — local stack and smoke scripts
- [Troubleshooting](./troubleshooting.md) — runtime issues after sync

---

## Playbook corrections (3 Dec 2026)

Checked against `feat-clinical-reasoning` after the 3 Dec sync (`d0e5ca153`). The live sections above are the rules. This list is what those sections used to say, and no longer do:

- FHIR models are Helios flat `r4.rs` / `r4b.rs` / `r5.rs` / `r6.rs`. The directory layout is retired.
- `Principal` matches Helios: `Default`, `LaunchContext.fhir_user`. Fork extras that stay are `stub` / `with_fhir_user` / `audit_agent_identity` and `HFS_AUTH_REQUIRE_TENANT_CLAIM` (distinct from `HFS_TENANT_STRICT_VALIDATION`).
- `helios_fhir/** merge=ours` is not a rule. Do not add it.
- ICD items 1–4 in `crates/hts/docs/fork-icd-import-expand-subsumes-2026-09-20.md` (fast path, cycle guard, closure rebuild, DELETE-204) stay dropped. `:in` paging stays.

## Playbook corrections (4 Dec 2026)

- The validator row said the fork covered a `binding` **discriminator** and that `resolve()` was in-scope only. FHIR has no `binding` discriminator type (R5/R6 fold a required binding into `value`/`pattern`), and the fork has prefetched stored resources into `resolution_resources` since `ee173489a`. The row and [Slice matchers](#slice-matchers-fork-decisions) now say so.
- The fork and the paused upstream PR are not the same code: the PR gates `resolve()` and binding behind `ConvertOptions`, the fork does not. Do not "sync" them by copying `converter/slicing.rs`.

## Last feat sync

3 Dec 2026: `main` `f09c1f065` (Helios `12cd6b784` / **0.2.12**; **#3272**/**#3389** PostgreSQL materialized views of stored ViewDefinitions, rebuilt when the ViewDefinition is written; **#3402** slice discriminators through repeating elements) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-12-03` → `b53fed688`. **5** behind / **4** non-merge. Ledger unchanged (SQLite **52** / Postgres **61**). Workspace **0.2.12**. Conflicts (7): `hfs`/`rest`/`ui` `Cargo.toml` — 0.2.12 pins **and** fork `helios-auth` `redis` + `helios-terminology-client`; `postgres/mod.rs` — fork outbox export **and** Helios `StoredViewsReport`; `fhir-validator/lib.rs` — fork matcher list, plus Helios's note that `value` and `pattern` both compile to the pattern matcher; `converter/slicing.rs` + `engine/slicing.rs` — **kept the fork** (see the validator row: #3402's repeating-element fix ported in, Helios's pattern-only converter not taken). `walk.rs` auto-merged (`is_slice_match`, pattern arrays match in any order). Verification: validator **R4,fhirpath** **203**/0 (lib slice/editor tests include Helios's vitalsigns seed and `combines_discriminators_in_one_repeating_coding`), `env_names` **7**/0, `cargo check` persistence **R4,sqlite,postgres** and rest **R4,sqlite** ok. Postgres Docker suite for the new materialized views not run. **`helios-sof`**, **`helios-persistence`**, **`helios-rest`**, **`helios-fhir-validator`** and the 0.2.12 bump — refresh HIS pins after push. Prior: 30 Nov merge, tag `pre-merge-main-2026-11-30`.

30 Nov 2026: `main` `79c3da101` (Helios `a5adb75d5` / **0.2.11**; **#2664** bulk-submit manifest claim cap `HFS_BULK_SUBMIT_MAX_ATTEMPTS` + `bulk_manifests.attempts`, **#2962** instants indexed as points and `SearchParameterExtractor::new(registry, fhir_version)`, **#2965**/**#3026** `system|` token match on codings/identifiers with no value, **#2707** startup warning for a set `HFS_*` nothing reads, **#3207** validator constraint time budget (`constraint_budget_ms`) + large resources off the async workers, **#2949** chained-search hop ceiling, **#2924** `_include` type check, **#3015** `/metadata` lists only served operations, **#2903** `$bulk-submit` off private networks, UI-session cookie origin checks, `5d219ca90` tenant purge also clears the export job store, FHIRPath `this` shared (`.as_deref()`), many HTS/sof/fhirpath bounds) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-30` → `b2f909bd0`. **151** behind / **87** non-merge (merged, not rebuilt). Ledger: SQLite **51 → 52**, Postgres **60 → 61** — new named step `bulk_manifests_attempts` after `search_index_quantity_high` on both. Workspace **0.2.11**, MSRV **1.95**. Conflicts (9): `hfs`/`rest`/`ui` `Cargo.toml` — 0.2.11 pins **and** fork `helios-auth` `redis` feature + `helios-terminology-client`; `sqlite/schema.rs`, `postgres/schema.rs` — kept named ledgers, dropped Helios `migrate_schema` ladders but **kept** Helios `migrate_v56_to_v57` (it sat inside the ladder hunk), dropped Helios v55→v56 tests that use `force_schema_version`; `fhir-validator/effects.rs` — doc: Helios time-budget sentence **and** fork extensible bindings; `fhirpath/evaluator.rs`, `fhirpath/handlers.rs` — fork let-chains with Helios `context.this.as_deref()`; `rest/validation.rs` — fork per-version terminology fields with Helios budgeted `constraint_evaluator(...)`. Post-merge fixes: fork `sqlite/backend.rs` `tenant_extractor_for_indexing` passes `fhir_version` (#2962); `subscriptions/filter_match.rs` fork Reference matching moved to new `FieldValue::References` (Helios `Tokens` now holds `Token`); `hfs/env_names.rs` `KNOWN` + 27 fork `HFS_*` names; Helios tests adapted to fork APIs (`ValidationService::from_config` returns `Result`, `evaluate_all` takes resolution resources). **Behavior fix:** in outbox mode a SubscriptionTopic written just before a Subscription was not yet in the topic registry, so the Subscription was refused (403 "the tenant has no such topic") — surfaced by Helios's new `subscription_operation_route_type_live` test; `on_write` now registers topic writes synchronously (`observe_topic_write`), Subscriptions stay on the outbox. Verification (`--no-fail-fast`, all targets): `cargo build`, `cds-server` **106**, rest **R4,sqlite** **2660**, rest **+subscriptions** **2694**, hts **1134**, persistence sqlite **2842**, subscriptions **338**, auth **169**, validator **199**, fhirpath **826**, sof **727**, ui **1025**, hfs **34**, `check-env-drift.py` ok, fmt ok; Docker: Postgres **3934**/0, Elasticsearch **3469**/0 (MongoDB not run). **`helios-auth`**, **`helios-rest`**, **`helios-persistence`**, **`helios-fhirpath`**, **`helios-hts`**, **`helios-fhir-validator`**, **`helios-subscriptions`**, **`helios-sof`**, **`helios-ui`** changed (and every crate is now **0.2.11**) — refresh HIS pins after push. Prior: 28 Nov merge, tag `pre-merge-main-2026-11-28`.

28 Nov 2026: `main` `59fcb7b38` (Helios `ecf377bc6` / **0.2.10**; commit `436d4d775` unparsable `HFS_*` setting fails startup (`EnvSettings`), commit `2d9e90219`/commit `3e42f0f9f` Subscription/topic writes judged by the writer's read authority, commit `06d2c0306` export job routes authorize their caller + `$sql-export` job owner, commit `d858d5a34` `sof-server` loads a `source` only under `SOF_SERVER_SOURCE_PREFIXES`, commit `75484ee16` JWKS background refresh backoff (`HFS_AUTH_JWKS_MIN_REFRESH_INTERVAL` ≥ 1), commit `caf7be15a`/commit `f849eac2e` UI tenant selector bound to the token's tenant claim, commit `ef0cc0f06` subscription engine drops state on purge (`WriteEvent::Erased`), WebSocket caps (**#2721**), bulk-submit hardening (JWE inflate, manifest, header names, poll ceilings), HTS **#2906** natively imported CodeSystems ranked owned (HTS schema backfill), **#2920** HTS `_count` cap 1000, ECL bounds, `$expand` negative-cache keying, validator **#2894**/**#2873**/**#2871**, SQLite `_filter` bounds, many MongoDB search perf commits) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-28` → `b93b82e81`. Ledger unchanged SQLite **51** / Postgres **60** (persistence SQLite/Postgres schemas untouched; MongoDB gains boot-created index `idx_resources_live_id` (**#2601**), no schema version; HTS sqlite/postgres schemas changed inside HTS). Workspace **0.2.10**, MSRV **1.95**. **153** behind / **85** non-merge since `pre-merge-main-2026-11-27` (merged, not rebuilt). Conflicts (8): mirrored subscription skills — Helios WebSocket client caps **and** fork outbox notes; `auth/README.md` + `auth/config.rs` — Helios JWKS interval parse/validate **and** fork JTI/Redis + `HFS_AUTH_INSECURE_TLS`; `fhir-validator/converter/slicing.rs` — fork `reslice` / `slice_is_constraining` with Helios `Arc::from`; `rest/config.rs` — Helios `EnvSettings` / `finish_parsed_with`, fork package vars (`HFS_FHIR_PACKAGE_CACHE`, `HFS_FHIR_PACKAGES`, `HFS_TERMINOLOGY_PACKAGES[_Rn]`) now read through `EnvSettings`, `reject_removed_profile_env` kept in `finish_parsed_with`; `subscriptions/observer.rs` — fork outbox short-circuit (`has_outbox` → `enqueue_resource_event`) as a match arm beside Helios `Erased` / `TenantRemoved`; `sof/tests/server_tests.rs` — took **main** (fork wiremock source tests superseded by the prefix allowlist). Post-merge compile fix: `batch.rs` subscription-authority PATCH pre-check uses fork `bundle_patch_format` (not Helios `decode_bundle_patch_resource`) so JSON-array / merge-object PATCH of a Subscription is judged too. Second fix (audit): `bulk_export.rs` `list_owner_filter` now `has_system_scope(SmartPermissions::READ)` — `system/*.r`/`.rs` lists all owners' jobs (fork `/export-jobs` behavior), `system/*.c`-only and `user/*` stay owner-scoped; per-id `owns_job` unchanged (Helios #1618). Keep-list spot-check: `bundle_patch_format`, `check_entry_if_none_match`, outbox `maybe_enqueue_*`, `ingest_validation_error`, `with_ingest_validator`, `HFS_AUTH_REQUIRE_TENANT_CLAIM` intact. **`helios-auth`**, **`helios-rest`**, **`helios-persistence`**, **`helios-fhirpath`**, **`helios-hts`**, **`helios-fhir-validator`**, **`helios-subscriptions`**, **`helios-sof`**, **`helios-ui`** changed — refresh HIS pins after push. Verification (full suites, `--no-fail-fast`, not just `--lib`): `cargo build`, `cds-server` **106**, rest **R4,sqlite** **2623** (lib 1119), rest **+subscriptions** **2656** (lib 1134), hts **R4,sqlite** full (lib 893), auth **128**+, validator lib **84**, subscriptions full (lib 267), sof full (`server_tests` 38), persistence sqlite lib **2103**, ui **1015**, `fhirpath_triggers_integration` **4/4**, `check-env-drift.py` ok. **Docker-backed (29 Nov, testcontainers):** MongoDB `mongodb_tests` **877** passed / 0 failed (tmpfs mongod, all 867 test DBs dropped); Postgres (persistence, all targets) **3890** passed / **11** failed; Elasticsearch **3433** passed / **2** failed. All **13** failures reproduced identically on the pre-merge tip `b93b82e81` (checked in a throwaway worktree), so none came from this merge; they are not run by `atrius-ci.yml`. **All 13 fixed afterwards (29 Nov)** — Postgres lib **2560**/0, `postgres_tests` **541**/0, Elasticsearch **190**/0, SQLite purge tests green. Root causes: **(a) stale fixtures/assertions (test-only, 10 PG):** Helios tests assume the integer ladder, the fork runs a named ledger (`schema_migrations`) and `set_schema_version` never lowers the marker (#2367). Fixtures now lower the marker with a real `UPDATE` (`lower_schema_version` helper; `create_v41/v42/v48_database`), delete the step's ledger row (`bulk_manifests_added_at_index_pending`, `search_index_composite_partial_fast_path`, `search_index_slot2_columns`, `search_index_quantity_high`) so the step really re-runs, and the v36→v37 assertion is `SCHEMA_VERSION` (Helios's `37` was its tip); `heals_outbox_on_upstream_numbered_database` also drops `idx_search_reference_target_id` (v42 builds it with a plain `CREATE INDEX`, which a real v36 DB lacks). **(b) real product bug (1 PG): `purge_tenant_data` never deleted `subscription_outbox`** on either backend — the outbox stores the full resource + previous version, so an erasure left PHI behind. Fixed in `postgres/storage.rs` and `sqlite/storage.rs` (`purge_tenant_bulk_state`); both purge tests now seed the outbox (SQLite's `not_seeded_here` no longer lists it). Still open: the per-resource `purge`/`purge_all` do not touch the outbox either. **(c) Elasticsearch (2, test-only):** `es_integration_create_is_searchable_before_write_returns` is a fork test (`66364f9ae`) written when writes were always `wait_for`; Helios later made it `write_refresh` (default **false**), so it now asks for `WaitFor` explicitly. `elasticsearch_clear_existing_cancelled_midway_keeps_the_old_documents` (an upstream test) raced the next refresh, because the reindex page write never refreshes per request (#1749); it now calls `ensure_writes_visible` before reading, like the sibling tests. Note for operators: with the default `HFS_ELASTICSEARCH_WRITE_REFRESH=false`, ES read-your-writes is opt-in. One unreproduced `Failed to initialize ES backend` panic appeared twice in a tight loop of single-test runs (never in full-suite runs; 14 further runs clean) — treated as shared-container startup noise. **Lesson:** `--lib` alone hid a real regression (`export_jobs_list_system_wildcard_sees_all_owners`) and plain `cargo test` stops at the first failing binary — use `--no-fail-fast`. Prior: 27 Nov merge, tag `pre-merge-main-2026-11-27`.

27 Nov 2026: `main` `215d03ed9` (Helios `56b5b1707` / **0.2.10**; **#2671** drop `system/*` wildcard grant shortcuts, **#2673** admin-tier routes tenant-bound, **#2823** conditional criteria search scope, **#2827** patient-scope history deletes, **#2829** bundle DELETE entry-type check, **#2820** subscription operation route typing, **#2706** blank `HFS_AUTH_TENANT_CLAIM` rejected at config, **#2839** SQL unfiltered sort perf, HTS expand cache bounds + `not_found_url_put`, **package-terminology** / validator slice binding work on feat) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-27` → `547937303`. Ledger unchanged SQLite **51** / Postgres **60**. Workspace **0.2.10**, MSRV **1.95**. **82** behind / **51** non-merge since `pre-merge-main-2026-11-26` (large ort merge, not rebuilt). Conflicts (3): `auth/config.rs` + `jwks_bearer.rs` — Helios `claim_name_from_env` + blank-tenant validation **and** fork `HFS_AUTH_REQUIRE_TENANT_CLAIM` + JTI Redis validate; `hts/operations/expand.rs` — main `not_found_url_put` + `BoundedCache` insert. Post-merge: `bulk_export.rs` `list_owner_filter` (#2671, drop `has_system_wildcard`) — **superseded 28 Nov**: that fix made `GET /export-jobs` always owner-scoped, which silently dropped the fork's admin-sees-all behavior; restored with `has_system_scope(READ)`. **`helios-auth`**, **`helios-rest`**, **`helios-persistence`**, **`helios-fhirpath`**, **`helios-hts`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1097**, rest **+subscriptions** **1109**, hts lib **877**, `fhirpath_triggers_integration` **4/4**. Prior: 26 Nov merge, tag `pre-merge-main-2026-11-26`.

26 Nov 2026: `main` `215d03ed9` (Helios `fb7d12ed5` / **0.2.10**; **#2796** UI admin routes require system scope, **#2788** HTS XML element-name splice, **#2783** HTS bootstrap skip refused owner resources, **#2779** expansion ceiling (`expansion_too_costly`), commit `d0dcae0fe` SQLite system-id cache keyed by DB file, FHIRPath **`isKnown()`** / **`hasData()`** / **`sameSubject()`**, remove **@claude** workflow) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-26` → `928d13ce8`. Ledger unchanged SQLite **51** / Postgres **60**. Workspace **0.2.10**, MSRV **1.95**. 19 behind / **10** non-merge since `pre-merge-main-2026-11-25`. Conflicts (2): delete `.github/workflows/claude.yml` (Helios removed; fork Atrius gate obsolete); `hts/.../sqlite/value_set.rs` — took **main** whole (DB-file-keyed `cs_id_cache` + `expansion_too_costly`). **Wrong resolution**, corrected 27 Nov 2026: that blob dropped the 11 `bcp47::` call sites and left lookups on the static while `invalidate_caches` cleared the unused instance field. Do not repeat; see the [HTS keep-list](#crateshts). **`helios-hts`**, **`helios-fhirpath`**, **`helios-ui`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1092**, rest **+subscriptions** **1104**, hts lib **853**, `fhirpath_triggers_integration` **4/4**. Prior: 25 Nov merge, tag `pre-merge-main-2026-11-25`.

25 Nov 2026: `main` `a118f9feb` (Helios `7ade40f51` / **0.2.10**; **#2593** CapabilityStatement lists only SearchParameters the active storage serves (`serves_search_param` on each backend), **#2781** HTS refuse owner-ranked import replacement, **#2777** HTS UI CSRF/cross-site guard on import POST, RUSTSEC **cookie** 0.18.3) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-25` → `8c5ca9cef`. Ledger unchanged SQLite **51** / Postgres **60**. Workspace **0.2.10**, MSRV **1.95**. 11 behind / **5** non-merge since `pre-merge-main-2026-11-23` merge tip. Conflicts (**0**): clean ort merge (`capabilities.rs`, query builders, composite `serves_search_param`, HTS import authority + UI tests). **`helios-persistence`**, **`helios-rest`**, **`helios-hts`**, **`helios-hts-ui`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1092**, rest **+subscriptions** **1104**, hts lib **857**, `fhirpath_triggers_integration` **4/4**. Prior: 23 Nov merge, tag `pre-merge-main-2026-11-23`.

23 Nov 2026: `main` `3036336d4` (Helios `db893fbbc` / **0.2.10**; release **0.2.10**, **#2761** bulk-submit idle-tenant claim fairness, **#2759** S3 503 OperationOutcome text, **#2757** SOF Mongo `join()` literal separator, **#2755** output-store tenant path segment, **#2753** bulk-submit NDJSON line cap, **#2749** SearchParameter registry cache cap, **#2747**/**#2746** PostgreSQL `sslmode` + TLS (`tokio-postgres-rustls`), **#2745** transaction GET entry on judged scope segment, **#2737** FHIRPath repeat/round defensive cases, **#2738** CI extended build outside checkout + target gc, RUSTSEC **url** 2.5.9, Inferno Specimen SNOMED bundle) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-23` → `6f0398f58`. Ledger unchanged SQLite **51** / Postgres **60**. Workspace **0.2.10**, MSRV **1.95**. 32 behind / **18** non-merge since `pre-merge-main-2026-11-22`. Conflicts (6): `crates/{hfs,rest,ui,persistence}/Cargo.toml` — pins **0.2.10** with Atrius `helios-auth` **`redis`**, `helios-terminology-client` on `rest`/`ui`; `persistence` features — Helios Postgres TLS + **cassandra**/**neo4j** optional deps (post-merge: added missing `cdrs-tokio`/`neo4rs` dep lines); `postgres/mod.rs` — fork outbox `SCHEMA_VERSION` re-exports **and** Helios `PostgresTlsSettings`. Fork-only: `scripts/reindex.sh` (`6f0398f58`). **`helios-persistence`**, **`helios-rest`**, **`helios-fhirpath`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1089**, rest **+subscriptions** **1101**, hts lib **857**, `fhirpath_triggers_integration` **4/4**. Prior: 22 Nov merge, tag `pre-merge-main-2026-11-22`.

22 Nov 2026: `main` `cd5ed3a01` (Helios `e9fd09de3` / **0.2.9**; **#2602** quantity `value_quantity_high` + range indexes (sqlite v49 / postgres v56), **#2689** JWKS single-flight refresh, **#2649** non-string tenant claim → `401`, **#2730** Mongo quantity search, **#2716** follow-ups, FHIRPath **octofhir-ucum** 0.9.3, CI/Inferno pins) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-22` → `3c29d4bd9`. Ledger SQLite **51** / Postgres **60** (named step `search_index_quantity_high` before fork dead-letter / slot-2). Workspace **0.2.9**, MSRV **1.95**. 48 behind / **25** non-merge since `pre-merge-main-2026-11-21`. Conflicts (6): mirrored subscription skills — Helios WebSocket queue limits **and** fork outbox docs; `auth/README.md` — JTI rows + Helios JWKS refresh wording **and** `HFS_AUTH_REQUIRE_TENANT_CLAIM`; sqlite/postgres `schema.rs` — keep named ledger, insert Helios **#2602** step (discard integer ladder). Keep-list spot-check: `fhirpath_triggers_integration` already sets `allow_private_endpoints` (`3c29d4bd9`). **`helios-persistence`**, **`helios-auth`**, **`helios-fhirpath`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1090**, rest **+subscriptions** **1102**, hts lib **857**, `fhirpath_triggers_integration` green. Prior: 21 Nov merge, tag `pre-merge-main-2026-11-21`.

21 Nov 2026: `main` `1f5b886a5` (Helios `1fa9a352b` / **0.2.9**; **#2716** FHIRPath out-of-range decimals, **#2695** Patient `$export` `_type` narrowing, **#2653** curated 503 client text (sqlite/postgres connection + busy), **#2654** search `_lastUpdated`+`_id` tiebreak, **#2666** chain-hop confinement, subscription rest-hook/messaging egress (**#2685**), bulk-submit OAuth/manifest/body caps and kickoff ownership, **#2649** claimless-token tenant docs + fork `HFS_AUTH_REQUIRE_TENANT_CLAIM`, compartment/`$everything` scope grants, docker `/data` volume paths, hadolint/docker-lint) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-21` → `62e7fe42f`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.9**, MSRV **1.95**. 116 behind / **68** non-merge since `pre-merge-main-2026-11-18`, merged rather than rebuilt. Conflicts (10): mirrored subscription + docker skills — Helios messaging vars **and** fork `HFS_SUBSCRIPTION_OUTBOX_*`; docker — Helios `/data` HTS/bulk paths **and** `CDS_SERVER_HOST` / port **8095**; `.dockerignore` union; `auth/README.md` — Helios `HFS_TENANT_STRICT_VALIDATION` **and** fork `HFS_AUTH_REQUIRE_TENANT_CLAIM`; `fhir/src/lib.rs` — `#2716` out-of-range decimal path; `persistence/error.rs` — Helios 503 helpers **and** fork `postgres_error_chain`; `bulk_submit_oauth.rs` / `bulk_submit.rs` — `Ok` cached token + `SmartPermissions::CREATE` scope check. Keep-list spot-check: `bundle_patch_format`, outbox on `store_update` (not re-run this session). **`helios-persistence`**, **`helios-rest`**, **`helios-auth`**, **`helios-subscriptions`**, **`helios-fhirpath`** changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1086**, rest **+subscriptions** **1098**, hts **R4,sqlite** lib **857** green. Prior: 18 Nov merge, tag `pre-merge-main-2026-11-18`.

18 Nov 2026: `main` `89ebf7384` (Helios `c52ff36ad` / **0.2.9**; **#2585** MongoDB fewer commands on create with minted id, **#2579** fhir-benchmark WiredTiger 3.5 GB default, **#2584** Windows nightly PDB link trim, release **0.2.9**) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-18` → `853013773`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.9**, MSRV **1.95**. Fork `origin/main` was still at `a19148379`; local `main` already had upstream merged — feat merged **local `main`**. 9 behind / **4** non-merge since `pre-merge-main-2026-11-15`. Conflicts (3): `crates/{hfs,rest,ui}/Cargo.toml` — pins **0.2.9** with Atrius `helios-auth` **`redis`** and `helios-terminology-client` on `rest`/`ui`. **`helios-persistence`** MongoDB create path changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1034**, rest **+subscriptions** **1046**, hts **R4,sqlite** green. Prior: 15 Nov merge + ES fix `46e93675a`, tag `pre-merge-main-2026-11-15`. **Also:** push fork `main` (`git push origin main` from `89ebf7384`) so `origin/main` matches upstream for the next sync.

15 Nov 2026: `main` `a19148379` (Helios `3cf136209` / **0.2.8**; **#2580** MSRV **1.95**, **#2509** empty compartment reference (strip version before judge; membership matches nothing instead of dropping restriction — sqlite/postgres/mongo/es), **#2508** refuse parameters with no buildable condition, **#2574** SoF Postgres detoast-once + `$sql-run` projection crate, ES search stop deep-copying hits/bodies, roadmap/docs) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-15` → `eab3521fe`. Merge commit `5cb8c4c60`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.8**, MSRV **1.95**. 15 behind / **9** non-merge since `pre-merge-main-2026-11-13`, merged rather than rebuilt. Conflicts (**0**): clean ort merge (search query builders, SoF emit/runtime/postgres, ES search impl, golden SQL, empty-compartment test suite). Keep-list spot-check: `batch.rs` fork markers, outbox on `store_update`, bulk-submit `ingest_validation_error`, `subscriptions` outbox `$events` — untouched. **`helios-persistence`** and SoF REST graph changed — refresh HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1034**, rest **+subscriptions** **1046**, hts **R4,sqlite** green. Prior: 13 Nov merge, tag `pre-merge-main-2026-11-13`.

13 Nov 2026: `main` `6927bc473` (Helios `a547196c0` / **0.2.8**; `#2566` `$meta` / `$meta-add` / `$meta-delete`, `#2562` merge `meta.tag` and `meta.security` on update (`store_update` refactor), `#2554` drop empty elements on writes (`prepare_write`) and bulk-submit merge, `#2556` chain-ending `_has` search, `#2563` report unknown parameters inside `_has`, cargo update + unused-deps cleanup, hickory **0.26.3** security bump) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-13` → `be4c16ab4`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.8**. 29 behind / **15** non-merge since `pre-merge-main-2026-11-12`, merged rather than rebuilt. Conflicts (8): `Cargo.lock` from `main` then `cargo build`; sqlite/postgres `storage.rs` — Helios `merge_update_meta` + `store_update` **and** fork outbox `maybe_enqueue_*` on `store_update`; S3 bulk-submit — Helios `content_to_write` **and** `ingest_validation_error`; `bulk_submit.rs` tests — both fork `IngestValidator` tests and Helios `#2554` merge tests; `batch.rs` — Helios `prepare_write` on `mut` entries with fork DELETE/#2523 notes; `validation.rs` — Helios `prepare_write` **and** fork `prefetch_resolve`; `validation_enforcement_tests.rs` — both `#2554` and resolve() tests; `fhirpath/Cargo.toml` — `roxmltree` moved to `[dependencies]` for fork `htmlChecks` lib (was dev-only). **`helios-persistence`** and **`helios-rest`** library changed — move HIS pins after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** lib **1029**, rest **+subscriptions** green, hts **R4,sqlite** green. Prior: 12 Nov merge, tag `pre-merge-main-2026-11-12`.

12 Nov 2026: `main` `eb9c746f9` (Helios `a2df4fd3a` / **0.2.8**; `#1941` bulk-submit throughput and reindex streams, `#869` `ifNoneMatch` on Bundle GET, `#868` refuse operation entry URLs, `#2547` Subscription `$events`, `#514` metadata search only where storage searches, `#2510` Elasticsearch unevaluable parameters, `#2146` MongoDB purge transaction, `#2549`/`#2557` openssl / rusqlite / hickory-proto, `#2559` 50 ms Elasticsearch benchmark refresh) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-12` → `575d40822`. Ledger unchanged SQLite **50** / Postgres **59** (no new Helios steps; named ledger kept). Workspace **0.2.8**. 142 behind / 100 non-merge since `pre-merge-main-2026-11-11`, merged rather than rebuilt. Conflicts (11): `Cargo.lock` from feat then `cargo build`; FHIRPath `evaluate` takes Helios's clone-on-match type check; SQLite bulk-submit keeps `ingest_validation_error` on the move-into-`create_prepared` path; worker keeps **both** `with_ingest_validator` and `with_deferred_reindex_scoping`; `core` exports both `bundle_if_none_match_gate` and `bundle_read_result`; `batch.rs` keeps `bundle_patch_format` and PUT `ifNoneMatch`, takes `bundle_read_result` for GET; README documents both; capabilities takes `#514` for `searchRevInclude`; `$events` handler takes Helios's IG range query; `SubscriptionManager` keeps the heartbeat map **and** `event_history_size`; `batch_if_none_match` keeps Helios's GET tests and the fork's PUT create-if-absent tests. **`helios-observability`** gained deferred-index metrics — move HIS pins with the other Helios crates after push. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** all green (lib **1024**), hts all green (lib **857**). Prior: 11 Nov merge, tag `pre-merge-main-2026-11-11`. Post-merge audit: one-sided files match their side; the `subscriptions.rs` resolution had dropped the outbox `$events` cursor (restored alongside `#2547`, guarded by `subscription_events_outbox.rs`); `helios-rest --features R4,sqlite,subscriptions` green.

11 Nov 2026: `main` `8cf78b534` (Helios `684cae51c` / **0.2.8**; `#2539` benchmark every release and chart it across versions — CI only, no Rust or schema) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-11` → `b877a0dec`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.8**. 3 behind / 1 non-merge since `pre-merge-main-2026-11-09`, merged rather than rebuilt. Conflicts (0): clean ort merge of the fhir-bench scripts and the nightly schedule. Owner guards stayed `HeliosSoftware`. No library crate changed, so no HIS pin move. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** all green (lib **1003**), hts all green (lib **857**). Prior: 9 Nov merge, tag `pre-merge-main-2026-11-09`.

9 Nov 2026: `main` `b5ff5e173` (Helios `f39f48276` / **0.2.8** release; `#2527` batch `ifMatch` compare-and-swap, `#862` conditional write observer notifications, `#863` PATCH format negotiation refusal, `#922` transaction entry index mapping, `#2523` delete-absent `204`, traceparent propagation + tracestate cap, `#2517` versioned Location) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-09` → `32c183235`. Ledger unchanged SQLite **50** / Postgres **59**. Workspace **0.2.8**. 24 behind / 13 non-merge since `pre-merge-main-2026-11-09`, merged rather than rebuilt. Conflicts (7): root/Cargo.toml pins **0.2.8** with Atrius `helios-auth` **`redis`** and `helios-terminology-client`; `batch.rs` — take Helios `HeldIfMatch` + `delete_under_precondition`, **keep** fork `bundle_patch_format` + `check_entry_if_none_match` (`ifNoneMatch` create-if-absent); observability — `adopt_remote_parent` + tracestate cap test, keep `LOG_FORMAT` test; `rest/README.md` documents both #2527 and fork `ifNoneMatch`. Verification: `cargo build`, `cds-server`, schema_ledger **39**, rest **R4,sqlite** all green (lib **1003**), hts all green (lib **857**). **`helios-observability`** library changed — move HIS pins with other Helios crates after push. Prior: 7 Nov merge, tag `pre-merge-main-2026-11-07`.

7 Nov 2026: `main` `ea9d0caca` (Helios `1e6bb3013` / **0.2.7**; `#2502` MongoDB `tuple_code` composite generation 6 + marker races, `#2424` reindex page write ordering, `#864` SQLite transaction delete clears search index, `#866` conditional `_` fail-closed + compartment `_type`, `#2495` versioned reference parsing, `#2493` SQLite comma reference search, `#2511` fhir-benchmark backend pick + per-leg trends, Windows CI steps dropped) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-07` → `e78d94024`. Ledger unchanged SQLite **50** / Postgres **59** (no inbound schema steps). Workspace **0.2.7**. 38 behind / 28 non-merge since `pre-merge-main-2026-11-07`, merged rather than rebuilt. Conflicts (1): `sqlite/transaction.rs` — take Helios `#864` `delete_search_index` on the open transaction **and** keep fork `maybe_enqueue_on_conn` for the durable outbox (same order as `soft_delete`). Keep-list spot-check: `batch.rs` `bundle_patch_format` + `refused_methods…` intact; tenancy `HFS_AUTH_REQUIRE_TENANT_CLAIM` untouched. Verification: `cargo build`, schema_ledger **39**, rest **R4,sqlite** all green (lib **1001**), hts all green (lib **857**). Prior: 6 Nov merge, tag `pre-merge-main-2026-11-06`.

6 Nov 2026: `main` `c788d77b6` (Helios `be76ebead` / **0.2.7**; `#2394` MongoDB reference normalize + `value_reference_target` column/index, `#2494` Postgres modifier reference search, `#2286` ES filter-source, `#2245` FHIRPath document functions, release cross-build CI, book updates) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-06` → `4f3b91009`. Ledger SQLite **50** / Postgres **59** (insert named step `search_index_value_reference_target` → Helios `migrate_v47_to_v48` / `migrate_v54_to_v55` **after** `bulk_submissions_updated_at` and **before** fork-only dead-letter / slot-2; discard integer `migrate_schema`). Workspace **0.2.7**. 57 behind / 29 non-merge since `4f3b91009`, merged rather than rebuilt. Conflicts: sqlite/postgres `schema.rs` only — named ledger kept. Keep-list spot-check: `batch.rs` fork markers intact. Verification: `cargo build`, `cds-server`, rest **R4,sqlite** all green (lib **1000**), hts all green (lib **857**). Next: merge `feat-clinical-reasoning` → `feat-tenancy-hub`. Prior: 4 Nov merge, tag `pre-merge-main-2026-11-04`.

4 Nov 2026: `main` `301ad27ec` (Helios `5ec98f887` / **0.2.7**; `#2286` ES filter-source perf, `#2289` mongo-es skips search indexes, `#2290` reindex transient page retry, `#2294` Mongo search implementation, `#2245` FHIRPath document functions, `#2173` CI gate entries, `#2481` terminology stub stray requests, `#2477` choice lookup camelCase sibling, `#2267` write-abort budget index build, `#2310` tenant purge vs index writers, **`#1654` top-level `docs/` removed and gitignored**) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-04` → `a7fa0a007`. Ledger unchanged SQLite **49** / Postgres **58** / Mongo **16**. Workspace stays **0.2.7**. 74 behind / 29 non-merge since `3f5f7cab9`, merged rather than rebuilt. Conflicts: Git's rename detection dragged the tracked Atrius `docs/` tree into `crates/persistence/` because Helios `#1654` ignores `/docs/`; restored all 196 tracked docs with `git checkout HEAD -- docs/` + `git add -f` (Helios's 17 real relocations into `crates/*/docs/` and the book had already merged cleanly). Keep-list survived without hand edits: `batch.rs` (one additive `None` arg), `terminology_client.rs` (Helios `StubServer` test rewrite; `RequestError` stays `pub`), both Cargo.toml pins, and the named SQLite/Postgres ledger (verified step-name sets equal the union of both sides). Verification: `cargo build`, `cargo build -p cds-server`, `helios-rest` **R4,sqlite** all green (lib **1000**), `helios-hts` **R4,sqlite** all green (lib **857**). Prior: 2 Nov merge, tag `pre-merge-main-2026-11-02`.

2 Nov 2026: `main` `326e1585a` (Helios `699caaeba` / **0.2.7**; R6 build **v5.0.0-7924** fixture refresh, release **0.2.7**, MSRV **1.91.1**, CI target dir outside checkout + split lint/test matrix, HTS bundled terminology bumps, FHIRPath terminology `Retry-After` / `#2149` URL redaction, batch transaction deferred GET after commit `#2380`, MongoDB pool metrics/topology) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-11-02` → `3fa7eda29`. Ledger unchanged SQLite **49** / Postgres **58**. Workspace **0.2.7**. 158 behind / 63 non-merge since `86371cdab`, merged rather than rebuilt. Conflicts: ~1.6k R6 JSON/XML test fixtures (take `main`, `git add -f` because `.gitignore` ignores `crates/fhir/tests/`); HTS `terminology-data` rename/delete (take `main` zips/csv); `Cargo.toml` pins **0.2.7** with Atrius `helios-auth` **`redis`** and `helios-terminology-client` on `rest`/`ui`; `fhirpath/terminology_client.rs` — Helios `RequestError` + Atrius `validate_code_with_parameters`; **`crates/fhir/src/r6.rs` removed** — keep fork `crates/fhir/src/r6/` tree (do not take Helios flat `r6.rs` beside `r6/mod.rs`). **`helios-fhir`** generated layout + full workspace version bump — refresh HIS pins to merge SHA. Verification: `cargo build`, `cargo build -p cds-server`, rest `--lib` **1000** (full suite not re-run this session). Follow-up after the full rest suite: taking Helios `batch.rs` whole had dropped the transaction DELETE/PATCH preflight, `bundle_patch_format` on batch PATCH, the fork's `refused_methods…` unit test, and batch `ifNoneMatch` (`4a875313d`); all restored. `token_code_system` asserts 1 cached `$expand`. `fhirpath` `RequestError` made `pub`. Prior: 31 Oct merge, tag `pre-merge-main-2026-10-31`.

31 Oct 2026: `main` `86371cdab` (Helios `8c4eb74e7` / 0.2.6; `#2365`/`#2367` refuse databases newer than the binary's schema stamp, `#1515` audit tenant `meta.tag` + full `AuditAgent` identity in REST, `#2382`/`#2402`/`#2398` instance history `_cursor` paging and cursor validation, `#2285` MongoDB `:missing` complement caps, `#2308` MongoDB transactional hello / cache-write topology, `#2342` MongoDB WriteConflict replay on update/delete, `#2381` history search strictness and `_count` saturation, `#2404` testcontainers namespace sweep, bulk-submit receipt docs `#2385`) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-31` → `67d01c4c0`. Ledger unchanged SQLite **49** / Postgres **58** (ported Helios newer-schema guards onto named ledger; no new migration steps). Workspace **0.2.6**. 148 behind / 88 non-merge since `cf0cdfd44`, merged rather than rebuilt. Conflicts (6): `sqlite/schema.rs` and `postgres/schema.rs` — keep named `schema_migrations` ledger, take Helios `require_supported_schema_version` / ORDER BY DESC reads / non-lowering version stamps; `audit/builder.rs` — Helios `AuditAgent` + `tenant()` with Atrius `id` / `subtype` / `extension`; `rest/middleware/auth.rs` and `handlers/batch.rs` — Helios `.principal()` / `audit_agent()`; `handlers/bulk_export.rs` — keep feat `GET /export-jobs` + kickoff audit with tenant tag and `crate::audit::audit_agent`. **`helios-audit`** and **`helios-auth`** changed — after push, move HIS `helios-fhir`, `helios-auth`, `helios-observability`, `helios-fhir-validator`, and **`helios-audit`** pins together to the merge SHA. Verification: fmt 0, hfs check 0, postgres check 0, validator **161**, rest **2279**, persistence lib **1869**, hts **1066**, cds **89**. Prior: 30 Oct merge, tag `pre-merge-main-2026-10-30`.

30 Oct 2026: `main` `cf0cdfd44` (Helios `d1c9bb09d` / 0.2.6; `#2280` bulk-submit expired-submission purge + paged sweep + `idx_bulk_submissions(updated_at)` (SQLite v47 / Postgres v54), `#2277` composite write only after primary commit, `#2262` MongoDB composite `_id` page windows + liveness identity hint, `#2260` compartment probe key, `#2303`/`#2301` MongoDB 503 without driver text, `#2045` patient-scope Mongo tests, SMART/`Principal` test hygiene, deploy CI `Deploy` runner label, HTS/auth config doc tweaks) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-30` → `a519b0268`. Ledger SQLite **49** / Postgres **58** (Helios `#2280` as named `bulk_submissions_updated_at` before fork dead-letter / slot-2). Workspace **0.2.6**. 73 behind / 39 non-merge since `f892949fe`, merged rather than rebuilt. Conflicts (2): `sqlite/schema.rs` and `postgres/schema.rs` — keep named ledger, discard integer `migrate_schema`, insert Helios index step, bump tips; post-merge replay test uses `unrecord_steps_completing_after`; purge enumeration test excludes fork `subscription_outbox` + `login_sessions`. `persistence_operations` reindex tenant test uses `Principal::stub`. **`helios-auth`** library changed — after push, move HIS `helios-fhir`, `helios-auth`, `helios-observability`, and `helios-fhir-validator` pins together to the merge SHA. Verification: fmt 0, ledger **39**, postgres check 0, hfs check 0, validator **161**, rest **2203**, persistence lib **1840**, hts **1066**, cds **104**. Prior: 29 Oct merge, tag `pre-merge-main-2026-10-29`.

29 Oct 2026: `main` `f892949fe` (Helios `1384699f6` / 0.2.6; `#2184` bulk-submit S3 receipt input attribution and skip empty input URLs, `#2045` MongoDB patient-compartment write scope (failpoints + server-log capture), `#2255`/`#1896` MongoDB composite search remaining shapes and saturated arm probes, `#2256` deferred creates excluded from `:missing=true` fingerprint, `#2264` SQLite reindex page busy as retryable transient, `#2247` fhir-benchmark explicit per-leg indexing mode, legacy trend points, Docker host change legend) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-29` → `2e96a536e`. Ledger unchanged SQLite **48** / Postgres **57**. Workspace **0.2.6**. 23 behind / 13 non-merge since `0e3e6aaad`, merged rather than rebuilt. Conflicts (0): clean ort merge (persistence Mongo search plan/composite tests, bulk-submit worker receipts, SQLite reindex busy handling, REST patient-scope Mongo tests, fhir-benchmark CI scripts). No `helios-fhir` / `helios-auth` / `helios-observability` / `helios-fhir-validator` library change this wave; **`helios-persistence`** changed — no HIS pin move required unless you track persistence separately. Verification: fmt 0, ledger 38, postgres check 0, hfs check 0, validator **161**, rest **2200**, persistence lib **1816**, hts **1066**, cds **104**, env-drift n/a. Prior: 28 Oct merge, tag `pre-merge-main-2026-10-28`.

28 Oct 2026: `main` `0e3e6aaad` (Helios `c0325e265` / 0.2.6; `#2171` per-node FHIRPath constraint evaluation and empty nested invariant pass, `#2240` HTS 409 on url+version clash, transaction Bundle PUT restores deleted id, `$sql-run` gzip streaming fix, zstd/crypto-bigint RustSec bumps, fhir-benchmark CI/sql-run suite) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-28` → `ba0690311`. Ledger unchanged SQLite **48** / Postgres **57**. Workspace **0.2.6**. 49 behind / 30 non-merge since `dac7a73a9`, merged rather than rebuilt. Conflicts (4): `Cargo.lock` from feat then `cargo build`; validator — take Helios two-phase `fhirpath_effects` (#2171) and ref-1 integration tests, keep fork limitation docs and `resolution_resources` prefetch pool + `resolve_sees_prefetched_store_resources`. Feat-only since last sync: Redis JTI cfg gating (`ba0690311`), orphan Postgres WriteTx drop, prior HTS/subscriptions/ci fixes. Verification: fmt 0, ledger 38, postgres check 0, hfs check 0, validator **171**, rest **2198**, persistence lib 1814, hts 1066, cds 104, env-drift 0. **`helios-fhir-validator`** library changed; after push, move HIS validator pin with the other Helios crates to the merge SHA if not already on it. Prior: 26 Oct merge, tag `pre-merge-main-2026-10-26`.

26 Oct 2026: `main` `dac7a73a9` (Helios `4e23e5c01` / **0.2.6** release; `#2234` queued audit sink, `#2235` subscriptions tracing pin, Postgres pool budget / composite partial index v52–v53, SQLite search-index v42–v46 covering indexes and code-first token index, Mongo `:missing=true` fingerprint perf, bulk-submit deferred reindex resume, FHIRPath empty `memberOf`) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-26` → `87c964037`. Ledger SQLite **48** / Postgres **57** (Helios sqlite 46; Helios postgres 53; Mongo 14). Workspace **0.2.6**. 64 behind / 33 non-merge on `main` since `8cfaf249a`, merged rather than rebuilt. Conflicts (8): audit middleware keeps Helios `PatientResolver` + response override; Cargo pins 0.2.6 with `helios-auth` `features = ["redis"]` and `helios-terminology-client`; named Postgres ledger — insert `bulk_manifests_added_at_index_pending` (Helios v52) and `search_index_composite_partial_fast_path` (Helios v53) immediately after `sof_terminology_tables` and before fork slot-2; discard integer `migrate_schema`; `migrate_v51_to_v52` does not stamp 52. SQLite ledger — five Helios steps after `sof_terminology_tables` through `search_index_token_code_first`; `sqlite/storage.rs` keeps Helios prepared-index create/restore **and** fork `begin_immediate_tx` + outbox enqueue. Subscriptions dispatch test deduped `pin_tracing_interest` (#2235). Feat-only commits survived: `AuditEventBuilder` setters (`cf8e32e94`) and profile manifest (`085ddf3d6`). Post-merge test fix: Helios v44/v45 replay tests call `unrecord_steps_completing_after` under named dispatch. Verification: fmt 0, ledger 38, postgres check 0, hfs check 0, rest 968, validator 80, persistence lib 1814, hts 1066, cds 104, env-drift 0. **`helios-audit`** and **`helios-observability`** libraries changed; after push, move HIS `helios-fhir`, `helios-auth`, `helios-observability`, `helios-fhir-validator`, and **`helios-audit`** pins together to the merge SHA. Prior: 25 Oct `e6700603e`, tag `pre-merge-main-2026-10-25`.

25 Oct 2026: `main` `8cfaf249a` (Helios `89d7e0703` / 0.2.5; `#2185` SoF terminology tables on Postgres/Mongo/S3, Mongo missing_params fingerprint and metadata-only `$reindex` `#1999`/`#2004`–`#2008`, HTS instance identity and transactional CRUD, FHIRPath upstream cases from 2026-10-23, RUSTSEC-2026-0385/0387) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-25` → `e6700603e`. Ledger SQLite 43 / Postgres 55 (Helios sqlite still 41; Helios postgres 51; Mongo 14). Workspace stays 0.2.5. 67 behind / 33 non-merge, merged rather than rebuilt. Conflicts (13): named Postgres ledger kept — insert `sof_terminology_tables` (Helios v51, `#2185`) immediately after `search_index_date_recent_end` and before fork-only slot-2; discard integer `migrate_schema`; `migrate_v50_to_v51` does not stamp 51. Transactional `update` now calls `write_revision` and still enqueues the durable outbox. HTS keeps `code_system_concept_codes`, BCP 47, `concept_closure` hierarchy checks, and per-instance language memos; takes Helios instance identity (`selected_*_id`, instance-scoped cache keys, transactional delete). Follow-up fix: drop the old BCP 13 MIME early return at the top of ValueSet `$validate-code` (Helios moved it behind the no-stored-definition check), and take Helios's 404 for DELETE of an absent id, which retires fork-doc item 4 (import-only resources stay deletable, 204). Feat work already on the branch survived with no overlap: `AuditEventBuilder` `id` / `subtype` / `extension` setters (`cf8e32e94`) and the Atrius profile-manifest refresh (`085ddf3d6`). Both bulk-submit worker setters and SQLite `:in` `INDEX_OR_CHUNK` 250 survived. Verification: fmt 0, ledger 36, postgres check 0, hfs check 0, rest lib 968, validator 80, converter 19, persistence lib 1793, hts 857, cds 89, env-drift 0. No `helios-fhir` / `helios-auth` / `helios-observability` / `helios-fhir-validator` library change this wave. HIS pins are still on `d3c803037`; after this commit is pushed, move those four together to it, and move `helios-audit` to the same SHA so the `AuditEventBuilder` setters land. Prior: 22 Oct `e6700603e`, tag `pre-merge-main-2026-10-22`.

22 Oct 2026: `main` `20b0ca9f3` (Helios `e0bd5cb35` / 0.2.5; Postgres `idx_search_date_recent_end` schema v50, SearchParameter fingerprint TTL opt-in, eligibility-fact cache, bounded Elasticsearch contained-document sweep, fast-path page drops the pre-LIMIT live-resource EXISTS) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-22` → `cf8e32e94`. Ledger SQLite 43 / Postgres 54 (Helios sqlite still 41; Helios postgres 50). Workspace stays 0.2.5. 31 behind / 19 non-merge. Conflict (1): named Postgres ledger kept — insert `search_index_date_recent_end` (Helios v50) immediately after `resources_live_tenant` and before fork-only slot-2; discard integer `migrate_schema`; `migrate_v49_to_v50` does not stamp 50. Replay tests delete the `search_index_date_recent_end` ledger row before re-running the step. Feat work since 21 Oct survived with no overlap: `AuditEventBuilder` `id` / `subtype` / `extension` setters (`cf8e32e94`) and the Atrius profile-manifest refresh (`085ddf3d6`). Both bulk-submit worker setters and SQLite `:in` `INDEX_OR_CHUNK` 250 survived. No `helios-fhir` / `helios-auth` / `helios-observability` / `helios-fhir-validator` library change this wave. HIS pins are still on `d3c803037`; after this commit is pushed, move those four together to it (covers the 20 Oct and 21 Oct library changes), and move `helios-audit` to the same SHA so the new `AuditEventBuilder` setters land. Prior: 21 Oct `a1a4daf47`, tag `pre-merge-main-2026-10-21`.

21 Oct 2026: `main` `a10182590` (Helios `5c51850ae` / 0.2.5; SoF `$sql-run` json/csv/fhir streaming, row batching and memory trim, configurable MongoDB SoF cursor batch, `#1947` unionAll column types, `#2186` bounded dashboard snapshot cache, MongoDB chunked transaction-Bundle creates, `rustls-webpki` / `webpki-roots` / `neo4rs` RustSec bumps, CI `DOCKER_HOST_IP` derived from `DOCKER_HOST`) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-21` → `de00da1ab`. Ledger unchanged SQLite 43 / Postgres 53 (Helios still 41 / 49). Workspace stays 0.2.5. 79 behind / 49 non-merge, merged rather than rebuilt. Conflicts (3), all dependency files: the fork has no Neo4j or Cassandra backend, so `crates/persistence/Cargo.toml` keeps no `neo4rs` and `audit.toml` keeps no `cdrs-tokio` ignores; `Cargo.lock` kept from feat, then `rustls-webpki` 0.103.16 and `webpki-roots` 1.0.10. Workflow owner guards unchanged in all 25 touched workflows. The 20 Oct If-None-Match gate survived Helios's MongoDB `storage.rs` rewrite. Both bulk-submit worker setters, SQLite `:in` `INDEX_OR_CHUNK` 250, `$sql-run` / `$sql-export`, and owner-scoped `/export-jobs` survived. `helios-observability` library changed (`dashboard.rs`). HIS pins are still on `d3c803037`; after this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, `helios-observability`, and `helios-fhir-validator` pins together to it in one move (covers the 20 Oct `helios-auth` change too). Prior: 20 Oct `39de7806a`, tag `pre-merge-main-2026-10-20`.

20 Oct 2026: `main` `8bb84fdab` (Helios `678fc5061` / 0.2.5; `#2150` secret redaction, `#2142` database URL logging, `#2174` FHIRPath quantity equality, `#2138` CI extended-container cleanup) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-20` → `d3c803037`. Ledger unchanged SQLite 43 / Postgres 53 (no inbound persistence schema steps). Workspace stays 0.2.5. Conflicts (7): keep `helios_terminology_client` wrappers and apply `#2149` redaction there (`transport_error_text`); keep `propagation` and take `redact`; keep `IngestValidator`, `reindex_enabled` Debug, JTI/Redis Debug fields, RF2 `--extends` on `ImportArgs` Debug, and the Atrius `9091` terminology example with Helios `hide_env_values`; CI cleanup needs `ci-extended` and the HeliosSoftware owner guard. Both bulk-submit worker setters, Redis, SQLite `:in` `INDEX_OR_CHUNK` 250, durable outbox, BCP 47, ECL/FTS, and item 4 DELETE-204 survived. `helios-auth` and `helios-observability` libraries changed. After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, `helios-observability`, and `helios-fhir-validator` pins together to it. HIS ICD loaders already pass `?defer_closure=true` on non-final chunks and poll `finalize=true` until a 202 `pending` clears. Prior: 19 Oct `d3c803037`, tag `pre-merge-main-2026-10-19`.

19 Oct 2026: `main` `a8297ab56` (Helios `d3976b4bd` / 0.2.5; `#2103` ES search-secondary mirrors the primary version, `#2119` ValueSet `$validate-code` versioned canonical, `#2125` hierarchical `$expand` cycle guard and `/import?finalize=true` closures, plus smunini follow-ups `#2127`–`#2135`; tip is the 0.2.5 release) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-19` → `d8fc0faad`. Ledger unchanged SQLite 43 / Postgres 53 (no inbound persistence schema steps). Workspace is now 0.2.5. Conflicts (16): take Helios `nest_expansion` for sqlite/postgres `value_set.rs` (fork-doc item 2) and Helios `/import` (`import_bundle.rs`, `fhir_bundle.rs`, `?defer_closure=true`, 202 `closures_rebuild: "pending"`); keep `code_system_concept_codes` for RF2 `--extends`. Drop Helios flat `r6.rs`. Cargo pins move to 0.2.5 and keep `helios-terminology-client` plus `helios-auth` `features = ["redis"]`. ES `#2103` takes Helios `is_new = version == "1"` and `write_synced_entries_page`. Fork-doc items 2 and 3 are now upstream. Both bulk-submit worker setters, Redis, SQLite `:in` `INDEX_OR_CHUNK` 250, durable outbox, BCP 47, ECL/FTS, and item 4 DELETE-204 survived. No `helios-fhir` / `helios-auth` / `helios-observability` library change this wave (`helios-fhir-validator` `terminology.rs` did). After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, `helios-observability`, and `helios-fhir-validator` pins together to it. HIS ICD loaders still need `?defer_closure=true` on non-final chunks and must poll `finalize=true` until a 202 `pending` clears. Prior: 18 Oct `0c325b252`, tag `pre-merge-main-2026-10-18`.

18 Oct 2026: `main` `c71593cab` (Helios `ead2ab103` / 0.2.4; `#1824` SoF ValueSet/ConceptMap SQL tables and `#2107` dashboard history index; tip `#2118` is a Mongo concurrent-repair test) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-18` → `f1b40050a`. Ledger SQLite 43 / Postgres 53. Workspace stays 0.2.4. Conflicts (7): named SQLite ledger kept — insert `history_updated_index` (Helios v40, `#2107`) and `sof_terminology_tables` (Helios v41, `#1824`) immediately after `search_index_date_start` and before `OUTBOX_DEAD_LETTER_STEP`; discard integer `migrate_schema`; `migrate_v39_to_v40` / `migrate_v40_to_v41` do not stamp 40/41. `#1961` logging still wraps the named loop. SQLite/composite keep both `subscription_outbox_store` and `sof_terminology_store`. HTS keeps the ICD dotted-code `is-a` fast path and takes Helios `#2114` `evaluate_hierarchy` for remaining hierarchy ops. REST SoF `$expand` paging and ConceptMap lookup go through `helios_terminology_client`. UI `$expand` keeps the terminology-client path and reuses Helios's shared reqwest client (`#1019`). Cargo.lock kept from feat, then `zip` moved to 9.0.5 (RUSTSEC-2026-0367/0368/0369). Zip 9 `name()` Result and `SimpleFileOptions` taken on the leftover SNOMED importer path. Both bulk-submit worker setters, Redis on `helios-auth`, SQLite `:in` `INDEX_OR_CHUNK` 250, and the durable outbox (`enqueue_resource_event` when attached) survived. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. `helios-observability` library changed (`dashboard_counters.rs`). After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, `helios-observability`, and `helios-fhir-validator` pins together to it. Prior: 16 Oct `35111b511`, tag `pre-merge-main-2026-10-16`.

16 Oct 2026: `main` `a92079ce8` (Helios `42cd0985b` / 0.2.4; `#2064` refuse an implicit default FHIR version on non-R4 builds, `#2020` return heap after a large Bundle, `#2048` SoF 503 on an unavailable store, `#2063` shared S3 read limit; tip `#2082` is Postgres reindex type listing) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-16` → `1d01d5683`. Ledger unchanged SQLite 41 / Postgres 53 (no inbound SQLite/Postgres schema steps). Workspace stays 0.2.4. Conflict (1): `hfs` keeps `info!("starting HFS server")` and `effective_ui_enabled`, and takes `try_from_env_with_provenance` so `#2064` can refuse an implicit default. Both bulk-submit worker setters survived. Redis on `helios-auth`, SQLite `:in` `INDEX_OR_CHUNK` 250, and the durable outbox (`enqueue_resource_event` when attached) survived. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. No `helios-fhir` / `helios-auth` / `helios-observability` library change this wave. HIS pins stay on `272e4d60b`. Prior: 15 Oct `7e85667b3`, tag `pre-merge-main-2026-10-15`.

15 Oct 2026: `main` `1f71f5765` (Helios `8997ddf66` / 0.2.4; `#2025` bounded SQLite WAL, `#1955` value-index search, tip `#2057` is a Mongo test flake) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-15` → `085130c54`. Ledger unchanged SQLite 41 / Postgres 53 (no inbound schema steps). Workspace stays 0.2.4. Conflicts (9): `Cargo.lock` kept from feat, then `rustls` moved to 0.23.46. `sqlite/mod.rs` exports both `SqliteSubscriptionOutbox` and `WalMaintenance`. Subscriptions take Helios's bounded scheduler and tenant-scoped topics. The durable outbox stays: `on_write` calls `enqueue_resource_event` when an outbox is attached (wake only; the row is already in the resource transaction) and `observe_write` otherwise. Heartbeat delivery and `fhirPathCriteria` evaluation stay. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. No `helios-fhir` / `helios-auth` / `helios-observability` library change this wave. HIS pins are still `8676db5cd`; after this commit is pushed, move all three together to it so the unpinned 14 Oct `helios-auth` change lands in one move. Prior: 14 Oct `085130c54`, tag `pre-merge-main-2026-10-14`.

14 Oct 2026: `main` `c172a77fb` (Helios `4eff68803` / 0.2.4; `#1618` patient-compartment grant and `#1506` date-start index; tip `#2016` is CI only) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-14` → `8676db5cd`. Ledger SQLite 41 / Postgres 53. Workspace stays 0.2.4. Conflicts (14): named SQLite ledger kept — insert `search_index_date_start` (Helios v39, `#1506`) immediately after `search_index_composite_slot` and before `OUTBOX_DEAD_LETTER_STEP`; discard integer `migrate_schema`; `migrate_v38_to_v39` does not stamp 39. Postgres v43 date-end rebuild is taken in place (autocommit, ctid batches, `CREATE INDEX CONCURRENTLY`) and does not stamp 43 or add a step. `#1961` logging still wraps the named loop. Auth skill map keeps JTI revocation and takes named-operation scopes. Discovery keeps the fork `scopes_supported` list. REST keeps `helios-auth` `features = ["redis"]` and adds `parking_lot` (`#1618`). Patient-compartment checks use `routed_path` and audit events use `audit_agent_identity`. SQLite `:in` membership stays chunked at `INDEX_OR_CHUNK` 250 on the new `ParameterCondition` API. `hfs` keeps `reindex_enabled` and `effective_ui_enabled`, and both `with_ingest_validator` and `with_independent_file_tasks`. HTS `$validate-code` takes VCL. FHIRPath takes `leading_type_matches` for abstract bases. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, and `helios-observability` pins together to it (`helios-auth` library changed). If the 13 Oct pin move to `8676db5cd` has not landed yet, move once to this commit. Prior: 13 Oct `8676db5cd`, tag `pre-merge-main-2026-10-13`.

13 Oct 2026: `main` `c0a873d4f` (Helios `cf1af0544` / 0.2.4, `#1973` / `#1341` native SQL chain builders removed) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-13` → `b6a380a79`. Ledger unchanged SQLite 40 / Postgres 53 (no inbound schema steps). Workspace stays 0.2.4. Conflicts (10): named SQLite ledger kept — `#1961` logs an existing-database migration around the named step loop and does not restore integer `migrate_schema`. Composite storage drops `ChainedSearchProvider` (`#1341`) and keeps `resolve_includes_iterative`. Postgres module keeps `SCHEMA_VERSION` and `PostgresSubscriptionOutbox` and takes `PoolStatus` (`#1907`). Observability keeps `propagation` and takes `pool_metrics`. FHIRPath choice suffixes must be real FHIR types. A `<url>#A.b` content reference names that canonical's schema. Terminology does not judge a core value set pinned to another release; `CoreTerminology::member` stays public. Persistence README keeps the fork backend list and takes `HFS_S3_TENANCY=bucket-per-tenant` (`#1598`). Inbound also covers S3 `_history` paging (`#1356`), a one-pass SQLite `_has` hop (`#1930`), reindex prefetch (`#1250`), and paged PostgreSQL view export. No inbound HTS schema. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, and `helios-observability` pins together to it (`helios-observability` library changed). Prior: 12 Oct `b6a380a79`, tag `pre-merge-main-2026-10-12`.

12 Oct 2026: `main` `b548ad244` (Helios `21927cf57` / 0.2.4, `#1911` Postgres live-tenant count index) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-12` → `271040354`. Ledger SQLite 40 / Postgres 53. Workspace stays 0.2.4. Conflict (1): named ledger kept — insert Postgres `resources_live_tenant` (`#1911`, Helios v49, `idx_resources_live_tenant`, built `CONCURRENTLY`) **immediately after** `search_index_composite_slot` and **before** fork-only slot-2; discard integer `migrate_schema`; `migrate_v48_to_v49` does not stamp integer 49. Inbound also covers admin tenant listings via discovery (`#1912`/`#1913`), MongoDB tenant counts from an index (`#1910`), and the PostgreSQL `count_by_tenant` statement budget (`#1911`). No inbound HTS / fhir / auth / observability. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave. Prior: 11 Oct `271040354`, tag `pre-merge-main-2026-10-11`.

11 Oct 2026: `main` `e810791e8` (Helios `e3f654542` / 0.2.4, `#1886` / `#1407` composite search slots) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-11` → `843136367`. Ledger SQLite 40 / Postgres 52. Workspace stays 0.2.4. Conflicts (6): named ledger kept — insert `search_index_composite_slot` (Helios sqlite v38 / postgres v48, `#1407`) immediately after the last Helios-aligned step and before fork-only dead-letter (sqlite) or slot-2 (postgres); discard integer `migrate_schema`; `migrate_v47_to_v48` does not stamp integer 48. `core/mod.rs` keeps `subscription_outbox` and takes `tenant_discovery`. JWKS keeps JTI revocation and takes Entra `roles`/`scp` scope parsing (`#724`). FHIRPath stays on `helios_terminology_client` and classifies transient HTTP failures so they are not cached (`#1847`). Inbound also covers S3 tenant discovery (`#1672`), SQLite work off the async runtime (`#1827`/`#1930`), `count_by_tenant` budgets (`#1828`), and the tenants inventory (`#1850`/`#1851`). No inbound HTS schema. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, and `helios-observability` pins together to it (`helios-auth` and `helios-observability` libraries changed). Prior: 8 Oct `843136367`, tag `pre-merge-main-2026-10-08`.

8 Oct 2026: `main` `4d8391b62` (Helios `a5e74a360` / 0.2.4, `#1121` SMART patient launch context) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-08` → `16586dac3`. Ledger unchanged SQLite 39 / Postgres 51 (no inbound schema steps). Workspace stays 0.2.4. Conflicts (22): keep `#[non_exhaustive]`, `Principal::stub` / `with_fhir_user`, top-level `fhir_user`, and JTI revocation (3-arg provider). Take Helios `LaunchContext` (`with_launch_context`, claim names, Patient/$everything narrowed to the launch patient). Outside-crate `Principal { ..Default::default() }` literals become `stub()` chains. Inbound also covers pooled Postgres connect retry (`#1793`), SQL-export cancel stopping the S3 scan (`#1823`), SQL query graph walk `max_vds` (`#1804`), standalone S3 conformance seed (`#1838`), composite arity mismatch as 400, and MongoDB 500 too-costly when a Bundle overflows the cache. No inbound HTS schema. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. After this commit is pushed, move the HIS `helios-fhir`, `helios-auth`, and `helios-observability` pins together to it (`helios-auth` library changed). Prior: 7 Oct `16586dac3`, tag `pre-merge-main-2026-10-07`.

7 Oct 2026: `main` `085fc5a33` (Helios `69ab711c6` / 0.2.4, `#1806` MongoDB Bundle gate weights and deadline) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-07` → `99b98d1ca`. Ledger SQLite 39 / Postgres 51. Workspace stays 0.2.4. Conflicts (2): named ledger kept — insert Postgres `resources_reindex_id` (`#1767`, Helios v47, `idx_resources_reindex_id`) **immediately after** `bulk_manifest_file_progress_completed` and **before** fork-only slot-2; discard integer `migrate_schema`; `migrate_v46_to_v47` does not stamp integer 47. `export/in_memory.rs` takes Helios's cancel checkpoints and generic server-fault text (`#1703`/`#1704`). Inbound also covers id-range `$reindex` (`#1739`), a read-only SQL authorizer (`#1799`), and FHIRPath terminology-call caps. No inbound HTS / fhir / auth / observability. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave. Prior: 5 Oct `99b98d1ca`, tag `pre-merge-main-2026-10-05`.

5 Oct 2026: `main` `cc8b074a7` (Helios `9875f7bb2` / 0.2.4, `#1764` MongoDB SearchParameter reload per tenant) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-05` → `ebbda93cb`. Ledger unchanged SQLite 39 / Postgres 50 (no inbound schema steps). Workspace stays 0.2.4. Conflict (1): `core/mod.rs` re-exports keep feat `IngestValidator` and take Helios `ReceiptListingCursor`. Inbound also covers transaction Bundle lock planning instead of the exclusive tenant gate (`#1637`), the patient-export index on search-offloaded PostgreSQL (`#1663`), unindexed bulk-submit resources reported as warnings when reindex is deferred (`#1666`), `_tag`/`_profile`/`_security`/`_source` sort (`#1711`), and `hasValue()` false for complex types. No inbound HTS. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave (`helios-auth` gained a test only). Prior: 3 Oct `ebbda93cb`, tag `pre-merge-main-2026-10-03`.

3 Oct 2026: `main` `3d18fcea8` (Helios `acab4363d` / 0.2.4, `#1636`/`#1637` transaction begin answers 503) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-03` → `ccb66f8ed`. Ledger unchanged SQLite 39 / Postgres 50 (no inbound schema steps). Workspace stays 0.2.4. Conflict (1): `postgres_tests.rs` keeps the fork subscription-outbox helpers and isolated-schema tests and takes Helios's gate-timeout test (`postgres_integration_transaction_bundle_gate_timeout_is_transient`). Inbound also covers MongoDB `_id` as the last `_sort` key (`#1693`) and cursor reads instead of `distinct` (`#1697`), plus the SQL-export job-id copy staying available after polling (`#1645`). No inbound HTS / fhir / auth / observability. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave. Prior: 2 Oct `ccb66f8ed`, tag `pre-merge-main-2026-10-02`.

2 Oct 2026: `main` `810ff5873` (Helios `bcd7b84fb` / 0.2.4, `#859` conditional URLs inside transactions) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-02` → `10ed47b9a`. Ledger unchanged SQLite 39 / Postgres 50 (no inbound schema steps). Workspace version is now 0.2.4. Conflicts (6): Cargo pins move to 0.2.4 and keep `helios-terminology-client` plus `helios-auth` `features = ["redis"]`. `batch.rs` takes Helios `transaction_conditional_interaction` and `transaction_failure_description`, and keeps `bundle_patch_format`, `ConditionalPatchResult`, and `is_unsupported_capability`. The transaction pre-check lets a type-level DELETE or PATCH that already has criteria through (`#859`); instance DELETE of a missing resource still fails the bundle. Composite storage keeps `BundleEntryEffect` and `resolve_includes_iterative`. HTS inbound is `map_err` only. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins: bump all three (`helios-fhir`, `helios-auth`, `helios-observability`) to this merge SHA after push — `helios-fhir` Cargo.toml moved to 0.2.4. Prior: 1 Oct `10ed47b9a`, tag `pre-merge-main-2026-10-01`.

1 Oct 2026: `main` `6179b9302` (Helios `e063ef8ab` / 0.2.3, `#1627` scope `$reindex` `clearExisting`) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-10-01` → `871c87c0d`. Ledger SQLite 39 / Postgres 50. Workspace still 0.2.3. Conflicts (5): named ledger kept — insert SQLite `bulk_manifest_file_progress_completed` (`#1610`, Helios v37) and Postgres `patient_export_references` (Helios v45) plus the same completed step (Helios v46) **immediately after** `login_sessions` and **before** fork-only slot-2/phase/dead-letter; discard integer `migrate_schema`; `migrate_v44_to_v45` does not stamp integer 45. `postgres_tests` keeps the subscription-env guard and Helios's quoted parameter-name test. Persistence README keeps the fork backend list and takes Helios's S3 tenancy sentence. `fhir-benchmark.yml` keeps the `HeliosSoftware` owner guard and `needs: setup`. List-export `_since` uses `parse_instant_param`. The unmatched-path test builds `Principal::stub`. No inbound HTS. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins: bump all three (`helios-fhir`, `helios-auth`, `helios-observability`) to this merge SHA after push — `helios-fhir` search loader changed. Prior: 28 Sep `871c87c0d`, tag `pre-merge-main-2026-09-28`.

28 Sep 2026: `main` `36ebab2fc` (Helios `0eb99c238` / 0.2.3, `#1538` release export/submit leases on shutdown) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-09-28` → `24964e3bb`. Ledger unchanged SQLite 38 / Postgres 48 (no inbound schema steps). Workspace still 0.2.3. Conflicts (2): `hfs` `main.rs` keeps feat `with_ingest_validator` and Helios `pools.spawn` / `with_shutdown` (`#1531`); `.github/workflows/ci.yml` drops `runs-on` on the reusable `deploy` job, takes `needs: [release, deploy-hts]`, and keeps `github.repository_owner == 'HeliosSoftware'` on both `deploy` and the new `deploy-hts` job (`#1534`). No inbound HTS / fhir / auth / observability. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave. Prior: 27 Sep `24964e3bb`, tag `pre-merge-main-2026-09-27`.

27 Sep 2026: `main` `e77262e4b` (Helios `654d65cc8` / 0.2.3, `#1541` REST README Bundle section) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-09-27` → `1ff4f6e83`. Ledger unchanged SQLite 38 / Postgres 48 (no inbound schema steps). Workspace still 0.2.3. Conflict (1): `crates/rest/README.md` keeps feat JSON-array and merge-object Bundle PATCH, takes Helios Parameters/Binary notes and the R4/R4B Binary `501` row, and records that a transaction resolves conditional references (`#459`) while a batch leaves them. Inbound: MongoDB `$reindex` id-order walk, byte cap, and writer overlap (`#1403`, `#1499`); Elasticsearch dashboard counts when S3 cannot; S3 identifier-scoped conditional create; bulk-export Patient-compartment membership from `CompartmentDefinition`; HTS search `Bundle.total` and `_summary=count`; SIGINT/SIGTERM drain and OTLP flush. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins: bump all three (`helios-fhir`, `helios-auth`, `helios-observability`) to this merge SHA after push — `helios-observability` gained shutdown flush. Prior: 26 Sep `12216c82e`, tag `pre-merge-main-2026-09-26`.

26 Sep 2026: `main` `96b29a2de` (Helios `8a9303510` / 0.2.3, `#1507` bulk-export `meta.lastUpdated`) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-09-26` → `0c5d2a129`. Ledger SQLite 38 / Postgres 48. Workspace still 0.2.3. Conflicts (10): named ledger kept — insert Helios `search_index_date_range` (`#1391`) and `login_sessions` (`#1481`) **immediately after** `search_index_reference_target_id` / sqlite `secondary_sync_failures` and **before** fork-only slot-2/phase/dead-letter; discard integer `migrate_schema`; `migrate_v42_to_v43` and `migrate_v43_to_v44` do not stamp integers 43/44. Bundle PATCH takes Helios `#1393` validation and real FHIRPath (`apply_patch_for_version`) and keeps feat JSON-array and merge-object documents (`bundle_patch_format`). Refused-methods fixture stays `["not-supported", "value", "required"]`. Conditional PATCH falls back to `conditional_patch` when `prepare_conditional_patch` reports an unsupported capability. Storage transaction PATCH uses `prepare_bundle_patch` (AuditEvent 405, candidate validator, same-TX outbox enqueue unchanged). HTS inbound is test-container cleanup only; ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins: bump all three (`helios-fhir`, `helios-auth`, `helios-observability`) to this merge SHA after push — `helios-auth` session storage changed. Prior: 24 Sep `f8a5e0b0f`, tag `pre-merge-main-2026-09-24`.

24 Sep 2026: `main` `57f0eeed1` (Helios `a90564c9e` / 0.2.3, `#1487` postgres reindex groups) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-09-24` → `bdc064137`. Ledger unchanged SQLite 36 / Postgres 46 (no inbound schema steps). Workspace still 0.2.3. Conflicts (5): `hfs` `main.rs` keeps feat `with_ingest_validator` and Helios `with_independent_file_tasks`; `bulk_submit_worker` keeps both `ingest_validator` and `owned_file_executor`; postgres `search/writer.rs` takes Helios SQL-cause mapping (`#1463`); bundle `transaction.rs` delete keeps Helios search/FTS deletes and feat `maybe_enqueue_on_client`. Postgres `storage.rs` takes Helios guarded advisory-lock transactions (`#1460`–`#1487`) and re-inserts `maybe_enqueue_on_client` on that transaction (`insert_on_client` is generic over `GenericClient`). Delete reads the tombstone body for the outbox only when `HFS_SUBSCRIPTIONS_ENABLED` is on. No inbound HTS / fhir-gen / auth / observability. HTS ICD, BCP 47, ECL/FTS, and IG Publisher fork docs survived. HIS pins unchanged this wave (`helios-fhir`, `helios-auth`, `helios-observability` not in the diff). Prior: 23 Sep `d0accdef4`, tag `pre-merge-main-2026-09-23`.

23 Sep 2026: `main` `5bc35f320` (Helios `4ea298227` / 0.2.3, `#1469` postgres reindex byte limit) → `feat-clinical-reasoning`. Rollback tag `pre-merge-main-2026-09-23` → `68c34fd21`. Ledger SQLite 36 / Postgres 46. Workspace still 0.2.3. Conflicts (13): named ledger kept — insert Helios sqlite `secondary_sync_failures` (`#1334`) and postgres `secondary_sync_failures` + `search_index_reference_target_id` (`#1414`) **immediately after** `bulk_export_jobs_attempts` and **before** fork-only slot-2/phase/dead-letter; discard integer `migrate_schema`; `migrate_v41_to_v42` does not stamp integer 42. Helios `#1406` shared `apply_patch` taken (instance FHIRPath stays 501); feat JSON/merge Bundle PATCH kept (`["not-supported", "value", "required"]`). Composite dropped feat `conditional_patch` override (trait default syncs via composite `update`) and kept `conditional_matches` for Bundle PATCH. Auth keeps Redis JTI revocation **and** Helios PKCE `session` re-exports; inbound UI tests use `Principal::stub`. SQLite/Postgres `soft_delete` keeps `maybe_enqueue_on_conn`. No inbound HTS / flat `r*.rs` / fhir-gen. ES `:in` per-system terms, token-OR `INDEX_OR_CHUNK`, `:in` `$expand` paging, HTS ICD items 1–5 and BCP 47 fork docs survived. HIS pins: bump `helios-auth` (PKCE session + `#[non_exhaustive]` Principal) and `helios-observability` (`composite_metrics`) after this merge is pushed; `helios-fhir` unchanged. Prior: 21 Sep `eace579d0`, tag `pre-merge-main-2026-09-21`.
