# Regenerating FHIR models

`helios-fhir-gen` writes one flat file per version, the same layout as Helios:

| File |
|------|
| `crates/fhir/src/r4.rs` |
| `crates/fhir/src/r4b.rs` |
| `crates/fhir/src/r5.rs` |
| `crates/fhir/src/r6.rs` |

`pub mod r4;` in `crates/fhir/src/lib.rs` resolves `r4.rs`. Nothing Atrius-specific
lives in these files. On a merge, take Helios's flat file. If a `crates/fhir/src/r4/`
directory is also present, delete it — rustc error E0761 when `r4.rs` and `r4/`
both exist.

The directory layout (`r4/mod.rs`, `primitives/`, `complex_types/`, `resources/`)
was retired on 3 Dec 2026. Do not bring it back. `directory_output_helpers.rs`
is gone; the generator does not call it.

The former `crates/fhir-terminology` / `atrius-fhir-valueset-gen` path is
retired; sources live on branch `backup/fhir-terminology-and-valueset-gen`.
HTS plus `helios-fhir-validator` packs are the live terminology path.

## When to regenerate

After merging `main` / `upstream/main`, if Helios changed any of the four
`r*.rs` files beyond buildId / rustdoc churn, take those files from `main`.
Regenerate only when you change `crates/fhir-gen/src/` itself.

## Commands (repo root)

```bash
# Enable every version you want emitted. Default features are R4 only.
# Do not use --all-features (that turns on skip-r6-download).
cargo build -p helios-fhir-gen --features R4,R4B,R5,R6

# Input: crates/fhir-gen/resources/{VERSION}/
# Output: crates/fhir/src/{r4,r4b,r5,r6}.rs
# Must run from the workspace root.
./target/debug/helios-fhir-gen --all

cargo fmt --all

# Shape check vs Helios (ignores rustdoc and timestamps).
./scripts/diff-fhir-model-signatures.py
```

One-liner:

```bash
cargo run -p helios-fhir-gen --features R4,R4B,R5,R6 -- --all
```

Single version (smoke test):

```bash
cargo run -p helios-fhir-gen --features R4 -- R4
```

Checked-in R6 JSON, no `build.fhir.org` fetch:

```bash
cargo build -p helios-fhir-gen --features R4,R4B,R5,R6,skip-r6-download
./target/debug/helios-fhir-gen --all
```

`--compartments-only` refreshes `crates/fhir/src/compartment_expressions/`
and skips the per-version files.

## What to commit vs discard

**Commit**

- `crates/fhir/src/r4.rs` `r4b.rs` `r5.rs` `r6.rs` (and `compartment_expressions/` if that ran)
- Generator source changes under `crates/fhir-gen/src/` if you made them

**Do not commit** unless you intend a spec-fixture bump

- `crates/fhir-gen/resources/R6/*`
- `crates/fhir/tests/data/{json,xml}/R6/*`

Ordinary `cargo` builds with the `R6` feature keep the checked-in snapshot.
`HELIOS_R6_REFRESH=1` downloads the current `build.fhir.org` build and will
dirty those trees. That download is ahead of Helios until Helios commits it.
Throw it away with `git restore --source=HEAD --worktree` on the two trees.
A real bump refreshes definitions, examples, and `r6.rs` from the same build.

## Confirming upstream shape actually landed

`./scripts/diff-fhir-model-signatures.py` compares struct fields, enum
variants, and `#[fhir_*]` payloads to `upstream/main`'s flat files (falls
back to `origin/main`). Exit 0 means the flat files match Helios shape.
Exit 1 prints the type names that drifted.

```bash
./scripts/diff-fhir-model-signatures.py --version r4
./scripts/diff-fhir-model-signatures.py --helios-ref origin/main
```

Spot-check after a ViewDefinition-class change: the `ViewDefinition` struct
in `crates/fhir/src/r4.rs` (and r4b/r5/r6) should match Helios's.
