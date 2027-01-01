#!/usr/bin/env bash
# Expand a local Atrius IG FHIR NPM package (.tgz) for cache seeding.
#
# Source order, local files only:
#   1. ATRIUS_IG_PACKAGE_TGZ
#   2. $ATRIUS_IG_REPO/output/package.tgz  (default: ../../AtriusIGDraft)
#   3. manifests/atrius-ig-package.tgz in this checkout
#
# This script does not download a package. The staging URL
# https://atrius.in/fhir/r4/atrius-in/package.tgz is not used.
#
# Usage:
#   ./scripts/load-atrius-ig-package.sh
#   ATRIUS_IG_PACKAGE_TGZ=/path/to/package.tgz ./scripts/load-atrius-ig-package.sh
#
# Prints expanded directory path on stdout (for ATRIUS_IG_EXPANDED).
# Prefer ./scripts/setup-atrius-profile-registry.sh, which also seeds
# HFS_FHIR_PACKAGE_CACHE from this expansion.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARBALL="${ATRIUS_IG_PACKAGE_TGZ:-}"
IG_REPO="${ATRIUS_IG_REPO:-${ATRIUS_IG_DRAFT:-${ROOT}/../../AtriusIGDraft}}"
# Default under manifests/ (gitignored); setup-atrius-profile-registry.sh copies
# into data/fhir-packages/{name}/{version}/ for HFS_FHIR_PACKAGE_CACHE.
EXPAND_DIR="${ATRIUS_IG_EXPANDED:-${ROOT}/manifests/atrius-ig-package}"

if [[ -z "${TARBALL}" && -f "${IG_REPO}/output/package.tgz" ]]; then
  TARBALL="${IG_REPO}/output/package.tgz"
fi
if [[ -z "${TARBALL}" && -f "${ROOT}/manifests/atrius-ig-package.tgz" ]]; then
  TARBALL="${ROOT}/manifests/atrius-ig-package.tgz"
fi

if [[ -z "${TARBALL}" || ! -f "${TARBALL}" ]]; then
  echo "No local Atrius IG package found." >&2
  echo "Build AtriusIGDraft (output/package.tgz), set ATRIUS_IG_PACKAGE_TGZ," >&2
  echo "or vendor manifests/atrius-ig-package.tgz." >&2
  exit 1
fi

mkdir -p "${EXPAND_DIR}"
rm -rf "${EXPAND_DIR:?}/"*

echo "Using local package ${TARBALL}" >&2
tar -xzf "${TARBALL}" -C "${EXPAND_DIR}" --strip-components=1

if [[ ! -f "${EXPAND_DIR}/package.json" ]]; then
  echo "Expanded package missing package.json in ${EXPAND_DIR}" >&2
  exit 1
fi

echo "${EXPAND_DIR}"
