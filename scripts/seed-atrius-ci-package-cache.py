#!/usr/bin/env python3
"""Seed data/fhir-packages from a local Atrius IG tarball.

GitHub-hosted Atrius CI checks out a tree with no package cache
(`/data/fhir-packages/` is gitignored). The feedback ring starts hfs with
`HFS_FHIR_PACKAGES=atrius.fhir.india.r4@0.1.0` and enforce-mode validation,
so boot fails unless that package is already on disk.

The package is never downloaded. Lookup order:

1. `ATRIUS_IG_PACKAGE_TGZ` if set
2. `$ATRIUS_IG_REPO/output/package.tgz` (default: sibling `AtriusIGDraft`)
3. `manifests/atrius-ig-package.tgz` vendored in this checkout for CI
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tarfile
from pathlib import Path

EXPECTED_NAME = "atrius.fhir.india.r4"
EXPECTED_VERSION = "0.1.0"
REQUIRED_FILES = (
    "package.json",
    "StructureDefinition-atrius-in-guidanceresponse.json",
    "CodeSystem-atrius-in-cds-override-reason.json",
)


def skip_member(member: tarfile.TarInfo) -> bool:
    parts = Path(member.name).parts
    return any(part.startswith("._") or part == ".DS_Store" for part in parts)


def package_root(extracted_dir: Path) -> Path:
    nested = extracted_dir / "package"
    if (nested / "package.json").is_file():
        return nested
    if (extracted_dir / "package.json").is_file():
        return extracted_dir
    raise SystemExit(f"expanded tarball has no package.json under {extracted_dir}")


def local_ig_tarball(root: Path) -> Path | None:
    ig_repo = Path(os.environ.get("ATRIUS_IG_REPO", root.parent.parent / "AtriusIGDraft"))
    candidate = ig_repo / "output" / "package.tgz"
    return candidate if candidate.is_file() else None


def resolve_tarball(root: Path) -> Path:
    explicit = os.environ.get("ATRIUS_IG_PACKAGE_TGZ")
    if explicit:
        path = Path(explicit)
        if not path.is_file():
            raise SystemExit(f"ATRIUS_IG_PACKAGE_TGZ not found: {path}")
        return path

    local = local_ig_tarball(root)
    if local is not None:
        return local

    vendored = root / "manifests" / "atrius-ig-package.tgz"
    if vendored.is_file():
        return vendored

    raise SystemExit(
        "no local Atrius IG package found; expected "
        "$ATRIUS_IG_REPO/output/package.tgz or manifests/atrius-ig-package.tgz"
    )


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    tgz = resolve_tarball(root)
    cache = Path(os.environ.get("HFS_FHIR_PACKAGE_CACHE", root / "data/fhir-packages"))

    extracted_dir = cache / ".extract-ci"
    if extracted_dir.exists():
        shutil.rmtree(extracted_dir)
    extracted_dir.mkdir(parents=True)

    with tarfile.open(tgz, "r:gz") as archive:
        members = [member for member in archive.getmembers() if not skip_member(member)]
        archive.extractall(extracted_dir, members=members, filter="data")

    extracted = package_root(extracted_dir)
    manifest = json.loads((extracted / "package.json").read_text(encoding="utf-8"))
    name = manifest.get("name")
    version = manifest.get("version")
    if name != EXPECTED_NAME or version != EXPECTED_VERSION:
        raise SystemExit(
            f"{tgz} is {name}@{version}, expected {EXPECTED_NAME}@{EXPECTED_VERSION}"
        )

    dest = cache / name / version
    if dest.exists():
        shutil.rmtree(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(extracted), str(dest))
    shutil.rmtree(extracted_dir, ignore_errors=True)

    missing = [filename for filename in REQUIRED_FILES if not (dest / filename).is_file()]
    if missing:
        raise SystemExit(f"seeded package missing {missing} in {dest}")

    print(f"seeded {name}@{version} from {tgz} → {dest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
