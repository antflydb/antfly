#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Build the Antfly release payload and manifest files."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from release_channels import build_release_spec
from validate_source_contract import requires_embedded_zig_source

SOURCE_MANIFEST = "source-snapshot.json"
RELEASE_SPEC = "release-spec.json"
REQUIRED_SOURCE_FILES = {"install.sh", "openapi.yaml"}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def copy_payload_file(src: Path, out_dir: Path) -> Path:
    if not src.exists():
        raise SystemExit(f"missing release payload file: {src}")
    dst = out_dir / src.name
    shutil.copy2(src, dst)
    return dst


def artifact_kind(path: Path) -> str:
    name = path.name
    if name.startswith(
        (
            "antfly_",
            "antfly-embedded_",
            "antfly-embedded-source_",
            "antfly-lite_",
            "antfly-inference_",
        )
    ) and name.endswith(".tar.gz"):
        return "runtime-archive"
    if name.endswith("_checksums.txt"):
        return "checksums"
    if name == "install.sh":
        return "installer"
    if name == "openapi.yaml":
        return "openapi"
    if name == SOURCE_MANIFEST:
        return "source-manifest"
    if name == RELEASE_SPEC:
        return "release-spec"
    if name == "cli-snapshot.json":
        return "cli-manifest"
    if name.endswith(".whl"):
        return "python-wheel"
    if name.endswith(".tgz"):
        return "npm-package"
    return "support"


def artifact_scope(kind: str) -> str:
    if kind == "runtime-archive":
        return "runtime"
    if kind in {"cli-manifest", "python-wheel", "npm-package"}:
        return "cli"
    return "support"


def generated_at(repo_root: Path, commit: str) -> str:
    raw_epoch = os.environ.get("SOURCE_DATE_EPOCH")
    if raw_epoch is None:
        result = subprocess.run(
            ["git", "-C", str(repo_root), "show", "-s", "--format=%ct", commit],
            check=True,
            capture_output=True,
            text=True,
        )
        raw_epoch = result.stdout.strip()
    try:
        epoch = int(raw_epoch)
    except ValueError as exc:
        raise SystemExit(f"invalid release source timestamp: {raw_epoch}") from exc
    return (
        datetime.fromtimestamp(epoch, timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )


def verify_source_snapshot(source_dir: Path, commit: str) -> list[Path]:
    manifest_path = source_dir / SOURCE_MANIFEST
    if not manifest_path.is_file():
        raise SystemExit(f"missing release source manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema_version") != 1 or manifest.get("commit") != commit:
        raise SystemExit("release source snapshot does not match the release commit")
    entries = manifest.get("artifacts")
    if not isinstance(entries, list):
        raise SystemExit("release source snapshot contains no artifacts")

    verified: list[Path] = []
    names: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise SystemExit("release source snapshot contains an invalid artifact")
        name = entry.get("name")
        if not isinstance(name, str) or name != Path(name).name or name in names:
            raise SystemExit(
                "release source snapshot contains an invalid artifact name"
            )
        path = source_dir / name
        if (
            not path.is_file()
            or entry.get("size") != path.stat().st_size
            or entry.get("sha256") != sha256(path)
        ):
            raise SystemExit(f"release source artifact differs from manifest: {name}")
        names.add(name)
        verified.append(path)
    if names != REQUIRED_SOURCE_FILES:
        raise SystemExit(
            f"release source artifact set mismatch: expected {sorted(REQUIRED_SOURCE_FILES)}, got {sorted(names)}"
        )
    return [*verified, manifest_path]


def verify_release_spec(
    path: Path, tag: str, commit: str, repo_root: Path | None = None
) -> dict[str, object]:
    if not path.is_file():
        raise SystemExit(f"missing release spec: {path}")
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise SystemExit("release spec does not match the release identity")
    build_controller_commit = document.get("build_controller_commit")
    channel = document.get("channel")
    if not isinstance(build_controller_commit, str) or not isinstance(channel, str):
        raise SystemExit("release spec does not match the release identity")
    platforms = None
    if document.get("build_profile") is not None:
        from release_profiles import controller_platform_inventory

        platforms = controller_platform_inventory(
            build_controller_commit,
            document["build_profile"],
            repo_root,
        )
    build_contract_schema = document.get("build_contract_schema")
    schema_version = document.get("schema_version")
    if schema_version == 4:
        expected = build_release_spec(
            tag,
            channel,
            commit,
            build_controller_commit,
            build_contract_schema=build_contract_schema,
            build_profile=document.get("build_profile"),
        ).document(platforms=platforms)
    elif schema_version == 5:
        release_line = document.get("release_line")
        source_ref = document.get("source_ref")
        source_ref_head = document.get("source_ref_head")
        if not all(
            isinstance(value, str)
            for value in (release_line, source_ref, source_ref_head)
        ):
            raise SystemExit("release spec does not match the release identity")
        expected = build_release_spec(
            tag,
            channel,
            commit,
            build_controller_commit,
            release_line=release_line,
            source_ref=source_ref,
            source_ref_head=source_ref_head,
            build_contract_schema=build_contract_schema,
            build_profile=document.get("build_profile"),
        ).document(platforms=platforms)
    else:
        raise SystemExit("release spec uses an unsupported schema")
    if document != expected:
        raise SystemExit("release spec does not match the release identity")
    return document


def collect_runtime_archives(
    archive_dir: Path,
    schema: int,
    profile: str | None = None,
    version: str | None = None,
    inventory: list[dict[str, str]] | None = None,
) -> list[Path]:
    from release_profiles import expected_runtime_names, products_for_profile

    products = products_for_profile(schema, profile)
    if profile is not None:
        if version is None:
            raise SystemExit("explicit build profiles require a release version")
        expected = expected_runtime_names(version, schema, profile, inventory)
        expected.discard(f"antfly-embedded-source_{version}.tar.gz")
        actual = {path.name for path in archive_dir.glob("*.tar.gz")}
        if actual != expected:
            raise SystemExit(
                f"release profile archive set mismatch: expected {sorted(expected)}, got {sorted(actual)}"
            )
    server_archives = sorted(archive_dir.glob("antfly_*.tar.gz"))
    if not server_archives:
        raise SystemExit(f"no antfly release archives found in {archive_dir}")
    archives = list(server_archives)
    for product in products[1:]:
        prefix = f"antfly-{product}"
        matching = [
            archive_dir / f"{prefix}_{archive.name.removeprefix('antfly_')}"
            for archive in server_archives
        ]
        missing = [archive.name for archive in matching if not archive.is_file()]
        if missing:
            raise SystemExit(
                f"missing matching {prefix} release archives: {', '.join(missing)}"
            )
        archives.extend(matching)
    return sorted(archives)


def verify_embedded_source(directory: Path, version: str, commit: str) -> list[Path]:
    manifest = directory / "embedded-zig-source.json"
    document = json.loads(manifest.read_text())
    archive_name = f"antfly-embedded-source_{version}.tar.gz"
    archive = directory / archive_name
    package_hash = directory / (archive_name + ".zig-hash")
    if (
        document.get("schema_version") != 1
        or document.get("version") != version
        or document.get("commit") != commit
        or document.get("working_tree") is not False
        or document.get("archive") != archive_name
    ):
        raise SystemExit("embedded Zig source identity differs from release")
    if (
        document.get("sha256") != sha256(archive)
        or document.get("zig_hash") != package_hash.read_text().strip()
        or not re.fullmatch(
            r"antfly_embedded-[A-Za-z0-9.+_-]+", document.get("zig_hash", "")
        )
    ):
        raise SystemExit("embedded Zig source archive or package hash differs")
    if {p.name for p in directory.iterdir()} != {
        manifest.name,
        archive.name,
        package_hash.name,
    }:
        raise SystemExit("embedded Zig source artifact set differs")
    return [archive, package_hash, manifest]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tag", required=True, help="release tag, for example v0.2.0-rc.1"
    )
    parser.add_argument("--commit", required=True, help="commit SHA for this release")
    parser.add_argument(
        "--archive-dir",
        type=Path,
        required=True,
        help="directory containing matching runtime archives declared by the source build contract",
    )
    parser.add_argument(
        "--embedded-source-dir",
        type=Path,
        help="commit-bound Apache Zig package artifacts (schema 5+)",
    )
    parser.add_argument(
        "--extra-dir",
        type=Path,
        help="directory containing prebuilt registry package artifacts",
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        required=True,
        help="directory containing commit-bound support files and source-snapshot.json",
    )
    parser.add_argument(
        "--out-dir", type=Path, required=True, help="output payload directory"
    )
    parser.add_argument("--release-spec", type=Path, required=True)
    parser.add_argument(
        "--promotion-controller-commit",
        required=True,
        help="exact default-branch controller running this promotion",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    tag = args.tag
    version = tag.removeprefix("v")
    prerelease = "-" in version
    release_spec = verify_release_spec(args.release_spec, tag, args.commit)
    if not re.fullmatch(r"[0-9a-f]{40}", args.promotion_controller_commit):
        raise SystemExit(
            f"invalid promotion controller commit: {args.promotion_controller_commit}"
        )

    out_dir = args.out_dir.resolve()
    if out_dir.exists() and any(out_dir.iterdir()):
        raise SystemExit(f"release payload directory must be empty: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)

    copied: list[Path] = []
    archives = collect_runtime_archives(
        args.archive_dir,
        release_spec["build_contract_schema"],
        release_spec.get("build_profile"),
        version,
        release_spec.get("platforms"),
    )

    for archive in archives:
        copied.append(copy_payload_file(archive, out_dir))

    registry_versions = (
        release_spec["registry_versions"] if "build_profile" in release_spec else None
    )
    if release_spec.get("build_profile") == "prerelease" and args.extra_dir:
        raise SystemExit("prerelease profile does not include CLI package snapshots")
    if release_spec.get("build_profile") == "full" and args.extra_dir is None:
        raise SystemExit("full profile requires a CLI package snapshot")
    if args.extra_dir:
        extra_files = sorted(
            path for path in args.extra_dir.iterdir() if path.is_file()
        )
        if not extra_files:
            raise SystemExit(f"no extra release artifacts found in {args.extra_dir}")
        for extra in extra_files:
            if any(path.name == extra.name for path in copied):
                raise SystemExit(f"duplicate release payload file: {extra.name}")
            copied.append(copy_payload_file(extra, out_dir))
        cli_manifest = json.loads((args.extra_dir / "cli-snapshot.json").read_text())
        if (
            cli_manifest.get("commit") != args.commit
            or cli_manifest.get("version") != version
        ):
            raise SystemExit(
                "CLI snapshot does not match the release version and commit"
            )
        cli_registry_versions = cli_manifest.get("registry_versions")
        release_registry_versions = release_spec["registry_versions"]
        assert isinstance(release_registry_versions, dict)
        expected_cli_registry_versions = {
            key: release_registry_versions[key]
            for key in (
                ("npm",)
                if cli_manifest.get("schema_version") == 2
                else ("npm", "python")
            )
        }
        if cli_registry_versions != expected_cli_registry_versions:
            raise SystemExit("CLI registry versions do not match the release spec")
        registry_versions = release_registry_versions

    if release_spec.get(
        "build_profile"
    ) != "prerelease" and requires_embedded_zig_source(
        release_spec["build_contract_schema"]
    ):
        if args.embedded_source_dir is None:
            raise SystemExit(
                f"build contract schema {release_spec['build_contract_schema']} "
                "requires Apache Zig source package artifacts"
            )
        for source in verify_embedded_source(
            args.embedded_source_dir, version, args.commit
        ):
            copied.append(copy_payload_file(source, out_dir))
    elif args.embedded_source_dir is not None:
        raise SystemExit(
            "historical build contract does not declare a Zig source package"
        )

    checksums = out_dir / "antfly_zig_checksums.txt"
    with checksums.open("w", encoding="utf-8") as dst:
        for archive in copied:
            if artifact_kind(archive) == "runtime-archive":
                dst.write(f"{sha256(archive)}  {archive.name}\n")
    copied.append(checksums)

    for source in verify_source_snapshot(args.source_dir, args.commit):
        copied.append(copy_payload_file(source, out_dir))
    spec_copy = out_dir / RELEASE_SPEC
    shutil.copy2(args.release_spec, spec_copy)
    copied.append(spec_copy)

    release_generated_at = generated_at(repo_root, args.commit)
    artifacts = []
    for path in copied:
        kind = artifact_kind(path)
        artifacts.append(
            {
                "name": path.name,
                "kind": kind,
                "scope": artifact_scope(kind),
                "size": path.stat().st_size,
                "sha256": sha256(path),
            }
        )
    metadata = {
        "tag": tag,
        "version": version,
        "commit": args.commit,
        "build_controller_commit": release_spec["build_controller_commit"],
        "promotion_controller_commit": args.promotion_controller_commit,
        "prerelease": prerelease,
        "generated_at": release_generated_at,
        "registry_versions": registry_versions,
        "artifacts": artifacts,
    }
    if release_spec["schema_version"] == 5:
        metadata.update(
            {
                "release_line": release_spec["release_line"],
                "source_ref": release_spec["source_ref"],
                "source_ref_head": release_spec["source_ref_head"],
            }
        )

    if "build_profile" in release_spec:
        metadata.update(
            {
                key: release_spec[key]
                for key in ("build_profile", "build_contract_schema", "platforms")
            }
        )

    metadata_path = out_dir / "metadata.json"
    artifacts_path = out_dir / "artifacts.json"
    metadata_path.write_text(
        json.dumps(metadata, separators=(",", ":")) + "\n", encoding="utf-8"
    )
    ledger_artifacts = [
        *artifacts,
        {
            "name": metadata_path.name,
            "kind": "support",
            "scope": "support",
            "size": metadata_path.stat().st_size,
            "sha256": sha256(metadata_path),
        },
    ]
    ledger = {
        "tag": tag,
        "version": version,
        "commit": args.commit,
        "build_controller_commit": release_spec["build_controller_commit"],
        "promotion_controller_commit": args.promotion_controller_commit,
        "schema_version": release_spec["schema_version"],
        "generated_at": release_generated_at,
        "registry_versions": registry_versions,
        "artifacts": ledger_artifacts,
    }
    if release_spec["schema_version"] == 5:
        ledger.update(
            {
                "release_line": release_spec["release_line"],
                "source_ref": release_spec["source_ref"],
                "source_ref_head": release_spec["source_ref_head"],
            }
        )
    if "build_profile" in release_spec:
        ledger.update(
            {
                key: release_spec[key]
                for key in ("build_profile", "build_contract_schema", "platforms")
            }
        )
    artifacts_path.write_text(
        json.dumps(ledger, indent=2) + "\n",
        encoding="utf-8",
    )

    print(f"wrote release payload to {out_dir}")
    for path in sorted(out_dir.iterdir()):
        if path.is_file():
            print(f"  {path.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
