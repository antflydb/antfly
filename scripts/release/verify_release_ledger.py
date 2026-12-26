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

"""Verify a promoted release subset against its immutable release ledger."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from release_channels import NIGHTLY_PATTERN
from release_lines import nightly_line, validate_provenance

# RFC 9909 SubjectPublicKeyInfo for pure SLH-DSA-SHA2-256s. The
# AlgorithmIdentifier has no parameters and the BIT STRING has 64 key bytes.
SLH_DSA_SHA2_256S_SPKI_PREFIX = bytes.fromhex("3050300b0609608648016503040318034100")
SLH_DSA_SHA2_256S_SIGNATURE_SIZE = 29_792
RELEASE_LEDGER_SIGNATURE_CONTEXT = "antfly-release-ledger-v1"


def inferred_scope(entry: dict[str, object]) -> str:
    scope = entry.get("scope")
    if scope in {"runtime", "cli", "support"}:
        return str(scope)
    kind = entry.get("kind")
    if kind == "runtime-archive":
        return "runtime"
    if kind in {"cli-manifest", "python-wheel", "npm-package"}:
        return "cli"
    return "support"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verified_ledger_bytes(ledger_path: Path, expected_digest: str) -> bytes:
    if not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
        raise SystemExit("ledger SHA-256 must be exactly 64 hexadecimal characters")
    ledger_bytes = ledger_path.read_bytes()
    actual_ledger_digest = hashlib.sha256(ledger_bytes).hexdigest()
    if actual_ledger_digest != expected_digest:
        raise SystemExit(
            "release ledger digest differs:\n"
            f"expected: {expected_digest}\nactual:   {actual_ledger_digest}"
        )
    return ledger_bytes


def verify_slh_dsa_signature(
    ledger_bytes: bytes, public_key_path: Path, signature_path: Path, openssl: str
) -> None:
    """Check the exact ledger bytes against an independently provisioned key."""
    key_size = len(SLH_DSA_SHA2_256S_SPKI_PREFIX) + 64
    with public_key_path.open("rb") as source:
        public_key = source.read(key_size + 1)
    if len(public_key) != key_size or not public_key.startswith(
        SLH_DSA_SHA2_256S_SPKI_PREFIX
    ):
        raise SystemExit("release verifier must be a DER SLH-DSA-SHA2-256s public key")
    with signature_path.open("rb") as source:
        signature = source.read(SLH_DSA_SHA2_256S_SIGNATURE_SIZE + 1)
    if len(signature) != SLH_DSA_SHA2_256S_SIGNATURE_SIZE:
        raise SystemExit("release ledger has an invalid SLH-DSA signature size")

    with tempfile.TemporaryDirectory(prefix="antfly-release-verification-") as temp:
        directory = Path(temp)
        key_file = directory / "release-key.der"
        signature_file = directory / "ledger.sig"
        ledger_file = directory / "ledger.json"
        key_file.write_bytes(public_key)
        signature_file.write_bytes(signature)
        ledger_file.write_bytes(ledger_bytes)
        try:
            result = subprocess.run(
                [
                    openssl,
                    "pkeyutl",
                    "-verify",
                    "-rawin",
                    "-pubin",
                    "-keyform",
                    "DER",
                    "-inkey",
                    str(key_file),
                    "-in",
                    str(ledger_file),
                    "-sigfile",
                    str(signature_file),
                    "-pkeyopt",
                    f"context-string:{RELEASE_LEDGER_SIGNATURE_CONTEXT}",
                ],
                capture_output=True,
                timeout=60,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise SystemExit(f"SLH-DSA verifier could not run: {error}") from error
        if result.returncode:
            raise SystemExit("release ledger SLH-DSA signature verification failed")


def verify_payload(
    ledger_path: Path,
    payload_dir: Path,
    tag: str,
    commit: str,
    ledger_sha256: str,
    scope: str | None = None,
    release_line_policy: dict[str, object] | None = None,
) -> str:
    actual_ledger_digest = ledger_sha256.lower()
    ledger = json.loads(
        verified_ledger_bytes(ledger_path, actual_ledger_digest).decode("utf-8")
    )
    schema_version = ledger.get("schema_version")
    if schema_version not in {1, 2, 3, 4, 5}:
        raise SystemExit("unsupported release ledger schema")
    if ledger.get("tag") != tag or ledger.get("commit") != commit:
        raise SystemExit("release ledger does not match the requested tag and commit")
    if schema_version in {4, 5}:
        for field in ("build_controller_commit", "promotion_controller_commit"):
            if not re.fullmatch(r"[0-9a-f]{40}", str(ledger.get(field, ""))):
                raise SystemExit(f"release ledger has an invalid {field}")
    if schema_version == 5:
        release_line = ledger.get("release_line")
        source_ref = ledger.get("source_ref")
        source_ref_head = ledger.get("source_ref_head")
        if not isinstance(release_line, str) or not isinstance(source_ref, str):
            raise SystemExit("release ledger has invalid source provenance")
        if not re.fullmatch(r"[0-9a-f]{40}", str(source_ref_head)):
            raise SystemExit("release ledger has invalid source provenance")
        if NIGHTLY_PATTERN.fullmatch(tag):
            expected = nightly_line()
            if release_line != expected.name or source_ref != expected.source_ref:
                raise SystemExit("release ledger has invalid nightly source provenance")
        else:
            validate_provenance(
                tag,
                release_line,
                source_ref,
                release_line_policy,
                allow_closed=True,
            )

    entries: dict[str, dict[str, object]] = {}
    ledger_artifacts = ledger.get("artifacts")
    if not isinstance(ledger_artifacts, list) or not ledger_artifacts:
        raise SystemExit("release ledger contains no artifacts")
    for entry in ledger_artifacts:
        if not isinstance(entry, dict):
            raise SystemExit("release ledger contains an invalid artifact")
        name = entry.get("name")
        if (
            not isinstance(name, str)
            or not name
            or name != Path(name).name
            or name in entries
        ):
            raise SystemExit("release ledger contains an invalid or duplicate artifact")
        if schema_version in {2, 3, 4, 5} and entry.get("scope") not in {
            "runtime",
            "cli",
            "support",
        }:
            raise SystemExit(f"release ledger artifact has invalid scope: {name}")
        entries[name] = entry

    if "build_profile" in ledger:
        from release_channels import resolve_channel
        from release_profiles import PROFILES, expected_runtime_names

        profile = ledger["build_profile"]
        if profile not in PROFILES:
            raise SystemExit("release ledger has an invalid build profile")
        _, channel = resolve_channel(tag, allow_legacy=True)
        if profile == "prerelease" and channel["tag_kind"] != "prerelease":
            raise SystemExit("prerelease build profile requires a prerelease channel")
        if not isinstance(ledger.get("platforms"), list):
            raise SystemExit("release ledger is missing its platform inventory")
        expected_runtime = expected_runtime_names(
            tag.removeprefix("v"),
            ledger.get("build_contract_schema"),
            profile,
            ledger["platforms"],
        )
        actual_runtime = {
            name
            for name, entry in entries.items()
            if entry.get("kind") == "runtime-archive"
        }
        if actual_runtime != expected_runtime:
            raise SystemExit(
                "release ledger runtime archives differ from its build profile"
            )
        cli_entries = [
            entry for entry in entries.values() if inferred_scope(entry) == "cli"
        ]
        if (profile == "prerelease" and cli_entries) or (
            profile == "full" and not cli_entries
        ):
            raise SystemExit("release ledger CLI scope differs from its build profile")

    if scope:
        expected_names = {
            name for name, entry in entries.items() if inferred_scope(entry) == scope
        }
    else:
        expected_names = set(entries)
    if not expected_names:
        raise SystemExit(f"release ledger has no {scope} artifacts")
    actual_names = {
        path.name
        for path in payload_dir.iterdir()
        if path.is_file() and path.resolve() != ledger_path.resolve()
    }
    if actual_names != expected_names:
        scope_description = scope or "payload"
        raise SystemExit(
            f"release {scope_description} scope mismatch: "
            f"expected {sorted(expected_names)}, got {sorted(actual_names)}"
        )

    verified = 0
    for path in sorted(payload_dir.iterdir()):
        if not path.is_file() or path.resolve() == ledger_path.resolve():
            continue
        entry = entries.get(path.name)
        if entry is None:
            raise SystemExit(
                f"promoted artifact is absent from release ledger: {path.name}"
            )
        if (
            entry.get("sha256") != sha256(path)
            or entry.get("size") != path.stat().st_size
        ):
            raise SystemExit(
                f"promoted artifact differs from release ledger: {path.name}"
            )
        verified += 1

    if verified == 0:
        raise SystemExit("no promoted artifacts were verified")
    print(
        f"verified {verified} promoted artifacts against release ledger "
        f"{actual_ledger_digest}"
    )
    return actual_ledger_digest


def materialize_scope(
    ledger_path: Path,
    source_dir: Path,
    payload_dir: Path,
    tag: str,
    commit: str,
    ledger_sha256: str,
    scope: str,
) -> str:
    """Copy a ledger-defined scope only after authenticating the full payload."""
    verify_payload(ledger_path, source_dir, tag, commit, ledger_sha256)
    if payload_dir.exists() and any(payload_dir.iterdir()):
        raise SystemExit("scope destination must be empty")
    ledger = json.loads(
        verified_ledger_bytes(ledger_path, ledger_sha256.lower()).decode("utf-8")
    )
    names = [
        entry["name"] for entry in ledger["artifacts"] if inferred_scope(entry) == scope
    ]
    if not names:
        raise SystemExit(f"release ledger has no {scope} artifacts")
    payload_dir.mkdir(parents=True, exist_ok=True)
    for name in names:
        shutil.copyfile(source_dir / name, payload_dir / name)
    return verify_payload(ledger_path, payload_dir, tag, commit, ledger_sha256, scope)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--payload-dir", required=True, type=Path)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--ledger-sha256", required=True)
    parser.add_argument(
        "--slh-dsa-public-key",
        type=Path,
        help="independently provisioned DER SLH-DSA-SHA2-256s release verifier",
    )
    parser.add_argument(
        "--slh-dsa-signature", type=Path, help="detached release ledger signature"
    )
    parser.add_argument(
        "--openssl", default="openssl", help="trusted OpenSSL 3.5+ executable"
    )
    parser.add_argument(
        "--scope",
        choices=("runtime", "cli", "support"),
        help="require the payload directory to contain the complete named scope",
    )
    parser.add_argument(
        "--materialize-from",
        type=Path,
        help="verify the complete source payload, then copy exactly --scope into --payload-dir",
    )
    args = parser.parse_args()
    if (args.slh_dsa_public_key is None) != (args.slh_dsa_signature is None):
        parser.error(
            "--slh-dsa-public-key and --slh-dsa-signature must be supplied together"
        )
    if args.slh_dsa_public_key is not None:
        verify_slh_dsa_signature(
            verified_ledger_bytes(args.ledger, args.ledger_sha256.lower()),
            args.slh_dsa_public_key,
            args.slh_dsa_signature,
            args.openssl,
        )
    if args.materialize_from is not None:
        if args.scope is None:
            parser.error("--materialize-from requires --scope")
        materialize_scope(
            args.ledger,
            args.materialize_from,
            args.payload_dir,
            args.tag,
            args.commit,
            args.ledger_sha256,
            args.scope,
        )
        return 0

    verify_payload(
        args.ledger,
        args.payload_dir,
        args.tag,
        args.commit,
        args.ledger_sha256,
        args.scope,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
