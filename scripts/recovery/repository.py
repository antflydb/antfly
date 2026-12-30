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

"""Authenticate retained repository manifests and all referenced archive wrappers."""

import hashlib
import json
import re
import stat
import subprocess
import time
from pathlib import Path

from . import operation_control
from .archives import PLAIN_AFE_PAYLOADS
from .authority import open_pinned, pin_file
from .evidence import file_generation, unique_fields
from .generations import current_generations
from .manifest_trust import trust_pin
from .native import native_report, verification_deadline
from .retained_dependencies import local_archive_ciphers, retirement_result

MAX_REPOSITORY_MANIFEST_BYTES = 64 * 1024 * 1024


def append_limits(command, args):
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    if args.max_expanded_bytes is not None:
        command.extend(("--max-expanded-bytes", str(args.max_expanded_bytes)))


def native_objects(manifest):
    if (
        manifest["representation"] != "portable"
        or manifest["mode"] != "full"
        or manifest["compatibility"]["storage_engine"] != "native-encrypted-portable"
        or manifest["compression"] != "none"
        or manifest.get("encryption") is not None
    ):
        raise ValueError("unsupported native backup manifest")

    roles = {"catalog.afe": "catalog"}
    if not all(
        isinstance(manifest[field], list) for field in ("shards", "objects", "blobs")
    ):
        raise ValueError("invalid native backup inventory")
    if not manifest["shards"]:
        raise ValueError("native backup must contain a shard")
    for shard in manifest["shards"]:
        if type(shard["group_id"]) is not int or not 0 < shard["group_id"] < 2**64:
            raise ValueError("invalid native shard identity")
        path = f"shard-{shard['group_id']}.afe"
        if shard["object_paths"] != [path] or path in roles:
            raise ValueError("unexpected native shard inventory")
        roles[path] = "encrypted_shard"

    blobs = {blob["content_sha256"]: blob for blob in manifest["blobs"]}
    if len(blobs) != len(manifest["blobs"]):
        raise ValueError("duplicate native backup blob")
    for obj in manifest["objects"]:
        path = obj["logical_path"]
        digest = obj["content_sha256"]
        blob = blobs.pop(digest)
        if (
            obj["role"] != roles.pop(path)
            or not re.fullmatch("[0-9a-f]{64}", digest)
            or blob["storage_sha256"] != digest
            or blob["compression"] != "none"
            or blob.get("encryption_key_id") is not None
            or type(obj["logical_size_bytes"]) is not int
            or not 0 < obj["logical_size_bytes"] < 2**64
            or type(blob["stored_size_bytes"]) is not int
            or obj["logical_size_bytes"] != blob["stored_size_bytes"]
            or (
                "logical_size_bytes" in blob
                and (
                    type(blob["logical_size_bytes"]) is not int
                    or blob["logical_size_bytes"] != obj["logical_size_bytes"]
                )
            )
            or blob.get("representative_object_path", path) != path
            or (path == "catalog.afe" and digest != manifest["catalog_sha256"])
        ):
            raise ValueError("unexpected native backup object")
    if roles or blobs:
        raise ValueError("incomplete native backup inventory")
    return manifest["objects"]


def native_profile(copy, args):
    profile_name = copy.get("recovery_profile")
    if profile_name is None:
        profile = dict(
            policy=args.inventory.parent / copy["policy"],
            catalog_keyring=args.native_catalog_keyring,
            shard_keyring=args.archive_keyring,
        )
    else:
        profile = args.native_profiles.get(profile_name, {})
    return profile


def native_authorities(copy, args):
    """Inputs that must stay stable across the full recovery selection."""
    profile = native_profile(copy, args)
    for field in ("catalog_keyring", "shard_keyring", "policy"):
        yield profile.get(field)
    yield args.inventory.parent / copy["signature_set"]
    yield args.manifest_openssl_library


def verify_native_repository(copy, args, root, verified_sources, blob_reports):
    profile_name = copy.get("recovery_profile")
    profile = native_profile(copy, args)
    if not (profile and all(profile.values()) and args.manifest_openssl_library):
        return {"status": "unverified", "reason": "missing_recovery_configuration"}
    expected = copy["sha256"]
    manifest_path = root / "manifests" / expected
    signature_path = args.inventory.parent / copy["signature_set"]
    policy_path = profile["policy"]
    keyrings = {
        "catalog": Path(profile["catalog_keyring"]),
        "encrypted_shard": Path(profile["shard_keyring"]),
    }
    deadline = verification_deadline(args, time.monotonic())
    try:
        initial_sources = {}
        for path in (manifest_path, policy_path, signature_path, *keyrings.values()):
            info = path.stat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            initial_sources[path] = file_generation(info)
        library = pin_file(args.manifest_openssl_library)
        sources = [*initial_sources.items(), *library]
        if profile_name is not None:
            sources.append(args.native_profiles_generation)
        with open_pinned([(manifest_path, initial_sources[manifest_path])]) as (
            reader,
            size,
        ):
            operation_control.reserve_input(args, manifest_path, size)
            if size > operation_control.metadata_limit(MAX_REPOSITORY_MANIFEST_BYTES):
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            encoded = reader.read(size)
            if len(encoded) != size:
                return {"status": "unverified", "reason": "digest_mismatch"}
        if hashlib.sha256(encoded).hexdigest() != expected:
            return {"status": "unverified", "reason": "digest_mismatch"}
        manifest = json.loads(encoded, object_pairs_hook=unique_fields)
        del encoded
        objects = native_objects(manifest)
        backup_id = manifest["backup_id"]
        del manifest
        trust = trust_pin(copy)
        verified = native_report(
            [
                args.antfly,
                "--no-agent",
                "backup",
                "verify-manifest",
                "--manifest",
                manifest_path,
                "--manifest-sha256",
                expected,
                "--policy",
                policy_path,
                "--signature-set",
                signature_path,
                "--openssl-library",
                library[-1][0],
            ],
            deadline - time.monotonic(),
        )
        if (
            verified["manifest_sha256"] != expected
            or verified["backup_id"] != backup_id
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        policy_generation = verified["policy_generation"]
        if (
            type(policy_generation) is not int
            or policy_generation != trust["generation"]
            or trust_pin(verified) != trust
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        new_reports = {}
        wrappers = []
        for obj in objects:
            digest = obj["content_sha256"]
            path = root / "blobs" / "sha256" / digest
            info = path.stat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            operation_control.reserve_input(args, path, info.st_size)
            if args.max_input_bytes is not None and info.st_size > args.max_input_bytes:
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            if info.st_size != obj["logical_size_bytes"]:
                return {"status": "unverified", "reason": "digest_mismatch"}
            observed = file_generation(info)
            sources.append((path, observed))
            keyring = keyrings[obj["role"]]
            # A fresh signature check is required for each retained policy. An
            # unchanged blob verified with the same recovery keyring can reuse
            # its authenticated wrapper report.
            cache_key = (path, observed, keyring, initial_sources[keyring])
            archive = blob_reports.get(cache_key)
            if archive is None:
                command = [
                    args.antfly,
                    "--no-agent",
                    "backup",
                    "verify",
                    "--input",
                    path,
                    "--keyring",
                    keyring,
                ]
                append_limits(command, args)
                archive = native_report(command, deadline - time.monotonic())
            if (
                archive["format"] != "afe"
                or archive["sha256"] != digest
                or archive["size_bytes"] != info.st_size
            ):
                return {"status": "unverified", "reason": "digest_mismatch"}
            if archive.get("payload_format") not in PLAIN_AFE_PAYLOADS:
                return {
                    "status": "unverified",
                    "reason": "native_archive_payload_unverified",
                }
            key, stream = archive["wrapping_key_id"], archive["stream_id"]
            if (
                not isinstance(key, str)
                or not key
                or not re.fullmatch("[0-9a-f]{32}", stream)
            ):
                return {"status": "unverified", "reason": "invalid_identity"}
            suites = local_archive_ciphers(
                archive, bool(getattr(args, "retiring_archive_ciphers", ()))
            )
            if suites is None:
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            new_reports[cache_key] = archive
            entry = {
                "path": obj["logical_path"],
                "role": obj["role"],
                "content_sha256": digest,
                "size_bytes": info.st_size,
                "payload_format": archive["payload_format"],
                "wrapping_key_id": key,
                "stream_id": stream,
            }
            wrappers.append({**entry, **suites})
        if not current_generations(sources):
            return {"status": "unverified", "reason": "source_changed"}
        if time.monotonic() >= deadline:
            return {"status": "unverified", "reason": "verification_timeout"}
    except (subprocess.TimeoutExpired, TimeoutError):
        # A timed-out verifier establishes no trust, just like exhausting the
        # deadline after the last blob. Preserve that distinction for staging.
        return {"status": "unverified", "reason": "verification_timeout"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = sources
    blob_reports.update(new_reports)
    return retirement_result(
        args,
        copy,
        {
            "scope": "archive_wrapping_keys",
            "manifest_sha256": expected,
            "backup_id": verified["backup_id"],
            "manifest_policy_generation": policy_generation,
            "manifest_trust": trust,
            "verified_object_count": len(wrappers),
            "wrappers": wrappers,
        },
    )
