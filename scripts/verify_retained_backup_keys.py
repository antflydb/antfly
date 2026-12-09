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

"""Check whether a retiring wrapping key is still required by any copy in a retention inventory."""

import argparse
import hashlib
import json
import re
import stat
import subprocess
import sys
from pathlib import Path


def inventory(raw):
    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("repeated JSON field in retention inventory")
        return fields

    manifest = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(manifest, dict)
        or type(manifest.get("version")) is not int
        or manifest["version"] != 1
    ):
        raise ValueError("expected inventory version 1")
    copies = manifest.get("copies")
    if not isinstance(copies, list) or not copies:
        raise ValueError("expected a nonempty copies array")
    seen = set()
    for i, copy in enumerate(copies):
        if not isinstance(copy, dict) or any(
            not isinstance(copy.get(k), str) or not copy[k].strip()
            for k in ("ref", "format", "path", "sha256")
        ):
            raise ValueError(f"invalid copy at index {i}")
        if copy["format"] not in ("aflite", "afe", "directory_key") or not re.fullmatch(
            "[0-9a-f]{64}", copy["sha256"]
        ):
            raise ValueError(f"invalid format or SHA-256 at index {i}")
        if copy["format"] == "directory_key" and (
            not isinstance(copy.get("owner"), str) or not copy["owner"].strip()
        ):
            raise ValueError(f"directory envelope requires an owner at index {i}")
        if copy["ref"] in seen:
            raise ValueError(f"duplicate retention reference at index {i}")
        seen.add(copy["ref"])
    return copies


def file_generation(info):
    """Identify the file generation through verification, ignoring access time."""
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def verify(copy, args, verified_sources):
    fmt = copy["format"]
    source_path = args.inventory.parent / copy["path"]
    command = [args.antfly]
    if fmt == "directory_key":
        if args.directory_keyring is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend(
            (
                "storage",
                "verify-directory-key",
                source_path,
                copy["owner"],
                args.directory_keyring,
            )
        )
    else:
        physical = fmt == "aflite"
        keyring = args.file_keyring if physical else args.archive_keyring
        if keyring is None or (physical and args.staging_dir is None):
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend(
            (
                "--no-agent",
                "backup",
                "inspect" if physical else "verify",
                "--input",
                source_path,
            )
        )
        if physical:
            command.extend(
                ("--file-keyring", keyring, "--staging-dir", args.staging_dir)
            )
        else:
            command.extend(("--keyring", keyring))
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
        if args.max_expanded_bytes is not None:
            command.extend(("--max-expanded-bytes", str(args.max_expanded_bytes)))
    try:
        initial = source_path.stat()
        if not stat.S_ISREG(initial.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        if args.max_input_bytes is not None and initial.st_size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        run = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=args.timeout,
            check=True,
        )
        if file_generation(source_path.stat()) != file_generation(initial):
            return {"status": "unverified", "reason": "source_changed"}
        report = json.loads(run.stdout)
        if fmt == "directory_key":
            if report["format"] != fmt:
                return {"status": "unverified", "reason": "unexpected_format"}
            source = report
            object_id, key = source["store_id"], source["wrapping_key_id"]
        elif fmt == "aflite":
            if (
                report["completeness"]["scan_complete"] is not True
                or report["source"]["format"] != "lite"
            ):
                return {"status": "unverified", "reason": "incomplete_scan"}
            source = report["source"]
            protection = source["file_protection"]
            object_id, key = protection["file_id"], protection["wrapping_key_id"]
        else:
            if report["format"] != "afe":
                return {"status": "unverified", "reason": "unexpected_format"}
            source = report
            object_id, key = source["stream_id"], source["wrapping_key_id"]
        if source["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = (source_path, file_generation(initial))
    return {
        "status": "requires_key" if key in args.retiring_keys else "verified_other_key",
        "wrapping_key_id": key,
        "object_id": object_id,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "inventory", type=Path, help="JSON inventory of immutable retained copies"
    )
    parser.add_argument(
        "--retiring-key",
        dest="retiring_keys",
        action="append",
        required=True,
        help="exact wrapping key ID or KMS key ARN (repeat for each retiring ID)",
    )
    parser.add_argument("--archive-keyring", help="authorized AFE recovery keyring")
    parser.add_argument(
        "--directory-keyring", help="authorized directory envelope recovery keyring"
    )
    parser.add_argument("--file-keyring", help="authorized Lite recovery keyring")
    parser.add_argument(
        "--staging-dir", help="protected scratch for physical database inspection"
    )
    parser.add_argument("--antfly", default="antfly", help="Antfly CLI executable")
    parser.add_argument(
        "--timeout", type=int, default=3600, help="per-copy timeout in seconds"
    )
    parser.add_argument(
        "--max-input-bytes", type=int, help="per-copy native input limit"
    )
    parser.add_argument(
        "--max-expanded-bytes", type=int, help="per-copy native expansion limit"
    )
    args = parser.parse_args(argv)
    if any(
        limit is not None and limit <= 0
        for limit in (args.max_input_bytes, args.max_expanded_bytes)
    ):
        parser.error("byte limits must be positive")
    if any(not key.strip() for key in args.retiring_keys) or args.timeout <= 0:
        parser.error("supply nonempty key IDs and a positive timeout")
    retiring_keys = list(dict.fromkeys(args.retiring_keys))
    args.retiring_keys = frozenset(retiring_keys)
    try:
        raw = args.inventory.read_bytes()
        copies = inventory(raw)
    except (OSError, ValueError) as exc:
        print(f"Invalid retention inventory ({exc})", file=sys.stderr)
        return 2
    verified_sources = {}
    results = [
        {
            "ref": c["ref"],
            "format": c["format"],
            "expected_sha256": c["sha256"],
            **verify(c, args, verified_sources),
        }
        for c in copies
    ]
    # A later scan may take long enough for an earlier staged copy to change.
    for result in results:
        source = verified_sources.get(result["ref"])
        if source is None:
            continue
        path, observed = source
        try:
            if file_generation(path.stat()) == observed:
                continue
        except OSError:
            pass
        result.update(status="unverified", reason="source_changed")
        del result["wrapping_key_id"], result["object_id"]

    statuses = {r["status"] for r in results}
    report = {"inventory_sha256": hashlib.sha256(raw).hexdigest(), "copies": results}
    if len(retiring_keys) == 1:
        report["retiring_key"] = retiring_keys[0]
    else:
        report["retiring_keys"] = retiring_keys
    print(json.dumps(report, sort_keys=True))
    if "unverified" in statuses:
        return 2
    return int("requires_key" in statuses)


if __name__ == "__main__":
    raise SystemExit(main())
