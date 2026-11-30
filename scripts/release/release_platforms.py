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

"""Read and validate the canonical native release platform policy."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any


POLICY_PATH = Path(__file__).with_name("platforms.json")
REQUIRED_FIELDS = {
    "id",
    "artifact_name",
    "runner",
    "builder_os",
    "builder_arch",
    "zig_target",
    "archive_os",
    "archive_arch",
    "archive_suffix",
    "macos_sdk",
    "metal",
    "system_blas",
    "optimize",
    "jobs",
    "backends",
    "consumers",
}


def load_policy(path: Path = POLICY_PATH) -> dict[str, Any]:
    return validate_policy(json.loads(path.read_text(encoding="utf-8")), str(path))


def validate_policy(
    policy: dict[str, Any], source: str = "release platform policy"
) -> dict[str, Any]:
    if not isinstance(policy, dict):
        raise SystemExit(f"invalid release platform policy in {source}")
    if policy.get("schema_version") != 1:
        raise SystemExit(f"unsupported release platform schema in {source}")
    glibc_minimum = policy.get("glibc_minimum")
    if not isinstance(glibc_minimum, str) or not re.fullmatch(
        r"[0-9]+\.[0-9]+", glibc_minimum
    ):
        raise SystemExit(f"invalid glibc_minimum in {source}")
    platforms = policy.get("platforms")
    if not isinstance(platforms, list) or not platforms:
        raise SystemExit(f"release platform policy has no platforms: {source}")

    ids: set[str] = set()
    artifacts: set[str] = set()
    archive_keys: set[tuple[str, str, str]] = set()
    for platform in platforms:
        if not isinstance(platform, dict) or REQUIRED_FIELDS - platform.keys():
            missing = (
                sorted(REQUIRED_FIELDS - set(platform))
                if isinstance(platform, dict)
                else []
            )
            raise SystemExit(f"invalid release platform entry; missing {missing}")
        platform_id = platform["id"]
        if platform["optimize"] not in ("debug", "safe", "fast", "small"):
            raise SystemExit(
                f"{platform_id} has invalid optimize mode {platform['optimize']!r}; "
                "expected debug, safe, fast, or small"
            )
        artifact_name = platform["artifact_name"]
        archive_key = (
            platform["archive_os"],
            platform["archive_arch"],
            platform["archive_suffix"],
        )
        if (
            platform_id in ids
            or artifact_name in artifacts
            or archive_key in archive_keys
        ):
            raise SystemExit(f"duplicate release platform identity: {platform_id}")
        ids.add(platform_id)
        artifacts.add(artifact_name)
        archive_keys.add(archive_key)
        if platform["archive_os"] == "Darwin":
            target = re.fullmatch(
                r"aarch64-macos\.(\d+)\.(\d+)(?:\.\d+)?", platform["zig_target"]
            )
            if target is None:
                raise SystemExit(
                    "Darwin releases require an explicit macOS deployment target"
                )
            expected_wheel = f"macosx_{target[1]}_{target[2]}_arm64"
            if platform.get("wheel_platform") != expected_wheel:
                raise SystemExit(
                    f"Darwin wheel tag must match deployment target: {expected_wheel}"
                )
        if platform.get("libc") == "glibc":
            expected = f"-linux-gnu.{glibc_minimum}"
            if expected not in platform["zig_target"]:
                raise SystemExit(
                    f"{platform_id} must use the canonical glibc floor {glibc_minimum}"
                )
        if "container" in platform["consumers"] and platform.get("libc") != "glibc":
            raise SystemExit(f"container platform must be glibc: {platform_id}")
        if platform.get("npm_package_dir") and "npm" not in platform["consumers"]:
            raise SystemExit(f"npm package is not listed as a consumer: {platform_id}")
    return policy


def select_profile(policy: dict[str, Any], profile: str | None) -> dict[str, Any]:
    from release_profiles import PROFILES, PRERELEASE_PLATFORMS

    if profile not in (None, *PROFILES):
        raise SystemExit(f"unknown release build profile: {profile}")
    if profile != "prerelease":
        return policy
    platforms = [p for p in policy["platforms"] if p["id"] in PRERELEASE_PLATFORMS]
    if {p["id"] for p in platforms} != PRERELEASE_PLATFORMS:
        raise SystemExit(
            "prerelease profile requires both GNU Linux targets and macOS arm64"
        )
    return {**policy, "platforms": platforms}


def github_matrix(policy: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    include: list[dict[str, Any]] = []
    for platform in policy["platforms"]:
        include.append(
            {
                "artifact_name": platform["artifact_name"],
                "runner": platform["runner"],
                "os": platform["builder_os"],
                "zig_arch": platform["builder_arch"],
                "zig_target": platform["zig_target"],
                "archive_os": platform["archive_os"],
                "archive_arch": platform["archive_arch"],
                "archive_suffix": platform["archive_suffix"],
                "macos_sdk": str(platform["macos_sdk"]).lower(),
                "metal": str(platform["metal"]).lower(),
                "system_blas": str(platform["system_blas"]).lower(),
                "zig_optimize": platform["optimize"],
                "zig_jobs": platform["jobs"],
            }
        )
    return {"include": include}


def consumer_matrix(
    policy: dict[str, Any], consumer: str
) -> dict[str, list[dict[str, str]]]:
    include: list[dict[str, str]] = []
    container_arches = {"x86_64": "amd64", "arm64": "arm64"}
    for platform in policy["platforms"]:
        if consumer not in platform["consumers"]:
            continue
        entry = {
            "id": platform["id"],
            "archive_pattern": (
                f"antfly_*_{platform['archive_os']}_{platform['archive_arch']}"
                f"{platform['archive_suffix']}.tar.gz"
            ),
        }
        if consumer == "container":
            try:
                entry["container_arch"] = container_arches[platform["archive_arch"]]
            except KeyError as exc:
                raise SystemExit(
                    f"unsupported container architecture: {platform['archive_arch']}"
                ) from exc
        include.append(entry)
    if not include:
        raise SystemExit(f"release platform policy has no {consumer} consumers")
    if consumer == "container" and {entry["container_arch"] for entry in include} != {
        "amd64",
        "arm64",
    }:
        raise SystemExit("container policy must contain exactly amd64 and arm64")
    return {"include": include}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=("validate", "github-matrix", "consumer-matrix"),
        nargs="?",
        default="validate",
    )
    parser.add_argument("consumer", nargs="?")
    parser.add_argument(
        "--archive-os",
        choices=("Linux", "Darwin"),
        help="select release targets for archive qualification",
    )
    parser.add_argument(
        "--build-profile", choices=("full", "prerelease"), default="full"
    )
    args = parser.parse_args()
    policy = select_profile(load_policy(), args.build_profile)
    if args.archive_os:
        if args.command != "github-matrix":
            parser.error("--archive-os requires github-matrix")
        policy = {
            **policy,
            "platforms": [
                platform
                for platform in policy["platforms"]
                if platform["archive_os"] == args.archive_os
            ],
        }
        if not policy["platforms"]:
            parser.error(f"no {args.archive_os} release platforms")
    if args.command == "github-matrix":
        print(json.dumps(github_matrix(policy), separators=(",", ":")))
    elif args.command == "consumer-matrix":
        if not args.consumer:
            parser.error("consumer-matrix requires a consumer")
        print(json.dumps(consumer_matrix(policy, args.consumer), separators=(",", ":")))
    else:
        if args.consumer:
            parser.error(f"{args.command} does not accept a consumer")
        print(f"validated {len(policy['platforms'])} release platforms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
