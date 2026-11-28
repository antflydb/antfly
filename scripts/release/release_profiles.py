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

"""Explicit build profiles; absent profiles preserve historical full releases."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from pathlib import Path

from validate_source_contract import requires_embedded_zig_source, runtime_products

PROFILES = ("full", "prerelease")
PRERELEASE_PLATFORMS = {"linux-x64-gnu", "linux-arm64-gnu", "darwin-arm64"}


def products_for_profile(schema: int, profile: str | None) -> tuple[str, ...]:
    products = runtime_products(schema)
    if profile not in (None, *PROFILES):
        raise SystemExit(f"unknown release build profile: {profile}")
    return products


def profile_outputs(schema: int, profile: str) -> dict[str, str]:
    products = products_for_profile(schema, profile)
    return {
        "build_profile": profile,
        "runtime_products": json.dumps(products),
        "build_cli_snapshot": str(profile != "prerelease").lower(),
        "embedded_zig_source": str(
            profile != "prerelease" and requires_embedded_zig_source(schema)
        ).lower(),
    }


def platform_inventory(
    profile: str, policy: dict | None = None
) -> list[dict[str, str]]:
    from release_platforms import load_policy, select_profile

    fields = ("id", "archive_os", "archive_arch", "archive_suffix")
    return [
        {field: platform[field] for field in fields}
        for platform in select_profile(
            load_policy() if policy is None else policy, profile
        )["platforms"]
    ]


def controller_platform_inventory(
    commit: str,
    profile: str,
    repo_root: Path | None = None,
) -> list[dict[str, str]]:
    """Authenticate the inventory against the producer's immutable policy blob."""
    from release_platforms import validate_policy

    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise SystemExit("invalid build controller commit")
    repo_root = repo_root or Path(__file__).resolve().parents[2]
    source = f"{commit}:scripts/release/platforms.json"
    try:
        raw = subprocess.check_output(
            ["git", "-C", str(repo_root), "show", source],
            text=True,
            stderr=subprocess.PIPE,
        )
        policy = validate_policy(json.loads(raw), source)
    except (subprocess.CalledProcessError, json.JSONDecodeError) as exc:
        raise SystemExit(
            f"cannot read build controller platform policy: {source}"
        ) from exc
    return platform_inventory(profile, policy)


def expected_runtime_names(
    version: str,
    schema: int,
    profile: str,
    inventory: list[dict[str, str]] | None = None,
) -> set[str]:
    products = products_for_profile(schema, profile)
    platforms = platform_inventory(profile) if inventory is None else inventory
    if not isinstance(platforms, list) or not platforms:
        raise SystemExit("release profile has no platform inventory")
    ids = set()
    targets = set()
    for platform in platforms:
        if not isinstance(platform, dict) or set(platform) != {
            "id",
            "archive_os",
            "archive_arch",
            "archive_suffix",
        }:
            raise SystemExit("invalid release platform inventory")
        for field in ("id", "archive_os", "archive_arch"):
            if not isinstance(platform[field], str) or not re.fullmatch(
                r"[A-Za-z0-9_-]+", platform[field]
            ):
                raise SystemExit("invalid release platform inventory")
        if platform["archive_suffix"] not in ("", "_gnu"):
            raise SystemExit("invalid release platform inventory")
        target = (
            platform["archive_os"],
            platform["archive_arch"],
            platform["archive_suffix"],
        )
        if platform["id"] in ids or target in targets:
            raise SystemExit("duplicate release platform inventory")
        ids.add(platform["id"])
        targets.add(target)
    if profile == "prerelease" and (
        ids != PRERELEASE_PLATFORMS
        or targets
        != {
            ("Linux", "x86_64", "_gnu"),
            ("Linux", "arm64", "_gnu"),
            ("Darwin", "arm64", ""),
        }
    ):
        raise SystemExit(
            "prerelease platform inventory must contain both GNU targets and macOS arm64"
        )
    names = {
        f"{('antfly' if product == 'server' else 'antfly-' + product)}_{version}_"
        f"{platform['archive_os']}_{platform['archive_arch']}{platform['archive_suffix']}.tar.gz"
        for platform in platforms
        for product in products
    }
    if profile != "prerelease" and requires_embedded_zig_source(schema):
        names.add(f"antfly-embedded-source_{version}.tar.gz")
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channel", required=True)
    parser.add_argument("--build-contract-schema", required=True, type=int)
    parser.add_argument("--github-output", type=Path, required=True)
    args = parser.parse_args()
    from release_channels import load_policy

    channel = load_policy()["channels"][args.channel]
    profile = "prerelease" if channel["tag_kind"] == "prerelease" else "full"
    with args.github_output.open("a") as output:
        for key, value in profile_outputs(args.build_contract_schema, profile).items():
            output.write(f"{key}={value}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
