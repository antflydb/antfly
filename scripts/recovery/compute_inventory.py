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

"""Compute Engine disk and snapshot inventory."""

import re

from .retirement_targets import NUMBER


NAME = r"[a-z](?:[-a-z0-9]{0,61}[a-z0-9])?"


RESOURCE = re.compile(
    rf"(?:(?:zones|regions)/{NAME}/(?:disks|instantSnapshots)|(?:global|regions/{NAME})/snapshots)/{NAME}"
)


def snapshot_coverage_complete(resources, completed, *, regional_groups=()):
    """Check independent evidence of regions against the completed snapshot walk.

    Aggregate groups can identify a region even without a disk. During fleet
    replay only the explicit regional resource paths are available.
    """
    scopes = set(completed)
    return (
        "global" in scopes
        and scopes.issuperset(regional_groups)
        and all(
            path.rsplit("/", 2)[0] in scopes
            for path in resources
            if path.startswith("regions/") or "/snapshots/" in path
        )
    )


def inventory_copies(inventory):
    if (
        not isinstance(inventory, dict)
        or inventory.keys() != {"version", "project", "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or not re.fullmatch(r"[a-z][-a-z0-9]{4,28}[a-z0-9]", inventory["project"])
        or not isinstance(inventory["copies"], list)
    ):
        raise ValueError("invalid Compute Engine inventory")
    expected = {}
    for row in inventory["copies"]:
        if (
            not isinstance(row, dict)
            or row.keys() != {"resource", "id"}
            or not RESOURCE.fullmatch(row["resource"])
            or not NUMBER.fullmatch(row["id"])
            or row["resource"] in expected
        ):
            raise ValueError("invalid or duplicate Compute Engine resource")
        expected[row["resource"]] = row["id"]
    return expected
