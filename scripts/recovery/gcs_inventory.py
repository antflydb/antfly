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

"""GCS generation identity and retained copy inventory."""

import re

from .retirement_targets import NUMBER


SCOPE = ("project_number", "bucket", "prefix")


def identity(row):
    state, name, generation, token = (
        row.get(field) for field in ("state", "name", "generation", "restore_token")
    )
    if (
        state not in ("live", "noncurrent", "soft_deleted")
        or not isinstance(name, str)
        or not name
        or not isinstance(generation, str)
        or not NUMBER.fullmatch(generation)
        or (
            token is not None
            and (state != "soft_deleted" or not isinstance(token, str) or not token)
        )
    ):
        raise ValueError("invalid GCS generation identity")
    return name, generation, token or "", state


def generation_identities(rows, prefix):
    identities = set()
    live = set()
    for row in rows:
        copy = identity(row)
        name, _, _, state = copy
        if copy in identities or not name.startswith(prefix):
            raise ValueError("duplicate or out-of-scope retained GCS generation")
        if state == "live":
            if name in live:
                raise ValueError("multiple live GCS generations for one object")
            live.add(name)
        identities.add(copy)
    if len({copy[:3] for copy in identities}) != len(identities):
        raise ValueError("conflicting retained GCS generation states")
    return identities


def inventory_copies(inventory):
    if (
        not isinstance(inventory, dict)
        or set(inventory) != {"version", *SCOPE, "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or not isinstance(inventory["project_number"], str)
        or not NUMBER.fullmatch(inventory["project_number"])
        or not isinstance(inventory["bucket"], str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", inventory["bucket"])
        or not isinstance(inventory["prefix"], str)
        or not isinstance(inventory["copies"], list)
    ):
        raise ValueError("invalid GCS retirement inventory")
    for row in inventory["copies"]:
        if not isinstance(row, dict) or set(row) - {
            "state",
            "name",
            "generation",
            "restore_token",
        }:
            raise ValueError("invalid retained GCS generation")
    return generation_identities(inventory["copies"], inventory["prefix"])
