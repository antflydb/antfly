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

"""Reconcile independently registered live and retained directory envelopes."""

import hashlib
import json
import os
from pathlib import Path
import re

from .authority import pin_file, read_bytes
from .evidence import string_set, unique_fields
from .generations import current_generations
from .replica_directories import (
    PRIVATE_HANDOFF_DIRS,
    STANDALONE_METADATA_OWNER,
    physical_table_role,
    replica_table_path,
    standby_activation_root,
)


MAX_REGISTER_BYTES = 32 * 1024 * 1024


def add_arguments(parser):
    parser.add_argument(
        "--replica-envelopes",
        nargs=2,
        metavar=("REGISTER", "SHA256"),
        help="require the exact independently approved live and retained envelope set",
    )


def retained_only(copy, path):
    """Non-voter stores and private generations cannot attest a live voter."""
    return (
        copy.get("owner") == STANDALONE_METADATA_OWNER
        or standby_activation_root(path.parent) is not None
        or "managed_checkpoint_journal" in copy
        or not PRIVATE_HANDOFF_DIRS.isdisjoint(path.parts)
    )


def conflicting_mounts(reports):
    """Each registered recovery mount must represent one physical copy fleet-wide."""

    def mounts(entry, scan):
        # Compare inventory locations lexically without opening remote mounts.
        for path in scan.directory_paths.values():
            yield os.path.abspath(entry["inventory"].parent / path)

    registered = {
        mounted: scope
        for scope, (entry, _, scan) in reports.items()
        if "replica_envelopes" in entry
        for mounted in mounts(entry, scan)
    }
    conflicts = set()
    if registered:
        # Include claims by scopes that did not supply a register of their own.
        for scope, (entry, _, scan) in reports.items():
            for mounted in mounts(entry, scan):
                if mounted in registered and registered[mounted] != scope:
                    conflicts.update((registered[mounted], scope))
    return conflicts


class EnvelopeRegister:
    def __init__(self, pins, digest):
        raw = read_bytes(pins, limit=MAX_REGISTER_BYTES)
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("replica envelope register digest differs from approval")
        try:
            document = json.loads(raw.decode(), object_pairs_hook=unique_fields)
        except RecursionError as exc:
            raise ValueError("invalid replica envelope register") from exc
        if (
            not isinstance(document, dict)
            or document.keys() != {"version", "envelopes"}
            or type(document["version"]) is not int
            or document["version"] != 1
            or not isinstance(document["envelopes"], dict)
            or not document["envelopes"]
        ):
            raise ValueError("expected a nonempty version 1 replica envelope register")
        self.pins = pins
        self.remaining = document["envelopes"]
        for name, row in self.remaining.items():
            path = Path(name)
            if (
                not path.is_absolute()
                or path.anchor != "/"
                or str(path) != name
                or ".." in path.parts
                or path.name != "directory.key"
                or not isinstance(row, dict)
                or row.keys() != {"owner", "sha256", "use"}
                or row["use"] not in ("live", "retained")
                or not isinstance(row["owner"], str)
                or not row["owner"].strip()
                or not isinstance(row["sha256"], str)
                or not re.fullmatch("[0-9a-f]{64}", row["sha256"])
            ):
                raise ValueError("invalid replica envelope registration")

    @classmethod
    def load(cls, option):
        if option is not None:
            path, digest = option
            return cls(pin_file(path), digest)

    def record(self, copy, base, *, retained):
        if copy["format"] != "directory_key" or "disposition" in copy:
            return
        path = base / copy["path"]
        if not retained and retained_only(copy, path):
            raise ValueError("managed handoff directory cannot represent a live voter")
        row = self.remaining.pop(str(path), None)
        if row != {
            "use": "retained" if retained else "live",
            "owner": copy["owner"],
            "sha256": copy["sha256"],
        }:
            raise ValueError("replica envelope differs from independent registration")

    def audit(self, copies, entry, recovery):
        """Resolve each surviving envelope against the approved recovery roles."""
        retained = (
            recovery.get("retained_directories", {}) if recovery is not None else {}
        )
        if not isinstance(retained, dict):
            raise ValueError("invalid retained directory classification")
        refs = string_set(retained.get(entry["id"], []))
        base = entry["inventory"].parent
        for copy in copies:
            self.record(copy, base, retained=recovery is None or copy["ref"] in refs)
        self.finish()

    def disk(self, copies, *, retained):
        base = Path.cwd()
        for copy in copies:
            if copy["format"] != "directory_key":
                continue
            parent = Path(copy["path"]).parent
            _, role = replica_table_path(parent)
            # A staged exchange keeps the live owner's keys but neither the
            # staged primary nor its journal can represent a serving store.
            historical = "quepaxa_history" in copy or (
                role is not None and physical_table_role(parent, role)[1]
            )
            self.record(copy, base, retained=retained or historical)

    def finish(self):
        if self.remaining:
            raise ValueError("registered replica envelopes missing from inventory")
        if not current_generations(self.pins):
            raise ValueError("replica envelope register changed during collection")
