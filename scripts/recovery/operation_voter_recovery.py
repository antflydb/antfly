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

"""Read-only offline recovery of one independently retained primary cohort.

The stopped plan describes the enrollment, including the original directory
receipts. A completed rewrap may replace those receipts with its authenticated
successors. Only the chosen cohort's keyring is required. No stopped writer,
live observer, consensus replay, server startup or key destruction is invoked.
"""

import hashlib
import json
from copy import deepcopy
from pathlib import Path

from rewrap_stopped_voter import targets

from .authority import pin_file, read_bytes
from .envelope_rotation import (
    read_ring,
    require_paired_wal_modes,
    storage_controls,
    verification_command,
)
from .evidence import canonical_json_sha256 as digest, remaining_seconds, unique_fields
from .key_dependency import EnvelopeDependency
from .native import native_report
from .operation_detached import RetainedCohort, _inventory, capture_copy
from .operations import Step, require
from .replica_directories import DATA_JOBS
from .stopped_rotation import locked_voter_root


def recovery_spec(
    *, root, donor, antfly, keyring, stopped_plan, inventory, limits, completion=None
):
    """Capture a cold copy for approval. Pass completion only after rewrap."""
    paths = dict(
        root=root,
        donor=donor,
        antfly=antfly,
        keyring=keyring,
        plan=stopped_plan,
        inventory=inventory,
    )
    if completion is not None:
        paths["completion"] = completion
    spec = {name: str(Path(path).absolute()) for name, path in paths.items()}
    spec["scope"] = "detached_voter"
    budget = min(limits["max_bytes"], limits["memory_bytes"] // 32)
    for name in ("plan", "inventory", "completion"):
        if name in spec:
            raw = read_bytes(pin_file(spec[name]), limit=budget)
            budget -= len(raw)
            spec[name + "_sha256"] = hashlib.sha256(raw).hexdigest()
            if name == "plan":
                approved = json.loads(raw, object_pairs_hook=unique_fields)
    with locked_voter_root(Path(spec["root"])) as (copy, _):
        spec["frozen"] = capture_copy(copy, Path(spec["donor"]), approved, limits)
    return spec


class VoterRecoveryAdapter(RetainedCohort):
    operation = "recover"

    def __init__(self, plan, checkpoint):
        self.backend = plan["backend"]
        self.spec = spec = deepcopy(plan["spec"])
        self.limits = deepcopy(plan["limits"])
        self.successor = "completion" in spec
        paths = {"antfly", "root", "donor", "plan", "keyring", "inventory"}
        pins = {"plan_sha256", "inventory_sha256"}
        if self.successor:
            paths.add("completion")
            pins.add("completion_sha256")
        require(
            self.backend in ("raft", "quepaxa")
            and plan["operation"] == self.operation
            and spec.keys() == paths | pins | {"scope", "frozen"}
            and spec["scope"] == "detached_voter"
            and all(
                type(spec[name]) is str and Path(spec[name]).is_absolute()
                for name in paths
            ),
            "invalid detached recovery plan",
        )
        budget = self.bind_copy(checkpoint, paths)
        approved = self.stopped.approved
        require(
            approved.keys()
            == {
                "version",
                "backend",
                "root_id",
                "groups",
                "stores",
                "storage_modes",
                "current",
                "successor",
            }
            and approved["current"]["id"] != approved["successor"]["id"],
            "expected a stopped primary enrollment",
        )
        self.ring = approved["successor" if self.successor else "current"]
        self.sizes = {"plan": self.stopped.size}

        def load(name):
            raw = read_bytes(
                pin_file(spec[name]), limit=budget - sum(self.sizes.values())
            )
            require(
                hashlib.sha256(raw).hexdigest() == spec[name + "_sha256"],
                "unapproved detached recovery input",
            )
            self.sizes[name] = len(raw)
            return raw

        self.entries = approved["stores"]
        if self.successor:
            final = json.loads(load("completion"), object_pairs_hook=unique_fields)
            require(
                final.keys() == {"version", "plan_sha256", "phase", "pending", "stores"}
                and type(final["version"]) is int
                and final["version"] == 1
                and final["plan_sha256"] == spec["plan_sha256"]
                and final["phase"] == "rewrapped"
                and final["pending"] == []
                and type(final["stores"]) is dict
                and final["stores"].keys() == self.owners.keys(),
                "incomplete or unrelated detached completion",
            )
            self.entries = final["stores"]
        self._check_receipts(approved)
        self.inventory = _inventory(
            load("inventory"),
            self.root,
            dict(approved, stores=self.entries),
            self.owners,
        )

    def _check_receipts(self, approved):
        stores = set()
        for name, owner in self.owners.items():
            row = self.entries[name]
            if self.successor:
                dependency = EnvelopeDependency.directory_rotation(
                    approved["stores"][name],
                    row,
                    owner=owner,
                    path=self.root / name,
                    predecessor=approved["current"]["id"],
                    successor=self.ring["id"],
                )
            else:
                dependency = EnvelopeDependency.directory_receipt(
                    row, owner=owner, path=self.root / name
                )
            require(
                dependency.key_reference == self.ring["id"]
                and row["store_id"] not in stores,
                "mixed or repeated detached store",
            )
            stores.add(row["store_id"])

    def authorities(self):
        for name, size in self.sizes.items():
            yield name, self.spec[name + "_sha256"], size
        yield "keyring", self.ring["sha256"], 65536

    def describe(self):
        return dict(
            scope=f"{self.backend}/detached/{self.stopped.root_id}/{digest(self.frozen['copy'])}",
            dependencies=[self.ring["id"]],
            estimated=dict(
                files=self.stopped.total,
                artifacts=len(self.inventory["copies"]),
                members=self.frozen["members"],
                payload_bytes=self.frozen["bytes"],
                plan_bytes=sum(self.sizes.values()),
            ),
            prerequisites=[
                "independent stopped copy and mounted donor identity",
                "complete enrolled primary inventory and active cohort keyring",
                "offline verification only, without live rejoin or retirement authority",
            ],
        )

    def _generation(self, data):
        # A rewrap may replace envelopes between turns. This read-only
        # operation must retain exactly the generation of its first prefix.
        generation = digest(
            [
                [name, self.guard.envelopes[self.root / name / "directory.key"]]
                for name in sorted(self.owners)
            ]
        )
        require(
            data.setdefault("generation", generation) == generation,
            "detached recovery generation changed",
        )

    def validate(self, ctx, data):
        self._generation(data)
        require(
            read_ring(Path(self.spec["keyring"]), {})[0] == self.ring
            and targets(
                self.root, self.backend, self.stopped.root_id, self.stopped.groups
            )
            == {self.root / name: owner for name, owner in self.owners.items()},
            "unexpected recovery keyring or stopped membership",
        )
        return Step(data)

    def prepare(self, ctx, data):
        self._generation(data)
        members = {Path(item["path"]): item for item in self.inventory["copies"]}
        selected = {}
        for name, mode in self.stopped.approved["storage_modes"].items():
            remaining_seconds(ctx.deadline)
            path = self.root / name
            controls = selected[path] = storage_controls(
                path,
                {},
                require_logged=path.name in ("api-transaction-sessions", DATA_JOBS),
            )
            marker = (
                "wal_protection" if "wal_current" in controls else "unlogged_protection"
            )
            require(
                mode == dict(kind=marker, sha256=controls[marker][1])
                and all(
                    source in members
                    and members[source]["sha256"] == pin
                    and members[source]["kind"] == kind
                    for kind, (source, pin) in controls.items()
                ),
                "detached recovery control outside enrollment",
            )
        require_paired_wal_modes(selected)
        data.update(files=0, batches=0)
        return Step(data)

    def execute(self, ctx, data):
        self._generation(data)
        start = data["files"]
        batch = sorted(self.owners)[start : start + ctx.max_rows]
        require(batch, "empty detached recovery batch")
        for name in batch:
            command = verification_command(
                self.spec["antfly"],
                self.root / name,
                self.owners[name],
                Path(self.spec["keyring"]),
            )
            row = native_report(
                command,
                deadline=ctx.deadline,
                memory_bytes=ctx.memory_bytes,
                read_check=ctx.check,
            )
            require(
                row == self.entries[name], "detached recovery differs from enrollment"
            )
            ctx.check()
        data["files"] += len(batch)
        data["batches"] += 1
        return Step(data, done=data["files"] == self.stopped.total)

    def verify(self, ctx, data):
        self.validate(ctx, data)
        require(data["files"] == self.stopped.total, "incomplete primary recovery")
        verified = self.verify_inventory(
            ctx, self.entries, successor=self.successor, keyring=self.spec["keyring"]
        )
        return Step(
            data,
            evidence=dict(
                detached=True,
                scope="authenticated_primary_inventory",
                key_reference=self.ring["id"],
                files=self.stopped.total,
                verified_copies=len(self.inventory["copies"]),
                copy_sha256=digest(self.frozen),
                generation_sha256=data["generation"],
                stores_sha256=digest(self.entries),
                plan_sha256=self.spec["plan_sha256"],
                completion_sha256=self.spec.get("completion_sha256"),
                inventory_sha256=self.spec["inventory_sha256"],
                verified_inventory_sha256=verified,
                consensus_replay_verified=False,
                serving_reads_verified=False,
                retirement_authorized=False,
            ),
        )

    def publish(self, ctx, data):
        step = self.verify(ctx, data)
        require(step.evidence == ctx.evidence["verify"], "recovery evidence changed")
        return step

    def retire(self, ctx, data):
        self._generation(data)
        final = ctx.evidence["publish"]
        require(
            final == ctx.evidence["verify"]
            and final["generation_sha256"] == data["generation"],
            "incomplete detached recovery evidence",
        )
        return Step(
            data,
            evidence=dict(
                final, keys_destroyed=False, requires_fleet_reconciliation=True
            ),
        )

    def cancel(self, ctx, data):
        return Step(
            data,
            evidence=dict(
                detached=True,
                files=data.get("files", 0),
                keys_destroyed=False,
                retirement_authorized=False,
            ),
        )
