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

"""Rewrap the primary envelopes of an independently retained voter copy.

The donor volume remains mounted only to prove the origin and separation of
the copy. It is never opened for writing. The operator approves capture_copy,
the stopped rewrap plan and the predecessor's retained inventory before the
first turn. Freeze this copy until completion. Each turn acquires its own
stopped-root lease. Neither a survivor observation nor a live rejoin receipt
can be minted by this adapter.
"""

import hashlib
import json
import os
import signal
import stat
import subprocess
import sys
from contextlib import contextmanager, suppress
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

from . import operation_control
from .authority import digest_pinned, pin_executable, pin_file, read_bytes
from .envelope_rotation import audit_envelope, check_store_controls
from .evidence import (
    canonical_json_sha256 as digest,
    file_generation,
    remaining_seconds,
    unique_fields,
)
from .generations import current_generations, root_generation
from .managed_generations import require_idle
from .operation_voter import StoppedPlan, _root
from .operations import Step, require
from .replica_directories import DATA_JOBS
from .stopped_rotation import locked_voter_root
from .voter_rotation import store_owners


def _roots(root, donor):
    require(
        root.resolve(strict=True) == root
        and donor.resolve(strict=True) == donor
        and not root.is_relative_to(donor)
        and not donor.is_relative_to(root),
        "expected separate physical copy and donor roots",
    )
    copy = _root(root)
    source = _root(donor)
    require(
        copy != source and copy["root_id"] == source["root_id"],
        "retained root differs from donor or aliases it",
    )
    return copy, source


def _owners(plan):
    owners = store_owners(
        plan["backend"],
        plan["root_id"],
        plan["groups"],
        include_jobs=DATA_JOBS in plan["stores"],
    )
    require(
        owners.keys() == plan["stores"].keys() == plan["storage_modes"].keys()
        and not {"retained_stores", "auth", "independent_auth"}.intersection(plan),
        "expected a single detached primary cohort",
    )
    return owners


def capture_copy(root, donor, stopped_plan, limits, *, deadline=None):
    """Pin immutable members independently of the mutable envelope prefix."""
    copy, source = _roots(root, donor)
    require(copy["root_id"] == stopped_plan["root_id"], "different detached identity")
    stores = {root / name for name in _owners(stopped_plan)}
    members = []
    total = 0
    max_members = min(65536, limits["memory_bytes"] // 2048)

    def member(raw, info):
        nonlocal total
        if deadline is not None:
            remaining_seconds(deadline)
        path = Path(os.fsdecode(raw))
        pin = file_generation(info)
        if path.parent in stores:
            if path.name == "directory.key":
                require(stat.S_ISREG(info.st_mode), "expected physical envelope")
                return
            if path.name == "writer.lock":
                # The native writer may create this empty lock on first use.
                require(
                    stat.S_ISREG(info.st_mode) and info.st_size == 0,
                    "invalid writer lease",
                )
                require_idle(path, pin)
                return
        require(len(members) < max_members, "copy exceeds operation metadata budget")
        if stat.S_ISREG(info.st_mode):
            total += info.st_size
        # Atomic replacement of directory.key changes parent timestamps.
        identity = pin[:2] if path in stores else pin
        members.append(
            hashlib.sha256(raw + b"\0" + repr(identity).encode("ascii")).digest()
        )

    root_generation(
        root,
        limits["max_bytes"],
        max_members,
        independent=True,
        single_filesystem=True,
        check_member=member,
    )
    require(_roots(root, donor) == (copy, source), "copy or donor changed during walk")
    return dict(
        copy=copy,
        source=source,
        members=len(members),
        bytes=total,
        payload_sha256=hashlib.sha256(b"".join(sorted(members))).hexdigest(),
    )


def _inventory(raw, root, approved, owners):
    """Only the enrolled primary cohort and its bound artifacts are eligible."""
    document = json.loads(raw, object_pairs_hook=unique_fields)
    require(
        type(document) is dict
        and document.keys() == {"version", "copies"}
        and type(document["version"]) is int
        and document["version"] == 1
        and type(document["copies"]) is list
        and document["copies"],
        "invalid detached inventory",
    )
    expected = {root / name / "directory.key": name for name in owners}
    keys = {p: approved["stores"][name]["sha256"] for p, name in expected.items()}
    envelopes = set()
    refs = set()
    paths = set()
    profiles = set()
    for item in document["copies"]:
        path = Path(item["path"])
        require(
            path.is_relative_to(root)
            and ".." not in path.parts
            and "disposition" not in item
            and item["ref"] not in refs
            and path not in paths,
            "unexpected detached inventory member",
        )
        paths.add(path)
        refs.add(item["ref"])
        profiles.add(item["recovery_profile"])
        if item["format"] == "directory_key":
            require(
                path in keys
                and item["sha256"] == keys[path]
                and item["owner"] == owners[expected[path]],
                "unapproved envelope",
            )
            envelopes.add(path)
        else:
            envelope = Path(item["envelope"])
            require(
                envelope in keys
                and item["envelope_sha256"] == keys[envelope]
                and path.is_relative_to(envelope.parent),
                "foreign artifact or unapproved envelope link",
            )
    require(
        envelopes == keys.keys()
        and len(profiles) == 1
        and all(isinstance(p, str) and p.strip() for p in profiles),
        "incomplete detached inventory or mixed recovery profiles",
    )
    return document


def _bind(document, root, stores):
    # The only permitted inventory difference is the hash of each replaced
    # envelope, both on that envelope and on every member which refers to it.
    keys = {
        root / name / "directory.key": row["sha256"] for name, row in stores.items()
    }
    result = deepcopy(document)
    for item in result["copies"]:
        if item["format"] == "directory_key":
            item["sha256"] = keys[Path(item["path"])]
        else:
            item["envelope_sha256"] = keys[Path(item["envelope"])]
    return result


def _encode(document):
    return json.dumps(
        document, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def _run_audit(ctx, guard, command, output):
    # The inventory reader launches one native verifier per artifact. A
    # per-copy timeout alone would let later copies run past the turn. Keep
    # the stopped-root lease in the reader if the controller exits first.
    guard.check_lease()
    with subprocess.Popen(
        command,
        stdin=subprocess.DEVNULL,
        stdout=output,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        pass_fds=(guard.lease[1],),
    ) as reader:
        try:
            while True:
                try:
                    return reader.wait(
                        timeout=min(0.25, remaining_seconds(ctx.deadline))
                    )
                except subprocess.TimeoutExpired:
                    # Recheck the claim and control pins without rescanning
                    # every retained file on each poll.
                    guard.check_lease()
        except BaseException:
            # Stop the entire private session before removing the inputs
            # or allowing another operation to acquire the stopped root.
            with suppress(ProcessLookupError):
                os.killpg(reader.pid, signal.SIGKILL)
            raise


def _audit(
    ctx, guard, directory, binary, raw, roots, profile, keyring, old, expected_code
):
    """Use a fresh process with exactly one recovery keyring and a bounded reply."""
    ctx.check()
    with TemporaryDirectory(dir=directory, prefix="detached-") as work:
        manifest = Path(work) / "inventory.json"
        profiles = Path(work) / "profiles.json"
        manifest.write_bytes(raw)
        profiles.write_bytes(_encode({profile: {"keyring": keyring}}))
        with TemporaryFile(dir=work) as out:
            code = _run_audit(
                ctx,
                guard,
                [
                    sys.executable,
                    "-B",
                    Path(__file__).resolve().parents[1]
                    / "verify_retained_backup_keys.py",
                    manifest,
                    "--antfly",
                    binary,
                    "--keyring-profiles",
                    profiles,
                    "--require-key-descriptors",
                    "--retiring-key",
                    old,
                    "--max-input-bytes",
                    str(ctx.max_bytes),
                    "--max-expanded-bytes",
                    str(ctx.max_bytes),
                    "--timeout",
                    str(max(1, int(remaining_seconds(ctx.deadline)))),
                    *operation_control.worker_arguments(ctx),
                    *(
                        part
                        for root in sorted(roots)
                        for part in ("--directory-envelope-root", root)
                    ),
                ],
                out,
            )
            ctx.check()
            require(
                code == expected_code
                and 0 < os.fstat(out.fileno()).st_size <= ctx.memory_bytes // 16,
                "unverified detached recovery",
            )
            out.seek(0)
            return json.loads(
                out.read(ctx.memory_bytes // 16), object_pairs_hook=unique_fields
            )


class RetainedCohort:
    """Lease and recovery checks shared by detached writes and read-only audits.

    Each adapter supplies its own authority files and operation phases. A
    recovery check has no need to mount an inactive wrapping key.
    """

    def bind_copy(self, checkpoint, paths):
        spec = self.spec
        self.root = Path(spec["root"])
        self.donor = Path(spec["donor"])
        self.state = Path(checkpoint).absolute().parent
        self.frozen = spec["frozen"]
        budget = min(self.limits["max_bytes"], self.limits["memory_bytes"] // 32)
        self.stopped = StoppedPlan(self.backend, spec, limit=budget)
        approved = self.stopped.approved
        self.owners = _owners(approved)
        require(
            self.frozen["copy"]["root_id"]
            == self.frozen["source"]["root_id"]
            == self.stopped.root_id
            and self.frozen["copy"] != self.frozen["source"]
            and all(
                not location.resolve(strict=True).is_relative_to(tree)
                for tree in (self.root, self.donor)
                for location in (
                    self.state,
                    *(Path(spec[name]) for name in paths - {"root", "donor"}),
                )
            ),
            "invalid detached authority or controller location",
        )
        return budget

    @contextmanager
    def admit(self, ctx, data):
        s = self.spec
        require(
            self.limits
            == dict(
                max_rows=ctx.max_rows,
                max_bytes=ctx.max_bytes,
                memory_bytes=ctx.memory_bytes,
                concurrency=1,
            ),
            "changed detached operation budget",
        )
        executable = pin_executable(s["antfly"])
        identity = digest([[str(path), pin] for path, pin in executable])
        require(
            data.setdefault("binary", identity) == identity, "changed recovery binary"
        )
        pins = executable
        for key, expected, limit in self.authorities():
            control = pin_file(s[key])
            require(
                control[-1][1][2] <= limit
                and digest_pinned(control, deadline=ctx.deadline) == expected,
                "changed detached authority",
            )
            pins += control
        with locked_voter_root(self.root) as lease:
            self.guard = _Guard(self, ctx, pins, lease)
            try:
                yield self.guard
            finally:
                self.guard = None

    def verify_inventory(self, ctx, entries, *, successor, keyring):
        plan = self.stopped.approved
        old = plan["current"]["id"]
        role = "successor" if successor else "current"
        expected = plan[role]["id"]
        document = _bind(self.inventory, self.root, entries)
        members = {Path(row["path"]): row for row in document["copies"]}
        roots = [
            self.root / name
            for name in self.owners
            if Path(name).name != "change_journal"
        ]
        raw = _encode(document)
        report = _audit(
            ctx,
            self.guard,
            self.state,
            self.spec["antfly"],
            raw,
            roots,
            document["copies"][0]["recovery_profile"],
            keyring,
            old,
            0 if successor else 1,
        )
        inventory_digest = hashlib.sha256(raw).hexdigest()
        rows = {row["ref"]: row for row in report["copies"]}
        require(
            report["audit"] == "retained-backup-keys"
            and report["inventory_sha256"] == inventory_digest
            and report["retiring_key"] == old
            and report["status"]
            == ("verified_clear" if successor else "retirement_dependency")
            and len(rows) == len(report["copies"]) == len(members),
            "incomplete detached verification",
        )
        for item in members.values():
            row = rows[item["ref"]]
            require(
                row["format"] == item["format"]
                and row["expected_sha256"] == item["sha256"]
                and row["status"]
                == ("verified_other_key" if successor else "requires_key"),
                "unverified detached artifact",
            )
        for name, owner in self.owners.items():
            store = self.root / name
            key = members[store / "directory.key"]
            audit_envelope(key, rows[key["ref"]], owner, entries[name], expected)
            mode = plan["storage_modes"][name]
            require(
                check_store_controls(store, mode["kind"], key, members, rows)
                == mode["sha256"],
                "unapproved detached WAL control",
            )
        ctx.check()
        return inventory_digest


class DetachedAdapter(RetainedCohort):
    operation = "rewrap"

    def __init__(self, plan, checkpoint):
        self.backend = plan["backend"]
        self.spec = spec = deepcopy(plan["spec"])
        self.limits = deepcopy(plan["limits"])
        paths = {"antfly", "root", "donor", "current", "successor", "plan", "inventory"}
        require(
            self.backend in ("raft", "quepaxa")
            and plan["operation"] == self.operation
            and spec.keys()
            == paths | {"scope", "plan_sha256", "inventory_sha256", "frozen"}
            and spec["scope"] == "detached_voter"
            and all(
                type(spec[name]) is str and Path(spec[name]).is_absolute()
                for name in paths
            ),
            "invalid detached rewrap plan",
        )
        budget = self.bind_copy(checkpoint, paths)
        approved = self.stopped.approved
        raw = read_bytes(pin_file(spec["inventory"]), limit=budget - self.stopped.size)
        require(
            hashlib.sha256(raw).hexdigest() == spec["inventory_sha256"],
            "unapproved detached inventory",
        )
        self.inventory = _inventory(raw, self.root, approved, self.owners)
        self.metadata_bytes = self.stopped.size + len(raw)

    def describe(self):
        return dict(
            scope=f"{self.backend}/detached/{self.stopped.root_id}/{digest(self.frozen['copy'])}",
            dependencies=self.stopped.dependencies,
            estimated=dict(
                files=self.stopped.total,
                members=self.frozen["members"],
                payload_bytes=self.frozen["bytes"],
                plan_bytes=self.metadata_bytes,
            ),
            prerequisites=[
                "independent retained copy and mounted donor identity",
                "exclusive stopped copy and closed writers",
                "approved predecessor inventory and successor recovery keyring",
                "retain both keyrings until fleet reconciliation",
            ],
        )

    def authorities(self):
        s = self.spec
        return (
            ("plan", s["plan_sha256"], self.stopped.size),
            (
                "inventory",
                s["inventory_sha256"],
                self.metadata_bytes - self.stopped.size,
            ),
            ("current", self.stopped.approved["current"]["sha256"], 65536),
            ("successor", self.stopped.approved["successor"]["sha256"], 65536),
        )

    def _inspect(self, ctx, data):
        # The prefix reconciler computes this limit after authenticating
        # every pending and completed envelope under the root lease.
        def permit(limit, pending):
            if ctx.phase in ("validate", "prepare", "execute"):
                before = self.stopped.approved
                growth = len(before["successor"]["id"].encode()) - len(
                    before["current"]["id"].encode()
                )
                current_bytes = sum(
                    (self.root / name / "directory.key").lstat().st_size
                    for name in self.owners
                )
                require(
                    self.frozen["bytes"] + current_bytes + max(0, growth) * len(pending)
                    <= ctx.max_bytes,
                    "successor exceeds detached recovery budget",
                )
            ctx.check()
            # Only these paths may change. The shared writer pins each old
            # envelope through its atomic replacement.
            for name in pending[:limit]:
                del self.guard.envelopes[self.root / name / "directory.key"]
            return limit

        receipt, entries = self.stopped.inspect(
            ctx, data, permit=permit, locked_root=self.guard.lease
        )
        self.guard.bind_receipt(entries)
        return dict(
            receipt,
            detached=True,
            copy_sha256=digest(self.frozen),
            source_inventory_sha256=self.spec["inventory_sha256"],
        ), entries

    def _recover(self, ctx, entries, *, successor):
        return self.verify_inventory(
            ctx,
            entries,
            successor=successor,
            keyring=self.spec["successor" if successor else "current"],
        )

    def validate(self, ctx, data):
        self._inspect(ctx, data)
        return Step(data)

    def prepare(self, ctx, data):
        _, entries = self._inspect(ctx, data)
        require(entries == self.stopped.approved["stores"], "different detached source")
        data["source"] = self._recover(ctx, entries, successor=False)
        return Step(data)

    def execute(self, ctx, data):
        require(
            data["source"] == hashlib.sha256(_encode(self.inventory)).hexdigest(),
            "missing approved detached source verification",
        )
        receipt, _ = self._inspect(ctx, data)
        return Step(data, done=receipt["pending"] == 0)

    def verify(self, ctx, data):
        receipt, entries = self._inspect(ctx, data)
        require(not receipt["pending"], "unfinished detached rewrap")
        return Step(
            data,
            evidence=dict(
                receipt,
                successor_inventory_sha256=self._recover(ctx, entries, successor=True),
                verified_copies=len(self.inventory["copies"]),
            ),
        )

    def publish(self, ctx, data):
        step = self.verify(ctx, data)
        require(
            step.evidence == ctx.evidence["verify"], "detached verification changed"
        )
        return step

    def retire(self, ctx, data):
        receipt, entries = self._inspect(ctx, data)
        final = dict(
            receipt,
            successor_inventory_sha256=hashlib.sha256(
                _encode(_bind(self.inventory, self.root, entries))
            ).hexdigest(),
            verified_copies=len(self.inventory["copies"]),
        )
        require(
            not receipt["pending"]
            and final == ctx.evidence["publish"] == ctx.evidence["verify"],
            "detached copy changed after publication",
        )
        return Step(
            data,
            evidence=dict(
                final, keys_destroyed=False, requires_fleet_reconciliation=True
            ),
        )

    def cancel(self, ctx, data):
        receipt, _ = self._inspect(ctx, data)
        return Step(
            data,
            evidence=dict(receipt, keys_destroyed=False, retain_both_keyrings=True),
        )


class _Guard:
    def __init__(self, adapter, ctx, pins, lease):
        self.adapter, self.ctx, self.pins, self.lease = adapter, ctx, pins, lease
        self.envelopes = {}
        for name in adapter.owners:
            path = adapter.root / name / "directory.key"
            self.envelopes[path] = file_generation(path.lstat())

    def bind_receipt(self, entries):
        for name, row in entries.items():
            path = self.adapter.root / name / "directory.key"
            if path in self.envelopes:
                continue
            pins = pin_file(path)
            require(
                digest_pinned(pins, deadline=self.ctx.deadline) == row["sha256"],
                "changed detached successor",
            )
            self.envelopes[path] = pins[-1][1]
        self.check()

    def check_lease(self):
        self.ctx.check()
        require(
            current_generations(self.pins)
            and os.path.samestat(self.adapter.root.lstat(), os.fstat(self.lease[1])),
            "changed detached inputs or lease",
        )
        remaining_seconds(self.ctx.deadline)

    def check(self):
        a = self.adapter
        self.check_lease()
        current = capture_copy(
            a.root, a.donor, a.stopped.approved, a.limits, deadline=self.ctx.deadline
        )
        require(
            current == a.frozen
            and current_generations(self.pins)
            and current_generations(self.envelopes.items()),
            "detached copy or donor changed",
        )
        self.ctx.check()
