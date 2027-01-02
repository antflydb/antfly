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

"""Exercise stopped-voter recovery using the actual local storage commands.

The supervisor owns the progress lock across fresh processes. Only the
authenticated predecessor inventory is durable. Workers discover which
writes reached disk by opening each store, never by replaying a command log.
"""

import hashlib
import json
import multiprocessing
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from . import envelope_rotation as envelope
from .authority import PinnedInventory, digest_pinned, pin_file
from .evidence import canonical_json_sha256 as digest
from .evidence import file_generation, publish_checkpoint_bytes
from .generations import current_generations
from .key_dependency import EnvelopeDependency, valid_name, valid_nonempty_pin
from .local_receipts import (
    AUTH_ROOT,
    checked_controls,
    distinct_identities,
    predecessor_identities,
    verify_reopened,
)
from .operations import check_checkpoint_directory, locked_checkpoint_directory, require

_STOPS = {"checkpointed": 69, "rewrapped": 73, "published": 74}
_STORE = (
    "store_id",
    "index_format",
    "required_wal_cipher",
    "envelope_cipher",
    "wrapping_key_id",
    "key_dependency",
)
_MAX_CHECKPOINT = 1 << 20


def _directory(path):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode), "expected a local rotation directory")
    return info.st_dev, info.st_ino


def _roster(voter, targets):
    require(
        type(voter) is int and voter > 0 and len(targets) >= 2, "invalid voter rotation"
    )
    paths = set()
    for role, suffix, owner in targets:
        require(
            role in ("metadata", "wal", "primary", "data")
            and valid_name(suffix)
            and not Path(suffix).is_absolute()
            and all(part not in ("", ".", "..") for part in suffix.split("/"))
            and suffix not in paths
            and valid_name(owner),
            "invalid or duplicate rotation target",
        )
        paths.add(suffix)
    return paths


def _envelopes(root):
    def fail(error):
        raise error

    found = set()
    for parent, subdirs, files in os.walk(root, onerror=fail):
        directory = Path(parent)
        for child in subdirs:
            require(not (directory / child).is_symlink(), "linked replica directory")
        require("directory.key" not in subdirs, "unexpected envelope directory")
        if "directory.key" in files:
            found.add(str(directory.relative_to(root)))
    return found


def _stores(root, paths):
    replicas = root / "replicas"
    identities = {"": _directory(replicas)}
    require(_envelopes(replicas) == paths, "incomplete rotation store inventory")
    for suffix in sorted(paths):
        identities[suffix] = _directory(replicas / suffix)
    return identities


def _controls(path, pins):
    controls = envelope.storage_controls(path, pins, require_logged=True)
    checked_controls({kind: pin for kind, (_, pin) in controls.items()})
    return controls


def _enrollment(row, voter, target, generation):
    role, suffix, owner = target
    require(
        isinstance(row, dict)
        and row.keys()
        <= {
            *_STORE,
            "format",
            "sha256",
            "size_bytes",
            "expected_inherited_journal_marker_sha256",
        }
        and set(_STORE) <= row.keys(),
        "invalid directory rotation receipt",
    )
    dependency = EnvelopeDependency.directory_receipt(row, owner=owner, path=suffix)
    require(
        dependency.key_reference == f"{voter}-{role}-{generation}"
        and dependency.cipher == "aes256-gcm"
        and int(row["store_id"], 16) != 0
        and (
            "size_bytes" not in row
            or (type(row["size_bytes"]) is int and row["size_bytes"] > 0)
        )
        and (
            "expected_inherited_journal_marker_sha256" not in row
            or valid_nonempty_pin(row["expected_inherited_journal_marker_sha256"])
        ),
        "unexpected rotation enrollment",
    )


def _checkpoint_bytes(plan_sha256, predecessors):
    return json.dumps(
        {
            "version": 1,
            "plan_sha256": plan_sha256,
            "predecessors": predecessors,
            "inventory_sha256": digest(predecessors),
        },
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode()


@dataclass(frozen=True)
class _Plan:
    binary: Path
    replicas: Path
    rings: Path
    voter: int
    targets: list
    wal_pins: object
    fixed: dict
    stores: dict
    binary_sha256: str
    plan_sha256: str

    @classmethod
    def prepare(cls, binary, root, rings, voter, targets, wal_pins):
        targets = list(targets)
        stores = _stores(root, _roster(voter, targets))
        if any(
            role == "wal" and path.startswith("group-") for role, path, _ in targets
        ):
            require(wal_pins is not None, "missing stopped data WAL pins")
        binary_pins = pin_file(binary)
        binary_sha256 = digest_pinned(binary_pins)
        fixed = dict(binary_pins)
        ring_pins = {}
        material = set()
        for role in sorted({role for role, _, _ in targets}):
            for generation in ("1", "2"):
                path = rings / generation / role
                pin, keys = envelope.read_ring(path, fixed)
                ref = f"{voter}-{role}-{generation}"
                require(
                    pin["id"] == ref and keys[ref] not in material,
                    "wrong or reused rotation key",
                )
                material.add(keys[ref])
                ring_pins[ref] = pin["sha256"]
        # Neither child arguments nor progress files contain key material.
        binding = digest(
            [
                "antfly/local-rotation/v1",
                binary_sha256,
                voter,
                targets,
                stores,
                ring_pins,
                wal_pins.encoded() if wal_pins is not None else None,
            ]
        )
        return cls(
            binary,
            root / "replicas",
            rings,
            voter,
            targets,
            wal_pins,
            fixed,
            stores,
            binary_sha256,
            binding,
        )

    def guard(self, pins):
        require(
            current_generations(self.fixed.items())
            and current_generations(pins.items())
            and all(
                _directory(self.replicas / suffix) == identity
                for suffix, identity in self.stores.items()
            ),
            "local rotation inputs changed",
        )
        if self.wal_pins is not None:
            self.wal_pins.check(self.replicas.parent, self.targets)

    def inspect(self, target, before, pins, *, after_write=False):
        role, suffix, owner = target
        path = self.replicas / suffix
        controls = _controls(path, pins)
        wal = {kind: pin for kind, (_, pin) in controls.items()}
        if before is not None:
            require(wal == before["wal_controls"], "rotation changed WAL controls")
            before = before["key"]
        key = path / "directory.key"
        generation = pins[key] = file_generation(key.lstat())
        row, pending = envelope.inspect_rotation(
            self.binary,
            path,
            owner,
            generation,
            controls,
            self.rings / "1" / role,
            self.rings / "2" / role,
            {"id": f"{self.voter}-{role}-1"},
            {"id": f"{self.voter}-{role}-2"},
            before,
            after_write=after_write,
        )
        _enrollment(row, self.voter, target, 1 if pending else 2)
        return {"key": row, "wal_controls": wal}, pending

    def scan(self, before, pins):
        """Authenticate the complete prefix and untouched tail before writing."""
        self.guard(pins)
        require(
            _stores(self.replicas.parent, self.stores.keys() - {""}) == self.stores,
            "local rotation roster changed",
        )
        inventory = {}
        stores, envelopes = set(), set()
        first_pending = len(self.targets)
        for index, target in enumerate(self.targets):
            suffix = target[1]
            item, pending = self.inspect(
                target, before[suffix] if before else None, pins
            )
            row = item["key"]
            require(
                row["store_id"] not in stores and row["sha256"] not in envelopes,
                "duplicate rotation store or envelope",
            )
            stores.add(row["store_id"])
            envelopes.add(row["sha256"])
            if pending:
                first_pending = min(index, first_pending)
            else:
                require(index < first_pending, "non-contiguous rotation prefix")
            inventory[suffix] = item
        self.guard(pins)
        return inventory, first_pending

    def load(self, checkpoint, approved=None):
        info = checkpoint.lstat()
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1
            and not info.st_mode & 0o077,
            "expected a private rotation checkpoint",
        )
        source = PinnedInventory.load(checkpoint, limit=_MAX_CHECKPOINT)
        generation = file_generation(info)
        require(
            source.pins[-1][1] == generation
            and (approved is None or approved == (generation, source.sha256)),
            "rotation checkpoint replaced",
        )
        rows = (
            source.document.get("predecessors")
            if isinstance(source.document, dict)
            else None
        )
        require(
            isinstance(rows, dict)
            and rows.keys() == self.stores.keys() - {""}
            and source.sha256
            == hashlib.sha256(_checkpoint_bytes(self.plan_sha256, rows)).hexdigest(),
            "rotation checkpoint differs from plan",
        )
        for target in self.targets:
            item = rows[target[1]]
            require(
                isinstance(item, dict) and item.keys() == {"key", "wal_controls"},
                "invalid rotation inventory",
            )
            checked_controls(item["wal_controls"])
            _enrollment(item["key"], self.voter, target, 1)
        return rows, (generation, source.sha256)

    def publish_inventory(self, checkpoint):
        pins = {}
        inventory, _ = self.scan(None, pins)
        data = _checkpoint_bytes(self.plan_sha256, inventory)
        require(len(data) <= _MAX_CHECKPOINT, "rotation checkpoint too large")
        directory = os.open(
            checkpoint.parent, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
        )
        try:
            check_checkpoint_directory(checkpoint, directory)
            publish_checkpoint_bytes(
                directory, checkpoint, data, check_current=lambda: self.guard(pins)
            )
        finally:
            os.close(directory)

    def advance(self, checkpoint, approved, cut, retry):
        before, (generation, _) = self.load(checkpoint, approved)
        pins = {checkpoint: generation}
        _, start = self.scan(before, pins)
        if not retry:
            require(
                start == (1 if cut == "published" else 0),
                "unexpected rotation prefix at worker restart",
            )
        if cut == "published":
            require(start > 0, "first rewrap not recovered")
        stop = 1 if cut == "rewrapped" else len(self.targets)
        for index in range(start, stop):
            target = self.targets[index]
            role, suffix, owner = target
            self.guard(pins)
            envelope.rewrap(
                self.binary,
                self.replicas / suffix,
                owner,
                self.rings / "1" / role,
                self.rings / "2" / role,
            )
            if index + 1 == stop:
                # The CLI published the envelope. Lose the acknowledgement
                # before the controller can read or log any verification.
                os._exit(_STOPS[cut])
            self.inspect(target, before[suffix], pins, after_write=True)
            self.guard(pins)


def _worker(plan, checkpoint, approved, cut, retry):
    if cut == "checkpointed":
        if approved is None:
            plan.publish_inventory(checkpoint)
        else:
            plan.load(checkpoint, approved)
    else:
        plan.advance(checkpoint, approved, cut, retry)
    # A retry may already have observed this entire cut on disk.
    os._exit(_STOPS[cut])


def _interrupt(plan, checkpoint, approved, cut, *, retry=False):
    process = multiprocessing.get_context("spawn").Process(
        target=_worker, args=(plan, checkpoint, approved, cut, retry)
    )
    process.start()
    process.join()
    if process.exitcode != _STOPS[cut]:
        raise RuntimeError(f"local rotation worker missed {cut} boundary")


def _receipt(voter, store, item):
    row = item["key"]
    return dict(
        voter=voter,
        store=store,
        envelope_sha256=row["sha256"],
        old_key_rejected=True,
        wal_controls=item["wal_controls"],
        **{key: row[key] for key in _STORE},
    )


def _progress(binary_sha256, voter, plan_sha256, predecessors, rows):
    result = {
        "voter": voter,
        "worker_stops": list(_STOPS),
        "plan_sha256": plan_sha256,
        "checkpoint_sha256": hashlib.sha256(
            _checkpoint_bytes(plan_sha256, predecessors)
        ).hexdigest(),
        "predecessors": predecessors,
        "wal_controls_sha256": digest(
            {row["store"]: row["wal_controls"] for row in rows}
        ),
    }
    result["rotation_receipts_sha256"] = digest(
        [
            "antfly/local-rotation-receipts/v1",
            binary_sha256,
            result,
            sorted(rows, key=lambda row: row["store"]),
        ]
    )
    return result


def _voter_rows(receipts, voter):
    require(
        isinstance(receipts, list) and all(isinstance(row, dict) for row in receipts),
        "invalid rotation receipts",
    )
    return [row for row in receipts if row.get("voter") == voter]


def verify_progress(progress, receipts, binary_sha256, voter):
    """Validate the observed stops and both generations without local paths."""
    require(
        isinstance(progress, dict)
        and valid_nonempty_pin(binary_sha256)
        and valid_nonempty_pin(progress.get("plan_sha256"))
        and isinstance(progress.get("predecessors"), dict),
        "invalid local rotation progress",
    )
    rows = _voter_rows(receipts, voter)
    before = progress["predecessors"]
    targets = []
    try:
        seen = {row["envelope_sha256"] for row in rows}
        for row in rows:
            store = row["store"]
            old = before[store]
            owner = row["key_dependency"]["member"]
            role = row["wrapping_key_id"].removeprefix(f"{voter}-").removesuffix("-2")
            targets.append((role, store, owner))
            require(
                old.keys() == {"key", "wal_controls"}
                and old["wal_controls"] == row["wal_controls"]
                and old["key"]["sha256"] not in seen,
                "inconsistent predecessor inventory",
            )
            seen.add(old["key"]["sha256"])
            _enrollment(old["key"], voter, targets[-1], 1)
            after = dict(
                format="directory_key",
                sha256=row["envelope_sha256"],
                **{key: row[key] for key in _STORE},
            )
            EnvelopeDependency.directory_rotation(
                old["key"],
                after,
                path=store,
                owner=owner,
                predecessor=f"{voter}-{role}-1",
                successor=f"{voter}-{role}-2",
            )
            require(
                row
                == _receipt(
                    voter, store, {"key": after, "wal_controls": row["wal_controls"]}
                ),
                "invalid successor receipt",
            )
        require(
            _roster(voter, targets) == before.keys(), "incomplete rotation progress"
        )
        verify_reopened(rows, voter, targets)
        expected = _progress(
            binary_sha256, voter, progress["plan_sha256"], before, rows
        )
        require(
            progress == expected and type(progress["voter"]) is int,
            "rotation progress mismatch",
        )
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("malformed rotation inventory") from exc


def rotate(
    binary: Path,
    root: Path,
    rings: Path,
    voter: int,
    targets: list,
    checkpoint: Path,
    *,
    wal_pins=None,
    reserved=(),
):
    """Crash after inventory, the first rewrap, and publication before reporting."""
    with locked_checkpoint_directory(checkpoint, writable=True) as directory:
        plan = _Plan.prepare(binary, root, rings, voter, targets, wal_pins)
        plan.guard({})
        try:
            checkpoint.lstat()
        except FileNotFoundError:
            approved = None
        else:
            _, approved = plan.load(checkpoint)
        retry = approved is not None
        _interrupt(plan, checkpoint, approved, "checkpointed")
        before, approved = plan.load(checkpoint, approved)
        # Recheck on every resume, before a worker may replace an envelope.
        distinct_identities(predecessor_identities(before), reserved=reserved)
        for cut in ("rewrapped", "published"):
            check_checkpoint_directory(checkpoint, directory)
            _interrupt(plan, checkpoint, approved, cut, retry=retry)
            plan.load(checkpoint, approved)

        # Recover after the last publication using only the original,
        # independently pinned predecessor inventory and installed files.
        pins = {checkpoint: approved[0]}
        latest, count = plan.scan(before, pins)
        require(count == len(plan.targets), "unpublished successor")
        receipts = [
            _receipt(voter, suffix, latest[suffix]) for _, suffix, _ in plan.targets
        ]
        progress = _progress(
            plan.binary_sha256, voter, plan.plan_sha256, before, receipts
        )
        verify_progress(progress, receipts, plan.binary_sha256, voter)
        verify_reopened(receipts, voter, plan.targets)
        check_checkpoint_directory(checkpoint, directory)
        plan.load(checkpoint, approved)
        plan.guard(pins)
        return receipts, progress


def verify_live_envelopes(root, voter, targets, receipts, auth_sha256):
    """Check the exact reopened set while the live WAL can still advance."""
    paths = _roster(voter, targets)
    rows = _voter_rows(receipts, voter)
    verify_reopened(rows, voter, targets)
    expected = {
        root / "replicas" / row["store"]: row["envelope_sha256"] for row in rows
    }
    auth = root / AUTH_ROOT
    expected[auth] = auth_sha256

    def observe():
        stores = _stores(root, paths)
        account = _directory(auth)
        require(_envelopes(auth) == {"."}, "unexpected auth envelope inventory")
        return stores, account

    identities = observe()
    pins = []
    for directory, sha256 in expected.items():
        key = pin_file(directory / "directory.key")
        require(
            len(key) == 1 and digest_pinned(key) == sha256,
            "envelope changed during cold recovery",
        )
        pins.extend(key)
    require(
        observe() == identities and current_generations(pins), "reopened store changed"
    )


def verify_controls(binary, root, rings, voter, targets, receipts):
    """Authenticate journal controls while the voter is stopped."""
    paths = _roster(voter, targets)
    identities = _stores(root, paths)
    rows = _voter_rows(receipts, voter)
    verify_reopened(rows, voter, targets)
    expected = {row["store"]: row for row in rows}
    pins = dict(pin_file(binary))
    for role, suffix, owner in targets:
        path = root / "replicas" / suffix
        ring = rings / "2" / role
        key = path / "directory.key"
        key_pin = (key, file_generation(key.lstat()))
        pins[key] = key_pin[1]
        require(
            digest_pinned((key_pin,)) == expected[suffix]["envelope_sha256"],
            "cold envelope differs from rotation receipt",
        )
        pins.setdefault(ring, file_generation(ring.lstat()))
        controls = _controls(path, pins)
        row = envelope.verify(binary, path, owner, ring, (f"{voter}-{role}-2",))
        _enrollment(row, voter, (role, suffix, owner), 2)
        require(
            row["sha256"] == expected[suffix]["envelope_sha256"]
            and all(row[field] == expected[suffix][field] for field in _STORE),
            "cold envelope differs from rotation receipt",
        )
        envelope.authenticate_controls(
            binary, path, owner, ring, row["sha256"], controls
        )
    require(
        _stores(root, paths) == identities and current_generations(pins.items()),
        "cold rotation inputs changed",
    )
