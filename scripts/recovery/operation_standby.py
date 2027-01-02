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

"""Recover a retained table seed behind the agreed hot-standby promotion fence.

This offline operation verifies local file-backed generations. It never opens a
writer on either original node, installs a new primary, or authorizes disposal
of the seed key. Mount private scratch on the same encrypted storage as the
stopped journals. Independent snapshots of the old and promoted roles must
match the live promotion receipt previously pinned by the controller.
"""

import fcntl
import hashlib
import json
import os
import subprocess
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from .authority import digest_pinned, open_pinned, pin_file, read_bytes
from .evidence import (
    bounded_recovery_chunks,
    canonical_json_sha256 as digest,
    file_generation,
    remaining_seconds,
    unique_fields,
)
from .generations import (
    DirectoryListing,
    current_generations,
    root_generation,
    scratch_identity,
)
from .key_dependency import EnvelopeDependency, valid_nonempty_pin
from .native import run_command
from .operations import Step, require
from .standby_inventory import _identifier, discover
from .standby_seed import SEEDS

_BINARY = "antfly"
_IDENTITY = {"cluster_id", "table_id", "shard_id", "epoch", "timeline_id"}
_BINDING = {
    "node_id",
    "topology_id",
    "topology_generation",
    "target_pvc_name",
    "target_pvc_uid",
}
_PATHS = {
    _BINARY,
    "metadata_keyring",
    "archive_receipt",
    "object_store",
    "retained",
    "scratch",
    "former_fence",
    "promoted_fence",
}
_PINS = {
    "antfly_sha256",
    "archive_receipt_sha256",
    "capture_receipt_sha256",
    "fence_sha256",
    "metadata_sha256",
    "topology_sha256",
}
_SEED = SEEDS["metadata_seed"]


def _positive(value):
    return type(value) is int and 0 < value < 2**64


def _native(ctx, spec, scratch, *args):
    # No remote defaults or admin tokens are allowed in a local WAL read.
    env = dict.fromkeys(("TMPDIR", "TEMP", "TMP"), str(scratch))
    remaining_seconds(ctx.deadline)
    # All recovery writes are private disposable attempts. Bound the
    # receipt while reading it and poll cancellation even on a quiet pipe.
    ctx.check()
    result = run_command(
        [spec[_BINARY], *args],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=True,
        cwd=scratch,
        env=env,
        deadline=ctx.deadline,
        memory_bytes=ctx.memory_bytes,
        read_check=ctx.check,
    )
    ctx.check()
    return json.loads(result.stdout, object_pairs_hook=unique_fields)


def _check_fence(spec, result):
    require(
        type(result.get("schema_version")) is int
        and result["schema_version"] == 1
        and result.get("held") is True
        and type(result.get("receipt")) is dict,
        "missing standby promotion receipt",
    )
    receipt = result["receipt"]
    parent = spec["identity"]
    child = dict(
        parent, timeline_id=receipt["new_timeline_id"], epoch=receipt["new_epoch"]
    )
    require(
        digest(receipt) == spec["fence_sha256"]
        and receipt["old_primary_id"] == spec["old_primary_id"]
        and receipt["promoted_node_id"] == spec["binding"]["node_id"]
        and receipt["forced"] is False
        and receipt["token"]
        and _positive(receipt["generation"])
        and digest(receipt["identity"]) == digest(child)
        and _positive(child["timeline_id"])
        and child["timeline_id"] > parent["timeline_id"]
        and _positive(child["epoch"])
        and child["epoch"] > parent["epoch"]
        and _positive(receipt["parent_epoch"])
        and receipt["parent_epoch"] == parent["epoch"]
        and _positive(receipt["parent_timeline_id"])
        and receipt["parent_timeline_id"] == parent["timeline_id"]
        and _positive(receipt["required_lsn"])
        and _positive(receipt["observed_lsn"])
        and receipt["required_lsn"]
        == receipt["observed_lsn"]
        == spec["acknowledged_lsn"],
        "stale or mismatched standby fence",
    )


def _read_fence(
    ctx, spec, source, scratch, limit, *, validate=_check_fence, enrolled_empty=False
):
    # Native WAL.open can roll segments. Only a new private copy may be
    # opened, including after a lost response or an abandoned command.
    destination = scratch / "journals" / source.parent.parent.name / "fence.wal"
    destination.mkdir(parents=True, mode=0o700)

    def copy(path, info):
        ctx.check()
        path = Path(os.fsdecode(path))
        target = destination / path.relative_to(source)
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (
            open_pinned(((path, file_generation(info)),)) as (reader, size),
            target.open("xb") as out,
        ):
            for chunk in bounded_recovery_chunks(
                reader, size, ctx.deadline, block_size=128 * 1024
            ):
                out.write(chunk)

    tree = root_generation(
        source,
        limit,
        ctx.memory_bytes // 512,
        independent=True,
        single_filesystem=True,
        visit_file=copy,
    )
    # A never-promoted role can have a physically empty journal. Only
    # admit that state when a separate live, unfenced enrollment observed
    # the same empty mount. Historical promotion recovery always needs data.
    require(
        tree.size > 0 or (enrolled_empty and validate is not _check_fence),
        "missing fence journal",
    )
    result = _native(
        ctx,
        spec,
        scratch,
        "standby",
        "--fence-wal",
        destination,
        "--json",
        "fence",
        "current",
    )
    validate(spec, result)
    return tree


def _parameters(spec):
    return dict(
        **spec["identity"],
        **spec["binding"],
        generation=spec["generation"],
        slot=spec["slot_name"],
        capture_receipt_sha256=spec["capture_receipt_sha256"],
        minimum_checkpoint_lsn=spec["checkpoint_lsn"],
    )


def _receipt(ctx, spec, receipt_pins):
    raw = read_bytes(
        receipt_pins,
        limit=min(16 * 1024**2, ctx.memory_bytes // 32),
    )
    require(
        hashlib.sha256(raw).hexdigest() == spec["archive_receipt_sha256"],
        "standby archive replaced",
    )
    receipt = json.loads(raw, object_pairs_hook=unique_fields)
    expected = _parameters(spec)
    expected["slot_name"] = expected.pop("slot")
    expected["checkpoint_lsn"] = expected.pop("minimum_checkpoint_lsn")
    expected["backup_lsn"] = spec["checkpoint_lsn"]
    expected["total_bytes"] = spec["total_bytes"]
    members = {entry["path"]: entry["sha256"] for entry in receipt["files"]}
    require(
        digest({key: receipt[key] for key in expected}) == digest(expected)
        and len(members) == len(receipt["files"])
        and members.get(_SEED.path.as_posix()) == spec["metadata_sha256"]
        and members.get("TOPOLOGY.json") == spec["topology_sha256"]
        and "standalone-metadata.bin" not in members
        and not any(name.startswith("auth/") for name in members)
        and spec["total_bytes"] <= ctx.max_bytes,
        "unexpected standby seed receipt",
    )
    return receipt


def interrupted_scratch(ctx, scratch, observed):
    # A killed worker may leave a private staging directory. Never use
    # it as proof, clean it implicitly, or lose it from dependency counts.
    root = scratch.parent
    prior = {}
    names = set()
    files = size = 0
    with os.scandir(root) as entries:
        for entry in entries:
            ctx.check()
            names.add(entry.name)
            if entry.name == scratch.name:
                continue
            require(
                entry.name.startswith(ctx.operation_id + "-") and len(names) <= 1024,
                "expected dedicated standby scratch",
            )
            path = Path(entry.path)
            pin = scratch_identity(path, private=True)
            require(pin[1].device == scratch.stat().st_dev, "scratch crossed mount")
            tree = root_generation(
                path,
                ctx.max_bytes - size,
                ctx.memory_bytes // 512 - files,
                independent=True,
                single_filesystem=True,
            )
            size += tree.size
            files += tree.files
            observed.extend([pin, (path, tree)])
            prior[entry.name] = tree.digest.hex()
    observed.append((root, DirectoryListing(frozenset(names))))
    if not prior:
        return {}
    return {
        "interrupted_scratch": dict(
            directories=len(prior),
            files=files,
            bytes=size,
            inventory_sha256=digest(prior),
            retirement_blocked=True,
        )
    }


@contextmanager
def private_workspace(ctx, spec):
    directory_fd = os.open(
        spec["scratch"], os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW
    )
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        scratch_identity(spec["scratch"], private=True)
        require(
            os.path.samestat(Path(spec["scratch"]).lstat(), os.fstat(directory_fd)),
            "standby scratch changed",
        )
        with TemporaryDirectory(
            dir=spec["scratch"], prefix=ctx.operation_id + "-"
        ) as directory:
            yield Path(directory)
    finally:
        os.close(directory_fd)


def _require_limits(spec, memory_bytes, max_bytes):
    require(memory_bytes >= 64 << 20, "insufficient standby recovery memory")
    require(spec["total_bytes"] <= max_bytes, "standby seed exceeds byte limit")


class _Admission:
    def __init__(self, ctx, spec, scratch):
        self.observed = []
        self.scratch = scratch
        self.spec = spec
        _require_limits(spec, ctx.memory_bytes, ctx.max_bytes)
        scratch_pin = scratch_identity(spec["scratch"], private=True)
        self.observed.extend((scratch_pin, scratch_identity(scratch, private=True)))
        private_device = scratch_pin[1].device
        keys = pin_file(spec["metadata_keyring"])
        require(
            0 < keys[-1][1][2] <= ctx.memory_bytes // 32,
            "invalid metadata keyring size",
        )
        executable = pin_file(spec[_BINARY])
        self.observed.extend((*executable, *keys))
        binary = digest_pinned(executable, deadline=ctx.deadline)
        require(binary == spec["antfly_sha256"], "unexpected recovery binary")
        require(
            not Path(spec["metadata_keyring"]).stat().st_mode & 0o077,
            "expected private metadata keyring",
        )
        token = dict(
            binary=binary,
            keyring=digest_pinned(keys, deadline=ctx.deadline),
            scratch=[private_device, scratch_pin[1].inode],
        )
        self.residual = interrupted_scratch(ctx, scratch, self.observed)
        left = ctx.max_bytes
        for role in ("former_fence", "promoted_fence"):
            path = Path(spec[role])
            require(
                path.stat().st_dev == private_device,
                "journal scratch outside standby mount",
            )
            tree = _read_fence(ctx, spec, path, scratch, left)
            self.observed.append((path, tree))
            token[role] = tree.digest.hex()
            left -= tree.size

        for role in ("retained", "object_store"):
            ctx.check()
            path = Path(spec[role])
            if role == "object_store":
                path = (
                    path
                    / "buckets"
                    / "antfly-ha-seeds"
                    / "objects"
                    / "generations"
                    / spec["generation"]
                )
                require(path.resolve(strict=True) == path, "ambiguous standby archive")
            tree = root_generation(
                path,
                left,
                ctx.memory_bytes // 512,
                independent=True,
                single_filesystem=True,
            )
            left -= tree.size
            self.observed.append((path, tree))
            token[role] = tree.digest.hex()
        # Object store files carry their own physical framing. Only the
        # native reader decodes those files. Preflight the independent logical
        # receipt captured at installation and check it again on cold restore.
        receipt_pins = pin_file(spec["archive_receipt"])
        self.observed.extend(receipt_pins)
        self.receipt = _receipt(ctx, spec, receipt_pins)
        topology = (
            Path(spec["retained"])
            / "generations"
            / spec["generation"]
            / "content"
            / "TOPOLOGY.json"
        )
        require(
            topology.lstat().st_size <= ctx.memory_bytes // 16,
            "oversized standby topology",
        )
        copies = discover(Path(spec["retained"]), {})
        require(
            len(copies) == 1, "expected one independently retained metadata capture"
        )
        (seed,) = copies
        require(
            seed["format"] == "metadata_seed"
            and seed["generation"] == spec["generation"]
            and seed["sha256"] == spec["metadata_sha256"]
            and seed["topology_sha256"] == spec["topology_sha256"],
            "unexpected retained metadata capture",
        )
        self.retained = Path(seed["path"])
        self.binding = digest(token)
        self.check()

    def check(self):
        require(current_generations(self.observed), "standby recovery inputs changed")

    def seed(self, ctx, content):
        seed = content / _SEED.path
        require(
            digest_pinned(pin_file(content / "TOPOLOGY.json"), deadline=ctx.deadline)
            == self.spec["topology_sha256"]
            and digest_pinned(pin_file(seed), deadline=ctx.deadline)
            == self.spec["metadata_sha256"],
            "metadata seed changed",
        )
        report = _native(
            ctx,
            self.spec,
            self.scratch,
            "storage",
            _SEED.command,
            seed,
            self.spec["generation"],
            self.spec["metadata_keyring"],
            "--max-input-bytes",
            str(seed.stat().st_size),
        )
        require(
            report["format"] == "metadata_seed"
            and report[_SEED.validation] is True
            and report["generation"] == self.spec["generation"]
            and report["sha256"] == self.spec["metadata_sha256"]
            and valid_nonempty_pin(report.get("checkpoint_sha256"))
            and report["checkpoint_sha256"] != report["sha256"]
            and _positive(report["size_bytes"])
            and report["size_bytes"] == seed.stat().st_size
            and _positive(report["payload_bytes"])
            and report["manifest_bytes"] == 8,
            "metadata seed did not recover",
        )
        EnvelopeDependency.read(report, "metadata_seed", required=True)
        return {k: report[k] for k in ("key_dependency", "checkpoint_sha256")}

    def recover(self, ctx):
        stage = self.scratch / "recovered"
        flags = [
            part
            for k, v in _parameters(self.spec).items()
            for part in ("--" + k.replace("_", "-"), str(v))
        ]
        flags += ["--staging-root", stage]
        report = _native(
            ctx,
            self.spec,
            self.scratch,
            "standby",
            "artifact",
            "restore",
            *flags,
            "--location",
            Path(self.spec["object_store"]).as_uri(),
        )
        require(
            digest(report) == digest(self.receipt)
            and digest_pinned(
                pin_file(stage / ".antfly-ha-seed-receipt.json"), deadline=ctx.deadline
            )
            == self.spec["archive_receipt_sha256"],
            "wrong restored seed generation",
        )
        checked = _native(
            ctx, self.spec, self.scratch, "standby", "artifact", "verify", *flags
        )
        require(checked.get("verified") is True, "cold standby verification failed")
        require(
            not os.path.samefile(self.retained, stage / _SEED.path),
            "standby seed is its own recovery copy",
        )
        return self.seed(ctx, stage)


class StandbyRecoveryAdapter:
    backend = "hot_standby"
    operation = "recover"

    def __init__(self, spec):
        require(
            type(spec) is dict
            and set(spec)
            == _PATHS
            | _PINS
            | {
                "generation",
                "slot_name",
                "old_primary_id",
                "acknowledged_lsn",
                "checkpoint_lsn",
                "identity",
                "binding",
                "total_bytes",
            },
            "unexpected standby recovery fields",
        )
        self.spec = spec = deepcopy(spec)
        require(
            all(valid_nonempty_pin(spec[name]) for name in _PINS),
            "missing standby identity digest",
        )
        binding = spec["binding"]
        identity = spec["identity"]
        require(
            type(binding) is dict
            and set(binding) == _BINDING
            and type(identity) is dict
            and set(identity) == _IDENTITY
            and all(map(_positive, identity.values()))
            and _positive(binding["topology_generation"])
            and _positive(spec["acknowledged_lsn"])
            and _positive(spec["checkpoint_lsn"])
            and _positive(spec["total_bytes"])
            and spec["acknowledged_lsn"] >= spec["checkpoint_lsn"]
            and spec["old_primary_id"] != binding["node_id"],
            "invalid standby identity",
        )
        for name in ("generation", "slot_name", "old_primary_id"):
            _identifier(spec[name])
        for name in _BINDING - {"topology_generation"}:
            _identifier(binding[name])
        paths = []
        for name in _PATHS:
            value = spec[name]
            require(
                type(value) is str
                and value.isprintable()
                and value.startswith("/")
                and len(value) < 4096,
                "invalid standby path",
            )
            path = Path(value)
            require(
                str(path) == value
                and ".." not in path.parts
                and all(
                    not path.is_relative_to(previous)
                    and not previous.is_relative_to(path)
                    for previous in paths
                ),
                "overlapping standby inputs",
            )
            paths.append(path)
        for field, node in (
            ("former_fence", spec["old_primary_id"]),
            ("promoted_fence", binding["node_id"]),
        ):
            path = Path(spec[field])
            require(
                path.name == "fence.wal"
                and path.parent.name in ("standby", "ha")
                and path.parent.parent.name == node,
                "standby journal role changed",
            )

    def check_limits(self, *, memory_bytes, max_bytes, **_):
        _require_limits(self.spec, memory_bytes, max_bytes)

    def describe(self):
        return dict(
            scope="standby-seed:" + digest(_parameters(self.spec)),
            dependencies=[self.spec[k] for k in sorted(_PINS)],
            estimated=dict(
                bytes=self.spec["total_bytes"], journal_copies=2, metadata_seeds=2
            ),
            prerequisites=[
                "two stopped role journals and dedicated private scratch on an encrypted volume",
                "matching non-forced promotion at the acknowledged LSN",
                "an independent metadata capture and a local file-backed seed archive",
            ],
        )

    @contextmanager
    def admit(self, ctx, data):
        for name in _PATHS:
            path = Path(self.spec[name])
            require(
                path.resolve(strict=True) == path, "ambiguous standby recovery path"
            )
        with private_workspace(ctx, self.spec) as directory:
            guard = _Admission(ctx, self.spec, Path(directory))
            require(
                guard.binding == data.get("binding", guard.binding),
                "standby inputs changed across turns",
            )
            self._guard = guard
            try:
                yield guard
            finally:
                self._guard = None

    def validate(self, ctx, data):
        require(not data, "unexpected prior standby progress")
        return Step(dict(binding=self._guard.binding))

    def prepare(self, ctx, data):
        dependency = self._guard.seed(ctx, self._guard.retained.parent)
        return Step(dict(data, dependency=dependency, files=1))

    def execute(self, ctx, data):
        restored = self._guard.recover(ctx)
        require(
            digest(restored) == digest(data["dependency"]),
            "restored seed dependency changed",
        )
        return Step(
            dict(
                data,
                files=2,
                bytes=self.spec["total_bytes"],
                receipt=digest(self._guard.receipt),
            )
        )

    def _confirm(self, ctx, data):
        require(
            data["files"] == 2
            and data["receipt"] == digest(self._guard.receipt)
            and digest(data["dependency"])
            == digest(self._guard.seed(ctx, self._guard.retained.parent)),
            "standby recovery changed",
        )
        return dict(
            generation=self.spec["generation"],
            checkpoint_lsn=self.spec["checkpoint_lsn"],
            acknowledged_lsn=self.spec["acknowledged_lsn"],
            fence_sha256=self.spec["fence_sha256"],
            capture_receipt_sha256=self.spec["capture_receipt_sha256"],
            archive_receipt_sha256=self.spec["archive_receipt_sha256"],
            metadata_sha256=self.spec["metadata_sha256"],
            topology_sha256=self.spec["topology_sha256"],
            **data["dependency"],
        )

    def verify(self, ctx, data):
        return Step(data, evidence=self._confirm(ctx, data))

    def publish(self, ctx, data):
        evidence = self._confirm(ctx, data)
        require(
            digest(ctx.evidence["verify"]) == digest(evidence),
            "standby verification changed",
        )
        return Step(
            data, evidence=dict(recovery_sha256=digest(evidence), activated=False)
        )

    def retire(self, ctx, data):
        evidence = self._confirm(ctx, data)
        require(
            ctx.evidence["publish"]["recovery_sha256"] == digest(evidence),
            "standby publication changed",
        )
        return Step(
            data,
            evidence=dict(
                retained=True,
                copies=2,
                key_retirement_authorized=False,
                **self._guard.residual,
            ),
        )

    def cancel(self, ctx, data):
        ctx.check()
        return Step(
            data, evidence=dict(retained=True, activated=False, **self._guard.residual)
        )
