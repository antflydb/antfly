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

"""Hand off a detached portable backup under an independent local key.

Rewrap preserves the authenticated stream. Rotate invokes native backup rekey,
which emits a new stream and data key. Only the verified ciphertext is renamed.
The source, both keyrings and interrupted private output remain in inventory.
The operator keeps the dedicated output directory offline until completion.

Each native turn streams one bounded archive. max_bytes covers the input,
expanded stream and output including retained partial writes. memory_bytes
budgets the controller's buffers and report parsing, not total native RSS.
"""

import fcntl
import hashlib
import json
import os
import re
import secrets
import stat
import subprocess
from contextlib import contextmanager
from pathlib import Path

from .archives import valid_archive_size
from .authority import digest_pinned, pin_executable, pin_file
from .envelope_rotation import read_ring
from .evidence import (
    _publish_new_checkpoint,
    canonical_json_sha256 as digest,
    file_generation,
    unique_fields,
)
from .generations import current_generations, scratch_environment, scratch_identity
from .key_dependency import EnvelopeDependency, archive_ciphers, valid_nonempty_pin
from .native import run_command
from .operations import Step, require

_INPUTS = ("antfly", "archive", "archive_keyring", "successor_keyring")
_FIELDS = {
    "scope",
    "destination",
    "archive_size",
    *_INPUTS,
    *(k + "_sha256" for k in _INPUTS),
}
_AES = {"cipher": "aes256-gcm", "envelope_cipher": "aes256-gcm"}


def _native(ctx, command, scratch, *, lock=None, before_writer=None):
    """The writer retains only its destination lock, even after parent exit."""
    ctx.check()
    env = scratch_environment(scratch)
    # A mount probe may have consumed the remaining dispatch budget.
    ctx.check()
    result = run_command(
        command,
        deadline=ctx.deadline,
        memory_bytes=ctx.memory_bytes,
        report_limit=1 << 20,
        read_check=ctx.check if lock is None else None,
        before_spawn=before_writer,
        cooperative_deadline=before_writer is not None,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        pass_fds=() if lock is None else (lock,),
    )
    require(result.returncode == 0, "archive command rejected")
    ctx.check()
    if lock is None:
        return json.loads(result.stdout, object_pairs_hook=unique_fields)


def _file(path, *, private=False, links=1):
    info = path.lstat()
    require(
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == links
        and (
            not private or (info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0)
        ),
        "unexpected archive file",
    )
    return file_generation(info)


class ArchiveAdapter:
    backend = "local"

    def __init__(self, plan, checkpoint):
        self.operation = plan["operation"]
        self.spec = s = plan["spec"]
        require(
            self.operation in ("rewrap", "rotate")
            and plan["backend"] == self.backend
            and s.keys() == _FIELDS
            and s["scope"] == "portable_archive"
            and valid_archive_size(s["archive_size"])
            and all(valid_nonempty_pin(s[name + "_sha256"]) for name in _INPUTS)
            and all(
                type(s[k]) is str
                and "\0" not in s[k]
                and Path(s[k]).is_absolute()
                and ".." not in Path(s[k]).parts
                for k in (*_INPUTS, "destination")
            )
            and s["archive"].endswith(".afe")
            and s["destination"].endswith(".afe"),
            "invalid portable archive operation",
        )
        self.paths = {name: Path(s[name]) for name in _INPUTS}
        self.target = Path(s["destination"])
        self.parent = self.target.parent
        require(
            len(set(self.paths.values())) == len(_INPUTS)
            and not self.target.name.startswith(".antfly-")
            and all(
                self.parent not in path.parents
                for path in (*self.paths.values(), Path(checkpoint).absolute())
            ),
            "expected a dedicated archive destination",
        )

    def check_limits(self, *, max_bytes, **_):
        require(
            self.spec["archive_size"] <= min(max_bytes, 64 << 30),
            "archive exceeds byte limit",
        )

    def describe(self):
        return dict(
            scope="portable-archive:" + digest(str(self.target)),
            dependencies=[k + ":" + self.spec[k + "_sha256"] for k in _INPUTS],
            estimated=dict(files=1, archive_bytes=self.spec["archive_size"]),
            prerequisites=[
                "one portable AFE and pinned native verifier",
                "two independent private single-key rings",
                "private empty destination directory on protected storage",
                "retain the original archive and key until separate retirement",
            ],
        )

    @contextmanager
    def _directory_lease(self, ctx):
        """Serialize publication by physical directory, across controller slots."""
        ctx.check()
        fd = os.open(self.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            root = os.fstat(fd)
            pin = scratch_identity(self.parent, private=True)
            require(
                (root.st_dev, root.st_ino) == (pin[1].device, pin[1].inode)
                and self.parent.resolve(strict=True) == self.parent
                and all(p.resolve(strict=True) == p for p in self.paths.values()),
                "archive mount changed",
            )
            ctx.check()
            yield fd, pin
        finally:
            os.close(fd)

    @contextmanager
    def _lease(self, ctx, data):
        with self._directory_lease(ctx) as (fd, pin):
            binary = pin_executable(self.paths["antfly"])
            source = pin_file(self.paths["archive"])
            self.check_limits(max_bytes=ctx.max_bytes)
            require(
                _file(self.paths["archive"]) == source[0][1]
                and source[0][1][2] == self.spec["archive_size"],
                "archive generation changed or too large",
            )
            if not data:
                require(
                    digest_pinned(binary, deadline=ctx.deadline)
                    == self.spec["antfly_sha256"],
                    "unapproved archive command",
                )
            rings, material, key_ids = {}, set(), []
            for slot in ("archive_keyring", "successor_keyring"):
                path = self.paths[slot]
                ring, keys = read_ring(path, rings)
                require(
                    _file(path, private=True) == rings[path]
                    and ring["sha256"] == self.spec[slot + "_sha256"],
                    "changed archive keyring",
                )
                material.add(hashlib.sha256(keys[ring["id"]]).hexdigest())
                del keys
                key_ids.append(ring["id"])
            previous, successor = key_ids
            require(
                previous != successor
                and len(material) == 2
                and ctx.controller_sha256 not in material,
                "archive operation requires independent key material",
            )
            del material
            # Local wrappers have a fixed size apart from the UTF-8 key ID.
            # Rekey packs short input frames without increasing their count.
            bound = self.spec["archive_size"] + max(
                0, len(successor.encode()) - len(previous.encode())
            )
            require(bound <= ctx.max_bytes, "insufficient archive output budget")
            inputs = (*binary, *source, *rings.items())
            binding = digest(
                [pin[1].device, pin[1].inode, [list(v) for _, v in inputs]]
            )
            require(not data or data["binding"] == binding, "archive authority changed")

            def check(*, leased=pin):
                ctx.check()
                require(
                    leased == pin
                    and current_generations((*inputs, pin))
                    and all(
                        p.resolve(strict=True) == p
                        for p in (*self.paths.values(), self.parent)
                    ),
                    "archive inputs changed during operation",
                )
                # A mount or keyring lookup can outlive the controller turn.
                ctx.check()

            check()
            yield (
                fd,
                check,
                dict(
                    binding=binding, previous=previous, successor=successor, bound=bound
                ),
            )
            check()

    def _step(self, ctx, data, check, inventory, *, evidence=None):
        def check_receipt():
            # A delegated writer may still own the original descriptor.
            # Reacquire independently after the receipt sync, then compare
            # the post-write names, generations and retained partials. The
            # original authority checks need no keyring or payload reads.
            with self._directory_lease(ctx) as (_, leased):
                check(leased=leased)
                require(
                    self._inventory(ctx, data) == inventory,
                    "archive inventory changed during receipt sync",
                )
                check()

        return Step(data, evidence=evidence, check_receipt=check_receipt)

    def _inventory(self, ctx, data):
        """Partial native writes stay private and are never inputs to a retry."""
        stage = data.get("stage")
        names, partials, linked = {}, {}, {}
        interrupted = ctx.phase == "cancel" or (ctx.phase == "execute" and ctx.retry)
        with os.scandir(self.parent) as entries:
            for entry in entries:
                ctx.check()
                path = Path(entry.path)
                pair = interrupted and entry.stat(follow_symlinks=False).st_nlink == 2
                token = _file(path, private=True, links=2 if pair else 1)
                if pair:
                    linked[entry.name] = token
                if entry.name in (stage, self.target.name):
                    require(
                        0 < token[2] <= data["bound"], "invalid archive result size"
                    )
                    names[entry.name] = token
                else:
                    require(
                        stage
                        and len(partials) < 32
                        and re.fullmatch(
                            re.escape(stage) + r"\.partial-[0-9a-f]{32}", entry.name
                        ),
                        "unexpected private archive member",
                    )
                    partials[entry.name] = token
        alias = None
        if linked:
            # The native publisher links its private file, syncs the directory,
            # then removes that temporary name. Only those exact two names may
            # refer to one inode, and only after an interrupted write.
            require(
                stage in linked
                and len(linked) == 2
                and len(set(linked.values())) == 1
                and self.target.name not in names,
                "unexpected archive hard link",
            )
            alias = next(k for k in linked if k != stage)
            del partials[alias]
        total = sum(v[2] for v in partials.values())
        require(
            total <= ctx.max_bytes and len(names) <= 1, "conflicting archive outputs"
        )
        retained = dict(
            files=len(partials), bytes=total, generation_sha256=digest(partials)
        )
        require(
            "residual" not in data or retained == data["residual"],
            "partial archive inventory changed",
        )
        return names, retained, alias

    def _cli(self, ctx, check, action, *args, lock=None):
        check()
        result = _native(
            ctx,
            [
                self.spec["antfly"],
                "--no-agent",
                "--output",
                "json",
                "backup",
                action,
                *map(str, args),
            ],
            self.parent,
            lock=lock,
            before_writer=check if action in ("rewrap", "rekey") else None,
        )
        check()
        return result

    def _read(self, ctx, check, path, ring, key_id, token, *, links=1):
        """Match the two native reports on ciphertext, key and exact stream."""
        args = (
            "--input",
            path,
            "--keyring",
            self.paths[ring],
            "--max-input-bytes",
            token[2],
            "--max-expanded-bytes",
            ctx.max_bytes,
        )
        report = self._cli(ctx, check, "verify", *args)
        EnvelopeDependency.read(report, "afe", required=True)
        require(
            report["format"] == "afe"
            and report["payload_format"] == "other"
            and report["wrapping_key_id"] == key_id
            and archive_ciphers(report) == _AES
            and report["size_bytes"] == token[2]
            and valid_nonempty_pin(report["sha256"])
            and valid_archive_size(report["payload_bytes"])
            and type(report["manifest_bytes"]) is int
            and report["manifest_bytes"] >= 0
            and report["payload_bytes"] + report["manifest_bytes"] <= ctx.max_bytes,
            "unverified portable stream",
        )
        if ring == "archive_keyring":
            require(
                report["sha256"] == self.spec["archive_sha256"],
                "unapproved source archive",
            )
        proof = self._cli(ctx, check, "inspect", *args)
        source = proof["source"]
        outer = source["archive_protection"]
        EnvelopeDependency.read(outer, "afe", required=True)
        require(
            source["format"] == "portable"
            and source["size_bytes"] == report["payload_bytes"]
            and valid_nonempty_pin(source["sha256"])
            and (
                source.get("catalog_sha256") is None
                or valid_nonempty_pin(source["catalog_sha256"])
            )
            and outer["ciphertext_size_bytes"] == token[2]
            and outer["ciphertext_sha256"] == report["sha256"]
            and outer["stream_id"] == report["stream_id"]
            and outer["key_dependency"] == report["key_dependency"]
            and archive_ciphers(outer) == _AES
            and proof["completeness"]["scan_complete"] is True
            and proof["completeness"].get("failure_code") is None
            and proof["compatibility"].get("restore_blocker") is None
            and proof["compatibility"].get("verdict") != "blocked"
            and valid_archive_size(proof["inventory"]["shards"])
            and _file(path, links=links) == token,
            "portable inspection mismatch",
        )
        return dict(
            key_dependency=report["key_dependency"],
            stream_id=report["stream_id"],
            sha256=report["sha256"],
            size_bytes=report["size_bytes"],
            logical=dict(
                payload_bytes=report["payload_bytes"],
                payload_sha256=source["sha256"],
                manifest_bytes=report["manifest_bytes"],
                catalog_sha256=source.get("catalog_sha256"),
                inventory_sha256=digest(proof["inventory"]),
            ),
        )

    def validate(self, ctx, data):
        with self._lease(ctx, data) as (_, check, initial):
            inventory = self._inventory(ctx, initial)
            require(not inventory[0], "archive destination is not empty")
            archive = self.paths["archive"]
            source = self._read(
                ctx,
                check,
                archive,
                "archive_keyring",
                initial["previous"],
                _file(archive),
            )
            return self._step(ctx, dict(initial, source=source), check, inventory)

    def prepare(self, ctx, data):
        with self._lease(ctx, data) as (_, check, _):
            inventory = self._inventory(ctx, data)
            require(not inventory[0], "archive destination already occupied")
            # Checkpoint the private name before the only native write. A lost
            # reply can retry this name only, never an arbitrary output file.
            stage = f".antfly-{ctx.operation_id}-{secrets.token_hex(16)}.afe"
            return self._step(ctx, dict(data, stage=stage), check, inventory)

    def execute(self, ctx, data):
        with self._lease(ctx, data) as (fd, check, _):
            inventory = self._inventory(ctx, data)
            names, residual, alias = inventory
            stage = data["stage"]
            require(
                self.target.name not in names
                and (ctx.retry or (not names and not residual["files"]))
                and residual["bytes"] + data["bound"] <= ctx.max_bytes,
                "unexpected or oversized archive staging",
            )
            if not names:
                action = "rewrap" if self.operation == "rewrap" else "rekey"
                options = () if action == "rewrap" else ("--cipher", "aes256-gcm")
                self._cli(
                    ctx,
                    check,
                    action,
                    "--input",
                    self.paths["archive"],
                    "--out",
                    self.parent / stage,
                    "--keyring",
                    self.paths["archive_keyring"],
                    "--new-keyring",
                    self.paths["successor_keyring"],
                    "--source-sha256",
                    self.spec["archive_sha256"],
                    *options,
                    lock=fd,
                )
            elif alias:
                # Complete a lost native link/cleanup reply only after fully
                # authenticating both the staged stream and its old source.
                token = names[stage]
                self._successor(ctx, data, check, token, links=2)
                os.fsync(fd)
                check()
                require(
                    _file(self.parent / stage, private=True, links=2)
                    == token
                    == _file(self.parent / alias, private=True, links=2),
                    "native staging link changed",
                )
                # Revalidate the lease after probing both directory entries.
                # Once cleanup starts, sync it before the next stop check.
                check()
                os.unlink(alias, dir_fd=fd)
            os.fsync(fd)
            if not names or alias:
                inventory = self._inventory(ctx, dict(data, residual=residual))
                names, _, alias = inventory
            require(
                stage in names and alias is None, "native archive output incomplete"
            )
            token = names[stage]
            return self._step(
                ctx,
                dict(
                    data,
                    candidate=list(token),
                    residual=residual,
                    files=1,
                    bytes=token[2],
                ),
                check,
                inventory,
            )

    def _successor(self, ctx, data, check, token, *, links=1):
        destination = self._read(
            ctx,
            check,
            self.parent / data["stage"],
            "successor_keyring",
            data["successor"],
            token,
            links=links,
        )
        source = data["source"]
        require(
            source["logical"] == destination["logical"]
            and source["sha256"] != destination["sha256"]
            and (source["stream_id"] == destination["stream_id"])
            == (self.operation == "rewrap"),
            "archive handoff changed the payload or wrong stream identity",
        )
        return destination

    def verify(self, ctx, data):
        with self._lease(ctx, data) as (_, check, _):
            inventory = self._inventory(ctx, data)
            names, _, _ = inventory
            stage = data["stage"]
            require(
                names == {stage: tuple(data["candidate"])}, "archive candidate changed"
            )
            destination = self._successor(ctx, data, check, names[stage])
            source = data["source"]
            return self._step(
                ctx,
                data,
                check,
                inventory,
                evidence=dict(
                    source=source,
                    destination=destination,
                    cipher="aes256-gcm",
                    successor_only=True,
                    data_key_rotated=self.operation == "rotate",
                    private_partials=data["residual"],
                ),
            )

    def publish(self, ctx, data):
        with self._lease(ctx, data) as (fd, check, _):
            receipt = ctx.evidence["verify"]
            stage = data["stage"]
            names, _, _ = self._inventory(ctx, data)
            installed = self.target.name in names
            name = self.target.name if installed else stage
            # Exclusive rename changes ctime. Bind inode, length, mtime and
            # the full authenticated digest even when reconciling lost fsync.
            token = names.get(name)
            require(
                token
                and (not installed or ctx.dispatched())
                and list(token[:-1]) == data["candidate"][:-1]
                and (installed or list(token) == data["candidate"]),
                "archive publication conflicts with verified staging",
            )
            current = self.parent / name
            expected = receipt["destination"]["sha256"]
            require(
                digest_pinned([(current, token)], deadline=ctx.deadline) == expected,
                "different archive bytes at publication",
            )
            check()
            require(
                _file(current, private=True) == token, "archive changed before publish"
            )
            if not installed:
                require(
                    self._inventory(ctx, data)[0] == names, "archive staging changed"
                )
                ctx.before_dispatch()
                check()
                require(
                    self._inventory(ctx, data)[0] == names, "archive staging changed"
                )
                # The final walk can block after the durable intent. Honor
                # withdrawal or input changes before the exclusive rename.
                check()
                _publish_new_checkpoint(fd, stage, self.target.name)
            os.fsync(fd)
            inventory = self._inventory(ctx, data)
            published, _, _ = inventory
            require(
                self.target.name in published
                and published[self.target.name][:-1] == token[:-1],
                "archive publication not durable",
            )
            return self._step(
                ctx,
                dict(data, published=list(published[self.target.name])),
                check,
                inventory,
                evidence=dict(sha256=expected, verification_sha256=digest(receipt)),
            )

    def retire(self, ctx, data):
        # Reopen the published name with the isolated replacement. Neither
        # file is an implicit retirement instruction, even after full rekey.
        with self._lease(ctx, data) as (_, check, _):
            inventory = self._inventory(ctx, data)
            names, _, _ = inventory
            target = self.target.name
            require(
                names == {target: tuple(data["published"])},
                "archive publication changed",
            )
            successor = self._read(
                ctx,
                check,
                self.target,
                "successor_keyring",
                data["successor"],
                names[target],
            )
            proof = ctx.evidence["verify"]
            require(
                successor == proof["destination"]
                and ctx.evidence["publish"]
                == dict(sha256=successor["sha256"], verification_sha256=digest(proof)),
                "published archive verification changed",
            )
            return self._step(
                ctx,
                data,
                check,
                inventory,
                evidence=dict(
                    sha256=successor["sha256"],
                    successor_only=True,
                    source_retained=True,
                    key_retirement_authorized=False,
                    requires_inventory_reconciliation=True,
                ),
            )

    def cancel(self, ctx, data):
        evidence = dict(
            published=False, key_retirement_authorized=False, source_retired=False
        )
        if not data:
            return Step(data, evidence=evidence)
        with self._lease(ctx, data) as (_, check, _):
            inventory = self._inventory(ctx, data)
            names, partials, alias = inventory
            require(self.target.name not in names, "archive publication observed")
            evidence.update(
                private_partials=partials,
                interrupted_link=alias is not None,
                private_staging_retained=bool(names or partials["files"]),
            )
            return self._step(ctx, data, check, inventory, evidence=evidence)
