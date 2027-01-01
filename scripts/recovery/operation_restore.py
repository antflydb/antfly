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

"""A bounded managed AFE restore into a new, offline directory.

The spec contains absolute paths named archive, destination, antfly, options,
operator_secret, archive_keyring, directory_keyring and checks. It also supplies
archive_size, archive_sha256, checks_sha256 and directory_owner. Checks use the
v2 recovery format with independent public and decrypt grants. Options follow
managed_lifecycle. The checks bind grant paths. Each worker must present valid
grants at those paths, which can be renewed between turns. No key material,
grants or row data enters the checkpoint.

The SDK streams one pinned archive per call. A lost execution result restarts
in fresh private scratch. Only an authenticated operation checkpoint can admit
a candidate. Partial or canceled copies stay private for inventory. Retirement
releases empty staging directories and their inert native lock files only.
Backups and keys remain untouched. Keep the destination offline through
completion. max_bytes caps the archive, the expanded stream and the closed
store. max_rows limits authorization probes. memory_bytes budgets Python
work buffers and inventory entries, not the native process's total RSS.
"""

import fcntl
import os
import re
import stat
import subprocess
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

# The native cold reader runs as a separate time-limited Python process.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = "recovery"

from . import drills, operation_control
from .archives import (
    managed_table_inventory,
    valid_archive_size,
    validate_managed_restore,
)
from .authority import (
    digest_pinned,
    managed_inputs,
    open_pinned,
    pin_executable,
    pin_file,
    read_bytes,
)
from .evidence import (
    _publish_new_checkpoint,
    canonical_json_sha256 as digest,
    file_generation,
    hash_generation,
    remaining_seconds,
)
from .generations import (
    MAX_ROOT_FILES,
    current_generations,
    path_absent,
    root_generation,
    scratch_identity,
)
from .key_dependency import (
    MANAGED_CIPHERS,
    TABLE_KEY_FIELDS,
    EnvelopeDependency,
    archive_ciphers,
    check_nested_key_claims,
    valid_cipher_count,
    valid_nonempty_pin,
)
from .managed import _catalog_names, _check_member
from .managed_generations import LOCK_SUFFIXES
from .native import native_report

if __name__ != "__main__":
    from .operations import Step

_PATHS = {
    "archive",
    "destination",
    "archive_keyring",
    "directory_keyring",
    "options",
    "operator_secret",
    "checks",
    "antfly",
}
_FIELDS = _PATHS | {
    "archive_size",
    "archive_sha256",
    "checks_sha256",
    "directory_owner",
}
_WORKER = Path(__file__).resolve().parents[1] / "managed_restore_worker.py"
_CLEANUP_SUFFIX = ".antfly-generation-cleanup-v1"
_CLEANUP = "database" + _CLEANUP_SUFFIX


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _identity(path, *, private=False):
    _, info = scratch_identity(path, private=private)
    return [info.device, info.inode]


@contextmanager
def _directory(path, expected):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        _require(
            expected == [info.st_dev, info.st_ino] == _identity(path, private=True),
            "restore directory changed",
        )
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _generation_locks(directory, name, *, staging=False, create=True):
    """Match generation_lifecycle's nonblocking prepare / publish lock order."""
    names = [name + suffix for suffix in reversed(LOCK_SUFFIXES)]
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
    if staging:
        # Only the SDK can create these markers in private staging. Its
        # cleanup lock is scoped to the whole parent, unlike reader leases.
        names.append(".antfly-generation-cleanup.lock")
    elif create:
        flags |= os.O_CREAT
    held = {}
    with ExitStack() as stack:
        for lock in names:
            try:
                fd = os.open(lock, flags, 0o600, dir_fd=directory)
            except FileNotFoundError:
                if staging:
                    continue
                raise
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            _require(
                stat.S_ISREG(info.st_mode)
                and info.st_size == 0
                and info.st_nlink == 1
                and info.st_uid == os.geteuid(),
                "invalid managed generation lock",
            )
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            held[lock] = list(file_generation(info))
        _require(
            all(
                list(
                    file_generation(
                        os.stat(lock, dir_fd=directory, follow_symlinks=False)
                    )
                )
                == generation
                for lock, generation in held.items()
            ),
            "managed generation lock changed",
        )
        yield held


def _staging_members(directory, locks, *, has_database):
    """Require the successful attempt to have no pending cleanup or sidecars."""
    expected = set(locks)
    if has_database:
        expected.add("database")
    markers = dict(locks)
    with os.scandir(directory) as entries:
        for entry in entries:
            if entry.name in expected:
                expected.remove(entry.name)
                continue
            _require(entry.name == _CLEANUP, "unexpected restore staging member")
            fd = os.open(
                _CLEANUP, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory
            )
            try:
                info = os.fstat(fd)
                with os.scandir(fd) as intents:
                    _require(
                        info.st_uid == os.geteuid()
                        and info.st_dev == os.fstat(directory).st_dev
                        and next(intents, None) is None,
                        "pending managed generation cleanup",
                    )
                markers[_CLEANUP] = list(file_generation(info))
            finally:
                os.close(fd)
    _require(not expected, "missing managed generation member")
    return markers


def _release_markers(ctx, directory, signed):
    # Missing markers are possible after a crash. Never remove a new file
    # or a marker that the worker did not authenticate before publication.
    with _generation_locks(directory, "database", staging=True) as locks:
        observed = _staging_members(directory, locks, has_database=False)
        _require(
            all(signed.get(k) == v for k, v in observed.items()),
            "staging ownership changed",
        )
        for name, generation in observed.items():
            ctx.check()
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
            _require(
                list(file_generation(current)) == generation, "staging marker changed"
            )
            remove = os.rmdir if name == _CLEANUP else os.unlink
            ctx.check()
            remove(name, dir_fd=directory)
        os.fsync(directory)


def _cold_read(database, operator_path):
    # No native handle, decrypted cache or key provider survives the import.
    import antfly_embedded as af
    from managed_restore_worker import (
        check_directory_access,
        read_restore_request,
        verify_restored_tables,
    )

    options, tables, ordinary, checks = read_restore_request()
    operator = read_bytes(pin_file(operator_path), limit=4096)
    _require(len(operator) >= 32, "invalid restore authority")
    mount = dict(storage=af.Storage.DIRECTORY, **checks["mount"])
    pins = check_directory_access(af, database, mount)
    operation_control.check()
    with af.open(database, mode=af.OpenMode.READONLY, **mount) as db:
        operation_control.check()
        db.configure_protected_tables(options, signing_secret=operator)
        operation_control.check()
        _require(
            _catalog_names(db, operator) == set(tables + ordinary),
            "restored table inventory differs",
        )
        for name in ordinary:
            operation_control.check()
            with db.open_table(name):
                pass
        operation_control.check()
        report = verify_restored_tables(db, tables, operator, checks["probes"])
    operation_control.check()
    _require(
        current_generations(pins), "restored directory changed during verification"
    )
    return dict(
        report, directory_key_required=True, wrong_directory_owner_rejected=True
    )


def _proof(report, config, checks_sha256):
    """Validate complete worker claims before reducing them to a digest."""
    _require(isinstance(report, dict), "invalid restore proof")
    check_nested_key_claims(report, {"tables"})
    tables, ordinary = managed_table_inventory(config)
    _require(
        isinstance(report.get("tables"), list)
        and len(report["tables"]) == len(tables)
        and report.get("verified_probe_count") == len(config["probes"]),
        "incomplete restore proof",
    )
    rows = []
    for name, row in zip(tables, report["tables"], strict=True):
        check_nested_key_claims(row, TABLE_KEY_FIELDS)
        rows.append(
            dict(
                table=name,
                **{
                    key: row[key]
                    for key in (
                        "file_id",
                        "policy_id",
                        *TABLE_KEY_FIELDS,
                        *MANAGED_CIPHERS,
                    )
                },
            )
        )
    managed = dict(
        report, tables=rows, ordinary_tables=ordinary, checks_sha256=checks_sha256
    )
    validate_managed_restore(managed, config)
    return {
        "verified_tables": len(tables),
        "verified_probes": len(config["probes"]),
        "proof_sha256": digest(managed),
    }


def _snapshot(ctx, database):
    return _pinned_snapshot(ctx, database)[0]


def _pinned_snapshot(ctx, database, *, expected=None):
    """Relocation-stable digest including ownership and all closed files."""
    ctx.check()
    limit = min(MAX_ROOT_FILES, ctx.memory_bytes // 512)
    byte_limit, file_limit = ctx.max_bytes, limit
    if expected is not None:
        byte_limit = min(byte_limit, expected["bytes"])
        file_limit = min(file_limit, expected["files"])
    nodes, leases = [], []
    base = os.fsencode(database)
    table_root = os.path.join(base, b"embedded/tables")

    def recheck(path, info):
        ctx.check()
        _check_member(path, info)

    def check(path, info):
        _require(len(nodes) < limit, "restore tree exceeds memory budget")
        recheck(path, info)
        if path.endswith(b".aflite") and os.path.dirname(path) != table_root:
            raise ValueError("untracked restored table")
        parts = [
            os.path.relpath(path, base).hex(),
            info.st_dev,
            info.st_ino,
            info.st_mode,
        ]
        nodes.append(digest(parts))

    def visit(path, info):
        with open_pinned([(Path(os.fsdecode(path)), file_generation(info))]) as (
            stream,
            size,
        ):
            prefix = b""
            # Every Lite read updates mmap reader slots. Bind the native
            # shared_lock_region.Header identity and terminal v8 SealBlock
            # across cold opens. Bind the whole file across publication.
            if os.path.dirname(path) == table_root and re.fullmatch(
                rb"[1-9][0-9]*(?:-[0-9a-f]{32})?\.aflite\.aflite-lock",
                os.path.basename(path),
            ):
                primary = os.lstat(path.removesuffix(b".aflite-lock"))
                prefix = stream.read(48)
                _require(
                    stat.S_ISREG(primary.st_mode)
                    and len(prefix) == 48
                    and prefix[:8] == b"AFLLOCK1"
                    # The sealing extension follows the declared base region.
                    and int.from_bytes(prefix[8:12], sys.byteorder) == 8
                    and 128
                    <= int.from_bytes(prefix[16:24], sys.byteorder)
                    <= size - 128
                    and int.from_bytes(prefix[24:32], sys.byteorder) == primary.st_ino,
                    "invalid Lite lease identity",
                )
            content = hash_generation(
                stream, size, prefix=prefix, deadline=ctx.deadline
            ).hexdigest()
            if prefix:
                stream.seek(size - 128)
                seal = stream.read(128)
                _require(len(seal) == 128, "short Lite seal")
        whole = digest([nodes[-1], file_generation(info), content])
        if prefix:
            leases.append(whole)
            nodes[-1] = digest([nodes[-1], size, prefix.hex(), seal.hex()])
        else:
            nodes[-1] = whole

    root = root_generation(
        database,
        byte_limit,
        file_limit,
        independent=True,
        single_filesystem=True,
        check_member=check,
        visit_file=visit,
    )
    _require(root.size > 0 and root.files > 0, "empty restored database")
    ctx.check()
    tree = {
        "database": _identity(database),
        "tree_sha256": digest(sorted(nodes)),
        "bytes": root.size,
        "files": root.files,
    }
    # Reuse the metadata digest from the authenticated walk. The receipt
    # must not retain the per-file hashes or reopen the payload for hashing.
    return (tree, digest(sorted(leases))), replace(root, check_member=recheck)


class RestoreAdapter:
    backend = "local"
    operation = "restore"
    defer_stage_inventory = False

    def __init__(self, spec: dict):
        _require(
            isinstance(spec, dict)
            and spec.keys() == _FIELDS
            and valid_nonempty_pin(spec["archive_sha256"])
            and valid_nonempty_pin(spec["checks_sha256"])
            and valid_archive_size(spec["archive_size"])
            and isinstance(spec["directory_owner"], str)
            and spec["directory_owner"].strip()
            and all(
                isinstance(spec[key], str)
                and "\0" not in spec[key]
                and Path(spec[key]).is_absolute()
                and ".." not in Path(spec[key]).parts
                for key in _PATHS
            ),
            "invalid managed restore specification",
        )
        self.spec = dict(spec)
        self.target = Path(spec["destination"])
        self.parent = self.target.parent
        _require(
            self.target.name
            and not self.target.name.startswith(".antfly-restore-")
            and ".restore-stage-" not in self.target.name
            and ".antfly-generation" not in self.target.name
            and spec["archive"].endswith(".afe"),
            "invalid restore paths",
        )

    def check_limits(self, *, max_bytes, **_):
        _require(self.spec["archive_size"] <= max_bytes, "archive exceeds byte limit")

    def describe(self):
        return {
            "scope": "managed-directory:" + digest(str(self.target)),
            "dependencies": [
                "managed-archive:" + self.spec["archive_sha256"],
                "managed-checks:" + self.spec["checks_sha256"],
            ],
            "estimated": {"archive_bytes": self.spec["archive_size"]},
            "prerequisites": [
                "private offline destination parent with an unused target name",
                "authenticated managed AFE and separate directory keyring",
                "managed table options and independent public and decrypt grants",
            ],
        }

    def _authority(self, ctx):
        ctx.check()
        spec = self.spec
        self.check_limits(max_bytes=ctx.max_bytes)
        cli_pins = pin_executable(spec["antfly"])
        observed = list(cli_pins)
        for name in ("checks", "options"):
            pins = pin_file(spec[name])
            _require(
                pins[0][1][2] <= ctx.memory_bytes // 16, "restore metadata too large"
            )
            observed.extend(pins)
        options, operator, inputs = managed_inputs(spec)
        observed.extend(inputs)
        archive_keys, directory_keys, inputs = drills.recovery_keyrings(
            spec["archive_keyring"], spec["directory_keyring"]
        )
        observed.extend(inputs)
        for path in (
            options["file_keyring"],
            options["field_keyring"],
            archive_keys,
            directory_keys,
        ):
            _require(
                pin_file(path)[0][1][2] <= ctx.memory_bytes // 16,
                "restore keyring exceeds memory budget",
            )
        operator_pins = pin_file(operator)
        _require(32 <= operator_pins[-1][1][2] <= 4096, "invalid restore authority")
        _require(
            digest_pinned(operator_pins, deadline=ctx.deadline)
            != ctx.controller_sha256,
            "controller and restore authorities must use independent secrets",
        )
        # Grant expiry must not strand a published-but-unacknowledged
        # directory. The pinned checks document fixes the required paths,
        # grant roles, probes and expected results. Validate fresh grants
        # against that contract and hold their exact generations for this
        # invocation only, including the exclusive publication boundary.
        grant_inputs = []
        config, checksum = drills.load_managed_recovery_checks(
            Path(spec["checks"]), grant_inputs
        )
        _require(
            config["version"] == 2
            and checksum == spec["checks_sha256"]
            and 0 < len(config["probes"]) <= ctx.max_rows,
            "unexpected recovery checks or probe budget",
        )
        tables, ordinary = managed_table_inventory(config)
        _require("default" not in tables + ordinary, "restore requires named tables")
        # Resolved grant paths and escaped JSON can be larger than the
        # pinned input files. Charge the worker's exact stdin allowance
        # before allocating a large token or handing anything to the SDK.
        payload = [
            options,
            tables,
            ordinary,
            {
                "mount": {
                    "directory_keyring": str(directory_keys),
                    "directory_owner": spec["directory_owner"],
                },
                "probes": config["probes"],
            },
        ]
        request = bytearray()
        try:
            for chunk in operation_control.report_chunks(
                payload, ctx.memory_bytes // 8
            ):
                request.extend(chunk.encode("ascii"))
        except operation_control.ReportTooLarge:
            raise ValueError("restore request exceeds memory budget") from None
        for file in (sys.executable, _WORKER, __file__):
            observed.extend(pin_file(file))
        if library := os.getenv("ANTFLY_LIBRARY"):
            observed.extend(pin_file(library))
        authority = digest(
            [[str(path), list(generation)] for path, generation in observed]
        )
        observed.extend(grant_inputs)
        ctx.check()
        _require(current_generations(observed), "restore authority changed")
        return SimpleNamespace(
            observed=observed,
            authority=authority,
            request=request,
            operator=operator,
            archive_keys=archive_keys,
            config=config,
            cli_pins=cli_pins,
        )

    def _check(self, ctx, data, inputs=None):
        ctx.check()
        _require(
            data["binding"] == digest([ctx.operation_id, self.spec])
            and _identity(self.parent, private=True) == data["parent"],
            "restore plan or destination parent changed",
        )
        if inputs:
            _require(
                inputs.authority == data["authority"]
                and current_generations(inputs.observed),
                "restore authority changed",
            )

    def _unused_ownership(self):
        # A missing live directory alone does not prove the previous owner
        # finished. Never let a cold open reconcile someone else's retirement.
        _require(
            path_absent(self.target.with_name(self.target.name + _CLEANUP_SUFFIX)),
            "existing managed generation cleanup",
        )

    def _absent(self):
        self._unused_ownership()
        _require(path_absent(self.target), "restore destination already exists")

    def _stage(self, ctx, data):
        self._check(ctx, data)
        name = data["stage"]
        _require(
            re.fullmatch(r"\.antfly-restore-[0-9a-f]{32}-[a-z0-9_]+", name)
            and name.startswith(".antfly-restore-" + ctx.operation_id + "-"),
            "invalid restore stage",
        )
        stage = self.parent / name
        _require(
            _identity(stage, private=True) == data["stage_id"]
            and data["stage_id"][0] == data["parent"][0],
            "restore stage changed",
        )
        return stage

    def _attempt(self, ctx, data):
        stage = self._stage(ctx, data)
        _require(
            re.fullmatch(r"attempt-[a-z0-9_]+", data["attempt"]),
            "invalid restore attempt",
        )
        attempt = stage / data["attempt"]
        _require(
            _identity(attempt, private=True) == data["attempt_id"]
            and data["attempt_id"][0] == data["stage_id"][0],
            "restore attempt changed",
        )
        return attempt

    def _check_installed(self, ctx, data, generation, locks):
        # An observer cannot recreate a missing generation marker. A fresh
        # retry reacquires the regular publication leases if needed.
        with (
            _directory(self.parent, data["parent"]) as fd,
            _generation_locks(fd, self.target.name, create=False) as current,
        ):
            _require(
                current == locks and generation.matches(self.target),
                "installed restore generation changed",
            )
            self._unused_ownership()
            ctx.check()

    def _step(self, ctx, data, inputs, *, evidence=None, generation=None, locks=None):
        # Retain only the authority generations for this turn. Grants are
        # renewable on retry and the request can contain private material.
        observed = tuple(inputs.observed)

        def check_receipt():
            self._check(ctx, data)
            if "attempt" in data:
                attempt = self._attempt(ctx, data)
                with (
                    _directory(attempt, data["attempt_id"]) as fd,
                    _generation_locks(fd, "database", staging=True) as markers,
                ):
                    if locks is None:
                        _require(
                            generation is not None
                            and generation.matches(attempt / "database"),
                            "staged restore generation changed",
                        )
                    _require(
                        _staging_members(fd, markers, has_database=locks is None)
                        == data["markers"],
                        "restore staging changed",
                    )
            elif "stage" in data:
                self._stage(ctx, data)
            if locks is None:
                self._absent()
            else:
                self._check_installed(ctx, data, generation, locks)
            _require(
                current_generations(observed, check=ctx.check),
                "restore authority changed",
            )
            ctx.check()

        return Step(data, evidence=evidence, check_receipt=check_receipt)

    def validate(self, ctx, progress):
        """Authenticate the exact input and enforce the native expansion cap."""
        ctx.check()
        self._absent()
        spec = self.spec
        parent = _identity(self.parent, private=True)
        inputs = self._authority(ctx)
        pins = pin_file(spec["archive"])
        inputs.observed.extend(pins)
        _require(
            pins[0][1][2] == spec["archive_size"], "unexpected restore archive size"
        )
        args = SimpleNamespace(
            cli_pins=inputs.cli_pins,
            deadline=ctx.deadline,
            timeout_seconds=remaining_seconds(ctx.deadline),
        )
        cli = drills.recovery_cli(
            args, self.parent, inputs.observed, report_memory_bytes=ctx.memory_bytes
        )

        def bounded(*args):
            ctx.check()
            with operation_control.offline(
                ctx, deadline=ctx.deadline, disposable_readers=True
            ):
                return cli(*args, "--max-expanded-bytes", ctx.max_bytes)

        try:
            header = drills.verify_recovery_archive(
                bounded,
                spec["archive"],
                inputs.archive_keys,
                spec["archive_size"],
                spec["archive_sha256"],
            )
        except subprocess.TimeoutExpired:
            raise TimeoutError("archive verification deadline exceeded") from None
        except drills.VerificationError:
            ctx.check()
            raise ValueError("managed archive verification failed") from None
        EnvelopeDependency.read(header, "managed_afe", required=True)
        _require(
            header.get("payload_format") == "managed_embedded"
            and archive_ciphers(header) is not None
            and valid_cipher_count(header.get("manifest_bytes"))
            and valid_archive_size(header.get("payload_bytes"))
            and header["manifest_bytes"] + header["payload_bytes"] <= ctx.max_bytes,
            "invalid or oversized managed archive",
        )
        data = {
            "binding": digest([ctx.operation_id, spec]),
            "parent": parent,
            "authority": inputs.authority,
            "source": list(pins[0][1]),
            "expanded_bytes": header["manifest_bytes"] + header["payload_bytes"],
        }
        self._check(ctx, data, inputs)
        self._absent()
        return self._step(ctx, data, inputs)

    def prepare(self, ctx, progress):
        inputs = self._authority(ctx)
        self._check(ctx, progress, inputs)
        self._absent()
        if "stage" in progress:
            self._stage(ctx, progress)
            return self._step(ctx, progress, inputs)
        with _directory(self.parent, progress["parent"]) as parent_fd:
            ctx.check()
            stage = Path(
                tempfile.mkdtemp(
                    prefix=f".antfly-restore-{ctx.operation_id}-", dir=self.parent
                )
            )
            data = dict(
                progress, stage=stage.name, stage_id=_identity(stage, private=True)
            )
            os.fsync(parent_fd)
        self._check(ctx, data, inputs)
        self._stage(ctx, data)
        return self._step(ctx, data, inputs)

    def _run(self, ctx, data, inputs, command, scratch, *, read_only):
        self._check(ctx, data, inputs)
        try:
            report = native_report(
                [
                    sys.executable,
                    "-B",
                    *command,
                    *operation_control.worker_arguments(ctx),
                ],
                remaining_seconds(ctx.deadline),
                deadline=ctx.deadline,
                request=inputs.request,
                scratch=scratch,
                memory_bytes=ctx.memory_bytes,
                # A disposable cold reader can stop while a grant changes.
                # Leave a writing worker under its lease until it has closed.
                read_check=(lambda: self._check(ctx, data, inputs))
                if read_only
                else None,
            )
        except subprocess.TimeoutExpired:
            raise TimeoutError("managed restore deadline exceeded") from None
        except subprocess.CalledProcessError:
            raise ValueError("native managed restore rejected") from None
        self._check(ctx, data, inputs)
        return _proof(report, inputs.config, self.spec["checks_sha256"])

    def execute(self, ctx, progress):
        inputs = self._authority(ctx)
        pins = pin_file(self.spec["archive"])
        inputs.observed.extend(pins)
        self._check(ctx, progress, inputs)
        self._absent()
        _require(
            list(pins[0][1]) == progress["source"]
            and progress["expanded_bytes"] <= ctx.max_bytes,
            "admitted archive changed or exceeds byte limit",
        )
        stage = self._stage(ctx, progress)
        # Never infer import completion from an existing directory. A crash
        # can leave a partial generation, or a still-running isolated child.
        ctx.check()
        attempt = Path(tempfile.mkdtemp(prefix="attempt-", dir=stage))
        data = dict(
            progress, attempt=attempt.name, attempt_id=_identity(attempt, private=True)
        )
        self._attempt(ctx, data)
        proof = self._run(
            ctx,
            data,
            inputs,
            [
                _WORKER,
                self.spec["archive"],
                inputs.archive_keys,
                attempt,
                inputs.operator,
                self.spec["archive_sha256"],
            ],
            attempt,
            read_only=False,
        )
        with (
            _directory(attempt, data["attempt_id"]) as fd,
            _generation_locks(fd, "database", staging=True) as locks,
        ):
            data["markers"] = _staging_members(fd, locks, has_database=True)
            (tree, _), generation = _pinned_snapshot(ctx, attempt / "database")
            _require(
                tree["database"][0] == data["parent"][0], "restore crossed filesystem"
            )
            os.fsync(fd)
        with _directory(stage, data["stage_id"]) as fd:
            os.fsync(fd)
        self._check(ctx, data, inputs)
        self._absent()
        return self._step(
            ctx,
            dict(
                data, proof=proof, tree=tree, bytes=tree["bytes"], files=tree["files"]
            ),
            inputs,
            generation=generation,
        )

    def _cold(self, ctx, data, inputs, database):
        self._unused_ownership()
        attempt = self._attempt(ctx, data)
        with (
            _directory(attempt, data["attempt_id"]) as fd,
            _generation_locks(fd, "database", staging=True) as locks,
        ):
            _require(
                _staging_members(fd, locks, has_database=database != self.target)
                == data["markers"],
                "restore staging changed",
            )
        _require(
            data["tree"] == _snapshot(ctx, database)[0], "restore candidate changed"
        )
        proof = self._run(
            ctx,
            data,
            inputs,
            [Path(__file__).resolve(), database, inputs.operator],
            attempt,
            read_only=True,
        )
        _require(data["proof"] == proof, "cold restore proof changed")
        (tree, leases), generation = _pinned_snapshot(ctx, database)
        _require(data["tree"] == tree, "cold restore data changed")
        self._check(ctx, data, inputs)
        return dict(
            proof, tree_sha256=tree["tree_sha256"], leases_sha256=leases
        ), generation

    def verify(self, ctx, progress):
        self._absent()
        inputs = self._authority(ctx)
        self._check(ctx, progress, inputs)
        database = self._attempt(ctx, progress) / "database"
        evidence, generation = self._cold(ctx, progress, inputs, database)
        self._absent()
        return self._step(
            ctx,
            dict(progress, verified=True),
            inputs,
            evidence=evidence,
            generation=generation,
        )

    def publish(self, ctx, progress):
        _require(progress.get("verified") is True, "restore verification required")
        inputs = self._authority(ctx)
        self._check(ctx, progress, inputs)
        attempt = self._attempt(ctx, progress)
        database = attempt / "database"
        # Publication may have succeeded before either directory sync or
        # progress commit. A matching name alone cannot authorize adoption.
        installed = not path_absent(self.target)
        _require(
            installed == path_absent(database) and (not installed or ctx.dispatched()),
            "conflicting restore destination",
        )
        current = self.target if installed else database
        evidence, _ = self._cold(ctx, progress, inputs, current)
        with (
            _directory(self.parent, progress["parent"]) as parent_fd,
            _directory(attempt, progress["attempt_id"]) as attempt_fd,
            _generation_locks(attempt_fd, "database", staging=True) as locks,
            _generation_locks(parent_fd, self.target.name) as target_locks,
        ):
            _require(
                _staging_members(attempt_fd, locks, has_database=not installed)
                == progress["markers"],
                "managed staging locks changed",
            )
            # The SDK released its read leases at close. Recheck the exact
            # authenticated cut under exclusive source and target leases.
            # Bind the same file metadata across the intent sync without
            # rereading the contents of a large verified tree.
            snapshot, candidate = _pinned_snapshot(
                ctx, current, expected=progress["tree"]
            )
            _require(
                snapshot == (progress["tree"], evidence["leases_sha256"]),
                "restore candidate replaced",
            )
            self._attempt(ctx, progress)
            self._check(ctx, progress, inputs)
            self._unused_ownership()
            if not installed:
                self._absent()
                ctx.before_dispatch()
                _require(
                    candidate.matches(database)
                    and _staging_members(attempt_fd, locks, has_database=True)
                    == progress["markers"],
                    "restore generation changed",
                )
                self._attempt(ctx, progress)
                self._check(ctx, progress, inputs)
                self._absent()
                # The exclusive generation and destination checks can block.
                # Stop before the rename, then complete both syncs together.
                ctx.check()
                _publish_new_checkpoint(
                    parent_fd, database.relative_to(self.parent), self.target.name
                )
            os.fsync(parent_fd)
            os.fsync(attempt_fd)
            self._check(ctx, progress, inputs)
            _require(path_absent(database), "restore publication changed")
            snapshot, generation = _pinned_snapshot(
                ctx, self.target, expected=progress["tree"]
            )
            _require(
                snapshot == (progress["tree"], evidence["leases_sha256"]),
                "restore publication changed",
            )
        return self._step(
            ctx,
            dict(progress, published=True, leases_sha256=evidence["leases_sha256"]),
            inputs,
            evidence=dict(evidence, published=True),
            generation=generation,
            locks=target_locks,
        )

    def has_unclaimed_stage(self, ctx, state, identity):
        # A crash between mkdtemp and the prepare receipt leaves no authority
        # to adopt or remove that name. Flag it for a separate inventory.
        prefix = f".antfly-restore-{ctx.operation_id}-"
        with _directory(self.parent, identity) as fd, os.scandir(fd) as entries:
            for index, entry in enumerate(entries):
                if index % 64 == 0:
                    ctx.check()
                if entry.name.startswith(prefix) and entry.name != state.get("stage"):
                    return True
        return False

    def _release(self, ctx, data):
        """Never unlink an unknown file, partial generation or canceled copy."""
        self._check(ctx, data)
        if "stage" not in data:
            return False
        stage = self.parent / data["stage"]
        with _directory(self.parent, data["parent"]) as parent_fd:
            if not path_absent(stage):
                self._stage(ctx, data)
                with _directory(stage, data["stage_id"]) as stage_fd:
                    if "attempt" in data and not path_absent(stage / data["attempt"]):
                        attempt = self._attempt(ctx, data)
                        with _directory(attempt, data["attempt_id"]) as attempt_fd:
                            if data.get("published"):
                                _release_markers(ctx, attempt_fd, data["markers"])
                            with os.scandir(attempt_fd) as children:
                                if next(children, None) is None:
                                    ctx.check()
                                    os.rmdir(attempt.name, dir_fd=stage_fd)
                        os.fsync(stage_fd)
                    with os.scandir(stage_fd) as children:
                        if next(children, None) is not None:
                            return True
                self._stage(ctx, data)
                ctx.check()
                os.rmdir(stage.name, dir_fd=parent_fd)
            os.fsync(parent_fd)
        return False

    def retire(self, ctx, progress):
        self._check(ctx, progress)
        _require(progress.get("published") is True, "restore publication required")
        with (
            _directory(self.parent, progress["parent"]) as fd,
            _generation_locks(fd, self.target.name) as locks,
        ):
            snapshot, generation = _pinned_snapshot(
                ctx, self.target, expected=progress["tree"]
            )
            _require(
                (progress["tree"], progress["leases_sha256"]) == snapshot,
                "published restore changed",
            )
            self._unused_ownership()
            retained = self._release(ctx, progress)
        return self._cleanup_receipt(
            ctx, progress, retained, installed=(generation, locks)
        )

    def cancel(self, ctx, progress):
        ctx.check()
        _require(not progress.get("published"), "restore already published")
        retained = False
        if progress:
            # Another operation may now own the target name. Cancellation
            # never opens it or removes anything below it.
            retained = self._release(ctx, progress)
        return self._cleanup_receipt(ctx, progress, retained)

    @staticmethod
    def _cleanup_evidence(progress, retained, *, published):
        evidence = dict(
            published=published, private_staging_retained=retained, source_retired=False
        )
        if published:
            evidence["tree_sha256"] = progress["tree"]["tree_sha256"]
        return evidence

    def check_cleanup(self, ctx, progress, receipt):
        """Reconcile the claimed name, which the unclaimed scan excludes."""
        if progress:
            self._check(ctx, progress)
        retained = "stage" in progress and not path_absent(
            self.parent / progress["stage"]
        )
        if retained:
            # A replacement under the same name is never ours to adopt.
            self._stage(ctx, progress)
        _require(
            receipt
            == self._cleanup_evidence(
                progress, retained, published=progress.get("published") is True
            ),
            "restore cleanup receipt changed",
        )
        ctx.check()

    def _cleanup_receipt(self, ctx, progress, retained, *, installed=None):
        evidence = self._cleanup_evidence(
            progress, retained, published=installed is not None
        )
        if not progress or self.defer_stage_inventory:
            ctx.check()
            return Step(progress, evidence=evidence)

        def staging():
            unclaimed = self.has_unclaimed_stage(ctx, progress, progress["parent"])
            self.check_cleanup(ctx, progress, evidence)
            return unclaimed

        unclaimed = staging()

        def check_receipt():
            _require(staging() == unclaimed, "unclaimed restore staging changed")
            if installed is not None:
                self._check_installed(ctx, progress, *installed)

        return Step(
            progress,
            evidence=dict(evidence, unclaimed_staging_present=unclaimed),
            check_receipt=check_receipt,
        )


if __name__ == "__main__":
    with operation_control.worker_turn(sys.argv[3:]) as budget:
        report = operation_control.encode_report(
            _cold_read(Path(sys.argv[1]), sys.argv[2]),
            limit=min(16 << 20, budget.memory_bytes // 32),
        )
    print(report)
