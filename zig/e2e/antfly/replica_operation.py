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

"""Drive the replicated lifecycle through the same real CLI used by operators."""

import json
import os
import secrets
import socket
import subprocess
import sys
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest

import test_backup_restore as backup
from recovery_files import file_sha256

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(SCRIPTS))
    from recovery.operation_replica import replica_destination, serve_replica_observer


# Preserve the command's public JSON contract. Only the fixture receives
# source locations, without request values, local paths, or exception text.
_WORKER = """
import json, sys, traceback
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import encryption_operation
from recovery.operations import Cursor, OperationFailed

# Fault injection stays in this one worker. The signed intent and all
# native files must outlive the process that received the staging reply.
if sys.argv[-2] == "--fixture-restore-dispatch":
    import socket
    from recovery.operations import Context
    gate = socket.socket(fileno=int(sys.argv.pop()))
    sys.argv.pop()
    before_dispatch = Context.before_dispatch
    def dispatch(ctx, **limits):
        # This worker only runs the restore controller. Its publication
        # hook executes after scratch setup and journals the exact request.
        before_dispatch(ctx, **limits)
        if ctx.phase == "publish":
            with gate:
                gate.settimeout(10)
                gate.sendall(b"R")
                if gate.recv(1) != b"H":
                    raise RuntimeError("restore fixture unavailable")
            # The pause consumes time within the original quorum sample.
            ctx.check()
    Context.before_dispatch = dispatch
if sys.argv[-1] == "--fixture-lose-stage":
    sys.argv.pop()
    write = Cursor.save
    def save(cursor, **fields):
        if fields.get("phase") == "verify":
            sys.exit(75)
        return write(cursor, **fields)
    Cursor.save = save
try:
    report = encryption_operation.run(sys.argv[2:])
except Exception as exc:
    # Include failures before a durable claim too. Never serialize exception
    # messages, arguments, locals, request bodies, or full paths.
    report = exc.report if isinstance(exc, OperationFailed) else {}
    failure = []
    cause = exc
    for _ in range(4):
        where = [[Path(f.filename).name, f.lineno] for f in traceback.extract_tb(cause.__traceback__)]
        failure.append([type(cause).__name__, where])
        cause = cause.__cause__ or cause.__context__
        if cause is None:
            break
    print(json.dumps(dict(report, failure=failure)))
    sys.exit(1)
print(json.dumps(report))
"""


def _run_controller(command, env, before_submit):
    """Inject the voter pause after live admission, at the real CLI dispatch."""
    options = dict(env=env, capture_output=True, timeout=135)
    if before_submit is None:
        return subprocess.run(command, **options)

    # Only the parent owns the processes. The child can request a pause
    # through this private one-shot socket, never choose a process or PID.
    parent, worker = socket.socketpair()

    def run():
        with worker:
            fd = worker.fileno()
            return subprocess.run(
                [*command, "--fixture-restore-dispatch", str(fd)],
                pass_fds=(fd,),
                **options,
            )

    with parent, worker, ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(run)
        parent.settimeout(options["timeout"])
        try:
            request = parent.recv(1)
            # Read-only scans and unavailable observations never dispatch.
            if request:
                assert request == b"R"
                before_submit()
                parent.sendall(b"H")
        finally:
            # Even if signalling the voters failed, let the worker abort.
            parent.close()
        return result.result()


class StagedOperation:
    """One protected private repository, one controller and one server job."""

    def __init__(
        self,
        *,
        backend,
        controller,
        binary,
        source,
        recovery,
        archive_sha256,
        repository,
        backup_id,
        table,
        connection,
        shards,
        destination,
    ):
        operation_id = secrets.token_hex(16)
        repository = repository.resolve(strict=True) / operation_id
        home = controller / ("restore-controller-" + operation_id)
        home.mkdir(mode=0o700)
        state, observer = home / "state", home / "observer"
        for path in (state, observer, repository):
            path.mkdir(mode=0o700)
        # Keep the journal, signing keys and live observer together, off
        # the data mount. The archive and all staging stay on that mount.
        assert controller.is_mount()
        assert repository.stat().st_dev == source.stat().st_dev != state.stat().st_dev
        assert state.stat().st_dev == controller.stat().st_dev
        controller_secret, observer_secret = (
            home / "controller.key",
            home / "observer.key",
        )
        for key in (controller_secret, observer_secret):
            with os.fdopen(
                os.open(key, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
            ) as file:
                file.write(secrets.token_bytes(32))
        self.plan = dict(
            version=1,
            operation="migrate",
            operation_id=operation_id,
            backend=backend,
            limits=dict(
                max_bytes=2**30, memory_bytes=128 << 20, max_rows=32, concurrency=1
            ),
            spec=dict(
                archive=str(source),
                archive_keyring=str(Path(recovery).resolve(strict=True)),
                archive_size=source.stat().st_size,
                archive_sha256=archive_sha256,
                antfly=str(Path(binary).resolve(strict=True)),
                table=table,
                connection=connection,
                repository=str(repository),
                backup_id=backup_id,
                shards=shards,
                destination=destination,
                observer_dir=str(observer),
                observer_secret=str(observer_secret),
                observer_sha256=file_sha256(observer_secret).hex(),
            ),
        )
        path = home / "plan.json"
        path.write_text(json.dumps(self.plan))
        self.command = [
            sys.executable,
            "-B",
            "-c",
            _WORKER,
            SCRIPTS,
            "--state-dir",
            state,
            "--plan",
            path,
            "--controller-secret-file",
            controller_secret,
            "--timeout-seconds",
            "120",
        ]
        self.previous = None
        self.observer_failure = None

    def observation_error(self, exc):
        where = [
            (Path(frame.filename).name, frame.lineno)
            for frame in traceback.extract_tb(exc.__traceback__)
        ]
        self.observer_failure = (type(exc).__name__, where)

    def observer(self):
        raise NotImplementedError

    def _turn(self, action="advance", *, lose_stage=False, before_submit=None):
        args = (
            ["--if-match", self.previous["checkpoint_sha256"]] if self.previous else []
        )
        env = dict(
            os.environ,
            ANTFLY_USERNAME="admin",
            ANTFLY_PASSWORD=backup.AUTH_BOOTSTRAP_PASSWORD,
        )
        env.pop("ANTFLY_TOKEN", None)
        if lose_stage:
            assert action == "advance" and self.previous["phase"] == "execute"
            args.append("--fixture-lose-stage")
        result = _run_controller([*self.command, action, *args], env, before_submit)
        if lose_stage and result.returncode == 75:
            assert not result.stdout
            self.previous = None
            interrupted = self._turn("status")
            assert interrupted["phase"] == "execute" and interrupted["claimed"]
            assert not interrupted["error"]
            return interrupted
        assert result.stdout, ("replica controller failed", action, result.returncode)
        report = json.loads(result.stdout)
        if result.returncode and not report.get("claimed"):
            raise AssertionError(
                ("unclaimed operation turn", action, report.get("failure"))
            )
        assert report.get("plan", {}).get(
            "plan_sha256"
        ) == backup.canonical_json_sha256(self.plan), (action, report.get("error"))
        self.previous = report
        if result.returncode:
            assert action == "advance" and report["claimed"], (
                action,
                report.get("error"),
            )
            return None
        return report

    def _advance(self, expected, timeout, *, lose_stage=False, before_submit=None):
        self.observer_failure = None
        with self.observer():

            def reached():
                result = self._turn(lose_stage=lose_stage, before_submit=before_submit)
                return result if result and expected(result) else None

            result = backup.wait_until(reached, timeout_s=timeout, interval_s=0.2)
        assert result, (
            self.plan["backend"],
            self.observer_failure,
            self.previous["phase"],
            self.previous["error"],
            self.previous.get("failure"),
        )
        return result

    def _staged_files(self):
        spec = self.plan["spec"]
        repository = Path(spec["repository"])
        files = {}
        for member in repository.rglob("*"):
            assert not member.is_symlink()
            if member.is_dir():
                continue
            assert member.is_file()
            info = member.stat()
            files[str(member.relative_to(repository))] = (
                info.st_dev,
                info.st_ino,
                info.st_size,
                file_sha256(member).hex(),
            )
        manifest = spec["backup_id"] + "-metadata.json"
        assert len(files) == spec["shards"] + 2
        assert files[manifest + ".publish.lock"][2] == 0
        return files, files[manifest][-1]

    def prepare(self):
        assert self._turn("plan")["phase"] == "plan"
        self._advance(lambda r: r["phase"] == "execute", 120)
        self._advance(
            lambda r: r["phase"] == "execute" and r["claimed"], 120, lose_stage=True
        )
        before, manifest = self._staged_files()
        # The replacement must reconcile exactly that private generation.
        # An equivalent second copy is still a publication or ownership bug.
        staged = self._advance(lambda r: r["phase"] == "verify", 120)
        assert self._staged_files() == (before, manifest)
        assert staged["progress"]["files"] == self.plan["spec"]["shards"] + 2
        assert self._turn("pause")["paused"]
        assert self._turn("status")["paused"]
        assert not self._turn("resume")["paused"]
        verified = self._advance(lambda r: r["phase"] == "publish", 90)
        self.verified = verified["evidence"]["verify"]
        assert self.verified["table_manifest_sha256"] == manifest
        assert self.verified["archive_sha256"] == self.plan["spec"]["archive_sha256"]

    def submit(self, *, before_submit=None):
        admitted = self._advance(
            lambda r: "job_id" in r["progress"], 35, before_submit=before_submit
        )
        self.job_id = admitted["progress"]["job_id"]
        return dict(job_id=self.job_id)

    def complete_publication(self):
        result = self._advance(lambda r: r["phase"] == "retire", 120)
        self.publication = result["evidence"]["publish"]
        assert (
            self.publication["job_id"] == self.job_id
            and self.publication["requires_cold_rejoin"]
            and result["wait_for"] == "cold_rejoin"
        )
        assert (
            self.publication["table_manifest_sha256"]
            == self.verified["table_manifest_sha256"]
        )
        assert not result["finished"]
        return self.publication

    def confirm_restart(self):
        result = self._advance(lambda r: r["phase"] == "complete", 120)
        evidence = result["evidence"]["retire"]
        assert evidence["job_id"] == self.job_id and evidence["cold_recovery"]
        assert evidence["placement_sha256"] == self.publication["placement_sha256"]
        assert not evidence["source_retired"] and self._turn("status") == result
        return evidence


class ReplicaOperation(StagedOperation):
    """One staged restore, one metadata job, then a separate cold recovery."""

    def __init__(
        self,
        target,
        session,
        cli,
        restore,
        recovery,
        archive_sha256,
        table,
        *,
        quepaxa_samples,
        controller,
    ):
        self.target, self.session = target, session
        self.quepaxa_samples = quepaxa_samples
        # The surrounding fixture uses a closure for other CLI calls. The
        # controller must start a fresh process from the pinned executable.
        assert (
            callable(cli)
            and restore[0] == "restore"
            and restore[restore.index("--table") + 1] == table
        )
        source = Path(restore[restore.index("--input") + 1]).resolve(strict=True)
        location = urlsplit(restore[restore.index("--location") + 1])
        assert location.scheme == "file" and not location.netloc
        super().__init__(
            backend=target.backend,
            controller=controller,
            binary=target.cli_binary,
            source=source,
            recovery=recovery,
            archive_sha256=archive_sha256,
            repository=Path(unquote(location.path)),
            backup_id=f"{target.backend}-encrypted-portable",
            table=table,
            connection=restore[restore.index("--connection") + 1],
            shards=3,
            destination=replica_destination(target),
        )

    def observer(self):
        return serve_replica_observer(
            self.target,
            self.session,
            self.plan,
            quepaxa_samples=self.quepaxa_samples,
            observation_error=self.observation_error,
        )
