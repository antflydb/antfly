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

"""Bounded report collection with isolated local Python workers."""

import json
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from recovery import drills, native
from recovery.evidence import RecoveryDeadlineExceeded


def _worker(source):
    return [sys.executable, "-IB", "-c", "import sys, os, time\n" + source]


def _probe(source, *, budget=4 << 20, seconds=5):
    return native.run_command(
        _worker(source),
        deadline=time.monotonic() + seconds,
        memory_bytes=budget,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


@pytest.mark.parametrize("stdout,stderr", [(0, 131073), (131073, 0), (65536, 65537)])
def test_probe_bounds_both_streams_as_one_report(stdout, stderr):
    source = (
        f"sys.stderr.buffer.write(b's' * {stderr})\n"
        f"sys.stdout.buffer.write(b'o' * {stdout})"
    )
    with pytest.raises(ValueError, match="native report exceeds memory budget"):
        _probe(source)


def test_probe_drains_private_diagnostics_and_obeys_deadline():
    source = """
sys.stderr.buffer.write(b's' * 65536)
sys.stderr.flush()
sys.stdout.buffer.write(b'o' * 65536)
sys.exit(1)
"""
    report = _probe(source)
    assert report.returncode == 1
    assert report.stdout == b"o" * 65536 and report.stderr == b"s" * 65536
    with pytest.raises(TimeoutError):
        _probe("sys.stdout.close(); time.sleep(5)", seconds=0.2)


def test_probe_does_not_confuse_foreign_output_with_a_key_rejection():
    source = (
        'print("antfly storage: key (error.Unavailable)", file=sys.stderr)\nsys.exit(1)'
    )
    denied = _probe(source)
    assert denied.returncode == 1
    drills.verify_denial_diagnostic(
        denied.stdout, denied.stderr, "storage", "Unavailable"
    )
    other = _probe('print("unexpected")\n' + source)
    with pytest.raises(drills.VerificationError, match="expected recovery rejection"):
        drills.verify_denial_diagnostic(
            other.stdout, other.stderr, "storage", "Unavailable"
        )


def test_report_drains_stdout_while_sending_a_large_request(tmp_path):
    request = b"a" * (512 << 10)
    source = """
sys.stdout.buffer.write(b" " * (512 << 10))
sys.stdout.buffer.flush()
payload = sys.stdin.buffer.read()
print(len(payload))
"""
    assert native.native_report(
        _worker(source), 5, request=request, scratch=tmp_path, memory_bytes=32 << 20
    ) == len(request)
    assert not list(tmp_path.iterdir())


def test_exact_native_report_limit_and_predecode_rejection(monkeypatch):
    limit = 128 << 10
    source = f'sys.stdout.write("{{}}".ljust({limit}))'
    budget = limit * 32
    assert native.native_report(_worker(source), 5, memory_bytes=budget) == {}
    with monkeypatch.context() as patch:
        patch.setattr(
            json, "loads", lambda *a, **kw: pytest.fail("oversized JSON decoded")
        )
        # The extra byte must abort collection even if the worker keeps its
        # output pipe open and never consumes the controller's request.
        over = source + '\nsys.stdout.write(" ")\nsys.stdout.flush()\ntime.sleep(30)'
        with pytest.raises(ValueError, match="exceeds memory budget"):
            native.native_report(
                _worker(over), 5, memory_bytes=budget, request=b"x" * (512 << 10)
            )


@pytest.mark.parametrize("closed", [False, True])
def test_expired_worker_is_reaped_with_the_expected_deadline_error(closed):
    command = _worker(("os.close(1)\n" if closed else "") + "time.sleep(30)")
    with pytest.raises(subprocess.TimeoutExpired):
        native.native_report(command, 0.1, memory_bytes=4 << 20)
    with pytest.raises(TimeoutError, match="native command expired"):
        native.native_report(
            command, 30, deadline=time.monotonic() + 0.1, memory_bytes=4 << 20
        )


def test_dispatch_cannot_reset_remaining_controller_deadline(monkeypatch):
    clock = [10.0]
    bounded = native._bounded_report

    def delayed(command, **options):
        assert options["timeout"] == 2
        clock[0] = 12.0
        return bounded(command, **options)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(native, "_bounded_report", delayed)
    monkeypatch.setattr(
        subprocess, "Popen", lambda *a, **kw: pytest.fail("late command dispatched")
    )
    with pytest.raises(TimeoutError, match="native command expired"):
        native.native_report(["probe"], 30, deadline=12, memory_bytes=4 << 20)


def test_overdue_decoded_report_cannot_be_used_as_evidence(monkeypatch):
    clock = [10.0]
    decode = json.loads

    def slow(raw, **kwargs):
        clock[0] = 12.0
        return decode(raw, **kwargs)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        native, "run_command", lambda *a, **kw: SimpleNamespace(stdout=b"{}")
    )
    monkeypatch.setattr(native.json, "loads", slow)
    with pytest.raises(RecoveryDeadlineExceeded):
        native.native_report(["probe"], deadline=12, memory_bytes=4 << 20)


def test_rejected_report_does_not_expose_diagnostics_or_parse_invalid_evidence():
    source = """
os.close(0)
print("sensitive")
print("sensitive", file=sys.stderr)
sys.exit(7)
"""
    with pytest.raises(subprocess.CalledProcessError) as failure:
        native.native_report(
            _worker(source), 5, memory_bytes=4 << 20, request=b"q" * (512 << 10)
        )
    assert failure.value.returncode == 7
    assert failure.value.stdout is None and failure.value.stderr is None
    with pytest.raises(ValueError, match="repeated JSON field"):
        native.native_report(
            _worker("""print('{"a":1,"a":2}')"""), 5, memory_bytes=4 << 20
        )


def test_archive_cli_receipt_limit_preserves_unbounded_drill_diagnostics(tmp_path):
    args = SimpleNamespace(antfly=sys.executable, timeout_seconds=5)
    bounded = drills.recovery_cli(args, tmp_path, report_memory_bytes=4 << 20)
    with pytest.raises(ValueError, match="exceeds memory budget"):
        bounded(*_worker('print("a" * (129 << 10))')[1:])
    rejected = bounded(*_worker('print("private", file=sys.stderr)\nsys.exit(7)')[1:])
    assert rejected.returncode == 7 and rejected.stderr is None
    normal = drills.recovery_cli(args, tmp_path)
    result = normal(*_worker('print("denied", file=sys.stderr)\nsys.exit(7)')[1:])
    assert result.returncode == 7 and result.stderr == b"denied\n"


@pytest.mark.parametrize(
    "body",
    [
        "time.sleep(10)",
        "os.close(1); time.sleep(10)",
        "while True: os.write(1, b'a'); time.sleep(0.001)",
    ],
)
def test_readers_observe_revoked_progress_while_busy_silent_or_draining(body):
    checks = 0

    def revoked():
        nonlocal checks
        checks += 1
        if checks > 1:
            raise InterruptedError("read cancelled")

    with pytest.raises(InterruptedError, match="read cancelled"):
        native.native_report(_worker(body), 4, memory_bytes=4 << 20, read_check=revoked)
    assert checks == 2


def test_authority_rechecked_after_native_completion_before_parsing():
    def stop_at_delivery():
        nonlocal checked
        if checked:
            raise InterruptedError("receipt withdrawn")
        checked = True

    checked = False
    with pytest.raises(InterruptedError, match="receipt withdrawn"):
        native.native_report(
            _worker("print('not JSON')"),
            5,
            memory_bytes=4 << 20,
            read_check=stop_at_delivery,
        )


def test_report_controls_require_a_budget_and_valid_limit():
    with pytest.raises(ValueError, match="require a memory budget"):
        native.native_report([], 2, read_check=lambda: None)
    for limit in (0, False, -1):
        with pytest.raises(ValueError, match="invalid native report limit"):
            native.run_command(
                [],
                deadline=time.monotonic() + 2,
                memory_bytes=4 << 20,
                report_limit=limit,
            )
