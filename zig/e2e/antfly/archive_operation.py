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

"""Use the same detached ciphertext handoff for every migration backend."""

import json
import secrets
import subprocess
import sys
from pathlib import Path

from encryption_qualification import ARCHIVE_OPERATION
from recovery_files import file_sha256
from replica_operation import SCRIPTS, _WORKER


def handoff_archive(binary, archive, current, destination, successor, evidence):
    """Lose the native write response, then reconcile the original output."""
    operation = ARCHIVE_OPERATION[evidence.mode]
    operation_id = secrets.token_hex(16)
    destination.parent.mkdir(mode=0o700)
    destination = destination.resolve()
    state = archive.parent.resolve() / ("archive-controller-" + operation_id)
    state.mkdir(mode=0o700)
    secret = state / "control"
    secret.touch(mode=0o600)
    secret.write_bytes(secrets.token_bytes(32))
    spec = dict(
        scope="portable_archive",
        archive_size=archive.stat().st_size,
        destination=str(destination),
    )
    for name, path in (
        ("archive", archive),
        ("antfly", Path(binary)),
        ("archive_keyring", current),
        ("successor_keyring", successor),
    ):
        spec[name] = str(path.resolve(strict=True))
        spec[name + "_sha256"] = file_sha256(path).hex()
    plan = dict(
        version=1,
        operation_id=operation_id,
        backend="local",
        operation=operation,
        limits=dict(max_bytes=2**30, memory_bytes=128 << 20, max_rows=1, concurrency=1),
        spec=spec,
    )
    path = state / "plan.json"
    path.write_text(json.dumps(plan))
    command = [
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
        secret,
        "--timeout-seconds",
        "120",
    ]

    def invoke(*args, lost=False):
        result = subprocess.run([*command, *args], capture_output=True, timeout=135)
        if lost and result.returncode == 75:
            return
        assert result.stdout, ("archive controller", result.returncode)
        report = json.loads(result.stdout)
        assert result.returncode == 0 and not lost, (
            report.get("phase"),
            report.get("error"),
            report.get("failure"),
        )
        return report

    invoke("advance", "--max-turns", "6", "--fixture-lose-stage", lost=True)
    pending = invoke("status")
    assert pending["phase"] == "execute" and pending["claimed"]
    assert not destination.exists()
    (staged,) = destination.parent.iterdir()
    assert staged.name.startswith(".antfly-") and staged.is_file()
    identity, checksum = staged.stat().st_ino, file_sha256(staged).hex()
    done = invoke(
        "advance", "--max-turns", "6", "--if-match", pending["checkpoint_sha256"]
    )
    assert done["phase"] == "complete" and done == invoke("status")
    proof = done["evidence"]["verify"]
    assert proof["data_key_rotated"] == (operation == "rotate")
    assert proof["source"]["logical"] == proof["destination"]["logical"]
    assert (
        proof["source"]["sha256"]
        == spec["archive_sha256"]
        == file_sha256(archive).hex()
    )
    assert spec["archive_keyring_sha256"] == file_sha256(current).hex()
    assert proof["destination"]["sha256"] == checksum == file_sha256(destination).hex()
    assert destination.stat().st_ino == identity and not staged.exists()
    receipt = done["evidence"]["retire"]
    assert receipt["successor_only"] and receipt["source_retained"]
    assert not receipt["key_retirement_authorized"]
    evidence.record(
        "archive_handoff",
        operation=operation,
        data_key_rotated=proof["data_key_rotated"],
        source_sha256=proof["source"]["sha256"],
        destination_sha256=proof["destination"]["sha256"],
        successor_only=receipt["successor_only"],
        source_retained=receipt["source_retained"],
        key_retirement_authorized=receipt["key_retirement_authorized"],
    )
