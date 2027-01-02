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

"""Exercise and replay database recovery on a local filesystem or mounted voters."""

import tempfile
from pathlib import Path

from .authority import digest_pinned, pin_file
from .drill_report import run_time
from .generations import current_generations, scratch_identity
from .key_dependency import valid_nonempty_pin
from .local_fleet import verify_fleet
from .local_receipts import drill_identities


def verify(case, receipt):
    """Validate one indexed test result without accessing the original volumes."""
    try:
        if not isinstance(receipt, dict) or not valid_nonempty_pin(
            receipt.get("binary_sha256")
        ):
            raise ValueError("missing local candidate digest")
        if case == "lite":
            from . import local_lite

            if (
                receipt.keys() != {"audit", "binary_sha256", "lite"}
                or receipt["audit"] != "local-lite-recovery"
            ):
                raise ValueError("unexpected local Lite result")
            local_lite.verify(receipt["lite"])
        elif case in ("catalog", "data", "volumes"):
            verify_fleet(receipt, case)
        else:
            raise ValueError("unknown local storage scenario")
    except (AttributeError, IndexError, KeyError, TypeError, OverflowError) as exc:
        raise ValueError("malformed local recovery evidence") from exc


def verify_set(receipts, binary_sha256):
    """Each workload starts its own fleet. Never credit the same fleet twice."""
    if (
        not receipts
        or not isinstance(receipts, dict)
        or not valid_nonempty_pin(binary_sha256)
    ):
        raise ValueError("missing local storage candidate or observations")
    for case, receipt in receipts.items():
        verify(case, receipt)
        if receipt["binary_sha256"] != binary_sha256:
            raise ValueError("local storage candidate changed")
    reconcile(receipts.values(), set())


def verify_run(report, cases, binary_sha256):
    """Check the same local run on collection and offline release replay."""
    receipts = {
        cases[name]: row for name, row in report["local_storage_recovery"].items()
    }
    verify_set(receipts, binary_sha256)
    start = run_time(report.get("started_at"))
    finish = run_time(report.get("finished_at"))
    # Run timestamps preserve microseconds. The cold restore includes
    # the verified rekey, so its elapsed time bounds both observations.
    if finish < start or (
        "lite" in receipts
        and receipts["lite"]["lite"]["rekey_to_verified_restore_seconds"]
        > (finish - start).total_seconds()
    ):
        raise ValueError("local recovery timing outside run interval")


def reconcile(receipts, seen):
    """Reject a voter or checkpoint credited to more than one scenario."""
    for receipt in receipts:
        for identity in drill_identities(receipt):
            if identity in seen:
                raise ValueError("reused local recovery " + identity[0])
            seen.add(identity)


def _run_fleet(case, binary, workspace, storage):
    from .local_voters import CatalogDrill
    from .local_data import DataDrill

    drill = (CatalogDrill if case == "catalog" else DataDrill)(
        binary, workspace, storage
    )
    with drill.api:
        report = drill.exercise()
        if case == "volumes":
            report = drill.replace_volumes(report)
        storage.check()
        return report


def exercise(case, binary: Path, workspace: Path):
    """Return public observations only after workers, mounts and keys are gone."""
    if case not in ("lite", "catalog", "data", "volumes"):
        raise ValueError("unknown local storage scenario")
    binary = Path(binary).resolve(strict=True)
    pins = pin_file(binary)
    sha = digest_pinned(pins)
    parent = Path(workspace).resolve(strict=True)
    _, identity = scratch_identity(parent, private=True)
    with tempfile.TemporaryDirectory(dir=parent, prefix="local-recovery-") as directory:
        work = Path(directory)
        if case == "lite":
            from . import local_lite

            report = dict(
                audit="local-lite-recovery",
                binary_sha256=sha,
                lite=local_lite.exercise(binary, work),
            )
        else:
            from .local_voters import NODES, DATA, LocalRoots

            if case == "volumes":
                from .local_volumes import VoterVolumes

                with VoterVolumes(work, (*NODES, *DATA)) as volumes:
                    report = _run_fleet(case, binary, work, volumes)
            else:
                voters = NODES if case == "catalog" else (*NODES, *DATA)
                with LocalRoots(work, voters) as storage:
                    report = _run_fleet(case, binary, work, storage)
    if not current_generations(pins) or not identity.matches(parent):
        raise ValueError("local storage fixture changed")
    verify_set({case: report}, sha)
    return report
