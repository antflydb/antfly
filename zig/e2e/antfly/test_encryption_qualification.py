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

"""Current-writer migration and recovery on each supported storage profile."""

import json
import os
from contextlib import contextmanager

import pytest

from e2e_scheduler import e2e_resource
from encrypted_volumes import encrypted_disk, record_volume_evidence
from encryption_qualification import CASES, qualify


def _marks(backend):
    if backend == "hot_standby":
        return [pytest.mark.ha_standby]
    if backend == "quepaxa":
        return [
            pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            )
        ]
    return []


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend,mode",
    [
        pytest.param(*case, id=name, marks=_marks(case[0]))
        for name, case in CASES.items()
    ],
)
def test_replication_encryption_lifecycle(request, monkeypatch, backend, mode):
    # The operation slot belongs to the controller. Its device and inode
    # must stay fixed even if the data disk reattaches under a new number.
    with (
        encrypted_disk("migration-control", size_gib=1) as (controller, _),
        encrypted_disk("replication-migration", size_gib=8) as (work, offline),
    ):
        assert controller.is_mount() and work.is_mount()
        identity = controller.stat()
        assert identity.st_dev != work.stat().st_dev
        remounted = False

        @contextmanager
        def cold_reopen():
            nonlocal remounted
            assert not remounted and work.is_mount()
            with offline():
                assert not work.is_mount()
                assert controller.is_mount() and os.path.samestat(
                    identity, controller.stat()
                )
                yield
            assert work.is_mount()
            remounted = True

        result = qualify(
            work, cold_reopen, monkeypatch, backend, mode, controller=controller
        )
        assert controller.is_mount() and os.path.samestat(identity, controller.stat())
        assert remounted, "migration did not recover across a volume remount"
    record_volume_evidence(request, migration_remount=True)
    request.node.user_properties.append(
        ("encryption_migration", json.dumps(result, sort_keys=True))
    )
