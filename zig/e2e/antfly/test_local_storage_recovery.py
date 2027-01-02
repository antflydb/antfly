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

"""Run local storage recovery through the packaged Antfly CLI."""

import json
import os
import tempfile
from pathlib import Path

import pytest
from conftest import DEFAULT_ANTFLY_BIN, REPO_ROOT, resolve_binary_path
from encrypted_volumes import record_volume_evidence, volume_skip_reason

pytestmark = pytest.mark.e2e_resource("antfly_process")
_volume_skip = volume_skip_reason()


@pytest.fixture
def local_recovery(tmp_path, monkeypatch, record_property):
    binary = Path(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    )
    if not binary.is_file():
        pytest.skip(f"Antfly binary not found: {binary}")
    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    from recovery import local_cluster

    def run(case):
        # Keep each operation's private workspace separate from pytest's
        # retained artifacts, including when a recovery step fails.
        with tempfile.TemporaryDirectory(dir=tmp_path) as workspace:
            receipt = local_cluster.exercise(case, binary, Path(workspace))
        record_property("local_storage_recovery", json.dumps(receipt, allow_nan=False))

    return run


def test_local_lite_recovery(local_recovery):
    local_recovery("lite")


def test_local_catalog_rotation(local_recovery):
    local_recovery("catalog")


def test_local_data_rotation(local_recovery):
    local_recovery("data")


@pytest.mark.skipif(_volume_skip is not None, reason=_volume_skip or "")
def test_local_volume_replacement(local_recovery, request):
    local_recovery("volumes")
    record_volume_evidence(request)
