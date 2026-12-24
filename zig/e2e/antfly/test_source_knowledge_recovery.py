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

"""Run the source publisher's audience tests on disposable distributed owners."""

import os
import subprocess
from pathlib import Path

import pytest
from test_backup_restore import _replication_backends
from test_backup_restore import (
    three_by_three_backup_cluster as replicated_cluster_fixture,
)

three_by_three_backup_cluster = replicated_cluster_fixture
both_replication_backends = _replication_backends(shared_document_artifacts=True)


pytestmark = pytest.mark.skipif(
    not os.getenv("ANTFLY_SOURCES_TEST_BIN"),
    reason="requires the compiled go/pkg/sources test binary",
)


@pytest.fixture
def run_source_cases(three_by_three_backup_cluster, tmp_path):
    cluster = three_by_three_backup_cluster
    binary = Path(os.environ["ANTFLY_SOURCES_TEST_BIN"]).resolve(strict=True)
    state = tmp_path / "knowledge.json"

    def run(*cases):
        result = subprocess.run(
            [str(binary), "-test.v", "-test.run", "^(" + "|".join(cases) + ")$"],
            env={
                **{
                    k: v
                    for k, v in os.environ.items()
                    if not k.startswith("ANTFLY_SOURCES_")
                },
                "ANTFLY_SOURCES_E2E_URL": cluster.data_api_urls[1],
                "ANTFLY_SOURCES_E2E_GATEWAYS": " ".join(cluster.data_api_urls),
                "ANTFLY_SOURCES_KNOWLEDGE_RESTART_STATE": str(state),
            },
            timeout=210 * len(cases),
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode:
            pytest.fail(result.stdout + result.stderr + cluster.debug_logs())
        for case in cases:
            assert f"--- PASS: {case} (" in result.stdout, result.stdout

    return run


@both_replication_backends
def test_source_knowledge_contribution_acl(run_source_cases):
    run_source_cases("TestNativeSourceKnowledgeContributionACL")


@both_replication_backends
@pytest.mark.parametrize(
    "before,after",
    [
        pytest.param(
            (
                "TestNativeSourceKnowledgePrivateDomains",
                "TestNativeSourceKnowledgeSharedDomains",
            ),
            "TestNativeSourceKnowledgeSharedAfterRestart",
            id="domains",
        ),
        pytest.param(
            ("TestNativeSourceKnowledgeRecipeMigration",),
            "TestNativeSourceKnowledgeAfterRestart",
            id="recipe",
        ),
    ],
)
def test_source_knowledge_survives_cold_majorities(
    three_by_three_backup_cluster, run_source_cases, before, after
):
    cluster = three_by_three_backup_cluster
    run_source_cases(*before)
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    run_source_cases(after)
