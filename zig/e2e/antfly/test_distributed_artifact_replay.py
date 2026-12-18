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

"""Artifact replay through distributed metadata and data servers."""

import pytest
from test_artifacts import _assert_manifest_and_reprocess_job, _assert_terminal_pdf
from test_backup_restore import both_replication_backends
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture
pytestmark = pytest.mark.e2e_resource("antfly_process")


@both_replication_backends
def test_distributed_terminal_pdf(three_by_three_backup_cluster, replicated_api):
    _assert_terminal_pdf(
        replicated_api, (), "MissingRoot", three_by_three_backup_cluster
    )


@both_replication_backends
def test_distributed_manifest_and_job(three_by_three_backup_cluster, replicated_api):
    _assert_manifest_and_reprocess_job(replicated_api, three_by_three_backup_cluster)
