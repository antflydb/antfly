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

"""Exercise the full archive recovery test against disposable loopback MinIO."""

import os

import pytest

from local_s3 import loopback_bucket
from local_storage_tls import storage_tls
from test_backup_restore import test_bundle_restore_to_s3 as _restore_bundle


@pytest.mark.e2e_resource("antfly_process")
def test_local_strict_s3_transport(tmp_path, monkeypatch, record_property):
    proxy = os.environ.get("ANTFLY_S3_TEST_TLS_PROXY")
    if not proxy:
        pytest.skip("requires ANTFLY_S3_TEST_TLS_PROXY")
    with loopback_bucket(tmp_path, monkeypatch) as control:
        # The bucket fixture clears inherited S3 configuration.
        monkeypatch.setenv("ANTFLY_S3_TEST_TLS_PROXY", proxy)
        with storage_tls(
            tmp_path, monkeypatch, record_property, "s3", control
        ) as endpoints:
            monkeypatch.setenv("AWS_ENDPOINT_URL", endpoints["strict"])
            monkeypatch.setenv(
                "ANTFLY_S3_CLASSICAL_TLS_TEST_ENDPOINT", endpoints["classical"]
            )
            monkeypatch.setenv(
                "ANTFLY_S3_MLKEM768_TEST_ENDPOINT", endpoints["mlkem768"]
            )
            monkeypatch.setenv(
                "ANTFLY_S3_CLASSICAL_AUTH_TEST_ENDPOINT", endpoints["classical-auth"]
            )
            _restore_bundle(tmp_path, monkeypatch, "afe", "portable", False)
