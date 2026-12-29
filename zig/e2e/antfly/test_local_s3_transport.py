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

import json
import os
import select
import subprocess
from contextlib import ExitStack
from pathlib import Path

import pytest

from local_s3 import loopback_bucket
from test_backup_restore import test_bundle_restore_to_s3 as _restore_bundle


@pytest.mark.e2e_resource("antfly_process")
def test_local_strict_s3_transport(tmp_path, monkeypatch, record_property):
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery import loopback_s3

    proxy = os.environ.get("ANTFLY_S3_TEST_TLS_PROXY")
    if not proxy:
        pytest.skip("requires ANTFLY_S3_TEST_TLS_PROXY")
    identity = tmp_path / "identity"
    subprocess.run(
        [proxy, "--generate-test-identity", identity], check=True, timeout=30
    )
    with loopback_bucket(tmp_path, monkeypatch) as control, ExitStack() as stack:
        monkeypatch.setenv("ANTFLY_S3_TLS_CA_FILE", str(identity / "ca.pem"))
        monkeypatch.setenv("ANTFLY_S3_TLS_KEY_EXCHANGE", "require_mlkem1024_mldsa87")

        def spawn(args, log):
            output = stack.enter_context(log.open("w"))
            process = stack.enter_context(
                subprocess.Popen(
                    args,
                    stderr=output,
                    stdout=subprocess.PIPE,
                    text=True,
                )
            )
            stack.callback(process.terminate)
            return process

        controls = {
            "AWS_ENDPOINT_URL": ("strict", [], ""),
            "ANTFLY_S3_CLASSICAL_TLS_TEST_ENDPOINT": ("classical", ["--classical"], ""),
            "ANTFLY_S3_MLKEM768_TEST_ENDPOINT": ("mlkem768", ["--mlkem768"], ""),
            "ANTFLY_S3_CLASSICAL_AUTH_TEST_ENDPOINT": (
                "classical-auth",
                [],
                "classical-",
            ),
        }
        for name, (profile, extra, prefix) in controls.items():
            process = spawn(
                [
                    proxy,
                    "--s3",
                    "--upstream",
                    control,
                    "--cert",
                    identity / f"{prefix}cert.pem",
                    "--key",
                    identity / f"{prefix}key.pem",
                    *extra,
                ],
                tmp_path / profile,
            )
            assert select.select([process.stdout], [], [], 30)[0], (
                "TLS proxy startup timed out"
            )
            endpoint = process.stdout.readline().strip()
            assert (
                endpoint.startswith("https://localhost:")
                and endpoint.removeprefix("https://localhost:").isdigit()
            )
            monkeypatch.setenv(name, endpoint)
        _restore_bundle(tmp_path, monkeypatch, "afe", "portable", False)

    # Close the proxies before reading their complete traces, including retries.
    traces = {
        profile: loopback_s3.events((tmp_path / profile).read_text())
        for profile, _, _ in controls.values()
    }
    loopback_s3.verify(traces)
    record_property("loopback_s3_tls", json.dumps(traces, sort_keys=True))
