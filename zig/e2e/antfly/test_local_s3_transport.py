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
import secrets
import select
import shutil
import subprocess
from contextlib import ExitStack
from pathlib import Path

import pytest
import requests

from helpers import wait_until
from port_reservations import LoopbackPortReservations
from test_backup_restore import test_bundle_restore_to_s3 as _restore_bundle


@pytest.mark.e2e_resource("antfly_process")
def test_local_strict_s3_transport(tmp_path, monkeypatch, record_property):
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery import loopback_s3

    proxy = os.environ.get("ANTFLY_S3_TEST_TLS_PROXY")
    minio = shutil.which("minio")
    aws = shutil.which("aws")
    if not (proxy and minio and aws):
        pytest.skip("requires ANTFLY_S3_TEST_TLS_PROXY, minio and aws")
    identity = tmp_path / "identity"
    subprocess.run(
        [proxy, "--generate-test-identity", identity], check=True, timeout=30
    )
    bucket = "local-recovery"
    with ExitStack() as stack:
        ports = stack.enter_context(LoopbackPortReservations("127.0.0.1"))
        port = ports.reserve()
        control = f"http://127.0.0.1:{port}"
        for name in list(os.environ):
            if name.startswith(("AWS_", "MINIO_", "OBJECTSTORE_")):
                monkeypatch.delenv(name)
        for name, value in {
            "AWS_ACCESS_KEY_ID": "fixture",
            "AWS_SECRET_ACCESS_KEY": secrets.token_hex(24),
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_REGION": "us-east-1",
            "NO_PROXY": "localhost,127.0.0.1",
            "no_proxy": "localhost,127.0.0.1",
            "OBJECTSTORE_S3_INTEGRATION": "1",
            "OBJECTSTORE_S3_TEST_BUCKET": bucket,
            "ANTFLY_S3_TEST_CONTROL_ENDPOINT": control,
            "ANTFLY_S3_TLS_CA_FILE": str(identity / "ca.pem"),
            "ANTFLY_S3_TLS_KEY_EXCHANGE": "require_mlkem1024_mldsa87",
        }.items():
            monkeypatch.setenv(name, value)

        def spawn(args, log, env=None):
            output = stack.enter_context(log.open("w"))
            process = stack.enter_context(
                subprocess.Popen(
                    args,
                    env=env,
                    stderr=output,
                    stdout=subprocess.PIPE if env is None else output,
                    text=True,
                )
            )
            stack.callback(process.terminate)
            return process

        server = ports.handoff_to(
            [port],
            lambda: spawn(
                [minio, "server", "--address", f"127.0.0.1:{port}", tmp_path / "data"],
                tmp_path / "minio.log",
                {
                    **os.environ,
                    "MINIO_BROWSER": "off",
                    "MINIO_UPDATE": "off",
                    "MINIO_ROOT_USER": os.environ["AWS_ACCESS_KEY_ID"],
                    "MINIO_ROOT_PASSWORD": os.environ["AWS_SECRET_ACCESS_KEY"],
                },
            ),
        )

        def ready():
            assert server.poll() is None
            try:
                return requests.get(control + "/minio/health/ready", timeout=2).ok
            except requests.ConnectionError:
                return False

        assert wait_until(ready, timeout_s=30, interval_s=0.2)
        subprocess.run(
            [
                aws,
                "--endpoint-url",
                control,
                "s3api",
                "create-bucket",
                "--bucket",
                bucket,
            ],
            check=True,
            timeout=30,
        )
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
