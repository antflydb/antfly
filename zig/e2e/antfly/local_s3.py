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

"""Isolate recovery tests from configured cloud endpoints and credentials."""

import os
import secrets
import shutil
import subprocess
from contextlib import ExitStack, contextmanager

import pytest
import requests

from helpers import wait_until
from port_reservations import LoopbackPortReservations


@contextmanager
def loopback_bucket(tmp_path, monkeypatch):
    """Run a private MinIO with a new identity and an empty test bucket."""
    minio = shutil.which("minio")
    aws = shutil.which("aws")
    if not (minio and aws):
        pytest.skip("requires minio and aws on PATH for loopback S3")
    bucket = "local-recovery"
    with ExitStack() as stack:
        ports = stack.enter_context(LoopbackPortReservations("127.0.0.1"))
        port = ports.reserve()
        control = f"http://127.0.0.1:{port}"
        for name in list(os.environ):
            if name.startswith(("AWS_", "MINIO_", "OBJECTSTORE_", "ANTFLY_S3_")):
                monkeypatch.delenv(name)
        for name, value in {
            "AWS_ACCESS_KEY_ID": secrets.token_hex(10),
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
            "AWS_ENDPOINT_URL": control,
        }.items():
            monkeypatch.setenv(name, value)

        log = stack.enter_context((tmp_path / "minio.log").open("w"))
        server = ports.handoff_to(
            [port],
            lambda: subprocess.Popen(
                [minio, "server", "--address", f"127.0.0.1:{port}", tmp_path / "data"],
                stdout=log,
                stderr=subprocess.STDOUT,
                env={
                    **os.environ,
                    "MINIO_BROWSER": "off",
                    "MINIO_UPDATE": "off",
                    "MINIO_ROOT_USER": os.environ["AWS_ACCESS_KEY_ID"],
                    "MINIO_ROOT_PASSWORD": os.environ["AWS_SECRET_ACCESS_KEY"],
                },
            ),
        )
        stack.enter_context(server)
        stack.callback(server.terminate)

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
        yield control
