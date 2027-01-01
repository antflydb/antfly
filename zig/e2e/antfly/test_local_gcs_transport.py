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

"""Recover an encrypted archive through a private GCS JSON API emulator."""

import os
import secrets
import shutil
import subprocess
from contextlib import ExitStack
from urllib.parse import quote, urlsplit

import pytest
import requests

from helpers import wait_until
from local_storage_tls import storage_tls
from port_reservations import LoopbackPortReservations
from test_backup_restore import _remote_backup_location, _restore_remote_bundle


def _endpoints(base):
    return {
        "GCS_JSON_API_ENDPOINT": base + "/storage/v1",
        "GCS_JSON_API_UPLOAD_ENDPOINT": base + "/upload/storage/v1",
    }


@pytest.mark.e2e_resource("antfly_process")
def test_local_strict_gcs_transport(tmp_path, monkeypatch, record_property):
    emulator = shutil.which("fake-gcs-server")
    if not emulator or not os.environ.get("ANTFLY_GCS_TEST_TLS_PROXY"):
        pytest.skip("requires fake-gcs-server and ANTFLY_GCS_TEST_TLS_PROXY")
    bucket = "local-recovery"
    project = "antfly-loopback"
    for name in list(os.environ):
        if (
            name.startswith(
                (
                    "AWS_",
                    "GOOGLE_",
                    "GCS_",
                    "GCLOUD_",
                    "GCE_",
                    "CLOUDSDK_",
                    "OBJECTSTORE_",
                    "ANTFLY_GCS_",
                )
            )
            and name != "ANTFLY_GCS_TEST_TLS_PROXY"
        ):
            monkeypatch.delenv(name)
    for name, value in {
        "NO_PROXY": "localhost,127.0.0.1,::1",
        "no_proxy": "localhost,127.0.0.1,::1",
        "GCS_BEARER_TOKEN": secrets.token_hex(16),
        "GOOGLE_CLOUD_PROJECT": project,
        "OBJECTSTORE_GCS_INTEGRATION": "1",
        "OBJECTSTORE_GCS_TEST_BUCKET": bucket,
    }.items():
        monkeypatch.setenv(name, value)

    with ExitStack() as stack:
        ports = stack.enter_context(LoopbackPortReservations("127.0.0.1"))
        port = ports.reserve()
        control = f"http://127.0.0.1:{port}"
        endpoints = stack.enter_context(
            storage_tls(tmp_path, monkeypatch, record_property, "gcs", control)
        )
        strict = endpoints.pop("strict")
        for name, value in _endpoints(strict).items():
            monkeypatch.setenv(name, value)
        # Announce resumable sessions on the same TLS origin as the upload.
        # The independent control client only observes this disposable bucket.
        server = ports.handoff_to(
            [port],
            lambda: subprocess.Popen(
                [
                    emulator,
                    "-scheme",
                    "http",
                    "-host",
                    "127.0.0.1",
                    "-port",
                    str(port),
                    "-backend",
                    "memory",
                    "-external-url",
                    strict,
                    "-public-host",
                    urlsplit(strict).netloc,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={"HOME": str(tmp_path), "PATH": os.environ["PATH"]},
            ),
        )
        stack.enter_context(server)
        stack.callback(server.terminate)
        session = stack.enter_context(requests.Session())
        session.trust_env = False
        api = control + "/storage/v1/b"

        def ready():
            assert server.poll() is None
            try:
                return (
                    session.get(api, timeout=2, allow_redirects=False).status_code
                    == 200
                )
            except requests.ConnectionError:
                return False

        assert wait_until(ready, timeout_s=30, interval_s=0.2)
        created = session.post(
            api,
            params={"project": project},
            json={"name": bucket},
            timeout=5,
            allow_redirects=False,
        )
        assert created.status_code in (200, 201)
        location = _remote_backup_location("gs")
        prefix = urlsplit(location).path.lstrip("/") + "/"
        items = f"{api}/{bucket}/o"

        def objects():
            reply = session.get(
                items, params={"prefix": prefix}, timeout=5, allow_redirects=False
            )
            assert reply.status_code == 200
            listing = reply.json()
            assert not listing.get("nextPageToken")
            return [row["name"] for row in listing.get("items", [])]

        def download_object(name):
            path = quote(prefix + name, safe="")
            output = tmp_path / "verified-object"
            with session.get(
                f"{items}/{path}",
                params={"alt": "media"},
                stream=True,
                timeout=30,
                allow_redirects=False,
            ) as response:
                assert response.status_code == 200, (response.status_code, name)
                with output.open("wb") as stream:
                    for chunk in response.iter_content(256 * 1024):
                        stream.write(chunk)
            return output

        _restore_remote_bundle(
            tmp_path,
            monkeypatch,
            "afe",
            "portable",
            location,
            objects=objects,
            download_object=download_object,
            rejected_environments=[
                _endpoints(base) for base in (*endpoints.values(), control)
            ],
        )
