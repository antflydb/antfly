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

import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

import pytest
import requests

from helpers import wait_until
from port_reservations import find_free_port


def test_explorer_review_journal(stateful_api):
    binary = os.environ.get("GREPSTEIN_BIN")
    if not binary:
        pytest.skip("Set GREPSTEIN_BIN to the Grepstein executable")
    api = stateful_api
    table = f"reviews_{time.time_ns()}"
    ledger = table + "_journal"
    for name in (table, ledger):
        api.create_table(name, num_shards=1)
    version = "f" * 64 + ":1"
    row = {
        "version": version,
        "mime_type": "application/pdf",
        "metadata": {"page_start": 3, "page_end": 3, "original_pages": 6},
    }
    api.batch_write(table, inserts={"doc": row}, sync_level="write")
    token = "r" * 40
    env = dict(
        os.environ,
        GREPSTEIN_REVIEW_TABLE=ledger,
        GREPSTEIN_REVIEWERS=json.dumps(
            {"fixture": hashlib.sha256(token.encode()).hexdigest()}
        ),
    )
    port = find_free_port()
    host = f"127.0.0.1:{port}"
    proc = subprocess.Popen(
        [
            str(Path(binary).resolve()),
            "explore",
            "-listen",
            host,
            "-url",
            api.url,
            "-table",
            table,
        ],
        env=env,
    )
    url = f"http://{host}/api/reviews"
    headers = {"Authorization": "Bearer " + token}

    def ready():
        try:
            return requests.get(url, timeout=2).status_code == 401
        except requests.ConnectionError:
            return False

    def get(**params):
        response = requests.get(
            url, params={"id": "doc", "page": 3, **params}, headers=headers, timeout=10
        )
        assert response.ok, response.text
        return response.json()

    def submit(action, fragments):
        current = get()
        response = requests.post(
            url,
            params={"id": "doc", "page": 3},
            headers=headers,
            json={
                "action": action,
                "version": version,
                "row_version": current["row_version"],
                "previous": current["decision"]["event"],
                "fragments": fragments,
            },
            timeout=15,
        )
        assert response.ok, response.text
        return response.json()

    try:
        assert wait_until(ready, timeout_s=10, interval_s=0.1)
        submit("queue", [])
        assert get(queue=1)["items"][0]["id"] == "doc"
        published = submit("publish", [{"text": "Serial XY", "bbox": [0, 0, 1, 1]}])
        assert get(queue=1)["items"] == []
        assert "Serial XY" in str(api.lookup_key_with_version(table, "doc")[0])
        # A replacement can preserve the receipt but damage the projection.
        damaged, _ = api.lookup_key_with_version(table, "doc")
        page = next(iter(damaged["ocr_reviews"].values()))["p3"]
        page["text"] = "incorrect"
        api.batch_write(table, inserts={"doc": damaged}, sync_level="write")
        assert get()["decision"] == published
        for attempt, expected in enumerate(("restored=1", "restored=1", "restored=0")):
            if attempt == 1:
                assert "Serial XY" in str(api.lookup_key_with_version(table, "doc")[0])
                api.batch_write(table, inserts={"doc": row}, sync_level="write")
            result = subprocess.run(
                [binary, "replay-reviews", "-url", api.url, "-table", table, "-apply"],
                capture_output=True,
                text=True,
                env=env,
                check=True,
                timeout=30,
            )
            assert expected in result.stderr, result.stderr
        assert "Serial XY" in str(api.lookup_key_with_version(table, "doc")[0])
        api.batch_write(table, inserts={"doc": row}, sync_level="write")
        assert get()["decision"] == published
        corrected = submit("publish", [{"text": "Serial XZ", "bbox": [0, 0, 1, 1]}])
        assert get(event=corrected["previous"])["decision"] == published
        submit("withdraw", [])
        assert "Serial XZ" not in str(api.lookup_key_with_version(table, "doc")[0])
    finally:
        proc.terminate()
        proc.wait(timeout=10)
