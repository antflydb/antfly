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

"""Checks for the optional matched public API report."""

import json
from types import SimpleNamespace

import pytest
import requests
from replication_coverage import Coverage, Recorder, assert_distributed_rejection

DOCUMENT = "/db/v1/tables/{name}/documents/{key}"
MERGE = "/db/v1/tables/{name}/documents/{key}:merge"


def test_public_route_match_preserves_encoded_keys_and_action_suffixes():
    coverage = Coverage(
        {
            DOCUMENT: {"get": {}, "parameters": []},
            MERGE: {"post": {}},
            "/db/v1/tables/{name}/documents/count": {"post": {}},
            "/internal/v1/owners": {"get": {}},
        }
    )
    assert coverage.report()["operations"] == 3
    assert coverage.match("GET", "/db/v1/tables/t/documents/a%2Fb") == f"GET {DOCUMENT}"
    assert (
        coverage.match("POST", "/db/v1/tables/t/documents/a:merge") == f"POST {MERGE}"
    )
    assert coverage.match("GET", "/db/v1/tables/t/documents/count") is None
    assert coverage.match("GET", "/internal/v1/owners") is None


@pytest.mark.parametrize("failure", [None, "call", "teardown"])
def test_replication_report_pairs_only_successful_same_scenario_requests(
    monkeypatch, tmp_path, failure
):
    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))

    server = tmp_path / "private-server"
    server.write_bytes(b"first build")
    cli = tmp_path / "private-cli"
    cli.write_bytes(b"cli")

    def send(session, request, **kwargs):
        return SimpleNamespace(
            history=[], status_code=kwargs["status"], text="disabled"
        )

    monkeypatch.setattr(requests.Session, "send", send)

    def exercise(
        metadata, data, mode, *, fail=None, status=200, origin="gateway", rejected=False
    ):
        nodeid = f"test_replication.py::test_read[{mode}-{metadata}]"
        cluster = SimpleNamespace(
            metadata_command_prefix=(server, "metadata"),
            data_command_prefix=(server, "data"),
            cli_binary=cli,
            backend=metadata,
            data_backend=data,
            data_urls=["http://gateway"],
            metadata_admin_urls=["http://catalog"],
            host="localhost",
            additional_data_ports={7: (8001, 8002)},
        )
        item = SimpleNamespace(
            nodeid=nodeid, funcargs={"three_by_three_backup_cluster": cluster}
        )
        hook = recorder.pytest_runtest_call(item)
        next(hook)
        request = requests.Request(
            "GET", f"http://{origin}/db/v1/tables/private/documents/secret?token=hidden"
        ).prepare()
        with requests.Session() as client:
            response = client.send(request, status=status)
            if rejected:
                assert_distributed_rejection(response, status, "disabled")
        if mode == "replaced":
            server.write_bytes(b"new server during restart")
        with pytest.raises(StopIteration):
            next(hook)
        for phase in ("call", "teardown"):
            recorder.pytest_runtest_logreport(
                SimpleNamespace(nodeid=nodeid, when=phase, passed=phase != fail)
            )

    for backend in ("raft", "quepaxa"):
        exercise(backend, backend, "uncounted", status=403)
        exercise(
            backend,
            backend,
            "different_codes",
            status=403 if backend == "raft" else 400,
            rejected=True,
        )
        exercise(backend, backend, "disabled", status=403, rejected=True, fail=failure)
    rejected = recorder.coverage.report()
    assert rejected["matched"] == 0
    assert rejected["rejected_only"] == int(failure is None)
    assert rejected["routes"][f"GET {DOCUMENT}"]["matched_rejections"] == (
        [
            {
                "test": "test_replication.py::test_read[disabled-{engine}]",
                "role": "data",
                "status": 403,
            }
        ]
        if failure is None
        else []
    )
    exercise("raft", "raft", "different_origins", origin="catalog")
    exercise("quepaxa", "quepaxa", "different_origins")
    exercise("raft", "raft", "strong")
    exercise("quepaxa", "raft", "strong")
    exercise("quepaxa", "quepaxa", "weak")
    exercise("quepaxa", "quepaxa", "strong", status=503)
    exercise("quepaxa", "quepaxa", "strong", origin="external")
    exercise("quepaxa", "quepaxa", "strong", origin="gateway:8000")
    exercise("quepaxa", "quepaxa", "strong", origin="gateway:secret@external")
    assert recorder.coverage.report()["matched"] == 0
    exercise("quepaxa", "quepaxa", "strong", fail=failure, origin="localhost:8001")
    assert recorder.coverage.report()["matched"] == int(failure is None)
    exercise("raft", "raft", "job", origin="admin:secret@catalog")
    exercise("quepaxa", "quepaxa", "job", origin="catalog")
    exercise("raft", "raft", "separate")
    server.write_bytes(b"second build")
    exercise("quepaxa", "quepaxa", "separate")
    exercise("quepaxa", "quepaxa", "replaced")
    recorder.pytest_sessionfinish()
    report = recorder.output.read_text()
    assert all(word not in report for word in ("private", "secret", "hidden"))
    parsed = json.loads(report)
    assert len(parsed["builds"]) == 2
    assert parsed["rejected_only"] == 0
    assert parsed["excluded_binary_changes"] == [
        "test_replication.py::test_read[replaced-quepaxa]"
    ]
    row = parsed["routes"][f"GET {DOCUMENT}"]
    jobs = ["test_replication.py::test_read[job-{engine}]"]
    reads = (
        ["test_replication.py::test_read[strong-{engine}]"] if failure is None else []
    )
    assert row["matched"] == jobs + reads
    assert row["matched_by_role"] == {"metadata": jobs, "data": reads}
