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

"""Fast regression tests for the standalone inference test harness."""

import json
import pytest
import requests
import os
from pathlib import Path
import subprocess
import sys
import threading
from types import SimpleNamespace

import conftest as e2e_conftest
import helpers
import test_backup_restore as backups
import test_standalone as standalone


def test_server_log_tail_survives_cleanup_and_preserves_unicode(tmp_path):
    path = tmp_path / "server.log"
    assert e2e_conftest._read_log_tail(path, limit=5) == ""
    with path.open("wb") as log:
        log.seek(1024 * 1024)
        log.write(("🐜" * 6 + "\r\nab").encode())
    assert e2e_conftest._read_log_tail(path, limit=5) == "🐜🐜\nab"


@pytest.mark.parametrize("missing", [None, *e2e_conftest.EMBEDDINGGEMMA2_FILES])
def test_embeddinggemma2_availability_requires_complete_bundle(tmp_path, missing):
    for name in e2e_conftest.EMBEDDINGGEMMA2_FILES:
        if name != missing:
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"fixture")
    assert e2e_conftest._embeddinggemma2_available(tmp_path) == (missing is None)
    (tmp_path / ".antfly-download-in-progress").touch()
    assert not e2e_conftest._embeddinggemma2_available(tmp_path)


def test_embeddinggemma2_model_dir_uses_managed_variant_path(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    models = tmp_path / ".antfly/inference/models/google"
    current = models / "embeddinggemma-2/bf16-safetensors-bundle-v1"
    legacy = models / "embeddinggemma-2--antfly-b093c73188527d2b"
    assert e2e_conftest._embeddinggemma2_model_dir() == current
    legacy.mkdir(parents=True)
    assert e2e_conftest._embeddinggemma2_model_dir() == legacy
    current.mkdir(parents=True)
    assert e2e_conftest._embeddinggemma2_model_dir() == current


def test_embeddinggemma2_download_uses_quickstart_bundle(tmp_path, monkeypatch):
    model_dir = tmp_path / "model"
    binary = tmp_path / "antfly"
    binary.touch()
    monkeypatch.setenv(e2e_conftest.ALLOW_REAL_MODEL_DOWNLOAD_ENV, "1")
    monkeypatch.setenv("ANTFLY_BIN", str(binary))
    monkeypatch.setattr(e2e_conftest, "_embeddinggemma2_model_dir", lambda: model_dir)
    commands = []

    def download(command, **kwargs):
        commands.append(command)
        for name in e2e_conftest.EMBEDDINGGEMMA2_FILES:
            path = model_dir / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()

    monkeypatch.setattr(e2e_conftest.subprocess, "run", download)
    assert e2e_conftest.embeddinggemma2_model_available.__wrapped__() == model_dir
    assert commands == [
        [
            str(binary),
            "inference",
            "pull",
            f"hf:{e2e_conftest.EMBEDDINGGEMMA2_MODEL}",
            "--tasks",
            "embed",
        ]
    ]
    # Reuse a complete install without pulling again.
    assert e2e_conftest.embeddinggemma2_model_available.__wrapped__() == model_dir
    assert len(commands) == 1


@pytest.mark.parametrize(
    "failure_phase, preservation, retained",
    [
        ("none", "failure", False),
        ("setup", "failure", True),
        ("call", "failure", True),
        ("teardown", "failure", True),
        ("earlier_call", "failure", True),
        ("teardown", "never", False),
        ("none", "always", True),
        ("cleanup", "never", False),
    ],
)
def test_cli_runtime_preservation_uses_completed_module_reports(
    tmp_path, failure_phase, preservation, retained
):
    # Run real pytest finalizers and the real CLI fixture: a mocked report cannot
    # expose the ordering between module shutdown and the last teardown report.
    probe = tmp_path / "test_cli_preservation.py"
    probe.write_text("""
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace

import pytest
import conftest as harness
import test_cli as cli_tests

cli_server = cli_tests.cli_server
phase = os.environ["PROBE_FAILURE_PHASE"]

@pytest.fixture(scope="module")
def cli_inference_servers():
    def server_factory(*args):
        server = object.__new__(harness.StandaloneAntflyServer)
        server.tempdir = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        root = Path(server.tempdir.name)
        Path("runtime-path").write_text(str(root))
        server.log_file = (root / "server.log").open("w")
        server.log_file.write("retained diagnostics")
        server.proc = None
        server.port_reservations = SimpleNamespace(close=lambda: None)
        server._stop_process = lambda: Path("process-stopped").touch()
        if phase == "cleanup":
            def cleanup_error():
                raise OSError("injected cleanup failure")
            server.tempdir.cleanup = cleanup_error
        return server

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("ANTFLY_BIN", sys.executable)
        patch.setattr(cli_tests, "find_free_port", lambda: 0)
        patch.setattr(cli_tests, "StandaloneAntflyServer", server_factory)
        yield {}
        # This dependency finalizes after cli_server has stopped its process.
        assert Path("process-stopped").exists()
        assert Path(Path("runtime-path").read_text()).exists()
        if phase == "teardown":
            raise RuntimeError("injected teardown failure")

@pytest.fixture
def setup_probe(cli_server):
    if phase == "setup":
        raise RuntimeError("injected setup failure")

def test_first(cli_server):
    assert phase != "earlier_call", "injected earlier call failure"

def test_last(cli_server, setup_probe):
    assert phase != "call", "injected call failure"
""")
    env = os.environ.copy()
    # The nested pytest run must not add its repeated probe names to a CI lane.
    env.update(
        PYTHONPATH=str(Path(e2e_conftest.__file__).parent),
        PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
        PROBE_FAILURE_PHASE=failure_phase,
        ANTFLY_E2E_PRESERVE_ROOT="1" if preservation == "always" else "0",
        ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE=("1" if preservation == "failure" else "0"),
    )
    nested_duration_file = tmp_path / "nested-durations.json"
    env["ANTFLY_E2E_DURATION_FILE"] = str(nested_duration_file)
    env.pop("PYTEST_ADDOPTS", None)
    env.pop("ANTFLY_E2E_REPORT_DIR", None)
    env.pop("ANTFLY_E2E_SHARD_PLAN", None)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "xdist.plugin",
            "-p",
            "conftest",
            "--confcutdir",
            str(tmp_path),
            "-q",
            str(probe),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    output = result.stdout + result.stderr
    assert not nested_duration_file.exists(), output
    assert "INTERNALERROR" not in output, output
    assert result.returncode == (0 if failure_phase == "none" else 1), output
    if failure_phase != "none":
        assert "injected" in output, output
    root = Path((tmp_path / "runtime-path").read_text())
    assert root.exists() is retained, output
    if retained:
        assert (root / "server.log").read_text() == "retained diagnostics"


@pytest.mark.parametrize("total", [10 * 1024**3, 100 * 1024**3, 1024**4])
def test_storage_preflight_matches_absolute_and_fractional_safety_floor(
    monkeypatch, tmp_path, total
):
    floor = max(1024**3, min(total // 20, 16 * 1024**3))
    required = floor + 256 * 1024**2
    observation = SimpleNamespace(total=total, free=required - 1)
    paths = []

    def disk_usage(path):
        paths.append(path)
        return observation

    monkeypatch.setattr(e2e_conftest.shutil, "disk_usage", disk_usage)
    with pytest.raises(
        RuntimeError, match="Insufficient E2E storage headroom"
    ) as error:
        e2e_conftest.require_standalone_storage_headroom(tmp_path)
    assert f"safety_floor_bytes={floor}" in str(error.value)
    assert "TMPDIR" in str(error.value)
    observation.free = required
    e2e_conftest.require_standalone_storage_headroom(tmp_path)
    assert paths == [tmp_path, tmp_path]


def test_storage_preflight_does_not_hide_observation_failure(monkeypatch, tmp_path):
    def unavailable(_):
        raise OSError("capacity observation failed")

    monkeypatch.setattr(e2e_conftest.shutil, "disk_usage", unavailable)
    with pytest.raises(OSError, match="capacity observation failed"):
        e2e_conftest.require_standalone_storage_headroom(tmp_path)


def test_model_preflight_recognizes_atomic_variant_publication(tmp_path):
    models_dir = tmp_path / "models"
    published = models_dir / "ggml-org" / "gemma-4-e2b-it-gguf--antfly-0123456789abcdef"
    published.mkdir(parents=True)

    assert standalone._model_exists(models_dir, "ggml-org/gemma-4-e2b-it-gguf")


def test_model_preflight_rejects_incomplete_variant_names(tmp_path):
    models_dir = tmp_path / "models"
    incomplete = (
        models_dir
        / "generators"
        / "ggml-org"
        / "gemma-4-e2b-it-gguf--antfly-0123456789abcdef.tmp"
    )
    incomplete.mkdir(parents=True)

    assert not standalone._model_exists(models_dir, "ggml-org/gemma-4-e2b-it-gguf")


def test_warmup_uses_configured_first_use_deadline(monkeypatch):
    observed: dict[str, object] = {}

    class Response:
        status_code = 200
        text = ""

    def post(url: str, **kwargs):
        observed["url"] = url
        observed["timeout"] = kwargs["timeout"]
        observed["headers"] = kwargs["headers"]
        return Response()

    monkeypatch.setattr(standalone.requests, "post", post)

    standalone._warm_inference_generator(
        "http://127.0.0.1:8080/ai/v1",
        "test/model",
        request_timeout=1800.0,
    )

    assert observed == {
        "url": "http://127.0.0.1:8080/ai/v1/generate",
        "timeout": 1800.0,
        "headers": {"X-Antfly-Inference-Timeout-Ms": "1800000"},
    }


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "invalid"])
def test_first_use_deadline_rejects_invalid_values(monkeypatch, value):
    monkeypatch.setenv("ANTFLY_INFERENCE_FIRST_USE_REQUEST_TIMEOUT", value)

    with pytest.raises(
        ValueError,
        match="ANTFLY_INFERENCE_FIRST_USE_REQUEST_TIMEOUT must be a positive finite number",
    ):
        standalone._positive_timeout(
            "ANTFLY_INFERENCE_FIRST_USE_REQUEST_TIMEOUT",
            standalone.DEFAULT_INFERENCE_STANDALONE_FIRST_USE_REQUEST_TIMEOUT,
        )


class _FakeStandaloneServer:
    def __init__(
        self,
        *,
        forced_kill: bool = False,
        returncode: int = 0,
        stop_failure: Exception | None = None,
    ):
        self.forced_kill = forced_kill
        self.returncode = returncode
        self.stop_failure = stop_failure
        self.final_logs = "standalone diagnostic logs"
        self.stop_calls = 0

    def stop(self) -> None:
        self.stop_calls += 1
        if self.stop_failure is not None:
            raise self.stop_failure


def test_cleanup_preserves_primary_failure():
    server = _FakeStandaloneServer(returncode=1)
    primary_failure = RuntimeError("warmup timed out")

    standalone._finish_standalone_server(server, primary_failure)

    assert server.stop_calls == 1
    assert primary_failure.__notes__ == [
        "standalone inference did not shut down cleanly "
        "(forced_kill=False, returncode=1)\n"
        "last logs:\nstandalone diagnostic logs"
    ]


def test_cleanup_exception_is_attached_to_primary_failure():
    server = _FakeStandaloneServer(stop_failure=OSError("cleanup failed"))
    primary_failure = RuntimeError("warmup timed out")

    standalone._finish_standalone_server(server, primary_failure)

    assert server.stop_calls == 1
    assert primary_failure.__notes__ == [
        "standalone inference cleanup raised OSError: cleanup failed"
    ]


def test_cleanup_failure_is_primary_after_successful_test():
    server = _FakeStandaloneServer(forced_kill=True, returncode=-9)

    with pytest.raises(AssertionError, match="did not shut down cleanly"):
        standalone._finish_standalone_server(server, None)

    assert server.stop_calls == 1


def test_request_failure_attaches_one_bounded_server_log_tail():
    logs = "old-log-entry\n" + ("x" * 25_000) + "\nactionable-tail"

    class Server:
        def debug_logs(self) -> str:
            return logs

    original = requests.HTTPError(
        "503 Service Unavailable body=index_rebuilding\n"
        "server logs:\nprevious-unbounded-copy"
    )

    with pytest.raises(requests.HTTPError) as raised:
        e2e_conftest.raise_request_error_with_logs(original, Server())

    message = str(raised.value)
    assert raised.value is original
    assert message.count("server logs:") == 1
    assert "previous-unbounded-copy" not in message
    assert "old-log-entry" not in message
    omitted = len(logs) - e2e_conftest.FAILURE_LOG_TAIL_LIMIT
    assert f"omitted {omitted} earlier server-log characters" in message
    assert message.endswith("actionable-tail")
    assert raised.value.__cause__ is None


def _http_error(status: int, body: bytes, **headers: str) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    response._content = body
    response.headers.update(headers)
    return requests.HTTPError(response=response)


def _cleanup_api(monkeypatch, outcomes, *, exit_status=None):
    calls = []
    pending = iter(outcomes)

    def delete(url, **kwargs):
        calls.append((url, kwargs))
        outcome = next(pending)
        if isinstance(outcome, Exception):
            raise outcome
        return _http_error(outcome, b"delete response").response

    monkeypatch.setattr(e2e_conftest.time, "sleep", lambda _: None)
    server = SimpleNamespace(
        proc=SimpleNamespace(poll=lambda: exit_status),
        debug_logs=lambda: "cleanup server diagnostics",
    )
    return (
        SimpleNamespace(
            s=SimpleNamespace(delete=delete),
            url="http://localhost/api/v1",
            _server=server,
            _request_lock=threading.Lock(),
        ),
        calls,
    )


@pytest.mark.parametrize("status", [200, 202, 204, 404])
def test_table_cleanup_retries_reset_including_already_deleted(monkeypatch, status):
    api, calls = _cleanup_api(
        monkeypatch, [requests.ConnectionError("connection reset"), status]
    )
    assert e2e_conftest._cleanup_created_tables(api, {"table/a"}) == []
    assert len(calls) == 2
    assert all(url.endswith("/tables/table%2Fa") for url, _ in calls)


def test_table_cleanup_stops_retrying_and_keeps_diagnostics(monkeypatch):
    api, calls = _cleanup_api(
        monkeypatch, [requests.ConnectionError("connection reset")] * 3 + [204]
    )
    errors = e2e_conftest._cleanup_created_tables(api, {"z_table", "a_table"})
    assert len(errors) == 1
    assert "z_table: connection reset" in errors[0]
    assert "cleanup server diagnostics" in errors[0]
    assert "proc: None" in errors[0]
    assert len(calls) == 4  # Other owned tables still get cleaned up.


def test_table_cleanup_preserves_http_failures_without_retry(monkeypatch):
    api, calls = _cleanup_api(monkeypatch, [500])
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert len(errors) == 1
    assert "HTTP 500 delete response" in errors[0]
    assert len(calls) == 1


def test_table_cleanup_rejects_exited_server_before_request(monkeypatch):
    api, calls = _cleanup_api(monkeypatch, [204], exit_status=-11)
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert len(errors) == 1
    assert "proc: -11" in errors[0]
    assert "cleanup server diagnostics" in errors[0]
    assert calls == []


@pytest.mark.parametrize("outcome", [requests.ConnectionError("connection reset"), 204])
def test_table_cleanup_does_not_hide_server_crash(monkeypatch, outcome):
    api, calls = _cleanup_api(monkeypatch, [outcome, 204])
    api._server.proc.poll = lambda: -11 if calls else None
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert len(errors) == 1
    assert "proc: -11" in errors[0]
    assert len(calls) == 1


def test_table_cleanup_does_not_retry_after_deadline(monkeypatch):
    api, calls = _cleanup_api(monkeypatch, [requests.Timeout("delete timed out"), 204])
    clock = [0.0]
    monkeypatch.setattr(e2e_conftest.time, "monotonic", lambda: clock[0])
    delete = api.s.delete

    def timed_out_delete(*args, **kwargs):
        clock[0] = 30.0
        return delete(*args, **kwargs)

    api.s.delete = timed_out_delete
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert len(errors) == 1
    assert "delete timed out" in errors[0]
    assert len(calls) == 1
    assert calls[0][1]["timeout"] == 30
    assert not api._request_lock.locked()


def test_table_cleanup_does_not_retry_when_sleep_passes_deadline(monkeypatch):
    api, calls = _cleanup_api(monkeypatch, [requests.ConnectionError("reset"), 204])
    clock = [0.0]
    monkeypatch.setattr(e2e_conftest.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        e2e_conftest.time, "sleep", lambda _: clock.__setitem__(0, 31.0)
    )
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert len(errors) == 1
    assert "deadline expired" in errors[0]
    assert len(calls) == 1
    assert not api._request_lock.locked()


@pytest.mark.parametrize(
    "delay, acquired, request_timeout",
    [(30.0, False, None), (31.0, True, None), (29.0, True, 1.0)],
)
def test_table_cleanup_bounds_lock_wait_and_rechecks_deadline(
    monkeypatch, delay, acquired, request_timeout
):
    api, calls = _cleanup_api(monkeypatch, [204])
    clock = [0.0]
    monkeypatch.setattr(e2e_conftest.time, "monotonic", lambda: clock[0])

    class ContendedLock:
        releases = 0

        def acquire(self, *, timeout=-1):
            assert timeout == 30.0, "cleanup must bound the lock wait"
            clock[0] += delay
            return acquired

        def release(self):
            self.releases += 1

        def __enter__(self):
            self.acquire()

        def __exit__(self, *args):
            self.release()

    lock = ContendedLock()
    api._request_lock = lock
    errors = e2e_conftest._cleanup_created_tables(api, {"table"})
    assert lock.releases == int(acquired)
    if request_timeout is None:
        assert calls == []
        assert len(errors) == 1
        assert "cleanup server diagnostics" in errors[0]
        assert "request lock" in errors[0] or "deadline" in errors[0]
    else:
        assert errors == []
        assert len(calls) == 1
        assert calls[0][1]["timeout"] == request_timeout


def _seed_cluster(monkeypatch, outcomes):
    calls = []
    pending = iter(outcomes)
    clock = [0.0]
    monkeypatch.setattr(backups.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        backups.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )

    def post(url, **kwargs):
        calls.append(kwargs)
        outcome = next(pending)
        if isinstance(outcome, Exception):
            raise outcome
        status, body, *headers = outcome
        response = requests.Response()
        response.status_code = status
        response._content = body
        response.url = url
        response.request = requests.Request("POST", url).prepare()
        if headers:
            response.headers.update(headers[0])
        return response

    def get(url, **kwargs):
        # Create admission tests start with an absent, uniquely named table.
        response = requests.Response()
        response.status_code = 404
        response._content = b"table not found"
        response.url = url
        response.request = requests.Request("GET", url).prepare()
        return response

    return (
        SimpleNamespace(
            data_api_urls=["http://localhost/db/v1"],
            assert_processes_alive=lambda: None,
            debug_logs=lambda: "cluster write diagnostics",
        ),
        SimpleNamespace(post=post, get=get),
        calls,
    )


def _create_not_admitted():
    return (
        503,
        b'{"code":"metadata_leader_unavailable","retryable":true}',
        {"X-Antfly-Metadata-Mutation-Not-Admitted": "true", "Retry-After": "1"},
    )


@pytest.mark.parametrize("success_status", [200, 202])
@pytest.mark.parametrize(
    "rejection_body",
    [
        _create_not_admitted()[1],
        b"catalog index names are being published; retry later",
        b"metadata cluster upgrade in progress; retry later",
        b"catalog index names are being published; retry later",
        b"metadata mutation deadline exceeded before admission; retry later",
    ],
)
def test_cluster_create_retries_only_proven_non_admission(
    monkeypatch, capsys, success_status, rejection_body
):
    pending = success_status == 202
    table = {"name": "docs", "table_id": 7, "shards": {"1": {}, "2": {}, "3": {}}}
    encoded = json.dumps(table).encode()
    body = b'{"status":"committed_visibility_pending"}' if pending else encoded
    cluster, session, calls = _seed_cluster(
        monkeypatch,
        [(503, rejection_body, _create_not_admitted()[2]), (success_status, body)],
    )
    namespace = "/databases/db/namespaces/custom" if pending else ""
    expected_url = cluster.data_api_urls[0] + namespace + "/tables/docs"
    cluster.table_ids = {}
    read, create = session.get, session.post
    observations = []

    def observe(url, **kwargs):
        assert url == expected_url
        observations.append(len(calls))
        response = read(url, **kwargs)
        if calls:
            response.status_code = 200
            response._content = encoded
        return response

    def submit(url, **kwargs):
        assert url == expected_url
        return create(url, **kwargs)

    session.get, session.post = observe, submit
    definition = {"num_shards": 3, "description": "backup"}
    assert (
        backups._create_cluster_table_when_admitted(
            cluster, session, "docs", definition, namespace_path=namespace
        )
        == table
    )
    assert observations == ([0, 2] if pending else [0])
    assert cluster.table_ids == ({} if pending else {"docs": 7})
    assert [call["json"] for call in calls] == [definition, definition]
    assert [call["timeout"] for call in calls] == [30.0, 29.0]
    assert "admitted after 2 attempts" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("status", "outcome"),
    [
        ("committed_visibility_pending", "committed-visibility-pending-v1"),
        ("committed_repair_required", "committed-repair-required-v1"),
    ],
)
def test_cluster_create_observes_committed_table_id(monkeypatch, status, outcome):
    receipt = json.dumps({"status": status}).encode()
    cluster, session, posts = _seed_cluster(
        monkeypatch, [(202, receipt, {"X-Antfly-Raft-Mutation-Outcome": outcome})]
    )
    cluster.table_ids = {}
    absent = session.get
    observations = iter([404, 503, 200])
    table = {"name": "patients", "table_id": 37, "shards": {"1": {}}}

    def get(url, **kwargs):
        response = absent(url, **kwargs)
        response.status_code = next(observations)
        if response.status_code == 200:
            response._content = json.dumps(table).encode()
        return response

    session.get = get
    observed = backups._create_cluster_table_when_admitted(
        cluster, session, "patients", {"num_shards": 1}
    )
    assert observed == table
    assert cluster.table_ids == {"patients": 37}
    assert len(posts) == 1


@pytest.mark.parametrize(
    "status", ["committed_repair_unavailable", "committed_visibility_pending"]
)
def test_cluster_create_refuses_unavailable_or_inconsistent_repair(monkeypatch, status):
    receipt = json.dumps({"status": status}).encode()
    cluster, session, posts = _seed_cluster(
        monkeypatch,
        [
            (
                202,
                receipt,
                {"X-Antfly-Raft-Mutation-Outcome": "committed-repair-required-v1"},
            )
        ],
    )
    with pytest.raises(AssertionError, match="cannot be reconciled"):
        backups._create_cluster_table_when_admitted(
            cluster, session, "patients", {"num_shards": 1}
        )
    assert len(posts) == 1


@pytest.mark.parametrize(
    "outcome",
    [
        (
            409,
            b"table mutation outcome is unknown; observe table state before retrying",
        ),
        (409, b"table already exists"),
        (503, _create_not_admitted()[1]),
        (503, _create_not_admitted()[1], {"X-Antfly-Metadata-Not-Leader": "true"}),
        (
            503,
            _create_not_admitted()[1],
            {"X-Antfly-Metadata-Mutation-Not-Admitted": "false"},
        ),
        (
            503,
            _create_not_admitted()[1],
            {
                **_create_not_admitted()[2],
                "X-Antfly-Raft-Mutation-Outcome": "unknown-v1",
            },
        ),
        (
            503,
            _create_not_admitted()[1],
            {
                **_create_not_admitted()[2],
                "X-Antfly-Raft-Mutation-Outcome": "committed-v1",
            },
        ),
        (
            503,
            b'{"code":"metadata_leader_unavailable","retryable":false}',
            _create_not_admitted()[2],
        ),
        (
            503,
            b'{"code":"different_error","retryable":true}',
            _create_not_admitted()[2],
        ),
        (503, b"catalog index names are being published; retry later"),
        (
            503,
            b"catalog index names are being published; retry later",
            {
                **_create_not_admitted()[2],
                "X-Antfly-Raft-Mutation-Outcome": "committed-v1",
            },
        ),
        (503, b"metadata cluster upgrade in progress; retry later"),
        (
            503,
            b"metadata cluster upgrade in progress; retry later",
            {
                **_create_not_admitted()[2],
                "X-Antfly-Raft-Mutation-Outcome": "unknown-v1",
            },
        ),
        (503, b"malformed response", _create_not_admitted()[2]),
        (500, b"internal failure"),
        requests.ConnectionError("response lost"),
        requests.Timeout("request timed out"),
    ],
)
def test_cluster_create_does_not_replay_uncertain_outcomes(monkeypatch, outcome):
    cluster, session, calls = _seed_cluster(monkeypatch, [outcome])
    with pytest.raises(AssertionError, match="cluster write diagnostics"):
        backups._create_cluster_table_when_admitted(cluster, session, "docs", {})
    assert len(calls) == 1


def test_cluster_create_deadline_bounds_requests_and_retains_rejection(monkeypatch):
    cluster, session, calls = _seed_cluster(monkeypatch, [_create_not_admitted()] * 3)
    with pytest.raises(AssertionError, match="admission deadline exceeded") as exc:
        backups._create_cluster_table_when_admitted(
            cluster, session, "docs", {}, timeout_s=2.5
        )
    assert [call["timeout"] for call in calls] == [2.5, 1.5, 0.5]
    assert "last_status=503" in str(exc.value)
    assert "cluster write diagnostics" in str(exc.value)


def test_cluster_create_does_not_send_after_backoff_overshoots_deadline(monkeypatch):
    cluster, session, calls = _seed_cluster(monkeypatch, [_create_not_admitted()])
    monkeypatch.setattr(
        backups.time,
        "sleep",
        lambda _: monkeypatch.setattr(backups.time, "monotonic", lambda: 31.0),
    )
    with pytest.raises(AssertionError, match="admission deadline exceeded"):
        backups._create_cluster_table_when_admitted(cluster, session, "docs", {})
    assert len(calls) == 1


def test_cluster_create_stops_when_server_exits(monkeypatch):
    cluster, session, calls = _seed_cluster(monkeypatch, [_create_not_admitted()])

    def assert_alive():
        if calls:
            raise RuntimeError("data server exited")

    cluster.assert_processes_alive = assert_alive
    with pytest.raises(RuntimeError, match="data server exited"):
        backups._create_cluster_table_when_admitted(cluster, session, "docs", {})
    assert len(calls) == 1


def test_cluster_seed_waits_for_precommit_write_admission(monkeypatch):
    cluster, session, calls = _seed_cluster(
        monkeypatch, [(503, b"write unavailable"), (200, b'{"inserted":1}')]
    )
    docs = {"doc:a": {"title": "a"}}
    assert backups._seed_cluster_docs_when_writable(cluster, session, "docs", docs) == {
        "inserted": 1
    }
    assert len(calls) == 2
    assert all(
        call["json"] == {"inserts": docs, "sync_level": "write"} for call in calls
    )


@pytest.mark.parametrize(
    "outcome",
    [
        (503, b"write committed locally; standby durability acknowledgment pending"),
        (409, b"transaction outcome unknown"),
        (409, b"write outcome unknown"),
        (500, b"internal failure"),
        (400, b"invalid batch request"),
        requests.ConnectionError("response lost"),
    ],
)
def test_cluster_seed_preserves_non_admission_failures(monkeypatch, outcome):
    cluster, session, calls = _seed_cluster(monkeypatch, [outcome])
    with pytest.raises(AssertionError, match="cluster write diagnostics") as failure:
        backups._seed_cluster_docs_when_writable(
            cluster, session, "docs", {"doc:a": {"title": "a"}}
        )
    if isinstance(outcome, Exception):
        # The mutation helper deliberately shields transport failures from the
        # read-polling retry policy, while retaining the original exception.
        assert isinstance(failure.value.__cause__, AssertionError)
        assert failure.value.__cause__.__cause__ is outcome
    else:
        assert f"last_status={outcome[0]}" in str(failure.value)
        assert outcome[1].decode() in str(failure.value)
    assert len(calls) == 1


def test_cluster_seed_rejects_empty_expectations_without_sending(monkeypatch):
    cluster, session, calls = _seed_cluster(monkeypatch, [])
    with pytest.raises(AssertionError, match="expected a nonempty batch"):
        backups._seed_cluster_docs_when_writable(cluster, session, "docs", {})
    assert calls == []


def test_cluster_seed_deadline_retains_cluster_diagnostics(monkeypatch):
    cluster, session, calls = _seed_cluster(
        monkeypatch, [(503, b"write unavailable")] * 3
    )
    with pytest.raises(AssertionError, match="cluster write diagnostics"):
        backups._seed_cluster_docs_when_writable(
            cluster, session, "docs", {"doc:a": {"title": "a"}}, timeout_s=0.25
        )
    assert len(calls) == 3
    assert calls[-1]["timeout"] < calls[0]["timeout"]


def test_cluster_seed_stops_when_server_exits(monkeypatch):
    cluster, session, calls = _seed_cluster(monkeypatch, [(503, b"write unavailable")])

    def assert_alive():
        if calls:
            raise RuntimeError("data server exited")

    cluster.assert_processes_alive = assert_alive
    with pytest.raises(RuntimeError, match="data server exited"):
        backups._seed_cluster_docs_when_writable(
            cluster, session, "docs", {"doc:a": {"title": "a"}}
        )
    assert len(calls) == 1


def test_read_committed_document_retries_expired_read_index(monkeypatch):
    replies = iter(
        [
            SimpleNamespace(status_code=504, text="request deadline exceeded"),
            SimpleNamespace(status_code=404),
        ]
    )

    def request(method, path):
        assert (method, path) == ("GET", "/documents/key?consistency=read_index")
        return next(replies)

    monkeypatch.setattr(helpers.time, "sleep", lambda _: None)
    api = SimpleNamespace(_request=request)
    assert helpers.read_committed_document(api, "/documents/key", 404) is None
    assert next(replies, None) is None


@pytest.mark.parametrize("status", [200, 404, 504])
def test_read_committed_document_preserves_unexpected_response(status):
    def request(method, path):
        return SimpleNamespace(status_code=status, text="unexpected")

    api = SimpleNamespace(_request=request)
    with pytest.raises(AssertionError, match=f"HTTP {status} unexpected"):
        helpers.read_committed_document(
            api, "/documents/key", 404 if status == 200 else 200
        )


def test_wait_until_retries_structured_retryable_service_unavailable():
    calls = 0

    def probe() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise _http_error(
                503,
                b'{"code":"index_rebuilding","retryable":true}',
                **{"Content-Type": "application/json", "Retry-After": "0"},
            )
        return "ready"

    assert helpers.wait_until(probe, timeout_s=1.0, interval_s=0) == "ready"
    assert calls == 2


def test_wait_until_preserves_nonretryable_service_unavailable():
    expected = _http_error(
        503,
        b'{"code":"storage_failed","retryable":false}',
        **{"Content-Type": "application/json"},
    )

    def probe() -> None:
        raise expected

    with pytest.raises(requests.HTTPError) as raised:
        helpers.wait_until(probe, timeout_s=1.0)

    assert raised.value is expected


@pytest.mark.parametrize("visible", [True, False])
def test_cluster_seed_observes_uncertain_commit_without_replaying(monkeypatch, visible):
    cluster, session, calls = _seed_cluster(
        monkeypatch,
        [(409, b'{"code":"transaction_outcome_unknown","retryable":false}')],
    )
    docs = {"a": {"title": "a"}, "b": {"title": "b"}}
    reads = []

    def lookup(_session, _url, _table, key, **_kwargs):
        reads.append(key)
        return docs[key] if visible or key == "a" else {"title": "wrong"}

    monkeypatch.setattr(backups, "_lookup_doc_from_url", lookup)
    if visible:
        assert (
            backups._seed_cluster_docs_when_writable(
                cluster, session, "docs", docs, timeout_s=0.25
            )
            is None
        )
        assert reads == ["a", "b"]
    else:
        with pytest.raises(
            AssertionError, match="did not expose every expected document mutation"
        ):
            backups._seed_cluster_docs_when_writable(
                cluster, session, "docs", docs, timeout_s=0.25
            )
    assert len(calls) == 1


@pytest.mark.parametrize("absent", [True, False])
def test_cluster_delete_observes_uncertain_commit_without_replaying(
    monkeypatch, absent
):
    cluster, session, calls = _seed_cluster(
        monkeypatch,
        [
            (
                409,
                b"table mutation outcome is unknown; observe table state before retrying",
                {"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"},
            )
        ],
    )
    session.delete = session.post
    observations = []

    def check(table, table_id, group_ids):
        observations.append((table, table_id, group_ids))
        return absent

    cluster.table_absent_on_all_metadata_nodes = check
    if absent:
        backups._delete_cluster_table_and_observe(
            cluster, session, "docs", 7, {71, 72, 73}, timeout_s=0.5
        )
    else:
        with pytest.raises(AssertionError, match="table remained in metadata"):
            backups._delete_cluster_table_and_observe(
                cluster, session, "docs", 7, {71, 72, 73}, timeout_s=0.5
            )
    assert observations
    assert all(item == ("docs", 7, {71, 72, 73}) for item in observations)
    assert len(calls) == 1


def test_cluster_delete_rejects_unknown_without_outcome_contract(monkeypatch):
    cluster, session, calls = _seed_cluster(
        monkeypatch,
        [
            (
                409,
                b"table mutation outcome is unknown; observe table state before retrying",
            )
        ],
    )
    session.delete = session.post
    with pytest.raises(AssertionError, match="delete="):
        backups._delete_cluster_table_and_observe(cluster, session, "docs", 7, {71})
    assert len(calls) == 1


@pytest.mark.parametrize(
    "status,body",
    [
        (204, b""),
        (202, b'{"status":"committed_visibility_pending"}'),
        (202, b'{"status":"committed_repair_required"}'),
        (202, b'{"status":"committed_repair_unavailable"}'),
    ],
)
def test_cluster_delete_waits_for_visibility_after_committed_response(
    monkeypatch, status, body
):
    cluster, session, calls = _seed_cluster(monkeypatch, [(status, body)])
    session.delete = session.post
    observations = iter([False, True])
    cluster.table_absent_on_all_metadata_nodes = lambda *_args: next(observations)
    backups._delete_cluster_table_and_observe(
        cluster, session, "docs", 7, {71}, timeout_s=1.0
    )
    assert len(calls) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"local_voter": False},
        {"voter_set_known": False},
        {"joint_consensus": True},
        {"transition_pending": True},
        {"raft_applied_index": 6},
        {"raft_applied_index": 8.0},
        {"raft_membership_index": 0},
        {"raft_membership_index": True},
        {"local_voter": 1},
        {"voter_set_fingerprint": 32},
        {"voter_set_fingerprint": [256] * 32},
        {"voter_count": 4},
        {"voter_set_fingerprint": [0] * 32},
    ],
)
def test_cold_restart_requires_applied_replacement_membership(change):
    expected = {17: {101, 102, 104}}
    report = dict(
        group_id=17,
        local_voter=True,
        voter_set_known=True,
        joint_consensus=False,
        transition_pending=False,
        raft_applied_index=8,
        raft_membership_index=7,
        voter_count=3,
        voter_set_fingerprint=list(
            bytes.fromhex(
                "c95ccb1ae75c96f28e30de53be8cf686c644067e6b8e476edba56c8a2089420b"
            )
        ),
    )
    stores = [
        {"store_id": node, "group_statuses": [dict(report)]} for node in (101, 102, 104)
    ]
    assert backups._raft_roster_applied({"stores": stores}, expected)
    assert not backups._raft_roster_applied({"stores": stores[:2]}, expected)
    assert not backups._raft_roster_applied({"stores": stores + stores[:1]}, expected)
    assert not backups._raft_roster_applied({"stores": stores}, {})
    stores[-1]["group_statuses"][0].update(change)
    assert not backups._raft_roster_applied({"stores": stores}, expected)


def _replicated_cluster_snapshot(table_id=7, groups=(71, 72, 73)):
    return {
        "tables": [{"table_id": table_id, "name": "docs"}],
        "ranges": [{"table_id": table_id, "group_id": group} for group in groups],
        "placement_intents": [
            {"record": {"group_id": group, "local_node_id": node}}
            for group in groups
            for node in (4, 5, 6)
        ],
        "merged_group_statuses": [
            {
                "group_id": group,
                "leader_known": True,
                "voter_count_known": True,
                "voter_count": 3,
                "healthy_voter_reports": 3,
            }
            for group in groups
        ],
    }


def _topology_cluster(*, data_backend="raft", nodes=range(4, 7), **attrs):
    return SimpleNamespace(
        data_backend=data_backend,
        data_node_ids=nodes,
        assert_processes_alive=lambda: None,
        **attrs,
    )


@pytest.mark.parametrize("data_backend", ["raft", "quepaxa"])
def test_cluster_placement_requires_the_selected_voter_pool(data_backend):
    snapshots = [_replicated_cluster_snapshot(groups=(71,)) for _ in range(3)]
    cluster = _topology_cluster(
        backend="quepaxa",
        data_backend=data_backend,
        nodes=range(4, 10),
        repair_placements=True,
        table_ids={},
        metadata_snapshots=lambda: snapshots,
    )
    for snapshot in snapshots:
        snapshot["merged_group_statuses"][0].update(
            leader_known=data_backend == "raft", voter_set_known=True
        )
    topology = backups.ThreeByThreeBackupCluster.fully_replicated_topology
    assert topology(cluster, "docs", shard_count=1, replica_count=3) == (7, {71})
    assert topology(cluster, "docs", shard_count=1, node_ids=(7, 8, 9)) is None
    assert topology(cluster, "docs", shard_count=1, node_ids=(4, 5, 6)) == (7, {71})
    # Correct placement and healthy counts cannot stand in for a current
    # quorum report from every catalog replica after voter retirement.
    snapshots[2]["merged_group_statuses"][0].update(
        leader_known=False, voter_set_known=False
    )
    assert topology(cluster, "docs", shard_count=1, node_ids=(4, 5, 6)) is None


@pytest.mark.parametrize("data_backend", ["raft", "quepaxa"])
def test_fixed_placement_cannot_drift_while_voter_reports_catch_up(data_backend):
    snapshots = [_replicated_cluster_snapshot(groups=(71,)) for _ in range(3)]
    cluster = _topology_cluster(
        data_backend=data_backend,
        repair_placements=True,
        table_ids={"docs": 7},
        metadata_snapshots=lambda: snapshots,
    )
    for snapshot in snapshots:
        snapshot["merged_group_statuses"][0].update(
            leader_known=data_backend == "raft", voter_set_known=True
        )
    topology = (7, {71})

    def observe():
        return backups.ThreeByThreeBackupCluster.fully_replicated_topology(
            cluster, "docs", shard_count=1, fixed_topology=topology
        )

    lagging = snapshots[0]["merged_group_statuses"][0]
    lagging.update(leader_known=False, voter_set_known=False)
    assert observe() is None
    last = snapshots[2]
    for row, field, changed in (
        (last["tables"][0], "table_id", 8),
        (last["merged_group_statuses"][0], "healthy_voter_reports", 2),
        (last["merged_group_statuses"][0], "voter_count", 4),
        (last["ranges"][0], "group_id", 72),
        (last["placement_intents"][0]["record"], "local_node_id", 7),
    ):
        original = row[field]
        row[field] = changed
        with pytest.raises(AssertionError, match="docs"):
            observe()
        row[field] = original
    lagging.update(leader_known=data_backend == "raft", voter_set_known=True)
    assert observe() == topology


def test_cluster_restore_refreshes_physical_identity_before_topology(monkeypatch):
    response = SimpleNamespace(
        status_code=200,
        raise_for_status=lambda: None,
        json=lambda: {"table_id": 8},
    )
    monkeypatch.setattr(backups.requests, "get", lambda *_args, **_kwargs: response)
    cluster = _topology_cluster(
        data_api_urls=["http://data/db/v1"],
        table_ids={"docs": 7},
        metadata_snapshots=lambda: [
            _replicated_cluster_snapshot(table_id=8, groups=(81, 82, 83))
            for _ in range(3)
        ],
    )
    assert backups.ThreeByThreeBackupCluster.refresh_table_identity(cluster, "docs")
    assert cluster.table_ids["docs"] == 8
    assert backups.ThreeByThreeBackupCluster.fully_replicated_topology(
        cluster, "docs"
    ) == (8, {81, 82, 83})


@pytest.mark.parametrize(
    "case",
    [
        "document",
        "relational",
        "replaced",
        "stale",
        "no_timeline",
        "pending",
        "source_group",
        "other_groups",
        "missing_catalog",
        "missing_placement",
        "unhealthy",
    ],
)
def test_mixed_restore_requires_reserved_owner_and_every_catalog(monkeypatch, case):
    source = (7, {71, 72, 73})
    reserved = (8, {81, 82, 83})
    snapshots = [
        _replicated_cluster_snapshot(table_id=8, groups=(81, 82, 83)) for _ in range(3)
    ]
    snapshots[0]["status"] = {"metadata_raft_commit_index": 519}
    if case == "source_group":
        reserved = (8, {71, 82, 83})
    elif case == "other_groups":
        reserved = (8, {81, 82, 84})
    elif case == "missing_catalog":
        snapshots[1] = None
    elif case == "missing_placement":
        snapshots[1]["placement_intents"].pop()
    elif case == "unhealthy":
        snapshots[2]["merged_group_statuses"][1]["healthy_voter_reports"] = 2

    reads, probes = [], []

    def get(url, *, timeout):
        assert timeout == (1, 5)
        reads.append(url)
        # Gateway one is stale at first publication. The reserved target
        # can be visible through gateway two before its timeline is ready.
        table_id = 7 if len(reads) == 1 or case == "stale" else 8
        body = {"table_id": 9 if case == "replaced" else table_id}
        if case not in ("no_timeline", "relational"):
            body["statement_ready"] = len(reads) > 2 and case != "pending"
        return SimpleNamespace(
            status_code=200, raise_for_status=lambda: None, json=lambda: body
        )

    def metadata_snapshots(*, request_timeout_s, annotate_names):
        assert request_timeout_s == 3 and not annotate_names
        probes.append(cluster.table_ids["docs"])
        if case not in ("stale", "pending"):
            cluster.last_metadata_snapshots = snapshots
        return snapshots

    cluster = _topology_cluster(
        data_api_urls=["http://one", "http://two"],
        last_metadata_snapshots=[{"status": {"metadata_raft_commit_index": 367}}],
        table_ids={"docs": 7},
        metadata_snapshots=metadata_snapshots,
    )
    for name in ("refresh_table_identity", "fully_replicated_topology"):
        method = getattr(backups.ThreeByThreeBackupCluster, name)
        setattr(cluster, name, method.__get__(cluster))

    def wait(probe, *, timeout_s, interval_s):
        return probe() or probe()

    monkeypatch.setattr(backups, "wait_until", wait)
    publications = []
    monkeypatch.setattr(
        backups,
        "_restore_publication_observations",
        lambda owner, target: publications.append(target),
    )

    def observe():
        return backups._mixed_restore_topology(
            cluster,
            SimpleNamespace(get=get),
            "docs",
            source,
            reserved,
            document=case != "relational",
        )

    if case in ("document", "relational"):
        assert observe() == reserved
        assert probes == [8]
        assert len(reads) == (3 if case == "document" else 2)
    elif case in ("replaced", "no_timeline", "source_group", "other_groups"):
        with pytest.raises(AssertionError):
            observe()
        assert probes == ([8] if case == "other_groups" else [])
    else:
        with pytest.raises(pytest.fail.Exception, match="not ready") as failure:
            observe()
        if case in ("stale", "pending"):
            assert probes == ([7] if case == "stale" else [8])
            message = str(failure.value)
            assert "'commit': 519" in message and "'commit': 367" not in message
            assert "'present': True" in message and "'group': 81" in message
        else:
            assert probes == [8, 8]
    assert publications == (
        [8] if case in ("missing_catalog", "missing_placement", "unhealthy") else []
    )


def test_restore_publication_diagnostics_compare_local_views_without_retries(
    monkeypatch,
):
    from contextlib import nullcontext

    urls = [f"http://catalog-{n}" for n in range(4)]
    cluster = SimpleNamespace(
        metadata_admin_urls=urls,
        data_node_ids=(4, 5, 6),
        catalog_incarnation="original",
        _metadata_probe_executor=SimpleNamespace(map=map),
    )
    secret = "retained://private/location"
    calls = []

    def request(method, url, **options):
        assert options["allow_redirects"] is False and options["stream"] is True
        assert options["timeout"] == (0.5, 1.5)
        assert options["headers"]["X-Antfly-Routing-Remaining-Ms"] == "1200"
        assert options["headers"]["X-Antfly-Trusted-Principal"]
        base, path = url.split("/", 3)[2:]
        calls.append((base, path))
        value = {"metadata_incarnation": "original", "secret": secret}
        if path == "metadata/v1/catalog/routing-snapshot":
            assert method == "GET" and options["json"] is None
            value.update(catalog_revision=101, tables=[], ranges=[])
            if base == "catalog-2":
                raise requests.ReadTimeout(secret)
        elif path == "internal/v1/catalog/routing-token":
            assert method == "POST" and options["json"] == {}
            value.update(revision=105 if base == "catalog-0" else 101)
            if base == "catalog-2":
                value.update(metadata_incarnation=secret)
        else:
            assert path == "internal/v1/catalog/provisioning"
            assert method == "POST" and options["json"] == {"node_id": 4}
            value.update(
                node_id=4,
                catalog=dict(
                    jobs_json=[secret],
                    tables=[{"table_id": 8}, {"table_id": 9}],
                    ranges=[{"table_id": 8}] * 3,
                ),
            )

        def chunks(size):
            assert size == 64 * 1024
            if base == "catalog-2" and path.endswith("provisioning"):
                for _ in range(33):
                    yield bytes(size)
                pytest.fail("continued to read an oversized diagnostic body")
            yield json.dumps(value).encode()

        return nullcontext(SimpleNamespace(status_code=200, iter_content=chunks))

    monkeypatch.setattr(backups.requests, "request", request)
    result = backups._restore_publication_observations(cluster, 8)
    assert len(calls) == len(set(calls)) == 9
    assert result[0]["routing"] == {"revision": 101, "tables": 0, "ranges": 0}
    assert result[0]["cursor"] == {"revision": 105}
    assert result[1]["cursor"] == {"revision": 101}
    assert result[1]["private"] == {"jobs": 1, "tables": 1, "ranges": 3}
    assert result[2] == dict(
        routing="unavailable", cursor="wrong_incarnation", private="unavailable"
    )
    assert secret not in repr(result)


@pytest.mark.parametrize(
    "fault", [None, "roster", "unregistered", "root", "duplicate", "signature"]
)
def test_released_restore_enrolls_only_the_complete_original_roster(monkeypatch, fault):
    nodes = (4, 5, 6)
    released = {
        node: {"node_id": node, "root_incarnation": str(100 + node)} for node in nodes
    }
    calls = []

    def registered():
        calls.append("registered")
        return fault != "unregistered"

    def proof(node, incarnation):
        assert incarnation == "original"
        calls.append(("proof", node))
        identity = dict(released[node], pq_key_id=str(node))
        signature = "signed"
        if node == 6:
            if fault == "root":
                identity["root_incarnation"] = "changed"
            elif fault == "duplicate":
                identity["pq_key_id"] = "5"
            elif fault == "signature":
                signature = ""
        return {"identity": identity, "mldsa87": {"signature": signature}}

    def enroll(proof):
        calls.append(("enroll", proof["identity"]["node_id"]))

    monkeypatch.setattr(backups, "wait_until", lambda check, **_: check())
    cluster = SimpleNamespace(
        data_node_ids=(4, 5, 7) if fault == "roster" else nodes,
        catalog_incarnation="original",
        all_data_nodes_registered=registered,
        _store_root_proof=proof,
        _enroll_root_internally=enroll,
    )
    if fault:
        with pytest.raises(AssertionError):
            backups._enroll_released_restore_roots(cluster, released)
        assert not any(call[0] == "enroll" for call in calls)
        return
    result = backups._enroll_released_restore_roots(cluster, released)
    assert result == {n: dict(released[n], pq_key_id=str(n)) for n in nodes}
    assert calls == [
        "registered",
        *(("proof", n) for n in nodes),
        *(("enroll", n) for n in nodes),
    ]


def test_restore_topology_diagnostics_are_bounded_and_redacted():
    secret = "retained://private/path"
    snapshot = _replicated_cluster_snapshot()
    snapshot["tables"][0]["name"] = secret
    snapshot["stores"] = [
        {"node_id": 4, "endpoint": secret, "group_statuses": [{"group_id": 71}]}
    ] * 100
    snapshot["ranges"] *= 100
    snapshot["merged_group_statuses"][0]["voter_count"] = secret
    cluster = SimpleNamespace(
        last_metadata_snapshots=[snapshot] * 100,
        last_table_identity_observations=[dict(status=200, error=secret)] * 100,
    )
    observed = backups._restore_topology_observation(cluster, 7, {71, 72, 73})
    assert len(observed["public"]) == len(observed["catalogs"]) == 3
    first = observed["catalogs"][0]
    assert first["ranges"] == [71, 72, 73]
    assert first["groups"][0]["voters"] is None
    assert first["groups"][0]["reporting"] == [4, 4, 4]
    assert secret not in repr(observed) and len(repr(observed)) < 3000


def test_cluster_restore_identity_requires_a_successful_read():
    cluster = _topology_cluster(
        data_api_urls=[f"http://data-{i}/db/v1" for i in range(3)],
        table_ids={"docs": 7},
    )
    denied = requests.Response()
    denied.status_code = 403
    responses = iter(
        [
            requests.ReadTimeout(),
            SimpleNamespace(status_code=504),
            SimpleNamespace(status_code=404),
            requests.exceptions.SSLError(),
            denied,
        ]
    )

    def get(url, *, timeout):
        assert url.endswith("/tables/docs")
        assert timeout == (1.0, 5.0)
        response = next(responses)
        if isinstance(response, Exception):
            raise response
        return response

    refresh = backups.ThreeByThreeBackupCluster.refresh_table_identity
    session = SimpleNamespace(get=get)
    assert not refresh(cluster, "docs", session)
    observations = cluster.last_table_identity_observations
    assert observations[0]["error"] == "ReadTimeout"
    assert [item["status"] for item in observations[1:]] == [504, 404]
    with pytest.raises(requests.exceptions.SSLError):
        refresh(cluster, "docs", session)
    with pytest.raises(requests.HTTPError):
        refresh(cluster, "docs", session)
    assert cluster.table_ids["docs"] == 7


@pytest.mark.parametrize("data_backend", ["raft", "quepaxa"])
def test_cluster_replication_requires_the_table_even_with_a_cached_id(data_backend):
    snapshots = [_replicated_cluster_snapshot(groups=(71,)) for _ in range(3)]
    for snapshot in snapshots:
        snapshot["tables"][0]["name"] = "table:physical"
        snapshot["merged_group_statuses"][0].update(
            leader_known=data_backend == "raft", voter_set_known=True
        )
    cluster = _topology_cluster(
        data_backend=data_backend,
        repair_placements=True,
        metadata_snapshots=lambda: snapshots,
        table_ids={"docs": 7},
    )
    topology = backups.ThreeByThreeBackupCluster.fully_replicated_topology
    assert topology(cluster, "docs", shard_count=1) == (7, {71})
    # Placement intents, reports and even the ranges can remain visible
    # independently of the table definition on a divergent catalog voter.
    for tables in ([], [{"table_id": 8, "name": "docs"}]):
        snapshots[2]["tables"] = tables
        assert topology(cluster, "docs", shard_count=1) is None


def test_cluster_replication_returns_topology_without_a_second_probe():
    observations = iter(
        [[_replicated_cluster_snapshot() for _ in range(3)], [None] * 3]
    )
    cluster = _topology_cluster(
        metadata_snapshots=lambda: next(observations),
        table_ids={},
    )
    topology = backups.ThreeByThreeBackupCluster.fully_replicated_topology(
        cluster, "docs"
    )
    assert topology == (7, {71, 72, 73})
    # A later transient probe failure cannot invalidate the completed observation.
    assert (
        backups.ThreeByThreeBackupCluster.fully_replicated_topology(cluster, "docs")
        is None
    )
    assert topology == (7, {71, 72, 73})


@pytest.mark.parametrize(
    "defect", ["table_identity", "group_identity", "placement", "health", "missing"]
)
def test_cluster_replication_requires_matching_ready_topology_on_every_node(defect):
    snapshots = [_replicated_cluster_snapshot() for _ in range(3)]
    if defect == "table_identity":
        snapshots[2] = _replicated_cluster_snapshot(table_id=8)
    elif defect == "group_identity":
        snapshots[2] = _replicated_cluster_snapshot(groups=(81, 82, 83))
    elif defect == "placement":
        snapshots[2]["placement_intents"].pop()
    elif defect == "health":
        snapshots[2]["merged_group_statuses"][0]["healthy_voter_reports"] = 2
    else:
        snapshots[2] = None
    cluster = _topology_cluster(
        metadata_snapshots=lambda: snapshots,
        table_ids={},
    )
    assert (
        backups.ThreeByThreeBackupCluster.fully_replicated_topology(cluster, "docs")
        is None
    )


def test_startup_rejects_foreign_response_when_own_process_exits(monkeypatch):
    class Process:
        returncode = None

        def poll(self):
            return self.returncode

    process = Process()

    def foreign_response(*args, **kwargs):
        process.returncode = 1  # Our bind failed while another server answered.
        return SimpleNamespace(ok=True, status_code=200)

    monkeypatch.setattr(e2e_conftest.requests, "get", foreign_response)
    assert not e2e_conftest.wait_for_server(
        "http://127.0.0.1:12345", processes=[("server", process)], timeout=1
    )


def test_startup_requires_own_listener_acknowledgement(monkeypatch):
    calls = []
    bound = False

    def response(*args, **kwargs):
        calls.append(True)
        return SimpleNamespace(ok=True, status_code=200)

    monkeypatch.setattr(e2e_conftest.requests, "get", response)
    assert not e2e_conftest.wait_for_server(
        "http://127.0.0.1:12345", timeout=0.01, listener_ready=lambda: bound
    )
    assert not calls  # Never send test traffic to an unacknowledged listener.
    bound = True
    assert e2e_conftest.wait_for_server(
        "http://127.0.0.1:12345", timeout=1, listener_ready=lambda: bound
    )
    assert len(calls) == 2


def test_listener_startup_proof_excludes_previous_process_log(tmp_path):
    path = tmp_path / "server.log"
    message = "standalone public api listening on http://127.0.0.1:12345"
    path.write_text(message + "\n")
    offset = path.stat().st_size
    assert not e2e_conftest._log_contains_since(path, offset, message)
    with path.open("a") as log:
        log.write("new process starting\n" + message + "\n")
    assert e2e_conftest._log_contains_since(path, offset, message)


def test_scaling_readiness_rejects_process_exit_during_second_foreign_reply(
    monkeypatch,
):
    import test_scaling

    replies = [0]

    class Process:
        returncode = 1

        def poll(self):
            return 1 if replies[0] >= 2 else None

    def get(*args, **kwargs):
        replies[0] += 1
        return SimpleNamespace(ok=True)

    cluster = object.__new__(test_scaling.MultiNodeScalingCluster)
    cluster.data_proc_by_node_id = {101: Process()}
    cluster.startup_timeout = lambda value: value
    cluster.data_api_url_for_node = lambda node: "http://foreign/db/v1"
    cluster.debug_logs = lambda: "owned child lost the listener"
    monkeypatch.setattr(test_scaling.requests, "get", get)
    with pytest.raises(RuntimeError, match="exited before becoming ready"):
        cluster._wait_for_data_nodes_http(
            [{"id": 101}], public_api=True, max_timeout_s=2, label="Data API"
        )
    assert replies[0] == 2


def test_lake_readiness_allows_full_budget_after_bounded_probe_timeout(monkeypatch):
    import test_lake_row_identity as lake

    now = [0.0]
    monkeypatch.setattr(
        lake,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda seconds: now.__setitem__(0, now[0] + seconds),
        ),
    )
    query = {"full_text_search": {"match": "needle", "field": "body"}}
    queries = []

    def raw(method, path, body):
        assert (method, path) == ("POST", "/tables/docs/query")
        queries.append(body)
        if "timeout_ms" in body:
            now[0] += 1
            return SimpleNamespace(
                ok=False,
                status_code=504,
                text="bounded probe expired",
                json=lambda: {"code": "query_timeout", "retryable": True},
            )
        # A valid Debug query may need more than the readiness probe's second.
        now[0] += 2
        return SimpleNamespace(ok=True, status_code=200, text="ok")

    revisions = iter(["old", "new"])

    def indexes(method, path):
        assert (method, path) == ("GET", "/tables/docs/indexes")
        return [
            {
                "config": {"name": "text"},
                "status": {
                    "published_revision": next(revisions),
                    "readiness_state": "ready",
                    "milestones": {"queryable": {"reached": True}},
                },
            }
        ]

    assert (
        lake._wait_for_native_indexes_ready(
            raw, indexes, lambda: "", "docs", query, after="old"
        )
        == "new"
    )
    assert queries == [{**query, "timeout_ms": 1000}, query]
    assert "timeout_ms" not in query


@pytest.mark.parametrize("ready", [False, True])
def test_constraint_poll_gateway_timeouts_preserve_outer_budget(monkeypatch, ready):
    import test_backup_restore as backup

    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        backup,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    calls = []

    def get(url, *, timeout):
        calls.append(timeout)
        clock.now += min(timeout, 0.5)
        response = requests.Response()
        response.status_code = 200 if ready and len(calls) > 1 else 504
        response._content = (
            b'{"state":"enforced"}'
            if response.status_code == 200
            else b'{"error":"constraint status deadline exceeded"}'
        )
        return response

    assert (
        backup._wait_for_constraints_enforced(
            SimpleNamespace(get=get), "http://localhost/db/v1", "docs", timeout_s=3.0
        )
        is ready
    )
    assert len(calls) >= 2
    assert all(0 < timeout <= 3 for timeout in calls)
    assert clock.now <= 3


@pytest.mark.parametrize("status", [401, 500, 504])
def test_resolution_gateway_timeout_retry_requires_read_only_poll(status):
    from test_resolution import _transient_poll_error

    response = requests.Response()
    response.status_code = status
    error = requests.HTTPError(response=response)
    assert not _transient_poll_error(error)
    assert _transient_poll_error(error, read_only=True) is (status == 504)


@pytest.mark.parametrize("outcome", ["acknowledged", "unknown", "transport_failure"])
@pytest.mark.parametrize("superseded", [False, True])
def test_root_enrollment_observes_exact_identity_without_replaying(
    monkeypatch, outcome, superseded
):
    import store_root_fixture

    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    identity = {
        "node_id": 4,
        "store_id": 4,
        "root_incarnation": "123",
        "public_key": "ab" * 32,
        "metadata_incarnation": "incarnation",
    }
    proof = {"identity": identity, "signature": "cd" * 64}
    writes = []
    reads = []

    def response(status, body):
        import json

        result = requests.Response()
        result.status_code = status
        result._content = json.dumps(body).encode()
        return result

    def post(url, **kwargs):
        if url.endswith("/enrollment-status"):
            return get(url, **kwargs)
        writes.append((url, kwargs))
        assert kwargs["json"] == proof
        if superseded and len(writes) == 1:
            result = response(503, "MetadataMutationNotApplied")
            result.headers["X-Antfly-Raft-Mutation-Outcome"] = "not-applied-v1"
            return result
        if outcome == "acknowledged":
            return response(200, identity)
        if outcome == "transport_failure":
            raise requests.ReadTimeout("reply lost after commit")
        return response(503, {"error": "MetadataMutationOutcomeUnknown"})

    def get(url, **kwargs):
        reads.append((url, kwargs))
        assert kwargs["json"] == identity
        return response(404, {}) if len(reads) == 1 else response(200, identity)

    store_root_fixture.enroll_store_root_once(
        SimpleNamespace(post=post, get=get), "http://metadata/db/v1", proof, timeout_s=3
    )
    assert len(writes) == (2 if superseded else 1)
    assert len(reads) == 2
    assert clock.now <= 3


@pytest.mark.parametrize("decision", [200, 401, 403, 409])
def test_root_enrollment_status_shares_one_deadline_across_gateways(
    monkeypatch, decision
):
    import store_root_fixture
    import urllib3.util.timeout

    clock = SimpleNamespace(now=0.0)
    timer = SimpleNamespace(
        monotonic=lambda: clock.now,
        sleep=lambda delay: setattr(clock, "now", clock.now + delay),
    )
    monkeypatch.setattr(store_root_fixture, "time", timer)
    monkeypatch.setattr(urllib3.util.timeout, "time", timer)
    identity = {"node_id": 5}
    proof = {"identity": identity, "signature": "private"}
    routes = [f"http://gateway:{port}/db/v1" for port in range(1111, 1117)]
    calls = []

    def resolve(remaining):
        assert remaining == 30 - clock.now
        return routes[len(calls)]

    def post(url, *, json, timeout, allow_redirects, **kwargs):
        calls.append(url)
        assert allow_redirects is False
        if len(calls) == 1:
            assert json == proof and timeout == 5
            clock.now += timeout
            raise requests.ReadTimeout("unconfirmed enrollment")

        assert json == identity
        assert timeout.total == 30 - clock.now
        assert timeout.connect_timeout == 5
        timeout.start_connect()
        clock.now += 0.25
        if len(calls) == 2:
            assert timeout.read_timeout == 13
            clock.now += timeout.read_timeout
            raise requests.ReadTimeout("slow gateway")
        assert timeout.read_timeout == pytest.approx(30 - clock.now)
        reply = requests.Response()
        reply.status_code = (503, 504, 404, decision)[len(calls) - 3]
        reply._content = b'{"node_id":5}'
        if len(calls) == len(routes):
            clock.now += 10
        return reply

    def enroll():
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post), None, proof, resolve_api_url=resolve
        )

    if decision == 200:
        enroll()
    else:
        with pytest.raises(AssertionError, match=f"status@1116={decision}"):
            enroll()
    assert calls == [routes[0] + "/store-roots/enroll"] + [
        route + "/store-roots/enrollment-status" for route in routes[1:]
    ]
    assert clock.now < 30


@pytest.mark.parametrize(
    "status, body",
    [
        (401, b"enrollment rejected"),
        (409, b"enrollment rejected"),
        (503, b"MetadataMutationNotApplied"),
    ],
)
def test_root_enrollment_requires_a_retryable_outcome_marker(status, body):
    import store_root_fixture

    response = requests.Response()
    response.status_code = status
    response._content = body
    response.url = "http://metadata/db/v1/store-roots/enroll"
    response.request = requests.Request("POST", response.url).prepare()
    writes = []

    def post(*args, **kwargs):
        writes.append(args)
        return response

    def get(*args, **kwargs):
        pytest.fail("permanent enrollment rejection must not be polled")

    with pytest.raises((requests.HTTPError, AssertionError)):
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post, get=get),
            "http://metadata/db/v1",
            {"identity": {}},
        )
    assert len(writes) == 1


@pytest.mark.parametrize("phase", ["enroll", "enrollment-status"])
@pytest.mark.parametrize("status", [202, 307, 308])
def test_root_enrollment_requires_direct_completed_receipts(phase, status):
    import store_root_fixture

    identity = {"node_id": 4}
    calls = []

    def post(url, **kwargs):
        assert kwargs["allow_redirects"] is False
        operation = url.rsplit("/", 1)[1]
        calls.append(operation)
        assert len(calls) <= 2
        response = requests.Response()
        response.status_code = status if operation == phase else 200
        # Matching bytes alone must not make an interim or redirected
        # response count as confirmation of the original enrollment.
        response._content = b'{"node_id":4}'
        return response

    with pytest.raises(AssertionError):
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post),
            "http://metadata/db/v1",
            {"identity": identity},
            timeout_s=1,
        )
    assert calls == (["enroll"] if phase == "enroll" else ["enroll", phase])


def test_root_enrollment_records_only_known_status_failures(monkeypatch):
    import store_root_fixture

    now = [0.0]
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        ),
    )
    replies = [
        b'{"code":"MetadataMutationOutcomeUnknown","message":"private"}',
        b"NotLeader",
        b"NotLeader",
        b"private",
    ]
    calls = []

    def post(url, **kwargs):
        calls.append(url.rsplit("/", 1)[1])
        response = requests.Response()
        response.status_code = 503
        response.headers["X-Antfly-Raft-Mutation-Outcome"] = "private"
        response._content = replies.pop(0)
        if not replies:
            now[0] += kwargs["timeout"].total
        return response

    with pytest.raises(AssertionError) as exc:
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post),
            "http://metadata:1122/db/v1",
            {"identity": {"node_id": 4}},
            timeout_s=1,
        )
    assert calls == ["enroll"] + ["enrollment-status"] * 3
    assert "enroll@1122=503/MetadataMutationOutcomeUnknown" in str(exc.value)
    assert "status@1122=503/NotLeader (2 times" in str(exc.value)
    assert "private" not in str(exc.value)


def test_root_enrollment_reports_both_phases_without_disclosing_the_proof(monkeypatch):
    import store_root_fixture

    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    calls = []

    def post(url, **kwargs):
        calls.append(url)
        if url.endswith("/enroll"):
            response = requests.Response()
            response.status_code = 503
            response.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
            response._content = b'{"error":"MetadataMutationOutcomeUnknown"}'
            return response
        clock.now += kwargs["timeout"].total
        raise requests.ReadTimeout("sensitive details")

    with pytest.raises(AssertionError) as exc:
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post),
            "http://user:sensitive@metadata:1122/db/v1",
            {"identity": {"node_id": 7}, "signature": "sensitive"},
            timeout_s=1,
        )
    assert len(calls) == 2
    message = str(exc.value)
    assert "node=7" in message
    assert "0.00s enroll@1122=503/unknown-v1" in message
    assert "1.00s status@1122=ReadTimeout" in message
    assert "sensitive" not in message


def test_standalone_process_observer_runs_before_initial_and_recovery_readiness(
    tmp_path, monkeypatch
):
    events = []
    processes = []
    server = object.__new__(e2e_conftest.StandaloneAntflyServer)
    server.binary = "/unused/antfly"
    server.host, server.port = "127.0.0.1", 12345
    server.root = tmp_path
    server.config_path = None
    server.inference_host_budget_mb = None
    server.storage_engine = None
    server.on_first_ready = None
    server.pgwire_port = server.health_port = None
    server.url = server.api_url = "http://127.0.0.1:12345"
    server.log_path = tmp_path / "server.log"
    server.log_path.touch()
    server.port_reservations = SimpleNamespace(
        handoff_to=lambda _ports, launch: launch()
    )
    server._poll_metadata_admin_url = lambda: ""
    server.on_process_started = lambda proc: events.append((proc.pid, "observe"))

    def launch(*_args, **_kwargs):
        process = SimpleNamespace(pid=len(processes) + 1)
        processes.append(process)
        events.append((process.pid, "launch"))
        return process

    def ready(*_args, **_kwargs):
        assert events[-1] == (server.proc.pid, "observe")
        events.append((server.proc.pid, "ready"))
        return True

    monkeypatch.setattr(
        e2e_conftest, "_standalone_stateful_command", lambda *_args, **_kwargs: []
    )
    monkeypatch.setattr(e2e_conftest.subprocess, "Popen", launch)
    monkeypatch.setattr(e2e_conftest, "wait_for_server", ready)
    with server.log_path.open("w") as log:
        server.log_file = log
        server._start_process(truncate_logs=False)
        server._start_process(truncate_logs=False)
    assert events == [
        (1, "launch"),
        (1, "observe"),
        (1, "ready"),
        (2, "launch"),
        (2, "observe"),
        (2, "ready"),
    ]


@pytest.mark.parametrize("diagnostics_fail", [False, True])
def test_startup_failure_captures_diagnostics_before_cleanup_and_preserves_error(
    tmp_path, diagnostics_fail
):
    server = object.__new__(e2e_conftest.StandaloneAntflyServer)
    server.root = tmp_path
    server.log_path = tmp_path / "server.log"
    server.log_path.write_text("startup failure details")
    events = []
    primary = RuntimeError("startup failed")

    def launch(**_kwargs):
        raise primary

    def capture(value):
        events.append("capture")
        assert value.log_path.read_text() == "startup failure details"
        if diagnostics_fail:
            raise OSError("diagnostic disk full")

    def stop(**kwargs):
        events.append("stop")
        assert kwargs["test_failed"]
        server.log_path.unlink()
        if diagnostics_fail:
            raise OSError("cleanup failed")

    server._launch_process = launch
    server.on_startup_failed = capture
    server.stop = stop
    with pytest.raises(RuntimeError) as caught:
        server._start_process(truncate_logs=False)
    assert caught.value is primary
    assert events == ["capture", "stop"]
    if diagnostics_fail:
        assert len(primary.__notes__) == 2


@pytest.mark.parametrize("failure_at", ["observer", "readiness"])
def test_launch_failure_reaches_diagnostic_hook_before_log_is_deleted(
    tmp_path, monkeypatch, failure_at
):
    server = object.__new__(e2e_conftest.StandaloneAntflyServer)
    server.binary = "/unused/antfly"
    server.host, server.port = "127.0.0.1", 12345
    server.root = tmp_path
    server.config_path = None
    server.inference_host_budget_mb = None
    server.storage_engine = None
    server.on_first_ready = None
    server.pgwire_port = server.health_port = None
    server.url = server.api_url = "http://127.0.0.1:12345"
    server.log_path = tmp_path / "server.log"
    server.log_path.write_text("complete launch diagnostics")
    server.port_reservations = SimpleNamespace(handoff_to=lambda _ports, fn: fn())
    captured, stopped = [], []

    def observe(_proc):
        if failure_at == "observer":
            raise RuntimeError("process observer failed")

    def capture(value):
        captured.append(value.log_path.read_text())

    def stop(**_kwargs):
        stopped.append(True)
        server.log_file.close()
        server.log_path.unlink()

    server.on_process_started = observe
    server.on_startup_failed = capture
    server.stop = stop
    monkeypatch.setattr(
        e2e_conftest, "_standalone_stateful_command", lambda *_a, **_k: []
    )
    monkeypatch.setattr(
        e2e_conftest.subprocess, "Popen", lambda *_a, **_k: SimpleNamespace(pid=123)
    )
    monkeypatch.setattr(e2e_conftest, "wait_for_server", lambda *_a, **_k: False)
    expected = (
        "process observer failed" if failure_at == "observer" else "failed to start"
    )
    with server.log_path.open("a") as server.log_file:
        with pytest.raises(RuntimeError, match=expected):
            server._start_process(truncate_logs=False)
    assert captured == ["complete launch diagnostics"]
    assert stopped == [True]


def test_root_enrollment_observation_follows_leader_without_replaying(monkeypatch):
    import json
    import store_root_fixture

    now = [0.0]
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        ),
    )
    identity = {"node_id": 4}
    writes, reads, budgets = [], [], []

    def resolve(remaining):
        budgets.append(remaining)
        now[0] += 0.05
        # The first status still reaches the old leader; the next follows its successor.
        return "http://old/db/v1" if len(budgets) <= 2 else "http://new/db/v1"

    def post(url, **kwargs):
        timeout = kwargs["timeout"]
        result = requests.Response()
        if url.endswith("/enroll"):
            assert 0 < timeout <= 1 - now[0]
            writes.append(url)
            result.status_code = 503
            result._content = json.dumps(
                {"error": "MetadataMutationOutcomeUnknown"}
            ).encode()
        else:
            assert 0 < timeout.connect_timeout == timeout.total <= 1 - now[0]
            reads.append(url)
            assert kwargs["json"] == identity
            result.status_code = 503 if len(reads) == 1 else 200
            result._content = (
                b"NotLeader" if len(reads) == 1 else json.dumps(identity).encode()
            )
        return result

    store_root_fixture.enroll_store_root_once(
        SimpleNamespace(post=post),
        "http://unused/db/v1",
        {"identity": identity},
        timeout_s=1,
        resolve_api_url=resolve,
    )
    assert writes == ["http://old/db/v1/store-roots/enroll"]
    assert reads == [
        "http://old/db/v1/store-roots/enrollment-status",
        "http://new/db/v1/store-roots/enrollment-status",
    ]
    assert len(budgets) == 3 and now[0] < 1


def test_root_enrollment_discovery_consumes_the_shared_deadline(monkeypatch):
    import store_root_fixture

    now = [0.0]
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        ),
    )

    def resolve(remaining):
        assert remaining == 1
        now[0] = 1
        return "http://leader/db/v1"

    def post(*args, **kwargs):
        pytest.fail("discovery exhausted the budget before mutation submission")

    with pytest.raises(AssertionError, match="route unavailable"):
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post),
            "http://unused/db/v1",
            {"identity": {}},
            timeout_s=1,
            resolve_api_url=resolve,
        )


@pytest.mark.parametrize("uncertain", [False, True])
def test_root_enrollment_rejects_late_success(monkeypatch, uncertain):
    import json
    import store_root_fixture

    now = [0.0]
    monkeypatch.setattr(
        store_root_fixture,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        ),
    )
    calls = []
    identity = {"node_id": 4}

    def post(url, **kwargs):
        calls.append(url)
        result = requests.Response()
        if uncertain and len(calls) == 1:
            result.status_code = 503
            result._content = b'{"error":"MetadataMutationOutcomeUnknown"}'
        else:
            now[0] = 2
            result.status_code = 200
            result._content = json.dumps(identity).encode()
        return result

    with pytest.raises(AssertionError, match="exceeded deadline"):
        store_root_fixture.enroll_store_root_once(
            SimpleNamespace(post=post),
            "http://metadata/db/v1",
            {"identity": identity},
            timeout_s=1,
        )
    assert sum(url.endswith("/enroll") for url in calls) == 1
