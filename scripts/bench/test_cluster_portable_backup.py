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

import base64
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
from contextlib import contextmanager, nullcontext
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

import cluster_portable_backup as bench
import verify_cluster_portable_backup as review
from cluster_portable_backup import seed_identified_batch


def inspection(encrypted):
    protection = None
    if encrypted:
        protection = {
            "ciphertext_sha256": "b" * 64,
            "ciphertext_size_bytes": 8192,
            "cipher": "aes256-gcm",
            "envelope_cipher": "aes256-gcm",
            "wrapping_key_id": "wrapping",
            "stream_id": "c" * 32,
            "key_dependency": {
                "version": 1,
                "role": "backup_stream",
                "member": "c" * 32,
                "key_reference": "wrapping",
                "key_version": None,
                "scope": "antfly/backup-stream-key/v1",
                "revision": 1,
                "cipher": "aes256-gcm",
                "recovery": "restore_and_read",
            },
        }
    return {
        "source": {
            "format": "portable",
            "size_bytes": 4096,
            "sha256": "a" * 64,
            "archive_protection": protection,
        },
        "inventory": {"shards": 3, "documents": 64},
        "completeness": {"scan_complete": True, "counts_complete": True},
    }


def test_paired_exports_share_a_bundle_and_only_afe_attests_encryption():
    bundle, clear = bench.checked_inspection(
        inspection(False), "afb", 64, 4096, "a" * 64, None
    )
    encrypted_bundle, wrapped = bench.checked_inspection(
        inspection(True), "afe", 64, 8192, "b" * 64, bundle
    )
    assert bundle == encrypted_bundle == ("a" * 64, 4096)
    assert clear["bundle_sha256"] == wrapped["bundle_sha256"]
    assert clear["archive_sha256"] != wrapped["archive_sha256"]
    assert "archive_cipher" not in clear
    assert wrapped["archive_cipher"] == "aes256-gcm"
    assert wrapped["stream_id"] == "c" * 32
    with pytest.raises(ValueError, match="exported AFB"):
        bench.checked_inspection(inspection(False), "afb", 64, 4096, "d" * 64, None)


@pytest.mark.parametrize(
    ("section", "field", "bad"),
    [
        ("source", "format", "native"),
        ("source", "sha256", "d" * 64),
        ("source", "size_bytes", 512),
        ("source", "archive_protection", None),
        ("inventory", "documents", 63),
        ("inventory", "shards", 2),
        ("completeness", "scan_complete", False),
        ("completeness", "counts_complete", False),
        ("archive_protection", "ciphertext_sha256", "a" * 64),
        ("archive_protection", "ciphertext_size_bytes", 4096),
        ("archive_protection", "cipher", "unknown"),
        ("archive_protection", "envelope_cipher", "unknown"),
        ("archive_protection", "stream_id", "d" * 32),
        ("archive_protection", "wrapping_key_id", "other"),
        ("archive_protection", "key_dependency", None),
    ],
)
def test_refuse_unbound_or_incomplete_archive(section, field, bad):
    report = inspection(True)
    obj = report["source"] if section == "archive_protection" else report
    obj[section][field] = bad
    with pytest.raises(ValueError):
        bench.checked_inspection(report, "afe", 64, 8192, "b" * 64, ("a" * 64, 4096))


def test_fixture_identity_includes_canary_and_key():
    def identity(documents):
        digest = hashlib.sha256()
        bench.update_fixture_digest(digest, documents)
        return digest.hexdigest()

    rows = {"a": {"value": 1}, "b": {"protection_canary": "marker", "value": 2}}
    digest = identity(rows)
    assert digest == identity(dict(reversed(rows.items())))
    rows["b"]["protection_canary"] = "changed"
    assert digest != identity(rows)
    rows["b"]["protection_canary"] = "marker"
    rows["c"] = rows.pop("b")
    assert digest != identity(rows)


@pytest.mark.parametrize("rows", [3, 4, 5, 6, 7, 8, 51, 52, 53])
def test_batched_seed_and_voter_reads_match_original_fixture(monkeypatch, rows):
    # Preserve historical comparison with the complete in-memory fixture.
    data = random.Random(1)
    expected = {}
    for index in range(rows):
        key = f"{'08z'[index % 3]}:row-{index:08x}"
        expected[key] = {"value": base64.b64encode(data.randbytes(7)).decode()}
        if index < 3:
            expected[key]["protection_canary"] = hashlib.sha256(
                f"restore benchmark canary {key}".encode()
            ).hexdigest()
    original = hashlib.sha256()
    for key in sorted(expected):
        row = json.dumps([key, expected[key]], sort_keys=True, separators=(",", ":"))
        original.update(row.encode() + b"\n")

    fixture = bench.Fixture(rows, 7)
    ranges = [
        {"group_id": 3, "start_key": "b", "end_key": None},
        {"group_id": 5, "start_key": "", "end_key": "4"},
        {"group_id": 2, "start_key": "4", "end_key": "b"},
    ]
    shards = list(fixture.shards(ranges))
    assert [group for group, _ in shards] == [5, 2, 3]
    digest = hashlib.sha256()
    for shard, (_, size) in enumerate(shards):
        keys = []
        for batch in fixture.batches(shard=shard):
            assert 0 < len(batch) <= 16
            bench.update_fixture_digest(digest, batch)
            keys.extend(batch)
        assert len(keys) == size
        assert keys == list(expected)[shard::3]
    assert digest.hexdigest() == original.hexdigest()

    # Force small batches. The shared group-local checker needs all three
    # shards in each call, even if the final round has only one row.
    monkeypatch.setattr(bench, "VERIFY_BATCH_BYTES", 21)
    read = Mock()
    monkeypatch.setattr(bench, "_assert_group_local_rows", read)
    fixture.verify("cluster", "topology")
    verified = []
    for call in read.call_args_list:
        cluster, topology, batch = call.args
        assert (cluster, topology) == ("cluster", "topology")
        assert 3 <= len(batch) <= 5
        assert {key[0] for key in batch} == set("08z")
        verified.extend(batch.items())
    assert verified == list(expected.items())


def test_batched_seed_generates_only_one_batch_before_first_write(monkeypatch):
    generator = Mock(wraps=random.Random(1))
    monkeypatch.setattr(bench.random, "Random", lambda _: generator)
    fixture = bench.Fixture(100, 65536)
    assert len(next(fixture.batches(shard=0))) == 4
    # One interleaved stream, through indexes 0, 3, 6 and 9.
    assert generator.randbytes.call_count == 10


def test_verification_also_bounds_tiny_row_objects():
    fixture = bench.Fixture(8192, 1)
    assert len(next(fixture.batches())) == 1023


def test_cluster_rejects_changed_executable_before_launch(tmp_path, monkeypatch):
    binary = tmp_path / "binary"
    binary.write_bytes(b"initial")

    def replace(path):
        path.write_bytes(b"replacement")
        return "a" * 64

    monkeypatch.setattr(bench, "archive_sha256", replace)
    with pytest.raises(ValueError, match="executable changed"):
        bench.run(SimpleNamespace(binary=binary), tmp_path, {})


def test_report_preserves_trial_settings_on_interruption(tmp_path, monkeypatch):
    binary = tmp_path / "binary"
    binary.write_bytes(b"fixture")
    args = SimpleNamespace(
        binary=binary,
        backend="quepaxa",
        protect_replicas=True,
        rows=12,
        value_bytes=1024,
        trials=3,
        first_archive="afe",
        scratchless_plaintext=True,
        backup_deadline_seconds=300,
        restore_wait_seconds=600,
        exercise_restore_owner_handoff=False,
        identified_seed=True,
    )
    monkeypatch.setattr(
        bench, "running_cluster", Mock(side_effect=RuntimeError("interrupted"))
    )
    report = {}
    with pytest.raises(RuntimeError, match="interrupted"):
        bench.run(args, tmp_path, report)
    assert report["trials"] == 3
    assert report["first_archive"] == "afe"
    assert report["scratchless_plaintext"] is True
    assert report["raw_value_bytes"] == 12 * 1024
    assert report["server_rss_poll_interval_seconds"] == 0.25


@pytest.fixture
def rss_cluster():
    return SimpleNamespace(
        metadata_procs=[SimpleNamespace(pid=1)],
        data_procs=[SimpleNamespace(pid=2)],
        data_node_ids=[4],
        assert_processes_alive=Mock(),
    )


def test_server_rss_tracks_each_process_and_simultaneous_peak(monkeypatch, rss_cluster):
    monkeypatch.setattr(
        bench, "Event", lambda: Mock(wait=Mock(side_effect=[False, True]))
    )
    ps = Mock(side_effect=["1 10\n2 20\n", "2 15\n1 50\n", "1 5\n2 55\n"])
    monkeypatch.setattr(subprocess, "check_output", ps)
    with bench.sample_server_rss(rss_cluster) as rss:
        pass
    rss_cluster.assert_processes_alive.assert_called_once()
    ps.assert_called_with(
        ["ps", "-o", "pid=", "-o", "rss=", "-p", "1,2"], text=True, timeout=5
    )
    assert rss == {
        "server_rss_start_bytes": 30 * 1024,
        "server_rss_sampled_peak_bytes": 65 * 1024,
        "server_rss_samples": 3,
        "server_rss_by_process": {
            "metadata-1": {
                "start_bytes": 10 * 1024,
                "sampled_peak_bytes": 50 * 1024,
                "at_server_peak_bytes": 50 * 1024,
            },
            "data-4": {
                "start_bytes": 20 * 1024,
                "sampled_peak_bytes": 55 * 1024,
                "at_server_peak_bytes": 15 * 1024,
            },
        },
    }


@pytest.mark.parametrize(
    ("sample", "error"),
    [
        ("1 10\n", "missing server RSS"),
        ("2 10\n2 20\n", "unexpected or duplicate"),
        ("1 10\n3 20\n", "unexpected or duplicate"),
        ("1 10\n2 0\n", "invalid benchmark byte count"),
    ],
)
def test_server_rss_requires_all_voters_at_exit(
    monkeypatch, rss_cluster, sample, error
):
    monkeypatch.setattr(bench, "Event", lambda: Mock(wait=lambda _: True))
    monkeypatch.setattr(
        subprocess, "check_output", Mock(side_effect=["1 10\n2 20\n", sample])
    )
    with pytest.raises(ValueError, match=error):
        with bench.sample_server_rss(rss_cluster):
            pass


def test_cold_server_rss_tracks_restarted_voters_without_polling_reaped_pids(
    monkeypatch, rss_cluster
):
    from threading import Event

    rss_cluster.data_node_ids = [4, 5]
    rss_cluster.data_procs = [
        SimpleNamespace(pid=pid, poll=lambda: -9) for pid in (2, 3)
    ]
    first = Event()
    sampled = Event()
    final = Event()

    class Schedule:
        def wait(self, timeout):
            assert timeout == bench.SERVER_RSS_INTERVAL_SECONDS
            if not first.is_set():
                rss_cluster.data_procs[0] = SimpleNamespace(pid=4)
                first.set()
                return False
            sampled.set()
            assert final.wait(5)
            return True

        def set(self):
            final.set()

    monkeypatch.setattr(bench, "Event", Schedule)
    ps = Mock(side_effect=["1 20\n", "1 30\n4 70\n", "1 12\n4 31\n5 35\n"])
    monkeypatch.setattr(subprocess, "check_output", ps)
    with bench.sample_server_rss(rss_cluster, restarting_data=True) as rss:
        assert sampled.wait(5)
        rss_cluster.data_procs[1] = SimpleNamespace(pid=5)
    assert [call.args[0][-1] for call in ps.call_args_list] == ["1", "1,4", "1,4,5"]
    assert rss["server_rss_samples"] == 3
    assert rss["server_rss_full_samples"] == 1
    assert rss["server_rss_start_bytes"] == 20 * 1024
    assert rss["server_rss_sampled_peak_bytes"] == 100 * 1024
    assert rss["server_rss_by_process"]["data-5"] == {
        "start_bytes": 0,
        "sampled_peak_bytes": 35 * 1024,
        "at_server_peak_bytes": 0,
    }


def test_cold_rss_requires_a_stopped_then_restarted_roster(monkeypatch, rss_cluster):
    monkeypatch.setattr(subprocess, "check_output", Mock(return_value="1 20\n"))
    rss_cluster.data_procs[0].poll = lambda: None
    with pytest.raises(ValueError, match="requires stopped"):
        with bench.sample_server_rss(rss_cluster, restarting_data=True):
            pass
    rss_cluster.data_procs[0].poll = lambda: -9
    with pytest.raises(ValueError, match="missing restarted"):
        with bench.sample_server_rss(rss_cluster, restarting_data=True):
            pass


def response(status, body):
    result = requests.Response()
    result.status_code = status
    result._content = body.encode()
    return result


@pytest.fixture
def cluster():
    return SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://first-fixture", "http://second-fixture"],
    )


@pytest.mark.parametrize(
    "interrupted",
    [
        requests.ConnectionError("response lost"),
        response(503, "DeadlineExceeded"),
        response(409, "write outcome unknown"),
        response(500, '{"error":"Timeout","message":"batch failed"}'),
        response(500, '{"error":"DeadlineExceeded","message":"batch failed"}'),
    ],
)
def test_identified_seed_retries_keep_the_identity_and_body(
    cluster, monkeypatch, interrupted
):
    monkeypatch.setattr("cluster_portable_backup.time.sleep", lambda _: None)
    committed = response(201, '{"status":"committed","inserted":2}')
    session = SimpleNamespace(post=Mock(side_effect=[interrupted, committed]))
    documents = {"a": {"value": 1}, "b": {"value": 2}}

    assert seed_identified_batch(cluster, session, "source", 17, 32, documents) == 1
    assert session.post.call_count == 2
    for coordinator, call in zip(
        cluster.data_api_urls, session.post.call_args_list, strict=True
    ):
        assert call.args == (f"{coordinator}/tables/source/batch",)
        assert call.kwargs["headers"] == {
            "Idempotency-Key": "17:portable-benchmark-seed-32"
        }
        assert call.kwargs["json"] == {"sync_level": "write", "inserts": documents}


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (
            response(409, "Idempotency-Key was already used for a different batch"),
            "already used for a different batch",
        ),
        (
            response(500, '{"error":"InternalFailure","message":"batch failed"}'),
            "InternalFailure",
        ),
    ],
)
def test_identified_seed_surfaces_permanent_failures(cluster, failure, message):
    session = SimpleNamespace(post=Mock(return_value=failure))
    with pytest.raises(RuntimeError, match=message):
        seed_identified_batch(cluster, session, "source", 17, 32, {"a": {"value": 1}})
    assert session.post.call_count == 1


def restore(tmp_path, receipt, backend="quepaxa", *, mode="afe"):
    return bench.measure_restore(
        SimpleNamespace(binary="antfly", restore_wait_seconds=30),
        SimpleNamespace(backend=backend),
        "http://first",
        tmp_path / f"copy.{mode}",
        tmp_path / "scratch",
        ["--keyring", tmp_path / "archive.key"] if mode == "afe" else [],
        tmp_path / "repository",
        "restored",
        receipt,
    )


# Pin the catalog middleware's wire response independently of the matcher.
WORKER_REJECTION = b'API error 503: {"error":"metadata worker unavailable"}'
STAGED_MANIFEST = b'{ "backup_id": "paired", "table_name": "restored" }\n'
MANIFEST_PIN = hashlib.sha256(STAGED_MANIFEST).hexdigest()


def stage_manifest(repository):
    repository.mkdir()
    path = repository / "paired-metadata.json"
    path.write_bytes(STAGED_MANIFEST)
    return path


@pytest.mark.parametrize("mode", ["afe", "afb"])
def test_restore_owner_handoff_reuses_staged_input(tmp_path, monkeypatch, mode):
    calls = []

    def run(binary, *args, stdout, stderr, attempts):
        calls.append(args)
        attempts.append(
            {"cpu_seconds": 1, "peak_rss_bytes": 10 if len(calls) == 1 else 5}
        )
        if len(calls) == 1:
            stage_manifest(tmp_path / "repository")
            stderr.write(WORKER_REJECTION + b"\n")
            raise subprocess.CalledProcessError(1, binary)
        stdout.write(b'{"job_id":"12"}')
        return attempts[-1]

    # The second CLI's own duration would exclude time spent finding the owner.
    monkeypatch.setattr(
        bench, "time", SimpleNamespace(monotonic=Mock(side_effect=[10.0, 17.5]))
    )
    monkeypatch.setattr(bench, "measure_cli", run)
    monkeypatch.setattr(bench, "coordinator_url", lambda *a, **kw: "http://second")
    receipt = BytesIO()
    cost = restore(tmp_path, receipt, mode=mode)
    first, second = calls
    assert first[first.index("--input") + 1] == tmp_path / f"copy.{mode}"
    assert ("--keyring" in first) == (mode == "afe")
    assert not {"--input", "--keyring", "--staging-dir"}.intersection(second)
    assert second[1:3] == ("--table-manifest-sha256", MANIFEST_PIN)
    assert first[first.index("--backup-id") : -1] == second[3:-1]
    assert second[second.index("--idempotency-key") + 1] == "paired-restore"
    assert second[second.index("--wait") : -2] == ("--wait", "--wait-timeout", 30)
    assert second[-1] == "http://second"
    assert receipt.getvalue() == b'{"job_id":"12"}'
    assert cost["admission_retries"] == 1
    assert cost["seconds"] == 7.5
    assert cost["cpu_seconds"] == 2
    assert cost["peak_rss_bytes"] == 10


@pytest.mark.parametrize(
    "message,receipt,backend,exit_code,count",
    [
        (WORKER_REJECTION, b'{"job_id":"42"}', "quepaxa", 1, 1),
        (WORKER_REJECTION, b'{"job_id":', "quepaxa", 1, 1),
        (WORKER_REJECTION, b"", "raft", 1, 1),
        (WORKER_REJECTION, b"", "quepaxa", 2, 1),
        (b"error: RestoreWaitTimeout\n" + WORKER_REJECTION, b"", "quepaxa", 1, 1),
        (WORKER_REJECTION + b" (unknown outcome)", b"", "quepaxa", 1, 1),
        (
            b'API error 503: {"error":"metadata restore owner unavailable"}',
            b"",
            "quepaxa",
            1,
            1,
        ),
        (
            b'API error 503: {"error":"metadata authority unavailable"}',
            b"",
            "quepaxa",
            1,
            1,
        ),
        (
            b'error: request failed with HTTP 503: {"error":"metadata worker unavailable"}',
            b"",
            "quepaxa",
            1,
            1,
        ),
        (b'API error 503: {"admission_outcome":"unknown"}', b"", "quepaxa", 1, 1),
        (b"error: RestoreWaitTimeout", b'{"job_id":"42"}', "quepaxa", 1, 1),
        (b"API error 503: unavailable", b"", "quepaxa", 1, 1),
        (b"connection reset", b"", "quepaxa", 1, 1),
        (WORKER_REJECTION, b"", "quepaxa", 1, 3),
    ],
)
def test_restore_owner_handoff_is_bounded(
    tmp_path, monkeypatch, message, receipt, backend, exit_code, count
):
    stage_manifest(tmp_path / "repository")

    def reject(binary, *args, stdout, stderr, attempts):
        stderr.write(message)
        stdout.write(receipt)
        raise subprocess.CalledProcessError(exit_code, binary)

    run = Mock(side_effect=reject)
    monkeypatch.setattr(bench, "measure_cli", run)
    monkeypatch.setattr(bench, "coordinator_url", lambda *a, **kw: "http://second")
    with pytest.raises(subprocess.CalledProcessError):
        restore(tmp_path, BytesIO(), backend)
    assert run.call_count == count


@pytest.mark.parametrize("fault", ["missing", "wrong-target", "changed"])
def test_restore_handoff_cannot_switch_manifests(tmp_path, monkeypatch, fault):
    repository = tmp_path / "repository"
    calls = []

    def reject(binary, *args, stdout, stderr, attempts):
        calls.append(args)
        if len(calls) == 1 and fault != "missing":
            path = stage_manifest(repository)
            if fault == "wrong-target":
                path.write_bytes(STAGED_MANIFEST.replace(b"restored", b"other"))
        if len(calls) == 2:
            assert args[1:3] == ("--table-manifest-sha256", MANIFEST_PIN)
            (repository / "paired-metadata.json").write_bytes(STAGED_MANIFEST + b" ")
        stderr.write(WORKER_REJECTION)
        raise subprocess.CalledProcessError(1, binary)

    monkeypatch.setattr(bench, "measure_cli", reject)
    monkeypatch.setattr(bench, "coordinator_url", lambda *a, **kw: "http://second")
    with pytest.raises(ValueError, match="staged restore manifest"):
        restore(tmp_path, BytesIO())
    assert len(calls) == (2 if fault == "changed" else 1)


def test_partial_receipt_after_owner_handoff_stops_submission(tmp_path, monkeypatch):
    def reject(binary, *args, stdout, stderr, attempts):
        if "--input" in args:
            stage_manifest(tmp_path / "repository")
        else:
            assert args[1:3] == ("--table-manifest-sha256", MANIFEST_PIN)
            stdout.write(b'{"job_id":"12"')
        stderr.write(WORKER_REJECTION)
        raise subprocess.CalledProcessError(1, binary)

    run = Mock(side_effect=reject)
    monkeypatch.setattr(bench, "measure_cli", run)
    monkeypatch.setattr(bench, "coordinator_url", lambda *a, **kw: "http://second")
    with pytest.raises(subprocess.CalledProcessError):
        restore(tmp_path, BytesIO())
    assert run.call_count == 2


@pytest.mark.parametrize("failure", [requests.ConnectionError(), requests.Timeout()])
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_restore_owner_skips_unreachable_metadata_node(monkeypatch, failure, backend):
    cluster = SimpleNamespace(
        backend=backend,
        metadata_public_urls=["http://a", "http://b"],
        metadata_admin_urls=["http://admin-a", "http://admin-b"],
    )
    get = Mock(side_effect=[failure, response(200, "[]")])
    monkeypatch.setattr(requests, "get", get)
    assert bench.coordinator_url(cluster, restore=True) == "http://admin-b"
    assert get.call_count == 2


def data_voters():
    killed = -signal.SIGKILL if os.name == "posix" else 1
    return [Mock(**{"wait.return_value": killed}) for _ in range(3)]


@pytest.fixture
def crash_cluster():
    return SimpleNamespace(
        data_procs=data_voters(),
        data_node_ids=range(4, 7),
        assert_processes_alive=Mock(),
    )


def test_crash_injection_rejects_a_preexisting_process_exit(crash_cluster):
    cluster = crash_cluster
    cluster.assert_processes_alive.side_effect = AssertionError("data-4 exited")
    with pytest.raises(AssertionError, match="data-4 exited"):
        bench.stop_data_voters(cluster)
    for process in cluster.data_procs:
        process.kill.assert_not_called()


@pytest.mark.parametrize("code", [0, 2])
def test_crash_injection_reaps_all_voters_on_an_unexpected_exit(crash_cluster, code):
    cluster = crash_cluster
    cluster.data_procs[0].wait.return_value = code
    with pytest.raises(RuntimeError, match=rf"unexpected data voter exit.*4: {code}"):
        bench.stop_data_voters(cluster)
    cluster.assert_processes_alive.assert_called_once_with()
    for process in cluster.data_procs:
        process.kill.assert_called_once_with()
        process.wait.assert_called_once_with(timeout=30)


def test_crash_injection_accepts_windows_terminate_process(crash_cluster, monkeypatch):
    cluster = crash_cluster
    for process in cluster.data_procs:
        process.wait.return_value = 1
    monkeypatch.setattr(bench, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(bench, "signal", SimpleNamespace())
    bench.stop_data_voters(cluster)
    cluster.assert_processes_alive.assert_called_once_with()


@pytest.fixture
def paired_restore(tmp_path, monkeypatch):
    """Use only synthetic CLI responses and tiny files, including a cold reopen."""
    binary = tmp_path / "binary"
    binary.write_bytes(b"fixture")
    args = SimpleNamespace(
        binary=binary,
        backend="quepaxa",
        protect_replicas=False,
        protect_restore_replicas=False,
        rows=64,
        value_bytes=7,
        trials=1,
        first_archive="afe",
        scratchless_plaintext=True,
        backup_deadline_seconds=None,
        restore_wait_seconds=30,
        exercise_restore_owner_handoff=False,
        identified_seed=False,
    )
    trial = SimpleNamespace(
        args=args,
        root=tmp_path,
        report={},
        clusters=[],
        verified=[],
        submissions=[],
        observations=[],
        timeout_first=False,
        first_observation={"job_id": "13"},
        partial_receipt=None,
        complete={
            "job_id": "12",
            "created_at_ms": 1000,
            "attempt_id": 2,
            "cancel_requested": False,
            "phase": "succeeded",
            "scope": "table",
            "table_name": "restored",
            "backup_id": "paired",
            "idempotency_key": "paired-restore",
            "table_manifest_sha256": MANIFEST_PIN,
            "published_table_count": 1,
            "completed_table_count": 1,
            "durability_pending_table_count": 0,
        },
    )
    hosts = ["http://first", "http://second", "http://third"]
    ranges = [
        {"table_id": 1, "group_id": group, "start_key": start, "end_key": end}
        for group, start, end in [(1, "", "4"), (2, "4", "b"), (3, "b", None)]
    ]

    def running_cluster(_args, root, *, protect_replicas):
        def restart(*, metadata, indices):
            assert not metadata and list(indices) == [0, 1, 2]
            for process in cluster.data_procs:
                process.kill.assert_called_once()
                process.wait.assert_called_once()
            assert not list(root.glob("snapshot.*"))
            assert not (root / "archive-key.json").exists()
            assert not (root / "restored").exists()
            cluster.restarted = True

        cluster = SimpleNamespace(
            backend=_args.backend,
            data_procs=data_voters(),
            assert_processes_alive=Mock(),
            metadata_admin_urls=hosts,
            data_node_ids=range(4, 7),
            data_api_urls=hosts,
            protect_replicas=protect_replicas,
            refresh_table_identity=Mock(return_value=True),
            last_metadata_snapshots=[
                {
                    "ranges": ranges,
                    "merged_group_statuses": [
                        {"group_id": g, "leader_store_id": g + 3} for g in (1, 2, 3)
                    ],
                }
            ],
            fully_replicated_topology=Mock(return_value=(1, {1, 2, 3})),
            debug_logs=Mock(return_value=""),
            restart_crashed_nodes=restart,
            restarted=False,
        )
        trial.clusters.append(cluster)
        return nullcontext(cluster)

    def verify(cluster, topology, batch):
        assert cluster is trial.clusters[0] or cluster.restarted
        trial.verified.append((cluster, topology, batch))

    def keyring(path, _key_id):
        path.write_bytes(b"test only")
        return path

    bundle = b"a" * 4096

    def measure(binary, operation, *argv, stdout=None, **kwargs):
        # Each AFE export of the stable clear bundle has a fresh stream.
        wrapped = bytes([len(trial.submissions) + 1]) * 8192

        def option(flag):
            return argv[argv.index(flag) + 1]

        if operation == "backup" and "--out" in argv:
            option("--out").write_bytes(wrapped if "--keyring" in argv else bundle)
        elif operation == "backup" and "inspect" in argv:
            encrypted = "--keyring" in argv
            report = inspection(encrypted)
            report["source"]["sha256"] = hashlib.sha256(bundle).hexdigest()
            if encrypted:
                protection = report["source"]["archive_protection"]
                protection["ciphertext_sha256"] = hashlib.sha256(wrapped).hexdigest()
                protection["stream_id"] = f"{len(trial.submissions) + 1:032x}"
                protection["key_dependency"]["member"] = protection["stream_id"]
            stdout.write(json.dumps(report).encode())
        elif operation == "restore" and "--job-id" in argv:
            # A different job from the first endpoint must be ignored. Late
            # success at the second endpoint is only diagnostic evidence.
            host = option("--url")
            assert argv == ("--job-id", "12", "--url", host)
            trial.observations.append(host)
            job = trial.complete.copy()
            if host != hosts[1]:
                job.update(trial.first_observation)
            stdout.write(json.dumps(job).encode())
        elif operation == "restore":
            archive = option("--input")
            stage_manifest(archive.parent / "restored")
            trial.submissions.append(archive.suffix[1:])
            assert option("--wait-timeout") == 30
            if trial.timeout_first and len(trial.submissions) == 1:
                if trial.partial_receipt is not None:
                    stdout.write(trial.partial_receipt)
                    kwargs["stderr"].write(WORKER_REJECTION)
                else:
                    admitted = dict(
                        trial.complete,
                        phase="running",
                        attempt_id=1,
                        published_table_count=0,
                        completed_table_count=0,
                    )
                    stdout.write(json.dumps(admitted).encode())
                    kwargs["stderr"].write(b"error: RestoreWaitTimeout\n")
                raise subprocess.CalledProcessError(1, binary)
            stdout.write(json.dumps(trial.complete).encode())
        return {"seconds": 2, "cpu_seconds": 1, "peak_rss_bytes": 512}

    monkeypatch.setattr(requests, "Session", nullcontext)
    monkeypatch.setattr(bench, "running_cluster", running_cluster)
    monkeypatch.setattr(bench, "coordinator_url", lambda *a, **kw: hosts[0])
    monkeypatch.setattr(bench, "_create_cluster_table_when_admitted", Mock())
    monkeypatch.setattr(bench, "_seed_cluster_docs_when_writable", Mock())
    monkeypatch.setattr(bench, "_assert_group_local_rows", verify)
    monkeypatch.setattr(bench, "keyring", keyring)
    monkeypatch.setattr(bench, "measure_cli", measure)
    monkeypatch.setattr(
        bench,
        "sample_server_rss",
        lambda _, *, restarting_data=False: nullcontext(
            {"server_rss_sampled_peak_bytes": 4096 if restarting_data else 8192}
        ),
    )
    return trial


@pytest.mark.parametrize("first,second", [("afe", "afb"), ("afb", "afe")])
def test_late_success_cannot_qualify_a_restore_or_contaminate_the_next_trial(
    paired_restore, first, second
):
    trial = paired_restore
    args, report = trial.args, trial.report
    args.first_archive = first
    trial.timeout_first = True
    with pytest.raises(SystemExit, match="1 restore trial"):
        bench.run(args, trial.root, report)
    assert trial.submissions == [first, second]
    assert trial.observations == ["http://first", "http://second"]
    clusters, verified = trial.clusters, trial.verified
    assert len(clusters) == 3 and not clusters[1].restarted
    assert len(verified) == 2 and verified[0][0] is clusters[0]
    assert verified[1][0] is clusters[2] and verified[1][1:] == verified[0][1:]
    assert len(verified[1][2]) == args.rows
    (failure,) = report["failed_samples"]
    assert failure["archive"] == first and failure["restore_exit_code"] == 1
    assert failure["restore_job"]["job_id"] == "12"
    assert failure["restore_job"]["phase"] == "succeeded"
    assert report["samples"][first] == []
    (sample,) = report["samples"][second]
    assert sample["verified_replica_rows"] == 3 * args.rows
    assert sample["restore"]["peak_rss_bytes"] == 512
    assert sample["restore"]["server_rss_sampled_peak_bytes"] == 8192
    assert sample["cold_recovery_server_rss"]["server_rss_sampled_peak_bytes"] == 4096
    assert sample["restore_job"] == {
        "job_id": "12",
        "created_at_ms": 1000,
        "table_manifest_sha256": MANIFEST_PIN,
        "phase": "succeeded",
        "cancel_requested": False,
        "published_table_count": 1,
        "completed_table_count": 1,
        "durability_pending_table_count": 0,
    }
    assert "archive_operation_costs" not in report


@pytest.mark.parametrize(
    "partial",
    [
        b'{"job_id":"12"',
        b'{"job_id":"12"}',
        b'{"job_id":"13","job_id":"12"}',
        b'{"job_id":"12","table_name":"\xc3',
    ],
)
def test_partial_receipt_never_retries_or_observes_unbound_job(paired_restore, partial):
    trial = paired_restore
    trial.timeout_first = True
    trial.partial_receipt = partial
    with pytest.raises(SystemExit, match="1 restore trial"):
        bench.run(trial.args, trial.root, trial.report)
    assert trial.submissions == ["afe", "afb"] and not trial.observations
    (failure,) = trial.report["failed_samples"]
    assert "restore_job" not in failure
    assert trial.report["samples"]["afe"] == []


@pytest.mark.parametrize(
    "wrong",
    [
        {"created_at_ms": 2000},
        {"backup_id": "other"},
        {"idempotency_key": "other"},
        {"table_manifest_sha256": "a" * 64},
        {"table_name": "other"},
    ],
)
def test_diagnostic_lookup_skips_other_admissions_with_same_id(paired_restore, wrong):
    trial = paired_restore
    trial.timeout_first = True
    trial.first_observation = wrong
    with pytest.raises(SystemExit, match="1 restore trial"):
        bench.run(trial.args, trial.root, trial.report)
    assert trial.observations == ["http://first", "http://second"]
    (failure,) = trial.report["failed_samples"]
    assert failure["restore_job"]["attempt_id"] == 2
    assert trial.report["samples"]["afe"] == []


def test_portable_receipt_can_omit_table_name_for_pinned_manifest(paired_restore):
    trial = paired_restore
    del trial.complete["table_name"]
    trial.complete["job_id"] = "9999999999999999999"
    bench.run(trial.args, trial.root, trial.report)
    for mode in ("afe", "afb"):
        (sample,) = trial.report["samples"][mode]
        assert sample["restore_job"]["job_id"] == trial.complete["job_id"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("job_id", "01"),
        ("job_id", 12),
        ("job_id", "1" * 20),
        ("job_id", "1\u0662"),
        ("created_at_ms", True),
        ("scope", "cluster"),
        ("table_name", "other"),
        ("backup_id", "other"),
        ("idempotency_key", "other"),
        ("table_manifest_sha256", None),
        ("table_manifest_sha256", "f" * 64),
        ("cancel_requested", True),
        ("phase", "running"),
        ("published_table_count", True),
        ("published_table_count", 0),
        ("completed_table_count", 0),
        ("completed_table_count", 1.0),
        ("durability_pending_table_count", 1),
        ("durability_pending_table_count", False),
    ],
)
def test_incomplete_restore_receipt_never_reaches_cold_reopen(
    paired_restore, field, value
):
    trial = paired_restore
    trial.complete[field] = value
    with pytest.raises(ValueError, match=field):
        bench.run(trial.args, trial.root, trial.report)
    assert trial.submissions == ["afe"] and not trial.observations
    assert len(trial.clusters) == 2 and not trial.clusters[1].restarted
    assert trial.report["samples"] == {"afb": [], "afe": []}
    assert "archive_operation_costs" not in trial.report


def test_pair_requires_same_staged_manifest_before_cold_reopen(
    paired_restore, monkeypatch
):
    trial = paired_restore
    original = stage_manifest

    def stage(repository):
        path = original(repository)
        if trial.submissions:
            # The second job agrees with its own staged file, but the file
            # is no longer the manifest verified in the first restore.
            changed = STAGED_MANIFEST + b" "
            path.write_bytes(changed)
            trial.complete["table_manifest_sha256"] = hashlib.sha256(
                changed
            ).hexdigest()
        return path

    monkeypatch.setattr(sys.modules[__name__], "stage_manifest", stage)
    with pytest.raises(ValueError, match="paired restores staged different manifests"):
        bench.run(trial.args, trial.root, trial.report)
    assert trial.submissions == ["afe", "afb"]
    assert trial.clusters[1].restarted and not trial.clusters[2].restarted
    assert "archive_operation_costs" not in trial.report


def wal(backend, group, voter):
    if backend == "raft":
        return f"antfly/data-raft/wal/v1/{voter:032x}/{group}/{voter}"
    return f"quepaxa-wal/{'af' * 32}/12/{group}/1/{voter}"


def inventory(backend, groups, voters, offset=0):
    stores = {f"directory-{n}": offset + n for n in range(33)}
    for group in groups:
        for voter in voters:
            stores[wal(backend, group, voter)] = offset + len(stores)
    return stores


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_verified_store_counts_cover_each_voter_and_group(backend):
    groups = (71, 72, 73)
    voters = (4, 5, 6)
    stores = inventory(backend, groups, voters)

    def count(owners):
        return bench.verified_store_counts(owners, groups, voters, backend=backend)

    assert count(stores) == {"consensus_wal": 9, "other_directories": 33}
    with pytest.raises(ValueError, match="duplicate protected"):
        count(stores | {"directory-1": 0})
    del stores["directory-1"]
    with pytest.raises(ValueError, match="incomplete"):
        count(stores)
    stores["directory-1"] = 1
    del stores[wal(backend, 71, 4)]
    with pytest.raises(ValueError, match="missing consensus"):
        count(stores | {"other": 33})
    other = "raft" if backend == "quepaxa" else "quepaxa"
    for wrong in (
        wal(backend, 74, 4),
        wal(backend, 71, 7),
        wal(other, 71, 4),
        wal("raft", 71, 4).replace(f"{4:032x}", "e" * 32),
        wal("quepaxa", 71, 4).replace("/1/4", "/2/4"),
        wal("quepaxa", 71, 4).replace("/12/", "/13/"),
        wal("quepaxa", 71, 4).replace("af" * 32, "ae" * 32),
        wal(backend, 71, 4) + "/extra",
    ):
        with pytest.raises(ValueError):
            count(stores | {wrong: 33})


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("source", [True, False])
def test_protected_pair_audits_every_stopped_voter_before_and_after_restart(
    paired_restore, monkeypatch, backend, source
):
    trial = paired_restore
    trial.args.backend = backend
    trial.args.protect_replicas = source
    trial.args.protect_restore_replicas = not source
    audits = []

    def audit(cluster, groups, markers):
        assert cluster.protect_replicas and len(markers) == 3
        assert all(p.wait.called for p in cluster.data_procs)
        audits.append((trial.clusters.index(cluster), cluster.restarted))
        return inventory(backend, groups, cluster.data_node_ids, audits[-1][0] * 42)

    monkeypatch.setattr(bench, "_assert_table_protection", audit)
    report = trial.report
    bench.run(trial.args, trial.root, report)
    assert audits == ([(0, False)] if source else []) + [
        (1, False),
        (1, True),
        (2, False),
        (2, True),
    ]
    assert report["protected_replicas"] is source
    assert report["protected_restore_replicas"] is True
    assert report["protected_quepaxa_replicas"] is (source and backend == "quepaxa")
    assert report["protected_quepaxa_restore_replicas"] is (backend == "quepaxa")
    assert ("source_verified_store_counts" in report) is source
    for mode in ("afe", "afb"):
        (sample,) = report["samples"][mode]
        assert sample["verified_directory_stores_after_restart"] == 42
        assert sample["verified_store_counts_after_restart"] == {
            "consensus_wal": 9,
            "other_directories": 33,
        }
    for restored in trial.clusters[1:]:
        assert restored.refresh_table_identity.call_count == (
            1 if backend == "raft" else 0
        )


def _review_trial(trial, monkeypatch, backend="quepaxa", protection="all"):
    args = trial.args
    args.backend = backend
    args.trials = 2
    args.protect_replicas = protection == "all"
    args.protect_restore_replicas = protection == "restore"
    args.backup_deadline_seconds = 300

    def audit(cluster, groups, markers):
        return inventory(
            backend, groups, cluster.data_node_ids, trial.clusters.index(cluster) * 42
        )

    def rss(_, *, restarting_data=False):
        by_process = {}
        for role, members in (("metadata", range(1, 4)), ("data", range(4, 7))):
            for member in members:
                by_process[f"{role}-{member}"] = {
                    "start_bytes": 0 if restarting_data and role == "data" else 1024,
                    "sampled_peak_bytes": 3072,
                    "at_server_peak_bytes": 2048,
                }
        sample = {
            "server_rss_start_bytes": (3 if restarting_data else 6) * 1024,
            "server_rss_sampled_peak_bytes": 6 * 2048,
            "server_rss_by_process": by_process,
            "server_rss_samples": 8,
        }
        if restarting_data:
            sample["server_rss_full_samples"] = 6
        return nullcontext(sample)

    monkeypatch.setattr(bench, "_assert_table_protection", audit)
    monkeypatch.setattr(bench, "sample_server_rss", rss)
    bench.run(args, trial.root, trial.report)
    return trial.report


def _save_review(trial):
    path = trial.root / "paired.json"
    path.write_text(json.dumps(trial.report, sort_keys=True))
    args = vars(trial.args).copy()
    binary = args.pop("binary")
    return SimpleNamespace(
        **args,
        report=path,
        report_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
        max_restore_server_rss_bytes=None,
        max_cold_server_rss_bytes=None,
    )


def test_cleanup_failure_marks_an_otherwise_completed_report_failed(
    monkeypatch, capsys, tmp_path
):
    @contextmanager
    def workspace(*, dir):
        yield dir
        raise OSError("cleanup failed")

    monkeypatch.setattr(bench.tempfile, "TemporaryDirectory", workspace)
    monkeypatch.setattr(bench, "parse_args", lambda: SimpleNamespace(work_dir=tmp_path))
    monkeypatch.setattr(bench, "_isolate_owner_workspace", Mock())
    monkeypatch.setattr(
        bench, "run", lambda args, path, report: report.update(status="completed")
    )
    with pytest.raises(OSError, match="cleanup failed"):
        bench.main()
    assert json.loads(capsys.readouterr().out)["status"] == "failed"


def test_offline_review_checks_identified_seed_and_owner_handoff(
    paired_restore, monkeypatch
):
    trial = paired_restore
    trial.args.first_archive = "afb"
    trial.args.identified_seed = trial.args.exercise_restore_owner_handoff = True
    monkeypatch.setattr(bench, "seed_identified_batch", Mock(return_value=1))
    measure = bench.measure_restore

    def retry(*args):
        return measure(*args) | {"admission_retries": 1}

    monkeypatch.setattr(bench, "measure_restore", retry)
    report = _review_trial(trial, monkeypatch)
    assert review.verify(_save_review(trial))["pairs"] == 2
    first = report["samples"]["afb"][0]["restore"]
    first.pop("admission_retries")
    with pytest.raises(ValueError, match="admission retries"):
        review.verify(_save_review(trial))
    first["admission_retries"] = 1
    report["source_seed"]["shards"][2]["verified_uncertain_batches"] = 1
    with pytest.raises(ValueError, match="uncertain batch"):
        review.verify(_save_review(trial))


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("protection", ["all", "restore", "volume"])
def test_offline_cluster_review_checks_real_producer_output(
    paired_restore, monkeypatch, capsys, backend, protection
):
    trial = paired_restore
    report = _review_trial(trial, monkeypatch, backend, protection)
    args = _save_review(trial)
    args.max_restore_server_rss_bytes = args.max_cold_server_rss_bytes = 6 * 2048
    trial.args.binary.unlink()  # only the pinned report is needed for review
    command = ["verify_cluster_portable_backup.py"]
    for field, value in vars(args).items():
        if value is not False:
            command.append("--" + field.replace("_", "-"))
            if value is not True:
                command.append(str(value))
    monkeypatch.setattr(sys, "argv", command)
    capsys.readouterr()
    review.main()
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "consistent"
    assert result["pairs"] == 2
    assert result["verified_replica_rows_per_sample"] == 192
    assert result["archive_operation_costs"] == report["archive_operation_costs"]
    for mode in ("afb", "afe"):
        assert (
            result["cold_recovery"][mode]["server_rss_sampled_peak_bytes"] == 6 * 2048
        )
        assert result["cold_recovery"][mode]["seconds"] > 0


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("failed_samples", [{"trial": 1}]),
        ("incomplete_sample", None),
        ("backend", "raft"),
        ("source_verified_directory_stores", 41),
        ("source_seed.pending_batch", {}),
        ("source_seed.shards.0.identified_batch_retries", 1),
        ("extra_diagnostic", float("nan")),
        ("source_verification.verified_replica_rows", 191),
        ("fixture_sha256", "1" * 64),
        ("samples.afb.0.trial", True),
        ("samples.afe.1.sequence", 3),
        ("samples.afb.0.verified_replica_rows", 191),
        ("samples.afe.1.verified_store_counts_after_restart.consensus_wal", 8),
        ("samples.afe.1.bundle_sha256", "2" * 64),
        ("samples.afb.1.archive_sha256", "2" * 64),
        ("samples.afb.0.stream_id", "2" * 32),
        ("samples.afe.1.archive_cipher", "other"),
        ("samples.afe.1.restore_job.phase", "pending"),
        ("samples.afb.1.restore_job.durability_pending_table_count", False),
        ("samples.afb.1.restore_job.table_manifest_sha256", "0" * 64),
        ("samples.afe.0.restore_job.table_manifest_sha256", "e" * 64),
        ("samples.afb.0.restore.seconds", 0),
        ("samples.afb.0.cold_recovery_seconds", float("inf")),
        ("samples.afe.1.restore.server_rss_by_process.data-5.at_server_peak_bytes", 1),
        ("samples.afb.1.cold_recovery_server_rss.server_rss_full_samples", 0),
        (
            "samples.afb.1.cold_recovery_server_rss.server_rss_by_process.data-5.start_bytes",
            1024,
        ),
        ("samples.afe.0.cold_recovery_server_rss.server_rss_sampled_peak_bytes", 12345),
        (
            "samples.afe.0.cold_recovery_server_rss.server_rss_by_process.data-6.sampled_peak_bytes",
            2500,
        ),
        ("archive_operation_costs.afe.restore.archive_mib_per_second", 0.01),
    ],
)
def test_offline_review_rejects_inconsistent_repinned_cluster_receipts(
    paired_restore, monkeypatch, field, value
):
    trial = paired_restore
    row = _review_trial(trial, monkeypatch)
    *path, key = field.split(".")
    for name in path:
        row = row[int(name) if isinstance(row, list) else name]
    row[key] = value
    with pytest.raises(ValueError):
        review.verify(_save_review(trial))


def test_offline_review_rejects_missed_or_repeated_trials(paired_restore, monkeypatch):
    trial = paired_restore
    samples = _review_trial(trial, monkeypatch)["samples"]
    second = samples["afe"].pop()
    with pytest.raises(ValueError, match="paired cluster trials"):
        review.verify(_save_review(trial))
    samples["afe"].append(second)
    second["stream_id"] = samples["afe"][0]["stream_id"]
    with pytest.raises(ValueError, match="repeated AFE"):
        review.verify(_save_review(trial))


@pytest.mark.parametrize(
    "option,value",
    [
        ("binary_sha256", "1" * 64),
        ("report_sha256", "2" * 64),
        ("rows", 65),
        ("value_bytes", 8),
        ("trials", 1),
        ("protect_replicas", False),
        ("first_archive", "afb"),
        ("backup_deadline_seconds", 301),
        ("restore_wait_seconds", 600),
        ("scratchless_plaintext", False),
        ("exercise_restore_owner_handoff", True),
        ("identified_seed", True),
        ("max_restore_server_rss_bytes", 12287),
        ("max_cold_server_rss_bytes", 12287),
    ],
)
def test_offline_cluster_review_uses_external_expectations(
    paired_restore, monkeypatch, option, value
):
    trial = paired_restore
    _review_trial(trial, monkeypatch)
    args = _save_review(trial)
    setattr(args, option, value)
    with pytest.raises(ValueError):
        review.verify(args)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("fault", ["source-reuse", "owner-swap", "prior-restore-reuse"])
def test_portable_restore_rejects_reused_or_reassigned_stores(
    paired_restore, monkeypatch, backend, fault
):
    trial = paired_restore
    trial.args.backend = backend
    trial.args.protect_replicas = True

    def audit(cluster, groups, _markers):
        index = trial.clusters.index(cluster)
        offset = index * 42
        if fault == "source-reuse" and index == 1:
            offset = 0
        if fault == "prior-restore-reuse" and index == 2:
            offset = 42
        stores = inventory(backend, groups, cluster.data_node_ids, offset)
        if fault == "owner-swap" and cluster.restarted:
            a, b = wal(backend, 1, 4), wal(backend, 1, 5)
            stores[a], stores[b] = stores[b], stores[a]
        return stores

    monkeypatch.setattr(bench, "_assert_table_protection", audit)
    with pytest.raises(AssertionError, match="reused a previous|changed a restored"):
        bench.run(trial.args, trial.root, trial.report)
    assert "archive_operation_costs" not in trial.report


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_protected_cluster_uses_shared_voter_profile_and_private_keyrings(
    monkeypatch, tmp_path, backend
):
    root = tmp_path.resolve()
    binary = root / "antfly"
    binary.touch()
    monkeypatch.setattr(Path, "is_mount", lambda p: p == root)
    args = bench.parse_args(
        [
            "--work-dir",
            str(root),
            "--binary",
            str(binary),
            "--backend",
            backend,
            "--protect-replicas",
        ]
    )
    assert args.protect_replicas
    cluster = Mock(backend=backend, data_backend=backend)
    start = Mock(return_value=cluster)
    audit = Mock()
    monkeypatch.setattr(bench, "ThreeByThreeBackupCluster", start)
    monkeypatch.setattr(bench, "_assert_owner_device", audit)
    monkeypatch.setenv("ANTFLY_RAFT_WAL_KEYRING", "previous")
    monkeypatch.setenv("ANTFLY_QUEPAXA_PRIMARY_KEYRING", "previous")
    monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "4242")
    monkeypatch.setenv("ANTFLY_E2E_PRESERVE_ROOT", "1")
    monkeypatch.setenv("ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE", "1")

    def check_cleanup():
        assert "ANTFLY_E2E_PRESERVE_ROOT" not in os.environ
        assert "ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE" not in os.environ

    cluster.stop.side_effect = check_cleanup
    with bench.running_cluster(args, root / "trial", protect_replicas=True):
        assert os.environ["TMPDIR"] == str(root)
        assert "ANTFLY_RAFT_WAL_KEYRING" not in os.environ
        assert "ANTFLY_QUEPAXA_PRIMARY_KEYRING" not in os.environ
        assert "ANTFLY_RAFT_CHECKPOINT_ENTRIES" not in os.environ
    assert os.environ["ANTFLY_RAFT_WAL_KEYRING"] == "previous"
    assert os.environ["ANTFLY_E2E_PRESERVE_ROOT"] == "1"
    assert os.environ["ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE"] == "1"
    start.assert_called_once_with(
        str(binary), root_parent=root, **bench.VoterAdapter(backend).protected_options()
    )
    audit.assert_called_once_with(root, cluster)
    cluster.stop.assert_called_once_with()


def test_protected_cluster_disables_root_preservation_during_startup_failure(
    monkeypatch, tmp_path
):
    args = SimpleNamespace(
        binary=tmp_path / "antfly", backend="quepaxa", work_dir=tmp_path
    )
    monkeypatch.setenv("ANTFLY_E2E_PRESERVE_ROOT", "1")
    monkeypatch.setenv("ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE", "1")

    def fail_start(*args, **kwargs):
        assert "ANTFLY_E2E_PRESERVE_ROOT" not in os.environ
        assert "ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE" not in os.environ
        raise RuntimeError("failed startup")

    monkeypatch.setattr(bench, "ThreeByThreeBackupCluster", fail_start)
    with (
        pytest.raises(RuntimeError, match="failed startup"),
        bench.running_cluster(args, tmp_path / "trial", protect_replicas=True),
    ):
        pytest.fail("cluster startup should have failed")
    assert os.environ["ANTFLY_E2E_PRESERVE_ROOT"] == "1"
    assert os.environ["ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE"] == "1"


@pytest.mark.parametrize("flag", ["--protect-replicas", "--protect-restore-replicas"])
def test_protected_flags_preserve_backend_and_mount_requirements(tmp_path, flag):
    binary = tmp_path / "antfly"
    binary.touch()
    options = ["--binary", str(binary), "--work-dir", str(tmp_path)]
    legacy = flag.replace("--protect-", "--protect-quepaxa-")
    for setting in (flag, legacy):
        with pytest.raises(SystemExit):
            bench.parse_args([*options, "--backend", "raft", setting])
        args = bench.parse_args([*options, "--backend", "quepaxa", setting])
        assert args.protect_replicas is (flag == "--protect-replicas")
        assert args.protect_restore_replicas is (flag == "--protect-restore-replicas")
    for invalid in ("--identified-seed", "--exercise-restore-owner-handoff"):
        with pytest.raises(SystemExit):
            bench.parse_args([*options, "--backend", "raft", invalid])


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("status", [302, 403])
def test_restore_owner_does_not_redirect_or_skip_denial(monkeypatch, backend, status):
    cluster = SimpleNamespace(
        backend=backend,
        metadata_public_urls=["http://a", "http://b"],
        metadata_admin_urls=["http://admin-a", "http://admin-b"],
    )
    get = Mock(side_effect=[response(status, ""), response(200, "[]")])
    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(requests.HTTPError if status == 403 else ValueError):
        bench.coordinator_url(cluster, restore=True)
    get.assert_called_once_with(
        "http://a/restore/jobs", timeout=2, allow_redirects=False
    )
