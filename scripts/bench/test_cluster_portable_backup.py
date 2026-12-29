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
import random
import subprocess
from contextlib import nullcontext
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

import cluster_portable_backup as bench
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
        protect_quepaxa_replicas=True,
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
    ps.assert_called_with(["ps", "-o", "pid=", "-o", "rss=", "-p", "1,2"], text=True)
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


@pytest.mark.parametrize("mode", ["afe", "afb"])
def test_restore_owner_handoff_reuses_staged_input(tmp_path, monkeypatch, mode):
    calls = []

    def run(binary, *args, stdout, stderr, attempts):
        calls.append(args)
        attempts.append(
            {"cpu_seconds": 1, "peak_rss_bytes": 10 if len(calls) == 1 else 5}
        )
        if len(calls) == 1:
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
    assert first[first.index("--backup-id") : -1] == second[1:-1]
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


@pytest.mark.parametrize("failure", [requests.ConnectionError(), requests.Timeout()])
def test_restore_owner_skips_unreachable_metadata_node(monkeypatch, failure):
    cluster = SimpleNamespace(
        backend="quepaxa",
        metadata_public_urls=["http://a", "http://b"],
        metadata_admin_urls=["http://admin-a", "http://admin-b"],
    )
    get = Mock(side_effect=[failure, response(200, "[]")])
    monkeypatch.setattr(requests, "get", get)
    assert bench.coordinator_url(cluster, restore=True) == "http://admin-b"
    assert get.call_count == 2


@pytest.fixture
def paired_restore(tmp_path, monkeypatch):
    """Use only synthetic CLI responses and tiny files, including a cold reopen."""
    binary = tmp_path / "binary"
    binary.write_bytes(b"fixture")
    args = SimpleNamespace(
        binary=binary,
        backend="quepaxa",
        protect_quepaxa_replicas=False,
        protect_quepaxa_restore_replicas=False,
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
        complete={
            "job_id": "12",
            "phase": "succeeded",
            "scope": "table",
            "table_name": "restored",
            "backup_id": "paired",
            "idempotency_key": "paired-restore",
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
            data_procs=[Mock() for _ in range(3)],
            metadata_admin_urls=hosts,
            last_metadata_snapshots=[{"ranges": ranges}],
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
    wrapped = b"b" * 8192

    def measure(binary, operation, *argv, stdout=None, **kwargs):
        def option(flag):
            return argv[argv.index(flag) + 1]

        if operation == "backup" and "--out" in argv:
            option("--out").write_bytes(wrapped if "--keyring" in argv else bundle)
        elif operation == "backup" and "inspect" in argv:
            encrypted = "--keyring" in argv
            report = inspection(encrypted)
            report["source"]["sha256"] = hashlib.sha256(bundle).hexdigest()
            if encrypted:
                report["source"]["archive_protection"]["ciphertext_sha256"] = (
                    hashlib.sha256(wrapped).hexdigest()
                )
            stdout.write(json.dumps(report).encode())
        elif operation == "restore" and "--job-id" in argv:
            # A different job from the first endpoint must be ignored. Late
            # success at the second endpoint is only diagnostic evidence.
            host = option("--url")
            assert argv == ("--job-id", "12", "--url", host)
            trial.observations.append(host)
            job = trial.complete if host == hosts[1] else {"job_id": "13"}
            stdout.write(json.dumps(job).encode())
        elif operation == "restore":
            archive = option("--input")
            (archive.parent / "restored").mkdir()
            trial.submissions.append(archive.suffix[1:])
            assert option("--wait-timeout") == 30
            if trial.timeout_first and len(trial.submissions) == 1:
                stdout.write(b'{"job_id":"12","phase":"running"}')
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
        lambda _: nullcontext({"server_rss_sampled_peak_bytes": 8192}),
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
    assert "archive_operation_costs" not in report


@pytest.mark.parametrize(
    "field,value",
    [
        ("phase", "running"),
        ("published_table_count", 0),
        ("completed_table_count", 0),
        ("durability_pending_table_count", 1),
    ],
)
def test_incomplete_restore_receipt_never_reaches_cold_reopen(
    paired_restore, field, value
):
    trial = paired_restore
    trial.complete[field] = value
    with pytest.raises(AssertionError, match=field):
        bench.run(trial.args, trial.root, trial.report)
    assert trial.submissions == ["afe"] and not trial.observations
    assert len(trial.clusters) == 2 and not trial.clusters[1].restarted
    assert trial.report["samples"] == {"afb": [], "afe": []}
    assert "archive_operation_costs" not in trial.report


def test_verified_store_counts_cover_each_voter_and_group():
    groups = {71, 72, 73}
    voters = (4, 5, 6)
    stores = {f"directory-{n}": n for n in range(33)}
    for group in groups:
        for voter in voters:
            stores[f"quepaxa-wal/abcd/12/{group}/1/{voter}"] = len(stores)
    assert bench.verified_store_counts(stores, groups, voters) == {
        "consensus_wal": 9,
        "other_directories": 33,
    }
    with pytest.raises(ValueError, match="duplicate protected"):
        bench.verified_store_counts(stores | {"directory-1": 0}, groups, voters)
    del stores["directory-1"]
    with pytest.raises(ValueError, match="incomplete"):
        bench.verified_store_counts(stores, groups, voters)
    stores["directory-1"] = 1
    del stores["quepaxa-wal/abcd/12/71/1/4"]
    with pytest.raises(ValueError, match="missing consensus"):
        bench.verified_store_counts(stores | {"other": 33}, groups, voters)
    for wrong in ("71/2/4", "71/1/5", "74/1/4", "71/1/7"):
        with pytest.raises(ValueError, match="unexpected or duplicate"):
            bench.verified_store_counts(
                stores | {f"quepaxa-wal/abcd/13/{wrong}": 33}, groups, voters
            )
