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

"""Artifact replay through distributed metadata and data servers."""

import base64
import hashlib
import json
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest
from helpers import read_committed_document, wait_until
from recovery_files import assert_no_cleartext, embedded_markers
from test_artifacts import (
    DOCUMENT_UNITS_ARTIFACT,
    _assert_artifact_chunk_embeddings,
    _assert_artifact_chunk_vector_replacement,
    _assert_artifact_full_text_three_shards,
    _assert_extraction_changed_units,
    _assert_manifest_and_reprocess_job,
    _assert_pdf_region_recovery,
    _assert_pdf_review_preview_and_preserve,
    _assert_repair_clears_debt,
    _assert_terminal_pdf,
    _document_artifact_path,
    _document_units_index_config,
    _manifest_ready,
    _region_window_pdf,
    _request_artifact_replay,
    _rotation_generator,
    _rotation_reader,
    _settled_pdf_manifest,
    _table_artifact_path,
    _write_region_pdf,
)
from test_backup_restore import (
    _delete_cluster_table_and_observe,
    _quepaxa_backend,
    _rewrap_stopped_groups,
    _seed_cluster_docs_when_writable,
    both_replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_encrypted_volume_recovery import keyring
from test_online_merge_recovery import owner_link_fault as _owner_link_fault

owner_link_fault = _owner_link_fault
three_by_three_backup_cluster = _cluster_fixture
pytestmark = pytest.mark.e2e_resource("antfly_process")


@both_replication_backends
def test_distributed_pdf_region_recovery(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    _assert_pdf_region_recovery(
        replicated_api,
        pdf_ocr_e2e_server,
        1,
        5,
        "FOOTER",
        [],
        False,
        cluster=three_by_three_backup_cluster,
    )


@both_replication_backends
def test_distributed_repair_clears_artifact_debt(
    three_by_three_backup_cluster, replicated_api
):
    _assert_repair_clears_debt(replicated_api, three_by_three_backup_cluster)


@both_replication_backends
def test_distributed_terminal_pdf(three_by_three_backup_cluster, replicated_api):
    _assert_terminal_pdf(
        replicated_api, (), "MissingRoot", three_by_three_backup_cluster
    )


@both_replication_backends
def test_distributed_replay_after_terminal_pdf(
    three_by_three_backup_cluster, replicated_api
):
    _assert_terminal_pdf(
        replicated_api,
        (),
        "MissingRoot",
        three_by_three_backup_cluster,
        wait_for_failure=True,
    )


@both_replication_backends
def test_distributed_manifest_and_job(three_by_three_backup_cluster, replicated_api):
    _assert_manifest_and_reprocess_job(replicated_api, three_by_three_backup_cluster)


@both_replication_backends
def test_distributed_failed_replacement(three_by_three_backup_cluster, replicated_api):
    cluster = three_by_three_backup_cluster
    path, selected = _assert_terminal_pdf(
        replicated_api, (), "MissingRoot", cluster, retain=True
    )
    table = path.split("/documents/")[0]

    def repair_issue(client):
        page = client.post(f"{table}/repair/issues", {"kind": "asset", "limit": 10})
        assert len(page["issues"]) == 1, page
        issue = page["issues"][0]
        assert issue["doc_key"] == "doc"
        assert issue["index_name"] == "document_units_graph"
        assert issue["generation_error"] == "MissingRoot"
        # Each owner reserves its own local replay sequence. All public
        # identity, diagnosis and revision fields must survive the handoff.
        assert issue.pop("sequence") > 0
        return issue

    before = repair_issue(replicated_api)
    # A catalog issuer also owns durable cursors, independent of the
    # data gateway and of the catalog voter that wins the next election.
    jobs = (
        cluster.metadata_public_urls[1]
        + f"{table}/artifacts/{DOCUMENT_UNITS_ARTIFACT}/reprocess-jobs"
    )
    queued = replicated_api.s.post(jobs, json={"advance": False}, timeout=10)
    assert queued.status_code == 202, queued.text
    job = queued.json()
    assert job["phase"] == "queued"
    # Only the other gateways return. Neither can use a result cached by
    # the gateway that admitted the replay.
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    recovered = type(replicated_api)(replicated_api.s, cluster.data_api_urls[1], None)
    source = read_committed_document(recovered, path.split("/artifacts/")[0])
    assert source["version"] == "1"
    restored = recovered.s.get(f"{jobs}/{job['job_id']}", timeout=10)
    assert restored.status_code == 200, restored.text
    assert restored.json() == job
    observed = wait_until(
        lambda: recovered.get(f"{path}?detail=raw"),
        timeout_s=15,
        ready_when=lambda result: result is not None,
    )
    assert observed is not None
    assert repair_issue(recovered) == before
    assert observed["generation"] == selected["generation"]
    assert json.loads(observed["manifest_json"]) == json.loads(
        selected["manifest_json"]
    )
    assert json.loads(observed["state_json"]) == json.loads(selected["state_json"])


@both_replication_backends
def test_distributed_extraction_recreate(three_by_three_backup_cluster, replicated_api):
    api = replicated_api
    table = f"extraction_recreate_{time.time_ns()}"
    api.create_table(table, indexes={"units": _document_units_index_config()})
    read_committed_document(api, f"/tables/{table}/documents/doc", 404)
    path = _document_artifact_path(table, "doc", DOCUMENT_UNITS_ARTIFACT)

    def publish(body):
        source = "data:text/plain;base64," + base64.b64encode(body).decode("ascii")
        api.batch_write(
            table,
            inserts={
                "doc": {
                    "url": source,
                    "filename": "input.txt",
                    "mime_type": "text/plain",
                    "version": body.decode("ascii"),
                },
            },
            sync_level="full_index",
        )
        current = wait_until(
            lambda: _manifest_ready(api, table, "doc"),
            ready_when=lambda m: m is not None and m["source_url"] == source,
            timeout_s=45,
        )
        assert current is not None, three_by_three_backup_cluster.debug_logs()
        # Background publication may have advanced before this read.
        # A replay receipt from the previous document must never carry over.
        assert current["generation"] >= 1
        assert not json.loads(current["manifest_json"]).get("reprocess_sequence")
        return current

    def replay(previous):
        receipt = _request_artifact_replay(api, path, three_by_three_backup_cluster)
        sequence = receipt["accepted_sequence"]
        selected = wait_until(
            lambda: _manifest_ready(api, table, "doc"),
            ready_when=lambda m: (
                m is not None
                and json.loads(m["manifest_json"]).get("reprocess_sequence") == sequence
            ),
            timeout_s=45,
        )
        assert selected is not None, three_by_three_backup_cluster.debug_logs()
        assert selected["generation"] > previous["generation"]
        assert selected["source_fingerprint"] == previous["source_fingerprint"]
        return sequence

    first = publish(b"before")
    original = replay(first)
    api.batch_write(table, deletes=["doc"], sync_level="full_index")
    read_committed_document(api, f"/tables/{table}/documents/doc", 404)
    removed = api._request("GET", f"{path}?detail=raw")
    assert removed.status_code == 404, removed.text[:1000]
    recreated = publish(b"after")
    assert first["source_fingerprint"] != recreated["source_fingerprint"]
    assert replay(recreated) > original


@both_replication_backends
def test_distributed_changed_units(three_by_three_backup_cluster, replicated_api):
    _assert_extraction_changed_units(replicated_api, three_by_three_backup_cluster)


@both_replication_backends
def test_distributed_derived_chunks(three_by_three_backup_cluster, replicated_api):
    _assert_artifact_full_text_three_shards(
        replicated_api, three_by_three_backup_cluster
    )


@both_replication_backends
@pytest.mark.parametrize(
    "index_after_chunks", [False, True], ids=["before_rows", "after_chunks"]
)
def test_distributed_chunk_embeddings(
    three_by_three_backup_cluster, replicated_api, openai_embedder, index_after_chunks
):
    _assert_artifact_chunk_embeddings(
        replicated_api,
        openai_embedder,
        index_after_chunks,
        three_by_three_backup_cluster,
    )


@both_replication_backends
def test_distributed_chunk_vector_replacement(
    three_by_three_backup_cluster, replicated_api, progressive_openai_embedder
):
    _assert_artifact_chunk_vector_replacement(
        replicated_api,
        progressive_openai_embedder.url,
        provider=progressive_openai_embedder,
    )


def _advance_rotation(
    api, path, response, cluster, count=1, *, shards=1, restart=False
):
    assert response.status_code == 202, response.text
    job = response.json()
    status = path + f"/reprocess-jobs/{job['job_id']}"
    scanned, pending = 0, shards
    restarted = False

    if restart:
        # This gateway has a different job on the same table and artifact.
        # A misrouted retry must never operate on that job.
        peer = cluster.data_api_urls[1] + path + "/reprocess-jobs"
        created = api.s.post(peer, json={"advance": False}, timeout=10)
        assert created.status_code == 202, created.text
        other = created.json()["job_id"]
        assert 0 < other < 2**53 and 0 < job["job_id"] < 2**53
        wrong = api.s.post(f"{peer}/{job['job_id']}/cancel", json={}, timeout=10)
        assert wrong.status_code == 404, wrong.text
        assert api.s.get(f"{peer}/{other}", timeout=10).json()["phase"] == "queued"
        assert api.s.post(f"{peer}/{other}/cancel", json={}, timeout=10).ok

    def recovered():
        check = api._request("GET", status)
        if check.status_code in (404, 502, 503, 504):
            return None
        check.raise_for_status()
        return check.json()

    def advance():
        nonlocal scanned, pending, restarted
        result = api.post(status + "/advance", {})
        assert 0 <= result["scanned"] - scanned <= pending * job["limit"], result
        scanned = result["scanned"]
        assert result["reprocessed"] == scanned and result["failed"] == 0, result
        if result["phase"] == "queued":
            # Installing the binding can defer the shard before admission.
            # A larger shard can also make partial progress on each advance.
            assert 0 < result["pending_shards"] <= pending and scanned <= count, result
            pending = result["pending_shards"]
            if restart and scanned and not restarted:
                # The accepting gateway owns this job, including the
                # independent resume key of each unfinished shard.
                issuer = cluster.data_procs[0]
                issuer.kill()
                issuer.wait(timeout=10)
                cluster.restart_crashed_node(metadata=False, index=0)
                restored = wait_until(recovered, timeout_s=30, interval_s=0.25)
                assert restored == result and "model_binding" not in restored
                restarted = True
            return None
        assert result["phase"] == "succeeded" and scanned == count, result
        return result

    assert wait_until(advance, timeout_s=90 if restart else 30, interval_s=0.25), (
        cluster.debug_logs()
    )
    assert not restart or restarted


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param(
            {
                "backend": "raft",
                "protect_primary": True,
                "protect_raft_transfer": True,
                "protect_raft_wal": True,
                "owner_volume": True,
            },
            id="raft",
        ),
        _quepaxa_backend(protect_quepaxa_replica=True, owner_volume=True),
    ],
    indirect=True,
)
def test_distributed_maintenance_jobs_reject_recreated_table_after_issuer_restart(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server, request
):
    cluster = three_by_three_backup_cluster
    assert cluster.backend == cluster.data_backend
    api, server, table, path, _, _, _, _, insert = _rotation_generator(
        replicated_api, pdf_ocr_e2e_server
    )
    insert("before", "a")
    gateways = [api] + [
        type(api)(api.s, url, None) for url in cluster.data_api_urls[1:]
    ]
    assert len(gateways) == 3

    def topology():
        placed = cluster.fully_replicated_topology(table, shard_count=1)
        if not placed:
            return None
        for gateway in gateways:
            observed = gateway._request("GET", f"/tables/{table}")
            if observed.status_code in (404, 502, 503, 504):
                return None
            observed.raise_for_status()
            if int(observed.json()["table_id"]) != placed[0]:
                return None
        return placed

    def queue(gateway, prefix):
        # Separate clients avoid serializing first use of the issuer journal
        # behind the API test client's request lock.
        ready = Barrier(2, timeout=10)

        def create(endpoint, field):
            import requests

            marker = f"{prefix}-{field}"
            ready.wait()
            response = requests.post(
                gateway.url + endpoint,
                json={"advance": False, field: marker},
                timeout=30,
            )
            assert response.status_code == 202, response.text
            job = response.json()
            assert job["phase"] == "queued" and job[field] == marker
            assert "owner_table_id" not in job and 0 < job["job_id"] < 2**53
            status = f"{endpoint}/{job['job_id']}"
            assert gateway.get(status) == job
            return status, job

        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [
                pool.submit(create, path + "/reprocess-jobs", "from_key"),
                pool.submit(create, f"/tables/{table}/repair/jobs", "cursor"),
            ]
            return dict(job.result() for job in jobs)

    def hidden(gateway, jobs, counts):
        for status, job in jobs.items():
            for method, action in (
                ("GET", ""),
                ("POST", "/advance"),
                ("POST", "/cancel"),
            ):
                response = gateway._request(
                    method, status + action, {} if action else None
                )
                assert response.status_code == 404, (gateway.url, action, response.text)
                for private in (
                    "private-job-",
                    str(job["job_id"]),
                    '"job_id"',
                    '"owner_table_id"',
                    '"table_id"',
                ):
                    assert private not in response.text
                counts[f"{action.lstrip('/') or 'get'}_{response.status_code}"] += 1

    original = wait_until(topology, timeout_s=90)
    assert original, cluster.debug_logs()
    # Both gateways own a first job for each route. Misrouted operations
    # must leave the peer's jobs untouched even before the table is dropped.
    issued = queue(api, "private-job-issuer")
    peer = queue(gateways[1], "private-job-peer")
    assert issued.keys().isdisjoint(peer)
    wrong_issuer = Counter()
    hidden(gateways[1], issued, wrong_issuer)
    hidden(api, peer, wrong_issuer)

    issuer = cluster.data_procs[0]
    issuer.kill()
    issuer.wait(timeout=10)
    # The stopped rotation plan must cover the issuer beside the session,
    # primary and change journal. Restart with no access to the old KEK.
    node = cluster.data_node_ids[0]
    replica = cluster.data_volumes[0] / f"data-{node}-replicas"
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    successor = keyring(cluster.root / "issuer-successor.json", "issuer-successor")
    markers = [
        part
        for field in ("from_key", "cursor")
        for part in embedded_markers(f"private-job-issuer-{field}".encode())
    ]
    assert_no_cleartext(replica, markers)
    rotated, _ = _rewrap_stopped_groups(
        cluster, replica, original[1], ring, successor, expect_issuer=True
    )
    store_ids = sorted({store["store_id"] for store in rotated.values()})
    assert len(store_ids) == len(rotated) == 4 and all(store_ids)
    assert_no_cleartext(replica, markers)
    cluster.voter_primary_keyrings[node] = successor
    cluster.restart_crashed_node(metadata=False, index=0)
    reopened = wait_until(topology, timeout_s=90)
    assert reopened == original, cluster.debug_logs()

    # Compare the entire persisted state before deleting anything. Losing
    # the issuer's store would otherwise also make stale requests return 404.
    def restored(gateway, jobs):
        counts = Counter()
        for status, job in jobs.items():
            observed = gateway.get(status)
            assert observed == job
            counts[observed["phase"]] += 1
        return counts

    recovered = restored(api, issued)
    unchanged = restored(gateways[1], peer)

    _delete_cluster_table_and_observe(cluster, api.s, table, *original)
    _rotation_generator(api, server, table)
    replacement = wait_until(topology, timeout_s=90)
    assert replacement and replacement[0] != original[0], cluster.debug_logs()
    fresh = queue(api, "private-job-replacement")
    old = issued | peer
    assert fresh.keys().isdisjoint(old)
    detached = Counter()
    for gateway in gateways:
        hidden(gateway, old, detached)
    controls = Counter()
    for status, job in fresh.items():
        assert api.get(status) == job
        cancelled = api.post(status + "/cancel", {})
        assert cancelled["job_id"] == job["job_id"]
        assert cancelled["phase"] == "cancelled" and "owner_table_id" not in cancelled
        controls[cancelled["phase"]] += 1

    # Commit only to the set of verified store identities. The rotation plan
    # and job responses contain local paths, key references and private bounds.
    receipt = {
        "case": request.node.name,
        "backend": cluster.data_backend,
        "table_ids": [original[0], reopened[0], replacement[0]],
        "stopped_voter": node,
        "verified_directories": len(store_ids),
        "store_ids_sha256": hashlib.sha256(
            json.dumps(store_ids, separators=(",", ":")).encode()
        ).hexdigest(),
        "recovered": recovered,
        "peer": unchanged,
        "fresh": controls,
        "wrong_issuer": wrong_issuer,
        "detached": detached,
    }
    request.node.user_properties.append(
        ("maintenance_job_recovery", json.dumps(receipt, separators=(",", ":")))
    )


@both_replication_backends
@pytest.mark.parametrize("mirror", [False, True], ids=["leaf", "downstream"])
def test_distributed_generator_rotation(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server, mirror
):
    cluster = three_by_three_backup_cluster
    shards = 1 if mirror else 3
    api, server, table, path, model, calls, rotate, _, _ = _rotation_generator(
        replicated_api, pdf_ocr_e2e_server, num_shards=shards
    )
    outputs = ["advice"]
    if mirror:
        api.put(
            _table_artifact_path(table, "mirror") + "/enrichment",
            {
                "kind": "asset",
                "source_artifact_name": "advice",
                "content_type": "text/plain",
                "producer": {"type": "copy"},
            },
        )
        outputs.append("mirror")

    keys = ["one", "two", "three"]
    if not mirror:
        keys += ["A-prefix", "B-prefix", "a", "b", "z", "J", "9", "0", "Z"]
    docs = {key: {"body": "example " + key} for key in keys}

    def published(revision, *, replay=None):
        observed = {}

        def ready():
            for key in docs:
                expected = replay if replay and key == "one" else revision
                for name in outputs:
                    path = _document_artifact_path(table, key, name) + "?detail=raw"
                    response = api._request("GET", path)
                    if response.status_code in (404, 503, 504):
                        return False
                    response.raise_for_status()
                    observed[key, name] = response.json().get("manifest_json")
                    if observed[key, name] != f"suggestion {expected}":
                        return False
            return model(revision) in calls()

        assert wait_until(ready, timeout_s=60), (
            observed,
            calls(),
            cluster.debug_logs(),
        )

    server.generator_text = "suggestion a"
    _seed_cluster_docs_when_writable(cluster, api.s, table, docs)
    published("a")
    # The original catalog can predate invocation receipts. Establish the
    # first attributed result, then select it by its recorded model.
    for revision, selection in (("b", "all"), ("c", "previous_model")):
        server.generator_model = model(revision)
        server.generator_text = f"suggestion {revision}"
        response = rotate(revision, reprocess={"selection": selection, "limit": 2})
        _advance_rotation(
            api,
            path,
            response,
            cluster,
            count=len(docs),
            shards=shards,
            restart=not mirror and revision == "b",
        )
        published(revision)

    # A manual request for a single key must run the current model again
    # and update its dependents without replaying the rest of the shard.
    server.generator_text = "suggestion d"
    endpoint = _document_artifact_path(table, "one", "advice") + "/reprocess"
    replay = api._request("POST", endpoint, {})
    assert replay.status_code == 202, (replay.text, cluster.debug_logs())
    assert replay.json()["accepted_sequence"] > 0, replay.text
    published("c", replay="d")


@both_replication_backends
def test_distributed_pdf_reader_rotation(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    cluster = three_by_three_backup_cluster
    api, server, table, path, model, insert, change = _rotation_reader(
        replicated_api, pdf_ocr_e2e_server, cluster=cluster
    )
    assert insert("pdf"), cluster.debug_logs()
    first = _settled_pdf_manifest(api, table, server, cluster)
    calls = server.stats()["requests"]
    assert calls and all(r["model"] == model + "@" + "a" * 40 for r in calls)
    before = len(calls)

    def replay(revision):
        response = change(revision, reprocess={"selection": "previous_model"})
        _advance_rotation(api, path, response, cluster)

    def replayed():
        current = _manifest_ready(api, table, "pdf")
        if current and current.get("reprocess", {}).get("status") == "published":
            return current

    replay("b")
    after = wait_until(replayed, timeout_s=60)
    assert after, (_manifest_ready(api, table, "pdf"), cluster.debug_logs())
    assert after["generation"] > first["generation"]
    receipt = json.loads(after["manifest_json"])["reprocess_sequence"]
    assert receipt == after["reprocess"]["accepted_sequence"] > 0
    replacements = server.stats()["requests"][before:]
    assert replacements and all(
        r["model"] == model + "@" + "b" * 40 for r in replacements
    )

    # The next accepted Raft position is overtaken while its reader is
    # blocked. The new PDF must publish without fulfilling that ticket.
    pdf = _region_window_pdf(1, footer="AB87654321")
    digest = hashlib.sha256(pdf).hexdigest()
    server.reader_release.clear()
    try:
        replay("c")

        def pending():
            current = _manifest_ready(api, table, "pdf") or {}
            observed = current.get("reprocess", {})
            if observed.get("status") == "pending" and any(
                r["model"] == model + "@" + "c" * 40 for r in server.stats()["requests"]
            ):
                return observed["accepted_sequence"]

        accepted = wait_until(pending, timeout_s=60)
        assert accepted and accepted > receipt, cluster.debug_logs()
        insert(
            "pdf",
            version="2",
            url="data:application/pdf;base64," + base64.b64encode(pdf).decode(),
        )
    finally:
        server.reader_release.set()

    def replaced():
        current = _manifest_ready(api, table, "pdf")
        if current and json.loads(current["manifest_json"]).get("pdf_sha256") == digest:
            return current.get("reprocess")

    status = wait_until(replaced, timeout_s=60)
    assert status, (_manifest_ready(api, table, "pdf"), cluster.debug_logs())
    assert (
        status["accepted_sequence"] == accepted and status["status"] == "superseded"
    ), status


@both_replication_backends
def test_distributed_pdf_review_preview_and_preserve(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    _assert_pdf_review_preview_and_preserve(
        replicated_api, pdf_ocr_e2e_server, three_by_three_backup_cluster
    )


# New document groups activate the full statement language up front.
# Denying a legacy decoder probe would leave the reader upgrade untouched.
_OCR_FAULT = "ANTFLY_TEST_UNAVAILABLE_OCR_DECODER"
requires_ocr_fault = pytest.mark.skipif(
    os.getenv(_OCR_FAULT) != "1",
    reason=f"set {_OCR_FAULT}=1 with -Dstatement-test-faults=true",
)


@pytest.fixture
def ocr_decoder_fault(tmp_path, monkeypatch):
    # Pass the path to every process before startup. The producer's
    # initial catalog remains available while this marker is absent.
    marker = tmp_path / "hold-ocr-reader"
    monkeypatch.setenv(_OCR_FAULT, str(marker))
    evidence = f"statement_test_delivery held={_OCR_FAULT}".encode()

    class Fault:
        def arm(self, cluster):
            self.offsets = {p: p.stat().st_size for p in cluster.data_log_paths}
            marker.touch()

        def observed(self):
            for path, offset in self.offsets.items():
                with path.open("rb") as log:
                    log.seek(offset)
                    if evidence in log.read():
                        return True
            return False

        def release(self):
            marker.unlink()

    return Fault()


@both_replication_backends
@requires_ocr_fault
def test_region_recovery_with_unavailable_decoder(
    ocr_decoder_fault, three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    cluster = three_by_three_backup_cluster
    server = pdf_ocr_e2e_server
    refused_before_ocr = []

    def check_admission():
        refused_before_ocr.append(ocr_decoder_fault.observed())

    def arm(table):
        # Settle producer registration on a non-PDF before measuring OCR.
        # The first publication may otherwise race the initial catalog scan.
        replicated_api.batch_write(
            table,
            inserts={
                "warmup": {
                    "filename": "warmup.txt",
                    "mime_type": "text/plain",
                    "url": "data:text/plain;base64,YWxwaGE=",
                }
            },
            sync_level="write",
        )
        assert wait_until(
            lambda: _manifest_ready(replicated_api, table, "warmup"), timeout_s=60
        ), cluster.debug_logs()
        ocr_decoder_fault.arm(cluster)
        server.before_png = check_admission

    table, _ = _write_region_pdf(
        replicated_api,
        server,
        1,
        5,
        "FOOTER",
        [],
        False,
        cluster=cluster,
        before_write=arm,
        sync_level="write",
    )
    manifest = _settled_pdf_manifest(replicated_api, table, server, cluster)
    assert refused_before_ocr == [True] * 3, refused_before_ocr
    assert not manifest["ocr_failed_page_numbers"]
    assert server.stats()["png_requests"] == 3, cluster.debug_logs()
    response = replicated_api.post(
        f"/tables/{table}/query",
        {
            "fields": ["provenance"],
            "order_by": [{"field": "_hierarchy.position"}],
            "limit": 2,
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "pdf"},
                    "level": "unit",
                }
            },
        },
    )
    [hit] = response["responses"][0]["hits"]["hits"]
    unit = hit["_source"]["provenance"]
    assert unit["method"] == "ocr_text_regions"
    assert unit["ocr_recovery"] is None


@both_replication_backends
@requires_ocr_fault
def test_review_with_unavailable_decoder(
    ocr_decoder_fault, three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    _assert_pdf_review_preview_and_preserve(
        replicated_api,
        pdf_ocr_e2e_server,
        three_by_three_backup_cluster,
        decoder_fault=ocr_decoder_fault,
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend()], indirect=True
)
@pytest.mark.parametrize("owner_link_fault", ["ocr_stage"], indirect=True)
def test_first_extraction_after_staging_crash(
    owner_link_fault, three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server
):
    cluster = three_by_three_backup_cluster
    server = pdf_ocr_e2e_server
    fault = owner_link_fault

    table, source = _write_region_pdf(
        replicated_api, server, 1, 5, "FOOTER", [], False, cluster=cluster
    )
    _settled_pdf_manifest(replicated_api, table, server, cluster)
    # The warmup document has already activated the OCR decoder. Interrupt
    # the first generation of a different document on that same shard.
    initial = server.stats()["png_requests"]
    fault.hold_extraction.set()
    replicated_api.batch_write(
        table,
        inserts={
            "staged": {
                "filename": "staged.pdf",
                "mime_type": "application/pdf",
                "url": source,
            }
        },
        sync_level="write",
    )
    assert fault.raft_seen.wait(30), cluster.debug_logs()
    assert server.stats()["png_requests"] == initial + 3
    voters = [
        i
        for i, node in enumerate(cluster.data_node_ids)
        if node != fault.extraction_publisher
    ]
    assert len(voters) == 2
    cluster.restart_cold_majority(metadata=False, voters=voters)
    resumed = type(replicated_api)(
        replicated_api.s, cluster.data_api_urls[voters[0]], None
    )
    read_committed_document(resumed, f"/tables/{table}/documents/staged")
    manifest = wait_until(
        lambda: _manifest_ready(resumed, table, "staged"), timeout_s=45
    )
    assert manifest is not None, cluster.debug_logs()
    assert manifest["generation"] == 1
    assert manifest["unit_count"] == 1
    assert server.stats()["png_requests"] == initial + 3, cluster.debug_logs()
