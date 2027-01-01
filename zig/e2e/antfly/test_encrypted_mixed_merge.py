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

"""Recover generated and external vectors after guarded merges and QuePaxa rollback."""

import base64
import hashlib
import os
import secrets
import struct
import time
from functools import partial
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, vector_markers
from replication_recovery_workload import assert_generated_coverage
from test_encrypted_mixed_rejoin import (
    _POSTING_UNAVAILABLE,
    _interrupt_journal_publication,
    _check_local_postings,
    _owned,
    _ranges,
    _recover_placement_indexes,
)
from test_hourly_statement import (
    exact_hourly_total,
    hourly_read_response,
    statement_read_time,
)
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector
from test_online_merge_recovery import owner_link_fault as _owner_link_fault
from test_statement_merge import _bounds, _definition, _page_witness

owner_link_fault = _owner_link_fault


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend, owner_link_fault, sparse",
    [
        pytest.param(
            backend,
            "statement_merge",
            sparse,
            id=f"{backend}-sparse" if sparse else backend,
            marks=pytest.mark.skipif(
                backend != "raft" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        )
        for backend in ("quepaxa-atomic", "raft", "quepaxa")
        for sparse in ((False, True) if backend != "quepaxa" else (False,))
    ],
    indirect=["owner_link_fault"],
)
def test_encrypted_mixed_merge_rejoin(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
    owner_link_fault,
    sparse,
):
    _run_mixed_merge(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        backend,
        fault=owner_link_fault,
        sparse=sparse,
    )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize(
    "owner_link_fault",
    [pytest.param("statement_merge", id="guarded_adoption")],
    indirect=True,
)
def test_encrypted_guarded_merge_adoption_restarts(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    owner_link_fault,
):
    _run_mixed_merge(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        "quepaxa-atomic",
        fault=owner_link_fault,
        interrupt=True,
    )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.getenv("ANTFLY_TEST_INELIGIBLE_MERGE_PAGE") != "1",
    reason="requires ANTFLY_TEST_INELIGIBLE_MERGE_PAGE=1 and -Dstatement-test-faults=true",
)
@pytest.mark.parametrize(
    "backend, owner_link_fault",
    [
        ("raft", "statement_merge"),
        pytest.param(
            "quepaxa-atomic",
            "statement_merge",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        ),
    ],
    indirect=["owner_link_fault"],
)
def test_encrypted_mixed_merge_retries_after_generated_page_refusal(
    monkeypatch,
    tmp_path,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
    owner_link_fault,
):
    marker = (tmp_path / "refuse-next-page").resolve()
    monkeypatch.delenv("ANTFLY_TEST_INELIGIBLE_MERGE_PAGE")
    monkeypatch.setenv("ANTFLY_TEST_STALE_MERGE_VECTOR", str(marker))
    _run_mixed_merge(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        backend,
        fault=owner_link_fault,
        refuse_page=marker,
    )


def _assert_statement_seal(seal):
    """Direct parent replies carry the full ML-DSA-87 witness, even on retry."""
    assert isinstance(seal, dict)
    assert set(seal) == {"classical", "digest", "witness"}

    def decode(field, size):
        encoded = seal[field]
        assert isinstance(encoded, str) and len(encoded) == (size * 8 + 5) // 6, field
        raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), validate=True)
        assert base64.b64encode(raw).rstrip(b"=") == encoded.encode(), field
        assert len(raw) == size and any(raw), field
        return raw

    classical = decode("classical", 64)
    witness = decode("witness", 2592 + 4627)
    assert any(witness[:2592]) and any(witness[2592:])
    assert (
        decode("digest", 32)
        == hashlib.sha256(
            b"antfly/statement/evidence/v1" + classical + witness
        ).digest()
    )


def test_merge_requires_bound_statement_witness():
    def encode(value):
        return base64.b64encode(value).rstrip(b"=").decode()

    classical = b"c" * 64
    witness = b"p" * 2592 + b"s" * 4627
    seal = {
        "classical": encode(classical),
        "witness": encode(witness),
        "digest": encode(
            hashlib.sha256(
                b"antfly/statement/evidence/v1" + classical + witness
            ).digest()
        ),
    }
    _assert_statement_seal(seal)
    for invalid in (
        list(classical),
        {k: v for k, v in seal.items() if k != "witness"},
        {**seal, "witness": encode(witness[:-1])},
        {**seal, "witness": encode(witness[:-1] + b"x")},
        {**seal, "classical": encode(b"a" * 64)},
    ):
        with pytest.raises(AssertionError):
            _assert_statement_seal(invalid)


class _ParentReplies:
    """Observe signed parent outcomes and lose a receiver seal after apply."""

    def __init__(self, fault, table_id, donor, receiver, interrupt):
        self.fault = fault
        self.table_id = table_id
        self.donor = donor
        self.receiver = receiver
        self.hold = interrupt
        self.epoch = 0
        self.proofs = {}
        self.changed = False
        self.ineligible = None
        self.observe_owner = fault.observe_response
        fault.block = self.begin
        fault.observe_response = self.observe
        fault.drop_reply = self.drop

    def begin(self, index, body):
        # This dictionary belongs to the proxy. The original wire bytes go
        # to the actual owner. Never count an old in-flight RPC after restart.
        if (
            body.get("_fault_path", "").endswith("/statement-install")
            and body.get("table_id") == self.table_id
            and body.get("group") in (self.donor, self.receiver)
        ):
            with self.fault.lock:
                body["_round"] = self.epoch
        return False

    def observe(self, index, body, response):
        self.observe_owner(index, body, response)
        if "_round" not in body or response.status_code != 200:
            return
        reply = response.json()
        group = body["group"]
        with self.fault.lock:
            if "ineligible" in reply:
                self.ineligible = (group, reply["ineligible"])
            if "frozen" in reply and self.hold:
                proof = (body["digest"], reply["frozen"])
                key = (body["_round"], group)
                self.changed |= self.proofs.setdefault(key, proof) != proof
                body["_drop_seal"] = group == self.receiver

    def drop(self, index, body):
        if not body.get("_drop_seal"):
            return False
        self.fault.reply_dropped.set()
        return True

    def captured(self, backend):
        with self.fault.lock:
            assert not self.changed, "different seal for the same parent"
            proofs = [
                self.proofs.get((self.epoch, g)) for g in (self.donor, self.receiver)
            ]
            if not all(proofs) or not self.fault.reply_dropped.is_set():
                return None
        (first, left), (second, right) = proofs
        assert first == second and len(first) == 32 and any(first)
        # FrozenWire signs the committed prefix only for QuePaxa. Raft
        # signs the ordered term/index and explicitly sends a null prefix.
        assert backend in ("raft", "quepaxa")
        widths = {"plan": 32, "bounds": 32, "copy": 32}
        if backend == "quepaxa":
            widths["prefix_hash"] = 32
        for proof in (left, right):
            assert isinstance(proof, dict)
            assert proof["index"] > 0 and proof["term"] > 0
            if backend == "raft":
                assert proof["prefix_hash"] is None
            _assert_statement_seal(proof["signature"])
            for field, width in widths.items():
                value = proof[field]
                assert isinstance(value, list) and len(value) == width, field
                assert all(type(b) is int and 0 <= b <= 255 for b in value), field
                assert any(value), field
        assert left["plan"] == right["plan"] and left["lineage"] == right["lineage"]
        assert left["bounds"] != right["bounds"] and left["copy"] != right["copy"]
        return proofs

    def resumed(self):
        with self.fault.lock:
            self.epoch += 1
            self.fault.reply_dropped.clear()

    def rejected(self, expected_group, backend):
        with self.fault.lock:
            if self.ineligible is None:
                return False
            group, proof = self.ineligible
        assert group == expected_group and proof["sequence"] == 0
        owner = proof["owner"]
        _assert_statement_seal(owner["signature"])
        assert bool(owner.get("quepaxa")) == (backend == "quepaxa")
        if backend == "raft":
            assert owner["term"] > 0
        return True

    def release(self, cluster):
        with self.fault.lock:
            self.hold = False
        self.fault.heal(data_procs=cluster.data_procs)


def _merge_ranges(
    cluster,
    table,
    initial,
    ranges,
    rollback,
    fault,
    interrupt,
    staged,
    refuse_page=None,
):
    table_id, groups = initial
    donor, receiver, third = sorted(groups, key=lambda group: ranges[group][0])
    for group, key in (
        (donor, "0:small"),
        (receiver, "8:base"),
        (third, "z:untouched"),
    ):
        assert _owned([key], ranges[group]) == {key}
    original = cluster.last_metadata_snapshots[0]
    definition = _definition(original, table_id)
    physical = quote(definition["name"], safe="")
    nomination = {
        "transition_id": time.time_ns(),
        "donor_group_id": donor,
        "receiver_group_id": receiver,
        "allow_doc_identity_reassignment": True,
    }
    phase = backups._statement_merge_observer(
        original,
        table_id,
        donor,
        receiver,
        cluster.data_node_ids,
        transition_id=nomination["transition_id"],
    )

    def observe(snapshot):
        if not rollback:
            return phase(snapshot)
        assert (
            _definition(snapshot, table_id)["statement_timeline"]
            == (definition["statement_timeline"])
        )
        assert _bounds(snapshot, table_id) == ranges
        assert backups._placement_rosters(snapshot, groups) == {
            group: set(cluster.data_node_ids) for group in groups
        }
        matching = [
            row
            for row in snapshot["merge_transitions"]
            if row["transition_id"] == nomination["transition_id"]
            or row["donor_group_id"] in groups
            or row["receiver_group_id"] in groups
        ]
        if not matching:
            return None
        (record,) = matching
        assert all(record[key] == value for key, value in nomination.items())
        assert record.get("online") is None
        if record["phase"] in ("rolling_back", "rolled_back"):
            assert record["rollback_reason"] == "statement merge cancelled"
        else:
            assert record["phase"] in ("prepare", "cutover_pending")
            assert record.get("rollback_reason") is None
        return record["phase"]

    route = cluster.wait_for_metadata_work_owner()

    def next_route():
        nonlocal route
        cluster.assert_processes_alive()
        index = route
        route = (route + 1) % len(cluster.metadata_admin_urls)
        return index

    def submit(remaining):
        # Metadata receives only service credentials, including in the row
        # grant case where the document session authenticates as admin.
        url = cluster.metadata_admin_urls[next_route()]
        return requests.post(
            f"{url}/internal/v1/tables/{physical}/merge",
            headers=backups.internal_service_headers(),
            json=nomination,
            timeout=min(20, remaining),
        )

    def rejected():
        return replies.rejected(
            receiver if refuse_page is not None else donor, cluster.backend
        )

    def accepted(remaining):
        response = cluster.metadata_snapshot_response(
            next_route(), request_timeout_s=min(2, remaining)
        )
        if response.status_code in (502, 503, 504):
            return False
        return observe(backups._check_response(response)) is not None or (
            rollback and rejected()
        )

    def states():
        cluster.assert_processes_alive()
        return [
            observe(snapshot) if snapshot is not None else "unavailable"
            for snapshot in cluster.metadata_snapshots(
                request_timeout_s=3, annotate_names=False
            )
        ]

    replies = (
        _ParentReplies(fault, table_id, donor, receiver, interrupt)
        if fault is not None
        else None
    )
    if refuse_page is not None:
        # Two pages were ordered before the deliberately inconsistent
        # version and its genuine vector proof reached the receiver.
        cursor_bytes = len(base64.b64encode(b"0:zzlarge"))
        poll = _page_witness(
            cluster, table_id, donor, cursor_bytes, event=b"stale-vector"
        )
        refuse_page.touch(exist_ok=False)
    try:
        backups._admit_metadata_transition(submit, accepted)
        if refuse_page is not None:
            assert wait_until(poll, timeout_s=180), cluster.debug_logs()
        if interrupt:

            def held():
                current = states()
                assert "finalized" not in current
                if all(state == "cutover_pending" for state in current):
                    return replies.captured(cluster.backend)
                return None

            seal = wait_until(held, timeout_s=180, interval_s=0.25)
            assert seal, cluster.debug_logs()
            inspect_stopped = staged(physical, receiver)
            voters = (0, 1, 2)
            cluster.restart_cold_majority(
                metadata=False, voters=voters, inspect_stopped=inspect_stopped
            )
            cluster.restart_cold_majority(metadata=True, voters=voters)
            replies.resumed()
            replay = wait_until(held, timeout_s=180, interval_s=0.25)
            assert replay == seal, cluster.debug_logs()
            staged(physical, receiver)
    finally:
        if replies is not None:
            replies.release(cluster)

    def settled():
        current = states()
        if rollback:
            # A terminal record can be reclaimed between polls. Require a
            # signed refusal and the complete original roster on every voter.
            if refuse_page is not None:
                # A new nomination must never consume a previous terminal row.
                return rejected() and all(state is None for state in current)
            return rejected() and all(
                state in (None, "rolled_back") for state in current
            )
        return all(state == "finalized" for state in current)

    assert wait_until(settled, timeout_s=180, interval_s=0.25), cluster.debug_logs()
    expected = groups if rollback else groups - {donor}
    result = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=len(expected)),
        timeout_s=90,
    )
    assert result == (table_id, expected), cluster.debug_logs()
    return result


def _check_sealed_receiver(session, url, receiver, physical, vector):
    response = session.post(
        f"{url}/internal/v1/groups/{receiver}/tables/{physical}/query",
        headers={"Authorization": None, **backups.internal_service_headers()},
        json={
            "embeddings": {"generated": vector},
            "indexes": ["generated"],
            "limit": 4,
        },
        timeout=10,
        allow_redirects=False,
    )
    if response.status_code == 503:
        # A sealed reader may refuse the read. No partial hits,
        # document bytes or revision may accompany that refusal.
        if response.content not in _POSTING_UNAVAILABLE:
            pytest.fail("unexpected sealed receiver query refusal")
        return
    assert response.status_code == 200
    (result,) = response.json()["responses"]
    assert not result.get("error")
    hits = result["hits"]["hits"]
    assert [backups._source_id(hit) for hit in hits] == ["8:base"]


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend, owner_link_fault",
    [
        pytest.param("raft", "statement_merge", id="raft"),
        pytest.param(
            "quepaxa-atomic",
            "statement_merge",
            id="quepaxa-atomic",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        ),
    ],
    indirect=["owner_link_fault"],
)
def test_encrypted_generated_sparse_merge_restarts(
    protected_index_cluster,
    slow_inference_embedder,
    backend,
    owner_link_fault,
):
    # A sparse generator alone must require a proof even without any dense
    # consumers. Only the model's output determines the winning source.
    provider = slow_inference_embedder
    atomic = backend == "quepaxa-atomic"
    with (
        protected_index_cluster("quepaxa" if atomic else "raft") as cluster,
        requests.Session() as session,
    ):
        cut = _merge_generated_sparse(
            cluster, session, provider, atomic, owner_link_fault
        )
    assert provider.transient_embedding_requests == 0
    assert len(provider.received_model_identities) == cut


def _merge_generated_sparse(cluster, session, provider, atomic, fault):
    model = "antfly-sparse-v1"
    voters = (0, 1, 2)
    table = f"encrypted_sparse_merge_{time.time_ns()}"
    index = {
        "type": "embeddings",
        "field": "content",
        "sparse": True,
        "embedder": {"provider": "antfly", "model": model, "api_url": provider.url},
        "publication_policy": "atomic" if atomic else "progressive",
    }
    backups._create_full_roster_table(
        cluster, session, table, {"num_shards": 3, "indexes": {"generated": index}}
    )
    original = wait_until(
        lambda: cluster.fully_replicated_topology(table), timeout_s=90
    )
    assert original, cluster.debug_logs()
    before = _ranges(cluster, original)
    markers = []
    for weights in ((1.5, 0.5), (0.25, 1.0)):
        markers.extend(vector_markers(struct.pack("<2I2f", 7, 42, *weights)))

    def document(word):
        row = {"content": f"{word} body {secrets.token_hex(24)}"}
        markers.extend(backups._retained_row_markers(row))
        return row

    rows = {
        "0:small": document("alpha"),
        "8:base": document("beta"),
        "z:untouched": document("gamma"),
    }
    # The fixture gives alpha a unique maximum weight for term 7. Probe
    # with raw coordinates throughout, so a query cannot invoke the model.
    query = {"indices": [7], "values": [1.0]}

    def coverage(api, ranges):
        assert_generated_coverage(
            session,
            api,
            table,
            0,
            len(rows),
            expected_by_shard={
                str(group): {"produced": len(_owned(rows, bounds)), "skipped": 0}
                for group, bounds in ranges.items()
            },
        )

    def check(topology, winner, floor=None, previous=None, *, cold=False):
        ranges = _ranges(cluster, topology)
        for api in cluster.data_api_urls:
            coverage(api, ranges)
        backups._check_vector_probes(
            cluster, session, table, [("generated", query, winner)]
        )
        postings = _check_local_postings(
            cluster,
            session,
            topology,
            ranges,
            voters,
            {"generated": (query, rows)},
            set(),
            time.monotonic() + 45,
            phase="merge",
        )
        backups._assert_group_local_rows(cluster, topology, rows, voters=voters)
        if cold:
            cluster.mixed_index_recovery = {
                "groups": list(ranges),
                "restarts": 1,
                "stopped": sorted(audited),
                "rotated": [],
                "quorums": [],
                "cold": postings,
            }
        return backups._restored_split_statement(
            session,
            cluster.data_api_urls[0],
            table,
            topology[1],
            rows,
            floor=floor,
            previous=previous,
            admission_log=cluster.data_log_paths[0],
        )

    backups._seed_online_merge_setup_docs(cluster, session, table, rows)
    floor = check(original, "0:small")
    assert provider.received_corpus_model_identities
    provider.arm_transient_embedding_failures(model)
    cut = len(provider.received_model_identities)

    def quiet():
        assert provider.transient_embedding_requests == 0
        assert len(provider.received_model_identities) == cut

    def stopped():
        quiet()
        for node in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster._data_volume(node), node, markers)

    def staged(physical, receiver):
        for api, url in zip(cluster.data_api_urls, cluster.data_urls, strict=True):
            coverage(api, before)
            _check_sealed_receiver(session, url, receiver, physical, query)
        quiet()
        return stopped

    # Lose the receiver's signed seal. Its exact donor proof checksum and
    # both parent decisions must survive a cold data and metadata restart.
    merged = _merge_ranges(
        cluster,
        table,
        original,
        before,
        rollback=False,
        fault=fault,
        interrupt=True,
        staged=staged,
    )
    floor = check(merged, "0:small", floor)
    quiet()

    # Supersede the adopted receipt and move the winning posting. Only
    # this explicit replacement, with fresh source bytes, may use the model.
    corpus = len(provider.received_corpus_model_identities)
    provider.release_transient_embedding_failures()
    previous = dict(rows)
    changes = {"0:small": document("beta"), "8:base": document("alpha")}
    rows.update(changes)
    backups._batch_cluster_docs_when_writable(
        cluster, session, table, inserts=changes, sync_level="full_index", timeout_s=60
    )
    floor = check(merged, "8:base", floor, previous)
    assert len(provider.received_corpus_model_identities) > corpus
    provider.arm_transient_embedding_failures(model)
    cut = len(provider.received_model_identities)

    audited = []

    def audit():
        stopped()
        default_ring = Path(
            cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
        )
        for node in cluster.data_node_ids:
            ring = cluster.voter_primary_keyrings.get(node, default_ring)
            root = cluster._data_volume(node) / f"data-{node}-replicas"
            identity = (root / "root_identity.checkpoint").read_bytes()
            for group in merged[1]:
                (primary, owner), _ = backups._table_directory_stores(
                    root, group, identity, cluster.backend
                )
                backups.verify_index_lsm(
                    cluster.cli_binary, primary, owner, ring, "generated", "sparse"
                )
                audited.append([group, node])

    cluster.restart_cold_majority(metadata=False, voters=voters, inspect_stopped=audit)
    restored = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=2), timeout_s=90
    )
    assert restored == merged, cluster.debug_logs()
    check(restored, "8:base", floor, cold=True)
    quiet()
    return cut


def _run_mixed_merge(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
    *,
    fault=None,
    interrupt=False,
    row_access=None,
    refuse_page=None,
    sparse=False,
):
    guarded = backend == "quepaxa-atomic"
    if guarded:
        backend = "quepaxa"
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    with protected_index_cluster(
        backend,
        auth_enabled=row_access is not None,
    ) as cluster:
        with requests.Session() as session:
            if row_access is not None:
                assert guarded
                from test_auth import _basic_auth

                session.headers["Authorization"] = _basic_auth(
                    "admin", backups.AUTH_BOOTSTRAP_PASSWORD
                )
            cut = _merge_and_rejoin(
                cluster,
                session,
                provider,
                guarded=guarded,
                fault=fault,
                interrupt=interrupt,
                row_access=row_access,
                refuse_page=refuse_page,
                sparse=sparse,
            )
    assert provider.stats() == cut


def _merge_and_rejoin(
    cluster,
    session,
    provider,
    *,
    guarded,
    fault,
    interrupt,
    row_access=None,
    refuse_page=None,
    sparse=False,
):
    # Seed a unique winner in the donor, receiver and untouched range for
    # each index. The merge may remap internal row IDs on the receiver.
    generated = {"0:small": "alpha", "8:base": "beta", "z:untouched": "gamma"}
    winners = tuple(generated)
    discarded = "0:gone"
    if refuse_page is not None:
        # Its proof is on page one, before the witnessed 0:small cursor.
        # It must survive rollback but never be adopted by the next attempt.
        generated[discarded] = "retrieval"
        # Page two holds only the oversized row. The next page must be
        # rejected by the ordinary generated-input check before proposal.
        generated["0:zzproof"] = "retrieval"
    documents = {
        key: {"content": f"{word} {secrets.token_hex(24)}"}
        for key, word in generated.items()
    }
    if row_access is not None:
        for document in documents.values():
            document["tier"] = secrets.token_hex(24)
    # The random hex key and 0:small fit in the first bounded page.
    # The oversized row separates two sets of generated vectors.
    large = "0:zzlarge" if refuse_page is not None else "0:large"
    documents[large] = {"payload": "x" * (2 * 1024 * 1024)}
    profiles = {
        f"{prefix}:{secrets.token_hex(24)}": i
        for prefix, i in zip(("0", "8", "z"), (7, 31, 13), strict=True)
    }
    old = next(iter(profiles))
    new = f"0:{secrets.token_hex(24)}"
    retired = set()
    all_voters = (0, 1, 2)

    # Give each stripped primary a dense and an independently addressable
    # sparse posting. The replacement deliberately changes only its terms.
    markers = backups._retained_row_markers(dict(enumerate([*profiles, new])))

    retired_terms = set()
    term_seeds = {new: 41}

    def term_ids(key):
        base = 100 * term_seeds.get(key, profiles[key])
        return [base + j for j in (1, 4, 9, 16)]

    def profile_doc(key):
        doc = _leann_doc("profiles", profiles[key])
        if sparse:
            terms = term_ids(key)
            weights = [profiles[key] + j / 8 for j in (1, 3, 5, 7)]
            doc["_embeddings"]["terms"] = {
                str(t): w for t, w in zip(terms, weights, strict=True)
            }
            markers.extend(vector_markers(struct.pack("<4I4f", *terms, *weights)))
        return doc

    def coverage(api, ranges):
        skipped = {*profiles, large}
        by_shard = {
            str(group): {
                "skipped": len(_owned(skipped, bounds)),
                "produced": len(_owned(generated, bounds)),
            }
            for group, bounds in ranges.items()
        }
        assert_generated_coverage(
            session,
            api,
            table,
            len(skipped),
            len(generated),
            expected_by_shard=by_shard,
        )

    def rankings(table, voters, ranges):
        probes = [("profiles", _leann_vector(i), key) for key, i in profiles.items()]
        probes.extend(
            ("generated", vector, key)
            for key, vector in zip(
                winners,
                ([1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]),
                strict=True,
            )
        )
        if sparse:
            for key in profiles:
                for term in term_ids(key):
                    probes.append(("terms", {"indices": [term], "values": [1.0]}, key))
            for term in sorted(retired_terms):
                probes.append(("terms", {"indices": [term], "values": [1.0]}, None))
        apis = [cluster.data_api_urls[i] for i in voters]
        backups._check_vector_probes(
            cluster, session, table, probes, apis=apis, retired_sources=retired
        )
        for api in apis:
            coverage(api, ranges)

        if row_access is not None:
            row_access(cluster, table, documents, voters)

    # Progressive producers have no atomic publication boundary on QuePaxa.
    # Require a signed refusal and the original cover. Both successful modes
    # must publish the receiver and remove the donor in one metadata cut.
    rollback = cluster.backend == "quepaxa" and not guarded
    shard_count = 3 if rollback else 2
    table = f"encrypted_statement_merge_{time.time_ns()}"
    backups._create_full_roster_table(
        cluster,
        session,
        table,
        {
            "num_shards": 3,
            "indexes": {
                "profiles": _leann_index_definition(),
                **(
                    {"terms": {"type": "embeddings", "external": True, "sparse": True}}
                    if sparse
                    else {}
                ),
                "generated": {
                    **backups._generated_index_definition(provider, chunked=False),
                    "publication_policy": "atomic" if guarded else "progressive",
                },
            },
        },
    )
    original = wait_until(
        lambda: cluster.fully_replicated_topology(table), timeout_s=90
    )
    assert original, cluster.debug_logs()
    before = _ranges(cluster, original)
    endpoint = cluster.data_api_urls[0]
    read_statement = partial(
        backups._restored_split_statement,
        session,
        endpoint,
        table,
        admission_log=cluster.data_log_paths[0],
    )
    # A full placement roster can precede statement admission on a newly
    # mounted owner. Require an empty, ordered cut across every shard before
    # submitting the first batch. Carry its floor through the entire merge.
    floor = read_statement(original[1], {})
    first = {large: documents[large]}
    backups._seed_cluster_docs_when_writable(cluster, session, table, first)
    floor = read_statement(original[1], first, floor=floor, previous={})
    backups._seed_online_merge_setup_docs(
        cluster, session, table, {key: documents[key] for key in generated}
    )
    expected = dict(documents)
    floor = read_statement(original[1], expected, floor=floor, previous=first)
    for key in profiles:
        profile = profile_doc(key)
        if sparse and key == old:
            profile["body"] = "before primary edit"
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {key: profile}
        )
        previous = expected
        expected = {**previous, key: {"body": profile["body"]}}
        floor = read_statement(original[1], expected, floor=floor, previous=previous)
    rankings(table, all_voters, before)
    if sparse:
        # Split the donor's three physical versions. Its original dense
        # output survives a primary-only edit and a subsequent sparse-only
        # edit. Neither inherited slot may be regenerated during transfer.
        previous = expected
        expected = {
            **previous,
            old: {"body": _leann_doc("profiles", profiles[old])["body"]},
        }
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {old: expected[old]}, sync_level="full_index"
        )
        floor = read_statement(original[1], expected, floor=floor, previous=previous)
        rankings(table, all_voters, before)
        retired_terms.update(term_ids(old))
        term_seeds[old] = 53
        replacement = profile_doc(old)["_embeddings"]["terms"]
        backups._seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {old: {"_embeddings": {"terms": replacement}}},
            sync_level="full_index",
        )
        floor = read_statement(original[1], expected, floor=floor)
        rankings(table, all_voters, before)
    # Carry a paginated read's actual token across the physical cover change.
    page, issue = hourly_read_response(
        session,
        f"{endpoint}/tables/{table}/query",
        {
            "profile": True,
            "order_by": [{"field": "_id"}],
            "limit": 1,
            "consistency": {"mode": "at_least", "minimum_revision_token": floor[1]},
        },
    )
    assert issue is None, issue
    instant = statement_read_time(page, len(original[1]), "at_least", minimum=floor[0])
    assert {read["group_id"] for read in page["shard_reads"]} == original[1]
    assert exact_hourly_total(page, len(expected))
    (hit,) = page["hits"]["hits"]
    assert hit["_id"] == min(expected) and hit["_source"] == expected[hit["_id"]]
    floor = instant, page["revision_token"]
    provider.deny_requests()
    cut = provider.stats()
    assert cut["successful_requests"] > 0
    for key in generated:
        markers.extend(backups._retained_row_markers(documents[key]))
    for i in profiles.values():
        markers.extend(vector_markers(struct.pack("<8f", *_leann_vector(i))))

    def inspect_stopped():
        for node in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster._data_volume(node), node, markers)

    def staged(physical, receiver):
        # The receiver has already attested the complete private image.
        # Its generated index must still expose only its original source.
        for api, url in zip(cluster.data_api_urls, cluster.data_urls, strict=True):
            coverage(api, before)
            _check_sealed_receiver(session, url, receiver, physical, [1.0, 0.5, 0.25])
        assert provider.stats() == cut
        return inspect_stopped

    if refuse_page is not None:
        assert not rollback and not interrupt
        recovered = _merge_ranges(
            cluster, table, original, before, True, fault, False, staged, refuse_page
        )
        refuse_page.unlink()
        assert recovered == original and _ranges(cluster, recovered) == before
        backups._assert_group_local_rows(cluster, original, expected, voters=all_voters)
        rankings(table, all_voters, before)
        assert provider.stats() == cut

        # A stale private copy could still rank both original winners. First
        # prove every generated posting survived on the original owners.
        _check_local_postings(
            cluster,
            session,
            original,
            before,
            all_voters,
            {"generated": ([1.0, 1.0, 1.0], generated)},
            retired,
            time.monotonic() + 45,
            phase="rollback",
        )
        # Move the cut by deleting the staged generated row and changing an
        # authored vector in the same batch, without re-enabling the provider.
        if sparse:
            retired_terms.update(term_ids(old))
        profiles[old] = 23
        changed = profile_doc(old)
        markers.extend(vector_markers(struct.pack("<8f", *_leann_vector(23))))
        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={old: changed},
            deletes=(discarded,),
            sync_level="full_index",
        )
        retired.add(discarded)
        del generated[discarded]
        previous = expected
        expected = {**previous, old: {"body": changed["body"]}}
        del expected[discarded]
        floor = read_statement(original[1], expected, floor=floor, previous=previous)
        cluster.restart_cold_majority(metadata=True, voters=all_voters)
        cluster.restart_cold_majority(
            metadata=False, voters=all_voters, inspect_stopped=inspect_stopped
        )
        recovered = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=3),
            timeout_s=90,
        )
        assert recovered == original, cluster.debug_logs()
        assert _ranges(cluster, original) == before
        rankings(table, all_voters, before)
        assert provider.stats() == cut
        fault = None

    topology = _merge_ranges(
        cluster, table, original, before, rollback, fault, interrupt, staged
    )
    _, groups = topology
    ranges = _ranges(cluster, topology)
    floor = read_statement(groups, expected, floor=floor)
    (profile_group,) = [
        group for group, bounds in ranges.items() if _owned([old], bounds)
    ]
    rankings(table, all_voters, ranges)
    assert provider.stats() == cut

    def check(voters):
        assert {
            i for i, proc in enumerate(cluster.data_procs) if proc.poll() is None
        } == set(voters)
        snapshots = expected | dict.fromkeys(retired)
        backups._assert_group_local_rows(cluster, topology, snapshots, voters=voters)
        rankings(table, voters, ranges)
        indexes = {
            "profiles": (_leann_vector(7), profiles),
            "generated": ([1.0, 1.0, 1.0], generated),
        }
        if sparse:
            terms = sorted(retired_terms | {term_ids(key)[0] for key in profiles})
            indexes["terms"] = (
                {"indices": terms, "values": [1.0] * len(terms)},
                profiles,
            )
        postings = _check_local_postings(
            cluster,
            session,
            topology,
            ranges,
            voters,
            indexes,
            retired,
            time.monotonic() + 45,
            phase="rollback" if rollback else "merge",
        )
        for group in groups:
            for index in voters:
                backups._wait_for_active_leann(
                    cluster, group, cluster.data_node_ids[index], "profiles"
                )
        assert provider.stats() == cut
        return postings

    check(all_voters)
    # This voter knows the final topology but misses the replacement of
    # the original donor's external vector. It must discard both staged WAL
    # indexes and join the next majority without invoking the embedder.
    node = cluster.data_node_ids[2]
    cluster.data_procs[2].kill()
    cluster.data_procs[2].wait(timeout=10)
    replica = cluster._data_volume(node) / f"data-{node}-replicas"
    primary = replica / f"group-{profile_group}/table-db"
    staged = _interrupt_journal_publication(primary)
    assert_voter_no_cleartext(cluster._data_volume(node), node, markers)
    if sparse:
        retired_terms.update(term_ids(old))
    profiles[new] = profiles.pop(old)
    retired.add(old)
    batch = backups._batch_cluster_docs_when_writable(
        cluster,
        session,
        table,
        inserts={new: profile_doc(new)},
        deletes=(old,),
        offline_data=(2,),
        sync_level="full_index",
        timeout_s=60,
    )
    assert batch is not None and batch["inserted"] == 1
    previous = expected.copy()
    expected[new] = expected[old]
    expected[old] = None
    check((0, 1))
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    quorum = check((1, 2))
    backups._restored_split_statement(
        session,
        cluster.data_api_urls[2],
        table,
        groups,
        {key: value for key, value in expected.items() if value is not None},
        floor=floor,
        previous=previous,
        admission_log=cluster.data_log_paths[2],
    )
    assert all(not path.exists() for path in staged)
    recovery = _recover_placement_indexes(
        cluster, groups, markers, check, sparse=sparse
    )
    restored = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90,
    )
    assert restored == topology, cluster.debug_logs()
    assert _ranges(cluster, restored) == ranges
    assert check(all_voters) == recovery["cold"]
    cluster.mixed_index_recovery = dict(recovery, groups=list(ranges), quorums=[quorum])
    return cut


@pytest.mark.parametrize("fault", [None, "missing", "duplicate", "retired", "unowned"])
def test_merged_postings_check_each_voter_and_owner(monkeypatch, fault):
    from types import SimpleNamespace

    import test_encrypted_mixed_rejoin as mixed

    cluster = SimpleNamespace(
        last_metadata_snapshots=[{"tables": [{"name": "physical", "table_id": 42}]}],
        data_urls=["http://a", "http://b"],
        data_node_ids=[4, 6],
    )
    ranges = {20: ("", "m"), 30: ("m", None)}
    indexes = {
        "profiles": ([1.0], {"a-private", "b-private", "z-private"}),
        "generated": ([2.0], {"c-private", "d-private", "y-private"}),
    }
    calls = set()

    def post(url, *, headers, json, timeout, allow_redirects):
        assert headers["Authorization"] == "service" and not allow_redirects
        assert int(headers["X-Antfly-Timeout-Ms"]) == int(timeout * 1000) > 0
        assert json["limit"] >= 5
        (name,) = json["indexes"]
        calls.add((url, name))
        merged = "/groups/20/" in url
        keys = sorted(indexes[name][1])
        keys = keys[:2] if merged else keys[2:]
        if merged and name == "profiles" and url.startswith("http://b/"):
            if fault == "missing":
                keys.pop()
            elif fault is not None:
                keys.append(
                    {
                        "duplicate": "a-private",
                        "retired": "e-private",
                        "unowned": "z-private",
                    }[fault]
                )
        hits = [{"_id": key} for key in keys]
        result = {"responses": [{"hits": {"hits": hits}}]}
        return SimpleNamespace(status_code=200, json=lambda: result)

    monkeypatch.setattr(
        mixed, "internal_service_headers", lambda: {"Authorization": "service"}
    )
    monkeypatch.setattr(mixed, "wait_until", lambda observe, **kwargs: observe())

    def check():
        return _check_local_postings(
            cluster,
            SimpleNamespace(post=post),
            (42, set(ranges)),
            ranges,
            (0, 1),
            indexes,
            {"e-private"},
            time.monotonic() + 45,
            phase="merge",
        )

    if fault is None:
        assert check() == [
            [group, node, {"generated": count, "profiles": count}]
            for group, count in ((20, 2), (30, 1))
            for node in (4, 6)
        ]
    else:
        with pytest.raises(pytest.fail.Exception) as failure:
            check()
        report = str(failure.value)
        assert "group=20 side=0 index=profiles node=6" in report
        assert f"{fault}=1" in report and "private" not in report
    assert len(calls) == 8
