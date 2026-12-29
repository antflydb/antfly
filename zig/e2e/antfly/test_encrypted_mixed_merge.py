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

import os
import secrets
import struct
import time
from functools import partial

import pytest
import requests
import test_backup_restore as backups
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, vector_markers
from test_encrypted_mixed_rejoin import (
    _check_generated_coverage,
    _interrupt_journal_publication,
    _check_local_postings,
    _ranges,
    _recover_placement_indexes,
)
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector
from test_online_merge_recovery import owner_link_fault as _owner_link_fault

owner_link_fault = _owner_link_fault


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend",
    [
        pytest.param(
            "quepaxa-atomic",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        ),
        "raft",
        pytest.param(
            "quepaxa",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        ),
    ],
)
def test_encrypted_mixed_merge_rejoin(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
):
    _run_mixed_merge(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        backend,
    )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("owner_link_fault", ["guarded_adoption"], indirect=True)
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
        after_accept=partial(_interrupt_adoption, owner_link_fault),
    )


def _interrupt_adoption(fault, cluster, table_id, donor, receiver, _table, documents):
    def final_tail():
        for snapshot in cluster.metadata_snapshots(
            request_timeout_s=3, annotate_names=False
        ):
            if snapshot is None:
                continue
            for record in snapshot["merge_transitions"]:
                if (
                    int(record["donor_group_id"]),
                    int(record["receiver_group_id"]),
                ) != (donor, receiver):
                    continue
                assert record.get("rollback_reason") is None, record
                state = record["online"]
                if state["phase"] != "final_tail":
                    continue
                live = {
                    int(row["group_id"])
                    for row in snapshot["ranges"]
                    if int(row["table_id"]) == table_id
                }
                assert {donor, receiver} <= live and len(live) == 3
                return state
        return None

    def inspect_stopped():
        markers = backups._retained_row_markers(documents["0:small"])
        for member in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster._data_volume(member), member, markers)

    try:
        # A lost 204 is ambiguous. Wait for the receiver's certified finish
        # before crashing, with that final write still blocked on every owner.
        page = wait_until(fault.held_finish, timeout_s=120, interval_s=0.1)
        assert page and fault.reply_dropped.is_set(), cluster.debug_logs()
        _, adoption = fault.accepted_request
        state = wait_until(final_tail, timeout_s=30, interval_s=0.25)
        assert state and state["version"] == 2, cluster.debug_logs()
        assert state["certificate"]["provenance_required"]
        assert adoption["transition_id"] == state["scope"]["fence"]["transition_id"]
        assert adoption["attempt"] == state["scope"]["copy_attempt"]
        assert adoption["source_pin"] == page["source"]["pin_digest"]
        assert any(adoption["proof_digest"]) and any(adoption["record_digest"])
        assert not adoption.get("graph_rebinding")
        assert state["artifact_catalog"]["effect_protocol"] >= 17
        assert page["source"]["artifact_catalog"] == state["artifact_catalog"]
        finish = page["tail"]["finish"]
        assert any(finish["adoption_end"])
        assert finish["through_sequence"] == state["final_sequence"]
        assert finish["applied_index"] == state["final_applied_index"]
        assert finish["cut_digest"] == state["final_cut_digest"]

        # Discard both the in-memory receiver and any prepared coordinator
        # command. Require a new finish under the original immutable cut.
        voters = (0, 1, 2)
        cluster.restart_cold_majority(
            metadata=False, voters=voters, inspect_stopped=inspect_stopped
        )
        cluster.restart_cold_majority(metadata=True, voters=voters)
        fault.forget_finish()
        replay = wait_until(fault.held_finish, timeout_s=90, interval_s=0.1)
        assert replay == page, cluster.debug_logs()
        assert wait_until(final_tail, timeout_s=30, interval_s=0.25) == state
        return state
    finally:
        fault.heal(data_procs=cluster.data_procs)


def _run_mixed_merge(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
    *,
    after_accept=None,
    row_access=None,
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
                after_accept=after_accept,
                row_access=row_access,
            )
    assert provider.stats() == cut


def _merge_setup_auth(authorization, request):
    # The admin session seeds and verifies rows. Metadata admission already
    # has its own service principal and must never receive the caller's Basic auth.
    if "X-Antfly-Trusted-Principal" not in request.headers:
        request.headers["Authorization"] = authorization
    return request


def _merge_and_rejoin(
    cluster, session, provider, *, guarded, after_accept=None, row_access=None
):
    # Seed a unique winner in the donor, receiver and untouched range for
    # each index. The merge may remap internal row IDs on the receiver.
    generated = {"0:small": "alpha", "8:base": "beta", "z:untouched": "gamma"}
    documents = {
        key: {"content": f"{word} {secrets.token_hex(24)}"}
        for key, word in generated.items()
    }
    if row_access is not None:
        for document in documents.values():
            document["tier"] = secrets.token_hex(24)
    documents["0:large"] = {"payload": "x" * (2 * 1024 * 1024)}
    profiles = {
        f"{prefix}:{secrets.token_hex(24)}": i
        for prefix, i in zip(("0", "8", "z"), (7, 31, 13), strict=True)
    }
    old = next(iter(profiles))
    new = f"0:{secrets.token_hex(24)}"
    retired = set()
    all_voters = (0, 1, 2)

    def rankings(table, voters):
        probes = [("profiles", _leann_vector(i), key) for key, i in profiles.items()]
        probes.extend(
            ("generated", vector, key)
            for key, vector in zip(
                generated,
                ([1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]),
                strict=True,
            )
        )
        apis = [cluster.data_api_urls[i] for i in voters]
        backups._check_vector_probes(
            cluster, session, table, probes, apis=apis, retired_sources=retired
        )
        for api in apis:
            _check_generated_coverage(
                session, api, table, len(profiles) + 1, len(generated)
            )

        if row_access is not None:
            row_access(cluster, table, documents, voters)

    seeded_cut = None

    def seed(cluster, client, table, _documents):
        nonlocal seeded_cut
        for key, i in profiles.items():
            backups._seed_cluster_docs_when_writable(
                cluster, client, table, {key: _leann_doc("profiles", i)}
            )
        rankings(table, all_voters)
        if after_accept is not None:
            provider.deny_requests()
            seeded_cut = provider.stats()

    # Progressive producers have no atomic publication boundary. Their
    # QuePaxa merge must roll back without retiring the donor. The atomic
    # case must see a v2 sealed transition and actual receiver cutover.
    rollback = cluster.backend == "quepaxa" and not guarded
    shard_count = 3 if rollback else 2
    table = backups._exercise_online_document_merge(
        cluster,
        request_auth=(
            partial(_merge_setup_auth, session.headers["Authorization"])
            if row_access is not None
            else None
        ),
        expect_online=guarded,
        expected_online_version=2 if guarded else None,
        expect_quepaxa_ineligible=rollback,
        documents=documents,
        indexes={
            "profiles": _leann_index_definition(),
            "generated": {
                **backups._generated_index_definition(provider, chunked=False),
                "publication_policy": "atomic" if guarded else "progressive",
            },
        },
        before_merge=seed,
        after_accept=after_accept,
    )
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90,
    )
    assert topology, cluster.debug_logs()
    _, groups = topology

    ranges = _ranges(cluster, topology)
    (profile_group,) = [
        group
        for group, (start, end) in ranges.items()
        if start <= old and (end is None or old < end)
    ]
    markers = backups._retained_row_markers(dict(enumerate([*profiles, new])))
    for key in generated:
        markers.extend(backups._retained_row_markers(documents[key]))
    for i in profiles.values():
        markers.extend(vector_markers(struct.pack("<8f", *_leann_vector(i))))
    rankings(table, all_voters)
    provider.deny_requests()
    cut = provider.stats()
    assert cut["successful_requests"] > 0
    if seeded_cut is not None:
        assert cut == seeded_cut

    expected = {
        key: {"body": _leann_doc("profiles", i)["body"]} for key, i in profiles.items()
    }
    expected.update(documents)

    def check(voters):
        assert {
            i for i, proc in enumerate(cluster.data_procs) if proc.poll() is None
        } == set(voters)
        backups._assert_group_local_rows(cluster, topology, expected, voters=voters)
        rankings(table, voters)
        postings = _check_local_postings(
            cluster,
            session,
            topology,
            ranges,
            voters,
            {
                "profiles": (_leann_vector(7), profiles),
                "generated": ([1.0, 1.0, 1.0], generated),
            },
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
    profiles[new] = profiles.pop(old)
    retired.add(old)
    batch = backups._batch_cluster_docs_when_writable(
        cluster,
        session,
        table,
        inserts={new: _leann_doc("profiles", profiles[new])},
        deletes=(old,),
        offline_data=(2,),
        sync_level="full_index",
        timeout_s=60,
    )
    assert batch is not None and batch["inserted"] == 1
    expected[new] = expected[old]
    expected[old] = None
    check((0, 1))
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    quorum = check((1, 2))
    assert all(not path.exists() for path in staged)
    recovery = _recover_placement_indexes(cluster, groups, markers, check)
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
