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

"""Preserve generated and external vector owners across an encrypted shard split."""

import os
import random
import struct
import time
from collections import Counter
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
from conftest import DEFAULT_ANTFLY_BIN, internal_service_headers, resolve_binary_path
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, vector_markers
from test_encrypted_mixed_rejoin import (
    _check_generated_coverage,
    _interrupt_journal_publication,
    _recover_and_audit,
)
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector


def _ranges(cluster, placement):
    table_id, groups = placement
    settled = None
    for snapshot in cluster.last_metadata_snapshots:
        assert snapshot is not None, "missing split metadata snapshot"
        ranges = sorted(
            (r for r in snapshot["ranges"] if r["table_id"] == table_id),
            key=lambda r: r["start_key"],
        )
        assert len(ranges) == len(groups) and {r["group_id"] for r in ranges} == groups
        if ranges[0]["start_key"] != "" or ranges[-1]["end_key"] is not None:
            pytest.fail("split does not cover the original keyspace")
        if not all(
            left["end_key"] == right["start_key"] > left["start_key"]
            for left, right in zip(ranges, ranges[1:])
        ):
            pytest.fail("missing or overlapping split range")
        current = {r["group_id"]: (r["start_key"], r["end_key"]) for r in ranges}
        if settled is not None and current != settled:
            pytest.fail("metadata replicas disagree on split ownership")
        settled = current
    assert settled
    return settled


def _owned(keys, bounds):
    start, end = bounds
    return {key for key in keys if start <= key and (end is None or key < end)}


def _ownership_error(hits, expected, retired):
    # Report counts only. Document IDs, vectors and bodies remain private.
    counts = Counter(backups._source_id(hit) for hit in hits)
    if counts == Counter(expected):
        return None
    return (
        f"owned={len(expected)} observed={len(hits)} missing={len(expected - counts.keys())} "
        f"duplicate={sum(n - 1 for n in counts.values())} "
        f"retired={len(retired & counts.keys())} "
        f"unowned={len(counts.keys() - expected - retired)}"
    )


def _check_split_postings(
    cluster,
    session,
    placement,
    ranges,
    voters,
    probes,
    rows,
    generated,
    retired,
    deadline,
):
    # Routed top-k can hide duplicate rows under a winning ID. Read each
    # group directly, with positive scores for both sides and for deleted
    # terms. Ask for more than all the live rows, even on a single shard.
    (physical,) = [
        item["name"]
        for item in cluster.last_metadata_snapshots[0]["tables"]
        if item["table_id"] == placement[0]
    ]
    terms = sorted({v["indices"][0] for n, v, _ in probes if n == "terms"})
    vectors = {
        "generated": [1.0, 1.0, 0.0],
        "profiles": next(v for n, v, _ in probes if n == "profiles"),
        "terms": {"indices": terms, "values": [1.0] * len(terms)},
    }
    pending = {}
    for side, group in zip(("left-parent", "right-child"), ranges, strict=True):
        for name in vectors:
            expected = _owned(generated if name == "generated" else rows, ranges[group])
            label = f"group={group} side={side} index={name}"
            if len(expected) != 1:
                pytest.fail(f"{label} owned={len(expected)} expected=1")
            for i in voters:
                url = (
                    f"{cluster.data_urls[i]}/internal/v1/groups/{group}/tables/"
                    f"{quote(physical, safe='')}/query"
                )
                pending[f"{label} node={cluster.data_node_ids[i]}"] = (
                    url,
                    name,
                    expected,
                )

    # A short final poll may time out after a long run of HTTP 503s.
    # Retain bounded per-probe counts so a deadline cannot hide that history.
    attempts = {label: {} for label in pending}
    mismatches = {}

    def observe(label, outcome):
        counts = attempts[label]
        counts[outcome] = counts.get(outcome, 0) + 1

    def settled():
        for label, (url, name, expected) in list(pending.items()):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            try:
                response = session.post(
                    url,
                    headers={"Authorization": None, **internal_service_headers()},
                    json={
                        "embeddings": {name: vectors[name]},
                        "indexes": [name],
                        "limit": 4,
                    },
                    timeout=min(5, remaining / len(pending)),
                    allow_redirects=False,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                observe(label, type(exc).__name__)
                continue
            if response.status_code in (404, 409, 503):
                observe(label, f"HTTP {response.status_code}")
                continue
            if response.status_code != 200:
                pytest.fail(f"{label} HTTP {response.status_code}")
            (result,) = response.json()["responses"]
            if result.get("error"):
                pytest.fail(f"{label} group query failed")
            error = _ownership_error(result["hits"]["hits"], expected, retired)
            if error:
                observe(label, "ownership mismatch")
                mismatches[label] = error
            else:
                del pending[label]
        return not pending

    if not wait_until(settled, timeout_s=deadline - time.monotonic(), interval_s=0.25):
        failures = {
            label: (
                attempts[label] or "not reached",
                mismatches.get(label, "owned=1 observed=unknown"),
            )
            for label in pending
        }
        pytest.fail(f"split postings did not settle: {failures}")


@pytest.mark.parametrize("recover", [False, True])
def test_split_posting_diagnostics(monkeypatch, recover):
    from types import SimpleNamespace

    cluster = SimpleNamespace(
        last_metadata_snapshots=[{"tables": [{"name": "physical", "table_id": 42}]}],
        data_urls=["http://replica"],
        data_node_ids=[7],
    )
    ranges = {50: ("", "m"), 31: ("m", None)}
    calls = []

    def post(url, *, headers, json, timeout, allow_redirects):
        assert headers and not allow_redirects and 0 < timeout <= 5
        (name,) = json["indexes"]
        left = "/groups/50/" in url
        calls.append((left, name))
        healthy = recover and calls.count((left, name)) > 1
        if name == "profiles" and left and not healthy:
            if calls.count((left, name)) == 1:
                return SimpleNamespace(status_code=503)
            raise requests.ReadTimeout()
        if name == "generated" and not left:
            keys = ["y-private"] if healthy else ["a-private", "a-private", "x-private"]
        else:
            key = "a-private" if name == "generated" else "b-private"
            keys = [key] if left else ["z-private"]
        hits = [{"_id": key} for key in keys]
        result = {"responses": [{"hits": {"hits": hits}}]}
        return SimpleNamespace(status_code=200, json=lambda: result)

    monkeypatch.setitem(globals(), "internal_service_headers", lambda: {"auth": "ok"})
    monkeypatch.setitem(globals(), "wait_until", lambda fn, **kwargs: fn() or fn())

    def check():
        _check_split_postings(
            cluster,
            SimpleNamespace(post=post),
            (42, set(ranges)),
            ranges,
            (0,),
            [("profiles", [1.0], "b-private"), ("terms", {"indices": [1]}, None)],
            {"b-private", "z-private"},
            {"a-private", "y-private"},
            {"x-private"},
            time.monotonic() + 45,
        )

    if recover:
        check()
        assert len(calls) == 8
        return
    with pytest.raises(pytest.fail.Exception) as error:
        check()
    report = str(error.value)
    assert "group=50 side=left-parent index=profiles node=7" in report
    assert "'HTTP 503': 1" in report and "'ReadTimeout': 1" in report
    assert "group=31 side=right-child index=generated node=7" in report
    assert "missing=1 duplicate=1 retired=1 unowned=1" in report
    assert "private" not in report and len(calls) == 8


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend,rejoin",
    [
        pytest.param(
            backend,
            rejoin,
            id=backend + ("-rejoin" if rejoin else ""),
            marks=pytest.mark.skipif(
                backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        )
        for rejoin in (False, True)
        for backend in ("raft", "quepaxa")
    ],
)
def test_encrypted_mixed_split_cold_restart(
    request,
    monkeypatch,
    encrypted_owner_workspace,
    rate_limited_openai_embedder,
    backend,
    rejoin,
):
    _run_mixed_split(
        request,
        monkeypatch,
        encrypted_owner_workspace,
        rate_limited_openai_embedder,
        backend=backend,
        rejoin=rejoin,
    )


def _run_mixed_split(
    request,
    monkeypatch,
    encrypted_owner_workspace,
    rate_limited_openai_embedder,
    *,
    backend,
    rejoin,
    row_access=None,
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    cluster = backups.ThreeByThreeBackupCluster(
        binary,
        backend=backend,
        auth_enabled=row_access is not None,
        root_parent=encrypted_owner_workspace,
        automatic_split_bytes=512 * 1024,
        shard_limits=(1, 2),
        protect_primary=True,
        enroll_store_roots=backend == "quepaxa",
        protect_raft_wal=backend == "raft",
        protect_raft_transfer=backend == "raft",
        protect_quepaxa_replica=backend == "quepaxa",
    )
    try:
        backups._assert_owner_device(encrypted_owner_workspace, cluster)
        with requests.Session() as session:
            if row_access is not None:
                from test_auth import _basic_auth

                session.headers["Authorization"] = _basic_auth(
                    "admin", backups.AUTH_BOOTSTRAP_PASSWORD
                )
            cut = _split_and_recover(
                cluster, session, provider, rejoin=rejoin, row_access=row_access
            )
    finally:
        cluster.stop()
    assert provider.stats() == cut
    record_volume_evidence(request)


def _split_and_recover(cluster, session, provider, *, rejoin, row_access=None):
    seed = int(os.environ.get("ANTFLY_VECTOR_FIXTURE_SEED", "683"))
    fixture = random.Random(seed)

    def payload(size):
        return fixture.randbytes(size).hex()

    table = "mixed_split"
    indexes = {
        "profiles": _leann_index_definition(),
        "terms": {"type": "embeddings", "external": True, "sparse": True},
        "generated": {
            **backups._generated_index_definition(provider, chunked=False),
            "publication_policy": "progressive",
        },
    }
    backups._create_full_roster_table(
        cluster, session, table, {"num_shards": 1, "indexes": indexes}
    )

    def topology(count):
        result = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=count),
            timeout_s=180,
        )
        assert result, cluster.debug_logs()
        return result

    parent = topology(1)
    # Bracket the size-triggering batch with one source of each kind on
    # each side. Each index must keep its own winner in each resulting range.
    profiles = {f"{prefix}:{payload(24)}": i for prefix, i in (("0", 7), ("z", 31))}
    generated = {
        f"{prefix}:{payload(24)}": {"content": f"{word} {payload(24)}"}
        for prefix, word in (("1", "alpha"), ("y", "beta"))
    }
    external = {key: _leann_doc("profiles", i) for key, i in profiles.items()}
    rows = {key: {"body": value["body"]} for key, value in external.items()}
    if row_access is not None:
        # Pair one generated row and one authored row on each side.
        # Preserve the seed sequence used to choose the split boundary.
        for profile, source in zip(sorted(rows), sorted(generated), strict=True):
            tier = source.split(":", 1)[1]
            generated[source]["tier"] = rows[profile]["tier"] = tier
            external[profile]["tier"] = tier
    probes = [("profiles", _leann_vector(i), key) for key, i in profiles.items()]
    probes.extend(
        ("generated", vector, key)
        for key, vector in zip(
            generated, ([1.0, 0.0, 0.0], [0.0, 1.0, 0.0]), strict=True
        )
    )
    markers = backups._retained_row_markers(dict(enumerate(profiles)))
    # Generated unit vectors are too short and repetitive to scan directly.
    # Their provisional primary keys survive in historical WAL and LSM pages
    # even after the producer consumes the candidate during publication.
    markers.extend(vector_markers(b"__artifact_publication__:split_vector:v1:"))
    retired = set()

    def attach_terms(key, i):
        # The same stripped document must recover independent authored dense
        # and sparse values. Every sparse term has exactly one live posting.
        terms = [i * 100 + j for j in (1, 4, 9, 16)]
        values = [i + j / 8 for j in (1, 3, 5, 7)]
        external[key]["_embeddings"]["terms"] = {
            str(term): value for term, value in zip(terms, values, strict=True)
        }
        for term in (terms[0], terms[-1]):
            probes.append(("terms", {"indices": [term], "values": [1.0]}, key))
        markers.extend(vector_markers(struct.pack("<8f", *_leann_vector(i))))
        markers.extend(vector_markers(struct.pack("<4I4f", *terms, *values)))

    for key, i in profiles.items():
        attach_terms(key, i)
    probes.append(("terms", {"indices": [99], "values": [1.0]}, None))
    for source in generated.values():
        markers.extend(backups._retained_row_markers(source))

    def assert_indexes(placement, ranges, voters, extra):
        skipped = len(rows) + len(extra)
        owners = {}
        coverage = {}
        for group, bounds in ranges.items():
            side = "left-parent" if group in parent[1] else "right-child"
            coverage[f"{side} group={group}"] = {
                "produced": len(_owned(generated, bounds)),
                "skipped": len(_owned(rows, bounds)) + len(_owned(extra, bounds)),
            }
            for family, sources in (
                ("profiles/terms", rows),
                ("generated", generated),
                ("filler", extra),
                ("retired", dict.fromkeys(retired)),
            ):
                owned = _owned(sources, bounds)
                label = f"group={group} side={side} family={family}"
                if family in ("profiles/terms", "generated"):
                    assert owned, f"{label} missing owned rows"
                if not owned:
                    continue
                owners.update(dict.fromkeys(owned, label))
                try:
                    backups._assert_group_local_rows(
                        cluster,
                        (placement[0], {group}),
                        {key: sources[key] for key in sorted(owned)},
                        voters=voters,
                    )
                except (AssertionError, pytest.fail.Exception) as exc:
                    exc.add_note(f"{label} expected_rows={len(owned)}")
                    raise
        apis = [cluster.data_api_urls[i] for i in voters]
        for i, api in zip(voters, apis, strict=True):
            try:
                _check_generated_coverage(session, api, table, skipped, len(generated))
            except AssertionError as exc:
                exc.add_note(
                    f"generated coverage node={cluster.data_node_ids[i]} "
                    f"expected_by_shard={coverage} "
                    f"expected={skipped + len(generated)} provider={provider.stats()}"
                )
                raise
        # Keep the existing 45-second probe window across both checks.
        deadline = time.monotonic() + 45
        if len(ranges) == 2:
            _check_split_postings(
                cluster,
                session,
                placement,
                ranges,
                voters,
                probes,
                rows,
                generated,
                retired,
                deadline,
            )
        for i, api in zip(voters, apis, strict=True):
            for probe in probes:
                name, _, winner = probe
                try:
                    backups._check_vector_probes(
                        cluster,
                        session,
                        table,
                        [probe],
                        apis=[api],
                        retired_sources=retired,
                        fixture_seed=seed,
                        timeout_s=deadline - time.monotonic(),
                    )
                except (AssertionError, pytest.fail.Exception) as exc:
                    exc.add_note(
                        f"routed node={cluster.data_node_ids[i]} index={name} "
                        f"{owners.get(winner, 'expected absent')}"
                    )
                    raise
        for group in placement[1]:
            for i in voters:
                try:
                    backups._wait_for_active_leann(
                        cluster, group, cluster.data_node_ids[i], "profiles"
                    )
                except AssertionError as exc:
                    side = "left-parent" if group in parent[1] else "right-child"
                    exc.add_note(
                        f"profiles group={group} side={side} node={cluster.data_node_ids[i]}"
                    )
                    raise

        if row_access is not None:
            row_access(cluster, table, voters, ranges, generated, rows, probes)

    voters = (0, 1, 2)
    for sources in (external, generated):
        written = backups._seed_cluster_docs_when_writable(
            cluster, session, table, sources, sync_level="full_index", timeout_s=60
        )
        assert written and written["inserted"] == len(sources)
    assert_indexes(parent, _ranges(cluster, parent), voters, {})
    assert topology(1) == parent
    provider.deny_requests()
    cut = provider.stats()
    assert cut["total_requests"] == cut["successful_requests"] > 0
    assert cut["rate_limited_requests"] == 0

    # Payloads push the parent over the split threshold. No added document
    # has a content field, so every new source must have a coverage skip.
    filler = {f"m:{i:03d}": {"payload": payload(16384)} for i in range(32)}
    written = backups._seed_cluster_docs_when_writable(
        cluster, session, table, filler, timeout_s=60
    )
    assert written and written["inserted"] == len(filler)
    for key in ("m:000", "m:031"):
        markers.extend(backups._retained_row_markers(filler[key], prefix_length=48))
    split = topology(2)
    assert parent[0] == split[0] and parent[1] < split[1]
    split_ranges = _ranges(cluster, split)
    assert next(iter(split_ranges)) in parent[1]

    def check(active):
        assert {
            i for i, proc in enumerate(cluster.data_procs) if proc.poll() is None
        } == set(active)
        if active == voters:
            assert topology(2) == split
        if _ranges(cluster, split) != split_ranges:
            pytest.fail("split ownership changed during recovery")
        assert provider.stats() == cut
        try:
            assert_indexes(split, split_ranges, active, filler)
        except (AssertionError, pytest.fail.Exception) as exc:
            exc.add_note(
                f"backend={cluster.backend} voters={active} seed={seed} "
                f"embedding cut={cut} observed={provider.stats()} "
                f"replay={[backups._replay_observation(cluster.data_log_paths[i]) for i in active]}"
            )
            raise
        assert provider.stats() == cut

    check(voters)
    if rejoin:
        # Interrupt the journal of the new child and replace its authored
        # postings while the voter is down. The next majority must include
        # this lagging voter and reopen both shards without provider access.
        (child,) = split[1] - parent[1]
        old = max(profiles)
        new = f"z:{payload(24)}"
        for snapshot in cluster.last_metadata_snapshots:
            (child_range,) = [
                item
                for item in snapshot["ranges"]
                if item["table_id"] == split[0] and item["group_id"] == child
            ]
            assert child_range["start_key"] <= min(old, new)
            assert (
                child_range["end_key"] is None or max(old, new) < child_range["end_key"]
            )

        node = cluster.data_node_ids[2]
        cluster.data_procs[2].kill()
        cluster.data_procs[2].wait(timeout=10)
        volume = cluster.data_volumes[2]
        primary = volume / f"data-{node}-replicas/group-{child}/table-db"
        staged = _interrupt_journal_publication(primary)
        assert_voter_no_cleartext(volume, node, markers)

        retired.add(old)
        del rows[old]
        external[new] = _leann_doc("profiles", 13)
        rows[new] = {"body": external[new]["body"]}
        if row_access is not None:
            rows[new]["tier"] = external[new]["tier"] = external[old]["tier"]
        markers.extend(backups._retained_row_markers({"id": new}))
        probes[:] = [
            (name, vector, None if key == old else key)
            for name, vector, key in probes
            if name != "profiles" or key != old
        ]
        probes.append(("profiles", _leann_vector(13), new))
        attach_terms(new, 13)
        written = backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={new: external[new]},
            deletes=(old,),
            offline_data=(2,),
            sync_level="full_index",
            timeout_s=60,
        )
        assert written and written["inserted"] == 1
        check((0, 1))
        cluster.restart_cold_majority(metadata=False, voters=(1, 2))
        check((1, 2))
        assert all(not path.exists() for path in staged)

    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    stores = []
    for node in cluster.data_node_ids:
        root = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        for group in split[1]:
            (primary, owner), (_, journal_owner) = backups._table_directory_stores(
                root, group, identity, cluster.backend
            )
            stores.append((primary, owner, journal_owner))

    def scan():
        pending = set()
        notes = {}
        for node in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster.data_volumes[node - 4], node, markers)
        for primary, owner, _ in stores:
            backups.verify_index_lsm(
                cluster.cli_binary, primary, owner, ring, "terms", "sparse"
            )
            pending.update(
                backups.verify_dense_postings(
                    cluster.cli_binary,
                    primary,
                    owner,
                    ring,
                    "generated",
                    recovery_notes=notes,
                )
            )
        for path in sorted(pending):
            print("split WAL recovery", path, notes[path], flush=True)
        return pending

    def audit():
        from collect_vector_inventory import collect

        backups._assert_table_protection(cluster, split[1], markers)
        replicated = cluster.backend == "quepaxa"
        for primary, owner, journal_owner in stores:
            backups.verify_leann_files(
                cluster.cli_binary,
                primary,
                owner,
                ring,
                "profiles",
                replicated=replicated,
            )
            copies = collect(
                cluster.cli_binary,
                primary,
                owner,
                ring,
                profile="primary",
                journal_owner=journal_owner,
            )["copies"]
            backups.verify_vector_inventory([primary], copies)
            backups.verify_sparse_inventory([primary], copies)
            backups.verify_leann_inventory(
                [primary],
                copies,
                "profiles",
                replicated=replicated,
                binary=cluster.cli_binary,
                keyring_profiles={"primary": {"keyring": ring}},
            )

    _recover_and_audit(cluster, scan, audit, check)
    return cut
