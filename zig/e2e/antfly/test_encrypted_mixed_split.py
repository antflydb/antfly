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
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
import test_backup_restore as backups
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, vector_markers
from replication_recovery_workload import assert_generated_coverage
from test_encrypted_mixed_rejoin import (
    _interrupt_journal_publication,
    _check_local_postings,
    _owned,
    _ranges,
    _recover_placement_indexes,
)
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector


def _check_split_rankings(
    cluster, session, table, voters, probes, owners, retired, seed, deadline
):
    # A slow gateway must not consume the entire shared deadline before the
    # last voter gets its first request. Keep one connection and one request
    # in flight per voter. The fixture's admin grant lives in its headers.
    def check_voter(i):
        with requests.Session() as client:
            client.headers.update(session.headers)
            for probe in probes:
                name, _, winner = probe
                try:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        pytest.fail("split ranking deadline elapsed before probe")
                    backups._check_vector_probes(
                        cluster,
                        client,
                        table,
                        [probe],
                        apis=[cluster.data_api_urls[i]],
                        retired_sources=retired,
                        fixture_seed=seed,
                        timeout_s=remaining,
                    )
                except (AssertionError, pytest.fail.Exception) as exc:
                    exc.add_note(
                        f"routed node={cluster.data_node_ids[i]} index={name} "
                        f"{owners.get(winner, 'expected absent')}"
                    )
                    raise

    with ThreadPoolExecutor(max_workers=len(voters)) as pool:
        for _ in pool.map(check_voter, voters):
            pass


def test_split_rankings_share_one_deadline_across_independent_voter_sessions(
    monkeypatch,
):
    from threading import Barrier
    from types import SimpleNamespace

    cluster = SimpleNamespace(data_api_urls=["a", "b", "c"], data_node_ids=[4, 5, 6])
    started = Barrier(2, timeout=5)
    clients = {}
    probes = [("profiles", [1.0], "first"), ("terms", {}, None)]
    seen = {"b": [], "c": []}

    def check(_, client, table, selected, *, apis, timeout_s, **kwargs):
        (api,) = apis
        assert 0 < timeout_s <= 45
        assert client.headers["Authorization"] == "test grant"
        assert client is clients.setdefault(api, client)
        if not seen[api]:
            started.wait()
        seen[api].extend(selected)

    monkeypatch.setattr(backups, "_check_vector_probes", check)
    with requests.Session() as session:
        session.headers["Authorization"] = "test grant"
        args = (cluster, session, "t", (1, 2), probes, {}, set(), 683)
        _check_split_rankings(*args, time.monotonic() + 45)
        assert clients["b"] is not clients["c"]
        assert all(client is not session for client in clients.values())
        with pytest.raises(pytest.fail.Exception, match="deadline elapsed") as caught:
            _check_split_rankings(*args, 0)
        assert "routed node=5 index=profiles" in caught.value.__notes__[0]
    assert seen == {"b": probes, "c": probes}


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
    terms = sorted({v["indices"][0] for n, v, _ in probes if n == "terms"})
    assert terms
    return _check_local_postings(
        cluster,
        session,
        placement,
        ranges,
        voters,
        {
            "generated": ([1.0, 1.0, 0.0], generated),
            "profiles": (next(v for n, v, _ in probes if n == "profiles"), rows),
            "terms": ({"indices": terms, "values": [1.0] * len(terms)}, rows),
        },
        retired,
        deadline,
        phase="split",
    )


@pytest.mark.parametrize(
    "recover,body,expected",
    [
        (False, b"ReadIndexTimeout", "HTTP 503 ReadIndexTimeout"),
        (
            False,
            b"storage read temporarily unavailable",
            "HTTP 503 StorageReadTemporarilyUnavailable",
        ),
        (False, b"ReadIndexTimeout private detail", "HTTP 503"),
        (True, b"GenerationTransitionActive", None),
    ],
)
def test_split_posting_diagnostics(monkeypatch, recover, body, expected):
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
        assert int(headers["X-Antfly-Timeout-Ms"]) == int(timeout * 1000) > 0
        if not calls:
            assert timeout == 4
        (name,) = json["indexes"]
        left = "/groups/50/" in url
        calls.append((left, name))
        healthy = recover and calls.count((left, name)) > 1
        if name == "profiles" and left and not healthy:
            if calls.count((left, name)) == 1:
                return SimpleNamespace(status_code=503, content=body)
            raise requests.ReadTimeout()
        if name == "generated" and not left:
            keys = ["y-private"] if healthy else ["a-private", "a-private", "x-private"]
        else:
            key = "a-private" if name == "generated" else "b-private"
            keys = [key] if left else ["z-private"]
        hits = [{"_id": key} for key in keys]
        result = {"responses": [{"hits": {"hits": hits}}]}
        return SimpleNamespace(status_code=200, json=lambda: result)

    import test_encrypted_mixed_rejoin as mixed

    monkeypatch.setattr(mixed, "internal_service_headers", lambda: {"auth": "ok"})
    monkeypatch.setattr(mixed, "wait_until", lambda fn, **kwargs: fn() or fn())

    monkeypatch.setattr(mixed, "time", SimpleNamespace(monotonic=lambda: 100.0))

    def check(seconds=24):
        return _check_split_postings(
            cluster,
            SimpleNamespace(post=post),
            (42, set(ranges)),
            ranges,
            (0,),
            [("profiles", [1.0], "b-private"), ("terms", {"indices": [1]}, None)],
            {"b-private", "z-private"},
            {"a-private", "y-private"},
            {"x-private"},
            100.0 + seconds,
        )

    # Six pending probes would get less than one millisecond each.
    # Sending a zero timeout would remove the remote execution limit.
    with pytest.raises(pytest.fail.Exception, match="not reached"):
        check(0.005)
    assert not calls

    if recover:
        assert check() == [
            [group, 7, {"profiles": 1, "generated": 1, "terms": 1}]
            for group in (31, 50)
        ]
        assert len(calls) == 8
        return
    with pytest.raises(pytest.fail.Exception) as error:
        check()
    report = str(error.value)
    assert "group=50 side=left-parent index=profiles node=7" in report
    assert f"'{expected}': 1" in report and "'ReadTimeout': 1" in report
    assert "group=31 side=right-child index=generated node=7" in report
    assert "missing=1 duplicate=1 retired=1 unowned=1" in report
    assert "private" not in report and len(calls) == 8


@pytest.mark.parametrize("case", ["misplaced", "unhealthy", "missing", "extra"])
def test_split_generated_coverage_requires_exact_shards(monkeypatch, case):
    from types import SimpleNamespace

    import replication_recovery_workload as workload

    def status(skipped, produced, healthy=True):
        return {
            "coverage": {
                "source_total": skipped + produced,
                "covered": skipped + produced,
                "skipped": skipped,
                "produced": produced,
                "healthy": healthy,
            }
        }

    correct = {"50": status(17, 1), "31": status(17, 1)}
    shards = dict(correct)
    if case == "misplaced":
        shards.update({"50": status(16, 2), "31": status(18, 0)})
    elif case == "unhealthy":
        shards["31"] = status(17, 1, False)
    elif case == "missing":
        del shards["31"]
    else:
        shards["77"] = status(0, 0)
    body = {"status": status(34, 2), "shard_status": shards}
    response = SimpleNamespace(
        status_code=200, raise_for_status=lambda: None, json=lambda: body
    )

    def settle(probe, *, timeout_s):
        assert timeout_s == 45
        assert not probe()
        body["shard_status"] = correct
        return probe()

    monkeypatch.setattr(workload, "wait_until", settle)
    assert_generated_coverage(
        SimpleNamespace(get=lambda *args, **kwargs: response),
        "http://replica",
        "mixed",
        34,
        2,
        expected_by_shard={group: {"skipped": 17, "produced": 1} for group in correct},
    )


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
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
    rejoin,
):
    _run_mixed_split(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        backend=backend,
        rejoin=rejoin,
    )


def _run_mixed_split(
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    *,
    backend,
    rejoin,
    row_access=None,
):
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    with protected_index_cluster(
        backend,
        auth_enabled=row_access is not None,
        automatic_split_bytes=512 * 1024,
        shard_limits=(1, 2),
    ) as cluster:
        with requests.Session() as session:
            if row_access is not None:
                from test_auth import _basic_auth

                session.headers["Authorization"] = _basic_auth(
                    "admin", backups.AUTH_BOOTSTRAP_PASSWORD
                )
            cut = _split_and_recover(
                cluster, session, provider, rejoin=rejoin, row_access=row_access
            )
    assert provider.stats() == cut


def _topology_progress(cluster, offsets, groups):
    """Only report progress produced during this wait, never raw node logs."""

    def observe(path):
        try:
            return backups._replay_observation(path, offsets[path], groups=groups)
        except OSError:
            return {"unavailable": True}

    return {
        "metadata": [observe(path) for path in cluster.metadata_log_paths],
        "voters": {
            node: observe(path)
            for node, path in zip(
                cluster.data_node_ids, cluster.data_log_paths, strict=True
            )
        },
        "range_counts": [
            len(snapshot["ranges"])
            if isinstance(snapshot, dict) and isinstance(snapshot.get("ranges"), list)
            else None
            for snapshot in cluster.last_metadata_snapshots
        ],
    }


def test_split_topology_progress_keeps_only_current_owner_signals(tmp_path):
    from types import SimpleNamespace

    metadata = tmp_path / "metadata.log"
    data = tmp_path / "data.log"
    other = tmp_path / "stopped.log"
    cluster = SimpleNamespace(
        metadata_log_paths=[metadata],
        data_node_ids=[4, 5],
        data_log_paths=[data, other],
        last_metadata_snapshots=[{"ranges": ["private"]}, None],
    )
    old = b"warning: QuePaxa statement split publication deferred err=Timeout\n"
    metadata.write_bytes(
        old
        + b"warning: QuePaxa statement split publication deferred err=GroupLeaderUnavailable\n"
        + b"warning: QuePaxa statement split parent work deferred err=private\n"
    )
    data.write_bytes(
        b"error: storage owner open failed table=table:0123456789abcdef0123456789abcdef group_id=42 err=DeadlineExceeded\n"
        b"warning: statement successor deferred group=42 phase=mounted\n"
        b"warning: statement successor deferred group=42 phase=private\n"
        b"warning: dense serving sidecar differs from recovered native WAL index=generated sidecar_vectors=null native_vectors=3 source_sequence=100\n"
        b"error: storage owner open failed table=private group_id=42 err=DeadlineExceeded\n"
    )
    progress = _topology_progress(
        cluster, {metadata: len(old), data: 0, other: 0}, (42,)
    )
    assert progress["range_counts"] == [1, None]
    assert progress["metadata"] == [
        {
            "split_publication_deferred": 1,
            "split_publication_deferred_GroupLeaderUnavailable": 1,
            "split_parent_deferred": 1,
            "by_group": {42: {}},
        }
    ]
    assert progress["voters"][5] == {"unavailable": True}
    assert progress["voters"][4] == {
        "owner_open_deadline": 2,
        "generated_sidecar_cold": 1,
        "successor_deferred_mounted": 1,
        "by_group": {42: {"owner_open_deadline": 1, "successor_deferred_mounted": 1}},
    }
    assert "private" not in repr(progress)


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

    def topology(count, groups=()):
        offsets = {}
        for path in (*cluster.metadata_log_paths, *cluster.data_log_paths):
            try:
                offsets[path] = path.stat().st_size
            except OSError:
                offsets[path] = 0
        result = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=count),
            timeout_s=180,
        )
        if not result:
            progress = _topology_progress(cluster, offsets, groups)
            pytest.fail(
                f"{cluster.backend} expected {count} replicated ranges: {progress}"
            )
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
        expected_by_shard = {}
        for group, bounds in ranges.items():
            side = "left-parent" if group in parent[1] else "right-child"
            expected_by_shard[str(group)] = {
                "produced": len(_owned(generated, bounds)),
                "skipped": len(_owned(rows, bounds)) + len(_owned(extra, bounds)),
            }
            coverage[f"{side} group={group}"] = expected_by_shard[str(group)]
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
                assert_generated_coverage(
                    session,
                    api,
                    table,
                    skipped,
                    len(generated),
                    expected_by_shard=expected_by_shard,
                )
            except AssertionError as exc:
                exc.add_note(
                    f"generated coverage node={cluster.data_node_ids[i]} "
                    f"expected_by_shard={coverage} "
                    f"expected={skipped + len(generated)} provider={provider.stats()}"
                )
                raise
        # Keep the existing 45-second probe window across both checks.
        deadline = time.monotonic() + 45
        postings = None
        if len(ranges) == 2:
            postings = _check_split_postings(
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
        _check_split_rankings(
            cluster, session, table, voters, probes, owners, retired, seed, deadline
        )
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
        return postings

    voters = (0, 1, 2)
    for sources in (external, generated):
        written = backups._seed_cluster_docs_when_writable(
            cluster, session, table, sources, sync_level="full_index", timeout_s=60
        )
        assert written and written["inserted"] == len(sources)
    assert_indexes(parent, _ranges(cluster, parent), voters, {})
    assert topology(1, parent[1]) == parent
    provider.deny_requests()
    cut = provider.stats()
    assert cut["total_requests"] == cut["successful_requests"] > 0
    assert cut["rate_limited_requests"] == 0

    def log_positions():
        return [path.stat().st_size for path in cluster.data_log_paths]

    # Report only the current transition. In particular the initial parent's
    # surplus before redistribution cannot describe the reopened child.
    offsets = log_positions()

    # Payloads push the parent over the split threshold. No added document
    # has a content field, so every new source must have a coverage skip.
    filler = {f"m:{i:03d}": {"payload": payload(16384)} for i in range(32)}
    written = backups._seed_cluster_docs_when_writable(
        cluster, session, table, filler, timeout_s=60
    )
    assert written and written["inserted"] == len(filler)
    for key in ("m:000", "m:031"):
        markers.extend(backups._retained_row_markers(filler[key], prefix_length=48))
    split = topology(2, parent[1])
    assert parent[0] == split[0] and parent[1] < split[1]
    split_ranges = _ranges(cluster, split)
    assert next(iter(split_ranges)) in parent[1]

    def check(active):
        nonlocal offsets
        assert {
            i for i, proc in enumerate(cluster.data_procs) if proc.poll() is None
        } == set(active)
        if active == voters:
            assert topology(2, split[1]) == split
        if _ranges(cluster, split) != split_ranges:
            pytest.fail("split ownership changed during recovery")
        assert provider.stats() == cut
        try:
            postings = assert_indexes(split, split_ranges, active, filler)
        except (AssertionError, pytest.fail.Exception) as exc:
            observations = {
                cluster.data_node_ids[i]: backups._replay_observation(
                    cluster.data_log_paths[i], offsets[i], groups=split_ranges
                )
                for i in active
            }
            exc.add_note(
                f"backend={cluster.backend} voters={active} seed={seed} "
                f"embedding cut={cut} observed={provider.stats()} "
                f"replay_since_last_check={observations}"
            )
            raise
        assert provider.stats() == cut
        offsets = log_positions()
        return postings

    check(voters)
    quorums = []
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
        quorums.append(check((1, 2)))
        assert all(not path.exists() for path in staged)

    recovery = _recover_placement_indexes(
        cluster, split[1], markers, check, sparse=True
    )
    cluster.mixed_index_recovery = dict(
        recovery, groups=list(split_ranges), quorums=quorums
    )
    return cut
