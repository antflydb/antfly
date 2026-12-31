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

"""First read after a real, multi-page encrypted statement activation."""

import json
import os
from unittest.mock import Mock

import pytest
import requests
import test_backup_restore as backups
from conftest import _isolate_owner_workspace
from test_hourly_statement import (
    check_statement_admission,
    exact_hourly_total,
    fresh_roster,
    hourly_config,
    hourly_query_result,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster

# metadata/storage/statement_evidence.zig stages pages only above per_page.
PAGE_SIZE = 64
RANGES = PAGE_SIZE + 1


@pytest.fixture
def _page_workspace(monkeypatch, tmp_path):
    root = tmp_path.resolve(strict=True)
    _isolate_owner_workspace(monkeypatch, root)
    monkeypatch.delenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", raising=False)
    return root


def _ordered_groups(created, topology, snapshots):
    """Pin the same byte-range order as orderedStatementGroups before reading."""
    table_id, groups = topology
    assert created.get("statement_ready") is True
    assert int(created["table_id"]) == table_id
    assert len(groups) == RANGES and set(created["shards"]) == {str(g) for g in groups}
    assert len(snapshots) == 3
    covers = []
    for snapshot in snapshots:
        cover = sorted(
            (
                bytes.fromhex(row["start_key"]),
                bytes.fromhex(row["end_key"] or ""),
                int(row["group_id"]),
            )
            for row in snapshot["ranges"]
            if int(row["table_id"]) == table_id
        )
        assert len(cover) == RANGES and {row[2] for row in cover} == groups
        assert cover[0][0] == cover[-1][1] == b""
        for (start, end, _), (following, _, _) in zip(cover, cover[1:]):
            assert start < end == following
        covers.append(cover)
    assert covers[0] == covers[1] == covers[2], "metadata range disagreement"
    return tuple(group for _, _, group in covers[0])


def _first_read(session, url, groups):
    # No warm-up, redirect, or second attempt after CREATE. An empty result
    # counts only with a published revision and a physical proof for every range.
    response = session.post(
        url,
        json={
            "limit": 0,
            "count": True,
            "profile": True,
            "aggregations": {
                "h": {
                    "type": "date_histogram",
                    "field": "at",
                    "calendar_interval": "hour",
                    "min_doc_count": 1,
                }
            },
        },
        allow_redirects=False,
        timeout=30,
    )
    actual = fresh_roster(response, RANGES)
    assert actual == set(groups), "read differs from pinned metadata roster"
    result, issue = hourly_query_result(response.json())
    assert issue is None
    assert exact_hourly_total(result, 0)
    assert result["aggregations"]["h"].get("buckets", []) == []
    return result["profile"]["statement_read_time"]


def _check_protected_primaries(cluster, groups):
    # Check enrollment everywhere. Bound CLI verification to the two ranges
    # straddling the page boundary on each voter, independent of response order.
    stores = []
    assert set(cluster.data_node_ids) == {4, 5, 6}
    for node in sorted(cluster.data_node_ids):
        replica = cluster._data_volume(node) / f"data-{node}-replicas"
        identity = (replica / "root_identity.checkpoint").read_bytes()
        assert identity.startswith(b"AFROOTI1") and len(identity) == 32
        ring = cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
        for ordinal, group in enumerate(groups):
            primary, owner = backups._table_directory_stores(
                replica, group, identity, cluster.backend
            )[0]
            assert (primary / "directory.key").is_file()
            if ordinal in (PAGE_SIZE - 1, PAGE_SIZE):
                report = backups._verify_directory_key(
                    cluster.cli_binary, primary, owner, ring, expected_id="test"
                )
                stores.append([node, group, report["store_id"]])
    assert len({row[2] for row in stores}) == len(stores) == 6
    return stores


@pytest.mark.skipif(
    os.getenv("ANTFLY_QUALIFY_STATEMENT_PAGES") != "1",
    reason="set ANTFLY_QUALIFY_STATEMENT_PAGES=1 for disposable 65-range clusters",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param(
            dict(
                backend="raft",
                protect_primary=True,
                protect_raft_transfer=True,
                protect_raft_wal=True,
                online_merge_enabled=False,
                transfer_key_id="transfer",
            ),
            id="raft",
        ),
        backups._quepaxa_backend(
            protect_primary=True,
            protect_quepaxa_replica=True,
            online_merge_enabled=False,
            transfer_key_id="transfer",
        ),
    ],
    indirect=True,
)
def test_encrypted_statement_pages(
    request, _page_workspace, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    backups._assert_workspace_paths(_page_workspace, *backups._owner_paths(cluster))
    name = "hourly_statement_pages"
    config, _ = hourly_config(RANGES, "plain")
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Connection"] = "close"
        created = backups._create_cluster_table_when_admitted(
            cluster, session, name, config, timeout_s=240
        )
        topology = backups.wait_until(
            lambda: cluster.fully_replicated_topology(
                name, shard_count=RANGES, replica_count=3, physical_only=True
            ),
            timeout_s=120,
            interval_s=0.5,
        )
        assert topology, cluster.debug_logs()
        groups = _ordered_groups(created, topology, cluster.last_metadata_snapshots)
        url = f"{cluster.data_api_urls[0]}/tables/{name}/query"
        instant = _first_read(session, url, groups)
    for handle, path in zip(
        cluster.data_log_files, cluster.data_log_paths, strict=True
    ):
        handle.flush()
        check_statement_admission(path, [])
    stores = _check_protected_primaries(cluster, groups)
    cluster.assert_processes_alive()
    request.node.user_properties.append(
        (
            "statement_pages",
            json.dumps(
                dict(
                    backend=cluster.backend,
                    table=topology[0],
                    instant=int(instant),
                    groups=groups,
                    boundary=stores,
                ),
                separators=(",", ":"),
            ),
        )
    )
    print(
        f"encrypted statement backend={cluster.backend} table={topology[0]} "
        f"ranges={len(groups)} boundary={groups[PAGE_SIZE - 1 :]} instant={instant}"
    )


def test_statement_page_roster_uses_physical_order_and_all_voters():
    groups = tuple(range(RANGES, 0, -1))
    created = dict(
        statement_ready=True, table_id="9", shards={str(g): {} for g in groups}
    )
    topology = (9, set(groups))
    bounds = ["", *(f"{i:02x}" for i in range(1, RANGES)), ""]
    ranges = [
        dict(table_id=9, start_key=bounds[i], end_key=bounds[i + 1], group_id=g)
        for i, g in enumerate(groups)
    ]
    snapshots = [
        dict(ranges=ranges),
        dict(ranges=ranges[::-1]),
        dict(ranges=ranges.copy()),
    ]
    assert _ordered_groups(created, topology, snapshots) == groups
    snapshots[-1]["ranges"][-1] = dict(ranges[-1], group_id=groups[-2])
    snapshots[-1]["ranges"][-2] = dict(ranges[-2], group_id=groups[-1])
    with pytest.raises(AssertionError, match="metadata range disagreement"):
        _ordered_groups(created, topology, snapshots)


@pytest.mark.parametrize(
    "fault,issue",
    [
        ("none", None),
        ("unavailable", "http_503"),
        ("missing", "missing_shard_proof"),
        ("duplicate", "missing_shard_proof"),
        ("substitution", "pinned metadata roster"),
        ("unproven", "invalid_shard_proof"),
    ],
)
def test_statement_page_tail_evidence(fault, issue):
    groups = tuple(range(101, 101 + RANGES))
    reads = [
        dict(
            group_id=g,
            consistency=dict(mode="published", read_revision=1),
            freshness=dict(caught_up=True, target_revision=1),
        )
        for g in groups
    ]
    if fault == "missing":
        reads.pop()
    elif fault == "duplicate":
        reads[-1] = reads[-2]
    elif fault == "substitution":
        reads[-1]["group_id"] = 999
    elif fault == "unproven":
        del reads[-1]["consistency"]
    session = Mock(spec=requests.Session)
    response = session.post.return_value
    response.status_code = 503 if fault == "unavailable" else 200
    response.json.return_value = dict(
        status=200,
        profile=dict(statement_read_time="17"),
        revision_token="rev3_test",
        shard_reads=reads[::-1],
        hits=dict(total=dict(value=0, relation="exact")),
        aggregations=dict(h={}),
    )
    if issue:
        with pytest.raises(AssertionError, match=issue):
            _first_read(session, "/query", groups)
    else:
        assert _first_read(session, "/query", groups) == "17"
    session.post.assert_called_once()
    assert session.post.call_args.kwargs["allow_redirects"] is False
