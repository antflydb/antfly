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

"""Regression tests for the local packaged qualification inventory."""

import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

import pytest

from recovery import local_transport as local
from recovery import loopback_storage, quepaxa_qualification, tenant_qualification
from recovery.evidence import canonical_json_sha256


NATIVE_CASES = {
    "test_managed_enrollment.py::test_native_encrypted_document_lifecycle"
    f"[{mode}{backend}]"
    for mode in ("signed", "signed-cold-worker")
    for backend in ("", "-quepaxa")
} | {
    "test_hosted_backup_signers.py::"
    f"test_hosted_native_backup_round_trips_with_two_signatures[{coordinator}]"
    for coordinator in ("data", "metadata")
}
MANIFEST = {
    "native_manifest_signatures": "ML-DSA-87+SLH-DSA-SHA2-256s",
    "native_manifest_verifier": "independent",
}


def manifest_observations(name):
    if name.endswith("[metadata]"):
        return {**MANIFEST, "native_manifest_post_rename_verified_generations": "2"}
    return MANIFEST


TIMINGS = {
    "key_rotation_to_publication_seconds": 13.125,
    "key_rotation_to_verified_restore_seconds": 24.0,
    "aes_restore_to_verified_read_seconds": 6.25,
    "detached_restart_to_verified_reads_seconds": 10.4,
}
MANAGED_SQL_GRANTS = {
    **{
        f"test_managed_enrollment.py::test_clustered_relational_column_replacement[{role}]": [
            role,
            "openpgp-import-replay",
            "cold-reopen",
            "decrypt-revoked",
            "public-retained",
            "import-markers-absent",
        ]
        for role in ("shared-role", "separate-roles")
    },
    "test_managed_enrollment.py::test_clustered_managed_relational_range_reads": [
        "bounded-filtered-point",
        "wide-sparse-256",
        "leader-failover",
        "hidden-group-grants",
        "mixed-mapping-grants",
        "composite-mapping-grants",
        "set-projection-grants",
        "shared-projection-grants",
        "two-source-set-grants",
        "two-source-union-all-grants",
        "two-source-except-grants",
        "decrypt-revoked",
        "public-retained",
        "spill-clean",
    ],
}
MANAGED_SQL_TIMES = {name: 12.375 + i for i, name in enumerate(MANAGED_SQL_GRANTS)}
REMOTE_DOCUMENT_STATUS = {
    "present": 200,
    "hidden": 404,
    "missing": 404,
    "page": 200,
    "empty": 200,
    "unfiltered": 200,
    "get_present": 200,
    "get_missing": 404,
    "join_source": 200,
    "join_left_reply": 200,
    "join_unfiltered": 200,
    "ranked_reply": 200,
    "ranked_reply_unfiltered": 200,
    "graph_reply": 200,
    "embedding_reply": 200,
}


def s3_traces():
    failure = "http: TLS handshake error from 127.0.0.1:41234: tls: "
    group = failure + "no key exchanges supported by both client and server"
    signature = (
        failure + "peer doesn't support any of the certificate's signature algorithms"
    )
    return {
        "strict": (
            "ClientHello for SecP384r1MLKEM1024\n"
            "s3 PUT TLS 1.3 SecP384r1MLKEM1024 TLS_AES_128_GCM_SHA256\n"
            "s3 GET TLS 1.3 SecP384r1MLKEM1024 TLS_AES_128_GCM_SHA256\n"
        ),
        "classical": f"ClientHello for CurveP384\n{group}\n",
        "mlkem768": f"ClientHello for X25519MLKEM768\n{group}\n" * 2,
        "classical-auth": f"ClientHello for SecP384r1MLKEM1024\n{signature}\n",
    }


def storage_events(provider):
    traces = s3_traces()
    if provider == "gcs":
        traces["strict"] = (
            traces["strict"]
            .replace("s3 PUT ", "gcs POST upload ")
            .replace("s3 GET ", "gcs GET media ")
        )
    return {k: loopback_storage.events(provider, trace) for k, trace in traces.items()}


def expiry_metrics(backend):
    return dict(
        original_voter=1,
        admitting_voter=3,
        initial_denial_ns=12,
        restart_denial_ns=30,
        poll_start_ns=40,
        admitted_ns=60_000_000_000,
        quota_denials=2,
        probe="fresh" if backend == "raft" else "persistent",
        **(
            dict(
                fresh_admitted_ns=120_000_000_000,
                second_poll_start_ns=61_000_000_000,
                second_quota_denials=5,
            )
            if backend == "quepaxa"
            else {}
        ),
    )


def continuity_metrics(backend):
    values = expiry_metrics(backend)
    values.update(probe="fresh", quota_denials=4)
    if backend == "raft":
        values.update(
            second_quota_denials=5,
            second_poll_start_ns=61_000_000_000,
            persistent_admitted_ns=120_000_000_000,
        )
    return values


def replacement_evidence(catalog):
    return {
        "catalog": catalog,
        "group": 23,
        "previous": [4, 5, 6],
        "successors": [4, 5, 7],
        "source": 4,
        "alternate": 6,
        "sealed": 33,
        "membership_exit": 54,
        "converted": 57,
        "cold_applied": [57, 60],
        "previous_revision": 45,
        "publication_queries": 3,
        "successor_revision": 88,
        "cold_revisions": [88, 88],
        "revoked": [4, 5, 7],
        "rows": 4,
    }


def supersession_evidence(catalog):
    return {
        "catalog": catalog,
        "group": (1 << 63) + 41,
        "successors": [4, 6, 7],
        "terms": [7, 9],
        "sealed": 31,
        "membership_exit": 43,
        "converted": 43,
        "previous_revision": 121,
        "published_revision": 127,
        "cold_revision": 127,
        "cold_applied": 43,
    }


def compaction_evidence(name):
    mode = quepaxa_qualification.CASES[name]
    scope = canonical_json_sha256(["inventory", mode])
    return {
        "mode": mode,
        "scope_sha256": scope,
        "voters": [
            {
                "voter": voter,
                "installed": mode == "installed" and voter == 6,
                "generation_sha256": canonical_json_sha256([mode, voter]),
                "snapshot_index": 19,
                "recovered_index": 21,
                "dependency_scope_sha256": scope,
                "roles": ["payload", "primary", "witness"],
                "store_count": 6,
                "cold_reopen": True,
                "local_read": True,
                "quorum_healthy": True,
            }
            for voter in (4, 5, 6)
        ],
    }


def maintenance_job_evidence(name):
    backend = "raft" if name.endswith("[raft]") else "quepaxa"
    return {
        "case": name.split("::")[1],
        "backend": backend,
        "table_ids": [91, 91, 37],
        "stopped_voter": 4,
        "verified_directories": 4,
        "store_ids_sha256": canonical_json_sha256([f"{backend}-{i}" for i in range(4)]),
        "recovered": {"queued": 2},
        "peer": {"queued": 2},
        "fresh": {"cancelled": 2},
        "wrong_issuer": {"get_404": 4, "advance_404": 4, "cancel_404": 4},
        "detached": {"get_404": 12, "advance_404": 12, "cancel_404": 12},
    }


def mixed_index_evidence(name):
    # Deliberately use nonmonotonic group IDs and independent fixture counts.
    split = "split" in name
    rotation = "mixed_index_rejoin" in name
    rollback = name.endswith("merge_rejoin[quepaxa]")
    if rotation:
        layout = [(42, {"profiles": 3, "generated": 2})]
    elif split:
        layout = [(g, {"profiles": 1, "generated": 1, "terms": 1}) for g in (90, 23)]
    elif rollback:
        layout = [(g, {"profiles": 1, "generated": 1}) for g in (51, 90, 23)]
    else:
        layout = [
            (90, {"profiles": 2, "generated": 2}),
            (23, {"profiles": 1, "generated": 1}),
        ]
    generated_only = "test_encrypted_generated_sparse_merge" in name
    if generated_only:
        layout = [(90, {"generated": 2}), (23, {"generated": 1})]
    elif name.endswith("-sparse]"):
        for _, counts in layout:
            counts["terms"] = counts["profiles"]
    cold = [[g, n, counts] for g, counts in sorted(layout) for n in (4, 5, 6)]
    quorums = []
    if rotation:
        quorums.append([[42, n, {"profiles": 2, "generated": 2}] for n in (4, 6)])
    if not generated_only and (not split or "-rejoin]" in name or "row_grants" in name):
        quorums.append([v for v in cold if v[1] in (5, 6)])
    result = {
        "case": name.split("::")[1],
        "backend": "raft" if "[raft" in name else "quepaxa",
        "groups": [g for g, _ in layout],
        "restarts": 1 if generated_only else 2,
        "stopped": [v[:2] for v in cold],
        "rotated": [[42, n] for n in (4, 5, 6)] if rotation else [],
        "quorums": quorums,
        "cold": cold,
    }
    if rotation:
        result["rotation_checks"] = [
            {
                "voter": 6,
                "envelopes": 6,
                "surviving": [[42, n, {"profiles": 2, "generated": 2}] for n in (4, 5)],
                "reopened": quorums[0],
            },
            {"voter": 4, "envelopes": 6, "surviving": cold[1:], "reopened": cold},
            {"voter": 5, "envelopes": 6, "surviving": cold[::2], "reopened": cold},
        ]
    return result


def roll_evidence(name):
    expected = local.RELEASE_ROLL_CASES[name]
    order = expected["roll_order"]
    metadata = [1, 3, 2]
    data = {"node-order": [4, 5, 6], "leader-first": [5, 4, 6]}.get(order, [4, 6, 5])
    voters = data + metadata if order == "data-first" else metadata + data
    changes = range(5) if order == "data-first" else (3, 4)
    steps = []
    for index, voter in enumerate(voters):
        partial = expected["shards"] == 3 and index in changes
        steps.append(
            dict(
                voter=voter,
                leader=6,
                ingress=voter
                if voter in data and expected["ingress"] == "restarted"
                else 6,
                rejected=3 if partial and voter in data else 0,
                batches=3 if partial else 1,
            )
        )
    return dict(expected, incumbents={"metadata": 2, "data": 5}, steps=steps)


def restore_evidence(name):
    nodes = [4, 5, 6, 7, 8] if "five_voter" in name else [4, 5, 6]
    spread = "shard_roster" in name
    assignments = []
    takeover = "superseded" in name or name == local.RESTORE_DRAIN_CASE
    if "quorum_loss" in name or takeover:
        assignments.append([3, 18, 7])
    if takeover:
        assignments.append([1, 19, 8])
    placements = [
        [group, node + shift if spread else node]
        for group, shift in ((12, 3), (24, 0), (99, 2))
        for node in nodes
    ]
    return {
        "assignments": assignments,
        "terminal_attempt": 9,
        "placements": placements,
        "verified_directories": 48 if spread else (70 if len(nodes) == 5 else 42),
        "cold": placements,
        "rows": ["b" * 64] * 2,
    }


def successor_evidence(restore):
    quorum = dict(
        voters=[8, 9],
        row_count=4,
        rows_sha256="c" * 64,
        replay_status=201,
        replay_sha256="a" * 64,
    )
    return dict(
        restore_sha256=canonical_json_sha256(restore),
        placements=[
            [[group, node] for group in (12, 24, 99) for node in voters]
            for voters in ((4, 5, 7), (4, 7, 8), (7, 8, 9))
        ],
        receipt_sha256="a" * 64,
        stopped=[7, 8, 9],
        conflict_status=409,
        live=quorum,
        cold=quorum.copy(),
        post_write=dict(voters=[8, 9], row_count=5, rows_sha256="d" * 64),
    )


def migration_evidence(name):
    def pin(role):
        return hashlib.sha256(f"{role}/{name}".encode()).hexdigest()

    backend, mode = local.migration.NODES[name]
    standby = backend == "hot_standby"
    index = "recovery_text" if standby else "full_text_index_v0"
    if mode == "relational":
        index = "by_body"
    generation = f"restored-{mode}"
    successor = pin("successor")
    steps = dict(
        backup=dict(
            sha256=successor,
            cipher="aes256-gcm",
            wrapping_key_id="archive" if standby else "recovery",
        ),
        archive_handoff=dict(
            operation="rotate" if mode == "relational" else "rewrap",
            data_key_rotated=mode == "relational",
            source_sha256=pin("source"),
            destination_sha256=successor,
            successor_only=True,
            source_retained=True,
            key_retirement_authorized=False,
        ),
        cancellation=dict(job_id="131", published_tables=0),
        interruption=dict(job_id="137", attempt_id=1),
        resume=dict(job_id="137", attempt_id=2),
        indexes=dict(
            index_name=index,
            rows=3 if standby else 4,
        ),
    )
    if standby:
        steps.update(
            plaintext=dict(rows=3, raw_marker=True, metadata_unenrolled=True),
            restore=dict(
                rows=3,
                wrong_key_rejected=True,
                encrypted_volume=True,
                metadata_verified=True,
            ),
            journals=dict(files=5, encrypted_volume=True),
            checkpoints=dict(
                generation=generation,
                sha256=pin("seed"),
                size_bytes=821,
                topology_sha256=pin("seed-topology"),
                checkpoint_sha256=pin("seed-checkpoint"),
            ),
            artifacts=dict(
                authenticated=True,
                metadata_key_id="metadata",
                workflow_key_id="workflow",
            ),
            enrollment=dict(
                method="restore_and_seed",
                scope="standby_metadata",
                stores=2,
                cluster_id=1,
                table_id=2,
                shard_id=3,
                timeline_id=4,
                epoch=2,
            ),
            seed=dict(generation=generation, checkpoint_lsn=4, rows=3),
            replay=dict(lsn=5, rows=4, rewritten_rows=1),
            acknowledgement=dict(
                lsn=5,
                inserted=2,
                sync_mode="remote_apply",
                changed_policy_rejected=True,
            ),
            promotion=dict(switch_lsn=6, timeline_id=5, epoch=3),
            restart=dict(
                durable_lsn=6,
                rows=4,
                index_name=index,
                indexed_rows=4,
                retired_body_absent=True,
            ),
            fencing=dict(primary_id="primary-a", fence_sha256="b" * 64),
            rewrap=dict(
                scope="standby_metadata",
                stores=2,
                predecessor="metadata",
                primary_successor="metadata-primary",
                standby_successor="metadata-standby",
            ),
            independent_keys=dict(
                primary_scope_id=pin("primary")[:32],
                standby_scope_id=pin("standby")[:32],
                wrong_keys_rejected=True,
            ),
            retained=dict(dependencies=8, key_reference="metadata"),
            archives=dict(generation=generation, sha256=pin("seed"), copies=2),
            retirement=dict(
                status="retirement_dependency",
                live_key_reference="metadata-primary-live",
                live_key_status="verified_clear",
                live_stores_rewrapped=2,
                retained_seeds=2,
                omitted_seeds_rejected=True,
            ),
            post_recovery=dict(
                scope="standby_metadata",
                key_reference="metadata-primary-live",
                status="verified_clear",
                key_retirement_authorized=False,
                primary_scope_id=pin("primary")[:32],
                standby_scope_id=pin("standby")[:32],
                verified_copies=8,
                inventory_sha256=pin("standby-inventory"),
                archive_sha256=pin("seed"),
                topology_sha256=pin("seed-topology"),
                checkpoint_sha256=pin("seed-checkpoint"),
                fence_sha256="b" * 64,
                durable_lsn=6,
            ),
        )
    else:
        groups = [42, 43, 44]
        inventories = {
            role: dict(
                stores=13 if backend == "quepaxa" and role != "7" else 7,
                verified_copies=28,
                store_ids_sha256=pin("stores-" + role.removeprefix("retained-")),
                envelopes_sha256=pin("envelopes-" + role),
                inventory_sha256=pin("post-" + role),
            )
            for role in ("4", "5", "6", "7", "retained-4")
        }
        steps.update(
            plaintext=dict(rows=3, raw_marker=True, stores=9),
            restore=dict(
                rows=3, wrong_key_rejected=True, encrypted_volume=True, stores=42
            ),
            journals=dict(groups=3, voters=3),
            checkpoints=dict(
                groups=3,
                priming_rows=6 if backend == "raft" else 3,
                sha256=pin("checkpoint"),
            ),
            artifacts=dict(
                groups=3,
                kind="graph_dense_sparse"
                if mode == "document"
                else "relational_secondary",
            ),
            enrollment=dict(
                method="fresh_restore",
                scope="session_table_journal",
                store_ids_sha256=pin("enrolled"),
                voters=3,
                groups=groups,
                stores=21,
            ),
            rewrap=dict(
                scope="session_table_journal",
                store_ids_sha256=pin("enrolled"),
                voter_envelopes_sha256=canonical_json_sha256(
                    {n: inventories[n]["envelopes_sha256"] for n in ("4", "5", "6")}
                ),
                stores=21,
                cancelled_stores=18 if backend == "quepaxa" else 0,
                predecessor="migration",
                successor="successor",
            ),
            restart=dict(voters=3, rows=4),
            retained=dict(
                dependencies=7, key_reference="migration", sha256=pin("retained")
            ),
            retirement=dict(
                blocked_before_rewrap=28,
                verified_copies=28,
                rewrapped_sha256=pin("envelopes-retained-4"),
            ),
            post_recovery=dict(
                scope="session_table_journal",
                key_reference="migration",
                successor="successor",
                status="verified_clear",
                key_retirement_authorized=False,
                placement=[[group, node] for group in groups for node in (4, 5, 7)],
                retained_sha256=pin("retained"),
                cold_reopen_sha256=pin("replacement"),
                released_sha256=pin("rejoined"),
                inventories=inventories,
            ),
            replacement=dict(
                departing=6,
                incoming=7,
                groups=3,
                stores=14,
                sha256=pin("replacement"),
                primary_sha256=pin("envelopes-7"),
                index_name=index,
                indexed_rows=5,
                local_index_groups=3,
            ),
            rejoin=dict(
                node=7,
                rows=13 if backend == "raft" else 10,
                missed=3,
                sha256=pin("replacement"),
                primary_sha256=pin("envelopes-7"),
                index_name=index,
                indexed_rows=8,
                local_index_groups=3,
                missed_indexed=3,
                retired_body_absent=True,
            ),
        )
        if backend == "quepaxa":
            plan = hashlib.sha256(f"plan/{name}".encode()).digest()
            image = hashlib.sha256(f"image/{name}".encode()).digest()
            snapshot = hashlib.sha256(f"learner/{name}".encode()).hexdigest()
            marker = local.migration.confirmed_learner_progress(plan, 41, image, 4096)
            steps["learner_resume"] = dict(
                receiver=7,
                group=42,
                backup_sha256=successor,
                plan_blake3=plan.hex(),
                interrupted_index=41,
                installed_index=41,
                republished_after_busy_index=None,
                activation_index=43,
                confirmed_bytes=4096,
                image_id=image.hex(),
                progress_sha256=hashlib.sha256(marker).hexdigest(),
                interrupted_sha256=snapshot,
                resumed_sha256=snapshot,
                installed_sha256=snapshot,
                same_file=True,
                progress_removed=True,
            )
            steps["cancelled_owners"] = dict(
                plan_blake3=pin("cancelled"), revision=3, groups=3, assignments=9
            )
            steps["retained"]["dependencies"] = 13
        else:
            departure = dict(
                node=6,
                primary_sha256=inventories["6"]["envelopes_sha256"],
                root_sha256=pin("root-6"),
                data_sha256=pin("data-6"),
                wal_sha256=pin("wal-6"),
                session_sha256=pin("session-6"),
                cancelled_apply=dict(
                    node=6,
                    plan_blake3=pin("cancelled"),
                    job_id=steps["cancellation"]["job_id"],
                    revision=4,
                    groups=[31, 32, 33],
                    retained=[31, 33],
                ),
            )
            steps["rewrap"]["raft_departure_sha256"] = canonical_json_sha256(departure)
            steps["post_recovery"]["raft_departure"] = dict(
                **departure,
                removed_groups=groups.copy(),
                session_copies=3,
                session_inventory_sha256=pin("post-session-6"),
            )

    def reader(step, **observed):
        steps[step] = dict(
            scope=f"{backend}-{mode}/{step}",
            backup_sha256=steps["backup"]["sha256"],
            **observed,
        )

    if standby:
        for step in ("reader_replay", "reader_rewrap"):
            reader(
                step,
                lsn=5,
                page_sha256=pin("token"),
                resumed_rows=2,
                expected_sha256=pin("tail"),
                resumed_sha256=pin("tail"),
                fresh_page_sha256=pin(step),
                fresh_tail_rows=3,
                fresh_tail_sha256=pin("fresh-tail"),
            )
        reader(
            "reader_fencing",
            page_sha256=pin("token"),
            former_status=503,
            promoted_status=409,
            cold_promoted_status=409,
            fresh_page_sha256=pin("promoted"),
            fresh_tail_rows=3,
            fresh_tail_sha256=pin("fresh-tail"),
            cold_fresh_page_sha256=pin("cold-promoted"),
            cold_fresh_tail_rows=3,
            cold_fresh_tail_sha256=pin("fresh-tail"),
            switch_lsn=6,
            fence_sha256="b" * 64,
        )
    else:
        reader(
            "reader_rewrap",
            gateway=5,
            receiver=4,
            before_rows=4,
            fresh_rows=4,
            rewritten_rows=1,
            before_sha256=pin("before"),
            retained_sha256=pin("before"),
            fresh_sha256=pin("rewrapped"),
            released_sha256=pin("rewrapped"),
        )
        reader(
            "reader_rejoin",
            gateway=4,
            receiver=7,
            before_rows=5,
            fresh_rows=8,
            rewritten_rows=1,
            before_sha256=pin("sentinel"),
            retained_sha256=pin("sentinel"),
            fresh_sha256=pin("rejoined"),
            released_sha256=pin("rejoined"),
            baseline_sha256=pin("rewrapped"),
        )
    return dict(version=6, backend=backend, mode=mode, observations=steps)


def takeover_evidence(name):
    backend, mode = local.migration.TAKEOVER_NODES[name]
    return dict(
        backend=backend,
        mode=mode,
        plan_sha256=canonical_json_sha256(["plan", name]),
        job_id=str(120 + sorted(local.migration.TAKEOVER_NODES).index(name)),
        initial=[1, 3, 1],
        successor=[3, 4, 2],
        published_tables=1,
        table_manifest_sha256=canonical_json_sha256(["manifest", name]),
        placement_sha256=canonical_json_sha256(["placement", name]),
        cold_recovery=True,
    )


def catalog_rebuild_evidence():
    from blake3 import blake3
    from recovery.quepaxa import CATALOG_GROUP, catalog_snapshot_owner

    roster = [1, 2, 3]
    incarnation = "bc" * 16
    generation = "ab" * 16
    catalog = catalog_snapshot_owner(incarnation.encode().hex())

    def prefix(index):
        return canonical_json_sha256(["catalog", index])

    def checkpoint(node, index, *, installed=False, rebuilt=False):
        def digest(label):
            return canonical_json_sha256([node, index, label])

        selector = digest("selector")[:32]
        header = (b"QWG2" if installed else b"QWG1") + bytes.fromhex(selector)
        header += (index.to_bytes(8, "little") + bytes.fromhex(prefix(index))) * 2
        pin = dict(
            catalog_owner=catalog,
            catalog_voters=roster,
            catalog_node=node,
            catalog_install=installed,
            voter_generation=generation if rebuilt else None,
            group=CATALOG_GROUP,
            id=selector,
            selector_sha256=hashlib.sha256(
                header + blake3(header).digest()
            ).hexdigest(),
            cut_index=index,
            cut_hash=prefix(index),
            snapshot_index=index,
            snapshot_hash=prefix(index),
        )
        return dict(
            pin=pin,
            package=digest("package"),
            stores=dict(wal=digest("wal"), metadata=digest("metadata")),
        )

    def observations(index, offline):
        def sample(node):
            return dict(
                version=1,
                incarnation=incarnation,
                group=CATALOG_GROUP,
                epoch=1,
                generation=generation,
                node=node,
                members=roster,
                index=index,
                prefix=prefix(index),
            )

        return dict(
            quorum=[sample(n) for n in roster if n != offline],
            rejoined=[sample(n) for n in roster],
        )

    remounted = canonical_json_sha256("replacement")
    return dict(
        prior=[checkpoint(1, 28), checkpoint(2, 8), checkpoint(3, 25)],
        rebuilt=[checkpoint(n, 32, installed=n == 3, rebuilt=True) for n in roster],
        rewrapped=remounted,
        remounted=remounted,
        quorums=[observations(25, 1), observations(39, 2)],
    )


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "wrong-case",
        "mount-only",
        "lagging-donor",
        "changed-target",
        "prior-keys",
        "changed-mount",
        "selector",
        "incarnation",
        "stale-generation",
        "quorum-without-replacement",
        "split-prefix",
        "stale-read",
        "wrong-install",
        "changed-identity",
        "late-snapshot",
        "duplicate-keys",
        "stale-rewrap",
    ],
)
def test_catalog_rebuild_requires_two_cold_quorums_and_matching_rewrap(tmp_path, fault):
    matrix = local.FOCUSED[local.COMPACTED_CATALOG_FOCUS]
    key = quepaxa_qualification.CATALOG_REBUILD
    path = tmp_path / "rebuild.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    _, report = local.verify_results(path, matrix)
    assert report[key] == catalog_rebuild_evidence()
    prop = suite.find(f".//property[@name='{key}']")
    row = json.loads(prop.get("value"))
    prior, rebuilt = row["prior"], row["rebuilt"]
    first, second = row["quorums"]
    if fault == "missing":
        prop.set("name", "unused")
    elif fault == "duplicate":
        case = suite.find(
            f"./testcase[@name='{quepaxa_qualification.REBUILD_TEST}']/properties"
        )
        ET.SubElement(case, "property", **prop.attrib)
    elif fault == "wrong-case":
        case = suite.find(
            f"./testcase[@name='{local.COMPACTED_CATALOG_TEST}']/properties"
        )
        ET.SubElement(case, "property", **prop.attrib)
    elif fault == "mount-only":
        suite.find(f".//property[@name='{local.REMOUNT_MARKER}']").set(
            "name", local.CHECKPOINT_MARKER
        )
    elif fault == "lagging-donor":
        for group in first.values():
            for sample in group:
                sample["index"] = prior[1]["pin"]["cut_index"]
                sample["prefix"] = prior[1]["pin"]["cut_hash"]
    elif fault == "changed-target":
        rebuilt[2]["package"] = prior[2]["package"]
    elif fault == "prior-keys":
        rebuilt[2]["stores"] = prior[2]["stores"]
    elif fault == "changed-mount":
        row["remounted"] = rebuilt[2]["package"]
    elif fault == "selector":
        rebuilt[0]["pin"]["id"] = prior[0]["pin"]["id"]
    elif fault == "incarnation":
        second["quorum"][0]["incarnation"] = "ba" * 16
    elif fault == "stale-generation":
        second["quorum"][0]["generation"] = ""
    elif fault == "quorum-without-replacement":
        first["quorum"] = first["rejoined"][:2]
    elif fault == "split-prefix":
        for sample in first["quorum"]:
            sample["prefix"] = "bc" * 32
    elif fault == "stale-read":
        for group in second.values():
            for sample in group:
                sample["index"] = first["quorum"][0]["index"]
                sample["prefix"] = first["quorum"][0]["prefix"]
    elif fault == "wrong-install":
        rebuilt[2]["pin"]["catalog_install"] = False
    elif fault == "changed-identity":
        rebuilt[0]["pin"]["catalog_owner"] = rebuilt[0]["pin"]["catalog_owner"].replace(
            "6263", "6161"
        )
    elif fault == "late-snapshot":
        for group in first.values():
            for sample in group:
                sample["index"] = rebuilt[0]["pin"]["cut_index"]
                sample["prefix"] = rebuilt[0]["pin"]["cut_hash"]
    elif fault == "duplicate-keys":
        rebuilt[1]["stores"] = rebuilt[0]["stores"]
    elif fault == "stale-rewrap":
        row["remounted"] = row["rewrapped"] = rebuilt[2]["package"]
    prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError):
        local.verify_results(path, matrix)


def catalog_snapshot_evidence():
    def digest(voter, role):
        return hashlib.sha256(f"catalog-{voter}-{role}".encode()).hexdigest()

    return [
        dict(
            voter=voter,
            snapshot_index=index,
            cut_index=index + 1,
            generation_id=digest(voter, "generation")[:32],
            selector_sha256=digest(voter, "selector"),
            source_sha256=digest(voter, "old"),
            package_sha256=digest(voter, "new"),
            receipt_sha256=digest(voter, "receipt"),
            cold_receipt_sha256=digest(voter, "receipt"),
        )
        for voter, index in ((3, 12), (1, 22), (2, 36))
    ]


def rotation_receipt(row):
    row = dict(row)
    row.pop("receipt_sha256", None)
    return dict(row, receipt_sha256=canonical_json_sha256(row))


def rotation_evidence(backend):
    cuts = ([17, 5, 2, 18, 64, 128], [17, 6, 3, 25, 64, 129], [17, 4, 3, 32, 64, 128])
    return [
        rotation_receipt(
            dict(
                catalog_backend=backend,
                data_backend=backend,
                managed_backend="raft",
                incarnation_sha256=canonical_json_sha256(["cluster", backend]),
                root_sha256=canonical_json_sha256(["root", backend, cut[1]]),
                capture_sha256=canonical_json_sha256(["capture", backend, cut[1]]),
                physical_sha256=canonical_json_sha256(["physical", backend, cut[1]]),
                inventory_sha256=canonical_json_sha256(["inventory", backend, cut[1]]),
                cut=cut,
            )
        )
        for cut in cuts
    ]


LITE_REMOUNTS = {
    "source_sha256": canonical_json_sha256("retained AFB"),
    "destination_sha256": canonical_json_sha256("updated protected Lite"),
}


def child_proof_evidence(backend):
    return dict(
        catalog_backend=backend,
        data_backend=backend,
        incarnation_sha256=hashlib.sha256(backend.encode()).hexdigest(),
        child_table_ids=[41, 43],
    )


def standby_tls_steps(name):
    steps = [
        "classical_group:TlsAlert",
        "weaker_hybrid:TlsAlert",
        "untrusted_ca:TlsCertificateNotVerified",
    ]
    if name.endswith("[hybrid]"):
        return [*steps, "trusted:10"]
    return [
        *steps,
        "classical_identity:TlsAlert",
        "trusted:10",
        "overlap_original:13",
        "rollover:14",
        "retired_issuer:TlsCertificateNotVerified",
        "replacement_classical_identity:TlsAlert",
        "replacement_classical_group:TlsAlert",
        "replacement_weaker_hybrid:TlsAlert",
        "replacement:16",
        "old_primary:fenced",
        "promotion:17",
        "reopened:17",
    ]


def standby_tls_report():
    return {
        name: {
            stage: int(value) if value.isdigit() else value
            for stage, value in (s.split(":") for s in standby_tls_steps(name))
        }
        for name in local.STANDBY_TLS_NODES
    }


def voter_grant_evidence(name):
    backend = name.rsplit("[", 1)[1].removesuffix("]")
    return dict(
        backend=backend,
        gateway=4,
        departing=6,
        incoming=7,
        survivors=[4, 5, 7],
        modes={
            mode: dict(
                backend=backend,
                table=f"retained_{mode}",
                storage_mode=mode,
                group=index,
                held="200:200:403:200",
                gateway="403:200:200",
                rejoin="200:200:403:200:403:200:200",
                before_sha256=hashlib.sha256(
                    f"{name}/{mode}/before".encode()
                ).hexdigest(),
                after_sha256=hashlib.sha256(
                    f"{name}/{mode}/after".encode()
                ).hexdigest(),
            )
            for index, mode in enumerate(("document", "relational"), 1)
        },
    )


def results(path, names, *, volume=False):
    suite = ET.Element("testsuite")
    for name in names:
        module, test = name.split(".py::")
        case = ET.SubElement(suite, "testcase", classname=module, name=test)
        if scenario := local.LOCAL_STORAGE_CASES.get(name):
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="local_storage_recovery",
                value=json.dumps({"scenario": scenario}),
            )
        if name in local.RESTORE_CASES or name == local.RESTORE_DRAIN_CASE:
            props = ET.SubElement(case, "properties")
            restore = restore_evidence(name)
            ET.SubElement(
                props,
                "property",
                name="quepaxa_restore",
                value=json.dumps(restore),
            )
            if name == local.RESTORE_DRAIN_CASE:
                ET.SubElement(
                    props,
                    "property",
                    name="quepaxa_restore_successors",
                    value=json.dumps(successor_evidence(restore)),
                )
        if name in local.migration.NODES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="encryption_migration",
                value=json.dumps(migration_evidence(name)),
            )
        if name in local.migration.TAKEOVER_NODES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="replica_takeover",
                value=json.dumps(takeover_evidence(name)),
            )
        if name in local.VOTER_GRANT_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="voter_read_grants",
                value=json.dumps(voter_grant_evidence(name)),
            )
        if name in local.PAGE_CASES:
            groups = list(range(local.PAGE_WIDTH + 1, 0, -1))
            domain = 1000 if local.PAGE_CASES[name] == "raft" else 2000
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="statement_pages",
                value=json.dumps(
                    dict(
                        backend=local.PAGE_CASES[name],
                        table=100,
                        instant=1 << 64,
                        groups=groups,
                        boundary=[
                            [node, group, f"{domain + node * 100 + group:032x}"]
                            for node in (4, 5, 6)
                            for group in groups[-2:]
                        ],
                    )
                ),
            )
        if name in local.STATEMENT_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="statement_recovery",
                value=local.STATEMENT_CASES[name],
            )
        if name in local.SECONDARY_CASES:
            backend, voters, profile = local.SECONDARY_CASES[name]
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="secondary_index_recovery",
                value=f"{backend}:{voters}:{profile}",
            )
        if name in quepaxa_qualification.CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=quepaxa_qualification.FIELD,
                value=json.dumps(compaction_evidence(name)),
            )
        if name in local.MAINTENANCE_JOB_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="maintenance_job_recovery",
                value=json.dumps(maintenance_job_evidence(name)),
            )
        if name in local.MIXED_INDEX_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="mixed_index_recovery",
                value=json.dumps(mixed_index_evidence(name)),
            )
        if catalog := local.REPLACEMENT_CASES.get(name):
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="managed_checkpoint_replacement",
                value=json.dumps(replacement_evidence(catalog)),
            )
        if catalog := local.SUPERSESSION_CASES.get(name):
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="managed_checkpoint_supersession",
                value=json.dumps(supersession_evidence(catalog)),
            )
        for focus, backend in (
            (local.RAFT_DERIVED_FOCUS, "raft"),
            (local.QUEPAXA_DERIVED_FOCUS, "quepaxa"),
        ):
            if name not in local.expected_cases(local.FOCUSED[focus]):
                continue
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=f"{backend}_derived_storage",
                value="authenticated-and-scanned",
            )
        if name in local.QUEPAXA_STATEMENT_CASES:
            ET.SubElement(
                case.find("properties"),
                "property",
                name="quepaxa_statement_grants",
                value="remote-warm-current-cold-both-revoked",
            )
        if backend := local.CHILD_PROOF_CASES.get(name):
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="initial_child_proof",
                value=json.dumps(child_proof_evidence(backend)),
            )
        if backend := local.ROTATION_CASES.get(name):
            props = ET.SubElement(case, "properties")
            for observation in rotation_evidence(backend):
                ET.SubElement(
                    props,
                    "property",
                    name="local_managed_rotation",
                    value=json.dumps(observation),
                )
        if name in local.CATALOG_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=local.CATALOG_CASES[name],
                value="[[3,15],[1,26],[2,48]]",
            )
        if name == quepaxa_qualification.REBUILD_CASE:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=quepaxa_qualification.CATALOG_REBUILD,
                value=json.dumps(catalog_rebuild_evidence()),
            )
        if name == local.COMPACTED_CATALOG_CASE:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=local.CATALOG_SNAPSHOTS,
                value=json.dumps(catalog_snapshot_evidence()),
            )
        if name in local.DISCONNECT_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="commit_disconnect",
                value=f"{local.DISCONNECT_CASES[name]}:1:2:6",
            )
        if volume:
            marker = "encrypted_checkpoint_volume"
            if name in local.migration.NODES or name in local.migration.TAKEOVER_NODES:
                marker = "encrypted_migration_remount"
            elif name in local.CAPACITY_CASES:
                marker = "encrypted_maintenance_capacity"
            elif name in local.CHECKPOINT_REMOUNT_CASES:
                marker = "encrypted_checkpoint_remount"
            elif name in local.ARCHIVE_REMOUNT_CASES:
                marker = "encrypted_archive_destination_remount"
            elif name == f"test_standby.py::{local.STANDBY_METADATA_CASE}":
                marker = "encrypted_standby_metadata_key_remount"
            elif any(
                name in local.expected_cases(local.FOCUSED[f])
                for f in (local.STANDBY_FOCUS, local.STANDBY_UPGRADE_FOCUS)
            ):
                marker = "encrypted_standby_verifier_remount"
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name=marker,
                value=local.volume_profile(),
            )
        if name == local.LITE_EXPORT_CASE:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="released_lite_remounts",
                value=json.dumps(LITE_REMOUNTS),
            )
        if name in local.RELEASE_ROLL_CASES:
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="released_roll",
                value=json.dumps(roll_evidence(name)),
            )
        if name in local.RELEASE_TRANSFER_CASES:
            observed = local.RELEASE_TRANSFER_CASES[name]
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="released_transfer",
                value=json.dumps(
                    dict(
                        observed,
                        unchanged_envelopes=observed["verified_data_stores"] + 3,
                    )
                ),
            )
        if volume and name in MANAGED_SQL_GRANTS:
            case.set("time", str(MANAGED_SQL_TIMES[name]))
            for value in MANAGED_SQL_GRANTS[name]:
                ET.SubElement(
                    case.find("properties"),
                    "property",
                    name="managed_sql_grant",
                    value=value,
                )
        if name.startswith("test_data_auth_rotation.py::"):
            backend = name.rsplit("[", 1)[1][:-1]
            props = case.find("properties")
            if props is None:
                props = ET.SubElement(case, "properties")
            for entry in ("4:primary:4", "5:metadata:4", "6:accounts:4"):
                ET.SubElement(
                    props,
                    "property",
                    name="cold_data_account",
                    value=f"{backend}:{entry}",
                )
        if name in local.STANDBY_TLS_NODES:
            props = ET.SubElement(case, "properties")
            for step in standby_tls_steps(name):
                ET.SubElement(props, "property", name="standby_tls_step", value=step)
        if volume and name in local.expected_cases(
            local.FOCUSED[local.PEER_DISK_FOCUS]
        ):
            ET.SubElement(
                case.find("properties"),
                "property",
                name="peer_recovery",
                value=(
                    "raft:30"
                    if "test_data_raft_rolling_" in name
                    else "raft:54"
                    if "test_data_raft_" in name
                    else "quepaxa:30"
                ),
            )
        if name in local.SESSION_BACKENDS or name in local.CONTINUITY_BACKENDS:
            metrics = (
                expiry_metrics(local.SESSION_BACKENDS[name])
                if name in local.SESSION_BACKENDS
                else continuity_metrics(local.CONTINUITY_BACKENDS[name])
            )
            for key, value in metrics.items():
                ET.SubElement(
                    case.find("properties"),
                    "property",
                    name="session_expiry_" + key,
                    value=str(value),
                )
        if (
            name == local.TENANT_INCREMENTAL_CASE
            or name in local.TENANT_FLEET_CASES
            or name in local.TENANT_STORAGE_CASES
        ):
            cold = (
                local.tenant_fleet_observations(local.TENANT_FLEET_CASES[name])
                if name in local.TENANT_FLEET_CASES
                else local.TENANT_COLD.copy()
            )
            if route := local.TENANT_STORAGE_CASES.get(name):
                cold["remounts"] = 0
                if name in local.TENANT_CHAIN_CASES:
                    cold["admitted_members"] = 2
                if name in local.TENANT_VOLUME_CASES:
                    cold.update(
                        remounts=1,
                        source_detached=1,
                        archive_remounts=2,
                        rewrapped_primary_stores=21,
                        verified_successor_envelopes=21,
                    )
                cold["migrated_base_rows"] = 0
                for stage, backend in zip(("source", "target"), route, strict=True):
                    cold[f"{stage}_{backend}_stores"] = 42
                    cold[f"{stage}_{backend}_catalog_stores"] = 6
                    cold[f"{stage}_{backend}_auth_stores"] = 6
            properties = case.find("properties")
            if properties is None:
                properties = ET.SubElement(case, "properties")
            for field, value in cold.items():
                ET.SubElement(
                    properties,
                    "property",
                    name="tenant_cold_" + field,
                    value=str(value),
                )
        if name == local.TENANT_LARGE_CASE:
            properties = case.find("properties")
            if properties is None:
                properties = ET.SubElement(case, "properties")
            for key, (phase, field) in local.TENANT_METRICS.items():
                ET.SubElement(
                    properties,
                    "property",
                    name=key,
                    value=str(
                        local.TENANT_EXPECTED.get(phase, {}).get(
                            field, 0 if field == "gc_cycles" else 1234
                        )
                    ),
                )
        if name.startswith("test_auth.py::test_standalone_ranked_grant_revocation["):
            props = ET.SubElement(case, "properties")
            outcome = (
                "mapped-token-expired"
                if name.endswith("[local]")
                else "encrypted-lite-key-revoked"
            )
            for step in ("rerank-regrant", "embedding-regrant", outcome):
                ET.SubElement(props, "property", name="ranked_revocation", value=step)
        if name in local.REMOTE_DOCUMENT_CASES:
            backend = test.rsplit("[", 1)[1].removesuffix("]")
            props = ET.SubElement(case, "properties")
            for surface, status in REMOTE_DOCUMENT_STATUS.items():
                withdrawal = 401 if surface == "empty" else 403
                method = "GET" if surface.startswith("get_") else "POST"
                ET.SubElement(
                    props,
                    "property",
                    name=f"remote_document_grant.{surface}",
                    value=f"{backend}:{method}:{status}:403:{withdrawal}:401",
                )
        for step, outcomes in local.query_revocation_steps(test).items():
            props = case.find("properties")
            if props is None:
                props = ET.SubElement(case, "properties")
            ET.SubElement(
                props,
                "property",
                name=f"query_revocation.{step}",
                value=f"{test}:{outcomes[-1]}",
            )
        if provider := loopback_storage.CASES.get(name):
            props = ET.SubElement(case, "properties")
            ET.SubElement(
                props,
                "property",
                name=f"loopback_{provider}_tls",
                value=json.dumps(storage_events(provider)),
            )
        if name in local.ISSUER_TESTS:
            mode, policy, group, leaf, accepted = local.ISSUER_VARIANTS[
                local.ISSUER_TESTS[name]
            ]
            props = ET.SubElement(case, "properties")
            if accepted:
                routes = ["discovery", "jwks"] if mode == "discovery" else ["jwks"]
                for index, route in enumerate(routes * 2):
                    phase = "initial" if index < len(routes) else "rotated"
                    ET.SubElement(
                        props,
                        "property",
                        name="issuer_session",
                        value=f"{mode} {phase} {policy} {leaf} GET {route} TLS 1.3 {group} TLS_AES_128_GCM_SHA256",
                    )
            else:
                ET.SubElement(
                    props,
                    "property",
                    name="issuer_rejection",
                    value=f"{mode} {policy} {group} {leaf} {'signature' if leaf == 'classical' else 'group'}",
                )
        if name in (local.RELAY_CASE, local.CLUSTER_RELAY_CASE):
            props = ET.SubElement(case, "properties")
            if name == local.CLUSTER_RELAY_CASE:
                ET.SubElement(props, "property", name="relay_cluster", value="raft-3x3")
                for key in local.RELAY_FRONTEND_CONTROLS:
                    ET.SubElement(
                        props, "property", name=key, value="handshake failure"
                    )
            for scenario in (*local.RELAY_ALLOWED, *local.RELAY_DENIED):
                outcome = "124 --" if scenario in local.RELAY_ALLOWED else "0 SC"
                for channel in ("api", "pgwire"):
                    alpn = "postgresql" if channel == "pgwire" else "http/1.1"
                    ET.SubElement(
                        props,
                        "property",
                        name=f"relay_session.{scenario}.{channel}",
                        value=f"relay {channel}~ {channel} TLSv1.3 SecP384r1MLKEM1024 "
                        f"TLSv1.3 SecP384r1MLKEM1024 {outcome} "
                        f"TLS_AES_256_GCM_SHA384 TLS_AES_256_GCM_SHA384 {alpn} {alpn}",
                    )
        if name == local.CUTOVER_CASE:
            properties = ET.SubElement(case, "properties")
            for key, value in TIMINGS.items():
                ET.SubElement(properties, "property", name=key, value=str(value))
        if name in NATIVE_CASES:
            properties = case.find("properties")
            if properties is None:
                properties = ET.SubElement(case, "properties")
            for key, value in manifest_observations(name).items():
                ET.SubElement(properties, "property", name=key, value=value)
    ET.ElementTree(suite).write(path)
    return suite


@pytest.mark.parametrize(
    "missing", sorted(local.expected_cases(local.VERIFIER_ARCHIVE))
)
def test_require_historical_verifier_evidence(tmp_path, missing):
    path = tmp_path / "report.xml"
    for matrix in (local.VERIFIER_ARCHIVE, local.SERVER):
        names = local.expected_cases(matrix)
        assert missing in names
        results(path, names - {missing})
        with pytest.raises(ValueError, match="missing"):
            local.verify_results(path, matrix)


@pytest.mark.parametrize("provider", ["s3", "gcs"])
def test_storage_proxy_requires_local_origin_and_identifies_stale_helpers(provider):
    origin = "https://localhost:65535"
    assert loopback_storage.proxy_endpoint(provider, "strict", origin + "\n") == origin
    for line in (
        "",
        "https://localhost:0",
        "https://localhost:65536",
        "https://localhost:０１",
        "https://localhost:1234/private",
        "https://remote.invalid:443",
    ):
        with pytest.raises(
            ValueError, match=f"{provider.upper()} strict.*Rebuild"
        ) as exc:
            loopback_storage.proxy_endpoint(provider, "strict", line)
        assert not line or line not in str(exc.value)


@pytest.mark.parametrize(
    "reason", ["EOF", "timeout", "unknown certificate", "bad signature"]
)
def test_s3_tls_unknown_failure_cannot_prove_a_rejection(reason):
    trace = s3_traces()["mlkem768"]
    with pytest.raises(ValueError, match="S3 TLS"):
        loopback_storage.events(
            "s3",
            trace + "http: TLS handshake error from 127.0.0.1:41234: tls: " + reason,
        )


@pytest.mark.parametrize(
    "fault",
    [
        "absent",
        "duplicate",
        "misplaced",
        "suite",
        "profile",
        "group",
        "reason",
        "missing-retry",
        "bad-count",
        "control-request",
        "weak-get",
        "read-only",
        "wrong-cipher",
        "tls12",
        "unknown-control",
    ],
)
@pytest.mark.parametrize("provider", ["s3", "gcs"])
def test_loopback_storage_requires_observed_requests_and_rejections(
    tmp_path, fault, provider
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[f"{provider}-loopback-tls"]
    suite = results(path, local.expected_cases(matrix))
    props = suite[0].find("properties")
    item = props[0]
    events = json.loads(item.get("value"))
    if fault == "absent":
        props.remove(item)
    elif fault == "duplicate":
        props.append(item)
    elif fault == "misplaced":
        item.set("name", f"loopback_{provider}_other")
    elif fault == "suite":
        props.remove(item)
        ET.SubElement(suite, "properties").append(item)
    elif fault == "profile":
        del events["classical-auth"]
    elif fault == "unknown-control":
        events["default"] = events["strict"]
    elif fault == "group":
        events["classical"] = events["mlkem768"]
    elif fault == "reason":
        auth = events["classical-auth"]
        auth["rejected group"] = auth.pop("rejected signature")
    elif fault in ("missing-retry", "bad-count"):
        events["mlkem768"]["rejected group"] = 1 if fault == "missing-retry" else True
    else:
        strict = events["strict"]
        get = next(k for k in strict if k.startswith(f"{provider} GET "))
        if fault == "control-request":
            events["classical"][get] = 1
        elif fault == "read-only":
            del strict[
                next(
                    k
                    for k in strict
                    if k.startswith("s3 PUT " if provider == "s3" else "gcs POST ")
                )
            ]
        else:
            field, weak = {
                "weak-get": ("SecP384r1MLKEM1024", "X25519MLKEM768"),
                "wrong-cipher": ("TLS_AES_128_GCM_SHA256", "-"),
                "tls12": ("TLS 1.3", "TLS 1.2"),
            }[fault]
            strict[get.replace(field, weak)] = strict.pop(get)
    item.set("value", json.dumps(events))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match=f"{provider.upper()} TLS"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "fault", ["metadata-only", "s3-evidence", "no-upload", "control"]
)
def test_gcs_recovery_needs_both_media_and_upload(tmp_path, fault):
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(local.GCS_CASES))
    item = suite[0].find("properties")[0]
    evidence = storage_events("gcs")
    strict = evidence["strict"]
    if fault == "s3-evidence":
        evidence = storage_events("s3")
    elif fault == "control":
        item.set("name", "loopback_s3_tls")
    else:
        kind = "media" if fault == "metadata-only" else "upload"
        name = next(key for key in strict if f" {kind} " in key)
        strict[name.replace(kind, "metadata")] = strict.pop(name)
    item.set("value", json.dumps(evidence))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="GCS TLS"):
        local.verify_results(path, local.GCS_CASES)


@pytest.mark.parametrize("channel", ["api", "pgwire"])
@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "misplaced",
        "channel",
        "front-group",
        "missing-mutual",
        "back-group",
        "back-tls",
        "back-cipher",
        "front-alpn",
        "back-alpn",
        "no-response",
        "disconnect",
        "data-on-denial",
    ],
)
def test_relay_requires_paired_sessions(tmp_path, channel, change):
    matrix = local.FOCUSED[local.GO_TLS_FOCUS]
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(matrix))
    case = next(item for item in suite if item.find("properties") is not None)
    properties = case.find("properties")
    scenario = (
        "wrong-host" if change in ("disconnect", "data-on-denial") else "edge-drained"
    )
    if change == "missing-mutual":
        scenario = "mutual"
    prop = properties.find(f"property[@name='relay_session.{scenario}.{channel}']")
    if change in ("missing", "missing-mutual"):
        properties.remove(prop)
    elif change == "duplicate":
        properties.append(prop)
    elif change == "misplaced":
        other = next(item for item in suite if item is not case)
        ET.SubElement(other, "properties").append(prop)
    else:
        fields = prop.get("value").split()
        index, value = {
            "channel": (2, "api" if channel == "pgwire" else "pgwire"),
            "front-group": (4, "X25519"),
            "back-group": (6, "X25519MLKEM768"),
            "back-tls": (5, "-"),
            "back-cipher": (10, "TLS_AES_128_GCM_SHA256"),
            "front-alpn": (11, "-"),
            "back-alpn": (12, "http/1.1" if channel == "pgwire" else "postgresql"),
            "no-response": (7, "0"),
            "disconnect": (8, "CC"),
            "data-on-denial": (7, "124"),
        }[change]
        fields[index] = value
        prop.set("value", " ".join(fields))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="relay"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "key",
    [
        "relay_cluster",
        "relay_session.valid.api",
        "relay_session.classical-group.pgwire",
        *local.RELAY_FRONTEND_CONTROLS,
    ],
)
@pytest.mark.parametrize("fault", ["omit", "duplicate", "misplace", "unexpected"])
def test_cluster_relay_requires_independent_proofs(tmp_path, key, fault):
    matrix = local.FOCUSED[local.CLUSTER_RELAY_FOCUS]
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(matrix))
    properties = suite.find("testcase/properties")
    proof = properties.find(f"property[@name='{key}']")
    if fault == "omit":
        properties.remove(proof)
    elif fault == "duplicate":
        properties.append(proof)
    elif fault == "misplace":
        ET.SubElement(suite, "properties").append(proof)
    else:
        proof.set("value", "timeout")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="relay"):
        local.verify_results(path, matrix)


def _fixture_pytest(*selectors, directory=None):
    # Catch missing or renamed evidence before starting any voter. The
    # recovery CI environment does not install the E2E xdist scheduler.
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "--color=no",
            "-o",
            "addopts=",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:e2e_scheduler",
            *selectors,
        ],
        cwd=directory or local.E2E,
        env={**os.environ, "PYTEST_ADDOPTS": "", "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"},
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0, result.stdout
    return result.stdout


def collected_ids(*selectors, directory=None):
    output = _fixture_pytest("--collect-only", *selectors, directory=directory)
    return sorted(line for line in output.splitlines() if ".py::" in line)


def collected_cases(module, *selectors):
    return [
        case
        for case in collected_ids(module, *selectors)
        if case.startswith(module + "::")
    ]


def test_native_linux_plan_includes_local_storage_without_mount_tools(
    tmp_path, monkeypatch
):
    # Use the base job's marker and real shard planner. An empty PATH keeps
    # collection independent of a container engine, cluster CLI or disk tools.
    ci = local.ROOT / "scripts/ci"
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join((str(ci), str(local.E2E))))
    monkeypatch.delenv("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES", raising=False)
    monkeypatch.delenv("ANTFLY_E2E_SHARD_PLAN", raising=False)
    monkeypatch.setenv("ANTFLY_E2E_DURATION_FILE", str(tmp_path / "history.json"))
    marker = subprocess.check_output(
        [sys.executable, ci / "zig_e2e_shard.py", "base-marker"], text=True
    ).strip()
    plan = tmp_path / "plan.json"
    module = "test_local_storage_recovery.py"
    observed = collected_cases(
        module,
        "-m",
        marker,
        "-p",
        "zig_e2e_shard",
        "--antfly-ci-plan-output",
        str(plan),
    )
    filesystem = local.expected_cases(local.FOCUSED[local.LOCAL_STORAGE_FOCUS])
    mounted = local.expected_cases(local.FOCUSED[local.LOCAL_VOLUME_FOCUS])
    assert len(filesystem) == 3 and len(mounted) == 1
    assert set(observed) == filesystem | mounted
    assert set(observed) & local.VOLUME_ONLY_CASES == mounted
    assignments = json.loads(plan.read_text())["assignments"]
    assert sorted(assignments) == observed
    assert all(shard.startswith("ordinary-") for shard in assignments.values())

    # The same plan is used on hosts without any mount privileges. Even
    # looking for the CLI must come after the explicit physical-disk opt-in.
    (replacement,) = mounted
    monkeypatch.setenv("ANTFLY_BIN", str(tmp_path / "missing"))
    output = _fixture_pytest("-rs", replacement)
    assert "1 skipped" in output and "ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1" in output


def test_server_and_focused_selectors_match_pytest_collection(monkeypatch):
    # Collect the union once. Shared test functions may be selected in full
    # by one scope and by individual parameter ID in another.
    monkeypatch.delenv("ANTFLY_QUALIFY_MIXED_FORWARDING", raising=False)
    matrices = {"server": local.SERVER}
    for focus, matrix in local.FOCUSED.items():
        # The SDK suites collect in another project. The backend-filtered
        # selectors have independent whole-module checks below.
        if focus not in local.DERIVED_BACKENDS and focus not in local.EMBEDDED_SUITES:
            matrices[focus] = matrix
    selectors = {
        scope: {
            f"{module}.py::{test}" for module, tests in matrix.items() for test in tests
        }
        for scope, matrix in matrices.items()
    }
    cases = collected_ids("--rootdir=.", *sorted(set.union(*selectors.values())))
    for scope, selected in selectors.items():
        observed = [
            case
            for case in cases
            if case in selected or case.partition("[")[0] in selected
        ]
        assert observed == sorted(local.expected_cases(matrices[scope])), scope


def test_owner_inventory_matches_pytest_collection():
    module = "test_sql_boot_enrollment.py"
    cases = collected_ids(
        module,
        "test_sql_restore_successor.py",
        "-k",
        "test_encrypted_private_fk_owner_loss or "
        "test_sql_boot_pin_survives_metadata_failover_and_owner_restart or "
        "test_encrypted_fk_distinct_owners or "
        "test_enrolled_owner_becomes_encrypted_replacement_voter or "
        "test_unlogged_restore_",
    )
    # The plaintext controls and Debug-only fault injection point cannot
    # qualify an encrypted packaged deployment.
    excluded = {
        f"{module}::{test}[{variant}{backend}]"
        for backend in ("raft", "quepaxa")
        for test, variant in (
            ("test_sql_boot_pin_survives_metadata_failover_and_owner_restart", ""),
            ("test_encrypted_private_fk_owner_loss", "before-stamp-"),
        )
    }
    assert excluded <= set(cases)
    packaged = [case for case in cases if case not in excluded]
    assert len(packaged) == 33
    assert packaged == sorted(local.expected_cases(local.FOCUSED[local.OWNER_FOCUS]))


QUEPAXA_COLD_OWNER_CASES = (
    "test_backup_restore.py::test_encrypted_quepaxa_restore_reopens_after_index_change",
    *(
        "test_relational_integrity_recovery.py::"
        f"test_encrypted_row_policy_streams_across_shard_rosters[{mode}-quepaxa]"
        for mode in ("document", "relational")
    ),
)


def test_replica_inventory_matches_pytest_collection():
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    selectors = [
        f"{module}.py::{test}" for module, tests in matrix.items() for test in tests
    ]
    cases = collected_ids(*selectors)
    assert len(cases) == 86
    assert cases == sorted(local.expected_cases(matrix))
    assert set(QUEPAXA_COLD_OWNER_CASES) <= local.VOLUME_ONLY_CASES
    backup = "test_backup_restore.py::"
    assert {
        *QUEPAXA_COLD_OWNER_CASES,
        backup + "test_raft_encrypted_directory_checkpoint_with_clear_wal",
        backup + "test_raft_encrypted_frozen_generation",
        backup + "test_raft_encrypted_frozen_checkpoint_catches_up_offline_voter",
        backup + "test_raft_encrypted_frozen_checkpoint_installs_on_replacement",
        backup + "test_quepaxa_encrypted_frozen_replacement[full-history]",
        backup + "test_quepaxa_encrypted_frozen_replacement[checkpoint]",
        backup + "test_quepaxa_compacted_consensus_key_retirement[local]",
        backup + "test_quepaxa_compacted_consensus_key_retirement[installed]",
        local.COMPACTED_CATALOG_CASE,
    } <= set(cases)
    assert {
        backup + f"test_encrypted_replica_handoff[{kind}-{backend}]"
        for kind in ("document", "relational")
        for backend in ("raft", "quepaxa")
    } <= set(cases)
    for backend in ("raft", "quepaxa"):
        assert (
            "test_index_source_proof.py::"
            f"test_encrypted_index_source_reproof_after_restart[{backend}-index_source]"
        ) in cases
        assert (
            "test_relational_integrity_recovery.py::"
            f"test_encrypted_unique_index_reads_cold_owners_from_metadata[{backend}]"
        ) in cases
        assert (
            "test_distributed_artifact_replay.py::"
            f"test_distributed_maintenance_jobs_reject_recreated_table_after_issuer_restart[{backend}]"
        ) in cases
    assert local.RESTORE_DRAIN_CASE in cases


@pytest.mark.parametrize("name", QUEPAXA_COLD_OWNER_CASES)
def test_quepaxa_cold_owners_require_a_mount_without_a_remount(tmp_path, name):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    suite = results(path, [name], volume=True)
    props, marker = volume_evidence(suite[0])
    assert marker.get("name") == "encrypted_checkpoint_volume"
    assert local.verify_results(path, matrix, selection=[name]) == ([name], {})
    for substitute in (local.ARCHIVE_MARKER, None):
        if substitute:
            marker.set("name", substitute)
        else:
            props.remove(marker)
        ET.ElementTree(suite).write(path)
        with pytest.raises(ValueError, match="encrypted volume evidence"):
            local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize("focus,backend", local.DERIVED_BACKENDS.items())
def test_derived_inventory_matches_pytest_collection(focus, backend):
    cases = []
    for module in ("test_context_sources_auth", "test_query_builder_revocation"):
        cases.extend(collected_cases(f"{module}.py", "-k", backend))
    assert sorted(cases) == sorted(local.expected_cases(local.FOCUSED[focus]))


@pytest.mark.parametrize("focus,backend", local.DERIVED_BACKENDS.items())
def test_derived_inventory_requires_query_builder_revocation(tmp_path, focus, backend):
    matrix = local.FOCUSED[focus]
    names = local.expected_cases(matrix)
    names.remove(
        "test_query_builder_revocation.py::"
        f"test_query_builder_revocation_across_tool_turns[{backend}]"
    )
    path = tmp_path / "report.xml"
    results(path, names, volume=focus == local.DERIVED_FOCUS)
    with pytest.raises(ValueError, match="missing required tests: .*query_builder"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "module",
    [
        "test_encrypted_mixed_split",
        "test_encrypted_mixed_merge",
        "test_encrypted_mixed_rejoin",
        "test_encrypted_merge_access",
        "test_encrypted_split_access",
    ],
)
def test_mixed_inventory_matches_pytest_collection(module):
    cases = [
        case
        for case in collected_cases(f"{module}.py")
        if case.split("::", 1)[1].startswith("test_encrypted_")
    ]
    if module == "test_encrypted_mixed_merge":
        # These two cases require -Dstatement-test-faults=true. The
        # statement ladder owns them and the shipped binary excludes it.
        fault_only = {
            f"{module}.py::test_encrypted_mixed_merge_retries_after_generated_page_refusal[{variant}-statement_merge]"
            for variant in ("raft", "quepaxa-atomic")
        }
        assert fault_only <= set(cases)
        cases = [item for item in cases if item not in fault_only]
    matrix = {module: local.FOCUSED[local.REPLICA_FOCUS][module]}
    assert cases == sorted(local.expected_cases(matrix))
    assert set(cases) == {
        name for name in local.MIXED_INDEX_CASES if name.startswith(f"{module}.py::")
    }


def test_quepaxa_restore_inventory_matches_pytest_collection():
    cases = collected_cases(
        "test_backup_restore.py",
        "-k",
        "test_encrypted_quepaxa_restore_rejects_superseded_worker or "
        "test_encrypted_quepaxa_restore_resumes_after_same_generation_quorum_loss or "
        "test_encrypted_quepaxa_restore_verifies_each_shard_roster or "
        "test_encrypted_five_voter_cluster_restore_reopens_every_replica",
    )
    matrix = local.FOCUSED[local.RESTORE_FOCUS]
    assert cases == sorted(local.expected_cases(matrix)) == sorted(local.RESTORE_CASES)
    assert len(cases) == 4


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "misplaced",
        "same_worker",
        "stale_generation",
        "stale_attempt",
        "foreign_worker",
        "regressed_terminal",
        "quorum_only",
        "boolean_id",
        "missing_directory",
        "changed_roster",
        "missing_voter",
        "changed_rows",
        "empty_rows",
        "collapsed_spread",
        "moved_evidence",
    ],
)
def test_quepaxa_restore_requires_current_worker_and_cold_roster(tmp_path, change):
    matrix = local.FOCUSED[local.RESTORE_FOCUS]
    path = tmp_path / "report.xml"
    name = next(
        n
        for n in local.RESTORE_CASES
        if ("shard_roster" if change == "collapsed_spread" else "superseded") in n
    )
    suite = results(path, [name])
    case = suite.find("testcase")
    props = case.find("properties")
    prop = props.find("property")
    data = json.loads(prop.get("value"))
    if change == "missing":
        props.remove(prop)
    elif change == "duplicate":
        props.append(prop)
    elif change == "misplaced":
        suite.append(prop)
    elif change == "collapsed_spread":
        data["placements"] = data["cold"] = [
            [group, node] for group in (12, 24, 99) for node in (4, 5, 6)
        ]
    elif change == "moved_evidence":
        data = restore_evidence("five_voter")
    elif change == "same_worker":
        data["assignments"][1][0] = 3
    elif change == "stale_generation":
        data["assignments"][1][1] = 18
    elif change == "stale_attempt":
        data["assignments"][1][2] = 7
    elif change == "foreign_worker":
        data["assignments"][1][0] = 4
    elif change == "regressed_terminal":
        data["terminal_attempt"] = 7
    elif change == "quorum_only":
        data["assignments"].pop()
    elif change == "boolean_id":
        data["assignments"][1][0] = True
    elif change == "missing_directory":
        data["verified_directories"] -= 1
    elif change == "changed_roster":
        data["cold"][0][1] = 6
    elif change == "missing_voter":
        data["cold"][0] = data["placements"][0] = data["cold"][1]
    elif change == "changed_rows":
        data["rows"][1] = "c" * 64
    elif change == "empty_rows":
        data["rows"] = ["0" * 64] * 2
    else:
        raise AssertionError(change)
    prop.set("value", json.dumps(data))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="QuePaxa restore"):
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize(
    "change",
    [
        None,
        "missing_restore",
        "missing",
        "duplicate",
        "misplaced",
        "different_attempt",
        "skipped_drain",
        "unscanned_successor",
        "stale_placement",
        "foreign_group",
        "lost_voter",
        "reused_voter",
        "wrong_quorum",
        "cold_count",
        "cold_rows",
        "unchanged_rows",
        "empty_digest",
        "live_replay",
        "cold_replay",
        "conflict",
        "missing_write",
        "write_quorum",
        "write_rows",
        "extra",
    ],
)
def test_quepaxa_restore_requires_disjoint_cold_successors(tmp_path, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    name = local.RESTORE_DRAIN_CASE
    suite = results(path, [name], volume=True)
    props = suite.find("./testcase/properties")
    source = props.find("property[@name='quepaxa_restore']")
    prop = props.find("property[@name='quepaxa_restore_successors']")
    restore = json.loads(source.get("value"))
    row = json.loads(prop.get("value"))
    if change is None:
        passed, result = local.verify_results(path, matrix, selection=[name])
        assert passed == [name]
        assert result["quepaxa_restore"] == {name: dict(restore, successors=row)}
        return
    if change == "missing_restore":
        props.remove(source)
    elif change == "missing":
        props.remove(prop)
    elif change == "duplicate":
        props.append(prop)
    elif change == "misplaced":
        suite.append(prop)
    elif change == "different_attempt":
        source.set("value", json.dumps(dict(restore, terminal_attempt=10)))
    elif change == "skipped_drain":
        row["placements"].pop(1)
    elif change == "unscanned_successor":
        row["stopped"].remove(7)
    elif change == "stale_placement":
        row["placements"][-1][0][1] = 4
    elif change == "foreign_group":
        row["placements"][0][0][0] = 9
    elif change == "lost_voter":
        row["live"]["voters"].pop()
    elif change == "reused_voter":
        row["cold"]["voters"] = [8, 8]
    elif change == "wrong_quorum":
        row["cold"]["voters"] = [7, 9]
    elif change == "cold_count":
        row["cold"]["row_count"] = 4.0
    elif change == "cold_rows":
        row["cold"]["rows_sha256"] = "e" * 64
    elif change == "unchanged_rows":
        row["live"]["rows_sha256"] = row["cold"]["rows_sha256"] = restore["rows"][0]
    elif change == "empty_digest":
        row["receipt_sha256"] = row["live"]["replay_sha256"] = row["cold"][
            "replay_sha256"
        ] = "0" * 64
    elif change == "live_replay":
        row["live"]["replay_status"] = 202
    elif change == "cold_replay":
        row["cold"]["replay_sha256"] = "e" * 64
    elif change == "conflict":
        row["conflict_status"] = 201
    elif change == "missing_write":
        del row["post_write"]
    elif change == "write_quorum":
        row["post_write"]["voters"] = [6, 9]
    elif change == "write_rows":
        row["post_write"]["rows_sha256"] = row["cold"]["rows_sha256"]
    else:
        assert change == "extra"
        row["unexpected"] = True
    prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="QuePaxa restore"):
        local.verify_results(path, matrix, selection=[name])


def test_secondary_inventory_matches_pytest_collection():
    matrix = local.FOCUSED[local.SECONDARY_FOCUS]
    cases = collected_cases(
        "test_backup_restore.py", "-k", " or ".join(matrix["test_backup_restore"])
    )
    assert (
        cases == sorted(local.expected_cases(matrix)) == sorted(local.SECONDARY_CASES)
    )
    assert not set(cases).intersection(
        local.expected_cases(local.FOCUSED[local.REPLICA_FOCUS])
    )
    assert set(cases) <= local.VOLUME_ONLY_CASES


def test_shared_checkpoint_inventory_is_the_only_dual_volume_mode():
    shared = {
        (mounted, ordinary)
        for mounted in local.VOLUME_FOCUSES
        for ordinary, matrix in local.FOCUSED.items()
        if ordinary not in local.VOLUME_FOCUSES and matrix == local.FOCUSED[mounted]
    }
    assert shared == {("managed-encrypted-checkpoints", "managed-checkpoints")}
    assert not local.VOLUME_ONLY_CASES.intersection(local.expected_cases(local.SERVER))


@pytest.mark.parametrize(
    "focus",
    [
        local.SECONDARY_FOCUS,
        local.REPLICA_FOCUS,
        local.VOTER_GRANT_FOCUS,
        local.EMBEDDED_CAPACITY_FOCUS,
    ],
)
def test_partial_inventory_inherits_owner_volume_evidence(tmp_path, focus):
    case = min(local.expected_cases(local.FOCUSED[focus]) & local.VOLUME_ONLY_CASES)
    module, node = case.split(".py::")
    matrix = {module: {node: (None,)}}
    path = tmp_path / "results.xml"
    results(path, [case])
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "focus,marker",
    [
        (local.QUEPAXA_DERIVED_FOCUS, "quepaxa_derived_storage"),
        (local.RAFT_DERIVED_FOCUS, "raft_derived_storage"),
        (local.DATA_ACCOUNT_FOCUS, "cold_data_account"),
        (local.PEER_DISK_FOCUS, "peer_recovery"),
        (local.STANDBY_TLS_FOCUS, "standby_tls_step"),
        (local.CHILD_PROOF_FOCUS, "initial_child_proof"),
        (local.MANAGED_SQL_FOCUS, "managed_sql_grant"),
        (local.RANKED_FOCUS, "ranked_revocation"),
        (local.REMOTE_DOCUMENT_FOCUS, "remote_document_grant.get_present"),
        (local.VOTER_GRANT_FOCUS, "voter_read_grants"),
    ],
)
def test_partial_inventory_requires_the_same_case_receipts(tmp_path, focus, marker):
    name = min(local.expected_cases(local.FOCUSED[focus]))
    module, node = name.split(".py::")
    matrix = {module: {node: (None,)}}
    mounted = focus in local.VOLUME_FOCUSES
    path = tmp_path / "results.xml"
    suite = results(path, [name], volume=mounted)
    selected = local.verify_results(path, local.FOCUSED[focus], selection=[name])
    assert local.verify_results(path, matrix, require_volume=mounted) == selected
    if marker.endswith("_derived_storage"):
        assert selected[1]["derived_storage"] == {
            name: {marker: "authenticated-and-scanned"}
        }
    receipt = suite.find(f"./testcase/properties/property[@name='{marker}']")
    assert receipt is not None
    for props in suite[0].findall("properties"):
        if receipt in props:
            props.remove(receipt)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError):
        local.verify_results(path, matrix, require_volume=mounted)


@pytest.mark.parametrize(
    "original,changed",
    [
        ("trusted:10", "trusted:0"),
        ("trusted:10", "trusted:18446744073709551616"),
        ("overlap_original:13", "rollover:14"),
        ("rollover:14", "rollover:13"),
        ("retired_issuer:TlsCertificateNotVerified", "retired_issuer:TlsAlert"),
        ("replacement_classical_group:TlsAlert", "replacement_classical_group:15"),
        ("replacement:16", "replacement:16.0"),
        ("old_primary:fenced", "old_primary:unavailable"),
        ("promotion:17", "promotion:16"),
        ("reopened:17", "reopened:18"),
    ],
)
def test_standby_tls_rejects_wrong_cut_or_control(tmp_path, original, changed):
    path = tmp_path / "result.xml"
    matrix = local.STANDBY_TLS_CASES
    strict = next(
        n for n in local.expected_cases(matrix) if n.endswith("[hybrid-mldsa87]")
    )
    suite = results(path, [strict])
    _, evidence = local.verify_results(path, matrix, selection=[strict])
    trace = evidence["standby_tls"][strict]
    assert trace["reopened"] == trace["promotion"] == trace["replacement"] + 1
    receipt = suite.find(f"./testcase/properties/property[@value='{original}']")
    receipt.set("value", changed)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="standby TLS"):
        local.verify_results(path, matrix, selection=[strict])


def test_standby_tls_keeps_profiles_distinct_in_full_inventory(tmp_path):
    path = tmp_path / "result.xml"
    matrix = local.STANDBY_TLS_CASES
    names = sorted(local.expected_cases(matrix))
    suite = results(path, names)
    assert set(names) <= local.expected_cases(local.SERVER)
    local.verify_results(path, matrix)
    first, second = suite.findall("testcase")
    first_name = first.get("name")
    first.set("name", second.get("name"))
    second.set("name", first_name)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="standby TLS"):
        local.verify_results(path, matrix)


def test_peer_matrices_require_both_strict_data_raft_trust_domains():
    for focus in (local.PEER_FOCUS, local.PEER_DISK_FOCUS):
        assert {
            case
            for case in local.expected_cases(local.FOCUSED[focus])
            if "::test_data_raft_requires_post_quantum_tls[" in case
        } == {
            f"test_post_quantum_ingress.py::test_data_raft_requires_post_quantum_tls[{issuer}]"
            for issuer in ("isolated-data-issuer", "full-cluster")
        }


@pytest.mark.parametrize(
    "marker", ["raft_derived_storage", "encrypted_checkpoint_volume"]
)
def test_storage_evidence_cannot_change_mode(tmp_path, marker):
    matrix = local.FOCUSED[local.PEER_FOCUS]
    selection = sorted(local.expected_cases(matrix))[:1]
    path = tmp_path / "results.xml"
    suite = results(path, selection)
    local.verify_results(path, matrix, selection=selection)
    props = ET.SubElement(suite[0], "properties")
    ET.SubElement(props, "property", name=marker, value="unverified")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="misplaced"):
        local.verify_results(path, matrix, selection=selection)


@pytest.mark.parametrize(
    "change",
    (
        "absent",
        "duplicate",
        "moved",
        "suite",
        "wrong backend",
        "wrong roster",
        "wrong policy",
    ),
)
def test_secondary_case_requires_exact_owner_and_protection(tmp_path, change):
    matrix = local.FOCUSED[local.SECONDARY_FOCUS]
    prefix = "test_backup_restore.py::test_encrypted_"
    cases = [
        prefix + "volume_raft_relational_index_cold_majorities[volume-merge]",
        prefix + "quepaxa_relational_merge_recovers_index[quepaxa-five]",
    ]
    path = tmp_path / "results.xml"
    suite = results(path, cases, volume=True)
    selector = "./properties/property[@name='secondary_index_recovery']"
    prop = suite[0].find(selector)
    assert prop.get("value") == "raft:3:volume"
    assert suite[1].find(selector).get("value") == "quepaxa:5:replica"
    if change == "absent":
        suite[0].find("properties").remove(prop)
    elif change in ("duplicate", "suite"):
        target = (
            suite[0].find("properties")
            if change == "duplicate"
            else ET.SubElement(suite, "properties")
        )
        ET.SubElement(target, "property", prop.attrib)
    elif change == "moved":
        prop.set("value", suite[1].find(selector).get("value"))
        suite[1].find(selector).set("value", "raft:3:volume")
    else:
        prop.set(
            "value",
            {
                "wrong backend": "quepaxa:3:volume",
                "wrong roster": "raft:5:volume",
                "wrong policy": "raft:3:transfer",
            }[change],
        )
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="secondary index evidence"):
        local.verify_results(path, matrix, selection=cases)


def test_loopback_storage_and_kms_match_focused_and_combined_inventories():
    modules = ("test_local_s3_transport", "test_local_gcs_transport", "test_lake_sql")
    cases = {
        case
        for case in collected_ids(*(f"{module}.py" for module in modules))
        if case.startswith(
            ("test_local_s3_transport.py::", "test_local_gcs_transport.py::")
        )
        or case.startswith("test_lake_sql.py::test_lake_")
        and "kms" in case
    }
    expected = set().union(
        *(
            local.expected_cases(local.FOCUSED[focus])
            for focus in (local.S3_FOCUS, local.GCS_FOCUS, local.LAKE_KMS_FOCUS)
        )
    )
    assert cases == expected
    assert expected <= local.expected_cases(local.SERVER)


def test_checkpoint_replacement_inventory_matches_pytest_collection():
    module = "test_managed_checkpoint_replacement"
    cases = [
        case
        for case in collected_cases(f"{module}.py")
        if case.split("::", 1)[1].startswith("test_managed_checkpoint_")
    ]
    assert cases
    for focus in ("managed-checkpoints", "managed-encrypted-checkpoints"):
        matrix = {module: local.FOCUSED[focus][module]}
        assert cases == sorted(local.expected_cases(matrix))


def test_child_proof_inventory_matches_both_fixed_hosts():
    matrix = local.FOCUSED[local.CHILD_PROOF_FOCUS]
    cases = collected_cases("test_managed_enrollment.py", "-k", local.CHILD_PROOF_TEST)
    expected = {
        f"test_managed_enrollment.py::{local.CHILD_PROOF_TEST}[{host}]": host
        for host in ("raft", "quepaxa")
    }
    assert sorted(expected) == cases == sorted(local.expected_cases(matrix))
    assert expected == local.CHILD_PROOF_CASES
    assert expected.keys() <= local.VOLUME_ONLY_CASES


@pytest.mark.parametrize(
    "change",
    [
        "catalog",
        "data",
        "cluster",
        "same child",
        "missing child",
        "invalid child",
        "duplicate",
        "missing",
        "duplicate field",
    ],
)
def test_child_proof_requires_distinct_clusters_and_tables(tmp_path, change):
    path = tmp_path / "result.xml"
    matrix = local.FOCUSED[local.CHILD_PROOF_FOCUS]
    names = sorted(local.expected_cases(matrix))
    suite = results(path, names, volume=True)
    local.verify_results(path, matrix)
    receipt = suite[0].find("./properties/property[@name='initial_child_proof']")
    row = json.loads(receipt.get("value"))
    if change == "catalog":
        row["catalog_backend"] = "raft"
    elif change == "data":
        row["data_backend"] = "raft"
    elif change == "cluster":
        row["incarnation_sha256"] = child_proof_evidence("raft")["incarnation_sha256"]
    elif change == "same child":
        row["child_table_ids"] = [1, 1]
    elif change == "missing child":
        row["child_table_ids"].pop()
    elif change == "invalid child":
        row["child_table_ids"][0] = True
    elif change == "duplicate":
        ET.SubElement(suite[0].find("properties"), "property", receipt.attrib)
    elif change == "missing":
        for props in suite[0].findall("properties"):
            if receipt in props:
                props.remove(receipt)
    receipt.set("value", json.dumps(row))
    if change == "duplicate field":
        receipt.set("value", '{"catalog_backend": "raft",' + json.dumps(row)[1:])
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="initial child proof"):
        local.verify_results(path, matrix)


def test_managed_sql_inventory_matches_pytest_collection():
    cases = collected_cases(
        "test_managed_enrollment.py",
        "-k",
        "test_clustered_relational_column_replacement or test_clustered_managed_relational_range_reads",
    )
    matrix = local.FOCUSED[local.MANAGED_SQL_FOCUS]
    assert cases == sorted(local.expected_cases(matrix)) == sorted(MANAGED_SQL_GRANTS)


def test_statement_page_inventory_matches_both_consensus_owners():
    module = f"{local.PAGE_TEST}.py"
    cases = set(collected_ids(f"{module}::{local.PAGE_TEST}"))
    matrix = local.FOCUSED[local.PAGE_FOCUS]
    assert cases == local.expected_cases(matrix) == local.PAGE_CASES.keys()
    assert set(local.PAGE_CASES.values()) == {"raft", "quepaxa"}
    evidence = (
        local.E2E.parents[1] / "pkg/antfly/src/metadata/storage/statement_evidence.zig"
    )
    assert f"pub const per_page = {local.PAGE_WIDTH};" in evidence.read_text()
    assert f"PAGE_SIZE = {local.PAGE_WIDTH}\n" in (local.E2E / module).read_text()


@pytest.mark.parametrize("case", local.PAGE_CASES)
@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "backend",
        "table",
        "instant",
        "roster",
        "ordinal",
        "store",
        "voter",
        "extra",
        "short",
        "inline",
    ],
)
def test_statement_page_evidence_binds_published_roster(tmp_path, case, change):
    matrix = local.FOCUSED[local.PAGE_FOCUS]
    path = tmp_path / "pages.xml"
    results(path, [case])
    tree = ET.parse(path)
    props = tree.find(".//testcase/properties")
    fact = props.find("property[@name='statement_pages']")
    row = json.loads(fact.get("value"))
    if change == "missing":
        props.remove(fact)
    elif change == "duplicate":
        props.append(fact)
    elif change == "backend":
        row["backend"] = "raft" if row["backend"] == "quepaxa" else "quepaxa"
    elif change == "table":
        row["table"] = True
    elif change == "instant":
        row["instant"] = 1 << 128
    elif change == "roster":
        row["groups"][0] = row["groups"][1]
    elif change == "ordinal":
        row["boundary"][0][1] = row["groups"][0]
    elif change == "store":
        row["boundary"][0][2] = row["boundary"][2][2]
    elif change == "voter":
        row["boundary"][0][0] = 6
    elif change == "extra":
        row["unknown"] = 0
    elif change == "short":
        row["boundary"].pop()
    else:
        row["groups"].pop(0)
    fact.set("value", json.dumps(row))
    tree.write(path)
    with pytest.raises(ValueError, match="statement page"):
        local.verify_results(path, matrix, selection=[case])


def test_statement_inventory_matches_pytest_collection():
    expected = local.expected_cases(local.FOCUSED[local.STATEMENT_FOCUS])
    observed = collected_cases("test_replication_conformance.py")
    cases = {name for name in observed if "::test_encrypted_" in name}
    assert cases == expected == local.STATEMENT_CASES.keys()
    assert cases <= local.VOLUME_ONLY_CASES


@pytest.mark.parametrize(
    ("test", "previous"),
    [
        (local.STATEMENT_TEST, "raft:checkpoint-install-directory-rewrap"),
        (local.STATEMENT_TEST, "quepaxa:compaction-transfer-rotation"),
        (local.STATEMENT_TEST, "hot_standby:seed-metadata-rewrap-promotion"),
        (local.PENDING_TEST, "hot_standby:original-electorate-retry-promotion"),
    ],
)
@pytest.mark.parametrize(
    "change", ["missing", "duplicate", "foreign", "unmounted", "previous"]
)
def test_statement_evidence_is_bound_to_the_mounted_backend(
    tmp_path, change, test, previous
):
    matrix = local.FOCUSED[local.STATEMENT_FOCUS]
    case = f"test_replication_conformance.py::{test}[{previous.partition(':')[0]}]"
    path = tmp_path / "result.xml"
    results(path, [case], volume=change != "unmounted")
    tree = ET.parse(path)
    props = tree.find(".//testcase/properties")
    fact = props.find("property[@name='statement_recovery']")
    if change == "previous":
        fact.set("value", previous)
    elif change == "missing":
        props.remove(fact)
    elif change == "duplicate":
        props.append(fact)
    elif change == "foreign":
        fact.set(
            "value",
            next(v for v in local.STATEMENT_CASES.values() if v != fact.get("value")),
        )
    tree.write(path)
    with pytest.raises(ValueError, match="statement recovery|volume evidence"):
        local.verify_results(path, matrix, selection=[case])


@pytest.mark.parametrize("case", sorted(local.VOTER_GRANT_CASES))
@pytest.mark.parametrize(
    "change",
    [
        "backend",
        "gateway",
        "departing",
        "incoming",
        "survivors",
        "document",
        "relational",
        "swap-modes",
        "mode-backend",
        "table",
        "storage_mode",
        "group",
        "duplicate-group",
        "held",
        "rejoin",
        "control",
        "before",
        "after",
        "zero-pin",
        "empty-bytes",
        "empty-rows",
        "same-view",
        "alias",
        "duplicate",
        "extra",
    ],
)
def test_voter_grants_require_distinct_images_and_successful_control(
    tmp_path, case, change
):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.VOTER_GRANT_FOCUS]
    suite = results(path, [case], volume=True)
    prop = suite.find(".//property[@name='voter_read_grants']")
    row = json.loads(prop.get("value"))
    doc, sql = (row["modes"][mode] for mode in ("document", "relational"))
    if change == "backend":
        row["backend"] = "quepaxa" if row["backend"] == "raft" else "raft"
    elif change in ("gateway", "departing", "incoming"):
        row[change] = float(row[change])
    elif change == "survivors":
        row["survivors"] = [4, 5, 6]
    elif change in ("document", "relational"):
        del row["modes"][change]
    elif change == "swap-modes":
        row["modes"]["document"], row["modes"]["relational"] = sql, doc
    elif change == "mode-backend":
        doc["backend"] = "quepaxa" if row["backend"] == "raft" else "raft"
    elif change in ("table", "storage_mode"):
        sql[change] = doc[change]
    elif change == "group":
        doc["group"] = True
    elif change == "duplicate-group":
        sql["group"] = doc["group"]
    elif change == "held":
        doc["held"] = "200:200:200:200"
    elif change == "rejoin":
        sql["rejoin"] = "200:200:403:200:200:200:200"
    elif change == "control":
        sql["gateway"] = "403:403:200"
    elif change in ("before", "after"):
        doc[change + "_sha256"] = "a" * 63
    elif change == "zero-pin":
        doc["before_sha256"] = "0" * 64
    elif change == "empty-bytes":
        sql["before_sha256"] = hashlib.sha256(b"").hexdigest()
    elif change == "empty-rows":
        doc["after_sha256"] = canonical_json_sha256([])
    elif change == "same-view":
        sql["after_sha256"] = sql["before_sha256"]
    elif change == "alias":
        sql["after_sha256"] = doc["before_sha256"]
    elif change == "duplicate":
        suite.find(".//properties").append(prop)
    else:
        doc["unknown"] = True
    prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="voter read grant"):
        local.verify_results(path, matrix, selection=[case])


def test_voter_grants_reject_reused_images_across_backends(tmp_path):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.VOTER_GRANT_FOCUS]
    suite = results(path, sorted(local.VOTER_GRANT_CASES), volume=True)
    first, second = suite.findall(".//property[@name='voter_read_grants']")
    row = json.loads(second.get("value"))
    source = json.loads(first.get("value"))["modes"]
    for mode, receipt in row["modes"].items():
        for image in ("before_sha256", "after_sha256"):
            receipt[image] = source[mode][image]
    second.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="voter read grant"):
        local.verify_results(path, matrix)


def test_remote_document_inventory_matches_pytest_collection():
    cases = collected_cases("test_remote_document_revocation.py")
    assert cases == sorted(local.REMOTE_DOCUMENT_CASES | local.VOTER_GRANT_CASES)
    assert len(local.VOTER_GRANT_CASES) == 2


@pytest.mark.parametrize(
    "module", ("test_released_root_proofs", "test_released_enrollment_archive")
)
def test_released_proof_inventory_matches_pytest_collection(module):
    cases = collected_cases(f"{module}.py")
    matrix = {module: local.VERIFIER_ARCHIVE[module]}
    assert cases == sorted(local.expected_cases(matrix))


def _copy_proof_vectors(tmp_path, monkeypatch):
    relative = Path("zig/pkg/antfly/src/metadata/testdata/v0.3.12")
    target = tmp_path / relative
    shutil.copytree(local.ROOT / relative, target)
    monkeypatch.setattr(local, "ROOT", tmp_path)
    return target


@pytest.mark.parametrize(
    "change", ["valid", "missing", "different", "extra", "replaced"]
)
def test_verifier_archive_requires_frozen_public_vectors(
    tools, tmp_path, monkeypatch, change
):
    root = _copy_proof_vectors(tmp_path, monkeypatch)
    batch = root / "child-enrollment.batch"
    if change == "missing":
        batch.unlink()
    elif change == "different":
        batch.write_bytes((root / "fk-enrollment.batch").read_bytes())
    elif change == "extra":
        (root / "other.snapshot").write_bytes(b"extra")

    def run(command, **kwargs):
        assert change in ("valid", "replaced")
        if change == "replaced":
            copy = root / "copy"
            copy.write_bytes(batch.read_bytes())
            copy.replace(batch)
        path = next(s.split("=", 1)[1] for s in command if s.startswith("--junitxml="))
        results(Path(path), local.expected_cases(local.VERIFIER_ARCHIVE))

    monkeypatch.setattr(local.subprocess, "run", run)
    if change != "valid":
        with pytest.raises(ValueError, match="released proof"):
            local.qualify_focused(tools[0], local.VERIFIER_FOCUS)
        return
    report = local.qualify_focused(tools[0], local.VERIFIER_FOCUS)
    assert report["released_proofs"] == {
        "version": "0.3.12",
        "sha256": "750c742a14689f38b0c958cda44aa20a2a52e46ab06cc845edd9f2bea3f73764",
    }


def test_enrollment_runbook_matches_verifier_inputs():
    guide = (local.ROOT / "zig/ENCRYPTION.md").read_text()
    enrollment = guide.split("#### Offline enrollment recovery\n", 1)[1]
    section = enrollment.split("\n#### ", 1)[0]
    version = f"v{local.RELEASED_CLI_VERSION}"
    assert f"/metadata/testdata/{version}/README.md)" in section
    rows = re.findall(
        r"^\| *\[[^]]+\]\(e2e/antfly/(test_\w+)\.py\) *\| *(\S+) *\| *(\d+) *\|$",
        section,
        re.MULTILINE,
    )
    expected = []
    for module, tests in local.FOCUSED[local.VERIFIER_FOCUS].items():
        released = any(name.startswith("test_released_") for name in tests)
        cases = local.expected_cases({module: tests})
        expected.append((module, version if released else "Generated", str(len(cases))))
    assert sorted(rows) == sorted(expected)


def test_released_roll_inventory_matches_pytest_collection(monkeypatch):
    monkeypatch.delenv("ANTFLY_QUALIFY_MIXED_FORWARDING", raising=False)
    matrix = local.FOCUSED[local.ROLL_UPGRADE_FOCUS]
    selector = f"test_backup_restore.py::{local.RELEASE_ROLL_TEST}"
    cases = collected_ids(selector)
    assert len(cases) == 32
    assert cases == sorted(local.expected_cases(matrix))
    monkeypatch.setenv("ANTFLY_QUALIFY_MIXED_FORWARDING", "1")
    assert collected_ids(selector) == [name for name in cases if "[restarted-" in name]


@pytest.mark.parametrize(
    "fault,reason",
    [
        (None, None),
        ("changed", "Python source for _ffi.py"),
        ("preloaded", "preloaded embedded binding"),
        ("resolution", "pinned v0.3.12 Python binding"),
        ("different-library", "loaded a different embedded library"),
    ],
)
def test_released_embedded_fixture_writer_imports_only_pinned_sources(
    tmp_path, monkeypatch, fault, reason
):
    from unittest.mock import patch

    monkeypatch.syspath_prepend(str(local.EMBEDDED / "data"))
    import write_plaintext_v0312 as writer

    # An exported tree is sufficient. No release checkout, native loader or
    # archive regeneration is needed to exercise the provenance checks.
    source = tmp_path / "src"
    package = source / "antfly_embedded"
    package.mkdir(parents=True)
    library = tmp_path / "library"
    library.touch()
    loaded = (
        "__file__" if fault == "different-library" else "os.environ['ANTFLY_LIBRARY']"
    )
    files = {
        "__init__.py": b"from . import _ffi\ndef validate_abi(): pass\n",
        "_ffi.py": (
            "import os\nfrom types import SimpleNamespace\n"
            f"def get_lib(): return SimpleNamespace(_name={loaded})\n"
        ).encode(),
    }
    monkeypatch.setattr(
        writer,
        "BINDING_SHA256",
        {n: hashlib.sha256(b).hexdigest() for n, b in files.items()},
    )
    for name, data in files.items():
        (package / name).write_bytes(data)
    (package / "_ffi.so").write_bytes(b"local extension")
    if fault == "changed":
        (package / "_ffi.py").write_text("raise RuntimeError('unpinned import')")
    monkeypatch.setenv("ANTFLY_LIBRARY", "ambient")
    with patch.dict(sys.modules):
        for name in tuple(sys.modules):
            if name == "antfly_embedded" or name.startswith("antfly_embedded."):
                del sys.modules[name]
        if fault == "preloaded":
            sys.modules["antfly_embedded._ffi"] = object()
        if fault == "resolution":
            monkeypatch.setattr(writer.importlib.util, "find_spec", lambda _: None)
        if reason:
            with pytest.raises(ValueError, match=reason):
                writer.load_released_binding(source, library, tmp_path)
            return
        af = writer.load_released_binding(source, library, tmp_path)
        staged = tmp_path / "binding/antfly_embedded"
        assert Path(af.__file__) == staged / "__init__.py"
        assert Path(af._ffi.__file__) == staged / "_ffi.py"
        assert not (staged / "_ffi.so").exists()


def collected_embedded_ids(monkeypatch, *selectors):
    for key in (
        "ANTFLY_TEST_WHEEL_SITE",
        "ANTFLY_SDK_NATIVE_REPORT_DIR",
        "ANTFLY_SDK_PYTHON_SHARD",
    ):
        monkeypatch.delenv(key, raising=False)
    return collected_ids("--rootdir=.", *selectors, directory=local.EMBEDDED)


def test_sdk_kms_inventory_matches_pytest_collection(monkeypatch):
    # Collect the transport family independently of the runner's function
    # list so a new strict KMS operation or failure phase requires evidence.
    cases = collected_embedded_ids(
        monkeypatch,
        "test_kms_encryption.py",
        "-k",
        "strict_pq or test_sdk_default_kms_hybrid_transport "
        "or test_kms_requires_hybrid_before_sending_keys",
    )
    assert local.FOCUSED[local.EMBEDDED_KMS_FOCUS] is local.SDK_RECOVERY
    assert cases == sorted(local.expected_cases(local.SDK_RECOVERY))


def test_released_embedded_inventory_matches_pytest_collection(monkeypatch):
    fixture, sources, _ = local.embedded_storage_inputs(local.EMBEDDED_UPGRADE_FOCUS)
    assert fixture[1] == local.EMBEDDED_FIXTURE_SHA256
    assert "__init__.py" in sources
    cases = collected_embedded_ids(monkeypatch, "test_released_plaintext_upgrade.py")
    assert len(cases) == 28
    assert cases == sorted(
        local.expected_cases(local.FOCUSED[local.EMBEDDED_UPGRADE_FOCUS])
    )


def test_released_embedded_writer_inventory_matches_pytest_collection(monkeypatch):
    cases = collected_embedded_ids(monkeypatch, "test_directory_writer_upgrade.py")
    assert len(cases) == 3
    assert cases == sorted(
        local.expected_cases(local.FOCUSED[local.EMBEDDED_WRITER_FOCUS])
    )


def test_embedded_capacity_inventory_matches_pytest_collection(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(local.E2E))
    from encrypted_volumes import record_volume_evidence

    # When pytest collects the whole E2E directory, modules with these
    # basenames can already be in sys.modules before the SDK path is added.
    _, _, drivers = local.embedded_storage_inputs(local.EMBEDDED_CAPACITY_FOCUS)
    assert not {
        name
        for name in drivers
        if name.startswith("sdk/") and (local.E2E / Path(name).name).exists()
    }
    cases = collected_ids("--rootdir=.", "test_embedded_capacity.py")
    assert cases == [
        "test_embedded_capacity.py::test_embedded_capacity_recovers_without_resubmission"
    ]
    assert cases == sorted(local.expected_cases(local.FOCUSED["embedded-capacity"]))
    request = SimpleNamespace(node=SimpleNamespace(user_properties=[]))
    record_volume_evidence(request, maintenance_capacity=True)
    assert request.node.user_properties == [
        ("encrypted_maintenance_capacity", local.volume_profile())
    ]
    with pytest.raises(ValueError, match="ambiguous"):
        record_volume_evidence(
            request, maintenance_capacity=True, checkpoint_remount=True
        )


def test_released_restore_job_inventory_matches_pytest_collection():
    cases = collected_ids(
        "test_backup_restore.py::test_released_plaintext_raft_restore_job_survives_upgrade"
    )
    assert len(cases) == 2
    assert cases == sorted(
        local.expected_cases(local.FOCUSED[local.RESTORE_UPGRADE_FOCUS])
    )


def test_released_lite_inventory_matches_pytest_collection():
    cases = collected_ids(
        "test_encrypted_volume_recovery.py",
        "-k",
        "test_released_lite or test_pre_encryption_lite",
    )
    assert len(cases) == 2
    assert cases == sorted(
        local.expected_cases(local.FOCUSED[local.LITE_UPGRADE_FOCUS])
    )


def test_released_transfer_inventory_matches_pytest_collection():
    matrix = local.FOCUSED[local.TRANSFER_UPGRADE_FOCUS]
    cases = collected_ids(
        *(f"test_backup_restore.py::{name}" for name in matrix["test_backup_restore"])
    )
    assert len(cases) == 16
    assert cases == sorted(local.expected_cases(matrix))
    assert set(cases).isdisjoint(
        local.expected_cases(local.FOCUSED[local.INDEX_UPGRADE_FOCUS])
    )


def test_managed_checkpoint_inventory_pairs_both_catalogs():
    cases = local.expected_cases(local.MANAGED_CHECKPOINTS)
    enrollment = {
        case for case in cases if case.startswith("test_managed_enrollment.py::")
    }
    assert sorted(enrollment) == collected_cases(
        "test_managed_enrollment.py",
        "-k",
        "test_managed_enrollment_publishes_after_pgwire_client_disconnect and catchup",
    )
    raft = {
        case
        for case in enrollment
        if not case.endswith(("-quepaxa]", "-quepaxa-host]"))
    }
    assert {case.split("[", 1)[1].removesuffix("]") for case in raft} == {
        "document-strict-pq-compacted-catchup",
        "document-field-roles-strict-pq-catchup",
        "relational-strict-pq-compacted-catchup",
        "relational-aes-strict-pq-compacted-catchup",
    }
    assert enrollment - raft == {
        case.removesuffix("]") + suffix
        for case in raft
        for suffix in ("-quepaxa]", "-quepaxa-host]")
    }
    replacement = cases - enrollment
    raft = {case for case in replacement if case.endswith("[raft]")}
    assert len(raft) == 3
    assert replacement - raft == {
        case.removesuffix("[raft]") + "[quepaxa]" for case in raft
    }
    assert cases <= local.expected_cases(local.SERVER)


def test_combined_transport_inventory_matches_runbook():
    guide = (local.E2E / "README.md").read_text()
    section = guide.split("### Packaged transport and recovery qualification\n", 1)[1]
    rows = re.findall(
        r"^\| (CLI only|CLI and SDK) \| (\d+) \| (\d+) \| (\d+) \|$",
        section.split("\n### ", 1)[0],
        re.MULTILINE,
    )
    server = local.expected_cases(local.SERVER)
    expected = []
    for name, matrix in (
        ("CLI only", local.ARCHIVE),
        ("CLI and SDK", local.SDK_RECOVERY),
    ):
        embedded = local.expected_cases(matrix)
        assert server.isdisjoint(embedded)
        expected.append(
            (name, str(len(server)), str(len(embedded)), str(len(server | embedded)))
        )
    assert rows == expected


def test_exact_inventory(tmp_path):
    path = tmp_path / "report.xml"
    for matrix, size in (
        (local.SERVER, 92),
        (local.SIGNED_NATIVE, 6),
        (local.ARCHIVE, 1),
        (local.SDK_RECOVERY, 19),
    ):
        names = sorted(local.expected_cases(matrix))
        assert len(names) == size
        results(path, reversed(names))
        expected = TIMINGS if matrix in (local.SERVER, local.SIGNED_NATIVE) else {}
        cases, metrics = local.verify_results(path, matrix)
        if expected:
            assert metrics.pop("native_manifests") == {
                name: manifest_observations(name) for name in NATIVE_CASES
            }
        if matrix is local.SERVER:
            assert metrics.pop("standby_tls") == standby_tls_report()
            assert len(metrics.pop("relay_sessions")) == 15
            assert len(metrics.pop("issuer_tls")) == 18
            for provider in ("s3", "gcs"):
                assert metrics.pop(
                    f"loopback_{provider}_tls"
                ) == loopback_storage.verify(provider, storage_events(provider))
            assert metrics.pop("managed_checkpoint_replacement") == {
                catalog: replacement_evidence(catalog)
                for catalog in ("raft", "quepaxa")
            }
            assert metrics.pop("managed_checkpoint_supersession") == {
                catalog: supersession_evidence(catalog)
                for catalog in ("raft", "quepaxa")
            }
        assert (cases, metrics) == (names, expected)
    assert local.expected_cases(local.ARCHIVE) < local.expected_cases(
        local.SDK_RECOVERY
    )


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "misplaced",
        "nan",
        "inf",
        "-1",
        "0",
        "invalid",
        "inconsistent",
    ],
)
def test_reject_invalid_cutover_evidence(tmp_path, change):
    path = tmp_path / "report.xml"
    suite = results(path, sorted(local.expected_cases(local.SERVER)))
    case = next(
        item for item in suite if item.get("name") == local.CUTOVER_CASE.split("::")[1]
    )
    properties = case.find("properties")
    if change == "missing":
        properties.remove(properties[0])
    elif change == "duplicate":
        properties.append(properties[0])
    elif change == "misplaced":
        other = next(item for item in suite if item is not case)
        other.append(properties)
    elif change == "inconsistent":
        properties[2].set("value", "11")
    else:
        properties[0].set("value", change)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError):
        local.verify_results(path, local.SERVER)


def test_cutover_measurements_ignore_unrelated_properties(tmp_path):
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(local.SERVER))
    properties = next(
        item for item in suite if item.get("name") == local.CUTOVER_CASE.split("::")[1]
    ).find("properties")
    # Exercise the 1 ms rounding allowance on a complete inventory.
    properties[2].set("value", "10.876")
    ET.SubElement(properties, "property", name="debug", value="omit this")
    ET.ElementTree(suite).write(path)
    _, measurements = local.verify_results(path, local.SERVER)
    assert measurements.pop("standby_tls") == standby_tls_report()
    assert len(measurements.pop("relay_sessions")) == 15
    assert len(measurements.pop("issuer_tls")) == 18
    for provider in ("s3", "gcs"):
        assert measurements.pop(f"loopback_{provider}_tls") == loopback_storage.verify(
            provider, storage_events(provider)
        )
    assert measurements.pop("managed_checkpoint_replacement") == {
        catalog: replacement_evidence(catalog) for catalog in ("raft", "quepaxa")
    }
    assert measurements.pop("managed_checkpoint_supersession") == {
        catalog: supersession_evidence(catalog) for catalog in ("raft", "quepaxa")
    }
    assert measurements.pop("native_manifests") == {
        name: manifest_observations(name) for name in NATIVE_CASES
    }
    assert measurements == {**TIMINGS, "aes_restore_to_verified_read_seconds": 10.876}


@pytest.mark.parametrize("outcome", ["failure", "error", "skipped"])
def test_unsuccessful_case(tmp_path, outcome):
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(local.SERVER))
    ET.SubElement(suite[0], outcome)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="did not pass"):
        local.verify_results(path, local.SERVER)


@pytest.mark.parametrize("status", ["failures", "errors", "skipped"])
@pytest.mark.parametrize("wrapper", [True, False])
def test_suite_summary_cannot_contradict_case_outcomes(tmp_path, status, wrapper):
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(local.ARCHIVE))
    root = ET.Element("testsuites") if wrapper else suite
    if wrapper:
        root.append(suite)
    ET.SubElement(ET.SubElement(root, "properties"), "property", name="debug")
    root.set("tests", str(len(local.expected_cases(local.ARCHIVE))))
    root.set(status, "0")
    ET.ElementTree(root).write(path)
    local.verify_results(path, local.ARCHIVE)
    root.set(status, "1")
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="did not pass"):
        local.verify_results(path, local.ARCHIVE)
    root.set(status, "0")
    root.set("tests", "0")
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="suite count"):
        local.verify_results(path, local.ARCHIVE)


def test_case_summary_cannot_hide_misplaced_error(tmp_path):
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(local.ARCHIVE))
    ET.SubElement(suite, "error")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="did not pass"):
        local.verify_results(path, local.ARCHIVE)


@pytest.mark.parametrize("replacement", [None, "duplicate", "substitute"])
def test_missing_required_case(tmp_path, replacement):
    path = tmp_path / "report.xml"
    names = sorted(local.expected_cases(local.SERVER))
    names.pop()
    if replacement:
        names.append(names[0] if replacement == "duplicate" else "other.py::test_other")
    results(path, names)
    with pytest.raises(ValueError, match="missing|unexpected"):
        local.verify_results(path, local.SERVER)


@pytest.fixture
def tools(tmp_path, monkeypatch):
    (tmp_path / "antfly").write_bytes(b"candidate")
    for name in ("proxy", "utility"):
        (tmp_path / name).write_bytes(name.encode())
    released = tmp_path / "released"
    released.write_bytes(
        b"#!/bin/sh\n"
        b'[ "$#" = 1 ] && [ "$1" = --version ] || exit 1\n'
        b"echo 'antfly 0.3.12 (zig runtime)' >&2\n"
    )
    released.chmod(0o700)
    monkeypatch.setattr(local.shutil, "which", lambda name: str(tmp_path / "utility"))
    return (
        tmp_path / "antfly",
        released,
        tmp_path / "proxy",
        hashlib.sha256(released.read_bytes()).hexdigest(),
    )


@pytest.mark.parametrize(
    ("focus", "scenarios", "partial"),
    [
        ("local-storage-recovery", {"lite", "catalog", "data"}, False),
        ("local-storage-recovery", {"data"}, True),
        ("local-volume-replacement", {"volumes"}, False),
    ],
)
def test_local_storage_recovery_focus(tools, monkeypatch, focus, scenarios, partial):
    from recovery import local_cluster

    mounted = focus == local.LOCAL_VOLUME_FOCUS
    matrix = local.FOCUSED[focus]
    identifiers = {
        "test_local_storage_recovery.py::test_local_lite_recovery": "lite",
        "test_local_storage_recovery.py::test_local_catalog_rotation": "catalog",
        "test_local_storage_recovery.py::test_local_data_rotation": "data",
        "test_local_storage_recovery.py::test_local_volume_replacement": "volumes",
    }
    assert local.LOCAL_STORAGE_CASES == identifiers
    names = {name for name, case in identifiers.items() if case in scenarios}
    if not partial:
        assert local.expected_cases(matrix) == names
    assert names.intersection(local.VOLUME_ONLY_CASES) == (names if mounted else set())
    verified = []
    reconciled = []

    def run(command, *, cwd, env, **kwargs):
        assert cwd == local.E2E and env["ANTFLY_BIN"] == str(tools[0])
        assert env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == ("1" if mounted else None)
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        assert sorted(command[command.index(junit) + 1 :]) == sorted(names)
        results(Path(junit.split("=", 1)[1]), names, volume=mounted)

    def verify(case, receipt):
        assert receipt == {"scenario": case}
        verified.append(case)

    def reconcile(report, mapping, digest):
        assert mapping == identifiers
        assert report["started_at"] and report["finished_at"]
        receipts = {mapping[k]: v for k, v in report["local_storage_recovery"].items()}
        assert receipts == {case: {"scenario": case} for case in scenarios}
        assert sorted(verified) == sorted(scenarios)
        reconciled.append(digest)

    monkeypatch.setenv("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES", "1")
    monkeypatch.setattr(local.subprocess, "run", run)
    monkeypatch.setattr(local_cluster, "verify", verify)
    monkeypatch.setattr(local_cluster, "verify_run", reconcile)
    report = local.qualify_focused(
        tools[0], focus, selection=sorted(names) if partial else None
    )
    assert reconciled == [hashlib.sha256(b"candidate").hexdigest()]
    assert report["local_storage_recovery"] == {
        name: {"scenario": identifiers[name]} for name in names
    }
    assert report["passed"] == sorted(names)
    assert ("volume_recovery" in report) == mounted


@pytest.mark.parametrize(
    "fault",
    ["missing", "duplicate", "misplaced", "duplicate-key", "wrong-case", "volume"],
)
def test_local_storage_recovery_rejects_wrong_evidence(tmp_path, monkeypatch, fault):
    from recovery import local_cluster

    def verify(case, receipt):
        if receipt != {"scenario": case}:
            raise ValueError("invalid local storage recovery")

    monkeypatch.setattr(local_cluster, "verify", verify)
    matrix = local.FOCUSED[local.LOCAL_VOLUME_FOCUS]
    selection = sorted(local.expected_cases(matrix))
    path = tmp_path / "results.xml"
    suite = results(path, selection, volume=fault != "volume")
    props = suite.find("testcase/properties")
    prop = props.find("property[@name='local_storage_recovery']")
    if fault == "missing":
        props.remove(prop)
    elif fault == "duplicate":
        props.append(prop)
    elif fault == "misplaced":
        ET.SubElement(suite, "properties").append(prop)
    elif fault == "duplicate-key":
        prop.set("value", '{"scenario":"lite","scenario":"volumes"}')
    elif fault == "wrong-case":
        prop.set("value", '{"scenario":"lite"}')
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="local storage recovery|volume evidence"):
        local.verify_results(path, matrix, selection=selection)


@pytest.mark.parametrize(
    "focus",
    [
        local.STANDBY_FOCUS,
        local.MANAGED_SQL_FOCUS,
        local.REPLICA_FOCUS,
        local.migration.TAKEOVER_FOCUS,
        local.SECONDARY_FOCUS,
        local.TENANT_VOLUME_FOCUS,
        "managed-checkpoints",
        "managed-encrypted-checkpoints",
        *local.DERIVED_BACKENDS,
    ],
)
def test_exact_rerun_keeps_original_evidence_and_scope(tools, monkeypatch, focus):
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    all_cases = local.expected_cases(local.FOCUSED[focus])
    selection = sorted(all_cases)[-1:]
    if focus == "managed-checkpoints":
        selection = [
            name for name in local.SUPERSESSION_CASES if name.endswith("[quepaxa]")
        ]
    elif focus == "managed-encrypted-checkpoints":
        selection = sorted(
            (*local.REPLACEMENT_CASES, *local.SUPERSESSION_CASES), reverse=True
        )
    elif focus == local.REPLICA_FOCUS:
        selection = sorted(local.MIXED_INDEX_CASES, reverse=True)[:2]
        selection.extend(QUEPAXA_COLD_OWNER_CASES)
        selection.extend(local.MAINTENANCE_JOB_CASES)
        selection.extend(quepaxa_qualification.CASES)
        selection.extend(
            (
                "test_backup_restore.py::test_encrypted_replica_handoff[document-raft]",
                "test_backup_restore.py::test_encrypted_lost_volume_recovery[quepaxa-restore-relational]",
            )
        )
    commands = []

    def run(command, *, cwd, env, **kwargs):
        assert cwd == local.E2E
        commands.append(command)
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        assert command[command.index(junit) + 1 :] == sorted(selection)
        assert "-k" not in command
        volume = env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1"
        assert volume == (focus in local.VOLUME_FOCUSES)
        results(Path(junit.split("=", 1)[1]), selection, volume=volume)

    monkeypatch.setattr(local.subprocess, "run", run)
    report = local.qualify_focused(tools[0], focus, selection=selection)
    assert len(commands) == 1
    assert report["scope"] == "local-loopback/selected-cases/" + focus
    assert report["selection"] == {
        "focus": focus,
        "focus_case_count": len(all_cases),
        "requested": sorted(selection),
    }
    assert report["passed"] == sorted(selection)
    if focus in local.VOLUME_FOCUSES:
        assert report["volume_recovery"]["verified_cases"] == len(selection)
    if focus == local.migration.TAKEOVER_FOCUS:
        assert report["volume_recovery"]["verified_remounts"] == len(selection)
        assert report["replica_takeovers"] == {
            node: takeover_evidence(node) for node in selection
        }
    if focus == local.TENANT_VOLUME_FOCUS:
        assert report["volume_recovery"]["verified_remounts"] == 3
    elif focus == "managed-checkpoints":
        assert report["managed_checkpoint_supersession"] == {
            "quepaxa": supersession_evidence("quepaxa")
        }
        assert "managed_checkpoint_replacement" not in report
        assert "volume_recovery" not in report
    elif focus == "managed-encrypted-checkpoints":
        assert set(report["managed_checkpoint_replacement"]) == {"raft", "quepaxa"}
        assert set(report["managed_checkpoint_supersession"]) == {"raft", "quepaxa"}
    elif focus == local.REPLICA_FOCUS:
        assert report["volume_recovery"]["verified_remounts"] == 2
        assert report["quepaxa_compaction_recovery"] == {
            name: compaction_evidence(name) for name in quepaxa_qualification.CASES
        }
        assert set(report["mixed_index_recovery"]) == set(selection).intersection(
            local.MIXED_INDEX_CASES
        )
        assert report["maintenance_job_recovery"] == {
            name: maintenance_job_evidence(name) for name in local.MAINTENANCE_JOB_CASES
        }
    elif focus == local.SECONDARY_FOCUS:
        assert set(report["secondary_index_recovery"]) == set(selection)
    elif focus == local.MANAGED_SQL_FOCUS:
        assert set(report["managed_sql_grants"]) == set(selection)


def test_selection_rejects_unknown_duplicate_and_empty_before_pytest(monkeypatch):
    matrix = local.FOCUSED[local.STANDBY_FOCUS]
    one = min(local.expected_cases(matrix))
    foreign = min(local.expected_cases(local.FOCUSED[local.MANAGED_SQL_FOCUS]))
    monkeypatch.setattr(
        local.subprocess, "run", lambda *a, **kw: pytest.fail("unexpected subprocess")
    )
    for selection in ([], [one, one], [foreign], [one, "--collect-only"], [""]):
        with pytest.raises(ValueError, match="distinct|unknown"):
            local.run_suite(local.E2E, matrix, {}, selection=selection)


def test_exact_rerun_requires_all_and_only_selected_evidence(tmp_path):
    matrix = local.FOCUSED[local.MANAGED_SQL_FOCUS]
    path = tmp_path / "results.xml"
    names = sorted(local.expected_cases(matrix))
    selection = names[:1]
    results(path, names, volume=True)
    with pytest.raises(ValueError, match="unexpected"):
        local.verify_results(path, matrix, selection=selection)
    suite = results(path, selection, volume=True)
    with pytest.raises(ValueError, match="missing required tests"):
        local.verify_results(path, matrix)
    del suite[0].attrib["time"]
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid managed SQL elapsed time"):
        local.verify_results(path, matrix, selection=selection)


def test_case_inventory_cli_does_not_require_binaries(monkeypatch, capsys):
    focus = local.REPLICA_FOCUS
    args = ["local_transport", "--focus", focus, "--list-cases"]
    monkeypatch.setattr(sys, "argv", args)
    local.main()
    assert json.loads(capsys.readouterr().out) == sorted(
        local.expected_cases(local.FOCUSED[focus])
    )
    for argv in (
        args + ["--case", "case"],
        ["local_transport", "--case", "case"],
        ["local_transport", "--list-cases"],
    ):
        monkeypatch.setattr(sys, "argv", argv)
        with pytest.raises(SystemExit) as error:
            local.main()
        assert error.value.code == 2


@pytest.fixture
def libcrypto(tmp_path):
    path = tmp_path / "libcrypto"
    path.write_bytes(b"local library")
    return path


def test_isolated_projects_and_local_identities(tools, monkeypatch, libcrypto):
    ambient = {
        "AWS_PROFILE",
        "AZURE_STORAGE_CONNECTION_STRING",
        "AZURE_CLIENT_SECRET",
        "AZURE_FEDERATED_TOKEN_FILE",
        "GCE_METADATA_HOST",
        "ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG",
        "ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY",
        "ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "CLOUDSDK_AUTH_ACCESS_TOKEN",
        "ANTFLY_KMS_TEST_TLS_CERT",
        "PYTEST_ADDOPTS",
        "PYTHONOPTIMIZE",
        "ANTFLY_TOKEN",
    }
    for key in ambient:
        monkeypatch.setenv(key, "ambient")
    monkeypatch.setenv("ANTFLY_PQ_OPENSSL_LIBRARY", "ambient")
    monkeypatch.setenv("ANTFLY_RELEASED_LAKE_SHA256", "ambient")
    calls = []

    def run(directory, matrix, env):
        assert env["NO_PROXY"] == env["no_proxy"] == "localhost,127.0.0.1,::1"
        assert ambient.isdisjoint(env)
        assert env["ANTFLY_PQ_OPENSSL_LIBRARY"] == str(libcrypto.resolve())
        assert env["ANTFLY_BIN"] == env["ANTFLY_BINARY"] == str(tools[0])
        assert env["ANTFLY_RELEASED_LAKE_BIN"] == str(tools[1])
        assert env["ANTFLY_RELEASED_LAKE_SHA256"] == tools[3]
        assert (
            env["ANTFLY_ISSUER_PROXY"]
            == env["ANTFLY_KMS_TEST_TLS_PROXY"]
            == env["ANTFLY_S3_TEST_TLS_PROXY"]
            == env["ANTFLY_GCS_TEST_TLS_PROXY"]
            == str(tools[2])
        )
        assert env["ANTFLY_E2E_QUEPAXA"] == "1"
        calls.append(directory)
        return sorted(
            local.expected_cases(matrix)
        ), TIMINGS if matrix is local.SERVER else {}

    monkeypatch.setattr(local, "run_suite", run)
    report = local.qualify(*tools, openssl_library=libcrypto)
    assert calls == [local.E2E, local.EMBEDDED]
    assert report["scope"] == "local-loopback"
    assert {"minio", "aws", "fake-gcs-server"} <= report["sha256"].keys()
    assert sorted(report["passed"]) == sorted(
        local.expected_cases(local.SERVER) | local.expected_cases(local.ARCHIVE)
    )
    assert report["signed_recovery"] == TIMINGS
    assert report["sha256"]["released"] == tools[3]
    assert report["released_cli_version"] == "0.3.12"


@pytest.mark.parametrize("module", sorted(local.SIGNED_NATIVE))
def test_signed_native_inventory_matches_pytest_collection(module):
    cases = collected_cases(
        f"{module}.py", "-k", " or ".join(local.SIGNED_NATIVE[module])
    )
    assert cases == sorted(
        name for name in NATIVE_CASES if name.startswith(module + ".")
    )


@pytest.mark.parametrize("selected", [False, True])
def test_signed_native_runner_pins_dependencies_and_case_evidence(
    tools, libcrypto, monkeypatch, capsys, selected
):
    assert local.expected_cases(local.SIGNED_NATIVE) == NATIVE_CASES
    assert NATIVE_CASES < local.expected_cases(local.SERVER)
    cases = sorted(NATIVE_CASES) if not selected else [min(NATIVE_CASES)]
    monkeypatch.setenv("ANTFLY_PQ_OPENSSL_LIBRARY", "ambient")
    monkeypatch.setenv("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG", "ambient")
    monkeypatch.setenv("ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY", "ambient")

    def run(command, *, cwd, env, **kwargs):
        assert cwd == local.E2E
        assert env["ANTFLY_PQ_OPENSSL_LIBRARY"] == str(libcrypto.resolve())
        assert env["ANTFLY_PQ_OPENSSL"] == str(tools[0].parent / "utility")
        assert env["ANTFLY_E2E_QUEPAXA"] == "1"
        assert "ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG" not in env
        assert "ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY" not in env
        assert "ANTFLY_RESTORE_SDK_PACKAGES" not in env
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        selectors = command[command.index(junit) + 1 :]
        assert sorted(selectors) == (
            cases if selected else sorted({name.split("[")[0] for name in cases})
        )
        results(Path(junit.split("=", 1)[1]), cases)

    monkeypatch.setattr(local.subprocess, "run", run)
    args = [
        "local_transport",
        "--binary",
        str(tools[0]),
        "--focus",
        "signed-native-primary",
        "--openssl-library",
        str(libcrypto),
    ]
    if selected:
        args.extend(["--case", cases[0]])
    monkeypatch.setattr(sys, "argv", args)
    local.main()
    report = json.loads(capsys.readouterr().out)
    assert report["passed"] == cases
    assert report["native_manifests"] == {
        name: manifest_observations(name) for name in cases
    }
    assert set(report["sha256"]) == {"antfly", "openssl", "libcrypto"}
    assert report["sha256"]["libcrypto"] == hashlib.sha256(b"local library").hexdigest()
    if selected:
        assert report["selection"]["focus_case_count"] == 6
    else:
        assert report["signed_recovery"] == TIMINGS


def test_native_manifest_library_required_before_dispatch(
    tools, libcrypto, monkeypatch
):
    monkeypatch.setattr(local, "run_suite", lambda *a: pytest.fail("started"))
    monkeypatch.setenv("ANTFLY_PQ_OPENSSL_LIBRARY", str(libcrypto))
    for missing in (None, libcrypto.parent):
        with pytest.raises(ValueError, match="--openssl-library"):
            local.qualify(*tools, openssl_library=missing)
        with pytest.raises(ValueError, match="--openssl-library"):
            local.qualify_focused(
                tools[0], local.SIGNED_NATIVE_FOCUS, openssl_library=missing
            )
    with pytest.raises(ValueError, match="unexpected"):
        local.qualify_focused(tools[0], local.NATIVE_FOCUS, openssl_library=libcrypto)
    monkeypatch.setattr(local.shutil, "which", lambda _: None)
    with pytest.raises(ValueError, match="openssl"):
        local.qualify_focused(
            tools[0], local.SIGNED_NATIVE_FOCUS, openssl_library=libcrypto
        )


@pytest.mark.parametrize(
    "name,field",
    [
        (name, field)
        for name in sorted(NATIVE_CASES)
        for field in sorted(manifest_observations(name))
    ],
)
@pytest.mark.parametrize("change", ["missing", "duplicate", "misplaced", "changed"])
def test_native_signature_evidence_is_per_case(tmp_path, name, field, change):
    path = tmp_path / "report.xml"
    suite = results(path, [name])
    properties = suite[0].find("properties")
    prop = properties.find(f"property[@name='{field}']")
    if change == "missing":
        properties.remove(prop)
    elif change == "duplicate":
        properties.append(prop)
    elif change == "misplaced":
        ET.SubElement(suite, "properties").append(prop)
    else:
        prop.set("value", "ML-DSA-87" if field.endswith("signatures") else "writer")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="native manifest evidence"):
        local.verify_results(path, local.SIGNED_NATIVE, selection=[name])


def test_unsigned_native_selections_and_missing_cold_workers_are_rejected(tmp_path):
    path = tmp_path / "report.xml"
    for name in NATIVE_CASES:
        results(path, NATIVE_CASES - {name})
        with pytest.raises(ValueError, match="missing"):
            local.verify_results(path, local.SIGNED_NATIVE)
    for backend in ("", "-quepaxa"):
        name = (
            "test_managed_enrollment.py::test_native_encrypted_document_lifecycle"
            f"[unsigned{backend}]"
        )
        with pytest.raises(ValueError, match="unknown cases"):
            local.selected_cases(local.SIGNED_NATIVE, [name])


@pytest.mark.parametrize("change", ["copy", "same", "digest"])
def test_reject_unqualified_writer_before_start(tools, monkeypatch, change, libcrypto):
    binary, released, proxy, digest = tools
    if change == "copy":
        released.write_bytes(binary.read_bytes())
    elif change == "same":
        released = binary
    else:
        digest = "0" * 64
    monkeypatch.setattr(
        local.subprocess, "run", lambda *a, **kw: pytest.fail("probed unpinned writer")
    )
    monkeypatch.setattr(local, "run_suite", lambda *args: pytest.fail("started"))
    with pytest.raises(ValueError, match="released"):
        local.qualify(binary, released, proxy, digest, openssl_library=libcrypto)


@pytest.mark.parametrize("focused", [False, True])
@pytest.mark.parametrize(
    "version",
    ["0.3.10", "0.3.13", "0.3.12-dev", "0.3.120", "0.3.12 (zig runtime)\nother"],
)
def test_pinned_writer_must_be_exact_release(
    tools, monkeypatch, libcrypto, focused, version
):
    binary, released, proxy, _ = tools
    released.write_text(released.read_text().replace("0.3.12", version))
    digest = hashlib.sha256(released.read_bytes()).hexdigest()
    monkeypatch.setattr(local, "run_suite", lambda *a, **kw: pytest.fail("started"))
    with pytest.raises(ValueError, match=r"Antfly v0\.3\.12"):
        if focused:
            local.qualify_focused(
                binary,
                local.RAFT_UPGRADE_FOCUS,
                released=released,
                released_sha256=digest,
            )
        else:
            local.qualify(binary, released, proxy, digest, openssl_library=libcrypto)


@pytest.mark.parametrize("failure", ["timeout", "exit", "replaced"])
def test_release_probe_must_succeed_on_same_build(tools, monkeypatch, failure):
    binary, released, _, digest = tools
    builds = {
        "antfly": local.fingerprint(binary),
        "released": local.fingerprint(released),
    }

    def probe(command, *, timeout, check, **kwargs):
        assert command == [str(released), "--version"]
        assert timeout > 0 and check
        if failure == "timeout":
            raise subprocess.TimeoutExpired(command, timeout)
        if failure == "exit":
            raise subprocess.CalledProcessError(1, command)
        released.write_bytes(b"different")
        return subprocess.CompletedProcess(command, 0, b"antfly 0.3.12 (zig runtime)\n")

    monkeypatch.setattr(local.subprocess, "run", probe)
    with pytest.raises(ValueError, match="version"):
        local.check_released_writer(released, builds, digest)


def test_build_replaced_during_run(tools, monkeypatch, libcrypto):
    def run(directory, matrix, env):
        tools[0].write_bytes(b"another build")
        return sorted(
            local.expected_cases(matrix)
        ), TIMINGS if matrix is local.SERVER else {}

    monkeypatch.setattr(local, "run_suite", run)
    with pytest.raises(ValueError, match="changed during"):
        local.qualify(*tools, openssl_library=libcrypto)


@pytest.mark.parametrize("replace", [False, True])
def test_signed_matrix_requires_both_coordinators_and_stable_libcrypto(
    tools, monkeypatch, tmp_path, replace
):
    library = tmp_path / "libcrypto"
    library.write_bytes(b"local library")

    def run(directory, matrix, env):
        assert env["ANTFLY_PQ_OPENSSL_LIBRARY"] == str(library.resolve())
        if directory == local.E2E:
            assert matrix is local.SERVER
            if replace:
                library.write_bytes(b"other")
        return sorted(
            local.expected_cases(matrix)
        ), TIMINGS if matrix is local.SERVER else {}

    monkeypatch.setattr(local, "run_suite", run)
    if replace:
        with pytest.raises(ValueError, match="changed during qualification"):
            local.qualify(*tools, openssl_library=library)
        return
    report = local.qualify(*tools, openssl_library=library)
    assert report["sha256"]["libcrypto"] == hashlib.sha256(b"local library").hexdigest()
    assert sorted(report["passed"]) == sorted(
        local.expected_cases(local.SERVER) | local.expected_cases(local.ARCHIVE)
    )
    assert report["signed_recovery"] == TIMINGS
    for coordinator in ("data", "metadata"):
        assert (
            f"test_hosted_backup_signers.py::test_hosted_native_backup_round_trips_with_two_signatures[{coordinator}]"
            in report["passed"]
        )


def test_retirement_quorum_inventory_matches_collection():
    selector = f"test_managed_retirement_quorum.py::{local.RECLAIM_TEST}"
    cases = collected_ids(selector)
    assert len(cases) == 2 and cases == sorted(local.RECLAIM_CASES)
    assert cases == sorted(local.expected_cases(local.FOCUSED[local.RECLAIM_FOCUS]))


@pytest.mark.parametrize(
    "change",
    [
        "complete",
        "selected",
        "missing-library",
        "wrong-fixture",
        "replace-fixture",
        "replace-sdk",
        "replace-driver",
        "replace-config",
        "replace-library",
        "skipped",
        "missing",
        "extra",
    ],
)
def test_released_embedded_upgrade_receipt(
    tools, tmp_path, monkeypatch, capsys, change
):
    focus = local.EMBEDDED_UPGRADE_FOCUS
    cases = sorted(local.expected_cases(local.FOCUSED[focus]))
    selected = [name for name in cases if "restart_during_staging" in name]
    assert len(selected) == 1
    subset = change in ("selected", "skipped")
    expected = selected if subset else cases
    fixture = local.EMBEDDED / "data" / local.EMBEDDED_FIXTURE
    tests = tmp_path / "tests"
    (tests / "data").mkdir(parents=True)
    export = tests / "data" / fixture.name
    export.write_bytes(b"wrong" if change == "wrong-fixture" else fixture.read_bytes())
    sdk = tmp_path / "src/antfly_embedded/__init__.py"
    sdk.parent.mkdir(parents=True)
    sdk.write_bytes(b"sdk")
    driver = tests / "test_released_plaintext_upgrade.py"
    drivers = (
        driver,
        tests / "test_file_encryption.py",
        tests / "conftest.py",
        tmp_path / "pyproject.toml",
    )
    for path in drivers:
        path.write_bytes(b"driver")
    library = tmp_path / "libantfly"
    library.write_bytes(b"library")
    monkeypatch.setattr(local, "EMBEDDED", tests)
    for key in ("ANTFLY_LIBRARY", "ANTFLY_SDK_PYTHON_SHARD", "ANTFLY_TEST_WHEEL_SITE"):
        monkeypatch.setenv(key, "ambient")
    calls = []

    def run(command, *, cwd, env, **kwargs):
        calls.append(command)
        assert cwd == tests
        assert command[command.index("-c") + 1] == "../pyproject.toml"
        assert command[-1] == (selected[0] if subset else driver.name)
        assert env["ANTFLY_BIN"] == str(tools[0].resolve())
        assert env["ANTFLY_LIBRARY"] == str(library.resolve())
        assert env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
        assert env["PYTHONPATH"] == str(sdk.parents[1])
        assert (
            "ANTFLY_TEST_WHEEL_SITE" not in env and "ANTFLY_SDK_PYTHON_SHARD" not in env
        )
        path = next(
            Path(arg.split("=", 1)[1])
            for arg in command
            if arg.startswith("--junitxml=")
        )
        suite = results(path, expected[:-1] if change == "missing" else expected)
        if change == "skipped":
            ET.SubElement(suite.find("testcase"), "skipped")
        elif change == "extra":
            ET.SubElement(
                suite, "testcase", classname=driver.stem, name="test_new_upgrade"
            )
        ET.ElementTree(suite).write(path)
        if change.startswith("replace-"):
            target = {
                "replace-fixture": export,
                "replace-sdk": sdk,
                "replace-driver": driver,
                "replace-config": tmp_path / "pyproject.toml",
                "replace-library": library,
            }[change]
            replacement = target.with_suffix(".new")
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    monkeypatch.setattr(local.subprocess, "run", run)
    args = ["local_transport", "--focus", focus, "--binary", str(tools[0])]
    if change != "missing-library":
        args.extend(["--embedded-library", str(library)])
    if subset:
        args.extend(["--case", selected[0]])
    monkeypatch.setattr(sys, "argv", args)
    if change not in ("complete", "selected"):
        with pytest.raises(SystemExit) as exc:
            local.main()
        assert exc.value.code == 1
        output = capsys.readouterr()
        assert output.out == ""
        reason = {
            "missing-library": "requires --embedded-library",
            "wrong-fixture": "released plaintext fixture does not match",
            "skipped": "required test did not pass",
            "missing": "missing required tests",
            "extra": "unexpected or repeated test",
        }.get(change, "changed during qualification")
        assert reason in output.err
        assert len(calls) == (
            0 if change in ("missing-library", "wrong-fixture") else 1
        )
        return
    local.main()
    report = json.loads(capsys.readouterr().out)
    assert len(calls) == 1
    assert report["embedded_upgrade"] == {
        "fixture": fixture.name,
        "binding": "python-source-tree",
        "expected_cases": expected,
    }
    assert report["passed"] == expected
    assert report["sha256"] == {
        "antfly": hashlib.sha256(b"candidate").hexdigest(),
        "embedded": hashlib.sha256(b"library").hexdigest(),
        "plaintext_fixture": local.EMBEDDED_FIXTURE_SHA256,
        "python_sdk_source": canonical_json_sha256(
            {"__init__.py": hashlib.sha256(b"sdk").hexdigest()}
        ),
        "upgrade_driver": canonical_json_sha256(
            {p.name: hashlib.sha256(b"driver").hexdigest() for p in drivers}
        ),
    }
    if change == "selected":
        assert report["selection"] == {
            "focus": focus,
            "focus_case_count": 28,
            "requested": selected,
        }
        assert report["scope"] == f"local-loopback/selected-cases/{focus}"
    else:
        assert "selection" not in report
        assert report["scope"] == f"local-loopback/{focus}"


@pytest.mark.parametrize(
    "change,reason",
    [
        ("complete", None),
        ("selected", None),
        ("missing", "missing required tests"),
        ("skipped", "required test did not pass"),
        ("extra", "unexpected or repeated test"),
        ("embedded-library", "requires --embedded-library"),
        ("released", "requires --released"),
        ("released-sha256", "requires --released"),
        ("binary", "does not accept --binary"),
        ("wrong-pin", "does not match the pinned SHA-256"),
        ("identical", "libraries must differ"),
        ("replace-library", "changed during qualification"),
        ("replace-released", "changed during qualification"),
        ("replace-sdk", "changed during qualification"),
        ("replace-helper", "changed during qualification"),
        ("replace-driver", "changed during qualification"),
        ("replace-config", "changed during qualification"),
    ],
)
def test_released_embedded_writer_receipt(
    tmp_path, monkeypatch, capsys, change, reason
):
    focus = local.EMBEDDED_WRITER_FOCUS
    assert focus == "released-embedded-writer"
    cases = sorted(local.expected_cases(local.FOCUSED[focus]))
    subset = change in ("selected", "skipped")
    expected = cases[:1] if subset else cases
    tests = tmp_path / "tests"
    tests.mkdir()
    driver = tests / "test_directory_writer_upgrade.py"
    helper = tests / "directory_writer_fixture.py"
    drivers = (
        driver,
        helper,
        tests / "conftest.py",
        tests / "test_file_encryption.py",
        tmp_path / "pyproject.toml",
    )
    for path in drivers:
        path.write_text(path.name)
    sdk = tmp_path / "src/antfly_embedded/__init__.py"
    sdk.parent.mkdir(parents=True)
    sdk.write_bytes(b"sdk")
    library, released = tmp_path / "candidate", tmp_path / "released"
    library.write_bytes(b"library")
    released.write_bytes(b"library" if change == "identical" else b"released")
    pin = hashlib.sha256(released.read_bytes()).hexdigest()
    monkeypatch.setattr(local, "EMBEDDED", tests)
    for key in (
        "ANTFLY_BIN",
        "ANTFLY_BINARY",
        "ANTFLY_LIBRARY",
        "ANTFLY_EMBEDDED_V0312_LIBRARY",
    ):
        monkeypatch.setenv(key, "ambient")
    calls = []

    def run(command, *, cwd, env, **kwargs):
        calls.append(command)
        assert cwd == tests
        assert command[command.index("-c") + 1] == "../pyproject.toml"
        assert command[-1] == (expected[0] if subset else driver.name)
        assert "ANTFLY_BIN" not in env and "ANTFLY_BINARY" not in env
        assert env["ANTFLY_LIBRARY"] == str(library.resolve())
        assert env["ANTFLY_EMBEDDED_V0312_LIBRARY"] == str(released.resolve())
        assert env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
        assert env["PYTHONPATH"] == str(sdk.parents[1])
        path = next(
            Path(s.split("=", 1)[1]) for s in command if s.startswith("--junitxml=")
        )
        suite = results(path, expected[:-1] if change == "missing" else expected)
        if change == "skipped":
            ET.SubElement(suite.find("testcase"), "skipped")
        if change == "extra":
            ET.SubElement(suite, "testcase", classname=driver.stem, name="test_extra")
        ET.ElementTree(suite).write(path)
        if change.startswith("replace-"):
            target = {
                "replace-library": library,
                "replace-released": released,
                "replace-driver": driver,
                "replace-config": tmp_path / "pyproject.toml",
                "replace-helper": helper,
                "replace-sdk": sdk,
            }[change]
            replacement = target.with_suffix(".new")
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    monkeypatch.setattr(local.subprocess, "run", run)
    args = ["local_transport", "--focus", focus]
    required = {
        "embedded-library": str(library),
        "released": str(released),
        "released-sha256": "0" * 64 if change == "wrong-pin" else pin,
    }
    for option, value in required.items():
        if change != option:
            args.extend([f"--{option}", value])
    if change == "binary":
        args.extend(["--binary", str(library)])
    if subset:
        args.extend(["--case", expected[0]])
    monkeypatch.setattr(sys, "argv", args)
    if reason:
        with pytest.raises(SystemExit) as exc:
            local.main()
        assert exc.value.code == (2 if change in ("released", "released-sha256") else 1)
        output = capsys.readouterr()
        assert not output.out and reason in output.err
        invalid = change in required or change in ("binary", "wrong-pin", "identical")
        assert len(calls) == (0 if invalid else 1)
        return
    local.main()
    report = json.loads(capsys.readouterr().out)
    assert len(calls) == 1 and report["version"] == 1
    assert "released_cli_version" not in report
    assert report["embedded_writer"] == {
        "release": "0.3.12",
        "binding": "python-source-tree",
        "expected_cases": expected,
    }
    assert report["passed"] == expected
    assert report["sha256"] == {
        "embedded": hashlib.sha256(b"library").hexdigest(),
        "released_embedded": pin,
        "python_sdk_source": canonical_json_sha256(
            {"__init__.py": hashlib.sha256(b"sdk").hexdigest()}
        ),
        "upgrade_driver": canonical_json_sha256(
            {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in drivers}
        ),
    }
    if subset:
        assert report["selection"] == {
            "focus": focus,
            "focus_case_count": 3,
            "requested": expected,
        }
        assert report["scope"] == f"local-loopback/selected-cases/{focus}"
    else:
        assert "selection" not in report
        assert report["scope"] == f"local-loopback/{focus}"


CAPACITY_DRIVERS = (
    "e2e/conftest.py",
    "e2e/encrypted_volumes.py",
    "e2e/helpers.py",
    "e2e/port_reservations.py",
    "e2e/pyproject.toml",
    "e2e/test_embedded_capacity.py",
    "sdk/embedded_graph_fixture.py",
    "sdk/test_file_encryption.py",
)
CAPACITY_INPUTS = ("libantfly", "src/antfly_embedded/__init__.py", *CAPACITY_DRIVERS)


@pytest.mark.parametrize(
    "change,reason",
    [
        ("complete", None),
        ("selected", None),
        ("missing-library", "requires --embedded-library"),
        ("binary", "does not accept --binary"),
        ("skipped", "required test did not pass"),
        ("checkpoint", "encrypted volume evidence"),
        ("duplicate", "encrypted volume evidence"),
        *[(path, "changed during qualification") for path in CAPACITY_INPUTS],
    ],
)
def test_embedded_capacity_receipt(tmp_path, monkeypatch, capsys, change, reason):
    focus = "embedded-capacity"
    cases = sorted(local.expected_cases(local.FOCUSED[focus]))
    assert len(cases) == 1
    selected = change == "selected"
    e2e = tmp_path / "e2e"
    sdk = tmp_path / "sdk"
    e2e.mkdir()
    sdk.mkdir()
    for path in CAPACITY_DRIVERS:
        (tmp_path / path).write_text(path)
    binding = tmp_path / "src/antfly_embedded/__init__.py"
    binding.parent.mkdir(parents=True)
    binding.write_bytes(b"binding")
    library = tmp_path / "libantfly"
    library.write_bytes(b"library")
    monkeypatch.setattr(local, "E2E", e2e)
    monkeypatch.setattr(local, "EMBEDDED", sdk)
    for key in (
        "ANTFLY_BIN",
        "ANTFLY_BINARY",
        "ANTFLY_LIBRARY",
        "ANTFLY_TEST_WHEEL_SITE",
    ):
        monkeypatch.setenv(key, "ambient")
    monkeypatch.setenv("PYTEST_ADDOPTS", "--dist=loadgroup")
    calls = []

    def run(command, *, cwd, env, **kwargs):
        calls.append(command)
        assert cwd == e2e and command[:3] == [sys.executable, "-m", "pytest"]
        assert command[-1] == (cases[0] if selected else "test_embedded_capacity.py")
        assert env["ANTFLY_LIBRARY"] == str(library.resolve())
        assert env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
        assert env["ANTFLY_QUALIFY_ENCRYPTED_VOLUMES"] == "1"
        assert env["PYTHONPATH"] == str(binding.parents[1])
        assert "ANTFLY_BIN" not in env and "ANTFLY_BINARY" not in env
        assert "ANTFLY_TEST_WHEEL_SITE" not in env
        assert env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] == "1"
        assert "PYTEST_ADDOPTS" not in env
        assert command[command.index("-c") + 1] == "pyproject.toml"
        assert command[command.index("addopts=") - 1] == "-o"
        assert command[command.index("no:e2e_scheduler") - 1] == "-p"
        path = next(
            Path(arg.split("=", 1)[1])
            for arg in command
            if arg.startswith("--junitxml=")
        )
        suite = results(path, cases, volume=True)
        props, marker = volume_evidence(suite[0])
        if change == "skipped":
            ET.SubElement(suite[0], "skipped")
        elif change == "checkpoint":
            marker.set("name", "encrypted_checkpoint_volume")
        elif change == "duplicate":
            props.append(marker)
        ET.ElementTree(suite).write(path)
        if change in CAPACITY_INPUTS:
            # An atomic replacement matters even if its digest is unchanged.
            target = tmp_path / change
            replacement = target.with_suffix(".new")
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    monkeypatch.setattr(local.subprocess, "run", run)
    args = ["local_transport", "--focus", focus]
    if change != "missing-library":
        args.extend(["--embedded-library", str(library)])
    if change == "binary":
        args.extend(["--binary", str(library)])
    if selected:
        args.extend(["--case", cases[0]])
    monkeypatch.setattr(sys, "argv", args)
    if reason:
        with pytest.raises(SystemExit) as exc:
            local.main()
        output = capsys.readouterr()
        assert exc.value.code == 1 and not output.out and reason in output.err
        assert len(calls) == (0 if change in ("binary", "missing-library") else 1)
        return
    local.main()
    report = json.loads(capsys.readouterr().out)
    assert len(calls) == 1 and report["passed"] == cases
    assert report["scope"] == (
        f"local-loopback/selected-cases/{focus}"
        if selected
        else f"local-loopback/{focus}"
    )
    assert report["embedded_capacity"] == {
        "binding": "python-source-tree",
        "expected_cases": cases,
    }
    assert report["volume_recovery"] == {
        **local.volume_environment(),
        "verified_cases": 1,
    }
    assert report["sha256"] == {
        "embedded": hashlib.sha256(b"library").hexdigest(),
        "python_sdk_source": canonical_json_sha256(
            {"__init__.py": hashlib.sha256(b"binding").hexdigest()}
        ),
        "maintenance_driver": canonical_json_sha256(
            {
                path: hashlib.sha256(path.encode()).hexdigest()
                for path in CAPACITY_DRIVERS
            }
        ),
    }


@pytest.mark.parametrize("change", ["none", "missing", "ambient", "replaced"])
def test_retirement_quorum_binds_library(tools, monkeypatch, tmp_path, change):
    binary = tools[0]
    library = tmp_path / "libantfly"
    library.write_bytes(b"embedded")
    monkeypatch.setenv("ANTFLY_LIBRARY", "ambient")

    def run(directory, matrix, env):
        assert directory == local.E2E and matrix is local.FOCUSED[local.RECLAIM_FOCUS]
        assert env["ANTFLY_LIBRARY"] == str(library.resolve())
        assert env["ANTFLY_E2E_QUEPAXA"] == env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
        assert env["ANTFLY_BIN"] == str(binary.resolve())
        if change == "replaced":
            library.write_bytes(b"changed")
        return sorted(local.expected_cases(matrix)), {}

    monkeypatch.setattr(local, "run_suite", run)
    if change == "ambient":
        library = None
    elif change == "missing":
        library.unlink()
    if change != "none":
        with pytest.raises(
            ValueError, match="requires --embedded-library|changed during qualification"
        ):
            local.qualify_focused(binary, local.RECLAIM_FOCUS, embedded_library=library)
        return
    report = local.qualify_focused(
        binary, local.RECLAIM_FOCUS, embedded_library=library
    )
    assert set(report["sha256"]) == {"antfly", "embedded"}
    assert report["sha256"]["embedded"] == hashlib.sha256(b"embedded").hexdigest()
    assert report["passed"] == sorted(local.RECLAIM_CASES)
    assert "volume_recovery" not in report


@pytest.mark.parametrize(
    "change",
    [
        "none",
        "backend",
        "cut",
        "negative",
        "missing",
        "duplicate",
        "misplaced",
        "early",
        "omitted",
    ],
)
def test_retirement_quorum_rejects_incomplete_retry(tmp_path, change):
    matrix = local.FOCUSED[local.RECLAIM_FOCUS]
    report = tmp_path / "reclaim.xml"
    suite = ET.Element("testsuite")
    expected = {}
    for name, backend in local.RECLAIM_CASES.items():
        module, test = name.split(".py::")
        case = ET.SubElement(suite, "testcase", classname=module, name=test)
        data = dict(
            backend=backend,
            cut=32,
            events="approved inventory lost lost retained approved approved removed approved approved absent".split(),
        )
        expected[backend] = data
        parent = ET.SubElement(case, "properties")
        if backend == "raft":
            if change == "backend":
                data["backend"] = "quepaxa"
            elif change == "cut":
                data["cut"] = True
            elif change == "negative":
                data["cut"] = -1
            elif change == "missing":
                continue
            elif change == "misplaced":
                parent = ET.SubElement(suite, "properties")
            elif change == "early":
                data["events"][2] = "removed"
            elif change == "omitted":
                data["events"].pop(-2)
        for _ in range(2 if change == "duplicate" and backend == "raft" else 1):
            ET.SubElement(
                parent, "property", name="reclaim_quorum", value=json.dumps(data)
            )
    ET.ElementTree(suite).write(report)
    if change != "none":
        with pytest.raises(ValueError, match="retirement quorum"):
            local.verify_results(report, matrix)
        return
    assert local.verify_results(report, matrix) == (
        sorted(local.RECLAIM_CASES),
        {"retirement_quorum": expected},
    )


@pytest.mark.parametrize("replace", [None, "library", "server-fixture"])
def test_sdk_recovery_requires_stable_library_and_shared_fixture(
    tools, monkeypatch, tmp_path, replace, libcrypto
):
    library = tmp_path / "libantfly"
    library.write_bytes(b"embedded")
    monkeypatch.setenv("ANTFLY_LIBRARY", "ambient")

    shared = tmp_path / "kms_fixture.py"
    shared.write_bytes(b"fixture")
    fingerprint = local.fingerprint

    def pin(path):
        return fingerprint(shared if path == local.EMBEDDED / shared.name else path)

    monkeypatch.setattr(local, "fingerprint", pin)

    def run(directory, matrix, env):
        if directory == local.EMBEDDED:
            assert matrix is local.SDK_RECOVERY
            assert env["ANTFLY_LIBRARY"] == str(library.resolve())
            assert env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
            assert env["PYTHONPATH"] == str(local.EMBEDDED.parent / "src")
            if replace == "library":
                library.write_bytes(b"changed")
        else:
            assert "ANTFLY_LIBRARY" not in env
            if replace == "server-fixture":
                other = tmp_path / "replacement.py"
                other.write_bytes(shared.read_bytes())
                other.replace(shared)
        return sorted(
            local.expected_cases(matrix)
        ), TIMINGS if matrix is local.SERVER else {}

    monkeypatch.setattr(local, "run_suite", run)
    if replace:
        with pytest.raises(ValueError, match="changed during qualification"):
            local.qualify(*tools, embedded_library=library, openssl_library=libcrypto)
        return
    report = local.qualify(*tools, embedded_library=library, openssl_library=libcrypto)
    assert report["sha256"]["embedded"] == hashlib.sha256(b"embedded").hexdigest()
    assert set(local.expected_cases(local.SDK_RECOVERY)) <= set(report["passed"])
    assert report["embedded_kms"]["released_exports"] == local.KMS_EXPORTS
    assert "embedded_kms" not in TIMINGS


@pytest.mark.parametrize(
    "focus,count,expected_tools",
    [
        ("managed-grants", 5, {"antfly"}),
        ("managed-snapshot-tls", 1, {"managed_raft_driver", "haproxy", "openssl"}),
        ("managed-checkpoints", 18, {"antfly", "haproxy", "openssl"}),
        ("encrypted-peer-recovery", 5, {"antfly", "haproxy", "openssl"}),
        ("consensus-peer-tls", 7, {"antfly", "haproxy", "openssl"}),
        ("standby-tls", 2, {"antfly", "haproxy", "openssl"}),
        ("encrypted-quepaxa-derived-grants", 51, {"antfly"}),
        ("encrypted-raft-derived-grants", 46, {"antfly"}),
        ("encrypted-derived-grants", 30, {"antfly"}),
        ("checkpoint-verifier-archive", 19, {"antfly"}),
        ("data-account-rotation", 2, {"antfly"}),
        ("encrypted-replica-recovery", 86, {"antfly"}),
        (local.COMPACTED_CATALOG_FOCUS, 2, {"antfly"}),
        ("encrypted-statement-recovery", 4, {"antfly"}),
        ("encrypted-statement-pages", 2, {"antfly"}),
        ("encrypted-secondary-index-recovery", 32, {"antfly"}),
        ("encrypted-controller-takeover", 4, {"antfly"}),
        ("encrypted-quepaxa-restore", 4, {"antfly"}),
        ("encrypted-session-expiry", 2, {"antfly"}),
        ("encrypted-session-continuity", 2, {"antfly"}),
        ("encrypted-sql-owners", 33, {"antfly"}),
        ("encrypted-tenant-sdk", 6, {"antfly", "tenant_sdk"}),
        ("mounted-tenant-recovery", 2, {"antfly", "tenant_sdk"}),
        ("tenant-fleet-recovery", 4, {"antfly", "tenant_sdk"}),
        ("tenant-chain-recovery", 2, {"antfly", "tenant_sdk"}),
        ("protected-tenant-recovery", 2, {"antfly", "tenant_sdk"}),
        ("ranked-grant-revocation", 2, {"antfly", "go"}),
        ("remote-document-grants", 2, {"antfly"}),
        ("encrypted-voter-grants", 2, {"antfly"}),
        ("oauth-issuer-tls", 18, {"antfly", "proxy", "go", "openssl"}),
        ("s3-loopback-tls", 1, {"antfly", "proxy", "minio", "aws"}),
        ("gcs-loopback-tls", 1, {"antfly", "proxy", "fake-gcs-server"}),
        ("lake-kms", 8, {"antfly", "proxy", "openssl"}),
        ("go-sdk-ingress", 4, {"antfly", "go_tls", "psql", "openssl", "haproxy"}),
        ("cluster-relay", 1, {"antfly", "go_tls", "psql", "openssl", "haproxy"}),
        ("encrypted-native-archives", 4, {"antfly"}),
        ("encrypted-child-proofs", 2, {"antfly"}),
        ("encrypted-managed-rotation", 2, {"antfly"}),
        ("encrypted-managed-sql", 3, {"antfly"}),
        ("statement-selector-grants", 3, {"antfly"}),
        ("encrypted-standby-recovery", 6, {"antfly"}),
        ("managed-encrypted-checkpoints", 18, {"antfly", "haproxy", "openssl"}),
    ],
)
def test_focused_runner(tools, monkeypatch, focus, count, expected_tools):
    # The four-root fixture provisions an admin token per listener and
    # trusts only the CA it generated for its strict TLS proxies.
    owner_settings = {
        "ANTFLY_API_KEY",
        "ANTFLY_USERNAME",
        "ANTFLY_PASSWORD",
        "ANTFLY_TOKEN",
        "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD",
        "ANTFLY_TLS_CA_FILE",
        "ANTFLY_TLS_KEY_EXCHANGE",
        "ANTFLY_PRE_RELATIONAL_COLUMNS_BIN",
        "ANTFLY_PG_BIN",
        "ANTFLY_SQL_SPILL_DIR",
        "ANTFLY_MANAGED_JOIN_SAMPLES",
        "ANTFLY_MANAGED_JOIN_DENSE",
        "ANTFLY_MANAGED_RANGE_PAUSE_SECONDS",
    }
    for key in owner_settings:
        monkeypatch.setenv(key, "ambient")
    monkeypatch.setenv("ANTFLY_ISSUER_PROXY", "ambient")
    monkeypatch.setenv("ANTFLY_GO_TLS_PROBE", "probe")
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    monkeypatch.setenv("ANTFLY_PRE_FIELD_ROLES_BIN", "ambient")
    monkeypatch.setenv("AWS_PROFILE", "ambient")
    monkeypatch.setenv("PYTEST_ADDOPTS", "--collect-only")
    monkeypatch.setenv("PYTHONOPTIMIZE", "2")
    monkeypatch.setenv("ANTFLY_MANAGED_RAFT_TEST_BIN", "ambient")
    monkeypatch.setenv("ANTFLY_MANAGED_WIDE_JOIN", "ambient")
    monkeypatch.setenv("ANTFLY_MANAGED_RANGE_LOAD_ROWS", "ambient")
    matrix = local.FOCUSED[focus]
    expected = local.expected_cases(matrix)
    assert len(expected) == count
    if focus.endswith("checkpoints") or focus in (
        *local.PROXY_ENV,
        local.STANDBY_TLS_FOCUS,
        local.PEER_FOCUS,
        local.PEER_DISK_FOCUS,
    ):
        assert expected <= local.expected_cases(local.SERVER)
    calls = []

    def run(command, *, cwd, env, **kwargs):
        assert cwd == local.E2E
        assert owner_settings.isdisjoint(env)
        sql = focus == local.MANAGED_SQL_FOCUS
        assert env.get("ANTFLY_MANAGED_WIDE_JOIN") == ("1" if sql else None)
        assert env.get("ANTFLY_MANAGED_RANGE_LOAD_ROWS") == ("256" if sql else None)
        if focus == "managed-snapshot-tls":
            assert env["ANTFLY_MANAGED_RAFT_TEST_BIN"] == str(tools[0])
            assert "ANTFLY_BIN" not in env and "ANTFLY_BINARY" not in env
        else:
            assert env["ANTFLY_BIN"] == str(tools[0])
            assert "ANTFLY_MANAGED_RAFT_TEST_BIN" not in env
        assert not {
            "ANTFLY_PRE_FIELD_ROLES_BIN",
            "AWS_PROFILE",
            "PYTEST_ADDOPTS",
            "PYTHONOPTIMIZE",
            "ANTFLY_RELEASED_LAKE_BIN",
        }.intersection(env)
        assert env.get("ANTFLY_S3_TEST_TLS_PROXY") == (
            str(tools[2]) if focus == local.S3_FOCUS else None
        )
        assert env.get("ANTFLY_GCS_TEST_TLS_PROXY") == (
            str(tools[2]) if focus == local.GCS_FOCUS else None
        )
        assert env.get("ANTFLY_KMS_TEST_TLS_PROXY") == (
            str(tools[2]) if focus == local.LAKE_KMS_FOCUS else None
        )
        assert ("ANTFLY_ISSUER_GO" in env) == ("go" in expected_tools)
        if focus == local.ISSUER_FOCUS:
            assert env["ANTFLY_ISSUER_PROXY"] == str(tools[2])
            assert env["ANTFLY_ISSUER_GO"] == str(tools[0].parent / "utility")
        else:
            assert "ANTFLY_ISSUER_PROXY" not in env
        assert ("ANTFLY_GO_TLS_PROBE" in env) == ("go_tls" in expected_tools)
        assert env.get("ANTFLY_E2E_CLUSTER_RELAY") == (
            "1" if focus == local.CLUSTER_RELAY_FOCUS else None
        )
        assert ("ANTFLY_TENANT_SDK_PROBE" in env) == ("tenant_sdk" in expected_tools)
        assert ("ANTFLY_HAPROXY" in env) == ("haproxy" in expected_tools)
        assert ("ANTFLY_PQ_OPENSSL" in env) == ("openssl" in expected_tools)
        assert command[command.index("-p") + 1] == "no:cacheprovider"
        selectors = {arg for arg in command if ".py::" in arg}
        if focus in local.DERIVED_BACKENDS:
            backend = local.DERIVED_BACKENDS[focus]
            assert command[-4:] == [
                "test_query_builder_revocation.py",
                "test_context_sources_auth.py",
                "-k",
                backend,
            ]
        else:
            whole_test = focus in (
                local.LAKE_KMS_FOCUS,
                local.SELECTOR_FOCUS,
                local.VERIFIER_FOCUS,
                local.DATA_ACCOUNT_FOCUS,
                local.RESTORE_FOCUS,
                local.SECONDARY_FOCUS,
                local.REMOTE_DOCUMENT_FOCUS,
                local.VOTER_GRANT_FOCUS,
                local.CHILD_PROOF_FOCUS,
                local.ROTATION_FOCUS,
                local.REPLICA_FOCUS,
                local.migration.TAKEOVER_FOCUS,
                local.STATEMENT_FOCUS,
                local.PAGE_FOCUS,
                local.STANDBY_TLS_FOCUS,
                local.PEER_FOCUS,
                local.PEER_DISK_FOCUS,
                local.TENANT_FOCUS,
                local.TENANT_STORAGE_FOCUS,
                local.TENANT_CHAIN_FOCUS,
                local.TENANT_FLEET_FOCUS,
                local.TENANT_VOLUME_FOCUS,
                local.GO_TLS_FOCUS,
                local.ISSUER_FOCUS,
                local.RANKED_FOCUS,
            )
            assert selectors == {
                (
                    name.split("[")[0]
                    if whole_test
                    or name.startswith("test_managed_checkpoint_replacement.py::")
                    or "column_replacement" in name
                    or "multi_roster_retirement" in name
                    else name
                )
                for name in expected
            }
        path = next(
            arg.split("=", 1)[1] for arg in command if arg.startswith("--junitxml=")
        )
        mounted = focus in (
            local.VOTER_GRANT_FOCUS,
            local.DATA_ACCOUNT_FOCUS,
            local.PEER_DISK_FOCUS,
            local.DERIVED_FOCUS,
            local.CHILD_PROOF_FOCUS,
            local.ROTATION_FOCUS,
            local.MANAGED_SQL_FOCUS,
            local.STANDBY_FOCUS,
            "managed-encrypted-checkpoints",
            local.REPLICA_FOCUS,
            local.COMPACTED_CATALOG_FOCUS,
            local.migration.TAKEOVER_FOCUS,
            local.STATEMENT_FOCUS,
            local.SECONDARY_FOCUS,
            local.SESSION_FOCUS,
            local.CONTINUITY_FOCUS,
            local.NATIVE_FOCUS,
            local.TENANT_FOCUS,
            local.TENANT_VOLUME_FOCUS,
            local.OWNER_FOCUS,
        )
        assert env.get("ANTFLY_QUALIFY_STATEMENT_PAGES") == (
            "1" if focus == local.PAGE_FOCUS else None
        )
        assert env.get("ANTFLY_E2E_QUEPAXA") == (
            "1"
            if focus
            in (
                local.LAKE_KMS_FOCUS,
                local.CHILD_PROOF_FOCUS,
                local.ROTATION_FOCUS,
                local.DATA_ACCOUNT_FOCUS,
                local.REPLICA_FOCUS,
                local.COMPACTED_CATALOG_FOCUS,
                local.migration.TAKEOVER_FOCUS,
                local.STATEMENT_FOCUS,
                local.PAGE_FOCUS,
                local.RESTORE_FOCUS,
                local.SECONDARY_FOCUS,
                local.SESSION_FOCUS,
                local.CONTINUITY_FOCUS,
                local.NATIVE_FOCUS,
                local.PEER_FOCUS,
                local.PEER_DISK_FOCUS,
                local.OWNER_FOCUS,
                "managed-checkpoints",
                "managed-encrypted-checkpoints",
                local.QUEPAXA_DERIVED_FOCUS,
                local.REMOTE_DOCUMENT_FOCUS,
                local.VOTER_GRANT_FOCUS,
                local.TENANT_STORAGE_FOCUS,
                local.TENANT_CHAIN_FOCUS,
                local.TENANT_FLEET_FOCUS,
                local.TENANT_VOLUME_FOCUS,
            )
            else None
        )
        assert env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == ("1" if mounted else None)
        results(path, expected, volume=mounted)
        calls.append(command)

    monkeypatch.setattr(local.subprocess, "run", run)
    report = local.qualify_focused(
        tools[0], focus, proxy=tools[2] if "proxy" in expected_tools else None
    )
    if focus == local.RESTORE_FOCUS:
        assert report["quepaxa_restore"] == {
            name: restore_evidence(name) for name in expected
        }
    if focus == local.migration.TAKEOVER_FOCUS:
        assert report["replica_takeovers"] == {
            name: takeover_evidence(name) for name in expected
        }
    if focus in (local.S3_FOCUS, local.GCS_FOCUS):
        provider = focus.split("-", 1)[0]
        tls = report[f"loopback_{provider}_tls"]
        assert tls["leg"] == "antfly-to-loopback-proxy"
        assert tls["policy"] == "require_mlkem1024_mldsa87"
        assert tls["fixture_leaf"] == "ML-DSA-87"
        assert tls["key_exchange"] == "SecP384r1MLKEM1024"
        assert tls["tls_version"] == "TLSv1.3"
        assert tls["requests"] == [
            dict(
                method=method,
                cipher_suite="TLS_AES_128_GCM_SHA256",
                count=1,
                **({"kind": kind} if provider == "gcs" else {}),
            )
            for method, kind in (
                ("GET", "media"),
                ("PUT" if provider == "s3" else "POST", "upload"),
            )
        ]
        assert tls["rejections"]["mlkem768"]["attempts"] == 2
        assert tls["rejections"]["classical-auth"]["reason"] == "signature"
        assert "127.0.0.1" not in json.dumps(tls)
    if focus == local.ISSUER_FOCUS:
        assert set(report["issuer_tls"]) == set(local.ISSUER_VARIANTS)
        assert (
            report["issuer_tls"]["classical-kex-direct"]["rejected_offer"]
            == "CurveP384"
        )
        rotated = report["issuer_tls"]["strict-discovery"]["rotated"]
        assert [row["route"] for row in rotated] == ["discovery", "jwks"]
        assert all(row["group"] == "SecP384r1MLKEM1024" for row in rotated)
    assert len(calls) == 1
    assert report["scope"] == "local-loopback/" + focus
    if focus in ("managed-checkpoints", "managed-encrypted-checkpoints"):
        assert report["managed_checkpoint_replacement"] == {
            catalog: replacement_evidence(catalog) for catalog in ("raft", "quepaxa")
        }
        assert report["managed_checkpoint_supersession"] == {
            catalog: supersession_evidence(catalog) for catalog in ("raft", "quepaxa")
        }
    else:
        assert "managed_checkpoint_replacement" not in report
        assert "managed_checkpoint_supersession" not in report
    if focus == local.MANAGED_SQL_FOCUS:
        assert report["managed_sql_grants"] == {
            name: dict(checks=steps, elapsed_seconds=MANAGED_SQL_TIMES[name])
            for name, steps in MANAGED_SQL_GRANTS.items()
        }
    else:
        assert "managed_sql_grants" not in report
    if focus == local.CHILD_PROOF_FOCUS:
        assert report["initial_child_proofs"] == {
            host: child_proof_evidence(host) for host in ("raft", "quepaxa")
        }
    if focus == local.ROTATION_FOCUS:
        rotations = report["local_managed_rotation"]
        assert rotations.keys() == {"raft", "quepaxa"}
        for backend, rotation in rotations.items():
            receipts = rotation_evidence(backend)
            assert rotation == dict(
                catalog_backend=backend,
                data_backend=backend,
                managed_backend="raft",
                incarnation_sha256=receipts[0]["incarnation_sha256"],
                group=17,
                recovered_prefix=64,
                voters=[
                    dict(
                        voter=row["cut"][1],
                        cut_term=row["cut"][2],
                        cut_index=row["cut"][3],
                        applied=row["cut"][5],
                        root_sha256=row["root_sha256"],
                        capture_sha256=row["capture_sha256"],
                        physical_sha256=row["physical_sha256"],
                        inventory_sha256=row["inventory_sha256"],
                        receipt_sha256=row["receipt_sha256"],
                    )
                    for row in receipts
                ],
            )
    if focus == local.VOTER_GRANT_FOCUS:
        assert report["voter_read_grants"] == {
            case: voter_grant_evidence(case) for case in expected
        }
    if focus == local.REMOTE_DOCUMENT_FOCUS:
        assert report["remote_document_grants"] == {
            backend: {
                surface: {
                    "owner_method": "GET" if surface.startswith("get_") else "POST",
                    "owner_status": status,
                    "filter_replacement_status": 403,
                    "key_withdrawal_status": 401 if surface == "empty" else 403,
                    "key_retry_status": 401,
                }
                for surface, status in REMOTE_DOCUMENT_STATUS.items()
            }
            for backend in ("raft", "quepaxa")
        }
    if focus == local.DATA_ACCOUNT_FOCUS:
        assert report["data_account_rotation"] == {
            backend: [
                {"voter": 4, "provider": "primary", "verified_directories": 4},
                {"voter": 5, "provider": "metadata", "verified_directories": 4},
                {"voter": 6, "provider": "accounts", "verified_directories": 4},
            ]
            for backend in ("raft", "quepaxa")
        }
    if focus == local.STANDBY_TLS_FOCUS:
        assert report["standby_tls"] == standby_tls_report()
    if focus == local.PEER_DISK_FOCUS:
        assert report["peer_recovery"] == {
            name: (
                {"backend": "raft", "verified_directories": 30}
                if "test_data_raft_rolling_" in name
                else (
                    {"backend": "raft", "verified_directories": 54}
                    if "test_data_raft_" in name
                    else {"backend": "quepaxa", "verified_directories": 30}
                )
            )
            for name in expected
        }
    if focus == local.CLUSTER_RELAY_FOCUS:
        assert report["relay_cluster"] == "raft-3x3"
        assert len(report["relay_frontend_rejections"]) == 12
    if focus in (local.GO_TLS_FOCUS, local.CLUSTER_RELAY_FOCUS):
        sessions = report["relay_sessions"]
        assert len(sessions) == 15
        for channel in ("api", "pgwire"):
            valid = sessions["overlap-new"][channel]
            assert (
                valid["frontend"]
                == valid["upstream"]
                == dict(
                    protocol="TLSv1.3",
                    group="SecP384r1MLKEM1024",
                    cipher="TLS_AES_256_GCM_SHA384",
                    alpn_protocol="postgresql" if channel == "pgwire" else "http/1.1",
                )
            )
            assert valid["response_bytes"] == 124
            assert sessions["retired-issuer"][channel]["upstream"] == {"rejected": True}
    if focus in (
        local.TENANT_STORAGE_FOCUS,
        local.TENANT_CHAIN_FOCUS,
        local.TENANT_VOLUME_FOCUS,
    ):
        mounted = focus == local.TENANT_VOLUME_FOCUS
        for source, target in local.TENANT_STORAGE_ROUTES.values():
            assert report[f"{source}_to_{target}_tenant_recovery"] == {
                **local.TENANT_COLD,
                "admitted_members": 2 if focus == local.TENANT_CHAIN_FOCUS else 1,
                **(
                    dict(
                        source_detached=1,
                        archive_remounts=2,
                        rewrapped_primary_stores=21,
                        verified_successor_envelopes=21,
                    )
                    if mounted
                    else {"remounts": 0}
                ),
                "migrated_base_rows": 0,
                f"source_{source}_stores": 42,
                f"target_{target}_stores": 42,
                f"source_{source}_catalog_stores": 6,
                f"target_{target}_catalog_stores": 6,
                f"source_{source}_auth_stores": 6,
                f"target_{target}_auth_stores": 6,
            }
    if focus == local.TENANT_FLEET_FOCUS:
        assert set(report["passed"]) == {
            *local.TENANT_FLEET_CASES,
            "test_tenant_failover.py::test_protected_tenant_source_lost_commit_reply[raft-protected]",
            "test_tenant_failover.py::test_protected_tenant_source_lost_commit_reply[quepaxa-protected]",
        }
        for backend in ("raft", "quepaxa"):
            assert report[f"{backend}_tenant_fleet_recovery"] == {
                ref: dict(
                    local.TENANT_COLD,
                    remounts=0,
                    admitted_members=count,
                    source_backend=backend,
                    target_backend=backend,
                )
                for ref, count in (("chain", 2), ("merged", 1), ("rotated", 1))
            }
    if focus == local.TENANT_FOCUS:
        assert report["tenant_cold_recovery"] == dict(
            inventory_members=4,
            admitted_members=1,
            admitted_end_after=2,
            restarted_processes=6,
            remounts=1,
            readback_rows=138,
            source_status=403,
        )
        assert report["tenant_restore"] == {
            phase: dict(
                elapsed_ns=1234,
                peak_rss_bytes=1234,
                allocated_bytes=1234,
                gc_cycles=0,
                **(
                    {}
                    if phase == "export"
                    else {"verified_source_pin": 1, "source_status": 403}
                ),
                **(
                    {"committed_rows": 4096, "log_head": 64}
                    if phase.startswith("checkpoint_")
                    else {}
                ),
                **(
                    {
                        "committed_rows": 8193,
                        "log_head": 129,
                        "readback_rows": 8193,
                    }
                    if phase == "verify"
                    else {}
                ),
            )
            for phase in (
                "export",
                "interrupt",
                "checkpoint_1",
                "checkpoint_2",
                "checkpoint_3",
                "resume",
                "verify",
            )
        }
    else:
        assert "tenant_restore" not in report
    if focus == local.CONTINUITY_FOCUS:
        assert report["raft_session_continuity"] == continuity_metrics("raft")
        assert report["quepaxa_session_continuity"] == continuity_metrics("quepaxa")
        assert "signed_recovery" not in report
    if focus == local.REPLICA_FOCUS:
        assert report["quepaxa_compaction_recovery"] == {
            name: compaction_evidence(name) for name in quepaxa_qualification.CASES
        }
        assert report["maintenance_job_recovery"] == {
            name: maintenance_job_evidence(name) for name in local.MAINTENANCE_JOB_CASES
        }
        assert report["mixed_index_recovery"] == {
            name: mixed_index_evidence(name) for name in local.MIXED_INDEX_CASES
        }
        restore = restore_evidence(local.RESTORE_DRAIN_CASE)
        assert report["quepaxa_restore"] == {
            local.RESTORE_DRAIN_CASE: dict(
                restore, successors=successor_evidence(restore)
            )
        }
    else:
        assert "quepaxa_compaction_recovery" not in report
        assert "maintenance_job_recovery" not in report
        assert "mixed_index_recovery" not in report
    if focus == local.COMPACTED_CATALOG_FOCUS:
        assert (
            report[quepaxa_qualification.CATALOG_REBUILD] == catalog_rebuild_evidence()
        )
    if focus in (local.REPLICA_FOCUS, local.COMPACTED_CATALOG_FOCUS):
        assert report[local.CATALOG_SNAPSHOTS] == catalog_snapshot_evidence()
    else:
        assert local.CATALOG_SNAPSHOTS not in report
    if focus in (local.REPLICA_FOCUS, local.SESSION_FOCUS):
        assert report["raft_session_expiry"] == expiry_metrics("raft")
        assert report["quepaxa_session_expiry"] == expiry_metrics("quepaxa")
        assert "signed_recovery" not in report
    if focus in local.VOLUME_FOCUSES:
        assert report["volume_recovery"] == {
            "profile": local.volume_profile(),
            "kernel": local.platform.release(),
            "architecture": local.platform.machine(),
            "verified_cases": count,
            **(
                dict(
                    verified_remounts=3 * count,
                    verified_destination_remounts=count,
                    verified_archive_remounts=2 * count,
                )
                if focus == local.TENANT_VOLUME_FOCUS
                else {"verified_remounts": 1}
                if focus == local.COMPACTED_CATALOG_FOCUS
                else {"verified_remounts": 8}
                if focus == local.REPLICA_FOCUS
                else {"verified_remounts": count}
                if focus
                in (
                    local.NATIVE_FOCUS,
                    local.migration.TAKEOVER_FOCUS,
                    local.STANDBY_FOCUS,
                    local.PEER_DISK_FOCUS,
                    local.DATA_ACCOUNT_FOCUS,
                )
                else {}
            ),
        }
    else:
        assert "volume_recovery" not in report
    assert report["passed"] == sorted(expected)
    assert set(report["sha256"]) == expected_tools
    assert "signed_recovery" not in report


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--released", "old"],
        ["--focus", "managed-grants", "--embedded-library", "sdk"],
        ["--focus", "managed-checkpoints", "--released", "old"],
        ["--focus", local.STANDBY_UPGRADE_FOCUS],
        ["--focus", local.STANDBY_UPGRADE_FOCUS, "--released", "old"],
    ],
)
def test_reject_incomplete_or_ambiguous_scope(monkeypatch, args):
    monkeypatch.setattr(sys, "argv", ["local_transport", *args])
    with pytest.raises(SystemExit) as error:
        local.main()
    assert error.value.code == 2


@pytest.mark.parametrize(
    "focus,default",
    [
        ("managed-snapshot-tls", "managed-raft-recovery-tests"),
        ("managed-checkpoints", "antfly"),
        ("encrypted-managed-sql", "antfly"),
    ],
)
def test_focused_binary_selection(monkeypatch, tmp_path, focus, default):
    calls = []

    def qualify(binary, selected):
        calls.append((binary, selected))
        return {}

    monkeypatch.setattr(local, "qualify_focused", qualify)
    args = ["local_transport", "--focus", focus]
    monkeypatch.setattr(sys, "argv", args)
    local.main()
    override = tmp_path / "candidate"
    monkeypatch.setattr(sys, "argv", [*args, "--binary", str(override)])
    local.main()
    assert calls == [(local.OUT / "bin" / default, focus), (override, focus)]


@pytest.mark.parametrize(
    "replacement",
    [
        None,
        "not-json",
        "[17,6,3,25,64]",
        "[17,6,true,25,64,129]",
        "[18,6,3,25,64,129]",  # different group
        "[17,4,3,25,64,129]",  # repeated voter
        "[17,1,3,25,64,129]",  # catalog voter
        "[17,6,1,25,64,129]",  # regressed term
        "[17,6,3,18,64,129]",  # reused capture index
        "[17,6,3,25,65,129]",  # different recovered prefix
        "[17,6,3,25,64,64]",  # missing post-recovery progress
    ],
)
def test_managed_rotation_requires_one_recovered_roster(tmp_path, replacement):
    matrix = local.FOCUSED[local.ROTATION_FOCUS]
    path = tmp_path / "results.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    props = suite[0].find("properties")
    if replacement is None:
        props.remove(props[1])
    elif replacement.startswith("["):
        row = json.loads(props[1].get("value"))
        row["cut"] = json.loads(replacement)
        props[1].set("value", json.dumps(rotation_receipt(row)))
    else:
        props[1].set("value", replacement)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid local managed rotation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "change",
    [
        "legacy",
        "wrong-host",
        "catalog_backend",
        "data_backend",
        "managed_backend",
        "different-cluster",
        "duplicate-field",
        "missing-root",
        "empty-inventory",
        "malformed-physical",
        "unbound-cut",
        "unbound-inventory",
    ],
)
def test_managed_rotation_binds_selected_host_and_cold_inventory(tmp_path, change):
    matrix = local.FOCUSED[local.ROTATION_FOCUS]
    path = tmp_path / "results.xml"
    selected = [
        name for name, host in local.ROTATION_CASES.items() if host == "quepaxa"
    ]
    suite = results(path, selected, volume=True)
    props = suite[0].find("properties")
    if change == "wrong-host":
        for prop, row in zip(props, rotation_evidence("raft"), strict=True):
            prop.set("value", json.dumps(row))
    else:
        row = json.loads(props[0].get("value"))
        if change == "legacy":
            value = json.dumps(row["cut"])
        elif change == "duplicate-field":
            value = '{"managed_backend":"raft",' + json.dumps(row)[1:]
        elif change.startswith("unbound-"):
            if change == "unbound-cut":
                row["cut"][-1] += 1
            else:
                row["inventory_sha256"] = canonical_json_sha256("other")
            value = json.dumps(row)
        else:
            if change.endswith("_backend"):
                row[change] = "quepaxa" if change == "managed_backend" else "raft"
            elif change == "different-cluster":
                row["incarnation_sha256"] = canonical_json_sha256("other")
            elif change == "missing-root":
                del row["root_sha256"]
            elif change == "empty-inventory":
                row["inventory_sha256"] = hashlib.sha256(b"").hexdigest()
            else:
                row["physical_sha256"] = []
            value = json.dumps(rotation_receipt(row))
        props[0].set("value", value)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid local managed rotation"):
        local.verify_results(path, matrix, selection=selected)


@pytest.mark.parametrize("scope", ["same-host", "across-hosts"])
@pytest.mark.parametrize(
    "pin", ["root_sha256", "capture_sha256", "physical_sha256", "inventory_sha256"]
)
def test_managed_rotation_rejects_reused_cold_pins(tmp_path, scope, pin):
    matrix = local.FOCUSED[local.ROTATION_FOCUS]
    path = tmp_path / "results.xml"
    suite = results(path, local.ROTATION_CASES, volume=True)
    source = suite[0].find("properties")[0]
    target = suite[0 if scope == "same-host" else 1].find("properties")[1]
    row = json.loads(target.get("value"))
    row[pin] = json.loads(source.get("value"))[pin]
    target.set("value", json.dumps(rotation_receipt(row)))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid local managed rotation"):
        local.verify_results(path, matrix)


def test_managed_rotation_rejects_reused_cluster(tmp_path):
    matrix = local.FOCUSED[local.ROTATION_FOCUS]
    path = tmp_path / "results.xml"
    suite = results(path, local.ROTATION_CASES, volume=True)
    source = json.loads(suite[0].find("properties")[0].get("value"))
    for prop in suite[1].find("properties"):
        row = json.loads(prop.get("value"))
        row["incarnation_sha256"] = source["incarnation_sha256"]
        prop.set("value", json.dumps(rotation_receipt(row)))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid local managed rotation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "marker",
    [
        "hidden-group-grants",
        "two-source-set-grants",
        "two-source-union-all-grants",
        "two-source-except-grants",
    ],
)
def test_managed_sql_rejects_range_evidence_without_nested_grants(tmp_path, marker):
    path = tmp_path / "results.xml"
    suite = results(path, MANAGED_SQL_GRANTS, volume=True)
    case = suite.find(f"./testcase[@name='{local.MANAGED_RANGE_CASE}']")
    props = case.find("properties")
    props.remove(props.find(f"property[@value='{marker}']"))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="managed SQL grant"):
        local.verify_results(path, local.FOCUSED[local.MANAGED_SQL_FOCUS])


@pytest.mark.parametrize("node_id", MANAGED_SQL_GRANTS)
@pytest.mark.parametrize(
    "change", ["missing", "repeated", "substitute", "reordered", "extra", "volume"]
)
def test_managed_sql_grants_require_exact_case_evidence(tmp_path, node_id, change):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.MANAGED_SQL_FOCUS]
    suite = results(path, MANAGED_SQL_GRANTS, volume=True)
    test = node_id.split("::", 1)[1]
    case = suite.find(f"./testcase[@name='{test}']")
    props = case.find("properties")
    proofs = props.findall("property[@name='managed_sql_grant']")
    if change == "missing":
        props.remove(proofs[-1])
    elif change == "repeated":
        props.append(proofs[-1])
    elif change == "substitute":
        proofs[0].set(
            "value", "separate-roles" if "shared-role" in test else "shared-role"
        )
    elif change == "reordered":
        props.remove(proofs[1])
        props.append(proofs[1])
    elif change == "extra":
        ET.SubElement(
            props, "property", name="managed_sql_grant.unexpected", value="extra"
        )
    else:
        props.remove(props.find("property[@name='encrypted_checkpoint_volume']"))
    ET.ElementTree(suite).write(path)
    error = "encrypted volume" if change == "volume" else "managed SQL grant"
    with pytest.raises(ValueError, match=error):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "focus", [local.MANAGED_SQL_FOCUS, "managed-grants", local.ROTATION_FOCUS]
)
@pytest.mark.parametrize("at_suite", [False, True])
def test_managed_sql_receipts_cannot_move_between_cases_or_foci(
    tmp_path, focus, at_suite
):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[focus]
    suite = results(
        path, local.expected_cases(matrix), volume=focus in local.VOLUME_FOCUSES
    )
    if at_suite:
        owner = suite
    elif focus == "managed-grants":
        # The column selector also occurs in an ordinary, unmounted grant run.
        owner = suite.find(
            "./testcase[@name='test_clustered_relational_column_replacement[shared-role]']"
        )
    else:
        owner = suite[0]
    props = ET.SubElement(owner, "properties")
    ET.SubElement(props, "property", name="managed_sql_grant", value="spill-clean")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="managed SQL grant"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("elapsed", [None, "nan", "inf", "0", "-1", "invalid"])
def test_managed_sql_requires_elapsed_time(tmp_path, elapsed):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.MANAGED_SQL_FOCUS]
    suite = results(path, MANAGED_SQL_GRANTS, volume=True)
    if elapsed is None:
        del suite[0].attrib["time"]
    else:
        suite[0].set("time", elapsed)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid managed SQL elapsed time"):
        local.verify_results(path, matrix)


def test_managed_rotation_receipts_do_not_qualify_other_voters(tmp_path):
    matrix = local.FOCUSED[local.PEER_DISK_FOCUS]
    path = tmp_path / "results.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    ET.SubElement(
        suite[0].find("properties"),
        "property",
        name="local_managed_rotation",
        value="[17,5,2,18,64,128]",
    )
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="misplaced local managed rotation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "focus", ["managed-checkpoints", "managed-encrypted-checkpoints"]
)
def test_checkpoint_checks_resolved_server_before_dispatch(
    tmp_path, monkeypatch, focus
):
    candidate = tmp_path / "antfly-test"
    candidate.write_bytes(b"test")
    alias = tmp_path / "antfly"
    alias.symlink_to(candidate)
    monkeypatch.setattr(
        local.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail(
            "dispatched checkpoint without packaged CLI"
        ),
    )
    with pytest.raises(ValueError, match="resolves to antfly"):
        local.qualify_focused(alias, focus)


@pytest.mark.parametrize(
    "test",
    (
        "test_managed_checkpoint_owner_seals_surviving_voter",
        "test_managed_checkpoint_replacement_cold_reopen",
        "test_managed_checkpoint_supersede_cold_reopen",
    ),
)
@pytest.mark.parametrize("catalog", ("raft", "quepaxa"))
def test_checkpoint_replacement_requires_each_owner_and_volume(tmp_path, test, catalog):
    matrix = local.FOCUSED["managed-encrypted-checkpoints"]
    path = tmp_path / "report.xml"
    expected = local.expected_cases(matrix)
    test = f"{test}[{catalog}]"
    case = f"test_managed_checkpoint_replacement.py::{test}"
    assert case in expected
    results(path, expected - {case}, volume=True)
    with pytest.raises(ValueError, match=f"missing required tests.*{re.escape(test)}"):
        local.verify_results(path, matrix, require_volume=True)
    suite = results(path, expected, volume=True)
    owner = suite.find(f"./testcase[@name='{test}']")
    props, marker = volume_evidence(owner)
    props.remove(marker)
    ET.ElementTree(suite).write(path)
    with pytest.raises(
        ValueError, match=f"encrypted volume evidence.*{re.escape(test)}"
    ):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize(
    "change",
    [
        {"group": True},
        {"catalog": "quepaxa"},
        {"previous": [4, 4, 6]},
        {"successors": [4, 7, 5]},
        {"successors": [4, 6, 7], "revoked": [4, 6, 7]},
        {"successors": [4, 5, 8], "revoked": [4, 5, 8]},
        {"revoked": [4, 5, 6]},
        {"revoked": [4, 5, 7.0]},
        {"source": 6, "alternate": 5},
        {"alternate": 4},
        {"alternate": 7},
        {"sealed": 57},
        {"membership_exit": 33},
        {"membership_exit": 58},
        {"converted": 53},
        {"converted": False},
        {"cold_applied": [56, 60]},
        {"cold_applied": [58, 58]},
        {"cold_applied": [58]},
        {"publication_queries": 0},
        {"publication_queries": True},
        {"publication_queries": 33},
        {"previous_revision": 0},
        {"previous_revision": True},
        {"previous_revision": 88},
        {"previous_revision": 89},
        {"successor_revision": 88.0},
        {"successor_revision": 2**64, "cold_revisions": [2**64, 2**64]},
        {"cold_revisions": [88]},
        {"cold_revisions": [45, 88]},
        {"cold_revisions": [88, 89]},
        {"cold_revisions": [88, 88.0]},
        {"cold_revisions": None},
        "missing-floor",
        {"rows": 3},
        {"extra": "unrecognized"},
        "missing",
        "duplicate",
        "misplaced",
        "duplicate-field",
    ],
)
def test_replacement_requires_both_cold_reads_and_exact_successors(tmp_path, change):
    matrix = local.MANAGED_CHECKPOINTS
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = suite.find(f"./testcase[@name='{local.REPLACEMENT_TEST}[raft]']")
    prop = case.find("./properties/property[@name='managed_checkpoint_replacement']")
    if change == "missing":
        case.find("properties").remove(prop)
    elif change == "duplicate":
        ET.SubElement(case.find("properties"), "property", prop.attrib)
    elif change == "misplaced":
        ET.SubElement(ET.SubElement(suite, "properties"), "property", prop.attrib)
    elif change == "duplicate-field":
        prop.set("value", '{"rows": 3, ' + prop.get("value")[1:])
    elif change == "missing-floor":
        row = replacement_evidence("raft")
        del row["cold_revisions"]
        prop.set("value", json.dumps(row))
    else:
        prop.set("value", json.dumps(replacement_evidence("raft") | change))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="managed checkpoint replacement evidence"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "duplicate-field",
        "suite",
        "sibling",
        "replacement",
        "missing-revision",
        {"group": 0},
        {"group": True},
        {"group": 2**64},
        {"catalog": "quepaxa"},
        {"successors": [4, 4, 7]},
        {"successors": [7, 6, 4]},
        {"successors": [4, 5, 8]},
        {"successors": [4, 6]},
        {"successors": [4, 6, 7.0]},
        {"terms": [7]},
        {"terms": [7, 7]},
        {"terms": [9, 7]},
        {"terms": [False, 2]},
        {"terms": [7, 2**64]},
        {"membership_exit": 31},
        {"membership_exit": 44},
        {"converted": 42},
        {"converted": 44},
        {"converted": 43.0},
        {"previous_revision": 127},
        {"cold_applied": 0},
        {"cold_applied": 42},
        {"cold_applied": "43"},
        {"cold_revision": 126},
        {"cold_revision": 128},
        {"cold_revision": 127.0},
        {"published_revision": 0, "cold_revision": 0},
        {"published_revision": 2**64, "cold_revision": 2**64},
        {"unexpected": True},
    ],
)
def test_checkpoint_supersession_requires_higher_term_and_cold_floor(tmp_path, change):
    path = tmp_path / "report.xml"
    selection = sorted((*local.SUPERSESSION_CASES, *local.REPLACEMENT_CASES))
    suite = results(path, selection, volume=True)
    case = suite.find(f"./testcase[@name='{local.SUPERSESSION_TEST}[raft]']")
    prop = case.find("./properties/property[@name='managed_checkpoint_supersession']")
    if change == "missing":
        case.find("properties").remove(prop)
    elif change == "duplicate":
        ET.SubElement(case.find("properties"), "property", prop.attrib)
    elif change == "duplicate-field":
        prop.set("value", '{"cold_revision": 127, ' + prop.get("value")[1:])
    elif change == "suite":
        ET.SubElement(ET.SubElement(suite, "properties"), "property", prop.attrib)
    elif change == "sibling":
        sibling = suite.find(f"./testcase[@name='{local.REPLACEMENT_TEST}[raft]']")
        ET.SubElement(sibling.find("properties"), "property", prop.attrib)
    elif change == "replacement":
        prop.set("value", json.dumps(replacement_evidence("raft")))
    elif change == "missing-revision":
        row = supersession_evidence("raft")
        del row["cold_revision"]
        prop.set("value", json.dumps(row))
    else:
        prop.set("value", json.dumps(supersession_evidence("raft") | change))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="managed checkpoint supersession evidence"):
        local.verify_results(
            path, local.MANAGED_CHECKPOINTS, require_volume=True, selection=selection
        )


def volume_evidence(case):
    # Rotation, disconnect and session evidence can precede the volume
    # marker. Mutate only the property under test, regardless of case order.
    for properties in case.findall("properties"):
        for marker in properties.findall("property"):
            if marker.get("name") in local.VOLUME_MARKERS:
                return properties, marker
    raise AssertionError("missing volume fixture")


@pytest.mark.parametrize(
    "focus",
    [
        "managed-encrypted-checkpoints",
        *local.RELEASE_VOLUME_FOCUSES,
        local.EMBEDDED_CAPACITY_FOCUS,
        local.PEER_DISK_FOCUS,
        local.DERIVED_FOCUS,
        local.REPLICA_FOCUS,
        local.SECONDARY_FOCUS,
        local.NATIVE_FOCUS,
        local.ROTATION_FOCUS,
        local.CHILD_PROOF_FOCUS,
        local.MANAGED_SQL_FOCUS,
        local.STANDBY_FOCUS,
        local.TENANT_VOLUME_FOCUS,
    ],
)
def test_encrypted_checkpoint_focus_requires_evidence_from_each_case(tmp_path, focus):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[focus]
    suite = results(path, local.expected_cases(matrix), volume=True)
    properties, marker = volume_evidence(suite[0])
    properties.remove(marker)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize(
    "change", ["missing", "extra", "moved", "backend", "role", "count", "mount"]
)
def test_cold_account_recovery_requires_each_voter_and_provider(tmp_path, change):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.DATA_ACCOUNT_FOCUS]
    name = "test_data_auth_rotation.py::test_data_voter_account_rotation[raft]"
    suite = results(path, [name], volume=change != "mount")
    if change == "mount":
        with pytest.raises(ValueError, match="encrypted volume evidence"):
            local.verify_results(path, matrix, selection=[name])
        return
    props = suite[0].find("properties")
    item = props.find("property[@name='cold_data_account']")
    if change == "missing":
        props.remove(item)
    elif change == "extra":
        props.append(item)
    elif change == "moved":
        ET.SubElement(suite, "properties").append(item)
    else:
        item.set(
            "value",
            {
                "backend": "quepaxa:4:primary:4",
                "role": "raft:4:metadata:4",
                "count": "raft:4:primary:3",
            }[change],
        )
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="cold data account recovery"):
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize(
    "focus,marker,error",
    [
        (local.QUEPAXA_DERIVED_FOCUS, "quepaxa_derived_storage", "misplaced"),
        (local.RAFT_DERIVED_FOCUS, "raft_derived_storage", "misplaced"),
        (local.REPLICA_FOCUS, "encrypted_checkpoint_volume", "misplaced"),
        (local.NATIVE_FOCUS, "encrypted_archive_destination_remount", "misplaced"),
        (local.ROLL_UPGRADE_FOCUS, "released_roll", "misplaced"),
        (local.TRANSFER_UPGRADE_FOCUS, "released_transfer", "misplaced"),
        (local.STANDBY_FOCUS, "encrypted_standby_metadata_key_remount", "misplaced"),
        (
            local.STANDBY_UPGRADE_FOCUS,
            "encrypted_standby_verifier_remount",
            "misplaced",
        ),
        (local.ROTATION_FOCUS, "local_managed_rotation", "misplaced"),
        (local.CHILD_PROOF_FOCUS, "initial_child_proof", "initial child proof"),
        (local.TENANT_VOLUME_FOCUS, "tenant_cold_inventory_members", "misplaced"),
        (local.SESSION_FOCUS, "session_expiry_original_voter", "misplaced"),
        (local.ISSUER_FOCUS, "issuer_rejection", "misplaced"),
        (local.PEER_DISK_FOCUS, "peer_recovery", "peer recovery"),
        (local.STANDBY_TLS_FOCUS, "standby_tls_step", "standby TLS"),
        (local.RANKED_FOCUS, "ranked_revocation", "ranked revocation"),
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "remote_document_grant.get_present",
            "remote document grant",
        ),
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "query_revocation.point-filter",
            "query revocation",
        ),
    ],
)
@pytest.mark.parametrize("scope", ["suite", "nested"])
def test_unbound_evidence_cannot_accompany_valid_receipts(
    tmp_path, focus, marker, error, scope
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    selection = sorted(local.expected_cases(matrix))[:1]
    suite = results(path, selection, volume=focus in local.VOLUME_FOCUSES)
    local.verify_results(path, matrix, selection=selection)
    receipt = suite.find(f"./testcase/properties/property[@name='{marker}']")
    assert receipt is not None
    # All required checks still pass on the selected case. A second,
    # unbound status must not be ignored, even outside a testcase.
    parent = suite if scope == "suite" else ET.SubElement(suite[0], "system-out")
    ET.SubElement(ET.SubElement(parent, "properties"), "property", receipt.attrib)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match=error):
        local.verify_results(path, matrix, selection=selection)


@pytest.mark.parametrize(
    "case_name", sorted(local.expected_cases(local.FOCUSED[local.PEER_DISK_FOCUS]))
)
@pytest.mark.parametrize(
    "change", ["missing", "duplicate", "wrong-backend", "incomplete", "without-auth"]
)
def test_peer_recovery_requires_each_voter_store(tmp_path, case_name, change):
    matrix = local.FOCUSED[local.PEER_DISK_FOCUS]
    path = tmp_path / "results.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = next(item for item in suite if item.get("name") == case_name.split("::")[1])
    props = case.find("properties")
    receipt = props.find("property[@name='peer_recovery']")
    if change == "missing":
        props.remove(receipt)
    elif change == "duplicate":
        props.append(receipt)
    elif change == "wrong-backend":
        receipt.set(
            "value", "quepaxa:30" if "test_data_raft_" in case_name else "raft:54"
        )
    elif change == "without-auth":
        backend, stores = receipt.get("value").split(":")
        receipt.set("value", f"{backend}:{int(stores) - 3}")
    else:
        backend, stores = receipt.get("value").split(":")
        receipt.set("value", f"{backend}:{int(stores) - 1}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="peer recovery evidence"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("require_volume", [False, True])
@pytest.mark.parametrize("scenario", ["ranked_graph", "statement", "cypher_statement"])
def test_standby_rerun_still_requires_a_verifier_remount(
    tmp_path, require_volume, scenario
):
    name = f"test_standby_promotion_preserves_{scenario}_grants"
    matrix = {"test_standby": {name: (None,)}}
    path = tmp_path / "results.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    local.verify_results(path, matrix, require_volume=require_volume)
    _, marker = volume_evidence(suite[0])
    marker.set("name", "encrypted_checkpoint_volume")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, require_volume=require_volume)


def test_standby_seed_needs_its_own_metadata_key_remount(tmp_path):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.STANDBY_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = next(c for c in suite if c.get("name") == local.STANDBY_METADATA_CASE)
    _, marker = volume_evidence(case)
    marker.set("name", "encrypted_standby_verifier_remount")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize("mode", ["document", "relational"])
def test_released_standby_subset_requires_its_own_verifier_remount(tmp_path, mode):
    matrix = local.FOCUSED[local.STANDBY_UPGRADE_FOCUS]
    name = f"test_standby.py::test_released_plaintext_standby_verifier_upgrade[{mode}]"
    path = tmp_path / "results.xml"
    suite = results(path, [name], volume=True)
    passed, _ = local.verify_results(path, matrix, selection=[name])
    assert passed == [name]
    _, marker = volume_evidence(suite[0])
    marker.set("name", "encrypted_standby_metadata_key_remount")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize(
    "name", sorted(local.migration.NODES.keys() | local.migration.TAKEOVER_NODES.keys())
)
def test_selected_migration_requires_a_cold_remount(tmp_path, name):
    path = tmp_path / "migration.xml"
    matrix = local.FOCUSED[
        local.migration.FOCUS
        if name in local.migration.NODES
        else local.migration.TAKEOVER_FOCUS
    ]
    suite = results(path, [name], volume=True)
    passed, _ = local.verify_results(path, matrix, selection=[name])
    assert set(passed) == {name}
    _, marker = volume_evidence(suite[0])
    assert marker.get("name") == "encrypted_migration_remount"
    marker.set("name", "encrypted_checkpoint_volume")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize(
    "change",
    ["checkpoint-only", "unverified", "duplicate", "conflicting", "other-archive"],
)
@pytest.mark.parametrize(
    "focus",
    [
        local.NATIVE_FOCUS,
        local.TRANSFER_UPGRADE_FOCUS,
        local.INDEX_UPGRADE_FOCUS,
        local.STANDBY_FOCUS,
        local.STANDBY_UPGRADE_FOCUS,
        local.migration.FOCUS,
        local.migration.TAKEOVER_FOCUS,
    ],
)
def test_archive_requires_one_remount_per_case(tmp_path, change, focus):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[focus]
    suite = results(path, local.expected_cases(matrix), volume=True)
    properties, marker = volume_evidence(suite[0])
    if change == "checkpoint-only":
        marker.set("name", "encrypted_checkpoint_volume")
    elif change == "other-archive":
        marker.set(
            "name",
            "encrypted_archive_destination_remount"
            if marker.get("name") != "encrypted_archive_destination_remount"
            else "encrypted_standby_verifier_remount",
        )
    elif change == "unverified":
        marker.set("value", "unverified")
    elif change == "conflicting":
        ET.SubElement(
            properties, "property", name="encrypted_checkpoint_volume", value="verified"
        )
    else:
        properties.append(marker)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize(
    "host,unexpected",
    [("linux", "apfs"), ("darwin", "luks2-ext4"), ("linux", "verified")],
)
@pytest.mark.parametrize("focus", local.VOLUME_FOCUSES)
def test_volume_reports_cannot_mix_platforms(
    tmp_path, monkeypatch, host, unexpected, focus
):
    monkeypatch.setattr(local.sys, "platform", host)
    matrix = local.FOCUSED[focus]
    path = tmp_path / "results.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    _, marker = volume_evidence(suite[-1])
    marker.set("value", unexpected)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encrypted volume evidence"):
        local.verify_results(
            path, matrix, require_volume=focus == "managed-encrypted-checkpoints"
        )


@pytest.mark.parametrize("bad", [None, "0", "2", "01"])
def test_tenant_checkpoint_requires_pin(tmp_path, bad):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.TENANT_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    node = suite.find(".//property[@name='tenant_checkpoint_2_verified_source_pin']")
    if bad is None:
        node.set("name", "unrelated")
    else:
        node.set("value", bad)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize(
    "field,wrong",
    [
        ("interrupt_source_status", None),
        ("checkpoint_1_source_status", "200"),
        ("checkpoint_2_source_status", "401"),
        ("checkpoint_3_source_status", "503"),
        ("resume_source_status", "404"),
        ("verify_source_status", None),
        ("checkpoint_1_committed_rows", "4032"),
        ("checkpoint_2_log_head", "63"),
        ("checkpoint_3_committed_rows", "8193"),
        ("verify_committed_rows", "8192"),
        ("verify_log_head", "128"),
        ("verify_readback_rows", "8192"),
        ("verify_readback_rows", None),
        ("cold_inventory_members", "1"),
        ("cold_restarted_processes", "5"),
        ("cold_remounts", None),
        ("cold_readback_rows", "137"),
        ("cold_source_status", "200"),
    ],
)
def test_tenant_restore_requires_complete_readback(tmp_path, field, wrong):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.TENANT_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    node = suite.find(f".//property[@name='tenant_{field}']")
    if wrong is None:
        node.set("name", "unrelated")
    else:
        node.set("value", wrong)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix, require_volume=True)


@pytest.mark.parametrize("bad", ["missing", "duplicate", "unknown", "0", "nan", "-1"])
def test_tenant_phase_evidence(tmp_path, bad):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.TENANT_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    node = suite.find(".//property[@name='tenant_resume_peak_rss_bytes']")
    if bad == "duplicate":
        case = next(case for case in suite if case.get("name").endswith("[large]"))
        case.find("properties").append(node)
    elif bad == "unknown":
        node.set("name", "tenant_resume_estimate")
    elif bad == "missing":
        node.set("name", "unrelated")
    else:
        node.set("value", bad)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix)


@pytest.fixture
def tenant_reports(tools, monkeypatch):
    # Exercise the real JUnit reader and package fingerprinting for every drill.
    def run(command, *, env, **kwargs):
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        results(
            Path(junit.split("=", 1)[1]),
            local.expected_cases(local.FOCUSED[focus]),
            volume=env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1",
        )

    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    monkeypatch.setattr(local.subprocess, "run", run)
    reports = {}
    for focus in local.TENANT_FOCUSES:
        reports[focus] = local.qualify_focused(tools[0], focus)
    return reports


def _tenant_inputs(tmp_path, reports):
    receipts = []
    for name, report in reports.items():
        path = tmp_path / f"{name}.json"
        raw = json.dumps(report, sort_keys=True).encode() + b"\n"
        path.write_bytes(raw)
        receipts.append((path, hashlib.sha256(raw).hexdigest()))
    return dict(
        receipts=receipts,
        binary_sha256=local.fingerprint(tmp_path / "antfly")[1],
        probe_sha256=local.fingerprint(tmp_path / "utility")[1],
        max_age_seconds=600,
    )


def test_tenant_suite_reconciles_reordered_reports(tmp_path, tenant_reports, capsys):
    inputs = _tenant_inputs(tmp_path, tenant_reports)
    argv = [
        "--binary-sha256",
        inputs["binary_sha256"],
        "--probe-sha256",
        inputs["probe_sha256"],
        "--max-age-seconds",
        str(inputs["max_age_seconds"]),
    ]
    for path, digest in reversed(inputs["receipts"]):
        argv.extend(["--receipt", str(path), digest])
    tenant_qualification.main(argv)
    summary = json.loads(capsys.readouterr().out)
    counts = {
        "encrypted-tenant-sdk": 6,
        "protected-tenant-recovery": 2,
        "tenant-chain-recovery": 2,
        "tenant-fleet-recovery": 4,
        "mounted-tenant-recovery": 2,
    }
    assert summary == {
        "scope": "local-loopback/tenant-recovery-suite",
        "status": "consistent",
        "sha256": {
            "antfly": inputs["binary_sha256"],
            "tenant_sdk": inputs["probe_sha256"],
        },
        "started_at": min(r["started_at"] for r in tenant_reports.values()),
        "finished_at": max(r["finished_at"] for r in tenant_reports.values()),
        "drills": {
            path.stem: {"cases": counts[path.stem], "report_sha256": digest}
            for path, digest in inputs["receipts"]
        },
    }
    assert summary["drills"].keys() == counts.keys()


@pytest.mark.parametrize(
    "focus,field,value,error",
    [
        (local.TENANT_STORAGE_FOCUS, "sha256.antfly", "a" * 64, "package evidence"),
        (local.TENANT_CHAIN_FOCUS, "sha256.tenant_sdk", "b" * 64, "package evidence"),
        (local.TENANT_VOLUME_FOCUS, "passed", [], "package evidence"),
        (local.TENANT_STORAGE_FOCUS, "selection", {}, "package evidence"),
        (local.TENANT_FLEET_FOCUS, "scope", "local-loopback/other", "tenant scope"),
        (local.TENANT_CHAIN_FOCUS, "status", "failed", "evidence fields"),
        (local.TENANT_CHAIN_FOCUS, "started_at", "2000-01-01T00:00:00+00:00", "window"),
        (local.TENANT_FOCUS, "finished_at", "2100-01-01T00:00:00+00:00", "interval"),
        (local.TENANT_VOLUME_FOCUS, "volume_recovery.verified_remounts", 5, "receipts"),
        (
            local.TENANT_VOLUME_FOCUS,
            "raft_to_raft_tenant_recovery.source_detached",
            True,
            "receipts",
        ),
        (
            local.TENANT_FLEET_FOCUS,
            "raft_tenant_fleet_recovery.chain.admitted_members",
            1,
            "receipts",
        ),
        (
            local.TENANT_FLEET_FOCUS,
            "quepaxa_tenant_fleet_recovery.merged.target_backend",
            "raft",
            "receipts",
        ),
        (local.TENANT_FOCUS, "tenant_restore.verify.readback_rows", 8193.0, "readback"),
        (local.TENANT_FOCUS, "tenant_restore.verify.readback_rows", 8192, "readback"),
        (local.TENANT_FOCUS, "tenant_restore.verify.source_status", "403", "status"),
        (local.TENANT_FOCUS, "tenant_restore.resume.source_status", 200, "status"),
        (local.TENANT_FOCUS, "tenant_cold_recovery.source_status", 403.0, "receipts"),
    ],
)
def test_tenant_suite_rechecks_pinned_observations(
    tmp_path, tenant_reports, focus, field, value, error
):
    row = tenant_reports[focus]
    *parents, name = field.split(".")
    for parent in parents:
        row = row[parent]
    row[name] = value
    with pytest.raises(ValueError, match=error):
        tenant_qualification.qualify_suite(**_tenant_inputs(tmp_path, tenant_reports))


def test_tenant_suite_rejects_single_generation_in_chain(tmp_path, tenant_reports):
    # The same backend and field name carry different obligations in these scopes.
    key = "quepaxa_to_quepaxa_tenant_recovery"
    protected = tenant_reports[local.TENANT_STORAGE_FOCUS]
    tenant_reports[local.TENANT_CHAIN_FOCUS][key] = protected[key]
    with pytest.raises(ValueError, match="inconsistent tenant receipts"):
        tenant_qualification.qualify_suite(**_tenant_inputs(tmp_path, tenant_reports))


@pytest.mark.parametrize(
    "fault,error",
    [
        ("missing", "all tenant reports"),
        ("duplicate", "repeated tenant scope"),
        ("oversized", "metadata too large"),
        ("changed", "approved digest"),
        ("replaced", "changed during verification"),
    ],
)
def test_tenant_suite_requires_distinct_unchanged_files(
    tmp_path, tenant_reports, monkeypatch, fault, error
):
    inputs = _tenant_inputs(tmp_path, tenant_reports)
    receipts = inputs["receipts"]
    path, _ = receipts[0]
    if fault == "missing":
        receipts.pop()
    elif fault == "duplicate":
        receipts[-1] = receipts[0]
    elif fault == "oversized":
        path.write_bytes(b" " * ((1 << 20) + 1))
    elif fault == "changed":
        path.write_bytes(path.read_bytes() + b"\n")
    else:
        from recovery import drill_report

        check = drill_report.current_generations

        def replace_first(*args, **kwargs):
            # Same bytes and approved digest, different physical generation.
            successor = tmp_path / "replacement"
            successor.write_bytes(path.read_bytes())
            successor.replace(path)
            return check(*args, **kwargs)

        monkeypatch.setattr(drill_report, "current_generations", replace_first)
    with pytest.raises(ValueError, match=error):
        tenant_qualification.qualify_suite(**inputs)


@pytest.mark.parametrize(
    "focus,setting",
    [
        (local.TENANT_FOCUS, "ANTFLY_TENANT_SDK_PROBE"),
        (local.TENANT_STORAGE_FOCUS, "ANTFLY_TENANT_SDK_PROBE"),
        (local.TENANT_CHAIN_FOCUS, "ANTFLY_TENANT_SDK_PROBE"),
        (local.TENANT_FLEET_FOCUS, "ANTFLY_TENANT_SDK_PROBE"),
        (local.TENANT_VOLUME_FOCUS, "ANTFLY_TENANT_SDK_PROBE"),
        (local.GO_TLS_FOCUS, "ANTFLY_GO_TLS_PROBE"),
        (local.CLUSTER_RELAY_FOCUS, "ANTFLY_GO_TLS_PROBE"),
    ],
)
def test_sdk_focus_requires_explicit_probe(tools, monkeypatch, focus, setting):
    monkeypatch.delenv(setting, raising=False)
    with pytest.raises(ValueError, match=setting):
        local.qualify_focused(tools[0], focus)


@pytest.mark.parametrize(
    "backend,field,value",
    [
        ("raft", "original_voter", "3"),
        ("raft", "admitting_voter", "4"),
        ("raft", "initial_denial_ns", "30"),
        ("raft", "restart_denial_ns", "41"),
        ("raft", "poll_start_ns", "60000000000"),
        ("raft", "admitted_ns", "59999999999"),
        ("raft", "admitted_ns", "150000000041"),
        ("raft", "quota_denials", "1"),
        ("raft", "probe", "persistent"),
        ("raft", "original_voter", "01"),
        ("raft", "original_voter", "duplicate"),
        ("quepaxa", "admitted_ns", "150000000041"),
        ("quepaxa", "second_poll_start_ns", "60000000000"),
        ("quepaxa", "second_quota_denials", "0"),
        ("quepaxa", "second_quota_denials", None),
        ("quepaxa", "fresh_admitted_ns", "119999999999"),
        ("quepaxa", "fresh_admitted_ns", "151000000001"),
        ("quepaxa", "fresh_admitted_ns", "60000000000"),
        ("quepaxa", "fresh_admitted_ns", None),
        ("quepaxa", "probe", "fresh"),
        ("quepaxa", "poll_start_ns", "-1"),
    ],
)
def test_session_quota_evidence(tmp_path, backend, field, value):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.SESSION_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    props = suite.find(
        f"./testcase[@name='test_encrypted_{backend}_session_expiry']/properties"
    )
    node = props.find(f"property[@name='session_expiry_{field}']")
    if value is None:
        props.remove(node)
    elif value == "duplicate":
        props.append(node)
    else:
        node.set("value", value)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="session expiry"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("focus", [local.SESSION_FOCUS, local.CONTINUITY_FOCUS])
@pytest.mark.parametrize("overrun_ns", [0, 1])
def test_quepaxa_detached_abort_and_rollback_deadlines(tmp_path, focus, overrun_ns):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = next(c for c in suite if "quepaxa" in c.get("name"))
    # Shift both admissions together so a late initial admission cannot
    # fail merely because the subsequent rollback interval became shorter.
    for prop in case.findall("./properties/property"):
        if prop.get("name") in {
            "session_expiry_admitted_ns",
            "session_expiry_second_poll_start_ns",
            "session_expiry_fresh_admitted_ns",
        }:
            prop.set("value", str(int(prop.get("value")) + 90_000_000_040 + overrun_ns))
    ET.ElementTree(suite).write(path)
    if overrun_ns:
        with pytest.raises(ValueError, match="session expiry measurements"):
            local.verify_results(path, matrix)
    else:
        local.verify_results(path, matrix)


@pytest.mark.parametrize("focus", [local.SESSION_FOCUS, local.CONTINUITY_FOCUS])
@pytest.mark.parametrize("overrun_ns", [0, 1])
def test_quepaxa_second_admission_has_its_own_deadline(tmp_path, focus, overrun_ns):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    name = next(case for case in local.expected_cases(matrix) if "quepaxa" in case)
    suite = results(path, [name], volume=True)
    props = suite.find("./testcase/properties")
    start = props.find("property[@name='session_expiry_second_poll_start_ns']")
    admitted = props.find("property[@name='session_expiry_fresh_admitted_ns']")
    # Keep the first admission unchanged and measure from the new poll.
    admitted.set("value", str(int(start.get("value")) + 90_000_000_000 + overrun_ns))
    ET.ElementTree(suite).write(path)
    if overrun_ns:
        with pytest.raises(ValueError, match="session expiry rollback interval"):
            local.verify_results(path, matrix, selection=[name])
    else:
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_chained_replacement_requires_both_index_layouts(tmp_path, backend):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    expected = local.expected_cases(matrix)
    case = "test_backup_restore.py::test_encrypted_chained_replacement"
    assert f"{case}[{backend}]" in expected
    mixed = f"{case}[{backend}-mixed]"
    assert mixed in expected
    results(path, expected - {mixed}, volume=True)
    with pytest.raises(ValueError, match=f"missing required tests.*{backend}-mixed"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "module,case_name",
    [
        ("test_encrypted_mixed_rejoin", "test_encrypted_mixed_index_rejoin"),
        ("test_encrypted_mixed_merge", "test_encrypted_mixed_merge_rejoin"),
        ("test_encrypted_direct_merge", "test_encrypted_direct_merge_cold_restart"),
    ],
)
def test_index_rejoin_is_required_for_replica_recovery(
    tmp_path, backend, module, case_name
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    expected = local.expected_cases(matrix)
    case = f"{module}.py::{case_name}[{backend}]"
    assert case in expected
    results(path, expected - {case}, volume=True)
    with pytest.raises(ValueError, match=f"missing required tests.*{case_name}"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("name", sorted(quepaxa_qualification.CASES))
def test_compaction_recovery_observes_the_verified_cut(name):
    from blake3 import blake3

    expected = compaction_evidence(name)
    mode = expected["mode"]
    scope = {"id": "private-id", "inventory_sha256": "a" * 64}
    transfer = "bc" * 16
    group = 17
    digest = canonical_json_sha256(
        [scope["id"], scope["inventory_sha256"], group, transfer]
    )
    expected["scope_sha256"] = digest
    copies, uses, receipts, checkpoints = [], [], [], {}
    for position, voter in enumerate(expected["voters"]):
        voter["dependency_scope_sha256"] = digest
        node = str(voter["voter"])
        ref = f"private-ref-{node}"
        generation = {
            "id": node * 32,
            "selector_sha256": voter["generation_sha256"],
            "group": group,
            "snapshot_index": voter["snapshot_index"],
            "transfer_scope": transfer,
        }
        package = "c" * 64
        copies.append(
            dict(
                ref=ref,
                owner=f"private-owner/{node}",
                path=f"/private/{node}/wal",
                quepaxa_generation=generation,
                quepaxa_package_sha256=package,
            )
        )
        receipts.append(
            dict(
                voter=node,
                cluster="private-cluster",
                scope_id=scope["id"],
                inventory_sha256=scope["inventory_sha256"],
                stores=dict.fromkeys([ref, "a", "b", "c", "d", "e"]),
                cold_reopen=True,
                quorum_healthy=True,
                local_read=True,
            )
        )
        uses.extend(
            dict(
                backend="quepaxa",
                cluster="private-cluster",
                voter=node,
                restart_index=position,
                scope_id=scope["id"],
                ref=ref,
                group=group,
                transfer_scope=transfer,
                transfer_role=role,
                generation_id=generation["id"],
                selector_sha256=generation["selector_sha256"],
                snapshot_index=generation["snapshot_index"],
                package_sha256=package,
            )
            for role in voter["roles"]
        )
        cursor = b"QPC7" if voter["installed"] else b"QPC6"
        cursor += struct.pack("<QQQ", group, 23, voter["recovered_index"]) + b"x" * 32
        if voter["installed"]:
            tag = b"t" * 32
            generation["install_tag"] = tag.hex()
            cursor += struct.pack(">Q", generation["snapshot_index"]) + tag
        checkpoints[node] = {str(group): (cursor + blake3(cursor).digest()).hex()}

    def observe():
        return quepaxa_qualification.observe(
            mode,
            scope=scope,
            group=group,
            transfer_scope=transfer,
            copies=copies,
            dependencies={
                "scopes": [scope.copy()],
                "voter_key_index": {"private-key": uses},
            },
            recovery={
                "voters": receipts,
                "final": {
                    "private-cluster": {
                        "local_reads": list(checkpoints),
                        "data_checkpoints": checkpoints,
                    }
                },
            },
        )

    assert observe() == expected
    for field, wrong in (
        ("scope_id", "other"),
        ("transfer_scope", "d" * 32),
        ("selector_sha256", "e" * 64),
        ("ref", "other"),
    ):
        old = uses[-1][field]
        uses[-1][field] = wrong
        with pytest.raises(ValueError, match="QuePaxa compaction recovery"):
            observe()
        uses[-1][field] = old
    if mode == "installed":
        copies[-1]["quepaxa_generation"]["install_tag"] = "f" * 64
        with pytest.raises(ValueError, match="installed snapshot claim"):
            observe()


@pytest.mark.parametrize("selected", [False, True], ids=["full", "selected"])
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "misplaced",
        "swapped",
        "duplicate-field",
        "wrong-scope",
        "reused",
        "same-voter",
        "same-generation",
        "missing-role",
        "wrong-receiver",
        "missing-cold-read",
        "stale",
        "raw-data",
    ],
)
def test_compaction_recovery_requires_distinct_cold_voters(tmp_path, selected, fault):
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    cases = sorted(quepaxa_qualification.CASES)
    selection = cases if selected else None
    path = tmp_path / "report.xml"
    suite = results(
        path, selection or sorted(local.expected_cases(matrix)), volume=True
    )
    installed, local_wal = [
        suite.find(f"./testcase[@name='{name.split('::')[1]}']/properties")
        for name in cases
    ]
    prop = installed.find("property[@name='quepaxa_compaction_recovery']")
    other = local_wal.find("property[@name='quepaxa_compaction_recovery']")
    if fault == "missing":
        installed.remove(prop)
    elif fault == "duplicate":
        ET.SubElement(installed, "property", prop.attrib)
    elif fault == "misplaced":
        ET.SubElement(ET.SubElement(suite, "properties"), "property", prop.attrib)
    elif fault == "swapped":
        prop.set("value", other.get("value"))
    elif fault == "duplicate-field":
        prop.set("value", '{"mode":"installed",' + prop.get("value")[1:])
    else:
        row = json.loads(prop.get("value"))
        first, _, receiver = row["voters"]
        if fault == "wrong-scope":
            receiver["dependency_scope_sha256"] = "f" * 64
        elif fault == "reused":
            first["generation_sha256"] = json.loads(other.get("value"))["voters"][0][
                "generation_sha256"
            ]
        elif fault == "same-voter":
            receiver["voter"] = first["voter"]
        elif fault == "same-generation":
            receiver["generation_sha256"] = first["generation_sha256"]
        elif fault == "missing-role":
            receiver["roles"].remove("witness")
        elif fault == "wrong-receiver":
            first["installed"], receiver["installed"] = True, False
        elif fault == "missing-cold-read":
            receiver["local_read"] = 1
        elif fault == "stale":
            receiver["recovered_index"] = receiver["snapshot_index"]
        else:
            receiver["path"] = "/private/data/wal"
        prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="QuePaxa compaction recovery"):
        local.verify_results(path, matrix, selection=selection)


@pytest.mark.parametrize("name", sorted(local.MAINTENANCE_JOB_CASES))
def test_maintenance_job_receipt_is_scoped_to_one_selected_backend(tmp_path, name):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    results(path, [name], volume=True)
    seen, report = local.verify_results(path, matrix, selection=[name])
    assert seen == [name]
    assert report["maintenance_job_recovery"] == {name: maintenance_job_evidence(name)}


@pytest.mark.parametrize("selected", [False, True], ids=["full", "selected"])
@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate",
        "misplaced",
        "wrong-case",
        "duplicate-field",
        "storage-only",
        "reuse",
    ],
)
def test_maintenance_job_receipts_require_distinct_issuers(tmp_path, selected, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    cases = sorted(local.MAINTENANCE_JOB_CASES)
    selection = cases if selected else None
    suite = results(
        path, selection or sorted(local.expected_cases(matrix)), volume=True
    )
    first, second = [
        suite.find(f"./testcase[@name='{name.split('::')[1]}']/properties")
        for name in cases
    ]
    prop = first.find("property[@name='maintenance_job_recovery']")
    other = second.find("property[@name='maintenance_job_recovery']")
    if change == "missing":
        first.remove(prop)
    elif change == "duplicate":
        ET.SubElement(first, "property", prop.attrib)
    elif change == "misplaced":
        ET.SubElement(ET.SubElement(suite, "properties"), "property", prop.attrib)
    elif change == "wrong-case":
        prop.set("value", other.get("value"))
    elif change == "duplicate-field":
        prop.set("value", '{"stopped_voter":4,' + prop.get("value")[1:])
    elif change == "storage-only":
        ET.SubElement(first, "property", name="index_storage_only", value="quepaxa")
    else:
        row = json.loads(prop.get("value"))
        row["store_ids_sha256"] = json.loads(other.get("value"))["store_ids_sha256"]
        prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="maintenance job recovery"):
        local.verify_results(path, matrix, selection=selection)


@pytest.mark.parametrize(
    "field,invalid",
    [
        ("case", "wrong"),
        ("backend", "quepaxa"),
        ("table_ids", [91, 91, 91]),
        ("table_ids", [91, 90, 37]),
        ("table_ids", [91, 91]),
        ("table_ids", [True, 1, 37]),
        ("table_ids", [91, 91, 0]),
        ("table_ids", [91, 91, 2**64]),
        ("stopped_voter", 5),
        ("verified_directories", 3),
        ("verified_directories", 4.0),
        ("store_ids_sha256", "0" * 64),
        ("store_ids_sha256", canonical_json_sha256([])),
        ("store_ids_sha256", hashlib.sha256(b"").hexdigest()),
        ("recovered", {"queued": 1}),
        ("peer", {"queued": 1, "cancelled": 1}),
        ("fresh", {"queued": 2}),
        ("wrong_issuer", {"get_404": 4, "advance_404": 4, "cancel_200": 4}),
        ("detached", {"get_404": 12, "advance_404": 12, "cancel_404": 8}),
        ("extra", "private"),
    ],
)
def test_maintenance_job_receipt_reconciles_rotation_and_statuses(
    tmp_path, field, invalid
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    name = next(n for n, b in local.MAINTENANCE_JOB_CASES.items() if b == "raft")
    suite = results(path, [name], volume=True)
    prop = suite.find(
        "./testcase/properties/property[@name='maintenance_job_recovery']"
    )
    row = json.loads(prop.get("value"))
    row[field] = invalid
    prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="maintenance job recovery"):
        local.verify_results(path, matrix, selection=[name])


@pytest.mark.parametrize("name", sorted(local.MIXED_INDEX_CASES))
@pytest.mark.parametrize("change", ["missing", "duplicate", "skipped", "partial"])
def test_each_mixed_recovery_requires_its_own_cold_evidence(tmp_path, name, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = suite.find(f"./testcase[@name='{name.split('::')[1]}']")
    props = case.find("properties")
    prop = props.find("property[@name='mixed_index_recovery']")
    if change == "missing":
        props.remove(prop)
    elif change == "duplicate":
        ET.SubElement(props, "property", prop.attrib)
    elif change == "skipped":
        ET.SubElement(case, "skipped")
    else:
        row = json.loads(prop.get("value"))
        row["cold"].pop()
        prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="mixed index recovery|test did not pass"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "change",
    [
        "backend",
        "case",
        "same-group",
        "wrong-group",
        "wrong-voter",
        "missing-store",
        "duplicate-store",
        "missing-index",
        "count",
        "boolean",
        "float",
        "wrong-rotation",
        "missing-rotation",
        "partial-rotation",
        "reordered-rotation",
        "old-key-count",
        "offline-peer",
        "missing-return",
        "unexpected-rotation",
        "old-quorum",
        "missing-quorum",
        "quorum-order",
        "warm",
        "too-many",
        "unexpected-field",
        "duplicate-field",
        "suite",
        "storage-only",
    ],
)
def test_mixed_recovery_reconciles_placement_and_ownership(tmp_path, change):
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    path = tmp_path / "report.xml"
    suite = results(path, local.expected_cases(matrix), volume=True)
    name = (
        f"{local.MIXED_REJOIN}[quepaxa]"
        if change
        in (
            "missing-rotation",
            "wrong-rotation",
            "partial-rotation",
            "reordered-rotation",
            "old-key-count",
            "offline-peer",
            "missing-return",
            "quorum-order",
            "old-quorum",
        )
        else f"{local.MIXED_SPLIT}[raft-rejoin]"
    )
    props = suite.find(f"./testcase[@name='{name.split('::')[1]}']/properties")
    prop = props.find("property[@name='mixed_index_recovery']")
    row = json.loads(prop.get("value"))
    if change == "backend":
        row["backend"] = "quepaxa"
    elif change == "case":
        row["case"] = "test_encrypted_split_row_grants"
    elif change == "same-group":
        row["groups"][1] = row["groups"][0]
    elif change == "wrong-group":
        row["cold"][0][0] = 91
    elif change == "wrong-voter":
        row["cold"][0][1] = 7
    elif change == "missing-store":
        row["stopped"].pop()
    elif change == "duplicate-store":
        row["stopped"][0] = row["stopped"][1]
    elif change == "missing-index":
        row["cold"][0][2].pop("terms")
    elif change in ("count", "boolean", "float"):
        row["cold"][0][2]["profiles"] = {"count": 2, "boolean": True, "float": 1.0}[
            change
        ]
    elif change == "wrong-rotation":
        row["rotated"][0][1] = 5
    elif change == "missing-rotation":
        row["rotated"].clear()
    elif change == "partial-rotation":
        row["rotated"] = [[42, 6]]
    elif change == "reordered-rotation":
        row["rotation_checks"].reverse()
    elif change == "old-key-count":
        row["rotation_checks"][1]["envelopes"] = 3
    elif change == "offline-peer":
        row["rotation_checks"][2]["surviving"][0][1] = 5
    elif change == "missing-return":
        row["rotation_checks"][1]["reopened"].pop(0)
    elif change == "unexpected-rotation":
        row["rotated"].append(row["stopped"][0])
    elif change == "old-quorum":
        row["quorums"][1][0][2]["profiles"] = 2
    elif change == "missing-quorum":
        row["quorums"].pop()
    elif change == "quorum-order":
        row["quorums"].reverse()
    elif change in ("warm", "too-many"):
        row["restarts"] = 0 if change == "warm" else 5
    elif change == "unexpected-field":
        row["cold"][0][2]["document"] = "private"
    elif change == "suite":
        ET.SubElement(ET.SubElement(suite, "properties"), "property", prop.attrib)
    elif change == "storage-only":
        ET.SubElement(props, "property", name="index_storage_only", value="raft")
    else:
        assert change == "duplicate-field"
    value = json.dumps(row)
    if change == "duplicate-field":
        value = value.replace('"restarts": 2', '"restarts": 2, "restarts": 2')
    prop.set("value", value)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="mixed index recovery"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "expected,observed",
    [("quepaxa", "quepaxa-atomic"), ("quepaxa-atomic", "quepaxa")],
)
@pytest.mark.parametrize("stage", ["entire", "quorum"])
def test_quepaxa_merge_requires_the_same_outcome_after_rejoin(
    tmp_path, expected, observed, stage
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    name = f"{local.MIXED_MERGE}[{expected}]"
    suite = results(path, [name], volume=True)
    prop = suite.find("./testcase/properties/property[@name='mixed_index_recovery']")
    other = mixed_index_evidence(f"{local.MIXED_MERGE}[{observed}]")
    # Retain the right case label. A rollback keeps three groups while a
    # cutover moves both indexes to the receiver before the stale voter returns.
    row = json.loads(prop.get("value"))
    if stage == "quorum":
        row["quorums"] = other["quorums"]
    else:
        row = dict(other, case=row["case"])
    prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="mixed index recovery"):
        local.verify_results(path, matrix, selection=[name])


def test_guarded_quepaxa_merge_cannot_be_replaced_by_rollback(tmp_path):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    expected = local.expected_cases(matrix)
    name = "test_encrypted_mixed_merge.py::test_encrypted_mixed_merge_rejoin"
    assert f"{name}[quepaxa]" in expected
    assert f"{name}[quepaxa-atomic]" in expected
    results(path, expected - {f"{name}[quepaxa-atomic]"}, volume=True)
    with pytest.raises(ValueError, match="missing required tests.*quepaxa-atomic"):
        local.verify_results(path, matrix)
    replay = (
        "test_encrypted_mixed_merge.py::"
        "test_encrypted_guarded_merge_adoption_restarts[guarded_adoption]"
    )
    assert replay in expected
    results(path, expected - {replay}, volume=True)
    with pytest.raises(ValueError, match="missing required tests.*guarded_adoption"):
        local.verify_results(path, matrix)
    grants = "test_encrypted_merge_access.py::test_encrypted_guarded_merge_row_grants"
    assert grants in expected
    results(path, expected - {grants}, volume=True)
    with pytest.raises(
        ValueError, match="missing required tests.*guarded_merge_row_grants"
    ):
        local.verify_results(path, matrix)
    split = "test_encrypted_split_access.py::test_encrypted_split_row_grants"
    assert split in expected
    results(path, expected - {split}, volume=True)
    with pytest.raises(ValueError, match="missing required tests.*split_row_grants"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("suffix", ["", "-rejoin"])
def test_replica_recovery_requires_each_mixed_split_cut(tmp_path, backend, suffix):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    expected = local.expected_cases(matrix)
    case = (
        "test_encrypted_mixed_split.py::test_encrypted_mixed_split_cold_restart"
        f"[{backend}{suffix}]"
    )
    assert case in expected
    results(path, expected - {case}, volume=True)
    with pytest.raises(ValueError, match=f"missing required tests.*{backend}{suffix}"):
        local.verify_results(path, matrix)


def test_expiry_evidence_must_come_from_a_session_case(tmp_path):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    props = suite.find(
        "./testcase[@name='test_encrypted_quepaxa_metadata_sessions']/properties"
    )
    ET.SubElement(props, "property", name="session_expiry_probe", value="fresh")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="session expiry"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "backend,field,value",
    [
        ("raft", "second_poll_start_ns", "60000000000"),
        ("raft", "persistent_admitted_ns", "119999999999"),
        ("raft", "persistent_admitted_ns", "151000000001"),
        ("raft", "second_quota_denials", "0"),
        ("quepaxa", "quota_denials", "2"),
        ("quepaxa", "probe", "persistent"),
        ("quepaxa", "fresh_admitted_ns", "60000000000"),
    ],
)
def test_session_continuity_requires_both_intervals(tmp_path, backend, field, value):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.CONTINUITY_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = next(
        name for name, owner in local.CONTINUITY_CASES.items() if owner == backend
    )
    node = suite.find(
        f"./testcase[@name='{case}']/properties/property[@name='session_expiry_{field}']"
    )
    node.set("value", value)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="session expiry"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "focus, consensus",
    [(local.RAFT_DERIVED_FOCUS, "Raft"), (local.QUEPAXA_DERIVED_FOCUS, "QuePaxa")],
)
@pytest.mark.parametrize("change", ["missing", "duplicate", "wrong", "foreign"])
def test_derived_storage_evidence(tmp_path, change, focus, consensus):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    suite = results(path, local.expected_cases(matrix))
    properties = suite[0].find("properties")
    marker = properties.find("property")
    if change == "missing":
        properties.remove(marker)
    elif change == "duplicate":
        properties.append(marker)
    elif change == "foreign":
        marker.set(
            "name",
            "raft_derived_storage"
            if consensus == "QuePaxa"
            else "quepaxa_derived_storage",
        )
    else:
        marker.set("value", "unverified")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match=f"{consensus} storage evidence"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("change", ["missing", "duplicate", "wrong", "misplaced"])
def test_quepaxa_statement_grants_require_both_producers(tmp_path, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.QUEPAXA_DERIVED_FOCUS]
    names = sorted(local.QUEPAXA_STATEMENT_CASES)
    suite = results(path, names)
    local.verify_results(path, matrix, selection=names)
    props = suite[0].find("properties")
    marker = props.find("property[@name='quepaxa_statement_grants']")
    if change == "missing":
        props.remove(marker)
    elif change == "duplicate":
        props.append(marker)
    elif change == "wrong":
        marker.set("value", "only-sql")
    else:
        ET.SubElement(suite, "properties").append(marker)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="QuePaxa statement grant evidence"):
        local.verify_results(path, matrix, selection=names)


@pytest.mark.parametrize(
    "change", ["none", "missing", "wrong", "candidate", "replaced"]
)
@pytest.mark.parametrize("focus", local.RELEASE_FOCUSES)
def test_upgrade_binds_plaintext_release(tools, monkeypatch, change, focus):
    binary, old, _, pin = tools
    prefixes = ("ANTFLY_PRE_ENCRYPTION_LITE", "ANTFLY_RELEASED_RAFT")
    for prefix in prefixes:
        monkeypatch.setenv(f"{prefix}_BIN", "ambient")
        monkeypatch.setenv(f"{prefix}_SHA256", "ambient")
    monkeypatch.setenv("ANTFLY_RELEASED_LAKE_SHA256", "ambient")
    monkeypatch.setenv("ANTFLY_QUALIFY_MIXED_FORWARDING", "1")
    monkeypatch.setenv("ANTFLY_E2E_QUEPAXA", "1")

    invoke = local.subprocess.run

    def run(command, *, cwd=None, env, **kwargs):
        assert change in ("none", "replaced")
        assert "ANTFLY_RELEASED_LAKE_SHA256" not in env
        if command == [str(old), "--version"]:
            assert not any(key.startswith(prefixes) for key in env)
            return invoke(command, env=env, **kwargs)
        assert cwd == local.E2E
        assert env["ANTFLY_BIN"] == str(binary)
        writer = prefixes[0] if focus == local.LITE_UPGRADE_FOCUS else prefixes[1]
        assert {key: env[key] for key in env if key.startswith(prefixes)} == {
            f"{writer}_BIN": str(old),
            f"{writer}_SHA256": pin,
        }
        assert "ANTFLY_QUALIFY_MIXED_FORWARDING" not in env
        assert "ANTFLY_E2E_QUEPAXA" not in env
        volume = focus not in (local.AUTH_UPGRADE_FOCUS, local.DIRECTORY_UPGRADE_FOCUS)
        assert env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == ("1" if volume else None)
        matrix = local.FOCUSED[focus]
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        assert command[command.index(junit) + 1 :] == [
            f"{module}.py::{name}" for module, tests in matrix.items() for name in tests
        ]
        results(
            Path(junit.split("=", 1)[1]), local.expected_cases(matrix), volume=volume
        )
        if change == "replaced":
            old.write_bytes(b"different")

    monkeypatch.setattr(local.subprocess, "run", run)
    if change == "candidate":
        old.write_bytes(binary.read_bytes())
        pin = hashlib.sha256(binary.read_bytes()).hexdigest()
    elif change == "wrong":
        pin = "0" * 64
    elif change == "missing":
        pin = None
    if change != "none":
        with pytest.raises(ValueError, match="requires|pinned|copy|changed"):
            local.qualify_focused(binary, focus, released=old, released_sha256=pin)
        return
    report = local.qualify_focused(binary, focus, released=old, released_sha256=pin)
    assert report["sha256"]["released"] == pin
    assert report["released_cli_version"] == "0.3.12"
    if focus in (local.AUTH_UPGRADE_FOCUS, local.DIRECTORY_UPGRADE_FOCUS):
        assert "volume_recovery" not in report
        assert len(report["passed"]) == (
            4 if focus == local.DIRECTORY_UPGRADE_FOCUS else 1
        )
        return
    if focus == local.RESTORE_UPGRADE_FOCUS:
        assert report["volume_recovery"]["verified_cases"] == 2
        assert "verified_remounts" not in report["volume_recovery"]
        return
    if focus == local.ROLL_UPGRADE_FOCUS:
        assert report["volume_recovery"]["verified_cases"] == 32
        assert "verified_remounts" not in report["volume_recovery"]
        return
    if focus == local.TRANSFER_UPGRADE_FOCUS:
        assert report["volume_recovery"]["verified_cases"] == 16
        assert report["volume_recovery"]["verified_remounts"] == 16
        return
    if focus == local.LITE_UPGRADE_FOCUS:
        assert report["volume_recovery"]["verified_cases"] == 2
        assert report["volume_recovery"]["verified_remounts"] == 2
        assert report["released_lite_remounts"] == LITE_REMOUNTS
        return
    assert (
        report["volume_recovery"]["verified_cases"]
        == {
            local.STANDBY_UPGRADE_FOCUS: 2,
            local.INDEX_UPGRADE_FOCUS: 2,
            local.RAFT_UPGRADE_FOCUS: 4,
        }[focus]
    )
    assert report["volume_recovery"].get("verified_remounts", 0) == (
        2 if focus in (local.STANDBY_UPGRADE_FOCUS, local.INDEX_UPGRADE_FOCUS) else 0
    )


def test_released_lite_subset_only_counts_reopened_files(tools, monkeypatch):
    binary, writer, _, pin = tools
    focus = local.LITE_UPGRADE_FOCUS
    invoke = local.subprocess.run

    def run(command, **kwargs):
        if command == [str(writer), "--version"]:
            return invoke(command, **kwargs)
        junit = next(arg for arg in command if arg.startswith("--junitxml="))
        assert command[command.index(junit) + 1 :] == [name]
        results(Path(junit.split("=", 1)[1]), [name], volume=True)

    monkeypatch.setattr(local.subprocess, "run", run)
    for name in local.expected_cases(local.FOCUSED[focus]):
        report = local.qualify_focused(
            binary, focus, released=writer, released_sha256=pin, selection=[name]
        )
        assert report["passed"] == [name]
        assert report["volume_recovery"]["verified_cases"] == 1
        if name == local.LITE_EXPORT_CASE:
            assert report["volume_recovery"]["verified_remounts"] == 2
            assert report["released_lite_remounts"] == LITE_REMOUNTS
        else:
            assert "verified_remounts" not in report["volume_recovery"]
            assert "released_lite_remounts" not in report


@pytest.mark.parametrize(
    "fault", ["missing", "duplicate", "misplaced", "partial", "reused", "invalid"]
)
def test_released_lite_requires_both_cold_pins(tmp_path, fault):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.LITE_UPGRADE_FOCUS]
    suite = results(path, sorted(local.expected_cases(matrix)), volume=True)
    receipt = suite.find(".//property[@name='released_lite_remounts']")
    props = suite.find(".//property[@name='released_lite_remounts']/..")
    if fault == "missing":
        props.remove(receipt)
    elif fault == "duplicate":
        props.append(receipt)
    elif fault == "misplaced":
        suite[0].find("properties").append(receipt)
    else:
        pins = dict(LITE_REMOUNTS)
        if fault == "partial":
            del pins["source_sha256"]
        elif fault == "reused":
            pins["destination_sha256"] = pins["source_sha256"]
        else:
            pins["destination_sha256"] = 1
        receipt.set("value", json.dumps(pins))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="released Lite remount evidence"):
        local.verify_results(path, matrix)


def test_released_roll_reconciles_each_voter_and_route(tmp_path):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.ROLL_UPGRADE_FOCUS]
    cases = local.expected_cases(matrix)
    results(path, cases, volume=True)
    _, report = local.verify_results(path, matrix)
    assert report["released_rolls"] == {name: roll_evidence(name) for name in cases}
    for row in report["released_rolls"].values():
        assert row["cold_rows_per_voter"] == row["shards"] * 10
        assert row["plaintext_primaries"] == row["shards"] * 3
        assert row["rejected_rows_per_voter"] == sum(
            step["rejected"] for step in row["steps"]
        )


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "duplicate-key",
        "missing-step",
        "wrong-order",
        "wrong-leader",
        "late-admission",
        "wrong-ingress",
        "missing-rejection",
        "wrong-count",
        "unexpected-enrollment",
        "boolean",
    ],
)
def test_released_roll_subset_requires_complete_evidence(tmp_path, fault):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.ROLL_UPGRADE_FOCUS]
    name = f"test_backup_restore.py::{local.RELEASE_ROLL_TEST}[restarted-multi-data-first-document]"
    suite = results(path, [name], volume=True)
    _, report = local.verify_results(path, matrix, selection=[name])
    assert set(report["released_rolls"]) == {name}
    prop = suite[0].find("./properties/property[@name='released_roll']")
    props = suite[0].find("./properties/property[@name='released_roll']/..")
    if fault == "missing":
        props.remove(prop)
    elif fault == "duplicate":
        props.append(prop)
    elif fault == "duplicate-key":
        prop.set("value", '{"shards":3,' + prop.get("value")[1:])
    else:
        row = json.loads(prop.get("value"))
        steps = row["steps"]
        if fault == "missing-step":
            steps.pop()
        elif fault == "wrong-order":
            steps.reverse()
        elif fault == "wrong-leader":
            row["incumbents"]["data"] = 4
        elif fault == "late-admission":
            steps[3]["batches"] = 1
        elif fault == "wrong-ingress":
            steps[0]["ingress"] = steps[0]["leader"]
        elif fault == "missing-rejection":
            steps[2]["rejected"] = 0
        elif fault == "wrong-count":
            row["cold_rows_per_voter"] = 29
        elif fault == "unexpected-enrollment":
            row["plaintext_primaries"] = 8
        elif fault == "boolean":
            steps[-1]["batches"] = True
        prop.set("value", json.dumps(row))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="released roll evidence"):
        local.verify_results(path, matrix, selection=[name])


def test_controller_takeover_focus_matches_voter_capabilities():
    contract = local.migration
    cases = local.expected_cases(local.FOCUSED[contract.TAKEOVER_FOCUS])
    assert sorted(cases) == collected_cases("test_replica_takeover.py")
    assert cases == contract.TAKEOVER_NODES.keys()
    assert set(contract.TAKEOVER_NODES.values()) == {
        (backend, mode)
        for backend in ("raft", "quepaxa")
        for mode in ("document", "relational")
    }
    assert all(
        contract.VOTERS <= contract.CAPABILITIES[backend]
        for backend, _ in contract.TAKEOVER_NODES.values()
    )
    assert cases.isdisjoint(contract.NODES)
    assert cases <= local.VOLUME_ONLY_CASES


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "extra",
        "duplicate",
        "alias",
        "misplaced",
        "swapped",
        "unknown",
        "duplicate-key",
    ],
)
def test_controller_takeover_rejects_unattributed_receipts(tmp_path, fault):
    matrix = local.FOCUSED[local.migration.TAKEOVER_FOCUS]
    cases = sorted(local.migration.TAKEOVER_NODES)
    path = tmp_path / "takeover.xml"
    suite = results(path, cases[:2], volume=True)
    first, second = suite.findall(".//property[@name='replica_takeover']")
    properties = suite.find("./testcase/properties")
    if fault == "missing":
        properties.remove(first)
    elif fault == "extra":
        suite = results(path, cases, volume=True)
    elif fault == "duplicate":
        properties.append(first)
    elif fault == "alias":
        ET.SubElement(properties, "property", name="replica_takeover.extra", value="{}")
    elif fault == "misplaced":
        ET.SubElement(suite, "properties").append(first)
    elif fault == "swapped":
        first.set("value", second.get("value"))
    elif fault == "unknown":
        first.set("value", json.dumps({**takeover_evidence(cases[0]), "other": True}))
    else:
        first.set("value", '{"published_tables":1,' + first.get("value")[1:])
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError):
        local.verify_results(path, matrix, selection=cases[:2])


@pytest.mark.parametrize(
    "field,invalid",
    [
        ("backend", "hot_standby"),
        ("mode", "unknown"),
        ("initial", [0, 1, 1]),
        ("initial", [True, 1, 1]),
        ("initial", [1, 0, 1]),
        ("initial", [1, 1, 0]),
        ("successor", [4, 4, 2]),
        ("successor", [1, 4, 2]),
        ("successor", [3, 3, 2]),
        ("successor", [3, 4, 1]),
        ("successor", [3, 4, 2**64]),
        ("successor", [3, 4]),
        ("job_id", "01"),
        ("job_id", "0"),
        ("job_id", 123),
        ("job_id", str(2**63)),
        ("published_tables", True),
        ("published_tables", 2),
        ("cold_recovery", 1),
        ("cold_recovery", False),
        ("plan_sha256", "0" * 64),
        ("table_manifest_sha256", hashlib.sha256(b"").hexdigest()),
        ("placement_sha256", "G" * 64),
    ],
)
def test_controller_takeover_rejects_partial_or_inconsistent_job(
    tmp_path, field, invalid
):
    matrix = local.FOCUSED[local.migration.TAKEOVER_FOCUS]
    path = tmp_path / "takeover.xml"
    for node in local.migration.TAKEOVER_NODES:
        suite = results(path, [node], volume=True)
        prop = suite.find(".//property[@name='replica_takeover']")
        receipt = takeover_evidence(node)
        del receipt[field]
        for observation in (receipt, {**receipt, field: invalid}):
            prop.set("value", json.dumps(observation))
            ET.ElementTree(suite).write(path)
            with pytest.raises(ValueError):
                local.verify_results(path, matrix, selection=[node])


@pytest.mark.parametrize(
    "field", ["plan_sha256", "job_id", "placement_sha256", "table_manifest_sha256"]
)
def test_controller_takeover_rejects_reused_identities(tmp_path, field):
    matrix = local.FOCUSED[local.migration.TAKEOVER_FOCUS]
    path = tmp_path / "takeover.xml"
    nodes = sorted(local.migration.TAKEOVER_NODES)
    suite = results(path, nodes, volume=True)
    first = suite.find(".//property[@name='replica_takeover']")
    receipt = takeover_evidence(nodes[0])
    receipt[field] = takeover_evidence(nodes[-1])[field]
    first.set("value", json.dumps(receipt))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="reused controller takeover"):
        local.verify_results(path, matrix)


def test_catalog_rebuild_inventory_matches_pytest_collection():
    matrix = local.FOCUSED[local.COMPACTED_CATALOG_FOCUS]
    assert local.expected_cases(matrix) == {
        local.COMPACTED_CATALOG_CASE,
        quepaxa_qualification.REBUILD_CASE,
    }
    assert collected_cases(f"{quepaxa_qualification.REBUILD_MODULE}.py") == [
        quepaxa_qualification.REBUILD_CASE
    ]


def test_encryption_contract_matches_current_writers_and_released_backends():
    matrix = local.FOCUSED[local.migration.FOCUS]
    cases = local.expected_cases(matrix)
    assert sorted(cases) == collected_cases("test_encryption_qualification.py")
    assert cases == local.migration.NODES.keys()
    assert cases <= local.VOLUME_ONLY_CASES
    assert set(local.migration.NODES.values()) == {
        (backend, mode)
        for backend in ("raft", "quepaxa", "hot_standby")
        for mode in ("document", "relational")
    }
    for focus in local.RELEASE_FOCUSES:
        released = local.expected_cases(local.FOCUSED[focus])
        assert released and not released.intersection(cases)
        assert not any("quepaxa" in node for node in released)
    for focus in (
        local.RAFT_UPGRADE_FOCUS,
        local.ROLL_UPGRADE_FOCUS,
        local.RESTORE_UPGRADE_FOCUS,
        local.INDEX_UPGRADE_FOCUS,
        local.TRANSFER_UPGRADE_FOCUS,
    ):
        assert all(
            "plaintext_raft" in node
            for node in local.expected_cases(local.FOCUSED[focus])
        )
    # Pin the v0.3.12 fixture dimensions independently of both the runner's
    # inventory and the pytest decorators. Only Raft has a released indexed drill.
    modes = ("document", "relational")
    upgrades = {
        local.RAFT_UPGRADE_FOCUS: (
            "test_backup_restore.py::test_released_plaintext_raft_verifier_upgrade",
            [
                f"{order}-{mode}"
                for order in ("metadata-first", "data-first")
                for mode in modes
            ],
        ),
        local.INDEX_UPGRADE_FOCUS: (
            "test_backup_restore.py::test_released_plaintext_raft_indexed_recovery",
            [f"raft-{mode}" for mode in modes],
        ),
        local.STANDBY_UPGRADE_FOCUS: (
            "test_standby.py::test_released_plaintext_standby_verifier_upgrade",
            modes,
        ),
    }
    expected = set()
    selectors = []
    for focus, (selector, variants) in upgrades.items():
        assert focus in local.RELEASE_VOLUME_FOCUSES
        declared = local.expected_cases(local.FOCUSED[focus])
        assert declared == {f"{selector}[{variant}]" for variant in variants}
        selectors.append(selector)
        expected.update(declared)
    assert collected_ids(*selectors) == sorted(expected)


@pytest.mark.parametrize("node", sorted(local.migration.NODES))
def test_encryption_contract_binds_every_public_reader_transition(node):
    report = migration_evidence(node)
    backend, _ = local.migration.NODES[node]
    standby = backend == "hot_standby"
    steps = {"reader_rewrap"} | (
        {"reader_replay", "reader_fencing"} if standby else {"reader_rejoin"}
    )
    observations = report["observations"]
    assert steps == {key for key in observations if key.startswith("reader_")}
    assert local.migration.validate(node, report) == report
    for version in (2, 5):
        with pytest.raises(ValueError):
            local.migration.validate(node, report | {"version": version})

    def reject(step, fields):
        altered = report | {"observations": observations | {step: fields}}
        with pytest.raises(ValueError):
            local.migration.validate(node, altered)

    for step in steps:
        valid = observations[step]
        reject(step, valid | {"remote_snapshot": "forbidden"})
        reject(step, valid | {"backup_sha256": "f" * 64})
        for name, value in valid.items():
            missing = valid.copy()
            del missing[name]
            reject(step, missing)
            if type(value) is int:
                reject(step, valid | {name: True})
                reject(step, valid | {name: float(value)})
                reject(step, valid | {name: value + 1})
            elif name.endswith("_sha256"):
                reject(step, valid | {name: "0" * 64})
                if name.endswith("fresh_page_sha256"):
                    # Fresh controls have independent nonces. None can be
                    # the old page, even if its rows would otherwise match.
                    reject(step, valid | {name: valid["page_sha256"]})
                else:
                    reject(step, valid | {name: "e" * 64})
        for other in local.migration.NODES:
            if other != node:
                source = migration_evidence(other)["observations"]
                if step in source:
                    reject(step, source[step])
    if standby:
        # Two internally consistent page reads must still use the original
        # token and tail, with the same token rejected after promotion.
        resumed = observations["reader_rewrap"]
        reject("reader_replay", resumed)
        reject(
            "reader_rewrap",
            resumed | {"expected_sha256": "a" * 64, "resumed_sha256": "a" * 64},
        )
    else:
        for step in steps:
            cut = observations[step]
            # A stale read after release cannot validate a successful switch.
            reject(
                step,
                cut
                | {
                    "fresh_sha256": cut["before_sha256"],
                    "released_sha256": cut["before_sha256"],
                },
            )


@pytest.mark.parametrize("node", sorted(local.migration.NODES))
def test_encryption_contract_binds_key_action_to_archive_and_mode(node):
    for field in ("operation", "data_key_rotated"):
        report = migration_evidence(node)
        handoff = report["observations"]["archive_handoff"]
        if field == "operation":
            handoff[field] = "rewrap" if handoff[field] == "rotate" else "rotate"
        else:
            handoff[field] = not handoff[field]
        with pytest.raises(ValueError, match=f"archive_handoff.{field}"):
            local.migration.validate(node, report)


@pytest.mark.parametrize("node", sorted(local.migration.NODES))
def test_encryption_contract_requires_an_independent_archive_successor(node):
    report = migration_evidence(node)
    handoff = report["observations"]["archive_handoff"]
    handoff["source_sha256"] = handoff["destination_sha256"]
    with pytest.raises(ValueError):
        local.migration.validate(node, report)


def test_focused_migration_reports_reject_reused_archive_across_selected_cases(
    tmp_path,
):
    matrix = local.FOCUSED[local.migration.FOCUS]
    path = tmp_path / "results.xml"
    nodes = sorted(local.migration.NODES)[::2]
    suite = results(path, nodes, volume=True)
    local.verify_results(path, matrix, selection=nodes)
    props = suite.findall(".//property[@name='encryption_migration']")
    prior = json.loads(props[0].get("value"))
    second = json.loads(props[1].get("value"))
    second["observations"]["archive_handoff"]["source_sha256"] = prior["observations"][
        "backup"
    ]["sha256"]
    props[1].set("value", json.dumps(second))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="reused migration archive"):
        local.verify_results(path, matrix, selection=nodes)


@pytest.mark.parametrize("node", sorted(local.migration.NODES))
def test_encryption_contract_requires_every_matching_capability(node, tmp_path):
    matrix = local.FOCUSED[local.migration.FOCUS]
    path = tmp_path / "result.xml"
    suite = results(path, [node], volume=True)
    _, timings = local.verify_results(path, matrix, selection=[node])
    expected = migration_evidence(node)
    assert timings["encryption_migrations"] == {node: expected}
    prop = suite.find(".//property[@name='encryption_migration']")
    for missing in expected["observations"]:
        row = migration_evidence(node)
        del row["observations"][missing]
        prop.set("value", json.dumps(row))
        ET.ElementTree(suite).write(path)
        with pytest.raises(ValueError, match="missing encryption observations"):
            local.verify_results(path, matrix, selection=[node])
    for other in local.migration.NODES:
        if node != other:
            with pytest.raises(ValueError):
                local.migration.validate(node, migration_evidence(other))
    prop.set("value", json.dumps(expected))
    suite.find(".//testcase/properties").append(prop)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="encryption migration"):
        local.verify_results(path, matrix, selection=[node])


@pytest.mark.parametrize(
    "step,field,value",
    [
        ("interruption", "job_id", "131"),
        ("resume", "job_id", "131"),
        ("resume", "attempt_id", True),
        ("cancellation", "published_tables", 1),
        ("restore", "wrong_key_rejected", False),
        ("backup", "cipher", "plaintext"),
        ("archive_handoff", "operation", "copy"),
        ("archive_handoff", "data_key_rotated", 1),
        ("archive_handoff", "destination_sha256", "7" * 64),
        ("archive_handoff", "successor_only", False),
        ("archive_handoff", "source_retained", False),
        ("archive_handoff", "key_retirement_authorized", True),
        ("enrollment", "method", "rewrap"),
        ("enrollment", "scope", "archive"),
        ("enrollment", "stores", 0),
        ("indexes", "rows", 0),
        ("retained", "dependencies", 0),
        ("rejoin", "node", 6),
        ("rejoin", "missed", 0),
        ("rejoin", "rows", 4),
        ("rejoin", "indexed_rows", 7),
        ("rejoin", "local_index_groups", 2),
        ("rejoin", "missed_indexed", 2),
        ("rejoin", "index_name", "stale"),
        ("rejoin", "retired_body_absent", False),
        ("rejoin", "sha256", "f" * 64),
        ("replacement", "stores", 13),
        ("replacement", "indexed_rows", 4),
        ("replacement", "local_index_groups", 1),
        ("replacement", "index_name", "stale"),
        ("replacement", "departing", 7),
        ("replacement", "sha256", "0" * 64),
        ("restart", "indexed_rows", 3),
        ("restart", "index_name", "stale"),
        ("restart", "retired_body_absent", False),
        ("replay", "rewritten_rows", 0),
        ("checkpoints", "priming_rows", 4),
        ("cancelled_owners", "assignments", 8),
        ("cancelled_owners", "revision", 0),
        ("cancelled_owners", "plan_blake3", "0" * 64),
        ("rewrap", "scope", "archive"),
        ("rewrap", "store_ids_sha256", "c" * 64),
        ("rewrap", "cancelled_stores", 1),
        ("retirement", "blocked_before_rewrap", 27),
        ("replacement", "groups", 1),
        ("retirement", "verified_copies", 6),
        ("acknowledgement", "lsn", 4),
        ("acknowledgement", "inserted", 1),
        ("acknowledgement", "sync_mode", "local"),
        ("rewrap", "standby_successor", "metadata-primary"),
        ("independent_keys", "standby_scope_id", "0" * 32),
        ("fencing", "fence_sha256", "0" * 64),
        ("promotion", "epoch", 2),
        ("archives", "sha256", "e" * 64),
        ("retirement", "omitted_seeds_rejected", False),
        ("retirement", "live_key_reference", "metadata"),
        ("retirement", "live_key_status", "retirement_dependency"),
        ("restart", "durable_lsn", 5),
    ],
)
def test_encryption_contract_rejects_inconsistent_receipts(step, field, value):
    tested = 0
    for node in local.migration.NODES:
        report = migration_evidence(node)
        facts = report["observations"].get(step)
        if facts and field in facts:
            tested += 1
            facts[field] = value
            with pytest.raises(ValueError):
                local.migration.validate(node, report)
    assert tested


@pytest.mark.parametrize("node", local.migration.NODES)
def test_encryption_contract_requires_exact_index_scope(node):
    backend, _ = local.migration.NODES[node]
    if backend == "hot_standby":
        fields = [
            ("acknowledgement", "inserted"),
            ("replay", "rewritten_rows"),
            ("restart", "index_name"),
            ("restart", "retired_body_absent"),
        ]
    else:
        fields = [(step, "local_index_groups") for step in ("replacement", "rejoin")]
        report = migration_evidence(node)
        for step, field in fields:
            report["observations"][step][field] = 0
        with pytest.raises(ValueError):
            local.migration.validate(node, report)
    for step, field in fields:
        report = migration_evidence(node)
        del report["observations"][step][field]
        with pytest.raises(ValueError):
            local.migration.validate(node, report)


def test_recovery_qualification_keeps_the_original_consensus_backend():
    assert set(local.TENANT_STORAGE_ROUTES.values()) == {
        ("raft", "raft"),
        ("quepaxa", "quepaxa"),
    }
    assert {
        profile["backend"] for profile in local.RELEASE_TRANSFER_CASES.values()
    } == {"raft"}
    indexed = local.expected_cases(local.FOCUSED[local.INDEX_UPGRADE_FOCUS])
    assert indexed == {
        f"test_backup_restore.py::test_released_plaintext_raft_indexed_recovery[raft-{kind}]"
        for kind in ("document", "relational")
    }
    assert indexed <= local.ARCHIVE_REMOUNT_CASES
    replica = local.expected_cases(local.FOCUSED[local.REPLICA_FOCUS])
    assert replica & local.ARCHIVE_REMOUNT_CASES == {
        f"test_backup_restore.py::test_encrypted_{case}"
        for kind in ("document", "relational")
        for case in (
            f"replica_handoff[{kind}-raft]",
            f"replica_handoff[{kind}-quepaxa]",
            f"lost_volume_recovery[raft-{kind}]",
            f"lost_volume_recovery[quepaxa-restore-{kind}]",
        )
    }
    for focus, stale in [
        (
            local.TRANSFER_UPGRADE_FOCUS,
            "test_backup_restore.py::test_released_plaintext_raft_rolling_encrypted_transfer[data-first-quepaxa-document]",
        ),
        (
            local.REPLICA_FOCUS,
            "test_backup_restore.py::test_encrypted_replica_handoff[document-raft-quepaxa]",
        ),
        (
            local.REPLICA_FOCUS,
            "test_backup_restore.py::test_encrypted_replica_handoff[document-quepaxa-raft]",
        ),
        (
            local.TENANT_STORAGE_FOCUS,
            "test_tenant_failover.py::test_protected_tenant_streamed_snapshot[raft-to-quepaxa]",
        ),
    ]:
        with pytest.raises(ValueError):
            local.selected_cases(local.FOCUSED[focus], [stale])


@pytest.mark.parametrize(
    "focus", (local.LITE_UPGRADE_FOCUS, local.INDEX_UPGRADE_FOCUS, local.REPLICA_FOCUS)
)
def test_selected_same_backend_restore_requires_destination_remount(tmp_path, focus):
    matrix = local.FOCUSED[focus]
    path = tmp_path / "results.xml"
    for name in sorted(local.expected_cases(matrix) & local.ARCHIVE_REMOUNT_CASES):
        suite = results(path, [name], volume=True)
        local.verify_results(path, matrix, selection=[name])
        properties, marker = volume_evidence(suite[0])
        assert marker.get("name") == "encrypted_archive_destination_remount"
        # A generic encrypted volume, or a receipt from another fixture,
        # cannot qualify a cold destination on a one-case rerun.
        for replacement in (
            "encrypted_checkpoint_volume",
            "encrypted_migration_remount",
        ):
            marker.set("name", replacement)
            ET.ElementTree(suite).write(path)
            with pytest.raises(ValueError, match="encrypted volume evidence"):
                local.verify_results(path, matrix, selection=[name])
        properties.remove(marker)
        ET.ElementTree(suite).write(path)
        with pytest.raises(ValueError, match="encrypted volume evidence"):
            local.verify_results(path, matrix, selection=[name])


def test_released_transfer_reconciles_cold_roster_and_rows(tmp_path):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.TRANSFER_UPGRADE_FOCUS]
    cases = local.expected_cases(matrix)
    results(path, cases, volume=True)
    _, report = local.verify_results(path, matrix)
    receipts = report["released_transfers"]
    assert set(receipts) == cases
    rolling = [r for r in receipts.values() if r["roll_order"] != "direct"]
    assert len(rolling) == 8
    for row in rolling:
        assert (row["plaintext_primaries"], row["cold_rows_per_voter"]) == {
            "document": (18, 34),
            "relational": (9, 31),
        }[row["storage_mode"]]
    for row in receipts.values():
        if row["roll_order"] == "direct":
            assert row["plaintext_primaries"] == 3 * row["shards"]
    assert {r["verified_data_stores"] for r in rolling} == {42}
    for row in rolling:
        assert row["rejected_rows_per_voter"] == (
            9 if row["roll_order"] == "data-first" else 6
        )
    assert {
        (
            r["backup_format"],
            r["protection"],
            r["verified_data_stores"],
            r["cold_rows_per_voter"],
        )
        for r in receipts.values()
        if r["roll_order"] == "direct"
    } == {
        ("native", "primary", 9, 2),
        ("native", "transfer", 18, 2),
        ("encrypted-portable", "primary", 21, 4),
        ("encrypted-portable", "transfer", 42, 4),
    }


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "duplicate-key",
        {"backend": "quepaxa"},
        {"roll_order": "metadata-first"},
        {"protection": "primary"},
        {"backup_format": "native"},
        {"plaintext_primaries": 3},
        {"plaintext_primaries": 9},  # Omits every control-table replica.
        {"cold_rows_per_voter": "private sentinel"},
        {"cold_rows_per_voter": 2**64},
        {"unexpected": "private sentinel"},
        {"verified_data_stores": 21},
        {"unchanged_envelopes": 41},
        {"restarted_processes": 3},
        {"cold_rows_per_voter": 30},
        {"cold_rows_per_voter": 31},  # Drops the untouched v0.3.12 rows.
        {"cold_rows_per_voter": 37},  # Counts both originals despite the upsert.
        {"rejected_rows_per_voter": 6},
        {"shards": 3.0},
    ],
)
def test_released_transfer_subset_requires_exact_evidence(tmp_path, fault):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.TRANSFER_UPGRADE_FOCUS]
    name = (
        "test_backup_restore.py::test_released_plaintext_raft_rolling_encrypted_transfer"
        "[data-first-raft-document]"
    )
    suite = results(path, [name], volume=True)
    _, report = local.verify_results(path, matrix, selection=[name])
    assert set(report["released_transfers"]) == {name}
    prop = suite[0].find("./properties/property[@name='released_transfer']")
    props = suite[0].find("./properties/property[@name='released_transfer']/..")
    if fault == "missing":
        props.remove(prop)
    elif fault == "duplicate":
        props.append(prop)
    elif fault == "duplicate-key":
        prop.set("value", '{"shards":3,' + prop.get("value")[1:])
    else:
        prop.set("value", json.dumps(json.loads(prop.get("value")) | fault))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="released transfer evidence") as error:
        local.verify_results(path, matrix, selection=[name])
    assert "private sentinel" not in str(error.value)
    assert str(2**64) not in str(error.value)
    if fault == {"plaintext_primaries": 9}:
        assert "plaintext_primaries expected 18, observed 9" in str(error.value)


@pytest.mark.parametrize(
    "values",
    [[], ["raft:1:2:6"] * 2, ["quepaxa:1:2:6"], ["raft:1:1:6"], ["raft:1:2:5"]],
)
def test_commit_disconnect_requires_new_owner_and_all_catalog_keys(tmp_path, values):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    _, report = local.verify_results(path, matrix)
    assert set(report["commit_disconnect"]) == {"raft", "quepaxa"}
    props = suite.find(
        "./testcase[@name='test_encrypted_commit_disconnect_cold_receipt[raft]']/properties"
    )
    props.clear()
    for value in values:
        ET.SubElement(props, "property", name="commit_disconnect", value=value)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="commit disconnect"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "evidence",
    [
        None,
        "[]",
        "[[1,15],[1,26],[2,48]]",
        "[[1,15],[2,15],[3,48]]",
        "[[true,15],[2,26],[3,48]]",
        "[[1,15],[2,26],[3,18446744073709551616]]",
    ],
)
@pytest.mark.parametrize("backend", ["Raft", "QuePaxa"])
def test_replica_report_requires_distinct_rolling_voters_and_advancing_cuts(
    tmp_path, evidence, backend
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REPLICA_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    _, report = local.verify_results(path, matrix)
    key = f"{backend.lower()}_catalog_rotation"
    assert report[key][-1] == {"voter": 2, "applied_through": 48}
    props = suite.find(
        f"./testcase[@name='test_encrypted_{backend.lower()}_rolling_catalog_rotation']/properties"
    )
    props.clear()
    if evidence is not None:
        ET.SubElement(props, "property", name=key, value=evidence)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match=f"{backend} catalog rotation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "misplaced",
        "duplicate",
        "order",
        "wrong-cold",
        "no-rewrap",
        "reused",
        "selector",
        "late",
        "later-commit",
        "zero",
        "unknown",
        "bool",
        "duplicate-field",
    ],
)
def test_catalog_snapshot_recovery_requires_distinct_verified_cuts(tmp_path, fault):
    path = tmp_path / "catalog.xml"
    matrix = local.FOCUSED[local.COMPACTED_CATALOG_FOCUS]
    assert local.expected_cases(matrix) == {
        local.COMPACTED_CATALOG_CASE,
        quepaxa_qualification.REBUILD_CASE,
    }
    suite = results(path, local.expected_cases(matrix), volume=True)
    _, report = local.verify_results(path, matrix)
    assert report[local.CATALOG_SNAPSHOTS] == catalog_snapshot_evidence()
    prop = suite.find(f".//property[@name='{local.CATALOG_SNAPSHOTS}']")
    values = json.loads(prop.get("value"))
    if fault == "missing":
        prop.set("name", "unused")
    elif fault == "misplaced":
        ET.SubElement(suite, "property", **prop.attrib)
    elif fault == "duplicate":
        ET.SubElement(suite.find("testcase/properties"), "property", **prop.attrib)
    elif fault == "order":
        values.reverse()
    elif fault == "wrong-cold":
        values[0]["cold_receipt_sha256"] = values[1]["receipt_sha256"]
    elif fault == "no-rewrap":
        values[0]["package_sha256"] = values[0]["source_sha256"]
    elif fault == "reused":
        values[0]["generation_id"] = values[2]["generation_id"]
    elif fault == "selector":
        values[2]["selector_sha256"] = values[1]["selector_sha256"]
    elif fault == "late":
        values[0].update(snapshot_index=16, cut_index=17)
    elif fault == "later-commit":
        # The image at 12 fits, but the WAL committed through 16 before
        # stopping. Its returning voter must cover more than the image.
        values[0]["cut_index"] = 16
    elif fault == "zero":
        values[1]["cut_index"] = 0
    elif fault == "unknown":
        values[1]["path"] = "unapproved"
    elif fault == "bool":
        values[1]["voter"] = True
    raw = json.dumps(values)
    if fault == "duplicate-field":
        raw = raw.replace('{"voter":', '{"voter": 3, "voter":', 1)
    prop.set("value", raw)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("route", local.TENANT_STORAGE_ROUTES)
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "repeat",
        "wrong_backend",
        "count",
        "remount",
        "readback",
        "migration",
        "catalog",
        "missing_auth",
        "partial_auth",
    ],
)
def test_protected_tenant_requires_authenticated_stores(tmp_path, route, fault):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.TENANT_STORAGE_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    source, backend = local.TENANT_STORAGE_ROUTES[route]
    case = next(c for c in suite if c.get("name").endswith(f"[{route}]"))
    node = case.find(f".//property[@name='tenant_cold_target_{backend}_stores']")
    if fault == "missing":
        node.set("name", "unrelated")
    elif fault == "repeat":
        node.set("name", f"tenant_cold_source_{source}_stores")
    elif fault == "wrong_backend":
        other = "raft" if backend == "quepaxa" else "quepaxa"
        node.set("name", f"tenant_cold_target_{other}_stores")
    elif fault == "count":
        node.set("value", "41")
    elif fault == "catalog":
        case.find(
            f".//property[@name='tenant_cold_source_{source}_catalog_stores']"
        ).set("value", "5")
    elif fault == "missing_auth":
        props = case.find("properties")
        props.remove(
            props.find(f"./property[@name='tenant_cold_source_{source}_auth_stores']")
        )
    elif fault == "partial_auth":
        case.find(f".//property[@name='tenant_cold_target_{backend}_auth_stores']").set(
            "value", "5"
        )
    else:
        field = {
            "remount": "remounts",
            "readback": "readback_rows",
            "migration": "migrated_base_rows",
        }[fault]
        case.find(f".//property[@name='tenant_cold_{field}']").set("value", "1")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("route", local.TENANT_STORAGE_ROUTES)
@pytest.mark.parametrize(
    "field",
    [
        "remounts",
        "archive_remounts",
        "source_detached",
        "rewrapped_primary_stores",
        "verified_successor_envelopes",
    ],
)
@pytest.mark.parametrize("fault", ["missing", "duplicate", "wrong"])
def test_mounted_tenant_requires_detach_evidence(tmp_path, route, field, fault):
    path = tmp_path / "mounted.xml"
    matrix = local.FOCUSED[local.TENANT_VOLUME_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    case = next(c for c in suite if c.get("name").endswith(f"[{route}]"))
    properties = case.find("properties")
    marker = properties.find(f"property[@name='tenant_cold_{field}']")
    if fault == "missing":
        properties.remove(marker)
    elif fault == "duplicate":
        properties.append(marker)
    else:
        marker.set("value", "1" if field == "archive_remounts" else "0")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("field", ["admitted_members", "admitted_end_after"])
@pytest.mark.parametrize("fault", ["missing", "duplicate", "standalone"])
def test_chain_receipt_requires_both_inputs_at_terminal_cursor(tmp_path, field, fault):
    path = tmp_path / "chain.xml"
    matrix = local.FOCUSED[local.TENANT_CHAIN_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    properties = suite[0].find("properties")
    marker = properties.find(f"property[@name='tenant_cold_{field}']")
    if fault == "missing":
        properties.remove(marker)
    elif fault == "duplicate":
        properties.append(marker)
    else:
        marker.set("value", "1")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize("generation", ["chain", "merged", "rotated"])
@pytest.mark.parametrize("field", local.TENANT_FLEET_FIELDS)
@pytest.mark.parametrize("fault", ["missing", "changed", "duplicate"])
def test_tenant_fleet_requires_each_observation(
    tmp_path, backend, generation, field, fault
):
    path = tmp_path / "results.xml"
    matrix = local.FOCUSED[local.TENANT_FLEET_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(item for item in suite if item.get("name").endswith(f"[{backend}]"))
    props = case.find("properties")
    node = props.find(f"property[@name='tenant_cold_{generation}_{field}']")
    if fault == "missing":
        props.remove(node)
    elif fault == "changed":
        if field in ("source_backend", "target_backend"):
            node.set("value", "raft" if backend == "quepaxa" else "quepaxa")
        else:
            node.set("value", str(int(node.get("value")) + 1))
    else:
        ET.SubElement(props, "property", node.attrib)
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="tenant measurement"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("variant", sorted(local.ISSUER_VARIANTS))
@pytest.mark.parametrize(
    "change",
    ["missing", "extra", "wrong-policy", "swapped", "wrong-offer", "wrong-kind"],
)
def test_issuer_evidence_binds_route_policy_and_rotation(tmp_path, variant, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.ISSUER_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(item for item in suite if item.get("name").endswith(f"[{variant}]"))
    props = case.find("properties")
    last = props[-1]
    if change == "missing":
        props.remove(last)
    elif change == "extra":
        props.append(last)
    elif change == "wrong-kind":
        last.set(
            "name",
            "issuer_rejection"
            if last.get("name") == "issuer_session"
            else "issuer_session",
        )
    elif change == "swapped":
        other = next(item for item in suite if item is not case)
        last.set("value", other.find("properties")[0].get("value"))
    else:
        _, policy, group, _, _ = local.ISSUER_VARIANTS[variant]
        last.set(
            "value",
            last.get("value").replace(
                policy if change == "wrong-policy" else group, "unknown"
            ),
        )
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="issuer"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("mode", ["direct", "discovery"])
def test_issuer_rejects_replayed_initial_download(tmp_path, mode):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.ISSUER_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(item for item in suite if item.get("name").endswith(f"[strict-{mode}]"))
    props = case.find("properties")
    props[-1].set("value", props[len(props) // 2 - 1].get("value"))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid issuer session"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "variant,field,replacement",
    [
        ("strict-discovery", "TLS 1.3", "TLS 1.2"),
        ("strict-direct", "TLS_AES_128_GCM_SHA256", "unknown"),
        ("default-discovery", "GET jwks", "GET discovery"),
        ("mlkem1024-direct", "GET jwks", "POST jwks"),
        ("classical-cert-direct", "signature", "group"),
        ("strict-smaller-discovery", "group", "signature"),
    ],
)
def test_issuer_rejects_wrong_handshake_or_http_evidence(
    tmp_path, variant, field, replacement
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.ISSUER_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(item for item in suite if item.get("name").endswith(f"[{variant}]"))
    final = case.find("properties")[-1]
    value = final.get("value")
    assert field in value
    final.set("value", value.replace(field, replacement))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="issuer"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "focus,scenario,step,statuses",
    [
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "remote_document_grant_revocation[raft]",
            "point-filter",
            [403, 404, 200, 200],
        ),
        *(
            (
                local.REMOTE_DOCUMENT_FOCUS,
                f"remote_document_grant_revocation[{backend}]",
                step,
                statuses,
            )
            for backend in ("raft", "quepaxa")
            for mode in ("document", "relational")
            for step, statuses in (
                (f"remote-sql-{mode}", [200, 403, 200, 403, 401, 200]),
                (f"remote-sql-same-key-{mode}", [200, 201, 200, 200]),
            )
        ),
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "remote_document_grant_revocation[quepaxa]",
            "ranked-filter",
            [403, 200, 200],
        ),
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "remote_document_grant_revocation[raft]",
            "graph-filter",
            [403, 200, 200],
        ),
        (
            local.REMOTE_DOCUMENT_FOCUS,
            "remote_document_grant_revocation[quepaxa]",
            "embedding-filter",
            [403, 200, 200],
        ),
        *(
            (
                focus,
                f"default_text_rechecks_generated_chunk_source_grants[{backend}]",
                f"default-text-{phase}",
                statuses,
            )
            for focus, backend in (
                (local.RAFT_DERIVED_FOCUS, "encrypted-raft"),
                (local.QUEPAXA_DERIVED_FOCUS, "encrypted-quepaxa"),
            )
            for phase, statuses in (
                ("initial", [200] * 8),
                ("filtered", [200] + [403] * 7),
                ("unfiltered", [200] * 8),
                ("revoked", [200] + [403] * 7),
                ("cold-revoked", [200] + [403] * 7),
                ("regranted", [200] * 8),
            )
        ),
        *(
            (
                focus,
                f"implicit_asset_rechecks_generated_answer_grants[{backend}]",
                step,
                statuses,
            )
            for focus, backend in (
                (local.RAFT_DERIVED_FOCUS, "encrypted-raft"),
                (local.QUEPAXA_DERIVED_FOCUS, "encrypted-quepaxa"),
            )
            for step, statuses in (
                ("generation", [403, 200]),
                ("generation-key", [403, 401]),
                ("generation-stream-key", [200, 401]),
            )
        ),
        (
            local.RAFT_DERIVED_FOCUS,
            "shuffle_join_rechecks_right_row_grants[encrypted-raft]",
            "shuffle-left",
            [403, 200, 200],
        ),
        (
            local.RAFT_DERIVED_FOCUS,
            "shuffle_join_rechecks_right_row_grants[encrypted-raft]",
            "shuffle-key",
            [403, 401],
        ),
        (
            local.RAFT_DERIVED_FOCUS,
            "shuffle_join_rechecks_right_row_grants[encrypted-raft]",
            "shuffle-generation",
            [403, 200, 200, 200],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "shuffle_join_rechecks_right_row_grants[encrypted-quepaxa]",
            "shuffle-regrant",
            [403],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "shuffle_join_rechecks_right_row_grants[encrypted-quepaxa]",
            "shuffle-generation",
            [403, 200, 200, 200],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "generated_graph_and_ranked_index_recheck_source_grants[ranked-graph-encrypted-quepaxa]",
            "snippet-match-key",
            [403, 401],
        ),
        (
            local.RAFT_DERIVED_FOCUS,
            "generated_graph_and_ranked_index_recheck_source_grants[1-encrypted-raft]",
            "snippet-walk",
            [403],
        ),
        (
            local.DERIVED_FOCUS,
            "semantic_template_rechecks_grant_before_each_fetch[encrypted-volume]",
            "template-fetch",
            [403, 200],
        ),
        (
            local.DERIVED_FOCUS,
            "artifact_vector_search_requires_source_access[3-encrypted-volume]",
            "embedding-key",
            [403, 401],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "artifact_vector_search_requires_source_access[3-encrypted-quepaxa]",
            "summary",
            [403, 200, 403],
        ),
        (
            local.RAFT_DERIVED_FOCUS,
            "retrieval_rechecks_grant_after_model_call[ranked-regranted-encrypted-raft]",
            "membership-stream",
            [200, 200],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "quepaxa_retrieval_revocation[ranked-revoked-encrypted-quepaxa]",
            "generation-stream-key",
            [200, 401],
        ),
        (
            local.QUEPAXA_DERIVED_FOCUS,
            "query_builder_coordinated_revocation[encrypted-quepaxa]",
            "submit_query",
            [403] * 4,
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_ranked_graph_grants",
            "disconnected-key",
            [503, 401, 503, 404, 401],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_ranked_graph_grants",
            "promoted-research-resume",
            [401, 401, 400, 200],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_statement_grants",
            "selector-regrant",
            [200, 403, 200],
        ),
        *(
            (
                local.STANDBY_FOCUS,
                "standby_promotion_preserves_statement_grants",
                step,
                statuses,
            )
            for mode in ("document", "relational")
            for step, statuses in (
                (f"seed-sql-{mode}", [200, 403, 200]),
                (f"streamed-{mode}-projection", [200]),
                (f"streamed-retained-{mode}", [200, 200]),
                (f"primary-retained-{mode}", [401, 200, 200, 401, 401]),
                (f"promoted-retained-{mode}", [401, 200, 200, 401, 401]),
                (f"cold-promoted-resume-{mode}", [401, 200, 401]),
                (f"cold-promoted-retained-{mode}", [401, 200, 200, 401, 401]),
                (f"primary-{mode}-projection", [200, 401]),
                (f"promoted-{mode}-projection", [200, 401]),
                (f"cold-promoted-{mode}-projection", [200, 401]),
                (f"primary-sql-guard-{mode}", [503, 503]),
                (f"promoted-sql-guard-{mode}", [503, 503]),
                (f"cold-promoted-sql-guard-{mode}", [503, 503]),
            )
        ),
        *(
            (
                local.STANDBY_FOCUS,
                "standby_promotion_preserves_statement_grants",
                f"{role}-authorized-page-{mode}",
                codes,
            )
            for mode in ("document", "relational")
            for role, codes in (
                ("primary", [200]),
                ("promoted", [503, 409, 200, 200]),
                ("cold-promoted", [409, 200, 200]),
            )
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_statement_grants",
            "primary-statement",
            [200, 200, 403, 403, 401],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_statement_grants",
            "promoted-statement",
            [200, 200, 403, 403, 401],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_statement_grants",
            "cold-promoted-statement",
            [200, 200, 403, 403, 401],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_statement_grants",
            "cold-promoted-digest-index",
            [200, 200, 403, 403],
        ),
        *(
            (
                local.STANDBY_FOCUS,
                "standby_promotion_preserves_cypher_statement_grants",
                step,
                codes,
            )
            for step, codes in (
                ("graph-regrant", [200, 403, 200]),
                ("graph-withdrawal", [200, 403]),
                ("primary-cypher", [200, 200, 403, 403, 401]),
                ("promoted-cypher", [200, 200, 403, 403, 401]),
                ("primary-cypher-index", [200, 200, 403, 403]),
                ("promoted-cypher-index", [200, 200, 403, 403]),
            )
        ),
        *(
            (local.STANDBY_FOCUS, scenario, step, [200, 200, 403, 403])
            for scenario in (
                "standby_promotion_preserves_statement_grants",
                "standby_promotion_preserves_cypher_statement_grants",
            )
            for step in ("primary-digest-index", "promoted-digest-index")
        ),
        *(
            (local.SELECTOR_FOCUS, scenario, step, codes)
            for scenario in (
                "statement_selector_grants_follow_downstream_full_text[table]",
                "statement_selector_grants_follow_downstream_full_text[graph]",
                "statement_selector_native_policy_rechecks_published_membership",
            )
            for step, codes in (
                ("selector-initial", [200, 200, 200]),
                ("selector-withdrawn", [200, 403, 403]),
                ("selector-cold-withdrawn", [200, 403, 403]),
                ("selector-restored", [200, 200, 200]),
                ("selector-cold-restored", [200, 200, 200]),
            )
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_context_vectors",
            "summary-key",
            [200, 401, 401],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_context_vectors",
            "primary-vector-row",
            [404, 404, 403],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_context_vectors",
            "promoted-vector-row",
            [404, 404, 403],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_context_vectors",
            "primary-vector-point",
            [200, 200],
        ),
        (
            local.STANDBY_FOCUS,
            "standby_promotion_preserves_context_vectors",
            "promoted-vector-point",
            [200, 200],
        ),
    ],
)
def test_query_revocation_evidence(tmp_path, focus, scenario, step, statuses):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    suite = results(
        path, local.expected_cases(matrix), volume=focus in local.VOLUME_FOCUSES
    )
    _, report = local.verify_results(path, matrix)
    test = "test_" + scenario
    case = next(c for c in suite if c.get("name") == test)
    name = f"{case.get('classname')}.py::{test}"
    assert report["query_revocation"][name][step] == statuses
    props = case.find("properties")
    props.remove(props.find(f"property[@name='query_revocation.{step}']"))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="missing query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "change",
    [
        "before-warm",
        "after-fresh",
        "early-projection",
        "substituted",
        "denied",
        "late-grant",
    ],
)
def test_standby_requires_exact_warm_page_recovery_sequence(tmp_path, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.STANDBY_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    test = "test_standby_promotion_preserves_statement_grants"
    props = next(c for c in suite if c.get("name") == test).find("properties")
    name = "query_revocation.cold-promoted-resume-relational"
    marker = props.find(f"property[@name='{name}']")
    if change in ("before-warm", "after-fresh"):
        props.remove(marker)
        if change == "before-warm":
            props.insert(0, marker)
        else:
            props.append(marker)
    elif change == "early-projection":
        projection = props.find(
            "property[@name='query_revocation.cold-promoted-document-projection']"
        )
        props.remove(projection)
        props.insert(list(props).index(marker), projection)
    elif change == "substituted":
        marker.set("name", name.replace("relational", "document"))
    else:
        codes = "401:409:401" if change == "denied" else "401:200:200"
        marker.set("value", f"{test}:{codes}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("focus,backend", local.DERIVED_BACKENDS.items())
@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "wrong-origin",
        "stale-answer",
        "no-fresh-read",
        "missing-task",
        "task-readable",
        "task-stale",
        "task-no-fresh",
        "task-wrong-origin",
    ],
)
def test_passage_citations_require_source_revocation_and_fresh_read(
    tmp_path, focus, backend, change
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[focus]
    name = f"test_passage_generation_rechecks_source_grant[{backend}]"
    selected = f"test_context_sources_auth.py::{name}"
    assert selected in local.expected_cases(matrix)
    suite = results(
        path, local.expected_cases(matrix), volume=focus == local.DERIVED_FOCUS
    )
    _, evidence = local.verify_results(path, matrix)
    assert evidence["query_revocation"][selected] == {
        "passage-regrant": [403, 200, 200],
        "passage-task-hidden": [-32602],
        "passage-task-generation": [0, 1, 0],
    }
    case = next(c for c in suite if c.get("name") == name)
    props = case.find("properties")
    receipt = props.find("property[@name='query_revocation.passage-regrant']")
    hidden = props.find("property[@name='query_revocation.passage-task-hidden']")
    generation = props.find(
        "property[@name='query_revocation.passage-task-generation']"
    )
    if change == "missing-task":
        props.remove(generation)
    elif change == "task-readable":
        hidden.set("value", f"{name}:200")
    elif change == "task-wrong-origin":
        hidden.set("value", "other:-32602")
    elif change == "task-stale":
        generation.set("value", f"{name}:0:0:0")
    elif change == "task-no-fresh":
        generation.set("value", f"{name}:0:1:1")
    elif change == "missing":
        props.remove(receipt)
    elif change == "wrong-origin":
        receipt.set("value", "other:403:200:200")
    else:
        codes = "200:200:200" if change == "stale-answer" else "403:200:403"
        receipt.set("value", f"{name}:{codes}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("position", [*range(8), None])
def test_default_text_requires_public_control_pages_counts_and_filter(
    tmp_path, position
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.QUEPAXA_DERIVED_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(c for c in suite if c.get("name").startswith("test_default_text_"))
    marker = case.find(
        "./properties/property[@name='query_revocation.default-text-cold-revoked']"
    )
    statuses = ["200"] + ["403"] * 7
    if position is None:
        # Earlier reports covered only the positive predicate.
        statuses = statuses[:6]
    else:
        statuses[position] = "403" if position == 0 else "200"
    marker.set("value", f"{case.get('name')}:{':'.join(statuses)}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "change",
    [
        "wrong-case",
        "duplicate",
        "misplaced",
        "unknown",
        "missing-value",
        "unblocked-left",
        "unblocked-generation",
        "403",
        "200:401",
        "403:403",
        "401:401:401",
    ],
)
def test_query_revocation_binds_retry_to_request(tmp_path, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.RAFT_DERIVED_FOCUS]
    suite = results(path, local.expected_cases(matrix))
    case = next(c for c in suite if "shuffle_join" in c.get("name"))
    test = case.get("name")
    props = case.find("properties")
    marker = props.find("property[@name='query_revocation.shuffle-key']")
    if change == "wrong-case":
        marker.set("value", test.replace("-raft", "-quepaxa") + ":401:401")
    elif change == "duplicate":
        props.append(marker)
    elif change == "misplaced":
        other = next(c for c in suite if "artifact_row_filter" in c.get("name"))
        other.find("properties").append(marker)
    elif change == "unknown":
        marker.set("name", "query_revocation.unknown")
    elif change == "missing-value":
        del marker.attrib["value"]
    elif change == "unblocked-left":
        left = props.find("property[@name='query_revocation.shuffle-left']")
        left.set("value", f"{test}:200:200:200")
    elif change == "unblocked-generation":
        generation = props.find("property[@name='query_revocation.shuffle-generation']")
        generation.set("value", f"{test}:200:200:200:200")
    else:
        marker.set("value", f"{test}:{change}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize(
    "step,statuses",
    [
        ("vector-row", "401:401:401"),
        ("vector-row", "404:200:403"),
        ("vector-row", "404:404:200"),
        ("vector-point", "403:403"),
        ("vector-point", "200:404"),
    ],
)
def test_standby_vector_row_requires_active_key_and_withheld_results(
    tmp_path, step, statuses
):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.STANDBY_FOCUS]
    suite = results(path, local.expected_cases(matrix), volume=True)
    test = "test_standby_promotion_preserves_context_vectors"
    case = next(c for c in suite if c.get("name") == test)
    marker = case.find(
        f"./properties/property[@name='query_revocation.promoted-{step}']"
    )
    marker.set("value", f"{test}:{statuses}")
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="invalid query revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("change", ["missing", "repeated", "swapped", "wrong-engine"])
def test_ranked_revocation_requires_both_model_checks_and_credential(tmp_path, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.RANKED_FOCUS]
    suite = results(path, sorted(local.expected_cases(matrix)))
    _, report = local.verify_results(path, matrix)
    assert set(report["ranked_revocation"]) == {"local", "lite"}
    props = suite[0].find("properties")
    if change == "missing":
        props.remove(props[0])
    elif change == "repeated":
        props.append(props[0])
    elif change == "swapped":
        props[0], props[1] = props[1], props[0]
    else:
        props[-1].set("value", suite[1].find("properties")[-1].get("value"))
    ET.ElementTree(suite).write(path)
    with pytest.raises(ValueError, match="ranked revocation"):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "change",
    [
        "missing-case",
        "absent",
        "duplicate",
        "unknown",
        "wrong-backend",
        "wrong-method",
        "wrong-owner",
        "filter-released",
        "stale-filter",
        "stale-ranked-filter",
        "missing-write",
        "stale-held",
        "stale-fresh",
        "wrong-owner-read",
        "withdrawal-released",
        "retry-authenticated",
        "truncated",
        "missing-value",
        *REMOTE_DOCUMENT_STATUS,
    ],
)
def test_remote_document_grant_evidence(tmp_path, backend, change):
    path = tmp_path / "report.xml"
    matrix = local.FOCUSED[local.REMOTE_DOCUMENT_FOCUS]
    suite = results(path, sorted(local.expected_cases(matrix)))
    case = next(c for c in suite if c.get("name").endswith(f"[{backend}]"))
    props = case.find("properties")
    if change == "missing-case":
        suite.remove(case)
    elif change == "absent":
        for prop in list(props):
            if prop.get("name", "").startswith("remote_document_grant."):
                props.remove(prop)
    elif change == "stale-filter":
        marker = props.find("property[@name='query_revocation.point-filter']")
        marker.set("value", f"{case.get('name')}:403:200:200:200")
    elif change == "stale-ranked-filter":
        marker = props.find("property[@name='query_revocation.ranked-filter']")
        marker.set("value", f"{case.get('name')}:200:200:200")
    elif change in ("missing-write", "stale-held", "stale-fresh", "wrong-owner-read"):
        mode = "document" if backend == "raft" else "relational"
        marker = props.find(
            f"property[@name='query_revocation.remote-sql-same-key-{mode}']"
        )
        source = case.get("name")
        observed = {
            "missing-write": "200:200:200",
            "stale-held": "200:201:409:200",
            "stale-fresh": "200:201:200:403",
            "wrong-owner-read": "200:201:200:200",
        }[change]
        if change == "wrong-owner-read":
            source = source.replace(backend, "quepaxa" if backend == "raft" else "raft")
        marker.set("value", f"{source}:{observed}")
    elif change == "duplicate":
        props.append(props[0])
    elif change == "unknown":
        ET.SubElement(props, "property", name="remote_document_grant.other", value="ok")
    elif change in REMOTE_DOCUMENT_STATUS:
        props.remove(props.find(f"property[@name='remote_document_grant.{change}']"))
    elif change == "missing-value":
        del props[0].attrib["value"]
    else:
        other = "quepaxa" if backend == "raft" else "raft"
        bad = {
            "wrong-backend": f"{other}:POST:200:403:403:401",
            "wrong-method": f"{backend}:GET:200:403:403:401",
            "wrong-owner": f"{backend}:POST:404:403:403:401",
            "filter-released": f"{backend}:POST:200:200:403:401",
            "withdrawal-released": f"{backend}:POST:200:403:200:401",
            "retry-authenticated": f"{backend}:POST:200:403:403:403",
            "truncated": f"{backend}:POST:200:403:403",
        }
        props[0].set("value", bad[change])
    ET.ElementTree(suite).write(path)
    reason = {
        "missing-case": "missing required tests",
        "stale-filter": "invalid query revocation",
        "stale-ranked-filter": "invalid query revocation",
        "missing-write": "invalid query revocation",
        "stale-held": "invalid query revocation",
        "stale-fresh": "invalid query revocation",
        "wrong-owner-read": "invalid query revocation",
    }.get(change, "remote document grant")
    with pytest.raises(ValueError, match=reason):
        local.verify_results(path, matrix)


@pytest.mark.parametrize("change", [None, "client", "server"])
def test_tls_client_rollout_pins_both_binaries(tools, monkeypatch, change):
    server, client, _, digest = tools
    monkeypatch.setenv("ANTFLY_GO_TLS_PROBE", "probe")
    monkeypatch.setenv("ANTFLY_TLS_CLIENT_BIN", "ambient")

    def run(directory, matrix, env):
        assert directory == local.E2E
        assert matrix == local.FOCUSED[local.GO_TLS_FOCUS]
        assert env["ANTFLY_BIN"] == str(server.resolve())
        assert env["ANTFLY_TLS_CLIENT_BIN"] == str(client.resolve())
        if change:
            (client if change == "client" else server).write_bytes(b"changed")
        return sorted(local.expected_cases(matrix)), {}

    monkeypatch.setattr(local, "run_suite", run)
    if change:
        with pytest.raises(ValueError, match="executable changed"):
            local.qualify_focused(server, local.GO_TLS_FOCUS, client_binary=client)
        return
    report = local.qualify_focused(server, local.GO_TLS_FOCUS, client_binary=client)
    assert report["scope"] == "local-loopback/go-sdk-ingress/separate-client"
    assert report["sha256"]["antfly_client"] == digest
    assert report["sha256"]["antfly"] == hashlib.sha256(b"candidate").hexdigest()


def test_separate_client_cannot_qualify_other_channels(tools, monkeypatch):
    monkeypatch.setenv("ANTFLY_TLS_CLIENT_BIN", str(tools[1]))
    assert "ANTFLY_TLS_CLIENT_BIN" not in local.local_environment(
        {"antfly": tools[0]}, ()
    )
    with pytest.raises(ValueError, match="separate TLS client"):
        local.qualify_focused(tools[0], local.PEER_FOCUS, client_binary=tools[1])


_RAFT_SCALE = {
    "ranges": 4096,
    "pages": 64,
    "largest_page_bytes": 462073,
    "compact_bytes": 1278064,
    "partial_snapshot_bytes": 32014455,
    "issuers": 3,
    "prepare_wire_bytes": 1041867,
    "page_wire_bytes": 462083,
    "activation_wire_bytes": 1278074,
    "checkpoint_index": 66,
    "reopened_index": 75,
}
_ACTIVATION_SCALE = {
    "raft": _RAFT_SCALE,
    "quepaxa": {
        **_RAFT_SCALE,
        "partial_snapshot_bytes": 37908503,
        "prepare_wire_bytes": 1792801,
    },
}


def _scale_line(backend):
    return f"paged activation backend={backend} " + " ".join(
        f"{key}={value}" for key, value in _ACTIVATION_SCALE[backend].items()
    )


def _engine_results():
    from recovery import encryption_qualification as gate

    scales = {}
    for index, (backend, test) in enumerate(gate.PROOF_TESTS.items(), 1):
        name = "metadata.storage.apply_store.test." + test
        scales[test] = (
            f"{index}/2 {name}...{_scale_line(backend)}\n"
            f"\nTIMING\t100\t200\t300\t400\t{name}\nOK\n"
        )
        if index == 2:
            scales[test] += "2 passed; 0 skipped; 0 failed; 0 leaked.\n"
    return {
        name: scales.get(
            name, f"1/1 fixture.test.{name}...\nwarning: owner shutting down\nOK\n"
        )
        for name in (
            *gate.READER_TESTS.values(),
            *scales,
            *gate.STORAGE_TESTS,
            *gate.AUTHORIZATION_TESTS,
        )
    }


def test_encryption_release_executes_every_shared_engine_case():
    # Keep the standalone qualification gate and the release runner in
    # agreement, including additions outside the replication fixture.
    ladder = (Path(__file__).parent / "ci" / "zig-statement-ladder.sh").read_text()
    checks = _engine_results()
    missing = [test for test in checks if f'"{test}"' not in ladder]
    assert not missing
    # Count distinct evidence records independently of the Zig build step count.
    assert len(checks) == 403


def test_encryption_release_requires_replication_evidence_from_both_ladder_stages():
    import shlex

    from recovery import encryption_release as gate

    # Check the reverse direction too. These families run in both the
    # ordinary component suite and the additional release-only suite.
    ladder = (Path(__file__).parent / "ci" / "zig-statement-ladder.sh").read_text()
    release = ladder.split("release_checks+=(", 1)[1].split("\n    )", 1)[0]
    command = 'require_tests_passed "$reports/component.log" '
    component = ladder.replace("\\\n", " ").split(command, 1)[1].splitlines()[0]
    checks = _engine_results()
    summary = "Build Summary: 367/367 steps succeeded\n"
    # The scale counters alone cannot attest historical verification,
    # voter approvals, resumed activation or the protocol and journal
    # checks needed before a protected checkpoint can change owners.
    required_families = (
        "QuePaxa mounted protected compaction ",
        "statement proof decoder cannot be inferred ",
        "data raft apply store verifies transfer keys ",
        "data raft apply store accepts an unframed directory body ",
        "data raft apply store managed snapshot seals spool ",
        "detached proof families ",
        "initial FK retirement ACK signature verifies frozen ",
        "initial child physical attestation verifies frozen ",
        "initial child ML-DSA policy ",
        "store root PQ migration ",
        "managed checkpoint proof ",
        "managed cohort membership barriers ",
        "managed checkpoint activation requires fresh approvals ",
        "metadata raft apply store statement frontier resumes a ",
        "statement recovery fences every staged hybrid page ",
    )
    for stage in (release, component):
        required = {
            name
            for name in shlex.split(stage)
            if "storage.hot_standby " in name
            or name.startswith("opaque protected ")
            or name.startswith(required_families)
            or (
                name.startswith("retained read client search cohort ")
                and "standby" in name
            )
        }
        assert required and required <= checks.keys()
        for name in sorted(required):
            incomplete = "".join(row for key, row in checks.items() if key != name)
            with pytest.raises(ValueError, match=re.escape(name)):
                gate.engine_checks((incomplete + summary).splitlines())


@pytest.mark.parametrize(
    "invalid",
    (
        "1/1 checks.test.another required...OK",
        "1/1 checks.test.required alias...OK",
        "1/1 checks.test.required...SKIP\nOK",
        "1/1 checks.test.required...warning...FAIL\nOK",
        "1/1 checks.test.required...FAIL (Unexpected)\nOK",
        "1/1 checks.test.required...\nwarning...OK",
        "1/1 checks.test.required...\n1/1 checks.test.other...OK",
        "1/1 checks.test.required...\nBuild Summary: 1/1 steps succeeded\nOK",
    ),
)
def test_release_ladder_rejects_incomplete_or_unrelated_outcomes(invalid):
    from recovery.zig_evidence import require_passes

    lines = [*invalid.splitlines(), "Build Summary: 1/1 steps succeeded"]
    with pytest.raises(ValueError):
        require_passes(iter(lines), ("required",))


def test_release_ladder_matches_inline_and_delayed_outcomes_in_one_pass(tmp_path):
    from recovery import zig_evidence

    log = tmp_path / "component.log"
    log.write_text(
        "1/2 test.first...OK\n"
        "2/2 a.b.test.second...warning: cleanup\nOK\n"
        "2 passed; 0 skipped; 0 failed; 0 leaked.\n"
        "Build Summary: 10/10 steps succeeded\n"
        "1/1 a.b.test.first...OK\n"
        "Build Summary: 20/20 steps succeeded\n"
    )
    with log.open() as lines:
        assert zig_evidence.require_passes(lines, ("second", "first")) == [
            "first",
            "second",
        ]
    for names, valid in (
        ("second\nfirst\n", True),
        ("first\nmissing\n", False),
        ("first\nfirst\n", False),
        ("", False),
    ):
        result = subprocess.run(
            [sys.executable, "-B", zig_evidence.__file__, log],
            input=names,
            text=True,
            capture_output=True,
            check=False,
        )
        assert (result.returncode == 0) is valid, result.stderr
        if not valid:
            assert str(log) in result.stderr


@pytest.mark.parametrize(
    "change",
    [
        "absent",
        "other-test",
        "other-backend",
        "duplicate",
        "stale",
        "ranges",
        "pages",
        "issuers",
        "prepare_wire_bytes",
        "page_wire_bytes",
        "activation_wire_bytes",
        "compact_bytes",
        "largest_page_bytes",
        "undersized_page",
        "lost_page_framing",
        "lost_activation_framing",
        "standalone_apply",
        "checkpoint_index",
        "reopened_index",
        "truncated_cover",
        "missing_prepare_ranges",
        "unexpected_issuer",
        "partial_snapshot_bytes",
        "oversized_snapshot",
    ],
)
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_encryption_release_requires_bounded_frames_in_the_proof_case(change, backend):
    from recovery import encryption_release as gate

    checks = _engine_results()
    test = local.migration.PROOF_TESTS[backend]
    original = checks[test]
    scale_line = _scale_line(backend)
    if change == "other-backend":
        replacement = _scale_line("raft" if backend == "quepaxa" else "quepaxa")
    elif change == "other-test":
        key = local.migration.READER_TESTS["raft"]
        checks[key] = checks[key].replace("...", "..." + scale_line)
        replacement = ""
    elif change == "absent":
        replacement = ""
    elif change == "duplicate":
        replacement = scale_line + "\n" + scale_line
    elif change == "stale":
        replacement = scale_line.split(" prepare_wire_bytes=")[0]
    elif change == "standalone_apply":
        replacement = scale_line.split(" checkpoint_index=")[0]
    elif change == "undersized_page":
        replacement = scale_line.replace(
            "largest_page_bytes=462073", "largest_page_bytes=462072"
        )
    elif change == "truncated_cover":
        # Remove one 312-byte receipt and adjust both lengths together.
        # The framing is still consistent but one owner is unaccounted for.
        replacement = scale_line.replace(
            "compact_bytes=1278064", "compact_bytes=1277752"
        ).replace("activation_wire_bytes=1278074", "activation_wire_bytes=1277762")
    elif change == "missing_prepare_ranges":
        replacement = scale_line.replace(
            f"prepare_wire_bytes={_ACTIVATION_SCALE[backend]['prepare_wire_bytes']}",
            "prepare_wire_bytes=131081",
        )
    elif change == "lost_page_framing":
        replacement = scale_line.replace(
            "page_wire_bytes=462083", "page_wire_bytes=462082"
        )
    elif change == "lost_activation_framing":
        replacement = scale_line.replace(
            "activation_wire_bytes=1278074", "activation_wire_bytes=1278073"
        )
    elif change == "unexpected_issuer":
        replacement = scale_line.replace("issuers=3", "issuers=4")
    elif change == "oversized_snapshot":
        replacement = scale_line.replace(
            f"partial_snapshot_bytes={_ACTIVATION_SCALE[backend]['partial_snapshot_bytes']}",
            f"partial_snapshot_bytes={2**64}",
        )
    else:
        wrong = {
            "partial_snapshot_bytes": 63
            * _ACTIVATION_SCALE[backend]["largest_page_bytes"]
            - 1,
            "ranges": 4095,
            "pages": 63,
            "checkpoint_index": 7,
            "reopened_index": 66,
            "issuers": 1,
            "largest_page_bytes": 524289,
            "compact_bytes": _ACTIVATION_SCALE[backend]["activation_wire_bytes"],
        }.get(change, (4 << 20) + 1)
        replacement = scale_line.replace(
            f"{change}={_ACTIVATION_SCALE[backend][change]}", f"{change}={wrong}"
        )
    checks[test] = original.replace(scale_line, replacement)
    complete = "".join(checks.values()) + "Build Summary: 15/15 steps succeeded\n"
    with pytest.raises(ValueError, match="activation scale"):
        gate.engine_checks(iter(complete.splitlines()))


def test_encryption_release_requires_executed_readers_and_scale():
    from recovery import encryption_release as gate

    checks = _engine_results()
    clean = "Build Summary: 367/367 steps succeeded\n"
    tests = "".join(checks.values())
    expected = {"engine_checks": sorted(checks), "activation_scale": _ACTIVATION_SCALE}
    assert gate.engine_checks((tests + clean).splitlines()) == expected
    # Old standalone fixtures measured page sizes but bypassed both
    # replicated apply paths and used a fixed Raft install position.
    legacy = tests.replace(" checkpoint_index=66 reopened_index=75", "")
    with pytest.raises(ValueError, match="malformed activation scale"):
        gate.engine_checks((legacy + clean).splitlines())
    assert (
        gate.engine_checks(
            (
                tests
                + "failed command: ./test --suite-filter warnings\n"
                + clean
                + tests
                + clean
            ).splitlines()
        )
        == expected
    )
    for bad in (
        "",
        "Build Summary: 359/367 steps succeeded (1 failed)\n",
        "Build Summary: 359/367 steps succeeded\n",
        "Build Summary: 0/0 steps succeeded\n",
        "error: 1 compilation errors\n" + clean,
        "1 passed; 0 skipped; 1 failed; 0 leaked.\n" + clean,
        "1 passed; 0 skipped; 0 failed; 1 leaked.\n" + clean,
        clean + "Build Summary: 2/3 steps succeeded (1 failed)\n",
        clean + tests,
        clean + next(iter(checks.values())).split("OK")[0] + clean,
    ):
        with pytest.raises(ValueError):
            gate.engine_checks((tests + bad).splitlines())
    for required in checks:
        other = "".join(row for name, row in checks.items() if name != required)
        for bad in (
            "",
            f'driver --filter "{required}"\nOK\n',
            f"1/1 fixture.test.{required} extra...\nOK\n",
            f"1/1 fixture.test.{required}...\nwarning: unrelated operation...OK\n",
            f"1/1 fixture.test.{required}...\n1/1 fixture.test.something else...OK\n",
            f"1/1 fixture.test.{required}...SKIP\nOK\n",
            f"1/1 fixture.test.{required}...\nFAIL\nOK\n",
        ):
            with pytest.raises(ValueError):
                gate.engine_checks((other + bad + clean).splitlines())


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "wrong-binary",
        "absent-migration",
        "pages-binary",
        "proofs-binary",
        "selected-proofs",
        "selected-pages",
        "duplicate-case",
        "absent-reader",
        "replayed-evidence",
        "partial-enrollment",
        "reused-enrollment",
        "skipped-volume",
        "wrong-profile",
        "missing-platform",
        "float-count",
        "takeover-kernel",
        "float-remounts",
        "missing-migration-remount",
        "float-owner-status",
        "selected",
        "omitted-compaction",
        "wrong-voter",
        "substituted-log",
        "takeover-binary",
        "selected-takeover",
        "takeover-absent",
        "takeover-extra",
        "takeover-reused",
        "takeover-echo",
        "takeover-backend",
        "takeover-volume",
        "takeover-no-remount",
        "takeover-partial-remount",
        "takeover-profile",
        "takeover-unchanged-worker",
        "takeover-wrong-scope",
        "remote-binary",
        "standby-binary",
        "selected-remote",
        "selected-standby",
        "missing-quepaxa",
        "missing-raft-grant",
        "unverified-surface",
        "malformed-withdrawal",
        "missing-held-document",
        "missing-held-relational",
        "stale-held-read",
        "restored-withdrawn-key",
        "missing-promoted-rows",
        "missing-streamed-resume",
        "promoted-foreign-cut",
        "cold-missing-warm-page",
        "cold-warm-page-unavailable",
        "cold-warm-page-disclosed",
        "cold-denied-control",
        "cold-reused-credential",
        "missing-authorized-page",
        "former-served-stale",
        "promotion-reused-page",
        "cold-missing-control",
        "cold-missing-projection",
        "cold-sql-enabled",
        "cold-digest-restored",
        "missing-seed-sql",
        "standby-sql-enabled",
        "missing-cypher-grant",
        "missing-standby-case",
        "missing-remount",
        "catalog-binary",
        "selected-catalog",
        "catalog-volume",
        "catalog-no-remount",
        "catalog-both-remounted",
        "catalog-no-rebuild",
        "catalog-receipt",
        "voter-grants-binary",
        "selected-voter-grants",
        "voter-grants-volume",
        "managed-grants-binary",
        "selected-managed-grants",
        "managed-grants-volume",
        "raft-derived-binary",
        "selected-raft-derived",
        "quepaxa-derived-binary",
        "selected-quepaxa-derived",
        "storage-missing",
        "storage-substitution",
        "storage-volume-replay",
        "storage-no-mount",
        "storage-corrupt-receipt",
    ],
)
def test_encryption_release_requires_complete_matrices(tmp_path, monkeypatch, fault):
    from recovery import encryption_release as gate

    binary, log = _release_drills(tmp_path, monkeypatch, fault)
    if fault is not None:
        with pytest.raises(ValueError):
            gate.qualify(binary, log)
        return
    report = gate.qualify(binary, log)
    takeover = report["controller_takeover"]
    remote = report["remote_reads"]
    standby = report["standby_promotion"]
    expected = [
        *local.migration.NODES,
        *takeover["passed"],
        *gate.rolling.CASES,
        *remote["passed"],
        *standby["passed"],
        *sorted(local.expected_cases(local.VERIFIER_ARCHIVE)),
        *sorted(local.PAGE_CASES),
        *sorted([local.COMPACTED_CATALOG_CASE, quepaxa_qualification.REBUILD_CASE]),
        *sorted(local.VOTER_GRANT_CASES),
        *sorted(local.MANAGED_SQL_CASES),
    ]
    for backend, focus in (
        ("raft", local.RAFT_DERIVED_FOCUS),
        ("quepaxa", local.QUEPAXA_DERIVED_FOCUS),
    ):
        drill = report[f"{backend}_derived_grants"]
        cases = sorted(local.expected_cases(local.FOCUSED[focus]))
        expected.extend(cases)
        assert drill["passed"] == cases
        assert drill["derived_storage"] == {
            case: {f"{backend}_derived_storage": "authenticated-and-scanned"}
            for case in cases
        }
        steps = drill["query_revocation"][
            "test_context_sources_auth.py::"
            f"test_default_text_rechecks_generated_chunk_source_grants[encrypted-{backend}]"
        ]
        assert steps["default-text-initial"] == [200] * 8
        assert steps["default-text-cold-revoked"] == [200] + [403] * 7
        assert steps["default-text-regranted"] == [200] * 8
    for focus in (local.LOCAL_STORAGE_FOCUS, local.LOCAL_VOLUME_FOCUS):
        expected.extend(sorted(local.expected_cases(local.FOCUSED[focus])))
    assert report["passed"] == expected
    assert "quepaxa_statement_grants" not in report["raft_derived_grants"]
    assert report["quepaxa_derived_grants"]["quepaxa_statement_grants"] == {
        case: "remote-warm-current-cold-both-revoked"
        for case in local.QUEPAXA_STATEMENT_CASES
    }
    assert (
        report["catalog_rotation"][local.CATALOG_SNAPSHOTS]
        == catalog_snapshot_evidence()
    )
    assert takeover["replica_takeovers"] == {
        node: takeover_evidence(node) for node in local.migration.TAKEOVER_NODES
    }
    assert takeover["volume_recovery"]["verified_remounts"] == len(takeover["passed"])
    assert set(remote["passed"]) == local.REMOTE_DOCUMENT_CASES
    assert set(standby["passed"]) == local.expected_cases(
        local.FOCUSED[local.STANDBY_FOCUS]
    )
    assert set(remote["remote_document_grants"]) == {"raft", "quepaxa"}
    assert standby["volume_recovery"]["verified_remounts"] == len(standby["passed"])
    assert report["sha256"] == {
        key: hashlib.sha256(path.read_bytes()).hexdigest()
        for key, path in (
            ("antfly", binary),
            ("components", log),
            ("hosted_catalog_recovery", gate.rolling.DRIVER),
        )
    }
    assert set(report["engine_checks"]) == _engine_results().keys()
    assert report["activation_scale"] == _ACTIVATION_SCALE


def _drill_envelope():
    """Stamp each result when its mocked runner returns, inside the real run."""
    return dict(
        version=1,
        started_at=datetime.now(UTC).isoformat(),
        finished_at=datetime.now(UTC).isoformat(),
    )


def _release_drills(tmp_path, monkeypatch, fault=None):
    from recovery import encryption_release as gate

    binary = tmp_path / "antfly"
    binary.write_bytes(b"this candidate")
    binary.chmod(0o700)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    driver = tmp_path / gate.rolling.DRIVER.name
    driver.write_bytes(b"offline enrollment driver")
    monkeypatch.setattr(gate.rolling, "DRIVER", driver)
    log = tmp_path / "components.log"
    checks = list(_engine_results().values())
    log.write_text(
        "".join(checks[1:] if fault == "absent-reader" else checks)
        + "Build Summary: 15/15 steps succeeded\n"
        + f"antfly-encryption-release candidate_sha256={digest}\n"
    )
    cases = list(local.migration.NODES)
    auxiliary = list(gate.rolling.CASES)
    migration = dict(
        scope=f"local-loopback/{local.migration.FOCUS}",
        passed=cases.copy(),
        sha256={"antfly": digest},
        volume_recovery={
            **local.volume_environment(),
            "verified_cases": len(cases),
            "verified_remounts": len(cases),
        },
        encryption_migrations={case: migration_evidence(case) for case in cases},
    )
    enrollment = dict(
        scope=gate.rolling.FOCUS,
        complete=True,
        passed=auxiliary.copy(),
        sha256={
            "antfly": digest,
            "hosted_catalog_recovery": hashlib.sha256(driver.read_bytes()).hexdigest(),
        },
        quepaxa_enrollment={
            case: gate.rolling._observations(
                *gate.rolling.CASES[case], hashlib.sha256(case.encode()).hexdigest()
            )
            for case in auxiliary
        },
    )
    if fault == "wrong-binary":
        enrollment["sha256"]["antfly"] = "a" * 64
    elif fault == "absent-migration":
        del migration["encryption_migrations"][cases[-1]]
    elif fault == "duplicate-case":
        migration["passed"].append(cases[0])
    elif fault == "replayed-evidence":
        migration["encryption_migrations"][cases[0]] = migration_evidence(cases[1])
    elif fault == "partial-enrollment":
        enrollment["complete"] = False
    elif fault == "reused-enrollment":
        stores = enrollment["quepaxa_enrollment"]
        field = "active_store_inventory_sha256"
        copied = stores["quepaxa-document-full"][field]
        stores["quepaxa-document-compacted"][field] = copied
    elif fault == "skipped-volume":
        migration["volume_recovery"]["verified_cases"] -= 1
    elif fault == "wrong-profile":
        migration["volume_recovery"]["profile"] = "other"
    elif fault == "missing-platform":
        del migration["volume_recovery"]["architecture"]
    elif fault == "float-count":
        migration["volume_recovery"]["verified_cases"] = float(len(cases))
    elif fault == "missing-migration-remount":
        del migration["volume_recovery"]["verified_remounts"]
    elif fault == "selected":
        migration["selection"] = {"requested": cases}
    elif fault == "omitted-compaction":
        del enrollment["quepaxa_enrollment"]["quepaxa-document-compacted"]
    elif fault == "wrong-voter":
        enrollment["quepaxa_enrollment"][auxiliary[0]]["cold_roster"] = [103, 104, 104]

    def process(candidate, focus):
        assert candidate == binary
        if focus == local.migration.FOCUS:
            if fault == "substituted-log":
                alternate = log.with_suffix(".new")
                alternate.write_text(log.read_text())
                os.replace(alternate, log)
            return migration
        if focus in (local.LOCAL_STORAGE_FOCUS, local.LOCAL_VOLUME_FOCUS):
            from test_local_lite import lite_report
            from test_local_receipts import fleet_report

            names = sorted(local.expected_cases(local.FOCUSED[focus]))
            seeds = {"catalog": 1, "data": 2, "volumes": 3}
            if fault == "storage-volume-replay":
                seeds["volumes"] = seeds["data"]
            observations = {}
            for name in names:
                scenario = local.LOCAL_STORAGE_CASES[name]
                if scenario == "lite":
                    row = lite_report(digest)
                    if fault == "storage-corrupt-receipt":
                        row["lite"]["rejections"].pop("no_destination_key")
                else:
                    row = fleet_report(scenario, binary=digest, seed=seeds[scenario])
                    if fault == "storage-substitution":
                        row["binary_sha256"] = "a" * 64
                observations[name] = row
            if fault == "storage-missing":
                observations.pop(names[0])
            package = dict(
                scope=f"local-loopback/{focus}",
                passed=names,
                sha256={"antfly": digest},
                local_storage_recovery=observations,
            )
            if focus == local.LOCAL_VOLUME_FOCUS and fault != "storage-no-mount":
                package["volume_recovery"] = dict(
                    local.volume_environment(), verified_cases=1
                )
            return package
        # Parse the same JUnit properties as the packaged runner. Alter the
        # normalized result afterwards to exercise the release join itself.
        suite = {
            local.REMOTE_DOCUMENT_FOCUS: "remote",
            local.STANDBY_FOCUS: "standby",
            local.migration.TAKEOVER_FOCUS: "takeover",
            local.VERIFIER_FOCUS: "proofs",
            local.PAGE_FOCUS: "pages",
            local.COMPACTED_CATALOG_FOCUS: "catalog",
            local.VOTER_GRANT_FOCUS: "voter-grants",
            local.MANAGED_SQL_FOCUS: "managed-grants",
            local.RAFT_DERIVED_FOCUS: "raft-derived",
            local.QUEPAXA_DERIVED_FOCUS: "quepaxa-derived",
        }[focus]
        matrix = local.FOCUSED[focus]
        path = tmp_path / (focus + ".xml")
        results(
            path, local.expected_cases(matrix), volume=focus in local.VOLUME_FOCUSES
        )
        passed, observations = local.verify_results(path, matrix)
        package = dict(
            scope=f"local-loopback/{focus}",
            passed=passed,
            sha256={"antfly": digest},
            **observations,
        )
        if focus == local.VERIFIER_FOCUS:
            package["released_proofs"] = local.released_proof_receipt()
        if fault == suite + "-binary":
            package["sha256"]["antfly"] = "d" * 64
        if fault == "selected-" + suite:
            package["selection"] = {"requested": passed}

        if suite in ("voter-grants", "managed-grants"):
            package["volume_recovery"] = {
                **local.volume_environment(),
                "verified_cases": len(passed) - int(fault == suite + "-volume"),
            }
            return package
        if suite in ("pages", "proofs", "raft-derived", "quepaxa-derived"):
            return package
        if suite == "catalog":
            package["volume_recovery"] = {
                **local.volume_environment(),
                "verified_cases": len(passed) - int(fault == "catalog-volume"),
                "verified_remounts": 2 if fault == "catalog-both-remounted" else 1,
            }
            if fault == "catalog-no-remount":
                del package["volume_recovery"]["verified_remounts"]
            if fault == "catalog-no-rebuild":
                del package[quepaxa_qualification.CATALOG_REBUILD]
            if fault == "catalog-receipt":
                package[local.CATALOG_SNAPSHOTS].pop()
            return package
        if suite == "takeover":
            records = package["replica_takeovers"]
            first, last = passed[0], passed[-1]
            package["volume_recovery"] = {
                **local.volume_environment(),
                "verified_cases": len(passed) - int(fault == "takeover-volume"),
                "verified_remounts": len(passed)
                - int(fault == "takeover-partial-remount"),
            }
            if fault == "takeover-no-remount":
                del package["volume_recovery"]["verified_remounts"]
            elif fault == "takeover-profile":
                package["volume_recovery"]["profile"] = "other"
            elif fault == "takeover-kernel":
                package["volume_recovery"]["kernel"] += "-other"
            if fault == "takeover-absent":
                del records[first]
            elif fault == "takeover-extra":
                records[cases[0]] = records[first]
            elif fault == "takeover-reused":
                records[last]["plan_sha256"] = records[first]["plan_sha256"]
            elif fault == "takeover-echo":
                passed[-1] = first
            elif fault == "takeover-backend":
                records[first]["backend"] = records[last]["backend"]
            elif fault == "takeover-unchanged-worker":
                records[first]["successor"][0] = records[first]["initial"][0]
            elif fault == "takeover-wrong-scope":
                package["scope"] = migration["scope"]
            return package
        revocations = package["query_revocation"]
        if suite == "standby":
            package["volume_recovery"] = {
                **local.volume_environment(),
                "verified_cases": len(passed),
                "verified_remounts": len(passed) - int(fault == "missing-remount"),
            }
            if fault == "float-remounts":
                package["volume_recovery"]["verified_remounts"] = float(len(passed))
            statement = (
                "test_standby.py::test_standby_promotion_preserves_statement_grants"
            )
            if fault == "missing-promoted-rows":
                del revocations[statement]["promoted-relational-projection"]
            elif fault == "missing-streamed-resume":
                revocations[statement]["streamed-retained-document"] = [200]
            elif fault == "promoted-foreign-cut":
                revocations[statement]["promoted-retained-relational"][0] = 409
            elif fault == "cold-missing-warm-page":
                del revocations[statement]["cold-promoted-resume-document"]
            elif fault == "cold-warm-page-unavailable":
                revocations[statement]["cold-promoted-resume-relational"][1] = 409
            elif fault == "cold-warm-page-disclosed":
                revocations[statement]["cold-promoted-resume-document"][-1] = 200
            elif fault == "cold-denied-control":
                revocations[statement]["cold-promoted-retained-document"][2] = 401
            elif fault == "cold-reused-credential":
                revocations[statement]["cold-promoted-retained-relational"][-1] = 200
            elif fault == "missing-authorized-page":
                del revocations[statement]["primary-authorized-page-document"]
            elif fault == "former-served-stale":
                revocations[statement]["promoted-authorized-page-document"][0] = 200
            elif fault == "promotion-reused-page":
                revocations[statement]["promoted-authorized-page-relational"][1] = 200
            elif fault == "cold-missing-control":
                revocations[statement]["cold-promoted-authorized-page-document"].pop()
            elif fault == "cold-missing-projection":
                del revocations[statement]["cold-promoted-document-projection"]
            elif fault == "cold-sql-enabled":
                revocations[statement]["cold-promoted-sql-guard-relational"] = [
                    200,
                    401,
                ]
            elif fault == "cold-digest-restored":
                revocations[statement]["cold-promoted-digest-index"][-1] = 200
            elif fault == "missing-seed-sql":
                del revocations[statement]["seed-sql-document"]
            elif fault == "standby-sql-enabled":
                revocations[statement]["promoted-sql-guard-relational"] = [200, 401]
            elif fault == "missing-cypher-grant":
                del revocations[statement.replace("statement_", "cypher_statement_")]
            elif fault == "missing-standby-case":
                passed.remove(statement)
        else:
            grants = package["remote_document_grants"]
            raft, quepaxa = (
                next(n for n in passed if n.endswith(f"[{b}]"))
                for b in ("raft", "quepaxa")
            )
            if fault == "missing-quepaxa":
                passed.remove(quepaxa)
            elif fault == "missing-raft-grant":
                del grants["raft"]
            elif fault == "unverified-surface":
                grants["quepaxa"]["graph_reply"]["key_retry_status"] = 200
            elif fault == "malformed-withdrawal":
                grants["raft"]["graph_reply"]["key_withdrawal_status"] = 403.0
            elif fault == "float-owner-status":
                row = grants["raft"]["graph_reply"]
                row["owner_status"] = float(row["owner_status"])
            elif fault == "missing-held-document":
                del revocations[raft]["remote-sql-same-key-document"]
            elif fault == "missing-held-relational":
                del revocations[quepaxa]["remote-sql-same-key-relational"]
            elif fault == "stale-held-read":
                revocations[raft]["remote-sql-same-key-relational"] = [
                    200,
                    201,
                    409,
                    200,
                ]
            elif fault == "restored-withdrawn-key":
                revocations[quepaxa]["remote-sql-document"][-2] = 200
        return package

    def focused(candidate, focus):
        started = datetime.now(UTC)
        result = process(candidate, focus) | _drill_envelope()
        if focus == local.LOCAL_STORAGE_FOCUS:
            result["started_at"] = started.isoformat()
            elapsed = (
                datetime.fromisoformat(result["finished_at"]) - started
            ).total_seconds()
            for row in result["local_storage_recovery"].values():
                if "lite" in row:
                    row["lite"].update(
                        rekey_to_verified_archive_seconds=elapsed / 4,
                        rekey_to_verified_restore_seconds=elapsed / 2,
                    )
        return result

    def enroll(candidate, pin):
        assert candidate == binary and pin == digest
        return enrollment | _drill_envelope()

    monkeypatch.setattr(local, "qualify_focused", focused)
    monkeypatch.setattr(gate.rolling, "qualify", enroll)
    return binary, log


@pytest.mark.parametrize(
    "change",
    [
        "complete",
        "selected",
        "missing-library",
        "wrong-export",
        "missing-case",
        "skipped",
        "substitute-export",
        "substitute-sdk",
        "substitute-driver",
        "substitute-config",
        "substitute-proxy",
        "substitute-library",
    ],
)
def test_embedded_kms_receipt(tools, tmp_path, monkeypatch, capsys, change):
    binary, _, proxy, _ = tools
    focus = local.EMBEDDED_KMS_FOCUS
    assert local.FOCUSED[focus] is local.SDK_RECOVERY
    cases = sorted(local.expected_cases(local.SDK_RECOVERY))
    assert len(cases) == 19
    subset = change in ("selected", "skipped")
    expected = cases[:1] if subset else cases
    tests = tmp_path / "tests"
    sdk = tmp_path / "src/antfly_embedded/__init__.py"
    library = tmp_path / "libantfly"
    sdk.parent.mkdir(parents=True)
    sdk.write_bytes(b"sdk")
    library.write_bytes(b"library")
    (tests / "data").mkdir(parents=True)
    for name in local.KMS_EXPORTS:
        export = tests / "data" / name
        export.write_bytes((local.EMBEDDED / "data" / name).read_bytes())
    if change == "wrong-export":
        export.write_bytes(b"wrong version")
    drivers = (
        "conftest.py",
        "kms_fixture.py",
        "test_file_encryption.py",
        "test_kms_encryption.py",
        "test_protected_tables.py",
    )
    for name in drivers:
        (tests / name).write_bytes(b"driver")
    (tmp_path / "pyproject.toml").write_bytes(b"config")
    monkeypatch.setattr(local, "EMBEDDED", tests)
    for key in ("ANTFLY_LIBRARY", "ANTFLY_KMS_TEST_TLS_PROXY", "AWS_PROFILE"):
        monkeypatch.setenv(key, "ambient")
    calls = []

    def run(command, *, cwd, env, **kwargs):
        assert cwd == tests
        assert command[command.index("-c") + 1] == "../pyproject.toml"
        assert env["ANTFLY_BINARY"] == str(binary)
        assert env["ANTFLY_LIBRARY"] == str(library)
        assert env["ANTFLY_KMS_TEST_TLS_PROXY"] == str(proxy)
        assert env["ANTFLY_LITE_REQUIRE_LIBRARY"] == "1"
        assert env["PYTHONPATH"] == str(sdk.parents[1])
        assert env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] == "1"
        assert "AWS_PROFILE" not in env
        if subset:
            assert command[-1] == cases[0]
        calls.append(command)
        path = next(
            Path(arg.split("=", 1)[1])
            for arg in command
            if arg.startswith("--junitxml=")
        )
        suite = results(path, expected[1:] if change == "missing-case" else expected)
        if change == "skipped":
            ET.SubElement(suite.find("testcase"), "skipped")
            ET.ElementTree(suite).write(path)
        if change.startswith("substitute-"):
            target = {
                "substitute-proxy": proxy,
                "substitute-library": library,
                "substitute-export": export,
                "substitute-sdk": sdk,
                "substitute-driver": tests / "kms_fixture.py",
                "substitute-config": tmp_path / "pyproject.toml",
            }[change]
            # Same contents and a different file generation.
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    monkeypatch.setattr(local.subprocess, "run", run)
    args = [
        "local_transport",
        "--focus",
        focus,
        "--binary",
        str(binary),
        "--proxy",
        str(proxy),
    ]
    if change != "missing-library":
        args.extend(["--embedded-library", str(library)])
    if subset:
        args.extend(["--case", cases[0]])
    monkeypatch.setattr(sys, "argv", args)
    if change not in ("complete", "selected"):
        with pytest.raises(SystemExit) as exc:
            local.main()
        assert exc.value.code == 1
        output = capsys.readouterr()
        assert output.out == ""
        reason = {
            "missing-library": "requires --embedded-library",
            "wrong-export": "released KMS migration export does not match",
            "missing-case": "missing required tests",
            "skipped": "required test did not pass",
        }.get(change, "changed during qualification")
        assert reason in output.err
        assert len(calls) == int(change not in ("missing-library", "wrong-export"))
        return
    local.main()
    report = json.loads(capsys.readouterr().out)
    assert len(calls) == 1
    assert report["passed"] == expected
    assert (
        report["scope"]
        == "local-loopback/" + ("selected-cases/" if subset else "") + focus
    )
    assert set(report["sha256"]) == {"antfly", "embedded", "proxy", "openssl"}
    assert "released_cli_version" not in report
    assert report["embedded_kms"] == {
        "released_exports": local.KMS_EXPORTS,
        "python_sdk_source": canonical_json_sha256(
            {"__init__.py": hashlib.sha256(b"sdk").hexdigest()}
        ),
        "driver": canonical_json_sha256(
            {
                "pyproject.toml": hashlib.sha256(b"config").hexdigest(),
                **{name: hashlib.sha256(b"driver").hexdigest() for name in drivers},
            }
        ),
    }
    if subset:
        assert report["selection"] == {
            "focus": focus,
            "focus_case_count": 19,
            "requested": expected,
        }
    else:
        assert "selection" not in report
