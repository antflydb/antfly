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

"""Run the public route matrix against one combined Antfly executable."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
# These routes have explicit negative assertions in the distributed fixtures.
# No other 4xx, including an incidental failure before a retry, earns credit.
REJECTIONS = {
    "GET /db/v1/connections/chatgpt/accounts": 403,
    "GET /db/v1/connections/chatgpt/attempts/{attempt_id}": 403,
    "GET /db/v1/connections/{connection_id}/chatgpt/models": 403,
    "POST /db/v1/connections/chatgpt/authorize": 403,
    "POST /db/v1/connections/{connection_id}/chatgpt/disconnect": 403,
    "GET /db/v1/tables/{tableName}/storage/migrations/{jobId}": 400,
    "POST /db/v1/tables/{tableName}/storage/migrations": 400,
    "POST /db/v1/tables/{tableName}/storage/migrations/{jobId}": 400,
}


# A gateway can take a different path from the metadata public listener.
# Require the same lifecycle on each role on the two copies of the binary.
CATALOG_DISPATCH = (
    "test_replication_recovery.py::test_public_metadata_catalog_dispatch[{engine}]"
)
CATALOG_CAPABILITY_FIELDS = (
    "catalog_features",
    "catalog_routing_protocol_min",
    "catalog_routing_protocol_max",
)
_TABLE = "/db/v1/tables/{tableName}"
_INDEX = _TABLE + "/indexes/{indexName}"
_ENRICHMENT = _TABLE + "/artifacts/{artifactName}/enrichment"
CATALOG_ROLES = {
    "metadata": (
        f"POST {_TABLE}",
        f"PUT {_TABLE}/schema",
        f"POST {_INDEX}",
        f"DELETE {_INDEX}",
        f"PUT {_ENRICHMENT}",
        f"DELETE {_ENRICHMENT}",
        f"DELETE {_TABLE}",
    ),
    "data": (f"GET {_TABLE}", f"POST {_INDEX}", f"GET {_INDEX}", f"DELETE {_INDEX}"),
}


_SCOPED_TABLE = (
    "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}"
)
_SCOPED_PRIVACY = _SCOPED_TABLE + "/privacy"
_STORE_ROOT = (
    "test_backup_restore.py::test_store_root_enrollment_survives_cold_catalog[{engine}]"
)
_ENROLLMENT_STATUS = "POST /db/v1/store-roots/enrollment-status"
_DISCOVERY = "test_metadata_mutation_discovery.py::"
_CREATE_REPLY = (
    _DISCOVERY + "test_create_commit_lost_reply_is_observed_without_redelivery"
)
_SCHEMA_REPLY = (
    _DISCOVERY
    + "test_schema_commit_lost_reply_is_observed_without_redelivery[schema_reply-{engine}]"
)
_DROP_REPLY = (
    _DISCOVERY
    + "test_lost_drop_reply_cannot_retire_a_same_name_successor[drop_reply-{engine}]"
)
_INTEGRITY = "test_relational_integrity_recovery.py::"
MANAGED_ENROLLMENT = "test_managed_enrollment.py::test_managed_enrollment_publishes_after_pgwire_client_disconnect"
_MANAGED_HANDOFF = MANAGED_ENROLLMENT + "[relational-handoff-{engine}]"
_ABORT_REPLY = _DISCOVERY + "test_dag_abort_recovers_lost_metadata_reply"
_LABEL_REPLY = (
    _DISCOVERY
    + "test_schema_label_recovers_lost_reply_on_cold_metadata_quorum[label_reply-{engine}]"
)
_LABEL_REFUSAL = _DISCOVERY + "test_label_decoder_refusal_requires_owner_proof"
_OCC_ABORT = (
    "test_transactions.py::test_replicated_stale_occ_recovers_lost_abort_and_status"
)
_COMMIT = "POST /db/v1/transactions/commit"
_COHORT_REPLY = (
    _DISCOVERY + "test_backup_observes_admitted_cohort_after_reply_and_read_loss"
)
_GROUPED_GRAPH = "test_grouped_sources.py::test_distributed_grouped_generation_survives_cold_data_quorum[{engine}]"
_BATCH = f"POST {_TABLE}/batch"

# A setup request can use the same route as the failed mutation. Require
# the outcome the test explicitly asserted on its own gateway response.
GATEWAY_OUTCOMES = {
    _LABEL_REPLY: ("POST /db/v1/sql", 409, "ddl_outcome_unknown"),
    _LABEL_REFUSAL + "[denied-{engine}]": (
        "POST /db/v1/sql",
        503,
        "ddl_decoder_unavailable",
    ),
    _LABEL_REFUSAL + "[unproven-{engine}]": (
        "POST /db/v1/sql",
        409,
        "ddl_outcome_unknown",
    ),
    _OCC_ABORT + "[lost-abort-status-{engine}]": (_COMMIT, 409, "stateless_aborted"),
    _OCC_ABORT + "[lost-abort-all-status-{engine}]": (
        _COMMIT,
        500,
        "stateless_outcome_unknown",
    ),
    _GROUPED_GRAPH: (f"PUT {_ENRICHMENT}", 409, "artifact_producer_in_use"),
    _STORE_ROOT: (_ENROLLMENT_STATUS, 503, "MetadataMutationOutcomeUnknown"),
    _CREATE_REPLY + "[create_unconfirmed-{engine}]": (
        f"POST {_TABLE}",
        409,
        "unknown-v1",
    ),
    _SCHEMA_REPLY: (f"PUT {_TABLE}/schema", 409, "unknown-v1"),
    _DROP_REPLY: (f"DELETE {_TABLE}", 409, "unknown-v1"),
    _COHORT_REPLY + "[cohort_unconfirmed-{engine}]": (
        "POST /db/v1/backup",
        409,
        "backup_outcome_ambiguous",
    ),
    _ABORT_REPLY + "[abort-{engine}]": (_BATCH, 409, "graph_cycle"),
    _ABORT_REPLY + "[unconfirmed-abort-{engine}]": (
        _BATCH,
        409,
        "transaction_outcome_unknown",
    ),
}


def gateway_outcome_failures(routes, cases):
    for case, (operation, status, outcome) in GATEWAY_OUTCOMES.items():
        if case not in cases:
            continue
        expected = {"test": case, "role": "data", "status": status, "outcome": outcome}
        if expected not in routes.get(operation, {}).get("matched_outcomes", ()):
            yield f"Missing paired data gateway outcome {outcome} for {operation} in {case}"


_READ_DOCUMENT = f"GET {_TABLE}/documents/{{key}}"
_ARTIFACT_REPLAY = "test_distributed_artifact_replay.py::test_distributed_"
_REPROCESS_JOB = _TABLE + "/artifacts/{artifactName}/reprocess-jobs/{jobId}"
_CONFORMANCE = "test_replication_conformance.py::"
_BACKUP_RECOVERY = "test_backup_restore.py::test_"
_RESTORE_JOB = ("POST /db/v1/restore", "GET /db/v1/restore/jobs/{job_id}")
_REVIEW = _TABLE + "/resolvers/{resolverName}/reviews"
_FEED = "/db/v1/changefeeds/{feed_id}"
_RECOVERY_CASES = (
    (ROOT / "replication_recovery_matrix.txt").read_text(encoding="utf-8").splitlines()
)
RECOVERY_ROLES = {
    # A successful setup request alone cannot qualify a recovery workflow.
    _GROUPED_GRAPH: {
        "data": (
            f"PUT {_ENRICHMENT}",
            f"GET {_TABLE}/artifacts",
            f"POST {_INDEX}",
            _BATCH,
            f"POST {_TABLE}/query",
        ),
    },
    **{
        "test_cypher_cluster.py::test_" + case: {
            "data": ("GET /db/v1/graphs", "GET /db/v1/tables"),
        }
        for case in (
            "authenticated_cypher_across_replicated_owner_nodes[{engine}]",
            "authenticated_cypher_mutations_on_replicated_owners[{engine}]",
            "authenticated_cypher_postimage_policy_on_replicated_owners[{engine}]",
            "authenticated_cypher_producer_postimages_on_replicated_owners[False-{engine}]",
            "authenticated_cypher_producer_postimages_on_replicated_owners[True-{engine}]",
            "authenticated_cypher_storage_contract_on_replicated_owners[{engine}]",
            "cypher_receipt_recovers_owner_loss_during_index_visibility[{engine}]",
        )
    },
    **{
        "test_catalog_resilience.py::test_" + case + "[{engine}]": {
            "data": ("GET /db/v1/cluster",),
        }
        for case in (
            "report_baseline_fragments_large_group_and_batches_neighbors",
            "report_baseline_resumes_on_a_cold_quorum_and_keeps_partial_inventory_invisible",
            "schema_progress_batches_validate_apply_and_replay",
            "sparse_embedding_activity_keeps_the_report_cursor",
        )
    },
    "test_context_sources_auth.py::test_protected_voter_artifact_policies[{engine}-protected]": {
        "data": (
            _BATCH,
            f"PUT {_TABLE}/artifacts/{{artifactName}}/enrichment",
            f"GET {_TABLE}/documents/{{key}}/artifacts/{{artifactName}}/dependencies",
            f"POST {_TABLE}/dependencies/impact",
        ),
    },
    _ARTIFACT_REPLAY
    + "maintenance_jobs_reject_recreated_table_after_issuer_restart[{engine}]": {
        "data": (
            f"DELETE {_TABLE}",
            f"GET {_REPROCESS_JOB}",
            f"POST {_REPROCESS_JOB}/cancel",
            f"GET {_TABLE}/repair/jobs/{{jobId}}",
            f"POST {_TABLE}/repair/jobs/{{jobId}}/cancel",
        ),
    },
    **{
        f"test_distributed_query_finalization.py::test_{operation}[{count}-{{engine}}]": {
            "data": (_BATCH, f"POST {_TABLE}/query"),
        }
        for count in (1, 2)
        for operation in (
            "distributed_query_applies_pruner",
            "distributed_query_applies_reranker",
            "retained_query_finalizes_capture_replay_and_cursor_windows",
        )
    },
    "test_resolver_curation.py::test_distributed_curator_review_decisions_survive_restart[resolution-{engine}]": {
        "data": (_BATCH, f"GET {_REVIEW}", f"POST {_REVIEW}/{{reviewId}}"),
    },
    **{
        "test_changefeed_cluster.py::test_" + case: {
            "data": (_BATCH, f"GET {_FEED}/events", f"POST {_FEED}/ack"),
        }
        for case in (
            "dag_changefeed_replays_snapshot[cold-{engine}]",
            "dag_changefeed_replays_snapshot[live-{engine}]",
            "initial_fk_child_changefeed_streams_cascade[child-{engine}]",
            "initial_fk_child_changefeed_streams_cascade[family-{engine}]",
        )
    },
    "test_graph.py::test_hosted_dag_source_rejects_stale_activation_fences[dag_activation_source_fences-{engine}]": {
        "data": (_BATCH, f"POST {_INDEX}", f"GET {_INDEX}"),
    },
    _INTEGRITY
    + "test_initial_fk_publishes_sql_identity_counter[definition_copy-{engine}]": {
        "data": ("POST /db/v1/sql", f"GET {_TABLE}/constraints/status"),
    },
    _INTEGRITY + "test_publish_not_valid_fk_with_existing_rows[sql-{engine}]": {
        "data": ("POST /db/v1/sql", _BATCH, _READ_DOCUMENT),
    },
    **{
        f"test_system_catalog.py::test_distributed_{operation}[{{engine}}]": {
            "data": ("POST /db/v1/sql", "POST /db/v1/sql/operations/status"),
        }
        for operation in (
            "connected_subscription_recovers_with_credential_issuer",
            "connected_subscription_resumes_after_cold_majorities",
            "disabled_subscription_survives_cold_majorities",
            "sql_security_labels_survive_cold_majority",
        )
    },
    **{
        f"test_transactions.py::test_replicated_occ_cross_table_commit[{mode}-{{engine}}]": {
            "data": (_BATCH, "POST /db/v1/transactions/commit", _READ_DOCUMENT),
        }
        for mode in ("write", "write-remote")
    },
    _BACKUP_RECOVERY
    + "distributed_partial_backup_reuses_id_after_cold_catalog[portable-{engine}]": {
        "data": ("POST /db/v1/backup", "GET /db/v1/backups"),
    },
    **{
        _BACKUP_RECOVERY + case: {
            "metadata": _RESTORE_JOB,
            "data": (_BATCH, _READ_DOCUMENT),
        }
        for case in (
            "published_restore_splits_middle_range_and_recovers_cold_quorums[{engine}]",
            "published_restore_splits_under_write_load[{engine}]",
        )
    },
    **{
        _BACKUP_RECOVERY
        + f"three_by_three_mixed_relational_restore_survives_coordinator_and_owner_crash[{mode}-{{engine}}]": {
            "metadata": _RESTORE_JOB,
            "data": (
                f"POST {_TABLE}/rows/mutate",
                f"POST {_TABLE}/rows/query",
                _READ_DOCUMENT,
            ),
        }
        for mode in ("native-legacy-tree", "portable")
    },
    **{
        _BACKUP_RECOVERY + operation + "[{engine}]": {"data": (_BATCH, _READ_DOCUMENT)}
        for operation in (
            "oversized_split_accepts_first_cross_shard_write_after_cold_restart",
            "three_by_three_automatically_admits_online_document_merge",
            "three_by_three_automatically_merges_undersized_shards",
            "three_by_three_automatically_splits_oversized_shard",
        )
    },
    **{
        case: {"data": (_BATCH, f"POST {_TABLE}/query")}
        for case in _RECOVERY_CASES
        if case.startswith("test_resolution.py::")
    },
    # Owner recovery needs SQL on both data listeners. A successful
    # constraint poll or a table create cannot establish this path.
    **{
        case: {"data": ("POST /db/v1/sql",)}
        for case in _RECOVERY_CASES
        if case.startswith("test_sql_boot_enrollment.py::")
    },
    "test_scaling.py::test_vopr_topology_survives_cold_quorums[{engine}]": {
        "data": (_BATCH, _READ_DOCUMENT, f"POST {_TABLE}/query"),
    },
    "test_joins.py::test_replicated_joins_preserve_multiplicity_after_cold_quorum[{engine}]": {
        "data": (_BATCH, f"POST {_TABLE}/query", _READ_DOCUMENT),
    },
    **{
        f"test_system_catalog.py::test_distributed_scoped_join_keeps_literal_lookalikes_separate[{count}-{{engine}}]": {
            "data": (f"POST {_SCOPED_TABLE}/batch", f"POST {_SCOPED_TABLE}/query"),
        }
        for count in (1, 8)
    },
    **{
        _CONFORMANCE + case: {"data": (_BATCH, _READ_DOCUMENT)}
        for case in (
            "test_identified_increment_survives_lost_reply_and_restart[{engine}]",
            "test_identified_insert_replays_after_schema_change[{engine}-False]",
            "test_concurrent_ordinary_increments_survive_recovery[{engine}]",
            "test_concurrent_identified_increment_survives_recovery[{engine}]",
            "test_identified_increment_across_graph_admission[{engine}]",
        )
    },
    **{
        case: {"data": (_BATCH, f"POST {_TABLE}/query")}
        for case in (
            _CONFORMANCE + "test_concurrent_statement_consistency[{engine}]",
            "test_distributed_query_finalization.py::test_distributed_sorted_first_page_uses_typed_statement_window[{engine}]",
            "test_distributed_query_finalization.py::test_distributed_sorted_snapshot_rechecks_reader_grant[{engine}]",
            "test_statement_merge.py::test_statement_merge_survives_cold_quorums[left-{engine}]",
            "test_statement_merge.py::test_statement_merge_survives_cold_quorums[right-lost-ack-{engine}]",
            "test_statement_merge.py::test_statement_merge_survives_cold_quorums[split-receiver-{engine}]",
            "test_statement_merge.py::test_statement_merge_survives_cold_quorums[split-donor-lost-ack-{engine}]",
        )
    },
    **{
        _OCC_ABORT + f"[{mode}-{{engine}}]": {"data": (_BATCH, _COMMIT, _READ_DOCUMENT)}
        for mode in ("lost-abort-status", "lost-abort-all-status")
    },
    "test_online_merge_recovery.py::test_pending_coordinator_begin_confirms_original_batch"
    "[pending_coordinator-{engine}]": {"data": (_BATCH, _READ_DOCUMENT)},
    **{
        "test_online_merge_recovery.py::test_active_dag_merge_after_two_splits"
        f"[{role}-snapshot-{{engine}}]": {
            "data": (f"POST {_INDEX}", _BATCH, f"POST {_TABLE}/query"),
        }
        for role in ("donor", "receiver", "third-shard")
    },
    "test_graph.py::test_active_dag_survives_source_shard_split[{engine}]": {
        "data": (f"POST {_INDEX}", _BATCH, _READ_DOCUMENT),
    },
    "test_graph.py::test_identified_dag_reservation_rejects_after_index_removal"
    "[identified_graph_admission-{engine}]": {
        "data": (f"DELETE {_INDEX}", _READ_DOCUMENT),
    },
    # Require both the model change and a successful advance of its job.
    # Creating the original enrichment cannot stand in for the PATCH.
    **{
        _ARTIFACT_REPLAY + case: {
            "data": (f"PATCH {_ENRICHMENT}", f"POST {_REPROCESS_JOB}/advance"),
        }
        for case in (
            "generator_rotation[leaf-{engine}]",
            "generator_rotation[downstream-{engine}]",
            "pdf_reader_rotation[{engine}]",
        )
    },
    "test_distributed_privacy.py::test_distributed_privacy_scan_recovers_lost_submission_reply[{engine}]": {
        "data": (
            f"PUT {_SCOPED_PRIVACY}",
            f"POST {_SCOPED_PRIVACY}/scans",
            f"GET {_SCOPED_PRIVACY}/scans/{{scanId}}",
        ),
    },
    _STORE_ROOT: {"data": ("POST /db/v1/store-roots/enroll", _ENROLLMENT_STATUS)},
    _DISCOVERY
    + "test_backup_restore_discovers_leader_past_stalled_topology[{engine}]": {
        "metadata": _RESTORE_JOB,
        "data": (_READ_DOCUMENT,),
    },
    _DISCOVERY
    + "test_catalog_mutations_do_not_wait_for_diagnostic_status[all-{engine}]": {
        "data": ("POST /db/v1/databases/{databaseName}",),
    },
    _COHORT_REPLY + "[cohort_reply-{engine}]": {
        "data": ("POST /db/v1/backup", "GET /db/v1/backups"),
    },
    _COHORT_REPLY + "[cohort_unconfirmed-{engine}]": {"data": ("GET /db/v1/backups",)},
    _CREATE_REPLY + "[create_reply-{engine}]": {
        "data": (f"POST {_TABLE}", f"GET {_TABLE}"),
    },
    _CREATE_REPLY + "[create_unconfirmed-{engine}]": {"data": (f"GET {_TABLE}",)},
    _SCHEMA_REPLY: {"data": (f"GET {_TABLE}",)},
    _LABEL_REPLY: {"data": ("POST /db/v1/sql", "POST /db/v1/sql/operations/status")},
    _LABEL_REFUSAL + "[denied-{engine}]": {"data": ("POST /db/v1/sql",)},
    _LABEL_REFUSAL + "[unproven-{engine}]": {"data": ("POST /db/v1/sql",)},
    _DROP_REPLY: {"data": (f"POST {_TABLE}", f"GET {_TABLE}")},
    _MANAGED_HANDOFF: {
        "metadata": (
            "POST /db/v1/sql",
            "POST /db/v1/sql/prepared",
            "POST /db/v1/sql/prepared/{prepared_id}/execute",
        ),
    },
    # MCP verifies its own JSON-RPC receipt. Only the public REST operations
    # observing and using the published table count toward OpenAPI coverage.
    _INTEGRITY
    + "test_mcp_initial_fk_retains_publication_identity_after_cold_quorum[{engine}]": {
        "data": (f"GET {_TABLE}", f"GET {_TABLE}/constraints/status", _BATCH),
    },
    _INTEGRITY
    + "test_initial_not_valid_fk_enforces_new_rows_after_cold_restart[{engine}]": {
        "data": (
            f"POST {_TABLE}",
            f"GET {_TABLE}/schema/publication",
            _BATCH,
            _READ_DOCUMENT,
        ),
    },
    _INTEGRITY
    + "test_initial_partial_fk_builds_parent_support_before_publishing[{engine}]": {
        "data": (f"POST {_TABLE}", f"GET {_TABLE}", _BATCH),
    },
    _DISCOVERY
    + "test_dag_commit_recovers_lost_metadata_handoff_reply[prepared_handoff_reply-{engine}]": {
        "data": (_BATCH, _READ_DOCUMENT),
    },
    _ABORT_REPLY + "[abort-{engine}]": {"data": (_READ_DOCUMENT,)},
    _ABORT_REPLY + "[unconfirmed-abort-{engine}]": {"data": (_READ_DOCUMENT,)},
    **{
        "test_online_merge_recovery.py::test_backup_checkpoint_dispatch"
        f"[{role}-backup_pin_reply-{{engine}}]": {role: ("POST /db/v1/backup",)}
        for role in ("metadata", "data")
    },
}


def listener_failures(routes, case, requirements):
    for role, operations in requirements.items():
        for operation in operations:
            matches = routes.get(operation, {}).get("matched_by_role", {})
            if case not in matches.get(role, ()):
                yield f"Missing paired {role} dispatch for {operation}"


def catalog_dispatch_failures(routes):
    yield from listener_failures(routes, CATALOG_DISPATCH, CATALOG_ROLES)


def supports_hosted_catalog(advertised):
    if not isinstance(advertised, dict) or any(
        type(advertised.get(name)) is not int for name in CATALOG_CAPABILITY_FIELDS
    ):
        return False
    # The authenticated three-voter fixture has command ownership and
    # peer maintenance credentials. Keep unknown higher bits for comparison.
    features, minimum, maximum = (
        advertised[name] for name in CATALOG_CAPABILITY_FIELDS
    )
    return (
        0 <= features < 1 << 32
        and features & 0xFFFF == 0xFFFF
        and 0 < minimum <= 2 <= maximum < 1 << 16
    )


def catalog_capability_failures(build):
    observations = build.get("catalog_capabilities", {})
    for engine in ("raft", "quepaxa"):
        if not supports_hosted_catalog(observations.get(engine)):
            yield f"Missing or invalid {engine} hosted catalog capabilities"
    if observations.get("raft") != observations.get("quepaxa"):
        yield f"Different hosted catalog capabilities: {observations}"


def scenarios(include_recovery=False, include_loopback_s3=False):
    cases = (ROOT / "replication_matrix.txt").read_text(encoding="utf-8").splitlines()
    if include_recovery:
        cases.extend(_RECOVERY_CASES)
    if include_loopback_s3:
        cases.extend(
            "test_backup_publication.py::test_distributed_s3_publication_after_cold_catalog"
            f"[{fault}-{backup_format}-{{engine}}]"
            for fault in (
                "decision",
                "aggregate",
                "unavailable",
                "decision_unavailable",
                "cleanup_conflict",
                "marker_full",
            )
            for backup_format in ("native", "portable")
        )
    return cases


def node_ids(cases):
    if not cases or len(set(cases)) != len(cases):
        raise ValueError("Expected a nonempty list of unique matrix scenarios")
    for case in cases:
        if case.count("{engine}") != 1:
            raise ValueError(f"Expected one engine parameter in {case}")
        for engine in ("raft", "quepaxa"):
            yield case.format(engine=engine)


def _rejection_cases(operation, row):
    status = REJECTIONS[operation]
    if any(row["observed"].values()):
        return set()
    return {
        entry["test"]
        for entry in row["matched_rejections"]
        if entry["role"] == "data" and entry["status"] == status
    }


def scenario_failures(report, cases, digest):
    """Check a set of paired workloads independently of OpenAPI completeness."""
    if report["excluded_binary_changes"]:
        yield "A binary changed during the run"
    if len(report["builds"]) != 1:
        yield "Expected exactly one set of binaries"
    else:
        build = report["builds"][0]
        for role in ("metadata", "data", "cli"):
            if build[f"{role}_sha256"] != digest:
                yield f"Unexpected {role} executable"
        if CATALOG_DISPATCH in cases:
            yield from catalog_capability_failures(build)
        expected = set(node_ids(cases))
        observed = set(build["tests"])
        for node in sorted(expected - observed):
            yield f"Missing passing case {node}"
        for node in sorted(observed - expected):
            yield f"Unexpected case {node}"

    if CATALOG_DISPATCH in cases:
        yield from catalog_dispatch_failures(report["routes"])
    yield from gateway_outcome_failures(report["routes"], cases)
    for case, roles in RECOVERY_ROLES.items():
        if case in cases:
            yield from listener_failures(report["routes"], case, roles)

    paired = set()
    for operation, row in report["routes"].items():
        if operation in REJECTIONS:
            paired.update(_rejection_cases(operation, row))
        else:
            paired.update(row["matched"])
    for case in sorted(set(cases) - paired):
        yield f"No common route on the same server role for {case}"


def failures(report, cases, digest):
    """Require the paired workloads and the entire public operation surface."""
    yield from scenario_failures(report, cases, digest)
    for operation, row in report["routes"].items():
        if operation in REJECTIONS:
            status = REJECTIONS[operation]
            if not _rejection_cases(operation, row):
                yield f"Expected only paired HTTP {status} rejections for {operation}"
        elif not row["matched"]:
            yield f"No paired success for {operation}"
    for operation in sorted(REJECTIONS.keys() - report["routes"].keys()):
        yield f"Obsolete rejection expectation for {operation}"


def publish_report(output, report, *, incomplete=False):
    if incomplete:
        report = {
            **report,
            "matrix": {
                "passed": False,
                "failures": ["Matrix run incomplete"],
                "pytest_exit_code": None,
            },
        }
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as stream:
        path = Path(stream.name)
    try:
        path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        path.replace(output)
    finally:
        path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument(
        "--include-recovery",
        action="store_true",
        help="Also require SQL, integrity and grouped-source recovery pairs (needs ANTFLY_WASMTIME_LIB)",
    )
    parser.add_argument(
        "--include-loopback-s3",
        action="store_true",
        help="Require interrupted backup publication on private loopback MinIO (needs minio and aws)",
    )
    args = parser.parse_args()
    if args.include_loopback_s3 and not (shutil.which("minio") and shutil.which("aws")):
        parser.error("--include-loopback-s3 requires minio and aws on PATH")
    if args.include_recovery and not os.environ.get("ANTFLY_WASMTIME_LIB"):
        parser.error("--include-recovery requires ANTFLY_WASMTIME_LIB")
    binary = args.binary.resolve(strict=True)
    if binary.name != "antfly":
        parser.error("The combined executable must be named antfly")
    output = args.report.resolve()
    if output == binary:
        parser.error("The report must be separate from the server executable")
    with binary.open("rb") as executable:
        digest = hashlib.file_digest(executable, "sha256").hexdigest()
    cases = scenarios(args.include_recovery, args.include_loopback_s3)
    env = os.environ.copy()
    if args.include_loopback_s3:
        env["ANTFLY_E2E_LOOPBACK_S3"] = "1"
    else:
        env.pop("ANTFLY_E2E_LOOPBACK_S3", None)
    for name in (
        "ANTFLY_E2E_METADATA_BIN",
        "ANTFLY_E2E_DATA_BIN",
        "ANTFLY_CLI_BIN",
        "ANTFLY_E2E_ROLLING_TARGET_BIN",
    ):
        env.pop(name, None)
    env.update(ANTFLY_BIN=str(binary), ANTFLY_E2E_QUEPAXA="1")
    # Never leave a green verdict from an older invocation during a run.
    publish_report(output, {}, incomplete=True)
    # Only read a report produced by this process, even after collection errors.
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as stream:
        path = Path(stream.name)
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-n0",
                "--tb=short",
                "-p",
                "replication_coverage",
                f"--replication-progress={output}",
                f"--replication-report={path}",
                *node_ids(cases),
            ],
            env=env,
            cwd=ROOT,
            check=False,
        )
        if path.stat().st_size:
            report = json.loads(path.read_text(encoding="utf-8"))
            errors = list(failures(report, cases, digest))
        else:
            # A killed pytest child can leave a partial report. It is
            # diagnostic only, even if the last teardown was recorded.
            report = json.loads(output.read_text(encoding="utf-8"))
            errors = ["No final route observations were recorded"]
        report["matrix"] = {
            "include_recovery": args.include_recovery,
            "include_loopback_s3": args.include_loopback_s3,
            "binary_sha256": digest,
            "pytest_exit_code": result.returncode,
            "failures": errors,
            "passed": result.returncode == 0 and not errors,
        }
        path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        path.replace(output)
        for error in errors:
            print(error, file=sys.stderr)
        if "operations" not in report:
            return result.returncode or 1
        print(
            f"{report['matched']} paired successes, {report['rejected_only']} paired rejections, {report['operations']} routes"
        )
        return result.returncode or int(bool(errors))
    finally:
        path.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
