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

"""Run the packaged loopback transport, key rotation and lake recovery matrix."""

import argparse
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

from . import encryption_qualification as migration
from . import loopback_storage, quepaxa_qualification
from .authority import digest_pinned, pin_file
from .evidence import canonical_json_sha256, file_generation, unique_fields
from .key_dependency import valid_nonempty_pin

ROOT = Path(__file__).resolve().parents[2]
E2E = ROOT / "zig/e2e/antfly"
EMBEDDED = ROOT / "py/packages/embedded/tests"
OUT = ROOT / "zig/zig-out"

MANAGED_COLUMN_CASE = "test_clustered_relational_column_replacement"
MANAGED_COLUMN_ROLES = ("shared-role", "separate-roles")
MANAGED_RANGE_CASE = "test_clustered_managed_relational_range_reads"
MANAGED_SQL_ROWS = 256
MANAGED_SQL_CHECKS = {
    **{
        f"{MANAGED_COLUMN_CASE}[{role}]": [
            role,
            "openpgp-import-replay",
            "cold-reopen",
            "decrypt-revoked",
            "public-retained",
            "import-markers-absent",
        ]
        for role in MANAGED_COLUMN_ROLES
    },
    MANAGED_RANGE_CASE: [
        "bounded-filtered-point",
        f"wide-sparse-{MANAGED_SQL_ROWS}",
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


# Select individual enrollment cases so the checkpoint drill does not
# also run unrelated SQL and upgrade scenarios.
def managed_cases(*variants, columns=False):
    tests = {
        f"test_managed_enrollment_publishes_after_pgwire_client_disconnect[{case}]": (
            None,
        )
        for case in variants
    }
    if columns:
        tests[MANAGED_COLUMN_CASE] = MANAGED_COLUMN_ROLES
    return {"test_managed_enrollment": tests}


# Exercise both catalogs and the QuePaxa ordinary shard host. All three
# profiles still use the protected file cohort's dedicated Raft voters.
MANAGED_CHECKPOINTS = managed_cases(
    *(
        variant + suffix
        for variant in (
            "document-strict-pq-compacted-catchup",
            "document-field-roles-strict-pq-catchup",
            "relational-strict-pq-compacted-catchup",
            "relational-aes-strict-pq-compacted-catchup",
        )
        for suffix in ("", "-quepaxa", "-quepaxa-host")
    )
)

REPLACEMENT_TEST = "test_managed_checkpoint_replacement_cold_reopen"
SUPERSESSION_TEST = "test_managed_checkpoint_supersede_cold_reopen"
REPLACEMENT_CATALOGS = ("raft", "quepaxa")
REPLACEMENT_CASES = {
    f"test_managed_checkpoint_replacement.py::{REPLACEMENT_TEST}[{catalog}]": catalog
    for catalog in REPLACEMENT_CATALOGS
}
SUPERSESSION_CASES = {
    f"test_managed_checkpoint_replacement.py::{SUPERSESSION_TEST}[{catalog}]": catalog
    for catalog in REPLACEMENT_CATALOGS
}
MANAGED_CHECKPOINTS["test_managed_checkpoint_replacement"] = {
    "test_managed_checkpoint_owner_seals_surviving_voter": REPLACEMENT_CATALOGS,
    REPLACEMENT_TEST: REPLACEMENT_CATALOGS,
    SUPERSESSION_TEST: REPLACEMENT_CATALOGS,
}
SNAPSHOT_FOCUS = "managed-snapshot-tls"
RESTORE_FOCUS = "encrypted-quepaxa-restore"
# Number of data voters, replicas per group and assigned workers witnessed
# during the interruption. A suspended quorum retains its original worker.
TAKEOVER_PROFILE = (3, 3, 2)
RESTORE_PROFILES = {
    "test_encrypted_quepaxa_restore_rejects_superseded_worker": TAKEOVER_PROFILE,
    "test_encrypted_quepaxa_restore_resumes_after_same_generation_quorum_loss": (
        3,
        3,
        1,
    ),
    "test_encrypted_quepaxa_restore_verifies_each_shard_roster": (6, 3, 0),
    "test_encrypted_five_voter_cluster_restore_reopens_every_replica": (5, 5, 0),
}
RESTORE_CASES = {
    f"test_backup_restore.py::{test}[quepaxa]": profile
    for test, profile in RESTORE_PROFILES.items()
}
SESSION_FOCUS = "encrypted-session-expiry"
CONTINUITY_FOCUS = "encrypted-session-continuity"
CONTINUITY_CASES = {
    "test_encrypted_raft_session_rollback_retention": "raft",
    "test_encrypted_quepaxa_session_reconnect": "quepaxa",
}
SESSION_CASES = {
    f"test_encrypted_{backend}_session_expiry": (None,)
    for backend in ("raft", "quepaxa")
}
RAFT_CATALOG_CASE = (
    "test_backup_restore.py::test_encrypted_raft_rolling_catalog_rotation"
)
QUEPAXA_CATALOG_CASE = (
    "test_backup_restore.py::test_encrypted_quepaxa_rolling_catalog_rotation"
)
COMPACTED_CATALOG_FOCUS = "quepaxa-compacted-catalog-rotation"
COMPACTED_CATALOG_TEST = "test_encrypted_quepaxa_compacted_catalog_rotation"
COMPACTED_CATALOG_CASE = f"test_backup_restore.py::{COMPACTED_CATALOG_TEST}"
CATALOG_SNAPSHOTS = "quepaxa_catalog_snapshots"
CATALOG_CASES = {
    RAFT_CATALOG_CASE: "raft_catalog_rotation",
    QUEPAXA_CATALOG_CASE: "quepaxa_catalog_rotation",
    COMPACTED_CATALOG_CASE: "quepaxa_compacted_catalog_rotation",
}
DISCONNECT_CASES = {
    f"test_backup_restore.py::test_encrypted_commit_disconnect_cold_receipt[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
REPLICA_FOCUS = "encrypted-replica-recovery"
PAGE_FOCUS = "encrypted-statement-pages"
PAGE_TEST = "test_encrypted_statement_pages"
PAGE_WIDTH = 64
PAGE_CASES = {
    f"{PAGE_TEST}.py::{PAGE_TEST}[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
STATEMENT_FOCUS = "encrypted-statement-recovery"
STATEMENT_TEST = "test_encrypted_statement_recovery_preserves_superseded_receipt"
PENDING_TEST = "test_encrypted_pending_increment_retains_original_acknowledgement"
STATEMENT_PROFILES = {
    "raft": "checkpoint-install-warm-leader-directory-rewrap",
    "quepaxa": "compaction-donor-install-transfer-rotation",
    "hot_standby": "seed-metadata-rewrap-catchup-promotion-restart",
}
STATEMENT_CASES = {
    f"test_replication_conformance.py::{STATEMENT_TEST}[{backend}]": f"{backend}:{profile}"
    for backend, profile in STATEMENT_PROFILES.items()
}
STATEMENT_CASES[f"test_replication_conformance.py::{PENDING_TEST}[hot_standby]"] = (
    "hot_standby:original-electorate-retry-promotion-restart"
)
RESTORE_DRAIN = "test_quepaxa_drain_after_encrypted_restore_takeover"
RESTORE_DRAIN_CASE = f"test_backup_restore.py::{RESTORE_DRAIN}[quepaxa]"
SECONDARY_FOCUS = "encrypted-secondary-index-recovery"
# A mounted Raft volume, a protected directory and a protected transfer
# exercise different boundaries. Bind each case to its actual owner roster.
SECONDARY_PROFILES = {
    "raft_document_cold_majorities": {
        operation: ("raft", 5, "transfer") for operation in ("split", "merge")
    },
    "five_voter_merge_recovers_full_text": {"quepaxa": ("quepaxa", 5, "replica")},
    "five_voter_split_recovers_on_cold_majorities": {
        "quepaxa": ("quepaxa", 5, "replica")
    },
    "volume_raft_relational_index_cold_majorities": {
        f"{policy}-{operation}": ("raft", voters, policy.removesuffix("-five"))
        for policy, voters in (
            ("volume", 3),
            ("directory", 3),
            ("transfer", 3),
            ("transfer-five", 5),
        )
        for operation in ("split", "merge")
    },
    **{
        f"quepaxa_relational_{operation}_recovers_index": {
            "quepaxa": ("quepaxa", 3, "replica"),
            "quepaxa-five": ("quepaxa", 5, "replica"),
        }
        for operation in ("split", "merge")
    },
    "raft_graph_cold_restart": {
        mode: ("raft", 3, "transfer") for mode in ("False", "True")
    },
    "quepaxa_graph_cold_restart": {
        f"{mode}-quepaxa": ("quepaxa", 3, "replica") for mode in ("False", "True")
    },
    "vector_indexes_cold_restart": {
        f"{kind}-{backend}": (backend, 3, protection)
        for kind in (
            "resident",
            "backfill",
            "immediate",
            "generated",
            "chunked",
            "leann",
        )
        for backend, protection in (("raft", "transfer"), ("quepaxa", "replica"))
    },
}
SECONDARY_CASES = {
    f"test_backup_restore.py::test_encrypted_{case}[{parameter}]": profile
    for case, variants in SECONDARY_PROFILES.items()
    for parameter, profile in variants.items()
}
MAINTENANCE_JOB_TEST = (
    "test_distributed_maintenance_jobs_reject_recreated_table_after_issuer_restart"
)
MAINTENANCE_JOB_CASES = {
    f"test_distributed_artifact_replay.py::{MAINTENANCE_JOB_TEST}[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
MIXED_SPLIT = "test_encrypted_mixed_split.py::test_encrypted_mixed_split_cold_restart"
MIXED_MERGE = "test_encrypted_mixed_merge.py::test_encrypted_mixed_merge_rejoin"
MIXED_REJOIN = "test_encrypted_mixed_rejoin.py::test_encrypted_mixed_index_rejoin"
MIXED_INDEX_CASES = {
    **{
        f"{MIXED_SPLIT}[{backend}{suffix}]": (backend, f"split{suffix}")
        for backend in ("raft", "quepaxa")
        for suffix in ("", "-rejoin")
    },
    **{
        f"{MIXED_REJOIN}[{backend}]": (backend, "rotation")
        for backend in ("raft", "quepaxa")
    },
    f"{MIXED_MERGE}[raft]": ("raft", "merge"),
    f"{MIXED_MERGE}[quepaxa]": ("quepaxa", "rollback"),
    f"{MIXED_MERGE}[quepaxa-atomic]": ("quepaxa", "merge"),
    **{
        f"{MIXED_MERGE}[{variant}-sparse]": (backend, "merge-sparse")
        for variant, backend in (("raft", "raft"), ("quepaxa-atomic", "quepaxa"))
    },
    **{
        f"test_encrypted_mixed_merge.py::test_encrypted_generated_sparse_merge_restarts[{variant}]": (
            backend,
            "generated-sparse",
        )
        for variant, backend in (("raft", "raft"), ("quepaxa-atomic", "quepaxa"))
    },
    "test_encrypted_mixed_merge.py::test_encrypted_guarded_merge_adoption_restarts[guarded_adoption]": (
        "quepaxa",
        "merge",
    ),
    "test_encrypted_merge_access.py::test_encrypted_guarded_merge_row_grants": (
        "quepaxa",
        "merge",
    ),
    "test_encrypted_split_access.py::test_encrypted_split_row_grants": (
        "quepaxa",
        "split-rejoin",
    ),
}
NATIVE_FOCUS = "encrypted-native-archives"
SIGNED_NATIVE_FOCUS = "signed-native-primary"
SIGNED_NATIVE = {
    "test_managed_enrollment": {
        "test_native_encrypted_document_lifecycle": (
            "signed",
            "signed-quepaxa",
            "signed-cold-worker",
            "signed-cold-worker-quepaxa",
        )
    },
    "test_hosted_backup_signers": {
        "test_hosted_native_backup_round_trips_with_two_signatures": (
            "data",
            "metadata",
        )
    },
}
CHILD_PROOF_FOCUS = "encrypted-child-proofs"
CHILD_PROOF_TEST = "test_initial_child_pq_floor_survives_metadata_quorum_restart"
ROTATION_FOCUS = "encrypted-managed-rotation"
RECLAIM_FOCUS = "encrypted-retirement-quorum"
RECLAIM_TEST = "test_operator_reclaim_rechecks_catalog_quorum"
RECLAIM_CASES = {
    f"test_managed_retirement_quorum.py::{RECLAIM_TEST}[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
MANAGED_SQL_FOCUS = "encrypted-managed-sql"
STANDBY_FOCUS = "encrypted-standby-recovery"
STANDBY_METADATA_CASE = "test_standby_metadata_seed_activation_and_retirement"
STANDBY_STATEMENT_CASE = "test_standby_promotion_preserves_statement_grants"
STANDBY_UPGRADE_FOCUS = "released-standby-upgrade"
LITE_UPGRADE_FOCUS = "released-lite-upgrade"
LITE_EXPORT_TEST = "test_released_lite_export_to_pinned_encrypted_file"
LITE_EXPORT_CASE = f"test_encrypted_volume_recovery.py::{LITE_EXPORT_TEST}"
RAFT_UPGRADE_FOCUS = "released-raft-verifiers"
ROLL_UPGRADE_FOCUS = "released-raft-rolling"
RESTORE_UPGRADE_FOCUS = "released-restore-jobs"
AUTH_UPGRADE_FOCUS = "released-auth-upgrade"
DIRECTORY_UPGRADE_FOCUS = "released-directory-upgrade"
INDEX_UPGRADE_FOCUS = "released-indexed-upgrade"
TRANSFER_UPGRADE_FOCUS = "released-encrypted-transfer"
RELEASE_VOLUME_FOCUSES = (
    STANDBY_UPGRADE_FOCUS,
    LITE_UPGRADE_FOCUS,
    RAFT_UPGRADE_FOCUS,
    ROLL_UPGRADE_FOCUS,
    RESTORE_UPGRADE_FOCUS,
    INDEX_UPGRADE_FOCUS,
    TRANSFER_UPGRADE_FOCUS,
)
RELEASE_FOCUSES = (*RELEASE_VOLUME_FOCUSES, AUTH_UPGRADE_FOCUS, DIRECTORY_UPGRADE_FOCUS)
RELEASED_CLI_VERSION = "0.3.12"
# Canonical SHA-256 of the name-to-SHA-256 map. The architecture guard
# independently pins each of the eight public receipt files.
RELEASED_PROOFS_SHA256 = (
    "750c742a14689f38b0c958cda44aa20a2a52e46ab06cc845edd9f2bea3f73764"
)
# Keep the frozen export and a live released library as independent gates.
EMBEDDED_UPGRADE_FOCUS = "released-embedded-upgrade"
EMBEDDED_WRITER_FOCUS = "released-embedded-writer"
EMBEDDED_KMS_FOCUS = "embedded-kms"
EMBEDDED_CAPACITY_FOCUS = "embedded-capacity"
EMBEDDED_LIBRARY_ONLY = (EMBEDDED_WRITER_FOCUS, EMBEDDED_CAPACITY_FOCUS)
EMBEDDED_STORAGE_FOCUSES = (EMBEDDED_UPGRADE_FOCUS, *EMBEDDED_LIBRARY_ONLY)
# Reclamation loads the native library from the server test project.
# Only the SDK suites use the embedded project's fixtures and conftest.
EMBEDDED_SUITES = (EMBEDDED_UPGRADE_FOCUS, EMBEDDED_WRITER_FOCUS, EMBEDDED_KMS_FOCUS)
EMBEDDED_FOCUSES = (RECLAIM_FOCUS, EMBEDDED_CAPACITY_FOCUS, *EMBEDDED_SUITES)
# These are the files as stored. The column test also checks the
# decompressed v0.3.12 export before opening it.
KMS_EXPORTS = {
    "field-v0.3.12.afb": "60b03b18c4df37878f4fd0b4e22d08147c457eb5cadbb0878df980c741195718",
    "columns-v0.3.12.afb.gz": "70963d152aa3f7e018b843b4319b7d9c416c08f5d3095e716728240aef8eede2",
}
EMBEDDED_FIXTURE = "plaintext-v0.3.12.zip"
EMBEDDED_FIXTURE_SHA256 = (
    "b3cb70d8cafa1a1fb6fc6898864ca3bd69d6db668fa77930d8f6427f59527ce6"
)
EMBEDDED_SOURCES = ("directory", "lite-v7-export")
STANDBY_TLS_FOCUS = "standby-tls"
STANDBY_TLS_TEST = "test_standby_requires_hybrid_tls_with_private_ca"
STANDBY_TLS_CASES = {
    "test_standby": {STANDBY_TLS_TEST: ("hybrid", "hybrid-mldsa87")},
}
PEER_FOCUS = "consensus-peer-tls"
PEER_DISK_FOCUS = "encrypted-peer-recovery"
TENANT_FOCUS = "encrypted-tenant-sdk"
TENANT_STORAGE_FOCUS = "protected-tenant-recovery"
TENANT_CHAIN_FOCUS = "tenant-chain-recovery"
TENANT_FLEET_FOCUS = "tenant-fleet-recovery"
TENANT_VOLUME_FOCUS = "mounted-tenant-recovery"
TENANT_FOCUSES = (
    TENANT_FOCUS,
    TENANT_STORAGE_FOCUS,
    TENANT_CHAIN_FOCUS,
    TENANT_FLEET_FOCUS,
    TENANT_VOLUME_FOCUS,
)
OWNER_FOCUS = "encrypted-sql-owners"
GO_TLS_FOCUS = "go-sdk-ingress"
CLUSTER_RELAY_FOCUS = "cluster-relay"
CLUSTER_RELAY_TEST = (
    "test_clustered_strict_tls_relay_verifies_both_http_and_pgwire_hops"
)
ISSUER_FOCUS = "oauth-issuer-tls"
S3_FOCUS = "s3-loopback-tls"
S3_CASES = {"test_local_s3_transport": {"test_local_strict_s3_transport": (None,)}}
GCS_FOCUS = "gcs-loopback-tls"
GCS_CASES = {"test_local_gcs_transport": {"test_local_strict_gcs_transport": (None,)}}
LAKE_KMS_FOCUS = "lake-kms"
LAKE_KMS_CASES = {
    "test_lake_kms_mount_reuses_authenticated_unwrap": ("https", "strict-pq"),
    "test_lake_cache_kms_rotation": tuple(
        f"{cache}-{transport}"
        for cache in ("encrypted-cache", "raft-cache", "quepaxa-cache")
        for transport in ("https", "strict-pq")
    ),
}
STORAGE_TOOLS = {
    S3_FOCUS: (("minio", None), ("aws", None)),
    GCS_FOCUS: (("fake-gcs-server", None),),
}
PROXY_ENV = {
    ISSUER_FOCUS: "ANTFLY_ISSUER_PROXY",
    S3_FOCUS: "ANTFLY_S3_TEST_TLS_PROXY",
    GCS_FOCUS: "ANTFLY_GCS_TEST_TLS_PROXY",
    LAKE_KMS_FOCUS: "ANTFLY_KMS_TEST_TLS_PROXY",
    EMBEDDED_KMS_FOCUS: "ANTFLY_KMS_TEST_TLS_PROXY",
}
RANKED_FOCUS = "ranked-grant-revocation"
RANKED_PROOFS = {"local": "mapped-token-expired", "lite": "encrypted-lite-key-revoked"}
RANKED_CASE = "test_standalone_ranked_grant_revocation"
REMOTE_DOCUMENT_FOCUS = "remote-document-grants"
VOTER_GRANT_FOCUS = "encrypted-voter-grants"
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
DERIVED_FOCUS = "encrypted-derived-grants"
SELECTOR_FOCUS = "statement-selector-grants"
RAFT_DERIVED_FOCUS = "encrypted-raft-derived-grants"
QUEPAXA_DERIVED_FOCUS = "encrypted-quepaxa-derived-grants"
DERIVED_BACKENDS = {
    DERIVED_FOCUS: "encrypted-volume",
    RAFT_DERIVED_FOCUS: "encrypted-raft",
    QUEPAXA_DERIVED_FOCUS: "encrypted-quepaxa",
}
DATA_ACCOUNT_FOCUS = "data-account-rotation"
DATA_ACCOUNT_VOTERS = {4: "primary", 5: "metadata", 6: "accounts"}
LOCAL_STORAGE_FOCUS = "local-storage-recovery"
LOCAL_VOLUME_FOCUS = "local-volume-replacement"
_LOCAL_STORAGE_TESTS = {
    LOCAL_STORAGE_FOCUS: {
        "test_local_lite_recovery": "lite",
        "test_local_catalog_rotation": "catalog",
        "test_local_data_rotation": "data",
    },
    LOCAL_VOLUME_FOCUS: {"test_local_volume_replacement": "volumes"},
}
LOCAL_STORAGE_CASES = {
    f"test_local_storage_recovery.py::{test}": case
    for tests in _LOCAL_STORAGE_TESTS.values()
    for test, case in tests.items()
}
VOLUME_FOCUSES = (
    LOCAL_VOLUME_FOCUS,
    EMBEDDED_CAPACITY_FOCUS,
    VOTER_GRANT_FOCUS,
    DATA_ACCOUNT_FOCUS,
    PEER_DISK_FOCUS,
    *RELEASE_VOLUME_FOCUSES,
    DERIVED_FOCUS,
    STANDBY_FOCUS,
    CHILD_PROOF_FOCUS,
    ROTATION_FOCUS,
    MANAGED_SQL_FOCUS,
    "managed-encrypted-checkpoints",
    REPLICA_FOCUS,
    COMPACTED_CATALOG_FOCUS,
    migration.FOCUS,
    migration.TAKEOVER_FOCUS,
    STATEMENT_FOCUS,
    SECONDARY_FOCUS,
    SESSION_FOCUS,
    CONTINUITY_FOCUS,
    NATIVE_FOCUS,
    TENANT_FOCUS,
    TENANT_VOLUME_FOCUS,
    OWNER_FOCUS,
)
PEER_CASES = {
    "test_metadata_raft_requires_post_quantum_tls": ("checkpoint", "hosted-agents"),
    "test_data_raft_requires_post_quantum_tls": (
        "isolated-data-issuer",
        "full-cluster",
    ),
    "test_data_raft_rolling_peer_tls": (None,),
    "test_quepaxa_peers_require_post_quantum_tls": ("cold", "rolling"),
}
# Backend and shard count for every remounted cluster. The rolling
# profiles use the same one-shard workload on both engines.
PEER_STORAGE = {
    "test_data_raft_requires_post_quantum_tls": ("raft", 3),
    "test_data_raft_rolling_peer_tls": ("raft", 1),
    "test_quepaxa_peers_require_post_quantum_tls": ("quepaxa", 1),
}
# Independent expectations for the TLS group, test certificate and outcome.
ISSUER_PROFILES = {
    "default": ("require_hybrid", "X25519MLKEM768", "rsa", True),
    "classical-kex": ("require_hybrid", "CurveP384", "rsa", False),
    "mlkem1024": ("require_mlkem1024", "SecP384r1MLKEM1024", "rsa", True),
    "smaller-group": ("require_mlkem1024", "X25519MLKEM768", "rsa", False),
    "mlkem1024-classical": ("require_mlkem1024", "CurveP384", "rsa", False),
    "strict-classical": ("require_mlkem1024_mldsa87", "CurveP384", "pq", False),
    "strict-smaller": ("require_mlkem1024_mldsa87", "X25519MLKEM768", "pq", False),
    "strict": ("require_mlkem1024_mldsa87", "SecP384r1MLKEM1024", "pq", True),
    "classical-cert": (
        "require_mlkem1024_mldsa87",
        "SecP384r1MLKEM1024",
        "classical",
        False,
    ),
}
ISSUER_VARIANTS = {
    f"{profile}-{mode}": (mode, *expected)
    for profile, expected in ISSUER_PROFILES.items()
    for mode in ("discovery", "direct")
}
ISSUER_CASES = {"test_standalone_oauth_discovery": tuple(ISSUER_VARIANTS)}
ISSUER_TESTS = {
    f"test_auth.py::test_standalone_oauth_discovery[{variant}]": variant
    for variant in ISSUER_VARIANTS
}
GO_TLS_CASES = {
    "test_hybrid_tls_proxy_for_http_and_pgwire": (
        "X25519MLKEM768-rsa:2048",
        "SecP384r1MLKEM1024-rsa:2048",
        "SecP384r1MLKEM1024-ML-DSA-87",
    ),
    "test_strict_tls_relay_verifies_both_http_and_pgwire_hops": (None,),
}
# Select protected variants only. The pre-stamp crash hook is Debug-only.
OWNER_CASES = {
    f"{test}[{variant}{backend}]": (None,)
    for backend in ("raft", "quepaxa")
    for test, variant in (
        (
            "test_sql_boot_pin_survives_metadata_failover_and_owner_restart",
            "protected-",
        ),
        ("test_encrypted_fk_distinct_owners", ""),
        ("test_enrolled_owner_becomes_encrypted_replacement_voter", ""),
        *(
            ("test_encrypted_private_fk_owner_loss", scenario + "-")
            for scenario in (
                "local-parent",
                "remote-parent",
                "both-lost",
                "three-lost",
                "mixed-parents",
                "replicated-stage",
                "replicated-activated",
                "replicated-released",
                "parent-only-stage",
                "parent-only-activated",
                "parent-only-released",
            )
        ),
    )
}

VERIFIER_FOCUS = "checkpoint-verifier-archive"
VERIFIER_ARCHIVE = {
    "test_sql_boot_enrollment": {
        "test_raft_hybrid_enrollment_preserves_pq_pin_across_restart": (None,),
        "test_standalone_boot_refuses_missing_enrolled_signer": (None,),
        "test_sql_boot_preserves_enrolled_verifier_across_restart_and_crash": (None,),
    },
    "test_cli": {"test_released_store_root_proof_status_only": (None,)},
    "test_released_root_proofs": {
        "test_released_receipts_verify_only_with_original_enrollment": (
            "child-fk",
            "fk-child",
        ),
    },
    "test_released_enrollment_archive": {
        "test_released_enrollment_and_hybrid_successor": ("child", "fk"),
    },
    "test_checkpoint_verifier_archive": {
        "test_checkpoint_verifier_archive_roundtrip": (None,),
        "test_checkpoint_verifier_archive_requires_original_digest": (None,),
        "test_checkpoint_verifier_archive_preserves_activation_boundary": (None,),
        "test_checkpoint_verifier_archive_binds_enrollment_to_membership": (None,),
        "test_checkpoint_verifier_archive_rejects_invalid_pairs": (None,),
        "test_checkpoint_verifier_archive_retains_both_root_generations": (None,),
        "test_checkpoint_verifier_archive_pins_one_root_across_promotion": (None,),
        "test_checkpoint_verifier_archive_pins_same_root_pq_generation": ("0", "1"),
        "test_checkpoint_verifier_archive_requires_matching_policy_rows": (None,),
        "test_checkpoint_verifier_archive_validates_managed_rollouts": (None,),
    },
}


QUEPAXA_STATEMENT_CASES = frozenset(
    "test_context_sources_auth.py::test_statement_producer_uses_current_owner_and_api_key_filters"
    f"[encrypted-quepaxa-{shards}]"
    for shards in (1, 3)
)
QUEPAXA_STATEMENT_GRANT = "remote-warm-current-cold-both-revoked"


def derived_matrix(backend):
    planner = {
        "test_query_builder_revocation": {
            "test_query_builder_revocation_across_tool_turns": (backend,),
        },
    }
    replicated = {
        name: (f"1-{backend}", f"3-{backend}")
        for name in (
            "artifact_vector_search_requires_source_access",
            "generated_graph_and_ranked_index_recheck_source_grants",
            "graph_source_qualifiers_preserve_row_grants_and_membership",
            "graph_target_rechecks_its_own_artifact_sources",
        )
    }
    replicated["context_asset_point_projection_requires_source_access"] = (backend,)
    replicated["context_sources_honor_auth_and_row_policies"] = (backend,)
    replicated["statement_producer_uses_current_owner_and_api_key_filters"] = (
        f"{backend}-1",
        f"{backend}-3",
    )
    replicated["passage_generation_rechecks_source_grant"] = (backend,)
    replicated["retrieval_rechecks_grant_before_retry_and_fallback"] = (backend,)
    replicated["lineage_wait_loses_admission"] = (
        f"regrant-{backend}",
        f"withdraw-key-{backend}",
        f"move-row-{backend}",
    )
    replicated["artifact_row_filter_checks_bound_source_image"] = tuple(
        f"{backend}-{source}"
        for source in ("document", "graph", "query", "ordered", "truncated")
    )
    ranked = ("none",)
    if backend in ("encrypted-raft", "encrypted-quepaxa"):
        replicated["shuffle_join_rechecks_right_row_grants"] = (backend,)
        replicated["default_text_rechecks_generated_chunk_source_grants"] = (backend,)
        replicated["implicit_asset_rechecks_generated_answer_grants"] = (backend,)
        replicated["generated_graph_and_ranked_index_recheck_source_grants"] += (
            f"ranked-graph-{backend}",
        )
        ranked += (
            "term",
            "boolean",
            "unproven",
            "multiple",
            "partial",
            "document",
            "live",
            "generated_hit",
            "generated_document",
            "graph",
            "generated_index",
            "generated_live",
            "generated_graph",
        )
    replicated["ranked_snapshot_descendant_requires_unfiltered_source_access"] = tuple(
        f"{backend}-{source}" for source in ranked
    )
    if backend == "encrypted-quepaxa":
        planner["test_query_builder_revocation"][
            "test_query_builder_coordinated_revocation"
        ] = (backend,)
        for name in (
            "artifact_vector_search_requires_source_access",
            "generated_graph_and_ranked_index_recheck_source_grants",
        ):
            replicated[name] += (f"3-populated-{backend}",)
        return {
            **planner,
            "test_context_sources_auth": {
                **{f"test_{name}": values for name, values in replicated.items()},
                "test_encrypted_write_during_producer_backfill": (backend,),
                "test_vector_backfill_with_unrelated_rows": (backend,),
                "test_generated_chunk_replay_after_skipped_backfill": (backend,),
                "test_quepaxa_retrieval_revocation": tuple(
                    f"{mode}-{change}-{backend}"
                    for mode in ("direct", "ranked")
                    for change in ("revoked", "regranted")
                ),
            },
        }
    replicated["retrieval_rechecks_grant_after_model_call"] = (
        f"revoked-{backend}",
        f"regranted-{backend}",
        f"ranked-revoked-{backend}",
        f"ranked-regranted-{backend}",
    )
    if backend == "encrypted-volume":
        replicated["semantic_template_rechecks_grant_before_each_fetch"] = (backend,)
        replicated["hierarchy_unit_scope_preserves_independent_source_grants"] = (
            backend,
        )
    else:
        replicated["encrypted_write_during_producer_backfill"] = (backend,)
    return {
        **planner,
        "test_context_sources_auth": {
            f"test_{name}": values for name, values in replicated.items()
        },
    }


def released_transfer_profile(
    backend,
    kind,
    archive="encrypted-portable",
    *,
    order="direct",
    protection="transfer",
):
    shards = 3 if archive == "encrypted-portable" else 1
    # Each voter owns a session and two stores per shard. Full transfer
    # protection also verifies the root projection and each shard's WAL and apply.
    stores = 3 * (1 + 2 * shards)
    rolling = order != "direct"
    # Only the rolling document source owns an additional control table
    # on each voter. Only the requested table is restored.
    document_control = rolling and kind == "document"
    source_tables = 2 if document_control else 1
    # Each shard retains two control seeds, six distinct writes, one
    # overwritten progress row and a final write. The document archive
    # contributes two original rows, exactly one of which the control
    # upserts. Every destination gets one more write before cold restart.
    rows_per_shard = 10 if rolling else 1
    if document_control:
        rows_per_shard += 1
    return {
        "roll_order": order,
        "backend": backend,
        "storage_mode": kind,
        "backup_format": archive,
        "protection": protection,
        "shards": shards,
        "plaintext_primaries": 3 * shards * source_tables,
        "verified_data_stores": stores if protection == "primary" else 2 * stores,
        "restarted_processes": 6,
        "cold_rows_per_voter": rows_per_shard * shards + 1,
        # All three data voters must reject precommit while every metadata
        # voter is still on the release. Otherwise only the first two do.
        "rejected_rows_per_voter": shards * (3 if order == "data-first" else 2)
        if rolling
        else 0,
    }


RELEASE_ROLL_ORDERS = ("metadata-first", "data-first", "node-order", "leader-first")
RELEASE_ROLLS = {
    f"{ingress}-{size}-{order}-{kind}": dict(
        roll_order=order,
        ingress=ingress,
        storage_mode=kind,
        shards=shards,
        plaintext_primaries=3 * shards,
        cold_rows_per_voter=10 * shards,
        rejected_rows_per_voter=(9 if order == "data-first" else 6)
        if shards > 1
        else 0,
    )
    for ingress in ("leader", "restarted")
    for size, shards in (("single", 1), ("multi", 3))
    for order in RELEASE_ROLL_ORDERS
    for kind in ("document", "relational")
}
RELEASE_ROLL_TEST = "test_released_plaintext_raft_rolling_upgrade"
# Released stores use Raft. A fresh destination and new encryption keys
# do not authorize changing the consensus backend.
RELEASE_TRANSFERS = {
    "test_released_plaintext_raft_to_keyed_raft": {
        f"{profile}-{archive}-{kind}": released_transfer_profile(
            "raft", kind, archive, protection=profile
        )
        for profile in ("primary", "transfer")
        for archive in ("encrypted-portable", "native")
        for kind in ("document", "relational")
    },
    "test_released_plaintext_raft_rolling_encrypted_transfer": {
        f"{order}-raft-{kind}": released_transfer_profile("raft", kind, order=order)
        for order in RELEASE_ROLL_ORDERS
        for kind in ("document", "relational")
    },
}
REPLICA_ARCHIVE_TESTS = {
    "test_encrypted_lost_volume_recovery": (
        "raft-document",
        "raft-relational",
        "quepaxa-restore-document",
        "quepaxa-restore-relational",
    ),
    "test_encrypted_replica_handoff": (
        "document-raft",
        "document-quepaxa",
        "relational-raft",
        "relational-quepaxa",
    ),
}
TENANT_STORAGE_ROUTES = {
    "raft-protected": ("raft", "raft"),
    "quepaxa-protected": ("quepaxa", "quepaxa"),
}
ARCHIVE = {
    "test_kms_encryption": {
        "test_packaged_kms_strict_pq_archive_cold_recovery": ("strict_pq",),
    }
}

SDK_RECOVERY = {
    "test_kms_encryption": {
        **ARCHIVE["test_kms_encryption"],
        "test_sdk_default_kms_hybrid_transport": (
            "default_mlkem768",
            "default_mlkem1024",
        ),
        "test_kms_requires_hybrid_before_sending_keys": ("tls12",),
        "test_sdk_strict_pq_archive_cold_recovery": ("strict_pq",),
        "test_sdk_strict_pq_directory_recovery": ("strict_pq",),
        "test_sdk_strict_pq_directory_rewrap": ("strict_pq",),
        "test_sdk_strict_pq_retained_field_rotation": ("strict_pq",),
        "test_sdk_strict_pq_field_rewrap_revocation": (
            "document-strict_pq",
            "relational-strict_pq",
        ),
        "test_sdk_strict_pq_resume_plaintext_migration": (
            "staged-strict_pq",
            "installed-strict_pq",
        ),
        "test_sdk_strict_pq_resume_released_migration": (
            "document-strict_pq",
            "relational-strict_pq",
        ),
        "test_sdk_strict_pq_managed_rewrap": (
            "before-copy-strict_pq",
            "staged-strict_pq",
            "cancel-staged-strict_pq",
            "verify-staged-strict_pq",
            "published-strict_pq",
        ),
    },
}

FOCUSED = {
    **{
        focus: {"test_local_storage_recovery": {test: (None,) for test in tests}}
        for focus, tests in _LOCAL_STORAGE_TESTS.items()
    },
    EMBEDDED_KMS_FOCUS: SDK_RECOVERY,
    **{focus: derived_matrix(backend) for focus, backend in DERIVED_BACKENDS.items()},
    VERIFIER_FOCUS: VERIFIER_ARCHIVE,
    LITE_UPGRADE_FOCUS: {
        "test_encrypted_volume_recovery": {
            LITE_EXPORT_TEST: (None,),
            "test_pre_encryption_lite_writer_preserves_protected_generation": (None,),
        }
    },
    EMBEDDED_WRITER_FOCUS: {
        "test_directory_writer_upgrade": {
            "test_v0312_directory_graph_encrypted_upgrade": (None,),
            "test_v0312_named_table_upgrade_fences_an_untouched_root": (
                "document",
                "relational",
            ),
        },
    },
    EMBEDDED_UPGRADE_FOCUS: {
        "test_released_plaintext_upgrade": {
            "test_released_lite_physical_rotation": tuple(
                f"{action}-{source}"
                for action in ("rewrap", "rekey")
                for source in EMBEDDED_SOURCES
            ),
            "test_released_plaintext_upgrade": tuple(
                f"{target}-{source}"
                for target in ("lite", "directory")
                for source in EMBEDDED_SOURCES
            ),
            "test_released_image_rejects_inconsistent_metadata": (
                "short-key",
                "short-counter",
                "mixed",
                "schema",
            ),
            "test_seal_released_lite_export_for_streamed_upgrade": (None,),
            "test_released_directory_converts_revisions_before_writes": (None,),
            "test_released_revisions_survive_current_backup_roundtrip": (None,),
            "test_released_cli_cutover_and_interrupted_rewrap": EMBEDDED_SOURCES,
            "test_released_directory_restart_during_staging": (None,),
            "test_released_cli_backup_during_partial_rotation": tuple(
                f"{phase}-{source}"
                for phase in (
                    "original",
                    "rewrap",
                    "rekey",
                    "rewrap-after-writer-exit",
                    "rekey-after-writer-exit",
                )
                for source in EMBEDDED_SOURCES
            ),
        },
    },
    DATA_ACCOUNT_FOCUS: {
        "test_data_auth_rotation": {
            "test_data_voter_account_rotation": ("raft", "quepaxa")
        }
    },
    RAFT_UPGRADE_FOCUS: {
        "test_backup_restore": {
            "test_released_plaintext_raft_verifier_upgrade": tuple(
                f"{order}-{kind}"
                for order in ("metadata-first", "data-first")
                for kind in ("document", "relational")
            )
        },
    },
    ROLL_UPGRADE_FOCUS: {
        "test_backup_restore": {RELEASE_ROLL_TEST: tuple(RELEASE_ROLLS)}
    },
    RESTORE_UPGRADE_FOCUS: {
        "test_backup_restore": {
            "test_released_plaintext_raft_restore_job_survives_upgrade": (
                "portable",
                "native",
            )
        }
    },
    INDEX_UPGRADE_FOCUS: {
        "test_backup_restore": {
            "test_released_plaintext_raft_indexed_recovery": tuple(
                f"raft-{kind}" for kind in ("document", "relational")
            )
        },
    },
    TRANSFER_UPGRADE_FOCUS: {
        "test_backup_restore": {
            name: tuple(variants) for name, variants in RELEASE_TRANSFERS.items()
        }
    },
    AUTH_UPGRADE_FOCUS: {
        "test_standby": {"test_released_auth_store_upgrade": (None,)},
    },
    DIRECTORY_UPGRADE_FOCUS: {
        "test_auth": {
            "test_released_auth_directory_enrollment": ("offline", "serve"),
        },
        "test_lake_sql": {
            "test_released_workflow_directory_enrollment": ("offline", "serve"),
        },
    },
    STANDBY_UPGRADE_FOCUS: {
        "test_standby": {
            "test_released_plaintext_standby_verifier_upgrade": migration.MODES,
        },
    },
    SELECTOR_FOCUS: {
        "test_context_sources_auth": {
            "test_statement_selector_grants_follow_downstream_full_text": (
                "table",
                "graph",
            ),
            "test_statement_selector_native_policy_rechecks_published_membership": (
                None,
            ),
        },
    },
    STANDBY_FOCUS: {
        "test_standby": {
            STANDBY_METADATA_CASE: (None,),
            "test_standby_promotion_preserves_context_vectors": (None,),
            "test_standby_promotion_preserves_artifact_source_access": (None,),
            "test_standby_promotion_preserves_ranked_graph_grants": (None,),
            STANDBY_STATEMENT_CASE: (None,),
            "test_standby_promotion_preserves_cypher_statement_grants": (None,),
        },
    },
    EMBEDDED_CAPACITY_FOCUS: {
        "test_embedded_capacity": {
            "test_embedded_capacity_recovers_without_resubmission": (None,),
        },
    },
    RECLAIM_FOCUS: {
        "test_managed_retirement_quorum": {RECLAIM_TEST: ("raft", "quepaxa")},
    },
    CHILD_PROOF_FOCUS: {
        "test_managed_enrollment": {CHILD_PROOF_TEST: ("raft", "quepaxa")},
    },
    ROTATION_FOCUS: {
        "test_managed_enrollment": {
            "test_live_replica_rotation_waits_for_quorum": ("raft", "quepaxa"),
        }
    },
    MANAGED_SQL_FOCUS: {
        "test_managed_enrollment": {
            MANAGED_COLUMN_CASE: MANAGED_COLUMN_ROLES,
            MANAGED_RANGE_CASE: (None,),
        },
    },
    RESTORE_FOCUS: {
        "test_backup_restore": {test: ("quepaxa",) for test in RESTORE_PROFILES}
    },
    SESSION_FOCUS: {"test_backup_restore": SESSION_CASES},
    CONTINUITY_FOCUS: {
        "test_backup_restore": {name: (None,) for name in CONTINUITY_CASES}
    },
    OWNER_FOCUS: {
        "test_sql_boot_enrollment": OWNER_CASES,
        "test_sql_restore_successor": {
            f"{test}[protected-raft{suffix}]": (None,)
            for test, suffix in (
                ("test_unlogged_restore_terminal_survives_root_succession", "-new"),
                (
                    "test_unlogged_restore_terminal_survives_root_succession",
                    "-overwrite",
                ),
                (
                    "test_unlogged_restore_terminal_survives_root_succession",
                    "-cancel-cutover",
                ),
                (
                    "test_unlogged_restore_terminal_survives_root_succession",
                    "-cancel-fenced",
                ),
                ("test_unlogged_restore_rejects_existing_primary_key_index", ""),
            )
        },
    },
    GO_TLS_FOCUS: {"test_post_quantum_ingress": GO_TLS_CASES},
    CLUSTER_RELAY_FOCUS: {"test_post_quantum_ingress": {CLUSTER_RELAY_TEST: (None,)}},
    ISSUER_FOCUS: {"test_auth": ISSUER_CASES},
    S3_FOCUS: S3_CASES,
    GCS_FOCUS: GCS_CASES,
    LAKE_KMS_FOCUS: {"test_lake_sql": LAKE_KMS_CASES},
    RANKED_FOCUS: {"test_auth": {RANKED_CASE: tuple(RANKED_PROOFS)}},
    VOTER_GRANT_FOCUS: {
        "test_remote_document_revocation": {
            "test_encrypted_voter_read_grant_rejoin": ("raft", "quepaxa")
        }
    },
    REMOTE_DOCUMENT_FOCUS: {
        "test_remote_document_revocation": {
            "test_remote_document_grant_revocation": ("raft", "quepaxa")
        }
    },
    TENANT_VOLUME_FOCUS: {
        "test_tenant_failover": {
            "test_mounted_tenant_streamed_snapshot": tuple(TENANT_STORAGE_ROUTES),
        },
    },
    TENANT_FLEET_FOCUS: {
        "test_tenant_failover": {
            "test_retained_tenant_fleet_recovery": ("raft", "quepaxa"),
            "test_protected_tenant_source_lost_commit_reply": (
                "raft-protected",
                "quepaxa-protected",
            ),
        },
    },
    TENANT_CHAIN_FOCUS: {
        "test_tenant_failover": {
            "test_protected_tenant_chain_receipt": tuple(TENANT_STORAGE_ROUTES),
        },
    },
    TENANT_STORAGE_FOCUS: {
        "test_tenant_failover": {
            "test_protected_tenant_streamed_snapshot": tuple(TENANT_STORAGE_ROUTES),
        },
    },
    TENANT_FOCUS: {
        "test_tenant_failover": {
            "test_encrypted_tenant_sdk": ("transaction", "backup", "delivery"),
            "test_encrypted_tenant_gateway_sdk": (None,),
            "test_encrypted_tenant_streamed_snapshot": ("incremental", "large"),
        }
    },
    STANDBY_TLS_FOCUS: STANDBY_TLS_CASES,
    PEER_FOCUS: {"test_post_quantum_ingress": PEER_CASES},
    PEER_DISK_FOCUS: {
        "test_post_quantum_ingress": {test: PEER_CASES[test] for test in PEER_STORAGE},
    },
    SIGNED_NATIVE_FOCUS: SIGNED_NATIVE,
    NATIVE_FOCUS: {
        "test_backup_restore": {
            **{
                f"test_quepaxa_encrypted_replica_survives_cold_restart[{mode}-data-key-rotation]": (
                    None,
                )
                for mode in ("document", "relational")
            },
            "test_quepaxa_native_archive_multi_roster_retirement": (
                "populated-quepaxa",
                "empty-middle-quepaxa",
            ),
        },
    },
    SECONDARY_FOCUS: {
        "test_backup_restore": {
            f"test_encrypted_{case}": tuple(variants)
            for case, variants in SECONDARY_PROFILES.items()
        },
    },
    migration.FOCUS: {
        "test_encryption_qualification": {migration.TEST: tuple(migration.CASES)}
    },
    migration.TAKEOVER_FOCUS: {
        "test_replica_takeover": {
            migration.TAKEOVER_TEST: tuple(migration.TAKEOVER_CASES)
        }
    },
    PAGE_FOCUS: {PAGE_TEST: {PAGE_TEST: tuple(PAGE_CASES.values())}},
    STATEMENT_FOCUS: {
        "test_replication_conformance": {
            STATEMENT_TEST: tuple(STATEMENT_PROFILES),
            PENDING_TEST: ("hot_standby",),
        }
    },
    COMPACTED_CATALOG_FOCUS: {
        "test_backup_restore": {COMPACTED_CATALOG_TEST: (None,)},
        quepaxa_qualification.REBUILD_MODULE: {
            quepaxa_qualification.REBUILD_TEST: (None,)
        },
    },
    REPLICA_FOCUS: {
        "test_index_source_proof": {
            "test_encrypted_index_source_reproof_after_restart": (
                "raft-index_source",
                "quepaxa-index_source",
            ),
        },
        "test_relational_integrity_recovery": {
            "test_encrypted_row_policy_streams_across_shard_rosters": (
                "document-quepaxa",
                "relational-quepaxa",
            ),
            "test_encrypted_unique_index_reads_cold_owners_from_metadata": (
                "raft",
                "quepaxa",
            ),
        },
        "test_distributed_artifact_replay": {
            MAINTENANCE_JOB_TEST: ("raft", "quepaxa"),
        },
        "test_encrypted_direct_merge": {
            "test_encrypted_direct_merge_cold_restart": ("raft", "quepaxa"),
        },
        "test_encrypted_mixed_split": {
            "test_encrypted_mixed_split_cold_restart": (
                "raft",
                "quepaxa",
                "raft-rejoin",
                "quepaxa-rejoin",
            ),
        },
        "test_encrypted_mixed_merge": {
            "test_encrypted_mixed_merge_rejoin": (
                "raft",
                "quepaxa",
                "quepaxa-atomic",
                "raft-sparse",
                "quepaxa-atomic-sparse",
            ),
            "test_encrypted_generated_sparse_merge_restarts": (
                "raft",
                "quepaxa-atomic",
            ),
            "test_encrypted_guarded_merge_adoption_restarts": ("guarded_adoption",),
        },
        "test_encrypted_merge_access": {
            "test_encrypted_guarded_merge_row_grants": (None,),
        },
        "test_encrypted_split_access": {
            "test_encrypted_split_row_grants": (None,),
        },
        "test_encrypted_mixed_rejoin": {
            "test_encrypted_mixed_index_rejoin": ("raft", "quepaxa"),
        },
        "test_tenant_failover": {
            "test_encrypted_tenant_document_grant_withdrawal": (None,),
            "test_encrypted_tenant_policy_transfer": (
                "portable-document-3",
                "portable-relational-1",
                "native-document-3",
                "native-relational-1",
            ),
        },
        "test_backup_restore": {
            "test_encrypted_quepaxa_metadata_sessions": (None,),
            "test_encrypted_quepaxa_restore_reopens_after_index_change": (None,),
            RESTORE_DRAIN: ("quepaxa",),
            **SESSION_CASES,
            "test_encrypted_raft_rolling_catalog_rotation": (None,),
            "test_encrypted_quepaxa_rolling_catalog_rotation": (None,),
            COMPACTED_CATALOG_TEST: (None,),
            "test_encrypted_commit_disconnect_cold_receipt": ("raft", "quepaxa"),
            "test_quepaxa_encrypted_frozen_replacement": ("full-history", "checkpoint"),
            quepaxa_qualification.TEST: quepaxa_qualification.MODES,
            "test_raft_encrypted_frozen_generation": (None,),
            "test_raft_encrypted_frozen_checkpoint_catches_up_offline_voter": (None,),
            "test_raft_encrypted_frozen_checkpoint_installs_on_replacement": (None,),
            "test_raft_encrypted_checkpoint_catches_up_offline_voter": ("3", "5"),
            "test_raft_encrypted_directory_checkpoint_with_clear_wal": (None,),
            **REPLICA_ARCHIVE_TESTS,
            "test_encrypted_chained_replacement": (
                "raft",
                "raft-mixed",
                "quepaxa",
                "quepaxa-mixed",
            ),
            "test_encrypted_vector_lost_volume": (
                "raft-generated",
                "raft-leann",
                "raft-mixed",
                "raft-mixed-buffer",
                "raft-chunked",
                "quepaxa-generated",
                "quepaxa-leann",
                "quepaxa-mixed",
                "quepaxa-mixed-buffer",
                "quepaxa-mixed-cold",
                "quepaxa-chunked",
            ),
            "test_encrypted_raft_replacement_voter": (
                "1-drain",
                "1-outage",
                "2-drain",
                "2-outage",
            ),
            "test_encrypted_quepaxa_generated_replacement": (
                "drain-generated",
                "drain-chunked",
                "outage-generated",
                "outage-chunked",
            ),
            "test_encrypted_raft_generated_replacement": (
                "drain-generated",
                "drain-chunked",
                "outage-generated",
                "outage-chunked",
            ),
        },
    },
    SNAPSHOT_FOCUS: {
        "test_managed_raft_upgrade": {
            "test_managed_snapshot_upload_and_bootstrap_over_post_quantum_tls": (None,),
        },
    },
    "managed-checkpoints": MANAGED_CHECKPOINTS,
    "managed-encrypted-checkpoints": MANAGED_CHECKPOINTS,
    "managed-grants": managed_cases(
        "document", "document-multiple-fields", "document-field-roles", columns=True
    ),
}
TLS_TOOLS = (("haproxy", "ANTFLY_HAPROXY"), ("openssl", "ANTFLY_PQ_OPENSSL"))

# Otherwise select whole functions so changes to their parametrization are visible.
SERVER = {
    "test_auth": ISSUER_CASES,
    **VERIFIER_ARCHIVE,
    **MANAGED_CHECKPOINTS,
    **SIGNED_NATIVE,
    # Both suites have selectors in test_managed_enrollment.
    "test_managed_enrollment": {
        **MANAGED_CHECKPOINTS["test_managed_enrollment"],
        **SIGNED_NATIVE["test_managed_enrollment"],
    },
    "test_post_quantum_ingress": {
        **GO_TLS_CASES,
        **PEER_CASES,
    },
    **STANDBY_TLS_CASES,
    **S3_CASES,
    **GCS_CASES,
    "test_lake_sql": {
        **LAKE_KMS_CASES,
        "test_protected_lake_index_survives_rewrap_and_cold_restart": (
            "protected",
            "encrypted-cache",
            "raft",
            "raft-cache",
            "quepaxa-cache",
            "quepaxa",
            "plaintext-upgrade",
            "released-upgrade",
        ),
    },
}


def expected_cases(matrix):
    return {
        f"{module}.py::{test}" + (f"[{param}]" if param is not None else "")
        for module, tests in matrix.items()
        for test, params in tests.items()
        for param in params
    }


def selected_cases(matrix, selection):
    expected = expected_cases(matrix)
    if selection is None:
        return expected
    requested = set(selection)
    if not requested or len(requested) != len(selection):
        raise ValueError("expected distinct, nonempty case selection")
    if unknown := requested - expected:
        raise ValueError(f"unknown cases for this focus: {sorted(unknown)}")
    return requested


SIGNED_NATIVE_CASES = expected_cases(SIGNED_NATIVE)
MANIFEST_EVIDENCE = {
    "native_manifest_signatures": "ML-DSA-87+SLH-DSA-SHA2-256s",
    "native_manifest_verifier": "independent",
}
CUTOVER_CASE = (
    "test_hosted_backup_signers.py::"
    "test_hosted_native_backup_round_trips_with_two_signatures[metadata]"
)
CUTOVER_METRICS = (
    "key_rotation_to_publication_seconds",
    "key_rotation_to_verified_restore_seconds",
    "aes_restore_to_verified_read_seconds",
    "detached_restart_to_verified_reads_seconds",
)


TENANT_INCREMENTAL_CASE = (
    "test_tenant_failover.py::test_encrypted_tenant_streamed_snapshot[incremental]"
)
TENANT_COLD = {
    "inventory_members": 4,
    "admitted_members": 1,
    "admitted_end_after": 2,
    "restarted_processes": 6,
    "remounts": 1,
    "readback_rows": 138,
    "source_status": 403,
}
TENANT_GENERATIONS = ("chain", "merged", "rotated")
TENANT_FLEET_CASES = {
    f"test_tenant_failover.py::test_retained_tenant_fleet_recovery[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
TENANT_FLEET_FIELDS = (*TENANT_COLD, "source_backend", "target_backend")


def tenant_fleet_observations(backend):
    return {
        f"{ref}_{key}": value
        for ref in TENANT_GENERATIONS
        for key, value in dict(
            TENANT_COLD,
            admitted_members=2 if ref == "chain" else 1,
            remounts=0,
            source_backend=backend,
            target_backend=backend,
        ).items()
    }


TENANT_VOLUME_CASES = expected_cases(FOCUSED[TENANT_VOLUME_FOCUS])
# A standalone subset must still carry the same mount evidence. Some IDs
# also belong to a regular, unmounted focus. Those use the runner's mode.
CAPACITY_CASES = frozenset(expected_cases(FOCUSED[EMBEDDED_CAPACITY_FOCUS]))
VOLUME_ONLY_CASES = frozenset(
    case for focus in VOLUME_FOCUSES for case in expected_cases(FOCUSED[focus])
).difference(
    expected_cases(SERVER),
    *(
        expected_cases(matrix)
        for focus, matrix in FOCUSED.items()
        if focus not in VOLUME_FOCUSES
    ),
)
# A report can contain a subset of a focus. Bind each receipt to the
# producing case, retaining mounted mode for IDs shared with ordinary runs.
DERIVED_STORAGE_CASES = {
    name: backend
    for focus, backend in (
        (RAFT_DERIVED_FOCUS, "Raft"),
        (QUEPAXA_DERIVED_FOCUS, "QuePaxa"),
    )
    for name in expected_cases(FOCUSED[focus])
}
DATA_ACCOUNT_CASES = expected_cases(FOCUSED[DATA_ACCOUNT_FOCUS])
STANDBY_TLS_NODES = expected_cases(STANDBY_TLS_CASES)
PEER_DISK_CASES = expected_cases(FOCUSED[PEER_DISK_FOCUS])
MANAGED_SQL_CASES = expected_cases(FOCUSED[MANAGED_SQL_FOCUS])
CHILD_PROOF_CASES = {
    f"test_managed_enrollment.py::{CHILD_PROOF_TEST}[{backend}]": backend
    for backend in ("raft", "quepaxa")
}
ROTATION_CASES = {
    f"test_managed_enrollment.py::test_live_replica_rotation_waits_for_quorum[{catalog}]": catalog
    for catalog in ("raft", "quepaxa")
}
RANKED_CASES = expected_cases(FOCUSED[RANKED_FOCUS])
REMOTE_DOCUMENT_CASES = expected_cases(FOCUSED[REMOTE_DOCUMENT_FOCUS])
VOTER_GRANT_CASES = expected_cases(FOCUSED[VOTER_GRANT_FOCUS])
RELEASE_ROLL_CASES = {
    f"test_backup_restore.py::{RELEASE_ROLL_TEST}[{variant}]": profile
    for variant, profile in RELEASE_ROLLS.items()
}
RELEASE_TRANSFER_CASES = {
    f"test_backup_restore.py::{name}[{variant}]": profile
    for name, variants in RELEASE_TRANSFERS.items()
    for variant, profile in variants.items()
}
ARCHIVE_REMOUNT_CASES = (
    expected_cases(FOCUSED[NATIVE_FOCUS])
    | {LITE_EXPORT_CASE}
    | RELEASE_TRANSFER_CASES.keys()
    | expected_cases(FOCUSED[INDEX_UPGRADE_FOCUS])
    | expected_cases({"test_backup_restore": REPLICA_ARCHIVE_TESTS})
)
CHECKPOINT_REMOUNT_CASES = frozenset({quepaxa_qualification.REBUILD_CASE})
STANDBY_REMOUNT_CASES = expected_cases(FOCUSED[STANDBY_FOCUS]) | expected_cases(
    FOCUSED[STANDBY_UPGRADE_FOCUS]
)
TENANT_CHAIN_CASES = {
    f"test_tenant_failover.py::test_protected_tenant_chain_receipt[{route}]": endpoints
    for route, endpoints in TENANT_STORAGE_ROUTES.items()
}
TENANT_STORAGE_CASES = TENANT_CHAIN_CASES | {
    f"test_tenant_failover.py::test_{mode}_tenant_streamed_snapshot[{route}]": endpoints
    for mode in ("protected", "mounted")
    for route, endpoints in TENANT_STORAGE_ROUTES.items()
}
TENANT_LARGE_CASE = (
    "test_tenant_failover.py::test_encrypted_tenant_streamed_snapshot[large]"
)
TENANT_PHASES = (
    "export",
    "interrupt",
    "checkpoint_1",
    "checkpoint_2",
    "checkpoint_3",
    "resume",
    "verify",
)
# This drill writes 64 rows per frame. Its final frame contains one row.
# Require the observed durable position after each separate voter restart,
# then a matching readback count from the destination export.
TENANT_EXPECTED = {
    phase: {"verified_source_pin": 1, "source_status": 403}
    for phase in TENANT_PHASES
    if phase != "export"
}
for _voter in range(1, 4):
    TENANT_EXPECTED[f"checkpoint_{_voter}"].update(committed_rows=4096, log_head=64)
TENANT_EXPECTED["verify"].update(committed_rows=8193, log_head=129, readback_rows=8193)
TENANT_METRICS = {
    f"tenant_{phase}_{field}": (phase, field)
    for phase in TENANT_PHASES
    for field in (
        "elapsed_ns",
        "peak_rss_bytes",
        "allocated_bytes",
        "gc_cycles",
        *TENANT_EXPECTED.get(phase, {}),
    )
}


SESSION_BACKENDS = {
    f"test_backup_restore.py::test_encrypted_{backend}_session_expiry": backend
    for backend in ("raft", "quepaxa")
}


CONTINUITY_BACKENDS = {
    f"test_backup_restore.py::{case}": backend
    for case, backend in CONTINUITY_CASES.items()
}


RELAY_CASE = "test_post_quantum_ingress.py::test_strict_tls_relay_verifies_both_http_and_pgwire_hops"
CLUSTER_RELAY_CASE = f"test_post_quantum_ingress.py::{CLUSTER_RELAY_TEST}"
RELAY_FRONTEND_CONTROLS = {
    f"relay_frontend.{profile}.{channel}.{control}": "handshake failure"
    for profile in ("valid", "edge-successor-only")
    for channel in ("api", "pgwire")
    for control in ("classical-group", "weaker-group", "classical-signature")
}
RELAY_ALLOWED = (
    "valid",
    "mutual",
    "overlap-old",
    "overlap-new",
    "successor-only",
    "edge-overlap-old",
    "edge-overlap-new",
    "edge-successor-only",
    "edge-drained",
)
RELAY_DENIED = (
    "retired-issuer",
    "wrong-host",
    "wrong-ca",
    "weaker-group",
    "classical-group",
    "classical-signature",
)


def relay_measurements(case, name, pending):
    # Each property is a complete HAProxy session. Never combine a frontend
    # from one connection with a backend observed on another.
    if name not in (RELAY_CASE, CLUSTER_RELAY_CASE):
        return {}
    # A failed edge handshake never opens an upstream connection. It has
    # its own receipt, separate from a relay's rejected upstream session.
    clustered = name == CLUSTER_RELAY_CASE
    required = (
        {"relay_cluster": "raft-3x3", **RELAY_FRONTEND_CONTROLS} if clustered else {}
    )
    profiles = (*RELAY_ALLOWED, *RELAY_DENIED)
    sessions = {}
    for prop in case.findall("./properties/property"):
        key = prop.get("name", "")
        if not key.startswith("relay_"):
            continue
        pending.discard(prop)
        if not key.startswith("relay_session."):
            if key not in required or prop.get("value") != required.pop(key):
                raise ValueError(f"invalid or duplicate relay control: {key}")
            continue
        if key.count(".") != 2:
            raise ValueError(f"invalid relay session name: {key}")
        _, profile, channel = key.split(".")
        if (
            profile not in profiles
            or channel not in ("api", "pgwire")
            or channel in sessions.setdefault(profile, {})
        ):
            raise ValueError(f"unexpected or duplicate relay session: {key}")
        fields = prop.get("value", "").split()
        if len(fields) != 13 or fields[:3] != ["relay", channel + "~", channel]:
            raise ValueError(f"invalid relay session: {key}")
        (
            tls,
            group,
            upstream_tls,
            upstream_group,
            sent,
            termination,
            cipher,
            upstream_cipher,
            alpn,
            upstream_alpn,
        ) = fields[3:]
        expected_alpn = "postgresql" if channel == "pgwire" else "http/1.1"
        if (
            tls != "TLSv1.3"
            or alpn != expected_alpn
            or group.upper() != "SECP384R1MLKEM1024"
            or cipher != "TLS_AES_256_GCM_SHA384"
        ):
            raise ValueError(f"invalid relay frontend: {key}")
        observation = {
            "frontend": dict(
                protocol=tls, group=group, cipher=cipher, alpn_protocol=alpn
            )
        }
        if profile in RELAY_ALLOWED:
            if (
                upstream_tls != tls
                or upstream_group.upper() != group.upper()
                or upstream_cipher != cipher
                or upstream_alpn != expected_alpn
                or not sent.isascii()
                or not sent.isdecimal()
                or len(sent) > 20
                or int(sent) <= 0
            ):
                raise ValueError(f"invalid relay upstream: {key}")
            observation["upstream"] = dict(
                protocol=upstream_tls,
                group=upstream_group,
                cipher=upstream_cipher,
                alpn_protocol=upstream_alpn,
            )
        else:
            # Failed certificate checks can still log a cipher. Never report
            # attempted parameters as a successfully negotiated upstream.
            if sent != "0" or termination != "SC":
                raise ValueError(f"missing relay upstream rejection: {key}")
            observation["upstream"] = {"rejected": True}
        observation["response_bytes"] = int(sent)
        sessions[profile][channel] = observation
    if required:
        raise ValueError(f"missing relay controls: {sorted(required)}")
    if any(
        sessions.get(profile, {}).keys() != {"api", "pgwire"} for profile in profiles
    ):
        raise ValueError("missing relay sessions")
    measurements = {"relay_sessions": sessions}
    if clustered:
        measurements.update(
            relay_cluster="raft-3x3",
            relay_frontend_rejections=sorted(RELAY_FRONTEND_CONTROLS),
        )
    return measurements


def session_measurements(case, name):
    continuity = name in CONTINUITY_BACKENDS
    backend = (
        CONTINUITY_BACKENDS.get(name) if continuity else SESSION_BACKENDS.get(name)
    )
    fields = {
        "original_voter",
        "admitting_voter",
        "initial_denial_ns",
        "restart_denial_ns",
        "poll_start_ns",
        "admitted_ns",
        "quota_denials",
        "probe",
    }
    second_field = None
    if backend == "quepaxa" or continuity:
        second_field = (
            "fresh_admitted_ns" if backend == "quepaxa" else "persistent_admitted_ns"
        )
        fields.update(("second_poll_start_ns", second_field, "second_quota_denials"))
    observed = {}
    for prop in case.findall("./properties/property"):
        key = prop.get("name", "")
        if not key.startswith("session_expiry_"):
            continue
        field = key.removeprefix("session_expiry_")
        if not backend or field not in fields or field in observed:
            raise ValueError(f"unexpected session expiry measurement: {key}")
        raw = prop.get("value", "")
        if field == "probe":
            if raw != ("fresh" if backend == "raft" or continuity else "persistent"):
                raise ValueError("incorrect session expiry probe")
            observed[field] = raw
        elif raw.isascii() and raw.isdecimal() and len(raw) <= 20 and raw[0] != "0":
            observed[field] = int(raw)
        else:
            raise ValueError(f"invalid session expiry measurement: {key}")
    if not backend:
        return {}
    if observed.keys() != fields:
        raise ValueError(f"missing session expiry measurements for {backend}")
    voters = {observed["original_voter"], observed["admitting_voter"]}
    admitted = observed["admitted_ns"]
    start = observed["poll_start_ns"]
    deadline = 150_000_000_000
    if (
        len(voters) != 2
        or not voters <= {1, 2, 3}
        or observed["quota_denials"] < 2
        or not observed["initial_denial_ns"]
        < observed["restart_denial_ns"]
        <= start
        < admitted
        or admitted < 60_000_000_000
        or admitted - start > deadline
    ):
        raise ValueError(f"inconsistent session expiry measurements for {backend}")
    if second_field:
        second = observed[second_field]
        second_start = observed["second_poll_start_ns"]
        if (
            not admitted < second_start < second
            or second - admitted < 60_000_000_000
            or second - second_start > 90_000_000_000
        ):
            raise ValueError("inconsistent session expiry rollback interval")
    if continuity:
        if backend == "quepaxa" and observed["quota_denials"] <= 2:
            raise ValueError("missing session expiry reconnect attempts")
        return {f"{backend}_session_continuity": observed}
    return {f"{backend}_session_expiry": observed}


def tenant_cold_fields(name):
    """Expected cold inventory and storage receipts for a single case."""
    route = TENANT_STORAGE_CASES.get(name)
    cold = TENANT_COLD if name == TENANT_INCREMENTAL_CASE else None
    fleet_backend = TENANT_FLEET_CASES.get(name)
    if fleet_backend:
        cold = tenant_fleet_observations(fleet_backend)
    if route:
        source, target = route
        cold = {
            **TENANT_COLD,
            "admitted_members": 2 if name in TENANT_CHAIN_CASES else 1,
            "remounts": 0,
            "migrated_base_rows": 0,
            f"source_{source}_stores": 42,
            f"target_{target}_stores": 42,
            f"source_{source}_catalog_stores": 6,
            f"target_{target}_catalog_stores": 6,
            f"source_{source}_auth_stores": 6,
            f"target_{target}_auth_stores": 6,
        }
        if name in TENANT_VOLUME_CASES:
            cold.update(
                remounts=1,
                source_detached=1,
                archive_remounts=2,
                rewrapped_primary_stores=21,
                verified_successor_envelopes=21,
            )
    return cold


def tenant_cold_report(name, measurements):
    route = TENANT_STORAGE_CASES.get(name)
    fleet_backend = TENANT_FLEET_CASES.get(name)
    if route:
        source, target = route
        return {f"{source}_to_{target}_tenant_recovery": measurements}
    if fleet_backend:
        return {
            f"{fleet_backend}_tenant_fleet_recovery": {
                ref: {k: measurements[f"{ref}_{k}"] for k in TENANT_FLEET_FIELDS}
                for ref in TENANT_GENERATIONS
            }
        }
    return {"tenant_cold_recovery": measurements}


def tenant_remounts(cases, receipts):
    observed = [
        receipts[f"{source}_to_{target}_tenant_recovery"]
        for source, target in (TENANT_STORAGE_CASES[name] for name in cases)
    ]
    destination = sum(row["remounts"] for row in observed)
    archive = sum(row["archive_remounts"] for row in observed)
    return {
        "verified_remounts": destination + archive,
        "verified_destination_remounts": destination,
        "verified_archive_remounts": archive,
    }


def tenant_measurement(key, raw):
    phase, field = TENANT_METRICS[key]
    expected = TENANT_EXPECTED.get(phase, {}).get(field)
    if (
        not raw.isascii()
        or not raw.isdecimal()
        or len(raw) > 20
        or (int(raw) == 0 and field != "gc_cycles")
        or (expected is not None and raw != str(expected))
    ):
        raise ValueError(f"invalid tenant measurement: {key}")
    return int(raw)


def recovery_timings(case, name):
    timings = session_measurements(case, name)
    cold = tenant_cold_fields(name)
    measurements = {}
    for prop in case.findall("./properties/property"):
        key = prop.get("name")
        if cold and key and key.startswith("tenant_cold_"):
            field = key.removeprefix("tenant_cold_")
            if (
                field not in cold
                or field in measurements
                or prop.get("value") != str(cold[field])
            ):
                raise ValueError(f"invalid tenant measurement: {key}")
            measurements[field] = cold[field]
            continue
        if key and key.startswith("tenant_"):
            if (
                name != TENANT_LARGE_CASE
                or key not in TENANT_METRICS
                or key in measurements
            ):
                raise ValueError(f"misplaced or repeated tenant measurement: {key}")
            measurements[key] = tenant_measurement(key, prop.get("value", ""))
            continue
        if key not in CUTOVER_METRICS:
            continue
        if name != CUTOVER_CASE or key in timings:
            raise ValueError(f"misplaced or repeated recovery measurement: {key}")
        seconds = float(prop.get("value", "nan"))
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError(f"invalid recovery measurement: {key}")
        timings[key] = seconds
    if cold:
        if measurements.keys() != cold.keys():
            raise ValueError("missing tenant measurements for cold recovery")
        return tenant_cold_report(name, measurements)
    if name == TENANT_LARGE_CASE:
        if missing := TENANT_METRICS.keys() - measurements.keys():
            raise ValueError(f"missing tenant measurements: {sorted(missing)}")
        phases = {phase: {} for phase in TENANT_PHASES}
        for key, (phase, field) in TENANT_METRICS.items():
            phases[phase][field] = measurements[key]
        return {"tenant_restore": phases}
    if name == CUTOVER_CASE:
        if missing := set(CUTOVER_METRICS) - timings.keys():
            raise ValueError(f"missing recovery measurements: {sorted(missing)}")
        # Independently rounded millisecond intervals can overlap by 1 ms.
        elapsed = timings["key_rotation_to_verified_restore_seconds"]
        measured = (
            timings["key_rotation_to_publication_seconds"]
            + timings["aes_restore_to_verified_read_seconds"]
        )
        if measured > math.nextafter(elapsed + 0.001, math.inf):
            raise ValueError("inconsistent recovery measurement intervals")
    return timings


def volume_profile():
    if sys.platform == "darwin":
        return "apfs"
    if sys.platform == "linux":
        return "luks2-ext4"
    raise ValueError("volume qualification requires macOS or Linux")


def volume_environment():
    """Identify the actual volume fixture for this run."""
    return {
        "profile": volume_profile(),
        "kernel": platform.release(),
        "architecture": platform.machine(),
    }


def issuer_measurements(case, name):
    properties = [
        (item.get("name"), item.get("value"))
        for item in case.findall("./properties/property")
        if item.get("name", "").startswith("issuer_")
    ]
    if name not in ISSUER_TESTS:
        if properties:
            raise ValueError("unexpected issuer evidence")
        return None
    variant = ISSUER_TESTS[name]
    mode, policy, group, leaf, accepted = ISSUER_VARIANTS[variant]
    result = {"mode": mode, "policy": policy, "fixture_leaf": leaf}
    if not accepted:
        reason = "signature" if leaf == "classical" else "group"
        if properties != [
            ("issuer_rejection", f"{mode} {policy} {group} {leaf} {reason}")
        ]:
            raise ValueError(f"invalid issuer handshake rejection: {variant}")
        return {**result, "rejected_offer": group, "reason": reason}
    routes = ["discovery", "jwks"] if mode == "discovery" else ["jwks"]
    if len(properties) != 2 * len(routes):
        raise ValueError(f"incomplete issuer rotation: {variant}")
    sessions = []
    for route, (key, value) in zip(routes * 2, properties, strict=True):
        phase = "initial" if len(sessions) < len(routes) else "rotated"
        prefix = f"{mode} {phase} {policy} {leaf} GET {route} TLS 1.3 {group} "
        cipher = (value or "").removeprefix(prefix)
        if (
            key != "issuer_session"
            or value != prefix + cipher
            or cipher
            not in {
                "TLS_AES_128_GCM_SHA256",
                "TLS_AES_256_GCM_SHA384",
                "TLS_CHACHA20_POLY1305_SHA256",
            }
        ):
            raise ValueError(f"invalid issuer session: {variant}")
        sessions.append(
            {"route": route, "protocol": "TLSv1.3", "group": group, "cipher": cipher}
        )
    return {
        **result,
        "initial": sessions[: len(routes)],
        "rotated": sessions[len(routes) :],
    }


def query_revocation_steps(test):
    """Pin the release boundaries exercised by each query fixture.

    A 200 records a checked response or a committed stream whose final event
    the client verified. A withdrawn credential must retry with 401.
    """
    name, _, variant = test.partition("[")
    variant = variant.removesuffix("]")
    denied = ("403",)
    withdrawn = ("401:401", "403:401")
    if name in (
        "test_statement_selector_grants_follow_downstream_full_text",
        "test_statement_selector_native_policy_rechecks_published_membership",
    ):
        # The public row stays readable. The test checks that withdrawal
        # removes its artifact and withholds both ranked search and count.
        return {
            "selector-initial": ("200:200:200",),
            "selector-withdrawn": ("200:403:403",),
            "selector-cold-withdrawn": ("200:403:403",),
            "selector-restored": ("200:200:200",),
            "selector-cold-restored": ("200:200:200",),
        }
    if name == "test_default_text_rechecks_generated_chunk_source_grants":
        # Public control, both implicit consumers' pages and counts, then
        # positive, matching exclusion and nonmatching exclusion counts.
        visible = ("200:200:200:200:200:200:200:200",)
        restricted = ("200:403:403:403:403:403:403:403",)
        return {
            "default-text-initial": visible,
            "default-text-filtered": restricted,
            "default-text-unfiltered": visible,
            "default-text-revoked": restricted,
            "default-text-cold-revoked": restricted,
            "default-text-regranted": visible,
        }
    if name == "test_remote_document_grant_revocation":
        # Each completed owner response is withheld, then the same key
        # must see the narrowed and restored rows on fresh owner reads.
        return {
            "point-filter": ("403:404:200:200",),
            "ranked-filter": ("403:200:200",),
            "graph-filter": ("403:200:200",),
            "embedding-filter": ("403:200:200",),
            # Warm read, acknowledged same-key overwrite before the
            # first retained page, original body and fresh replacement.
            **{
                f"remote-sql-same-key-{mode}": ("200:200:200:200", "200:201:200:200")
                for mode in migration.MODES
            },
            # Warm read, withheld owner page after regrant, fresh read,
            # withheld page after withdrawal, rejected retry and control.
            "remote-sql-document": ("200:403:200:403:401:200",),
            "remote-sql-relational": ("200:403:200:403:401:200",),
        }
    if name == "test_shuffle_join_rechecks_right_row_grants":
        return {
            # The withheld join precedes fresh reads of the narrowed and
            # restored row sets under the same credential.
            "shuffle-left": ("403:200:200",),
            # Denied JSON, fresh narrowed page, interrupted SSE and restored
            # page. The client verifies the terminal error after SSE opens.
            "shuffle-generation": ("403:200:200:200",),
            "shuffle-regrant": denied,
            "shuffle-key": withdrawn,
        }
    if name == "test_generated_graph_and_ranked_index_recheck_source_grants":
        return {
            "text-walk": denied,
            "dense_seed": denied,
            "sparse_seed": denied,
            "snippet-walk": denied,
            "snippet-match-key": withdrawn,
        }
    if name == "test_artifact_vector_search_requires_source_access":
        steps = {
            "embedding-role": ("403:403:403",),
            "embedding-key": withdrawn,
            "embedding-regrant": denied,
            "sparse-regrant": denied,
            "nested-embedding": denied,
            "sparse-key": withdrawn,
        }
        if variant in ("3-encrypted-raft", "3-encrypted-quepaxa"):
            steps["summary"] = ("403:200:403",)
        return steps
    if name in (
        "test_retrieval_rechecks_grant_after_model_call",
        "test_quepaxa_retrieval_revocation",
        "test_implicit_asset_rechecks_generated_answer_grants",
    ):
        steps = {"generation": ("403:200",)}
        if "regranted-" in variant:
            steps["generation-regrant"] = ("403:200",)
            if variant.startswith("ranked-"):
                for step in ("role-filter", "membership"):
                    steps[step] = ("403:403",)
                    steps[f"{step}-stream"] = ("200:200",)
        else:
            steps["generation-key"] = withdrawn
            steps["generation-stream-key"] = ("200:401",)
        return steps
    if name == "test_semantic_template_rechecks_grant_before_each_fetch":
        return {"template-fetch": ("403:200",)}
    if name == "test_passage_generation_rechecks_source_grant":
        # A completed task is hidden by an MCP error inside HTTP 200.
        # The last row records the isError bits of the three generated
        # results before, during and after a grant change.
        return {
            "passage-regrant": ("403:200:200",),
            "passage-task-hidden": ("-32602",),
            "passage-task-generation": ("0:1:0",),
        }
    if name == "test_retrieval_rechecks_grant_before_retry_and_fallback":
        return {
            "retry-regrant": denied,
            "retry-key": withdrawn,
            "fallback-regrant": denied,
            "fallback-key": withdrawn,
        }
    if name == "test_query_builder_revocation_across_tool_turns":
        return {
            "describe_table": denied,
            "submit_query": denied,
            "describe_table-key": withdrawn,
            "submit_query-key": withdrawn,
        }
    if name == "test_query_builder_coordinated_revocation":
        return dict.fromkeys(("describe_table", "submit_query"), ("403:403:403:403",))
    if name == "test_standby_promotion_preserves_cypher_statement_grants":
        return {
            "graph-regrant": ("200:403:200",),
            "graph-withdrawal": ("200:403",),
            "primary-cypher": ("200:200:403:403:401",),
            "promoted-cypher": ("200:200:403:403:401",),
            "primary-cypher-index": ("200:200:403:403",),
            "promoted-cypher-index": ("200:200:403:403",),
            "primary-digest-index": ("200:200:403:403",),
            "promoted-digest-index": ("200:200:403:403",),
        }
    if name == STANDBY_STATEMENT_CASE:
        # The seed exercises SQL grants. In active HA, SQL POST is fenced
        # before auth. Retained queries and projections must still check
        # credentials on the live primary, promotion and cold recovery.
        # Preserve execution order in JUnit. Both warm pages must be
        # resumed before any fresh projection or query on the cold writer.
        steps = {f"seed-sql-{mode}": ("200:403:200",) for mode in migration.MODES}
        steps["selector-regrant"] = ("200:403:200",)
        for mode in migration.MODES:
            steps[f"streamed-retained-{mode}"] = ("200:200",)
            steps[f"streamed-{mode}-projection"] = ("200",)
        for role in ("primary", "promoted", "cold-promoted"):
            if role == "cold-promoted":
                # Reuse the warm writer's continuation first. The revoked
                # key must be denied on either side of the sibling's resume.
                for mode in migration.MODES:
                    steps[f"cold-promoted-resume-{mode}"] = ("401:200:401",)
            for mode in migration.MODES:
                # Old continuation denied, sibling captures and resumes,
                # retired key denied on both sibling cut and a new query.
                steps[f"{role}-retained-{mode}"] = ("401:200:200:401:401",)
                # The still-authorized reader proves a different obligation
                # from a denied credential. The old page survives replay,
                # then both listeners fence it. Fresh pages must still work.
                steps[f"{role}-authorized-page-{mode}"] = {
                    "primary": ("200",),
                    "promoted": ("503:409:200:200",),
                    "cold-promoted": ("409:200:200",),
                }[role]
                steps[f"{role}-{mode}-projection"] = ("200:401",)
                steps[f"{role}-sql-guard-{mode}"] = ("503:503",)
            steps[f"{role}-digest-index"] = ("200:200:403:403",)
            steps[f"{role}-statement"] = ("200:200:403:403:401",)
        return steps
    if name in (
        "test_standby_promotion_preserves_context_vectors",
        "test_standby_promotion_preserves_ranked_graph_grants",
    ):
        vectors = name.endswith("_vectors")
        steps = {
            "pending-retrieval": ("401", "403"),
            "pending-retrieval-stream": ("200",),
        }
        for role in ("primary", "promoted"):
            steps[f"{role}-retry"] = ("401:401",) if vectors else ("401:401:401:401",)
            if vectors:
                # The same key loses one source row and its dependency
                # report. Retrying the hybrid page must fail authorization.
                steps[f"{role}-vector-row"] = ("404:404:403",)
                # A blanket denial must not hide loss of the point grant
                # for the row published through the replication stream.
                steps[f"{role}-vector-point"] = ("200:200",)
            else:
                steps[f"{role}-ranked-key"] = ("401",)
                # The withdrawn key cannot start either request. Its sibling
                # can authenticate but cannot resume the old signed plan.
                steps[f"{role}-research-resume"] = ("401:401:400:200",)
        if vectors:
            steps["embedding-key"] = withdrawn
            steps["summary-key"] = ("200:401:401",)
        else:
            steps["disconnected-key"] = ("503:401:503:404:401",)
            steps["pending-research"] = ("401", "403")
            steps["pending-research-stream"] = ("401", "403", "200")
        return steps
    return {}


def query_revocations(case, unmatched):
    test = case.get("name")
    expected = query_revocation_steps(test)
    observed = {}
    for prop in case.findall("./properties/property"):
        key = prop.get("name", "")
        if not key.startswith("query_revocation"):
            continue
        step = key.removeprefix("query_revocation.")
        valid = {f"{test}:{row}": row for row in expected.get(step, ())}
        value = prop.get("value")
        if step in observed or value not in valid:
            raise ValueError(f"invalid query revocation evidence: {test}/{step}")
        unmatched.remove(prop)
        observed[step] = [int(status) for status in valid[value].split(":")]
    if missing := expected.keys() - observed.keys():
        raise ValueError(f"missing query revocation evidence: {test}/{sorted(missing)}")
    if test == STANDBY_STATEMENT_CASE and list(observed) != list(expected):
        raise ValueError(f"invalid query revocation order: {test}")
    return observed


def remote_document_receipt(surface, withdrawal):
    """One normalized outcome for the JUnit reader and release verifier."""
    if (
        surface not in REMOTE_DOCUMENT_STATUS
        or type(withdrawal) is not int
        or withdrawal not in (401, 403)
    ):
        raise ValueError("invalid remote document grant outcome")
    return {
        "owner_method": "GET" if surface in ("get_present", "get_missing") else "POST",
        "owner_status": REMOTE_DOCUMENT_STATUS[surface],
        "filter_replacement_status": 403,
        "key_withdrawal_status": withdrawal,
        "key_retry_status": 401,
    }


def remote_document_grants(case, backend, unmatched):
    # Keep both changes and the retry bound to the same remote read surface.
    # A deleted key may be rejected by authentication or the release check.
    observations = {}
    for prop in case.findall("./properties/property"):
        key = prop.get("name", "")
        if not key.startswith("remote_document_grant"):
            continue
        surface = key.removeprefix("remote_document_grant.")
        valid = {}
        if surface in REMOTE_DOCUMENT_STATUS:
            for status in (401, 403):
                receipt = remote_document_receipt(surface, status)
                key = (
                    f"{backend}:{receipt['owner_method']}:{receipt['owner_status']}:"
                    f"{receipt['filter_replacement_status']}:{status}:"
                    f"{receipt['key_retry_status']}"
                )
                valid[key] = receipt
        value = prop.get("value")
        if surface in observations or value not in valid:
            raise ValueError(
                f"invalid remote document grant evidence: {backend}/{surface}"
            )
        unmatched.remove(prop)
        observations[surface] = valid[value]
    if missing := REMOTE_DOCUMENT_STATUS.keys() - observations.keys():
        raise ValueError(
            f"missing remote document grant evidence: {backend}/{sorted(missing)}"
        )
    return observations


def managed_sql_grants(case, unmatched):
    test = case.get("name")
    properties = case.findall("./properties/property[@name='managed_sql_grant']")
    checks = [prop.get("value") for prop in properties]
    unmatched.difference_update(properties)
    try:
        elapsed = float(case.get("time", "nan"))
    except ValueError as exc:
        raise ValueError(f"invalid managed SQL elapsed time: {test}") from exc
    return validate_managed_sql_grants(
        test, {"checks": checks, "elapsed_seconds": elapsed}
    )


def validate_managed_sql_grants(test, row):
    """Use the identical ordered grant and timing contract on JUnit and replay."""
    if (
        not isinstance(row, dict)
        or row.keys() != {"checks", "elapsed_seconds"}
        or test not in MANAGED_SQL_CHECKS
        or row["checks"] != MANAGED_SQL_CHECKS[test]
    ):
        raise ValueError(f"missing or invalid managed SQL grant evidence: {test}")
    elapsed = row["elapsed_seconds"]
    if type(elapsed) is not float or not math.isfinite(elapsed) or elapsed <= 0:
        raise ValueError(f"invalid managed SQL elapsed time: {test}")
    return row


def release_observation(case, field, unmatched, error):
    props = case.findall(f"./properties/property[@name='{field}']")
    if len(props) != 1:
        raise ValueError(error)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(error) from exc
    if not isinstance(row, dict):
        raise ValueError(error)
    unmatched.remove(props[0])
    return row


def voter_read_grants(case, name, unmatched, images):
    """Bind two independent SQL grants to the same replacement and rejoin."""
    error = f"invalid voter read grant evidence: {name}"
    row = release_observation(case, "voter_read_grants", unmatched, error)
    return validate_voter_read_grants(name, row, images)


def validate_voter_read_grants(name, row, images):
    """Check one observation against its case and both backends' image set."""
    error = f"invalid voter read grant evidence: {name}"
    if not isinstance(row, dict) or name not in VOTER_GRANT_CASES:
        raise ValueError(error)
    modes = row.get("modes")
    if not isinstance(modes, dict) or modes.keys() != set(migration.MODES):
        raise ValueError(error)
    # The fixture drains voter 6. Both groups must return on the same
    # replacement. The unchanged gateway keeps both transactions open.
    expected = dict(
        backend=name.rsplit("[", 1)[1].removesuffix("]"),
        gateway=4,
        departing=6,
        incoming=7,
        survivors=[4, 5, 7],
        modes={},
    )
    groups = set()
    for mode, receipt in modes.items():
        if not isinstance(receipt, dict):
            raise ValueError(error)
        group = receipt.get("group")
        if type(group) is not int or not 0 < group < 1 << 64 or group in groups:
            raise ValueError(error)
        groups.add(group)
        # Randomized bodies are independent for every mode and backend.
        for key in ("before_sha256", "after_sha256"):
            value = receipt.get(key)
            if (
                not valid_nonempty_pin(value)
                or value == canonical_json_sha256([])
                or value in images
            ):
                raise ValueError(error)
            images.add(value)
        expected["modes"][mode] = dict(
            backend=expected["backend"],
            table=f"retained_{mode}",
            storage_mode=mode,
            group=group,
            held="200:200:403:200",
            gateway="403:200:200",
            rejoin="200:200:403:200:403:200:200",
            before_sha256=receipt["before_sha256"],
            after_sha256=receipt["after_sha256"],
        )
    if json.dumps(row, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(error)
    return row


def reclaim_quorum(case, backend, unmatched):
    error = f"invalid retirement quorum evidence: {backend}"
    row = release_observation(case, "reclaim_quorum", unmatched, error)
    cut = row.get("cut")
    if (
        type(cut) is not int
        or not 0 < cut < 2**64
        or row
        != dict(
            backend=backend,
            cut=cut,
            events=[
                "approved",
                "inventory",
                "lost",
                "lost",
                "retained",
                "approved",
                "approved",
                "removed",
                "approved",
                "approved",
                "absent",
            ],
        )
    ):
        raise ValueError(error)
    return row


def released_roll(case, name, unmatched):
    """Check all restarts, the actual write route and mixed-version admission."""
    error = f"invalid released roll evidence: {name}"
    row = release_observation(case, "released_roll", unmatched, error)
    expected = RELEASE_ROLL_CASES[name]
    leaders = row.get("incumbents")
    steps = row.get("steps")
    if (
        row != dict(expected, incumbents=leaders, steps=steps)
        or any(type(row[key]) is not type(value) for key, value in expected.items())
        or not isinstance(leaders, dict)
        or leaders.keys() != {"metadata", "data"}
        or any(type(n) is not int for n in leaders.values())
        or leaders["metadata"] not in (1, 2, 3)
        or leaders["data"] not in (4, 5, 6)
        or not isinstance(steps, list)
        or len(steps) != 6
    ):
        raise ValueError(error)
    order = expected["roll_order"]
    metadata = sorted((1, 2, 3), key=lambda voter: voter == leaders["metadata"])
    data = [4, 5, 6]
    if order != "node-order":
        data.sort(
            key=lambda voter: voter == leaders["data"], reverse=order == "leader-first"
        )
    roster = data + metadata if order == "data-first" else metadata + data
    upgraded = set()
    multi = expected["shards"] > 1
    for voter, step in zip(roster, steps, strict=True):
        if (
            not isinstance(step, dict)
            or any(type(value) is not int for value in step.values())
            or step.get("leader") not in data
        ):
            raise ValueError(error)
        upgraded.add(voter)
        # A data-first roll must keep splitting *independent* writes
        # until metadata has also upgraded. The atomic probe stays intact.
        partial = multi and not upgraded.isdisjoint(data) and len(upgraded) < 6
        restart_route = voter in data and expected["ingress"] == "restarted"
        if step != dict(
            voter=voter,
            leader=step["leader"],
            ingress=voter if restart_route else step["leader"],
            rejected=3 if partial and voter in data else 0,
            batches=3 if partial else 1,
        ):
            raise ValueError(error)
    return row


def released_transfer(case, name, unmatched):
    error = f"invalid released transfer evidence: {name}"
    row = release_observation(case, "released_transfer", unmatched, error)
    expected = RELEASE_TRANSFER_CASES[name]
    # Includes any additional catalog or index envelopes on the exact cold cut.
    envelopes = row.get("unchanged_envelopes")
    if set(row) != {*expected, "unchanged_envelopes"}:
        raise ValueError(f"{error} (fields)")
    if type(envelopes) is not int or envelopes < expected["verified_data_stores"]:
        raise ValueError(f"{error} (unchanged_envelopes)")
    # Identify contract drift without echoing untrusted report contents.
    for field, wanted in expected.items():
        actual = row[field]
        if type(actual) is not type(wanted) or actual != wanted:
            detail = field
            if type(actual) is int and type(wanted) is int and 0 <= actual < 2**64:
                detail = f"{field} expected {wanted}, observed {actual}"
            raise ValueError(f"{error} ({detail})")
    return row


def maintenance_job_recovery(case, name, unmatched):
    """One stopped issuer, two job families and three gateways per backend."""
    error = f"invalid maintenance job recovery evidence: {name}"
    props = case.findall("./properties/property[@name='maintenance_job_recovery']")
    if (
        len(props) != 1
        or case.find("./properties/property[@name='index_storage_only']") is not None
    ):
        raise ValueError(error)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
        observed = json.dumps(row, sort_keys=True)
    except (ValueError, RecursionError) as exc:
        raise ValueError(error) from exc
    if not isinstance(row, dict):
        raise ValueError(error)
    tables = row.get("table_ids")
    stores = row.get("store_ids_sha256")
    if (
        not isinstance(tables, list)
        or len(tables) != 3
        or any(type(t) is not int or not 0 < t < 2**64 for t in tables)
        or tables[0] != tables[1]
        or tables[1] == tables[2]
        or not valid_nonempty_pin(stores)
        or stores == canonical_json_sha256([])
    ):
        raise ValueError(error)

    # Each issuer rejects the other's two jobs. After replacement every
    # gateway must reject all four jobs for each action. Compare JSON to
    # reject boolean or floating-point substitutions for integer counts.
    expected = {
        "case": case.get("name"),
        "backend": MAINTENANCE_JOB_CASES[name],
        "table_ids": tables,
        "stopped_voter": 4,
        "verified_directories": 4,
        "store_ids_sha256": stores,
        "recovered": {"queued": 2},
        "peer": {"queued": 2},
        "fresh": {"cancelled": 2},
        "wrong_issuer": {"get_404": 4, "advance_404": 4, "cancel_404": 4},
        "detached": {"get_404": 12, "advance_404": 12, "cancel_404": 12},
    }
    if observed != json.dumps(expected, sort_keys=True):
        raise ValueError(error)
    unmatched.remove(props[0])
    return expected


def mixed_index_recovery(case, name, unmatched):
    """Reconcile stopped stores, interrupted quorums and the final cold reads."""
    message = f"invalid mixed index recovery evidence: {name}"
    props = case.findall("./properties/property[@name='mixed_index_recovery']")
    if (
        len(props) != 1
        or case.find("./properties/property[@name='index_storage_only']") is not None
    ):
        raise ValueError(message)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
        # Compare JSON types exactly. A boolean or float cannot attest a count.
        observed = json.dumps(row, sort_keys=True)
    except (ValueError, RecursionError) as exc:
        raise ValueError(message) from exc

    backend, phase = MIXED_INDEX_CASES[name]
    # Group IDs are assigned at runtime. Their order follows the verified
    # key ranges, so a merged receiver owns two sources and its neighbor one.
    sizes = {
        "split": (1, 1),
        "split-rejoin": (1, 1),
        "merge": (2, 1),
        "merge-sparse": (2, 1),
        "generated-sparse": (2, 1),
        "rollback": (1, 1, 1),
        "rotation": (3,),
    }[phase]
    if not isinstance(row, dict):
        raise ValueError(message)
    groups = row.get("groups")
    restarts = row.get("restarts")
    if (
        not isinstance(groups, list)
        or len(groups) != len(sizes)
        or any(type(group) is not int or not 0 < group < 2**64 for group in groups)
        or len(set(groups)) != len(groups)
        or type(restarts) is not int
        or not 1 <= restarts <= 4
    ):
        raise ValueError(message)

    def postings(voters, *, before_insert=False):
        probes = []
        for group, count in zip(groups, sizes, strict=True):
            counts = {"profiles": count, "generated": count}
            if phase.startswith("split") or phase == "merge-sparse":
                counts["terms"] = count
            if phase == "generated-sparse":
                counts = {"generated": count}
            if phase == "rotation":
                # Only the first cold majority precedes the extra authored row.
                counts = {"profiles": 2 if before_insert else 3, "generated": 2}
            probes.extend([group, node, counts] for node in voters)
        return sorted(probes)

    quorums = []
    if phase == "rotation":
        quorums.append(postings((4, 6), before_insert=True))
    # The generated-only case stops and audits all voters together.
    # It does not attest a partial quorum or a key rotation.
    if phase not in ("split", "generated-sparse"):
        quorums.append(postings((5, 6)))
    if phase == "generated-sparse" and restarts != 1:
        raise ValueError(message)
    cold = postings((4, 5, 6))
    expected = {
        "case": case.get("name"),
        "backend": backend,
        "groups": groups,
        "restarts": restarts,
        "stopped": [probe[:2] for probe in cold],
        "rotated": [probe[:2] for probe in cold] if phase == "rotation" else [],
        "quorums": quorums,
        "cold": cold,
    }
    if phase == "rotation":
        # Require a readable surviving pair at each stop, then verify the
        # returning replica before another voter can lose its old key.
        expected["rotation_checks"] = [
            {
                "voter": 6,
                "envelopes": 6,
                "surviving": postings((4, 5), before_insert=True),
                "reopened": quorums[0],
            },
            {"voter": 4, "envelopes": 6, "surviving": quorums[1], "reopened": cold},
            {
                "voter": 5,
                "envelopes": 6,
                "surviving": postings((4, 6)),
                "reopened": cold,
            },
        ]
    if observed != json.dumps(expected, sort_keys=True):
        raise ValueError(message)
    unmatched.remove(props[0])
    return row


def quepaxa_restore(case, profile, unmatched):
    """Validate worker handoff and all three protected ranges after reopen."""
    error = "invalid QuePaxa restore evidence"
    props = case.findall("./properties/property[@name='quepaxa_restore']")
    if len(props) != 1:
        raise ValueError(error)
    try:
        report = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(error) from exc
    if not isinstance(report, dict) or report.keys() != {
        "assignments",
        "terminal_attempt",
        "placements",
        "verified_directories",
        "cold",
        "rows",
    }:
        raise ValueError(error)
    voters, replicas, workers = profile

    def positive(value):
        return type(value) is int and 0 < value < 2**64

    def records(key, count, width):
        rows = report[key]
        if (
            not isinstance(rows, list)
            or len(rows) != count
            or any(
                not isinstance(row, list)
                or len(row) != width
                or not all(map(positive, row))
                for row in rows
            )
        ):
            raise ValueError(error)
        return rows

    assignments = records("assignments", workers, 3)
    terminal = report["terminal_attempt"]
    if not positive(terminal) or any(owner > 3 for owner, _, _ in assignments):
        raise ValueError(error)
    if workers and terminal <= assignments[0][2]:
        raise ValueError(error)
    if workers == 2:
        old, new = assignments
        if old[0] == new[0] or old[1] >= new[1] or not old[2] < new[2] <= terminal:
            raise ValueError(error)

    placements = records("placements", 3 * replicas, 2)
    rosters = {}
    for group, node in placements:
        if node not in range(4, 4 + voters):
            raise ValueError(error)
        rosters.setdefault(group, set()).add(node)
    # Two root directories per node, then primary, change journal, WAL
    # and applied state per assigned replica. Unassigned nodes count only once.
    directories = report["verified_directories"]
    rows = report["rows"]
    if (
        placements != sorted(placements)
        or records("cold", 3 * replicas, 2) != placements
        or len(rosters) != 3
        or any(len(nodes) != replicas for nodes in rosters.values())
        or (replicas < voters and len(set(map(frozenset, rosters.values()))) < 2)
        or type(directories) is not int
        or directories != 2 * voters + 4 * len(placements)
        or not isinstance(rows, list)
        or len(rows) != 2
        or not valid_nonempty_pin(rows[0])
        or rows[1] != rows[0]
    ):
        raise ValueError(error)
    unmatched.remove(props[0])
    return report


def quepaxa_successors(case, restore, unmatched):
    """Bind the cold successor pair and both replays to this restore handoff."""
    error = "invalid QuePaxa restore successor evidence"
    props = case.findall("./properties/property[@name='quepaxa_restore_successors']")
    if len(props) != 1:
        raise ValueError(error)
    try:
        report = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
        receipt = report["receipt_sha256"]
        updated = report["live"]["rows_sha256"]
        written = report["post_write"]["rows_sha256"]
    except (KeyError, TypeError, ValueError, RecursionError) as exc:
        raise ValueError(error) from exc

    # The replay key adds one row to the restored three. Replaying it
    # cannot undo the later update. Only the final new write adds a fifth.
    pins = [restore["rows"][0], receipt, updated, written]
    if not all(map(valid_nonempty_pin, pins)) or len(set(pins)) != len(pins):
        raise ValueError(error)
    groups = sorted({group for group, _ in restore["placements"]})
    # Retire 6, 5 and 4 in order. Stop 7 alongside all original processes.
    # Only 8 and 9 serve reads before and after the cold restart.
    placements = [
        [[group, voter] for group in groups for voter in roster]
        for roster in ((4, 5, 7), (4, 7, 8), (7, 8, 9))
    ]
    quorum = dict(
        voters=[8, 9],
        row_count=4,
        rows_sha256=updated,
        replay_status=201,
        replay_sha256=receipt,
    )
    expected = dict(
        restore_sha256=canonical_json_sha256(restore),
        placements=placements,
        stopped=[7, 8, 9],
        receipt_sha256=receipt,
        conflict_status=409,
        live=quorum,
        cold=quorum,
        post_write=dict(voters=[8, 9], row_count=5, rows_sha256=written),
    )
    if json.dumps(report, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(error)
    unmatched.remove(props[0])
    return report


def statement_pages(case, name, unmatched):
    """Bind the first published read to the physical order and six key checks."""
    message = f"invalid statement page evidence for {name}"
    props = case.findall("./properties/property[@name='statement_pages']")
    if len(props) != 1:
        raise ValueError(message)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(message) from exc
    unmatched.remove(props[0])
    return row


def validate_statement_pages(records, cases):
    """Validate the same physical page boundary during collection and offline audit."""
    if not isinstance(records, dict) or records.keys() != set(cases):
        raise ValueError("incomplete statement page evidence")
    stores = set()
    for name, row in records.items():
        _check_statement_page(name, row, stores)


def _check_statement_page(name, row, stores):
    message = f"invalid statement page evidence for {name}"
    if (
        name not in PAGE_CASES
        or not isinstance(row, dict)
        or row.keys() != {"backend", "table", "instant", "groups", "boundary"}
        or row["backend"] != PAGE_CASES[name]
        or type(row["instant"]) is not int
        or not 0 < row["instant"] < 1 << 128
        or not isinstance(groups := row["groups"], list)
        or len(groups) != PAGE_WIDTH + 1
        or any(
            type(k) is not int or not 0 < k < 1 << 64 for k in [row["table"], *groups]
        )
        or len(set(groups)) != len(groups)
        or not isinstance(boundary := row["boundary"], list)
        or len(boundary) != 6
    ):
        raise ValueError(message)
    expected = [(node, group) for node in (4, 5, 6) for group in groups[-2:]]
    for item, pair in zip(boundary, expected, strict=True):
        if (
            not isinstance(item, list)
            or len(item) != 3
            or any(type(k) is not int for k in item[:2])
            or tuple(item[:2]) != pair
            or not isinstance(item[2], str)
            or not re.fullmatch("[0-9a-f]{32}", item[2])
            or item[2] in stores
        ):
            raise ValueError(message)
        stores.add(item[2])


def _checkpoint_record(case, catalog, family, positions, vectors):
    """Read one catalog-bound case property with exact unsigned positions."""
    message = f"invalid managed checkpoint {family} evidence for {catalog}"
    props = case.findall(f"./properties/property[@name='managed_checkpoint_{family}']")
    if len(props) != 1:
        raise ValueError(message)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(message) from exc
    if (
        not isinstance(row, dict)
        or row.keys() != {"catalog", *positions, *vectors}
        or row["catalog"] != catalog
    ):
        raise ValueError(message)
    for field, length in vectors.items():
        values = row[field]
        if not isinstance(values, list) or len(values) != length:
            raise ValueError(message)
        if any(type(n) is not int or not 0 < n < 2**64 for n in values):
            raise ValueError(message)
    if any(type(row[k]) is not int or not 0 < row[k] < 2**64 for k in positions):
        raise ValueError(message)
    return props[0], row, message


_CHECKPOINT_POSITIONS = ("sealed", "membership_exit", "converted", "previous_revision")


def _reopened_checkpoint(row, applied, revision):
    # A matching catalog revision alone says nothing about WAL replay. The
    # successor image includes the committed exit from joint membership.
    return (
        row["sealed"] < row["membership_exit"] <= row["converted"] <= applied
        and row["previous_revision"] < revision
    )


def checkpoint_replacement(case, catalog, unmatched):
    """Reconcile the sealed prefix, voter slot and live policy on both cold reads."""
    prop, row, message = _checkpoint_record(
        case,
        catalog,
        "replacement",
        (
            "group",
            "source",
            "alternate",
            "publication_queries",
            *_CHECKPOINT_POSITIONS,
            "rows",
            "successor_revision",
        ),
        dict(previous=3, successors=3, revoked=3, cold_applied=2, cold_revisions=2),
    )
    before, after = row["previous"], row["successors"]
    first, second = row["cold_applied"]
    if (
        before != sorted(set(before))
        or after != sorted(set(after))
        or set(before) | set(after) != {4, 5, 6, 7}
        or sum(a != b for a, b in zip(before, after, strict=True)) != 1
        or row["source"] not in before
        or row["source"] not in after
        or row["alternate"] not in before
        or row["source"] == row["alternate"]
        or row["publication_queries"] > 32
        or not _reopened_checkpoint(row, first, row["successor_revision"])
        or first >= second
        or row["cold_revisions"] != [row["successor_revision"]] * 2
        or row["revoked"] != after
        or row["rows"] != 4
    ):
        raise ValueError(message)
    unmatched.remove(prop)
    return row


def checkpoint_supersession(case, catalog, unmatched):
    """Require a strictly higher election term and the same cold publication."""
    prop, row, message = _checkpoint_record(
        case,
        catalog,
        "supersession",
        (
            "group",
            *_CHECKPOINT_POSITIONS,
            "published_revision",
            "cold_revision",
            "cold_applied",
        ),
        dict(successors=3, terms=2),
    )
    voters = row["successors"]
    old, new = row["terms"]
    if (
        voters != sorted(set(voters))
        or not set(voters) <= {4, 5, 6, 7}
        or old >= new
        or not _reopened_checkpoint(row, row["cold_applied"], row["published_revision"])
        or row["published_revision"] != row["cold_revision"]
    ):
        raise ValueError(message)
    unmatched.remove(prop)
    return row


def initial_child_proof(case, backend, unmatched):
    """Both child publications must come from one fixed catalog and data host."""
    error = "invalid initial child proof evidence"
    props = case.findall("./properties/property[@name='initial_child_proof']")
    if len(props) != 1:
        raise ValueError(error)
    try:
        row = json.loads(props[0].get("value", ""), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(error) from exc
    if (
        not isinstance(row, dict)
        or row.keys()
        != {"catalog_backend", "data_backend", "incarnation_sha256", "child_table_ids"}
        or row["catalog_backend"] != backend
        or row["data_backend"] != backend
        or not valid_nonempty_pin(row["incarnation_sha256"])
        or not isinstance(ids := row["child_table_ids"], list)
        or len(ids) != 2
        or any(type(value) is not int or not 0 < value < 2**64 for value in ids)
        or ids[0] == ids[1]
    ):
        raise ValueError(error)
    unmatched.difference_update(props)
    return row


def managed_rotation_progress(receipts, backend, claimed):
    """Reconcile dedicated Raft captures on one observed cold host cluster."""
    message = "invalid local managed rotation evidence"
    if len(receipts) != 3 or not all(receipts):
        raise ValueError(message)
    host = dict(catalog_backend=backend, data_backend=backend, managed_backend="raft")
    pins = ("root_sha256", "capture_sha256", "physical_sha256", "inventory_sha256")
    fields = {*host, *pins, "incarnation_sha256", "cut", "receipt_sha256"}
    voters = []
    seen = set()
    previous_term = previous_index = 0
    for receipt in receipts:
        try:
            row = json.loads(receipt, object_pairs_hook=unique_fields)
        except (ValueError, RecursionError) as exc:
            raise ValueError(message) from exc
        if (
            not isinstance(row, dict)
            or row.keys() != fields
            or any(row[key] != value for key, value in host.items())
            or not valid_nonempty_pin(row["incarnation_sha256"])
            or not all(valid_nonempty_pin(row[key]) for key in pins)
            or not isinstance(values := row["cut"], list)
            or len(values) != 6
            or any(type(value) is not int or not 0 < value < 2**64 for value in values)
        ):
            raise ValueError(message)
        checksum = row.pop("receipt_sha256")
        if checksum != canonical_json_sha256(row):
            raise ValueError(message)
        group, voter, term, index, prefix, applied = values
        incarnation = row["incarnation_sha256"]
        if not voters:
            if incarnation in claimed:
                raise ValueError(message)
            claimed.add(incarnation)
            cut = (incarnation, group, prefix)
        # Numerical cuts may coincide across runs. The underlying roots,
        # captures and cold generations must never be counted twice.
        observed = {key: row[key] for key in pins}
        if (
            (incarnation, group, prefix) != cut
            or len(set(observed.values())) != len(pins)
            or not claimed.isdisjoint(observed.values())
            or voter not in (4, 5, 6)
            or voter in seen
            or term < previous_term
            or index <= previous_index
            or applied <= max(index, prefix)
        ):
            raise ValueError(message)
        claimed.update(observed.values())
        voters.append(
            dict(
                voter=voter,
                cut_term=term,
                cut_index=index,
                applied=applied,
                **observed,
                receipt_sha256=checksum,
            )
        )
        seen.add(voter)
        previous_term, previous_index = term, index
    return dict(
        **host,
        incarnation_sha256=incarnation,
        group=group,
        recovered_prefix=prefix,
        voters=voters,
    )


# Only the responsible testcase can consume these properties. Index the
# entire report so duplicate or misplaced evidence cannot hide alongside
# a complete set of passing cases, including in a selected rerun.
CASE_EVIDENCE = {
    "local_storage_recovery": "local storage recovery",
    "encryption_migration": "encryption migration",
    "replica_takeover": "controller takeover",
    "released_roll": "released roll",
    "released_transfer": "released transfer",
    "released_lite_remounts": "released Lite remount",
    "relay_": "relay",
    "native_manifest_": "native manifest",
    "loopback_s3_": "loopback S3 TLS",
    "loopback_gcs_": "loopback GCS TLS",
    "managed_sql_grant": "managed SQL grant",
    "reclaim_quorum": "retirement quorum",
    "maintenance_job_recovery": "maintenance job recovery",
    quepaxa_qualification.FIELD: "QuePaxa compaction recovery",
    "mixed_index_recovery": "mixed index recovery",
    "quepaxa_restore": "QuePaxa restore",
    "quepaxa_statement_grants": "QuePaxa statement grant",
    "managed_checkpoint_replacement": "managed checkpoint replacement",
    "managed_checkpoint_supersession": "managed checkpoint supersession",
    "secondary_index_recovery": "secondary index",
    "statement_recovery": "statement recovery",
    "statement_pages": "statement page",
    "cold_data_account": "cold data account recovery",
    "query_revocation": "query revocation",
    "remote_document_grant": "remote document grant",
    "voter_read_grants": "voter read grant",
    "ranked_revocation": "ranked revocation",
    "peer_recovery": "peer recovery",
    "standby_tls_": "standby TLS",
    "initial_child_": "initial child proof",
}


# These measurements are validated directly on each testcase. A duplicate
# or contradictory copy elsewhere cannot be treated as diagnostic metadata.
ARCHIVE_MARKER = "encrypted_archive_destination_remount"
CAPACITY_MARKER = "encrypted_maintenance_capacity"
CHECKPOINT_MARKER = "encrypted_checkpoint_volume"
REMOUNT_MARKER = "encrypted_checkpoint_remount"
STANDBY_MARKER = "encrypted_standby_verifier_remount"
METADATA_MARKER = "encrypted_standby_metadata_key_remount"
MIGRATION_MARKER = "encrypted_migration_remount"
VOLUME_MARKERS = {
    CAPACITY_MARKER,
    ARCHIVE_MARKER,
    CHECKPOINT_MARKER,
    REMOUNT_MARKER,
    STANDBY_MARKER,
    METADATA_MARKER,
    MIGRATION_MARKER,
}
DERIVED_STORAGE_RECEIPTS = {
    "Raft": {"raft_derived_storage": "authenticated-and-scanned"},
    "QuePaxa": {"quepaxa_derived_storage": "authenticated-and-scanned"},
}
DERIVED_MARKERS = set().union(*DERIVED_STORAGE_RECEIPTS.values())
CASE_MEASUREMENTS = {
    *VOLUME_MARKERS,
    *DERIVED_MARKERS,
    *CATALOG_CASES.values(),
    CATALOG_SNAPSHOTS,
    quepaxa_qualification.CATALOG_REBUILD,
    *CUTOVER_METRICS,
    "commit_disconnect",
    "local_managed_rotation",
}


def index_case_evidence(report):
    pending = {prefix: set() for prefix in CASE_EVIDENCE}
    assigned = {
        prop
        for case in report.iter("testcase")
        for prop in case.findall("./properties/property")
    }
    for prop in report.iter("property"):
        name = prop.get("name", "")
        if prop not in assigned and (
            name in CASE_MEASUREMENTS
            or name.startswith(("issuer_", "session_expiry_", "tenant_"))
        ):
            raise ValueError(f"misplaced case measurement: {name}")
        for prefix, entries in pending.items():
            if name.startswith(prefix):
                entries.add(prop)
                break
    return pending


def validate_catalog_snapshots(report):
    """Bind each encrypted generation and its cold receipt to the same restart."""
    steps = report.get(CATALOG_CASES[COMPACTED_CATALOG_CASE])
    snapshots = report.get(CATALOG_SNAPSHOTS)
    if not all(
        isinstance(rows, list) and len(rows) == 3 for rows in (steps, snapshots)
    ):
        raise ValueError("incomplete QuePaxa catalog snapshot rotation")
    digests = {
        "selector_sha256",
        "source_sha256",
        "package_sha256",
        "receipt_sha256",
        "cold_receipt_sha256",
    }
    nodes = set()
    generations = set()
    selectors = set()
    receipts = set()
    packages = set()
    previous = 0
    for step, snapshot in zip(steps, snapshots, strict=True):
        if (
            not isinstance(step, dict)
            or step.keys() != {"voter", "applied_through"}
            or not isinstance(snapshot, dict)
            or snapshot.keys()
            != {"voter", "generation_id", "snapshot_index", "cut_index", *digests}
            or any(
                type(n) is not int
                for n in (
                    step["voter"],
                    step["applied_through"],
                    snapshot["voter"],
                    snapshot["snapshot_index"],
                    snapshot["cut_index"],
                )
            )
            or step["voter"] != snapshot["voter"]
            or not previous < step["applied_through"] < 2**64
            or not 0 < snapshot["snapshot_index"] <= snapshot["cut_index"] < 2**64
            or snapshot["cut_index"] > step["applied_through"]
            or not isinstance(snapshot["generation_id"], str)
            or not re.fullmatch(r"[0-9a-f]{32}", snapshot["generation_id"])
            or not all(valid_nonempty_pin(snapshot[field]) for field in digests)
            or snapshot["receipt_sha256"] != snapshot["cold_receipt_sha256"]
        ):
            raise ValueError("invalid QuePaxa catalog snapshot rotation receipt")
        nodes.add(step["voter"])
        generations.add(snapshot["generation_id"])
        selectors.add(snapshot["selector_sha256"])
        receipts.add(snapshot["receipt_sha256"])
        packages.update((snapshot["source_sha256"], snapshot["package_sha256"]))
        previous = step["applied_through"]
    # These voters publish independent local, randomly encrypted checkpoints.
    if (
        nodes != {1, 2, 3}
        or len(packages) != 6
        or any(len(values) != 3 for values in (generations, selectors, receipts))
    ):
        raise ValueError("repeated QuePaxa catalog snapshot rotation identity")


def standby_tls_evidence(case, name, pending):
    """Accept one ordered handshake and replay trace for this exact TLS profile."""
    strict = name.endswith("[hybrid-mldsa87]")
    required = {
        "classical_group": "TlsAlert",
        "weaker_hybrid": "TlsAlert",
        "untrusted_ca": "TlsCertificateNotVerified",
    }
    if strict:
        required["classical_identity"] = "TlsAlert"
    required["trusted"] = None
    if strict:
        required.update(
            overlap_original=None,
            rollover=None,
            retired_issuer="TlsCertificateNotVerified",
            replacement_classical_identity="TlsAlert",
            replacement_classical_group="TlsAlert",
            replacement_weaker_hybrid="TlsAlert",
            replacement=None,
            old_primary="fenced",
            promotion=None,
            reopened=None,
        )

    props = case.findall("./properties/property[@name='standby_tls_step']")
    pending.difference_update(props)
    invalid = f"missing or invalid standby TLS evidence: {name}"
    if len(props) != len(required):
        raise ValueError(invalid)
    steps = {}
    acknowledged = 0
    for prop, (stage, expected) in zip(props, required.items(), strict=True):
        observed, _, value = (prop.get("value") or "").partition(":")
        if observed != stage:
            raise ValueError(invalid)
        if expected is not None:
            if value != expected:
                raise ValueError(invalid)
            steps[stage] = value
            continue
        if not re.fullmatch(r"[1-9][0-9]{0,19}", value) or int(value) >= 2**64:
            raise ValueError(invalid)
        lsn = int(value)
        if stage in ("promotion", "reopened"):
            if lsn != acknowledged + 1:
                raise ValueError(invalid)
        elif lsn <= acknowledged:
            raise ValueError(invalid)
        else:
            acknowledged = lsn
        steps[stage] = lsn
    return steps


def verify_results(path, matrix, *, require_volume=False, selection=None):
    # Keep the full focus when selecting cases. Several checks depend on
    # the grant, backend and volume requirements of the original inventory.
    expected = selected_cases(matrix, selection)
    # Only the checkpoint suite intentionally shares an identical matrix
    # between two modes. All other mounted focuses inherit this requirement.
    mounted = require_volume or (
        matrix != MANAGED_CHECKPOINTS
        and any(matrix == FOCUSED[focus] for focus in VOLUME_FOCUSES)
    )
    seen = set()
    timings = {}
    rotation_identities = set()
    voter_images = set()
    report = ET.parse(path)
    for node in report.iter():
        if node.tag == "testcase" and any(
            node.find(tag) is not None for tag in ("failure", "error", "skipped")
        ):
            name = f"{node.get('classname')}.py::{node.get('name')}"
            raise ValueError(f"required test did not pass: {name}")
        if node.tag in ("failure", "error", "skipped"):
            raise ValueError("test suite did not pass (misplaced outcome)")
        if node.tag not in ("testsuite", "testsuites"):
            continue
        if any(node.get(key, "0") != "0" for key in ("errors", "failures", "skipped")):
            raise ValueError("required test suite did not pass")
        if "tests" in node.attrib and node.get("tests") != str(
            sum(1 for _ in node.iter("testcase"))
        ):
            raise ValueError("test suite count disagrees with recorded cases")
    pending = index_case_evidence(report)
    for case in report.iter("testcase"):
        name = f"{case.get('classname')}.py::{case.get('name')}"
        if name not in expected or name in seen:
            raise ValueError(f"unexpected or repeated test: {name}")
        # Bind the signer pair and independent verifier to this case even
        # for selected reruns and packaged SDK restore drills.
        if name in SIGNED_NATIVE_CASES:
            properties = [
                prop
                for prop in case.findall("./properties/property")
                if prop in pending["native_manifest_"]
            ]
            observed = {p.get("name"): p.get("value") for p in properties}
            required = MANIFEST_EVIDENCE
            if name == CUTOVER_CASE:
                required = {
                    **required,
                    "native_manifest_post_rename_verified_generations": "2",
                }
            if len(properties) != len(required) or observed != required:
                raise ValueError(f"missing or invalid native manifest evidence: {name}")
            pending["native_manifest_"].difference_update(properties)
            timings.setdefault("native_manifests", {})[name] = observed
        checks = [
            (prop.get("name"), prop.get("value"))
            for prop in case.findall("./properties/property")
            if prop.get("name") in DERIVED_MARKERS
        ]
        if consensus := DERIVED_STORAGE_CASES.get(name):
            # Check multiplicity before normalizing the observed property.
            if checks != list(DERIVED_STORAGE_RECEIPTS[consensus].items()):
                raise ValueError(
                    f"missing or invalid {consensus} storage evidence: {name}"
                )
            timings.setdefault("derived_storage", {})[name] = dict(checks)
        elif checks:
            raise ValueError(f"misplaced derived storage evidence: {name}")
        if name in QUEPAXA_STATEMENT_CASES:
            properties = case.findall(
                "./properties/property[@name='quepaxa_statement_grants']"
            )
            if [p.get("value") for p in properties] != [QUEPAXA_STATEMENT_GRANT]:
                raise ValueError(f"invalid QuePaxa statement grant evidence: {name}")
            pending["quepaxa_statement_grants"].difference_update(properties)
            timings.setdefault("quepaxa_statement_grants", {})[name] = properties[
                0
            ].get("value")
        # The remounted owner is a property of the case. A focused rerun
        # must exercise the same storage path as a complete matrix.
        expected_marker = (
            CHECKPOINT_MARKER if mounted or name in VOLUME_ONLY_CASES else None
        )
        if name in migration.NODES or name in migration.TAKEOVER_NODES:
            expected_marker = MIGRATION_MARKER
        elif name in CAPACITY_CASES:
            expected_marker = CAPACITY_MARKER
        elif name in CHECKPOINT_REMOUNT_CASES:
            expected_marker = REMOUNT_MARKER
        elif name in ARCHIVE_REMOUNT_CASES:
            expected_marker = ARCHIVE_MARKER
        elif name == f"test_standby.py::{STANDBY_METADATA_CASE}":
            expected_marker = METADATA_MARKER
        elif name in STANDBY_REMOUNT_CASES:
            expected_marker = STANDBY_MARKER
        markers = [
            (prop.get("name"), prop.get("value"))
            for prop in case.findall("./properties/property")
            if prop.get("name") in VOLUME_MARKERS
        ]
        if expected_marker:
            if markers != [(expected_marker, volume_profile())]:
                raise ValueError(
                    f"missing or invalid encrypted volume evidence: {name}"
                )
        elif markers:
            raise ValueError(f"misplaced encrypted volume evidence: {name}")
        if storage_case := LOCAL_STORAGE_CASES.get(name):
            from . import local_cluster

            field = "local_storage_recovery"
            receipt = release_observation(
                case, field, pending[field], f"invalid local storage recovery: {name}"
            )
            local_cluster.verify(storage_case, receipt)
            timings.setdefault(field, {})[name] = receipt
        if name == LITE_EXPORT_CASE:
            field = "released_lite_remounts"
            error = f"invalid released Lite remount evidence: {name}"
            pins = release_observation(case, field, pending[field], error)
            if (
                pins.keys() != {"source_sha256", "destination_sha256"}
                or not all(map(valid_nonempty_pin, pins.values()))
                or pins["source_sha256"] == pins["destination_sha256"]
            ):
                raise ValueError(error)
            timings[field] = pins
        if name in RELEASE_ROLL_CASES:
            timings.setdefault("released_rolls", {})[name] = released_roll(
                case, name, pending["released_roll"]
            )
        if name in RELEASE_TRANSFER_CASES:
            timings.setdefault("released_transfers", {})[name] = released_transfer(
                case, name, pending["released_transfer"]
            )
        if name in migration.NODES:
            observation = release_observation(
                case,
                "encryption_migration",
                pending["encryption_migration"],
                f"missing or invalid encryption migration evidence: {name}",
            )
            timings.setdefault("encryption_migrations", {})[name] = observation
        if name in migration.TAKEOVER_NODES:
            timings.setdefault("replica_takeovers", {})[name] = release_observation(
                case,
                "replica_takeover",
                pending["replica_takeover"],
                f"missing or invalid controller takeover evidence: {name}",
            )
        if name in PAGE_CASES:
            timings.setdefault("statement_pages", {})[name] = statement_pages(
                case, name, pending["statement_pages"]
            )
        if name in STATEMENT_CASES:
            facts = case.findall("./properties/property[@name='statement_recovery']")
            if [p.get("value") for p in facts] != [STATEMENT_CASES[name]]:
                raise ValueError(
                    f"missing or invalid statement recovery evidence: {name}"
                )
            pending["statement_recovery"].remove(facts[0])
            timings.setdefault("statement_recovery", {})[name] = STATEMENT_CASES[name]
        if name in SECONDARY_CASES:
            backend, voters, profile = SECONDARY_CASES[name]
            facts = case.findall(
                "./properties/property[@name='secondary_index_recovery']"
            )
            if [p.get("value") for p in facts] != [f"{backend}:{voters}:{profile}"]:
                raise ValueError(f"missing or invalid secondary index evidence: {name}")
            pending["secondary_index_recovery"].remove(facts[0])
            timings.setdefault("secondary_index_recovery", {})[name] = {
                "backend": backend,
                "data_voters": voters,
                "protection": profile,
            }
        if name in DATA_ACCOUNT_CASES:
            backend = name.rsplit("[", 1)[1].removesuffix("]")
            receipts = case.findall("./properties/property[@name='cold_data_account']")
            wanted = {
                f"{backend}:{node}:{provider}:4"
                for node, provider in DATA_ACCOUNT_VOTERS.items()
            }
            if (
                len(receipts) != len(wanted)
                or {p.get("value") for p in receipts} != wanted
            ):
                raise ValueError(f"incomplete cold data account recovery: {name}")
            pending["cold_data_account"].difference_update(receipts)
            timings.setdefault("data_account_rotation", {})[backend] = [
                {"voter": node, "provider": provider, "verified_directories": 4}
                for node, provider in DATA_ACCOUNT_VOTERS.items()
            ]
        if name in STANDBY_TLS_NODES:
            timings.setdefault("standby_tls", {})[name] = standby_tls_evidence(
                case, name, pending["standby_tls_"]
            )
        if expected_marker and name in PEER_DISK_CASES:
            # The same stopped cut covers all three metadata and data voters.
            # Each catalog has a WAL, projection and auth store. Data has a
            # local auth, session and apply roots plus four directories per shard.
            test = case.get("name").partition("[")[0]
            backend, shards = PEER_STORAGE[test]
            stores = 3 * (3 + 3 + 4 * shards)
            props = case.findall("./properties/property[@name='peer_recovery']")
            pending["peer_recovery"].difference_update(props)
            receipts = [prop.get("value") for prop in props]
            if receipts != [f"{backend}:{stores}"]:
                raise ValueError(f"missing or invalid peer recovery evidence: {name}")
            timings.setdefault("peer_recovery", {})[name] = {
                "backend": backend,
                "verified_directories": stores,
            }
        receipts = [
            prop.get("value")
            for prop in case.findall("./properties/property")
            if prop.get("name") == "commit_disconnect"
        ]
        rotations = [
            (prop.get("name"), prop.get("value"))
            for prop in case.findall("./properties/property")
            if prop.get("name") in CATALOG_CASES.values()
        ]
        managed = [
            prop.get("value")
            for prop in case.findall("./properties/property")
            if prop.get("name") == "local_managed_rotation"
        ]
        if name in MAINTENANCE_JOB_CASES:
            jobs = timings.setdefault("maintenance_job_recovery", {})
            receipt = maintenance_job_recovery(
                case, name, pending["maintenance_job_recovery"]
            )
            if any(
                row["store_ids_sha256"] == receipt["store_ids_sha256"]
                for row in jobs.values()
            ):
                raise ValueError("reused maintenance job recovery store inventory")
            jobs[name] = receipt
        if name in quepaxa_qualification.CASES:
            field = quepaxa_qualification.FIELD
            received = timings.setdefault(field, {})
            receipt = quepaxa_qualification.validate(
                release_observation(
                    case, field, pending[field], quepaxa_qualification.ERROR
                ),
                quepaxa_qualification.CASES[name],
            )
            prior = {
                voter["generation_sha256"]
                for previous in received.values()
                for voter in previous["voters"]
            }
            if any(v["generation_sha256"] in prior for v in receipt["voters"]):
                raise ValueError("reused QuePaxa compaction recovery generation")
            received[name] = receipt
        if name in MIXED_INDEX_CASES:
            timings.setdefault("mixed_index_recovery", {})[name] = mixed_index_recovery(
                case, name, pending["mixed_index_recovery"]
            )
        profile = (
            TAKEOVER_PROFILE if name == RESTORE_DRAIN_CASE else RESTORE_CASES.get(name)
        )
        if profile:
            unmatched = pending["quepaxa_restore"]
            restore = quepaxa_restore(case, profile, unmatched)
            if name == RESTORE_DRAIN_CASE:
                restore["successors"] = quepaxa_successors(case, restore, unmatched)
            timings.setdefault("quepaxa_restore", {})[name] = restore
        if catalog := REPLACEMENT_CASES.get(name):
            timings.setdefault("managed_checkpoint_replacement", {})[catalog] = (
                checkpoint_replacement(
                    case, catalog, pending["managed_checkpoint_replacement"]
                )
            )
        if catalog := SUPERSESSION_CASES.get(name):
            timings.setdefault("managed_checkpoint_supersession", {})[catalog] = (
                checkpoint_supersession(
                    case, catalog, pending["managed_checkpoint_supersession"]
                )
            )
        if backend := RECLAIM_CASES.get(name):
            timings.setdefault("retirement_quorum", {})[backend] = reclaim_quorum(
                case, backend, pending["reclaim_quorum"]
            )
        if backend := CHILD_PROOF_CASES.get(name):
            proofs = timings.setdefault("initial_child_proofs", {})
            proof = initial_child_proof(case, backend, pending["initial_child_"])
            if any(
                other["incarnation_sha256"] == proof["incarnation_sha256"]
                for other in proofs.values()
            ):
                raise ValueError("reused initial child proof cluster")
            proofs[backend] = proof
        if expected_marker and name in MANAGED_SQL_CASES:
            timings.setdefault("managed_sql_grants", {})[name] = managed_sql_grants(
                case, pending["managed_sql_grant"]
            )
        if name in ROTATION_CASES:
            catalog = ROTATION_CASES[name]
            timings.setdefault("local_managed_rotation", {})[catalog] = (
                managed_rotation_progress(managed, catalog, rotation_identities)
            )
        elif managed:
            raise ValueError("misplaced local managed rotation evidence")
        if name in CATALOG_CASES or rotations:
            expected_key = CATALOG_CASES.get(name)
            backend = "Raft" if name == RAFT_CATALOG_CASE else "QuePaxa"
            if (
                len(rotations) != 1
                or rotations[0][0] != expected_key
                or not rotations[0][1]
            ):
                raise ValueError(
                    f"missing or misplaced {backend} catalog rotation evidence"
                )
            steps = json.loads(rotations[0][1])
            if (
                not isinstance(steps, list)
                or len(steps) != 3
                or any(
                    not isinstance(step, list)
                    or len(step) != 2
                    or any(type(n) is not int or not 0 < n < 2**64 for n in step)
                    for step in steps
                )
                or {node for node, _ in steps} != {1, 2, 3}
                or not steps[0][1] < steps[1][1] < steps[2][1]
            ):
                raise ValueError(f"invalid {backend} catalog rotation evidence")
            timings[expected_key] = [
                {"voter": node, "applied_through": cut} for node, cut in steps
            ]
        snapshots = case.findall(f"./properties/property[@name='{CATALOG_SNAPSHOTS}']")
        if name == COMPACTED_CATALOG_CASE or snapshots:
            if name != COMPACTED_CATALOG_CASE or len(snapshots) != 1:
                raise ValueError(
                    "missing or misplaced QuePaxa catalog snapshot evidence"
                )
            timings[CATALOG_SNAPSHOTS] = json.loads(
                snapshots[0].get("value", ""), object_pairs_hook=unique_fields
            )
            validate_catalog_snapshots(timings)
        rebuild_key = quepaxa_qualification.CATALOG_REBUILD
        rebuild = case.findall(f"./properties/property[@name='{rebuild_key}']")
        if name == quepaxa_qualification.REBUILD_CASE or rebuild:
            if name != quepaxa_qualification.REBUILD_CASE or len(rebuild) != 1:
                raise ValueError(
                    "missing or misplaced QuePaxa catalog rebuild evidence"
                )
            timings[rebuild_key] = json.loads(
                rebuild[0].get("value", ""), object_pairs_hook=unique_fields
            )
            quepaxa_qualification.validate_catalog_rebuild(timings)
        if name in DISCONNECT_CASES or receipts:
            backend = DISCONNECT_CASES.get(name)
            valid = {
                f"{backend}:{issuer}:{successor}:6": (issuer, successor)
                for issuer in range(1, 4)
                for successor in range(1, 4)
                if issuer != successor
            }
            if not backend or len(receipts) != 1 or receipts[0] not in valid:
                raise ValueError(f"invalid commit disconnect evidence: {name}")
            issuer, successor = valid[receipts[0]]
            timings.setdefault("commit_disconnect", {})[backend] = {
                "issuer": issuer,
                "successor": successor,
                "verified_directories": 6,
            }
        if observed := query_revocations(case, pending["query_revocation"]):
            timings.setdefault("query_revocation", {})[name] = observed
        if name in RANKED_CASES:
            engine = name.rsplit("[", 1)[1].removesuffix("]")
            props = case.findall("./properties/property[@name='ranked_revocation']")
            pending["ranked_revocation"].difference_update(props)
            checks = [prop.get("value") for prop in props]
            if checks != ["rerank-regrant", "embedding-regrant", RANKED_PROOFS[engine]]:
                raise ValueError(f"invalid ranked revocation evidence: {name}")
            timings.setdefault("ranked_revocation", {})[engine] = checks
        elif case.find("./properties/property[@name='ranked_revocation']") is not None:
            raise ValueError(f"misplaced ranked revocation evidence: {name}")
        if name in VOTER_GRANT_CASES:
            timings.setdefault("voter_read_grants", {})[name] = voter_read_grants(
                case, name, pending["voter_read_grants"], voter_images
            )
        if name in REMOTE_DOCUMENT_CASES:
            backend = name.rsplit("[", 1)[1].removesuffix("]")
            timings.setdefault("remote_document_grants", {})[backend] = (
                remote_document_grants(case, backend, pending["remote_document_grant"])
            )
        elif any(
            prop.get("name", "").startswith("remote_document_grant")
            for prop in case.findall("./properties/property")
        ):
            raise ValueError(f"misplaced remote document grant evidence: {name}")
        if backend := loopback_storage.CASES.get(name):
            prefix = f"loopback_{backend}_"
            field = prefix + "tls"
            prop = case.find(f"./properties/property[@name='{field}']")
            if prop is None:
                raise ValueError(f"missing loopback {backend.upper()} TLS evidence")
            pending[prefix].remove(prop)
            timings[field] = loopback_storage.verify(
                backend,
                json.loads(prop.get("value", ""), object_pairs_hook=unique_fields),
            )
        if issuer := issuer_measurements(case, name):
            timings.setdefault("issuer_tls", {})[ISSUER_TESTS[name]] = issuer
        timings.update(relay_measurements(case, name, pending["relay_"]))
        timings.update(recovery_timings(case, name))
        seen.add(name)
    for prefix, entries in pending.items():
        if entries:
            raise ValueError(f"duplicate or misplaced {CASE_EVIDENCE[prefix]} evidence")
    if missing := expected - seen:
        raise ValueError(f"missing required tests: {sorted(missing)}")
    if pages := expected & PAGE_CASES.keys():
        validate_statement_pages(timings.get("statement_pages"), pages)
    if migrations := expected & migration.NODES.keys():
        migration.validate_migrations(
            timings.get("encryption_migrations"), selection=migrations
        )
    if takeovers := expected & migration.TAKEOVER_NODES.keys():
        migration.validate_takeovers(
            timings.get("replica_takeovers"), selection=takeovers
        )
    return sorted(seen), timings


def fingerprint(path):
    pins = pin_file(path)
    return pins[-1][1], digest_pinned(pins)


def released_proof_sources():
    """Public test vectors written by the released store-root signers."""
    directory = (
        ROOT / "zig/pkg/antfly/src/metadata/testdata" / f"v{RELEASED_CLI_VERSION}"
    )
    return {
        path.name: path
        for path in directory.iterdir()
        if path.suffix in (".batch", ".snapshot", ".json")
    }


def released_proof_inputs():
    pins = {name: fingerprint(path) for name, path in released_proof_sources().items()}
    if (
        canonical_json_sha256({name: digest for name, (_, digest) in pins.items()})
        != RELEASED_PROOFS_SHA256
    ):
        raise ValueError("unexpected released proof fixture set")
    return pins


def released_proof_receipt():
    return {"version": RELEASED_CLI_VERSION, "sha256": RELEASED_PROOFS_SHA256}


def _embedded_sources():
    package = EMBEDDED.parent / "src/antfly_embedded"
    if not (package / "__init__.py").is_file():
        raise ValueError("missing embedded Python source binding")
    return {
        path.relative_to(package).as_posix(): fingerprint(path)
        for path in package.rglob("*.py")
    }


def _source_digest(files):
    return canonical_json_sha256({name: pin[1] for name, pin in files.items()})


def _embedded_drivers(*names):
    # Pass the same configuration explicitly to pytest. In particular, the
    # SDK tests run from tests/ but read settings in the parent project.
    return {
        "pyproject.toml": fingerprint(EMBEDDED.parent / "pyproject.toml"),
        **{
            name: fingerprint(EMBEDDED / name)
            for name in ("conftest.py", "test_file_encryption.py", *names)
        },
    }


def embedded_kms_inputs():
    exports = {name: fingerprint(EMBEDDED / "data" / name) for name in KMS_EXPORTS}
    if {name: pin[1] for name, pin in exports.items()} != KMS_EXPORTS:
        raise ValueError(
            "released KMS migration export does not match its pinned SHA-256"
        )
    driver = _embedded_drivers(
        "kms_fixture.py", "test_kms_encryption.py", "test_protected_tables.py"
    )
    return exports, _embedded_sources(), driver


def _embedded_kms_receipt(inputs):
    if embedded_kms_inputs() != inputs:
        raise ValueError("embedded KMS inputs changed during qualification")
    exports, sources, driver = inputs
    return {
        "released_exports": {name: pin[1] for name, pin in exports.items()},
        "python_sdk_source": _source_digest(sources),
        "driver": _source_digest(driver),
    }


def _embedded_environment(env, library):
    env.update(
        ANTFLY_LIBRARY=str(library),
        ANTFLY_LITE_REQUIRE_LIBRARY="1",
        PYTHONPATH=str(EMBEDDED.parent / "src"),
        PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
        PYTHONNOUSERSITE="1",
    )


def embedded_storage_inputs(focus):
    """Identify the local Python binding, drivers and any fixture bytes."""
    if focus == EMBEDDED_CAPACITY_FOCUS:
        driver = {
            f"e2e/{name}": fingerprint(E2E / name)
            for name in (
                "conftest.py",
                "encrypted_volumes.py",
                "helpers.py",
                "port_reservations.py",
                "pyproject.toml",
                "test_embedded_capacity.py",
            )
        }
        driver.update(
            {
                f"sdk/{name}": fingerprint(EMBEDDED / name)
                for name in ("embedded_graph_fixture.py", "test_file_encryption.py")
            }
        )
        return None, _embedded_sources(), driver
    fixture = None
    if focus == EMBEDDED_WRITER_FOCUS:
        drivers = ("directory_writer_fixture.py", "test_directory_writer_upgrade.py")
    else:
        fixture = fingerprint(EMBEDDED / "data" / EMBEDDED_FIXTURE)
        if fixture[1] != EMBEDDED_FIXTURE_SHA256:
            raise ValueError(
                "released plaintext fixture does not match its pinned SHA-256"
            )
        drivers = ("test_released_plaintext_upgrade.py",)
    return fixture, _embedded_sources(), _embedded_drivers(*drivers)


def run_suite(directory, matrix, env, *, selection=None):
    if selection is not None:
        # Only exact, enumerated pytest node IDs can reach the subprocess.
        selectors = sorted(selected_cases(matrix, selection))
    elif any(matrix is FOCUSED[name] for name in EMBEDDED_STORAGE_FOCUSES):
        # New storage cases must enter the inventory before they can pass.
        selectors = [f"{module}.py" for module in matrix]
    else:
        selectors = [
            f"{module}.py::{test}" for module, tests in matrix.items() for test in tests
        ]
        # Collect the entire fixture variant, including future operators.
        # An unaccounted case must fail the exact evidence inventory.
        for focus, backend in DERIVED_BACKENDS.items():
            if matrix == FOCUSED[focus]:
                selectors = [*(f"{module}.py" for module in matrix), "-k", backend]
                break
    historical = any(
        node.startswith(
            ("test_released_root_proofs.py", "test_released_enrollment_archive.py")
        )
        for node in selectors
    )
    proof_inputs = released_proof_inputs() if historical else None
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp) / "results.xml"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "-rs",
                "--tb=short",
                "--rootdir=.",
                # Embedded checks disable plugin autoload. Use the same
                # single-process E2E collection as the inventory check.
                *(("-c", "../pyproject.toml") if directory == EMBEDDED else ()),
                *(
                    ("-c", "pyproject.toml", "-o", "addopts=", "-p", "no:e2e_scheduler")
                    if directory == E2E
                    and env.get("PYTEST_DISABLE_PLUGIN_AUTOLOAD") == "1"
                    else ()
                ),
                # Qualification also runs with a read-only source mount.
                "-p",
                "no:cacheprovider",
                # Signed recovery cases attach evidence with record_property.
                "-o",
                "junit_family=xunit1",
                f"--junitxml={report}",
                *selectors,
            ],
            cwd=directory,
            env={**env, "ANTFLY_E2E_DURATION_FILE": str(Path(tmp) / "durations.json")},
            stdout=sys.stderr,
            check=True,
        )
        cases, timings = verify_results(
            report,
            matrix,
            require_volume=env.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1",
            selection=selection,
        )
    if proof_inputs is not None:
        if released_proof_inputs() != proof_inputs:
            raise ValueError("released proof fixtures changed during qualification")
        timings["released_proofs"] = released_proof_receipt()
    return cases, timings


def local_environment(tools, required):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(
            (
                "ANTFLY_",
                "AWS_",
                "AZURE_",
                "GCE_",
                "MINIO_",
                "OBJECTSTORE_",
                "PYTEST_",
                "GOOGLE_",
                "CLOUDSDK_",
                "GCS_",
            )
        )
    }
    # Pytest only rewrites assertions in some modules. Keep assertions in
    # imported recovery and volume helpers active in every child interpreter.
    env.pop("PYTHONOPTIMIZE", None)
    for name, setting in required:
        executable = shutil.which(os.environ.get(setting, name) if setting else name)
        if not executable:
            raise ValueError(f"missing executable: {name}")
        tools[name] = Path(executable).resolve()
        if setting:
            env[setting] = str(tools[name])
    env.update(
        NO_PROXY="localhost,127.0.0.1,::1",
        no_proxy="localhost,127.0.0.1,::1",
    )
    if "managed_raft_driver" in tools:
        env["ANTFLY_MANAGED_RAFT_TEST_BIN"] = str(tools["managed_raft_driver"])
    elif "antfly" in tools:
        env.update(ANTFLY_BIN=str(tools["antfly"]), ANTFLY_BINARY=str(tools["antfly"]))
    return env


def report_run(scope, tools, builds, started, cases, timings):
    for name, path in tools.items():
        if file_generation(path.stat()) != builds[name][0]:
            raise ValueError(f"executable changed during qualification: {name}")
    report = {
        "version": 1,
        "scope": scope,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(UTC).isoformat(),
        "sha256": {name: digest for name, (_, digest) in builds.items()},
        "passed": cases,
    }
    if "released" in builds:
        report["released_cli_version"] = RELEASED_CLI_VERSION
    signed = {k: timings[k] for k in CUTOVER_METRICS if k in timings}
    if signed:
        report["signed_recovery"] = signed
    report.update({k: v for k, v in timings.items() if k not in CUTOVER_METRICS})
    return report


def check_released_writer(path, builds, released_sha256, *, env=None):
    """Probe only the independently pinned executable used for this upgrade."""
    if builds["antfly"][1] == builds["released"][1]:
        raise ValueError("released writer is a copy of the candidate")
    if builds["released"][1] != released_sha256:
        raise ValueError("released writer does not match the pinned SHA-256")
    generation = builds["released"][0]
    if file_generation(path.stat()) != generation:
        raise ValueError("released writer changed before version check")
    try:
        probe = subprocess.run(
            [str(path), "--version"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env,
            timeout=10,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError("could not verify released writer version") from exc
    if file_generation(path.stat()) != generation:
        raise ValueError("released writer changed during version check")
    banner = f"antfly {RELEASED_CLI_VERSION} (zig runtime)".encode()
    if probe.stdout.splitlines() != [banner]:
        raise ValueError(f"released writer must be Antfly v{RELEASED_CLI_VERSION}")


def manifest_library(path):
    if path is None:
        raise ValueError("signed native recovery requires --openssl-library")
    library = path.resolve(strict=True)
    if not library.is_file():
        raise ValueError("--openssl-library must name a libcrypto file")
    return library


def qualify_focused(
    binary,
    focus,
    *,
    released=None,
    released_sha256=None,
    proxy=None,
    client_binary=None,
    openssl_library=None,
    embedded_library=None,
    selection=None,
):
    matrix = FOCUSED[focus]
    # The snapshot host is linked into the test driver. No server CLI is run.
    target = "managed_raft_driver" if focus == SNAPSHOT_FOCUS else "antfly"
    live_writer = focus == EMBEDDED_WRITER_FOCUS
    library_only = focus in EMBEDDED_LIBRARY_ONLY
    if library_only and binary is not None:
        raise ValueError(
            f"{focus} uses embedded libraries and does not accept --binary"
        )
    tools = {} if library_only else {target: binary.resolve(strict=True)}
    if matrix is MANAGED_CHECKPOINTS and tools[target].name != "antfly":
        # Both checkpoint fixtures resolve symlinks and require this CLI name.
        raise ValueError(
            "managed checkpoint drills require a binary that resolves to antfly"
        )
    if client_binary is not None:
        if focus != GO_TLS_FOCUS:
            raise ValueError("separate TLS client requires go-sdk-ingress")
        tools["antfly_client"] = client_binary.resolve(strict=True)
    if focus in RELEASE_FOCUSES or live_writer:
        if not released or not released_sha256:
            raise ValueError("upgrade requires --released and --released-sha256")
        role = "released_embedded" if live_writer else "released"
        tools[role] = released.resolve(strict=True)
    elif released is not None or released_sha256 is not None:
        raise ValueError("unexpected released writer for this focus")
    tls = focus in (
        "managed-checkpoints",
        "managed-encrypted-checkpoints",
        SNAPSHOT_FOCUS,
        STANDBY_TLS_FOCUS,
        PEER_FOCUS,
        PEER_DISK_FOCUS,
    )
    required = TLS_TOOLS if tls else ()
    if focus == SIGNED_NATIVE_FOCUS:
        tools["libcrypto"] = manifest_library(openssl_library)
        required = (("openssl", "ANTFLY_PQ_OPENSSL"),)
    elif openssl_library is not None:
        raise ValueError("unexpected --openssl-library for this focus")
    if focus in EMBEDDED_FOCUSES:
        if embedded_library is None or not embedded_library.is_file():
            raise ValueError(f"{focus} requires --embedded-library")
        tools["embedded"] = embedded_library.resolve(strict=True)
    elif embedded_library is not None:
        raise ValueError("unexpected --embedded-library for this focus")
    if focus in TENANT_FOCUSES:
        if not os.environ.get("ANTFLY_TENANT_SDK_PROBE"):
            raise ValueError("set ANTFLY_TENANT_SDK_PROBE to the Go tenant probe")
        required = (("tenant_sdk", "ANTFLY_TENANT_SDK_PROBE"),)
    if focus in (GO_TLS_FOCUS, CLUSTER_RELAY_FOCUS):
        if not os.environ.get("ANTFLY_GO_TLS_PROBE"):
            raise ValueError("set ANTFLY_GO_TLS_PROBE to the Go TLS probe")
        required = (
            *TLS_TOOLS,
            ("psql", "ANTFLY_PSQL"),
            ("go_tls", "ANTFLY_GO_TLS_PROBE"),
        )
    if focus == RANKED_FOCUS:
        required = (("go", "ANTFLY_ISSUER_GO"),)
    if focus in PROXY_ENV:
        tools["proxy"] = (proxy or OUT / "s3-tls-proxy").resolve(strict=True)
        required = {
            ISSUER_FOCUS: (
                ("go", "ANTFLY_ISSUER_GO"),
                ("openssl", "ANTFLY_PQ_OPENSSL"),
            ),
            **STORAGE_TOOLS,
            LAKE_KMS_FOCUS: (("openssl", "ANTFLY_PQ_OPENSSL"),),
            EMBEDDED_KMS_FOCUS: (("openssl", "ANTFLY_PQ_OPENSSL"),),
        }[focus]
    elif proxy is not None:
        raise ValueError("unexpected proxy for this focus")
    env = local_environment(tools, required)
    if focus == CLUSTER_RELAY_FOCUS:
        env["ANTFLY_E2E_CLUSTER_RELAY"] = "1"
    if focus == SIGNED_NATIVE_FOCUS:
        env["ANTFLY_PQ_OPENSSL_LIBRARY"] = str(tools["libcrypto"])
    if client_binary is not None:
        env["ANTFLY_TLS_CLIENT_BIN"] = str(tools["antfly_client"])
    if focus in PROXY_ENV:
        env[PROXY_ENV[focus]] = str(tools["proxy"])
    if matrix is MANAGED_CHECKPOINTS or focus in (
        LAKE_KMS_FOCUS,
        CHILD_PROOF_FOCUS,
        ROTATION_FOCUS,
        RECLAIM_FOCUS,
        DATA_ACCOUNT_FOCUS,
        REPLICA_FOCUS,
        COMPACTED_CATALOG_FOCUS,
        migration.FOCUS,
        migration.TAKEOVER_FOCUS,
        STATEMENT_FOCUS,
        PAGE_FOCUS,
        SECONDARY_FOCUS,
        RESTORE_FOCUS,
        SESSION_FOCUS,
        CONTINUITY_FOCUS,
        NATIVE_FOCUS,
        SIGNED_NATIVE_FOCUS,
        PEER_FOCUS,
        PEER_DISK_FOCUS,
        OWNER_FOCUS,
        QUEPAXA_DERIVED_FOCUS,
        REMOTE_DOCUMENT_FOCUS,
        VOTER_GRANT_FOCUS,
        TENANT_STORAGE_FOCUS,
        TENANT_CHAIN_FOCUS,
        TENANT_FLEET_FOCUS,
        TENANT_VOLUME_FOCUS,
    ):
        env["ANTFLY_E2E_QUEPAXA"] = "1"
    if focus == PAGE_FOCUS:
        env["ANTFLY_QUALIFY_STATEMENT_PAGES"] = "1"
    if focus in EMBEDDED_FOCUSES:
        _embedded_environment(env, tools["embedded"])
    if focus == MANAGED_SQL_FOCUS:
        env.update(
            ANTFLY_MANAGED_WIDE_JOIN="1",
            ANTFLY_MANAGED_RANGE_LOAD_ROWS=str(MANAGED_SQL_ROWS),
        )
    if focus in VOLUME_FOCUSES:
        env["ANTFLY_QUALIFY_ENCRYPTED_VOLUMES"] = "1"
    builds = {name: fingerprint(path) for name, path in tools.items()}
    if live_writer:
        previous = builds["released_embedded"][1]
        if previous != released_sha256:
            raise ValueError(
                "released embedded writer does not match the pinned SHA-256"
            )
        if previous == builds["embedded"][1]:
            raise ValueError("candidate and released embedded libraries must differ")
        env["ANTFLY_EMBEDDED_V0312_LIBRARY"] = str(tools["released_embedded"])
    elif focus in RELEASE_FOCUSES:
        check_released_writer(tools["released"], builds, released_sha256, env=env)
        prefix = (
            "ANTFLY_PRE_ENCRYPTION_LITE"
            if focus == LITE_UPGRADE_FOCUS
            else "ANTFLY_RELEASED_RAFT"
        )
        env[f"{prefix}_BIN"] = str(tools["released"])
        env[f"{prefix}_SHA256"] = released_sha256
    directory = E2E
    inputs = None
    if focus in EMBEDDED_SUITES:
        directory = EMBEDDED
    if focus in EMBEDDED_STORAGE_FOCUSES:
        inputs = embedded_storage_inputs(focus)
    kms_inputs = embedded_kms_inputs() if matrix is SDK_RECOVERY else None
    started = datetime.now(UTC)
    if selection is None:
        cases, timings = run_suite(directory, matrix, env)
        scope = f"local-loopback/{focus}"
    else:
        cases, timings = run_suite(directory, matrix, env, selection=selection)
        scope = f"local-loopback/selected-cases/{focus}"
    if client_binary is not None:
        scope += "/separate-client"
    if inputs is not None and embedded_storage_inputs(focus) != inputs:
        raise ValueError("embedded storage inputs changed during qualification")
    if kms_inputs is not None:
        timings = {**timings, "embedded_kms": _embedded_kms_receipt(kms_inputs)}
    if focus in _LOCAL_STORAGE_TESTS:
        from . import local_cluster

        receipts = timings.get("local_storage_recovery")
        if not isinstance(receipts, dict) or receipts.keys() != selected_cases(
            matrix, selection
        ):
            raise ValueError("incomplete local storage recovery evidence")
        local_cluster.verify_set(
            {LOCAL_STORAGE_CASES[name]: row for name, row in receipts.items()},
            builds["antfly"][1],
        )
    report = report_run(scope, tools, builds, started, cases, timings)
    if inputs is not None:
        fixture, sources, driver = inputs
        report["sha256"]["python_sdk_source"] = _source_digest(sources)
        capacity = focus == EMBEDDED_CAPACITY_FOCUS
        driver_key = "maintenance_driver" if capacity else "upgrade_driver"
        report["sha256"][driver_key] = _source_digest(driver)
        evidence = {
            "binding": "python-source-tree",
            "expected_cases": sorted(selected_cases(matrix, selection)),
        }
        if capacity:
            report["embedded_capacity"] = evidence
        elif live_writer:
            report["embedded_writer"] = {"release": RELEASED_CLI_VERSION, **evidence}
        else:
            report["sha256"]["plaintext_fixture"] = fixture[1]
            report["embedded_upgrade"] = {"fixture": EMBEDDED_FIXTURE, **evidence}
    if selection is not None:
        report["selection"] = {
            "focus": focus,
            "focus_case_count": len(expected_cases(matrix)),
            "requested": sorted(selection),
        }
    if focus in VOLUME_FOCUSES:
        report["volume_recovery"] = {
            **volume_environment(),
            "verified_cases": len(cases),
        }
        if focus in (
            migration.FOCUS,
            migration.TAKEOVER_FOCUS,
            STANDBY_FOCUS,
            STANDBY_UPGRADE_FOCUS,
            PEER_DISK_FOCUS,
            DATA_ACCOUNT_FOCUS,
        ):
            report["volume_recovery"]["verified_remounts"] = len(cases)
        elif focus == LITE_UPGRADE_FOCUS and LITE_EXPORT_CASE in cases:
            # Both cold reads belong to the handoff. The old-writer refusal
            # case only uses a mounted workspace and cannot count as either.
            report["volume_recovery"]["verified_remounts"] = len(
                report["released_lite_remounts"]
            )
        elif remounts := len(
            (ARCHIVE_REMOUNT_CASES | CHECKPOINT_REMOUNT_CASES).intersection(cases)
        ):
            # Replica recovery also includes mounted-only cases. Count only
            # the selected cases that supplied a destination remount receipt.
            report["volume_recovery"]["verified_remounts"] = remounts
        elif focus == TENANT_VOLUME_FOCUS:
            report["volume_recovery"].update(tenant_remounts(cases, report))
    return report


def qualify(
    binary,
    released,
    proxy,
    released_sha256,
    *,
    openssl_library=None,
    embedded_library=None,
):
    tools = {
        "antfly": binary.resolve(),
        "released": released.resolve(),
        "proxy": proxy.resolve(),
        "libcrypto": manifest_library(openssl_library),
    }
    if tools["antfly"].samefile(tools["released"]):
        raise ValueError("released plaintext writer must differ from candidate")
    env = local_environment(
        tools,
        (
            *TLS_TOOLS,
            ("go", "ANTFLY_ISSUER_GO"),
            ("psql", "ANTFLY_PSQL"),
            *(tool for provider in STORAGE_TOOLS.values() for tool in provider),
        ),
    )
    env["ANTFLY_E2E_QUEPAXA"] = "1"
    for setting in PROXY_ENV.values():
        env[setting] = str(tools["proxy"])
    env["ANTFLY_PQ_OPENSSL_LIBRARY"] = str(tools["libcrypto"])
    embedded_matrix = ARCHIVE
    if embedded_library is not None:
        tools["embedded"] = embedded_library.resolve(strict=True)
        embedded_matrix = SDK_RECOVERY
    builds = {name: fingerprint(path) for name, path in tools.items()}
    check_released_writer(tools["released"], builds, released_sha256, env=env)
    env.update(
        ANTFLY_RELEASED_LAKE_BIN=str(tools["released"]),
        ANTFLY_RELEASED_LAKE_SHA256=released_sha256,
    )
    # The server's lake KMS cases also import kms_fixture.py. Pin it
    # before either suite starts so a combined receipt covers one generation.
    kms_inputs = embedded_kms_inputs() if embedded_matrix is SDK_RECOVERY else None
    started = datetime.now(UTC)
    # These projects have different conftest modules and must run separately.
    cases, timings = run_suite(E2E, SERVER, env)
    embedded_env = env.copy()
    if embedded_library is not None:
        _embedded_environment(embedded_env, tools["embedded"])
    embedded_cases, _ = run_suite(EMBEDDED, embedded_matrix, embedded_env)
    if kms_inputs is not None:
        timings = {**timings, "embedded_kms": _embedded_kms_receipt(kms_inputs)}
    return report_run(
        "local-loopback", tools, builds, started, cases + embedded_cases, timings
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        type=Path,
        help="Path to antfly or managed-raft-recovery-tests for managed-snapshot-tls. Omit for released-embedded-writer and embedded-capacity.",
    )
    parser.add_argument(
        "--focus", choices=sorted(FOCUSED), help="Run a scoped local check only"
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--case",
        action="append",
        help="Repeat to run exact case IDs within --focus and produce a partial report",
    )
    selection.add_argument(
        "--list-cases",
        action="store_true",
        help="List the case IDs for --focus without starting any services",
    )
    parser.add_argument(
        "--client-binary",
        type=Path,
        help="Use a separately fingerprinted Antfly SQL client for go-sdk-ingress only",
    )
    parser.add_argument("--proxy", type=Path)
    parser.add_argument(
        "--released",
        type=Path,
        help=f"Plaintext writer (library for released-embedded-writer, otherwise CLI) from Antfly v{RELEASED_CLI_VERSION} release",
    )
    parser.add_argument(
        "--released-sha256",
        help="Trusted digest of the extracted plaintext writer",
    )
    parser.add_argument(
        "--openssl-library",
        type=Path,
        help="OpenSSL 3.5+ libcrypto matching ANTFLY_PQ_OPENSSL, required for full and signed-native-primary runs",
    )
    parser.add_argument(
        "--embedded-library",
        type=Path,
        help="Native Python SDK library for full KMS recovery, embedded-kms, embedded-capacity, encrypted-retirement-quorum, released-embedded-upgrade or released-embedded-writer",
    )
    args = parser.parse_args()
    if (args.case or args.list_cases) and not args.focus:
        parser.error("--case and --list-cases require --focus")
    if args.list_cases:
        print(json.dumps(sorted(expected_cases(FOCUSED[args.focus])), indent=2))
        return
    if args.client_binary is not None and args.focus != GO_TLS_FOCUS:
        parser.error("--client-binary requires --focus go-sdk-ingress")
    if args.binary is None and args.focus not in EMBEDDED_LIBRARY_ONLY:
        name = (
            "managed-raft-recovery-tests" if args.focus == SNAPSHOT_FOCUS else "antfly"
        )
        args.binary = OUT / "bin" / name
    try:
        if args.focus:
            if any(
                (
                    args.proxy and args.focus not in PROXY_ENV,
                    args.openssl_library and args.focus != SIGNED_NATIVE_FOCUS,
                    args.embedded_library and args.focus not in EMBEDDED_FOCUSES,
                )
            ):
                parser.error("focused checks cannot qualify full-suite inputs")
            writer = {"proxy": args.proxy} if args.focus in PROXY_ENV else {}
            if args.focus in RELEASE_FOCUSES or args.focus == EMBEDDED_WRITER_FOCUS:
                if not args.released or not args.released_sha256:
                    parser.error("upgrade requires --released and --released-sha256")
                writer = {
                    "released": args.released,
                    "released_sha256": args.released_sha256,
                }
            elif args.released is not None or args.released_sha256 is not None:
                parser.error("unexpected released writer for this focus")
            if args.focus in EMBEDDED_FOCUSES:
                writer["embedded_library"] = args.embedded_library
            if args.focus == SIGNED_NATIVE_FOCUS:
                writer["openssl_library"] = args.openssl_library
            if args.client_binary is not None:
                writer["client_binary"] = args.client_binary
            if args.case is not None:
                writer["selection"] = args.case
            report = qualify_focused(args.binary, args.focus, **writer)
        else:
            if not args.released or not args.released_sha256:
                parser.error(
                    "full qualification requires --released and --released-sha256"
                )
            report = qualify(
                args.binary,
                args.released,
                args.proxy or OUT / "s3-tls-proxy",
                args.released_sha256,
                openssl_library=args.openssl_library,
                embedded_library=args.embedded_library,
            )
    except (OSError, ValueError, ET.ParseError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"Local qualification failed: {exc}\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
