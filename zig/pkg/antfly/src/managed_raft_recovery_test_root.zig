// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

test "managed replacement control entry points link with the full storage owner" {
    const std = @import("std");
    std.mem.doNotOptimizeAway(&@import("raft/host.zig").Host.proposeManagedMembership);
    std.mem.doNotOptimizeAway(&@import("data/storage/managed_checkpoint_conversion.zig").capture);
    std.mem.doNotOptimizeAway(&@import("data/runtime.zig").DataServer.beginManagedLearnerTransfer);
}

test {
    _ = @import("data/storage/managed_checkpoint_donor.zig");
    _ = @import("data/managed_checkpoint_owner.zig");
    _ = @import("cmd/managed_checkpoint.zig");
    _ = @import("metadata/online_merge.zig");
    _ = @import("metadata/storage/apply_store.zig");
    _ = @import("system_catalog/prepared_transactions.zig");
    _ = @import("metadata/replication_initialization_attestation.zig");
    _ = @import("api/logical_replication_publisher_attestation.zig");
    _ = @import("data/fk_retirement_worker.zig");
    _ = @import("metadata/fk_initial_retirement_ack.zig");
    _ = @import("metadata/fk_initial_retirement_auth.zig");
    _ = @import("metadata/native_restore_acceptance.zig");
    _ = @import("data/private_provisioning.zig");
    _ = @import("metadata/sql/relation_lifecycle/initial_child.zig");
    _ = @import("metadata/sql/relation_lifecycle/hidden_lifetimes.zig");
    _ = @import("api/relational_fk_generation_publication.zig");
    _ = @import("api/kernel_owner_source.zig");
    _ = @import("api/status_source.zig");
    _ = @import("system_catalog/operation_policy.zig");
    _ = @import("system_catalog/server_call.zig");
    _ = @import("antfly_local_sources").storage_db_relational_initial_child_publication;
    _ = @import("metadata/sql/relation_lifecycle/target_images.zig");
    _ = @import("metadata/sql/relation_lifecycle/restore_terminal.zig");
    _ = @import("metadata/sql/relation_lifecycle/unpublished_retirement.zig");
    _ = @import("metadata/service.zig");
    _ = @import("metadata/managed_table_birth.zig");
    _ = @import("metadata/managed_table_file.zig");
    _ = @import("metadata/managed_replica_cohort.zig");
    _ = @import("api/sql/catalog/managed_create.zig");
    _ = @import("api/http_server.zig");
    _ = @import("api/fk_generation_publication_coordinator.zig");
    _ = @import("api/relational_activation_worker.zig");
    _ = @import("api/sql/session/prepared_coordinator.zig");
    _ = @import("api/httpx_handler.zig");
    _ = @import("api/sql/triggers/commit.zig");
    _ = @import("api/managed_point_client.zig");
    _ = @import("api/managed_range_operations.zig");
    _ = @import("storage/metadata_raft_apply_client.zig").consumer_tests;
    _ = @import("raft/host.zig");
    _ = @import("data/managed_replica.zig");
    _ = @import("api/context_host.zig");
    _ = @import("metadata/quepaxa_snapshot.zig");
    _ = @import("quepaxa/handoff_client.zig");
    _ = @import("quepaxa/application_snapshot.zig");
    _ = @import("raft/storage/catalog.zig");
    _ = @import("data/managed_learner.zig");
    _ = @import("data/managed_learner_transfer.zig");
    _ = @import("data/managed_membership_admission.zig");
    _ = @import("data/storage/managed_checkpoint_conversion.zig");
    _ = @import("data/storage/managed_checkpoint_transfer.zig");
    _ = @import("data/managed_row_log.zig");
    _ = @import("data/runtime.zig");
    _ = @import("metadata/quepaxa_catalog.zig");
    _ = @import("metadata/quepaxa_catalog_host.zig");
    _ = @import("metadata/http_server.zig");
    _ = @import("raft/transport/managed_cohort.zig");
    _ = @import("raft/transport/managed_snapshot_peer.zig");
    _ = @import("raft/transport/managed_checkpoint_activation.zig");
    _ = @import("storage/retained_receipt.zig");
    _ = @import("raft/transport/managed_checkpoint_proof.zig");
    _ = @import("metadata/detached_proof.zig");
    _ = @import("raft/transport/managed_checkpoint_signer.zig");
    _ = @import("raft/transport/managed_checkpoint_read_capability.zig");
    _ = @import("metadata/managed_checkpoint_policy.zig");
    _ = @import("metadata/managed_checkpoint_rollout.zig");
    _ = @import("metadata/managed_checkpoint_successor.zig");
    _ = @import("metadata/managed_checkpoint_change.zig");
    _ = @import("metadata/managed_membership_intent.zig");
    _ = @import("metadata/http_client.zig");
    _ = @import("raft/vopr_harness.zig");
    _ = @import("raft/storage/wal_replica_state.zig");
    _ = @import("raft/storage/managed_rollback_fixture.zig");
    _ = @import("raft/storage/ordinary_snapshot_upgrade_test.zig");
    _ = @import("raft/storage/retained_dependency.zig");
    _ = @import("raft/storage/retained_cohort_evidence.zig");
    _ = @import("raft/storage/retained_physical_generation.zig");
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
