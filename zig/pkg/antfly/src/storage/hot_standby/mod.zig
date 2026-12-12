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

//! Storage and operational adapters for hot standby.
const protocol = @import("../../replication/hot_standby/mod.zig");

pub const replication_record = @import("antfly_local_sources").storage_db_replication_record;
pub const metadata_effects = @import("metadata_effects.zig");
pub const metadata_effect_chunks = @import("metadata_effect_chunks.zig");
pub const metadata_effect_probe = @import("metadata_effect_probe.zig");
pub const replay_floor = protocol.replay_floor;
pub const restore_owner_contract = @import("restore_owner_contract.zig");
pub const restore_owner_registry = @import("restore_owner_registry.zig");
pub const restore_terminal_ledger = @import("restore_terminal_ledger.zig");
pub const replication_log = @import("replication_log.zig");
pub const slot_store = @import("slot_store.zig");
pub const standby = protocol.standby;
pub const primary = protocol.primary;
pub const session = protocol.session;
pub const sync_wait = protocol.sync_wait;
pub const db_commit = @import("db_commit.zig");
pub const backup_manifest = @import("backup_manifest.zig");
pub const seed_artifact = @import("seed_artifact.zig");
pub const seed_namespace_control = @import("seed_namespace_control.zig");
pub const seed_prefix_cleanup = @import("seed_prefix_cleanup.zig");
pub const seed_activation = @import("seed_activation.zig");
pub const seed_topology = @import("seed_topology.zig");
pub const seed_materialization = @import("seed_materialization.zig");
pub const seed_capture = @import("seed_capture.zig");
pub const lifecycle_receipt_ledger = @import("lifecycle_receipt_ledger.zig");
pub const local_generation_gc = @import("local_generation_gc.zig");
pub const mutation_barrier = @import("antfly_runtime_abi").mutation_barrier;
pub const mutation_inventory = @import("mutation_inventory.zig");
pub const bootstrap = @import("bootstrap.zig");
pub const status = @import("status.zig");
pub const replication_api = protocol.replication_api;
pub const fencing = protocol.fencing;
pub const rejoin = protocol.rejoin;
pub const commit_gate = protocol.commit_gate;
pub const read_gate = protocol.read_gate;
pub const write_gate = protocol.write_gate;
pub const public_gate_state = @import("public_gate_state.zig");
pub const kubernetes_lease_watchdog = @import("kubernetes_lease_watchdog.zig");
pub const owner_job_gate = @import("owner_job_gate.zig");
pub const admin = @import("admin.zig");
pub const admin_exec = @import("admin_exec.zig");
pub const operator = @import("operator.zig");
pub const chaos = @import("chaos.zig");
pub const vopr = @import("vopr.zig");
pub const metrics = @import("metrics.zig");
pub const validation = @import("validation.zig");
pub const admin_cli = @import("admin_cli.zig");
pub const compat = @import("compat.zig");
pub const effects = @import("effects.zig");
pub const http_admin = @import("http_admin.zig");
pub const http_internal = @import("http_internal.zig");
pub const http_operation = @import("http_operation.zig");
pub const http_replication_client = @import("http_replication_client.zig");
pub const http_client = @import("http_client.zig");
pub const layout = @import("layout.zig");

test {
    _ = metadata_effect_probe;
    _ = @import("lifecycle_receipt_inventory_test.zig");
    _ = @import("seed_prefix_cleanup_test.zig");
    _ = replication_record;
    _ = replication_log;
    _ = slot_store;
    _ = standby;
    _ = primary;
    _ = session;
    _ = backup_manifest;
    _ = seed_artifact;
    _ = seed_namespace_control;
    _ = seed_prefix_cleanup;
    _ = seed_activation;
    _ = seed_topology;
    _ = seed_materialization;
    _ = seed_capture;
    _ = lifecycle_receipt_ledger;
    _ = local_generation_gc;
    _ = mutation_barrier;
    _ = mutation_inventory;
    _ = bootstrap;
    _ = status;
    _ = replication_api;
    _ = fencing;
    _ = rejoin;
    _ = commit_gate;
    _ = read_gate;
    _ = write_gate;
    _ = public_gate_state;
    _ = kubernetes_lease_watchdog;
    _ = owner_job_gate;
    _ = admin;
    _ = admin_exec;
    _ = operator;
    _ = chaos;
    _ = vopr;
    _ = metrics;
    _ = validation;
    _ = admin_cli;
    _ = compat;
    _ = effects;
    _ = http_admin;
    _ = http_internal;
    _ = http_operation;
    _ = http_replication_client;
    _ = http_client;
    _ = layout;
}
