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

const std = @import("std");
const Manager = @import("antfly_local_sources").usermgr_user_manager.UserManager;
const Record = @import("antfly_local_sources").storage_db_replication_record.RecordView;
const Policy = @import("../replication/hot_standby/durability_policy.zig").SyncPolicy;

pub fn enabled(policy: Policy) bool {
    if (policy.mode != .remote_apply or policy.failure_policy != .block or
        policy.required == 0 or policy.standby_names.len == 0) return false;
    @import("../replication/hot_standby/primary.zig").validateSyncPolicyNames(policy.standby_names) catch return false;
    return policy.selection == .all or policy.required == policy.standby_names.len;
}

// The absence was observed under the manager lock after local withdrawal,
// which follows the synced append. A later WAL frontier includes that append
// even after a restart. No new record or in-memory retry ticket is needed.
pub fn confirmAbsent(server: anytype) Manager.KeyWithdrawalPublisher.Result {
    if (!enabled(server.hot_standby_cfg.primary_sync_policy)) return .unavailable;
    server.acknowledgeHotStandbyExistingCatalog() catch return .uncertain;
    return .applied;
}

pub fn publish(server: anytype, manager: *Manager, event: Manager.KeyWithdrawal) Manager.KeyWithdrawalPublisher.Result {
    if (!enabled(server.hot_standby_cfg.primary_sync_policy)) return .unavailable;
    var buf: [Manager.KeyWithdrawal.max_bytes]u8 = undefined;
    const payload = event.encode(&buf) catch return .unavailable;
    // Order the local credentials and WAL tail together against seed capture.
    // Release the barrier before waiting so a standby can obtain a fresh seed.
    const commit = committed: {
        var lease = server.hot_standby_mutation_barrier.acquireShared();
        defer lease.release();
        const token = server.appendHotStandbyCatalogCreate(payload) catch return .uncertain;
        manager.applyKeyWithdrawal(event) catch {
            server.hot_standby_public_gate_state.publishPrimaryFence(true);
            return .uncertain;
        };
        break :committed token;
    };
    server.acknowledgeHotStandbyCatalogCreate(commit) catch return .uncertain;
    return .applied;
}

pub fn replay(manager: *Manager, record: Record) !void {
    if (record.kind != .metadata_mutation or record.payload_codec != .json or record.table_id != 0 or record.shard_id != 0)
        return error.InvalidKeyWithdrawal;
    try manager.applyKeyWithdrawal(try Manager.KeyWithdrawal.decode(manager.alloc, record.payload));
}
