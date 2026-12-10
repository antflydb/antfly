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

//! Optional observation hook for a raft host's replica lifecycle: catalog
//! restore at host start, the phased reconcile (Reconciler.prepare and the
//! PreparedReconcile stages), and direct ensure/remove.
//!
//! A simulator installs a `LifecycleTrace` in `HostDeps.lifecycle_trace` to
//! record these steps for trace validation against
//! zig/specs/tla/raft/AntflyManagedHostLifecycle.tla. With no hook installed
//! every emit site is a single null check. Emitting only reads host and plan
//! state; it never changes reconciliation, the catalog, or the runtime.

const std = @import("std");
const catalog = @import("storage/catalog.zig");

/// A replica identity as the model sees it.
pub const Replica = struct {
    group: u64,
    replica: u64,
    node: u64,
    fk_generation: u64 = 0,
    restore: bool = false,

    pub fn of(record: catalog.ReplicaRecord) Replica {
        return .{
            .group = record.group_id,
            .replica = record.replica_id,
            .node = record.local_node_id,
            .fk_generation = record.initial_fk_root_generation,
            .restore = record.backup_restore_bootstrap != null,
        };
    }
};

pub const max_entries = 64;

pub const Event = union(enum) {
    /// Host init finished restoring from the catalog.
    host_start: struct {
        catalog: []const Replica,
        restored: []const u64,
        skipped: []const u64,
        live: []const u64,
    },
    /// Reconciler.prepare: the desired snapshot, the catalog it read, the
    /// live groups, and the plan it built.
    plan: struct {
        intents: []const Replica,
        catalog: []const Replica,
        live: []const u64,
        ensures: []const u64,
        bootstrap: []const u64,
        upserts: []const u64,
        removals: []const u64,
    },
    /// prepareDurable finished per-entry preparation.
    prepared: struct { failed: []const u64 },
    classified: struct { failed: []const u64, policy_blocked: []const u64 },
    aborted: void,
    admitted: struct { upserts: []const u64 },
    published: struct { failed: []const u64, live: []const u64 },
    retire_prepared: struct { removals: []const u64, suppressed: bool },
    finished: struct {
        removals: []const u64,
        catalog_committed: bool,
        suppressed: bool,
        live: []const u64,
    },
    /// A plan-level failure (prepare, admit, retire) ended the plan early.
    plan_failed: struct { stage: []const u8 },
    /// Host.ensureReplica: catalog admission and live install in one call.
    ensure_direct: struct { replica: Replica, live: []const u64 },
    /// Host.removeReplica: catalog removal, then live teardown.
    remove_direct: struct { group: u64, live: []const u64 },
};

pub const LifecycleTrace = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        emit: *const fn (ptr: *anyopaque, event: *const Event) void,
    };

    pub fn emit(self: LifecycleTrace, event: Event) void {
        self.vtable.emit(self.ptr, &event);
    }
};

pub const GroupBuf = struct {
    items: [max_entries]u64 = undefined,
    len: usize = 0,

    pub fn add(self: *GroupBuf, group_id: u64) void {
        if (self.len == self.items.len) return;
        self.items[self.len] = group_id;
        self.len += 1;
    }

    pub fn slice(self: *const GroupBuf) []const u64 {
        return self.items[0..self.len];
    }
};

pub const ReplicaBuf = struct {
    items: [max_entries]Replica = undefined,
    len: usize = 0,

    pub fn add(self: *ReplicaBuf, record: catalog.ReplicaRecord) void {
        if (self.len == self.items.len) return;
        self.items[self.len] = Replica.of(record);
        self.len += 1;
    }

    pub fn slice(self: *const ReplicaBuf) []const Replica {
        return self.items[0..self.len];
    }
};

/// Live groups of `host` (a *raft.host.Host), ascending.
pub fn liveGroups(host: anytype, buf: *GroupBuf) []const u64 {
    buf.len = 0;
    for (host.runtime_host.scheduler.group_ids.items) |group_id| buf.add(group_id);
    std.mem.sort(u64, buf.items[0..buf.len], {}, std.sort.asc(u64));
    return buf.slice();
}

/// Emits `plan` from Reconciler.prepare's locals.
pub fn emitPlan(
    trace: LifecycleTrace,
    host: anytype,
    intents: anytype,
    catalog_records: []const catalog.ReplicaRecord,
    ensures: anytype,
    upserts: []const catalog.ReplicaRecord,
    removals: []const u64,
) void {
    var intent_buf = ReplicaBuf{};
    for (intents) |intent| intent_buf.add(intent.record);
    var catalog_buf = ReplicaBuf{};
    for (catalog_records) |record| catalog_buf.add(record);
    var live_buf = GroupBuf{};
    var ensure_buf = GroupBuf{};
    var bootstrap_buf = GroupBuf{};
    for (ensures) |entry| {
        const group_id = intents[entry.intent_index].record.group_id;
        ensure_buf.add(group_id);
        if (entry.prepare_bootstrap) bootstrap_buf.add(group_id);
    }
    var upsert_buf = GroupBuf{};
    for (upserts) |record| upsert_buf.add(record.group_id);
    trace.emit(.{ .plan = .{
        .intents = intent_buf.slice(),
        .catalog = catalog_buf.slice(),
        .live = liveGroups(host, &live_buf),
        .ensures = ensure_buf.slice(),
        .bootstrap = bootstrap_buf.slice(),
        .upserts = upsert_buf.slice(),
        .removals = removals,
    } });
}

/// Groups of the plan's ensures whose preparation or classification failed.
pub fn failedEnsures(prepared: anytype, buf: *GroupBuf) []const u64 {
    buf.len = 0;
    for (prepared.ensures) |entry| {
        if (entry.prepare_error != null) buf.add(prepared.intents[entry.intent_index].record.group_id);
    }
    return buf.slice();
}

pub fn emitClassified(trace: LifecycleTrace, prepared: anytype) void {
    var failed = GroupBuf{};
    var blocked = GroupBuf{};
    for (prepared.ensures) |entry| {
        if (entry.restart_policy_blocked) blocked.add(prepared.intents[entry.intent_index].record.group_id);
    }
    trace.emit(.{ .classified = .{
        .failed = failedEnsures(prepared, &failed),
        .policy_blocked = blocked.slice(),
    } });
}

pub fn emitAdmitted(trace: LifecycleTrace, prepared: anytype) void {
    var upserts = GroupBuf{};
    for (prepared.catalog_upserts[0..prepared.catalog_upsert_count]) |record| upserts.add(record.group_id);
    trace.emit(.{ .admitted = .{ .upserts = upserts.slice() } });
}

pub fn emitPublished(trace: LifecycleTrace, prepared: anytype) void {
    var failed = GroupBuf{};
    var live = GroupBuf{};
    trace.emit(.{ .published = .{
        .failed = failedEnsures(prepared, &failed),
        .live = liveGroups(prepared.owner.host, &live),
    } });
}

pub fn emitFinished(trace: LifecycleTrace, prepared: anytype) void {
    var live = GroupBuf{};
    trace.emit(.{ .finished = .{
        .removals = prepared.removals,
        .catalog_committed = prepared.catalog_commit_complete,
        .suppressed = prepared.retirement_suppressed,
        .live = liveGroups(prepared.owner.host, &live),
    } });
}
