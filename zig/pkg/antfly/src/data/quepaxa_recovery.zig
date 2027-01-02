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

//! Run Antfly's replicated transaction recovery policy on an applied shard.
//! A pass may block on a participant, so it holds no consensus mutex during
//! dispatch. Every coordinator mutation must still win the next authorized slot.
const std = @import("std");
const writes = @import("antfly_source_root").antfly_sources.table_writes;
const recovery = @import("../storage/server_transaction_recovery.zig");
const types = @import("antfly_local_sources").storage_db_types;
const txn = @import("../api/distributed_txn.zig");
const batch = @import("raft_batch.zig");

pub const Host = struct {
    ownership: writes.PromotionLeadershipSource,
    participants: *txn.HostedParticipantWorker,
};

pub const Page = struct {
    now_ns: u64,
    after: ?types.TxnId = null,
    limit: usize = 128,
    max_entries: usize = 128,
    max_rounds: usize = 128,
};

pub fn recoveryRequestId(group: u64, bytes: []const u8) u128 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-quepaxa-transaction-recovery-v1");
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, group, .big);
    hash.update(&encoded);
    hash.update(bytes);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return std.mem.readInt(u128, digest[0..16], .big);
}

pub fn runPage(alloc: std.mem.Allocator, peer: anytype, sink: anytype, source: *writes.ProvisionedTableWriteSource, table: []const u8, host: Host, random: std.Random, page: Page) !recovery.RunSummary {
    const Session = struct {
        replica: @TypeOf(peer),
        application: @TypeOf(sink),
        host: Host,
        table: []const u8,
        random: std.Random,
        page: Page,
        prefix: @TypeOf(peer.*).AppliedPrefix = undefined,

        fn owns(ptr: *anyopaque, group: u64) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return group == self.replica.log.config.group and self.host.ownership.isLocalLeader(group);
        }
        pub fn open(self: *@This(), prefix: u64) !void {
            self.prefix = try self.replica.appliedPrefixLocked(prefix);
        }
        fn local(ptr: *anyopaque, a: std.mem.Allocator, group: u64, name: []const u8, req: types.BatchRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group != self.replica.log.config.group or !std.mem.eql(u8, name, self.table)) return error.UnknownGroup;
            return send(ptr, a, group, name, req);
        }
        fn send(ptr: *anyopaque, a: std.mem.Allocator, group: u64, name: []const u8, req: types.BatchRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const coordinator = self.replica.log.config.group;
            if (!owns(self, coordinator)) return error.NotLeader;
            const mutation = req.transaction orelse return error.InvalidBatchRequest;
            if (req.sync_level != .write) return error.InvalidBatchRequest;
            switch (mutation) {
                .resolve => |decision| if (decision.status == .pending) return error.InvalidBatchRequest,
                .acknowledge, .acknowledge_many, .cleanup => if (group != coordinator) return error.UnknownGroup,
                else => return error.InvalidBatchRequest,
            }
            if (group == coordinator and !std.mem.eql(u8, name, self.table)) return error.UnknownGroup;
            if (group != coordinator) {
                const resolve = mutation.resolve;
                return self.host.participants.deliverRecoveryDecision(a, group, name, .{
                    .txn_id = resolve.txn_id,
                    .status = resolve.status,
                    .commit_version = resolve.commit_version,
                    .external_decision_owner = resolve.external_decision_owner,
                    .statement_time = resolve.statement_time,
                    .restore_staging_scope = req.restore_staging_scope,
                    .restore_staging_plan_id = req.restore_staging_plan_id,
                    .sync_level = .write,
                });
            }
            const bytes = try batch.encode(a, name, req);
            defer a.free(bytes);
            const id = recoveryRequestId(group, bytes);
            self.prefix = try self.replica.submitAtPrefix(self.prefix, id, bytes, self.random, self.page.max_rounds, self.application, self.page.max_entries);
        }
    };
    var session = Session{ .replica = peer, .application = sink, .host = host, .table = table, .random = random, .page = page };
    const group = peer.log.config.group;
    // Scheduling may consult another service. Invoke it outside the peer
    // mutex and recheck through the worker before each side effect.
    if (!Session.owns(&session, group)) return error.NotLeader;
    _ = try peer.readSnapshot(sink, random, page.max_entries, page.max_rounds, &session);
    var writer = (try source.leaseCachedGroupWriter(alloc, group, table)) orelse return error.WriterUnavailable;
    defer writer.deinit(alloc);
    return source.recoverReplicatedTransactionPage(alloc, writer.db, group, .{ .ptr = &session, .vtable = &.{ .batch_group = Session.send, .batch_group_local = Session.local } }, .{ .ptr = &session, .vtable = &.{ .is_local_leader = Session.owns } }, page.now_ns, page.after, page.limit);
}
