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

//! Ordered catalog commands and reads for a dedicated metadata group.
const std = @import("std");
const storage = @import("storage/mod.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const replicated = @import("../common/replicated_write.zig");
const sm = @import("../raft/state_machine/mod.zig");
const adapter = @import("../raft/state_machine/quepaxa_apply.zig");

pub const application_id = std.mem.readInt(u64, "AFMCATL1", .big);
const activation_request = 0;

pub const ReadCut = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    index: u64,
    prefix: [32]u8,
};

pub const CommittedReceipt = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    index: u64,
    request_id: u128,
    value: u256,
    prefix: [32]u8,
};

/// Called with the peer's mutex held, as is applyVerifiedBatch below.
pub fn verifiedAppliedIndex(log: anytype, store: *storage.ApplyStore, group: u64) !u64 {
    if (group != log.config.group) return error.WrongApplicationCheckpoint;
    const checkpoint = (try store.latestCheckpoint(group)) orelse return error.MissingMetadataCheckpoint;
    const prefix = checkpoint.quepaxa_prefix orelse return error.WrongApplicationHistory;
    if (!std.mem.eql(u8, &prefix, &(try log.prefixHash(checkpoint.commit_index)))) return error.WrongApplicationHistory;
    return checkpoint.commit_index;
}

pub fn applyVerifiedBatch(log: anytype, store: *storage.ApplyStore, batch: sm.ApplyBatch) !void {
    const prior = try log.prefixHash(batch.commit_index - 1);
    const next = try log.prefixHash(batch.commit_index);
    try store.applyQuePaxaEntry(batch.group_id, batch.commit_index, batch.entries_bytes, prior, next);
}

pub fn Group(comptime Peer: type) type {
    return struct {
        const Self = @This();
        peer: *Peer,
        store: *storage.ApplyStore,
        max_entries: usize = 128,
        max_rounds: usize = 128,

        /// Enrollment claims an empty projection. Recovery verifies the
        /// checkpoint already on disk against the local committed history.
        pub fn open(peer: *Peer, store: *storage.ApplyStore, mode: enum { enroll, recover }) !Self {
            try peer.mutex.lock(peer.io);
            defer peer.mutex.unlock(peer.io);
            const cfg = peer.log.config;
            if (cfg.application != application_id) return error.WrongCatalogApplication;
            const identity = cfg.incarnation orelse return error.MissingMetadataIncarnation;
            if (!incarnation.isValid(identity)) return error.InvalidConfiguration;
            if (mode == .enroll) try store.enrollQuePaxaGroup(cfg.group);
            var self: Self = .{ .peer = peer, .store = store };
            if (try self.appliedIndex(cfg.group) > 0) try store.requireMetadataIncarnation(cfg.group, identity);
            return self;
        }

        pub fn activate(self: *Self) !void {
            const cfg = self.peer.log.config;
            const command = try storage.encodeTransitionCommand(self.peer.alloc, .{ .initialize_metadata_incarnation = cfg.incarnation.? });
            defer self.peer.alloc.free(command);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            // A fresh quorum first learns any prior activation, including
            // a choice whose original proposer failed before reporting it.
            const cut = try self.peer.readBarrier(self, entropy.interface(), self.max_entries, self.max_rounds);
            if (cut == 0) {
                const index = try self.peer.submitAfter(0, activation_request, command, entropy.interface(), self.max_rounds);
                if (index != 1) return error.WrongApplicationHistory;
                try self.peer.applyThrough(index, self, self.max_entries);
            }
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
        }

        pub fn readBarrier(self: *Self) !u64 {
            const cfg = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = try self.peer.readBarrier(self, entropy.interface(), self.max_entries, self.max_rounds);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return index;
        }

        pub fn readCut(self: *Self) !ReadCut {
            const cfg = self.peer.log.config;
            const index = try self.readBarrier();
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = index,
                .prefix = try self.peer.log.prefixHash(index),
            };
        }

        /// Commit the exact command after the catalog service's admission
        /// checks. The receipt also covers commands that apply as no-ops.
        pub fn propose(self: *Self, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeAt(null, request_id, command);
        }

        /// Bind admission to the observed catalog cut. If another command
        /// advances the log, callers must observe and authorize work again.
        pub fn proposeAfter(self: *Self, cut: ReadCut, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            const cfg = self.peer.log.config;
            if (cut.group != cfg.group or cut.index == 0 or
                !std.mem.eql(u8, &cut.incarnation, &cfg.incarnation.?)) return error.WrongCatalogCut;
            {
                try self.peer.mutex.lock(self.peer.io);
                defer self.peer.mutex.unlock(self.peer.io);
                if (cut.index > self.peer.log.committed) return error.PrefixChanged;
                if (!std.mem.eql(u8, &cut.prefix, &(try self.peer.log.prefixHash(cut.index)))) return error.WrongCatalogCut;
            }
            return self.proposeAt(cut.index, request_id, command);
        }

        fn proposeAt(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            if (request_id == activation_request or command == .initialize_metadata_incarnation) return error.ReservedCatalogActivation;
            const cfg = self.peer.log.config;
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            try storage.validateTransitionCommandDataGroupIds(command);
            const encoded = try storage.encodeTransitionCommand(self.peer.alloc, command);
            defer self.peer.alloc.free(encoded);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const index = if (prefix) |cut|
                try self.peer.submitAfter(cut, request_id, encoded, random, self.max_rounds)
            else
                try self.peer.submit(request_id, encoded, random, self.max_rounds);
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = index,
                .request_id = request_id,
                .value = @TypeOf(self.peer.log.*).digest(request_id, encoded),
                .prefix = try self.peer.log.prefixHash(index),
            };
        }

        /// A peer with a lagging WAL can learn the committed receipt from a
        /// quorum. An already retained receipt needs only local durable apply.
        pub fn waitForApplied(self: *Self, receipt: CommittedReceipt) !replicated.AppliedCommand {
            const cfg = self.peer.log.config;
            if (receipt.group != cfg.group or receipt.index == 0 or receipt.request_id == activation_request or
                !std.mem.eql(u8, &receipt.incarnation, &cfg.incarnation.?)) return error.WrongCatalogReceipt;
            if (!try self.hasReceipt(receipt)) {
                _ = try self.readBarrier();
                if (!try self.hasReceipt(receipt)) return error.CatalogReceiptUnavailable;
            }
            try self.peer.applyThrough(receipt.index, self, self.max_entries);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return .{ .applied_index = receipt.index };
        }

        fn hasReceipt(self: *Self, receipt: CommittedReceipt) !bool {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const log = self.peer.log;
            if (receipt.index > log.committed) return false;
            const index = log.receipt(receipt.request_id, receipt.value) catch |err| switch (err) {
                error.RequestConflict => return error.WrongCatalogReceipt,
                else => return err,
            };
            if (index != receipt.index or !std.mem.eql(u8, &receipt.prefix, &(try log.prefixHash(receipt.index)))) return error.WrongCatalogReceipt;
            return true;
        }

        pub fn appliedIndex(self: *Self, group: u64) !u64 {
            return verifiedAppliedIndex(self.peer.log, self.store, group);
        }

        pub fn applyEntry(self: *Self, entry: anytype) !void {
            const command = adapter.committedEntry(entry);
            if (command.index == 1) {
                if (entry.content.request != activation_request) return error.InvalidCatalogActivation;
                const activation = try storage.encodeTransitionCommand(self.peer.alloc, .{ .initialize_metadata_incarnation = self.peer.log.config.incarnation.? });
                defer self.peer.alloc.free(activation);
                if (!std.mem.eql(u8, command.data, activation)) return error.InvalidCatalogActivation;
            }
            const bytes = try sm.encodeCommittedEntries(self.peer.alloc, &.{command});
            defer self.peer.alloc.free(bytes);
            try applyVerifiedBatch(self.peer.log, self.store, .{ .group_id = entry.slot.group, .commit_index = command.index, .entries_bytes = bytes });
        }
    };
}
