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

// SPDX-License-Identifier: Apache-2.0

//! Fixed-membership QuePaxa authority for Antfly's replicated job store.
//! One instance owns application of a group's metadata projection on this node.
//! Inbound recorder RPCs can make progress throughout a local job operation.
const std = @import("std");
const jobs = @import("job_state.zig");
const storage = @import("storage/mod.zig");
const sm = @import("../raft/state_machine/mod.zig");
const A = std.mem.Allocator;

/// Version one requires document/agent CAS, due indexes and conditional
/// deletion on every voting member of this dedicated metadata group.
pub const application_id = std.mem.readInt(u64, "AFMJOBS1", .big);
pub const fenced_application_id = std.mem.readInt(u64, "AFMJOBS2", .big);
pub const history_application_id = std.mem.readInt(u64, "AFMJOBS3", .big);
pub const bound_application_id = std.mem.readInt(u64, "AFMJOBS4", .big);
pub const SourceGrant = @import("agent_placement_record.zig").Grant;
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const source_magic = "AFMJSRC1";

fn verifiedHistory(app: u64) bool {
    return app == history_application_id or app == bound_application_id;
}

const owner_key = "quepaxa/job-owner-v1";

// The native snapshot is followed by its authenticated cut. Appending this
// fixed footer lets the exporter reuse the materialized snapshot allocation.
const Snapshot = struct {
    const magic = "AFMJSNP1";
    const footer_size = 88;
    index: u64,
    prefix: [32]u8,
    payload: []const u8,

    fn tag(key: [32]u8, cut: []const u8, payload: []const u8) [32]u8 {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&key);
        mac.update("Antfly QuePaxa metadata snapshot v1");
        mac.update(cut);
        mac.update(payload);
        return mac.finalResult();
    }

    fn sealOwned(a: A, payload: []u8, group: u64, index: u64, prefix: [32]u8, key: [32]u8) ![]u8 {
        errdefer a.free(payload);
        const out = try a.realloc(payload, try std.math.add(usize, payload.len, footer_size));
        const footer = out[payload.len..];
        footer[0..8].* = magic.*;
        std.mem.writeInt(u64, footer[8..16], group, .big);
        std.mem.writeInt(u64, footer[16..24], index, .big);
        footer[24..56].* = prefix;
        footer[56..88].* = tag(key, footer[0..56], out[0..payload.len]);
        return out;
    }

    fn open(bytes: []const u8, group: u64, key: [32]u8) !Snapshot {
        if (bytes.len <= footer_size) return error.InvalidMetadataSnapshot;
        const payload = bytes[0 .. bytes.len - footer_size];
        const cut = bytes[payload.len..];
        if (!std.mem.eql(u8, cut[0..8], magic) or std.mem.readInt(u64, cut[8..16], .big) != group) return error.InvalidMetadataSnapshot;
        if (!std.crypto.timing_safe.eql([32]u8, tag(key, cut[0..56], payload), cut[56..88].*)) return error.InvalidMetadataSnapshot;
        const index = std.mem.readInt(u64, cut[16..24], .big);
        if (index == 0) return error.InvalidMetadataSnapshot;
        return .{ .index = index, .prefix = cut[24..56].*, .payload = payload };
    }
};

pub const Owner = struct {
    node: u64,
    generation: u64,
    previous: u64,

    fn encode(self: Owner) [24]u8 {
        var bytes: [24]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.node, .big);
        std.mem.writeInt(u64, bytes[8..16], self.generation, .big);
        std.mem.writeInt(u64, bytes[16..24], self.previous, .big);
        return bytes;
    }
};

// The metadata checkpoint and each row mutation share the existing state
// machine transaction. An ownership transfer uses the same log as job CAS.
pub fn Group(comptime Peer: type) type {
    return struct {
        const Self = @This();
        peer: *Peer,
        store: *storage.ApplyStore,
        mutex: std.Io.Mutex = .init,
        machine: sm.MetadataStateMachine,
        // Populated only from the first committed slot of a verified prefix.
        // Access is serialized with peer.mutex, including application and reopen.
        source_grant: ?SourceGrant = null,
        max_rounds: usize = 128,
        max_entries: usize = 128,
        max_attempts: usize = 16,

        /// Explicitly enroll an empty detached projection (e.g. a snapshot
        /// receiver), or attach an already enrolled projection.
        pub fn init(peer: *Peer, store: *storage.ApplyStore) !Self {
            if (peer.log.config.incarnation != null) return error.ReplicaEnrollmentRequired;
            return openProjection(peer, store, true);
        }

        fn openProjection(peer: *Peer, store: *storage.ApplyStore, enroll: bool) !Self {
            const app = peer.log.config.application;
            if (app != application_id and app != fenced_application_id and !verifiedHistory(app)) return error.WrongJobApplication;
            if (app == bound_application_id and peer.log.config.incarnation == null) return error.InvalidConfiguration;
            var self: Self = .{ .peer = peer, .store = store, .machine = .{ .alloc = peer.alloc, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() } };
            try peer.mutex.lock(peer.io);
            defer peer.mutex.unlock(peer.io);
            if (verifiedHistory(app) and enroll) try store.enrollQuePaxaGroup(peer.log.config.group);
            const applied = try self.appliedIndex(peer.log.config.group);
            if (applied > 0 and app == bound_application_id) try self.recoverSourceLocked();
            return self;
        }

        // The peer holds its replica mutex while it checks the cursor and
        // delivers the next entry. The log and its prefix anchors are stable.
        pub fn appliedIndex(self: *Self, group: u64) !u64 {
            if (group != self.peer.log.config.group) return error.WrongApplicationCheckpoint;
            const history = verifiedHistory(self.peer.log.config.application);
            const cp = try self.store.latestCheckpoint(group) orelse return if (history) error.MissingMetadataCheckpoint else 0;
            if (history) {
                const prefix = cp.quepaxa_prefix orelse return error.WrongApplicationHistory;
                const expected = try self.peer.log.prefixHash(cp.commit_index);
                if (!std.meta.eql(prefix, expected)) return error.WrongApplicationHistory;
            } else if (cp.quepaxa_prefix != null) return error.WrongApplicationHistory;
            return cp.commit_index;
        }

        pub fn applyEntry(self: *Self, entry: anytype) !void {
            var machine = self.machine;
            if (verifiedHistory(self.peer.log.config.application)) {
                machine.snapshot_builder = .{ .ptr = self, .vtable = &.{ .apply_batch = applyVerifiedBatch, .build_snapshot = buildSnapshot } };
            }
            const adapter = @import("../raft/state_machine/quepaxa_apply.zig");
            if (self.peer.log.config.application == bound_application_id and entry.slot.index == 1) {
                const grant = try self.decodeSourceEntry(entry);
                // The first decision establishes the destination incarnation
                // in the existing metadata state machine. Its checkpoint
                // hashes the full, source-bound command in the replica log.
                const initialize = try storage.encodeTransitionCommand(self.peer.alloc, .{ .initialize_metadata_incarnation = grant.agent_incarnation });
                defer self.peer.alloc.free(initialize);
                var command = adapter.committedEntry(entry);
                command.data = initialize;
                try machine.stateMachine().applyReady(entry.slot.group, null, &.{command}, &.{});
                self.source_grant = grant;
                return;
            }
            try adapter.deliver(machine.stateMachine(), entry);
        }

        fn applyVerifiedBatch(raw: *anyopaque, batch: sm.ApplyBatch) !void {
            const self: *Self = @ptrCast(@alignCast(raw));
            const log = self.peer.log;
            const prior = try log.prefixHash(batch.commit_index - 1);
            const next = try log.prefixHash(batch.commit_index);
            try self.store.applyQuePaxaEntry(batch.group_id, batch.commit_index, batch.entries_bytes, prior, next);
        }

        fn buildSnapshot(raw: *anyopaque, a: A, group: u64) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(raw));
            return self.store.snapshotBuilder().buildSnapshot(a, group);
        }

        /// Capture a durable, possibly lagging cut. The storage transaction
        /// pins the exact applied rows before we release the consensus lock.
        pub fn exportSnapshot(self: *Self, a: A) ![]u8 {
            const cfg = self.peer.log.config;
            if (!verifiedHistory(cfg.application)) return error.WrongJobApplication;
            const cut = blk: {
                try self.peer.mutex.lock(self.peer.io);
                defer self.peer.mutex.unlock(self.peer.io);
                const index = try self.appliedIndex(cfg.group);
                if (index == 0) return error.MissingMetadataSnapshot;
                const prefix = try self.peer.log.prefixHash(index);
                const source = try self.store.snapshotBuilder().prepareSnapshot(cfg.group, index) orelse return error.MissingMetadataSnapshot;
                break :blk .{ .index = index, .prefix = prefix, .source = source };
            };
            defer cut.source.deinit();
            const result = try cut.source.materialize(a);
            const payload = switch (result) {
                .bytes => |bytes| bytes,
                .artifact => |artifact| blk: {
                    defer artifact.deinit();
                    break :blk try artifact.readAll(a);
                },
            };
            return Snapshot.sealOwned(a, payload, cfg.group, cut.index, cut.prefix, cfg.peerKey(self.peer.config.key));
        }

        /// Restore application state against an independently recovered local
        /// log. Normal quorum barriers still run before subsequent work.
        pub fn installSnapshot(self: *Self, bytes: []const u8) !void {
            const cfg = self.peer.log.config;
            if (!verifiedHistory(cfg.application)) return error.WrongJobApplication;
            const snapshot = try Snapshot.open(bytes, cfg.group, cfg.peerKey(self.peer.config.key));
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            const prior = blk: {
                try self.peer.mutex.lock(self.peer.io);
                defer self.peer.mutex.unlock(self.peer.io);
                if (!std.meta.eql(snapshot.prefix, try self.peer.log.prefixHash(snapshot.index))) return error.WrongApplicationHistory;
                const applied = try self.appliedIndex(cfg.group);
                break :blk if (applied == 0) null else try self.peer.log.prefixHash(applied);
            };
            try self.store.installQuePaxaSnapshot(self.peer.alloc, cfg.group, snapshot.index, snapshot.payload, prior, snapshot.prefix);
        }

        fn readPrefix(self: *Self) !u64 {
            const source: std.Random.IoSource = .{ .io = self.peer.io };
            return self.peer.readBarrier(self, source.interface(), self.max_entries, self.max_rounds);
        }

        fn readOwner(self: *Self, prefix: u64) !?Owner {
            const cfg = self.peer.log.config;
            const bytes = try self.store.getJobState(self.peer.alloc, cfg.group, owner_key) orelse return null;
            defer self.peer.alloc.free(bytes);
            if (bytes.len != 24) return error.InvalidJobOwner;
            const holder: Owner = .{
                .node = std.mem.readInt(u64, bytes[0..8], .big),
                .generation = std.mem.readInt(u64, bytes[8..16], .big),
                .previous = std.mem.readInt(u64, bytes[16..24], .big),
            };
            if (holder.generation <= holder.previous or holder.generation > prefix or (self.currentGeneration(holder) and std.mem.indexOfScalar(u64, &cfg.members, holder.node) == null)) return error.InvalidJobOwner;
            return holder;
        }

        fn currentGeneration(self: *Self, holder: Owner) bool {
            const parent = self.peer.log.config.parent orelse return true;
            return holder.generation > parent.index;
        }

        pub fn owner(self: *Self) !?Owner {
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            const holder = try self.readOwner(try self.readPrefix()) orelse return null;
            return if (self.currentGeneration(holder)) holder else null;
        }

        fn append(self: *Self, prefix: u64, command: storage.TransitionCommand) !bool {
            const bytes = try storage.encodeTransitionCommand(self.peer.alloc, command);
            defer self.peer.alloc.free(bytes);
            return self.appendBytes(prefix, bytes);
        }

        fn appendBytes(self: *Self, prefix: u64, bytes: []const u8) !bool {
            const source: std.Random.IoSource = .{ .io = self.peer.io };
            const random = source.interface();
            const index = self.peer.submitAfter(prefix, random.int(u128), bytes, random, self.max_rounds) catch |err| switch (err) {
                error.PrefixChanged => return false,
                else => return err,
            };
            try self.peer.applyThrough(index, self, self.max_entries);
            return true;
        }

        fn checkDestination(self: *Self, grant: SourceGrant) !void {
            const cfg = self.peer.log.config;
            if (cfg.application != bound_application_id) return error.WrongJobApplication;
            if (grant.agent_group != cfg.group or !std.meta.eql(grant.agent_incarnation, cfg.incarnation orelse return error.InvalidConfiguration)) return error.AgentPlacementMismatch;
        }

        fn decodeSourceEntry(self: *Self, entry: anytype) !SourceGrant {
            const raw = entry.content.bytes();
            if (entry.slot.index != 1 or entry.disposition != .execute or !std.mem.startsWith(u8, raw, source_magic)) return error.InvalidAgentPlacement;
            const grant = try SourceGrant.decode(raw[source_magic.len..]);
            try self.checkDestination(grant);
            return grant;
        }

        fn recoverSourceLocked(self: *Self) !void {
            const first = try self.peer.log.next(self.peer.alloc, 0) orelse return error.MissingAgentSource;
            defer first.content.deinit(self.peer.alloc);
            const grant = try self.decodeSourceEntry(first);
            const id = try self.store.getMetadataIncarnation(grant.agent_group) orelse return error.MissingMetadataIncarnation;
            if (!std.meta.eql(id, grant.agent_incarnation)) return error.ConflictingIncarnation;
            self.source_grant = grant;
        }

        fn appliedSource(self: *Self) !?SourceGrant {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            if (self.source_grant == null and try self.appliedIndex(self.peer.log.config.group) != 0) try self.recoverSourceLocked();
            return self.source_grant;
        }

        /// Provision a fresh destination for exactly one source history. An
        /// interrupted operation can retry the same grant on any voter.
        pub fn provisionSource(self: *Self, grant: SourceGrant) !void {
            try self.checkDestination(grant);
            const bytes = source_magic.* ++ try grant.encode();
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            for (0..self.max_attempts) |_| {
                if (try self.appliedSource()) |winner| {
                    if (!std.meta.eql(winner, grant)) return error.AgentPlacementMismatch;
                    return;
                }
                if (try self.readPrefix() == 0 and !try self.appendBytes(0, &bytes)) continue;
                const winner = try self.appliedSource() orelse return error.MissingAgentSource;
                if (!std.meta.eql(winner, grant)) return error.AgentPlacementMismatch;
                return;
            }
            return error.ProposalBudgetExhausted;
        }

        pub fn verifySource(self: *Self, grant: SourceGrant) !void {
            try self.checkDestination(grant);
            const actual = try self.appliedSource() orelse blk: {
                try self.mutex.lock(self.peer.io);
                defer self.mutex.unlock(self.peer.io);
                _ = try self.readPrefix();
                break :blk try self.appliedSource() orelse return error.MissingAgentSource;
            };
            if (!std.meta.eql(actual, grant)) return error.AgentPlacementMismatch;
        }

        /// Capture a new generation for this member. Retry a lost response
        /// with the same expected generation. A handoff policy decides when
        /// to call this operation; clocks never authorize a mutation.
        pub fn claim(self: *Self, expected: u64) !Owner {
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            const local = self.peer.log.config.node;
            for (0..self.max_attempts) |_| {
                const prefix = try self.readPrefix();
                if (self.peer.log.config.incarnation) |id| {
                    const current = try self.store.getMetadataIncarnation(self.peer.log.config.group) orelse return error.MissingMetadataIncarnation;
                    if (!std.meta.eql(current, id)) return error.ConflictingIncarnation;
                }
                const prior = try self.readOwner(prefix);
                const active = if (prior) |p| if (self.currentGeneration(p)) prior else null else null;
                if (active) |p| if (p.node == local and p.previous == expected) return p;
                if (expected != (if (active) |p| p.generation else 0)) return error.JobOwnerChanged;
                const next: Owner = .{ .node = local, .generation = try std.math.add(u64, prefix, 1), .previous = expected };
                const hash = if (prior) |p| jobs.digest(&p.encode()) else undefined;
                if (try self.append(prefix, .{ .compare_and_set_job_state = .{ .key = owner_key, .expected_hash = if (prior != null) &hash else "", .value = &next.encode() } })) {
                    if (!std.meta.eql(try self.readOwner(next.generation), @as(?Owner, next))) return error.InvalidJobOwner;
                    return next;
                }
            }
            return error.ProposalBudgetExhausted;
        }

        /// The control plane chooses a unique identity for a new history.
        /// All members read it from the same replicated metadata projection.
        pub fn provisionIncarnation(self: *Self, expected: incarnation.MetadataClusterIncarnation) !void {
            if (self.peer.log.config.application == bound_application_id) return error.AgentSourceBindingRequired;
            if (self.peer.log.config.application == application_id or !incarnation.isValid(expected)) return error.InvalidConfiguration;
            if (self.peer.log.config.incarnation) |id| if (!std.meta.eql(expected, id)) return error.ConflictingIncarnation;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            for (0..self.max_attempts) |_| {
                const prefix = try self.readPrefix();
                if (try self.store.getMetadataIncarnation(self.peer.log.config.group)) |current| {
                    if (!std.meta.eql(current, expected)) return error.ConflictingIncarnation;
                    return;
                }
                if (try self.append(prefix, .{ .initialize_metadata_incarnation = expected })) {
                    const projected = try self.store.getMetadataIncarnation(self.peer.log.config.group) orelse return error.MissingMetadataIncarnation;
                    if (!std.meta.eql(projected, expected)) return error.ConflictingIncarnation;
                    return;
                }
            }
            return error.ProposalBudgetExhausted;
        }

        fn tokenFor(self: *Self, holder: Owner) !jobs.WorkToken {
            if (self.peer.log.config.application == application_id) return error.WrongJobApplication;
            const group = self.peer.log.config.group;
            const id = try self.store.getMetadataIncarnation(group) orelse return error.NotLeader;
            if (self.peer.log.config.incarnation) |expected| if (!std.meta.eql(id, expected)) return error.ConflictingIncarnation;
            return .{ .engine = .quepaxa, .group = group, .node = holder.node, .generation = holder.generation, .incarnation = id };
        }

        fn acquire(raw: *anyopaque) !jobs.WorkToken {
            const self: *Self = @ptrCast(@alignCast(raw));
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            return self.tokenFor(try self.requireLocal(try self.readPrefix()));
        }

        pub fn workAuthority(self: *Self) jobs.GroupWorkAuthority {
            return .{ .ptr = self, .methods = jobs.GroupWorkAuthority.adapt(.{ .acquire = acquire, .publish = publish }) };
        }

        fn publish(raw: *anyopaque, token: jobs.WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!jobs.isAgentStateKey(key)) return error.InvalidDocumentCheckpoint;
            return self.compareExchange(key, expected, value, token.generation, token);
        }

        pub fn persistence(self: *Self) jobs.Persistence {
            return jobs.Persistence.fromLocal(self, .{ .get = get, .scan = scan, .cas = cas });
        }

        fn requireLocal(self: *Self, prefix: u64) !Owner {
            const holder = try self.readOwner(prefix) orelse return error.NotLeader;
            if (!self.currentGeneration(holder) or holder.node != self.peer.log.config.node) return error.NotLeader;
            return holder;
        }

        fn get(raw: *anyopaque, a: A, key: []const u8) !?[]u8 {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!std.mem.startsWith(u8, key, "documents/")) return error.InvalidDocumentCheckpoint;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            if (jobs.isAgentStateKey(key)) {
                if (self.peer.log.config.incarnation) |id| return self.getAgentRow(a, key, id);
            }
            _ = try self.requireLocal(try self.readPrefix());
            return self.store.getJobState(a, self.peer.log.config.group, key);
        }

        fn getAgentRow(self: *Self, a: A, key: []const u8, id: incarnation.MetadataClusterIncarnation) !?[]u8 {
            // A status lookup needs a current projection, even on a voter
            // that has never held the worker assignment. Capture the row
            // while the verified application cursor is pinned.
            const Capture = struct {
                group: *Self,
                alloc: A,
                key: []const u8,
                incarnation_id: incarnation.MetadataClusterIncarnation,
                row: ?[]u8 = null,

                pub fn open(c: *@This(), _: u64) !void {
                    const group_id = c.group.peer.log.config.group;
                    const projected = try c.group.store.getMetadataIncarnation(group_id) orelse return error.MissingMetadataIncarnation;
                    if (!std.meta.eql(projected, c.incarnation_id)) return error.ConflictingIncarnation;
                    c.row = try c.group.store.getJobState(c.alloc, group_id, c.key);
                }
            };
            var capture = Capture{ .group = self, .alloc = a, .key = key, .incarnation_id = id };
            const source: std.Random.IoSource = .{ .io = self.peer.io };
            _ = self.peer.readSnapshot(self, source.interface(), self.max_entries, self.max_rounds, &capture) catch |err| switch (err) {
                error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.ReadUnavailable,
                error.ConfigurationSealed => return error.TopologyChanged,
                else => return err,
            };
            return capture.row;
        }

        fn scan(raw: *anyopaque, a: A, after: ?[]const u8) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (after) |key| if (std.mem.startsWith(u8, key, "privacy/")) return error.InvalidDocumentCheckpoint;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            _ = try self.requireLocal(try self.readPrefix());
            return self.store.scanJobState(a, self.peer.log.config.group, after);
        }

        fn cas(raw: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, generation: u64) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (self.peer.log.config.application != application_id and jobs.isAgentStateKey(key)) return error.NotLeader;
            return self.compareExchange(key, expected, value, generation, null);
        }

        fn compareExchange(self: *Self, key: []const u8, expected: ?[]const u8, value: []const u8, generation: u64, token: ?jobs.WorkToken) !bool {
            if (!std.mem.startsWith(u8, key, "documents/")) return error.InvalidDocumentCheckpoint;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            const a = self.peer.alloc;
            const group = self.peer.log.config.group;
            const deletion = jobs.isDeletion(key, value);
            for (0..self.max_attempts) |_| {
                const prefix = try self.readPrefix();
                const holder = try self.requireLocal(prefix);
                if (holder.generation != generation) return error.NotLeader;
                if (token) |grant| if (!std.meta.eql(try self.tokenFor(holder), grant)) return error.NotLeader;
                const current = try self.store.getJobState(a, group, key);
                defer if (current) |v| a.free(v);
                if (current) |v| {
                    if (!deletion and std.mem.eql(u8, v, value)) return true;
                    const hash = expected orelse return false;
                    if (!std.mem.eql(u8, hash, &jobs.digest(v))) return false;
                } else {
                    if (deletion) return expected != null;
                    if (expected != null) return false;
                }
                if (current == null) {
                    var scratch = std.heap.ArenaAllocator.init(a);
                    defer scratch.deinit();
                    const state = try jobs.ownerState(scratch.allocator(), value);
                    if (jobs.active(state) and try self.store.getJobOwnerCount(a, group, state.owner) >= jobs.max_active_per_owner) return error.TooManyActiveJobs;
                }
                const command: storage.TransitionCommand = if (deletion)
                    .{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = expected.? } }
                else
                    .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = expected orelse "", .value = value } };
                if (!try self.append(prefix, command)) continue;
                const result = try self.store.getJobState(a, group, key) orelse return deletion;
                defer a.free(result);
                return !deletion and std.mem.eql(u8, result, value);
            }
            return error.ProposalBudgetExhausted;
        }
    };
}

/// A managed metadata voter. Initialize at its final address before mounting.
/// The caller owns the log, projection, directory lock and worker lifetimes.
pub fn Voter(comptime Peer: type) type {
    return struct {
        const Self = @This();
        const Log = @typeInfo(@FieldType(Peer, "log")).pointer.child;
        pub const Genesis = @import("../raft/storage/quepaxa_genesis.zig").Genesis(Log);
        peer: Peer,
        jobs: Group(Peer),

        pub fn openDirectory(io: std.Io, parent: std.Io.Dir, name: []const u8, cfg: Log.Config, mode: Genesis.Mode) !Genesis {
            const id = cfg.incarnation orelse return error.InvalidConfiguration;
            if (!incarnation.isValid(id) or !verifiedHistory(cfg.application)) return error.InvalidConfiguration;
            return Genesis.open(io, parent, name, cfg, mode);
        }

        pub fn init(self: *Self, a: A, genesis: *const Genesis, log: *Log, store: *storage.ApplyStore, executor: @FieldType(Peer, "transport"), config: Peer.Config) !void {
            const id = genesis.config.incarnation orelse return error.InvalidReplicaEnrollment;
            if (!incarnation.isValid(id) or !verifiedHistory(log.config.application) or !std.meta.eql(log.config, genesis.config)) return error.InvalidReplicaEnrollment;
            if (genesis.pending and log.store.last_lsn != 1) return error.ReplicaAlreadyParticipated;
            self.peer = .{ .io = genesis.io, .alloc = a, .log = log, .transport = executor, .config = config };
            self.jobs = try Group(Peer).openProjection(&self.peer, store, genesis.pending);
            if (try store.getMetadataIncarnation(log.config.group)) |actual| if (!std.meta.eql(actual, id)) return error.ConflictingIncarnation;
        }

        /// Older applications expose a detached job capability. A bound
        /// group requires the source metadata decision before exposing one.
        pub fn agentJobGroup(self: *Self) !jobs.FencedAgentGroup {
            if (self.peer.log.config.application == bound_application_id) return error.AgentSourceBindingRequired;
            return groupCapability(&self.jobs);
        }

        fn groupCapability(group: *Group(Peer)) jobs.FencedAgentGroup {
            return .{ .persistence = group.persistence(), .work_methods = group.workAuthority().methods };
        }

        pub fn metadataHostMount(self: *Self, mode: @import("agent_placement.zig").Mode) @import("agent_placement.zig").Mount {
            return .{ .context = &self.jobs, .identify = identifyHostGroup, .resolve_source = resolveHostSource, .mode = mode };
        }

        fn resolveHostSource(raw: *anyopaque, grant: SourceGrant) !jobs.FencedAgentGroup {
            const group: *Group(Peer) = @ptrCast(@alignCast(raw));
            try group.verifySource(grant);
            return groupCapability(group);
        }

        fn identifyHostGroup(raw: *anyopaque) !@import("agent_placement.zig").Scope {
            const group: *Group(Peer) = @ptrCast(@alignCast(raw));
            const cfg = group.peer.log.config;
            if (cfg.application != bound_application_id) return error.WrongJobApplication;
            return .{ .group = cfg.group, .incarnation = cfg.incarnation orelse return error.InvalidAgentPlacement };
        }

        /// No inbound RPC can reach the peer before its history and serving
        /// marker are durable. Retire the returned registration on shutdown.
        pub fn mount(self: *Self, genesis: *Genesis, router: anytype) !@TypeOf(router.*).Registration {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const index = try self.jobs.appliedIndex(genesis.config.group);
            try genesis.finishAt(self.peer.log, genesis.config.application, index);
            return router.mount(&self.peer);
        }
    };
}
