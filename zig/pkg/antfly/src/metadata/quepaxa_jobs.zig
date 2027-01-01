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
const catalog = @import("quepaxa_catalog.zig");
const application = @import("../replication/application.zig");
const apply = @import("../quepaxa/apply.zig");
const metadata_snapshot = @import("quepaxa_snapshot.zig");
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

fn decodeSourceGrant(entry: anytype, cfg: anytype) !SourceGrant {
    if (entry.slot.index != 1 or entry.disposition != .execute) return error.InvalidAgentPlacement;
    const grant = try decodeBoundSource(entry.content.bytes());
    try checkDestination(cfg, grant);
    return grant;
}

pub fn decodeBoundSource(command: []const u8) !SourceGrant {
    if (!std.mem.startsWith(u8, command, source_magic)) return error.InvalidAgentPlacement;
    return SourceGrant.decode(command[source_magic.len..]);
}

fn checkDestination(cfg: anytype, grant: SourceGrant) !void {
    if (cfg.application != bound_application_id) return error.WrongJobApplication;
    if (grant.agent_group != cfg.group or !std.meta.eql(grant.agent_incarnation, cfg.incarnation orelse return error.InvalidConfiguration)) return error.AgentPlacementMismatch;
}

/// The host holds the replica root lock and has no registered peer yet.
/// A backup supplies application rows only after the retained WAL proves the
/// source grant and the exact committed job cut. An existing cursor never goes
/// backward, including on retries after the recovered voter accepts writes.
pub fn restoreProjection(a: A, io: std.Io, log: anytype, store: *storage.ApplyStore, path: []const u8, key: [32]u8, catalog_target: ?@import("agent_backup.zig").CatalogRecoveryTarget) !void {
    const first = try log.next(a, 0) orelse return error.MissingAgentSource;
    defer first.content.deinit(a);
    const grant = try decodeSourceGrant(first, log.config);
    const backup = @import("agent_backup.zig");
    var image = try backup.Package.openFile(a, io, path, grant, key, backup.max_package_bytes);
    defer image.deinit();
    const group = grant.agent_group;
    const cut = image.package.jobs;
    if (!std.meta.eql(cut.prefix, try log.prefixHash(cut.index))) return error.WrongApplicationHistory;

    const installed = if (try store.latestCheckpoint(group)) |cursor| installed: {
        const hash = cursor.quepaxa_prefix orelse return error.WrongApplicationHistory;
        if (!std.meta.eql(hash, try log.prefixHash(cursor.commit_index))) return error.WrongApplicationHistory;
        if (cursor.commit_index >= cut.index) break :installed true;
        if (cursor.commit_index != 0) return error.ExistingApplicationSnapshot;
        break :installed false;
    } else false;
    if (catalog_target) |target| try target.restore(a, io, image.package);
    if (installed) return;
    try store.enrollQuePaxaGroup(group);
    try store.installQuePaxaSnapshot(a, group, cut.index, cut.payload, null, cut.prefix);
}

const owner_key = "quepaxa/job-owner-v1";

pub const Owner = @import("quepaxa_owner.zig").Owner;

// Public worker discovery and row reads have the same availability
// contract. Keep protocol-specific failures on the operator/claim path.
fn publicJobError(err: anyerror) anyerror {
    return switch (err) {
        error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => error.ReadUnavailable,
        error.ConfigurationSealed => error.TopologyChanged,
        else => err,
    };
}

// The metadata checkpoint and each row mutation share the existing state
// machine transaction. An ownership transfer uses the same log as job CAS.
pub fn Group(comptime Peer: type) type {
    return struct {
        const Self = @This();
        peer: *Peer,
        store: *storage.ApplyStore,
        mutex: std.Io.Mutex = .init,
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
            var self: Self = .{ .peer = peer, .store = store };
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
            if (verifiedHistory(self.peer.log.config.application)) return catalog.verifiedAppliedIndex(self.peer.log, self.store, group);
            const cp = try self.store.latestCheckpoint(group) orelse return 0;
            if (cp.quepaxa_prefix != null) return error.WrongApplicationHistory;
            return cp.commit_index;
        }

        pub fn applyEntry(self: *Self, entry: anytype) !void {
            const app = self.peer.log.config.application;
            const a = self.peer.alloc;
            const grant = if (app == bound_application_id and entry.slot.index == 1)
                try decodeSourceGrant(entry, self.peer.log.config)
            else
                null;
            // Project the destination incarnation from the first grant. The
            // checkpoint still binds the original grant via the log's prefix.
            const initialize = if (grant) |value|
                try storage.encodeTransitionCommand(a, .{ .initialize_metadata_incarnation = value.agent_incarnation })
            else
                null;
            defer if (initialize) |bytes| a.free(bytes);
            const command = if (initialize) |bytes| bytes else apply.commandBytes(entry);
            const encoded = try application.encodeSingleCommand(a, entry.slot.configuration, entry.slot.index, command);
            defer a.free(encoded);
            const batch: application.ApplyBatch = .{ .group_id = entry.slot.group, .commit_index = entry.slot.index, .entries_bytes = encoded };
            if (verifiedHistory(app)) {
                try catalog.applyVerifiedBatch(self.peer.log, self.store, batch);
            } else {
                try self.store.snapshotBuilder().applyBatch(batch);
            }
            if (grant) |value| self.source_grant = value;
        }

        pub fn exportSnapshot(self: *Self, a: A) ![]u8 {
            if (!verifiedHistory(self.peer.log.config.application)) return error.WrongJobApplication;
            return metadata_snapshot.exportSnapshot(self, a);
        }

        pub fn installSnapshot(self: *Self, bytes: []const u8) !void {
            if (!verifiedHistory(self.peer.log.config.application)) return error.WrongJobApplication;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);
            try metadata_snapshot.installSnapshot(self, bytes);
        }

        fn readPrefix(self: *Self) !u64 {
            const source: std.Random.IoSource = .{ .io = self.peer.io };
            return self.peer.readBarrier(self, source.interface(), self.max_entries, self.max_rounds);
        }

        fn readOwner(self: *Self, prefix: u64) !?Owner {
            const cfg = self.peer.log.config;
            const bytes = try self.store.getJobState(self.peer.alloc, cfg.group, owner_key) orelse return null;
            defer self.peer.alloc.free(bytes);
            return try Owner.decode(bytes, prefix, cfg);
        }

        fn currentGeneration(self: *Self, holder: Owner) bool {
            return holder.isCurrent(self.peer.log.config);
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
            // Claim generations, source grants and CAS results are recovered
            // from the verified job projection at a fresh quorum cut. The
            // caller never reuses this invocation nonce as a request key.
            const index = self.peer.submitSlotBoundAfter(prefix, random.int(u64), bytes, random, self.max_rounds) catch |err| switch (err) {
                error.PrefixChanged => return false,
                else => return err,
            };
            try self.peer.applyThrough(index, self, self.max_entries);
            return true;
        }

        fn recoverSourceLocked(self: *Self) !void {
            const first = try self.peer.log.next(self.peer.alloc, 0) orelse return error.MissingAgentSource;
            defer first.content.deinit(self.peer.alloc);
            const grant = try decodeSourceGrant(first, self.peer.log.config);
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
            try checkDestination(self.peer.log.config, grant);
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
            try checkDestination(self.peer.log.config, grant);
            const actual = try self.appliedSource() orelse blk: {
                try self.mutex.lock(self.peer.io);
                defer self.mutex.unlock(self.peer.io);
                _ = try self.readPrefix();
                break :blk try self.appliedSource() orelse return error.MissingAgentSource;
            };
            if (!std.meta.eql(actual, grant)) return error.AgentPlacementMismatch;
        }

        pub fn pinBackup(self: *Self, grant: SourceGrant) !@import("agent_backup.zig").JobPin {
            const backup = @import("agent_backup.zig");
            try checkDestination(self.peer.log.config, grant);
            const Capture = struct {
                group: *Self,
                expected: SourceGrant,
                pin: ?backup.JobPin = null,

                pub fn open(c: *@This(), index: u64) !void {
                    const actual = c.group.source_grant orelse return error.MissingAgentSource;
                    if (!std.meta.eql(actual, c.expected)) return error.AgentPlacementMismatch;
                    const history = try c.group.peer.log.pinVoterRewrite(null);
                    if (history.cut.index != index) return error.WrongApplicationHistory;
                    const projection = try metadata_snapshot.pinSnapshotLocked(c.group, index);
                    errdefer projection.deinit();
                    c.pin = .{ .projection = projection, .history = try backup.HistoryPin.init(c.group.peer.alloc, history) };
                }
            };
            var capture = Capture{ .group = self, .expected = grant };
            errdefer if (capture.pin) |pin| pin.deinit();
            const random: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try self.peer.readSnapshot(self, random.interface(), self.max_entries, self.max_rounds, &capture);
            return capture.pin orelse error.MissingMetadataSnapshot;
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
            return self.tokenFor(try self.requireLocal(self.readPrefix() catch |err| return publicJobError(err)));
        }

        pub fn workAuthority(self: *Self) jobs.GroupWorkAuthority {
            return .{ .ptr = self, .methods = jobs.GroupWorkAuthority.adapt(.{ .acquire = acquire, .publish = publish }) };
        }

        fn publish(raw: *anyopaque, token: jobs.WorkToken, key: []const u8, expected: ?[]const u8, value: []const u8) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!jobs.isAgentStateKey(key)) return error.InvalidDocumentCheckpoint;
            return self.compareExchange(key, expected, value, token.generation, token) catch |err| return publicJobError(err);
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
            _ = self.peer.readSnapshot(self, source.interface(), self.max_entries, self.max_rounds, &capture) catch |err| return publicJobError(err);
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

        const Exchange = union(enum) {
            not_owner,
            over_limit,
            unchanged: bool,
            write: storage.TransitionCommand,
        };

        fn planExchange(self: *Self, prefix: u64, key: []const u8, expected: ?[]const u8, value: []const u8, generation: u64, token: ?jobs.WorkToken) !Exchange {
            const holder = self.requireLocal(prefix) catch |err| switch (err) {
                error.NotLeader => return .not_owner,
                else => return err,
            };
            if (holder.generation != generation) return .not_owner;
            if (token) |grant| if (!std.meta.eql(try self.tokenFor(holder), grant)) return .not_owner;
            const a = self.peer.alloc;
            const group = self.peer.log.config.group;
            const deletion = jobs.isDeletion(key, value);
            const current = try self.store.getJobState(a, group, key);
            defer if (current) |bytes| a.free(bytes);
            if (current) |bytes| {
                if (!deletion and std.mem.eql(u8, bytes, value)) return .{ .unchanged = true };
                const hash = expected orelse return .{ .unchanged = false };
                if (!std.mem.eql(u8, hash, &jobs.digest(bytes))) return .{ .unchanged = false };
            } else {
                if (deletion) return .{ .unchanged = expected != null };
                if (expected != null) return .{ .unchanged = false };
                var scratch = std.heap.ArenaAllocator.init(a);
                defer scratch.deinit();
                const state = try jobs.ownerState(scratch.allocator(), value);
                if (jobs.active(state) and try self.store.getJobOwnerCount(a, group, state.owner) >= jobs.max_active_per_owner) return .over_limit;
            }
            return .{ .write = if (deletion)
                .{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = expected.? } }
            else
                .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = expected orelse "", .value = value } } };
        }

        fn finishExchange(self: *Self, prefix: u64, command: storage.TransitionCommand, key: []const u8, value: []const u8) !?bool {
            if (!try self.append(prefix, command)) return null;
            const a = self.peer.alloc;
            const deletion = command == .remove_job_state_if_matches;
            const result = try self.store.getJobState(a, self.peer.log.config.group, key) orelse return deletion;
            defer a.free(result);
            return !deletion and std.mem.eql(u8, result, value);
        }

        fn compareExchange(self: *Self, key: []const u8, expected: ?[]const u8, value: []const u8, generation: u64, token: ?jobs.WorkToken) !bool {
            if (!std.mem.startsWith(u8, key, "documents/")) return error.InvalidDocumentCheckpoint;
            try self.mutex.lock(self.peer.io);
            defer self.mutex.unlock(self.peer.io);

            if (token) |grant| {
                const local: ?struct { prefix: u64, command: storage.TransitionCommand } = local: {
                    try self.peer.mutex.lock(self.peer.io);
                    defer self.peer.mutex.unlock(self.peer.io);
                    if (self.peer.log.sealed != null) break :local null;
                    const prefix = try self.appliedIndex(self.peer.log.config.group);
                    if (prefix == 0 or prefix != self.peer.log.committed) break :local null;
                    const plan = try self.planExchange(prefix, key, expected, value, generation, grant);
                    // Validate local observations at commit by occupying the
                    // exact next slot. A no-op or rejection needs a fresh read.
                    if (plan == .write) break :local .{ .prefix = prefix, .command = plan.write };
                    break :local null;
                };
                if (local) |candidate| {
                    if (try self.finishExchange(candidate.prefix, candidate.command, key, value)) |result| return result;
                }
            }

            for (0..self.max_attempts) |_| {
                const prefix = try self.readPrefix();
                switch (try self.planExchange(prefix, key, expected, value, generation, token)) {
                    .not_owner => return error.NotLeader,
                    .over_limit => return error.TooManyActiveJobs,
                    .unchanged => |result| return result,
                    .write => |command| {
                        if (try self.finishExchange(prefix, command, key, value)) |result| return result;
                    },
                }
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
        pub const Genesis = @import("../quepaxa/genesis.zig").Genesis(Log);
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
            return .{ .persistence = group.persistence(), .work_methods = group.workAuthority().methods, .worker_node = jobs.FencedAgentGroup.workerLookup(assignedWorker) };
        }

        fn assignedWorker(raw: *anyopaque) !?u64 {
            const group: *Group(Peer) = @ptrCast(@alignCast(raw));
            const owner = (group.owner() catch |err| return publicJobError(err)) orelse return null;
            return owner.node;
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
