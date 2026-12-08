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
const jobs = @import("job_state.zig");
const Owner = @import("quepaxa_owner.zig").Owner;
const topology_protocol = @import("topology_protocol.zig");
const placement = @import("initial_placement.zig");

pub const application_id = std.mem.readInt(u64, "AFMCATL1", .big);
/// The catalog application's baseline includes table lifecycle decoding and
/// lake index catalog cleanup, which every table drop must understand.
pub const table_topology_version = topology_protocol.lake_index_catalog_version;
/// Application decoder capability. SQL admission still uses the catalog's
/// independent table topology ceiling.
pub const hidden_placement_decoder_version: u16 = 268;
const activation_request = 0;
const owner_key = "quepaxa/catalog-owner-v1";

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
        table_mutation_lanes: [32]std.Io.Mutex = @splat(.init),
        catalog_mutation_mutex: std.Io.Mutex = .init,
        store_report_lanes: [64]std.Io.Mutex = @splat(.init),
        report_fragment_mutex: std.atomic.Mutex = .unlocked,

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

        pub fn captureReadCut(self: *Self, capture: anytype) !ReadCut {
            const cfg = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = try self.peer.readSnapshot(self, entropy.interface(), self.max_entries, self.max_rounds, capture);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = index,
                .prefix = try self.peer.log.prefixHash(index),
            };
        }

        pub fn reconcileInitialPlacements(self: *Self, previous: ?u64, backend: @import("initial_placement.zig").Backend) !?u64 {
            return @import("quepaxa_initial_placement.zig").run(self, previous, backend);
        }

        pub fn topologyActivation(self: *const Self, version: u16) topology_protocol.Activation {
            const cfg = self.peer.log.config;
            var members = cfg.members;
            std.mem.sort(u64, &members, {}, comptime std.sort.asc(u64));
            return .{
                .version = version,
                .incarnation = cfg.incarnation.?,
                .member_count = members.len,
                .membership_fingerprint = @import("reallocation_request.zig").membershipFingerprint(&members),
            };
        }

        /// One bounded reconciliation round. Multiple voters may compute a
        /// plan, and only a proposal at the observed committed prefix can win.
        pub fn reconcileRelations(self: *Self, prefer_gc: *bool, now_ns: u64) !enum { idle, working } {
            const worker = @import("relation_reconciliation_worker.zig");
            const Capture = struct {
                store: *storage.ApplyStore,
                group: u64,
                activation: ?topology_protocol.Activation = null,
                work: @import("antfly_local_sources").system_catalog_relation_reconciliation.Work = undefined,

                pub fn open(capture: *@This(), _: u64) !void {
                    capture.activation = try capture.store.topologyActivation(capture.group);
                    capture.work = try capture.store.relationReconciliationWork(capture.group);
                }
            };
            const group = self.peer.log.config.group;
            try self.store.expireRelationPublicationProofs(now_ns);
            var capture: Capture = .{ .store = self.store, .group = group };
            const cut = try self.captureReadCut(&capture);
            const current = capture.activation;
            if (current != null and current.?.version > table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
            const required = self.topologyActivation(@max(topology_protocol.constraint_occupancy_version, if (current) |value| value.version else 0));
            const a = self.peer.alloc;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            if (current == null or !current.?.satisfies(required)) {
                const bytes = try std.json.Stringify.valueAlloc(a, required, .{});
                defer a.free(bytes);
                const receipt = try self.proposeAfter(cut, entropy.interface().int(u128) | 1, .{ .activate_topology_protocol = bytes });
                _ = try self.waitForApplied(receipt);
                return .working;
            }
            const command = switch (try worker.plan(self.store, capture.work, group, required, prefer_gc.*, now_ns)) {
                .idle => return .idle,
                .scanning => return .working,
                .command => |command| command,
            };
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            const receipt = try self.proposeAfter(cut, entropy.interface().int(u128) | 1, .{ .apply_relation_reconciliation = bytes });
            _ = try self.waitForApplied(receipt);
            prefer_gc.* = command != .garbage;
            return .working;
        }

        /// Commit the exact command after the catalog service's admission
        /// checks. The receipt also covers commands that apply as no-ops.
        pub fn propose(self: *Self, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeUserAt(null, request_id, command);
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
            return self.proposeUserAt(cut.index, request_id, command);
        }

        const Ownership = struct {
            group: *Self,
            index: u64 = 0,
            holder: ?Owner = null,

            pub fn open(capture: *Ownership, index: u64) !void {
                const self = capture.group;
                const cfg = self.peer.log.config;
                try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                capture.index = index;
                if (try self.store.getJobState(self.peer.alloc, cfg.group, owner_key)) |bytes| {
                    defer self.peer.alloc.free(bytes);
                    capture.holder = try Owner.decode(bytes, index, cfg);
                }
            }

            fn current(self: Ownership) ?Owner {
                const holder = self.holder orelse return null;
                return if (holder.isCurrent(self.group.peer.log.config)) holder else null;
            }
        };

        fn readOwnership(self: *Self) !Ownership {
            var capture: Ownership = .{ .group = self };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try self.peer.readSnapshot(self, entropy.interface(), self.max_entries, self.max_rounds, &capture);
            return capture;
        }

        fn workToken(self: *Self, holder: Owner) jobs.WorkToken {
            const cfg = self.peer.log.config;
            return .{ .engine = .quepaxa, .group = cfg.group, .incarnation = cfg.incarnation.?, .node = holder.node, .generation = holder.generation };
        }

        /// The control plane chooses when this member may take over. A retry
        /// with the same predecessor can recover the original assignment.
        pub fn claimWork(self: *Self, expected_generation: u64) !jobs.WorkToken {
            const observed = try self.readOwnership();
            const local = self.peer.log.config.node;
            const current = observed.current();
            if (current) |holder| if (holder.node == local and holder.previous == expected_generation) return self.workToken(holder);
            if (expected_generation != (if (current) |holder| holder.generation else 0)) return error.CatalogOwnerChanged;
            const next: Owner = .{ .node = local, .generation = try std.math.add(u64, observed.index, 1), .previous = expected_generation };
            const bytes = next.encode();
            const prior_hash = if (observed.holder) |holder| jobs.digest(&holder.encode()) else undefined;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const receipt = try self.proposeAt(observed.index, entropy.interface().int(u128) | 1, .{ .compare_and_set_job_state = .{
                .key = owner_key,
                .expected_hash = if (observed.holder != null) &prior_hash else "",
                .value = &bytes,
            } });
            _ = try self.waitForApplied(receipt);
            const installed = (try self.store.getJobState(self.peer.alloc, self.peer.log.config.group, owner_key)) orelse return error.CatalogOwnerChanged;
            defer self.peer.alloc.free(installed);
            if (!std.mem.eql(u8, installed, &bytes)) return error.CatalogOwnerChanged;
            return self.workToken(next);
        }

        fn requireWork(self: *Self, observed: Ownership) !jobs.WorkToken {
            const holder = observed.current() orelse return error.NotLeader;
            if (holder.node != self.peer.log.config.node) return error.NotLeader;
            return self.workToken(holder);
        }

        pub fn acquireWork(self: *Self) !jobs.WorkToken {
            return self.requireWork(try self.readOwnership());
        }

        /// Recheck the original token at the destination. A newer assignment
        /// can only win by advancing the exact prefix used for this check.
        pub fn publishWork(self: *Self, token: jobs.WorkToken, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            const observed = try self.readOwnership();
            if (!std.meta.eql(token, try self.requireWork(observed))) return error.NotLeader;
            return self.proposeUserAt(observed.index, request_id, command);
        }

        fn proposeUserAt(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            switch (command) {
                .compare_and_set_job_state => |mutation| if (std.mem.eql(u8, mutation.key, owner_key)) return error.ReservedCatalogOwner,
                .remove_job_state_if_matches => |mutation| if (std.mem.eql(u8, mutation.key, owner_key)) return error.ReservedCatalogOwner,
                else => {},
            }
            return self.proposeAt(prefix, request_id, command);
        }

        fn proposeAt(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            if (request_id == activation_request or command == .initialize_metadata_incarnation) return error.ReservedCatalogActivation;
            const cfg = self.peer.log.config;
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            try storage.validateTransitionCommandDataGroupIds(command);
            if (command == .apply_initial_placements) {
                var decoded = try placement.decode(self.peer.alloc, command.apply_initial_placements);
                defer decoded.deinit();
                if (decoded.value.fk_reservation != null) {
                    if (prefix == null) return error.WrongCatalogCut;
                    try self.peer.requireDecoderVersion(hidden_placement_decoder_version);
                }
            }
            const encoded = try storage.encodeTransitionCommand(self.peer.alloc, command);
            defer self.peer.alloc.free(encoded);
            if (command == .apply_table_topology and encoded.len > topology_protocol.max_transition_command_bytes) return error.MetadataTopologyCommandTooLarge;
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

/// Managed voter for a catalog replica. The host holds the directory lock
/// until it has drained the router registration and closed both stores.
pub fn Voter(comptime Peer: type) type {
    return struct {
        const Self = @This();
        const Log = @typeInfo(@FieldType(Peer, "log")).pointer.child;
        pub const Genesis = @import("../raft/storage/quepaxa_genesis.zig").Genesis(Log);

        peer: Peer,
        catalog: Group(Peer),

        pub fn openDirectory(io: std.Io, parent: std.Io.Dir, name: []const u8, cfg: Log.Config, mode: Genesis.Mode) !Genesis {
            const identity = cfg.incarnation orelse return error.MissingMetadataIncarnation;
            if (cfg.application != application_id or !incarnation.isValid(identity)) return error.WrongCatalogApplication;
            return Genesis.open(io, parent, name, cfg, mode);
        }

        /// Initialize at its final address before registering this peer.
        pub fn init(self: *Self, a: std.mem.Allocator, genesis: *const Genesis, log: *Log, store: *storage.ApplyStore, executor: @FieldType(Peer, "transport"), config: Peer.Config) !void {
            if (!std.meta.eql(log.config, genesis.config)) return error.InvalidReplicaEnrollment;
            if (genesis.pending and log.store.last_lsn != 1) return error.ReplicaAlreadyParticipated;
            self.peer = .{ .io = genesis.io, .alloc = a, .log = log, .transport = executor, .config = config };
            self.catalog = try Group(Peer).open(&self.peer, store, if (genesis.pending) .enroll else .recover);
            try store.ensureDerivedCatalogIndexes(log.config.group);
        }

        pub fn mount(self: *Self, genesis: *Genesis, router: anytype) !@TypeOf(router.*).Registration {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const index = try self.catalog.appliedIndex(genesis.config.group);
            try genesis.finishAt(self.peer.log, application_id, index);
            return router.mount(&self.peer);
        }
    };
}
