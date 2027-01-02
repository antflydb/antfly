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

//! Value-level serialization protocol for a DAG constraint domain. The storage
//! owner must durably apply each transition with compare-and-set/ordered apply.
//! This module alone does not install a domain authority or admit public DAGs.
//!
//! Reservations have NO timeout. Recovery resolves the retained transaction's
//! durable decision before releasing its domain. A new leader or a validation
//! deadline cannot discard a reservation whose participant may still commit.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
pub const validation_kernel = @import("dag_validation.zig");
pub const Digest = [32]u8;
pub const TransactionId = [16]u8;

/// Document ordinals survive a split. A DAG producer and the owner of a
/// cycle ledger must also identify which physical group holds that state.
/// Keep the table and range fields, replacing only the inherited shard
/// when the route differs. Existing independent roots retain their keys.
pub const SourceIdentity = struct {
    pub fn override(namespace: [24]u8, group: u64) ?u64 {
        return if (group == std.mem.readInt(u64, namespace[8..16], .big)) null else group;
    }

    pub fn validate(namespace: [24]u8, group: ?u64) !void {
        if (group) |id| {
            if (id == 0 or override(namespace, id) == null) return error.InvalidDagDomain;
        }
    }

    /// Check a durable producer binding against the actual destination,
    /// including when two siblings have identical document namespaces.
    pub fn requireGroup(req: anytype, group: u64) !void {
        if (req.dag_source_fence) |command| {
            if (command.bindings) |bindings| {
                if (bindings.source_group != override(command.namespace, group)) return error.IdentityNamespaceMismatch;
            }
        }
        if (req.artifact_catalog) |catalog| {
            for (catalog.dag_activations orelse &.{}) |activation| {
                if (activation.source_group != override(catalog.namespace, group)) return error.IdentityNamespaceMismatch;
            }
        }
    }

    pub fn key(namespace: [24]u8, group: ?u64) [24]u8 {
        var result = namespace;
        if (group) |id| std.mem.writeInt(u64, result[8..16], id, .big);
        return result;
    }
};

/// A fence applies to one physical table root. The activation coordinator
/// must acquire it on every source root before taking a shared snapshot.
pub const SourceFence = struct {
    pub const key = "\x00\x00__metadata__:dag-source-fence";
    activation: Digest,
    snapshot: Digest,

    pub fn read(txn: anytype) !?SourceFence {
        const raw = txn.get(key) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (raw.len != 96) return error.InvalidDagAuthority;
        var checksum: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(raw[0..64], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, raw[64..96])) return error.InvalidDagAuthority;
        return .{ .activation = raw[0..32].*, .snapshot = raw[32..64].* };
    }

    pub fn acquire(self: SourceFence, txn: anytype) !void {
        if (try read(txn)) |current| {
            if (!std.meta.eql(current, self)) return error.GraphConstraintBusy;
            return;
        }
        var raw: [96]u8 = undefined;
        raw[0..32].* = self.activation;
        raw[32..64].* = self.snapshot;
        std.crypto.hash.sha2.Sha256.hash(raw[0..64], raw[64..96], .{});
        try txn.put(key, &raw);
    }

    pub fn release(self: SourceFence, txn: anytype) !void {
        const current = (try read(txn)) orelse return;
        if (!std.meta.eql(current, self)) return error.GraphConstraintAttemptConflict;
        try txn.delete(key);
    }

    pub fn requireWritable(txn: anytype) !void {
        if (try read(txn) != null) return error.GraphConstraintBusy;
    }

    fn requireSnapshot(txn: anytype, snapshot: Digest) !void {
        const fence = (try read(txn)) orelse return error.GraphConstraintNotReady;
        if (!std.mem.eql(u8, &fence.snapshot, &snapshot)) return error.GraphConstraintRevisionChanged;
    }
};

/// An activation cursor visits each root in order. Its terminal marker
/// sorts after every physical key in that root.
pub const ScanPosition = struct {
    root: u32,
    after: ?[]const u8,

    pub fn decode(bytes: []const u8) !ScanPosition {
        if (bytes.len < 5) return error.InvalidDagMutation;
        const root = std.mem.readInt(u32, bytes[0..4], .big);
        return switch (bytes[4]) {
            0 => if (bytes.len == 5) error.InvalidDagMutation else .{ .root = root, .after = bytes[5..] },
            1 => if (bytes.len != 5) error.InvalidDagMutation else .{ .root = root, .after = null },
            else => error.InvalidDagMutation,
        };
    }

    pub fn requireSuccessor(after: ?[]const u8, next: []const u8) !void {
        const following = try decode(next);
        const root = if (after) |previous| blk: {
            const position = try decode(previous);
            break :blk if (position.after != null) position.root else std.math.add(u32, position.root, 1) catch return error.InvalidDagMutation;
        } else 0;
        if (following.root != root) return error.InvalidDagMutation;
    }
};

test "DAG ordered scan positions require terminal markers before switching roots" {
    const first = "\x00\x00\x00\x00\x00key";
    const first_end = "\x00\x00\x00\x00\x01";
    const second_end = "\x00\x00\x00\x01\x01";
    try ScanPosition.requireSuccessor(null, first);
    try ScanPosition.requireSuccessor(first, first_end);
    try ScanPosition.requireSuccessor(first_end, second_end);
    try std.testing.expectError(error.InvalidDagMutation, ScanPosition.requireSuccessor(null, second_end));
    try std.testing.expectError(error.InvalidDagMutation, ScanPosition.requireSuccessor(first, second_end));
    try std.testing.expectError(error.InvalidDagMutation, ScanPosition.requireSuccessor(first_end, first));
    try std.testing.expectError(error.InvalidDagMutation, ScanPosition.requireSuccessor(first, "\x00\x00\x00\x00\x01junk"));
}

/// Persist the returned progress before advancing again. A failed or ambiguous
/// step can be retried using the previous progress and the same pinned plan.
pub const JobProgress = struct {
    fence: SourceFence,
    catalog_digest: Digest,
    catalog_epoch: u64,
    owner_epoch: u64,
    phase: enum { acquire, scan, publish, release, complete, abandon_cycle, rejected_cycle, abandon_catalog, superseded } = .acquire,
    next_domain: usize = 0,

    pub fn advance(
        self: JobProgress,
        manifest: anytype,
        catalog_digest: Digest,
        catalog_epoch: u64,
        port: anytype,
    ) !JobProgress {
        if (!std.meta.eql(self.fence, manifest.fence) or
            !std.mem.eql(u8, &self.catalog_digest, &catalog_digest) or
            self.catalog_epoch != catalog_epoch) return error.GraphConstraintRevisionChanged;
        if (self.owner_epoch == 0) return error.InvalidDagMutation;
        if (switch (self.phase) {
            .acquire => self.next_domain != 0,
            .scan, .abandon_cycle, .rejected_cycle => self.next_domain >= manifest.domains.len,
            .publish, .release, .complete => self.next_domain != manifest.domains.len,
            .abandon_catalog, .superseded => self.next_domain > manifest.domains.len,
        }) return error.InvalidDagMutation;

        var next = self;
        switch (self.phase) {
            .acquire => {
                try port.acquire();
                next.phase = .scan;
            },
            .scan => {
                const done = port.scan(manifest.domains[self.next_domain].id, self.owner_epoch) catch |err| {
                    if (err != error.GraphCycle) return err;
                    next.phase = .abandon_cycle;
                    return next;
                };
                if (done) {
                    next.next_domain += 1;
                    if (next.next_domain == manifest.domains.len) next.phase = .publish;
                }
            },
            .publish => {
                try port.publish(self.owner_epoch);
                next.phase = .release;
            },
            .release => {
                try port.release();
                next.phase = .complete;
            },
            .abandon_cycle => {
                try port.release();
                next.phase = .rejected_cycle;
            },
            .abandon_catalog => {
                try port.release();
                next.phase = .superseded;
            },
            .complete, .rejected_cycle, .superseded => {},
        }
        return next;
    }
};

pub const ActivationJobUpdate = struct {
    expected: ?JobProgress = null,
    next: JobProgress,
    plan_json: ?[]const u8 = null,

    pub const Index = struct { name: []const u8, generation: u64 };
    const index_prefix = "\x00\x00__metadata__:dag-activation-index:";
    fn indexKey(index: Index) [index_prefix.len + 32]u8 {
        var hasher = std.crypto.hash.Blake3.init(.{});
        var number: [8]u8 = undefined;
        std.mem.writeInt(u64, &number, index.generation, .big);
        hasher.update(&number);
        hasher.update(index.name);
        var digest: Digest = undefined;
        hasher.final(&digest);
        return index_prefix.* ++ digest;
    }
    pub fn forIndex(alloc: std.mem.Allocator, txn: anytype, index: Index) !?JobProgress {
        const raw = txn.get(&indexKey(index)) catch |err| if (err == error.NotFound) return null else return err;
        if (raw.len != 32) return error.InvalidDagAuthority;
        return read(alloc, txn, raw[0..32].*);
    }

    pub const max_plan_bytes = 2 * 1024 * 1024;
    pub const pending_page_size = 64;
    const pending_prefix = "\x00\x00__metadata__:dag-activation-pending:";

    pub fn pendingPage(txn: anytype, after: ?Digest, buffer: *[pending_page_size]Digest) ![]const Digest {
        return listPending(txn, after, buffer);
    }

    pub fn hasPending(txn: anytype) !bool {
        var first: [1]Digest = undefined;
        return (try listPending(txn, null, &first)).len != 0;
    }

    fn listPending(txn: anytype, after: ?Digest, buffer: []Digest) ![]const Digest {
        const Handle = switch (@typeInfo(@TypeOf(txn))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(txn),
        };
        var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter"))
            try txn.openPhysicalCursorAdapter()
        else
            try txn.openCursor();
        defer cursor.close();
        const key = pending_prefix.* ++ (after orelse @as(Digest, @splat(0)));
        var row = try cursor.seekAtOrAfter(if (after == null) pending_prefix else &key);
        if (after != null and row != null and std.mem.eql(u8, row.?.key, &key)) row = try cursor.next();
        var len: usize = 0;
        while (row) |entry| {
            if (!std.mem.startsWith(u8, entry.key, pending_prefix)) break;
            if (entry.key.len != key.len) return error.InvalidDagAuthority;
            buffer[len] = entry.key[pending_prefix.len..][0..@sizeOf(Digest)].*;
            len += 1;
            if (len == buffer.len) break;
            row = try cursor.next();
        }
        return buffer[0..len];
    }

    const plan_prefix = "\x00\x00__metadata__:dag-activation-plan:";
    const prefix = "\x00\x00__metadata__:dag-activation-job:";

    fn jobKey(attempt: Digest) [prefix.len + @sizeOf(Digest)]u8 {
        return prefix.* ++ attempt;
    }

    pub fn read(alloc: std.mem.Allocator, txn: anytype, attempt: Digest) !?JobProgress {
        const raw = txn.get(&jobKey(attempt)) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (raw.len > 4096) return error.InvalidDagAuthority;
        const parsed = record_reader.parseFromSlice(JobProgress, alloc, raw, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidDagAuthority,
        };
        defer parsed.deinit();
        if (!std.mem.eql(u8, &parsed.value.fence.activation, &attempt)) return error.InvalidDagAuthority;
        return parsed.value;
    }

    /// Borrow the frozen activation plan from the current storage snapshot.
    pub fn readPlan(txn: anytype, attempt: Digest) !?[]const u8 {
        const raw = txn.get(&(plan_prefix.* ++ attempt)) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (raw.len == 0 or raw.len > max_plan_bytes or !std.unicode.utf8ValidateSlice(raw))
            return error.InvalidDagAuthority;
        return raw;
    }

    pub fn stage(self: ActivationJobUpdate, alloc: std.mem.Allocator, txn: anytype, fence: SourceFence) !void {
        if (!std.meta.eql(fence, self.next.fence) or self.next.owner_epoch == 0 or self.next.catalog_epoch == 0)
            return error.InvalidDagMutation;
        if (self.expected) |expected| {
            if (!std.meta.eql(expected.fence, fence) or expected.owner_epoch != self.next.owner_epoch or
                expected.catalog_epoch != self.next.catalog_epoch or !std.mem.eql(u8, &expected.catalog_digest, &self.next.catalog_digest))
                return error.InvalidDagMutation;
            const same_position = expected.next_domain == self.next.next_domain;
            const advances_domain = self.next.next_domain > expected.next_domain and self.next.next_domain - expected.next_domain == 1;
            const advances_phase = switch (expected.phase) {
                .acquire => (self.next.phase == .scan or self.next.phase == .abandon_catalog) and same_position,
                .scan => switch (self.next.phase) {
                    .scan, .publish => advances_domain,
                    .abandon_cycle, .abandon_catalog => same_position,
                    else => false,
                },
                .publish => (self.next.phase == .release or self.next.phase == .abandon_catalog) and same_position,
                .release => self.next.phase == .complete and same_position,
                .abandon_cycle => self.next.phase == .rejected_cycle and same_position,
                .abandon_catalog => self.next.phase == .superseded and same_position,
                .complete, .rejected_cycle, .superseded => false,
            };
            if (!advances_phase) return error.InvalidDagMutation;
        } else if (self.next.phase != .acquire or self.next.next_domain != 0) return error.InvalidDagMutation;

        if ((self.expected == null) != (self.plan_json != null)) return error.InvalidDagMutation;
        if (self.plan_json) |plan| {
            if (plan.len == 0 or plan.len > max_plan_bytes or !std.unicode.utf8ValidateSlice(plan))
                return error.InvalidDagMutation;
        }
        const current = try read(alloc, txn, fence.activation);
        if (std.meta.eql(current, @as(?JobProgress, self.next))) {
            if (self.plan_json) |plan| {
                const stored = (try readPlan(txn, fence.activation)) orelse return error.InvalidDagAuthority;
                if (!std.mem.eql(u8, stored, plan)) return error.GraphConstraintRevisionChanged;
            }
            return;
        }
        if (!std.meta.eql(current, self.expected)) return error.GraphConstraintRevisionChanged;
        if (self.plan_json) |plan| {
            const plan_id = plan_prefix.* ++ fence.activation;
            try txn.put(&plan_id, plan);
            // Earlier private clients may supply an opaque plan. Native hosted
            // plans carry immutable source selectors for each scanned domain.
            const Shape = struct { domains: []const struct { roots: []const struct { index_name: []const u8, generation: u64 } } = &.{} };
            if (record_reader.parseFromSlice(Shape, alloc, plan, .{ .ignore_unknown_fields = true })) |parsed| {
                defer parsed.deinit();
                for (parsed.value.domains) |domain_plan| {
                    if (domain_plan.roots.len == 0) return error.InvalidDagMutation;
                    const root = domain_plan.roots[0];
                    try txn.put(&indexKey(.{ .name = root.index_name, .generation = root.generation }), &fence.activation);
                }
            } else |err| if (err == error.OutOfMemory) return err;
        }
        const raw = try std.json.Stringify.valueAlloc(alloc, self.next, .{ .emit_strings_as_arrays = true });
        defer alloc.free(raw);
        try txn.put(&jobKey(fence.activation), raw);
        const pending_key = pending_prefix.* ++ fence.activation;
        switch (self.next.phase) {
            .complete, .rejected_cycle, .superseded => try txn.delete(&pending_key),
            .acquire => try txn.put(&pending_key, "1"),
            else => {},
        }
    }
};

pub const SourceFenceCommand = struct {
    namespace: [24]u8,
    action: enum { acquire, release, scan, activation_job, handoff_import },
    fence: SourceFence,
    scan: ?Scan = null,
    activation_job: ?ActivationJobUpdate = null,

    bindings: ?RemoteBindings = null,
    authority_handoff: ?AuthorityHandoff.Publication = null,
    handoff_import: ?AuthorityHandoff.Import = null,

    pub fn jsonStringify(self: SourceFenceCommand, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (comptime std.meta.fieldNames(SourceFenceCommand)) |name| {
            const value = @field(self, name);
            const skip_null = std.mem.eql(u8, name, "authority_handoff") or std.mem.eql(u8, name, "handoff_import") or !stream.options.emit_null_optional_fields;
            const emit = if (comptime @typeInfo(@TypeOf(value)) == .optional) value != null or !skip_null else true;
            if (emit) {
                try stream.objectField(name);
                try stream.write(value);
            }
        }
        try stream.endObject();
    }

    pub const RemoteBindings = struct {
        authority_namespace: [24]u8,
        producers: []const Producer,
        source_group: ?u64 = null,

        pub fn jsonStringify(self: RemoteBindings, stream: anytype) @TypeOf(stream.*).Error!void {
            try stream.beginObject();
            try stream.objectField("authority_namespace");
            try stream.write(self.authority_namespace);
            try stream.objectField("producers");
            try stream.write(self.producers);
            if (self.source_group) |id| {
                try stream.objectField("source_group");
                try stream.write(id);
            }
            try stream.endObject();
        }
    };

    pub const Field = struct {
        edge_type: []const u8,
        field_name: []const u8,
        pub fn before(_: void, lhs: @This(), rhs: @This()) bool {
            return std.mem.lessThan(u8, lhs.edge_type, rhs.edge_type);
        }
    };

    pub const Producer = struct {
        config_json: ?[]const u8 = null,
        fields: ?[]const Field = null,
        name: []const u8,
        generation: u64,
        table_identity: [16]u8,
        edge_types: []const []const u8,

        pub fn requireDomains(edges: []const []const u8, assignments: ?[]const Field) !void {
            if (edges.len == 0 or edges.len > 64) return error.InvalidDagAuthority;
            if (assignments) |fields| {
                if (fields.len == 0 or fields.len > edges.len) return error.InvalidDagAuthority;
                for (fields, 0..) |field, i| {
                    if (i != 0 and !Field.before({}, fields[i - 1], field)) return error.InvalidDagAuthority;
                    for (edges) |name| {
                        if (std.mem.eql(u8, name, field.edge_type)) break;
                    } else return error.InvalidDagAuthority;
                }
            }
            for (edges, 0..) |edge_type, i| {
                if (edge_type.len == 0) return error.InvalidDagAuthority;
                if (i != 0 and std.mem.order(u8, edges[i - 1], edge_type) != .lt) return error.InvalidDagAuthority;
            }
        }
    };

    pub const Scan = struct {
        domain: Digest,
        owner_epoch: u64,
        /// A takeover changes the epoch of an existing pinned scan. It cannot
        /// initialize a scan or change its cursor.
        previous_owner_epoch: ?u64 = null,
        root_count: ?u32 = null,
        /// Without a previous owner or page, pin a new scan.
        page: ?Page = null,
    };

    pub const Page = struct {
        after: ?[]const u8 = null,
        next: []const u8,
        replacements: []const Contributions.Replacement,
    };

    pub fn stageScan(self: SourceFenceCommand, alloc: std.mem.Allocator, txn: anytype) !void {
        const scan = self.scan orelse return error.InvalidBatchRequest;
        const current = (try SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
        if (!std.meta.eql(current, self.fence)) return error.GraphConstraintAttemptConflict;
        if (scan.previous_owner_epoch) |previous| {
            const state = Storage.load(txn, scan.domain) catch |err| {
                if (err == error.NotFound) return error.GraphConstraintNotReady;
                return err;
            };
            if (state.owner_epoch != previous and state.owner_epoch != scan.owner_epoch)
                return error.GraphConstraintOwnerChanged;
            const snapshot = (try Contributions.activationSnapshot(txn, scan.domain, state.owner_epoch)) orelse
                return error.GraphConstraintNotReady;
            if (!std.mem.eql(u8, &snapshot, &self.fence.snapshot))
                return error.GraphConstraintRevisionChanged;
            if (state.owner_epoch == previous)
                try Storage.takeover(txn, scan.domain, previous, scan.owner_epoch);
            return;
        }
        if (scan.page) |page| {
            try ScanPosition.requireSuccessor(page.after, page.next);
            const count = (try Contributions.activationRootCount(txn, scan.domain)) orelse return error.GraphConstraintNotReady;
            if ((try ScanPosition.decode(page.next)).root >= count) return error.InvalidDagMutation;
            const ScanClock = struct {
                fn now(_: *anyopaque) u64 {
                    // Raft apply must produce the same result on every replica.
                    return 0;
                }
            };
            var budget: @import("dag_validation.zig").Budget = .{ .clock = .{ .context = txn, .now = ScanClock.now } };
            var witness: @import("dag_validation.zig").Witness = .{};
            try Contributions.seedActivationPage(alloc, txn, scan.domain, scan.owner_epoch, self.fence.snapshot, page.after, page.next, page.replacements, &budget, &witness);
            return;
        }
        const count = scan.root_count orelse return error.InvalidDagMutation;
        if (count == 0) return error.InvalidDagMutation;
        Storage.create(txn, scan.domain, scan.owner_epoch) catch |err| {
            if (err != error.GraphConstraintAlreadyExists) return err;
        };
        if (!try Contributions.clearSupersededPage(alloc, txn, scan.domain, scan.owner_epoch, self.fence.snapshot)) return;
        try Contributions.beginActivation(txn, scan.domain, scan.owner_epoch, self.fence.snapshot);
        try Contributions.pinActivationRootCount(txn, scan.domain, count);
    }

    const completed_prefix = "\x00\x00__metadata__:dag-source-fence-completed:";

    pub fn requireIncomplete(self: SourceFenceCommand, txn: anytype) !void {
        const key = completed_prefix.* ++ self.fence.activation;
        if (txn.get(&key)) |_| {
            return error.GraphConstraintAttemptConflict;
        } else |err| if (err != error.NotFound) return err;
    }

    pub fn alreadyReleased(self: SourceFenceCommand, txn: anytype) !bool {
        const key = completed_prefix.* ++ self.fence.activation;
        const snapshot = txn.get(&key) catch |err| if (err == error.NotFound) return false else return err;
        if (!std.mem.eql(u8, snapshot, &self.fence.snapshot)) return error.GraphConstraintAttemptConflict;
        return true;
    }

    pub fn stageRelease(self: SourceFenceCommand, txn: anytype) !void {
        if (try self.alreadyReleased(txn)) return;
        const key = completed_prefix.* ++ self.fence.activation;
        if (try SourceFence.read(txn)) |current| {
            if (std.mem.eql(u8, &current.activation, &self.fence.activation)) {
                if (!std.meta.eql(current, self.fence)) return error.GraphConstraintAttemptConflict;
                try txn.delete(SourceFence.key);
            }
        }
        // Cleanup may reach a root this attempt never acquired. Fence delayed
        // acquisitions without disturbing a different activation's cut.
        try txn.put(&key, &self.fence.snapshot);
    }

    pub fn validateRequest(req: anytype) !void {
        const command = req.dag_source_fence orelse return;
        if ((command.action == .scan) != (command.scan != null) or
            (command.action == .activation_job) != (command.activation_job != null) or
            (command.action == .handoff_import) != (command.handoff_import != null)) return error.InvalidBatchRequest;
        if (command.handoff_import) |import| try import.validate(command.namespace, command.fence);
        if (command.bindings) |bindings| {
            SourceIdentity.validate(command.namespace, bindings.source_group) catch return error.InvalidBatchRequest;
            if (command.action != .release or bindings.producers.len == 0 or bindings.producers.len > 64 or
                std.meta.eql(SourceIdentity.key(command.namespace, bindings.source_group), bindings.authority_namespace) or
                !std.mem.eql(u8, command.namespace[0..8], bindings.authority_namespace[0..8]))
                return error.InvalidBatchRequest;
        }
        if (command.authority_handoff) |publication| {
            if ((command.action != .acquire and command.action != .release) or command.bindings != null)
                return error.InvalidBatchRequest;
            try publication.validateSource(command.namespace, command.fence);
            if (command.action == .acquire and std.meta.eql(command.namespace, publication.manifests[0].cut.receiver))
                return error.InvalidBatchRequest;
        }
        if (command.scan) |scan| {
            if (scan.owner_epoch == 0) return error.InvalidBatchRequest;
            const initializing = scan.page == null and scan.previous_owner_epoch == null;
            if (initializing != (scan.root_count != null) or scan.root_count == 0)
                return error.InvalidBatchRequest;
            if (scan.previous_owner_epoch) |previous| {
                if (previous == 0 or previous >= scan.owner_epoch or scan.page != null)
                    return error.InvalidBatchRequest;
            }
            if (scan.page) |page| {
                if (page.next.len == 0) return error.InvalidBatchRequest;
            }
        }
        const empty: @TypeOf(req) = .{};
        inline for (comptime std.meta.fieldNames(@TypeOf(req))) |name| {
            if (comptime !std.mem.eql(u8, name, "dag_source_fence") and
                !std.mem.eql(u8, name, "sync_level") and !std.mem.eql(u8, name, "document_version_scheme"))
            {
                const value = @field(req, name);
                if (comptime @typeInfo(@TypeOf(value)) == .pointer and @typeInfo(@TypeOf(value)).pointer.size == .slice) {
                    if (value.len != 0) return error.InvalidBatchRequest;
                } else if (!std.meta.eql(value, @field(empty, name))) return error.InvalidBatchRequest;
            }
        }
    }
};

/// Hash the immutable table identity, index incarnation, and declared edge type.
/// Shard IDs are deliberately absent: splitting cannot create weaker domains.
pub fn domain(table: [16]u8, index_incarnation: u64, index: []const u8, edge_type: []const u8) !Digest {
    if (index_incarnation == 0 or index.len == 0 or edge_type.len == 0) return error.InvalidDagDomain;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/dag-domain/v1");
    hash.update(&table);
    var number: [8]u8 = undefined;
    std.mem.writeInt(u64, &number, index_incarnation, .little);
    hash.update(&number);
    for ([_][]const u8{ index, edge_type }) |name| {
        std.mem.writeInt(u64, &number, name.len, .little);
        hash.update(&number);
        hash.update(name);
    }
    return hash.finalResult();
}

/// Attempt identity must bind source/config revisions and complete candidate
/// membership. An ID may never be reused with different bytes or transaction.
pub const Attempt = struct {
    id: Digest,
    transaction: TransactionId,
    candidate: Digest,
};
pub const Reservation = struct {
    attempt: Attempt,
    validated: bool = false,
};
pub const Token = struct {
    domain: Digest,
    owner_epoch: u64,
    revision: u64,
    attempt: Attempt,
};
pub const Outcome = enum { accepted, semantic_rejection, aborted };
pub const Receipt = struct {
    domain: Digest,
    attempt: Attempt,
    outcome: Outcome,
    revision: u64,
};

pub const State = struct {
    domain: Digest,
    owner_epoch: u64,
    revision: u64 = 0,
    phase: enum(u8) { validating, active, retiring, incoming } = .validating,
    pending: ?Reservation = null,

    /// An activation certificate is intentionally not synthesized here. Only
    /// the future bounded activation owner can publish phase=active after its
    /// complete snapshot and concurrently admitted mutations are proven covered.
    pub fn begin(self: *State, epoch: u64, revision: u64, attempt: Attempt) !Token {
        if (epoch != self.owner_epoch) return error.GraphConstraintOwnerChanged;
        if (self.phase != .active) return error.GraphConstraintNotReady;
        if (revision != self.revision) return error.GraphConstraintRevisionChanged;
        // Reserve revision space BEFORE any distributed commit can be decided.
        if (revision == std.math.maxInt(u64)) return error.GraphConstraintCapacity;
        if (self.pending) |pending| {
            if (std.mem.eql(u8, &pending.attempt.id, &attempt.id)) {
                if (!std.meta.eql(pending.attempt, attempt)) return error.GraphConstraintAttemptConflict;
            } else return error.GraphConstraintBusy;
        } else self.pending = .{ .attempt = attempt };
        return .{ .domain = self.domain, .owner_epoch = epoch, .revision = revision, .attempt = attempt };
    }

    /// The caller may invoke this ONLY after dag_validation proves this exact
    /// candidate against the reserved accepted revision. Persist before voting
    /// yes. A bare successful traversal never authorizes participant publication.
    pub fn validated(self: *State, token: Token) !void {
        try self.require(token);
        self.pending.?.validated = true;
    }

    /// Apply only a terminal authoritative transaction decision. The returned
    /// receipt, state, accepted graph generation and accepted artifact references
    /// must share a recoverably atomic logical decision. Physical projections
    /// may catch up later; they cannot define the accepted revision.
    /// Persist the receipt per attempt: the state is NOT an idempotency history.
    pub fn resolve(self: *State, token: Token, outcome: Outcome) !Receipt {
        try self.require(token);
        if (outcome == .accepted and !self.pending.?.validated) return error.GraphConstraintNotValidated;
        if (outcome == .accepted) self.revision += 1;
        self.pending = null;
        return .{ .domain = self.domain, .attempt = token.attempt, .outcome = outcome, .revision = self.revision };
    }

    /// An ordered owner epoch fence invalidates old tokens while retaining all
    /// unresolved work. New ownership must recover the SAME transaction; it must
    /// not release a lock on a timer or reinterpret an unknown decision as abort.
    pub fn takeover(self: *State, expected_epoch: u64, new_epoch: u64) !void {
        if (self.owner_epoch != expected_epoch) return error.GraphConstraintOwnerChanged;
        if (self.phase == .retiring or self.phase == .incoming) return error.GraphConstraintNotReady;
        if (new_epoch <= expected_epoch) return error.InvalidDagOwnerEpoch;
        self.owner_epoch = new_epoch;
    }
    pub fn recoveryToken(self: *const State, epoch: u64) !?Token {
        if (epoch != self.owner_epoch) return error.GraphConstraintOwnerChanged;
        const pending = self.pending orelse return null;
        return .{ .domain = self.domain, .owner_epoch = epoch, .revision = self.revision, .attempt = pending.attempt };
    }
    pub fn retire(self: *State, epoch: u64) !void {
        if (epoch != self.owner_epoch) return error.GraphConstraintOwnerChanged;
        if (self.phase == .incoming) return error.GraphConstraintNotReady;
        if (self.pending != null) return error.GraphConstraintBusy;
        self.phase = .retiring;
    }
    fn servesReceipts(self: State) bool {
        return self.phase == .active or self.phase == .retiring;
    }

    fn require(self: *const State, token: Token) !void {
        if (self.owner_epoch != token.owner_epoch) return error.GraphConstraintOwnerChanged;
        if (!std.mem.eql(u8, &self.domain, &token.domain)) return error.InvalidDagDomain;
        if (self.phase != .active) return error.GraphConstraintNotReady;
        if (self.revision != token.revision) return error.GraphConstraintRevisionChanged;
        const pending = self.pending orelse return error.GraphConstraintAttemptConflict;
        if (!std.meta.eql(pending.attempt, token.attempt)) return error.GraphConstraintAttemptConflict;
    }

    pub const encoded_len = 167;
    pub fn encode(self: State) ![encoded_len]u8 {
        if (self.owner_epoch == 0 or (self.pending != null and (self.phase != .active or self.revision == std.math.maxInt(u64)))) return error.InvalidDagAuthority;
        var raw: [encoded_len]u8 = @splat(0);
        @memcpy(raw[0..4], "DAG1");
        @memcpy(raw[4..36], &self.domain);
        std.mem.writeInt(u64, raw[36..44], self.owner_epoch, .little);
        std.mem.writeInt(u64, raw[44..52], self.revision, .little);
        raw[52] = @backingInt(self.phase);
        if (self.pending) |pending| {
            raw[53] = 1;
            @memcpy(raw[54..86], &pending.attempt.id);
            @memcpy(raw[86..102], &pending.attempt.transaction);
            @memcpy(raw[102..134], &pending.attempt.candidate);
            raw[134] = @intFromBool(pending.validated);
        }
        std.crypto.hash.sha2.Sha256.hash(raw[0..135], raw[135..167], .{});
        return raw;
    }
    pub fn decode(raw: []const u8) !State {
        if (raw.len != encoded_len or !std.mem.eql(u8, raw[0..4], "DAG1") or raw[53] > 1 or raw[134] > 1) return error.InvalidDagAuthority;
        var checksum: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(raw[0..135], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, raw[135..167])) return error.InvalidDagAuthority;
        const state: State = .{
            .domain = raw[4..36].*,
            .owner_epoch = std.mem.readInt(u64, raw[36..44], .little),
            .revision = std.mem.readInt(u64, raw[44..52], .little),
            .phase = std.enums.fromInt(@FieldType(State, "phase"), raw[52]) orelse return error.InvalidDagAuthority,
            .pending = if (raw[53] == 0) null else .{ .attempt = .{ .id = raw[54..86].*, .transaction = raw[86..102].*, .candidate = raw[102..134].* }, .validated = raw[134] == 1 },
        };
        // Canonical re-encoding checks reserved bytes and impossible states.
        const expected = try state.encode();
        if (!std.mem.eql(u8, raw, &expected)) return error.InvalidDagAuthority;
        return state;
    }
};

fn testAttempt(byte: u8) Attempt {
    return .{ .id = @splat(byte), .transaction = @splat(byte), .candidate = @splat(byte) };
}
fn testState() State {
    return .{ .domain = @splat(1), .owner_epoch = 1, .phase = .active };
}

test "DAG authority domains bind incarnation and names without ambiguous concatenation" {
    const table: [16]u8 = @splat(1);
    const first = try domain(table, 1, "ab", "c");
    try std.testing.expect(!std.mem.eql(u8, &first, &try domain(table, 1, "a", "bc")));
    try std.testing.expect(!std.mem.eql(u8, &first, &try domain(table, 2, "ab", "c")));
    try std.testing.expect(!std.mem.eql(u8, &first, &try domain(@splat(2), 1, "ab", "c")));
    try std.testing.expectError(error.InvalidDagDomain, domain(table, 0, "ab", "c"));
}
test "DAG authority serializes explicit and generated publishers with stable attempt identities" {
    var state = testState();
    const first = try state.begin(1, 0, testAttempt(1));
    try std.testing.expectEqualDeep(first, try state.begin(1, 0, testAttempt(1)));
    var changed = testAttempt(1);
    changed.candidate = @splat(3);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, state.begin(1, 0, changed));
    changed = testAttempt(1);
    changed.transaction = @splat(3);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, state.begin(1, 0, changed));
    try std.testing.expectError(error.GraphConstraintBusy, state.begin(1, 0, testAttempt(2)));
    try std.testing.expectError(error.GraphConstraintNotValidated, state.resolve(first, .accepted));
    try state.validated(first);
    const receipt = try state.resolve(first, .accepted);
    try std.testing.expectEqual(@as(u64, 1), receipt.revision);
    try std.testing.expectEqual(Outcome.accepted, receipt.outcome);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, state.begin(1, 0, testAttempt(2)));
    _ = try state.begin(1, 1, testAttempt(2));
}
test "DAG authority restart and leader transfer retain undecided reservations" {
    inline for (.{ false, true }) |validated| {
        var original = testState();
        const old = try original.begin(1, 0, testAttempt(1));
        if (validated) try original.validated(old);
        var recovered = try State.decode(&try original.encode());
        try recovered.takeover(1, 2);
        try std.testing.expectError(error.GraphConstraintOwnerChanged, recovered.resolve(old, .accepted));
        try std.testing.expectError(error.GraphConstraintOwnerChanged, recovered.validated(old));
        try std.testing.expectError(error.GraphConstraintBusy, recovered.begin(2, 0, testAttempt(2)));
        try std.testing.expectError(error.GraphConstraintBusy, recovered.retire(2));
        const token = (try recovered.recoveryToken(2)).?;
        try std.testing.expectEqualDeep(old.attempt, token.attempt);
        if (validated) {
            _ = try recovered.resolve(token, .accepted);
            try std.testing.expectEqual(@as(u64, 1), recovered.revision);
        } else {
            _ = try recovered.resolve(token, .aborted);
            try std.testing.expectEqual(@as(u64, 0), recovered.revision);
        }
        try recovered.retire(2);
        try std.testing.expectError(error.GraphConstraintNotReady, recovered.begin(2, recovered.revision, testAttempt(2)));
    }
}
test "DAG authority semantic rejection preserves accepted revision and invalid tokens cannot release work" {
    var state = testState();
    const token = try state.begin(1, 0, testAttempt(1));
    var wrong = token;
    wrong.attempt = testAttempt(2);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, state.resolve(wrong, .aborted));
    wrong = token;
    wrong.domain = @splat(2);
    try std.testing.expectError(error.InvalidDagDomain, state.validated(wrong));
    const receipt = try state.resolve(token, .semantic_rejection);
    try std.testing.expectEqual(Outcome.semantic_rejection, receipt.outcome);
    try std.testing.expectEqual(@as(u64, 0), state.revision);
    try std.testing.expect(state.pending == null);
}
test "DAG authority codec rejects every single byte corruption and invalid states" {
    var state = testState();
    _ = try state.begin(1, 0, testAttempt(1));
    const raw = try state.encode();
    try std.testing.expectEqualDeep(state, try State.decode(&raw));
    for (0..raw.len) |i| {
        var corrupt = raw;
        corrupt[i] ^= 1;
        try std.testing.expectError(error.InvalidDagAuthority, State.decode(&corrupt));
    }
    try std.testing.expectError(error.InvalidDagAuthority, State.decode(raw[0..10]));
    state.owner_epoch = 0;
    try std.testing.expectError(error.InvalidDagAuthority, state.encode());
    state = testState();
    state.revision = std.math.maxInt(u64);
    try std.testing.expectError(error.GraphConstraintCapacity, state.begin(1, state.revision, testAttempt(1)));
    state = testState();
    state.phase = .validating;
    try std.testing.expectError(error.GraphConstraintNotReady, state.begin(1, 0, testAttempt(1)));
}

/// Storage operations for the ordered domain owner. The caller supplies a
/// serialized write transaction and aborts it on any error. Acceptance effects
/// and resolution must be staged in that same transaction.
pub const Storage = struct {
    const state_prefix = "\x00\x00__metadata__:dag-state:";
    const receipt_prefix = "\x00\x00__metadata__:dag-receipt:";

    const validation = @import("dag_validation.zig");
    const proof_prefix = "\x00\x00__metadata__:dag-proof:";

    fn proofKey(id: Digest) [proof_prefix.len + 64]u8 {
        return proof_prefix.* ++ std.fmt.bytesToHex(id, .lower);
    }

    fn proof(token: Token, changes: []const validation.Change, membership: []const Membership.Update) Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-adjacency-proof/v1");
        hash.update(&token.attempt.id);
        hash.update(&token.attempt.transaction);
        hash.update(&token.attempt.candidate);
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, token.revision, .little);
        hash.update(&size);
        std.mem.writeInt(u64, &size, changes.len, .little);
        hash.update(&size);
        for (changes) |change| hashChange(&hash, change);
        std.mem.writeInt(u64, &size, membership.len, .little);
        hash.update(&size);
        for (membership) |update| {
            hashChange(&hash, update.edge);
            std.mem.writeInt(u64, &size, update.owners, .little);
            hash.update(&size);
        }
        return hash.finalResult();
    }

    fn hashChange(hash: *std.crypto.hash.sha2.Sha256, change: validation.Change) void {
        var size: [8]u8 = undefined;
        for ([_][]const u8{ change.source, change.target }) |key| {
            std.mem.writeInt(u64, &size, key.len, .little);
            hash.update(&size);
            hash.update(key);
        }
        hash.update(&.{@intFromBool(change.present)});
    }

    fn stateKey(id: Digest) [state_prefix.len + 64]u8 {
        return state_prefix.* ++ std.fmt.bytesToHex(id, .lower);
    }

    fn receiptKey(id: Digest, attempt_id: Digest) [receipt_prefix.len + 128]u8 {
        return receipt_prefix.* ++ std.fmt.bytesToHex(id, .lower) ++ std.fmt.bytesToHex(attempt_id, .lower);
    }

    pub fn load(txn: anytype, id: Digest) !State {
        const state = try State.decode(try txn.get(&stateKey(id)));
        if (!std.mem.eql(u8, &state.domain, &id)) return error.InvalidDagAuthority;
        return state;
    }

    /// Catalog publication may reference only an activated incarnation whose
    /// activation certificate is visible in the same storage snapshot.
    pub fn requireActive(txn: anytype, id: Digest) !State {
        const state = load(txn, id) catch |err| {
            if (err == error.NotFound) return error.GraphConstraintNotReady;
            return err;
        };
        if (state.phase != .active) return error.GraphConstraintNotReady;
        _ = try Contributions.readActivationCertificate(txn, id);
        return state;
    }

    pub fn create(txn: anytype, id: Digest, epoch: u64) !void {
        const key = stateKey(id);
        if (txn.get(&key)) |_| {
            return error.GraphConstraintAlreadyExists;
        } else |err| if (err != error.NotFound) return err;
        try save(txn, .{ .domain = id, .owner_epoch = epoch });
    }

    /// Activate a newly allocated graph incarnation. The catalog participant
    /// must prove that the logical graph itself is empty under its creation
    /// fence. The ordered store checks for leaked integrity rows separately.
    pub fn activateNewIncarnation(txn: anytype, id: Digest, epoch: u64) !void {
        var state = try load(txn, id);
        if (state.owner_epoch != epoch) return error.GraphConstraintOwnerChanged;
        if (state.phase == .active) {
            try Contributions.requireActivationCertificate(txn, id, null);
            return;
        }
        if (state.phase != .validating or state.revision != 0) return error.GraphConstraintNotReady;
        try requireEmptyLedger(txn, id);
        try Contributions.saveActivationCertificate(txn, id, null);
        state.phase = .active;
        try save(txn, state);
    }

    fn requireEmptyLedger(txn: anytype, id: Digest) !void {
        const Handle = switch (@typeInfo(@TypeOf(txn))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(txn),
        };
        var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter"))
            try txn.openPhysicalCursorAdapter()
        else
            try txn.openCursor();
        defer cursor.close();
        const suffix = std.fmt.bytesToHex(id, .lower);
        try requireEmptyPrefix(&cursor, &(Adjacency.prefix.* ++ id));
        try requireEmptyPrefix(&cursor, &(Membership.prefix.* ++ id));
        try requireEmptyPrefix(&cursor, &(Contributions.prefix.* ++ id));
        try requireEmptyPrefix(&cursor, &(receipt_prefix.* ++ suffix));
        try requireEmptyPrefix(&cursor, &proofKey(id));
        try requireEmptyPrefix(&cursor, &Contributions.activationKey(id));
        try requireEmptyPrefix(&cursor, &Contributions.activationCertificateKey(id));
        try requireEmptyPrefix(&cursor, &TransactionParticipant.key(id));
    }

    fn requireEmptyPrefix(cursor: anytype, prefix: []const u8) !void {
        if (try cursor.seekAtOrAfter(prefix)) |entry| {
            if (std.mem.startsWith(u8, entry.key, prefix)) return error.GraphConstraintNotReady;
        }
    }

    pub fn retire(txn: anytype, id: Digest, epoch: u64) !void {
        var state = try load(txn, id);
        try state.retire(epoch);
        try save(txn, state);
    }

    fn save(txn: anytype, state: State) !void {
        try txn.put(&stateKey(state.domain), &try state.encode());
    }

    pub const Begin = union(enum) { reserved: Token, terminal: Receipt };

    pub fn begin(txn: anytype, id: Digest, epoch: u64, revision: u64, attempt: Attempt) !Begin {
        return beginChecked(txn, id, epoch, revision, attempt, false);
    }

    /// A co-located publisher must never resolve a reservation owned by a
    /// distributed coordinator, even if it carries the same attempt bytes.
    pub fn beginUnreserved(txn: anytype, id: Digest, epoch: u64, revision: u64, attempt: Attempt) !Begin {
        return beginChecked(txn, id, epoch, revision, attempt, true);
    }

    fn beginChecked(txn: anytype, id: Digest, epoch: u64, revision: u64, attempt: Attempt, require_unreserved: bool) !Begin {
        var state = load(txn, id) catch |err| {
            if (err == error.NotFound) return error.GraphConstraintNotReady;
            return err;
        };
        if (state.owner_epoch != epoch) return error.GraphConstraintOwnerChanged;
        if (!state.servesReceipts()) return error.GraphConstraintNotReady;
        if (try readReceipt(txn, id, attempt)) |receipt| return .{ .terminal = receipt };
        if (require_unreserved and state.pending != null) return error.GraphConstraintBusy;
        _ = try Contributions.readActivationCertificate(txn, id);
        const token = try state.begin(epoch, revision, attempt);
        try save(txn, state);
        return .{ .reserved = token };
    }

    /// Validate against the accepted adjacency in the same snapshot as the
    /// reservation. The digest must bind the reconciled changes and all source
    /// versions used to produce them.
    pub fn validate(
        alloc: std.mem.Allocator,
        txn: anytype,
        token: Token,
        changes: []const validation.Change,
        membership: []const Membership.Update,
        budget: *validation.Budget,
        witness: *validation.Witness,
    ) !void {
        var state = try load(txn, token.domain);
        try state.require(token);
        const reader: Adjacency.Reader(@TypeOf(txn)) = .{ .txn = txn, .domain_id = token.domain };
        try validation.validate(alloc, reader, changes, budget, witness);
        const digest = proof(token, changes, membership);
        if (state.pending.?.validated) {
            try requireProof(txn, token.domain, digest);
            return;
        }
        try txn.put(&proofKey(token.domain), &digest);
        try state.validated(token);
        try save(txn, state);
    }

    fn requireProof(txn: anytype, id: Digest, digest: Digest) !void {
        const saved = txn.get(&proofKey(id)) catch |err| {
            if (err == error.NotFound) return error.GraphConstraintNotValidated;
            return err;
        };
        if (!std.mem.eql(u8, saved, &digest)) return error.GraphConstraintAttemptConflict;
    }

    pub fn takeover(txn: anytype, id: Digest, expected_epoch: u64, new_epoch: u64) !void {
        var state = try load(txn, id);
        try state.takeover(expected_epoch, new_epoch);
        try save(txn, state);
    }

    pub fn reject(txn: anytype, token: Token, outcome: enum { semantic_rejection, aborted }) !Receipt {
        return resolve(txn, token, switch (outcome) {
            .semantic_rejection => .semantic_rejection,
            .aborted => .aborted,
        });
    }

    fn resolve(txn: anytype, token: Token, outcome: Outcome) !Receipt {
        var state = try load(txn, token.domain);
        if (state.owner_epoch != token.owner_epoch) return error.GraphConstraintOwnerChanged;
        if (!state.servesReceipts()) return error.GraphConstraintNotReady;
        if (try readReceipt(txn, token.domain, token.attempt)) |receipt| {
            if (receipt.outcome != outcome) return error.GraphConstraintAttemptConflict;
            return receipt;
        }
        const receipt = try state.resolve(token, outcome);
        var raw: [89]u8 = undefined;
        @memcpy(raw[0..16], &token.attempt.transaction);
        @memcpy(raw[16..48], &token.attempt.candidate);
        raw[48] = switch (outcome) {
            .accepted => 1,
            .semantic_rejection => 2,
            .aborted => 3,
        };
        std.mem.writeInt(u64, raw[49..57], receipt.revision, .little);
        const key = receiptKey(token.domain, token.attempt.id);
        receiptChecksum(&key, raw[0..57], raw[57..89]);
        try txn.put(&key, &raw);
        try save(txn, state);
        return receipt;
    }

    /// Stage accepted adjacency with the terminal receipt. The transaction
    /// must also stage the source/artifact changes, and abort on any error.
    pub fn accept(
        alloc: std.mem.Allocator,
        txn: anytype,
        token: Token,
        changes: []const validation.Change,
        membership: []const Membership.Update,
    ) !Receipt {
        if (try readReceipt(txn, token.domain, token.attempt)) |_| {
            return resolve(txn, token, .accepted);
        }
        const state = try load(txn, token.domain);
        try state.require(token);
        if (!state.pending.?.validated) return error.GraphConstraintNotValidated;
        try requireProof(txn, token.domain, proof(token, changes, membership));
        const receipt = try resolve(txn, token, .accepted);
        try Adjacency.stage(alloc, txn, token.domain, changes);
        try Membership.stage(alloc, txn, token.domain, membership);
        return receipt;
    }

    fn receiptChecksum(key: []const u8, value: []const u8, out: *Digest) void {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(key);
        hash.update(value);
        out.* = hash.finalResult();
    }

    /// Check the exact vote against a durable authority snapshot. Owner
    /// handoff and later accepted revisions leave this decision intact.
    /// Callers must separately fence the destination index incarnation.
    pub fn requireAccepted(txn: anytype, id: Digest, base_revision: u64, attempt: Attempt) !Receipt {
        const receipt = (try readReceipt(txn, id, attempt)) orelse return error.GraphConstraintNotValidated;
        if (!(try load(txn, id)).servesReceipts()) return error.GraphConstraintNotReady;
        switch (receipt.outcome) {
            .semantic_rejection => {
                if (receipt.revision != base_revision) return error.GraphConstraintRevisionChanged;
                return error.GraphCycle;
            },
            .aborted => return error.GraphConstraintAttemptConflict,
            .accepted => {
                const expected = std.math.add(u64, base_revision, 1) catch return error.GraphConstraintRevisionChanged;
                if (receipt.revision != expected) return error.GraphConstraintRevisionChanged;
            },
        }
        return receipt;
    }

    fn readReceipt(txn: anytype, id: Digest, attempt: Attempt) !?Receipt {
        const key = receiptKey(id, attempt.id);
        const raw = txn.get(&key) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (raw.len != 89) return error.InvalidDagAuthority;
        var checksum: Digest = undefined;
        receiptChecksum(&key, raw[0..57], &checksum);
        if (!std.mem.eql(u8, &checksum, raw[57..89])) return error.InvalidDagAuthority;
        if (!std.mem.eql(u8, raw[0..16], &attempt.transaction) or
            !std.mem.eql(u8, raw[16..48], &attempt.candidate)) return error.GraphConstraintAttemptConflict;
        return .{
            .domain = id,
            .attempt = attempt,
            .revision = std.mem.readInt(u64, raw[49..57], .little),
            .outcome = switch (raw[48]) {
                1 => .accepted,
                2 => .semantic_rejection,
                3 => .aborted,
                else => return error.InvalidDagAuthority,
            },
        };
    }
};

/// Ordered fence and bounded checkpoint reader for one retiring DAG domain.
/// Topology authorizes the cut. Export pages must use the same immutable
/// storage snapshot so independent transaction GC cannot trim evidence between
/// pages. The receiver also needs the local producer bindings before serving.
pub const AuthorityHandoff = struct {
    const prefix = "\x00\x00__metadata__:dag-handoff:";
    const Hash = std.crypto.hash.sha2.Sha256;
    const A = std.mem.Allocator;

    pub const Cut = struct {
        domain: Digest,
        transition: u64,
        donor: [24]u8,
        receiver: [24]u8,
        catalog_incarnation: Digest,
        owner_epoch: u64,
        revision: u64,

        const payload_size = 140;
        const encoded_size = payload_size + @sizeOf(Digest);

        fn encode(self: Cut) ![encoded_size]u8 {
            if (self.transition == 0 or self.owner_epoch == 0 or self.owner_epoch == std.math.maxInt(u64) or
                std.mem.allEqual(u8, &self.domain, 0) or std.mem.allEqual(u8, &self.catalog_incarnation, 0) or !validNamespace(&self.donor) or !validNamespace(&self.receiver) or
                !std.mem.eql(u8, self.donor[0..8], self.receiver[0..8]) or
                std.mem.eql(u8, self.donor[8..16], self.receiver[8..16]))
                return error.InvalidDagAuthority;
            var raw: [encoded_size]u8 = undefined;
            raw[0..4].* = "DAH1".*;
            raw[4..36].* = self.domain;
            std.mem.writeInt(u64, raw[36..44], self.transition, .little);
            raw[44..68].* = self.donor;
            raw[68..92].* = self.receiver;
            std.mem.writeInt(u64, raw[92..100], self.owner_epoch, .little);
            std.mem.writeInt(u64, raw[100..108], self.revision, .little);
            raw[108..140].* = self.catalog_incarnation;
            Hash.hash(raw[0..payload_size], raw[payload_size..], .{});
            return raw;
        }

        fn validNamespace(namespace: *const [24]u8) bool {
            for (0..3) |i| if (std.mem.allEqual(u8, namespace[i * 8 ..][0..8], 0)) return false;
            return true;
        }

        fn key(self: Cut) [prefix.len + @sizeOf(Digest)]u8 {
            return prefix.* ++ self.domain;
        }

        fn read(txn: anytype, domain_id: Digest) !?Cut {
            const raw = txn.get(&(prefix.* ++ domain_id)) catch |err| if (err == error.NotFound) return null else return err;
            if (raw.len != encoded_size) return error.InvalidDagAuthority;
            const cut: Cut = .{
                .domain = raw[4..36].*,
                .transition = std.mem.readInt(u64, raw[36..44], .little),
                .donor = raw[44..68].*,
                .receiver = raw[68..92].*,
                .owner_epoch = std.mem.readInt(u64, raw[92..100], .little),
                .revision = std.mem.readInt(u64, raw[100..108], .little),
                .catalog_incarnation = raw[108..140].*,
            };
            if (!std.meta.eql(cut.domain, domain_id) or !std.mem.eql(u8, raw, &try cut.encode()))
                return error.InvalidDagAuthority;
            return cut;
        }

        pub fn digest(self: Cut) !Digest {
            const encoded = try self.encode();
            return encoded[payload_size..].*;
        }

        pub fn successorEpoch(self: Cut) !u64 {
            _ = try self.encode();
            return self.owner_epoch + 1;
        }
    };

    /// The caller aborts the serialized write transaction on failure. The
    /// old owner can still answer exact historical receipt reads after sealing.
    pub fn seal(txn: anytype, cut: Cut) !void {
        const encoded = try cut.encode();
        const key = cut.key();
        if (txn.get(&key)) |existing| {
            if (!std.mem.eql(u8, existing, &encoded)) return error.GraphConstraintAttemptConflict;
            _ = try requireSealed(txn, cut);
            return;
        } else |err| if (err != error.NotFound) return err;
        try requireQuiescent(txn, cut);
        try Storage.retire(txn, cut.domain, cut.owner_epoch);
        try txn.put(&key, &encoded);
    }

    fn requireQuiescent(txn: anytype, cut: Cut) !void {
        const state = try Storage.requireActive(txn, cut.domain);
        if (state.owner_epoch != cut.owner_epoch) return error.GraphConstraintOwnerChanged;
        if (state.revision != cut.revision) return error.GraphConstraintRevisionChanged;
        if (state.pending != null or try SourceFence.read(txn) != null or try ActivationJobUpdate.hasPending(txn))
            return error.GraphConstraintBusy;
        if (txn.get(&TransactionParticipant.key(cut.domain))) |_| {
            return error.GraphConstraintBusy;
        } else |err| if (err != error.NotFound) return err;
    }

    /// Transaction cleanup consults the donor seal inside the same writer
    /// that would delete a vote. Retain sealed donor rows until the donor
    /// root is retired and hold staged receiver rows through activation.
    pub fn retainsArchive(txn: anytype, key: []const u8) !bool {
        const archive_prefix = TransactionParticipant.accepted_prefix;
        if (!std.mem.startsWith(u8, key, archive_prefix)) return false;
        const domain_id = try archivedDomain(key);
        if (try Cut.read(txn, domain_id) != null) return true;
        return Receiver.isInstalling(txn, domain_id);
    }

    pub fn sealedCut(txn: anytype, domain_id: Digest) !Cut {
        const cut = (try Cut.read(txn, domain_id)) orelse return error.GraphConstraintNotReady;
        _ = try requireSealedState(txn, cut);
        return cut;
    }

    /// A published graph projection can reopen on a frozen donor while
    /// its ledger is being copied. A retiring domain without an exact
    /// handoff seal, or an incoming receiver, confers no such authority.
    pub fn requireSealedProjection(txn: anytype, domain_id: Digest, donor: [24]u8, transition: u64, receiver_group: u64) !void {
        const cut = (try Cut.read(txn, domain_id)) orelse return error.GraphConstraintNotReady;
        if (cut.transition != transition or !std.meta.eql(cut.donor, donor) or
            std.mem.readInt(u64, cut.receiver[8..16], .big) != receiver_group)
            return error.GraphConstraintOwnerChanged;
        _ = try requireSealedState(txn, cut);
    }

    pub fn sealedCertificate(txn: anytype, cut: Cut) ![33]u8 {
        return requireSealed(txn, cut);
    }

    fn requireSealed(txn: anytype, cut: Cut) ![33]u8 {
        const encoded = try cut.encode();
        const saved = txn.get(&cut.key()) catch |err| if (err == error.NotFound) return error.GraphConstraintNotReady else return err;
        if (!std.mem.eql(u8, saved, &encoded)) return error.GraphConstraintAttemptConflict;
        return requireSealedState(txn, cut);
    }

    fn requireSealedState(txn: anytype, cut: Cut) ![33]u8 {
        const state = try Storage.load(txn, cut.domain);
        if (state.phase != .retiring or state.owner_epoch != cut.owner_epoch or state.revision != cut.revision or state.pending != null)
            return error.InvalidDagAuthority;
        return Contributions.readActivationCertificate(txn, cut.domain);
    }

    pub const Cursor = struct {
        digest: Digest,
        after: []const u8,

        pub fn validate(self: Cursor, cut: Cut) !void {
            if (self.after.len == 0 or self.after.len > TransactionParticipant.max_accepted_bytes or
                !std.meta.eql(self.digest, checksum(try cut.digest(), self.after)))
                return error.GraphConstraintAttemptConflict;
        }

        fn checksum(cut_digest: Digest, after: []const u8) Digest {
            var hash = Hash.init(.{});
            hash.update("antfly/dag-checkpoint-cursor/v1");
            hash.update(&cut_digest);
            hash.update(after);
            return hash.finalResult();
        }
    };

    pub const Page = struct {
        arena: std.heap.ArenaAllocator,
        activation_certificate: [33]u8,
        rows: []const Row,
        next: ?Cursor,
        oversized: ?OversizedRow = null,

        pub const Row = struct { key: []const u8, value: []const u8 };

        pub fn deinit(self: *Page) void {
            self.arena.deinit();
            self.* = undefined;
        }
    };

    pub const OversizedRow = struct {
        cursor: Cursor,
        value_bytes: usize,
    };

    /// A bounded read of an oversized row. Its cursor identifies the cut
    /// and the exact key, and resumes the page scan strictly after that row.
    pub fn readRowChunk(alloc: A, txn: anytype, cut: Cut, row: Cursor, offset: usize, capacity: usize) ![]u8 {
        if (capacity == 0 or capacity > 512 * 1024 or row.after.len > 512 * 1024)
            return error.GraphConstraintCapacity;
        _ = try requireSealed(txn, cut);
        return readCheckedChunk(alloc, txn, cut, row, offset, capacity);
    }

    fn readCheckedChunk(alloc: A, txn: anytype, cut: Cut, row: Cursor, offset: usize, capacity: usize) ![]u8 {
        if (!std.meta.eql(row.digest, Cursor.checksum(try cut.digest(), row.after)) or
            !try Receiver.ownsLedgerKey(cut.domain, row.after))
            return error.GraphConstraintAttemptConflict;
        const value = txn.get(row.after) catch |err| if (err == error.NotFound) return error.GraphConstraintAttemptConflict else return err;
        if (offset >= value.len) return error.GraphConstraintAttemptConflict;
        return alloc.dupe(u8, value[offset..][0..@min(capacity, value.len - offset)]);
    }

    pub const Limits = struct {
        /// Includes archived votes of unrelated domains inspected while
        /// scanning the legacy transaction-first archive.
        scanned: usize,
        bytes: usize,
        report_oversized: bool = false,
    };

    // Canonical physical order. Prepared packets, activation scratch rows,
    // and mutable topology bindings never belong to a sealed ledger.
    const families = .{
        TransactionParticipant.accepted_prefix,
        Adjacency.prefix,
        Contributions.prefix,
        Membership.prefix,
        Storage.receipt_prefix,
    };

    pub fn readPage(alloc: A, txn: anytype, cut: Cut, after: ?Cursor, limits: Limits) !Page {
        if (limits.scanned == 0 or limits.scanned > 4096 or limits.bytes == 0 or
            limits.bytes > TransactionParticipant.max_accepted_bytes + 1024 * 1024) return error.GraphConstraintCapacity;
        return readCheckedPage(alloc, txn, cut, after, limits, try requireSealed(txn, cut));
    }

    fn readCheckedPage(alloc: A, txn: anytype, cut: Cut, after: ?Cursor, limits: Limits, certificate: [33]u8) !Page {
        const cut_digest = try cut.digest();
        if (after) |position| {
            if (position.after.len == 0 or position.after.len > TransactionParticipant.max_accepted_bytes or
                !std.meta.eql(position.digest, Cursor.checksum(cut_digest, position.after)))
                return error.GraphConstraintAttemptConflict;
        }

        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        var rows: std.ArrayList(Page.Row) = .empty;
        var last: std.ArrayList(u8) = .empty;
        defer last.deinit(alloc);
        var scanned: usize = 0;
        var bytes: usize = 0;
        var pending = after;
        const Handle = @typeInfo(@TypeOf(txn)).pointer.child;
        var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter"))
            try txn.openPhysicalCursorAdapter()
        else
            try txn.openCursor();
        defer cursor.close();

        var more = false;
        inline for (families, 0..) |family, index| {
            if (!more) {
                const scoped = if (index == 0)
                    family.*
                else if (index == families.len - 1)
                    family.* ++ std.fmt.bytesToHex(cut.domain, .lower)
                else
                    family.* ++ cut.domain;
                const resume_at: ?[]const u8 = if (pending) |position| blk: {
                    if (!std.mem.startsWith(u8, position.after, &scoped)) break :blk null;
                    pending = null;
                    break :blk position.after;
                } else null;
                if (pending == null) {
                    var item = try cursor.seekAtOrAfter(resume_at orelse &scoped);
                    if (resume_at) |previous| {
                        if (item != null and std.mem.eql(u8, item.?.key, previous)) {
                            item = try cursor.next();
                        } else {
                            // The transaction-first scan can stop on an
                            // unrelated vote that cleanup later removes.
                            if (index != 0 or std.meta.eql(try archivedDomain(previous), cut.domain))
                                return error.GraphConstraintAttemptConflict;
                        }
                    }
                    while (item) |entry| : (item = try cursor.next()) {
                        if (!std.mem.startsWith(u8, entry.key, &scoped)) break;
                        if (scanned == limits.scanned) {
                            more = true;
                            break;
                        }
                        const include = if (index == 0) std.meta.eql(try archivedDomain(entry.key), cut.domain) else true;
                        if (include) {
                            const size = entry.key.len +| entry.value.len;
                            if (size > limits.bytes - bytes) {
                                if (scanned == 0) {
                                    if (!limits.report_oversized or entry.key.len > 512 * 1024) return error.GraphConstraintCapacity;
                                    const row: Cursor = .{
                                        .digest = Cursor.checksum(cut_digest, entry.key),
                                        .after = try scratch.dupe(u8, entry.key),
                                    };
                                    return .{
                                        .arena = arena,
                                        .activation_certificate = certificate,
                                        .rows = &.{},
                                        .next = row,
                                        .oversized = .{ .cursor = row, .value_bytes = entry.value.len },
                                    };
                                }
                                more = true;
                                break;
                            }
                            try rows.append(scratch, .{ .key = try scratch.dupe(u8, entry.key), .value = try scratch.dupe(u8, entry.value) });
                            bytes += size;
                        }
                        last.clearRetainingCapacity();
                        try last.appendSlice(alloc, entry.key);
                        scanned += 1;
                    }
                }
            }
        }
        if (pending != null) return error.GraphConstraintAttemptConflict;
        const next: ?Cursor = if (more) .{ .digest = Cursor.checksum(cut_digest, last.items), .after = try scratch.dupe(u8, last.items) } else null;
        return .{ .arena = arena, .activation_certificate = certificate, .rows = rows.items, .next = next };
    }

    /// Hash a large value in its sealed read view without sending the value
    /// over the metadata control channel.
    pub fn advanceOversized(txn: anytype, cut: Cut, progress: Progress, row: OversizedRow) !Progress {
        _ = try requireSealed(txn, cut);
        try row.cursor.validate(cut);
        if (!try Receiver.ownsLedgerKey(cut.domain, row.cursor.after)) return error.InvalidDagAuthority;
        const value = try txn.get(row.cursor.after);
        if (value.len != row.value_bytes or value.len +| row.cursor.after.len > TransactionParticipant.max_accepted_bytes + 1024 * 1024)
            return error.InvalidDagAuthority;
        return progress.advance(&.{.{ .key = row.cursor.after, .value = value }});
    }

    pub const Progress = struct {
        rows: u64 = 0,
        digest: Digest,

        pub fn start(cut: Cut, certificate: [33]u8) !Progress {
            if (certificate[0] > 1) return error.InvalidDagAuthority;
            var hash = Hash.init(.{});
            hash.update("antfly/dag-checkpoint/v1");
            hash.update(&try cut.encode());
            hash.update(&certificate);
            return .{ .digest = hash.finalResult() };
        }

        pub fn advance(self: Progress, rows: []const Page.Row) !Progress {
            var next = self;
            for (rows) |row| {
                var hash = Hash.init(.{});
                hash.update(&next.digest);
                Contributions.hashBytes(&hash, row.key);
                Contributions.hashBytes(&hash, row.value);
                next.digest = hash.finalResult();
                next.rows = try std.math.add(u64, next.rows, 1);
            }
            return next;
        }
    };

    /// Statement merges freeze the entire parent range. The local DAG must
    /// stay active until that reversible seal is released or the donor is
    /// retired. The host signs the publication digest with the row cut and
    /// serves pages only while that exact ordered seal remains installed.
    pub const Timeline = struct {
        const limits = Limits{ .scanned = 128, .bytes = Import.max_page_bytes, .report_oversized = true };

        pub const Request = struct {
            ordinal: u8,
            expected: Progress,
            after: ?Cursor = null,
            offset: u32 = 0,
        };

        pub const Step = @FieldType(Import, "step");

        fn certificate(txn: anytype, cut: Cut) ![33]u8 {
            try requireQuiescent(txn, cut);
            return Contributions.readActivationCertificate(txn, cut.domain);
        }

        pub fn manifest(alloc: A, txn: anytype, cut: Cut) !Manifest {
            const cert = try certificate(txn, cut);
            var progress = try Progress.start(cut, cert);
            var held: ?Page = null;
            defer if (held) |*page| page.deinit();
            while (true) {
                const page = try readCheckedPage(alloc, txn, cut, if (held) |p| p.next else null, limits, cert);
                if (held) |*prior| prior.deinit();
                held = page;
                progress = try progress.advance(page.rows);
                if (page.oversized) |row| {
                    const value = try txn.get(row.cursor.after);
                    if (value.len != row.value_bytes or row.cursor.after.len +| value.len > TransactionParticipant.max_accepted_bytes + 1024 * 1024)
                        return error.GraphConstraintCapacity;
                    progress = try progress.advance(&.{.{ .key = row.cursor.after, .value = value }});
                }
                if (page.next == null) break;
            }
            return .{ .cut = cut, .activation_certificate = cert, .final = progress };
        }

        /// The request comes from the durable receiving cursor. All slices
        /// in the result live in the caller's per-request arena.
        pub fn exportStep(arena: A, txn: anytype, cut: Cut, request: Request) !Step {
            const cert = try certificate(txn, cut);
            var page = try readCheckedPage(arena, txn, cut, request.after, limits, cert);
            defer page.deinit();
            if (page.oversized) |row| {
                if (request.offset % Receiver.Chunk.capacity != 0 or
                    row.cursor.after.len +| row.value_bytes > TransactionParticipant.max_accepted_bytes + 1024 * 1024)
                    return error.GraphConstraintCapacity;
                return .{ .fragment = .{
                    .domain_index = request.ordinal,
                    .expected = request.expected,
                    .chunk = .{
                        .key = try arena.dupe(u8, row.cursor.after),
                        .total = @intCast(row.value_bytes),
                        .offset = request.offset,
                        .bytes = try readCheckedChunk(arena, txn, cut, row.cursor, request.offset, Receiver.Chunk.capacity),
                    },
                } };
            }
            if (request.offset != 0) return error.GraphConstraintAttemptConflict;
            if (page.rows.len == 0) {
                const next = page.next orelse return error.GraphConstraintRevisionChanged;
                return .{ .skip = .{
                    .domain_index = request.ordinal,
                    .expected = request.expected,
                    .cursor = .{ .digest = next.digest, .after = try arena.dupe(u8, next.after) },
                } };
            }
            const rows = try arena.alloc(Page.Row, page.rows.len);
            for (page.rows, rows) |src, *dst| dst.* = .{ .key = try arena.dupe(u8, src.key), .value = try arena.dupe(u8, src.value) };
            return .{ .page = .{ .domain_index = request.ordinal, .expected = request.expected, .rows = rows } };
        }
    };

    /// The caller authenticates the manifest against the ordered donor seal
    /// and immutable checkpoint before opening a receiver. The fingerprint
    /// covers all rows in order and is independent of page boundaries.
    pub const Manifest = struct {
        cut: Cut,
        activation_certificate: [33]u8,
        final: Progress,

        fn tag(self: Manifest) !Digest {
            const start = try Progress.start(self.cut, self.activation_certificate);
            if (self.final.rows == 0 and !std.meta.eql(start, self.final)) return error.InvalidDagAuthority;
            var hash = Hash.init(.{});
            hash.update("antfly/dag-checkpoint-manifest/v1");
            hash.update(&start.digest);
            var count: [8]u8 = undefined;
            std.mem.writeInt(u64, &count, self.final.rows, .little);
            hash.update(&count);
            hash.update(&self.final.digest);
            return hash.finalResult();
        }
    };

    /// Ordered publication of the complete set of domains moving from one
    /// authority root. The activation ID identifies the catalog decision.
    /// The snapshot digest also binds its exact manifests and producer catalog.
    pub const Publication = struct {
        catalog_semantics: Digest,
        manifests: []const Manifest,

        pub fn fence(self: Publication) !SourceFence {
            if (self.manifests.len == 0 or self.manifests.len > 64 or std.mem.allEqual(u8, &self.catalog_semantics, 0))
                return error.InvalidDagAuthority;
            const first = self.manifests[0].cut;
            var activation = Hash.init(.{});
            activation.update("antfly/dag-handoff-publication/v1");
            activation.update(&first.catalog_incarnation);
            var transition: [8]u8 = undefined;
            std.mem.writeInt(u64, &transition, first.transition, .little);
            activation.update(&transition);
            activation.update(&first.donor);
            activation.update(&first.receiver);
            const id = activation.finalResult();

            var snapshot = Hash.init(.{});
            snapshot.update("antfly/dag-handoff-manifests/v1");
            snapshot.update(&id);
            snapshot.update(&self.catalog_semantics);
            for (self.manifests, 0..) |manifest, i| {
                const cut = manifest.cut;
                if (cut.transition != first.transition or !std.meta.eql(cut.catalog_incarnation, first.catalog_incarnation) or
                    !std.meta.eql(cut.donor, first.donor) or !std.meta.eql(cut.receiver, first.receiver) or
                    (i != 0 and std.mem.order(u8, &self.manifests[i - 1].cut.domain, &cut.domain) != .lt))
                    return error.InvalidDagAuthority;
                snapshot.update(&try manifest.tag());
            }
            return .{ .activation = id, .snapshot = snapshot.finalResult() };
        }

        pub fn validateSource(self: Publication, namespace: [24]u8, expected: SourceFence) !void {
            if (!std.meta.eql(try self.fence(), expected)) return error.GraphConstraintAttemptConflict;
            const cut = self.manifests[0].cut;
            if (!Cut.validNamespace(&namespace) or !std.mem.eql(u8, namespace[0..8], cut.donor[0..8]) or
                std.mem.eql(u8, namespace[8..16], cut.donor[8..16]) or
                (std.mem.eql(u8, namespace[8..16], cut.receiver[8..16]) and !std.meta.eql(namespace, cut.receiver)))
                return error.GraphConstraintOwnerChanged;
        }
    };

    pub const PublicationReceipt = struct {
        namespace: [24]u8,
        fence: SourceFence,
    };

    pub const ProducerStatus = union(enum) {
        unbound: void,
        fenced: void,
        published: PublicationReceipt,
    };

    pub const Import = struct {
        pub const max_page_bytes = 512 * 1024;

        publication: Publication,
        final_cut_digest: Digest,
        step: union(enum) {
            begin: void,
            page: struct { domain_index: u8, expected: Progress, rows: []const Page.Row },
            skip: struct { domain_index: u8, expected: Progress, cursor: Cursor },
            fragment: struct { domain_index: u8, expected: Progress, chunk: Receiver.Chunk },
        },

        pub fn validate(self: Import, namespace: [24]u8, fence: SourceFence) !void {
            try self.publication.validateSource(namespace, fence);
            if (!std.meta.eql(namespace, self.publication.manifests[0].cut.receiver) or std.mem.allEqual(u8, &self.final_cut_digest, 0))
                return error.InvalidDagAuthority;
            switch (self.step) {
                .begin => {},
                .page => |page| {
                    if (page.domain_index >= self.publication.manifests.len or page.rows.len == 0 or page.rows.len > 128)
                        return error.GraphConstraintCapacity;
                    var bytes: usize = 0;
                    for (page.rows) |row| bytes +|= row.key.len +| row.value.len;
                    if (bytes > max_page_bytes) return error.GraphConstraintCapacity;
                },
                .skip => |skip| {
                    if (skip.domain_index >= self.publication.manifests.len or skip.cursor.after.len > max_page_bytes)
                        return error.GraphConstraintCapacity;
                    try skip.cursor.validate(self.publication.manifests[skip.domain_index].cut);
                },
                .fragment => |fragment| {
                    if (fragment.domain_index >= self.publication.manifests.len) return error.InvalidDagAuthority;
                    try fragment.chunk.validate();
                },
            }
        }
    };

    pub const Receiver = struct {
        const progress_prefix = "\x00\x00__metadata__:dag-handoff-receive:";
        const header_size = 77;
        const skipped_prefix = "\x00\x00__metadata__:dag-handoff-skip:";

        fn skippedKey(manifest: Manifest) [skipped_prefix.len + @sizeOf(Digest)]u8 {
            return skipped_prefix.* ++ manifest.cut.domain;
        }

        fn skippedAfter(txn: anytype, manifest: Manifest) !?[]const u8 {
            return txn.get(&skippedKey(manifest)) catch |err| if (err == error.NotFound) null else return err;
        }

        const Record = struct {
            progress: Progress,
            after: []const u8,
            activated: bool = false,
        };

        fn key(manifest: Manifest) [progress_prefix.len + @sizeOf(Digest)]u8 {
            return progress_prefix.* ++ manifest.cut.domain;
        }

        fn isInstalling(txn: anytype, domain_id: Digest) !bool {
            const raw = txn.get(&(progress_prefix.* ++ domain_id)) catch |err| if (err == error.NotFound) return false else return err;
            return !(try decode(raw, null)).activated;
        }

        fn decode(raw: []const u8, tag: ?Digest) !Record {
            if (raw.len < header_size + @sizeOf(Digest) or !std.mem.eql(u8, raw[0..4], "DAI1") or raw[76] > 1)
                return error.InvalidDagAuthority;
            const end = raw.len - @sizeOf(Digest);
            var checksum: Digest = undefined;
            Hash.hash(raw[0..end], &checksum, .{});
            if (!std.mem.eql(u8, &checksum, raw[end..])) return error.InvalidDagAuthority;
            if (tag) |expected| if (!std.mem.eql(u8, &expected, raw[4..36])) return error.GraphConstraintAttemptConflict;
            return .{
                .progress = .{
                    .rows = std.mem.readInt(u64, raw[36..44], .little),
                    .digest = raw[44..76].*,
                },
                .after = raw[header_size..end],
                .activated = raw[76] == 1,
            };
        }

        fn write(alloc: A, txn: anytype, manifest: Manifest, tag: Digest, record: Record) !void {
            const end = header_size + record.after.len;
            const raw = try alloc.alloc(u8, end + @sizeOf(Digest));
            defer alloc.free(raw);
            raw[0..4].* = "DAI1".*;
            raw[4..36].* = tag;
            std.mem.writeInt(u64, raw[36..44], record.progress.rows, .little);
            raw[44..76].* = record.progress.digest;
            raw[76] = @intFromBool(record.activated);
            @memcpy(raw[header_size..end], record.after);
            var checksum: Digest = undefined;
            Hash.hash(raw[0..end], &checksum, .{});
            raw[end..][0..@sizeOf(Digest)].* = checksum;
            try txn.put(&key(manifest), raw);
        }

        fn installedState(txn: anytype, manifest: Manifest) !State {
            const state = try Storage.load(txn, manifest.cut.domain);
            if (state.owner_epoch != try manifest.cut.successorEpoch() or state.revision != manifest.cut.revision or
                state.phase != .incoming or state.pending != null) return error.GraphConstraintOwnerChanged;
            return state;
        }

        /// Reserve an empty domain in an ordered receiver transaction. The
        /// state remains non-serving through partial installs and restarts.
        pub fn begin(alloc: A, txn: anytype, manifest: Manifest) !Progress {
            const tag = try manifest.tag();
            if (txn.get(&key(manifest))) |raw| {
                const current = try decode(raw, tag);
                if (!current.activated) _ = try installedState(txn, manifest);
                return current.progress;
            } else |err| if (err != error.NotFound) return err;
            try Storage.requireEmptyLedger(txn, manifest.cut.domain);
            const epoch = try manifest.cut.successorEpoch();
            try Storage.create(txn, manifest.cut.domain, epoch);
            try Storage.save(txn, .{ .domain = manifest.cut.domain, .owner_epoch = epoch, .revision = manifest.cut.revision, .phase = .incoming });
            const start = try Progress.start(manifest.cut, manifest.activation_certificate);
            try write(alloc, txn, manifest, tag, .{ .progress = start, .after = "" });
            return start;
        }

        /// Install a bounded, ordered page and its continuation atomically.
        /// The caller authenticates the page before submitting it. Repeating
        /// the last page after a lost reply returns the same receipt.
        pub fn stage(alloc: A, txn: anytype, manifest: Manifest, expected: Progress, rows: []const Page.Row) !Progress {
            const tag = try manifest.tag();
            if (try partial(txn, manifest) != null) return error.GraphConstraintBusy;
            const saved = try decode(try txn.get(&key(manifest)), tag);
            if (rows.len == 0) {
                if (!std.meta.eql(saved.progress, expected)) return error.GraphConstraintRevisionChanged;
                return saved.progress;
            }
            if (rows.len > 4096) return error.GraphConstraintCapacity;
            var bytes: usize = 0;
            var previous: []const u8 = "";
            for (rows) |row| {
                bytes +|= row.key.len +| row.value.len;
                if (bytes > TransactionParticipant.max_accepted_bytes + 1024 * 1024) return error.GraphConstraintCapacity;
                if (std.mem.order(u8, previous, row.key) != .lt or !try ownsLedgerKey(manifest.cut.domain, row.key))
                    return error.InvalidDagAuthority;
                previous = row.key;
            }
            const next = try expected.advance(rows);
            if (std.meta.eql(next, saved.progress) and std.mem.eql(u8, previous, saved.after)) return next;
            if (saved.activated or !std.meta.eql(saved.progress, expected) or
                std.mem.order(u8, saved.after, rows[0].key) != .lt or next.rows > manifest.final.rows or
                (next.rows == manifest.final.rows and !std.meta.eql(next, manifest.final)))
                return error.GraphConstraintRevisionChanged;
            _ = try installedState(txn, manifest);
            if (try skippedAfter(txn, manifest)) |after| {
                if (std.mem.order(u8, after, rows[0].key) != .lt) return error.GraphConstraintRevisionChanged;
                try txn.delete(&skippedKey(manifest));
            }
            for (rows) |row| {
                if (txn.get(row.key)) |_| return error.GraphConstraintAlreadyExists else |err| if (err != error.NotFound) return err;
                try txn.put(row.key, row.value);
            }
            try write(alloc, txn, manifest, tag, .{ .progress = next, .after = previous });
            return next;
        }

        /// The caller must have ordered authority to publish the receiver and
        /// rebind graph producers. This publishes only the local cycle ledger.
        pub fn activate(alloc: A, txn: anytype, manifest: Manifest) !void {
            const tag = try manifest.tag();
            var saved = try decode(try txn.get(&key(manifest)), tag);
            if (!std.meta.eql(saved.progress, manifest.final)) return error.GraphConstraintNotReady;
            if (saved.activated) return;
            var state = try installedState(txn, manifest);
            // The progress bytes are borrowed. Persist their terminal
            // disposition before another operation can invalidate them.
            saved.activated = true;
            try write(alloc, txn, manifest, tag, saved);
            try txn.put(&Contributions.activationCertificateKey(manifest.cut.domain), &manifest.activation_certificate);
            state.phase = .active;
            try Storage.save(txn, state);
        }

        pub const Chunk = struct {
            pub const capacity = 512 * 1024;

            key: []const u8,
            total: u32,
            offset: u32,
            bytes: []const u8,

            fn validate(self: Chunk) !void {
                if (self.key.len == 0 or self.key.len > capacity or
                    self.key.len +| self.total > TransactionParticipant.max_accepted_bytes + 1024 * 1024 or
                    self.offset >= self.total or self.offset % capacity != 0 or
                    self.bytes.len != @min(capacity, self.total - self.offset))
                    return error.GraphConstraintCapacity;
            }
        };

        const fragment_prefix = "\x00\x00__metadata__:dag-handoff-chunks:";

        pub const Partial = struct {
            key_digest: Digest,
            total: u32,
            received: u32,

            fn encode(self: Partial) [72]u8 {
                var bytes: [72]u8 = undefined;
                bytes[0..32].* = self.key_digest;
                std.mem.writeInt(u32, bytes[32..36], self.total, .little);
                std.mem.writeInt(u32, bytes[36..40], self.received, .little);
                Hash.hash(bytes[0..40], bytes[40..72], .{});
                return bytes;
            }
        };

        pub const Status = struct {
            progress: Progress,
            activated: bool,
            partial: ?Partial,
            next_export: ?Cursor = null,
        };

        pub fn exportCursor(alloc: A, txn: anytype, manifest: Manifest) !?Cursor {
            const after = (try skippedAfter(txn, manifest)) orelse blk: {
                const tag = try manifest.tag();
                const record = try decode(try txn.get(&key(manifest)), tag);
                if (record.after.len == 0) return null;
                break :blk record.after;
            };
            return .{ .digest = Cursor.checksum(try manifest.cut.digest(), after), .after = try alloc.dupe(u8, after) };
        }

        /// A transaction-first scan can consume a whole page of unrelated
        /// archives. Keep that cursor durable across retries without
        /// advancing the manifest's ordered ledger row count.
        pub fn skipExportRows(txn: anytype, manifest: Manifest, expected: Progress, after: Cursor) !void {
            try after.validate(manifest.cut);
            if (!std.mem.startsWith(u8, after.after, TransactionParticipant.accepted_prefix) or
                std.meta.eql(try archivedDomain(after.after), manifest.cut.domain)) return error.InvalidDagAuthority;
            const tag = try manifest.tag();
            const record = try decode(try txn.get(&key(manifest)), tag);
            if (record.activated or !std.meta.eql(record.progress, expected)) return error.GraphConstraintRevisionChanged;
            if (try partial(txn, manifest) != null) return error.GraphConstraintBusy;
            // The cursor must follow the last installed row. Duplicates or
            // late retries of an already durable skip are safe no-ops.
            if (std.mem.order(u8, record.after, after.after) != .lt) return error.GraphConstraintRevisionChanged;
            if (try skippedAfter(txn, manifest)) |previous| if (std.mem.order(u8, previous, after.after) != .lt) return;
            try txn.put(&skippedKey(manifest), after.after);
        }

        fn partialKey(manifest: Manifest) [fragment_prefix.len + 32]u8 {
            return fragment_prefix.* ++ manifest.cut.domain;
        }

        fn chunkKey(manifest: Manifest, offset: u32) [fragment_prefix.len + 36]u8 {
            var ordinal: [4]u8 = undefined;
            std.mem.writeInt(u32, &ordinal, offset, .big);
            return partialKey(manifest) ++ ordinal;
        }

        fn partial(txn: anytype, manifest: Manifest) !?Partial {
            const raw = txn.get(&partialKey(manifest)) catch |err| if (err == error.NotFound) return null else return err;
            if (raw.len != 72) return error.InvalidDagAuthority;
            var checksum: Digest = undefined;
            Hash.hash(raw[0..40], &checksum, .{});
            if (!std.mem.eql(u8, &checksum, raw[40..72])) return error.InvalidDagAuthority;
            const result: Partial = .{
                .key_digest = raw[0..32].*,
                .total = std.mem.readInt(u32, raw[32..36], .little),
                .received = std.mem.readInt(u32, raw[36..40], .little),
            };
            if (result.received == 0 or result.received >= result.total or result.received % Chunk.capacity != 0 or
                result.total > TransactionParticipant.max_accepted_bytes + 1024 * 1024)
                return error.InvalidDagAuthority;
            return result;
        }

        pub fn status(txn: anytype, manifest: Manifest) !Status {
            const tag = try manifest.tag();
            const record = try decode(try txn.get(&key(manifest)), tag);
            return .{ .progress = record.progress, .activated = record.activated, .partial = try partial(txn, manifest) };
        }

        /// Stage contiguous chunks without exposing a partial ledger row.
        /// The final chunk converts the staged bytes into one ordered row
        /// and advances the manifest hash in the same writer transaction.
        pub fn stageChunk(alloc: A, txn: anytype, manifest: Manifest, expected: Progress, chunk: Chunk) !void {
            try chunk.validate();
            if (!try ownsLedgerKey(manifest.cut.domain, chunk.key)) return error.InvalidDagAuthority;
            const tag = try manifest.tag();
            const saved = try decode(try txn.get(&key(manifest)), tag);
            const order = std.mem.order(u8, saved.after, chunk.key);
            if (order == .eq and saved.progress.rows == expected.rows +| 1) {
                const value = try txn.get(chunk.key);
                if (value.len != chunk.total or
                    !std.meta.eql(saved.progress, try expected.advance(&.{.{ .key = chunk.key, .value = value }})) or
                    !std.mem.eql(u8, value[chunk.offset..][0..chunk.bytes.len], chunk.bytes))
                    return error.GraphConstraintAttemptConflict;
                return;
            }
            if (saved.activated or !std.meta.eql(saved.progress, expected) or order != .lt or expected.rows >= manifest.final.rows)
                return error.GraphConstraintRevisionChanged;
            _ = try installedState(txn, manifest);
            if (try skippedAfter(txn, manifest)) |after| if (std.mem.order(u8, after, chunk.key) != .lt)
                return error.GraphConstraintRevisionChanged;
            var key_digest: Digest = undefined;
            Hash.hash(chunk.key, &key_digest, .{});
            var progress = (try partial(txn, manifest)) orelse Partial{ .key_digest = key_digest, .total = chunk.total, .received = 0 };
            if (!std.meta.eql(progress.key_digest, key_digest) or progress.total != chunk.total or chunk.offset > progress.received)
                return error.GraphConstraintAttemptConflict;
            const piece_key = chunkKey(manifest, chunk.offset);
            if (chunk.offset < progress.received) {
                if (!std.mem.eql(u8, try txn.get(&piece_key), chunk.bytes)) return error.GraphConstraintAttemptConflict;
                return;
            }
            const end = chunk.offset + @as(u32, @intCast(chunk.bytes.len));
            if (end < chunk.total) {
                progress.received = end;
                try txn.put(&piece_key, chunk.bytes);
                try txn.put(&partialKey(manifest), &progress.encode());
                return;
            }
            if (chunk.offset == 0) {
                _ = try stage(alloc, txn, manifest, expected, &.{.{ .key = chunk.key, .value = chunk.bytes }});
                return;
            }
            const value = try alloc.alloc(u8, chunk.total);
            defer alloc.free(value);
            var offset: u32 = 0;
            while (offset < chunk.offset) : (offset += Chunk.capacity) {
                const staged_key = chunkKey(manifest, offset);
                const bytes = try txn.get(&staged_key);
                if (bytes.len != Chunk.capacity) return error.InvalidDagAuthority;
                @memcpy(value[offset..][0..Chunk.capacity], bytes);
                try txn.delete(&staged_key);
            }
            @memcpy(value[chunk.offset..], chunk.bytes);
            try txn.delete(&partialKey(manifest));
            _ = try stage(alloc, txn, manifest, expected, &.{.{ .key = chunk.key, .value = value }});
        }

        /// A reversible copy may only own rows it created. The ordinary
        /// empty-ledger check covers domain-prefixed keys. Archived votes
        /// have a transaction prefix and must be checked separately.
        pub fn beginTimeline(alloc: A, txn: anytype, manifest: Manifest) !void {
            const id = manifest.cut.domain;
            if (txn.get(&key(manifest))) |_| return error.GraphConstraintAlreadyExists else |err| if (err != error.NotFound) return err;
            if (txn.get(&partialKey(manifest))) |_| return error.GraphConstraintAlreadyExists else |err| if (err != error.NotFound) return err;
            if (try skippedAfter(txn, manifest) != null) return error.GraphConstraintAlreadyExists;
            {
                const Handle = @typeInfo(@TypeOf(txn)).pointer.child;
                var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter"))
                    try txn.openPhysicalCursorAdapter()
                else
                    try txn.openCursor();
                defer cursor.close();
                var item = try cursor.seekAtOrAfter(TransactionParticipant.accepted_prefix);
                while (item) |row| : (item = try cursor.next()) {
                    if (!std.mem.startsWith(u8, row.key, TransactionParticipant.accepted_prefix)) break;
                    if (std.meta.eql(try archivedDomain(row.key), id)) return error.GraphConstraintAlreadyExists;
                }
            }
            _ = try begin(alloc, txn, manifest);
        }

        /// Rollback only operates on a private, non-serving timeline import.
        /// The caller persists its rollback cursor with this transaction and
        /// cannot accept another page or publish after cleanup starts.
        pub fn discardTimelinePage(alloc: A, txn: anytype, manifest: Manifest) !bool {
            const receipt = try status(txn, manifest);
            if (receipt.activated) return error.GraphConstraintAlreadyExists;
            _ = try installedState(txn, manifest);
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scratch = arena.allocator();
            const id = manifest.cut.domain;
            var keys: std.ArrayList([]const u8) = .empty;
            var bytes: usize = 0;
            const more = scan: {
                const Handle = @typeInfo(@TypeOf(txn)).pointer.child;
                var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter"))
                    try txn.openPhysicalCursorAdapter()
                else
                    try txn.openCursor();
                defer cursor.close();
                inline for (families, 0..) |family, index| {
                    const scoped = if (index == 0)
                        family.*
                    else if (index == families.len - 1)
                        family.* ++ std.fmt.bytesToHex(id, .lower)
                    else
                        family.* ++ id;
                    var item = try cursor.seekAtOrAfter(&scoped);
                    while (item) |row| : (item = try cursor.next()) {
                        if (!std.mem.startsWith(u8, row.key, &scoped)) break;
                        if (!try ownsLedgerKey(id, row.key)) continue;
                        if (keys.items.len == 128 or (keys.items.len != 0 and bytes +| row.key.len > Import.max_page_bytes))
                            break :scan true;
                        try keys.append(scratch, try scratch.dupe(u8, row.key));
                        bytes += row.key.len;
                    }
                }
                break :scan false;
            };
            for (keys.items) |row| try txn.delete(row);
            if (more) return false;
            if (receipt.partial) |part| {
                var off: u32 = 0;
                while (off < part.received) : (off += Chunk.capacity)
                    try txn.delete(&chunkKey(manifest, off));
                try txn.delete(&partialKey(manifest));
            }
            if (try skippedAfter(txn, manifest) != null) try txn.delete(&skippedKey(manifest));
            try txn.delete(&Storage.stateKey(id));
            try txn.delete(&key(manifest));
            return true;
        }

        fn ownsLedgerKey(domain_id: Digest, raw: []const u8) !bool {
            inline for (families, 0..) |family, index| {
                if (std.mem.startsWith(u8, raw, family)) {
                    if (index == 0) return std.meta.eql(try archivedDomain(raw), domain_id);
                    if (index == families.len - 1) {
                        const receipt_prefix = family.* ++ std.fmt.bytesToHex(domain_id, .lower);
                        return raw.len == receipt_prefix.len + 64 and std.mem.startsWith(u8, raw, &receipt_prefix);
                    }
                    const scoped = family.* ++ domain_id;
                    return raw.len > scoped.len and std.mem.startsWith(u8, raw, &scoped);
                }
            }
            return false;
        }
    };

    fn archivedDomain(key: []const u8) !Digest {
        const offset = TransactionParticipant.accepted_prefix.len + @sizeOf(TransactionId);
        if (key.len != offset + @sizeOf(Digest)) return error.InvalidDagAuthority;
        return key[offset..][0..@sizeOf(Digest)].*;
    }
};

test "DAG storage terminal receipts fence replay and changed payloads" {
    const Txn = struct {
        state: ?[State.encoded_len]u8 = null,
        receipt: ?[89]u8 = null,
        proof_value: ?Digest = null,
        certificate: ?[33]u8 = null,
        edges: usize = 0,
        owners: u64 = 0,

        const Cursor = struct {
            const Entry = struct { key: []const u8 };
            fn close(_: *@This()) void {}
            fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
                return null;
            }
            fn next(_: *@This()) !?Entry {
                return null;
            }
        };

        fn openCursor(_: *@This()) !Cursor {
            return .{};
        }
        fn delete(_: *@This(), _: []const u8) !void {}
        fn now(_: *anyopaque) u64 {
            return 0;
        }

        fn get(self: *@This(), key: []const u8) ![]const u8 {
            if (std.mem.startsWith(u8, key, Storage.state_prefix)) {
                if (self.state) |*raw| return raw;
            } else if (std.mem.startsWith(u8, key, Storage.proof_prefix)) {
                if (self.proof_value) |*raw| return raw;
            } else if (std.mem.startsWith(u8, key, Contributions.certificate_prefix)) {
                if (self.certificate) |*raw| return raw;
            } else if (self.receipt) |*raw| return raw;
            return error.NotFound;
        }

        fn put(self: *@This(), key: []const u8, raw: []const u8) !void {
            if (std.mem.startsWith(u8, key, Storage.state_prefix)) {
                self.state = raw[0..State.encoded_len].*;
            } else if (std.mem.startsWith(u8, key, Storage.proof_prefix)) {
                self.proof_value = raw[0..32].*;
            } else if (std.mem.startsWith(u8, key, Contributions.certificate_prefix)) {
                self.certificate = raw[0..33].*;
            } else if (std.mem.startsWith(u8, key, Adjacency.prefix)) {
                self.edges += 1;
            } else if (std.mem.startsWith(u8, key, Membership.prefix)) {
                self.owners = std.mem.readInt(u64, raw[0..8], .little);
            } else {
                self.receipt = raw[0..89].*;
            }
        }
    };
    var txn: Txn = .{};
    const state = testState();
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.begin(&txn, state.domain, 1, 0, testAttempt(1)));
    try Storage.create(&txn, state.domain, 1);
    try std.testing.expectError(error.GraphConstraintAlreadyExists, Storage.create(&txn, state.domain, 1));
    try Storage.save(&txn, state);
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.begin(&txn, state.domain, 1, 0, testAttempt(1)));
    try std.testing.expect((try Storage.load(&txn, state.domain)).pending == null);
    try Contributions.saveActivationCertificate(&txn, state.domain, null);
    const token = (try Storage.begin(&txn, state.domain, 1, 0, testAttempt(1))).reserved;
    const alloc = std.testing.allocator;
    const changes: []const Storage.validation.Change = &.{.{ .source = "a", .target = "b", .present = true }};
    const membership: []const Membership.Update = &.{.{ .edge = changes[0], .owners = 2 }};
    var budget: Storage.validation.Budget = .{ .clock = .{ .context = &txn, .now = Txn.now } };
    var witness: Storage.validation.Witness = .{};
    try std.testing.expectError(error.GraphConstraintNotValidated, Storage.accept(alloc, &txn, token, changes, membership));
    try Storage.validate(alloc, &txn, token, changes, membership, &budget, &witness);
    try std.testing.expectError(error.GraphConstraintNotValidated, Storage.requireAccepted(&txn, state.domain, 0, token.attempt));
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Storage.accept(alloc, &txn, token, changes, &.{}));
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Storage.accept(alloc, &txn, token, &.{}, &.{}));
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Storage.validate(alloc, &txn, token, &.{}, &.{}, &budget, &witness));
    try Storage.takeover(&txn, state.domain, 1, 2);
    try std.testing.expectError(error.GraphConstraintOwnerChanged, Storage.accept(alloc, &txn, token, changes, membership));
    const recovered = try Storage.load(&txn, state.domain);
    const current = (try recovered.recoveryToken(2)).?;
    const receipt = try Storage.accept(alloc, &txn, current, changes, membership);
    try std.testing.expectEqualDeep(receipt, try Storage.accept(alloc, &txn, current, changes, membership));
    try std.testing.expectEqualDeep(receipt, try Storage.requireAccepted(&txn, state.domain, 0, token.attempt));
    try std.testing.expectError(error.GraphConstraintRevisionChanged, Storage.requireAccepted(&txn, state.domain, 1, token.attempt));
    var another_transaction = token.attempt;
    another_transaction.transaction[0] ^= 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Storage.requireAccepted(&txn, state.domain, 0, another_transaction));
    try std.testing.expectEqual(@as(usize, 1), txn.edges);
    try std.testing.expectEqual(@as(u64, 2), txn.owners);
    try std.testing.expectEqualDeep(receipt, (try Storage.begin(&txn, state.domain, 2, 0, testAttempt(1))).terminal);
    var conflicting = testAttempt(1);
    conflicting.candidate = @splat(2);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Storage.begin(&txn, state.domain, 2, 1, conflicting));
    txn.receipt.?[0] ^= 1;
    try std.testing.expectError(error.InvalidDagAuthority, Storage.begin(&txn, state.domain, 2, 1, testAttempt(1)));
}

/// Accepted endpoint membership in the authority's ordered store. The caller
/// reconciles contributor identities before producing these endpoint changes.
pub const Adjacency = struct {
    const validation = @import("dag_validation.zig");
    const prefix = "\x00\x00__metadata__:dag-adjacency:";
    const A = std.mem.Allocator;

    fn sourcePrefix(alloc: A, id: Digest, source: []const u8) ![]u8 {
        if (source.len > std.math.maxInt(u32)) return error.GraphConstraintCapacity;
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(source.len), .big);
        return std.mem.concat(alloc, u8, &.{ prefix, &id, &length, source });
    }

    pub fn stage(alloc: A, txn: anytype, id: Digest, changes: []const validation.Change) !void {
        for (changes) |change| {
            const source = try sourcePrefix(alloc, id, change.source);
            defer alloc.free(source);
            const key = try std.mem.concat(alloc, u8, &.{ source, change.target });
            defer alloc.free(key);
            if (change.present) {
                try txn.put(key, "");
            } else {
                txn.delete(key) catch |err| if (err != error.NotFound) return err;
            }
        }
    }

    pub fn Reader(comptime Txn: type) type {
        return struct {
            txn: Txn,
            domain_id: Digest,

            pub fn next(self: @This(), alloc: A, source: []const u8, after: ?[]const u8, budget: *validation.Budget) !?validation.Row {
                try budget.consume(.requests, 1);
                const source_prefix = try sourcePrefix(alloc, self.domain_id, source);
                var cursor = try self.txn.openCursor();
                defer cursor.close();
                var row = try cursor.seekAtOrAfter(after orelse source_prefix);
                if (after) |previous| {
                    if (row) |entry| {
                        if (std.mem.eql(u8, previous, entry.key)) row = try cursor.next();
                    }
                }
                const entry = row orelse return null;
                if (!std.mem.startsWith(u8, entry.key, source_prefix)) return null;
                const owned = try alloc.dupe(u8, entry.key);
                return .{ .key = owned, .target = owned[source_prefix.len..] };
            }
        };
    }
};

/// Reduces effective contributor changes to boolean adjacency. Source
/// precedence must already have been applied within each logical contribution.
/// Input is ordered by endpoint, with all changes for an endpoint contiguous.
pub const Membership = struct {
    const validation = @import("dag_validation.zig");
    const prefix = "\x00\x00__metadata__:dag-members:";
    const A = std.mem.Allocator;

    pub const Update = struct {
        edge: validation.Change,
        owners: u64,
    };

    fn key(alloc: A, id: Digest, edge: validation.Change) ![]u8 {
        const encoded = try Adjacency.sourcePrefix(alloc, id, edge.source);
        defer alloc.free(encoded);
        return std.mem.concat(alloc, u8, &.{ prefix, encoded[Adjacency.prefix.len..], edge.target });
    }

    fn read(txn: anytype, storage_key: []const u8) !u64 {
        const raw = txn.get(storage_key) catch |err| {
            if (err == error.NotFound) return 0;
            return err;
        };
        if (raw.len != 8) return error.InvalidDagAuthority;
        const count = std.mem.readInt(u64, raw[0..8], .little);
        if (count == 0) return error.InvalidDagAuthority;
        return count;
    }

    fn order(a: validation.Change, b: validation.Change) std.math.Order {
        const source_order = std.mem.order(u8, a.source, b.source);
        if (source_order != .eq) return source_order;
        return std.mem.order(u8, a.target, b.target);
    }

    /// Caller owns both arrays and may reuse them across retries. The capacity
    /// needed for each is at most the number of contributor changes.
    pub fn reconcile(
        alloc: A,
        txn: anytype,
        id: Digest,
        input: []const validation.Change,
        updates: []Update,
        adjacency: []validation.Change,
        budget: *validation.Budget,
    ) !struct { updates: usize, adjacency: usize } {
        if (updates.len < input.len or adjacency.len < input.len) return error.GraphConstraintCapacity;
        var update_count: usize = 0;
        var adjacency_count: usize = 0;
        var index: usize = 0;
        while (index < input.len) {
            const edge = input[index];
            var added: u64 = 0;
            var removed: u64 = 0;
            while (index < input.len and order(edge, input[index]) == .eq) : (index += 1) {
                try budget.consume(.edges, 1);
                try budget.consume(.bytes, edge.source.len);
                try budget.consume(.bytes, edge.target.len);
                if (input[index].present) added += 1 else removed += 1;
            }
            if (index < input.len and order(edge, input[index]) != .lt) return error.InvalidDagMutation;
            try budget.consume(.requests, 1);
            const storage_key = try key(alloc, id, edge);
            defer alloc.free(storage_key);
            const before = try read(txn, storage_key);
            try budget.checkpoint();
            if (removed > before) return error.InvalidDagMutation;
            const after = std.math.add(u64, before - removed, added) catch return error.GraphConstraintCapacity;
            if (before == after) continue;
            const change: validation.Change = .{ .source = edge.source, .target = edge.target, .present = after != 0 };
            updates[update_count] = .{ .edge = change, .owners = after };
            update_count += 1;
            if ((before != 0) != change.present) {
                adjacency[adjacency_count] = change;
                adjacency_count += 1;
            }
        }
        return .{ .updates = update_count, .adjacency = adjacency_count };
    }

    /// Stage alongside the validated adjacency and the new owner manifests.
    pub fn stage(alloc: A, txn: anytype, id: Digest, updates: []const Update) !void {
        for (updates) |update| {
            const storage_key = try key(alloc, id, update.edge);
            defer alloc.free(storage_key);
            if (update.owners == 0) {
                try txn.delete(storage_key);
            } else {
                var raw: [8]u8 = undefined;
                std.mem.writeInt(u64, &raw, update.owners, .little);
                try txn.put(storage_key, &raw);
            }
        }
    }
};

/// Complete replacements for effective logical contributions. The producer
/// chooses a stable owner identity after applying source precedence.
pub const Contributions = struct {
    const validation = @import("dag_validation.zig");
    const A = std.mem.Allocator;
    const prefix = "\x00\x00__metadata__:dag-contribution:";
    const activation_prefix = "\x00\x00__metadata__:dag-activation:";

    pub const Replacement = struct {
        owner: Digest,
        source: []const u8,
        targets: []const []const u8,
    };

    fn key(alloc: A, id: Digest, replacement: Replacement) ![]u8 {
        return std.mem.concat(alloc, u8, &.{ prefix, &id, &replacement.owner, replacement.source });
    }

    pub fn matchesReplacement(alloc: A, txn: anytype, id: Digest, replacement: Replacement) !bool {
        const storage_key = try key(alloc, id, replacement);
        defer alloc.free(storage_key);
        var stored: []const u8 = txn.get(storage_key) catch |err| blk: {
            if (err != error.NotFound) return err;
            break :blk "";
        };
        for (replacement.targets) |target| {
            const current = (try takeTarget(&stored)) orelse return false;
            if (!std.mem.eql(u8, current, target)) return false;
        }
        return stored.len == 0;
    }

    /// Bind complete replacements and the caller's pinned producer versions
    /// to the attempt. Replacements are ordered by owner and then source.
    pub fn candidate(versions: Digest, replacements: []const Replacement) Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-contribution-replacements/v1");
        hash.update(&versions);
        for (replacements) |replacement| {
            hash.update(&replacement.owner);
            hashBytes(&hash, replacement.source);
            var count: [8]u8 = undefined;
            std.mem.writeInt(u64, &count, replacement.targets.len, .little);
            hash.update(&count);
            for (replacement.targets) |target| hashBytes(&hash, target);
        }
        return hash.finalResult();
    }

    fn hashBytes(hash: *std.crypto.hash.sha2.Sha256, bytes: []const u8) void {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, bytes.len, .little);
        hash.update(&length);
        hash.update(bytes);
    }

    const Plan = struct {
        adjacency: []const validation.Change,
        membership: []const Membership.Update,
    };

    fn plan(alloc: A, txn: anytype, id: Digest, replacements: []const Replacement, mode: enum { activation, mutation }, budget: *validation.Budget) !Plan {
        var changes: std.ArrayList(validation.Change) = .empty;
        var previous: ?Replacement = null;
        for (replacements) |replacement| {
            if (previous) |prior| {
                const owner_order = std.mem.order(u8, &prior.owner, &replacement.owner);
                if (owner_order == .gt or (owner_order == .eq and
                    std.mem.order(u8, prior.source, replacement.source) != .lt)) return error.InvalidDagMutation;
            }
            previous = replacement;
            try budget.consume(.requests, 1);
            try budget.consume(.bytes, replacement.source.len);
            var last: ?[]const u8 = null;
            for (replacement.targets) |target| {
                if (last) |prior| if (std.mem.order(u8, prior, target) != .lt) return error.InvalidDagMutation;
                last = target;
                try budget.consume(.edges, 1);
                try budget.consume(.bytes, target.len);
            }
            const storage_key = try key(alloc, id, replacement);
            defer alloc.free(storage_key);
            if (mode == .activation and replacement.targets.len == 0) return error.InvalidDagMutation;
            const existing: ?[]const u8 = txn.get(storage_key) catch |err| blk: {
                if (err != error.NotFound) return err;
                break :blk null;
            };
            if (mode == .activation and existing != null) return error.InvalidDagMutation;
            const stored = existing orelse "";
            try budget.consume(.bytes, stored.len);
            // Storage values may be invalidated by subsequent reads.
            var remaining: []const u8 = try alloc.dupe(u8, stored);
            var old = try takeTarget(&remaining);
            var next: usize = 0;
            while (old != null or next < replacement.targets.len) {
                try budget.checkpoint();
                const order: std.math.Order = if (old == null) .gt else if (next == replacement.targets.len) .lt else std.mem.order(u8, old.?, replacement.targets[next]);
                if (order != .eq) {
                    try budget.consume(.edges, 1);
                    try changes.append(alloc, .{
                        .source = replacement.source,
                        .target = if (order == .lt) old.? else replacement.targets[next],
                        .present = order == .gt,
                    });
                }
                if (order != .gt) {
                    const prior = old.?;
                    old = try takeTarget(&remaining);
                    if (old) |target| if (std.mem.order(u8, prior, target) != .lt) return error.InvalidDagAuthority;
                }
                if (order != .lt) next += 1;
            }
        }

        stable_sort.sort(validation.Change, changes.items, {}, struct {
            fn lessThan(_: void, a: validation.Change, b: validation.Change) bool {
                return Membership.order(a, b) == .lt;
            }
        }.lessThan);
        const membership = try alloc.alloc(Membership.Update, changes.items.len);
        const adjacency = try alloc.alloc(validation.Change, changes.items.len);
        const counts = try Membership.reconcile(alloc, txn, id, changes.items, membership, adjacency, budget);
        return .{ .adjacency = adjacency[0..counts.adjacency], .membership = membership[0..counts.updates] };
    }

    fn takeTarget(remaining: *[]const u8) !?[]const u8 {
        if (remaining.*.len == 0) return null;
        if (remaining.*.len < 4) return error.InvalidDagAuthority;
        const len = std.mem.readInt(u32, remaining.*[0..4], .big);
        remaining.* = remaining.*[4..];
        if (len > remaining.*.len) return error.InvalidDagAuthority;
        const target = remaining.*[0..len];
        remaining.* = remaining.*[len..];
        return target;
    }

    fn activationKey(id: Digest) [activation_prefix.len + @sizeOf(Digest)]u8 {
        return activation_prefix.* ++ id;
    }

    fn activationState(txn: anytype, id: Digest, epoch: u64) !State {
        const state = Storage.load(txn, id) catch |err| {
            if (err == error.NotFound) return error.GraphConstraintNotReady;
            return err;
        };
        if (state.owner_epoch != epoch) return error.GraphConstraintOwnerChanged;
        if (state.phase != .validating or state.revision != 0) return error.GraphConstraintNotReady;
        return state;
    }

    /// Persist the scanner's source snapshot before fetching its first page.
    /// The catalog must hold the corresponding source-write fence.
    pub fn beginActivation(txn: anytype, id: Digest, epoch: u64, snapshot: Digest) !void {
        _ = try activationState(txn, id, epoch);
        try SourceFence.requireSnapshot(txn, snapshot);
        if (try readActivationProgress(txn, id)) |progress| {
            if (!std.mem.eql(u8, &progress.snapshot, &snapshot)) return error.GraphConstraintRevisionChanged;
            return;
        }
        try Storage.requireEmptyLedger(txn, id);
        try txn.put(&activationKey(id), &snapshot);
    }

    const activation_root_count_prefix = "\x00\x00__metadata__:dag-activation-root-count:";

    fn activationRootCount(txn: anytype, id: Digest) !?u32 {
        const count_key = activation_root_count_prefix.* ++ id;
        const bytes = txn.get(&count_key) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (bytes.len != 4) return error.InvalidDagAuthority;
        const count = std.mem.readInt(u32, bytes[0..4], .big);
        if (count == 0) return error.InvalidDagAuthority;
        return count;
    }

    fn pinActivationRootCount(txn: anytype, id: Digest, count: u32) !void {
        if (try activationRootCount(txn, id)) |current| {
            if (current != count) return error.GraphConstraintRevisionChanged;
            return;
        }
        var bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &bytes, count, .big);
        try txn.put(&(activation_root_count_prefix.* ++ id), &bytes);
    }

    // A new cut may reuse an uncertified domain after the old attempt released
    // its fences. Delete only unpublished scan rows in bounded transactions.
    // Seeking the first remaining key makes every cleanup page restartable.
    fn clearSupersededPage(alloc: A, txn: anytype, id: Digest, epoch: u64, snapshot: Digest) !bool {
        const prior = (try readActivationProgress(txn, id)) orelse return true;
        if (std.meta.eql(prior.snapshot, snapshot)) return true;
        _ = try activationState(txn, id, epoch);
        try SourceFence.requireSnapshot(txn, snapshot);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var removals: std.ArrayList([]const u8) = .empty;
        var bytes: usize = 0;
        {
            const Handle = @typeInfo(@TypeOf(txn)).pointer.child;
            var cursor = if (comptime @hasDecl(Handle, "openPhysicalCursorAdapter")) try txn.openPhysicalCursorAdapter() else try txn.openCursor();
            defer cursor.close();
            outer: for ([_][]const u8{ Adjacency.prefix, Membership.prefix, prefix }) |family| {
                const scoped = try std.mem.concat(a, u8, &.{ family, &id });
                var row = try cursor.seekAtOrAfter(scoped);
                while (row) |item| : (row = try cursor.next()) {
                    if (!std.mem.startsWith(u8, item.key, scoped)) break;
                    if (item.key.len > 512 * 1024) return error.GraphConstraintCapacity;
                    if (removals.items.len >= 128 or bytes + item.key.len > 512 * 1024) break :outer;
                    try removals.append(a, try a.dupe(u8, item.key));
                    bytes += item.key.len;
                }
            }
        }
        for (removals.items) |row_key| try txn.delete(row_key);
        if (removals.items.len != 0) return false;
        try txn.delete(&activationKey(id));
        txn.delete(&(activation_root_count_prefix.* ++ id)) catch |err| if (err != error.NotFound) return err;
        return true;
    }

    pub fn activationSnapshot(txn: anytype, id: Digest, epoch: u64) !?Digest {
        _ = try activationState(txn, id, epoch);
        const progress = (try readActivationProgress(txn, id)) orelse return null;
        return progress.snapshot;
    }

    /// The catalog must fence writes and pin the authoritative contribution
    /// snapshot before invoking this function. The scanner supplies a strictly
    /// increasing cursor in source order, including the root order for multi-root
    /// scans. Contribution identities need only be sorted within the page.
    pub fn seedActivationPage(
        alloc: A,
        txn: anytype,
        id: Digest,
        epoch: u64,
        snapshot: Digest,
        expected_after: ?[]const u8,
        next: []const u8,
        replacements: []const Replacement,
        budget: *validation.Budget,
        witness: *validation.Witness,
    ) !void {
        _ = try activationState(txn, id, epoch);
        try SourceFence.requireSnapshot(txn, snapshot);
        try requireActivationCursor(txn, id, snapshot, expected_after);
        if (next.len == 0) return error.InvalidDagMutation;
        if (expected_after) |after| {
            if (std.mem.order(u8, after, next) != .lt) return error.InvalidDagMutation;
            try budget.consume(.bytes, after.len);
        }
        try budget.consume(.bytes, next.len);
        var memory: validation.Memory = .{ .parent = alloc, .budget = budget };
        seedPage(memory.allocator(), txn, id, snapshot, next, replacements, budget, witness) catch |err| {
            if (err == error.OutOfMemory and memory.denied) {
                budget.exhausted = .memory;
                return error.GraphConstraintCapacity;
            }
            return err;
        };
    }

    fn seedPage(alloc: A, txn: anytype, id: Digest, snapshot: Digest, next: []const u8, replacements: []const Replacement, budget: *validation.Budget, witness: *validation.Witness) !void {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const delta = try plan(arena.allocator(), txn, id, replacements, .activation, budget);
        const reader: Adjacency.Reader(@TypeOf(txn)) = .{ .txn = txn, .domain_id = id };
        try validation.validate(alloc, reader, delta.adjacency, budget, witness);
        try Adjacency.stage(alloc, txn, id, delta.adjacency);
        try Membership.stage(alloc, txn, id, delta.membership);
        try stageManifests(alloc, txn, id, replacements);
        const progress = try std.mem.concat(alloc, u8, &.{ &snapshot, next });
        defer alloc.free(progress);
        try txn.put(&activationKey(id), progress);
    }

    pub const ScanCheckpoint = struct {
        domain: Digest,
        fence: SourceFence,
        root_count: ?u32,
        owner_epoch: u64,
        /// Owned by the caller. Null means the scan is pinned before its first page.
        after: ?[]u8,

        pub fn deinit(self: ScanCheckpoint, alloc: A) void {
            if (self.after) |after| alloc.free(after);
        }
    };

    /// Recover the checkpoint under the full activation attempt identity and
    /// one storage snapshot. A held fence without scan progress returns null.
    pub fn scanCheckpoint(alloc: A, txn: anytype, id: Digest, fence: SourceFence) !?ScanCheckpoint {
        const current = (try SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
        if (!std.meta.eql(current, fence)) return error.GraphConstraintAttemptConflict;
        const state = Storage.load(txn, id) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (state.phase != .validating or state.revision != 0) return error.GraphConstraintNotReady;
        const root_count = try activationRootCount(txn, id);
        const progress = (try readActivationProgress(txn, id)) orelse return null;
        if (!std.mem.eql(u8, &progress.snapshot, &fence.snapshot)) return null;
        return .{
            .domain = id,
            .fence = current,
            .root_count = root_count,
            .owner_epoch = state.owner_epoch,
            .after = if (progress.after) |after| try alloc.dupe(u8, after) else null,
        };
    }

    /// Load the persisted cursor for the pinned snapshot when resuming work.
    pub fn activationCursor(alloc: A, txn: anytype, id: Digest, epoch: u64, snapshot: Digest) !?[]u8 {
        _ = try activationState(txn, id, epoch);
        const progress = (try readActivationProgress(txn, id)) orelse return null;
        if (!std.mem.eql(u8, &progress.snapshot, &snapshot)) return error.GraphConstraintRevisionChanged;
        const after = progress.after orelse return null;
        return try alloc.dupe(u8, after);
    }

    const ActivationProgress = struct { snapshot: Digest, after: ?[]const u8 };

    fn readActivationProgress(txn: anytype, id: Digest) !?ActivationProgress {
        const raw = txn.get(&activationKey(id)) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        const width = @sizeOf(Digest);
        if (raw.len < width) return error.InvalidDagAuthority;
        return .{ .snapshot = raw[0..width].*, .after = if (raw.len == width) null else raw[width..] };
    }

    fn requireActivationCursor(txn: anytype, id: Digest, snapshot: Digest, expected_after: ?[]const u8) !void {
        const progress = (try readActivationProgress(txn, id)) orelse return error.GraphConstraintNotReady;
        if (!std.mem.eql(u8, &progress.snapshot, &snapshot)) return error.GraphConstraintRevisionChanged;
        if ((progress.after == null) != (expected_after == null)) return error.GraphConstraintRevisionChanged;
        if (progress.after) |after| {
            if (!std.mem.eql(u8, after, expected_after.?)) return error.GraphConstraintRevisionChanged;
        }
    }

    const ActivationProof = struct { snapshot: Digest, after: []const u8 };
    const certificate_prefix = "\x00\x00__metadata__:dag-activation-certificate:";

    fn activationCertificateKey(id: Digest) [certificate_prefix.len + @sizeOf(Digest)]u8 {
        return certificate_prefix.* ++ id;
    }

    fn activationCertificate(id: Digest, proof: ?ActivationProof) [33]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-activation-certificate/v1");
        hash.update(&id);
        const kind: u8 = if (proof != null) 1 else 0;
        hash.update(&.{kind});
        if (proof) |value| {
            hash.update(&value.snapshot);
            hashBytes(&hash, value.after);
        }
        return [1]u8{kind} ++ hash.finalResult();
    }

    fn saveActivationCertificate(txn: anytype, id: Digest, proof: ?ActivationProof) !void {
        try txn.put(&activationCertificateKey(id), &activationCertificate(id, proof));
    }

    fn readActivationCertificate(txn: anytype, id: Digest) ![33]u8 {
        const raw = txn.get(&activationCertificateKey(id)) catch |err| {
            if (err == error.NotFound) return error.GraphConstraintNotReady;
            return err;
        };
        if (raw.len != 33 or raw[0] > 1) return error.InvalidDagAuthority;
        return raw[0..33].*;
    }

    fn requireActivationCertificate(txn: anytype, id: Digest, proof: ?ActivationProof) !void {
        const raw = try readActivationCertificate(txn, id);
        if (!std.mem.eql(u8, &raw, &activationCertificate(id, proof))) return error.GraphConstraintRevisionChanged;
    }

    /// Call only after the fenced snapshot reader has certified end of input
    /// at this exact cursor. An empty cursor certifies a pinned empty scan.
    /// Publish the catalog's enforcing state in the same
    /// transaction or through its authoritative terminal decision.
    pub fn finishActivation(txn: anytype, id: Digest, epoch: u64, snapshot: Digest, after: []const u8) !void {
        var state = try Storage.load(txn, id);
        if (state.owner_epoch != epoch) return error.GraphConstraintOwnerChanged;
        const proof: ActivationProof = .{ .snapshot = snapshot, .after = after };
        if (state.phase == .active) return requireActivationCertificate(txn, id, proof);
        if (state.phase != .validating or state.revision != 0) return error.GraphConstraintNotReady;
        try SourceFence.requireSnapshot(txn, snapshot);
        try requireActivationCursor(txn, id, snapshot, if (after.len == 0) null else after);
        if (try activationRootCount(txn, id)) |count| {
            const position = ScanPosition.decode(after) catch return error.GraphConstraintNotReady;
            if (position.after != null or position.root != count - 1) return error.GraphConstraintNotReady;
            try txn.delete(&(activation_root_count_prefix.* ++ id));
        }
        try saveActivationCertificate(txn, id, proof);
        try txn.delete(&activationKey(id));
        state.phase = .active;
        try Storage.save(txn, state);
    }

    /// Stage the participant's vote in the reserved snapshot.
    pub fn prepare(alloc: A, txn: anytype, token: Token, versions: Digest, replacements: []const Replacement, budget: *validation.Budget, witness: *validation.Witness) !void {
        _ = try validateReplacements(alloc, txn, token, versions, replacements, budget, witness, .validate_only);
    }

    /// Validate and install one exact delta in the same writer snapshot.
    pub fn prepareAndAccept(alloc: A, txn: anytype, token: Token, versions: Digest, replacements: []const Replacement, budget: *validation.Budget, witness: *validation.Witness) !Receipt {
        return (try validateReplacements(alloc, txn, token, versions, replacements, budget, witness, .accept)).?;
    }

    fn validateReplacements(alloc: A, txn: anytype, token: Token, versions: Digest, replacements: []const Replacement, budget: *validation.Budget, witness: *validation.Witness, comptime action: enum { validate_only, prepare_packet, accept }) !?Receipt {
        var memory: validation.Memory = .{ .parent = alloc, .budget = budget };
        const bounded = memory.allocator();
        var arena = std.heap.ArenaAllocator.init(bounded);
        defer arena.deinit();
        const delta = plan(arena.allocator(), txn, token.domain, replacements, .mutation, budget) catch |err| {
            if (err == error.OutOfMemory and memory.denied) {
                budget.exhausted = .memory;
                return error.GraphConstraintCapacity;
            }
            return err;
        };
        try requireCandidate(token, versions, replacements);
        Storage.validate(bounded, txn, token, delta.adjacency, delta.membership, budget, witness) catch |err| {
            if (err == error.OutOfMemory and memory.denied) {
                budget.exhausted = .memory;
                return error.GraphConstraintCapacity;
            }
            return err;
        };
        if (action == .prepare_packet) {
            TransactionParticipant.stagePacket(bounded, txn, token.domain, versions, replacements, delta, budget) catch |err| {
                if (err == error.OutOfMemory and memory.denied) {
                    budget.exhausted = .memory;
                    return error.GraphConstraintCapacity;
                }
                return err;
            };
        }
        if (action != .accept) return null;
        const receipt = try Storage.accept(alloc, txn, token, delta.adjacency, delta.membership);
        try stageManifests(alloc, txn, token.domain, replacements);
        return receipt;
    }

    fn stageManifests(alloc: A, txn: anytype, id: Digest, replacements: []const Replacement) !void {
        for (replacements) |replacement| {
            const storage_key = try key(alloc, id, replacement);
            defer alloc.free(storage_key);
            if (replacement.targets.len == 0) {
                txn.delete(storage_key) catch |err| if (err != error.NotFound) return err;
                continue;
            }
            var encoded: std.ArrayList(u8) = .empty;
            defer encoded.deinit(alloc);
            for (replacement.targets) |target| {
                const len = std.math.cast(u32, target.len) orelse return error.GraphConstraintCapacity;
                var header: [4]u8 = undefined;
                std.mem.writeInt(u32, &header, len, .big);
                try encoded.appendSlice(alloc, &header);
                try encoded.appendSlice(alloc, target);
            }
            try txn.put(storage_key, encoded.items);
        }
    }

    fn requireCandidate(token: Token, versions: Digest, replacements: []const Replacement) !void {
        const digest = candidate(versions, replacements);
        if (!std.mem.eql(u8, &digest, &token.attempt.candidate)) return error.GraphConstraintAttemptConflict;
    }
};

/// Durable prepare payload for an authority participant. Resolution reads
/// this packet after failover and uses the current owner's recovery token.
pub const TransactionParticipant = struct {
    const validation = @import("dag_validation.zig");
    const A = std.mem.Allocator;
    const prefix = "\x00\x00__metadata__:dag-prepared:";
    const magic = "DAGP\x02";
    const max_packet_bytes = 64 * 1024 * 1024;

    pub const accepted_prefix = "\x00\x00__metadata__:dag-accepted-vote:";

    fn acceptedKey(transaction: TransactionId, domain_id: Digest) [accepted_prefix.len + 16 + 32]u8 {
        return accepted_prefix.* ++ transaction ++ domain_id;
    }

    pub const AcceptedVote = struct {
        receipt: Receipt,
        epoch: u64,
        base_revision: u64,
        versions: Digest,
        replacements: []const Contributions.Replacement,
    };

    /// Recover the original candidate and replacements after authority
    /// resolution has retired the temporary reservation.
    pub fn readAcceptedVote(scratch: A, txn: anytype, transaction: TransactionId, domain_id: Digest) !?AcceptedVote {
        return readAcceptedVoteBounded(scratch, txn, transaction, domain_id, max_packet_bytes + 80);
    }

    pub fn readAcceptedVoteBounded(scratch: A, txn: anytype, transaction: TransactionId, domain_id: Digest, limit: usize) !?AcceptedVote {
        const raw = (try readAcceptedPacketBounded(scratch, txn, transaction, domain_id, limit)) orelse return null;
        return try decodeAcceptedPacket(scratch, transaction, domain_id, raw);
    }

    // A per-domain archive adds epoch, revision, attempt and producer versions
    // plus the replacement count to its length-delimited replacements.
    pub const accepted_header_bytes = 8 + 8 + 32 + 32 + 32 + 4;
    pub const max_accepted_bytes = max_packet_bytes + 80;

    // Routing identities are independently checked by the receiver. These
    // 48 bytes end on a base64 boundary, so the archive needs no second copy.
    pub const evidence_identity_bytes = @sizeOf(TransactionId) + @sizeOf(Digest);

    pub fn encodeAcceptedEvidence(a: A, transaction: TransactionId, domain_id: Digest, packet: []const u8) ![]const u8 {
        const encoder = std.base64.standard.Encoder;
        const identity = transaction ++ domain_id;
        const offset = encoder.calcSize(identity.len);
        const encoded = try a.alloc(u8, offset + encoder.calcSize(packet.len));
        _ = encoder.encode(encoded[0..offset], &identity);
        _ = encoder.encode(encoded[offset..], packet);
        return encoded;
    }

    pub fn decodeAcceptedEvidence(scratch: A, transaction: TransactionId, domain_id: Digest, encoded: []const u8, remaining_bytes: *usize) !AcceptedVote {
        const decoder = std.base64.standard.Decoder;
        const size = try decoder.calcSizeForSlice(encoded);
        if (size < evidence_identity_bytes) return error.InvalidDagAuthority;
        const payload_size = size - evidence_identity_bytes;
        if (payload_size > remaining_bytes.* or payload_size > max_accepted_bytes) return error.GraphConstraintCapacity;
        const raw = try scratch.alloc(u8, size);
        try decoder.decode(raw, encoded);
        const expected = transaction ++ domain_id;
        if (!std.mem.eql(u8, raw[0..evidence_identity_bytes], &expected)) return error.GraphConstraintAttemptConflict;
        const vote = try decodeAcceptedPacket(scratch, transaction, domain_id, raw[evidence_identity_bytes..]);
        remaining_bytes.* -= payload_size;
        return vote;
    }

    pub fn readAcceptedPacketBounded(scratch: A, txn: anytype, transaction: TransactionId, domain_id: Digest, limit: usize) !?[]const u8 {
        const raw = txn.get(&acceptedKey(transaction, domain_id)) catch |err| if (err == error.NotFound) return null else return err;
        if (raw.len > max_accepted_bytes or raw.len < accepted_header_bytes) return error.InvalidDagAuthority;
        if (raw.len > limit) return error.GraphConstraintCapacity;
        // The receipt lookup can invalidate a borrowed storage value.
        const owned = try scratch.dupe(u8, raw);
        errdefer scratch.free(owned);
        _ = try Storage.requireAccepted(txn, domain_id, std.mem.readInt(u64, owned[8..16], .big), .{
            .transaction = transaction,
            .id = owned[16..48].*,
            .candidate = owned[48..80].*,
        });
        return owned;
    }

    /// The trusted authority read checked the durable receipt in the same cut.
    /// Authenticate the archived replacement payload before using its evidence.
    pub fn decodeAcceptedPacket(scratch: A, transaction: TransactionId, domain_id: Digest, raw: []const u8) !AcceptedVote {
        if (raw.len > max_accepted_bytes) return error.InvalidDagAuthority;
        var packet: Packet = .{ .remaining = raw };
        const epoch = std.mem.readInt(u64, (try packet.take(8))[0..8], .big);
        const revision = std.mem.readInt(u64, (try packet.take(8))[0..8], .big);
        const attempt: Attempt = .{
            .transaction = transaction,
            .id = (try packet.take(32))[0..32].*,
            .candidate = (try packet.take(32))[0..32].*,
        };
        const versions = (try packet.take(32))[0..32].*;
        const replacements = try packet.decode(scratch);
        if (packet.remaining.len != 0 or epoch == 0) return error.InvalidDagAuthority;
        try Contributions.requireCandidate(.{ .domain = domain_id, .owner_epoch = epoch, .revision = revision, .attempt = attempt }, versions, replacements);
        const receipt: Receipt = .{
            .attempt = attempt,
            .domain = domain_id,
            .outcome = .accepted,
            .revision = std.math.add(u64, revision, 1) catch return error.GraphConstraintRevisionChanged,
        };
        return .{ .receipt = receipt, .epoch = epoch, .base_revision = revision, .versions = versions, .replacements = replacements };
    }

    fn stageAcceptedVote(alloc: A, txn: anytype, token: Token, payload: []const u8) !void {
        var header: [80]u8 = undefined;
        std.mem.writeInt(u64, header[0..8], token.owner_epoch, .big);
        std.mem.writeInt(u64, header[8..16], token.revision, .big);
        header[16..48].* = token.attempt.id;
        header[48..80].* = token.attempt.candidate;
        const record = try std.mem.concat(alloc, u8, &.{ &header, payload });
        defer alloc.free(record);
        try txn.put(&acceptedKey(token.attempt.transaction, token.domain), record);
    }

    fn key(domain_id: Digest) [prefix.len + 32]u8 {
        return prefix.* ++ domain_id;
    }

    pub fn prepare(
        alloc: A,
        txn: anytype,
        token: Token,
        versions: Digest,
        replacements: []const Contributions.Replacement,
        budget: *validation.Budget,
        witness: *validation.Witness,
    ) !void {
        witness.* = .{};
        _ = try Contributions.validateReplacements(alloc, txn, token, versions, replacements, budget, witness, .prepare_packet);
    }

    fn stagePacket(alloc: A, txn: anytype, domain_id: Digest, versions: Digest, replacements: []const Contributions.Replacement, delta: Contributions.Plan, budget: *validation.Budget) !void {
        const packet = try encode(alloc, versions, replacements, delta, budget);
        defer alloc.free(packet);
        try txn.put(&key(domain_id), packet);
    }

    /// The caller authenticates the durable coordinator decision and attaches
    /// its acknowledgement to the same write transaction. An unknown decision
    /// must leave the reservation untouched.
    pub fn resolve(alloc: A, txn: anytype, domain_id: Digest, epoch: u64, attempt: Attempt, outcome: Outcome) !Receipt {
        return resolveInternal(alloc, txn, domain_id, epoch, attempt, outcome, false);
    }

    pub fn resolveRetainingVote(alloc: A, txn: anytype, domain_id: Digest, epoch: u64, attempt: Attempt, outcome: Outcome) !Receipt {
        return resolveInternal(alloc, txn, domain_id, epoch, attempt, outcome, true);
    }

    fn resolveInternal(alloc: A, txn: anytype, domain_id: Digest, epoch: u64, attempt: Attempt, outcome: Outcome, retain_vote: bool) !Receipt {
        const state = try Storage.load(txn, domain_id);
        if (state.owner_epoch != epoch) return error.GraphConstraintOwnerChanged;
        if (!state.servesReceipts()) return error.GraphConstraintNotReady;
        if (try Storage.readReceipt(txn, domain_id, attempt)) |receipt| {
            if (receipt.outcome != outcome) return error.GraphConstraintAttemptConflict;
            return receipt;
        }
        const token = (try state.recoveryToken(epoch)) orelse return error.GraphConstraintAttemptConflict;
        if (!std.meta.eql(token.attempt, attempt)) return error.GraphConstraintAttemptConflict;
        const receipt = switch (outcome) {
            .accepted => blk: {
                if (!state.pending.?.validated) return error.GraphConstraintNotValidated;
                const raw = txn.get(&key(domain_id)) catch |err| {
                    if (err == error.NotFound) return error.GraphConstraintNotValidated;
                    return err;
                };
                if (raw.len > max_packet_bytes) return error.InvalidDagAuthority;
                var arena = std.heap.ArenaAllocator.init(alloc);
                defer arena.deinit();
                const scratch = arena.allocator();
                const owned_raw = try scratch.dupe(u8, raw);
                var packet: Packet = .{ .remaining = owned_raw };
                const header = try packet.take(magic.len);
                if (!std.mem.eql(u8, header, magic)) return error.InvalidDagAuthority;
                const versions = (try packet.take(32))[0..32].*;
                const replacements = try packet.decode(scratch);
                const vote_payload = owned_raw[magic.len .. owned_raw.len - packet.remaining.len];
                const delta = try packet.decodeDelta(scratch);
                try Contributions.requireCandidate(token, versions, replacements);
                if (retain_vote) try stageAcceptedVote(scratch, txn, token, vote_payload);
                const accepted = try Storage.accept(scratch, txn, token, delta.adjacency, delta.membership);
                try Contributions.stageManifests(scratch, txn, token.domain, replacements);
                break :blk accepted;
            },
            .aborted => try Storage.reject(txn, token, .aborted),
            .semantic_rejection => try Storage.reject(txn, token, .semantic_rejection),
        };
        txn.delete(&key(domain_id)) catch |err| if (err != error.NotFound) return err;
        return receipt;
    }

    fn append(packet: *std.ArrayList(u8), alloc: A, bytes: []const u8) !void {
        if (bytes.len > max_packet_bytes -| packet.items.len) return error.GraphConstraintCapacity;
        try packet.appendSlice(alloc, bytes);
    }

    fn appendCount(packet: *std.ArrayList(u8), alloc: A, count: usize) !void {
        var raw: [4]u8 = undefined;
        std.mem.writeInt(u32, &raw, std.math.cast(u32, count) orelse return error.GraphConstraintCapacity, .big);
        try append(packet, alloc, &raw);
    }

    fn appendBytes(packet: *std.ArrayList(u8), alloc: A, bytes: []const u8) !void {
        try appendCount(packet, alloc, bytes.len);
        try append(packet, alloc, bytes);
    }

    fn encode(alloc: A, versions: Digest, replacements: []const Contributions.Replacement, delta: Contributions.Plan, budget: *validation.Budget) ![]u8 {
        var packet: std.ArrayList(u8) = .empty;
        errdefer packet.deinit(alloc);
        try append(&packet, alloc, magic);
        try append(&packet, alloc, &versions);
        try appendCount(&packet, alloc, replacements.len);
        for (replacements) |replacement| {
            try budget.checkpoint();
            try append(&packet, alloc, &replacement.owner);
            try appendBytes(&packet, alloc, replacement.source);
            try appendCount(&packet, alloc, replacement.targets.len);
            for (replacement.targets) |target| {
                try budget.checkpoint();
                try appendBytes(&packet, alloc, target);
            }
        }
        try appendCount(&packet, alloc, delta.adjacency.len);
        for (delta.adjacency) |edge| {
            try budget.checkpoint();
            try appendEdge(&packet, alloc, edge);
        }
        try appendCount(&packet, alloc, delta.membership.len);
        for (delta.membership) |update| {
            try budget.checkpoint();
            try appendEdge(&packet, alloc, update.edge);
            var owners: [8]u8 = undefined;
            std.mem.writeInt(u64, &owners, update.owners, .big);
            try append(&packet, alloc, &owners);
        }
        return packet.toOwnedSlice(alloc);
    }

    fn appendEdge(packet: *std.ArrayList(u8), alloc: A, edge: validation.Change) !void {
        try appendBytes(packet, alloc, edge.source);
        try appendBytes(packet, alloc, edge.target);
        try append(packet, alloc, &.{@intFromBool(edge.present)});
    }

    const Packet = struct {
        remaining: []const u8,

        fn take(self: *Packet, len: usize) ![]const u8 {
            if (len > self.remaining.len) return error.InvalidDagAuthority;
            const raw = self.remaining[0..len];
            self.remaining = self.remaining[len..];
            return raw;
        }

        fn count(self: *Packet) !usize {
            return std.mem.readInt(u32, (try self.take(4))[0..4], .big);
        }

        fn bytes(self: *Packet) ![]const u8 {
            const size = try self.count();
            return self.take(size);
        }

        fn decode(self: *Packet, alloc: A) ![]Contributions.Replacement {
            const len = try self.count();
            if (len > self.remaining.len / 40) return error.InvalidDagAuthority;
            const replacements = try alloc.alloc(Contributions.Replacement, len);
            for (replacements) |*replacement| {
                const owner = (try self.take(32))[0..32].*;
                const source = try self.bytes();
                const target_count = try self.count();
                if (target_count > self.remaining.len / 4) return error.InvalidDagAuthority;
                const targets = try alloc.alloc([]const u8, target_count);
                for (targets) |*target| target.* = try self.bytes();
                replacement.* = .{ .owner = owner, .source = source, .targets = targets };
            }
            return replacements;
        }

        fn edge(self: *Packet) !validation.Change {
            const source = try self.bytes();
            const target = try self.bytes();
            const present = (try self.take(1))[0];
            if (present > 1) return error.InvalidDagAuthority;
            return .{ .source = source, .target = target, .present = present != 0 };
        }

        fn decodeDelta(self: *Packet, alloc: A) !Contributions.Plan {
            const adjacency_len = try self.count();
            if (adjacency_len > self.remaining.len / 9) return error.InvalidDagAuthority;
            const adjacency = try alloc.alloc(validation.Change, adjacency_len);
            for (adjacency) |*change| change.* = try self.edge();
            const membership_len = try self.count();
            if (membership_len > self.remaining.len / 17) return error.InvalidDagAuthority;
            const membership = try alloc.alloc(Membership.Update, membership_len);
            for (membership) |*update| {
                update.* = .{
                    .edge = try self.edge(),
                    .owners = std.mem.readInt(u64, (try self.take(8))[0..8], .big),
                };
            }
            if (self.remaining.len != 0) return error.InvalidDagAuthority;
            return .{ .adjacency = adjacency, .membership = membership };
        }
    };
};

test "DAG adjacency source prefixes distinguish arbitrary binary identifiers" {
    const alloc = std.testing.allocator;
    const first = try Adjacency.sourcePrefix(alloc, @splat(7), "a");
    defer alloc.free(first);
    const second = try Adjacency.sourcePrefix(alloc, @splat(7), "a\x00b");
    defer alloc.free(second);
    const other_domain = try Adjacency.sourcePrefix(alloc, @splat(8), "a");
    defer alloc.free(other_domain);
    try std.testing.expect(!std.mem.startsWith(u8, second, first));
    try std.testing.expect(!std.mem.eql(u8, first, other_domain));
}

test "DAG adjacency cursor stays inside its source and resumes strictly after a row" {
    const Txn = struct {
        const Entry = struct { key: []const u8 };
        keys: [3][]const u8,
        const Cursor = struct {
            keys: [3][]const u8,
            offset: usize = 0,
            fn close(_: *@This()) void {}
            fn next(self: *@This()) !?Entry {
                if (self.offset == self.keys.len) return null;
                const key = self.keys[self.offset];
                self.offset += 1;
                return .{ .key = key };
            }
            fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
                while (self.offset < self.keys.len and std.mem.order(u8, self.keys[self.offset], key) == .lt) self.offset += 1;
                return self.next();
            }
        };
        fn openCursor(self: *@This()) !Cursor {
            return .{ .keys = self.keys };
        }
    };
    const Clock = struct {
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const id: Digest = @splat(1);
    const a = try Adjacency.sourcePrefix(alloc, id, "a");
    const b = try Adjacency.sourcePrefix(alloc, id, "b");
    var txn: Txn = .{ .keys = .{
        try std.mem.concat(alloc, u8, &.{ a, "first" }),
        try std.mem.concat(alloc, u8, &.{ a, "second" }),
        try std.mem.concat(alloc, u8, &.{ b, "third" }),
    } };
    const reader: Adjacency.Reader(*Txn) = .{ .txn = &txn, .domain_id = id };
    var budget: Adjacency.validation.Budget = .{ .clock = .{ .context = &txn, .now = Clock.now } };
    const first = (try reader.next(alloc, "a", null, &budget)).?;
    const second = (try reader.next(alloc, "a", first.key, &budget)).?;
    try std.testing.expectEqualStrings("first", first.target);
    try std.testing.expectEqualStrings("second", second.target);
    try std.testing.expect(try reader.next(alloc, "a", second.key, &budget) == null);
    try std.testing.expectEqual(@as(usize, 3), budget.stats.requests);
}

test "DAG membership emits removal only after the final effective owner leaves" {
    const Txn = struct {
        count: ?[8]u8 = null,
        fn get(self: *@This(), _: []const u8) ![]const u8 {
            if (self.count) |*count| return count;
            return error.NotFound;
        }
        fn put(self: *@This(), _: []const u8, value: []const u8) !void {
            self.count = value[0..8].*;
        }
        fn delete(self: *@This(), _: []const u8) !void {
            self.count = null;
        }
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };
    const alloc = std.testing.allocator;
    const id: Digest = @splat(1);
    var txn: Txn = .{};
    var budget: Membership.validation.Budget = .{ .clock = .{ .now = Txn.now, .context = &txn } };
    const add: Membership.validation.Change = .{ .source = "a", .target = "b", .present = true };
    var remove = add;
    remove.present = false;
    var updates: [2]Membership.Update = undefined;
    var adjacency: [2]Membership.validation.Change = undefined;
    const first = try Membership.reconcile(alloc, &txn, id, &.{ add, add }, &updates, &adjacency, &budget);
    try std.testing.expectEqual(@as(usize, 1), first.adjacency);
    try std.testing.expect(adjacency[0].present);
    try Membership.stage(alloc, &txn, id, updates[0..first.updates]);
    const transfer = try Membership.reconcile(alloc, &txn, id, &.{ remove, add }, &updates, &adjacency, &budget);
    try std.testing.expectEqual(@as(usize, 0), transfer.updates);
    const second = try Membership.reconcile(alloc, &txn, id, &.{remove}, &updates, &adjacency, &budget);
    try std.testing.expectEqual(@as(usize, 0), second.adjacency);
    try Membership.stage(alloc, &txn, id, updates[0..second.updates]);
    const third = try Membership.reconcile(alloc, &txn, id, &.{remove}, &updates, &adjacency, &budget);
    try std.testing.expectEqual(@as(usize, 1), third.adjacency);
    try std.testing.expect(!adjacency[0].present);
    try Membership.stage(alloc, &txn, id, updates[0..third.updates]);
    try std.testing.expectError(error.InvalidDagMutation, Membership.reconcile(alloc, &txn, id, &.{remove}, &updates, &adjacency, &budget));
}

const LedgerTestTxn = struct {
    const alloc = std.testing.allocator;
    rows: std.StringHashMap([]const u8),

    fn get(self: *@This(), key: []const u8) ![]const u8 {
        return self.rows.get(key) orelse error.NotFound;
    }
    fn put(self: *@This(), key: []const u8, value: []const u8) !void {
        const stored = try alloc.dupe(u8, value);
        errdefer alloc.free(stored);
        const slot = try self.rows.getOrPut(key);
        if (slot.found_existing) {
            alloc.free(slot.value_ptr.*);
        } else {
            slot.key_ptr.* = alloc.dupe(u8, key) catch |err| {
                _ = self.rows.remove(key);
                return err;
            };
        }
        slot.value_ptr.* = stored;
    }
    fn delete(self: *@This(), key: []const u8) !void {
        const row = self.rows.fetchRemove(key) orelse return error.NotFound;
        alloc.free(row.key);
        alloc.free(row.value);
    }
    const Cursor = struct {
        const Entry = struct { key: []const u8, value: []const u8 };
        rows: *const std.StringHashMap([]const u8),
        current: ?[]const u8 = null,

        fn close(_: *@This()) void {}
        fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
            return self.seek(key, false);
        }
        fn next(self: *@This()) !?Entry {
            return self.seek(self.current orelse return null, true);
        }
        fn seek(self: *@This(), key: []const u8, exclusive: bool) ?Entry {
            var keys = self.rows.keyIterator();
            var best: ?[]const u8 = null;
            while (keys.next()) |item| {
                const order = std.mem.order(u8, item.*, key);
                if (order == .lt or (exclusive and order == .eq)) continue;
                if (best) |prior| if (std.mem.order(u8, prior, item.*) != .gt) continue;
                best = item.*;
            }
            self.current = best;
            const found = best orelse return null;
            return .{ .key = found, .value = self.rows.get(found).? };
        }
    };
    fn openCursor(self: *@This()) !Cursor {
        return .{ .rows = &self.rows };
    }
    fn deinit(self: *@This()) void {
        var rows = self.rows.iterator();
        while (rows.next()) |row| {
            alloc.free(row.key_ptr.*);
            alloc.free(row.value_ptr.*);
        }
        self.rows.deinit();
    }

    fn now(_: *anyopaque) u64 {
        return 0;
    }
};

test "DAG contribution acceptance persists full manifests and fences owner swaps" {
    const Txn = LedgerTestTxn;
    const alloc = std.testing.allocator;
    var txn: Txn = .{ .rows = .init(alloc) };
    defer txn.deinit();
    const id: Digest = @splat(1);
    const versions: Digest = @splat(7);
    const initial = [_]Contributions.Replacement{
        .{ .owner = @splat(1), .source = "a", .targets = &.{"b"} },
    };
    const transfer = [_]Contributions.Replacement{
        .{ .owner = @splat(1), .source = "a", .targets = &.{} },
        .{ .owner = @splat(2), .source = "a", .targets = &.{"b"} },
    };
    const remove = [_]Contributions.Replacement{
        .{ .owner = @splat(2), .source = "a", .targets = &.{} },
    };
    try Storage.create(&txn, id, 1);
    const edge = try std.mem.concat(alloc, u8, &.{ Adjacency.prefix, &id, "\x00\x00\x00\x01ab" });
    defer alloc.free(edge);
    try txn.put(edge, "");
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.activateNewIncarnation(&txn, id, 1));
    try txn.delete(edge);
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.requireActive(&txn, id));
    try Storage.activateNewIncarnation(&txn, id, 1);
    _ = try Storage.requireActive(&txn, id);
    var epoch: u64 = 1;
    for ([_][]const Contributions.Replacement{ &initial, &transfer, &remove }, 0..) |replacements, revision| {
        var attempt = testAttempt(@intCast(revision + 1));
        attempt.candidate = Contributions.candidate(versions, replacements);
        const token = (try Storage.begin(&txn, id, epoch, revision, attempt)).reserved;
        var budget: Contributions.validation.Budget = .{ .clock = .{ .now = Txn.now, .context = &txn } };
        var witness: Contributions.validation.Witness = .{};
        try TransactionParticipant.prepare(alloc, &txn, token, versions, replacements, &budget, &witness);
        if (revision == 0) {
            try Storage.takeover(&txn, id, epoch, epoch + 1);
            try std.testing.expectError(error.GraphConstraintOwnerChanged, TransactionParticipant.resolve(alloc, &txn, id, epoch, attempt, .accepted));
            epoch += 1;
            const persisted = txn.rows.get(&TransactionParticipant.key(id)).?;
            const writable: []u8 = @constCast(persisted);
            writable[0] ^= 1;
            try std.testing.expectError(error.InvalidDagAuthority, TransactionParticipant.resolve(alloc, &txn, id, epoch, attempt, .accepted));
            writable[0] ^= 1;
            writable[TransactionParticipant.magic.len] ^= 1; // producer versions are bound to the reserved candidate
            try std.testing.expectError(error.GraphConstraintAttemptConflict, TransactionParticipant.resolve(alloc, &txn, id, epoch, attempt, .accepted));
            writable[TransactionParticipant.magic.len] ^= 1;
            writable[writable.len - 1] ^= 1;
            try std.testing.expectError(error.GraphConstraintAttemptConflict, TransactionParticipant.resolve(alloc, &txn, id, epoch, attempt, .accepted));
            writable[writable.len - 1] ^= 1;
        } else if (revision == 1) {
            // A previously prepared v1 vote has no persisted delta.
            const persisted = txn.rows.get(&TransactionParticipant.key(id)).?;
            var packet: TransactionParticipant.Packet = .{ .remaining = persisted[TransactionParticipant.magic.len + 32 ..] };
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            _ = try packet.decode(scratch.allocator());
            const legacy = try scratch.allocator().dupe(u8, persisted[0 .. persisted.len - packet.remaining.len]);
            @memcpy(legacy[0..TransactionParticipant.magic.len], "DAGP\x01");
            const original = try scratch.allocator().dupe(u8, persisted);
            try txn.put(&TransactionParticipant.key(id), legacy);
            try std.testing.expectError(error.InvalidDagAuthority, TransactionParticipant.resolveRetainingVote(alloc, &txn, id, epoch, attempt, .accepted));
            try std.testing.expect((try Storage.readReceipt(&txn, id, attempt)) == null);
            try std.testing.expect(!txn.rows.contains(&TransactionParticipant.acceptedKey(attempt.transaction, id)));
            try txn.put(&TransactionParticipant.key(id), original);
        }
        const receipt = try TransactionParticipant.resolveRetainingVote(alloc, &txn, id, epoch, attempt, .accepted);
        {
            var evidence = std.heap.ArenaAllocator.init(alloc);
            defer evidence.deinit();
            const scratch = evidence.allocator();
            const archive = (try txn.get(&TransactionParticipant.acceptedKey(attempt.transaction, id))).len;
            try std.testing.expectError(error.GraphConstraintCapacity, TransactionParticipant.readAcceptedPacketBounded(scratch, &txn, attempt.transaction, id, archive - 1));
            const raw = (try TransactionParticipant.readAcceptedPacketBounded(scratch, &txn, attempt.transaction, id, archive)).?;
            const wire = try TransactionParticipant.encodeAcceptedEvidence(scratch, attempt.transaction, id, raw);
            var available = archive;
            try std.testing.expectError(error.GraphConstraintAttemptConflict, TransactionParticipant.decodeAcceptedEvidence(scratch, @splat(99), id, wire, &available));
            try std.testing.expectError(error.GraphConstraintAttemptConflict, TransactionParticipant.decodeAcceptedEvidence(scratch, attempt.transaction, @splat(99), wire, &available));
            const recovered = try TransactionParticipant.decodeAcceptedEvidence(scratch, attempt.transaction, id, wire, &available);
            try std.testing.expectEqual(0, available);
            try std.testing.expectEqualDeep(receipt, recovered.receipt);
            try std.testing.expectEqualDeep(replacements, recovered.replacements);
            const damaged = try scratch.dupe(u8, raw);
            damaged[80] ^= 1; // producer version bound by the candidate
            try std.testing.expectError(error.GraphConstraintAttemptConflict, TransactionParticipant.decodeAcceptedPacket(scratch, attempt.transaction, id, damaged));
        }
        try std.testing.expectEqual(revision + 1, receipt.revision);
        try std.testing.expectEqualDeep(receipt, try TransactionParticipant.resolve(alloc, &txn, id, epoch, attempt, .accepted));
        try std.testing.expect(!txn.rows.contains(&TransactionParticipant.key(id)));
        try std.testing.expectEqual(revision < 2, txn.rows.contains(edge));
        if (revision == 1) {
            const reverse: []const Contributions.Replacement = &.{
                .{ .owner = @splat(3), .source = "b", .targets = &.{"a"} },
            };
            var rejected = testAttempt(9);
            rejected.candidate = Contributions.candidate(versions, reverse);
            const reverse_token = (try Storage.begin(&txn, id, epoch, 2, rejected)).reserved;
            try std.testing.expectError(error.GraphConstraintBusy, Storage.retire(&txn, id, epoch));
            try std.testing.expectError(error.GraphCycle, Contributions.prepare(alloc, &txn, reverse_token, versions, reverse, &budget, &witness));
            try std.testing.expectError(error.GraphConstraintNotValidated, TransactionParticipant.resolve(alloc, &txn, id, epoch, rejected, .accepted));
            _ = try TransactionParticipant.resolve(alloc, &txn, id, epoch, rejected, .semantic_rejection);
            try std.testing.expectError(error.GraphCycle, Storage.requireAccepted(&txn, id, 2, rejected));
            try std.testing.expectError(error.GraphConstraintRevisionChanged, Storage.requireAccepted(&txn, id, 1, rejected));
        }
    }
    const existing_id: Digest = @splat(2);
    try Storage.create(&txn, existing_id, 1);
    const fence: SourceFence = .{ .activation = @splat(9), .snapshot = versions };
    try std.testing.expectError(error.GraphConstraintNotReady, Contributions.beginActivation(&txn, existing_id, 1, versions));
    try fence.acquire(&txn);
    var budget: Contributions.validation.Budget = .{ .clock = .{ .now = Txn.now, .context = &txn } };
    var witness: Contributions.validation.Witness = .{};
    try std.testing.expectError(error.GraphConstraintNotReady, Contributions.seedActivationPage(alloc, &txn, existing_id, 1, versions, null, "source:3", &initial, &budget, &witness));
    try std.testing.expect((try Contributions.scanCheckpoint(alloc, &txn, existing_id, fence)) == null);
    try Contributions.beginActivation(&txn, existing_id, 1, versions);
    try Contributions.beginActivation(&txn, existing_id, 1, versions);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, Contributions.beginActivation(&txn, existing_id, 1, @splat(9)));
    try std.testing.expectEqualDeep(versions, (try Contributions.activationSnapshot(&txn, existing_id, 1)).?);
    try std.testing.expect((try Contributions.activationCursor(alloc, &txn, existing_id, 1, versions)) == null);
    const before_first_page = (try Contributions.scanCheckpoint(alloc, &txn, existing_id, fence)).?;
    defer before_first_page.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 1), before_first_page.owner_epoch);
    try std.testing.expect(before_first_page.after == null);
    try Contributions.seedActivationPage(alloc, &txn, existing_id, 1, versions, null, "source:3", &initial, &budget, &witness);
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.activateNewIncarnation(&txn, existing_id, 1));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.begin(&txn, existing_id, 1, 0, testAttempt(7)));
    const takeover: SourceFenceCommand = .{
        .namespace = @splat(0),
        .action = .scan,
        .fence = fence,
        .scan = .{ .domain = existing_id, .owner_epoch = 2, .previous_owner_epoch = 1 },
    };
    var stale_cut = takeover;
    stale_cut.fence.activation = @splat(10);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, stale_cut.stageScan(alloc, &txn));
    try takeover.stageScan(alloc, &txn);
    try takeover.stageScan(alloc, &txn);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, Contributions.scanCheckpoint(alloc, &txn, existing_id, stale_cut.fence));
    const checkpoint = (try Contributions.scanCheckpoint(alloc, &txn, existing_id, fence)).?;
    defer checkpoint.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 2), checkpoint.owner_epoch);
    const first_cursor = (try Contributions.activationCursor(alloc, &txn, existing_id, 2, versions)).?;
    defer alloc.free(first_cursor);
    try std.testing.expectEqualSlices(u8, first_cursor, checkpoint.after.?);
    const cycle: []const Contributions.Replacement = &.{
        .{ .owner = @splat(1), .source = "b", .targets = &.{"a"} },
    };
    try std.testing.expectError(error.GraphConstraintOwnerChanged, Contributions.seedActivationPage(alloc, &txn, existing_id, 1, versions, first_cursor, "source:4", cycle, &budget, &witness));
    try std.testing.expectError(error.GraphCycle, Contributions.seedActivationPage(alloc, &txn, existing_id, 2, versions, first_cursor, "source:4", cycle, &budget, &witness));
    const valid_page: []const Contributions.Replacement = &.{
        .{ .owner = @splat(0), .source = "b", .targets = &.{"c"} },
    };
    try std.testing.expectError(error.InvalidDagMutation, Contributions.seedActivationPage(alloc, &txn, existing_id, 2, versions, first_cursor, first_cursor, &.{}, &budget, &witness));
    try std.testing.expectError(error.InvalidDagMutation, Contributions.seedActivationPage(alloc, &txn, existing_id, 2, versions, first_cursor, "source:4", &initial, &budget, &witness));
    try Contributions.seedActivationPage(alloc, &txn, existing_id, 2, versions, first_cursor, "source:4", valid_page, &budget, &witness);
    try Contributions.seedActivationPage(alloc, &txn, existing_id, 2, versions, "source:4", "source:5", &.{}, &budget, &witness);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, Contributions.finishActivation(&txn, existing_id, 2, versions, first_cursor));
    const last_cursor = (try Contributions.activationCursor(alloc, &txn, existing_id, 2, versions)).?;
    defer alloc.free(last_cursor);
    try Contributions.finishActivation(&txn, existing_id, 2, versions, last_cursor);
    try Contributions.finishActivation(&txn, existing_id, 2, versions, last_cursor);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, Contributions.finishActivation(&txn, existing_id, 2, versions, first_cursor));
    try std.testing.expectError(error.GraphConstraintRevisionChanged, Storage.activateNewIncarnation(&txn, existing_id, 2));
    try Storage.activateNewIncarnation(&txn, id, epoch);
    _ = try Storage.begin(&txn, existing_id, 2, 0, testAttempt(7));

    const empty_id: Digest = @splat(3);
    try Storage.create(&txn, empty_id, 1);
    try std.testing.expectError(error.GraphConstraintNotReady, Contributions.finishActivation(&txn, empty_id, 1, versions, ""));
    try Contributions.beginActivation(&txn, empty_id, 1, versions);
    try Storage.takeover(&txn, empty_id, 1, 2);
    try std.testing.expectEqualDeep(versions, (try Contributions.activationSnapshot(&txn, empty_id, 2)).?);
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.activateNewIncarnation(&txn, empty_id, 2));
    try Contributions.finishActivation(&txn, empty_id, 2, versions, "");
    try Contributions.finishActivation(&txn, empty_id, 2, versions, "");
    const ordered_id: Digest = @splat(4);
    var ordered: SourceFenceCommand = .{
        .namespace = @splat(0),
        .action = .scan,
        .fence = fence,
        .scan = .{ .domain = ordered_id, .owner_epoch = 1, .root_count = 2 },
    };
    try ordered.stageScan(alloc, &txn);
    ordered.scan.?.root_count = 3;
    try std.testing.expectError(error.GraphConstraintRevisionChanged, ordered.stageScan(alloc, &txn));
    ordered.scan.?.root_count = null;
    const first_end = "\x00\x00\x00\x00\x01";
    const second_end = "\x00\x00\x00\x01\x01";
    ordered.scan.?.page = .{ .next = first_end, .replacements = &.{} };
    try ordered.stageScan(alloc, &txn);
    try std.testing.expectError(error.GraphConstraintNotReady, Contributions.finishActivation(&txn, ordered_id, 1, versions, first_end));
    ordered.scan.?.page = .{ .after = first_end, .next = second_end, .replacements = &.{} };
    try ordered.stageScan(alloc, &txn);
    ordered.scan.?.page = .{ .after = second_end, .next = "\x00\x00\x00\x02\x01", .replacements = &.{} };
    try std.testing.expectError(error.InvalidDagMutation, ordered.stageScan(alloc, &txn));
    const initial_job: JobProgress = .{ .fence = fence, .catalog_digest = @splat(7), .catalog_epoch = 4, .owner_epoch = 1 };
    const create_job: ActivationJobUpdate = .{ .next = initial_job, .plan_json = "{}" };
    try create_job.stage(alloc, &txn, fence);
    try create_job.stage(alloc, &txn, fence);
    try std.testing.expectEqualStrings("{}", (try ActivationJobUpdate.readPlan(&txn, fence.activation)).?);
    var pending: [ActivationJobUpdate.pending_page_size]Digest = undefined;
    try std.testing.expectEqualSlices(Digest, &.{fence.activation}, try ActivationJobUpdate.pendingPage(&txn, null, &pending));
    try std.testing.expectEqual(@as(usize, 0), (try ActivationJobUpdate.pendingPage(&txn, fence.activation, &pending)).len);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, (ActivationJobUpdate{
        .next = initial_job,
        .plan_json = "[]",
    }).stage(alloc, &txn, fence));
    var scanning_job = initial_job;
    scanning_job.phase = .scan;
    try (ActivationJobUpdate{ .expected = initial_job, .next = scanning_job }).stage(alloc, &txn, fence);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, create_job.stage(alloc, &txn, fence));
    var skipped = scanning_job;
    skipped.phase = .release;
    try std.testing.expectError(error.InvalidDagMutation, (ActivationJobUpdate{ .expected = scanning_job, .next = skipped }).stage(alloc, &txn, fence));
    try std.testing.expectEqualDeep(@as(?JobProgress, scanning_job), try ActivationJobUpdate.read(alloc, &txn, fence.activation));
    var aborting_job = scanning_job;
    aborting_job.phase = .abandon_cycle;
    try (ActivationJobUpdate{ .expected = scanning_job, .next = aborting_job }).stage(alloc, &txn, fence);
    var rejected_job = aborting_job;
    rejected_job.phase = .rejected_cycle;
    try (ActivationJobUpdate{ .expected = aborting_job, .next = rejected_job }).stage(alloc, &txn, fence);
    try std.testing.expectEqual(@as(usize, 0), (try ActivationJobUpdate.pendingPage(&txn, null, &pending)).len);
    try std.testing.expectEqualDeep(@as(?JobProgress, rejected_job), try ActivationJobUpdate.read(alloc, &txn, fence.activation));
    try Contributions.finishActivation(&txn, ordered_id, 1, versions, second_end);
    try Contributions.finishActivation(&txn, ordered_id, 1, versions, second_end);
    const release: SourceFenceCommand = .{ .namespace = @splat(0), .action = .release, .fence = fence };
    try release.stageRelease(&txn);
    const subsequent: SourceFence = .{ .activation = @splat(10), .snapshot = @splat(11) };
    try subsequent.acquire(&txn);
    try release.stageRelease(&txn);
    const abandoned: SourceFenceCommand = .{
        .namespace = @splat(0),
        .action = .release,
        .fence = .{ .activation = @splat(12), .snapshot = @splat(13) },
    };
    try abandoned.stageRelease(&txn);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, abandoned.requireIncomplete(&txn));
    try std.testing.expectEqualDeep(subsequent, (try SourceFence.read(&txn)).?);
    try subsequent.release(&txn);

    try Storage.retire(&txn, id, epoch);
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.activateNewIncarnation(&txn, id, epoch));
}

test "DAG authority handoff seals a quiescent ledger and pages its exact outcomes" {
    const alloc = std.testing.allocator;
    var donor: LedgerTestTxn = .{ .rows = .init(alloc) };
    defer donor.deinit();
    var restored: LedgerTestTxn = .{ .rows = .init(alloc) };
    defer restored.deinit();
    const id: Digest = @splat(3);
    const epoch = 9;
    const versions: Digest = @splat(4);
    var cut: AuthorityHandoff.Cut = .{
        .domain = id,
        .transition = 11,
        .donor = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(2)) ++ @as([8]u8, @splat(3)),
        .receiver = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(4)) ++ @as([8]u8, @splat(5)),
        .catalog_incarnation = @splat(8),
        .owner_epoch = epoch,
        .revision = 0,
    };
    const limit: AuthorityHandoff.Limits = .{ .scanned = 1, .bytes = 1024 };
    try Storage.create(&donor, id, epoch);
    try Storage.activateNewIncarnation(&donor, id, epoch);
    try std.testing.expectError(error.GraphConstraintNotReady, AuthorityHandoff.readPage(alloc, &donor, cut, null, limit));

    const outgoing: []const Contributions.Replacement = &.{.{ .owner = @splat(5), .source = "a", .targets = &.{"b"} }};
    var accepted = testAttempt(2);
    accepted.candidate = Contributions.candidate(versions, outgoing);
    const token = (try Storage.begin(&donor, id, epoch, 0, accepted)).reserved;
    var budget: validation_kernel.Budget = .{ .clock = .{ .context = &donor, .now = LedgerTestTxn.now } };
    var witness: validation_kernel.Witness = .{};
    try TransactionParticipant.prepare(alloc, &donor, token, versions, outgoing, &budget, &witness);
    try std.testing.expectError(error.GraphConstraintBusy, AuthorityHandoff.seal(&donor, cut));
    try std.testing.expectError(error.GraphConstraintBusy, AuthorityHandoff.Timeline.manifest(alloc, &donor, cut));
    const original = try TransactionParticipant.resolveRetainingVote(alloc, &donor, id, epoch, accepted, .accepted);
    try std.testing.expectError(error.GraphConstraintRevisionChanged, AuthorityHandoff.seal(&donor, cut));
    cut.revision = original.revision;

    const reverse: []const Contributions.Replacement = &.{.{ .owner = @splat(6), .source = "b", .targets = &.{"a"} }};
    var rejected = testAttempt(3);
    rejected.candidate = Contributions.candidate(versions, reverse);
    const rejected_token = (try Storage.begin(&donor, id, epoch, cut.revision, rejected)).reserved;
    try std.testing.expectError(error.GraphCycle, TransactionParticipant.prepare(alloc, &donor, rejected_token, versions, reverse, &budget, &witness));
    _ = try TransactionParticipant.resolve(alloc, &donor, id, epoch, rejected, .semantic_rejection);

    // A transaction-first archive may contain unrelated domains before the
    // first matching archive. A scan budget can end on one of those rows.
    const foreign_archive = TransactionParticipant.acceptedKey(@splat(1), @splat(7));
    try donor.put(&foreign_archive, "unrelated domain");
    const reversible = try AuthorityHandoff.Timeline.manifest(alloc, &donor, cut);
    {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const incoming = try AuthorityHandoff.Progress.start(cut, reversible.activation_certificate);
        const step = try AuthorityHandoff.Timeline.exportStep(arena.allocator(), &donor, cut, .{ .ordinal = 0, .expected = incoming });
        const receiver = AuthorityHandoff.Receiver;
        try restored.put(&foreign_archive, "unrelated domain");
        const collision = TransactionParticipant.acceptedKey(@splat(11), cut.domain);
        try restored.put(&collision, "already here");
        try std.testing.expectError(error.GraphConstraintAlreadyExists, receiver.beginTimeline(alloc, &restored, reversible));
        try restored.delete(&collision);
        try receiver.beginTimeline(alloc, &restored, reversible);
        const copied = try receiver.stage(alloc, &restored, reversible, incoming, step.page.rows);
        try std.testing.expectEqualDeep(reversible.final, copied);
        try std.testing.expectError(error.GraphConstraintNotReady, Storage.requireActive(&restored, cut.domain));
        try std.testing.expect(try receiver.discardTimelinePage(alloc, &restored, reversible));
        try std.testing.expectEqual(@as(usize, 1), restored.rows.count());
        try std.testing.expectEqualStrings("unrelated domain", try restored.get(&foreign_archive));
        try restored.delete(&foreign_archive);
        _ = try Storage.requireActive(&donor, cut.domain);
    }
    try AuthorityHandoff.seal(&donor, cut);
    try AuthorityHandoff.seal(&donor, cut);
    var conflicting = cut;
    conflicting.transition += 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, AuthorityHandoff.seal(&donor, conflicting));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.begin(&donor, id, epoch, cut.revision, testAttempt(4)));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.takeover(&donor, id, epoch, epoch + 1));
    try std.testing.expectEqualDeep(original, try Storage.requireAccepted(&donor, id, 0, accepted));

    var page = try AuthorityHandoff.readPage(alloc, &donor, cut, null, limit);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 0), page.rows.len);
    var invalid_cursor = page.next.?;
    invalid_cursor.digest[0] ^= 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, AuthorityHandoff.readPage(alloc, &donor, cut, invalid_cursor, limit));
    const own_archive = TransactionParticipant.acceptedKey(accepted.transaction, id);
    invalid_cursor = page.next.?;
    invalid_cursor.after = &own_archive;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, AuthorityHandoff.readPage(alloc, &donor, cut, invalid_cursor, limit));
    try std.testing.expect(try AuthorityHandoff.retainsArchive(&donor, &own_archive));
    try std.testing.expect(!try AuthorityHandoff.retainsArchive(&donor, &foreign_archive));
    try donor.delete(&foreign_archive);
    const certificate = page.activation_certificate;
    const start = try AuthorityHandoff.Progress.start(cut, certificate);
    var bounded = try AuthorityHandoff.readPage(alloc, &donor, cut, null, .{
        .scanned = 1,
        .bytes = 1,
        .report_oversized = true,
    });
    defer bounded.deinit();
    const oversized = bounded.oversized.?;
    try std.testing.expectEqualSlices(u8, &own_archive, oversized.cursor.after);
    const archive: AuthorityHandoff.Page.Row = .{ .key = &own_archive, .value = try donor.get(&own_archive) };
    try std.testing.expectEqualDeep(try start.advance(&.{archive}), try AuthorityHandoff.advanceOversized(&donor, cut, start, oversized));
    var invalid_oversized = oversized;
    invalid_oversized.value_bytes += 1;
    try std.testing.expectError(error.InvalidDagAuthority, AuthorityHandoff.advanceOversized(&donor, cut, start, invalid_oversized));
    var final = start;
    while (page.next) |cursor| {
        const next = try AuthorityHandoff.readPage(alloc, &donor, cut, cursor, limit);
        page.deinit();
        page = next;
        final = try final.advance(page.rows);
    }
    try std.testing.expectEqual(@as(u64, 6), final.rows);
    const manifest: AuthorityHandoff.Manifest = .{ .cut = cut, .activation_certificate = certificate, .final = final };
    try std.testing.expectEqualDeep(manifest, reversible);
    const Receiver = AuthorityHandoff.Receiver;
    const publication: AuthorityHandoff.Publication = .{ .catalog_semantics = @splat(9), .manifests = &.{manifest} };
    const fence = try publication.fence();
    try publication.validateSource(cut.receiver, fence);
    try std.testing.expectError(error.GraphConstraintOwnerChanged, publication.validateSource(cut.donor, fence));
    var stale_range = cut.receiver;
    stale_range[23] ^= 1;
    try std.testing.expectError(error.GraphConstraintOwnerChanged, publication.validateSource(stale_range, fence));
    var changed = publication;
    changed.catalog_semantics[0] ^= 1;
    try std.testing.expectEqual((try changed.fence()).activation, fence.activation);
    try std.testing.expectError(error.GraphConstraintAttemptConflict, changed.validateSource(cut.receiver, fence));

    var command: SourceFenceCommand = .{ .namespace = cut.receiver, .action = .release, .fence = fence };
    const legacy = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "authority_handoff") == null);
    command.authority_handoff = publication;
    const encoded = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(encoded);
    const parsed = try std.json.parseFromSlice(SourceFenceCommand, alloc, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(command, parsed.value);

    try std.testing.expectEqualDeep(start, try Receiver.begin(alloc, &restored, manifest));
    try std.testing.expectError(error.GraphConstraintNotReady, Receiver.activate(alloc, &restored, manifest));
    const new_epoch = try cut.successorEpoch();
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.takeover(&restored, id, new_epoch, new_epoch + 1));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.retire(&restored, id, new_epoch));

    // Start a second pass over the pin and reopen the durable receiver
    // continuation for every page, including retries after lost replies.
    const first = try AuthorityHandoff.readPage(alloc, &donor, cut, null, limit);
    page.deinit();
    page = first;
    var received = try Receiver.stage(alloc, &restored, manifest, start, page.rows);
    try std.testing.expect(try AuthorityHandoff.retainsArchive(&restored, &own_archive));
    while (page.next) |cursor| {
        const next = try AuthorityHandoff.readPage(alloc, &donor, cut, cursor, limit);
        page.deinit();
        page = next;
        if (page.next == null) {
            const row = page.rows[0];
            const corrupt: AuthorityHandoff.Page.Row = .{ .key = row.key, .value = "damaged final row" };
            try std.testing.expectError(error.GraphConstraintRevisionChanged, Receiver.stage(alloc, &restored, manifest, received, &.{corrupt}));
        }
        const previous = received;
        received = try Receiver.stage(alloc, &restored, manifest, previous, page.rows);
        try std.testing.expectEqualDeep(received, try Receiver.begin(alloc, &restored, manifest));
        try std.testing.expectEqualDeep(received, try Receiver.stage(alloc, &restored, manifest, previous, page.rows));
    }
    try std.testing.expectEqualDeep(final, received);
    try std.testing.expect(!restored.rows.contains(&foreign_archive));
    try std.testing.expect(!restored.rows.contains(&TransactionParticipant.key(id)));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.requireAccepted(&restored, id, 0, accepted));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.begin(&restored, id, new_epoch, cut.revision, accepted));
    try Receiver.activate(alloc, &restored, manifest);
    try std.testing.expectError(error.GraphConstraintAlreadyExists, Receiver.discardTimelinePage(alloc, &restored, manifest));
    try std.testing.expect(!try AuthorityHandoff.retainsArchive(&restored, &own_archive));
    try std.testing.expectError(error.GraphConstraintOwnerChanged, Storage.begin(&restored, id, epoch, cut.revision, accepted));
    try std.testing.expectEqualDeep(original, (try Storage.begin(&restored, id, new_epoch, cut.revision, accepted)).terminal);
    try std.testing.expectError(error.GraphCycle, Storage.requireAccepted(&restored, id, cut.revision, rejected));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const vote = (try TransactionParticipant.readAcceptedVote(arena.allocator(), &restored, accepted.transaction, id)).?;
    try std.testing.expectEqualDeep(original, vote.receipt);
    try std.testing.expectEqualDeep(outgoing, vote.replacements);
    var fresh = testAttempt(4);
    fresh.candidate = Contributions.candidate(versions, reverse);
    const fresh_token = (try Storage.begin(&restored, id, new_epoch, cut.revision, fresh)).reserved;
    try std.testing.expectError(error.GraphCycle, TransactionParticipant.prepare(alloc, &restored, fresh_token, versions, reverse, &budget, &witness));
    try Receiver.activate(alloc, &restored, manifest);
    try std.testing.expectEqualDeep(fresh_token, (try (try Storage.load(&restored, id)).recoveryToken(new_epoch)).?);
}

test "DAG handoff receiver resumes a bounded row assembly without exposing partial data" {
    const alloc = std.testing.allocator;
    const handoff = AuthorityHandoff;
    const receiver = handoff.Receiver;
    const domain_id: Digest = @splat(4);
    const cut: handoff.Cut = .{
        .domain = domain_id,
        .transition = 7,
        .donor = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(2)) ++ @as([8]u8, @splat(3)),
        .receiver = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(4)) ++ @as([8]u8, @splat(5)),
        .catalog_incarnation = @splat(9),
        .owner_epoch = 1,
        .revision = 0,
    };
    var txn: LedgerTestTxn = .{ .rows = .init(alloc) };
    defer txn.deinit();
    const key = TransactionParticipant.acceptedKey(@splat(3), domain_id);
    const bytes = try alloc.alloc(u8, receiver.Chunk.capacity + 3);
    defer alloc.free(bytes);
    @memset(bytes, 12);
    const start = try handoff.Progress.start(cut, @splat(0));
    const row: handoff.Page.Row = .{ .key = &key, .value = bytes };
    const manifest: handoff.Manifest = .{ .cut = cut, .activation_certificate = @splat(0), .final = try start.advance(&.{row}) };
    try std.testing.expectEqualDeep(start, try receiver.begin(alloc, &txn, manifest));

    const first: receiver.Chunk = .{ .key = &key, .total = @intCast(bytes.len), .offset = 0, .bytes = bytes[0..receiver.Chunk.capacity] };
    const last: receiver.Chunk = .{ .key = &key, .total = @intCast(bytes.len), .offset = receiver.Chunk.capacity, .bytes = bytes[receiver.Chunk.capacity..] };
    try std.testing.expectError(error.GraphConstraintAttemptConflict, receiver.stageChunk(alloc, &txn, manifest, start, last));
    try receiver.stageChunk(alloc, &txn, manifest, start, first);
    try receiver.stageChunk(alloc, &txn, manifest, start, first);
    try std.testing.expectError(error.NotFound, txn.get(&key));
    const status = try receiver.status(&txn, manifest);
    try std.testing.expectEqualDeep(start, status.progress);
    try std.testing.expectEqual(@as(u32, receiver.Chunk.capacity), status.partial.?.received);
    try std.testing.expectError(error.GraphConstraintBusy, receiver.stage(alloc, &txn, manifest, start, &.{row}));
    try std.testing.expectError(error.GraphConstraintNotReady, receiver.activate(alloc, &txn, manifest));

    {
        var interrupted: LedgerTestTxn = .{ .rows = .init(alloc) };
        defer interrupted.deinit();
        try receiver.beginTimeline(alloc, &interrupted, manifest);
        try receiver.stageChunk(alloc, &interrupted, manifest, start, first);
        try std.testing.expect(try receiver.discardTimelinePage(alloc, &interrupted, manifest));
        try std.testing.expectEqual(@as(usize, 0), interrupted.rows.count());
    }

    try receiver.stageChunk(alloc, &txn, manifest, start, last);
    try receiver.stageChunk(alloc, &txn, manifest, start, last);
    const complete = try receiver.status(&txn, manifest);
    try std.testing.expectEqualDeep(manifest.final, complete.progress);
    try std.testing.expect(complete.partial == null);
    try std.testing.expectEqualSlices(u8, bytes, try txn.get(&key));
    try std.testing.expectError(error.NotFound, txn.get(&receiver.chunkKey(manifest, 0)));
}

test "DAG timeline handoff resumes an oversized vote and retires a partial copy in bounded pages" {
    const alloc = std.testing.allocator;
    const handoff = AuthorityHandoff;
    const receiver = handoff.Receiver;
    var donor: LedgerTestTxn = .{ .rows = .init(alloc) };
    defer donor.deinit();
    var target: LedgerTestTxn = .{ .rows = .init(alloc) };
    defer target.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cut: handoff.Cut = .{
        .domain = @splat(3),
        .transition = 9,
        .donor = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(2)) ++ @as([8]u8, @splat(3)),
        .receiver = @as([8]u8, @splat(1)) ++ @as([8]u8, @splat(4)) ++ @as([8]u8, @splat(5)),
        .catalog_incarnation = @splat(7),
        .owner_epoch = 3,
        .revision = 0,
    };
    try Storage.create(&donor, cut.domain, cut.owner_epoch);
    try Storage.activateNewIncarnation(&donor, cut.domain, cut.owner_epoch);
    // Unrelated, transaction-first votes exhaust the first scan budget.
    for (0..128) |i| try donor.put(&TransactionParticipant.acceptedKey(@splat(@intCast(i)), @splat(1)), "other");
    const large = try scratch.alloc(u8, receiver.Chunk.capacity + 17);
    @memset(large, 0xf3);
    const key = TransactionParticipant.acceptedKey(@splat(128), cut.domain);
    try donor.put(&key, large);
    for (129..256) |i| try donor.put(&TransactionParticipant.acceptedKey(@splat(@intCast(i)), cut.domain), "vote");
    var extra: TransactionId = @splat(254);
    extra[15] = 255;
    try donor.put(&TransactionParticipant.acceptedKey(extra, cut.domain), "extra");
    const manifest = try handoff.Timeline.manifest(alloc, &donor, cut);
    try std.testing.expectEqual(@as(u64, 129), manifest.final.rows);
    try receiver.beginTimeline(alloc, &target, manifest);
    var pages: u8 = 0;
    while (true) {
        const status = try receiver.status(&target, manifest);
        if (std.meta.eql(status.progress, manifest.final)) break;
        const step = try handoff.Timeline.exportStep(scratch, &donor, cut, .{
            .ordinal = 0,
            .expected = status.progress,
            .after = try receiver.exportCursor(scratch, &target, manifest),
            .offset = if (status.partial) |part| part.received else 0,
        });
        switch (step) {
            .begin => return error.UnexpectedBegin,
            .skip => |skip| try receiver.skipExportRows(&target, manifest, skip.expected, skip.cursor),
            .fragment => |part| try receiver.stageChunk(alloc, &target, manifest, part.expected, part.chunk),
            .page => |page| _ = try receiver.stage(alloc, &target, manifest, page.expected, page.rows),
        }
        pages += 1;
        try std.testing.expect(pages <= 4);
    }
    try std.testing.expectEqual(@as(u8, 4), pages);
    try std.testing.expectEqualSlices(u8, large, try target.get(&key));
    var wrong = manifest;
    wrong.cut.transition += 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, receiver.discardTimelinePage(alloc, &target, wrong));
    try std.testing.expect(!try receiver.discardTimelinePage(alloc, &target, manifest));
    try std.testing.expectError(error.GraphConstraintNotReady, Storage.requireActive(&target, cut.domain));
    try std.testing.expect(try receiver.discardTimelinePage(alloc, &target, manifest));
    try std.testing.expectEqual(@as(usize, 0), target.rows.count());
    _ = try Storage.requireActive(&donor, cut.domain);
}
