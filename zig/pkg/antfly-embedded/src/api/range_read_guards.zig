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

//! Server-authored, owner-routed snapshot observations. Native counter keys
//! must never be routed as ordinary document keys. Admission callbacks/clocks
//! are process-local and are deliberately stripped from durable ownership.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const metadata = @import("../metadata/catalog_route_contract.zig");
pub const Proof = @import("../storage/range_protection.zig").Proof;
pub const OwnerRangeProof = struct { fence: metadata.CatalogRouteFence, proofs: []const Proof };
pub const max_owners = 4096;
pub const max_proofs = tracking.max_proofs;
const tracking = @import("../storage/range_protection.zig");
const ProofKey = struct {
    bucket: u16,
    index: ?tracking.IndexSpan,
};

pub const ProofMap = std.AutoHashMapUnmanaged(ProofKey, ?u64);

/// Returns true only for the first observation of this bucket or index span.
pub fn observe(proofs: *ProofMap, alloc: std.mem.Allocator, proof: Proof) !bool {
    const slot = try proofs.getOrPut(alloc, .{ .bucket = proof.bucket, .index = proof.index });
    if (slot.found_existing) {
        if (slot.value_ptr.* != proof.generation) return error.SqlWriteConflict;
        return false;
    }
    slot.value_ptr.* = proof.generation;
    return true;
}

pub const Owned = struct {
    arena: std.heap.ArenaAllocator,
    value: []const OwnerRangeProof,
    pub fn deinit(self: *Owned) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub fn sameOwner(a: metadata.CatalogRouteFence, b: metadata.CatalogRouteFence) bool {
    return a.protocol == b.protocol and a.metadata_group_id == b.metadata_group_id and
        std.meta.eql(a.metadata_incarnation, b.metadata_incarnation) and
        a.table_id == b.table_id and a.topology_epoch == b.topology_epoch and std.meta.eql(a.route, b.route);
}

pub fn validate(input: []const OwnerRangeProof) !void {
    if (input.len > max_owners) return error.TransactionTooLarge;
    var count: usize = 0;
    for (input) |owner| {
        try owner.fence.validate();
        if (owner.fence.metadata_incarnation == null or owner.proofs.len == 0 or owner.proofs.len > max_proofs) return error.InvalidTransactionSessionRecord;
        count += owner.proofs.len;
        if (count > max_proofs) return error.TransactionTooLarge;
        for (owner.proofs) |proof| tracking.validateProof(proof) catch return error.InvalidTransactionSessionRecord;
    }
}

/// Later statements cannot replace an earlier observation with a new value:
/// staged SQL writes have not touched physical counters yet. Detect a changed
/// range before exposing that statement's buffered results.
pub fn merge(alloc: std.mem.Allocator, previous: []const OwnerRangeProof, incoming: []const OwnerRangeProof) !Owned {
    try validate(previous);
    try validate(incoming);
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const Entry = struct { fence: metadata.CatalogRouteFence, proofs: ProofMap = .empty };
    var entries: std.ArrayList(Entry) = .empty;
    var owners: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    var count: usize = 0;
    for ([_][]const OwnerRangeProof{ previous, incoming }) |input| for (input) |owner| {
        const slot = try owners.getOrPut(owned, owner.fence.route.group_id);
        if (!slot.found_existing) {
            if (entries.items.len == max_owners) return error.TransactionTooLarge;
            slot.value_ptr.* = entries.items.len;
            var fence = owner.fence;
            fence.admission_deadline_ns = null;
            fence.admission_deadline_io = null;
            fence.admission_cancellation = .none;
            try entries.append(owned, .{ .fence = fence });
        }
        const entry = &entries.items[slot.value_ptr.*];
        if (!sameOwner(entry.fence, owner.fence)) return error.CatalogGenerationChanged;
        entry.fence.catalog_revision = @max(entry.fence.catalog_revision, owner.fence.catalog_revision);
        for (owner.proofs) |proof| {
            if (try observe(&entry.proofs, owned, proof)) {
                count += 1;
                if (count > max_proofs) return error.TransactionTooLarge;
            }
        }
    };
    const result = try owned.alloc(OwnerRangeProof, entries.items.len);
    for (entries.items, result) |*entry, *out| {
        const proofs = try owned.alloc(Proof, entry.proofs.count());
        var iterator = entry.proofs.iterator();
        for (proofs) |*proof| {
            const value = iterator.next().?;
            proof.* = .{ .bucket = value.key_ptr.bucket, .generation = value.value_ptr.*, .index = value.key_ptr.index };
        }
        stable_sort.sort(Proof, proofs, {}, struct {
            fn less(_: void, a: Proof, b: Proof) bool {
                return tracking.proofLess(a, b);
            }
        }.less);
        out.* = .{ .fence = entry.fence, .proofs = proofs };
    }
    stable_sort.sort(OwnerRangeProof, result, {}, struct {
        fn less(_: void, a: OwnerRangeProof, b: OwnerRangeProof) bool {
            return a.fence.route.group_id < b.fence.route.group_id;
        }
    }.less);
    return .{ .arena = arena, .value = result };
}

test "distributed txn SQL range observations retain first snapshot and reject owner or generation changes" {
    const Case = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const fence: metadata.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('1'), .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } }, .admission_deadline_ns = 99 };
            const first = OwnerRangeProof{ .fence = fence, .proofs = &.{ .{ .bucket = 2, .generation = null }, .{ .bucket = 1, .generation = 7 } } };
            var initial = try merge(alloc, &.{}, &.{first});
            defer initial.deinit();
            var again = try merge(alloc, initial.value, &.{first});
            defer again.deinit();
            try std.testing.expectEqual(@as(usize, 2), again.value[0].proofs.len);
            try std.testing.expectEqual(@as(u16, 1), again.value[0].proofs[0].bucket);
            try std.testing.expectEqual(null, again.value[0].fence.admission_deadline_ns);
            var changed = first;
            changed.proofs = &.{.{ .bucket = 1, .generation = 8 }};
            if (merge(alloc, initial.value, &.{changed})) |unexpected| {
                var value = unexpected;
                value.deinit();
                return error.TestExpectedError;
            } else |err| if (err != error.SqlWriteConflict) return err;
            changed = first;
            changed.fence.table_id = 9;
            changed.fence.route.identity_namespace.table_id = 9;
            if (merge(alloc, initial.value, &.{changed})) |unexpected| {
                var value = unexpected;
                value.deinit();
                return error.TestExpectedError;
            } else |err| if (err != error.CatalogGenerationChanged) return err;
            // Equal counter values never make a restored catalog or a split
            // owner interchangeable with the snapshot's original authority.
            for (0..3) |transition| {
                changed = first;
                switch (transition) {
                    0 => changed.fence.metadata_incarnation = @splat('2'),
                    1 => changed.fence.topology_epoch += 1,
                    2 => {
                        changed.fence.route.range_id += 1;
                        changed.fence.route.identity_namespace.range_id = changed.fence.route.range_id;
                    },
                    else => unreachable,
                }
                if (merge(alloc, initial.value, &.{changed})) |unexpected| {
                    var value = unexpected;
                    value.deinit();
                    return error.TestExpectedError;
                } else |err| if (err != error.CatalogGenerationChanged) return err;
            }
            const bytes = try std.json.Stringify.valueAlloc(alloc, again.value, .{});
            defer alloc.free(bytes);
            try std.testing.expect(std.mem.indexOf(u8, bytes, "\"index\"") == null);
            var decoded = try std.json.parseFromSlice([]const OwnerRangeProof, alloc, bytes, .{});
            defer decoded.deinit();
            try validate(decoded.value);
            try std.testing.expectEqual(null, decoded.value[0].proofs[1].generation);
            var index_id: [tracking.index_id_bytes]u8 = @splat(0);
            index_id[7] = 1;
            const span: tracking.IndexSpan = .{ .id = index_id, .digest = @splat(3) };
            const indexed = OwnerRangeProof{ .fence = fence, .proofs = &.{.{ .bucket = tracking.index_bucket_sentinel, .generation = 11, .index = span }} };
            var combined = try merge(alloc, initial.value, &.{indexed});
            defer combined.deinit();
            try std.testing.expectEqual(@as(usize, 3), combined.value[0].proofs.len);
            try std.testing.expectEqual(span, combined.value[0].proofs[2].index.?);
            const indexed_bytes = try std.json.Stringify.valueAlloc(alloc, combined.value, .{});
            defer alloc.free(indexed_bytes);
            var indexed_decoded = try std.json.parseFromSlice([]const OwnerRangeProof, alloc, indexed_bytes, .{});
            defer indexed_decoded.deinit();
            try validate(indexed_decoded.value);
            try std.testing.expectEqual(span, indexed_decoded.value[0].proofs[2].index.?);
            var stale = indexed;
            stale.proofs = &.{.{ .bucket = tracking.index_bucket_sentinel, .generation = 12, .index = span }};
            if (merge(alloc, combined.value, &.{stale})) |unexpected| {
                var value = unexpected;
                value.deinit();
                return error.TestExpectedError;
            } else |err| if (err != error.SqlWriteConflict) return err;
            var another = span;
            another.digest = @splat(4);
            stale.proofs = &.{.{ .bucket = tracking.index_bucket_sentinel, .generation = 12, .index = another }};
            var independent = try merge(alloc, combined.value, &.{stale});
            defer independent.deinit();
            try std.testing.expectEqual(@as(usize, 4), independent.value[0].proofs.len);
            var moved = indexed;
            moved.fence.topology_epoch += 1;
            if (merge(alloc, combined.value, &.{moved})) |unexpected| {
                var value = unexpected;
                value.deinit();
                return error.TestExpectedError;
            } else |err| if (err != error.CatalogGenerationChanged) return err;
            var other_owner = indexed;
            other_owner.fence.route.group_id += 1;
            other_owner.fence.route.identity_namespace.shard_id = other_owner.fence.route.group_id;
            var routed = try merge(alloc, combined.value, &.{other_owner});
            defer routed.deinit();
            try std.testing.expectEqual(@as(usize, 2), routed.value.len);
            try std.testing.expectEqual(span, routed.value[1].proofs[0].index.?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
