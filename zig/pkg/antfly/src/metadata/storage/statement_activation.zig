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

//! A prepared cut is a migration record, never a search witness. It is
//! retained only while legacy writers are fenced. The coordinator can
//! recover the exact owner set and collect acknowledgments again.
const std = @import("std");
const local = @import("antfly_local_sources");
const Timeline = local.common_topology_records.TableRecord.StatementTimeline;
const Placement = local.storage_read_consistency.ReadSafetyBarrier.Placement;
const visibility = local.storage_db_apply_receipts.visibility;
const Time = @FieldType(visibility.Progress, "closed");
const Ed25519 = std.crypto.sign.Ed25519;

pub const Range = struct {
    group: u64,
    shard: u64,
    range: u64,
    bounds: [32]u8,
    placement: Placement,

    fn domain(self: Range, table: u64) ![16]u8 {
        const binding = visibility.Binding{ .root = self.placement.root, .namespace = .{
            .table_id = table,
            .shard_id = self.shard,
            .range_id = self.range,
        } };
        return binding.domain() orelse error.InvalidTimelineOwner;
    }
};

pub const Intent = struct {
    metadata_group: u64,
    incarnation: [32]u8,
    table: u64,
    generation: u64,
    definition: [32]u8,
    baseline: u64,
    ranges: []const Range,
    placement_epoch: u64 = 0,
    previous: ?[32]u8 = null,

    // Replacement can change the signer, never the logical owner cut,
    // activation epoch, definition or baseline. Force new signatures.
    pub fn sameCut(self: Intent, prior: Intent) bool {
        if (self.metadata_group != prior.metadata_group or self.table != prior.table or
            self.generation != prior.generation or self.baseline != prior.baseline or
            !std.meta.eql(self.definition, prior.definition) or !std.meta.eql(self.incarnation, prior.incarnation) or
            self.ranges.len != prior.ranges.len) return false;
        for (self.ranges, prior.ranges) |r, p| {
            if (r.group != p.group or r.shard != p.shard or r.range != p.range or !std.meta.eql(r.bounds, p.bounds)) return false;
        }
        return true;
    }

    pub fn timeline(self: Intent) !Timeline {
        // Reserve the next fence generation for prepare and the following
        // generation for publication. Never recycle the reserved epoch.
        if (self.generation == 0 or self.generation > std.math.maxInt(u64) - 2)
            return error.InvalidTableTransitionFence;
        return Timeline.derive(self.incarnation, self.table, self.generation + 1);
    }

    pub fn digest(self: Intent, a: std.mem.Allocator) ![32]u8 {
        _ = try self.timeline();
        if (self.metadata_group == 0 or self.baseline == 0 or self.ranges.len == 0 or self.ranges.len > 4096)
            return error.InvalidTableTransitionFence;
        var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer groups.deinit(a);
        var domains: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
        defer domains.deinit(a);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-prepare/v1");
        hash.update(&self.incarnation);
        hash.update(&self.definition);
        if ((self.placement_epoch == 0) != (self.previous == null)) return error.InvalidTableTransitionFence;
        number(&hash, self.placement_epoch);
        if (self.previous) |prior| hash.update(&prior);
        for ([_]u64{ self.metadata_group, self.table, self.generation, self.baseline, self.ranges.len }) |n| number(&hash, n);
        for (self.ranges) |r| {
            const p = r.placement;
            if ((try groups.getOrPut(a, r.group)).found_existing or
                (try domains.getOrPut(a, try r.domain(self.table))).found_existing)
                return error.InvalidTableTransitionFence;
            hash.update(&r.bounds);
            for ([_]u64{ r.group, r.shard, r.range, p.node, p.store, p.replica, p.version }) |n| {
                if (n == 0) return error.InvalidTableTransitionFence;
                number(&hash, n);
            }
            const domain = try r.domain(self.table);
            hash.update(&domain);
        }
        var out: [32]u8 = undefined;
        hash.final(&out);
        return out;
    }
};

fn number(hash: *std.crypto.hash.Blake3, n: u64) void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, n, .big);
    hash.update(&buf);
}

pub const Ack = struct {
    term: u64,
    index: u64,
    signature: [64]u8,

    fn message(digest: [32]u8, group: u64, term: u64, index: u64) ![32]u8 {
        if (term == 0 or index == 0) return error.InvalidTimelinePosition;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-baseline/v1");
        hash.update(&digest);
        number(&hash, group);
        number(&hash, term);
        number(&hash, index);
        var out: [32]u8 = undefined;
        hash.final(&out);
        return out;
    }

    /// Only the ordered baseline installer supplies this result. A
    /// progress sample from an ordinary write is not an installation.
    pub fn sign(a: std.mem.Allocator, intent: Intent, ordinal: usize, installed: visibility.InstalledBaseline, pair: Ed25519.KeyPair) !Ack {
        if (ordinal >= intent.ranges.len) return error.InvalidTableTransitionFence;
        const route = intent.ranges[ordinal];
        const point = installed.progress;
        const owner = visibility.Owner{ .lineage = (try intent.timeline()).lineage, .incarnation = try route.domain(intent.table) };
        if (!std.meta.eql(owner, point.owner) or installed.binding.root != route.placement.root or
            !std.meta.eql(installed.binding.domain(), @as(?[16]u8, owner.incarnation)) or
            point.closed != Time.tick(intent.baseline) or point.last != point.closed)
            return error.InvalidTimelineBaseline;
        const pos = point.position;
        const payload = try message(try intent.digest(a), route.group, pos.term, pos.index);
        return .{ .term = pos.term, .index = pos.index, .signature = (try pair.sign(&payload, null)).toBytes() };
    }

    /// The key is loaded from the current enrolled root in metadata
    /// apply. The submitted command cannot supply its own verifier.
    pub fn verify(self: Ack, digest: [32]u8, route: Range, public_key: [32]u8) !void {
        const verifier = Ed25519.PublicKey.fromBytes(public_key) catch return error.InvalidTimelineOwner;
        const payload = try message(digest, route.group, self.term, self.index);
        Ed25519.Signature.fromBytes(self.signature).verify(&payload, verifier) catch return error.InvalidTimelineBaseline;
    }
};

pub const Activation = struct {
    intent: Intent,
    acknowledgments: []const Ack,
};

pub fn decode(a: std.mem.Allocator, comptime T: type, bytes: []const u8) !T {
    if (bytes.len == 0 or bytes.len > 4 * 1024 * 1024) return error.InvalidTableTransitionFence;
    return std.json.parseFromSliceLeaky(T, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTableTransitionFence,
    };
}
