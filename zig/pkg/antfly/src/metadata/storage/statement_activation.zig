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
const root_signing = local.storage_db_root_signing_identity;

pub const Range = struct {
    group: u64,
    shard: u64,
    range: u64,
    bounds: [32]u8,
    /// Per-database root_identity.checkpoint. placement.root identifies
    /// the enclosing store's enrollment, shared by several databases.
    primary_root: u128,
    placement: Placement,

    fn domain(self: Range, table: u64) ![16]u8 {
        const binding = visibility.Binding{ .root = self.primary_root, .namespace = .{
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
            if (std.meta.eql(r.placement, p.placement) and r.primary_root != p.primary_root) return false;
            if (r.group != p.group or r.shard != p.shard or r.range != p.range or !std.meta.eql(r.bounds, p.bounds)) return false;
        }
        return true;
    }

    /// Apply the committed range baseline on each replica. The caller
    /// resolves the local member and database under the apply lease at this
    /// position. Only the selected placement can sign the metadata receipt.
    pub fn installReplica(self: Intent, a: std.mem.Allocator, mounted: Range, db: anytype, position: local.storage_db_apply_receipts.OrderedApplyReceipt, predecessor: u64) !visibility.InstalledBaseline {
        _ = try self.digest(a);
        const expected = for (self.ranges) |r| {
            if (r.group == mounted.group) break r;
        } else return error.InvalidTimelineOwner;
        const p = mounted.placement;
        if (p.node == 0 or p.store == 0 or p.replica == 0 or p.version == 0 or p.root == 0 or
            mounted.shard != expected.shard or mounted.range != expected.range or !std.meta.eql(mounted.bounds, expected.bounds))
            return error.InvalidTimelineOwner;
        // Moving the selected database requires a new metadata preparation.
        // A different replica must never adopt its peer's physical root.
        if (p.replica == expected.placement.replica) {
            if (!std.meta.eql(mounted, expected)) return error.InvalidTimelineOwner;
        } else if (mounted.primary_root == expected.primary_root or p.root == expected.placement.root) return error.InvalidTimelineOwner;
        return db.applyOrderedTimelineBaseline(.{
            .owner = .{ .lineage = (try self.timeline()).lineage, .incarnation = try mounted.domain(self.table) },
            .term = position.term,
            .index = position.index,
            .predecessor = predecessor,
        }, Time.tick(self.baseline), expected.bounds);
    }

    pub fn timeline(self: Intent) !Timeline {
        // Reserve the next fence generation for prepare and the following
        // generation for publication. Never recycle the reserved epoch.
        if (self.generation == 0 or self.generation > std.math.maxInt(u64) - 2)
            return error.InvalidTableTransitionFence;
        return Timeline.derive(self.incarnation, self.table, self.generation + 1);
    }

    /// Bind every logical range in order. Placement and physical roots
    /// are checked separately against the current accepted preparation.
    pub fn logicalDigest(self: Intent) [32]u8 {
        return cutDigest(self.incarnation, self.definition, self.metadata_group, self.table, self.generation, self.baseline, self.ranges);
    }

    pub fn cutDigest(cluster: [32]u8, definition_at_install: [32]u8, group: u64, table_id: u64, epoch: u64, initial: u64, routes: anytype) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-logical-cut/v1");
        hash.update(&cluster);
        hash.update(&definition_at_install);
        for ([_]u64{ group, table_id, epoch, initial, routes.len }) |n| number(&hash, n);
        for (routes) |r| {
            for ([_]u64{ r.group, r.shard, r.range }) |n| number(&hash, n);
            hash.update(&r.bounds);
        }
        var out: [32]u8 = undefined;
        hash.final(&out);
        return out;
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
            var signer: [16]u8 = undefined;
            if (p.root == 0) return error.InvalidTimelineOwner;
            std.mem.writeInt(u128, &signer, p.root, .big);
            hash.update(&signer);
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

// The active epoch identifies the timeline, but does not commit to the
// baseline, definition or exact range cut. Replace the pending intent at
// the same projected key with a compact retry receipt when activating.
// Placement changes do not change the logical cut.
pub const Receipt = struct {
    table: u64,
    generation: u64,
    incarnation: [32]u8,
    digest: [32]u8,
    // Preserve only the inputs a cold receiver cannot derive from
    // the current routes. Ordinary schema changes may follow activation.
    definition: [32]u8,
    baseline: u64,

    pub const Encoded = [124]u8;

    pub fn from(intent: Intent) @This() {
        return .{ .table = intent.table, .generation = intent.generation, .incarnation = intent.incarnation, .digest = intent.logicalDigest(), .definition = intent.definition, .baseline = intent.baseline };
    }

    pub fn encode(self: @This()) Encoded {
        var bytes: Encoded = undefined;
        bytes[0..4].* = "SAC2".*;
        std.mem.writeInt(u64, bytes[4..12], self.table, .big);
        std.mem.writeInt(u64, bytes[12..20], self.generation, .big);
        bytes[20..52].* = self.incarnation;
        bytes[52..84].* = self.digest;
        bytes[84..116].* = self.definition;
        std.mem.writeInt(u64, bytes[116..124], self.baseline, .big);
        return bytes;
    }

    pub fn read(bytes: []const u8) !?@This() {
        if (!std.mem.startsWith(u8, bytes, "SAC2")) return null;
        if (bytes.len != @sizeOf(Encoded)) return error.InvalidTableTransitionFence;
        const receipt = @This(){
            .table = std.mem.readInt(u64, bytes[4..12], .big),
            .generation = std.mem.readInt(u64, bytes[12..20], .big),
            .incarnation = bytes[20..52].*,
            .digest = bytes[52..84].*,
            .definition = bytes[84..116].*,
            .baseline = std.mem.readInt(u64, bytes[116..124], .big),
        };
        if (receipt.baseline == 0 or receipt.generation == 0 or receipt.generation > std.math.maxInt(u64) - 2 or receipt.table == 0) return error.InvalidTableTransitionFence;
        return receipt;
    }
};

/// Derive the entire next cover from the current Raft receipt. A split
/// changes the route epoch of surviving ranges too. Never accept a caller
/// supplied replacement cover, or re-derive the activation generation from
/// the current table generation. The caller owns next.ranges.
pub const Split = struct {
    transition: u64,
    attempt: u64,
    source: u64,
    destination: Range,
    start: []const u8,
    boundary: []const u8,
    end: []const u8,

    pub const Prepared = struct {
        plan: [32]u8,
        prior_cut: [32]u8,
        next: Intent,
        source: u64,
        destination: u64,
        destination_bounds: [32]u8,
        transition: u64,
        attempt: u64,
    };

    pub fn prepare(self: Split, a: std.mem.Allocator, active: Receipt, current: Intent) !Prepared {
        const prior = try current.digest(a);
        if (!std.meta.eql(active, Receipt.from(current)) or current.ranges.len >= 4096 or
            self.transition == 0 or self.attempt == 0 or
            !std.mem.lessThan(u8, self.start, self.boundary) or
            (self.end.len != 0 and !std.mem.lessThan(u8, self.boundary, self.end)))
            return error.InvalidTableTransitionFence;
        const digest = local.storage_statement_read_fence.RankedRead.rangeDigest;
        if (!std.meta.eql(self.destination.bounds, digest(self.boundary, self.end)))
            return error.InvalidTableTransitionFence;
        var source_index: ?usize = null;
        for (current.ranges, 0..) |r, i| {
            if (r.group == self.destination.group or
                (r.shard == self.destination.shard and r.range == self.destination.range))
                return error.InvalidTableTransitionFence;
            if (r.group == self.source) source_index = i;
        }
        const slot = source_index orelse return error.InvalidTableTransitionFence;
        if (!std.meta.eql(current.ranges[slot].bounds, digest(self.start, self.end)))
            return error.InvalidTableTransitionFence;
        const ranges = try a.alloc(Range, current.ranges.len + 1);
        errdefer a.free(ranges);
        @memcpy(ranges[0 .. slot + 1], current.ranges[0 .. slot + 1]);
        ranges[slot].bounds = digest(self.start, self.boundary);
        ranges[slot + 1] = self.destination;
        @memcpy(ranges[slot + 2 ..], current.ranges[slot + 1 ..]);
        var next = current;
        next.ranges = ranges;
        const prepared = try next.digest(a);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-split/v1");
        hash.update(&prior);
        hash.update(&prepared);
        for ([_]u64{ self.transition, self.attempt, self.source, self.destination.group }) |n| number(&hash, n);
        var plan: [32]u8 = undefined;
        hash.final(&plan);
        return .{
            .plan = plan,
            .prior_cut = active.digest,
            .next = next,
            .source = self.source,
            .destination = self.destination.group,
            .destination_bounds = self.destination.bounds,
            .transition = self.transition,
            .attempt = self.attempt,
        };
    }
};

/// A read-barrier observation permits selecting a different signer for
/// the same logical cut. It is never evidence of an installed baseline.
pub const OwnerProof = struct {
    drained: bool = false,
    placement: Placement,
    primary_root: u128,
    term: u64,
    signature: [64]u8,

    fn message(self: @This(), challenge: [32]u8, table: u64, group: u64) ![32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(if (self.drained) "antfly/statement-drained/v1" else "antfly/statement-owner/v1");
        hash.update(&challenge);
        const p = self.placement;
        for ([_]u64{ table, group, self.term, p.node, p.store, p.replica, p.version }) |n| {
            if (n == 0) return error.InvalidTimelineOwner;
            number(&hash, n);
        }
        for ([_]u128{ p.root, self.primary_root }) |root| {
            if (root == 0) return error.InvalidTimelineOwner;
            var bytes: [16]u8 = undefined;
            std.mem.writeInt(u128, &bytes, root, .big);
            hash.update(&bytes);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn sign(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: root_signing.State) !@This() {
        return signPhase(challenge, table, group, placement, primary_root, term, signer, false);
    }

    pub fn signPhase(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: root_signing.State, drained: bool) !@This() {
        if (signer.root_incarnation != placement.root) return error.InvalidTimelineOwner;
        var proof = @This(){ .drained = drained, .placement = placement, .primary_root = primary_root, .term = term, .signature = @splat(0) };
        const payload = try proof.message(challenge, table, group);
        proof.signature = try signer.sign(&payload);
        return proof;
    }

    pub fn verify(self: @This(), challenge: [32]u8, table: u64, group: u64, key: [32]u8) !void {
        const payload = try self.message(challenge, table, group);
        root_signing.verify(key, &payload, self.signature) catch return error.InvalidTimelineOwner;
    }

    pub fn successor(self: @This(), a: std.mem.Allocator, prior: Intent, group: u64, key: [32]u8) !Intent {
        const challenge = try prior.digest(a);
        try self.verify(challenge, prior.table, group, key);
        if (prior.placement_epoch == std.math.maxInt(u64)) return error.InvalidTableTransitionFence;
        const routes = try a.dupe(Range, prior.ranges);
        errdefer a.free(routes);
        for (routes) |*r| {
            if (r.group != group) continue;
            if (std.meta.eql(self.placement, r.placement)) return error.InvalidTimelineOwner;
            r.placement = self.placement;
            r.primary_root = self.primary_root;
            break;
        } else return error.InvalidTimelineOwner;
        var next = prior;
        next.ranges = routes;
        next.placement_epoch += 1;
        next.previous = challenge;
        if (!next.sameCut(prior)) return error.InvalidTableTransitionFence;
        _ = try next.digest(a);
        return next;
    }
};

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

    /// Called by the ordered apply owner with a committed prepare and its
    /// independently resolved local placement. Never derive the physical
    /// target from a caller's proposed acknowledgment.
    pub fn install(a: std.mem.Allocator, intent: Intent, group: u64, placement: Placement, db: anytype, position: local.storage_db_apply_receipts.OrderedApplyReceipt, predecessor: u64, signer: root_signing.State) !Ack {
        const i = for (intent.ranges, 0..) |r, n| {
            if (r.group == group) break n;
        } else return error.InvalidTimelineOwner;
        const route = intent.ranges[i];
        if (placement.root != signer.root_incarnation or !std.meta.eql(route.placement, placement))
            return error.InvalidTimelineOwner;
        const installed = try intent.installReplica(a, route, db, position, predecessor);
        return sign(a, intent, i, installed, signer);
    }

    /// Reissue a lost receipt after election or log compaction. The raw
    /// route and primary checkpoint must independently identify the cut.
    /// This operation cannot install a baseline on a missing replica.
    pub fn recover(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, record: anytype, placement: Placement, db: anytype, signer: root_signing.State) !Ack {
        const group = record.fence.route.group_id;
        try record.verifyPreparation(a, intent, accepted);
        const ordinal = for (intent.ranges, 0..) |route, i| {
            if (route.group == group) break i;
        } else return error.InvalidTimelineOwner;
        const route = intent.ranges[ordinal];
        if (!std.meta.eql(route.placement, placement) or signer.root_incarnation != placement.root) return error.InvalidTimelineOwner;
        const installed = try db.verifyOrderedTimelineBaseline(.{
            .owner = .{ .lineage = (try intent.timeline()).lineage, .incarnation = try route.domain(intent.table) },
            .term = record.installed.term,
            .index = record.installed.index,
            .predecessor = 0,
        }, Time.tick(intent.baseline), route.bounds);
        return sign(a, intent, ordinal, installed, signer);
    }

    /// Only the ordered baseline installer supplies this result. A
    /// progress sample from an ordinary write is not an installation.
    pub fn sign(a: std.mem.Allocator, intent: Intent, ordinal: usize, installed: visibility.InstalledBaseline, signer: root_signing.State) !Ack {
        if (ordinal >= intent.ranges.len) return error.InvalidTableTransitionFence;
        const route = intent.ranges[ordinal];
        const point = installed.progress;
        const owner = visibility.Owner{ .lineage = (try intent.timeline()).lineage, .incarnation = try route.domain(intent.table) };
        if (!std.meta.eql(owner, point.owner) or signer.root_incarnation != route.placement.root or installed.binding.root != route.primary_root or
            !std.meta.eql(installed.binding.domain(), @as(?[16]u8, owner.incarnation)) or
            point.closed != Time.tick(intent.baseline) or point.last != point.closed)
            return error.InvalidTimelineBaseline;
        const pos = point.position;
        const payload = try message(try intent.digest(a), route.group, pos.term, pos.index);
        return .{ .term = pos.term, .index = pos.index, .signature = try signer.sign(&payload) };
    }

    /// The key is loaded from the current enrolled root in metadata
    /// apply. The submitted command cannot supply its own verifier.
    pub fn verify(self: Ack, digest: [32]u8, route: Range, public_key: [32]u8) !void {
        const payload = try message(digest, route.group, self.term, self.index);
        root_signing.verify(public_key, &payload, self.signature) catch return error.InvalidTimelineBaseline;
    }
};

/// Rebuild the entire command from the Raft projection. Never carry a
/// partial set of signatures across attempts. The range receiver must
/// independently verify the accepted preparation before mutating storage.
pub fn collect(a: std.mem.Allocator, group: u64, table: u64, pending: []const u8, driver: anytype) ![]u8 {
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const arena = scratch.allocator();
    const intent = try decode(arena, Intent, pending);
    if (intent.metadata_group != group or intent.table != table) return error.InvalidTableTransitionFence;
    const digest = try intent.digest(arena);
    const replies = try arena.alloc(Ack, intent.ranges.len);
    for (intent.ranges, replies) |route, *ack| {
        try driver.checkpoint();
        ack.* = try driver.install(intent, digest, route);
        if (ack.term == 0 or ack.index == 0) return error.InvalidTimelinePosition;
    }
    try driver.checkpoint();
    const result = try std.json.Stringify.valueAlloc(a, Activation{ .intent = intent, .acknowledgments = replies }, .{});
    errdefer a.free(result);
    if (result.len > 4 * 1024 * 1024) return error.InvalidTableTransitionFence;
    return result;
}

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
