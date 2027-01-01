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

//! A prepared cut names the owners responsible for installing a baseline
//! or successor. A new coordinator recovers those identities and collects
//! acknowledgments again. Readers require the published owner proofs.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const Timeline = local.common_topology_records.TableRecord.StatementTimeline;
const Placement = local.storage_read_consistency.ReadSafetyBarrier.Placement;
const OrderedPosition = local.storage_db_apply_receipts.OrderedApplyReceipt;
const visibility = local.storage_db_apply_receipts.visibility;
const Time = @FieldType(visibility.Progress, "closed");
const statement_seal = @import("statement_seal.zig");
pub const evidence_pages = @import("statement_evidence.zig");
pub const Witness = statement_seal.Witness;
pub const Seal = statement_seal.Seal;
pub const StatementSigner = statement_seal.StatementSigner;
pub const StatementPin = statement_seal.StatementPin;

/// A vote can come from an unpublished split daughter. The selected
/// physical store and both of its verifiers still have to be current.
pub const SignerClaim = struct {
    node: u64,
    store: u64,
    root: u128,
    classical: [32]u8,

    pub fn resolve(catalog: anytype, group: u64, member: anytype, budget: local.api_routing_budget.RoutingBudget) !StatementPin {
        const claim: SignerClaim = .{
            .node = member.node_id,
            .store = member.store_id,
            .root = member.replica_root_incarnation,
            .classical = member.replica_root_public_key,
        };
        const pin = try catalog.statementSignerPin(group, claim, budget) orelse return error.StatementStoreRootEnrollmentRequired;
        if (!pin.complete() or !std.meta.eql(claim.classical, pin.classical)) return error.InvalidTimelineOwner;
        return pin;
    }
};

const writePlacementJson = @import("../initial_placement.zig").writePlacementJson;

/// A reservation names one enrolled serving voter per parent. Recheck
/// its placement version, root and ordered voting and learner sets at apply.
/// This is admission evidence only. It cannot replace a signed freeze.
pub const SplitParent = struct {
    group: u64,
    placement: Placement,
    roster: [32]u8,

    pub const wire_bytes = 5 * 8 + 16 + 32;

    pub fn membership(voters: []const u64, learners: []const u64) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-split-membership/v1");
        for ([_][]const u64{ voters, learners }) |set| {
            number(&hash, set.len);
            for (set) |node| number(&hash, node);
        }
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }
};

/// Common to every voter. The WAL enrollment identity also includes the
/// local node and therefore cannot identify a configuration across owners.
pub const QuePaxaConfig = struct {
    epoch: u64,
    application: u64,
    roster: [32]u8,

    pub fn init(epoch: u64, application: u64, nodes: []const u64) !@This() {
        if (epoch == 0 or application == 0 or nodes.len == 0 or nodes.len > 255)
            return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-quepaxa-roster/v1");
        number(&hash, nodes.len);
        for (nodes, 0..) |node, i| {
            if (node == 0 or std.mem.indexOfScalar(u64, nodes[0..i], node) != null)
                return error.InvalidTimelineOwner;
            number(&hash, node);
        }
        var roster: [32]u8 = undefined;
        hash.final(&roster);
        return .{ .epoch = epoch, .application = application, .roster = roster };
    }

    fn bind(self: @This(), hash: *std.crypto.hash.Blake3) !void {
        if (self.epoch == 0 or self.application == 0 or std.mem.allEqual(u8, &self.roster, 0))
            return error.InvalidTimelineOwner;
        number(hash, self.epoch);
        number(hash, self.application);
        hash.update(&self.roster);
    }
};

pub const QuePaxaPrefix = struct {
    config: QuePaxaConfig,
    index: u64,
    hash: [32]u8,

    fn bind(self: @This(), h: *std.crypto.hash.Blake3) !void {
        if (self.index == 0 or std.mem.allEqual(u8, &self.hash, 0)) return error.InvalidTimelinePosition;
        try self.config.bind(h);
        number(h, self.index);
        h.update(&self.hash);
    }
};

/// The installation basis is the complete current route at one metadata
/// transaction. No query history can establish the initial visibility cut.
/// Apply validates this route again before accepting the installation.
pub const Base = struct {
    pub const Range = struct {
        group: u64,
        shard: u64,
        range: u64,
        bounds: [32]u8,
    };

    generation: u64,
    definition: [32]u8,
    ranges: []const @This().Range,
};

pub const Range = struct {
    group: u64,
    shard: u64,
    range: u64,
    bounds: [32]u8,
    /// Per-database root_identity.checkpoint. placement.root identifies
    /// the enclosing store's enrollment, shared by several databases.
    primary_root: u128,
    placement: Placement,
    quepaxa: ?QuePaxaConfig = null,

    pub fn jsonStringify(self: Range, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{"quepaxa"});
    }

    /// The Raft placement planner assigns the outgoing replica's slot
    /// to its replacement. Only a distinct node AND store can reuse it
    /// as a different replica. A remount at the selected site must keep
    /// the exact prepared roots. QuePaxa pins voter identity to its roster.
    pub fn bindsPlacement(self: Range, member: Placement) bool {
        return member.replica == self.placement.replica and
            (self.quepaxa != null or member.node == self.placement.node or member.store == self.placement.store);
    }

    pub fn domain(self: Range, table: u64) ![16]u8 {
        const binding = visibility.Binding{ .root = self.primary_root, .namespace = .{
            .table_id = table,
            .shard_id = self.shard,
            .range_id = self.range,
        } };
        return binding.domain() orelse error.InvalidTimelineOwner;
    }
};

/// Borrowed from the private QuePaxa checkpoint replay. This is never
/// part of a range, proof, or acknowledgment. Its owner must still be
/// replaying the original decision under the certified successor plan.
pub const InheritedSlot = struct {
    ptr: *const anyopaque,
    original: Range,
    position: OrderedPosition,
    require: *const fn (*const anyopaque, Intent, Range, Placement, OrderedPosition) anyerror!void,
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

    pub fn usesQuePaxa(self: Intent) bool {
        for (self.ranges) |route| if (route.quepaxa != null) return true;
        return false;
    }

    // Replacement can change the signer, never the logical owner cut,
    // activation epoch, definition or baseline. Force new signatures.
    pub fn sameCut(self: Intent, prior: Intent) bool {
        if (self.metadata_group != prior.metadata_group or self.table != prior.table or
            self.generation != prior.generation or self.baseline != prior.baseline or
            !std.meta.eql(self.definition, prior.definition) or !std.meta.eql(self.incarnation, prior.incarnation) or
            self.ranges.len != prior.ranges.len) return false;
        for (self.ranges, prior.ranges) |r, p| {
            if ((r.quepaxa == null) != (p.quepaxa == null)) return false;
            if (r.quepaxa) |next| {
                const old = p.quepaxa.?;
                if (next.application != old.application or next.epoch < old.epoch or
                    (next.epoch == old.epoch and !std.meta.eql(next.roster, old.roster))) return false;
            }
            if (std.meta.eql(r.placement, p.placement) and r.primary_root != p.primary_root) return false;
            if (r.group != p.group or r.shard != p.shard or r.range != p.range or !std.meta.eql(r.bounds, p.bounds)) return false;
        }
        return true;
    }

    /// All observations, including unchanged owners, must answer the
    /// same preparation. Never chain per-range epochs after a joint move.
    pub fn rebind(self: Intent, a: std.mem.Allocator, observations: []const OwnerProof.Observation) !?Intent {
        if (observations.len != self.ranges.len) return error.InvalidTimelineOwner;
        const challenge = try self.digest(a);
        const routes = try a.dupe(Range, self.ranges);
        errdefer a.free(routes);
        var changed = false;
        for (observations, routes) |observation, *route| {
            const previous_placement = route.placement;
            try observation.proof.applyOwner(self, challenge, route, observation.key);
            changed = changed or !std.meta.eql(route.placement, previous_placement);
        }
        if (!changed) {
            a.free(routes);
            return null;
        }
        return try self.withOwners(a, routes, challenge);
    }

    fn withOwners(self: Intent, a: std.mem.Allocator, routes: []const Range, challenge: [32]u8) !Intent {
        if (self.placement_epoch == std.math.maxInt(u64)) return error.InvalidTableTransitionFence;
        var next = self;
        next.ranges = routes;
        next.placement_epoch += 1;
        next.previous = challenge;
        if (!next.sameCut(self)) return error.InvalidTableTransitionFence;
        _ = try next.digest(a);
        return next;
    }

    /// Apply the committed range baseline on each replica. The caller
    /// resolves the local member and database under the apply lease at this
    /// position. Only the selected placement can sign the metadata receipt.
    pub fn installReplica(self: Intent, a: std.mem.Allocator, mounted: Range, db: anytype, position: local.storage_db_apply_receipts.OrderedApplyReceipt, predecessor: u64) !visibility.InstalledBaseline {
        return self.installOrderedReplica(a, mounted, db, position, predecessor, null);
    }

    pub fn installOrderedReplica(self: Intent, a: std.mem.Allocator, mounted: Range, db: anytype, position: OrderedPosition, predecessor: u64, inherited: ?InheritedSlot) !visibility.InstalledBaseline {
        _ = try self.digest(a);
        if (mounted.quepaxa) |config| if (position.term != config.epoch) return error.InvalidTimelinePosition;
        const expected = try self.validateOrderedMount(mounted, position, inherited);
        return db.applyOrderedTimelineBaseline(.{
            .owner = .{ .lineage = (try self.timeline()).lineage, .incarnation = try mounted.domain(self.table) },
            .term = position.term,
            .index = position.index,
            .predecessor = predecessor,
        }, Time.tick(self.baseline), expected.bounds);
    }

    /// Build an installation receipt from the local voter and primary.
    /// The placement is physical. The group and keyspace stay on this cut.
    /// Discovery verifies the signature and current enrollment first.
    /// A different live voter can drive rollback through its ordered
    /// group, but cannot certify a freeze on the absent voter's behalf.
    pub fn alternateParent(self: Intent, group: u64, observation: OwnerProof) !bool {
        if (observation.drained or observation.replacement) return error.InvalidTimelineOwner;
        const config = observation.config() orelse return error.InvalidTimelineOwner;
        const mounted = try self.mountedRange(group, observation.placement, observation.primary_root, config);
        const original = try self.validateMountedRange(mounted);
        return original.placement.node != mounted.placement.node;
    }

    pub fn mountedRange(self: Intent, group: u64, placement: Placement, primary_root: u128, config: QuePaxaConfig) !Range {
        var mounted = for (self.ranges) |candidate| {
            if (candidate.group == group) break candidate;
        } else return error.InvalidTimelineOwner;
        mounted.placement = placement;
        mounted.primary_root = primary_root;
        mounted.quepaxa = config;
        _ = try self.validateMountedRange(mounted);
        return mounted;
    }

    pub fn validateMountedRange(self: Intent, mounted: Range) !Range {
        return self.checkMount(mounted, null, null);
    }

    pub fn validateOrderedMount(self: Intent, mounted: Range, position: OrderedPosition, inherited: ?InheritedSlot) !Range {
        return self.checkMount(mounted, position, inherited);
    }

    fn checkMount(self: Intent, mounted: Range, position: ?OrderedPosition, inherited: ?InheritedSlot) !Range {
        const expected = for (self.ranges) |r| {
            if (r.group == mounted.group) break r;
        } else return error.InvalidTimelineOwner;
        if (mounted.primary_root == 0 or !std.meta.eql(expected.quepaxa, mounted.quepaxa)) return error.InvalidTimelineOwner;
        const p = mounted.placement;
        if (p.node == 0 or p.store == 0 or p.replica == 0 or p.version == 0 or p.root == 0 or
            mounted.shard != expected.shard or mounted.range != expected.range or !std.meta.eql(mounted.bounds, expected.bounds))
            return error.InvalidTimelineOwner;
        // Moving the selected database requires a new metadata preparation.
        // A different replica must never adopt its peer's physical root.
        if (inherited) |slot| {
            // A voter ordinal is local to one configuration. Only a
            // certified handoff can reuse it for another physical owner.
            const at = position orelse return error.InvalidTimelineOwner;
            if (!std.meta.eql(at, slot.position) or expected.group != slot.original.group or
                expected.shard != slot.original.shard or expected.range != slot.original.range or
                !std.meta.eql(expected.placement, slot.original.placement) or expected.primary_root != slot.original.primary_root or
                !std.meta.eql(expected.quepaxa, slot.original.quepaxa) or
                expected.quepaxa == null or p.replica != expected.placement.replica or
                p.node == expected.placement.node or p.store == expected.placement.store)
                return error.InvalidTimelineOwner;
            try slot.require(slot.ptr, self, expected, p, at);
        }
        if (inherited == null and expected.bindsPlacement(p)) {
            if (!std.meta.eql(mounted, expected)) return error.InvalidTimelineOwner;
        } else {
            if (p.root == expected.placement.root) return error.InvalidTimelineOwner;
            // Split siblings share a document namespace. A different
            // replica must not reuse either sibling's selected owner.
            for (self.ranges) |peer| {
                if (mounted.primary_root == peer.primary_root and mounted.shard == peer.shard and mounted.range == peer.range)
                    return error.InvalidTimelineOwner;
            }
        }
        return expected;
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
        if (self.metadata_group == 0 or self.baseline == 0 or self.ranges.len == 0 or self.ranges.len > evidence_pages.max_ranges)
            return error.InvalidTableTransitionFence;
        _ = try self.timeline();
        var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer groups.deinit(a);
        var domains: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
        defer domains.deinit(a);
        // Validation runs in short-lived request and replay arenas. Growing
        // two interleaved maps there strands every earlier allocation until
        // the whole turn ends. The cover has a checked, exact upper bound.
        try groups.ensureTotalCapacity(a, @intCast(self.ranges.len));
        try domains.ensureTotalCapacity(a, @intCast(self.ranges.len));
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-prepare/v2");
        hash.update(&self.incarnation);
        hash.update(&self.definition);
        if ((self.placement_epoch == 0) != (self.previous == null)) return error.InvalidTableTransitionFence;
        number(&hash, self.placement_epoch);
        if (self.previous) |prior| hash.update(&prior);
        for ([_]u64{ self.metadata_group, self.table, self.generation, self.baseline, self.ranges.len }) |n| number(&hash, n);
        for (self.ranges) |r| {
            const p = r.placement;
            const domain = try r.domain(self.table);
            if (groups.getOrPutAssumeCapacity(r.group).found_existing or
                domains.getOrPutAssumeCapacity(domain).found_existing)
                return error.InvalidTableTransitionFence;
            number(&hash, @intFromBool(r.quepaxa != null));
            if (r.quepaxa) |config| try config.bind(&hash);
            hash.update(&r.bounds);
            for ([_]u64{ r.group, r.shard, r.range, p.node, p.store, p.replica, p.version }) |n| {
                if (n == 0) return error.InvalidTableTransitionFence;
                number(&hash, n);
            }
            var signer: [16]u8 = undefined;
            if (p.root == 0) return error.InvalidTimelineOwner;
            std.mem.writeInt(u128, &signer, p.root, .big);
            hash.update(&signer);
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

    // One immutable record per topology change. Only reversing a merge
    // needs extra data: its disappeared namespace and binary divide.
    pub const Birth = struct {
        parent: [32]u8,
        decision: [32]u8,
        fence: u64,
        source: u64,
        child: u64,
        prior_epoch: u64,
        next_epoch: u64,

        kind: Split.Kind = .split,
        donor_left: bool = false,
        donor_physical: u64 = 0,
        donor_shard: u64 = 0,
        donor_range: u64 = 0,
        boundary_offset: u32 = 0,
        boundary_len: u32 = 0,

        pub const size = 137;
        pub fn at(bytes: []const u8, i: usize) Birth {
            const b = bytes[i * size ..][0..size];
            return .{
                .parent = b[0..32].*,
                .decision = b[32..64].*,
                .fence = std.mem.readInt(u64, b[64..72], .big),
                .source = std.mem.readInt(u64, b[72..80], .big),
                .child = std.mem.readInt(u64, b[80..88], .big),
                .prior_epoch = std.mem.readInt(u64, b[88..96], .big),
                .next_epoch = std.mem.readInt(u64, b[96..104], .big),
                .kind = if (b[104] == 0) .split else .merge,
                .donor_left = b[104] == 1,
                .donor_physical = std.mem.readInt(u64, b[105..113], .big),
                .donor_shard = std.mem.readInt(u64, b[113..121], .big),
                .donor_range = std.mem.readInt(u64, b[121..129], .big),
                .boundary_offset = std.mem.readInt(u32, b[129..133], .big),
                .boundary_len = std.mem.readInt(u32, b[133..137], .big),
            };
        }
    };

    // Keep the three regions independently prefix-comparable. No retired
    // placements, signatures, row images or full decisions enter a receipt.
    const History = struct {
        births: []const u8 = &.{},
        freezes: []const u8 = &.{},
        keys: []const u8 = &.{},
    };
    const max_changes = 4095;

    fn historyParts(raw: []const u8) !History {
        if (!std.mem.startsWith(u8, raw, "SAC5")) {
            if (std.mem.startsWith(u8, raw, "SAC") and !std.mem.startsWith(u8, raw, "SAC2")) return error.InvalidTableTransitionFence;
            return .{};
        }
        if (raw.len < 128 or raw.len > Split.Decision.limit) return error.InvalidTableTransitionFence;
        const end = raw.len - 4;
        const count: usize = std.mem.readInt(u32, raw[end..][0..4], .big);
        if (count == 0 or count > max_changes or end < 124 + count * (Birth.size + 32)) return error.InvalidTableTransitionFence;
        const proofs = 124 + count * Birth.size;
        const keys = proofs + count * 32;
        return .{ .births = raw[124..proofs], .freezes = raw[proofs..keys], .keys = raw[keys..end] };
    }

    pub fn lineage(bytes: []const u8) ![]const u8 {
        const parts = try historyParts(bytes);
        try validateHistory(parts);
        return parts.births;
    }

    fn validateHistory(parts: History) !void {
        var used: usize = 0;
        for (0..parts.births.len / Birth.size) |i| {
            const birth = Birth.at(parts.births, i);
            if (std.mem.allEqual(u8, parts.freezes[i * 32 ..][0..32], 0) or parts.births[i * Birth.size + 104] > 2 or
                birth.source == 0 or birth.child == 0 or birth.source == birth.child or
                birth.prior_epoch == 0 or birth.next_epoch == 0 or birth.prior_epoch == birth.next_epoch or
                birth.fence == 0 or birth.fence == std.math.maxInt(u64) or std.mem.allEqual(u8, &birth.decision, 0))
                return error.InvalidTableTransitionFence;
            if (i != 0) {
                const last = Birth.at(parts.births, i - 1);
                if (last.next_epoch != birth.prior_epoch or birth.fence -| last.fence < 2) return error.InvalidTableTransitionFence;
            }
            if (birth.kind == .split) {
                if (birth.donor_physical != 0 or birth.donor_shard != 0 or birth.donor_range != 0 or
                    birth.boundary_offset != 0 or birth.boundary_len != 0) return error.InvalidTableTransitionFence;
            } else {
                if (birth.donor_physical == 0 or birth.donor_shard == 0 or birth.donor_range == 0 or
                    birth.boundary_offset != used or birth.boundary_len == 0 or birth.boundary_len > parts.keys.len - used)
                    return error.InvalidTableTransitionFence;
                used += birth.boundary_len;
            }
        }
        if (used != parts.keys.len) return error.InvalidTableTransitionFence;
    }

    pub fn boundaries(raw: []const u8) ![]const u8 {
        return (try historyParts(raw)).keys;
    }

    pub fn boundary(raw: []const u8, birth: Birth) ![]const u8 {
        const keys = try boundaries(raw);
        const pos: usize = birth.boundary_offset;
        if (birth.kind != .merge or birth.boundary_len == 0 or pos > keys.len or birth.boundary_len > keys.len - pos)
            return error.InvalidTableTransitionFence;
        return keys[pos..][0..birth.boundary_len];
    }

    /// Check the lineage budget before sealing any parent. Publication
    /// repeats the same checks against the actual predecessor.
    pub fn checkSuccessor(previous: []const u8, cut: Split) !void {
        _ = try reserve(previous, cut);
    }

    // Nomination has the validated receipt and the divide before it can
    // bind a new owner cover. Check the same space as publication.
    pub fn checkSuccessorCapacity(previous: []const u8, boundary_len: usize) !void {
        _ = try successorLength(try historyParts(previous), boundary_len);
    }

    fn successorLength(old: History, extra: usize) !usize {
        const count = old.births.len / Birth.size;
        if (count >= max_changes) return error.InvalidTableTransitionFence;
        const length = 128 + (count + 1) * (Birth.size + 32) + old.keys.len;
        if (length > Split.Decision.limit or extra > Split.Decision.limit - length) return error.InvalidTableTransitionFence;
        return length + extra;
    }

    fn reserve(previous: []const u8, cut: Split) !struct { prior: Receipt, history: History, length: usize } {
        const prior = try read(previous) orelse return error.InvalidTableTransitionFence;
        try cut.validateTransition(prior.generation);
        const old = try historyParts(previous);
        const count = old.births.len / Birth.size;
        if (count != 0) {
            const last = Birth.at(old.births, count - 1);
            if (last.next_epoch != cut.prior_epoch or cut.fence_generation -| last.fence < 2)
                return error.InvalidTableTransitionFence;
        }
        return .{ .prior = prior, .history = old, .length = try successorLength(old, if (cut.kind == .merge) cut.boundary.len else 0) };
    }

    pub fn successor(self: @This(), a: std.mem.Allocator, previous: []const u8, cut: Split, decision: [32]u8, freeze: [32]u8) ![]u8 {
        const space = try reserve(previous, cut);
        const prior = space.prior;
        const old = space.history;
        const count = old.births.len / Birth.size;
        var expected = self;
        expected.digest = prior.digest;
        if (!std.meta.eql(expected, prior) or std.meta.eql(prior.digest, self.digest) or std.mem.allEqual(u8, &decision, 0))
            return error.InvalidTableTransitionFence;
        if (std.mem.allEqual(u8, &freeze, 0)) return error.InvalidTableTransitionFence;
        const divide = if (cut.kind == .merge) cut.boundary else "";
        const proofs = 124 + old.births.len + Birth.size;
        const keys = proofs + old.freezes.len + 32;
        const result = try a.alloc(u8, space.length);
        result[0..124].* = self.encode();
        result[0..4].* = "SAC5".*;
        @memcpy(result[124..][0..old.births.len], old.births);
        const entry = result[124 + old.births.len .. proofs];
        entry[0..32].* = prior.digest;
        entry[32..64].* = decision;
        inline for (.{ cut.fence_generation, cut.source, cut.destination.group, cut.prior_epoch, cut.next_epoch }, 0..) |v, i| std.mem.writeInt(u64, entry[64 + i * 8 ..][0..8], v, .big);
        entry[104] = if (cut.kind == .split) 0 else if (cut.donor_left) 1 else 2;
        inline for (.{ cut.donor_physical, cut.donor_shard, cut.donor_range }, 0..) |v, i| std.mem.writeInt(u64, entry[105 + i * 8 ..][0..8], v, .big);
        std.mem.writeInt(u32, entry[129..133], if (cut.kind == .merge) @intCast(old.keys.len) else 0, .big);
        std.mem.writeInt(u32, entry[133..137], @intCast(divide.len), .big);
        @memcpy(result[proofs..][0..old.freezes.len], old.freezes);
        result[keys - 32 ..][0..32].* = freeze;
        @memcpy(result[keys..][0..old.keys.len], old.keys);
        @memcpy(result[keys + old.keys.len ..][0..divide.len], divide);
        std.mem.writeInt(u32, result[result.len - 4 ..][0..4], @intCast(count + 1), .big);
        return result;
    }

    pub fn read(raw: []const u8) !?@This() {
        return (try readHistory(raw) orelse return null).receipt;
    }

    /// Return the validated receipt and its parallel proof arrays together.
    pub fn readHistory(raw: []const u8) !?struct { receipt: Receipt, history: History } {
        const history = try historyParts(raw);
        try validateHistory(history);
        const bytes = if (history.births.len != 0) raw[0..124] else raw;
        if (history.births.len == 0 and !std.mem.startsWith(u8, bytes, "SAC2")) return null;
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
        return .{ .receipt = receipt, .history = history };
    }
};

/// Derive the entire next cover from the current receipt. A topology
/// change advances the route epoch for surviving ranges too. Never accept a caller
/// supplied replacement cover, or re-derive the activation generation from
/// the current table generation. The caller owns next.ranges.
pub const Split = struct {
    pub const Kind = enum { split, merge };

    kind: Kind = .split,
    fence_generation: u64,
    prior_epoch: u64,
    next_epoch: u64,
    transition: u64,
    attempt: u64,
    source: u64,
    destination: Range,
    start: []const u8,
    boundary: []const u8,
    end: []const u8,
    // A merge removes source and preserves the exact destination owner.
    // The metadata transaction also checks donor_physical against the
    // range row, since the logical namespace can differ after a split.
    donor_left: bool = false,
    donor_physical: u64 = 0,
    donor_shard: u64 = 0,
    donor_range: u64 = 0,

    /// Caller owns the encoded decision. The verification key comes from
    /// historical enrollment in the same metadata snapshot as the cut.
    pub const Delivery = struct {
        decision: []u8,
        parent_key: StatementPin,
        other_parent_key: ?StatementPin = null,

        /// Request-local only. Carry the validated cut through the worker
        /// so accepting the cluster identity and installing the successor
        /// do not parse the full cover again. The wire remains unchanged.
        pub const Checked = struct {
            delivery: Delivery,
            decision: Decision,
            plan: Prepared,
        };

        pub fn checkInArena(self: Delivery, a: std.mem.Allocator, table: u64, group: u64, expected: [32]u8) !Checked {
            if (!std.meta.eql(Publication.identity(self.decision), expected)) return error.InvalidTableTransitionFence;
            const parsed = try Decision.readPrepared(a, self.decision);
            if (parsed.decision.prior.table != table) return error.InvalidTableTransitionFence;
            try Parents.verifyDelivery(&parsed.plan, group, &parsed.decision, self.parent_key, self.other_parent_key);
            return .{ .delivery = self, .decision = parsed.decision, .plan = parsed.plan };
        }

        // The owner boundary carries a counted key vector in delivery order.
        // An unaffected range in a merge still verifies only one predecessor.
        pub fn encodeProjection(self: Delivery, a: std.mem.Allocator) ![]u8 {
            const count: u8 = if (self.other_parent_key != null) 2 else 1;
            if (self.decision.len > Decision.limit or !Decision.hasHeader(self.decision))
                return error.InvalidTableTransitionFence;
            const start: usize = 1 + @as(usize, count) * StatementPin.wire_len;
            const bytes = try a.alloc(u8, start + self.decision.len);
            bytes[0] = count;
            self.parent_key.write(bytes[1..65]);
            if (self.other_parent_key) |key| key.write(bytes[65..129]);
            @memcpy(bytes[start..], self.decision);
            return bytes;
        }

        pub fn decodeProjection(a: std.mem.Allocator, bytes: []const u8, expected: [32]u8) !Delivery {
            if (bytes.len == 0 or (bytes[0] != 1 and bytes[0] != 2)) return error.StorageKernelFailure;
            const start: usize = 1 + @as(usize, bytes[0]) * StatementPin.wire_len;
            if (bytes.len < start + 4 or bytes.len > start + Decision.limit or !Decision.hasHeader(bytes[start..]))
                return error.StorageKernelFailure;
            if (!std.meta.eql(Publication.identity(bytes[start..]), expected)) return error.InvalidTableTransitionFence;
            return .{
                .decision = try a.dupe(u8, bytes[start..]),
                .parent_key = StatementPin.read(bytes[1..65]),
                .other_parent_key = if (bytes[0] == 2) StatementPin.read(bytes[65..129]) else null,
            };
        }
    };

    /// Exact authorities used by the local successor. The catalog delivers
    /// the receiver's key first. Normalize both keys and proofs to cover order
    /// once, before the same proof is consumed by raw and native apply.
    pub const Parents = struct {
        proofs: []const Frozen,
        keys: [2]StatementPin,
        sequence: u64,

        pub fn select(plan: *const Prepared, group: u64, decision: *const Decision, key: StatementPin, donor_key: ?StatementPin) !Parents {
            const indexes = try plan.predecessors(group);
            const span = try evidence_pages.Window.parents(plan, group);
            const proofs = if (decision.delivered_to) |receiver| blk: {
                if (receiver != group or decision.proofs.len != span.count) return error.InvalidTimelineOwner;
                break :blk decision.proofs;
            } else blk: {
                if (decision.proofs.len != plan.prior.ranges.len) return error.InvalidTimelineRecord;
                break :blk decision.proofs[span.first..][0..span.count];
            };
            if (indexes.donor != null) {
                var keys: [2]StatementPin = undefined;
                keys[plan.receiver_slot] = key;
                keys[1 - plan.receiver_slot] = donor_key orelse return error.InvalidTimelineOwner;
                return .{ .proofs = proofs, .keys = keys, .sequence = decision.sequence };
            }
            if (donor_key != null) return error.InvalidTimelineOwner;
            return single(&proofs[0], key, decision.sequence);
        }

        pub fn verifyDelivery(plan: *const Prepared, group: u64, decision: *const Decision, key: StatementPin, donor_key: ?StatementPin) !void {
            const parents = try select(plan, group, decision, key, donor_key);
            const start = if (parents.proofs.len == 2) plan.parent_start else (try plan.predecessors(group)).primary;
            for (parents.proofs, 0..) |proof, i|
                try proof.verify(plan, start + i, parents.sequence, parents.keys[i]);
        }

        pub fn single(proof: *const Frozen, key: StatementPin, seq: u64) Parents {
            return .{ .proofs = proof[0..1], .keys = .{ key, key }, .sequence = seq };
        }

        pub fn derive(self: *const Parents, plan: *const Prepared, mounted: Range, predecessor: u64, position: local.storage_db_apply_receipts.OrderedApplyReceipt) !Successor {
            return self.deriveOrdered(plan, mounted, predecessor, position, null);
        }

        pub fn deriveOrdered(self: *const Parents, plan: *const Prepared, mounted: Range, predecessor: u64, position: OrderedPosition, inherited: ?InheritedSlot) !Successor {
            if (self.proofs.len == 0 or self.proofs.len > 2) return error.InvalidTimelineOwner;
            return Installed.derive(plan, mounted, self.proofs, self.keys[0..self.proofs.len], self.sequence, predecessor, position, inherited);
        }

        pub fn recover(self: *const Parents, a: std.mem.Allocator, plan: *const Prepared, range: Range, record: anytype, db: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Installed {
            if (self.proofs.len == 0 or self.proofs.len > 2) return error.InvalidTimelineOwner;
            return Installed.recoverFrom(a, plan, range, self.proofs, self.keys[0..self.proofs.len], self.sequence, record, db, signer, prefix);
        }
    };

    pub const Prepared = struct {
        kind: Kind = .split,
        // Relative to parent_start in the old cover, even when the
        // receiver is the right range. Both proofs remain in key order.
        parent_start: usize = 0,
        receiver_slot: usize = 0,
        plan: [32]u8,
        prior_cut: [32]u8,
        // Retain the physical digests that formed plan. A later replay
        // compares against them instead of hashing each side twice.
        prior_preparation: [32]u8,
        next_preparation: [32]u8,
        prior_epoch: u64,
        next_epoch: u64,
        // Borrow the already checked activation cover. Never deserialize
        // Prepared from a peer. Recompute it under the metadata fence.
        prior: Intent,
        next: Intent,
        source: u64,
        destination: u64,
        boundary: []const u8,
        end: []const u8,
        destination_bounds: [32]u8,
        transition: u64,
        attempt: u64,

        /// A split child inherits its source. A merged receiver keeps its
        /// own identity and additionally proves the donor's frozen cut.
        /// The donor itself never receives an installation.
        pub fn predecessors(self: *const Prepared, group: u64) !struct { primary: usize, donor: ?usize = null } {
            if (self.kind == .merge) {
                if (group == self.source) return error.InvalidTimelineOwner;
                if (group == self.destination) return .{
                    .primary = self.parent_start + self.receiver_slot,
                    .donor = self.parent_start + 1 - self.receiver_slot,
                };
            }
            const parent = if (group == self.destination) self.source else group;
            for (self.prior.ranges, 0..) |range, i| {
                if (range.group == parent) return .{ .primary = i };
            }
            return error.InvalidTimelineOwner;
        }

        pub fn mergeScope(self: *const Prepared) @FieldType(visibility.Receiver, "merge_producer") {
            std.debug.assert(self.kind == .merge);
            const pair = self.prior.ranges[self.parent_start..][0..2];
            const donor = pair[1 - self.receiver_slot];
            const receiver = pair[self.receiver_slot];
            return .{
                .transition = self.transition,
                .donor_group = donor.group,
                .receiver_group = receiver.group,
                .donor = .{ .table_id = self.prior.table, .shard_id = donor.shard, .range_id = donor.range },
                .receiver = .{ .table_id = self.prior.table, .shard_id = receiver.shard, .range_id = receiver.range },
            };
        }

        fn isMergeParent(self: *const Prepared, group: u64) bool {
            return self.kind == .merge and (group == self.source or group == self.destination);
        }
    };

    /// Persist before asking any parent to freeze. The sequence and
    /// physical placements must survive a metadata leadership change.
    /// Resolved after capturing the data-leader prefix. Only rollback
    /// carries a challenge for an unsealed acknowledgment.
    /// Discovery for a private receiver. The committed freeze binds the
    /// donor and its signing root. The endpoint is only a routing hint.
    pub const Donor = struct {
        uri: []const u8,
        key: StatementPin,
    };

    pub const ParentGrant = struct {
        donor: ?Donor = null,
        descriptor: ParentDescriptor,
        retirement: ?[32]u8,
    };

    // An early abort has no successor topology or seal sequence. Bind
    // the current owner cover to the exact rolling-back Raft row. The
    // split key lives outside JSON because range keys need not be UTF-8.
    pub const EarlyAbort = struct {
        prior: Intent,
        generation: u64,
        transition: u64,
        attempt: u64,
        source: u64,
        destination: u64,
        row: [32]u8,
    };

    pub const ParentDescriptor = union(enum) {
        frozen: Freeze,
        aborting: struct { header: EarlyAbort, start: []const u8, boundary: []const u8, end: []const u8 },

        pub fn cover(self: @This()) Intent {
            return switch (self) {
                .frozen => |value| value.prior,
                .aborting => |value| value.header.prior,
            };
        }

        pub fn generation(self: @This()) u64 {
            return switch (self) {
                .frozen => |value| value.split.fence_generation,
                .aborting => |value| value.header.generation,
            };
        }

        pub fn encode(self: @This(), a: std.mem.Allocator) ![]u8 {
            if (self == .frozen) return self.frozen.encode(a);
            const value = self.aborting;
            const json = try std.json.Stringify.valueAlloc(a, value.header, .{});
            defer a.free(json);
            // This transient grant can precede the very first projection
            // of the source range. Bind the original binary keys as well.
            const length = 16 + json.len + value.start.len + value.boundary.len + value.end.len;
            if (value.boundary.len == 0 or length > Decision.limit) return error.InvalidTableTransitionFence;
            const bytes = try a.alloc(u8, length);
            @memcpy(bytes[0..4], "SAR2");
            var pos: usize = 16;
            for ([_][]const u8{ json, value.start, value.end }, 0..) |part, i| {
                std.mem.writeInt(u32, bytes[4 + i * 4 ..][0..4], @intCast(part.len), .big);
                @memcpy(bytes[pos..][0..part.len], part);
                pos += part.len;
            }
            @memcpy(bytes[pos..], value.boundary);
            return bytes;
        }

        pub fn read(a: std.mem.Allocator, bytes: []const u8, retire: bool) !@This() {
            if (!std.mem.startsWith(u8, bytes, "SAR2")) return .{ .frozen = try Freeze.read(a, bytes) };
            if (!retire or bytes.len <= 16 or bytes.len > Decision.limit) return error.InvalidTableTransitionFence;
            var parts: [3][]const u8 = undefined;
            var pos: usize = 16;
            for (&parts, 0..) |*part, i| {
                const n: usize = std.mem.readInt(u32, bytes[4 + i * 4 ..][0..4], .big);
                if (n >= bytes.len - pos) return error.InvalidTableTransitionFence;
                part.* = bytes[pos..][0..n];
                pos += n;
            }
            const h = try decode(a, EarlyAbort, parts[0]);
            if (h.transition == 0 or h.attempt == 0 or h.source == 0 or h.destination == 0 or h.source == h.destination)
                return error.InvalidTableTransitionFence;
            _ = try h.prior.digest(a);
            return .{ .aborting = .{ .header = h, .start = parts[1], .end = parts[2], .boundary = bytes[pos..] } };
        }
    };

    /// The source can advance between copy selection and the ordered
    /// seal. Only a signed, strictly later cursor authorizes cancellation.
    /// A generic owner inspection cannot mint either copy assertion.
    pub const CopyProof = struct {
        sequence: u64,
        owner: OwnerProof,

        pub const Role = enum { advanced, source, destination, ineligible };

        // Each side derives this from its own linearizable row. Neither
        // an old attempt nor the opposite side can answer the challenge.
        pub fn challengeFor(nonce: [32]u8, row: anytype) ![32]u8 {
            const contract = row.table_contract;
            try contract.validateForSplit();
            if (row.phase != .replay_deltas or row.rollback_reason != null or row.transition_id == 0 or row.attempt_epoch == 0 or
                row.source_group_id == 0 or row.destination_group_id == 0 or row.source_group_id == row.destination_group_id or
                std.mem.allEqual(u8, &nonce, 0)) return error.InvalidTableTransitionFence;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("antfly/statement-copy-attempt/v1");
            hash.update(&nonce);
            for ([_]u64{ row.transition_id, row.attempt_epoch, row.source_group_id, row.destination_group_id, contract.table_id, contract.source_identity.shard_id, contract.source_identity.range_id, contract.target_identity.shard_id, contract.target_identity.range_id, @backingInt(contract.integrity_protocol) }) |n| number(&hash, n);
            for ([_][]const u8{ contract.table_name, contract.schema_json, contract.read_schema_json, contract.indexes_json, row.split_key orelse return error.InvalidTableTransitionFence, row.source_range_end orelse "" }) |bytes| {
                number(&hash, bytes.len);
                hash.update(bytes);
            }
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            return digest;
        }

        fn message(self: @This(), role: Role, challenge: [32]u8, table: u64, group: u64) ![32]u8 {
            if (self.owner.drained or self.owner.replacement or std.mem.allEqual(u8, &challenge, 0)) return error.InvalidTimelineOwner;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(&challenge);
            number(&hash, self.sequence);
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            // A discovery probe can sign an arbitrary challenge. Keep copy
            // roles separate from that API even on the same mounted prefix.
            if (self.owner.quepaxa != null) return self.owner.prefixDomainMessage(digest, table, group, switch (role) {
                .advanced => "antfly/statement-quepaxa-copy-advanced/v1",
                .ineligible => "antfly/statement-quepaxa-merge-ineligible/v1",
                .source => "antfly/statement-quepaxa-copy-source/v1",
                .destination => "antfly/statement-quepaxa-copy-destination/v1",
            });
            return self.owner.domainMessage(digest, table, group, switch (role) {
                .advanced => "antfly/statement-copy-advanced/v1",
                .ineligible => "antfly/statement-merge-ineligible/v1",
                .source => "antfly/statement-copy-source/v1",
                .destination => "antfly/statement-copy-destination/v1",
            });
        }

        pub fn sign(role: Role, sequence: u64, challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: *const StatementSigner) !@This() {
            return signAt(role, sequence, challenge, table, group, placement, primary_root, term, signer, null);
        }

        pub fn signPrefix(role: Role, sequence: u64, challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, prefix: QuePaxaPrefix, signer: *const StatementSigner) !@This() {
            return signAt(role, sequence, challenge, table, group, placement, primary_root, 0, signer, prefix);
        }

        fn signAt(role: Role, sequence: u64, challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !@This() {
            if (signer.root.root_incarnation != placement.root) return error.InvalidTimelineOwner;
            var proof = @This(){ .sequence = sequence, .owner = .{ .placement = placement, .primary_root = primary_root, .term = term, .signature = undefined, .quepaxa = prefix } };
            const payload = try proof.message(role, challenge, table, group);
            proof.owner.signature = try Seal.issue(.statement_copy, signer, payload);
            return proof;
        }

        pub fn verify(self: @This(), role: Role, challenge: [32]u8, table: u64, group: u64, key: StatementPin) !void {
            if (self.owner.quepaxa != null) return error.InvalidTimelineOwner;
            try self.verifySignature(role, challenge, table, group, key);
        }

        pub fn verifyPrefix(self: @This(), role: Role, challenge: [32]u8, table: u64, group: u64, key: StatementPin, expected: QuePaxaConfig) !void {
            if (!std.meta.eql(self.owner.config(), @as(?QuePaxaConfig, expected))) return error.InvalidTimelineOwner;
            try self.verifySignature(role, challenge, table, group, key);
        }

        fn verifySignature(self: @This(), role: Role, challenge: [32]u8, table: u64, group: u64, key: StatementPin) !void {
            const payload = try self.message(role, challenge, table, group);
            self.owner.signature.verify(.statement_copy, key, payload) catch return error.InvalidTimelineOwner;
        }

        pub fn verifyAdvance(self: @This(), id: [32]u8, table: u64, route: Range, selected: u64, key: StatementPin) !void {
            if (self.sequence <= selected) return error.InvalidTimelineOwner;
            try self.verifyParent(.advanced, id, table, route, key);
        }

        pub fn verifyIneligible(self: @This(), id: [32]u8, table: u64, route: Range, key: StatementPin) !void {
            if (self.sequence != 0) return error.InvalidTimelineOwner;
            try self.verifyParent(.ineligible, id, table, route, key);
        }

        fn verifyParent(self: @This(), role: Role, id: [32]u8, table: u64, route: Range, key: StatementPin) !void {
            if (self.owner.primary_root != route.primary_root or !std.meta.eql(self.owner.placement, route.placement)) return error.InvalidTimelineOwner;
            if (route.quepaxa) |expected| return self.verifyPrefix(role, id, table, route.group, key, expected);
            try self.verify(role, id, table, route.group, key);
        }
    };

    pub const Freeze = struct {
        pub fn hasHeader(bytes: []const u8) bool {
            return std.mem.startsWith(u8, bytes, "SSF2") or std.mem.startsWith(u8, bytes, "SMF1");
        }

        prior: Intent,
        split: Split,
        sequence: u64,

        pub fn identity(bytes: []const u8) [32]u8 {
            var out: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(bytes, &out, .{});
            return out;
        }

        // Every cover uses the same owner record. Raft leaves the
        // configuration and frozen prefix fields zero. A QuePaxa owner
        // must supply the whole configuration and its committed prefix.
        fn writeHeader(self: Freeze, a: std.mem.Allocator, w: *std.Io.Writer, magic: *const [4]u8) !Prepared {
            const prior = self.prior;
            const cut = self.split;
            const plan = try cut.prepare(a, Receipt.from(prior), prior);
            errdefer a.free(plan.next.ranges);
            try w.writeAll(magic);
            try w.writeAll(&prior.incarnation);
            try w.writeAll(&prior.definition);
            for ([_]u64{ prior.metadata_group, prior.table, prior.generation, prior.baseline, prior.placement_epoch }) |n| try w.writeInt(u64, n, .big);
            if (prior.previous) |previous| try w.writeAll(&previous);
            for ([_]u64{ cut.fence_generation, cut.prior_epoch, cut.next_epoch, cut.transition, cut.attempt, cut.source, self.sequence }) |n| try w.writeInt(u64, n, .big);
            if (cut.kind == .merge) {
                try w.writeByte(@intFromBool(cut.donor_left));
                for ([_]u64{ cut.donor_physical, cut.donor_shard, cut.donor_range }) |n| try w.writeInt(u64, n, .big);
            }
            try Decision.writeRange(w, cut.destination);
            for ([_][]const u8{ cut.start, cut.boundary, cut.end }) |key| {
                if (key.len > Decision.limit or w.end + key.len > Decision.limit) return error.InvalidTableTransitionFence;
                try w.writeInt(u32, @intCast(key.len), .big);
                try w.writeAll(key);
            }
            try w.writeInt(u32, @intCast(prior.ranges.len), .big);
            // Reserve room for every signature, position and clock pair.
            if (w.end + prior.ranges.len * Decision.recordSize(true, prior.ranges.len) + Decision.copySize(cut.kind) > Decision.bodyLimit(prior.ranges.len)) return error.InvalidTableTransitionFence;
            return plan;
        }

        pub fn encode(self: Freeze, a: std.mem.Allocator) ![]u8 {
            var buf: std.Io.Writer.Allocating = .init(a);
            defer buf.deinit();
            if (self.split.kind == .merge and self.sequence != 0) return error.InvalidTableTransitionFence;
            const plan = try self.writeHeader(a, &buf.writer, if (self.split.kind == .merge) "SMF1" else "SSF2");
            defer a.free(plan.next.ranges);
            for (self.prior.ranges) |route| try Decision.writeRange(&buf.writer, route);
            return buf.toOwnedSlice();
        }

        fn parseOwner(r: *std.Io.Reader, comptime signed: bool, merge: bool) !Freeze {
            var prior: Intent = undefined;
            prior.ranges = &.{};
            prior.incarnation = (try r.take(32))[0..32].*;
            prior.definition = (try r.take(32))[0..32].*;
            prior.metadata_group = try r.takeInt(u64, .big);
            prior.table = try r.takeInt(u64, .big);
            prior.generation = try r.takeInt(u64, .big);
            prior.baseline = try r.takeInt(u64, .big);
            prior.placement_epoch = try r.takeInt(u64, .big);
            prior.previous = if (prior.placement_epoch != 0) (try r.take(32))[0..32].* else null;
            var cut = Split{
                .kind = if (merge) .merge else .split,
                .fence_generation = try r.takeInt(u64, .big),
                .prior_epoch = try r.takeInt(u64, .big),
                .next_epoch = try r.takeInt(u64, .big),
                .transition = try r.takeInt(u64, .big),
                .attempt = try r.takeInt(u64, .big),
                .source = try r.takeInt(u64, .big),
                .destination = undefined,
                .start = "",
                .boundary = "",
                .end = "",
            };
            const sequence = try r.takeInt(u64, .big);
            if (merge) {
                if ((sequence != 0) != signed) return error.InvalidTableTransitionFence;
                const side = try r.takeByte();
                if (side > 1) return error.InvalidTableTransitionFence;
                cut.donor_left = side == 1;
                cut.donor_physical = try r.takeInt(u64, .big);
                cut.donor_shard = try r.takeInt(u64, .big);
                cut.donor_range = try r.takeInt(u64, .big);
            }
            cut.destination = try Decision.readRange(r);
            return .{ .prior = prior, .split = cut, .sequence = sequence };
        }

        /// The destination can be absent from the range index until split
        /// publication. Read only the fixed owner prefix of a committed row.
        pub fn pendingDestination(bytes: []const u8, comptime signed: bool) !u64 {
            const valid = if (signed) (try evidence_pages.Projection.read(bytes)).receiver == null and Decision.hasHeader(bytes) else hasHeader(bytes);
            if (!valid or bytes.len > Decision.limit) return error.InvalidTableTransitionFence;
            var r: std.Io.Reader = .fixed(bytes[4..]);
            const header = parseOwner(&r, signed, bytes[1] == 'M') catch return error.InvalidTableTransitionFence;
            return header.split.destination.group;
        }

        fn parseHeader(a: std.mem.Allocator, r: *std.Io.Reader, comptime signed: bool, merge: bool) !struct { request: Freeze, ranges: []Range } {
            const header = try parseOwner(r, signed, merge);
            var prior = header.prior;
            var cut = header.split;
            const sequence = header.sequence;
            inline for (.{ "start", "boundary", "end" }) |field| {
                const len = try r.takeInt(u32, .big);
                if (len > r.bufferedLen()) return error.InvalidTableTransitionFence;
                @field(cut, field) = try a.dupe(u8, try r.take(len));
            }
            const count = try r.takeInt(u32, .big);
            const extra = if (signed) Decision.copySize(cut.kind) else 0;
            if (count == 0 or count > evidence_pages.max_ranges or r.bufferedLen() != @as(usize, count) * Decision.recordSize(signed, count) + extra)
                return error.InvalidTableTransitionFence;
            const ranges = try a.alloc(Range, count);
            prior.ranges = ranges;
            return .{ .request = .{ .prior = prior, .split = cut, .sequence = sequence }, .ranges = ranges };
        }

        /// Arena owned. This checks framing, not metadata authority.
        pub fn read(a: std.mem.Allocator, bytes: []const u8) !Freeze {
            const merge = std.mem.startsWith(u8, bytes, "SMF1");
            if (bytes.len > Decision.limit or !hasHeader(bytes)) return error.InvalidTableTransitionFence;
            var r: std.Io.Reader = .fixed(bytes[4..]);
            const header = parseHeader(a, &r, false, merge) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidTableTransitionFence,
            };
            const freeze = header.request;
            if (bytes.len + freeze.prior.ranges.len * (Decision.recordSize(true, freeze.prior.ranges.len) - Decision.recordSize(false, freeze.prior.ranges.len)) + Decision.copySize(freeze.split.kind) > Decision.bodyLimit(freeze.prior.ranges.len))
                return error.InvalidTableTransitionFence;
            for (header.ranges) |*route| route.* = try Decision.readRange(&r);
            const plan = try freeze.split.prepare(a, Receipt.from(freeze.prior), freeze.prior);
            defer a.free(plan.next.ranges);
            return freeze;
        }
    };

    /// The Raft proposal and the in-flight recovery record use one bounded
    /// canonical encoding. Keys are arbitrary bytes and clocks are u128.
    /// Neither a derived next cover nor a peer-selected signer is authority.
    pub const Decision = struct {
        pub fn hasHeader(bytes: []const u8) bool {
            const projection = evidence_pages.Projection.read(bytes) catch return false;
            return std.mem.startsWith(u8, projection.compact, "SSD2") or std.mem.startsWith(u8, projection.compact, "SMD1");
        }

        pub fn isSplit(bytes: []const u8) bool {
            const projection = evidence_pages.Projection.read(bytes) catch return false;
            return std.mem.startsWith(u8, projection.compact, "SSD2");
        }

        prior: Intent,
        split: Split,
        sequence: u64,
        proofs: []const Frozen,
        delivered_to: ?u64 = null,

        const limit = 4 * 1024 * 1024;
        fn copySize(kind: Kind) usize {
            return if (kind == .merge) 32 else 0;
        }

        fn bodyLimit(count: usize) usize {
            // Even a two-parent successor must fit the existing delivery cap.
            return limit - if (count > evidence_pages.per_page) @as(usize, evidence_pages.Projection.max_extra) else 0;
        }

        fn recordSize(comptime signed: bool, count: usize) usize {
            return if (signed) 168 + 80 + evidence_pages.sealBytes(count) else 168;
        }

        fn writeRange(w: *std.Io.Writer, route: Range) !void {
            const p = route.placement;
            for ([_]u64{ route.group, route.shard, route.range, p.node, p.store, p.replica, p.version }) |n| try w.writeInt(u64, n, .big);
            try w.writeInt(u128, route.primary_root, .big);
            try w.writeInt(u128, p.root, .big);
            try w.writeAll(&route.bounds);
            if (route.quepaxa) |config| {
                try w.writeInt(u64, config.epoch, .big);
                try w.writeInt(u64, config.application, .big);
                try w.writeAll(&config.roster);
            } else try w.writeAll(&@as([48]u8, @splat(0)));
        }

        fn readRange(r: *std.Io.Reader) !Range {
            const group = try r.takeInt(u64, .big);
            const shard = try r.takeInt(u64, .big);
            const range = try r.takeInt(u64, .big);
            const node = try r.takeInt(u64, .big);
            const store = try r.takeInt(u64, .big);
            const replica = try r.takeInt(u64, .big);
            const version = try r.takeInt(u64, .big);
            const primary_root = try r.takeInt(u128, .big);
            const root = try r.takeInt(u128, .big);
            const bounds = (try r.take(32))[0..32].*;
            var config: ?QuePaxaConfig = null;
            const epoch = try r.takeInt(u64, .big);
            const application = try r.takeInt(u64, .big);
            const roster = (try r.take(32))[0..32].*;
            if (epoch != 0 or application != 0 or !std.mem.allEqual(u8, &roster, 0)) {
                if (epoch == 0 or application == 0 or std.mem.allEqual(u8, &roster, 0)) return error.InvalidTableTransitionFence;
                config = .{ .epoch = epoch, .application = application, .roster = roster };
            }
            return .{ .group = group, .shard = shard, .range = range, .primary_root = primary_root, .bounds = bounds, .quepaxa = config, .placement = .{ .node = node, .store = store, .replica = replica, .version = version, .root = root } };
        }

        pub fn freezeRequest(self: Decision) Freeze {
            return .{ .prior = self.prior, .split = self.split, .sequence = if (self.split.kind == .merge) 0 else self.sequence };
        }

        pub fn encode(self: Decision, a: std.mem.Allocator) ![]u8 {
            const prior = self.prior;
            if (self.delivered_to != null or self.proofs.len != prior.ranges.len) return error.InvalidTableTransitionFence;
            var buf: std.Io.Writer.Allocating = .init(a);
            defer buf.deinit();
            const w = &buf.writer;
            const header = Freeze{ .prior = prior, .split = self.split, .sequence = self.sequence };
            const plan = try header.writeHeader(a, w, if (self.split.kind == .merge) "SMD1" else "SSD2");
            defer a.free(plan.next.ranges);
            if (plan.kind == .merge) {
                // Only one image digest. The receiver signs its derivation
                // from the donor contents and cursor under this exact plan.
                const copy = try Frozen.validatePair(&plan, self.sequence, self.proofs[plan.parent_start..][0..2].*);
                try w.writeAll(&copy);
            }
            for (prior.ranges, self.proofs, 0..) |route, proof, i| {
                const point = proof.progress;
                _ = try Frozen.message(&plan, i, point, self.sequence, proof.prefix_hash);
                try writeRange(w, route);
                try w.writeAll(&(proof.prefix_hash orelse @as([32]u8, @splat(0))));
                try w.writeInt(u64, point.position.term, .big);
                try w.writeInt(u64, point.position.index, .big);
                try w.writeInt(u128, @backingInt(point.last), .big);
                try w.writeInt(u128, @backingInt(point.closed), .big);
                try evidence_pages.writeSeal(w, &proof.signature, prior.ranges.len);
            }
            if (w.end > limit) return error.InvalidTableTransitionFence;
            return buf.toOwnedSlice();
        }

        /// Both values borrow the same arena. Parsing reconstructs the
        /// physical plan to validate the proof window and its positions.
        /// This is never decoded from the peer as a Prepared object.
        pub const Parsed = struct {
            decision: Decision,
            plan: Prepared,

            fn takeDecision(self: Parsed, a: std.mem.Allocator) Decision {
                a.free(self.plan.next.ranges);
                return self.decision;
            }
        };

        /// Arena-owned. Reconstruct omitted fields from the authenticated
        /// cut. Apply must still compare the live fence and verify every
        /// signature against the enrolled placement in its metadata txn.
        pub fn readCommitted(a: std.mem.Allocator, bytes: []const u8) !Decision {
            return readForDelivery(a, bytes, null);
        }

        /// Only the metadata owner may select a window from a committed
        /// row. Never accept a delivery as its own source of authority.
        pub fn readForDelivery(a: std.mem.Allocator, bytes: []const u8, receiver: ?u64) !Decision {
            const projection = try evidence_pages.Projection.read(bytes);
            if (projection.receiver != null) return error.InvalidTableTransitionFence;
            return (try decodeDecision(a, bytes, projection, receiver)).takeDecision(a);
        }

        pub fn read(a: std.mem.Allocator, bytes: []const u8) !Decision {
            return (try readPrepared(a, bytes)).takeDecision(a);
        }

        pub fn readPrepared(a: std.mem.Allocator, bytes: []const u8) !Parsed {
            const projection = try evidence_pages.Projection.read(bytes);
            return decodeDecision(a, bytes, projection, projection.receiver);
        }

        fn decodeDecision(a: std.mem.Allocator, bytes: []const u8, projection: evidence_pages.Projection, receiver: ?u64) !Parsed {
            const merge = std.mem.startsWith(u8, projection.compact, "SMD1");
            if (bytes.len > limit or !hasHeader(bytes)) return error.InvalidTableTransitionFence;
            var r: std.Io.Reader = .fixed(projection.compact[4..]);
            return parse(a, &r, merge, projection, receiver) catch |err| switch (err) {
                error.InvalidTimelineOwner => if (receiver != null and projection.receiver == null) return err else return error.InvalidTableTransitionFence,
                error.OutOfMemory => return err,
                else => return error.InvalidTableTransitionFence,
            };
        }

        fn parse(a: std.mem.Allocator, r: *std.Io.Reader, merge: bool, projection: evidence_pages.Projection, receiver: ?u64) !Parsed {
            const header = try Freeze.parseHeader(a, r, true, merge);
            const freeze = header.request;
            const prior = freeze.prior;
            const sequence = freeze.sequence;
            const cut = freeze.split;
            const ranges = header.ranges;
            const count = ranges.len;
            if (projection.compact.len > bodyLimit(count)) return error.InvalidTableTransitionFence;
            const donor_copy: [32]u8 = if (merge) (try r.take(32))[0..32].* else @splat(0);
            // A receiver needs the complete route to reconstruct the plan,
            // but only its own predecessor(s) need proof storage. Decode
            // fixed-stride records directly from the bounded command.
            const stride = recordSize(true, count);
            const records = try r.take(count * stride);
            if (r.bufferedLen() != 0) return error.InvalidTableTransitionFence;
            for (ranges, 0..) |*route, i| {
                var record: std.Io.Reader = .fixed(records[i * stride ..][0..stride]);
                route.* = try readRange(&record);
            }
            const plan = try cut.prepare(a, Receipt.from(prior), prior);
            errdefer a.free(plan.next.ranges);
            const delivered_to = if (count > evidence_pages.per_page) receiver else null;
            const span = if (delivered_to) |id|
                try evidence_pages.Window.parents(&plan, id)
            else
                evidence_pages.Window{ .first = 0, .count = count };
            const proofs = try a.alloc(Frozen, span.count);
            for (proofs, span.first..) |*proof, i| {
                var record: std.Io.Reader = .fixed(records[i * stride ..][recordSize(false, count)..stride]);
                proof.prefix_hash = null;
                const hash = (try record.take(32))[0..32].*;
                if (!std.mem.allEqual(u8, &hash, 0)) proof.prefix_hash = hash;
                proof.progress.position.term = try record.takeInt(u64, .big);
                proof.progress.position.index = try record.takeInt(u64, .big);
                proof.progress.last = @fromBackingInt(try record.takeInt(u128, .big));
                proof.progress.closed = @fromBackingInt(try record.takeInt(u128, .big));
                proof.signature = try evidence_pages.readSeal(&record, count);
                if (record.bufferedLen() != 0) return error.InvalidTableTransitionFence;
                proof.progress.owner = .{ .lineage = (try prior.timeline()).lineage, .incarnation = try ranges[i].domain(prior.table) };
                proof.progress.seal = if (plan.isMergeParent(ranges[i].group))
                    try Frozen.mergeSeal(&plan, ranges[i], sequence, donor_copy)
                else
                    try Frozen.expectedSeal(&plan, ranges[i], sequence);
                _ = try Frozen.message(&plan, i, proof.progress, sequence, proof.prefix_hash);
            }
            if (merge and (delivered_to == null or delivered_to.? == plan.destination)) {
                const parent = plan.parent_start - span.first;
                _ = try Frozen.validatePair(&plan, sequence, proofs[parent..][0..2].*);
            }
            try projection.attach(&plan, proofs);
            return .{
                .decision = .{ .prior = prior, .split = cut, .sequence = sequence, .proofs = proofs, .delivered_to = delivered_to },
                .plan = plan,
            };
        }
    };

    pub const Successor = struct {
        entry: visibility.Entry,
        // The retained parent also names the local raw-head predecessor.
        parent: visibility.Progress,
        parent_prefix_hash: ?[32]u8 = null,
        pair: ?struct {
            points: [2]visibility.Progress,
            prefixes: [2]?[32]u8,
        } = null,
        receiver: visibility.Receiver,
        bounds: [32]u8,

        pub fn parents(self: *const Successor) []const visibility.Progress {
            if (self.pair) |*both| return &both.points;
            return (&self.parent)[0..1];
        }

        pub fn apply(self: Successor, db: anytype) !visibility.InstalledBaseline {
            return db.applyOrderedTimelineSuccessor(self.entry, self.bounds, self.parents(), self.receiver);
        }
    };

    fn mountedSuccessor(prepared: *const Prepared, mounted: Range, position: OrderedPosition, inherited: ?InheritedSlot) !Range {
        const next = try prepared.next.validateOrderedMount(mounted, position, inherited);
        if (prepared.kind == .merge) {
            // The donor is absent in next. Check the old cover as well so
            // an alternate receiver cannot alias its database.
            var old = mounted;
            if (mounted.group == prepared.destination) {
                const pair = prepared.prior.ranges[prepared.parent_start..][0..2];
                if (mounted.primary_root == pair[1 - prepared.receiver_slot].primary_root) return error.InvalidTimelineOwner;
                old.bounds = pair[prepared.receiver_slot].bounds;
            }
            _ = try prepared.prior.validateOrderedMount(old, position, inherited);
        }
        if (position.index == 0 or position.term == 0) return error.InvalidTimelinePosition;
        if (mounted.quepaxa) |config| {
            if (position.term != config.epoch) return error.InvalidTimelinePosition;
        }
        return next;
    }

    /// Called only after metadata committed the verified frozen cover.
    /// A follower retains its own database identity. Its native transaction
    /// compares every other parent field with its own persisted freeze.
    /// A newly copied destination instead starts its own ordered cursor.
    pub fn successor(
        prepared: *const Prepared,
        mounted: Range,
        proof: Frozen,
        enrolled_key: StatementPin,
        sequence: u64,
        copy_predecessor: u64,
        position: local.storage_db_apply_receipts.OrderedApplyReceipt,
    ) !Successor {
        return orderedSuccessor(prepared, mounted, proof, enrolled_key, sequence, copy_predecessor, position, null);
    }

    fn orderedSuccessor(
        prepared: *const Prepared,
        mounted: Range,
        proof: Frozen,
        enrolled_key: StatementPin,
        sequence: u64,
        copy_predecessor: u64,
        position: OrderedPosition,
        inherited: ?InheritedSlot,
    ) !Successor {
        if (prepared.isMergeParent(mounted.group)) return error.InvalidTableTransitionFence;
        const next = try mountedSuccessor(prepared, mounted, position, inherited);
        const destination = mounted.group == prepared.destination;
        // A copied child has its own ordered bootstrap log. Never
        // substitute its parent's Raft index or the host applied cursor.
        if ((!destination and copy_predecessor != 0) or copy_predecessor >= position.index)
            return error.InvalidTimelinePosition;
        const parent_group = if (destination) prepared.source else mounted.group;
        const ordinal = for (prepared.prior.ranges, 0..) |range, i| {
            if (range.group == parent_group) break i;
        } else return error.InvalidTimelineOwner;
        try proof.verify(prepared, ordinal, sequence, enrolled_key);
        const owner = visibility.Owner{ .lineage = (try prepared.next.timeline()).lineage, .incarnation = try mounted.domain(prepared.next.table) };
        var parent = proof.progress;
        if (!destination) {
            if (position.index <= parent.position.index or position.term < parent.position.term) return error.InvalidTimelinePosition;
            parent.owner = owner;
        }
        return .{
            .entry = .{ .owner = owner, .term = position.term, .index = position.index, .predecessor = if (destination) copy_predecessor else parent.position.index },
            .parent = parent,
            .parent_prefix_hash = proof.prefix_hash,
            .receiver = if (destination) .{ .split_destination = .{
                .marker = .{ .transition_id = prepared.transition, .attempt_epoch = prepared.attempt, .source_group_id = parent_group, .destination_group_id = next.group, .bootstrap_complete = true },
                .sequence = sequence,
            } } else if (mounted.group == prepared.source) .{ .split_source = .{
                .key = prepared.boundary,
                .end = prepared.end,
                .cut = .{
                    .marker = .{ .transition_id = prepared.transition, .attempt_epoch = prepared.attempt, .source_group_id = parent_group, .destination_group_id = prepared.destination, .bootstrap_complete = true },
                    .sequence = sequence,
                },
            } } else if (prepared.kind == .merge) .{ .merge_producer = prepared.mergeScope() } else .{ .retained = 0 },
            .bounds = next.bounds,
        };
    }

    /// Only the receiver's cursor is local. The donor contributes its
    /// authenticated copy and logical clocks, never its log predecessor.
    pub fn successorPair(
        prepared: *const Prepared,
        mounted: Range,
        proofs: [2]Frozen,
        keys: [2]StatementPin,
        sequence: u64,
        position: local.storage_db_apply_receipts.OrderedApplyReceipt,
    ) !Successor {
        return orderedSuccessorPair(prepared, mounted, proofs, keys, sequence, position, null);
    }

    fn orderedSuccessorPair(
        prepared: *const Prepared,
        mounted: Range,
        proofs: [2]Frozen,
        keys: [2]StatementPin,
        sequence: u64,
        position: OrderedPosition,
        inherited: ?InheritedSlot,
    ) !Successor {
        if (prepared.kind != .merge or mounted.group != prepared.destination) return error.InvalidTableTransitionFence;
        const next = try mountedSuccessor(prepared, mounted, position, inherited);
        _ = try Frozen.validatePair(prepared, sequence, proofs);
        for (proofs, keys, 0..) |proof, key, i| try proof.verify(prepared, prepared.parent_start + i, sequence, key);
        const slot = prepared.receiver_slot;
        var points = [2]visibility.Progress{ proofs[0].progress, proofs[1].progress };
        const prior = points[slot].position;
        if (position.index <= prior.index or position.term < prior.term) return error.InvalidTimelinePosition;
        const owner = visibility.Owner{ .lineage = (try prepared.next.timeline()).lineage, .incarnation = try mounted.domain(prepared.next.table) };
        points[slot].owner = owner;
        _ = try visibility.successorFloor(owner, &points);
        return .{
            .entry = .{ .owner = owner, .term = position.term, .index = position.index, .predecessor = prior.index },
            .parent = points[slot],
            .parent_prefix_hash = proofs[slot].prefix_hash,
            .pair = .{ .points = points, .prefixes = .{ proofs[0].prefix_hash, proofs[1].prefix_hash } },
            .receiver = .{ .retained = slot },
            .bounds = next.bounds,
        };
    }

    // A receipt repeats neither the mounted configuration (in its range)
    // nor the prefix index (in the ordered position). Only the hash is
    // additional. Raft positions always carry a zero hash.
    const ReceiptWire = struct {
        fn recordBytes(count: usize) usize {
            return Decision.recordSize(false, count) + 8 + 8 + evidence_pages.sealBytes(count) + 32;
        }

        fn writeAck(w: *std.Io.Writer, route: Range, ack: *const Ack, count: usize) !void {
            try ack.validatePosition(route);
            try w.writeInt(u64, ack.term, .big);
            try w.writeInt(u64, ack.index, .big);
            try evidence_pages.writeSeal(w, &ack.signature, count);
            if (ack.quepaxa) |prefix| {
                if (prefix.config.epoch == 0 or prefix.config.application == 0 or
                    std.mem.allEqual(u8, &prefix.config.roster, 0) or std.mem.allEqual(u8, &prefix.hash, 0))
                    return error.InvalidTableTransitionFence;
                try w.writeAll(&prefix.hash);
            } else try w.writeAll(&@as([32]u8, @splat(0)));
        }

        fn readAck(r: *std.Io.Reader, route: Range, count: usize) !Ack {
            const term = try r.takeInt(u64, .big);
            const index = try r.takeInt(u64, .big);
            const signature = try evidence_pages.readSeal(r, count);
            const hash = (try r.take(32))[0..32].*;
            if ((route.quepaxa == null) != std.mem.allEqual(u8, &hash, 0)) return error.InvalidTableTransitionFence;
            const ack = Ack{
                .term = term,
                .index = index,
                .signature = signature,
                .quepaxa = if (route.quepaxa) |config| .{ .config = config, .index = index, .hash = hash } else null,
            };
            try ack.validatePosition(route);
            return ack;
        }

        fn validCount(count: usize) bool {
            return count != 0 and count <= evidence_pages.max_ranges;
        }
    };

    pub const Publication = struct {
        table: u64,
        decision: [32]u8,
        owners: []const Installed,
        /// Present exactly when a mounted split needs both physical
        /// cutover certificates in the same metadata transaction.
        cutover: ?[]const u8 = null,

        const magic = "SSP2";
        fn recordBytes(count: usize) usize {
            return ReceiptWire.recordBytes(count) + 8;
        }
        const max_evidence = @import("../quepaxa_split_cutover.zig").max_bytes;

        pub fn encode(self: @This(), a: std.mem.Allocator) ![]u8 {
            if (!ReceiptWire.validCount(self.owners.len)) return error.InvalidTableTransitionFence;
            const evidence = self.cutover orelse "";
            if ((self.cutover != null and evidence.len == 0) or evidence.len > max_evidence) return error.InvalidTableTransitionFence;
            const length = 4 + 8 + 32 + 4 + 4 + self.owners.len * recordBytes(self.owners.len) + evidence.len;
            if (length > Decision.limit) return error.InvalidTableTransitionFence;
            const bytes = try a.alloc(u8, length);
            errdefer a.free(bytes);
            var w: std.Io.Writer = .fixed(bytes);
            try w.writeAll(magic);
            try w.writeInt(u64, self.table, .big);
            try w.writeAll(&self.decision);
            try w.writeInt(u32, @intCast(self.owners.len), .big);
            try w.writeInt(u32, @intCast(evidence.len), .big);
            var mounted = false;
            for (self.owners) |owner| {
                try Decision.writeRange(&w, owner.mounted);
                try w.writeInt(u64, owner.copy_predecessor, .big);
                try ReceiptWire.writeAck(&w, owner.mounted, &owner.ack, self.owners.len);
                if (owner.mounted.quepaxa != null) mounted = true;
            }
            if (!mounted and evidence.len != 0) return error.InvalidTableTransitionFence;
            try w.writeAll(evidence);
            std.debug.assert(w.end == bytes.len);
            return bytes;
        }

        fn parseFrame(a: std.mem.Allocator, r: *std.Io.Reader) !@This() {
            const table = try r.takeInt(u64, .big);
            const decision = (try r.take(32))[0..32].*;
            const count: usize = try r.takeInt(u32, .big);
            const length: usize = try r.takeInt(u32, .big);
            if (!ReceiptWire.validCount(count) or length > max_evidence or r.bufferedLen() != count * recordBytes(count) + length)
                return error.InvalidTableTransitionFence;
            const owners = try a.alloc(Installed, count);
            errdefer a.free(owners);
            var mounted = false;
            for (owners) |*owner| {
                owner.mounted = try Decision.readRange(r);
                owner.copy_predecessor = try r.takeInt(u64, .big);
                owner.ack = try ReceiptWire.readAck(r, owner.mounted, count);
                if (owner.mounted.quepaxa != null) mounted = true;
            }
            if (!mounted and length != 0) return error.InvalidTableTransitionFence;
            return .{
                .table = table,
                .decision = decision,
                .owners = owners,
                .cutover = if (length != 0) try a.dupe(u8, try r.take(length)) else null,
            };
        }

        pub fn identity(bytes: []const u8) [32]u8 {
            var hash = std.crypto.hash.Blake3.init(.{});
            const projection = evidence_pages.Projection.read(bytes) catch evidence_pages.Projection{ .compact = bytes };
            hash.update(if (std.mem.startsWith(u8, projection.compact, "SMD1")) "antfly/statement-merge-decision/v1" else "antfly/statement-split-decision/v1");
            hash.update(projection.compact);
            var out: [32]u8 = undefined;
            hash.final(&out);
            return out;
        }
    };

    /// A signed freeze is not proof that the receiving group installed
    /// the successor. Bind the local owner and the exact parent record
    /// before allowing the metadata leader to consume an acknowledgment.
    /// The ordinary baseline signature cannot be reused for this purpose.
    pub const Installed = struct {
        mounted: Range,
        copy_predecessor: u64 = 0,
        ack: Ack,

        fn digest(plan: *const Prepared, range: Range, cut: Successor) ![32]u8 {
            _ = try plan.next.validateMountedRange(range);
            if (!std.meta.eql(cut.bounds, range.bounds) or !std.meta.eql(cut.entry.owner.incarnation, try range.domain(plan.next.table)) or
                !std.meta.eql(cut.entry.owner.lineage, (try plan.next.timeline()).lineage)) return error.InvalidTimelineOwner;
            const record = try visibility.successorRecord(cut.entry, cut.bounds, cut.parents(), cut.receiver);
            var hash = std.crypto.hash.Blake3.init(.{});
            if ((cut.pair != null) != (plan.kind == .merge and range.group == plan.destination)) return error.InvalidTimelineOwner;
            if (cut.pair) |pair| {
                if (cut.receiver != .retained or cut.receiver.retained != plan.receiver_slot or
                    !std.meta.eql(cut.parent, pair.points[plan.receiver_slot]) or
                    !std.meta.eql(cut.parent_prefix_hash, pair.prefixes[plan.receiver_slot]) or
                    cut.entry.predecessor != cut.parent.position.index) return error.InvalidTimelineOwner;
                hash.update("antfly/statement-installed-merge/v1");
                for (pair.prefixes, plan.prior.ranges[plan.parent_start..][0..2]) |prefix, route| {
                    if ((route.quepaxa != null) != (prefix != null)) return error.InvalidTimelineOwner;
                    number(&hash, @intFromBool(prefix != null));
                    if (prefix) |id| hash.update(&id);
                }
            } else if (cut.parent_prefix_hash) |prefix_hash| {
                hash.update("antfly/statement-installed-split/v2");
                hash.update(&prefix_hash);
            } else hash.update("antfly/statement-installed-split/v1");
            hash.update(&plan.plan);
            hash.update(&record);
            hash.update(&cut.entry.owner.incarnation);
            const place = range.placement;
            for ([_]u64{ range.group, place.node, place.store, place.replica, place.version }) |n| number(&hash, n);
            var root: [16]u8 = undefined;
            std.mem.writeInt(u128, &root, place.root, .big);
            hash.update(&root);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        /// Called after an independent raw-route check and an ordered native
        /// read. Recovery must not repair a missing installation by signing
        /// a later sample that happens to have the same logical time.
        pub fn sign(plan: *const Prepared, range: Range, cut: Successor, installed: visibility.InstalledBaseline, signer: *const StatementSigner) !Installed {
            return signAt(plan, range, cut, installed, signer, null);
        }

        pub fn signAt(plan: *const Prepared, range: Range, cut: Successor, installed: visibility.InstalledBaseline, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Installed {
            const position = installed.progress.position;
            const floor = try visibility.successorFloor(cut.entry.owner, cut.parents());
            if (signer.root.root_incarnation != range.placement.root or installed.binding.root != range.primary_root or
                !std.meta.eql(installed.binding.domain() orelse return error.InvalidTimelineOwner, cut.entry.owner.incarnation) or
                !std.meta.eql(installed.progress.owner, cut.entry.owner) or installed.progress.seal != null or
                position.term != cut.entry.term or position.index != cut.entry.index or
                installed.progress.last != floor or installed.progress.closed != floor) return error.InvalidTimelineBaseline;
            return .{
                .mounted = range,
                .copy_predecessor = if (plan.kind == .split and range.group == plan.destination) cut.entry.predecessor else 0,
                .ack = try Ack.signPosition(try digest(plan, range, cut), range, position.term, position.index, signer, prefix),
            };
        }

        pub fn recover(a: std.mem.Allocator, plan: *const Prepared, range: Range, proof: Frozen, parent_key: StatementPin, sequence: u64, record: anytype, db: anytype, signer: *const StatementSigner) !Installed {
            return recoverAt(a, plan, range, proof, parent_key, sequence, record, db, signer, null);
        }

        /// For mounted recovery the quorum must first authenticate the
        /// command at the installed slot against the delivered decision.
        pub fn recoverAt(a: std.mem.Allocator, plan: *const Prepared, range: Range, proof: Frozen, parent_key: StatementPin, sequence: u64, record: anytype, db: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Installed {
            return recoverFrom(a, plan, range, &.{proof}, &.{parent_key}, sequence, record, db, signer, prefix);
        }

        pub fn recoverPairAt(a: std.mem.Allocator, plan: *const Prepared, range: Range, proofs: [2]Frozen, keys: [2]StatementPin, sequence: u64, record: anytype, db: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Installed {
            return recoverFrom(a, plan, range, &proofs, &keys, sequence, record, db, signer, prefix);
        }

        fn derive(plan: *const Prepared, range: Range, proofs: []const Frozen, keys: []const StatementPin, sequence: u64, copy_predecessor: u64, position: OrderedPosition, inherited: ?InheritedSlot) !Successor {
            if (proofs.len == 1) return orderedSuccessor(plan, range, proofs[0], keys[0], sequence, copy_predecessor, position, inherited);
            if (copy_predecessor != 0) return error.InvalidTimelinePosition;
            return orderedSuccessorPair(plan, range, proofs[0..2].*, keys[0..2].*, sequence, position, inherited);
        }

        fn recoverFrom(a: std.mem.Allocator, plan: *const Prepared, range: Range, proofs: []const Frozen, keys: []const StatementPin, sequence: u64, record: anytype, db: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Installed {
            if ((range.quepaxa != null) != (prefix != null)) return error.InvalidTimelineOwner;
            if (prefix) |cut_prefix| {
                if (!std.meta.eql(range.quepaxa.?, cut_prefix.config)) return error.InvalidTimelineOwner;
                if (record.installed.term != cut_prefix.config.epoch or record.installed.index != cut_prefix.index)
                    return error.InvalidTimelinePosition;
            }
            if (record.fence.route.group_id != range.group) return error.InvalidTimelineOwner;
            try record.verifySplitSide(a, plan, .next);
            const cut = try derive(plan, range, proofs, keys, sequence, record.copy_predecessor, record.installed, null);
            const checked = try db.verifyOrderedTimelineSuccessor(cut.entry, cut.bounds, cut.parents(), cut.receiver);
            return signAt(plan, range, cut, checked, signer, prefix);
        }

        /// Resolve the parent key from durable historical enrollment and the
        /// child key from the current serving placement in the same transaction.
        pub fn verify(self: Installed, plan: *const Prepared, ordinal: usize, proof: Frozen, parent_key: StatementPin, sequence: u64, current_key: StatementPin) !void {
            return self.verifyFrom(plan, ordinal, &.{proof}, &.{parent_key}, sequence, current_key);
        }

        pub fn verifyPair(self: Installed, plan: *const Prepared, ordinal: usize, proofs: [2]Frozen, keys: [2]StatementPin, sequence: u64, current_key: StatementPin) !void {
            return self.verifyFrom(plan, ordinal, &proofs, &keys, sequence, current_key);
        }

        fn verifyFrom(self: Installed, plan: *const Prepared, ordinal: usize, proofs: []const Frozen, keys: []const StatementPin, sequence: u64, current_key: StatementPin) !void {
            if (ordinal >= plan.next.ranges.len or plan.next.ranges[ordinal].group != self.mounted.group) return error.InvalidTimelineOwner;
            try self.ack.validatePosition(self.mounted);
            const term = if (self.ack.quepaxa) |prefix| prefix.config.epoch else self.ack.term;
            const cut = try derive(plan, self.mounted, proofs, keys, sequence, self.copy_predecessor, .{ .term = term, .index = self.ack.index }, null);
            try self.ack.verifyPlacement(try digest(plan, self.mounted, cut), self.mounted, current_key);
        }
    };

    /// One ordered barrier per original group, even if no freeze was seen.
    /// The challenge includes the exact rolling_back row and physical cover.
    /// Never reuse a freeze, installation or prior attempt acknowledgment.
    pub const Retirement = struct {
        prior: Intent,
        acknowledgments: []const Ack,

        const magic = "SSR2";

        pub fn encode(self: @This(), a: std.mem.Allocator) ![]u8 {
            const prior = self.prior;
            if (!ReceiptWire.validCount(prior.ranges.len) or prior.ranges.len != self.acknowledgments.len) return error.InvalidTableTransitionFence;
            if ((prior.placement_epoch == 0) != (prior.previous == null)) return error.InvalidTableTransitionFence;
            const length = 4 + 32 + 32 + 5 * 8 + 4 + @as(usize, if (prior.previous == null) 0 else 32) + prior.ranges.len * ReceiptWire.recordBytes(prior.ranges.len);
            if (length > Decision.limit) return error.InvalidTableTransitionFence;
            const bytes = try a.alloc(u8, length);
            errdefer a.free(bytes);
            var w: std.Io.Writer = .fixed(bytes);
            try w.writeAll(magic);
            try w.writeAll(&prior.incarnation);
            try w.writeAll(&prior.definition);
            for ([_]u64{ prior.metadata_group, prior.table, prior.generation, prior.baseline, prior.placement_epoch }) |n| try w.writeInt(u64, n, .big);
            if (prior.previous) |previous| try w.writeAll(&previous);
            try w.writeInt(u32, @intCast(prior.ranges.len), .big);
            for (prior.ranges, self.acknowledgments) |route, ack| {
                try Decision.writeRange(&w, route);
                try ReceiptWire.writeAck(&w, route, &ack, prior.ranges.len);
            }
            std.debug.assert(w.end == bytes.len);
            return bytes;
        }

        fn parseFrame(a: std.mem.Allocator, r: *std.Io.Reader) !@This() {
            var prior: Intent = undefined;
            prior.incarnation = (try r.take(32))[0..32].*;
            prior.definition = (try r.take(32))[0..32].*;
            prior.metadata_group = try r.takeInt(u64, .big);
            prior.table = try r.takeInt(u64, .big);
            prior.generation = try r.takeInt(u64, .big);
            prior.baseline = try r.takeInt(u64, .big);
            prior.placement_epoch = try r.takeInt(u64, .big);
            prior.previous = if (prior.placement_epoch != 0) (try r.take(32))[0..32].* else null;
            const count: usize = try r.takeInt(u32, .big);
            if (!ReceiptWire.validCount(count) or r.bufferedLen() != count * ReceiptWire.recordBytes(count))
                return error.InvalidTableTransitionFence;
            const ranges = try a.alloc(Range, count);
            errdefer a.free(ranges);
            const acks = try a.alloc(Ack, count);
            errdefer a.free(acks);
            for (ranges, acks) |*route, *ack| {
                route.* = try Decision.readRange(r);
                ack.* = try ReceiptWire.readAck(r, route.*, count);
            }
            prior.ranges = ranges;
            return .{ .prior = prior, .acknowledgments = acks };
        }

        pub const Reply = struct {
            ack: Ack,
            placement: Placement,
            primary_root: u128,

            pub fn mounted(self: @This(), original: Range) Range {
                var actual = original;
                actual.placement = self.placement;
                actual.primary_root = self.primary_root;
                return actual;
            }
        };

        // Keep the seal authority immutable across a data election. Only
        // a rollback acknowledgment may switch the physical signer. Bind
        // that signature to the exact mounted root and voter version.
        pub fn mountedChallenge(base: [32]u8, original: Range, actual: Range) ![32]u8 {
            if (std.meta.eql(original, actual)) return base;
            if (original.group != actual.group or original.shard != actual.shard or original.range != actual.range or
                !std.meta.eql(original.bounds, actual.bounds) or !std.meta.eql(original.quepaxa, actual.quepaxa) or
                std.meta.eql(original.placement, actual.placement))
                return error.InvalidTimelineOwner;
            // A different voter can release after a leadership change, but
            // no voter can replace its database under an existing grant.
            if (original.quepaxa != null and (actual.placement.replica == original.placement.replica or
                actual.placement.root == original.placement.root or actual.primary_root == original.primary_root))
                return error.InvalidTimelineOwner;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("antfly/statement-retirement-mount/v1");
            hash.update(&base);
            const place = actual.placement;
            for ([_]u64{ actual.group, place.node, place.store, place.replica, place.version }) |n| {
                if (n == 0) return error.InvalidTimelineOwner;
                number(&hash, n);
            }
            for ([_]u128{ place.root, actual.primary_root }) |root| {
                if (root == 0) return error.InvalidTimelineOwner;
                var bytes: [16]u8 = undefined;
                std.mem.writeInt(u128, &bytes, root, .big);
                hash.update(&bytes);
            }
            var out: [32]u8 = undefined;
            hash.final(&out);
            return out;
        }

        pub fn challenge(physical: [32]u8, generation: u64, rolling_back: [32]u8, freeze: ?[]const u8) [32]u8 {
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("antfly/statement-split-retirement/v1");
            hash.update(&physical);
            number(&hash, generation);
            hash.update(&rolling_back);
            if (freeze) |bytes| hash.update(&Freeze.identity(bytes));
            var out: [32]u8 = undefined;
            hash.final(&out);
            return out;
        }

        /// Capture before_index on the data leader before checking rollback
        /// authority. Wait for a release or ordered close under that authority.
        pub fn sign(digest: [32]u8, prior: Intent, ordinal: usize, placement: Placement, before_index: u64, point: visibility.Progress, raw: anytype, signer: *const StatementSigner) !Ack {
            return signAt(digest, prior, ordinal, placement, before_index, point, raw, signer, null);
        }

        pub fn signAt(digest: [32]u8, prior: Intent, ordinal: usize, placement: Placement, before_index: u64, point: visibility.Progress, raw: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Ack {
            if (ordinal >= prior.ranges.len) return error.InvalidTableTransitionFence;
            const route = prior.ranges[ordinal];
            const owner = visibility.Owner{ .lineage = (try prior.timeline()).lineage, .incarnation = try route.domain(prior.table) };
            if (!std.meta.eql(placement, route.placement) or placement.root != signer.root.root_incarnation or
                !std.meta.eql(owner, point.owner) or point.seal != null or raw.seal != null or
                !std.meta.eql(point.position, raw.position) or before_index == 0 or point.position.index <= before_index)
                return error.InvalidTimelineOwner;
            const position = point.position;
            return Ack.signPosition(digest, route, position.term, position.index, signer, prefix);
        }
    };

    /// One receipt per old range, including neighbors whose bounds do
    /// not change. The destination must never sign as a parent.
    pub const Frozen = struct {
        progress: visibility.Progress,
        signature: Seal,
        prefix_hash: ?[32]u8 = null,

        pub fn expectedSeal(prepared: *const Prepared, range: Range, sequence: u64) !visibility.SourceSeal {
            if (prepared.isMergeParent(range.group)) return error.InvalidTableTransitionFence;
            const copy = if (range.group == prepared.source)
                try visibility.SourceSeal.splitCopy(prepared.destination_bounds, .{
                    .marker = .{ .transition_id = prepared.transition, .attempt_epoch = prepared.attempt, .source_group_id = range.group, .destination_group_id = prepared.destination, .bootstrap_complete = true },
                    .sequence = sequence,
                })
            else
                @as([32]u8, @splat(0));
            return .{ .plan = prepared.plan, .bounds = range.bounds, .copy = copy };
        }

        /// The donor signs the contents at its ordered freeze. Only after
        /// that point is known can the receiver attest the staged image.
        /// The two log positions are independent, including across engines.
        pub fn mergeSeal(prepared: *const Prepared, range: Range, sequence: u64, donor_copy: [32]u8) !visibility.SourceSeal {
            if (!prepared.isMergeParent(range.group) or std.mem.allEqual(u8, &donor_copy, 0)) return error.InvalidTableTransitionFence;
            _ = try prepared.prior.validateMountedRange(range);
            const pair = prepared.prior.ranges[prepared.parent_start..][0..2];
            const receiver = pair[prepared.receiver_slot];
            const donor = pair[1 - prepared.receiver_slot];
            const copy = if (range.group == donor.group) donor_copy else blk: {
                if (sequence == 0) return error.InvalidTimelinePosition;
                break :blk try visibility.SourceSeal.mergeCopy(prepared.transition, prepared.attempt, donor.group, receiver.group, donor.bounds, receiver.bounds, prepared.destination_bounds, sequence, donor_copy);
            };
            return .{ .plan = prepared.plan, .bounds = range.bounds, .copy = copy };
        }

        // Two independently valid signatures do not prove the same copy.
        // Compare both seals to one donor digest at its actual freeze index.
        fn validatePair(prepared: *const Prepared, sequence: u64, pair: [2]Frozen) ![32]u8 {
            if (prepared.kind != .merge) return error.InvalidTableTransitionFence;
            const donor = pair[1 - prepared.receiver_slot].progress;
            if (sequence == 0 or sequence != donor.position.index) return error.InvalidTimelinePosition;
            const copy = (donor.seal orelse return error.InvalidTimelineOwner).copy;
            for (pair, prepared.prior.ranges[prepared.parent_start..][0..2]) |proof, route| {
                const actual = proof.progress.seal orelse return error.InvalidTimelineOwner;
                if (!std.meta.eql(actual, try mergeSeal(prepared, route, sequence, copy))) return error.InvalidTableTransitionFence;
            }
            return copy;
        }

        fn message(prepared: *const Prepared, ordinal: usize, point: visibility.Progress, sequence: u64, prefix_hash: ?[32]u8) ![32]u8 {
            if (ordinal >= prepared.prior.ranges.len) return error.InvalidTableTransitionFence;
            const range = prepared.prior.ranges[ordinal];
            const expected = visibility.Owner{
                .lineage = (try prepared.prior.timeline()).lineage,
                .incarnation = try range.domain(prepared.prior.table),
            };
            if (!std.meta.eql(point.owner, expected)) return error.InvalidTimelineOwner;
            _ = try visibility.successorFloor(expected, &.{point});
            const seal = point.seal orelse return error.InvalidTimelineOwner;
            if (prepared.isMergeParent(range.group)) {
                if (!std.meta.eql(seal.plan, prepared.plan) or !std.meta.eql(seal.bounds, range.bounds) or std.mem.allEqual(u8, &seal.copy, 0))
                    return error.InvalidTableTransitionFence;
                if (range.group == prepared.source) {
                    if (sequence != 0 and sequence != point.position.index) return error.InvalidTimelinePosition;
                } else if (sequence == 0) return error.InvalidTimelinePosition;
            } else if (!std.meta.eql(seal, try expectedSeal(prepared, range, sequence))) return error.InvalidTableTransitionFence;
            var hash = std.crypto.hash.Blake3.init(.{});
            if (range.quepaxa) |config| {
                if (point.position.term != config.epoch) return error.InvalidTimelinePosition;
                const prefix = QuePaxaPrefix{ .config = config, .index = point.position.index, .hash = prefix_hash orelse return error.InvalidTimelineOwner };
                hash.update("antfly/statement-frozen-range/v2");
                try prefix.bind(&hash);
            } else {
                if (prefix_hash != null) return error.InvalidTimelineOwner;
                hash.update("antfly/statement-frozen-range/v1");
            }
            hash.update(&prepared.plan);
            if (prepared.kind == .merge and range.group == prepared.destination) number(&hash, sequence);
            hash.update(&seal.bounds);
            hash.update(&seal.copy);
            hash.update(&expected.lineage);
            hash.update(&expected.incarnation);
            for ([_]u64{ range.group, point.position.term, point.position.index }) |n| number(&hash, n);
            var times: [32]u8 = undefined;
            std.mem.writeInt(u128, times[0..16], @backingInt(point.last), .big);
            std.mem.writeInt(u128, times[16..32], @backingInt(point.closed), .big);
            hash.update(&times);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        /// Only the local owner supplies the independently mounted native
        /// progress and raw group head, under a completed apply barrier.
        pub fn sign(prepared: *const Prepared, ordinal: usize, placement: Placement, point: visibility.Progress, raw_head: anytype, sequence: u64, signer: *const StatementSigner) !Frozen {
            return signAt(prepared, ordinal, placement, point, raw_head, sequence, signer, null);
        }

        pub fn signAt(prepared: *const Prepared, ordinal: usize, placement: Placement, point: visibility.Progress, raw_head: anytype, sequence: u64, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Frozen {
            if (ordinal >= prepared.prior.ranges.len or
                !std.meta.eql(prepared.prior.ranges[ordinal].placement, placement) or signer.root.root_incarnation != placement.root or
                !std.meta.eql(point.position, raw_head.position) or !std.meta.eql(point.seal, raw_head.seal))
                return error.InvalidTimelineOwner;
            if (prefix) |cut| {
                const config = prepared.prior.ranges[ordinal].quepaxa orelse return error.InvalidTimelineOwner;
                if (!std.meta.eql(cut.config, config) or cut.index != point.position.index) return error.InvalidTimelinePosition;
            }
            const digest = if (prefix) |cut| cut.hash else null;
            const payload = try message(prepared, ordinal, point, sequence, digest);
            return .{ .progress = point, .prefix_hash = digest, .signature = try Seal.issue(.statement_freeze, signer, payload) };
        }

        /// Keys come from the metadata apply owner's current enrollment
        /// lookup in cover order, never from the submitted receipts.
        pub fn verifyCover(prepared: *const Prepared, sequence: u64, proofs: []const Frozen, keys: []const StatementPin) !void {
            return verifyCoverWithBudget(prepared, sequence, proofs, keys, .{});
        }

        pub fn verifyCoverWithBudget(prepared: *const Prepared, sequence: u64, proofs: []const Frozen, keys: []const StatementPin, budget: local.api_routing_budget.RoutingBudget) !void {
            if (proofs.len != prepared.prior.ranges.len or proofs.len != keys.len) return error.InvalidTableTransitionFence;
            if (prepared.kind == .merge) _ = try validatePair(prepared, sequence, proofs[prepared.parent_start..][0..2].*);
            // Unlike a row scan, each item verifies a complete signature pair.
            // Stop before the next proof or before returning the validated cut.
            for (proofs, keys, 0..) |*proof, key, i| {
                try budget.checkpoint();
                try proof.verify(prepared, i, sequence, key);
            }
            try budget.checkpoint();
        }

        pub fn verify(self: Frozen, prepared: *const Prepared, ordinal: usize, sequence: u64, key: StatementPin) !void {
            const payload = try message(prepared, ordinal, self.progress, sequence, self.prefix_hash);
            self.signature.verify(.statement_freeze, key, payload) catch return error.InvalidTimelineOwner;
        }
    };

    fn validateTransition(self: Split, generation: u64) !void {
        if (self.fence_generation <= generation + 2 or self.fence_generation == std.math.maxInt(u64) or
            self.prior_epoch == 0 or self.next_epoch == 0 or self.prior_epoch == self.next_epoch or
            self.transition == 0 or self.attempt == 0 or
            self.source == 0 or self.destination.group == 0 or self.source == self.destination.group or
            !std.mem.lessThan(u8, self.start, self.boundary) or
            (self.end.len != 0 and !std.mem.lessThan(u8, self.boundary, self.end)))
            return error.InvalidTableTransitionFence;
        if (self.kind == .merge) {
            if (self.attempt != self.fence_generation or self.donor_physical == 0 or self.donor_shard == 0 or self.donor_range == 0) return error.InvalidTableTransitionFence;
        } else if (self.donor_left or self.donor_physical != 0 or self.donor_shard != 0 or self.donor_range != 0)
            return error.InvalidTableTransitionFence;
    }

    pub fn prepare(self: Split, a: std.mem.Allocator, active: Receipt, current: Intent) !Prepared {
        const prior = try current.digest(a);
        if (!std.meta.eql(active, Receipt.from(current))) return error.InvalidTableTransitionFence;
        try self.validateTransition(active.generation);
        const digest = local.storage_statement_read_fence.RankedRead.rangeDigest;
        const old = current.ranges;
        const slot = for (old, 0..) |r, i| {
            if (r.group == self.source) break i;
        } else return error.InvalidTableTransitionFence;
        const source = old[slot];
        if (source.primary_root == self.destination.primary_root) return error.InvalidTableTransitionFence;
        const receiver_slot: usize = @intFromBool(self.donor_left);
        var first = slot;
        switch (self.kind) {
            .split => {
                // A new daughter shares the document namespace. Uniqueness
                // of its group and physical domain is checked by next.digest.
                if (old.len >= evidence_pages.max_ranges or source.shard != self.destination.shard or source.range != self.destination.range or
                    !std.meta.eql(source.bounds, digest(self.start, self.end)) or
                    !std.meta.eql(self.destination.bounds, digest(self.boundary, self.end)))
                    return error.InvalidTableTransitionFence;
            },
            .merge => {
                if ((self.donor_left and slot + 1 >= old.len) or (!self.donor_left and slot == 0) or
                    source.shard != self.donor_shard or source.range != self.donor_range)
                    return error.InvalidTableTransitionFence;
                first = if (self.donor_left) slot else slot - 1;
                var survivor = old[first + receiver_slot];
                survivor.bounds = digest(self.start, self.end);
                if (!std.meta.eql(self.destination, survivor) or
                    !std.meta.eql(old[first].bounds, digest(self.start, self.boundary)) or
                    !std.meta.eql(old[first + 1].bounds, digest(self.boundary, self.end)))
                    return error.InvalidTableTransitionFence;
            },
        }
        const ranges = try a.alloc(Range, if (self.kind == .merge) old.len - 1 else old.len + 1);
        errdefer a.free(ranges);
        @memcpy(ranges[0..first], old[0..first]);
        if (self.kind == .merge) {
            ranges[first] = self.destination;
            @memcpy(ranges[first + 1 ..], old[first + 2 ..]);
        } else {
            ranges[first] = source;
            ranges[first].bounds = digest(self.start, self.boundary);
            ranges[first + 1] = self.destination;
            @memcpy(ranges[first + 2 ..], old[first + 1 ..]);
        }
        var next = current;
        next.ranges = ranges;
        const prepared = try next.digest(a);
        var hash = std.crypto.hash.Blake3.init(.{});
        if (self.kind == .merge) {
            hash.update("antfly/statement-merge/v1");
            number(&hash, self.donor_physical);
            number(&hash, receiver_slot);
        } else hash.update("antfly/statement-split/v2");
        for ([_]u64{ self.fence_generation, self.prior_epoch, self.next_epoch }) |n| number(&hash, n);
        hash.update(&prior);
        hash.update(&prepared);
        for ([_]u64{ self.transition, self.attempt, self.source, self.destination.group }) |n| number(&hash, n);
        var plan: [32]u8 = undefined;
        hash.final(&plan);
        return .{
            .kind = self.kind,
            .parent_start = first,
            .receiver_slot = receiver_slot,
            .plan = plan,
            .prior_cut = active.digest,
            .prior_preparation = prior,
            .next_preparation = prepared,
            .prior_epoch = self.prior_epoch,
            .next_epoch = self.next_epoch,
            .prior = current,
            .next = next,
            .source = self.source,
            .destination = self.destination.group,
            .boundary = self.boundary,
            .end = self.end,
            .destination_bounds = self.destination.bounds,
            .transition = self.transition,
            .attempt = self.attempt,
        };
    }
};

/// A read-barrier observation permits selecting a different signer for
/// the same logical cut. It is never evidence of an installed baseline.
/// Bind pre-copy acknowledgements to the installed cut and a fresh
/// challenge. An ordinary discovery response cannot certify a barrier.
pub fn splitBarrierChallenge(nonce: [32]u8, activation: [32]u8) [32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/statement-pre-copy/v1");
    hash.update(&nonce);
    hash.update(&activation);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return result;
}

pub const OwnerProof = struct {
    drained: bool = false,
    // An alternate signer observed a still-writable range under a
    // specific pending preparation. This never acknowledges a drain.
    replacement: bool = false,
    placement: Placement,
    primary_root: u128,
    term: u64,
    signature: Seal,

    quepaxa: ?QuePaxaPrefix = null,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writePlacementJson(self, writer, &.{ "quepaxa", "replacement" });
    }

    pub fn config(self: @This()) ?QuePaxaConfig {
        return if (self.quepaxa) |prefix| prefix.config else null;
    }

    fn prefixMessage(self: @This(), challenge: [32]u8, table: u64, group: u64) ![32]u8 {
        if (self.replacement and self.drained) return error.InvalidTimelineOwner;
        // Bind discovery to owners that probe the mounted voter profile.
        // A predecessor can collect unanimous replies for the older profile.
        return self.prefixDomainMessage(challenge, table, group, if (self.replacement) "antfly/statement-quepaxa-replacement/v2" else if (self.drained) "antfly/statement-quepaxa-drained/v2" else "antfly/statement-quepaxa-owner/v2");
    }

    fn prefixDomainMessage(self: @This(), challenge: [32]u8, table: u64, group: u64, domain: []const u8) ![32]u8 {
        const prefix = self.quepaxa orelse return error.InvalidTimelineOwner;
        if (self.term != 0 or std.mem.allEqual(u8, &challenge, 0)) return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(domain);
        hash.update(&challenge);
        try prefix.bind(&hash);
        try self.bindOwner(&hash, table, group);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn signPrefix(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, prefix: QuePaxaPrefix, signer: *const StatementSigner, drained: bool) !@This() {
        return signMounted(challenge, table, group, placement, primary_root, prefix, signer, drained, false);
    }

    pub fn signReplacement(accepted: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, prefix: QuePaxaPrefix, signer: *const StatementSigner) !@This() {
        return signMounted(accepted, table, group, placement, primary_root, prefix, signer, false, true);
    }

    fn signMounted(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, prefix: QuePaxaPrefix, signer: *const StatementSigner, drained: bool, replacement: bool) !@This() {
        if (signer.root.root_incarnation != placement.root) return error.InvalidTimelineOwner;
        var proof = @This(){ .drained = drained, .replacement = replacement, .placement = placement, .primary_root = primary_root, .term = 0, .signature = undefined, .quepaxa = prefix };
        const payload = try proof.prefixMessage(challenge, table, group);
        proof.signature = try Seal.issue(.statement_owner, signer, payload);
        return proof;
    }

    pub fn verifyPrefix(self: @This(), challenge: [32]u8, table: u64, group: u64, key: StatementPin, expected: QuePaxaConfig) !void {
        if (!std.meta.eql(self.config(), @as(?QuePaxaConfig, expected))) return error.InvalidTimelineOwner;
        const payload = try self.prefixMessage(challenge, table, group);
        self.signature.verify(.statement_owner, key, payload) catch return error.InvalidTimelineOwner;
    }

    fn message(self: @This(), challenge: [32]u8, table: u64, group: u64) ![32]u8 {
        return self.domainMessage(challenge, table, group, if (self.drained) "antfly/statement-drained/v1" else "antfly/statement-owner/v1");
    }

    fn domainMessage(self: @This(), challenge: [32]u8, table: u64, group: u64, domain: []const u8) ![32]u8 {
        if (self.replacement or self.quepaxa != null or self.term == 0) return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(domain);
        hash.update(&challenge);
        try self.bindOwner(&hash, table, group);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    fn bindOwner(self: @This(), hash: *std.crypto.hash.Blake3, table: u64, group: u64) !void {
        const p = self.placement;
        if (table == 0 or group == 0) return error.InvalidTimelineOwner;
        number(hash, table);
        number(hash, group);
        if (self.quepaxa == null) number(hash, self.term);
        for ([_]u64{ p.node, p.store, p.replica, p.version }) |n| {
            if (n == 0) return error.InvalidTimelineOwner;
            number(hash, n);
        }
        for ([_]u128{ p.root, self.primary_root }) |root| {
            if (root == 0) return error.InvalidTimelineOwner;
            var bytes: [16]u8 = undefined;
            std.mem.writeInt(u128, &bytes, root, .big);
            hash.update(&bytes);
        }
    }

    pub fn sign(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: *const StatementSigner) !@This() {
        return signPhase(challenge, table, group, placement, primary_root, term, signer, false);
    }

    pub fn signPhase(challenge: [32]u8, table: u64, group: u64, placement: Placement, primary_root: u128, term: u64, signer: *const StatementSigner, drained: bool) !@This() {
        if (signer.root.root_incarnation != placement.root) return error.InvalidTimelineOwner;
        var proof = @This(){ .drained = drained, .placement = placement, .primary_root = primary_root, .term = term, .signature = undefined };
        const payload = try proof.message(challenge, table, group);
        proof.signature = try Seal.issue(.statement_owner, signer, payload);
        return proof;
    }

    pub fn verify(self: @This(), challenge: [32]u8, table: u64, group: u64, key: StatementPin) !void {
        const payload = try self.message(challenge, table, group);
        self.signature.verify(.statement_owner, key, payload) catch return error.InvalidTimelineOwner;
    }

    pub const Observation = struct {
        proof: OwnerProof,
        // Taken from the metadata store enrollment, never the RPC body.
        key: StatementPin,
    };

    fn applyOwner(self: @This(), prior: Intent, challenge: [32]u8, route: *Range, key: StatementPin) !void {
        if (route.quepaxa) |voter_config| {
            if (!self.drained and (!self.replacement or self.placement.node == route.placement.node)) return error.InvalidTimelineOwner;
            try self.verifyPrefix(challenge, prior.table, route.group, key, voter_config);
        } else try self.verify(challenge, prior.table, route.group, key);
        if (std.meta.eql(self.placement, route.placement)) {
            if (self.primary_root != route.primary_root) return error.InvalidTimelineOwner;
            return;
        }
        route.placement = self.placement;
        route.primary_root = self.primary_root;
        if (route.quepaxa != null) _ = try prior.validateMountedRange(route.*);
    }

    pub fn successor(self: @This(), a: std.mem.Allocator, prior: Intent, group: u64, key: StatementPin) !Intent {
        const challenge = try prior.digest(a);
        const routes = try a.dupe(Range, prior.ranges);
        errdefer a.free(routes);
        for (routes) |*r| {
            if (r.group != group) continue;
            if (std.meta.eql(self.placement, r.placement)) return error.InvalidTimelineOwner;
            try self.applyOwner(prior, challenge, r, key);
            break;
        } else return error.InvalidTimelineOwner;
        return prior.withOwners(a, routes, challenge);
    }
};

pub const Ack = struct {
    term: u64,
    index: u64,
    signature: Seal,

    quepaxa: ?QuePaxaPrefix = null,

    pub fn jsonStringify(self: Ack, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{"quepaxa"});
    }

    fn prefixMessage(digest: [32]u8, route: Range, prefix: QuePaxaPrefix) ![32]u8 {
        if (!std.meta.eql(route.quepaxa orelse return error.InvalidTimelineOwner, prefix.config))
            return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-quepaxa-baseline/v1");
        hash.update(&digest);
        number(&hash, route.group);
        try prefix.bind(&hash);
        var out: [32]u8 = undefined;
        hash.final(&out);
        return out;
    }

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
    pub fn install(a: std.mem.Allocator, intent: Intent, group: u64, placement: Placement, db: anytype, position: local.storage_db_apply_receipts.OrderedApplyReceipt, predecessor: u64, signer: *const StatementSigner) !Ack {
        const i = for (intent.ranges, 0..) |r, n| {
            if (r.group == group) break n;
        } else return error.InvalidTimelineOwner;
        const route = intent.ranges[i];
        if (route.quepaxa != null) return error.InvalidTimelineOwner;
        if (placement.root != signer.root.root_incarnation or !std.meta.eql(route.placement, placement))
            return error.InvalidTimelineOwner;
        const installed = try intent.installReplica(a, route, db, position, predecessor);
        return sign(a, intent, i, installed, signer);
    }

    /// Reissue a lost receipt after election or log compaction. The raw
    /// route and primary checkpoint must independently identify the cut.
    /// This operation cannot install a baseline on a missing replica.
    pub fn recover(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, record: anytype, placement: Placement, db: anytype, signer: *const StatementSigner) !Ack {
        return recoverOrdered(a, intent, accepted, record, placement, db, signer, null);
    }

    /// Use only a quorum-observed installation prefix. A later prefix
    /// cannot stand in for the hash at the installation position.
    pub fn recoverOrdered(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, record: anytype, placement: Placement, db: anytype, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Ack {
        const group = record.fence.route.group_id;
        try record.verifyPreparation(a, intent, accepted);
        const ordinal = for (intent.ranges, 0..) |route, i| {
            if (route.group == group) break i;
        } else return error.InvalidTimelineOwner;
        const route = intent.ranges[ordinal];
        if (prefix) |cut| {
            if (record.installed.term != cut.config.epoch or record.installed.index != cut.index) return error.InvalidTimelinePosition;
            _ = try prefixMessage(accepted, route, cut);
        } else if (route.quepaxa != null) return error.InvalidTimelineOwner;
        if (!std.meta.eql(route.placement, placement) or signer.root.root_incarnation != placement.root) return error.InvalidTimelineOwner;
        const installed = try verifyInstalled(intent, record, route, db);
        // verifyPreparation above already compared the complete immutable
        // intent with the accepted digest, including every placement.
        return signChecked(accepted, intent, ordinal, installed, signer, prefix);
    }

    /// A voter can already hold the installed cut when a sibling loses
    /// its owner. This certifies eligibility for rebind only. A new Ack
    /// still requires the accepted preparation naming the selected voter.
    pub fn installedOwner(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, record: anytype, placement: Placement, primary_root: u128, db: anytype, signer: *const StatementSigner, prefix: QuePaxaPrefix) !OwnerProof {
        try record.verifyPreparation(a, intent, accepted);
        const group = record.fence.route.group_id;
        const mounted = try intent.mountedRange(group, placement, primary_root, prefix.config);
        if (record.installed.term != prefix.config.epoch or record.installed.index != prefix.index)
            return error.InvalidTimelinePosition;
        _ = try verifyInstalled(intent, record, mounted, db);
        return OwnerProof.signPrefix(accepted, intent.table, group, placement, primary_root, prefix, signer, true);
    }

    fn verifyInstalled(intent: Intent, record: anytype, route: Range, db: anytype) !visibility.InstalledBaseline {
        const installed = try db.verifyOrderedTimelineBaseline(.{
            .owner = .{ .lineage = (try intent.timeline()).lineage, .incarnation = try route.domain(intent.table) },
            .term = record.installed.term,
            .index = record.installed.index,
            .predecessor = 0,
        }, Time.tick(intent.baseline), route.bounds);
        if (!std.meta.eql(installed.progress.position, record.installed)) return error.InvalidTimelinePosition;
        return installed;
    }

    /// Only the ordered baseline installer supplies this result. A
    /// progress sample from an ordinary write is not an installation.
    pub fn sign(a: std.mem.Allocator, intent: Intent, ordinal: usize, installed: visibility.InstalledBaseline, signer: *const StatementSigner) !Ack {
        return signOrdered(a, intent, ordinal, installed, signer, null);
    }

    pub fn mountedFixture(a: std.mem.Allocator, intent: Intent, ordinal: usize, signer: *const StatementSigner, prefix: QuePaxaPrefix) !Ack {
        if (!@import("builtin").is_test) @compileError("synthetic baseline is test-only");
        const route = intent.ranges[ordinal];
        const binding = visibility.Binding{ .root = route.primary_root, .namespace = .{ .table_id = intent.table, .shard_id = route.shard, .range_id = route.range } };
        const instant = Time.tick(intent.baseline);
        return signOrdered(a, intent, ordinal, .{ .binding = binding, .progress = .{
            .owner = .{ .lineage = (try intent.timeline()).lineage, .incarnation = binding.domain().? },
            .position = .{ .term = prefix.config.epoch, .index = prefix.index },
            .closed = instant,
            .last = instant,
        } }, signer, prefix);
    }

    fn signOrdered(a: std.mem.Allocator, intent: Intent, ordinal: usize, installed: visibility.InstalledBaseline, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Ack {
        return signChecked(try intent.digest(a), intent, ordinal, installed, signer, prefix);
    }

    /// An ordered installer with a single local signer can authenticate
    /// the immutable cover once. Each receipt still checks its own owner,
    /// position and binding, and receives an independent hybrid signature.
    pub fn signCover(a: std.mem.Allocator, intent: Intent, installed: []const visibility.InstalledBaseline, signer: *const StatementSigner) ![]Ack {
        return signCoverUsing(a, intent, installed, &.{signer}, null);
    }

    /// Simulate independent installers in one process without hashing the
    /// entire preparation once per range. Only tests possess multiple roots.
    pub fn signCoverFixture(a: std.mem.Allocator, intent: Intent, installed: []const visibility.InstalledBaseline, signers: []const *const StatementSigner, prefixes: ?[]const QuePaxaPrefix) ![]Ack {
        if (!@import("builtin").is_test) @compileError("multiple statement signers are test-only");
        if (signers.len != installed.len) return error.InvalidTableTransitionFence;
        return signCoverUsing(a, intent, installed, signers, prefixes);
    }

    fn signCoverUsing(a: std.mem.Allocator, intent: Intent, installed: []const visibility.InstalledBaseline, signers: []const *const StatementSigner, prefixes: ?[]const QuePaxaPrefix) ![]Ack {
        if (prefixes) |cuts| if (cuts.len != installed.len) return error.InvalidTableTransitionFence;
        if (installed.len != intent.ranges.len) return error.InvalidTableTransitionFence;
        const challenge = try intent.digest(a);
        const replies = try a.alloc(Ack, installed.len);
        errdefer a.free(replies);
        for (installed, replies, 0..) |baseline, *reply, i| {
            const signer = signers[if (signers.len == 1) 0 else i];
            reply.* = try signChecked(challenge, intent, i, baseline, signer, if (prefixes) |cuts| cuts[i] else null);
        }
        return replies;
    }

    fn signChecked(challenge: [32]u8, intent: Intent, ordinal: usize, installed: visibility.InstalledBaseline, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Ack {
        if (ordinal >= intent.ranges.len) return error.InvalidTableTransitionFence;
        const route = intent.ranges[ordinal];
        if ((route.quepaxa != null) != (prefix != null)) return error.InvalidTimelineOwner;
        const point = installed.progress;
        const owner = visibility.Owner{ .lineage = (try intent.timeline()).lineage, .incarnation = try route.domain(intent.table) };
        if (!std.meta.eql(owner, point.owner) or signer.root.root_incarnation != route.placement.root or installed.binding.root != route.primary_root or
            !std.meta.eql(installed.binding.domain(), @as(?[16]u8, owner.incarnation)) or
            point.closed != Time.tick(intent.baseline) or point.last != point.closed)
            return error.InvalidTimelineBaseline;
        return signPosition(challenge, route, point.position.term, point.position.index, signer, prefix);
    }

    fn signPosition(challenge: [32]u8, route: Range, term: u64, index: u64, signer: *const StatementSigner, prefix: ?QuePaxaPrefix) !Ack {
        if ((route.quepaxa != null) != (prefix != null)) return error.InvalidTimelineOwner;
        if (prefix) |cut| {
            if (term != cut.config.epoch or index != cut.index) return error.InvalidTimelinePosition;
            const bytes = try prefixMessage(challenge, route, cut);
            return .{ .term = 0, .index = index, .quepaxa = cut, .signature = try Seal.issue(.statement_ack, signer, bytes) };
        }
        const payload = try message(challenge, route.group, term, index);
        return .{ .term = term, .index = index, .signature = try Seal.issue(.statement_ack, signer, payload) };
    }

    /// The key is loaded from the current enrolled root in metadata
    /// apply. The submitted command cannot supply its own verifier.
    pub fn verify(self: Ack, digest: [32]u8, route: Range, public_key: StatementPin) !void {
        if (route.quepaxa != null or self.quepaxa != null) return error.InvalidTimelineOwner;
        const payload = try message(digest, route.group, self.term, self.index);
        self.signature.verify(.statement_ack, public_key, payload) catch return error.InvalidTimelineBaseline;
    }

    /// Delivery can check the ordered position before the replicated
    /// owner resolves the enrolled signing key. This grants no authority.
    pub fn validatePosition(self: Ack, route: Range) !void {
        if (self.index == 0) return error.InvalidTimelinePosition;
        if (route.quepaxa) |expected| {
            const prefix = self.quepaxa orelse return error.InvalidTimelineOwner;
            if (self.term != 0 or self.index != prefix.index) return error.InvalidTimelinePosition;
            if (!std.meta.eql(prefix.config, expected)) return error.InvalidTimelineOwner;
        } else if (self.quepaxa != null or self.term == 0) return error.InvalidTimelinePosition;
    }

    /// The storage owner attests the exact installed prefix. Metadata
    /// independently checks the active configuration and enrolled key.
    pub fn verifyPlacement(self: Ack, digest: [32]u8, route: Range, public_key: StatementPin) !void {
        try self.validatePosition(route);
        const prefix = self.quepaxa orelse return self.verify(digest, route, public_key);
        const payload = try prefixMessage(digest, route, prefix);
        self.signature.verify(.statement_ack, public_key, payload) catch return error.InvalidTimelineBaseline;
    }

    pub fn verifyPrefix(self: Ack, digest: [32]u8, route: Range, public_key: StatementPin, expected: QuePaxaPrefix) !void {
        if (!std.meta.eql(self.quepaxa orelse return error.InvalidTimelineOwner, expected))
            return error.InvalidTimelinePosition;
        try self.verifyPlacement(digest, route, public_key);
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
    try driver.installAll(intent, digest, replies);
    try driver.checkpoint();
    const result = try (Activation{ .intent = intent, .acknowledgments = replies }).encode(a);
    errdefer a.free(result);
    try driver.stageActivation(group, table, result, replies);
    return result;
}

pub const Activation = struct {
    intent: Intent,
    acknowledgments: []const Ack,

    const magic = "SAP1";

    // The same counted cover as retirement, under a distinct command tag.
    // Its signed messages retain the activation-specific purpose and cut.
    pub fn encode(self: Activation, a: std.mem.Allocator) ![]u8 {
        const body = try (Split.Retirement{ .prior = self.intent, .acknowledgments = self.acknowledgments }).encode(a);
        body[0..magic.len].* = magic.*;
        return body;
    }

    fn parseFrame(a: std.mem.Allocator, r: *std.Io.Reader) !Activation {
        const body = try Split.Retirement.parseFrame(a, r);
        return .{ .intent = body.prior, .acknowledgments = body.acknowledgments };
    }
};

pub const max_encoded_bytes = Split.Decision.limit;

pub fn decode(a: std.mem.Allocator, comptime T: type, bytes: []const u8) !T {
    if (bytes.len == 0 or bytes.len > max_encoded_bytes) return error.InvalidTableTransitionFence;
    if (comptime T == Split.Publication or T == Split.Retirement or T == Activation) {
        if (!std.mem.startsWith(u8, bytes, T.magic)) return error.InvalidTableTransitionFence;
        var r: std.Io.Reader = .fixed(bytes[T.magic.len..]);
        return T.parseFrame(a, &r) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidTableTransitionFence,
        };
    }
    return record_reader.parseFromSliceLeaky(T, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTableTransitionFence,
    };
}

const MergeFixture = struct {
    const sequence = 211;
    const rangeDigest = local.storage_statement_read_fence.RankedRead.rangeDigest;

    cut: Split,
    plan: Split.Prepared,
    proofs: [4]Split.Frozen,
    keys: [4]StatementPin,

    fn signer(i: usize) !StatementSigner {
        const seed: [32]u8 = @splat(@intCast(i + 1));
        const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        return StatementSigner.fixture(.{ .root_incarnation = 10 + i, .seed = seed, .public_key = pair.public_key.toBytes() });
    }

    const Engines = enum { raft, mixed, mounted };

    fn init(a: std.mem.Allocator, donor_left: bool, engines: Engines) !MergeFixture {
        const edges = [_][]const u8{ "", "a", "\x80\x00\xfe", "\xff", "" };
        const routes = try a.alloc(Range, 4);
        for (routes, 0..) |*route, i| {
            route.* = .{
                .group = 100 + i,
                .shard = 11 + i,
                .range = 21 + i,
                .bounds = rangeDigest(edges[i], edges[i + 1]),
                .primary_root = 200 + i,
                .placement = .{ .node = 1 + i, .store = 1, .replica = 1, .version = 3, .root = 10 + i },
                .quepaxa = if (engines == .mounted or (engines == .mixed and i == 2)) try QuePaxaConfig.init(4 + i, 123 + i, &.{ 3, 2, 1, 4 }) else null,
            };
        }
        const prior = Intent{ .metadata_group = 1, .incarnation = @splat('1'), .table = 9, .generation = 2, .definition = @splat(12), .baseline = 1, .ranges = routes };
        const donor = routes[if (donor_left) @as(usize, 1) else 2];
        var receiver = routes[if (donor_left) @as(usize, 2) else 1];
        receiver.bounds = rangeDigest(edges[1], edges[3]);
        const cut = Split{
            .kind = .merge,
            .fence_generation = 7,
            .prior_epoch = 18,
            .next_epoch = 12,
            .transition = 8,
            .attempt = 7,
            .source = donor.group,
            .destination = receiver,
            .start = edges[1],
            .boundary = edges[2],
            .end = edges[3],
            .donor_left = donor_left,
            .donor_physical = 301,
            .donor_shard = donor.shard,
            .donor_range = donor.range,
        };
        const plan = try cut.prepare(a, Receipt.from(prior), prior);
        var result = MergeFixture{ .cut = cut, .plan = plan, .proofs = undefined, .keys = undefined };
        for (0..routes.len) |i| {
            const owner = try signer(i);
            result.keys[i] = owner.pin();
            result.proofs[i] = try result.freeze(i, owner, @splat(54), @splat(42));
        }
        return result;
    }

    fn freeze(self: *const MergeFixture, i: usize, owner: StatementSigner, copy: [32]u8, hash: [32]u8) !Split.Frozen {
        const route = self.plan.prior.ranges[i];
        const donor = route.group == self.plan.source;
        const cursor: u64 = if (route.group == self.plan.destination) sequence else 0;
        const point = visibility.Progress{
            .owner = .{ .lineage = (try self.plan.prior.timeline()).lineage, .incarnation = try route.domain(self.plan.prior.table) },
            .position = .{ .term = if (route.quepaxa) |config| config.epoch else if (donor) 22 else 3, .index = if (donor) sequence else 10 },
            .last = Time.tick(if (donor) 140 else 82),
            .closed = Time.tick(if (donor) 100 else 82),
            .seal = if (self.plan.isMergeParent(route.group))
                try Split.Frozen.mergeSeal(&self.plan, route, cursor, copy)
            else
                try Split.Frozen.expectedSeal(&self.plan, route, cursor),
        };
        const prefix: ?QuePaxaPrefix = if (route.quepaxa) |cfg| .{ .config = cfg, .index = point.position.index, .hash = hash } else null;
        return Split.Frozen.signAt(&self.plan, i, route.placement, point, point, cursor, &owner, prefix);
    }

    fn decision(self: *const MergeFixture) Split.Decision {
        return .{ .prior = self.plan.prior, .split = self.cut, .sequence = sequence, .proofs = &self.proofs };
    }
};

test "metadata raft apply store statement frontier derives only the adjacent native merge cover" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]bool{ false, true }) |left| {
        const f = try MergeFixture.init(a, left, .mixed);
        const plan = f.plan;
        const prior = plan.prior;
        const active = Receipt.from(prior);
        try std.testing.expect(plan.kind == .merge and plan.parent_start == 1 and plan.receiver_slot == @as(usize, @intFromBool(left)));
        const expected: []const Range = &.{ prior.ranges[0], f.cut.destination, prior.ranges[3] };
        try std.testing.expectEqualDeep(expected, plan.next.ranges);
        for (0..11) |i| {
            var bad = f.cut;
            switch (i) {
                0 => bad.donor_left = !left,
                1 => bad.donor_shard += 1,
                2 => bad.donor_range += 1,
                3 => bad.donor_physical = 0,
                4 => bad.destination.placement.version += 1,
                5 => bad.destination.primary_root += 1,
                6 => bad.destination.range += 1,
                7 => bad.destination.quepaxa = prior.ranges[2 - plan.receiver_slot].quepaxa,
                8 => bad.boundary = "m",
                9 => bad.prior_epoch = bad.next_epoch,
                else => bad.attempt += 1,
            }
            try std.testing.expectError(error.InvalidTableTransitionFence, bad.prepare(a, active, prior));
        }
        var moved = f.cut;
        moved.donor_physical += 1;
        const stale = try moved.prepare(a, active, prior);
        try std.testing.expect(!std.meta.eql(stale.plan, plan.plan));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Frozen.verifyCover(&stale, MergeFixture.sequence, &f.proofs, &f.keys));
        try std.testing.expectError(error.InvalidTableTransitionFence, f.cut.prepare(a, Receipt.from(plan.next), prior));
    }
}

test "metadata raft apply store statement frontier binds one native merge decision to both frozen images" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const seq = MergeFixture.sequence;
    for ([_]MergeFixture.Engines{ .raft, .mixed, .mounted }) |engines| {
        const f = try MergeFixture.init(a, engines != .raft, engines);
        const plan = &f.plan;
        const decision = f.decision();
        const frozen = decision.freezeRequest();
        try std.testing.expectEqual(@as(u64, 0), frozen.sequence);
        const request = try frozen.encode(a);
        const bytes = try decision.encode(a);
        try std.testing.expectEqualStrings("SMF1", request[0..4]);
        try std.testing.expectEqualStrings("SMD1", bytes[0..4]);
        const read = try Split.Decision.read(a, bytes);
        try std.testing.expectEqualDeep(decision, read);
        try std.testing.expectEqualDeep(try Split.Freeze.read(a, request), read.freezeRequest());
        try std.testing.expectEqualSlices(u8, request, try read.freezeRequest().encode(a));
        try std.testing.expectEqualSlices(u8, bytes, try read.encode(a));
        try Split.Frozen.verifyCover(plan, seq, read.proofs, &f.keys);
        // Delivery addresses the receiving root first, regardless of
        // whether it falls to the left or right in the frozen cover.
        const receiver_key = f.keys[1 + plan.receiver_slot];
        const donor_key = f.keys[2 - plan.receiver_slot];
        for ([_]Split.Delivery{
            .{ .parent_key = receiver_key, .other_parent_key = donor_key, .decision = bytes },
            .{ .parent_key = f.keys[0], .decision = bytes },
        }) |delivery| {
            const encoded = try delivery.encodeProjection(a);
            const digest = Split.Publication.identity(bytes);
            const decoded = try Split.Delivery.decodeProjection(a, encoded, digest);
            try std.testing.expectEqualDeep(delivery, decoded);
            const recipient = if (decoded.other_parent_key != null) plan.destination else read.prior.ranges[0].group;
            const checked = try decoded.checkInArena(a, read.prior.table, recipient, digest);
            try std.testing.expectEqualDeep(read, checked.decision);
            try std.testing.expectEqualDeep(plan.*, checked.plan);
            try std.testing.expectEqual(try read.prior.digest(a), checked.plan.prior_preparation);
            try std.testing.expectEqual(try plan.next.digest(a), checked.plan.next_preparation);
            try std.testing.expectError(error.InvalidTableTransitionFence, decoded.checkInArena(a, read.prior.table + 1, recipient, digest));
            try std.testing.expectError(error.InvalidTableTransitionFence, decoded.checkInArena(std.testing.failing_allocator, read.prior.table, recipient, @splat(0)));
            var changed = decoded;
            changed.parent_key.pq_id[0] ^= 1;
            try std.testing.expectError(error.InvalidTimelineOwner, changed.checkInArena(a, read.prior.table, recipient, digest));
            try std.testing.expectError(error.StorageKernelFailure, Split.Delivery.decodeProjection(a, encoded[0..32], digest));
            try std.testing.expectError(error.InvalidTableTransitionFence, Split.Delivery.decodeProjection(a, encoded, @splat(0)));
            encoded[0] = 3;
            try std.testing.expectError(error.StorageKernelFailure, Split.Delivery.decodeProjection(a, encoded, digest));
        }
        try Split.Parents.verifyDelivery(plan, read.prior.ranges[0].group, &read, f.keys[0], null);
        try std.testing.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(plan, plan.destination, &read, donor_key, receiver_key));
        try std.testing.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(plan, plan.destination, &read, receiver_key, null));
        try std.testing.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(plan, plan.source, &read, donor_key, null));

        var invalid = frozen;
        invalid.sequence = seq;
        try std.testing.expectError(error.InvalidTableTransitionFence, invalid.encode(a));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Decision.read(a, bytes[0 .. bytes.len - 1]));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Freeze.read(a, request[0 .. request.len - 1]));
        try std.testing.expectError(error.InvalidTimelinePosition, Split.Frozen.verifyCover(plan, seq - 1, read.proofs, &f.keys));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Frozen.verifyCover(plan, seq, read.proofs[1..], f.keys[1..]));
        const receiver = plan.parent_start + plan.receiver_slot;
        const donor = plan.parent_start + 1 - plan.receiver_slot;
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Frozen.expectedSeal(plan, plan.prior.ranges[donor], seq));
        try std.testing.expectError(error.InvalidTimelinePosition, Split.Frozen.mergeSeal(plan, plan.prior.ranges[receiver], 0, @splat(54)));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Frozen.mergeSeal(plan, plan.prior.ranges[donor], 0, @splat(0)));

        // Independently signed, but from a different snapshot at the same cursor.
        var changed = f.proofs;
        changed[receiver] = try f.freeze(receiver, try MergeFixture.signer(receiver), @splat(55), @splat(42));
        try changed[receiver].verify(plan, receiver, seq, f.keys[receiver]);
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Frozen.verifyCover(plan, seq, &changed, &f.keys));
        var bad = decision;
        bad.proofs = &changed;
        try std.testing.expectError(error.InvalidTableTransitionFence, bad.encode(a));
        var swapped = f.keys;
        std.mem.swap(StatementPin, &swapped[1], &swapped[2]);
        try std.testing.expectError(error.InvalidTimelineOwner, Split.Frozen.verifyCover(plan, seq, read.proofs, &swapped));
        // Editing the sole digest reconstructs a consistent pair but invalidates both signatures.
        const image = bytes.len - read.proofs.len * Split.Decision.recordSize(true, read.proofs.len) - 32;
        bytes[image] ^= 1;
        const forged = try Split.Decision.read(a, bytes);
        try std.testing.expectError(error.InvalidTimelineOwner, Split.Frozen.verifyCover(plan, seq, forged.proofs, &f.keys));
        bytes[image] ^= 1;
        request[0..4].* = "SSF2".*;
        bytes[0..4].* = "SSD2".*;
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Freeze.read(a, request));
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.Decision.read(a, bytes));
    }
}

test "metadata raft apply store statement frontier installs and recovers a two-parent native merge" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const seq = MergeFixture.sequence;
    const Stored = struct {
        fence: struct { route: struct { group_id: u64 } },
        installed: local.storage_db_apply_receipts.OrderedApplyReceipt,
        copy_predecessor: u64 = 0,
        native: visibility.InstalledBaseline,
        record: visibility.SuccessorRecord,

        pub fn verifySplitSide(self: @This(), _: std.mem.Allocator, plan: *const Split.Prepared, side: enum { prior, next }) !void {
            if (side != .next or plan.kind != .merge or plan.destination != self.fence.route.group_id) return error.InvalidTimelineOwner;
        }

        pub fn verifyOrderedTimelineSuccessor(self: @This(), entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, role: visibility.Receiver) !visibility.InstalledBaseline {
            if (parents.len != 2 or !std.meta.eql(self.record, try visibility.successorRecord(entry, bounds, parents, role))) return error.InvalidTimelineBaseline;
            return self.native;
        }
    };
    for ([_]MergeFixture.Engines{ .raft, .mounted, .mixed }, [_]bool{ false, true, false }) |engines, left| {
        const f = try MergeFixture.init(a, left, engines);
        const plan = &f.plan;
        const slot = plan.receiver_slot;
        const proofs = f.proofs[1..3].*;
        const keys = f.keys[1..3].*;
        const range = f.cut.destination;
        const signer = try MergeFixture.signer(1 + slot);
        const pos = local.storage_db_apply_receipts.OrderedApplyReceipt{ .term = if (range.quepaxa) |cfg| cfg.epoch else 4, .index = 11 };
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.successor(plan, range, proofs[slot], keys[slot], seq, 0, pos));
        try std.testing.expectError(error.InvalidTimelinePosition, Split.successorPair(plan, range, proofs, keys, seq, proofs[slot].progress.position));
        try std.testing.expectError(error.InvalidTimelinePosition, Split.successorPair(plan, range, .{ proofs[1], proofs[0] }, .{ keys[1], keys[0] }, seq, pos));
        try std.testing.expectError(error.InvalidTimelineOwner, Split.successorPair(plan, range, proofs, .{ keys[1], keys[0] }, seq, pos));
        var alternate = range;
        alternate.placement.replica += 1;
        alternate.placement.root += 100;
        alternate.primary_root = plan.prior.ranges[2 - slot].primary_root;
        try std.testing.expectError(error.InvalidTimelineOwner, Split.successorPair(plan, alternate, proofs, keys, seq, pos));
        alternate.primary_root += 100;
        const replica = try Split.successorPair(plan, alternate, proofs, keys, seq, pos);
        try std.testing.expectEqualDeep(try alternate.domain(plan.next.table), replica.parent.owner.incarnation);
        try std.testing.expectEqualDeep(proofs[1 - slot].progress, replica.parents()[1 - slot]);
        const cut = try Split.successorPair(plan, range, proofs, keys, seq, pos);
        try std.testing.expect(cut.receiver.retained == slot and cut.entry.predecessor == 10);
        try std.testing.expectEqualDeep(proofs[slot].progress, cut.parent);
        for (cut.parents(), proofs) |parent, proof| try std.testing.expectEqualDeep(proof.progress, parent);
        const floor = try visibility.successorFloor(cut.entry.owner, cut.parents());
        try std.testing.expectEqual(Time.tick(140), floor);
        const prefix: ?QuePaxaPrefix = if (range.quepaxa) |cfg| .{ .config = cfg, .index = pos.index, .hash = @splat(23) } else null;
        var stored = Stored{
            .fence = .{ .route = .{ .group_id = range.group } },
            .installed = pos,
            .record = try visibility.successorRecord(cut.entry, cut.bounds, cut.parents(), cut.receiver),
            .native = .{
                .binding = .{ .root = range.primary_root, .namespace = .{ .table_id = plan.next.table, .shard_id = range.shard, .range_id = range.range } },
                .progress = .{ .owner = cut.entry.owner, .position = pos, .last = floor, .closed = floor },
            },
        };
        const receipt = try Split.Installed.signAt(plan, range, cut, stored.native, &signer, prefix);
        try std.testing.expectEqual(@as(u64, 0), receipt.copy_predecessor);
        try receipt.verifyPair(plan, 1, proofs, keys, seq, signer.pin());
        try std.testing.expectEqualDeep(receipt, try Split.Installed.recoverPairAt(a, plan, range, proofs, keys, seq, stored, stored, &signer, prefix));
        stored.copy_predecessor = 1;
        try std.testing.expectError(error.InvalidTimelinePosition, Split.Installed.recoverPairAt(a, plan, range, proofs, keys, seq, stored, stored, &signer, prefix));
        stored.copy_predecessor = 0;
        stored.record[3] ^= 1;
        try std.testing.expectError(error.InvalidTimelineBaseline, Split.Installed.recoverPairAt(a, plan, range, proofs, keys, seq, stored, stored, &signer, prefix));
        try std.testing.expectError(error.InvalidTableTransitionFence, receipt.verify(plan, 1, proofs[slot], keys[slot], seq, signer.pin()));
        if (engines == .mounted) {
            for (0..2) |i| {
                var other = proofs;
                other[i] = try f.freeze(i + 1, try MergeFixture.signer(i + 1), @splat(54), @splat(43));
                try std.testing.expectError(error.InvalidTimelineBaseline, receipt.verifyPair(plan, 1, other, keys, seq, signer.pin()));
            }
        }
        // Neighbors retain their own proof, cursor and log family.
        const neighbor = plan.next.ranges[2];
        const local_pos = local.storage_db_apply_receipts.OrderedApplyReceipt{ .term = if (neighbor.quepaxa) |cfg| cfg.epoch else 4, .index = 11 };
        const change = try Split.successor(plan, neighbor, f.proofs[3], f.keys[3], seq, 0, local_pos);
        try std.testing.expect(change.receiver == .merge_producer and change.parents().len == 1);
        try std.testing.expectEqualDeep(plan.mergeScope(), change.receiver.merge_producer);
        const proof = try visibility.successorRecord(change.entry, change.bounds, change.parents(), change.receiver);
        var stale = change.receiver;
        stale.merge_producer.donor.range_id += 1;
        try std.testing.expect(!std.meta.eql(proof, try visibility.successorRecord(change.entry, change.bounds, change.parents(), stale)));
        try std.testing.expectEqualDeep(f.proofs[3].progress, change.parent);
        try std.testing.expectError(error.InvalidTableTransitionFence, Split.successorPair(plan, neighbor, proofs, keys, seq, local_pos));
    }
}

test "metadata raft apply store statement frontier retains bounded reversible native merge lineage" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]bool{ false, true }) |left| {
        const f = try MergeFixture.init(a, left, .raft);
        const previous = Receipt.from(f.plan.prior).encode();
        const after = Receipt.from(f.plan.next);
        const id = Split.Publication.identity(try f.decision().encode(a));
        const freeze = Split.Freeze.identity(try f.decision().freezeRequest().encode(a));
        try Receipt.checkSuccessor(&previous, f.cut);
        try std.testing.expectError(error.InvalidTableTransitionFence, after.successor(a, &previous, f.cut, id, @splat(0)));
        const raw = try after.successor(a, &previous, f.cut, id, freeze);
        const remaining = Split.Decision.limit - raw.len - Receipt.Birth.size - 32;
        try Receipt.checkSuccessorCapacity(raw, remaining);
        try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.checkSuccessorCapacity(raw, remaining + 1));
        try std.testing.expectEqualDeep(after, (try Receipt.read(raw)).?);
        const lineage = try Receipt.lineage(raw);
        const removed = Receipt.Birth.at(lineage, 0);
        try std.testing.expect(removed.kind == .merge and removed.donor_left == left);
        try std.testing.expect(removed.donor_physical == f.cut.donor_physical and removed.donor_shard == f.cut.donor_shard and removed.donor_range == f.cut.donor_range);
        try std.testing.expect(removed.source == f.cut.source and removed.child == f.cut.destination.group);
        try std.testing.expectEqualDeep(id, removed.decision);
        try std.testing.expectEqualSlices(u8, &freeze, (try Receipt.historyParts(raw)).freezes);
        try std.testing.expectEqualSlices(u8, f.cut.boundary, try Receipt.boundary(raw, removed));

        var child = f.cut.destination;
        child.group = 303;
        child.primary_root += 100;
        child.bounds = MergeFixture.rangeDigest(f.cut.boundary, f.cut.end);
        var split = Split{
            .fence_generation = 10,
            .prior_epoch = f.cut.next_epoch,
            .next_epoch = 55,
            .transition = 9,
            .attempt = 1,
            .source = f.cut.destination.group,
            .destination = child,
            .start = f.cut.start,
            .boundary = f.cut.boundary,
            .end = f.cut.end,
        };
        const next = try split.prepare(a, after, f.plan.next);
        const extended = try Receipt.from(next.next).successor(a, raw, split, @splat(42), @splat(23));
        try std.testing.expect(std.mem.startsWith(u8, try Receipt.lineage(extended), lineage));
        try std.testing.expect(std.mem.startsWith(u8, (try Receipt.historyParts(extended)).freezes, &freeze));
        try std.testing.expectEqualSlices(u8, f.cut.boundary, try Receipt.boundaries(extended));
        try std.testing.expect(Receipt.Birth.at(try Receipt.lineage(extended), 1).kind == .split);
        split.prior_epoch += 1;
        try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.checkSuccessor(raw, split));
        for ([_]usize{ 124 + 104, 124 + 129, 124 + 133, raw.len - 4 }) |offset| {
            raw[offset] ^= 0x80;
            try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.read(raw));
            raw[offset] ^= 0x80;
        }
        @memset(raw[124 + Receipt.Birth.size ..][0..32], 0);
        try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.read(raw));
        if (left) {
            const full = Receipt.History{ .births = try a.alloc(u8, Receipt.max_changes * Receipt.Birth.size) };
            try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.successorLength(full, 1));
            var oversized = f.cut;
            const boundary = try a.alloc(u8, Split.Decision.limit);
            @memset(boundary, 0x80);
            oversized.boundary = boundary;
            try std.testing.expectError(error.InvalidTableTransitionFence, Receipt.checkSuccessor(&previous, oversized));
        }
    }
}

// Exercise the real codecs at the catalog limit. A decoded seal reserves
// space for its witness even when compact. Keep just one 4096-row vector
// alive at a time and reuse one page buffer across the entire publication.
const StatementCoverFixture = struct {
    const t = std.testing;
    const a = t.allocator;
    const count = 4096;
    const tail = count - evidence_pages.per_page;
    const Kind = evidence_pages.Kind;
    const digest = MergeFixture.rangeDigest;

    body: []u8,
    page: []u8,
    vector: evidence_pages.Vector,

    fn edge(index: usize) [2]u8 {
        var bytes: [2]u8 = undefined;
        std.mem.writeInt(u16, &bytes, @intCast(index), .big);
        return bytes;
    }

    fn pack(kind: Kind, prior: Intent, body: []u8, rows: anytype) !@This() {
        errdefer a.free(body);
        const vector = try evidence_pages.Vector.init(kind, prior.metadata_group, prior.table, count, body);
        const page = try a.alloc(u8, evidence_pages.max_page_len);
        errdefer a.free(page);
        const first = if (kind == .publication) @as(usize, 0) else evidence_pages.max_pages - 1;
        for (first..evidence_pages.max_pages) |i| {
            var fixed = std.heap.FixedBufferAllocator.init(page);
            const offset = i * evidence_pages.per_page;
            const encoded = try vector.encodePage(fixed.allocator(), offset, rows);
            const frame = try evidence_pages.Page.read(encoded);
            try t.expectEqual(page.len, encoded.len);
            try t.expect(encoded.len < 1024 * 1024);
            try t.expectEqual(offset, @as(usize, frame.offset));
            try t.expectEqualDeep(vector, frame.vector);
            try t.expectEqual(evidence_pages.per_page * @sizeOf(Witness), frame.data.len);
        }
        try t.expectError(error.InvalidTableTransitionFence, vector.encodePage(t.failing_allocator, count, rows));
        return .{ .body = body, .page = page, .vector = vector };
    }

    fn deinit(self: @This()) void {
        a.free(self.body);
        a.free(self.page);
    }

    fn seal(row: anytype) *const Seal {
        return if (@hasField(@TypeOf(row.*), "ack")) &row.ack.signature else &row.signature;
    }

    fn checkTail(self: @This(), decoded: anytype) !void {
        const rows = @constCast(decoded);
        try t.expectEqual(count, rows.len);
        for (rows) |*row| try t.expect(seal(row).witness == null);
        try t.expectError(error.InvalidTableTransitionFence, self.vector.attach(0, self.page, rows));
        try t.expectError(error.InvalidTableTransitionFence, self.vector.attach(tail, self.page, rows[1..]));
        const first_witness = self.page.len - evidence_pages.per_page * @sizeOf(Witness);
        self.page[first_witness] ^= 1;
        try t.expectError(error.InvalidTimelineOwner, self.vector.attach(tail, self.page, rows));
        self.page[first_witness] ^= 1;
        try self.vector.attach(tail, self.page, rows);
        try t.expectError(error.InvalidTimelineOwner, self.vector.attach(tail, self.page, rows));
        try t.expectError(error.InvalidTimelineOwner, seal(&rows[tail - 1]).requireWitness());
        for (rows[tail..]) |*row| _ = try seal(row).requireWitness();
    }

    fn receipts(comptime T: type, prior: Intent, evidence: []const u8, signature: *const Seal) !@This() {
        const rows = try a.alloc(if (T == Split.Publication) Split.Installed else Ack, count);
        defer a.free(rows);
        for (rows, prior.ranges, 1..) |*row, route, i| {
            const ack: Ack = .{
                .term = 0,
                .index = i,
                .signature = signature.*,
                .quepaxa = .{ .config = route.quepaxa.?, .index = i, .hash = @splat(253) },
            };
            if (T == Split.Publication) {
                row.* = .{ .mounted = route, .copy_predecessor = i - 1, .ack = ack };
            } else row.* = ack;
        }
        const command: T = if (T == Split.Publication)
            .{ .table = prior.table, .decision = @splat(1), .owners = rows, .cutover = evidence }
        else if (T == Activation)
            .{ .intent = prior, .acknowledgments = rows }
        else
            .{ .prior = prior, .acknowledgments = rows };
        const kind: Kind = if (T == Split.Publication) .publication else if (T == Activation) .activation else .retirement;
        return pack(kind, prior, try command.encode(a), rows);
    }

    fn decision(prior: Intent, signature: *const Seal) !@This() {
        // A split needs room for the daughter. At 4096 parents exercise
        // the larger merge header with parents on opposite sides of a page.
        const first = evidence_pages.per_page - 1;
        const start = edge(first);
        const boundary = edge(first + 1);
        const end = edge(first + 2);
        const donor = prior.ranges[first];
        var receiver = prior.ranges[first + 1];
        receiver.bounds = digest(&start, &end);
        const cut = Split{
            .kind = .merge,
            .fence_generation = 7,
            .prior_epoch = 18,
            .next_epoch = 12,
            .transition = 8,
            .attempt = 7,
            .source = donor.group,
            .destination = receiver,
            .start = &start,
            .boundary = &boundary,
            .end = &end,
            .donor_left = true,
            .donor_physical = 5001,
            .donor_shard = donor.shard,
            .donor_range = donor.range,
        };
        const plan = try cut.prepare(a, Receipt.from(prior), prior);
        defer a.free(plan.next.ranges);
        const proofs = try a.alloc(Split.Frozen, count);
        defer a.free(proofs);
        const sequence = MergeFixture.sequence;
        const lineage = (try prior.timeline()).lineage;
        for (prior.ranges, proofs, 1..) |route, *proof, i| {
            proof.* = .{
                .progress = .{
                    .owner = .{ .lineage = lineage, .incarnation = try route.domain(prior.table) },
                    .position = .{ .term = route.quepaxa.?.epoch, .index = if (route.group == donor.group) sequence else i },
                    .last = Time.tick(82),
                    .closed = Time.tick(82),
                    .seal = if (plan.isMergeParent(route.group))
                        try Split.Frozen.mergeSeal(&plan, route, sequence, @splat(54))
                    else
                        try Split.Frozen.expectedSeal(&plan, route, sequence),
                },
                .prefix_hash = @as([32]u8, @splat(253)),
                .signature = signature.*,
            };
        }
        // Exercise real, independent signatures at the two page edges.
        // The other proofs remain structural size fixtures.
        var signer = try MergeFixture.signer(0);
        defer signer.deinit();
        for (first..first + 2) |i| {
            const point = proofs[i].progress;
            const route = prior.ranges[i];
            proofs[i] = try Split.Frozen.signAt(&plan, i, route.placement, point, point, sequence, &signer, .{
                .config = route.quepaxa.?,
                .index = point.position.index,
                .hash = proofs[i].prefix_hash.?,
            });
        }
        const value: Split.Decision = .{ .prior = prior, .split = cut, .sequence = sequence, .proofs = proofs };
        const packed_body = try pack(.decision, prior, try value.encode(a), proofs);
        errdefer packed_body.deinit();
        const Store = struct {
            pages: [2][]const u8,
            keys: [2][]const u8,
            reads: usize = 0,
            missing: bool = false,
            stopped: ?*std.atomic.Value(bool) = null,

            pub fn get(store: *@This(), slot: []const u8) ![]const u8 {
                const n = store.reads;
                if (n >= 2 or !std.mem.eql(u8, slot, store.keys[n])) return error.UnexpectedPage;
                store.reads += 1;
                if (store.missing and n != 0) return error.NotFound;
                if (store.stopped) |stop| stop.store(true, .release);
                return store.pages[n];
            }
        };
        const vector = packed_body.vector;
        var key_buf: [2][192]u8 = undefined;
        var store: Store = .{ .keys = undefined, .pages = undefined };
        for (0..2) |i| {
            const offset = i * evidence_pages.per_page;
            store.keys[i] = try evidence_pages.key(&key_buf[i], vector.group, vector.table, .decision, offset);
            store.pages[i] = try vector.encodePage(a, offset, proofs);
        }
        defer for (store.pages) |page| a.free(page);
        const span = try evidence_pages.Window.parents(&plan, receiver.group);
        try t.expectEqual(first, span.first);
        try t.expectEqual(2, span.count);
        var partial = std.heap.ArenaAllocator.init(a);
        defer partial.deinit();
        const window = try Split.Decision.readForDelivery(partial.allocator(), packed_body.body, receiver.group);
        try t.expectEqual(2, window.proofs.len);
        const parent_rows = @constCast(window.proofs);
        var canceled = std.atomic.Value(bool).init(false);
        store.stopped = &canceled;
        try t.expectError(error.Canceled, vector.loadParents(&store, span, parent_rows, .{ .cancellation = .fromAtomic(&canceled) }));
        try t.expectEqual(1, store.reads);
        try t.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(&plan, receiver.group, &window, signer.pin(), signer.pin()));
        parent_rows[0].signature = parent_rows[0].signature.compact();
        store.stopped = null;
        store.reads = 0;
        store.missing = true;
        try t.expectError(error.InvalidTableTransitionFence, vector.loadParents(&store, span, parent_rows, .{}));
        try t.expectEqual(2, store.reads);
        parent_rows[0].signature = parent_rows[0].signature.compact();
        store.reads = 0;
        store.missing = false;
        try vector.loadParents(&store, span, parent_rows, .{});
        try t.expectEqual(2, store.reads);
        try Split.Parents.verifyDelivery(&plan, receiver.group, &window, signer.pin(), signer.pin());
        const projected = try evidence_pages.Projection.encode(a, packed_body.body, receiver.group, &plan, window.proofs);
        defer a.free(projected);
        try t.expectEqual(packed_body.body.len + evidence_pages.Projection.max_extra, projected.len);
        try t.expect(projected.len < Split.Decision.limit);
        try t.expectEqualDeep(Split.Publication.identity(packed_body.body), Split.Publication.identity(projected));
        try t.expectError(error.InvalidTableTransitionFence, Split.Decision.readCommitted(t.failing_allocator, projected));
        try t.expectError(error.InvalidTableTransitionFence, Split.Freeze.pendingDestination(projected, true));
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const delivery = Split.Delivery{ .decision = projected, .parent_key = signer.pin(), .other_parent_key = signer.pin() };
        const expected = Split.Publication.identity(packed_body.body);
        const checked = try delivery.checkInArena(arena.allocator(), prior.table, receiver.group, expected);
        const selected = checked.decision;
        try t.expectEqualDeep(plan, checked.plan);
        try t.expectError(error.InvalidTimelineOwner, delivery.checkInArena(arena.allocator(), prior.table, prior.ranges[0].group, expected));
        try t.expectEqual(receiver.group, selected.delivered_to.?);
        try t.expectEqual(2, selected.proofs.len);
        try t.expectEqualDeep(proofs[plan.parent_start..][0..2].*, selected.proofs[0..2].*);
        try Split.Parents.verifyDelivery(&plan, receiver.group, &selected, signer.pin(), signer.pin());
        var other = signer.pin();
        other.pq_id[0] ^= 1;
        try t.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(&plan, receiver.group, &selected, signer.pin(), other));
        try t.expectError(error.InvalidTimelineOwner, Split.Parents.verifyDelivery(&plan, receiver.group, &selected, other, signer.pin()));
        try t.expectError(error.InvalidTableTransitionFence, selected.encode(t.failing_allocator));
        try t.expectError(error.InvalidTimelineOwner, Split.Parents.select(&plan, prior.ranges[0].group, &selected, undefined, null));
        projected[projected.len - 1] ^= 1;
        try t.expectError(error.InvalidTableTransitionFence, Split.Decision.read(arena.allocator(), projected));
        return packed_body;
    }
};

test "metadata raft apply store statement frontier bounds mounted split receipts at 4096 ranges" {
    const t = std.testing;
    const a = t.allocator;
    const fixture = StatementCoverFixture;
    const count = fixture.count;
    try t.expectEqual(count, evidence_pages.max_ranges);
    const routes = try a.alloc(Range, count);
    defer a.free(routes);
    const config = try QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    for (routes, 0..) |*route, i| {
        const start = fixture.edge(i);
        const end = fixture.edge(i + 1);
        route.* = .{
            .group = i + 1,
            .shard = i + 1,
            .range = i + 1,
            .bounds = fixture.digest(if (i == 0) "" else &start, if (i + 1 == count) "" else &end),
            .primary_root = i + 12,
            .placement = .{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 10 },
            .quepaxa = config,
        };
    }
    const prior: Intent = .{
        .ranges = routes,
        .metadata_group = 1,
        .incarnation = @splat('1'),
        .table = 9,
        .generation = 2,
        .definition = @splat(12),
        .baseline = 1,
        .placement_epoch = 1,
        .previous = @splat(3),
    };
    // The 4,096-range preparation must fit the same validation budget at
    // the admitting leader and on replay. Exercise collisions at the very
    // last slot so the budget also covers the full rejection path.
    {
        const scratch = try a.alloc(u8, 256 * 1024);
        defer a.free(scratch);
        var fixed = std.heap.FixedBufferAllocator.init(scratch);
        try t.expectEqualDeep(try prior.digest(a), try prior.digest(fixed.allocator()));
        const last = &routes[count - 1];
        const original = last.*;
        defer last.* = original;
        fixed.reset();
        last.group = routes[0].group;
        try t.expectError(error.InvalidTableTransitionFence, prior.digest(fixed.allocator()));
        fixed.reset();
        last.* = routes[0];
        last.group = original.group;
        try t.expectError(error.InvalidTableTransitionFence, prior.digest(fixed.allocator()));
    }
    // Only apply can validate the certificate and signatures. Here one
    // structurally complete fixture suffices for all four wire formats.
    const evidence = try a.alloc(u8, Split.Publication.max_evidence);
    defer a.free(evidence);
    @memset(evidence, 0xff);
    const signature = Seal.fixture(254);
    inline for (.{ Activation, Split.Decision, Split.Publication, Split.Retirement }) |T| {
        const frame = if (T == Split.Decision)
            try fixture.decision(prior, &signature)
        else
            try fixture.receipts(T, prior, evidence, &signature);
        defer frame.deinit();
        const bytes = frame.body;
        // The merge includes three two-byte bounds and one donor copy.
        const expected = if (T == Split.Decision)
            443 + 344 * count
        else if (T == Split.Publication)
            52 + 320 * count + evidence.len
        else
            144 + 312 * count;
        try t.expectEqual(@as(usize, expected), bytes.len);
        try t.expect(bytes.len < Split.Decision.limit);
        try t.expectEqualStrings(if (T == Split.Decision) "SMD1" else T.magic, bytes[0..4]);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const restored = if (T == Split.Decision)
            try T.readCommitted(arena.allocator(), bytes)
        else
            try decode(arena.allocator(), T, bytes);
        if (T == Split.Decision) {
            try frame.checkTail(restored.proofs);
        } else if (T == Split.Publication) {
            try frame.checkTail(restored.owners);
        } else {
            try frame.checkTail(restored.acknowledgments);
        }
        // Even after hydration a large command must stay compact.
        const repeated = try restored.encode(a);
        defer a.free(repeated);
        try t.expectEqualSlices(u8, bytes, repeated);
        const trailing = try std.mem.concat(a, u8, &.{ bytes, "x" });
        defer a.free(trailing);
        const count_offset = if (T == Split.Decision) 407 else if (T == Split.Publication) 44 else 140;
        const truncated = bytes[0 .. bytes.len - 1];
        for ([_][]const u8{ truncated, trailing, bytes }, 0..) |bad, i| {
            if (i == 2) std.mem.writeInt(u32, bytes[count_offset..][0..4], std.math.maxInt(u32), .big);
            if (T == Split.Decision) {
                // Only the three boundary keys may be allocated before the
                // count and payload length have been checked.
                var keys: [6]u8 = undefined;
                var fixed = std.heap.FixedBufferAllocator.init(&keys);
                try t.expectError(error.InvalidTableTransitionFence, T.readCommitted(fixed.allocator(), bad));
            } else try t.expectError(error.InvalidTableTransitionFence, decode(t.failing_allocator, T, bad));
        }
    }
}

test "metadata raft apply store statement frontier keeps split receipt encodings disjoint" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raft = Range{
        .group = 8,
        .shard = 4,
        .range = 5,
        .bounds = @splat(6),
        .primary_root = 11,
        .placement = .{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 7 },
    };
    const raft_ack = Ack{ .term = 2, .index = 3, .signature = Seal.fixture(4) };
    const config = try QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    var mounted = raft;
    mounted.group = 9;
    mounted.quepaxa = config;
    const prefix = QuePaxaPrefix{ .config = config, .index = 8, .hash = @splat(3) };
    const ack = Ack{ .term = 0, .index = 8, .signature = Seal.fixture(2), .quepaxa = prefix };
    const owners = [_]Split.Installed{ .{ .mounted = raft, .ack = raft_ack }, .{ .mounted = mounted, .ack = ack } };
    const routes = [_]Range{ raft, mounted };
    const replies = [_]Ack{ raft_ack, ack };
    var publication = Split.Publication{ .table = 9, .decision = @splat(7), .owners = owners[0..1] };
    var retirement = Split.Retirement{
        .prior = .{ .metadata_group = 7, .incarnation = @splat(1), .table = 9, .definition = @splat(2), .generation = 1, .baseline = 5, .ranges = routes[0..1] },
        .acknowledgments = replies[0..1],
    };
    inline for (.{ publication, retirement }) |value| {
        const json = if (@TypeOf(value) == Split.Publication)
            try std.json.Stringify.valueAlloc(a, .{ .table = value.table, .decision = value.decision, .owners = value.owners }, .{})
        else
            try std.json.Stringify.valueAlloc(a, .{ .prior = value.prior, .acknowledgments = value.acknowledgments }, .{});
        const T = @TypeOf(value);
        const Other = if (T == Split.Publication) Split.Retirement else Split.Publication;
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(std.testing.failing_allocator, T, json));
        const bytes = try value.encode(a);
        try std.testing.expectEqualStrings(T.magic, bytes[0..4]);
        try std.testing.expectEqual(@as(usize, if (T == Split.Publication) 52 + 320 + @sizeOf(Witness) else 112 + 312 + @sizeOf(Witness)), bytes.len);
        try std.testing.expectEqualDeep(value, try decode(a, T, bytes));
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(std.testing.failing_allocator, Other, bytes));
        if (T == Split.Publication) {
            const forged = try std.mem.concat(a, u8, &.{ bytes, "x" });
            std.mem.writeInt(u32, forged[48..52], 1, .big);
            try std.testing.expectError(error.InvalidTableTransitionFence, decode(std.testing.allocator, T, forged));
        }
    }
    publication.cutover = "x";
    try std.testing.expectError(error.InvalidTableTransitionFence, publication.encode(std.testing.allocator));
    publication.cutover = null;
    publication.owners = &.{};
    try std.testing.expectError(error.InvalidTableTransitionFence, publication.encode(std.testing.failing_allocator));
    retirement.acknowledgments = &.{};
    try std.testing.expectError(error.InvalidTableTransitionFence, retirement.encode(std.testing.failing_allocator));
    retirement.prior.ranges = &.{};
    try std.testing.expectError(error.InvalidTableTransitionFence, retirement.encode(std.testing.failing_allocator));
    publication.owners = &owners;
    retirement.prior.ranges = &routes;
    retirement.acknowledgments = &replies;
    inline for (.{ publication, retirement }) |value| {
        const T = @TypeOf(value);
        const json = try std.json.Stringify.valueAlloc(a, value, .{});
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(a, T, json));
        const bytes = try value.encode(a);
        try std.testing.expectEqualDeep(value, try decode(a, T, bytes));
        // Reject a Raft hash, a missing mounted hash and an empty voter
        // roster even when the record and envelope lengths are exact.
        const record: usize = (if (T == Split.Publication) 320 else 312) + @sizeOf(Witness);
        const second = bytes.len - record;
        bytes[second - 1] = 1;
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(a, T, bytes));
        bytes[second - 1] = 0;
        @memset(bytes[bytes.len - 32 ..], 0);
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(a, T, bytes));
        @memcpy(bytes[bytes.len - 32 ..], &prefix.hash);
        @memset(bytes[second + 136 ..][0..32], 0);
        try std.testing.expectError(error.InvalidTableTransitionFence, decode(a, T, bytes));
    }
    // Compression must not silently rebind a receipt to the range or
    // position when its uncompressed prefix disagrees.
    var inconsistent = [_]Split.Installed{owners[1]};
    publication.owners = &inconsistent;
    inconsistent[0].ack.quepaxa.?.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, publication.encode(a));
    inconsistent[0].ack.quepaxa.?.index = prefix.index;
    inconsistent[0].ack.quepaxa.?.config.epoch += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, publication.encode(a));
    publication.owners = &owners;
    publication.cutover = "";
    try std.testing.expectError(error.InvalidTableTransitionFence, publication.encode(std.testing.failing_allocator));
    publication.cutover = try a.alloc(u8, Split.Publication.max_evidence + 1);
    try std.testing.expectError(error.InvalidTableTransitionFence, publication.encode(std.testing.failing_allocator));
    retirement.prior.placement_epoch = 1;
    try std.testing.expectError(error.InvalidTableTransitionFence, retirement.encode(std.testing.failing_allocator));
}

test "metadata raft apply store statement frontier cancels between frozen witnesses and before delivery" {
    const Stop = struct {
        stop_at: usize,
        calls: usize = 0,

        fn checkpoint(raw: *const anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            if (self.calls == self.stop_at) return error.Canceled;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f = try MergeFixture.init(arena.allocator(), true, .mixed);
    const seq = MergeFixture.sequence;
    var stop = Stop{ .stop_at = 2 };
    const budget: local.api_routing_budget.RoutingBudget = .{ .cancellation = .{ .ptr = &stop, .check_fn = Stop.checkpoint } };
    // The second proof is invalid. The caller withdrew before it was reached.
    var invalid = f.proofs;
    invalid[1].signature.digest[0] ^= 1;
    try std.testing.expectError(error.Canceled, Split.Frozen.verifyCoverWithBudget(&f.plan, seq, &invalid, &f.keys, budget));
    try std.testing.expectError(error.InvalidTimelineOwner, Split.Frozen.verifyCover(&f.plan, seq, &invalid, &f.keys));
    stop = .{ .stop_at = f.proofs.len + 1 };
    try std.testing.expectError(error.Canceled, Split.Frozen.verifyCoverWithBudget(&f.plan, seq, &f.proofs, &f.keys, budget));
    try Split.Frozen.verifyCover(&f.plan, seq, &f.proofs, &f.keys);
}

test "metadata raft apply store statement frontier requires both enrolled keys and the exact witness" {
    const issuer = try MergeFixture.signer(0);
    const foreign = try MergeFixture.signer(1);
    const pin = issuer.pin();
    const payload: [32]u8 = @splat(37);
    try std.testing.expectEqual(7219, @sizeOf(Witness));
    try std.testing.expectEqual(local.api_distributed_txn_contract.statement_witness_text_bytes, statement_seal.witness_text_len);
    const sealed = try Seal.issue(.statement_owner, &issuer, payload);
    try sealed.verify(.statement_owner, pin, payload);
    try std.testing.expectError(error.Forbidden, sealed.verify(.statement_copy, pin, payload));
    try std.testing.expectError(error.Forbidden, sealed.verify(.statement_owner, .{ .classical = foreign.pin().classical, .pq_id = pin.pq_id }, payload));
    try std.testing.expectError(error.InvalidTimelineOwner, sealed.verify(.statement_owner, .{ .classical = pin.classical, .pq_id = foreign.pin().pq_id }, payload));

    const a = std.testing.allocator;
    const encoded = try std.json.Stringify.valueAlloc(a, sealed, .{});
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"classical\":\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"digest\":\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"witness\":\"") != null);
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(Seal, a, "{\"classical\":[],\"digest\":\"\"}", .{}));
    const enrolled = try std.json.Stringify.valueAlloc(a, pin, .{});
    defer a.free(enrolled);
    const tolerant = std.json.ParseOptions{ .ignore_unknown_fields = true, .duplicate_field_behavior = .use_last };
    // Proof fields never inherit compatibility exceptions from an envelope.
    const extra = try std.mem.concat(a, u8, &.{ "{\"extra\":true,", encoded[1..] });
    defer a.free(extra);
    try std.testing.expectError(error.UnknownField, record_reader.parseFromSlice(Seal, a, extra, tolerant));
    const duplicate = try std.mem.concat(a, u8, &.{ enrolled[0 .. enrolled.len - 1], ",", enrolled[1..] });
    defer a.free(duplicate);
    try std.testing.expectError(error.DuplicateField, record_reader.parseFromSlice(StatementPin, a, duplicate, tolerant));
    for ([_]StatementPin{
        .{ .classical = @splat(0), .pq_id = pin.pq_id },
        .{ .classical = pin.classical, .pq_id = @splat(0) },
    }) |missing| {
        const invalid = try std.json.Stringify.valueAlloc(a, missing, .{});
        defer a.free(invalid);
        try std.testing.expectError(error.UnexpectedToken, record_reader.parseFromSlice(StatementPin, a, invalid, tolerant));
        try std.testing.expectError(error.InvalidTimelineOwner, sealed.verify(.statement_owner, missing, payload));
    }
    try std.testing.expect(std.mem.indexOf(u8, enrolled, "\"pq_id\":\"") != null);
    var decoded_pin = try std.json.parseFromSlice(StatementPin, a, enrolled, .{});
    defer decoded_pin.deinit();
    try std.testing.expectEqualDeep(pin, decoded_pin.value);
    var decoded = try std.json.parseFromSlice(Seal, a, encoded, .{});
    defer decoded.deinit();
    try decoded.value.verify(.statement_owner, pin, payload);
    var reference = decoded.value.compact();
    const compact = try std.json.Stringify.valueAlloc(a, reference, .{});
    defer a.free(compact);
    try std.testing.expect(std.mem.indexOf(u8, compact, "witness") == null);
    try std.testing.expectError(error.InvalidTimelineOwner, reference.verify(.statement_owner, pin, payload));
    const witness = try sealed.requireWitness();
    var unrelated = witness.*;
    unrelated[unrelated.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, reference.attach(&unrelated));
    try reference.attach(witness);
    try std.testing.expectError(error.InvalidTimelineOwner, reference.attach(witness));
    try reference.verify(.statement_owner, pin, payload);
    reference.classical[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, reference.verify(.statement_owner, pin, payload));
}

test "metadata raft apply store statement frontier distinguishes a voter prefix from a Raft term" {
    const a = std.testing.allocator;
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9));
    const signer = try StatementSigner.fixture(.{ .root_incarnation = 7, .seed = @splat(9), .public_key = pair.public_key.toBytes() });
    const position = Placement{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 7 };
    const legacy = Range{ .group = 8, .shard = 4, .range = 5, .bounds = @splat(6), .primary_root = 11, .placement = position };
    const old = Intent{ .metadata_group = 1, .incarnation = "11111111111111111111111111111111".*, .table = 9, .generation = 2, .definition = @splat(12), .baseline = 1, .ranges = &.{legacy} };
    const challenge = old.logicalDigest();
    const raft = try OwnerProof.sign(challenge, 9, 8, position, 11, 2, &signer);
    const old_bytes = try std.json.Stringify.valueAlloc(a, .{ .plan = old, .proof = raft }, .{});
    defer a.free(old_bytes);
    try std.testing.expect(std.mem.indexOf(u8, old_bytes, "quepaxa") == null);
    try std.testing.expect(std.mem.indexOf(u8, old_bytes, "\"previous\":null") != null);
    try raft.verify(challenge, 9, 8, signer.pin());
    const config = try QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    const other = try QuePaxaConfig.init(2, 42, &.{ 1, 3, 2 });
    try std.testing.expectError(error.InvalidTimelineOwner, QuePaxaConfig.init(2, 42, &.{ 1, 2, 1 }));
    var route = legacy;
    route.quepaxa = config;
    var plan = old;
    plan.ranges = &.{route};
    try std.testing.expect(!plan.sameCut(old));
    try std.testing.expectEqualDeep(challenge, plan.logicalDigest());
    try std.testing.expect(!std.meta.eql(try plan.digest(a), try old.digest(a)));
    var rebound = route;
    rebound.quepaxa = other;
    var replacement = plan;
    replacement.ranges = &.{rebound};
    try std.testing.expect(!replacement.sameCut(plan));
    try std.testing.expect(!std.meta.eql(try replacement.digest(a), try plan.digest(a)));
    const prefix = QuePaxaPrefix{ .config = config, .index = 10, .hash = @splat(14) };
    const binding = visibility.Binding{ .root = route.primary_root, .namespace = .{ .table_id = 9, .shard_id = route.shard, .range_id = route.range } };
    const instant = Time.tick(plan.baseline);
    const receipt = visibility.InstalledBaseline{ .binding = binding, .progress = .{
        .owner = .{ .lineage = (try plan.timeline()).lineage, .incarnation = binding.domain().? },
        .position = .{ .term = config.epoch, .index = prefix.index },
        .closed = instant,
        .last = instant,
    } };
    const digest = try plan.digest(a);
    const ack = try Ack.signOrdered(a, plan, 0, receipt, &signer, prefix);
    try ack.verifyPlacement(digest, route, signer.pin());
    try std.testing.expectError(error.InvalidTimelinePosition, ack.verifyPlacement(digest, legacy, signer.pin()));
    var wrong_owner = route;
    wrong_owner.quepaxa = other;
    try std.testing.expectError(error.InvalidTimelineOwner, ack.verifyPlacement(digest, wrong_owner, signer.pin()));
    var mixed = ack;
    mixed.term = 2;
    try std.testing.expectError(error.InvalidTimelinePosition, mixed.verifyPlacement(digest, route, signer.pin()));
    mixed = ack;
    mixed.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, mixed.verifyPlacement(digest, route, signer.pin()));
    try std.testing.expectError(error.InvalidTimelineBaseline, ack.verifyPlacement(@splat(1), route, signer.pin()));
    try ack.verifyPrefix(digest, route, signer.pin(), prefix);
    try std.testing.expectError(error.InvalidTimelineOwner, ack.verify(digest, legacy, signer.pin()));
    try std.testing.expectError(error.InvalidTimelineOwner, Ack.sign(a, plan, 0, receipt, &signer));
    var forged = ack;
    forged.quepaxa.?.hash[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, forged.verifyPrefix(digest, route, signer.pin(), prefix));
    try std.testing.expectError(error.InvalidTimelineBaseline, forged.verifyPrefix(digest, route, signer.pin(), forged.quepaxa.?));
    var stale = prefix;
    stale.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, Ack.signOrdered(a, plan, 0, receipt, &signer, stale));
    const wire = try std.json.Stringify.valueAlloc(a, .{ .installed = ack }, .{});
    defer a.free(wire);
    try std.testing.expect(wire.len <= local.api_distributed_txn_contract.max_split_install_reply_bytes);
    // Exercise the owner HTTP writer and the direct reply reader using a
    // real enrolled proof. Compare against the separately selected pin.
    const Reply = union(enum) { installed: Ack };
    const sent = try @import("antfly-json").internal.valueAlloc(a, Reply{ .installed = ack }, .{});
    defer a.free(sent);
    try std.testing.expectEqualStrings(wire, sent);
    const received = try record_reader.parseFromSlice(Reply, a, sent, .{});
    defer received.deinit();
    try received.value.installed.verifyPrefix(digest, route, signer.pin(), prefix);
    const inspected = try OwnerProof.signPrefix(challenge, 9, 8, position, 11, prefix, &signer, false);
    try inspected.verifyPrefix(challenge, 9, 8, signer.pin(), config);
    try std.testing.expectError(error.InvalidTimelineOwner, inspected.verify(challenge, 9, 8, signer.pin()));
    try std.testing.expectError(error.InvalidTimelineOwner, raft.verifyPrefix(challenge, 9, 8, signer.pin(), config));
    try std.testing.expectError(error.InvalidTimelineOwner, inspected.verifyPrefix(challenge, 9, 8, signer.pin(), other));
    const encoded = try std.json.Stringify.valueAlloc(a, inspected, .{});
    defer a.free(encoded);
    const parsed = try std.json.parseFromSlice(OwnerProof, a, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(inspected, parsed.value);
    for (0..4) |i| {
        var changed = inspected;
        switch (i) {
            0 => changed.quepaxa.?.index += 1,
            1 => changed.quepaxa.?.hash[0] ^= 1,
            2 => changed.drained = true,
            else => changed.term = 2,
        }
        try std.testing.expectError(error.InvalidTimelineOwner, changed.verifyPrefix(challenge, 9, 8, signer.pin(), config));
    }
}

test "metadata raft apply store statement frontier binds mounted split copies and retirement to one prefix" {
    const a = std.testing.allocator;
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9));
    const signer = try StatementSigner.fixture(.{ .root_incarnation = 7, .seed = @splat(9), .public_key = pair.public_key.toBytes() });
    const placement = Placement{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 7 };
    const config = try QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    const other = try QuePaxaConfig.init(2, 42, &.{ 1, 3, 2 });
    const prefix = QuePaxaPrefix{ .config = config, .index = 10, .hash = @splat(14) };
    const route = Range{ .group = 8, .shard = 4, .range = 5, .bounds = @splat(6), .primary_root = 11, .placement = placement, .quepaxa = config };
    const prior = Intent{ .metadata_group = 1, .incarnation = @splat('1'), .table = 9, .generation = 2, .definition = @splat(12), .baseline = 1, .ranges = &.{route} };
    const alternate = Placement{ .node = 2, .store = 3, .replica = 2, .version = 3, .root = 8 };
    // A replacement inherits the slot, never the selected voter's roots
    // or its local metadata version counter.
    var replacement = alternate;
    replacement.replica = placement.replica;
    replacement.version = 1;
    try std.testing.expectError(error.InvalidTimelineOwner, prior.mountedRange(8, replacement, 12, config));
    var selected = route;
    selected.quepaxa = null;
    var raft_prior = prior;
    raft_prior.ranges = &.{selected};
    var incoming = selected;
    incoming.placement = replacement;
    incoming.primary_root = 12;
    try std.testing.expectEqualDeep(selected, try raft_prior.validateMountedRange(incoming));
    for (0..4) |alias| {
        var invalid_mount = incoming;
        switch (alias) {
            0 => invalid_mount.placement.node = placement.node,
            1 => invalid_mount.placement.store = placement.store,
            2 => invalid_mount.placement.root = placement.root,
            3 => invalid_mount.primary_root = selected.primary_root,
            else => unreachable,
        }
        try std.testing.expectError(error.InvalidTimelineOwner, raft_prior.validateMountedRange(invalid_mount));
    }
    const round = prior.logicalDigest();
    const inspected = try OwnerProof.signPrefix(round, 9, 8, placement, 11, prefix, &signer, false);
    try std.testing.expect(!try prior.alternateParent(8, inspected));
    const other_pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(10));
    const voter = try StatementSigner.fixture(.{ .root_incarnation = alternate.root, .seed = @splat(10), .public_key = other_pair.public_key.toBytes() });
    const inspection = try OwnerProof.signPrefix(round, 9, 8, alternate, 12, prefix, &voter, false);
    try inspection.verifyPrefix(round, 9, 8, voter.pin(), config);
    try std.testing.expect(try prior.alternateParent(8, inspection));
    var stale_inspection = inspection;
    stale_inspection.quepaxa.?.config = other;
    try std.testing.expectError(error.InvalidTimelineOwner, prior.alternateParent(8, stale_inspection));
    try std.testing.expectError(error.InvalidTimelineOwner, prior.alternateParent(8, try OwnerProof.signReplacement(round, 9, 8, alternate, 12, prefix, &voter)));
    const recovered = try prior.mountedRange(8, alternate, 12, config);
    try std.testing.expectEqualDeep(alternate, recovered.placement);
    try std.testing.expectEqual(@as(u128, 12), recovered.primary_root);
    try std.testing.expectEqualDeep(route, try prior.validateMountedRange(recovered));
    try std.testing.expectError(error.InvalidTimelineOwner, prior.mountedRange(8, alternate, 0, config));
    try std.testing.expectError(error.InvalidTimelineOwner, prior.mountedRange(8, alternate, route.primary_root, config));
    try std.testing.expectError(error.InvalidTimelineOwner, prior.mountedRange(8, placement, 12, config));
    try std.testing.expectError(error.InvalidTimelineOwner, prior.mountedRange(8, alternate, 12, other));
    const challenge = try prior.digest(a);
    const Copy = Split.CopyProof;
    const roles = [_]Copy.Role{ .source, .destination, .advanced, .ineligible };
    const key = signer.pin();
    var probe_hash = std.crypto.hash.Blake3.init(.{});
    probe_hash.update(&challenge);
    number(&probe_hash, 41);
    var probe: [32]u8 = undefined;
    probe_hash.final(&probe);
    const discovery = try OwnerProof.signPrefix(probe, 9, 8, placement, 11, prefix, &signer, false);
    for (roles) |role| {
        const proof = try Copy.signPrefix(role, 41, challenge, 9, 8, placement, 11, prefix, &signer);
        try proof.verifyPrefix(role, challenge, 9, 8, key, config);
        for (roles) |wrong| {
            if (role != wrong) try std.testing.expectError(error.InvalidTimelineOwner, proof.verifyPrefix(wrong, challenge, 9, 8, key, config));
        }
        try std.testing.expectError(error.InvalidTimelineOwner, proof.verify(role, challenge, 9, 8, key));
        try std.testing.expectError(error.InvalidTimelineOwner, proof.verifyPrefix(role, challenge, 9, 8, key, other));
        for (0..5) |i| {
            var changed = proof;
            switch (i) {
                0 => changed.owner.quepaxa.?.index += 1,
                1 => changed.owner.quepaxa.?.hash[0] ^= 1,
                2 => changed.owner.primary_root += 1,
                3 => changed.sequence += 1,
                else => changed.owner = discovery,
            }
            try std.testing.expectError(error.InvalidTimelineOwner, changed.verifyPrefix(role, challenge, 9, 8, key, config));
        }
    }
    var remounted = route;
    remounted.primary_root += 1;
    var wrong_owner = route;
    wrong_owner.quepaxa = other;
    const ineligible = try Copy.signPrefix(.ineligible, 0, challenge, 9, 8, placement, 11, prefix, &signer);
    try ineligible.verifyIneligible(challenge, 9, route, key);
    try std.testing.expectError(error.InvalidTimelineOwner, ineligible.verifyIneligible(@splat(9), 9, route, key));
    const advanced = try Copy.signPrefix(.advanced, 41, challenge, 9, 8, placement, 11, prefix, &signer);
    try std.testing.expectError(error.InvalidTimelineOwner, advanced.verifyIneligible(challenge, 9, route, key));
    try advanced.verifyAdvance(challenge, 9, route, 40, key);
    try std.testing.expectError(error.InvalidTimelineOwner, advanced.verifyAdvance(challenge, 9, route, 41, key));
    try std.testing.expectError(error.InvalidTimelineOwner, advanced.verifyAdvance(challenge, 9, remounted, 40, key));
    try std.testing.expectError(error.InvalidTimelineOwner, advanced.verifyAdvance(challenge, 9, wrong_owner, 40, key));
    const legacy = try Copy.sign(.advanced, 41, challenge, 9, 8, placement, 11, 2, &signer);
    try std.testing.expectError(error.InvalidTimelineOwner, legacy.verifyAdvance(challenge, 9, route, 40, key));

    const Retirement = Split.Retirement;
    const digest = Retirement.challenge(challenge, 5, @splat(21), null);
    const point = visibility.Progress{
        .owner = .{ .lineage = (try prior.timeline()).lineage, .incarnation = try route.domain(9) },
        .position = .{ .term = config.epoch, .index = prefix.index },
        .closed = Time.tick(1),
        .last = Time.tick(1),
    };
    const raw = .{ .position = point.position, .seal = point.seal };
    const ack = try Retirement.signAt(digest, prior, 0, placement, 9, point, raw, &signer, prefix);
    try ack.verifyPrefix(digest, route, key, prefix);
    var altered = ack;
    altered.quepaxa.?.hash[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineBaseline, altered.verifyPlacement(digest, route, key));
    try std.testing.expectError(error.InvalidTimelineOwner, ack.verifyPlacement(digest, wrong_owner, key));
    try std.testing.expectError(error.InvalidTimelineOwner, Retirement.sign(digest, prior, 0, placement, 9, point, raw, &signer));
    try std.testing.expectError(error.InvalidTimelineOwner, Retirement.signAt(digest, prior, 0, placement, 10, point, raw, &signer, prefix));
    var stale = prefix;
    stale.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, Retirement.signAt(digest, prior, 0, placement, 9, point, raw, &signer, stale));
    try std.testing.expectError(error.InvalidTimelineOwner, Retirement.mountedChallenge(digest, route, wrong_owner));
    remounted.placement.version += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, Retirement.mountedChallenge(digest, route, remounted));
    remounted.placement = .{ .node = 2, .store = 3, .replica = 2, .version = 3, .root = 8 };
    const moved = try Retirement.mountedChallenge(digest, route, remounted);
    try std.testing.expect(!std.meta.eql(moved, digest));
}

test "metadata raft apply store statement frontier rebinds every owner against one challenge" {
    const a = std.testing.allocator;
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9));
    const signer = try StatementSigner.fixture(.{ .root_incarnation = 7, .seed = @splat(9), .public_key = pair.public_key.toBytes() });
    const old = Placement{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 6 };
    const moved = Placement{ .node = 2, .store = 3, .replica = 2, .version = 3, .root = 7 };
    const config = try QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    const ranges = [_]Range{
        .{ .group = 8, .shard = 4, .range = 5, .bounds = @splat(6), .primary_root = 11, .placement = old, .quepaxa = config },
        .{ .group = 9, .shard = 5, .range = 6, .bounds = @splat(7), .primary_root = 12, .placement = old },
        .{ .group = 10, .shard = 6, .range = 7, .bounds = @splat(8), .primary_root = 13, .placement = moved },
    };
    const intent = Intent{ .metadata_group = 1, .incarnation = @splat('1'), .table = 9, .generation = 2, .definition = @splat(12), .baseline = 1, .ranges = &ranges };
    const challenge = try intent.digest(a);
    const prefix = QuePaxaPrefix{ .config = config, .index = 10, .hash = @splat(55) };
    var votes = [_]OwnerProof.Observation{
        .{ .proof = try OwnerProof.signPrefix(challenge, 9, 8, moved, 21, prefix, &signer, true), .key = signer.pin() },
        .{ .proof = try OwnerProof.sign(challenge, 9, 9, moved, 22, 5, &signer), .key = signer.pin() },
        .{ .proof = try OwnerProof.sign(challenge, 9, 10, moved, 13, 8, &signer), .key = signer.pin() },
    };
    const drained = votes[0];
    votes[0].proof = try OwnerProof.signPrefix(challenge, 9, 8, moved, 21, prefix, &signer, false);
    try std.testing.expectError(error.InvalidTimelineOwner, intent.rebind(a, &votes));
    votes[0].proof = try OwnerProof.signReplacement(challenge, 9, 8, moved, 21, prefix, &signer);
    const replacement = (try intent.rebind(a, &votes)).?;
    defer a.free(replacement.ranges);
    try std.testing.expectEqualDeep(intent.logicalDigest(), replacement.logicalDigest());
    try std.testing.expectError(error.InvalidTimelineOwner, replacement.rebind(a, &votes));
    votes[0].proof.drained = true;
    try std.testing.expectError(error.InvalidTimelineOwner, intent.rebind(a, &votes));
    votes[0].proof.replacement = false;
    try std.testing.expectError(error.InvalidTimelineOwner, intent.rebind(a, &votes));
    votes[0] = drained;
    try std.testing.expectError(error.InvalidTimelineOwner, intent.rebind(a, votes[0..2]));
    const rebound = (try intent.rebind(a, &votes)).?;
    defer a.free(rebound.ranges);
    try std.testing.expectEqual(1, rebound.placement_epoch);
    try std.testing.expectEqualDeep(challenge, rebound.previous.?);
    try std.testing.expectEqualDeep(intent.logicalDigest(), rebound.logicalDigest());
    for (rebound.ranges) |route| try std.testing.expectEqualDeep(moved, route.placement);
    const next = try rebound.digest(a);
    try std.testing.expectError(error.InvalidTimelineOwner, rebound.rebind(a, &votes));
    votes[2].proof = try OwnerProof.sign(next, 9, 10, moved, 13, 8, &signer);
    try std.testing.expectError(error.InvalidTimelineOwner, intent.rebind(a, &votes));
    votes[1].proof = try OwnerProof.sign(next, 9, 9, moved, 22, 5, &signer);
    votes[0].proof = try OwnerProof.signPrefix(next, 9, 8, moved, 21, prefix, &signer, true);
    try std.testing.expect(try rebound.rebind(a, &votes) == null);
    var stale = prefix;
    stale.config.epoch += 1;
    votes[0].proof = try OwnerProof.signPrefix(next, 9, 8, moved, 21, stale, &signer, true);
    try std.testing.expectError(error.InvalidTimelineOwner, rebound.rebind(a, &votes));
}
