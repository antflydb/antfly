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

//! A prior statement intent is a reader floor only while its original
//! voter configuration is provable. Older command decoders reject the
//! carries_statement_audience field and cannot replay past this entry.
//! Do not infer the independent reader from a batch or snapshot version.
const std = @import("std");
const raft = @import("raft_engine").core;
const batch = @import("raft_batch.zig");
const statement_entry = @import("statement_entry.zig");
const statement_route = @import("statement_route.zig");
const protocol = @import("../common/data_raft_protocol.zig");
const sources = @import("antfly_local_sources");
const dependencies = sources.storage_db_enrichment_context_dependency_store;

const Sha256 = std.crypto.hash.sha2.Sha256;
pub const max_intent_bytes = 128 * 1024;

pub const Scope = struct {
    group: u64,
    incarnation: u64,
    leader_term: u64,
    voters: usize,
    roster: [32]u8,

    pub fn eligible(self: Scope, version: u16, effect: u16, affirmative_peers: usize) bool {
        // The local leader is also a reader. Retained history can cover
        // missing voters only after an active majority has answered.
        return version == protocol.batch_context_inherited_rows_protocol_version and
            effect == protocol.statement_audience_protocol and
            self.voters >= 3 and affirmative_peers < self.voters and affirmative_peers >= self.voters / 2;
    }
};

/// Borrowed from the group under its Raft owner lock. No allocations,
/// storage calls, JSON decoding or network probes under that lock.
pub const History = struct {
    status: raft.Status,
    incarnation: u64,
    pending_conf: u64,
    stable: u64,
    entries: []const raft.Entry,

    pub fn capture(host: anytype, id: u64) ?History {
        const group = host.runtime_host.group(id) orelse return null;
        const core = &group.raw_node.raft;
        if (core.log.snapshot_index != 0) return null;
        return .{
            .status = group.status(),
            .incarnation = host.runtime_host.group_incarnations.get(id) orelse return null,
            .pending_conf = core.pending_conf_index,
            .stable = core.log.stable_index,
            .entries = core.log.entries.items,
        };
    }

    pub fn scope(self: History) ?Scope {
        const s = self.status;
        const c = s.conf_state;
        if (s.group_id == 0 or self.incarnation == 0 or s.soft.role != .leader or
            s.soft.leader_id != s.id or s.hard.current_term == 0 or
            c.voters.len < 3 or c.learners.len != 0 or c.learners_next.len != 0 or
            c.voters_outgoing.len != 0 or c.auto_leave or
            std.mem.indexOfScalar(u64, c.voters, s.id) == null or
            self.pending_conf > s.applied_index or s.applied_index > s.hard.commit_index or
            s.hard.commit_index > s.last_index or s.last_index != self.entries.len or
            self.entries.len > 4096) return null;
        return .{
            .group = s.group_id,
            .incarnation = self.incarnation,
            .leader_term = s.hard.current_term,
            .voters = c.voters.len,
            .roster = digest(std.mem.sliceAsBytes(c.voters)),
        };
    }

    // Require a contiguous log from genesis, including its pending tail.
    // This rejects replacement followed by restoration of the same IDs.
    // A compacted or long history needs the ordinary all-reader probe.
    fn unchanged(self: History, expected: Scope) bool {
        if (!std.meta.eql(expected, self.scope() orelse return false)) return false;
        var term: u64 = 0;
        for (self.entries, 1..) |entry, index| {
            if (entry.index != index or entry.entry_type != .normal or entry.term == 0 or
                entry.term < term or entry.term > expected.leader_term) return false;
            term = entry.term;
        }
        return true;
    }

    /// Keep only offsets and a single scan budget between acquisitions of
    /// the owner lock. Never retain a borrowed entry over a storage call.
    pub const Search = struct {
        end: usize = std.math.maxInt(usize),
        remaining: usize = 1024 * 1024,
    };

    pub fn nextCandidate(self: History, expected: Scope, search: *Search) ?Pin {
        if (!self.unchanged(expected)) return null;
        search.end = @intCast(@min(search.end, self.status.applied_index, self.stable));
        while (search.end != 0) {
            search.end -= 1;
            const entry = self.entries[search.end];
            if (entry.data.len > max_intent_bytes) continue;
            if (entry.data.len > search.remaining) {
                search.end = 0;
                return null;
            }
            search.remaining -= entry.data.len;
            // Stamped commands carry the JSON as a string in statement_rows.
            // Both encodings require full verification outside the lock.
            if (std.mem.indexOf(u8, entry.data, "\"carries_statement_audience\":true") == null and
                std.mem.indexOf(u8, entry.data, "\\\"carries_statement_audience\\\":true") == null) continue;
            return .{ .scope = expected, .index = entry.index, .term = entry.term, .digest = digest(entry.data) };
        }
        return null;
    }
};

fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    Sha256.hash(bytes, &result, .{});
    return result;
}

pub const Pin = struct {
    scope: Scope,
    index: u64,
    term: u64,
    digest: [32]u8,

    pub fn current(self: Pin, host: anytype) bool {
        return self.matches(History.capture(host, self.scope.group) orelse return false);
    }

    fn matches(self: Pin, history: History) bool {
        if (!history.unchanged(self.scope) or self.index == 0 or
            self.index > @min(history.status.applied_index, history.stable)) return false;
        const entry = history.entries[@intCast(self.index - 1)];
        return self.term == entry.term and entry.data.len <= max_intent_bytes and
            std.mem.eql(u8, &self.digest, &digest(entry.data));
    }

    /// Only the exact applied entry can establish reader support. A valid
    /// publication may also carry the marker, but only an intent establishes
    /// a floor. Return false to search past a non-intent, and fail closed
    /// on a changed projection, incompatible decoder or invalid envelope.
    pub fn verify(
        self: Pin,
        a: std.mem.Allocator,
        durable: u16,
        bytes: []const u8,
        target: ?statement_entry.Target,
    ) !bool {
        if (durable < protocol.batch_context_inherited_rows_protocol_version or
            bytes.len > max_intent_bytes or !std.mem.eql(u8, &self.digest, &digest(bytes))) return error.LeaderUnavailable;
        if (statement_entry.looksLikeEntry(bytes)) {
            const mounted = target orelse return error.LeaderUnavailable;
            if (durable < protocol.statement_version or mounted.fence.route.group_id != self.scope.group) return error.LeaderUnavailable;
            var decoded = try statement_entry.decode(a, mounted, bytes);
            defer decoded.deinit(a);
            const rows = decoded.rows orelse return false;
            return hasIntent(a, rows.req);
        }
        if (target != null or !batch.looksLikeEnvelope(bytes)) return error.LeaderUnavailable;
        var decoded = try batch.decodeForApply(a, bytes);
        defer decoded.deinit(a);
        if (decoded != .batch or decoded.batch.protocol_barrier_version != null) return false;
        return hasIntent(a, decoded.batch.batch.req);
    }

    fn hasIntent(a: std.mem.Allocator, req: sources.storage_db_types.BatchRequest) !bool {
        const command = req.context_dependency orelse return false;
        try sources.storage_db_types.validateContextDependencyCommand(req);
        if (!command.carries_statement_audience) return false;
        for (command.puts) |put| {
            const key = try a.alloc(u8, put.key.len / 2);
            defer a.free(key);
            _ = try std.fmt.hexToBytes(key, put.key);
            if (!std.mem.startsWith(u8, key, &dependencies.familyPrefix(dependencies.intent_family)) or
                dependencies.intentDocKey(key) == null) continue;
            const value = try a.alloc(u8, put.value.len / 2);
            defer a.free(value);
            _ = try std.fmt.hexToBytes(value, put.value);
            if ((try dependencies.intentEvidence(a, key, value)).statement_audience) return true;
        }
        return false;
    }
};

/// An existing timeline can carry a backup control while a voter is
/// unavailable. This is never authority to install a decoder or a route.
/// The initial installation requires a unanimous decoder preflight under
/// the Raft append lock. Bind its exact committed bytes to the independently
/// recovered projection and require the original roster through this append.
pub const BackupControl = struct {
    install: Pin,
    installer: u64,
    barrier_digest: [32]u8,
    barrier_len: usize,

    pub fn verify(
        a: std.mem.Allocator,
        scope: Scope,
        affirmative_peers: usize,
        durable: u16,
        bytes: []const u8,
        projected: *const statement_route.Record,
        table: []const u8,
        requested: *const @import("antfly_local_sources").metadata_catalog_route_contract.CatalogRouteFence,
    ) !BackupControl {
        if (scope.voters < 3 or affirmative_peers < scope.voters / 2 or affirmative_peers >= scope.voters or
            !protocol.isMountedStatementFloor(durable) or bytes.len > max_intent_bytes or !protocol.isStatementInstall(bytes) or
            projected.installed.term > scope.leader_term or !std.mem.eql(u8, projected.table, table))
            return error.ReadUnavailable;
        // Catalog changes (for example, indexing) may advance the revision.
        // Neither the logical timeline nor any physical owner may change.
        var offered = requested.nativeJsonProjection();
        if (offered.catalog_revision < projected.fence.catalog_revision) return error.TopologyChanged;
        offered.catalog_revision = projected.fence.catalog_revision;
        if (!std.meta.eql(offered, projected.fence.nativeJsonProjection())) return error.TopologyChanged;
        const installed = try statement_route.decodeInstall(a, scope.group, projected.installed, bytes);
        defer installed.deinit();
        if (installed.replacement != null or installed.intent.usesQuePaxa()) return error.ReadUnavailable;
        const expected = try installed.record.encode(a, scope.group);
        defer a.free(expected);
        const actual = try projected.encode(a, scope.group);
        defer a.free(actual);
        if (!std.mem.eql(u8, expected, actual)) return error.TopologyChanged;
        const installer = for (installed.intent.ranges) |range| {
            if (range.group == scope.group) break range.placement.node;
        } else return error.TopologyChanged;
        const barrier = try batch.encodeProtocolBarrier(a, table, durable);
        defer a.free(barrier);
        return .{
            .install = .{ .scope = scope, .term = projected.installed.term, .index = projected.installed.index, .digest = digest(bytes) },
            .installer = installer,
            .barrier_digest = digest(barrier),
            .barrier_len = barrier.len,
        };
    }

    pub fn current(self: BackupControl, host: anytype) bool {
        return self.matches(History.capture(host, self.install.scope.group) orelse return false);
    }

    fn matches(self: BackupControl, history: History) bool {
        if (!self.install.matches(history) or
            std.mem.indexOfScalar(u64, history.status.conf_state.voters, self.installer) == null) return false;
        // A compacted prefix, successor, uncommitted route change or an
        // activation marker without its corresponding install is insufficient.
        var barrier = false;
        for (history.entries) |entry| {
            if (entry.index != self.install.index and protocol.changesStatementRoute(entry.data)) return false;
            if (!barrier and entry.index < self.install.index and entry.data.len == self.barrier_len and
                std.meta.eql(digest(entry.data), self.barrier_digest)) barrier = true;
        }
        return barrier;
    }
};

const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "raft model protocol preflight checks the artifact reader independently of the batch floor for backup controls" {
        const t = std.testing;
        const a = t.allocator;
        const floor = protocol.statement_version;
        const intent = @import("../metadata/storage/statement_activation.zig").Intent{
            .metadata_group = 1,
            .incarnation = @splat('a'),
            .table = 7,
            .generation = 2,
            .definition = @splat(5),
            .baseline = 9,
            .ranges = &.{.{
                .group = 91,
                .shard = 21,
                .range = 21,
                .bounds = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest("", ""),
                .primary_root = 9,
                .placement = .{ .node = 1, .store = 1, .replica = 1, .version = 1, .root = 1 },
            }},
        };
        const projected: statement_route.Record = .{
            .bounds = intent.ranges[0].bounds,
            .installed = .{ .term = 1, .index = 2 },
            .logical_digest = intent.logicalDigest(),
            .table = "docs",
            .fence = .{ .metadata_group_id = 1, .metadata_incarnation = intent.incarnation, .catalog_revision = 8, .table_id = 7, .topology_epoch = 5, .requires_statement_timeline = true, .statement_timeline = try intent.timeline(), .route = .{ .group_id = 91, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } } },
            .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
        };
        var fence = projected.fence;
        fence.catalog_revision += 1;
        const barrier = try batch.encodeProtocolBarrier(a, "docs", floor);
        defer a.free(barrier);
        const approval = try intent.digest(a);
        const prepared = try statement_route.PreparedInstall.init(a, 91, projected.installed, intent, approval, projected.target(), 0);
        defer prepared.deinit(a);
        const install = try statement_route.encodeInstall(a, intent, approval, projected.target(), 0);
        defer a.free(install);
        try t.expectEqualSlices(u8, install, try prepared.require(91, projected.installed, approval));
        try t.expectError(error.InvalidTableTransitionFence, prepared.require(92, projected.installed, approval));
        try t.expectError(error.InvalidTableTransitionFence, prepared.require(91, .{ .term = 2, .index = 2 }, approval));
        try t.expectError(error.InvalidTableTransitionFence, prepared.require(91, .{ .term = 1, .index = 3 }, approval));
        try t.expectError(error.InvalidTableTransitionFence, prepared.require(91, projected.installed, @splat(0)));
        try t.expectError(error.InvalidTimelineRecord, statement_route.PreparedInstall.init(a, 91, projected.installed, intent, approval, projected.target(), 2));
        // The elected survivor can prove the predecessor's exact install
        // after a restart, but cannot infer it from a snapshot or a floor.
        var entries = [_]raft.Entry{
            .{ .term = 1, .index = 1, .data = barrier },
            .{ .term = 1, .index = 2, .data = install },
            .{ .term = 2, .index = 3 },
        };
        var history = History{
            .status = .{
                .id = 2,
                .group_id = 91,
                .soft = .{ .leader_id = 2, .role = .leader },
                .hard = .{ .current_term = 2, .commit_index = 3 },
                .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) },
                .last_index = 3,
                .applied_index = 3,
            },
            .incarnation = 8,
            .pending_conf = 0,
            .stable = 3,
            .entries = &entries,
        };
        const scope = history.scope().?;
        const checked = try BackupControl.verify(a, scope, 1, floor, install, &projected, "docs", &fence);
        try t.expect(checked.matches(history));
        {
            // Use the real encoder for both sizes. JSON whitespace in the
            // descriptor adds one byte without changing the schema.
            try t.expectEqual(128 * 1024, max_intent_bytes);
            try t.expect(install.len + 2 <= max_intent_bytes);
            const schema = try a.alloc(u8, max_intent_bytes + 1 - install.len);
            defer a.free(schema);
            @memcpy(schema[0..2], "{}");
            @memset(schema[2..], ' ');
            var record = projected;
            record.descriptor.schema_json = schema[0 .. schema.len - 1];
            const exact = try statement_route.encodeInstall(a, intent, approval, record.target(), 0);
            defer a.free(exact);
            try t.expectEqual(max_intent_bytes, exact.len);
            const admitted = try BackupControl.verify(a, scope, 1, floor, exact, &record, "docs", &fence);
            var log = entries;
            var current = history;
            current.entries = &log;
            log[1].data = exact;
            try t.expect(admitted.matches(current));

            record.descriptor.schema_json = schema;
            const oversized = try statement_route.encodeInstall(a, intent, approval, record.target(), 0);
            defer a.free(oversized);
            try t.expectEqual(max_intent_bytes + 1, oversized.len);
            log[1].data = oversized;
            const before = digest(oversized);
            try t.expectError(error.ReadUnavailable, BackupControl.verify(t.failing_allocator, scope, 1, floor, oversized, &record, "docs", &fence));
            // Check the locked gate independently. Even an exact digest
            // cannot authorize an oversized entry or change the log.
            var over_limit = admitted;
            over_limit.install.digest = before;
            try t.expect(!over_limit.matches(current));
            try t.expectEqualDeep(before, digest(log[1].data));
            log[1].data = exact;
            try t.expect(admitted.matches(current));
        }
        try t.expectError(error.ReadUnavailable, BackupControl.verify(a, scope, 0, floor, install, &projected, "docs", &fence));
        try t.expectError(error.ReadUnavailable, BackupControl.verify(a, scope, 1, protocol.raft_portable_native_snapshot_protocol_version, install, &projected, "docs", &fence));
        try t.expectError(error.ReadUnavailable, BackupControl.verify(a, scope, 1, floor, barrier, &projected, "docs", &fence));
        try t.expectError(error.ReadUnavailable, BackupControl.verify(a, scope, 1, floor, install, &projected, "other", &fence));
        var stale = projected;
        stale.bounds[0] ^= 1;
        try t.expectError(error.TopologyChanged, BackupControl.verify(a, scope, 1, floor, install, &stale, "docs", &fence));
        fence.topology_epoch += 1;
        try t.expectError(error.TopologyChanged, BackupControl.verify(a, scope, 1, floor, install, &projected, "docs", &fence));
        entries[0].data = "";
        try t.expect(!checked.matches(history));
        entries[0].data = barrier;
        entries[1].term = 2;
        try t.expect(!checked.matches(history));
        entries[1].term = 1;
        entries[2].data = install;
        try t.expect(!checked.matches(history));
        entries[2].data = "";
        entries[2].entry_type = .conf_change_v2;
        try t.expect(!checked.matches(history));
        entries[2].entry_type = .normal;
        history.status.conf_state.voters = @constCast(&[_]u64{ 1, 2, 4 });
        try t.expect(!checked.matches(history));
        history.status.conf_state.voters = @constCast(&[_]u64{ 1, 2, 3 });
        history.status.hard.current_term += 1;
        try t.expect(!checked.matches(history));
    }

    fn firstCandidate(history: History, scope: Scope) ?Pin {
        var search: History.Search = .{};
        return history.nextCandidate(scope, &search);
    }

    test "raft model protocol preflight checks the artifact reader independently of the batch floor after cold voter loss" {
        const t = std.testing;
        const a = t.allocator;
        const floor = protocol.batch_context_inherited_rows_protocol_version;
        const effect = protocol.statement_audience_protocol;
        const key = try dependencies.intentKeyAlloc(a, "doc", "summary");
        defer a.free(key);
        const encoded = try std.fmt.allocPrint(a, "{x}", .{key});
        defer a.free(encoded);
        const value = std.fmt.bytesToHex("{\"statement_coverage\":true}", .lower);
        const req: sources.storage_db_types.BatchRequest = .{
            .sync_level = .write,
            .context_dependency = .{
                .puts = &.{.{ .key = encoded, .value = &value }},
                .carries_statement_audience = true,
            },
        };
        const intent = try batch.encode(a, "docs", req);
        defer a.free(intent);
        var entries = [_]raft.Entry{
            .{ .term = 1, .index = 1 },
            .{ .term = 1, .index = 2, .data = intent },
            .{ .term = 2, .index = 3 },
            .{ .term = 2, .index = 4 },
        };
        var history = History{
            .status = .{
                .id = 2,
                .group_id = 7,
                .soft = .{ .leader_id = 2, .role = .leader },
                .hard = .{ .current_term = 2, .commit_index = 3 },
                .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) },
                .last_index = 4,
                .applied_index = 3,
            },
            .incarnation = 8,
            .pending_conf = 2,
            .stable = 3,
            .entries = &entries,
        };
        const scope = history.scope().?;
        const pin = firstCandidate(history, scope).?;
        try t.expect(scope.eligible(floor, effect, 1));
        try t.expect(!scope.eligible(floor, effect, 0));
        try t.expect(!scope.eligible(floor + 1, effect, 1));
        try t.expect(!scope.eligible(floor, effect + 1, 1));
        try t.expect(pin.matches(history));
        try t.expect(try pin.verify(a, floor, intent, null));
        try t.expectError(error.LeaderUnavailable, pin.verify(a, floor - 1, intent, null));
        try t.expectError(error.LeaderUnavailable, pin.verify(a, floor, intent[1..], null));

        // Even a valid command and literal field must identify a real intent.
        const other = try batch.encode(a, "docs", .{ .context_dependency = .{
            .puts = &.{.{ .key = "01", .value = "02" }},
            .carries_statement_audience = true,
        } });
        defer a.free(other);
        entries[1].data = other;
        try t.expect(!pin.matches(history));
        try t.expect(!try firstCandidate(history, scope).?.verify(a, floor, other, null));
        entries[1].data = intent;

        // Completing the first publication records a covered source. The
        // audience update also sets the statement flag, reads and removes
        // the intent, but does not itself establish an admission floor.
        const prefix = try dependencies.publicationAudiencePrefixAlloc(a, "summary");
        defer a.free(prefix);
        const covered = try dependencies.coveredPublicationIdentityAlloc(a, "srv:99");
        defer a.free(covered);
        const publication = try std.mem.concat(a, u8, &.{ prefix, covered });
        defer a.free(publication);
        try t.expect(try dependencies.statementPublicationEffect(a, publication, ""));
        const audience = try std.fmt.allocPrint(a, "{x}", .{publication});
        defer a.free(audience);
        const finalize = try batch.encode(a, "docs", .{ .context_dependency = .{
            .puts = &.{.{ .key = audience, .value = "" }},
            .reads = &.{.{ .key = encoded, .digest = "" }},
            .deletes = &.{encoded},
            .carries_statement_audience = true,
        } });
        defer a.free(finalize);
        entries[2].data = finalize;
        var search: History.Search = .{};
        const latest = history.nextCandidate(scope, &search).?;
        try t.expect(!try latest.verify(a, floor, finalize, null));
        const admitted = history.nextCandidate(scope, &search).?;
        try t.expectEqualDeep(pin, admitted);
        try t.expect(try admitted.verify(a, floor, intent, null));
        try t.expect(history.nextCandidate(scope, &search) == null);
        search = .{ .remaining = finalize.len + intent.len - 1 };
        try t.expectEqualDeep(latest, history.nextCandidate(scope, &search).?);
        try t.expect(history.nextCandidate(scope, &search) == null);
        entries[2].data = "";

        // Hosted groups use a stamped statement_rows string. Neither the
        // escaped marker nor the outer batch field proves a reader floor.
        const realm: [32]u8 = @splat('a');
        const timeline = try sources.common_topology_records.TableRecord.StatementTimeline.derive(realm, 1, 3);
        var fence: sources.metadata_catalog_route_contract.CatalogRouteFence = .{
            .metadata_group_id = 1,
            .metadata_incarnation = realm,
            .catalog_revision = 10,
            .table_id = 1,
            .topology_epoch = 7,
            .statement_timeline = timeline,
            .route = .{ .group_id = scope.group, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
        };
        const target: statement_entry.Target = .{
            .table = "docs",
            .fence = &fence,
            .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
        };
        const stamped = try statement_entry.encode(a, target, .{ .rows = .{
            .lineage = timeline.lineage,
            .physical = 123,
            .dependency = @fromBackingInt(1 << 98),
        } }, req);
        defer a.free(stamped);
        entries[1].data = stamped;
        const stamped_pin = firstCandidate(history, scope).?;
        const version = protocol.statement_version;
        try t.expect(try stamped_pin.verify(a, version, stamped, target));
        try t.expectError(error.LeaderUnavailable, stamped_pin.verify(a, floor, stamped, target));
        try t.expectError(error.LeaderUnavailable, stamped_pin.verify(a, version, stamped, null));
        try t.expectError(error.LeaderUnavailable, stamped_pin.verify(a, version, intent, target));
        fence.route.group_id += 1;
        try t.expectError(error.LeaderUnavailable, stamped_pin.verify(a, version, stamped, target));
        entries[1].data = intent;
        try t.expect(!stamped_pin.matches(history));

        inline for (.{ "learners", "learners_next", "voters_outgoing" }) |field| {
            var changed = history;
            @field(changed.status.conf_state, field) = @constCast(&[_]u64{4});
            try t.expect(firstCandidate(changed, scope) == null);
        }
        var replaced = history;
        replaced.status.conf_state.voters = @constCast(&[_]u64{ 4, 2, 3 });
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.incarnation += 1;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.status.hard.current_term += 1;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.pending_conf = 4;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.entries = entries[1..];
        try t.expect(!pin.matches(replaced));
        entries[0].index = 2;
        try t.expect(firstCandidate(history, scope) == null);
        entries[0].index = 1;
        entries[0].entry_type = .conf_change;
        try t.expect(!pin.matches(history));
        entries[0].entry_type = .normal;
        entries[3].entry_type = .conf_change_v2;
        try t.expect(!pin.matches(history));
        entries[3].entry_type = .normal;
        history.stable = 1;
        try t.expect(firstCandidate(history, scope) == null);
        history.stable = 3;
        history.pending_conf = 1;
        history.status.applied_index = 1;
        try t.expect(firstCandidate(history, scope) == null);
        history.status.applied_index = 3;
        history.status.hard.commit_index = 1;
        try t.expect(firstCandidate(history, scope) == null);
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
