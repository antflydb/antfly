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

//! Resumable, isolated relation ownership reconciliation. Preparation runs in
//! a pinned source transaction; apply runs in the metadata owner's existing
//! transaction and must abort on error. No reader/writer activation happens
//! here: ready candidates still require capability-gated root publication.
const std = @import("std");
const names = @import("relation_names.zig");
const A = std.mem.Allocator;
const job_prefix = "\x00\x00__metadata__:sql_relation_reconciliation:v1:";
const candidate_prefix = "\x00\x00__metadata_derived__:sql_relation_candidate:v1:";
const retirement_prefix = "\x00\x00__metadata__:sql_relation_retirement:v1:";
const root_prefix = "\x00\x00__metadata__:sql_relation_root:v1:";
const source_prefix = "\x00\x00__metadata__:sql_relation_source:v1:";
const live_prefix = "\x00\x00__metadata__:sql_relation_live:v1:";
pub const max_cursor_bytes = 512;
pub const max_tables_per_page = 64;
pub const max_page_bytes = 4 * 1024 * 1024;

/// Coverage is part of the durable seal, not an inferred property of an empty
/// candidate range. Extended records remain gated by native decoder adoption.
pub const Coverage = enum(u8) { relations = 1, constraint_names = 2 };
fn decodeCoverage(bytes: []const u8, length: usize, comptime legacy: []const u8, comptime extended: []const u8) !Coverage {
    if (bytes.len != length) return error.InvalidCatalogRecord;
    if (std.mem.eql(u8, bytes[0..legacy.len], legacy)) return .relations;
    if (std.mem.eql(u8, bytes[0..extended.len], extended)) return .constraint_names;
    return error.InvalidCatalogRecord;
}

pub const Epoch = struct {
    incarnation: [16]u8,
    revision: u64,
    pub fn eql(self: Epoch, other: Epoch) bool {
        return self.revision == other.revision and std.mem.eql(u8, &self.incarnation, &other.incarnation);
    }
};
pub const Phase = enum(u8) { building = 1, verifying_source = 2, verifying_candidate = 3, ready = 4 };
/// Permanent for this exact source epoch, not a resource/transport failure.
/// Retain the phase/cursor/totals so recovery can verify partial candidates.
pub const FailureReason = enum(u8) {
    none = 0,
    name_conflict = 1,
    source_limit = 2,
    pub fn fromError(err: anyerror) ?FailureReason {
        return switch (err) {
            error.CatalogAlreadyExists => .name_conflict,
            error.CatalogCommandTooLarge => .source_limit,
            else => null,
        };
    }
};
/// Generation IDs are big-endian monotonic counters, allocated by CAS from
/// the retained current job. They are never recycled, including after GC.
pub const Generation = struct {
    group_id: u64,
    job_id: [16]u8,
    const magic = "AFRG01";
    pub const encoded_len = magic.len + 8 + 16;
    pub fn of(state: *const State) Generation {
        return .{ .group_id = state.group_id, .job_id = state.job_id };
    }
    pub fn eql(self: Generation, other: Generation) bool {
        return self.group_id == other.group_id and std.mem.eql(u8, &self.job_id, &other.job_id);
    }
    fn validate(self: Generation) !void {
        if (self.group_id == 0 or std.mem.allEqual(u8, &self.job_id, 0)) return error.InvalidCatalogRecord;
    }
    pub fn encode(self: Generation) ![encoded_len]u8 {
        try self.validate();
        var bytes: [encoded_len]u8 = undefined;
        @memcpy(bytes[0..magic.len], magic);
        std.mem.writeInt(u64, bytes[magic.len..][0..8], self.group_id, .big);
        @memcpy(bytes[magic.len + 8 ..], &self.job_id);
        return bytes;
    }
    pub fn decode(bytes: []const u8) !Generation {
        if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..magic.len], magic)) return error.InvalidCatalogRecord;
        const result: Generation = .{ .group_id = std.mem.readInt(u64, bytes[magic.len..][0..8], .big), .job_id = bytes[magic.len + 8 ..][0..16].* };
        try result.validate();
        return result;
    }
};
pub fn nextJobId(prior: ?*const State) ![16]u8 {
    const last: u128 = if (prior) |state| blk: {
        try state.validate();
        break :blk std.mem.readInt(u128, &state.job_id, .big);
    } else 0;
    const next = std.math.add(u128, last, 1) catch return error.CatalogGenerationExhausted;
    var bytes: [16]u8 = undefined;
    std.mem.writeInt(u128, &bytes, next, .big);
    return bytes;
}
pub const Retirement = struct {
    generation: Generation,
    coverage: Coverage = .relations,
    cursor_len: u16 = 0,
    cursor_bytes: [max_cursor_bytes]u8 = @splat(0),
    const magic = "AFRT01";
    const occupancy_magic = "AFRT02";
    pub const encoded_len = magic.len + 8 + 16 + 2 + max_cursor_bytes;
    pub fn init(generation: Generation) Retirement {
        return .{ .generation = generation };
    }
    pub fn cursor(self: *const Retirement) []const u8 {
        return self.cursor_bytes[0..self.cursor_len];
    }
    pub fn encode(self: *const Retirement) ![encoded_len]u8 {
        try self.generation.validate();
        if (self.cursor_len > max_cursor_bytes or !std.mem.allEqual(u8, self.cursor_bytes[self.cursor_len..], 0)) return error.InvalidCatalogRecord;
        if (self.cursor_len != 0) _ = try decodeCandidateGenerationKeyWithCoverage(self.cursor(), self.generation, self.coverage);
        var bytes: [encoded_len]u8 = undefined;
        @memcpy(bytes[0..magic.len], if (self.coverage == .relations) magic else occupancy_magic);
        std.mem.writeInt(u64, bytes[magic.len..][0..8], self.generation.group_id, .big);
        @memcpy(bytes[magic.len + 8 ..][0..16], &self.generation.job_id);
        std.mem.writeInt(u16, bytes[magic.len + 24 ..][0..2], self.cursor_len, .big);
        @memcpy(bytes[magic.len + 26 ..], &self.cursor_bytes);
        return bytes;
    }
    pub fn decode(bytes: []const u8) !Retirement {
        const coverage = try decodeCoverage(bytes, encoded_len, magic, occupancy_magic);
        const result: Retirement = .{
            .coverage = coverage,
            .generation = .{ .group_id = std.mem.readInt(u64, bytes[magic.len..][0..8], .big), .job_id = bytes[magic.len + 8 ..][0..16].* },
            .cursor_len = std.mem.readInt(u16, bytes[magic.len + 24 ..][0..2], .big),
            .cursor_bytes = bytes[magic.len + 26 ..][0..max_cursor_bytes].*,
        };
        _ = try result.encode();
        return result;
    }
};
pub const Totals = struct {
    rows: u64 = 0,
    claims: u64 = 0,
    source_hash: [32]u8 = @splat(0),
    // Addition modulo 2^256 of domain-separated claim hashes is independent
    // of source-table order versus candidate-name order. Counts and the
    // ordered source hash are verified separately; XOR would cancel pairs.
    claim_hash: [32]u8 = @splat(0),
};
pub const State = struct {
    group_id: u64,
    job_id: [16]u8,
    epoch: Epoch,
    coverage: Coverage = .relations,
    phase: Phase = .building,
    failure: FailureReason = .none,
    cursor_len: u16 = 0,
    cursor_bytes: [max_cursor_bytes]u8 = @splat(0),
    expected: Totals = .{},
    pass: Totals = .{},

    pub fn init(group: u64, id: [16]u8, epoch: Epoch) !State {
        return initWithCoverage(group, id, epoch, .relations);
    }
    pub fn initWithCoverage(group: u64, id: [16]u8, epoch: Epoch, coverage: Coverage) !State {
        const state: State = .{ .group_id = group, .job_id = id, .epoch = epoch, .coverage = coverage };
        try state.validate();
        return state;
    }
    pub fn cursor(self: *const State) []const u8 {
        return self.cursor_bytes[0..self.cursor_len];
    }
    fn setCursor(self: *State, bytes: []const u8) !void {
        if (bytes.len > max_cursor_bytes) return error.CatalogCommandTooLarge;
        self.cursor_len = @intCast(bytes.len);
        @memset(&self.cursor_bytes, 0);
        @memcpy(self.cursor_bytes[0..bytes.len], bytes);
    }
    fn validate(self: *const State) !void {
        if (self.phase == .ready and self.failure != .none) return error.InvalidCatalogRecord;
        if (self.group_id == 0 or std.mem.allEqual(u8, &self.job_id, 0) or
            std.mem.allEqual(u8, &self.epoch.incarnation, 0) or self.cursor_len > max_cursor_bytes or
            !std.mem.allEqual(u8, self.cursor_bytes[self.cursor_len..], 0)) return error.InvalidCatalogRecord;
        if (self.phase == .building and !totalsEqual(self.expected, .{})) return error.InvalidCatalogRecord;
        if (self.expected.claims < self.expected.rows or
            (self.phase != .verifying_candidate and self.pass.claims < self.pass.rows)) return error.InvalidCatalogRecord;
        if (self.phase == .verifying_candidate and
            (self.pass.rows != 0 or !std.mem.allEqual(u8, &self.pass.source_hash, 0))) return error.InvalidCatalogRecord;
        if (self.phase != .building and self.pass.claims > self.expected.claims) return error.InvalidCatalogRecord;
        if (self.phase == .ready and (self.cursor_len != 0 or !totalsEqual(self.pass, .{}))) return error.InvalidCatalogRecord;
    }
    const magic = "AFRC04";
    const occupancy_magic = "AFRC05";
    pub const encoded_len = magic.len + 8 + 16 + 16 + 8 + 2 + 2 + max_cursor_bytes + 2 * (8 + 8 + 32 + 32);
    pub fn encode(self: *const State) ![encoded_len]u8 {
        try self.validate();
        var out: [encoded_len]u8 = undefined;
        @memcpy(out[0..magic.len], if (self.coverage == .relations) magic else occupancy_magic);
        var offset: usize = magic.len;
        inline for (.{ self.group_id, self.job_id, self.epoch.incarnation, self.epoch.revision, @as(u8, @backingInt(self.phase)), @as(u8, @backingInt(self.failure)), self.cursor_len, self.cursor_bytes, self.expected.rows, self.expected.claims, self.expected.source_hash, self.expected.claim_hash, self.pass.rows, self.pass.claims, self.pass.source_hash, self.pass.claim_hash }) |value| {
            const T = @TypeOf(value);
            const size = @sizeOf(T);
            switch (@typeInfo(T)) {
                .int => std.mem.writeInt(T, out[offset..][0..size], value, .big),
                .array => @memcpy(out[offset..][0..size], &value),
                else => unreachable,
            }
            offset += size;
        }
        return out;
    }
    pub fn decode(bytes: []const u8) !State {
        const coverage = try decodeCoverage(bytes, encoded_len, magic, occupancy_magic);
        var out: State = undefined;
        out.coverage = coverage;
        var phase: u8 = undefined;
        var failure: u8 = undefined;
        var offset: usize = magic.len;
        inline for (.{ &out.group_id, &out.job_id, &out.epoch.incarnation, &out.epoch.revision, &phase, &failure, &out.cursor_len, &out.cursor_bytes, &out.expected.rows, &out.expected.claims, &out.expected.source_hash, &out.expected.claim_hash, &out.pass.rows, &out.pass.claims, &out.pass.source_hash, &out.pass.claim_hash }) |ptr| {
            const T = @typeInfo(@TypeOf(ptr)).pointer.child;
            const size = @sizeOf(T);
            ptr.* = switch (@typeInfo(T)) {
                .int => std.mem.readInt(T, bytes[offset..][0..size], .big),
                .array => bytes[offset..][0..size].*,
                else => unreachable,
            };
            offset += size;
        }
        out.phase = std.enums.fromInt(Phase, phase) orelse return error.InvalidCatalogRecord;
        out.failure = std.enums.fromInt(FailureReason, failure) orelse return error.InvalidCatalogRecord;
        try out.validate();
        return out;
    }
};

pub fn jobKey(buf: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCatalogRecord;
    if (buf.len < job_prefix.len + 8) return error.NoSpaceLeft;
    @memcpy(buf[0..job_prefix.len], job_prefix);
    std.mem.writeInt(u64, buf[job_prefix.len..][0..8], group, .big);
    return buf[0 .. job_prefix.len + 8];
}
pub fn candidatePrefix(buf: []u8, state: *const State) ![]const u8 {
    try state.validate();
    return candidateGenerationPrefix(buf, Generation.of(state));
}
pub fn candidateGenerationPrefix(buf: []u8, generation: Generation) ![]const u8 {
    try generation.validate();
    if (buf.len < candidate_prefix.len + 24) return error.NoSpaceLeft;
    @memcpy(buf[0..candidate_prefix.len], candidate_prefix);
    std.mem.writeInt(u64, buf[candidate_prefix.len..][0..8], generation.group_id, .big);
    @memcpy(buf[candidate_prefix.len + 8 ..][0..16], &generation.job_id);
    return buf[0 .. candidate_prefix.len + 24];
}
pub fn candidateKey(buf: []u8, state: *const State, key: names.Key) ![]const u8 {
    try state.validate();
    return candidateGenerationKey(buf, Generation.of(state), key);
}
pub fn candidateGenerationKey(buf: []u8, generation: Generation, key: names.Key) ![]const u8 {
    try key.validate();
    const prefix = try candidateGenerationPrefix(buf, generation);
    const name_end = prefix.len + 10 + key.name.len;
    const end = name_end + @as(usize, if (key.membership_table_id == 0) 0 else 8);
    if (buf.len < end) return error.NoSpaceLeft;
    std.mem.writeInt(u64, buf[prefix.len..][0..8], key.namespace_id, .big);
    std.mem.writeInt(u16, buf[prefix.len + 8 ..][0..2], @intCast(key.name.len), .big);
    @memcpy(buf[prefix.len + 10 .. name_end], key.name);
    if (key.membership_table_id != 0) std.mem.writeInt(u64, buf[name_end..][0..8], key.membership_table_id, .big);
    return buf[0..end];
}
fn decodeCandidateKey(bytes: []const u8, state: *const State) !names.Key {
    return decodeCandidateGenerationKeyWithCoverage(bytes, Generation.of(state), state.coverage);
}
fn decodeCandidateGenerationKey(bytes: []const u8, generation: Generation) !names.Key {
    return decodeCandidateGenerationKeyWithCoverage(bytes, generation, .relations);
}
fn decodeCandidateGenerationKeyWithCoverage(bytes: []const u8, generation: Generation, coverage: Coverage) !names.Key {
    const key = try decodeTypedCandidateGenerationKey(bytes, generation);
    // Existing v1 seals certify relations only. Extended key support must not
    // silently turn an old root or restore proof into occupancy authority.
    if (key.membership_table_id != 0 and coverage != .constraint_names) return error.InvalidCatalogRecord;
    return key;
}
fn decodeTypedCandidateGenerationKey(bytes: []const u8, generation: Generation) !names.Key {
    var buf: [max_cursor_bytes]u8 = undefined;
    const prefix = try candidateGenerationPrefix(&buf, generation);
    if (!std.mem.startsWith(u8, bytes, prefix) or bytes.len < prefix.len + 10) return error.InvalidCatalogRecord;
    const tail = bytes[prefix.len..];
    const name_end = 10 + @as(usize, std.mem.readInt(u16, tail[8..10], .big));
    if (tail.len != name_end and tail.len != name_end + 8) return error.InvalidCatalogRecord;
    const table_id = if (tail.len == name_end) 0 else std.mem.readInt(u64, tail[name_end..][0..8], .big);
    if (tail.len != name_end and table_id == 0) return error.InvalidCatalogRecord;
    const key: names.Key = .{ .namespace_id = std.mem.readInt(u64, tail[0..8], .big), .name = tail[10..name_end], .membership_table_id = table_id };
    try key.validate();
    return key;
}
pub fn logicalCandidateKey(bytes: []const u8, generation: Generation) !names.Key {
    return decodeCandidateGenerationKey(bytes, generation);
}
/// The caller pins this verified live manifest in the same transaction as
/// the entry. A bare generation ID cannot authorize constraint occupancy.
pub fn logicalLiveCandidateKey(bytes: []const u8, root: LiveRoot) !names.Key {
    return decodeCandidateGenerationKeyWithCoverage(bytes, root.generation, root.coverage);
}
pub fn logicalJobCandidateKey(bytes: []const u8, state: State) !names.Key {
    return decodeCandidateKey(bytes, &state);
}

pub fn rootKey(buf: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCatalogRecord;
    if (buf.len < root_prefix.len + 8) return error.NoSpaceLeft;
    @memcpy(buf[0..root_prefix.len], root_prefix);
    std.mem.writeInt(u64, buf[root_prefix.len..][0..8], group, .big);
    return buf[0 .. root_prefix.len + 8];
}
pub fn retirementKey(buf: []u8, generation: Generation) ![]const u8 {
    try generation.validate();
    if (buf.len < retirement_prefix.len + 24) return error.NoSpaceLeft;
    @memcpy(buf[0..retirement_prefix.len], retirement_prefix);
    std.mem.writeInt(u64, buf[retirement_prefix.len..][0..8], generation.group_id, .big);
    @memcpy(buf[retirement_prefix.len + 8 ..][0..16], &generation.job_id);
    return buf[0 .. retirement_prefix.len + 24];
}

pub fn liveKey(buf: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCatalogRecord;
    if (buf.len < live_prefix.len + 8) return error.NoSpaceLeft;
    @memcpy(buf[0..live_prefix.len], live_prefix);
    std.mem.writeInt(u64, buf[live_prefix.len..][0..8], group, .big);
    return buf[0 .. live_prefix.len + 8];
}

/// Mutable integrity cut of the published generation, separate from its
/// immutable reconciliation seal. Native publication must independently prove
/// readiness and fence decoder/writer capabilities before installing this cut.
pub const LiveRoot = struct {
    generation: Generation,
    coverage: Coverage = .relations,
    epoch: Epoch,
    sequence: u64 = 1,
    claims: u64,
    claim_hash: [32]u8,
    const magic = "AFRL01";
    const occupancy_magic = "AFRL02";
    pub const encoded_len = magic.len + Generation.encoded_len + 16 + 8 + 8 + 8 + 32;

    pub fn initial(ready: State) !LiveRoot {
        try ready.validate();
        if (ready.phase != .ready or ready.failure != .none) return error.InvalidCatalogRecord;
        const root: LiveRoot = .{ .generation = Generation.of(&ready), .epoch = ready.epoch, .claims = ready.expected.claims, .claim_hash = ready.expected.claim_hash, .coverage = ready.coverage };
        try root.validate();
        return root;
    }
    fn validate(self: LiveRoot) !void {
        try self.generation.validate();
        if (self.sequence == 0 or self.epoch.revision == 0 or std.mem.allEqual(u8, &self.epoch.incarnation, 0) or
            (self.claims == 0 and !std.mem.allEqual(u8, &self.claim_hash, 0))) return error.InvalidCatalogRecord;
    }
    pub fn encode(self: LiveRoot) ![encoded_len]u8 {
        try self.validate();
        var out: [encoded_len]u8 = undefined;
        @memcpy(out[0..magic.len], if (self.coverage == .relations) magic else occupancy_magic);
        var offset: usize = magic.len;
        inline for (.{ try self.generation.encode(), self.epoch.incarnation, self.epoch.revision, self.sequence, self.claims, self.claim_hash }) |value| {
            const size = @sizeOf(@TypeOf(value));
            switch (@typeInfo(@TypeOf(value))) {
                .int => std.mem.writeInt(@TypeOf(value), out[offset..][0..size], value, .big),
                .array => @memcpy(out[offset..][0..size], &value),
                else => unreachable,
            }
            offset += size;
        }
        return out;
    }
    pub fn decode(bytes: []const u8) !LiveRoot {
        const coverage = try decodeCoverage(bytes, encoded_len, magic, occupancy_magic);
        var offset: usize = magic.len;
        const generation = try Generation.decode(bytes[offset..][0..Generation.encoded_len]);
        offset += Generation.encoded_len;
        var result: LiveRoot = .{ .generation = generation, .epoch = undefined, .sequence = undefined, .claims = undefined, .claim_hash = undefined, .coverage = coverage };
        inline for (.{ &result.epoch.incarnation, &result.epoch.revision, &result.sequence, &result.claims, &result.claim_hash }) |ptr| {
            const T = @typeInfo(@TypeOf(ptr)).pointer.child;
            const size = @sizeOf(T);
            ptr.* = switch (@typeInfo(T)) {
                .int => std.mem.readInt(T, bytes[offset..][0..size], .big),
                .array => bytes[offset..][0..size].*,
                else => unreachable,
            };
            offset += size;
        }
        try result.validate();
        return result;
    }
    /// O(affected names), no schema decoding or catalog scan. Full before/after
    /// entries include both active and reserved owner slots in the digest.
    pub fn updated(self: LiveRoot, plan: *const names.Plan, epoch: Epoch) !LiveRoot {
        try self.validate();
        if (!std.mem.eql(u8, &self.epoch.incarnation, &epoch.incarnation) or epoch.revision < self.epoch.revision) return error.CatalogGenerationChanged;
        var result = self;
        var changed = false;
        var old = plan.before_by_name.iterator();
        while (old.next()) |entry| {
            if (entry.key_ptr.membership_table_id != 0 and self.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            const next = plan.after_by_name.get(entry.key_ptr.*);
            if (next) |value| if (value.eql(entry.value_ptr.*)) continue;
            changed = true;
            const claim = try names.Claim.fromEntry(entry.key_ptr.*, entry.value_ptr.*);
            result.claims = std.math.sub(u64, result.claims, try claimCount(claim)) catch return error.InvalidCatalogRecord;
            subtractClaimHash(&result.claim_hash, try claimHash(claim));
        }
        var next = plan.after_by_name.iterator();
        while (next.next()) |entry| {
            if (entry.key_ptr.membership_table_id != 0 and self.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            if (plan.before_by_name.get(entry.key_ptr.*)) |prior| if (prior.eql(entry.value_ptr.*)) continue;
            changed = true;
            const claim = try names.Claim.fromEntry(entry.key_ptr.*, entry.value_ptr.*);
            result.claims = std.math.add(u64, result.claims, try claimCount(claim)) catch return error.CatalogGenerationExhausted;
            addClaimHash(&result.claim_hash, try claimHash(claim));
        }
        if (changed and epoch.revision == self.epoch.revision) return error.InvalidCatalogRecord;
        if (changed or !epoch.eql(self.epoch)) {
            result.sequence = std.math.add(u64, self.sequence, 1) catch return error.CatalogGenerationExhausted;
            result.epoch = epoch;
        }
        try result.validate();
        return result;
    }
};

/// O(1) root swap, never a bulk copy of candidate names. Caller MUST first
/// authenticate the complete candidate/source proof and capability/lifecycle
/// barriers in this same write transaction, and abort on any error here.
pub fn publishVerifiedRoot(txn: anytype, ready: State, epoch: Epoch, prior: ?LiveRoot) !LiveRoot {
    const next = try LiveRoot.initial(ready);
    if (!ready.epoch.eql(epoch) or try readSourceRevision(txn, ready.group_id) != epoch.revision) return error.CatalogGenerationChanged;
    var buf: [128]u8 = undefined;
    const job = (try optionalGet(txn, try jobKey(&buf, ready.group_id))) orelse return error.CatalogGenerationChanged;
    if (!std.mem.eql(u8, job, &(try ready.encode()))) return error.CatalogGenerationChanged;
    const root = if (try optionalGet(txn, try rootKey(&buf, ready.group_id))) |bytes| try Generation.decode(bytes) else null;
    const live = if (try optionalGet(txn, try liveKey(&buf, ready.group_id))) |bytes| try LiveRoot.decode(bytes) else null;
    if (!std.meta.eql(live, prior) or !std.meta.eql(root, if (prior) |value| @as(?Generation, value.generation) else null)) return error.CatalogGenerationChanged;
    if (prior) |value| {
        if (value.coverage == .constraint_names and next.coverage != .constraint_names) return error.CatalogGenerationChanged;
        if (value.generation.group_id != ready.group_id) return error.InvalidCatalogRecord;
        if (!value.epoch.eql(epoch)) return error.CatalogGenerationChanged;
        if (value.generation.eql(next.generation)) {
            if (!std.meta.eql(value, next)) return error.CatalogGenerationChanged;
            return value; // An exact duplicate cannot reset live counters.
        }
        if (std.mem.order(u8, &value.generation.job_id, &ready.job_id) != .lt) return error.CatalogGenerationChanged;
        const retired = (try optionalGet(txn, try retirementKey(&buf, value.generation))) orelse return error.InvalidCatalogRecord;
        const intent = try Retirement.decode(retired);
        if (!intent.generation.eql(value.generation) or intent.cursor_len != 0) return error.InvalidCatalogRecord;
    }
    // Encode before the first mutation; all point/CAS checks precede writes.
    const generation = try next.generation.encode();
    const manifest = try next.encode();
    try txn.put(try rootKey(&buf, ready.group_id), &generation);
    try txn.put(try liveKey(&buf, ready.group_id), &manifest);
    return next;
}

/// Point reads and prepared-plan mutations over the published generation.
/// Transaction/root lifetime belongs to the caller; no independent commit,
/// heap allocation, or per-name root lookup occurs in this adapter.
pub fn LiveStore(comptime Txn: type) type {
    return struct {
        const Self = @This();
        txn: *Txn,
        root: LiveRoot,
        pub fn open(txn: *Txn, group: u64) !?@This() {
            var buf: [128]u8 = undefined;
            const generation = if (try optionalGet(txn, try rootKey(&buf, group))) |bytes| try Generation.decode(bytes) else null;
            const live = if (try optionalGet(txn, try liveKey(&buf, group))) |bytes| try LiveRoot.decode(bytes) else null;
            if (generation == null and live == null) return null;
            if (generation == null or live == null or live.?.generation.group_id != group or !generation.?.eql(live.?.generation)) return error.InvalidCatalogRecord;
            return .{ .txn = txn, .root = live.? };
        }
        pub fn getClaim(self: *@This(), key: names.Key) !?names.Owner {
            return if (try self.getEntry(key)) |entry| entry.active else null;
        }
        /// One exact name-prefix seek and, only for constraint-only lookup,
        /// at most one next past the exclusive relation. Shared memberships
        /// are not enumerated. A legacy root cannot establish name absence.
        pub fn nameOccupied(self: *@This(), namespace_id: u64, label: []const u8, include_relations: bool) !bool {
            if (self.root.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            var buf: [max_cursor_bytes]u8 = undefined;
            const prefix = try candidateGenerationKey(&buf, self.root.generation, .{ .namespace_id = namespace_id, .name = label });
            var cursor = try self.txn.openCursor();
            defer cursor.close();
            var found = try cursor.seekAtOrAfter(prefix);
            for (0..2) |_| {
                const row = found orelse return false;
                if (!std.mem.startsWith(u8, row.key, prefix)) return false;
                const key = try logicalLiveCandidateKey(row.key, self.root);
                const entry = try names.Entry.decode(row.value);
                try key.validateEntry(entry);
                if (entry.empty()) return error.InvalidCatalogRecord;
                if (include_relations or key.membership_table_id != 0) return true;
                found = try cursor.next();
            }
            return error.InvalidCatalogRecord;
        }
        pub fn getEntry(self: *@This(), key: names.Key) !?names.Entry {
            if (key.membership_table_id != 0 and self.root.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            var buf: [max_cursor_bytes]u8 = undefined;
            const bytes = (try optionalGet(self.txn, try candidateGenerationKey(&buf, self.root.generation, key))) orelse return null;
            const entry = try names.Entry.decode(bytes);
            try key.validateEntry(entry);
            return entry;
        }
        const Writer = struct {
            base: *Self,
            pub fn getEntry(self: *@This(), key: names.Key) !?names.Entry {
                return self.base.getEntry(key);
            }
            pub fn putEntry(self: *@This(), key: names.Key, entry: names.Entry) !void {
                if (key.membership_table_id != 0 and self.base.root.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
                try key.validateEntry(entry);
                var buf: [max_cursor_bytes]u8 = undefined;
                try self.base.txn.put(try candidateGenerationKey(&buf, self.base.root.generation, key), &(try entry.encode()));
            }
            pub fn deleteEntry(self: *@This(), key: names.Key) !void {
                if (key.membership_table_id != 0 and self.base.root.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
                var buf: [max_cursor_bytes]u8 = undefined;
                try self.base.txn.delete(try candidateGenerationKey(&buf, self.base.root.generation, key));
            }
        };
        /// Native raw metadata/source mutations may already be staged. The
        /// exact root/manifest CAS fences this plan; errors require txn abort.
        pub fn apply(self: *@This(), plan: *const names.Plan, epoch: Epoch) !void {
            const current = (try @This().open(self.txn, self.root.generation.group_id)) orelse return error.CatalogGenerationChanged;
            if (!std.meta.eql(current.root, self.root) or try readSourceRevision(self.txn, self.root.generation.group_id) != epoch.revision) return error.CatalogGenerationChanged;
            const next = try self.root.updated(plan, epoch);
            const encoded = try next.encode();
            var writer: Writer = .{ .base = self };
            try plan.apply(&writer);
            if (!std.meta.eql(next, self.root)) {
                var buf: [128]u8 = undefined;
                try self.txn.put(try liveKey(&buf, self.root.generation.group_id), &encoded);
            }
            self.root = next;
        }
    };
}

/// Streaming physical integrity verification of the mutable root, not proof
/// of source ownership. Native restore/replay must additionally authenticate
/// entries against their authoritative table/publication cuts.
pub fn LiveVerifier(comptime Reader: type) type {
    return struct {
        root: LiveRoot,
        claims: u64 = 0,
        claim_hash: [32]u8 = @splat(0),
        pub fn init(reader: *Reader, group: u64, epoch: Epoch) !@This() {
            const store = (try LiveStore(Reader).open(reader, group)) orelse return error.InvalidCatalogRecord;
            if (!store.root.epoch.eql(epoch) or try readSourceRevision(reader, group) != epoch.revision) return error.InvalidCatalogRecord;
            return .{ .root = store.root };
        }
        pub fn feed(self: *@This(), key: []const u8, bytes: []const u8) !void {
            var buf: [max_cursor_bytes]u8 = undefined;
            const prefix = try candidateGenerationPrefix(&buf, self.root.generation);
            if (!std.mem.startsWith(u8, key, prefix)) return;
            const logical = try decodeCandidateGenerationKeyWithCoverage(key, self.root.generation, self.root.coverage);
            const claim = try names.Claim.fromEntry(logical, try names.Entry.decode(bytes));
            self.claims = std.math.add(u64, self.claims, try claimCount(claim)) catch return error.InvalidCatalogRecord;
            addClaimHash(&self.claim_hash, try claimHash(claim));
        }
        pub fn finish(self: *const @This()) !void {
            if (self.claims != self.root.claims or !std.mem.eql(u8, &self.claim_hash, &self.root.claim_hash)) return error.InvalidCatalogRecord;
        }
    };
}

/// Independent of job/GC progress: only authoritative source mutations advance
/// this clock, in their existing transaction. Zero denotes an untracked source,
/// not an empty catalog.
pub fn sourceKey(buf: []u8, group: u64) ![]const u8 {
    return groupPrefix(buf, .source, group);
}
pub fn sourceRevision(bytes: []const u8) !u64 {
    if (bytes.len != 8) return error.InvalidCatalogRecord;
    const revision = std.mem.readInt(u64, bytes[0..8], .big);
    if (revision == 0) return error.InvalidCatalogRecord;
    return revision;
}
pub fn readSourceRevision(reader: anytype, group: u64) !u64 {
    var buf: [128]u8 = undefined;
    return if (try optionalGet(reader, try sourceKey(&buf, group))) |bytes| try sourceRevision(bytes) else 0;
}
pub fn advanceSource(txn: anytype, group: u64) !void {
    const previous = try readSourceRevision(txn, group);
    const next = std.math.add(u64, previous, 1) catch return error.CatalogGenerationExhausted;
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, next, .big);
    var buf: [128]u8 = undefined;
    try txn.put(try sourceKey(&buf, group), &bytes);
}
/// Ordinary writers must not implicitly enable a new protocol on mixed-version
/// peers. Capability-gated adoption installs the first clock; writers advance
/// only that explicitly tracked authority. No public adoption occurs here.
pub fn advanceTrackedSource(txn: anytype, group: u64) !void {
    if (try readSourceRevision(txn, group) != 0) try advanceSource(txn, group);
}

pub const RecordKind = enum { source, job, root, live, retirement, candidate };
pub fn allGroupsPrefix(kind: RecordKind) []const u8 {
    return switch (kind) {
        .source => source_prefix,
        .job => job_prefix,
        .root => root_prefix,
        .live => live_prefix,
        .retirement => retirement_prefix,
        .candidate => candidate_prefix,
    };
}
pub fn groupPrefix(buf: []u8, kind: RecordKind, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCatalogRecord;
    const prefix = allGroupsPrefix(kind);
    if (buf.len < prefix.len + 8) return error.NoSpaceLeft;
    @memcpy(buf[0..prefix.len], prefix);
    std.mem.writeInt(u64, buf[prefix.len..][0..8], group, .big);
    return buf[0 .. prefix.len + 8];
}
pub fn candidatesForGroup(buf: []u8, group: u64) ![]const u8 {
    return groupPrefix(buf, .candidate, group);
}
pub fn retirementsForGroup(buf: []u8, group: u64) ![]const u8 {
    return groupPrefix(buf, .retirement, group);
}
pub const Record = struct { kind: RecordKind, group_id: u64, generation: ?Generation = null };
pub fn classify(key: []const u8) !?Record {
    return classifyWithCoverage(key, .relations);
}
/// Structural dispatch only, never proof that a typed entry is covered.
/// Every candidate consumer must select the owning job/live/retirement mode.
pub fn classifyStructure(key: []const u8) !?Record {
    return classifyWithCoverage(key, .constraint_names);
}
// Structural classification is not coverage authorization. Verifiers select
// the owning job/root/retirement below before interpreting candidate entries.
fn classifyWithCoverage(key: []const u8, coverage: Coverage) !?Record {
    inline for (std.meta.tags(RecordKind)) |kind| {
        const prefix = allGroupsPrefix(kind);
        if (std.mem.startsWith(u8, key, prefix)) {
            const tail = key[prefix.len..];
            if (tail.len < 8) return error.InvalidCatalogRecord;
            const group = std.mem.readInt(u64, tail[0..8], .big);
            if (group == 0) return error.InvalidCatalogRecord;
            switch (kind) {
                .source, .job, .root, .live => {
                    if (tail.len != 8) return error.InvalidCatalogRecord;
                    return .{ .kind = kind, .group_id = group };
                },
                .retirement, .candidate => {
                    if (tail.len < 24) return error.InvalidCatalogRecord;
                    const generation: Generation = .{ .group_id = group, .job_id = tail[8..24].* };
                    try generation.validate();
                    if (kind == .retirement) {
                        if (tail.len != 24) return error.InvalidCatalogRecord;
                    } else _ = try decodeCandidateGenerationKeyWithCoverage(key, generation, coverage);
                    return .{ .kind = kind, .group_id = group, .generation = generation };
                },
            }
        }
    }
    return null;
}
fn optionalGet(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
}

/// Owned, bounded scheduler observation from one pinned authority. A caller
/// must still use CAS intents: this is neither a reservation nor serving proof.
/// There is only one protected root, so finding the oldest eligible retirement
/// needs one seek and at most one successor, regardless of backlog size.
/// Exact bounded incoming-FK adoption cursor. Names/schemas stay in native
/// storage; the coordinator carries no caller-selected dependency set.
pub const ForeignKeyBackfill = struct {
    revision: u64 = 0,
    after_table: u64 = 0,
    pub fn validate(self: @This()) !void {
        if ((self.revision == 0 and self.after_table != 0) or self.revision == std.math.maxInt(u64)) return error.InvalidCatalogRecord;
    }
};

pub const Work = struct {
    epoch: ?Epoch,
    current: ?State,
    root: ?Generation,
    /// The admitted live root can track source mutations while a replacement
    /// generation is still building. Readiness follows this cut, not the
    /// maintenance job's epoch or phase.
    published_epoch: ?Epoch = null,
    /// Coverage belongs to the admitted live root, not the candidate job.
    /// Startup must not treat an old relation-only seal as SQL readiness
    /// while its constraint-name replacement is still being built.
    published_coverage: ?Coverage = null,
    garbage: ?Retirement = null,
    foreign_key_backfill: ?ForeignKeyBackfill = null,

    pub fn read(reader: anytype, group: u64, epoch: ?Epoch) !Work {
        const revision = try readSourceRevision(reader, group);
        if (epoch) |value| {
            if (value.revision == 0 or value.revision != revision or
                std.mem.allEqual(u8, &value.incarnation, 0)) return error.InvalidCatalogRecord;
        } else if (revision != 0) return error.InvalidCatalogRecord;
        const verified = try Verifier(@TypeOf(reader.*)).init(reader, group);
        if (revision == 0 and (verified.current != null or verified.root != null)) return error.InvalidCatalogRecord;
        var result: Work = .{ .epoch = epoch, .current = verified.current, .root = verified.root, .published_epoch = if (verified.live) |live| live.epoch else null, .published_coverage = if (verified.live) |live| live.coverage else null };
        var buf: [128]u8 = undefined;
        const prefix = try retirementsForGroup(&buf, group);
        var cursor = try reader.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(prefix);
        while (entry) |row| {
            if (!std.mem.startsWith(u8, row.key, prefix)) break;
            const record = (try classify(row.key)) orelse return error.InvalidCatalogRecord;
            const retired = try Retirement.decode(row.value);
            const current = result.current orelse return error.InvalidCatalogRecord;
            if (record.kind != .retirement or record.group_id != group or
                !retired.generation.eql(record.generation.?) or
                std.mem.order(u8, &retired.generation.job_id, &current.job_id) != .lt) return error.InvalidCatalogRecord;
            if (result.root) |root| if (root.eql(retired.generation)) {
                if (retired.cursor_len != 0) return error.InvalidCatalogRecord;
                entry = try cursor.next();
                continue;
            };
            result.garbage = retired;
            break;
        }
        return result;
    }
};

/// A streaming consistency verifier shared by borrowed snapshot maps and
/// pinned checkpoint transactions. It owns no catalog-size map or schema DOM.
/// Mutable published roots and immutable replacement candidates have separate
/// totals. This proves physical integrity, not authoritative source ownership.
pub fn Verifier(comptime Reader: type) type {
    return struct {
        reader: *Reader,
        group_id: u64,
        current: ?State,
        root: ?Generation,
        live: ?LiveRoot,
        live_claims: u64 = 0,
        live_hash: [32]u8 = @splat(0),
        claims: u64 = 0,
        claim_hash: [32]u8 = @splat(0),
        pub fn init(reader: *Reader, group: u64) !@This() {
            var buf: [128]u8 = undefined;
            const current = if (try optionalGet(reader, try jobKey(&buf, group))) |bytes| try State.decode(bytes) else null;
            if (current) |state| if (state.group_id != group) return error.InvalidCatalogRecord;
            const root = if (try optionalGet(reader, try rootKey(&buf, group))) |bytes| try Generation.decode(bytes) else null;
            const live = if (try optionalGet(reader, try liveKey(&buf, group))) |bytes| try LiveRoot.decode(bytes) else null;
            if (live) |value| {
                if (root == null or current == null or !value.generation.eql(root.?) or
                    !std.mem.eql(u8, &value.epoch.incarnation, &current.?.epoch.incarnation) or
                    try readSourceRevision(reader, group) != value.epoch.revision) return error.InvalidCatalogRecord;
            }
            var result: @This() = .{ .reader = reader, .group_id = group, .current = current, .root = root, .live = live };
            if (root) |generation| {
                if (generation.group_id != group) return error.InvalidCatalogRecord;
                if (try result.retirementFor(generation)) |retired| {
                    if (live) |value| if (value.coverage != retired.coverage) return error.InvalidCatalogRecord;
                    // GC must never have progressed into a published root.
                    if (retired.cursor_len != 0) return error.InvalidCatalogRecord;
                } else {
                    if (current.?.phase != .ready) return error.InvalidCatalogRecord;
                    if (live) |value| if (value.coverage != current.?.coverage) return error.InvalidCatalogRecord;
                }
            }
            return result;
        }
        fn retirementFor(self: *@This(), generation: Generation) !?Retirement {
            const current = self.current orelse return error.InvalidCatalogRecord;
            const order = std.mem.order(u8, &generation.job_id, &current.job_id);
            if (generation.group_id != self.group_id or order == .gt) return error.InvalidCatalogRecord;
            if (order == .eq) return null;
            var buf: [128]u8 = undefined;
            const bytes = (try optionalGet(self.reader, try retirementKey(&buf, generation))) orelse return error.InvalidCatalogRecord;
            const retired = try Retirement.decode(bytes);
            if (!retired.generation.eql(generation)) return error.InvalidCatalogRecord;
            return retired;
        }
        pub fn feed(self: *@This(), key: []const u8, value: []const u8) !void {
            const record = (try classifyWithCoverage(key, .constraint_names)) orelse return;
            if (record.group_id != self.group_id) return error.InvalidCatalogRecord;
            switch (record.kind) {
                .source => _ = try sourceRevision(value),
                .job => {
                    const state = try State.decode(value);
                    if (self.current == null or !std.mem.eql(u8, &(try self.current.?.encode()), &(try state.encode()))) return error.InvalidCatalogRecord;
                },
                .root => {
                    if (self.root == null or !(try Generation.decode(value)).eql(self.root.?)) return error.InvalidCatalogRecord;
                },
                .live => {
                    if (self.live == null or !std.meta.eql(try LiveRoot.decode(value), self.live.?)) return error.InvalidCatalogRecord;
                },
                .retirement => {
                    const retired = try Retirement.decode(value);
                    if (!retired.generation.eql(record.generation.?)) return error.InvalidCatalogRecord;
                    if (try self.retirementFor(retired.generation) == null) return error.InvalidCatalogRecord;
                },
                .candidate => {
                    const generation = record.generation.?;
                    const owner = try names.Entry.decode(value);
                    if (self.live) |live| if (live.generation.eql(generation)) {
                        const logical = try decodeCandidateGenerationKeyWithCoverage(key, generation, live.coverage);
                        const claim = try names.Claim.fromEntry(logical, owner);
                        self.live_claims = std.math.add(u64, self.live_claims, try claimCount(claim)) catch return error.InvalidCatalogRecord;
                        addClaimHash(&self.live_hash, try claimHash(claim));
                        return;
                    };
                    if (try self.retirementFor(generation)) |retired| {
                        const logical = try decodeCandidateGenerationKeyWithCoverage(key, generation, retired.coverage);
                        try logical.validateEntry(owner);
                        if (std.mem.order(u8, retired.cursor(), key) != .lt) return error.InvalidCatalogRecord;
                    } else {
                        const logical = try decodeCandidateGenerationKeyWithCoverage(key, generation, self.current.?.coverage);
                        self.claims = std.math.add(u64, self.claims, try claimCount(try names.Claim.fromEntry(logical, owner))) catch return error.InvalidCatalogRecord;
                        addClaimHash(&self.claim_hash, try claimHash(try names.Claim.fromEntry(logical, owner)));
                    }
                },
            }
        }
        pub fn finish(self: *const @This()) !void {
            if (self.live) |live| {
                if (self.live_claims != live.claims or !std.mem.eql(u8, &self.live_hash, &live.claim_hash)) return error.InvalidCatalogRecord;
                if (self.current) |state| if (live.generation.eql(Generation.of(&state))) return;
            }
            if (self.current) |state| {
                const expected = if (state.phase == .building) state.pass else state.expected;
                if (self.claims != expected.claims or !std.mem.eql(u8, &self.claim_hash, &expected.claim_hash)) return error.InvalidCatalogRecord;
            } else if (self.claims != 0) return error.InvalidCatalogRecord;
        }
    };
}

/// Verify authenticated replay against a previously verified receiver cut.
/// Only changed records are fed; before/after readers pin the same metadata
/// transaction. This is not a seed verifier or serving capability proof.
pub fn ReplayVerifier(comptime Before: type, comptime After: type) type {
    return struct {
        arena: std.heap.ArenaAllocator,
        before: *Before,
        after: *After,
        group_id: u64,
        old: ?State,
        current: ?State,
        root: ?Generation,
        old_live: ?LiveRoot,
        live: ?LiveRoot,
        live_count: u64 = 0,
        live_hash: [32]u8 = @splat(0),
        count: u64 = 0,
        hash: [32]u8 = @splat(0),
        records: usize = 0,
        retirements: std.AutoHashMapUnmanaged([16]u8, void) = .empty,
        pub fn init(a: A, before: *Before, after: *After, group: u64) !@This() {
            var buf: [128]u8 = undefined;
            const key = try jobKey(&buf, group);
            const old = if (try optionalGet(before, key)) |bytes| try State.decode(bytes) else null;
            const current = if (try optionalGet(after, key)) |bytes| try State.decode(bytes) else null;
            if (old) |prior| {
                const next = current orelse return error.InvalidCatalogRecord;
                if (prior.group_id != group or std.mem.order(u8, &prior.job_id, &next.job_id) == .gt) return error.InvalidCatalogRecord;
                if (std.mem.eql(u8, &prior.job_id, &next.job_id)) {
                    if (prior.coverage != next.coverage) return error.InvalidCatalogRecord;
                    if (prior.failure != .none and !std.meta.eql(prior, next)) return error.InvalidCatalogRecord;
                    if (!prior.epoch.eql(next.epoch) or @backingInt(next.phase) < @backingInt(prior.phase)) return error.InvalidCatalogRecord;
                    if (prior.phase != .building and !totalsEqual(prior.expected, next.expected)) return error.InvalidCatalogRecord;
                    if (prior.phase == next.phase and (next.pass.rows < prior.pass.rows or next.pass.claims < prior.pass.claims or
                        std.mem.order(u8, next.cursor(), prior.cursor()) == .lt)) return error.InvalidCatalogRecord;
                }
            }
            if (current) |next| if (next.group_id != group) return error.InvalidCatalogRecord;
            const root_key = try rootKey(&buf, group);
            const old_root = if (try optionalGet(before, root_key)) |bytes| try Generation.decode(bytes) else null;
            const root = if (try optionalGet(after, root_key)) |bytes| try Generation.decode(bytes) else null;
            if (old_root) |prior| {
                const next = root orelse return error.InvalidCatalogRecord;
                if (prior.group_id != group or std.mem.order(u8, &prior.job_id, &next.job_id) == .gt) return error.InvalidCatalogRecord;
            }
            // Checks root ancestry/readiness with point reads only. Full
            // candidate cardinality is checked by the delta below, not finish.
            const verified = try Verifier(After).init(after, group);
            const old_live = if (try optionalGet(before, try liveKey(&buf, group))) |bytes| try LiveRoot.decode(bytes) else null;
            const live = verified.live;
            if (old_live) |prior| {
                if (old_root == null or !prior.generation.eql(old_root.?)) return error.InvalidCatalogRecord;
                const next = live orelse return error.InvalidCatalogRecord;
                if (!std.mem.eql(u8, &prior.epoch.incarnation, &next.epoch.incarnation) or next.epoch.revision < prior.epoch.revision) return error.InvalidCatalogRecord;
                if (prior.generation.eql(next.generation)) {
                    if (prior.coverage != next.coverage) return error.InvalidCatalogRecord;
                    if (!std.meta.eql(prior, next)) {
                        if (next.epoch.revision <= prior.epoch.revision or prior.sequence == std.math.maxInt(u64) or
                            next.sequence != prior.sequence + 1) return error.InvalidCatalogRecord;
                    }
                }
            }
            if (live) |next| {
                if (old_live == null or !old_live.?.generation.eql(next.generation)) {
                    // A swap adopts an already sealed, previously verified
                    // candidate. It cannot manufacture a fresh seal and root
                    // in the same replay batch or reset an existing manifest.
                    const prior = old orelse return error.InvalidCatalogRecord;
                    const state = current orelse return error.InvalidCatalogRecord;
                    if (!next.generation.eql(Generation.of(&prior)) or !std.meta.eql(prior, state) or
                        !std.meta.eql(next, try LiveRoot.initial(prior))) return error.InvalidCatalogRecord;
                }
            }
            var result: @This() = .{ .arena = .init(a), .before = before, .after = after, .group_id = group, .old = old, .current = current, .root = root, .old_live = old_live, .live = live };
            if (live) |next| {
                const base = if (old_live) |prior| if (prior.generation.eql(next.generation)) prior else next else next;
                result.live_count = base.claims;
                result.live_hash = base.claim_hash;
            }
            if (old) |prior| if (current) |next| if (std.mem.eql(u8, &prior.job_id, &next.job_id)) {
                const totals = if (prior.phase == .building) prior.pass else prior.expected;
                result.count = totals.claims;
                result.hash = totals.claim_hash;
            };
            return result;
        }
        pub fn deinit(self: *@This()) void {
            self.arena.deinit();
            self.* = undefined;
        }
        fn coverageFor(self: *@This(), generation: Generation) !Coverage {
            if (self.live) |live| if (live.generation.eql(generation)) return live.coverage;
            if (self.current) |state| if (Generation.of(&state).eql(generation)) return state.coverage;
            var buf: [128]u8 = undefined;
            if (try optionalGet(self.before, try retirementKey(&buf, generation))) |bytes| {
                const retired = try Retirement.decode(bytes);
                if (!retired.generation.eql(generation)) return error.InvalidCatalogRecord;
                return retired.coverage;
            }
            const state = self.old orelse return error.InvalidCatalogRecord;
            if (!Generation.of(&state).eql(generation)) return error.InvalidCatalogRecord;
            return state.coverage;
        }
        fn checkRetirement(self: *@This(), generation: Generation) !void {
            if (self.retirements.contains(generation.job_id)) return;
            if (self.retirements.count() == names.max_claims) return error.CatalogCommandTooLarge;
            const current = self.current orelse return error.InvalidCatalogRecord;
            if (generation.group_id != self.group_id or std.mem.order(u8, &generation.job_id, &current.job_id) != .lt) return error.InvalidCatalogRecord;
            var buf: [128]u8 = undefined;
            const key = try retirementKey(&buf, generation);
            const old = if (try optionalGet(self.before, key)) |bytes| try Retirement.decode(bytes) else null;
            const next = if (try optionalGet(self.after, key)) |bytes| try Retirement.decode(bytes) else null;
            if (old) |prior| {
                if (!prior.generation.eql(generation)) return error.InvalidCatalogRecord;
                if (next) |retired| if (retired.coverage != prior.coverage) return error.InvalidCatalogRecord;
            } else {
                const prior = self.old orelse return error.InvalidCatalogRecord;
                if (!Generation.of(&prior).eql(generation) or std.mem.order(u8, &prior.job_id, &current.job_id) != .lt) return error.InvalidCatalogRecord;
                if (next) |retired| if (retired.coverage != prior.coverage) return error.InvalidCatalogRecord;
            }
            const resume_key = if (old) |*prior| prior.cursor() else "";
            if (next) |*retired| {
                if (!retired.generation.eql(generation) or std.mem.order(u8, retired.cursor(), resume_key) == .lt) return error.InvalidCatalogRecord;
                if (self.root) |published| if (published.eql(generation) and retired.cursor_len != 0) return error.InvalidCatalogRecord;
            } else if (self.root) |published| if (published.eql(generation)) return error.InvalidCatalogRecord;
            // A bounded successor probe catches skipped GC entries and intent
            // removal with remaining data. Resume past the original cursor,
            // not the generation's already tombstoned prefix.
            var prefix_buf: [max_cursor_bytes]u8 = undefined;
            const prefix = try candidateGenerationPrefix(&prefix_buf, generation);
            var cursor = try self.after.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(if (resume_key.len == 0) prefix else resume_key);
            if (entry) |row| if (std.mem.eql(u8, row.key, resume_key)) {
                entry = try cursor.next();
            };
            if (entry) |row| if (std.mem.startsWith(u8, row.key, prefix)) {
                const retired = next orelse return error.InvalidCatalogRecord;
                if (std.mem.order(u8, row.key, retired.cursor()) != .gt) return error.InvalidCatalogRecord;
            };
            try self.retirements.put(self.arena.allocator(), generation.job_id, {});
        }
        pub fn feed(self: *@This(), key: []const u8) !void {
            const record = (try classifyWithCoverage(key, .constraint_names)) orelse return;
            if (record.group_id != self.group_id) return error.InvalidCatalogRecord;
            self.records += 1;
            if (self.records > names.max_claims + max_tables_per_page) return error.CatalogCommandTooLarge;
            const old = try optionalGet(self.before, key);
            const next = try optionalGet(self.after, key);
            switch (record.kind) {
                .source => {
                    const value = next orelse return error.InvalidCatalogRecord;
                    const revision = try sourceRevision(value);
                    if (old) |bytes| if (revision < try sourceRevision(bytes)) return error.InvalidCatalogRecord;
                },
                .job, .root, .live => {}, // Whole-record fences were checked by init.
                .retirement => try self.checkRetirement(record.generation.?),
                .candidate => {
                    const current = self.current orelse return error.InvalidCatalogRecord;
                    const generation = record.generation.?;
                    const prior = if (old) |bytes| try names.Entry.decode(bytes) else null;
                    const owner = if (next) |bytes| try names.Entry.decode(bytes) else null;
                    // Validate even identical replay records: equality cannot
                    // promote a typed key under a relation-only generation.
                    const decoded = try decodeCandidateGenerationKeyWithCoverage(key, generation, try self.coverageFor(generation));
                    if (prior) |value| try decoded.validateEntry(value);
                    if (owner) |value| try decoded.validateEntry(value);
                    if (prior) |value| if (owner) |final| if (value.eql(final)) return;
                    if (self.live) |live| if (live.generation.eql(generation)) {
                        // Publication itself inherits the sealed generation;
                        // only a previously live generation accepts deltas.
                        if (self.old_live == null or !self.old_live.?.generation.eql(generation)) return error.InvalidCatalogRecord;
                        const logical = decoded;
                        if (prior) |value| {
                            const claim = try names.Claim.fromEntry(logical, value);
                            self.live_count = std.math.sub(u64, self.live_count, try claimCount(claim)) catch return error.InvalidCatalogRecord;
                            subtractClaimHash(&self.live_hash, try claimHash(claim));
                        }
                        if (owner) |value| {
                            const claim = try names.Claim.fromEntry(logical, value);
                            self.live_count = std.math.add(u64, self.live_count, try claimCount(claim)) catch return error.InvalidCatalogRecord;
                            addClaimHash(&self.live_hash, try claimHash(claim));
                        }
                        return;
                    };
                    if (std.mem.eql(u8, &generation.job_id, &current.job_id)) {
                        if (owner == null) return error.InvalidCatalogRecord;
                        if (self.old) |before| if (std.mem.eql(u8, &before.job_id, &current.job_id) and before.phase != .building) return error.InvalidCatalogRecord;
                        const logical = decoded;
                        if (prior) |value| {
                            // Building may add exactly one pending slot to a
                            // previously contributed active predecessor.
                            if (value.pending != null or value.active == null or owner.?.pending == null or
                                !(names.Entry{ .active = value.active }).eql(.{ .active = owner.?.active })) return error.InvalidCatalogRecord;
                            const claim = try names.Claim.fromEntry(logical, value);
                            self.count = std.math.sub(u64, self.count, try claimCount(claim)) catch return error.InvalidCatalogRecord;
                            subtractClaimHash(&self.hash, try claimHash(claim));
                        }
                        self.count = std.math.add(u64, self.count, try claimCount(try names.Claim.fromEntry(logical, owner.?))) catch return error.InvalidCatalogRecord;
                        addClaimHash(&self.hash, try claimHash(try names.Claim.fromEntry(logical, owner.?)));
                    } else {
                        if (prior == null or owner != null) return error.InvalidCatalogRecord;
                        try self.checkRetirement(generation);
                        var buf: [128]u8 = undefined;
                        if (try optionalGet(self.after, try retirementKey(&buf, generation))) |bytes| {
                            const retired = try Retirement.decode(bytes);
                            if (std.mem.order(u8, key, retired.cursor()) == .gt) return error.InvalidCatalogRecord;
                        }
                        if (self.root) |published| if (published.eql(generation)) return error.InvalidCatalogRecord;
                    }
                },
            }
        }
        pub fn finish(self: *@This()) !void {
            if (self.live) |live| {
                if (self.live_count != live.claims or !std.mem.eql(u8, &self.live_hash, &live.claim_hash)) return error.InvalidCatalogRecord;
            }
            if (self.current) |current| {
                if (self.live == null or !self.live.?.generation.eql(Generation.of(&current))) {
                    const expected = if (current.phase == .building) current.pass else current.expected;
                    if (self.count != expected.claims or !std.mem.eql(u8, &self.hash, &expected.claim_hash)) return error.InvalidCatalogRecord;
                }
                if (self.old) |old| if (!std.mem.eql(u8, &old.job_id, &current.job_id)) try self.checkRetirement(Generation.of(&old));
            } else if (self.count != 0) return error.InvalidCatalogRecord;
        }
    };
}

/// Fence the authoritative source epoch in the caller's write transaction.
/// The retained job is also a generation high-water mark: never delete it.
/// Replacement atomically retires the old candidate; errors require abort.
pub fn start(txn: anytype, state: *const State, current_epoch: Epoch, prior: ?[]const u8) !void {
    try checkEpoch(state, current_epoch);
    if (state.failure != .none or state.phase != .building or state.cursor_len != 0 or !totalsEqual(state.pass, .{})) return error.InvalidCatalogRecord;
    var buf: [128]u8 = undefined;
    const key = try jobKey(&buf, state.group_id);
    const found = txn.get(key) catch |err| blk: {
        if (err == error.NotFound) break :blk null;
        return err;
    };
    var retired: ?Retirement = null;
    if (prior) |expected| {
        if (found == null or !std.mem.eql(u8, expected, found.?)) return error.CatalogGenerationChanged;
        const old = try State.decode(expected);
        if (old.group_id != state.group_id) return error.InvalidCatalogRecord;
        if (old.coverage == .constraint_names and state.coverage != .constraint_names) return error.CatalogGenerationChanged;
        if (std.mem.order(u8, &old.job_id, &state.job_id) != .lt) return error.CatalogGenerationChanged;
        retired = .{ .generation = Generation.of(&old), .coverage = old.coverage };
    } else if (found != null) return error.CatalogGenerationChanged;
    var candidate_buf: [max_cursor_bytes]u8 = undefined;
    if (try txn.hasPrefix(try candidatePrefix(&candidate_buf, state))) return error.CatalogGenerationChanged;
    if (retired) |retirement| {
        var retirement_buf: [128]u8 = undefined;
        const retired_key = try retirementKey(&retirement_buf, retirement.generation);
        const existing = txn.get(retired_key) catch |err| blk: {
            if (err == error.NotFound) break :blk null;
            return err;
        };
        if (existing != null) return error.InvalidCatalogRecord;
        try txn.put(retired_key, &(try retirement.encode()));
    }
    const bytes = try state.encode();
    try txn.put(key, &bytes);
}

pub const SourceRow = struct { key: []const u8, table_id: u64, pending_table_id: ?u64 = null, claims: []const names.Claim };
/// Derived locally from a permanent source error, never accepted as a leader
/// assertion. Recording it changes only the job record in the caller's txn.
/// Stale epochs/CAS and all write errors require the caller to abort.
pub const FailurePlan = struct {
    before: State,
    reason: FailureReason,
    pub fn apply(self: *const FailurePlan, txn: anytype, epoch: Epoch) !void {
        try checkEpoch(&self.before, epoch);
        if (self.reason == .none or self.before.phase == .ready) return error.InvalidCatalogRecord;
        var buf: [128]u8 = undefined;
        const key = try jobKey(&buf, self.before.group_id);
        const found = (try optionalGet(txn, key)) orelse return error.CatalogGenerationChanged;
        if (!std.mem.eql(u8, &(try self.before.encode()), found)) return error.CatalogGenerationChanged;
        var after = self.before;
        after.failure = self.reason;
        try txn.put(key, &(try after.encode()));
    }
};
pub const CandidateRow = struct { key: []const u8, value: []const u8 };
/// An exclusive lexical cursor is committed with every deletion page, so LSM
/// tombstones preceding it are not repeatedly traversed after churn/restart.
/// No O(catalog-size) key list or indefinitely retained per-generation tombstone
/// is needed. The current job high-water mark prevents ABA after intent removal.
pub const GarbagePage = struct {
    arena: std.heap.ArenaAllocator,
    before: Retirement,
    rows: []const CandidateRow,
    pub fn prepare(a: A, before: Retirement, source: anytype) !GarbagePage {
        _ = try before.encode();
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const owned = arena.allocator();
        var rows: std.ArrayList(CandidateRow) = .empty;
        var after: []const u8 = before.cursor();
        while (rows.items.len < max_tables_per_page) {
            const row: CandidateRow = (try source.nextAfter(after)) orelse break;
            if (row.key.len > max_cursor_bytes or std.mem.order(u8, after, row.key) != .lt) return error.InvalidCatalogRecord;
            const logical = try decodeCandidateGenerationKeyWithCoverage(row.key, before.generation, before.coverage);
            try logical.validateEntry(try names.Entry.decode(row.value));
            const key = try owned.dupe(u8, row.key);
            try rows.append(owned, .{ .key = key, .value = try owned.dupe(u8, row.value) });
            after = key;
        }
        const owned_rows = try rows.toOwnedSlice(owned);
        return .{ .arena = arena, .before = before, .rows = owned_rows };
    }
    pub fn deinit(self: *GarbagePage) void {
        self.arena.deinit();
        self.* = undefined;
    }
    /// Returns true only when the retired range and intent are both removed.
    /// The active root and high-water mark are read in this SAME transaction;
    /// publication must likewise fence its current ready job before root swap.
    /// Snapshot readers must pin their metadata transaction across root lookup
    /// and ownership reads. Any error requires abort, including delete failure.
    pub fn apply(self: *const GarbagePage, txn: anytype) !bool {
        if (self.rows.len > max_tables_per_page) return error.CatalogCommandTooLarge;
        const generation = self.before.generation;
        var retirement_buf: [128]u8 = undefined;
        const key = try retirementKey(&retirement_buf, generation);
        const bytes = txn.get(key) catch |err| {
            if (err == error.NotFound) return error.CatalogGenerationChanged;
            return err;
        };
        if (!std.mem.eql(u8, &(try self.before.encode()), bytes)) return error.CatalogGenerationChanged;
        var job_buf: [128]u8 = undefined;
        const current = try State.decode(try txn.get(try jobKey(&job_buf, generation.group_id)));
        if (current.group_id != generation.group_id) return error.InvalidCatalogRecord;
        if (std.mem.order(u8, &generation.job_id, &current.job_id) != .lt) return error.CatalogGenerationChanged;
        var root_buf: [128]u8 = undefined;
        const root = txn.get(try rootKey(&root_buf, generation.group_id)) catch |err| blk: {
            if (err == error.NotFound) break :blk null;
            return err;
        };
        if (root) |value| {
            const published = try Generation.decode(value);
            if (published.group_id != generation.group_id or std.mem.order(u8, &published.job_id, &current.job_id) == .gt) return error.InvalidCatalogRecord;
            if (published.eql(generation)) return error.CatalogGenerationChanged;
        }
        // Check every exact before-image before deleting any candidate entry.
        var after = self.before;
        for (self.rows) |row| {
            const logical = try decodeCandidateGenerationKeyWithCoverage(row.key, generation, self.before.coverage);
            try logical.validateEntry(try names.Entry.decode(row.value));
            if (std.mem.order(u8, after.cursor(), row.key) != .lt) return error.InvalidCatalogRecord;
            after.cursor_len = @intCast(row.key.len);
            @memset(&after.cursor_bytes, 0);
            @memcpy(after.cursor_bytes[0..row.key.len], row.key);
            const found = txn.get(row.key) catch |err| {
                if (err == error.NotFound) return error.CatalogGenerationChanged;
                return err;
            };
            if (!std.mem.eql(u8, row.value, found)) return error.CatalogGenerationChanged;
        }
        for (self.rows) |row| try txn.delete(row.key);
        var prefix_buf: [max_cursor_bytes]u8 = undefined;
        const prefix = try candidateGenerationPrefix(&prefix_buf, generation);
        var cursor = try txn.openCursor();
        defer cursor.close();
        var remaining = try cursor.seekAtOrAfter(if (after.cursor_len == 0) prefix else after.cursor());
        if (remaining) |entry| if (std.mem.eql(u8, entry.key, after.cursor())) {
            remaining = try cursor.next();
        };
        const done = if (remaining) |entry| !std.mem.startsWith(u8, entry.key, prefix) else true;
        if (done) try txn.delete(key) else try txn.put(key, &(try after.encode()));
        return done;
    }
};
pub const Page = struct {
    plan: names.EntryPlan,
    before: State,
    after: State,
    claims: []const names.Claim,

    /// Source.nextAfter(cursor) must stream the complete authoritative table
    /// range, strictly after the lexical cursor, in a pinned source snapshot.
    /// Numeric table-ID ordering is not physical decimal-key ordering.
    /// It must honor the supplied cursor even when called again with an older
    /// one: a row inspected for byte/claim admission may not fit this page.
    /// Workers may instead open a fresh source cursor for every prepared page.
    pub fn prepareSource(a: A, state: State, epoch: Epoch, source: anytype) !Page {
        try checkEpoch(&state, epoch);
        if (state.phase != .building and state.phase != .verifying_source) return error.InvalidCatalogRecord;
        var arena = std.heap.ArenaAllocator.init(a);
        var transferred = false;
        defer if (!transferred) arena.deinit();
        const owned = arena.allocator();
        var after = state;
        var claims: std.ArrayList(names.Claim) = .empty;
        // Each admitted source row contributes at least one name. Reserve the
        // common page once; arenas cannot reclaim geometric growth buffers.
        try claims.ensureTotalCapacity(owned, max_tables_per_page);
        var bytes: usize = 0;
        var rows: usize = 0;
        while (rows < max_tables_per_page) {
            const row: SourceRow = (try source.nextAfter(after.cursor())) orelse {
                try finishSource(&after);
                break;
            };
            if (row.table_id == 0 or row.key.len == 0 or row.key.len > max_cursor_bytes or
                std.mem.order(u8, after.cursor(), row.key) != .lt or row.claims.len == 0 or row.pending_table_id == 0) return error.InvalidCatalogRecord;
            if (row.claims.len > names.max_claims) return error.CatalogCommandTooLarge;
            var row_bytes: usize = row.key.len;
            for (row.claims) |claim| {
                try claim.key.validate();
                if (claim.key.membership_table_id != 0 and state.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
                const entry = try claim.entry();
                if (entry.active) |owner| if (owner.table_id != row.table_id) return error.InvalidCatalogRecord;
                if (entry.pending) |owner| if (owner.table_id != (row.pending_table_id orelse row.table_id)) return error.InvalidCatalogRecord;
                row_bytes += claim.key.name.len + names.Entry.encoded_len + 10 + @as(usize, if (claim.key.membership_table_id == 0) 0 else 8);
            }
            if (row_bytes > max_page_bytes) return error.CatalogCommandTooLarge;
            if (rows != 0 and (claims.items.len + row.claims.len > names.max_claims or bytes + row_bytes > max_page_bytes)) break;
            bytes += row_bytes;
            rows += 1;
            try appendSource(&after.pass, row);
            for (row.claims) |claim| try claims.append(owned, .{ .key = try claim.key.dupe(owned), .owner = claim.owner, .pending = claim.pending, .reservation = claim.reservation });
            try after.setCursor(row.key);
        }
        // Reject duplicate names within this page before entering apply.
        transferred = true;
        return own(arena, state, after, claims.items);
    }

    /// Independently stream the isolated candidate range after source
    /// verification. Exact key/value fingerprints plus cardinality detect
    /// injected, omitted and forged entries without a whole-catalog set.
    pub fn prepareCandidate(a: A, state: State, epoch: Epoch, source: anytype) !Page {
        try checkEpoch(&state, epoch);
        if (state.phase != .verifying_candidate) return error.InvalidCatalogRecord;
        var arena = std.heap.ArenaAllocator.init(a);
        var transferred = false;
        defer if (!transferred) arena.deinit();
        const owned = arena.allocator();
        var after = state;
        var claims: std.ArrayList(names.Claim) = .empty;
        try claims.ensureTotalCapacity(owned, max_tables_per_page);
        // Fixed cardinality/byte budgets guarantee yielding even on tiny rows.
        while (claims.items.len < max_tables_per_page) {
            const row: CandidateRow = (try source.nextAfter(after.cursor())) orelse {
                if (after.pass.claims != after.expected.claims or !std.mem.eql(u8, &after.pass.claim_hash, &after.expected.claim_hash)) return error.InvalidCatalogRecord;
                after.phase = .ready;
                after.pass = .{};
                try after.setCursor("");
                break;
            };
            if (std.mem.order(u8, after.cursor(), row.key) != .lt or row.key.len > max_cursor_bytes) return error.InvalidCatalogRecord;
            const key = try decodeCandidateKey(row.key, &state);
            const owner = try names.Entry.decode(row.value);
            after.pass.claims = std.math.add(u64, after.pass.claims, try claimCount(try names.Claim.fromEntry(key, owner))) catch return error.CatalogCommandTooLarge;
            if (after.pass.claims > after.expected.claims) return error.InvalidCatalogRecord;
            const claim = try names.Claim.fromEntry(key, owner);
            addClaimHash(&after.pass.claim_hash, try claimHash(claim));
            try claims.append(owned, .{ .key = try key.dupe(owned), .owner = claim.owner, .pending = claim.pending });
            try after.setCursor(row.key);
        }
        transferred = true;
        return own(arena, state, after, claims.items);
    }
    fn own(arena: std.heap.ArenaAllocator, before: State, after: State, claims: []names.Claim) !Page {
        const plan = try names.EntryPlan.takeClaims(arena, claims);
        return .{ .plan = plan, .before = before, .after = after, .claims = plan.claims };
    }

    pub fn deinit(self: *Page) void {
        self.plan.deinit();
        self.* = undefined;
    }

    /// A failed apply MUST abort the caller's transaction. The job-state CAS
    /// rejects duplicate/stale deliveries, including deliveries after restart.
    /// Epoch comparison must use the authoritative source epoch read in this
    /// same transaction, not the preparer's cached value.
    pub fn apply(self: *const Page, txn: anytype, current_epoch: Epoch) !void {
        try checkEpoch(&self.before, current_epoch);
        var buf: [128]u8 = undefined;
        const key = try jobKey(&buf, self.before.group_id);
        const expected = try self.before.encode();
        const found = txn.get(key) catch |err| {
            if (err == error.NotFound) return error.CatalogGenerationChanged;
            return err;
        };
        if (!std.mem.eql(u8, &expected, found)) return error.CatalogGenerationChanged;
        var store = CandidateStore(@typeInfo(@TypeOf(txn)).pointer.child){ .txn = txn, .state = &self.before };
        if (self.before.phase == .building) {
            var writer: CandidateWriter(@typeInfo(@TypeOf(txn)).pointer.child) = .{ .base = store };
            try self.plan.apply(&writer);
        } else if (self.before.phase == .verifying_source) {
            try self.plan.verifyContributions(&store);
        } else try self.plan.verifyPublished(&store);
        if (self.after.phase == .ready) {
            // Preparation observed EOF in a different pinned transaction.
            // Recheck that boundary before sealing, including an empty final
            // page after an exact page-size cut. Seek past the verified tail,
            // not from the prefix, to avoid rereading the full generation.
            var tail_buf: [max_cursor_bytes]u8 = undefined;
            var tail_len: usize = self.before.cursor_len;
            @memcpy(tail_buf[0..tail_len], self.before.cursor());
            for (self.claims) |claim| {
                var claim_buf: [max_cursor_bytes]u8 = undefined;
                const physical = try candidateKey(&claim_buf, &self.before, claim.key);
                if (std.mem.order(u8, tail_buf[0..tail_len], physical) == .lt) {
                    @memcpy(tail_buf[0..physical.len], physical);
                    tail_len = physical.len;
                }
            }
            var prefix_buf: [max_cursor_bytes]u8 = undefined;
            const prefix = try candidatePrefix(&prefix_buf, &self.before);
            var cursor = try txn.openCursor();
            defer cursor.close();
            var remaining = try cursor.seekAtOrAfter(if (tail_len == 0) prefix else tail_buf[0..tail_len]);
            if (remaining) |row| if (std.mem.eql(u8, row.key, tail_buf[0..tail_len])) {
                remaining = try cursor.next();
            };
            if (remaining) |row| if (std.mem.startsWith(u8, row.key, prefix)) return error.InvalidCatalogRecord;
        }
        const value = try self.after.encode();
        try txn.put(key, &value);
    }
};

/// Read-only inspection of an isolated candidate. Candidate mutation is
/// private to the job-state-fenced building page; no supported producer may
/// change an earlier page after verification has begun.
pub fn CandidateStore(comptime Txn: type) type {
    return struct {
        txn: *Txn,
        state: *const State,
        pub fn getClaim(self: *@This(), key: names.Key) !?names.Owner {
            return if (try self.getEntry(key)) |entry| entry.active else null;
        }
        pub fn getEntry(self: *@This(), key: names.Key) !?names.Entry {
            if (key.membership_table_id != 0 and self.state.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            var buf: [max_cursor_bytes]u8 = undefined;
            const value = self.txn.get(try candidateKey(&buf, self.state, key)) catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
            const entry = try names.Entry.decode(value);
            try key.validateEntry(entry);
            return entry;
        }
    };
}
fn CandidateWriter(comptime Txn: type) type {
    return struct {
        base: CandidateStore(Txn),
        pub fn getEntry(self: *@This(), key: names.Key) !?names.Entry {
            return self.base.getEntry(key);
        }
        pub fn putEntry(self: *@This(), key: names.Key, entry: names.Entry) !void {
            if (key.membership_table_id != 0 and self.base.state.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            try key.validateEntry(entry);
            var buf: [max_cursor_bytes]u8 = undefined;
            const value = try entry.encode();
            try self.base.txn.put(try candidateKey(&buf, self.base.state, key), &value);
        }
        pub fn deleteEntry(self: *@This(), key: names.Key) !void {
            if (key.membership_table_id != 0 and self.base.state.coverage != .constraint_names) return error.CatalogOccupancyNotReady;
            var buf: [max_cursor_bytes]u8 = undefined;
            try self.base.txn.delete(try candidateKey(&buf, self.base.state, key));
        }
    };
}
fn checkEpoch(state: *const State, epoch: Epoch) !void {
    try state.validate();
    if (state.failure != .none or !state.epoch.eql(epoch)) return error.CatalogGenerationChanged;
}
fn totalsEqual(left: Totals, right: Totals) bool {
    return left.rows == right.rows and left.claims == right.claims and std.mem.eql(u8, &left.source_hash, &right.source_hash) and std.mem.eql(u8, &left.claim_hash, &right.claim_hash);
}
fn finishSource(state: *State) !void {
    if (state.phase == .building) {
        state.expected = state.pass;
        state.phase = .verifying_source;
    } else {
        if (!totalsEqual(state.expected, state.pass)) return error.InvalidCatalogRecord;
        state.phase = .verifying_candidate;
    }
    state.pass = .{};
    try state.setCursor("");
}
fn claimCount(claim: names.Claim) !u64 {
    const entry = try claim.entry();
    return @as(u64, @intFromBool(entry.active != null and !claim.reservation)) + @intFromBool(entry.pending != null);
}
fn ownerHash(key_value: names.Key, owner: names.Owner) ![32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly.relation-candidate.slot.v3");
    var key: [10]u8 = undefined;
    std.mem.writeInt(u64, key[0..8], key_value.namespace_id, .big);
    std.mem.writeInt(u16, key[8..10], @intCast(key_value.name.len), .big);
    hash.update(&key);
    hash.update(key_value.name);
    if (key_value.membership_table_id != 0) {
        var qualifier: [8]u8 = undefined;
        std.mem.writeInt(u64, &qualifier, key_value.membership_table_id, .big);
        hash.update(&qualifier);
    }
    hash.update(&(try owner.encode()));
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return digest;
}
fn claimHash(claim: names.Claim) ![32]u8 {
    const entry = try claim.entry();
    var sum: [32]u8 = @splat(0);
    if (!claim.reservation) if (entry.active) |owner| addClaimHash(&sum, try ownerHash(claim.key, owner));
    if (entry.pending) |owner| addClaimHash(&sum, try ownerHash(claim.key, owner));
    return sum;
}
fn subtractClaimHash(sum: *[32]u8, value: [32]u8) void {
    var borrow: u16 = 0;
    for (sum, value) |*byte, sub| {
        const amount = @as(u16, sub) + borrow;
        const prior: u16 = byte.*;
        byte.* = @truncate(prior + 256 - amount);
        borrow = @intFromBool(prior < amount);
    }
}
fn addClaimHash(sum: *[32]u8, value: [32]u8) void {
    var carry: u16 = 0;
    for (sum, value) |*byte, add| {
        carry += @as(u16, byte.*) + add;
        byte.* = @truncate(carry);
        carry >>= 8;
    }
}
fn appendSource(totals: *Totals, row: SourceRow) !void {
    totals.rows = std.math.add(u64, totals.rows, 1) catch return error.CatalogCommandTooLarge;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly.relation-candidate.source.v3");
    hash.update(&totals.source_hash);
    var numbers: [26]u8 = undefined;
    std.mem.writeInt(u16, numbers[0..2], @intCast(row.key.len), .big);
    std.mem.writeInt(u64, numbers[2..10], row.table_id, .big);
    std.mem.writeInt(u64, numbers[10..18], row.claims.len, .big);
    std.mem.writeInt(u64, numbers[18..26], row.pending_table_id orelse 0, .big);
    hash.update(&numbers);
    hash.update(row.key);
    for (row.claims) |claim| {
        totals.claims = std.math.add(u64, totals.claims, try claimCount(claim)) catch return error.CatalogCommandTooLarge;
        const digest = try claimHash(claim);
        hash.update(&digest);
        hash.update(&.{@intFromBool(claim.reservation)});
        hash.update(&(try (try claim.entry()).encode()));
        addClaimHash(&totals.claim_hash, digest);
    }
    hash.final(&totals.source_hash);
}

const TestSource = struct {
    rows: []const SourceRow,
    pub fn nextAfter(self: *@This(), cursor: []const u8) !?SourceRow {
        for (self.rows) |row| if (std.mem.order(u8, cursor, row.key) == .lt) return row;
        return null;
    }
};
const TestCandidates = struct {
    rows: []const CandidateRow,
    pub fn nextAfter(self: *@This(), cursor: []const u8) !?CandidateRow {
        for (self.rows) |row| if (std.mem.order(u8, cursor, row.key) == .lt) return row;
        return null;
    }
};
const test_epoch: Epoch = .{ .incarnation = @splat(1), .revision = 17 };
const test_owner: names.Owner = .{ .table_id = 7, .schema_version = 3, .schema_digest = @splat(2), .kind = .table };
const test_claims = [_]names.Claim{.{ .key = .{ .namespace_id = 5, .name = "orders" }, .owner = test_owner }};
const test_rows = [_]SourceRow{.{ .key = "table:7", .table_id = 7, .claims = &test_claims }};

fn seedLiveRootForTest(txn: *TestTxn, claims: []const names.Claim, job_id: [16]u8, epoch: Epoch) !State {
    var ready = try State.init(41, job_id, epoch);
    ready.phase = .ready;
    if (claims.len != 0) try appendSource(&ready.expected, .{ .key = "table:7", .table_id = 7, .pending_table_id = 8, .claims = claims });
    var buf: [max_cursor_bytes]u8 = undefined;
    for (claims) |claim| try txn.put(try candidateKey(&buf, &ready, claim.key), &(try (try claim.entry()).encode()));
    try txn.put(try jobKey(&buf, 41), &(try ready.encode()));
    var revision: [8]u8 = undefined;
    std.mem.writeInt(u64, &revision, epoch.revision, .big);
    try txn.put(try sourceKey(&buf, 41), &revision);
    return ready;
}
fn verifyLiveRootForTest(txn: *TestTxn, epoch: Epoch) !void {
    var verifier = try LiveVerifier(TestTxn).init(txn, 41, epoch);
    var complete = try Verifier(TestTxn).init(txn, 41);
    var entries = txn.values.iterator();
    while (entries.next()) |entry| {
        try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
        try complete.feed(entry.key_ptr.*, entry.value_ptr.*);
    }
    try verifier.finish();
    try complete.finish();
}
const CountedLiveTxn = struct {
    base: *TestTxn,
    reads: usize = 0,
    writes: usize = 0,
    pub fn get(self: *@This(), key: []const u8) ![]const u8 {
        self.reads += 1;
        return self.base.get(key);
    }
    pub fn put(self: *@This(), key: []const u8, bytes: []const u8) !void {
        self.writes += 1;
        try self.base.put(key, bytes);
    }
    pub fn delete(self: *@This(), key: []const u8) !void {
        self.writes += 1;
        try self.base.delete(key);
    }
};

test "relation occupancy coverage headers preserve legacy cuts and reject implicit promotion" {
    const legacy = try State.init(41, try nextJobId(null), test_epoch);
    const legacy_bytes = try legacy.encode();
    try std.testing.expect(std.mem.startsWith(u8, &legacy_bytes, "AFRC04"));
    const decoded_legacy = try State.decode(&legacy_bytes);
    try std.testing.expectEqual(Coverage.relations, decoded_legacy.coverage);
    try std.testing.expectEqualSlices(u8, &legacy_bytes, &(try decoded_legacy.encode()));
    var covered = try State.initWithCoverage(41, legacy.job_id, test_epoch, .constraint_names);
    const covered_bytes = try covered.encode();
    try std.testing.expect(std.mem.startsWith(u8, &covered_bytes, "AFRC05"));
    try std.testing.expectEqualSlices(u8, legacy_bytes[6..], covered_bytes[6..]);
    const decoded = try State.decode(&covered_bytes);
    try std.testing.expectEqual(Coverage.constraint_names, decoded.coverage);
    try std.testing.expectEqualSlices(u8, &covered_bytes, &(try decoded.encode()));
    var unknown = covered_bytes;
    @memcpy(unknown[0..6], "AFRC06");
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(&unknown));
    covered.phase = .ready;
    const root = try LiveRoot.initial(covered);
    try std.testing.expectEqual(Coverage.constraint_names, root.coverage);
    const root_bytes = try root.encode();
    try std.testing.expect(std.mem.startsWith(u8, &root_bytes, "AFRL02"));
    try std.testing.expectEqual(Coverage.constraint_names, (try LiveRoot.decode(&root_bytes)).coverage);
    try std.testing.expectEqualSlices(u8, &root_bytes, &(try (try LiveRoot.decode(&root_bytes)).encode()));
    var old_root = root;
    old_root.coverage = .relations;
    const old_root_bytes = try old_root.encode();
    try std.testing.expect(std.mem.startsWith(u8, &old_root_bytes, "AFRL01"));
    try std.testing.expectEqualSlices(u8, old_root_bytes[6..], root_bytes[6..]);
    try std.testing.expectEqual(Coverage.relations, (try LiveRoot.decode(&old_root_bytes)).coverage);
    var retired: Retirement = .{ .generation = root.generation, .coverage = .constraint_names };
    var key = test_claims[0].key;
    key.membership_table_id = 7;
    const cursor = try candidateGenerationKey(&retired.cursor_bytes, retired.generation, key);
    retired.cursor_len = @intCast(cursor.len);
    const retired_bytes = try retired.encode();
    try std.testing.expect(std.mem.startsWith(u8, &retired_bytes, "AFRT02"));
    const retired_copy = try Retirement.decode(&retired_bytes);
    try std.testing.expectEqual(Coverage.constraint_names, retired_copy.coverage);
    try std.testing.expectEqualSlices(u8, &retired_bytes, &(try retired_copy.encode()));
    retired.coverage = .relations;
    try std.testing.expectError(error.InvalidCatalogRecord, retired.encode());
}

test "relation occupancy header changes cannot promote an independently sealed legacy generation" {
    var txn = TestTxn.init();
    defer txn.deinit();
    const ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(null), test_epoch);
    var root = try publishVerifiedRoot(&txn, ready, test_epoch, null);
    root.coverage = .constraint_names;
    var buf: [128]u8 = undefined;
    try txn.put(try liveKey(&buf, 41), &(try root.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, Verifier(TestTxn).init(&txn, 41));
    root.coverage = .relations;
    try txn.put(try liveKey(&buf, 41), &(try root.encode()));
    var promoted = ready;
    promoted.coverage = .constraint_names;
    try txn.put(try jobKey(&buf, 41), &(try promoted.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, Verifier(TestTxn).init(&txn, 41));
}

test "relation occupancy job replacement retains retirement coverage and rejects downgrade before writes" {
    var txn = TestTxn.init();
    defer txn.deinit();
    const first = try State.initWithCoverage(41, try nextJobId(null), test_epoch, .constraint_names);
    try start(&txn, &first, test_epoch, null);
    const next = try State.initWithCoverage(41, try nextJobId(&first), test_epoch, .constraint_names);
    const before = try first.encode();
    var downgrade = next;
    downgrade.coverage = .relations;
    const count = txn.values.count();
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &downgrade, test_epoch, &before));
    try std.testing.expectEqual(count, txn.values.count());
    try start(&txn, &next, test_epoch, &before);
    var buf: [128]u8 = undefined;
    const retirement = try Retirement.decode(try txn.get(try retirementKey(&buf, Generation.of(&first))));
    try std.testing.expectEqual(Coverage.constraint_names, retirement.coverage);
    try std.testing.expect(retirement.generation.eql(Generation.of(&first)));
}

test "relation candidate typed membership codec preserves exact-name prefixes but legacy seals reject it" {
    var txn = TestTxn.init();
    defer txn.deinit();
    const ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(null), test_epoch);
    const root = try publishVerifiedRoot(&txn, ready, test_epoch, null);
    var key = test_claims[0].key;
    key.membership_table_id = 7;
    var ordinary_buf: [max_cursor_bytes]u8 = undefined;
    const ordinary = try candidateGenerationKey(&ordinary_buf, root.generation, test_claims[0].key);
    var member_buf: [max_cursor_bytes]u8 = undefined;
    const member = try candidateGenerationKey(&member_buf, root.generation, key);
    try std.testing.expectEqual(ordinary.len + 8, member.len);
    try std.testing.expect(std.mem.startsWith(u8, member, ordinary));
    const decoded = try decodeTypedCandidateGenerationKey(member, root.generation);
    try std.testing.expectEqualStrings(key.name, decoded.name);
    try std.testing.expectEqual(key.membership_table_id, decoded.membership_table_id);
    try std.testing.expectError(error.InvalidCatalogRecord, logicalCandidateKey(member, root.generation));
    var store = (try LiveStore(TestTxn).open(&txn, 41)).?;
    try std.testing.expectError(error.CatalogOccupancyNotReady, store.getEntry(key));
    // An absent extended key under a relation-only root is not a free name.
    try std.testing.expect((try store.getEntry(test_claims[0].key)) != null);
    var owner = test_owner;
    owner.kind = .constraint_name;
    const entry = try (try (names.Claim{ .key = key, .owner = owner }).entry()).encode();
    var verifier = try LiveVerifier(TestTxn).init(&txn, 41, test_epoch);
    try std.testing.expectError(error.InvalidCatalogRecord, verifier.feed(member, &entry));
    var complete = try Verifier(TestTxn).init(&txn, 41);
    try std.testing.expectError(error.InvalidCatalogRecord, complete.feed(member, &entry));
    @memset(member_buf[ordinary.len..member.len], 0);
    try std.testing.expectError(error.InvalidCatalogRecord, decodeTypedCandidateGenerationKey(member_buf[0..member.len], root.generation));
}

test "relation occupancy source verification, live retirement and replay preserve relation names" {
    try exerciseOccupancyLifecycle(std.testing.allocator);
}

test "relation occupancy lifecycle unwinds preparation and replay allocation faults" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, exerciseOccupancyLifecycle, .{});
}

fn exerciseOccupancyLifecycle(a: A) !void {
    var txn = TestTxn.init();
    defer txn.deinit();
    var owner = test_owner;
    owner.kind = .constraint_name;
    const claims = [_]names.Claim{ test_claims[0], .{
        .key = .{ .namespace_id = 5, .name = "orders", .membership_table_id = 7 },
        .owner = owner,
    } };
    const rows = [_]SourceRow{.{ .key = "table:7", .table_id = 7, .claims = &claims }};
    var source: TestSource = .{ .rows = &rows };
    const legacy = try State.init(41, try nextJobId(null), test_epoch);
    if (Page.prepareSource(a, legacy, test_epoch, &source)) |page| {
        var unexpected = page;
        unexpected.deinit();
        return error.TestExpectedError;
    } else |err| {
        if (err == error.OutOfMemory) return err;
        try std.testing.expect(err == error.CatalogOccupancyNotReady);
    }
    const initial = try State.initWithCoverage(41, legacy.job_id, test_epoch, .constraint_names);
    for (0..test_epoch.revision) |_| try advanceSource(&txn, 41);
    try start(&txn, &initial, test_epoch, null);
    var build = try Page.prepareSource(a, initial, test_epoch, &source);
    defer build.deinit();
    try build.apply(&txn, test_epoch);
    var verify = try Page.prepareSource(a, build.after, test_epoch, &source);
    defer verify.deinit();
    try verify.apply(&txn, test_epoch);
    var key_buffers: [2][max_cursor_bytes]u8 = undefined;
    var values: [2][names.Entry.encoded_len]u8 = undefined;
    var candidates: [2]CandidateRow = undefined;
    for (claims, 0..) |claim, i| {
        values[i] = try (try claim.entry()).encode();
        candidates[i] = .{ .key = try candidateKey(&key_buffers[i], &initial, claim.key), .value = &values[i] };
    }
    var candidate_source: TestCandidates = .{ .rows = &candidates };
    try std.testing.expectError(error.InvalidCatalogRecord, classify(candidates[1].key));
    var ready = try Page.prepareCandidate(a, verify.after, test_epoch, &candidate_source);
    defer ready.deinit();
    try ready.apply(&txn, test_epoch);
    const root = try publishVerifiedRoot(&txn, ready.after, test_epoch, null);
    const structural = (try classifyStructure(candidates[1].key)).?;
    try std.testing.expectEqual(RecordKind.candidate, structural.kind);
    try std.testing.expectEqual(@as(u64, 7), (try logicalLiveCandidateKey(candidates[1].key, root)).membership_table_id);
    try std.testing.expectEqual(@as(u64, 7), (try logicalJobCandidateKey(candidates[1].key, ready.after)).membership_table_id);
    var legacy_root = root;
    legacy_root.coverage = .relations;
    try std.testing.expectError(error.InvalidCatalogRecord, logicalLiveCandidateKey(candidates[1].key, legacy_root));
    try std.testing.expectEqual(@as(u64, 2), root.claims);
    try verifyLiveRootForTest(&txn, test_epoch);
    var before = TestTxn.init();
    defer before.deinit();
    var entries = txn.values.iterator();
    while (entries.next()) |entry| try before.put(entry.key_ptr.*, entry.value_ptr.*);
    var live = (try LiveStore(TestTxn).open(&txn, 41)).?;
    try std.testing.expectEqual(names.Kind.constraint_name, (try live.getClaim(claims[1].key)).?.kind);
    var plan = try names.Plan.init(a, &claims, &test_claims);
    defer plan.deinit();
    var epoch = test_epoch;
    epoch.revision += 1;
    try advanceSource(&txn, 41);
    try live.apply(&plan, epoch);
    try std.testing.expect((try live.getClaim(claims[1].key)) == null);
    try std.testing.expect((try live.getClaim(test_claims[0].key)) != null);
    try verifyLiveRootForTest(&txn, epoch);
    var replay = try ReplayVerifier(TestTxn, TestTxn).init(a, &before, &txn, 41);
    defer replay.deinit();
    var buf: [max_cursor_bytes]u8 = undefined;
    try replay.feed(try candidateKey(&buf, &ready.after, claims[1].key));
    try replay.feed(try sourceKey(&buf, 41));
    try replay.feed(try liveKey(&buf, 41));
    try replay.finish();
}

test "relation occupancy name probes bound seeks independently of shared memberships" {
    var txn = TestTxn.init();
    defer txn.deinit();
    var ready = try State.initWithCoverage(41, try nextJobId(null), test_epoch, .constraint_names);
    const generation = Generation.of(&ready);
    const Put = struct {
        fn owner(base: *TestTxn, gen: Generation, key: names.Key, value: names.Owner, root: *LiveRoot) !void {
            var buf: [max_cursor_bytes]u8 = undefined;
            const entry: names.Entry = if (value.phase == .reserved) .{ .pending = value } else .{ .active = value };
            try key.validateEntry(entry);
            try base.put(try candidateGenerationKey(&buf, gen, key), &(try entry.encode()));
            root.claims += 1;
            addClaimHash(&root.claim_hash, try ownerHash(key, value));
        }
    };
    var root: LiveRoot = .{ .generation = generation, .coverage = .constraint_names, .epoch = test_epoch, .claims = 0, .claim_hash = @splat(0) };
    try Put.owner(&txn, generation, .{ .namespace_id = 5, .name = "shared" }, test_owner, &root);
    try Put.owner(&txn, generation, .{ .namespace_id = 5, .name = "relation_only" }, test_owner, &root);
    for (100..1100) |id| {
        var owner = test_owner;
        owner.kind = .constraint_name;
        owner.table_id = @intCast(id);
        try Put.owner(&txn, generation, .{ .namespace_id = 5, .name = "shared", .membership_table_id = owner.table_id }, owner, &root);
    }
    var pending = test_owner;
    pending.kind = .constraint_name;
    pending.phase = .reserved;
    pending.publication_id = @splat(9);
    try Put.owner(&txn, generation, .{ .namespace_id = 5, .name = "pending", .membership_table_id = pending.table_id }, pending, &root);
    var buf: [max_cursor_bytes]u8 = undefined;
    ready.phase = .ready;
    ready.expected.claims = root.claims;
    ready.expected.claim_hash = root.claim_hash;
    try txn.put(try jobKey(&buf, 41), &(try ready.encode()));
    try txn.put(try rootKey(&buf, 41), &(try generation.encode()));
    try txn.put(try liveKey(&buf, 41), &(try root.encode()));
    for (0..test_epoch.revision) |_| try advanceSource(&txn, 41);
    try verifyLiveRootForTest(&txn, test_epoch);
    var live = (try LiveStore(TestTxn).open(&txn, 41)).?;
    const cases = [_]struct { namespace: u64 = 5, label: []const u8, relations: bool, expected: bool }{
        .{ .label = "shared", .relations = true, .expected = true },
        .{ .label = "shared", .relations = false, .expected = true },
        .{ .label = "relation_only", .relations = true, .expected = true },
        .{ .label = "relation_only", .relations = false, .expected = false },
        .{ .label = "pending", .relations = false, .expected = true },
        .{ .label = "missing", .relations = false, .expected = false },
        .{ .namespace = 6, .label = "shared", .relations = true, .expected = false },
    };
    for (cases) |case| {
        txn.cursor_seeks = 0;
        txn.cursor_nexts = 0;
        try std.testing.expectEqual(case.expected, try live.nameOccupied(case.namespace, case.label, case.relations));
        try std.testing.expectEqual(@as(usize, 1), txn.cursor_seeks);
        try std.testing.expect(txn.cursor_nexts <= 1);
    }
    live.root.coverage = .relations;
    txn.cursor_seeks = 0;
    try std.testing.expectError(error.CatalogOccupancyNotReady, live.nameOccupied(5, "missing", false));
    try std.testing.expectEqual(@as(usize, 0), txn.cursor_seeks);
}

test "relation occupancy garbage and authenticated replay retain retired coverage" {
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    var owner = test_owner;
    owner.kind = .constraint_name;
    const claim: names.Claim = .{
        .key = .{ .namespace_id = 5, .name = "orders_check", .membership_table_id = 7 },
        .owner = owner,
    };
    var prior = try seedLiveRootForTest(&txn, &.{claim}, try nextJobId(null), test_epoch);
    prior.coverage = .constraint_names;
    var buf: [max_cursor_bytes]u8 = undefined;
    try txn.put(try jobKey(&buf, 41), &(try prior.encode()));
    const next = try State.initWithCoverage(41, try nextJobId(&prior), test_epoch, .constraint_names);
    try start(&txn, &next, test_epoch, &(try prior.encode()));
    var key_buf: [max_cursor_bytes]u8 = undefined;
    const candidate = try candidateKey(&key_buf, &prior, claim.key);
    const value = try (try claim.entry()).encode();
    const rows = [_]CandidateRow{.{ .key = candidate, .value = &value }};
    var source: TestCandidates = .{ .rows = &rows };
    const retirement: Retirement = .{ .generation = Generation.of(&prior), .coverage = .constraint_names };
    var legacy = retirement;
    legacy.coverage = .relations;
    try std.testing.expectError(error.InvalidCatalogRecord, GarbagePage.prepare(a, legacy, &source));
    var garbage = try GarbagePage.prepare(a, retirement, &source);
    defer garbage.deinit();
    var before = TestTxn.init();
    defer before.deinit();
    var entries = txn.values.iterator();
    var verifier = try Verifier(TestTxn).init(&txn, 41);
    while (entries.next()) |entry| {
        try before.put(entry.key_ptr.*, entry.value_ptr.*);
        try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
    }
    try verifier.finish();
    try std.testing.expect(try garbage.apply(&txn));
    try std.testing.expectError(error.NotFound, txn.get(candidate));
    var replay = try ReplayVerifier(TestTxn, TestTxn).init(a, &before, &txn, 41);
    defer replay.deinit();
    try replay.feed(candidate);
    try replay.feed(try retirementKey(&buf, retirement.generation));
    try replay.finish();
}

test "relation replay rejects same-generation coverage promotion before accepting deltas" {
    var before = TestTxn.init();
    defer before.deinit();
    var after = TestTxn.init();
    defer after.deinit();
    const prior = try State.init(41, try nextJobId(null), test_epoch);
    var promoted = prior;
    promoted.coverage = .constraint_names;
    var buf: [128]u8 = undefined;
    const key = try jobKey(&buf, 41);
    try before.put(key, &(try prior.encode()));
    try after.put(key, &(try promoted.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, &before, &after, 41));
}

test "relation replay rejects unchanged typed entries hidden under legacy coverage" {
    var before = TestTxn.init();
    defer before.deinit();
    var after = TestTxn.init();
    defer after.deinit();
    var owner = test_owner;
    owner.kind = .constraint_name;
    const claim: names.Claim = .{
        .key = .{ .namespace_id = 5, .name = "orders_check", .membership_table_id = 7 },
        .owner = owner,
    };
    const legacy = try seedLiveRootForTest(&before, &.{claim}, try nextJobId(null), test_epoch);
    var entries = before.values.iterator();
    while (entries.next()) |entry| try after.put(entry.key_ptr.*, entry.value_ptr.*);
    var replay = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, &before, &after, 41);
    defer replay.deinit();
    var buf: [max_cursor_bytes]u8 = undefined;
    try std.testing.expectError(error.InvalidCatalogRecord, replay.feed(try candidateKey(&buf, &legacy, claim.key)));
}

test "relation live root publishes by constant point CAS and rejects noncanonical manifests" {
    var txn = TestTxn.init();
    defer txn.deinit();
    try std.testing.expect((try LiveStore(TestTxn).open(&txn, 41)) == null);
    const ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(null), test_epoch);
    try std.testing.expect((try LiveStore(TestTxn).open(&txn, 41)) == null);
    var buf: [128]u8 = undefined;
    for (0..1000) |index| try txn.put(try std.fmt.bufPrint(&buf, "unrelated-terminal-history:{d}", .{index}), "not a plan");
    var counted: CountedLiveTxn = .{ .base = &txn };
    const root = try publishVerifiedRoot(&counted, ready, test_epoch, null);
    try std.testing.expectEqual(@as(usize, 4), counted.reads);
    try std.testing.expectEqual(@as(usize, 2), counted.writes);
    try std.testing.expectEqual(@as(usize, 0), txn.cursor_seeks);
    try std.testing.expectEqual(@as(usize, 0), txn.cursor_nexts);
    const encoded = try root.encode();
    try std.testing.expect(std.meta.eql(root, try LiveRoot.decode(&encoded)));
    for (0..encoded.len) |len| try std.testing.expectError(error.InvalidCatalogRecord, LiveRoot.decode(encoded[0..len]));
    var extra: [LiveRoot.encoded_len + 1]u8 = @splat(0);
    @memcpy(extra[0..encoded.len], &encoded);
    try std.testing.expectError(error.InvalidCatalogRecord, LiveRoot.decode(&extra));
    var bad = root;
    bad.sequence = 0;
    try std.testing.expectError(error.InvalidCatalogRecord, bad.encode());
    try std.testing.expect(std.meta.eql(root, try publishVerifiedRoot(&counted, ready, test_epoch, root)));
    try std.testing.expectEqual(@as(usize, 2), counted.writes);
    try std.testing.expectError(error.CatalogGenerationChanged, publishVerifiedRoot(&counted, ready, test_epoch, null));
    var wrong = root;
    wrong.sequence += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, publishVerifiedRoot(&counted, ready, test_epoch, wrong));
    var forged = ready;
    forged.expected.source_hash[0] ^= 1;
    try std.testing.expectError(error.CatalogGenerationChanged, publishVerifiedRoot(&counted, forged, test_epoch, root));
    try std.testing.expectEqual(@as(usize, 2), counted.writes);
    try verifyLiveRootForTest(&txn, test_epoch);
    try txn.delete(try liveKey(&buf, 41));
    try std.testing.expectError(error.InvalidCatalogRecord, LiveStore(TestTxn).open(&txn, 41));
}

test "relation live root mutations retain pending owners and update exact integrity in affected-name work" {
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    var reserved = try names.TableCut.initSuccessor(a, .{ .namespace_id = 5, .table_id = 7, .name = "orders", .schema_json = "{\"version\":3,\"relational_indexes\":[{\"name\":\"old_idx\"}]}" }, .{ .namespace_id = 5, .table_id = 8, .name = "orders", .schema_json = "{\"version\":4,\"relational_indexes\":[{\"name\":\"new_idx\"}]}", .phase = .reserved, .publication_id = @splat(9) });
    defer reserved.deinit();
    var published = try names.TableCut.init(a, .{ .namespace_id = 5, .table_id = 8, .name = "orders", .schema_json = "{\"version\":4,\"relational_indexes\":[{\"name\":\"new_idx\"}]}" });
    defer published.deinit();
    const ready = try seedLiveRootForTest(&txn, reserved.claims, try nextJobId(null), test_epoch);
    _ = try publishVerifiedRoot(&txn, ready, test_epoch, null);
    var counted: CountedLiveTxn = .{ .base = &txn };
    var store = (try LiveStore(CountedLiveTxn).open(&counted, 41)).?;
    var stale = store;
    try std.testing.expectEqual(@as(u64, 7), (try store.getClaim(.{ .namespace_id = 5, .name = "orders" })).?.table_id);
    try std.testing.expect((try store.getClaim(.{ .namespace_id = 5, .name = "new_idx" })) == null);
    try std.testing.expectEqual(@as(u64, 8), (try store.getEntry(.{ .namespace_id = 5, .name = "new_idx" })).?.pending.?.table_id);
    try verifyLiveRootForTest(&txn, test_epoch);
    var plan = try names.Plan.init(a, reserved.claims, published.claims);
    defer plan.deinit();
    try std.testing.expectError(error.InvalidCatalogRecord, store.root.updated(&plan, test_epoch));
    var epoch = test_epoch;
    epoch.revision += 1;
    try advanceSource(&txn, 41);
    const reads = counted.reads;
    const writes = counted.writes;
    try store.apply(&plan, epoch);
    try std.testing.expectEqual(@as(usize, 3 + 3), counted.reads - reads);
    try std.testing.expectEqual(@as(usize, 4), counted.writes - writes);
    try std.testing.expectEqual(@as(u64, 2), store.root.sequence);
    try std.testing.expectEqual(@as(u64, 2), store.root.claims);
    try std.testing.expectEqual(@as(u64, 8), (try store.getClaim(.{ .namespace_id = 5, .name = "orders" })).?.table_id);
    try std.testing.expect((try store.getEntry(.{ .namespace_id = 5, .name = "old_idx" })) == null);
    try std.testing.expect((try store.getEntry(.{ .namespace_id = 5, .name = "orders" })).?.pending == null);
    try verifyLiveRootForTest(&txn, epoch);
    const work = try Work.read(&txn, 41, epoch);
    try std.testing.expect(work.published_epoch.?.eql(epoch));
    try std.testing.expectEqual(store.root.coverage, work.published_coverage.?);
    try std.testing.expect(!work.current.?.epoch.eql(epoch));
    const before = store.root;
    const committed_writes = counted.writes;
    try std.testing.expectError(error.CatalogGenerationChanged, stale.apply(&plan, epoch));
    try std.testing.expectEqual(committed_writes, counted.writes);
    var unchanged = try names.Plan.init(a, published.claims, published.claims);
    defer unchanged.deinit();
    try store.apply(&unchanged, epoch);
    try std.testing.expect(std.meta.eql(before, store.root));
    try std.testing.expectEqual(committed_writes, counted.writes);
    var exhausted = store.root;
    exhausted.sequence = std.math.maxInt(u64);
    var remove = try names.Plan.init(a, published.claims, &.{});
    defer remove.deinit();
    var next_epoch = epoch;
    next_epoch.revision += 1;
    try std.testing.expectError(error.CatalogGenerationExhausted, exhausted.updated(&remove, next_epoch));
    try advanceSource(&txn, 41);
    try store.apply(&remove, next_epoch);
    try std.testing.expectEqual(@as(u64, 0), store.root.claims);
    try verifyLiveRootForTest(&txn, next_epoch);
}

test "relation live root swap fences old writers and keeps old GC root-protected until publication" {
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(null), test_epoch);
    const old = try publishVerifiedRoot(&txn, ready, test_epoch, null);
    var store = (try LiveStore(TestTxn).open(&txn, 41)).?;
    var stale = store;
    const next_ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(&ready), test_epoch);
    const retirement = Retirement.init(old.generation);
    var buf: [max_cursor_bytes]u8 = undefined;
    try txn.put(try retirementKey(&buf, old.generation), &(try retirement.encode()));
    const old_key = try candidateKey(&buf, &ready, test_claims[0].key);
    const rows = [_]CandidateRow{.{ .key = old_key, .value = try txn.get(old_key) }};
    var source: TestCandidates = .{ .rows = &rows };
    var garbage = try GarbagePage.prepare(a, retirement, &source);
    defer garbage.deinit();
    try std.testing.expectError(error.CatalogGenerationChanged, garbage.apply(&txn));
    const root = try publishVerifiedRoot(&txn, next_ready, test_epoch, old);
    try std.testing.expect(root.generation.eql(Generation.of(&next_ready)));
    try std.testing.expect(try garbage.apply(&txn));
    var unchanged = try names.Plan.init(a, &test_claims, &test_claims);
    defer unchanged.deinit();
    try std.testing.expectError(error.CatalogGenerationChanged, stale.apply(&unchanged, test_epoch));
    try std.testing.expectError(error.NotFound, txn.get(old_key));
    store = (try LiveStore(TestTxn).open(&txn, 41)).?;
    try std.testing.expectEqual(test_owner.table_id, (try store.getClaim(test_claims[0].key)).?.table_id);
    try verifyLiveRootForTest(&txn, test_epoch);
    // A count-preserving byte forgery still fails the independent root hash.
    var forged = test_owner;
    forged.schema_digest[0] ^= 1;
    try txn.put(try candidateKey(&buf, &next_ready, test_claims[0].key), &(try (names.Entry{ .active = forged }).encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, verifyLiveRootForTest(&txn, test_epoch));
}

test "relation live root publication and mutation unwind every allocation failure" {
    const Fault = struct {
        fn run(a: A) !void {
            var txn: TestTxn = .{ .arena = std.heap.ArenaAllocator.init(a) };
            defer txn.deinit();
            const ready = try seedLiveRootForTest(&txn, &test_claims, try nextJobId(null), test_epoch);
            _ = try publishVerifiedRoot(&txn, ready, test_epoch, null);
            var store = (try LiveStore(TestTxn).open(&txn, 41)).?;
            const renamed: names.Claim = .{ .key = .{ .namespace_id = 5, .name = "renamed" }, .owner = test_owner };
            var plan = try names.Plan.init(a, &test_claims, &.{renamed});
            defer plan.deinit();
            var epoch = test_epoch;
            epoch.revision += 1;
            try advanceSource(&txn, 41);
            // All error paths discard this transaction. The primitive never
            // commits a prefix of names separately from its integrity cut.
            try store.apply(&plan, epoch);
            try verifyLiveRootForTest(&txn, epoch);
        }
    };
    var no_resize = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Fault.run, .{});
}

test "relation live root replay verifies publication and exact mutable deltas without scanning" {
    const T = struct {
        fn copy(original: *TestTxn) !TestTxn {
            var result = TestTxn.init();
            errdefer result.deinit();
            var rows = original.values.iterator();
            while (rows.next()) |row| try result.put(row.key_ptr.*, row.value_ptr.*);
            return result;
        }
        fn check(before: *TestTxn, after: *TestTxn, keys: []const []const u8) !void {
            var replay = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, before, after, 41);
            defer replay.deinit();
            for (keys) |key| try replay.feed(key);
            try replay.finish();
        }
    };
    const a = std.testing.allocator;
    var sealed = TestTxn.init();
    defer sealed.deinit();
    const ready = try seedLiveRootForTest(&sealed, &test_claims, try nextJobId(null), test_epoch);
    var published = try T.copy(&sealed);
    defer published.deinit();
    const initial = try publishVerifiedRoot(&published, ready, test_epoch, null);
    var root_buf: [128]u8 = undefined;
    const root_key = try rootKey(&root_buf, 41);
    var live_buf: [128]u8 = undefined;
    const live_key = try liveKey(&live_buf, 41);
    try std.testing.expectEqual(RecordKind.live, (try classify(live_key)).?.kind);
    try std.testing.expectError(error.InvalidCatalogRecord, classify(live_key[0 .. live_key.len - 1]));
    try T.check(&sealed, &published, &.{ root_key, live_key });
    var changed = try T.copy(&published);
    defer changed.deinit();
    var store = (try LiveStore(TestTxn).open(&changed, 41)).?;
    const renamed: names.Claim = .{ .key = .{ .namespace_id = 5, .name = "renamed" }, .owner = test_owner };
    var plan = try names.Plan.init(a, &test_claims, &.{renamed});
    defer plan.deinit();
    var epoch = test_epoch;
    epoch.revision += 1;
    try advanceSource(&changed, 41);
    try store.apply(&plan, epoch);
    var source_buf: [128]u8 = undefined;
    const source_key = try sourceKey(&source_buf, 41);
    var old_buf: [max_cursor_bytes]u8 = undefined;
    const old_key = try candidateKey(&old_buf, &ready, test_claims[0].key);
    var next_buf: [max_cursor_bytes]u8 = undefined;
    const next_key = try candidateKey(&next_buf, &ready, renamed.key);
    try T.check(&published, &changed, &.{ source_key, old_key, next_key, live_key });
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(&published, &changed, &.{ source_key, old_key, live_key }));
    try std.testing.expectEqual(@as(usize, 0), changed.cursor_seeks);
    try std.testing.expectEqual(@as(usize, 0), changed.cursor_nexts);
    try verifyLiveRootForTest(&changed, epoch);
    // The initial root's immutable job seal must not be used for new bytes.
    try changed.put(live_key, &(try initial.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(&published, &changed, &.{ source_key, old_key, next_key, live_key }));
    try changed.put(live_key, &(try store.root.encode()));
    var forged = store.root;
    forged.sequence += 1;
    try changed.put(live_key, &(try forged.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(&published, &changed, &.{ source_key, old_key, next_key, live_key }));
    try changed.put(live_key, &(try store.root.encode()));
    try changed.delete(live_key);
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(&published, &changed, &.{ source_key, old_key, next_key, live_key }));
    // A producer cannot install a fabricated ready seal and publish it in the
    // same journal; root publication inherits previously verified candidates.
    var empty = TestTxn.init();
    defer empty.deinit();
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(&empty, &published, &.{ root_key, live_key, old_key }));
}

test "relation live root verification separates published totals from replacement and retired generations" {
    const T = struct {
        fn copy(original: *TestTxn) !TestTxn {
            var result = TestTxn.init();
            errdefer result.deinit();
            var rows = original.values.iterator();
            while (rows.next()) |row| try result.put(row.key_ptr.*, row.value_ptr.*);
            return result;
        }
        fn replay(before: *TestTxn, after: *TestTxn, keys: []const []const u8) !void {
            var verifier = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, before, after, 41);
            defer verifier.deinit();
            for (keys) |key| try verifier.feed(key);
            try verifier.finish();
        }
    };
    const a = std.testing.allocator;
    var initial = TestTxn.init();
    defer initial.deinit();
    const ready = try seedLiveRootForTest(&initial, &test_claims, try nextJobId(null), test_epoch);
    const root = try publishVerifiedRoot(&initial, ready, test_epoch, null);
    var building = try T.copy(&initial);
    defer building.deinit();
    const next = try State.init(41, try nextJobId(&ready), test_epoch);
    try start(&building, &next, test_epoch, &(try ready.encode()));
    var job_buf: [128]u8 = undefined;
    const job_key = try jobKey(&job_buf, 41);
    var retirement_buf: [128]u8 = undefined;
    const retirement_key = try retirementKey(&retirement_buf, root.generation);
    try T.replay(&initial, &building, &.{ job_key, retirement_key });
    try verifyLiveRootForTest(&building, test_epoch);
    const work = try Work.read(&building, 41, test_epoch);
    try std.testing.expectEqual(.building, work.current.?.phase);
    try std.testing.expect(work.published_epoch.?.eql(test_epoch));
    try std.testing.expectEqual(root.coverage, work.published_coverage.?);
    var source: TestSource = .{ .rows = &test_rows };
    var page = try Page.prepareSource(a, next, test_epoch, &source);
    defer page.deinit();
    try page.apply(&building, test_epoch);
    try verifyLiveRootForTest(&building, test_epoch);
    var key_buf: [max_cursor_bytes]u8 = undefined;
    const next_key = try candidateKey(&key_buf, &next, test_claims[0].key);
    var forged = test_owner;
    forged.schema_digest[0] ^= 1;
    try building.put(next_key, &(try (names.Entry{ .active = forged }).encode()));
    // The live root is intact; corruption belongs to the concurrent candidate.
    try std.testing.expectError(error.InvalidCatalogRecord, verifyLiveRootForTest(&building, test_epoch));
    try building.put(next_key, &(try (names.Entry{ .active = test_owner }).encode()));
    const next_ready = try seedLiveRootForTest(&building, &test_claims, next.job_id, test_epoch);
    var published = try T.copy(&building);
    defer published.deinit();
    _ = try publishVerifiedRoot(&published, next_ready, test_epoch, root);
    var root_buf: [128]u8 = undefined;
    var live_buf: [128]u8 = undefined;
    try T.replay(&building, &published, &.{ try rootKey(&root_buf, 41), try liveKey(&live_buf, 41) });
    try verifyLiveRootForTest(&published, test_epoch);
    var collected = try T.copy(&published);
    defer collected.deinit();
    var old_key_buf: [max_cursor_bytes]u8 = undefined;
    const old_key = try candidateKey(&old_key_buf, &ready, test_claims[0].key);
    try collected.delete(old_key);
    try collected.delete(retirement_key);
    try T.replay(&published, &collected, &.{ old_key, retirement_key });
    try verifyLiveRootForTest(&collected, test_epoch);
    var wrong = (try LiveStore(TestTxn).open(&collected, 41)).?.root;
    wrong.epoch.incarnation[0] ^= 1;
    try collected.put(try liveKey(&live_buf, 41), &(try wrong.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, Verifier(TestTxn).init(&collected, 41));
}

test "relation reconciliation binary state rejects unknown and noncanonical bytes" {
    const state = try State.init(41, @splat(3), test_epoch);
    const encoded = try state.encode();
    const decoded = try State.decode(&encoded);
    try std.testing.expectEqualSlices(u8, &encoded, &(try decoded.encode()));
    var bad = encoded;
    bad[0] = 'X';
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(&bad));
    bad = encoded;
    bad[6 + 8 + 16 + 16 + 8] = 99;
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(&bad));
    bad = encoded;
    bad[6 + 8 + 16 + 16 + 8 + 2 + 2] = 1;
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(&bad));
    bad = encoded;
    bad[6 + 8 + 16 + 16 + 8 + 1] = 99;
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(&bad));
    try std.testing.expectError(error.InvalidCatalogRecord, State.decode(encoded[0 .. encoded.len - 1]));
    try std.testing.expectError(error.InvalidCatalogRecord, State.init(0, @splat(3), test_epoch));
    try std.testing.expectError(error.InvalidCatalogRecord, State.init(41, @splat(0), test_epoch));
}

test "relation reconciliation permanent failure is fenced terminal and retains verifiable candidates" {
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try State.init(41, try nextJobId(null), test_epoch);
    try start(&txn, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = &test_rows };
    var page = try Page.prepareSource(a, initial, test_epoch, &source);
    defer page.deinit();
    try page.apply(&txn, test_epoch);
    const failure: FailurePlan = .{ .before = page.after, .reason = .name_conflict };
    var moved = test_epoch;
    moved.revision += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, failure.apply(&txn, moved));
    const stale: FailurePlan = .{ .before = initial, .reason = .name_conflict };
    try std.testing.expectError(error.CatalogGenerationChanged, stale.apply(&txn, test_epoch));
    const Fault = struct {
        base: *TestTxn,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.base.get(key);
        }
        pub fn put(_: *@This(), _: []const u8, _: []const u8) !void {
            return error.InjectedWriteFailure;
        }
    };
    var fault: Fault = .{ .base = &txn };
    try std.testing.expectError(error.InjectedWriteFailure, failure.apply(&fault, test_epoch));
    var buf: [128]u8 = undefined;
    const key = try jobKey(&buf, 41);
    try std.testing.expectEqualSlices(u8, &(try page.after.encode()), try txn.get(key));
    try failure.apply(&txn, test_epoch);
    const failed = try State.decode(try txn.get(key));
    var expected = page.after;
    expected.failure = .name_conflict;
    try std.testing.expect(std.meta.eql(expected, failed));
    try std.testing.expectError(error.CatalogGenerationChanged, failure.apply(&txn, test_epoch));
    try std.testing.expectError(error.CatalogGenerationChanged, Page.prepareSource(a, failed, test_epoch, &source));
    var verifier = try Verifier(TestTxn).init(&txn, 41);
    var entries = txn.values.iterator();
    while (entries.next()) |entry| try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
    try verifier.finish();
    var cleared = TestTxn.init();
    defer cleared.deinit();
    entries = txn.values.iterator();
    while (entries.next()) |entry| try cleared.put(entry.key_ptr.*, entry.value_ptr.*);
    try cleared.put(key, &(try page.after.encode()));
    {
        var replay = try ReplayVerifier(TestTxn, TestTxn).init(a, &cleared, &txn, 41);
        defer replay.deinit();
        try replay.feed(key);
        try replay.finish();
    }
    try std.testing.expectError(error.InvalidCatalogRecord, ReplayVerifier(TestTxn, TestTxn).init(a, &txn, &cleared, 41));
    const successor = try State.init(41, try nextJobId(&failed), moved);
    try start(&txn, &successor, moved, &(try failed.encode()));
    try std.testing.expectEqual(FailureReason.none, (try State.decode(try txn.get(key))).failure);
    for ([_]anyerror{ error.OutOfMemory, error.InputOutput, error.InvalidCatalogRecord, error.CatalogGenerationChanged }) |err|
        try std.testing.expect(FailureReason.fromError(err) == null);
    try std.testing.expectEqual(FailureReason.source_limit, FailureReason.fromError(error.CatalogCommandTooLarge).?);
}

test "relation reconciliation compound candidates retain active visibility and verify reserved successor bytes" {
    const a = std.testing.allocator;
    var cut = try names.TableCut.initSuccessor(a, .{ .namespace_id = 5, .table_id = 7, .name = "orders", .schema_json = "{\"version\":3}" }, .{ .namespace_id = 5, .table_id = 8, .name = "orders", .schema_json = "{\"version\":4,\"relational_indexes\":[{\"name\":\"new_idx\"}]}", .phase = .reserved, .publication_id = @splat(9) });
    defer cut.deinit();
    const claims = cut.claims;
    const successor = (try claims[0].entry()).pending.?;
    var writer = try names.Plan.init(a, &.{}, claims);
    defer writer.deinit();
    var partial = claims[0];
    partial.reservation = true;
    try std.testing.expectError(error.InvalidCatalogRecord, names.Plan.init(a, &.{}, &.{partial}));
    const rows = [_]SourceRow{.{ .key = "table:7", .table_id = 7, .pending_table_id = 8, .claims = claims }};
    var source: TestSource = .{ .rows = &rows };
    const initial = try State.init(41, try nextJobId(null), test_epoch);
    var txn = TestTxn.init();
    defer txn.deinit();
    try start(&txn, &initial, test_epoch, null);
    var build = try Page.prepareSource(a, initial, test_epoch, &source);
    defer build.deinit();
    try build.apply(&txn, test_epoch);
    var reader: CandidateStore(TestTxn) = .{ .txn = &txn, .state = &initial };
    try writer.verifyPublished(&reader);
    try std.testing.expect((try reader.getClaim(claims[0].key)).?.eql(claims[0].owner));
    try std.testing.expect((try reader.getEntry(claims[0].key)).?.pending.?.eql(successor));
    try std.testing.expect(try reader.getClaim(claims[1].key) == null);
    try std.testing.expect((try reader.getEntry(claims[1].key)).?.pending.?.eql(claims[1].owner));
    var verified = try Page.prepareSource(a, build.after, test_epoch, &source);
    defer verified.deinit();
    try verified.apply(&txn, test_epoch);
    var key_buffers: [2][max_cursor_bytes]u8 = undefined;
    var candidate_rows: [2]CandidateRow = undefined;
    for (claims, &key_buffers, &candidate_rows) |claim, *buffer, *row| {
        const key = try candidateKey(buffer, &initial, claim.key);
        row.* = .{ .key = key, .value = try txn.get(key) };
    }
    var candidates: TestCandidates = .{ .rows = &candidate_rows };
    var ready = try Page.prepareCandidate(a, verified.after, test_epoch, &candidates);
    defer ready.deinit();
    try ready.apply(&txn, test_epoch);
    try std.testing.expectEqual(Phase.ready, ready.after.phase);
    var verifier = try Verifier(TestTxn).init(&txn, 41);
    var entries = txn.values.iterator();
    while (entries.next()) |entry| try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
    try verifier.finish();
    var forged = try claims[0].entry();
    forged.pending.?.schema_digest[0] ^= 1;
    const forged_bytes = try forged.encode();
    candidate_rows[0].value = &forged_bytes;
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareCandidate(a, verified.after, test_epoch, &candidates));
    candidate_rows[0].value = try txn.get(candidate_rows[0].key);
    var invalid_rows = rows;
    invalid_rows[0].pending_table_id = null;
    var invalid_source: TestSource = .{ .rows = &invalid_rows };
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareSource(a, initial, test_epoch, &invalid_source));
    const Probe = struct {
        fn prepare(alloc: A, state: State, input: []const SourceRow) !void {
            var stream: TestSource = .{ .rows = input };
            var page = try Page.prepareSource(alloc, state, test_epoch, &stream);
            defer page.deinit();
        }
    };
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Probe.prepare, .{ initial, &rows });
    const replacement = try State.init(41, try nextJobId(&ready.after), test_epoch);
    try start(&txn, &replacement, test_epoch, &(try ready.after.encode()));
    var garbage = try GarbagePage.prepare(a, Retirement.init(Generation.of(&initial)), &candidates);
    defer garbage.deinit();
    try std.testing.expect(try garbage.apply(&txn));
    try std.testing.expect(try reader.getEntry(claims[0].key) == null);
    try std.testing.expect(try reader.getEntry(claims[1].key) == null);
}

test "relation reconciliation merges independent reservation sources within and across bounded pages" {
    const a = std.testing.allocator;
    var cut = try names.TableCut.initSuccessor(a, .{ .namespace_id = 5, .table_id = 7, .name = "orders", .schema_json = "{\"version\":3}" }, .{ .namespace_id = 5, .table_id = 8, .name = "orders", .schema_json = "{\"version\":4,\"relational_indexes\":[{\"name\":\"new_idx\"}]}", .phase = .reserved, .publication_id = @splat(9) });
    defer cut.deinit();
    const active = try names.Claim.fromEntry(cut.claims[0].key, .{ .active = cut.claims[0].owner });
    var reservations: [2]names.Claim = .{ cut.claims[0], cut.claims[1] };
    for (&reservations) |*claim| claim.reservation = true;
    const reservation_row: SourceRow = .{ .key = "z:restore", .table_id = 7, .pending_table_id = 8, .claims = &reservations };
    {
        var txn = TestTxn.init();
        defer txn.deinit();
        const state = try State.init(41, try nextJobId(null), test_epoch);
        try start(&txn, &state, test_epoch, null);
        var source: TestSource = .{ .rows = &.{reservation_row} };
        var page = try Page.prepareSource(a, state, test_epoch, &source);
        defer page.deinit();
        try std.testing.expectError(error.CatalogGenerationChanged, page.apply(&txn, test_epoch));
        var verifier = try Verifier(TestTxn).init(&txn, 41);
        var entries = txn.values.iterator();
        while (entries.next()) |entry| try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
        try verifier.finish(); // Failed predecessor validation wrote no names.
    }
    const Stream = struct {
        txn: *TestTxn,
        state: *const State,
        pub fn nextAfter(self: *@This(), after: []const u8) !?CandidateRow {
            var prefix_buf: [max_cursor_bytes]u8 = undefined;
            const prefix = try candidatePrefix(&prefix_buf, self.state);
            var cursor = try self.txn.openCursor();
            defer cursor.close();
            var row = try cursor.seekAtOrAfter(if (after.len == 0) prefix else after);
            if (row) |value| if (std.mem.eql(u8, value.key, after)) {
                row = try cursor.next();
            };
            if (row) |value| if (std.mem.startsWith(u8, value.key, prefix)) return value;
            return null;
        }
    };
    for ([_]usize{ 0, 63 }) |padding| {
        var rows: [65]SourceRow = undefined;
        var filler_keys: [63][32]u8 = undefined;
        var fillers: [63]names.Claim = undefined;
        rows[0] = .{ .key = "a:public", .table_id = 7, .claims = &.{active} };
        for (0..padding) |i| {
            const key = try std.fmt.bufPrint(&filler_keys[i], "b:{d:0>4}", .{i});
            fillers[i] = active;
            fillers[i].key.name = key;
            rows[i + 1] = .{ .key = key, .table_id = 7, .claims = fillers[i..][0..1] };
        }
        rows[padding + 1] = reservation_row;
        var source: TestSource = .{ .rows = rows[0 .. padding + 2] };
        var txn = TestTxn.init();
        defer txn.deinit();
        var state = try State.init(41, try nextJobId(null), test_epoch);
        try start(&txn, &state, test_epoch, null);
        while (state.phase == .building or state.phase == .verifying_source) {
            var prior = TestTxn.init();
            defer prior.deinit();
            var entries = txn.values.iterator();
            while (entries.next()) |entry| try prior.put(entry.key_ptr.*, entry.value_ptr.*);
            var page = try Page.prepareSource(a, state, test_epoch, &source);
            defer page.deinit();
            try page.apply(&txn, test_epoch);
            var replay = try ReplayVerifier(TestTxn, TestTxn).init(a, &prior, &txn, 41);
            defer replay.deinit();
            entries = txn.values.iterator();
            while (entries.next()) |entry| try replay.feed(entry.key_ptr.*);
            try replay.finish();
            state = page.after;
            var verifier = try Verifier(TestTxn).init(&txn, 41);
            entries = txn.values.iterator();
            while (entries.next()) |entry| try verifier.feed(entry.key_ptr.*, entry.value_ptr.*);
            try verifier.finish();
        }
        try std.testing.expectEqual(@as(u64, padding + 3), state.expected.claims);
        var stream: Stream = .{ .txn = &txn, .state = &state };
        while (state.phase == .verifying_candidate) {
            var page = try Page.prepareCandidate(a, state, test_epoch, &stream);
            defer page.deinit();
            try page.apply(&txn, test_epoch);
            state = page.after;
        }
        try std.testing.expectEqual(Phase.ready, state.phase);
        var reader: CandidateStore(TestTxn) = .{ .txn = &txn, .state = &state };
        try std.testing.expect((try reader.getClaim(active.key)).?.eql(active.owner));
        try std.testing.expect(try reader.getClaim(reservations[1].key) == null);
    }
    const Probe = struct {
        fn prepare(alloc: A, input: []const SourceRow) !void {
            var source: TestSource = .{ .rows = input };
            var page = try Page.prepareSource(alloc, try State.init(41, try nextJobId(null), test_epoch), test_epoch, &source);
            defer page.deinit();
        }
    };
    const rows = [_]SourceRow{ .{ .key = "a:public", .table_id = 7, .claims = &.{active} }, reservation_row };
    try std.testing.checkAllAllocationFailures(a, Probe.prepare, .{&rows});
    var stale = reservations;
    stale[0].owner.schema_digest[0] ^= 1;
    var invalid = rows;
    invalid[1].claims = &stale;
    try std.testing.expectError(error.CatalogGenerationChanged, Probe.prepare(a, &invalid));
    const duplicate = [_]SourceRow{ rows[0], reservation_row, .{ .key = "zz:duplicate", .table_id = 7, .pending_table_id = 8, .claims = &reservations } };
    try std.testing.expectError(error.CatalogAlreadyExists, Probe.prepare(a, &duplicate));
    var left: Totals = .{};
    var right: Totals = .{};
    try appendSource(&left, reservation_row);
    var changed = reservation_row;
    changed.claims = &stale;
    try appendSource(&right, changed);
    try std.testing.expectEqualSlices(u8, &left.claim_hash, &right.claim_hash);
    try std.testing.expect(!std.mem.eql(u8, &left.source_hash, &right.source_hash));
}

test "relation reconciliation requires source and independent candidate verification" {
    const a = std.testing.allocator;
    const state = try State.init(41, @splat(3), test_epoch);
    var source: TestSource = .{ .rows = &test_rows };
    var build = try Page.prepareSource(a, state, test_epoch, &source);
    defer build.deinit();
    try std.testing.expectEqual(Phase.verifying_source, build.after.phase);
    try std.testing.expectEqual(@as(u64, 1), build.after.expected.rows);
    var verified = try Page.prepareSource(a, build.after, test_epoch, &source);
    defer verified.deinit();
    try std.testing.expectEqual(Phase.verifying_candidate, verified.after.phase);
    var key_buf: [max_cursor_bytes]u8 = undefined;
    const key = try candidateKey(&key_buf, &state, test_claims[0].key);
    const owner = try (names.Entry{ .active = test_owner }).encode();
    const candidates = [_]CandidateRow{.{ .key = key, .value = &owner }};
    var candidate_source: TestCandidates = .{ .rows = &candidates };
    var ready = try Page.prepareCandidate(a, verified.after, test_epoch, &candidate_source);
    defer ready.deinit();
    try std.testing.expectEqual(Phase.ready, ready.after.phase);
    try std.testing.expectEqual(@as(usize, 0), ready.after.cursor().len);
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareSource(a, ready.after, test_epoch, &source));
    var missing_source: TestSource = .{ .rows = &.{} };
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareSource(a, build.after, test_epoch, &missing_source));
    var missing_candidates: TestCandidates = .{ .rows = &.{} };
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareCandidate(a, verified.after, test_epoch, &missing_candidates));
    var forged_owner = test_owner;
    forged_owner.schema_digest[0] ^= 1;
    const forged = try (names.Entry{ .active = forged_owner }).encode();
    const bad_rows = [_]CandidateRow{.{ .key = key, .value = &forged }};
    var bad_source: TestCandidates = .{ .rows = &bad_rows };
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareCandidate(a, verified.after, test_epoch, &bad_source));
    var wrong_group = state;
    wrong_group.group_id = 42;
    const bad_key = try candidateKey(&key_buf, &wrong_group, test_claims[0].key);
    const wrong_rows = [_]CandidateRow{.{ .key = bad_key, .value = &owner }};
    var wrong_source: TestCandidates = .{ .rows = &wrong_rows };
    try std.testing.expectError(error.InvalidCatalogRecord, Page.prepareCandidate(a, verified.after, test_epoch, &wrong_source));
}

test "relation reconciliation pages bound work and resume by lexical cursor" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const rows = try owned.alloc(SourceRow, max_tables_per_page + 1);
    for (rows, 0..) |*row, i| {
        const key = try std.fmt.allocPrint(owned, "table:{d:0>3}", .{i});
        const claims = try owned.alloc(names.Claim, 1);
        claims[0] = test_claims[0];
        claims[0].key.name = key;
        claims[0].owner.table_id = i + 1;
        row.* = .{ .key = key, .table_id = i + 1, .claims = claims };
    }
    var source: TestSource = .{ .rows = rows };
    const state = try State.init(41, @splat(3), test_epoch);
    var first = try Page.prepareSource(a, state, test_epoch, &source);
    defer first.deinit();
    try std.testing.expectEqual(Phase.building, first.after.phase);
    try std.testing.expectEqual(@as(u64, max_tables_per_page), first.after.pass.rows);
    try std.testing.expectEqualSlices(u8, rows[max_tables_per_page - 1].key, first.after.cursor());
    // Binary restart preserves the exact continuation point.
    const restarted = try State.decode(&(try first.after.encode()));
    var second = try Page.prepareSource(a, restarted, test_epoch, &source);
    defer second.deinit();
    try std.testing.expectEqual(@as(usize, 1), second.claims.len);
    try std.testing.expectEqual(Phase.verifying_source, second.after.phase);
    try std.testing.expectEqual(@as(u64, max_tables_per_page + 1), second.after.expected.rows);
    try std.testing.expectError(error.CatalogGenerationChanged, Page.prepareSource(a, state, .{ .incarnation = test_epoch.incarnation, .revision = 18 }, &source));
    try std.testing.expectError(error.CatalogGenerationChanged, Page.prepareSource(a, state, .{ .incarnation = @splat(4), .revision = test_epoch.revision }, &source));
}

test "relation reconciliation preparation unwinds allocation faults" {
    const T = struct {
        fn run(a: A) !void {
            const state = try State.init(41, @splat(3), test_epoch);
            var source: TestSource = .{ .rows = &test_rows };
            var page = try Page.prepareSource(a, state, test_epoch, &source);
            defer page.deinit();
            var verify = try Page.prepareSource(a, page.after, test_epoch, &source);
            defer verify.deinit();
            var buf: [max_cursor_bytes]u8 = undefined;
            const key = try candidateKey(&buf, &state, test_claims[0].key);
            const owner = try (names.Entry{ .active = test_owner }).encode();
            const rows = [_]CandidateRow{.{ .key = key, .value = &owner }};
            var candidates: TestCandidates = .{ .rows = &rows };
            var ready = try Page.prepareCandidate(a, verify.after, test_epoch, &candidates);
            defer ready.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, T.run, .{});
}

const TestTxn = struct {
    arena: std.heap.ArenaAllocator,
    values: std.StringHashMapUnmanaged([]const u8) = .empty,
    cursor_seeks: usize = 0,
    cursor_nexts: usize = 0,
    fn init() TestTxn {
        return .{ .arena = std.heap.ArenaAllocator.init(std.testing.allocator) };
    }
    fn deinit(self: *TestTxn) void {
        self.arena.deinit();
    }
    pub fn get(self: *TestTxn, key: []const u8) ![]const u8 {
        return self.values.get(key) orelse error.NotFound;
    }
    pub fn put(self: *TestTxn, key: []const u8, value: []const u8) !void {
        const a = self.arena.allocator();
        try self.values.put(a, try a.dupe(u8, key), try a.dupe(u8, value));
    }
    pub fn delete(self: *TestTxn, key: []const u8) !void {
        _ = self.values.remove(key);
    }
    pub fn hasPrefix(self: *TestTxn, prefix: []const u8) !bool {
        var keys = self.values.keyIterator();
        while (keys.next()) |key| if (std.mem.startsWith(u8, key.*, prefix)) return true;
        return false;
    }
    pub fn openCursor(self: *TestTxn) !Cursor {
        return .{ .txn = self };
    }
    const Cursor = struct {
        txn: *TestTxn,
        last: []const u8 = "",
        pub fn close(_: *@This()) void {}
        pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?CandidateRow {
            self.txn.cursor_seeks += 1;
            return self.find(key, false);
        }
        pub fn next(self: *@This()) !?CandidateRow {
            self.txn.cursor_nexts += 1;
            return self.find(self.last, true);
        }
        fn find(self: *@This(), key: []const u8, exclusive: bool) ?CandidateRow {
            var entries = self.txn.values.iterator();
            var best: ?CandidateRow = null;
            while (entries.next()) |entry| {
                const order = std.mem.order(u8, entry.key_ptr.*, key);
                if (order == .lt or (exclusive and order == .eq)) continue;
                if (best == null or std.mem.order(u8, entry.key_ptr.*, best.?.key) == .lt)
                    best = .{ .key = entry.key_ptr.*, .value = entry.value_ptr.* };
            }
            if (best) |entry| self.last = entry.key;
            return best;
        }
    };
};

test "relation reconciliation scheduler observation bounds backlog reads and skips the protected root" {
    var txn = TestTxn.init();
    defer txn.deinit();
    var buf: [128]u8 = undefined;
    const empty = try Work.read(&txn, 41, null);
    try std.testing.expect(empty.epoch == null and empty.current == null and empty.garbage == null);
    for (0..test_epoch.revision) |_| try advanceSource(&txn, 41);
    const current = try State.init(41, blk: {
        var id: [16]u8 = undefined;
        std.mem.writeInt(u128, &id, 129, .big);
        break :blk id;
    }, test_epoch);
    try txn.put(try jobKey(&buf, 41), &(try current.encode()));
    var protected: Generation = undefined;
    for (1..129) |i| {
        var id: [16]u8 = undefined;
        std.mem.writeInt(u128, &id, i, .big);
        const generation: Generation = .{ .group_id = 41, .job_id = id };
        if (i == 1) protected = generation;
        const retirement = Retirement.init(generation);
        try txn.put(try retirementKey(&buf, generation), &(try retirement.encode()));
    }
    try txn.put(try rootKey(&buf, 41), &(try protected.encode()));
    txn.cursor_seeks = 0;
    txn.cursor_nexts = 0;
    const work = try Work.read(&txn, 41, test_epoch);
    try std.testing.expectEqual(@as(u128, 2), std.mem.readInt(u128, &work.garbage.?.generation.job_id, .big));
    try std.testing.expect(std.meta.eql(current, work.current.?));
    try std.testing.expect(work.root.?.eql(protected));
    try std.testing.expectEqual(@as(usize, 1), txn.cursor_seeks);
    try std.testing.expectEqual(@as(usize, 1), txn.cursor_nexts);
    // The returned cut owns its bytes; later progress cannot alter it.
    try txn.delete(try retirementKey(&buf, work.garbage.?.generation));
    const next = try Work.read(&txn, 41, test_epoch);
    try std.testing.expectEqual(@as(u128, 3), std.mem.readInt(u128, &next.garbage.?.generation.job_id, .big));
    try std.testing.expectEqual(@as(u128, 2), std.mem.readInt(u128, &work.garbage.?.generation.job_id, .big));
    try std.testing.expectError(error.InvalidCatalogRecord, Work.read(&txn, 41, null));
    var moved = test_epoch;
    moved.revision += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, Work.read(&txn, 41, moved));
    // A syntactically valid retirement cannot smuggle another generation.
    try txn.put(try retirementKey(&buf, next.garbage.?.generation), &(try work.garbage.?.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, Work.read(&txn, 41, test_epoch));
}

test "relation reconciliation scheduler observation handles protected-only and orphaned retirement cuts" {
    var txn = TestTxn.init();
    defer txn.deinit();
    var buf: [128]u8 = undefined;
    for (0..test_epoch.revision) |_| try advanceSource(&txn, 41);
    const prior = try State.init(41, try nextJobId(null), test_epoch);
    const current = try State.init(41, try nextJobId(&prior), test_epoch);
    try txn.put(try jobKey(&buf, 41), &(try current.encode()));
    const protected = Generation.of(&prior);
    const retirement = Retirement.init(protected);
    try txn.put(try retirementKey(&buf, protected), &(try retirement.encode()));
    try txn.put(try rootKey(&buf, 41), &(try protected.encode()));
    // An adjacent group is not part of this job's backlog.
    const adjacent = Retirement.init(.{ .group_id = 42, .job_id = prior.job_id });
    try txn.put(try retirementKey(&buf, adjacent.generation), &(try adjacent.encode()));
    try std.testing.expect((try Work.read(&txn, 41, test_epoch)).garbage == null);
    try txn.delete(try rootKey(&buf, 41));
    try std.testing.expect((try Work.read(&txn, 41, test_epoch)).garbage.?.generation.eql(protected));
    try txn.delete(try jobKey(&buf, 41));
    try std.testing.expectError(error.InvalidCatalogRecord, Work.read(&txn, 41, test_epoch));
}

test "relation reconciliation seals only a transactionally verified candidate tail" {
    const a = std.testing.allocator;
    for ([_]usize{ 0, 1, max_tables_per_page }) |count| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var txn = TestTxn.init();
        defer txn.deinit();
        const initial = try State.init(41, @splat(3), test_epoch);
        try start(&txn, &initial, test_epoch, null);
        const claims = try owned.alloc(names.Claim, count);
        for (claims, 0..) |*claim, i| claim.* = .{
            .key = .{ .namespace_id = 5, .name = try std.fmt.allocPrint(owned, "row:{d:0>4}", .{i}) },
            .owner = test_owner,
        };
        const row: SourceRow = .{ .key = "table:7", .table_id = 7, .claims = claims };
        var source: TestSource = .{ .rows = if (count == 0) &.{} else &.{row} };
        var build = try Page.prepareSource(a, initial, test_epoch, &source);
        defer build.deinit();
        try build.apply(&txn, test_epoch);
        var verify = try Page.prepareSource(a, build.after, test_epoch, &source);
        defer verify.deinit();
        try verify.apply(&txn, test_epoch);
        const candidates = try owned.alloc(CandidateRow, count);
        for (claims, candidates) |claim, *candidate| {
            var buf: [max_cursor_bytes]u8 = undefined;
            const key = try candidateKey(&buf, &initial, claim.key);
            candidate.* = .{ .key = try owned.dupe(u8, key), .value = try txn.get(key) };
        }
        var candidate_source: TestCandidates = .{ .rows = candidates };
        var first_page = try Page.prepareCandidate(a, verify.after, test_epoch, &candidate_source);
        defer first_page.deinit();
        var final_page: ?Page = null;
        defer if (final_page) |*page| page.deinit();
        if (first_page.after.phase != .ready) {
            try first_page.apply(&txn, test_epoch);
            final_page = try Page.prepareCandidate(a, first_page.after, test_epoch, &candidate_source);
            try std.testing.expectEqual(@as(usize, 0), final_page.?.claims.len);
        }
        const page = if (final_page) |*value| value else &first_page;
        try std.testing.expectEqual(Phase.ready, page.after.phase);
        var key_buf: [max_cursor_bytes]u8 = undefined;
        const extra = try candidateKey(&key_buf, &initial, .{ .namespace_id = 5, .name = "late_extra" });
        try txn.put(extra, &(try (names.Entry{ .active = test_owner }).encode()));
        txn.cursor_seeks = 0;
        txn.cursor_nexts = 0;
        try std.testing.expectError(error.InvalidCatalogRecord, page.apply(&txn, test_epoch));
        try std.testing.expectEqual(@as(usize, 1), txn.cursor_seeks);
        try std.testing.expectEqual(@as(usize, if (count == 0) 0 else 1), txn.cursor_nexts);
        var job_buf: [128]u8 = undefined;
        try std.testing.expectEqualSlices(u8, &(try page.before.encode()), try txn.get(try jobKey(&job_buf, initial.group_id)));
        try txn.delete(extra);
        // Another generation must not be mistaken for a late candidate.
        const future = try State.init(41, try nextJobId(&initial), test_epoch);
        var future_buf: [max_cursor_bytes]u8 = undefined;
        try txn.put(try candidateKey(&future_buf, &future, test_claims[0].key), &(try (names.Entry{ .active = test_owner }).encode()));
        txn.cursor_seeks = 0;
        txn.cursor_nexts = 0;
        try page.apply(&txn, test_epoch);
        try std.testing.expectEqual(@as(usize, 1), txn.cursor_seeks);
        try std.testing.expectEqual(@as(usize, if (count == 0) 0 else 1), txn.cursor_nexts);
        try std.testing.expectEqualSlices(u8, &(try page.after.encode()), try txn.get(try jobKey(&job_buf, initial.group_id)));
    }
}

test "relation reconciliation fences replacement jobs and rejects reused candidates" {
    var txn = TestTxn.init();
    defer txn.deinit();
    const a = std.testing.allocator;
    const initial = try State.init(41, @splat(3), test_epoch);
    try start(&txn, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = &test_rows };
    var page = try Page.prepareSource(a, initial, test_epoch, &source);
    defer page.deinit();
    try page.apply(&txn, test_epoch);
    var active: names.Store(TestTxn) = .{ .txn = &txn, .alloc = a, .group_id = initial.group_id };
    try std.testing.expect((try active.getClaim(test_claims[0].key)) == null);
    const before = try page.after.encode();
    const next = try State.init(41, @splat(4), test_epoch);
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &next, test_epoch, null));
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &initial, test_epoch, &before));
    try start(&txn, &next, test_epoch, &before);
    try std.testing.expectError(error.CatalogGenerationChanged, page.apply(&txn, test_epoch));
    const next_encoded = try next.encode();
    // The retained high-water mark rejects older IDs even after replacement.
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &initial, test_epoch, &next_encoded));
    var old_candidates: CandidateStore(TestTxn) = .{ .txn = &txn, .state = &initial };
    try std.testing.expect(try old_candidates.getClaim(test_claims[0].key) != null);
    var new_candidates: CandidateStore(TestTxn) = .{ .txn = &txn, .state = &next };
    try std.testing.expect((try new_candidates.getClaim(test_claims[0].key)) == null);
    const future = try State.init(41, try nextJobId(&next), test_epoch);
    // A higher ID must also have an empty prefix: one native prefix seek,
    // rather than scanning all existing or abandoned candidate generations.
    var dirty_buf: [max_cursor_bytes]u8 = undefined;
    try txn.put(try candidateKey(&dirty_buf, &future, test_claims[0].key), &(try (names.Entry{ .active = test_owner }).encode()));
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &future, test_epoch, &next_encoded));
}

test "relation reconciliation rejects collisions crossing page boundaries" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const rows = try owned.alloc(SourceRow, max_tables_per_page + 1);
    for (rows, 0..) |*row, i| {
        const key = try std.fmt.allocPrint(owned, "table:{d:0>3}", .{i});
        const claims = try owned.alloc(names.Claim, 1);
        claims[0] = test_claims[0];
        claims[0].key.name = if (i == max_tables_per_page) rows[0].claims[0].key.name else key;
        claims[0].owner.table_id = i + 1;
        row.* = .{ .key = key, .table_id = i + 1, .claims = claims };
    }
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try State.init(41, @splat(3), test_epoch);
    try start(&txn, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = rows };
    var first = try Page.prepareSource(a, initial, test_epoch, &source);
    defer first.deinit();
    try first.apply(&txn, test_epoch);
    var second = try Page.prepareSource(a, first.after, test_epoch, &source);
    defer second.deinit();
    try std.testing.expectError(error.CatalogAlreadyExists, second.apply(&txn, test_epoch));
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualSlices(u8, &(try first.after.encode()), try txn.get(try jobKey(&buf, initial.group_id)));
}

test "relation reconciliation scratch is bounded independently of source table count" {
    const GeneratedSource = struct {
        key: [32]u8 = undefined,
        claim: [1]names.Claim = undefined,
        pub fn nextAfter(self: *@This(), after: []const u8) !?SourceRow {
            const id: u64 = if (after.len == 0) 1 else (try std.fmt.parseInt(u64, after["table:".len..], 10)) + 1;
            if (id > 1_000_000) return null;
            const key = try std.fmt.bufPrint(&self.key, "table:{d:0>8}", .{id});
            self.claim[0] = test_claims[0];
            self.claim[0].key.name = key;
            self.claim[0].owner.table_id = id;
            return .{ .key = key, .table_id = id, .claims = &self.claim };
        }
    };
    var source: GeneratedSource = .{};
    var buffer: [64 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&buffer);
    const state = try State.init(41, @splat(3), test_epoch);
    var page = try Page.prepareSource(bounded.allocator(), state, test_epoch, &source);
    defer page.deinit();
    try std.testing.expectEqual(Phase.building, page.after.phase);
    try std.testing.expectEqual(@as(u64, max_tables_per_page), page.after.pass.rows);
    try std.testing.expectEqual(@as(usize, max_tables_per_page), page.claims.len);
}

test "relation reconciliation claim budget retains the unadmitted source row" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const claims = try owned.alloc(names.Claim, names.max_claims);
    for (claims, 0..) |*claim, i| {
        claim.* = test_claims[0];
        claim.key.name = try std.fmt.allocPrint(owned, "index_{d}", .{i});
        claim.owner.kind = if (i == 0) .table else .index;
    }
    var second_claim = test_claims[0];
    second_claim.owner.table_id = 8;
    const rows = [_]SourceRow{
        .{ .key = "table:7", .table_id = 7, .claims = claims },
        .{ .key = "table:8", .table_id = 8, .claims = &.{second_claim} },
    };
    var source: TestSource = .{ .rows = &rows };
    const initial = try State.init(41, @splat(3), test_epoch);
    var first = try Page.prepareSource(a, initial, test_epoch, &source);
    defer first.deinit();
    try std.testing.expectEqualSlices(u8, rows[0].key, first.after.cursor());
    try std.testing.expectEqual(@as(usize, names.max_claims), first.claims.len);
    var second = try Page.prepareSource(a, first.after, test_epoch, &source);
    defer second.deinit();
    try std.testing.expectEqual(@as(usize, 1), second.claims.len);
    try std.testing.expectEqual(@as(u64, 2), second.after.expected.rows);
    try std.testing.expectEqual(@as(u64, names.max_claims + 1), second.after.expected.claims);
}

test "relation reconciliation garbage collection fences roots exact values and generation reuse" {
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try State.init(41, try nextJobId(null), test_epoch);
    try start(&txn, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = &test_rows };
    var build = try Page.prepareSource(a, initial, test_epoch, &source);
    defer build.deinit();
    try build.apply(&txn, test_epoch);
    const other_group = try State.init(42, initial.job_id, test_epoch);
    try start(&txn, &other_group, test_epoch, null);
    var other_build = try Page.prepareSource(a, other_group, test_epoch, &source);
    defer other_build.deinit();
    try other_build.apply(&txn, test_epoch);
    const next = try State.init(41, try nextJobId(&build.after), test_epoch);
    try start(&txn, &next, test_epoch, &(try build.after.encode()));
    var candidate_buf: [max_cursor_bytes]u8 = undefined;
    const candidate_key = try candidateKey(&candidate_buf, &initial, test_claims[0].key);
    const value = try (names.Entry{ .active = test_owner }).encode();
    const rows = [_]CandidateRow{.{ .key = candidate_key, .value = &value }};
    var candidates: TestCandidates = .{ .rows = &rows };
    var garbage = try GarbagePage.prepare(a, Retirement.init(Generation.of(&initial)), &candidates);
    defer garbage.deinit();
    var root_buf: [128]u8 = undefined;
    const root_key = try rootKey(&root_buf, initial.group_id);
    try txn.put(root_key, &(try Generation.of(&initial).encode()));
    try std.testing.expectError(error.CatalogGenerationChanged, garbage.apply(&txn));
    try std.testing.expectEqualSlices(u8, &value, try txn.get(candidate_key));
    try txn.put(root_key, "unknown-root-format");
    try std.testing.expectError(error.InvalidCatalogRecord, garbage.apply(&txn));
    try txn.delete(root_key);
    var forged = test_owner;
    forged.schema_digest[0] ^= 1;
    try txn.put(candidate_key, &(try forged.encode()));
    try std.testing.expectError(error.CatalogGenerationChanged, garbage.apply(&txn));
    try txn.put(candidate_key, &value);
    try std.testing.expect(try garbage.apply(&txn));
    var other_candidates: CandidateStore(TestTxn) = .{ .txn = &txn, .state = &other_group };
    try std.testing.expect(try other_candidates.getClaim(test_claims[0].key) != null);
    try std.testing.expectError(error.NotFound, txn.get(candidate_key));
    var retirement_buf: [128]u8 = undefined;
    try std.testing.expectError(error.NotFound, txn.get(try retirementKey(&retirement_buf, Generation.of(&initial))));
    try std.testing.expectError(error.CatalogGenerationChanged, garbage.apply(&txn));
    // GC removed both data and intent, but retained the one per-group high-
    // water mark. Older IDs cannot be resurrected without a tombstone leak.
    try std.testing.expectError(error.CatalogGenerationChanged, start(&txn, &initial, test_epoch, &(try next.encode())));
    const final = try State.init(41, try nextJobId(&next), test_epoch);
    try start(&txn, &final, test_epoch, &(try next.encode()));
    var empty: TestCandidates = .{ .rows = &.{} };
    var empty_gc = try GarbagePage.prepare(a, Retirement.init(Generation.of(&next)), &empty);
    defer empty_gc.deinit();
    try std.testing.expect(try empty_gc.apply(&txn));
    var max = final;
    max.job_id = @splat(255);
    try std.testing.expectError(error.CatalogGenerationExhausted, nextJobId(&max));
    const encoded = try Generation.of(&final).encode();
    try std.testing.expect((try Generation.decode(&encoded)).eql(Generation.of(&final)));
    try std.testing.expectError(error.InvalidCatalogRecord, Generation.decode(encoded[0 .. encoded.len - 1]));
}

test "relation reconciliation garbage preparation unwinds allocation faults" {
    const T = struct {
        fn run(a: A) !void {
            const state = try State.init(41, try nextJobId(null), test_epoch);
            var buf: [max_cursor_bytes]u8 = undefined;
            const key = try candidateKey(&buf, &state, test_claims[0].key);
            const value = try (names.Entry{ .active = test_owner }).encode();
            const rows = [_]CandidateRow{.{ .key = key, .value = &value }};
            var source: TestCandidates = .{ .rows = &rows };
            var page = try GarbagePage.prepare(a, Retirement.init(Generation.of(&state)), &source);
            defer page.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, T.run, .{});
}

test "relation reconciliation retirement cursor rejects foreign and noncanonical bytes" {
    const state = try State.init(41, try nextJobId(null), test_epoch);
    var retirement = Retirement.init(Generation.of(&state));
    const encoded = try retirement.encode();
    const decoded = try Retirement.decode(&encoded);
    try std.testing.expectEqualSlices(u8, &encoded, &(try decoded.encode()));
    retirement.cursor_bytes[0] = 1;
    try std.testing.expectError(error.InvalidCatalogRecord, retirement.encode());
    retirement = Retirement.init(Generation.of(&state));
    var other = state;
    other.group_id = 42;
    const key = try candidateKey(&retirement.cursor_bytes, &other, test_claims[0].key);
    retirement.cursor_len = @intCast(key.len);
    try std.testing.expectError(error.InvalidCatalogRecord, retirement.encode());
    retirement = Retirement.init(Generation.of(&state));
    const own_key = try candidateKey(&retirement.cursor_bytes, &state, test_claims[0].key);
    retirement.cursor_len = @intCast(own_key.len);
    const valid = try retirement.encode();
    const round_trip = try Retirement.decode(&valid);
    try std.testing.expectEqualSlices(u8, own_key, round_trip.cursor());
    try std.testing.expectError(error.InvalidCatalogRecord, Retirement.decode(valid[0 .. valid.len - 1]));
}

test "relation reconciliation stored cut verification rejects missing forged and orphan state" {
    const T = struct {
        fn verify(txn: *TestTxn, group: u64) !void {
            var verifier = try Verifier(TestTxn).init(txn, group);
            var rows = txn.values.iterator();
            while (rows.next()) |row| {
                const record = (try classify(row.key_ptr.*)) orelse continue;
                if (record.group_id == group) try verifier.feed(row.key_ptr.*, row.value_ptr.*);
            }
            try verifier.finish();
        }
    };
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try State.init(41, try nextJobId(null), test_epoch);
    try start(&txn, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = &test_rows };
    var page = try Page.prepareSource(a, initial, test_epoch, &source);
    defer page.deinit();
    try page.apply(&txn, test_epoch);
    try T.verify(&txn, 41);
    var buf: [max_cursor_bytes]u8 = undefined;
    const key = try candidateKey(&buf, &initial, test_claims[0].key);
    const owner = try (names.Entry{ .active = test_owner }).encode();
    try txn.delete(key);
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    var forged = test_owner;
    forged.schema_digest[0] ^= 1;
    try txn.put(key, &(try forged.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    try txn.put(key, &owner);
    var extra_buf: [max_cursor_bytes]u8 = undefined;
    const extra = try candidateKey(&extra_buf, &initial, .{ .namespace_id = 5, .name = "extra" });
    try txn.put(extra, &owner);
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    try txn.delete(extra);
    const successor = try State.init(41, try nextJobId(&initial), test_epoch);
    try start(&txn, &successor, test_epoch, &(try page.after.encode()));
    try T.verify(&txn, 41);
    var retirement_buf: [128]u8 = undefined;
    const retirement_key = try retirementKey(&retirement_buf, Generation.of(&initial));
    var retired = Retirement.init(Generation.of(&initial));
    retired.cursor_len = @intCast(key.len);
    @memcpy(retired.cursor_bytes[0..key.len], key);
    try txn.put(retirement_key, &(try retired.encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    retired = Retirement.init(Generation.of(&initial));
    try txn.put(retirement_key, &(try retired.encode()));
    try txn.delete(retirement_key);
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    try txn.put(retirement_key, &(try retired.encode()));
    var job_buf: [128]u8 = undefined;
    const job_key = try jobKey(&job_buf, 41);
    try txn.delete(job_key);
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    try txn.put(job_key, &(try successor.encode()));
    var root_buf: [128]u8 = undefined;
    const root_key = try rootKey(&root_buf, 41);
    try txn.put(root_key, &(try Generation.of(&successor).encode()));
    try std.testing.expectError(error.InvalidCatalogRecord, T.verify(&txn, 41));
    try txn.put(root_key, &(try Generation.of(&initial).encode()));
    try T.verify(&txn, 41);
    try std.testing.expectError(error.InvalidCatalogRecord, classify(job_key[0 .. job_key.len - 1]));
    var verifier = try Verifier(TestTxn).init(&txn, 41);
    var foreign = initial;
    foreign.group_id = 42;
    const foreign_key = try candidateKey(&buf, &foreign, test_claims[0].key);
    try std.testing.expectError(error.InvalidCatalogRecord, verifier.feed(foreign_key, &owner));
}

test "relation reconciliation source clock validates encoding overflow and replay monotonicity" {
    var before = TestTxn.init();
    defer before.deinit();
    var after = TestTxn.init();
    defer after.deinit();
    try std.testing.expectEqual(@as(u64, 0), try readSourceRevision(&before, 41));
    try advanceTrackedSource(&before, 41);
    try std.testing.expectEqual(@as(u64, 0), try readSourceRevision(&before, 41));
    try advanceSource(&before, 41);
    try advanceSource(&after, 41);
    try advanceSource(&after, 41);
    var buf: [128]u8 = undefined;
    const key = try sourceKey(&buf, 41);
    try std.testing.expectEqual(RecordKind.source, (try classify(key)).?.kind);
    try std.testing.expectEqual(@as(u64, 2), try readSourceRevision(&after, 41));
    {
        var verifier = try Verifier(TestTxn).init(&after, 41);
        try verifier.feed(key, try after.get(key));
        try verifier.finish();
    }
    {
        var replay = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, &before, &after, 41);
        defer replay.deinit();
        try replay.feed(key);
        try replay.finish();
    }
    {
        var replay = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, &after, &before, 41);
        defer replay.deinit();
        try std.testing.expectError(error.InvalidCatalogRecord, replay.feed(key));
    }
    try before.delete(key);
    {
        var replay = try ReplayVerifier(TestTxn, TestTxn).init(std.testing.allocator, &after, &before, 41);
        defer replay.deinit();
        try std.testing.expectError(error.InvalidCatalogRecord, replay.feed(key));
    }
    try std.testing.expectError(error.InvalidCatalogRecord, sourceRevision(""));
    try std.testing.expectError(error.InvalidCatalogRecord, sourceRevision(&@as([8]u8, @splat(0))));
    try after.put(key, &@as([8]u8, @splat(255)));
    try std.testing.expectError(error.CatalogGenerationExhausted, advanceSource(&after, 41));
    try std.testing.expectEqual(std.math.maxInt(u64), try readSourceRevision(&after, 41));
}

test "relation reconciliation replay verifies deltas immutable seals and bounded GC cuts" {
    const T = struct {
        fn copy(original: *TestTxn) !TestTxn {
            var result = TestTxn.init();
            errdefer result.deinit();
            var entries = original.values.iterator();
            while (entries.next()) |entry| try result.put(entry.key_ptr.*, entry.value_ptr.*);
            return result;
        }
        fn check(a: A, before: *TestTxn, after: *TestTxn, keys: []const []const u8) !void {
            var verifier = try ReplayVerifier(TestTxn, TestTxn).init(a, before, after, 41);
            defer verifier.deinit();
            for (keys) |key| try verifier.feed(key);
            try verifier.finish();
        }
    };
    const a = std.testing.allocator;
    var empty = TestTxn.init();
    defer empty.deinit();
    var built = TestTxn.init();
    defer built.deinit();
    const initial = try State.init(41, try nextJobId(null), test_epoch);
    try start(&built, &initial, test_epoch, null);
    var source: TestSource = .{ .rows = &test_rows };
    var page = try Page.prepareSource(a, initial, test_epoch, &source);
    defer page.deinit();
    try page.apply(&built, test_epoch);
    var job_buf: [128]u8 = undefined;
    const job_key = try jobKey(&job_buf, 41);
    var key_buf: [max_cursor_bytes]u8 = undefined;
    const key = try candidateKey(&key_buf, &initial, test_claims[0].key);
    try T.check(a, &empty, &built, &.{ job_key, key });
    try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &empty, &built, &.{job_key}));
    {
        var bad = try T.copy(&built);
        defer bad.deinit();
        var forged = test_owner;
        forged.schema_digest[0] ^= 1;
        try bad.put(key, &(try forged.encode()));
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &empty, &bad, &.{ job_key, key }));
        // Once sealed, even a matching altered fingerprint cannot authorize
        // changing the generation's previously verified owner bytes.
        var state = page.after;
        state.expected.claim_hash = try claimHash(.{ .key = test_claims[0].key, .owner = forged });
        try bad.put(job_key, &(try state.encode()));
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &built, &bad, &.{ job_key, key }));
        try bad.delete(job_key);
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &built, &bad, &.{job_key}));
    }
    var retired = try T.copy(&built);
    defer retired.deinit();
    const successor = try State.init(41, try nextJobId(&initial), test_epoch);
    try start(&retired, &successor, test_epoch, &(try page.after.encode()));
    var retirement_buf: [128]u8 = undefined;
    const retirement_key = try retirementKey(&retirement_buf, Generation.of(&initial));
    try T.check(a, &built, &retired, &.{ job_key, retirement_key });
    {
        var bad = try T.copy(&retired);
        defer bad.deinit();
        try bad.delete(retirement_key);
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &retired, &bad, &.{retirement_key}));
        var skipped = Retirement.init(Generation.of(&initial));
        skipped.cursor_len = @intCast(key.len);
        @memcpy(skipped.cursor_bytes[0..key.len], key);
        try bad.put(retirement_key, &(try skipped.encode()));
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &retired, &bad, &.{retirement_key}));
        const original = Retirement.init(Generation.of(&initial));
        try bad.put(retirement_key, &(try original.encode()));
        try bad.delete(key);
        try std.testing.expectError(error.InvalidCatalogRecord, T.check(a, &retired, &bad, &.{key}));
    }
    var collected = try T.copy(&retired);
    defer collected.deinit();
    try collected.delete(key);
    try collected.delete(retirement_key);
    try T.check(a, &retired, &collected, &.{ key, retirement_key });
    const Fault = struct {
        fn run(alloc: A, before: *TestTxn, after: *TestTxn, keys: []const []const u8) !void {
            try T.check(alloc, before, after, keys);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Fault.run, .{ &retired, &collected, @as([]const []const u8, &.{ key, retirement_key }) });
}
