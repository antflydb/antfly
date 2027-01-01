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

//! Per-command proof pages for multi-range statement operations. A page
//! never confers authority by itself. Only a complete set matching the
//! compact command and the enrolled signers can advance a statement.
//! Staging slots are bounded by table, operation and ordinal, so retrying
//! with different signatures cannot grow unbounded per-attempt state.
const std = @import("std");
const signatures = @import("statement_seal.zig");
const Seal = signatures.Seal;
const Witness = signatures.Witness;

pub const Kind = enum(u8) {
    activation = 1,
    decision = 2,
    publication = 3,
    retirement = 4,
};
pub const max_ranges = 4096;
pub const per_page = 64;
pub const max_pages = max_ranges / per_page;
const magic = "SWP1";
const header_len = magic.len + 1 + 8 + 8 + 2 + 2 + 32;
pub const max_page_len = header_len + per_page * @sizeOf(Witness);
comptime {
    std.debug.assert(max_page_len <= 512 * 1024);
    // A decision and an in-progress publication may coexist.
    std.debug.assert(2 * max_pages * max_page_len < 57 * 1024 * 1024);
}

pub fn committedPages(count: usize) !usize {
    if (count == 0 or count > max_ranges) return error.InvalidTableTransitionFence;
    return if (count <= per_page) 0 else (count + per_page - 1) / per_page;
}

/// Exactly one representation per cardinality. Small operations need no
/// staging transaction. All records carry the same signature commitment.
pub fn sealBytes(count: usize) usize {
    return Seal.compact_len + if (count <= per_page) @as(usize, @sizeOf(Witness)) else 0;
}

pub fn writeSeal(w: *std.Io.Writer, seal: *const Seal, count: usize) !void {
    try w.writeAll(&seal.classical);
    try w.writeAll(&seal.digest);
    if (count <= per_page) try w.writeAll(try seal.requireWitness());
}

pub fn readSeal(r: *std.Io.Reader, count: usize) !Seal {
    var seal = Seal{
        .classical = (try r.take(64))[0..64].*,
        .digest = (try r.take(32))[0..32].*,
    };
    if (count <= per_page) {
        const size = @sizeOf(Witness);
        try seal.attach((try r.take(size))[0..size]);
    }
    return seal;
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:statement_witness:{d}:", .{group});
}

pub fn key(buf: []u8, group: u64, table: u64, kind: Kind, offset: usize) ![]const u8 {
    const root = try prefix(buf, group);
    const suffix = try std.fmt.bufPrint(buf[root.len..], "{d}:{d}:{d}", .{ table, @backingInt(kind), offset });
    return buf[0 .. root.len + suffix.len];
}

pub const Vector = struct {
    kind: Kind,
    group: u64,
    table: u64,
    count: u16,
    digest: [32]u8,

    pub fn init(kind: Kind, group: u64, table: u64, count: usize, compact: []const u8) !Vector {
        if (group == 0 or table == 0 or count == 0 or count > max_ranges or compact.len == 0 or compact.len > 4 * 1024 * 1024)
            return error.InvalidTableTransitionFence;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/statement/vector/v1");
        hash.update(&.{@backingInt(kind)});
        var identity: [18]u8 = undefined;
        std.mem.writeInt(u64, identity[0..8], group, .big);
        std.mem.writeInt(u64, identity[8..16], table, .big);
        std.mem.writeInt(u16, identity[16..18], @intCast(count), .big);
        hash.update(&identity);
        hash.update(compact);
        return .{ .kind = kind, .group = group, .table = table, .count = @intCast(count), .digest = hash.finalResult() };
    }

    fn pageCount(self: Vector, offset: usize) !usize {
        if (self.group == 0 or self.table == 0 or self.count <= per_page or self.count > max_ranges or
            offset >= self.count or offset % per_page != 0) return error.InvalidTableTransitionFence;
        return @min(per_page, self.count - offset);
    }

    pub fn encodePage(self: Vector, a: std.mem.Allocator, offset: usize, rows: anytype) ![]u8 {
        if (rows.len != self.count) return error.InvalidTableTransitionFence;
        const n = try self.pageCount(offset);
        const out = try a.alloc(u8, header_len + n * @sizeOf(Witness));
        errdefer a.free(out);
        var w: std.Io.Writer = .fixed(out);
        try w.writeAll(magic);
        try w.writeByte(@backingInt(self.kind));
        try w.writeInt(u64, self.group, .big);
        try w.writeInt(u64, self.table, .big);
        try w.writeInt(u16, self.count, .big);
        try w.writeInt(u16, @intCast(offset), .big);
        try w.writeAll(&self.digest);
        for (rows[offset..][0..n]) |*row| {
            const sig = if (@hasField(@TypeOf(row.*), "ack")) &row.ack.signature else &row.signature;
            try w.writeAll(try sig.requireWitness());
        }
        std.debug.assert(w.end == out.len);
        return out;
    }

    /// Only the newly decoded, arena-owned records are writable here.
    /// No record is consumed or published until every page is attached.
    pub fn attach(self: Vector, offset: usize, bytes: []const u8, rows: anytype) !void {
        const n = try self.pageCount(offset);
        if (rows.len != self.count) return error.InvalidTableTransitionFence;
        try self.attachSlice(offset, bytes, rows[offset..][0..n]);
    }

    /// A merge can straddle two pages. Read exactly the needed slots
    /// and consume borrowed data before advancing the transaction.
    pub fn loadParents(self: Vector, txn: anytype, span: Window, rows: anytype, budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget) !void {
        if (self.kind != .decision or span.count == 0 or span.count > 2 or rows.len != span.count or
            span.first >= self.count or span.count > self.count - span.first) return error.InvalidTableTransitionFence;
        var buf: [192]u8 = undefined;
        var done: usize = 0;
        while (done < span.count) {
            try budget.checkpoint();
            const ordinal = span.first + done;
            const offset = ordinal - ordinal % per_page;
            const n = @min(span.count - done, offset + per_page - ordinal);
            const page = txn.get(try key(&buf, self.group, self.table, self.kind, offset)) catch |err| {
                if (err == error.NotFound) return error.InvalidTableTransitionFence;
                return err;
            };
            try self.attachSlice(ordinal, page, rows[done..][0..n]);
            done += n;
        }
        try budget.checkpoint();
    }

    /// A delivery loads at most the two adjacent parent slots. Verify
    /// the command and the exact ordinal within each page independently.
    pub fn attachSlice(self: Vector, start: usize, bytes: []const u8, rows: anytype) !void {
        const frame = try Page.read(bytes);
        if (!std.meta.eql(self, frame.vector) or rows.len == 0 or start < frame.offset)
            return error.InvalidTableTransitionFence;
        const at = start - frame.offset;
        const n = try self.pageCount(frame.offset);
        if (at >= n or rows.len > n - at) return error.InvalidTableTransitionFence;
        for (rows, at..) |*row, i| {
            const sig = if (@hasField(@TypeOf(row.*), "ack")) &row.ack.signature else &row.signature;
            try sig.attach(frame.witness(i));
        }
    }
};

/// A retry only needs to send the slot and the digest of its complete
/// contents to the kernel. The vector digest alone would miss a changed
/// witness. The hint never authorizes a decision.
pub const PageProbe = struct {
    table: u64,
    kind: Kind,
    offset: u16,
    digest: [32]u8,

    pub fn init(group: u64, bytes: []const u8) !PageProbe {
        const page = try Page.read(bytes);
        if (page.vector.group != group) return error.InvalidTableTransitionFence;
        return .{ .table = page.vector.table, .kind = page.vector.kind, .offset = page.offset, .digest = hashPage(bytes) };
    }

    pub fn validate(self: PageProbe) !void {
        if (self.table == 0 or self.offset >= max_ranges or self.offset % per_page != 0)
            return error.InvalidTableTransitionFence;
    }

    pub fn matches(self: PageProbe, bytes: []const u8) bool {
        return bytes.len <= max_page_len and std.meta.eql(self.digest, hashPage(bytes));
    }

    fn hashPage(bytes: []const u8) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/statement/staged-page/v1");
        hash.update(bytes);
        return hash.finalResult();
    }
};

pub const Page = struct {
    vector: Vector,
    offset: u16,
    data: []const u8,

    pub fn read(bytes: []const u8) !Page {
        if (bytes.len < header_len or bytes.len > max_page_len or !std.mem.startsWith(u8, bytes, magic))
            return error.InvalidTableTransitionFence;
        const vector: Vector = .{
            .kind = std.enums.fromInt(Kind, bytes[4]) orelse return error.InvalidTableTransitionFence,
            .group = std.mem.readInt(u64, bytes[5..13], .big),
            .table = std.mem.readInt(u64, bytes[13..21], .big),
            .count = std.mem.readInt(u16, bytes[21..23], .big),
            .digest = bytes[25..header_len].*,
        };
        const offset = std.mem.readInt(u16, bytes[23..25], .big);
        const count = try vector.pageCount(offset);
        if (bytes.len != header_len + count * @sizeOf(Witness)) return error.InvalidTableTransitionFence;
        return .{ .vector = vector, .offset = offset, .data = bytes[header_len..] };
    }

    pub fn witness(self: Page, index: usize) *const Witness {
        return self.data[index * @sizeOf(Witness) ..][0..@sizeOf(Witness)];
    }
};

pub const Window = struct {
    first: usize,
    count: usize,

    pub fn parents(plan: anytype, receiver: u64) !Window {
        if (receiver == 0) return error.InvalidTableTransitionFence;
        const indexes = try plan.predecessors(receiver);
        const span: Window = if (indexes.donor != null)
            .{ .first = plan.parent_start, .count = 2 }
        else
            .{ .first = indexes.primary, .count = 1 };
        const n = plan.prior.ranges.len;
        if (span.first >= n or span.count > n - span.first) return error.InvalidTableTransitionFence;
        return span;
    }
};

/// The decision's identity always covers its compact bytes. Large-cover
/// consumers get only their one or two parent witnesses. This wrapper is
/// never persisted in the metadata decision slot.
pub const Projection = struct {
    const tag = "SWD1";
    const head = 4 + 8 + 4;
    pub const max_extra = head + 2 * @sizeOf(Witness);
    compact: []const u8,
    receiver: ?u64 = null,
    proofs: []const u8 = "",

    pub fn read(bytes: []const u8) !Projection {
        if (!std.mem.startsWith(u8, bytes, tag)) return .{ .compact = bytes };
        if (bytes.len < head or bytes.len > 4 * 1024 * 1024) return error.InvalidTableTransitionFence;
        const receiver = std.mem.readInt(u64, bytes[4..12], .big);
        const length = std.mem.readInt(u32, bytes[12..head], .big);
        if (receiver == 0 or length < 4 or length > bytes.len - head) return error.InvalidTableTransitionFence;
        const proofs = bytes[head + length ..];
        if (proofs.len != @sizeOf(Witness) and proofs.len != 2 * @sizeOf(Witness)) return error.InvalidTableTransitionFence;
        return .{ .compact = bytes[head..][0..length], .receiver = receiver, .proofs = proofs };
    }

    pub fn encode(a: std.mem.Allocator, bytes: []const u8, receiver: u64, plan: anytype, rows: anytype) ![]u8 {
        if (plan.prior.ranges.len <= per_page) return a.dupe(u8, bytes);
        const span = try Window.parents(plan, receiver);
        if (bytes.len > 4 * 1024 * 1024 - max_extra or rows.len != span.count)
            return error.InvalidTableTransitionFence;
        const out = try a.alloc(u8, head + bytes.len + span.count * @sizeOf(Witness));
        errdefer a.free(out);
        var w: std.Io.Writer = .fixed(out);
        try w.writeAll(tag);
        try w.writeInt(u64, receiver, .big);
        try w.writeInt(u32, @intCast(bytes.len), .big);
        try w.writeAll(bytes);
        for (rows) |*row| try w.writeAll(try row.signature.requireWitness());
        return out;
    }

    pub fn attach(self: Projection, plan: anytype, rows: anytype) !void {
        const receiver = self.receiver orelse return;
        if (plan.prior.ranges.len <= per_page) return error.InvalidTableTransitionFence;
        const span = try Window.parents(plan, receiver);
        if (self.proofs.len != span.count * @sizeOf(Witness) or rows.len != span.count)
            return error.InvalidTableTransitionFence;
        for (rows, 0..) |*row, i| {
            try row.signature.attach(self.proofs[i * @sizeOf(Witness) ..][0..@sizeOf(Witness)]);
        }
    }
};

test "metadata raft apply store statement frontier verifies canonical evidence pages before publication" {
    const t = std.testing;
    const Row = struct { signature: Seal };
    const n = per_page + 1;
    try t.expectEqual(0, try committedPages(per_page));
    try t.expectEqual(2, try committedPages(n));
    try t.expectEqual(max_pages, try committedPages(max_ranges));
    try t.expectError(error.InvalidTableTransitionFence, committedPages(0));
    try t.expectError(error.InvalidTableTransitionFence, committedPages(max_ranges + 1));
    const a = t.allocator;
    const rows = try a.alloc(Row, n);
    defer a.free(rows);
    for (rows, 0..) |*row, i| row.* = .{ .signature = Seal.fixture(@intCast(i)) };
    const vector = try Vector.init(.decision, 7, 11, n, "decision");
    const first = try vector.encodePage(a, 0, rows);
    defer a.free(first);
    const last = try vector.encodePage(a, per_page, rows);
    defer a.free(last);
    try t.expectEqual(max_page_len, first.len);
    const probe = try PageProbe.init(7, first);
    try probe.validate();
    try t.expect(probe.matches(first));
    try t.expect(!probe.matches(last));
    first[first.len - 1] ^= 1;
    try t.expect(!probe.matches(first));
    first[first.len - 1] ^= 1;
    var misplaced = probe;
    misplaced.offset = 1;
    try t.expectError(error.InvalidTableTransitionFence, misplaced.validate());
    misplaced.offset = max_ranges;
    try t.expectError(error.InvalidTableTransitionFence, misplaced.validate());
    const packet = try std.json.Stringify.valueAlloc(a, probe, .{});
    defer a.free(packet);
    try t.expect(packet.len < 256);
    try t.expectEqual(header_len + @sizeOf(Witness), last.len);
    try t.expectError(error.InvalidTableTransitionFence, vector.encodePage(a, 1, rows));
    try t.expectError(error.InvalidTableTransitionFence, Page.read(first[0 .. first.len - 1]));
    try t.expectError(error.InvalidTableTransitionFence, Vector.init(.activation, 1, 2, max_ranges + 1, "a"));
    const large = try Vector.init(.activation, 1, 2, max_ranges, "a");
    try t.expectEqual(per_page, try large.pageCount(max_ranges - per_page));
    try t.expectError(error.InvalidTableTransitionFence, large.pageCount(max_ranges));
    for (rows) |*row| row.signature = row.signature.compact();
    for ([_]Vector{
        try Vector.init(.activation, 7, 11, n, "decision"),
        try Vector.init(.decision, 8, 11, n, "decision"),
        try Vector.init(.decision, 7, 12, n, "decision"),
        try Vector.init(.decision, 7, 11, n, "other"),
    }) |different| try t.expectError(error.InvalidTableTransitionFence, different.attach(0, first, rows));
    try t.expectError(error.InvalidTableTransitionFence, vector.attach(0, last, rows));
    try vector.attach(0, first, rows);
    try t.expectError(error.InvalidTimelineOwner, vector.attach(0, first, rows));
    try t.expectError(error.InvalidTimelineOwner, rows[per_page].signature.requireWitness());
    last[last.len - 1] ^= 1;
    try t.expectError(error.InvalidTimelineOwner, vector.attach(per_page, last, rows));
    last[last.len - 1] ^= 1;
    try vector.attach(per_page, last, rows);
    for (rows, 0..) |*row, i| {
        const recovered = try row.signature.requireWitness();
        try t.expect(std.mem.allEqual(u8, recovered, 'A') and row.signature.classical[0] == i);
    }
}
