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

const std = @import("std");
const Allocator = std.mem.Allocator;
const View = @import("json_view.zig").View;
const Selector = @import("json_projection_plan.zig").Selector;

/// A narrow object of scalars fits in a row-local view. Keep the scanner's
/// string slices instead of parsing those JSON tokens again for predicates
/// and columns. No pointer into this storage can escape project().
const ScalarObject = struct {
    const width = 8;
    fields: [width]View.Child,
    strings: [width][]const u8,
    names: [width]View.ObjectIndex.Entry,

    fn eligible(selector: *const Selector) bool {
        if (selector.fields.count() > width) return false;
        var fields = selector.fields.valueIterator();
        while (fields.next()) |field| if (field.*.fields.count() != 0) return false;
        return true;
    }

    fn prepare(self: *@This(), view: *View, selector: *const Selector) !bool {
        const raw = view.root.raw;
        // The fast path has exactly one level of JSON nesting. Only the
        // scanner uses scratch. Dense entries borrow keys for this row.
        // Include BitStack's first ArrayList expansion on each target.
        var scratch: [std.ArrayListUnmanaged(u8).growCapacity(1)]u8 = undefined;
        var buffer = std.heap.FixedBufferAllocator.init(&scratch);
        var scanner = std.json.Scanner.initCompleteInput(buffer.allocator(), raw);
        defer scanner.deinit();
        if (try scanner.next() != .object_begin) return false;
        var n: usize = 0;
        while (true) {
            const name = switch (try scanner.next()) {
                .object_end => break,
                .string => |s| s,
                else => return false,
            };
            if (n == width) return false;
            // Check unselected siblings for duplicates too. Partial tokens
            // from escaped strings use ordinary decoded-key handling.
            for (self.names[0..n]) |entry| if (std.mem.eql(u8, entry.name, name)) return false;
            self.names[n] = .{ .name = name, .index = n };
            _ = try scanner.peekNextTokenType();
            const start = scanner.cursor;
            const token = try scanner.next();
            const node = &self.fields[n].node;
            node.* = .{ .raw = raw[start..scanner.cursor] };
            switch (token) {
                .string => |s| {
                    self.strings[n] = s;
                    node.logical = .{ .string = &self.strings[n] };
                },
                // Dynamic JSON parsing would allocate a copy of this
                // token before converting it. Only decode projected fields.
                // The scanner validated the spelling, which remains in
                // node.raw for exact predicates and out-of-range integers.
                .number => |s| if (selector.fields.contains(name)) {
                    node.logical = switch (std.json.Value.parseFromNumberSlice(s)) {
                        .integer => |i| .{ .integer = i },
                        .float => |f| .{ .float = f },
                        .number_string => |text| blk: {
                            self.strings[n] = text;
                            break :blk .{ .number_string = &self.strings[n] };
                        },
                        else => unreachable,
                    };
                },
                .true, .false => node.logical = .{ .bool = token == .true },
                .null => node.logical = .null,
                else => return false,
            }
            n += 1;
        }
        if (try scanner.next() != .end_of_document) return false;
        // Publish only after complete syntax and duplicate validation.
        view.root.object_index = .{ .storage = .{ .compact = self.names[0..n] } };
        view.root.children = self.fields[0..n];
        view.root.state.object_complete = true;
        return true;
    }
};

const ArrayPolicy = enum { skip, decline };

pub fn ScalarBatch(comptime Scalar: type, comptime decode: fn (std.json.Value) ?Scalar, comptime arrays: ArrayPolicy) type {
    return Batch(Scalar, decode, arrays, false);
}

/// Histogram strings follow the date predicate's signed UTC conversion.
/// Other decoders, including RFC3339-only columns, keep their own rules.
pub fn TimestampBatch(comptime decode: fn (std.json.Value) ?i128) type {
    return Batch(i128, decode, .skip, true);
}

/// Reuse only successful scalar projections within a visible page. Keep
/// short, owned byte keys and column offsets. A hash alone cannot prove
/// equality, and the caller can reuse input and scratch after each row.
const BodyDictionary = struct {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const max_bytes = 128;
    const Entry = struct { bytes: [max_bytes]u8, len: usize, slot: usize };

    positive: ?*const Matcher,
    negative: ?*const Matcher,
    eligible: bool,
    entries: [4]Entry = undefined,
    count: usize = 0,
    bypass: bool = false,

    // Cumulative only within this scan. Report counts, never body bytes.
    hits: u64 = 0,
    saturated_pages: u64 = 0,

    fn clear(self: *@This()) void {
        for (self.entries[0..self.count]) |*entry| @memset(entry.bytes[0..entry.len], 0);
        self.count = 0;
        self.bypass = false;
    }

    fn forRow(self: *@This(), filters: *const Matcher.RowFilters, len: usize) ?*@This() {
        if (!self.eligible or self.bypass or len > max_bytes or
            self.positive != filters.positive or self.negative != filters.negative) return null;
        return self;
    }

    fn remember(self: *@This(), raw: []const u8, slot: usize) void {
        if (self.count == self.entries.len) {
            // Stop comparing once the page exceeds the small dictionary.
            self.bypass = true;
            self.saturated_pages +|= 1;
            return;
        }
        const entry = &self.entries[self.count];
        @memcpy(entry.bytes[0..raw.len], raw);
        entry.len = raw.len;
        entry.slot = slot;
        self.count += 1;
    }
};

/// One typed column per distinct field of an already visible page.
/// The plan and columns live in the statement arena. No borrowed row
/// views survive project(), so callers can reset row scratch. As with
/// the selector's paths, the bound predicate plans stay immutable until
/// deinit. Use reset at the end of each page before overwriting columns.
fn Batch(comptime Scalar: type, comptime decode: fn (std.json.Value) ?Scalar, comptime arrays: ArrayPolicy, comptime reuse_date: bool) type {
    return struct {
        pub const capacity = 64;
        selector: *const Selector,
        scalar_object: bool,
        paths: []const @import("json_projection_plan.zig").Path,
        slots: []const usize,
        columns: [][capacity]?Scalar,
        workspace: View.PreparationWorkspace,
        dictionary: if (reuse_date) BodyDictionary else void,
        used: usize = 0,

        pub fn init(a: Allocator, arena: Allocator, requests: anytype, filters: anytype) !?@This() {
            // Bound column memory independently of the output cell budget.
            if (requests.len > 32) return null;
            var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
            const slots = try arena.alloc(usize, requests.len);
            for (requests, slots) |h, *slot| {
                slot.* = (try fields.getOrPut(arena, h.field)).index;
            }
            // Split once per distinct column. Predicates and aggregates
            // share the selector even when they share nested objects.
            const paths = try arena.alloc(@import("json_projection_plan.zig").Path, fields.count());
            for (fields.keys(), paths, 0..) |name, *path, i| {
                const depth = 1 + std.mem.countScalar(u8, name, '.');
                if (depth > 64 or name.len == 0) return null;
                if (depth == 1) {
                    path.* = .{ .parts = fields.keys()[i..][0..1] };
                    continue;
                }
                const parts = try arena.alloc([]const u8, depth);
                var tokens = std.mem.splitScalar(u8, name, '.');
                for (parts) |*part| {
                    part.* = tokens.next().?;
                    if (part.len == 0) return null;
                }
                path.* = .{ .parts = parts };
            }
            const selector = try filters.projectionWithPaths(arena, paths) orelse return null;
            const scalar = ScalarObject.eligible(selector);
            return .{
                .selector = selector,
                .scalar_object = scalar,
                .dictionary = if (comptime reuse_date) .{
                    .positive = filters.positive,
                    .negative = filters.negative,
                    .eligible = scalar and filters.canReuseBody(),
                } else {},
                .paths = paths,
                .slots = slots,
                .columns = try arena.alloc([capacity]?Scalar, fields.count()),
                .workspace = .init(a),
            };
        }

        pub fn reset(self: *@This()) void {
            if (comptime reuse_date) self.dictionary.clear();
            self.used = 0;
        }

        pub fn deinit(self: *@This()) void {
            self.reset();
            self.workspace.deinit();
        }

        /// Null asks for the ordinary exact path for this row. Decline
        /// without publishing a partially decoded row.
        pub fn project(self: *@This(), filters: anytype, scratch: Allocator, id: []const u8, stored: []const u8) !?bool {
            const raw = std.mem.trim(u8, stored, " \r\n\t");
            if (raw.len == 0 or raw[0] != '{') return null;
            const dictionary: ?*BodyDictionary = if (comptime reuse_date) self.dictionary.forRow(filters, raw.len) else null;
            if (dictionary) |page| {
                for (page.entries[0..page.count]) |*entry| {
                    if (!std.mem.eql(u8, raw, entry.bytes[0..entry.len])) continue;
                    std.debug.assert(entry.slot < self.used and self.used < capacity);
                    for (self.columns) |*column| column[self.used] = column[entry.slot];
                    self.used += 1;
                    page.hits +|= 1;
                    return true;
                }
            }
            var view = View.init(scratch, raw);
            view.parse_numbers = true;
            // Bound speculative work on nested or wide documents. Even
            // exhaustion of the local buffer retries ordinary preparation.
            var object: ScalarObject = undefined;
            if (self.scalar_object and raw.len <= 4096 and (object.prepare(&view, self.selector) catch false)) {
                const matched = try self.collect(filters, scratch, id, &view);
                if (matched == true) if (dictionary) |page| page.remember(raw, self.used - 1);
                return matched;
            }
            var scanner = std.json.Scanner.initCompleteInput(scratch, raw);
            defer scanner.deinit();
            view.prepareProjectionValueWithWorkspace(self.selector, .all, .object_only, .{ .defer_fanout = true }, &scanner, raw, &self.workspace) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            };
            if ((scanner.next() catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            }) != .end_of_document) return null;
            return self.collect(filters, scratch, id, &view);
        }

        fn collect(self: *@This(), filters: anytype, scratch: Allocator, id: []const u8, view: *View) !?bool {
            const date = if (comptime reuse_date)
                try filters.matchProjectedRow(scratch, id, view) orelse return false
            else {
                if (!try filters.matchesView(scratch, id, view)) return false;
            };
            std.debug.assert(self.used < capacity);
            columns: for (self.paths, self.columns) |path, *column| {
                // Aggregate fields only traverse objects. A filter may use
                // array fanout in the same projection.
                var node = &view.root;
                for (path.parts) |part| {
                    if (node.kind() == '{') {
                        if (try view.field(node, part)) |child| {
                            node = child;
                            continue;
                        }
                    }
                    column[self.used] = null;
                    continue :columns;
                }
                if (comptime reuse_date) {
                    if (date.node == node) {
                        column[self.used] = date.instant;
                        continue;
                    }
                }
                // Numeric arrays require recursive reduction. Decline
                // before constructing a duplicate DOM in projection scratch.
                column[self.used] = switch (node.kind()) {
                    '[' => if (arrays == .decline) return null else null,
                    '{' => null,
                    else => decode(try view.materialize(node)),
                };
            }
            self.used += 1;
            return true;
        }
    };
}

test "time series projected scalar rows agree with stored predicates on unique payloads" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Rows = ScalarBatch(i128, @import("../../../datetime.zig").rangeNanoseconds, .skip);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var include = try Matcher.init(a,
        \\{"bool":{"must":[{"date_range":{"path":"/at","start_ns":10000000000,"end_ns":180000000000}},
        \\{"term":{"/kind":"keep"}},{"range":{"amount":{"gt":9007199254740992}}}]}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"doc_id":{"ids":["skip"]}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), &include, &exclude);
    const requests = [_]struct { field: []const u8 }{ .{ .field = "at" }, .{ .field = "at" } };
    var batch = (try Rows.init(a, arena.allocator(), &requests, &filters)).?;
    defer batch.deinit();
    try std.testing.expect(batch.scalar_object);
    try std.testing.expectEqual(batch.slots[0], batch.slots[1]);
    var bytes: [256]u8 = undefined;
    for (0..3 * Rows.capacity) |i| {
        if (i % Rows.capacity == 0) batch.reset();
        const before = batch.used;
        const id: []const u8 = if (i % 11 == 0) "skip" else "ok";
        const kind: []const u8 = if (i % 7 == 0) "drop" else "keep";
        const amount: u64 = if (i % 9 == 0) 9007199254740992 else 9007199254740993;
        const row = try std.fmt.bufPrint(&bytes,
            \\{{"trace":"{x}","at":"1970-01-01T00:{d:0>2}:{d:0>2}.123456789Z","kind":"{s}","amount":{d}}}
        , .{ std.hash.Wyhash.hash(0, std.mem.asBytes(&i)), i / 60, i % 60, kind, amount });
        const expected = i >= 10 and i < 180 and i % 7 != 0 and i % 9 != 0 and i % 11 != 0;
        try std.testing.expectEqual(expected, try filters.matchesStored(scratch.allocator(), id, row));
        try std.testing.expectEqual(expected, (try batch.project(&filters, scratch.allocator(), id, row)).?);
        _ = scratch.reset(.free_all);
        @memset(&bytes, 0);
        try std.testing.expectEqual(before + @as(usize, @intFromBool(expected)), batch.used);
        if (expected) {
            const ns: i128 = @as(i128, i) * std.time.ns_per_s + 123456789;
            try std.testing.expectEqual(@as(?i128, ns), batch.columns[batch.slots[0]][before]);
        }
    }
}

test "time series projected scalar rows borrow strings and decline invalid documents atomically" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Rows = ScalarBatch(i128, @import("../../../datetime.zig").rangeNanoseconds, .skip);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const filters = try Matcher.RowFilters.init(aa, null, null);
    const requests = [_]struct { field: []const u8 }{.{ .field = "at" }};
    var batch = (try Rows.init(a, aa, &requests, &filters)).?;
    defer batch.deinit();
    // No row allocation or second JSON parse is required for plain strings.
    try std.testing.expect((try batch.project(&filters, std.testing.failing_allocator, "a",
        \\{"ok":true, "note":null, "at": "1969-12-31T23:59:59.999999999Z", "trace":"a984ce71"}
    )).?);
    try std.testing.expectEqual(@as(?i128, -1), batch.columns[0][0]);
    for ([_][]const u8{
        \\{"at":1,"at":2}
        ,
        \\{"ignored":"x","ignored":true}
        ,
        \\{"ignored":null,"b":1,"c":2,"d":3,"e":4,"f":5,"at":6,"ignored":7}
        ,
        \\{"ignored":null,"\u0069gnored":0}
        ,
        \\{"at":"1970-01-01T00:00:00Z"} false
        ,
        \\{"at":0,"bad":"\q"}
        ,
    }) |row| {
        try std.testing.expect(try batch.project(&filters, aa, "b", row) == null);
        try std.testing.expectEqual(1, batch.used);
    }
    // Check both boundaries of the dense index while reusing the input
    // bytes. A row with a missing field cannot retain a previous row's key.
    var bytes: [96]u8 = undefined;
    for ([_][]const u8{
        \\{"at":19,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7}
        ,
        \\{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"at":20}
        ,
        \\{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7}
        ,
        \\{"at": -9223372036854775809 }
        ,
        \\{"at":1.5}
        ,
    }, [_]?i128{ 19, 20, null, -9223372036854775809, null }) |row, expected| {
        @memcpy(bytes[0..row.len], row);
        try std.testing.expect((try batch.project(&filters, std.testing.failing_allocator, "c", bytes[0..row.len])).?);
        @memset(&bytes, 0);
        try std.testing.expectEqual(expected, batch.columns[0][batch.used - 1]);
    }

    // Escapes, containers and objects wider than the local index retain
    // ordinary projection semantics, even after failed preparations.
    try std.testing.expect((try batch.project(&filters, aa, "c",
        \\{"\u0061t":"1970-01-01T00:00:01\u005a","more":[1,2]}
    )).?);
    try std.testing.expectEqual(@as(?i128, std.time.ns_per_s), batch.columns[0][batch.used - 1]);
    try std.testing.expect((try batch.project(&filters, aa, "d",
        \\{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"at":8}
    )).?);
    try std.testing.expectEqual(@as(?i128, 8), batch.columns[0][batch.used - 1]);
    for ([_][]const u8{ "{}", "{\"at\":null}" }) |row| {
        const before = batch.used;
        try std.testing.expect((try batch.project(&filters, std.testing.failing_allocator, "e", row)).?);
        try std.testing.expect(batch.columns[0][before] == null);
    }
}

test "time series projected scalar and ordinary rows agree on hourly filters and JSON boundaries" {
    try checkHourlyRows(ScalarBatch(i128, @import("../../../datetime.zig").rangeNanoseconds, .skip));
}

test "time series projected timestamps agree with ordinary rows on hourly filters and JSON boundaries" {
    try checkHourlyRows(TimestampBatch(@import("../../../datetime.zig").rangeNanoseconds));
}

fn compareProjectedRow(fast: anytype, ordinary: anytype, filters: anytype, scratch: *std.heap.ArenaAllocator, sample: anytype) !void {
    const before = fast.used;
    if (sample.matched) |expected| {
        try std.testing.expectEqual(expected, try filters.matchesStored(scratch.allocator(), "key", sample.raw));
        _ = scratch.reset(.free_all);
    }
    const want = try ordinary.project(filters, scratch.allocator(), "key", sample.raw);
    _ = scratch.reset(.free_all);
    const got = try fast.project(filters, scratch.allocator(), "key", sample.raw);
    _ = scratch.reset(.free_all);
    try std.testing.expectEqual(sample.matched, want);
    try std.testing.expectEqual(want, got);
    try std.testing.expectEqual(before + @as(usize, @intFromBool(got == true)), fast.used);
    try std.testing.expectEqual(ordinary.used, fast.used);
}

fn checkHourlyRows(comptime Rows: type) !void {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Ordinary = ScalarBatch(i128, @import("../../../datetime.zig").rangeNanoseconds, .skip);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    // The forced exact #2164 workload includes and excludes on the same
    // field. Array fanout can match both and must still honor exclusion.
    var include = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), &include, &exclude);
    const requests = [_]struct { field: []const u8 }{ .{ .field = "at" }, .{ .field = "other" } };
    var fast = (try Rows.init(a, arena.allocator(), &requests, &filters)).?;
    defer fast.deinit();
    var ordinary = (try Ordinary.init(a, arena.allocator(), &requests, &filters)).?;
    defer ordinary.deinit();
    try std.testing.expect(fast.scalar_object);
    ordinary.scalar_object = false;

    const prefix = "{\"at\":11,\"other\":\"2026-12-01T00:00:00Z\",\"pad\":\"";
    const suffix = "\"}";
    var padded: [2][4097]u8 = undefined;
    for (&padded, 4096..) |*row, len| {
        @memcpy(row[0..prefix.len], prefix);
        @memset(row[prefix.len .. len - suffix.len], 'x');
        @memcpy(row[len - suffix.len .. len], suffix);
    }
    const cases = [_]struct { raw: []const u8, matched: ?bool, at: ?i128 = null, array_match: bool = false }{
        .{ .raw = "{\"at\":\"1969-12-31T23:59:59.999999999Z\",\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = -1 },
        .{ .raw = "{\"at\":0,\"other\":\"2026-12-01T01:00:00Z\"}", .matched = false },
        .{ .raw = "{\"at\":0,\"other\":[\"2026-12-01T00:00:00Z\",\"2026-12-01T01:00:00Z\"]}", .matched = false },
        .{ .raw = "{\"at\":0,\"other\":null}", .matched = false },
        .{ .raw = "{\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true },
        .{ .raw = "{\"other\":\"2026-12-01T00:00:00Z\",\"at\":9223372036854775808}", .matched = true, .at = 9223372036854775808 },
        .{ .raw = "{\"a\":0,\"b\":1,\"c\":2,\"d\":3,\"e\":4,\"f\":\"𐌰\",\"at\":8,\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = 8 },
        .{ .raw = "{\"a\":0,\"b\":1,\"c\":2,\"d\":3,\"e\":4,\"f\":5,\"g\":6,\"at\":9,\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = 9 },
        .{ .raw = padded[0][0..4096], .matched = true, .at = 11 },
        .{ .raw = &padded[1], .matched = true, .at = 11 },
        .{ .raw = "{\"at\":12,\"\\u006fther\":\"\\u0032026-12-01T00:00:00Z\",\"note\":\"\\\"quoted\\/\"}", .matched = true, .at = 12 },
        .{ .raw = "{\"at\":13,\"other\":\"2026-12-01T00:00:00Z\",\"note\":\"\\uD800\\uDF30\"}", .matched = true, .at = 13 },
        .{ .raw = "{\"at\":14,\"other\":\"2026-12-01T00:00:00Z\",\"note\":\"\xf0\x80\x80\x80\"}", .matched = null },
        .{ .raw = "{\"other\":\"reject\",\"other\":\"reject\"}", .matched = null },
        .{ .raw = "{\"at\":15,\"other\":\"2026-12-01T00:00:00Z\",\"\\u0061t\":15}", .matched = null },
        .{ .raw = "{\"at\":16,\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = 16 },
        // Predicate fanout accepts a matching array while scalar histogram
        // columns skip it. An escaped exclusion still vetoes the whole row.
        .{ .raw = "{\"at\":17,\"other\":[\"2026-12-01T00:00:00Z\"]}", .matched = true, .at = 17, .array_match = true },
        .{ .raw = "{\"at\":18,\"other\":[\"2026-12-01T00:00:00Z\",\"2026-12-01T01:00:00\\u005a\"]}", .matched = false },
        .{ .raw = "{\"at\":\"1970-01-01t00:00:01z\",\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = std.time.ns_per_s },
        .{ .raw = "{\"other\":\"2026-12-01T00:00:00Z\",\"at\":\"1970-01-01\\u007400:00:01\\u007a\"}", .matched = true, .at = std.time.ns_per_s },
    };
    for (cases) |case| {
        const before = fast.used;
        try compareProjectedRow(&fast, &ordinary, &filters, &scratch, case);
        if (case.matched == true) try std.testing.expectEqual(case.at, fast.columns[0][before]);
        if (case.array_match) try std.testing.expectEqual(@as(?i128, null), fast.columns[1][before]);
    }
    @memset(std.mem.asBytes(&padded), 0);
    for (ordinary.columns, fast.columns) |*want, *got| {
        try std.testing.expectEqualSlices(?i128, want[0..ordinary.used], got[0..fast.used]);
    }
}

test "time series projected timestamps bind a compound date match to its distinct column" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const dt = @import("../../../datetime.zig");
    const Rows = TimestampBatch(dt.rangeNanoseconds);
    const Ordinary = ScalarBatch(i128, dt.rangeNanoseconds, .skip);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var include = try Matcher.init(a,
        \\{"bool":{"must":[{"date_range":{"path":"/at","start_ns":10000000000,"end_ns":180000000000}},
        \\{"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}}]}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), &include, &exclude);
    // Resolve the unrelated date first. Both requests for the matched
    // field must share one decoded column, regardless of JSON key order.
    const requests = [_]struct { field: []const u8 }{ .{ .field = "other" }, .{ .field = "at" }, .{ .field = "at" } };
    var fast = (try Rows.init(a, arena.allocator(), &requests, &filters)).?;
    defer fast.deinit();
    var ordinary = (try Ordinary.init(a, arena.allocator(), &requests, &filters)).?;
    defer ordinary.deinit();
    ordinary.scalar_object = false;
    try std.testing.expect(fast.scalar_object);
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 1 }, fast.slots);
    try std.testing.expectEqual(2, fast.columns.len);
    const cases = [_]struct { raw: []const u8, matched: ?bool, at: ?i128 = null }{
        .{ .raw = "{\"at\":\"1970-01-01T00:00:42.123456789Z\",\"other\":\"2026-12-01T00:00:00Z\"}", .matched = true, .at = 42_123_456_789 },
        .{ .raw = "{\"at\":\"1970-01-01T00:00:09Z\",\"other\":\"2026-12-01T00:00:00Z\"}", .matched = false },
        .{ .raw = "{\"at\":\"1970-01-01T00:00:42Z\",\"other\":\"drop\"}", .matched = false },
        .{ .raw = "{\"at\":\"1970-01-01T00:00:42Z\",\"other\":[\"2026-12-01T00:00:00Z\",\"2026-12-01T01:00:00Z\"]}", .matched = false },
        .{ .raw = "{\"at\":\"1970-01-01T00:00:42Z\",\"other\":\"2026-12-01T00:00:00Z\",\"\\u0061t\":0}", .matched = null },
        .{ .raw = "{\"other\":\"2026-12-01T00:00:00Z\",\"at\":\"1970-01-01T00:01:01Z\"}", .matched = true, .at = 61_000_000_000 },
    };
    for (cases) |case| {
        const before = fast.used;
        try compareProjectedRow(&fast, &ordinary, &filters, &scratch, case);
        if (case.matched == true) {
            try std.testing.expectEqual(@as(?i128, dt.parseRfc3339ToSignedNs("2026-12-01T00:00:00Z").?), fast.columns[fast.slots[0]][before]);
            for (fast.slots[1..]) |slot| try std.testing.expectEqual(case.at, fast.columns[slot][before]);
        }
    }
    for (ordinary.columns, fast.columns) |*want, *got| {
        try std.testing.expectEqualSlices(?i128, want[0..ordinary.used], got[0..fast.used]);
    }
}

test "time series projected scalar numeric columns agree across a late array decline" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Rows = @import("../aggregations.zig").NumericMetric.Batch;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), null, null);
    const requests = [_]struct { field: []const u8 }{ .{ .field = "v" }, .{ .field = "w" } };
    var fast = (try Rows.init(a, arena.allocator(), &requests, &filters)).?;
    defer fast.deinit();
    var ordinary = (try Rows.init(a, arena.allocator(), &requests, &filters)).?;
    defer ordinary.deinit();
    try std.testing.expect(fast.scalar_object);
    ordinary.scalar_object = false;
    for ([_][]const u8{
        "{\"v\":-1.25e2,\"w\":3}",
        "{\"v\":999,\"w\":[4,[5]]}",
        "{\"v\":null,\"w\":-2.5}",
    }, 0..) |row, i| {
        const want = try ordinary.project(&filters, scratch.allocator(), "key", row);
        _ = scratch.reset(.free_all);
        const got = try fast.project(&filters, scratch.allocator(), "key", row);
        _ = scratch.reset(.free_all);
        try std.testing.expectEqual(@as(?bool, if (i == 1) null else true), got);
        try std.testing.expectEqual(want, got);
        try std.testing.expectEqual(ordinary.used, fast.used);
    }
    // No partial publication of v=999. The following null overwrites it.
    try std.testing.expectEqual(2, fast.used);
    try std.testing.expectEqualSlices(?f64, &.{ -125, null }, fast.columns[0][0..fast.used]);
    try std.testing.expectEqualSlices(?f64, &.{ 3, -2.5 }, fast.columns[1][0..fast.used]);
    for (ordinary.columns, fast.columns) |*want, *got| {
        try std.testing.expectEqualSlices(?f64, want[0..ordinary.used], got[0..fast.used]);
    }
}

test "time series projected timestamp reuse owns page keys and bypasses high cardinality" {
    const Probe = struct {
        threadlocal var calls: usize = 0;
        fn decode(value: std.json.Value) ?i128 {
            calls += 1;
            return @import("../../../datetime.zig").rangeNanoseconds(value);
        }
    };
    Probe.calls = 0;
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Rows = TimestampBatch(Probe.decode);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    var include = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"keep"}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"drop"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(aa, &include, &exclude);
    const requests = [_]struct { field: []const u8 }{ .{ .field = "at" }, .{ .field = "missing" } };
    var batch = (try Rows.init(a, aa, &requests, &filters)).?;
    defer batch.deinit();

    const first = "{\"at\":1,\"other\":\"keep\"}";
    var bytes = first.*;
    for ("121") |digit| {
        bytes[6] = digit;
        try std.testing.expect((try batch.project(&filters, std.testing.failing_allocator, "a", &bytes)).?);
    }
    try std.testing.expectEqual(2, Probe.calls);
    try std.testing.expectEqualSlices(?i128, &.{ 1, 2, 1 }, batch.columns[0][0..batch.used]);
    try std.testing.expectEqualSlices(?i128, &.{ null, null, null }, batch.columns[1][0..batch.used]);

    const inverse = try Matcher.RowFilters.init(aa, null, &include);
    try std.testing.expect(!(try batch.project(&inverse, aa, "b", first)).?);
    try std.testing.expect(!(try batch.project(&filters, aa, "c",
        \\{"at":1,"other":["keep","drop"]}
    )).?);
    try std.testing.expect(try batch.project(&filters, aa, "d", first ++ " false") == null);
    try std.testing.expectEqual(3, batch.used);
    try std.testing.expectEqual(2, batch.dictionary.count);

    // Discard all prior typed slots at the same boundary as drain().
    batch.reset();
    for ("123451") |digit| {
        bytes[6] = digit;
        try std.testing.expect((try batch.project(&filters, aa, "e", &bytes)).?);
    }
    try std.testing.expect(batch.dictionary.bypass);
    try std.testing.expectEqual(8, Probe.calls);
    batch.reset();
    for (0..2) |_| try std.testing.expect((try batch.project(&filters, aa, "f", first)).?);
    try std.testing.expectEqual(9, Probe.calls);
    try std.testing.expectEqual(2, batch.dictionary.hits);
    try std.testing.expectEqual(1, batch.dictionary.saturated_pages);
}

test "time series projected timestamps never reuse a key-dependent inclusion or exclusion" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Rows = TimestampBatch(@import("../../../datetime.zig").rangeNanoseconds);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    var keyed = try Matcher.init(a,
        \\{"bool":{"must":[{"conjuncts":[{"bool":{"must_not":[{"disjuncts":[{"bool":{"should":[{"doc_id":["b"]}]}}]}]}}]}]}}
    );
    defer keyed.deinit();
    const requests = [_]struct { field: []const u8 }{.{ .field = "at" }};
    const row = "{\"at\":1}";
    for ([_]bool{ false, true }) |negative| {
        const filters = if (negative) try Matcher.RowFilters.init(aa, null, &keyed) else try Matcher.RowFilters.init(aa, &keyed, null);
        var batch = (try Rows.init(a, aa, &requests, &filters)).?;
        defer batch.deinit();
        try std.testing.expect(!batch.dictionary.eligible);
        try std.testing.expect((try batch.project(&filters, aa, if (negative) "b" else "a", row)).?);
        try std.testing.expect(!(try batch.project(&filters, aa, if (negative) "a" else "b", row)).?);
        try std.testing.expectEqual(1, batch.used);
    }
}

test "time series projected timestamps preserve hourly bins on repeated and unique pages" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Fold = @import("../aggregations.zig").ExactDateHistograms;
    const dt = @import("../../../datetime.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const aa = arena.allocator();
    var include = try Matcher.init(a,
        \\{"bool":{"must":[{"date_range":{"path":"/at","start_ns":1796083200000000000,"end_ns":1796169600000000000}},
        \\{"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}}]}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(aa, &include, &exclude);
    const hours = [_][]const u8{ "2026-12-01T04:00:00Z", "2026-12-01T16:00:00Z" };
    for ([_]bool{ false, true }) |unique| {
        var fold = try Fold.init(aa, &.{.{ .name = "h", .type = "date_histogram", .field = "at", .calendar_interval = "hour", .min_doc_count = 1 }}, .{});
        var batch = (try Fold.ProjectedBatch.init(a, &fold, &filters)).?;
        defer batch.deinit();

        // #2164's K prefix advances by 12 IDs, alternating hours 04 and 16.
        // The high-cardinality control encodes each ID in centiseconds.
        for (0..64) |i| {
            const temp = scratch.allocator();
            const id = 1204 + 12 * i;
            const key = try std.fmt.allocPrint(temp, "K{d}", .{id});
            const seconds: []const u8 = if (unique) try std.fmt.allocPrint(temp, "{d:0>2}.{d:0>2}", .{ id / 100, id % 100 }) else "00";
            const row = try std.fmt.allocPrint(temp,
                \\{{"at":"2026-12-01T{d:0>2}:00:{s}Z","other":"2026-12-01T00:00:00Z"}}
            , .{ id % 24, seconds });
            try std.testing.expect((try batch.project(&fold, &filters, temp, key, row)).?);
            _ = scratch.reset(.retain_capacity);
        }
        try batch.drain(&fold);
        try std.testing.expectEqual(62, batch.reused_cells);
        try std.testing.expectEqual(@as(u64, if (unique) 0 else 62), batch.rows.dictionary.hits);
        try std.testing.expectEqual(@as(u64, @intFromBool(unique)), batch.rows.dictionary.saturated_pages);
        const bins = (try fold.finish())[0];
        try std.testing.expectEqual(hours.len, bins.len);
        for (hours, bins) |hour, bin| {
            try std.testing.expectEqual(dt.parseRfc3339ToSignedNs(hour).?, bin.instant);
            try std.testing.expectEqual(32, bin.count);
        }
        // Reuse an existing hour with no cell budget left. The first new
        // hour must still stop the page, preserving earlier contributions.
        const h = dt.parseRfc3339ToSignedNs(hours[0]).?;
        fold.budget.remaining_cells = 0;
        const page = [_]?i128{ h, null, h + std.time.ns_per_hour - 1, h + std.time.ns_per_hour, h };
        @memcpy(batch.rows.columns[0][0..page.len], &page);
        batch.rows.used = page.len;
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, batch.drain(&fold));
        try std.testing.expectEqual(34, fold.bins[0].getCount(h));
    }
}

test "time series projected timestamps fold signed boundaries and high cardinality in row order" {
    const Matcher = @import("graph_exec.zig").PreparedPatternFilter;
    const Fold = @import("../aggregations.zig").ExactDateHistograms;
    const hist = @import("../../../search/aggregation.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const filters = try Matcher.RowFilters.init(aa, null, null);
    for ([_][]const u8{ "minute", "hour", "day", "month" }) |interval| {
        var fold = try Fold.init(aa, &.{.{ .name = "h", .type = "date_histogram", .field = "at", .calendar_interval = interval, .min_doc_count = 1 }}, .{});
        var batch = (try Fold.ProjectedBatch.init(a, &fold, &filters)).?;
        defer batch.deinit();
        var scalar = hist.SignedDateHistogramAgg.init(aa, fold.bins[0].interval);
        const h: i128 = std.time.ns_per_hour;
        const d: i128 = std.time.ns_per_day;
        const page = [_]?i128{ -h, -1, 0, null, h - 1, h, h + 1, -d, -2 * d, 2 * d, 3 * d, 4 * d, h, -h, 0 };
        for (page) |maybe| if (maybe) |ns| try scalar.collect(ns);
        @memcpy(batch.rows.columns[0][0..page.len], &page);
        batch.rows.used = page.len;
        try batch.drain(&fold);
        try std.testing.expectEqual(scalar.buckets.count(), fold.bins[0].buckets.count());
        for (try scalar.sortedKeys(aa)) |key| try std.testing.expectEqual(scalar.getCount(key), fold.bins[0].getCount(key));
        const invalid = [_]?i128{ 0, 1, std.math.maxInt(i128), 2 };
        @memcpy(batch.rows.columns[0][0..invalid.len], &invalid);
        batch.rows.used = invalid.len;
        try std.testing.expectError(error.InvalidAggregation, batch.drain(&fold));
        try std.testing.expectEqual(scalar.getCount(0) + 2, fold.bins[0].getCount(0));
    }
}
