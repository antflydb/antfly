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

pub const header = "storage-sim-fixture-v1";

pub const Fixture = struct {
    pub const Field = struct {
        key: []u8,
        value: []u8,
    };

    mode: ?[]u8 = null,
    label: ?[]u8 = null,
    case_label: ?[]u8 = null,
    origin_seed: ?[]u8 = null,
    phase: ?[]u8 = null,
    expectation: ?[]u8 = null,
    no_sync: ?[]u8 = null,
    commit_backend: ?[]u8 = null,
    extra_fields: std.ArrayListUnmanaged(Field) = .empty,
    comments: std.ArrayListUnmanaged([]u8) = .empty,
    actions: std.ArrayListUnmanaged([]u8) = .empty,
    crash_action: ?[]u8 = null,

    pub fn deinit(self: *Fixture, allocator: std.mem.Allocator) void {
        freeOptional(allocator, &self.mode);
        freeOptional(allocator, &self.label);
        freeOptional(allocator, &self.case_label);
        freeOptional(allocator, &self.origin_seed);
        freeOptional(allocator, &self.phase);
        freeOptional(allocator, &self.expectation);
        freeOptional(allocator, &self.no_sync);
        freeOptional(allocator, &self.commit_backend);
        freeOptional(allocator, &self.crash_action);
        for (self.extra_fields.items) |field| {
            allocator.free(field.key);
            allocator.free(field.value);
        }
        self.extra_fields.deinit(allocator);
        for (self.comments.items) |line| allocator.free(line);
        self.comments.deinit(allocator);
        for (self.actions.items) |line| allocator.free(line);
        self.actions.deinit(allocator);
        self.* = undefined;
    }
};

pub fn parse(allocator: std.mem.Allocator, raw: []const u8) !Fixture {
    var lines = std.mem.splitScalar(u8, raw, '\n');
    const fixture_header = std.mem.trim(u8, lines.next() orelse return error.InvalidFixture, " \t\r");
    if (!std.mem.eql(u8, fixture_header, header)) {
        return error.InvalidFixture;
    }

    var fixture: Fixture = .{};
    errdefer fixture.deinit(allocator);

    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r");
        if (line.len == 0) continue;
        if (line[0] == '#') {
            try fixture.comments.ensureUnusedCapacity(allocator, 1);
            fixture.comments.appendAssumeCapacity(try allocator.dupe(u8, line));
            continue;
        }
        if (std.mem.startsWith(u8, line, "action ")) {
            try fixture.actions.ensureUnusedCapacity(allocator, 1);
            fixture.actions.appendAssumeCapacity(try allocator.dupe(u8, line["action ".len..]));
            continue;
        }
        if (std.mem.startsWith(u8, line, "crash_action ")) {
            try setOwnedField(allocator, &fixture.crash_action, line["crash_action ".len..]);
            continue;
        }
        if (std.mem.startsWith(u8, line, "expectation ")) {
            try setOwnedField(allocator, &fixture.expectation, line["expectation ".len..]);
            continue;
        }

        const space_index = std.mem.indexOfScalar(u8, line, ' ') orelse return error.InvalidFixture;
        const key = line[0..space_index];
        const value = line[space_index + 1 ..];

        if (std.mem.eql(u8, key, "mode")) {
            try setOwnedField(allocator, &fixture.mode, value);
            continue;
        }
        if (std.mem.eql(u8, key, "label")) {
            try setOwnedField(allocator, &fixture.label, value);
            continue;
        }
        if (std.mem.eql(u8, key, "case_label")) {
            try setOwnedField(allocator, &fixture.case_label, value);
            continue;
        }
        if (std.mem.eql(u8, key, "origin_seed")) {
            try setOwnedField(allocator, &fixture.origin_seed, value);
            continue;
        }
        if (std.mem.eql(u8, key, "phase")) {
            try setOwnedField(allocator, &fixture.phase, value);
            continue;
        }
        if (std.mem.eql(u8, key, "no_sync")) {
            try setOwnedField(allocator, &fixture.no_sync, value);
            continue;
        }
        if (std.mem.eql(u8, key, "commit_backend")) {
            try setOwnedField(allocator, &fixture.commit_backend, value);
            continue;
        }

        try appendExtraField(allocator, &fixture, key, try allocator.dupe(u8, value));
    }

    if (fixture.mode == null) return error.InvalidFixture;
    if (fixture.label == null and fixture.case_label != null) {
        try setOwnedField(allocator, &fixture.label, fixture.case_label.?);
    }
    if (fixture.case_label == null and fixture.label != null) {
        try setOwnedField(allocator, &fixture.case_label, fixture.label.?);
    }
    return fixture;
}

pub fn render(allocator: std.mem.Allocator, fixture: *const Fixture) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    try out.appendSlice(allocator, header ++ "\n");
    for (fixture.comments.items) |comment| {
        try appendFormat(allocator, &out, "{s}\n", .{comment});
    }
    if (fixture.comments.items.len != 0) try out.append(allocator, '\n');

    try appendFormat(allocator, &out, "mode {s}\n", .{fixture.mode orelse return error.InvalidFixture});
    if (fixture.label) |label| try appendFormat(allocator, &out, "label {s}\n", .{label});
    if (fixture.case_label) |case_label| try appendFormat(allocator, &out, "case_label {s}\n", .{case_label});
    if (fixture.origin_seed) |seed| try appendFormat(allocator, &out, "origin_seed {s}\n", .{seed});
    if (fixture.phase) |phase| try appendFormat(allocator, &out, "phase {s}\n", .{phase});
    if (fixture.expectation) |expectation| try appendFormat(allocator, &out, "expectation {s}\n", .{expectation});
    if (fixture.no_sync) |value| try appendFormat(allocator, &out, "no_sync {s}\n", .{value});
    if (fixture.commit_backend) |value| try appendFormat(allocator, &out, "commit_backend {s}\n", .{value});
    for (fixture.extra_fields.items) |field| {
        try appendFormat(allocator, &out, "{s} {s}\n", .{ field.key, field.value });
    }
    try out.append(allocator, '\n');

    for (fixture.actions.items) |action| {
        try appendFormat(allocator, &out, "action {s}\n", .{action});
    }
    if (fixture.crash_action) |crash_action| {
        try appendFormat(allocator, &out, "crash_action {s}\n", .{crash_action});
    }

    return out.toOwnedSlice(allocator);
}

/// Publish a complete replay before either a fixture reader or --latest can see it.
pub fn writeArtifact(io: std.Io, dir: std.Io.Dir, path: []const u8, contents: []const u8, replace: bool) !void {
    var file = try dir.createFileAtomic(io, path, .{ .replace = replace });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, contents);
    if (replace) try file.replace(io) else try file.link(io);
}

test "artifact publication preserves an existing fixture unless replacement is requested" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeArtifact(io, tmp.dir, "replay.fixture", "first", false);
    try std.testing.expectError(error.PathAlreadyExists, writeArtifact(io, tmp.dir, "replay.fixture", "later", false));
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("first", try tmp.dir.readFile(io, "replay.fixture", &buf));
    try writeArtifact(io, tmp.dir, "replay.fixture", "later", true);
    try std.testing.expectEqualStrings("later", try tmp.dir.readFile(io, "replay.fixture", &buf));
}

pub fn normalizeStem(allocator: std.mem.Allocator, stem: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    var prev_dash = false;
    for (stem) |ch| {
        if (std.ascii.isAlphanumeric(ch)) {
            try out.append(allocator, std.ascii.toLower(ch));
            prev_dash = false;
            continue;
        }
        if (ch == '-' or ch == '_' or ch == ' ' or ch == '.') {
            if (!prev_dash and out.items.len != 0) {
                try out.append(allocator, '-');
                prev_dash = true;
            }
        }
    }

    while (out.items.len > 0 and out.items[out.items.len - 1] == '-') {
        _ = out.pop();
    }
    if (out.items.len == 0) return error.InvalidFixture;
    return out.toOwnedSlice(allocator);
}

pub fn extraFieldValue(fixture: *const Fixture, key: []const u8) ?[]const u8 {
    for (fixture.extra_fields.items) |field| {
        if (std.mem.eql(u8, field.key, key)) return field.value;
    }
    return null;
}

pub fn parseOptionalUnsignedExtraField(
    comptime T: type,
    fixture: *const Fixture,
    key: []const u8,
) !?T {
    const value = extraFieldValue(fixture, key) orelse return null;
    return try std.fmt.parseUnsigned(T, value, 10);
}

pub fn parseOptionalEnumTagExtraField(
    comptime T: type,
    fixture: *const Fixture,
    key: []const u8,
) !?T {
    const value = extraFieldValue(fixture, key) orelse return null;
    return std.meta.stringToEnum(T, value) orelse error.InvalidFixture;
}

fn appendExtraField(allocator: std.mem.Allocator, fixture: *Fixture, key: []const u8, owned_value: []u8) !void {
    errdefer allocator.free(owned_value);
    try fixture.extra_fields.ensureUnusedCapacity(allocator, 1);
    fixture.extra_fields.appendAssumeCapacity(.{ .key = try allocator.dupe(u8, key), .value = owned_value });
}

pub fn appendOptionalUnsignedExtraField(
    allocator: std.mem.Allocator,
    fixture: *Fixture,
    key: []const u8,
    value: anytype,
) !void {
    if (value) |unwrapped| {
        try appendExtraField(allocator, fixture, key, try std.fmt.allocPrint(allocator, "{d}", .{unwrapped}));
    }
}

pub fn appendOptionalEnumTagExtraField(
    allocator: std.mem.Allocator,
    fixture: *Fixture,
    key: []const u8,
    value: anytype,
) !void {
    if (value) |unwrapped| {
        try appendExtraField(allocator, fixture, key, try allocator.dupe(u8, @tagName(unwrapped)));
    }
}

pub fn expectFieldEqual(
    fixture_name: []const u8,
    comptime field_name: []const u8,
    expected: anytype,
    actual: @TypeOf(expected),
) !void {
    if (std.meta.eql(expected, actual)) return;

    switch (@typeInfo(@TypeOf(expected))) {
        .@"enum" => std.debug.print(
            "storage sim fixture {s}: expected {s}={s}, found {s}\n",
            .{ fixture_name, field_name, @tagName(expected), @tagName(actual) },
        ),
        .int, .comptime_int => std.debug.print(
            "storage sim fixture {s}: expected {s}={d}, found {d}\n",
            .{ fixture_name, field_name, expected, actual },
        ),
        .bool => std.debug.print(
            "storage sim fixture {s}: expected {s}={any}, found {any}\n",
            .{ fixture_name, field_name, expected, actual },
        ),
        else => @compileError("unsupported fixture expectation type"),
    }
    return error.TestExpectedEqual;
}

fn appendFormat(
    allocator: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    comptime fmt: []const u8,
    args: anytype,
) !void {
    const rendered = try std.fmt.allocPrint(allocator, fmt, args);
    defer allocator.free(rendered);
    try out.appendSlice(allocator, rendered);
}

fn setOwnedField(allocator: std.mem.Allocator, field: *?[]u8, value: []const u8) !void {
    const replacement = try allocator.dupe(u8, value);
    if (field.*) |prev| allocator.free(prev);
    field.* = replacement;
}

fn freeOptional(allocator: std.mem.Allocator, field: *?[]u8) void {
    if (field.*) |value| allocator.free(value);
    field.* = null;
}

pub fn reduceFailingSequence(
    comptime Action: type,
    allocator: std.mem.Allocator,
    original: []const Action,
    replayer: anytype,
) ![]Action {
    var best = try allocator.dupe(Action, original);
    errdefer allocator.free(best);

    const failure = replayError(Action, best, replayer) orelse return best;

    var granularity: usize = 2;
    while (best.len > 1) {
        const chunk_size = @max(@divFloor(best.len, granularity), 1);
        var progress = false;
        var start: usize = 0;

        while (start < best.len) : (start += chunk_size) {
            const end = @min(start + chunk_size, best.len);
            if (end == start) break;

            const candidate = try removeRange(Action, allocator, best, start, end);
            const candidate_failure = replayError(Action, candidate, replayer);
            if (candidate_failure == null or candidate_failure.? != failure) {
                allocator.free(candidate);
                continue;
            }

            allocator.free(best);
            best = candidate;
            progress = true;
            granularity = 2;
            break;
        }

        if (progress) continue;
        if (granularity >= best.len) break;
        granularity = @min(best.len, granularity * 2);
    }

    return best;
}

fn replayError(comptime Action: type, actions: []const Action, replayer: anytype) ?anyerror {
    _ = replayer.replay(actions) catch |err| return err;
    return null;
}

fn removeRange(
    comptime Action: type,
    allocator: std.mem.Allocator,
    actions: []const Action,
    start: usize,
    end: usize,
) ![]Action {
    const removed = end - start;
    const out = try allocator.alloc(Action, actions.len - removed);
    @memcpy(out[0..start], actions[0..start]);
    @memcpy(out[start..], actions[end..]);
    return out;
}

test "reduceFailingSequence removes unrelated actions" {
    const allocator = std.testing.allocator;
    const Action = u8;
    const actions = [_]Action{ 1, 2, 9, 3, 4 };

    const Replayer = struct {
        fn replay(_: @This(), candidate: []const Action) !void {
            if (std.mem.indexOfScalar(u8, candidate, 9) != null) return error.ScheduleFailed;
            return error.InvalidFixture;
        }
    };

    const reduced = try reduceFailingSequence(Action, allocator, &actions, Replayer{});
    defer allocator.free(reduced);

    try std.testing.expectEqual(@as(usize, 1), reduced.len);
    try std.testing.expectEqual(@as(Action, 9), reduced[0]);
}

test "fixture parsing releases partial fields at every allocation failure" {
    const Runner = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var fixture = try parse(allocator, header ++ "\n# replay\nmode wal\nmode persistent\naction close\ncase_label example\ncustom extra\n");
            defer fixture.deinit(allocator);
            try appendOptionalUnsignedExtraField(allocator, &fixture, "count", @as(?u32, 1));
            try appendOptionalEnumTagExtraField(allocator, &fixture, "kind", @as(?enum { replay }, .replay));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}
