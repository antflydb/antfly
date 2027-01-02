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
const builtin = @import("builtin");
const client = @import("client").types;
const sample = @import("options").sample;
const probe = @import("antfly-json");
const reader = @import("options").reader;
const responses = @import("options").responses;
const Allocator = std.mem.Allocator;
const opts: std.json.ParseOptions = .{ .allocate = if (sample == .server) .alloc_if_needed else .alloc_always, .ignore_unknown_fields = true };

fn literal(comptime T: type) []const u8 {
    if (T == []const u8) return "\"a\\nb\"";
    if (T == []const []const u8) return "[\"a\",\"b\"]";
    return switch (@typeInfo(T)) {
        .optional => |o| literal(o.child),
        .int => "17",
        .float => "1.25",
        .bool => "true",
        else => unreachable,
    };
}

fn fixture(comptime T: type) []const u8 {
    comptime {
        var raw: []const u8 = "{";
        for (T.openApiFieldMetadata) |meta| {
            raw = raw ++ "\"" ++ meta[0] ++ "\":" ++ literal(@FieldType(T, meta[1])) ++ ",";
        }
        return raw ++ "\"__unknown\":[null,{}]}";
    }
}

fn parse(comptime T: type, a: Allocator, input: []const u8) !T {
    return switch (reader) {
        .standard => std.json.parseFromSliceLeaky(T, a, input, opts),
        .indexed => blk: {
            var idx = try probe.index(a, input);
            defer idx.deinit(a);
            break :blk probe.decode(T, a, input, opts, idx);
        },
        .descriptor => probe.records.openApi.parseFromSliceLeaky(T, a, input, opts),
        .check, .handler => unreachable,
    };
}

const Case = struct {
    raw: []const u8,
    run: *const fn (Allocator, []const u8) anyerror!void,
};
fn makeCase(comptime T: type, comptime raw: []const u8) Case {
    return .{
        .raw = raw,
        .run = struct {
            fn run(a: Allocator, input: []const u8) !void {
                if (reader == .check) {
                    const expected = try std.json.parseFromSliceLeaky(T, a, input, opts);
                    const actual = try probe.records.openApi.parseFromSliceLeaky(T, a, input, opts);
                    if (sample == .populated) {
                        const before = try std.json.Stringify.valueAlloc(a, expected, .{});
                        const after = try std.json.Stringify.valueAlloc(a, actual, .{});
                        return std.testing.expectEqualStrings(before, after);
                    }
                    try std.testing.expectEqualDeep(expected, actual);
                    if (sample != .flat) return;
                    var idx = try probe.index(a, input);
                    defer idx.deinit(a);
                    try std.testing.expectEqualDeep(expected, try probe.decode(T, a, input, opts, idx));
                    return;
                }
                const result = try parse(T, a, input);
                std.mem.doNotOptimizeAway(&result);
            }
        }.run,
    };
}

// Construct the smallest ordinary payload with required properties. Custom
// schemas may require an explicit fixture. Never time a rejected payload.
fn minimal(comptime T: type, comptime depth: usize) []const u8 {
    if (depth >= 16) return "{}";
    if (T == []const u8) return "\"example\"";
    if (@typeInfo(T) == .@"union") {
        if (@hasField(T, "created_full_text_index")) return "{\"name\":\"example\",\"type\":\"full_text\"}";
        if (@hasField(T, "create_full_text_index_request")) return "{\"type\":\"full_text\"}";
    }
    if (T == std.json.Value) return "{\"key\":1}";
    if (probe.records.openApi.supportsRecord(T)) {
        var raw: []const u8 = "{";
        for (probe.metadata(T), @typeInfo(T).@"struct".field_attrs) |m, attr| {
            if (attr.default_value_ptr != null) continue;
            raw = raw ++ (if (raw.len == 1) "" else ",") ++ "\"" ++ m[0] ++ "\":" ++ minimal(@FieldType(T, m[1]), depth + 1);
        }
        return raw ++ "}";
    }
    return switch (@typeInfo(T)) {
        .optional => "null",
        .int, .float => "1",
        .bool => "true",
        .pointer => |ptr| if (ptr.size == .one) minimal(ptr.child, depth + 1) else "[]",
        .array => "[]",
        .@"union" => |u| minimal(u.field_types[0], depth + 1),
        .@"enum" => "\"" ++ @typeInfo(T).@"enum".field_names[0] ++ "\"",
        else => "{}",
    };
}

// Check the generated owning adapters against std.json outside the timed
// units. Wire comparison avoids comparing opaque allocations in dynamic maps.
fn endpoint(comptime Root: type, comptime name: []const u8, comptime tag: ?[]const u8) Case {
    const T = if (tag) |field| @FieldType(Root, field) else Root;
    const raw = minimal(T, 0);
    if (reader != .check and reader != .handler) return makeCase(T, raw);
    return .{ .raw = raw, .run = struct {
        fn run(a: Allocator, input: []const u8) !void {
            const reference = if (reader == .check) blk: {
                const expected = try std.json.parseFromSliceLeaky(T, a, input, opts);
                const before = try std.json.Stringify.valueAlloc(a, expected, .{});
                if (@typeInfo(T) == .@"struct" and @hasDecl(T, "openApiFieldMetadata")) {
                    const tree = try std.json.parseFromSliceLeaky(std.json.Value, a, input, opts);
                    const converted = try std.json.parseFromValueLeaky(T, a, tree, opts);
                    try std.testing.expectEqualStrings(before, try std.json.Stringify.valueAlloc(a, converted, .{}));
                }
                break :blk before;
            } else {};
            if (sample == .server) {
                const result = try @field(@import("server").server, name)(a, input);
                defer result.deinit();
                if (reader == .handler) return std.mem.doNotOptimizeAway(&result.value);
                return std.testing.expectEqualStrings(reference, try std.json.Stringify.valueAlloc(a, result.value, .{}));
            }
            const status = comptime if (tag) |field| std.fmt.parseInt(u16, field["status_".len..], 10) catch 299 else 200;
            var response = @import("httpx").Response.init(a, status);
            response.body = input;
            var result = try @import("client").ApiResponse(Root).fromResponse(a, &response);
            defer result.deinit();
            if (reader == .handler) return std.mem.doNotOptimizeAway(&result.data);
            const parsed = (result.data orelse return error.NoResponse).value;
            const actual = if (tag) |field| @field(parsed, field) else parsed;
            try std.testing.expectEqualStrings(reference, try std.json.Stringify.valueAlloc(a, actual, .{}));
        }
    }.run };
}

fn addCase(comptime T: type, comptime name: []const u8, all: []Case, count: *usize) void {
    if (@typeInfo(T) == .@"union" and @hasDecl(T, "parseResponse")) {
        for (@typeInfo(T).@"union".field_names) |tag| {
            all[count.*] = endpoint(T, name, tag);
            count.* += 1;
        }
        return;
    }
    all[count.*] = endpoint(T, name, null);
    count.* += 1;
}

fn endpoints() []const Case {
    comptime {
        const Container = if (sample == .server) @import("server").server else @import("client").Client;
        var all: [1024]Case = undefined;
        var count: usize = 0;
        for (std.meta.declarations(Container)) |name| {
            const Fn = @TypeOf(@field(Container, name));
            if (@typeInfo(Fn) != .@"fn") continue;
            const R = @typeInfo(Fn).@"fn".return_type orelse continue;
            if (@typeInfo(R) != .error_union) continue;
            const V = @typeInfo(R).error_union.payload;
            if (@typeInfo(V) != .@"struct") continue;
            if (sample == .server) {
                if (std.mem.endsWith(u8, name, "Body") and @hasField(V, "value")) addCase(@FieldType(V, "value"), name, &all, &count);
            } else if (@hasField(V, "data")) {
                addCase(@FieldType(@typeInfo(@FieldType(V, "data")).optional.child, "value"), name, &all, &count);
            }
        }
        if (count < 100) @compileError("incomplete endpoint corpus");
        const result = all[0..count].*;
        return &result;
    }
}

const mixed = [_]Case{
    makeCase(client.BatchResponse,
        \\{"status":"committed","inserted":4,"failure":{"code":"pending","message":"retry","retryable":true},"seeds":[{"key":"a","outcome":"ok"},{"key":"b","outcome":"failed","error":"no data"}]}
    ),
    makeCase(client.AgentContextEvent,
        \\{"counting_method":"local","latency_ms":17,"diagnostics":{"batches":4,"original_input_tokens":540,"summary_input_tokens":180},"other":[null,{"ignored":true}]}
    ),
    makeCase(client.BatchRequest,
        \\{"deletes":["first","second"],"sync_level":"write","commit_requires":"none","validate_only":true}
    ),
};

// Exercise the owning HTTP adapters with real payloads. Raw server decoding
// uses the identical generated type, input lifetime and parse options.
fn requestCase(comptime parseBody: anytype, comptime raw: []const u8, comptime own: bool) Case {
    return .{ .raw = raw, .run = struct {
        fn run(a: Allocator, input: []const u8) !void {
            const T = @FieldType(@typeInfo(@typeInfo(@TypeOf(parseBody)).@"fn".return_type.?).error_union.payload, "value");
            const options = std.json.ParseOptions{ .ignore_unknown_fields = true };
            if (own) {
                const result = try parseBody(a, input);
                defer result.deinit();
                std.mem.doNotOptimizeAway(&result.value);
                if (reader == .check) {
                    const direct = try probe.openApi.parseFromSliceLeaky(T, a, input, options);
                    try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, direct, .{}), try std.json.Stringify.valueAlloc(a, result.value, .{}));
                }
            } else {
                const value = try probe.openApi.parseFromSliceLeaky(T, a, input, options);
                std.mem.doNotOptimizeAway(&value);
            }
        }
    }.run };
}

fn responseCase(comptime status: u16, comptime raw: []const u8) Case {
    return .{ .raw = raw, .run = struct {
        fn run(a: Allocator, input: []const u8) !void {
            var response = @import("httpx").Response.init(a, status);
            if (status != 204) response.body = input;
            var result = try @import("client").ApiResponse(client.QueryResult).fromResponse(a, &response);
            defer result.deinit();
            if (result.status_code != status or (result.data != null) != (status == 200)) return error.InvalidResponse;
            std.mem.doNotOptimizeAway(&result);
            if (reader == .check and status == 200) {
                const expected = try std.json.parseFromSliceLeaky(client.QueryResult, a, input, opts);
                try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, expected, .{}), try std.json.Stringify.valueAlloc(a, result.data.?.value, .{}));
            }
        }
    }.run };
}

const arena_batch = 16;

// Keep the timed loop and its clocks independent of the generated decoder's
// code layout. Both binaries release the actual arenas populated by the parser.
noinline fn cleanupArenas(arenas: *const [arena_batch]*std.heap.ArenaAllocator, a: Allocator) align(64) u64 {
    const start = nowNs();
    for (0..arena_batch) |i| {
        const arena = arenas[arena_batch - 1 - i];
        arena.deinit();
        a.destroy(arena);
    }
    return nowNs() - start;
}

// As with cleanup, keep the timed dispatch loop on its own cache line
// when the generated request decoder changes size.
noinline fn dispatchResponses(arenas: *const [arena_batch]*std.heap.ArenaAllocator, a: Allocator) align(64) !u64 {
    // A no-op response hook separates successful HTTP dispatch from JSON
    // decoding. Each result uses an arena allocated in the setup phase and
    // released by the cleanup phase below. The benchmark is single-threaded.
    const Dispatch = union(enum) {
        code: u16,
        var ready: *std.heap.ArenaAllocator = undefined;
        pub noinline fn parseResponse(_: Allocator, status: u16, _: []const u8) !std.json.Parsed(@This()) {
            return .{ .arena = ready, .value = .{ .code = status } };
        }
    };
    const start = nowNs();
    for (arenas) |arena| {
        Dispatch.ready = arena;
        var http = @import("httpx").Response.init(a, 200);
        http.body = "{}";
        const result = try @import("client").ApiResponse(Dispatch).fromResponse(a, &http);
        std.mem.doNotOptimizeAway(&result);
    }
    return nowNs() - start;
}

// Batch the phases so reading the clock is outside the per-request cost.
// Deinitialize in reverse order to allow the fixed buffer to reclaim storage.
fn arenaPhases() !void {
    const data = @import("populated.zig");
    const Arena = std.heap.ArenaAllocator;
    const count = arena_batch;
    const rounds = if (builtin.mode == .debug) 4 else 32;
    var arenas: [count]*Arena = undefined;
    var storage: [1024 * 1024]u8 align(64) = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&storage);
    const a = pool.allocator();
    var elapsed = [_]u64{ 0, 0, 0, 0 };
    for (0..rounds) |_| {
        pool.reset();
        const t0 = nowNs();
        for (&arenas) |*slot| {
            slot.* = try a.create(Arena);
            slot.*.* = Arena.init(a);
        }
        const t1 = nowNs();
        elapsed[3] += try dispatchResponses(&arenas, a);
        const classified = nowNs();
        for (arenas) |arena| {
            const request = try probe.openApi.parseFromSliceLeaky(client.QueryRequest, arena.allocator(), data.query, .{ .ignore_unknown_fields = true });
            std.mem.doNotOptimizeAway(&request);
        }
        const t2 = nowNs();
        elapsed[2] += cleanupArenas(&arenas, a);
        elapsed[1] += t2 - classified;
        elapsed[0] += t1 - t0;
    }
    for ([_][]const u8{ "ArenaInit", "ArenaDecode", "ArenaCleanup", "SuccessDispatch" }, elapsed) |label, ns| {
        // Whole ns/op would quantize a 5 ns phase in 20% steps.
        const ops = count * rounds;
        std.debug.print("{s} {d}.{d:0>3} 0\n", .{ label, ns / ops, (ns % ops) * 1000 / ops });
    }
}

fn checkRecordResponse() !void {
    const Row = struct { name: []const u8 };
    const Response = @import("client").ApiResponse(Row);
    const a = std.heap.page_allocator;
    var input = "{\"name\":\"abc\"}".*;
    var http = @import("httpx").Response.init(a, 201);
    http.body = &input;
    var created = try Response.fromResponse(a, &http);
    defer created.deinit();
    @memset(&input, 0);
    try std.testing.expectEqualStrings("abc", created.data.?.value.name);
    try std.testing.expectEqual(201, created.status_code);

    http = .init(a, 205);
    var empty = try Response.fromResponse(a, &http);
    defer empty.deinit();
    try std.testing.expect(empty.data == null and empty.err_body == null);

    http = .init(a, 409);
    http.body = try a.dupe(u8, "conflict");
    http.body_owned = true;
    var failed = try Response.fromResponse(a, &http);
    defer failed.deinit();
    try std.testing.expectEqualStrings("conflict", failed.err_body.?);
    try std.testing.expect(failed.data == null and http.body == null);

    http = .init(a, 200);
    try std.testing.expectError(error.InvalidApiResponse, Response.fromResponse(a, &http));
    http = .init(a, 200);
    http.body = "{";
    try std.testing.expectError(error.InvalidApiResponse, Response.fromResponse(a, &http));
    http = .init(a, 200);
    http.body = "{}";
    try std.testing.expectError(error.OutOfMemory, Response.fromResponse(std.testing.failing_allocator, &http));
}

pub fn main() !void {
    @setEvalBranchQuota(12_000_000);
    if (sample == .populated) {
        const data = @import("populated.zig");
        if (reader == .handler or reader == .check) {
            if (reader == .check) try checkRecordResponse();
            const server = @import("server").server;
            const transport = comptime [_]Case{
                requestCase(server.parseQueryTableBody, data.query, true),
                requestCase(server.parseQueryTableBody, data.query, false),
                requestCase(server.parseBatchWriteBody, data.batch, true),
                requestCase(server.parseBatchWriteBody, data.batch, false),
                responseCase(200, data.results),
                responseCase(204, ""),
            };
            try data.run(&transport, &.{ "QueryOwned", "QueryBorrowed", "BatchOwned", "BatchBorrowed", "ResultsOwned", "NoContent" }, reader == .check, nowNs);
            if (reader == .handler) return arenaPhases();
        }
        const populated = comptime [_]Case{
            makeCase(client.QueryRequest, data.query),
            makeCase(client.QueryResult, data.results),
            makeCase(client.BatchRequest, data.batch),
            makeCase(client.InferenceServerConfig, data.inference),
            makeCase(client.ChatGPTOutcome, data.escapes),
            makeCase(client.ChatGPTOutcome, data.escaped_strings),
            makeCase(struct { id: u64 = 0 }, data.unknown_fields),
            makeCase(client.QueryRequest, "{}"),
            makeCase(struct { values: []const f64 }, data.numbers),
        };
        return data.run(&populated, &data.labels, reader == .check, nowNs);
    }
    const cases: []const Case = comptime if (sample == .mixed) &mixed else if (sample != .flat) endpoints() else blk: {
        // Fixed sample of the six eligible types returned directly by client
        // methods at 12b4ea2dec. Keep the small deployment case comparable
        // when the larger schema corpus changes.
        const names = if (responses) [_][]const u8{
            "ChatGPTOutcome",              "DocumentArtifactReprocessResponse", "InferenceTranscriptionSession",
            "StoreRootEnrollmentIdentity", "SuccessMessage",                    "TransactionSessionCleanupResponse",
        } else std.meta.declarations(client);
        var all: [names.len]Case = undefined;
        var count = 0;
        for (names) |name| {
            const T = @field(client, name);
            if (@TypeOf(T) != type or !probe.flat(T)) continue;
            all[count] = makeCase(T, fixture(T));
            count += 1;
        }
        if (count < (if (responses) 6 else 100)) @compileError("expected a representative record corpus");
        const result = all[0..count].*;
        break :blk &result;
    };
    var storage: [128 * 1024]u8 = undefined;
    var arena = std.heap.FixedBufferAllocator.init(&storage);
    if (reader == .check and sample == .server) {
        const metadata = @import("metadata");
        inline for (.{ metadata.BackupRequest, metadata.RestoreRequest, metadata.ClusterBackupRequest, metadata.ClusterRestoreRequest, metadata.AgentContextEvent }) |T| {
            arena.reset();
            const input = comptime minimal(T, 0);
            const standard = try std.json.parseFromSliceLeaky(T, arena.allocator(), input, .{});
            const parsed = try probe.openApi.parseFromSlice(T, arena.allocator(), input, .{});
            defer parsed.deinit();
            try std.testing.expectEqualDeep(standard, parsed.value);
        }
    }
    const repetitions = if (builtin.mode == .debug) 25 else 400;
    const n = if (reader == .check) 1 else repetitions * (if (responses or sample == .mixed) 40 else 1);
    const start = nowNs();
    for (0..n) |_| {
        for (cases) |*case| {
            arena.reset();
            try case.run(arena.allocator(), case.raw);
        }
    }
    std.debug.print("Records{d} {d} 0\n", .{ cases.len, (nowNs() - start) / (n * cases.len) });
}

fn nowNs() u64 {
    const clock_id: std.posix.clockid_t = switch (builtin.os.tag) {
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => std.posix.CLOCK.UPTIME_RAW,
        else => std.posix.CLOCK.MONOTONIC,
    };
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(clock_id, &ts))) {
        .SUCCESS => return @intCast(@as(u128, @intCast(ts.sec)) * std.time.ns_per_s + @as(u128, @intCast(ts.nsec))),
        else => return 0,
    }
}
