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

//! Simple runtime-filtering test runner for debug tooling.
//!
//! Zig's default test runner does not accept test filters at runtime. The Metal
//! crash-debug script uses this runner to build one all-tests binary, then run
//! filtered chunks as separate processes with Metal validation enabled.

const builtin = @import("builtin");
const std = @import("std");
const platform = @import("antfly_platform");

// Match the engine runner's diagnostic allocator policy. Debug-info caches
// remain process-owned, but temporary DWARF unwind buffers must be reclaimable
// rather than accumulating in the default debug arena across allocation tests.
pub const debug = struct {
    pub fn getDebugInfoAllocator() std.mem.Allocator {
        return platform.allocator.processAllocator(platform.allocator.concurrentFallback());
    }
};

var log_err_count: usize = 0;
var expected_error_log_count: usize = 0;

// Same exact-count test-only contract as antfly-embedded/test_runner.zig.
pub export fn antfly_test_expect_error_logs(count: usize) callconv(.c) void {
    expected_error_log_count += count;
}

pub const std_options: std.Options = .{
    .logFn = log,
};

pub fn main(init: std.process.Init.Minimal) !void {
    const allocator = std.heap.page_allocator;
    const args = try init.args.toSlice(allocator);
    defer allocator.free(args);

    var filters: std.ArrayList([]const u8) = .empty;
    defer filters.deinit(allocator);
    var skip_filters: std.ArrayList([]const u8) = .empty;
    defer skip_filters.deinit(allocator);

    var reverse_order = false;
    var allow_empty_filtered_suite = false;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--listen=-")) {
            continue;
        } else if (std.mem.eql(u8, arg, "--allow-empty-filtered-suite")) {
            allow_empty_filtered_suite = true;
        } else if (std.mem.eql(u8, arg, "--reverse-test-order")) {
            reverse_order = true;
        } else if (std.mem.startsWith(u8, arg, "--seed=")) {
            std.testing.random_seed = std.fmt.parseUnsigned(u32, arg["--seed=".len..], 0) catch
                @panic("unable to parse --seed command line argument");
        } else if (std.mem.startsWith(u8, arg, "--cache-dir=")) {
            continue;
        } else if (std.mem.startsWith(u8, arg, "--test-filter=")) {
            const filter = arg["--test-filter=".len..];
            if (filter.len == 0) @panic("missing value after --test-filter=");
            try filters.append(allocator, filter);
        } else if (std.mem.eql(u8, arg, "--test-filter")) {
            i += 1;
            if (i >= args.len or args[i].len == 0) @panic("missing value after --test-filter");
            try filters.append(allocator, args[i]);
        } else if (std.mem.startsWith(u8, arg, "--skip-test-filter=")) {
            const filter = arg["--skip-test-filter=".len..];
            if (filter.len == 0) @panic("missing value after --skip-test-filter=");
            try skip_filters.append(allocator, filter);
        } else if (std.mem.eql(u8, arg, "--skip-test-filter")) {
            i += 1;
            if (i >= args.len or args[i].len == 0) @panic("missing value after --skip-test-filter");
            try skip_filters.append(allocator, args[i]);
        } else if (std.mem.startsWith(u8, arg, "--")) {
            std.debug.panic("unrecognized command line argument: {s}", .{arg});
        } else {
            try filters.append(allocator, arg);
        }
    }

    const test_fn_list = builtin.test_functions;
    // A `-Dtest-architectures` binary carries this marker test (see
    // src/architectures/built.zig); gates must run every family's tests.
    if (getenvSpan("ANTFLY_GATE") != null) for (test_fn_list) |test_fn| {
        if (std.mem.indexOf(u8, test_fn.name, "-Dtest-architectures pruned build") != null) {
            std.debug.print("ANTFLY_GATE is set but this test binary was built with -Dtest-architectures; gates need the full test binary\n", .{});
            std.process.exit(2);
        }
    };
    const list_tests_path = getenvSpan("ANTFLY_INFERENCE_TEST_LIST_FILE");
    if (list_tests_path) |path| {
        try writeSelectedRuntimeTests(path, test_fn_list, filters.items, skip_filters.items);
        return;
    }
    const runtime_offset = getenvUsize("ANTFLY_INFERENCE_TEST_RUNTIME_OFFSET") orelse 0;
    const runtime_limit = getenvUsize("ANTFLY_INFERENCE_TEST_RUNTIME_LIMIT") orelse std.math.maxInt(usize);
    // As in the antfly-embedded runner: every allocation is tracked, and only
    // the stack recorded for each report is opt-in.
    const alloc_traces = getenvFlag("ANTFLY_TEST_ALLOC_TRACES");
    const deep_alloc_traces = getenvFlag("ANTFLY_TEST_DEEP_ALLOC_TRACES");
    var allocator_options: std.heap.SafeAllocator.Options = .{ .stack_trace_frames = 0 };
    if (alloc_traces) allocator_options.stack_trace_frames = (std.heap.SafeAllocator.Options{}).stack_trace_frames;
    if (deep_alloc_traces) allocator_options.stack_trace_frames = 32;
    var progress_io = std.Io.Threaded.init(allocator, .{});
    defer progress_io.deinit();
    const progress = RuntimeProgress.open(allocator, progress_io.io(), args);
    defer if (progress) |p| p.file.close(p.io);

    var matched_count: usize = 0;
    var selected_count: usize = 0;
    var ok_count: usize = 0;
    var skip_count: usize = 0;
    var fail_count: usize = 0;
    var leak_count: usize = 0;

    for (0..test_fn_list.len) |position| {
        const index = if (reverse_order) test_fn_list.len - 1 - position else position;
        const test_fn = test_fn_list[index];
        if (!matchesSelected(test_fn.name, filters.items, skip_filters.items)) continue;
        matched_count += 1;
        if (matched_count <= runtime_offset) continue;
        if (selected_count >= runtime_limit) break;
        selected_count += 1;

        if (progress) |p| p.record("START", test_fn.name);
        std.testing.allocator_instance = .init(std.heap.page_allocator, allocator_options);
        std.testing.io_instance = .init(std.testing.allocator, .{
            .argv0 = .init(init.args),
            .environ = init.environ,
        });
        std.testing.environ = init.environ;
        std.testing.log_level = .warn;
        log_err_count = 0;
        expected_error_log_count = 0;

        writeRuntimeTestProgress(selected_count, test_fn.name);
        std.debug.print("{d}/{d} {s}...", .{ selected_count, test_fn_list.len, test_fn.name });
        if (test_fn.func()) |_| {
            ok_count += 1;
            std.debug.print("OK\n", .{});
        } else |err| switch (err) {
            error.SkipZigTest => {
                skip_count += 1;
                std.debug.print("SKIP\n", .{});
            },
            else => {
                fail_count += 1;
                std.debug.print("FAIL ({t})\n", .{err});
                if (@errorReturnTrace()) |trace| std.debug.dumpErrorReturnTrace(trace);
            },
        }

        if (progress) |p| p.record("IO_DEINIT", test_fn.name);
        std.testing.io_instance.deinit();
        if (progress) |p| p.record("ALLOCATOR_DEINIT", test_fn.name);
        if (std.testing.allocator_instance.deinit() != 0) {
            leak_count += 1;
            if (!alloc_traces and !deep_alloc_traces)
                std.debug.print("{s} leaked; rerun with ANTFLY_TEST_ALLOC_TRACES=1 for allocation stack traces\n", .{test_fn.name});
        }
        if (progress) |p| p.record("DONE", test_fn.name);
        if (log_err_count != expected_error_log_count) {
            std.debug.print("Expected {d} error logs, observed {d}: {s}\n", .{ expected_error_log_count, log_err_count, test_fn.name });
            fail_count += 1;
        }
    }

    if (selected_count == 0) {
        if (allow_empty_filtered_suite and filters.items.len != 0 and matched_count == 0) {
            std.debug.print("No companion tests matched focused runtime filters.\n", .{});
            return;
        }
        std.debug.print("No tests matched runtime filters.\n", .{});
        std.process.exit(1);
    }
    if (fail_count == 0 and leak_count == 0) {
        std.debug.print("{d} selected; {d} passed; {d} skipped.\n", .{ selected_count, ok_count, skip_count });
        return;
    }
    std.debug.print("{d} selected; {d} passed; {d} skipped; {d} failed; {d} leaked.\n", .{
        selected_count,
        ok_count,
        skip_count,
        fail_count,
        leak_count,
    });
    std.process.exit(1);
}

// Share CI's progress directory with Antfly's runner. Each process owns a log,
// and its diagnostic I/O outlives per-test I/O, including blocked teardown.
const RuntimeProgress = struct {
    io: std.Io,
    file: std.Io.File,

    fn open(alloc: std.mem.Allocator, io: std.Io, args: []const []const u8) ?RuntimeProgress {
        const directory = getenvSpan("ANTFLY_TEST_LOG_DIR") orelse return null;
        const pid = platform.process.currentId() orelse return null;
        const path = std.fmt.allocPrint(alloc, "{s}/inference-test-{d}.log", .{ directory, pid }) catch
            @panic("cannot allocate test progress path");
        defer alloc.free(path);
        const file = std.Io.Dir.cwd().createFile(io, path, .{}) catch |err|
            std.debug.panic("cannot create test progress log {s}: {t}", .{ path, err });
        const result: RuntimeProgress = .{ .io = io, .file = file };
        for (args) |arg| result.record("ARG", arg);
        return result;
    }

    fn record(self: RuntimeProgress, phase: []const u8, name: []const u8) void {
        for ([_][]const u8{ phase, "\t", name, "\n" }) |bytes| {
            self.file.writeStreamingAll(self.io, bytes) catch |err|
                std.debug.panic("cannot write test progress log: {t}", .{err});
        }
    }
};

fn matchesAnyFilter(name: []const u8, filters: []const []const u8) bool {
    for (filters) |filter| {
        if (filter.len == 0) continue;
        if (if (filter[0] == '^') std.mem.startsWith(u8, name, filter[1..]) else std.mem.indexOf(u8, name, filter) != null) return true;
    }
    return false;
}

fn matchesSelected(
    name: []const u8,
    filters: []const []const u8,
    skip_filters: []const []const u8,
) bool {
    if (filters.len != 0 and !matchesAnyFilter(name, filters)) return false;
    return !matchesAnyFilter(name, skip_filters);
}

fn getenvSpan(comptime name: [:0]const u8) ?[]const u8 {
    const value = platform.env.getenvSlice(name) orelse return null;
    if (value.len == 0) return null;
    return value;
}

fn getenvFlag(comptime name: [:0]const u8) bool {
    const value = getenvSpan(name) orelse return false;
    return value.len != 0 and !std.mem.eql(u8, value, "0") and !std.ascii.eqlIgnoreCase(value, "false");
}

fn getenvUsize(comptime name: [:0]const u8) ?usize {
    const value = getenvSpan(name) orelse return null;
    return std.fmt.parseUnsigned(usize, value, 10) catch null;
}

fn writeSelectedRuntimeTests(
    path: []const u8,
    test_fn_list: []const std.builtin.TestFn,
    filters: []const []const u8,
    skip_filters: []const []const u8,
) !void {
    var file = try std.Io.Dir.createFileAbsolute(std.testing.io, path, .{ .truncate = true });
    defer file.close(std.testing.io);

    var buf: [4096]u8 = undefined;
    var writer = file.writer(std.testing.io, &buf);
    for (test_fn_list) |test_fn| {
        if (!matchesSelected(test_fn.name, filters, skip_filters)) continue;
        try writer.interface.writeAll(test_fn.name);
        try writer.interface.writeAll("\n");
    }
    try writer.end();
    try fsyncFile(file.handle);
}

fn writeRuntimeTestProgress(index: usize, name: []const u8) void {
    if (getenvSpan("ANTFLY_INFERENCE_TEST_CURRENT_FILE")) |path| {
        writeRuntimeCurrentTestPath(path, name) catch {};
    }
    if (getenvSpan("ANTFLY_INFERENCE_TEST_TRACE_FILE")) |path| {
        appendRuntimeTracePath(path, index, name) catch {};
    }
}

fn writeRuntimeCurrentTestPath(path: []const u8, name: []const u8) !void {
    var file = try std.Io.Dir.createFileAbsolute(std.testing.io, path, .{ .truncate = true });
    defer file.close(std.testing.io);

    var buf: [4096]u8 = undefined;
    var writer = file.writer(std.testing.io, &buf);
    try writer.interface.writeAll(name);
    try writer.interface.writeAll("\n");
    try writer.end();

    try fsyncFile(file.handle);
}

fn appendRuntimeTracePath(path: []const u8, index: usize, name: []const u8) !void {
    var buf: [4096]u8 = undefined;
    const line = try std.fmt.bufPrint(&buf, "{d}\t{s}\n", .{ index, name });

    const fd = try std.posix.openat(std.posix.AT.FDCWD, path, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .APPEND = true,
        .CLOEXEC = true,
    }, 0o666);

    var file: std.Io.File = .{ .handle = fd, .flags = .{ .nonblocking = false } };
    defer file.close(std.testing.io);
    try writeAllFd(fd, line);
    try fsyncFile(fd);
}

fn writeAllFd(fd: std.posix.fd_t, bytes: []const u8) !void {
    var offset: usize = 0;
    while (offset < bytes.len) {
        const rc = std.c.write(fd, bytes[offset..].ptr, bytes.len - offset);
        if (rc < 0) return error.InputOutput;
        if (rc == 0) return error.InputOutput;
        offset += @intCast(rc);
    }
}

fn fsyncFile(handle: std.posix.fd_t) !void {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return;
    while (true) switch (std.posix.errno(std.posix.system.fsync(handle))) {
        .SUCCESS => return,
        .INTR => continue,
        .INVAL => return,
        .BADF => unreachable,
        .IO => return error.InputOutput,
        .NOSPC => return error.NoSpaceLeft,
        .DQUOT => return error.DiskQuota,
        else => |err| return std.posix.unexpectedErrno(err),
    };
}

pub fn log(
    comptime message_level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (@backingInt(message_level) <= @backingInt(std.log.Level.err)) {
        log_err_count +|= 1;
    }
    if (@backingInt(message_level) <= @backingInt(std.testing.log_level)) {
        std.debug.print(
            "[" ++ @tagName(scope) ++ "] (" ++ @tagName(message_level) ++ "): " ++ format ++ "\n",
            args,
        );
    }
}
