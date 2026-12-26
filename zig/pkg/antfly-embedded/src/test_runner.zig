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

const builtin = @import("builtin");
const std = @import("std");
const testing = std.testing;

pub const std_options: std.Options = .{
    .logFn = log,
};

// SafeAllocator and allocation-failure probes capture stacks on their hot
// paths. Zig's default debug arena never reclaims the temporary DWARF virtual
// machine buffers freed by SelfUnwinder.deinit, so suite RSS grows with the
// number of traces rather than live test data. Keep process-lifetime debug
// caches valid, but allow their temporary allocations to be reused. This must
// not use the test allocator: diagnostics also run during allocator teardown.
pub const debug = struct {
    pub fn getDebugInfoAllocator() std.mem.Allocator {
        if (comptime builtin.link_libc) return std.heap.c_allocator;
        if (comptime builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64) return std.heap.wasm_allocator;
        if (comptime builtin.single_threaded) return std.heap.page_allocator;
        return std.heap.smp_allocator;
    }
};

var log_err_count: std.atomic.Value(usize) = .init(0);
var expected_error_log_count: std.atomic.Value(usize) = .init(0);
var test_filters: []const []const u8 = &.{};
var suite_filters: []const []const u8 = &.{};
var skip_test_filters: []const []const u8 = &.{};

pub fn main(init: std.process.Init.Minimal) void {
    @disableInstrumentation();

    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const args = init.args.toSlice(arena) catch |err| {
        std.debug.panic("unable to parse command line args: {t}", .{err});
    };
    var include_filters: std.ArrayList([]const u8) = .empty;
    var suite_include_filters: std.ArrayList([]const u8) = .empty;
    var exclude_filters: std.ArrayList([]const u8) = .empty;
    var allow_empty_test_filter = false;
    var allow_empty_owner = false;
    var list_tests = false;
    // Check the selection exactly as a real run with these flags would, then
    // exit without running it. The gated aggregate uses this to keep a focused
    // step honest when another run already executes its tests.
    var validate_selection = false;
    var require_no_skips = false;
    var timeout_ms: ?u64 = null;

    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.startsWith(u8, arg, "--seed=")) {
            testing.random_seed = std.fmt.parseUnsigned(u32, arg["--seed=".len..], 0) catch
                @panic("unable to parse --seed command line argument");
        } else if (std.mem.eql(u8, arg, "--suite-filter")) {
            i += 1;
            if (i >= args.len) @panic("missing value for --suite-filter");
            appendFilter(arena, "--suite-filter", &suite_include_filters, args[i]);
        } else if (std.mem.startsWith(u8, arg, "--test-filter=")) {
            appendFilter(arena, "--test-filter", &include_filters, arg["--test-filter=".len..]);
        } else if (std.mem.eql(u8, arg, "--test-filter")) {
            i += 1;
            if (i >= args.len) @panic("missing value for --test-filter");
            appendFilter(arena, "--test-filter", &include_filters, args[i]);
        } else if (std.mem.startsWith(u8, arg, "--skip-test-filter=")) {
            appendFilter(arena, "--skip-test-filter", &exclude_filters, arg["--skip-test-filter=".len..]);
        } else if (std.mem.eql(u8, arg, "--skip-test-filter")) {
            i += 1;
            if (i >= args.len) @panic("missing value for --skip-test-filter");
            appendFilter(arena, "--skip-test-filter", &exclude_filters, args[i]);
        } else if (std.mem.eql(u8, arg, "--allow-empty-test-filter")) {
            allow_empty_test_filter = true;
        } else if (std.mem.eql(u8, arg, "--allow-empty-owner")) {
            // Only source-owner orchestration supplies this after union validation.
            allow_empty_owner = true;
        } else if (std.mem.eql(u8, arg, "--list-tests")) {
            list_tests = true;
        } else if (std.mem.eql(u8, arg, "--validate-selection")) {
            validate_selection = true;
        } else if (std.mem.eql(u8, arg, "--require-no-skips")) {
            require_no_skips = true;
        } else if (std.mem.startsWith(u8, arg, "--timeout-ms=")) {
            const value = std.fmt.parseUnsigned(u64, arg["--timeout-ms=".len..], 10) catch
                @panic("invalid --timeout-ms");
            if (value == 0 or value > std.math.maxInt(i64)) @panic("invalid --timeout-ms");
            timeout_ms = value;
        } else if (std.mem.startsWith(u8, arg, "--cache-dir=")) {
            // Accepted for compatibility with the default test runner.
        } else if (std.mem.eql(u8, arg, "--listen=-")) {
            // Accepted defensively; this runner does not implement the server protocol.
        } else if (!std.mem.startsWith(u8, arg, "-")) {
            appendFilter(arena, "--test-filter", &include_filters, arg);
        } else {
            std.debug.panic("unrecognized command line argument: {s}", .{arg});
        }
    }
    test_filters = include_filters.items;
    suite_filters = suite_include_filters.items;
    skip_test_filters = exclude_filters.items;

    const test_fns = builtin.test_functions;
    var ok_count: usize = 0;
    var skip_count: usize = 0;
    var fail_count: usize = 0;
    var leak_count: usize = 0;
    var matched_error_log_count: usize = 0;
    var total_count: usize = 0;
    const matched_filter_counts = arena.alloc(usize, test_filters.len) catch
        @panic("out of memory while allocating test filter counters");
    @memset(matched_filter_counts, 0);

    for (test_fns) |test_fn| {
        recordMatchingIncludeFilters(test_fn.name, matched_filter_counts);
        if (matchesFilter(test_fn.name)) total_count += 1;
    }

    var missing_filter_count: usize = 0;
    for (test_filters, 0..) |filter, filter_index| {
        if (matched_filter_counts[filter_index] != 0) continue;
        missing_filter_count += 1;
        if (!allow_empty_test_filter) {
            std.debug.print("test filter matched no declared tests: {s}\n", .{filter});
        }
    }
    if (missing_filter_count != 0 and !allow_empty_test_filter) {
        std.process.exit(1);
    }
    if (total_count == 0) {
        if (allow_empty_test_filter and (allow_empty_owner or list_tests or !require_no_skips)) {
            return;
        }
        std.debug.print("test selection matched no runnable tests\n", .{});
        std.process.exit(1);
    }

    // Each suite alternative must still select a test of its own, in real
    // runs as well as validation: one live alternative must not hide another
    // whose tests were renamed or deleted. Explicit cross-shard ownership (an
    // allowed empty filter or owner) opts out, since that alternative may
    // live in another shard.
    // A caller narrowing the suite with its own test or skip filters may
    // exclude whole alternatives on purpose, so only the suite itself is
    // checked here; the caller's filters keep their own match check above.
    if (!allow_empty_test_filter and !allow_empty_owner and test_filters.len == 0 and skip_test_filters.len == 0) {
        var stale = false;
        for (suite_filters) |filter| {
            var selected = false;
            for (test_fns) |test_fn| {
                if (matchesSingleFilter(test_fn.name, filter)) {
                    selected = true;
                    break;
                }
            }
            if (!selected) {
                std.debug.print("suite filter matched no runnable tests: {s}\n", .{filter});
                stale = true;
            }
        }
        if (stale) std.process.exit(1);
    }
    if (validate_selection) return;
    if (list_tests) {
        for (test_fns) |test_fn| {
            if (matchesFilter(test_fn.name)) {
                std.debug.print("TEST\t{s}\n", .{test_fn.name});
            }
        }
        return;
    }

    // Use independent I/O so teardown of the test's I/O remains measurable.
    const trace_timings = getenvBool("ANTFLY_TEST_TIMINGS");
    var timing_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer timing_io.deinit();
    const clock_io = timing_io.io();
    var watchdog_done: std.Io.Event = .unset;
    var watchdog: ?std.Io.Future(void) = if (timeout_ms) |limit|
        clock_io.concurrent(executionWatchdog, .{ clock_io, &watchdog_done, limit }) catch
            @panic("cannot start test execution watchdog")
    else
        null;
    defer if (watchdog) |*task| {
        watchdog_done.set(clock_io);
        task.await(clock_io);
    };
    const progress = Progress.open(arena, clock_io, args);
    defer if (progress) |p| p.file.close(p.io);
    const trace_cleanup = getenvBool("ANTFLY_TEST_CLEANUP_TRACE");
    const fail_on_error_logs = getenvBool("ANTFLY_TEST_FAIL_ON_ERROR_LOGS");
    const alloc_traces = getenvBool("ANTFLY_TEST_ALLOC_TRACES");
    const deep_alloc_traces = getenvBool("ANTFLY_TEST_DEEP_ALLOC_TRACES");
    var current_count: usize = 0;
    for (test_fns) |test_fn| {
        if (!matchesFilter(test_fn.name)) continue;
        current_count += 1;
        if (progress) |p| p.record("START", test_fn.name);
        // Print attribution before initializing per-test I/O. If platform I/O
        // setup itself terminates the process, CI still identifies the test
        // boundary instead of reporting an anonymous signal.
        std.debug.print("{d}/{d} {s}...", .{ current_count, total_count, test_fn.name });
        const setup_start = timingNow(trace_timings, clock_io);
        // Every allocation is still tracked, so leaks, double frees and
        // invalid frees still fail the test. Only the stack recorded for
        // each report is opt-in: unwinding one per allocation dominated
        // allocation-heavy Debug tests.
        var allocator_options: std.heap.SafeAllocator.Options = .{ .stack_trace_frames = 0 };
        if (alloc_traces) allocator_options.stack_trace_frames = (std.heap.SafeAllocator.Options{}).stack_trace_frames;
        if (deep_alloc_traces) allocator_options.stack_trace_frames = 32;
        testing.allocator_instance = .init(std.heap.page_allocator, allocator_options);
        testing.io_instance = .init(testing.allocator, .{
            .argv0 = .init(init.args),
            .environ = init.environ,
        });
        testing.environ = init.environ;
        testing.log_level = .warn;
        expected_error_log_count.store(0, .release);
        const error_logs_before = log_err_count.load(.acquire);

        const Outcome = enum { passed, skipped, failed };
        var outcome: Outcome = .passed;
        const body_start = timingNow(trace_timings, clock_io);
        if (test_fn.func()) |_| {} else |err| switch (err) {
            error.SkipZigTest => {
                outcome = .skipped;
            },
            else => {
                outcome = .failed;
                // Logs emitted by a test can split the leading test name from
                // its result. Repeat it on failure so CI attribution survives
                // interleaved diagnostics and truncated log windows.
                std.debug.print("FAIL ({t}) {s}\n", .{ err, test_fn.name });
                if (@errorReturnTrace()) |trace| {
                    std.debug.dumpErrorReturnTrace(trace);
                }
            },
        }

        const body_end = timingNow(trace_timings, clock_io);
        if (progress) |p| p.record("IO_DEINIT", test_fn.name);
        if (trace_cleanup) std.debug.print("CLEANUP io_deinit begin {s}\n", .{test_fn.name});
        testing.io_instance.deinit();
        const io_end = timingNow(trace_timings, clock_io);
        if (progress) |p| p.record("ALLOCATOR_DEINIT", test_fn.name);
        if (trace_cleanup) std.debug.print("CLEANUP allocator_deinit begin {s}\n", .{test_fn.name});
        if (testing.allocator_instance.deinit() != 0) {
            leak_count += 1;
            if (!alloc_traces and !deep_alloc_traces)
                std.debug.print("{s} leaked; rerun with ANTFLY_TEST_ALLOC_TRACES=1 for allocation stack traces\n", .{test_fn.name});
        }
        const allocator_end = timingNow(trace_timings, clock_io);
        if (trace_timings) {
            // Nanoseconds and full names survive buffered/prefixed CI output.
            std.debug.print("\nTIMING\t{d}\t{d}\t{d}\t{d}\t{s}\n", .{
                body_start - setup_start,
                body_end - body_start,
                io_end - body_end,
                allocator_end - io_end,
                test_fn.name,
            });
        }
        if (trace_cleanup) std.debug.print("CLEANUP done {s}\n", .{test_fn.name});
        if (progress) |p| p.record("DONE", test_fn.name);

        const error_logs_after = log_err_count.load(.acquire);
        const actual_error_logs = error_logs_after -| error_logs_before;
        const expected_error_logs = expected_error_log_count.swap(0, .acq_rel);
        const declared_expectation_mismatch =
            expected_error_logs != 0 and actual_error_logs != expected_error_logs;
        const strict_unexpected_error_logs =
            fail_on_error_logs and expected_error_logs == 0 and actual_error_logs != 0;
        if (declared_expectation_mismatch or strict_unexpected_error_logs) {
            fail_count += 1;
            std.debug.print(
                "FAIL (expected {d} error logs, observed {d}) {s}\n",
                .{ expected_error_logs, actual_error_logs, test_fn.name },
            );
        } else {
            if (actual_error_logs == expected_error_logs) {
                matched_error_log_count +|= actual_error_logs;
            }
            switch (outcome) {
                .passed => {
                    ok_count += 1;
                    std.debug.print("OK\n", .{});
                },
                .skipped => {
                    skip_count += 1;
                    std.debug.print("SKIP\n", .{});
                },
                .failed => fail_count += 1,
            }
        }
    }

    std.debug.print(
        "{d} passed; {d} skipped; {d} failed; {d} leaked.\n",
        .{ ok_count, skip_count, fail_count, leak_count },
    );
    const total_error_log_count = log_err_count.load(.acquire);
    const unexpected_error_log_count = total_error_log_count -| matched_error_log_count;
    if (total_error_log_count != 0) {
        std.debug.print(
            "{d} errors were logged ({d} expected, {d} unexpected).\n",
            .{ total_error_log_count, matched_error_log_count, unexpected_error_log_count },
        );
    }
    if (fail_count != 0 or leak_count != 0 or (require_no_skips and skip_count != 0) or
        (fail_on_error_logs and unexpected_error_log_count != 0))
    {
        std.process.exit(1);
    }
}

fn executionWatchdog(io: std.Io, done: *std.Io.Event, timeout_ms: u64) void {
    done.waitTimeout(io, .{ .duration = .{ .raw = .fromMilliseconds(@intCast(timeout_ms)), .clock = .awake } }) catch |err| switch (err) {
        error.Timeout => {
            std.debug.print("test execution timed out after {d} ms\n", .{timeout_ms});
            std.process.exit(124);
        },
        error.Canceled => {},
    };
}

// Checked build runs buffer stderr until exit. Keep attribution outside that
// pipe, using I/O independent of the per-test owner so a teardown hang is visible.
const Progress = struct {
    io: std.Io,
    file: std.Io.File,

    fn open(alloc: std.mem.Allocator, io: std.Io, args: []const []const u8) ?Progress {
        if (!builtin.link_libc or builtin.os.tag == .windows) return null;
        const directory = std.c.getenv("ANTFLY_TEST_LOG_DIR") orelse return null;
        const path = std.fmt.allocPrint(alloc, "{s}/test-{d}.log", .{
            std.mem.span(directory), std.posix.system.getpid(),
        }) catch @panic("cannot allocate test progress path");
        const file = std.Io.Dir.cwd().createFile(io, path, .{}) catch |err|
            std.debug.panic("cannot create test progress log {s}: {t}", .{ path, err });
        const result: Progress = .{ .io = io, .file = file };
        for (args) |arg| result.record("ARG", arg);
        return result;
    }

    fn record(self: Progress, phase: []const u8, name: []const u8) void {
        for ([_][]const u8{ phase, "\t", name, "\n" }) |bytes| {
            self.file.writeStreamingAll(self.io, bytes) catch |err|
                std.debug.panic("cannot write test progress log: {t}", .{err});
        }
    }
};

pub export fn antfly_test_expect_error_logs(count: usize) callconv(.c) void {
    _ = expected_error_log_count.fetchAdd(count, .monotonic);
}

fn matchesSuite(name: []const u8) bool {
    if (suite_filters.len == 0) return true;
    for (suite_filters) |filter| {
        if (matchesSingleFilter(name, filter)) return true;
    }
    return false;
}

fn matchesFilter(name: []const u8) bool {
    if (!matchesSuite(name)) return false;
    if (test_filters.len != 0) {
        var included = false;
        for (test_filters) |filter| {
            if (matchesSingleFilter(name, filter)) {
                included = true;
                break;
            }
        }
        if (!included) return false;
    }

    for (skip_test_filters) |filter| {
        if (matchesSingleFilter(name, filter)) return false;
    }
    return true;
}

fn recordMatchingIncludeFilters(name: []const u8, matched_filter_counts: []usize) void {
    if (!matchesSuite(name)) return;
    for (test_filters, 0..) |filter, filter_index| {
        if (matchesSingleFilter(name, filter)) matched_filter_counts[filter_index] += 1;
    }
}

fn matchesSingleFilter(name: []const u8, filter: []const u8) bool {
    // Namespace ownership must not match suffixes such as retirement_index.
    if (std.mem.startsWith(u8, filter, "^")) return std.mem.startsWith(u8, name, filter[1..]);
    const target = if (std.mem.indexOfScalar(u8, filter, '.') != null)
        name
    else
        declaredTestName(name);
    return std.mem.indexOf(u8, target, filter) != null;
}

fn appendFilter(
    allocator: std.mem.Allocator,
    kind: []const u8,
    filters: *std.ArrayList([]const u8),
    filter: []const u8,
) void {
    if (filter.len == 0) {
        std.debug.panic("missing value for {s}", .{kind});
    }
    filters.append(allocator, filter) catch
        std.debug.panic("out of memory while appending {s}", .{kind});
}

fn declaredTestName(name: []const u8) []const u8 {
    const marker = ".test.";
    if (std.mem.indexOf(u8, name, marker)) |idx| {
        return name[idx + marker.len ..];
    }
    return name;
}

fn getenvBool(comptime name: [:0]const u8) bool {
    if (!builtin.link_libc) return false;
    const value = std.c.getenv(name) orelse return false;
    const span = std.mem.span(value);
    return span.len != 0 and
        !std.mem.eql(u8, span, "0") and
        !std.ascii.eqlIgnoreCase(span, "false") and
        !std.ascii.eqlIgnoreCase(span, "no");
}

pub fn log(
    comptime message_level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    @disableInstrumentation();
    if (@backingInt(message_level) <= @backingInt(std.log.Level.err)) {
        _ = log_err_count.fetchAdd(1, .monotonic);
    }
    // Match Zig's default runner: tests may opt into info/debug output via
    // testing.log_level, while warnings and all error accounting stay visible.
    if (@backingInt(message_level) > @backingInt(testing.log_level)) return;
    std.debug.print("[{s}] ({s}): ", .{
        @tagName(message_level),
        @tagName(scope),
    });
    std.debug.print(format, args);
    std.debug.print("\n", .{});
}

fn timingNow(enabled: bool, io: std.Io) i96 {
    return if (enabled) std.Io.Clock.awake.now(io).toNanoseconds() else 0;
}
