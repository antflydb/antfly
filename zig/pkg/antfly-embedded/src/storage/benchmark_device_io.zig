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

/// Linux thread accounting for synchronous maintenance. Only the outermost
/// operation on each thread emits an interval. Child workers on other threads
/// report independently. These are charged bytes, not device request counts.
pub const Maintenance = struct {
    const platform = @import("antfly_platform");
    const Manager = @import("resource_manager.zig").ResourceManager;
    /// Label the selected branch of the outer step. It can include mandatory
    /// pressure relief and publication. Never add a second, nested I/O span.
    pub const Work = enum { cleanup, manifest, wal, reconcile, bulk, flush, compaction };
    const Memory = struct {
        anonymous: ?u64 = null,
        charged: ?u64 = null,
        cache: ?u64 = null,
        scratch: ?u64 = null,

        fn sample(manager: ?*Manager) Memory {
            const proc = platform.process_memory.snapshot();
            var result: Memory = .{ .anonymous = if (proc.available) proc.anonymous_bytes else null };
            const m = manager orelse return result;
            if (!m.mutex.tryLock()) return result;
            defer m.mutex.unlock();
            result.charged = m.memory.used_bytes;
            const Slice = @import("resource_manager.zig").Slice;
            result.cache = m.slices[@backingInt(Slice.lsm_block_table_cache)].used_bytes;
            result.scratch = m.lifetimes.current.load(.monotonic);
            return result;
        }
    };
    const Detail = struct { work: Work = .cleanup, before: Memory, after: Memory = .{} };
    const Kind = enum { posting_checkpoint, posting_rebase, vector_checkpoint, text_merge, lsm, source, posting_refresh };
    const Counters = struct {
        reads: u64,
        writes: u64,
        faults: u64,

        fn capture() Counters {
            const usage = std.posix.getrusage(std.os.linux.rusage.THREAD);
            return .{
                .reads = @as(u64, @intCast(usage.inblock)) * 512,
                .writes = @as(u64, @intCast(usage.oublock)) * 512,
                .faults = @intCast(usage.majflt),
            };
        }
    };

    threadlocal var active = false;
    threadlocal var enabled: ?bool = null;
    kind: Kind,
    before: Counters,
    start_unix_ns: u64,
    manager: ?*Manager = null,
    lsm: ?Detail = null,

    pub fn beginLsm(manager: ?*Manager) ?Maintenance {
        var trace = begin(.lsm) orelse return null;
        trace.manager = manager;
        trace.lsm = .{ .before = Memory.sample(manager) };
        trace.before = Counters.capture();
        trace.start_unix_ns = platform.time.realtimeNs();
        return trace;
    }

    pub fn select(trace: *?Maintenance, work: Work) void {
        if (trace.*) |*t| t.lsm.?.work = work;
    }

    pub fn begin(kind: Kind) ?Maintenance {
        if (comptime @import("builtin").os.tag != .linux) return null;
        if (enabled == null) enabled = platform.env.getenvBool("ANTFLY_BENCH_MAINTENANCE_IO");
        if (!enabled.? or active) return null;
        active = true;
        return .{ .kind = kind, .start_unix_ns = platform.time.realtimeNs(), .before = Counters.capture() };
    }

    pub fn finish(self: Maintenance) void {
        if (comptime @import("builtin").os.tag != .linux) return;
        defer active = false;
        const now = Counters.capture();
        const end = platform.time.realtimeNs();
        if (std.meta.eql(self.before, now)) return;
        var lsm = self.lsm;
        if (lsm) |*detail| detail.after = Memory.sample(self.manager);
        std.debug.print("maintenance_io {f}\n", .{std.json.fmt(.{
            .kind = @tagName(self.kind),
            .lsm = lsm,
            .start_unix_ns = self.start_unix_ns,
            .end_unix_ns = end,
            .thread_read_bytes = now.reads -| self.before.reads,
            .thread_written_bytes = now.writes -| self.before.writes,
            .major_faults = now.faults -| self.before.faults,
        }, .{ .emit_null_optional_fields = false })});
    }
};

/// Consecutive intervals on one thread. Samples are cgroup totals, so
/// overlapping workers contribute to the same interval. Nested scopes
/// (e.g. opening an index and reading its manifest) are not additive.
pub const RestartTrace = struct {
    const platform = @import("antfly_platform");
    start_ns: u64,
    previous: ?Device,
    timing_only: bool = false,

    pub fn begin() ?RestartTrace {
        if (!@import("builtin").is_test) return null;
        if (platform.env.getenvBool("ANTFLY_BENCH_OPEN_TIMING") and platform.env.getenv("ANTFLY_BENCH_RESTART_PATH") == null)
            return .{ .start_ns = platform.time.monotonicNs(), .previous = null, .timing_only = true };
        if (@import("builtin").os.tag != .linux) return null;
        if (platform.env.getenv("ANTFLY_BENCH_RESTART_PATH") == null) return null;
        const initial = Device.baseline() catch |err| {
            std.debug.print("passage_restart_io_error phase=baseline err={s}\n", .{@errorName(err)});
            return null;
        };
        return .{ .start_ns = platform.time.monotonicNs(), .previous = initial };
    }

    pub fn mark(self: *RestartTrace, comptime phase: []const u8) void {
        if (!@import("builtin").is_test) return;
        if (self.timing_only) {
            const elapsed = platform.time.monotonicNs() -| self.start_ns;
            std.debug.print("checkpoint_stage phase={s} elapsed_ns={}\n", .{ phase, elapsed });
            self.start_ns = platform.time.monotonicNs();
            return;
        }
        if (@import("builtin").os.tag != .linux) return;
        const elapsed = platform.time.monotonicNs() -| self.start_ns;
        const current = Device.sample() catch |err| blk: {
            std.debug.print("passage_restart_io_error phase={s} err={s}\n", .{ phase, @errorName(err) });
            break :blk null;
        };
        const measured = current != null and self.previous != null and
            current.?.reads >= self.previous.?.reads and current.?.bytes >= self.previous.?.bytes;
        std.debug.print("passage_restart_stage phase={s} elapsed_ns={} reads={?} bytes={?}\n", .{
            phase,                                                           elapsed,
            if (measured) current.?.reads - self.previous.?.reads else null, if (measured) current.?.bytes - self.previous.?.bytes else null,
        });
        self.previous = current;
        self.start_ns = platform.time.monotonicNs();
    }
};

/// Long synchronous stages only. Worker spans overlap client waits, so
/// report their own thread counters separately from the cgroup intervals.
pub const CatchUp = struct {
    const platform = @import("antfly_platform");
    const supported = @import("builtin").is_test and @import("builtin").os.tag == .linux;
    threadlocal var enabled: ?bool = null;
    start_ns: u64,
    cpu_us: u64,
    read_blocks: u64,
    write_blocks: u64,

    pub fn begin() ?CatchUp {
        if (comptime !supported) return null;
        if (enabled == null) enabled = platform.env.getenvBool("ANTFLY_BENCH_CATCHUP_IO");
        if (!enabled.?) return null;
        const ru = std.posix.getrusage(std.os.linux.rusage.THREAD);
        return .{
            .start_ns = platform.time.realtimeNs(),
            .cpu_us = @intCast((ru.utime.sec + ru.stime.sec) * 1_000_000 + ru.utime.usec + ru.stime.usec),
            .read_blocks = @intCast(ru.inblock),
            .write_blocks = @intCast(ru.oublock),
        };
    }

    pub fn mark(self: *CatchUp, kind: []const u8, comptime stage: []const u8) void {
        if (comptime !supported) return;
        const end = begin() orelse return;
        defer self.* = end;
        if (end.start_ns -| self.start_ns < 50 * std.time.ns_per_ms) return;
        std.debug.print("memory_catchup_stage {f}\n", .{std.json.fmt(.{
            .kind = kind,
            .stage = stage,
            .start_unix_ns = self.start_ns,
            .end_unix_ns = end.start_ns,
            .thread_cpu_us = end.cpu_us -| self.cpu_us,
            .thread_read_bytes = (end.read_blocks -| self.read_blocks) * 512,
            .thread_written_bytes = (end.write_blocks -| self.write_blocks) * 512,
        }, .{})});
    }
};

/// Single-request Linux benchmark only. Partition the cgroup counters at
/// synchronous call boundaries, including time waiting for read helpers.
/// This identifies *when* I/O was charged, not which file issued each read.
/// A reset or missing sample invalidates the measurement, never the search.
pub const SearchIo = struct {
    pub const Phase = enum { other, filter, primary_scan, mapping, traversal, centroid_load, scan_admission, ordered_postings, rerank, vector_location, payload, identity, projection };
    const Bucket = struct {
        spans: u64 = 0,
        reads: u64 = 0,
        bytes: u64 = 0,
    };
    pub const Totals = struct {
        other: Bucket = .{},
        filter: Bucket = .{},
        primary_scan: Bucket = .{},
        mapping: Bucket = .{},
        traversal: Bucket = .{},
        centroid_load: Bucket = .{},
        scan_admission: Bucket = .{},
        ordered_postings: Bucket = .{},
        rerank: Bucket = .{},
        vector_location: Bucket = .{},
        payload: Bucket = .{},
        identity: Bucket = .{},
        projection: Bucket = .{},
    };
    const supported = @import("builtin").is_test and @import("builtin").os.tag == .linux;
    threadlocal var active: ?*SearchIo = null;
    const LeafStats = struct {
        lookups: u64 = 0,
        selected_calls: u64 = 0,
        selected_bytes: u64 = 0,
        charged_bytes: u64 = 0,
        major_faults: u64 = 0,
    };
    // Do not read the cgroup file twice per leaf. The calling thread's
    // inblock and major-fault counters cover acquisition through decode,
    // excluding later scoring and work done by other threads. These overlap
    // the stage totals and must never be added to device operations.
    // Keep these timers separate from LeafStats to preserve the counters
    // understood by older retained observers. A faulting span includes CPU
    // and admission time too. It is not a measure of pure device wait.
    pub const Acquisition = struct {
        rows: u64 = 0,
        cached: u64 = 0,
        elapsed_ns: u64 = 0,
        faulting: u64 = 0,
        faulting_ns: u64 = 0,
        longest_ns: u64 = 0,
    };
    const Lookup = struct {
        dst: *LeafStats,
        acquisition: *Acquisition,
        start_ns: u64,
        before: Maintenance.Counters,

        pub fn recordView(self: @This(), rows: usize, cached: bool) void {
            self.acquisition.rows += rows;
            self.acquisition.cached += @intFromBool(cached);
        }

        pub fn recordRead(self: @This(), bytes: usize) void {
            if (bytes == 0) return;
            self.dst.selected_calls += 1;
            self.dst.selected_bytes += bytes;
        }

        pub fn finish(self: @This()) void {
            if (comptime !supported) return;
            const elapsed = @import("antfly_platform").time.monotonicNs() -| self.start_ns;
            self.recordEnd(elapsed, Maintenance.Counters.capture());
        }

        fn recordEnd(self: @This(), elapsed: u64, end: Maintenance.Counters) void {
            const a = self.acquisition;
            a.elapsed_ns += elapsed;
            a.longest_ns = @max(a.longest_ns, elapsed);
            if (end.faults > self.before.faults) {
                a.faulting += 1;
                a.faulting_ns += elapsed;
            }
            self.dst.lookups += 1;
            self.dst.charged_bytes += end.reads -| self.before.reads;
            self.dst.major_faults += end.faults -| self.before.faults;
        }
    };
    pub fn beginLookup(singleton: bool) ?Lookup {
        if (comptime !supported) return null;
        const meter = active orelse return null;
        if (!meter.measure_lookups) return null;
        return .{
            .dst = if (singleton) &meter.lookup_stats.singleton else &meter.lookup_stats.multi,
            .before = Maintenance.Counters.capture(),
            .acquisition = &meter.acquisition,
            .start_ns = @import("antfly_platform").time.monotonicNs(),
        };
    }

    pub const Routing = struct {
        calls: u64 = 0,
        elapsed_ns: u64 = 0,
        major_faults: u64 = 0,
        reads: u64 = 0,
        bytes: u64 = 0,
        advised_bytes: u64 = 0,
    };

    // A subinterval of traversal. Do not change the existing exclusive
    // phase totals or add these counters to them.
    const RoutingSpan = struct {
        meter: *SearchIo,
        before: Device,
        faults: u64,
        start: u64,

        pub fn finish(self: @This()) void {
            if (comptime !supported) return;
            const elapsed = @import("antfly_platform").time.monotonicNs() -| self.start;
            const faults = Maintenance.Counters.capture().faults;
            const after = self.meter.routingDevice() orelse return;
            const diff = after.difference(self.before) catch {
                self.meter.invalid = true;
                return;
            };
            const total = &self.meter.routing;
            total.calls += 1;
            total.elapsed_ns += elapsed;
            total.major_faults += faults -| self.faults;
            total.reads += diff.reads;
            total.bytes += diff.bytes;
        }
    };

    fn routingDevice(self: *SearchIo) ?Device {
        const device = Device.sample() catch null;
        if (device == null) self.invalid = true;
        return device;
    }

    pub fn beginRouting() ?RoutingSpan {
        if (comptime !supported) return null;
        const meter = active orelse return null;
        if (!meter.measure_lookups) return null;
        return .{
            .meter = meter,
            .before = meter.routingDevice() orelse return null,
            .faults = Maintenance.Counters.capture().faults,
            .start = @import("antfly_platform").time.monotonicNs(),
        };
    }

    pub fn noteCentroidAdvice(bytes: usize) void {
        if (comptime !supported) return;
        if (active) |meter| meter.routing.advised_bytes += bytes;
    }

    acquisition: Acquisition = .{},
    routing: Routing = .{},
    lookup_stats: struct { singleton: LeafStats = .{}, multi: LeafStats = .{} } = .{},
    measure_lookups: bool = false,
    last: Device,
    current: Phase = .other,
    totals: Totals = .{},
    invalid: bool = false,

    pub fn attach(self: *@This()) !void {
        if (!supported or active != null) return error.UnsupportedSearchIo;
        active = self;
    }

    pub fn detach(self: *@This()) void {
        std.debug.assert(active == self);
        active = null;
    }

    fn advance(self: *@This(), next: Phase, now: Device) !void {
        const delta = try now.difference(self.last);
        const bucket = switch (self.current) {
            inline else => |tag| &@field(self.totals, @tagName(tag)),
        };
        bucket.spans += 1;
        bucket.reads += delta.reads;
        bucket.bytes += delta.bytes;
        self.current = next;
        self.last = now;
    }

    fn sample(self: *@This(), next: Phase) !void {
        try self.advance(next, try Device.sample() orelse return error.MissingBenchmarkDevice);
    }

    pub fn enter(next: Phase) ?Phase {
        if (comptime !supported) return null;
        const self = active orelse return null;
        if (self.invalid or self.current == next) return null;
        const previous = self.current;
        self.sample(next) catch {
            self.invalid = true;
            return null;
        };
        return previous;
    }

    pub fn restore(previous: ?Phase) void {
        if (previous) |phase| _ = enter(phase);
    }

    pub fn finish(self: *@This(), after: Device) !Totals {
        if (self.invalid or self.current != .other) return error.InvalidSearchIo;
        try self.advance(.other, after);
        return self.totals;
    }

    pub fn checkAccounting() !void {
        const base: Device = .{ .reads = 10, .bytes = 40, .writes = 0, .written = 0 };
        var meter: SearchIo = .{ .last = base };
        var now = base;
        for ([_]Phase{ .filter, .primary_scan, .mapping, .traversal, .centroid_load, .traversal, .scan_admission, .traversal, .ordered_postings, .traversal, .rerank, .vector_location, .rerank, .payload, .rerank, .traversal, .identity, .projection, .other }) |phase| {
            now.reads += 1;
            now.bytes += 4;
            try meter.advance(phase, now);
        }
        const totals = try meter.finish(now);
        try std.testing.expectEqual(1, totals.payload.reads);
        try std.testing.expectEqual(1, totals.vector_location.reads);
        try std.testing.expectEqual(3, totals.rerank.reads);
        try std.testing.expectEqual(5, totals.traversal.reads);
        inline for (.{ "filter", "primary_scan", "mapping", "centroid_load", "scan_admission", "ordered_postings", "identity", "projection" }) |field| {
            try std.testing.expectEqual(1, @field(totals, field).reads);
        }
        try std.testing.expectEqual(4, totals.other.bytes);
        try std.testing.expectError(error.DeviceCounterReset, meter.finish(base));
        try meter.advance(.rerank, now);
        try std.testing.expectError(error.InvalidSearchIo, meter.finish(now));
    }
};

pub const Device = struct {
    reads: u64,
    bytes: u64,
    writes: ?u64 = null,
    written: ?u64 = null,

    pub fn difference(self: @This(), start: @This()) !@This() {
        const prior_writes = start.writes orelse return error.MissingDeviceCounter;
        const prior_bytes = start.written orelse return error.MissingDeviceCounter;
        const writes = self.writes orelse return error.MissingDeviceCounter;
        const written = self.written orelse return error.MissingDeviceCounter;
        if (writes < prior_writes or written < prior_bytes or self.reads < start.reads or self.bytes < start.bytes)
            return error.DeviceCounterReset;
        return .{
            .reads = self.reads - start.reads,
            .bytes = self.bytes - start.bytes,
            .writes = writes - prior_writes,
            .written = written - prior_bytes,
        };
    }

    pub fn sample() !?@This() {
        return sampleWithIo(std.testing.io);
    }

    /// Linux creates a cgroup device row on its first accounted I/O. The
    /// closing sample must still observe the selected device.
    pub fn baseline() !?@This() {
        return sample() catch |err| try initialCounterError(err);
    }

    fn initialCounterError(err: anyerror) !@This() {
        return switch (err) {
            error.MissingBenchmarkDevice, error.UnaccountedBenchmarkDevice => .{ .reads = 0, .bytes = 0 },
            else => err,
        };
    }

    pub fn sampleWithIo(io: std.Io) !?@This() {
        const dev = std.c.getenv("ANTFLY_BENCH_DENSE_IO_DEVICE") orelse return null;
        return try sampleFile(io, "/sys/fs/cgroup/io.stat", std.mem.span(dev));
    }

    /// Optional read-only mount of the competing recovery cgroup's io.stat.
    /// Use an already-active device so a missing/wrong cgroup fails the run.
    pub fn recoverySample() !?@This() {
        const path = std.c.getenv("ANTFLY_BENCH_RECOVERY_IO_STAT") orelse return null;
        const dev = std.c.getenv("ANTFLY_BENCH_DENSE_IO_DEVICE") orelse return error.MissingBenchmarkDevice;
        return try sampleFile(std.testing.io, std.mem.span(path), std.mem.span(dev));
    }

    /// A fresh cgroup can have no device row until the first charged I/O.
    /// Only the opening sample may infer zero, including write counters.
    pub fn baselineFile(io: std.Io, path: []const u8, dev: []const u8) !@This() {
        return sampleFile(io, path, dev) catch |err| switch (err) {
            error.MissingBenchmarkDevice, error.UnaccountedBenchmarkDevice => .{ .reads = 0, .bytes = 0, .writes = 0, .written = 0 },
            else => return err,
        };
    }

    pub fn sampleFile(io: std.Io, path: []const u8, dev: []const u8) !@This() {
        const counters = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer counters.close(io);
        var buffer: [4096]u8 = undefined;
        var reader = counters.readerStreaming(io, &buffer);
        const raw = try reader.interface.allocRemaining(std.heap.page_allocator, .limited(65536));
        defer std.heap.page_allocator.free(raw);
        return parseCounters(raw, dev);
    }

    fn parseCounters(raw: []const u8, dev: []const u8) !@This() {
        var lines = std.mem.tokenizeScalar(u8, raw, '\n');
        while (lines.next()) |line| {
            var fields = std.mem.tokenizeScalar(u8, line, ' ');
            if (!std.mem.eql(u8, fields.next() orelse continue, dev)) continue;
            // Setting io.max may create a device-only row before the first I/O.
            if (std.mem.trim(u8, fields.rest(), " \t").len == 0) return error.UnaccountedBenchmarkDevice;
            var reads: ?u64 = null;
            var bytes: ?u64 = null;
            var writes: ?u64 = null;
            var written: ?u64 = null;
            while (fields.next()) |field| {
                if (std.mem.startsWith(u8, field, "wios=")) writes = try std.fmt.parseInt(u64, field[5..], 10);
                if (std.mem.startsWith(u8, field, "wbytes=")) written = try std.fmt.parseInt(u64, field[7..], 10);
                if (std.mem.startsWith(u8, field, "rios=")) reads = try std.fmt.parseInt(u64, field[5..], 10);
                if (std.mem.startsWith(u8, field, "rbytes=")) bytes = try std.fmt.parseInt(u64, field[7..], 10);
            }
            return .{ .writes = writes, .written = written, .reads = reads orelse return error.MissingDeviceCounter, .bytes = bytes orelse return error.MissingDeviceCounter };
        }
        return error.MissingBenchmarkDevice;
    }
};

test "retained lookup charges one span per faulting leaf even with multiple major faults" {
    var totals: SearchIo.Acquisition = .{};
    var stats: SearchIo.LeafStats = .{};
    const lookup: SearchIo.Lookup = .{
        .dst = &stats,
        .acquisition = &totals,
        .start_ns = 0,
        .before = .{ .reads = 512, .writes = 0, .faults = 3 },
    };
    lookup.recordView(17, false);
    lookup.recordEnd(90, .{ .reads = 8704, .writes = 0, .faults = 5 });
    lookup.recordView(11, true);
    lookup.recordEnd(100, lookup.before);
    try std.testing.expectEqual(SearchIo.Acquisition{
        .elapsed_ns = 190,
        .longest_ns = 100,
        .faulting = 1,
        .faulting_ns = 90,
        .rows = 28,
        .cached = 1,
    }, totals);
    try std.testing.expectEqual(SearchIo.LeafStats{
        .lookups = 2,
        .charged_bytes = 8192,
        .major_faults = 2,
    }, stats);
}

test "checkpoint device counters include writeback and reject resets" {
    try checkLifecycleCounters();
}

pub fn checkLifecycleCounters() !void {
    const start = try Device.parseCounters("8:1 wios=9 rios=1 rbytes=40 wbytes=100", "8:1");
    const end = try Device.parseCounters("8:1 rios=3 wbytes=101 rbytes=120 wios=9", "8:1");
    try std.testing.expectEqual(Device{ .reads = 2, .bytes = 80, .writes = 0, .written = 1 }, try end.difference(start));
    try std.testing.expectError(error.DeviceCounterReset, start.difference(end));
    try std.testing.expectError(error.MissingDeviceCounter, end.difference(.{ .reads = 0, .bytes = 0 }));
}

test "recovery sampler reads the selected device from the mounted peer counters" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "io.stat", .data = "253:0 rbytes=123 rios=7\n253:16 rios=89 rbytes=4567\n" });
    const path = try tmp.dir.realPathFileAlloc(io, "io.stat", std.testing.allocator);
    defer std.testing.allocator.free(path);
    try std.testing.expectEqual(Device{ .reads = 89, .bytes = 4567 }, try Device.sampleFile(io, path, "253:16"));
    try std.testing.expectError(error.MissingBenchmarkDevice, Device.sampleFile(io, path, "253:17"));
}

test "cold build accounts for a device appearing after the baseline" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/stat", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    for ([_][]const u8{ "", "253:16\n" }) |empty| {
        try tmp.dir.writeFile(io, .{ .sub_path = "stat", .data = empty });
        const baseline = try Device.baselineFile(io, path, "253:16");
        try tmp.dir.writeFile(io, .{ .sub_path = "stat", .data = "253:16 rios=3 rbytes=4096 wios=1 wbytes=512\n" });
        const end = try Device.sampleFile(io, path, "253:16");
        try std.testing.expectEqual(end, try end.difference(baseline));
    }
}

test "capped device has an accounting baseline before the first I/O" {
    const empty = Device.parseCounters("253:16 \n", "253:16");
    try std.testing.expectError(error.UnaccountedBenchmarkDevice, empty);
    try std.testing.expectEqual(Device{ .reads = 0, .bytes = 0 }, try Device.initialCounterError(error.UnaccountedBenchmarkDevice));
    try std.testing.expectError(error.MissingDeviceCounter, Device.parseCounters("253:16 rbytes=4096\n", "253:16"));
    try std.testing.expectError(error.MissingDeviceCounter, Device.initialCounterError(error.MissingDeviceCounter));
    try std.testing.expectEqual(Device{ .reads = 1, .bytes = 4096 }, try Device.parseCounters("253:1 \n253:16 rbytes=4096 rios=1\n", "253:16"));
}

/// Matched-VM negative control for the 834-vector replacement split.
/// Qualification is about amplification and its latency consequence together.
pub const SplitWave = struct {
    ns: u64,
    io: Device,

    pub fn verifyControl(cold: SplitWave, warm: SplitWave, payload_bytes: usize) !void {
        if (warm.io.reads != 0 or warm.io.bytes != 0) return error.WarmControlReadFromDevice;
        if (payload_bytes == 0 or cold.io.bytes / payload_bytes < 16 or cold.io.reads < 10_000)
            return error.ColdControlMissingReadAmplification;
        if (warm.ns == 0 or cold.ns < 500 * std.time.ns_per_ms or cold.ns / warm.ns < 10)
            return error.ColdControlMissingLatencyTail;
    }
};

test "retained split signature rejects warm, compacted and delay-only controls" {
    const cold: SplitWave = .{ .ns = 732020290, .io = .{ .reads = 24159, .bytes = 98955264 } };
    const warm: SplitWave = .{ .ns = 4688516, .io = .{ .reads = 0, .bytes = 0 } };
    const bytes = 834 * 768 * @sizeOf(f32);
    try SplitWave.verifyControl(cold, warm, bytes);
    try std.testing.expectError(error.ColdControlMissingReadAmplification, SplitWave.verifyControl(warm, warm, bytes));
    try std.testing.expectError(error.ColdControlMissingReadAmplification, SplitWave.verifyControl(.{ .ns = cold.ns, .io = .{ .reads = 500, .bytes = bytes } }, warm, bytes));
    try std.testing.expectError(error.ColdControlMissingLatencyTail, SplitWave.verifyControl(.{ .ns = warm.ns, .io = cold.io }, warm, bytes));
    try std.testing.expectError(error.WarmControlReadFromDevice, SplitWave.verifyControl(cold, cold, bytes));
}

/// Only for private benchmark fixtures. Reject an unverified cold sample.
pub fn evictMappedFile(alloc: std.mem.Allocator, file: std.Io.File, mapping: []align(std.heap.page_size_min) u8) !usize {
    if (@import("builtin").os.tag != .linux) return error.RequiresLinux;
    try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.DONTNEED);
    if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED) != 0) return error.EvictionFailed;
    const pages = try std.math.divCeil(usize, mapping.len, std.heap.pageSize());
    const residency = try alloc.alloc(u8, pages);
    defer alloc.free(residency);
    if (std.os.linux.mincore(mapping.ptr, mapping.len, residency.ptr) != 0) return error.ResidencyUnavailable;
    for (residency) |page| if (page & 1 != 0) return error.FixturePagesStillResident;
    return pages;
}

// The 96 MiB scan models 32,768 contiguous 768-dimensional f32 centroids.
// Read the whole range twice, including both unaligned boundary pages.
test "mapped centroid refault with random posting neighbours" {
    if (@import("builtin").os.tag != .linux or !@import("builtin").link_libc or
        std.c.getenv("ANTFLY_BENCH_CENTROID_REFAULT") == null) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "centroids", .{ .read = true });
    defer file.close(io);
    const buf: [128 * 1024]u8 = @splat(71);
    const size = 96 * 1024 * 1024;
    for (0..size / buf.len) |_| try file.writeStreamingAll(io, &buf);
    try file.writeStreamingAll(io, &buf);
    try file.sync(io);
    const map = try std.posix.mmap(null, size + buf.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(map);
    const data = map[128..][0..size];
    for ([_]bool{ false, true, true, false }) |normal| {
        try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
        _ = try evictMappedFile(std.testing.allocator, file, map);
        const interior = if (normal) @import("dense_perf_experiments.zig").adviseCentroidScan(map, data) else 0;
        if (normal) try std.testing.expectEqual(size - std.heap.pageSize(), interior);
        for ([_]bool{ false, true }) |warm| {
            const before = try Device.baseline() orelse return error.MissingBenchmarkDevice;
            const major = Maintenance.Counters.capture().faults;
            const start = std.Io.Clock.awake.now(io).nanoseconds;
            var sum: u64 = 0;
            for (data) |b| sum += b;
            const ns = std.Io.Clock.awake.now(io).nanoseconds - start;
            const faults = Maintenance.Counters.capture().faults -| major;
            const after = try Device.sample() orelse return error.MissingBenchmarkDevice;
            const delta = try after.difference(before);
            try std.testing.expectEqual(71 * @as(u64, size), sum);
            if (!warm and delta.bytes < size) return error.MissingColdReads;
            std.debug.print("centroid_scan normal={} warm={} reads={d} bytes={d} major={d} ns={d}\n", .{ normal, warm, delta.reads, delta.bytes, faults, ns });
        }
    }
}

test "cold benchmark verifies zero resident file pages before reading" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const file = try tmp.dir.createFile(io, "pages", .{ .read = true });
    defer file.close(io);
    const bytes: [128 * 1024]u8 = @splat(91);
    try file.writeStreamingAll(io, &bytes);
    try file.sync(io);
    const mapping = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(mapping);
    try std.testing.expectEqual(@as(u8, 91), mapping[0]);
    try std.testing.expectEqual(try std.math.divCeil(usize, bytes.len, std.heap.pageSize()), try evictMappedFile(std.testing.allocator, file, mapping));
    try std.testing.expectEqualSlices(u8, &bytes, mapping);
}

/// Sample outside timed intervals. VmHWM includes all generation setup.
pub fn waveResidentMemory(warm: bool, after: bool) !void {
    if (@import("builtin").os.tag != .linux or std.c.getenv("ANTFLY_BENCH_WAVE_RSS") == null) return;
    const counts = try processMemoryKiB(std.testing.io);
    std.debug.print("passage_resident warm={} after={} rss_kib={d} anon_kib={d} file_kib={d} peak_kib={d}\n", .{ warm, after, counts[0], counts[1], counts[2], counts[3] });
}

pub fn processMemoryKiB(io: std.Io) ![4]u64 {
    const file = try std.Io.Dir.cwd().openFile(io, "/proc/self/status", .{});
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var stream = file.readerStreaming(io, &buffer);
    const raw = try stream.interface.allocRemaining(std.heap.page_allocator, .limited(65536));
    defer std.heap.page_allocator.free(raw);
    return try residentCounts(raw);
}

fn residentCounts(raw: []const u8) ![4]u64 {
    var counts: [4]u64 = @splat(0);
    var seen: [4]bool = @splat(false);
    var lines = std.mem.tokenizeScalar(u8, raw, '\n');
    while (lines.next()) |line| {
        var fields = std.mem.tokenizeAny(u8, line, " \t");
        const name = fields.next() orelse continue;
        for ([_][]const u8{ "VmRSS:", "RssAnon:", "RssFile:", "VmHWM:" }, 0..) |label, i| {
            if (!std.mem.eql(u8, name, label)) continue;
            if (seen[i]) return error.InvalidMemorySample;
            seen[i] = true;
            counts[i] = try std.fmt.parseInt(u64, fields.next() orelse return error.InvalidMemorySample, 10);
            if (!std.mem.eql(u8, fields.next() orelse return error.InvalidMemorySample, "kB")) return error.InvalidMemorySample;
        }
    }
    for (seen) |present| if (!present) return error.InvalidMemorySample;
    return counts;
}

test "wave RSS separates anonymous and file pages from lifetime peak" {
    const sample = "VmHWM:\t902 kB\nVmRSS: 345 kB\nRssFile: 245 kB\nRssAnon: 100 kB\n";
    try std.testing.expectEqual([4]u64{ 345, 100, 245, 902 }, try residentCounts(sample));
    try std.testing.expectError(error.InvalidMemorySample, residentCounts("VmRSS: 123 kB"));
    try std.testing.expectError(error.InvalidMemorySample, residentCounts(sample ++ "VmRSS: 123 kB"));
    try std.testing.expectError(error.InvalidMemorySample, residentCounts("VmRSS: 123 B\nRssAnon: 100 kB\nRssFile: 23 kB\nVmHWM: 123 kB"));
}

/// Call only after syncing disposable scratch files. A completed sync
/// may race page release. Never start timing until mincore confirms
/// every page is absent, including on the last attempt.
pub fn evictSyncedFixture(alloc: std.mem.Allocator, file: std.Io.File, map: []align(std.heap.page_size_min) u8) !usize {
    return evictSyncedFixtureIo(alloc, std.testing.io, file, map);
}

pub fn evictSyncedFixtureIo(alloc: std.mem.Allocator, io: std.Io, file: std.Io.File, map: []align(std.heap.page_size_min) u8) !usize {
    return evictReconstructedFile(ReconstructedFile{ .alloc = alloc, .io = io, .file = file, .map = map });
}

fn evictReconstructedFile(file: anytype) !usize {
    for ([_]u64{ 1, 4, 16, 64 }) |delay| {
        return file.evict() catch |err| switch (err) {
            error.FixturePagesStillResident => {
                try file.wait(delay);
                continue;
            },
            else => return err,
        };
    }
    return file.evict();
}

const ReconstructedFile = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    file: std.Io.File,
    map: []align(std.heap.page_size_min) u8,

    fn evict(self: @This()) !usize {
        return evictMappedFile(self.alloc, self.file, self.map);
    }

    fn wait(self: @This(), delay: u64) !void {
        try self.file.sync(self.io);
        try self.io.sleep(.fromMilliseconds(@intCast(delay)), .awake);
    }
};

test "cold reconstructed files require verified eviction even after transient residency" {
    const Probe = struct {
        remaining: usize,
        waited: u64 = 0,
        unavailable: bool = false,
        fn evict(self: *@This()) !usize {
            if (self.unavailable) return error.ResidencyUnavailable;
            if (self.remaining == 0) return 42;
            self.remaining -= 1;
            return error.FixturePagesStillResident;
        }
        fn wait(self: *@This(), delay: u64) !void {
            self.waited += delay;
        }
    };
    var transient = Probe{ .remaining = 1 };
    try std.testing.expectEqual(42, try evictReconstructedFile(&transient));
    try std.testing.expectEqual(1, transient.waited);
    var last = Probe{ .remaining = 4 };
    try std.testing.expectEqual(42, try evictReconstructedFile(&last));
    try std.testing.expectEqual(85, last.waited);
    var pinned = Probe{ .remaining = 5 };
    try std.testing.expectError(error.FixturePagesStillResident, evictReconstructedFile(&pinned));
    try std.testing.expectEqual(85, pinned.waited);
    var unavailable = Probe{ .remaining = 0, .unavailable = true };
    try std.testing.expectError(error.ResidencyUnavailable, evictReconstructedFile(&unavailable));
    try std.testing.expectEqual(0, unavailable.waited);
}
