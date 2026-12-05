// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//! Run from zig/ with zig test -O ReleaseFast -lc --dep protobuf -Mroot=bench_execution_boundaries.zig -Mprotobuf=lib/protobuf/src/root.zig --test-filter "execution boundary benchmark"
const std = @import("std");
const snappy = @import("pkg/antfly-embedded/src/encoding/snappy.zig");
const dependencies = @import("pkg/inference/src/registry/artifact_dependencies.zig");
const a = std.heap.smp_allocator;

fn now() i96 {
    return std.Io.Clock.awake.now(std.testing.io).nanoseconds;
}

const Control = struct {
    deadline: std.atomic.Value(i64) = .init(0),

    pub fn check(self: *Control) !void {
        const deadline = self.deadline.load(.acquire);
        if (deadline != 0 and now() >= deadline) return error.Canceled;
    }
};

const Kind = enum { snappy_copy, snappy_literal, safetensors, onnx, onnx_nested };

fn run(comptime kind: Kind, input: []const u8, control: *Control, checked: bool) !void {
    try control.check();
    switch (kind) {
        .snappy_copy, .snappy_literal => {
            const output = if (checked) try snappy.decodeWithControl(a, input, control) else try snappy.decode(a, input);
            defer a.free(output);
            std.mem.doNotOptimizeAway(output.ptr);
            try std.testing.expectEqual(@as(usize, 16 << 20), output.len);
        },
        .safetensors, .onnx, .onnx_nested => {
            var paths = if (kind != .safetensors)
                if (checked) try dependencies.onnxWithControl(a, "model.onnx", input, control) else try dependencies.onnx(a, "model.onnx", input)
            else if (checked) try dependencies.safetensorsWithControl(a, "model.index.json", input, control) else try dependencies.safetensors(a, "model.index.json", input);
            defer paths.deinit();
            try std.testing.expectEqual(@as(u32, if (kind != .safetensors) 0 else 1), paths.items.count());
        },
    }
    try control.check();
}

fn compare(comptime kind: Kind, input: []const u8) !void {
    var control: Control = .{};
    for ([_]bool{ false, true }) |interrupt| {
        var samples: [2][9]u64 = undefined;
        for (0..10) |trial| for (0..2) |order| {
            const policy = (order + trial) % 2;
            const start = now();
            const deadline = start + 100 * std.time.ns_per_us;
            control.deadline.store(if (interrupt) @intCast(deadline) else 0, .release);
            const result = run(kind, input, &control, policy == 1);
            const elapsed = now() - if (interrupt) deadline else start;
            if (interrupt) try std.testing.expectError(error.Canceled, result) else try result;
            if (trial != 0) samples[policy][trial - 1] = @intCast(@divTrunc(elapsed, std.time.ns_per_us));
        };
        for (&samples) |*times| std.mem.sort(u64, times, {}, std.sort.asc(u64));
        std.debug.print("boundary kind={s} input_bytes={} expiry={} baseline_us={} checked_us={}\n", .{ @tagName(kind), input.len, interrupt, samples[0][4], samples[1][4] });
    }
}

test "execution boundary benchmark" {
    const bytes = try a.alloc(u8, 16 << 20);
    defer a.free(bytes);
    @memset(bytes, 42);
    const repeated = try snappy.encode(a, bytes);
    defer a.free(repeated);
    try compare(.snappy_copy, repeated);
    var prng = std.Random.DefaultPrng.init(7);
    prng.random().bytes(bytes);
    const literals = try snappy.encode(a, bytes);
    defer a.free(literals);
    try compare(.snappy_literal, literals);

    var index: std.Io.Writer.Allocating = .init(a);
    defer index.deinit();
    try index.writer.writeAll("{\"weight_map\":{");
    for (0..32768) |i| try index.writer.print("{s}\"layer_{}\":\"shard.safetensors\"", .{ if (i == 0) "" else ",", i });
    try index.writer.writeAll("}}");
    try compare(.safetensors, index.written());

    // Repeated protobuf metadata fields, without model weight payloads.
    for (0..bytes.len / 8) |i| bytes[i * 2 ..][0..2].* = .{ 8, 1 };
    try compare(.onnx, bytes[0 .. bytes.len / 4]);
    // Nested graph/node metadata exercises the same checkpoint cadence across messages.
    for (0..bytes.len / 16) |i| bytes[i * 4 ..][0..4].* = .{ 0x3a, 2, 0x0a, 0 };
    try compare(.onnx_nested, bytes[0 .. bytes.len / 4]);
}

test "execution boundary benchmark on local model descriptors" {
    var control: Control = .{};
    inline for (.{ "ANTFLY_BENCH_ONNX", "ANTFLY_BENCH_SAFETENSORS" }, 0..) |env, index| {
        if (std.c.getenv(env)) |path_z| {
            const path = std.mem.span(path_z);
            const input = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, a, .limited(512 << 20));
            defer a.free(input);
            const name = std.fs.path.basename(path);
            var reference = if (index == 0) try dependencies.onnx(a, name, input) else try dependencies.safetensors(a, name, input);
            defer reference.deinit();
            var samples: [2][9]i96 = undefined;
            for (0..10) |trial| for (0..2) |order| {
                const variant = (trial + order) % 2;
                const start = now();
                var paths = if (index == 0)
                    if (variant == 0) try dependencies.onnx(a, name, input) else try dependencies.onnxWithControl(a, name, input, &control)
                else if (variant == 0) try dependencies.safetensors(a, name, input) else try dependencies.safetensorsWithControl(a, name, input, &control);
                defer paths.deinit();
                const end = now();
                try std.testing.expectEqual(reference.items.count(), paths.items.count());
                var keys = paths.items.keyIterator();
                while (keys.next()) |key| try std.testing.expect(reference.items.contains(key.*));
                if (trial > 0) samples[variant][trial - 1] = @divTrunc(end - start, std.time.ns_per_us);
            };
            for (&samples) |*times| std.mem.sort(i96, times, {}, std.sort.asc(i96));
            std.debug.print("descriptor name={s} bytes={} paths={} baseline_us={d} checked_us={d}\n", .{ name, input.len, reference.items.count(), samples[0][4], samples[1][4] });
        }
    }
}

test {
    _ = snappy;
    _ = dependencies;
}
