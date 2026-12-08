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

//! CLI producer and TLA+ exporter for the production `managed-index-readiness`
//! history (db_index_races.ManagedReadinessScenario): a real DB with an LSM
//! primary store, a managed dense index, the enrichment runtime, restart and
//! repair cancellation. `vopr tla --domain derived` replays a recorded history
//! with `antfly_trace_writer.protocol_sink` set, so the protocol events the
//! production code emits (replay journal appends/retirement, derived catch-up,
//! repair intents, enrichment lease and pass steps) become NDJSON for the
//! Trace modules under zig/specs/tla/storage/db/.

const std = @import("std");
const builtin = @import("builtin");
const vopr = @import("vopr");
const tracing = @import("antfly_local_sources").tracing_antfly_trace_writer;

pub const Scenario = @import("db_index_races.zig").ManagedReadinessScenario;
pub const cli_name = "managed-index-readiness";
pub const transition_budget: usize = 1024;

// The scenario runs production steps on VoprIo fibers. Native stack capture
// is undefined there, so use the same allocator configuration as its tests.
var alloc_state: ?std.heap.SafeAllocator = null;

fn allocator() std.mem.Allocator {
    if (alloc_state == null) alloc_state = std.heap.SafeAllocator.init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    return alloc_state.?.allocator();
}

pub fn isCliName(name: []const u8) bool {
    return std.mem.eql(u8, name, cli_name);
}

pub fn matches(artifact: *const vopr.trace.Trace) bool {
    return std.mem.eql(u8, artifact.header.scenario, Scenario.name);
}

pub fn record(seed: u64) !vopr.trace.Trace {
    var source = vopr.choice.PrefixedFairSeeded.init(&.{}, seed);
    return vopr.runner.run(Scenario, allocator(), source.source(), .{
        .system = "antfly",
        .seed = seed,
        .transition_budget = transition_budget,
        .source_revision = "managed-index-readiness-vopr-v3",
        .target = "native",
        .optimize = @tagName(builtin.mode),
    });
}

pub fn replay(recorded: *const vopr.trace.Trace) !vopr.trace.Trace {
    return vopr.replay.exact(Scenario, allocator(), recorded);
}

/// Exact replay with the protocol sink installed. Emission writes only to
/// `writer`; it never changes a choice, so the replay check still holds.
pub fn replayToTrace(recorded: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    if (!matches(recorded)) return error.UnsupportedDomainScenario;
    tracing.protocol_sink = writer;
    defer tracing.protocol_sink = null;
    return vopr.replay.exact(Scenario, allocator(), recorded);
}

/// `vopr tla --domain derived --trace <history> --out <ndjson>`.
pub fn tlaCommand(alloc: std.mem.Allocator, io: std.Io, input: []const u8, output: []const u8) !void {
    const encoded = try std.Io.Dir.cwd().readFileAlloc(io, input, alloc, .limited(2 * 1024 * 1024 * 1024));
    defer alloc.free(encoded);
    var recorded = try vopr.trace.parseAlloc(alloc, encoded);
    defer recorded.deinit();
    var ndjson: std.Io.Writer.Allocating = .init(alloc);
    defer ndjson.deinit();
    var replayed = try replayToTrace(&recorded, &ndjson.writer);
    defer replayed.deinit();
    var events: usize = 0;
    var lines = std.mem.splitScalar(u8, ndjson.written(), '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, line, .{});
        defer parsed.deinit();
        const event = parsed.value.object.get("event") orelse return error.InvalidTlaTraceRecord;
        if (event.object.get("name") == null) return error.InvalidTlaTraceRecord;
        events += 1;
    }
    if (events == 0) return error.EmptyTlaTrace;
    if (std.fs.path.dirname(output)) |parent| {
        if (!std.fs.path.isAbsolute(parent)) try std.Io.Dir.cwd().createDirPath(io, parent);
    }
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = output, .data = ndjson.written() });
    std.debug.print("VOPR TLA export domain=derived events={d} trace={s} out={s}\n", .{ events, input, output });
}
