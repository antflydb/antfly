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
const choice = @import("choice.zig");
const runner = @import("runner.zig");
const scenario_contract = @import("scenario.zig");
const trace = @import("trace.zig");

/// Run a seed in two clean worlds, including seeds that violate a property
/// or return a scenario error. Always replay before interpreting the result.
/// An execution error must recur with the same recorded prefix. A successful
/// retry or different failure makes the original failure non-reproducible.
pub fn checkedSeed(comptime Scenario: type, allocator: std.mem.Allocator, config: runner.Config) !trace.Trace {
    var recorded = try replayedSeed(Scenario, allocator, config);
    errdefer recorded.deinit();
    if (recorded.failures.items.len != 0 or recorded.summary.?.property_failures != 0) {
        for (recorded.failures.items) |failure| {
            std.debug.print("replayed failure {s} seed={d} step={d} {s} fingerprint={x}\n", .{
                Scenario.name, config.seed.?, failure.index, failure.identity, failure.fingerprint,
            });
        }
        return error.ReplayedScenarioFailure;
    }
    return recorded;
}

/// Record a seed when the caller persists the candidate before exact replay.
/// An execution that returns no complete trace must reproduce here, since
/// the caller has no valid artifact to pass to the normal replay path.
pub fn recordSeed(comptime Scenario: type, allocator: std.mem.Allocator, config: runner.Config) !trace.Trace {
    const seed = config.seed orelse return error.MissingReplaySeed;
    var seeded = choice.Seeded.init(seed);
    return recordChoices(Scenario, allocator, seeded.source(), config);
}

// A mutator can reject a splice or exhaust a scripted suffix. That is a
// rejection of the supplied choices, not an interrupted scenario. It must
// reach the search policy intact instead of replaying an incomplete input.
const Selection = struct {
    inner: choice.Source,
    rejected: bool = false,

    fn source(self: *@This()) choice.Source {
        return .{ .ptr = self, .choose_fn = choose, .finish_fn = finish };
    }
    fn choose(ptr: *anyopaque, request: choice.Request) !@import("id.zig").StableId {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        errdefer self.rejected = true;
        return self.inner.choose(request);
    }
    fn finish(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        errdefer self.rejected = true;
        try self.inner.finish();
    }
};

/// Cover scripted, mutated and spliced schedules too. Replay the recorded
/// decisions, never rerun a stateful mutator to reconstruct its choices.
pub fn recordChoices(comptime Scenario: type, allocator: std.mem.Allocator, choices: choice.Source, config: runner.Config) !trace.Trace {
    var selection: Selection = .{ .inner = choices };
    var interrupted: ?trace.Trace = null;
    defer if (interrupted) |*partial| partial.deinit();
    return runner.runCapturingFailure(Scenario, allocator, selection.source(), config, &interrupted) catch |err| {
        if (selection.rejected) return err;
        return reproduceInterruption(Scenario, allocator, config, err, if (interrupted) |*p| p else null);
    };
}

/// Qualify checkpoint-accelerated search against execution from the
/// beginning. A restore-only error during the suffix must not be accepted
/// just because the same checkpoint would produce it a second time.
pub fn recordSuffix(
    comptime Scenario: type,
    allocator: std.mem.Allocator,
    parent: *const trace.Trace,
    checkpoint: @import("snapshot.zig").Logical,
    choices: choice.Source,
    recorder: ?*@import("flight_recorder.zig").Recorder,
) !trace.Trace {
    var selection: Selection = .{ .inner = choices };
    var interrupted: ?trace.Trace = null;
    defer if (interrupted) |*partial| partial.deinit();
    return runner.resumeCapturingFailure(Scenario, allocator, parent, checkpoint, selection.source(), recorder, &interrupted) catch |err| {
        if (selection.rejected) return err;
        const prefix = if (interrupted) |*p| p else return err;
        return reproduceInterruption(Scenario, allocator, runner.configFromTrace(parent), err, prefix);
    };
}

fn reproduceInterruption(
    comptime Scenario: type,
    allocator: std.mem.Allocator,
    config: runner.Config,
    err: anyerror,
    prefix: ?*const trace.Trace,
) !trace.Trace {
    var source: choice.Replay = .{
        .records = if (prefix) |p| p.choices.items else &.{},
        .expected_transitions = if (prefix) |p| p.transitions.items else &.{},
        .diagnostics = false,
    };
    var second: ?trace.Trace = null;
    defer if (second) |*partial| partial.deinit();
    var retry = config;
    retry.flight_recorder = null;
    retry.event_observer = null;
    var unexpected = runner.runCapturingFailure(Scenario, allocator, source.source(), retry, &second) catch |again| {
        if (err != again or (prefix == null) != (second == null)) return error.ReplayFailureDiverged;
        if (prefix) |p| {
            if (source.cursor != p.choices.items.len or !try p.interruptedEqual(&second.?, allocator))
                return error.ReplayFailureDiverged;
        }
        return err;
    };
    unexpected.deinit();
    return error.ReplayFailureDiverged;
}

/// Standalone qualification must verify discovery and replay in fresh
/// worlds before deciding whether the seed passed.
pub fn replayedSeed(comptime Scenario: type, allocator: std.mem.Allocator, config: runner.Config) !trace.Trace {
    const seed = config.seed orelse return error.MissingReplaySeed;
    var seeded = choice.Seeded.init(seed);
    return replayedChoices(Scenario, allocator, seeded.source(), config, 1);
}

/// Qualify the decision stream before the caller checks any application
/// property. Consume a scripted or stateful chooser only once. Each replay
/// uses the recorded decisions in a fresh world, even for a failing history.
pub fn replayedChoices(
    comptime Scenario: type,
    allocator: std.mem.Allocator,
    choices: choice.Source,
    config: runner.Config,
    comptime repetitions: usize,
) !trace.Trace {
    if (repetitions == 0) @compileError("qualification requires at least one replay");
    var recorded = try recordChoices(Scenario, allocator, choices, config);
    errdefer recorded.deinit();
    for (0..repetitions) |_| {
        var repeated = try exactWithContext(Scenario, allocator, &recorded, config.scenario_context);
        repeated.deinit();
    }
    return recorded;
}

/// Rebuild a clean world, consume the authoritative decision stream, and then
/// require the complete canonical artifact (events, observations, properties,
/// failures, and summary included) to match byte for byte.
pub fn exact(comptime Scenario: type, allocator: std.mem.Allocator, recorded: *const trace.Trace) !trace.Trace {
    return exactWithContext(Scenario, allocator, recorded, null);
}

/// Exact replay with a diagnostic-only scenario context. The complete VOPR
/// artifact must remain byte-identical, proving the side sink did not affect
/// simulation semantics.
pub fn exactWithContext(
    comptime Scenario: type,
    allocator: std.mem.Allocator,
    recorded: *const trace.Trace,
    scenario_context: ?*anyopaque,
) !trace.Trace {
    comptime scenario_contract.assertContract(Scenario);
    try recorded.validate();
    if (!std.mem.eql(u8, recorded.header.scenario, Scenario.name)) return error.IncompatibleScenario;
    if (recorded.header.scenario_version != Scenario.version) return error.IncompatibleScenarioVersion;

    var source = choice.Replay{
        .records = recorded.choices.items,
        .expected_transitions = recorded.transitions.items,
    };
    var config = runner.configFromTrace(recorded);
    config.scenario_context = scenario_context;
    var replayed = try runner.run(Scenario, allocator, source.source(), config);
    errdefer replayed.deinit();

    if (!try recorded.canonicalEqual(&replayed, allocator)) {
        return error.ReplayArtifactDiverged;
    }
    return replayed;
}

fn lineAt(bytes: []const u8, offset: usize) []const u8 {
    const bounded = @min(offset, bytes.len);
    const start = if (std.mem.lastIndexOfScalar(u8, bytes[0..bounded], '\n')) |newline|
        newline + 1
    else
        0;
    const end = if (std.mem.indexOfScalarPos(u8, bytes, bounded, '\n')) |newline|
        newline
    else
        bytes.len;
    return bytes[start..end];
}

test "exact replay diagnostics select the differing canonical line" {
    const artifact = "header\nchoice\nobservation\n";
    try std.testing.expectEqualStrings("header", lineAt(artifact, 2));
    try std.testing.expectEqualStrings("choice", lineAt(artifact, 9));
    try std.testing.expectEqualStrings("observation", lineAt(artifact, 18));
    try std.testing.expectEqualStrings("", lineAt(artifact, artifact.len));
}
