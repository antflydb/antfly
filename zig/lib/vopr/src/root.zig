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

pub const choice = @import("choice.zig");
pub const command = @import("command.zig");
pub const benchmark = @import("benchmark.zig");
pub const causal = @import("causal.zig");
pub const clock_fault = @import("clock_fault.zig");
pub const collector = @import("collector.zig");
pub const coverage = @import("coverage.zig");
pub const corpus = @import("corpus.zig");
pub const event = @import("event.zig");
pub const event_query = @import("event_query.zig");
pub const event_set = @import("event_set.zig");
pub const event_stream = @import("event_stream.zig");
pub const flight_recorder = @import("flight_recorder.zig");
pub const debugger = @import("debugger.zig");
pub const debug_recipe = @import("debug_recipe.zig");
pub const determinism = @import("determinism.zig");
pub const deployment = @import("deployment.zig");
pub const explorer = @import("explorer.zig");
pub const fault = @import("fault.zig");
pub const fault_vopr_io = @import("fault_vopr_io.zig");
pub const fixture = @import("fixture.zig");
pub const health = @import("health.zig");
pub const id = @import("id.zig");
pub const meta_test = @import("meta_test.zig");
pub const multiverse = @import("multiverse.zig");
pub const observation = @import("observation.zig");
pub const outcome = @import("outcome.zig");
pub const property = @import("property.zig");
pub const replay = @import("replay.zig");
pub const report = @import("report.zig");
pub const run_index = @import("run_index.zig");
pub const reducer = @import("reducer.zig");
pub const runtime = @import("runtime.zig");
pub const scheduler = @import("scheduler.zig");
pub const vopr_io = @import("vopr_io.zig");
pub const vopr_io_file = @import("vopr_io_file.zig");
pub const vopr_io_instrumentation = @import("vopr_io_instrumentation.zig");
pub const vopr_io_net = @import("vopr_io_net.zig");
pub const vopr_io_process = @import("vopr_io_process.zig");
pub const vopr_io_task = @import("vopr_io_task.zig");
pub const vopr_io_scenario_test = @import("vopr_io_scenario_test.zig");
pub const sim_runtime = @import("sim_runtime.zig");
pub const snapshot = @import("snapshot.zig");
pub const splice = @import("splice.zig");
pub const runner = @import("runner.zig");
pub const scenario = @import("scenario.zig");
pub const service_rate = @import("service_rate.zig");
pub const trace = @import("trace.zig");
pub const transition = @import("transition.zig");
pub const time = @import("time.zig");

const ToyScenario = @import("toy_scenario.zig").ToyScenario;

const FailingScenario = struct {
    pub const name: []const u8 = "phase0-failing-toy";
    pub const version: u32 = 1;
    const failure_id = id.stable("property", "toy.injected_failure");
    const fault_id = id.stable("transition", "toy.injected_fault");
    pub const properties = &[_]property.Declaration{.{ .id = failure_id, .name = "toy.injected_failure", .kind = .always }};
    pub const World = struct { complete: bool = false };

    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(_: *World, list: *transition.List, allocator: std.mem.Allocator) !void {
        try list.append(allocator, .{ .id = fault_id, .name = "toy.injected_fault", .kind = .fault });
    }
    pub fn execute(world: *World, _: transition.Transition, events: *event.Sink, allocator: std.mem.Allocator) !outcome.TransitionOutcome {
        world.complete = true;
        try events.emitNamed(allocator, .injected_error, "toy.fault_injected", 1);
        return outcome.TransitionOutcome.injectedError("toy.fault_injected", 1);
    }
    pub fn observe(world: *World, builder: *observation.Builder, allocator: std.mem.Allocator) !void {
        try builder.addNamed(allocator, "toy.complete", @intFromBool(world.complete));
    }
    pub fn evaluate(_: *World, sink: *property.Sink, allocator: std.mem.Allocator) !void {
        try sink.check(allocator, failure_id, false);
    }
    pub fn done(world: *World) bool {
        return world.complete;
    }
};

fn NoTransitionScenario(comptime classification: ?scenario.NoTransition) type {
    return struct {
        pub const name: []const u8 = if (classification == null) "blocked-default" else switch (classification.?) {
            .clean_quiescence => "blocked-clean",
            .expected_blocked => "blocked-expected",
            .liveness_failure => "blocked-liveness",
            .harness_deadlock => "blocked-harness",
        };
        pub const version: u32 = 1;
        pub const properties = &[_]property.Declaration{};
        pub const World = struct {};
        pub fn init(_: std.mem.Allocator) !World {
            return .{};
        }
        pub fn deinit(_: *World, _: std.mem.Allocator) void {}
        pub fn enumerate(_: *World, _: *transition.List, _: std.mem.Allocator) !void {}
        pub fn execute(_: *World, _: transition.Transition, _: *event.Sink, _: std.mem.Allocator) !outcome.TransitionOutcome {
            return error.UnreachableTransition;
        }
        pub fn observe(_: *World, _: *observation.Builder, _: std.mem.Allocator) !void {}
        pub fn evaluate(_: *World, _: *property.Sink, _: std.mem.Allocator) !void {}
        pub fn done(_: *World) bool {
            return false;
        }
        pub fn classifyNoTransition(_: *World) scenario.NoTransition {
            if (classification) |value| return value;
            unreachable;
        }
    };
}

const BudgetScenario = struct {
    pub const name: []const u8 = "budget-terminated";
    pub const version: u32 = 1;
    const step_id = id.stable("transition", "budget.step");
    pub const properties = &[_]property.Declaration{};
    pub const World = struct { steps: u64 = 0 };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(_: *World, list: *transition.List, allocator: std.mem.Allocator) !void {
        try list.append(allocator, .{ .id = step_id, .name = "budget.step", .kind = .workload });
    }
    pub fn execute(world: *World, _: transition.Transition, _: *event.Sink, _: std.mem.Allocator) !outcome.TransitionOutcome {
        world.steps += 1;
        return outcome.TransitionOutcome.applied();
    }
    pub fn observe(world: *World, builder: *observation.Builder, allocator: std.mem.Allocator) !void {
        try builder.addNamed(allocator, "budget.steps", @intCast(world.steps));
    }
    pub fn evaluate(_: *World, _: *property.Sink, _: std.mem.Allocator) !void {}
    pub fn done(_: *World) bool {
        return false;
    }
};

test "toy scenario records, parses, and exactly replays" {
    var seeded = choice.Seeded.init(0xa17f_0001);
    var recorded = try runner.run(ToyScenario, std.testing.allocator, seeded.source(), .{
        .system = "vopr-test",
        .seed = 0xa17f_0001,
        .transition_budget = 4,
        .source_revision = "phase0-test",
        .target = "test",
        .optimize = "Debug",
    });
    defer recorded.deinit();
    const encoded = try recorded.renderAlloc(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"format\":\"vopr-trace-v1\"") != null);

    var parsed = try trace.parseAlloc(std.testing.allocator, encoded);
    defer parsed.deinit();
    try std.testing.expect(try recorded.canonicalEqual(&parsed, std.testing.allocator));
    for (0..100) |_| {
        var replayed = try replay.exact(ToyScenario, std.testing.allocator, &parsed);
        replayed.deinit();
    }
    try std.testing.expectEqual(@as(u64, 0), parsed.summary.?.property_failures);
}

test "exact replay rejects a scenario ABI mismatch" {
    var seeded = choice.Seeded.init(7);
    var recorded = try runner.run(ToyScenario, std.testing.allocator, seeded.source(), .{ .seed = 7, .transition_budget = 4 });
    defer recorded.deinit();
    recorded.header.scenario_version += 1;
    try std.testing.expectError(error.IncompatibleScenarioVersion, replay.exact(ToyScenario, std.testing.allocator, &recorded));
}

test "logical checkpoint resumes a mutated suffix with exact property history" {
    var seeded = choice.Seeded.init(0xc4ec_5001);
    var parent = try runner.run(ToyScenario, std.testing.allocator, seeded.source(), .{
        .system = "vopr-test",
        .seed = 0xc4ec_5001,
        .transition_budget = 4,
    });
    defer parent.deinit();
    var mutation_index: usize = 0;
    for (parent.choices.items, 0..) |record, index| {
        if (index > 0 and record.enabled_ids.len > 1) {
            mutation_index = index;
            break;
        }
    }
    const record = parent.choices.items[mutation_index];
    var replacement = record.selected_id;
    for (record.enabled_ids) |candidate| {
        if (candidate != record.selected_id) {
            replacement = candidate;
            break;
        }
    }
    try std.testing.expect(replacement != record.selected_id);

    var checkpoint = try runner.captureCheckpoint(ToyScenario, std.testing.allocator, &parent, mutation_index);
    defer checkpoint.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, ToyScenario.properties.len), checkpoint.property_statuses.len);
    var mutating = choice.Mutating.initAt(parent.choices.items, mutation_index, replacement, 0x55aa, mutation_index);
    var resumed = try replay.recordSuffix(ToyScenario, std.testing.allocator, &parent, checkpoint, mutating.source(), null);
    defer resumed.deinit();
    var replayed = try replay.exact(ToyScenario, std.testing.allocator, &resumed);
    replayed.deinit();
}

test "checkpoint interruption must reproduce from an empty world with the original prefix" {
    const Case = struct {
        pub const name = ToyScenario.name;
        pub const version = ToyScenario.version;
        pub const World = ToyScenario.World;
        pub const properties = ToyScenario.properties;
        pub const init = ToyScenario.init;
        pub const deinit = ToyScenario.deinit;
        pub const enumerate = ToyScenario.enumerate;
        pub const observe = ToyScenario.observe;
        pub const evaluate = ToyScenario.evaluate;
        pub const done = ToyScenario.done;
        pub const snapshotAlloc = ToyScenario.snapshotAlloc;
        pub fn restoreSnapshot(world: *World, bytes: []const u8, a: std.mem.Allocator) !void {
            try ToyScenario.restoreSnapshot(world, bytes, a);
            // Inject a restoration bug only at the second checkpoint.
            if (world.steps == 2) world.counter += 1;
        }
        pub fn execute(world: *World, selected: transition.Transition, events: *event.Sink, a: std.mem.Allocator) !outcome.TransitionOutcome {
            if (selected.id == ToyScenario.decrement_id) {
                if (world.counter != world.steps) return error.RestoreOnlyFailure;
                return error.InjectedExecutionFailure;
            }
            return ToyScenario.execute(world, selected, events, a);
        }
    };
    const a = std.testing.allocator;
    const increments: [4]u64 = @splat(ToyScenario.increment_id);
    var script = choice.Scripted{ .selections = &increments };
    var parent = try replay.replayedChoices(Case, a, script.source(), .{ .seed = 44, .transition_budget = 4 }, 1);
    defer parent.deinit();
    var checkpoint = try runner.captureCheckpoint(Case, a, &parent, 1);
    defer checkpoint.deinit(a);

    // Decrement is only enabled after a prior increment. The original
    // prefix must be replayed even though the script is suffix-only.
    var suffix = choice.Scripted{ .selections = &.{ToyScenario.decrement_id} };
    try std.testing.expectError(error.InjectedExecutionFailure, replay.recordSuffix(Case, a, &parent, checkpoint, suffix.source(), null));
    try std.testing.expectEqual(@as(usize, 1), suffix.cursor);

    // Restoring the same bytes twice would hide this divergence.
    var broken = try runner.captureCheckpoint(Case, a, &parent, 2);
    defer broken.deinit(a);
    suffix = .{ .selections = &.{ToyScenario.decrement_id} };
    try std.testing.expectError(error.ReplayFailureDiverged, replay.recordSuffix(Case, a, &parent, broken, suffix.source(), null));
    try std.testing.expectEqual(@as(usize, 1), suffix.cursor);
}

test "checked seed replays property violations and interrupted executions before reporting them" {
    const Probe = struct {
        starts: u8 = 0,
        mode: enum { violation, interrupted, changed_prefix, changed_payload, changed_event, changed_error, unexpected_success },
    };
    const Case = struct {
        pub const name: []const u8 = "checked-seed-failure";
        pub const version: u32 = 1;
        pub const properties = FailingScenario.properties;
        pub const World = struct { probe: *Probe, step: u8 = 0 };

        pub fn init(_: std.mem.Allocator) !World {
            return error.MissingProbe;
        }
        pub fn initWithContext(_: std.mem.Allocator, ctx: ?*anyopaque) !World {
            const probe: *Probe = @ptrCast(@alignCast(ctx orelse return error.MissingProbe));
            probe.starts += 1;
            return .{ .probe = probe };
        }
        pub fn deinit(_: *World, _: std.mem.Allocator) void {}
        pub fn enumerate(w: *World, list: *transition.List, a: std.mem.Allocator) !void {
            const drift = w.step == 1 and w.probe.mode == .changed_payload and w.probe.starts == 2;
            try list.append(a, .{ .id = FailingScenario.fault_id, .name = "toy.injected_fault", .kind = .fault, .parameter = @intFromBool(drift) });
        }
        pub fn execute(w: *World, _: transition.Transition, events: *event.Sink, a: std.mem.Allocator) !outcome.TransitionOutcome {
            w.step += 1;
            const drift = w.step == 2 and w.probe.mode == .changed_event and w.probe.starts == 2;
            try events.emitNamed(a, .domain, "toy.submit", @intFromBool(drift));
            if (w.step == 2 and w.probe.mode != .violation) {
                if (w.probe.starts == 2 and w.probe.mode == .unexpected_success) return .applied();
                if (w.probe.starts == 2 and w.probe.mode == .changed_error) return error.DifferentFailure;
                return error.InjectedExecutionFailure;
            }
            return .applied();
        }
        pub fn observe(w: *World, builder: *observation.Builder, a: std.mem.Allocator) !void {
            const drift = w.step == 1 and w.probe.mode == .changed_prefix and w.probe.starts == 2;
            try builder.addNamed(a, "toy.step", if (drift) 99 else w.step);
        }
        pub fn evaluate(w: *World, sink: *property.Sink, a: std.mem.Allocator) !void {
            try sink.check(a, FailingScenario.failure_id, w.probe.mode != .violation);
        }
        pub fn done(w: *World) bool {
            return w.step == 2;
        }
    };
    for (std.meta.tags(@FieldType(Probe, "mode"))) |mode| {
        var probe: Probe = .{ .mode = mode };
        const expected = switch (mode) {
            .violation => error.ReplayedScenarioFailure,
            .interrupted => error.InjectedExecutionFailure,
            else => error.ReplayFailureDiverged,
        };
        try std.testing.expectError(expected, replay.checkedSeed(Case, std.testing.allocator, .{
            .seed = 5,
            .transition_budget = 4,
            .scenario_context = &probe,
        }));
        try std.testing.expectEqual(@as(u8, 2), probe.starts);
    }

    // The presented choice stream may have come from search. Its cursor
    // must advance only once, including when execution fails.
    const injected_id = FailingScenario.fault_id;
    var probe: Probe = .{ .mode = .interrupted };
    const config: runner.Config = .{ .seed = 5, .transition_budget = 4, .scenario_context = &probe };
    var script = choice.Scripted{ .selections = &.{ injected_id, injected_id } };
    try std.testing.expectError(error.InjectedExecutionFailure, replay.recordChoices(Case, std.testing.allocator, script.source(), config));
    try std.testing.expectEqual(@as(usize, 2), script.cursor);
    try std.testing.expectEqual(@as(u8, 2), probe.starts);

    probe = .{ .mode = .violation };
    script = .{ .selections = &.{ injected_id, injected_id } };
    var failed = try replay.replayedChoices(Case, std.testing.allocator, script.source(), config, 3);
    defer failed.deinit();
    try std.testing.expect(failed.summary.?.property_failures != 0);
    try std.testing.expectEqual(@as(u8, 4), probe.starts);
    try std.testing.expectEqual(@as(usize, 2), script.cursor);

    probe = .{ .mode = .interrupted };
    script = .{ .selections = &.{injected_id} };
    try std.testing.expectError(error.ScriptExhausted, replay.recordChoices(Case, std.testing.allocator, script.source(), config));
    try std.testing.expectEqual(@as(u8, 1), probe.starts);
    probe = .{ .mode = .violation };
    script = .{ .selections = &.{ injected_id, injected_id, injected_id } };
    try std.testing.expectError(error.UnusedScriptChoices, replay.recordChoices(Case, std.testing.allocator, script.source(), config));
    try std.testing.expectEqual(@as(u8, 1), probe.starts);
}

test "property violations are recorded with stable failure fingerprints" {
    var seeded = choice.Seeded.init(3);
    var recorded = try runner.run(FailingScenario, std.testing.allocator, seeded.source(), .{ .seed = 3, .transition_budget = 1 });
    defer recorded.deinit();
    try std.testing.expectEqual(@as(u64, 1), recorded.summary.?.property_failures);
    try std.testing.expectEqual(@as(usize, 1), recorded.failures.items.len);
    try std.testing.expectEqual(@as(usize, 1), recorded.faults.items.len);
    try std.testing.expectEqual(id.stable("failure", "toy.injected_failure"), recorded.failures.items[0].fingerprint);

    var replayed = try replay.exact(FailingScenario, std.testing.allocator, &recorded);
    replayed.deinit();
}

test "bounded histories stop cleanly at their transition budget" {
    var seeded = choice.Seeded.init(4);
    var recorded = try runner.run(BudgetScenario, std.testing.allocator, seeded.source(), .{ .seed = 4, .transition_budget = 2 });
    defer recorded.deinit();
    try std.testing.expectEqual(@as(u64, 2), recorded.summary.?.transitions);
    try std.testing.expectEqual(@as(usize, 0), recorded.failures.items.len);
    var replayed = try replay.exact(BudgetScenario, std.testing.allocator, &recorded);
    replayed.deinit();
}

test "no-transition states distinguish clean liveness and harness outcomes" {
    const Clean = NoTransitionScenario(.clean_quiescence);
    var seeded = choice.Seeded.init(5);
    var clean = try runner.run(Clean, std.testing.allocator, seeded.source(), .{ .seed = 5, .transition_budget = 1 });
    defer clean.deinit();
    try std.testing.expectEqual(@as(u64, 0), clean.summary.?.transitions);
    try std.testing.expectEqual(@as(usize, 0), clean.failures.items.len);

    const Liveness = NoTransitionScenario(.{ .liveness_failure = "test.recovery_stalled" });
    var liveness = try runner.run(Liveness, std.testing.allocator, seeded.source(), .{ .seed = 5, .transition_budget = 1 });
    defer liveness.deinit();
    try std.testing.expectEqual(@as(usize, 1), liveness.failures.items.len);
    try std.testing.expectEqual(trace.FailureClass.liveness, liveness.failures.items[0].class);

    const Harness = NoTransitionScenario(.{ .harness_deadlock = "test.scheduler_deadlock" });
    try std.testing.expectError(error.ScenarioDeadlock, runner.run(Harness, std.testing.allocator, seeded.source(), .{ .seed = 5, .transition_budget = 1 }));
}

test "record and replay paths are allocation-failure safe" {
    const AllocationRunner = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var seeded = choice.Seeded.init(19);
            var recorded = try runner.run(ToyScenario, allocator, seeded.source(), .{ .seed = 19, .transition_budget = 4 });
            defer recorded.deinit();
            const encoded = try recorded.renderAlloc(allocator);
            defer allocator.free(encoded);
            var parsed = try trace.parseAlloc(allocator, encoded);
            defer parsed.deinit();
            var replayed = try replay.exact(ToyScenario, allocator, &parsed);
            replayed.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, AllocationRunner.run, .{});
}

test "trace parser rejects incompatible format" {
    const invalid = "{\"type\":\"header\",\"format\":\"vopr-trace-v0\",\"simulator_abi\":1,\"system\":\"test\",\"scenario\":\"toy\",\"scenario_version\":1,\"source_revision\":\"x\",\"target\":\"x\",\"optimize\":\"x\"}\n" ++
        "{\"type\":\"config\",\"seed\":null,\"transition_budget\":1}\n";
    try std.testing.expectError(error.IncompatibleTrace, trace.parseAlloc(std.testing.allocator, invalid));
}

test "trace v1 schema is checked in and valid JSON" {
    const schema = @embedFile("vopr-trace-v1.schema.json");
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, schema, .{});
    defer parsed.deinit();
    const object = parsed.value.object;
    try std.testing.expectEqualStrings("https://json-schema.org/draft/2020-12/schema", object.get("$schema").?.string);
    try std.testing.expectEqualStrings("VOPR deterministic simulation trace v1 NDJSON records", object.get("title").?.string);
}

test {
    _ = choice;
    _ = command;
    _ = benchmark;
    _ = causal;
    _ = clock_fault;
    _ = collector;
    _ = coverage;
    _ = corpus;
    _ = event;
    _ = event_query;
    _ = event_set;
    _ = event_stream;
    _ = service_rate;
    _ = flight_recorder;
    _ = debugger;
    _ = debug_recipe;
    _ = explorer;
    _ = fault;
    _ = fixture;
    _ = health;
    _ = id;
    _ = meta_test;
    _ = multiverse;
    _ = observation;
    _ = outcome;
    _ = property;
    _ = replay;
    _ = report;
    _ = run_index;
    _ = reducer;
    _ = runtime;
    _ = scheduler;
    _ = scenario;
    _ = sim_runtime;
    _ = snapshot;
    _ = splice;
    _ = transition;
    _ = time;
    _ = trace;
    _ = vopr_io;
    _ = vopr_io_file;
    _ = vopr_io_instrumentation;
    _ = vopr_io_net;
    _ = vopr_io_process;
    _ = vopr_io_scenario_test;
    _ = vopr_io_task;
    _ = @import("vopr_io_contract_test.zig");
}
