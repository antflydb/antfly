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

//! Where storage mechanisms ask the policy registry for decisions.
//!
//! The policy registry lives with the API; storage mechanisms such as the
//! algebraic index may be compiled into a separate engine archive. The API
//! installs one C-ABI table here (through `storage/engine.zig`, which
//! crosses into the engine archive when it is separate), and mechanisms ask
//! `wanted` before building inputs, then `decide`. A mechanism uses the
//! returned value when there is one and its own decision otherwise; when the
//! verdict carries an experiment it reports the unit's `outcome`. Without a
//! table, or without a policy for the hook, a mechanism pays one atomic load
//! and one call.
const std = @import("std");
const hooks = @import("hooks.zig");
const runtime = @import("runtime.zig");

/// A decision as it crosses the archive boundary. `experiment` is an opaque
/// handle into the registry's counters, valid for the process.
pub const Verdict = extern struct {
    value: i64 = 0,
    decided: bool = false,
    in_experiment: bool = false,
    arm: u8 = 0,
    epoch: u32 = 0,
    experiment: usize = 0,

    /// The policy's value, when a policy decided.
    pub fn policyValue(v: Verdict) ?i64 {
        return if (v.decided) v.value else null;
    }
};

pub const OutcomeC = extern struct {
    latency_us: u64 = 0,
    cost_micro_usd: u64 = 0,
    tokens: u64 = 0,
    quality_loss: u64 = 0,
    failed: bool = false,
};

/// Static C-ABI table the API installs. `configured` is the cheap probe a
/// mechanism asks before building inputs; `decide` evaluates them;
/// `outcome` records an experiment unit's result.
pub const Observer = extern struct {
    configured: *const fn (hook: u8) callconv(.c) bool,
    decide: *const fn (hook: u8, inputs: [*]const i64, len: usize, unit: u64, out: *Verdict) callconv(.c) void,
    outcome: *const fn (verdict: *const Verdict, outcome: *const OutcomeC) callconv(.c) void,
};

var current: std.atomic.Value(?*const Observer) = .init(null);

pub fn set(table: ?*const Observer) void {
    current.store(table, .release);
}

/// Whether a policy is installed for `id`. Mechanisms skip building inputs
/// when it is not.
pub fn wanted(id: hooks.Id) bool {
    const table = current.load(.acquire) orelse return false;
    return table.configured(@backingInt(id));
}

/// Asks for a decision on a mechanism's input. `unit` names the experiment
/// unit (0 for none). The mechanism keeps its own decision unless the
/// verdict is `decided`.
pub fn decide(id: hooks.Id, inputs: []const i64, unit: u64) Verdict {
    var out: Verdict = .{};
    const table = current.load(.acquire) orelse return out;
    table.decide(@backingInt(id), inputs.ptr, inputs.len, unit, &out);
    return out;
}

/// Reports a mechanism's input for shadow evaluation only.
pub fn observe(id: hooks.Id, inputs: []const i64) void {
    _ = decide(id, inputs, 0);
}

/// Records an experiment unit's outcome; nothing when the verdict joined no
/// experiment.
pub fn outcome(verdict: Verdict, o: runtime.Outcome) void {
    if (!verdict.in_experiment) return;
    const table = current.load(.acquire) orelse return;
    const c: OutcomeC = .{ .latency_us = o.latency_us, .cost_micro_usd = o.cost_micro_usd, .tokens = o.tokens, .quality_loss = o.quality_loss, .failed = o.failed };
    table.outcome(&verdict, &c);
}

/// A process-unique experiment unit id for mechanisms whose unit is one call.
pub fn nextUnit() u64 {
    const n = unit_counter.fetchAdd(1, .monotonic);
    // Mix so consecutive units spread across arms; never 0.
    return std.hash.int(n) | 1;
}

var unit_counter: std.atomic.Value(u64) = .init(1);

/// Converts a registry verdict to the C form, for the API side.
pub fn toVerdict(value: ?i64, experiment: ?runtime.Experiment) Verdict {
    var out: Verdict = .{ .value = value orelse 0, .decided = value != null };
    if (experiment) |e| {
        out.in_experiment = true;
        out.arm = @backingInt(e.arm);
        out.epoch = e.epoch;
        out.experiment = @intFromPtr(e.counters);
    }
    return out;
}

/// The registry experiment a verdict names, for the API side.
pub fn experimentOf(v: *const Verdict) ?runtime.Experiment {
    if (!v.in_experiment or v.experiment == 0) return null;
    return .{ .counters = @ptrFromInt(v.experiment), .epoch = v.epoch, .arm = if (v.arm == 0) .control else .canary };
}

test "observer forwards only when a callback is installed" {
    const Recorder = struct {
        var calls: usize = 0;
        var outcomes: usize = 0;
        var last_hook: u8 = 0;
        fn configured(hook: u8) callconv(.c) bool {
            return hook == @backingInt(hooks.Id.storage_materialize);
        }
        fn decideFn(hook: u8, _: [*]const i64, len: usize, unit: u64, out: *Verdict) callconv(.c) void {
            calls += 1;
            last_hook = hook;
            std.debug.assert(len == 3);
            if (unit != 0) out.* = .{ .value = 1, .decided = true, .in_experiment = true, .experiment = 8 };
        }
        fn outcomeFn(_: *const Verdict, _: *const OutcomeC) callconv(.c) void {
            outcomes += 1;
        }
    };
    const inputs = [_]i64{ 1, 2, 3 };
    try std.testing.expect(!wanted(.storage_materialize));
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 0), Recorder.calls);
    const table: Observer = .{ .configured = Recorder.configured, .decide = Recorder.decideFn, .outcome = Recorder.outcomeFn };
    set(&table);
    defer set(null);
    try std.testing.expect(wanted(.storage_materialize));
    try std.testing.expect(!wanted(.storage_split_shard));
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 1), Recorder.calls);
    try std.testing.expectEqual(@backingInt(hooks.Id.storage_materialize), Recorder.last_hook);
    const v = decide(.storage_materialize, &inputs, nextUnit());
    try std.testing.expectEqual(@as(?i64, 1), v.policyValue());
    outcome(v, .{ .latency_us = 5 });
    outcome(.{}, .{ .latency_us = 5 });
    try std.testing.expectEqual(@as(usize, 1), Recorder.outcomes);
    try std.testing.expect(nextUnit() != 0);
}
