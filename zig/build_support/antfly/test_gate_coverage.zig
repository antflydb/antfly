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

//! If CI builds a test binary, CI runs every selection of it. A focused step
//! such as `antfly-api-sql-locking-test` used to run its own filters of a
//! gated binary that no job reached, so the suite rotted for weeks. Every such
//! selection now joins `antfly-gated-selections-test`, which CI runs.
//! Deliberately manual steps are exempt, each with its reason.

const std = @import("std");

/// Top-level steps that some workflow under .github/workflows runs.
/// `tools/check_test_gates.py` fails when an entry no longer appears there.
pub const ci_gates = [_][]const u8{
    "unit-test",
    "antfly-unit-test",
    "unit-storage-test-audit",
    "antfly-integration-test",
    "antfly-recall-conformance",
    "antfly-chaos-test",
    "antfly-raft-test",
    "antfly-raft-transport-test",
    "antfly-storage-db-txn-test",
    "antfly-storage-owner-source-test",
    "antfly-media-chunking-test",
    "conformance-test",
    "release-scale-test",
    "recall-harness",
    "vopr-test",
    "vopr-runtime-test",
    "vopr-determinism-audit",
    "secrets-test",
    "secrets-vopr-test",
    "standby-vopr-test",
    "restore-admission-vopr-test",
    "capi-test",
    "capi-smoke",
    "lake-integration-test",
    "lake-execution-abi-integration-test",
    "compiled-image-native-test",
    "compiled-pdf-native-test",
    "opaque-read-session-test",
    "mutation-resource-frame-test",
    "runtime-io-abi-test",
    "storage-fd-admission-link-test",
    "http-low-fd-ratchet-test",
    "inference-test",
    "lib-hash-test",
    "lib-platform-test",
    "lib-chunking-test",
    "lib-scraping-test",
    "memory-test",
    "test-media",
    "test-media-chunking",
    "test-media-http",
    "test-video",
    "test-video-model",
    "grep-test",
};

pub const Exemption = struct { step: []const u8, reason: []const u8 };

pub const aggregate_name = "antfly-gated-selections-test";

/// Walks the configured graph once. Call after every other step is defined.
pub fn add(b: *std.Build, exemptions: []const Exemption) void {
    const aggregate = b.step(aggregate_name, "Run every selection of a CI-built test binary that no other gate runs");
    var gated: Selections = .init(b.allocator);
    var visited = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    for (ci_gates) |name| {
        // Option-gated steps exist only in the configuration CI builds them in.
        const top = b.top_level_steps.get(name) orelse continue;
        collect(b, &top.step, &visited, &gated);
    }
    var report: std.ArrayList(u8) = .empty;
    var absorbed: usize = 0;
    var manual_binaries = std.AutoHashMap(*std.Build.Step.Compile, void).init(b.allocator);
    var added = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    for (b.top_level_steps.keys(), b.top_level_steps.values()) |name, top| {
        if (isGate(name) or std.mem.eql(u8, name, aggregate_name) or exempt(exemptions, name)) continue;
        var seen = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
        var own: Selections = .init(b.allocator);
        collect(b, &top.step, &seen, &own);
        var step_absorbed = false;
        var it = own.iterator();
        while (it.next()) |entry| {
            // A binary no gate runs is a manual product: a benchmark, or a
            // hardware or model qualification. Partial selections of gated
            // binaries are what rot unseen.
            const gate = gated.get(entry.key_ptr.*) orelse {
                manual_binaries.put(entry.key_ptr.*, {}) catch @panic("OOM");
                continue;
            };
            for (entry.value_ptr.items) |run| {
                if (covers(gate, run.selection)) continue;
                if ((added.getOrPut(run.step) catch @panic("OOM")).found_existing) continue;
                aggregate.dependOn(run.step);
                step_absorbed = true;
            }
        }
        if (!step_absorbed) continue;
        absorbed += 1;
        report.print(b.allocator, " {s}", .{name}) catch @panic("OOM");
    }
    const summary = b.step("test-gate-coverage", "Report the selections that " ++ aggregate_name ++ " adds to CI");
    summary.dependOn(&b.addSystemCommand(&.{ "echo", b.fmt(
        aggregate_name ++ " runs {d} selections from {d} steps ({d} manual-only binaries):{s}",
        .{ added.count(), absorbed, manual_binaries.count(), report.items },
    ) }).step);
}

/// Runtime selections of each test binary. An empty list selects every
/// compiled test, matching the antfly test runner's `--suite-filter` rules.
const Selection = []const []const u8;
const Run = struct { step: *std.Build.Step, selection: Selection };

/// Keyed by test binary. A step that runs a gated binary compiles exactly the
/// gate's tests, so filter coverage decides whether its selection is gated.
const Selections = std.AutoHashMap(*std.Build.Step.Compile, std.ArrayListUnmanaged(Run));

/// A test name is selected when it contains any filter, so a gated filter
/// covers every candidate filter that contains it.
fn covers(runs: std.ArrayListUnmanaged(Run), candidate: Selection) bool {
    for (runs.items) |run| if (run.selection.len == 0) return true;
    if (candidate.len == 0) return false;
    for (candidate) |filter| {
        const found = search: for (runs.items) |run| {
            for (run.selection) |gate_filter| if (std.mem.indexOf(u8, filter, gate_filter) != null) break :search true;
        } else false;
        if (!found) return false;
    }
    return true;
}

fn exempt(exemptions: []const Exemption, name: []const u8) bool {
    for (exemptions) |entry| if (std.mem.eql(u8, entry.step, name)) return true;
    return false;
}

fn isGate(name: []const u8) bool {
    for (ci_gates) |gate| if (std.mem.eql(u8, gate, name)) return true;
    return false;
}

/// The test object a run executes, directly or through a linking executable.
fn testObject(run: *std.Build.Step.Run) ?*std.Build.Step.Compile {
    for (run.argv.items) |arg| {
        if (arg != .artifact) continue;
        const artifact = arg.artifact.artifact;
        if (artifact.kind == .@"test" or artifact.kind == .test_obj) return artifact;
        if (artifact.kind != .exe) continue;
        for (artifact.root_module.link_objects.items) |link| {
            if (link == .other_step and (link.other_step.kind == .@"test" or link.other_step.kind == .test_obj)) return link.other_step;
        }
    }
    return null;
}

fn collect(b: *std.Build, step: *std.Build.Step, visited: *std.AutoHashMap(*std.Build.Step, void), selections: *Selections) void {
    if ((visited.getOrPut(step) catch @panic("OOM")).found_existing) return;
    if (step.cast(std.Build.Step.Run)) |run| if (testObject(run)) |object| {
        var filters: std.ArrayListUnmanaged([]const u8) = .empty;
        var listing = false;
        for (run.argv.items, 0..) |arg, i| {
            if (arg != .bytes) continue;
            if (std.mem.eql(u8, arg.bytes, "--list-tests")) listing = true;
            if (std.mem.eql(u8, arg.bytes, "--suite-filter") and i + 1 < run.argv.items.len and run.argv.items[i + 1] == .bytes)
                filters.append(b.allocator, run.argv.items[i + 1].bytes) catch @panic("OOM");
        }
        // An inventory listing does not execute tests.
        if (!listing) {
            // Without runtime filters, the binary's compile filters select.
            const selection: Selection = if (filters.items.len != 0) filters.items else object.filters;
            const entry = selections.getOrPut(object) catch @panic("OOM");
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            entry.value_ptr.append(b.allocator, .{ .step = step, .selection = selection }) catch @panic("OOM");
        }
    };
    for (step.dependencies.items) |dependency| collect(b, dependency, visited, selections);
}
