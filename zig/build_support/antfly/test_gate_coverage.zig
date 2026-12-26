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
    "lake-execution-abi-integration-test",
    "compiled-image-native-test",
    "compiled-pdf-native-test",
    "opaque-read-session-test",
    "mutation-resource-frame-test",
    "runtime-io-abi-test",
    "storage-fd-admission-link-test",
    "http-low-fd-ratchet-test",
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
pub fn add(b: *std.Build, unit_baseline: *std.Build.Step, exemptions: []const Exemption) *std.Build.Step {
    const aggregate = b.step(aggregate_name, "Run every selection of a CI-built test binary that no other gate runs");
    // Graph indexes are needed only during configuration. Share the visited
    // set across roots so aliases and shared compile DAGs are scanned once.
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    var gated: Selections = .init(alloc);
    var visited = std.AutoHashMap(*std.Build.Step, void).init(alloc);
    for (ci_gates) |name| {
        // Option-gated steps exist only in the configuration CI builds them in.
        const top = b.top_level_steps.get(name) orelse continue;
        collect(alloc, &top.step, &visited, &gated);
    }
    // unit-test-inventory compares the named test union before and after
    // ownership exclusions, failing CI on any lost test. The original runs
    // therefore need no replay, even when a different shard owns some names.
    collect(alloc, unit_baseline, &visited, &gated);
    var report: std.ArrayList(u8) = .empty;
    var absorbed: usize = 0;
    var manual_binaries = std.AutoHashMap(*std.Build.Step.Compile, void).init(alloc);
    var added: usize = 0;
    for (b.top_level_steps.keys(), b.top_level_steps.values()) |name, top| {
        if (isGate(name) or std.mem.eql(u8, name, aggregate_name) or exempt(exemptions, name)) continue;
        var own: Selections = .init(alloc);
        collect(alloc, &top.step, &visited, &own);
        var step_absorbed = false;
        var it = own.iterator();
        while (it.next()) |entry| {
            // A binary no gate runs is a manual product: a benchmark, or a
            // hardware or model qualification. Partial selections of gated
            // binaries are what rot unseen.
            const gate = gated.getPtr(entry.key_ptr.*) orelse {
                manual_binaries.put(entry.key_ptr.*, {}) catch @panic("OOM");
                continue;
            };
            for (entry.value_ptr.items) |run| {
                if (covers(gate.*, run.selection)) {
                    // Another run executes these tests, but the focused
                    // filters must still match them: a renamed or deleted
                    // test would otherwise break the focused step unseen.
                    if (validationRun(b, run, entry.key_ptr.*)) |check| aggregate.dependOn(check);
                    continue;
                }
                added += 1;
                aggregate.dependOn(run.step);
                // The aggregate now runs this selection, so a later step whose
                // selection it already covers adds no second execution.
                gate.append(alloc, run) catch @panic("OOM");
                step_absorbed = true;
            }
        }
        if (!step_absorbed) continue;
        absorbed += 1;
        report.print(alloc, " {s}", .{name}) catch @panic("OOM");
    }
    const summary = b.step("test-gate-coverage", "Report the selections that " ++ aggregate_name ++ " adds to CI");
    summary.dependOn(&b.addSystemCommand(&.{ "echo", b.fmt(
        aggregate_name ++ " runs {d} selections from {d} steps ({d} manual-only binaries):{s}",
        .{ added, absorbed, manual_binaries.count(), report.items },
    ) }).step);
    return aggregate;
}

const Filters = []const []const u8;
const Selection = struct {
    suite: Filters = &.{},
    include: Filters = &.{},
    skip: Filters = &.{},
    /// The run fails when any selected test skips.
    require_no_skips: bool = false,
};
const Run = struct { step: *std.Build.Step, selection: Selection };
const Selections = std.AutoHashMap(*std.Build.Step.Compile, std.ArrayListUnmanaged(Run));

/// Match test_runner.matchesSingleFilter. Only dotted filters search the
/// namespace, and ^ anchors the entire qualified name.
fn implies(narrow: []const u8, broad: []const u8) bool {
    if (std.mem.startsWith(u8, broad, "^")) return std.mem.startsWith(u8, narrow, broad);
    if (std.mem.indexOfScalar(u8, broad, '.') == null and
        (std.mem.indexOfScalar(u8, narrow, '.') != null or std.mem.startsWith(u8, narrow, "^"))) return false;
    return std.mem.indexOf(u8, narrow, broad) != null;
}

fn subset(narrow: Filters, broad: Filters) bool {
    for (narrow) |filter| {
        for (broad) |other| {
            if (implies(filter, other)) break;
        } else return false;
    }
    return true;
}

/// Suite and user filters intersect. Prove coverage for each alternative,
/// allowing separate CI shards to cover different alternatives. A gate that
/// excludes more tests cannot establish coverage.
fn covers(runs: std.ArrayListUnmanaged(Run), candidate: Selection) bool {
    const alternatives = if (candidate.suite.len != 0) candidate.suite else candidate.include;
    for (0..@max(1, alternatives.len)) |i| {
        const part = if (alternatives.len == 0) alternatives else alternatives[i..][0..1];
        for (runs.items) |run| {
            const gate = run.selection;
            if (!subset(gate.skip, candidate.skip)) continue;
            // A run that tolerates skips cannot vouch for a strict one.
            if (candidate.require_no_skips and !gate.require_no_skips) continue;
            for ([_]Filters{ gate.suite, gate.include }) |required| {
                if (required.len == 0 or (part.len != 0 and subset(part, required)) or
                    (candidate.include.len != 0 and subset(candidate.include, required))) continue;
                break;
            } else break;
        } else return false;
    }
    return true;
}

/// A copy of a covered run that checks its selection with the same flags
/// and exits without running tests. Only runs of the shared test runner
/// understand `--validate-selection`.
fn validationRun(b: *std.Build, run: Run, compile: *std.Build.Step.Compile) ?*std.Build.Step {
    _ = compile;
    const original = run.step.cast(std.Build.Step.Run) orelse return null;
    return validationCopy(b, original);
}

/// Compilation, inventory and audit prerequisites are kept. A prerequisite
/// that itself executes shared-runner tests (a linked pair's implementation
/// run) is replaced by its own validation copy, so validating a covered
/// consumer never executes the tests another gate already runs.
fn validationCopy(b: *std.Build, original: *std.Build.Step.Run) ?*std.Build.Step {
    // Only runs that execute an artifact take runner flags (audit scripts
    // have no producer). A linked consumer's producer is a separately linked
    // executable; its runner belongs to the test object it links.
    if (original.producer == null) return null;
    const test_object = testObject(original) orelse return null;
    const runner = test_object.test_runner orelse return null;
    if (!std.mem.endsWith(u8, runner.path.getDisplayName(), "antfly-embedded/src/test_runner.zig")) return null;
    // Inventory runs already only list tests.
    for (original.argv.items) |arg| if (arg == .bytes and std.mem.eql(u8, arg.bytes, "--list-tests")) return null;
    const check = std.Build.Step.Run.create(b, b.fmt("validate selection: {s}", .{original.step.name}));
    check.argv = original.argv.clone(b.allocator) catch @panic("OOM");
    check.addArg("--validate-selection");
    check.producer = original.producer;
    check.cwd = original.cwd;
    check.environ_map = original.environ_map;
    check.has_side_effects = true;
    for (original.step.dependencies.items) |dependency| {
        if (dependency.cast(std.Build.Step.Run)) |prerequisite| {
            if (validationCopy(b, prerequisite)) |replacement| {
                check.step.dependOn(replacement);
                continue;
            }
        }
        check.step.dependOn(dependency);
    }
    return &check.step;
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
    // Audit scripts also receive test artifacts as data.
    if (run.producer == null) {
        for (run.argv.items) |arg| {
            if (arg == .bytes and std.mem.eql(u8, arg.bytes, "--executable")) break;
        } else return null;
    }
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

fn collect(alloc: std.mem.Allocator, step: *std.Build.Step, visited: *std.AutoHashMap(*std.Build.Step, void), selections: *Selections) void {
    if ((visited.getOrPut(step) catch @panic("OOM")).found_existing) return;
    if (step.cast(std.Build.Step.Run)) |run| if (testObject(run)) |object| {
        if (parseSelection(alloc, run.argv.items)) |selection| {
            const entry = selections.getOrPut(object) catch @panic("OOM");
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            entry.value_ptr.append(alloc, .{ .step = step, .selection = selection }) catch @panic("OOM");
        }
    };
    for (step.dependencies.items) |dependency| collect(alloc, dependency, visited, selections);
}

fn parseSelection(alloc: std.mem.Allocator, argv: []const std.Build.Step.Run.Arg) ?Selection {
    var lists = [_]std.ArrayList([]const u8){ .empty, .empty, .empty };
    var partitioned = false;
    var require_no_skips = false;
    // The partition launcher and its executable are not positional filters.
    var i: usize = for (argv, 0..) |arg, index| {
        if (arg == .bytes and std.mem.eql(u8, arg.bytes, "--executable")) break index + 2;
    } else 0;
    while (i < argv.len) : (i += 1) {
        if (argv[i] != .bytes) continue;
        const raw = argv[i].bytes;
        const arg = if (std.mem.eql(u8, raw, "--common-skip-filter")) "--skip-test-filter" else raw;
        // Listing and validation check the selection and exit without
        // running a test, so neither proves execution.
        if (std.mem.eql(u8, arg, "--list-tests") or std.mem.eql(u8, arg, "--validate-selection")) return null;
        if (std.mem.eql(u8, arg, "--require-no-skips")) {
            require_no_skips = true;
            continue;
        }
        if (!std.mem.startsWith(u8, arg, "-")) {
            lists[1].append(alloc, arg) catch @panic("OOM");
            continue;
        }
        if (std.mem.eql(u8, arg, "--partition-filter") and i + 1 < argv.len and argv[i + 1] == .bytes) {
            // run_test_partitions.py runs these filters plus their
            // complement within the storage namespace.
            if (!partitioned) lists[0].append(alloc, "storage.") catch @panic("OOM");
            partitioned = true;
            i += 1;
            lists[0].append(alloc, argv[i].bytes) catch @panic("OOM");
            continue;
        }
        for ([_][]const u8{ "--suite-filter", "--test-filter", "--skip-test-filter" }, &lists) |flag, *list| {
            if (!std.mem.startsWith(u8, arg, flag)) continue;
            if (arg.len == flag.len and i + 1 < argv.len and argv[i + 1] == .bytes) {
                i += 1;
                list.append(alloc, argv[i].bytes) catch @panic("OOM");
            } else if (arg.len > flag.len and arg[flag.len] == '=') {
                list.append(alloc, arg[flag.len + 1 ..]) catch @panic("OOM");
            }
            break;
        }
    }
    // All runs of this object already share its compile filters.
    return .{ .suite = lists[0].items, .include = lists[1].items, .skip = lists[2].items, .require_no_skips = require_no_skips };
}

test "a permissive run cannot cover a selection that forbids skips" {
    var runs: std.ArrayListUnmanaged(Run) = .empty;
    defer runs.deinit(std.testing.allocator);
    try runs.append(std.testing.allocator, .{ .step = undefined, .selection = .{ .include = &.{"graph"} } });
    const strict: Selection = .{ .include = &.{"graph atomic"}, .require_no_skips = true };
    try std.testing.expect(!covers(runs, strict));
    try std.testing.expect(covers(runs, .{ .include = &.{"graph atomic"} }));
    runs.items[0].selection.require_no_skips = true;
    try std.testing.expect(covers(runs, strict));
}

test "only compatible name domains and anchors imply coverage" {
    try std.testing.expect(!implies("storage.db.test.", "storage"));
    try std.testing.expect(!implies("^storage.db", "storage"));
    try std.testing.expect(!implies("storage.db", "^storage."));
    try std.testing.expect(implies("^storage.db", "^storage."));
    try std.testing.expect(implies("db restore", "restore"));
}

test "gates may jointly cover alternatives but user filters and exclusions narrow coverage" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const args = [_]std.Build.Step.Run.Arg{
        .{ .bytes = @constCast("--suite-filter") },
        .{ .bytes = @constCast("sql") },
        .{ .bytes = @constCast("--test-filter=lock") },
        .{ .bytes = @constCast("--skip-test-filter") },
        .{ .bytes = @constCast("slow") },
    };
    var runs: std.ArrayList(Run) = .empty;
    try runs.append(arena.allocator(), .{ .step = undefined, .selection = parseSelection(arena.allocator(), &args).? });
    try std.testing.expect(!covers(runs, .{}));
    try std.testing.expect(!covers(runs, .{ .suite = &.{"sql lock"} }));
    try std.testing.expect(!covers(runs, .{ .suite = &.{"sql"}, .skip = &.{"slow"} }));
    try runs.append(arena.allocator(), .{ .step = undefined, .selection = .{ .suite = &.{"graph"} } });
    try std.testing.expect(covers(runs, .{ .suite = &.{ "sql lock", "graph restore" }, .skip = &.{"slow"} }));
    try std.testing.expect(parseSelection(arena.allocator(), &.{.{ .bytes = @constCast("--list-tests") }}) == null);
    try std.testing.expect(parseSelection(arena.allocator(), &.{.{ .bytes = @constCast("--validate-selection") }}) == null);
}

test "partition complement is scoped to storage and preserves common exclusions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const selection = parseSelection(arena.allocator(), &.{
        .{ .bytes = @constCast("python3") },
        .{ .bytes = @constCast("--executable") },
        .{ .bytes = @constCast("test-binary") },
        .{ .bytes = @constCast("--partition-filter") },
        .{ .bytes = @constCast("db restore") },
        .{ .bytes = @constCast("--common-skip-filter") },
        .{ .bytes = @constCast("slow") },
    }).?;
    try std.testing.expectEqual(@as(usize, 0), selection.include.len);
    try std.testing.expectEqual(@as(usize, 2), selection.suite.len);
    try std.testing.expectEqualStrings("storage.", selection.suite[0]);
    try std.testing.expectEqualStrings("db restore", selection.suite[1]);
    try std.testing.expectEqualStrings("slow", selection.skip[0]);
}
