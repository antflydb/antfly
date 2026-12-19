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

/// Inventory the selected run nodes, including linked consumers and DB-core's
/// two runtime partitions. Merely listing a compiled artifact is insufficient:
/// compile filters, suite filters and runtime exclusions all affect ownership.
pub fn add(b: *std.Build, aggregate: *std.Build.Step, baseline: ?*std.Build.Step, other_roots: []const *std.Build.Step) void {
    const audit = b.addSystemCommand(&.{"python3"});
    audit.addFileArg2(b.path("tools/audit_unit_test_ownership.py"), .{ .make_absolute = true });
    const ownership_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "unit-test-ownership-rule-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/build/unit_test_ownership.zig"),
            .target = b.graph.host,
        }),
    });
    audit.step.dependOn(&b.addRunArtifact(ownership_tests).step);
    if (b.option(bool, "unit-test-inventory-allow-overlap", "Report overlapping unit ownership without failing (migration diagnostics)") orelse false)
        audit.addArg("--allow-overlap");
    var visited = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    var count: usize = 0;
    collect(b, aggregate, audit, &visited, &count, "--inventory");
    for (other_roots) |root| collect(b, root, audit, &visited, &count, "--inventory");
    if (baseline) |before| {
        visited.clearRetainingCapacity();
        count = 0;
        collect(b, before, audit, &visited, &count, "--baseline-inventory");
        for (other_roots) |root| collect(b, root, audit, &visited, &count, "--baseline-inventory");
    }
    audit.addArg("--report");
    const report = audit.addOutputFileArg2("unit-test-inventory.json", .{ .make_absolute = true });
    const step = b.step("unit-test-inventory", "Audit unique ownership across all four CI unit gates");
    step.dependOn(&b.addInstallFile(report, "unit-test-inventory.json").step);
}

pub fn testObject(artifact: *std.Build.Step.Compile) ?*std.Build.Step.Compile {
    if (artifact.kind == .@"test" or artifact.kind == .test_obj) return artifact;
    if (artifact.kind != .exe or artifact.root_module.root_source_file != null) return null;
    for (artifact.root_module.link_objects.items) |link| {
        if (link == .other_step and (link.other_step.kind == .@"test" or link.other_step.kind == .test_obj)) return link.other_step;
    }
    return null;
}

pub fn collect(b: *std.Build, step: *std.Build.Step, audit: *std.Build.Step.Run, visited: *std.AutoHashMap(*std.Build.Step, void), count: *usize, inventory_arg: []const u8) void {
    if ((visited.getOrPut(step) catch @panic("OOM")).found_existing) return;
    if (step.cast(std.Build.Step.Run)) |run| blk: {
        for (run.argv.items) |arg| {
            if (arg == .bytes and std.mem.eql(u8, arg.bytes, "--list-tests")) break :blk;
        }
        for (run.argv.items) |arg| {
            if (arg != .artifact) continue;
            const object = testObject(arg.artifact.artifact) orelse continue;
            const source = object.root_module.root_source_file orelse continue;
            const path = switch (source) {
                .src_path => |p| p.sub_path,
                else => continue,
            };
            const list = std.Build.Step.Run.create(b, b.fmt("inventory {s}", .{path}));
            const runner_path = if (object.test_runner) |runner| switch (runner.path) {
                .src_path => |p| p.sub_path,
                else => @panic("unknown unit test runner path"),
            } else "";
            const inference_runner = std.mem.endsWith(u8, runner_path, "test_runner_filter.zig");
            const protocol_runner = object.test_runner == null or object.test_runner.?.mode != .simple;
            if (protocol_runner or inference_runner) {
                list.addArg("python3");
                list.addFileArg2(b.path("tools/audit_unit_test_ownership.py"), .{ .make_absolute = true });
                list.addArg(if (protocol_runner) "--protocol-executable" else "--inference-executable");
                list.addArtifactArg2(arg.artifact.artifact, .{ .make_absolute = true });
                if (inference_runner) {
                    list.addArg("--");
                    for (run.argv.items[1..]) |value| {
                        if (value == .passthru) continue;
                        if (value != .bytes) @panic("unexpected inference test argument");
                        list.addArg(value.bytes);
                    }
                }
            } else {
                // The qualification wrapper reexports the same main and inventory flags.
                if (!std.mem.endsWith(u8, runner_path, "antfly-embedded/src/test_runner.zig") and
                    !std.mem.endsWith(u8, runner_path, "antfly-embedded/src/statement_test_runner.zig"))
                    @panic("unit inventory needs an adapter for this test runner");
                // Preserve actual filters on simple runners and linked executables.
                for (run.argv.items) |value| switch (value) {
                    .bytes => |bytes| list.addArg(bytes),
                    .artifact => |a| list.addPrefixedArtifactArg(a.prefix, a.artifact),
                    .lazy_path => |p| list.addPrefixedFileArg(p.prefix, p.lazy_path),
                    .passthru => {},
                    else => @panic("unexpected unit test inventory argument"),
                };
                if (run.producer == null) {
                    const has_separator = for (run.argv.items) |value| {
                        if (value == .bytes and std.mem.eql(u8, value.bytes, "--")) break true;
                    } else false;
                    if (!has_separator) list.addArg("--");
                }
                list.addArgs(&.{ "--list-tests", "--allow-empty-test-filter" });
            }
            list.environ_map = run.environ_map;
            list.cwd = run.cwd;
            const selection = @import("unit_test_ownership.zig").selection(run, object);
            audit.addArgs(&.{ inventory_arg, b.fmt("{s} [{s}] #{d}", .{ path, selection, count.* }) });
            audit.addFileArg2(list.captureStdErr(.{}), .{ .make_absolute = true });
            count.* += 1;
            break;
        }
    }
    for (step.dependencies.items) |dependency| collect(b, dependency, audit, visited, count, inventory_arg);
}
