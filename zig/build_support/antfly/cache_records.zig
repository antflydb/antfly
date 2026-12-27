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

//! Record completed compiler steps, including a library whose consumer fails.
//! Only the enclosing launcher can know when all consumers have exited.
const std = @import("std");
const paths = @import("source_paths.zig");
const Compile = std.Build.Step.Compile;

fn identity(b: *std.Build, artifact: *Compile) [32]u8 {
    // Scheduler flags and the choice of top-level gate are not target inputs.
    var hash: std.Build.Cache.HashHelper = .{};
    hash.addBytes(artifact.out_filename);
    hash.add(artifact.kind);
    hash.addOptional(artifact.linkage);
    hash.addOptional(artifact.use_llvm);
    hash.addOptional(artifact.use_lld);
    hash.addListOfBytes(artifact.filters);
    const target = artifact.rootModuleTarget();
    hash.add(target.cpu.arch);
    hash.addBytes(target.cpu.model.name);
    hash.add(target.cpu.features.ints);
    hash.add(target.os.tag);
    hash.add(target.os.versionRange());
    hash.add(target.abi);
    hash.add(target.ofmt);
    const root = artifact.root_module;
    hash.addOptional(root.optimize);
    hash.addOptional(root.strip);
    hash.addOptional(root.pic);
    hash.addOptional(root.single_threaded);
    hash.addOptional(root.link_libc);
    hash.addOptional(root.link_libcpp);
    hash.addOptional(root.sanitize_thread);
    hash.addOptional(root.error_tracing);
    for (root.getGraph().modules) |module| {
        const source = module.root_source_file orelse continue;
        if (paths.authored(b, source)) |path| {
            hash.addBytes(path);
        } else if (paths.producer(b, source)) |producer| {
            // Generated indices depend on graph construction order. Use the
            // producer and configured values, never the transient file index.
            hash.add(producer.tag);
            hash.addBytes(producer.name);
            hash.add(source.generated.up);
            hash.addBytes(source.generated.sub_path);
            if (producer.cast(std.Build.Step.Options)) |options| {
                hash.addBytes(options.contents.items);
            } else if (producer.cast(std.Build.Step.WriteFile)) |files| {
                const config = &producer.owner.graph.wip_configuration;
                for (files.embeds.items) |file| {
                    if (std.mem.eql(u8, config.stringSlice(file.sub_path), source.generated.sub_path))
                        hash.addBytes(config.string_bytes.items[file.contents.index..][0..file.contents.len]);
                }
            }
        }
    }
    for (artifact.step.dependencies.items) |dep| {
        if (dep.cast(Compile)) |other| hash.addBytes(other.out_filename);
    }
    return hash.final();
}

pub fn add(b: *std.Build) void {
    if (!(b.option(bool, "record-compiler-outputs", "Record completed compiler outputs for the bounded launcher") orelse false)) return;
    var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    for (b.top_level_steps.values()) |root|
        @import("../compile_memory.zig").collectSteps(&root.step, &steps, true);

    // A side-effecting sibling of each consumer runs even on cache hits. Use
    // directory arguments to avoid hashing large archives again. Never force
    // semantic checks or header-only steps to emit a binary.
    // Two distinct nodes with the same profile can be selected independently.
    // Don't let one replace the other just because only one gate ran today.
    var unique = std.AutoHashMap([32]u8, ?*Compile).init(b.allocator);
    var it = steps.keyIterator();
    while (it.next()) |entry| {
        const artifact = entry.*.cast(Compile) orelse continue;
        if (artifact.generated_bin == .none) continue;
        const slot = unique.getOrPut(identity(b, artifact)) catch @panic("OOM");
        slot.value_ptr.* = if (slot.found_existing) null else artifact;
    }
    var records = std.AutoHashMap(*std.Build.Step, *std.Build.Step).init(b.allocator);
    var profiles = unique.iterator();
    while (profiles.next()) |profile| {
        const artifact = profile.value_ptr.* orelse continue;
        // The configuration survives across builds. Resolve this invocation's
        // directory at execution time, never bake it into the cached graph.
        const script =
            \\test -n "$ANTFLY_ZIG_BUILD_JOURNAL" || exit 0
            \\printf '%s\0' "$@" > "$ANTFLY_ZIG_BUILD_JOURNAL/$0" || :
        ;
        const record = b.addSystemCommand(&.{ "/bin/sh", "-c", script, b.fmt("{d}", .{records.count()}) });
        record.has_side_effects = true;
        record.setName(b.fmt("record {s}", .{artifact.name}));
        record.addArg(profile.key_ptr);
        record.addDirectoryArg2(artifact.getEmittedBinDirectory(), .{ .make_absolute = true });
        for (artifact.step.dependencies.items) |dep| {
            const other = dep.cast(Compile) orelse continue;
            if (other.generated_bin != .none)
                record.addDirectoryArg2(other.getEmittedBinDirectory(), .{ .make_absolute = true });
        }
        records.put(&artifact.step, &record.step) catch @panic("OOM");
    }
    // Each recorder depends only on its producer and its compile inputs.
    it = steps.keyIterator();
    while (it.next()) |entry| {
        const consumer = entry.*;
        const count = consumer.dependencies.items.len;
        for (0..count) |i| {
            if (records.get(consumer.dependencies.items[i])) |record| consumer.dependOn(record);
        }
    }
}
