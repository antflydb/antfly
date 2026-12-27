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

const Profile = [32]u8;
const Profiles = std.AutoHashMap(*Compile, ?Profile);
const Hash = std.Build.Cache.HashHelper;

/// Step.Options serializes configuration and source fingerprints together.
/// The values of top-level *_digest byte arrays vary on edits. Retain their
/// declarations and hash the remaining options, including adjacent flags.
/// Zig 0.17 emits each array on separate lines, ending with a bare "};".
fn addOptions(hash: *Hash, options: *std.Build.Step.Options) bool {
    var lines = std.mem.splitScalar(u8, options.contents.items, '\n');
    while (lines.next()) |line| {
        hash.addBytes(line);
        if (std.mem.startsWith(u8, line, "pub const ") and
            std.mem.endsWith(u8, line, "_digest: [32]u8 = [32]u8 {"))
        {
            while (lines.next()) |item| {
                if (std.mem.eql(u8, item, "};")) break;
            } else return false;
        }
    }
    return true;
}

fn settings(hash: *Hash, object: anytype, comptime fields: anytype) void {
    inline for (fields) |field| {
        const value = @field(object, field);
        if (@typeInfo(@TypeOf(value)) == .optional) {
            hash.addOptional(value);
        } else {
            hash.add(value);
        }
    }
}

/// Only settings on this compiler and its reachable modules participate.
/// In particular, filters belong to the test that consumes them.
fn compilerProfile(hash: *Hash, artifact: *Compile) void {
    hash.addBytes(artifact.out_filename);
    hash.addListOfBytes(artifact.filters);
    settings(hash, artifact, .{
        "kind",                    "linkage",                      "version",
        "use_llvm",                "use_lld",                      "use_new_linker",
        "formatted_panics",        "compress_debug_sections",      "bundle_compiler_rt",
        "bundle_ubsan_rt",         "rdynamic",                     "pie",
        "lto",                     "link_eh_frame_hdr",            "link_emit_relocs",
        "link_function_sections",  "link_data_sections",           "link_gc_sections",
        "linker_dynamicbase",      "linker_allow_shlib_undefined", "linker_allow_undefined_version",
        "linker_enable_new_dtags", "link_z_notext",                "link_z_relro",
        "link_z_lazy",             "link_z_defs",                  "link_z_common_page_size",
        "link_z_max_page_size",    "each_lib_rpath",               "stack_size",
        "image_base",              "build_id",                     "pagezero_size",
        "headerpad_size",          "headerpad_max_install_names",  "dead_strip_dylibs",
        "force_load_objc",         "discard_local_symbols",        "dll_export_fns",
        "subsystem",               "mingw_unicode_entry_point",    "import_memory",
        "export_memory",           "import_symbols",               "import_table",
        "export_table",            "growable_table",               "initial_memory",
        "max_memory",              "shared_memory",                "global_base",
        "wasi_exec_model",         "allow_so_scripts",             "sanitize_coverage_trace_pc_guard",
        "incremental",
    });
    hash.addOptionalBytes(artifact.install_name);
    hash.add(std.meta.activeTag(artifact.entry));
    if (artifact.entry == .symbol_name) hash.addBytes(artifact.entry.symbol_name);
    const target = artifact.rootModuleTarget();
    hash.add(target.cpu.arch);
    hash.addBytes(target.cpu.model.name);
    hash.add(target.cpu.features.ints);
    hash.add(target.os.tag);
    hash.add(target.os.versionRange());
    hash.add(target.abi);
    hash.add(target.ofmt);
}

fn moduleProfile(b: *std.Build, hash: *Hash, module: *std.Build.Module) bool {
    settings(hash, module, .{
        "optimize",      "dwarf_format",             "strip",
        "unwind_tables", "single_threaded",          "stack_protector",
        "stack_check",   "sanitize_c",               "sanitize_thread",
        "fuzz",          "code_model",               "valgrind",
        "pic",           "red_zone",                 "omit_frame_pointer",
        "error_tracing", "link_libc",                "link_libcpp",
        "no_builtin",    "patchable_function_entry",
    });
    hash.addListOfBytes(module.c_macros.items);
    hash.addListOfBytes(module.export_symbol_names);
    for (module.link_objects.items) |link| {
        if (link == .system_lib) {
            hash.addBytes(link.system_lib.name);
            settings(hash, link.system_lib, .{ "needed", "weak", "use_pkg_config", "preferred_link_mode", "search_strategy" });
        }
    }
    const source = module.root_source_file orelse return true;
    if (paths.authored(b, source)) |path| {
        hash.addBytes(path);
        return true;
    }
    const producer = paths.producer(b, source) orelse return false;
    hash.add(producer.tag);
    hash.addBytes(producer.name);
    hash.add(source.generated.up);
    hash.addBytes(source.generated.sub_path);
    if (producer.cast(std.Build.Step.Options)) |options| return addOptions(hash, options);
    if (producer.cast(std.Build.Step.WriteFile)) |files| {
        // Only this module's inline file, not unrelated siblings.
        const config = &producer.owner.graph.wip_configuration;
        for (files.embeds.items) |file| {
            if (std.mem.eql(u8, config.stringSlice(file.sub_path), source.generated.sub_path))
                hash.addBytes(config.string_bytes.items[file.contents.index..][0..file.contents.len]);
        }
    }
    return true;
}

fn identity(b: *std.Build, artifact: *Compile, memo: *Profiles) ?Profile {
    // Shared dependencies are common. A null entry marks a cycle or an
    // unidentifiable dependency, in which case leave the target alone.
    const slot = memo.getOrPut(artifact) catch @panic("OOM");
    if (slot.found_existing) return slot.value_ptr.*;
    slot.value_ptr.* = null;

    var hash: Hash = .{};
    compilerProfile(&hash, artifact);
    const graph = artifact.root_module.getGraph();
    for (graph.names, graph.modules) |name, module| {
        hash.addBytes(name);
        if (!moduleProfile(b, &hash, module)) return null;
    }
    for (artifact.step.dependencies.items) |dep| {
        const other = dep.cast(Compile) orelse continue;
        const linked = identity(b, other, memo) orelse return null;
        hash.addBytes(&linked);
    }
    const profile = hash.final();
    // Recursion can reallocate the map, invalidating the original slot.
    memo.getPtr(artifact).?.* = profile;
    return profile;
}

pub fn add(b: *std.Build) void {
    if (!(b.option(bool, "record-compiler-outputs", "Record completed compiler outputs for the bounded launcher") orelse false)) return;
    var memo = Profiles.init(b.allocator);
    var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    for (b.top_level_steps.values()) |root|
        @import("../compile_memory.zig").collectSteps(&root.step, &steps, true);

    // A side-effecting sibling of each consumer runs even on cache hits. Use
    // directory arguments to avoid hashing large archives again. Never force
    // semantic checks or header-only steps to emit a binary.
    // Two distinct nodes with the same profile can be selected independently.
    // Don't let one replace the other just because only one gate ran today.
    var unique = std.AutoHashMap(Profile, ?*Compile).init(b.allocator);
    var it = steps.keyIterator();
    while (it.next()) |entry| {
        const artifact = entry.*.cast(Compile) orelse continue;
        if (artifact.generated_bin == .none) continue;
        const profile = identity(b, artifact, &memo) orelse continue;
        const slot = unique.getOrPut(profile) catch @panic("OOM");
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
