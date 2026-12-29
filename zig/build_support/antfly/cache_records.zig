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
    // Zig stores path options separately from the serialized declarations.
    // Keep their tracking mode and name, using the same stable paths as modules.
    const owner = options.step.owner;
    const config = &owner.graph.wip_configuration;
    inline for (.{ "files", "directories", "untracked_paths" }) |kind| {
        const paths_for_kind = @field(options, kind).items;
        hash.add(paths_for_kind.len);
        for (paths_for_kind) |entry| {
            hash.addBytes(config.stringSlice(entry.name));
            addPath(owner, hash, entry.path) catch return false;
        }
    }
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

// Generated paths only resolve at execution time. Identify their producer
// and relative path without including the output digest of a source revision.
fn addPath(b: *std.Build, hash: *Hash, source: std.Build.LazyPath) error{UnknownPath}!void {
    _ = try addPathAndResolve(b, hash, source);
}

// Return the original input so a copied module can be profiled using its
// actual generator and filename, even after multiple renames.
fn addPathAndResolve(b: *std.Build, hash: *Hash, source: std.Build.LazyPath) error{UnknownPath}!std.Build.LazyPath {
    var path = source;
    // Bound the walk by the graph size so a copy cycle is left to Zig to diagnose.
    next_path: for (0..b.graph.generated_files.items.len + 1) |_| {
        hash.add(std.meta.activeTag(path));
        // Zig 0.17 represents SDK, toolchain and cache-relative inputs
        // symbolically. Preserve both the base and the path inside it.
        if (path == .relative) {
            hash.add(path.relative.base);
            hash.addBytes(path.relative.sub_path);
            return path;
        }
        if (paths.authored(b, path)) |authored| {
            hash.addBytes(authored);
            return path;
        }
        const producer = paths.producer(b, path) orelse return error.UnknownPath;
        hash.add(producer.tag);
        hash.addBytes(producer.name);
        hash.add(path.generated.up);
        hash.addBytes(path.generated.sub_path);
        // Different inputs can be copied to the same destination. Follow only
        // the selected file, keeping edits at one source path in one profile.
        const files = producer.cast(std.Build.Step.WriteFile) orelse return path;
        const config = &producer.owner.graph.wip_configuration;
        for (files.copies.items) |copy| {
            if (!std.mem.eql(u8, config.stringSlice(copy.sub_path), path.generated.sub_path)) continue;
            hash.addBytes("copy");
            path = copy.src_file;
            continue :next_path;
        }
        return path;
    }
    return error.UnknownPath;
}

fn nativeInputs(b: *std.Build, hash: *Hash, module: *std.Build.Module) error{UnknownPath}!void {
    // Preserve search and link order, including the kind of each path.
    hash.add(module.include_dirs.items.len);
    for (module.include_dirs.items) |dir| {
        hash.add(std.meta.activeTag(dir));
        switch (dir) {
            .other_step => |compile| hash.addBytes(compile.out_filename),
            .config_header_step => |header| hash.addBytes(header.step.name),
            inline else => |path| try addPath(b, hash, path),
        }
    }
    hash.add(module.lib_paths.items.len);
    for (module.lib_paths.items) |path| try addPath(b, hash, path);
    hash.add(module.rpaths.items.len);
    for (module.rpaths.items) |rpath| {
        hash.add(std.meta.activeTag(rpath));
        switch (rpath) {
            .lazy_path => |path| try addPath(b, hash, path),
            .special => |bytes| hash.addBytes(bytes),
        }
    }
    hash.add(module.frameworks.count());
    for (module.frameworks.keys(), module.frameworks.values()) |name, options| {
        hash.addBytes(name);
        settings(hash, options, .{ "needed", "weak" });
    }
    hash.add(module.link_objects.items.len);
    for (module.link_objects.items) |link| {
        hash.add(std.meta.activeTag(link));
        switch (link) {
            .system_lib => |lib| {
                hash.addBytes(lib.name);
                settings(hash, lib, .{ "needed", "weak", "use_pkg_config", "preferred_link_mode", "search_strategy" });
            },
            .other_step => |compile| hash.addBytes(compile.out_filename),
            .static_path, .assembly_file => |path| try addPath(b, hash, path),
            .c_source_file => |src| {
                try addPath(b, hash, src.file);
                hash.addOptional(src.language);
                hash.addListOfBytes(src.flags);
            },
            .c_source_files => |src| {
                try addPath(b, hash, src.root);
                hash.addListOfBytes(src.files);
                hash.addOptional(src.language);
                hash.addListOfBytes(src.flags);
            },
            .win32_resource_file => |src| {
                try addPath(b, hash, src.file);
                hash.addListOfBytes(src.flags);
                hash.add(src.include_paths.len);
                for (src.include_paths) |path| try addPath(b, hash, path);
            },
        }
    }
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
    nativeInputs(b, hash, module) catch return false;
    const root = module.root_source_file orelse return true;
    const source = addPathAndResolve(b, hash, root) catch return false;
    const producer = paths.producer(b, source) orelse return true;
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
    automatic(b, null);
}

pub fn automatic(b: *std.Build, helper: ?[]const u8) void {
    const explicit = b.option(bool, "record-compiler-outputs", "Record completed compiler outputs for the bounded launcher");
    if (explicit == false) return;
    const direct = explicit == null;
    if (direct) {
        if (helper == null or !b.isRoot()) return;
        const host = b.graph.host.result.os.tag;
        if (host != .linux and host != .macos) return;
        const v = @import("builtin").zig_version;
        if (v.major != 0 or v.minor != 17 or v.patch != 0 or v.pre != null) return;
    }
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
    // One barrier for every selected compiler, including multi-target builds.
    // Maker has no process-exit step. Consume the preceding invocation's
    // completed compilations before this invocation can start compiling.
    if (direct and unique.count() != 0) {
        const prepare = b.addSystemCommand(&.{
            "/bin/sh",      "-c",
            \\case "${ANTFLY_ZIG_CACHE_GC-1}" in 1|dry-run) ;; *) exit 0 ;; esac
            \\test -f "$1" && command -v python3 >/dev/null || exit 0
            \\python3 "$1" "$2" "$3" "$PPID" "$4" || echo "Skipping Zig cache cleanup: helper failed" >&2
            ,
            "antfly-cache",
        });
        prepare.addFileArg2(b.path(helper.?), .{ .make_absolute = true });
        prepare.addDirectoryArg2(.cache_root, .{ .make_absolute = true });
        prepare.addFileArg2(.zig_exe, .{ .make_absolute = true });
        prepare.addDirectoryArg2(.{ .relative = .{ .base = .global_cache } }, .{ .make_absolute = true });
        prepare.has_side_effects = true;
        prepare.setName("maintain local Zig cache");
        it = steps.keyIterator();
        while (it.next()) |entry| {
            if (entry.*.cast(Compile) != null) entry.*.dependOn(&prepare.step);
        }
    }
    var records = std.AutoHashMap(*std.Build.Step, *std.Build.Step).init(b.allocator);
    var profiles = unique.iterator();
    while (profiles.next()) |profile| {
        const artifact = profile.value_ptr.* orelse continue;
        // The configuration survives across builds. Resolve this invocation's
        // directory at execution time, never bake it into the cached graph.
        // A trailing empty field distinguishes a complete record from a
        // short write that stops at a path boundary.
        const script = if (direct)
            \\test "${ANTFLY_ZIG_CACHE_GC-1}" = 1 || exit 0
            \\dir="$1/antfly-direct-v9-$PPID"
            \\test -d "$dir" && test ! -L "$dir" || exit 0
            \\shift
            \\set -C
            \\printf '%s\0' "$@" "" > "$dir/$0.tmp" && mv "$dir/$0.tmp" "$dir/$0" || :
        else
            \\test -n "$ANTFLY_ZIG_BUILD_JOURNAL" || exit 0
            \\printf '%s\0' "$@" "" > "$ANTFLY_ZIG_BUILD_JOURNAL/$0" || :
        ;
        const record = b.addSystemCommand(&.{ "/bin/sh", "-c", script, b.fmt("{d}", .{records.count()}) });
        record.has_side_effects = true;
        record.setName(b.fmt("record {s}", .{artifact.name}));
        if (direct) record.addDirectoryArg2(.cache_root, .{ .make_absolute = true });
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
