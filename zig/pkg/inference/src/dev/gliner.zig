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

//! `gliner extract --model <dir> <text> <label>...`: GLiNER span extraction
//! through the architecture session.
//!
//! `gliner extract --model <dir> --request <file.json> [--unqualified] [--no-plan]`: one
//! extraction v2 request on a GLiNER2.5 boundary model, through the
//! boundary executor with the options the server builds (artifact identity,
//! the session's plan cache, the resident Metal policy once the resident
//! state is prepared). Prints the response JSON of the first pass, without
//! the server's `model_attribution`, and the time of every pass.
//! `--unqualified` runs the executor without the qualification gate, as the
//! server's tests do for unpublished checkpoints. `--no-plan` calls the
//! boundary entries directly instead of through a plan (a measurement arm).

const std = @import("std");
const direct = @import("direct.zig");
const gliner = @import("../pipelines/gliner.zig");
const session_factory = @import("../architectures/session_factory.zig");
const boundary_executor = @import("../extractors/gliner_boundary_executor.zig");
const extraction_v2 = @import("../extractors/extraction_v2.zig");
const regex = @import("../pipelines/extraction_regex.zig");
const c_file = @import("../util/c_file.zig");

pub fn extract(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var request_path: ?[]const u8 = null;
    var unqualified = false;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        if (std.mem.eql(u8, args.rest[i], "--request")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            request_path = args.rest[i];
        } else if (std.mem.eql(u8, args.rest[i], "--unqualified")) {
            unqualified = true;
        } else if (std.mem.eql(u8, args.rest[i], "--no-plan")) {
            // The measurement arm without the plan: the same boundary entries
            // called directly on the backend.
            @import("../plan/root.zig").host_override = false;
        } else try rest.append(allocator, args.rest[i]);
    }
    var common = try direct.Common.parse(rest.items);
    if (request_path) |path| return extractRequest(allocator, io, args.model, common, path, unqualified);
    const positional = common.positionals();
    if (positional.len < 2) {
        std.debug.print("gliner extract needs <text> <label>...\n", .{});
        return error.InvalidArguments;
    }
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    var pipeline = gliner.GlinerPipeline{
        .allocator = allocator,
        .session = model.session,
        .tok = model.tokenizer(),
        .config = gliner.configFromManifest(&model.manifest, model.session),
    };
    const texts = [_][]const u8{positional[0]};
    std.debug.print("gliner: backend={s} load_ms={d:.1}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms });
    for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        const entities = try pipeline.recognizeBatch(&texts, positional[1..]);
        const ms = direct.elapsedMs(io, started);
        defer {
            for (entities) |row| {
                for (row) |entity| allocator.free(entity.text);
                allocator.free(row);
            }
            allocator.free(entities);
        }
        std.debug.print("gliner: pass={d} extract_ms={d:.2} entities={d}\n", .{ pass, ms, entities[0].len });
        if (pass == 0) for (entities[0]) |entity|
            std.debug.print("  {s}\t{s}\t[{d},{d})\t{d:.4}\n", .{ entity.label, entity.text, entity.start, entity.end, entity.score });
    }
}

/// The server reads a request without `schema_version` for a boundary model as
/// version 2 (`nativeUpgradeRequestJsonIfNeeded`); so does this command.
fn versioned(allocator: std.mem.Allocator, bytes: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidExtractionRequest;
    if (parsed.value.object.get("schema_version") != null) return allocator.dupe(u8, bytes);
    try parsed.value.object.put(parsed.arena.allocator(), "schema_version", .{ .integer = 2 });
    return std.json.Stringify.valueAlloc(allocator, parsed.value, .{});
}

fn extractRequest(allocator: std.mem.Allocator, io: std.Io, dir: []const u8, common: direct.Common, path: []const u8, unqualified: bool) !void {
    if (common.positional_count != 0) {
        std.debug.print("gliner extract --request takes no positional arguments\n", .{});
        return error.InvalidArguments;
    }
    const file_bytes = try c_file.readFileMax(allocator, path, 64 * 1024 * 1024);
    defer allocator.free(file_bytes);
    const bytes = try versioned(allocator, file_bytes);
    defer allocator.free(bytes);
    const model = try direct.Model.open(allocator, io, dir, common.backend);
    defer model.deinit();
    const config = session_factory.getGlinerBoundaryConfig(model.session) catch {
        std.debug.print("gliner extract --request needs a GLiNER2.5 boundary model\n", .{});
        return error.InvalidModelForExtraction;
    };
    const backend = model.session.backend();
    // The model manager prepares the resident Metal state before it publishes
    // a boundary model; requests then run under the resident policy.
    if (backend == .metal) try session_factory.prepareGlinerBoundaryResident(model.session, .{ .native_call_policy = .in_process, .io = io });

    var validators = regex.Context.init(allocator, .{});
    defer validators.deinit();
    var failure = extraction_v2.FailureContext{};
    var request = extraction_v2.parseJson(allocator, bytes, .{ .failure = &failure, .compiler = validators.compilerOptions(.{}) }) catch |err| {
        std.debug.print("gliner: request rejected: {s} (stage {s})\n", .{ @errorName(err), failure.stage });
        return err;
    };
    defer request.deinit();
    var options = boundary_executor.Options{
        .failure = &failure,
        .pipeline = .{ .regex_context = &validators, .validate_value_fn = regex.Context.validateValue },
        .max_response_bytes = 64 * 1024 * 1024,
    };
    options.identity = try session_factory.getGlinerBoundaryIdentity(model.session);
    options.plan_cache = try session_factory.getGlinerBoundaryPlanCache(model.session);
    if (backend == .metal and session_factory.isGlinerBoundaryResidentReady(model.session))
        options.metal_execution_policy = .optimized_v2;
    // The server's managed backend arms process isolation; this process runs
    // the calls in process, as the other dev commands do.
    var cb = try session_factory.getComputeBackend(model.session, allocator);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    options.control = cb.execution_control;
    std.debug.print("gliner: backend={s} load_ms={d:.1} items={d} policy={s}\n", .{ @tagName(backend), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms, request.items.len, @tagName(options.metal_execution_policy) });
    var stdout_buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &stdout_buffer);
    for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        const json = (if (unqualified)
            boundary_executor.execute(&cb, allocator, &config, model.tokenizer(), &request, options)
        else
            boundary_executor.executeQualified(&cb, allocator, &config, model.tokenizer(), &request, options)) catch |err| {
            std.debug.print("gliner: pass={d} failed: {s} (stage {s})\n", .{ pass, @errorName(err), failure.stage });
            return err;
        };
        defer allocator.free(json);
        std.debug.print("gliner: pass={d} extract_ms={d:.2}\n", .{ pass, direct.elapsedMs(io, started) });
        if (pass == 0) {
            try stdout.interface.writeAll(json);
            try stdout.interface.writeAll("\n");
            try stdout.interface.flush();
        }
    }
}
