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
const request = @import("boundary_request_device.zig");
const engine = @import("boundary_engine.zig");
const model = @import("../../models/gliner_boundary.zig");
const schema = @import("../../pipelines/extraction_schema.zig");
const processor = @import("../../pipelines/gliner_boundary_processor.zig");
const pipeline = @import("../../pipelines/gliner_boundary_pipeline.zig");
const math = @import("boundary_device_math.zig");
const ops = @import("../../ops/ops.zig");
const native = @import("../../ops/native_compute.zig");

fn testConfig() model.Config {
    var config = engine.TestBatch.config();
    config.head.candidate_pool = .shared;
    config.head.candidate_attention_layers = 0;
    config.head.query_attention_layers = 0;
    return config;
}

test "gliner boundary optimized required outputs preserve only requested record work" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const cases = [_]struct { json: []const u8, records: bool }{
        .{ .json = "{\"entities\":[\"person\"]}", .records = false },
        .{ .json = "{\"structures\":{\"item\":{\"fields\":{\"name\":\"str\"}}}}", .records = false },
        .{ .json = "{\"structures\":{\"item\":{\"mode\":\"natural\",\"fields\":{\"name\":\"str\"}}}}", .records = true },
        .{ .json = "{\"structures\":{\"item\":{\"mode\":\"latent\",\"fields\":{\"name\":\"str\"}}}}", .records = true },
        .{ .json = "{\"structures\":{\"item\":{\"mode\":\"anchorless\",\"fields\":{\"name\":\"str\"}}}}", .records = true },
    };
    var entities = try schema.compile(a, cases[0].json, .{});
    defer entities.deinit();
    for (cases) |case| {
        var compiled = try schema.compile(a, case.json, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.records, request.requiredHeadOutputs(&.{&compiled}).record_candidates);
        // A record task anywhere in a mixed batch keeps the shared branch.
        try std.testing.expectEqual(case.records, request.requiredHeadOutputs(&.{ &entities, &compiled }).record_candidates);
    }
}

test "gliner boundary device request preflight validates schemas and combined admission" {
    try built_architectures.skipUnless(.gliner);
    var compiled = try schema.compile(std.testing.allocator, "{\"entities\":[\"person\"]}", .{});
    defer compiled.deinit();
    var fixture = engine.TestBatch{};
    var prepared = fixture.prepared();
    defer prepared.deinit();
    for (&fixture.samples) |*sample| sample.schema_fingerprint = compiled.fingerprint;
    const config = testConfig();
    const schemas = [_]*const schema.CompiledSchema{ &compiled, &compiled };
    const plan = try request.plan(&config, &prepared, &schemas, .{});
    try std.testing.expect(plan.head != null);
    try std.testing.expectEqual(plan.encoder_budget_bytes + plan.head_budget_bytes, plan.combined_device_upper_bound_bytes);
    try std.testing.expect(plan.minimum_result_download_bytes > 0);
    try std.testing.expectError(error.ResourceLimitExceeded, request.plan(&config, &prepared, &schemas, .{ .limits = .{ .max_combined_device_bytes = plan.combined_device_upper_bound_bytes - 1 } }));
    try std.testing.expectError(error.ResourceLimitExceeded, request.plan(&config, &prepared, &schemas, .{ .limits = .{ .scorer = .{ .max_result_download_bytes = plan.minimum_result_download_bytes - 1 } } }));
    try std.testing.expectError(error.ResourceLimitExceeded, request.plan(&config, &prepared, &schemas, .{ .limits = .{ .head = .{ .max_proposal_download_bytes = 1 } } }));
    try std.testing.expectError(error.InvalidBoundaryPipelineOptions, request.plan(&config, &prepared, &schemas, .{ .pipeline = .{ .threshold = std.math.nan(f32) } }));
    const per_sample = [_]pipeline.Options{.{}};
    try std.testing.expectError(error.InvalidBoundaryPipelineOptions, request.plan(&config, &prepared, &schemas, .{ .per_sample = &per_sample }));
    fixture.samples[0].schema_fingerprint[0] ^= 1;
    try std.testing.expectError(error.InvalidBoundaryPipelineRouting, request.plan(&config, &prepared, &schemas, .{}));
}

const MissingDevice = struct {
    fn kind(_: *anyopaque) ops.BackendKind {
        return .metal;
    }
    fn execute(_: *anyopaque, _: *const ops.gliner_boundary_device.Request) anyerror!ops.CT {
        return error.UnsupportedGlinerBoundaryDevice;
    }
    fn download(_: *anyopaque, _: ops.CT, _: []f32) anyerror!void {
        return error.UnsupportedGlinerBoundaryDevice;
    }
    fn active(_: *anyopaque) bool {
        return true;
    }
    fn allocationFailure(a: std.mem.Allocator, cb: *const ops.ComputeBackend, config: *const model.Config, prepared: *const processor.PreparedBatch, schemas: []const *const schema.CompiledSchema) !void {
        for ([_]bool{ false, true }) |windows| {
            if (windows) {
                var result = request.runWindows(cb, a, config, prepared, schemas, .{}) catch |err| switch (err) {
                    error.UnsupportedGlinerBoundaryDevice => continue,
                    else => return err,
                };
                defer result.deinit();
            } else {
                var result = request.run(cb, a, config, prepared, schemas, .{}) catch |err| switch (err) {
                    error.UnsupportedGlinerBoundaryDevice => continue,
                    else => return err,
                };
                defer result.deinit();
            }
            return error.ExpectedUnsupportedDevice;
        }
    }
};

test "gliner boundary device request without device primitives unwinds failed encoding" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var compiled = try schema.compile(a, "{\"entities\":[\"person\"]}", .{});
    defer compiled.deinit();
    var fixture = engine.TestBatch{};
    var prepared = fixture.prepared();
    defer prepared.deinit();
    for (&fixture.samples) |*sample| sample.schema_fingerprint = compiled.fingerprint;
    const config = testConfig();
    const schemas = [_]*const schema.CompiledSchema{ &compiled, &compiled };
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer store.deinitOwned();
    var backend = native.NativeCompute.init(a, &store, null);
    defer backend.deinit();
    var cb = backend.computeBackend();
    var vtable = cb.vtable.*;
    vtable.backendKind = MissingDevice.kind;
    ops.ComputeBackend.installUnavailableBoundaryEntries(&vtable);
    cb.vtable = &vtable;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, MissingDevice.allocationFailure, .{ &cb, &config, &prepared, &schemas });
    const Cancel = struct {
        fn check(_: ?*anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, request.run(&cb, a, &config, &prepared, &schemas, .{ .pipeline = .{ .control = .{ .check_fn = Cancel.check } } }));
    // Net resident size would fit. Its private-buffer upload staging does not.
    const context = try math.Context.create(a, &cb, .{ .max_device_bytes = 31 }, null);
    defer context.destroy();
    try std.testing.expectError(error.ResourceLimitExceeded, context.execute(.{ .upload_f32 = .{ .values = &.{ 1, 2, 3, 4 }, .shape = &.{4} } }, 4));
    try std.testing.expectEqual(@as(usize, 0), context.current_bytes);
    try std.testing.expectEqual(@as(usize, 0), context.stats.device_dispatches);
}

const built_architectures = @import("../../architectures/built.zig");
