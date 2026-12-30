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

//! Shared request and model selection for the local runner and Node generation.
const std = @import("std");
const common = @import("memorilla_service.zig");
const hybrid = @import("memorilla_hybrid_service.zig");
const copy = @import("memorilla_research_service.zig");
const models = @import("../models/memorilla_qualification.zig");
const Manager = @import("model_manager.zig").ModelManager;
const Limits = @import("../runtime/root.zig").tier.memory.Limits;
const RequestLimits = @import("antfly_platform").resource_policy.InferenceRequestLimits;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const selection = @import("../registry/model_selection.zig");
const Backend = @import("../backends/backends.zig").BackendType;

const pooled = @import("../pipelines/memorilla_encoder.zig");
pub const Trace = hybrid.Trace;

pub const Result = union(enum) {
    released: common.OwnedResult,
    copied: copy.OwnedResult,
    hybrid: @import("memorilla_hybrid_service.zig").OwnedResult,

    pub fn deinit(self: *Result) void {
        switch (self.*) {
            inline else => |*result| result.deinit(),
        }
    }
};

pub const Request = struct {
    question: []const u8,
    documents: []const []const u8 = &.{},
    document_embeddings: ?[]const []const f32 = null,
    encoder_execution_identity: ?[]const u8 = null,
    max_new_tokens: usize = 64,
    read_mode: ?enum { none, narrow, wide, auto } = null,

    pub fn validateRows(self: Request, resolved: common.ResolvedModule, limits: RequestLimits) !void {
        if (resolved.reader_kind == .released and self.document_embeddings == null) return error.MissingDocumentEmbeddings;
        if (resolved.reader_kind != .hybrid_research and self.read_mode != null) return error.UnsupportedMemorillaReadMode;
        if (resolved.reader_kind == .released and self.documents.len != 0) return error.UnexpectedDocumentText;
        const count = if (self.document_embeddings) |rows| rows.len else 0;
        try common.validateRequestLimits(limits, @max(count, self.documents.len), self.max_new_tokens);
        if (self.document_embeddings) |rows| {
            if (self.encoder_execution_identity == null) return error.MissingEncoderIdentity;
            if (resolved.reader_kind == .encoder_lora_research) return error.UnexpectedMemorillaEmbeddings;
            if (resolved.reader_kind == .hybrid_research and count != self.documents.len and
                !(self.read_mode == .none and self.documents.len == 0)) return error.InvalidMemorillaSourceCount;
            try common.validateStoredRows(rows, resolved.max_documents);
        }
    }
};

pub const Reader = struct {
    allocator: std.mem.Allocator,
    resolved: common.ResolvedModule,
    paths: common.Paths,
    identity: [64]u8,
    trace: ?*Trace = null,

    pub fn open(a: std.mem.Allocator, io: std.Io, resolved: common.ResolvedModule, backend: Backend) !Reader {
        try resolved.validate();
        if (backend != .cuda and !(backend == .metal and resolved.reader_kind == .hybrid_research)) return error.UnsupportedMemorillaBackend;
        const encoder = try select(a, io, resolved.encoder);
        errdefer a.free(encoder.path);
        const decoder = try select(a, io, resolved.decoder);
        errdefer a.free(decoder.path);
        if (encoder.publication == null or decoder.publication == null) return error.MemorillaManagedProducerRequired;
        return .{ .allocator = a, .resolved = resolved, .paths = .{ .encoder = encoder, .decoder = decoder }, .identity = models.executionIdentityForBackend(if (resolved.reader_kind == .encoder_lora_research) copy.encoder_profile else hybrid.encoder_profile, backend) };
    }

    pub fn close(self: Reader) void {
        self.allocator.free(self.paths.decoder.path);
        self.allocator.free(self.paths.encoder.path);
    }

    /// Ranking and generation share one managed encoder and its admitted
    /// pooled recipe. Return the stored (FP16) channel, before BF16 readout.
    pub fn embed(self: Reader, io: std.Io, manager: *Manager, question: []const u8, documents: []const []const u8, limits: Limits, control: Control) !pooled.Features {
        if (self.resolved.reader_kind != .hybrid_research) return error.UnsupportedMemorillaProfile;
        if (documents.len != 0) try common.validateSources(documents);
        if (question.len > common.max_document_bytes) return error.MemorillaTextLimitExceeded;
        _ = try models.canonicalQuestion(question);
        const selected = self.paths.encoder;
        try selected.verify(self.allocator, io);
        const bound = selected.bind(control);
        var handle = try common.acquireResidentModel(manager, selected.path, bound);
        defer handle.release();
        try handle.get().verifyMemorillaIdentityWithControl(bound);
        var features = if (documents.len == 0)
            try pooled.encodeQuestion(self.allocator, &handle, question, limits, bound)
        else
            try pooled.encode(self.allocator, &handle, documents, question, limits, bound);
        errdefer features.deinit();
        try pooled.requireProducer(features.producer, selected.publication.?, hybrid.encoder_profile);
        if (!std.mem.eql(u8, &self.identity, &features.producer.identity)) return error.IncompatibleMemorillaProducer;
        try selected.verify(self.allocator, io);
        try control.check();
        return features;
    }

    pub fn generate(self: Reader, io: std.Io, manager: *Manager, req: Request, limits: Limits, request_limits: RequestLimits, control: Control) !Result {
        const a = self.allocator;
        try control.check();
        try req.validateRows(self.resolved, request_limits);
        const identity = req.encoder_execution_identity orelse &self.identity;
        switch (self.resolved.reader_kind) {
            .released => {
                const rows = req.document_embeddings.?;
                return .{ .released = try common.generateWithRequestLimits(a, io, manager, self.resolved, self.paths, req.question, rows, identity, req.max_new_tokens, limits, request_limits, control) };
            },
            .encoder_lora_research => {
                return .{ .copied = try copy.generate(a, io, manager, self.resolved, self.paths, req.question, req.documents, identity, req.max_new_tokens, limits, request_limits, control, .{}) };
            },
            .hybrid_research => {
                var options = common.Options{ .trace = self.trace, .stored_documents = req.document_embeddings };
                if (req.read_mode) |mode| switch (mode) {
                    .none => options.span_soft_only = true,
                    .auto => options.span_read_mode = .auto,
                    .narrow => options.span_read_mode = .narrow,
                    .wide => options.span_read_mode = .wide,
                };
                return .{ .hybrid = try hybrid.generate(a, io, manager, self.resolved, self.paths, req.question, req.documents, identity, req.max_new_tokens, limits, request_limits, control, options) };
            },
        }
    }
};

fn select(a: std.mem.Allocator, io: std.Io, path: []const u8) !selection.ResolvedModel {
    const real_path = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    errdefer a.free(real_path);
    return selection.fromDirectory(a, io, real_path);
}

test "Memorilla hybrid validates stored rows and item limits before resolving models" {
    const resolved = common.ResolvedModule{ .encoder = "e", .decoder = "d", .reader_kind = .hybrid_research, .memory_module_path = "span", .released_memory_module_path = "soft" };
    var row: [models.width]f32 = @splat(0);
    row[0] = 1;
    const identity = models.executionIdentityForBackend(hybrid.encoder_profile, .metal);
    var req = Request{ .question = "Who?", .documents = &.{"Jo"}, .read_mode = .auto };
    try req.validateRows(resolved, .{});
    req.document_embeddings = &.{&row};
    try std.testing.expectError(error.MissingEncoderIdentity, req.validateRows(resolved, .{}));
    req.encoder_execution_identity = &identity;
    try req.validateRows(resolved, .{});
    req.documents = &.{ "Jo", "Pat" };
    try std.testing.expectError(error.InvalidMemorillaSourceCount, req.validateRows(resolved, .{}));
    try std.testing.expectError(error.InferenceBatchTooLarge, req.validateRows(resolved, .{ .max_items_per_request = 1 }));
    req.documents = &.{};
    try std.testing.expectError(error.InvalidMemorillaSourceCount, req.validateRows(resolved, .{}));
    req.read_mode = .none;
    try req.validateRows(resolved, .{});
    req.document_embeddings = &.{&.{1}};
    try std.testing.expectError(error.InvalidMemorillaFeatureWidth, req.validateRows(resolved, .{}));
}
