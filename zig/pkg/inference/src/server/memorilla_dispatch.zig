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
};

pub const Reader = struct {
    allocator: std.mem.Allocator,
    profile: common.Profile,
    paths: common.Paths,
    identity: [64]u8,

    pub fn open(a: std.mem.Allocator, io: std.Io, profile: common.Profile, backend: Backend) !Reader {
        try profile.validate();
        if (backend != .cuda and !(backend == .metal and profile.reader_kind == .hybrid_research)) return error.UnsupportedMemorillaBackend;
        const encoder = try select(a, io, profile.encoder);
        errdefer a.free(encoder.path);
        const decoder = try select(a, io, profile.decoder);
        errdefer a.free(decoder.path);
        if (encoder.publication == null or decoder.publication == null) return error.MemorillaManagedProducerRequired;
        return .{ .allocator = a, .profile = profile, .paths = .{ .encoder = encoder, .decoder = decoder }, .identity = models.executionIdentityForBackend(if (profile.reader_kind == .encoder_lora_research) copy.encoder_profile else hybrid.encoder_profile, backend) };
    }

    pub fn close(self: Reader) void {
        self.allocator.free(self.paths.decoder.path);
        self.allocator.free(self.paths.encoder.path);
    }

    pub fn generate(self: Reader, io: std.Io, manager: *Manager, req: Request, limits: Limits, request_limits: RequestLimits, control: Control) !Result {
        const a = self.allocator;
        try control.check();
        if (req.document_embeddings != null and req.encoder_execution_identity == null) return error.MissingEncoderIdentity;
        const identity = req.encoder_execution_identity orelse &self.identity;
        if (self.profile.reader_kind != .hybrid_research and req.read_mode != null) return error.UnsupportedMemorillaReadMode;
        switch (self.profile.reader_kind) {
            .released => {
                if (req.documents.len != 0) return error.UnexpectedDocumentText;
                const rows = req.document_embeddings orelse return error.MissingDocumentEmbeddings;
                return .{ .released = try common.generateWithRequestLimits(a, io, manager, self.profile, self.paths, req.question, rows, identity, req.max_new_tokens, limits, request_limits, control) };
            },
            .encoder_lora_research => {
                if (req.document_embeddings != null) return error.UnexpectedMemorillaEmbeddings;
                return .{ .copied = try copy.generate(a, io, manager, self.profile, self.paths, req.question, req.documents, identity, req.max_new_tokens, limits, request_limits, control, .{}) };
            },
            .hybrid_research => {
                var options = common.Options{ .stored_documents = req.document_embeddings };
                if (req.read_mode) |mode| switch (mode) {
                    .none => options.span_soft_only = true,
                    .auto => options.span_read_mode = .auto,
                    .narrow => options.span_read_mode = .narrow,
                    .wide => options.span_read_mode = .wide,
                };
                if (req.document_embeddings) |rows| {
                    if (rows.len != req.documents.len and !(options.span_soft_only and req.documents.len == 0)) return error.InvalidMemorillaSourceCount;
                    try common.validateStoredRows(rows, self.profile.max_documents);
                }
                return .{ .hybrid = try hybrid.generate(a, io, manager, self.profile, self.paths, req.question, req.documents, identity, req.max_new_tokens, limits, request_limits, control, options) };
            },
        }
    }
};

fn select(a: std.mem.Allocator, io: std.Io, path: []const u8) !selection.ResolvedModel {
    const real_path = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    errdefer a.free(real_path);
    return selection.fromDirectory(a, io, real_path);
}
