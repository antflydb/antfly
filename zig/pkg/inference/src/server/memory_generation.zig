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

//! Named local memory readers for ordinary scalar generation. Only operator
//! configuration supplies model paths. Requests select an exact alias.
const std = @import("std");
const platform = @import("antfly_platform");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const backends = @import("../backends/backends.zig");
const generation = @import("../pipelines/generation.zig");
const memory = @import("../runtime/root.zig").tier.memory;
const common = @import("memorilla_service.zig");
const memorilla = @import("memorilla_dispatch.zig");
const gemma = @import("gemmarilla_service.zig");
const manager_mod = @import("model_manager.zig");
const A = std.mem.Allocator;
const RequestLimits = platform.resource_policy.InferenceRequestLimits;

pub const Profile = struct {
    name: []const u8,
    kind: enum { gemmarilla, memorilla, memorilla_copy, memorilla_hybrid },
    backend: enum { cuda, metal, native } = .cuda,
    encoder: []const u8,
    decoder: []const u8,
    reader: []const u8,
    released_reader: ?[]const u8 = null,
    prompts: ?[]const u8 = null,
    task: ?[]const u8 = null,
    head: ?[]const u8 = null,
    projection_adapter: ?[]const u8 = null,
    reader_checkpoint: ?[]const u8 = null,

    pub fn placement(self: Profile) backends.BackendType {
        return switch (self.backend) {
            .cuda => .cuda,
            .metal => .metal,
            .native => .native,
        };
    }

    fn qwen(self: Profile) common.Profile {
        return .{ .name = self.name, .encoder = self.encoder, .decoder = self.decoder, .memory_module_path = self.reader, .released_memory_module_path = self.released_reader, .reader_kind = switch (self.kind) {
            .memorilla => .released,
            .memorilla_copy => .encoder_lora_research,
            .memorilla_hybrid => .hybrid_research,
            .gemmarilla => unreachable,
        } };
    }

    fn validate(self: Profile) !void {
        if (self.name.len == 0 or self.name.len > 120) return error.InvalidMemorillaConfig;
        for (self.name) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return error.InvalidMemorillaConfig;
        for ([_]?[]const u8{ self.encoder, self.decoder, self.reader, self.released_reader, self.prompts, self.task, self.head, self.projection_adapter, self.reader_checkpoint }) |item| {
            const value = item orelse continue;
            if (value.len == 0 or value.len > 4096 or std.mem.indexOfScalar(u8, value, 0) != null) return error.InvalidMemorillaConfig;
        }
        if (self.kind == .gemmarilla) {
            if ((self.reader_checkpoint != null and self.projection_adapter != null) or self.backend == .metal or self.released_reader != null or self.prompts == null or self.task == null)
                return error.InvalidMemorillaConfig;
        } else {
            if (self.backend == .native or (self.backend == .metal and self.kind != .memorilla_hybrid) or
                self.prompts != null or self.task != null or self.head != null or self.projection_adapter != null or self.reader_checkpoint != null) return error.InvalidMemorillaConfig;
            try self.qwen().validate();
        }
    }
};

pub const Registry = struct {
    const Parsed = std.json.Parsed([]const Profile);
    parsed: ?Parsed = null,
    entries: []Entry = &.{},

    pub fn init(a: A, supplied: []const Profile, json: ?[]const u8) !Registry {
        var registry: Registry = .{};
        errdefer registry.deinit(a);
        if (supplied.len == 0) {
            const source = json orelse return registry;
            registry.parsed = try std.json.parseFromSlice([]const Profile, a, source, .{ .allocate = .alloc_always });
        }
        const profiles = if (registry.parsed) |p| p.value else supplied;
        for (profiles, 0..) |profile, i| {
            try profile.validate();
            for (profiles[0..i]) |other| if (std.mem.eql(u8, profile.name, other.name)) return error.InvalidMemorillaConfig;
        }
        registry.entries = try a.alloc(Entry, profiles.len);
        for (profiles, registry.entries) |profile, *entry| entry.* = .{ .profile = profile };
        return registry;
    }

    pub fn deinit(self: *Registry, a: A) void {
        for (self.entries) |*entry| entry.unload();
        a.free(self.entries);
        if (self.parsed) |p| p.deinit();
        self.* = .{};
    }

    pub fn lookup(self: Registry, model: []const u8) ?*Entry {
        const prefix = "memory:";
        if (!std.mem.startsWith(u8, model, prefix)) return null;
        for (self.entries) |*entry| if (std.mem.eql(u8, model[prefix.len..], entry.profile.name)) return entry;
        return null;
    }
};

// A single user turn carries the question and one text part per source.
// Stored Qwen vectors can instead use the local runner's JSON request.
fn request(a: A, messages: []const generation.Message, max_tokens: usize) !memorilla.Request {
    if (messages.len != 1) return error.InvalidMemoryReaderInput;
    const msg = messages[0];
    if (!std.mem.eql(u8, msg.role, "user") or msg.tool_calls != null or msg.tool_call_id != null or msg.reasoning_content != null or
        msg.image_bytes != null or msg.audio_bytes != null or msg.decoded_audio != null or msg.video_bytes != null or msg.content_is_null or
        msg.content.len > 4 * 1024 * 1024) return error.InvalidMemoryReaderInput;
    if (msg.content_parts) |parts| {
        if (parts.len < 2 or parts.len > 4097) return error.InvalidMemoryReaderInput;
        const texts = try a.alloc([]const u8, parts.len);
        var bytes: usize = 0;
        for (parts, texts) |part, *text| {
            if (part != .text or std.mem.trim(u8, part.text, " \t\r\n").len == 0 or part.text.len > 4 * 1024 * 1024 - bytes) return error.InvalidMemoryReaderInput;
            text.* = part.text;
            bytes += part.text.len;
        }
        return .{ .question = texts[0], .documents = texts[1..], .max_new_tokens = max_tokens };
    }
    var parsed = std.json.parseFromSliceLeaky(memorilla.Request, a, msg.content, .{}) catch |err|
        return if (err == error.OutOfMemory) err else error.InvalidMemoryReaderInput;
    parsed.max_new_tokens = @min(parsed.max_new_tokens, max_tokens);
    return parsed;
}

pub const Answer = struct {
    text: []const u8,
    prompt_tokens: usize,
    tokens_used: usize,
    finish_reason: []const u8,
};

pub const Entry = struct {
    profile: Profile,
    mutex: std.atomic.Mutex = .unlocked,
    resident: ?*gemma.Service = null,
    lease: ?memory.AdmissionLease = null,

    fn unload(self: *Entry) void {
        if (self.resident) |model| model.destroy();
        if (self.lease) |*lease| lease.release();
        self.resident = null;
        self.lease = null;
    }

    pub fn generate(self: *Entry, arena: A, io: std.Io, manager: *manager_mod.ModelManager, messages: []const generation.Message, max_tokens: usize, limits: memory.Limits, request_limits: RequestLimits, control: Control) !Answer {
        try control.check();
        const profile = self.profile;
        const req = try request(arena, messages, if (profile.kind == .gemmarilla) max_tokens else @min(128, max_tokens));
        if (req.max_new_tokens == 0) return error.InvalidMaxTokens;
        const backend = profile.placement();
        if (manager.session_manager.required_backend) |required| if (backend != required) return error.UnsupportedMemorillaBackend;
        if (profile.kind == .gemmarilla) {
            if (req.document_embeddings != null or req.encoder_execution_identity != null or req.read_mode != null or req.documents.len == 0 or req.documents.len > 4096)
                return error.InvalidMemoryReaderInput;
            if (std.mem.trim(u8, req.question, " \r\n\t").len == 0 or std.mem.indexOf(u8, req.question, "<|") != null or std.mem.indexOf(u8, req.question, "|>") != null)
                return error.InvalidQuestion;
            for (req.documents) |text| if (text.len == 0) return error.InvalidMemoryReaderInput;
            try common.validateRequestLimits(request_limits, req.documents.len, req.max_new_tokens);
            try control.lock(&self.mutex);
            defer self.mutex.unlock();
            try manager.ensureResourceOwnerReady();
            const cuda = backend == .cuda;
            const class: memory.BackendClass = if (cuda) .gpu else .cpu;
            var guard = try control.enterUninterruptible(.uninterruptible);
            defer guard.deinit();
            if (self.resident == null) {
                const config = gemma.Config{
                    .encoder = profile.encoder,
                    .cuda = cuda,
                    .head = profile.head,
                    .generation = .{ .weights = profile.reader, .adapter = profile.projection_adapter, .reader_checkpoint = profile.reader_checkpoint, .decoder = profile.decoder, .prompts = profile.prompts.?, .task = profile.task.? },
                };
                const plan = try gemma.loadPlan(config);
                try control.check();
                var resident = try manager.acquireRunResourceAmounts(class, limits, plan.peak);
                errdefer resident.release();
                const service = try gemma.Service.create(io, config);
                errdefer service.destroy();
                try control.check();
                try resident.retain(plan.resident);
                self.resident = service;
                self.lease = resident;
            }
            const result = try self.resident.?.infer(io, arena, .{ .question = req.question, .documents = req.documents }, req.max_new_tokens, request_limits, control, .{ .manager = manager, .limits = limits });
            try control.check();
            const ids = result.generated_ids.?;
            const last = if (ids.len > 0) ids[ids.len - 1] else 0;
            return .{ .text = result.answer, .prompt_tokens = result.prompt_ids.?.len, .tokens_used = ids.len, .finish_reason = if (last == 1 or last == 50 or last == 106) "stop" else "length" };
        }
        if (req.document_embeddings != null and req.encoder_execution_identity == null) return error.MissingEncoderIdentity;
        if (profile.kind == .memorilla and req.document_embeddings == null) return error.MissingDocumentEmbeddings;
        if (profile.kind == .memorilla_copy and req.document_embeddings != null) return error.UnexpectedMemorillaEmbeddings;
        if (profile.kind != .memorilla_hybrid and req.read_mode != null) return error.UnsupportedMemorillaReadMode;
        if (profile.kind == .memorilla and req.documents.len != 0) return error.UnexpectedDocumentText;
        if (req.document_embeddings) |rows| try common.validateStoredRows(rows, profile.qwen().max_documents);
        if (req.documents.len != 0 or req.document_embeddings == null) try common.validateSources(req.documents);
        try common.validateRequestLimits(request_limits, if (req.document_embeddings) |rows| rows.len else req.documents.len, req.max_new_tokens);
        try manager.ensureResourceOwnerReady();
        if (try manager_mod.memorillaServingBackend(manager, control) != backend) return error.UnsupportedMemorillaBackend;
        const reader = try memorilla.Reader.open(std.heap.smp_allocator, io, profile.qwen(), backend);
        defer reader.close();
        var result = try reader.generate(io, manager, req, limits, request_limits, control);
        defer result.deinit();
        switch (result) {
            inline else => |value| {
                const gen = value.generation;
                return .{ .text = try arena.dupe(u8, gen.text), .prompt_tokens = gen.prompt_tokens, .tokens_used = gen.tokens_used, .finish_reason = gen.finish_reason };
            },
        }
    }
};
