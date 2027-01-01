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

//! Resolve one checkpoint and its two backbones under the same inventory.
//! The existing native plans own all encoding, memory and decoder work.
const std = @import("std");
const platform = @import("antfly_platform");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const backends = @import("../backends/backends.zig");
const api = @import("inference_api");
const memory = @import("../runtime/root.zig").tier.memory;
const common = @import("memorilla_service.zig");
const memorilla = @import("memorilla_dispatch.zig");
const gemma = @import("gemmarilla_service.zig");
const manager_mod = @import("model_manager.zig");
const A = std.mem.Allocator;
const RequestLimits = platform.resource_policy.InferenceRequestLimits;

const checkpoint = @import("../registry/memory_module.zig");
const selection = @import("../registry/model_selection.zig");
const Inventory = @import("../registry/selection.zig").Inventory;
const Lease = @import("../registry/publication_lease.zig").Lease;

pub const Result = struct {
    answer: []const u8,
    citations: []const api.MemoryModuleSpan,
    abstained: bool,
    context_source: []const u8,
    prompt_tokens: usize,
    completion_tokens: usize,
    finish_reason: []const u8,
};

fn request(a: A, body: api.MemoryModuleOptions, generator: []const u8, question: []const u8, max: i64, limits: RequestLimits) !memorilla.Request {
    if (max <= 0 or max > 128) return error.InvalidMaxTokens;
    const count = body.passages.len;
    if (count == 0 or count > 4096) return error.InvalidMemoryModuleInput;
    try common.validateRequestLimits(limits, count, @intCast(max));
    for ([_][]const u8{ body.embedder, body.model, generator }) |id| {
        if (id.len == 0 or id.len > 512 or id[0] == '/' or std.mem.indexOfAny(u8, id, "\\\x00") != null) return error.InvalidMemoryModuleInput;
        var parts = std.mem.splitScalar(u8, id, '/');
        while (parts.next()) |part| if (part.len == 0 or std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return error.InvalidMemoryModuleInput;
    }
    if (std.mem.trim(u8, question, &std.ascii.whitespace).len == 0) return error.InvalidQuestion;
    const texts = body.passages[0].text != null;
    const vectors = body.passages[0].embedding != null;
    if (!texts and !vectors) return error.InvalidMemoryModuleInput;
    if (vectors != (body.encoder_execution_identity != null)) return error.InvalidMemoryModuleInput;
    if (body.encoder_execution_identity) |id| if (id.len == 0) return error.InvalidMemoryModuleInput;
    const docs = try a.alloc([]const u8, if (texts) count else 0);
    const rows = if (vectors) try a.alloc([]const f32, count) else null;
    var seen = std.StringHashMapUnmanaged(void).empty;
    var bytes = question.len;
    if (bytes > 4 * 1024 * 1024) return error.MemorillaTextLimitExceeded;
    for (body.passages, 0..) |p, i| {
        if (p.id.len == 0 or (try seen.getOrPut(a, p.id)).found_existing or texts != (p.text != null) or vectors != (p.embedding != null))
            return error.InvalidMemoryModuleInput;
        if (p.text) |text| {
            if (std.mem.trim(u8, text, &std.ascii.whitespace).len == 0) return error.InvalidMemoryModuleInput;
            bytes += text.len;
            if (bytes > 4 * 1024 * 1024) return error.MemorillaTextLimitExceeded;
            docs[i] = text;
        }
        if (p.embedding) |row| {
            if (row.len == 0) return error.InvalidMemoryModuleInput;
            rows.?[i] = row;
        }
    }
    var req = memorilla.Request{ .question = question, .documents = docs, .document_embeddings = rows, .encoder_execution_identity = body.encoder_execution_identity, .max_new_tokens = @intCast(max) };
    if (body.read_mode) |mode| req.read_mode = std.meta.stringToEnum(@TypeOf(req.read_mode.?), mode) orelse return error.UnsupportedMemorillaReadMode;
    return req;
}

fn span(p: api.MemoryModulePassage, start: usize, end: usize) !api.MemoryModuleSpan {
    const text = p.text orelse return error.InvalidEvidence;
    if (start >= end or end > text.len or !std.unicode.utf8ValidateSlice(text[start..end])) return error.InvalidEvidence;
    return .{ .passage_id = p.id, .start_byte = @intCast(start), .end_byte = @intCast(end), .text = text[start..end] };
}

fn abstained(text: []const u8) bool {
    const answer = std.mem.trim(u8, text, &std.ascii.whitespace);
    return answer.len == 0 or std.mem.eql(u8, answer, "UNKNOWN");
}

pub const Cache = struct {
    // Keep at most one warm Gemma composition. Only immutable, identical
    // publications can reuse weights on a subsequent request.
    mutex: std.atomic.Mutex = .unlocked,
    resident: ?*gemma.Service = null,
    lease: ?memory.AdmissionLease = null,
    key: ?[3]selection.Constraint = null,
    cuda_backend: bool = false,

    pub fn deinit(self: *Cache) void {
        if (self.resident) |model| model.destroy();
        if (self.lease) |*lease| lease.release();
        self.resident = null;
        self.lease = null;
        self.key = null;
    }

    pub fn generate(self: *Cache, a: A, io: std.Io, manager: *manager_mod.ModelManager, config: anytype, body: api.MemoryModuleOptions, generator: []const u8, question: []const u8, max_tokens: i64, control: Control) !Result {
        try control.check();
        const req = try request(a, body, generator, question, max_tokens, config.request_limits);
        var inventory = try Inventory.loadStableWithControl(a, io, config.models_dir, control);
        defer inventory.deinit();
        var leases: [3]Lease = @splat(.{});
        defer for (&leases) |*l| l.deinit(io);
        var models: [3]selection.ResolvedModel = undefined;
        for ([_][]const u8{ body.embedder, body.model, generator }, [_][]const u8{ "embedders", "memory_modules", "generators" }, &models, &leases) |name, scope, *model, *l| {
            const path = (try inventory.lookup(name, scope)) orelse return error.ModelNotFound;
            l.* = try Lease.shared(a, io, path);
            const real = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
            model.* = try selection.fromDirectory(a, io, real);
        }
        try inventory.requireCurrentGenerationWithControl(io, control);
        const encoder, const module, const decoder = models;
        const spec = try checkpoint.load(a, io, module.path);
        try spec.checkPair(body.embedder, generator);
        const root = try std.fs.path.join(a, &.{ module.path, "module" });
        try control.check();
        if (spec.architecture == .gemmarilla) {
            if (req.document_embeddings != null or req.read_mode != null) return error.InvalidMemoryModuleInput;
            if (std.mem.indexOf(u8, req.question, "<|") != null or std.mem.indexOf(u8, req.question, "|>") != null) return error.InvalidQuestion;
            const sessions = &manager.session_manager;
            var scratch: backends.BackendOrderBuffer = undefined;
            const choices = try sessions.executionBackendOrder(&scratch, sessions.preferred_backends, control);
            var required: [1]backends.BackendType = undefined;
            const backend = for (try sessions.requiredBackendCandidates(choices, &required)) |choice| {
                if (choice == .native or choice == .cuda) break choice;
            } else return error.UnsupportedMemorillaBackend;
            const cuda = backend == .cuda;
            const limits = config.generation_budget_overrides.apply(backends.defaultMemoryLimits(backend, config.process_memory_limit_bytes));
            const key = [3]selection.Constraint{ encoder.binding(), module.binding(), decoder.binding() };
            const reusable = encoder.publication != null and module.publication != null and decoder.publication != null;
            try control.lock(&self.mutex);
            defer self.mutex.unlock();
            if (!reusable or self.cuda_backend != cuda or self.key == null or !std.meta.eql(key, self.key.?)) self.deinit();
            defer if (!reusable) self.deinit();
            try manager.ensureResourceOwnerReady();
            const class: memory.BackendClass = if (cuda) .gpu else .cpu;
            var guard = try control.enterUninterruptible(.uninterruptible);
            defer guard.deinit();
            if (self.resident == null) {
                const tuned = if (spec.reader_tuning) |tuning| try std.fs.path.join(a, &.{ module.path, tuning.path() }) else null;
                const gem_config = gemma.Config{
                    .encoder = encoder.path,
                    .cuda = cuda,
                    .head = if (spec.span_head) try std.fs.path.join(a, &.{ module.path, "span" }) else null,
                    .generation = .{
                        .weights = try std.fs.path.join(a, &.{ root, "model.safetensors" }),
                        .adapter = if (spec.reader_tuning == .projection) tuned else null,
                        .reader_checkpoint = if (spec.reader_tuning == .full) tuned else null,
                        .decoder = decoder.path,
                        .prompts = try std.fs.path.join(a, &.{ root, "prompts.json" }),
                        .task = spec.task.?,
                    },
                };
                const plan = try gemma.loadPlan(gem_config);
                try control.check();
                var resident = try manager.acquireRunResourceAmounts(class, limits, plan.peak);
                errdefer resident.release();
                const service = try gemma.Service.create(io, gem_config);
                errdefer service.destroy();
                try control.check();
                try resident.retain(plan.resident);
                self.resident = service;
                self.lease = resident;
                self.key = key;
                self.cuda_backend = cuda;
            }
            const result = try self.resident.?.infer(io, a, .{ .question = req.question, .documents = req.documents }, req.max_new_tokens, config.request_limits, control, .{ .manager = manager, .limits = limits });
            try control.check();
            const ids = result.generated_ids.?;
            const last = if (ids.len == 0) 0 else ids[ids.len - 1];
            var response = Result{ .finish_reason = if (last == 1 or last == 50 or last == 106) "stop" else "length", .answer = result.answer, .abstained = abstained(result.answer), .prompt_tokens = @intCast(result.prompt_ids.?.len), .completion_tokens = @intCast(result.generated_ids.?.len), .citations = &.{}, .context_source = "supplied_documents" };
            if (result.evidence) |ev| {
                // Token offsets alone do not identify a unique original byte
                // range when the decoded excerpt occurs more than once.
                const text = req.documents[ev.document];
                if (!response.abstained and ev.open and ev.span_text.len != 0 and std.mem.indexOf(u8, ev.span_text, std.mem.trim(u8, result.answer, &std.ascii.whitespace)) != null) {
                    if (std.mem.indexOf(u8, text, ev.span_text)) |start| {
                        if (start == std.mem.lastIndexOf(u8, text, ev.span_text).?) {
                            const spans = try a.alloc(api.MemoryModuleSpan, 1);
                            spans[0] = try span(body.passages[ev.document], start, start + ev.span_text.len);
                            response.citations = spans;
                        }
                    }
                }
            }
            return response;
        }

        const resolved = common.ResolvedModule{
            .encoder = encoder.path,
            .decoder = decoder.path,
            .memory_module_path = root,
            .released_memory_module_path = if (spec.architecture == .memorilla_hybrid) try std.fs.path.join(a, &.{ module.path, "released" }) else null,
            .reader_kind = switch (spec.architecture) {
                .memorilla => .released,
                .memorilla_copy => .encoder_lora_research,
                .memorilla_hybrid => .hybrid_research,
                .gemmarilla => unreachable,
            },
        };
        try req.validateRows(resolved, config.request_limits);
        if (req.documents.len != 0 or req.document_embeddings == null) try common.validateSources(req.documents);
        try manager.ensureResourceOwnerReady();
        const backend = try manager_mod.memorillaServingBackend(manager, control);
        const limits = config.generation_budget_overrides.apply(backends.defaultMemoryLimits(backend, config.process_memory_limit_bytes));
        const reader = try memorilla.Reader.open(std.heap.smp_allocator, io, resolved, backend);
        defer reader.close();
        var result = try reader.generate(io, manager, req, limits, config.request_limits, control);
        defer result.deinit();
        switch (result) {
            inline else => |value, kind| {
                const gen = value.generation;
                const answer = try a.dupe(u8, gen.text);
                const rejected = abstained(answer) or std.mem.eql(u8, gen.finish_reason, "abstained");
                var spans: std.ArrayList(api.MemoryModuleSpan) = .empty;
                if (kind != .released and !rejected) {
                    for (value.citations.items) |c| {
                        if (!c.supports_answer) continue;
                        const item = try span(body.passages[c.document_index], c.start, c.end);
                        if (!std.mem.eql(u8, item.text, c.text)) return error.InvalidEvidence;
                        try spans.append(a, item);
                    }
                }
                return .{ .finish_reason = if (rejected) "stop" else gen.finish_reason, .answer = answer, .abstained = rejected, .citations = spans.items, .prompt_tokens = @intCast(gen.prompt_tokens), .completion_tokens = @intCast(gen.tokens_used), .context_source = switch (kind) {
                    .hybrid => @tagName(value.context_source),
                    .copied => "supplied_documents",
                    .released => "supplied_embeddings",
                } };
            },
        }
    }
};
