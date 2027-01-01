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

const bert_arch = @import("../architectures/bert.zig");
const gguf_mod = @import("../gguf/root.zig");
const clap_config = @import("../models/clap.zig");
const clip_config = @import("../models/clip.zig");
const deberta_config = @import("../models/deberta.zig");
const florence_config = @import("../models/florence.zig");
const gpt_config = @import("../models/gpt.zig");
const projector_format_mod = @import("../architectures/projector_format.zig");
const t5_config = @import("../models/t5.zig");
const projector_store_mod = @import("projector_store.zig");
const whisper_config = @import("../models/whisper.zig");
const whisper_arch = @import("../architectures/whisper.zig");
const plan_mod = @import("../plan/root.zig");
const wasm_compute = @import("../ops/wasm_compute.zig");
const hf_tokenizer_mod = @import("inference_hf_tokenizer");

pub const max_models = 16;
pub const max_projectors = 16;
pub const max_tokenizers = 16;

pub const ModelConfig = union(enum) {
    bert: bert_arch.Config,
    clap: clap_config.Config,
    clip: clip_config.Config,
    deberta: deberta_config.Config,
    florence: florence_config.Config,
    gpt: gpt_config.Config,
    t5: t5_config.Config,
    whisper: whisper_config.Config,
};

pub const WhisperRequest = struct {
    id: u32,
    cache: whisper_arch.DecodeCache,
    /// The decoder step plan (`whisper_arch.plannedStepCached`), checked out
    /// of the model's plan cache for the request and back in when it ends.
    /// It holds only foreign handles of the cache.
    plan: *plan_mod.PlanCompute,
};

pub const Model = struct {
    compute: wasm_compute.WasmCompute,
    config: ModelConfig,
    whisper_request: ?WhisperRequest = null,
    /// Whisper's plans: the encoder's (`whisper_arch.plannedEncoder`) and
    /// the raw decoder's (`plannedDecoderLogits`), one per input shape, and
    /// the decoder step plan; made on first use.
    whisper_plans: ?*plan_mod.Cache = null,

    /// Retire the in-flight Whisper request: its plan goes back to the
    /// model's plan cache, then its cache is freed.
    pub fn freeWhisperRequest(self: *Model) void {
        const request = if (self.whisper_request) |*value| value else return;
        self.whisper_plans.?.checkin(whisper_arch.decoderPlanKey(), request.plan);
        var cb = self.compute.computeBackend();
        request.cache.deinit(&cb);
        self.whisper_request = null;
    }

    /// The model's plan cache, made on first use.
    pub fn whisperPlans(self: *Model) !*plan_mod.Cache {
        if (self.whisper_plans) |cache| return cache;
        const cache = try self.compute.allocator.create(plan_mod.Cache);
        cache.* = .init(self.compute.allocator, .{});
        self.whisper_plans = cache;
        return cache;
    }
};

pub const Projector = struct {
    store: *projector_store_mod.ProjectorStore,
    kind: projector_format_mod.Kind,
};

pub const Runtime = struct {
    models: [max_models]?Model = @as([max_models]?Model, @splat(null)),
    projectors: [max_projectors]?Projector = @as([max_projectors]?Projector, @splat(null)),
    tokenizers: [max_tokenizers]?*hf_tokenizer_mod.HfTokenizer = @as([max_tokenizers]?*hf_tokenizer_mod.HfTokenizer, @splat(null)),
    // Never reuse request IDs, including after a model slot is unloaded.
    next_whisper_request: u32 = 1,

    pub fn storeModel(self: *Runtime, compute: wasm_compute.WasmCompute, config: ModelConfig) !u32 {
        for (&self.models, 1..) |*slot, handle| {
            if (slot.* == null) {
                slot.* = .{ .compute = compute, .config = config };
                return @intCast(handle);
            }
        }
        return error.TooManyModels;
    }

    pub fn getModel(self: *Runtime, handle: u32) !*Model {
        if (handle == 0 or handle > max_models) return error.InvalidHandle;
        return &(self.models[handle - 1] orelse return error.InvalidHandle);
    }

    pub fn unloadModel(self: *Runtime, handle: u32) void {
        if (handle == 0 or handle > max_models) return;
        if (self.models[handle - 1]) |*model| {
            var cb = model.compute.computeBackend();
            model.freeWhisperRequest();
            // Idle plans hold the backend's tensors until they go.
            if (model.whisper_plans) |cache| {
                cache.deinit();
                model.compute.allocator.destroy(cache);
            }
            cb.deinit();
            self.models[handle - 1] = null;
        }
    }

    pub fn storeProjector(self: *Runtime, store: *projector_store_mod.ProjectorStore, kind: projector_format_mod.Kind) !u32 {
        for (&self.projectors, 1..) |*slot, handle| {
            if (slot.* == null) {
                slot.* = .{ .store = store, .kind = kind };
                return @intCast(handle);
            }
        }
        return error.TooManyProjectors;
    }

    pub fn getProjector(self: *Runtime, handle: u32) !*Projector {
        if (handle == 0 or handle > max_projectors) return error.InvalidHandle;
        return &(self.projectors[handle - 1] orelse return error.InvalidHandle);
    }

    pub fn unloadProjector(self: *Runtime, handle: u32) void {
        if (handle == 0 or handle > max_projectors) return;
        if (self.projectors[handle - 1]) |*projector| {
            projector.store.deinit();
            self.projectors[handle - 1] = null;
        }
    }

    pub fn storeTokenizer(self: *Runtime, tokenizer: *hf_tokenizer_mod.HfTokenizer) !u32 {
        for (&self.tokenizers, 1..) |*slot, handle| {
            if (slot.* == null) {
                slot.* = tokenizer;
                return @intCast(handle);
            }
        }
        return error.TooManyTokenizers;
    }

    pub fn getTokenizer(self: *Runtime, handle: u32) !*hf_tokenizer_mod.HfTokenizer {
        if (handle == 0 or handle > max_tokenizers) return error.InvalidHandle;
        return self.tokenizers[handle - 1] orelse return error.InvalidHandle;
    }

    pub fn unloadTokenizer(self: *Runtime, handle: u32) void {
        if (handle == 0 or handle > max_tokenizers) return;
        if (self.tokenizers[handle - 1]) |tokenizer| {
            tokenizer.deinitSelf();
            self.tokenizers[handle - 1] = null;
        }
    }
};

fn projectorFixtureBytes(allocator: @import("std").mem.Allocator) ![]u8 {
    const metadata = &[_]gguf_mod.format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "clip" } },
        .{ .key = "clip.vision.projector_type", .value = .{ .string = "gemma4v" } },
    };
    var layout = try gguf_mod.writer.buildLayout(allocator, metadata, &.{});
    defer layout.deinit(allocator);
    return allocator.dupe(u8, layout.header_bytes);
}

test "runtime stores and unloads projector handles" {
    const allocator = @import("std").testing.allocator;
    const bytes = try projectorFixtureBytes(allocator);
    defer allocator.free(bytes);

    var runtime = Runtime{};
    const store = try projector_store_mod.ProjectorStore.initOwnedBytes(allocator, "fixture.mmproj.gguf", bytes);
    const handle = try runtime.storeProjector(store, store.kind);
    try @import("std").testing.expectEqual(@as(u32, 1), handle);
    try @import("std").testing.expectEqual(projector_format_mod.Kind.clip_gemma4_image, (try runtime.getProjector(handle)).kind);

    runtime.unloadProjector(handle);
    try @import("std").testing.expectError(error.InvalidHandle, runtime.getProjector(handle));
}
