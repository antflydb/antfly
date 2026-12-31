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

//! Model-resident tensors held for forward replay programs: the CUDA
//! backend's `regions.plan_segment.pin_input`, `pinned_input`,
//! `unpin_input` and `constant_generation`.
//!
//! A replay program (`plan/compute.zig`, `PlanCompute.replay`) relaunches a
//! forward's recorded frames without running the forward, so the model
//! constants its frames read (weights, rotary tables) are not looked up
//! again. The program lives in a plan that a process-wide cache can keep
//! after this backend is gone, so it cannot hold the tensors itself: the
//! backend holds a view of each under a token and frees them with itself.
//! Tokens come from one process-wide counter, so another backend instance,
//! even one made at the same address, never answers an old token.
//!
//! Model constants pin: the root of the tensor's storage is a model
//! constant (a `modelConstantOp` snapshot or a published projector weight)
//! that no cache can retire or move, and the tensor covers all of it.
//!
//! So do the backend's own resident weights (`resident_weights`, the
//! checkpoint matrices a model uploads at load: Whisper's), held by address
//! without a view: they live in the map until the backend goes. A backend
//! with lazily evicted weights pins none of them. `constantGeneration`
//! changes with every change to the map (`resident_weights_generation`:
//! inserts, evictions, the map replaced), which drops every program that
//! named an entry; and a token answers only while its entry still holds the
//! storage, type and size it was pinned with, so a change that missed the
//! counter costs a re-record, not a wrong replay. Quantized weights pin
//! too: a pin is taken after the recorded forward ran its calls, so the
//! derived copies its kernels read (the packed tensor-core copy made at
//! upload, a BF16 mirror built on first use) exist by then, and the token
//! also checks each of their addresses; building or replacing a mirror on
//! a resident weight bumps the generation.

const std = @import("std");
const platform = @import("antfly_platform");
const cuda_compute = @import("cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CudaTensor = cuda_compute.CudaTensor;
const CT = @import("../ops.zig").CT;

pub const State = struct {
    held: std.AutoHashMapUnmanaged(u64, CT) = .empty,
    /// Resident weights by token: the map's own entries, not views, with
    /// what each held when it was pinned.
    resident: std.AutoHashMapUnmanaged(u64, Resident) = .empty,
};

const Resident = struct {
    /// `resident_weights_generation` at pin time: a changed map may have
    /// freed the storage `entry` points into, so it is compared first.
    generation: u64,
    entry: *CudaTensor,
    /// Every device address a recorded kernel can read for the weight:
    /// its storage, its packed tensor-core copy and its BF16 and Q8_1
    /// mirrors (zero where it has none), with their lengths.
    storage: Storage,
    dtype: @TypeOf(@as(CudaTensor, undefined).dtype),
    elem_count: usize,
    /// What kernel choice keys on besides the addresses: the quantization
    /// and the packed copy's layout.
    quant_type: @TypeOf(@as(CudaTensor, undefined).quant_type),
    tc_layout: ?TcLayout,

    fn holds(self: Resident, generation: u64) bool {
        // The generation first: a changed map may have freed `entry`.
        if (self.generation != generation) return false;
        return std.meta.eql(Storage.of(self.entry), self.storage) and self.entry.dtype == self.dtype and self.entry.elem_count == self.elem_count and
            std.meta.eql(self.entry.quant_type, self.quant_type) and std.meta.eql(TcLayout.of(self.entry), self.tc_layout);
    }
};

const TcLayout = struct {
    layout: @TypeOf(@as(cuda_compute.CudaTensorCoreQuantBuffer, undefined).layout),
    row_blocks: usize,
    bytes: usize,

    fn of(tensor: *const CudaTensor) ?TcLayout {
        const packed_copy = tensor.tc_quant orelse return null;
        return .{ .layout = packed_copy.layout, .row_blocks = packed_copy.row_blocks, .bytes = packed_copy.bytes };
    }
};

const Storage = struct {
    buffer: [2]u64,
    tc_quant: [2]u64,
    bf16_mirror: [2]u64,
    q8_1_mirror: [2]u64,

    fn of(tensor: *const CudaTensor) Storage {
        const tc: [2]u64 = if (tensor.tc_quant) |packed_copy| .{ packed_copy.buffer.ptr, packed_copy.buffer.len } else .{ 0, 0 };
        return .{
            .buffer = .{ tensor.buffer.ptr, tensor.buffer.len },
            .tc_quant = tc,
            .bf16_mirror = .{ tensor.bf16_mirror.ptr, tensor.bf16_mirror.len },
            .q8_1_mirror = if (tensor.q8_1_mirror_valid) .{ tensor.q8_1_mirror.ptr, tensor.q8_1_mirror.len } else .{ 0, 0 },
        };
    }
};

/// `tensor` itself when it is one of the backend's resident weights that
/// stays put until the backend goes, else null.
fn residentWeight(self: *CudaCompute, tensor: *CudaTensor) ?*CudaTensor {
    if (self.lazy_device_epochs.count() != 0) return null;
    // A packed-only projection (`insertQ8PackedProjection`) keeps no raw
    // bytes: its packed tensor-core copy is its storage.
    const stored = tensor.buffer.ptr != 0 or (if (tensor.tc_quant) |packed_copy| packed_copy.buffer.ptr != 0 else false);
    if (tensor.resident_parent != null or !stored or
        tensor.storage_retirement != null or tensor.cache_retirement_slot != null or tensor.physical_lease != null or tensor.paged_kv != null) return null;
    var it = self.resident_weights.valueIterator();
    while (it.next()) |entry| if (entry == tensor) return tensor;
    return null;
}

var next_token: std.atomic.Value(u64) = .init(1);

fn compute(ctx: *anyopaque) *CudaCompute {
    return @ptrCast(@alignCast(ctx));
}

/// The model constant `tensor` reads whole, or null.
fn residentRoot(tensor: *const CudaTensor) ?*CudaTensor {
    const root: *CudaTensor = tensor.resident_parent orelse @constCast(tensor);
    if (root.resident_parent != null) return refuse(tensor, "a view of a view");
    if (!root.model_constant) return refuse(tensor, "not a model constant");
    if (root.storage_retirement != null or root.cache_retirement_slot != null or root.physical_lease != null) return refuse(tensor, "its root's storage can retire");
    if (tensor.storage_retirement != null or tensor.cache_retirement_slot != null or tensor.physical_lease != null) return refuse(tensor, "its storage can retire");
    if (root.paged_kv != null or tensor.paged_kv != null or root.buffer.ptr == 0) return refuse(tensor, "no storage of its own");
    if (tensor.buffer.ptr != root.buffer.ptr or tensor.buffer.len != root.buffer.len) return refuse(tensor, "part of its root");
    if (tensor.dtype != root.dtype or tensor.elem_count != root.elem_count) return refuse(tensor, "another type or size than its root");
    if (tensor.quant_type != null or tensor.tc_quant != null) return refuse(tensor, "quantized");
    return root;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first tensors that could not
/// be pinned, and why.
var refusals_logged: u8 = 0;
fn refuse(tensor: *const CudaTensor, why: []const u8) ?*CudaTensor {
    if (refusals_logged < 16) if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
        refusals_logged += 1;
        std.log.info("cuda plan pins: {d} bytes ({s}, {d} values, view {}, model constant {}, retirement {} {}, lease {}) not pinned: {s}", .{
            tensor.buffer.len,                 @tagName(tensor.dtype),               tensor.elem_count,             tensor.resident_parent != null, tensor.model_constant,
            tensor.storage_retirement != null, tensor.cache_retirement_slot != null, tensor.physical_lease != null, why,
        });
    };
    return null;
}

pub fn pinInput(ctx: *anyopaque, tensor: CT) ?u64 {
    const self = compute(ctx);
    const source = cuda_compute.tensorFromCt(tensor);
    if (!source.model_constant and source.resident_parent == null) if (residentWeight(self, source)) |weight| {
        self.plan_pins.resident.ensureUnusedCapacity(self.allocator, 1) catch return null;
        const token = next_token.fetchAdd(1, .monotonic);
        self.plan_pins.resident.putAssumeCapacity(token, .{ .generation = self.resident_weights_generation, .entry = weight, .storage = Storage.of(weight), .dtype = weight.dtype, .elem_count = weight.elem_count, .quant_type = weight.quant_type, .tc_layout = TcLayout.of(weight) });
        return token;
    };
    const root = residentRoot(source) orelse return null;
    self.plan_pins.held.ensureUnusedCapacity(self.allocator, 1) catch return null;
    const view = cuda_compute.borrowModelConstant(self, root) catch return null;
    const held = cuda_compute.tensorFromCt(view);
    if (!std.mem.eql(i64, held.shape, source.shape)) {
        const shape = self.allocator.dupe(i64, source.shape) catch {
            cuda_compute.freeTensor(self, view);
            return null;
        };
        self.allocator.free(held.shape);
        held.shape = shape;
    }
    const token = next_token.fetchAdd(1, .monotonic);
    self.plan_pins.held.putAssumeCapacity(token, view);
    return token;
}

pub fn pinnedInput(ctx: *anyopaque, token: u64) ?CT {
    const self = compute(ctx);
    if (self.plan_pins.held.get(token)) |view| return view;
    const resident = self.plan_pins.resident.get(token) orelse return null;
    return if (resident.holds(self.resident_weights_generation)) @ptrCast(resident.entry) else null;
}

pub fn unpinInput(ctx: *anyopaque, token: u64) void {
    const self = compute(ctx);
    if (self.plan_pins.resident.remove(token)) return;
    const removed = self.plan_pins.held.fetchRemove(token) orelse return;
    cuda_compute.freeTensor(self, removed.value);
}

/// The model constants' generation and the resident weight map's.
pub fn constantGeneration(ctx: *anyopaque) u64 {
    const self = compute(ctx);
    var hash = std.hash.Wyhash.init(self.embedding_gemma2.constant_generation);
    hash.update(std.mem.asBytes(&self.resident_weights_generation));
    return hash.final();
}

/// Free every held view, before the constants they read go.
pub fn deinit(self: *CudaCompute) void {
    var it = self.plan_pins.held.valueIterator();
    while (it.next()) |view| cuda_compute.freeTensor(self, view.*);
    self.plan_pins.held.deinit(self.allocator);
    self.plan_pins.held = .empty;
    self.plan_pins.resident.deinit(self.allocator);
    self.plan_pins.resident = .empty;
}
