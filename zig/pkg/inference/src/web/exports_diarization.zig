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

//! WASM exports for speaker diarization. Functions returning `u32` return 0
//! on failure with the error available from `inference_error_*`. JSON
//! results are allocated in module memory: the function returns the byte
//! length, stores the address in `out_ptr`, and the host releases it with
//! `wasm_dealloc`.

const ctx = @import("entry_context.zig");
const diagnostics = @import("diagnostics.zig");
const web_host = @import("host_abi.zig");
const api = @import("diarization_api.zig");

const Len = web_host.HostLen;

fn fail(err: anyerror) u32 {
    diagnostics.record(err);
    return 0;
}

fn give(json: []u8, out_ptr: *Len) u32 {
    out_ptr.* = @intFromPtr(json.ptr);
    return @intCast(json.len);
}

export fn diarization_abi_version() u32 {
    return api.abi_version;
}

export fn diarization_create(config_ptr: [*]const u8, config_len: Len, processor_ptr: [*]const u8, processor_len: Len) u32 {
    diagnostics.clear();
    return api.create(
        ctx.allocator,
        web_host.sliceConst(u8, config_ptr, config_len),
        web_host.sliceConst(u8, processor_ptr, processor_len),
    ) catch |err| fail(err);
}

/// Returns 1 on success.
export fn diarization_register_tensor(
    handle: u32,
    name_ptr: [*]const u8,
    name_len: Len,
    shape_ptr: [*]const i64,
    rank: u32,
    tensor_type: u32,
    data_ptr: [*]const u8,
    data_len: Len,
) u32 {
    diagnostics.clear();
    api.registerTensor(
        handle,
        web_host.sliceConst(u8, name_ptr, name_len),
        shape_ptr[0..rank],
        tensor_type,
        web_host.sliceConst(u8, data_ptr, data_len),
    ) catch |err| return fail(err);
    return 1;
}

/// Returns 1 when every required tensor is registered.
export fn diarization_finalize(handle: u32) u32 {
    diagnostics.clear();
    api.finalize(handle) catch |err| return fail(err);
    return 1;
}

/// Diarize a whole recording (mono PCM at `sample_rate`). `profile` is
/// 0 offline, 1 low, 2 very low, 3 ultra low latency; `max_speakers` 0
/// means 8.
export fn diarization_run_alloc(handle: u32, pcm_ptr: [*]const f32, pcm_len: Len, sample_rate: u32, profile: u32, max_speakers: u32, out_ptr: *Len) u32 {
    diagnostics.clear();
    out_ptr.* = 0;
    const json = api.diarizeAlloc(ctx.allocator, handle, web_host.sliceConst(f32, pcm_ptr, pcm_len), sample_rate, profile, max_speakers) catch |err| return fail(err);
    return give(json, out_ptr);
}

/// Open a live stream of 16 kHz audio; returns a stream handle.
export fn diarization_stream_open(handle: u32, profile: u32, max_speakers: u32) u32 {
    diagnostics.clear();
    return api.openStream(ctx.allocator, handle, profile, max_speakers) catch |err| fail(err);
}

/// Push 16 kHz mono PCM; returns JSON of the regions that became final.
export fn diarization_stream_push_alloc(stream: u32, pcm_ptr: [*]const f32, pcm_len: Len, out_ptr: *Len) u32 {
    diagnostics.clear();
    out_ptr.* = 0;
    const json = api.pushStreamAlloc(ctx.allocator, stream, web_host.sliceConst(f32, pcm_ptr, pcm_len)) catch |err| return fail(err);
    return give(json, out_ptr);
}

/// End a stream; returns JSON of the remaining regions.
export fn diarization_stream_finish_alloc(stream: u32, out_ptr: *Len) u32 {
    diagnostics.clear();
    out_ptr.* = 0;
    const json = api.finishStreamAlloc(ctx.allocator, stream) catch |err| return fail(err);
    return give(json, out_ptr);
}

export fn diarization_stream_close(stream: u32) void {
    api.closeStreamHandle(stream);
}

export fn diarization_unload(handle: u32) void {
    api.unload(handle);
}

/// Run the forwards of models finalized from now on through plan execution
/// (1) or eagerly (0). The browser has no ANTFLY_INFERENCE_PLAN.
export fn inference_set_plans(enabled: u32) void {
    @import("../plan/root.zig").host_override = enabled != 0;
}

/// Plan statistics for `handle` into `out` (forwards, guided forwards,
/// segments, nodes, divergences). Returns 0 when its forwards run eagerly.
export fn diarization_plan_stats(handle: u32, out: [*]f64) u32 {
    const model = api.get(handle) catch return 0;
    const stats = model.planStats() orelse return 0;
    for ([_]u64{ stats.forwards, stats.guided_forwards, stats.segments, stats.nodes, stats.divergences }, 0..) |value, i| out[i] = @floatFromInt(value);
    return 1;
}
