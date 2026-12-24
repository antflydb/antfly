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

//! WASM exports for Parakeet speech recognition. Functions returning `u32`
//! return 0 on failure with the error available from `inference_error_*`.

const ctx = @import("entry_context.zig");
const diagnostics = @import("diagnostics.zig");
const web_host = @import("host_abi.zig");
const api = @import("parakeet_api.zig");

const Len = web_host.HostLen;

fn fail(err: anyerror) u32 {
    diagnostics.record(err);
    return 0;
}

export fn parakeet_abi_version() u32 {
    return api.abi_version;
}

export fn parakeet_create(
    config_ptr: [*]const u8,
    config_len: Len,
    processor_ptr: [*]const u8,
    processor_len: Len,
    tokenizer_ptr: [*]const u8,
    tokenizer_len: Len,
) u32 {
    diagnostics.clear();
    return api.create(
        ctx.allocator,
        web_host.sliceConst(u8, config_ptr, config_len),
        web_host.sliceConst(u8, processor_ptr, processor_len),
        web_host.sliceConst(u8, tokenizer_ptr, tokenizer_len),
    ) catch |err| fail(err);
}

/// Returns 1 on success.
export fn parakeet_register_tensor(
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
export fn parakeet_finalize(handle: u32) u32 {
    diagnostics.clear();
    api.finalize(handle) catch |err| return fail(err);
    return 1;
}

/// Mono PCM at `sample_rate`; writes UTF-8 text and returns its byte length.
/// `dictionary` is an optional JSON array of names to prefer in this request
/// (TDT only); pass a zero length for none. An empty transcript returns 0 with
/// no recorded error.
export fn parakeet_transcribe(
    handle: u32,
    pcm_ptr: [*]const f32,
    pcm_len: Len,
    sample_rate: u32,
    dictionary_ptr: [*]const u8,
    dictionary_len: Len,
    out_ptr: [*]u8,
    out_capacity: Len,
) u32 {
    diagnostics.clear();
    return api.transcribe(
        ctx.allocator,
        handle,
        web_host.sliceConst(f32, pcm_ptr, pcm_len),
        sample_rate,
        web_host.sliceConst(u8, dictionary_ptr, dictionary_len),
        web_host.sliceMut(u8, out_ptr, out_capacity),
    ) catch |err| fail(err);
}

/// Like `parakeet_transcribe`, but returns the text length and stores its
/// allocation address in `out_ptr`. The host releases nonempty results with
/// `wasm_dealloc`.
export fn parakeet_transcribe_alloc(
    handle: u32,
    pcm_ptr: [*]const f32,
    pcm_len: Len,
    sample_rate: u32,
    dictionary_ptr: [*]const u8,
    dictionary_len: Len,
    out_ptr: *Len,
) u32 {
    diagnostics.clear();
    out_ptr.* = 0;
    const text = api.transcribeAlloc(ctx.allocator, handle, web_host.sliceConst(f32, pcm_ptr, pcm_len), sample_rate, web_host.sliceConst(u8, dictionary_ptr, dictionary_len)) catch |err| return fail(err);
    if (text.len == 0) return 0;
    out_ptr.* = @intFromPtr(text.ptr);
    return @intCast(text.len);
}

/// Writes [encoder_frames, tokens, audio_seconds, dictionary_entries_used]
/// and returns the count.
export fn parakeet_last_stats(handle: u32, out_ptr: [*]f64, out_capacity: Len) u32 {
    diagnostics.clear();
    return api.lastStats(handle, web_host.sliceMut(f64, out_ptr, out_capacity)) catch |err| fail(err);
}

export fn parakeet_unload(handle: u32) void {
    api.unload(handle);
}

/// Encoder plan statistics for `handle` into `out` (forwards, guided
/// forwards, segments, nodes, divergences). Returns 0 when it runs eagerly.
export fn parakeet_plan_stats(handle: u32, out: [*]f64) u32 {
    const model = api.get(handle) catch return 0;
    const stats = model.planStats() orelse return 0;
    for ([_]u64{ stats.forwards, stats.guided_forwards, stats.segments, stats.nodes, stats.divergences }, 0..) |value, i| out[i] = @floatFromInt(value);
    return 1;
}
