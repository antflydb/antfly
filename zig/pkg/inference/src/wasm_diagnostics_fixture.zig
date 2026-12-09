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

//! Test-only WASM image. No fixture exports are linked into inference artifacts.
const std = @import("std");
const diagnostics = @import("web/diagnostics.zig");
pub const panic = diagnostics.panic;
pub const std_options_debug_threaded_io = null;
pub const std_options_debug_io: std.Io = .failing;

var storage: [4096]u8 = undefined;
var fixed = std.heap.FixedBufferAllocator.init(&storage);

export fn init() void {}
export fn wasm_alloc(size: usize) ?[*]u8 {
    diagnostics.clear();
    const bytes = fixed.allocator().alloc(u8, size) catch |err| {
        diagnostics.record(err);
        return null;
    };
    return bytes.ptr;
}
export fn wasm_dealloc(ptr: [*]u8, size: usize) void {
    fixed.allocator().free(ptr[0..size]);
}
export fn inference_error_ptr() [*]const u8 {
    return diagnostics.message().ptr;
}
export fn inference_error_len() usize {
    return diagnostics.message().len;
}
export fn inference_error_kind() u32 {
    return @backingInt(diagnostics.kind);
}
export fn fixture_failure() u32 {
    diagnostics.clear();
    return diagnostics.fail(error.FixtureFailure);
}
export fn fixture_success() u32 {
    diagnostics.clear();
    return 0;
}
export fn fixture_bounds(index: u32) u32 {
    diagnostics.clear();
    const values = [_]u32{7};
    return values[index];
}
export fn fixture_engine_trap() void {
    @trap();
}

// The real worker exercises its ordinary load-model call with this test image.
export fn load_model_safetensors(data: [*]const u8, len: usize, _: [*]const u8, _: usize) u32 {
    diagnostics.clear();
    if (len != 0 and data[0] == 1) return fixture_bounds(data[0]);
    if (len != 0 and data[0] == 2) {
        _ = fixture_failure();
        fixture_engine_trap();
    }
    return diagnostics.fail(error.FixtureFailure);
}
