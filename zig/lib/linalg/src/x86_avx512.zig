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

//! Separately compiled AVX-512 F/BW/DQ/VL object; only scalar/pointer ABI
//! crosses targets. Selected at run time when `x86.selected() == .avx512`;
//! the AVX2 object still serves every entry this file does not export.

const panels = @import("packed_gemm.zig");

fn antfly_x86_avx512_sgemm_transb_panels(encoding: u8, prepacked: bool, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const u8, c: [*]f32) callconv(.c) void {
    const e: panels.Encoding = @enumFromInt(encoding);
    if (prepacked) return panels.transBPrepacked(e, n_start, n_end, m, n, k, alpha, a[0 .. m * k], b[0..panels.prepackedBytes(e, n, k).?], c[0 .. m * n]);
    panels.transBColumns(e, n_start, n_end, m, n, k, alpha, a[0 .. m * k], b[0 .. n * e.rowBytes(k).?], c[0 .. m * n]);
}

comptime {
    @export(&antfly_x86_avx512_sgemm_transb_panels, .{ .name = "antfly_x86_avx512_sgemm_transb_panels", .visibility = .hidden });
}
