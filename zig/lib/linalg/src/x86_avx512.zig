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

fn antfly_x86_avx512_sgemm_panels(encoding: u8, layout: u8, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const u8, beta: f32, c: [*]f32) callconv(.c) void {
    const panels = @import("packed_gemm.zig");
    const e: panels.Encoding = @fromBackingInt(@intCast(encoding));
    const l: panels.Layout = @fromBackingInt(@intCast(layout));
    const b_bytes: usize = switch (l) {
        .n_by_k => n * e.rowBytes(k).?,
        .prepacked => panels.prepackedBytes(e, n, k).?,
        .k_by_n => k * n * 4,
    };
    panels.panelColumns(e, l, n_start, n_end, m, n, k, alpha, a[0 .. m * k], b[0..b_bytes], beta, c[0 .. m * n]);
}

fn antfly_x86_avx512_sgemm_few_rows(m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f32, c: [*]f32) callconv(.c) void {
    @import("gemm.zig").sgemmFewRowsColumns(m, n_start, n_end, n, k, alpha, a[0 .. m * k], b[0 .. k * n], c[0 .. m * n]);
}

comptime {
    @export(&antfly_x86_avx512_sgemm_few_rows, .{ .name = "antfly_x86_avx512_sgemm_few_rows", .visibility = .hidden });
    @export(&antfly_x86_avx512_sgemm_panels, .{ .name = "antfly_x86_avx512_sgemm_panels", .visibility = .hidden });
}
