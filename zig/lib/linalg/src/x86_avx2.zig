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

//! Separately compiled AVX2/FMA/F16C object; only scalar/pointer ABI crosses targets.
const core = @import("gemm.zig");

fn antfly_x86_sgemm(m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f32, c: [*]f32) callconv(.c) void {
    core.sgemmAddSlice(m_start, m_end, n, k, alpha, a[0 .. m_end * k], b[0 .. k * n], c[0 .. m_end * n]);
}

fn antfly_x86_sgemm_transb(m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f32, c: [*]f32) callconv(.c) void {
    core.sgemmTransBAddSlice(m_start, m_end, n, k, alpha, a[0 .. m_end * k], b[0 .. n * k], c[0 .. m_end * n]);
}

fn antfly_x86_sgemm_transb_f16(m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f16, c: [*]f32) callconv(.c) void {
    core.sgemmTransBF16AddSlice(m_start, m_end, n, k, alpha, a[0 .. m_end * k], b[0 .. n * k], c[0 .. m_end * n]);
}

fn antfly_x86_sgemm_prepared(start: usize, end: usize, n: usize, k: usize, count: usize, data: [*]f32, a: [*]const f32, c: [*]f32) callconv(.c) void {
    @import("packed_gemm.zig").rows(.{ .data = data[0..count], .n = n, .k = k }, start, end, a[0 .. end * k], c[0 .. end * n]);
}

fn antfly_x86_sgemm_panels(encoding: u8, layout: u8, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const u8, beta: f32, c: [*]f32) callconv(.c) void {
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

fn antfly_x86_sgemm_few_rows(m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f32, c: [*]f32) callconv(.c) void {
    @import("gemm.zig").sgemmFewRowsColumns(m, n_start, n_end, n, k, alpha, a[0 .. m * k], b[0 .. k * n], c[0 .. m * n]);
}

fn antfly_x86_sgemm_transb_few_rows(m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f32, c: [*]f32) callconv(.c) void {
    core.sgemmTransBFewRowsColumns(f32, m, n_start, n_end, n, k, alpha, a[0 .. m * k], b[0 .. n * k], c[0 .. m * n]);
}

fn antfly_x86_sgemm_transb_f16_few_rows(m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: [*]const f32, b: [*]const f16, c: [*]f32) callconv(.c) void {
    core.sgemmTransBFewRowsColumns(f16, m, n_start, n_end, n, k, alpha, a[0 .. m * k], b[0 .. n * k], c[0 .. m * n]);
}

comptime {
    @export(&antfly_x86_sgemm_transb_few_rows, .{ .name = "antfly_x86_sgemm_transb_few_rows", .visibility = .hidden });
    @export(&antfly_x86_sgemm_transb_f16_few_rows, .{ .name = "antfly_x86_sgemm_transb_f16_few_rows", .visibility = .hidden });
    @export(&antfly_x86_sgemm_few_rows, .{ .name = "antfly_x86_sgemm_few_rows", .visibility = .hidden });
    @export(&antfly_x86_sgemm_panels, .{ .name = "antfly_x86_sgemm_panels", .visibility = .hidden });
    @export(&antfly_x86_sgemm_prepared, .{ .name = "antfly_x86_sgemm_prepared", .visibility = .hidden });
    @export(&antfly_x86_sgemm, .{ .name = "antfly_x86_sgemm", .visibility = .hidden });
    @export(&antfly_x86_sgemm_transb, .{ .name = "antfly_x86_sgemm_transb", .visibility = .hidden });
    @export(&antfly_x86_sgemm_transb_f16, .{ .name = "antfly_x86_sgemm_transb_f16", .visibility = .hidden });
}
