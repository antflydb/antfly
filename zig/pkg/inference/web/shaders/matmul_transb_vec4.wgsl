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

// A[M,K], B[N,K] with K divisible by four. C[M,N] may have partial tiles.
struct Params { m: u32, n: u32, k: u32, pad: u32 };
@group(0) @binding(0) var<storage, read> a: array<vec4f>;
@group(0) @binding(1) var<storage, read> b: array<vec4f>;
@group(0) @binding(2) var<storage, read_write> c: array<f32>;
@group(0) @binding(3) var<uniform> p: Params;
var<workgroup> at: array<vec4f, 128>;
var<workgroup> bt: array<vec4f, 128>;

// 64 threads own a 32 x 32 output tile. Shared tiles are K-major,
// packing four adjacent rows/columns for an outer product in registers.
@compute @workgroup_size(8, 8)
fn gemm(@builtin(workgroup_id) group: vec3u, @builtin(local_invocation_id) lid: vec3u) {
    let k4 = p.k / 4u;
    let row = group.y * 32u + 4u * lid.y;
    let col = group.x * 32u + 4u * lid.x;
    var r0 = vec4f(0); var r1 = vec4f(0); var r2 = vec4f(0); var r3 = vec4f(0);
    for (var base = 0u; base < k4; base += 4u) {
        if (lid.y < 4u) {
            let j = base + lid.y;
            var x: array<vec4f, 4>;
            var y: array<vec4f, 4>;
            for (var r = 0u; r < 4u; r++) {
                let ar = group.y * 32u + lid.x * 4u + r;
                let br = col + r;
                if (ar < p.m && j < k4) { x[r] = a[ar * k4 + j]; }
                if (br < p.n && j < k4) { y[r] = b[br * k4 + j]; }
            }
            for (var d = 0u; d < 4u; d++) {
                let t = (lid.y * 4u + d) * 8u + lid.x;
                at[t] = vec4f(x[0][d], x[1][d], x[2][d], x[3][d]);
                bt[t] = vec4f(y[0][d], y[1][d], y[2][d], y[3][d]);
            }
        }
        workgroupBarrier();
        for (var d = 0u; d < 16u; d++) {
            let x = at[d * 8u + lid.y];
            let y = bt[d * 8u + lid.x];
            r0 += x.x * y; r1 += x.y * y; r2 += x.z * y; r3 += x.w * y;
        }
        workgroupBarrier();
    }
    for (var i = 0u; i < 4u && col + i < p.n; i++) {
        if (row < p.m) { c[row * p.n + col + i] = r0[i]; }
        if (row + 1u < p.m) { c[(row + 1u) * p.n + col + i] = r1[i]; }
        if (row + 2u < p.m) { c[(row + 2u) * p.n + col + i] = r2[i]; }
        if (row + 3u < p.m) { c[(row + 3u) * p.n + col + i] = r3[i]; }
    }
}

// Small row count: eight threads reduce one output, eight outputs per group.
var<workgroup> partial: array<f32, 64>;
@compute @workgroup_size(8, 8)
fn gemv(@builtin(workgroup_id) group: vec3u, @builtin(local_invocation_id) lid: vec3u) {
    let col = group.x * 8u + lid.y;
    let k4 = p.k / 4u;
    var sum = 0.0;
    if (col < p.n) {
        for (var i = lid.x; i < k4; i += 8u) {
            sum += dot(a[group.y * k4 + i], b[col * k4 + i]);
        }
    }
    let index = lid.y * 8u + lid.x;
    partial[index] = sum;
    workgroupBarrier();
    for (var stride = 4u; stride > 0u; stride >>= 1u) {
        if (lid.x < stride) { partial[index] += partial[index + stride]; }
        workgroupBarrier();
    }
    if (lid.x == 0u && col < p.n) { c[group.y * p.n + col] = partial[index]; }
}
