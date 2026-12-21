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

//! Separately compiled AVX-512 F/BW/DQ/VL/VPOPCNTDQ object; only scalar and
//! pointer ABI crosses targets. The AVX2 object serves every other kernel.

const rabitq = @import("rabitq.zig");

fn bitProducts(codes: [*]const u64, width: usize, rows: [*]const usize, count: usize, planes: *const [4][*]const u64, products: [*]u32) callconv(.c) void {
    rabitq.bitProductRows(8, codes, width, rows[0..count], planes.*, products[0..count]);
}

comptime {
    @export(&bitProducts, .{ .name = "antfly_vector_avx512_bit_products", .visibility = .hidden });
}
