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

//! Runtime selection of the separately compiled x86 scoring kernels. Release
//! binaries target the x86-64 baseline (SSE2, without POPCNT or F16C), so the
//! scoring kernels are also built as AVX2 and AVX-512 objects;
//! `lib/vector/build_support.zig` owns those objects and their features.
//!
//! The objects compile the same Zig sources without FMA. Every floating-point
//! operation keeps its order and rounding, so scores and certified bounds are
//! bit-identical at every level.

const std = @import("std");
const builtin = @import("builtin");

const native_avx2 = builtin.cpu.arch == .x86_64 and builtin.cpu.hasAll(.x86, &.{ .avx2, .f16c, .popcnt });

/// False when the importing module already targets AVX2, which includes the
/// kernel objects themselves: their calls resolve to the inlined sources.
pub const enabled = builtin.os.tag == .linux and builtin.cpu.arch == .x86_64 and !native_avx2;

/// Shorter vectors finish before an out-of-line call pays for itself.
pub const min_dims = 64;

pub const Level = enum(u8) {
    portable = 1,
    avx2 = 2,
    /// AVX-512 F/BW/DQ/VL and VPOPCNTDQ. Every AVX2 kernel also runs here.
    avx512 = 3,
};

var cached: std.atomic.Value(u8) = .init(0);

pub inline fn level() Level {
    if (comptime !enabled) return .portable;
    const value = cached.load(.monotonic);
    if (value != 0) return @fromBackingInt(@intCast(value));
    return detectAndCache();
}

pub inline fn hasAvx2() bool {
    return level() != .portable;
}

fn detectAndCache() Level {
    @branchHint(.cold);
    // Racing initializers derive the same value from the same CPU.
    const detected = detect();
    cached.store(@backingInt(detected), .monotonic);
    return detected;
}

const Cpuid = struct { eax: u32, ebx: u32, ecx: u32 };

fn cpuid(leaf: u32) Cpuid {
    var eax: u32 = undefined;
    var ebx: u32 = undefined;
    var ecx: u32 = undefined;
    var edx: u32 = undefined;
    asm volatile ("cpuid"
        : [_] "={eax}" (eax),
          [_] "={ebx}" (ebx),
          [_] "={ecx}" (ecx),
          [_] "={edx}" (edx),
        : [_] "{eax}" (leaf),
          [_] "{ecx}" (@as(u32, 0)),
    );
    return .{ .eax = eax, .ebx = ebx, .ecx = ecx };
}

// Leaf 1 ECX: POPCNT, XSAVE, OSXSAVE, AVX, F16C.
const leaf1_ecx: u32 = (1 << 23) | (1 << 26) | (1 << 27) | (1 << 28) | (1 << 29);
// Leaf 7 EBX: AVX2, then AVX-512 F, DQ, BW, VL. Leaf 7 ECX: VPOPCNTDQ.
const leaf7_ebx_avx2: u32 = 1 << 5;
const leaf7_ebx_avx512: u32 = (1 << 16) | (1 << 17) | (1 << 30) | (1 << 31);
const leaf7_ecx_avx512: u32 = 1 << 14;
// XCR0: XMM and YMM state, then opmask and ZMM state.
const xcr0_avx2: u64 = 0x6;
const xcr0_avx512: u64 = 0xe6;

fn classify(leaf1: u32, leaf7_ebx: u32, leaf7_ecx: u32, xcr0: u64) Level {
    if (leaf1 & leaf1_ecx != leaf1_ecx or leaf7_ebx & leaf7_ebx_avx2 == 0 or xcr0 & xcr0_avx2 != xcr0_avx2) return .portable;
    if (leaf7_ebx & leaf7_ebx_avx512 != leaf7_ebx_avx512 or leaf7_ecx & leaf7_ecx_avx512 == 0 or xcr0 & xcr0_avx512 != xcr0_avx512) return .avx2;
    return .avx512;
}

fn detect() Level {
    if (comptime !enabled) return .portable;
    if (cpuid(0).eax < 7) return .portable;
    const leaf1 = cpuid(1).ecx;
    // XGETBV itself is illegal unless XSAVE and OSXSAVE are present.
    if (leaf1 & leaf1_ecx != leaf1_ecx) return .portable;
    var lo: u32 = undefined;
    var hi: u32 = undefined;
    asm volatile ("xgetbv"
        : [_] "={eax}" (lo),
          [_] "={edx}" (hi),
        : [_] "{ecx}" (@as(u32, 0)),
    );
    const leaf7 = cpuid(7);
    return classify(leaf1, leaf7.ebx, leaf7.ecx, (@as(u64, hi) << 32) | lo);
}

pub const kernels = struct {
    pub extern fn antfly_vector_avx2_bit_products(codes: [*]const u64, width: usize, rows: [*]const usize, count: usize, planes: *const [4][*]const u64, products: [*]u32) callconv(.c) void;
    pub extern fn antfly_vector_avx512_bit_products(codes: [*]const u64, width: usize, rows: [*]const usize, count: usize, planes: *const [4][*]const u64, products: [*]u32) callconv(.c) void;
    pub extern fn antfly_vector_avx2_dot(a: [*]const f32, b: [*]const f32, dims: usize) callconv(.c) f32;
    pub extern fn antfly_vector_avx2_l2_squared(a: [*]const f32, b: [*]const f32, dims: usize) callconv(.c) f32;
    pub extern fn antfly_vector_avx2_f16_score(metric: u8, certify: bool, query: [*]const f32, query_measure: f32, candidate: [*]const f16, scale: f32, dims: usize, norm_squared: *f32) callconv(.c) f32;
    pub extern fn antfly_vector_avx2_phased_dot(code: [*]const u8, code_bytes: usize, phase: [*]const f32, bits: u8) callconv(.c) f32;
};

test "x86 kernel level requires every CPU feature and OS vector state" {
    const ebx = leaf7_ebx_avx2 | leaf7_ebx_avx512;
    const expect = std.testing.expectEqual;
    try expect(Level.avx512, classify(leaf1_ecx, ebx, leaf7_ecx_avx512, xcr0_avx512));
    try expect(Level.avx2, classify(leaf1_ecx, leaf7_ebx_avx2, 0, xcr0_avx2));
    inline for (.{ 23, 26, 27, 28, 29 }) |bit|
        try expect(Level.portable, classify(leaf1_ecx & ~(@as(u32, 1) << bit), ebx, leaf7_ecx_avx512, xcr0_avx512));
    try expect(Level.portable, classify(leaf1_ecx, leaf7_ebx_avx512, leaf7_ecx_avx512, xcr0_avx512));
    for ([_]u64{ 0, 2, 4 }) |state| try expect(Level.portable, classify(leaf1_ecx, ebx, leaf7_ecx_avx512, state));
    inline for (.{ 16, 17, 30, 31 }) |bit|
        try expect(Level.avx2, classify(leaf1_ecx, ebx & ~(@as(u32, 1) << bit), leaf7_ecx_avx512, xcr0_avx512));
    try expect(Level.avx2, classify(leaf1_ecx, ebx, 0, xcr0_avx512));
    try expect(Level.avx2, classify(leaf1_ecx, ebx, leaf7_ecx_avx512, xcr0_avx2));
}
