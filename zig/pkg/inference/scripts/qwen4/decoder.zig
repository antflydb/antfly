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

// Single-sequence GGUF qualification runner. Its CUDA graph
// receives token IDs and publishes the greedy next token without host routing.
const std = @import("std");
const core = @import("gguf").graph;
const Model = core.Model;
const Decode = core.Graph(Gpu);
const Op = core.Op;
const programs = @import("gguf").cuda_programs;
const tiled_prefill = programs.paged_causal_prefill;
const DevicePtr = u64;
const Handle = ?*anyopaque;
extern "cublas" fn cublasGetStatusString(c_int) [*:0]const u8;
extern "cublas" fn cublasCreate_v2(*Handle) c_int;
extern "cublas" fn cublasSetStream_v2(Handle, Handle) c_int;
extern "cublas" fn cublasSetWorkspace_v2(Handle, DevicePtr, usize) c_int;
extern "cublas" fn cublasGemmEx(Handle, c_int, c_int, i32, i32, i32, *const f32, DevicePtr, c_int, i32, DevicePtr, c_int, i32, *const f32, DevicePtr, c_int, i32, c_int, c_int) c_int;
extern "cuda" fn cuInit(u32) c_int;
extern "cuda" fn cuDevicePrimaryCtxRetain(*Handle, c_int) c_int;
extern "cuda" fn cuCtxSetCurrent(Handle) c_int;
extern "cuda" fn cuStreamCreate(*Handle, u32) c_int;
extern "cuda" fn cuStreamSynchronize(Handle) c_int;
extern "cuda" fn cuModuleLoadData(*Handle, *const anyopaque) c_int;
extern "cuda" fn cuFuncSetAttribute(Handle, c_int, c_int) c_int;
extern "cuda" fn cuModuleGetFunction(*Handle, Handle, [*:0]const u8) c_int;
extern "cuda" fn cuMemAlloc_v2(*DevicePtr, usize) c_int;
extern "cuda" fn cuMemcpyHtoD_v2(DevicePtr, *const anyopaque, usize) c_int;
extern "cuda" fn cuMemcpyDtoH_v2(*anyopaque, DevicePtr, usize) c_int;
extern "cuda" fn cuMemFree_v2(DevicePtr) c_int;
extern "cuda" fn cuMemsetD8_v2(DevicePtr, u8, usize) c_int;
extern "cuda" fn cuLaunchKernel(Handle, u32, u32, u32, u32, u32, u32, u32, Handle, [*]?*anyopaque, ?*anyopaque) c_int;
extern "cuda" fn cuStreamBeginCapture(Handle, c_int) c_int;
extern "cuda" fn cuStreamEndCapture(Handle, *Handle) c_int;
extern "cuda" fn cuGraphInstantiateWithFlags(*Handle, Handle, u64) c_int;
extern "cuda" fn cuGraphExecDestroy(Handle) c_int;
extern "cuda" fn cuGraphLaunch(Handle, Handle) c_int;
extern "cuda" fn cuGraphDestroy(Handle) c_int;
extern "cuda" fn cuGetErrorString(c_int, *?[*:0]const u8) c_int;
fn ok(code: c_int) !void {
    if (code != 0) {
        var msg: ?[*:0]const u8 = null;
        _ = cuGetErrorString(code, &msg);
        std.debug.print("CUDA {d}: {s}\n", .{ code, if (msg) |m| std.mem.span(m) else "unknown" });
        return error.CudaFailure;
    }
}
fn blasOk(status: c_int) !void {
    if (status != 0) {
        std.debug.print("cuBLAS {d}: {s}\n", .{ status, std.mem.span(cublasGetStatusString(status)) });
        return error.BlasFailure;
    }
}
fn alloc(n: usize) !DevicePtr {
    var p: DevicePtr = 0;
    try ok(cuMemAlloc_v2(&p, n));
    return p;
}
const Gpu = struct {
    blas: Handle = null,
    stream: Handle = null,
    fun: [std.enums.values(Op).len]Handle = @splat(null),
    fn init() !Gpu {
        var g: Gpu = .{};
        var ctx: Handle = null;
        try ok(cuInit(0));
        try ok(cuDevicePrimaryCtxRetain(&ctx, 0));
        try ok(cuCtxSetCurrent(ctx));
        try ok(cuStreamCreate(&g.stream, 0));
        try blasOk(cublasCreate_v2(&g.blas));
        try blasOk(cublasSetStream_v2(g.blas, g.stream));
        try blasOk(cublasSetWorkspace_v2(g.blas, try alloc(32 << 20), 32 << 20));
        var prim: Handle = null;
        var hc: Handle = null;
        try ok(cuModuleLoadData(&prim, @import("gguf").cubin));
        try ok(cuModuleLoadData(&hc, @import("gguf").stream_ptx));
        var tiled: Handle = null;
        try ok(cuModuleLoadData(&tiled, @import("gguf").attention_ptx));
        inline for (std.enums.values(Op)) |op| {
            // This runner loads only GGUF weights. The ModelOpt operations
            // belong to standalone CUDA modules loaded by the resident worker.
            switch (op) {
                .pack_calibrated_e2m1, .pack_nvfp4_tiles, .routed_nvfp4, .group_rows8_count, .group_rows8_scatter, .nvfp4_routes8, .group_rows64_count, .group_rows64_scatter, .nvfp4_routes64_cols32, .packed_bf16_f32_rows_2048, .unpack_bf16_exponent_tiles, .shared_expert_f32 => continue,
                else => {},
            }
            const name = switch (op) {
                .tiled_attention => tiled_prefill.entry,
                .mean => programs.stream_gates_entries.mean,
                .add => programs.stream_gates_entries.add_strided,
                else => @tagName(op),
            };
            try ok(cuModuleGetFunction(&g.fun[@backingInt(op)], switch (op) {
                .mean, .add => hc,
                .tiled_attention => tiled,
                else => prim,
            }, name));
        }
        try ok(cuFuncSetAttribute(g.fun[@backingInt(Op.tiled_attention)], 8, tiled_prefill.shared));
        return g;
    }
    pub fn call(g: *Gpu, op: Op, x: u32, y: u32, z: u32, threads: u32, sm: u32, args: []const u64, shape: []const u32) !void {
        var ptrs: [20]?*anyopaque = undefined;
        for (args, 0..) |*a, i| ptrs[i] = @ptrCast(@constCast(a));
        if (shape.len > 0) ptrs[args.len] = @ptrCast(@constCast(shape.ptr));
        try ok(cuLaunchKernel(g.fun[@backingInt(op)], x, y, z, threads, 1, 1, sm, g.stream, &ptrs, null));
    }
    pub fn run(g: *Gpu, op: Op, x: u32, y: u32, t: u32, a: []const u64) !void {
        return g.call(op, x, y, 1, t, 0, a, &.{});
    }

    pub fn allocate(_: *Gpu, n: usize) !u64 {
        return alloc(n);
    }
    pub fn free(_: *Gpu, p: u64) void {
        _ = cuMemFree_v2(p);
    }
    pub fn upload(_: *Gpu, dst: u64, src: []const u8) !void {
        try ok(cuMemcpyHtoD_v2(dst, src.ptr, src.len));
    }
    pub fn sync(g: *Gpu) !void {
        try ok(cuStreamSynchronize(g.stream));
    }
    pub fn beginCapture(g: *Gpu) !void {
        try ok(cuStreamBeginCapture(g.stream, 1));
    }
    pub fn abortCapture(g: *Gpu) void {
        var h: Handle = null;
        _ = cuStreamEndCapture(g.stream, &h);
        if (h != null) _ = cuGraphDestroy(h);
    }
    pub fn endCapture(g: *Gpu) !Handle {
        var h: Handle = null;
        try ok(cuStreamEndCapture(g.stream, &h));
        defer _ = cuGraphDestroy(h);
        var exec: Handle = null;
        try ok(cuGraphInstantiateWithFlags(&exec, h, 0));
        return exec;
    }
    pub fn project(g: *Gpu, n: u32, rows: u32, k: u32, w: u64, input: u64, out: u64, kind: c_int) !void {
        const one: f32 = 1;
        const zero: f32 = 0;
        try blasOk(cublasGemmEx(g.blas, 1, 0, @intCast(n), @intCast(rows), @intCast(k), &one, w, kind, @intCast(k), input, kind, @intCast(k), &zero, out, 0, @intCast(n), 68, -1));
    }
};
// Each case is five arguments: input IDs, mode, decode steps, reference IDs
// (or "-"), and output IDs. Additional cases reuse the resident model.
pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 7 or (args.len - 2) % 5 != 0) return error.ExpectedModelAndCases;
    var gpu = try Gpu.init();
    var model = try Model.load(init.io, init.gpa, init.arena.allocator(), args[1], &gpu);
    var i: usize = 2;
    while (i < args.len) : (i += 5) try runCase(init, &gpu, &model, args[i..][0..5]);
}
fn runCase(init: std.process.Init, gpu: *Gpu, model: *Model, args: []const [:0]const u8) !void {
    const input = try std.Io.Dir.cwd().readFileAlloc(init.io, args[0], init.gpa, .limited(core.max_ctx * 4 + 1));
    defer init.gpa.free(input);
    if (input.len == 0 or input.len % 4 != 0) return error.InvalidInput;
    const rows: u32 = @intCast(input.len / 4);
    for (0..rows) |i| if (std.mem.readInt(u32, input[i * 4 ..][0..4], .little) >= core.vocab_size) return error.InvalidToken;
    const teacher = std.mem.eql(u8, args[1], "matched");
    const generate = std.mem.eql(u8, args[1], "generate");
    if (!teacher and !generate and !std.mem.eql(u8, args[1], "greedy")) return error.InvalidMode;
    const steps = try std.fmt.parseUnsigned(usize, args[2], 10);
    if ((!generate and (steps < 1 or steps > 96)) or steps > core.max_ctx - rows) return error.InvalidDecodeLength;
    const capacity: u32 = rows + @as(u32, @intCast(steps));
    const layout = try Decode.Layout.init(rows, capacity);
    const slab = try alloc(layout.total());
    defer _ = cuMemFree_v2(slab);
    var d = layout.bind(gpu, model, slab, teacher);
    if (teacher) {
        const history = try std.Io.Dir.cwd().readFileAlloc(init.io, args[3], init.gpa, .limited(core.max_ctx * 4));
        defer init.gpa.free(history);
        if (history.len != (steps + 1) * 4) return error.InvalidHistory;
        for (0..steps + 1) |i| if (std.mem.readInt(u32, history[i * 4 ..][0..4], .little) >= core.vocab_size) return error.InvalidToken;
        try ok(cuMemcpyHtoD_v2(d.reference + input.len, history.ptr, history.len));
    }
    const pp = try d.capture(rows);
    defer _ = cuGraphExecDestroy(pp);
    const tg = try d.capture(1);
    defer _ = cuGraphExecDestroy(tg);
    for (0..if (generate) @as(usize, 1) else 8) |trial| {
        try ok(cuMemsetD8_v2(d.states, 0, Decode.stateBytes(capacity)));
        try ok(cuMemsetD8_v2(d.pos, 0, 4));
        try ok(cuMemcpyHtoD_v2(d.tokens, input.ptr, input.len));
        try ok(cuStreamSynchronize(gpu.stream));
        var ids: [core.max_ctx]u32 = undefined;
        const start = std.Io.Timestamp.now(init.io, .awake);
        try ok(cuGraphLaunch(pp, gpu.stream));
        try ok(cuStreamSynchronize(gpu.stream));
        try ok(cuMemcpyDtoH_v2(&ids[0], d.predictions + input.len, 4));
        const mid = std.Io.Timestamp.now(init.io, .awake);
        var j: usize = 0;
        while (j < steps and !(generate and (ids[j] == core.turn_end or ids[j] == core.end_of_text))) {
            j += 1;
            try ok(cuGraphLaunch(tg, gpu.stream));
            try ok(cuStreamSynchronize(gpu.stream));
            try ok(cuMemcpyDtoH_v2(&ids[j], d.predictions + input.len + j * 4, 4));
        }
        const end = std.Io.Timestamp.now(init.io, .awake);
        const ps = @as(f64, @floatFromInt(mid.nanoseconds - start.nanoseconds)) * 1e-9;
        const ts = @as(f64, @floatFromInt(end.nanoseconds - mid.nanoseconds)) * 1e-9;
        std.debug.print("{s} {d} {d} {d} {d:.7} {d:.7} {d:.3} {d:.3}\n", .{ args[4], trial, rows, j, ps, ts, @as(f64, @floatFromInt(rows)) / ps, @as(f64, @floatFromInt(j)) / @max(ts, 1e-9) });
        if (trial == 0) try std.Io.Dir.cwd().writeFile(init.io, .{ .sub_path = args[4], .data = std.mem.sliceAsBytes(ids[0 .. j + 1]) });
    }
}
