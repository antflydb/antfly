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

//! Request-local attention-matched historical pairs. Decode expands one visit at
//! a time so existing attention kernels retain their position, sink and gate ABI.
const std = @import("std");
const memory = @import("../../runtime/tier/memory.zig");
const Context = @import("context.zig").CudaContext;
const Buffer = @import("buffer.zig").DeviceBuffer;
const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @embedFile("attention_match_pairs.ptx");
}, enum { match_rows_f16_f32, match_rows_bf16, fit_pairs_f16_f32, fit_pairs_bf16, rank_pair_mass_risk, validate_pairs_d256_f16_f32, validate_pairs_d128_bf16, pack_pair_cache_u16, expand_pair_cache_u16, append_pair_cache_u16, snap_observe_f16_f32, snap_observe_bf16, snap_sum_votes, snap_pool_votes, snap_select, snap_pack, snap_append_positioned });

pub const Planes = struct { key: Buffer, value: Buffer };
pub const Geometry = enum {
    grouped_f16_d256,
    relative_bf16_d128,
    fn dim(g: Geometry) u32 {
        return if (g == .grouped_f16_d256) 256 else 128;
    }
    fn heads(g: Geometry) u32 {
        return if (g == .grouped_f16_d256) 2 else 8;
    }
    fn groups(g: Geometry) u32 {
        return if (g == .grouped_f16_d256) 8 else 3;
    }
    fn slots(g: Geometry) u32 {
        return if (g == .grouped_f16_d256) 10 else 8;
    }
    fn queryBytes(g: Geometry) usize {
        return g.heads() * g.groups() * g.dim() * @as(u32, if (g == .grouped_f16_d256) 4 else 2);
    }
};
const training = 16;
const heldout = 8;
const samples = training + heldout;
pub const protected_rows = 16;
const protect = protected_rows;
const Params = extern struct {
    keys: u64 = 0,
    values: u64 = 0,
    fit_k: u64 = 0,
    fit_v: u64 = 0,
    store_k: u64 = 0,
    store_v: u64 = 0,
    queries: u64 = 0,
    errors: u64 = 0,
    offsets: u64 = 0,
    position: u64 = 0,
    members: u64 = 0,
    risk: u64 = 0,
    order: u64 = 0,
    heads: u32,
    groups: u32,
    dim: u32,
    protected_rows: u32 = protect,
    pairs: u32,
    capacity: u32,
    prefix: u32,
    start: u32 = 0,
    count: u32 = 0,
    formats: u32 = 3,
};
comptime {
    if (@sizeOf(Params) != 144) @compileError("invalid pair cache ABI");
}

const SnapParams = extern struct {
    keys: u64 = 0,
    values: u64 = 0,
    queries: u64 = 0,
    probabilities: u64 = 0,
    votes: u64 = 0,
    pooled: u64 = 0,
    order: u64 = 0,
    selected: u64 = 0,
    store_k: u64 = 0,
    store_v: u64 = 0,
    logical_position: u64 = 0,
    compact_position: u64 = 0,
    heads: u32,
    groups: u32,
    dim: u32,
    protected_rows: u32 = protect,
    eligible: u32,
    removed: u32,
    observations: u32 = training,
    prefix: u32,
};
comptime {
    if (@sizeOf(SnapParams) != 128) @compileError("invalid SnapKV ABI");
}
pub const Mode = enum { auto, pairs, fp8, snapkv };
// Used by the qualification executable to study future queries on exact
// traces. The CLI and HTTP policy parser never install an observer.
pub const Probe = struct {
    context: *anyopaque,
    slots: u16,
    record: *const fn (*anyopaque, *Context, u32, Buffer, Planes, Buffer, Buffer) anyerror!void,
    fn index(self: Probe, slot: u32) ?usize {
        if (slot >= @bitSizeOf(u16)) return null;
        const bit = @as(u16, 1) << @intCast(slot);
        return if (self.slots & bit == 0) null else @popCount(self.slots & (bit - 1));
    }
};
pub const Plan = struct {
    probe: ?Probe = null,
    mode: Mode = .auto,
    geometry: Geometry,
    prefix: u32,
    capacity: u32,
    pairs: u32,
    pub fn init(g: Geometry, prefix: usize, capacity: usize, recent: usize) ?Plan {
        // Bound fitting latency, graph size and the additional admission reservation.
        if (capacity < prefix or capacity > 8192 or prefix <= recent + samples + protect) return null;
        const pairs = (prefix - recent - samples - protect) / 2;
        // Even perfect fits must pay for one expanded visit during decode.
        if (pairs < 64 or pairs * g.slots() <= capacity) return null;
        return .{ .geometry = g, .prefix = @intCast(prefix), .capacity = @intCast(capacity), .pairs = @intCast(pairs) };
    }
    pub fn forProbe(g: Geometry, prefix: usize, capacity: usize, probe: Probe) !Plan {
        if (prefix == 0 or capacity < prefix or capacity > 8192 or probe.slots == 0 or probe.slots >> @intCast(g.slots()) != 0) return error.InvalidKvShape;
        return .{ .geometry = g, .prefix = @intCast(prefix), .capacity = @intCast(capacity), .pairs = 0, .probe = probe };
    }
    fn queryBufferBytes(self: Plan) usize {
        const rows: usize = if (self.probe) |probe| @as(usize, self.prefix) * @popCount(probe.slots) else samples * self.geometry.slots();
        return rows * self.geometry.queryBytes();
    }
    // Evict complete page multiples so the existing paged attention decoder
    // can traverse the compressed prefix with its ordinary identity page IDs.
    pub fn removed(self: Plan) u32 {
        return if (self.mode == .snapkv) self.pairs / 16 * 16 else 0;
    }
    pub fn planeBytes(self: Plan) usize {
        return @as(usize, self.capacity) * self.geometry.heads() * self.geometry.dim() * 2;
    }
    pub fn exactBytes(self: Plan) usize {
        return 2 * self.planeBytes() * self.geometry.slots();
    }
    pub fn extraBytes(self: Plan) usize {
        // Worst candidate, expanded visit, temporary fit, captured queries and metadata.
        if (self.probe) |probe| return self.queryBufferBytes() + if (self.geometry == .relative_bf16_d128) @as(usize, self.prefix) * @popCount(probe.slots) * 24 * (1024 + 1) * 2 else 0;
        const snap_temp = if (self.mode == .snapkv) (training * self.geometry.heads() * self.geometry.groups() + 4 * self.geometry.heads()) * (2 * self.pairs) * 4 else 0;
        return self.exactBytes() + snap_temp + 4 * self.planeBytes() + self.geometry.queryBytes() * samples * self.geometry.slots() + 1024 * 1024;
    }
    /// Replace the fitting peak with the winning bank and its decode workspace.
    pub fn retainDecodeLease(self: Plan, lease: *memory.AdmissionLease, cache: ?*const Cache) !void {
        var kept = lease.amounts;
        kept.backend_scratch_bytes -= self.extraBytes();
        if (cache) |owner| {
            if (owner.active) {
                kept.backend_kv_bytes -= self.exactBytes() - owner.retained_bytes;
                kept.backend_scratch_bytes += owner.workspace.allocation_bytes;
            }
        }
        lease.retain(kept) catch |err| switch (err) {
            // An external quota owner may keep the original lease through decode.
            error.ResourceTemporarilyUnavailable, error.ResourceLimitExceeded => {},
            else => return err,
        };
    }
};
pub fn requested(g: Geometry, prefix: usize, capacity: usize, recent: usize) ?Plan {
    const env = @import("antfly_platform").env;
    const value = env.getenv("ANTFLY_INFERENCE_RESIDENT_ATTENTION_MATCH") orelse return null;
    const mode = std.meta.stringToEnum(Mode, value) orelse if (env.getenvBool("ANTFLY_INFERENCE_RESIDENT_ATTENTION_MATCH")) Mode.auto else return null;
    var plan = Plan.init(g, prefix, capacity, recent) orelse return null;
    plan.mode = mode;
    return plan;
}
pub fn region(ptr: u64, bytes: usize) Buffer {
    return .{ .ptr = ptr, .len = bytes, .borrowed = true };
}

const Slot = struct { kv: Buffer = .{}, offsets: Buffer = .{} };
pub const Cache = struct {
    ctx: *Context,
    plan: Plan,
    program: Program = .{},
    queries: Buffer = .{},
    workspace: Buffer = .{},
    probe_bias: Buffer = .{},
    slots: [10]Slot = @splat(.{}),
    prepared: u32 = 0,
    observed: [10]usize = @splat(0),
    retained_bytes: usize = 0,
    accepted: u32 = 0,
    quantized: u32 = 0,
    active: bool = false,

    pub fn init(ctx: *Context, plan: Plan) !Cache {
        var self: Cache = .{ .ctx = ctx, .plan = plan };
        errdefer self.deinit();
        try self.program.init(ctx);
        self.queries = try Buffer.allocWithPurpose(ctx, plan.queryBufferBytes(), .command_workspace);
        if (plan.probe != null and plan.geometry == .relative_bf16_d128) self.probe_bias = try Buffer.allocWithPurpose(ctx, plan.extraBytes() - plan.queryBufferBytes(), .command_workspace);
        return self;
    }
    pub fn deinit(self: *Cache) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for (&self.slots) |*slot| {
            slot.kv.free(self.ctx);
            slot.offsets.free(self.ctx);
        }
        self.workspace.free(self.ctx);
        self.queries.free(self.ctx);
        self.probe_bias.free(self.ctx);
        self.program.deinit(self.ctx);
    }
    /// Copy only the suffix used for calibration, while the normalized query is still live.
    pub fn observe(self: *Cache, slot: u32, start: usize, rows: usize, src: Buffer) !void {
        const prefix = self.plan.prefix;
        if (slot >= self.plan.geometry.slots()) return error.InvalidKvRange;
        const captured = if (self.plan.probe != null) prefix else samples;
        const index = if (self.plan.probe) |probe| probe.index(slot) orelse return else slot;
        const lo = @max(start, prefix - captured);
        const hi = @min(start + rows, prefix);
        if (hi <= lo) return;
        if (lo != prefix - captured + self.observed[slot]) return error.InvalidKvRange;
        const width = self.plan.geometry.queryBytes();
        const n = (hi - lo) * width;
        const dst = try self.queries.borrowRange((index * captured + lo - (prefix - captured)) * width, n);
        try dst.copyFromDevice(self.ctx, try src.borrowRange((lo - start) * width, n), n);
        self.observed[slot] += hi - lo;
    }
    pub fn probesBias(self: *const Cache, slot: u32) bool {
        const probe = self.plan.probe orelse return false;
        return self.probe_bias.ptr != 0 and probe.index(slot) != null;
    }
    fn biasPlanes(self: *const Cache, index: usize) Planes {
        const units = @as(usize, self.plan.prefix) * 24 * 2;
        const start = self.probe_bias.ptr + index * units * 1025;
        return .{ .key = region(start, units * 1024), .value = region(start + units * 1024, units) };
    }
    pub fn observeBias(self: *Cache, slot: u32, start: usize, rows: usize, rel: Buffer, sinks: Buffer) !void {
        if (start >= self.plan.prefix or !self.probesBias(slot)) return;
        const targets = self.biasPlanes(self.plan.probe.?.index(slot).?);
        const n = @min(rows, self.plan.prefix - start);
        for ([_]Buffer{ targets.key, targets.value }, [_]Buffer{ rel, sinks }, [_]usize{ 24 * 2 * 1024, 24 * 2 }) |to, from, width| {
            const dst = try to.borrowRange(start * width, n * width);
            try dst.copyFromDevice(self.ctx, try from.borrowRange(0, n * width), n * width);
        }
    }
    fn params(self: *const Cache) Params {
        const p = self.plan;
        const g = p.geometry;
        return .{ .heads = g.heads(), .groups = g.groups(), .dim = g.dim(), .pairs = p.pairs, .capacity = p.capacity, .prefix = p.prefix };
    }
    fn launch(self: *Cache, entry: Program.Entry, x: u32, y: u32, threads: u32, p: anytype) !void {
        var args = [_]?*anyopaque{@ptrCast(@constCast(&p))};
        try self.program.launch(self.ctx, entry, x, y, threads, &args);
    }
    fn passes(err: f32) bool {
        return std.math.isFinite(err) and err <= 0.05;
    }
    pub fn fit(self: *Cache, slot: u32, source: Planes) !void {
        if (slot != self.prepared or slot >= self.plan.geometry.slots()) return error.InvalidKvShape;
        const g = self.plan.geometry;
        if (source.key.len < self.plan.planeBytes() or source.value.len < self.plan.planeBytes()) return error.InvalidKvShape;
        if (self.plan.probe) |probe| {
            if (probe.index(slot)) |index| {
                if (self.observed[slot] != self.plan.prefix) return error.InvalidKvShape;
                const n = @as(usize, self.plan.prefix) * g.queryBytes();
                const bytes = @as(usize, self.plan.prefix) * g.heads() * g.dim() * 2;
                const bias: Planes = if (self.probe_bias.ptr != 0) self.biasPlanes(index) else .{ .key = .{}, .value = .{} };
                try probe.record(probe.context, self.ctx, slot, try self.queries.borrowRange(n * index, n), .{ .key = try source.key.borrowRange(0, bytes), .value = try source.value.borrowRange(0, bytes) }, bias.key, bias.value);
            }
            self.prepared += 1;
            return;
        }
        if (self.observed[slot] != samples) return error.InvalidKvShape;
        if (self.plan.mode == .snapkv) return self.selectHistory(slot, source);
        var p = self.params();
        const fit_pairs = self.plan.mode != .fp8;
        p.formats = switch (self.plan.mode) {
            .snapkv => unreachable,
            .pairs => 1,
            .fp8 => 2,
            .auto => 3,
        };
        const half = if (fit_pairs) @as(usize, p.pairs) * p.heads * p.dim * 2 else 0;
        const errors = 4 * heldout * p.heads * p.groups;
        const members_bytes = if (fit_pairs) @as(usize, p.pairs) * p.heads * 8 else 0;
        var metrics: [4 * heldout * 24]f32 = undefined;
        var offsets: [17]u32 = undefined;
        var temp = try Buffer.allocWithPurpose(self.ctx, 2 * half + 2 * members_bytes + errors * 4, .command_workspace);
        defer temp.free(self.ctx);
        errdefer self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        p.keys = source.key.ptr;
        p.values = source.value.ptr;
        p.fit_k = temp.ptr;
        p.fit_v = temp.ptr + half;
        p.members = temp.ptr + 2 * half;
        p.risk = p.members + members_bytes;
        p.order = p.risk + members_bytes / 2;
        p.errors = p.order + members_bytes / 2;
        p.queries = self.queries.ptr + slot * samples * g.queryBytes();
        p.count = training;
        if (fit_pairs) {
            try self.launch(if (g == .grouped_f16_d256) .match_rows_f16_f32 else .match_rows_bf16, (p.pairs + 15) / 16, p.heads, 256, p);
            try self.launch(if (g == .grouped_f16_d256) .fit_pairs_f16_f32 else .fit_pairs_bf16, p.pairs, p.heads, 32, p);
            try self.launch(.rank_pair_mass_risk, p.heads, 1, 256, p);
        }
        p.start = training;
        try self.launch(if (g == .grouped_f16_d256) .validate_pairs_d256_f16_f32 else .validate_pairs_d128_bf16, p.heads * p.groups, heldout, 32, p);
        try region(p.errors, errors * 4).copyToHost(self.ctx, std.mem.sliceAsBytes(metrics[0..errors]));
        try self.ctx.synchronize();
        offsets[0] = 0;
        for (0..p.heads) |h| {
            var pair_ok = self.plan.mode != .fp8;
            var fp8_ok = self.plan.mode != .pairs;
            for (0..heldout) |i| for (0..p.groups) |q| {
                const err = metrics[4 * ((i * p.heads + h) * p.groups + q) ..][0..4];
                pair_ok = pair_ok and passes(err[0]) and passes(err[1]);
                fp8_ok = fp8_ok and passes(err[2]) and passes(err[3]);
            };
            self.accepted += @intFromBool(pair_ok);
            self.quantized += @intFromBool(!pair_ok and fp8_ok);
            offsets[p.heads + 1 + h] = if (pair_ok) 1 else if (fp8_ok) 2 else 0;
            const saved = if (pair_ok) p.pairs - p.pairs / 4 else if (fp8_ok) p.pairs else 0;
            offsets[h + 1] = offsets[h] + p.capacity - saved;
        }
        const stored = @as(usize, offsets[p.heads]) * p.dim * 2;
        const dest = &self.slots[slot];
        dest.kv = try Buffer.allocWithPurpose(self.ctx, 2 * stored, .kv_state);
        const meta = std.mem.sliceAsBytes(offsets[0 .. 2 * p.heads + 1]);
        dest.offsets = try Buffer.allocWithPurpose(self.ctx, meta.len, .kv_state);
        try dest.offsets.copyFromHost(self.ctx, meta);
        p.store_k = dest.kv.ptr;
        p.store_v = dest.kv.ptr + stored;
        p.offsets = dest.offsets.ptr;
        try self.launch(.pack_pair_cache_u16, p.prefix, p.heads, 128, p);
        try self.ctx.synchronize();
        _ = try temp.freeChecked(self.ctx);
        self.retained_bytes += dest.kv.allocation_bytes + dest.offsets.allocation_bytes;
        self.prepared += 1;
    }
    fn snapParams(self: *const Cache) SnapParams {
        const g = self.plan.geometry;
        return .{ .heads = g.heads(), .groups = g.groups(), .dim = g.dim(), .eligible = 2 * self.plan.pairs, .removed = self.plan.removed(), .prefix = self.plan.prefix };
    }
    pub fn snapPlanes(self: *const Cache, slot: usize) Planes {
        const b = self.slots[slot].kv;
        return .{ .key = region(b.ptr, b.len / 2), .value = region(b.ptr + b.len / 2, b.len / 2) };
    }
    fn selectHistory(self: *Cache, slot: u32, source: Planes) !void {
        var p = self.snapParams();
        const vote_bytes = @as(usize, p.eligible) * p.heads * 4;
        const prob_bytes = vote_bytes * p.groups * p.observations;
        var temp = try Buffer.allocWithPurpose(self.ctx, prob_bytes + 4 * vote_bytes, .command_workspace);
        defer temp.free(self.ctx);
        errdefer self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        p.probabilities = temp.ptr;
        p.votes = temp.ptr + prob_bytes;
        p.pooled = p.votes + vote_bytes;
        p.order = p.pooled + vote_bytes;
        p.selected = p.order + vote_bytes;
        p.keys = source.key.ptr;
        p.values = source.value.ptr;
        // Last 16 actual prefill queries. They follow the whole eligible interval.
        p.queries = self.queries.ptr + (slot * samples + samples - p.observations) * self.plan.geometry.queryBytes();
        try self.launch(if (self.plan.geometry == .grouped_f16_d256) .snap_observe_f16_f32 else .snap_observe_bf16, p.heads * p.groups, p.observations, 256, p);
        try self.launch(.snap_sum_votes, (p.eligible + 127) / 128, p.heads, 128, p);
        try self.launch(.snap_pool_votes, (p.eligible + 127) / 128, p.heads, 128, p);
        try self.launch(.snap_select, p.heads, 1, 256, p);
        self.slots[slot].kv = try Buffer.allocWithPurpose(self.ctx, @as(usize, self.plan.capacity - p.removed) * p.heads * p.dim * 4, .kv_state);
        const kv = self.snapPlanes(slot);
        p.store_k = kv.key.ptr;
        p.store_v = kv.value.ptr;
        try self.launch(.snap_pack, p.prefix - p.removed, p.heads, 128, p);
        try self.ctx.synchronize();
        _ = try temp.freeChecked(self.ctx);
        self.retained_bytes += self.slots[slot].kv.allocation_bytes;
        self.prepared += 1;
    }
    pub fn appendSnapPositioned(self: *Cache, slot: u32, k: u64, v: u64, pos: u64) !void {
        var p = self.snapParams();
        const kv = self.snapPlanes(slot);
        p.keys = k;
        p.values = v;
        p.store_k = kv.key.ptr;
        p.store_v = kv.value.ptr;
        p.logical_position = pos;
        p.compact_position = self.snapPosition();
        try self.launch(.snap_append_positioned, 1, p.heads, 128, p);
    }
    pub fn snapPosition(self: *const Cache) u64 {
        return self.workspace.ptr + 2 * self.plan.planeBytes();
    }
    /// Publish only after every visit has been fitted and all work is fenced.
    pub fn finish(self: *Cache) !bool {
        if (self.prepared != self.plan.geometry.slots()) return error.IncompleteKvWriteSet;
        _ = try self.queries.freeChecked(self.ctx);
        if (self.plan.probe != null) {
            _ = try self.probe_bias.freeChecked(self.ctx);
            return false;
        }
        const exact = self.plan.exactBytes();
        const scratch = if (self.plan.mode != .snapkv) 2 * self.plan.planeBytes() else if (self.plan.geometry == .grouped_f16_d256) 2 * self.plan.planeBytes() + 4 else 0;
        if (self.retained_bytes + scratch < exact) {
            if (scratch != 0) self.workspace = try Buffer.allocWithPurpose(self.ctx, scratch, .command_workspace);
            self.active = self.retained_bytes + self.workspace.allocation_bytes < exact;
        }
        if (self.plan.mode == .snapkv) std.log.info("snapkv {s}: evicted {d} of {d} prompt rows per head, exact global KV {d} bytes, retained including decode workspace {d} bytes", .{ @tagName(self.plan.geometry), if (self.active) self.plan.removed() else 0, self.plan.prefix, exact, if (self.active) self.retained_bytes + self.workspace.allocation_bytes else exact }) else std.log.info("attention-match {s}: {d} paired, {d} FP8 of {d} heads, exact global KV {d} bytes, retained including decode workspace {d} bytes", .{ @tagName(self.plan.geometry), self.accepted, self.quantized, self.plan.geometry.slots() * self.plan.geometry.heads(), exact, if (self.active) self.retained_bytes + self.workspace.allocation_bytes else exact });
        if (!self.active) {
            _ = try self.workspace.freeChecked(self.ctx);
            for (&self.slots) |*s| {
                _ = try s.kv.freeChecked(self.ctx);
                _ = try s.offsets.freeChecked(self.ctx);
            }
        }
        return self.active;
    }
    pub fn planes(self: *const Cache) Planes {
        const n = self.plan.planeBytes();
        return .{ .key = region(self.workspace.ptr, n), .value = region(self.workspace.ptr + n, n) };
    }
    fn bound(self: *Cache, slot: u32, kv: Planes, start: u32, position: u64) Params {
        const s = self.slots[slot];
        var p = self.params();
        p.store_k = s.kv.ptr;
        p.store_v = s.kv.ptr + s.kv.len / 2;
        p.offsets = s.offsets.ptr;
        p.keys = kv.key.ptr;
        p.values = kv.value.ptr;
        p.start = start;
        p.position = position;
        return p;
    }
    pub fn expand(self: *Cache, slot: u32, start: u32, position: u64) !void {
        try self.launch(.expand_pair_cache_u16, if (position != 0) self.plan.capacity else start, self.plan.geometry.heads(), 128, self.bound(slot, self.planes(), start, position));
    }
    pub fn append(self: *Cache, slot: u32, kv: Planes, start: u32, rows: u32, position: u64) !void {
        try self.launch(.append_pair_cache_u16, rows, self.plan.geometry.heads(), 128, self.bound(slot, kv, start, position));
    }
};

test "resident pair fitting protects the query horizon and accounts for the expansion workspace" {
    try std.testing.expect(Plan.init(.relative_bf16_d128, 1024, 2048, 1024) == null);
    try std.testing.expect(Plan.init(.relative_bf16_d128, 1300, 4096, 1024) == null);
    try std.testing.expect(Plan.init(.relative_bf16_d128, 4096, 8193, 1024) == null);
    const plan = Plan.init(.relative_bf16_d128, 4096, 4208, 1024).?;
    try std.testing.expect(protect + 2 * plan.pairs + samples + 1024 <= plan.prefix);
    try std.testing.expect(plan.extraBytes() > plan.exactBytes());
}

test "resident pair fitting returns admission capacity for either decode bank" {
    const plan = Plan.init(.relative_bf16_d128, 2048, 2112, 1024).?;
    const peak: memory.AdmissionAmounts = .{
        .host_scratch_bytes = 64,
        .backend_kv_bytes = plan.exactBytes() + 1024,
        .backend_scratch_bytes = plan.extraBytes() + 512,
    };
    const limits: memory.Limits = .{ .backend_limit_bytes = peak.backendTotalBytes() };
    for ([_]bool{ false, true }) |active| {
        var controller: memory.AdmissionController = .{};
        defer controller.deinit();
        var lease = try controller.tryAcquire(.gpu, limits, peak, false);
        defer lease.release();
        const cache: Cache = .{
            .ctx = undefined,
            .plan = plan,
            .active = active,
            .retained_bytes = plan.exactBytes() / 2,
            .workspace = .{ .allocation_bytes = if (active) 2 * plan.planeBytes() else 0 },
        };
        const decode_kv = if (active) cache.retained_bytes else plan.exactBytes();
        const refunded: memory.AdmissionAmounts = .{
            .backend_kv_bytes = plan.exactBytes() - decode_kv,
            .backend_scratch_bytes = plan.extraBytes() - cache.workspace.allocation_bytes,
        };
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.gpu, limits, refunded, false));
        try plan.retainDecodeLease(&lease, &cache);
        try std.testing.expectEqual(memory.AdmissionAmounts{
            .host_scratch_bytes = 64,
            .backend_kv_bytes = 1024 + decode_kv,
            .backend_scratch_bytes = 512 + cache.workspace.allocation_bytes,
        }, lease.amounts);
        var second = try controller.tryAcquire(.gpu, limits, refunded, false);
        defer second.release();
    }
}
