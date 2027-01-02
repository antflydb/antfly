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

//! Plan execution: a `ComputeBackend` that builds a graph instead of running.
//!
//! `PlanCompute` wraps a real backend. Architecture code calls it exactly as
//! it calls any backend, so an eager forward becomes a graph builder without
//! being rewritten (llama.cpp rebuilds its ggml graph the same way on every
//! decode). Each `ComputeBackend` call is one node, so fused operators stay
//! single nodes and kernel choice stays inside the backend.
//!
//! Calls that produce a tensor are deferred. A call the host needs an answer
//! from (a readback, a shape query, an operator with a non-tensor result)
//! ends the current *segment*: the pending nodes run, then the call runs.
//! Plans therefore cover exactly the stretches between host decisions.
//!
//! Before a segment runs, the executor rewrites its node sequence:
//!   - nodes whose result was freed unread are dropped (pure operators only);
//!   - a tensor is freed right after its last consumer, from trace lifetimes;
//!   - operator pairs with a fused backend entry (`fusion_rules`) run as the
//!     fused entry when the backend has one and accepts the operands.
//!
//! `begin(key)` names the forward (model and input shape). The first forward
//! under a key records its call sequence; later forwards are checked against
//! it call by call. While they match, optional operators (`!?CT`) reuse the
//! recorded outcome instead of ending the segment to find out. A mismatch
//! only turns the guide off for the rest of that forward.
//!
//! The wrapper is generated at comptime from `ComputeBackend.VTable`. An
//! entry is deferred, run eagerly, or reported unsupported by its signature
//! alone (`classify`); no operator is listed by hand except in the purity
//! and fusion tables in `traits.zig`.

const std = @import("std");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const ml_graph = @import("ml").graph;
const dispatch = @import("../graph/tensor_dispatch.zig");
const call_ir = @import("ml").graph.calls;
const traits = @import("traits.zig");
const memory = @import("memory.zig");
const arena_mod = @import("arena.zig");

const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const VTable = ComputeBackend.VTable;

/// One entry of the backend interface.
pub const Op = traits.Op;

/// The entry a plan is running on this thread, for a backend's diagnostics
/// (`runningOpName`).
threadlocal var running_op: ?Op = null;

/// The name of the plan entry being run now, or "none" outside one.
pub fn runningOpName() []const u8 {
    return if (running_op) |op| @tagName(op) else "none";
}

const op_count = @typeInfo(Op).@"enum".field_names.len;

const handle_magic: u64 = 0x504c414e_48444c45; // "PLANHDLE"

/// A tensor as architecture code sees it.
const Handle = struct {
    magic: u64 = handle_magic,
    id: u64,
    /// The backend tensor, once the producing node has run.
    inner: ?CT = null,
    /// Pending nodes that read this tensor.
    pending_uses: u32 = 0,
    /// The caller freed it while a pending node still produces or reads it.
    freed: bool = false,
    /// Produced by a node that has not run yet.
    pending: bool = false,
    /// Producer in the current segment, valid only while pending.
    producer: u32 = call_ir.external,
    port: u32 = 0,
    // Logical matrix dimensions carried across a segment split. Recomputed
    // from each invocation, never copied from the cached graph.
    matrix: [2]u32 = .{ 0, 0 },
    /// Owned by the caller of `adopt`; never freed here.
    external: bool = false,
    /// A shared weight lookup: one handle per name for the plan's lifetime.
    persistent: bool = false,
    /// `id` does not depend on when the handle was made.
    fixed_identity: bool = false,
};

const Node = struct {
    op: Op,
    args: *anyopaque,
    inputs: []*Handle,
    out: *Handle,
    /// Further results of an entry that returns a struct of tensors.
    extra: []*Handle = &.{},
    exec: *const fn (*PlanCompute, *Node) anyerror!void,
    /// Runs this node and `consumer` as one fused entry; false to decline.
    fuse: ?*const fn (*PlanCompute, *Node, *Node) anyerror!bool = null,
    pure: bool,
    consumer: u32 = call_ir.external,
    instruction: call_ir.Instruction = .fused_backend_call,
    done: bool = false,
    /// Part of a rewrite that runs at the rewrite's output node.
    absorbed: bool = false,
    /// The output node of a matched rewrite: the whole subgraph runs here.
    rewrite: ?*const Rewritten = null,
    /// Index in its segment.
    position: u32 = 0,
    /// Its call signature.
    sig: u64 = 0,
    /// Its signature took one of the forward's dynamic scalars: the call
    /// differs between runs under one key in that operand.
    steps: bool = false,
    /// Host data its signature holds by length only, hashed, and whether
    /// some was too long to hash: the call may then differ between runs.
    host_hash: u64 = 0,
    opaque_host: bool = false,
};

/// A backend's rewrite of a small subgraph into one of its entries: the
/// model writes plain operators and the backend picks its fused path, with
/// no backend check in architecture code.
///
/// `pattern` lists the subgraph's nodes so that every node comes after the
/// nodes feeding it, the output node last. Each edge says which tensor
/// operand of a node is another pattern node's result. Every result but the
/// output's must be read only along the pattern's edges; operands without
/// an edge are free (weights, or tensors computed elsewhere). The subgraph
/// runs where its output node would, so every free operand is ready.
pub const Rewrite = struct {
    name: []const u8,
    pattern: []const PatternNode,
    /// Run the matched subgraph. Null declines: the nodes run as recorded.
    apply: *const fn (match: *const Match) anyerror!?CT,
};

pub const PatternNode = struct {
    op: Op,
    inputs: []const PatternEdge = &.{},
    /// An intermediate node whose result is also read outside the pattern
    /// (or still held by the caller), after the output node in segment
    /// order. The rewrite's apply supplies it (`Match.exportResult`).
    exported: bool = false,
};

/// Tensor operand `operand` (counting only tensor operands, in parameter
/// order) is the result of pattern node `from`.
pub const PatternEdge = struct { from: u8, operand: u8 = 0 };

const Rewritten = struct {
    rule: *const Rewrite,
    /// In pattern order: `nodes[i]` matched `pattern[i]`.
    nodes: []*Node,
};

/// Stands for a pattern node's result in `Match.args`; never dereferenced.
pub const chain_value: CT = @ptrFromInt(0xc4a1_0000);

/// A matched subgraph, as a rewrite's `apply` sees it.
pub const Match = struct {
    plan: *PlanCompute,
    nodes: []const *Node,

    /// The wrapped backend, which runs the rewrite.
    pub fn backend(self: *const Match) ops.ComputeBackend {
        return self.plan.inner;
    }

    /// The result of exported pattern node `index`, which the rewrite
    /// computed alongside its output. Every exported node needs one when
    /// apply returns a result.
    pub fn exportResult(self: *const Match, index: usize, value: CT) void {
        self.nodes[index].out.inner = value;
    }

    /// The operands of pattern node `index` (which runs `op`) as the
    /// wrapped backend's tensors, with `chain_value` for other pattern
    /// nodes' results. Element 0 is the backend context.
    pub fn args(self: *const Match, comptime op: Op, index: usize) !Wrapper(op).Arguments {
        if (self.nodes[index].op != op) return error.PlanRewriteMismatch;
        const stored: *const Wrapper(op).Arguments = @ptrCast(@alignCast(self.nodes[index].args));
        return Wrapper(op).translate(self.plan, stored);
    }

    /// The backend's resident linear slot for a weight. A plan kept between
    /// requests (`plan.Cache`) remembers the slot each weight resolved to
    /// and its binding generation, and takes it again without asking while
    /// the generation is unchanged (`preparedSlotGeneration`): resolving a
    /// slot is a provider lookup that cost about 0.18 ms each on Metal,
    /// 36 times per BERT request. Timed under `Options.profile`
    /// (`Stats.slot_ns`).
    pub fn linearSlot(self: *const Match, request: *const ops.DecoderRuntimeEnsureLinearSlotRequest) !?usize {
        const start = if (self.plan.options.profile) monotonicNs() else 0;
        defer if (self.plan.options.profile) {
            self.plan.stats.slot_ns += monotonicNs() -| start;
        };
        const memo = self.plan.slotKey(1, request.weight, request.bias, .{ request.in_dim, request.out_dim, @intFromBool(request.prefer_dense_mirror), @backingInt(request.model_slot), request.preparation_scope });
        if (memo) |key| if (self.plan.rememberedSlot(1, key)) |slot| return slot;
        const slot = (try self.plan.inner.decoderRuntimeEnsureLinearSlot(request)) orelse return null;
        if (memo) |key| self.plan.rememberSlot(1, key, slot);
        return slot;
    }

    pub fn layerNormSlot(self: *const Match, request: *const ops.DecoderRuntimeEnsureLayerNormSlotRequest) !?usize {
        const start = if (self.plan.options.profile) monotonicNs() else 0;
        defer if (self.plan.options.profile) {
            self.plan.stats.slot_ns += monotonicNs() -| start;
        };
        const memo = self.plan.slotKey(2, request.weight, request.bias, .{ request.hidden_size, 0, 0, 0, 0 });
        if (memo) |key| if (self.plan.rememberedSlot(2, key)) |slot| return slot;
        const slot = (try self.plan.inner.decoderRuntimeEnsureLayerNormSlot(request)) orelse return null;
        if (memo) |key| self.plan.rememberSlot(2, key, slot);
        return slot;
    }
};

/// A slot a rewrite resolved (`Match.linearSlot`), valid while the backend
/// reports the same binding generation for it.
const RememberedSlot = struct { slot: usize, generation: u64 };

/// Slots one plan remembers; past this the plan stops remembering new ones.
const max_remembered_slots = 1024;

const CallRecord = struct {
    sig: u64,
    null_result: bool,
    /// Which of the call's plain scalars entered `sig` as dynamic slots
    /// (`PlanCompute.beginDynamic`): three bits for each of the first
    /// `max_slot_scalars`, 0 for its value and n for slot n - 1, under the
    /// count of dynamic scalars in the top four bits. A guided call takes
    /// its slots from here, so an operand that only happens to equal a
    /// dynamic value keeps its value.
    slots: u64 = 0,
};

const max_slot_scalars = 20;

/// Host data up to this long is hashed into the key of a frame that may be
/// relaunched; a call with more keeps its segment out of one.
const max_host_hash_bytes = 1 << 16;

/// A relaunchable frame whose host data changed this often under one place
/// in its forward is recorded each time instead.
const max_static_key_changes = 3;
/// Compiled segment schedules a plan keeps, one per segment ordinal modulo
/// this. A GLiNER 2.5 step has about 500 segments; at 64 its ordinals shared
/// slots and it compiled about 60 schedules a step.
const max_schedules = 1024;

const StaticKey = struct { last: u64, changes: u8 = 0 };

/// Recorded call sequences shared by every plan over one model, so plans
/// made or rebound per request (`plan.Cache`) are guided by what earlier
/// requests recorded. A plan takes its own copy of a sequence when its
/// forward begins, so a replaced, forgotten or evicted sequence is freed at
/// once. At most `max_plans` sequences are kept; the least recently used
/// goes first. Each forward key is one input shape, so a model serving many
/// shapes keeps the latest ones, not all of them.
/// The row extent of a forward, for what its optional entries learn
/// (`PlanCompute.band`): an entry that declines at a prefill chunk's rows
/// (Metal's triple norm at 896 rows) can answer at a decode step's one, so
/// outcomes learned in one band predict only that band.
pub const RowBand = enum(u2) {
    /// One row: a decode step.
    one,
    /// 2 to 32 rows: speculative verifies and batched rows.
    few,
    /// More rows, or a forward that declares none: prompt chunks, encoders.
    many,

    pub fn of(rows: usize) RowBand {
        return if (rows <= 1) .one else if (rows <= 32) .few else .many;
    }
};

pub const Guides = struct {
    allocator: std.mem.Allocator,
    lock: std.atomic.Mutex = .unlocked,
    plans: std.AutoHashMapUnmanaged(u64, Recorded) = .empty,
    /// Bumped by every lookup and store; orders `Recorded.last_use`.
    clock: u64 = 0,
    max_plans: usize = default_max_plans,
    /// Sequences dropped to stay within `max_plans`.
    evictions: u64 = 0,
    // Immutable, pointer-free schedules can be shared even while a plan
    // is running. A topology miss stays local once the cache fills.
    schedules: std.AutoHashMapUnmanaged(u64, call_ir.Schedule) = .empty,
    /// What each optional entry has answered at any shape, in any plan of
    /// the model (`EntryOutcome`), for plans that opt in with
    /// `Options.share_entry_outcomes`.
    /// Kept per row band (`RowBand`): a prefill chunk's decline does not
    /// stop a decode step's prediction.
    entry_outcomes: [entry_count * row_band_count]std.atomic.Value(u8) = @splat(.init(@backingInt(EntryOutcome.unknown))),

    pub const default_max_plans = 64;
    const entry_count = @typeInfo(Op).@"enum".field_names.len;
    const row_band_count = @typeInfo(RowBand).@"enum".field_names.len;

    /// `unknown` until the entry is first asked; `answered` while every ask
    /// at every shape answered; `declined` once one declined. An entry that
    /// declined is asked again at each new shape.
    pub const EntryOutcome = enum(u8) { unknown, answered, declined };

    pub fn entryOutcome(self: *const Guides, op: Op, band: RowBand) EntryOutcome {
        return @fromBackingInt(@intCast(self.entry_outcomes[outcomeSlot(op, band)].load(.monotonic)));
    }

    fn outcomeSlot(op: Op, band: RowBand) usize {
        return @as(usize, @backingInt(op)) * row_band_count + @backingInt(band);
    }

    /// Record one ask of `op` by a forward of `band`. A decline is final; an
    /// answer only sets an entry that has never declined.
    pub fn noteEntry(self: *Guides, op: Op, band: RowBand, declined: bool) void {
        const slot = &self.entry_outcomes[outcomeSlot(op, band)];
        if (declined) {
            slot.store(@backingInt(EntryOutcome.declined), .monotonic);
            return;
        }
        _ = slot.cmpxchgStrong(@backingInt(EntryOutcome.unknown), @backingInt(EntryOutcome.answered), .monotonic, .monotonic);
    }

    const Recorded = struct { records: []CallRecord, last_use: u64 };

    /// A copy of the schedule shared under `id`, when it matches `source`.
    fn matching(self: *Guides, id: u64, source: anytype, allocator: std.mem.Allocator) !?call_ir.Schedule {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const saved = self.schedules.get(id) orelse return null;
        if (!saved.matches(source)) return null;
        return try saved.clone(allocator);
    }

    /// Share `schedule` under `id`. One that no longer matches what plans
    /// record there (an unguided first forward splits segments where guided
    /// ones do not) is replaced, so later plans reuse the current topology.
    fn remember(self: *Guides, id: u64, schedule: call_ir.Schedule) !void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.schedules.getPtr(id)) |old| {
            const copy = try schedule.clone(self.allocator);
            old.deinit(self.allocator);
            old.* = copy;
            return;
        }
        if (self.schedules.count() >= max_schedules) return;
        try self.schedules.ensureUnusedCapacity(self.allocator, 1);
        const copy = try schedule.clone(self.allocator);
        self.schedules.putAssumeCapacity(id, copy);
    }

    pub fn init(allocator: std.mem.Allocator) Guides {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *Guides) void {
        var it = self.plans.valueIterator();
        while (it.next()) |recorded| self.allocator.free(recorded.records);
        self.plans.deinit(self.allocator);
        var compiled = self.schedules.valueIterator();
        while (compiled.next()) |schedule| schedule.deinit(self.allocator);
        self.schedules.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn count(self: *Guides) usize {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.plans.count();
    }

    /// Bytes of recorded sequences and shared schedules.
    pub fn bytes(self: *Guides) usize {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        var total: usize = 0;
        var it = self.plans.valueIterator();
        while (it.next()) |recorded| total += recorded.records.len * @sizeOf(CallRecord);
        var compiled = self.schedules.valueIterator();
        while (compiled.next()) |schedule| total += scheduleBytes(schedule.*);
        return total;
    }

    /// Copy the sequence recorded under `key` into `out`, replacing what
    /// it held. False when there is none.
    fn copyInto(self: *Guides, key: u64, allocator: std.mem.Allocator, out: *std.ArrayList(CallRecord)) !bool {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const recorded = self.plans.getPtr(key) orelse return false;
        self.clock += 1;
        recorded.last_use = self.clock;
        out.clearRetainingCapacity();
        try out.appendSlice(allocator, recorded.records);
        return true;
    }

    fn put(self: *Guides, key: u64, records: []const CallRecord) !void {
        const copy = try self.allocator.dupe(CallRecord, records);
        errdefer self.allocator.free(copy);
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.clock += 1;
        const entry = try self.plans.getOrPut(self.allocator, key);
        if (entry.found_existing) self.allocator.free(entry.value_ptr.records);
        entry.value_ptr.* = .{ .records = copy, .last_use = self.clock };
        while (self.plans.count() > @max(self.max_plans, 1)) {
            var oldest: ?u64 = null;
            var oldest_use: u64 = std.math.maxInt(u64);
            var it = self.plans.iterator();
            while (it.next()) |candidate| if (candidate.value_ptr.last_use < oldest_use) {
                oldest_use = candidate.value_ptr.last_use;
                oldest = candidate.key_ptr.*;
            };
            const evicted = self.plans.fetchRemove(oldest.?).?;
            self.allocator.free(evicted.value.records);
            self.evictions += 1;
        }
    }

    fn forget(self: *Guides, key: u64) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const old = self.plans.fetchRemove(key) orelse return;
        self.allocator.free(old.value.records);
    }
};

fn scheduleBytes(schedule: call_ir.Schedule) usize {
    return schedule.entries.len * @sizeOf(@typeInfo(@TypeOf(schedule.entries)).pointer.child) +
        schedule.edges.len * @sizeOf(@typeInfo(@TypeOf(schedule.edges)).pointer.child);
}

pub const Stats = struct {
    forwards: u64 = 0,
    /// Forwards that matched their recorded call sequence to the end.
    guided_forwards: u64 = 0,
    divergences: u64 = 0,
    segments: u64 = 0,
    ir_compilations: u64 = 0,
    ir_reuses: u64 = 0,
    ir_tensor_calls: u64 = 0,
    ir_backend_calls: u64 = 0,
    ir_group_calls: u64 = 0,
    /// Calls deferred into segments.
    nodes: u64 = 0,
    /// Calls that ended a segment and ran immediately.
    eager_calls: u64 = 0,
    /// Optional operators answered from the recorded outcome.
    predicted_null: u64 = 0,
    /// Optional entries deferred on the model's record at other shapes
    /// (`Options.share_entry_outcomes`).
    shared_answers: u64 = 0,
    dead_nodes: u64 = 0,
    fused_nodes: u64 = 0,
    /// Nodes run inside a backend rewrite, and rewrites that declined.
    rewritten_nodes: u64 = 0,
    declined_rewrites: u64 = 0,
    /// Segments submitted as one backend command frame.
    frames: u64 = 0,
    /// Segments whose frame failed to record or submit; they run unframed.
    declined_frames: u64 = 0,
    /// Segments run by relaunching their recorded frame, without calls.
    relaunched: u64 = 0,
    /// Segments whose host data kept changing between forwards: they stopped
    /// being offered for relaunch.
    unstable_frames: u64 = 0,
    /// Forwards that started from an imported plan.
    imported_plans: u64 = 0,
    /// Tensors freed before the segment's last node ran.
    early_frees: u64 = 0,
    /// Sizes below come from the last recorded forward, in bytes of F32.
    /// Zero when the backend cannot report tensor shapes.
    measured_values: u64 = 0,
    peak_live_bytes: u64 = 0,
    arena_bytes: u64 = 0,
    total_bytes: u64 = 0,
    /// Host time by stage with `Options.profile`, in ns: whole forwards
    /// (`begin` to `end`), flushes, segment compilation or validation,
    /// rewrite matching, rewrites' backend calls and frame submission.
    forward_ns: u64 = 0,
    flush_ns: u64 = 0,
    prepare_ns: u64 = 0,
    match_ns: u64 = 0,
    rewrite_ns: u64 = 0,
    /// Of `rewrite_ns`, resolving resident slots (`Match.linearSlot`).
    slot_ns: u64 = 0,
    submit_ns: u64 = 0,
    /// Recording deferred calls (signature, guide check, operand copies),
    /// running nodes (backend calls included), and freeing their tensors
    /// on the wrapped backend.
    record_ns: u64 = 0,
    /// Host time of calls run at once (`eager`): translating operands and
    /// wrapping the result, without the flush before it and the backend call.
    eager_ns: u64 = 0,
    exec_ns: u64 = 0,
    free_ns: u64 = 0,
    /// Relaunching recorded frames, and opening frames to record.
    relaunch_ns: u64 = 0,
    frame_begin_ns: u64 = 0,
    /// A flush before its first node runs (frame keys, the relaunch
    /// check, uploads hoisted out of the frame), and the bookkeeping after
    /// each node (results produced, inputs released, scratch reset).
    pre_ns: u64 = 0,
    post_ns: u64 = 0,
    /// Forward replay (`PlanCompute.replay`): replay programs recorded,
    /// forwards replayed whole without running their calls, and replays
    /// that fell back to the guided forward (a frame refused or evicted, a
    /// stale pin, the arena ending elsewhere); their program is dropped.
    replay_programs: u64 = 0,
    replays: u64 = 0,
    replay_misses: u64 = 0,
    /// Guided forwards offered for recording that kept no program, and the
    /// last reason (`replay_refusal`).
    replay_refused: u64 = 0,
};

/// A forward replay program: what a verified forward did, frame by frame,
/// so that the next forward with the same key and host data relaunches the
/// recorded frames in order without running a call (`PlanCompute.replay`).
const ReplayProgram = struct {
    arena: std.heap.ArenaAllocator,
    /// The backend instance whose frames and pins it names.
    inner: *anyopaque,
    generation: u64,
    inputs: []const InputFacts,
    frames: []const Frame,
    steps: []const Step,
    outputs: u32,
    result: u32,
    /// The device arena's position when the recorded forward ended.
    end_state: ?u64,
    /// Tokens of the model constants the frames read (`pin_input`).
    pins: []const u64,
    used: u64 = 0,

    const InputFacts = struct { dtype: @import("../backends/tensor.zig").DType, shape: []const i64 };
    /// Where a frame input comes from: a replay input, a model constant
    /// held by the backend, or an earlier frame's result (numbered across
    /// the program).
    const Binding = union(enum) { input: u32, pin: u64, output: u32 };
    const Frame = struct { key: u64, bindings: []const Binding, dying: []const bool, staged: []const bool, first_output: u32, outputs: u32 };
    /// Relaunch frame `frame`, or free result `free`: frees run where the
    /// recorded forward freed them, so the arena sees one release order.
    const Step = union(enum) { frame: u32, free: u32 };
};

/// The program being recorded by a guided forward (`PlanCompute.replay`).
const ReplayRecorder = struct {
    arena: std.heap.ArenaAllocator,
    frames: std.ArrayList(ReplayProgram.Frame) = .empty,
    steps: std.ArrayList(ReplayProgram.Step) = .empty,
    /// Live frame results by their tensor's address.
    outputs: std.AutoHashMapUnmanaged(usize, u32) = .empty,
    output_count: u32 = 0,
    pins: std.AutoHashMapUnmanaged(usize, u64) = .empty,
    pin_order: std.ArrayList(u64) = .empty,
    end_state: ?u64 = null,
    complete: bool = false,
};

/// What the next forward replays with (`PlanCompute.setReplayInputs`).
const ReplayRequest = struct { key: u64, inputs: []const CT };

const max_replay_programs = 8;

/// What a backend adds to the generic call-by-call replay. A CUDA graph
/// capture, a Metal frame or a WebGPU command batch brackets a segment here;
/// `allow_fusion` is the backend's say over the shared fusion rules.
pub const Executor = struct {
    ctx: ?*anyopaque = null,
    /// Called before the first live node of a segment runs.
    begin_segment: ?*const fn (ctx: ?*anyopaque, live_nodes: usize) anyerror!void = null,
    /// Called after the last node, also when a node failed.
    end_segment: ?*const fn (ctx: ?*anyopaque) void = null,
    allow_fusion: ?*const fn (ctx: ?*anyopaque, first: Op, second: Op) bool = null,
};

/// Time spent in one backend entry, summed over the plan's lifetime.
pub const OpProfile = struct { op: Op, calls: u64, ns: u64 };

/// What architecture code sees of the wrapped backend's `VTable.regions`
/// (`Options.regions`).
pub const RegionPolicy = enum { hidden, fallback };

pub const Options = struct {
    /// Semantic graph capture binds host inputs by slice identity. Dispatch
    /// calls borrowing host data before a segment can copy that operand.
    preserve_host_identity: bool = false,
    executor: Executor = .{},
    /// Submit each segment as one command frame of the wrapped backend
    /// (`regions.commands`: Metal frames, WebGPU command batches). Ignored
    /// when the backend has no frames, one is already open, or `executor`
    /// brackets segments itself.
    frames: bool = false,
    /// A borrowed attention call (`segmentAttention`, its grouped form) runs
    /// inside the open command frame instead of ending it: the segment
    /// before it is handed to the device without a wait and the segment
    /// after it continues the frame, which is submitted at the next host
    /// read or the forward's end. Off, every borrowed call costs a submit,
    /// a wait and an idle device while the next segment is encoded (ten
    /// frames a Decider forward). Only with `frames`, for backends whose
    /// frames batch submissions (Metal).
    carry_frames: bool = false,
    /// `evalTensor` neither ends the pending segment nor reaches the
    /// backend: a forward's per-layer materialization hint (the eager
    /// prefill bounds its lazy graph with it) would otherwise submit and
    /// wait once per layer. The plan's own segments order the device work
    /// and every host read still flushes.
    absorb_eval_tensor: bool = false,
    /// A Metal frame lets single rows and short row counts take the
    /// parallel row kernels (`decoderRuntimeSetParallelRowKernels`). An
    /// encoder whose eager forward runs without them turns this off, so its
    /// planned rows keep the eager kernels' bits.
    parallel_row_kernels: bool = true,
    /// The allocator arena the wrapped backend was built on, if any. Each
    /// forward's allocations are recorded once, then served from the
    /// planned arena (`arena.zig`).
    arena: ?*arena_mod.Arena = null,
    /// Time every node per entry (`profile`). Device backends report the
    /// time to encode a command, not to run it, unless each node is read.
    profile: bool = false,
    /// Keep a text listing of every segment of the last forward (`listing`).
    capture_listing: bool = false,
    /// Apply `traits.fusion_rules` and `rewrites`.
    fuse: bool = true,
    /// The backend's rewrites, tried before the shared fusion rules
    /// (`rewrites.forBackend`).
    rewrites: []const Rewrite = &.{},
    /// Recorded plans shared with other plans over the same model; the
    /// plan keeps its own when null.
    guides: ?*Guides = null,
    /// Take tensors of the wrapped backend as operands, as `adopt` would
    /// (long-lived caches, weights a model made before the plan). Off by
    /// default: then a tensor that is not the plan's is an error, which
    /// also catches tensors of a destroyed plan.
    adopt_foreign: bool = false,
    /// With `adopt_foreign`: name each adopted tensor by the order the
    /// forward first reads it, not by its address. A forward that takes new
    /// tensors of the wrapped backend every request (its input rows, weights
    /// a request loads) then reads the same calls each time, so one recorded
    /// plan guides them all and its frames can relaunch.
    foreign_by_order: bool = false,
    /// Name a plan tensor made by an earlier forward by the order this
    /// forward first reads it, not by its id. A training step replaces its
    /// weights, moments and accumulators every step; by id each step's calls
    /// differ from the last and no recording guides them. Segments of such
    /// a plan never relaunch (two forwards may read different tensors under
    /// one name).
    earlier_by_order: bool = false,
    /// Defer an optional entry nothing has answered yet as if it will answer
    /// (instead of ending the segment to ask it), and plan the device memory
    /// of a key's first forward. The first forward then makes the calls and
    /// allocations a guided one makes, so it records both the plan and the
    /// planned memory, and the key's second forward replays them. An entry
    /// that declines surfaces as `error.PlanDiverged` and is asked from then
    /// on, so a caller retries the forward once. For forwards whose optional
    /// entries the backend takes (shapes that never repeat, such as prompt
    /// chunks, then pay one recording instead of two).
    assume_optional_answers: bool = false,
    /// With `guides`: an optional entry nothing has answered at these exact
    /// operands is expected to answer when it has answered at every shape
    /// any plan of the model asked it (`Guides.entryOutcome`), so a forward
    /// at a new shape defers it instead of ending its segment to ask. A
    /// wrong guess surfaces as `error.PlanDiverged`, the entry is asked from
    /// then on, and the caller retries the forward once (`root.runCached`
    /// does). Off for callers that cannot retry.
    share_entry_outcomes: bool = false,
    /// What architecture code sees of the wrapped backend's
    /// `VTable.regions`. `hidden`: nothing, so it takes its generic
    /// fallbacks (for models converted to plans). `fallback`: the regions
    /// the backend has, each of which marks the forward unsupported, so an
    /// architecture that relies on one runs eagerly with its fast path
    /// instead of silently losing it under the plan.
    regions: RegionPolicy = .hidden,
    /// Drop pure nodes whose result is never read.
    eliminate_dead: bool = true,
    /// Keep `persistent` entries' results bound while the plan is idle in a
    /// cache, for the next request on the same backend instance. Only for a
    /// cache whose owner frees it before that backend goes (a model's own
    /// cache); a plan rebound to another instance frees them on the old one.
    keep_persistent: bool = false,
    /// A guided forward runs its pending calls every this many nodes
    /// instead of only where the host needs an answer, so the device starts
    /// while the host is still recording the rest. 0 waits for the end of
    /// each segment.
    segment_nodes: usize = 0,
    /// Place the forward's device allocations in the backend's planned
    /// arena (`regions.plan_segment.begin_forward`), which recorded segments
    /// need. A forward whose segments run unframed can turn it off, so its
    /// activations go back to the backend's own allocator after it instead
    /// of staying in an arena sized to its peak.
    device_arena: bool = true,
    /// Ask every optional entry when it is called instead of deferring it on
    /// a recorded or learned answer. For callers that cannot rerun a forward
    /// and whose optional entries answer by tensor state, not shape: a
    /// consume entry (`softmaxConsume`) that answered at a shape in one
    /// forward may decline in the next, and the wrong guess surfaced as
    /// `PlanDiverged` inside Laya's interpreter, which took its fallback and
    /// later read the never-produced result.
    ask_optional: bool = false,
    /// With `frames`: open each segment's frame as the wrapped backend's
    /// resident training batch (`residentTrainingBeginBatch`, committed with
    /// `residentTrainingEndBatch`) instead of a command frame with a shared
    /// compute scope. A training step's resident entries refuse any frame
    /// they do not own; inside their own batch they run, so a step recorded
    /// on Metal encodes its forward and backward into one frame each.
    resident_batch_frames: bool = false,
};

const plan_magic = "ANTPLAN\x00";
const plan_version: u32 = 2;
const plan_header_len = 32;
const plan_record_len = 17;

/// Names and order of the backend entries: call signatures are seeded with
/// an entry's index, so a plan is only valid for the interface it was
/// recorded against.
const interface_hash: u64 = blk: {
    @setEvalBranchQuota(200_000);
    var hasher = std.hash.Wyhash.init(plan_version);
    for (@typeInfo(Op).@"enum".field_names) |field_name| {
        hasher.update(field_name);
        hasher.update(&.{0});
    }
    break :blk hasher.final();
};

fn monotonicNs() u64 {
    return @import("antfly_platform").time.monotonicNs();
}

pub const Error = error{
    OutOfMemory,
    /// The forward used a backend entry the plan layer cannot represent.
    /// Run the model on the wrapped backend directly.
    PlanUnsupportedOp,
    /// An optional operator answered differently than its recorded outcome.
    /// The recorded plan is dropped; rerun the forward.
    PlanDiverged,
    /// A tensor that did not come from this plan backend, or one whose
    /// producing node failed.
    PlanForeignTensor,
    PlanValueUnavailable,
    /// Bytes that are not an exported plan.
    PlanFormat,
    /// A plan exported against a different `ComputeBackend` interface.
    PlanInterfaceChanged,
};

/// Values one forward can stage into token slots (`PlanCompute.stageToken`):
/// a speculative round's choices and drafts.
pub const max_token_stages = 2 * 17;

const TokenStage = struct { handle: *Handle, slot: usize, staged: bool = false };

pub const PlanCompute = struct {
    allocator: std.mem.Allocator,
    inner: ComputeBackend,
    vtable: VTable,
    options: Options,
    stats: Stats = .{},
    /// Name of the first unsupported entry a forward reached.
    unsupported: ?[]const u8 = null,
    /// Optional-entry outcomes a forward guessed wrong, over this plan's
    /// life. Each is asked from then on, so a rerun after one cannot repeat
    /// it (`root.runCached` reruns while forwards keep teaching).
    mispredictions: usize = 0,

    next_id: u64 = 1,
    epoch_base: u64 = 1,
    nodes: std.ArrayList(*Node) = .empty,
    /// Freed handles kept for reuse (`destroyHandle`).
    spare_handles: std.ArrayList(*Handle) = .empty,
    /// Pending nodes recorded before the current forward began
    /// (`abandon` runs them rather than discarding them).
    forward_nodes_start: usize = 0,
    /// This forward's read order of tensors earlier forwards made
    /// (`Options.earlier_by_order`), by handle id.
    earlier_order: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    /// Owns pending nodes and their argument copies; reset per segment.
    arena: std.heap.ArenaAllocator,
    scratch: std.heap.ArenaAllocator,
    /// Realized tensors freed by the caller while pending nodes read them.
    deferred_error: ?anyerror = null,

    key: ?u64 = null,
    trace: std.ArrayList(CallRecord) = .empty,
    guide: ?[]const CallRecord = null,
    guide_ok: bool = false,
    /// This plan's copy of a shared recorded sequence (`Guides.copyInto`).
    guide_copy: std.ArrayList(CallRecord) = .empty,
    plans: std.AutoHashMapUnmanaged(u64, []CallRecord) = .empty,
    /// The forward's next segment, counted from `begin`.
    segment_ordinal: u32 = 0,
    // At most one topology per segment position. Rebinding never relies
    // on a guide hash or retains a device address.
    schedules: std.ArrayList(?call_ir.Schedule) = .empty,
    /// Frame attempts failed in a row per segment (forward key and ordinal).
    /// A recording can fail where the next would not (a cold allocation
    /// cache under CUDA capture, a decode step that opens a KV page); after
    /// `max_frame_attempts` in a row the segment runs without a frame for
    /// good.
    no_frame: std.AutoHashMapUnmanaged(u64, u8) = .empty,
    /// Segments whose frame just failed: the rerun runs each without a
    /// frame once, so what the frame could not hold happens outside one.
    skip_frame: std.AutoHashMapUnmanaged(u64, void) = .empty,
    /// The last relaunchable frame key of each segment, and how often it
    /// changed (`staticKey`).
    static_keys: std.AutoHashMapUnmanaged(u64, StaticKey) = .empty,
    /// The call that last kept a segment from being offered for relaunch.
    relaunch_blocked: ?Op = null,
    /// How many `ANTFLY_INFERENCE_PLAN_STATS=1` diagnostics `segmentStatic`
    /// has printed for a segment declined before its node loop (no guide,
    /// an unguided/diverged forward, or too few live nodes): capped so a
    /// long decode does not flood the log.
    relaunch_diag_logged: u8 = 0,
    /// Set by `guard` the instant a guide stops matching, under
    /// `ANTFLY_INFERENCE_PLAN_STATS=1`; the call site logs the op and args
    /// and clears it. False (and untouched) whenever that env var is unset,
    /// so a normal run pays only the one bool check per call.
    diverge_pending: bool = false,
    diverge_at: usize = 0,
    diverge_sig_expected: u64 = 0,
    diverge_sig_got: u64 = 0,
    /// A frame was declined since `takeFrameDeclined` last asked.
    frame_declined: bool = false,
    /// The call and error behind the last declined frame, for the stats line.
    declined_op: ?Op = null,
    declined_error: ?anyerror = null,
    /// Scalars of this forward that change under its key (`beginDynamic`).
    dynamic: [4 * 3]u64 = undefined,
    dynamic_len: u8 = 0,
    /// A batched step's dynamic scalars per lane (`beginStepLanes`): lane
    /// `l`'s are `dynamic[l * lane_stride ..][0..lane_stride]`. 0 otherwise.
    lane_stride: u8 = 0,
    /// The lane of the call being hashed (its request's `lane` field).
    sig_lane: u8 = 0,
    /// The forward is a decode step (`beginStep`).
    step: ?ops.ComputeBackend.PlanStep = null,
    /// Entries the backend runs from device scalars in a step's frame
    /// (`PlanSegmentRegion.step_ops`).
    step_ops: std.EnumSet(Op) = .empty,
    /// Of the signature being hashed: it took a dynamic scalar, the host
    /// data it holds by length (`noteHostData`), the plain scalars seen so
    /// far, and their slots (`CallRecord.slots`).
    sig_steps: bool = false,
    sig_opaque: bool = false,
    sig_host: u64 = 0,
    sig_scalars: u8 = 0,
    sig_slots: u64 = 0,
    /// Host slices are the forward's input (`beginDynamic`): they enter
    /// signatures by length.
    host_inputs: bool = false,
    /// `ANTFLY_INFERENCE_PLAN_STEP_MATCH=any`: any integer operand equal to
    /// a dynamic scalar takes its slot, declared or not, and each
    /// undeclared one that did is logged once. A diagnostic for finding the
    /// operands a new entry must declare; not a supported mode.
    match_undeclared: bool = false,
    undeclared_seen: [32]u64 = @splat(0),
    /// Wrapped-backend tensors taken as operands (`adopt_foreign`), by
    /// address; never freed by the plan.
    foreign: std.AutoHashMapUnmanaged(usize, *Handle) = .empty,
    /// Roles `nameForeign` gave wrapped-backend tensors, by address: such a
    /// tensor, taken as an operand, is named by its role, not its address.
    foreign_roles: std.AutoHashMapUnmanaged(usize, u64) = .empty,
    /// Nodes of the rewrite being applied: their intermediates translate to
    /// `chain_value`.
    rewrite_chain: []const *Node = &.{},
    /// False while the backend records this forward's device allocations
    /// (`regions.plan_segment.begin_forward`): its segments run unframed.
    frames_ready: bool = true,
    /// What the backend's device arena keys this plan's forwards by besides
    /// their own key (`setArenaScope`): 0 for the forward key alone.
    arena_scope: u64 = 0,
    /// The backend's temporaries scope (`plan_segment.begin_temporaries`)
    /// is open for the current forward.
    temporaries_open: bool = false,
    /// The open frame is the backend's `regions.plan_segment`.
    segment_submission: bool = false,
    /// The open frame is the backend's resident training batch
    /// (`Options.resident_batch_frames`).
    resident_frame: bool = false,
    /// The open command frame holds a compute scope for its whole length.
    frame_scope: bool = false,
    /// The forward's own calls take the parallel row kernels its frames
    /// take (`Options.parallel_row_kernels` with `Options.frames`), so a
    /// forward still being recorded runs the kernels its replays run.
    forward_parallel_rows: bool = false,
    /// A command frame left open across a borrowed call (`carry_frames`):
    /// the next segment continues it.
    carried_frame: bool = false,
    /// The segment being flushed ends before a borrowed call.
    flush_for_borrowed: bool = false,
    /// Calls between handing a command frame's encoded part to the device
    /// (`streamInterval`); null until first asked.
    stream_interval: ?usize = null,
    /// Profiling: where the current flush's preparation ended.
    pre_end: u64 = 0,
    /// The value the call ending this segment reads to the host.
    readback: ?*Handle = null,
    /// Frames submit without waiting; each waits for its predecessor first
    /// (`setPipelined`). One frame runs while the host encodes the next.
    pipelined: bool = false,
    /// The one-value result the frame that computes it copies into a mapped
    /// token slot (`stageToken`).
    /// One-value results the frames that compute them copy into mapped token
    /// slots (`stageToken`): a greedy step's token, or a speculative round's
    /// choices and drafts.
    token_stages: [max_token_stages]TokenStage = undefined,
    token_stage_len: usize = 0,
    /// What optional entries answered, by operator and plain operands, so
    /// an unguided forward need not end a segment to ask again.
    outcomes: std.AutoHashMapUnmanaged(u64, Outcome) = .empty,
    /// The current forward's row band: what its optional entries learn and
    /// predict (`outcomeKey`). `begin` sets `many`; the step and dynamic
    /// forms derive it from their extent; `setBand` overrides.
    band: RowBand = .many,

    opaque_by_op: [op_count]u64 = @splat(0),
    eager_by_op: [op_count]u64 = @splat(0),
    /// What ended the pending segment (`ANTFLY_INFERENCE_PLAN_TRACE_SEGMENTS`).
    flush_cause: []const u8 = "?",
    trace_segments_forward: ?u64 = null,
    profile_calls: [op_count]u64 = @splat(0),
    profile_ns: [op_count]u64 = @splat(0),
    /// `ANTFLY_INFERENCE_PLAN_PROFILE_SYNC=1` with profiling (`noteProfile`).
    sync_profile: bool = false,
    forward_start: u64 = 0,

    /// Resident slots rewrites resolved, by weight names and dimensions
    /// (`Match.linearSlot`). They name no tensor, so they outlive `unbind`.
    remembered_slots: std.AutoHashMapUnmanaged(u64, RememberedSlot) = .empty,

    /// `getWeight` results by name hash. The wrapped backend shares and
    /// owns these, so a lookup is not a node and never ends a segment.
    weights: std.AutoHashMapUnmanaged(u64, *Handle) = .empty,

    lifetimes: memory.Recorder = .{},
    listing_text: std.ArrayList(u8) = .empty,

    /// Forward replay programs by `replayKey` (`replay`), the program the
    /// current forward records, the inputs the next forward is given
    /// (`setReplayInputs`), and why the last recording kept no program.
    replay_programs: std.AutoHashMapUnmanaged(u64, *ReplayProgram) = .empty,
    replay_recorder: ?*ReplayRecorder = null,
    replay_request: ?ReplayRequest = null,
    replay_refusal: []const u8 = "",
    replay_clock: u64 = 0,
    /// Bound to a request's backend (checked out, not yet unbound): only
    /// then may the plan call into `inner` to drop a program's pins.
    bound: bool = true,

    pub fn create(allocator: std.mem.Allocator, inner: ComputeBackend, options: Options) !*PlanCompute {
        const self = try allocator.create(PlanCompute);
        self.* = .{
            .allocator = allocator,
            .inner = inner,
            .vtable = buildVTable(inner.vtable),
            .options = options,
            .arena = std.heap.ArenaAllocator.init(allocator),
            .scratch = std.heap.ArenaAllocator.init(allocator),
        };
        if (options.regions == .fallback) self.vtable.regions = fallbackRegions(&inner.vtable.regions);
        self.sync_profile = options.profile and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_PLAN_PROFILE_SYNC", false);
        for (inner.vtable.regions.plan_segment.step_ops) |name| {
            if (std.meta.stringToEnum(Op, name)) |op| self.step_ops.insert(op);
        }
        return self;
    }

    /// The forward used an entry the plan cannot represent (a backend entry
    /// or, with `Options.regions = .fallback`, a region): its result must
    /// come from the wrapped backend instead.
    pub fn usedUnsupported(self: *const PlanCompute) ?[]const u8 {
        return self.unsupported;
    }

    pub fn destroy(self: *PlanCompute) void {
        const allocator = self.allocator;
        self.abandon();
        self.dropReplayRecorder();
        self.dropReplayPrograms();
        self.replay_programs.deinit(allocator);
        var it = self.plans.valueIterator();
        while (it.next()) |trace| allocator.free(trace.*);
        self.plans.deinit(allocator);
        for (self.schedules.items) |*item| if (item.*) |*schedule| schedule.deinit(allocator);
        self.schedules.deinit(allocator);
        self.no_frame.deinit(allocator);
        self.skip_frame.deinit(allocator);
        self.static_keys.deinit(allocator);
        self.outcomes.deinit(allocator);
        self.remembered_slots.deinit(allocator);
        self.dropWeights();
        self.weights.deinit(allocator);
        var foreign_it = self.foreign.valueIterator();
        while (foreign_it.next()) |handle| self.destroyHandle(handle.*);
        self.foreign.deinit(allocator);
        self.foreign_roles.deinit(allocator);
        for (self.spare_handles.items) |handle| allocator.destroy(handle);
        self.spare_handles.deinit(allocator);
        self.earlier_order.deinit(allocator);
        self.trace.deinit(allocator);
        self.guide_copy.deinit(allocator);
        self.nodes.deinit(allocator);
        self.lifetimes.deinit(allocator);
        self.listing_text.deinit(allocator);
        self.arena.deinit();
        self.scratch.deinit();
        allocator.destroy(self);
    }

    /// Drop everything that names a tensor of the wrapped backend, so the
    /// plan can outlive that backend (`plan.Cache` keeps it for the next
    /// request). What the plan learned about its forwards stays: local
    /// schedules, optional outcomes, frame declines and relaunch keys.
    pub fn unbind(self: *PlanCompute) void {
        const unbind_start = if (self.options.profile) monotonicNs() else 0;
        const weight_count = self.weights.count();
        defer if (self.options.profile) std.log.info("plan unbind us: {d} ({d} weights)", .{ (monotonicNs() -| unbind_start) / 1000, weight_count });
        self.abandon();
        if (self.options.keep_persistent) {
            // `weight` lookups belong to the request; persistent results
            // stay with the plan for the next request on this backend.
            var stale: std.ArrayList(u64) = .empty;
            defer stale.deinit(self.allocator);
            var it = self.weights.iterator();
            const listed = while (it.next()) |entry| {
                if (entry.value_ptr.*.external) stale.append(self.allocator, entry.key_ptr.*) catch break false;
            } else true;
            if (listed) {
                for (stale.items) |id| if (self.weights.fetchRemove(id)) |removed| self.destroyHandle(removed.value);
            } else {
                self.dropWeights();
                self.weights.clearRetainingCapacity();
            }
        } else {
            self.dropWeights();
            self.weights.clearRetainingCapacity();
        }
        var foreign_it = self.foreign.valueIterator();
        while (foreign_it.next()) |handle| self.destroyHandle(handle.*);
        self.foreign.clearRetainingCapacity();
        self.readback = null;
        self.token_stage_len = 0;
        self.dropReplayRecorder();
        self.replay_request = null;
        self.bound = false;
    }

    /// Bind an unbound plan to the backend of a new request. `inner` must
    /// have the vtable the plan was made over (`plan.Cache` keys by it), so
    /// the plan's own table, which mirrors the optional entries `inner`
    /// has, stays right. Per-request state starts over, as in a new plan.
    pub fn rebind(self: *PlanCompute, inner: ComputeBackend) void {
        std.debug.assert(self.key == null and self.nodes.items.len == 0);
        std.debug.assert(self.foreign.count() == 0);
        std.debug.assert(inner.vtable == self.inner.vtable);
        // Kept persistent results are this backend instance's; another
        // instance frees them on the one that made them.
        if (inner.ptr != self.inner.ptr) {
            self.dropWeights();
            self.weights.clearRetainingCapacity();
            // Their pins are the old instance's; it frees them itself.
            self.dropReplayPrograms();
        }
        self.inner = inner;
        self.bound = true;
        self.unsupported = null;
        self.deferred_error = null;
        self.stats = .{};
        self.frame_declined = false;
        self.declined_op = null;
        self.declined_error = null;
        self.relaunch_blocked = null;
        self.pipelined = false;
        self.opaque_by_op = @splat(0);
        self.eager_by_op = @splat(0);
        self.profile_calls = @splat(0);
        self.profile_ns = @splat(0);
    }

    /// Host bytes the plan holds between forwards: its arenas' capacity,
    /// recorded sequences and schedules, and its bookkeeping tables.
    pub fn retainedBytes(self: *const PlanCompute) usize {
        var total: usize = @sizeOf(PlanCompute);
        total += self.arena.queryCapacity() + self.scratch.queryCapacity();
        total += self.nodes.capacity * @sizeOf(*Node);
        total += (self.trace.capacity + self.guide_copy.capacity) * @sizeOf(CallRecord);
        var it = self.plans.valueIterator();
        while (it.next()) |trace| total += trace.len * @sizeOf(CallRecord);
        total += self.schedules.capacity * @sizeOf(?call_ir.Schedule);
        for (self.schedules.items) |item| if (item) |schedule| {
            total += scheduleBytes(schedule);
        };
        total += self.no_frame.capacity() * (@sizeOf(u64) + @sizeOf(u8));
        total += self.skip_frame.capacity() * @sizeOf(u64);
        total += self.static_keys.capacity() * (@sizeOf(u64) + @sizeOf(StaticKey));
        total += self.outcomes.capacity() * (@sizeOf(u64) + @sizeOf(Outcome));
        total += self.weights.capacity() * (@sizeOf(u64) + @sizeOf(*Handle));
        total += self.remembered_slots.capacity() * (@sizeOf(u64) + @sizeOf(RememberedSlot));
        total += self.lifetimes.events.capacity * @sizeOf(memory.Event);
        total += self.listing_text.capacity;
        return total;
    }

    /// Give back the arenas' capacity (`retainedBytes` above a cache's
    /// share); the next forward grows them again.
    pub fn trim(self: *PlanCompute) void {
        std.debug.assert(self.nodes.items.len == 0);
        _ = self.arena.reset(.free_all);
        _ = self.scratch.reset(.free_all);
        self.listing_text.clearAndFree(self.allocator);
    }

    /// The memo key of a slot over `weight` and `bias`, when both are
    /// model weights (`getWeight` handles, named the same in every request),
    /// and the backend reports slot generations to check a memo against.
    fn slotKey(self: *const PlanCompute, kind: u32, weight_tensor: CT, bias: ?CT, dims: [5]u64) ?u64 {
        if (self.inner.vtable.regions.decoder.preparedSlotGeneration == null) return null;
        const weight_id = self.weightId(weight_tensor) orelse return null;
        const bias_id = if (bias) |tensor| self.weightId(tensor) orelse return null else 0;
        var hasher = std.hash.Wyhash.init(kind);
        hasher.update(std.mem.asBytes(&weight_id));
        hasher.update(std.mem.asBytes(&bias_id));
        hasher.update(std.mem.sliceAsBytes(&dims));
        return hasher.final();
    }

    /// The name identity of a wrapped-backend weight tensor this forward
    /// looked up (`weight`).
    fn weightId(self: *const PlanCompute, tensor: CT) ?u64 {
        var it = self.weights.valueIterator();
        while (it.next()) |handle| if (handle.*.inner == tensor) return handle.*.id;
        return null;
    }

    fn rememberedSlot(self: *PlanCompute, kind: u32, key: u64) ?usize {
        const entry = self.remembered_slots.get(key) orelse return null;
        if (self.inner.decoderRuntimePreparedSlotGeneration(kind, entry.slot) == entry.generation) return entry.slot;
        _ = self.remembered_slots.remove(key);
        return null;
    }

    fn rememberSlot(self: *PlanCompute, kind: u32, key: u64, slot: usize) void {
        const generation = self.inner.decoderRuntimePreparedSlotGeneration(kind, slot);
        if (generation == 0) return;
        if (self.remembered_slots.count() >= max_remembered_slots and !self.remembered_slots.contains(key)) return;
        self.remembered_slots.put(self.allocator, key, .{ .slot = slot, .generation = generation }) catch {};
    }

    /// A view into a settled plan. Ownership stays with the plan handle.
    pub fn borrow(self: *PlanCompute, tensor: CT) !CT {
        const handle = try handleOf(tensor);
        self.flush_cause = "borrow";
        if (handle.pending or handle.pending_uses != 0) try self.flush();
        return handle.inner orelse error.PlanValueUnavailable;
    }

    pub fn fromBackend(cb: *const ComputeBackend) ?*PlanCompute {
        if (cb.vtable.backendKind != Wrapper(.backendKind).entry) return null;
        return @ptrCast(@alignCast(cb.ptr));
    }

    /// Hand a forward's result back as the wrapped backend's tensor: pending
    /// work runs first, then the plan forgets the handle without freeing the
    /// tensor. The caller frees it on the wrapped backend.
    pub fn detach(self: *PlanCompute, tensor: CT) !CT {
        const handle = try handleOf(tensor);
        if (handle.persistent or handle.external) return error.PlanForeignTensor;
        self.flush_cause = "detach";
        if (handle.pending or handle.pending_uses != 0) try self.flush();
        const inner = handle.inner orelse return error.PlanValueUnavailable;
        self.destroyHandle(handle);
        return inner;
    }

    /// The backend to hand to architecture code. Request-scoped fields of
    /// the wrapped backend (execution control, call context) are not
    /// forwarded; bind them on the wrapped backend.
    pub fn backend(self: *PlanCompute) ComputeBackend {
        return .{ .ptr = self, .vtable = &self.vtable, .arithmetic_publication_dtype = self.inner.arithmetic_publication_dtype };
    }

    /// Start a forward. `key` identifies the model and input shape; forwards
    /// with one key are expected to make the same calls.
    /// `begin` for a forward whose calls depend on a few scalars that change
    /// between forwards under one key, such as a decode step's cache
    /// position and live length. A scalar operand equal to one of
    /// `dynamic` enters call signatures as that slot, not its value, and
    /// host slices (token and position ids) by their length, so one
    /// recorded plan guides every step. The recording decides which
    /// operands are slots: a forward recorded where an unrelated operand
    /// happened to equal a dynamic value is recorded again by the next.
    pub fn beginDynamic(self: *PlanCompute, key: u64, dynamic: []const u64) void {
        self.begin(key);
        self.lane_stride = 0;
        self.match_undeclared = stepMatchAny();
        const count = @min(dynamic.len, self.dynamic.len);
        @memcpy(self.dynamic[0..count], dynamic[0..count]);
        self.dynamic_len = @intCast(count);
        self.host_inputs = true;
        self.band = .of(dynamic.len);
    }

    /// `begin` for a forward whose calls stay the same while its host data
    /// (uploaded rows, a cotangent the host computed) changes every time,
    /// as a training step's does: slices enter call signatures by length
    /// only, so one recording guides every step instead of each step
    /// parting from it at its first small upload.
    pub fn beginHostInputs(self: *PlanCompute, key: u64) void {
        self.begin(key);
        self.host_inputs = true;
    }

    /// The row band of the forward just begun, where its extent is not
    /// the one the `begin` form derives.
    pub fn setBand(self: *PlanCompute, band: RowBand) void {
        self.band = band;
    }

    /// `beginDynamic` for a decode step that writes cache row `position`
    /// and attends over `length` rows. A backend that reads both from the
    /// device (`PlanSegmentRegion.step_ops`) runs every step by relaunching
    /// one recording.
    pub fn beginStep(self: *PlanCompute, key: u64, position: usize, length: usize) void {
        self.beginStepShifted(key, position, length, 0);
    }

    /// A step whose rotary position runs `delta` ahead of its cache row
    /// (M-RoPE text after an image): that position is a third dynamic.
    pub fn beginStepShifted(self: *PlanCompute, key: u64, position: usize, length: usize, delta: i64) void {
        const shifted: i64 = @as(i64, @intCast(position)) + delta;
        if (delta == 0 or shifted < 0) {
            self.beginDynamic(key, &.{ position, length });
            self.step = .{ .position = position, .length = length };
        } else {
            self.beginDynamic(key, &.{ position, length, @intCast(shifted) });
            self.step = .{ .position = position, .length = length, .rope_position = @intCast(shifted) };
        }
        // The step writes rows [position, length).
        self.band = .of(length -| position);
    }

    /// A batched decode step of up to `max_step_lanes` sequences, each with
    /// its own cache row, live length and local window start. A call names
    /// its lane in its request (`lane`); its step operands stand for that
    /// lane's values only, so lanes whose values coincide on one step still
    /// bind their own slots, and one recording serves every step.
    pub fn beginStepLanes(self: *PlanCompute, key: u64, lanes: []const ops.ComputeBackend.StepLane) void {
        std.debug.assert(lanes.len >= 1 and lanes.len <= ops.ComputeBackend.max_step_lanes);
        var buf: [4 * 3]u64 = undefined;
        for (lanes, 0..) |lane, i| buf[3 * i ..][0..3].* = .{ lane.position, lane.length, lane.window_start };
        self.beginDynamic(key, buf[0 .. 3 * lanes.len]);
        self.band = .of(lanes.len);
        self.lane_stride = 3;
        var step: ops.ComputeBackend.PlanStep = .{ .position = lanes[0].position, .length = lanes[0].length, .lane_count = @intCast(lanes.len) };
        for (lanes, 0..) |lane, i| step.lanes[i] = lane;
        self.step = step;
    }

    /// `beginStep` plus extra per-step dynamic scalars a model's calls
    /// derive from the cache position besides `position` and `length`
    /// themselves, such as a sliding window's visible start
    /// (`position -| window`). Each equals a fixed function of `position`
    /// for the life of the key, so once a call's argument matches one, it
    /// keeps matching: unlike `position` or `length`, such a derived value
    /// can equal `position` by coincidence at a low position (0, before a
    /// window's offset takes hold), which binds the wrong slot on the very
    /// first recording; the next forward's call then mismatches, is
    /// re-recorded unguided, and binds the right slot from then on, since
    /// after that the values no longer coincide. Extra values past the
    /// dynamic array's remaining room are dropped (and so hashed as plain
    /// values, which still works as long as they are constant once a step
    /// stops changing them, e.g. a saturated tap-history count).
    /// Up to `max_step_extras` further step values beside the position and
    /// length (a caller's longer list is a programming error: values past
    /// the old two-value buffer were dropped, and Inkling 2's planned
    /// appends, whose local-layer page range lives in the third and fourth,
    /// re-recorded every time).
    pub const max_step_extras = 4;

    pub fn beginStepWithExtra(self: *PlanCompute, key: u64, position: usize, length: usize, extra: []const u64) void {
        std.debug.assert(extra.len <= max_step_extras);
        var buf: [2 + max_step_extras]u64 = undefined;
        buf[0] = position;
        buf[1] = length;
        var n: usize = 2;
        for (extra[0..@min(extra.len, max_step_extras)]) |value| {
            buf[n] = value;
            n += 1;
        }
        self.beginDynamic(key, buf[0..n]);
        self.step = .{ .position = position, .length = length };
        self.band = .of(length -| position);
    }

    /// One plain scalar of a call's signature. Only an operand its entry
    /// declares as changing per step (`traits.stepOperand`) can stand for
    /// one of the forward's dynamic scalars; every other scalar is hashed
    /// by value, however it compares to a step's position or length.
    fn hashScalar(self: *PlanCompute, hasher: *std.hash.Wyhash, comptime op: Op, comptime path: []const u8, value: anytype) void {
        const index = self.sig_scalars;
        self.sig_scalars +|= 1;
        if (self.dynamic_len != 0 and comptime @typeInfo(@TypeOf(value)) == .int) {
            const declared = comptime traits.stepOperand(op, path);
            if (!declared and !self.match_undeclared) {
                hashPlain(hasher, value);
                return;
            }
            if (std.math.cast(u64, value)) |unsigned| {
                if (self.dynamicSlot(index, unsigned)) |slot| {
                    if (!declared) self.noteUndeclared(@tagName(op), path);
                    self.sig_steps = true;
                    if (index < max_slot_scalars) self.sig_slots |= @as(u64, slot + 1) << @intCast(@as(u32, index) * 3);
                    hasher.update(&.{ 0xd7, slot });
                    return;
                }
            }
        }
        hashPlain(hasher, value);
    }

    fn noteUndeclared(self: *PlanCompute, comptime op: []const u8, comptime path: []const u8) void {
        const id = comptime std.hash.Wyhash.hash(0x756e6465636c, op ++ "/" ++ path) | 1;
        for (&self.undeclared_seen) |*seen| {
            if (seen.* == id) return;
            if (seen.* == 0) {
                seen.* = id;
                std.log.info("plan: undeclared step operand: op={s} operand={s}", .{ op, path });
                return;
            }
        }
    }

    /// The dynamic slot the call's plain scalar `index` stands for. A
    /// guided call asks its record; a call being recorded takes the first
    /// dynamic scalar of the same value.
    fn dynamicSlot(self: *const PlanCompute, index: u8, value: u64) ?u8 {
        const all = self.dynamic[0..self.dynamic_len];
        // A lane's call matches its own lane's values only.
        const base: usize = @as(usize, self.sig_lane) * self.lane_stride;
        const dynamic = if (self.lane_stride == 0) all else all[@min(base, all.len)..@min(base + self.lane_stride, all.len)];
        if (self.guide) |guide| if (self.guide_ok and self.trace.items.len < guide.len and index < max_slot_scalars) {
            const slots = guide[self.trace.items.len].slots;
            if (slots >> 60 == all.len) {
                const code: u8 = @intCast((slots >> @intCast(@as(u32, index) * 3)) & 7);
                if (code == 0) return null;
                return if (code <= dynamic.len and dynamic[code - 1] == value) code - 1 else null;
            }
        };
        for (dynamic, 0..) |candidate, slot| if (candidate == value) return @intCast(slot);
        return null;
    }

    /// Host data a signature holds only by its length is still part of the
    /// call: its hash goes into the key of a frame that may be relaunched
    /// (`staticKey`), and data too long to hash keeps the call out of one.
    fn noteHostData(self: *PlanCompute, bytes: []const u8) void {
        // Only a relaunched frame reads these (`staticKey`).
        if (!self.options.frames) return;
        if (!self.host_inputs and bytes.len <= 256) return;
        if (bytes.len > max_host_hash_bytes) {
            self.sig_opaque = true;
            return;
        }
        self.sig_host = std.hash.Wyhash.hash(self.sig_host +% 1, bytes);
    }

    pub fn begin(self: *PlanCompute, key: u64) void {
        if (self.options.profile) self.forward_start = monotonicNs();
        self.band = .many;
        self.dynamic_len = 0;
        self.host_inputs = false;
        self.step = null;
        self.key = key;
        self.trace.clearRetainingCapacity();
        self.guide = self.getPlan(key);
        self.guide_ok = self.guide != null;
        // A guided forward given replay inputs records a replay program
        // unless one exists; it keeps it only if every segment relaunches.
        self.dropReplayRecorder();
        if (self.replay_request) |request| {
            if (self.guide != null and self.replayRegions() and !self.replay_programs.contains(request.key)) self.startReplayRecorder();
        }
        self.epoch_base = self.next_id;
        self.earlier_order.clearRetainingCapacity();
        self.forward_nodes_start = self.nodes.items.len;
        self.segment_ordinal = 0;
        self.frame_declined = false;
        // A backend that plans device allocations frames only forwards that
        // replay them: an unguided forward allocates cold.
        self.frames_ready = self.inner.vtable.regions.plan_segment.begin_forward == null;
        // A recorded forward's frames run the parallel row kernels; its
        // first, unrecorded forward runs its calls outside frames. Give
        // those calls the same kernels: without them a Metal decode past
        // 4,096 keys took the one-thread-per-head attention (3.5 s for one
        // Gemma 4 assistant read over 18,285 rows) and other rows took the
        // eager GEMV and norm kernels, so a first forward computed
        // different bits from its replays.
        if (self.options.parallel_row_kernels and self.options.frames and !self.forward_parallel_rows) {
            self.forward_parallel_rows = true;
            self.inner.decoderRuntimeSetParallelRowKernels(true);
        }
        self.stats.forwards += 1;
        if (!self.temporaries_open) if (self.inner.vtable.regions.plan_segment.begin_temporaries) |begin_temporaries| {
            self.temporaries_open = begin_temporaries(self.inner.ptr);
        };
        // The arena follows guided forwards only: an unguided forward runs
        // optional operators at once and allocates in a different order.
        if (self.guide != null or self.options.assume_optional_answers) self.beginArenas(key);
        if (self.guide == null) self.lifetimes.reset();
        if (self.options.capture_listing) self.listing_text.clearRetainingCapacity();
    }

    /// Finish a forward: run what is pending and keep its call sequence.
    fn endForwardParallelRows(self: *PlanCompute) void {
        if (!self.forward_parallel_rows) return;
        self.forward_parallel_rows = false;
        self.inner.decoderRuntimeSetParallelRowKernels(false);
    }

    pub fn end(self: *PlanCompute) !void {
        defer if (self.options.profile) {
            self.stats.forward_ns += monotonicNs() -| self.forward_start;
        };
        defer self.endForwardParallelRows();
        self.flush_cause = "end";
        self.flush() catch |err| {
            self.endArenas(false);
            self.endTemporaries();
            return err;
        };
        const key = self.key orelse return;
        self.key = null;
        // Calls made between forwards (a trainer's state readback) follow
        // no guide; `putPlan` below may free the one this forward followed.
        defer self.dropGuide();
        if (self.replay_recorder) |recorder| {
            recorder.complete = self.guide_ok and self.guide != null and self.guide.?.len == self.trace.items.len;
            recorder.end_state = if (self.inner.vtable.regions.plan_segment.arena_state) |arena_state| arena_state(self.inner.ptr) else null;
        }
        self.endArenas(true);
        self.endTemporaries();
        const complete = self.guide_ok and self.guide.?.len == self.trace.items.len;
        if (complete) {
            self.stats.guided_forwards += 1;
            return;
        }
        try self.putPlan(key, self.trace.items);
        if (self.guide != null) return;
        const plan = self.lifetimes.plan(self.allocator) catch return;
        self.stats.measured_values = plan.values;
        self.stats.peak_live_bytes = plan.peak_live_bytes;
        self.stats.arena_bytes = plan.arena_bytes;
        self.stats.total_bytes = plan.total_bytes;
    }

    fn dropGuide(self: *PlanCompute) void {
        self.guide = null;
        self.guide_ok = false;
    }

    /// Drop a failed forward: pending nodes are discarded without running.
    pub fn abandon(self: *PlanCompute) void {
        defer self.endForwardParallelRows();
        defer self.dropGuide();
        self.replayBreak("the forward failed");
        if (self.carried_frame) self.cancelFrame();
        // Calls made before the forward began (a trainer's uploads between
        // steps, its frozen weights at startup) belong to the caller, not to
        // the failed forward: they still run. Discarding them left their
        // results without tensors, and the next step failed on the first.
        const before = if (self.key != null) @min(self.forward_nodes_start, self.nodes.items.len) else 0;
        for (self.nodes.items[before..]) |node| self.discard(node);
        self.nodes.shrinkRetainingCapacity(before);
        self.deferred_error = null;
        if (self.key != null) self.endArenas(false);
        self.endTemporaries();
        self.key = null;
        if (before == 0) {
            _ = self.arena.reset(.retain_capacity);
            return;
        }
        self.flush_cause = "abandon";
        self.flush() catch {};
    }

    fn endTemporaries(self: *PlanCompute) void {
        if (!self.temporaries_open) return;
        self.temporaries_open = false;
        if (self.inner.vtable.regions.plan_segment.end_temporaries) |end_temporaries| end_temporaries(self.inner.ptr);
    }

    /// Key the backend's device arena layouts of this plan's forwards by
    /// `scope` too. The arena outlives the plan: a server request's plan
    /// meets the layouts an earlier request recorded under the same forward
    /// key, and when the two requests' sizes differ (their KV bound) its
    /// first replay misses a place and is recorded again. A plan scoped by
    /// what its allocation sizes follow records its own layout at once, and
    /// a later plan of the same scope replays it.
    pub fn setArenaScope(self: *PlanCompute, scope: u64) void {
        std.debug.assert(self.key == null);
        self.arena_scope = scope;
    }

    fn arenaKey(self: *const PlanCompute, key: u64) u64 {
        if (self.arena_scope == 0) return key;
        return std.hash.Wyhash.hash(self.arena_scope, std.mem.asBytes(&key));
    }

    fn beginArenas(self: *PlanCompute, key: u64) void {
        if (self.options.arena) |arena| arena.begin(key);
        if (!self.options.device_arena) return;
        if (self.inner.vtable.regions.plan_segment.begin_forward) |begin_forward| self.frames_ready = begin_forward(self.inner.ptr, self.arenaKey(key));
    }

    fn endArenas(self: *PlanCompute, keep: bool) void {
        if (self.options.arena) |arena| arena.end(keep);
        if (!self.options.device_arena) return;
        if (self.inner.vtable.regions.plan_segment.end_forward) |end_forward| end_forward(self.inner.ptr, keep);
    }

    /// Forget the recorded call sequence of `key`.
    pub fn forget(self: *PlanCompute, key: u64) void {
        if (self.options.guides) |guides| guides.forget(key) else if (self.plans.fetchRemove(key)) |entry| self.allocator.free(entry.value);
        if (self.options.arena) |arena| arena.forget(key);
        if (self.inner.vtable.regions.plan_segment.forget_forward) |forget_forward| forget_forward(self.inner.ptr, self.arenaKey(key));
        if (self.key == key) {
            self.guide = null;
            self.guide_ok = false;
        }
    }

    /// The key of a forward replay program: the forward's key and a hash of
    /// every host value the forward reads that the key does not cover. A
    /// replay never sees host data, so programs must not be shared across
    /// it.
    pub fn replayKey(key: u64, host: u64) u64 {
        return std.hash.Wyhash.hash(host ^ 0x7265706c6179, std.mem.asBytes(&key));
    }

    /// Give the next forward its replay inputs: every tensor of the wrapped
    /// backend it reads that changes between requests (rows, masks), in an
    /// order the caller keeps. A guided forward whose every segment
    /// relaunches records a program over them (`replay`). Cleared by
    /// `clearReplayInputs` or `unbind`.
    pub fn setReplayInputs(self: *PlanCompute, key: u64, inputs: []const CT) void {
        self.replay_request = .{ .key = key, .inputs = inputs };
    }

    pub fn clearReplayInputs(self: *PlanCompute) void {
        self.replay_request = null;
    }

    fn replayRegions(self: *const PlanCompute) bool {
        const region = &self.inner.vtable.regions.plan_segment;
        return region.relaunch != null and region.begin_sequence != null and region.end_sequence != null and
            region.pin_input != null and region.pinned_input != null and region.unpin_input != null and region.constant_generation != null;
    }

    fn startReplayRecorder(self: *PlanCompute) void {
        const recorder = self.allocator.create(ReplayRecorder) catch return;
        recorder.* = .{ .arena = .init(self.allocator) };
        self.replay_recorder = recorder;
    }

    fn dropReplayRecorder(self: *PlanCompute) void {
        const recorder = self.replay_recorder orelse return;
        self.replay_recorder = null;
        // Pins of a recording that kept no program go back now.
        if (self.bound) for (recorder.pin_order.items) |token| self.inner.vtable.regions.plan_segment.unpin_input.?(self.inner.ptr, token);
        recorder.arena.deinit();
        self.allocator.destroy(recorder);
    }

    /// The recorded forward did something a replay cannot repeat: it keeps
    /// no program.
    fn replayBreak(self: *PlanCompute, why: []const u8) void {
        if (self.replay_recorder == null) return;
        self.replay_refusal = why;
        self.stats.replay_refused += 1;
        if (relaunchDiagEnabled()) std.log.info("plan: forward keeps no replay program: {s}", .{why});
        self.dropReplayRecorder();
    }

    fn dropReplayProgram(self: *PlanCompute, program: *ReplayProgram) void {
        if (self.bound and program.inner == self.inner.ptr) {
            for (program.pins) |token| self.inner.vtable.regions.plan_segment.unpin_input.?(self.inner.ptr, token);
        }
        program.arena.deinit();
        self.allocator.destroy(program);
    }

    fn dropReplayPrograms(self: *PlanCompute) void {
        var it = self.replay_programs.valueIterator();
        while (it.next()) |program| self.dropReplayProgram(program.*);
        self.replay_programs.clearRetainingCapacity();
    }

    fn forgetReplayProgram(self: *PlanCompute, key: u64) void {
        const removed = self.replay_programs.fetchRemove(key) orelse return;
        self.dropReplayProgram(removed.value);
    }

    /// Note a relaunched segment in the program being recorded: its key,
    /// where each input comes from, and the results it makes. Before its
    /// inputs are released, so frees inside it follow it.
    fn recordReplayFrame(self: *PlanCompute, nodes: []*Node, frame: *const ops.ComputeBackend.PlanSegmentFrame, survivors: []*Handle) void {
        const recorder = self.replay_recorder orelse return;
        const request = self.replay_request orelse return self.replayBreak("no replay inputs");
        if (frame.step != null) return self.replayBreak("a decode step's frame");
        // A frame that writes outside its own places (in place, into a
        // cache or a foreign tensor, an accumulation) changes state a
        // replay would not see the forward ask for.
        for (nodes) |node| if (!node.done and mutatesOperands(node.op)) return self.replayBreak(@tagName(node.op));
        const arena = recorder.arena.allocator();
        const region = &self.inner.vtable.regions.plan_segment;
        // Every input is tried before a refusal, so the backend's diagnostics
        // name each one that cannot be pinned.
        var unbound: usize = 0;
        const recorded = record: {
            const bindings = arena.alloc(ReplayProgram.Binding, frame.inputs.len) catch break :record false;
            for (frame.inputs, bindings) |tensor, *binding| {
                const address = @intFromPtr(tensor);
                if (recorder.outputs.get(address)) |output| {
                    binding.* = .{ .output = output };
                    continue;
                }
                if (std.mem.indexOfScalar(CT, request.inputs, tensor)) |index| {
                    binding.* = .{ .input = @intCast(index) };
                    continue;
                }
                if (recorder.pins.get(address)) |token| {
                    binding.* = .{ .pin = token };
                    continue;
                }
                const token = region.pin_input.?(self.inner.ptr, tensor) orelse {
                    unbound += 1;
                    continue;
                };
                recorder.pin_order.append(arena, token) catch {
                    region.unpin_input.?(self.inner.ptr, token);
                    break :record false;
                };
                recorder.pins.put(arena, address, token) catch break :record false;
                binding.* = .{ .pin = token };
            }
            if (unbound != 0) {
                if (relaunchDiagEnabled()) std.log.info("plan: {d} of {d} frame inputs are neither replay inputs, earlier results nor model constants", .{ unbound, frame.inputs.len });
                self.replayBreak("a frame input that is neither a replay input, an earlier result nor a model constant");
                return;
            }
            const first_output = recorder.output_count;
            for (survivors) |handle| {
                const tensor = handle.inner orelse break :record false;
                recorder.outputs.put(arena, @intFromPtr(tensor), recorder.output_count) catch break :record false;
                recorder.output_count += 1;
            }
            recorder.frames.append(arena, .{
                .key = frame.key,
                .bindings = bindings,
                .dying = arena.dupe(bool, frame.dying) catch break :record false,
                .staged = arena.dupe(bool, frame.staged) catch break :record false,
                .first_output = first_output,
                .outputs = @intCast(survivors.len),
            }) catch break :record false;
            recorder.steps.append(arena, .{ .frame = @intCast(recorder.frames.items.len - 1) }) catch break :record false;
            break :record true;
        };
        if (!recorded) self.replayBreak("out of memory");
    }

    /// Note a frame result freed on the wrapped backend.
    fn recordReplayFree(self: *PlanCompute, tensor: CT) void {
        const recorder = self.replay_recorder orelse return;
        const removed = recorder.outputs.fetchRemove(@intFromPtr(tensor)) orelse return;
        recorder.steps.append(recorder.arena.allocator(), .{ .free = removed.value }) catch self.replayBreak("out of memory");
    }

    /// Keep the program a finished forward recorded, whose detached result
    /// is `result` (`root.runDetachedReplayable`).
    pub fn finishReplayRecording(self: *PlanCompute, result: CT) void {
        const recorder = self.replay_recorder orelse return;
        const request = self.replay_request orelse return self.replayBreak("no replay inputs");
        if (!recorder.complete) return self.replayBreak("the forward diverged from its guide");
        if (recorder.frames.items.len == 0) return self.replayBreak("no frames");
        const result_id = recorder.outputs.fetchRemove(@intFromPtr(result)) orelse return self.replayBreak("the result is not a frame result");
        if (recorder.outputs.count() != 0) return self.replayBreak("frame results outlive the forward");
        const program = self.allocator.create(ReplayProgram) catch return self.replayBreak("out of memory");
        program.* = .{
            .arena = recorder.arena,
            .inner = self.inner.ptr,
            .generation = self.inner.vtable.regions.plan_segment.constant_generation.?(self.inner.ptr),
            .inputs = &.{},
            .frames = recorder.frames.items,
            .steps = recorder.steps.items,
            .outputs = recorder.output_count,
            .result = result_id.value,
            .end_state = recorder.end_state,
            .pins = recorder.pin_order.items,
        };
        // The program owns the recorder's arena (and its pins) from here.
        self.allocator.destroy(recorder);
        self.replay_recorder = null;
        const kept = keep: {
            const arena = program.arena.allocator();
            const facts = arena.alloc(ReplayProgram.InputFacts, request.inputs.len) catch break :keep false;
            for (request.inputs, facts) |tensor, *fact| {
                fact.* = .{
                    .dtype = self.inner.tensorDType(tensor) catch break :keep false,
                    .shape = self.inner.tensorShape(tensor, arena) catch break :keep false,
                };
            }
            program.inputs = facts;
            if (self.replay_programs.count() >= max_replay_programs and !self.replay_programs.contains(request.key)) {
                var oldest: ?u64 = null;
                var oldest_used: u64 = std.math.maxInt(u64);
                var it = self.replay_programs.iterator();
                while (it.next()) |entry| if (entry.value_ptr.*.used < oldest_used) {
                    oldest_used = entry.value_ptr.*.used;
                    oldest = entry.key_ptr.*;
                };
                if (oldest) |old| self.forgetReplayProgram(old);
            }
            self.forgetReplayProgram(request.key);
            self.replay_clock += 1;
            program.used = self.replay_clock;
            self.replay_programs.put(self.allocator, request.key, program) catch break :keep false;
            break :keep true;
        };
        if (!kept) {
            self.dropReplayProgram(program);
            self.replay_refusal = "out of memory";
            self.stats.replay_refused += 1;
            return;
        }
        self.stats.replay_programs += 1;
        if (relaunchDiagEnabled()) std.log.info("plan: replay program kept: {d} frames, {d} steps, {d} results, {d} pins, {d} inputs", .{ program.frames.len, program.steps.len, program.outputs, program.pins.len, program.inputs.len });
    }

    /// Whether the forward `replayKey(key, host)` has a replay program.
    pub fn hasReplayProgram(self: *const PlanCompute, key: u64, host: u64) bool {
        return self.replay_programs.contains(replayKey(key, host));
    }

    /// Run the forward `key` by relaunching its program's frames over
    /// `inputs` (the forward's replay inputs, as `setReplayInputs` named
    /// them when it was recorded), without running a call. The result is
    /// the wrapped backend's tensor, for the caller to free there. Null
    /// when there is no program for `key` and `host`, an input changed
    /// type or shape, or a frame refused to relaunch: then nothing of the
    /// replay is left (the arena is where it was) and the caller runs the
    /// forward guided. A refusal drops the program; a later verified
    /// forward records it again.
    pub fn replay(self: *PlanCompute, key: u64, host: u64, inputs: []const CT) !?CT {
        const program_key = replayKey(key, host);
        const program = self.replay_programs.get(program_key) orelse return null;
        const region = &self.inner.vtable.regions.plan_segment;
        if (!self.replayRegions() or program.inner != self.inner.ptr or region.constant_generation.?(self.inner.ptr) != program.generation) {
            self.forgetReplayProgram(program_key);
            self.stats.replay_misses += 1;
            return null;
        }
        // A new shape or type falls back before anything ran; the program
        // stays for inputs like the recorded ones.
        if (inputs.len != program.inputs.len) return null;
        for (inputs, program.inputs) |tensor, fact| {
            if ((self.inner.tensorDType(tensor) catch return null) != fact.dtype) return null;
            if (!((self.inner.tensorShapeMatches(tensor, fact.shape) catch return null) orelse false)) return null;
        }
        std.debug.assert(self.key == null and self.nodes.items.len == 0);
        const outputs = try self.allocator.alloc(?CT, program.outputs);
        defer self.allocator.free(outputs);
        @memset(outputs, null);
        const started = if (self.options.profile) monotonicNs() else 0;
        defer if (self.options.profile) {
            self.stats.forward_ns += monotonicNs() -| started;
        };
        if (!self.temporaries_open) if (region.begin_temporaries) |begin_temporaries| {
            self.temporaries_open = begin_temporaries(self.inner.ptr);
        };
        defer self.endTemporaries();
        self.key = key;
        defer self.key = null;
        self.frames_ready = region.begin_forward == null;
        self.beginArenas(key);
        if (!self.frames_ready or !region.begin_sequence.?(self.inner.ptr)) {
            self.endArenas(false);
            return null;
        }
        const replayed = run: {
            var frame_inputs: std.ArrayList(CT) = .empty;
            defer frame_inputs.deinit(self.allocator);
            var made: std.ArrayList(CT) = .empty;
            defer made.deinit(self.allocator);
            for (program.steps) |step| switch (step) {
                .free => |id| {
                    const tensor = outputs[id] orelse break :run false;
                    outputs[id] = null;
                    self.inner.vtable.freeTensor(self.inner.ptr, tensor);
                },
                .frame => |index| {
                    const frame = program.frames[index];
                    frame_inputs.clearRetainingCapacity();
                    frame_inputs.ensureTotalCapacity(self.allocator, frame.bindings.len) catch break :run false;
                    for (frame.bindings) |binding| frame_inputs.appendAssumeCapacity(switch (binding) {
                        .input => |at| inputs[at],
                        .pin => |token| region.pinned_input.?(self.inner.ptr, token) orelse break :run false,
                        .output => |id| outputs[id] orelse break :run false,
                    });
                    made.resize(self.allocator, frame.outputs) catch break :run false;
                    const segment: ops.ComputeBackend.PlanSegmentFrame = .{
                        .key = frame.key,
                        .relaunchable = true,
                        .inputs = frame_inputs.items,
                        .dying = frame.dying,
                        .staged = frame.staged,
                    };
                    const launched = region.relaunch.?(self.inner.ptr, &segment, made.items) catch break :run false;
                    if (!launched) break :run false;
                    for (made.items, frame.first_output..) |tensor, id| outputs[id] = tensor;
                    self.stats.relaunched += 1;
                    self.stats.frames += 1;
                },
            };
            if (program.end_state) |expected| {
                const now = if (region.arena_state) |arena_state| arena_state(self.inner.ptr) else null;
                if (now != expected) break :run false;
            }
            break :run outputs[program.result] != null;
        };
        if (!replayed) {
            // Headers the relaunches made go first; then the arena goes back
            // to where the replay began, undoing what freeing them did too.
            for (outputs) |slot| if (slot) |tensor| self.inner.vtable.freeTensor(self.inner.ptr, tensor);
            region.end_sequence.?(self.inner.ptr, false);
            self.endArenas(false);
            self.forgetReplayProgram(program_key);
            self.stats.replay_misses += 1;
            if (relaunchDiagEnabled()) std.log.info("plan: replay of {x} fell back to the guided forward", .{key});
            return null;
        }
        const result = outputs[program.result].?;
        outputs[program.result] = null;
        // Every other result was freed where the recorded forward freed it.
        for (outputs) |slot| std.debug.assert(slot == null);
        region.end_sequence.?(self.inner.ptr, true);
        self.endArenas(true);
        self.replay_clock += 1;
        program.used = self.replay_clock;
        self.stats.replays += 1;
        self.stats.forwards += 1;
        return result;
    }

    /// Wrap a tensor of the wrapped backend so planned calls can read it.
    /// The caller keeps ownership; `free` on the result only drops the wrap.
    pub fn adopt(self: *PlanCompute, tensor: CT) !CT {
        // Named by the tensor it wraps and outside the forward's numbering,
        // so calls read the same whether the wrap was made before this
        // forward or during it.
        const handle = try self.allocator.create(Handle);
        handle.* = .{
            .id = (std.hash.Wyhash.hash(0x61646f7074, std.mem.asBytes(&@intFromPtr(tensor))) >> 2) | (@as(u64, 1) << 62),
            .inner = tensor,
            .external = true,
            .fixed_identity = true,
        };
        return @ptrCast(handle);
    }

    /// `adopt` for a forward input that is a different tensor every forward
    /// (the previous step's token): named by `role`, so each forward's calls
    /// read the same and one recorded plan guides them all.
    pub fn adoptAs(self: *PlanCompute, tensor: CT, role: u64) !CT {
        const handle = try self.allocator.create(Handle);
        handle.* = .{
            .id = (std.hash.Wyhash.hash(0x726f6c65, std.mem.asBytes(&role)) >> 2) | (@as(u64, 1) << 62),
            .inner = tensor,
            .external = true,
            .fixed_identity = true,
        };
        return @ptrCast(handle);
    }

    /// With `adopt_foreign`: name `tensor` of the wrapped backend by `role`
    /// whenever a forward takes it as an operand, as `adoptAs` names its
    /// wrap. For long-lived tensors a plan reads unwrapped that differ per
    /// plan while the recorded plans are shared (`Options.guides`): a
    /// sequence's paged KV views, whose addresses would otherwise make
    /// every new sequence's forwards diverge from the shared recordings.
    /// The caller keeps the tensor alive for the plan's life or until it
    /// names another tensor at that address.
    /// A tensor at the address of one an earlier forward read (a slot
    /// freed and made again) takes the new role on its existing wrap.
    pub fn nameForeign(self: *PlanCompute, tensor: CT, role: u64) !void {
        std.debug.assert(self.options.adopt_foreign);
        const address = @intFromPtr(tensor);
        if (self.foreign.get(address)) |handle| handle.id = foreignRoleId(role);
        try self.foreign_roles.put(self.allocator, address, role);
    }

    fn foreignRoleId(role: u64) u64 {
        return (std.hash.Wyhash.hash(0x726f6c65, std.mem.asBytes(&role)) >> 2) | (@as(u64, 1) << 62);
    }

    /// The text listing of the last forward's segments (`capture_listing`).
    pub fn listing(self: *const PlanCompute) []const u8 {
        return self.listing_text.items;
    }

    const Source = struct {
        nodes: []*Node,
        eliminate: bool,
        dtype: ops.GraphDType,

        fn supported(s: Source) bool {
            return switch (s.dtype) {
                .f32, .f16, .bf16 => true,
                else => false,
            };
        }

        pub fn len(s: Source) usize {
            return s.nodes.len;
        }
        pub fn count(s: Source, i: usize) usize {
            return s.nodes[i].inputs.len;
        }
        pub fn opcode(s: Source, i: usize) u32 {
            const node = s.nodes[i];
            const code: u32 = @intCast(@backingInt(node.op));
            // Two operand flags and two full dtype tags. A cast target
            // is a rounding boundary even when the transport is FP32.
            var key = (code << 18) | (@as(u32, @backingInt(s.dtype)) << 10);
            if (node.op == .convertDType) {
                const args: *const Wrapper(.convertDType).Arguments = @ptrCast(@alignCast(node.args));
                key |= @as(u32, @backingInt(args[2])) << 2;
            }
            // Optional calls can split the first forward at different
            // points. A later forward may know a previously opaque input.
            if (node.op == .add or node.op == .multiply or node.op == .subtract or node.op == .divide) {
                for (node.inputs, 0..) |input, j| {
                    if (!input.pending and input.matrix[0] != 0 and input.matrix[1] != 0)
                        key |= @as(u32, 1) << @intCast(j);
                }
            }
            return key;
        }
        pub fn producer(s: Source, i: usize, j: usize) u32 {
            const input = s.nodes[i].inputs[j];
            return if (input.pending) input.producer else call_ir.external;
        }
        pub fn port(s: Source, i: usize, j: usize) u32 {
            return s.nodes[i].inputs[j].port;
        }

        /// Bind the result ports in backend field order. Keep the grouped
        /// launch even when the Q and KV projections have different widths.
        pub fn expand(s: Source, g: *ml_graph.Graph, i: usize, operands: []const u32) !bool {
            if (!s.supported()) return false;
            const node = s.nodes[i];
            switch (node.op) {
                inline .linearPair, .linearTriple, .linearNoBiasPair, .linearNoBiasQkv => |op| {
                    const bias = op == .linearPair or op == .linearTriple;
                    const lanes = if (op == .linearPair or op == .linearNoBiasPair) 2 else 3;
                    const stride = if (bias) 2 else 1;
                    if (operands.len != 1 + stride * lanes or node.extra.len != lanes - 1) return false;
                    // Validate both shapes before appending any nodes.
                    const first = projection(op, node, 0) orelse return false;
                    const rest = projection(op, node, 1) orelse return false;
                    for (0..lanes) |lane| {
                        const attrs = if (lane == 0) first else rest;
                        _ = try g.addNode(.{
                            .op = if (bias) .{ .fused_linear = attrs } else .{ .fused_linear_no_bias = attrs },
                            .inputs = .{ operands[0], operands[1 + lane * stride], if (bias) operands[2 + lane * stride] else call_ir.external, call_ir.external },
                            .num_inputs = if (bias) 3 else 2,
                            .output_shape = ml_graph.Shape.init(s.dtype, &.{ attrs.rows, attrs.out_dim }),
                        });
                    }
                    return true;
                },
                else => return false,
            }
        }

        fn projection(comptime op: Op, node: *Node, lane: usize) ?ml_graph.node.LinearAttrs {
            const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
            const first = switch (op) {
                .linearTriple => 8,
                .linearPair => 6,
                .linearNoBiasQkv => 5,
                .linearNoBiasPair, .linear => 4,
                .linearNoBias => 3,
                else => unreachable,
            };
            return .{
                .rows = std.math.cast(u32, args[first]) orelse return null,
                .in_dim = std.math.cast(u32, args[first + 1]) orelse return null,
                .out_dim = std.math.cast(u32, if (op == .linearNoBiasQkv and lane != 0) args[8] else args[first + 2]) orelse return null,
            };
        }

        /// The backend contract specifies the logical view at a projection
        /// or normalization boundary. Never inspect or convert device storage.
        pub fn binding(s: Source, i: usize, j: usize) ?ml_graph.Shape {
            if (!s.supported()) return null;
            const node = s.nodes[i];
            switch (node.op) {
                inline .embeddingLookup, .embeddingLookupTensor => |op| {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const dim = std.math.cast(u32, args[4]) orelse return null;
                    if (j != 0 or dim == 0) return null;
                    return ml_graph.Shape.init(s.dtype, &.{ -1, dim });
                },
                inline .segmentAttention, .segmentAttentionGrouped => |op| {
                    if (j == 3) return ml_graph.Shape.init(.i32, &.{-1});
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const r = if (op == .segmentAttention) args[4] else &args[4].visibility;
                    const heads = if (op == .segmentAttentionGrouped and j != 0) args[4].num_kv_heads else r.num_heads;
                    const width = std.math.mul(usize, heads, r.head_dim) catch return null;
                    return ml_graph.Shape.init(s.dtype, &.{ std.math.cast(u32, if (j == 0) r.queries else r.keys) orelse return null, std.math.cast(u32, width) orelse return null });
                },
                .gqaPagedAttention => {
                    // The visible prefix can include previously cached rows.
                    // K and V can also be placeholders for a read-only donor.
                    const a = attentionAttrs(.gqaPagedAttention, node) orelse return null;
                    if (j == 3) return ml_graph.Shape.init(s.dtype, &.{-1});
                    const width = std.math.mul(u32, if (j == 0) a.num_heads else a.num_kv_heads, a.head_dim) catch return null;
                    const rows: i64 = if (j == 0) std.math.mul(u32, a.batch, a.seq_len) catch return null else -1;
                    return ml_graph.Shape.init(s.dtype, &.{ rows, width });
                },
                inline .scaledDotProductAttention, .scaledDotProductAttentionFull, .causalSelfAttention, .gqaCausalAttention => |op| {
                    if (j >= 3) return null;
                    const a = attentionAttrs(op, node) orelse return null;
                    const heads = if (j != 0 and op == .gqaCausalAttention) a.num_kv_heads else a.num_heads;
                    const rows = std.math.mul(u32, a.batch, a.seq_len) catch return null;
                    const width = std.math.mul(u32, heads, a.head_dim) catch return null;
                    return ml_graph.Shape.init(s.dtype, &.{ rows, width });
                },
                .add, .multiply, .subtract, .divide => {
                    const dims = node.inputs[j].matrix;
                    if (dims[0] == 0 or dims[1] == 0) return null;
                    return ml_graph.Shape.init(s.dtype, &.{ dims[0], dims[1] });
                },
                inline .linear, .linearNoBias, .linearTriple, .linearPair, .linearNoBiasPair, .linearNoBiasQkv => |op| {
                    const a = projection(op, node, j -| 1) orelse return null;
                    if (j == 0) return ml_graph.Shape.init(s.dtype, &.{ a.rows, a.in_dim });
                    return if (op == .linearNoBiasPair or op == .linearNoBiasQkv or j % 2 == 1) ml_graph.Shape.init(s.dtype, &.{ a.out_dim, a.in_dim }) else ml_graph.Shape.init(s.dtype, &.{a.out_dim});
                },
                inline .layerNorm, .rmsNorm => |op| {
                    if (j == 0) return null;
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const dim = std.math.cast(u32, args[if (op == .layerNorm) 4 else 3]) orelse return null;
                    return ml_graph.Shape.init(s.dtype, &.{dim});
                },
                else => return null,
            }
        }

        fn attentionAttrs(comptime op: Op, node: *Node) ?ml_graph.node.AttentionAttrs {
            const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
            if (op == .gqaPagedAttention) return dispatch.pagedAttrs(args[5], args[6], args[7], args[8], args[9]) catch null;
            const start = if (op == .scaledDotProductAttention) 6 else 5;
            const grouped = op == .gqaCausalAttention;
            const length = std.math.cast(u32, args[start + 1]) orelse return null;
            return .{
                .batch = std.math.cast(u32, args[start]) orelse return null,
                .seq_len = length,
                .num_heads = std.math.cast(u32, args[start + 2]) orelse return null,
                .head_dim = std.math.cast(u32, args[start + if (grouped) 4 else 3]) orelse return null,
                .num_kv_heads = if (grouped) std.math.cast(u32, args[start + 3]) orelse return null else 0,
                .kv_seq_len = if (grouped) length else 0,
                .functional_kv = true,
                .sliding_window = 0,
            };
        }

        /// Use tensor IR when rank and storage are known without a device
        /// query. Retain opaque bindings at precision and state boundaries.
        pub fn lower(s: Source, g: *ml_graph.Graph, i: usize, inst: *ml_graph.Node) !void {
            if (!s.supported()) return;
            const node = s.nodes[i];
            switch (node.op) {
                inline .segmentAttention, .segmentAttentionGrouped => |op| {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const r = args[4];
                    const attrs = (if (op == .segmentAttention) dispatch.segmentAttrs(r, 0, null, false) else dispatch.segmentAttrs(&r.visibility, r.num_kv_heads, r.score_scale, r.bf16_probability)) catch return;
                    const width = std.math.mul(u32, attrs.num_heads, attrs.head_dim) catch return;
                    if (inst.num_inputs == 3) {
                        var builder = ml_graph.Builder.init(g);
                        inst.inputs[3] = try builder.parameter("visibility", ml_graph.Shape.init(.i32, &.{-1}));
                        inst.num_inputs = 4;
                    }
                    inst.op = .{ .fused_segment_attention = attrs };
                    inst.output_shape = ml_graph.Shape.init(s.dtype, &.{ attrs.queries, width });
                },
                .roundBf16F32 => {
                    const shape = g.node(inst.inputs[0]).output_shape;
                    if (shape.dtype != .f32) return;
                    var narrow = inst.*;
                    narrow.op = .{ .convert_dtype = .{ .target = .bf16 } };
                    narrow.output_shape = shape;
                    narrow.output_shape.dtype = .bf16;
                    inst.inputs[0] = try g.addNode(narrow);
                    inst.op = .{ .convert_dtype = .{ .target = .f32 } };
                    inst.output_shape = shape;
                },
                .convertDType => {
                    const args: *const Wrapper(.convertDType).Arguments = @ptrCast(@alignCast(node.args));
                    inst.op = .{ .convert_dtype = .{ .target = args[2] } };
                    inst.output_shape = g.node(inst.inputs[0]).output_shape;
                    inst.output_shape.dtype = args[2];
                },
                inline .fromFloat32Shape, .fromInt32Shape => |op| {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const shape = args[2];
                    var dims: [ml_graph.shape.max_rank]i64 = undefined;
                    if (shape.len > dims.len) return;
                    for (shape, 0..) |d, k| {
                        if (d < 0) return;
                        dims[k] = d;
                    }
                    inst.output_shape = ml_graph.Shape.init(if (op == .fromInt32Shape) .i32 else .f32, dims[0..shape.len]);
                    if (op == .fromInt32Shape) {
                        var buf: [48]u8 = undefined;
                        const name = try g.internString(try std.fmt.bufPrint(&buf, "ids_{d}", .{i}));
                        inst.op = .{ .parameter = .{ .name_offset = name.offset, .name_len = name.len } };
                    } else inst.op = .{ .fused_from_float32 = {} };
                },
                inline .embeddingLookup, .embeddingLookupTensor => |op| {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const total = std.math.cast(u32, args[3]) orelse return;
                    const dim = std.math.cast(u32, args[4]) orelse return;
                    if (op == .embeddingLookup) {
                        if (args[2].len < total) return;
                        // As in semantic tracing, host IDs are runtime inputs.
                        inst.inputs[1] = try g.addNode(.{ .op = .{ .fused_from_float32 = {} }, .output_shape = ml_graph.Shape.init(.i64, &.{total}) });
                        inst.num_inputs = 2;
                    }
                    inst.op = .{ .fused_embedding_lookup = .{ .total = total, .dim = dim } };
                    inst.output_shape = ml_graph.Shape.init(s.dtype, &.{ total, dim });
                },
                .rope => {
                    const args: *const Wrapper(.rope).Arguments = @ptrCast(@alignCast(node.args));
                    inst.op = .{ .fused_rope = .{
                        .seq_len = std.math.cast(u32, args[2]) orelse return,
                        .head_dim = std.math.cast(u32, args[3]) orelse return,
                        .rope_dim = std.math.cast(u32, args[4]) orelse return,
                        .theta = args[5],
                        .freq_scale = args[6],
                        .position_offset = std.math.cast(u32, args[7]) orelse return,
                        .consecutive_pairs = args[8],
                    } };
                    inst.output_shape = g.node(inst.inputs[0]).output_shape;
                    inst.output_shape.dtype = s.dtype;
                },
                inline .scaledDotProductAttention, .scaledDotProductAttentionFull, .causalSelfAttention, .gqaCausalAttention, .gqaPagedAttention => |op| {
                    const attrs = attentionAttrs(op, node) orelse return;
                    inst.op = @unionInit(ml_graph.OpCode, @tagName(traits.entry(op).tensor.?), attrs);
                    inst.output_shape = g.node(inst.inputs[0]).output_shape;
                    inst.output_shape.dtype = s.dtype;
                },
                inline .linear, .linearNoBias => |op| {
                    const attrs = projection(op, node, 0) orelse return;
                    inst.output_shape = ml_graph.Shape.init(s.dtype, &.{ attrs.rows, attrs.out_dim });
                    inst.op = @unionInit(ml_graph.OpCode, @tagName(traits.entry(op).tensor.?), attrs);
                },
                inline .layerNorm, .rmsNorm => |op| {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const first = if (op == .layerNorm) 4 else 3;
                    const dim = std.math.cast(u32, args[first]) orelse return;
                    const shape = g.node(inst.inputs[0]).output_shape;
                    if (shape.rank() == 0 or shape.dim(shape.rank() - 1) != dim) return;
                    inst.output_shape = shape;
                    inst.output_shape.dtype = s.dtype;
                    inst.op = @unionInit(ml_graph.OpCode, @tagName(traits.entry(op).tensor.?), .{ .dim = dim, .eps = args[first + 1] });
                },
                inline .gelu, .relu, .silu, .quickGelu, .sigmoid, .tanh_act, .add, .multiply, .negate, .sqrtOp, .rsqrtOp, .expOp, .logOp, .sinOp, .cosOp, .tanhOp, .erfOp, .absOp, .subtract, .divide, .geluExact => |op| {
                    const shape = g.node(inst.inputs[0]).output_shape;
                    if (inst.num_inputs == 2 and !shape.eq(g.node(inst.inputs[1]).output_shape)) return;
                    inst.output_shape = shape;
                    inst.output_shape.dtype = s.dtype;
                    inst.op = @unionInit(ml_graph.OpCode, @tagName(traits.entry(op).tensor.?), {});
                },
                else => {},
            }
        }

        pub fn root(s: Source, i: usize) bool {
            const node = s.nodes[i];
            if (!s.eliminate or !node.pure or !node.out.freed) return true;
            for (node.extra) |extra| if (!extra.freed) return true;
            return false;
        }
    };

    /// Lower a cold segment once, then validate the exact topology on
    /// reuse. The cache is bounded even for forwards with many readbacks.
    fn prepareSegment(self: *PlanCompute, ordinal: u32, recorded: []*Node) ![]*Node {
        const source = Source{ .nodes = recorded, .eliminate = self.options.eliminate_dead, .dtype = self.inner.arithmetic_publication_dtype };
        const index = ordinal % max_schedules;
        while (self.schedules.items.len <= index) try self.schedules.append(self.allocator, null);
        const slot = &self.schedules.items[index];
        const shared_key = if (self.key) |key| frameKey(key, ordinal) else null;
        const schedule = blk: {
            if (slot.*) |old| if (old.matches(source)) {
                self.stats.ir_reuses += 1;
                break :blk old;
            };
            if (self.options.guides) |guides| if (shared_key) |id| {
                // The plan's own copy, so a later forward hits its slot and
                // the shared one can be replaced while this plan runs.
                if (try guides.matching(id, source, self.allocator)) |saved| {
                    if (slot.*) |*old| old.deinit(self.allocator);
                    slot.* = saved;
                    self.stats.ir_reuses += 1;
                    break :blk saved;
                }
            };
            // Graph nodes can dwarf the execution scratch. Keep only the
            // compact schedule, including when compilation fails midway.
            defer _ = self.scratch.reset(.free_all);
            const compiled = try call_ir.compile(self.allocator, self.scratch.allocator(), source);
            if (slot.*) |*old| old.deinit(self.allocator);
            slot.* = compiled;
            if (self.options.guides) |guides| if (shared_key) |id| {
                guides.remember(id, compiled) catch {};
            };
            self.stats.ir_compilations += 1;
            break :blk compiled;
        };
        if (self.options.capture_listing) self.appendListing(source.nodes, schedule) catch {};
        // Discard dead calls *before* dispatch. Their references still
        // count until discard, so no later cleanup can touch a freed handle.
        var live: u32 = 0;
        for (source.nodes, schedule.entries) |node, entry| {
            if (!entry.live) {
                self.discard(node);
                self.stats.dead_nodes += 1;
                continue;
            }
            node.consumer = entry.consumer;
            node.instruction = entry.instruction;
            switch (entry.instruction) {
                .fused_backend_call, .fused_from_float32, .parameter => {},
                else => if (entry.results == 1) {
                    node.exec = executeTensor;
                },
            }
            node.position = live;
            node.out.producer = live;
            for (node.extra) |other| other.producer = live;
            source.nodes[live] = node;
            live += 1;
        }
        std.debug.assert(live == schedule.live);
        return source.nodes[0..live];
    }

    /// A request is an ordered, synchronous segment. It bypasses command
    /// frames and outcome prediction so no cached replay can repeat a KV
    /// write or retain a caller-owned page table or visibility mask. Only
    /// the schedule escapes.
    fn runBorrowedAttention(self: *PlanCompute, comptime op: Op, args: Wrapper(op).Arguments) !?CT {
        self.flush_cause = @tagName(op);
        self.replayBreak("a borrowed call");
        self.flush_for_borrowed = op != .gqaPagedAttention;
        defer self.flush_for_borrowed = false;
        try self.flush();
        defer _ = self.scratch.reset(.retain_capacity);
        var stored = args;
        var inputs: [4]*Handle = undefined;
        inline for (1..4) |i| inputs[i - 1] = try self.operandHandle(args[i]);
        const extra: ?CT = switch (op) {
            .gqaPagedAttention => args[4],
            .segmentAttentionGrouped => args[4].metadata,
            .segmentAttention => null,
            else => unreachable,
        };
        if (extra) |tensor| inputs[3] = try self.operandHandle(tensor);
        const out = try self.newHandle();
        errdefer self.release(out, false);
        var node = Node{ .op = op, .args = &stored, .inputs = inputs[0 .. 3 + @as(usize, @intFromBool(extra != null))], .out = out, .exec = Wrapper(op).exec, .pure = false };
        var segment = [_]*Node{&node};
        self.stats.nodes += 1;
        self.stats.segments += 1;
        if (self.traceSegments()) std.log.info("plan segment trace: forward={d} borrowed {s}", .{ self.stats.forwards, @tagName(op) });
        const ordinal = self.segment_ordinal;
        self.segment_ordinal +%= 1;
        const scheduled = try self.prepareSegment(ordinal, &segment);
        std.debug.assert(scheduled.len == 1);
        try self.runNode(&node);
        if (out.inner == null) {
            self.destroyHandle(out);
            return null;
        }
        self.produced(out, false);
        return @ptrCast(out);
    }

    /// Run every pending node.
    pub fn flush(self: *PlanCompute) !void {
        if (self.deferred_error) |err| {
            self.deferred_error = null;
            if (self.carried_frame) self.cancelFrame();
            return err;
        }
        if (self.nodes.items.len == 0) {
            if (self.carried_frame and !self.flush_for_borrowed) try self.submitCarried();
            return;
        }
        const flush_start = if (self.options.profile) monotonicNs() else 0;
        defer {
            self.nodes.clearRetainingCapacity();
            _ = self.arena.reset(.retain_capacity);
            if (self.options.profile) self.stats.flush_ns += monotonicNs() -| flush_start;
        }
        self.stats.segments += 1;
        const ordinal = self.segment_ordinal;
        self.segment_ordinal +%= 1;
        if (self.traceSegments()) std.log.info("plan segment trace: forward={d} ordinal={d} nodes={d} first={s} last={s} cause={s}", .{
            self.stats.forwards, ordinal, self.nodes.items.len, @tagName(self.nodes.items[0].op), @tagName(self.nodes.items[self.nodes.items.len - 1].op), self.flush_cause,
        });
        self.flush_cause = "?";

        const nodes = self.prepareSegment(ordinal, self.nodes.items) catch |err| {
            for (self.nodes.items) |node| self.discard(node);
            return err;
        };
        const matched_start = if (self.options.profile) monotonicNs() else 0;
        if (self.options.profile) self.stats.prepare_ns += matched_start -| flush_start;
        if (self.options.fuse and self.options.rewrites.len != 0) self.matchRewrites(nodes) catch |err| {
            for (nodes) |node| self.discard(node);
            return err;
        };
        if (self.options.profile) self.stats.match_ns += monotonicNs() -| matched_start;

        if (self.options.executor.begin_segment) |begin_segment| {
            begin_segment(self.options.executor.ctx, nodes.len) catch |err| {
                for (nodes) |node| self.discard(node);
                return err;
            };
        }
        defer if (self.options.executor.end_segment) |end_segment| end_segment(self.options.executor.ctx);

        const place = if (self.key) |key| frameKey(key, ordinal) else 0;
        const skip = self.key != null and self.skip_frame.remove(place);
        // Only a keyed forward can be rerun if its frame fails.
        const may_frame = self.options.frames and self.key != null and self.frames_ready and self.options.executor.begin_segment == null and !skip and !self.frameRefused(ordinal);
        // Uploads read only host data, so they can run before the frame
        // opens: a device recording (a CUDA graph) cannot hold host copies.
        // They run first in every run of a keyed forward, framed or not, so
        // the forward allocates in one order: the arena layout recorded
        // unframed is the one a framed run replays.
        const hoist_uploads = self.options.frames and self.key != null and self.options.executor.begin_segment == null;
        if (hoist_uploads) for (nodes) |node| {
            if (node.done or node.inputs.len != 0 or node.extra.len != 0 or !isUpload(node.op)) continue;
            self.replayBreak("an upload inside the forward");
            self.runNode(node) catch |err| {
                for (nodes) |other| if (!other.done) self.discard(other);
                return err;
            };
            node.done = true;
            self.produced(node.out, true);
        };
        const pre_start = if (self.options.profile) monotonicNs() else 0;
        defer if (self.options.profile) {
            self.stats.pre_ns += self.pre_end -| pre_start;
        };
        self.pre_end = pre_start;
        // The step reaches every frame of a step's forward: one that will not
        // relaunch still settles the step's KV growth before its capture.
        var frame: ops.ComputeBackend.PlanSegmentFrame = .{ .key = place, .step = self.step };
        var survivors: []*Handle = &.{};
        if (may_frame and self.inner.vtable.regions.plan_segment.relaunch != null and self.segmentStatic(nodes)) static: {
            const key = self.staticKey(place, nodes) orelse break :static;
            if (try self.segmentBoundary(nodes, &frame, &survivors)) {
                frame.key = key;
                frame.step = self.step;
                const relaunch_start = if (self.options.profile) monotonicNs() else 0;
                defer if (self.options.profile) {
                    self.stats.relaunch_ns += monotonicNs() -| relaunch_start;
                };
                const relaunched = self.relaunch(nodes, &frame, survivors) catch |err| {
                    for (nodes) |other| if (!other.done) self.discard(other);
                    return err;
                };
                if (relaunched) return;
                if (relaunchDiagEnabled() and self.relaunch_diag_logged < 8) {
                    self.relaunch_diag_logged += 1;
                    std.log.info("plan: static segment at place={x} key={x} did not relaunch; falls to the regular framed path", .{ place, key });
                }
            }
        }
        // A segment run by its calls cannot be replayed without them.
        self.replayBreak("a segment that did not relaunch");
        const continued = self.carried_frame;
        if (continued) {
            // The carried frame takes this segment; its compute scope was
            // closed for the borrowed call.
            self.carried_frame = false;
            self.frame_scope = self.inner.decoderRuntimeBeginPlannedComputeScope() catch false;
            if (self.frame_scope and self.options.parallel_row_kernels) self.inner.decoderRuntimeSetParallelRowKernels(true);
        }
        const begin_start = if (self.options.profile) monotonicNs() else 0;
        if (self.options.profile) self.pre_end = begin_start;
        const framed = continued or (may_frame and self.beginFrame(nodes, &frame));
        if (self.options.profile) self.stats.frame_begin_ns += monotonicNs() -| begin_start;
        errdefer if (framed) self.cancelFrame();
        // The forward that records the device arena's layout runs unframed;
        // its step segments run as their frames will (`rehearse`), so the
        // replayed steps ask for what it recorded.
        const rehearsing = !framed and self.rehearses(nodes) and rehearse: {
            self.inner.vtable.regions.plan_segment.rehearse.?(self.inner.ptr, self.step) catch break :rehearse false;
            break :rehearse true;
        };
        defer if (rehearsing) self.inner.vtable.regions.plan_segment.rehearse.?(self.inner.ptr, null) catch {};

        var failure: ?anyerror = null;
        var failed_op: ?Op = null;
        const stream_every = if (framed and self.frame_scope) self.streamInterval() else 0;
        // The device has been idle since the previous frame's readback, and
        // an idle device clocks down within a few hundred microseconds. The
        // first part is short so that it gets work soonest.
        var stream_at = if (stream_every != 0) @max(1, stream_every / 4) else 0;
        var unstreamed: usize = 0;
        for (nodes, 0..) |node, index| {
            if (failure == null) failed_op = node.op;
            // The device starts on the frame while the host is still
            // encoding it, rather than idling until the last call.
            if (stream_every != 0 and unstreamed >= stream_at and failure == null and !node.done and !node.absorbed) {
                self.inner.decoderRuntimeStreamFrame();
                unstreamed = 0;
                stream_at = stream_every;
            }
            if (node.done) {
                self.releaseInputs(node, false);
                continue;
            }
            if (failure != null) {
                if (node.rewrite) |chain| {
                    for (chain.nodes[0 .. chain.nodes.len - 1]) |absorbed| self.discard(absorbed);
                }
                if (!node.absorbed) self.discard(node);
                continue;
            }
            // Runs with its chain's last node.
            if (node.absorbed) continue;
            if (node.rewrite) |chain| {
                self.runRewrite(chain, index + 1 < nodes.len) catch |err| {
                    failure = err;
                };
                _ = self.scratch.reset(.retain_capacity);
                unstreamed += chain.nodes.len;
                continue;
            }
            const fused = if (self.options.fuse and node.fuse != null) self.tryFuse(nodes, index) catch |err| blk: {
                failure = err;
                break :blk false;
            } else false;
            if (failure != null) {
                self.discard(node);
                continue;
            }
            if (!fused) self.runNode(node) catch |err| {
                // The caller sees only the error of the call that flushed,
                // and may take a fallback that hides it.
                if (err != error.PlanDiverged) std.log.warn("plan: {s} failed in segment {d}: {s}", .{ @tagName(node.op), ordinal, @errorName(err) });
                failure = err;
                self.discard(node);
                continue;
            };
            const post_start = if (self.options.profile) monotonicNs() else 0;
            _ = self.scratch.reset(.retain_capacity);
            if (!fused) {
                self.produced(node.out, index + 1 < nodes.len);
                for (node.extra) |other| self.produced(other, index + 1 < nodes.len);
            }
            self.releaseInputs(node, index + 1 < nodes.len);
            if (self.options.profile) self.stats.post_ns += monotonicNs() -| post_start;
            unstreamed += 1;
        }
        if (failure) |err| {
            if (err == error.PlanDiverged) if (self.key) |key| self.forget(key);
            // A node can fail because the frame cannot record it (a CUDA
            // stream capture refuses host copies). Rerun the forward with
            // this segment unframed; a genuine failure recurs there.
            if (framed and self.declineFrame(ordinal)) {
                self.declined_op = failed_op;
                self.declined_error = err;
                return error.PlanDiverged;
            }
            return err;
        }
        if (framed and self.options.carry_frames and self.flush_for_borrowed and !self.segment_submission and !self.pipelined) {
            // Hand the device what is encoded and keep the frame for the
            // borrowed call and the segment after it.
            self.endFrameScope();
            self.inner.decoderRuntimeStreamFrame();
            self.carried_frame = true;
            return;
        }
        if (framed) {
            const outputs: ?[]const CT = if (frame.relaunchable) self.frameOutputs(survivors) else null;
            const submit_start = if (self.options.profile) monotonicNs() else 0;
            defer if (self.options.profile) {
                self.stats.submit_ns += monotonicNs() -| submit_start;
            };
            self.submitFrame(outputs) catch |err| {
                // Nothing of the segment ran; rerun the forward without it.
                if (self.declineFrame(ordinal)) {
                    self.declined_op = null;
                    self.declined_error = err;
                    return error.PlanDiverged;
                }
                return err;
            };
            self.stats.frames += 1;
            if (self.key != null) _ = self.no_frame.remove(place);
        } else {
            // An unframed segment (the forward that records the backend's
            // arena layout) stages where the backend can outside a frame.
            self.stageSubmittedToken();
        }
    }

    /// How many calls a command frame encodes before the device is handed
    /// them; 0 keeps each frame whole until it is submitted.
    fn streamInterval(self: *PlanCompute) usize {
        if (self.stream_interval) |interval| return interval;
        const default_interval: usize = 32;
        self.stream_interval = default_interval;
        return default_interval;
    }

    /// `ANTFLY_INFERENCE_PLAN_TRACE_SEGMENTS=<n>` logs each segment of the
    /// plan's `n`th forward: its size, its first and last call, and what
    /// ended it.
    fn traceSegments(self: *PlanCompute) bool {
        if (self.trace_segments_forward == null) {
            const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_TRACE_SEGMENTS") orelse "";
            self.trace_segments_forward = std.fmt.parseInt(u64, value, 10) catch 0;
        }
        const forward = self.trace_segments_forward.?;
        return forward != 0 and self.stats.forwards == forward;
    }

    var blocked_diag_logged: u8 = 0;

    fn relaunchDiagEnabled() bool {
        const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return false;
        return std.mem.eql(u8, value, "1");
    }

    /// A guided segment whose calls are the same in every run under its
    /// frame key (`staticKey`). A call that took one of the forward's
    /// dynamic scalars must be one the backend runs from device scalars in
    /// a decode step; uploads, which run before the frame, may take
    /// anything. A rewrite runs the same way each time its calls do.
    fn segmentStatic(self: *PlanCompute, nodes: []*Node) bool {
        if (self.options.earlier_by_order) return false;
        if (self.guide == null or !self.guide_ok) {
            if (relaunchDiagEnabled() and self.relaunch_diag_logged < 8) {
                self.relaunch_diag_logged += 1;
                std.log.info("plan: segment not offered for relaunch: guide={s} guide_ok={}", .{ if (self.guide == null) "none" else "present", self.guide_ok });
            }
            return false;
        }
        var live: usize = 0;
        for (nodes) |node| {
            if (node.done) continue;
            if (node.opaque_host or (node.steps and (self.step == null or !self.step_ops.contains(node.op)))) {
                if (relaunchDiagEnabled() and self.relaunch_blocked != node.op and blocked_diag_logged < 8) {
                    blocked_diag_logged += 1;
                    std.log.info("plan: segment kept from relaunch by {s} ({s})", .{ @tagName(node.op), if (node.opaque_host) "host data" else if (self.step == null) "step values outside a step" else "step values, not a step op" });
                }
                self.relaunch_blocked = node.op;
                return false;
            }
            live += 1;
        }
        if (live < 2 and relaunchDiagEnabled() and self.relaunch_diag_logged < 8) {
            self.relaunch_diag_logged += 1;
            std.log.info("plan: segment not offered for relaunch: only {d} live node(s) of {d}", .{ live, nodes.len });
        }
        return live >= 2;
    }

    /// Whether a segment of a forward recording the device arena runs as a
    /// decode step's frame would (`PlanSegmentRegion.rehearse`): a guided
    /// step segment a replayed forward may relaunch.
    fn rehearses(self: *PlanCompute, nodes: []*Node) bool {
        if (self.step == null or self.frames_ready or !self.options.device_arena or !self.options.frames) return false;
        if (self.key == null or self.options.executor.begin_segment != null) return false;
        if (self.inner.vtable.regions.plan_segment.rehearse == null or self.inner.vtable.regions.plan_segment.relaunch == null) return false;
        return self.segmentStatic(nodes);
    }

    /// The key of a relaunchable frame: the segment's place in its forward
    /// and what its calls are, with the host data their signatures hold
    /// only by length. A forward whose calls change so gets another frame
    /// rather than a recording of the old ones. Null once that happened
    /// more than `max_static_key_changes` times at one place.
    fn staticKey(self: *PlanCompute, place: u64, nodes: []*Node) ?u64 {
        var hasher = std.hash.Wyhash.init(place);
        for (nodes) |node| {
            if (node.done) continue;
            hasher.update(std.mem.asBytes(&node.sig));
            hasher.update(std.mem.asBytes(&node.host_hash));
        }
        const key = hasher.final();
        const entry = self.static_keys.getOrPut(self.allocator, place) catch return null;
        if (!entry.found_existing) {
            entry.value_ptr.* = .{ .last = key };
            return key;
        }
        const known = entry.value_ptr;
        if (known.changes > max_static_key_changes) return null;
        if (known.last != key) {
            if (relaunchDiagEnabled() and self.relaunch_diag_logged < 8) {
                self.relaunch_diag_logged += 1;
                std.log.info("plan: static key changed at place={x} change={d} old={x} new={x}", .{ place, known.changes + 1, known.last, key });
            }
            known.last = key;
            known.changes += 1;
            if (known.changes > max_static_key_changes) {
                self.stats.unstable_frames += 1;
                return null;
            }
        }
        return key;
    }

    /// The frame's inputs (tensors made before the segment, in first-use
    /// order, and whether the segment frees each) and the results that
    /// outlive it. False when an operand has no tensor to name.
    fn segmentBoundary(self: *PlanCompute, nodes: []*Node, frame: *ops.ComputeBackend.PlanSegmentFrame, survivors: *[]*Handle) !bool {
        const arena = self.arena.allocator();
        var inputs: std.ArrayList(CT) = .empty;
        var dying: std.ArrayList(bool) = .empty;
        var seen: std.AutoHashMapUnmanaged(*Handle, void) = .empty;
        var kept: std.ArrayList(*Handle) = .empty;
        var staged: std.ArrayList(bool) = .empty;
        // Operands of entries that mutate or depend on residency are never
        // staged: their writes must land in the tensor itself.
        var touched: std.AutoHashMapUnmanaged(*Handle, void) = .empty;
        if (self.options.foreign_by_order) for (nodes) |node| {
            if (node.done or !mutatesOperands(node.op)) continue;
            for (node.inputs) |input| try touched.put(arena, input, {});
        };
        for (nodes) |node| {
            if (node.done) continue;
            for (node.inputs) |input| {
                if (input.pending) continue;
                if ((try seen.getOrPut(arena, input)).found_existing) continue;
                const tensor = input.inner orelse return false;
                try inputs.append(arena, tensor);
                const dies = input.freed and !input.external and !input.persistent;
                try dying.append(arena, dies);
                try staged.append(arena, self.options.foreign_by_order and input.external and !input.persistent and !dies and !touched.contains(input));
            }
            if (!node.out.freed) try kept.append(arena, node.out);
            for (node.extra) |other| if (!other.freed) try kept.append(arena, other);
        }
        frame.relaunchable = true;
        frame.inputs = inputs.items;
        frame.dying = dying.items;
        if (self.options.foreign_by_order) frame.staged = staged.items;
        survivors.* = kept.items;
        return true;
    }

    /// Whether `op` may write an operand or answers by its residency, so a
    /// frame must read that operand in place (`PlanSegmentFrame.staged`).
    fn mutatesOperands(op: Op) bool {
        const table = comptime blk: {
            @setEvalBranchQuota(400_000);
            const all = std.enums.values(Op);
            var flags: [all.len]bool = undefined;
            for (all, 0..) |each, index| {
                const name = @tagName(each);
                const behavior = traits.entry(each).behavior;
                // Entries that reuse or fill an operand's storage say so in
                // their names.
                const named = std.mem.indexOf(u8, name, "Consume") != null or std.mem.indexOf(u8, name, "InPlace") != null or
                    std.mem.indexOf(u8, name, "Into") != null or std.mem.indexOf(u8, name, "Write") != null or
                    std.mem.indexOf(u8, name, "write") != null or std.mem.indexOf(u8, name, "copy") != null or
                    std.mem.indexOf(u8, name, "Copy") != null or std.mem.indexOf(u8, name, "Cache") != null;
                flags[index] = (behavior != .pure and behavior != .ordinary) or named;
            }
            break :blk flags;
        };
        return table[@backingInt(op)];
    }

    /// The tensors of `survivors` after the segment ran, or null when one
    /// has none: the frame cannot be relaunched.
    fn frameOutputs(self: *PlanCompute, survivors: []*Handle) ?[]const CT {
        const outputs = self.arena.allocator().alloc(CT, survivors.len) catch return null;
        for (survivors, outputs) |handle, *slot| slot.* = handle.inner orelse return null;
        return outputs;
    }

    /// Run the segment by relaunching its recorded frame: the backend
    /// makes the results, the plan does its bookkeeping as if each node
    /// had run. False when the backend declines.
    fn relaunch(self: *PlanCompute, nodes: []*Node, frame: *const ops.ComputeBackend.PlanSegmentFrame, survivors: []*Handle) !bool {
        const outputs = try self.arena.allocator().alloc(CT, survivors.len);
        const launch = self.inner.vtable.regions.plan_segment.relaunch.?;
        if (!try launch(self.inner.ptr, frame, outputs)) return false;
        for (survivors, outputs) |handle, tensor| handle.inner = tensor;
        self.recordReplayFrame(nodes, frame, survivors);
        self.stageSubmittedToken();
        for (nodes, 0..) |node, index| {
            const early = index + 1 < nodes.len;
            if (!node.done) {
                self.produced(node.out, early);
                for (node.extra) |other| self.produced(other, early);
            }
            self.releaseInputs(node, early);
        }
        self.stats.relaunched += 1;
        self.stats.frames += 1;
        return true;
    }

    /// Entries that make a tensor from host data alone: they read no tensor.
    fn isUpload(op: Op) bool {
        return switch (op) {
            .fromFloat32Shape, .fromInt32Shape, .fromFloat32 => true,
            else => false,
        };
    }

    fn frameKey(key: u64, ordinal: u32) u64 {
        return key ^ (@as(u64, ordinal) +% 1) *% 0x9e3779b97f4a7c15;
    }

    const max_frame_attempts = 3;

    fn frameRefused(self: *const PlanCompute, ordinal: u32) bool {
        const key = self.key orelse return false;
        const failures = self.no_frame.get(frameKey(key, ordinal)) orelse return false;
        return failures >= max_frame_attempts;
    }

    /// Count a failed frame for this forward's segment `ordinal`; the
    /// forward reruns. False outside a keyed forward, which cannot be rerun.
    fn declineFrame(self: *PlanCompute, ordinal: u32) bool {
        const key = self.key orelse return false;
        const entry = self.no_frame.getOrPut(self.allocator, frameKey(key, ordinal)) catch return false;
        entry.value_ptr.* = if (entry.found_existing) entry.value_ptr.* +| 1 else 1;
        self.skip_frame.put(self.allocator, frameKey(key, ordinal), {}) catch {};
        self.frame_declined = true;
        self.stats.declined_frames += 1;
        return true;
    }

    /// Whether a frame was declined since the last call: a forward that
    /// diverged for that reason is worth rerunning.
    pub fn takeFrameDeclined(self: *PlanCompute) bool {
        defer self.frame_declined = false;
        return self.frame_declined;
    }

    /// Open a command frame for a segment worth batching.
    /// A backend's own segment submission (`regions.plan_segment`, a CUDA
    /// graph) is preferred to a command frame.
    fn beginFrame(self: *PlanCompute, nodes: []*Node, frame: *const ops.ComputeBackend.PlanSegmentFrame) bool {
        const live = nodes.len;
        if (live < 2) return false;
        if (self.inner.vtable.regions.plan_segment.begin) |begin_segment| {
            self.segment_submission = begin_segment(self.inner.ptr, frame) catch false;
            return self.segment_submission;
        }
        if (self.inner.decoderRuntimeHasActiveFrame()) return false;
        if (self.options.resident_batch_frames) {
            self.resident_frame = self.inner.residentTrainingBeginBatch() catch false;
            return self.resident_frame;
        }
        if (!(self.inner.decoderRuntimeBeginFrame() catch false)) return false;
        // One compute scope for the frame: calls that would each open and
        // close their own pass share it.
        self.frame_scope = self.inner.decoderRuntimeBeginPlannedComputeScope() catch false;
        // A plan frame answers to the plan's own parity checks, not to a
        // recorded token history, so its single rows may reduce in parallel.
        if (self.frame_scope and self.options.parallel_row_kernels) self.inner.decoderRuntimeSetParallelRowKernels(true);
        return true;
    }

    /// A backend that launches a segment without waiting for it (a CUDA
    /// graph) stages the token behind the launch, on the same stream.
    fn stageSubmittedToken(self: *PlanCompute) void {
        for (self.token_stages[0..self.token_stage_len]) |*stage| if (!stage.staged) if (stage.handle.inner) |tensor| {
            stage.staged = self.inner.decoderRuntimeStageToken(tensor, stage.slot);
        };
    }

    fn endFrameScope(self: *PlanCompute) void {
        if (!self.frame_scope) return;
        self.frame_scope = false;
        if (self.options.parallel_row_kernels and !self.forward_parallel_rows) self.inner.decoderRuntimeSetParallelRowKernels(false);
        self.inner.decoderRuntimeEndPlannedComputeScope();
    }

    fn submitFrame(self: *PlanCompute, outputs: ?[]const CT) !void {
        if (self.resident_frame) {
            self.resident_frame = false;
            return self.inner.residentTrainingEndBatch(true);
        }
        if (self.segment_submission) {
            self.segment_submission = false;
            if (self.inner.vtable.regions.plan_segment.submit) |submit| try submit(self.inner.ptr, outputs);
            self.stageSubmittedToken();
            return;
        }
        self.endFrameScope();
        for (self.token_stages[0..self.token_stage_len]) |*stage| if (!stage.staged) if (stage.handle.inner) |tensor| {
            stage.staged = self.inner.decoderRuntimeStageToken(tensor, stage.slot);
        };
        if (self.pipelined) {
            // The host encoded this frame while its predecessor ran. Its
            // commands go to the device now, behind the predecessor's: held
            // until the host has seen that one finish, they left the device
            // idle between every two steps (Metal, M4 Max, same token ids:
            // Gemma 4 E2B 127.0 -> 133.3 tok/s at 4k, Qwen3-0.6B 225.8 ->
            // 243.8, SmolLM2-135M 365.2 -> 426.0). The frame itself is still
            // submitted after the wait. A backend without command streaming
            // (CUDA plans submit segments above) has no such entry.
            self.inner.decoderRuntimeStreamFrameAhead();
            try self.inner.decoderRuntimeWaitSubmittedFrame();
            return self.inner.decoderRuntimeSubmitFrame();
        }
        if (self.readback) |handle| if (handle.inner) |tensor| self.inner.decoderRuntimeStageReadback(tensor);
        return self.inner.decoderRuntimeSubmitAndWaitFrame();
    }

    /// Submit frames without waiting for them (`decoderRuntimeSubmitFrame`).
    /// Turning it off waits for the frame in flight.
    pub fn setPipelined(self: *PlanCompute, pipelined: bool) !void {
        if (self.pipelined and !pipelined) try self.inner.decoderRuntimeWaitSubmittedFrame();
        self.pipelined = pipelined;
    }

    /// Wait for the frame a pipelined forward submitted.
    pub fn waitSubmitted(self: *PlanCompute) !void {
        try self.inner.decoderRuntimeWaitSubmittedFrame();
    }

    /// Have the frame that computes `tensor` copy its first value into token
    /// slot `slot` (`decoderRuntimeStageToken`). `takeTokenStaged` says
    /// whether every frame did; the values are read once that frame has
    /// finished. Several values can be staged in one forward.
    pub fn stageToken(self: *PlanCompute, tensor: CT, slot: usize) !void {
        if (self.token_stage_len == max_token_stages) return error.UnsupportedOperation;
        const handle = try handleOf(tensor);
        var stage: TokenStage = .{ .handle = handle, .slot = slot };
        // Computed already (an unguided forward runs an optional entry at
        // once): a backend that stages outside a frame stages it now.
        if (!handle.pending) if (handle.inner) |inner| {
            stage.staged = self.inner.decoderRuntimeStageToken(inner, slot);
        };
        self.token_stages[self.token_stage_len] = stage;
        self.token_stage_len += 1;
    }

    /// Whether the frames took every value staged with `stageToken`, and
    /// forget the requests.
    pub fn takeTokenStaged(self: *PlanCompute) bool {
        var staged = self.token_stage_len > 0;
        for (self.token_stages[0..self.token_stage_len]) |stage| staged = staged and stage.staged;
        self.token_stage_len = 0;
        return staged;
    }

    /// Submit a frame carried past a borrowed call (`carry_frames`) when no
    /// segment follows it before a host read or the forward's end.
    fn submitCarried(self: *PlanCompute) !void {
        self.carried_frame = false;
        try self.submitFrame(null);
        self.stats.frames += 1;
    }

    fn cancelFrame(self: *PlanCompute) void {
        self.carried_frame = false;
        if (self.resident_frame) {
            self.resident_frame = false;
            self.inner.residentTrainingEndBatch(false) catch {};
            return;
        }
        if (self.segment_submission) {
            self.segment_submission = false;
            if (self.inner.vtable.regions.plan_segment.cancel) |cancel| cancel(self.inner.ptr) catch {};
            return;
        }
        self.endFrameScope();
        self.inner.decoderRuntimeCancelFrame() catch {};
    }

    fn requirePredicted(self: *PlanCompute, comptime op: Op, stored: *const Wrapper(op).Arguments, result: ?CT) !CT {
        return result orelse {
            self.outcomes.put(self.allocator, self.outcomeKey(Wrapper(op).shapeKey(stored)), .mixed) catch {};
            self.mispredictions += 1;
            if (self.options.guides) |guides| guides.noteEntry(op, self.band, true);
            return error.PlanDiverged;
        };
    }

    // Only the instruction survives specialization. All data, including
    // dynamic row counts, comes from the current segment. Plan handles keep
    // their ordinary lifetime rules even when the interpreter can donate.
    fn executeTensor(self: *PlanCompute, node: *Node) anyerror!void {
        const lhs = node.inputs[0].inner orelse return error.PlanValueUnavailable;
        self.stats.ir_tensor_calls += 1;
        node.out.inner = switch (node.instruction) {
            .convert_dtype => blk: {
                node.out.matrix = node.inputs[0].matrix;
                if (node.op == .roundBf16F32) {
                    const round: *const Wrapper(.roundBf16F32).Arguments = @ptrCast(@alignCast(node.args));
                    break :blk try self.requirePredicted(.roundBf16F32, round, try self.inner.tryRoundBf16F32(lhs));
                }
                const args: *const Wrapper(.convertDType).Arguments = @ptrCast(@alignCast(node.args));
                break :blk try self.requirePredicted(.convertDType, args, try dispatch.convert(&self.inner, lhs, args[2]));
            },
            .fused_embedding_lookup => blk: {
                if (node.op == .embeddingLookup) {
                    const args: *const Wrapper(.embeddingLookup).Arguments = @ptrCast(@alignCast(node.args));
                    node.out.matrix = .{ std.math.cast(u32, args[3]) orelse 0, std.math.cast(u32, args[4]) orelse 0 };
                    break :blk try dispatch.embedding(&self.inner, lhs, args[2], args[3], args[4]);
                }
                const args: *const Wrapper(.embeddingLookupTensor).Arguments = @ptrCast(@alignCast(node.args));
                node.out.matrix = .{ std.math.cast(u32, args[3]) orelse 0, std.math.cast(u32, args[4]) orelse 0 };
                const ids = node.inputs[1].inner orelse return error.PlanValueUnavailable;
                break :blk try self.requirePredicted(.embeddingLookupTensor, args, try dispatch.embeddingTensor(&self.inner, lhs, ids, args[3], args[4]));
            },
            .fused_rope => blk: {
                const args: *const Wrapper(.rope).Arguments = @ptrCast(@alignCast(node.args));
                break :blk try dispatch.rotary(&self.inner, lhs, args[2], args[3], args[4], args[5], args[6], args[7], args[8]);
            },
            .fused_segment_attention => switch (node.op) {
                inline .segmentAttention, .segmentAttentionGrouped => |op| blk: {
                    const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                    const request = try translateOperand(self, @TypeOf(args[4]), args[4]);
                    const k = node.inputs[1].inner orelse return error.PlanValueUnavailable;
                    const v = node.inputs[2].inner orelse return error.PlanValueUnavailable;
                    break :blk try dispatch.segment(&self.inner, lhs, k, v, request);
                },
                else => unreachable,
            },
            .fused_sdpa, .fused_causal_self_attention, .fused_gqa_causal_attention => blk: {
                const k = node.inputs[1].inner orelse return error.PlanValueUnavailable;
                const v = node.inputs[2].inner orelse return error.PlanValueUnavailable;
                const bias = if (node.inputs.len == 4) node.inputs[3].inner orelse return error.PlanValueUnavailable else null;
                switch (node.op) {
                    .gqaPagedAttention => {
                        const args: *const Wrapper(.gqaPagedAttention).Arguments = @ptrCast(@alignCast(node.args));
                        const ctx = try translateOperand(self, ops.AttentionContext, args[5]);
                        const rows = std.math.mul(usize, args[6], ctx.query_sequence_len) catch 0;
                        const width = std.math.mul(usize, args[7], args[9]) catch 0;
                        node.out.matrix = .{ std.math.cast(u32, rows) orelse 0, std.math.cast(u32, width) orelse 0 };
                        break :blk try dispatch.attention(&self.inner, .{ .paged = .{ .context = ctx, .kv_heads = args[8] } }, lhs, k, v, bias, args[6], ctx.query_sequence_len, args[7], args[9]);
                    },
                    inline .scaledDotProductAttention, .scaledDotProductAttentionFull, .causalSelfAttention, .gqaCausalAttention => |op| {
                        const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                        if (op == .scaledDotProductAttentionFull) break :blk try self.requirePredicted(op, args, try dispatch.fullAttention(&self.inner, lhs, k, v, bias, args[5], args[6], args[7], args[8]));
                        const mode: dispatch.Attention = switch (op) {
                            .scaledDotProductAttention => .{ .dense = args[4] },
                            .gqaCausalAttention => .{ .grouped = args[8] },
                            .causalSelfAttention => .causal,
                            else => unreachable,
                        };
                        const start = if (op == .scaledDotProductAttention) 6 else 5;
                        break :blk try dispatch.attention(&self.inner, mode, lhs, k, v, bias, args[start], args[start + 1], args[start + 2], args[if (op == .gqaCausalAttention) 9 else start + 3]);
                    },
                    else => unreachable,
                }
            },
            inline .fused_linear, .fused_linear_no_bias => |instruction| blk: {
                const op = if (instruction == .fused_linear) Op.linear else Op.linearNoBias;
                const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                const matrix = node.inputs[1].inner orelse return error.PlanValueUnavailable;
                const bias = if (op == .linear) node.inputs[2].inner orelse return error.PlanValueUnavailable else null;
                const start = if (op == .linear) 4 else 3;
                if (Source.projection(op, node, 0)) |a| node.out.matrix = .{ a.rows, a.out_dim };
                break :blk try dispatch.linear(&self.inner, lhs, matrix, bias, args[start], args[start + 1], args[start + 2]);
            },
            inline .fused_layer_norm, .fused_rms_norm => |instruction| blk: {
                const op = if (instruction == .fused_layer_norm) Op.layerNorm else Op.rmsNorm;
                const args: *const Wrapper(op).Arguments = @ptrCast(@alignCast(node.args));
                const scale = node.inputs[1].inner orelse return error.PlanValueUnavailable;
                const shift = if (op == .layerNorm) node.inputs[2].inner orelse return error.PlanValueUnavailable else null;
                const first = if (op == .layerNorm) 4 else 3;
                node.out.matrix = node.inputs[0].matrix;
                break :blk try dispatch.normalize(&self.inner, lhs, scale, shift, args[first], args[first + 1], false);
            },
            else => blk: {
                if (node.inputs.len == 1 or std.meta.eql(node.inputs[0].matrix, node.inputs[1].matrix)) node.out.matrix = node.inputs[0].matrix;
                break :blk try dispatch.elementwise(node.instruction, &self.inner, lhs, if (node.inputs.len == 2) node.inputs[1].inner else null, false);
            },
        };
    }

    fn runNode(self: *PlanCompute, node: *Node) anyerror!void {
        running_op = node.op;
        defer running_op = null;
        if (!self.options.profile) return node.exec(self, node);
        const start = monotonicNs();
        defer {
            self.noteProfile(node.op, start);
            self.stats.exec_ns += monotonicNs() -| start;
        }
        return node.exec(self, node);
    }

    /// Charge the time since `start` to `op`. With
    /// `ANTFLY_INFERENCE_PLAN_PROFILE_SYNC=1` an unframed entry waits for the
    /// device first, so the per-op line is device time rather than the
    /// time the host took to queue the entry (frames are left alone: run
    /// with them off for a whole forward's attribution).
    fn noteProfile(self: *PlanCompute, op: Op, start: u64) void {
        if (self.sync_profile and !self.segment_submission and !self.frame_scope) self.inner.synchronize() catch {};
        const at = @backingInt(op);
        self.profile_calls[at] += 1;
        self.profile_ns[at] += monotonicNs() -| start;
    }

    /// The entries that ended segments, most frequent first: where a
    /// forward asks the host for something. `ns` is zero. The caller frees
    /// the slice.
    pub fn segmentBreaks(self: *const PlanCompute, allocator: std.mem.Allocator) ![]OpProfile {
        return callCounts(allocator, &self.eager_by_op);
    }

    /// Actual opaque dispatches, including cold calls whose operands have
    /// no known shape yet. Excludes dead nodes, eager breaks and rewrites.
    /// The caller owns the returned slice.
    pub fn opaqueCalls(self: *const PlanCompute, allocator: std.mem.Allocator) ![]OpProfile {
        return callCounts(allocator, &self.opaque_by_op);
    }

    fn callCounts(allocator: std.mem.Allocator, counts: *const [op_count]u64) ![]OpProfile {
        var out: std.ArrayList(OpProfile) = .empty;
        errdefer out.deinit(allocator);
        for (counts, 0..) |calls, at| {
            if (calls != 0) try out.append(allocator, .{ .op = @fromBackingInt(@intCast(at)), .calls = calls, .ns = 0 });
        }
        std.mem.sort(OpProfile, out.items, {}, struct {
            fn more(_: void, a: OpProfile, b: OpProfile) bool {
                return a.calls > b.calls;
            }
        }.more);
        return out.toOwnedSlice(allocator);
    }

    /// Per-entry totals, slowest first. The caller frees the slice.
    pub fn profile(self: *const PlanCompute, allocator: std.mem.Allocator) ![]OpProfile {
        var out: std.ArrayList(OpProfile) = .empty;
        errdefer out.deinit(allocator);
        for (self.profile_calls, self.profile_ns, 0..) |calls, ns, at| {
            if (calls != 0) try out.append(allocator, .{ .op = @fromBackingInt(@intCast(at)), .calls = calls, .ns = ns });
        }
        std.mem.sort(OpProfile, out.items, {}, struct {
            fn slower(_: void, a: OpProfile, b: OpProfile) bool {
                return a.ns > b.ns;
            }
        }.slower);
        return out.toOwnedSlice(allocator);
    }

    /// The recorded plan of `key` as bytes: a header, then one record per
    /// call. Null when nothing is recorded. The caller frees the slice.
    pub fn exportPlan(self: *PlanCompute, allocator: std.mem.Allocator, key: u64) !?[]u8 {
        const records = self.getPlan(key) orelse return null;
        const out = try allocator.alloc(u8, plan_header_len + records.len * plan_record_len);
        @memcpy(out[0..8], plan_magic);
        std.mem.writeInt(u32, out[8..12], plan_version, .little);
        std.mem.writeInt(u32, out[12..16], @intCast(op_count), .little);
        std.mem.writeInt(u64, out[16..24], interface_hash, .little);
        std.mem.writeInt(u64, out[24..32], records.len, .little);
        for (records, 0..) |record, i| {
            const at = plan_header_len + i * plan_record_len;
            std.mem.writeInt(u64, out[at..][0..8], record.sig, .little);
            out[at + 8] = @intFromBool(record.null_result);
            std.mem.writeInt(u64, out[at + 9 ..][0..8], record.slots, .little);
        }
        return out;
    }

    /// Install a plan exported by a build with the same backend interface.
    /// The first forward under `key` is then guided. A plan from another
    /// interface is rejected; a plan that does not match the forward only
    /// turns the guide off, like any divergence.
    pub fn importPlan(self: *PlanCompute, key: u64, bytes: []const u8) !void {
        if (bytes.len < plan_header_len or !std.mem.eql(u8, bytes[0..8], plan_magic)) return error.PlanFormat;
        if (std.mem.readInt(u32, bytes[8..12], .little) != plan_version) return error.PlanFormat;
        if (std.mem.readInt(u32, bytes[12..16], .little) != op_count) return error.PlanInterfaceChanged;
        if (std.mem.readInt(u64, bytes[16..24], .little) != interface_hash) return error.PlanInterfaceChanged;
        const count = std.math.cast(usize, std.mem.readInt(u64, bytes[24..32], .little)) orelse return error.PlanFormat;
        if ((bytes.len - plan_header_len) / plan_record_len != count or (bytes.len - plan_header_len) % plan_record_len != 0) return error.PlanFormat;
        const records = try self.allocator.alloc(CallRecord, count);
        errdefer self.allocator.free(records);
        for (records, 0..) |*record, i| {
            const at = plan_header_len + i * plan_record_len;
            if (bytes[at + 8] > 1) return error.PlanFormat;
            record.* = .{ .sig = std.mem.readInt(u64, bytes[at..][0..8], .little), .null_result = bytes[at + 8] == 1, .slots = std.mem.readInt(u64, bytes[at + 9 ..][0..8], .little) };
        }
        if (self.options.guides) |guides| {
            defer self.allocator.free(records);
            try guides.put(key, records);
        } else {
            const entry = try self.plans.getOrPut(self.allocator, key);
            if (entry.found_existing) self.allocator.free(entry.value_ptr.*);
            entry.value_ptr.* = records;
        }
        self.stats.imported_plans += 1;
    }

    // ----- internals -----

    fn getPlan(self: *PlanCompute, key: u64) ?[]CallRecord {
        if (self.options.guides) |guides| {
            // The plan's own copy: the shared one may be replaced or evicted
            // while this forward follows it.
            const found = guides.copyInto(key, self.allocator, &self.guide_copy) catch return null;
            return if (found) self.guide_copy.items else null;
        }
        return self.plans.get(key);
    }

    fn putPlan(self: *PlanCompute, key: u64, records: []const CallRecord) !void {
        if (self.options.guides) |guides| return guides.put(key, records);
        const copy = try self.allocator.dupe(CallRecord, records);
        errdefer self.allocator.free(copy);
        const entry = try self.plans.getOrPut(self.allocator, key);
        if (entry.found_existing) self.allocator.free(entry.value_ptr.*);
        entry.value_ptr.* = copy;
    }

    /// A node's result exists now.
    fn produced(self: *PlanCompute, handle: *Handle, early: bool) void {
        handle.pending = false;
        // An effect node's placeholder holds no tensor.
        if (self.guide == null) if (handle.inner) |tensor| self.lifetimes.produced(self.allocator, handle.id, self.measure(tensor)) catch {};
        if (handle.freed and handle.pending_uses == 0) self.release(handle, early);
    }

    fn inChain(self: *const PlanCompute, handle: *const Handle) bool {
        if (self.rewrite_chain.len < 2) return false;
        for (self.rewrite_chain[0 .. self.rewrite_chain.len - 1]) |node| {
            if (node.out == handle) return true;
        }
        return false;
    }

    /// Mark every subgraph the backend's rewrites match. A node joins at
    /// most one. Output nodes are tried from the end of the segment, so a
    /// pattern claims its nodes before a smaller one ending inside it can;
    /// among rules for one output node, the first that matches wins.
    fn matchRewrites(self: *PlanCompute, nodes: []*Node) !void {
        const allocator = self.arena.allocator();
        var matched: [max_pattern_nodes]?*Node = undefined;
        var at = nodes.len;
        while (at > 0) {
            at -= 1;
            const root = nodes[at];
            if (root.done or root.absorbed or root.rewrite != null) continue;
            for (self.options.rewrites) |*rule| {
                const pattern = rule.pattern;
                if (pattern.len == 0 or pattern.len > max_pattern_nodes or pattern[pattern.len - 1].op != root.op) continue;
                if (!matchPattern(pattern, root, nodes, matched[0..pattern.len])) continue;
                const found = try allocator.alloc(*Node, pattern.len);
                for (found, matched[0..pattern.len]) |*slot, node| slot.* = node.?;
                for (found[0 .. found.len - 1]) |node| node.absorbed = true;
                const rewritten = try allocator.create(Rewritten);
                rewritten.* = .{ .rule = rule, .nodes = found };
                root.rewrite = rewritten;
                break;
            }
        }
    }

    const max_pattern_nodes = 16;

    fn matchPattern(pattern: []const PatternNode, root: *Node, nodes: []*Node, matched: []?*Node) bool {
        @memset(matched, null);
        matched[pattern.len - 1] = root;
        var reads: [max_pattern_nodes]u32 = @splat(0);
        var i = pattern.len;
        while (i > 0) {
            i -= 1;
            const node = matched[i] orelse return false;
            // Only the pattern's output node may carry further results
            // (`Node.extra`): a rewrite's apply can fill them in alongside
            // the primary result it returns. An intermediate node's further
            // results are not tracked by the pattern's read counts below, so
            // it still may not have any.
            if (node.op != pattern[i].op or (i != pattern.len - 1 and node.extra.len != 0) or node.done or node.absorbed) return false;
            if (i + 1 != pattern.len and node.rewrite != null) return false;
            for (pattern[i].inputs) |edge| {
                if (edge.from >= i or edge.operand >= node.inputs.len) return false;
                const handle = node.inputs[edge.operand];
                if (!handle.pending) return false;
                const producer = nodes[handle.producer];
                if (matched[edge.from]) |existing| {
                    if (existing != producer) return false;
                } else {
                    // A node matches one pattern node only.
                    for (matched) |other| if (other == producer) return false;
                    matched[edge.from] = producer;
                }
                reads[edge.from] += 1;
            }
        }
        // Every result but the output's and the exported ones' is read only
        // inside the pattern. An exported result has no reader outside the
        // pattern before the output node, where it becomes available.
        for (pattern[0 .. pattern.len - 1], matched[0 .. pattern.len - 1], reads[0 .. pattern.len - 1]) |spec, node, count| {
            const n = node orelse return false;
            if (spec.exported) {
                if (n.out.pending_uses < count) return false;
                var at = n.position + 1;
                while (at < root.position) : (at += 1) {
                    const other = nodes[at];
                    const inside = for (matched) |m| {
                        if (m == other) break true;
                    } else false;
                    if (inside) continue;
                    for (other.inputs) |input| if (input == n.out) return false;
                }
                continue;
            }
            if (!n.out.freed or n.out.pending_uses != count) return false;
        }
        return true;
    }

    /// Run a matched subgraph as its rewrite, or node by node, in segment
    /// order, if it declines.
    fn runRewrite(self: *PlanCompute, chain: *const Rewritten, more: bool) !void {
        const root = chain.nodes[chain.nodes.len - 1];
        const result = blk: {
            self.rewrite_chain = chain.nodes;
            defer self.rewrite_chain = &.{};
            const match = Match{ .plan = self, .nodes = chain.nodes };
            const apply_start = if (self.options.profile) monotonicNs() else 0;
            defer if (self.options.profile) {
                self.stats.rewrite_ns += monotonicNs() -| apply_start;
                if (self.sync_profile) self.noteProfile(root.op, apply_start);
            };
            break :blk chain.rule.apply(&match) catch |err| {
                for (chain.nodes) |node| self.discard(node);
                return err;
            };
        };
        const value = result orelse {
            self.stats.declined_rewrites += 1;
            const order = try self.arena.allocator().dupe(*Node, chain.nodes);
            std.sort.pdq(*Node, order, {}, struct {
                fn less(_: void, a: *Node, b: *Node) bool {
                    return a.position < b.position;
                }
            }.less);
            for (order, 0..) |node, i| {
                self.runNode(node) catch |err| {
                    for (order[i..]) |rest| self.discard(rest);
                    return err;
                };
                node.done = true;
                self.produced(node.out, more);
                for (node.extra) |other| self.produced(other, more);
                self.releaseInputs(node, more);
            }
            return;
        };
        self.stats.rewritten_nodes += chain.nodes.len;
        root.out.inner = value;
        const intermediates = chain.nodes[0 .. chain.nodes.len - 1];
        const pattern = chain.rule.pattern;
        for (intermediates, pattern[0 .. pattern.len - 1]) |node, spec| {
            if (spec.exported and node.out.inner == null) return error.PlanRewriteMismatch;
        }
        for (chain.nodes) |node| {
            node.done = true;
            for (node.inputs) |input| {
                const internal = for (intermediates, pattern[0 .. pattern.len - 1]) |other, spec| {
                    if (other.out == input) break !spec.exported;
                } else false;
                if (internal) continue;
                input.pending_uses -= 1;
                if (input.pending) continue;
                if (input.freed and input.pending_uses == 0) self.release(input, more);
            }
        }
        // Never materialized, but for the exported results.
        for (intermediates, pattern[0 .. pattern.len - 1]) |node, spec| {
            if (spec.exported) self.produced(node.out, more) else self.destroyHandle(node.out);
        }
        self.produced(root.out, more);
        // A rewrite of a multi-output root (e.g. `linearTriple`) fills in
        // `root.extra` itself, alongside the primary result it returns.
        for (root.extra) |other| self.produced(other, more);
    }

    fn tryFuse(self: *PlanCompute, nodes: []*Node, index: usize) !bool {
        const node = nodes[index];
        if (node.extra.len != 0 or !node.out.freed or node.out.pending_uses != 1) return false;
        if (node.consumer == call_ir.external) return false;
        const consumer = nodes[node.consumer];
        if (consumer.done) return false;
        if (consumer.extra.len != 0 or consumer.absorbed or consumer.rewrite != null) return false;
        if (self.options.executor.allow_fusion) |allow| {
            if (!allow(self.options.executor.ctx, node.op, consumer.op)) return false;
        }
        const fuse_start = if (self.sync_profile) monotonicNs() else 0;
        if (!try node.fuse.?(self, node, consumer)) return false;
        if (self.sync_profile) self.noteProfile(consumer.op, fuse_start);
        self.stats.fused_nodes += 1;
        consumer.done = true;
        consumer.out.pending = false;
        if (self.guide == null) self.lifetimes.produced(self.allocator, consumer.out.id, self.measure(consumer.out.inner.?)) catch {};
        // The intermediate was never materialized.
        node.out.pending_uses = 0;
        const at = std.mem.indexOfScalar(*Handle, consumer.inputs, node.out).?;
        consumer.inputs[at] = consumer.inputs[consumer.inputs.len - 1];
        consumer.inputs.len -= 1;
        self.destroyHandle(node.out);
        if (consumer.out.freed and consumer.out.pending_uses == 0) self.release(consumer.out, true);
        return true;
    }

    fn releaseInputs(self: *PlanCompute, node: *Node, early: bool) void {
        for (node.inputs) |input| {
            input.pending_uses -= 1;
            if (input.freed and input.pending_uses == 0 and !input.pending) self.release(input, early);
        }
    }

    /// Free a tensor the caller already let go of.
    fn release(self: *PlanCompute, handle: *Handle, early: bool) void {
        if (handle.magic != handle_magic or handle.persistent) return;
        if (handle.inner) |tensor| {
            if (!handle.external) {
                const free_start = if (self.options.profile) monotonicNs() else 0;
                self.recordReplayFree(tensor);
                self.inner.vtable.freeTensor(self.inner.ptr, tensor);
                if (self.options.profile) self.stats.free_ns += monotonicNs() -| free_start;
            }
            if (self.guide == null) self.lifetimes.released(self.allocator, handle.id) catch {};
            if (early) self.stats.early_frees += 1;
        }
        self.destroyHandle(handle);
    }

    /// Drop a node that will not run.
    fn discard(self: *PlanCompute, node: *Node) void {
        for (node.inputs) |input| {
            if (input.pending_uses > 0) input.pending_uses -= 1;
            if (input.freed and input.pending_uses == 0 and !input.pending) self.release(input, false);
        }
        // A later node of the same failed segment may still read this
        // output; its own discard releases it once no reader is left.
        node.out.pending = false;
        if (node.out.freed and node.out.pending_uses == 0) self.release(node.out, false);
        for (node.extra) |other| {
            other.pending = false;
            if (other.freed and other.pending_uses == 0) self.release(other, false);
        }
    }

    fn newHandle(self: *PlanCompute) !*Handle {
        const handle = self.spare_handles.pop() orelse try self.allocator.create(Handle);
        handle.* = .{ .id = self.next_id };
        self.next_id += 1;
        return handle;
    }

    /// The plan's weight handles. A `persistent` entry's result is the
    /// plan's own tensor of the wrapped backend, freed here.
    fn dropWeights(self: *PlanCompute) void {
        var it = self.weights.valueIterator();
        while (it.next()) |handle| {
            if (!handle.*.external) if (handle.*.inner) |tensor| self.inner.vtable.freeTensor(self.inner.ptr, tensor);
            self.destroyHandle(handle.*);
        }
    }

    /// A `persistent` entry: run once per plan for its operands, then the
    /// same handle. Its operands are host data only (checked at comptime).
    fn persistentHandle(self: *PlanCompute, id: u64, tensor: CT) !CT {
        const handle = try self.allocator.create(Handle);
        handle.* = .{ .id = id, .inner = tensor, .persistent = true };
        try self.weights.put(self.allocator, id, handle);
        return @ptrCast(handle);
    }

    fn destroyHandle(self: *PlanCompute, handle: *Handle) void {
        handle.magic = 0;
        // Kept for the next call's result: a step makes and frees the same
        // few dozen handles every time.
        if (self.spare_handles.items.len < max_spare_handles) {
            self.spare_handles.append(self.allocator, handle) catch return self.allocator.destroy(handle);
            return;
        }
        self.allocator.destroy(handle);
    }

    const max_spare_handles = 1024;

    /// The handle of an operand: the plan's own, or, with `adopt_foreign`,
    /// one standing for a tensor of the wrapped backend.
    fn operandHandle(self: *PlanCompute, tensor: CT) Error!*Handle {
        return handleOf(tensor) catch |err| {
            if (err != error.PlanForeignTensor or !self.options.adopt_foreign) return err;
            const address = @intFromPtr(tensor);
            if (self.foreign.get(address)) |handle| return handle;
            const handle = try self.allocator.create(Handle);
            errdefer self.allocator.destroy(handle);
            const role = self.foreign_roles.get(address);
            const name: u64 = if (role) |value| value else if (self.options.foreign_by_order) self.foreign.count() else address;
            const seed: u64 = if (role != null) 0x726f6c65 else if (self.options.foreign_by_order) 0x6f72646572 else 0x61646f7074;
            handle.* = .{
                .id = (std.hash.Wyhash.hash(seed, std.mem.asBytes(&name)) >> 2) | (@as(u64, 1) << 62),
                .inner = tensor,
                .external = true,
                .fixed_identity = true,
            };
            try self.foreign.put(self.allocator, address, handle);
            return handle;
        };
    }

    fn handleOf(tensor: CT) Error!*Handle {
        const handle: *Handle = @ptrCast(@alignCast(tensor));
        if (handle.magic != handle_magic) return error.PlanForeignTensor;
        return handle;
    }

    /// `localId`, or with `earlier_by_order` the read order of a tensor an
    /// earlier forward made.
    fn signatureId(self: *PlanCompute, handle: *const Handle) u64 {
        if (self.options.earlier_by_order and self.key != null and handle.id < self.epoch_base and !handle.persistent and !handle.fixed_identity) {
            const entry = self.earlier_order.getOrPut(self.allocator, handle.id) catch return handle.id;
            if (!entry.found_existing) entry.value_ptr.* = self.earlier_order.count() - 1;
            return @as(u64, entry.value_ptr.*) | (@as(u64, 1) << 61);
        }
        return self.localId(handle);
    }

    /// A stable name for a tensor inside one forward's call signature.
    fn localId(self: *const PlanCompute, handle: *const Handle) u64 {
        if (handle.persistent or handle.fixed_identity) return handle.id;
        return if (handle.id >= self.epoch_base) (handle.id - self.epoch_base) | (@as(u64, 1) << 63) else handle.id;
    }

    /// The recorded outcome of the call about to be made, while guided.
    /// Whether an optional entry is expected to decline: the guide's answer,
    /// else what the entry has answered for these plain operands in earlier
    /// forwards. Null when it has to be asked. A wrong `true` only sends the
    /// caller down its fallback; a wrong `false` surfaces as `PlanDiverged`
    /// when the node runs and is not predicted again.
    fn expectNull(self: *PlanCompute, sig: u64, shape: u64, op: Op) ?bool {
        if (self.guard(sig)) |recorded| return recorded;
        if (self.key == null) return null;
        return switch (self.outcomes.get(self.outcomeKey(shape)) orelse return self.expectUnseen(op)) {
            .declined => true,
            .answered => false,
            .mixed => null,
        };
    }

    /// An optional entry never asked at these operands.
    fn expectUnseen(self: *PlanCompute, op: Op) ?bool {
        if (self.options.assume_optional_answers) return false;
        if (!self.options.share_entry_outcomes) return null;
        const guides = self.options.guides orelse return null;
        if (guides.entryOutcome(op, self.band) != .answered) return null;
        self.stats.shared_answers += 1;
        return false;
    }

    /// An optional entry's outcome key: its plain operands in this
    /// forward's row band.
    fn outcomeKey(self: *const PlanCompute, shape: u64) u64 {
        return shape ^ ((@as(u64, @backingInt(self.band)) +% 1) *% 0x9e3779b97f4a7c15);
    }

    fn learn(self: *PlanCompute, shape: u64, op: Op, declined: bool) void {
        if (self.options.guides) |guides| guides.noteEntry(op, self.band, declined);
        const entry = self.outcomes.getOrPut(self.allocator, self.outcomeKey(shape)) catch return;
        const seen: Outcome = if (declined) .declined else .answered;
        if (!entry.found_existing) {
            entry.value_ptr.* = seen;
        } else if (entry.value_ptr.* != seen) {
            entry.value_ptr.* = .mixed;
        }
    }

    fn guard(self: *PlanCompute, sig: u64) ?bool {
        const guide = self.guide orelse return null;
        if (!self.guide_ok) return null;
        const at = self.trace.items.len;
        if (at < guide.len and guide[at].sig == sig) return guide[at].null_result;
        self.guide_ok = false;
        self.stats.divergences += 1;
        if (diagEnabled()) {
            self.diverge_pending = true;
            self.diverge_at = at;
            self.diverge_sig_expected = if (at < guide.len) guide[at].sig else 0;
            self.diverge_sig_got = sig;
        }
        return null;
    }

    fn stepMatchAny() bool {
        const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STEP_MATCH") orelse return false;
        return std.mem.eql(u8, value, "any");
    }

    /// `ANTFLY_INFERENCE_PLAN_STATS=1` also turns on the divergence dump
    /// below; mirrors `root.zig`'s `stats_requested` without importing it
    /// (`root.zig` wraps this module, not the reverse).
    fn diagEnabled() bool {
        const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return false;
        return std.mem.eql(u8, value, "1");
    }

    /// A fixed, allocation-free line buffer for the divergence dump below;
    /// this codebase's `std` has no `std.io.fixedBufferStream`.
    const LineBuf = struct {
        buf: [512]u8 = undefined,
        len: usize = 0,

        fn writeAll(self: *LineBuf, s: []const u8) void {
            const n = @min(s.len, self.buf.len -| self.len);
            @memcpy(self.buf[self.len..][0..n], s[0..n]);
            self.len += n;
        }

        fn print(self: *LineBuf, comptime fmt: []const u8, args: anytype) void {
            const written = std.fmt.bufPrint(self.buf[self.len..], fmt, args) catch return;
            self.len += written.len;
        }

        fn slice(self: *const LineBuf) []const u8 {
            return self.buf[0..self.len];
        }
    };

    /// Diagnostic-only: a human-readable dump of one operand, for the
    /// divergence log below. Never built unless a guide just diverged.
    fn describeOperand(self: *PlanCompute, w: *LineBuf, comptime T: type, value: T) void {
        switch (comptime paramKind(T)) {
            .tensor => {
                const handle = self.operandHandle(value) catch {
                    w.writeAll("?");
                    return;
                };
                w.print("#{d}", .{self.localId(handle)});
            },
            .opt_tensor => if (value) |t| describeOperand(self, w, CT, t) else w.writeAll("null"),
            .tensors => w.print("[{d}t]", .{value.len}),
            .opt_tensors => w.print("[{d}t]", .{value.len}),
            .plain => if (comptime isPlainStruct(T)) {
                w.writeAll("{");
                inline for (@typeInfo(T).@"struct".field_names, @typeInfo(T).@"struct".field_types, 0..) |field_name, field_type, i| {
                    if (i > 0) w.writeAll(" ");
                    w.print("{s}=", .{field_name});
                    describeOperand(self, w, field_type, @field(value, field_name));
                }
                w.writeAll("}");
            } else w.print("{any}", .{value}),
            .slice => w.print("[{d}]", .{value.len}),
            .opt_slice => if (value) |s| w.print("[{d}]", .{s.len}) else w.writeAll("null"),
            .request => {
                const S = @typeInfo(T).pointer.child;
                w.writeAll("{");
                inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types, 0..) |field_name, field_type, i| {
                    if (i > 0) w.writeAll(" ");
                    w.print("{s}=", .{field_name});
                    describeOperand(self, w, field_type, @field(value.*, field_name));
                }
                w.writeAll("}");
            },
            .variant => switch (value.*) {
                inline else => |payload, tag| {
                    w.print("{s}{{", .{@tagName(tag)});
                    inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types, 0..) |field_name, field_type, i| {
                        if (i > 0) w.writeAll(" ");
                        w.print("{s}=", .{field_name});
                        describeOperand(self, w, field_type, @field(payload, field_name));
                    }
                    w.writeAll("}");
                },
            },
            .records => w.print("[{d}r]", .{value.len}),
            .host_out => w.print("out[{d}]", .{value.len}),
            .control, .passthrough, .hidden => {},
        }
    }

    fn measure(self: *PlanCompute, tensor: CT) u64 {
        const shape_of = self.inner.vtable.tensorShape orelse return 0;
        const shape = shape_of(self.inner.ptr, tensor, self.scratch.allocator()) catch return 0;
        var elements: u64 = 1;
        for (shape) |dim| elements *|= @intCast(@max(dim, 0));
        const dtype = self.inner.tensorDType(tensor) catch return elements *| @sizeOf(f32);
        return elements *| dtype.byteSize();
    }

    fn weight(self: *PlanCompute, name: []const u8) !CT {
        // Tagged so a weight never shares an identity with a forward's own
        // tensors, and keeps it across forwards and plan instances.
        const id = (std.hash.Wyhash.hash(0x77656967687473, name) >> 2) | (@as(u64, 1) << 62);
        const slot = try self.weights.getOrPut(self.allocator, id);
        if (slot.found_existing) return @ptrCast(slot.value_ptr.*);
        errdefer _ = self.weights.remove(id);
        const tensor = try self.inner.vtable.getWeight(self.inner.ptr, name);
        const handle = try self.allocator.create(Handle);
        handle.* = .{ .id = id, .inner = tensor, .external = true, .persistent = true };
        slot.value_ptr.* = handle;
        return @ptrCast(handle);
    }

    fn freeHandle(self: *PlanCompute, tensor: CT) void {
        const handle = handleOf(tensor) catch return;
        if (handle.persistent) return;
        if (handle.pending or handle.pending_uses > 0) {
            handle.freed = true;
            return;
        }
        self.release(handle, false);
    }

    fn appendListing(self: *PlanCompute, nodes: []*Node, schedule: call_ir.Schedule) !void {
        const a = self.allocator;
        const header = try std.fmt.allocPrint(a, "segment {d}: {d} nodes\n", .{ self.stats.segments, nodes.len });
        defer a.free(header);
        try self.listing_text.appendSlice(a, header);
        for (nodes, schedule.entries) |node, entry| {
            const line = try std.fmt.allocPrint(a, "  %{d} = {s}(", .{ self.localId(node.out) & ~(@as(u64, 1) << 63), @tagName(node.op) });
            defer a.free(line);
            try self.listing_text.appendSlice(a, line);
            for (node.inputs, 0..) |input, i| {
                const local = self.localId(input);
                const text = if (local >> 63 == 1) try std.fmt.allocPrint(a, "{s}%{d}", .{ if (i == 0) "" else ", ", local & ~(@as(u64, 1) << 63) }) else try std.fmt.allocPrint(a, "{s}@{d}", .{ if (i == 0) "" else ", ", local });
                defer a.free(text);
                try self.listing_text.appendSlice(a, text);
            }
            try self.listing_text.appendSlice(a, if (!entry.live) ") dead " else ") ");
            try self.listing_text.appendSlice(a, @tagName(entry.instruction));
            try self.listing_text.append(a, '\n');
        }
    }
};

// ----- comptime classification of backend entries -----

fn FnOf(comptime T: type) ?type {
    var t = T;
    if (@typeInfo(t) == .optional) t = @typeInfo(t).optional.child;
    if (@typeInfo(t) != .pointer) return null;
    const child = @typeInfo(t).pointer.child;
    return if (@typeInfo(child) == .@"fn") child else null;
}

fn Payload(comptime R: type) type {
    return if (@typeInfo(R) == .error_union) @typeInfo(R).error_union.payload else R;
}

fn containsPointer(comptime T: type) bool {
    @setEvalBranchQuota(200_000);
    return switch (@typeInfo(T)) {
        .int, .float, .bool, .@"enum", .void, .comptime_int, .comptime_float => false,
        .array => |info| containsPointer(info.child),
        .optional => |info| containsPointer(info.child),
        .@"struct" => |info| for (info.field_types) |field_type| {
            if (containsPointer(field_type)) break true;
        } else false,
        .@"union" => |info| for (info.field_types) |field_type| {
            if (containsPointer(field_type)) break true;
        } else false,
        else => true,
    };
}

const ParamKind = enum { tensor, opt_tensor, tensors, opt_tensors, plain, slice, opt_slice, request, variant, records, control, host_out, passthrough, hidden };

/// A mutable slice of plain values the entry writes for the host (a
/// download's destination): the call answers the host, so it runs at once.
fn isHostOut(comptime T: type) bool {
    const info = @typeInfo(T);
    return info == .pointer and info.pointer.size == .slice and !info.pointer.attrs.@"const" and !containsPointer(info.pointer.child);
}

const Control = @import("../execution_control.zig").InferenceExecutionControl;

fn isPlainSlice(comptime T: type) bool {
    const info = @typeInfo(T);
    return info == .pointer and info.pointer.size == .slice and info.pointer.attrs.@"const" and !containsPointer(info.pointer.child);
}

fn paramKind(comptime T: type) ParamKind {
    @setEvalBranchQuota(200_000);
    if (T == CT) return .tensor;
    if (T == ?CT) return .opt_tensor;
    if (T == []const CT) return .tensors;
    if (T == []const ?CT) return .opt_tensors;
    if (!containsPointer(T)) return .plain;
    if (isPlainSlice(T)) return .slice;
    if (@typeInfo(T) == .optional and isPlainSlice(@typeInfo(T).optional.child)) return .opt_slice;
    if (T == std.mem.Allocator) return .passthrough;
    // A caller's cancellation control: a call that runs at once gets it; a
    // deferred call runs under the wrapped backend's own control, as every
    // other deferred entry does (the caller's may live on its stack).
    if (T == ?Control) return .control;
    if (isHostOut(T)) return .host_out;
    if (isRequest(T)) return .request;
    if (isVariant(T)) return .variant;
    if (isRecords(T)) return .records;
    return .hidden;
}

/// A request passed by const pointer to a tagged union whose every payload
/// is a request struct (`resident_training.Request`): the active payload is
/// walked like a request's fields.
fn isVariant(comptime T: type) bool {
    @setEvalBranchQuota(200_000);
    const info = @typeInfo(T);
    if (info != .pointer or info.pointer.size != .one or !info.pointer.attrs.@"const") return false;
    const U = info.pointer.child;
    if (@typeInfo(U) != .@"union" or @typeInfo(U).@"union".tag_type == null) return false;
    for (@typeInfo(U).@"union".field_types) |payload| {
        if (@typeInfo(payload) != .@"struct" or !requestFields(payload)) return false;
    }
    return true;
}

/// A const slice of plain records whose fields are tensors or plain values
/// (`resident_training.NormInput`): copied, with each tensor translated.
fn isRecords(comptime T: type) bool {
    @setEvalBranchQuota(200_000);
    const info = @typeInfo(T);
    if (info != .pointer or info.pointer.size != .slice or !info.pointer.attrs.@"const") return false;
    const S = info.pointer.child;
    if (@typeInfo(S) != .@"struct") return false;
    for (@typeInfo(S).@"struct".field_types) |field_type| switch (fieldKind(field_type)) {
        .tensor, .opt_tensor, .plain => {},
        else => return false,
    };
    return true;
}

fn requestFields(comptime S: type) bool {
    for (@typeInfo(S).@"struct".field_types) |field_type| switch (fieldKind(field_type)) {
        .hidden, .passthrough, .request, .variant, .records => return false,
        else => {},
    };
    return true;
}

/// A request or variant whose fields write host memory: it runs at once.
fn requestWritesHost(comptime T: type) bool {
    const S = @typeInfo(T).pointer.child;
    if (@typeInfo(S) == .@"union") {
        for (@typeInfo(S).@"union".field_types) |payload| if (requestWritesHost(*const payload)) return true;
        return false;
    }
    for (@typeInfo(S).@"struct".field_types) |field_type| if (fieldKind(field_type) == .host_out) return true;
    return false;
}

/// Copy `value` (a variant's payload or a record) with each field mapped by
/// `map(field_type, field)`, which may fail.
fn mapFields(comptime S: type, value: S, context: anytype, comptime map: anytype) !S {
    var out = value;
    inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| @field(out, field_name) = try map(context, field_type, @field(value, field_name));
    return out;
}

/// A request struct passed by const pointer whose fields are themselves
/// tensors, plain values or slices of plain values. It is copied when the
/// call is deferred, so the caller's struct need not outlive the call.
/// Whether `translateOperand` changes anything in a request: a field that
/// holds a tensor or a control, or needs translating itself.
fn requestTranslates(comptime T: type) bool {
    const S = @typeInfo(T).pointer.child;
    for (@typeInfo(S).@"struct".field_types) |field_type| {
        if (field_type == ComputeBackend.ResidualOperation or field_type == ops.AttentionContext or field_type == *const ops.SegmentAttentionGrouped) return true;
        switch (paramKind(field_type)) {
            .plain, .slice, .opt_slice, .host_out, .passthrough => {},
            else => return true,
        }
    }
    return false;
}

fn requestHoldsTensor(comptime T: type) bool {
    const S = @typeInfo(T).pointer.child;
    if (@typeInfo(S) == .@"union") {
        for (@typeInfo(S).@"union".field_types) |payload| if (requestHoldsTensor(*const payload)) return true;
        return false;
    }
    for (@typeInfo(S).@"struct".field_types) |field_type| switch (fieldKind(field_type)) {
        .tensor, .opt_tensor, .tensors, .opt_tensors => return true,
        else => {},
    };
    return false;
}

fn isRequest(comptime T: type) bool {
    @setEvalBranchQuota(200_000);
    const info = @typeInfo(T);
    if (info != .pointer or info.pointer.size != .one or !info.pointer.attrs.@"const") return false;
    const S = info.pointer.child;
    if (@typeInfo(S) != .@"struct") return false;
    return requestFields(S);
}

fn fieldKind(comptime T: type) ParamKind {
    if (T == CT) return .tensor;
    if (T == ?CT) return .opt_tensor;
    if (T == []const CT) return .tensors;
    if (T == []const ?CT) return .opt_tensors;
    if (T == ?Control) return .control;
    if (isHostOut(T)) return .host_out;
    if (!containsPointer(T)) return .plain;
    if (isPlainSlice(T)) return .slice;
    if (@typeInfo(T) == .optional and isPlainSlice(@typeInfo(T).optional.child)) return .opt_slice;
    return .hidden;
}

fn SliceChild(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .optional => |info| @typeInfo(info.child).pointer.child,
        else => @typeInfo(T).pointer.child,
    };
}

/// The helpers below walk one operand: a parameter, or a field of a request.
const Outcome = enum { declined, answered, mixed };

/// A plain (pointer-free) struct whose own fields can each carry a dynamic
/// scalar (a decode step's position embedded in a query or range struct
/// nested inside a request), rather than being hashed as one opaque value.
/// Enums and other plain leaves stay opaque: only aggregates recurse.
fn isPlainStruct(comptime T: type) bool {
    return @typeInfo(T) == .@"struct";
}

/// `hashOperand` without tensor identities: what a call looks like before
/// its operands exist.
fn hashShapeOperand(hasher: *std.hash.Wyhash, comptime T: type, value: T) void {
    switch (comptime paramKind(T)) {
        .tensor, .control, .passthrough, .hidden => {},
        .host_out => hasher.update(std.mem.asBytes(&value.len)),
        .variant => switch (value.*) {
            inline else => |payload, tag| {
                hasher.update(@tagName(tag));
                inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types) |field_name, field_type| hashShapeOperand(hasher, field_type, @field(payload, field_name));
            },
        },
        .records => {
            hasher.update(std.mem.asBytes(&value.len));
            for (value) |record| {
                inline for (@typeInfo(@TypeOf(record)).@"struct".field_names, @typeInfo(@TypeOf(record)).@"struct".field_types) |field_name, field_type| hashShapeOperand(hasher, field_type, @field(record, field_name));
            }
        },
        .opt_tensor => hasher.update(&.{@intFromBool(value != null)}),
        .tensors => hasher.update(std.mem.asBytes(&value.len)),
        .opt_tensors => for (value) |maybe| hasher.update(&.{@intFromBool(maybe != null)}),
        .plain => if (comptime isPlainStruct(T)) {
            inline for (@typeInfo(T).@"struct".field_names, @typeInfo(T).@"struct".field_types) |field_name, field_type| hashShapeOperand(hasher, field_type, @field(value, field_name));
        } else hashPlain(hasher, value),
        .slice => hashSlice(hasher, value),
        .opt_slice => if (value) |slice| hashSlice(hasher, slice) else hasher.update(&.{0}),
        .request => {
            const S = @typeInfo(T).pointer.child;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| hashShapeOperand(hasher, field_type, @field(value.*, field_name));
        },
    }
}

/// `path` names the operand for `traits.stepOperand`: a request's field
/// (`start`, or `range.start` inside a nested plain struct), or `#n` for
/// the entry's nth parameter after the backend pointer.
fn hashOperand(self: *PlanCompute, hasher: *std.hash.Wyhash, comptime op: Op, comptime path: []const u8, comptime T: type, value: T) Error!void {
    switch (comptime paramKind(T)) {
        .tensor => hasher.update(std.mem.asBytes(&self.signatureId(try self.operandHandle(value)))),
        .opt_tensor => if (value) |tensor| hasher.update(std.mem.asBytes(&self.signatureId(try self.operandHandle(tensor)))) else hasher.update(&.{0}),
        .tensors => for (value) |tensor| hasher.update(std.mem.asBytes(&self.signatureId(try self.operandHandle(tensor)))),
        .opt_tensors => for (value) |maybe| if (maybe) |tensor| hasher.update(std.mem.asBytes(&self.signatureId(try self.operandHandle(tensor)))) else hasher.update(&.{0}),
        .plain => if (comptime isPlainStruct(T)) {
            // Field by field only where a field can stand for a step value;
            // otherwise the same bytes in one update (`hashPlain`).
            if (self.dynamic_len == 0 and comptime plainBound(T) != 0) {
                self.sig_scalars +|= comptime plainScalars(T);
                return hashPlain(hasher, value);
            }
            inline for (@typeInfo(T).@"struct".field_names, @typeInfo(T).@"struct".field_types) |field_name, field_type| try hashOperand(self, hasher, op, path ++ "." ++ field_name, field_type, @field(value, field_name));
        } else self.hashScalar(hasher, op, path, value),
        // In a forward with dynamic inputs, host data (a step's token and
        // position ids) is input too: only its length must match.
        .slice => {
            if (self.host_inputs) hasher.update(std.mem.asBytes(&value.len)) else hashSlice(hasher, value);
            self.noteHostData(std.mem.sliceAsBytes(value));
        },
        .opt_slice => if (value) |slice| {
            if (self.host_inputs) hasher.update(std.mem.asBytes(&slice.len)) else hashSlice(hasher, slice);
            self.noteHostData(std.mem.sliceAsBytes(slice));
        } else hasher.update(&.{0}),
        .request => {
            const S = @typeInfo(T).pointer.child;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| try hashOperand(self, hasher, op, field_name, field_type, @field(value.*, field_name));
        },
        .variant => switch (value.*) {
            inline else => |payload, tag| {
                hasher.update(@tagName(tag));
                inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types) |field_name, field_type| try hashOperand(self, hasher, op, field_name, field_type, @field(payload, field_name));
            },
        },
        .records => {
            hasher.update(std.mem.asBytes(&value.len));
            for (value) |record| {
                inline for (@typeInfo(@TypeOf(record)).@"struct".field_names, @typeInfo(@TypeOf(record)).@"struct".field_types) |field_name, field_type| try hashOperand(self, hasher, op, path ++ "." ++ field_name, field_type, @field(record, field_name));
            }
        },
        .host_out => hasher.update(std.mem.asBytes(&value.len)),
        .control, .passthrough, .hidden => {},
    }
}

fn translateOperand(self: *PlanCompute, comptime T: type, value: T) !T {
    const scratch = self.scratch.allocator();
    if (T == ComputeBackend.ResidualOperation) {
        switch (value) {
            inline else => |operands, tag| {
                var translated = operands;
                inline for (@typeInfo(@TypeOf(operands)).@"struct".field_names) |name| {
                    @field(translated, name) = try translateOperand(self, CT, @field(operands, name));
                }
                return @unionInit(T, @tagName(tag), translated);
            },
        }
    }
    if (T == ops.AttentionContext) {
        var copy = value;
        copy.attention_sink.per_head_tensor = try translateOperand(self, ?CT, value.attention_sink.per_head_tensor);
        return copy;
    }
    if (T == *const ops.SegmentAttentionGrouped) {
        const copy = try scratch.create(ops.SegmentAttentionGrouped);
        copy.* = value.*;
        copy.metadata = try translateOperand(self, ?CT, value.metadata);
        return copy;
    }
    switch (comptime paramKind(T)) {
        .tensor => {
            const handle = try self.operandHandle(value);
            return handle.inner orelse if (self.inChain(handle)) chain_value else unavailable(self, handle);
        },
        .opt_tensor => return if (value) |tensor| (try self.operandHandle(tensor)).inner orelse return error.PlanValueUnavailable else null,
        .tensors => {
            const list = try scratch.alloc(CT, value.len);
            for (list, value) |*slot, tensor| slot.* = (try self.operandHandle(tensor)).inner orelse return error.PlanValueUnavailable;
            return list;
        },
        .opt_tensors => {
            const list = try scratch.alloc(?CT, value.len);
            for (list, value) |*slot, maybe| slot.* = if (maybe) |tensor| (try self.operandHandle(tensor)).inner orelse return error.PlanValueUnavailable else null;
            return list;
        },
        .request => {
            // Nothing to translate (a resident instruction is shapes and an
            // opcode): the stored request serves as it is.
            if (comptime !requestTranslates(T)) return value;
            const S = @typeInfo(T).pointer.child;
            const copy = try scratch.create(S);
            copy.* = value.*;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| @field(copy.*, field_name) = try translateOperand(self, field_type, @field(value.*, field_name));
            return copy;
        },
        .variant => {
            const U = @typeInfo(T).pointer.child;
            const copy = try scratch.create(U);
            switch (value.*) {
                inline else => |payload, tag| copy.* = @unionInit(U, @tagName(tag), try mapFields(@TypeOf(payload), payload, self, translateOperand)),
            }
            return copy;
        },
        .records => {
            const S = @typeInfo(T).pointer.child;
            const list = try scratch.alloc(S, value.len);
            for (list, value) |*slot, record| slot.* = try mapFields(S, record, self, translateOperand);
            return list;
        },
        .control => return value orelse self.inner.execution_control,
        else => return value,
    }
}

/// An operand whose tensor does not exist: named, with its state, since
/// the caller only sees the error.
fn unavailable(self: *const PlanCompute, handle: *const Handle) error{PlanValueUnavailable} {
    std.log.warn("plan: value unavailable in {s}: id={d} local={d} pending={} freed={} uses={d} external={} forward={d}", .{ runningOpName(), handle.id, self.localId(handle), handle.pending, handle.freed, handle.pending_uses, handle.external, self.stats.forwards });
    return error.PlanValueUnavailable;
}

fn countOperand(comptime T: type, value: T) usize {
    switch (comptime paramKind(T)) {
        .tensor => return 1,
        .opt_tensor => return @intFromBool(value != null),
        .tensors => return value.len,
        .opt_tensors => {
            var count: usize = 0;
            for (value) |maybe| count += @intFromBool(maybe != null);
            return count;
        },
        .request => {
            const S = @typeInfo(T).pointer.child;
            var count: usize = 0;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| count += countOperand(field_type, @field(value.*, field_name));
            return count;
        },
        .variant => switch (value.*) {
            inline else => |payload| {
                var count: usize = 0;
                inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types) |field_name, field_type| count += countOperand(field_type, @field(payload, field_name));
                return count;
            },
        },
        .records => {
            var count: usize = 0;
            for (value) |record| {
                inline for (@typeInfo(@TypeOf(record)).@"struct".field_names, @typeInfo(@TypeOf(record)).@"struct".field_types) |field_name, field_type| count += countOperand(field_type, @field(record, field_name));
            }
            return count;
        },
        else => return 0,
    }
}

/// Host bytes an operand's slices hold (`storeOperand` copies them).
fn operandHostBytes(comptime T: type, value: T) usize {
    switch (comptime paramKind(T)) {
        .slice => return std.mem.sliceAsBytes(value).len,
        .opt_slice => return if (value) |slice| std.mem.sliceAsBytes(slice).len else 0,
        .request => {
            const S = @typeInfo(T).pointer.child;
            var total: usize = 0;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| total +|= operandHostBytes(field_type, @field(value.*, field_name));
            return total;
        },
        .variant => switch (value.*) {
            inline else => |payload| {
                var total: usize = 0;
                inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types) |field_name, field_type| total +|= operandHostBytes(field_type, @field(payload, field_name));
                return total;
            },
        },
        else => return 0,
    }
}

/// A larger upload runs at once in a plan without frames (`call`).
const max_deferred_host_bytes = 64 * 1024;

/// Copy an operand into the segment arena and append its tensors to `inputs`.
fn storeOperand(self: *PlanCompute, arena: std.mem.Allocator, comptime T: type, value: T, inputs: []*Handle, at: *usize) !T {
    switch (comptime paramKind(T)) {
        .tensor => {
            inputs[at.*] = try self.operandHandle(value);
            at.* += 1;
            return value;
        },
        .opt_tensor => {
            if (value) |tensor| {
                inputs[at.*] = try self.operandHandle(tensor);
                at.* += 1;
            }
            return value;
        },
        .tensors => {
            for (value) |tensor| {
                inputs[at.*] = try self.operandHandle(tensor);
                at.* += 1;
            }
            return try arena.dupe(CT, value);
        },
        .opt_tensors => {
            for (value) |maybe| if (maybe) |tensor| {
                inputs[at.*] = try self.operandHandle(tensor);
                at.* += 1;
            };
            return try arena.dupe(?CT, value);
        },
        .slice => return try arena.dupe(SliceChild(T), value),
        .opt_slice => return if (value) |slice| try arena.dupe(SliceChild(T), slice) else null,
        .request => {
            const S = @typeInfo(T).pointer.child;
            const copy = try arena.create(S);
            copy.* = value.*;
            inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| @field(copy.*, field_name) = try storeOperand(self, arena, field_type, @field(value.*, field_name), inputs, at);
            return copy;
        },
        .variant => {
            const U = @typeInfo(T).pointer.child;
            const copy = try arena.create(U);
            switch (value.*) {
                inline else => |payload, tag| {
                    var stored = payload;
                    inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names, @typeInfo(@TypeOf(payload)).@"struct".field_types) |field_name, field_type| @field(stored, field_name) = try storeOperand(self, arena, field_type, @field(payload, field_name), inputs, at);
                    copy.* = @unionInit(U, @tagName(tag), stored);
                },
            }
            return copy;
        },
        .records => {
            const S = @typeInfo(T).pointer.child;
            const list = try arena.alloc(S, value.len);
            for (list, value) |*slot, record| {
                slot.* = record;
                inline for (@typeInfo(S).@"struct".field_names, @typeInfo(S).@"struct".field_types) |field_name, field_type| @field(slot.*, field_name) = try storeOperand(self, arena, field_type, @field(record, field_name), inputs, at);
            }
            return list;
        },
        // The caller's control may not outlive the call: a deferred call
        // runs under the wrapped backend's (`translateOperand`).
        .control => return null,
        else => return value,
    }
}

/// Whether a result can cross the wrapper: tensors are wrapped, plain data
/// and slices of plain data pass through.
fn resultSupported(comptime T: type) bool {
    @setEvalBranchQuota(200_000);
    if (T == CT or T == ?CT) return true;
    if (!containsPointer(T)) return true;
    return switch (@typeInfo(T)) {
        .pointer => |info| info.size == .slice and !containsPointer(info.child),
        .optional => |info| resultSupported(info.child),
        .array => |info| resultSupported(info.child),
        .@"struct" => |info| for (info.field_types) |field_type| {
            if (!resultSupported(field_type)) break false;
        } else true,
        else => false,
    };
}

/// A struct whose fields are all tensors: several results of one entry.
fn isTensorStruct(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct") return false;
    const fields = @typeInfo(T).@"struct".field_types;
    if (fields.len == 0) return false;
    for (fields) |field_type| if (field_type != CT) return false;
    return true;
}

/// The value an entry yields when it does not decline: `R` without its
/// error set and optional.
fn Results(comptime R: type) type {
    if (@typeInfo(R) != .error_union) return void;
    const payload = Payload(R);
    return if (@typeInfo(payload) == .optional) @typeInfo(payload).optional.child else payload;
}

const Class = enum { lazy, effect, eager, borrowed, free, weight, query, unsupported };

fn classify(comptime op: Op) Class {
    @setEvalBranchQuota(200_000);
    const name = @tagName(op);
    const F = FnOf(@FieldType(VTable, name)).?;
    const info = @typeInfo(F).@"fn";
    if (info.param_types.len == 0 or info.param_types[0].? != *anyopaque) return .unsupported;
    const behavior = comptime traits.entry(op).behavior;
    switch (behavior) {
        .free => return .free,
        .weight => return .weight,
        .query, .host => return .query,
        .borrowed => return .borrowed,
        else => {},
    }
    var deferrable = true;
    for (info.param_types[1..]) |param| switch (paramKind(param.?)) {
        .hidden => return .unsupported,
        .passthrough, .host_out => deferrable = false,
        .request, .variant => if (requestWritesHost(param.?)) {
            deferrable = false;
        },
        else => {},
    };
    const R = info.return_type.?;
    if (behavior == .immediate or behavior == .persistent) {
        inline for (info.param_types[1..]) |param| switch (comptime paramKind(param.?)) {
            .tensor, .opt_tensor, .tensors, .opt_tensors => @compileError("an immediate entry reads no tensor: " ++ name),
            .request, .variant => if (comptime requestHoldsTensor(param.?)) @compileError("an immediate entry reads no tensor: " ++ name),
            .records => @compileError("an immediate entry reads no tensor: " ++ name),
            else => {},
        };
        return .eager;
    }
    if (deferrable and (R == anyerror!void or R == anyerror!bool) and behavior == .write) return .effect;
    if (!resultSupported(Payload(R))) return .unsupported;
    const exempt_view = comptime traits.entry(op).device_view;
    if (deferrable and (R == anyerror!CT or R == anyerror!?CT or isTensorStruct(Results(R))) and (!traits.borrowsOperands(name) or exempt_view)) return .lazy;
    return .eager;
}

pub const Coverage = struct { lazy: usize = 0, eager: usize = 0, unsupported: usize = 0 };

/// How many top-level backend entries the plan layer defers, runs at once,
/// or cannot represent.
pub const coverage: Coverage = blk: {
    @setEvalBranchQuota(2_000_000);
    var out: Coverage = .{};
    const fields = @typeInfo(VTable).@"struct";
    for (fields.field_names, fields.field_types) |field_name, field_type| {
        if (FnOf(field_type) == null) continue;
        switch (classify(@field(Op, field_name))) {
            .lazy, .effect => out.lazy += 1,
            .eager, .borrowed, .free, .weight, .query => out.eager += 1,
            .unsupported => out.unsupported += 1,
        }
    }
    break :blk out;
};

/// Names of the entries the plan layer cannot represent.
pub const unsupported_entries: []const []const u8 = blk: {
    @setEvalBranchQuota(2_000_000);
    var names: []const []const u8 = &.{};
    const fields = @typeInfo(VTable).@"struct";
    for (fields.field_names, fields.field_types) |field_name, field_type| {
        if (FnOf(field_type) == null) continue;
        if (classify(@field(Op, field_name)) == .unsupported) names = names ++ .{field_name};
    }
    break :blk names;
};

/// Entries that only attribute work (stage timing, counters), pick a
/// reduction the plan's frame already sets, or open, flush and wait for the
/// backend's own command frames, which a plan's segments already are.
/// Under `.fallback` they stay absent, which the backend wrappers answer as
/// a backend without frames (no-op, false), instead of marking the forward
/// unsupported and rerunning it eagerly. `commands.submitFrame` and the
/// activation-view handoff stay fallbacks: absent, they fail or would drop
/// views the forward still owns.
const pass_through_region_entries = [_][]const u8{
    "decoder.pushComputeRegion",
    "decoder.popComputeRegion",
    "decoder.setParallelRowKernels",
    "commands.beginFrame",
    "commands.hasActiveFrame",
    "commands.hasSubmittedFrame",
    "commands.flushActiveFrame",
    "commands.submitAndWaitFrame",
    "commands.waitSubmittedFrame",
    "commands.cancelFrame",
    "commands.setPipelinedFrames",
};

fn passesThrough(comptime name: []const u8) bool {
    for (pass_through_region_entries) |entry| {
        if (std.mem.eql(u8, entry, name)) return true;
    }
    return false;
}

/// Region entries for `Options.regions = .fallback`: each one the wrapped
/// backend has records the forward as unsupported and answers neutrally (an
/// error, null, false or zero). Entries whose result cannot be made up stay
/// absent, as do the pass-through entries above.
fn fallbackRegions(inner: *const ComputeBackend.Regions) ComputeBackend.Regions {
    @setEvalBranchQuota(400_000);
    var out: ComputeBackend.Regions = .{};
    const regions = @typeInfo(ComputeBackend.Regions).@"struct";
    inline for (regions.field_names, regions.field_types) |region_name, Region| {
        const fields = @typeInfo(Region).@"struct";
        inline for (fields.field_names, fields.field_types) |entry_name, Entry| {
            if (comptime passesThrough(region_name ++ "." ++ entry_name)) continue;
            if (comptime FnOf(Entry)) |F| {
                const Fallback = RegionFallback(F, "regions." ++ region_name ++ "." ++ entry_name);
                if (comptime Fallback.supported) {
                    if (@field(@field(inner.*, region_name), entry_name) != null)
                        @field(@field(out, region_name), entry_name) = Fallback.entry;
                }
            }
        }
    }
    return out;
}

fn RegionFallback(comptime F: type, comptime name: []const u8) type {
    const info = @typeInfo(F).@"fn";
    const R = info.return_type.?;
    return struct {
        pub const supported = info.param_types.len >= 1 and info.param_types.len <= 16 and
            info.param_types[0].? == *anyopaque and neutral(R);

        fn neutral(comptime T: type) bool {
            return switch (@typeInfo(T)) {
                .error_union => |eu| eu.error_set == anyerror or neutral(eu.payload),
                .void, .bool, .optional, .int, .float => true,
                else => false,
            };
        }

        fn zero() R {
            return switch (@typeInfo(R)) {
                .error_union => |eu| if (eu.error_set == anyerror) error.PlanUnsupportedOp else plainZero(eu.payload),
                else => plainZero(R),
            };
        }

        fn plainZero(comptime T: type) T {
            return switch (@typeInfo(T)) {
                .void => {},
                .bool => false,
                .optional => null,
                .int, .float => 0,
                else => unreachable,
            };
        }

        fn P(comptime i: usize) type {
            return info.param_types[i].?;
        }

        fn call(owner_ptr: *anyopaque) R {
            const owner: *PlanCompute = @ptrCast(@alignCast(owner_ptr));
            if (owner.unsupported == null) owner.unsupported = name;
            return zero();
        }

        pub const entry: *const F = if (!supported) undefined else switch (info.param_types.len) {
            1 => &struct {
                fn f(p0: P(0)) R {
                    return call(p0);
                }
            }.f,
            2 => &struct {
                fn f(p0: P(0), _: P(1)) R {
                    return call(p0);
                }
            }.f,
            3 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2)) R {
                    return call(p0);
                }
            }.f,
            4 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3)) R {
                    return call(p0);
                }
            }.f,
            5 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4)) R {
                    return call(p0);
                }
            }.f,
            6 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5)) R {
                    return call(p0);
                }
            }.f,
            7 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6)) R {
                    return call(p0);
                }
            }.f,
            8 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7)) R {
                    return call(p0);
                }
            }.f,
            9 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8)) R {
                    return call(p0);
                }
            }.f,
            10 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9)) R {
                    return call(p0);
                }
            }.f,
            11 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10)) R {
                    return call(p0);
                }
            }.f,
            12 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10), _: P(11)) R {
                    return call(p0);
                }
            }.f,
            13 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10), _: P(11), _: P(12)) R {
                    return call(p0);
                }
            }.f,
            14 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10), _: P(11), _: P(12), _: P(13)) R {
                    return call(p0);
                }
            }.f,
            15 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10), _: P(11), _: P(12), _: P(13), _: P(14)) R {
                    return call(p0);
                }
            }.f,
            16 => &struct {
                fn f(p0: P(0), _: P(1), _: P(2), _: P(3), _: P(4), _: P(5), _: P(6), _: P(7), _: P(8), _: P(9), _: P(10), _: P(11), _: P(12), _: P(13), _: P(14), _: P(15)) R {
                    return call(p0);
                }
            }.f,
            else => unreachable,
        };
    };
}

/// The plan backend's vtable for a wrapped backend. Optional entries the
/// wrapped backend lacks, or that the plan layer cannot represent, stay
/// absent so callers take their ordinary fallback.
fn buildVTable(inner: *const VTable) VTable {
    var table = bindEntries(inner, null);
    table.mrope_strided_prefix = inner.mrope_strided_prefix;
    table.wraps = true;
    return table;
}

pub fn traceVTable(comptime callback: anytype) VTable {
    return bindEntries(null, callback);
}

/// Generate both vtables from the same field walk. A graph lowering must
/// survive wrapping by PlanCompute. Reject drift at compile time.
fn bindEntries(inner: ?*const VTable, comptime callback: anytype) VTable {
    var vtable: VTable = undefined;
    @setEvalBranchQuota(2_000_000);
    const fields = @typeInfo(VTable).@"struct";
    inline for (fields.field_names, fields.field_types, fields.field_attrs) |field_name, field_type, field_attrs| {
        if (comptime FnOf(field_type) != null) {
            const op = @field(Op, field_name);
            if (comptime @TypeOf(callback) != @TypeOf(null)) {
                if (comptime traits.entry(op).trace) |method| {
                    if (comptime classify(op) == .unsupported) @compileError("unrecordable graph callback: " ++ field_name);
                    @field(vtable, field_name) = callback(method, field_type);
                } else if (comptime field_attrs.defaultValue(field_type)) |value| {
                    @field(vtable, field_name) = value;
                } else @compileError("missing required graph callback: " ++ field_name);
            } else if (@typeInfo(field_type) == .optional) {
                @field(vtable, field_name) = if (comptime classify(op) == .unsupported) null else if (@field(inner.?, field_name) != null) Wrapper(op).entry else null;
            } else @field(vtable, field_name) = Wrapper(op).entry;
        } else if (comptime field_attrs.defaultValue(field_type)) |value| {
            @field(vtable, field_name) = value;
        } else @compileError("ComputeBackend.VTable field without a default: " ++ field_name);
    }
    return vtable;
}

fn hashPlain(hasher: *std.hash.Wyhash, value: anytype) void {
    const T = @TypeOf(value);
    // A compound value's bytes, gathered and fed in one update: the same
    // stream as updating field by field (so the same hash), without a
    // resident instruction's ~40 small updates.
    if (comptime plainBound(T) > 16 and plainBound(T) <= 1024) {
        var buffer: [plainBound(T)]u8 = undefined;
        var at: usize = 0;
        writePlain(&buffer, &at, value);
        hasher.update(buffer[0..at]);
        return;
    }
    switch (@typeInfo(T)) {
        .void => {},
        .bool => hasher.update(&.{@intFromBool(value)}),
        .int => hasher.update(std.mem.asBytes(&value)),
        .float => |info| {
            const bits: @Int(.unsigned, info.bits) = @bitCast(value);
            hasher.update(std.mem.asBytes(&bits));
        },
        .@"enum" => {
            const tag = @backingInt(value);
            hasher.update(std.mem.asBytes(&tag));
        },
        // The bytes the per-element updates below would feed, in one
        // update: a resident instruction's five shapes cost about 60 small
        // updates element by element.
        .array => |info| if (comptime wholeBytes(info.child)) hasher.update(std.mem.sliceAsBytes(&value)) else for (value) |item| hashPlain(hasher, item),
        .optional => if (value) |item| {
            hasher.update(&.{1});
            hashPlain(hasher, item);
        } else hasher.update(&.{0}),
        .@"struct" => |info| inline for (info.field_names) |field_name| hashPlain(hasher, @field(value, field_name)),
        .@"union" => |info| if (info.tag_type != null) {
            const tag = @backingInt(std.meta.activeTag(value));
            hasher.update(std.mem.asBytes(&tag));
            switch (value) {
                inline else => |payload| hashPlain(hasher, payload),
            }
        } else hasher.update(std.mem.asBytes(&value)),
        else => @compileError("unhashable plain type " ++ @typeName(T)),
    }
}

/// How many scalars `hashOperand` counts for a plain struct it walks field
/// by field (`sig_scalars`).
fn plainScalars(comptime T: type) u8 {
    var n: u8 = 0;
    for (@typeInfo(T).@"struct".field_types) |F| n +|= if (isPlainStruct(F)) plainScalars(F) else 1;
    return n;
}

/// The most bytes `hashPlain` feeds for a `T`; 0 for a type it cannot hash.
fn plainBound(comptime T: type) usize {
    @setEvalBranchQuota(100_000);
    return switch (@typeInfo(T)) {
        .void => 0,
        .bool => 1,
        .int => @sizeOf(T),
        .float => |info| @sizeOf(@Int(.unsigned, info.bits)),
        .@"enum" => |info| @sizeOf(info.tag_type),
        .array => |info| info.len * plainBound(info.child),
        .optional => |info| 1 + plainBound(info.child),
        .@"struct" => |info| blk: {
            var n: usize = 0;
            for (info.field_types) |F| n += plainBound(F);
            break :blk n;
        },
        .@"union" => |info| if (info.tag_type) |tag| blk: {
            var widest: usize = 0;
            for (info.field_types) |F| widest = @max(widest, plainBound(F));
            break :blk @sizeOf(@typeInfo(tag).@"enum".tag_type) + widest;
        } else @sizeOf(T),
        else => 0,
    };
}

/// Append the bytes `hashPlain` would feed for `value`, in its order.
fn writePlain(buffer: []u8, at: *usize, value: anytype) void {
    const T = @TypeOf(value);
    const put = struct {
        fn bytes(out: []u8, cursor: *usize, data: []const u8) void {
            @memcpy(out[cursor.*..][0..data.len], data);
            cursor.* += data.len;
        }
    }.bytes;
    switch (@typeInfo(T)) {
        .void => {},
        .bool => put(buffer, at, &.{@intFromBool(value)}),
        .int => put(buffer, at, std.mem.asBytes(&value)),
        .float => |info| {
            const bits: @Int(.unsigned, info.bits) = @bitCast(value);
            put(buffer, at, std.mem.asBytes(&bits));
        },
        .@"enum" => {
            const tag = @backingInt(value);
            put(buffer, at, std.mem.asBytes(&tag));
        },
        .array => |info| if (comptime wholeBytes(info.child)) put(buffer, at, std.mem.sliceAsBytes(&value)) else for (value) |item| writePlain(buffer, at, item),
        .optional => if (value) |item| {
            put(buffer, at, &.{1});
            writePlain(buffer, at, item);
        } else put(buffer, at, &.{0}),
        .@"struct" => |info| inline for (info.field_names) |field_name| writePlain(buffer, at, @field(value, field_name)),
        .@"union" => |info| if (info.tag_type != null) {
            const tag = @backingInt(std.meta.activeTag(value));
            put(buffer, at, std.mem.asBytes(&tag));
            switch (value) {
                inline else => |payload| writePlain(buffer, at, payload),
            }
        } else put(buffer, at, std.mem.asBytes(&value)),
        else => @compileError("unhashable plain type " ++ @typeName(T)),
    }
}

/// Whether `hashPlain` of a `T` feeds exactly its bytes: an integer, enum
/// or float without padding bits.
fn wholeBytes(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .int => |info| @sizeOf(T) * 8 == info.bits,
        .float => |info| @sizeOf(T) * 8 == info.bits,
        .@"enum" => |info| @sizeOf(T) * 8 == @typeInfo(info.tag_type).int.bits,
        else => false,
    };
}

/// Slice operands are data, not structure: short ones (shapes, axes) are
/// hashed whole, long ones by length.
fn hashSlice(hasher: *std.hash.Wyhash, slice: anytype) void {
    hasher.update(std.mem.asBytes(&slice.len));
    const bytes = std.mem.sliceAsBytes(slice);
    if (bytes.len <= 256) hasher.update(bytes);
}

/// Replace wrapped tensors in a backend result with plan handles.
/// A backend that returns one of an entry's tensor operands as its result
/// consumed that operand (`subtractConsumeLeft` and the other consume
/// entries on native): the result now owns the tensor, so the operand's
/// handle must not free it when the caller frees the operand.
fn donated(inputs: []const *Handle, result: CT) void {
    for (inputs) |handle| {
        if (handle.inner == result and !handle.persistent) handle.external = true;
    }
}

fn wrapResult(self: *PlanCompute, comptime T: type, value: T) !T {
    if (T == CT) {
        const handle = try self.newHandle();
        handle.inner = value;
        if (self.guide == null) self.lifetimes.produced(self.allocator, handle.id, self.measure(value)) catch {};
        return @ptrCast(handle);
    }
    if (comptime !containsPointer(T)) return value;
    switch (@typeInfo(T)) {
        .optional => |info| return if (value) |item| try wrapResult(self, info.child, item) else null,
        .array => |info| {
            var out = value;
            for (&out, value) |*slot, item| slot.* = try wrapResult(self, info.child, item);
            return out;
        },
        .@"struct" => |info| {
            var out = value;
            inline for (info.field_names, info.field_types) |field_name, field_type| @field(out, field_name) = try wrapResult(self, field_type, @field(value, field_name));
            return out;
        },
        else => return value,
    }
}

fn Wrapper(comptime op: Op) type {
    @setEvalBranchQuota(200_000);
    const name = @tagName(op);
    const F = FnOf(@FieldType(VTable, name)).?;
    const info = @typeInfo(F).@"fn";
    const R = info.return_type.?;
    const Args = std.meta.ArgsTuple(F);
    const class = classify(op);
    const fallible = @typeInfo(R) == .error_union;

    return struct {
        fn P(comptime i: usize) type {
            return info.param_types[i].?;
        }

        fn innerFn(self: *PlanCompute) *const F {
            const slot = @field(self.inner.vtable, name);
            return if (@typeInfo(@TypeOf(slot)) == .optional) slot.? else slot;
        }

        fn zero() R {
            if (fallible) return error.PlanUnsupportedOp;
            return switch (@typeInfo(R)) {
                .void => {},
                .optional => null,
                else => std.mem.zeroes(R),
            };
        }

        /// The call's signature: operator, plain operands, tensor identities.
        /// Scalars that equal a step value hash as its slot, the slot a
        /// guide recorded for them while the forward follows one. A call
        /// that parts from its guide is hashed again without it: hashed
        /// through the guide, an operand whose recorded slot no longer
        /// holds its value hashes by value, and the forward recorded that,
        /// so the next forward under the key parted at the same call (each
        /// Inkling 2 append after the first, whose local first page and
        /// position were both zero).
        fn signature(self: *PlanCompute, args: *const Args) Error!u64 {
            const sig = try signatureOnce(self, args);
            const guide = self.guide orelse return sig;
            if (!self.guide_ok) return sig;
            const at = self.trace.items.len;
            if (at < guide.len and guide[at].sig == sig) return sig;
            self.guide_ok = false;
            defer self.guide_ok = true;
            return signatureOnce(self, args);
        }

        fn signatureOnce(self: *PlanCompute, args: *const Args) Error!u64 {
            self.sig_steps = false;
            self.sig_opaque = false;
            self.sig_host = 0;
            self.sig_scalars = 0;
            self.sig_slots = @as(u64, self.dynamic_len) << 60;
            self.sig_lane = laneOf(args);
            var hasher = std.hash.Wyhash.init(@backingInt(op));
            inline for (1..info.param_types.len) |i| try hashOperand(self, &hasher, op, std.fmt.comptimePrint("#{d}", .{i}), P(i), args[i]);
            return hasher.final();
        }

        /// The lane a request names (`lane`), else 0.
        fn laneOf(args: *const Args) u8 {
            inline for (1..info.param_types.len) |i| {
                const T = P(i);
                if (comptime paramKind(T) == .request and @hasField(@typeInfo(T).pointer.child, "lane")) return @intCast(args[i].lane);
            }
            return 0;
        }

        fn shapeKey(args: *const Args) u64 {
            var hasher = std.hash.Wyhash.init(0x6f7574636f6d65 ^ @as(u64, @backingInt(op)));
            inline for (1..info.param_types.len) |i| hashShapeOperand(&hasher, P(i), args[i]);
            return hasher.final();
        }

        /// `eager`, remembering whether an optional entry declined.
        fn ask(self: *PlanCompute, args: *const Args, sig: u64) R {
            const result = eager(self, args, sig);
            if (comptime fallible and @typeInfo(Payload(R)) == .optional and traits.entry(op).behavior != .stateful) {
                if (result) |value| self.learn(shapeKey(args), op, value == null) else |_| {}
            }
            return result;
        }

        /// Arguments for the wrapped backend: handles become its tensors.
        pub fn translate(self: *PlanCompute, args: *const Args) !Args {
            var out = args.*;
            out[0] = self.inner.ptr;
            inline for (1..info.param_types.len) |i| out[i] = try translateOperand(self, P(i), args[i]);
            return out;
        }

        fn countTensors(args: *const Args) usize {
            var count: usize = 0;
            inline for (1..info.param_types.len) |i| count += countOperand(P(i), args[i]);
            return count;
        }

        /// Run now: finish the pending segment first.
        fn eager(self: *PlanCompute, args: *const Args, sig: ?u64) R {
            const settled = if (comptime traits.entry(op).behavior == .readback and P(1) == CT) blk: {
                const handle = PlanCompute.handleOf(args[1]) catch break :blk false;
                if (!handle.persistent) self.readback = handle;
                break :blk handle.persistent;
            } else comptime traits.entry(op).behavior == .immediate;
            defer self.readback = null;
            if (!settled) self.flush_cause = name;
            if (!settled) self.flush() catch |err| {
                if (fallible) return err;
                self.deferred_error = err;
                return zero();
            };
            defer _ = self.scratch.reset(.retain_capacity);
            running_op = op;
            defer running_op = null;
            var host_start = if (self.options.profile) monotonicNs() else 0;
            defer if (self.options.profile) {
                self.stats.eager_ns += monotonicNs() -| host_start;
            };
            const call_args = translate(self, args) catch |err| {
                if (fallible) return err;
                self.deferred_error = err;
                return zero();
            };
            self.stats.eager_calls += 1;
            if (!settled) self.eager_by_op[@backingInt(op)] += 1;
            if (!settled) self.replayBreak("a call that ran eagerly");
            if (self.options.profile) self.stats.eager_ns += monotonicNs() -| host_start;
            const raw = @call(.auto, innerFn(self), call_args);
            if (self.options.profile) host_start = monotonicNs();
            const value = if (fallible) try raw else raw;
            if (comptime Payload(R) == CT or Payload(R) == ?CT) {
                const tensor: ?CT = value;
                if (tensor) |result| inline for (1..info.param_types.len) |i| {
                    if (comptime P(i) == CT) {
                        const operand = PlanCompute.handleOf(args[i]) catch null;
                        if (operand) |handle| donated(&.{handle}, result);
                    }
                };
            }
            const wrapped = wrapResult(self, Payload(R), value) catch |err| {
                if (fallible) return err;
                self.deferred_error = err;
                return zero();
            };
            if (sig) |s| {
                const null_result = if (comptime @typeInfo(Payload(R)) == .optional) wrapped == null else false;
                self.trace.append(self.allocator, .{ .sig = s, .null_result = null_result, .slots = self.sig_slots }) catch |err| {
                    if (fallible) return err;
                    self.deferred_error = err;
                };
            }
            return wrapped;
        }

        fn exec(self: *PlanCompute, node: *Node) anyerror!void {
            if (node.instruction == .fused_backend_call) {
                self.stats.ir_backend_calls += 1;
                self.opaque_by_op[@backingInt(op)] += 1;
            } else if (node.extra.len != 0) self.stats.ir_group_calls += 1;
            const stored: *const Args = @ptrCast(@alignCast(node.args));
            const call_args = try translate(self, stored);
            const result = try @call(.auto, innerFn(self), call_args);
            // An effect node has no tensor result to route. A bool write was
            // answered `true` when it deferred, so a backend decline here
            // would be a lost write: the forward diverges instead.
            if (comptime class == .effect and Payload(R) == bool) {
                if (!result) {
                    return error.PlanDiverged;
                }
                return;
            }
            if (comptime Payload(R) == void or class == .effect) return;
            const value = if (comptime @typeInfo(Payload(R)) == .optional) result orelse {
                // Synchronous borrowed calls may decline on any invocation.
                if (comptime op == .segmentAttention or op == .segmentAttentionGrouped) return;
                self.outcomes.put(self.allocator, self.outcomeKey(shapeKey(stored)), .mixed) catch {};
                self.mispredictions += 1;
                if (self.options.guides) |guides| guides.noteEntry(op, self.band, true);
                return error.PlanDiverged;
            } else result;
            if (comptime @TypeOf(value) == CT) {
                donated(node.inputs, value);
                node.out.inner = value;
                return;
            }
            inline for (comptime @typeInfo(@TypeOf(value)).@"struct".field_names, 0..) |field_name, i| {
                const handle = if (i == 0) node.out else node.extra[i - 1];
                handle.inner = @field(value, field_name);
                if (comptime op == .linearPair or op == .linearTriple or op == .linearNoBiasPair or op == .linearNoBiasQkv) {
                    if (PlanCompute.Source.projection(op, node, i)) |a| handle.matrix = .{ a.rows, a.out_dim };
                }
            }
        }

        /// Run this node and its only consumer as one fused entry. The
        /// fused entry takes this node's operands, then the consumer's
        /// operands after the intermediate tensor.
        fn fuse(self: *PlanCompute, node: *Node, consumer: *Node) anyerror!bool {
            inline for (traits.fusion_rules) |rule| {
                if (comptime std.mem.eql(u8, rule.first, name) and @hasField(VTable, rule.second) and @hasField(VTable, rule.fused)) {
                    if (consumer.op == @field(Op, rule.second)) {
                        const Second = comptime Wrapper(@field(Op, rule.second));
                        const Fused = comptime FnOf(@FieldType(VTable, rule.fused)).?;
                        const second_params = comptime Second.params();
                        comptime {
                            const fused_params = @typeInfo(Fused).@"fn".param_types;
                            const mismatch = "fusion rule " ++ rule.fused ++ " must take the operands of " ++ rule.first ++ " then those of " ++ rule.second ++ " after its input";
                            if (second_params.len < 2 or second_params[1].? != CT) @compileError(mismatch);
                            if (fused_params.len != info.param_types.len + second_params.len - 2) @compileError(mismatch);
                            for (info.param_types, 0..) |param, i| if (fused_params[i].? != param.?) @compileError(mismatch);
                            for (second_params[2..], 0..) |param, i| if (fused_params[info.param_types.len + i].? != param.?) @compileError(mismatch);
                            if (@typeInfo(Fused).@"fn".return_type.? != anyerror!?CT) @compileError("fusion rule " ++ rule.fused ++ " must return !?CT");
                        }
                        const fused_entry = @field(self.inner.vtable, rule.fused) orelse return false;
                        const consumer_stored: *const Second.Arguments = @ptrCast(@alignCast(consumer.args));
                        if (@as(*anyopaque, consumer_stored[1]) != @as(*anyopaque, @ptrCast(node.out))) return false;
                        const stored: *const Args = @ptrCast(@alignCast(node.args));
                        const call_args = try translate(self, stored);
                        const rest = try Second.translateAfterInput(self, consumer_stored);
                        var fused_args: std.meta.ArgsTuple(Fused) = undefined;
                        inline for (0..info.param_types.len) |i| fused_args[i] = call_args[i];
                        inline for (2..second_params.len) |i| fused_args[info.param_types.len + i - 2] = rest[i];
                        const result = (try @call(.auto, fused_entry, fused_args)) orelse return false;
                        consumer.out.inner = result;
                        return true;
                    }
                }
            }
            return false;
        }

        pub const Arguments = Args;

        pub fn params() []const ?type {
            return info.param_types;
        }

        /// `translate` for a consumer whose first tensor operand is an
        /// intermediate that was never materialized.
        pub fn translateAfterInput(self: *PlanCompute, args: *const Args) !Args {
            var copy = args.*;
            // Any realized tensor stands in for the skipped operand; the
            // fused entry never receives it.
            var placeholder = Handle{ .id = 0, .inner = self.inner.ptr };
            copy[1] = @ptrCast(&placeholder);
            return translate(self, &copy);
        }

        const has_fusion = blk: {
            for (traits.fusion_rules) |rule| {
                if (std.mem.eql(u8, rule.first, name) and @hasField(VTable, rule.second) and @hasField(VTable, rule.fused)) break :blk true;
            }
            break :blk false;
        };

        /// `ANTFLY_INFERENCE_PLAN_STATS=1`: the op and args of the call that
        /// just broke a guide, with the call-site's index and the recorded
        /// vs. seen signature hash. Run two forwards and compare this line
        /// at the same `trace[]` index across them to spot which argument
        /// changed (a step's position, a cache length, a host-read route).
        fn logDivergeIfPending(self: *PlanCompute, args: *const Args) void {
            if (!self.diverge_pending) return;
            self.diverge_pending = false;
            var line: PlanCompute.LineBuf = .{};
            inline for (1..info.param_types.len) |i| {
                if (i > 1) line.writeAll(", ");
                PlanCompute.describeOperand(self, &line, P(i), args[i]);
            }
            std.log.info("plan: diverged at trace[{d}]: op={s} recorded_sig=0x{x} got_sig=0x{x} args=({s})", .{ self.diverge_at, name, self.diverge_sig_expected, self.diverge_sig_got, line.slice() });
        }

        /// A write into an operand: a node with no result, kept in order and
        /// never dead. Its placeholder result is released once it runs.
        fn effect(self: *PlanCompute, args: *const Args) R {
            const record_start = if (self.options.profile) monotonicNs() else 0;
            defer if (self.options.profile) {
                self.stats.record_ns += monotonicNs() -| record_start;
            };
            if (self.deferred_error) |err| {
                self.deferred_error = null;
                return err;
            }
            const sig = try signature(self, args);
            _ = self.guard(sig);
            logDivergeIfPending(self, args);
            const arena = self.arena.allocator();
            const stored = try arena.create(Args);
            stored.* = args.*;
            const inputs = try arena.alloc(*Handle, countTensors(args));
            var at: usize = 0;
            inline for (1..info.param_types.len) |i| stored[i] = try storeOperand(self, arena, P(i), args[i], inputs, &at);
            const out = try self.newHandle();
            errdefer self.destroyHandle(out);
            out.pending = true;
            out.freed = true;
            const node = try arena.create(Node);
            node.* = .{ .op = op, .args = stored, .inputs = inputs, .out = out, .exec = exec, .pure = false, .sig = sig, .steps = self.sig_steps, .host_hash = self.sig_host, .opaque_host = self.sig_opaque };
            try self.nodes.ensureUnusedCapacity(self.allocator, 1);
            try self.trace.append(self.allocator, .{ .sig = sig, .null_result = false, .slots = self.sig_slots });
            node.out.producer = @intCast(self.nodes.items.len);
            for (node.extra) |other| other.producer = node.out.producer;
            self.nodes.appendAssumeCapacity(node);
            for (inputs) |input| input.pending_uses += 1;
            self.stats.nodes += 1;
            // A write whose signature still answers the host something
            // (`copyElements`' success flag, unlike `cacheWrite`'s `void`):
            // deferred like any other effect, so the host sees success now
            // and the real backend's answer lands only when the node runs.
            if (comptime Payload(R) == bool) return true;
        }

        fn lazy(self: *PlanCompute, args: *const Args) R {
            const record_start = if (self.options.profile) monotonicNs() else 0;
            defer if (self.options.profile) {
                self.stats.record_ns += monotonicNs() -| record_start;
            };
            if (self.deferred_error) |err| {
                self.deferred_error = null;
                return err;
            }
            const sig = try signature(self, args);
            const nullable = comptime @typeInfo(Payload(R)) == .optional;
            if (!nullable) {
                _ = self.guard(sig);
                logDivergeIfPending(self, args);
            }
            if (nullable) {
                const predicted = if (self.options.ask_optional) null else self.expectNull(sig, shapeKey(args), op);
                logDivergeIfPending(self, args);
                const null_result = predicted orelse return ask(self, args, sig);
                if (null_result) {
                    self.stats.predicted_null += 1;
                    try self.trace.append(self.allocator, .{ .sig = sig, .null_result = true, .slots = self.sig_slots });
                    return null;
                }
            }
            const arena = self.arena.allocator();
            const stored = try arena.create(Args);
            stored.* = args.*;
            const inputs = try arena.alloc(*Handle, countTensors(args));
            var at: usize = 0;
            inline for (1..info.param_types.len) |i| stored[i] = try storeOperand(self, arena, P(i), args[i], inputs, &at);
            const out = try self.newHandle();
            errdefer self.destroyHandle(out);
            out.pending = true;
            const node = try arena.create(Node);
            node.* = .{ .op = op, .args = stored, .inputs = inputs, .out = out, .exec = exec, .fuse = if (has_fusion) fuse else null, .pure = comptime traits.entry(op).behavior == .pure, .sig = sig, .steps = self.sig_steps, .host_hash = self.sig_host, .opaque_host = self.sig_opaque };
            const Value = Results(R);
            var value: Value = undefined;
            if (comptime Value == CT) {
                value = @ptrCast(out);
            } else {
                const names = comptime @typeInfo(Value).@"struct".field_names;
                const extra = try arena.alloc(*Handle, names.len - 1);
                var made: usize = 0;
                errdefer for (extra[0..made]) |other| self.destroyHandle(other);
                for (extra, 1..) |*slot, index| {
                    slot.* = try self.newHandle();
                    slot.*.port = @intCast(index);
                    slot.*.pending = true;
                    made += 1;
                }
                node.extra = extra;
                inline for (names, 0..) |field_name, i| @field(value, field_name) = @ptrCast(if (i == 0) out else extra[i - 1]);
            }
            try self.nodes.ensureUnusedCapacity(self.allocator, 1);
            try self.trace.append(self.allocator, .{ .sig = sig, .null_result = false, .slots = self.sig_slots });
            node.out.producer = @intCast(self.nodes.items.len);
            for (node.extra) |other| other.producer = node.out.producer;
            self.nodes.appendAssumeCapacity(node);
            for (inputs) |input| input.pending_uses += 1;
            self.stats.nodes += 1;
            if (self.options.segment_nodes != 0 and self.guide != null and self.guide_ok and self.nodes.items.len >= self.options.segment_nodes) {
                self.flush_cause = "segment_nodes";
                try self.flush();
            }
            return value;
        }

        /// Bytes of host data the call's slices hold.
        fn hostBytes(args: *const Args) usize {
            var total: usize = 0;
            inline for (1..info.param_types.len) |i| total +|= operandHostBytes(P(i), args[i]);
            return total;
        }

        fn borrowsHost() bool {
            for (info.param_types[1..]) |T| switch (paramKind(T.?)) {
                .slice, .opt_slice, .request, .variant, .records, .host_out => return true,
                else => {},
            };
            return false;
        }

        fn call(args: Args) R {
            if (comptime class == .unsupported) {
                if (comptime P(0) == *anyopaque) {
                    const owner: *PlanCompute = @ptrCast(@alignCast(args[0]));
                    if (owner.unsupported == null) owner.unsupported = name;
                }
                return zero();
            }
            const self: *PlanCompute = @ptrCast(@alignCast(args[0]));
            if (comptime op == .evalTensor) {
                if (self.options.absorb_eval_tensor) {
                    _ = try self.operandHandle(args[1]);
                    return;
                }
            }
            if (comptime (class == .lazy or class == .effect) and borrowsHost()) {
                // Deferring copies the call's host data into the segment
                // arena. Without frames nothing is gained by deferring a
                // large upload: it runs now, reading the caller's memory (a
                // GLiNER job's 295 MB of frozen weights, or a Decider
                // update's 80 KB of rows, were copied first).
                if (self.options.preserve_host_identity or (!self.options.frames and hostBytes(&args) > max_deferred_host_bytes)) {
                    const sig = try signature(self, &args);
                    _ = self.guard(sig);
                    return eager(self, &args, sig);
                }
            }
            switch (comptime class) {
                .unsupported => unreachable,
                .free => return self.freeHandle(args[1]),
                .weight => return self.weight(args[1]),
                .query => {
                    var direct = args;
                    direct[0] = self.inner.ptr;
                    return @call(.auto, innerFn(self), direct);
                },
                .borrowed => switch (comptime op) {
                    .gqaPagedAttention => return (try self.runBorrowedAttention(op, args)) orelse error.PlanValueUnavailable,
                    .segmentAttention, .segmentAttentionGrouped => return self.runBorrowedAttention(op, args),
                    else => return eager(self, &args, null),
                },
                .lazy => return lazy(self, &args),
                .effect => return effect(self, &args),
                .eager => {
                    if (comptime traits.entry(op).behavior == .persistent) {
                        if (comptime info.param_types.len != 2 or paramKind(P(1)) != .request or R != anyerror!CT)
                            @compileError("a persistent entry takes one request of host data and returns a tensor: " ++ name);
                        var hasher = std.hash.Wyhash.init(0x70657273 ^ @as(u64, @backingInt(op)));
                        std.hash.autoHashStrat(&hasher, args[1].*, .Deep);
                        // Tagged apart from `weight`'s names and the forward's own ids.
                        const id = (hasher.final() >> 3) | (@as(u64, 3) << 61);
                        if (self.weights.get(id)) |handle| return @ptrCast(handle);
                        var direct = args;
                        direct[0] = self.inner.ptr;
                        const tensor = try @call(.auto, innerFn(self), direct);
                        errdefer self.inner.vtable.freeTensor(self.inner.ptr, tensor);
                        return self.persistentHandle(id, tensor);
                    }
                    // A frame that holds its buffers (Metal) takes a host
                    // copy as one more command; run outside it, the copy
                    // would be a command buffer and a wait of its own.
                    if (comptime traits.entry(op).behavior == .immediate) {
                        if (self.inner.traits().frames_hold_buffers) return lazy(self, &args);
                    }
                    const sig = signature(self, &args) catch |err| {
                        if (fallible) return err;
                        self.deferred_error = err;
                        return zero();
                    };
                    // An optional entry that declined before declines again
                    // without ending the segment. Its caller takes the same
                    // fallback either way.
                    if (comptime fallible and @typeInfo(Payload(R)) == .optional) {
                        if (!self.options.ask_optional and (self.expectNull(sig, shapeKey(&args), op) orelse false)) {
                            self.stats.predicted_null += 1;
                            try self.trace.append(self.allocator, .{ .sig = sig, .null_result = true, .slots = self.sig_slots });
                            return null;
                        }
                    }
                    if (comptime fallible and @typeInfo(Payload(R)) == .optional) return ask(self, &args, sig);
                    _ = self.guard(sig);
                    return eager(self, &args, sig);
                },
            }
        }

        pub const entry = @field(@This(), std.fmt.comptimePrint("a{d}", .{info.param_types.len}));

        fn a1(p0: P(0)) R {
            return call(.{p0});
        }
        fn a2(p0: P(0), p1: P(1)) R {
            return call(.{ p0, p1 });
        }
        fn a3(p0: P(0), p1: P(1), p2: P(2)) R {
            return call(.{ p0, p1, p2 });
        }
        fn a4(p0: P(0), p1: P(1), p2: P(2), p3: P(3)) R {
            return call(.{ p0, p1, p2, p3 });
        }
        fn a5(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4)) R {
            return call(.{ p0, p1, p2, p3, p4 });
        }
        fn a6(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5)) R {
            return call(.{ p0, p1, p2, p3, p4, p5 });
        }
        fn a7(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6 });
        }
        fn a8(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7 });
        }
        fn a9(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8 });
        }
        fn a10(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9 });
        }
        fn a11(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10 });
        }
        fn a12(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11 });
        }
        fn a13(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12 });
        }
        fn a14(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12), p13: P(13)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13 });
        }
        fn a15(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12), p13: P(13), p14: P(14)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14 });
        }
        fn a16(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12), p13: P(13), p14: P(14), p15: P(15)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15 });
        }

        fn a17(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12), p13: P(13), p14: P(14), p15: P(15), p16: P(16)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15, p16 });
        }

        fn a18(p0: P(0), p1: P(1), p2: P(2), p3: P(3), p4: P(4), p5: P(5), p6: P(6), p7: P(7), p8: P(8), p9: P(9), p10: P(10), p11: P(11), p12: P(12), p13: P(13), p14: P(14), p15: P(15), p16: P(16), p17: P(17)) R {
            return call(.{ p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15, p16, p17 });
        }
    };
}

/// `hashPlain` before it gathered bytes: one update per leaf.
fn hashPlainLeaves(hasher: *std.hash.Wyhash, value: anytype) void {
    const T = @TypeOf(value);
    switch (@typeInfo(T)) {
        .int => hasher.update(std.mem.asBytes(&value)),
        .bool => hasher.update(&.{@intFromBool(value)}),
        .@"enum" => {
            const tag = @backingInt(value);
            hasher.update(std.mem.asBytes(&tag));
        },
        .float => |info| {
            const bits: @Int(.unsigned, info.bits) = @bitCast(value);
            hasher.update(std.mem.asBytes(&bits));
        },
        .array => for (value) |item| hashPlainLeaves(hasher, item),
        .optional => if (value) |item| {
            hasher.update(&.{1});
            hashPlainLeaves(hasher, item);
        } else hasher.update(&.{0}),
        .@"struct" => |info| inline for (info.field_names) |field_name| hashPlainLeaves(hasher, @field(value, field_name)),
        .@"union" => {
            const tag = @backingInt(std.meta.activeTag(value));
            hasher.update(std.mem.asBytes(&tag));
            switch (value) {
                inline else => |payload| hashPlainLeaves(hasher, payload),
            }
        },
        else => unreachable,
    }
}

test "plan compute signatures hash a compound plain value in one update to the same value as leaf by leaf" {
    const Shape = @import("ml").graph.Shape;
    const instruction = ops.resident_program.Instruction{
        .op = .{ .reshape = .{ .new_shape = Shape.init(.f32, &.{ 3, 5 }) } },
        .output = Shape.init(.f32, &.{ 3, 5 }),
        .inputs = .{ Shape.init(.f32, &.{15}), Shape.init(.i32, &.{ 1, 2, 3 }), .{}, .{} },
        .num_inputs = 2,
    };
    const Mixed = struct { scale: f32, flag: bool, pick: ?u16, dims: [6]i64, tail: [3]bool };
    const mixed = Mixed{ .scale = -0.5, .flag = true, .pick = null, .dims = .{ 1, -2, 3, 4, 5, 6 }, .tail = .{ true, false, true } };
    inline for (.{ instruction, mixed, instruction.inputs }) |value| {
        var gathered = std.hash.Wyhash.init(7);
        hashPlain(&gathered, value);
        var leaves = std.hash.Wyhash.init(7);
        hashPlainLeaves(&leaves, value);
        try std.testing.expectEqual(leaves.final(), gathered.final());
    }
}

test "row-batched cache-attention classifies the same as its single-row counterpart" {
    // `cacheAttentionRows`/`cacheAppendAttentionRows` take the same kinds of
    // operands (tensors, tensor arrays, plain slices of scalars) as
    // `cacheAttention`/`cacheAppendAttention`, so they must stay `.lazy`
    // too: a guided batched decode step only stays one segment if these
    // calls defer like their single-row counterparts rather than forcing an
    // eager call (which would flush the segment) on every row-batch step.
    try std.testing.expectEqual(Class.lazy, comptime classify(.cacheAttention));
    try std.testing.expectEqual(Class.lazy, comptime classify(.cacheAppendAttention));
    try std.testing.expectEqual(Class.lazy, comptime classify(.cacheAttentionRows));
    try std.testing.expectEqual(Class.lazy, comptime classify(.cacheAppendAttentionRows));
}

test "device-only MoE routing records as plan nodes" {
    // Route selection returns its routes as tensors and the routed experts
    // take them as tensors, so a planned step defers both without a readback.
    try std.testing.expectEqual(Class.lazy, comptime classify(.moeSelectRoutesTensor));
    try std.testing.expectEqual(Class.lazy, comptime classify(.moeRoutedExperts));
}

test "a write op that still answers bool defers like a void write" {
    // copyElements (Inkling 2's residual-stack bookkeeping, called dozens of
    // times per decode step) answers `anyerror!bool`, not `anyerror!void`
    // like cacheWrite. Before widening the write-effect check to accept a
    // bool payload, its signature fell outside `.effect`'s eligibility and
    // it classified as `.eager`, ending the plan's segment on every call.
    try std.testing.expectEqual(Class.effect, comptime classify(.copyElements));
}

fn testNativePlan(a: std.mem.Allocator) !struct { plan: *PlanCompute, cb: ComputeBackend, store: *@import("../ops/native_compute.zig").WeightStore } {
    const native = @import("../ops/native_compute.zig");
    const store = try a.create(native.WeightStore);
    errdefer a.destroy(store);
    store.* = .{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    const cb = try @import("../backends/compute_factory.zig").createNative(a, store, null, null, .{ .prepare_native_weight_matrices = false });
    errdefer cb.deinit();
    return .{ .plan = try PlanCompute.create(a, cb, .{}), .cb = cb, .store = store };
}

/// One operand's signature bytes under the forward `plan` has begun, the
/// way `signature()` resets and hashes each call.
fn testOperandHash(plan: *PlanCompute, comptime op: Op, comptime path: []const u8, comptime T: type, value: T) !u64 {
    plan.sig_scalars = 0;
    plan.sig_slots = @as(u64, plan.dynamic_len) << 60;
    var hasher = std.hash.Wyhash.init(0);
    try hashOperand(plan, &hasher, op, path, T, value);
    return hasher.final();
}

test "a declared step operand nested in a plain struct takes the step's slot" {
    // The paged-attention request carries the step's position inside a
    // nested query struct and its visible range inside another; both are
    // declared (`traits.stepOperands`), so a plan recorded at one step
    // guides the next, including a sliding window's start once past it.
    const a = std.testing.allocator;
    const t = try testNativePlan(a);
    defer {
        t.plan.destroy();
        t.cb.deinit();
        t.store.deinitOwned();
        a.destroy(t.store);
    }
    const window: usize = 1024;
    var query: [2]u64 = undefined;
    var range: [2]u64 = undefined;
    for ([_]usize{ 2000, 2050 }, &query, &range) |position, *q, *r| {
        const start = position -| window;
        t.plan.beginStepWithExtra(0, position, position + 1, &.{start});
        q.* = try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, .{ .rows = 1, .start = @intCast(position), .q_heads = 8, .kv_heads = 2, .relative_extent = 64, .score_scale = 1 });
        r.* = try testOperandHash(t.plan, .pagedRelativeAttention, "range", ops.PagedKvRange, .{ .first_page = 0, .page_count = 9, .physical_pages = 16, .page_tokens = 256, .visible_start = start, .visible_end = position + 1 });
    }
    try std.testing.expectEqual(query[0], query[1]);
    try std.testing.expectEqual(range[0], range[1]);
}

test "a batched step's call binds its own lane's step values, even where lanes coincide" {
    const a = std.testing.allocator;
    const t = try testNativePlan(a);
    defer {
        t.plan.destroy();
        t.cb.deinit();
        t.store.deinitOwned();
        a.destroy(t.store);
    }
    const Lane = ops.ComputeBackend.StepLane;
    const query = struct {
        fn at(position: usize) ops.PagedRelativeQuery {
            return .{ .rows = 1, .start = @intCast(position), .q_heads = 8, .kv_heads = 2, .relative_extent = 64, .score_scale = 1 };
        }
    }.at;
    // Step one: both lanes at row 40. Step two: lane 0 at 41, lane 1 at 90.
    t.plan.beginStepLanes(0, &[_]Lane{ .{ .position = 40, .length = 41 }, .{ .position = 40, .length = 41 } });
    try std.testing.expectEqual(@as(u8, 2), t.plan.step.?.lane_count);
    t.plan.sig_lane = 1;
    const lane1_first = try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, query(40));
    t.plan.sig_lane = 0;
    const lane0_first = try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, query(40));
    t.plan.beginStepLanes(0, &[_]Lane{ .{ .position = 41, .length = 42 }, .{ .position = 90, .length = 91 } });
    t.plan.sig_lane = 1;
    const lane1_second = try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, query(90));
    t.plan.sig_lane = 0;
    const lane0_second = try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, query(41));
    // Each lane's call takes its lane's slot at both steps.
    try std.testing.expectEqual(lane1_first, lane1_second);
    try std.testing.expectEqual(lane0_first, lane0_second);
    // Lane 0 does not take lane 1's value: 90 is no slot of lane 0.
    t.plan.sig_lane = 0;
    try std.testing.expect(lane0_second != try testOperandHash(t.plan, .pagedRelativeAttention, "attention", ops.PagedRelativeQuery, query(90)));
    // A single-sequence step afterwards is unaffected.
    t.plan.beginStep(0, 7, 8);
    try std.testing.expectEqual(@as(u8, 0), t.plan.lane_stride);
}

test "an undeclared scalar that equals the step's position is hashed by value" {
    // A layer index, a head count or a row count can equal the cache
    // position at some step. None is a per-step operand, so none may take
    // the position's slot: the call would match a guide at that step and
    // diverge at the next.
    const a = std.testing.allocator;
    const t = try testNativePlan(a);
    defer {
        t.plan.destroy();
        t.cb.deinit();
        t.store.deinitOwned();
        a.destroy(t.store);
    }
    // `rope`'s third parameter is its row count, its seventh the position.
    t.plan.beginStep(0, 7, 8);
    const rows_at_7 = try testOperandHash(t.plan, .rope, "#2", usize, 7);
    const position_at_7 = try testOperandHash(t.plan, .rope, "#7", usize, 7);
    t.plan.beginStep(0, 9, 10);
    const rows_at_9 = try testOperandHash(t.plan, .rope, "#2", usize, 7);
    const position_at_9 = try testOperandHash(t.plan, .rope, "#7", usize, 9);
    try std.testing.expectEqual(rows_at_7, rows_at_9);
    try std.testing.expectEqual(position_at_7, position_at_9);
    try std.testing.expect(rows_at_7 != position_at_7);
    // A declared operand holding some other value keeps that value.
    try std.testing.expect(position_at_9 != try testOperandHash(t.plan, .rope, "#7", usize, 4));
}

test "elementView is exempt from the borrowed-operand check and defers like any device op" {
    // ElementViewRequest holds a tensor and three scalars, nothing
    // host-borrowed; its `device_view` trait exempts it from
    // `borrowsOperands`'s name match on "View" without loosening that
    // check for anything else.
    try std.testing.expectEqual(Class.lazy, comptime classify(.elementView));
}

/// Metal's `fromFloat32Shape` keeps a host array off the device unless
/// asked, so `elementView` would have nothing to view. The environment
/// switch is cached per process, so set the backend's own flag.
fn forceMetalFloat32Upload(cb: ops.ComputeBackend) void {
    if (comptime !@import("build_options").enable_metal) return;
    if (cb.kind() != .metal) return;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.upload_f32_inputs = true;
}

fn checkElementViewSurvivesParentFree(cb: ops.ComputeBackend, _: ops.ComputeBackend) !void {
    forceMetalFloat32Upload(cb);
    const a = std.testing.allocator;
    const plan = try PlanCompute.create(a, cb, .{});
    defer plan.destroy();
    const forward = plan.backend();
    const forward_key: u64 = 0x454c454d454e5456; // "ELEMENTV", an arbitrary fixed key.

    // First forward: make the parent through the plan itself (a Handle the
    // plan owns, same as Inkling 2's own plan-local temporaries), view row
    // 1, free the parent while the view is still the plan's only handle on
    // that row, then read the view back. The view's node runs deferred at
    // `plan.end()`, after the free above was only recorded (not yet asked
    // of the backend) - so the parent's real tensor must still be
    // materialized when the view's node actually runs.
    plan.begin(forward_key);
    const tensor = try forward.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 2, 4 });
    const view = (try forward.elementView(&.{ .tensor = tensor, .first = 4, .rows = 1, .cols = 4 })) orelse return error.UnsupportedOperation;
    forward.free(tensor);
    const first = try forward.toFloat32(view, a);
    defer a.free(first);
    forward.free(view);
    try plan.end();
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 7, 8 }, first);

    // Second forward, same key and the same host data: `fromFloat32Shape`
    // hashes its host bytes into the signature (it is genuinely new data
    // every call, not a dynamic scalar slot), so only a byte-identical
    // repeat can match the first recording's guide. A guided replay must
    // answer the same values as the first, unguided, recording did.
    plan.begin(forward_key);
    const second_tensor = try forward.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 2, 4 });
    const second_view = (try forward.elementView(&.{ .tensor = second_tensor, .first = 4, .rows = 1, .cols = 4 })) orelse return error.UnsupportedOperation;
    forward.free(second_tensor);
    const second = try forward.toFloat32(second_view, a);
    defer a.free(second);
    forward.free(second_view);
    try plan.end();
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 7, 8 }, second);
    try std.testing.expect(plan.stats.guided_forwards >= 1);
}

// Native has no `elementView` (only Metal and CUDA implement it; see
// `traits.zig`'s `device_view` comment), so only those two run here.

test "elementView survives its parent being freed within the same plan forward, on Metal" {
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkElementViewSurvivesParentFree);
}

test "elementView survives its parent being freed within the same plan forward, on CUDA" {
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkElementViewSurvivesParentFree);
}

fn checkElementViewOrdersAroundCopyElements(cb: ops.ComputeBackend, _: ops.ComputeBackend) !void {
    forceMetalFloat32Upload(cb);
    const a = std.testing.allocator;
    const parent = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 2, 4 });
    defer cb.free(parent);
    const plan = try PlanCompute.create(a, cb, .{ .adopt_foreign = true });
    defer plan.destroy();
    const forward = plan.backend();

    // Both elementView and copyElements are deferred (`.lazy`/`.effect`):
    // neither is a fusion or rewrite candidate (traits.fusion_rules and
    // rewrites.zig name neither), so they keep the order they were called
    // in. Read row 1 before the write, write row 0 from row 1's source
    // data, then read row 0 - the second read must see the write, not
    // whatever ran first inside the deferred segment.
    plan.begin(0x454c454d454e5456);
    const before_write = (try forward.elementView(&.{ .tensor = parent, .first = 4, .rows = 1, .cols = 4 })) orelse return error.UnsupportedOperation;
    const before = try forward.toFloat32(before_write, a);
    defer a.free(before);
    forward.free(before_write);
    if (!try forward.copyElements(&.{ .dst = parent, .dst_first = 0, .src = parent, .src_first = 4, .count = 4 })) return error.UnsupportedOperation;
    const after_write = (try forward.elementView(&.{ .tensor = parent, .first = 0, .rows = 1, .cols = 4 })) orelse return error.UnsupportedOperation;
    const after = try forward.toFloat32(after_write, a);
    defer a.free(after);
    forward.free(after_write);
    try plan.end();
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 7, 8 }, before);
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 7, 8 }, after);
}

test "elementView keeps eager order around a copyElements write to the same parent, on Metal" {
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkElementViewOrdersAroundCopyElements);
}

test "elementView keeps eager order around a copyElements write to the same parent, on CUDA" {
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkElementViewOrdersAroundCopyElements);
}
