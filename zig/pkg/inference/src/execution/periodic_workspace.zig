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

//! Physical workspace for fixed-address iteration replay. A provider binds aligned
//! views of one admitted allocation before capture and owns its retirement.
const std = @import("std");
const platform = @import("antfly_platform");
const run_memory = @import("../runtime/tier/memory.zig");

const default_temp_arena_admission_budget_bytes: usize = 512 * 1024 * 1024;

/// Resolve a non-optional physical-footprint ceiling. An explicit arena limit
/// can narrow, but never widen, request-level scratch or backend/combined
/// memory policy. Without a request budget (diagnostic backends and unit
/// tests), retain a conservative bounded default instead of treating zero as
/// unlimited.
pub fn admissionBudget(
    configured_bytes: ?usize,
    run_budget: ?*const run_memory.RunBudget,
) usize {
    var admission_budget = configured_bytes orelse default_temp_arena_admission_budget_bytes;
    const budget = run_budget orelse return admission_budget;

    const scratch_limit = budget.limits.scratch_limit_bytes;
    if (configured_bytes == null and scratch_limit != 0) {
        admission_budget = scratch_limit;
    } else if (scratch_limit != 0) {
        admission_budget = @min(admission_budget, scratch_limit);
    }

    // `backend_scratch_bytes` is the request's estimate for this same scratch
    // domain and would double-count the arena. We only subtract independently
    // resident weight/KV reservations when calculating remaining headroom.
    const backend_non_scratch = std.math.add(
        usize,
        budget.backend_weight_bytes,
        budget.backend_kv_bytes,
    ) catch std.math.maxInt(usize);
    if (budget.limits.backend_limit_bytes != 0) {
        admission_budget = @min(
            admission_budget,
            budget.limits.backend_limit_bytes -| backend_non_scratch,
        );
    }
    if (budget.limits.combined_limit_bytes != 0) {
        const combined_non_arena = std.math.add(
            usize,
            budget.hostTotalBytes(),
            backend_non_scratch,
        ) catch std.math.maxInt(usize);
        admission_budget = @min(
            admission_budget,
            budget.limits.combined_limit_bytes -| combined_non_arena,
        );
    }
    return admission_budget;
}

/// Color nonoverlapping decode lifetimes by physical byte width. An output
/// still owned at the boundary has a dedicated region in the next iteration.
pub const Banks = struct {
    first: []const u16 = &.{},
    interior: []const bool = &.{},
    pub const live = std.math.maxInt(u16);

    /// ends[i] is the number of allocations already issued at the point the
    /// owning buffer was released. Borrowed views never close a lifetime.
    pub fn fromLifetimes(a: std.mem.Allocator, lengths: []const usize, ends: []const u16) !Banks {
        if (lengths.len == 0 or lengths.len != ends.len or lengths.len >= live) return .{};
        for (ends, 0..) |end, i| if (end != live and (end <= i or end > lengths.len)) return error.InvalidExecutionPlan;
        const first = try a.alloc(u16, lengths.len);
        errdefer a.free(first);
        const interior = try a.alloc(bool, lengths.len);
        errdefer a.free(interior);
        // Each operation enters a retirement list once. At its release it
        // pushes its region onto the idle list for that width.
        const Link = struct { retiring: u16 = live, next: u16 = live, next_idle: u16 = live };
        const links = try a.alloc(Link, lengths.len + 1);
        defer a.free(links);
        @memset(links, .{});
        var idle = std.AutoHashMapUnmanaged(usize, u16){};
        defer idle.deinit(a);
        for (lengths, ends, 0..) |bytes, end, i| {
            var retired = links[i].retiring;
            while (retired != live) {
                const bank = first[retired];
                const head = idle.getPtr(lengths[retired]).?;
                links[bank].next_idle = head.*;
                head.* = bank;
                retired = links[retired].next;
            }
            first[i] = @intCast(i);
            interior[i] = end != live;
            if (!interior[i]) continue;
            const entry = try idle.getOrPut(a, bytes);
            if (!entry.found_existing) entry.value_ptr.* = live;
            if (entry.value_ptr.* != live) {
                first[i] = entry.value_ptr.*;
                entry.value_ptr.* = links[first[i]].next_idle;
            }
            links[i].next = links[end].retiring;
            links[end].retiring = @intCast(i);
        }
        return .{ .first = first, .interior = interior };
    }

    pub fn deinit(self: Banks, allocator: std.mem.Allocator) void {
        if (self.first.len != 0) allocator.free(self.first);
        if (self.interior.len != 0) allocator.free(self.interior);
    }

    pub fn index(self: Banks, ordinal: usize) u16 {
        return if (self.first.len == 0) @intCast(ordinal) else self.first[ordinal];
    }
};

pub const Slot = struct {
    bytes: usize,
    offset: usize,
    ticket: u32 = 0,
    // An idle bank may serve any interior value of this physical size. Banks
    // carrying a value through an iteration boundary keep their own address.
    size_class: ?u16 = null,
    has_boundary_width: bool = false,
    next_idle: ?u16 = null,
    first_idle: ?u16 = null,
};

/// Physical bank offsets and lifetime classes for a single repeating program.
/// All sizes and aliases are validated before the provider retires or replaces
/// its current allocation. Only the provider owns the backing and stream.
pub const PhysicalLayout = struct {
    slots: []Slot = &.{},
    classes: std.AutoHashMapUnmanaged(usize, u16) = .empty,
    boundary: std.AutoHashMapUnmanaged(usize, u16) = .empty,
    interior_operations: usize = 0,
    compact: bool = false,
    in_use: usize = 0,

    pub fn init(a: std.mem.Allocator, lengths: []const usize, banks: Banks, expected_bytes: usize) !PhysicalLayout {
        const compact = banks.interior.len != 0;
        if (lengths.len == 0 or lengths.len >= Banks.live or
            banks.first.len != banks.interior.len or (compact and banks.first.len != lengths.len)) return error.InvalidExecutionPlan;
        var regions: usize = 0;
        var external: usize = 0;
        for (lengths, 0..) |width, i| {
            const parent = banks.index(i);
            if (width == 0 or parent > i or banks.index(parent) != parent or lengths[parent] != width) return error.InvalidExecutionPlan;
            if (parent != i and (!banks.interior[i] or !banks.interior[parent])) return error.InvalidExecutionPlan;
            if (parent == i) regions += 1;
            if (compact and !banks.interior[i]) external += 1;
        }
        var result = PhysicalLayout{ .compact = compact, .interior_operations = if (compact) lengths.len - external else 0 };
        errdefer result.deinit(a);
        result.slots = try a.alloc(Slot, regions);
        if (compact) {
            try result.classes.ensureTotalCapacity(a, @intCast(regions - external));
            try result.boundary.ensureTotalCapacity(a, @intCast(external));
        }
        var next: usize = 0;
        var end: usize = 0;
        for (lengths, 0..) |width, i| {
            if (banks.index(i) != i) continue;
            const offset = try slotOffset(end);
            end = try std.math.add(usize, offset, width);
            result.slots[next] = .{ .offset = offset, .bytes = width };
            if (compact and !banks.interior[i]) result.boundary.putAssumeCapacity(i, @intCast(next));
            next += 1;
        }
        if (end != expected_bytes) return error.InvalidExecutionPlan;
        if (!compact) return result;
        // The first idle bank and its followers retain physical order across
        // installations. Boundary values never join an interchangeable class.
        var i = lengths.len;
        while (i != 0) {
            i -= 1;
            if (banks.index(i) != i) continue;
            next -= 1;
            if (!banks.interior[i]) continue;
            const slot = &result.slots[next];
            const entry = result.classes.getOrPutAssumeCapacity(slot.bytes);
            if (!entry.found_existing) entry.value_ptr.* = @intCast(next);
            const class = entry.value_ptr.*;
            slot.size_class = class;
            slot.next_idle = result.slots[class].first_idle;
            result.slots[class].first_idle = @intCast(next);
        }
        var carried = result.boundary.valueIterator();
        while (carried.next()) |bank| {
            if (result.classes.get(result.slots[bank.*].bytes)) |class| result.slots[class].has_boundary_width = true;
        }
        return result;
    }

    /// Each claim is a logical span in the one provider-owned allocation.
    /// The caller holds the submission lock and supplies a ticket sequence
    /// that outlives individual layouts, including reuse of a parked backing.
    pub const Claim = struct { bank: u16, ticket: u32, offset: usize };

    pub fn ordinal(seq: usize, skip: usize, period: usize) ?usize {
        if (period == 0 or seq < skip) return null;
        return (seq - skip) % period;
    }

    pub fn bankFor(self: *const PhysicalLayout, bytes: usize, seq: usize, skip: usize, period: usize) ?u16 {
        if (self.compact) {
            const class = self.classes.get(bytes);
            // Interior-only widths do not depend on the schedule phase.
            if (class) |bank| if (!self.slots[bank].has_boundary_width) return bank;
            const index = ordinal(seq, skip, period) orelse return null;
            return self.boundary.get(index) orelse class;
        }
        const index = ordinal(seq, skip, period) orelse return null;
        return if (index < self.slots.len) @intCast(index) else null;
    }

    pub fn claim(self: *PhysicalLayout, root: u16, bytes: usize, sequence: *u32) error{ WorkspaceBusy, InvalidExecutionPlan }!Claim {
        if (root >= self.slots.len) return error.InvalidExecutionPlan;
        const group = self.slots[root].size_class;
        const bank = if (group) |class| self.slots[class].first_idle orelse return error.WorkspaceBusy else root;
        const slot = &self.slots[bank];
        if (slot.ticket != 0) return error.WorkspaceBusy;
        if (slot.bytes != bytes) return error.InvalidExecutionPlan;
        if (group) |class| self.slots[class].first_idle = slot.next_idle;
        sequence.* +%= 1;
        if (sequence.* == 0) sequence.* = 1;
        slot.ticket = sequence.*;
        self.in_use += 1;
        return .{ .bank = bank, .ticket = slot.ticket, .offset = slot.offset };
    }

    pub fn release(self: *PhysicalLayout, span: Claim) bool {
        if (span.ticket == 0 or span.bank >= self.slots.len) return false;
        const slot = &self.slots[span.bank];
        if (slot.ticket != span.ticket or slot.offset != span.offset) return false;
        slot.ticket = 0;
        if (slot.size_class) |class| {
            slot.next_idle = self.slots[class].first_idle;
            self.slots[class].first_idle = span.bank;
        }
        self.in_use -= 1;
        return true;
    }

    pub fn matches(self: *const PhysicalLayout, lengths: []const usize, backing_bytes: usize) bool {
        const slots = self.slots;
        if (lengths.len == 0 or slots.len == 0) return false;
        if (self.compact) {
            if (lengths.len != self.interior_operations + self.boundary.count()) return false;
            for (lengths, 0..) |width, index| {
                const bank = self.boundary.get(index) orelse self.classes.get(width) orelse return false;
                if (bank >= slots.len or slots[bank].bytes != width) return false;
            }
        } else if (lengths.len != slots.len) return false;
        var end: usize = 0;
        for (slots, 0..) |slot, index| {
            if (slot.bytes == 0 or (!self.compact and slot.bytes != lengths[index])) return false;
            const offset = slotOffset(end) catch return false;
            if (slot.offset != offset or offset > backing_bytes or slot.bytes > backing_bytes - offset) return false;
            end = offset + slot.bytes;
        }
        return end == backing_bytes;
    }

    pub fn deinit(self: *PhysicalLayout, a: std.mem.Allocator) void {
        a.free(self.slots);
        self.classes.deinit(a);
        self.boundary.deinit(a);
        self.* = .{};
    }
};

test "periodic physical layout validates fixed compact and mixed-width boundary banks before storage publication" {
    const a = std.testing.allocator;
    const sizes = [_]usize{ 64, 128, 64, 64 };
    const recipe: Banks = .{ .first = &.{ 0, 1, 0, 3 }, .interior = &.{ true, true, true, false } };
    const bytes = tempArenaAdmission(&sizes, recipe, 4096).physical_high_water_bytes;
    const Check = struct {
        fn run(allocator: std.mem.Allocator, lengths: []const usize, banks: Banks, backing: usize) !void {
            var layout = try PhysicalLayout.init(allocator, lengths, banks, backing);
            defer layout.deinit(allocator);
            try std.testing.expect(layout.matches(lengths, backing));
            try std.testing.expect(!layout.matches(lengths, backing - 1));
            try std.testing.expectEqual(@as(usize, 3), layout.slots.len);
            const interior = layout.classes.get(64).?;
            try std.testing.expect(layout.slots[interior].has_boundary_width);
            try std.testing.expect(layout.boundary.get(3).? != interior);
            var tick: u32 = std.math.maxInt(u32);
            const held = try layout.claim(interior, 64, &tick);
            try std.testing.expectEqual(@as(u32, 1), held.ticket);
            try std.testing.expectError(error.WorkspaceBusy, layout.claim(interior, 64, &tick));
            const carried = try layout.claim(layout.boundary.get(3).?, 64, &tick);
            try std.testing.expect(!layout.release(.{ .bank = held.bank, .ticket = held.ticket, .offset = carried.offset }));
            try std.testing.expect(layout.release(held));
            const reused = try layout.claim(interior, 64, &tick);
            try std.testing.expect(!layout.release(held));
            try std.testing.expect(layout.release(carried));
            try std.testing.expect(layout.release(reused));
            try std.testing.expectEqual(@as(usize, 0), layout.in_use);
        }
    };
    try platform.allocator.checkAllAllocationFailures(a, Check.run, .{ &sizes, recipe, bytes });
    try std.testing.expectError(error.InvalidExecutionPlan, PhysicalLayout.init(a, &sizes, recipe, bytes - 1));
    try std.testing.expectError(error.InvalidExecutionPlan, PhysicalLayout.init(a, &sizes, .{ .first = &.{ 0, 0, 2, 3 }, .interior = recipe.interior }, bytes));
    try std.testing.expectError(error.InvalidExecutionPlan, PhysicalLayout.init(a, &sizes, .{ .first = &.{ 0, 1, 0, 0 }, .interior = recipe.interior }, bytes));
    var fixed = try PhysicalLayout.init(a, &sizes, .{}, tempArenaAdmission(&sizes, .{}, 4096).physical_high_water_bytes);
    defer fixed.deinit(a);
    try std.testing.expectEqual(sizes.len, fixed.slots.len);
    try std.testing.expect(!fixed.compact);
}

pub const TempArenaAdmission = struct {
    physical_high_water_bytes: usize,
    largest_slot_bytes: usize,
    budget_bytes: usize,
    overflowed: bool,
    admitted: bool,
};

/// Match the CUDA allocation alignment for every captured kernel operand.
pub fn slotOffset(previous_end: usize) !usize {
    const alignment = @import("stream_workspace.zig").alignment;
    const padding = (0 -% previous_end) & (alignment - 1);
    return std.math.add(usize, previous_end, padding);
}

pub fn tempArenaAdmission(lengths: []const usize, banks: Banks, budget_bytes: usize) TempArenaAdmission {
    var physical_high_water_bytes: usize = 0;
    var largest_slot_bytes: usize = 0;
    var overflowed = false;
    for (lengths, 0..) |byte_len, index| {
        if (banks.first.len != 0 and banks.first[index] != index) continue;
        largest_slot_bytes = @max(largest_slot_bytes, byte_len);
        const offset = slotOffset(physical_high_water_bytes) catch {
            overflowed = true;
            physical_high_water_bytes = std.math.maxInt(usize);
            break;
        };
        physical_high_water_bytes = std.math.add(usize, offset, byte_len) catch blk: {
            overflowed = true;
            break :blk std.math.maxInt(usize);
        };
    }
    return .{
        .physical_high_water_bytes = physical_high_water_bytes,
        .largest_slot_bytes = largest_slot_bytes,
        .budget_bytes = budget_bytes,
        .overflowed = overflowed,
        .admitted = !overflowed and lengths.len != 0 and physical_high_water_bytes <= budget_bytes,
    };
}

/// A host-side description of the temporary-buffer ABI for one decode
/// iteration. CUDA graphs retain device addresses, so capture is only safe
/// after both the allocation count and every requested byte length have been
/// observed to repeat.
///
/// The planner deliberately learns at decode-iteration boundaries rather than
/// relying on a model-specific allocation-count constant. It is therefore
/// valid across model geometries, CUDA architectures, kernel schedules, and
/// optional fusions. Any topology change invalidates readiness and requires a
/// fresh matching observation before capture can resume.
pub const TempArenaPlanner = struct {
    const required_matching_iterations: u8 = 2;

    /// Capture-warmup budget for graph-replay-required callers, measured in
    /// decode-iteration boundaries. A cold trace reaches `ready_for_capture`
    /// in four boundaries (two matching observations, activation, one pinned
    /// validation iteration) and each topology drift costs one invalidation
    /// boundary plus a three-boundary relearn. 64 boundaries therefore covers
    /// more than a dozen legitimate drift cycles (distinct decode phases,
    /// schedule-threshold crossings) while still guaranteeing that a trace
    /// which never stabilizes fails closed instead of running eager forever.
    pub const max_capture_warmup_boundaries: usize = 64;

    candidate_lengths: std.ArrayListUnmanaged(usize) = .empty,
    current_lengths: std.ArrayListUnmanaged(usize) = .empty,
    // Matching eager and replayed events advance this cursor. Only a
    // divergence needs mutable event storage.
    matched_prefix: usize = 0,
    observing: bool = false,
    active: bool = false,
    installation_pending: bool = false,
    ready_for_capture: bool = false,
    matching_iterations: u8 = 0,
    allocation_seq_base: usize = 0,
    capture_warmup_boundaries: usize = 0,
    observations: usize = 0,
    activations: usize = 0,
    invalidations: usize = 0,
    planned_physical_high_water_bytes: usize = 0,
    peak_planned_physical_high_water_bytes: usize = 0,
    admission_budget_bytes: usize = 0,
    admission_denials: usize = 0,
    capture_binding_denials: usize = 0,
    disabled: bool = false,
    pinned_validation_failed: bool = false,
    replay_validation_failed: bool = false,

    pub const BoundaryResult = enum {
        observing,
        unchanged,
        activated,
        invalidated,
    };

    pub fn deinit(self: *TempArenaPlanner, allocator: std.mem.Allocator) void {
        self.candidate_lengths.deinit(allocator);
        self.current_lengths.deinit(allocator);
        self.* = .{};
    }

    pub fn period(self: *const TempArenaPlanner) usize {
        return if (self.active and !self.disabled and !self.installation_pending) self.candidate_lengths.items.len else 0;
    }

    /// Account and admit the learned physical layout before any pinned slot is
    /// installed. A denial permanently disables this planner instance: simply
    /// observing the same oversized trace again cannot make it safe, and CUDA
    /// graph-required callers must continue through their existing fail-closed
    /// path instead of capturing unbudgeted addresses.
    pub fn admitCandidate(self: *TempArenaPlanner, banks: Banks, budget_bytes: usize) TempArenaAdmission {
        const admission = tempArenaAdmission(self.candidate_lengths.items, banks, budget_bytes);
        self.planned_physical_high_water_bytes = admission.physical_high_water_bytes;
        self.peak_planned_physical_high_water_bytes = @max(
            self.peak_planned_physical_high_water_bytes,
            admission.physical_high_water_bytes,
        );
        self.admission_budget_bytes = budget_bytes;
        if (!admission.admitted) {
            self.admission_denials += 1;
            self.disabled = true;
            self.active = false;
            self.installation_pending = false;
            self.ready_for_capture = false;
        }
        return admission;
    }

    pub fn noteAllocation(
        self: *TempArenaPlanner,
        allocator: std.mem.Allocator,
        byte_len: usize,
        max_slots: usize,
    ) !void {
        if (self.disabled or !self.observing) return;
        if (self.installation_pending) self.markPinnedValidationFailure();
        const candidate = self.candidate_lengths.items;
        if (byte_len == 0 or self.matched_prefix + self.current_lengths.items.len >= max_slots) {
            self.disableObservation();
            return;
        }
        if (self.current_lengths.items.len == 0 and self.matched_prefix < candidate.len and
            candidate[self.matched_prefix] == byte_len)
        {
            self.matched_prefix += 1;
            return;
        }
        self.current_lengths.ensureUnusedCapacity(allocator, self.matched_prefix + 1) catch |err| {
            self.disableObservation();
            return err;
        };
        self.current_lengths.appendSliceAssumeCapacity(candidate[0..self.matched_prefix]);
        self.matched_prefix = 0;
        self.current_lengths.appendAssumeCapacity(byte_len);
    }

    fn disableObservation(self: *TempArenaPlanner) void {
        // Keep the active flag until the boundary can retire graph addresses.
        self.disabled = true;
        self.ready_for_capture = false;
    }

    pub fn markPinnedValidationFailure(self: *TempArenaPlanner) void {
        if (self.active) self.pinned_validation_failed = true;
    }

    /// Whether graph-replay-required callers must stop treating the missing
    /// capture readiness as warmup. A disabled planner is excluded: that state
    /// already fails closed through the required-mode capture path.
    pub fn captureWarmupExhausted(self: *const TempArenaPlanner) bool {
        return !self.disabled and !self.ready_for_capture and !self.hasEmptyWorkspace() and
            self.capture_warmup_boundaries >= max_capture_warmup_boundaries;
    }

    /// Two complete iterations can establish that there are no legacy
    /// addresses to pin. An allocation in the current iteration revokes
    /// that evidence before capture begins.
    pub fn hasEmptyWorkspace(self: *const TempArenaPlanner) bool {
        return self.observing and !self.disabled and !self.active and
            self.candidate_lengths.items.len == 0 and self.current_lengths.items.len == 0 and
            self.matching_iterations >= required_matching_iterations;
    }

    /// Return whether a graph that skips `allocation_count` host allocations
    /// starts at the expected point in the learned per-iteration ABI.
    pub fn canGraphReplay(
        self: *const TempArenaPlanner,
        allocation_seq: usize,
        allocation_count: usize,
    ) bool {
        if (!self.active or self.installation_pending or !self.ready_for_capture or self.pinned_validation_failed or
            self.replay_validation_failed)
        {
            return false;
        }
        const candidate = self.candidate_lengths.items;
        if (candidate.len == 0 or allocation_seq < self.allocation_seq_base) return false;
        const phase = (allocation_seq - self.allocation_seq_base) % candidate.len;
        return self.current_lengths.items.len == 0 and phase == self.matched_prefix and
            allocation_count <= candidate.len - phase;
    }

    /// Replay extends an exact prefix without copying the candidate.
    /// The iteration boundary still checks that every event was observed.
    pub fn markGraphReplay(
        self: *TempArenaPlanner,
        allocation_seq: usize,
        allocation_count: usize,
    ) bool {
        if (!self.canGraphReplay(allocation_seq, allocation_count)) {
            if (self.active) self.replay_validation_failed = true;
            return false;
        }
        self.matched_prefix += allocation_count;
        return true;
    }

    /// Mark the beginning of the next decode iteration. The lengths collected
    /// since the preceding boundary describe the just-finished iteration.
    pub fn beginDecodeIteration(self: *TempArenaPlanner, allocation_seq: usize) BoundaryResult {
        if (self.installation_pending) return .unchanged;
        if (self.disabled) {
            if (!self.active) return .unchanged;
            self.active = false;
            self.invalidations += 1;
            self.clearTrace();
            return .invalidated;
        }
        self.capture_warmup_boundaries +|= 1;
        if (!self.observing) {
            self.observing = true;
            self.clearTrace();
            return .observing;
        }

        self.observations += 1;

        // A replay-validation or pinned-slot failure means the reconstructed
        // host trace is not trustworthy. Retain the old candidate only as a
        // seed for the next complete eager observation.
        if (self.active and (self.replay_validation_failed or self.pinned_validation_failed)) {
            self.active = false;
            self.ready_for_capture = false;
            self.replay_validation_failed = false;
            self.pinned_validation_failed = false;
            self.invalidations += 1;
            self.matching_iterations = 1;
            self.clearTrace();
            return .invalidated;
        }

        const matches = self.current_lengths.items.len == 0 and self.matched_prefix == self.candidate_lengths.items.len;
        if (self.active and !matches) {
            self.replaceCandidate();
            self.active = false;
            self.ready_for_capture = false;
            self.replay_validation_failed = false;
            self.pinned_validation_failed = false;
            self.invalidations += 1;
            self.matching_iterations = if (self.candidate_lengths.items.len == 0) 0 else 1;
            self.clearTrace();
            return .invalidated;
        }

        if (matches) {
            if (self.matching_iterations < std.math.maxInt(u8)) self.matching_iterations += 1;
        } else {
            self.invalidations += @intFromBool(self.candidate_lengths.items.len != 0);
            self.replaceCandidate();
            self.matching_iterations = 1;
        }

        self.clearTrace();
        if (self.active) {
            // The first complete iteration using pinned slots matched the
            // learned ABI. Capture may begin at the next boundary, and any
            // subsequent invalidation starts a fresh bounded warmup.
            self.ready_for_capture = true;
            self.capture_warmup_boundaries = 0;
            return .unchanged;
        }
        if (self.matching_iterations >= required_matching_iterations and self.candidate_lengths.items.len != 0) {
            self.active = true;
            self.installation_pending = true;
            self.ready_for_capture = false;
            self.allocation_seq_base = allocation_seq;
            self.activations += 1;
            return .activated;
        }
        if (self.hasEmptyWorkspace()) self.capture_warmup_boundaries = 0;
        return .observing;
    }

    /// Preserve the last validated shape as a seed across request boundaries,
    /// but require the new request to prove it once before pinning addresses.
    pub fn resetForRequest(self: *TempArenaPlanner) void {
        self.clearTrace();
        self.observing = false;
        self.active = false;
        self.installation_pending = false;
        self.ready_for_capture = false;
        self.replay_validation_failed = false;
        self.pinned_validation_failed = false;
        self.allocation_seq_base = 0;
        self.capture_warmup_boundaries = 0;
        self.matching_iterations = if (self.candidate_lengths.items.len == 0) 0 else 1;
    }

    /// A proposed layout never authorizes pinned addressing when installing
    /// its slot metadata failed. Keep the lengths only as an eager seed.
    pub fn publishInstallation(self: *TempArenaPlanner) void {
        std.debug.assert(self.active and self.installation_pending and !self.disabled and !self.pinned_validation_failed);
        self.installation_pending = false;
    }

    pub fn abandonInstallation(self: *TempArenaPlanner) void {
        self.active = false;
        self.installation_pending = false;
        self.ready_for_capture = false;
        self.pinned_validation_failed = false;
        self.allocation_seq_base = 0;
        self.matching_iterations = 1;
        self.invalidations += 1;
    }

    fn clearTrace(self: *TempArenaPlanner) void {
        self.matched_prefix = 0;
        self.current_lengths.clearRetainingCapacity();
    }

    fn replaceCandidate(self: *TempArenaPlanner) void {
        if (self.current_lengths.items.len == 0) {
            // A shortened trace already has its bytes in the candidate.
            self.candidate_lengths.items.len = self.matched_prefix;
        } else {
            std.mem.swap(std.ArrayListUnmanaged(usize), &self.candidate_lengths, &self.current_lengths);
        }
        self.clearTrace();
    }
};

test "CUDA temp arena admission budget is bounded without a run budget" {
    try std.testing.expectEqual(
        default_temp_arena_admission_budget_bytes,
        admissionBudget(null, null),
    );
    try std.testing.expectEqual(@as(usize, 0), admissionBudget(0, null));
    try std.testing.expectEqual(@as(usize, 1234), admissionBudget(1234, null));
}

test "CUDA temp arena admission budget cannot widen request memory policy" {
    var budget = run_memory.RunBudget.init(.{
        .host_limit_bytes = 1_000,
        .backend_limit_bytes = 300,
        .combined_limit_bytes = 250,
        .scratch_limit_bytes = 200,
    });
    budget.host_kv_bytes = 30;
    budget.backend_weight_bytes = 100;
    budget.backend_kv_bytes = 50;
    // Combined non-arena bytes are 30 + 100 + 50, leaving 70. The scratch,
    // backend, and explicit ceilings are all wider and therefore cannot win.
    try std.testing.expectEqual(@as(usize, 70), admissionBudget(null, &budget));
    try std.testing.expectEqual(@as(usize, 70), admissionBudget(500, &budget));
    try std.testing.expectEqual(@as(usize, 40), admissionBudget(40, &budget));

    budget.limits.combined_limit_bytes = 0;
    // Backend non-arena bytes leave 150, narrower than the 200 scratch cap.
    try std.testing.expectEqual(@as(usize, 150), admissionBudget(null, &budget));
}

test "CUDA temp arena planner requires repeatability and a pinned validation iteration" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);

    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.observing, planner.beginDecodeIteration(100));
    try planner.noteAllocation(std.testing.allocator, 64, 16);
    try planner.noteAllocation(std.testing.allocator, 128, 16);
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.observing, planner.beginDecodeIteration(102));
    try std.testing.expect(!planner.active);

    try planner.noteAllocation(std.testing.allocator, 64, 16);
    try planner.noteAllocation(std.testing.allocator, 128, 16);
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.activated, planner.beginDecodeIteration(104));
    try std.testing.expectEqual(@as(usize, 0), planner.period());
    planner.publishInstallation();
    try std.testing.expect(planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqual(@as(usize, 2), planner.period());
    try std.testing.expectEqual(@as(usize, 104), planner.allocation_seq_base);

    try planner.noteAllocation(std.testing.allocator, 64, 16);
    try planner.noteAllocation(std.testing.allocator, 128, 16);
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.unchanged, planner.beginDecodeIteration(106));
    try std.testing.expect(planner.ready_for_capture);

    // Replayed graphs do not execute host allocation calls.
    try std.testing.expect(planner.markGraphReplay(106, 2));
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.unchanged, planner.beginDecodeIteration(108));
    try std.testing.expect(planner.ready_for_capture);
}

test "CUDA temp arena proposal exposes no pinned slots and detects an intervening allocation" {
    const allocator = std.testing.allocator;
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(allocator);
    try std.testing.expectEqual(.observing, planner.beginDecodeIteration(0));
    try planner.noteAllocation(allocator, 64, 16);
    try std.testing.expectEqual(.observing, planner.beginDecodeIteration(1));
    try planner.noteAllocation(allocator, 64, 16);
    try std.testing.expectEqual(.activated, planner.beginDecodeIteration(2));
    try std.testing.expectEqual(@as(usize, 0), planner.period());
    try planner.noteAllocation(allocator, 64, 16);
    try std.testing.expect(planner.pinned_validation_failed);
    try std.testing.expect(!planner.canGraphReplay(2, 1));
    planner.abandonInstallation();
    try std.testing.expectEqual(@as(usize, 0), planner.period());
    try std.testing.expectEqual(.activated, planner.beginDecodeIteration(3));
    planner.publishInstallation();
    try std.testing.expectEqual(@as(usize, 1), planner.period());
    try std.testing.expect(!planner.canGraphReplay(3, 1));
}

test "CUDA temp arena planner invalidates on shape drift and relearns" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);

    _ = planner.beginDecodeIteration(0);
    inline for (0..2) |_| {
        try planner.noteAllocation(std.testing.allocator, 64, 8);
        try planner.noteAllocation(std.testing.allocator, 128, 8);
        if (planner.beginDecodeIteration(2) == .activated) planner.publishInstallation();
    }
    try planner.noteAllocation(std.testing.allocator, 64, 8);
    try planner.noteAllocation(std.testing.allocator, 128, 8);
    _ = planner.beginDecodeIteration(4);
    try std.testing.expect(planner.ready_for_capture);

    try planner.noteAllocation(std.testing.allocator, 64, 8);
    try planner.noteAllocation(std.testing.allocator, 256, 8);
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.invalidated, planner.beginDecodeIteration(6));
    try std.testing.expect(!planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqualSlices(usize, &.{ 64, 256 }, planner.candidate_lengths.items);
    try std.testing.expectEqual(@as(usize, 1), planner.invalidations);
}

test "CUDA temp arena planner keeps a validated request seed but requires reproving it" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 32, 96 });
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;

    planner.resetForRequest();
    try std.testing.expect(!planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqual(@as(u8, 1), planner.matching_iterations);
    _ = planner.beginDecodeIteration(200);
    try planner.noteAllocation(std.testing.allocator, 32, 8);
    try planner.noteAllocation(std.testing.allocator, 96, 8);
    try std.testing.expectEqual(TempArenaPlanner.BoundaryResult.activated, planner.beginDecodeIteration(202));
    try std.testing.expectEqual(@as(usize, 0), planner.period());
    planner.publishInstallation();
}

test "CUDA temp arena planner rejects a repeated shape when a pinned slot misses" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 128 });
    planner.observing = true;
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;

    try planner.noteAllocation(std.testing.allocator, 64, 8);
    planner.markPinnedValidationFailure();
    try planner.noteAllocation(std.testing.allocator, 128, 8);
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.invalidated,
        planner.beginDecodeIteration(2),
    );
    try std.testing.expect(!planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqualSlices(usize, &.{ 64, 128 }, planner.candidate_lengths.items);
}

test "CUDA temp arena planner accepts a marked graph replay with uncaptured tail allocations" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 128, 256 });
    try planner.current_lengths.ensureTotalCapacity(std.testing.allocator, 3);
    planner.observing = true;
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;

    // Only the uncaptured tail allocation is visible to the host on replay.
    try std.testing.expect(planner.markGraphReplay(0, 2));
    try planner.noteAllocation(std.testing.allocator, 256, 8);
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.unchanged,
        planner.beginDecodeIteration(3),
    );
    try std.testing.expect(planner.active);
    try std.testing.expect(planner.ready_for_capture);
    try std.testing.expectEqual(@as(usize, 0), planner.current_lengths.items.len);
}

test "CUDA temp arena planner avoids rebuilding the trace for a whole iteration replay" {
    const allocator = std.testing.allocator;
    var planner: TempArenaPlanner = .{
        .observing = true,
        .active = true,
        .ready_for_capture = true,
        .allocation_seq_base = 100,
    };
    defer planner.deinit(allocator);
    try planner.candidate_lengths.appendSlice(allocator, &.{ 64, 128 });
    try planner.current_lengths.ensureTotalCapacity(allocator, 3);

    try std.testing.expect(planner.markGraphReplay(100, 2));
    try std.testing.expectEqual(@as(usize, 0), planner.current_lengths.items.len);
    try std.testing.expect(!planner.canGraphReplay(102, 2));
    try std.testing.expectEqual(.unchanged, planner.beginDecodeIteration(102));

    try std.testing.expect(planner.markGraphReplay(102, 2));
    try planner.noteAllocation(allocator, 256, 8);
    try std.testing.expectEqual(.invalidated, planner.beginDecodeIteration(105));
    try std.testing.expectEqualSlices(usize, &.{ 64, 128, 256 }, planner.candidate_lengths.items);
}

test "CUDA temp arena planner invalidates a replay interval after pinned drift" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 128 });
    try planner.current_lengths.ensureTotalCapacity(std.testing.allocator, 2);
    planner.observing = true;
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;

    try std.testing.expect(planner.markGraphReplay(0, 2));
    planner.markPinnedValidationFailure();
    try planner.noteAllocation(std.testing.allocator, 256, 8);
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.invalidated,
        planner.beginDecodeIteration(2),
    );
    try std.testing.expect(!planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqualSlices(usize, &.{ 64, 128 }, planner.candidate_lengths.items);
}

test "CUDA temp arena planner rejects a replay count that crosses the iteration boundary" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 64, 64 });
    try planner.current_lengths.ensureTotalCapacity(std.testing.allocator, 3);
    planner.observing = true;
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;
    planner.allocation_seq_base = 100;

    try planner.noteAllocation(std.testing.allocator, 64, 8);
    try std.testing.expect(!planner.markGraphReplay(101, 3));
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.invalidated,
        planner.beginDecodeIteration(104),
    );
    try std.testing.expect(!planner.active);
}

test "CUDA temp arena planner reconstructs replay and detects a missing tail" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 64, 64 });
    try planner.current_lengths.ensureTotalCapacity(std.testing.allocator, 3);
    planner.observing = true;
    planner.active = true;
    planner.ready_for_capture = true;
    planner.matching_iterations = 3;
    planner.allocation_seq_base = 100;

    try std.testing.expect(planner.markGraphReplay(100, 2));
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.invalidated,
        planner.beginDecodeIteration(102),
    );
    try std.testing.expect(!planner.active);
}

test "CUDA temp arena reuses disjoint equal-size lifetimes and charges only distinct aligned regions" {
    const lengths = [_]usize{ 12, 516, 12, 4, 12 };
    const banks = try Banks.fromLifetimes(std.testing.allocator, &lengths, &.{ 2, 3, 4, 5, Banks.live });
    defer banks.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 0, 3, 4 }, banks.first);
    const shared = tempArenaAdmission(&lengths, banks, 1292);
    try std.testing.expect(shared.admitted);
    try std.testing.expectEqual(@as(usize, 1292), shared.physical_high_water_bytes);
    try std.testing.expect(!tempArenaAdmission(&lengths, banks, 1291).admitted);
    try std.testing.expect(!tempArenaAdmission(&lengths, .{}, 1292).admitted);
    try std.testing.expectEqual(@as(usize, 0), (try Banks.fromLifetimes(std.testing.allocator, &lengths, &.{1})).first.len);
}

test "CUDA temp arena keeps the previous iteration's surviving tail independent of its first slot" {
    const banks = try Banks.fromLifetimes(std.testing.allocator, &.{ 128, 64, 64, 128 }, &.{ 3, 2, 4, Banks.live });
    defer banks.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u16, &.{ 0, 1, 1, 3 }, banks.first);
}

test "CUDA temp arena admission accounts the simultaneous physical high water" {
    const admitted = tempArenaAdmission(&.{ 64, 128, 256 }, .{}, 768);
    try std.testing.expectEqual(@as(usize, 768), admitted.physical_high_water_bytes);
    try std.testing.expectEqual(@as(usize, 256), admitted.largest_slot_bytes);
    try std.testing.expectEqual(@as(usize, 768), admitted.budget_bytes);
    try std.testing.expect(!admitted.overflowed);
    try std.testing.expect(admitted.admitted);

    const denied = tempArenaAdmission(&.{ 64, 128, 256 }, .{}, 767);
    try std.testing.expectEqual(@as(usize, 768), denied.physical_high_water_bytes);
    try std.testing.expect(!denied.admitted);
}

test "CUDA temp arena admission fails closed on overflow and empty plans" {
    const overflowed = tempArenaAdmission(&.{ std.math.maxInt(usize), 1 }, .{}, std.math.maxInt(usize));
    try std.testing.expectEqual(std.math.maxInt(usize), overflowed.physical_high_water_bytes);
    try std.testing.expect(overflowed.overflowed);
    try std.testing.expect(!overflowed.admitted);

    const empty = tempArenaAdmission(&.{}, .{}, std.math.maxInt(usize));
    try std.testing.expectEqual(@as(usize, 0), empty.physical_high_water_bytes);
    try std.testing.expect(!empty.overflowed);
    try std.testing.expect(!empty.admitted);
}

test "CUDA temp arena planner admission denial disables unsafe relearning" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 128, 256 });
    planner.active = true;
    planner.ready_for_capture = true;

    const denied = planner.admitCandidate(.{}, 767);
    try std.testing.expect(!denied.admitted);
    try std.testing.expect(planner.disabled);
    try std.testing.expect(!planner.active);
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expectEqual(@as(usize, 768), planner.planned_physical_high_water_bytes);
    try std.testing.expectEqual(@as(usize, 768), planner.peak_planned_physical_high_water_bytes);
    try std.testing.expectEqual(@as(usize, 767), planner.admission_budget_bytes);
    try std.testing.expectEqual(@as(usize, 1), planner.admission_denials);

    planner.resetForRequest();
    try std.testing.expect(planner.disabled);
    try std.testing.expectEqual(
        TempArenaPlanner.BoundaryResult.unchanged,
        planner.beginDecodeIteration(0),
    );
}

test "CUDA temp arena planner records admitted footprint and lifetime peak" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 64, 128 });
    planner.active = true;

    const first = planner.admitCandidate(.{}, 1024);
    try std.testing.expect(first.admitted);
    try std.testing.expect(!planner.disabled);
    try std.testing.expectEqual(@as(usize, 384), planner.planned_physical_high_water_bytes);
    try std.testing.expectEqual(@as(usize, 384), planner.peak_planned_physical_high_water_bytes);

    planner.candidate_lengths.clearRetainingCapacity();
    try planner.candidate_lengths.appendSlice(std.testing.allocator, &.{ 32, 64 });
    planner.active = true;
    const second = planner.admitCandidate(.{}, 1024);
    try std.testing.expect(second.admitted);
    try std.testing.expectEqual(@as(usize, 320), planner.planned_physical_high_water_bytes);
    try std.testing.expectEqual(@as(usize, 384), planner.peak_planned_physical_high_water_bytes);
}

test "CUDA temp arena planner exhausts the capture warmup budget on an unstable trace" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);

    // A trace whose byte lengths never repeat keeps the planner learning at
    // every boundary. Required-mode callers must observe budget exhaustion
    // rather than warming up forever.
    var seq: usize = 0;
    var byte_len: usize = 64;
    for (0..TempArenaPlanner.max_capture_warmup_boundaries) |_| {
        try std.testing.expect(!planner.captureWarmupExhausted());
        _ = planner.beginDecodeIteration(seq);
        try planner.noteAllocation(std.testing.allocator, byte_len, 16);
        byte_len += 64;
        seq += 1;
    }
    try std.testing.expect(planner.captureWarmupExhausted());
    try std.testing.expect(!planner.ready_for_capture);
    try std.testing.expect(!planner.disabled);

    // A fresh request restarts the bounded warmup from a full budget.
    planner.resetForRequest();
    try std.testing.expect(!planner.captureWarmupExhausted());
    try std.testing.expectEqual(@as(usize, 0), planner.capture_warmup_boundaries);
}

test "CUDA temp arena planner verifies an empty workspace and revokes it on drift" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);

    _ = planner.beginDecodeIteration(0);
    _ = planner.beginDecodeIteration(0);
    try std.testing.expect(!planner.hasEmptyWorkspace());
    _ = planner.beginDecodeIteration(0);
    try std.testing.expect(planner.hasEmptyWorkspace());
    try std.testing.expectEqual(@as(usize, 0), planner.period());

    try planner.noteAllocation(std.testing.allocator, 64, 16);
    try std.testing.expect(!planner.hasEmptyWorkspace());
    _ = planner.beginDecodeIteration(1);
    try std.testing.expect(!planner.hasEmptyWorkspace());
    _ = planner.beginDecodeIteration(1);
    try std.testing.expect(!planner.hasEmptyWorkspace());
    _ = planner.beginDecodeIteration(1);
    try std.testing.expect(planner.hasEmptyWorkspace());
    planner.resetForRequest();
    try std.testing.expect(!planner.hasEmptyWorkspace());
}

test "CUDA temp arena planner keeps capture reachable within the warmup budget" {
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(std.testing.allocator);

    // The clean flow (two matching observations, activation, one pinned
    // validation iteration) stabilizes in four boundaries: far inside the
    // budget, and readiness returns the budget to a fresh warmup episode.
    _ = planner.beginDecodeIteration(0);
    inline for (0..3) |iteration| {
        try planner.noteAllocation(std.testing.allocator, 64, 16);
        try planner.noteAllocation(std.testing.allocator, 128, 16);
        if (planner.beginDecodeIteration((iteration + 1) * 2) == .activated) planner.publishInstallation();
        try std.testing.expect(!planner.captureWarmupExhausted());
    }
    try std.testing.expect(planner.ready_for_capture);
    try std.testing.expectEqual(@as(usize, 0), planner.capture_warmup_boundaries);
    try std.testing.expect(!planner.captureWarmupExhausted());
}

test "CUDA temp arena retires active bindings when observation exceeds its limit" {
    const allocator = std.testing.allocator;
    var planner: TempArenaPlanner = .{};
    defer planner.deinit(allocator);

    _ = planner.beginDecodeIteration(0);
    for (1..4) |sequence| {
        try planner.noteAllocation(allocator, 64, 1);
        if (planner.beginDecodeIteration(sequence) == .activated) planner.publishInstallation();
    }
    try std.testing.expect(planner.ready_for_capture);

    try planner.noteAllocation(allocator, 64, 1);
    try planner.noteAllocation(allocator, 64, 1);
    try std.testing.expectEqual(@as(usize, 0), planner.period());
    try std.testing.expect(!planner.canGraphReplay(3, 1));
    try std.testing.expectEqual(.invalidated, planner.beginDecodeIteration(5));
    try std.testing.expectEqual(.unchanged, planner.beginDecodeIteration(5));
}
