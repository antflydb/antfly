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

//! Pull-based typed lake scans. Only one file's footer metadata, delete refs
//! and one decoded row group are retained. Opening never reads data pages.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const external = @import("../external_source/types.zig");
const parquet = @import("lake_parquet_rowgroup.zig");
const iceberg = @import("lake_iceberg_snapshot.zig");
const serving = @import("lake_serving.zig");
const types = @import("../../storage/rowsource/types.zig");
const identity = @import("../../storage/rowsource/identity.zig");
const source_binding = @import("../segment/source_binding.zig");
const Context = @import("lake_read_context.zig").Context;
const Allocator = std.mem.Allocator;

/// Conservative pruning contract. Unsupported physical comparisons remain
/// residuals; no approximate numeric conversion can exclude matching rows.
pub const FloatBound = struct { value: f64, domain: @import("../../common/float_domain.zig").Domain };
pub const Predicate = struct {
    pub const Op = enum { eq, neq, lt, lte, gt, gte };
    column: []const u8,
    op: Op,
    value: union(enum) { number: FloatBound, integer: i64, bytes: []const u8, boolean: bool, decimal: struct { coefficient: i128, scale: u16, max_physical_scale: ?u16 = null }, timestamp: i128 },
};
pub const Limits = struct {
    max_examined_rows: u64 = 100_000_000,
    max_decoded_bytes: usize = 32 * 1024 * 1024,
    max_input_bytes: usize = 32 * 1024 * 1024,
    max_row_group_rows: usize = 1_000_000,
};
/// Bounds a speculative range probe independently of ordinary scan limits.
pub const Speculation = struct {
    max_rows_after_first_group: u64,
    max_files: usize,
    max_group_probes: usize,
};

pub const Stats = struct {
    files_opened: usize = 0,
    files_pruned: usize = 0,
    groups_decoded: usize = 0,
    groups_pruned: usize = 0,
    bloom_blocks_read: usize = 0,
    bloom_groups_pruned: usize = 0,
    rows_examined: u64 = 0,
};
/// Coordinator-owned immutable work list; workers claim independent row
/// groups. Large compressed groups start first to reduce straggler latency.
pub const ScanWork = struct {
    pub const FilePlan = struct {
        discovered: parquet.DiscoveredObjectRangeRowGroupPlan,
        columns: []const []const u8,
        logical_names: []const []const u8,
        predicates: []const Predicate,
        position_starts: []const u64,
        fn deinit(self: *FilePlan, a: Allocator) void {
            a.free(self.position_starts);
            self.discovered.deinit(a);
            for (self.columns) |name| a.free(name);
            a.free(self.columns);
            a.free(self.logical_names);
            a.free(self.predicates);
        }
    };
    pub const Unit = struct { file: usize, ordinal: u32, group_index: usize, bytes: u64 };
    plans: []?FilePlan,
    units: []Unit,
    next: std.atomic.Value(usize) = .init(0),
    fn claim(self: *ScanWork) ?Unit {
        const index = self.next.fetchAdd(1, .monotonic);
        return if (index < self.units.len) self.units[index] else null;
    }
};
const RowRange = struct { file: usize, begin: u64, end: u64 };
pub const Stream = struct {
    alloc: Allocator,
    source: *serving.ServingSource,
    columns: []const []const u8,
    identity_only: bool = false,
    predicates: []const Predicate,
    context: Context,
    limits: Limits,
    speculation: ?Speculation = null,
    speculative_files: usize = 0,
    speculative_group_probes: usize = 0,
    speculative_first_group_rows: u64 = 0,
    stats: Stats = .{},
    /// Statement-owned admission survives worker ranges and rolling windows.
    examined: ?*std.atomic.Value(u64) = null,
    files: []usize,
    owns_files: bool = true,
    iterator: ?serving.ServingSource.FileIterator = null,
    iterator_parent: ?*serving.ServingSource = null,
    iterator_started: bool = false,
    enumerated_files: usize = 0,
    enumeration_lookahead: ?*EnumerationLookahead = null,
    enumeration_prefetch_tasks: usize = 0,
    enumeration_prefetch_files: usize = 0,
    selection: ?@import("lake_row_selection.zig").Selection = null,
    resume_at: ?struct { group: u32, row: u64 } = null,
    active_file: usize = 0,
    file_index: usize = 0,
    work: ?*ScanWork = null,
    owns_work: bool = false,
    work_ordinal: ?u32 = null,
    ordered_next: ?usize = null,
    ordered_end: usize = 0,
    borrowed_plan: bool = false,
    hydration_plan: ?@import("lake_decoded_cache.zig").Lease = null,
    planning_footer: ?@import("lake_decoded_cache.zig").Lease = null,
    bucket_group: ?BucketGroup = null,
    row_ranges: []const RowRange = &.{},
    partition_index: usize = 0,
    partition_count: usize = 1,
    discovered: ?parquet.DiscoveredObjectRangeRowGroupPlan = null,
    group_index: usize = 0,
    position_starts: []const u64 = &.{},
    current: ?parquet.OwnedBatch = null,
    page_cursor: ?@import("lake_parquet_cursor.zig").Cursor = null,
    deleted: []types.RowRef = &.{},
    schema_contract: []const @import("lake_schema.zig").Column = &.{},
    file_columns: []const []const u8 = &.{},
    file_logical_names: []const []const u8 = &.{},
    file_predicates: []const Predicate = &.{},
    filter: ?@import("lake_parquet_cursor.zig").Cursor.Filter = null,
    filter_columns: []const []const u8 = &.{},
    mapped_columns: std.ArrayList(types.ColumnVector) = .empty,
    lookahead: [4]?@import("../../sql/parallel_scheduler.zig").Task(anyerror!void) = @splat(null),
    lookahead_next_input: usize = 0,
    bloom_lookahead: [4]?@import("../../sql/parallel_scheduler.zig").Task(anyerror!void) = @splat(null),
    bloom_next_input: usize = 0,
    lookahead_cancelled: std.atomic.Value(bool) = .init(false),
    lookahead_started: usize = 0,
    lookahead_names: []const []const u8 = &.{},
    lookahead_required: []const bool = &.{},

    /// One independently owned navigation cursor warms the next bounded file
    /// window while current row groups execute. Required enumeration remains
    /// untouched: speculative metadata errors are observed only on demand.
    const EnumerationLookahead = struct {
        backing: Allocator,
        budget: @import("../../sql/memory_budget.zig"),
        stream: Stream = undefined,
        io: std.Io,
        task: ?@import("../../sql/parallel_scheduler.zig").Task(anyerror!void) = null,
        target: usize = 0,
        width: usize = 1,
        warmed: usize = 0,
        ended: bool = false,
        disabled: bool = false,
        fn run(self: *@This()) anyerror!void {
            // Catch up only descriptors when earlier speculative admission was
            // denied. A cursor advances monotonically, never rescans a prefix.
            const iterator = self.stream.iterator.?;
            while (self.stream.enumerated_files < self.target) {
                try self.stream.context.ensureActive();
                var file = (try iterator.next(iterator.ptr, self.stream.alloc, self.stream.context)) orelse {
                    self.ended = true;
                    return;
                };
                file.deinit(self.stream.alloc);
                self.stream.enumerated_files += 1;
            }
            if (!try self.stream.nextEnumerationWindow(self.width)) {
                self.ended = true;
                return;
            }
            for (self.stream.files) |index| {
                try self.stream.context.ensureActive();
                if (!self.stream.fileMatches(self.stream.source.inventory.files[index])) continue;
                try self.stream.pinFileVersion(index);
                const reader = self.stream.source.scanner.shared_reader.?;
                const footer = try reader.footer(self.stream.source.fileAt(index));
                footer.release();
                self.warmed += 1;
            }
        }
        fn deinit(self: *@This()) void {
            if (self.task) |*task| task.cancel(self.io) catch {};
            self.stream.deinit();
            std.debug.assert(self.budget.live == 0);
            self.backing.destroy(self);
        }
    };
    fn joinEnumerationLookahead(self: *Stream) void {
        const warm = self.enumeration_lookahead orelse return;
        if (warm.task) |*task| {
            // Speculation never gates required progress. Required readers
            // coalesce through the shared footer cache when they catch up.
            if (!task.isComplete()) return;
            task.await(warm.io) catch {
                warm.disabled = true;
            };
            warm.task = null;
            self.enumeration_prefetch_files = warm.warmed;
        }
    }
    pub fn prefetchEnumeration(self: *Stream, width: usize) void {
        if (self.iterator == null or self.iterator_parent == null) return;
        const reader = self.source.scanner.shared_reader orelse return;
        const io = reader.context.io orelse return;
        if (self.enumeration_lookahead == null) {
            const backing = @import("antfly_platform").allocator.processAllocator(std.heap.page_allocator);
            const warm = backing.create(EnumerationLookahead) catch return;
            warm.* = .{ .backing = backing, .budget = .{ .backing = backing, .limit = 16 * 1024 * 1024 }, .io = io };
            warm.stream = initEnumerated(warm.budget.allocator(), self.iterator_parent.?, self.columns, self.predicates, self.context, self.limits) catch {
                backing.destroy(warm);
                return;
            };
            warm.stream.schema_contract = self.schema_contract;
            self.enumeration_lookahead = warm;
        }
        const warm = self.enumeration_lookahead.?;
        // Worker-owned fields are read only after the task has joined. In
        // particular, EOF can race with another required window advancing.
        if (warm.task != null) return;
        if (warm.disabled or warm.ended) return;
        warm.target = self.enumerated_files;
        warm.width = @max(1, @min(4, width));
        warm.task = @import("../../sql/parallel_scheduler.zig").global().submitIoTransient(io, 16 * 1024 * 1024, EnumerationLookahead.run, .{warm});
        if (warm.task != null) self.enumeration_prefetch_tasks += 1;
    }
    fn lookaheadCanceled(raw: *const anyopaque) bool {
        const self: *const Stream = @ptrCast(@alignCast(raw));
        if (self.lookahead_cancelled.load(.acquire)) return true;
        self.context.ensureActive() catch return true;
        return false;
    }
    fn joinLookahead(self: *Stream, cancel: bool) void {
        if (cancel) self.lookahead_cancelled.store(true, .release);
        if (self.source.scanner.shared_reader) |reader| if (reader.context.io) |io| for (&self.lookahead) |*slot| if (slot.*) |*task| {
            if (cancel) task.cancel(io) catch {} else if (task.isComplete()) task.await(io) catch {} else continue;
            slot.* = null;
        };
        self.joinBloomLookahead(cancel);
    }
    fn joinBloomLookahead(self: *Stream, cancel: bool) void {
        if (self.source.scanner.shared_reader) |reader| if (reader.context.io) |io| for (&self.bloom_lookahead) |*task| {
            if (task.*) |*work| {
                if (cancel) work.cancel(io) catch {} else if (work.isComplete()) work.await(io) catch {} else continue;
                task.* = null;
            }
        };
    }
    fn startBloomLookahead(self: *Stream) void {
        if (self.speculation != null) return;
        if (self.partition_count != 1 or self.row_ranges.len != 0) return; // Partition workers already overlap required probes.
        const reader = self.source.scanner.shared_reader orelse return;
        const io = reader.context.io orelse return;
        const plan = self.discovered orelse return;
        self.joinBloomLookahead(false);
        self.lookahead_cancelled.store(false, .release);
        self.bloom_next_input = @max(self.bloom_next_input, self.group_index);
        var slot: usize = 0;
        while (self.bloom_next_input < plan.row_group_plan.row_groups.len) {
            while (slot < self.bloom_lookahead.len and self.bloom_lookahead[slot] != null) slot += 1;
            if (slot == self.bloom_lookahead.len) break;
            const input = plan.row_group_plan.row_groups[self.bloom_next_input];
            self.bloom_next_input += 1;
            const groups = plan.inventory.files[0].row_groups;
            if (input.row_group_ordinal >= groups.len or groups[input.row_group_ordinal].ordinal != input.row_group_ordinal) return;
            const group = groups[input.row_group_ordinal];
            if (!groupMayMatch(group, self.groupPredicates())) continue;
            const eligible = eligible: {
                for (self.groupPredicates()) |predicate| {
                    for (group.column_chunks) |chunk| if (bloomProbeUseful(chunk, predicate)) break :eligible true;
                }
                break :eligible false;
            };
            if (!eligible) continue;
            if (self.selection) |selection| if (!selection.rangeMayMatch(self.active_file, group.ordinal, 0, group.row_count)) continue;
            // Probe before the first matching group, including all-negative
            // cursor scans. A monotonic plan position avoids duplicate jobs.
            self.bloom_lookahead[slot] = reader.scheduler.submitIoTransient(io, 64 * 1024, warmBloom, .{ self, plan.inventory, input.row_group_ordinal });
            if (self.bloom_lookahead[slot] == null) return; // Required reads remain synchronous on pressure.
            slot += 1;
        }
    }
    fn warmBloom(self: *Stream, inventory: external.Inventory, ordinal: u32) anyerror!void {
        _ = try self.probeGroup(inventory, ordinal);
    }
    fn probeGroup(self: *Stream, inventory: external.Inventory, ordinal: u32) anyerror!bool {
        const reader = self.source.scanner.shared_reader.?;
        var worker: @import("lake_serving_cache.zig").Reader = .{ .cache = reader.cache, .base = reader.base, .scope = reader.scope, .context = reader.context };
        const token: @import("../../storage/object_storage.zig").CancellationToken = .{ .ptr = self, .is_cancelled_fn = lookaheadCanceled };
        worker.context.cancellation = token;
        worker.base.cancellation = token;
        var stats: Stats = .{};
        return try bloomGroupMayMatch(std.heap.page_allocator, worker.reader(), inventory.files[0], inventory.files[0].row_groups[ordinal], self.groupPredicates(), worker.context, &stats);
    }
    fn warmGroup(self: *Stream, inventory: external.Inventory, ordinal: u32, names: []const []const u8, required: []const bool) anyerror!void {
        const reader = self.source.scanner.shared_reader.?;
        var worker_reader: @import("lake_serving_cache.zig").Reader = .{ .cache = reader.cache, .base = reader.base, .scope = reader.scope, .context = reader.context, .scheduler = reader.scheduler };
        const token: @import("../../storage/object_storage.zig").CancellationToken = .{ .ptr = self, .is_cancelled_fn = lookaheadCanceled };
        worker_reader.context.cancellation = token;
        worker_reader.base.cancellation = token;
        // Worker allocations never mutate a statement arena. Decoded buffers
        // belong to the bounded shared cache, and temporary work is admitted
        // by the same scheduler used by kernels, spill writes and prefetch.
        const io = worker_reader.context.io orelse return;
        var bloom = reader.scheduler.submitIoTransient(io, 64 * 1024, probeGroup, .{ self, inventory, ordinal }) orelse return;
        if (!try bloom.await(io)) return;
        var budget: @import("../../sql/memory_budget.zig") = .{ .backing = std.heap.page_allocator, .limit = self.lookaheadWorkspace() };
        defer std.debug.assert(budget.live == 0);
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(budget.allocator(), worker_reader.reader(), inventory, inventory.files[0].file_id, ordinal, names, .{
            .max_rows = self.limits.max_row_group_rows,
            .max_input_bytes = @min(self.limits.max_input_bytes, 2 * 1024 * 1024),
            .max_decoded_bytes = @min(self.limits.max_decoded_bytes, 2 * 1024 * 1024),
            .max_struct_allocation_bytes = @min(self.limits.max_decoded_bytes, 2 * 1024 * 1024),
        });
        defer cursor.deinit();
        cursor.shared_reader = &worker_reader;
        cursor.scheduler = reader.scheduler;
        cursor.speculative = true;
        if (self.filter) |filter| {
            if (filter.encoded) cursor.filter = filter;
        }
        for (cursor.columns, required) |*column, needed| column.required = needed;
        try worker_reader.context.ensureActive();
        try cursor.prepareEvidence();
        try worker_reader.context.ensureActive();
    }
    fn lookaheadWorkspace(self: *const Stream) usize {
        return @min(self.limits.max_input_bytes, 2 * 1024 * 1024) +|
            @min(self.limits.max_decoded_bytes, 2 * 1024 * 1024) *| 2;
    }
    fn startLookahead(self: *Stream) void {
        if (self.speculation != null) return;
        if (self.identity_only or self.partition_count != 1 or self.row_ranges.len != 0) return;
        const reader = self.source.scanner.shared_reader orelse return;
        const io = reader.context.io orelse return;
        const plan = self.discovered orelse return;
        const current = self.page_cursor orelse return;
        self.joinLookahead(false);
        // Descriptor ownership spans the file, independently of page cursors.
        if (self.lookahead_names.len == 0) {
            const names = self.alloc.alloc([]const u8, current.columns.len) catch return;
            const required = self.alloc.alloc(bool, current.columns.len) catch {
                self.alloc.free(names);
                return;
            };
            for (current.columns, names, required) |column, *name, *needed| {
                name.* = column.chunk.column_id;
                needed.* = column.required;
            }
            self.lookahead_names = names;
            self.lookahead_required = required;
        }
        self.lookahead_cancelled.store(false, .release);
        self.lookahead_next_input = @max(self.lookahead_next_input, self.group_index);
        for (&self.lookahead) |*slot| {
            if (slot.* != null) continue;
            while (self.lookahead_next_input < plan.row_group_plan.row_groups.len) {
                const input = plan.row_group_plan.row_groups[self.lookahead_next_input];
                const group = plan.inventory.files[0].row_groups[input.row_group_ordinal];
                if (self.selection) |selection| if (!selection.rangeMayMatch(self.active_file, group.ordinal, 0, group.row_count)) {
                    self.lookahead_next_input += 1;
                    continue;
                };
                if (!groupMayMatch(group, self.groupPredicates())) {
                    self.lookahead_next_input += 1;
                    continue;
                }
                slot.* = reader.scheduler.submitPullTransient(io, self.lookaheadWorkspace(), warmGroup, .{ self, plan.inventory, input.row_group_ordinal, self.lookahead_names, self.lookahead_required });
                if (slot.* == null) return; // Retry on the next pull as pressure falls.
                self.lookahead_next_input += 1;
                self.lookahead_started += 1;
                break;
            }
        }
    }
    fn freeLookaheadDescriptors(self: *Stream) void {
        self.alloc.free(self.lookahead_names);
        self.alloc.free(self.lookahead_required);
        self.lookahead_names = &.{};
        self.lookahead_required = &.{};
    }
    fn anyMatch(raw: *anyopaque, batch: types.ColumnBatch) anyerror!bool {
        const self: *Stream = @ptrCast(@alignCast(raw));
        const filter = self.filter.?;
        return filter.any_match(filter.ptr, try self.logicalBatch(batch));
    }

    fn selectMask(raw: *anyopaque, batch: types.ColumnBatch) anyerror![]const bool {
        const self: *Stream = @ptrCast(@alignCast(raw));
        const filter = self.filter.?;
        return filter.select.?(filter.ptr, try self.logicalBatch(batch));
    }

    fn pageMayMatch(raw: *anyopaque, chunk: external.ColumnChunk, page: @import("lake_parquet_metadata.zig").IndexedPage) bool {
        const self: *Stream = @ptrCast(@alignCast(raw));
        if (self.rowRange(self.active_file)) |range| {
            const first = self.position_starts[self.page_cursor.?.group.ordinal] + page.first;
            if (page.rows != 0 and (first >= range.end or first + page.rows <= range.begin)) return false;
        }
        if (self.selection) |selection| {
            const group = self.page_cursor.?.group.ordinal;
            if (page.rows != 0 and !selection.rangeMayMatch(self.active_file, group, page.first, page.rows)) return false;
        }
        for (self.groupPredicates()) |predicate| {
            if (!std.mem.eql(u8, predicate.column, chunk.column_id)) continue;
            if (page.all_null) return false;
            if (predicate.value == .number) {
                if (!floatBytesMayMatch(chunk, page.min, page.max, predicate.value.number, predicate.op)) return false;
                continue;
            }
            if (predicate.value == .decimal or predicate.value == .timestamp) {
                if (!typedBoundsMayMatch(chunk, page.min, page.max, predicate)) return false;
                continue;
            }
            if (chunk.logical_type.len != 0 and !std.mem.eql(u8, chunk.logical_type, "string") and !std.mem.startsWith(u8, chunk.logical_type, "int")) continue;
            const min = page.min orelse continue;
            const max = page.max orelse continue;
            const matches = switch (predicate.value) {
                .integer => |value| blk: {
                    // Byte-array page bounds are byte strings, even when their
                    // length happens to be 4/8. Never reinterpret them as ints.
                    if (!std.mem.eql(u8, chunk.physical_type, "int32") and !std.mem.eql(u8, chunk.physical_type, "int64")) continue;
                    const low = metricInteger(min) orelse continue;
                    const high = metricInteger(max) orelse continue;
                    if (low > high) continue;
                    break :blk rangeMayMatch(i64, low, high, value, predicate.op);
                },
                .bytes => |value| blk: {
                    if (std.mem.order(u8, min, max) == .gt) continue;
                    break :blk rangeMayMatch([]const u8, min, max, value, predicate.op);
                },
                .number, .decimal, .timestamp => unreachable,
                .boolean => |value| blk: {
                    if (min.len != 1 or max.len != 1 or max[0] > 1 or min[0] > max[0]) continue;
                    break :blk rangeMayMatch(u8, min[0], max[0], @intFromBool(value), predicate.op);
                },
            };
            if (!matches) return false;
        }
        return true;
    }
    fn leafFor(expected: @import("lake_schema.zig").Column, leaves: []const @import("lake_parquet_metadata.zig").SchemaColumn) ?@import("lake_parquet_metadata.zig").SchemaColumn {
        for (leaves) |leaf| {
            if (if (expected.field_id) |id| leaf.field_id == id else std.mem.eql(u8, leaf.column_id, expected.name)) return leaf;
        }
        return null;
    }
    fn logicalBatch(self: *Stream, batch: types.ColumnBatch) !types.ColumnBatch {
        if (self.source.inventory.format != .iceberg or self.schema_contract.len == 0) return batch;
        self.mapped_columns.clearRetainingCapacity();
        for (batch.columns) |column| for (self.file_columns, self.file_logical_names) |physical, logical| {
            if (std.mem.eql(u8, column.name, physical)) {
                if (logical.len != 0) {
                    var mapped = column;
                    mapped.name = logical;
                    try self.mapped_columns.append(self.alloc, mapped);
                }
                break;
            }
        };
        var mapped = batch;
        mapped.columns = self.mapped_columns.items;
        return mapped;
    }
    /// Probe standard split-block Bloom filters before opening data pages.
    /// Unknown physical/logical interpretations cannot supply negative evidence.
    fn bloomMayMatch(self: *Stream, file: external.FileEntry, group: external.RowGroup) !bool {
        return bloomGroupMayMatch(self.alloc, self.source.scanner.reader(), file, group, self.groupPredicates(), self.context, &self.stats);
    }

    fn groupPredicates(self: Stream) []const Predicate {
        return if (self.source.inventory.format == .iceberg) self.file_predicates else self.predicates;
    }
    pub const BucketGroup = struct { source: []const u8, count: u32, index: u16, groups: u16 };
    fn bucketMatches(self: Stream, file: external.FileEntry) bool {
        const group = self.bucket_group orelse return true;
        const rules = self.source.partition_rules orelse return true;
        const spec = file.partition_spec_id orelse return true;
        for (rules.items) |rule| {
            if (rule.spec != spec or !std.mem.eql(u8, rule.source, group.source)) continue;
            // The SQL source already authenticated the complete bucket proof.
            for (file.partition_values) |value| if (std.mem.eql(u8, value.column_id, rule.partition)) {
                const bucket = std.fmt.parseInt(u32, value.string_value, 10) catch return true;
                return bucket % group.groups == group.index;
            };
            if (file.partition_field_count == 1 and file.partition_values.len == 0) return group.index == 0;
        }
        return true;
    }
    fn fileMatches(self: Stream, file: external.FileEntry) bool {
        return self.bucketMatches(file) and (if (self.source.inventory.format == .iceberg) icebergFileMayMatch(file, self.schema_contract, self.predicates) else fileMayMatch(file, self.predicates)) and
            (if (self.source.partition_rules) |rules| @import("lake_partition_pruning.zig").mayMatch(rules.items, file, self.predicates) else true);
    }

    pub fn init(alloc: Allocator, source: *serving.ServingSource, columns: []const []const u8, predicates: []const Predicate, parent: Context, limits: Limits) !Stream {
        const context = source.protectContext(parent);
        try context.ensureActive();
        if (source.canEnumerate()) return initEnumerated(alloc, source, columns, predicates, context, limits);
        return initMaterialized(alloc, source, columns, predicates, context, limits);
    }
    pub fn initMaterialized(alloc: Allocator, source: *serving.ServingSource, columns: []const []const u8, predicates: []const Predicate, context: Context, limits: Limits) !Stream {
        try source.ensureInventory(context);
        try source.ensureCanonicalPlan(context);
        const cached_order = source.canonicalOrder();
        if (cached_order == null) try source.inventory.validate();
        const files = cached_order orelse try serving.ServingSource.canonicalFileOrder(alloc, source.inventory);
        return .{ .alloc = alloc, .source = source, .columns = columns, .predicates = predicates, .context = context, .limits = limits, .files = files, .owns_files = cached_order == null, .schema_contract = if (source.iceberg_schema) |schema| schema.columns else &.{} };
    }
    pub fn partitionRows(self: *Stream, index: usize, count: usize) !void {
        if (count == 0 or index >= count or self.iterator != null or self.file_index != 0) return error.InvalidLakeCandidateReference;
        var total: u64 = 0;
        for (self.files) |file| total = try std.math.add(u64, total, self.source.inventory.files[file].row_count);
        const begin: u64 = @intCast(@as(u128, total) * index / count);
        const end: u64 = @intCast(@as(u128, total) * (index + 1) / count);
        var ranges: std.ArrayList(RowRange) = .empty;
        errdefer ranges.deinit(self.alloc);
        var files: std.ArrayList(usize) = .empty;
        errdefer files.deinit(self.alloc);
        var at: u64 = 0;
        for (self.files) |file| {
            const file_end = at + self.source.inventory.files[file].row_count;
            if (begin < file_end and end > at and begin < end) {
                try files.append(self.alloc, file);
                try ranges.append(self.alloc, .{ .file = file, .begin = begin -| at, .end = @min(end, file_end) - at });
            }
            at = file_end;
        }
        const retained = try files.toOwnedSlice(self.alloc);
        errdefer self.alloc.free(retained);
        self.row_ranges = try ranges.toOwnedSlice(self.alloc);
        if (self.owns_files) self.alloc.free(self.files);
        self.files = retained;
        self.owns_files = true;
    }
    fn rowRange(self: Stream, file: usize) ?RowRange {
        if (self.file_index > 0 and self.file_index <= self.row_ranges.len) {
            const range = self.row_ranges[self.file_index - 1];
            if (range.file == file) return range;
        }
        // File IDs index the pinned inventory; ranges follow canonical order.
        for (self.row_ranges) |range| if (range.file == file) return range;
        return null;
    }
    fn initEnumerated(a: Allocator, parent: *serving.ServingSource, columns: []const []const u8, predicates: []const Predicate, context: Context, limits: Limits) !Stream {
        const navigation = parent.file_navigation.?;
        const iterator = try navigation.enumerate.?(navigation.ptr, a, context);
        errdefer iterator.close(iterator.ptr);
        const view = try a.create(serving.ServingSource);
        errdefer a.destroy(view);
        view.* = try parent.parallelView(a);
        errdefer view.closeParallelView(parent);
        if (view.delete_lease) |lease| lease.release();
        view.delete_lease = null;
        view.prepared_deletes = null;
        view.inventory.files = &.{};
        view.scanner.inventory = view.inventory;
        view.selected_catalog_view = true;
        view.plan_identity = null;
        view.version_parent = null;
        view.pinned_files = &.{};
        view.pinned_files_owned = false;
        const files = try a.dupe(usize, &.{0});
        return .{ .alloc = a, .source = view, .columns = columns, .predicates = predicates, .context = context, .limits = limits, .files = files, .file_index = 1, .iterator = iterator, .iterator_parent = parent, .schema_contract = if (parent.iceberg_schema) |schema| schema.columns else &.{} };
    }
    /// A tiny authenticated inventory can reuse native row-group scheduling.
    /// Construction uses an independent iterator, so failure leaves this cursor
    /// untouched for serial fallback. Large inventories remain streamed.
    pub fn freezeSmallEnumeration(self: *Stream, maximum_files: usize) !bool {
        const iterator = self.iterator orelse return false;
        if (self.iterator_started) return false;
        const parent = self.iterator_parent.?;
        const count = parent.fileCount();
        if (count == 0 or count > @min(maximum_files, 8)) return false;
        const split = iterator.split orelse return false;
        const copy = try split(iterator.ptr, self.alloc, 0, 1, self.context);
        defer copy.close(copy.ptr);
        const entries = try self.alloc.alloc(external.FileEntry, count);
        var owned: usize = 0;
        errdefer {
            for (entries[0..owned]) |*file| file.deinit(self.alloc);
            self.alloc.free(entries);
        }
        const pinned = try self.alloc.alloc(bool, count);
        errdefer self.alloc.free(pinned);
        const order = try self.alloc.alloc(usize, count);
        errdefer self.alloc.free(order);
        var view = try parent.parallelView(self.alloc);
        errdefer view.closeParallelView(parent);
        for (entries, pinned, order, 0..) |*file, *pin, *index, i| {
            file.* = (try copy.next(copy.ptr, self.alloc, self.context)) orelse return error.InvalidExternalSourceInventory;
            owned += 1;
            pin.* = view.immutable_objects and (file.etag.len != 0 or (file.version_id.len != 0 and !std.mem.startsWith(u8, file.version_id, "iceberg:") and !std.mem.startsWith(u8, file.version_id, "object-stat:")));
            index.* = i;
        }
        if (try copy.next(copy.ptr, self.alloc, self.context)) |extra_| {
            var extra = extra_;
            extra.deinit(self.alloc);
            return error.InvalidExternalSourceInventory;
        }
        if (view.delete_lease) |lease| lease.release();
        view.delete_lease = null;
        view.prepared_deletes = null;
        view.inventory.files = entries;
        view.scanner.inventory = view.inventory;
        view.catalog_files = true;
        view.catalog_files_owned = true;
        view.selected_catalog_view = true;
        view.plan_identity = null;
        view.version_parent = null;
        view.pinned_files = pinned;
        view.pinned_files_owned = true;
        self.source.closeParallelView(parent);
        self.source.* = view;
        if (self.owns_files) self.alloc.free(self.files);
        self.files = order;
        self.owns_files = true;
        self.file_index = 0;
        iterator.close(iterator.ptr);
        self.iterator = null;
        return true;
    }
    fn nextEnumeratedFile(self: *Stream) !bool {
        const iterator = self.iterator.?;
        self.iterator_started = true;
        var file = (try iterator.next(iterator.ptr, self.alloc, self.context)) orelse return false;
        self.enumerated_files += 1;
        errdefer file.deinit(self.alloc);
        const files = try self.alloc.alloc(external.FileEntry, 1);
        errdefer self.alloc.free(files);
        const pinned = try self.alloc.alloc(bool, 1);
        errdefer self.alloc.free(pinned);
        const parent = self.iterator_parent.?;
        var view = try parent.parallelView(self.alloc);
        if (view.delete_lease) |lease| lease.release();
        view.delete_lease = null;
        view.prepared_deletes = null;
        files[0] = file;
        view.inventory.files = files;
        view.scanner.inventory = view.inventory;
        view.catalog_files = true;
        view.catalog_files_owned = true;
        view.selected_catalog_view = true;
        view.plan_identity = null;
        view.version_parent = null;
        pinned[0] = view.immutable_objects and (file.etag.len != 0 or (file.version_id.len != 0 and !std.mem.startsWith(u8, file.version_id, "iceberg:") and !std.mem.startsWith(u8, file.version_id, "object-stat:")));
        view.pinned_files = pinned;
        view.pinned_files_owned = true;
        self.source.closeParallelView(parent);
        self.source.* = view;
        self.file_index = 0;
        return true;
    }
    /// A contribution scan keeps the parent snapshot and delete applicability,
    /// but schedules only one pinned object. All footer offsets remain file-local.
    pub fn restrictFile(self: *Stream, index: usize) !void {
        if (index >= self.source.inventory.files.len or self.file_index != 0 or self.discovered != null) return error.InvalidExternalLakeIndexCoverage;
        const files = try self.alloc.dupe(usize, &.{index});
        if (self.owns_files) self.alloc.free(self.files);
        self.files = files;
        self.owns_files = true;
    }
    /// Durable maintenance resumes at a physical coordinate in its pinned
    /// input file. Older groups are skipped before payload decoding; the page
    /// cursor uses offset indexes when the file provides them.
    pub fn resumeFile(self: *Stream, index: usize, group: u32, row: u64) !void {
        try self.restrictFile(index);
        self.resume_at = .{ .group = group, .row = row };
    }
    pub fn selectRows(self: *Stream, selection: @import("lake_row_selection.zig").Selection) !void {
        if (self.file_index != 0 or self.discovered != null or self.work != null) return error.InvalidLakeCandidateReference;
        var files: std.ArrayList(usize) = .empty;
        defer files.deinit(self.alloc);
        const rank = self.source.fileRanks();
        if (!self.owns_files and rank != null and selection.blocks.len == 0) {
            for (selection.coordinates) |coordinate| {
                if (files.items.len == 0 or files.items[files.items.len - 1] != coordinate.file) try files.append(self.alloc, coordinate.file);
            }
            stable_sort.sort(usize, files.items, rank.?, struct {
                fn less(ranks: []const usize, left: usize, right: usize) bool {
                    return ranks[left] < ranks[right];
                }
            }.less);
            self.stats.files_pruned += self.files.len - files.items.len;
        } else for (self.files) |file| {
            if (selection.fileMayMatch(file)) try files.append(self.alloc, file) else self.stats.files_pruned += 1;
        }
        const retained = try files.toOwnedSlice(self.alloc);
        if (self.owns_files) self.alloc.free(self.files);
        self.files = retained;
        self.owns_files = true;
        self.selection = selection;
    }
    pub fn enumeratedHasMore(self: *Stream) !bool {
        const iterator = self.iterator orelse return false;
        const check = iterator.has_more orelse return true;
        return check(iterator.ptr, self.context);
    }
    pub fn partitionCount(self: *Stream, maximum: usize) !usize {
        if (self.iterator != null) return 1;
        if (self.files.len == 0 or maximum < 2 or self.source.scanner.shared_reader == null) return 1;
        if (self.work) |work| return @min(maximum, work.units.len);
        const planning_io = self.source.scanner.shared_reader.?.context.io orelse self.context.io;
        var units: std.ArrayList(ScanWork.Unit) = .empty;
        errdefer units.deinit(self.alloc);
        const plans = try self.alloc.alloc(?ScanWork.FilePlan, self.source.inventory.files.len);
        @memset(plans, null);
        errdefer {
            for (plans) |*plan| if (plan.*) |*owned| owned.deinit(self.alloc);
            self.alloc.free(plans);
        }
        defer self.clearFile();
        if (planning_io != null and self.selection == null and self.files.len > 1) {
            // Each planner owns version pins, its reader and temporary file
            // state. The coordinator prepares deletes after a footer survives.
            const scheduler = @import("../../sql/parallel_scheduler.zig");
            var locked: scheduler.LockedAllocator = .{ .backing = self.alloc };
            const width = @min(maximum, scheduler.global().fanout(self.files.len, self.limits.max_decoded_bytes, 1024 * 1024));
            var offset: usize = 0;
            while (offset < self.files.len) {
                const count = @min(width, self.files.len - offset);
                var jobs: [8]PlanningJob = undefined;
                var tasks: [8]?scheduler.Task(anyerror!void) = @splat(null);
                var failures: [8]?anyerror = @splat(null);
                for (jobs[0..count], 0..) |*job, lane| job.* = .{ .parent = self, .alloc = locked.allocator(), .index = self.files[offset + lane] };
                // While tasks run, every request allocation uses the same
                // lock. Join the entire wave before touching coordinator state.
                for (jobs[0..count], 0..) |*job, lane| {
                    tasks[lane] = scheduler.global().submit(planning_io.?, 1024 * 1024, PlanningJob.run, .{job});
                    if (tasks[lane] == null) PlanningJob.run(job) catch |err| {
                        failures[lane] = err;
                    };
                }
                for (tasks[0..count], 0..) |*task, lane| if (task.*) |*pending| {
                    pending.await(planning_io.?) catch |err| {
                        failures[lane] = err;
                    };
                };
                defer for (jobs[0..count]) |*job| if (job.plan) |*plan| plan.deinit(self.alloc);
                for (failures[0..count]) |failure| if (failure) |err| return err;
                for (jobs[0..count]) |*job| {
                    self.stats.files_opened += job.stats.files_opened;
                    self.stats.files_pruned += job.stats.files_pruned;
                    self.stats.bloom_blocks_read += job.stats.bloom_blocks_read;
                    self.stats.bloom_groups_pruned += job.stats.bloom_groups_pruned;
                    if (job.plan) |*plan| {
                        try self.appendPlanUnits(&units, job.index, plan);
                        plans[job.index] = plan.*;
                        job.plan = null;
                    }
                }
                offset += count;
            }
        } else {
            for (self.files) |index| {
                self.clearFile();
                if (!self.fileMatches(self.source.inventory.files[index])) continue;
                try self.loadFile(index);
                if (self.selection) |selection| try selection.validateFile(index, self.discovered.?.inventory.files[0]);
                const plan = self.takeFilePlan() orelse continue;
                plans[index] = plan;
                try self.appendPlanUnits(&units, index, &plans[index].?);
            }
        }
        const work = try self.alloc.create(ScanWork);
        errdefer self.alloc.destroy(work);
        work.* = .{ .units = try units.toOwnedSlice(self.alloc), .plans = plans };
        stable_sort.sort(ScanWork.Unit, work.units, {}, struct {
            fn less(_: void, a: ScanWork.Unit, b: ScanWork.Unit) bool {
                return if (a.bytes != b.bytes) a.bytes > b.bytes else if (a.file != b.file) a.file < b.file else a.ordinal < b.ordinal;
            }
        }.less);
        self.work = work;
        self.owns_work = true;
        return @min(maximum, work.units.len);
    }
    fn takeFilePlan(self: *Stream) ?ScanWork.FilePlan {
        const discovered = self.discovered orelse return null;
        const plan: ScanWork.FilePlan = .{ .discovered = discovered, .columns = self.file_columns, .logical_names = self.file_logical_names, .predicates = self.file_predicates, .position_starts = self.position_starts };
        self.discovered = null;
        self.position_starts = &.{};
        self.file_columns = &.{};
        self.file_logical_names = &.{};
        self.file_predicates = &.{};
        return plan;
    }
    fn appendPlanUnits(self: *Stream, units: *std.ArrayList(ScanWork.Unit), index: usize, plan: *ScanWork.FilePlan) !void {
        try self.prepareDeletes();
        if (self.source.prepared_deletes) |prepared| try prepared.bindFile(plan.discovered.inventory.files[0]);
        if (plan.position_starts.len == 0) plan.position_starts = try self.positionStarts(plan.discovered.inventory.files[0]);
        for (plan.discovered.row_group_plan.row_groups, 0..) |input, group_index| {
            const group = plan.discovered.inventory.files[0].row_groups[input.row_group_ordinal];
            if (group.row_count == 0 or !groupMayMatch(group, plan.predicates)) continue;
            try units.append(self.alloc, .{ .file = index, .ordinal = input.row_group_ordinal, .group_index = group_index, .bytes = group.total_byte_len });
        }
    }
    const PlanningJob = struct {
        parent: *Stream,
        alloc: Allocator,
        index: usize,
        plan: ?ScanWork.FilePlan = null,
        stats: Stats = .{},
        fn run(job: *@This()) anyerror!void {
            const parent = job.parent;
            try parent.context.ensureActive();
            if (!parent.fileMatches(parent.source.inventory.files[job.index])) {
                job.stats.files_pruned = 1;
                return;
            }
            var source = parent.source.*;
            source.alloc = job.alloc;
            source.inventory_owned = false;
            source.scanner.iceberg_delete_plan = null;
            source.prepared_deletes = null;
            source.delete_lease = null;
            source.versions = .empty;
            defer source.clearVersions();
            if (parent.source.pinnedVersion(job.index)) |pinned| {
                var owned = pinned;
                owned.etag = try job.alloc.dupe(u8, pinned.etag);
                errdefer job.alloc.free(owned.etag);
                owned.version_id = try job.alloc.dupe(u8, pinned.version_id);
                errdefer job.alloc.free(owned.version_id);
                try source.versions.put(job.alloc, job.index, owned);
            }
            var reader = @import("lake_serving_cache.zig").Reader{
                .cache = parent.source.scanner.shared_reader.?.cache,
                .base = parent.source.scanner.shared_reader.?.base,
                .scope = parent.source.scanner.shared_reader.?.scope,
                .context = parent.source.scanner.shared_reader.?.context,
            };
            reader.base.client.allocator = job.alloc;
            source.scanner.shared_reader = &reader;
            source.scanner.object_reader.client.allocator = job.alloc;
            var worker: Stream = .{ .alloc = job.alloc, .source = &source, .columns = parent.columns, .predicates = parent.predicates, .context = parent.context, .limits = parent.limits, .files = &.{}, .owns_files = false, .schema_contract = parent.schema_contract, .identity_only = parent.identity_only };
            defer worker.deinit();
            try worker.loadFile(job.index);
            job.plan = worker.takeFilePlan();
            job.stats = worker.stats;
        }
    };
    /// All children of the previous file must be closed before advancing.
    /// Only one footer's work census is retained by the rolling scheduler.
    pub fn nextEnumerationWork(self: *Stream) !bool {
        self.joinEnumerationLookahead();
        self.clearFile();
        self.releaseWork();
        if (self.iterator == null) return false;
        return self.nextEnumeratedFile();
    }
    /// Unordered work keeps a small rolling window so tiny files can overlap
    /// while a large file still shares all its row groups among workers.
    pub fn nextEnumerationWindow(self: *Stream, maximum: usize) !bool {
        self.joinEnumerationLookahead();
        self.clearFile();
        self.releaseWork();
        const iterator = self.iterator orelse return false;
        const parent = self.iterator_parent.?;
        var entries: std.ArrayList(external.FileEntry) = .empty;
        var moved = false;
        defer {
            if (!moved) for (entries.items) |*file| file.deinit(self.alloc);
            entries.deinit(self.alloc);
        }
        self.iterator_started = true;
        for (0..@min(maximum, 4)) |_| {
            var file = (try iterator.next(iterator.ptr, self.alloc, self.context)) orelse break;
            errdefer file.deinit(self.alloc);
            try entries.append(self.alloc, file);
            self.enumerated_files += 1;
        }
        if (entries.items.len == 0) return false;
        const pinned = try self.alloc.alloc(bool, entries.items.len);
        errdefer self.alloc.free(pinned);
        const order = try self.alloc.alloc(usize, entries.items.len);
        errdefer self.alloc.free(order);
        var view = try parent.parallelView(self.alloc);
        errdefer view.closeParallelView(parent);
        const files = try entries.toOwnedSlice(self.alloc);
        moved = true;
        for (files, pinned, order, 0..) |file, *pin, *index, i| {
            pin.* = view.immutable_objects and (file.etag.len != 0 or (file.version_id.len != 0 and !std.mem.startsWith(u8, file.version_id, "iceberg:") and !std.mem.startsWith(u8, file.version_id, "object-stat:")));
            index.* = i;
        }
        if (view.delete_lease) |lease| lease.release();
        view.delete_lease = null;
        view.prepared_deletes = null;
        view.inventory.files = files;
        view.scanner.inventory = view.inventory;
        view.catalog_files = true;
        view.catalog_files_owned = true;
        view.selected_catalog_view = true;
        view.plan_identity = null;
        view.version_parent = null;
        view.pinned_files = pinned;
        view.pinned_files_owned = true;
        self.source.closeParallelView(parent);
        self.source.* = view;
        if (self.owns_files) self.alloc.free(self.files);
        self.files = order;
        self.owns_files = true;
        self.file_index = 0;
        return true;
    }
    /// Transfer a planned window to a stable owner while the producer keeps
    /// the same monotonic enumeration cursor. Children borrow this window's
    /// descriptors and work census until its last claim closes.
    pub fn detachWork(self: *Stream) !Stream {
        std.debug.assert(self.iterator != null and self.work != null);
        var following = try initEnumerated(self.alloc, self.iterator_parent.?, self.columns, self.predicates, self.context, self.limits);
        // Initialization is the only fallible step; the original remains
        // intact on allocation failure, including all borrowed child plans.
        following.iterator.?.close(following.iterator.?.ptr);
        following.iterator = self.iterator;
        following.iterator_started = self.iterator_started;
        following.enumerated_files = self.enumerated_files;
        following.enumeration_lookahead = self.enumeration_lookahead;
        following.enumeration_prefetch_tasks = self.enumeration_prefetch_tasks;
        following.enumeration_prefetch_files = self.enumeration_prefetch_files;
        following.schema_contract = self.schema_contract;
        following.identity_only = self.identity_only;
        following.examined = self.examined;
        following.filter = self.filter;
        following.filter_columns = self.filter_columns;
        self.iterator = null;
        self.enumeration_lookahead = null;
        const window = self.*;
        self.* = following;
        return window;
    }
    fn releaseWork(self: *Stream) void {
        if (self.owns_work) if (self.work) |work| {
            for (work.plans) |*plan| if (plan.*) |*owned| owned.deinit(self.alloc);
            self.alloc.free(work.plans);
            self.alloc.free(work.units);
            self.alloc.destroy(work);
        };
        self.work = null;
        self.owns_work = false;
    }
    pub fn deinit(self: *Stream) void {
        if (self.enumeration_lookahead) |warm| warm.deinit();
        self.enumeration_lookahead = null;
        self.clearFile();
        if (self.source.scanner.shared_reader) |reader| reader.drain(true);
        self.releaseWork();
        if (self.owns_files) self.alloc.free(self.files);
        self.alloc.free(self.row_ranges);
        self.mapped_columns.deinit(self.alloc);
        if (self.iterator_parent) |parent| {
            self.source.closeParallelView(parent);
            self.alloc.destroy(self.source);
        }
        if (self.iterator) |iterator| iterator.close(iterator.ptr);
        self.* = undefined;
    }
    fn clearBatch(self: *Stream) void {
        if (self.current) |*batch| batch.deinit(self.alloc);
        self.current = null;
    }
    fn clearFile(self: *Stream) void {
        self.joinLookahead(true);
        self.freeLookaheadDescriptors();
        if (self.source.scanner.shared_reader) |reader| reader.clearFile();
        self.clearBatch();
        if (self.page_cursor) |*cursor| cursor.deinit();
        self.page_cursor = null;
        if (self.deleted.len != 0) self.alloc.free(self.deleted);
        self.deleted = &.{};
        if (!self.borrowed_plan) {
            self.alloc.free(self.position_starts);
            if (self.discovered) |*plan| plan.deinit(self.alloc);
            for (self.file_columns) |name| self.alloc.free(name);
            self.alloc.free(self.file_columns);
            self.alloc.free(self.file_logical_names);
            self.alloc.free(self.file_predicates);
        }
        if (self.hydration_plan) |lease| {
            // Delete offsets are fresh request state, never cached metadata.
            self.alloc.free(self.position_starts);
            lease.release();
            self.hydration_plan = null;
        }
        self.position_starts = &.{};
        self.borrowed_plan = false;
        self.discovered = null;
        self.file_columns = &.{};
        self.file_logical_names = &.{};
        self.file_predicates = &.{};
        self.group_index = 0;
        self.bloom_next_input = 0;
        self.lookahead_next_input = 0;
    }
    fn admitRows(self: *Stream, rows: u64) !void {
        const counter = self.examined orelse {
            if (rows > self.limits.max_examined_rows -| self.stats.rows_examined) return error.LakeRowsScanBudgetExceeded;
            return;
        };
        if (comptime @import("builtin").single_threaded) {
            if (rows > self.limits.max_examined_rows -| counter.raw) return error.LakeRowsScanBudgetExceeded;
            counter.raw += rows;
            return;
        }
        var used = counter.load(.monotonic);
        while (true) {
            if (rows > self.limits.max_examined_rows -| used) return error.LakeRowsScanBudgetExceeded;
            if (counter.cmpxchgWeak(used, used + rows, .monotonic, .monotonic)) |current| used = current else return;
        }
    }
    /// The returned vectors remain valid until the next pull or close.
    pub fn next(self: *Stream) !?types.ColumnBatch {
        try self.context.ensureActive();
        self.clearBatch();
        if (self.source.scanner.shared_reader) |reader| reader.reapPrefetch();
        while (true) {
            if (self.page_cursor) |*cursor| {
                if (try cursor.next()) |batch| {
                    self.startLookahead();
                    if (cursor.position == cursor.group.row_count) try self.prefetchNext();
                    return try self.logicalBatch(batch);
                }
                self.joinLookahead(false);
                cursor.deinit();
                self.page_cursor = null;
            }
            if (self.discovered) |*plan| {
                while (self.group_index < plan.row_group_plan.row_groups.len) {
                    if (self.speculation) |budget| {
                        if (self.speculative_group_probes >= budget.max_group_probes) return error.LakeRowsScanBudgetExceeded;
                        self.speculative_group_probes += 1;
                    }
                    self.startBloomLookahead();
                    const input = plan.row_group_plan.row_groups[self.group_index];
                    self.group_index += 1;
                    if (self.work_ordinal != null) self.group_index = plan.row_group_plan.row_groups.len;
                    if (self.work_ordinal) |ordinal| {
                        if (input.row_group_ordinal != ordinal) continue;
                    } else if (self.partition_count > 1 and self.files.len == 1 and (self.group_index - 1) * self.partition_count / plan.row_group_plan.row_groups.len != self.partition_index) continue;
                    const groups = plan.inventory.files[0].row_groups;
                    if (input.row_group_ordinal >= groups.len or groups[input.row_group_ordinal].ordinal != input.row_group_ordinal) return error.InvalidParquetRowGroupBatch;
                    const group = groups[input.row_group_ordinal];
                    if (self.resume_at) |position| {
                        if (group.ordinal < position.group) continue;
                        if (group.ordinal == position.group and position.row > group.row_count) return error.InvalidLakeCandidateReference;
                    }
                    if (self.selection) |selection| if (!selection.rangeMayMatch(self.active_file, group.ordinal, 0, group.row_count)) {
                        self.stats.groups_pruned += 1;
                        continue;
                    };
                    if (!groupMayMatch(group, self.groupPredicates())) {
                        self.stats.groups_pruned += 1;
                        continue;
                    }
                    if (!try self.bloomMayMatch(plan.inventory.files[0], group)) {
                        self.stats.groups_pruned += 1;
                        self.stats.bloom_groups_pruned += 1;
                        continue;
                    }
                    var row_begin: u64 = 0;
                    var row_end: u64 = group.row_count;
                    if (self.rowRange(self.active_file)) |range| {
                        if (self.position_starts.len == 0) self.position_starts = try self.rowGroupStarts(plan.inventory.files[0]);
                        const first = self.position_starts[group.ordinal];
                        if (first >= range.end or first + group.row_count <= range.begin) continue;
                        row_begin = range.begin -| first;
                        row_end = @min(group.row_count, range.end - first);
                    }
                    const examined = row_end - row_begin;
                    if (self.speculation) |budget| {
                        if (self.stats.groups_decoded == 0) {
                            // One shared row group costs no more probes than
                            // opening it separately for every requested key.
                            self.speculative_first_group_rows = examined;
                        } else {
                            const extra = self.stats.rows_examined -| self.speculative_first_group_rows;
                            if (examined > budget.max_rows_after_first_group -| extra) return error.LakeRowsScanBudgetExceeded;
                        }
                    }
                    try self.admitRows(examined);
                    self.page_cursor = try @import("lake_parquet_cursor.zig").Cursor.init(self.alloc, self.source.scanner.reader(), plan.inventory, input.file_id, input.row_group_ordinal, if (self.identity_only) &.{} else if (self.schema_contract.len != 0) self.file_columns else self.columns, .{
                        .max_rows = self.limits.max_row_group_rows,
                        .max_struct_allocation_bytes = self.limits.max_decoded_bytes,
                        .max_input_bytes = self.limits.max_input_bytes,
                        .max_decoded_bytes = self.limits.max_decoded_bytes,
                    });
                    self.stats.groups_decoded += 1;
                    self.stats.rows_examined += row_end - row_begin;
                    try self.context.ensureActive();
                    self.page_cursor.?.position = row_begin;
                    self.page_cursor.?.row_end = row_end;
                    self.page_cursor.?.shared_reader = self.source.scanner.shared_reader;
                    // SQL installs a visibility filter even for an exact row
                    // selection. Keep that mask authoritative without disabling
                    // selected-chunk I/O; late projection still gates payloads.
                    self.page_cursor.?.selected_hydration = self.selection != null;
                    if (self.resume_at) |position| if (group.ordinal == position.group) {
                        self.page_cursor.?.position = position.row;
                    };
                    self.page_cursor.?.prune_ptr = self;
                    self.page_cursor.?.prune_page = pageMayMatch;
                    if (self.filter != null) {
                        var required: usize = 0;
                        for (self.page_cursor.?.columns) |*column| {
                            column.required = false;
                            var logical = column.chunk.column_id;
                            if (self.source.inventory.format == .iceberg and self.schema_contract.len != 0) {
                                for (self.file_columns, self.file_logical_names) |physical, name| if (std.mem.eql(u8, physical, logical)) {
                                    logical = @constCast(name);
                                    break;
                                };
                            }
                            for (self.filter_columns) |name| if (std.mem.eql(u8, name, logical)) {
                                column.required = true;
                                required += 1;
                                break;
                            };
                        }
                        // A driver supplies row ordinals for ID-only or missing
                        // nullable predicates; other columns remain deferred.
                        if (required == 0 and self.page_cursor.?.columns.len != 0) self.page_cursor.?.columns[0].required = true;
                        self.page_cursor.?.filter = .{ .ptr = self, .any_match = anyMatch, .select = if (self.filter.?.select != null) selectMask else null, .encoded = self.filter.?.encoded };
                    }
                    const batch = try self.page_cursor.?.next();
                    if (batch == null) {
                        self.page_cursor.?.deinit();
                        self.page_cursor = null;
                        continue;
                    }
                    self.startLookahead();
                    if (self.page_cursor.?.position == group.row_count) try self.prefetchNext();
                    return try self.logicalBatch(batch.?);
                }
                self.clearFile();
            }
            const index = if (self.work != null and !self.owns_work) {
                const unit = if (self.ordered_next) |position| blk: {
                    if (position == self.ordered_end) return null;
                    self.ordered_next = position + 1;
                    break :blk self.work.?.units[position];
                } else self.work.?.claim() orelse return null;
                const plan = self.work.?.plans[unit.file].?;
                self.active_file = unit.file;
                self.work_ordinal = unit.ordinal;
                self.discovered = plan.discovered;
                self.position_starts = plan.position_starts;
                self.file_columns = plan.columns;
                self.file_logical_names = plan.logical_names;
                self.file_predicates = plan.predicates;
                self.borrowed_plan = true;
                self.group_index = unit.group_index;
                continue;
            } else blk: {
                if (self.file_index == self.files.len) {
                    if (self.iterator == null or !try self.nextEnumeratedFile()) return null;
                }
                const index = self.files[self.file_index];
                self.file_index += 1;
                if (self.partition_count > 1 and self.files.len > 1 and (self.file_index - 1) * self.partition_count / self.files.len != self.partition_index) continue;
                break :blk index;
            };
            const file = self.source.inventory.files[index];
            self.active_file = index;
            if (self.selection) |selection| if (!selection.fileMayMatch(index)) {
                self.stats.files_pruned += 1;
                continue;
            };
            if (!self.fileMatches(file)) {
                self.stats.files_pruned += 1;
                continue;
            }
            try self.loadFile(index);
            if (self.selection) |selection| {
                const plan = self.discovered orelse return error.InvalidLakeCandidateReference;
                try selection.validateFile(index, plan.inventory.files[0]);
            }
        }
    }
    fn prefetchNext(self: *Stream) !void {
        if (self.speculation != null) return;
        if (self.partition_count != 1 or self.row_ranges.len != 0) return;
        const reader = self.source.scanner.shared_reader orelse return;
        if (reader.context.io == null) return;
        try self.context.ensureActive();
        self.planPrefetchNext(reader) catch {
            // Next-group/file lookahead follows the same speculative contract
            // as page prefetch; required reads validate these ranges later.
            try self.context.ensureActive();
        };
    }
    fn planPrefetchNext(self: *Stream, reader: *@import("lake_serving_cache.zig").Reader) !void {
        const plan = &self.discovered.?;
        const file = plan.inventory.files[0];
        for (plan.row_group_plan.row_groups[self.group_index..]) |input| {
            const group = for (file.row_groups) |candidate| {
                if (candidate.ordinal == input.row_group_ordinal) break candidate;
            } else continue;
            if (self.selection) |selection| if (!selection.rangeMayMatch(self.active_file, group.ordinal, 0, group.row_count)) continue;
            if (!groupMayMatch(group, self.groupPredicates())) continue;
            const range_io = @import("lake_range_io.zig");
            var reads: std.ArrayList(range_io.RangeRead) = .empty;
            defer reads.deinit(self.alloc);
            const object = try range_io.objectRefForExternalFileUri(file);
            for (group.column_chunks) |chunk| {
                for (if (self.schema_contract.len != 0) self.file_columns else self.columns) |column| if (std.mem.eql(u8, column, chunk.column_id)) {
                    try reads.append(self.alloc, .{ .object = object, .range = .{ .offset = chunk.file_offset, .len = @min(chunk.compressed_len, 512) }, .purpose = .parquet_column_chunk });
                    break;
                };
            }
            try reader.prefetch(reads.items);
            return;
        }
        // Next-file footer lookahead also helps single-row-group datasets.
        for (self.files[self.file_index..]) |index| {
            if (self.selection) |selection| if (!selection.fileMayMatch(index)) continue;
            if (self.source.lazy_versions and !self.source.isFilePinned(index)) continue;
            const upcoming = self.source.fileAt(index);
            if (!self.fileMatches(upcoming)) continue;
            const object = try @import("lake_range_io.zig").objectRefForExternalFileUri(upcoming);
            const footer = try @import("lake_range_io.zig").planParquetFooterRead(object, 64 * 1024);
            try reader.prefetch(&.{footer});
            return;
        }
    }
    fn pinFileVersion(self: *Stream, index: usize) !void {
        // Metadata and partition pruning happen before statting data objects.
        // Pin each surviving file once, before any footer or payload read.
        if (self.source.lazy_versions and !self.source.isFilePinned(index)) {
            var entry = self.source.fileAt(index);
            const sparse = !self.source.inventory_owned;
            // The provider can replace version strings before a later check
            // fails. Preserve those replacements for owned inventory teardown.
            defer if (!sparse) {
                self.source.inventory.files[index] = entry;
            };
            if (sparse) {
                entry.etag = try self.source.alloc.dupe(u8, entry.etag);
                errdefer self.source.alloc.free(entry.etag);
                entry.version_id = try self.source.alloc.dupe(u8, entry.version_id);
            }
            errdefer if (sparse) {
                self.source.alloc.free(entry.etag);
                self.source.alloc.free(entry.version_id);
            };
            var single = self.source.inventory;
            single.files = @as(*[1]@TypeOf(entry), @ptrCast(&entry));
            single.deleted_row_groups = &.{};
            if (self.source.immutable_objects and self.source.verified_files != null) {
                const verified = self.source.verified_files.?.get(entry.file_id) orelse return error.ExternalLakeSnapshotMismatch;
                if (!std.mem.eql(u8, entry.object_uri, verified.object_uri) or entry.byte_len != verified.byte_len) return error.ExternalLakeSnapshotMismatch;
                const etag = try self.source.alloc.dupe(u8, verified.etag);
                errdefer self.source.alloc.free(etag);
                const version = try self.source.alloc.dupe(u8, verified.version_id);
                self.source.alloc.free(entry.etag);
                self.source.alloc.free(entry.version_id);
                entry.etag = etag;
                entry.version_id = version;
            } else if (self.source.immutable_objects and self.source.verified_selector != null) {
                const selector = self.source.verified_selector.?;
                const versions = try selector.read(selector.ptr, self.source.alloc, entry, self.context);
                self.source.alloc.free(entry.etag);
                self.source.alloc.free(entry.version_id);
                entry.etag = versions.etag;
                entry.version_id = versions.version_id;
            } else try iceberg.pinInventoryDataFileObjectVersions(self.source.alloc, self.source.scanner.object_reader.client, &single);
            if (sparse) try self.source.versions.put(self.source.alloc, index, entry) else {
                self.source.inventory.files[index] = entry;
                self.source.pinned_files[index] = true;
            }
        }
    }
    fn loadFile(self: *Stream, index: usize) !void {
        if (self.speculation) |budget| {
            if (self.speculative_files >= budget.max_files) return error.LakeRowsScanBudgetExceeded;
            self.speculative_files += 1;
        }
        try self.pinFileVersion(index);
        // Candidate hydration windows share immutable projected file readers.
        // Fresh version pinning above and delete preparation below remain
        // request-owned; cached plans contain only fully owned metadata.
        if (self.selection != null and self.source.scanner.shared_reader != null) {
            const reader = self.source.scanner.shared_reader.?;
            const file = self.source.fileAt(index);
            const interpretation = try std.json.Stringify.valueAlloc(self.alloc, .{ .version = "hydration-file-plan-v1", .row_identity_version = self.source.inventory.row_identity_version, .file = file.file_id, .format = self.source.inventory.format, .source = self.source.inventory.source_id, .source_uri = self.source.inventory.source_uri, .snapshot = self.source.inventory.snapshot_id, .schema = self.source.inventory.schema_fingerprint, .columns = self.columns, .contract = self.schema_contract, .predicates = self.predicates, .limits = self.limits }, .{});
            defer self.alloc.free(interpretation);
            const key = try reader.objectKey(self.alloc, .{ .object = try @import("lake_range_io.zig").objectRefForExternalFileUri(file), .range = .{ .offset = 0, .len = file.byte_len }, .purpose = .parquet_footer }, interpretation);
            const ready_plan = reader.cache.decoded.lookup(key);
            // Resolve dependencies before taking decoder admission, including
            // the exclusive retry lane. A loader never waits on itself.
            const footer = if (ready_plan == null) try reader.footer(file) else null;
            defer if (footer) |lease| lease.release();
            var loader = struct {
                stream: *Stream,
                footer: ?@import("lake_decoded_cache.zig").Lease,
                index: usize,
                fn clone(a: Allocator, value: anytype) !@TypeOf(value) {
                    const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
                    defer a.free(bytes);
                    return record_reader.parseFromSliceLeaky(@TypeOf(value), a, bytes, .{ .allocate = .alloc_always });
                }
                fn load(raw: *anyopaque, item: *@import("lake_decoded_cache.zig").Item) !void {
                    const self_loader: *@This() = @ptrCast(@alignCast(raw));
                    const a = item.arena.allocator();
                    var worker = self_loader.stream.*;
                    worker.alloc = a;
                    worker.planning_footer = self_loader.footer;
                    worker.columns = try clone(a, worker.columns);
                    worker.schema_contract = try clone(a, worker.schema_contract);
                    worker.predicates = try clone(a, worker.predicates);
                    worker.discovered = null;
                    worker.file_columns = &.{};
                    worker.file_logical_names = &.{};
                    worker.file_predicates = &.{};
                    try worker.loadPhysicalFile(self_loader.index);
                    const plan = try a.create(HydrationPlan);
                    plan.* = .{ .discovered = worker.discovered, .columns = worker.file_columns, .logical_names = worker.file_logical_names, .predicates = worker.file_predicates };
                    item.payload = .{ .extension = plan };
                }
            }{ .stream = self, .index = index, .footer = footer };
            var load_context = self.context;
            load_context.io = reader.context.io;
            const lease = ready_plan orelse try reader.cache.decoded.acquire(key, 64 * 1024 * 1024, load_context, .{ .ptr = &loader, .load = @TypeOf(loader).load });
            self.hydration_plan = lease;
            self.borrowed_plan = true;
            const plan: *const HydrationPlan = @ptrCast(@alignCast(lease.item.payload.extension));
            self.discovered = plan.discovered;
            self.file_columns = plan.columns;
            self.file_logical_names = plan.logical_names;
            self.file_predicates = plan.predicates;
        } else try self.loadPhysicalFile(index);
        if (self.discovered == null) return;
        self.stats.files_opened += 1;
        try self.prepareDeletes();
        try self.bindPositions();
    }
    const HydrationPlan = struct {
        discovered: ?parquet.DiscoveredObjectRangeRowGroupPlan,
        columns: []const []const u8,
        logical_names: []const []const u8,
        predicates: []const Predicate,
    };
    fn loadPhysicalFile(self: *Stream, index: usize) !void {
        var file_entry = self.source.fileAt(index);
        var inventory = self.source.inventory;
        inventory.files = @as(*[1]@TypeOf(file_entry), @ptrCast(&file_entry));
        inventory.deleted_row_groups = &.{};
        if (self.schema_contract.len != 0 or self.source.scanner.shared_reader != null) {
            const lease = if (self.planning_footer) |footer| footer.retain() else if (self.source.scanner.shared_reader) |reader| try reader.footer(inventory.files[0]) else null;
            defer if (lease) |borrowed| borrowed.release();
            var footer = if (lease) |borrowed| borrowed.item.payload.footer else try @import("lake_schema.zig").readFooter(self.alloc, self.source.scanner.reader(), inventory.files[0]);
            defer if (lease == null) footer.deinit(self.alloc);
            if (footer.schema_columns.len == 0) return error.ExternalLakeSchemaUnavailable;
            if (self.source.inventory.format == .iceberg) {
                for (footer.schema_columns, 0..) |leaf, i| {
                    const id = leaf.field_id orelse return error.UnsupportedIcebergSchemaEvolution;
                    for (footer.schema_columns[0..i]) |prior| if (prior.field_id == id) return error.InvalidParquetMetadata;
                }
            }
            for (self.schema_contract) |expected| {
                const leaf = leafFor(expected, footer.schema_columns);
                if (leaf) |found| {
                    const actual_kind = try @import("lake_schema.zig").parquetKind(found);
                    if (!expected.accepts(actual_kind) or (expected.required and found.nullable)) {
                        std.log.warn("external lake column schema mismatch column={s} expected={s} actual={s} required={} nullable={}", .{ expected.name, expected.kind, actual_kind, expected.required, found.nullable });
                        return error.ExternalLakeSchemaMismatch;
                    }
                } else if (expected.required) return error.ExternalLakeSchemaMismatch;
            }
            if (footer.row_count == 0) return;
            var columns: std.ArrayList([]const u8) = .empty;
            errdefer {
                for (columns.items) |name| self.alloc.free(name);
                columns.deinit(self.alloc);
            }
            var logical_names: std.ArrayList([]const u8) = .empty;
            errdefer logical_names.deinit(self.alloc);
            for (self.columns) |wanted| {
                const expected = for (self.schema_contract) |column| {
                    if (std.mem.eql(u8, column.name, wanted)) break column;
                } else if (self.schema_contract.len == 0) @as(@import("lake_schema.zig").Column, .{ .name = wanted, .kind = "", .required = false }) else return error.ExternalLakeSchemaMismatch;
                if (leafFor(expected, footer.schema_columns)) |leaf| {
                    const name = try self.alloc.dupe(u8, leaf.column_id);
                    columns.append(self.alloc, name) catch |err| {
                        self.alloc.free(name);
                        return err;
                    };
                    try logical_names.append(self.alloc, wanted);
                }
            }
            var predicates: std.ArrayList(Predicate) = .empty;
            errdefer predicates.deinit(self.alloc);
            for (self.predicates) |predicate| {
                const expected = for (self.schema_contract) |column| {
                    if (std.mem.eql(u8, column.name, predicate.column)) break column;
                } else continue;
                if (leafFor(expected, footer.schema_columns)) |leaf| {
                    // Borrow the retained projection name, never footer storage.
                    for (columns.items) |physical| if (std.mem.eql(u8, leaf.column_id, physical)) {
                        var mapped = predicate;
                        mapped.column = physical;
                        try predicates.append(self.alloc, mapped);
                        break;
                    };
                }
            }
            // A physical driver supplies row refs when every selected column
            // is absent. SQL's existing missing-cell contract returns NULL.
            if (columns.items.len == 0) {
                const name = try self.alloc.dupe(u8, footer.schema_columns[0].column_id);
                columns.append(self.alloc, name) catch |err| {
                    self.alloc.free(name);
                    return err;
                };
                try logical_names.append(self.alloc, "");
            }
            self.file_columns = try columns.toOwnedSlice(self.alloc);
            self.file_logical_names = try logical_names.toOwnedSlice(self.alloc);
            self.file_predicates = try predicates.toOwnedSlice(self.alloc);
            var enriched = try @import("lake_parquet_metadata.zig").enrichInventoryFileWithFooterAlloc(self.alloc, inventory, inventory.files[0].file_id, footer);
            errdefer enriched.deinit(self.alloc);
            const plan = try parquet.planSupportedI64ObjectRangeRowGroupsAlloc(self.alloc, enriched, self.file_columns);
            self.discovered = .{ .inventory = enriched, .row_group_plan = plan };
        } else {
            self.discovered = if (self.source.scanner.cache) |cache|
                try parquet.discoverSupportedI64ObjectRangeRowGroupsFromCachedFootersAlloc(self.alloc, self.source.scanner.reader(), cache, inventory, self.columns, 64 * 1024)
            else
                try parquet.discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(self.alloc, self.source.scanner.reader(), inventory, self.columns, 64 * 1024);
        }
        stable_sort.sort(parquet.ObjectRangeRowGroupInput, self.discovered.?.row_group_plan.row_groups, {}, struct {
            fn less(_: void, a: parquet.ObjectRangeRowGroupInput, b: parquet.ObjectRangeRowGroupInput) bool {
                return a.row_group_ordinal < b.row_group_ordinal;
            }
        }.less);
    }
    pub fn prepareDeletes(self: *Stream) !void {
        try self.context.ensureActive();
        if (self.source.scanner.iceberg_delete_plan) |delete_plan| {
            if (self.source.prepared_deletes == null) {
                const request: iceberg.DeleteRowRefsReadRequest = .{
                    .reader = self.source.scanner.reader(),
                    .client = self.source.scanner.object_reader.client,
                    .cache = self.source.scanner.cache,
                    .data_inventory = self.source.inventory,
                    .delete_plan = delete_plan,
                    .coalesce_options = self.source.scanner.coalesce_options,
                    .materialization_limits = .{ .max_struct_allocation_bytes = self.limits.max_decoded_bytes, .max_input_bytes = self.limits.max_input_bytes, .max_decoded_bytes = self.limits.max_decoded_bytes },
                };
                const qualified = try self.source.qualifiedDeletes(self.context);
                if (self.source.scanner.shared_reader) |reader| {
                    var hash = std.crypto.hash.sha2.Sha256.init(.{});
                    hash.update(&reader.scope);
                    hash.update("prepared-deletes-v1");
                    hash.update(self.source.inventory.snapshot_id);
                    const policy = try std.json.Stringify.valueAlloc(self.alloc, .{ .materialization = request.materialization_limits, .application = request.application_limits }, .{});
                    defer self.alloc.free(policy);
                    hash.update(policy);
                    // Revalidate delete object versions even on an index hit.
                    // A replaced object never inherits a cached equality set.
                    var versions = std.crypto.hash.sha2.Sha256.init(.{});
                    const index_identity = if (self.source.plan_identity) |plan_key|
                        try std.json.Stringify.valueAlloc(self.alloc, plan_key, .{})
                    else if (qualified) |evidence|
                        try std.json.Stringify.valueAlloc(self.alloc, .{ .delete_recipe = evidence.recipe, .inventory = self.source.inventory }, .{})
                    else
                        try std.json.Stringify.valueAlloc(self.alloc, .{ .deletes = delete_plan, .inventory = self.source.inventory }, .{});
                    defer self.alloc.free(index_identity);
                    hash.update(index_identity);
                    var cacheable = true;
                    var delete_client = request.client.?;
                    if (qualified) |evidence| cacheable = evidence.cacheable else for (delete_plan.files) |file| {
                        const location = try @import("lake_range_io.zig").objectLocationForUri(file.file_path);
                        var meta = try delete_client.statObject(location.bucket, location.key);
                        defer meta.deinit(request.client.?.allocator);
                        if (meta.content_length != file.file_size_in_bytes) return error.IcebergManifestLengthMismatch;
                        @import("lake_prepared_deletes.zig").Prepared.hashObjectVersion(&versions, file.file_path, meta.etag orelse "", meta.version_id orelse "");
                        // An unversioned provider cannot safely reuse an index.
                        if (meta.etag == null and meta.version_id == null) cacheable = false;
                    }
                    const version_key = if (qualified) |evidence| evidence.digest else versions.finalResult();
                    hash.update(&version_key);
                    const key = hash.finalResult();
                    const cached = if (cacheable) reader.cache.decoded.lookup(key) else null;
                    const lease = cached orelse blk: {
                        const owned = try reader.cache.decoded.create(64 * 1024 * 1024);
                        errdefer owned.release();
                        const decoded = try @import("lake_prepared_deletes.zig").Prepared.createQualified(owned.item.budget.allocator(), request, &reader.cache.delete_files, reader.scope, self.context, qualified);
                        owned.item.payload = .{ .prepared = decoded };
                        owned.item.foreign_bytes = owned.item.payload.prepared.foreignBytes();
                        try self.context.ensureActive();
                        if (cacheable and std.mem.eql(u8, &version_key, &owned.item.payload.prepared.object_versions)) reader.cache.decoded.publish(key, owned);
                        break :blk owned;
                    };
                    self.source.delete_lease = lease;
                    self.source.prepared_deletes = lease.item.payload.prepared;
                } else self.source.prepared_deletes = try @import("lake_prepared_deletes.zig").Prepared.createQualified(self.source.alloc, request, null, @splat(0), self.context, qualified);
            }
        }
    }
    fn bindPositions(self: *Stream) !void {
        if (self.position_starts.len == 0) self.position_starts = try self.positionStarts(self.discovered.?.inventory.files[0]);
    }
    fn positionStarts(self: *Stream, file: external.FileEntry) ![]const u64 {
        const prepared = self.source.prepared_deletes orelse return &.{};
        if (prepared.positions.count() == 0) return &.{};
        return self.rowGroupStarts(file);
    }
    fn rowGroupStarts(self: *Stream, file: external.FileEntry) ![]const u64 {
        const starts = try self.alloc.alloc(u64, file.row_groups.len);
        errdefer self.alloc.free(starts);
        var total: u64 = 0;
        for (file.row_groups, starts) |group, *start| {
            start.* = total;
            total = try std.math.add(u64, total, group.row_count);
        }
        return starts;
    }
    pub fn countAll(self: *Stream) !?u64 {
        if (self.iterator != null) {
            if (self.iterator_started or self.predicates.len != 0) return null;
            var total: u64 = 0;
            while (try self.nextEnumeratedFile()) {
                try self.context.ensureActive();
                try self.loadFile(0);
                if (self.discovered) |plan| total = std.math.add(u64, total, plan.inventory.files[0].row_count) catch return error.LakeRowsScanBudgetExceeded;
                self.clearFile();
                self.file_index = self.files.len;
            }
            return total;
        }
        if (self.file_index != 0 or self.predicates.len != 0) return null;
        var total: u64 = 0;
        for (self.files) |index| {
            try self.context.ensureActive();
            try self.loadFile(index);
            if (self.discovered) |plan| total = std.math.add(u64, total, plan.inventory.files[0].row_count) catch return error.LakeRowsScanBudgetExceeded;
            self.clearFile();
        }
        self.file_index = self.files.len;
        return total;
    }
    pub fn deleteMask(self: Stream, a: Allocator, batch: types.ColumnBatch, selected: []bool) !void {
        for (selected, 0..) |*keep, index| {
            if (keep.* and self.isDeleted(batch.rowRef(index))) keep.* = false;
        }
        if (self.source.prepared_deletes) |prepared|
            try prepared.maskPositions(a, self.discovered.?.inventory.files[0], batch, selected, self.position_starts);
    }
    pub fn isDeletedBatch(self: Stream, a: Allocator, batch: types.ColumnBatch, index: usize) !bool {
        if (self.isDeleted(batch.rowRef(index))) return true;
        if (self.source.prepared_deletes) |prepared|
            return prepared.matchesPositions(a, self.discovered.?.inventory.files[0], batch, index, self.position_starts);
        return false;
    }
    pub fn isDeleted(self: Stream, ref: types.RowRef) bool {
        var low: usize = 0;
        var high: usize = self.deleted.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            if (iceberg.externalRowRefLessThan({}, self.deleted[mid], ref)) low = mid + 1 else high = mid;
        }
        if (low < self.deleted.len and source_binding.rowRefsEqual(self.deleted[low], ref)) return true;
        if (ref == .external) {
            const ordinal = ref.external.row_ordinal;
            for (self.source.inventory.deleted_row_groups) |vector| if (std.mem.eql(u8, vector.file_id, ref.external.file_id) and vector.row_group_ordinal == ref.external.row_group_ordinal) {
                var begin: usize = 0;
                var end: usize = vector.row_ordinals.len;
                while (begin < end) {
                    const mid = begin + (end - begin) / 2;
                    if (vector.row_ordinals[mid] < ordinal) begin = mid + 1 else end = mid;
                }
                if (begin < vector.row_ordinals.len and vector.row_ordinals[begin] == ordinal) return true;
            };
        }
        return false;
    }
};
fn rangeMayMatch(comptime T: type, min: T, max: T, value: T, op: Predicate.Op) bool {
    const low = if (T == []const u8) std.mem.order(u8, min, value) else std.math.order(min, value);
    const high = if (T == []const u8) std.mem.order(u8, max, value) else std.math.order(max, value);
    return switch (op) {
        .eq => low != .gt and high != .lt,
        .neq => low != .eq or high != .eq,
        .lt => low == .lt,
        .lte => low != .gt,
        .gt => high == .gt,
        .gte => high != .lt,
    };
}
fn orderMayMatch(low: std.math.Order, high: std.math.Order, op: Predicate.Op) bool {
    return switch (op) {
        .eq => low != .gt and high != .lt,
        .neq => low != .eq or high != .eq,
        .lt => low == .lt,
        .lte => low != .gt,
        .gt => high == .gt,
        .gte => high != .lt,
    };
}
fn metricFloat(bytes: []const u8, physical: []const u8) ?f64 {
    if (std.mem.eql(u8, physical, "float") and bytes.len == 4) return @as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .little)));
    if (std.mem.eql(u8, physical, "double") and bytes.len == 8) return @as(f64, @bitCast(std.mem.readInt(u64, bytes[0..8], .little)));
    return null;
}
/// Statistics exclude NaNs. Upper-side predicates must therefore retain the
/// group unless separate evidence proves NaN absence. Narrowed extrema are
/// monotone, but failed conversions and underflow-crossing ranges stay residual.
pub fn floatBoundsMayMatch(minimum: f64, maximum: f64, bound: FloatBound, op: Predicate.Op) bool {
    const floating = @import("../../common/float_domain.zig");
    if (!std.math.isFinite(bound.value) or std.math.isNan(minimum) or std.math.isNan(maximum) or minimum > maximum) return true;
    if (op == .gt or op == .gte or op == .neq or bound.domain == .finite) return true;
    if (bound.domain == .float32 and ((!std.math.isFinite(minimum) or !std.math.isFinite(maximum)) or (minimum <= 0 and maximum >= 0 and minimum != maximum))) return true;
    const low = floating.normalize(minimum, bound.domain) catch return true;
    const high = floating.normalize(maximum, bound.domain) catch return true;
    return orderMayMatch(floating.order(low, bound.value), floating.order(high, bound.value), op);
}
fn floatBytesMayMatch(chunk: external.ColumnChunk, minimum: ?[]const u8, maximum: ?[]const u8, bound: FloatBound, op: Predicate.Op) bool {
    if (chunk.logical_type.len != 0) return true;
    const low = metricFloat(minimum orelse return true, chunk.physical_type) orelse return true;
    const high = metricFloat(maximum orelse return true, chunk.physical_type) orelse return true;
    return floatBoundsMayMatch(low, high, bound, op);
}
fn floatBloomBytes(bound: FloatBound, physical: []const u8, buffer: *[8]u8) ?[]const u8 {
    if (!std.math.isFinite(bound.value) or bound.value == 0 or bound.domain == .finite) return null;
    if (std.mem.eql(u8, physical, "float")) {
        const value: f32 = @floatCast(bound.value);
        if (@as(f64, value) != bound.value) return null;
        std.mem.writeInt(u32, buffer[0..4], @bitCast(value), .little);
        return buffer[0..4];
    }
    if (std.mem.eql(u8, physical, "double") and bound.domain == .float64) {
        std.mem.writeInt(u64, buffer, @bitCast(bound.value), .little);
        return buffer;
    }
    return null;
}
fn typedBoundsMayMatch(chunk: external.ColumnChunk, minimum: ?[]const u8, maximum: ?[]const u8, predicate: Predicate) bool {
    const min = minimum orelse return true;
    const max = maximum orelse return true;
    const decimal = @import("../../common/decimal128.zig");
    const is_decimal = std.mem.eql(u8, chunk.logical_type, "decimal");
    const is_integer = chunk.logical_type.len == 0 or std.mem.startsWith(u8, chunk.logical_type, "int");
    if (predicate.value == .decimal) {
        if (!is_decimal and !is_integer) return true;
        const scale: u16 = if (is_decimal) std.math.cast(u16, chunk.decimal_scale) orelse return true else 0;
        if (scale > 38 or predicate.value.decimal.scale > 38) return true;
        const bytes = std.mem.eql(u8, chunk.physical_type, "byte_array") or std.mem.eql(u8, chunk.physical_type, "fixed_len_byte_array");
        const integers = std.mem.eql(u8, chunk.physical_type, "int32") or std.mem.eql(u8, chunk.physical_type, "int64");
        if ((!is_decimal and bytes) or (!bytes and !integers)) return true;
        const low: i128 = if (bytes) decimal.signedBigEndian(min) catch return true else metricInteger(min) orelse return true;
        const high: i128 = if (bytes) decimal.signedBigEndian(max) catch return true else metricInteger(max) orelse return true;
        if (low > high) return true;
        if (is_decimal) {
            decimal.validateCoefficient(low, chunk.decimal_precision, scale) catch return true;
            decimal.validateCoefficient(high, chunk.decimal_precision, scale) catch return true;
        }
        const bound = predicate.value.decimal;
        // A declared NUMERIC scale may round physical values. Only use raw
        // extrema when every value remains exact under the declared scale.
        if (bound.max_physical_scale) |limit| if (scale > limit) return true;
        return orderMayMatch(decimal.order(low, scale, bound.coefficient, bound.scale), decimal.order(high, scale, bound.coefficient, bound.scale), predicate.op);
    }
    if (predicate.value == .timestamp) {
        if (!std.mem.eql(u8, chunk.physical_type, "int64")) return true;
        const multiplier: i128 = if (std.mem.eql(u8, chunk.logical_type, "timestamp_millis")) 1000000 else if (std.mem.eql(u8, chunk.logical_type, "timestamp_micros")) 1000 else if (std.mem.eql(u8, chunk.logical_type, "timestamp_nanos")) 1 else return true;
        const low: i128 = metricInteger(min) orelse return true;
        const high: i128 = metricInteger(max) orelse return true;
        if (low > high) return true;
        return rangeMayMatch(i128, low * multiplier, high * multiplier, predicate.value.timestamp, predicate.op);
    }
    return true;
}
pub fn groupMayMatch(group: external.RowGroup, predicates: []const Predicate) bool {
    for (predicates) |predicate| for (group.column_chunks) |chunk| {
        if (!std.mem.eql(u8, chunk.column_id, predicate.column)) continue;
        if (predicate.value == .number) {
            if (chunk.logical_type.len == 0 and (std.mem.eql(u8, chunk.physical_type, "float") or std.mem.eql(u8, chunk.physical_type, "double"))) {
                if (!floatBoundsMayMatch(chunk.stats_min_f64 orelse continue, chunk.stats_max_f64 orelse continue, predicate.value.number, predicate.op)) return false;
            }
            continue;
        }
        if (predicate.value == .decimal or predicate.value == .timestamp) {
            var low: [8]u8 = undefined;
            var high: [8]u8 = undefined;
            const min: ?[]const u8 = if (chunk.stats_min_i64) |n| blk: {
                std.mem.writeInt(i64, &low, n, .little);
                break :blk &low;
            } else chunk.stats_min_bytes;
            const max: ?[]const u8 = if (chunk.stats_max_i64) |n| blk: {
                std.mem.writeInt(i64, &high, n, .little);
                break :blk &high;
            } else chunk.stats_max_bytes;
            if (!typedBoundsMayMatch(chunk, min, max, predicate)) return false;
            continue;
        }
        // Decimal/timestamp annotations change comparison semantics relative
        // to their physical statistics. Keep those predicates residual.
        if (chunk.logical_type.len != 0 and !std.mem.eql(u8, chunk.logical_type, "string")) continue;
        const matches = switch (predicate.value) {
            .integer => |value| if (chunk.stats_min_i64) |min| if (chunk.stats_max_i64) |max| rangeMayMatch(i64, min, max, value, predicate.op) else true else true,
            .bytes => |value| if (chunk.stats_min_bytes) |min| if (chunk.stats_max_bytes) |max| rangeMayMatch([]const u8, min, max, value, predicate.op) else true else true,
            .number, .decimal, .timestamp => unreachable,
            .boolean => |value| if (chunk.stats_min_bool) |min| if (chunk.stats_max_bool) |max| rangeMayMatch(u8, @intFromBool(min), @intFromBool(max), @intFromBool(value), predicate.op) else true else true,
        };
        if (!matches) return false;
    };
    return true;
}
fn metricValue(metrics: []const external.FieldMetric, id: i32) ?[]const u8 {
    for (metrics) |metric| if (metric.field_id == id) return metric.value;
    return null;
}
fn metricInteger(bytes: []const u8) ?i64 {
    return switch (bytes.len) {
        4 => std.mem.readInt(i32, bytes[0..4], .little),
        8 => std.mem.readInt(i64, bytes[0..8], .little),
        else => null,
    };
}
pub fn icebergFileMayMatch(file: external.FileEntry, schema: []const @import("lake_schema.zig").Column, predicates: []const Predicate) bool {
    for (predicates) |predicate| {
        const column = for (schema) |candidate| {
            if (std.mem.eql(u8, candidate.name, predicate.column)) break candidate;
        } else continue;
        const id = column.field_id orelse continue;
        const min = metricValue(file.lower_bounds, id) orelse continue;
        const max = metricValue(file.upper_bounds, id) orelse continue;
        if (predicate.value == .number) {
            if (!std.mem.eql(u8, column.kind, "number")) continue;
            const low = metricFloat(min, column.iceberg_type) orelse continue;
            const high = metricFloat(max, column.iceberg_type) orelse continue;
            if (!floatBoundsMayMatch(low, high, predicate.value.number, predicate.op)) return false;
            continue;
        }
        if (predicate.value == .decimal or predicate.value == .timestamp) {
            var chunk: external.ColumnChunk = .{ .column_id = @constCast(predicate.column), .file_offset = 0, .compressed_len = 1, .physical_type = @constCast("int64") };
            const kind = column.iceberg_type;
            if (std.mem.startsWith(u8, kind, "decimal(") and std.mem.endsWith(u8, kind, ")")) {
                var parts = std.mem.splitScalar(u8, kind[8 .. kind.len - 1], ',');
                chunk.decimal_precision = std.fmt.parseInt(i32, std.mem.trim(u8, parts.next() orelse continue, " "), 10) catch continue;
                chunk.decimal_scale = std.fmt.parseInt(i32, std.mem.trim(u8, parts.next() orelse continue, " "), 10) catch continue;
                if (parts.next() != null) continue;
                chunk.logical_type = @constCast("decimal");
                chunk.physical_type = @constCast("byte_array");
            } else if (std.mem.eql(u8, kind, "timestamp") or std.mem.eql(u8, kind, "timestamptz")) chunk.logical_type = @constCast("timestamp_micros") else if (!std.mem.eql(u8, column.kind, "integer")) continue;
            if (!typedBoundsMayMatch(chunk, min, max, predicate)) return false;
            continue;
        }
        const matches = switch (predicate.value) {
            .integer => |value| blk: {
                // Timestamp and decimal bounds require their original Iceberg
                // unit/type. Unknown annotations must remain residual.
                if (!std.mem.eql(u8, column.kind, "integer")) continue;
                const low = metricInteger(min) orelse continue;
                const high = metricInteger(max) orelse continue;
                if (low > high) continue;
                break :blk rangeMayMatch(i64, low, high, value, predicate.op);
            },
            .bytes => |value| blk: {
                if (!std.mem.eql(u8, column.iceberg_type, "string") or std.mem.order(u8, min, max) == .gt) continue;
                break :blk rangeMayMatch([]const u8, min, max, value, predicate.op);
            },
            .number, .decimal, .timestamp => unreachable,
            .boolean => |value| blk: {
                if (!std.mem.eql(u8, column.kind, "boolean") or min.len != 1 or max.len != 1 or max[0] > 1 or min[0] > max[0]) continue;
                break :blk rangeMayMatch(u8, min[0], max[0], @intFromBool(value), predicate.op);
            },
        };
        if (!matches) return false;
    }
    return true;
}
pub fn fileMayMatch(file: external.FileEntry, predicates: []const Predicate) bool {
    if (file.row_groups.len == 0) return true;
    for (file.row_groups) |group| if (groupMayMatch(group, predicates)) return true;
    return false;
}

test "external lake pruning preserves exact integers and unknown annotated statistics" {
    var column: external.ColumnChunk = .{ .column_id = @constCast("n"), .file_offset = 4, .compressed_len = 8, .stats_min_i64 = 9007199254740993, .stats_max_i64 = 9007199254740993 };
    var group: external.RowGroup = .{ .ordinal = 0, .row_count = 1, .column_chunks = @as([*]external.ColumnChunk, @ptrCast(&column))[0..1] };
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "n", .op = .gt, .value = .{ .integer = 9007199254740992 } }}));
    try std.testing.expect(!groupMayMatch(group, &.{.{ .column = "n", .op = .eq, .value = .{ .integer = 9007199254740992 } }}));
    column.stats_max_i64 = null;
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "n", .op = .eq, .value = .{ .integer = 0 } }}));
    column.stats_max_i64 = 9007199254740993;
    column.logical_type = @constCast("decimal");
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "n", .op = .eq, .value = .{ .integer = 0 } }}));
    group.column_chunks = &.{};
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "n", .op = .eq, .value = .{ .integer = 0 } }}));
}

test "external lake Iceberg file bounds resolve field IDs and preserve unknown decimal encodings" {
    var min: [8]u8 = undefined;
    var max: [8]u8 = undefined;
    std.mem.writeInt(i64, &min, 9007199254740993, .little);
    std.mem.writeInt(i64, &max, 9007199254740995, .little);
    var lower = [_]external.FieldMetric{.{ .field_id = 7, .value = &min }};
    var upper = [_]external.FieldMetric{.{ .field_id = 7, .value = &max }};
    const file: external.FileEntry = .{ .file_id = @constCast("f"), .object_uri = @constCast("s3://b/f"), .etag = @constCast("v1"), .byte_len = 10, .row_count = 3, .row_groups = &.{}, .lower_bounds = &lower, .upper_bounds = &upper };
    const schema = [_]@import("lake_schema.zig").Column{.{ .name = "renamed", .kind = "integer", .required = false, .field_id = 7, .iceberg_type = "long" }};
    try std.testing.expect(!icebergFileMayMatch(file, &schema, &.{.{ .column = "renamed", .op = .eq, .value = .{ .integer = 9007199254740992 } }}));
    try std.testing.expect(icebergFileMayMatch(file, &schema, &.{.{ .column = "renamed", .op = .gte, .value = .{ .integer = 9007199254740993 } }}));
    var changed = schema;
    changed[0].field_id = 8;
    try std.testing.expect(icebergFileMayMatch(file, &changed, &.{.{ .column = "renamed", .op = .eq, .value = .{ .integer = 0 } }}));
    changed[0].field_id = 7;
    changed[0].kind = "string";
    changed[0].iceberg_type = "decimal(18,2)";
    try std.testing.expect(icebergFileMayMatch(file, &changed, &.{.{ .column = "renamed", .op = .eq, .value = .{ .bytes = "0.00" } }}));
}

/// Parquet split-block Bloom membership, XXH64's low word and eight salts.
fn splitBlockMayContain(bytes: []const u8, hash: u32) bool {
    if (bytes.len != 32) return true;
    const salts = [_]u32{ 0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31 };
    for (salts, 0..) |salt, lane| {
        const bit: u5 = @intCast((hash *% salt) >> 27);
        if (std.mem.readInt(u32, bytes[lane * 4 ..][0..4], .little) & (@as(u32, 1) << bit) == 0) return false;
    }
    return true;
}

test "external lake split block Bloom hash masks preserve inserted values" {
    var bytes: [32]u8 = @splat(0);
    const hash: u32 = @truncate(std.hash.XxHash64.hash(0, "present"));
    const salts = [_]u32{ 0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31 };
    try std.testing.expect(!splitBlockMayContain(&bytes, hash));
    for (salts, 0..) |salt, lane| {
        const bit: u5 = @intCast((hash *% salt) >> 27);
        std.mem.writeInt(u32, bytes[lane * 4 ..][0..4], @as(u32, 1) << bit, .little);
    }
    try std.testing.expect(splitBlockMayContain(&bytes, hash));
    try std.testing.expect(!splitBlockMayContain(&bytes, @truncate(std.hash.XxHash64.hash(0, "absent"))));
    bytes[0..4].* = @splat(0);
    try std.testing.expect(!splitBlockMayContain(&bytes, hash));
}

fn bloomProbeUseful(chunk: external.ColumnChunk, predicate: Predicate) bool {
    if (predicate.op != .eq or chunk.bloom_filter_offset == null or !std.mem.eql(u8, chunk.column_id, predicate.column)) return false;
    return switch (predicate.value) {
        .integer => |value| integer: {
            if (chunk.logical_type.len != 0 and !std.mem.startsWith(u8, chunk.logical_type, "int")) break :integer false;
            if (std.mem.eql(u8, chunk.physical_type, "int32")) {
                if (std.math.cast(i32, value) == null) break :integer false;
            } else if (!std.mem.eql(u8, chunk.physical_type, "int64")) break :integer false;
            break :integer !(chunk.stats_min_i64 != null and chunk.stats_max_i64 != null and chunk.stats_min_i64.? == value and chunk.stats_max_i64.? == value);
        },
        .bytes => |value| std.mem.eql(u8, chunk.physical_type, "byte_array") and
            (chunk.logical_type.len == 0 or std.mem.eql(u8, chunk.logical_type, "string")) and
            !(chunk.stats_min_bytes != null and chunk.stats_max_bytes != null and std.mem.eql(u8, chunk.stats_min_bytes.?, value) and std.mem.eql(u8, chunk.stats_max_bytes.?, value)),
        .number => |value| blk: {
            var buffer: [8]u8 = undefined;
            break :blk chunk.logical_type.len == 0 and floatBloomBytes(value, chunk.physical_type, &buffer) != null;
        },
        .boolean, .decimal, .timestamp => false,
    };
}

fn bloomGroupMayMatch(alloc: Allocator, reader: parquet.ObjectRangeReader, file: external.FileEntry, group: external.RowGroup, predicates: []const Predicate, context: Context, stats: *Stats) !bool {
    const ranges = @import("lake_range_io.zig");
    const metadata = @import("lake_parquet_metadata.zig");
    for (predicates) |predicate| {
        if (predicate.op != .eq) continue;
        for (group.column_chunks) |chunk| {
            if (!std.mem.eql(u8, predicate.column, chunk.column_id)) continue;
            if (!bloomProbeUseful(chunk, predicate)) continue;
            const offset = chunk.bloom_filter_offset orelse continue;
            var value_bytes: [8]u8 = undefined;
            const bytes: []const u8 = switch (predicate.value) {
                .integer => |value| integer: {
                    if (chunk.logical_type.len != 0 and !std.mem.startsWith(u8, chunk.logical_type, "int")) continue;
                    if (std.mem.eql(u8, chunk.physical_type, "int32")) {
                        const narrow = std.math.cast(i32, value) orelse continue;
                        std.mem.writeInt(i32, value_bytes[0..4], narrow, .little);
                        break :integer value_bytes[0..4];
                    }
                    if (!std.mem.eql(u8, chunk.physical_type, "int64")) continue;
                    std.mem.writeInt(i64, &value_bytes, value, .little);
                    break :integer &value_bytes;
                },
                .bytes => |value| text: {
                    if (!std.mem.eql(u8, chunk.physical_type, "byte_array") or
                        (chunk.logical_type.len != 0 and !std.mem.eql(u8, chunk.logical_type, "string"))) continue;
                    break :text value;
                },
                .number => |value| if (chunk.logical_type.len == 0) floatBloomBytes(value, chunk.physical_type, &value_bytes) orelse continue else continue,
                .boolean, .decimal, .timestamp => continue,
            };
            if (offset >= file.byte_len) continue;
            const available = if (chunk.bloom_filter_length) |len| @min(file.byte_len - offset, len) else file.byte_len - offset;
            const header_len: usize = @intCast(@min(available, 256));
            if (header_len == 0) continue;
            try context.ensureActive();
            const object = try ranges.objectRefForExternalFileUri(file);
            const header = try reader.readPlannedLease(alloc, .{ .object = object, .range = .{ .offset = offset, .len = header_len }, .purpose = .parquet_page_index });
            defer header.release();
            const decoded = metadata.parseBloomHeader(header.bytes) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => continue,
            } orelse continue;
            if (decoded.header_bytes > available or decoded.bitset_bytes > available - decoded.header_bytes) continue;
            const hash = std.hash.XxHash64.hash(0, bytes);
            const block: u64 = ((hash >> 32) * @as(u64, @intCast(decoded.bitset_bytes / 32))) >> 32;
            const relative: usize = @intCast(decoded.header_bytes + block * 32);
            stats.bloom_blocks_read += 1;
            // Small filters already fit in the bounded header lease. Reuse
            // those bytes instead of issuing another remote request.
            if (relative <= header.bytes.len and header.bytes.len - relative >= 32) {
                if (!splitBlockMayContain(header.bytes[relative..][0..32], @truncate(hash))) return false;
            } else {
                const probe = try reader.readPlannedLease(alloc, .{ .object = object, .range = .{ .offset = offset + relative, .len = 32 }, .purpose = .parquet_page_index });
                defer probe.release();
                if (!splitBlockMayContain(probe.bytes, @truncate(hash))) return false;
            }
        }
    }
    return true;
}

test "external lake Bloom pruning reads only metadata and one block with legacy length fallback" {
    const a = std.testing.allocator;
    const Fake = struct {
        bytes: [1024]u8 = @splat(0),
        reads: usize = 0,
        fn read(raw: *anyopaque, alloc: Allocator, _: []const u8, _: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            if (offset < 4 or offset + len > self.bytes.len) return error.TestUnexpectedResult;
            return alloc.dupe(u8, self.bytes[@intCast(offset)..][0..len]);
        }
    };
    var fake: Fake = .{};
    const header = [_]u8{ 0x15, 0x80, 0x01, 0x1c, 0x1c, 0, 0, 0x1c, 0x1c, 0, 0, 0x1c, 0x1c, 0, 0, 0 };
    @memcpy(fake.bytes[4..][0..header.len], &header);
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(i64, &encoded, 42, .little);
    const hash = std.hash.XxHash64.hash(0, &encoded);
    const block: usize = @intCast(((hash >> 32) * 2) >> 32);
    const salts = [_]u32{ 0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31 };
    for (salts, 0..) |salt, lane| {
        const bit: u5 = @intCast((@as(u32, @truncate(hash)) *% salt) >> 27);
        std.mem.writeInt(u32, fake.bytes[4 + header.len + block * 32 + lane * 4 ..][0..4], @as(u32, 1) << bit, .little);
    }
    var chunk: external.ColumnChunk = .{ .column_id = @constCast("id"), .physical_type = @constCast("int64"), .file_offset = 100, .compressed_len = 1, .bloom_filter_offset = 4, .bloom_filter_length = header.len + 64 };
    const group: external.RowGroup = .{ .ordinal = 0, .row_count = 10, .column_chunks = @as([*]external.ColumnChunk, @ptrCast(&chunk))[0..1] };
    const file: external.FileEntry = .{ .file_id = @constCast("part"), .object_uri = @constCast("s3://bucket/part"), .etag = @constCast("v1"), .byte_len = fake.bytes.len, .row_count = 10, .row_groups = &.{} };
    const reader: parquet.ObjectRangeReader = .{ .ctx = &fake, .read_range_alloc = Fake.read };
    var stats: Stats = .{};
    const present = [_]Predicate{.{ .column = "id", .op = .eq, .value = .{ .integer = 42 } }};
    const absent = [_]Predicate{.{ .column = "id", .op = .eq, .value = .{ .integer = 43 } }};
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &present, .{}, &stats));
    try std.testing.expect(!try bloomGroupMayMatch(a, reader, file, group, &absent, .{}, &stats));
    chunk.bloom_filter_length = null;
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &present, .{}, &stats));
    try std.testing.expect(!try bloomGroupMayMatch(a, reader, file, group, &absent, .{}, &stats));
    try std.testing.expectEqual(@as(usize, 4), stats.bloom_blocks_read);
    try std.testing.expectEqual(@as(usize, 4), fake.reads);
    // A larger filter reads only its header prefix and the chosen block.
    fake.bytes[6] = 0x08; // 512-byte bitset (zigzag varint 1024).
    chunk.bloom_filter_length = header.len + 512;
    const large_block: usize = @intCast(((hash >> 32) * 16) >> 32);
    try std.testing.expect(header.len + large_block * 32 >= 256);
    for (salts, 0..) |salt, lane| {
        const bit: u5 = @intCast((@as(u32, @truncate(hash)) *% salt) >> 27);
        std.mem.writeInt(u32, fake.bytes[4 + header.len + large_block * 32 + lane * 4 ..][0..4], @as(u32, 1) << bit, .little);
    }
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &present, .{}, &stats));
    try std.testing.expectEqual(@as(usize, 6), fake.reads);

    chunk.stats_min_i64 = 42;
    chunk.stats_max_i64 = 42;
    const constant_reads = fake.reads;
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &present, .{}, &stats));
    try std.testing.expectEqual(constant_reads, fake.reads);
    chunk.stats_min_i64 = null;
    chunk.stats_max_i64 = null;
    const reads = fake.reads;
    chunk.logical_type = @constCast("timestamp_nanos");
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &absent, .{}, &stats));
    try std.testing.expectEqual(reads, fake.reads);
    chunk.logical_type = @constCast("");
    fake.bytes[8] = 0x2c;
    try std.testing.expect(try bloomGroupMayMatch(a, reader, file, group, &absent, .{}, &stats));
}

test "lake SQL typed decimal and timestamp metrics prune only semantically compatible bounds" {
    var low: [16]u8 = undefined;
    var high: [16]u8 = undefined;
    std.mem.writeInt(i128, &low, -100, .big);
    std.mem.writeInt(i128, &high, 100, .big);
    const chunk: external.ColumnChunk = .{ .column_id = @constCast("v"), .file_offset = 0, .compressed_len = 16, .physical_type = @constCast("fixed_len_byte_array"), .logical_type = @constCast("decimal"), .decimal_precision = 38, .decimal_scale = 2, .stats_min_bytes = &low, .stats_max_bytes = &high };
    var chunks = [_]external.ColumnChunk{chunk};
    const group: external.RowGroup = .{ .ordinal = 0, .row_count = 2, .column_chunks = &chunks };
    try chunks[0].validate(16);
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "v", .op = .eq, .value = .{ .decimal = .{ .coefficient = -1000, .scale = 3 } } }}));
    try std.testing.expect(!groupMayMatch(group, &.{.{ .column = "v", .op = .gte, .value = .{ .decimal = .{ .coefficient = 1001, .scale = 3 } } }}));
    // Declared scale rounding can make a raw out-of-range value match.
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "v", .op = .gte, .value = .{ .decimal = .{ .coefficient = 1001, .scale = 3, .max_physical_scale = 1 } } }}));
    // The same bytes cannot prove a numeric predicate over a string column.
    chunks[0].logical_type = @constCast("string");
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "v", .op = .gte, .value = .{ .decimal = .{ .coefficient = 1001, .scale = 3 } } }}));
    chunks[0] = .{ .column_id = @constCast("v"), .file_offset = 0, .compressed_len = 16, .physical_type = @constCast("int64"), .logical_type = @constCast("timestamp_micros"), .stats_min_i64 = -1, .stats_max_i64 = 1 };
    try std.testing.expect(groupMayMatch(group, &.{.{ .column = "v", .op = .eq, .value = .{ .timestamp = -1 } }}));
    try std.testing.expect(!groupMayMatch(group, &.{.{ .column = "v", .op = .gt, .value = .{ .timestamp = 1000 } }}));
}

test "external lake floating pruning preserves REAL normalization NaNs and Bloom equivalence" {
    const rounded: f64 = @as(f32, 0.1);
    try std.testing.expect(floatBoundsMayMatch(0.1, 0.1, .{ .value = rounded, .domain = .float32 }, .eq));
    try std.testing.expect(!floatBoundsMayMatch(0.1, 0.1, .{ .value = 0.1, .domain = .float32 }, .eq));
    try std.testing.expect(!floatBoundsMayMatch(5, 10, .{ .value = 3, .domain = .float64 }, .lt));
    // NaN values are absent from Parquet extrema and compare above all finite numbers.
    try std.testing.expect(floatBoundsMayMatch(5, 10, .{ .value = 20, .domain = .float64 }, .gt));
    try std.testing.expect(floatBoundsMayMatch(5, 5, .{ .value = 5, .domain = .float64 }, .neq));
    try std.testing.expect(floatBoundsMayMatch(1e-300, 1e-300, .{ .value = 1, .domain = .float32 }, .eq));
    var buffer: [8]u8 = undefined;
    try std.testing.expect(floatBloomBytes(.{ .value = rounded, .domain = .float32 }, "double", &buffer) == null);
    try std.testing.expect(floatBloomBytes(.{ .value = -0.0, .domain = .float64 }, "double", &buffer) == null);
    try std.testing.expect(floatBloomBytes(.{ .value = rounded, .domain = .float32 }, "float", &buffer) != null);
    try std.testing.expect(floatBloomBytes(.{ .value = 0.1, .domain = .float64 }, "double", &buffer) != null);
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(u64, &lo, @bitCast(@as(f64, 5)), .little);
    std.mem.writeInt(u64, &hi, @bitCast(@as(f64, 10)), .little);
    const chunk: external.ColumnChunk = .{ .column_id = @constCast("n"), .file_offset = 0, .compressed_len = 1, .physical_type = @constCast("double"), .stats_min_f64 = 5, .stats_max_f64 = 10 };
    try std.testing.expect(!groupMayMatch(.{ .ordinal = 0, .row_count = 1, .file_offset = 0, .total_byte_len = 1, .column_chunks = @constCast(&[_]external.ColumnChunk{chunk}) }, &.{.{ .column = "n", .op = .eq, .value = .{ .number = .{ .value = 3, .domain = .float64 } } }}));
    try std.testing.expect(!floatBytesMayMatch(chunk, &lo, &hi, .{ .value = 3, .domain = .float64 }, .eq));
}
