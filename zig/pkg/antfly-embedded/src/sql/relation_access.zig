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

//! Immutable relation topology and statement-local native access preparation.
//! SQL residuals remain authoritative; materialization and row bounds are fences.
const std = @import("std");
const binding = @import("relation_binding.zig");
const catalog = @import("catalog.zig");
const scalar = @import("scalar.zig");
const access = @import("index_access.zig");
const A = std.mem.Allocator;
const Node = binding.Node;
const absent = std.math.maxInt(u32);
const visiting = absent - 1;

pub const Graph = struct {
    const Entry = struct { node: *const Node, children: []const u32 };
    entries: []const Entry,
    lookup: std.AutoHashMapUnmanaged(*const Node, u32),
    immediate: []const u32,
    scans: [64]?u32,

    /// Allocation belongs to the immutable binding region, never a reader.
    pub fn createLeaky(a: A, root: *const Node, control: access.Control) !*const Graph {
        var builder: Builder = .{ .a = a, .control = control };
        const root_index = try builder.visit(root, 0);
        const entries = try builder.entries.toOwnedSlice(a);
        const immediate = try a.alloc(u32, entries.len);
        @memset(immediate, absent);
        var scans: [64]?u32 = @splat(null);
        if (root_index != absent) {
            immediate[root_index] = root_index;
            var remaining = entries.len;
            while (remaining != 0) {
                remaining -= 1;
                try poll(control);
                const entry = entries[remaining];
                if (entry.node.operation == .scan) {
                    const scan = entry.node.operation.scan.index;
                    if (scan >= scans.len or scans[scan] != null) return error.InvalidSqlBackendResponse;
                    scans[scan] = @intCast(remaining);
                }
                for (entry.children) |child_| {
                    immediate[child_] = if (immediate[child_] == absent) @intCast(remaining) else intersect(immediate, immediate[child_], @intCast(remaining));
                }
            }
        }
        const graph = try a.create(Graph);
        graph.* = .{ .entries = entries, .lookup = builder.lookup, .immediate = immediate, .scans = scans };
        return graph;
    }

    fn intersect(immediate: []const u32, first: u32, second: u32) u32 {
        var left = first;
        var right = second;
        while (left != right) {
            if (left < right) left = immediate[left] else right = immediate[right];
        }
        return left;
    }

    fn dominates(self: Graph, ancestor: u32, node: u32) bool {
        var current = node;
        while (current < ancestor) current = self.immediate[current];
        return current == ancestor;
    }

    fn nodeIndex(self: Graph, node: *const Node) ?u32 {
        const index = self.lookup.get(node) orelse return null;
        return if (index == absent or index == visiting) null else index;
    }

    const Lineage = struct { scan: usize, column: []const u8, nullable: bool = false };

    fn lineage(self: Graph, node: *const Node, name: []const u8, skip_nullable: ?*const Node, depth: usize) error{ SqlProgramLimitExceeded, InvalidSqlBackendResponse }!?Lineage {
        if (depth >= 128) return error.SqlProgramLimitExceeded;
        // Without an explicit leakproof-expression proof, no caller predicate
        // or dynamic join filter may cross a security-barrier view.
        if (node.restrictsPushdown()) return null;
        const ordinal = columnOrdinal(node.columns, name) orelse return null;
        if (node.columns[ordinal].private_sources != 0) return null;
        const result: ?Lineage = switch (node.operation) {
            .scan => |scan| .{ .scan = scan.index, .column = scan.source_columns[ordinal] },
            .join => |join| try self.joinLineage(node, join.left, join.right, join.kind, name, skip_nullable, depth),
            .apply => |join| try self.joinLineage(node, join.left, join.right, join.kind, name, skip_nullable, depth),
            .unnest => |part| if (hasVolatile(part.arrays)) null else try self.lineage(part.source, name, skip_nullable, depth + 1),
            .query => |query| derived: {
                if (!transparent(query)) break :derived null;
                if (ordinal >= query.statement.columns.len) break :derived null;
                const projection = query.statement.columns[ordinal];
                const input = if (projection.expression == null) projection.field else input: {
                    if (ordinal >= query.binding.scalars.projections.len) break :derived null;
                    const program = query.binding.scalars.projections[ordinal] orelse break :derived null;
                    const operation = program.instructions[program.root].operation;
                    if (operation != .column) break :derived null;
                    break :input query.binding.scalars.columns[operation.column].name;
                };
                const input_ordinal = columnOrdinal(query.source.columns, input) orelse break :derived null;
                if (!sameDomain(node.columns[ordinal], query.source.columns[input_ordinal])) break :derived null;
                break :derived try self.lineage(query.source, input, skip_nullable, depth + 1);
            },
            // Explicit/shared materialization, recursion and set coercions are
            // optimizer fences. Their own producer predicates are visited below.
            else => null,
        };
        const found = result orelse return null;
        const index = self.nodeIndex(node) orelse return null;
        const scan_node = self.scans[found.scan] orelse return error.InvalidSqlBackendResponse;
        return if (self.dominates(index, scan_node)) found else null;
    }

    fn joinLineage(self: Graph, node: *const Node, left: *const Node, right: *const Node, kind: @import("ast.zig").JoinKind, name: []const u8, skip_nullable: ?*const Node, depth: usize) !?Lineage {
        const in_left = columnOrdinal(left.columns, name) != null;
        const in_right = columnOrdinal(right.columns, name) != null;
        if (in_left == in_right) return null;
        var found = (try self.lineage(if (in_left) left else right, name, skip_nullable, depth + 1)) orelse return null;
        if (skip_nullable != node and (kind == .full or (in_left and kind == .right) or (in_right and kind == .left))) found.nullable = true;
        return found;
    }

    const Builder = struct {
        a: A,
        control: access.Control,
        lookup: std.AutoHashMapUnmanaged(*const Node, u32) = .empty,
        entries: std.ArrayList(Entry) = .empty,

        fn visit(self: *@This(), node: *const Node, depth: usize) anyerror!u32 {
            if (depth >= 128) return error.SqlProgramLimitExceeded;
            try poll(self.control);
            if (self.lookup.get(node)) |known| return if (known == visiting) error.InvalidSqlBackendResponse else known;
            if (self.lookup.count() >= 8192) return error.SqlProgramLimitExceeded;
            try self.lookup.put(self.a, node, visiting);
            var children: std.ArrayList(u32) = .empty;
            switch (node.operation) {
                .query => |part| try self.child(&children, part.source, depth),
                .materialized_ref => |source| try self.child(&children, source, depth),
                .unnest => |part| try self.child(&children, part.source, depth),
                inline .join, .apply => |part| {
                    try self.child(&children, part.left, depth);
                    try self.child(&children, part.right, depth);
                },
                .set => |part| {
                    try self.child(&children, part.left, depth);
                    try self.child(&children, part.right, depth);
                },
                .recursive => |part| {
                    try self.child(&children, part.seed, depth);
                    try self.child(&children, part.step, depth);
                },
                .values => |arms| for (arms) |arm| try self.child(&children, arm, depth),
                else => {},
            }
            const index: u32 = if (node.operation == .scan or children.items.len != 0) @intCast(self.entries.items.len) else absent;
            if (index != absent) try self.entries.append(self.a, .{ .node = node, .children = try children.toOwnedSlice(self.a) });
            try self.lookup.put(self.a, node, index);
            return index;
        }
        fn child(self: *@This(), list: *std.ArrayList(u32), node: *const Node, depth: usize) !void {
            const index = try self.visit(node, depth + 1);
            if (index != absent) try list.append(self.a, index);
        }
    };
};

fn poll(control: access.Control) !void {
    if (control.checkpoint) |check| try check(control.ptr);
}
fn columnOrdinal(columns: []const binding.Column, name: []const u8) ?usize {
    for (columns, 0..) |column, index| if (std.mem.eql(u8, column.internal, name)) return index;
    return null;
}
fn sameDomain(left: anytype, right: anytype) bool {
    return left.type == right.type and access.canonicalElement(left.type, left.element_type) == access.canonicalElement(right.type, right.element_type) and scalar.NumericModifier.eql(left.numeric_modifier, right.numeric_modifier) and scalar.sameEnumDomain(left.enum_view, right.enum_view);
}
fn hasVolatile(programs: anytype) bool {
    for (programs) |optional| {
        const program = if (@typeInfo(@TypeOf(optional)) == .optional) optional orelse continue else optional;
        for (program.instructions) |instruction| if (instruction.operation == .call and instruction.operation.call.function.volatility() == .@"volatile") return true;
    }
    return false;
}
fn transparent(query: anytype) bool {
    return query.statement.limit == null and query.statement.offset == null and !query.statement.scalar_cardinality_limit and !query.statement.count_all and query.binding.aggregate == null and query.binding.window == null and
        !hasVolatile(query.binding.scalars.projections) and !hasVolatile(query.binding.scalars.orders) and
        (query.binding.scalars.predicate == null or !hasVolatile(@as([]const scalar.Program, &.{query.binding.scalars.predicate.?})));
}

fn eligibleScan(scan: catalog.StatementScan) bool {
    return access.supportsConditions(scan.table) and scan.request.search == null and scan.request.graph == null;
}

pub fn eligible(scans: []const catalog.StatementScan) bool {
    for (scans) |scan| if (eligibleScan(scan)) return true;
    return false;
}

pub fn prepareGraph(a: A, root: *const Node, scans: []const catalog.StatementScan, backend: catalog.Backend) !?*const Graph {
    if (!backend.supports_expression_access_hints or !eligible(scans)) return null;
    const Check = struct {
        fn pollBackend(raw: ?*anyopaque) !void {
            const value: *const catalog.Backend = @ptrCast(@alignCast(raw.?));
            try value.vtable.checkpoint(value.ptr);
        }
    };
    return try Graph.createLeaky(a, root, .{ .ptr = @constCast(&backend), .checkpoint = Check.pollBackend });
}

/// All facts are prepared before opening any physical cursor. No bound program
/// or shared scan is mutated, and the complete logical predicate is retained.
pub fn prepareScans(output: A, temporary: A, backend: catalog.Backend, bound: *const @import("describe.zig").BoundStatement, parameters: []const std.json.Value) ![]const catalog.StatementScan {
    return (try preparePlan(output, temporary, backend, bound, parameters)).scans;
}

/// Ephemeral access evidence. An exact filter refers only to the owned
/// invocation which bound it. Neither a plan-cache hit nor a second alias
/// can transfer this property to a different set of conditions.
pub const PreparedPlan = struct {
    scans: []const catalog.StatementScan,
    exact_filter: bool = false,

    /// Only the immutable, prepared input has this proof. A later rewrite
    /// may change conditions or interval endpoints independently.
    pub fn covers(self: PreparedPlan, scans: []const catalog.StatementScan) bool {
        return self.exact_filter and scans.len == 1 and self.scans.len == 1 and self.scans.ptr == scans.ptr;
    }
};

pub fn preparePlan(output: A, temporary: A, backend: catalog.Backend, bound: *const @import("describe.zig").BoundStatement, parameters: []const std.json.Value) !PreparedPlan {
    const relation = bound.relation orelse return error.InvalidSqlBackendResponse;
    if (!backend.supports_expression_access_hints or !eligible(relation.scans)) return .{ .scans = relation.scans };
    const Budget = @import("memory_budget.zig");
    var memory: Budget = .{ .backing = temporary, .limit = @min(4 * 1024 * 1024, if (Budget.headroom(temporary)) |available| available / 4 else 4 * 1024 * 1024) };
    var arena = std.heap.ArenaAllocator.init(memory.allocator());
    defer arena.deinit();
    var state: State = .{ .a = arena.allocator(), .backing = temporary, .backend = backend, .relation = relation, .parameters = parameters, .graph = undefined };
    const scans = state.run(output, bound) catch |err| {
        if (err == error.OutOfMemory and !state.publishing and memory.isExhausted()) return .{ .scans = relation.scans };
        return err;
    };
    return .{
        .scans = scans,
        .exact_filter = scans.len == 1 and state.exactFilter(scans[0].request),
    };
}

const State = struct {
    a: A,
    backing: A,
    backend: catalog.Backend,
    relation: *const binding.Bound,
    parameters: []const std.json.Value,
    graph: *const Graph,
    publishing: bool = false,
    exact_predicate: ?struct { conditions: usize, interval: bool } = null,
    // A single scan can be under several SELECT frames. Only the frame
    // whose entire WHERE was admitted may further narrow its reducer input.
    reduction_where: ?*const scalar.Program = null,
    conditions: [64]std.ArrayList(catalog.Condition) = @splat(.empty),
    hints: [64]std.ArrayList(@import("../storage/relational_index.zig").ExpressionEqualityHint) = @splat(.empty),
    primary_keys: [64]?[]const u8 = @splat(null),
    join_inputs: []JoinInput = &.{},
    public_key_count: usize = 0,

    // One node per (scan, public scalar column), in statement scratch. Only
    // direct INNER equalities join classes. A skipped edge leaves a broader
    // scan, with the original SQL still deciding every match.
    const max_public_keys = 256;
    const PublicKey = struct {
        parent: ?*PublicKey = null,
        size: u16 = 1,
        managed_ids: u64 = 0,
        // Nullable leaves receive bounds but never join the equality class.
        nullable_targets: u64 = 0,
        preserved: ?*PublicKey = null,
        facts: PublicFacts = .{},

        fn root(self: *PublicKey) *PublicKey {
            // Joining smaller classes to larger ones doubles the class on
            // every added level. At most eight links with 256 public keys.
            var key = self;
            while (key.parent) |next| key = next;
            return key;
        }

        fn connect(left: *PublicKey, right: *PublicKey) void {
            var first = left.root();
            var second = right.root();
            if (first == second) return;
            if (first.size < second.size) std.mem.swap(*PublicKey, &first, &second);
            second.parent = first;
            first.size += second.size;
            first.managed_ids |= second.managed_ids;
            first.nullable_targets |= second.nullable_targets;
        }
    };

    // Operands originate in public_operands_only access preparation. Keep
    // one exact fact or up to two directional bounds per equality class.
    // The original filters and joins remain in SQL, including contradictions.
    const PublicFacts = struct {
        const Comparison = struct { op: catalog.Condition.Op, value: std.json.Value };
        lower: ?Comparison = null,
        upper: ?Comparison = null,

        fn observe(self: *PublicFacts, condition: catalog.Condition) void {
            if (self.lower != null and self.lower.?.op == .eq) return;
            if (condition.operand != null) return;
            switch (condition.value) {
                .integer, .bool => {},
                .string => |text| if (text.len > 1024) return,
                else => return,
            }
            const fact: Comparison = .{ .op = condition.op, .value = condition.value };
            switch (condition.op) {
                .eq => self.* = .{ .lower = fact },
                .gt, .gte => self.lower = fact,
                .lt, .lte => self.upper = fact,
                .neq, .is_null, .is_not_null => {},
            }
        }

        fn apply(self: PublicFacts, state: *State, index: usize, column: []const u8, remaining: *usize) !void {
            const scan = state.relation.scans[index];
            if (scan.table.managed_relational == null or column.len == 0 or column[0] == '_') return;
            const conditions = &state.conditions[index];
            for ([_]?Comparison{ self.lower, self.upper }) |maybe| {
                const fact = maybe orelse continue;
                if (scan.request.conditions.len + conditions.items.len >= 256) return;
                // Do not duplicate existing predicates or send a second
                // bound in the same direction. Keep publishing bounded
                // across the entire join, independently of alias count.
                for (conditions.items) |prior| {
                    if (std.mem.eql(u8, prior.column, column) and (prior.op == .eq or prior.op == fact.op)) break;
                } else {
                    const bytes = @sizeOf(catalog.Condition) +| column.len +| if (fact.value == .string) fact.value.string.len else @as(usize, 0);
                    if (bytes > remaining.*) return;
                    remaining.* -= bytes;
                    try conditions.append(state.a, .{ .column = column, .op = fact.op, .value = fact.value });
                }
            }
        }
    };

    fn propagatePublicConditions(self: *State) !void {
        // Collect before publishing, so a condition inferred for a nullable
        // leaf can never seed an edge back to the preserved input.
        for (self.join_inputs, 0..) |*input, i| {
            if (input.public_keys.count() == 0) continue;
            try checkpoint(self);
            for (self.conditions[i].items) |condition| {
                const key = input.public_keys.get(condition.column) orelse continue;
                key.root().facts.observe(condition);
            }
        }
        var remaining: usize = catalog.Scan.max_managed_key_bytes;
        for (self.join_inputs, 0..) |*input, i| {
            if (self.relation.scans[i].table.managed_relational == null or input.public_keys.count() == 0) continue;
            try checkpoint(self);
            var it = input.public_keys.iterator();
            while (it.next()) |entry| {
                const key = entry.value_ptr.*;
                const source = if (key.preserved) |preserved| preserved.root() else key.root();
                try source.facts.apply(self, i, entry.key_ptr.*, &remaining);
            }
        }
    }

    const JoinInput = struct {
        terms: std.ArrayList(access.JoinTerm) = .empty,
        // Only explicit public terms admitted by index_access can seed an
        // edge. Never relay primary_keys, which can contain evaluated hints.
        point: ?[]const u8 = null,
        id_targets: u64 = 0,
        public_keys: std.StringHashMapUnmanaged(*PublicKey) = .empty,
        bounds: catalog.Scan.ManagedPrimaryBounds = .{},

        fn narrow(self: *JoinInput, term: access.JoinTerm) void {
            if (self.point != null) return;
            self.bounds.restrict(term.alternatives);
            if (term.op == .eq) {
                self.point = term.key;
            } else self.bounds.narrow(term.op, term.key);
        }
    };

    fn exactFilter(self: *const @This(), request: catalog.Scan) bool {
        const proof = self.exact_predicate orelse return false;
        const bounds = request.managed_primary_bounds;
        return request.primary_key == null and bounds.alternatives.len == 0 and
            proof.conditions == request.conditions.len and
            proof.interval == (bounds.lower != null or bounds.upper != null);
    }

    fn changed(self: *const @This(), index: usize) bool {
        if (self.conditions[index].items.len != 0 or self.hints[index].items.len != 0 or self.primary_keys[index] != null) return true;
        if (self.join_inputs.len == 0) return false;
        const bounds = self.join_inputs[index].bounds;
        return bounds.lower != null or bounds.upper != null;
    }

    fn checkpoint(raw: ?*anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        try self.backend.vtable.checkpoint(self.backend.ptr);
    }
    fn run(self: *@This(), output: A, bound: *const @import("describe.zig").BoundStatement) ![]const catalog.StatementScan {
        const control: access.Control = .{ .ptr = self, .checkpoint = checkpoint, .clock_values = self.backend.clock_values };
        self.graph = self.relation.access_graph orelse try Graph.createLeaky(self.a, self.relation.root, control);
        // A single aliased source needs the same public primary-key
        // interval analysis as a join. Only joins propagate terms.
        for (self.relation.scans) |scan| {
            if (scan.table.managed_relational != null) {
                self.join_inputs = try self.a.alloc(JoinInput, self.relation.scans.len);
                @memset(self.join_inputs, .{});
                break;
            }
        }
        if (bound.scalars.predicate) |*program| try self.prepareProgram(self.relation.root, null, null, program, bound.scalars.columns, .predicate);
        for (self.graph.entries, 0..) |entry, index| {
            try checkpoint(self);
            switch (entry.node.operation) {
                .query => |*query| if (query.binding.scalars.predicate) |*program| try self.prepareProgram(query.source, @intCast(index), null, program, query.binding.scalars.columns, .predicate),
                // ON predicates are pre-extension. Inner joins permit either
                // input; one-sided outer joins permit only the nonpreserved input.
                inline .join, .apply => |*join| if (join.condition) |*program| {
                    if (join.kind == .full) continue;
                    try self.prepareProgram(entry.node, @intCast(index), entry.node, program, try scalarColumns(self.a, entry.node.columns), .predicate);
                },
                else => {},
            }
        }
        try self.prepareReductionFilter(bound);
        for (self.join_inputs, 0..) |input, i| {
            if (input.terms.items.len != 0 or self.conditions[i].items.len != 0) {
                try self.prepareJoinBounds();
                break;
            }
        }
        for (self.relation.scans, 0..) |_, index| {
            if (self.changed(index)) break;
        } else return self.relation.scans;
        self.publishing = true;
        const scans = try output.dupe(catalog.StatementScan, self.relation.scans);
        for (scans, 0..) |*scan, index| {
            const conditions = self.conditions[index].items;
            const hints = self.hints[index].items;
            if (!self.changed(index)) continue;
            if (scan.request.primary_key == null) {
                if (self.primary_keys[index]) |key| {
                    scan.request.primary_key = try output.dupe(u8, key);
                } else if (self.join_inputs.len != 0) {
                    const bounds = self.join_inputs[index].bounds;
                    inline for (.{ "lower", "upper" }) |side| {
                        if (@field(bounds, side)) |endpoint| {
                            @field(scan.request.managed_primary_bounds, side) = .{ .key = try output.dupe(u8, endpoint.key), .inclusive = endpoint.inclusive };
                        }
                    }
                    if (bounds.alternatives.len != 0) {
                        // An equality class can reach every alias. Publish one
                        // immutable copy per list, never one per destination.
                        scan.request.managed_primary_bounds.alternatives = for (self.join_inputs[0..index], scans[0..index]) |prior, published| {
                            if (prior.bounds.alternatives.ptr == bounds.alternatives.ptr and published.request.managed_primary_bounds.alternatives.len != 0)
                                break published.request.managed_primary_bounds.alternatives;
                        } else copy: {
                            try checkpoint(self);
                            const keys = try output.alloc([]const u8, bounds.alternatives.len);
                            for (keys, bounds.alternatives) |*slot, key| slot.* = try output.dupe(u8, key);
                            break :copy keys;
                        };
                    }
                }
            }
            var owned_conditions: std.ArrayList(catalog.Condition) = .empty;
            try owned_conditions.appendSlice(output, scan.request.conditions);
            for (conditions) |condition| {
                if (owned_conditions.items.len == 256) break;
                var owned = condition;
                owned.value = try @import("../storage/typed_json.zig").clone(output, condition.value);
                try owned_conditions.append(output, owned);
            }
            scan.request.conditions = try owned_conditions.toOwnedSlice(output);
            var owned_hints: std.ArrayList(@import("../storage/relational_index.zig").ExpressionEqualityHint) = .empty;
            try owned_hints.appendSlice(output, scan.request.expression_equalities);
            for (hints) |hint| {
                if (owned_hints.items.len == 256) break;
                var owned = hint;
                owned.value = try @import("../storage/typed_json.zig").clone(output, hint.value);
                try owned_hints.append(output, owned);
            }
            scan.request.expression_equalities = try owned_hints.toOwnedSlice(output);
            scan.request.row_goal = null;
        }
        return scans;
    }

    // Private joins cannot send dynamic filters to another owner. A direct
    // equality with an explicit public operand can restrict a managed range
    // before capture. Never inspect build rows or forward computed values.
    fn prepareJoinBounds(self: *@This()) !void {
        // Keep a scan's own admitted _id inequalities even when the other
        // key is computed or private. Only direct public equalities below
        // can transfer these constraints to the opposite input.
        for (self.join_inputs, 0..) |input, index| {
            if (input.terms.items.len == 0) continue;
            try checkpoint(self);
            const own: Graph.Lineage = .{ .scan = index, .column = "_id" };
            self.bindJoinBounds(own, own);
        }
        if (self.relation.scans.len == 1) return;
        for (self.graph.entries, 0..) |entry, owner| {
            if (entry.node.operation != .join or entry.node.restrictsPushdown()) continue;
            const join = entry.node.operation.join;
            if (join.correlation or join.membership != null or join.condition == null) continue;
            if (join.kind == .full or join.kind == .cross) continue;
            // The preserved key may come through inner joins. joinColumn
            // checks every step of that lineage. Narrow only a nullable
            // leaf, never a subtree with its own preservation rules.
            if ((join.kind == .left and join.right.operation != .scan) or
                (join.kind == .right and join.left.operation != .scan)) continue;
            if (join.left_keys.len != join.right_keys.len) return error.InvalidSqlBackendResponse;
            for (join.left_keys, join.right_keys) |left_key, right_key| {
                try checkpoint(self);
                const left = self.joinColumn(@intCast(owner), join.left, left_key) orelse continue;
                const right = self.joinColumn(@intCast(owner), join.right, right_key) orelse continue;
                if (left.scan == right.scan) continue;
                const left_column = try self.relation.scans[left.scan].table.column(left.column);
                const right_column = try self.relation.scans[right.scan].table.column(right.column);
                if (!sameDomain(left_column, right_column)) continue;
                // No ON restriction on the nullable input can discard rows
                // from the preserved input. Leave the full residual in SQL.
                if (join.kind != .right) self.bindJoinBounds(left, right);
                if (join.kind != .left) self.bindJoinBounds(right, left);
                if (join.kind != .inner) {
                    // Children precede parents. A preserved mapping column
                    // can already have equivalent public keys in its inner
                    // subtree. Export that class in one direction only.
                    const from = if (join.kind == .left) left else right;
                    const to = if (join.kind == .left) right else left;
                    const key = (try self.publicKey(from)) orelse continue;
                    if (self.canNarrowId(to)) {
                        key.root().nullable_targets |= @as(u64, 1) << @intCast(to.scan);
                    } else if (self.relation.scans[to.scan].table.managed_relational != null) {
                        const leaf = (try self.publicKey(to)) orelse continue;
                        leaf.preserved = key;
                    }
                    continue;
                }
                // Direct primary-key edges already use the scan bitmap.
                if (self.canNarrowId(left) and self.canNarrowId(right)) continue;
                const first = (try self.publicKey(left)) orelse continue;
                const second = (try self.publicKey(right)) orelse continue;
                first.connect(second);
            }
        }
        if (self.join_inputs.len > 2 or self.public_key_count != 0) try self.propagateIdBounds();
        if (self.public_key_count != 0) try self.propagatePublicConditions();
        for (self.join_inputs, 0..) |input, i| {
            if (self.primary_keys[i] == null) self.primary_keys[i] = input.point;
        }
    }

    fn publicKey(self: *@This(), column: Graph.Lineage) !?*PublicKey {
        const keys = &self.join_inputs[column.scan].public_keys;
        if (keys.get(column.column)) |known| return known;
        if (self.public_key_count == max_public_keys) return null;
        const key = try self.a.create(PublicKey);
        key.* = .{};
        if (self.canNarrowId(column)) key.managed_ids = @as(u64, 1) << @intCast(column.scan);
        try keys.put(self.a, column.column, key);
        self.public_key_count += 1;
        return key;
    }

    fn propagateIdBounds(self: *@This()) !void {
        // A public mapping column may belong to a native or managed scan.
        // Only the managed primary keys in its class receive inferred facts.
        // A single seed suffices because those keys are mutually reachable.
        for (self.join_inputs, 0..) |*input, index| {
            if (input.public_keys.count() == 0) continue;
            try checkpoint(self);
            if (input.public_keys.get("_id")) |key| {
                const root = key.root();
                if (root.managed_ids & (@as(u64, 1) << @intCast(index)) != 0) {
                    input.id_targets |= root.managed_ids | root.nullable_targets;
                }
            }
            for (input.terms.items) |term| {
                const key = input.public_keys.get(term.column) orelse continue;
                const root = key.root();
                if (root.managed_ids != 0) {
                    self.join_inputs[@ctz(root.managed_ids)].narrow(term);
                } else {
                    // A class of mapping columns alone has no managed ID
                    // to relay this term. Never use a mapping row's own ID.
                    var targets = root.nullable_targets;
                    while (targets != 0) : (targets &= targets - 1) {
                        self.join_inputs[@ctz(targets)].narrow(term);
                    }
                }
            }
        }
        // The relation graph caps physical scans at 64. Close the _id edges
        // in a word per alias so join reordering cannot change which aliases
        // get a bound. No per-key buffers or copies of private projections.
        for (self.join_inputs, 0..) |via, index| {
            if (via.id_targets == 0) continue;
            try checkpoint(self);
            const bit = @as(u64, 1) << @intCast(index);
            for (self.join_inputs) |*input| {
                if (input.id_targets & bit != 0) input.id_targets |= via.id_targets;
            }
        }
        for (self.join_inputs, 0..) |input, index| {
            if (input.id_targets == 0) continue;
            var targets = input.id_targets & ~(@as(u64, 1) << @intCast(index));
            if (targets == 0) continue;
            try checkpoint(self);
            while (targets != 0) : (targets &= targets - 1) {
                const dest = &self.join_inputs[@ctz(targets)];
                if (dest.point != null) continue;
                dest.point = input.point;
                dest.bounds.restrict(input.bounds.alternatives);
                if (input.bounds.lower) |lower| dest.bounds.narrow(if (lower.inclusive) .gte else .gt, lower.key);
                if (input.bounds.upper) |upper| dest.bounds.narrow(if (upper.inclusive) .lte else .lt, upper.key);
            }
        }
    }

    fn joinColumn(self: *const @This(), owner: u32, node: *const Node, key: scalar.Program) ?Graph.Lineage {
        const op = key.instructions[key.root].operation;
        if (op != .column or op.column >= node.columns.len) return null;
        var source = node;
        var ordinal: usize = op.column;
        var parent = owner;
        while (true) {
            if (source.restrictsPushdown() or source.columns[ordinal].private_sources != 0) return null;
            const index = self.graph.nodeIndex(source) orelse return null;
            if (!self.graph.dominates(parent, index)) return null;
            if (source.operation == .scan) break;
            if (source.operation != .join) return null;
            const join = source.operation.join;
            if (join.kind != .inner or join.condition == null or join.correlation or join.membership != null) return null;
            // A reordered join can permute outputs. Trace the exact internal
            // identity, never the SQL basename shared by separate aliases.
            const column = source.columns[ordinal];
            const left = columnOrdinal(join.left.columns, column.internal);
            const right = columnOrdinal(join.right.columns, column.internal);
            if ((left == null) == (right == null)) return null;
            parent = index;
            source = if (left != null) join.left else join.right;
            ordinal = left orelse right.?;
            if (!sameDomain(column, source.columns[ordinal])) return null;
        }
        const scan = source.operation.scan;
        if (ordinal >= scan.source_columns.len or scan.index >= self.relation.scans.len) return null;
        const entry = self.relation.scans[scan.index];
        if (!eligibleScan(entry) or entry.table.virtual_columns_override != null) return null;
        const column = entry.table.column(scan.source_columns[ordinal]) catch return null;
        if (column.domain_view != null or column.enum_view != null or
            !sameDomain(source.columns[ordinal], column) or entry.table.isManagedPrivateColumn(column)) return null;
        if (std.mem.startsWith(u8, column.name, "_") and !std.mem.eql(u8, column.name, "_id")) return null;
        switch (column.type) {
            .string => if (access.canonicalElement(column.type, column.element_type) != .text) return null,
            .integer, .boolean => {},
            else => return null,
        }
        return .{ .scan = scan.index, .column = column.name };
    }

    fn canNarrowId(self: *const @This(), to: Graph.Lineage) bool {
        const entry = self.relation.scans[to.scan];
        if (entry.table.managed_relational == null or !std.mem.eql(u8, to.column, "_id")) return false;
        const bounds = entry.request.managed_primary_bounds;
        return entry.request.primary_key == null and bounds.alternatives.len == 0 and bounds.lower == null and bounds.upper == null;
    }

    fn bindJoinBounds(self: *@This(), from: Graph.Lineage, to: Graph.Lineage) void {
        if (!self.canNarrowId(to)) return;
        const source = &self.join_inputs[from.scan];
        const dest = &self.join_inputs[to.scan];
        const managed_source = self.relation.scans[from.scan].table.managed_relational != null;
        if (from.scan != to.scan and managed_source and std.mem.eql(u8, from.column, "_id")) {
            source.id_targets |= @as(u64, 1) << @intCast(to.scan);
        }
        for (source.terms.items) |term| {
            if (dest.point != null) return;
            if (std.mem.eql(u8, term.column, from.column)) dest.narrow(term);
        }
    }

    // A global reduction can skip rows excluded from every input. Require
    // a single consumer directly over its managed scan. A second reference
    // to the same materialized producer could still share one physical scan.
    fn prepareReductionFilter(self: *@This(), bound: *const @import("describe.zig").BoundStatement) !void {
        if (self.relation.scans.len != 1 or self.join_inputs.len != 1) return;
        const scan = self.relation.scans[0];
        if (!eligibleScan(scan) or scan.table.managed_private_projections.len == 0 or
            scan.request.conditions.len != 0 or scan.request.row_goal != null or scan.request.managed_candidates != null) return;

        var source = self.relation.root;
        if (source.restrictsPushdown()) return;
        if (source.operation == .materialized_ref) {
            source = source.operation.materialized_ref;
            if (source.restrictsPushdown() or source.operation != .query) return;
        }
        var frame = bound;
        var statement = &self.relation.statement;
        if (source.operation == .query) {
            const query = &source.operation.query;
            if (query.constant_refs.len != 0) return;
            frame = &query.binding;
            statement = &query.statement;
            source = query.source;
        }
        if (source.operation != .scan or source.operation.scan.index != 0 or source.restrictsPushdown() or
            statement.limit != null or statement.offset != null or
            statement.scalar_cardinality_limit or frame.window != null) return;
        const aggregate = frame.aggregate orelse return;
        if (aggregate.constant_count != 0) return;
        if (aggregate.input.predicate) |*where| {
            // A partial WHERE could still read private values, raise an
            // error or have effects on rows excluded by FILTER. Require
            // this invocation's exact bound predicate, including its slots.
            const admitted = self.reduction_where orelse return;
            const frame_where = if (frame.scalars.predicate) |*program| program else return;
            if (statement.predicate == null or admitted != frame_where or
                admitted.instructions.ptr != where.instructions.ptr or admitted.root != where.root or
                where.externalEffects() or !where.repeatable()) return;
            for (self.conditions[0].items) |condition| if ((try scan.table.column(condition.column)).read_type_guard) return;
        } else if (statement.predicate != null or frame.scalars.predicate != null) return;
        const guard = aggregate.commonInputFilter() orelse return;
        for (aggregate.input.projections) |optional| if (optional) |*program| {
            if (program.externalEffects() or !program.repeatable()) return;
        };
        try self.prepareProgram(source, null, null, &guard, aggregate.input.columns, .aggregate_filter);
    }

    fn prepareProgram(self: *@This(), source: *const Node, owner: ?u32, on: ?*const Node, program_: *const scalar.Program, columns: []const scalar.Column, purpose: enum { predicate, aggregate_filter }) !void {
        const lineage = try self.a.alloc(?Graph.Lineage, columns.len);
        @memset(lineage, null);
        var targets: u64 = 0;
        for (program_.required_columns) |ordinal| {
            if (ordinal >= columns.len) return error.InvalidSqlProgram;
            const found = (try self.graph.lineage(source, columns[ordinal].name, on, 0)) orelse continue;
            if (found.scan >= self.relation.scans.len) return error.InvalidSqlBackendResponse;
            const scan_node = self.graph.scans[found.scan] orelse return error.InvalidSqlBackendResponse;
            if (owner) |ancestor| if (!self.graph.dominates(ancestor, scan_node)) continue;
            if (on) |join_node| {
                const join: struct { kind: @import("ast.zig").JoinKind, left: *const Node, right: *const Node } = switch (join_node.operation) {
                    .join => |part| .{ .kind = part.kind, .left = part.left, .right = part.right },
                    .apply => |part| .{ .kind = part.kind, .left = part.left, .right = part.right },
                    else => unreachable,
                };
                const forbidden: ?*const Node = if (join.kind == .left) join.left else if (join.kind == .right) join.right else null;
                if (forbidden) |side| if (self.graph.nodeIndex(side)) |id| if (self.graph.dominates(id, scan_node)) continue;
            }
            const table = self.relation.scans[found.scan].table;
            const column = table.column(found.column) catch continue;
            if (!sameDomain(columns[ordinal], column)) continue;
            lineage[ordinal] = found;
            targets |= @as(u64, 1) << @intCast(found.scan);
        }
        for (self.relation.scans, 0..) |scan, index| {
            if (targets & (@as(u64, 1) << @intCast(index)) == 0 or !eligibleScan(scan)) continue;
            const canonical = try self.a.dupe(scalar.Column, columns);
            const nullable = try self.a.alloc(bool, columns.len);
            for (canonical, lineage, nullable) |*column, item, *flag| {
                column.name = if (item) |found| if (found.scan == index) found.column else "" else "";
                column.aliases = &.{};
                flag.* = if (item) |found| found.scan == index and found.nullable else false;
            }
            const facts = try access.prepareAccess(self.a, self.backing, scan.table, program_, canonical, self.parameters, .{
                .include_conditions = true,
                .public_operands_only = self.join_inputs.len != 0 or scan.table.managed_relational != null,
                .join_terms = if (purpose == .predicate and self.join_inputs.len != 0) &self.join_inputs[index].terms else null,
                .null_extended_columns = nullable,
                .ptr = self,
                .checkpoint = checkpoint,
                .clock_values = self.backend.clock_values,
            });
            const complete_conditions = facts.complete_public_conditions and !facts.primary_interval and
                facts.primary_key == null and facts.conditions.len <= 256 -| self.conditions[index].items.len;
            if (purpose == .aggregate_filter) {
                // Keep the SQL FILTER or CASE and the original grants intact.
                // A partial predicate cannot prune reducer inputs, confer a
                // top-K proof, or seed join bounds.
                if (!complete_conditions) return;
                for (facts.conditions) |condition| if ((try scan.table.column(condition.column)).read_type_guard) return;
                try self.conditions[index].appendSlice(self.a, facts.conditions);
                self.exact_predicate = null;
                return;
            }
            if (complete_conditions and on == null and source.operation == .scan and self.relation.scans.len == 1 and
                scan.request.conditions.len == 0 and self.conditions[index].items.len == 0)
                self.reduction_where = program_;
            if (owner == null and on == null and self.relation.scans.len == 1 and
                facts.complete_public_conditions and scan.request.conditions.len == 0 and
                self.conditions[index].items.len == 0 and self.canNarrowId(.{ .scan = index, .column = "_id" }))
            {
                self.exact_predicate = .{ .conditions = facts.conditions.len, .interval = facts.primary_interval };
            }
            if (self.primary_keys[index] == null) self.primary_keys[index] = facts.primary_key;
            for (facts.conditions) |condition| if (self.conditions[index].items.len < 256) try self.conditions[index].append(self.a, condition);
            for (facts.equalities) |hint| if (self.hints[index].items.len < 256) try self.hints[index].append(self.a, hint);
        }
    }
};

fn scalarColumns(a: A, columns: []const binding.Column) ![]const scalar.Column {
    const result = try a.alloc(scalar.Column, columns.len);
    for (columns, result) |column, *out| out.* = .{ .name = column.internal, .type = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = scalar.domainViewOf(column), .nullable = column.nullable };
    return result;
}

test "SQL relation access binds canonical predicates before capture with outer join and shared producer fences" {
    const Fixture = struct {
        table: catalog.Table,
        fn resolve(raw: *anyopaque, _: A, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return @as(*@This(), @ptrCast(@alignCast(raw))).table;
        }
        fn scan(_: *anyopaque, _: A, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedScan;
        }
        fn mutate(_: *anyopaque, _: A, _: A, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    const a = std.testing.allocator;
    var owner = std.heap.ArenaAllocator.init(a);
    defer owner.deinit();
    const owned = owner.allocator();
    var table: catalog.Table = .{ .id = 1, .physical_name = "items", .schema_version = 1, .columns = &.{
        .{ .name = "label", .path = "label", .type = .string, .element_type = .text },
        .{ .name = "tenant", .path = "tenant", .type = .integer, .element_type = .int64 },
        .{ .name = "active", .path = "active", .type = .boolean, .element_type = .boolean },
    } };
    const keys = try owned.alloc(catalog.IndexDefinition.Key, 2);
    for (keys, [_][]const u8{
        \\{"op":"lower_ascii","args":[{"op":"column","column":"label"}]}
        ,
        \\{"op":"coalesce","args":[{"op":"column","column":"label"},{"op":"literal","type":"string","value":"empty"}]}
    }) |*key_, text| {
        key_.* = .{ .column = "", .expression = try std.json.parseFromSliceLeaky(std.json.Value, owned, text, .{}), .result_type = .string, .collation = null, .direction = .asc, .nulls = .default };
        key_.identity = try key_.bindIdentity(owned, try table.expressionSchemaLeaky(owned));
    }
    const definitions = try owned.alloc(catalog.IndexDefinition, 2);
    for (definitions, keys, 0..) |*definition, _, index| definition.* = .{ .name = if (index == 0) "lower_label" else "default_label", .keys = keys[index..][0..1], .include_columns = &.{}, .where = &.{} };
    table.index_definitions = definitions;
    var fixture: Fixture = .{ .table = table };
    const backend: catalog.Backend = .{ .ptr = &fixture, .supports_expression_access_hints = true, .vtable = &.{ .resolve = Fixture.resolve, .scan = Fixture.scan, .mutate = Fixture.mutate, .checkpoint = Fixture.checkpoint } };
    const Case = struct { sql: []const u8, hints: []const usize, conditions: []const usize, primary: []const ?[]const u8 = &.{} };
    const cases = [_]Case{
        .{ .sql = "SELECT p.label FROM items p WHERE p._id='one'", .hints = &.{0}, .conditions = &.{0}, .primary = &.{"one"} },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON q._id='one'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 }, .primary = &.{ null, "one" } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON p._id='one'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p JOIN items q ON p.tenant=q.tenant WHERE p.tenant=7 AND p.active AND lower(p.label)='ready'", .hints = &.{ 1, 0 }, .conditions = &.{ 2, 0 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON true WHERE lower(q.label)='ready'", .hints = &.{ 0, 1 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON true WHERE coalesce(q.label,'empty')='empty'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON true WHERE q.label IS NULL", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON true WHERE q.label IS NOT NULL", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 1 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON coalesce(q.label,'empty')='empty'", .hints = &.{ 0, 1 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p LEFT JOIN items q ON coalesce(p.label,'empty')='empty'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p RIGHT JOIN items q ON coalesce(p.label,'empty')='empty'", .hints = &.{ 1, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p FULL JOIN items q ON coalesce(p.label,'empty')='empty'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "SELECT p.label FROM items p FULL JOIN items q ON true WHERE lower(p.label)='ready'", .hints = &.{ 1, 0 }, .conditions = &.{ 0, 0 } },
        .{ .sql = "WITH c AS MATERIALIZED (SELECT label FROM items) SELECT p.label FROM c p CROSS JOIN c q WHERE lower(p.label)='ready'", .hints = &.{0}, .conditions = &.{0} },
        .{ .sql = "WITH c AS MATERIALIZED (SELECT label FROM items WHERE lower(label)='ready') SELECT p.label FROM c p CROSS JOIN c q", .hints = &.{1}, .conditions = &.{0} },
        .{ .sql = "SELECT p.label FROM (SELECT label,tenant FROM items) p WHERE lower(p.label)='ready'", .hints = &.{1}, .conditions = &.{0} },
        .{ .sql = "SELECT p.label FROM (SELECT label FROM items LIMIT 1) p WHERE lower(p.label)='ready'", .hints = &.{0}, .conditions = &.{0} },
        .{ .sql = "SELECT p.label FROM items p WHERE p.tenant=7 OR lower(p.label)='ready'", .hints = &.{0}, .conditions = &.{0} },
        .{ .sql = "SELECT p.label FROM items p CROSS JOIN items q WHERE lower(p.label||q.label)='ready'", .hints = &.{ 0, 0 }, .conditions = &.{ 0, 0 } },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const bound = try @import("describe.zig").bind(arena.allocator(), backend, &compiled, &.{});
        const prepared = try prepareScans(arena.allocator(), a, backend, &bound, &.{});
        try std.testing.expectEqual(case.hints.len, prepared.len);
        for (prepared, case.hints, case.conditions, 0..) |scan, hints, conditions, index| {
            if (scan.request.expression_equalities.len != hints or scan.request.conditions.len != conditions) std.debug.print("relation access mismatch scan={} hints={} conditions={}: {s}\n", .{ index, scan.request.expression_equalities.len, scan.request.conditions.len, case.sql });
            try std.testing.expectEqual(hints, scan.request.expression_equalities.len);
            try std.testing.expectEqual(conditions, scan.request.conditions.len);
            const point = if (case.primary.len == 0) null else case.primary[index];
            if (point) |key| try std.testing.expectEqualStrings(key, scan.request.primary_key.?) else try std.testing.expect(scan.request.primary_key == null);
            for (scan.request.conditions) |condition| {
                try std.testing.expect(std.mem.eql(u8, condition.column, "tenant") or std.mem.eql(u8, condition.column, "active") or std.mem.eql(u8, condition.column, "label"));
            }
        }
        for (bound.relation.?.scans) |scan| {
            try std.testing.expectEqual(@as(usize, 0), scan.request.expression_equalities.len);
            try std.testing.expectEqual(@as(usize, 0), scan.request.conditions.len);
            try std.testing.expect(scan.request.primary_key == null);
        }
    }
    // Native REST schemas may leave builtin spelling implicit. Normalize the
    // same SQL domains without weakening numeric widths or modifiers.
    var implicit = table;
    const implicit_columns = try owned.dupe(catalog.Column, table.columns);
    for (implicit_columns) |*column| column.element_type = null;
    implicit.columns = implicit_columns;
    const implicit_keys = try owned.dupe(catalog.IndexDefinition.Key, keys);
    const implicit_definitions = try owned.dupe(catalog.IndexDefinition, definitions);
    for (implicit_keys, implicit_definitions, 0..) |*key_, *definition, index| {
        key_.identity = try key_.bindIdentity(owned, try implicit.expressionSchemaLeaky(owned));
        definition.keys = implicit_keys[index..][0..1];
    }
    implicit.index_definitions = implicit_definitions;
    fixture.table = implicit;
    var compiled = try @import("compiler.zig").compile(a, cases[3].sql, .{});
    defer compiled.deinit();
    const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{});
    const Faults = struct {
        fn graph(backing: A, source: *const Node) !void {
            var vtable = backing.vtable.*;
            vtable.resize = A.noResize;
            vtable.remap = A.noRemap;
            const deterministic: A = .{ .ptr = backing.ptr, .vtable = &vtable };
            var result = std.heap.ArenaAllocator.init(deterministic);
            defer result.deinit();
            const value = try Graph.createLeaky(result.allocator(), source, .{});
            const root = value.nodeIndex(source).?;
            try std.testing.expect(value.dominates(root, value.scans[0].?));
            try std.testing.expect(value.dominates(root, value.scans[1].?));
            try std.testing.expect(!value.dominates(value.scans[0].?, value.scans[1].?));
        }
        fn run(backing: A, provider: catalog.Backend, input: *const @import("describe.zig").BoundStatement) !void {
            var vtable = backing.vtable.*;
            vtable.resize = A.noResize;
            vtable.remap = A.noRemap;
            const deterministic: A = .{ .ptr = backing.ptr, .vtable = &vtable };
            var result = std.heap.ArenaAllocator.init(deterministic);
            defer result.deinit();
            const scans = try prepareScans(result.allocator(), deterministic, provider, input, &.{});
            try std.testing.expectEqual(@as(usize, 1), scans[0].request.expression_equalities.len);
            try std.testing.expectEqual(@as(usize, 2), scans[0].request.conditions.len);
        }
        fn cancel(_: *anyopaque) !void {
            return error.SqlQueryCanceled;
        }
    };
    try std.testing.checkAllAllocationFailures(a, Faults.graph, .{bound.relation.?.root});
    try std.testing.checkAllAllocationFailures(a, Faults.run, .{ backend, &bound });
    var uncached = bound;
    var uncached_relation = bound.relation.?.*;
    uncached_relation.access_graph = null;
    uncached.relation = &uncached_relation;
    try std.testing.checkAllAllocationFailures(a, Faults.run, .{ backend, &uncached });
    var canceled = backend;
    var callbacks = backend.vtable.*;
    callbacks.checkpoint = Faults.cancel;
    canceled.vtable = &callbacks;
    try std.testing.expectError(error.SqlQueryCanceled, prepareScans(owned, a, canceled, &bound, &.{}));
    var tiny: @import("memory_budget.zig") = .{ .backing = a, .limit = 256 };
    var no_output = std.heap.FixedBufferAllocator.init(&.{});
    const declined = try prepareScans(no_output.allocator(), tiny.allocator(), backend, &bound, &.{});
    try std.testing.expect(declined.ptr == bound.relation.?.scans.ptr);
    try std.testing.expect(!tiny.isExhausted());
    try std.testing.expectEqual(@as(usize, 0), tiny.live);
}

fn managedJoinBackend(context: *anyopaque) catalog.Backend {
    const Fixture = struct {
        fn resolve(_: *anyopaque, _: A, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            if (std.mem.eql(u8, name.table, "scores")) return .{
                .id = 2,
                .physical_name = name.table,
                .schema_version = 1,
                .columns = &.{
                    .{ .name = "item", .path = "item", .type = .string },
                    .{ .name = "other_item", .path = "other_item", .type = .string },
                    .{ .name = "score", .path = "score", .type = .integer, .nullable = false },
                    .{ .name = "enabled", .path = "enabled", .type = .boolean, .nullable = false },
                },
            };
            return .{
                .id = 1,
                .physical_name = name.table,
                .schema_version = 1,
                .storage_mode = .document,
                .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
                .requires_join_equality = std.mem.eql(u8, name.table, "bounded_records"),
                // Simulate a typed private field. Planning must honor policy
                // independently of the SQL type and projected name list.
                .managed_private_columns = &.{ "notes", "balance", "private_tag" },
                .managed_private_projections = &.{"notes"},
                .columns = &.{
                    .{ .name = "visits", .path = "visits", .type = .integer, .nullable = false },
                    .{ .name = "balance", .path = "balance", .type = .integer, .nullable = false },
                    .{ .name = "private_tag", .path = "private_tag", .type = .string, .nullable = false },
                    .{ .name = "notes", .path = "notes", .type = .bytea, .nullable = false },
                    .{ .name = "public_ref", .path = "public_ref", .type = .string, .nullable = false },
                    .{ .name = "active", .path = "active", .type = .boolean, .nullable = false },
                },
            };
        }
        fn scan(_: *anyopaque, _: A, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedScan;
        }
        fn mutate(_: *anyopaque, _: A, _: A, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    return .{ .ptr = context, .supports_expression_access_hints = true, .vtable = &.{ .resolve = Fixture.resolve, .scan = Fixture.scan, .mutate = Fixture.mutate, .checkpoint = Fixture.checkpoint } };
}

test "SQL relation access detects hidden producers before choosing a managed read path" {
    const compiler = @import("compiler.zig");
    const Case = struct { sql: []const u8, structured: bool = true };
    for ([_]Case{
        .{ .sql = "SELECT visits FROM reports WHERE visits > 0", .structured = false },
        .{ .sql = "SELECT octet_length(r.notes) FROM reports r", .structured = false },
        .{ .sql = "SELECT row_number() OVER (PARTITION BY balance ORDER BY visits) FROM reports" },
        .{ .sql = "SELECT visits FROM reports ORDER BY dense_rank() OVER (ORDER BY balance)" },
        .{ .sql = "SELECT visits FROM reports WINDOW w AS (ORDER BY balance)" },
        .{ .sql = "SELECT CASE WHEN visits > 0 THEN (SELECT max(balance) FROM reports) ELSE 0 END FROM reports" },
        .{ .sql = "SELECT visits FROM reports WHERE visits IN (SELECT balance FROM reports)" },
        .{ .sql = "SELECT visits FROM reports WHERE EXISTS (SELECT 1 FROM reports WHERE balance > 0)" },
        .{ .sql = "SELECT q.visits FROM (SELECT visits FROM reports) q" },
        .{ .sql = "WITH q AS (SELECT visits FROM reports) SELECT visits FROM q" },
        .{ .sql = "SELECT visits FROM reports UNION ALL SELECT balance FROM reports" },
        .{ .sql = "SELECT a.visits FROM reports a JOIN reports b USING (balance)" },
        .{ .sql = "VALUES (1), (2)" },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var compiled = try compiler.compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.structured, binding.requiresStructuredRead(compiled.statement.select));
    }
}

test "SQL relation access authorizes each alias before projecting live managed fields" {
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");
    const Fixture = struct {
        grants: u64 = 3,
        paths: []const []const u8 = &.{ "notes", "amount" },
        seen: [4]u64 = @splat(0),
        calls: usize = 0,
        revoked: bool = false,

        fn resolve(raw: *anyopaque, _: A, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const restricted = std.mem.eql(u8, name.table, "restricted_reports");
            const scoped = std.mem.eql(u8, name.table, "records");
            const namespace = name.namespace orelse "research";
            const archived = scoped and std.mem.eql(u8, namespace, "archive");
            return .{
                .id = if (restricted) 2 else if (archived) 3 else if (scoped) 4 else 1,
                .scope = if (scoped) .{ .database = "medical", .namespace = namespace, .name = name.table, .revision = 9 } else null,
                .physical_name = if (archived) "archive.records" else name.table,
                .schema_version = 1,
                .managed_relational = .{ .policy_id = @splat(1), .generation = 3, .catalog_epoch = 5 },
                .managed_private_columns = self.paths,
                .managed_read_pending = true,
                .requires_join_equality = true,
                .managed_read_grants = if (restricted) self.grants & 1 else self.grants,
                .columns = &.{
                    .{ .name = "visits", .path = "visits", .type = .integer },
                    .{ .name = "balance", .path = "amount", .type = .integer },
                    .{ .name = "notes", .path = "notes", .type = .bytea },
                },
            };
        }

        fn authorize(raw: *anyopaque, _: A, table: *const catalog.Table) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try table.requireManagedAdmission();
            try std.testing.expectEqual(5, table.managed_relational.?.catalog_epoch);
            try std.testing.expectEqual(3, table.columns.len);
            if (self.revoked) return error.CatalogGenerationChanged;
            var mask: u64 = 0;
            for (table.managed_private_projections) |path| {
                if (std.mem.eql(u8, "notes", path)) {
                    try std.testing.expectEqual(0, mask);
                    mask = 1;
                } else {
                    try std.testing.expectEqualStrings("amount", path);
                    try std.testing.expect(mask < 2);
                    mask |= 2;
                }
            }
            if (self.calls == self.seen.len) return error.UnexpectedAuthorization;
            self.seen[self.calls] = mask;
            self.calls += 1;
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    var backend = managedJoinBackend(&fixture);
    var methods = backend.vtable.*;
    methods.resolve = Fixture.resolve;
    backend.vtable = &methods;
    backend.managed_read_authorizer = .{ .ptr = &fixture, .authorize = Fixture.authorize };
    const Case = struct {
        sql: []const u8,
        grants: []const u64,
        pruned: bool = false,
        first_scan_fields: ?[]const []const u8 = null,
        last_scan_fields: ?[]const []const u8 = null,
        set_reads_notes: ?bool = null,
        distinct_path: ?[]const u8 = null,
        public_star: bool = false,
        storage_order: ?[]const []const u8 = null,
    };
    for ([_]Case{
        .{ .sql = "SELECT * FROM reports", .grants = &.{0}, .public_star = true },
        .{ .sql = "SELECT * FROM reports WHERE octet_length(notes) > 0 ORDER BY balance", .grants = &.{3}, .public_star = true },
        .{ .sql = "COPY reports TO STDOUT", .grants = &.{0}, .public_star = true },
        .{ .sql = "COPY reports (notes) TO STDOUT", .grants = &.{1} },
        .{ .sql = "SELECT visits AS balance FROM reports ORDER BY balance", .grants = &.{0}, .storage_order = &.{"visits"} },
        .{ .sql = "SELECT visits FROM reports WHERE balance > 0", .grants = &.{2} },
        .{ .sql = "SELECT CASE WHEN balance > 0 THEN octet_length(notes) ELSE 0 END FROM reports", .grants = &.{3} },
        .{ .sql = "SELECT visits FROM reports ORDER BY balance", .grants = &.{2}, .storage_order = &.{} },
        .{ .sql = "SELECT balance AS visits FROM reports ORDER BY visits", .grants = &.{2}, .storage_order = &.{} },
        .{ .sql = "SELECT visits,balance FROM reports ORDER BY 1,2 LIMIT 1", .grants = &.{2}, .storage_order = &.{} },
        .{ .sql = "SELECT visits,balance FROM reports ORDER BY 1 LIMIT 1", .grants = &.{2}, .storage_order = &.{"visits"} },
        .{ .sql = "SELECT DISTINCT ON (balance) visits FROM reports ORDER BY balance", .grants = &.{2} },
        .{ .sql = "SELECT DISTINCT * FROM reports", .grants = &.{0}, .public_star = true },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT notes FROM reports) d", .grants = &.{1}, .distinct_path = "notes" },
        .{ .sql = "SELECT d.visits FROM (SELECT DISTINCT visits,octet_length(notes) AS k FROM reports) d", .grants = &.{1}, .distinct_path = "notes" },
        .{ .sql = "WITH d AS MATERIALIZED (SELECT DISTINCT visits,balance FROM reports) SELECT visits FROM d", .grants = &.{2}, .distinct_path = "amount" },
        .{ .sql = "SELECT d.visits FROM (SELECT DISTINCT ON (balance) visits FROM reports ORDER BY balance, visits) d", .grants = &.{2}, .distinct_path = "amount" },
        .{ .sql = "SELECT sum(visits) FILTER (WHERE balance > 0) FROM reports", .grants = &.{2} },
        .{ .sql = "SELECT count(notes) FILTER (WHERE visits = 128) FROM reports", .grants = &.{1} },
        .{ .sql = "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=3) AS n FROM reports) d", .grants = &.{1} },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT count(CASE WHEN visits=3 THEN notes END) AS n FROM reports) SELECT n FROM q", .grants = &.{1} },
        .{ .sql = "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=3) AS n FROM reports WHERE visits=5) d", .grants = &.{1} },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT count(CASE WHEN visits=3 THEN notes END) AS n FROM reports WHERE visits>=2 AND balance>0) SELECT n FROM q", .grants = &.{3} },
        .{ .sql = "SELECT count(CASE WHEN visits = 128 THEN notes END) FROM reports", .grants = &.{1} },
        .{ .sql = "SELECT count(CASE WHEN balance > 0 THEN notes END) FROM reports", .grants = &.{3} },
        .{ .sql = "SELECT sum(balance) FILTER (WHERE visits = 3),count(notes) FILTER (WHERE visits = 3) FROM reports", .grants = &.{3} },
        .{ .sql = "SELECT count(*) FROM reports GROUP BY balance", .grants = &.{2} },
        .{ .sql = "SELECT q.n FROM (SELECT octet_length(notes) AS bucket,count(*) AS n FROM reports GROUP BY 1) q", .grants = &.{1} },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT balance AS bucket,count(*) AS n FROM reports GROUP BY bucket) SELECT n FROM q", .grants = &.{2} },
        .{ .sql = "SELECT row_number() OVER (ORDER BY balance) AS n FROM reports", .grants = &.{2} },
        // Keep the grant on every declaration after the window validation
        // bind. Only an active use or a staged subquery needs physical cells.
        .{ .sql = "SELECT notes FROM reports WINDOW w AS (ORDER BY balance)", .grants = &.{3}, .last_scan_fields = &.{"notes"} },
        .{ .sql = "SELECT * FROM reports WINDOW w AS (ORDER BY balance)", .grants = &.{2}, .public_star = true, .last_scan_fields = &.{"visits"} },
        .{ .sql = "SELECT r.visits FROM reports r WINDOW w AS (ORDER BY octet_length(r.notes))", .grants = &.{1}, .pruned = true },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT visits FROM reports WINDOW w AS (ORDER BY octet_length(notes))) SELECT visits FROM q", .grants = &.{1}, .pruned = true },
        .{ .sql = "SELECT row_number() OVER w FROM reports WINDOW w AS (ORDER BY balance), unused AS (ORDER BY octet_length(notes))", .grants = &.{3}, .last_scan_fields = &.{"amount"} },
        .{ .sql = "SELECT r.visits FROM reports r WINDOW w AS (PARTITION BY octet_length(r.notes) ORDER BY (SELECT max(balance) FROM reports))", .grants = &.{ 1, 2 }, .pruned = true, .last_scan_fields = &.{"amount"} },
        .{ .sql = "SELECT a.visits FROM reports a JOIN reports b USING (balance)", .grants = &.{ 2, 2 } },
        .{ .sql = "SELECT count(*) FROM reports a NATURAL JOIN reports b", .grants = &.{ 3, 3 } },
        .{ .sql = "SELECT count(*) FROM records a NATURAL JOIN archive.records b", .grants = &.{ 3, 3 } },
        .{ .sql = "SELECT l.visits FROM records l JOIN archive.records r ON l.balance=r.visits WHERE l.notes IS NOT NULL ORDER BY r.balance", .grants = &.{ 3, 2 } },
        .{ .sql = "SELECT r.visits FROM records JOIN archive.records r ON sha256(research.records.notes)=sha256(r.notes) ORDER BY r.balance", .grants = &.{ 1, 3 } },
        .{ .sql = "SELECT r.visits FROM research.records JOIN archive.records r ON sha256(medical.research.records.notes)=sha256(r.notes)", .grants = &.{ 1, 1 } },
        .{ .sql = "SELECT l.visits FROM reports l LEFT JOIN reports r ON pg_catalog.sha256(r.notes) = sha256(CASE WHEN l.balance IS NULL THEN l.notes ELSE l.notes END) AND (r.balance IS NOT NULL OR l.visits=r.visits)", .grants = &.{ 3, 3 } },
        .{ .sql = "SELECT d.visits FROM (SELECT visits,notes FROM reports) d JOIN (SELECT notes AS other_note FROM reports) p ON sha256(notes) = sha256(other_note)", .grants = &.{ 1, 1 } },
        .{ .sql = "SELECT a.notes,b.visits FROM reports a JOIN reports b ON a.visits=b.visits WHERE b.balance>0", .grants = &.{ 1, 2 } },
        .{ .sql = "SELECT a.balance FROM reports a JOIN restricted_reports b ON a.visits=b.visits", .grants = &.{ 2, 0 } },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT visits,notes FROM reports) SELECT a.notes,b.visits FROM q a JOIN q b ON a.visits=b.visits", .grants = &.{1} },
        // Physical demand is the union of all references, including nested
        // materializations. Every referenced source field still needs a grant.
        .{ .sql = "WITH q AS MATERIALIZED (SELECT visits,notes FROM reports) SELECT a.visits FROM q a JOIN q b ON a.visits=b.visits", .grants = &.{1}, .pruned = true },
        .{ .sql = "WITH q AS (SELECT visits,octet_length(notes) AS size FROM reports) SELECT visits FROM q UNION ALL SELECT visits FROM q", .grants = &.{1}, .pruned = true },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT visits,notes FROM reports),d AS MATERIALIZED (SELECT visits,octet_length(notes) AS size FROM q) SELECT visits FROM d UNION ALL SELECT visits FROM q", .grants = &.{1}, .pruned = true },
        .{ .sql = "SELECT d.v FROM (VALUES(1),(2)) p(n) JOIN LATERAL (WITH q AS MATERIALIZED (SELECT visits+p.n AS v,visits,notes FROM reports) SELECT v,visits FROM q UNION ALL SELECT v,visits FROM q) d ON d.visits=p.n", .grants = &.{1}, .pruned = true },
        .{ .sql = "SELECT q.visits FROM (SELECT visits,notes FROM reports) q", .grants = &.{1}, .pruned = true },
        .{ .sql = "SELECT q.visits FROM (SELECT visits,notes FROM reports ORDER BY visits LIMIT 2) q", .grants = &.{1}, .pruned = true },
        .{ .sql = "WITH q AS (SELECT visits,octet_length(notes) AS bytes FROM reports ORDER BY 1 LIMIT 2) SELECT q.visits FROM q", .grants = &.{1}, .pruned = true },
        // Authorization follows the lexical reference even when the outer
        // aggregate and join need only public inputs from the ordered scan.
        .{ .sql = "SELECT sum(c.visits), count(*) FROM (SELECT visits,octet_length(notes)/(visits-3) AS unused FROM reports WHERE visits>=3 ORDER BY visits) q JOIN reports c ON q.visits=c.visits", .grants = &.{ 1, 0 }, .pruned = true },
        // Both arms require the grant. Only set operations that compare the
        // hidden column actually need its plaintext from either reader.
        .{ .sql = "SELECT q.n FROM (SELECT visits AS n,octet_length(notes)/(visits-3) AS unused FROM reports UNION ALL SELECT visits AS other,octet_length(notes)/(visits-3) AS unneeded FROM reports) q", .grants = &.{ 1, 1 }, .set_reads_notes = false },
        .{ .sql = "SELECT q.n FROM (SELECT visits AS n,octet_length(notes) AS unused FROM reports UNION SELECT visits AS other,octet_length(notes)+1 AS unneeded FROM reports) q", .grants = &.{ 1, 1 }, .set_reads_notes = true },
        .{ .sql = "SELECT q.n FROM (SELECT visits AS n,octet_length(notes) AS unused FROM reports INTERSECT ALL SELECT visits AS other,octet_length(notes)+1 AS unneeded FROM reports) q", .grants = &.{ 1, 1 }, .set_reads_notes = true },
        .{ .sql = "SELECT q.n FROM (SELECT visits AS n,octet_length(notes) AS unused FROM reports EXCEPT ALL SELECT visits AS other,octet_length(notes)+1 AS unneeded FROM reports) q", .grants = &.{ 1, 1 }, .set_reads_notes = true },
        // The two consumers of one materialized input retain its private
        // requirement once. Dropping the grant still rejects the whole plan.
        .{ .sql = "WITH cached AS MATERIALIZED (SELECT octet_length(notes) AS n FROM reports WHERE visits=3) SELECT sum(n),count(*) FROM (SELECT n FROM cached UNION ALL SELECT n FROM cached) d", .grants = &.{1} },
        .{ .sql = "SELECT r.visits,(SELECT max(balance) FROM reports) FROM reports r", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits,(SELECT DISTINCT s.balance FROM reports s WHERE s.visits=r.visits) FROM reports r", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits,(SELECT DISTINCT s.notes FROM reports s WHERE s.visits=r.visits) FROM reports r", .grants = &.{ 0, 1 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE r.visits = ANY (SELECT DISTINCT ON (r.notes) s.visits FROM reports s)", .grants = &.{ 1, 0 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE r.visits IN (SELECT DISTINCT s.balance FROM reports s)", .grants = &.{ 0, 2, 2 } },
        // A lateral percentile's fraction can be the only live use of the
        // protected outer field. Removing the reducer removes decryption
        // demand, but does not waive the grant for its lexical reference.
        .{
            .sql = "SELECT r.visits,(SELECT percentile_disc(CASE WHEN r.notes IS NULL THEN 0.0 ELSE 1.0 END) WITHIN GROUP (ORDER BY s.visits) FROM reports s) FROM reports r",
            .grants = &.{ 1, 0 },
            .first_scan_fields = &.{ "visits", "notes" },
            .last_scan_fields = &.{"visits"},
        },
        .{
            .sql = "SELECT r.visits FROM reports r JOIN LATERAL (SELECT count(*) AS n,percentile_disc(CASE WHEN r.notes IS NULL THEN 0.0 ELSE 1.0 END) WITHIN GROUP (ORDER BY s.visits) AS discarded FROM reports s) q ON r.visits=q.n",
            .grants = &.{ 1, 0 },
            .pruned = true,
        },
        .{ .sql = "SELECT EXISTS(SELECT 1 FROM reports WHERE balance>0) FROM reports r", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE EXISTS (SELECT DISTINCT s.notes FROM reports s WHERE s.visits=r.visits)", .grants = &.{ 0, 1 }, .last_scan_fields = &.{"visits"} },
        .{ .sql = "SELECT q.* FROM (SELECT a.visits,EXISTS(SELECT 1 FROM reports b WHERE b.visits=a.balance) AS present FROM reports a) q", .grants = &.{ 2, 0 }, .public_star = true },
        .{ .sql = "SELECT q.* FROM (SELECT a.visits,coalesce(b.visits,0) AS matched FROM reports a LEFT JOIN reports b ON a.balance=b.visits) q", .grants = &.{ 2, 0 }, .public_star = true },
        // Scalar membership binds a distinct-value scan and a second
        // count/non-null summary. Each reads the private balance column.
        .{ .sql = "SELECT visits FROM reports WHERE visits IN (SELECT balance FROM reports)", .grants = &.{ 0, 2, 2 } },
        .{ .sql = "SELECT visits FROM reports WHERE visits NOT IN (SELECT balance FROM reports)", .grants = &.{ 0, 2, 2 } },
        // An implicit set output contains only the arm's projected column.
        // Explicit outer values keep their original grant across the Apply.
        .{ .sql = "SELECT r.visits FROM reports r WHERE r.visits IN (SELECT balance FROM reports UNION ALL SELECT 1)", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE r.visits IN (SELECT visits FROM reports EXCEPT SELECT r.balance)", .grants = &.{ 2, 0 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE EXISTS (SELECT balance FROM reports INTERSECT SELECT r.visits)", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE EXISTS (SELECT 1 FROM reports s WHERE s.visits=r.visits AND s.balance<>r.balance)", .grants = &.{ 2, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE NOT EXISTS (SELECT 1 FROM reports s WHERE s.balance>r.visits AND s.balance<r.visits+2)", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE NOT EXISTS (SELECT visits FROM reports WHERE balance=r.visits ORDER BY visits LIMIT 1 OFFSET 1)", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT r.visits FROM reports r WHERE EXISTS (SELECT count(*) FROM reports WHERE visits=r.visits HAVING max(balance)>1)", .grants = &.{ 0, 2 } },
        .{ .sql = "SELECT CASE WHEN visits>0 THEN (SELECT max(balance) FROM reports) ELSE 0 END FROM reports", .grants = &.{ 0, 2 } },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        fixture = .{};
        var compiled = try compiler.compile(a, case.sql, .{});
        defer compiled.deinit();
        const bound = try describe.bind(owned, backend, &compiled, &.{});
        try bound.requireManagedAdmission();
        try std.testing.expectEqualSlices(u64, case.grants, fixture.seen[0..fixture.calls]);
        if (case.storage_order) |expected| {
            try std.testing.expect(bound.relation == null and bound.order_keys.len != 0);
            const order = try describe.scanOrder(owned, bound, compiled.statement.select);
            try std.testing.expectEqual(expected.len, order.len);
            for (expected, order) |name, key| try std.testing.expectEqualStrings(name, key.column);
        }
        if (bound.relation) |relation| {
            var owners: usize = 0;
            for (relation.scans) |scan| {
                if (scan.table.managed_relational != null) owners += 1;
            }
            try std.testing.expectEqual(owners, fixture.calls);
        }
        if (case.public_star) {
            try std.testing.expectEqual(1, bound.columns.len);
            try std.testing.expectEqualStrings("visits", bound.columns[0].name);
            if (case.grants[0] == 0) {
                fixture = .{ .grants = 0 };
                const public = try describe.bind(owned, backend, &compiled, &.{});
                try std.testing.expectEqual(1, public.columns.len);
                try std.testing.expectEqualStrings("visits", public.columns[0].name);
                try std.testing.expect(!public.projectsManagedPlaintext());
                try std.testing.expectEqual(1, fixture.calls);
            }
        }
        if (case.pruned) {
            const scan = bound.relation.?.scans[0];
            try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
            try std.testing.expectEqualDeep(@as([]const []const u8, &.{"visits"}), scan.request.fields);
        }
        if (case.first_scan_fields) |expected| try std.testing.expectEqualDeep(expected, bound.relation.?.scans[0].request.fields);
        if (case.last_scan_fields) |expected| {
            const scans = bound.relation.?.scans;
            try std.testing.expectEqualDeep(expected, scans[scans.len - 1].request.fields);
        }
        if (case.distinct_path) |path| {
            // A private key determines multiplicity even when an outer
            // count or projection discards its value. The scan reads
            // physical paths, including amount for the SQL alias balance.
            const scans = bound.relation.?.scans;
            try std.testing.expectEqual(1, scans.len);
            try std.testing.expectEqual(@as(u64, 1), bound.projectionProtection().rows);
            for (scans[0].request.fields) |field| {
                if (std.mem.eql(u8, field, path)) break;
            } else return error.TestExpectedEqual;
        }
        if (case.set_reads_notes) |expected| {
            try std.testing.expectEqual(2, bound.relation.?.scans.len);
            // When a hidden value determines membership, the result rows
            // inherit both aliases even though the output value is public.
            const protection = bound.projectionProtection();
            try std.testing.expectEqual(@as(u64, if (expected) 3 else 0), protection.rows);
            try std.testing.expectEqual(@as(u64, if (expected) 3 else 0), protection.sources());
            for (bound.relation.?.scans) |scan| {
                try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
                var reads_visits = false;
                var reads_notes = false;
                for (scan.request.fields) |field| {
                    reads_visits = reads_visits or std.mem.eql(u8, "visits", field);
                    reads_notes = reads_notes or std.mem.eql(u8, "notes", field);
                }
                try std.testing.expect(reads_visits);
                try std.testing.expectEqual(expected, reads_notes);
            }
        }
        try @import("execution_prepare.zig").validate(owned, backend, bound);
        var required: u64 = 0;
        for (case.grants) |mask| required |= mask;
        for ([_]u64{ 1, 2 }) |revoke| if (required & revoke != 0) {
            // Removing one grant must reject the whole statement, even
            // when only its last alias references that private field.
            fixture = .{ .grants = 3 & ~revoke };
            try std.testing.expectError(error.Forbidden, describe.bind(owned, backend, &compiled, &.{}));
            try std.testing.expectEqual(0, fixture.calls);
        };
    }

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    // Resolve each operand on the real columns before admitting an equality
    // join. A constant, mixed operand, disjunction or same-side comparison
    // cannot be the witness, however many protected expressions it contains.
    for ([_][]const u8{
        "sha256(l.notes)=sha256(l.notes)",
        "l.visits=l.balance",
        "r.visits=r.balance",
        "l.balance::integer=l.visits::integer",
        "abs(l.balance)=abs(42)",
        "sha256(l.notes)=sha256(coalesce(r.notes,l.notes))",
        "sha256(l.notes)=sha256(r.notes) OR l.visits=r.visits",
    }) |condition| {
        const sql = try std.mem.concat(owned, u8, &.{ "SELECT l.visits FROM reports l JOIN reports r ON ", condition });
        errdefer std.debug.print("join witness SQL {s}\n", .{sql});
        var rejected = try compiler.compile(a, sql, .{});
        defer rejected.deinit();
        fixture = .{};
        try std.testing.expectError(error.UnsupportedSqlExecution, describe.bind(owned, backend, &rejected, &.{}));
        try std.testing.expectEqual(0, fixture.calls);
    }
    // A correlated arithmetic expression alone cannot authorize a
    // multiplying lateral join under the managed owner's equality policy.
    var lateral = try compiler.compile(a, "SELECT d.v FROM (VALUES(1),(2)) p(n) CROSS JOIN LATERAL (WITH q AS MATERIALIZED (SELECT visits+p.n AS v,notes FROM reports) SELECT v FROM q UNION ALL SELECT v FROM q) d", .{});
    defer lateral.deinit();
    fixture = .{};
    try std.testing.expectError(error.UnsupportedSqlExecution, describe.bind(owned, backend, &lateral, &.{}));
    try std.testing.expectEqual(0, fixture.calls);
    var cross = try compiler.compile(a, "SELECT a.visits FROM reports a CROSS JOIN (SELECT max(balance) AS n FROM reports) b", .{});
    defer cross.deinit();
    fixture = .{};
    try std.testing.expectError(error.UnsupportedSqlExecution, describe.bind(owned, backend, &cross, &.{}));
    try std.testing.expectEqual(0, fixture.calls);
    var ambiguous = try compiler.compile(a, "SELECT balance FROM reports a JOIN reports b ON a.visits=b.visits", .{});
    defer ambiguous.deinit();
    fixture = .{};
    try std.testing.expectError(error.AmbiguousSqlColumn, describe.bind(owned, backend, &ambiguous, &.{}));
    fixture = .{ .grants = 1 };
    try std.testing.expectError(error.Forbidden, describe.bind(owned, backend, &ambiguous, &.{}));
    var restricted = try compiler.compile(a, "SELECT balance FROM reports a JOIN reports b ON a.visits=b.visits JOIN restricted_reports c ON a.visits=c.visits", .{});
    defer restricted.deinit();
    fixture = .{};
    try std.testing.expectError(error.Forbidden, describe.bind(owned, backend, &restricted, &.{}));
    var hidden_key = try compiler.compile(a, "SELECT DISTINCT ON (balance) a.visits FROM reports a JOIN restricted_reports b ON a.visits=b.visits", .{});
    defer hidden_key.deinit();
    try std.testing.expectError(error.Forbidden, describe.bind(owned, backend, &hidden_key, &.{}));
    try std.testing.expectEqual(0, fixture.calls);
    var compiled = try compiler.compile(a, "SELECT visits FROM reports", .{});
    defer compiled.deinit();
    fixture = .{ .grants = 0 };
    const shape = try describe.bindProjectionInput(owned, backend, &compiled, &.{});
    try std.testing.expectError(error.Forbidden, shape.requireManagedAdmission());
    try std.testing.expectError(error.Forbidden, @import("execution_prepare.zig").validate(owned, backend, shape));
    try std.testing.expectEqual(0, fixture.calls);
    _ = try describe.bind(owned, backend, &compiled, &.{});
    try std.testing.expectEqual(1, fixture.calls);
    fixture = .{ .grants = 4 };
    try std.testing.expectError(error.InvalidSqlBackendResponse, describe.bind(owned, backend, &compiled, &.{}));
    fixture = .{ .paths = &.{ "notes", "notes" } };
    try std.testing.expectError(error.InvalidSqlBackendResponse, describe.bind(owned, backend, &compiled, &.{}));
    fixture = .{ .paths = &.{ "notes", "missing" } };
    try std.testing.expectError(error.InvalidSqlBackendResponse, describe.bind(owned, backend, &compiled, &.{}));
    fixture = .{ .revoked = true };
    try std.testing.expectError(error.CatalogGenerationChanged, describe.bind(owned, backend, &compiled, &.{}));
    fixture = .{};
    backend.managed_read_authorizer = null;
    try std.testing.expectError(error.Forbidden, describe.bind(owned, backend, &compiled, &.{}));
    try std.testing.expectError(error.Forbidden, binding.bindDefinition(owned, backend, compiled.statement.select));
}

test "SQL relation access keeps only live ordered projections and every private sort input" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    const Case = struct {
        order: []const u8,
        fields: []const []const u8,
        live_expression: bool = false,
        rows: u64 = 1,
    };
    for ([_]Case{
        .{ .order = "visits", .fields = &.{"visits"}, .rows = 0 },
        .{ .order = "bytes", .fields = &.{ "visits", "notes" }, .live_expression = true },
        .{ .order = "1,2", .fields = &.{ "visits", "notes" }, .live_expression = true },
        .{ .order = "balance", .fields = &.{ "visits", "balance" } },
        .{ .order = "balance+1", .fields = &.{ "visits", "balance" } },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        const sql = try std.fmt.allocPrint(owned, "SELECT q.visits FROM (SELECT visits,octet_length(notes) AS bytes,private_tag FROM records ORDER BY {s} LIMIT 2) q", .{case.order});
        errdefer std.debug.print("failed SQL {s}\n", .{sql});
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{});
        const relation = bound.relation orelse return error.ExpectedBoundRelation;
        try std.testing.expectEqual(1, relation.scans.len);
        try std.testing.expectEqualDeep(case.fields, relation.scans[0].request.fields);
        try std.testing.expectEqual(case.rows, relation.protection.rows);
        const query = relation.root.operation.query;
        try std.testing.expectEqualSlices(bool, &.{ true, case.live_expression, false }, query.output_needed.?);
        const expression = query.binding.scalars.projections[1].?;
        try std.testing.expectEqual(case.live_expression, expression.required_columns.len != 0);
        if (!case.live_expression) {
            try std.testing.expectEqual(1, expression.instructions.len);
            const operation = expression.instructions[0].operation;
            try std.testing.expect(operation == .literal and operation.literal == .null);
        }
        try @import("execution_prepare.zig").validate(owned, backend, bound);

        // A second weighted pass can narrow a scan but cannot revive a
        // dormant expression or a protected identity column.
        const Weighted = @import("weighted_relation.zig").Plan;
        const consumer: catalog.AggregateWeight = .{ .fields = &.{relation.root.columns[0].internal}, .multiplicity = .capped };
        const weighted = (try Weighted.init(owned, relation.root, &.{consumer}, &.{})) orelse return error.ExpectedWeightedPlan;
        try std.testing.expect(weighted.terminal == .window);
        const physical = weighted.terminal.window.child.physical;
        try std.testing.expectEqual(1, physical.len);
        try std.testing.expectEqual(case.fields.len, physical[0].fields.len);
        for (case.fields) |field| {
            for (physical[0].fields) |seen| {
                if (std.mem.eql(u8, field, seen)) break;
            } else return error.ExpectedManagedField;
        }
        const hidden = for (query.source.columns) |column| {
            if (std.mem.eql(u8, column.name, "private_tag")) break column.internal;
        } else return error.ExpectedManagedField;
        for ([_]catalog.AggregateWeight{
            .{ .fields = &.{hidden}, .multiplicity = .capped },
            .{ .fields = &.{}, .multiplicity = .capped, .invariants = &.{hidden} },
            .{ .fields = &.{}, .multiplicity = .capped, .summary = hidden },
            .{ .fields = &.{}, .multiplicity = .capped, .summaries = &.{.{ .field = hidden }} },
        }) |request| {
            try std.testing.expect((try Weighted.init(owned, query.source, &.{request}, &.{})) == null);
        }
    }
}

test "SQL relation access direct and nested plans share private value and selection contracts" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT visits,CASE WHEN balance>0 THEN 1 ELSE 0 END AS flag FROM records WHERE private_tag IS NOT NULL",
        "SELECT q.visits,q.flag FROM (SELECT visits,CASE WHEN balance>0 THEN 1 ELSE 0 END AS flag FROM records WHERE private_tag IS NOT NULL) q",
    }, 0..) |sql, index| {
        errdefer std.debug.print("failed SQL {s}\n", .{sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(arena.allocator(), backend, &compiled, &.{});
        const protection = bound.projectionProtection();
        try std.testing.expectEqual(index != 0, bound.relation != null);
        try std.testing.expectEqualSlices(u64, &.{ 0, 1 }, protection.outputs);
        try std.testing.expectEqual(1, protection.rows);
        const parent: @import("describe.zig").BoundStatement = .{
            .table = null,
            .action = .write,
            .columns = &.{},
            .parameter_types = &.{},
            .json_literals = .empty,
            .insert_source = &bound,
        };
        try std.testing.expect(parent.projectsManagedPlaintext());
        if (bound.relation) |relation| {
            try std.testing.expectEqualDeep(protection, relation.root.operation.query.binding.projectionProtection());
            try std.testing.expect(relation.root.operation.query.binding.projectsManagedPlaintext());
        }
    }
}

test "SQL relation access resolves protected grouping keys before authorizing aggregate consumers" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, outputs: []const u64, rows: u64 = 1 };
    for ([_]Case{
        .{
            .sql = "SELECT CASE WHEN balance>0 THEN visits ELSE 0 END AS bucket,coalesce(count(*),0) AS n FROM records GROUP BY 1",
            .outputs = &.{ 1, 1 },
        },
        .{
            .sql = "SELECT octet_length(notes) AS bucket,count(*) AS n FROM records GROUP BY bucket",
            .outputs = &.{ 1, 1 },
        },
        .{
            // Input names take precedence over aliases for GROUP BY.
            .sql = "SELECT max(balance) AS visits,count(*) AS n FROM records GROUP BY visits",
            .outputs = &.{ 1, 0 },
            .rows = 0,
        },
        .{
            .sql = "SELECT q.n FROM (SELECT octet_length(notes) AS bucket,count(*) AS n FROM records GROUP BY 1) q",
            .outputs = &.{1},
        },
        .{
            // A star excludes the private key and its aggregate, even when
            // the consumer sees only the CTE's renamed output columns.
            .sql = "WITH q AS MATERIALIZED (SELECT visits,octet_length(notes) AS bucket,count(*) AS n FROM records GROUP BY 1,2) SELECT q.* FROM q",
            .outputs = &.{0},
        },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(arena.allocator(), backend, &compiled, &.{});
        const protection = bound.projectionProtection();
        try std.testing.expectEqualSlices(u64, case.outputs, protection.outputs);
        try std.testing.expectEqual(case.rows, protection.rows);
        try std.testing.expectEqual(case.outputs.len, bound.columns.len);
    }
}

test "SQL relation access retains managed input provenance across expression and operator boundaries" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, outputs: []const u64, rows: u64 = 0 };
    for ([_]Case{
        .{
            .sql = "SELECT q.visible,q.total FROM (SELECT a.visits AS visible, CASE WHEN a.balance>0 THEN b.visits ELSE b.balance END AS total FROM records a JOIN records b ON a.visits=b.visits) q",
            .outputs = &.{ 0, 3 },
        },
        .{
            .sql = "WITH q AS MATERIALIZED (SELECT visits,octet_length(notes) AS note_len FROM records) SELECT a.visits,b.note_len FROM q a JOIN q b ON a.visits=b.visits",
            .outputs = &.{ 0, 1 },
        },
        .{
            .sql = "SELECT g.total,g.n FROM (SELECT sum(visits) FILTER (WHERE balance>0) AS total,count(*) AS n FROM records) g",
            .outputs = &.{ 1, 0 },
        },
        .{
            .sql = "SELECT g.visits,g.n FROM (SELECT visits,count(*) AS n FROM records WHERE balance>0 GROUP BY visits) g ORDER BY g.visits",
            .outputs = &.{ 0, 1 },
            .rows = 1,
        },
        .{
            .sql = "SELECT q.n FROM (SELECT visits AS n FROM records UNION ALL SELECT balance AS n FROM records) q",
            .outputs = &.{2},
        },
        .{
            .sql = "SELECT q.n FROM (SELECT visits AS n, balance AS hidden FROM records UNION ALL SELECT visits AS other, balance AS ignored FROM records WHERE private_tag IS NULL) q",
            .outputs = &.{0},
            .rows = 2,
        },
        .{
            .sql = "SELECT count(*) FROM (SELECT visits AS n, balance AS hidden FROM records EXCEPT ALL SELECT visits AS other, balance AS other_hidden FROM records) q",
            .outputs = &.{3},
            .rows = 3,
        },
        .{
            .sql = "SELECT q.n FROM (SELECT row_number() OVER (ORDER BY balance) AS n FROM records) q",
            .outputs = &.{1},
        },
        .{
            .sql = "SELECT s.score,(SELECT max(balance) FROM records) AS amount FROM scores s",
            .outputs = &.{ 0, 2 },
        },
        .{
            .sql = "SELECT s.item,EXISTS(SELECT 1 FROM records WHERE balance>0) AS present FROM scores s",
            .outputs = &.{ 0, 2 },
            .rows = 2,
        },
        .{
            .sql = "SELECT q.visits FROM (SELECT visits FROM records ORDER BY balance LIMIT 2) q",
            .outputs = &.{0},
            .rows = 1,
        },
        .{
            .sql = "SELECT a.visits,b.visits FROM records a JOIN records b ON a.balance=b.balance",
            .outputs = &.{ 0, 0 },
            .rows = 3,
        },
        .{
            // The probe can be the only protected input. The generated
            // match count is public until the outer join can replace it by NULL.
            .sql = "SELECT a.visits,EXISTS(SELECT 1 FROM records b WHERE b.visits=a.balance) FROM records a",
            .outputs = &.{ 0, 1 },
            .rows = 1,
        },
        .{
            .sql = "SELECT a.visits,(SELECT count(*) FROM records b WHERE b.visits=a.balance) FROM records a",
            .outputs = &.{ 0, 1 },
            .rows = 1,
        },
        .{
            .sql = "SELECT a.visits,b.visits FROM records a LEFT JOIN records b ON a.balance=b.balance",
            .outputs = &.{ 0, 3 },
            .rows = 3,
        },
        .{
            .sql = "SELECT a.visits,b.visits FROM records a RIGHT JOIN records b ON a.balance=b.balance",
            .outputs = &.{ 3, 0 },
            .rows = 3,
        },
        .{
            .sql = "SELECT a.visits,b.visits FROM records a FULL JOIN records b ON a.balance=b.balance",
            .outputs = &.{ 3, 3 },
            .rows = 3,
        },
        .{
            .sql = "SELECT visits,a.visits,b.visits FROM records a LEFT JOIN records b USING (visits,balance)",
            .outputs = &.{ 0, 0, 3 },
            .rows = 3,
        },
        .{
            // A public equality still exposes protected row selection
            // performed inside the optional input.
            .sql = "SELECT a.visits,b.visits IS NULL FROM records a LEFT JOIN (SELECT visits FROM records WHERE balance>0) b ON a.visits=b.visits",
            .outputs = &.{ 0, 2 },
            .rows = 2,
        },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(arena.allocator(), backend, &compiled, &.{});
        const plan = bound.relation orelse return error.ExpectedBoundRelation;
        try std.testing.expectEqualSlices(u64, case.outputs, plan.protection.outputs);
        try std.testing.expectEqual(case.rows, plan.protection.rows);
        try std.testing.expect(bound.projectsManagedPlaintext());
    }
}

test "SQL relation access narrows only a single managed aggregate input before decryption" {
    const t = std.testing;
    const a = t.allocator;
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const reduce = "count(notes) FILTER (WHERE visits=3) AS n";
    const Case = struct { sql: []const u8, narrow: bool = false };
    for ([_]Case{
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records) d", .narrow = true },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT " ++ reduce ++ " FROM records) SELECT n FROM q", .narrow = true },
        .{ .sql = "SELECT d.n FROM (SELECT count(CASE WHEN visits=3 THEN notes END) AS n FROM records) d", .narrow = true },
        .{ .sql = "SELECT d.n,d.m FROM (SELECT " ++ reduce ++ ",sum(visits) FILTER (WHERE visits=3) AS m FROM records) d", .narrow = true },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records GROUP BY active) d" },
        .{ .sql = "SELECT d.n,d.m FROM (SELECT " ++ reduce ++ ",count(*) AS m FROM records) d" },
        .{ .sql = "SELECT d.n,d.m FROM (SELECT " ++ reduce ++ ",sum(visits) FILTER (WHERE visits=4) AS m FROM records) d" },
        .{ .sql = "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=3 AND balance>0) AS n FROM records) d" },
        .{ .sql = "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=3 AND gen_random_uuid() IS NOT NULL) AS n FROM records) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE octet_length(notes)>0) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records LIMIT 1) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM (SELECT visits,notes FROM records LIMIT 1) page) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records) d JOIN scores s ON d.n=s.score" },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT " ++ reduce ++ " FROM records) SELECT l.n,r.n FROM q l JOIN q r ON l.n=r.n" },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{});
        const relation = bound.relation orelse return error.ExpectedBoundRelation;
        const plan = try preparePlan(owned, a, backend, &bound, &.{});
        try t.expect(!plan.exact_filter);
        try t.expectEqual(relation.scans.len, plan.scans.len);
        for (relation.scans, plan.scans) |original, prepared| {
            try t.expectEqual(0, original.request.conditions.len);
            try t.expectEqualDeep(original.request.fields, prepared.request.fields);
            try t.expectEqualDeep(original.table.managed_private_projections, prepared.table.managed_private_projections);
            try t.expect(prepared.request.primary_key == null);
            try t.expectEqual(@as(usize, @intFromBool(case.narrow)), prepared.request.conditions.len);
            if (case.narrow) {
                const term = prepared.request.conditions[0];
                try t.expectEqualStrings("visits", term.column);
                try t.expectEqual(catalog.Condition.Op.eq, term.op);
                try t.expectEqual(3, term.value.integer);
            }
        }
    }
}

test "SQL relation access intersects managed aggregate filters with a fully public scoped WHERE" {
    const t = std.testing;
    const a = t.allocator;
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const reduce = "count(notes) FILTER (WHERE visits=3) AS n";
    const Case = struct { sql: []const u8, narrowed: bool = false };
    for ([_]Case{
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active) d", .narrowed = true },
        .{ .sql = "WITH q AS MATERIALIZED (SELECT count(CASE WHEN visits=3 THEN notes END) AS n FROM records WHERE active) SELECT n FROM q", .narrowed = true },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active AND balance>0) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active AND visits+1>2) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active AND gen_random_uuid() IS NOT NULL) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active GROUP BY visits) d" },
        .{ .sql = "SELECT d.n FROM (SELECT " ++ reduce ++ " FROM records WHERE active LIMIT 1) d" },
        .{ .sql = "SELECT d.n,d.m FROM (SELECT " ++ reduce ++ ",count(*) AS m FROM records WHERE active) d" },
        .{ .sql = "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=3 AND balance>0) AS n FROM records WHERE active) d" },
    }) |case| {
        errdefer std.debug.print("failed SQL {s}\n", .{case.sql});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{});
        const original = bound.relation.?.scans[0];
        const plan = try preparePlan(owned, a, backend, &bound, &.{});
        try t.expect(!plan.exact_filter);
        try t.expectEqual(1, plan.scans.len);
        const scan = plan.scans[0];
        try t.expectEqual(0, original.request.conditions.len);
        try t.expectEqualDeep(original.request.fields, scan.request.fields);
        try t.expectEqualDeep(original.table.managed_private_projections, scan.table.managed_private_projections);
        try t.expect(scan.request.row_goal == null and scan.request.managed_candidates == null);
        const terms = scan.request.conditions;
        try t.expectEqual(@as(usize, if (case.narrowed) 2 else 1), terms.len);
        try t.expectEqualStrings("active", terms[0].column);
        try t.expectEqual(.eq, terms[0].op);
        try t.expect(terms[0].value.bool);
        if (case.narrowed) {
            try t.expectEqualStrings("visits", terms[1].column);
            try t.expectEqual(.eq, terms[1].op);
            try t.expectEqual(3, terms[1].value.integer);
        }
    }
}

test "SQL relation access binds managed aggregate filters to each parameter frame" {
    const t = std.testing;
    const a = t.allocator;
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var compiled = try @import("compiler.zig").compile(a, "SELECT d.n FROM (SELECT count(notes) FILTER (WHERE visits=$1) AS n FROM records) d", .{});
    defer compiled.deinit();
    var previous: ?[]const catalog.Condition = null;
    for ([_]i64{ 3, 8 }) |visits| {
        const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{.integer});
        const invocation = bound.parameter_invocation.?;
        try invocation.prepareJson(a, &.{.{ .integer = visits }}, .{});
        defer invocation.deinitFrame();
        const scans = try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        try t.expectEqual(0, bound.relation.?.scans[0].request.conditions.len);
        try t.expectEqual(1, scans[0].request.conditions.len);
        const term = scans[0].request.conditions[0];
        try t.expectEqualStrings("visits", term.column);
        try t.expectEqual(visits, term.value.integer);
        if (previous) |first| try t.expectEqual(3, first[0].value.integer);
        previous = scans[0].request.conditions;
    }
}

test "SQL relation access filters managed joins before decryption and preserves per-alias grants" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var compiled = try @import("compiler.zig").compile(a,
        \\SELECT s.item, m.notes FROM scores s LEFT JOIN records m
        \\ON s.item=m._id AND m._id=$1 AND m.visits >= $2 AND m.balance = 42 AND m.notes IS NOT NULL
    , .{});
    defer compiled.deinit();
    const long_key: [1025]u8 = @splat('x');
    for ([_][]const u8{ "first", "last", "", "\x00invalid", &long_key }, [_]i64{ 3, 8, 3, 3, 3 }) |key, minimum| {
        // Each execution of the same compiled statement owns its typed
        // parameter frame, just as it does in the runtime.
        const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{ .string, .integer });
        try std.testing.expect(bound.relation.?.root.operation.join.condition != null);
        const invocation = bound.parameter_invocation.?;
        const values = &[_]std.json.Value{ .{ .string = key }, .{ .integer = minimum } };
        if (std.mem.indexOfScalar(u8, key, 0) != null) {
            try std.testing.expectError(error.SqlUntranslatableCharacter, invocation.prepareJson(a, values, .{}));
            continue;
        }
        try invocation.prepareJson(a, values, .{});
        defer invocation.deinitFrame();
        const scans = try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        try std.testing.expect(bound.relation.?.scans[1].request.primary_key == null);
        try std.testing.expectEqual(0, bound.relation.?.scans[1].request.conditions.len);
        // Out-of-domain operands stay in SQL to avoid a point-read error.
        if (key.len == 0 or key.len > 1024) {
            try std.testing.expect(scans[1].request.primary_key == null);
        } else {
            try std.testing.expectEqualStrings(key, scans[1].request.primary_key orelse return error.MissingManagedPrimaryKey);
        }
        try std.testing.expect(scans[0].request.primary_key == null and scans[0].request.conditions.len == 0);
        const conditions = scans[1].request.conditions;
        try std.testing.expectEqual(1, conditions.len);
        try std.testing.expectEqualStrings("visits", conditions[0].column);
        try std.testing.expectEqual(catalog.Condition.Op.gte, conditions[0].op);
        try std.testing.expectEqual(minimum, conditions[0].value.integer);
        try std.testing.expectEqualStrings("notes", scans[1].table.managed_private_projections[0]);
    }

    // The ON clause cannot filter the preserved alias. A post-join IS NULL
    // cannot filter the nullable side, and no computed operand is exported.
    var aliases = try @import("compiler.zig").compile(a,
        \\SELECT l.notes FROM records l LEFT JOIN records r
        \\ON l._id=r._id AND l.visits=5 AND r.visits=7
        \\WHERE r.visits IS NULL AND l._id=lower('FIRST') AND l._version>0
    , .{});
    defer aliases.deinit();
    const self_join = try @import("describe.zig").bind(owned, backend, &aliases, &.{});
    const prepared = try prepareScans(owned, a, backend, &self_join, &.{});
    try std.testing.expect(prepared[0].request.primary_key == null and prepared[0].request.conditions.len == 0);
    try std.testing.expectEqual(1, prepared[1].request.conditions.len);
    try std.testing.expectEqual(@as(i64, 7), prepared[1].request.conditions[0].value.integer);
    for (prepared) |scan| {
        try std.testing.expectEqual(0, scan.request.expression_equalities.len);
        try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
    }

    // A prepared mixed join may use the explicit native operand as a managed
    // point. NULL and out-of-domain values keep their original SQL semantics.
    var mixed = try @import("compiler.zig").compile(a,
        \\SELECT s.item, m.notes FROM scores s LEFT JOIN records m
        \\ON s.item=m._id AND m.visits>1 WHERE s.item=$1
    , .{});
    defer mixed.deinit();
    for ([_]?[]const u8{ "first", null, "", &long_key, "other" }) |key| {
        const bound = try @import("describe.zig").bind(owned, backend, &mixed, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
        try invocation.prepareJson(a, &.{value}, .{});
        defer invocation.deinitFrame();
        const scans = try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        try std.testing.expect(bound.relation.?.scans[1].request.primary_key == null);
        try std.testing.expect(scans[0].request.primary_key == null);
        try std.testing.expectEqual(1, scans[1].request.conditions.len);
        try std.testing.expectEqualStrings("notes", scans[1].table.managed_private_projections[0]);
        const point = scans[1].request.primary_key;
        if (key != null and key.?.len > 0 and key.?.len <= 1024) {
            try std.testing.expectEqualStrings(key.?, point orelse return error.MissingManagedPrimaryKey);
        } else try std.testing.expect(point == null);
    }

    // The statement owns the range, never the prepared plan or its
    // parameter frame. NULL and out-of-domain endpoints impose no hint.
    var interval = try @import("compiler.zig").compile(a,
        \\SELECT s.item, m.notes FROM scores s LEFT JOIN records m
        \\ON s.item=m._id WHERE s.item > $1 AND $2 >= s.item
    , .{});
    defer interval.deinit();
    for ([_]?[]const u8{ "a", "c", null, &long_key }, [_][]const u8{ "b", "f", "z", "x" }) |lo, hi| {
        const bound = try @import("describe.zig").bind(owned, backend, &interval, &.{ .string, .string });
        const invocation = bound.parameter_invocation.?;
        const lower_value: std.json.Value = if (lo) |text| .{ .string = text } else .null;
        const scans = block: {
            try invocation.prepareJson(a, &.{ lower_value, .{ .string = hi } }, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expect(bound.relation.?.scans[1].request.managed_primary_bounds.upper == null);
        try std.testing.expect(scans[0].request.managed_primary_bounds.upper == null);
        try std.testing.expect(scans[1].request.primary_key == null);
        try std.testing.expectEqualStrings("notes", scans[1].table.managed_private_projections[0]);
        const bounds = scans[1].request.managed_primary_bounds;
        if (lo != null and lo.?.len <= 1024) {
            const lower = bounds.lower orelse return error.MissingManagedLowerBound;
            try std.testing.expectEqualStrings(lo.?, lower.key);
            try std.testing.expect(!lower.inclusive);
        } else try std.testing.expect(bounds.lower == null);
        const upper = bounds.upper orelse return error.MissingManagedUpperBound;
        try std.testing.expectEqualStrings(hi, upper.key);
        try std.testing.expect(upper.inclusive);
    }

    // Bounded alternatives retain exact public keys in addition to the interval.
    // A NULL alternative cannot add a match. An invalid key or computed
    // alternative disables the entire optimization, never just that item.
    var listed = try @import("compiler.zig").compile(a,
        \\SELECT s.item, digest(m.notes, 'sha256') FROM scores s LEFT JOIN records m
        \\ON s.item=m._id WHERE s.item IN ($1, $2, $3)
    , .{});
    defer listed.deinit();
    var either = try @import("compiler.zig").compile(a,
        \\SELECT s.item, digest(m.notes, 'sha256') FROM scores s LEFT JOIN records m
        \\ON s.item=m._id WHERE s.item=$1 OR $2=s.item OR s.item=$3
    , .{});
    defer either.deinit();
    // Private guards can appear on either side of the equality. Keep
    // their grants and the complete predicate, including nullable rows.
    var guarded = try @import("compiler.zig").compile(a,
        \\SELECT s.item FROM scores s LEFT JOIN records m ON s.item=m._id
        \\WHERE (s.item=$1 AND m.notes IS NOT NULL) OR (m.visits=7 AND $2=s.item)
        \\OR ((m.notes IS NULL OR m.visits>0) AND s.item=$3)
    , .{});
    defer guarded.deinit();
    const ListCase = struct { keys: [3]?[]const u8, point: ?[]const u8 = null, span: ?[2][]const u8 = null };
    for ([_]*const @TypeOf(listed){ &listed, &either, &guarded }) |statement| for ([_]ListCase{
        .{ .keys = .{ "z", "Z", "a" }, .span = .{ "Z", "z" } },
        .{ .keys = .{ "c", null, "a" }, .span = .{ "a", "c" } },
        .{ .keys = .{ "other", "other", null }, .point = "other" },
        .{ .keys = .{ "first", "second", &long_key } },
        .{ .keys = .{ "", "second", "first" } },
        .{ .keys = .{ null, null, null } },
    }) |case| {
        const bound = try @import("describe.zig").bind(owned, backend, statement, &.{ .string, .string, .string });
        const invocation = bound.parameter_invocation.?;
        var values: [3]std.json.Value = undefined;
        for (case.keys, &values) |key, *out| out.* = if (key) |text| .{ .string = text } else .null;
        const scans = block: {
            try invocation.prepareJson(a, &values, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        const original = bound.relation.?.scans[1].request;
        try std.testing.expect(original.primary_key == null and original.managed_primary_bounds.lower == null and original.managed_primary_bounds.upper == null);
        const managed = scans[1];
        try std.testing.expectEqualStrings("notes", managed.table.managed_private_projections[0]);
        try std.testing.expectEqual(0, managed.request.conditions.len);
        if (case.point) |point| {
            try std.testing.expectEqualStrings(point, managed.request.primary_key orelse return error.MissingManagedPrimaryKey);
        } else try std.testing.expect(managed.request.primary_key == null);
        const bounds = managed.request.managed_primary_bounds;
        if (case.span) |span| {
            const expected: []const []const u8 = if (case.keys[1] != null) &.{ "Z", "a", "z" } else &.{ "a", "c" };
            try std.testing.expectEqualDeep(expected, bounds.alternatives);
            const low = bounds.lower orelse return error.MissingManagedLowerBound;
            const high = bounds.upper orelse return error.MissingManagedUpperBound;
            try std.testing.expect(low.inclusive and high.inclusive);
            try std.testing.expectEqualStrings(span[0], low.key);
            try std.testing.expectEqualStrings(span[1], high.key);
        } else try std.testing.expect(bounds.lower == null and bounds.upper == null);
    };

    // Resolve each pattern from its execution frame, then release the
    // frame before inspecting the managed alias's retained request.
    const prefix_select = "SELECT s.item, m.notes FROM scores s LEFT JOIN records m ON s.item=m._id WHERE ";
    var starts = try @import("compiler.zig").compile(a, prefix_select ++ "starts_with(s.item, $1)", .{});
    defer starts.deinit();
    var pattern = try @import("compiler.zig").compile(a, prefix_select ++ "s.item LIKE $1", .{});
    defer pattern.deinit();
    var escaped = try @import("compiler.zig").compile(a, prefix_select ++ "s.item LIKE $1 ESCAPE $2", .{});
    defer escaped.deinit();
    const PrefixCase = struct {
        query: *const @TypeOf(starts),
        text: ?[]const u8,
        escape: ?[]const u8 = null,
        point: ?[]const u8 = null,
        span: ?[2][]const u8 = null,
    };
    for ([_]PrefixCase{
        .{ .query = &starts, .text = "p%", .span = .{ "p%", "p&" } },
        .{ .query = &starts, .text = "" },
        .{ .query = &starts, .text = &long_key },
        .{ .query = &pattern, .text = "org\\_%z", .span = .{ "org_", "org\x60" } },
        .{ .query = &pattern, .text = "ÿ%x", .span = .{ "ÿ", "\xc3\xc0" } },
        .{ .query = &pattern, .text = "plain", .point = "plain" },
        .{ .query = &pattern, .text = "%leading" },
        .{ .query = &pattern, .text = "bad%\\" },
        .{ .query = &pattern, .text = null },
        .{ .query = &escaped, .text = "org雪%1", .escape = "雪", .point = "org%1" },
        .{ .query = &escaped, .text = "org_x", .escape = "", .span = .{ "org", "orh" } },
        .{ .query = &escaped, .text = "org%", .escape = "!!" },
        .{ .query = &escaped, .text = "org%", .escape = null },
    }) |case| {
        const count: usize = if (case.query == &escaped) 2 else 1;
        const types = [_]?@import("ast.zig").ColumnType{ .string, .string };
        const bound = try @import("describe.zig").bind(owned, backend, case.query, types[0..count]);
        const invocation = bound.parameter_invocation.?;
        const values = [_]std.json.Value{
            if (case.text) |text| .{ .string = text } else .null,
            if (case.escape) |text| .{ .string = text } else .null,
        };
        const scans = block: {
            try invocation.prepareJson(a, values[0..count], .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        const managed = scans[1];
        try std.testing.expectEqualStrings("notes", managed.table.managed_private_projections[0]);
        try std.testing.expectEqual(0, managed.request.conditions.len);
        if (case.point) |point| {
            try std.testing.expectEqualStrings(point, managed.request.primary_key orelse return error.MissingManagedPrimaryKey);
        } else try std.testing.expect(managed.request.primary_key == null);
        const bounds = managed.request.managed_primary_bounds;
        if (case.span) |span| {
            const low = bounds.lower orelse return error.MissingManagedLowerBound;
            const high = bounds.upper orelse return error.MissingManagedUpperBound;
            try std.testing.expect(low.inclusive and !high.inclusive);
            try std.testing.expectEqualStrings(span[0], low.key);
            try std.testing.expectEqualStrings(span[1], high.key);
        } else try std.testing.expect(bounds.lower == null and bounds.upper == null);
    }

    // ON can reduce matches on the nullable side only. A strict endpoint
    // wins a tie, even when the weaker comparison was collected first.
    const RangeCase = struct { sql: []const u8, lower: [2]?[]const u8, inclusive: [2]bool = .{ true, true } };
    for ([_]RangeCase{
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l._id=r._id WHERE l._id>='b' AND r._id>'b'", .lower = .{ "b", "b" }, .inclusive = .{ false, false } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id AND r._id>'b' WHERE l._id>='a'", .lower = .{ "a", "b" }, .inclusive = .{ true, false } },
        .{ .sql = "SELECT l.notes FROM records l RIGHT JOIN records r ON l._id=r._id WHERE 'b'<=r._id", .lower = .{ "b", "b" } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id AND l._id>='b'", .lower = .{ null, null } },
        .{ .sql = "SELECT r.notes FROM records l FULL JOIN records r ON l._id=r._id AND r._id>='b'", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE l.private_tag>='a'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item>=lower('A')", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item>='a' OR m.visits=5", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item<>'a'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item IN ('a', lower('C'))", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item NOT IN ('a','z')", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s LEFT JOIN records m ON s.item=m._id AND s.item IN ('a','z')", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE l.private_tag IN ('a','z')", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l._id=r._id WHERE l._id='a' OR r._id='z'", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE l.private_tag='a' OR l.private_tag='z'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s LEFT JOIN records m ON s.item=m._id AND (s.item='a' OR s.item='z')", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item='a' OR s.item=lower('Z')", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item='a' OR s.item=7::text", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE (s.item='a' AND m.notes IS NOT NULL) OR m.visits=5", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE (s.item='a' AND m.visits=5) OR (s.other_item='z' AND m.visits=6)", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE (s.item='a' AND m.visits=5) OR (s.item=lower('Z') AND m.visits=6)", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item='a' OR ((s.item='z' OR m.visits=5) AND m.notes IS NOT NULL)", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE (l.private_tag='a' AND l.visits=1) OR (l.private_tag='z' AND l.visits=2)", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s LEFT JOIN records m ON s.item=m._id AND ((s.item='a' AND m.visits=1) OR (s.item='z' AND m.visits=2))", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s LEFT JOIN records m ON s.item=m._id AND s.item LIKE 'a%'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item ILIKE 'A%'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item ILIKE 'A%' ESCAPE '!'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item NOT LIKE 'a%'", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE starts_with(s.item, lower('A'))", .lower = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item LIKE 'a%' ESCAPE m.private_tag", .lower = .{ null, null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE l.private_tag LIKE 'a%'", .lower = .{ null, null } },
    }) |case| {
        errdefer std.debug.print("failed relation interval case {s}\n", .{case.sql});
        var query = try @import("compiler.zig").compile(a, case.sql, .{});
        defer query.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &bound, &.{});
        for (scans, case.lower, case.inclusive) |scan, key, inclusive| {
            const bounds = scan.request.managed_primary_bounds;
            try std.testing.expect(scan.request.primary_key == null and bounds.upper == null);
            if (key) |value| {
                const lower = bounds.lower orelse return error.MissingManagedLowerBound;
                try std.testing.expectEqualStrings(value, lower.key);
                try std.testing.expectEqual(inclusive, lower.inclusive);
            } else try std.testing.expect(bounds.lower == null);
        }
    }

    const Case = struct { sql: []const u8, expected: [2]?[]const u8 };
    for ([_]Case{
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON r._id=l._id WHERE r._id='a'", .expected = .{ "a", "a" } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id WHERE l._id='a'", .expected = .{ "a", "a" } },
        .{ .sql = "SELECT l.notes FROM records l RIGHT JOIN records r ON l._id=r._id WHERE r._id='b'", .expected = .{ "b", "b" } },
        .{ .sql = "SELECT l.notes FROM records l LEFT JOIN records r ON l._id=r._id AND r._id='b'", .expected = .{ null, "b" } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id AND r._id LIKE 'b'", .expected = .{ null, "b" } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON r._id=l._id WHERE l._id='a' OR 'a'::text=l._id", .expected = .{ "a", "a" } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id AND (r._id='b' OR 'b'=r._id)", .expected = .{ null, "b" } },
        .{ .sql = "SELECT r.notes FROM records l LEFT JOIN records r ON l._id=r._id AND ((r._id='b' AND r.visits=1) OR (r.notes IS NULL AND 'b'=r._id))", .expected = .{ null, "b" } },
        .{ .sql = "SELECT r.notes FROM records l FULL JOIN records r ON l._id=r._id AND l._id='a'", .expected = .{ null, null } },
        .{ .sql = "SELECT r.notes FROM records l JOIN records r ON l._id=r._id WHERE l._id='a' AND r._id='b'", .expected = .{ "a", "b" } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON lower(l._id)=r._id WHERE l._id='A'", .expected = .{ "A", null } },
        .{ .sql = "SELECT l.notes FROM records l JOIN records r ON l.private_tag=r._id WHERE l.private_tag='a'", .expected = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE split_part(s.item,'',1)='abc'", .expected = .{ null, "abc" } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item=lower('A')", .expected = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item=lower('A')::text", .expected = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id WHERE s.item=7::text", .expected = .{ null, null } },
        .{ .sql = "SELECT m.notes FROM scores s JOIN records m ON s.item=m._id OR m.visits=5 WHERE s.item='a'", .expected = .{ null, null } },
    }) |case| {
        errdefer std.debug.print("failed relation access case {s}\n", .{case.sql});
        var query = try @import("compiler.zig").compile(a, case.sql, .{});
        defer query.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &bound, &.{});
        for (scans, case.expected) |scan, expected| {
            if (expected) |value| {
                try std.testing.expectEqualStrings(value, scan.request.primary_key orelse return error.MissingManagedPrimaryKey);
            } else try std.testing.expect(scan.request.primary_key == null);
        }
    }
}

test "SQL relation access narrows managed joins from explicit public prefix functions" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();

    // The bound text and width belong to this invocation. The native
    // predicate remains local, while both managed aliases can use it.
    const chain = "SELECT l.notes, r.notes FROM scores s JOIN records l ON s.item=l._id " ++
        "LEFT JOIN records r ON l._id=r._id AND r.notes IS NOT NULL WHERE ";
    const Slice = struct {
        width: ?i64,
        text: ?[]const u8,
        point: ?[]const u8 = null,
        span: ?[2][]const u8 = null,
    };
    const long_key: [1025]u8 = @splat('x');
    for ([_][]const u8{ chain ++ "left(s.item, $1)=$2", chain ++ "$2=substr(s.item, 1, $1)" }) |sql| {
        var query = try @import("compiler.zig").compile(a, sql, .{});
        defer query.deinit();
        for ([_]Slice{
            .{ .width = 2, .text = "ab", .span = .{ "ab", "ac" } },
            .{ .width = 3, .text = "ab", .point = "ab" },
            .{ .width = 2, .text = "雪%", .span = .{ "雪%", "雪&" } },
            .{ .width = 1, .text = "ÿ", .span = .{ "ÿ", "\xc3\xc0" } },
            .{ .width = 1, .text = "ab" },
            .{ .width = 0, .text = "" },
            .{ .width = -1, .text = "ab" },
            .{ .width = null, .text = "ab" },
            .{ .width = 2, .text = null },
            .{ .width = 1025, .text = &long_key },
        }) |case| {
            const bound = try @import("describe.zig").bind(owned, backend, &query, &.{ .integer, .string });
            const invocation = bound.parameter_invocation.?;
            const scans = blk: {
                try invocation.prepareJson(a, &.{
                    if (case.width) |width| .{ .integer = width } else .null,
                    if (case.text) |text| .{ .string = text } else .null,
                }, .{});
                defer invocation.deinitFrame();
                break :blk try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
            };
            try std.testing.expectEqual(3, scans.len);
            try std.testing.expect(scans[0].request.conditions.len == 0 and scans[0].request.primary_key == null);
            for (scans[1..], bound.relation.?.scans[1..]) |scan, original| {
                try std.testing.expect(original.request.primary_key == null and original.request.managed_primary_bounds.lower == null);
                try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
                try std.testing.expectEqual(0, scan.request.conditions.len);
                if (case.point) |point| {
                    try std.testing.expectEqualStrings(point, scan.request.primary_key orelse return error.MissingManagedPrimaryKey);
                } else try std.testing.expect(scan.request.primary_key == null);
                const bounds = scan.request.managed_primary_bounds;
                if (case.span) |span| {
                    const low = bounds.lower orelse return error.MissingManagedLowerBound;
                    const high = bounds.upper orelse return error.MissingManagedUpperBound;
                    try std.testing.expect(low.inclusive and !high.inclusive);
                    try std.testing.expectEqualStrings(span[0], low.key);
                    try std.testing.expectEqualStrings(span[1], high.key);
                } else try std.testing.expect(bounds.lower == null and bounds.upper == null);
            }
        }
    }

    const mixed = "SELECT s.item, m.notes FROM scores s LEFT JOIN records m ON s.item=m._id ";
    const Case = struct {
        sql: []const u8,
        low: ?[]const u8 = null,
        high: ?[]const u8 = null,
        low_inclusive: bool = true,
        high_inclusive: bool = false,
    };
    for ([_]Case{
        .{ .sql = mixed ++ "WHERE 'ab'<left(s.item,2) AND substring(s.item,1,2)<='xy'", .low = "ac", .high = "xz" },
        .{ .sql = mixed ++ "WHERE left(s.item,2)>'a' AND 'x'>=substr(s.item,1,2)", .low = "a", .high = "x", .low_inclusive = false, .high_inclusive = true },
        .{ .sql = mixed ++ "WHERE left(s.item,2)>='ab' AND left(s.item,2)<'xy'", .low = "ab", .high = "xy" },
        .{ .sql = mixed ++ "WHERE 1=strpos(s.item,'a%')", .low = "a%", .high = "a&" },
        .{ .sql = mixed ++ "WHERE split_part(s.item,'-',1)='ab'", .low = "ab", .high = "ac" },
        .{ .sql = mixed ++ "AND left(m._id,2)='ab' AND m.notes IS NOT NULL", .low = "ab", .high = "ac" },
        .{ .sql = mixed ++ "AND left(s.item,2)='ab'" },
        .{ .sql = mixed ++ "WHERE split_part(s.item,'-',2)='ab'" },
        .{ .sql = mixed ++ "WHERE strpos(s.item,'ab')=2" },
        .{ .sql = mixed ++ "WHERE substring(s.item,2,2)='ab'" },
        .{ .sql = mixed ++ "WHERE left(s.item,2)<> 'ab'" },
        .{ .sql = mixed ++ "WHERE left(s.item,m.balance)='ab'" },
        .{ .sql = mixed ++ "WHERE left(m.private_tag,2)='ab'" },
        .{ .sql = mixed ++ "WHERE left(s.item,2)=lower('AB')" },
        .{ .sql = mixed ++ "WHERE strpos(s.item,m.private_tag)=1" },
        .{ .sql = mixed ++ "WHERE split_part(s.item,m.private_tag,1)='ab'" },
    }) |case| {
        errdefer std.debug.print("failed joined prefix case {s}\n", .{case.sql});
        var query = try @import("compiler.zig").compile(a, case.sql, .{});
        defer query.deinit();
        const bound = try @import("describe.zig").bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &bound, &.{});
        try std.testing.expect(scans[1].request.primary_key == null);
        const bounds = scans[1].request.managed_primary_bounds;
        if (case.low) |key| {
            const low = bounds.lower orelse return error.MissingManagedLowerBound;
            try std.testing.expectEqualStrings(key, low.key);
            try std.testing.expectEqual(case.low_inclusive, low.inclusive);
        } else try std.testing.expect(bounds.lower == null);
        if (case.high) |key| {
            const high = bounds.upper orelse return error.MissingManagedUpperBound;
            try std.testing.expectEqualStrings(key, high.key);
            try std.testing.expectEqual(case.high_inclusive, high.inclusive);
        } else try std.testing.expect(bounds.upper == null);
    }
}

test "SQL relation access narrows managed joins through the same native column only" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var prepared = try @import("compiler.zig").compile(a,
        \\SELECT s.item, l.notes FROM scores s JOIN records l ON s.item=l._id
        \\JOIN records r ON r._id=s.item WHERE l._id=$1 AND r.notes IS NOT NULL
    , .{});
    defer prepared.deinit();
    for ([_]?[]const u8{ "first", null, "last" }) |key| {
        const bound = try @import("describe.zig").bind(owned, backend, &prepared, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const scans = block: {
            const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
            try invocation.prepareJson(a, &.{value}, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expectEqual(3, scans.len);
        try std.testing.expect(scans[0].request.primary_key == null and scans[0].request.conditions.len == 0);
        for (scans[1..], 1..) |scan, index| {
            try std.testing.expect(bound.relation.?.scans[index].request.primary_key == null);
            try std.testing.expectEqualDeep(key, scan.request.primary_key);
            try std.testing.expectEqual(1, scan.table.managed_private_projections.len);
            try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
            try std.testing.expectEqual(0, scan.request.conditions.len);
        }
    }

    // Range terms can start on either protected side. Keep the native
    // owner's scan free of inferred predicates in both directions.
    var reverse = try @import("compiler.zig").compile(a,
        \\SELECT l.notes, r.notes FROM scores s JOIN records l ON l._id=s.item
        \\JOIN records r ON s.item=r._id WHERE r._id>='a' AND r._id<'d'
    , .{});
    defer reverse.deinit();
    const bound = try @import("describe.zig").bind(owned, backend, &reverse, &.{});
    const scans = try prepareScans(owned, a, backend, &bound, &.{});
    try std.testing.expect(scans[0].request.primary_key == null and scans[0].request.conditions.len == 0);
    for (scans[1..]) |scan| {
        const bounds = scan.request.managed_primary_bounds;
        try std.testing.expectEqualStrings("a", (bounds.lower orelse return error.MissingManagedLowerBound).key);
        try std.testing.expectEqualStrings("d", (bounds.upper orelse return error.MissingManagedUpperBound).key);
        try std.testing.expect(bounds.lower.?.inclusive and !bounds.upper.?.inclusive);
    }

    // A key restricted only by the nullable side's ON clause must not
    // narrow either of the two preserved inputs.
    var outer = try @import("compiler.zig").compile(a,
        \\SELECT l.notes, r.notes FROM scores s JOIN records l ON s.item=l._id
        \\LEFT JOIN records r ON s.item=r._id AND r._id='only'
    , .{});
    defer outer.deinit();
    const outer_plan = try @import("describe.zig").bind(owned, backend, &outer, &.{});
    const preserved = try prepareScans(owned, a, backend, &outer_plan, &.{});
    try std.testing.expect(preserved[0].request.conditions.len == 0 and preserved[1].request.primary_key == null);
    try std.testing.expectEqualStrings("only", preserved[2].request.primary_key orelse return error.MissingManagedPrimaryKey);

    for ([_][]const u8{
        "JOIN records r ON s.other_item=r._id WHERE l._id='k'",
        "JOIN scores t ON s.other_item=t.other_item JOIN records r ON t.item=r._id WHERE l._id='k'",
        "JOIN records r ON lower(s.item)=r._id WHERE l._id='K'",
        "JOIN records r ON s.item=r._id OR r.visits=5 WHERE l._id='k'",
        "JOIN records r ON s.item=r._id WHERE l.private_tag='k'",
        "JOIN records r ON s.item=r._id WHERE l._id=lower('K')",
    }) |suffix| {
        const sql = try std.mem.concat(owned, u8, &.{ "SELECT l.notes, r.notes FROM scores s JOIN records l ON l._id=s.item ", suffix });
        errdefer std.debug.print("failed native join constraint {s}\n", .{sql});
        var query = try @import("compiler.zig").compile(a, sql, .{});
        defer query.deinit();
        const plan = try @import("describe.zig").bind(owned, backend, &query, &.{});
        const inputs = try prepareScans(owned, a, backend, &plan, &.{});
        const target = inputs[inputs.len - 1].request;
        try std.testing.expect(target.primary_key == null);
        try std.testing.expect(target.managed_primary_bounds.lower == null and target.managed_primary_bounds.upper == null);
    }
}

test "SQL relation access narrows a nullable managed leaf from a preserved mixed join" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");
    const source =
        \\SELECT s.item, l.notes, r.visits FROM scores s JOIN records l ON s.item=l._id
        \\LEFT JOIN records r ON l._id=r._id AND l.notes=r.notes
    ;
    var prepared = try compiler.compile(a, source ++ " WHERE s.item=$1", .{});
    defer prepared.deinit();
    for ([_]?[]const u8{ "first", null, "last" }) |key| {
        const bound = try describe.bind(owned, backend, &prepared, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const scans = block: {
            const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
            try invocation.prepareJson(a, &.{value}, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expectEqual(3, scans.len);
        try std.testing.expect(scans[0].request.primary_key == null);
        for (scans[1..], 1..) |scan, index| {
            const original = bound.relation.?.scans[index];
            try std.testing.expect(original.request.primary_key == null);
            try std.testing.expectEqualDeep(key, scan.request.primary_key);
            try std.testing.expectEqualDeep(original.request.fields, scan.request.fields);
            try std.testing.expectEqual(0, scan.request.conditions.len);
            for (scan.request.fields) |field| {
                if (std.mem.eql(u8, field, "notes")) break;
            } else return error.MissingManagedJoinInput;
            try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
        }
    }

    var interval = try compiler.compile(a, source ++ " WHERE s.item>'a' AND s.item<='g'", .{});
    defer interval.deinit();
    const bound = try describe.bind(owned, backend, &interval, &.{});
    const scans = try prepareScans(owned, a, backend, &bound, &.{});
    for (scans[1..]) |scan| {
        const range = scan.request.managed_primary_bounds;
        const lower = range.lower orelse return error.MissingManagedLowerBound;
        const upper = range.upper orelse return error.MissingManagedUpperBound;
        try std.testing.expectEqualStrings("a", lower.key);
        try std.testing.expectEqualStrings("g", upper.key);
        try std.testing.expect(!lower.inclusive and upper.inclusive);
    }
}

test "SQL relation access relays public mapping filters and bounds the nullable ID" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    // Neither preserved operand is a managed ID. Both hidden inputs are
    // still needed to decide if SQL emits the match or a null extension.
    var query = try @import("compiler.zig").compile(a,
        \\SELECT m.visits, r.visits FROM scores s JOIN records m ON s.item=m.public_ref
        \\LEFT JOIN records r ON r._id=m.public_ref AND r.notes=m.notes
        \\WHERE s.item>'a' AND s.item<='g'
    , .{});
    defer query.deinit();
    const bound = try @import("describe.zig").bind(owned, backend, &query, &.{});
    const scans = try prepareScans(owned, a, backend, &bound, &.{});
    try std.testing.expectEqual(3, scans.len);
    for (scans, bound.relation.?.scans, 0..) |scan, original, index| {
        try std.testing.expect(scan.request.primary_key == null);
        try std.testing.expectEqualDeep(original.request.fields, scan.request.fields);
        const range = scan.request.managed_primary_bounds;
        if (index != 2) {
            try std.testing.expect(range.lower == null and range.upper == null);
        } else {
            const lower = range.lower orelse return error.MissingManagedLowerBound;
            const upper = range.upper orelse return error.MissingManagedUpperBound;
            try std.testing.expectEqualStrings("a", lower.key);
            try std.testing.expectEqualStrings("g", upper.key);
            try std.testing.expect(!lower.inclusive and upper.inclusive);
        }
        if (index == 0) continue;
        if (index == 1) {
            try std.testing.expectEqual(2, scan.request.conditions.len);
            try std.testing.expectEqual(.gt, scan.request.conditions[0].op);
            try std.testing.expectEqual(.lte, scan.request.conditions[1].op);
            try std.testing.expectEqualStrings("a", scan.request.conditions[0].value.string);
            try std.testing.expectEqualStrings("g", scan.request.conditions[1].value.string);
            for (scan.request.conditions) |condition| try std.testing.expectEqualStrings("public_ref", condition.column);
        } else try std.testing.expectEqual(0, scan.request.conditions.len);
        try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
        for (scan.request.fields) |field| {
            if (std.mem.eql(u8, field, "notes")) break;
        } else return error.MissingManagedJoinInput;
    }
}

test "SQL relation access pushes only explicit public comparisons through compatible managed join keys" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");
    // Both managed aliases share the integer class. The boolean class
    // reaches the first only. Each call must bind its own operands.
    var prepared = try compiler.compile(a,
        \\SELECT l.notes,r.notes FROM scores s
        \\JOIN records l ON l.visits=s.score AND s.enabled=l.active
        \\JOIN records r ON r.visits=l.visits
        \\WHERE s.score=$1 AND s.enabled=$2
    , .{});
    defer prepared.deinit();
    for ([_]i64{ 2, 15 }, [_]bool{ true, false }) |minimum, enabled| {
        const bound = try describe.bind(owned, backend, &prepared, &.{ .integer, .boolean });
        const invocation = bound.parameter_invocation.?;
        const args = [_]std.json.Value{ .{ .integer = minimum }, .{ .bool = enabled } };
        const scans = block: {
            try invocation.prepareJson(a, &args, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        errdefer {
            for (scans, 0..) |source, ordinal| {
                std.debug.print("scan {d} ({s})", .{ ordinal, source.table.physical_name });
                for (source.request.conditions) |term| std.debug.print(" {s} {s}", .{ term.column, @tagName(term.op) });
                std.debug.print("\n", .{});
            }
        }
        try std.testing.expectEqual(3, scans.len);
        for (scans[1..], 1..) |scan, index| {
            try std.testing.expectEqual(@as(usize, if (index == 1) 2 else 1), scan.request.conditions.len);
            try std.testing.expectEqual(0, bound.relation.?.scans[index].request.conditions.len);
            try std.testing.expect(scan.request.primary_key == null);
            for (scan.request.conditions) |condition| {
                try std.testing.expectEqual(.eq, condition.op);
                if (std.mem.eql(u8, condition.column, "visits")) {
                    try std.testing.expectEqual(minimum, condition.value.integer);
                } else {
                    try std.testing.expectEqualStrings("active", condition.column);
                    try std.testing.expectEqual(enabled, condition.value.bool);
                }
            }
        }
    }
    const Case = struct { sql: []const u8, target: usize, predicates: usize = 0 };
    for ([_]Case{
        .{ .sql = "SELECT r.notes FROM scores s LEFT JOIN records r ON s.score=r.visits WHERE s.score=8", .target = 1, .predicates = 1 },
        .{ .sql = "SELECT r.notes FROM records r RIGHT JOIN scores s ON s.score=r.visits WHERE s.score=8", .target = 0, .predicates = 1 },
        .{ .sql = "SELECT r.notes FROM records r LEFT JOIN scores s ON s.score=r.visits AND s.score=8", .target = 0 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score=r.balance WHERE s.score=8", .target = 1 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score=r.visits WHERE s.score=4+4", .target = 1 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score+1=r.visits WHERE s.score=8", .target = 1 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score=r.visits OR s.item=r.public_ref WHERE s.score=8", .target = 1 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score=r.visits WHERE s.score IS NULL", .target = 1 },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records r ON s.score=r.visits WHERE r.visits=8", .target = 0 },
    }) |case| {
        errdefer std.debug.print("public condition propagation failed for {s}\n", .{case.sql});
        var query = try compiler.compile(a, case.sql, .{});
        defer query.deinit();
        const plan = try describe.bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &plan, &.{});
        try std.testing.expectEqual(case.predicates, scans[case.target].request.conditions.len);
    }
}

test "SQL relation access narrows managed joins across public mapping columns only" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");

    // The mapping table is also enrolled. Its public column is a join
    // operand, never a reason to request a point read on its own _id.
    var prepared = try compiler.compile(a,
        \\SELECT l.notes, r.notes FROM records l JOIN records m ON m.public_ref=l._id
        \\JOIN records r ON r._id=m.public_ref WHERE l._id=$1
    , .{});
    defer prepared.deinit();
    for ([_]?[]const u8{ "first", null, "last" }) |key| {
        const bound = try describe.bind(owned, backend, &prepared, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const scans = block: {
            const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
            try invocation.prepareJson(a, &.{value}, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expectEqual(3, scans.len);
        for (scans, 0..) |scan, index| {
            const original = bound.relation.?.scans[index];
            try std.testing.expect(original.request.primary_key == null);
            try std.testing.expectEqualDeep(original.table.managed_private_projections, scan.table.managed_private_projections);
            try std.testing.expectEqual(0, scan.request.conditions.len);
            const expected: ?[]const u8 = if (index == 1) null else key;
            try std.testing.expectEqualDeep(expected, scan.request.primary_key);
        }
    }

    // A chain through two different public columns works in either
    // direction. Only the protected endpoints receive the range.
    var mixed = try compiler.compile(a,
        \\SELECT l.notes, r.notes FROM records l JOIN scores s ON s.item=l._id
        \\JOIN records m ON m.public_ref=s.item JOIN records r ON r._id=m.public_ref
        \\WHERE r._id>'a' AND l._id<='z'
    , .{});
    defer mixed.deinit();
    const mixed_plan = try describe.bind(owned, backend, &mixed, &.{});
    var tiny: @import("memory_budget.zig") = .{ .backing = a, .limit = 256 };
    var no_output = std.heap.FixedBufferAllocator.init(&.{});
    const fallback = try prepareScans(no_output.allocator(), tiny.allocator(), backend, &mixed_plan, &.{});
    try std.testing.expect(fallback.ptr == mixed_plan.relation.?.scans.ptr);
    try std.testing.expectEqual(@as(usize, 0), tiny.live);
    const ranges = try prepareScans(owned, a, backend, &mixed_plan, &.{});
    try std.testing.expectEqual(4, ranges.len);
    for (ranges, 0..) |scan, i| {
        try std.testing.expect(scan.request.primary_key == null and scan.request.conditions.len == 0);
        const bounds = scan.request.managed_primary_bounds;
        if (i == 1 or i == 2) {
            try std.testing.expect(bounds.lower == null and bounds.upper == null);
        } else {
            try std.testing.expectEqualStrings("a", (bounds.lower orelse return error.MissingManagedLowerBound).key);
            try std.testing.expectEqualStrings("z", (bounds.upper orelse return error.MissingManagedUpperBound).key);
            try std.testing.expect(!bounds.lower.?.inclusive and bounds.upper.?.inclusive);
        }
    }

    // A literal on a public, non-primary column can also seed a class.
    // Do not relay another column, a computed constant, or a private field.
    const Case = struct { predicate: []const u8, point: ?[]const u8 = null };
    for ([_]Case{
        .{ .predicate = "s.item='k'", .point = "k" },
        .{ .predicate = "s.other_item='k'" },
        .{ .predicate = "s.item=lower('K')" },
        .{ .predicate = "m.private_tag='k'" },
    }) |case| {
        const sql = try std.mem.concat(owned, u8, &.{
            "SELECT r.notes FROM scores s JOIN records m ON m.public_ref=s.item JOIN records r ON r._id=m.public_ref WHERE ",
            case.predicate,
        });
        var query = try compiler.compile(a, sql, .{});
        defer query.deinit();
        const plan = try describe.bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &plan, &.{});
        try std.testing.expectEqualDeep(case.point, scans[2].request.primary_key);
        try std.testing.expect(scans[1].request.primary_key == null);
        if (case.point) |key| {
            try std.testing.expectEqual(1, scans[1].request.conditions.len);
            const condition = scans[1].request.conditions[0];
            try std.testing.expectEqualStrings("public_ref", condition.column);
            try std.testing.expectEqual(.eq, condition.op);
            try std.testing.expectEqualStrings(key, condition.value.string);
        } else try std.testing.expectEqual(0, scans[1].request.conditions.len);
    }
}

test "SQL relation access narrows two scans through composite public key pairs" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");

    // A term on the mapping column reaches the other ID directly. It
    // reaches the mapping table's own ID only via the second equality.
    var prepared = try compiler.compile(a,
        \\SELECT m.notes, r.notes FROM records m JOIN records r
        \\ON r._id=m.public_ref AND m._id=r._id WHERE m.public_ref=$1
    , .{});
    defer prepared.deinit();
    for ([_]?[]const u8{ "first", null, "last" }) |key| {
        const bound = try describe.bind(owned, backend, &prepared, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const scans = block: {
            const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
            try invocation.prepareJson(a, &.{value}, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expectEqual(2, scans.len);
        for (scans, bound.relation.?.scans) |scan, original| {
            try std.testing.expect(original.request.primary_key == null);
            try std.testing.expectEqualDeep(key, scan.request.primary_key);
            try std.testing.expectEqualDeep(original.table.managed_private_projections, scan.table.managed_private_projections);
        }
    }

    // A native column may connect two public operands but never receives
    // an inferred scan filter. Distinct columns and outer joins cannot
    // establish equality for all rows of the preserved mapping table.
    const Case = struct { join: []const u8, narrow: bool = false };
    for ([_]Case{
        .{ .join = "JOIN scores s ON s.item=m._id AND m.public_ref=s.item", .narrow = true },
        .{ .join = "JOIN scores s ON m.public_ref=s.item AND m._id=s.other_item" },
        .{ .join = "JOIN scores s ON m.public_ref=s.item AND m._id=lower(s.item)" },
        .{ .join = "JOIN scores s ON m.public_ref=s.item AND (m._id=s.item OR m.visits=5)" },
        .{ .join = "LEFT JOIN scores s ON m.public_ref=s.item AND m._id=s.item" },
        .{ .join = "FULL JOIN scores s ON m.public_ref=s.item AND m._id=s.item" },
    }) |case| {
        const sql = try std.mem.concat(owned, u8, &.{
            "SELECT m.notes FROM records m ",
            case.join,
            " WHERE m.public_ref>'a' AND m.public_ref<='z'",
        });
        errdefer std.debug.print("failed composite mapping {s}\n", .{sql});
        var query = try compiler.compile(a, sql, .{});
        defer query.deinit();
        const bound = try describe.bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &bound, &.{});
        const native = scans[1].request;
        try std.testing.expect(native.primary_key == null and native.conditions.len == 0);
        try std.testing.expect(native.managed_primary_bounds.lower == null and native.managed_primary_bounds.upper == null);
        const bounds = scans[0].request.managed_primary_bounds;
        try std.testing.expect(scans[0].request.primary_key == null);
        if (case.narrow) {
            try std.testing.expectEqualStrings("a", (bounds.lower orelse return error.MissingManagedLowerBound).key);
            try std.testing.expectEqualStrings("z", (bounds.upper orelse return error.MissingManagedUpperBound).key);
            try std.testing.expect(!bounds.lower.?.inclusive and bounds.upper.?.inclusive);
        } else try std.testing.expect(bounds.lower == null and bounds.upper == null);
    }
}

test "SQL relation access fences private and nullable mapping keys and ambiguous names" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");
    for ([_][]const u8{
        "JOIN records m ON m.private_tag=l._id JOIN records r ON r._id=m.private_tag WHERE r._id='k'",
        "JOIN records m ON m.public_ref=l._id JOIN records r ON r._id=lower(m.public_ref) WHERE r._id='k'",
        "JOIN records m ON m.public_ref=l._id JOIN records r ON r._id=m.public_ref OR r.visits=5 WHERE r._id='k'",
        "JOIN records m ON m.public_ref=l._id JOIN records n ON m.visits=n.visits JOIN records r ON r._id=n.public_ref WHERE r._id='k'",
        "JOIN records m ON m.public_ref=l._id LEFT JOIN records r ON r._id=m.public_ref AND r._id='k'",
    }) |joins| {
        const sql = try std.mem.concat(owned, u8, &.{ "SELECT l.notes, r.notes FROM records l ", joins });
        errdefer std.debug.print("failed join mapping fence {s}\n", .{sql});
        var query = try compiler.compile(a, sql, .{});
        defer query.deinit();
        const plan = try describe.bind(owned, backend, &query, &.{});
        const scans = try prepareScans(owned, a, backend, &plan, &.{});
        const preserved = scans[0].request;
        try std.testing.expect(preserved.primary_key == null);
        try std.testing.expect(preserved.managed_primary_bounds.lower == null and preserved.managed_primary_bounds.upper == null);
    }
    var ambiguous = try compiler.compile(a,
        \\SELECT r.notes FROM records l JOIN records m ON m.public_ref=l._id
        \\JOIN records r ON r._id=public_ref WHERE l._id='k'
    , .{});
    defer ambiguous.deinit();
    try std.testing.expectError(error.AmbiguousSqlColumn, describe.bind(owned, backend, &ambiguous, &.{}));
    // Current predicates are bytewise. If COLLATE becomes admissible,
    // joinColumn must first require compatible bytewise equality.
    try std.testing.expectError(error.InvalidSqlSyntax, compiler.compileScalar(a, "public_ref=_id COLLATE \"de_DE\"", .{}));
}

test "SQL relation access bounds managed join chains with explicit public operands only" {
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var mixed = try @import("compiler.zig").compile(a,
        \\SELECT s.item, l.notes, r.notes FROM scores s JOIN records l ON s.item=l._id
        \\JOIN records r ON l._id=r._id WHERE s.item=$1
    , .{});
    defer mixed.deinit();
    const long_key: [1025]u8 = @splat('x');
    for ([_]?[]const u8{ "first", null, "", &long_key, "other" }) |key| {
        const bound = try @import("describe.zig").bind(owned, backend, &mixed, &.{.string});
        const invocation = bound.parameter_invocation.?;
        const scans = block: {
            const value: std.json.Value = if (key) |text| .{ .string = text } else .null;
            try invocation.prepareJson(a, &.{value}, .{});
            defer invocation.deinitFrame();
            break :block try prepareScans(owned, a, backend, &bound, try invocation.compatibilityValues(owned));
        };
        try std.testing.expectEqual(3, scans.len);
        try std.testing.expect(scans[0].request.primary_key == null);
        for (scans[1..], 1..) |scan, index| {
            try std.testing.expect(bound.relation.?.scans[index].request.primary_key == null);
            try std.testing.expectEqualStrings("notes", scan.table.managed_private_projections[0]);
            if (key != null and key.?.len > 0 and key.?.len <= 1024) {
                try std.testing.expectEqualStrings(key.?, scan.request.primary_key orelse return error.MissingManagedPrimaryKey);
            } else try std.testing.expect(scan.request.primary_key == null);
        }
    }

    // Start at the last input. One forward pass over the join tree cannot
    // carry this range to either of the first two protected scans.
    var reverse = try @import("compiler.zig").compile(a,
        \\SELECT l.notes, r.notes, t.notes FROM records l JOIN records r ON l._id=r._id
        \\JOIN records t ON r._id=t._id JOIN scores s ON t._id=s.item
        \\WHERE s.item>'a' AND s.item<='g'
    , .{});
    defer reverse.deinit();
    const bound = try @import("describe.zig").bind(owned, backend, &reverse, &.{});
    const scans = try prepareScans(owned, a, backend, &bound, &.{});
    try std.testing.expectEqual(4, scans.len);
    for (scans[0..3]) |scan| {
        const range = scan.request.managed_primary_bounds;
        try std.testing.expectEqualStrings("a", (range.lower orelse return error.MissingManagedLowerBound).key);
        try std.testing.expectEqualStrings("g", (range.upper orelse return error.MissingManagedUpperBound).key);
        try std.testing.expect(!range.lower.?.inclusive and range.upper.?.inclusive);
    }

    // Never use a different column, computed key, OR branch or a nullable
    // input's own ON predicate to constrain a preserved alias.
    const Case = struct { sql: []const u8, left: ?[]const u8, right: ?[]const u8 };
    for ([_]Case{
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id JOIN records r ON l.private_tag=r._id WHERE s.item='k'", .left = "k", .right = null },
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id JOIN records r ON lower(l._id)=r._id WHERE s.item='K'", .left = "K", .right = null },
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id JOIN records r ON l._id=r._id OR r.visits=5 WHERE s.item='k'", .left = "k", .right = null },
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id LEFT JOIN records r ON l._id=r._id AND r._id='k'", .left = null, .right = "k" },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l._id LEFT JOIN records r ON l.private_tag=r._id WHERE s.item='k'", .left = "k", .right = null },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l._id LEFT JOIN records r ON s.item=r._id AND l.notes=r.notes WHERE l._id='k'", .left = "k", .right = "k" },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l.public_ref LEFT JOIN records r ON l.public_ref=r._id WHERE s.item='k'", .left = null, .right = "k" },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l.public_ref LEFT JOIN records r ON l.public_ref=r._id WHERE s.other_item='k'", .left = null, .right = null },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l.public_ref LEFT JOIN records r ON l.public_ref=r._id OR l.visits=5 WHERE s.item='k'", .left = null, .right = null },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l.public_ref LEFT JOIN records r ON lower(l.public_ref)=r._id WHERE s.item='K'", .left = null, .right = null },
        .{ .sql = "SELECT r.notes FROM scores s JOIN records l ON s.item=l.private_tag LEFT JOIN records r ON l.private_tag=r._id WHERE s.item='k'", .left = null, .right = null },
        .{ .sql = "SELECT r.notes FROM scores s LEFT JOIN records l ON s.item=l._id LEFT JOIN records r ON l._id=r._id WHERE s.item='k'", .left = "k", .right = null },
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id RIGHT JOIN records r ON l._id=r._id WHERE r._id='k'", .left = null, .right = "k" },
        .{ .sql = "SELECT l.notes FROM scores s JOIN records l ON s.item=l._id JOIN records r ON l._id=r._id WHERE s.item=lower('K')", .left = null, .right = null },
    }) |case| {
        errdefer std.debug.print("failed managed join chain {s}\n", .{case.sql});
        var query = try @import("compiler.zig").compile(a, case.sql, .{});
        defer query.deinit();
        const plan = try @import("describe.zig").bind(owned, backend, &query, &.{});
        const inputs = try prepareScans(owned, a, backend, &plan, &.{});
        for (inputs[1..], [_]?[]const u8{ case.left, case.right }) |scan, expected| {
            if (expected) |key| {
                try std.testing.expectEqualStrings(key, scan.request.primary_key orelse return error.MissingManagedPrimaryKey);
            } else try std.testing.expect(scan.request.primary_key == null);
        }
    }

    var tiny: @import("memory_budget.zig") = .{ .backing = a, .limit = 256 };
    var no_output = std.heap.FixedBufferAllocator.init(&.{});
    const original = try prepareScans(no_output.allocator(), tiny.allocator(), backend, &bound, &.{});
    try std.testing.expect(original.ptr == bound.relation.?.scans.ptr);
    try std.testing.expectEqual(@as(usize, 0), tiny.live);
    const Cancel = struct {
        fn checkpoint(_: *anyopaque) !void {
            return error.SqlQueryCanceled;
        }
    };
    var canceled = backend;
    var callbacks = backend.vtable.*;
    callbacks.checkpoint = Cancel.checkpoint;
    canceled.vtable = &callbacks;
    try std.testing.expectError(error.SqlQueryCanceled, prepareScans(no_output.allocator(), a, canceled, &bound, &.{}));
}

test "SQL relation access validates paired equality after bare column resolution" {
    const a = std.testing.allocator;
    var fixture: u8 = 0;
    const backend = managedJoinBackend(&fixture);
    for ([_]struct { condition: []const u8, accepted: bool }{
        .{ .condition = "item=public_ref", .accepted = true },
        .{ .condition = "item=other_item", .accepted = false },
        .{ .condition = "item=other_item AND visits=1", .accepted = false },
        .{ .condition = "visits=1 AND m._id=s.item", .accepted = true },
        .{ .condition = "lower(m.public_ref)=lower(s.item)", .accepted = true },
        .{ .condition = "m.public_ref=s.item OR visits=1", .accepted = false },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        const sql = try std.mem.concat(owned, u8, &.{ "SELECT m.notes FROM scores s JOIN bounded_records m ON ", case.condition });
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        const bound = @import("describe.zig").bind(owned, backend, &compiled, &.{});
        if (case.accepted) {
            _ = try bound;
        } else try std.testing.expectError(error.UnsupportedSqlExecution, bound);
    }
}
