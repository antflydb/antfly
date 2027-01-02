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

//! Public mutation adapter. Read versions become durable 2PC predicates, and
//! semantic claim/reference commands execute on their independently routed
//! owners. No preflight-only parent lookup can authorize a child write.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const contract = @import("distributed_txn_contract.zig");
const reads = @import("table_read_source.zig");
const schema_api = @import("../schema/mod.zig");
const declarations = @import("../schema/relational_declarations.zig");
const schema = @import("../storage/schema.zig");
const registry = @import("../storage/db/schema_registry.zig");
const mapper = @import("../storage/db/document_mapper.zig");
const catalog = @import("../storage/db/relational/integrity/catalog.zig");
const planner = @import("relational_integrity.zig");
const types = @import("../storage/db/types.zig");
const native = @import("../storage/relational_index.zig");
const TableRecord = @import("../common/topology_records.zig").TableRecord;
const RangeRecord = @import("../common/topology_records.zig").RangeRecord;
const Allocator = std.mem.Allocator;
const RequestContext = @import("operation.zig").RequestContext;
/// Select repair planning as the mutation closure grows. Native preparation
/// still validates and locks each participant's exact failed checkpoint.
pub const RepairAdmission = struct {
    ptr: *anyopaque,
    eligible: *const fn (*anyopaque, Allocator, []const u8, u32) anyerror!bool,
};
var preparation_diagnostic_gate: @import("bounded_diagnostic_gate.zig").Gate = .{};

/// ScanOptions has a platform-monotonic deadline but no borrowed clock. Move
/// the remaining budget across that boundary; never copy an Io-awake epoch.
fn partialWitnessScanOptions(control: RequestContext, query: []const u8) !types.ScanOptions {
    const scan_control = try control.platformDeadline();
    return .{ .relational_query_json = query, .include_documents = true, .limit = 4096, .execution_deadline_ns = scan_control.deadline_ns, .cancellation = scan_control.cancellation };
}

fn boundedControl(request: RequestContext) !RequestContext {
    var result = request;
    const now_ns = if (request.deadline_io) |borrow| blk: {
        var receiver = try borrow.receive();
        break :blk @as(u64, @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds)));
    } else @import("antfly_platform").time.monotonicNs();
    // The caller owns one end-to-end statement budget. Replacing it with a
    // fresh five-second phase deadline prematurely expires retained UNIQUE/FK
    // preparation, especially across a complete COPY or command journal.
    // Callers without a budget still get the bounded preparation default.
    result.deadline_ns = request.deadline_ns orelse now_ns +| 5 * std.time.ns_per_s;
    try result.ensureActive();
    return result;
}

pub const Testing = if (@import("builtin").is_test) struct {
    pub fn scopedPreparationBudget() !void {
        const platform_time = @import("antfly_platform").time;
        const caller_deadline = platform_time.monotonicNs() +| 30 * std.time.ns_per_s;
        try std.testing.expectEqual(@as(?u64, caller_deadline), (try boundedControl(.{ .deadline_ns = caller_deadline })).deadline_ns);
        const short_deadline = platform_time.monotonicNs() +| std.time.ns_per_s;
        try std.testing.expectEqual(@as(?u64, short_deadline), (try boundedControl(.{ .deadline_ns = short_deadline })).deadline_ns);
        const before = platform_time.monotonicNs();
        const fallback = try boundedControl(.{});
        const after = platform_time.monotonicNs();
        try std.testing.expect(fallback.deadline_ns.? >= before +| 5 * std.time.ns_per_s);
        try std.testing.expect(fallback.deadline_ns.? <= after +| 5 * std.time.ns_per_s);
        try std.testing.expectError(error.DeadlineExceeded, boundedControl(.{ .deadline_ns = 0 }));
        var canceled: std.atomic.Value(bool) = .init(true);
        try std.testing.expectError(error.Canceled, boundedControl(.{ .deadline_ns = caller_deadline, .cancellation = @import("operation.zig").CancellationToken.fromAtomic(&canceled) }));
    }
} else struct {};

test "distributed txn integrity preparation preserves the caller deadline and cancellation" {
    try Testing.scopedPreparationBudget();
}

fn authorizedLookupOptions(control: RequestContext, alloc: Allocator, table: []const u8, options: types.LookupOptions) !types.LookupOptions {
    var result = options;
    if (control.sql_relation_owner_minter) |minter| {
        if (control.sql_relation_owner) |owner| if (!owner.eql(minter.owner)) return error.SqlTemporaryRelationNotOwned;
        if (result.relation_owner_minter) |previous| if (!previous.owner.eql(minter.owner)) return error.SqlTemporaryRelationNotOwned;
        result.relation_owner_minter = minter;
    }
    // Batched observations delegate to the same full-primary reader inside
    // the owner. Carry its scoped integrity proof through that envelope too;
    // metadata-only job selectors do not turn it into mutation authority.
    if (types.supportsIntegrityReadProof(options.include_primary_digest, options.relational_integrity_jobs_json)) if (control.row_policy_integrity_read) |authority| {
        if (try authority.authorize(authority.ptr, alloc, table)) |proof| {
            result.row_policy_principal_proof = proof.token;
            result.row_policy_database = proof.database;
        }
    };
    return result;
}

pub fn requiresCoordination(alloc: Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    if (hasSequenceDefaults(parsed)) return true;
    return (if (parsed.unique_constraints) |values| values.value.len != 0 else false) or
        (if (parsed.foreign_keys) |values| values.value.len != 0 else false);
}

fn hasSequenceDefaults(parsed: anytype) bool {
    if (parsed.column_defaults) |defaults| if (defaults.value == .array) for (defaults.value.array.items) |entry| {
        if (entry == .object and entry.object.contains("sequence")) return true;
    };
    return false;
}

/// Row-local CHECK enforcement does not add fanout to ordinary mutations.
/// Historical coverage nevertheless shares distributed activation machinery.
pub fn requiresActivation(alloc: Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    if ((if (parsed.unique_constraints) |values| values.value.len != 0 else false) or
        (if (parsed.foreign_keys) |values| values.value.len != 0 else false)) return true;
    if (parsed.checks) |values| for (values.value) |check| {
        if (!(check.not_valid orelse false)) return true;
    };
    return false;
}

/// Public schema epochs are fences, not evidence that dependency expansion
/// happened. Never forward a client epoch through an unavailable/stale catalog
/// and let the storage receiver mistake it for internal coordination proof.
pub fn metadataRequiresCoordination(alloc: Allocator, metadata: ?[]const TableRecord, requests: []const contract.TableCommitRequest) !bool {
    const tables = metadata orelse {
        for (requests) |request| if (request.relational_schema_version != null or request.schema_version != null) return error.IntegrityCatalogUnavailable;
        return false;
    };
    var coordinated = false;
    for (requests) |request| {
        const record = for (tables) |table| {
            if (std.mem.eql(u8, table.name, request.table_name)) break table;
        } else return error.TableNotFound;
        if (request.schema_version) |version| {
            if (record.schema_json.len == 0) return error.PreparedGenerationChanged;
            var parsed = try schema_api.parseValidatedTableSchema(alloc, record.schema_json);
            defer parsed.deinit(alloc);
            if (parsed.version != version) return error.PreparedGenerationChanged;
        }
        if (request.relational_schema_version) |version| {
            if (record.schema_json.len == 0) return error.PreparedGenerationChanged;
            var parsed = try schema_api.parseValidatedTableSchema(alloc, record.schema_json);
            defer parsed.deinit(alloc);
            if (parsed.version != version or parsed.storage_mode != .relational) return error.PreparedGenerationChanged;
        }
        coordinated = coordinated or try requiresCoordination(alloc, record.schema_json);
    }
    return coordinated;
}

/// A cached no-constraint declaration is not proof that a relational table
/// still has no constraints: publication can install an FK before this cache
/// expires. The HTTP fast path must acquire an authoritative snapshot before
/// sending such a mutation to the ordinary batch writer.
pub fn uncoordinatedMutationNeedsAuthority(alloc: Allocator, metadata: []const TableRecord, requests: []const contract.TableCommitRequest) !bool {
    for (requests) |request| {
        if (request.relational_schema_version != null) return true;
        const record = for (metadata) |table| {
            if (std.mem.eql(u8, table.name, request.table_name)) break table;
        } else return error.TableNotFound;
        if (record.schema_json.len == 0) continue;
        var parsed = try schema_api.parseValidatedTableSchema(alloc, record.schema_json);
        defer parsed.deinit(alloc);
        if (parsed.storage_mode == .relational) return true;
    }
    return false;
}

pub fn authorizePrimaryMutations(request: RequestContext, authentication_required: bool, tables: []const contract.TableCommitRequest) !void {
    for (tables) |table| {
        if (table.writes.len == 0 and table.deletes.len == 0 and table.transforms.len == 0) continue;
        if (request.table_write_authorization) |authorization| {
            if (!authorization.allows(authorization.ptr, table.table_name)) return error.Forbidden;
        } else if (authentication_required or request.principal != null) return error.Forbidden;
    }
}

pub const Prepared = struct {
    arena: std.heap.ArenaAllocator,
    retained_arena: ?std.heap.ArenaAllocator = null,
    /// Original primary request bytes remain borrowed through commit. Added
    /// predicates and commands are owned by this preparation arena.
    tables: []const contract.TableCommitRequest,
    /// CHECK activation failures retain the prepared physical source guards;
    /// the worker commits them with an invalid checkpoint, never coverage.
    validation_failure: ?[]const u8 = null,
    /// MATCH PARTIAL can switch witnesses after preparation. One missing
    /// attachment is not proof that the logical dependency has no witness.
    backfill_partial: bool = false,
    pub fn deinit(self: *Prepared) void {
        self.arena.deinit();
        if (self.retained_arena) |*arena| arena.deinit();
        self.* = undefined;
    }
};

const Loaded = struct {
    table_id: u64,
    name: []const u8,
    persistence: ?@import("../common/relation_persistence.zig").Descriptor,
    view: registry.SchemaView,
    catalog: catalog.Catalog,
    catalog_digest: [32]u8,
    uniques: []const native.UniqueConstraint,
    foreign: []const native.ForeignKey,
    plan: ?planner.Plan = null,
    domain_contract: ?*const @import("../schema/domain_handoff.zig").Contract = null,
};

const Work = struct {
    table: *Loaded,
    key: []const u8,
    before: ?reads.LookupResponse,
    after: ?[]const u8,
    after_json_null_fields: []const []const u8 = &.{},
    after_prepared_domain: ?*const @import("../schema/domain_handoff.zig").Contract = null,
    after_domain_inputs: ?[]@import("../schema/domain_row.zig").Input = null,
    observed_version: u64 = 0,
    observed_digest: ?[32]u8 = null,
    assignments: std.StringHashMapUnmanaged(std.json.Value) = .empty,
    queued: bool = false,
    parent_expanded: bool = false,
    dirty: bool = false,
    explicit: bool = false,
    // Immutable statement input, before any cascading edge changes `after`.
    explicit_after: ?[]const u8 = null,
    expansion: ?planner.Expansion = null,
    event_expansion: ?planner.Expansion = null,
    base_prepared: ?*mapper.PreparedRelationalWrite = null,
    current_prepared: ?*mapper.PreparedRelationalWrite = null,
    logical_before: ?*mapper.PreparedRelationalWrite = null,
    base_prepared_ready: bool = false,
    trigger_stage: ?*anyopaque = null,
    trigger_columns: []const []const u8 = &.{},
    trigger_adopt: bool = false,
    trigger_candidate_prepared: bool = false,
    trigger_suppressed: bool = false,
    trigger_selected: bool = false,
};

// Use the same scalar coercions as row preparation. JSON spelling is not
// equality (notably timestamps and exact integer number strings).
fn assignmentEqual(table: *const Loaded, name: []const u8, a: std.json.Value, b: std.json.Value) !bool {
    const columns = table.view.tableSchema().relational_columns;
    const ordinal = table.view.physicalLayout().ordinalForName(columns, name) orelse return error.InvalidIntegrityRecord;
    return scalarAssignmentEqual(columns[ordinal].column_type, a, b);
}

fn scalarAssignmentEqual(kind: schema.RelationalColumnType, a: std.json.Value, b: std.json.Value) !bool {
    if (a == .null or b == .null) return a == .null and b == .null;
    return switch (kind) {
        .datetime => (schema_api.documentDateTimeToNs(a) orelse return error.InvalidIntegrityRecord) ==
            (schema_api.documentDateTimeToNs(b) orelse return error.InvalidIntegrityRecord),
        .integer => (schema_api.documentIntegerToI64(a) orelse return error.InvalidIntegrityRecord) ==
            (schema_api.documentIntegerToI64(b) orelse return error.InvalidIntegrityRecord),
        .number => (schema_api.documentNumberToF64(a) orelse return error.InvalidIntegrityRecord) ==
            (schema_api.documentNumberToF64(b) orelse return error.InvalidIntegrityRecord),
        .boolean => if (a == .bool and b == .bool) a.bool == b.bool else error.InvalidIntegrityRecord,
        .string, .blob => if (a == .string and b == .string) std.mem.eql(u8, a.string, b.string) else error.InvalidIntegrityRecord,
        else => error.InvalidIntegrityRecord,
    };
}

test "distributed txn cascade scalar equality uses row coercions without losing integer precision" {
    try std.testing.expect(try scalarAssignmentEqual(.datetime, .{ .string = "2026-01-02T00:00:00Z" }, .{ .string = "2026-01-02T00:00:00.000Z" }));
    try std.testing.expect(try scalarAssignmentEqual(.integer, .{ .number_string = "9007199254740993.0" }, .{ .integer = 9007199254740993 }));
    try std.testing.expect(!try scalarAssignmentEqual(.integer, .{ .number_string = "9007199254740993.0" }, .{ .integer = 9007199254740992 }));
    try std.testing.expect(try scalarAssignmentEqual(.number, .{ .integer = 1 }, .{ .float = 1.0 }));
    try std.testing.expect(!try scalarAssignmentEqual(.number, .{ .integer = 1 }, .{ .integer = 2 }));
    try std.testing.expect(try scalarAssignmentEqual(.integer, .null, .null));
    try std.testing.expect(!try scalarAssignmentEqual(.integer, .null, .{ .integer = 0 }));
    try std.testing.expectError(error.InvalidIntegrityRecord, scalarAssignmentEqual(.datetime, .{ .string = "invalid" }, .{ .integer = 0 }));
}

fn temporalProbeQuery(alloc: Allocator, address: planner.storage.Address, schema_version: u32, generation_set: planner.storage.Digest, batches: []const []const planner.storage.Command) ![]u8 {
    const Query = struct {
        address: planner.storage.Address,
        schema_version: u32,
        generation_set: planner.storage.Digest,
        batches: []const []const planner.storage.Command,
        pub fn jsonStringify(value: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
            try stream.beginObject();
            try stream.objectField("kind");
            try stream.write("temporal_probe");
            try stream.objectField("address");
            try stream.write(value.address);
            try stream.objectField("schema_version");
            try stream.write(value.schema_version);
            try stream.objectField("generation_set");
            try stream.write(value.generation_set);
            try stream.objectField("batches");
            try @import("../storage/db/relational/integrity/json.zig").write(value.batches, stream);
            try stream.endObject();
        }
    };
    return std.json.Stringify.valueAlloc(alloc, Query{ .address = address, .schema_version = schema_version, .generation_set = generation_set, .batches = batches }, .{});
}

test "SQL range temporal probes retain arbitrary binary command bytes" {
    const a = std.testing.allocator;
    const tuple = "equality\x00\xff\x80";
    const address = try planner.storage.Address.init(@splat(7), tuple);
    const claim: @import("../storage/db/temporal_integrity_contract.zig").Claim = .{ .tuple = tuple, .parent_table = "products", .parent_key = "row\xff", .schema_version = 3, .period = .{ .kind = .numrange, .bytes = "\x00\xff\x80" } };
    const commands = [_]planner.storage.Command{.{ .address = address, .operation = .{ .establish_interval = claim } }};
    const encoded = try temporalProbeQuery(a, address, 3, @splat(9), &.{&commands});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(struct { kind: []const u8, address: planner.storage.Address, schema_version: u32, generation_set: planner.storage.Digest, batches: []const []const planner.storage.Command }, a, encoded, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("temporal_probe", decoded.value.kind);
    const actual = decoded.value.batches[0][0].operation.establish_interval;
    try std.testing.expectEqualStrings(claim.tuple, actual.tuple);
    try std.testing.expectEqualStrings(claim.parent_key, actual.parent_key);
    try std.testing.expectEqualStrings(claim.period.bytes, actual.period.bytes);
}

fn observationQuery(alloc: Allocator, keys: []const []const u8, schema_version: u32, generation_set: planner.storage.Digest) ![]u8 {
    const Query = struct {
        keys: []const []const u8,
        schema_version: u32,
        generation_set: planner.storage.Digest,
        pub fn jsonStringify(value: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
            try stream.beginObject();
            try stream.objectField("kind");
            try stream.write("observations");
            try stream.objectField("typed_nulls");
            try stream.write(true);
            try stream.objectField("keys");
            try @import("../storage/db/relational/integrity/json.zig").write(value.keys, stream);
            try stream.objectField("schema_version");
            try stream.write(value.schema_version);
            try stream.objectField("generation_set");
            try stream.write(value.generation_set);
            try stream.endObject();
        }
    };
    return std.json.Stringify.valueAlloc(alloc, Query{ .keys = keys, .schema_version = schema_version, .generation_set = generation_set }, .{});
}

const Builder = struct {
    const FinalReference = struct { child: *Work, definition: native.ForeignKey, address: planner.storage.Address, reference: planner.storage.Reference };
    const FinalPartial = struct { child: *Work, dependency: planner.PartialDependency };
    const Witness = struct { address: planner.storage.Address, key: []const u8 };
    const Witnesses = struct { required: bool, values: []const Witness };
    alloc: Allocator,
    default_commit_requires: ?types.CommitRequires = null,
    scratch_alloc: ?Allocator = null,
    source: reads.TableReadSource,
    read_view: ?*reads.JoinReadView = null,
    read_view_attempted: bool = false,
    owner_read_retries: usize = 0,
    metadata: []const TableRecord,
    unpublished: bool = false,
    ranges: []const RangeRecord = &.{},
    loaded: std.ArrayList(*Loaded) = .empty,
    output: std.ArrayList(contract.TableCommitRequest) = .empty,
    command_lists: std.ArrayList(std.ArrayList(planner.storage.Command)) = .empty,
    predicate_lists: std.ArrayList(std.ArrayList(types.TransactionVersionPredicate)) = .empty,
    work: std.ArrayList(*Work) = .empty,
    by_row: @import("../common/string_pointer_map.zig").StringPointerMap(Work) = .empty,
    queue: std.ArrayList(*Work) = .empty,
    final_references: std.ArrayList(FinalReference) = .empty,
    partial_rechecks: std.ArrayList(FinalPartial) = .empty,
    prepared_bytes: usize = 0,
    control: RequestContext = .{},
    preparation_receiver: ?@import("antfly_runtime_abi").io_abi.Receiver = null,
    preparation_transaction: ?@import("../sql/statement_clock.zig").Instant = null,
    repair_tables: []const []const u8 = &.{},
    repair_admission: ?RepairAdmission = null,
    discovered_repairs: std.StringHashMapUnmanaged(bool) = .empty,
    statement: bool = false,
    unique_only: bool = false,
    owned_prepared_rows: std.ArrayList(*mapper.PreparedRelationalWrite) = .empty,
    reference_states: std.AutoHashMapUnmanaged(planner.storage.Address, *ReferenceState) = .empty,
    constraint_timing: []const native.ConstraintTiming = &.{},
    previous: []const contract.TableCommitRequest = &.{},
    previous_rows: ?std.StringHashMapUnmanaged(PreviousRow) = null,
    const ReferenceState = struct { table: []const u8, state: StatementState };
    const PreviousRow = struct { value: ?[]const u8, json_null_fields: []const []const u8 = &.{} };

    fn indexPreviousRows(self: *Builder) !void {
        var index = self.previous_rows orelse std.StringHashMapUnmanaged(PreviousRow).empty;
        for (self.previous) |request| {
            for (request.writes) |write| try index.put(self.alloc, try self.rowIdentity(request.table_name, write.key), .{ .value = write.value, .json_null_fields = write.json_null_fields });
            for (request.deletes) |key| try index.put(self.alloc, try self.rowIdentity(request.table_name, key), .{ .value = null });
        }
        self.previous_rows = index;
    }

    fn previousRow(self: *Builder, table: []const u8, key: []const u8) !?PreviousRow {
        if (self.previous_rows) |index| return index.get(try self.rowIdentity(table, key));
        for (self.previous) |request| if (std.mem.eql(u8, request.table_name, table)) {
            for (request.deletes) |deleted| if (std.mem.eql(u8, deleted, key)) return .{ .value = null };
            var i = request.writes.len;
            while (i != 0) {
                i -= 1;
                if (std.mem.eql(u8, request.writes[i].key, key)) return .{ .value = request.writes[i].value, .json_null_fields = request.writes[i].json_null_fields };
            }
        };
        return null;
    }

    fn repairing(self: *const Builder, name: []const u8) bool {
        for (self.repair_tables) |target| if (std.mem.eql(u8, target, name)) return true;
        return self.discovered_repairs.get(name) orelse false;
    }

    fn admitRepair(self: *Builder, table: *Loaded) !void {
        const admission = self.repair_admission orelse return;
        if (self.repairing(table.name) or self.discovered_repairs.contains(table.name)) return;
        try self.control.ensureActive();
        const eligible = try admission.eligible(admission.ptr, self.alloc, table.name, table.view.version());
        try self.discovered_repairs.put(self.alloc, table.name, eligible);
    }

    fn lookup(self: *Builder, table: []const u8, key: []const u8, options: types.LookupOptions) !?reads.LookupResponse {
        return self.lookupCaptured(table, key, options, false);
    }

    // The catalog and row preimages can reach a recovering native owner
    // just before it reopens. Share one small retry allowance across the
    // entire preparation, including multi-row statements. Never restart
    // the transaction, drop its join view or advance its deadline.
    fn waitForOwnerRead(self: *Builder) !bool {
        const backoff_ms = [_]u64{ 2, 8, 32 };
        try self.control.ensureActive();
        if (self.owner_read_retries == backoff_ms.len) return false;
        const clock: @import("routing_budget.zig").RoutingBudget = .{
            .io = self.control.deadline_io,
            .deadline_ns = self.control.deadline_ns,
        };
        const delay = backoff_ms[self.owner_read_retries] * std.time.ns_per_ms;
        if (clock.deadline_ns) |end| if (end -| clock.nowNs() <= delay) return false;
        self.owner_read_retries += 1;
        try clock.sleepNs(delay);
        try self.control.ensureActive();
        return true;
    }

    fn lookupCaptured(self: *Builder, table: []const u8, key: []const u8, options: types.LookupOptions, observation_preimages: bool) !?reads.LookupResponse {
        try self.control.ensureActive();
        if (self.unpublished) return null;
        // Preparation observes many primary rows and claims. Pin one routing
        // generation for the request instead of fetching the catalog for each
        // point read. Owner read-index and commit predicates still establish
        // data consistency; the view only amortizes immutable route planning.
        if (!self.read_view_attempted) {
            self.read_view = try self.source.acquireJoinView(self.alloc, .{ .clock = .{ .deadline_ns = self.control.deadline_ns, .io = self.control.deadline_io }, .cancellation = self.control.cancellation });
            if (self.read_view) |view| self.source = view.source;
            self.read_view_attempted = true;
        }
        var opts = options;
        opts.include_primary_digest = !options.relational_integrity_catalog and !options.relational_integrity_action and
            options.relational_integrity_jobs_json.len == 0 and options.relational_index_status_json.len == 0 and options.relational_activation_json.len == 0 and options.relational_topology_json.len == 0;
        opts.include_json_null_fields = opts.include_primary_digest;
        opts.execution_deadline_ns = self.control.deadline_ns;
        opts.execution_io = self.control.deadline_io;
        opts.cancellation = self.control.cancellation;
        opts = try authorizedLookupOptions(self.control, self.alloc, table, opts);
        while (true) {
            const response = if (opts.include_primary_digest or observation_preimages)
                self.source.lookupMutationPreimage(self.alloc, table, key, opts)
            else
                self.source.lookup(self.alloc, table, key, opts, .read_index);
            return response catch |err| {
                if (err == error.StorageReadTemporarilyUnavailable and
                    (opts.relational_integrity_catalog or opts.include_primary_digest or observation_preimages) and
                    try self.waitForOwnerRead()) continue;
                if (preparation_diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs())) std.log.warn("preparation lookup failed catalog={} jobs={} work={d} class={s}", .{ opts.relational_integrity_catalog, opts.relational_integrity_jobs_json.len != 0, self.work.items.len, @errorName(err) });
                return err;
            };
        }
    }

    fn charge(self: *Builder, bytes: usize) !void {
        self.prepared_bytes = std.math.add(usize, self.prepared_bytes, bytes) catch return error.TransactionTooLarge;
        if (self.prepared_bytes > 16 * 1024 * 1024) return error.TransactionTooLarge;
    }

    fn partialMatches(self: *Builder, child: *Loaded, child_json: []const u8, parent: *Loaded, parent_json: []const u8, definition: native.ForeignKey) !bool {
        try self.control.ensureActive();
        const input_bytes = std.math.add(usize, child_json.len, parent_json.len) catch return error.TransactionTooLarge;
        const retained = std.math.mul(usize, input_bytes, 16) catch return error.TransactionTooLarge;
        const columns = std.math.add(usize, child.view.tableSchema().relational_columns.len, parent.view.tableSchema().relational_columns.len) catch return error.TransactionTooLarge;
        const column_bytes = std.math.mul(usize, columns, 256) catch return error.TransactionTooLarge;
        const overhead = std.math.add(usize, column_bytes, 4096) catch return error.TransactionTooLarge;
        try self.charge(std.math.add(usize, retained, overhead) catch return error.TransactionTooLarge);
        // Activation/retirement supply only the declared FK columns. Normal
        // mutation preparation validates the complete row before this matcher.
        var child_row = try mapper.PreparedRelationalProjection.init(self.alloc, child_json, child.view.tableSchema().*, child.view.physicalLayout(), definition.child_columns);
        defer child_row.deinit();
        var parent_row = try mapper.PreparedRelationalWrite.init(self.alloc, "", parent_json, null, parent.view.tableSchema().*, parent.view.physicalLayout());
        defer parent_row.deinit(self.alloc);
        const child_view = child_row.view;
        const parent_view = try parent_row.typedView(parent.view.tableSchema().*, parent.view.physicalLayout());
        var child_keys = std.ArrayList(native.RelationalIndexKey).empty;
        var parent_keys = std.ArrayList(native.RelationalIndexKey).empty;
        for (definition.child_columns, definition.parent_columns) |left, right| {
            const ordinal = child_view.ordinalForName(left) orelse return error.InvalidIntegrityDefinition;
            const cell = (try child_view.findCell(ordinal)) orelse continue;
            if (cell.is_null) continue;
            try child_keys.append(self.alloc, .{ .column = left });
            try parent_keys.append(self.alloc, .{ .column = right });
        }
        if (child_keys.items.len == 0) return false;
        const tuple_mod = @import("../storage/db/relational/indexes/keys.zig");
        var left = try tuple_mod.TuplePlan.init(self.alloc, child.view.tableSchema().*, child.view.physicalLayout(), child_keys.items);
        defer left.deinit();
        var right = try tuple_mod.TuplePlan.init(self.alloc, parent.view.tableSchema().*, parent.view.physicalLayout(), parent_keys.items);
        defer right.deinit();
        var left_tuple = try left.encodeAlloc(self.alloc, child_view);
        defer left_tuple.deinit(self.alloc);
        var right_tuple = try right.encodeAlloc(self.alloc, parent_view);
        defer right_tuple.deinit(self.alloc);
        return std.mem.eql(u8, left_tuple.bytes, right_tuple.bytes);
    }

    fn partialWitness(self: *Builder, parent: *Loaded, dependency: planner.PartialDependency, key: []const u8, json: []const u8) !Witness {
        const definition = for (parent.uniques) |candidate| {
            const binding = parent.catalog.find(.unique, candidate.name) orelse return error.PreparedGenerationChanged;
            if (std.mem.eql(u8, &binding.generation, &dependency.parent_generation)) break candidate;
        } else return error.ForeignKeyTargetNotUnique;
        var row = try mapper.PreparedRelationalWrite.init(self.alloc, key, json, null, parent.view.tableSchema().*, parent.view.physicalLayout());
        defer row.deinit(self.alloc);
        const keys = try self.alloc.alloc(native.RelationalIndexKey, definition.columns.len);
        for (keys, definition.columns) |*target, column| target.* = .{ .column = column };
        var tuple = try @import("../storage/db/relational/indexes/keys.zig").TuplePlan.init(self.alloc, parent.view.tableSchema().*, parent.view.physicalLayout(), keys);
        defer tuple.deinit();
        const encoded = (try planner.encodeUnique(self.alloc, tuple, try row.typedView(parent.view.tableSchema().*, parent.view.physicalLayout()), definition.nulls_not_distinct, key)) orelse return error.InvalidIntegrityRecord;
        return .{ .address = try planner.storage.Address.init(dependency.parent_generation, encoded), .key = try self.alloc.dupe(u8, key) };
    }

    fn partialWitnesses(self: *Builder, dependency: planner.PartialDependency, optional_json: ?[]const u8, final_rows: bool) !Witnesses {
        const json = optional_json orelse return .{ .required = false, .values = &.{} };
        const child = try self.load(dependency.reference.child_table);
        const parent = try self.load(dependency.definition.parent_table);
        const parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, json, .{ .parse_numbers = false });
        defer parsed.deinit();
        const Condition = struct { column: []const u8, op: []const u8 = "eq", value: std.json.Value };
        var conditions = std.ArrayList(Condition).empty;
        for (dependency.definition.child_columns, dependency.definition.parent_columns) |left, right| {
            const value = parsed.value.object.get(left) orelse continue;
            if (value == .null) continue;
            try conditions.append(self.alloc, .{ .column = right, .value = value });
        }
        if (conditions.items.len == 0) return .{ .required = false, .values = &.{} };
        // Never fall back to a full parent scan. A schema-owned equality index
        // makes every supported non-null mask selectively seekable.
        const support = try @import("../schema/relational_witness_indexes.zig").select(self.alloc, parent.view.validator().?.schema, conditions.items);
        const fields = try self.alloc.alloc([]const u8, parent.view.tableSchema().relational_columns.len);
        for (fields, parent.view.tableSchema().relational_columns) |*field, column| field.* = column.name;
        const query = try std.json.Stringify.valueAlloc(self.alloc, .{ .schema_version = parent.view.version(), .fields = fields, .index = support.name, .lower = .{ .values = support.values }, .upper = .{ .values = support.values }, .conditions = conditions.items }, .{});
        try self.control.ensureActive();
        var response = (try self.source.scan(self.alloc, parent.name, "", "", try partialWitnessScanOptions(self.control, query), .read_index)) orelse return error.TableNotFound;
        defer response.deinit(self.alloc);
        try self.charge(response.ndjson.len);
        var witnesses = std.ArrayList(Witness).empty;
        var seen = std.StringHashMapUnmanaged(void).empty;
        var lines = std.mem.splitScalar(u8, response.ndjson, '\n');
        var scanned: usize = 0;
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            try self.control.ensureActive();
            scanned += 1;
            if (scanned >= 4096) return error.TransactionTooLarge;
            const entry = try record_reader.parseFromSlice(struct { _id: []const u8, row: std.json.Value }, self.alloc, line, .{ .ignore_unknown_fields = true, .parse_numbers = false });
            defer entry.deinit();
            const identity = try self.rowIdentity(parent.name, entry.value._id);
            if (try self.previousRow(parent.name, entry.value._id) != null) continue;
            if (final_rows) if (self.by_row.get(identity)) |work| if (work.dirty) continue;
            const value = try std.json.Stringify.valueAlloc(self.alloc, entry.value.row, .{});
            // The typed matcher independently verifies provider filtering and
            // keeps comparison/null semantics identical to ordinary claims.
            if (!try self.partialMatches(child, json, parent, value, dependency.definition)) return error.InvalidIntegrityRecord;
            const witness = try self.partialWitness(parent, dependency, entry.value._id, value);
            try seen.put(self.alloc, witness.key, {});
            try witnesses.append(self.alloc, witness);
        }
        for (self.previous) |request| if (std.mem.eql(u8, request.table_name, parent.name)) {
            for (request.writes) |write| {
                const overlay = try self.previousRow(parent.name, write.key) orelse continue;
                const value = overlay.value orelse continue;
                const identity = try self.rowIdentity(parent.name, write.key);
                if (final_rows) if (self.by_row.get(identity)) |work| if (work.dirty) continue;
                if (seen.contains(write.key) or !try self.partialMatches(child, json, parent, value, dependency.definition)) continue;
                const witness = try self.partialWitness(parent, dependency, write.key, value);
                try seen.put(self.alloc, witness.key, {});
                try witnesses.append(self.alloc, witness);
            }
        };
        if (final_rows) for (self.work.items) |work| {
            if (!work.dirty or work.table != parent or seen.contains(work.key)) continue;
            const value = work.after orelse continue;
            if (!try self.partialMatches(child, json, parent, value, dependency.definition)) continue;
            try witnesses.append(self.alloc, try self.partialWitness(parent, dependency, work.key, value));
        };
        return .{ .required = true, .values = try witnesses.toOwnedSlice(self.alloc) };
    }

    fn appendPartial(self: *Builder, dependency: planner.PartialDependency) !void {
        const before = try self.partialWitnesses(dependency, dependency.before, false);
        const after = try self.partialWitnesses(dependency, dependency.after, true);
        if (after.required and after.values.len == 0 and !(self.statement and dependency.definition.timing == .deferred)) return error.ForeignKeyParentMissing;
        for (before.values) |witness| try self.appendCommand(dependency.definition.parent_table, .{ .address = witness.address, .operation = if (dependency.repair) .{ .repair_detach = dependency.reference } else .{ .detach = dependency.reference } });
        for (after.values) |witness| try self.appendCommand(dependency.definition.parent_table, .{ .address = witness.address, .operation = .{ .attach = dependency.reference } });
    }

    fn chargeJsonNullFields(self: *Builder, fields: []const []const u8) !void {
        var bytes = std.math.mul(usize, fields.len, @sizeOf([]const u8)) catch return error.TransactionTooLarge;
        for (fields) |name| bytes = std.math.add(usize, bytes, name.len) catch return error.TransactionTooLarge;
        try self.charge(bytes);
    }

    fn rowIdentity(self: *Builder, table: []const u8, key: []const u8) ![]const u8 {
        return std.fmt.allocPrint(self.alloc, "{d}:{s}{s}", .{ table.len, table, key });
    }

    fn getWork(self: *Builder, table: *Loaded, key: []const u8) !*Work {
        const identity = try self.rowIdentity(table.name, key);
        if (self.by_row.get(identity)) |existing| return existing;
        if (self.work.items.len >= 4096) return error.TransactionTooLarge;
        if (self.source.strict_read_index_absence) {
            try self.observeWork(table, &.{key});
            return self.by_row.get(identity) orelse error.InvalidIntegrityRecord;
        }
        return self.recordWork(table, key, try self.lookup(table.name, key, .{}));
    }

    fn recordWork(self: *Builder, table: *Loaded, key: []const u8, observation: ?reads.LookupResponse) !*Work {
        const identity = try self.rowIdentity(table.name, key);
        if (self.by_row.get(identity)) |existing| return existing;
        if (self.work.items.len >= 4096) return error.TransactionTooLarge;
        var old = observation;
        if (old) |row| if (row.expected_content_digest == null)
            return error.MissingPrimaryObservation;
        const observed_version = if (old) |row| row.version else 0;
        const observed_digest = if (old) |row| row.expected_content_digest else null;
        if (try self.previousRow(table.name, key)) |overlay| {
            const version = if (old) |row| row.version else 0;
            const digest = if (old) |row| row.expected_content_digest else null;
            old = if (overlay.value) |json| .{ .json = try self.alloc.dupe(u8, json), .version = version, .expected_content_digest = digest, .json_null_fields = try types.cloneJsonNullFields(self.alloc, overlay.json_null_fields) } else null;
        }
        try self.charge(key.len + if (old) |row| row.json.len else @as(usize, 0));
        if (old) |row| try self.chargeJsonNullFields(row.json_null_fields);
        const item = try self.alloc.create(Work);
        item.* = .{ .table = table, .key = try self.alloc.dupe(u8, key), .before = old, .after = if (old) |row| row.json else null, .after_json_null_fields = if (old) |row| row.json_null_fields else &.{}, .after_prepared_domain = if (old != null) try self.domainContract(table) else null, .observed_version = observed_version, .observed_digest = observed_digest };
        try self.work.append(self.alloc, item);
        try self.by_row.put(self.alloc, identity, item);
        return item;
    }

    fn observeWork(self: *Builder, table: *Loaded, keys: []const []const u8) !void {
        const query = try observationQuery(self.alloc, keys, table.view.version(), @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog));
        try self.observeWorkQuery(table, keys, query);
    }

    fn observeWorkQuery(self: *Builder, table: *Loaded, keys: []const []const u8, query: []const u8) !void {
        var response = (try self.lookupCaptured(table.name, keys[0], .{ .relational_integrity_jobs_json = query }, true)) orelse return error.InvalidIntegrityRecord;
        defer response.deinit(self.alloc);
        const Observation = struct {
            json: []u8,
            version: ?u64 = null,
            expected_content_digest: ?[32]u8 = null,
            json_null_fields: []const []const u8,
        };
        const Item = struct { key: []const u8, row: ?Observation };
        const result = try record_reader.parseFromSliceLeaky(struct { observations: []const Item }, self.alloc, response.json, .{ .allocate = .alloc_always });
        if (result.observations.len != keys.len) return error.InvalidIntegrityRecord;
        for (result.observations, keys) |item, key| {
            if (!std.mem.eql(u8, item.key, key)) return error.InvalidIntegrityRecord;
            const row: ?reads.LookupResponse = if (item.row) |value| .{ .json = value.json, .version = value.version orelse return error.MissingPrimaryObservation, .expected_content_digest = value.expected_content_digest, .json_null_fields = value.json_null_fields } else null;
            _ = try self.recordWork(table, key, row);
        }
    }

    fn preloadOwnerObservations(self: *Builder, table: *Loaded, keys: []const []const u8) !bool {
        // Only native providers with strict read-index absence proofs support
        // this internal owner batch. Other explicit fixtures keep point reads.
        if (!self.source.strict_read_index_absence or self.ranges.len == 0 or keys.len < 2) return false;
        const record = try self.metadataTable(table.name);
        const Bucket = struct { group_id: u64, keys: std.ArrayList([]const u8) = .empty };
        var buckets: std.ArrayList(Bucket) = .empty;
        for (keys) |key| {
            if (key.len == 0 or key.len > 512) return false;
            const group_id = for (self.ranges) |range| {
                if (range.table_id == record.table_id and std.mem.order(u8, range.start_key, key) != .gt and
                    (range.end_key == null or std.mem.order(u8, key, range.end_key.?) == .lt)) break range.group_id;
            } else return error.PreparedGenerationChanged;
            const index = for (buckets.items, 0..) |bucket, i| {
                if (bucket.group_id == group_id) break i;
            } else bucket: {
                try buckets.append(self.alloc, .{ .group_id = group_id });
                break :bucket buckets.items.len - 1;
            };
            try buckets.items[index].keys.append(self.alloc, key);
        }
        for (buckets.items) |bucket| {
            var offset: usize = 0;
            while (offset < bucket.keys.items.len) {
                var end = @min(offset + 8, bucket.keys.items.len);
                var query = try observationQuery(self.alloc, bucket.keys.items[offset..end], table.view.version(), @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog));
                while (query.len > 4096 and end > offset + 1) {
                    end -= 1;
                    query = try observationQuery(self.alloc, bucket.keys.items[offset..end], table.view.version(), @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog));
                }
                if (query.len > 4096) return error.TransactionTooLarge;
                try self.observeWorkQuery(table, bucket.keys.items[offset..end], query);
                offset = end;
            }
        }
        return true;
    }

    /// Independent primary observations may share a routing view, but never
    /// the builder's mutable arena. Drain every bounded Io task before copying
    /// results and publishing predicates on the caller, including on failure.
    fn preloadWork(self: *Builder, table: *Loaded, keys: []const []const u8) !void {
        if (self.unpublished) return;
        if (try self.preloadOwnerObservations(table, keys)) return;
        if (self.source.strict_read_index_absence) {
            var offset: usize = 0;
            while (offset < keys.len) : (offset += 1) try self.observeWork(table, keys[offset .. offset + 1]);
            return;
        }
        const borrow = self.control.fanout_io orelse self.control.deadline_io orelse return;
        if (keys.len < 2) return;
        const Slot = struct {
            arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator),
            row: ?reads.LookupResponse = null,
            failure: ?anyerror = null,
            fn run(slot: *@This(), source: reads.TableReadSource, name: []const u8, key: []const u8, control: RequestContext) void {
                const options = authorizedLookupOptions(control, slot.arena.allocator(), name, .{ .include_primary_digest = true, .include_json_null_fields = true, .execution_deadline_ns = control.deadline_ns, .execution_io = control.deadline_io, .cancellation = control.cancellation }) catch |err| {
                    slot.failure = err;
                    return;
                };
                slot.row = source.lookupMutationPreimage(slot.arena.allocator(), name, key, options) catch |err| {
                    slot.failure = err;
                    return;
                };
            }
        };
        var receiver = try borrow.receive();
        const io = receiver.io();
        const width = 8;
        var start: usize = 0;
        while (start < keys.len) : (start += width) {
            try self.control.ensureActive();
            var slots: [width]Slot = @splat(.{});
            defer for (&slots) |*slot| slot.arena.deinit();
            const batch = keys[start..@min(start + width, keys.len)];
            var tasks: std.Io.Group = .init;
            for (batch, 0..) |key, index| tasks.async(io, Slot.run, .{ &slots[index], self.source, table.name, key, self.control });
            tasks.await(io) catch return error.Cancelled;
            try self.control.ensureActive();
            // Drain the complete wave before retrying rejected local
            // admissions or an owner that is briefly reopening. Both are
            // read-only precommit observations, so one serial retry is safe.
            // Keep successful observations; restarting the wave would
            // recreate the same overload and repeat its read barriers.
            // Genuine network, consistency and cancellation failures are not
            // admission evidence and must never enter this fallback.
            for (slots[0..batch.len]) |slot| if (slot.failure) |err| {
                if (err != error.ConcurrencyUnavailable and err != error.StorageReadTemporarilyUnavailable) return err;
            };
            for (batch, slots[0..batch.len]) |key, *slot| if (slot.failure != null) {
                try self.control.ensureActive();
                _ = slot.arena.reset(.retain_capacity);
                slot.failure = null;
                Slot.run(slot, self.source, table.name, key, self.control);
                try self.control.ensureActive();
                // One serial attempt is sufficient to eliminate self-induced
                // pressure. Persistent external overload stays bounded and
                // is reported through normal precommit availability mapping.
                if (slot.failure) |err| return err;
            };
            for (batch, slots[0..batch.len]) |key, slot| {
                var owned = slot.row;
                if (owned) |*row| {
                    if (row.json.len > 16 * 1024 * 1024 -| self.prepared_bytes) return error.TransactionTooLarge;
                    row.json = try self.alloc.dupe(u8, row.json);
                    row.json_null_fields = try types.cloneJsonNullFields(self.alloc, row.json_null_fields);
                }
                _ = try self.recordWork(table, key, owned);
            }
        }
    }

    fn enqueue(self: *Builder, item: *Work) !void {
        // Read-only FK parents and reference observations keep ordinary
        // coverage checks. Only scheduled primary mutations admit repairs.
        try self.admitRepair(item.table);
        // Prior expansions may still be traversed by a cyclic cascade. Their
        // storage lives in the request arena; only invalidate the cache here.
        item.expansion = null;
        item.parent_expanded = false;
        item.dirty = true;
        if (item.queued) return;
        try self.queue.append(self.alloc, item);
        item.queued = true;
        if (self.queue.items.len > 16_384) return error.TransactionTooLarge;
    }

    fn preparationValidator(self: *Builder, compiled: schema_api.CompiledTableValidator, table: *const Loaded) !schema_api.CompiledTableValidator {
        // The request owns this borrowed receiver. Never attach mutable runtime
        // state to the immutable schema view or retain it in prepared rows.
        if (self.preparation_receiver == null) {
            if (self.control.fanout_io orelse self.control.deadline_io) |borrow| {
                self.preparation_receiver = try borrow.receive();
            }
        }
        if (self.preparation_receiver) |*receiver| {
            const expressions = @import("../schema/relational_expression.zig");
            if (self.preparation_transaction == null) if (self.control.sql_transaction_micros) |micros| {
                const instant = try @import("../sql/statement_clock.zig").Instant.init(micros);
                if (instant.infinity() != 0) return error.InvalidTransactionClock;
                self.preparation_transaction = instant;
            };
            const required = if (compiled.execution.expressions) |set| set.table.requires_clock_defaults else false;
            const runtime = try (expressions.PreparationRuntime{ .io = receiver.io(), .transaction_start = self.preparation_transaction, .sequences = self.control.column_sequences, .sequence_scope = .{ .table_id = table.table_id, .schema_version = table.view.version(), .storage_name = table.name } }).withClock(required);
            self.preparation_transaction = runtime.transaction_start;
            return compiled.forPreparation(runtime);
        }
        return compiled;
    }

    fn domainContract(self: *Builder, table: *Loaded) !?*const @import("../schema/domain_handoff.zig").Contract {
        if (table.domain_contract) |value| return value;
        const value = (table.view.validator() orelse return null).preparedDomainContract() orelse return null;
        try self.charge(@sizeOf(@TypeOf(value)));
        const owned = try self.alloc.create(@TypeOf(value));
        owned.* = value;
        table.domain_contract = owned;
        return owned;
    }

    /// A native FK action assigns only its declared child columns. The
    /// remaining domain cells are trusted output of the pinned native reader,
    /// including historical NULLs and values covered by NOT VALID checks.
    fn domainAction(self: *Builder, child: *Work, object: *std.json.ObjectMap, child_name: []const u8, parent: *Work, parent_name: []const u8, cascade: bool) !void {
        const compiled = child.table.view.validator() orelse return;
        const domains = if (compiled.execution.domains) |*plan| plan else return;
        if (domains.bindings.len == 0) return;
        if (child.after_domain_inputs == null) {
            if (child.after_prepared_domain == null) return error.InvalidIntegrityRecord;
            try self.charge(domains.bindings.len * @sizeOf(@import("../schema/domain_row.zig").Input));
            const inputs = try self.alloc.alloc(@import("../schema/domain_row.zig").Input, domains.bindings.len);
            for (domains.bindings, inputs) |binding, *input| {
                const identity = binding.view.identity orelse return error.InvalidSqlNamedType;
                input.* = .{ .ordinal = binding.ordinal, .source = if (!compiled.execution.domain_derived[binding.ordinal]) .{ .id = identity.id, .origin_id = identity.origin_id, .generation = identity.generation } else null };
                // SQL's typed NULL includes an absent native cell. Materialize
                // that value before attaching its compiler/native witness.
                if (input.source != null and !object.contains(binding.name)) try object.put(self.alloc, binding.name, .null);
            }
            child.after_domain_inputs = inputs;
        }
        const column = child.table.view.physicalLayout().ordinalForName(child.table.view.tableSchema().relational_columns, child_name) orelse return error.InvalidIntegrityRecord;
        for (child.after_domain_inputs.?) |*input| if (input.ordinal == column) {
            // Fresh wins when several paths assign the same value. A later
            // typed edge cannot erase a fresh coercion required by an earlier
            // edge; contradictory values are rejected by ordinary FK planning.
            if (input.source == null) break;
            var source: ?@import("../system_catalog/domain_types.zig").Reference = null;
            if (cascade) {
                const parent_column = parent.table.view.physicalLayout().ordinalForName(parent.table.view.tableSchema().relational_columns, parent_name) orelse return error.InvalidIntegrityRecord;
                if (parent.table.view.validator()) |parent_validator| if (parent_validator.execution.domains) |*parent_domains| {
                    for (parent_domains.bindings) |binding| if (binding.ordinal == parent_column) {
                        const identity = binding.view.identity orelse return error.InvalidSqlNamedType;
                        if (identity.id == input.source.?.id) source = .{ .id = identity.id, .origin_id = identity.origin_id, .generation = identity.generation };
                        break;
                    };
                };
            }
            input.source = source;
            break;
        };
        child.after_prepared_domain = null;
    }

    fn expandWork(self: *Builder, item: *Work) !planner.Expansion {
        if (item.expansion) |expansion| return expansion;
        if (self.control.table_triggers != null and item.dirty and !self.unique_only) return self.expandTriggeredWork(item);
        const plan = try self.bindingPlan(item.table);
        const view = item.table.view;
        var scratch = std.heap.ArenaAllocator.init(self.scratch_alloc orelse self.alloc);
        defer scratch.deinit();
        const temporary = scratch.allocator();
        var before: ?mapper.PreparedRelationalWrite = if (item.before) |row| try mapper.PreparedRelationalWrite.initTyped(temporary, temporary, temporary, false, item.key, row.json, null, view.tableSchema().*, view.physicalLayout(), row.json_null_fields, true) else null;
        defer if (before) |*row| row.deinit(temporary);
        const after_validator = if (view.validator()) |validator| (try self.preparationValidator(validator, item.table)).forDomainAdmission(if (item.after_domain_inputs) |inputs| .{ .schema_version = view.version(), .inputs = inputs, .complete_row = false } else null) else null;
        const preserve_domain = try @import("../schema/domain_handoff.zig").preserveFor(after_validator, item.after_prepared_domain, false);
        var after: ?mapper.PreparedRelationalWrite = if (item.after) |json| try mapper.PreparedRelationalWrite.initTyped(temporary, temporary, temporary, false, item.key, json, after_validator, view.tableSchema().*, view.physicalLayout(), item.after_json_null_fields, preserve_domain) else null;
        defer if (after) |*row| row.deinit(temporary);
        const materialize_after = if (view.validator()) |validator| validator.execution.domains != null or if (validator.execution.expressions) |expressions| expressions.bindings.len != 0 or expressions.modifier_ordinals.len != 0 else false else false;
        if (after) |*row| if (materialize_after) {
            // Cascading parent assignments and final participant writes must
            // use the same normalized row used to derive integrity claims.
            const normalized = try std.json.Stringify.valueAlloc(self.alloc, row.parsedValue(), .{});
            try self.charge(normalized.len);
            item.after = normalized;
            item.after_json_null_fields = try (try row.typedView(view.tableSchema().*, view.physicalLayout())).jsonNullFieldsAlloc(self.alloc);
            try self.chargeJsonNullFields(item.after_json_null_fields);
        };
        if (after != null) item.after_prepared_domain = try self.domainContract(item.table);
        item.after_domain_inputs = null;
        item.expansion = try plan.expand(self.alloc, &.{.{ .key = item.key, .before = if (before) |*row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .after = if (after) |*row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .repair = self.repairing(item.table.name) }});
        try self.charge(item.expansion.?.arena.queryCapacity());
        return item.expansion.?;
    }

    fn ownPreparedRow(self: *Builder, row: mapper.PreparedRelationalWrite) !*mapper.PreparedRelationalWrite {
        var owned = row;
        errdefer owned.deinit(self.alloc);
        const retained = owned.packed_row.len + if (owned.parsed) |value| value.arena.queryCapacity() else @as(usize, 0);
        try self.charge(retained);
        const pointer = try self.alloc.create(mapper.PreparedRelationalWrite);
        pointer.* = owned;
        try self.owned_prepared_rows.append(self.alloc, pointer);
        return pointer;
    }
    fn ensurePreparedBase(self: *Builder, item: *Work) !void {
        if (item.base_prepared_ready) return;
        if (item.before) |row| {
            const view = item.table.view;
            item.base_prepared = try self.ownPreparedRow(try mapper.PreparedRelationalWrite.initTyped(self.alloc, self.alloc, self.scratch_alloc orelse self.alloc, false, item.key, row.json, null, view.tableSchema().*, view.physicalLayout(), row.json_null_fields, true));
        }
        item.current_prepared = item.base_prepared;
        item.logical_before = item.base_prepared;
        item.base_prepared_ready = true;
    }
    fn beginTriggerMutation(self: *Builder, item: *Work, columns: []const []const u8, adopt: bool, candidate_prepared: bool) !void {
        if (self.control.table_triggers == null or self.unique_only) return;
        try self.ensurePreparedBase(item);
        item.logical_before = item.current_prepared;
        item.trigger_columns = try self.alloc.dupe([]const u8, columns);
        item.trigger_stage = null;
        item.trigger_adopt = adopt;
        item.trigger_candidate_prepared = candidate_prepared;
    }
    fn expandTriggeredWork(self: *Builder, item: *Work) !planner.Expansion {
        const provider = self.control.table_triggers orelse return error.SqlTriggerCoordinationRequired;
        try self.ensurePreparedBase(item);
        const view = item.table.view;
        const record = try self.metadataTable(item.table.name);
        var parsed: ?std.json.Parsed(std.json.Value) = if (item.after) |json| try std.json.parseFromSlice(std.json.Value, self.alloc, json, .{ .allocate = .alloc_always, .parse_numbers = false }) else null;
        defer if (parsed) |*value| value.deinit();
        const old_flags = if (item.logical_before) |row| try (try row.typedView(view.tableSchema().*, view.physicalLayout())).jsonNullFieldsAlloc(self.alloc) else &.{};
        const event: @import("../sql/trigger_definition.zig").Event = if (item.after == null) .delete else if (item.logical_before != null) .update else .insert;
        const prepared = try provider.before(provider.ptr, self.alloc, .{ .table = record, .key = item.key, .event = event, .before_parsed = if (item.logical_before) |row| .{ .value = row.parsedValue(), .json_null_fields = old_flags, .version = item.observed_version, .digest = item.observed_digest } else null, .after = if (parsed) |*value| &value.value else null, .json_null_fields = item.after_json_null_fields, .update_columns = item.trigger_columns, .candidate_prepared = item.trigger_candidate_prepared, .adopt_existing = item.trigger_adopt, .domain_admission = if (item.after_domain_inputs) |inputs| .{ .schema_version = view.version(), .inputs = inputs, .complete_row = false } else null });
        item.trigger_stage = prepared.stage;
        if (prepared.skipped) {
            item.current_prepared = item.logical_before;
            item.trigger_suppressed = !item.trigger_selected;
            if (!item.trigger_selected) {
                item.explicit = false;
                item.assignments.clearRetainingCapacity();
            }
        } else {
            item.trigger_selected = true;
            item.trigger_suppressed = false;
            item.current_prepared = if (parsed) |value| selected: {
                parsed = null; // initParsedTyped consumes the owned DOM on all paths.
                break :selected try self.ownPreparedRow(try mapper.PreparedRelationalWrite.initParsedTyped(self.alloc, self.scratch_alloc orelse self.alloc, false, item.key, item.after.?, null, view.tableSchema().*, view.physicalLayout(), prepared.json_null_fields, true, value));
            } else null;
        }
        if (item.current_prepared) |row| {
            item.after = try std.json.Stringify.valueAlloc(self.alloc, row.parsedValue(), .{});
            try self.charge(item.after.?.len);
            item.after_json_null_fields = try types.cloneJsonNullFields(self.alloc, try (try row.typedView(view.tableSchema().*, view.physicalLayout())).jsonNullFieldsAlloc(self.alloc));
            try self.chargeJsonNullFields(item.after_json_null_fields);
            item.after_prepared_domain = try self.domainContract(item.table);
        } else {
            item.after = null;
            item.after_json_null_fields = &.{};
            item.after_prepared_domain = null;
        }
        item.after_domain_inputs = null;
        const plan = try self.bindingPlan(item.table);
        item.expansion = try plan.expand(self.alloc, &.{.{ .key = item.key, .before = if (item.base_prepared) |row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .after = if (item.current_prepared) |row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .repair = self.repairing(item.table.name) }});
        try self.charge(item.expansion.?.arena.queryCapacity());
        item.event_expansion = try plan.expand(self.alloc, &.{.{ .key = item.key, .before = if (item.logical_before) |row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .after = if (item.current_prepared) |row| try row.typedView(view.tableSchema().*, view.physicalLayout()) else null, .repair = self.repairing(item.table.name) }});
        try self.charge(item.event_expansion.?.arena.queryCapacity());
        if (!prepared.skipped) {
            try self.recordReferenceDeltas(item.event_expansion.?);
            try provider.after(provider.ptr, prepared.stage);
        }
        return item.expansion.?;
    }

    /// Load each generation-bound reverse-reference page once. Event deltas
    /// update this statement-owned overlay rather than repeatedly scanning all
    /// previous row work whenever another ordered FK continuation runs.
    fn referenceState(self: *Builder, table: []const u8, address: planner.storage.Address) !*StatementState {
        if (self.reference_states.get(address)) |cached| {
            if (!std.mem.eql(u8, cached.table, table)) return error.InvalidIntegrityRecord;
            return &cached.state;
        }
        if (self.reference_states.count() >= 4096) return error.TransactionTooLarge;
        const cached = try self.alloc.create(ReferenceState);
        cached.* = .{ .table = table, .state = try self.statementState(table, address) };
        try self.reference_states.put(self.alloc, address, cached);
        return &cached.state;
    }
    fn recordReferenceDeltas(self: *Builder, expansion: planner.Expansion) !void {
        for (expansion.commands) |routed| switch (routed.command.operation) {
            .attach, .detach, .repair_detach => try self.applyStatementCommands(try self.referenceState(routed.table_name, routed.command.address), routed.command.address, &.{routed.command}, false),
            else => {},
        };
    }
    const OrderedForeignKey = struct {
        builder: *Builder,
        parent: *Work,
        transition: planner.ParentTransition,
        child: *Loaded,
        definition: native.ForeignKey,
        generation: planner.storage.Generation,
        fn run(raw: *anyopaque) !void {
            const job: *@This() = @ptrCast(@alignCast(raw));
            const self = job.builder;
            try self.control.ensureActive();
            const provider = self.control.table_triggers orelse return error.SqlTriggerCoordinationRequired;
            const action = if (job.parent.after == null) job.definition.on_delete else job.definition.on_update;
            const modifies = action == .cascade or action == .set_null;
            const event: @import("../sql/trigger_definition.zig").Event = if (action == .cascade and job.parent.after == null) .delete else .update;
            const record = try self.metadataTable(job.child.name);
            if (modifies) {
                _ = try self.outputIndex(job.child.name, job.child.view.version());
                const begin = provider.begin_statement orelse return error.SqlTriggerCoordinationRequired;
                try begin(provider.ptr, record, event, if (event == .update) job.definition.child_columns else &.{});
            }
            // Applying a child event updates the overlay. Keep this bounded
            // query's selected keys immutable while those updates are made.
            const state = try self.referenceState(job.parent.table.name, job.transition.address);
            const selected = try self.alloc.dupe(planner.storage.Reference, state.references.items);
            try self.charge(selected.len * @sizeOf(planner.storage.Reference));
            for (selected) |reference| {
                if (!std.mem.eql(u8, reference.child_table, job.child.name) or !std.mem.eql(u8, &reference.constraint_generation, &job.generation)) continue;
                try self.applyReference(job.parent, job.transition, reference);
            }
            if (modifies) {
                const end = provider.end_statement orelse return error.SqlTriggerCoordinationRequired;
                try end(provider.ptr, record, event, if (event == .update) job.definition.child_columns else &.{});
            }
        }
    };
    fn queueForeignKeyActions(self: *Builder, item: *Work, transition: planner.ParentTransition) !void {
        const provider = self.control.table_triggers orelse return error.SqlTriggerCoordinationRequired;
        const incoming = provider.incoming orelse return error.SqlTriggerCoordinationRequired;
        const queue = provider.queue_action orelse return error.SqlTriggerCoordinationRequired;
        const stage = item.trigger_stage orelse return error.InvalidSqlTriggerManifest;
        const parent = try self.alloc.create(Work);
        parent.* = item.*;
        if (item.logical_before) |old| parent.before = .{ .json = try std.json.Stringify.valueAlloc(self.alloc, old.parsedValue(), .{}), .version = item.observed_version, .expected_content_digest = item.observed_digest };
        for (try incoming(provider.ptr, try self.metadataTable(item.table.name))) |record| {
            const child = try self.load(record.name);
            for (child.foreign) |definition| {
                if (!std.mem.eql(u8, definition.parent_table, item.table.name)) continue;
                const target = try @import("../schema/relational_foreign_key_target.zig").resolveUnique(item.table.uniques, definition.parent_columns);
                const parent_binding = item.table.catalog.find(.unique, target.name) orelse return error.PreparedGenerationChanged;
                if (!std.mem.eql(u8, &parent_binding.generation, &transition.address.generation)) continue;
                const binding = child.catalog.find(.foreign_key, definition.name) orelse return error.PreparedGenerationChanged;
                const job = try self.alloc.create(OrderedForeignKey);
                job.* = .{ .builder = self, .parent = parent, .transition = transition, .child = child, .definition = definition, .generation = binding.generation };
                try self.charge(@sizeOf(OrderedForeignKey));
                try queue(provider.ptr, stage, .{ .child_table_id = child.table_id, .allocation = binding.allocation, .ptr = job, .run = OrderedForeignKey.run });
            }
        }
    }
    fn completeTriggeredChild(self: *Builder, item: *Work) !void {
        if (self.control.table_triggers == null) return;
        _ = try self.expandWork(item);
        item.parent_expanded = true;
        const event = item.event_expansion orelse return error.InvalidIntegrityRecord;
        for (event.parents) |transition| try self.expandParent(item, transition);
    }

    fn childStillReferences(self: *Builder, item: *Work, definition: native.ForeignKey, address: planner.storage.Address, final_row: bool) !bool {
        const after = item.after orelse return false;
        // Explicit moves sever their old relationship. A row already moved by
        // another cascading edge still participates in its original edges, so
        // contradictory cascades are detected rather than silently skipped.
        const json = if (final_row or self.control.table_triggers != null) after else if (item.explicit) item.explicit_after orelse return false else if (item.before) |before| before.json else after;
        const view = item.table.view;
        var row = try mapper.PreparedRelationalWrite.init(self.alloc, item.key, json, null, view.tableSchema().*, view.physicalLayout());
        defer row.deinit(self.alloc);
        const keys = try self.alloc.alloc(native.RelationalIndexKey, definition.child_columns.len);
        for (keys, definition.child_columns) |*key, column| key.* = .{ .column = column };
        var tuple_plan = try @import("../storage/db/relational/indexes/keys.zig").TuplePlan.init(self.alloc, view.tableSchema().*, view.physicalLayout(), keys);
        defer tuple_plan.deinit();
        var tuple = try tuple_plan.encodeAlloc(self.alloc, try row.typedView(view.tableSchema().*, view.physicalLayout()));
        defer tuple.deinit(self.alloc);
        if (tuple.has_null) return false;
        return std.meta.eql(address, try planner.storage.Address.init(address.generation, tuple.bytes));
    }

    fn applyReference(self: *Builder, parent: *Work, transition: planner.ParentTransition, reference: planner.storage.Reference) !void {
        const child_table = try self.load(reference.child_table);
        const binding = child_table.catalog.findGeneration(reference.constraint_generation) orelse return error.PreparedGenerationChanged;
        if (binding.definition.kind != .foreign_key or !std.mem.eql(u8, binding.definition.name, reference.constraint_name)) return error.InvalidIntegrityRecord;
        var parsed = try record_reader.parseFromSlice(native.ForeignKey, self.alloc, binding.definition.payload, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const definition = parsed.value;
        if (!std.mem.eql(u8, definition.parent_table, parent.table.name)) return error.InvalidIntegrityRecord;
        const action = if (parent.after == null) definition.on_delete else definition.on_update;
        if (action == .restrict and definition.match != .partial) return;
        const child = try self.getWork(child_table, reference.child_key);
        if (definition.match == .partial) {
            const child_value = child.after orelse return;
            const parent_value = if (parent.before) |before| before.json else return error.InvalidIntegrityRecord;
            if (!try self.partialMatches(child_table, child_value, parent.table, parent_value, definition)) return;
            if (self.partial_rechecks.items.len >= 4096) return error.TransactionTooLarge;
            const copied = try std.json.Stringify.valueAlloc(self.alloc, definition, .{});
            const owned_definition = try record_reader.parseFromSliceLeaky(native.ForeignKey, self.alloc, copied, .{ .allocate = .alloc_always });
            const dependency: planner.PartialDependency = .{
                .definition = owned_definition,
                .parent_generation = transition.address.generation,
                .reference = .{ .child_table = child.table.name, .child_key = child.key, .constraint_name = owned_definition.name, .constraint_generation = reference.constraint_generation },
                .before = if (child.before) |before| before.json else null,
                .after = child.after,
                .repair = self.repairing(child.table.name),
            };
            try self.partial_rechecks.append(self.alloc, .{ .child = child, .dependency = dependency });
            const witnesses = try self.partialWitnesses(dependency, child.after, true);
            if (!witnesses.required or witnesses.values.len != 0) return;
            // Referential actions apply only when the final compatible
            // witness disappears, not whenever one of several parents moves.
            if (action == .restrict) return error.ForeignKeyReferenced;
            if (action == .no_action) return;
        }
        if (action == .no_action) {
            // A public mutation request is one statement/transaction boundary.
            // NO ACTION observes its complete final row set (also for an
            // initially deferred declaration), whereas RESTRICT never detaches
            // an unchanged relationship to make a parent replacement legal.
            // Keep only owned generation-bound data after the bounded ref page
            // is released; the final commands are retained by participant 2PC.
            if (self.final_references.items.len >= 4096) return error.TransactionTooLarge;
            const copied = try std.json.Stringify.valueAlloc(self.alloc, definition, .{});
            const owned_definition = try record_reader.parseFromSliceLeaky(native.ForeignKey, self.alloc, copied, .{ .allocate = .alloc_always });
            try self.final_references.append(self.alloc, .{ .child = child, .definition = owned_definition, .address = transition.address, .reference = .{
                .child_table = child.table.name,
                .child_key = child.key,
                .constraint_name = owned_definition.name,
                .constraint_generation = reference.constraint_generation,
            } });
            return;
        }
        // An explicit mutation may already move/delete this child. A stale
        // reverse reference may not force a mutation of its new relationship.
        if (definition.match != .partial and !try self.childStillReferences(child, definition, transition.address, false)) return;
        if (action == .cascade and parent.after == null) {
            try self.beginTriggerMutation(child, &.{}, false, true);
            child.after = null;
            try self.enqueue(child);
            try self.completeTriggeredChild(child);
            return;
        }
        try self.beginTriggerMutation(child, definition.child_columns, false, true);
        var child_json = try std.json.parseFromSliceLeaky(std.json.Value, self.alloc, child.after.?, .{ .allocate = .alloc_always, .parse_numbers = false });
        // Parsed values are retained in the shared request arena by assignments.
        const object = &child_json.object;
        const parent_json: ?std.json.Value = if (parent.after) |json| try std.json.parseFromSliceLeaky(std.json.Value, self.alloc, json, .{ .allocate = .alloc_always, .parse_numbers = false }) else null;
        var changed = false;
        for (definition.child_columns, definition.parent_columns) |child_column, parent_column| {
            // MATCH PARTIAL's NULL components are wildcards, not assignments.
            // CASCADE only transports components the child actually supplies.
            if (definition.match == .partial and action == .cascade and (object.get(child_column) orelse .null) == .null) continue;
            const next: std.json.Value = if (action == .set_null) .null else parent_json.?.object.get(parent_column) orelse return error.InvalidIntegrityRecord;
            if (self.control.table_triggers == null) if (child.assignments.get(child_column)) |prior| {
                if (!try assignmentEqual(child.table, child_column, prior, next)) return error.ForeignKeyActionConflict;
            };
            const existing = object.get(child_column) orelse .null;
            if (try assignmentEqual(child.table, child_column, existing, next)) continue;
            try self.domainAction(child, object, child_column, parent, parent_column, action == .cascade);
            try child.assignments.put(self.alloc, try self.alloc.dupe(u8, child_column), next);
            try object.put(self.alloc, child_column, next);
            changed = true;
        }
        if (changed) {
            child.after = try std.json.Stringify.valueAlloc(self.alloc, child_json, .{});
            try self.charge(child.after.?.len);
            try self.enqueue(child);
            try self.completeTriggeredChild(child);
        }
    }

    const StatementState = struct {
        claim: ?planner.storage.Claim = null,
        references: std.ArrayList(planner.storage.Reference) = .empty,
    };

    fn sameReference(a: planner.storage.Reference, b: planner.storage.Reference) bool {
        return std.mem.eql(u8, a.child_table, b.child_table) and std.mem.eql(u8, a.child_key, b.child_key) and
            std.mem.eql(u8, a.constraint_name, b.constraint_name) and std.mem.eql(u8, &a.constraint_generation, &b.constraint_generation);
    }

    fn deferredReference(self: *Builder, reference: planner.storage.Reference) !bool {
        const child = try self.load(reference.child_table);
        const binding = child.catalog.findGeneration(reference.constraint_generation) orelse return error.PreparedGenerationChanged;
        if (binding.definition.kind != .foreign_key) return error.InvalidIntegrityRecord;
        const definition = try record_reader.parseFromSliceLeaky(native.ForeignKey, self.alloc, binding.definition.payload, .{ .ignore_unknown_fields = true });
        return native.ConstraintTiming.isDeferred(self.constraint_timing, reference.constraint_generation, definition.deferrable, definition.timing);
    }

    fn applyStatementCommands(self: *Builder, state: *StatementState, address: planner.storage.Address, commands: []const planner.storage.Command, validate: bool) !void {
        for (0..5) |phase| for (commands) |command| {
            if (!std.meta.eql(address, command.address)) continue;
            const command_phase: usize = switch (command.operation) {
                .detach, .repair_detach => 0,
                .compare_claim, .check_owner => 1,
                .release, .repair_release => 2,
                .establish => 3,
                .attach, .attach_historical => 4,
                else => return error.InvalidIntegrityCommand,
            };
            if (phase != command_phase) continue;
            switch (command.operation) {
                .detach, .repair_detach => |reference| {
                    var i: usize = 0;
                    while (i < state.references.items.len) {
                        if (sameReference(reference, state.references.items[i])) _ = state.references.swapRemove(i) else i += 1;
                    }
                },
                .check_owner => |owner| if (validate) {
                    const claim = state.claim orelse return error.ForeignKeyParentMissing;
                    if (!std.mem.eql(u8, claim.parent_table, owner.parent_table) or !std.mem.eql(u8, claim.parent_key, owner.parent_key)) return error.UniqueConstraintViolation;
                },
                // This predicate fences physical pre-transaction state. The
                // statement overlay may already contain this transaction's
                // writes; native preparation validates it before any writes.
                .compare_claim => {},
                .release, .repair_release => |owner| {
                    if (command.operation == .repair_release) {
                        const current = state.claim orelse continue;
                        if (!std.mem.eql(u8, current.parent_table, owner.parent_table) or !std.mem.eql(u8, current.parent_key, owner.parent_key)) continue;
                    }
                    if (validate and state.references.items.len != 0) return error.ForeignKeyReferenced;
                    state.claim = null;
                },
                .establish => |claim| {
                    if (validate) if (state.claim) |old| {
                        if (!std.mem.eql(u8, old.parent_table, claim.parent_table) or !std.mem.eql(u8, old.parent_key, claim.parent_key)) return error.UniqueConstraintViolation;
                    };
                    state.claim = claim;
                },
                .attach_historical => return error.InvalidIntegrityCommand,
                .attach => |reference| {
                    if (validate and !try self.deferredReference(reference)) {
                        const claim = state.claim orelse return error.ForeignKeyParentMissing;
                        if (claim.state != .live) return error.ForeignKeyActionInProgress;
                    }
                    const found = for (state.references.items) |old| {
                        if (sameReference(reference, old)) break true;
                    } else false;
                    if (!found) try state.references.append(self.alloc, reference);
                },
                else => unreachable,
            }
        };
    }

    fn statementState(self: *Builder, table: []const u8, address: planner.storage.Address) !StatementState {
        return self.statementStateFenced(table, address, null, null);
    }

    fn statementStateFenced(self: *Builder, table: []const u8, address: planner.storage.Address, schema_version: ?u32, generation_set: ?planner.storage.Digest) !StatementState {
        var state: StatementState = .{};
        var continuation: ?[]const u8 = null;
        var count: usize = 0;
        while (true) {
            const query = if (schema_version != null)
                try std.json.Stringify.valueAlloc(self.alloc, .{ .kind = "references", .address = address, .after = continuation, .limit = @as(u32, 128), .schema_version = schema_version, .generation_set = generation_set }, .{})
            else
                try std.json.Stringify.valueAlloc(self.alloc, .{ .kind = "references", .address = address, .after = continuation, .limit = @as(u32, 128) }, .{});
            var response = (try self.lookup(table, &address.routing, .{ .relational_integrity_jobs_json = query })) orelse break;
            defer response.deinit(self.alloc);
            try self.charge(response.json.len);
            const page = try record_reader.parseFromSliceLeaky(struct { address: planner.storage.Address, claim: planner.storage.Claim, references: []const planner.storage.Reference, next: ?[]const u8 = null }, self.alloc, response.json, .{ .allocate = .alloc_always });
            if (!std.meta.eql(page.address, address)) return error.InvalidIntegrityRecord;
            state.claim = page.claim;
            count += page.references.len + 1;
            if (count > 4096) return error.TransactionTooLarge;
            try state.references.appendSlice(self.alloc, page.references);
            const next = page.next orelse break;
            if (continuation) |old| if (std.mem.eql(u8, old, next)) return error.InvalidIntegrityContinuation;
            continuation = next;
        }
        for (self.previous) |request| if (std.mem.eql(u8, request.table_name, table)) try self.applyStatementCommands(&state, address, request.integrity_commands, false);
        return state;
    }

    fn temporalProbe(self: *Builder, table: []const u8, address: planner.storage.Address, commands: []const planner.storage.Command, schema_version: ?u32, generation_set: ?planner.storage.Digest) !void {
        var batches: std.ArrayList([]const planner.storage.Command) = .empty;
        for (self.previous) |previous| {
            if (!std.mem.eql(u8, previous.table_name, table)) continue;
            const batch = try temporalGroupCommands(self.alloc, address, previous.integrity_commands);
            if (batch.len != 0) try batches.append(self.alloc, batch);
        }
        const current = try temporalGroupCommands(self.alloc, address, commands);
        if (current.len == 0) return error.InvalidIntegrityCommand;
        try batches.append(self.alloc, current);
        const definition = try self.load(table);
        if (self.unpublished) {
            if (schema_version != null and schema_version.? != definition.view.version()) return error.PreparedGenerationChanged;
            if (generation_set) |expected| if (!std.mem.eql(u8, &expected, &@import("../storage/db/relational/integrity/activation_contract.zig").generationSet(definition.catalog))) return error.PreparedGenerationChanged;
            return EmptyGeneration.validate(self.alloc, batches.items);
        }
        const query = try temporalProbeQuery(self.alloc, address, schema_version orelse definition.view.version(), generation_set orelse @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(definition.catalog), batches.items);
        try self.charge(query.len);
        var response = (try self.lookup(table, &address.routing, .{ .relational_integrity_jobs_json = query })) orelse return error.IntegrityCatalogUnavailable;
        defer response.deinit(self.alloc);
        try self.charge(response.json.len);
        const result = try record_reader.parseFromSliceLeaky(struct { validated: bool, address: planner.storage.Address }, self.alloc, response.json, .{});
        if (!result.validated or !std.meta.eql(result.address, address)) return error.InvalidIntegrityRecord;
    }

    fn temporalGroupCommands(a: Allocator, address: planner.storage.Address, input: []const planner.storage.Command) ![]const planner.storage.Command {
        var selected: std.ArrayList(planner.storage.Command) = .empty;
        for (input) |command| {
            if (!std.meta.eql(command.address, address)) continue;
            if (!command.isTemporal()) return error.InvalidIntegrityCommand;
            try selected.append(a, command);
        }
        return selected.toOwnedSlice(a);
    }

    fn validateStatement(self: *Builder) !void {
        var seen: std.AutoHashMapUnmanaged(planner.storage.Address, void) = .empty;
        for (self.output.items, self.command_lists.items) |table, commands| {
            // Small statements use the short existing phase walk. Index the
            // address once for larger COPY batches, where scanning each full
            // command list for each independent key is quadratic.
            var by_address: std.AutoHashMapUnmanaged(planner.storage.Address, std.ArrayList(planner.storage.Command)) = .empty;
            if (commands.items.len >= 128) {
                for (commands.items) |command| {
                    const entry = try by_address.getOrPut(self.alloc, command.address);
                    if (!entry.found_existing) entry.value_ptr.* = .empty;
                    try entry.value_ptr.append(self.alloc, command);
                }
            }
            for (commands.items) |command| {
                if ((try seen.getOrPut(self.alloc, command.address)).found_existing) continue;
                if (try self.deferredUnique(table.table_name, command.address)) continue;
                const selected = if (by_address.get(command.address)) |group| group.items else commands.items;
                if (command.isTemporal()) {
                    try self.temporalProbe(table.table_name, command.address, selected, null, null);
                    continue;
                }
                var state = try self.statementState(table.table_name, command.address);
                try self.applyStatementCommands(&state, command.address, selected, true);
            }
        }
    }

    fn deferredUnique(self: *Builder, name: []const u8, address: planner.storage.Address) !bool {
        if (!self.statement) return false;
        const table = try self.load(name);
        for (table.uniques) |unique| {
            const binding = table.catalog.find(.unique, unique.name) orelse return error.PreparedGenerationChanged;
            if (std.mem.eql(u8, &binding.generation, &address.generation)) return native.ConstraintTiming.isDeferred(self.constraint_timing, binding.generation, unique.deferrable, unique.timing);
        }
        return false;
    }

    fn expandParent(self: *Builder, item: *Work, transition: planner.ParentTransition) anyerror!void {
        if (self.control.table_triggers != null and !self.unique_only) return self.queueForeignKeyActions(item, transition);
        if (self.statement) {
            // Deferrable UNIQUE keys cannot be FK targets. Intermediate
            // duplicate owners live only in the session's guarded row overlay;
            // COMMIT derives and validates the complete native claim delta.
            if (try self.deferredUnique(item.table.name, transition.address)) return;
            const state = try self.statementState(item.table.name, transition.address);
            for (state.references.items) |reference| try self.applyReference(item, transition, reference);
            return;
        }
        var continuation: ?[]const u8 = null;
        var pages: usize = 0;
        while (true) {
            pages += 1;
            if (pages > 4096) return error.TransactionTooLarge;
            const request = try std.json.Stringify.valueAlloc(self.alloc, .{ .kind = "references", .address = transition.address, .after = continuation, .limit = @as(u32, 128) }, .{});
            var response = (try self.lookup(item.table.name, &transition.address.routing, .{ .relational_integrity_jobs_json = request })) orelse {
                if (self.repairing(item.table.name)) return;
                return error.ForeignKeyParentMissing;
            };
            defer response.deinit(self.alloc);
            try self.charge(response.json.len);
            var page = try record_reader.parseFromSlice(struct { address: planner.storage.Address, claim: planner.storage.Claim, references: []const planner.storage.Reference, next: ?[]const u8 = null }, self.alloc, response.json, .{ .allocate = .alloc_always });
            // References copied into work own their selected bytes; continuation
            // is copied below before releasing this independently bounded page.
            defer page.deinit();
            if (!std.meta.eql(page.value.address, transition.address)) return error.InvalidIntegrityRecord;
            if (!std.mem.eql(u8, page.value.claim.parent_table, item.table.name) or !std.mem.eql(u8, page.value.claim.parent_key, item.key)) {
                if (self.repairing(item.table.name)) return;
                return error.InvalidIntegrityRecord;
            }
            for (page.value.references) |reference| try self.applyReference(item, transition, reference);
            const next = page.value.next orelse break;
            if (continuation) |previous| if (std.mem.eql(u8, previous, next)) return error.InvalidIntegrityContinuation;
            continuation = try self.alloc.dupe(u8, next);
        }
    }

    pub fn deinit(self: *Builder) void {
        if (self.read_view) |view| view.deinit();
        for (self.owned_prepared_rows.items) |row| row.deinit(self.alloc);
        for (self.loaded.items) |table| {
            if (table.plan) |*plan| plan.deinit();
            table.view.release();
            table.catalog.deinit();
        }
    }

    fn metadataTable(self: *Builder, name: []const u8) !TableRecord {
        if (self.control.table_triggers) |provider| if (provider.table_record) |resolve| if (try resolve(provider.ptr, name)) |record| return record;
        for (self.metadata) |table| if (std.mem.eql(u8, name, table.name)) return table;
        return error.TableNotFound;
    }

    fn load(self: *Builder, name: []const u8) !*Loaded {
        for (self.loaded.items) |table| if (std.mem.eql(u8, name, table.name)) return table;
        const record = try self.metadataTable(name);
        if (record.schema_json.len == 0) return error.ForeignKeyTargetNotUnique;
        var validator = try schema_api.CompiledTableValidator.init(self.alloc, record.schema_json);
        var validator_owned = true;
        defer if (validator_owned) validator.deinit(self.alloc);
        const runtime = try schema_api.deriveRuntimeTableSchema(self.alloc, validator.schema);
        var runtime_owned = true;
        defer if (runtime_owned) schema.freeSchema(self.alloc, runtime);
        const epoch = try registry.Epoch.createOwnedValidated(self.alloc, runtime, validator);
        runtime_owned = false;
        validator_owned = false;
        var view: registry.SchemaView = .{ .epoch = epoch };
        errdefer view.release();
        const native_schema = try schema.serializeSchema(self.alloc, view.tableSchema().*);
        defer self.alloc.free(native_schema);
        var schema_digest: planner.storage.Digest = undefined;
        std.crypto.hash.Blake3.hash(native_schema, &schema_digest, .{});
        const checks_digest: [32]u8 = if (view.validator().?.execution.checks) |checks| checks.validationFingerprint() else @splat(0);
        const expected = try declarations.definitionFingerprints(self.alloc, view.validator().?.schema, view.tableSchema().*);
        defer declarations.freeDefinitions(self.alloc, expected);
        const bytes = if (self.unpublished) private: {
            const declared = view.validator().?.schema;
            if (declared.foreign_keys != null or declared.sql_partition != null or declared.sql_triggers != null)
                return error.UnsupportedSqlExecution;
            var initial = try catalog.prepareWithChecks(self.alloc, null, try catalog.incarnationFromTableId(record.table_id), view.version(), schema_digest, expected, checks_digest);
            defer initial.deinit();
            break :private try self.alloc.dupe(u8, initial.value);
        } else try self.fetchCatalog(record, view.version());
        defer self.alloc.free(bytes);
        var bindings = try catalog.decode(self.alloc, bytes);
        errdefer bindings.deinit();
        if (bindings.schema_version != view.version() or !std.mem.eql(u8, &bindings.incarnation, &(try catalog.incarnationFromTableId(record.table_id)))) return error.PreparedGenerationChanged;
        if (!std.mem.eql(u8, &schema_digest, &bindings.schema_digest) or
            !std.mem.eql(u8, &checks_digest, &bindings.checks_digest)) return error.PreparedGenerationChanged;
        for (expected) |definition| {
            const binding = bindings.find(definition.kind, definition.name) orelse return error.PreparedGenerationChanged;
            if (!std.mem.eql(u8, &binding.definition.fingerprint, &definition.fingerprint)) return error.PreparedGenerationChanged;
        }
        const table = try self.alloc.create(Loaded);
        table.* = .{
            .name = try self.alloc.dupe(u8, record.name),
            .view = view,
            .table_id = record.table_id,
            .persistence = record.sql_persistence,
            .catalog = bindings,
            .catalog_digest = @import("../storage/db/relational/schema_change/schema_owner_contract.zig").hash(bytes),
            .uniques = try view.validator().?.schema.relationalUniqueDefinitions(self.alloc),
            .foreign = try view.validator().?.schema.relationalForeignKeyDefinitions(self.alloc),
        };
        try self.loaded.append(self.alloc, table);
        return table;
    }

    fn fetchCatalog(self: *Builder, record: TableRecord, version: u32) ![]const u8 {
        // Route by the exact first-range boundary, like integrityCatalog().
        // Private reads carry their operation in options, never a synthetic
        // document key that can select a different owner or transport path.
        var response = (try self.lookup(record.name, "", .{ .relational_integrity_catalog = true })) orelse return error.IntegrityCatalogUnavailable;
        defer response.deinit(self.alloc);
        var envelope = try record_reader.parseFromSlice(struct { catalog: []const u8, schema_version: u32, table_id: []const u8 }, self.alloc, response.json, .{});
        defer envelope.deinit();
        if (envelope.value.schema_version != version or (std.fmt.parseInt(u64, envelope.value.table_id, 10) catch return error.InvalidIntegrityCatalog) != record.table_id) return error.PreparedGenerationChanged;
        const size = std.base64.standard.Decoder.calcSizeForSlice(envelope.value.catalog) catch return error.InvalidIntegrityCatalog;
        if (size > catalog.max_catalog_bytes) return error.InvalidIntegrityCatalog;
        const bytes = try self.alloc.alloc(u8, size);
        errdefer self.alloc.free(bytes);
        std.base64.standard.Decoder.decode(bytes, envelope.value.catalog) catch return error.InvalidIntegrityCatalog;
        return bytes;
    }

    fn bindingPlan(self: *Builder, table: *Loaded) !*planner.Plan {
        if (table.plan == null) table.plan = try self.bindingPlanSelected(table, true, !self.unique_only);
        return &table.plan.?;
    }

    fn bindingPlanSelected(self: *Builder, table: *Loaded, with_unique: bool, with_foreign: bool) !planner.Plan {
        return self.bindingPlanFiltered(table, with_unique, with_foreign, null);
    }

    fn bindingPlanFiltered(self: *Builder, table: *Loaded, with_unique: bool, with_foreign: bool, retirement: ?@import("../storage/db/relational/integrity/retirement_contract.zig").Progress) !planner.Plan {
        return self.bindingPlanSelection(table, with_unique, with_foreign, retirement, null);
    }

    fn bindingPlanSelection(self: *Builder, table: *Loaded, with_unique: bool, with_foreign: bool, retirement: ?@import("../storage/db/relational/integrity/retirement_contract.zig").Progress, validation_names: ?[]const []const u8) !planner.Plan {
        const unique_defs = if (with_unique) table.uniques else &.{};
        const foreign_defs = if (with_foreign) table.foreign else &.{};
        var uniques = std.ArrayList(planner.UniqueBinding).empty;
        for (unique_defs) |definition| {
            const generation = (table.catalog.find(.unique, definition.name) orelse return error.PreparedGenerationChanged).generation;
            if (retirement) |selection| if (!selection.includes(generation)) continue;
            try uniques.append(self.alloc, .{ .generation = generation, .definition = definition });
        }
        var foreign = std.ArrayList(planner.ForeignBinding).empty;
        for (foreign_defs) |definition| {
            if (validation_names) |names| {
                const selected = for (names) |name| {
                    if (std.mem.eql(u8, name, definition.name)) break true;
                } else false;
                if (!selected) continue;
            }
            const generation = (table.catalog.find(.foreign_key, definition.name) orelse return error.PreparedGenerationChanged).generation;
            if (retirement) |selection| if (!selection.includes(generation)) continue;
            const parent = try self.load(definition.parent_table);
            const target = try @import("../schema/relational_foreign_key_target.zig").resolveUnique(parent.uniques, definition.parent_columns);
            var statement_definition = definition;
            if (self.statement) statement_definition.timing = if (native.ConstraintTiming.isDeferred(self.constraint_timing, generation, definition.deferrable, definition.timing)) .deferred else .immediate;
            // A deferred MATCH FULL mixed-null value is an outstanding
            // commit obligation, not a statement-time rejection. Its exact
            // declaration remains pinned in the catalog and final planner.
            if (self.statement and statement_definition.timing == .deferred and definition.match == .full) statement_definition.match = .simple;
            try foreign.append(self.alloc, .{
                .generation = generation,
                .parent_generation = (parent.catalog.find(.unique, target.name) orelse return error.PreparedGenerationChanged).generation,
                .definition = statement_definition,
                .parent = parent.view,
                .parent_unique = target,
            });
        }
        return planner.Plan.init(self.alloc, table.name, table.view, uniques.items, foreign.items);
    }

    fn outputIndex(self: *Builder, table_name: []const u8, version: u32) !usize {
        const loaded = try self.load(table_name);
        const generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(loaded.catalog);
        for (self.output.items, 0..) |*table, i| if (std.mem.eql(u8, table.table_name, table_name)) {
            if (table.relational_schema_version) |old| if (old != version) return error.PreparedGenerationChanged;
            table.relational_schema_version = version;
            table.relational_integrity_generation_set = generation_set;
            return i;
        };
        try self.output.append(self.alloc, .{ .table_name = table_name, .commit_requires = self.default_commit_requires, .default_commit_requires = self.default_commit_requires, .relational_schema_version = version, .relational_integrity_generation_set = generation_set });
        try self.command_lists.append(self.alloc, .empty);
        try self.predicate_lists.append(self.alloc, .empty);
        return self.output.items.len - 1;
    }

    fn appendCommand(self: *Builder, table_name: []const u8, command: planner.storage.Command) !void {
        const target = try self.load(table_name);
        const i = try self.outputIndex(table_name, target.view.version());
        try self.command_lists.items[i].append(self.alloc, command);
    }

    fn appendPredicate(self: *Builder, table_index: usize, key: []const u8, version: u64, digest: ?[32]u8) !void {
        const predicates = &self.predicate_lists.items[table_index];
        for (predicates.items) |*old| if (std.mem.eql(u8, old.key, key)) {
            if (old.expected_version != version) return error.VersionConflict;
            if (old.expected_content_digest) |expected| {
                if (digest) |observed| if (!std.mem.eql(u8, &expected, &observed)) return error.VersionConflict;
            } else old.expected_content_digest = digest;
            return;
        };
        try predicates.append(self.alloc, .{ .key = try self.alloc.dupe(u8, key), .expected_version = version, .expected_content_digest = digest });
    }
};

/// Metadata comes from one request catalog snapshot. The independently fetched
/// durable generation catalog is checked against its table incarnation, schema
/// version and definition fingerprints; a concurrent publication fails closed.
pub fn prepare(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest) !Prepared {
    return prepareControlled(alloc, source, metadata, requests, .{});
}

pub fn prepareControlled(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext) !Prepared {
    return prepareMode(alloc, source, metadata, requests, request_control, &.{});
}

fn prepareMode(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8) !Prepared {
    return prepareModeInternal(alloc, source, metadata, requests, request_control, repair_tables, false, &.{}, false);
}

fn prepareModeInternal(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool) !Prepared {
    return prepareModeWithTiming(alloc, source, metadata, requests, request_control, repair_tables, statement, previous, validate_statement, &.{});
}

fn prepareModeRouted(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool) !Prepared {
    return prepareModeRoutedWithTiming(alloc, source, metadata, ranges, requests, request_control, repair_tables, statement, previous, validate_statement, &.{}, null);
}

fn prepareModeWithTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool, modes: []const native.ConstraintTiming) !Prepared {
    return prepareModeRoutedWithTiming(alloc, source, metadata, &.{}, requests, request_control, repair_tables, statement, previous, validate_statement, modes, null);
}

fn prepareModeRoutedWithTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool, modes: []const native.ConstraintTiming, repair_admission: ?RepairAdmission) !Prepared {
    return prepareModeRoutedWithEvents(alloc, source, metadata, ranges, requests, request_control, repair_tables, statement, previous, validate_statement, modes, repair_admission, &.{});
}

fn prepareModeRoutedWithEvents(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool, modes: []const native.ConstraintTiming, repair_admission: ?RepairAdmission, events: []const contract.TableCommitRequest) !Prepared {
    return prepareModeSelected(alloc, source, metadata, ranges, requests, request_control, repair_tables, statement, previous, validate_statement, modes, repair_admission, events, false);
}

fn prepareModeSelected(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool, modes: []const native.ConstraintTiming, repair_admission: ?RepairAdmission, events: []const contract.TableCommitRequest, unique_only: bool) !Prepared {
    return prepareSelected(alloc, source, metadata, ranges, requests, request_control, repair_tables, statement, previous, validate_statement, modes, repair_admission, events, unique_only, false);
}

fn prepareSelected(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request_control: RequestContext, repair_tables: []const []const u8, statement: bool, previous: []const contract.TableCommitRequest, validate_statement: bool, modes: []const native.ConstraintTiming, repair_admission: ?RepairAdmission, events: []const contract.TableCommitRequest, unique_only: bool, unpublished: bool) !Prepared {
    const producer = try contract.transactionProducer(requests);
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .ranges = ranges, .control = try boundedControl(request_control), .repair_tables = repair_tables, .repair_admission = repair_admission, .statement = statement, .previous = previous, .constraint_timing = modes, .unique_only = unique_only, .unpublished = unpublished };
    defer builder.deinit();
    for (requests) |request| builder.default_commit_requires = types.CommitRequires.strongest(builder.default_commit_requires, request.default_commit_requires);
    try builder.output.appendSlice(builder.alloc, requests);
    for (builder.output.items) |*table| if (table.commit_requires == null) {
        table.commit_requires = builder.default_commit_requires;
    };
    for (requests) |request| {
        var commands: std.ArrayList(planner.storage.Command) = .empty;
        for (request.integrity_commands) |command| {
            if (command.operation != .compare_claim) return error.InvalidIntegrityCommand;
            try commands.append(builder.alloc, command);
        }
        try builder.command_lists.append(builder.alloc, commands);
        var predicates = std.ArrayList(types.TransactionVersionPredicate).empty;
        try predicates.appendSlice(builder.alloc, request.predicates);
        try builder.predicate_lists.append(builder.alloc, predicates);
    }
    var requested_tables = std.StringHashMapUnmanaged(void).empty;
    for (requests) |request| {
        if ((try requested_tables.getOrPut(builder.alloc, request.table_name)).found_existing) return error.InvalidBatchRequest;
    }
    // Publication state and ordered parent retirement events are distinct.
    var parent_events: std.ArrayList(*Work) = .empty;
    var event_rows: usize = 0;
    for (if (events.len == 0) requests else events) |request| {
        try builder.control.ensureActive();
        if (!requested_tables.contains(request.table_name)) return error.InvalidBatchRequest;
        const count = request.writes.len +| request.deletes.len;
        if (events.len != 0) {
            if (count > 4096 -| event_rows) return error.TransactionTooLarge;
            event_rows += count;
        }
        if (request.integrity.len != 0 or request.relational_activation != null or request.relational_repair) return error.InvalidBatchRequest;
        if (request.integrity_commands.len != 0 and request.relational_integrity_generation_set == null) return error.InvalidBatchRequest;
        const record = try builder.metadataTable(request.table_name);
        if (record.schema_json.len == 0) continue;
        var declaration = try schema_api.parseValidatedTableSchema(builder.alloc, record.schema_json);
        defer declaration.deinit(builder.alloc);
        if (!unpublished and !hasSequenceDefaults(declaration) and declaration.unique_constraints == null and declaration.foreign_keys == null and ((repair_tables.len == 0 and repair_admission == null) or declaration.checks == null)) continue;
        if (request.transforms.len != 0) return error.UnsupportedOperation;
        const table = try builder.load(request.table_name);
        if (request.relational_integrity_generation_set) |expected| {
            const current = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog);
            if (!std.mem.eql(u8, &expected, &current)) return error.CatalogGenerationChanged;
        }
        _ = try builder.outputIndex(table.name, table.view.version());
        var writes = std.StringHashMapUnmanaged(?types.TransactionWrite).empty;
        for (request.writes) |write| try writes.put(builder.alloc, write.key, write);
        for (request.deletes) |key| try writes.put(builder.alloc, key, null);
        if (writes.count() > 4096) return error.TransactionTooLarge;
        const keys = try builder.alloc.alloc([]const u8, writes.count());
        var key_it = writes.keyIterator();
        for (keys) |*key| key.* = key_it.next().?.*;
        try builder.preloadWork(table, keys);
        var it = writes.iterator();
        while (it.next()) |entry| {
            const item = try builder.getWork(table, entry.key_ptr.*);
            if (builder.control.table_triggers) |provider| try builder.beginTriggerMutation(item, &.{}, provider.reuse_explicit, provider.reuse_explicit);
            item.explicit = true;
            item.after = if (entry.value_ptr.*) |write| write.value else null;
            item.after_json_null_fields = if (entry.value_ptr.*) |write| write.json_null_fields else &.{};
            item.after_prepared_domain = if (entry.value_ptr.*) |write| write.prepared_domain else null;
            item.after_domain_inputs = null;
            try builder.enqueue(item);
            // Materialize volatile defaults before visiting any FK edge. The
            // cached expansion, explicit assignments and final writes all use
            // this same normalized afterimage, regardless of traversal order.
            _ = try builder.expandWork(item);
            item.explicit_after = item.after;
            if (events.len != 0) {
                const event = try builder.alloc.create(Work);
                event.* = item.*;
                if (item.event_expansion) |logical| event.expansion = logical;
                try parent_events.append(builder.alloc, event);
                item.parent_expanded = true;
            }
            if (item.after) |json| {
                try builder.charge(json.len);
                const parsed = try std.json.parseFromSlice(std.json.Value, builder.alloc, json, .{ .allocate = .alloc_always, .parse_numbers = false });
                if (parsed.value != .object) return error.InvalidBatchRequest;
                const before = if (item.before) |row| (try std.json.parseFromSliceLeaky(std.json.Value, builder.alloc, row.json, .{ .parse_numbers = false })).object else null;
                var fields = parsed.value.object.iterator();
                while (fields.next()) |field| {
                    // Replacements carry unchanged fields too. Only a logical
                    // change constrains cascade assignment. Compare scalar FK
                    // columns with row coercions, not JSON spelling; complex
                    // fields cannot participate in an FK and need no comparison.
                    if (before) |old| {
                        const columns = table.view.tableSchema().relational_columns;
                        if (table.view.physicalLayout().ordinalForName(columns, field.key_ptr.*)) |ordinal| switch (columns[ordinal].column_type) {
                            .integer, .number, .datetime, .boolean, .string, .blob => {
                                if (try assignmentEqual(table, field.key_ptr.*, old.get(field.key_ptr.*) orelse .null, field.value_ptr.*)) continue;
                            },
                            else => {},
                        };
                    }
                    try item.assignments.put(builder.alloc, field.key_ptr.*, field.value_ptr.*);
                }
            }
        }
    }
    // All explicit postimages exist before end-of-statement FK actions. A
    // parent DELETE remains an event even if a later producer reinserts it.
    for (parent_events.items) |event| {
        try builder.control.ensureActive();
        const expansion = event.expansion orelse return error.InvalidIntegrityRecord;
        if (!unique_only) for (expansion.parents) |transition| try builder.expandParent(event, transition);
    }
    // Discover the complete bounded cascade closure before beginning 2PC.
    // Cycles converge on the same row work item; contradictory assignments fail
    // before any participant is contacted. Every later source change is caught
    // by retained row predicates and the receiver's current reference probe.
    var queue_index: usize = 0;
    while (queue_index < builder.queue.items.len) : (queue_index += 1) {
        try builder.control.ensureActive();
        const item = builder.queue.items[queue_index];
        item.queued = false;
        if (!item.parent_expanded) {
            const net = try builder.expandWork(item);
            const expansion = item.event_expansion orelse net;
            item.parent_expanded = true;
            if (!unique_only) for (expansion.parents) |transition| try builder.expandParent(item, transition);
        }
    }
    // Trusted planner continuations borrow this live Builder and read cut.
    // Drain before assembling final writes or releasing either owner. They may
    // append child events, whose BEFORE preparation happens synchronously.
    if (builder.control.table_triggers) |provider| if (provider.drain) |drain| try drain(provider.ptr);
    // Replace only coordinated primary tables with their final row work set.
    // Unrelated document tables keep their existing primary request envelopes.
    for (builder.work.items) |item| {
        if (!item.dirty) continue;
        const i = try builder.outputIndex(item.table.name, item.table.view.version());
        builder.output.items[i].writes = &.{};
        builder.output.items[i].deletes = &.{};
    }
    const final_writes = try builder.alloc.alloc(std.ArrayList(types.TransactionWrite), builder.output.items.len);
    const final_deletes = try builder.alloc.alloc(std.ArrayList([]const u8), builder.output.items.len);
    @memset(final_writes, .empty);
    @memset(final_deletes, .empty);
    for (builder.work.items) |item| {
        if (!item.dirty) continue;
        const i = try builder.outputIndex(item.table.name, item.table.view.version());
        try builder.appendPredicate(i, item.key, item.observed_version, item.observed_digest);
        if (item.trigger_suppressed) continue;
        if (item.after) |json| try final_writes[i].append(builder.alloc, .{ .key = item.key, .value = json, .json_null_fields = item.after_json_null_fields, .prepared_domain = item.after_prepared_domain }) else try final_deletes[i].append(builder.alloc, item.key);
        // This arena is owned transitively by the returned request arena.
        const expansion = try builder.expandWork(item);
        for (expansion.commands) |command| try builder.appendCommand(command.table_name, command.command);
        for (expansion.partials) |dependency| try builder.appendPartial(dependency);
        for (expansion.parents) |transition| {
            const owner: planner.storage.ClaimOwner = .{ .parent_table = transition.table_name, .parent_key = transition.parent_key };
            try builder.appendCommand(transition.table_name, .{ .address = transition.address, .operation = if (builder.repairing(transition.table_name)) .{ .repair_release = owner } else .{ .release = owner } });
        }
    }
    for (final_writes, final_deletes, 0..) |writes, deletes, i| {
        if (writes.items.len != 0 or deletes.items.len != 0) {
            builder.output.items[i].writes = writes.items;
            builder.output.items[i].deletes = deletes.items;
        }
    }
    for (builder.final_references.items) |pending| {
        if (!try builder.childStillReferences(pending.child, pending.definition, pending.address, true)) continue;
        const child_index = try builder.outputIndex(pending.child.table.name, pending.child.table.view.version());
        try builder.appendPredicate(child_index, pending.child.key, pending.child.observed_version, pending.child.observed_digest);
        try builder.appendCommand(pending.definition.parent_table, .{ .address = pending.address, .operation = .{ .detach = pending.reference } });
        try builder.appendCommand(pending.definition.parent_table, .{ .address = pending.address, .operation = .{ .attach = pending.reference } });
    }
    for (builder.partial_rechecks.items) |pending| {
        var dependency = pending.dependency;
        dependency.after = pending.child.after;
        dependency.repair = builder.repairing(pending.child.table.name);
        const child_index = try builder.outputIndex(pending.child.table.name, pending.child.table.view.version());
        try builder.appendPredicate(child_index, pending.child.key, pending.child.observed_version, pending.child.observed_digest);
        try builder.appendPartial(dependency);
    }
    if (validate_statement) try builder.validateStatement();
    for (builder.output.items, builder.command_lists.items, builder.predicate_lists.items) |*table, commands, predicates| {
        // Generated cascades, claims and read dependencies belong to the same
        // initiating transaction; no absent label becomes independent authority.
        table.source_producer = producer;
        _ = try planner.storage.validateCommandAdmission(commands.items);
        table.integrity_commands = commands.items;
        table.predicates = predicates.items;
        table.relational_repair = builder.repairing(table.table_name);
    }
    const owned_result_tables = try builder.output.toOwnedSlice(builder.alloc);
    return .{ .arena = arena, .tables = owned_result_tables };
}

fn unavailableReadSource() reads.TableReadSource {
    const Unavailable = struct {
        var marker: u8 = 0;
        fn lookup(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) anyerror!?reads.LookupResponse {
            return error.IntegrityCatalogUnavailable;
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) anyerror!?reads.ScanResponse {
            return error.IntegrityCatalogUnavailable;
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) anyerror!?@import("query_response.zig").QueryResponse {
            return error.IntegrityCatalogUnavailable;
        }
    };
    return .{ .ptr = &Unavailable.marker, .vtable = &.{ .lookup = Unavailable.lookup, .scan = Unavailable.scan, .query = Unavailable.query } };
}

const EmptyGeneration = struct {
    const Entry = struct { key: []const u8, value: []const u8 };
    pub fn get(_: *@This(), _: []const u8) ![]const u8 {
        return error.NotFound;
    }
    pub fn openCursor(_: *@This()) !Cursor {
        return .{};
    }
    const Cursor = struct {
        pub fn close(_: *@This()) void {}
        pub fn first(_: *@This()) !?Entry {
            return null;
        }
        pub fn last(_: *@This()) !?Entry {
            return null;
        }
        pub fn next(_: *@This()) !?Entry {
            return null;
        }
        pub fn prev(_: *@This()) !?Entry {
            return null;
        }
        pub fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
        pub fn seekAtOrBefore(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
        pub fn setLowerBound(_: *@This(), _: ?[]const u8) void {}
        pub fn setUpperBound(_: *@This(), _: ?[]const u8) void {}
    };
    fn validate(a: Allocator, batches: []const []const planner.storage.Command) !void {
        var empty: @This() = .{};
        var effects = try @import("../storage/db/relational/integrity/integrity.zig").prepareBatches(a, &empty, batches);
        defer effects.deinit();
    }
};
// Reconstruct previously admitted effects without consuming the current
// statement's AFTER queue or rerunning its trigger programs.
fn historicalControl(control: RequestContext) RequestContext {
    var historical = control;
    historical.table_triggers = null;
    return historical;
}

/// Validate writes using declarations owned by the caller's SQL transaction
/// and the transaction's staged rows. All named relations must belong to that
/// private cohort. This path makes no published routing or availability claim.
pub fn preparePrivateSessionStatement(alloc: Allocator, declarations_: []const TableRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming) !Prepared {
    const source = unavailableReadSource();
    var before = try prepareSelected(alloc, source, declarations_, &.{}, previous, historicalControl(control), &.{}, true, &.{}, false, modes, null, &.{}, false, true);
    defer before.deinit();
    return prepareSelected(alloc, source, declarations_, &.{}, statement, control, &.{}, true, before.tables, true, modes, null, &.{}, false, true);
}

/// Reconstruct final constraint effects from the surviving rows. Intermediate
/// generations and timing deferrals cannot establish a publication claim.
pub fn validatePrivateCommit(alloc: Allocator, records: []const TableRecord, tables: []const contract.TableCommitRequest, control: RequestContext) !void {
    var result = try prepareSelected(alloc, unavailableReadSource(), records, &.{}, tables, control, &.{}, false, &.{}, true, &.{}, null, &.{}, false, true);
    defer result.deinit();
}

/// A session stage is one statement. Its read-your-writes view includes all
/// previously staged primary rows and reference effects, but no live mutation
/// is made here. Final commit still prepares guarded native 2PC operations.
pub fn prepareSessionStatement(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, control: RequestContext) !Prepared {
    return prepareSessionStatementWithTiming(alloc, source, metadata, ranges, previous, statement, control, &.{});
}

pub fn prepareSessionStatementWithTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming) !Prepared {
    return prepareSessionStatementMode(alloc, source, metadata, ranges, previous, statement, control, modes, &.{}, null);
}

/// A SQL command has folded publication state and ordered explicit mutations.
/// Retain parent retirement identity separately so a later reinsert cannot
/// erase its FK actions. This prepares one stage for the existing native 2PC.
pub fn prepareSessionCommandWithTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, events: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming) !Prepared {
    if (events.len == 0 or events.len > 4096) return error.InvalidBatchRequest;
    var before = try prepareModeRoutedWithTiming(alloc, source, metadata, &.{}, previous, historicalControl(control), &.{}, true, &.{}, false, modes, null);
    defer before.deinit();
    var result = try prepareModeRoutedWithEvents(alloc, source, metadata, &.{}, statement, control, &.{}, true, before.tables, true, modes, null, events);
    errdefer result.deinit();
    const names = try alloc.alloc([]const u8, result.tables.len);
    defer alloc.free(names);
    for (result.tables, names) |table, *name| name.* = table.table_name;
    try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, names, control);
    return result;
}

pub fn prepareSessionRepairs(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statements: []const contract.TableCommitRequest, repair_tables: []const []const u8, control: RequestContext) !Prepared {
    const all = try std.mem.concat(alloc, contract.TableCommitRequest, &.{ previous, statements });
    defer alloc.free(all);
    try validateRepairTargets(alloc, metadata, all, repair_tables);
    return prepareSessionStatementMode(alloc, source, metadata, ranges, previous, statements, control, &.{}, repair_tables, null);
}

/// Preserve repair admission for previously staged mutations while admitting
/// newly discovered cascade targets during this statement's expansion.
pub fn prepareSessionStatementWithRepairAdmission(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, admission: RepairAdmission, control: RequestContext) !Prepared {
    var repairs: std.ArrayList([]const u8) = .empty;
    defer repairs.deinit(alloc);
    for (previous) |request| {
        if (request.writes.len == 0 and request.deletes.len == 0) continue;
        const version = request.relational_schema_version orelse request.schema_version orelse return error.PreparedGenerationChanged;
        if (try admission.eligible(admission.ptr, alloc, request.table_name, version)) try repairs.append(alloc, request.table_name);
    }
    return prepareSessionStatementMode(alloc, source, metadata, ranges, previous, statement, control, &.{}, repairs.items, admission);
}

fn prepareSessionStatementMode(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, statement: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming, repair_tables: []const []const u8, repair_admission: ?RepairAdmission) !Prepared {
    var before = try prepareModeRoutedWithTiming(alloc, source, metadata, &.{}, previous, historicalControl(control), repair_tables, true, &.{}, false, modes, repair_admission);
    defer before.deinit();
    var result = try prepareModeRoutedWithTiming(alloc, source, metadata, &.{}, statement, control, repair_tables, true, before.tables, true, modes, repair_admission);
    errdefer result.deinit();
    const names = try alloc.alloc([]const u8, result.tables.len);
    defer alloc.free(names);
    var count: usize = 0;
    for (result.tables) |table| {
        if (table.relational_repair) continue;
        names[count] = table.table_name;
        count += 1;
    }
    try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, names[0..count], control);
    return result;
}

pub fn validateConstraintTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming) !Prepared {
    return prepareModeWithTiming(alloc, source, metadata, requests, control, &.{}, true, &.{}, true, modes);
}

pub fn resolveConstraintTiming(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, names: []const []const u8, deferred: bool, control: RequestContext) ![]const native.ConstraintTiming {
    if (names.len == 0 or names.len > 256) return error.InvalidIntegrityDefinition;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    var builder: Builder = .{ .alloc = scratch.allocator(), .source = source, .metadata = metadata, .control = try boundedControl(control) };
    defer builder.deinit();
    const found = try scratch.allocator().alloc(bool, names.len);
    @memset(found, false);
    var modes: std.ArrayList(native.ConstraintTiming) = .empty;
    errdefer modes.deinit(alloc);
    for (metadata) |record| {
        try builder.control.ensureActive();
        if (record.schema_json.len == 0) continue;
        var declaration = try schema_api.parseValidatedTableSchema(scratch.allocator(), record.schema_json);
        defer declaration.deinit(scratch.allocator());
        if (declaration.unique_constraints == null and declaration.foreign_keys == null and declaration.checks == null) continue;
        // Namespace names need enumeration, but native authority reads and
        // compiled tuple plans are required only for matching declarations.
        var matches = false;
        var named_uniques: std.StringHashMapUnmanaged(void) = .empty;
        defer named_uniques.deinit(scratch.allocator());
        for (names, 0..) |name, name_index| {
            if (declaration.checks) |checks| for (checks.value) |check| {
                if (!std.mem.eql(u8, name, check.name)) continue;
                if (deferred) return error.ConstraintNotDeferrable;
                found[name_index] = true;
            };
            if (declaration.unique_constraints) |uniques| for (uniques.value) |unique| {
                if ((unique.origin orelse .constraint) != .index and std.mem.eql(u8, name, unique.name)) {
                    matches = true;
                    try named_uniques.put(scratch.allocator(), unique.name, {});
                }
            };
            if (declaration.foreign_keys) |foreign_keys| for (foreign_keys.value) |foreign| {
                if (std.mem.eql(u8, name, foreign.name)) matches = true;
            };
        }
        if (!matches) continue;
        const table = try builder.load(record.name);
        for (names, 0..) |name, i| {
            for (table.uniques) |unique| if (named_uniques.contains(name) and std.mem.eql(u8, name, unique.name)) {
                if (deferred and !unique.deferrable) return error.ConstraintNotDeferrable;
                found[i] = true;
                if (modes.items.len >= 4096) return error.TransactionTooLarge;
                try modes.append(alloc, .{ .generation = table.catalog.find(.unique, name).?.generation, .deferred = deferred });
            };
            for (table.foreign) |foreign| if (std.mem.eql(u8, name, foreign.name)) {
                if (deferred and !foreign.deferrable) return error.ConstraintNotDeferrable;
                found[i] = true;
                if (modes.items.len >= 4096) return error.TransactionTooLarge;
                try modes.append(alloc, .{ .generation = table.catalog.find(.foreign_key, name).?.generation, .deferred = deferred });
            };
        }
    }
    for (found) |exists| if (!exists) return error.SqlConstraintNotFound;
    return modes.toOwnedSlice(alloc);
}

test "distributed txn constraint timing excludes index ownership without native reads" {
    const Fake = struct {
        calls: usize = 0,
        fn lookup(ptr: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.UnexpectedNativeRead;
        }
    };
    var fake: Fake = .{};
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined } };
    const declaration =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"access_key","origin":"index","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = declaration }};
    for ([_]bool{ false, true }) |deferred| {
        try std.testing.expectError(error.SqlConstraintNotFound, resolveConstraintTiming(std.testing.allocator, source, &metadata, &.{"access_key"}, deferred, .{}));
    }
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    const a = std.testing.allocator;
    var check_schema = try std.json.parseFromSlice(std.json.Value, a, declaration, .{});
    defer check_schema.deinit();
    const temporary = check_schema.arena.allocator();
    const check_json = try std.json.Stringify.valueAlloc(temporary, .{
        .{ .name = "immediate_check", .column = "id", .op = "gt", .value = 0 },
    }, .{});
    const checks = try std.json.parseFromSliceLeaky(std.json.Value, temporary, check_json, .{});
    try check_schema.value.object.put(temporary, "checks", checks);
    const with_check = try std.json.Stringify.valueAlloc(a, check_schema.value, .{});
    defer a.free(with_check);
    const check_metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = with_check }};
    const modes = try resolveConstraintTiming(a, source, &check_metadata, &.{"immediate_check"}, false, .{});
    defer a.free(modes);
    try std.testing.expectEqual(@as(usize, 0), modes.len);
    const deferred = resolveConstraintTiming(a, source, &check_metadata, &.{"immediate_check"}, true, .{});
    try std.testing.expectError(error.ConstraintNotDeferrable, deferred);
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
}

pub const BackfillRow = @import("../storage/db/relational/integrity/activation_contract.zig").Row;

/// Request-owned arbiter proof. SQL carries this opaque envelope to its native
/// commit adapter; only this existing integrity authority understands claims.
pub const ConflictOwner = struct {
    key: ?[]const u8,
    identity: ?[]const u8,
    identities: []const []const u8 = &.{},
    generation_set: [32]u8,
    guards: []const planner.storage.Command,
};

pub const ConflictTarget = struct {
    columns: []const []const u8 = &.{},
    expressions: []const native.RelationalIndexKey = &.{},
    predicate: []const native.UniquePredicate = &.{},
    constraint_name: ?[]const u8 = null,
};

pub fn resolveConflictOwners(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, name: []const u8, version: u32, columns: []const []const u8, expressions: []const native.RelationalIndexKey, arbiter_predicate: []const native.UniquePredicate, writes: []const types.BatchWrite, previous: []const contract.TableCommitRequest, control: RequestContext) ![]const ConflictOwner {
    return resolveConflictTargetOwners(alloc, source, metadata, ranges, name, version, .{ .columns = columns, .expressions = expressions, .predicate = arbiter_predicate }, writes, previous, control);
}

pub fn resolveConflictTargetOwners(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, name: []const u8, version: u32, target: ConflictTarget, writes: []const types.BatchWrite, previous: []const contract.TableCommitRequest, control: RequestContext) ![]const ConflictOwner {
    return resolveConflictTargetOwnersWithScratch(alloc, alloc, source, metadata, ranges, name, version, target, writes, previous, control);
}

pub fn resolveConflictTargetOwnersWithScratch(alloc: Allocator, scratch_alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, name: []const u8, version: u32, target: ConflictTarget, writes: []const types.BatchWrite, previous: []const contract.TableCommitRequest, control: RequestContext) ![]const ConflictOwner {
    if (target.constraint_name != null and (target.columns.len != 0 or target.expressions.len != 0 or target.predicate.len != 0)) return error.InvalidIntegrityDefinition;
    if (writes.len > 4096) return error.TransactionTooLarge;
    // Absence is useful only after EVERY current owner proves unique coverage.
    try ensureUniqueCoverageControlled(scratch_alloc, source, metadata, ranges, &.{name}, control);
    // Unique arbitration observes explicit postimages, not end-of-command FK
    // actions. Re-expanding cascades here both changes same-command visibility
    // and needlessly probes the FK closure on every upsert batch.
    var before: ?Prepared = if (previous.len != 0) try prepareModeSelected(scratch_alloc, source, metadata, &.{}, previous, control, &.{}, true, &.{}, false, &.{}, null, &.{}, true) else null;
    defer if (before) |*prepared| prepared.deinit();
    var builder: Builder = .{ .alloc = alloc, .scratch_alloc = scratch_alloc, .source = source, .metadata = metadata, .control = try boundedControl(control), .previous = if (before) |prepared| prepared.tables else &.{} };
    defer builder.deinit();
    const table = try builder.load(name);
    if (table.view.version() != version) return error.PreparedGenerationChanged;
    var plan = try builder.bindingPlanSelected(table, true, false);
    defer plan.deinit();
    const selected = if (target.constraint_name) |constraint_name| try plan.bindNamedConflict(alloc, constraint_name) else try plan.bindConflictExpressions(alloc, target.columns, target.expressions, target.predicate);
    defer alloc.free(selected);
    const owners = try alloc.alloc(ConflictOwner, writes.len);
    const generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog);
    for (writes, owners) |write, *owner| {
        try builder.control.ensureActive();
        try builder.charge(write.key.len + write.value.len);
        var row_arena = std.heap.ArenaAllocator.init(scratch_alloc);
        defer row_arena.deinit();
        const row_alloc = row_arena.allocator();
        var row = try mapper.PreparedRelationalWrite.initTyped(row_alloc, row_alloc, row_alloc, false, write.key, write.value, null, table.view.tableSchema().*, table.view.physicalLayout(), write.json_null_fields, false);
        defer row.deinit(row_alloc);
        const addresses = try plan.conflictAddresses(alloc, selected, try row.typedView(table.view.tableSchema().*, table.view.physicalLayout()));
        const guards = try alloc.alloc(planner.storage.Command, addresses.len);
        const identities = try alloc.alloc([]const u8, addresses.len);
        owner.* = .{ .key = null, .identity = null, .identities = identities, .generation_set = generation_set, .guards = guards };
        for (addresses, guards, identities) |item, *guard, *identity| {
            identity.* = try alloc.dupe(u8, &item.address.claimKey());
            const query = try std.json.Stringify.valueAlloc(alloc, .{ .kind = "references", .address = item.address, .limit = @as(u32, 1) }, .{});
            var observation = try builder.lookup(name, &item.address.routing, .{ .relational_integrity_jobs_json = query });
            defer if (observation) |*value| value.deinit(alloc);
            var actual: ?planner.storage.Claim = null;
            if (observation) |value| {
                try builder.charge(value.json.len);
                const result = try record_reader.parseFromSliceLeaky(struct { address: planner.storage.Address, claim: planner.storage.Claim }, alloc, value.json, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
                if (!std.meta.eql(result.address, item.address) or !std.mem.eql(u8, result.claim.tuple, item.tuple) or !std.mem.eql(u8, result.claim.parent_table, name)) return error.InvalidIntegrityRecord;
                actual = result.claim;
            }
            guard.* = .{ .address = item.address, .operation = .{ .compare_claim = actual } };
            var logical: Builder.StatementState = .{ .claim = actual };
            for (builder.previous) |request| if (std.mem.eql(u8, request.table_name, name)) try builder.applyStatementCommands(&logical, item.address, request.integrity_commands, false);
            if (logical.claim) |claim| {
                if (claim.state != .live) return error.ForeignKeyActionInProgress;
                if (!std.mem.eql(u8, claim.parent_table, name) or !std.mem.eql(u8, claim.tuple, item.tuple)) return error.InvalidIntegrityRecord;
                if (target.constraint_name != null or target.columns.len != 0 or target.expressions.len != 0) if (owner.key) |key| if (!std.mem.eql(u8, key, claim.parent_key)) return error.InvalidIntegrityRecord;
                if (owner.key == null) owner.key = try alloc.dupe(u8, claim.parent_key);
            }
            if (owner.identity == null) owner.identity = identity.*;
        }
    }
    return owners;
}
/// Command-local native unique admission. Schema/arbiter plans and physical
/// observations are pinned once; only touched row/claim frontiers advance.
/// No FK action, durable session stage or participant write occurs here.
/// Metadata/ranges and prepared row payloads passed to admitPrepared must
/// outlive this owner. The native command owns their retained snapshot/journal.
pub const UniqueAdmission = struct {
    owner_allocator: Allocator,
    arena: std.heap.ArenaAllocator,
    row_arena: std.heap.ArenaAllocator,
    builder: Builder,
    seeded: std.ArrayList(Prepared) = .empty,
    prior: std.StringHashMapUnmanaged(contract.TableCommitRequest) = .empty,
    indexed: std.StringHashMapUnmanaged(void) = .empty,
    seeded_tables: std.StringHashMapUnmanaged(void) = .empty,
    covered: std.StringHashMapUnmanaged(void) = .empty,
    tables: std.StringHashMapUnmanaged(TableMode) = .empty,
    primary: std.StringHashMapUnmanaged(bool) = .empty,
    claims: std.AutoHashMapUnmanaged(planner.storage.Address, *ClaimState) = .empty,
    arbiters: std.StringHashMapUnmanaged([]const usize) = .empty,
    temporal: std.AutoHashMapUnmanaged(planner.storage.Address, std.ArrayList([]const planner.storage.Command)) = .empty,
    failure: ?anyerror = null,
    claim_reads: usize = 0,
    arbiter_binds: usize = 0,
    rows: usize = 0,
    const TableMode = struct { relational: bool, secondary: bool, version: ?u32 };
    const ClaimState = struct { table: []const u8, base: ?planner.storage.Claim, logical: Builder.StatementState };

    pub fn create(a: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, previous: []const contract.TableCommitRequest, control: RequestContext, modes: []const native.ConstraintTiming) !*UniqueAdmission {
        // This owner spans ordered SQL work between admissions. Preserve its
        // caller's statement deadline; only unscoped callers need the default
        // one-shot cap. Individual one-shot preparation paths remain bounded.
        const bounded = if (control.deadline_ns == null) try boundedControl(control) else control;
        try bounded.ensureActive();
        const self = try a.create(UniqueAdmission);
        self.* = .{ .owner_allocator = a, .arena = .init(a), .row_arena = .init(a), .builder = undefined };
        const owned = self.arena.allocator();
        self.builder = .{ .alloc = owned, .scratch_alloc = a, .source = source, .metadata = &.{}, .control = bounded, .statement = true, .unique_only = true };
        errdefer self.deinit();
        // The enclosing command retains its immutable admin snapshot until
        // this owner closes. Avoid duplicating every table schema per request.
        self.builder.metadata = metadata;
        self.builder.ranges = ranges;
        self.builder.constraint_timing = try owned.dupe(native.ConstraintTiming, modes);
        self.builder.previous_rows = .empty;
        for (previous) |request| {
            var retained = request;
            retained.table_name = try owned.dupe(u8, request.table_name);
            retained.writes = try owned.dupe(types.TransactionWrite, request.writes);
            retained.deletes = try owned.dupe([]const u8, request.deletes);
            retained.integrity_commands = try owned.dupe(planner.storage.Command, request.integrity_commands);
            if ((try self.prior.getOrPut(owned, retained.table_name)).found_existing) return error.InvalidBatchRequest;
            try self.prior.put(owned, retained.table_name, retained);
        }
        return self;
    }
    pub fn deinit(self: *UniqueAdmission) void {
        self.builder.deinit();
        for (self.seeded.items) |*seeded| seeded.deinit();
        self.row_arena.deinit();
        self.arena.deinit();
        const a = self.owner_allocator;
        a.destroy(self);
    }
    fn active(self: *UniqueAdmission) !void {
        if (self.failure) |err| return err;
        try self.builder.control.ensureActive();
    }
    fn indexTable(self: *UniqueAdmission, name: []const u8) !void {
        if (self.indexed.contains(name)) return;
        if (self.prior.get(name)) |previous| {
            self.builder.previous = &.{previous};
            defer self.builder.previous = &.{};
            try self.builder.indexPreviousRows();
        }
        try self.indexed.put(self.builder.alloc, try self.builder.alloc.dupe(u8, name), {});
    }
    fn seedTable(self: *UniqueAdmission, loaded: *Loaded) !void {
        if (self.seeded_tables.contains(loaded.name)) return;
        try self.indexTable(loaded.name);
        if (self.prior.get(loaded.name)) |previous| {
            if (previous.relational_schema_version) |version| if (version != loaded.view.version()) return error.PreparedGenerationChanged;
            var prepared = try prepareModeSelected(self.owner_allocator, self.builder.source, self.builder.metadata, &.{}, &.{previous}, self.builder.control, &.{}, true, &.{}, false, self.builder.constraint_timing, null, &.{}, true);
            errdefer prepared.deinit();
            for (prepared.tables) |request| try self.applyCommands(request.table_name, request.integrity_commands, false);
            try self.seeded.append(self.builder.alloc, prepared);
        }
        try self.seeded_tables.put(self.builder.alloc, loaded.name, {});
    }
    fn table(self: *UniqueAdmission, name: []const u8, version: u32) !*Loaded {
        try self.active();
        const loaded = try self.builder.load(name);
        if (loaded.view.version() != version) return error.PreparedGenerationChanged;
        if (!self.covered.contains(name)) {
            try requireUniqueCoverageFor(&self.builder, self.builder.ranges, &.{name});
            try self.covered.put(self.builder.alloc, loaded.name, {});
        }
        _ = try self.builder.bindingPlan(loaded);
        try self.seedTable(loaded);
        return loaded;
    }
    fn claim(self: *UniqueAdmission, name: []const u8, address: planner.storage.Address) !*ClaimState {
        if (self.claims.get(address)) |state| {
            if (!std.mem.eql(u8, state.table, name)) return error.InvalidIntegrityRecord;
            return state;
        }
        const query = try std.json.Stringify.valueAlloc(self.row_arena.allocator(), .{ .kind = "references", .address = address, .limit = @as(u32, 1) }, .{});
        var response = try self.builder.lookup(name, &address.routing, .{ .relational_integrity_jobs_json = query });
        defer if (response) |*value| value.deinit(self.builder.alloc);
        if (self.claims.count() == planner.storage.max_commands) return error.TransactionTooLarge;
        try self.builder.charge(@sizeOf(ClaimState) + @sizeOf(planner.storage.Address) * 2 + name.len);
        var base: ?planner.storage.Claim = null;
        if (response) |value| {
            try self.builder.charge(value.json.len);
            const parsed = try record_reader.parseFromSliceLeaky(struct { address: planner.storage.Address, claim: planner.storage.Claim }, self.builder.alloc, value.json, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
            if (!std.meta.eql(parsed.address, address) or !std.mem.eql(u8, parsed.claim.parent_table, name)) return error.InvalidIntegrityRecord;
            try address.verifyTuple(parsed.claim.tuple);
            base = parsed.claim;
        }
        self.claim_reads += 1;
        const state = try self.builder.alloc.create(ClaimState);
        state.* = .{ .table = try self.builder.alloc.dupe(u8, name), .base = base, .logical = .{ .claim = base } };
        try self.claims.put(self.builder.alloc, address, state);
        return state;
    }
    fn ownCommands(self: *UniqueAdmission, commands: []const planner.storage.Command) ![]const planner.storage.Command {
        const bytes = try std.json.Stringify.valueAlloc(self.row_arena.allocator(), commands, .{});
        try self.builder.charge(bytes.len);
        return record_reader.parseFromSliceLeaky([]const planner.storage.Command, self.builder.alloc, bytes, .{ .allocate = .alloc_always });
    }
    fn applyCommands(self: *UniqueAdmission, name: []const u8, input: []const planner.storage.Command, validate: bool) !void {
        const a = self.row_arena.allocator();
        var groups: std.AutoHashMapUnmanaged(planner.storage.Address, std.ArrayList(planner.storage.Command)) = .empty;
        for (input) |command| {
            const slot = try groups.getOrPut(a, command.address);
            if (!slot.found_existing) slot.value_ptr.* = .empty;
            try slot.value_ptr.append(a, command);
        }
        var it = groups.iterator();
        while (it.next()) |group| {
            if (group.value_ptr.items[0].isTemporal()) {
                const batch = try self.ownCommands(group.value_ptr.items);
                const entry = try self.temporal.getOrPut(self.builder.alloc, group.key_ptr.*);
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                if (validate and !try self.builder.deferredUnique(name, group.key_ptr.*)) {
                    const batches = try a.alloc([]const planner.storage.Command, entry.value_ptr.items.len + 1);
                    @memcpy(batches[0..entry.value_ptr.items.len], entry.value_ptr.items);
                    batches[batches.len - 1] = batch;
                    const loaded = try self.builder.load(name);
                    const query = try temporalProbeQuery(a, group.key_ptr.*, loaded.view.version(), @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(loaded.catalog), batches);
                    var response = (try self.builder.lookup(name, &group.key_ptr.routing, .{ .relational_integrity_jobs_json = query })) orelse return error.IntegrityCatalogUnavailable;
                    defer response.deinit(self.builder.alloc);
                    const result = try record_reader.parseFromSliceLeaky(struct { validated: bool, address: planner.storage.Address }, a, response.json, .{});
                    if (!result.validated or !std.meta.eql(result.address, group.key_ptr.*)) return error.InvalidIntegrityRecord;
                }
                try entry.value_ptr.append(self.builder.alloc, batch);
                continue;
            }
            const state = try self.claim(name, group.key_ptr.*);
            // A frontier borrows neither transient expansion bytes nor the
            // whole command history. Only the latest logical owner is retained.
            const previous_claim = state.logical.claim;
            try self.builder.applyStatementCommands(&state.logical, group.key_ptr.*, group.value_ptr.items, validate and !try self.builder.deferredUnique(name, group.key_ptr.*));
            if (state.logical.claim) |next| {
                const retained = if (previous_claim) |previous_claim_value| next.tuple.ptr == previous_claim_value.tuple.ptr and next.parent_key.ptr == previous_claim_value.parent_key.ptr else false;
                if (!retained) {
                    try self.builder.charge(next.tuple.len + next.parent_table.len + next.parent_key.len + if (next.target_tuple) |tuple| tuple.len else @as(usize, 0));
                    var retained_claim = next;
                    retained_claim.tuple = try self.builder.alloc.dupe(u8, next.tuple);
                    retained_claim.parent_table = try self.builder.alloc.dupe(u8, next.parent_table);
                    retained_claim.parent_key = try self.builder.alloc.dupe(u8, next.parent_key);
                    if (next.target_tuple) |tuple| retained_claim.target_tuple = try self.builder.alloc.dupe(u8, tuple);
                    state.logical.claim = retained_claim;
                }
            }
        }
    }
    /// Input bytes are already prepared native postimages owned by the command
    /// journal. A failure poisons this owner; the complete private command aborts.
    pub fn admitPrepared(self: *UniqueAdmission, requests: []const contract.TableCommitRequest) !void {
        self.active() catch |err| return err;
        self.admitInner(requests) catch |err| {
            self.failure = err;
            return err;
        };
    }
    fn insertPredicate(request: contract.TableCommitRequest, key: []const u8) bool {
        for (request.predicates) |predicate| if (std.mem.eql(u8, predicate.key, key)) {
            return predicate.unique_absence or predicate.row_policy_requirement == .insert or predicate.row_policy_requirement == .insert_select;
        };
        return false;
    }
    fn admitPrimary(self: *UniqueAdmission, request: contract.TableCommitRequest) !void {
        if (request.writes.len +| request.deletes.len > 4096 -| self.rows) return error.TransactionTooLarge;
        try self.indexTable(request.table_name);
        for (0..request.writes.len + request.deletes.len) |index| {
            try self.active();
            if (self.rows == 4096) return error.TransactionTooLarge;
            self.rows += 1;
            const writing = index < request.writes.len;
            const key = if (writing) request.writes[index].key else request.deletes[index - request.writes.len];
            const identity = try self.builder.rowIdentity(request.table_name, key);
            // UPDATE/DELETE already carry captured row fences. Their logical
            // presence is known from the operation; only INSERT needs a fresh
            // physical absence check when no earlier command row owns the key.
            if (writing and insertPredicate(request, key)) {
                const present = self.primary.get(identity) orelse present: {
                    // Earlier SQL statements already own their original physical
                    // fence. Only the logical row image is needed here.
                    if (try self.builder.previousRow(request.table_name, key)) |previous| break :present previous.value != null;
                    // Include the primary digest independently of the projection.
                    // RLS uses the existing integrity-read capability; hidden user
                    // fields never become RETURNING data through this observation.
                    var observation = try self.builder.lookup(request.table_name, key, .{ .include_all_fields = false });
                    defer if (observation) |*row| row.deinit(self.builder.alloc);
                    if (observation) |row| if (row.expected_content_digest == null) return error.MissingPrimaryObservation;
                    break :present observation != null;
                };
                if (present) return error.UniqueConstraintViolation;
            }
            try self.primary.put(self.builder.alloc, identity, writing);
        }
    }
    fn admitInner(self: *UniqueAdmission, requests: []const contract.TableCommitRequest) !void {
        for (requests) |request| {
            const mode = self.tables.get(request.table_name) orelse mode: {
                const record = try self.builder.metadataTable(request.table_name);
                const value: TableMode = if (record.schema_json.len == 0) .{ .relational = false, .secondary = false, .version = null } else value: {
                    var declaration = try schema_api.parseValidatedTableSchema(self.owner_allocator, record.schema_json);
                    defer declaration.deinit(self.owner_allocator);
                    break :value .{ .relational = declaration.storage_mode == .relational, .secondary = declaration.storage_mode == .relational and if (declaration.unique_constraints) |constraints| constraints.value.len != 0 else false, .version = declaration.version };
                };
                try self.tables.put(self.builder.alloc, try self.builder.alloc.dupe(u8, request.table_name), value);
                break :mode value;
            };
            if (request.relational_schema_version) |version| if (!mode.relational or mode.version != version) return error.PreparedGenerationChanged;
            if (request.schema_version) |version| if ((mode.version orelse 0) != version) return error.PreparedGenerationChanged;
            if (!mode.secondary) {
                try self.admitPrimary(request);
                continue;
            }
            const loaded = try self.table(request.table_name, request.relational_schema_version orelse return error.PreparedGenerationChanged);
            const plan = try self.builder.bindingPlan(loaded);
            const count = request.writes.len +| request.deletes.len;
            if (count > 4096 -| self.rows) return error.TransactionTooLarge;
            // Pure producers retain native owner batching. Ordered producers
            // pass one row, while batch inputs share the existing 8-key fenced
            // observation path instead of issuing a point RPC per row.
            if (self.builder.source.strict_read_index_absence and self.builder.ranges.len != 0 and count > 1) {
                const keys = try self.row_arena.allocator().alloc([]const u8, count);
                for (request.writes, keys[0..request.writes.len]) |write, *key| key.* = write.key;
                @memcpy(keys[request.writes.len..], request.deletes);
                _ = try self.builder.preloadOwnerObservations(loaded, keys);
            }

            for (0..request.writes.len + request.deletes.len) |index| {
                if (self.rows == 4096) return error.TransactionTooLarge;
                self.rows += 1;
                _ = self.row_arena.reset(.retain_capacity);
                const a = self.row_arena.allocator();
                const write: ?types.TransactionWrite = if (index < request.writes.len) request.writes[index] else null;
                const key = if (write) |value| value.key else request.deletes[index - request.writes.len];
                const current = try self.builder.getWork(loaded, key);
                if (current.after != null and insertPredicate(request, key)) return error.UniqueConstraintViolation;
                var before: ?mapper.PreparedRelationalWrite = if (current.after) |json| try mapper.PreparedRelationalWrite.initTyped(a, a, a, false, key, json, null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), current.after_json_null_fields, true) else null;
                defer if (before) |*row| row.deinit(a);
                var after: ?mapper.PreparedRelationalWrite = if (write) |value| try mapper.PreparedRelationalWrite.initTyped(a, a, a, false, key, value.value, null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), value.json_null_fields, true) else null;
                defer if (after) |*row| row.deinit(a);
                var expansion = try plan.expand(a, &.{.{ .key = key, .before = if (before) |*row| try row.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()) else null, .after = if (after) |*row| try row.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()) else null }});
                defer expansion.deinit();
                var commands: std.ArrayList(planner.storage.Command) = .empty;
                for (expansion.parents) |parent| try commands.append(a, .{ .address = parent.address, .operation = .{ .release = .{ .parent_table = parent.table_name, .parent_key = parent.parent_key } } });
                for (expansion.commands) |command| try commands.append(a, command.command);
                try self.applyCommands(loaded.name, commands.items, true);
                current.after = if (write) |value| value.value else null;
                current.after_json_null_fields = if (write) |value| value.json_null_fields else &.{};
            }
        }
    }
    pub fn resolve(self: *UniqueAdmission, a: Allocator, name: []const u8, version: u32, target: ConflictTarget, writes: []const types.BatchWrite) ![]const ConflictOwner {
        try self.active();
        return self.resolveInner(a, name, version, target, writes) catch |err| {
            self.failure = err;
            return err;
        };
    }
    fn resolveInner(self: *UniqueAdmission, a: Allocator, name: []const u8, version: u32, target: ConflictTarget, writes: []const types.BatchWrite) ![]const ConflictOwner {
        if (writes.len > 4096) return error.TransactionTooLarge;
        if (target.constraint_name != null and (target.columns.len != 0 or target.expressions.len != 0 or target.predicate.len != 0)) return error.InvalidIntegrityDefinition;
        try self.active();
        const loaded = try self.table(name, version);
        const plan = try self.builder.bindingPlan(loaded);
        _ = self.row_arena.reset(.retain_capacity);
        const scratch = self.row_arena.allocator();
        const target_json = try std.json.Stringify.valueAlloc(scratch, target, .{});
        const cache_key = try std.fmt.allocPrint(scratch, "{d}:{s}{s}", .{ name.len, name, target_json });
        const selected = self.arbiters.get(cache_key) orelse selected: {
            const bound = if (target.constraint_name) |constraint| try plan.bindNamedConflict(self.builder.alloc, constraint) else try plan.bindConflictExpressions(self.builder.alloc, target.columns, target.expressions, target.predicate);
            try self.arbiters.put(self.builder.alloc, try self.builder.alloc.dupe(u8, cache_key), bound);
            self.arbiter_binds += 1;
            break :selected bound;
        };
        const owners = try a.alloc(ConflictOwner, writes.len);
        for (writes, owners) |write, *owner| {
            var row = try mapper.PreparedRelationalWrite.initTyped(scratch, scratch, scratch, false, write.key, write.value, null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), write.json_null_fields, true);
            defer row.deinit(scratch);
            const addresses = try plan.conflictAddresses(scratch, selected, try row.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()));
            const guards = try a.alloc(planner.storage.Command, addresses.len);
            const identities = try a.alloc([]const u8, addresses.len);
            owner.* = .{ .key = null, .identity = null, .identities = identities, .generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(loaded.catalog), .guards = guards };
            for (addresses, guards, identities) |address, *guard, *identity| {
                const state = try self.claim(name, address.address);
                identity.* = try a.dupe(u8, &address.address.claimKey());
                guard.* = .{ .address = address.address, .operation = .{ .compare_claim = state.base } };
                if (state.logical.claim) |logical| {
                    if (logical.state != .live) return error.ForeignKeyActionInProgress;
                    if (!std.mem.eql(u8, logical.tuple, address.tuple)) return error.InvalidIntegrityRecord;
                    if (target.constraint_name != null or target.columns.len != 0 or target.expressions.len != 0) if (owner.key) |key| if (!std.mem.eql(u8, key, logical.parent_key)) return error.InvalidIntegrityRecord;
                    if (owner.key == null) owner.key = try a.dupe(u8, logical.parent_key);
                }
                if (owner.identity == null) owner.identity = identity.*;
            }
        }
        return owners;
    }
};

pub const BackfillPhase = enum { unique, foreign_key, check };

test "distributed txn session repair preserves a duplicate tuples existing owner" {
    var builder: Builder = .{ .alloc = std.testing.allocator, .source = undefined, .metadata = &.{} };
    const address = try planner.storage.Address.init(@splat(1), "tuple");
    var state: Builder.StatementState = .{ .claim = .{ .tuple = "tuple", .parent_table = "items", .parent_key = "a", .schema_version = 1 } };
    const foreign_release: planner.storage.Command = .{ .address = address, .operation = .{ .repair_release = .{ .parent_table = "items", .parent_key = "b" } } };
    try builder.applyStatementCommands(&state, address, &.{foreign_release}, true);
    try std.testing.expectEqualStrings("a", state.claim.?.parent_key);
    const duplicate: planner.storage.Command = .{ .address = address, .operation = .{ .establish = .{ .tuple = "tuple", .parent_table = "items", .parent_key = "b", .schema_version = 1 } } };
    try std.testing.expectError(error.UniqueConstraintViolation, builder.applyStatementCommands(&state, address, &.{ foreign_release, duplicate }, true));
    const owner_release: planner.storage.Command = .{ .address = address, .operation = .{ .repair_release = .{ .parent_table = "items", .parent_key = "a" } } };
    try builder.applyStatementCommands(&state, address, &.{owner_release}, true);
    try std.testing.expect(state.claim == null);
}

/// A positive local proof does not imply global uniqueness: another owner's
/// historical rows may still be unclaimed. Check every current owner once per
/// request. Proofs deliberately are not cached across restore incarnations.
pub fn ensureUniqueCoverage(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, table_names: []const []const u8) !void {
    return ensureUniqueCoverageControlled(alloc, source, metadata, ranges, table_names, .{});
}

fn ensureUniqueCoverageControlled(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, table_names: []const []const u8, request_control: RequestContext) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(request_control) };
    defer builder.deinit();
    return requireUniqueCoverageFor(&builder, ranges, table_names);
}

fn requireUniqueCoverageFor(builder: *Builder, ranges: []const RangeRecord, table_names: []const []const u8) !void {
    const activation = @import("../storage/db/relational/integrity/activation_contract.zig");
    var checked = std.StringHashMapUnmanaged(void).empty;
    for (table_names) |name| {
        if ((try checked.getOrPut(builder.alloc, name)).found_existing) continue;
        const record = try builder.metadataTable(name);
        if (!try requiresCoordination(builder.alloc, record.schema_json)) continue;
        const table = try builder.load(name);
        var owners = std.ArrayList(*const RangeRecord).empty;
        for (ranges) |*range| if (range.table_id == record.table_id) try owners.append(builder.alloc, range);
        if (owners.items.len == 0 or owners.items.len > 4096) return error.ConstraintActivationPending;
        stable_sort.sort(*const RangeRecord, owners.items, {}, struct {
            fn less(_: void, a: *const RangeRecord, b: *const RangeRecord) bool {
                return std.mem.order(u8, a.start_key, b.start_key) == .lt;
            }
        }.less);
        var expected_start: []const u8 = "";
        for (owners.items, 0..) |owner, i| {
            if (owner.restore_backup_id.len != 0) return error.ConstraintActivationPending;
            if (!std.mem.eql(u8, owner.start_key, expected_start) or ((i + 1 == owners.items.len) != (owner.end_key == null))) return error.TopologyChanged;
            if (owner.end_key) |end| if (std.mem.order(u8, owner.start_key, end) != .lt) return error.TopologyChanged;
            var response = (try builder.lookup(name, owner.start_key, .{ .relational_activation_json = "{\"mode\":\"status\"}" })) orelse return error.ConstraintActivationPending;
            defer response.deinit(builder.alloc);
            const Status = struct {
                schema_version: u32,
                schema_digest: planner.storage.Digest,
                generation_set: planner.storage.Digest,
                owner: planner.storage.Digest,
                range_start: []const u8,
                range_end: []const u8,
                unique_covered: bool,
                state: activation.State,
                phase: activation.Phase,
                rows_scanned: u64,
                failure: []const u8,
            };
            var status = try record_reader.parseFromSlice(Status, builder.alloc, response.json, .{});
            defer status.deinit();
            if (status.value.schema_version != table.view.version() or !std.mem.eql(u8, &status.value.schema_digest, &table.catalog.schema_digest) or
                !std.mem.eql(u8, &status.value.generation_set, &activation.generationSet(table.catalog)) or
                !std.mem.eql(u8, status.value.range_start, owner.start_key) or !std.mem.eql(u8, status.value.range_end, owner.end_key orelse "")) return error.PreparedGenerationChanged;
            if (!status.value.unique_covered or status.value.state == .invalid) return error.ConstraintActivationPending;
            expected_start = owner.end_key orelse "";
        }
        if (expected_start.len != 0) return error.TopologyChanged;
    }
}

pub fn prepareWithCoverage(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest) !Prepared {
    return prepareWithCoverageControlled(alloc, source, metadata, ranges, requests, .{});
}

pub fn prepareWithCoverageControlled(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request: RequestContext) !Prepared {
    return prepareWithCoverageOnce(alloc, source, metadata, ranges, requests, request) catch |err| return preparationError(err);
}

/// This phase only reads and prepares owned commands. A leader read barrier
/// timing out here proves no commit has been attempted, unlike a timeout from
/// the distributed commit call itself. Preserve that distinction at the API.
pub fn preparationError(err: anyerror) anyerror {
    return switch (err) {
        error.ReadUnavailable,
        error.ReadIndexTimeout,
        error.CatalogRoutingSnapshotTimeout,
        error.CatalogRoutingUnavailable,
        error.CatalogProjectionRefreshRequired,
        // The FK directory can still be publishing when a new table first
        // becomes visible. A failed preparation read has not sent a write.
        error.CatalogOccupancyNotReady,
        error.MetadataSnapshotHeadMismatch,
        error.Timeout,
        error.NotLeader,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.DistributedQueryUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.RestoreStagingInProgress,
        error.ConcurrencyUnavailable,
        error.ResourceTemporarilyUnavailable,
        => blk: {
            if (preparation_diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs()))
                std.log.warn("relational preparation read deferred class={s}", .{@errorName(err)});
            break :blk error.IntegrityCatalogUnavailable;
        },
        error.DeadlineExceeded => error.PreDecisionDeadlineExceeded,
        else => err,
    };
}

fn prepareWithCoverageOnce(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, request: RequestContext) !Prepared {
    const control = try boundedControl(request);
    var prepared = try prepareModeRouted(alloc, source, metadata, ranges, requests, control, &.{}, false, &.{}, false);
    errdefer prepared.deinit();
    const names = try alloc.alloc([]const u8, prepared.tables.len);
    defer alloc.free(names);
    for (prepared.tables, names) |table, *name| name.* = table.table_name;
    try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, names, control);
    return prepared;
}

test "distributed txn integrity preparation read barrier failure is precommit unavailability" {
    inline for (.{ error.ReadUnavailable, error.ReadIndexTimeout, error.CatalogRoutingSnapshotTimeout, error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired, error.CatalogOccupancyNotReady, error.MetadataSnapshotHeadMismatch, error.Timeout, error.NotLeader, error.GroupLeaderUnavailable, error.LeaderUnavailable, error.DistributedQueryUnavailable, error.StorageReadTemporarilyUnavailable, error.RestoreStagingInProgress, error.ConcurrencyUnavailable, error.ResourceTemporarilyUnavailable }) |err| {
        try std.testing.expectEqual(error.IntegrityCatalogUnavailable, preparationError(err));
    }
    try std.testing.expectEqual(error.PreDecisionDeadlineExceeded, preparationError(error.DeadlineExceeded));
    inline for (.{ error.OutOfMemory, error.ForeignKeyParentMissing, error.UniqueConstraintViolation, error.Canceled, error.CommitDecisionUnknown }) |err| {
        try std.testing.expectEqual(err, preparationError(err));
    }
}

test "distributed txn partial witness scan translates distinct clock epochs without extending budget" {
    const FakeClock = struct {
        fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const value: *const u64 = @ptrCast(@alignCast(ptr.?));
            return .{ .nanoseconds = value.* };
        }
    };
    var now: u64 = 17;
    var vtable = std.testing.io.vtable.*;
    vtable.now = FakeClock.now;
    const io: std.Io = .{ .userdata = &now, .vtable = &vtable };
    const control: RequestContext = .{ .deadline_ns = now + std.time.ns_per_s, .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) };
    const before = @import("antfly_platform").time.monotonicNs();
    const options = try partialWitnessScanOptions(control, "query");
    const after = @import("antfly_platform").time.monotonicNs();
    try std.testing.expect(options.execution_deadline_ns.? >= before + std.time.ns_per_s);
    try std.testing.expect(options.execution_deadline_ns.? <= after + std.time.ns_per_s);
    try std.testing.expectEqualStrings("query", options.relational_query_json);
    try std.testing.expectEqual(@as(usize, 4096), options.limit);
    now += std.time.ns_per_s;
    try std.testing.expectError(error.DeadlineExceeded, partialWitnessScanOptions(control, "query"));
    try std.testing.expect((try partialWitnessScanOptions(.{}, "query")).execution_deadline_ns == null);
    const platform: RequestContext = .{ .deadline_ns = after + std.time.ns_per_s };
    try std.testing.expectEqual(platform.deadline_ns, (try partialWitnessScanOptions(platform, "query")).execution_deadline_ns);
}

/// Fresh public batches may reject a definite constraint violation before
/// admitting transaction state. This is read-only: a passing observation never
/// authorizes a commit, whose version/generation guards still run in prepare.
/// Retained transaction-ID recovery must bypass this path and resume its sealed
/// plan/decision instead. Evaluate the complete normalized statement so releases,
/// replacements, and cascades are visible to its own claim checks.
pub fn rejectDefiniteConflicts(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, prepared: []const contract.TableCommitRequest, request: RequestContext) !void {
    // A fixture or adapter that cannot certify read-index absence must keep
    // native transactional validation as its sole rejection authority.
    if (!source.strict_read_index_absence) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(request) };
    defer builder.deinit();
    for (prepared) |table| {
        const record = try builder.metadataTable(table.table_name);
        const Bucket = struct { group_id: u64, addresses: std.ArrayList(planner.storage.Address) = .empty };
        var buckets: std.ArrayList(Bucket) = .empty;
        const Commands = struct { items: std.ArrayList(planner.storage.Command) = .empty, needs_references: bool = false };
        var by_address: std.AutoHashMapUnmanaged(planner.storage.Address, Commands) = .empty;
        for (table.integrity_commands) |command| {
            const entry = try by_address.getOrPut(builder.alloc, command.address);
            if (!entry.found_existing) entry.value_ptr.* = .{};
            try entry.value_ptr.items.append(builder.alloc, command);
            entry.value_ptr.needs_references = entry.value_ptr.needs_references or command.operation == .release or command.operation == .repair_release;
        }
        var command_it = by_address.iterator();
        while (command_it.next()) |entry| {
            const address = entry.key_ptr.*;
            if (entry.value_ptr.items.items.len != 0 and entry.value_ptr.items.items[0].isTemporal()) {
                try builder.temporalProbe(table.table_name, address, entry.value_ptr.items.items, table.relational_schema_version, table.relational_integrity_generation_set);
                continue;
            }
            // Releases need the full reference set to prove RESTRICT. Other
            // commands need only the claim, never its potentially large fanout.
            if (entry.value_ptr.needs_references) {
                var state = try builder.statementStateFenced(table.table_name, address, table.relational_schema_version, table.relational_integrity_generation_set);
                try builder.applyStatementCommands(&state, address, entry.value_ptr.items.items, true);
                continue;
            }
            const group_id = for (ranges) |range| {
                if (range.table_id == record.table_id and std.mem.order(u8, range.start_key, &address.routing) != .gt and
                    (range.end_key == null or std.mem.order(u8, &address.routing, range.end_key.?) == .lt)) break range.group_id;
            } else return error.PreparedGenerationChanged;
            const bucket_index = for (buckets.items, 0..) |bucket, i| {
                if (bucket.group_id == group_id) break i;
            } else bucket: {
                try buckets.append(builder.alloc, .{ .group_id = group_id });
                break :bucket buckets.items.len - 1;
            };
            try buckets.items[bucket_index].addresses.append(builder.alloc, address);
        }
        for (buckets.items) |bucket| {
            var offset: usize = 0;
            while (offset < bucket.addresses.items.len) {
                const addresses = bucket.addresses.items[offset..@min(offset + 8, bucket.addresses.items.len)];
                const query = try std.json.Stringify.valueAlloc(builder.alloc, .{ .kind = "claims", .addresses = addresses, .schema_version = table.relational_schema_version, .generation_set = table.relational_integrity_generation_set }, .{});
                if (query.len > 4096) return error.TransactionTooLarge;
                var response = (try builder.lookup(table.table_name, &addresses[0].routing, .{ .relational_integrity_jobs_json = query })) orelse return error.InvalidIntegrityRecord;
                defer response.deinit(builder.alloc);
                try builder.charge(response.json.len);
                const Item = struct { address: planner.storage.Address, claim: ?planner.storage.Claim };
                const result = try record_reader.parseFromSliceLeaky(struct { claims: []const Item }, builder.alloc, response.json, .{ .allocate = .alloc_always });
                if (result.claims.len != addresses.len) return error.InvalidIntegrityRecord;
                for (result.claims, addresses) |item, address| {
                    if (!std.meta.eql(item.address, address)) return error.InvalidIntegrityRecord;
                    var state: Builder.StatementState = .{ .claim = item.claim };
                    try builder.applyStatementCommands(&state, address, by_address.get(address).?.items.items, true);
                }
                offset += addresses.len;
            }
        }
    }
}

/// Administrative recovery may edit invalid rows, not bypass new-value checks.
/// Only the target table's incomplete historical coverage is exempted; every
/// external parent still needs global UNIQUE coverage. Native prepares require
/// failed/diagnosed activation and lock its exact checkpoint through the repair decision.
pub fn prepareRepair(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, request: contract.TableCommitRequest, control: RequestContext) !Prepared {
    return prepareRepairs(alloc, source, metadata, ranges, &.{request}, &.{request.table_name}, control);
}

/// Discover eligible repairs only when primary mutations enter the cascade
/// closure. Other participants continue to require global UNIQUE coverage.
pub fn prepareWithRepairAdmission(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, admission: RepairAdmission, control: RequestContext) !Prepared {
    return prepareWithRepairAdmissionOnce(alloc, source, metadata, ranges, requests, admission, control) catch |err| return preparationError(err);
}

fn prepareWithRepairAdmissionOnce(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, admission: RepairAdmission, control: RequestContext) !Prepared {
    var prepared = try prepareModeRoutedWithTiming(alloc, source, metadata, ranges, requests, control, &.{}, false, &.{}, false, &.{}, admission);
    errdefer prepared.deinit();
    var parents: std.ArrayList([]const u8) = .empty;
    defer parents.deinit(alloc);
    for (prepared.tables) |table| if (!table.relational_repair) try parents.append(alloc, table.table_name);
    try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, parents.items, control);
    return prepared;
}

/// Repair targets keep native failed-checkpoint admission even when cascades
/// or other explicit writes enlist additional tables in the same transaction.
/// Every participant outside that set still requires completed UNIQUE coverage.
pub fn prepareRepairs(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, requests: []const contract.TableCommitRequest, repair_tables: []const []const u8, control: RequestContext) !Prepared {
    try validateRepairTargets(alloc, metadata, requests, repair_tables);
    var prepared = try prepareModeRouted(alloc, source, metadata, ranges, requests, control, repair_tables, false, &.{}, false);
    errdefer prepared.deinit();
    var parents: std.ArrayList([]const u8) = .empty;
    defer parents.deinit(alloc);
    for (prepared.tables) |table| if (!table.relational_repair) try parents.append(alloc, table.table_name);
    try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, parents.items, control);
    return prepared;
}

fn validateRepairTargets(alloc: Allocator, metadata: []const TableRecord, requests: []const contract.TableCommitRequest, repair_tables: []const []const u8) !void {
    if (repair_tables.len == 0) return error.InvalidConstraintActivation;
    for (repair_tables, 0..) |name, i| {
        for (repair_tables[0..i]) |prior| if (std.mem.eql(u8, name, prior)) return error.InvalidConstraintActivation;
        const included = for (requests) |request| {
            if (std.mem.eql(u8, name, request.table_name)) break true;
        } else false;
        if (!included) return error.InvalidConstraintActivation;
        const schema_json = for (metadata) |table| {
            if (std.mem.eql(u8, name, table.name)) break table.schema_json;
        } else return error.TableNotFound;
        if (!try requiresActivation(alloc, schema_json)) return error.InvalidConstraintActivation;
    }
}

/// Backfill writes only globally routed derived claims/references, never the
/// primary rows. Source versions remain real read-only 2PC participants. The
/// caller enlists its owner-bound activation checkpoint in this SAME decision.
pub fn prepareRetirementPage(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, table_name: []const u8, rows: []const BackfillRow, progress: @import("../storage/db/relational/integrity/retirement_contract.zig").Progress, request: RequestContext) !Prepared {
    if (rows.len > 128 or (progress.phase != .foreign_keys and progress.phase != .unique)) return error.InvalidConstraintRetirement;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(request) };
    defer builder.deinit();
    const table = try builder.load(table_name);
    if (table.view.version() != progress.schema_version or !std.mem.eql(u8, &@import("../storage/db/relational/integrity/activation_contract.zig").generationSet(table.catalog), &progress.generation_set)) return error.ConstraintRetirementChanged;
    const row_table_index = try builder.outputIndex(table_name, table.view.version());
    var plan = try builder.bindingPlanFiltered(table, progress.phase == .unique, progress.phase == .foreign_keys, progress);
    defer plan.deinit();
    var selected_fields: std.ArrayList([]const u8) = .empty;
    for (plan.uniques) |binding| try selected_fields.appendSlice(builder.alloc, try declarations.uniqueFields(builder.alloc, table.view.tableSchema().*, table.view.physicalLayout(), binding.definition));
    for (plan.foreign) |binding| try selected_fields.appendSlice(builder.alloc, binding.definition.child_columns);
    for (rows) |row| {
        try builder.charge(row.key.len + row.json.len);
        if (row.expected_content_digest == null) return error.MissingPrimaryObservation;
        try builder.appendPredicate(row_table_index, row.key, row.version, row.expected_content_digest);
        var prepared = try mapper.PreparedRelationalProjection.init(builder.alloc, row.json, table.view.tableSchema().*, table.view.physicalLayout(), selected_fields.items);
        defer prepared.deinit();
        const expansion = try plan.expand(builder.alloc, &.{.{ .key = row.key, .before = prepared.view, .repair = true }});
        for (expansion.partials) |dependency| if (progress.includes(dependency.reference.constraint_generation)) try builder.appendPartial(dependency);
        for (expansion.commands) |command| switch (command.command.operation) {
            .repair_detach => |reference| if (progress.includes(reference.constraint_generation)) try builder.appendCommand(command.table_name, command.command),
            .release_interval => if (progress.includes(command.command.address.generation)) try builder.appendCommand(command.table_name, command.command),
            else => {},
        };
        for (expansion.parents) |parent| if (progress.includes(parent.address.generation)) try builder.appendCommand(parent.table_name, .{
            .address = parent.address,
            .operation = .{ .repair_release = .{ .parent_table = parent.table_name, .parent_key = parent.parent_key } },
        });
    }
    for (builder.output.items, builder.command_lists.items, builder.predicate_lists.items) |*table_request, commands, predicates| {
        _ = try planner.storage.validateCommandAdmission(commands.items);
        table_request.integrity_commands = commands.items;
        table_request.predicates = predicates.items;
    }
    const owned_result_tables = try builder.output.toOwnedSlice(builder.alloc);
    return .{ .arena = arena, .tables = owned_result_tables };
}

pub fn prepareBackfill(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, table_name: []const u8, rows: []const BackfillRow, phase: BackfillPhase) !Prepared {
    return prepareBackfillControlled(alloc, source, metadata, table_name, rows, phase, .{});
}

/// Revalidate a rejected page without replaying its mutations. One witnessed
/// violation is sufficient, but its exact claim bytes (including absence) and
/// every original source observation must survive through the 2PC decision.
/// Returns false when the rejected dependency is no longer invalid.
pub fn guardBackfillFailure(prepared: *Prepared, source: reads.TableReadSource, failure: []const u8, control: RequestContext) !bool {
    const unique = std.mem.eql(u8, failure, "UniqueConstraintViolation") or std.mem.eql(u8, failure, "unique_constraint_violation");
    const missing = std.mem.eql(u8, failure, "ForeignKeyParentMissing") or std.mem.eql(u8, failure, "foreign_key_parent_missing");
    if (!unique and !missing) return true;
    const owned = prepared.arena.allocator();
    const requests = try owned.dupe(contract.TableCommitRequest, prepared.tables);
    prepared.tables = requests;
    var observed_bytes: usize = 0;
    for (requests) |*request| {
        var proposed = std.AutoHashMap(planner.storage.Address, planner.storage.Claim).init(owned);
        defer proposed.deinit();
        for (request.integrity_commands) |command| {
            try control.ensureActive();
            if (unique) {
                if (command.operation != .establish) continue;
                const claim = command.operation.establish;
                if (proposed.get(command.address)) |old| {
                    if (!std.mem.eql(u8, old.parent_table, claim.parent_table) or !std.mem.eql(u8, old.parent_key, claim.parent_key)) return true;
                    continue;
                }
                try proposed.put(command.address, claim);
            } else if (command.operation != .attach) continue;
            const query = try std.json.Stringify.valueAlloc(owned, .{ .kind = "references", .address = command.address, .limit = @as(u32, 1) }, .{});
            var response = try source.lookup(owned, request.table_name, &command.address.routing, .{
                .relational_integrity_jobs_json = query,
                .execution_deadline_ns = control.deadline_ns,
                .execution_io = control.deadline_io,
                .cancellation = control.cancellation,
            }, .read_index);
            defer if (response) |*value| value.deinit(owned);
            var expected: ?[]const u8 = null;
            if (response) |value| {
                if (value.json.len > 4 * 1024 * 1024 - observed_bytes) return error.TransactionTooLarge;
                observed_bytes += value.json.len;
                const observed = try record_reader.parseFromSliceLeaky(struct { address: planner.storage.Address, claim: planner.storage.Claim }, owned, value.json, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
                if (!std.meta.eql(observed.address, command.address)) return error.InvalidIntegrityAddress;
                if (missing) continue;
                const wanted = command.operation.establish;
                if (std.mem.eql(u8, observed.claim.parent_table, wanted.parent_table) and std.mem.eql(u8, observed.claim.parent_key, wanted.parent_key)) continue;
                expected = try observed.claim.encode(owned, command.address);
            } else if (unique) continue;
            const guards = try owned.alloc(types.TransactionIntegrityOperation, 1);
            guards[0] = .{
                .routing_key = try owned.dupe(u8, &command.address.routing),
                .key = try owned.dupe(u8, &command.address.claimKey()),
                .kind = .guard,
                .expected_value = expected,
            };
            request.integrity = guards;
            return true;
        }
    }
    return false;
}

test "distributed txn activation failure guards absence and abandons repaired parent observations" {
    const a = std.testing.allocator;
    const address = try planner.storage.Address.init(@splat(1), "tuple");
    const reference: planner.storage.Reference = .{ .child_table = "children", .child_key = "c", .constraint_name = "fk", .constraint_generation = @splat(2) };
    const Fixture = struct {
        present: bool,
        address: planner.storage.Address,
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, _: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.present) return null;
            return .{ .json = try std.json.Stringify.valueAlloc(allocator, .{ .address = self.address, .claim = planner.storage.Claim{ .tuple = "tuple", .parent_table = "parents", .parent_key = "p", .schema_version = 1 } }, .{}), .version = 0 };
        }
    };
    for ([_]bool{ false, true }) |present| {
        var fixture: Fixture = .{ .present = present, .address = address };
        const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } };
        var prepared: Prepared = .{ .arena = std.heap.ArenaAllocator.init(a), .tables = &.{
            .{ .table_name = "children", .predicates = &.{.{ .key = "c", .expected_version = 7, .expected_content_digest = @splat(3) }} },
            .{ .table_name = "parents", .integrity_commands = &.{.{ .address = address, .operation = .{ .attach = reference } }} },
        } };
        defer prepared.deinit();
        try std.testing.expectEqual(!present, try guardBackfillFailure(&prepared, source, "ForeignKeyParentMissing", .{}));
        if (!present) {
            const guard = prepared.tables[1].integrity[0];
            try std.testing.expectEqual(.guard, guard.kind);
            try std.testing.expectEqual(null, guard.expected_value);
            try std.testing.expectEqualSlices(u8, &address.claimKey(), guard.key);
            try std.testing.expectEqualSlices(u8, &address.routing, guard.routing_key);
            try std.testing.expectEqual(@as(usize, 1), prepared.tables[0].predicates.len);
        }
    }
}

fn prepareBackfillControlled(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, table_name: []const u8, rows: []const BackfillRow, phase: BackfillPhase, request: RequestContext) !Prepared {
    return prepareBackfillMode(alloc, source, metadata, table_name, rows, phase, null, null, request);
}

/// Selected historical validation uses ordinary attachment, with the same
/// exact primary observations and parent participants as activation. It never
/// rewrites the child row or grants historical missing-parent exemptions.
pub const ForeignKeyValidationSource = struct {
    arena: std.heap.ArenaAllocator,
    value: @import("../storage/db/relational/schema_change/schema_owner_contract.zig").ForeignKeySource,
    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Capture selected live parent generations through the same typed catalog and
/// comparison checks used by ordinary mutations. One pinned route view and the
/// builder cache amortize reads across constraints sharing a parent. This is
/// preparation only: each later parent effect still has its ordinary 2PC guard.
pub fn captureForeignKeyValidationSource(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, table_name: []const u8, names: []const []const u8, request: RequestContext) !ForeignKeyValidationSource {
    const owner = @import("../storage/db/relational/schema_change/schema_owner_contract.zig");
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    var builder: Builder = .{ .alloc = scratch.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(request) };
    defer builder.deinit();
    const child = try builder.load(table_name);
    try requireForeignKeyValidationSelection(child, names);
    var plan = try builder.bindingPlanSelection(child, false, true, null, names);
    defer plan.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    const parents = try a.alloc(owner.ForeignKeyParent, names.len);
    for (names, parents) |name, *target| {
        try builder.control.ensureActive();
        const binding = for (plan.foreign) |foreign| {
            if (std.mem.eql(u8, foreign.definition.name, name)) break foreign;
        } else return error.InvalidSchemaValidationJob;
        const parent = try builder.load(binding.definition.parent_table);
        const record = try builder.metadataTable(parent.name);
        const unique = parent.catalog.findGeneration(binding.parent_generation) orelse return error.PreparedGenerationChanged;
        target.* = .{
            .constraint_name = try a.dupe(u8, name),
            .declared_parent = try a.dupe(u8, binding.definition.parent_table),
            .parent_table = try a.dupe(u8, parent.name),
            .parent_table_id = record.table_id,
            .parent_schema_version = parent.view.version(),
            .parent_schema = parent.catalog.schema_digest,
            .parent_public = owner.hash(record.schema_json),
            .parent_catalog = parent.catalog_digest,
            .parent_unique = try a.dupe(u8, unique.definition.name),
            .parent_generation = binding.parent_generation,
            .parent_definition = unique.definition.fingerprint,
        };
    }
    const value: owner.ForeignKeySource = .{ .table_name = try a.dupe(u8, table_name), .parents = parents };
    try value.validate();
    return .{ .arena = arena, .value = value };
}

pub fn prepareForeignKeyValidationPage(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, table_name: []const u8, rows: []const BackfillRow, names: []const []const u8, request: RequestContext) !Prepared {
    return prepareBackfillMode(alloc, source, metadata, table_name, rows, .foreign_key, names, ranges, request);
}

fn requireForeignKeyValidationSelection(table: *Loaded, names: []const []const u8) !void {
    if (names.len == 0 or names.len > 256) return error.InvalidSchemaValidationJob;
    var bytes: usize = 0;
    for (names, 0..) |name, i| {
        bytes = std.math.add(usize, bytes, name.len) catch return error.InvalidSchemaValidationJob;
        if (name.len == 0 or name.len > 4096 or bytes > 1024 * 1024 or std.mem.indexOfScalar(u8, name, 0) != null) return error.InvalidSchemaValidationJob;
        for (names[0..i]) |prior| if (std.mem.eql(u8, prior, name)) return error.InvalidSchemaValidationJob;
        const selected = for (table.foreign) |definition| {
            if (std.mem.eql(u8, name, definition.name)) break definition;
        } else return error.SqlConstraintNotFound;
        if (!selected.not_valid or selected.match == .partial) return error.InvalidSchemaValidationJob;
    }
}

/// Keep the catalog's native owner on activation intents, including empty
/// checkpoints. The transaction router revalidates it against the live cut.
pub fn bindActivationParticipant(intent: *contract.TableCommitRequest, persistence: ?@import("../common/relation_persistence.zig").Descriptor, control: RequestContext) !void {
    intent.relation_owner_minter = try activationOwnerMinter(persistence, control);
    intent.sql_persistence = persistence;
}

pub fn activationOwnerMinter(persistence: ?@import("../common/relation_persistence.zig").Descriptor, control: RequestContext) !?@import("../common/relation_owner_authority.zig").Minter {
    const descriptor = persistence orelse return null;
    if (descriptor.kind != .temporary) return null;
    const minter = control.sql_relation_owner_minter orelse return null;
    if (control.sql_relation_owner) |owner| {
        if (!owner.eql(minter.owner)) return error.SqlTemporaryRelationNotOwned;
    }
    try descriptor.requireConnectionOwner(minter.owner);
    return minter;
}

fn prepareBackfillMode(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, table_name: []const u8, rows: []const BackfillRow, phase: BackfillPhase, validation_names: ?[]const []const u8, coverage_ranges: ?[]const RangeRecord, request: RequestContext) !Prepared {
    if (rows.len > 4096) return error.TransactionTooLarge;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(request) };
    defer builder.deinit();
    const table = try builder.load(table_name);
    if (validation_names) |names| try requireForeignKeyValidationSelection(table, names);
    const row_table_index = try builder.outputIndex(table_name, table.view.version());
    try bindActivationParticipant(&builder.output.items[row_table_index], table.persistence, builder.control);
    // An empty native page has no claims, references, or parent observations.
    // Its source catalog is still validated above, and the caller commits the
    // exact activation checkpoint/EOF CAS. Resolving external parents here
    // would unnecessarily require public routes inside a private empty restore
    // cohort and can prevent TRUNCATE from ever completing validation.
    if (rows.len == 0) {
        const owned_result_tables = try builder.output.toOwnedSlice(builder.alloc);
        return .{ .arena = arena, .tables = owned_result_tables };
    }
    var plan = try builder.bindingPlanSelection(table, phase == .unique, phase == .foreign_key, null, validation_names);
    defer plan.deinit();
    var selected_fields: std.ArrayList([]const u8) = .empty;
    for (plan.uniques) |binding| try selected_fields.appendSlice(builder.alloc, try declarations.uniqueFields(builder.alloc, table.view.tableSchema().*, table.view.physicalLayout(), binding.definition));
    for (plan.foreign) |binding| try selected_fields.appendSlice(builder.alloc, binding.definition.child_columns);
    var validation_failure: ?[]const u8 = null;
    var backfill_partial = false;
    const expressions = @import("../schema/relational_expression.zig");
    var expression_bytes: usize = expressions.max_allocated_bytes;
    var execution = expressions.Execution.init(builder.alloc, &expression_bytes);
    execution.numeric.ptr = &builder.control;
    execution.numeric.checkpoint = struct {
        fn poll(ptr: ?*anyopaque) anyerror!void {
            const control: *RequestContext = @ptrCast(@alignCast(ptr.?));
            try control.ensureActive();
        }
    }.poll;
    for (rows) |row| {
        try builder.control.ensureActive();
        try builder.charge(row.key.len + row.json.len);
        if (row.expected_content_digest == null) return error.MissingPrimaryObservation;
        try builder.appendPredicate(row_table_index, row.key, row.version, row.expected_content_digest);
        if (phase == .check) {
            const checks = table.view.validator().?.execution.checks orelse return error.ConstraintNotFound;
            // Retained parent-arena capacity and work are admitted across the
            // whole page, not reset for each projected row or CHECK plan.
            var scratch: expressions.ExecutionScratch = undefined;
            scratch.init(&execution);
            defer scratch.deinit();
            try execution.charge(row.json.len);
            var parsed = std.json.parseFromSlice(std.json.Value, execution.alloc, row.json, .{ .allocate = .alloc_always, .parse_numbers = false }) catch |err| return scratch.failure(err);
            defer parsed.deinit();
            if (parsed.value != .object) return error.InvalidBatchRequest;
            const columns = table.view.tableSchema().relational_columns;
            for (row.json_null_fields) |name| {
                try execution.charge(1 +| name.len);
                try builder.charge(name.len +| @sizeOf([]const u8));
                const ordinal = table.view.physicalLayout().ordinalForName(columns, name) orelse return error.InvalidBatchRequest;
                if (columns[ordinal].column_type != .json) return error.InvalidBatchRequest;
                const value = parsed.value.object.get(name) orelse return error.InvalidBatchRequest;
                if (value != .null) return error.InvalidBatchRequest;
            }
            var nulls: @import("../sql/row_value.zig").JsonNulls = undefined;
            nulls.initRegion(execution.alloc, expression_bytes, &execution.numeric);
            defer nulls.deinit();
            nulls.bindAdmission(&expression_bytes) catch |err| return scratch.failure(err);
            nulls.import(row.json_null_fields) catch |err| return if (err == error.InvalidSqlProgram) error.InvalidBatchRequest else scratch.failure(err);
            if (try checks.firstFailureTypedJsonWithExecution(&execution, parsed.value, &nulls)) |failure| {
                validation_failure = try std.fmt.allocPrint(builder.alloc, "CHECK {s}: {s}", .{ checks.definitions[failure.index].name, @errorName(failure.reason) });
                break;
            }
            continue;
        }
        var prepared = try mapper.PreparedRelationalProjection.init(builder.alloc, row.json, table.view.tableSchema().*, table.view.physicalLayout(), selected_fields.items);
        defer prepared.deinit();
        const mutations = [_]planner.Mutation{.{ .key = row.key, .after = prepared.view }};
        const expansion = (if (validation_names != null) plan.expand(builder.alloc, &mutations) else plan.expandHistorical(builder.alloc, &mutations)) catch |err| switch (err) {
            error.ForeignKeyMatchFullViolation, error.TemporalEmptyRange => {
                validation_failure = @errorName(err);
                break;
            },
            else => return err,
        };
        if (phase == .foreign_key) for (expansion.partials) |dependency| {
            backfill_partial = true;
            try builder.appendPartial(dependency);
        };
        for (expansion.commands) |command| {
            const selected = switch (command.command.operation) {
                .establish, .establish_interval => phase == .unique,
                .attach, .attach_historical => phase == .foreign_key,
                else => false,
            };
            if (selected) try builder.appendCommand(command.table_name, command.command);
        }
    }
    for (builder.output.items, builder.command_lists.items, builder.predicate_lists.items) |*table_request, commands, predicates| {
        _ = try planner.storage.validateCommandAdmission(commands.items);
        const participant = try builder.load(table_request.table_name);
        try bindActivationParticipant(table_request, participant.persistence, builder.control);
        table_request.integrity_commands = if (validation_failure == null) commands.items else &.{};
        table_request.predicates = predicates.items;
    }
    if (coverage_ranges) |ranges| {
        var parents: std.ArrayList([]const u8) = .empty;
        for (builder.output.items) |table_request| if (table_request.integrity_commands.len != 0) try parents.append(builder.alloc, table_request.table_name);
        try requireUniqueCoverageFor(&builder, ranges, parents.items);
    }
    const owned_result_tables = try builder.output.toOwnedSlice(builder.alloc);
    return .{ .arena = arena, .tables = owned_result_tables, .validation_failure = validation_failure, .backfill_partial = backfill_partial };
}

test "empty activation page validates source catalog without probing external parents" {
    const alloc = std.testing.allocator;
    const definition =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const encoded = try testCatalogEnvelope(alloc, 12, definition);
    defer alloc.free(encoded);
    const Fake = struct {
        catalog: []const u8,
        calls: usize = 0,
        fn lookup(ptr: *anyopaque, allocator: Allocator, name: []const u8, key: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("children", name);
            try std.testing.expectEqualStrings("", key);
            try std.testing.expect(opts.relational_integrity_catalog);
            self.calls += 1;
            return .{ .json = try allocator.dupe(u8, self.catalog), .version = 0 };
        }
    };
    var fake: Fake = .{ .catalog = encoded };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined } };
    const persistence: @import("../common/relation_persistence.zig").Descriptor = .{
        .kind = .unlogged,
        .owner_node_id = 7,
        .owner_store_id = 7,
        .generation_instance = @splat(1),
        .data_generation = 2,
    };
    const metadata = [_]TableRecord{.{ .table_id = 12, .name = "children", .schema_json = definition, .sql_persistence = persistence }};
    var prepared = try prepareBackfillWithCoverage(alloc, source, &metadata, &.{}, "children", &.{}, .foreign_key);
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expectEqual(@as(usize, 1), prepared.tables.len);
    try std.testing.expectEqualStrings("children", prepared.tables[0].table_name);
    try std.testing.expectEqualDeep(persistence, prepared.tables[0].sql_persistence.?);
    try std.testing.expectEqual(@as(usize, 0), prepared.tables[0].integrity_commands.len);
    try std.testing.expectEqual(@as(usize, 0), prepared.tables[0].writes.len);
    try std.testing.expectError(error.TableNotFound, prepareBackfillWithCoverage(alloc, source, &metadata, &.{}, "children", &.{.{ .key = "row", .json = "{\"id\":1}", .version = 1, .expected_content_digest = @splat(1) }}, .foreign_key));
    fake.catalog = "{}";
    if (prepareBackfillWithCoverage(alloc, source, &metadata, &.{}, "children", &.{}, .foreign_key)) |unexpected| {
        var owned = unexpected;
        owned.deinit();
        return error.TestUnexpectedResult;
    } else |_| {}
}

pub fn prepareBackfillWithCoverage(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, table_name: []const u8, rows: []const BackfillRow, phase: BackfillPhase) !Prepared {
    return prepareBackfillWithCoverageControlled(alloc, source, metadata, ranges, table_name, rows, phase, .{});
}

pub fn prepareBackfillWithCoverageControlled(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, ranges: []const RangeRecord, table_name: []const u8, rows: []const BackfillRow, phase: BackfillPhase, request: RequestContext) !Prepared {
    const control = try boundedControl(request);
    var prepared = try prepareBackfillControlled(alloc, source, metadata, table_name, rows, phase, control);
    errdefer prepared.deinit();
    if (phase == .foreign_key) {
        var parent_names = std.ArrayList([]const u8).empty;
        defer parent_names.deinit(alloc);
        for (prepared.tables) |table| {
            if (table.integrity_commands.len != 0) try parent_names.append(alloc, table.table_name);
        }
        try ensureUniqueCoverageControlled(alloc, source, metadata, ranges, parent_names.items, control);
    }
    return prepared;
}

test "distributed txn preparation pins one routing view and releases it" {
    const Fixture = struct {
        view: reads.JoinReadView = undefined,
        acquisitions: usize = 0,
        lookups: usize = 0,
        observation_lookups: usize = 0,
        releases: usize = 0,
        fn acquire(ptr: *anyopaque, _: Allocator, budget: @import("antfly_server_test_sources").local_test_sources.api_table_router.RouteBudget) !*reads.JoinReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try budget.check();
            self.acquisitions += 1;
            return &self.view;
        }
        fn destroy(view: *reads.JoinReadView) void {
            const self: *@This() = @fieldParentPtr("view", view);
            self.releases += 1;
        }
        fn original(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            return error.TestUnexpectedResult;
        }
        fn lookup(ptr: *anyopaque, _: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(.read_index, consistency);
            self.lookups += 1;
            if (opts.relational_integrity_jobs_json.len != 0) {
                if (std.mem.eql(u8, key, "job")) {
                    try std.testing.expect(!opts.privacy_original);
                    return error.StorageReadTemporarilyUnavailable;
                }
                try std.testing.expect(opts.privacy_original and !opts.include_primary_digest);
                self.observation_lookups += 1;
                if (self.observation_lookups == 1) return error.StorageReadTemporarilyUnavailable;
            }
            return null;
        }
    };
    var fixture: Fixture = .{};
    fixture.view = .{ .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } }, .destroy = Fixture.destroy };
    var builder: Builder = .{ .alloc = std.testing.allocator, .metadata = &.{}, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.original, .scan = undefined, .query = undefined, .acquire_join_view = Fixture.acquire } } };
    {
        defer builder.deinit();
        try std.testing.expect(try builder.lookup("rows", "a", .{}) == null);
        try std.testing.expect(try builder.lookup("rows", "b", .{}) == null);
        // Observation batches share a wire field with metadata controls.
        // Only the trusted preimage path gets to spend a recovery retry.
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, builder.lookup("rows", "job", .{ .relational_integrity_jobs_json = "{}" }));
        try std.testing.expectEqual(0, builder.owner_read_retries);
        const query = try observationQuery(std.testing.allocator, &.{ "a", "b" }, 1, @splat(1));
        defer std.testing.allocator.free(query);
        try std.testing.expect(try builder.lookupCaptured("rows", "a", .{ .relational_integrity_jobs_json = query }, true) == null);
        try std.testing.expectEqual(1, builder.owner_read_retries);
        try std.testing.expectEqual(2, fixture.observation_lookups);
        try std.testing.expectEqual(1, fixture.acquisitions);
        try std.testing.expectEqual(5, fixture.lookups);
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.releases);
}

test "distributed txn preparation retries a recovering owner only inside the original read budget" {
    const Fixture = struct {
        const Io = std.Io;
        const ms = std.time.ns_per_ms;
        now_ns: i96 = 0,
        waits: usize = 0,
        calls: usize = 0,
        unavailable: usize = 0,
        failure: anyerror = error.StorageReadTemporarilyUnavailable,
        deadline: u64 = 100 * ms,
        cancel_during_wait: bool = false,
        canceled: std.atomic.Value(bool) = .init(false),

        fn now(ptr: ?*anyopaque, clock: Io.Clock) Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            std.debug.assert(clock == .awake);
            return .fromNanoseconds(self.now_ns);
        }

        fn sleep(ptr: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.waits += 1;
            self.now_ns += timeout.duration.raw.toNanoseconds();
            if (self.cancel_during_wait) self.canceled.store(true, .release);
        }

        fn lookup(ptr: *anyopaque, _: Allocator, table: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("parent", table);
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expectEqual(self.deadline, opts.execution_deadline_ns.?);
            try std.testing.expect(opts.execution_io != null and opts.cancellation != null);
            try std.testing.expectEqual(key.len == 0, opts.relational_integrity_catalog);
            if (key.len != 0) try std.testing.expect(opts.include_primary_digest and opts.privacy_original);
            if (self.calls <= self.unavailable) return self.failure;
            return null;
        }
    };
    const t = std.testing;
    var fixture: Fixture = .{ .unavailable = 1 };
    var vtable = t.io.vtable.*;
    vtable.now = Fixture.now;
    vtable.sleep = Fixture.sleep;
    const clock: std.Io = .{ .userdata = &fixture, .vtable = &vtable };
    var builder: Builder = .{
        .alloc = t.allocator,
        .metadata = &.{},
        .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } },
        .control = .{
            .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&clock),
            .deadline_ns = fixture.deadline,
            .cancellation = types.CancellationToken.fromAtomic(&fixture.canceled),
        },
    };
    defer builder.deinit();
    const catalog_read: types.LookupOptions = .{ .relational_integrity_catalog = true };
    try t.expect(try builder.lookup("parent", "", catalog_read) == null);
    try t.expectEqual(2, fixture.calls);
    fixture.unavailable = 3;
    try t.expect(try builder.lookup("parent", "row", .{}) == null);
    try t.expectEqual(4, fixture.calls);
    fixture.unavailable = 100;
    try t.expectError(error.StorageReadTemporarilyUnavailable, builder.lookup("parent", "second", .{}));
    try t.expectError(error.StorageReadTemporarilyUnavailable, builder.lookup("parent", "", catalog_read));
    try t.expectEqual(7, fixture.calls);
    try t.expectEqual(3, fixture.waits);
    try t.expectEqual(42 * Fixture.ms, fixture.now_ns);

    builder.owner_read_retries = 0;
    for ([_]anyerror{ error.Forbidden, error.SqlRelationOwnerChanged, error.PreparedGenerationChanged, error.ConnectionResetByPeer, error.Timeout, error.CommitDecisionUnknown }) |err| {
        fixture.failure = err;
        try t.expectError(err, builder.lookup("parent", "", catalog_read));
    }
    try t.expectEqual(3, fixture.waits);
    fixture.failure = error.StorageReadTemporarilyUnavailable;
    fixture.now_ns = fixture.deadline - Fixture.ms;
    try t.expectError(error.StorageReadTemporarilyUnavailable, builder.lookup("parent", "", catalog_read));
    try t.expectEqual(3, fixture.waits);
    fixture.now_ns = fixture.deadline;
    try t.expectError(error.DeadlineExceeded, builder.lookup("parent", "", catalog_read));
    fixture.deadline += 100 * Fixture.ms;
    builder.control.deadline_ns = fixture.deadline;
    fixture.cancel_during_wait = true;
    const calls = fixture.calls;
    try t.expectError(error.Canceled, builder.lookup("parent", "", catalog_read));
    try t.expectEqual(calls + 1, fixture.calls);
    try t.expectEqual(4, fixture.waits);
}

test "distributed txn primary prefetch retries transient owner reads once after draining the wave" {
    const Mode = enum { recover, persistent, unavailable, unavailable_persistent, transport, mixed, canceled, deadline };
    const Fixture = struct {
        mode: Mode,
        calls: [8]std.atomic.Value(usize) = @splat(.init(0)),
        finished: std.atomic.Value(usize) = .init(0),
        canceled: std.atomic.Value(bool) = .init(false),
        now_ns: std.atomic.Value(u64) = .init(10),

        fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return .{ .nanoseconds = self.now_ns.load(.acquire) };
        }

        fn lookup(ptr: *anyopaque, alloc: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const index = key[0] - 'a';
            const attempt = self.calls[index].fetchAdd(1, .monotonic);
            defer _ = self.finished.fetchAdd(1, .release);
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expect(opts.include_primary_digest);
            try std.testing.expectEqual(@as(?u64, 50), opts.execution_deadline_ns);
            try std.testing.expect(opts.execution_io != null);
            try std.testing.expect(opts.cancellation != null);
            if (attempt != 0) try std.testing.expect(self.finished.load(.acquire) >= 8);
            if (index == 1) {
                if (attempt == 0) switch (self.mode) {
                    .unavailable, .unavailable_persistent => return error.StorageReadTemporarilyUnavailable,
                    .transport => return error.ConnectionResetByPeer,
                    .canceled => self.canceled.store(true, .release),
                    .deadline => self.now_ns.store(60, .release),
                    else => {},
                };
                if (self.mode == .unavailable_persistent) return error.StorageReadTemporarilyUnavailable;
                if (attempt == 0 or self.mode == .persistent) return error.ConcurrencyUnavailable;
            }
            if (index == 3 and attempt == 0) {
                if (self.mode == .mixed) return error.StorageReadTemporarilyUnavailable;
                if (self.mode == .recover or self.mode == .persistent) return error.ConcurrencyUnavailable;
            }
            return .{ .json = try alloc.dupe(u8, "{}"), .version = 7, .expected_content_digest = @splat(3) };
        }
    };
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    inline for (std.meta.tags(Mode)) |mode| {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var fixture: Fixture = .{ .mode = mode };
        var clock_vtable = std.testing.io.vtable.*;
        clock_vtable.now = Fixture.now;
        const clock: std.Io = .{ .userdata = &fixture, .vtable = &clock_vtable };
        var table: Loaded = undefined;
        table.name = "rows";
        var builder: Builder = .{
            .alloc = arena.allocator(),
            .metadata = &.{},
            .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } },
            .control = .{
                .fanout_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io),
                .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&clock),
                .deadline_ns = 50,
                .cancellation = types.CancellationToken.fromAtomic(&fixture.canceled),
            },
        };
        defer builder.deinit();
        const keys = [_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h" };
        if (mode == .recover or mode == .unavailable or mode == .mixed) {
            try builder.preloadWork(&table, &keys);
            try std.testing.expectEqual(keys.len, builder.work.items.len);
            for (keys, builder.work.items) |key, work| {
                try std.testing.expectEqualStrings(key, work.key);
                try std.testing.expectEqualStrings("{}", work.before.?.json);
                try std.testing.expectEqual(@as(u64, 7), work.observed_version);
            }
        } else {
            const expected = switch (mode) {
                .persistent => error.ConcurrencyUnavailable,
                .unavailable_persistent => error.StorageReadTemporarilyUnavailable,
                .transport => error.ConnectionResetByPeer,
                .canceled => error.Canceled,
                .deadline => error.DeadlineExceeded,
                .recover, .unavailable, .mixed => unreachable,
            };
            try std.testing.expectError(expected, builder.preloadWork(&table, &keys));
            try std.testing.expectEqual(@as(usize, 0), builder.work.items.len);
        }
        for (&fixture.calls, 0..) |*calls, index| {
            const retried = ((mode == .recover or mode == .mixed) and (index == 1 or index == 3)) or
                ((mode == .persistent or mode == .unavailable or mode == .unavailable_persistent) and index == 1);
            try std.testing.expectEqual(@as(usize, if (retried) 2 else 1), calls.load(.acquire));
        }
    }
}

test "distributed txn primary prefetch owns observations and drains failed batches" {
    const Fixture = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fail: bool,
        fn lookup(ptr: *anyopaque, alloc: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expect(opts.include_primary_digest);
            try std.testing.expect(opts.execution_io == null);
            if (self.fail and std.mem.eql(u8, key, "b")) return error.InjectedReadFailure;
            return .{ .json = try alloc.dupe(u8, "{}"), .version = 7, .expected_content_digest = @splat(3) };
        }
    };
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    for ([_]bool{ false, true }) |fail| {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var fixture: Fixture = .{ .fail = fail };
        var table: Loaded = undefined;
        table.name = "rows";
        var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .metadata = &.{}, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } }, .control = .{ .fanout_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) } };
        defer builder.deinit();
        const keys = [_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h", "i" };
        if (fail) {
            try std.testing.expectError(error.InjectedReadFailure, builder.preloadWork(&table, &keys));
            try std.testing.expectEqual(@as(usize, 8), fixture.calls.load(.monotonic));
            try std.testing.expectEqual(@as(usize, 0), builder.work.items.len);
        } else {
            try builder.preloadWork(&table, &keys);
            try std.testing.expectEqual(keys.len, fixture.calls.load(.monotonic));
            for (keys, builder.work.items) |key, work| {
                try std.testing.expectEqualStrings(key, work.key);
                try std.testing.expectEqualStrings("{}", work.before.?.json);
                try std.testing.expectEqual(@as(u64, 7), work.observed_version);
                try std.testing.expectEqual(@as([32]u8, @splat(3)), work.observed_digest.?);
                try std.testing.expect(work == try builder.getWork(&table, key));
            }
            try std.testing.expectEqual(keys.len, fixture.calls.load(.monotonic));
        }
    }
}

pub fn testCatalogEnvelope(alloc: Allocator, table_id: u64, json: []const u8) ![]u8 {
    var parsed = try schema_api.parseValidatedTableSchema(alloc, json);
    defer parsed.deinit(alloc);
    const runtime = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer schema.freeSchema(alloc, runtime);
    const bytes = try schema.serializeSchema(alloc, runtime);
    defer alloc.free(bytes);
    var digest: planner.storage.Digest = undefined;
    std.crypto.hash.Blake3.hash(bytes, &digest, .{});
    const definitions = try declarations.definitionFingerprints(alloc, parsed, runtime);
    defer declarations.freeDefinitions(alloc, definitions);
    var update = try catalog.prepareWithChecks(alloc, null, try catalog.incarnationFromTableId(table_id), runtime.version, digest, definitions, try declarations.checksFingerprint(alloc, parsed));
    defer update.deinit();
    const encoded = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(update.value.len));
    defer alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, update.value);
    const id = try std.fmt.allocPrint(alloc, "{d}", .{table_id});
    defer alloc.free(id);
    return std.json.Stringify.valueAlloc(alloc, .{ .catalog = encoded, .schema_version = runtime.version, .table_id = id }, .{});
}

/// Test fixture bridge: derive the native typed arbiter tuple from the same
/// catalog and binding plan used by production owner resolution.
pub fn testConflictTuple(alloc: Allocator, source: reads.TableReadSource, metadata: []const TableRecord, name: []const u8, columns: []const []const u8, write: types.BatchWrite) ![]u8 {
    var builder: Builder = .{ .alloc = alloc, .source = source, .metadata = metadata, .control = try boundedControl(.{}) };
    defer builder.deinit();
    const loaded = try builder.load(name);
    var plan = try builder.bindingPlanSelected(loaded, true, false);
    defer plan.deinit();
    const selected = try plan.bindConflictExpressions(alloc, columns, &.{}, &.{});
    defer alloc.free(selected);
    var row = try mapper.PreparedRelationalWrite.initTyped(alloc, alloc, alloc, false, write.key, write.value, null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), write.json_null_fields, false);
    defer row.deinit(alloc);
    const addresses = try plan.conflictAddresses(alloc, selected, try row.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()));
    if (addresses.len != 1) return error.TestUnexpectedArbiter;
    return alloc.dupe(u8, addresses[0].tuple);
}

test "distributed txn global unique coverage checks every owner and rejects stale incomplete proofs" {
    const alloc = std.testing.allocator;
    const activation = @import("../storage/db/relational/integrity/activation_contract.zig");
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const envelope = try testCatalogEnvelope(alloc, 1, schema_json);
    defer alloc.free(envelope);
    var parsed = try std.json.parseFromSlice(struct { catalog: []const u8, schema_version: u32, table_id: []const u8 }, alloc, envelope, .{});
    defer parsed.deinit();
    const bytes = try alloc.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(parsed.value.catalog));
    defer alloc.free(bytes);
    try std.base64.standard.Decoder.decode(bytes, parsed.value.catalog);
    var native_catalog = try catalog.decode(alloc, bytes);
    defer native_catalog.deinit();
    const Fake = struct {
        envelope: []const u8,
        digest: planner.storage.Digest,
        generation_set: planner.storage.Digest,
        calls: usize = 0,
        ready: bool = false,
        stale: bool = false,
        conflict_claim: ?planner.storage.Claim = null,
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@import("../storage/read_consistency.zig").ReadConsistency.read_index, consistency);
            try std.testing.expect(opts.execution_deadline_ns != null);
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, self.envelope), .version = 0 };
            if (opts.relational_integrity_jobs_json.len != 0) {
                const claim = self.conflict_claim orelse return null;
                var requested = try std.json.parseFromSlice(struct { address: planner.storage.Address }, allocator, opts.relational_integrity_jobs_json, .{ .ignore_unknown_fields = true });
                defer requested.deinit();
                return .{ .json = try std.json.Stringify.valueAlloc(allocator, .{ .address = requested.value.address, .claim = claim }, .{}), .version = 0 };
            }
            try std.testing.expectEqualStrings("{\"mode\":\"status\"}", opts.relational_activation_json);
            const first = key.len == 0;
            self.calls += 1;
            const status = .{
                .schema_version = @as(u32, if (self.stale) 2 else 1),
                .schema_digest = self.digest,
                .generation_set = self.generation_set,
                .owner = @as([32]u8, @splat(1)),
                .range_start = @as([]const u8, if (first) "" else "m"),
                .range_end = @as([]const u8, if (first) "m" else ""),
                .unique_covered = first or self.ready,
                .state = activation.State.validating,
                .phase = activation.Phase.foreign_key,
                .rows_scanned = @as(u64, 5),
                .failure = @as([]const u8, ""),
            };
            return .{ .json = try std.json.Stringify.valueAlloc(allocator, status, .{}), .version = 0 };
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
            return error.UnexpectedCall;
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .envelope = envelope, .digest = native_catalog.schema_digest, .generation_set = activation.generationSet(native_catalog) };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
    const tables = [_]TableRecord{.{ .table_id = 1, .name = "rows", .placement_role = "data", .schema_json = schema_json }};
    const ranges = [_]RangeRecord{ .{ .group_id = 11, .table_id = 1, .start_key = "m" }, .{ .group_id = 10, .table_id = 1, .start_key = "", .end_key = "m" } };
    try std.testing.expectError(error.ConstraintActivationPending, ensureUniqueCoverage(alloc, source, &tables, &ranges, &.{"rows"}));
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
    fake.calls = 0;
    fake.ready = true;
    try ensureUniqueCoverage(alloc, source, &tables, &ranges, &.{ "rows", "rows" });
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
    {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const owners = try resolveConflictOwners(arena.allocator(), source, &tables, &ranges, "rows", 1, &.{"id"}, &.{}, &.{}, &.{.{ .key = "new", .value = "{\"id\":9007199254740993}" }}, &.{}, .{});
        try std.testing.expectEqual(@as(usize, 1), owners.len);
        try std.testing.expect(owners[0].key == null);
        try std.testing.expect(owners[0].identity != null);
        try std.testing.expectEqual(@as(usize, 1), owners[0].guards.len);
        try std.testing.expect(owners[0].guards[0].operation.compare_claim == null);
        try std.testing.expectEqualSlices(u8, &fake.generation_set, &owners[0].generation_set);
        var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = &tables, .control = try boundedControl(.{}) };
        defer builder.deinit();
        const loaded = try builder.load("rows");
        var plan = try builder.bindingPlanSelected(loaded, true, false);
        defer plan.deinit();
        var row = try mapper.PreparedRelationalWrite.initTyped(arena.allocator(), arena.allocator(), arena.allocator(), false, "new", "{\"id\":9007199254740993}", null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), &.{}, false);
        defer row.deinit(arena.allocator());
        const addresses = try plan.conflictAddresses(arena.allocator(), &.{0}, try row.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()));
        fake.conflict_claim = .{ .tuple = addresses[0].tuple, .parent_table = "rows", .parent_key = "old", .schema_version = 1 };
        defer fake.conflict_claim = null;
        const occupied = try resolveConflictOwners(arena.allocator(), source, &tables, &ranges, "rows", 1, &.{"id"}, &.{}, &.{}, &.{.{ .key = "new", .value = "{\"id\":9007199254740993}" }}, &.{}, .{});
        try std.testing.expectEqualStrings("old", occupied[0].key.?);
        try std.testing.expectEqualDeep(addresses[0].address, occupied[0].guards[0].address);
        try std.testing.expectEqualStrings("old", occupied[0].guards[0].operation.compare_claim.?.parent_key);
        const targetless = try resolveConflictOwners(arena.allocator(), source, &tables, &ranges, "rows", 1, &.{}, &.{}, &.{}, &.{.{ .key = "new", .value = "{\"id\":9007199254740993}" }}, &.{}, .{});
        try std.testing.expectEqualStrings("old", targetless[0].key.?);
        try std.testing.expectEqual(@as(usize, 1), targetless[0].identities.len);
        try std.testing.expectEqualStrings(occupied[0].identity.?, targetless[0].identities[0]);
    }
    fake.stale = true;
    try std.testing.expectError(error.PreparedGenerationChanged, ensureUniqueCoverage(alloc, source, &tables, &ranges, &.{"rows"}));
    var gap = ranges;
    gap[0].start_key = "n";
    fake.stale = false;
    try std.testing.expectError(error.TopologyChanged, ensureUniqueCoverage(alloc, source, &tables, &gap, &.{"rows"}));
}

test "distributed txn typed mutation cannot bypass coordination through stale or absent metadata" {
    const request = [_]contract.TableCommitRequest{.{ .table_name = "rows", .relational_schema_version = 2, .writes = &.{.{ .key = "k", .value = "{\"id\":1}" }} }};
    try std.testing.expectError(error.IntegrityCatalogUnavailable, metadataRequiresCoordination(std.testing.allocator, null, &request));
    const tables = [_]TableRecord{.{ .table_id = 1, .name = "rows", .placement_role = "data", .schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    }};
    try std.testing.expectError(error.PreparedGenerationChanged, metadataRequiresCoordination(std.testing.allocator, &tables, &request));
}

test "distributed txn cascade authorization covers generated primary writes without requiring claim-owner write permission" {
    const Policy = struct {
        fn allows(_: *const anyopaque, table: []const u8) bool {
            return std.mem.eql(u8, table, "parents");
        }
    };
    const context: RequestContext = .{ .principal = .{ .kind = .user, .subject = "parent-writer" }, .table_write_authorization = .{ .ptr = "scope", .allows = Policy.allows } };
    const original = contract.TableCommitRequest{ .table_name = "parents", .deletes = &.{"p"} };
    const generated = contract.TableCommitRequest{ .table_name = "children", .deletes = &.{"c"} };
    try std.testing.expectError(error.Forbidden, authorizePrimaryMutations(context, true, &.{ original, generated }));
    try authorizePrimaryMutations(context, true, &.{ original, .{ .table_name = "claim-owner", .predicates = &.{.{ .key = "proof", .expected_version = 1 }} } });
    try std.testing.expectError(error.Forbidden, authorizePrimaryMutations(.{ .principal = .{ .kind = .user, .subject = "missing-scopes" } }, true, &.{original}));
    try authorizePrimaryMutations(.{}, false, &.{ original, generated });
}

test "distributed txn session statement checks immediate references and overlays prior cascades" {
    const alloc = std.testing.allocator;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    inline for (.{ false, true }) |deferred| inline for (.{ "cascade", "restrict", "no_action" }) |action| {
        const producer: @FieldType(contract.TableCommitRequest, "source_producer") = if (deferred) .legacy_cdc else .ordinary;
        const child_schema = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"foreign_keys\":[{\"name\":\"fk\",\"child_columns\":[\"id\"],\"parent_table\":\"p\",\"parent_columns\":[\"id\"],\"on_update\":\"" ++ action ++ "\",\"on_delete\":\"" ++ action ++ "\",\"deferrable\":true,\"timing\":\"" ++ (if (deferred) "deferred" else "immediate") ++ "\"}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
        const p = try testCatalogEnvelope(alloc, 1, parent_schema);
        defer alloc.free(p);
        const c = try testCatalogEnvelope(alloc, 2, child_schema);
        defer alloc.free(c);
        const Fake = struct {
            p: []const u8,
            c: []const u8,
            fn lookup(ptr: *anyopaque, allocator: Allocator, table: []const u8, _: []const u8, options: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (options.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, if (std.mem.eql(u8, table, "p")) self.p else self.c), .version = 0 };
                return null;
            }
            fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
                return error.UnexpectedCall;
            }
            fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
                return error.UnexpectedCall;
            }
        };
        var fake: Fake = .{ .p = p, .c = c };
        const reader: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
        const metadata = [_]TableRecord{ .{ .table_id = 1, .name = "p", .schema_json = parent_schema }, .{ .table_id = 2, .name = "c", .schema_json = child_schema } };
        const child = [_]contract.TableCommitRequest{.{ .source_producer = producer, .table_name = "c", .writes = &.{.{ .key = "child", .value = "{\"id\":1}" }} }};
        if (deferred) {
            var accepted = try prepareModeInternal(alloc, reader, &metadata, &child, .{}, &.{}, true, &.{}, true);
            for (accepted.tables) |table| try std.testing.expectEqual(producer, table.source_producer);
            accepted.deinit();
        } else try std.testing.expectError(error.ForeignKeyParentMissing, prepareModeInternal(alloc, reader, &metadata, &child, .{}, &.{}, true, &.{}, true));
        const initial = [_]contract.TableCommitRequest{ .{ .source_producer = producer, .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":1}" }} }, child[0] };
        var previous = try prepareModeInternal(alloc, reader, &metadata, &initial, .{}, &.{}, true, &.{}, true);
        defer previous.deinit();
        for (previous.tables) |table| try std.testing.expectEqual(producer, table.source_producer);
        const change = [_]contract.TableCommitRequest{.{ .source_producer = producer, .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":2}" }} }};
        if (comptime std.mem.eql(u8, action, "restrict")) {
            try std.testing.expectError(error.ForeignKeyReferenced, prepareModeInternal(alloc, reader, &metadata, &change, .{}, &.{}, true, previous.tables, true));
        } else if (comptime std.mem.eql(u8, action, "no_action") and !deferred) {
            try std.testing.expectError(error.ForeignKeyParentMissing, prepareModeInternal(alloc, reader, &metadata, &change, .{}, &.{}, true, previous.tables, true));
        } else {
            var next = try prepareModeInternal(alloc, reader, &metadata, &change, .{}, &.{}, true, previous.tables, true);
            defer next.deinit();
            for (next.tables) |table| try std.testing.expectEqual(producer, table.source_producer);
            if (comptime std.mem.eql(u8, action, "cascade")) {
                const generated = for (next.tables) |table| {
                    if (std.mem.eql(u8, table.table_name, "c")) break table;
                } else return error.TestExpectedEqual;
                try std.testing.expectEqualStrings("{\"id\":2}", generated.writes[0].value);
                const normalized = [_]contract.TableCommitRequest{ .{ .source_producer = producer, .table_name = "p", .writes = change[0].writes }, .{ .source_producer = producer, .table_name = "c", .writes = generated.writes } };
                var staged_again = try prepareModeInternal(alloc, reader, &metadata, &normalized, .{}, &.{}, true, &.{}, false);
                defer staged_again.deinit();
                var third = try prepareModeInternal(alloc, reader, &metadata, &.{.{ .source_producer = producer, .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":3}" }} }}, .{}, &.{}, true, staged_again.tables, true);
                defer third.deinit();
                for (third.tables) |table| if (std.mem.eql(u8, table.table_name, "c")) try std.testing.expectEqualStrings("{\"id\":3}", table.writes[0].value);
            }
        }
    };
}

test "distributed txn deferred unique overlay permits repair and validates immediate timing" {
    const alloc = std.testing.allocator;
    const unique_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"u","columns":["id"],"deferrable":true,"timing":"deferred"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const envelope = try testCatalogEnvelope(alloc, 1, unique_schema);
    defer alloc.free(envelope);
    const Fake = struct {
        envelope: []const u8,
        initial: bool = false,
        claims: []const planner.storage.Command = &.{},
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, self.envelope), .version = 0 };
            if (opts.relational_integrity_jobs_json.len != 0) {
                var parsed = try std.json.parseFromSlice(struct { address: planner.storage.Address }, allocator, opts.relational_integrity_jobs_json, .{ .ignore_unknown_fields = true });
                defer parsed.deinit();
                for (self.claims) |command| if (std.meta.eql(command.address, parsed.value.address)) return .{ .json = try std.json.Stringify.valueAlloc(allocator, .{ .address = command.address, .claim = command.operation.establish, .references = @as([]const planner.storage.Reference, &.{}) }, .{}), .version = 1 };
                return null;
            }
            if (self.initial and (std.mem.eql(u8, key, "a") or std.mem.eql(u8, key, "b"))) return .{ .json = try allocator.dupe(u8, if (std.mem.eql(u8, key, "a")) "{\"id\":1}" else "{\"id\":2}"), .version = 1, .expected_content_digest = @splat(1) };
            return null;
        }
    };
    var fake: Fake = .{ .envelope = envelope };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined } };
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = unique_schema }};
    {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = &metadata, .control = try boundedControl(.{}) };
        defer builder.deinit();
        var plan = try builder.bindingPlanSelected(try builder.load("rows"), true, false);
        defer plan.deinit();
        try std.testing.expectError(error.DeferrableConflictArbiter, plan.bindConflictExpressions(alloc, &.{"id"}, &.{}, &.{}));
        try std.testing.expectError(error.DeferrableConflictArbiter, plan.bindConflictExpressions(alloc, &.{}, &.{}, &.{}));
        try std.testing.expectError(error.DeferrableConflictArbiter, plan.bindNamedConflict(alloc, "u"));
    }
    const duplicate = [_]contract.TableCommitRequest{.{ .table_name = "rows", .writes = &.{ .{ .key = "a", .value = "{\"id\":1}" }, .{ .key = "b", .value = "{\"id\":1}" } } }};
    var staged = try prepareModeInternal(alloc, source, &metadata, &duplicate, .{}, &.{}, true, &.{}, true);
    defer staged.deinit();
    const immediate = [_]native.ConstraintTiming{.{ .deferred = false }};
    try std.testing.expectError(error.UniqueConstraintViolation, validateConstraintTiming(alloc, source, &metadata, &duplicate, .{}, &immediate));
    const repaired = [_]contract.TableCommitRequest{.{ .table_name = "rows", .writes = &.{ .{ .key = "a", .value = "{\"id\":2}" }, .{ .key = "b", .value = "{\"id\":1}" } } }};
    var valid = try validateConstraintTiming(alloc, source, &metadata, &repaired, .{}, &immediate);
    defer valid.deinit();
    const named = try resolveConstraintTiming(alloc, source, &metadata, &.{"u"}, false, .{});
    defer alloc.free(named);
    try std.testing.expectEqual(@as(usize, 1), named.len);
    try std.testing.expect(named[0].generation != null);
    try std.testing.expectError(error.UniqueConstraintViolation, validateConstraintTiming(alloc, source, &metadata, &duplicate, .{}, named));
    try std.testing.expectError(error.SqlConstraintNotFound, resolveConstraintTiming(alloc, source, &metadata, &.{"missing"}, false, .{}));
    // Deferral changes statement timing only. Final preparation emits every
    // native establishment, leaving duplicate rejection to storage authority.
    var final = try prepare(alloc, source, &metadata, &duplicate);
    defer final.deinit();
    try std.testing.expectEqual(@as(usize, 2), final.tables[0].integrity_commands.len);
    const Empty = struct {
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        const Cursor = struct {
            const Entry = struct { key: []const u8, value: []const u8 };
            pub fn close(_: *@This()) void {}
            pub fn setUpperBound(_: *@This(), _: ?[]const u8) void {}
            pub fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
                return null;
            }
            pub fn seekAtOrBefore(_: *@This(), _: []const u8) !?Entry {
                return null;
            }
            pub fn prev(_: *@This()) !?Entry {
                return null;
            }
            pub fn next(_: *@This()) !?Entry {
                return null;
            }
        };
        pub fn openCursor(_: *@This()) !Cursor {
            return .{};
        }
    };
    var empty: Empty = .{};
    try std.testing.expectError(error.UniqueConstraintViolation, @import("../storage/db/relational/integrity/integrity.zig").prepare(alloc, &empty, final.tables[0].integrity_commands));
    // The first half of a two-statement swap collides with a live row. The
    // second statement repairs the complete overlay; no transient claim is
    // published, and COMMIT recomputes both releases from original rows.
    var original = try prepareBackfill(alloc, source, &metadata, "rows", &.{ .{ .key = "a", .json = "{\"id\":1}", .version = 1, .expected_content_digest = @splat(1) }, .{ .key = "b", .json = "{\"id\":2}", .version = 1, .expected_content_digest = @splat(1) } }, .unique);
    defer original.deinit();
    fake.claims = original.tables[0].integrity_commands;
    fake.initial = true;
    var half = try prepareModeInternal(alloc, source, &metadata, &.{.{ .table_name = "rows", .writes = &.{repaired[0].writes[0]} }}, .{}, &.{}, true, &.{}, true);
    defer half.deinit();
    var completed = try prepareModeInternal(alloc, source, &metadata, &.{.{ .table_name = "rows", .writes = &.{repaired[0].writes[1]} }}, .{}, &.{}, true, half.tables, true);
    defer completed.deinit();
    var swapped = try validateConstraintTiming(alloc, source, &metadata, &repaired, .{}, &immediate);
    defer swapped.deinit();
    var commit = try prepare(alloc, source, &metadata, &repaired);
    defer commit.deinit();
    try std.testing.expectEqual(@as(usize, 4), commit.tables[0].integrity_commands.len);
}

test "distributed txn expression partial unique declarations bind activation retirement and conflict claims" {
    const alloc = std.testing.allocator;
    const public_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"email_key","keys":[{"expression":{"op":"lower_ascii","args":[{"op":"column","column":"email"}]},"result_type":"string"}],"where":[{"column":"active","op":"eq","value":true}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"email":{"type":"keyword"},"active":{"type":"boolean"},"unrelated":{"type":"integer"}},"required":["email","active","unrelated"],"additionalProperties":false}}}}
    ;
    const envelope = try testCatalogEnvelope(alloc, 1, public_schema);
    defer alloc.free(envelope);
    const Fake = struct {
        envelope: []const u8,
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, self.envelope), .version = 0 };
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .envelope = envelope };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined } };
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "users", .placement_role = "data", .schema_json = public_schema }};
    const row: BackfillRow = .{ .key = "row", .json = "{\"email\":\"Alice\",\"active\":true}", .version = 7, .expected_content_digest = @splat(7) };
    var backfill = try prepareBackfill(alloc, source, &metadata, "users", &.{row}, .unique);
    defer backfill.deinit();
    try std.testing.expectEqual(@as(usize, 1), backfill.tables[0].integrity_commands.len);
    const established = backfill.tables[0].integrity_commands[0];
    try std.testing.expect(established.operation == .establish);
    var inactive = row;
    inactive.json = "{\"email\":\"Alice\",\"active\":false}";
    var skipped = try prepareBackfill(alloc, source, &metadata, "users", &.{inactive}, .unique);
    defer skipped.deinit();
    try std.testing.expectEqual(@as(usize, 0), skipped.tables[0].integrity_commands.len);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = &metadata };
    defer builder.deinit();
    const loaded = try builder.load("users");
    const plan = try builder.bindingPlan(loaded);
    const selected = try plan.bindConflictTarget(arena.allocator(), &.{}, &.{});
    try std.testing.expectEqual(@as(usize, 1), selected.len);
    var candidate = try mapper.PreparedRelationalWrite.initTyped(alloc, alloc, alloc, false, "new", "{\"email\":\"ALICE\",\"active\":true,\"unrelated\":42}", null, loaded.view.tableSchema().*, loaded.view.physicalLayout(), &.{}, false);
    defer candidate.deinit(alloc);
    const claims = try plan.conflictAddresses(arena.allocator(), selected, try candidate.typedView(loaded.view.tableSchema().*, loaded.view.physicalLayout()));
    try std.testing.expectEqual(@as(usize, 1), claims.len);
    try std.testing.expectEqualDeep(established.address, claims[0].address);
    const generation = loaded.catalog.find(.unique, "email_key").?.generation;
    const progress: @import("../storage/db/relational/integrity/retirement_contract.zig").Progress = .{
        .job_id = @splat(1),
        .owner = @splat(2),
        .target_schema_digest = @splat(3),
        .generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(loaded.catalog),
        .schema_version = 1,
        .phase = .unique,
        .generations = &.{generation},
    };
    var retired = try prepareRetirementPage(alloc, source, &metadata, "users", &.{row}, progress, .{});
    defer retired.deinit();
    try std.testing.expectEqual(@as(usize, 1), retired.tables[0].integrity_commands.len);
    try std.testing.expect(retired.tables[0].integrity_commands[0].operation == .repair_release);
    try std.testing.expectEqualDeep(established.address, retired.tables[0].integrity_commands[0].address);
    const fields = try declarations.uniqueFields(arena.allocator(), loaded.view.tableSchema().*, loaded.view.physicalLayout(), loaded.uniques[0]);
    try std.testing.expectEqual(@as(usize, 2), fields.len);
    for ([_][]const u8{ "\"value\":false", "\"value\":true" }, 0..) |replacement, i| {
        const changed_json = if (i == 0) try std.mem.replaceOwned(u8, alloc, public_schema, "\"value\":true", replacement) else try std.mem.replaceOwned(u8, alloc, public_schema, "lower_ascii", "upper_ascii");
        defer alloc.free(changed_json);
        var changed = try @import("../schema/table_schema_impl.zig").parseSchema(alloc, changed_json);
        defer changed.deinit(alloc);
        const changed_definitions = try declarations.definitionFingerprints(alloc, changed, loaded.view.tableSchema().*);
        defer declarations.freeDefinitions(alloc, changed_definitions);
        try std.testing.expect(!std.mem.eql(u8, &changed_definitions[0].fingerprint, &loaded.catalog.find(.unique, "email_key").?.definition.fingerprint));
    }
}

test "distributed txn CHECK activation authenticates projected JSON nulls and shares page admission" {
    const a = std.testing.allocator;
    const declaration =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"n","op":"gt","value":0}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"j":{"type":"json"},"unrelated":{"type":"integer"}},"required":["n","unrelated"],"additionalProperties":false}}}}
    ;
    const envelope = try testCatalogEnvelope(a, 1, declaration);
    defer a.free(envelope);
    const Fixture = struct {
        envelope: []const u8,
        fn lookup(ptr: *anyopaque, alloc: Allocator, _: []const u8, _: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!opts.relational_integrity_catalog) return error.UnexpectedNativeRead;
            return .{ .json = try alloc.dupe(u8, self.envelope), .version = 0 };
        }
    };
    var fixture: Fixture = .{ .envelope = envelope };
    const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } };
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = declaration }};
    const good: BackfillRow = .{ .key = "r", .json = "{\"n\":1,\"j\":null}", .version = 7, .expected_content_digest = @splat(9), .json_null_fields = &.{"j"} };
    const Run = struct {
        fn run(alloc: Allocator, reader: reads.TableReadSource, tables: []const TableRecord, row: BackfillRow) !void {
            var prepared = try prepareBackfill(alloc, reader, tables, "rows", &.{row}, .check);
            defer prepared.deinit();
            try std.testing.expectEqual(@as(?[]const u8, null), prepared.validation_failure);
            try std.testing.expectEqual(@as(usize, 1), prepared.tables[0].predicates.len);
            try std.testing.expectEqual(@as(u64, 7), prepared.tables[0].predicates[0].expected_version);
            try std.testing.expectEqualSlices(u8, &@as([32]u8, @splat(9)), &prepared.tables[0].predicates[0].expected_content_digest.?);
            try std.testing.expectEqual(@as(usize, 0), prepared.tables[0].writes.len);
        }
    };
    try Run.run(a, source, &metadata, good);
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{ source, &metadata, good });
    for ([_][]const []const u8{ &.{"missing"}, &.{"n"}, &.{ "j", "j" } }) |markers| {
        var bad = good;
        bad.json_null_fields = markers;
        try std.testing.expectError(error.InvalidBatchRequest, prepareBackfill(a, source, &metadata, "rows", &.{bad}, .check));
    }
    var nonnull = good;
    nonnull.json = "{\"n\":1,\"j\":{}}";
    try std.testing.expectError(error.InvalidBatchRequest, prepareBackfill(a, source, &metadata, "rows", &.{nonnull}, .check));
    var violated = good;
    violated.json = "{\"n\":-1,\"j\":null}";
    var invalid = try prepareBackfill(a, source, &metadata, "rows", &.{violated}, .check);
    defer invalid.deinit();
    try std.testing.expectEqualStrings("CHECK positive: RelationalCheckViolation", invalid.validation_failure.?);
    try std.testing.expectEqual(@as(usize, 1), invalid.tables[0].predicates.len);
    // Each row fits independently, but accumulated retained parse/cache
    // capacity cannot repeatedly spend a fresh 4 MiB allowance on one page.
    const text = try a.alloc(u8, 128 * 1024);
    defer a.free(text);
    @memset(text, 'x');
    const large_json = try std.fmt.allocPrint(a, "{{\"n\":1,\"j\":\"{s}\"}}", .{text});
    defer a.free(large_json);
    var large = good;
    large.json = large_json;
    large.json_null_fields = &.{};
    try Run.run(a, source, &metadata, large);
    var page: [48]BackfillRow = undefined;
    @memset(&page, large);
    try std.testing.expectError(error.RelationalExpressionBudgetExceeded, prepareBackfill(a, source, &metadata, "rows", &page, .check));
}

test "distributed txn activation projection validates selected fields without full row required fields" {
    const alloc = std.testing.allocator;
    const public_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"relational_indexes":[{"name":"by_id","keys":[{"column":"id"}]}],"foreign_keys":[{"name":"parent","child_columns":["parent_id"],"parent_table":"parents","parent_columns":["id"],"match":"partial"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer"},"x":{"type":"integer"},"g":{"type":"integer"}},"required":["id","parent_id","x","g"],"additionalProperties":false}}}}
    ;
    const catalog_payload = try testCatalogEnvelope(alloc, 1, public_schema);
    defer alloc.free(catalog_payload);
    const Fake = struct {
        catalog: []const u8,
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (opts.relational_integrity_catalog) {
                try std.testing.expectEqualStrings("", key);
                return .{ .json = try allocator.dupe(u8, self.catalog), .version = 0 };
            }
            return error.UnexpectedCall;
        }
        fn scan(_: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, _: []const u8, opts: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
            var query_input = try std.json.parseFromSlice(struct { index: []const u8, fields: []const []const u8 }, allocator, opts.relational_query_json, .{ .ignore_unknown_fields = true });
            defer query_input.deinit();
            try std.testing.expectEqualStrings("by_id", query_input.value.index);
            try std.testing.expectEqual(@as(usize, 4), query_input.value.fields.len);
            return .{ .ndjson = try allocator.dupe(u8, "{\"_id\":\"parent-row\",\"row\":{\"id\":9007199254740993,\"parent_id\":9007199254740993,\"x\":1,\"g\":1}}\n") };
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .catalog = catalog_payload };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "parents", .placement_role = "data", .schema_json = public_schema }};
    var result = try prepareBackfill(alloc, source, &metadata, "parents", &.{.{ .key = "row", .json = "{\"id\":9007199254740993}", .version = 7, .expected_content_digest = @splat(7) }}, .unique);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.tables[0].integrity_commands.len);
    try std.testing.expect(result.tables[0].integrity_commands[0].operation == .establish);
    try std.testing.expectEqual(@as(usize, 0), result.tables[0].writes.len);
    try std.testing.expectEqual(@as(u64, 7), result.tables[0].predicates[0].expected_version);
    try std.testing.expectEqualSlices(u8, &@as([32]u8, @splat(7)), &result.tables[0].predicates[0].expected_content_digest.?);
    var partial_activation = try prepareBackfill(alloc, source, &metadata, "parents", &.{.{ .key = "child-row", .json = "{\"parent_id\":9007199254740993}", .version = 7, .expected_content_digest = @splat(7) }}, .foreign_key);
    defer partial_activation.deinit();
    try std.testing.expectEqual(@as(usize, 1), partial_activation.tables[0].integrity_commands.len);
    try std.testing.expect(partial_activation.tables[0].integrity_commands[0].operation == .attach);
    try std.testing.expectEqual(@as(usize, 0), partial_activation.tables[0].writes.len);
    try std.testing.expectEqualSlices(u8, &@as([32]u8, @splat(7)), &partial_activation.tables[0].predicates[0].expected_content_digest.?);
    // Retirement scans are projections too. Removing a UNIQUE claim or FK
    // reference must not revalidate unrelated required primary columns, and
    // must keep the observed full-primary proof rather than hashing this JSON.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = &metadata };
    defer builder.deinit();
    const loaded = try builder.load("parents");
    inline for (.{ .{ .unique, "pk", "id" }, .{ .foreign_key, "parent", "parent_id" } }) |selection| {
        const generation = loaded.catalog.find(selection[0], selection[1]).?.generation;
        const progress: @import("../storage/db/relational/integrity/retirement_contract.zig").Progress = .{
            .job_id = @splat(1),
            .owner = @splat(2),
            .target_schema_digest = @splat(3),
            .generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(loaded.catalog),
            .schema_version = 1,
            .phase = if (selection[0] == .unique) .unique else .foreign_keys,
            .generations = &.{generation},
        };
        const projected = "{\"" ++ selection[2] ++ "\":9007199254740993}";
        var retired = try prepareRetirementPage(alloc, source, &metadata, "parents", &.{.{ .key = "row", .json = projected, .version = 7, .expected_content_digest = @splat(7) }}, progress, .{});
        defer retired.deinit();
        try std.testing.expectEqual(@as(usize, 1), retired.tables[0].integrity_commands.len);
        if (selection[0] == .unique)
            try std.testing.expect(retired.tables[0].integrity_commands[0].operation == .repair_release)
        else
            try std.testing.expect(retired.tables[0].integrity_commands[0].operation == .repair_detach);
        try std.testing.expectEqual(@as(usize, 0), retired.tables[0].writes.len);
        try std.testing.expectEqual(@as(u64, 7), retired.tables[0].predicates[0].expected_version);
        try std.testing.expectEqualSlices(u8, &@as([32]u8, @splat(7)), &retired.tables[0].predicates[0].expected_content_digest.?);
        try std.testing.expectError(error.MissingPrimaryObservation, prepareRetirementPage(alloc, source, &metadata, "parents", &.{.{ .key = "row", .json = projected, .version = 7 }}, progress, .{}));
        for ([_][]const u8{ "{}", "{\"" ++ selection[2] ++ "\":null}", "{\"" ++ selection[2] ++ "\":\"invalid\"}" }) |invalid|
            try std.testing.expectError(error.InvalidBatchRequest, prepareRetirementPage(alloc, source, &metadata, "parents", &.{.{ .key = "row", .json = invalid, .version = 7, .expected_content_digest = @splat(7) }}, progress, .{}));
    }
    for ([_][]const u8{ "{}", "{\"id\":null}", "{\"id\":\"invalid\"}", "{\"id\":1,\"unknown\":2}" }) |invalid| {
        try std.testing.expectError(error.InvalidBatchRequest, prepareBackfill(alloc, source, &metadata, "parents", &.{.{ .key = "row", .json = invalid, .version = 7, .expected_content_digest = @splat(7) }}, .unique));
    }
    var validator = try schema_api.CompiledTableValidator.init(alloc, public_schema);
    defer validator.deinit(alloc);
    const runtime = try schema_api.deriveRuntimeTableSchema(alloc, validator.schema);
    defer @import("../storage/schema.zig").freeSchema(alloc, runtime);
    var layout = try @import("../storage/db/algebraic/relational_row_codec.zig").PhysicalLayout.init(alloc, runtime);
    defer layout.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, mapper.PreparedRelationalWrite.init(alloc, "row", "{\"id\":1}", null, runtime, &layout));
}

test "distributed txn UUID defaults materialize once before integrity traversal" {
    const alloc = std.testing.allocator;
    var compiled = try @import("../sql/compiler.zig").compile(alloc, "CREATE TABLE events (id UUID PRIMARY KEY DEFAULT uuidv7(), amount INTEGER)", .{});
    defer compiled.deinit();
    const schema_json = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(alloc, compiled.statement.create_table);
    defer alloc.free(schema_json);
    const envelope = try testCatalogEnvelope(alloc, 1, schema_json);
    defer alloc.free(envelope);
    const Fixture = struct {
        envelope: []const u8,
        var random_calls: usize = 0;
        fn lookup(ptr: *anyopaque, a: Allocator, _: []const u8, _: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return if (opts.relational_integrity_catalog) .{ .json = try a.dupe(u8, self.envelope), .version = 0 } else null;
        }
        fn random(_: ?*anyopaque, output: []u8) std.Io.RandomSecureError!void {
            random_calls += 1;
            @memset(output, @intCast(random_calls));
        }
    };
    Fixture.random_calls = 0;
    defer Fixture.random_calls = 0;
    var fixture: Fixture = .{ .envelope = envelope };
    var vtable = std.testing.io.vtable.*;
    vtable.randomSecure = Fixture.random;
    const io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
    const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } };
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "events", .placement_role = "data", .schema_json = schema_json }};
    const requests = [_]contract.TableCommitRequest{.{ .table_name = "events", .writes = &.{ .{ .key = "one", .value = "{\"amount\":1}" }, .{ .key = "two", .value = "{\"amount\":2}" } } }};
    var prepared = try prepareControlled(alloc, source, &metadata, &requests, .{ .fanout_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) });
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 2), Fixture.random_calls);
    try std.testing.expectEqual(@as(usize, 2), prepared.tables[0].writes.len);
    var first_id: ?[]const u8 = null;
    for (prepared.tables[0].writes) |write| {
        const row = try std.json.parseFromSlice(std.json.Value, alloc, write.value, .{});
        defer row.deinit();
        const id = row.value.object.get("id").?.string;
        try std.testing.expectEqual(@as(?u4, 7), @import("../common/uuid.zig").version(try @import("../common/uuid.zig").parse(id)));
        if (first_id) |previous| {
            defer alloc.free(previous);
            try std.testing.expect(!std.mem.eql(u8, previous, id));
        } else first_id = try alloc.dupe(u8, id);
    }
}

test "distributed txn public integrity adapter enlists generated parent commands and guarded child writes" {
    const alloc = std.testing.allocator;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["tenant","id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant":{"type":"keyword"},"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"parent","child_columns":["tenant","id"],"parent_table":"parents","parent_columns":["tenant","id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant":{"type":"keyword"},"id":{"type":"integer"},"payload":{"type":"string"}},"required":["tenant","id","payload"],"additionalProperties":false}}}}
    ;
    const parent_catalog = try testCatalogEnvelope(alloc, 1, parent_schema);
    defer alloc.free(parent_catalog);
    const child_catalog = try testCatalogEnvelope(alloc, 2, child_schema);
    defer alloc.free(child_catalog);
    const Fake = struct {
        parent_catalog: []const u8,
        child_catalog: []const u8,
        lookups: usize = 0,
        fn lookup(ptr: *anyopaque, allocator: Allocator, table: []const u8, key: []const u8, opts: types.LookupOptions, consistency: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@import("../storage/read_consistency.zig").ReadConsistency.read_index, consistency);
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, if (std.mem.eql(u8, table, "parents")) self.parent_catalog else self.child_catalog), .version = 0 };
            self.lookups += 1;
            try std.testing.expectEqualStrings("child-1", key);
            return null;
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
            return error.UnexpectedCall;
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .parent_catalog = parent_catalog, .child_catalog = child_catalog };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
    const metadata = [_]TableRecord{ .{ .table_id = 1, .name = "parents", .placement_role = "data", .schema_json = parent_schema }, .{ .table_id = 2, .name = "children", .placement_role = "data", .schema_json = child_schema } };
    const request = [_]contract.TableCommitRequest{.{ .table_name = "children", .writes = &.{.{ .key = "child-1", .value = "{\"tenant\":\"Acme\",\"id\":9007199254740993,\"payload\":\"not projected for FK validation\"}" }} }};
    var prepared = try prepare(alloc, source, &metadata, &request);
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 2), prepared.tables.len);
    try std.testing.expectEqual(@as(usize, 1), fake.lookups);
    try std.testing.expectEqual(@as(?u32, 1), prepared.tables[0].relational_schema_version);
    try std.testing.expectEqual(@as(u64, 0), prepared.tables[0].predicates[0].expected_version);
    try std.testing.expectEqualStrings("parents", prepared.tables[1].table_name);
    try std.testing.expectEqual(@as(usize, 1), prepared.tables[1].integrity_commands.len);
    try std.testing.expect(prepared.tables[1].integrity_commands[0].operation == .attach);
    try std.testing.expectEqualStrings("child-1", prepared.tables[1].integrity_commands[0].operation.attach.child_key);
    // Unique coverage is independent of target FK availability. This is also
    // required for cyclic table activation to make progress phase by phase.
    var unique_backfill = try prepareBackfill(alloc, source, metadata[1..], "children", &.{.{ .key = "child-1", .json = request[0].writes[0].value, .version = 7, .expected_content_digest = @splat(7) }}, .unique);
    defer unique_backfill.deinit();
    try std.testing.expectEqual(@as(usize, 1), unique_backfill.tables.len);
    try std.testing.expectEqual(@as(usize, 0), unique_backfill.tables[0].integrity_commands.len);
    try std.testing.expectEqual(@as(u64, 7), unique_backfill.tables[0].predicates[0].expected_version);
    var fk_backfill = try prepareBackfill(alloc, source, &metadata, "children", &.{.{ .key = "child-1", .json = "{\"tenant\":\"Acme\",\"id\":9007199254740993}", .version = 7, .expected_content_digest = @splat(7) }}, .foreign_key);
    defer fk_backfill.deinit();
    try std.testing.expectEqual(@as(usize, 2), fk_backfill.tables.len);
    try std.testing.expect(fk_backfill.tables[1].integrity_commands[0].operation == .attach);
    try std.testing.expectEqual(@as(usize, 0), fk_backfill.tables[0].writes.len);
    try std.testing.expectError(error.InvalidBatchRequest, prepare(alloc, source, &metadata, &.{.{ .table_name = "children", .writes = &.{.{ .key = "child-1", .value = "[]" }} }}));
    try std.testing.expectError(error.InvalidBatchRequest, prepare(alloc, source, &metadata, &.{ request[0], request[0] }));
    var stale = request[0];
    stale.relational_schema_version = 2;
    try std.testing.expectError(error.PreparedGenerationChanged, prepare(alloc, source, &metadata, &.{stale}));

    // Closure traversal and command emission share the exact expansion. A
    // changed row invalidates only that expansion, not immutable table plans.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var builder: Builder = .{ .alloc = arena.allocator(), .scratch_alloc = alloc, .source = source, .metadata = &metadata };
    defer builder.deinit();
    const loaded = try builder.load("children");
    var work: Work = .{ .table = loaded, .key = "child-1", .before = null, .after = request[0].writes[0].value };
    const first = try builder.expandWork(&work);
    const bytes = builder.prepared_bytes;
    for (0..1000) |_| {
        const cached = try builder.expandWork(&work);
        try std.testing.expectEqual(first.commands.ptr, cached.commands.ptr);
    }
    try std.testing.expectEqual(bytes, builder.prepared_bytes);
    const plan = try builder.bindingPlan(loaded);
    work.after = "{\"tenant\":\"Acme\",\"id\":2,\"payload\":\"changed\"}";
    try builder.enqueue(&work);
    const changed = try builder.expandWork(&work);
    try std.testing.expect(first.commands.ptr != changed.commands.ptr);
    try std.testing.expectEqual(plan, try builder.bindingPlan(loaded));
}

test "distributed txn atomic cascade closure handles delete cycles update cycles and set null" {
    const alloc = std.testing.allocator;
    inline for (.{ "cascade", "set_null" }) |delete_action| {
        const schema_a =
            "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"id\"]}],\"foreign_keys\":[{\"name\":\"fk\",\"child_columns\":[\"id\"],\"parent_table\":\"b\",\"parent_columns\":[\"id\"],\"on_delete\":\"cascade\",\"on_update\":\"cascade\"}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"nullable\":true}},\"additionalProperties\":false}}}}";
        const schema_b =
            "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"id\"]}],\"foreign_keys\":[{\"name\":\"fk\",\"child_columns\":[\"id\"],\"parent_table\":\"a\",\"parent_columns\":[\"id\"],\"on_delete\":\"" ++ delete_action ++ "\",\"on_update\":\"cascade\"}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"nullable\":true}},\"additionalProperties\":false}}}}";
        const envelope_a = try testCatalogEnvelope(alloc, 10, schema_a);
        defer alloc.free(envelope_a);
        const envelope_b = try testCatalogEnvelope(alloc, 20, schema_b);
        defer alloc.free(envelope_b);
        const Fake = struct {
            a: []const u8,
            b: []const u8,
            claims: [2]planner.storage.Claim = undefined,
            references: [2]planner.storage.Reference = undefined,
            addresses: [2]planner.storage.Address = undefined,
            reference_reads: usize = 0,
            omit_primary_proof: bool = false,
            fn lookup(ptr: *anyopaque, allocator: Allocator, table: []const u8, _: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const i: usize = if (std.mem.eql(u8, table, "a")) 0 else 1;
                if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, if (i == 0) self.a else self.b), .version = 0 };
                if (opts.relational_integrity_jobs_json.len != 0) {
                    self.reference_reads += 1;
                    const Response = struct {
                        address: planner.storage.Address,
                        claim: planner.storage.Claim,
                        references: []const planner.storage.Reference,
                        next: ?[]const u8 = null,
                        pub fn jsonStringify(self_response: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
                            return @import("../storage/db/relational/integrity/json.zig").write(self_response, stream);
                        }
                    };
                    return .{ .json = try std.json.Stringify.valueAlloc(allocator, Response{ .address = self.addresses[i], .claim = self.claims[i], .references = self.references[i..][0..1] }, .{}), .version = 0 };
                }
                return .{ .json = try allocator.dupe(u8, "{\"id\":1}"), .version = 7, .expected_content_digest = if (self.omit_primary_proof) null else @as([32]u8, @splat(7)) };
            }
            fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
                return error.UnexpectedCall;
            }
            fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
                return error.UnexpectedCall;
            }
        };
        var fake: Fake = .{ .a = envelope_a, .b = envelope_b };
        const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
        const metadata = [_]TableRecord{ .{ .table_id = 10, .name = "a", .placement_role = "data", .schema_json = schema_a }, .{ .table_id = 20, .name = "b", .placement_role = "data", .schema_json = schema_b } };
        // No pre-release peer compatibility fallback: even non-TTL rows must
        // supply an exact physical observation, not merely a timestamp.
        fake.omit_primary_proof = true;
        try std.testing.expectError(error.MissingPrimaryObservation, prepare(alloc, source, &metadata, &.{.{ .table_name = "a", .deletes = &.{"a"} }}));
        fake.omit_primary_proof = false;
        try std.testing.expectError(error.MissingPrimaryObservation, prepareBackfill(alloc, source, &metadata, "a", &.{.{ .key = "a", .json = "{\"id\":1}", .version = 7 }}, .unique));
        var a_unique = try prepareBackfill(alloc, source, &metadata, "a", &.{.{ .key = "a", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .unique);
        defer a_unique.deinit();
        var b_unique = try prepareBackfill(alloc, source, &metadata, "b", &.{.{ .key = "b", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .unique);
        defer b_unique.deinit();
        var a_foreign = try prepareBackfill(alloc, source, &metadata, "a", &.{.{ .key = "a", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .foreign_key);
        defer a_foreign.deinit();
        var b_foreign = try prepareBackfill(alloc, source, &metadata, "b", &.{.{ .key = "b", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .foreign_key);
        defer b_foreign.deinit();
        fake.claims = .{ a_unique.tables[0].integrity_commands[0].operation.establish, b_unique.tables[0].integrity_commands[0].operation.establish };
        fake.addresses = .{ a_unique.tables[0].integrity_commands[0].address, b_unique.tables[0].integrity_commands[0].address };
        fake.references = .{ b_foreign.tables[1].integrity_commands[0].operation.attach, a_foreign.tables[1].integrity_commands[0].operation.attach };
        var deletion = try prepare(alloc, source, &metadata, &.{.{ .table_name = "a", .deletes = &.{"a"} }});
        defer deletion.deinit();
        try std.testing.expectEqual(@as(usize, 2), deletion.tables.len);
        try std.testing.expectEqualStrings("a", deletion.tables[0].deletes[0]);
        if (comptime std.mem.eql(u8, delete_action, "cascade")) {
            try std.testing.expectEqualStrings("b", deletion.tables[1].deletes[0]);
        } else {
            try std.testing.expectEqualStrings("{\"id\":null}", deletion.tables[1].writes[0].value);
        }
        try std.testing.expectEqual(@as(usize, 2), fake.reference_reads);
        var updated = try prepare(alloc, source, &metadata, &.{.{ .table_name = "a", .writes = &.{.{ .key = "a", .value = "{\"id\":2}" }} }});
        defer updated.deinit();
        try std.testing.expectEqual(@as(usize, 2), updated.tables.len);
        try std.testing.expectEqualStrings("{\"id\":2}", updated.tables[0].writes[0].value);
        try std.testing.expectEqualStrings("{\"id\":2}", updated.tables[1].writes[0].value);
        // The request default also covers tables discovered by cascade closure.
        for ([_]types.CommitRequires{ .none, .direct_enrichments }) |requirement| {
            var gated = try prepare(alloc, source, &metadata, &.{.{ .table_name = "a", .commit_requires = requirement, .default_commit_requires = requirement, .writes = &.{.{ .key = "a", .value = "{\"id\":2}" }} }});
            defer gated.deinit();
            try std.testing.expectEqual(@as(usize, 2), gated.tables.len);
            for (gated.tables) |table| try std.testing.expectEqual(requirement, table.commit_requires.?);
        }
        var overridden = try prepare(alloc, source, &metadata, &.{
            .{ .table_name = "a", .commit_requires = .direct_enrichments, .default_commit_requires = .direct_enrichments, .writes = &.{.{ .key = "a", .value = "{\"id\":2}" }} },
            .{ .table_name = "b", .commit_requires = .none, .default_commit_requires = .direct_enrichments },
        });
        defer overridden.deinit();
        try std.testing.expectEqual(types.CommitRequires.none, overridden.tables[1].commit_requires.?);
    }
}

test "distributed txn deferred NO ACTION retains unchanged child proof through final parent replacement" {
    const alloc = std.testing.allocator;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"p","parent_columns":["id"],"on_delete":"no_action","on_update":"no_action","deferrable":true,"timing":"deferred"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const parent_catalog = try testCatalogEnvelope(alloc, 1, parent_schema);
    defer alloc.free(parent_catalog);
    const child_catalog = try testCatalogEnvelope(alloc, 2, child_schema);
    defer alloc.free(child_catalog);
    const Fake = struct {
        parent_catalog: []const u8,
        child_catalog: []const u8,
        claim: planner.storage.Claim = undefined,
        address: planner.storage.Address = undefined,
        reference: planner.storage.Reference = undefined,
        fn lookup(ptr: *anyopaque, allocator: Allocator, table: []const u8, key: []const u8, opts: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (opts.relational_integrity_catalog) return .{ .json = try allocator.dupe(u8, if (std.mem.eql(u8, table, "p")) self.parent_catalog else self.child_catalog), .version = 0 };
            if (opts.relational_integrity_jobs_json.len != 0) {
                var output: std.Io.Writer.Allocating = .init(allocator);
                defer output.deinit();
                var stream: std.json.Stringify = .{ .writer = &output.writer };
                try @import("../storage/db/relational/integrity/json.zig").write(.{ .address = self.address, .claim = self.claim, .references = @as([]const planner.storage.Reference, &.{self.reference}), .next = @as(?[]const u8, null) }, &stream);
                return .{ .json = try output.toOwnedSlice(), .version = 0 };
            }
            if (std.mem.eql(u8, key, "new")) return null;
            return .{ .json = try allocator.dupe(u8, "{\"id\":1}"), .version = 7, .expected_content_digest = @splat(7) };
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
            return error.UnexpectedCall;
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: @import("../storage/read_consistency.zig").ReadConsistency) !?@import("query_response.zig").QueryResponse {
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .parent_catalog = parent_catalog, .child_catalog = child_catalog };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = Fake.query } };
    const metadata = [_]TableRecord{ .{ .table_id = 1, .name = "p", .placement_role = "data", .schema_json = parent_schema }, .{ .table_id = 2, .name = "c", .placement_role = "data", .schema_json = child_schema } };
    var parents = try prepareBackfill(alloc, source, &metadata, "p", &.{.{ .key = "old", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .unique);
    defer parents.deinit();
    fake.address = parents.tables[0].integrity_commands[0].address;
    fake.claim = parents.tables[0].integrity_commands[0].operation.establish;
    var children = try prepareBackfill(alloc, source, &metadata, "c", &.{.{ .key = "child", .json = "{\"id\":1}", .version = 7, .expected_content_digest = @splat(7) }}, .foreign_key);
    defer children.deinit();
    fake.reference = children.tables[1].integrity_commands[0].operation.attach;
    var result = try prepare(alloc, source, &metadata, &.{.{ .table_name = "p", .deletes = &.{"old"}, .writes = &.{.{ .key = "new", .value = "{\"id\":1}" }} }});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), result.tables.len);
    const child = result.tables[1];
    try std.testing.expectEqualStrings("c", child.table_name);
    try std.testing.expectEqual(@as(usize, 0), child.writes.len);
    try std.testing.expectEqual(@as(usize, 0), child.deletes.len);
    try std.testing.expectEqualStrings("child", child.predicates[0].key);
    try std.testing.expectEqual(@as(u64, 7), child.predicates[0].expected_version);
    var detaches: usize = 0;
    var attaches: usize = 0;
    for (result.tables[0].integrity_commands) |command| switch (command.operation) {
        .detach => detaches += 1,
        .attach => attaches += 1,
        else => {},
    };
    try std.testing.expectEqual(@as(usize, 1), detaches);
    try std.testing.expectEqual(@as(usize, 1), attaches);
    // Deleting the child in the same request must not restore its old FK.
    var both = try prepare(alloc, source, &metadata, &.{ .{ .table_name = "p", .deletes = &.{"old"} }, .{ .table_name = "c", .deletes = &.{"child"} } });
    defer both.deinit();
    for (both.tables[0].integrity_commands) |command| try std.testing.expect(command.operation != .attach);
}

test "distributed txn atomic cascade adapter composes real native reference pages and commit guards" {
    try testNativeCascade(false, false);
}

test "distributed txn generated parent values drive canonical cascade assignments" {
    try testNativeCascade(true, false);
}

test "distributed txn domain cascade preserves historical typed NULL defaults provenance and cold commits" {
    try testNativeCascade(false, true);
    try testNativeCascade(true, true);
}

fn testNativeCascade(generated: bool, with_domain: bool) !void {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const gate = @import("../storage/read_consistency.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}/cascade", .{tmp.sub_path});
    var db = try db_mod.DB.open(alloc, path, .{ .start_optional_runtimes = false, .start_index_workers = false, .identity_namespace = .{ .table_id = 500, .shard_id = 501 }, .primary_backend = .{ .lsm = .{} } });
    var db_open = true;
    defer if (db_open) db.close();
    const base_declaration = if (generated)
        \\{"version":1,"storage_mode":"relational","default_type":"row","generated_columns":[{"column":"id","expression":{"op":"add","args":[{"op":"column","column":"seed"},{"op":"literal","type":"integer","value":"1"}]}}],"unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"parent_fk","child_columns":["parent"],"parent_table":"rows","parent_columns":["id"],"on_delete":"cascade","on_update":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"seed":{"type":"integer"},"id":{"type":"integer"},"parent":{"type":"integer","nullable":true},"payload":{"type":"json","x-antfly-sql-type":"jsonb","nullable":true}},"additionalProperties":false}}}}
    else
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"parent_fk","child_columns":["parent"],"parent_table":"rows","parent_columns":["id"],"on_delete":"cascade","on_update":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent":{"type":"integer","nullable":true},"payload":{"type":"json","x-antfly-sql-type":"jsonb","nullable":true}},"additionalProperties":false}}}}
    ;
    var region = std.heap.ArenaAllocator.init(alloc);
    defer region.deinit();
    const r = region.allocator();
    const declaration = if (with_domain) typed: {
        const named = @import("../system_catalog/named_types.zig");
        const record: named.Record = .{ .identity = try named.Identity.init(7, 2, 1, @splat(8)), .owner = .auth_disabled, .definition = .{ .domain = .{ .base = .{ .builtin = .text }, .not_null = true, .default_expression =
            \\{"op":"literal","type":"string","value":"queued"}
        } } };
        const wire = try @import("../common/sql_named_type_layout.zig").toWireLeaky(r, record);
        const directory = try std.json.parseFromSliceLeaky(std.json.Value, r, try std.json.Stringify.valueAlloc(r, [_]@TypeOf(wire){wire}, .{}), .{});
        var root = try std.json.parseFromSliceLeaky(std.json.Value, r, base_declaration, .{ .parse_numbers = false });
        try root.object.put(r, "named_types", directory);
        const property = try std.json.parseFromSliceLeaky(std.json.Value, r,
            \\{"type":["text","null"],"x-antfly-sql-type-id":7}
        , .{});
        try root.object.getPtr("document_schemas").?.object.getPtr("row").?.object.getPtr("schema").?.object.getPtr("properties").?.object.put(r, "status", property);
        break :typed try std.json.Stringify.valueAlloc(r, root, .{});
    } else base_declaration;
    try db.setSchemaJson(alloc, declaration);
    const Fixture = struct {
        db: *db_mod.DB,
        reference_pages: usize = 0,
        observation_batches: usize = 0,
        claim_batches: usize = 0,
        lookup_failure: ?anyerror = null,
        fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, key: []const u8, options: types.LookupOptions, consistency: gate.ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(gate.ReadConsistency.read_index, consistency);
            if (self.lookup_failure) |err| return err;
            if (options.relational_integrity_jobs_json.len != 0) {
                var kind = try record_reader.parseFromSlice(struct { kind: []const u8 }, allocator, options.relational_integrity_jobs_json, .{ .ignore_unknown_fields = true });
                defer kind.deinit();
                if (std.mem.eql(u8, kind.value.kind, "references")) self.reference_pages += 1;
                if (std.mem.eql(u8, kind.value.kind, "observations")) self.observation_batches += 1;
                if (std.mem.eql(u8, kind.value.kind, "claims")) self.claim_batches += 1;
            }
            const result = (try self.db.lookup(allocator, key, options)) orelse return null;
            const internal = options.relational_integrity_catalog or options.relational_integrity_jobs_json.len != 0 or options.relational_index_status_json.len != 0 or options.relational_activation_json.len != 0;
            return .{ .json = result.json, .version = if (internal) 0 else result.version orelse try self.db.getTimestamp(allocator, key), .expected_content_digest = result.expected_content_digest };
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: gate.ReadConsistency) !?reads.ScanResponse {
            return error.UnexpectedCall;
        }
        fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: gate.ReadConsistency) !?@import("query_response.zig").QueryResponse {
            return error.UnexpectedCall;
        }
        fn commit(database: *db_mod.DB, prepared: Prepared, id: u8) !void {
            try std.testing.expectEqual(@as(usize, 1), prepared.tables.len);
            const request = prepared.tables[0];
            const txn = try database.beginTransactionWithId(@splat(id), @as(u64, id) * 100);
            errdefer database.abortTransaction(txn, @as(u64, id) * 100 + 1) catch {};
            try database.writeTransaction(txn, .{ .relational_schema_version = request.relational_schema_version, .relational_integrity_generation_set = request.relational_integrity_generation_set, .writes = request.writes, .deletes = request.deletes, .predicates = request.predicates, .integrity_commands = request.integrity_commands });
            try database.commitTransaction(txn, @as(u64, id) * 100 + 1);
        }
    };
    var fixture: Fixture = .{ .db = &db };
    const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = Fixture.scan, .query = Fixture.query }, .strict_read_index_absence = true };
    const tables = [_]TableRecord{.{ .table_id = 500, .name = "rows", .placement_role = "data", .schema_json = declaration }};
    const ranges = [_]RangeRecord{.{ .group_id = 501, .table_id = 500, .start_key = "" }};
    const initial_child: types.BatchWrite = if (with_domain) typed: {
        var parsed = try std.json.parseFromSliceLeaky(std.json.Value, r, if (generated) "{\"seed\":1,\"parent\":1,\"payload\":null}" else "{\"id\":2,\"parent\":1,\"payload\":null}", .{});
        try parsed.object.put(r, "status", .null);
        const bytes = try std.json.Stringify.valueAlloc(r, parsed, .{});
        try std.testing.expectError(error.SqlNotNullViolation, prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "raw-domain", .value = bytes, .json_null_fields = &.{"payload"} }} }}));
        fixture.observation_batches = 0;
        var validator = try schema_api.CompiledTableValidator.init(alloc, declaration);
        defer validator.deinit(alloc);
        const binding = validator.execution.domains.?.bindings[0];
        const identity = binding.view.identity.?;
        const descriptor = try r.create(@import("../schema/domain_handoff.zig").Contract);
        const session = try db.openRelationalReadSession(r, "", "z", .{ .limit = 1, .relational_query = .{ .fields = &.{}, .schema_version = 1 } });
        defer session.deinit();
        const prepared = try session.normalizeDomainRows(r, &.{.{ .key = "c", .value = bytes, .json_null_fields = &.{"payload"} }}, &.{.{ .schema_version = 1, .inputs = &.{.{ .ordinal = binding.ordinal, .source = .{ .id = identity.id, .origin_id = identity.origin_id, .generation = identity.generation } }} }}, descriptor);
        break :typed prepared[0];
    } else .{ .key = "c", .value = if (generated) "{\"seed\":1,\"parent\":1,\"payload\":null}" else "{\"id\":2,\"parent\":1,\"payload\":null}", .json_null_fields = &.{"payload"} };
    var inserted = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{
        .{ .key = "p", .value = if (generated) "{\"seed\":0,\"parent\":null}" else "{\"id\":1,\"parent\":null}" },
        initial_child,
    } }});
    defer inserted.deinit();
    try std.testing.expectEqual(@as(usize, 1), fixture.observation_batches);
    // Fresh inserts and same-statement parent/child establishment pass the
    // read-only check; an existing owner rejects before creating any txn.
    try rejectDefiniteConflicts(alloc, source, &tables, &ranges, inserted.tables, .{});
    try std.testing.expectEqual(@as(usize, 1), fixture.claim_batches);
    try Fixture.commit(&db, inserted, 1);
    {
        var observed = (try db.lookup(alloc, "c", .{ .include_json_null_fields = true })).?;
        defer observed.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), observed.json_null_fields.len);
        try std.testing.expectEqualStrings("payload", observed.json_null_fields[0]);
    }
    var duplicate = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "duplicate", .value = if (generated) "{\"seed\":0,\"parent\":null}" else "{\"id\":1,\"parent\":null}" }} }});
    defer duplicate.deinit();
    try std.testing.expectError(error.UniqueConstraintViolation, rejectDefiniteConflicts(alloc, source, &tables, &ranges, duplicate.tables, .{}));
    try std.testing.expect((try db.lookup(alloc, "duplicate", .{})) == null);
    fixture.lookup_failure = error.ReadIndexTimeout;
    try std.testing.expectError(error.ReadIndexTimeout, rejectDefiniteConflicts(alloc, source, &tables, &ranges, duplicate.tables, .{}));
    fixture.lookup_failure = null;
    var superseded = duplicate.tables[0];
    superseded.relational_schema_version = 999;
    try std.testing.expectError(error.PreparedGenerationChanged, rejectDefiniteConflicts(alloc, source, &tables, &ranges, &.{superseded}, .{}));
    // Passing a negative check is never a commit certificate. A racing owner
    // still wins at native prepare, with the original version/generation guards.
    var optimistic = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "optimistic", .value = if (generated) "{\"seed\":8,\"parent\":null}" else "{\"id\":9,\"parent\":null}" }} }});
    defer optimistic.deinit();
    try rejectDefiniteConflicts(alloc, source, &tables, &ranges, optimistic.tables, .{});
    var winner = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "winner", .value = if (generated) "{\"seed\":8,\"parent\":null}" else "{\"id\":9,\"parent\":null}" }} }});
    defer winner.deinit();
    try Fixture.commit(&db, winner, 4);
    try std.testing.expectError(error.UniqueConstraintViolation, Fixture.commit(&db, optimistic, 5));
    if (generated or with_domain) {
        var updated = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "p", .value = if (generated) "{\"seed\":9007199254740993,\"parent\":null}" else "{\"id\":3,\"parent\":null}" }} }});
        defer updated.deinit();
        try Fixture.commit(&db, updated, 2);
        var child = (try db.lookup(alloc, "c", .{ .include_json_null_fields = true })).?;
        defer child.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), child.json_null_fields.len);
        try std.testing.expectEqualStrings("payload", child.json_null_fields[0]);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, child.json, .{ .parse_numbers = false });
        defer parsed.deinit();
        try std.testing.expectEqualStrings(if (generated) "9007199254740994" else "3", parsed.value.object.get("parent").?.number_string);
        if (with_domain) try std.testing.expect(parsed.value.object.get("status").? == .null);
    }
    if (with_domain) {
        db.close();
        db_open = false;
        db = try db_mod.DB.open(alloc, path, .{ .start_optional_runtimes = false, .start_index_workers = false, .identity_namespace = .{ .table_id = 500, .shard_id = 501 }, .primary_backend = .{ .lsm = .{} } });
        db_open = true;
        var cold = (try db.lookup(alloc, "c", .{})).?;
        defer cold.deinit(alloc);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, cold.json, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("status").? == .null);
    }
    fixture.reference_pages = 0;
    var removed = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .deletes = &.{"p"} }});
    defer removed.deinit();
    try std.testing.expectEqual(@as(usize, 2), removed.tables[0].deletes.len);
    try std.testing.expectEqual(@as(usize, 2), removed.tables[0].predicates.len);
    try std.testing.expectEqual(@as(usize, 2), fixture.reference_pages);
    // Cascaded detaches/releases are evaluated together, never as isolated
    // probes against the pre-statement parent claim.
    try rejectDefiniteConflicts(alloc, source, &tables, &ranges, removed.tables, .{});
    try Fixture.commit(&db, removed, if (generated or with_domain) 3 else 2);
    try std.testing.expect((try db.lookup(alloc, "p", .{})) == null);
    try std.testing.expect((try db.lookup(alloc, "c", .{})) == null);
}

test "distributed txn MATCH PARTIAL nullable witnesses survive alternate deletion and apply last-witness actions" {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const gate = @import("../storage/read_consistency.zig");
    const alloc = std.testing.allocator;
    inline for (.{ "restrict", "cascade", "set_null" }) |action| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/partial", .{tmp.sub_path});
        defer alloc.free(path);
        const open_options = db_mod.OpenOptions{ .start_optional_runtimes = false, .start_index_workers = false, .identity_namespace = .{ .table_id = 500, .shard_id = 501 }, .primary_backend = .{ .lsm = .{} } };
        var db = try db_mod.DB.open(alloc, path, open_options);
        defer db.close();
        const declaration =
            "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"a\",\"b\"]}],\"relational_indexes\":[{\"name\":\"by_a\",\"keys\":[{\"column\":\"a\"}]},{\"name\":\"by_b\",\"keys\":[{\"column\":\"b\"}]}],\"foreign_keys\":[{\"name\":\"fk\",\"child_columns\":[\"x\",\"y\"],\"parent_table\":\"rows\",\"parent_columns\":[\"a\",\"b\"],\"match\":\"partial\",\"on_delete\":\"" ++ action ++ "\",\"on_update\":\"cascade\"}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"integer\",\"nullable\":true},\"b\":{\"type\":\"integer\",\"nullable\":true},\"x\":{\"type\":\"integer\",\"nullable\":true},\"y\":{\"type\":\"integer\",\"nullable\":true}},\"additionalProperties\":false}}}}";
        try db.setSchemaJson(alloc, declaration);
        const Fixture = struct {
            db: *db_mod.DB,
            scans: usize = 0,
            fn lookup(ptr: *anyopaque, allocator: Allocator, _: []const u8, key: []const u8, opts: types.LookupOptions, _: gate.ReadConsistency) !?reads.LookupResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const result = (try self.db.lookup(allocator, key, opts)) orelse return null;
                return .{ .json = result.json, .version = result.version orelse 0, .expected_content_digest = result.expected_content_digest };
            }
            fn scan(ptr: *anyopaque, allocator: Allocator, _: []const u8, from: []const u8, to: []const u8, opts: types.ScanOptions, consistency: gate.ReadConsistency) !?reads.ScanResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try std.testing.expectEqual(gate.ReadConsistency.read_index, consistency);
                var query_input = try std.json.parseFromSlice(struct { index: []const u8 }, allocator, opts.relational_query_json, .{ .ignore_unknown_fields = true });
                defer query_input.deinit();
                try std.testing.expect(query_input.value.index.len != 0);
                self.scans += 1;
                var result = try self.db.scan(allocator, from, to, opts);
                defer result.deinit(allocator);
                return .{ .ndjson = try @import("query_execution_contract.zig").encodeStorageKernelScanNdjson(allocator, result, opts.include_documents) };
            }
            fn query(_: *anyopaque, _: Allocator, _: []const u8, _: types.SearchRequest, _: gate.ReadConsistency) !?@import("query_response.zig").QueryResponse {
                return error.UnexpectedCall;
            }
            fn commit(database: *db_mod.DB, prepared: Prepared, id: u8) !void {
                try std.testing.expectEqual(@as(usize, 1), prepared.tables.len);
                const request = prepared.tables[0];
                const txn = try database.beginTransactionWithId(@splat(id), @as(u64, id) * 100);
                errdefer database.abortTransaction(txn, @as(u64, id) * 100 + 1) catch {};
                try database.writeTransaction(txn, .{ .relational_schema_version = request.relational_schema_version, .relational_integrity_generation_set = request.relational_integrity_generation_set, .writes = request.writes, .deletes = request.deletes, .predicates = request.predicates, .integrity_commands = request.integrity_commands });
                try database.commitTransaction(txn, @as(u64, id) * 100 + 1);
            }
        };
        var fixture: Fixture = .{ .db = &db };
        const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = Fixture.scan, .query = Fixture.query } };
        const tables = [_]TableRecord{.{ .table_id = 500, .name = "rows", .placement_role = "data", .schema_json = declaration }};
        const ranges = [_]RangeRecord{.{ .group_id = 501, .table_id = 500, .start_key = "" }};
        inline for (.{ "by_a", "by_b" }) |index_name| {
            for (0..16) |_| {
                if ((try db.relationalIndexBuildStatus(index_name)).state == .ready) break;
                try db.buildRelationalIndexStep(index_name, .{});
            } else return error.IndexBuildDidNotConverge;
        }
        // A new session child can use a nullable witness inserted by a prior
        // statement, even though the physical support index remains empty.
        var staged_partial = try prepareSessionStatement(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "staged-parent", .value = "{\"a\":44,\"b\":null}" }} }}, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "staged-child", .value = "{\"a\":55,\"b\":55,\"x\":44,\"y\":null}" }} }}, .{});
        staged_partial.deinit();
        var inserted = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{
            .{ .key = "p1", .value = "{\"a\":1,\"b\":null}" },
            .{ .key = "p2", .value = "{\"a\":1,\"b\":2}" },
            .{ .key = "child", .value = "{\"a\":9,\"b\":9,\"x\":1,\"y\":null}" },
            .{ .key = "exempt", .value = "{\"x\":null,\"y\":null}" },
        } }});
        defer inserted.deinit();
        try Fixture.commit(&db, inserted, 1);
        var removed = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .deletes = &.{"p2"} }});
        defer removed.deinit();
        var racing = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .deletes = &.{"p1"} }});
        defer racing.deinit();
        try std.testing.expectEqual(@as(usize, 1), removed.tables[0].deletes.len);
        try Fixture.commit(&db, removed, 2);
        // Both planners saw another compatible parent. The exact witness
        // guards must prevent the second removal from committing an orphan.
        try std.testing.expectError(error.ForeignKeyParentMissing, Fixture.commit(&db, racing, 3));
        const retained = (try db.lookup(alloc, "child", .{})).?;
        alloc.free(retained.json);
        var changed = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "p1", .value = "{\"a\":2,\"b\":null}" }} }});
        defer changed.deinit();
        try Fixture.commit(&db, changed, 4);
        const cascaded = (try db.lookup(alloc, "child", .{})).?;
        defer alloc.free(cascaded.json);
        var cascaded_value = try std.json.parseFromSlice(std.json.Value, alloc, cascaded.json, .{});
        defer cascaded_value.deinit();
        try std.testing.expectEqual(@as(i64, 2), cascaded_value.value.object.get("x").?.integer);
        try std.testing.expect(cascaded_value.value.object.get("y").? == .null);
        db.close();
        db = try db_mod.DB.open(alloc, path, open_options);
        if (comptime std.mem.eql(u8, action, "restrict")) {
            try std.testing.expectError(error.ForeignKeyReferenced, prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .deletes = &.{"p1"} }}));
        } else {
            var last = try prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .deletes = &.{"p1"} }});
            defer last.deinit();
            try Fixture.commit(&db, last, 5);
            const result = try db.lookup(alloc, "child", .{});
            if (comptime std.mem.eql(u8, action, "cascade")) {
                try std.testing.expect(result == null);
            } else {
                const child = result orelse return error.TestExpectedEqual;
                defer alloc.free(child.json);
                var value = try std.json.parseFromSlice(std.json.Value, alloc, child.json, .{});
                defer value.deinit();
                try std.testing.expect(value.value.object.get("x").? == .null);
                try std.testing.expect(value.value.object.get("y").? == .null);
            }
        }
        try std.testing.expect(fixture.scans > 0);
        missing: {
            var orphan = prepareWithCoverage(alloc, source, &tables, &ranges, &.{.{ .table_name = "rows", .writes = &.{.{ .key = "orphan", .value = "{\"x\":99,\"y\":null}" }} }}) catch |err| {
                try std.testing.expectEqual(error.ForeignKeyParentMissing, err);
                break :missing;
            };
            defer orphan.deinit();
            return error.TestExpectedError;
        }
    }
}

test "foreign key validation pages select pending constraints retain row guards and reuse parent preparation" {
    const a = std.testing.allocator;
    const children =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"keep","child_columns":["a"],"parent_table":"parents","parent_columns":["id"],"not_valid":true},{"name":"other","child_columns":["b","c"],"parent_table":"unavailable","parent_columns":["x","y"],"match":"full","not_valid":true}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"integer","nullable":true},"b":{"type":"integer","nullable":true},"c":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    const parents =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const F = struct {
        child_envelope: []const u8,
        parent_envelope: []const u8,
        status: []const u8,
        parent_reads: usize = 0,
        fn lookup(ptr: *anyopaque, backing: Allocator, name: []const u8, _: []const u8, options: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const value = if (options.relational_integrity_catalog) block: {
                if (std.mem.eql(u8, name, "children")) break :block self.child_envelope;
                if (!std.mem.eql(u8, name, "parents")) return error.UnexpectedCall;
                self.parent_reads += 1;
                break :block self.parent_envelope;
            } else if (std.mem.eql(u8, name, "parents") and options.relational_activation_json.len != 0) self.status else return error.UnexpectedCall;
            return .{ .json = try backing.dupe(u8, value), .version = 0 };
        }
        fn run(backing: Allocator, fixture_value: @This(), tables: []const TableRecord, ranges: []const RangeRecord) !void {
            var fixture = fixture_value;
            const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = lookup, .scan = undefined, .query = undefined } };
            var row_key: [1]u8 = .{'c'};
            var prepared = try prepareForeignKeyValidationPage(backing, source, tables, ranges, "children", &.{.{ .key = &row_key, .json = "{\"a\":7,\"b\":1,\"c\":null}", .version = 17, .expected_content_digest = @splat(9) }}, &.{"keep"}, .{});
            defer prepared.deinit();
            try std.testing.expectEqual(@as(usize, 2), prepared.tables.len);
            try std.testing.expectEqual(@as(usize, 1), fixture.parent_reads);
            const child = prepared.tables[0];
            row_key[0] = 'x';
            try std.testing.expectEqualStrings("c", child.predicates[0].key);
            try std.testing.expectEqualStrings("c", prepared.tables[1].integrity_commands[0].operation.attach.child_key);
            try std.testing.expectEqual(@as(usize, 1), child.predicates.len);
            try std.testing.expectEqual(@as(u64, 17), child.predicates[0].expected_version);
            try std.testing.expectEqual(@as(?[32]u8, @splat(9)), child.predicates[0].expected_content_digest);
            try std.testing.expectEqual(@as(usize, 0), child.integrity_commands.len);
            const parent = prepared.tables[1];
            try std.testing.expectEqual(@as(usize, 1), parent.integrity_commands.len);
            try std.testing.expect(parent.integrity_commands[0].operation == .attach);
            try std.testing.expectEqualStrings("keep", parent.integrity_commands[0].operation.attach.constraint_name);
            for (prepared.tables) |request| {
                try std.testing.expectEqual(@as(usize, 0), request.writes.len);
                try std.testing.expectEqual(@as(usize, 0), request.deletes.len);
                try std.testing.expect(request.relational_activation == null);
                try std.testing.expect(request.relational_integrity_generation_set != null);
            }
        }
    };
    const child_envelope = try testCatalogEnvelope(a, 71, children);
    defer a.free(child_envelope);
    const parent_envelope = try testCatalogEnvelope(a, 88, parents);
    defer a.free(parent_envelope);
    var parent_schema = try schema_api.PreparedSchemaDefinition.init(a, parents);
    defer parent_schema.deinit(a);
    var parent_catalog = try declarations.compileCatalog(a, parent_schema.public_schema, 88, null);
    defer parent_catalog.deinit();
    const status = try std.json.Stringify.valueAlloc(a, .{ .schema_version = @as(u32, 1), .schema_digest = parent_catalog.catalog.schema_digest, .generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(parent_catalog.catalog), .owner = @as([32]u8, @splat(5)), .range_start = "", .range_end = "", .unique_covered = true, .state = "enforced", .phase = "foreign_key", .rows_scanned = @as(u64, 1), .failure = "" }, .{});
    defer a.free(status);
    const fixture: F = .{ .child_envelope = child_envelope, .parent_envelope = parent_envelope, .status = status };
    const tables = [_]TableRecord{ .{ .table_id = 71, .name = "children", .schema_json = children }, .{ .table_id = 88, .name = "parents", .schema_json = parents } };
    const ranges = [_]RangeRecord{.{ .table_id = 88, .group_id = 881, .start_key = "" }};
    try F.run(a, fixture, &tables, &ranges);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, F.run, .{ fixture, &tables, &ranges });
    var observed = fixture;
    const source: reads.TableReadSource = .{ .ptr = &observed, .vtable = &.{ .lookup = F.lookup, .scan = undefined, .query = undefined } };
    try std.testing.expectError(error.InvalidSchemaValidationJob, prepareForeignKeyValidationPage(a, source, &tables, &ranges, "children", &.{}, &.{}, .{}));
    try std.testing.expectError(error.InvalidSchemaValidationJob, prepareForeignKeyValidationPage(a, source, &tables, &ranges, "children", &.{}, &.{ "keep", "keep" }, .{}));
    try std.testing.expectError(error.SqlConstraintNotFound, prepareForeignKeyValidationPage(a, source, &tables, &ranges, "children", &.{}, &.{"missing"}, .{}));
    try std.testing.expectError(error.MissingPrimaryObservation, prepareForeignKeyValidationPage(a, source, &tables, &ranges, "children", &.{.{ .key = "c", .json = "{\"a\":7}", .version = 17 }}, &.{"keep"}, .{}));
    try std.testing.expectError(error.ConstraintActivationPending, prepareForeignKeyValidationPage(a, source, &tables, &.{}, "children", &.{.{ .key = "c", .json = "{\"a\":7}", .version = 17, .expected_content_digest = @splat(9) }}, &.{"keep"}, .{}));
    var empty = try prepareForeignKeyValidationPage(a, source, &tables, &.{}, "children", &.{}, &.{"keep"}, .{});
    defer empty.deinit();
    try std.testing.expectEqual(@as(usize, 1), empty.tables.len);
}

test "SQL drop retirement integrity observations retain scoped native read authority" {
    const Authority = struct {
        calls: usize = 0,
        denied: bool = false,
        fn authorize(ptr: *anyopaque, _: Allocator, table: []const u8) !?@import("operation.zig").RowPolicyIntegrityRead.Proof {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("parent", table);
            if (self.denied) return error.Forbidden;
            return .{ .token = "scoped-read-proof", .database = "tenant" };
        }
    };
    var authority: Authority = .{};
    const context: RequestContext = .{ .row_policy_integrity_read = .{ .ptr = &authority, .authorize = Authority.authorize } };
    const original: types.LookupOptions = .{ .relational_integrity_jobs_json = "{\"kind\":\"observations\"}" };
    const authorized = try authorizedLookupOptions(context, std.testing.allocator, "parent", original);
    try std.testing.expectEqualStrings("scoped-read-proof", authorized.row_policy_principal_proof);
    try std.testing.expectEqualStrings("tenant", authorized.row_policy_database);
    try std.testing.expect(!authorized.include_primary_digest);
    const catalog_options = try authorizedLookupOptions(context, std.testing.allocator, "parent", .{ .relational_integrity_catalog = true });
    try std.testing.expectEqual(@as(usize, 0), catalog_options.row_policy_principal_proof.len);
    try std.testing.expectEqual(@as(usize, 1), authority.calls);
    const untrusted = try authorizedLookupOptions(.{}, std.testing.allocator, "parent", original);
    try std.testing.expectEqual(@as(usize, 0), untrusted.row_policy_principal_proof.len);
    authority.denied = true;
    try std.testing.expectError(error.Forbidden, authorizedLookupOptions(context, std.testing.allocator, "parent", original));
}

test "distributed txn command FK actions retain delete events across reinsertion" {
    const alloc = std.testing.allocator;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"p","parent_columns":["id"],"on_delete":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"status":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const p = try testCatalogEnvelope(alloc, 1, parent_schema);
    defer alloc.free(p);
    const c = try testCatalogEnvelope(alloc, 2, child_schema);
    defer alloc.free(c);
    const Fake = struct {
        p: []const u8,
        c: []const u8,
        fn lookup(raw: *anyopaque, a: Allocator, table: []const u8, _: []const u8, options: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (options.relational_integrity_catalog) return .{ .json = try a.dupe(u8, if (std.mem.eql(u8, table, "p")) self.p else self.c), .version = 0 };
            return null;
        }
        fn scan(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.ScanResponse {
            return error.UnexpectedCall;
        }
    };
    var fake: Fake = .{ .p = p, .c = c };
    const source: reads.TableReadSource = .{ .ptr = &fake, .vtable = &.{ .lookup = Fake.lookup, .scan = Fake.scan, .query = undefined } };
    const metadata = [_]TableRecord{ .{ .table_id = 1, .name = "p", .schema_json = parent_schema }, .{ .table_id = 2, .name = "c", .schema_json = child_schema } };
    const initial = [_]contract.TableCommitRequest{
        .{ .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":1}" }} },
        .{ .table_name = "c", .writes = &.{.{ .key = "child", .value = "{\"id\":1,\"status\":0}" }} },
    };
    var previous = try prepareModeInternal(alloc, source, &metadata, &initial, .{}, &.{}, true, &.{}, true);
    defer previous.deinit();
    const changed_child: contract.TableCommitRequest = .{ .table_name = "c", .writes = &.{.{ .key = "child", .value = "{\"id\":1,\"status\":20}" }} };
    const removed: contract.TableCommitRequest = .{ .table_name = "p", .deletes = &.{"parent"} };
    // PostgreSQL: root sees the child before the deferred cascade, and deleting
    // then reinserting a parent still deletes the child at statement completion.
    for ([_]bool{ false, true }) |reinsert| {
        const final = [_]contract.TableCommitRequest{ if (reinsert) initial[0] else removed, changed_child };
        const events = [_]contract.TableCommitRequest{ removed, changed_child, initial[0] };
        var result = try prepareModeRoutedWithEvents(alloc, source, &metadata, &.{}, &final, .{}, &.{}, true, previous.tables, true, &.{}, null, events[0..if (reinsert) 3 else 2]);
        defer result.deinit();
        var saw_parent = false;
        var saw_child = false;
        for (result.tables) |table| {
            if (std.mem.eql(u8, table.table_name, "p")) {
                saw_parent = true;
                try std.testing.expectEqual(@as(usize, @intFromBool(reinsert)), table.writes.len);
                try std.testing.expectEqual(@as(usize, @intFromBool(!reinsert)), table.deletes.len);
            }
            if (std.mem.eql(u8, table.table_name, "c")) {
                saw_child = true;
                try std.testing.expectEqual(@as(usize, 0), table.writes.len);
                try std.testing.expectEqual(@as(usize, 1), table.deletes.len);
                try std.testing.expectEqualStrings("child", table.deletes[0]);
            }
        }
        try std.testing.expect(saw_parent and saw_child);
    }
    const explicit = [_]contract.TableCommitRequest{ removed, changed_child };
    var unique_overlay = try prepareModeSelected(alloc, source, &metadata, &.{}, &explicit, .{}, &.{}, true, previous.tables, false, &.{}, null, &.{}, true);
    defer unique_overlay.deinit();
    for (unique_overlay.tables) |table| if (std.mem.eql(u8, table.table_name, "c")) {
        try std.testing.expectEqual(@as(usize, 1), table.writes.len);
        try std.testing.expectEqual(@as(usize, 0), table.deletes.len);
        try std.testing.expectEqualStrings("{\"id\":1,\"status\":20}", table.writes[0].value);
    };
    // Child-first producer and parent root: immediate FK validation waits for
    // all explicit effects. Per-producer validation would reject this graph.
    const child_first = [_]contract.TableCommitRequest{ initial[1], initial[0] };
    var inserted = try prepareModeRoutedWithEvents(alloc, source, &metadata, &.{}, &initial, .{}, &.{}, true, &.{}, true, &.{}, null, &child_first);
    defer inserted.deinit();
    var count: usize = 0;
    for (inserted.tables) |table| count += table.writes.len;
    try std.testing.expectEqual(@as(usize, 2), count);
}

const UniqueAdmissionTest = struct {
    envelope: []const u8,
    schema_digest: planner.storage.Digest,
    generation_set: planner.storage.Digest,
    base_rows: []const types.TransactionWrite = &.{},
    base_claims: []const planner.storage.Command = &.{},
    catalog_reads: usize = 0,
    coverage_reads: usize = 0,
    primary_reads: usize = 0,
    claim_reads: usize = 0,
    ready: bool = true,
    fn init(a: Allocator, input_schema: []const u8) !@This() {
        const envelope = try testCatalogEnvelope(a, 1, input_schema);
        errdefer a.free(envelope);
        var parsed = try record_reader.parseFromSlice(struct { catalog: []const u8 }, a, envelope, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const bytes = try a.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(parsed.value.catalog));
        defer a.free(bytes);
        try std.base64.standard.Decoder.decode(bytes, parsed.value.catalog);
        var decoded = try catalog.decode(a, bytes);
        defer decoded.deinit();
        return .{ .envelope = envelope, .schema_digest = decoded.schema_digest, .generation_set = @import("../storage/db/relational/integrity/activation_contract.zig").generationSet(decoded) };
    }
    fn deinit(self: *@This(), a: Allocator) void {
        a.free(self.envelope);
    }
    fn source(self: *@This()) reads.TableReadSource {
        return .{ .ptr = self, .vtable = &.{ .lookup = lookup, .scan = undefined, .query = undefined } };
    }
    fn lookup(raw: *anyopaque, a: Allocator, _: []const u8, key: []const u8, options: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (options.relational_integrity_catalog) {
            self.catalog_reads += 1;
            return .{ .json = try a.dupe(u8, self.envelope), .version = 1 };
        }
        if (options.relational_activation_json.len != 0) {
            self.coverage_reads += 1;
            return .{ .json = try std.json.Stringify.valueAlloc(a, .{ .schema_version = @as(u32, 1), .schema_digest = self.schema_digest, .generation_set = self.generation_set, .owner = @as([32]u8, @splat(1)), .range_start = @as([]const u8, ""), .range_end = @as([]const u8, ""), .unique_covered = self.ready, .state = @import("../storage/db/relational/integrity/activation_contract.zig").State.validating, .phase = @import("../storage/db/relational/integrity/activation_contract.zig").Phase.foreign_key, .rows_scanned = @as(u64, 0), .failure = @as([]const u8, "") }, .{}), .version = 1 };
        }
        if (options.relational_integrity_jobs_json.len != 0) {
            self.claim_reads += 1;
            const query = try record_reader.parseFromSliceLeaky(struct { address: planner.storage.Address }, a, options.relational_integrity_jobs_json, .{ .ignore_unknown_fields = true });
            for (self.base_claims) |command| if (std.meta.eql(command.address, query.address) and command.operation == .establish)
                return .{ .json = try std.json.Stringify.valueAlloc(a, .{ .address = query.address, .claim = command.operation.establish, .references = @as([]const planner.storage.Reference, &.{}) }, .{}), .version = 1 };
            return null;
        }
        self.primary_reads += 1;
        for (self.base_rows) |row| if (std.mem.eql(u8, key, row.key)) return .{ .json = try a.dupe(u8, row.value), .version = 7, .expected_content_digest = @splat(9), .json_null_fields = try types.cloneJsonNullFields(a, row.json_null_fields) };
        return null;
    }
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"u","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = schema_json }};
    const ranges = [_]RangeRecord{.{ .table_id = 1, .group_id = 1, .start_key = "" }};
};

test "distributed txn command unique admission retains plans and physical fences across logical owners" {
    const a = std.testing.allocator;
    var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
    defer fixture.deinit(a);
    const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &.{}, .{}, &.{});
    defer owner.deinit();
    var output = std.heap.ArenaAllocator.init(a);
    defer output.deinit();
    const first = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "a", .value = "{\"id\":1}" }});
    try std.testing.expect(first[0].key == null);
    const inserted = [_]contract.TableCommitRequest{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "a", .value = "{\"id\":1}" }}, .predicates = &.{.{ .key = "a", .expected_version = 0, .unique_absence = true }} }};
    try owner.admitPrepared(&inserted);
    const pending = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "other", .value = "{\"id\":1}" }});
    try std.testing.expectEqualStrings("a", pending[0].key.?);
    try std.testing.expect(pending[0].guards[0].operation.compare_claim == null);
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .deletes = &.{"a"} }});
    const retired = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "b", .value = "{\"id\":1}" }});
    try std.testing.expect(retired[0].key == null);
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "b", .value = "{\"id\":1}" }} }});
    const reowned = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "c", .value = "{\"id\":1}" }});
    try std.testing.expectEqualStrings("b", reowned[0].key.?);
    try std.testing.expectEqual(@as(usize, 1), fixture.catalog_reads);
    try std.testing.expectEqual(@as(usize, 1), fixture.coverage_reads);
    try std.testing.expectEqual(@as(usize, 1), fixture.claim_reads);
    try std.testing.expectEqual(@as(usize, 2), fixture.primary_reads);
    try std.testing.expectEqual(@as(usize, 1), owner.arbiter_binds);
    try std.testing.expectEqual(@as(usize, 1), owner.builder.loaded.items.len);
    try std.testing.expectError(error.UniqueConstraintViolation, owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "c", .value = "{\"id\":1}" }} }}));
    try std.testing.expectError(error.UniqueConstraintViolation, owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{}));
}

test "distributed txn command unique admission reuses schema and arbiters across a linear write cohort" {
    const a = std.testing.allocator;
    var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
    defer fixture.deinit(a);
    const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &.{}, .{}, &.{});
    defer owner.deinit();
    var storage = std.heap.ArenaAllocator.init(a);
    defer storage.deinit();
    const owned = storage.allocator();
    for (0..128) |index| {
        const key = try std.fmt.allocPrint(owned, "row:{d}", .{index});
        const json = try std.fmt.allocPrint(owned, "{{\"id\":{d}}}", .{index});
        const before = try owner.resolve(owned, "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = key, .value = json }});
        try std.testing.expect(before[0].key == null);
        try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = key, .value = json }} }});
        const after = try owner.resolve(owned, "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = json }});
        try std.testing.expectEqualStrings(key, after[0].key.?);
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.catalog_reads);
    try std.testing.expectEqual(@as(usize, 1), fixture.coverage_reads);
    try std.testing.expectEqual(@as(usize, 128), fixture.primary_reads);
    try std.testing.expectEqual(@as(usize, 128), fixture.claim_reads);
    try std.testing.expectEqual(@as(usize, 1), owner.arbiter_binds);
    try std.testing.expectEqual(@as(usize, 1), owner.tables.count());
    try std.testing.expectEqual(@as(usize, 128), owner.claims.count());
}

test "distributed txn command unique admission indexes preceding statements and preserves physical claims" {
    const a = std.testing.allocator;
    var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
    defer fixture.deinit(a);
    const initial = [_]contract.TableCommitRequest{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "a", .value = "{\"id\":1}" }} }};
    var base = try prepareModeSelected(a, fixture.source(), &UniqueAdmissionTest.metadata, &.{}, &initial, .{}, &.{}, true, &.{}, false, &.{}, null, &.{}, true);
    defer base.deinit();
    fixture.base_rows = initial[0].writes;
    fixture.base_claims = base.tables[0].integrity_commands;
    const previous = [_]contract.TableCommitRequest{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "a", .value = "{\"id\":2}" }} }};
    const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &previous, .{}, &.{});
    defer owner.deinit();
    var result = std.heap.ArenaAllocator.init(a);
    defer result.deinit();
    const old = try owner.resolve(result.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = "{\"id\":1}" }});
    try std.testing.expect(old[0].key == null);
    try std.testing.expectEqualStrings("a", old[0].guards[0].operation.compare_claim.?.parent_key);
    const logical = try owner.resolve(result.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = "{\"id\":2}" }});
    try std.testing.expectEqualStrings("a", logical[0].key.?);
    try std.testing.expect(logical[0].guards[0].operation.compare_claim == null);
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .deletes = &.{"a"} }});
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "a", .value = "{\"id\":1}" }}, .predicates = &.{.{ .key = "a", .expected_version = 7, .row_policy_requirement = .insert }} }});
    try std.testing.expect(owner.builder.previous_rows != null);
    try std.testing.expectEqual(@as(usize, 1), owner.builder.previous_rows.?.count());
}

test "distributed txn command unique document primary admission shares private command semantics" {
    const a = std.testing.allocator;
    var fixture: UniqueAdmissionTest = .{ .envelope = "", .schema_digest = @splat(0), .generation_set = @splat(0), .base_rows = &.{.{ .key = "old", .value = "{\"title\":\"secret\"}" }} };
    const metadata = [_]TableRecord{.{ .table_id = 2, .name = "docs" }};
    const previous = [_]contract.TableCommitRequest{.{ .table_name = "docs", .deletes = &.{"old"} }};
    const owner = try UniqueAdmission.create(a, fixture.source(), &metadata, &.{}, &previous, .{}, &.{});
    defer owner.deinit();
    const inserted = [_]contract.TableCommitRequest{.{ .table_name = "docs", .writes = &.{.{ .key = "old", .value = "{\"title\":\"new\"}" }}, .predicates = &.{.{ .key = "old", .expected_version = 7, .row_policy_requirement = .insert }} }};
    try owner.admitPrepared(&inserted);
    try std.testing.expectEqual(@as(usize, 0), fixture.primary_reads);
    try std.testing.expectEqual(@as(usize, 0), fixture.catalog_reads);
    try owner.admitPrepared(&.{.{ .table_name = "docs", .writes = &.{.{ .key = "new", .value = "{}" }}, .predicates = &.{.{ .key = "new", .expected_version = 0, .unique_absence = true }} }});
    try std.testing.expectEqual(@as(usize, 1), fixture.primary_reads);
    try std.testing.expectError(error.UniqueConstraintViolation, owner.admitPrepared(&inserted));
}

test "distributed txn command unique admission defers constraints and fails closed on incomplete coverage" {
    const a = std.testing.allocator;
    {
        var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
        defer fixture.deinit(a);
        fixture.ready = false;
        const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &.{}, .{}, &.{});
        defer owner.deinit();
        try std.testing.expectError(error.ConstraintActivationPending, owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "a", .value = "{\"id\":1}" }} }}));
        try std.testing.expectEqual(@as(usize, 0), fixture.primary_reads);
        try std.testing.expectEqual(@as(usize, 0), fixture.claim_reads);
    }
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"u","columns":["id"],"deferrable":true,"timing":"deferred"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const metadata = [_]TableRecord{.{ .table_id = 1, .name = "rows", .schema_json = schema_json }};
    var fixture = try UniqueAdmissionTest.init(a, schema_json);
    defer fixture.deinit(a);
    const owner = try UniqueAdmission.create(a, fixture.source(), &metadata, &UniqueAdmissionTest.ranges, &.{}, .{}, &.{});
    defer owner.deinit();
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{ .{ .key = "a", .value = "{\"id\":1}" }, .{ .key = "b", .value = "{\"id\":1}" } } }});
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "b", .value = "{\"id\":2}" }} }});
    try std.testing.expectEqual(@as(usize, 3), owner.rows);
    try std.testing.expectEqual(@as(usize, 2), fixture.primary_reads);
    var output = std.heap.ArenaAllocator.init(a);
    defer output.deinit();
    try std.testing.expectError(error.DeferrableConflictArbiter, owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = "{\"id\":1}" }}));
}

test "distributed txn command unique admission allocation failures release pinned catalogs and frontiers" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
            defer fixture.deinit(a);
            const previous = [_]contract.TableCommitRequest{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "previous", .value = "{\"id\":1}" }} }};
            const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &previous, .{}, &.{});
            defer owner.deinit();
            try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = "new", .value = "{\"id\":2}" }} }});
            var output = std.heap.ArenaAllocator.init(a);
            defer output.deinit();
            const found = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = "{\"id\":2}" }});
            try std.testing.expectEqualStrings("new", found[0].key.?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "distributed txn command unique primary updates avoid redundant observations and binary frontiers survive scratch reset" {
    const a = std.testing.allocator;
    {
        var fixture: UniqueAdmissionTest = .{ .envelope = "", .schema_digest = @splat(0), .generation_set = @splat(0) };
        const metadata = [_]TableRecord{.{ .table_id = 2, .name = "docs" }};
        const owner = try UniqueAdmission.create(a, fixture.source(), &metadata, &.{}, &.{}, .{}, &.{});
        defer owner.deinit();
        try owner.admitPrepared(&.{.{ .table_name = "docs", .schema_version = 0, .writes = &.{.{ .key = "old", .value = "{}" }}, .predicates = &.{.{ .key = "old", .expected_version = 7, .row_policy_requirement = .update }} }});
        try std.testing.expectEqual(@as(usize, 0), fixture.primary_reads);
        try std.testing.expectError(error.UniqueConstraintViolation, owner.admitPrepared(&.{.{ .table_name = "docs", .schema_version = 0, .writes = &.{.{ .key = "old", .value = "{}" }}, .predicates = &.{.{ .key = "old", .expected_version = 7, .row_policy_requirement = .insert }} }}));
        try std.testing.expectEqual(@as(usize, 0), fixture.primary_reads);
    }
    var fixture = try UniqueAdmissionTest.init(a, UniqueAdmissionTest.schema_json);
    defer fixture.deinit(a);
    const owner = try UniqueAdmission.create(a, fixture.source(), &UniqueAdmissionTest.metadata, &UniqueAdmissionTest.ranges, &.{}, .{}, &.{});
    defer owner.deinit();
    const binary_key = "a\xff\x00z";
    try owner.admitPrepared(&.{.{ .table_name = "rows", .relational_schema_version = 1, .writes = &.{.{ .key = binary_key, .value = "{\"id\":-1}" }} }});
    var output = std.heap.ArenaAllocator.init(a);
    defer output.deinit();
    for (0..3) |_| {
        const found = try owner.resolve(output.allocator(), "rows", 1, .{ .columns = &.{"id"} }, &.{.{ .key = "probe", .value = "{\"id\":-1}" }});
        try std.testing.expectEqualStrings(binary_key, found[0].key.?);
    }
}

test "distributed txn command unique admission retains caller deadlines across ordered work" {
    const FakeClock = struct {
        fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const value: *const u64 = @ptrCast(@alignCast(ptr.?));
            return .{ .nanoseconds = value.* };
        }
    };
    const a = std.testing.allocator;
    var now: u64 = 17;
    var vtable = std.testing.io.vtable.*;
    vtable.now = FakeClock.now;
    const io: std.Io = .{ .userdata = &now, .vtable = &vtable };
    const clock = @import("antfly_runtime_abi").io_abi.Borrow.init(&io);
    var fixture: UniqueAdmissionTest = .{ .envelope = "", .schema_digest = @splat(0), .generation_set = @splat(0) };
    const metadata = [_]TableRecord{.{ .table_id = 2, .name = "docs" }};
    const deadline = now + 60 * std.time.ns_per_s;
    const owner = try UniqueAdmission.create(a, fixture.source(), &metadata, &.{}, &.{}, .{ .deadline_ns = deadline, .deadline_io = clock }, &.{});
    defer owner.deinit();
    // Time spent in intervening ordered expressions is not a new admission
    // budget and must not consume an unrelated five-second preparation cap.
    now += 6 * std.time.ns_per_s;
    const write = [_]contract.TableCommitRequest{.{ .table_name = "docs", .writes = &.{.{ .key = "row", .value = "{}" }}, .predicates = &.{.{ .key = "row", .expected_version = 7 }} }};
    try owner.admitPrepared(&write);
    try std.testing.expectEqual(@as(usize, 1), owner.rows);
    try std.testing.expectEqual(@as(usize, 0), fixture.primary_reads);
    now = deadline;
    try std.testing.expectError(error.DeadlineExceeded, owner.admitPrepared(&write));
    try std.testing.expectEqual(@as(usize, 1), owner.rows);

    const unscoped = try UniqueAdmission.create(a, fixture.source(), &metadata, &.{}, &.{}, .{ .deadline_io = clock }, &.{});
    defer unscoped.deinit();
    now += 5 * std.time.ns_per_s;
    try std.testing.expectError(error.DeadlineExceeded, unscoped.admitPrepared(&write));
    try std.testing.expectError(error.DeadlineExceeded, UniqueAdmission.create(a, fixture.source(), &metadata, &.{}, &.{}, .{ .deadline_ns = now, .deadline_io = clock }, &.{}));
}

// Append to api/relational_integrity_commit.zig after the shared type gate.
test "distributed txn trigger coordinator prepares generated FK rows once and runs empty child statements" {
    const trigger = @import("../sql/trigger_provider.zig");
    const shape = @import("../sql/trigger_definition.zig");
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"p","parent_columns":["id"],"on_update":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"status":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const Fixture = struct {
        const Stage = struct { table: u64, actions: std.ArrayList(trigger.ReferentialAction) = .empty };
        p: []const u8,
        c: []const u8,
        metadata: []const TableRecord,
        stages: std.ArrayList(*Stage) = .empty,
        position: usize = 0,
        events: std.ArrayList(u8) = .empty,
        parent_rows: usize = 0,
        child_rows: usize = 0,
        child_statements: usize = 0,
        child_completed: usize = 0,
        reference_reads: usize = 0,
        a: Allocator,
        fn ptr(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }
        fn lookup(raw: *anyopaque, a: Allocator, table: []const u8, _: []const u8, options: types.LookupOptions, _: @import("../storage/read_consistency.zig").ReadConsistency) !?reads.LookupResponse {
            const self = ptr(raw);
            if (options.relational_integrity_catalog) return .{ .json = try a.dupe(u8, if (std.mem.eql(u8, table, "p")) self.p else self.c), .version = 0 };
            if (options.relational_integrity_jobs_json.len != 0) self.reference_reads += 1;
            return null;
        }
        fn before(raw: *anyopaque, a: Allocator, input: trigger.Input) !trigger.Prepared {
            const self = ptr(raw);
            try std.testing.expect(input.before_parsed != null);
            try std.testing.expect(input.before == null and input.before_typed == null);
            try std.testing.expectEqual(shape.Event.update, input.event);
            const stage = try a.create(Stage);
            stage.* = .{ .table = input.table.table_id };
            if (stage.table == 1) {
                self.parent_rows += 1;
                try self.events.append(self.a, 'P');
            } else {
                self.child_rows += 1;
                const raw_id = input.before_parsed.?.value.object.get("id") orelse return error.MissingOldId;
                const old_id = switch (raw_id) {
                    .integer => |value| value,
                    .number_string => |value| try std.fmt.parseInt(i64, value, 10),
                    else => return error.UnexpectedOldIdType,
                };
                try std.testing.expectEqual(@as(i64, 1), old_id);
                try std.testing.expectEqualStrings("id", input.update_columns[0]);
                try input.after.?.object.put(a, "status", .{ .integer = 42 });
                try self.events.append(self.a, 'B');
            }
            return .{ .skipped = false, .json_null_fields = &.{}, .stage = stage };
        }
        fn after(raw: *anyopaque, token: *anyopaque) !void {
            const self = ptr(raw);
            const stage: *Stage = @ptrCast(@alignCast(token));
            try self.stages.append(self.a, stage);
        }
        fn incoming(raw: *anyopaque, table: TableRecord) ![]const TableRecord {
            const self = ptr(raw);
            return if (table.table_id == 1) self.metadata[1..] else &.{};
        }
        fn queue(raw: *anyopaque, token: ?*anyopaque, action: trigger.ReferentialAction) !void {
            const self = ptr(raw);
            const stage: *Stage = @ptrCast(@alignCast(token orelse return error.MissingStage));
            try std.testing.expectEqual(@as(u64, 1), stage.table);
            try std.testing.expectEqual(@as(u64, 2), action.child_table_id);
            try stage.actions.append(self.a, action);
        }
        fn begin(raw: *anyopaque, table: TableRecord, event: shape.Event, columns: []const []const u8) !void {
            const self = ptr(raw);
            try std.testing.expectEqual(@as(u64, 2), table.table_id);
            try std.testing.expectEqual(shape.Event.update, event);
            try std.testing.expectEqualStrings("id", columns[0]);
            self.child_statements += 1;
            try self.events.append(self.a, 'S');
        }
        fn end(raw: *anyopaque, _: TableRecord, _: shape.Event, _: []const []const u8) !void {
            ptr(raw).child_completed += 1;
        }
        fn drain(raw: *anyopaque) !void {
            const self = ptr(raw);
            while (self.position < self.stages.items.len) {
                const stage = self.stages.items[self.position];
                self.position += 1;
                try self.events.append(self.a, if (stage.table == 1) 'A' else 'C');
                for (stage.actions.items) |action| try action.run(action.ptr);
                if (stage.table == 1) try self.events.append(self.a, 'Z');
            }
        }
    };
    for ([_]bool{ false, true }) |with_child| {
        var region: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer region.deinit();
        const a = region.allocator();
        const metadata = [_]TableRecord{ .{ .table_id = 1, .name = "p", .schema_json = parent_schema }, .{ .table_id = 2, .name = "c", .schema_json = child_schema } };
        var fixture: Fixture = .{ .a = a, .metadata = &metadata, .p = try testCatalogEnvelope(a, 1, parent_schema), .c = try testCatalogEnvelope(a, 2, child_schema) };
        const source: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = undefined, .query = undefined } };
        const initial = [_]contract.TableCommitRequest{ .{ .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":1}" }} }, .{ .table_name = "c", .writes = &.{.{ .key = "child", .value = "{\"id\":1,\"status\":0}" }} } };
        var previous = try prepareModeInternal(std.testing.allocator, source, &metadata, initial[0..if (with_child) 2 else 1], .{}, &.{}, true, &.{}, true);
        defer previous.deinit();
        const control: RequestContext = .{ .table_triggers = .{ .ptr = &fixture, .before = Fixture.before, .after = Fixture.after, .incoming = Fixture.incoming, .queue_action = Fixture.queue, .drain = Fixture.drain, .begin_statement = Fixture.begin, .end_statement = Fixture.end } };
        var result = try prepareModeInternal(std.testing.allocator, source, &metadata, &.{.{ .table_name = "p", .writes = &.{.{ .key = "parent", .value = "{\"id\":2}" }} }}, control, &.{}, true, previous.tables, true);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), fixture.parent_rows);
        try std.testing.expectEqual(@as(usize, @intFromBool(with_child)), fixture.child_rows);
        try std.testing.expectEqual(@as(usize, 1), fixture.child_statements);
        try std.testing.expectEqual(@as(usize, 1), fixture.child_completed);
        try std.testing.expectEqualStrings(if (with_child) "PASBZC" else "PASZ", fixture.events.items);
        if (with_child) {
            const child = for (result.tables) |table| {
                if (std.mem.eql(u8, table.table_name, "c")) break table;
            } else return error.MissingChild;
            try std.testing.expectEqualStrings("{\"id\":2,\"status\":42}", child.writes[0].value);
            try std.testing.expectEqual(@as(u64, 0), child.predicates[0].expected_version);
        }
    }
}

test "SQL relation lifetime integrity preparation retains trusted lookup minter and rejects owner substitution" {
    const persistence = @import("../common/relation_persistence.zig");
    const authority = @import("../common/relation_owner_authority.zig");
    const Fixture = struct {
        fn sign(_: *anyopaque, _: Allocator, _: persistence.Owner, _: authority.Scope) ![]u8 {
            return error.UnexpectedMintBeforeRouting;
        }
    };
    var fixture: u8 = 0;
    const owner: persistence.Owner = .{ .issuer_node_id = 1, .connection_id = @splat(1), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 1, .principal_digest = @splat(4) };
    const minter: authority.Minter = .{ .ptr = &fixture, .sign_fn = Fixture.sign, .owner = owner };
    const control: RequestContext = .{ .sql_relation_owner = owner, .sql_relation_owner_minter = minter };
    const options = try authorizedLookupOptions(control, std.testing.allocator, "owned", .{ .relational_integrity_catalog = true });
    try std.testing.expect(options.relation_owner_minter.?.owner.eql(owner));
    try std.testing.expect(options.relation_owner_minter.?.ptr == minter.ptr);
    var foreign = control;
    foreign.sql_relation_owner.?.wire_epoch = @splat(8);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, authorizedLookupOptions(foreign, std.testing.allocator, "owned", .{ .relational_integrity_catalog = true }));
    var conflicting = options;
    conflicting.relation_owner_minter.?.owner.wire_epoch = @splat(9);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, authorizedLookupOptions(control, std.testing.allocator, "owned", conflicting));
    const absent = try authorizedLookupOptions(.{}, std.testing.allocator, "owned", .{ .relational_integrity_catalog = true });
    try std.testing.expect(absent.relation_owner_minter == null);
}

test "SQL generation intents private rows enforce uniqueness against the staged overlay" {
    const a = std.testing.allocator;
    const json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"id_key","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"],"additionalProperties":false}}}}
    ;
    const private = [_]TableRecord{.{ .table_id = 23, .name = "private_rows", .schema_json = json }};
    const previous = [_]contract.TableCommitRequest{.{
        .table_name = "private_rows",
        .relational_schema_version = 1,
        .writes = &.{.{ .key = "first", .value = "{\"id\":1}" }},
    }};
    var next = [_]contract.TableCommitRequest{.{
        .table_name = "private_rows",
        .relational_schema_version = 1,
        .writes = &.{.{ .key = "second", .value = "{\"id\":1}" }},
    }};
    try std.testing.expectError(error.UniqueConstraintViolation, preparePrivateSessionStatement(a, &private, &previous, &next, .{}, &.{}));
    next[0].deletes = &.{"first"};
    var result = try preparePrivateSessionStatement(a, &private, &previous, &next, .{}, &.{});
    defer result.deinit();
    try std.testing.expectEqualStrings("second", result.tables[0].writes[0].key);
    next[0].table_name = "published";
    try std.testing.expectError(error.TableNotFound, preparePrivateSessionStatement(a, &private, &previous, &next, .{}, &.{}));

    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const temporary = scratch.allocator();
    var writes: [129]types.TransactionWrite = undefined;
    for (&writes, 0..) |*write, i| write.* = .{
        .key = try std.fmt.allocPrint(temporary, "row-{d}", .{i}),
        .value = try std.fmt.allocPrint(temporary, "{{\"id\":{d}}}", .{i + 2}),
    };
    next[0] = .{ .table_name = "private_rows", .relational_schema_version = 1, .writes = &writes };
    var batch = try preparePrivateSessionStatement(a, &private, &previous, &next, .{}, &.{});
    defer batch.deinit();
    try std.testing.expectEqual(writes.len, batch.tables[0].writes.len);
    try validatePrivateCommit(a, &private, &next, .{});
    writes[writes.len - 1].value = writes[0].value;
    try std.testing.expectError(error.UniqueConstraintViolation, preparePrivateSessionStatement(a, &private, &previous, &next, .{}, &.{}));
    try std.testing.expectError(error.UniqueConstraintViolation, validatePrivateCommit(a, &private, &next, .{}));
}

test "distributed txn integrity producer rejects mixed origins before metadata reads" {
    try std.testing.expectError(error.SourceTransactionIdentityConflict, prepare(std.testing.allocator, undefined, &.{}, &.{ .{ .table_name = "p", .source_producer = .ordinary }, .{ .table_name = "c", .source_producer = .legacy_cdc } }));
    try std.testing.expectError(error.InvalidSourceAdmission, prepare(std.testing.allocator, undefined, &.{}, &.{.{ .table_name = "p", .source_producer = .scoped_source }}));
}
