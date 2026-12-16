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

const std = @import("std");
const table_manager = @import("table_manager.zig");

const status_heartbeat_refresh_ms: u64 = 30 * std.time.ms_per_s;

test "store observer schema reader capabilities bind to process incarnation and survive owned admission" {
    const alloc = std.testing.allocator;
    const prior: table_manager.StoreRecord = .{ .store_id = 1, .node_id = 2, .reporter_incarnation = 7, .status_generation = 1 };
    const report: table_manager.StoreStatusReport = .{ .store_id = 1, .reporter_incarnation = 7, .status_generation = 2, .schema_reader = table_manager.SchemaReaderCapabilities.current };
    const accepted = (try admitObservation(alloc, prior, report, true)).?;
    defer table_manager.freeStore(alloc, accepted);
    try std.testing.expectEqualDeep(table_manager.SchemaReaderCapabilities.current, accepted.schema_reader);
    const clone = try table_manager.cloneStore(alloc, accepted);
    defer table_manager.freeStore(alloc, clone);
    try std.testing.expectEqualDeep(accepted.schema_reader, clone.schema_reader);
    var stale = report;
    stale.reporter_incarnation = 6;
    try std.testing.expect((try admitObservation(alloc, accepted, stale, true)) == null);
    stale = report;
    stale.status_generation = 1;
    try std.testing.expect((try admitObservation(alloc, accepted, stale, true)) == null);
    var downgraded = report;
    downgraded.schema_reader = .{};
    try std.testing.expect(!reportsDurablyEqual(report, downgraded));
    const changed = (try admitObservation(alloc, accepted, downgraded, true)).?;
    defer table_manager.freeStore(alloc, changed);
    try std.testing.expect(!changed.schema_reader.known());
    // Recording a downgrade is not permission to use it for placement.
    var invalid = report;
    invalid.schema_reader.encoding_ceiling = 0;
    try std.testing.expectError(error.InvalidStoreReporterFence, admitObservation(alloc, accepted, invalid, true));
}

test "store observer schema reader JSON omits unknown legacy capability and preserves independent ceilings" {
    const alloc = std.testing.allocator;
    const legacy: table_manager.StoreStatusReport = .{ .store_id = 1 };
    const legacy_json = try std.json.Stringify.valueAlloc(alloc, legacy, .{});
    defer alloc.free(legacy_json);
    try std.testing.expect(std.mem.indexOf(u8, legacy_json, "schema_reader") == null);
    var report = legacy;
    report.reporter_incarnation = 7;
    report.schema_reader = .{ .semantic_ceiling = 30, .encoding_ceiling = 31 };
    const json = try std.json.Stringify.valueAlloc(alloc, report, .{});
    defer alloc.free(json);
    var parsed = try std.json.parseFromSlice(table_manager.StoreStatusReport, alloc, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(report.schema_reader, parsed.value.schema_reader);
    const record: table_manager.StoreRecord = .{ .store_id = 1, .node_id = 2 };
    const record_json = try std.json.Stringify.valueAlloc(alloc, record, .{});
    defer alloc.free(record_json);
    try std.testing.expect(std.mem.indexOf(u8, record_json, "schema_reader") == null);
}
const runtime_status_heartbeat_refresh_ns: u64 = 30 * std.time.ns_per_s;

pub const StoreObservation = table_manager.StoreStatusReport;
pub const PlacementStatusTag = enum {
    preferred,
    constrained,
    overloaded,
    excluded,
};

pub const PlacementStatus = struct {
    tag: PlacementStatusTag,
    priority: u8,
    retain_current: bool,
};

pub fn applyObservation(
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
) table_manager.StoreRecord {
    var updated = existing;
    if (existing.reporter_incarnation != 0 and
        observation.reporter_incarnation == existing.reporter_incarnation)
    {
        updated.status_generation = observation.status_generation;
        updated.artifact_sources_protocol_version = observation.artifact_sources_protocol_version;
        updated.dense_native_storage_protocol_version = observation.dense_native_storage_protocol_version;
        updated.relational_topology_protocol_version = observation.relational_topology_protocol_version;
        updated.schema_reader = observation.schema_reader;
    }
    updated.live = observation.live;
    updated.health_class = observation.health_class;
    updated.capacity_bytes = observation.capacity_bytes;
    updated.available_bytes = observation.available_bytes;
    updated.lease_pressure = observation.lease_pressure;
    updated.read_load = observation.read_load;
    updated.write_load = observation.write_load;
    updated.active_backfills = observation.active_backfills;
    updated.backfill_progress_millis = observation.backfill_progress_millis;
    updated.group_statuses = observation.group_statuses;
    updated.runtime_statuses = observation.runtime_statuses;
    return updated;
}

pub fn applyObservations(
    records: []table_manager.StoreRecord,
    observations: []const StoreObservation,
) !usize {
    var applied: usize = 0;
    for (observations) |observation| {
        const index = findStoreIndex(records, observation.store_id) orelse return error.UnknownStore;
        records[index] = applyObservation(records[index], observation);
        applied += 1;
    }
    return applied;
}

pub fn applyObservationsOwned(
    alloc: std.mem.Allocator,
    records: []table_manager.StoreRecord,
    observations: []const StoreObservation,
) !usize {
    return try applyObservationsOwnedWithRepairStatus(alloc, records, observations, true);
}

pub fn applyObservationsOwnedWithRepairStatus(
    alloc: std.mem.Allocator,
    records: []table_manager.StoreRecord,
    observations: []const StoreObservation,
    include_repair_status: bool,
) !usize {
    var applied: usize = 0;
    for (observations) |observation| {
        const index = findStoreIndex(records, observation.store_id) orelse return error.UnknownStore;
        if (!try observationChangesRecordWithRepairStatus(alloc, records[index], observation, include_repair_status)) {
            applied += 1;
            continue;
        }
        const next_health_class = try alloc.dupe(u8, observation.health_class);
        errdefer alloc.free(next_health_class);
        const next_group_statuses = try table_manager.cloneGroupStatuses(alloc, observation.group_statuses);
        errdefer table_manager.freeGroupStatuses(alloc, next_group_statuses);
        const next_runtime_statuses = try table_manager.cloneRuntimeGroupStatusReports(alloc, observation.runtime_statuses);
        errdefer table_manager.freeRuntimeGroupStatusReports(alloc, next_runtime_statuses);
        stripVolatileEmbeddingActivity(next_runtime_statuses);
        if (!include_repair_status) {
            try preserveCommittedRuntimeRepairStatus(alloc, records[index].runtime_statuses, next_runtime_statuses);
        }
        var replacement = applyObservation(records[index], observation);
        replacement.health_class = next_health_class;
        replacement.group_statuses = next_group_statuses;
        replacement.runtime_statuses = next_runtime_statuses;
        alloc.free(records[index].health_class);
        table_manager.freeGroupStatuses(alloc, records[index].group_statuses);
        table_manager.freeRuntimeGroupStatusReports(alloc, records[index].runtime_statuses);
        records[index] = replacement;
        applied += 1;
    }
    return applied;
}

/// Admission borrows the pinned prior record and owns only an accepted
/// replacement. Comparison and reporter fencing happen exactly once.
pub fn admitObservation(alloc: std.mem.Allocator, prior: table_manager.StoreRecord, observation: StoreObservation, include_repair_status: bool) !?table_manager.StoreRecord {
    var lookup: ?RepairLookup = null;
    defer if (lookup) |*value| value.deinit(alloc);
    if (!try observationChangesRecordWithLookup(alloc, prior, observation, include_repair_status, &lookup)) return null;
    const replacement = try table_manager.cloneStore(alloc, applyObservation(prior, observation));
    errdefer table_manager.freeStore(alloc, replacement);
    stripVolatileEmbeddingActivity(@constCast(replacement.runtime_statuses));
    if (!include_repair_status) {
        if (lookup == null) lookup = try RepairLookup.init(alloc, prior.runtime_statuses);
        preserveCommittedRuntimeRepairStatusWithLookup(&lookup.?, @constCast(replacement.runtime_statuses));
    }
    return replacement;
}

/// A capability probe that is pending or temporarily unavailable must not turn
/// an ordinary heartbeat into deletion of repair facts that were already
/// committed with the newer codec. New repair facts remain suppressed until
/// activation, while facts for a different index incarnation fail closed.
fn preserveCommittedRuntimeRepairStatus(
    alloc: std.mem.Allocator,
    existing: []const table_manager.RuntimeGroupStatusReport,
    next: []table_manager.RuntimeGroupStatusReport,
) !void {
    var lookup = try RepairLookup.init(alloc, existing);
    defer lookup.deinit(alloc);
    preserveCommittedRuntimeRepairStatusWithLookup(&lookup, next);
}

fn preserveCommittedRuntimeRepairStatusWithLookup(lookup: *const RepairLookup, next: []table_manager.RuntimeGroupStatusReport) void {
    for (next) |*next_runtime| {
        const prior_runtime = lookup.group(next_runtime.*);
        for (next_runtime.indexes) |*next_index| {
            next_index.lifecycle_work_class = .none;
            next_index.repair_status = null;
            next_index.repair_active_generation_serviceable = false;
            const prior = prior_runtime orelse continue;
            const prior_index = lookup.index(prior, next_index.*) orelse continue;
            next_index.lifecycle_work_class = prior_index.lifecycle_work_class;
            next_index.repair_status = prior_index.repair_status;
            next_index.repair_active_generation_serviceable =
                prior_index.repair_status != null and prior_index.repair_active_generation_serviceable;
        }
    }
}

const RepairLookup = struct {
    const Group = struct { table: u64, group: u64, store: u64, node: u64 };
    const Index = struct {
        group: Group,
        name: []const u8,
        kind: []const u8,
        generation: u64,
        config_hash: u64,
        const Context = struct {
            pub fn hash(_: @This(), key: Index) u64 {
                var h = std.hash.Wyhash.init(0);
                std.hash.autoHashStrat(&h, key, .Deep);
                return h.final();
            }
            pub fn eql(_: @This(), a: Index, b: Index) bool {
                return std.meta.eql(a.group, b.group) and std.mem.eql(u8, a.name, b.name) and std.mem.eql(u8, a.kind, b.kind) and a.generation == b.generation and a.config_hash == b.config_hash;
            }
        };
    };
    groups: std.AutoHashMapUnmanaged(Group, *const table_manager.RuntimeGroupStatusReport) = .empty,
    exact: std.HashMapUnmanaged(Index, *const table_manager.RuntimeIndexStatusReport, Index.Context, 80) = .empty,
    names: std.HashMapUnmanaged(Index, *const table_manager.RuntimeIndexStatusReport, Index.Context, 80) = .empty,
    fn groupKey(r: table_manager.RuntimeGroupStatusReport) Group {
        return .{ .table = r.table_id, .group = r.group_id, .store = r.store_id, .node = r.node_id };
    }
    fn indexKey(r: table_manager.RuntimeGroupStatusReport, i: table_manager.RuntimeIndexStatusReport) Index {
        return .{ .group = groupKey(r), .name = i.name, .kind = i.kind, .generation = i.coverage_generation, .config_hash = i.coverage_config_hash };
    }
    fn nameKey(r: table_manager.RuntimeGroupStatusReport, name: []const u8) Index {
        return .{ .group = groupKey(r), .name = name, .kind = "", .generation = 0, .config_hash = 0 };
    }
    fn init(alloc: std.mem.Allocator, records: []const table_manager.RuntimeGroupStatusReport) !RepairLookup {
        var out: RepairLookup = .{};
        errdefer out.deinit(alloc);
        for (records) |*record| {
            const group_entry = try out.groups.getOrPut(alloc, groupKey(record.*));
            // Match existing first-observation lookup semantics; duplicates
            // remain in the reports for reconciliation's ambiguity checks.
            if (group_entry.found_existing) continue;
            group_entry.value_ptr.* = record;
            for (record.indexes) |*index_record| {
                const exact = try out.exact.getOrPut(alloc, indexKey(record.*, index_record.*));
                if (!exact.found_existing) exact.value_ptr.* = index_record;
                const name_entry = try out.names.getOrPut(alloc, nameKey(record.*, index_record.name));
                if (!name_entry.found_existing) name_entry.value_ptr.* = index_record;
            }
        }
        return out;
    }
    pub fn deinit(self: *RepairLookup, alloc: std.mem.Allocator) void {
        self.groups.deinit(alloc);
        self.exact.deinit(alloc);
        self.names.deinit(alloc);
    }
    fn group(self: *const RepairLookup, target: table_manager.RuntimeGroupStatusReport) ?table_manager.RuntimeGroupStatusReport {
        return if (self.groups.get(groupKey(target))) |record| record.* else null;
    }
    fn index(self: *const RepairLookup, runtime: table_manager.RuntimeGroupStatusReport, target: table_manager.RuntimeIndexStatusReport) ?table_manager.RuntimeIndexStatusReport {
        return if (self.exact.get(indexKey(runtime, target))) |record| record.* else null;
    }
    fn named(self: *const RepairLookup, runtime: table_manager.RuntimeGroupStatusReport, name: []const u8) ?table_manager.RuntimeIndexStatusReport {
        return if (self.names.get(nameKey(runtime, name))) |record| record.* else null;
    }
};

fn hasRepairFacts(records: []const table_manager.RuntimeGroupStatusReport) bool {
    for (records) |record| for (record.indexes) |index| if (index.repair_status != null) return true;
    return false;
}

pub fn findStoreIndex(records: []const table_manager.StoreRecord, store_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.store_id == store_id) return i;
    }
    return null;
}

pub fn observationChangesRecord(
    alloc: std.mem.Allocator,
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
) !bool {
    return try observationChangesRecordWithRepairStatus(alloc, existing, observation, true);
}

/// Runtime references retain the exact inventory and duplicate multiplicity
/// established by a full report. Live Raft facts may change within that fence.
pub fn validateHeartbeatInventory(alloc: std.mem.Allocator, prior: []const table_manager.GroupStatusReport, next: []const table_manager.GroupStatusReport) !void {
    if (prior.len != next.len) return error.StoreReportBaseMismatch;
    var counts: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer counts.deinit(alloc);
    for (prior) |group| {
        const entry = try counts.getOrPut(alloc, group.group_id);
        if (!entry.found_existing) entry.value_ptr.* = 0;
        entry.value_ptr.* += 1;
    }
    for (next) |group| {
        const count = counts.getPtr(group.group_id) orelse return error.StoreReportBaseMismatch;
        if (count.* == 0) return error.StoreReportBaseMismatch;
        count.* -= 1;
    }
}

pub fn observationChangesRecordWithRepairStatus(
    alloc: std.mem.Allocator,
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
    include_repair_status: bool,
) !bool {
    var prior: ?RepairLookup = null;
    defer if (prior) |*lookup| lookup.deinit(alloc);
    return observationChangesRecordWithLookup(alloc, existing, observation, include_repair_status, &prior);
}

fn observationChangesRecordWithLookup(
    alloc: std.mem.Allocator,
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
    include_repair_status: bool,
    retained_prior: *?RepairLookup,
) !bool {
    if (!observation.schema_reader.validForReporter(observation.reporter_incarnation)) return error.InvalidStoreReporterFence;
    if (existing.reporter_incarnation != 0 and (observation.reporter_incarnation != existing.reporter_incarnation or observation.status_generation < existing.status_generation)) return false;
    const same_runtime = existing.runtime_statuses.ptr == observation.runtime_statuses.ptr and existing.runtime_statuses.len == observation.runtime_statuses.len;
    const repair_checks = !same_runtime and (hasRepairFacts(existing.runtime_statuses) or hasRepairFacts(observation.runtime_statuses));
    if (repair_checks and retained_prior.* == null) retained_prior.* = try RepairLookup.init(alloc, existing.runtime_statuses);
    const empty: RepairLookup = .{};
    const prior = if (retained_prior.*) |*lookup| lookup else &empty;
    var next = if (repair_checks) try RepairLookup.init(alloc, observation.runtime_statuses) else RepairLookup{};
    defer next.deinit(alloc);
    const repair_facts_equal = !include_repair_status or !repair_checks or
        (runtimeRepairFactsContained(existing.runtime_statuses, &next) and runtimeRepairFactsContained(observation.runtime_statuses, prior));
    // Once registration establishes an incarnation, reports from a prior
    // process can never mutate the store projection. Generations order full
    // snapshots within the active process; equal generations remain useful
    // for cheap heartbeats that overlay live Raft facts.
    if (existing.reporter_incarnation != 0) {
        if (observation.reporter_incarnation != existing.reporter_incarnation) return false;
        if (observation.status_generation < existing.status_generation) return false;
        if (include_repair_status and
            observation.status_generation == existing.status_generation and
            !repair_facts_equal) return false;
    } else if (!repair_facts_equal and
        !legacyRepairTransitionCausallySupersedes(existing.runtime_statuses, &next))
    {
        return false;
    }

    // Until the current profile is activated, absence or an incomplete replacement
    // identity is not authoritative for an already-committed repair identity.
    // A legacy or transient heartbeat can omit an index (or its whole runtime
    // group), and replacing the owned snapshot in that case would erase the
    // only admission-safety fact. Treat the heartbeat as unchanged so callers
    // neither replace the projection nor propose the deletion. A same-name
    // index with a complete new materialization identity remains authoritative.
    if (repair_checks and observationLacksAuthoritativeCommittedRepairIdentity(existing, observation, &next)) return false;

    return existing.live != observation.live or
        !std.mem.eql(u8, existing.health_class, observation.health_class) or
        (existing.reporter_incarnation != 0 and
            existing.status_generation != observation.status_generation) or
        existing.artifact_sources_protocol_version != observation.artifact_sources_protocol_version or
        existing.dense_native_storage_protocol_version != observation.dense_native_storage_protocol_version or
        existing.relational_topology_protocol_version != observation.relational_topology_protocol_version or
        !std.meta.eql(existing.schema_reader, observation.schema_reader) or
        existing.capacity_bytes != observation.capacity_bytes or
        existing.available_bytes != observation.available_bytes or
        existing.lease_pressure != observation.lease_pressure or
        existing.read_load != observation.read_load or
        existing.write_load != observation.write_load or
        existing.active_backfills != observation.active_backfills or
        existing.backfill_progress_millis != observation.backfill_progress_millis or
        !groupStatusesEqual(existing.group_statuses, observation.group_statuses) or
        (!same_runtime and !runtimeStatusesEqual(existing.runtime_statuses, observation.runtime_statuses, include_repair_status));
}

fn observationLacksAuthoritativeCommittedRepairIdentity(
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
    next: *const RepairLookup,
) bool {
    for (existing.runtime_statuses) |prior_runtime| {
        var has_committed_repair = false;
        for (prior_runtime.indexes) |prior_index| {
            if (prior_index.repair_status != null) {
                has_committed_repair = true;
                break;
            }
        }
        // Activation may be unknown because another store has a repair fact;
        // keep the common repair-free store path linear in its own index count.
        if (!has_committed_repair) continue;

        const next_runtime = next.group(prior_runtime) orelse {
            if (!storeObservationCausallySupersedes(existing, observation, null, null)) return true;
            continue;
        };
        for (prior_runtime.indexes) |prior_index| {
            if (prior_index.repair_status == null) continue;
            const next_index = next.named(prior_runtime, prior_index.name) orelse {
                if (!storeObservationCausallySupersedes(existing, observation, prior_runtime, next_runtime)) return true;
                continue;
            };
            // A kind change is only an explicit catalog replacement once the
            // producer supplies a complete identity. Legacy reports may omit
            // kind entirely, and startup/degraded snapshots deliberately
            // publish unknown identities; neither may gain deletion authority
            // from values that happen not to match the committed incarnation.
            const same_materialization = std.mem.eql(u8, prior_index.kind, next_index.kind) and
                prior_index.coverage_generation == next_index.coverage_generation and
                prior_index.coverage_config_hash == next_index.coverage_config_hash;
            if (!same_materialization and
                (!next_index.coverage_identity_ready or
                    !storeObservationCausallySupersedes(existing, observation, prior_runtime, next_runtime))) return true;
        }
    }
    return false;
}

fn storeObservationCausallySupersedes(
    existing: table_manager.StoreRecord,
    observation: StoreObservation,
    prior_runtime: ?table_manager.RuntimeGroupStatusReport,
    next_runtime: ?table_manager.RuntimeGroupStatusReport,
) bool {
    if (existing.reporter_incarnation != 0) {
        return observation.reporter_incarnation == existing.reporter_incarnation and
            observation.status_generation > existing.status_generation;
    }
    // Legacy rolling-upgrade reporters have no process authority. Retain the
    // conservative realtime fallback only when both corresponding runtime
    // observations exist; absence can never prove a deletion.
    const prior = prior_runtime orelse return false;
    const next = next_runtime orelse return false;
    return prior.updated_at_ns != 0 and next.updated_at_ns > prior.updated_at_ns;
}

fn runtimeRepairFactsContained(
    expected: []const table_manager.RuntimeGroupStatusReport,
    actual: *const RepairLookup,
) bool {
    for (expected) |expected_runtime| {
        for (expected_runtime.indexes) |expected_index| {
            const expected_status = expected_index.repair_status orelse continue;
            const actual_index = actual.index(expected_runtime, expected_index) orelse return false;
            if (actual_index.repair_status != expected_status or
                actual_index.repair_active_generation_serviceable !=
                    expected_index.repair_active_generation_serviceable) return false;
        }
    }
    return true;
}

fn runtimeRepairFactsForGroupContained(
    expected: table_manager.RuntimeGroupStatusReport,
    actual: *const RepairLookup,
) bool {
    for (expected.indexes) |expected_index| {
        const expected_status = expected_index.repair_status orelse continue;
        const actual_index = actual.index(expected, expected_index) orelse return false;
        if (actual_index.repair_status != expected_status or
            actual_index.repair_active_generation_serviceable !=
                expected_index.repair_active_generation_serviceable) return false;
    }
    return true;
}

fn legacyRepairTransitionCausallySupersedes(
    existing: []const table_manager.RuntimeGroupStatusReport,
    observation: *const RepairLookup,
) bool {
    for (existing) |prior_runtime| {
        const next_runtime = observation.group(prior_runtime) orelse {
            for (prior_runtime.indexes) |index| if (index.repair_status != null) return false;
            continue;
        };
        // Publishing an additional repair fact cannot erase or rewrite any
        // committed admission-safety fact, so legacy reporters do not need a
        // timestamp proof for that monotonic transition. Removal or mutation
        // still requires a causally newer complete observation below.
        if (runtimeRepairFactsForGroupContained(prior_runtime, observation)) continue;
        if (prior_runtime.updated_at_ns == 0 or
            next_runtime.updated_at_ns <= prior_runtime.updated_at_ns) return false;
    }
    // A genuinely new runtime group has no committed predecessor to protect;
    // monotonic publications on matching groups were accepted above.
    return true;
}

fn groupStatusesEqual(
    lhs: []const table_manager.GroupStatusReport,
    rhs: []const table_manager.GroupStatusReport,
) bool {
    if (lhs.len != rhs.len) return false;
    for (lhs, rhs) |left, right| {
        if (!groupStatusEqual(left, right)) return false;
    }
    return true;
}

pub fn groupStatusEqual(
    lhs: table_manager.GroupStatusReport,
    rhs: table_manager.GroupStatusReport,
) bool {
    return lhs.group_id == rhs.group_id and
        lhs.relocation_generation == rhs.relocation_generation and
        lhs.raft_applied_index == rhs.raft_applied_index and
        lhs.raft_term == rhs.raft_term and
        lhs.raft_membership_index == rhs.raft_membership_index and
        lhs.doc_count == rhs.doc_count and
        lhs.disk_bytes == rhs.disk_bytes and
        lhs.disk_bytes_known == rhs.disk_bytes_known and
        lhs.empty == rhs.empty and
        lhs.created_at_millis == rhs.created_at_millis and
        timestampMillisCoalesced(lhs.updated_at_millis, rhs.updated_at_millis) and
        lhs.observed_reallocation_request_id == rhs.observed_reallocation_request_id and
        lhs.local_leader == rhs.local_leader and
        lhs.local_voter == rhs.local_voter and
        lhs.voter_count == rhs.voter_count and
        lhs.voter_set_known == rhs.voter_set_known and
        std.mem.eql(u8, &lhs.voter_set_fingerprint, &rhs.voter_set_fingerprint) and
        lhs.joint_consensus == rhs.joint_consensus and
        lhs.transition_pending == rhs.transition_pending and
        lhs.replay_required == rhs.replay_required and
        lhs.replay_caught_up == rhs.replay_caught_up and
        lhs.cutover_ready == rhs.cutover_ready and
        lhs.reads_ready_after_cutover == rhs.reads_ready_after_cutover;
}

fn runtimeStatusesEqual(
    lhs: []const table_manager.RuntimeGroupStatusReport,
    rhs: []const table_manager.RuntimeGroupStatusReport,
    include_repair_status: bool,
) bool {
    if (lhs.len != rhs.len) return false;
    for (lhs, rhs) |left, right| {
        if (!runtimeStatusEqual(left, right, include_repair_status)) return false;
    }
    return true;
}

/// Compare the durable projection carried by two reports. Volatile embedding
/// activity, its protocol version, and the report generation itself are
/// intentionally excluded; callers use this result to decide whether a new
/// durable generation is warranted.
pub fn reportsDurablyEqual(
    lhs: table_manager.StoreStatusReport,
    rhs: table_manager.StoreStatusReport,
) bool {
    return lhs.store_id == rhs.store_id and
        lhs.reporter_incarnation == rhs.reporter_incarnation and
        lhs.artifact_sources_protocol_version == rhs.artifact_sources_protocol_version and
        lhs.dense_native_storage_protocol_version == rhs.dense_native_storage_protocol_version and
        lhs.relational_topology_protocol_version == rhs.relational_topology_protocol_version and
        std.meta.eql(lhs.schema_reader, rhs.schema_reader) and
        lhs.live == rhs.live and
        std.mem.eql(u8, lhs.health_class, rhs.health_class) and
        lhs.capacity_bytes == rhs.capacity_bytes and
        lhs.available_bytes == rhs.available_bytes and
        lhs.lease_pressure == rhs.lease_pressure and
        lhs.read_load == rhs.read_load and
        lhs.write_load == rhs.write_load and
        lhs.active_backfills == rhs.active_backfills and
        lhs.backfill_progress_millis == rhs.backfill_progress_millis and
        groupStatusesEqual(lhs.group_statuses, rhs.group_statuses) and
        runtimeStatusesEqual(lhs.runtime_statuses, rhs.runtime_statuses, true);
}

test "store observer durable projection includes schema epochs and source authority cuts" {
    const a = std.testing.allocator;
    const before: table_manager.RuntimeGroupStatusReport = .{ .schema_epoch = 1 };
    var after = before;
    try std.testing.expect(runtimeStatusEqual(before, after, true));
    after.schema_epoch = 2;
    try std.testing.expect(!runtimeStatusEqual(before, after, true));
    after = before;
    after.source_authority = .{ .kind = .native, .namespace = @splat(1), .sequence = 7 };
    try std.testing.expect(!runtimeStatusEqual(before, after, true));
    var cloned = try table_manager.cloneRuntimeGroupStatusReport(a, after);
    defer table_manager.freeRuntimeGroupStatusReport(a, cloned);
    try std.testing.expect(runtimeStatusEqual(after, cloned, true));
    cloned.source_authority.?.sequence += 1;
    try std.testing.expect(!runtimeStatusEqual(after, cloned, true));
    var changed = after;
    changed.source_authority.?.kind = .raft;
    try std.testing.expect(!runtimeStatusEqual(after, changed, true));
}

pub fn runtimeStatusEqual(
    lhs: table_manager.RuntimeGroupStatusReport,
    rhs: table_manager.RuntimeGroupStatusReport,
    include_repair_status: bool,
) bool {
    if (lhs.table_id != rhs.table_id or
        !std.mem.eql(u8, lhs.table_name, rhs.table_name) or
        lhs.group_id != rhs.group_id or
        lhs.store_id != rhs.store_id or
        lhs.node_id != rhs.node_id or
        !timestampNanosCoalesced(lhs.updated_at_ns, rhs.updated_at_ns) or
        !std.mem.eql(u8, lhs.source, rhs.source) or
        !std.mem.eql(u8, lhs.freshness, rhs.freshness) or
        lhs.topology_generation != rhs.topology_generation or
        lhs.lsm_root_generation != rhs.lsm_root_generation or
        lhs.status_generation != rhs.status_generation or
        lhs.target_observation_revision != rhs.target_observation_revision or
        lhs.target_observation_complete != rhs.target_observation_complete or
        lhs.schema_epoch != rhs.schema_epoch or
        !std.meta.eql(lhs.source_authority, rhs.source_authority) or
        lhs.doc_count != rhs.doc_count or
        lhs.disk_bytes != rhs.disk_bytes or
        lhs.disk_bytes_known != rhs.disk_bytes_known or
        lhs.created_at_millis != rhs.created_at_millis or
        lhs.index_count != rhs.index_count or
        !runtimeEnrichmentStatusEqual(lhs.enrichment, rhs.enrichment) or
        lhs.async_indexing_active != rhs.async_indexing_active or
        lhs.async_startup_active != rhs.async_startup_active or
        lhs.async_dense_catch_up_active != rhs.async_dense_catch_up_active or
        lhs.async_bulk_coalescing_active != rhs.async_bulk_coalescing_active or
        lhs.indexes.len != rhs.indexes.len)
    {
        return false;
    }
    for (lhs.indexes, rhs.indexes) |left, right| {
        if (!std.mem.eql(u8, left.name, right.name) or
            !std.mem.eql(u8, left.kind, right.kind) or
            !optionalStringsEqual(left.load_error, right.load_error) or
            left.doc_count != right.doc_count or
            left.term_count != right.term_count or
            left.edge_count != right.edge_count or
            !std.meta.eql(left.graph_relation_drops, right.graph_relation_drops) or
            left.node_count != right.node_count or
            left.root_node != right.root_node or
            left.publication_target_count != right.publication_target_count or
            left.publication_target_ready != right.publication_target_ready or
            left.serving_snapshot_ready != right.serving_snapshot_ready or
            left.coverage_produced_count != right.coverage_produced_count or
            left.coverage_skipped_count != right.coverage_skipped_count or
            left.coverage_terminal_failed_count != right.coverage_terminal_failed_count or
            left.coverage_generation != right.coverage_generation or
            left.coverage_config_hash != right.coverage_config_hash or
            left.coverage_identity_ready != right.coverage_identity_ready or
            left.coverage_summary_ready != right.coverage_summary_ready or
            left.backfill_active != right.backfill_active or
            left.backfill_progress_millis != right.backfill_progress_millis or
            left.replay_applied_sequence != right.replay_applied_sequence or
            left.replay_target_sequence != right.replay_target_sequence or
            left.capacity_blocked != right.capacity_blocked or
            left.floor_shortfall_bytes != right.floor_shortfall_bytes or
            left.replay_catch_up_required != right.replay_catch_up_required or
            left.dense_vector_projection_pending != right.dense_vector_projection_pending or
            left.dense_native_storage_phase != right.dense_native_storage_phase or
            !runtimeIndexSourceReplayEqual(left.source_replay, right.source_replay) or
            (include_repair_status and (left.lifecycle_work_class != right.lifecycle_work_class or
                left.repair_status != right.repair_status or
                left.repair_active_generation_serviceable != right.repair_active_generation_serviceable)))
        {
            return false;
        }
    }
    return true;
}

fn stripVolatileEmbeddingActivity(statuses: []table_manager.RuntimeGroupStatusReport) void {
    for (statuses) |*status| {
        for (status.indexes) |*index| {
            index.embedding_activity_observed = false;
            index.embedding_activity = .{};
        }
    }
}

fn runtimeIndexSourceReplayEqual(
    lhs: []const table_manager.RuntimeIndexSourceReplayStatusReport,
    rhs: []const table_manager.RuntimeIndexSourceReplayStatusReport,
) bool {
    if (lhs.len != rhs.len) return false;
    for (lhs, rhs) |left, right| {
        if (!std.mem.eql(u8, left.artifact_name, right.artifact_name) or
            left.published_sequence != right.published_sequence or
            left.target_sequence != right.target_sequence or
            left.failed != right.failed or
            left.producer_complete != right.producer_complete) return false;
    }
    return true;
}

fn optionalStringsEqual(lhs: ?[]const u8, rhs: ?[]const u8) bool {
    if (lhs == null or rhs == null) return lhs == null and rhs == null;
    return std.mem.eql(u8, lhs.?, rhs.?);
}

fn runtimeEnrichmentStatusEqual(
    lhs: table_manager.RuntimeEnrichmentStatusReport,
    rhs: table_manager.RuntimeEnrichmentStatusReport,
) bool {
    inline for (comptime std.meta.fieldNames(table_manager.RuntimeEnrichmentStatusReport)) |reflected_name| {
        if (comptime std.mem.eql(u8, reflected_name, "projection_checkpoint_status") or
            std.mem.eql(u8, reflected_name, "stall_reason") or
            std.mem.eql(u8, reflected_name, "active_phase") or
            std.mem.eql(u8, reflected_name, "active_model") or
            std.mem.eql(u8, reflected_name, "active_backend"))
        {
            if (!std.mem.eql(u8, @field(lhs, reflected_name), @field(rhs, reflected_name))) return false;
        } else if (!std.meta.eql(@field(lhs, reflected_name), @field(rhs, reflected_name))) {
            return false;
        }
    }
    return true;
}

fn timestampMillisCoalesced(lhs: u64, rhs: u64) bool {
    const delta = if (lhs > rhs) lhs - rhs else rhs - lhs;
    return delta < status_heartbeat_refresh_ms;
}

fn timestampNanosCoalesced(lhs: u64, rhs: u64) bool {
    const delta = if (lhs > rhs) lhs - rhs else rhs - lhs;
    return delta < runtime_status_heartbeat_refresh_ns;
}

pub fn classifyStore(record: table_manager.StoreRecord) PlacementStatus {
    if (record.drain_requested) return .{ .tag = .excluded, .priority = 255, .retain_current = false };
    if (!record.live) return .{ .tag = .excluded, .priority = 255, .retain_current = false };
    if (std.mem.eql(u8, record.health_class, "draining")) return .{ .tag = .excluded, .priority = 255, .retain_current = false };
    if (record.available_bytes == 0 and record.capacity_bytes > 0) return .{ .tag = .excluded, .priority = 255, .retain_current = false };
    if (std.mem.eql(u8, record.health_class, "degraded")) {
        return .{ .tag = .constrained, .priority = 1, .retain_current = true };
    }

    const pressure = combinedPressure(record.lease_pressure, record.read_load, record.write_load);
    if (pressure >= overloadPressureThreshold()) {
        return .{ .tag = .overloaded, .priority = 2, .retain_current = false };
    }
    if (pressure >= constrainedPressureThreshold()) {
        return .{ .tag = .constrained, .priority = 1, .retain_current = true };
    }
    return .{ .tag = .preferred, .priority = 0, .retain_current = true };
}

pub fn combinedPressure(lease_pressure: u32, read_load: u32, write_load: u32) u64 {
    return @as(u64, lease_pressure) * 4 + @as(u64, read_load) + @as(u64, write_load) * 2;
}

pub fn constrainedPressureThreshold() u64 {
    return 280;
}

pub fn overloadPressureThreshold() u64 {
    return 600;
}

test "store observer applies a single observation without losing placement attributes" {
    const existing: table_manager.StoreRecord = .{
        .store_id = 11,
        .node_id = 1,
        .role = "data",
        .health_class = "healthy",
        .failure_domain = "rack-a",
        .live = true,
        .drain_requested = true,
        .capacity_bytes = 1024,
        .available_bytes = 800,
        .lease_pressure = 15,
        .read_load = 20,
        .write_load = 10,
        .active_backfills = 0,
        .backfill_progress_millis = 1000,
    };

    const updated = applyObservation(existing, .{
        .store_id = 11,
        .live = false,
        .health_class = "degraded",
        .capacity_bytes = 2048,
        .available_bytes = 0,
        .lease_pressure = 90,
        .read_load = 200,
        .write_load = 120,
        .active_backfills = 2,
        .backfill_progress_millis = 375,
    });

    try std.testing.expectEqual(@as(u64, 11), updated.store_id);
    try std.testing.expectEqual(@as(u64, 1), updated.node_id);
    try std.testing.expect(std.mem.eql(u8, updated.role, "data"));
    try std.testing.expect(std.mem.eql(u8, updated.failure_domain, "rack-a"));
    try std.testing.expectEqual(false, updated.live);
    try std.testing.expect(updated.drain_requested);
    try std.testing.expect(std.mem.eql(u8, updated.health_class, "degraded"));
    try std.testing.expectEqual(@as(u64, 2048), updated.capacity_bytes);
    try std.testing.expectEqual(@as(u64, 0), updated.available_bytes);
    try std.testing.expectEqual(@as(u32, 90), updated.lease_pressure);
    try std.testing.expectEqual(@as(u32, 200), updated.read_load);
    try std.testing.expectEqual(@as(u32, 120), updated.write_load);
    try std.testing.expectEqual(@as(u32, 2), updated.active_backfills);
    try std.testing.expectEqual(@as(u16, 375), updated.backfill_progress_millis);
}

test "store observer keeps drain intent across healthy observations" {
    var records = [_]table_manager.StoreRecord{.{
        .store_id = 31,
        .node_id = 3,
        .role = "data",
        .health_class = "draining",
        .live = true,
        .drain_requested = true,
        .capacity_bytes = 1024,
        .available_bytes = 100,
    }};

    try std.testing.expectEqual(@as(usize, 1), try applyObservations(&records, &.{.{
        .store_id = 31,
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 900,
    }}));

    try std.testing.expect(records[0].drain_requested);
    try std.testing.expectEqual(PlacementStatusTag.excluded, classifyStore(records[0]).tag);
}

test "store observer applies multiple observations in place" {
    var records = [_]table_manager.StoreRecord{
        .{
            .store_id = 21,
            .node_id = 1,
            .role = "data",
            .failure_domain = "rack-a",
            .live = true,
            .capacity_bytes = 1024,
            .available_bytes = 900,
            .lease_pressure = 10,
            .read_load = 10,
            .write_load = 5,
            .active_backfills = 0,
            .backfill_progress_millis = 1000,
        },
        .{
            .store_id = 22,
            .node_id = 2,
            .role = "data",
            .failure_domain = "rack-b",
            .live = true,
            .capacity_bytes = 1024,
            .available_bytes = 850,
            .lease_pressure = 15,
            .read_load = 20,
            .write_load = 10,
            .active_backfills = 0,
            .backfill_progress_millis = 1000,
        },
    };

    try std.testing.expectEqual(@as(usize, 2), try applyObservations(&records, &.{
        .{ .store_id = 21, .live = false, .health_class = "degraded", .capacity_bytes = 1024, .available_bytes = 0, .lease_pressure = 95, .read_load = 140, .write_load = 110, .active_backfills = 1, .backfill_progress_millis = 200 },
        .{ .store_id = 22, .live = true, .health_class = "healthy", .capacity_bytes = 2048, .available_bytes = 1200, .lease_pressure = 5, .read_load = 15, .write_load = 8, .active_backfills = 0, .backfill_progress_millis = 1000 },
    }));

    try std.testing.expectEqual(false, records[0].live);
    try std.testing.expect(std.mem.eql(u8, records[0].health_class, "degraded"));
    try std.testing.expect(std.mem.eql(u8, records[0].failure_domain, "rack-a"));
    try std.testing.expectEqual(@as(u64, 0), records[0].available_bytes);
    try std.testing.expectEqual(@as(u32, 95), records[0].lease_pressure);
    try std.testing.expectEqual(@as(u32, 140), records[0].read_load);
    try std.testing.expectEqual(@as(u32, 110), records[0].write_load);
    try std.testing.expectEqual(@as(u32, 1), records[0].active_backfills);
    try std.testing.expectEqual(@as(u16, 200), records[0].backfill_progress_millis);

    try std.testing.expectEqual(true, records[1].live);
    try std.testing.expect(std.mem.eql(u8, records[1].health_class, "healthy"));
    try std.testing.expect(std.mem.eql(u8, records[1].failure_domain, "rack-b"));
    try std.testing.expectEqual(@as(u64, 2048), records[1].capacity_bytes);
    try std.testing.expectEqual(@as(u64, 1200), records[1].available_bytes);
    try std.testing.expectEqual(@as(u32, 5), records[1].lease_pressure);
    try std.testing.expectEqual(@as(u32, 15), records[1].read_load);
    try std.testing.expectEqual(@as(u32, 8), records[1].write_load);
    try std.testing.expectEqual(@as(u32, 0), records[1].active_backfills);
    try std.testing.expectEqual(@as(u16, 1000), records[1].backfill_progress_millis);
}

test "store observer coalesces status heartbeat timestamps" {
    var existing_groups = [_]table_manager.GroupStatusReport{.{
        .group_id = 101,
        .doc_count = 7,
        .disk_bytes = 4096,
        .empty = false,
        .created_at_millis = 100,
        .updated_at_millis = 1_000,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 3,
    }};
    var fresh_groups = [_]table_manager.GroupStatusReport{.{
        .group_id = 101,
        .doc_count = 7,
        .disk_bytes = 4096,
        .empty = false,
        .created_at_millis = 100,
        .updated_at_millis = 1_000 + 5 * std.time.ms_per_s,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 3,
    }};
    var stale_groups = [_]table_manager.GroupStatusReport{.{
        .group_id = 101,
        .doc_count = 7,
        .disk_bytes = 4096,
        .empty = false,
        .created_at_millis = 100,
        .updated_at_millis = 1_000 + 31 * std.time.ms_per_s,
        .local_leader = true,
        .local_voter = true,
        .voter_count = 3,
    }};

    const existing = table_manager.StoreRecord{
        .store_id = 21,
        .node_id = 1,
        .role = "data",
        .failure_domain = "rack-a",
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 900,
        .group_statuses = existing_groups[0..],
    };
    var observation = StoreObservation{
        .store_id = 21,
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 900,
        .group_statuses = fresh_groups[0..],
    };
    try std.testing.expect(!try observationChangesRecord(std.testing.allocator, existing, observation));

    // Causal acknowledgements are state transitions, not heartbeats. They
    // must bypass timestamp coalescing even when every storage fact is stable.
    fresh_groups[0].observed_reallocation_request_id = 0x1234;
    try std.testing.expect(try observationChangesRecord(std.testing.allocator, existing, observation));
    fresh_groups[0].observed_reallocation_request_id = 0;

    observation.group_statuses = stale_groups[0..];
    try std.testing.expect(try observationChangesRecord(std.testing.allocator, existing, observation));
}

test "store observer can ignore unactivated repair fields without hiding other changes" {
    var existing_indexes = [_]table_manager.RuntimeIndexStatusReport{.{
        .name = "visual_idx",
        .kind = "dense_vector",
        .doc_count = 10,
    }};
    var observed_indexes = existing_indexes;
    observed_indexes[0].lifecycle_work_class = .repair;
    observed_indexes[0].repair_status = .rebuilding;
    observed_indexes[0].repair_active_generation_serviceable = true;
    var existing_runtime = [_]table_manager.RuntimeGroupStatusReport{.{
        .table_id = 1,
        .table_name = "products",
        .group_id = 2,
        .store_id = 3,
        .node_id = 4,
        .source = "runtime",
        .freshness = "fresh",
        .indexes = existing_indexes[0..],
    }};
    var observed_runtime = existing_runtime;
    observed_runtime[0].indexes = observed_indexes[0..];
    const existing = table_manager.StoreRecord{
        .store_id = 3,
        .node_id = 4,
        .runtime_statuses = existing_runtime[0..],
    };
    const observation = StoreObservation{
        .store_id = 3,
        .runtime_statuses = observed_runtime[0..],
    };

    try std.testing.expect(try observationChangesRecord(std.testing.allocator, existing, observation));
    try std.testing.expect(!try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, false));
    observed_indexes[0].doc_count += 1;
    try std.testing.expect(try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, false));
}

test "store observer publishes projection-only readiness transitions" {
    var existing_indexes = [_]table_manager.RuntimeIndexStatusReport{.{
        .name = "visual_idx",
        .kind = "dense_vector",
    }};
    var observed_indexes = existing_indexes;
    observed_indexes[0].dense_vector_projection_pending = true;
    var existing_runtime = [_]table_manager.RuntimeGroupStatusReport{.{
        .table_id = 1,
        .group_id = 2,
        .store_id = 3,
        .node_id = 4,
        .indexes = existing_indexes[0..],
    }};
    var observed_runtime = existing_runtime;
    observed_runtime[0].indexes = observed_indexes[0..];
    const existing = table_manager.StoreRecord{
        .store_id = 3,
        .node_id = 4,
        .runtime_statuses = existing_runtime[0..],
    };
    const observation = StoreObservation{
        .store_id = 3,
        .runtime_statuses = observed_runtime[0..],
    };

    try std.testing.expect(try observationChangesRecord(std.testing.allocator, existing, observation));
}

test "store observer durable report equality excludes only volatile activity" {
    var previous_indexes = [_]table_manager.RuntimeIndexStatusReport{.{
        .name = "semantic",
        .kind = "dense_vector",
        .doc_count = 12,
        .coverage_generation = 7,
        .coverage_config_hash = 9,
        .embedding_activity_observed = true,
        .embedding_activity = .{
            .epoch = 3,
            .sample_sequence = 4,
            .phase = .embedding,
            .embeddings_computed = 10,
        },
    }};
    var current_indexes = previous_indexes;
    current_indexes[0].embedding_activity.sample_sequence = 5;
    current_indexes[0].embedding_activity.embeddings_computed = 20;
    var previous_runtime = [_]table_manager.RuntimeGroupStatusReport{.{
        .group_id = 2,
        .indexes = previous_indexes[0..],
    }};
    var current_runtime = previous_runtime;
    current_runtime[0].indexes = current_indexes[0..];
    const previous: table_manager.StoreStatusReport = .{
        .store_id = 3,
        .reporter_incarnation = 4,
        .status_generation = 10,
        .embedding_activity_protocol_version = table_manager.embedding_activity_protocol_version,
        .embedding_activity_sequence = 8,
        .runtime_statuses = previous_runtime[0..],
    };
    var current = previous;
    current.status_generation = 11;
    current.embedding_activity_sequence = 9;
    current.runtime_statuses = current_runtime[0..];

    try std.testing.expect(reportsDurablyEqual(previous, current));
    current_indexes[0].embedding_activity_observed = false;
    current_indexes[0].embedding_activity = .{};
    try std.testing.expect(reportsDurablyEqual(previous, current));
    current_indexes[0].doc_count += 1;
    try std.testing.expect(!reportsDurablyEqual(previous, current));
}

test "store observer fences repair transitions by registered reporter incarnation and generation" {
    var existing_indexes = [_]table_manager.RuntimeIndexStatusReport{.{
        .name = "visual_idx",
        .kind = "dense_vector",
        .coverage_generation = 7,
        .coverage_config_hash = 8,
        .coverage_identity_ready = true,
        .lifecycle_work_class = .repair,
        .repair_status = .rebuilding,
        .repair_active_generation_serviceable = true,
    }};
    var next_indexes = existing_indexes;
    next_indexes[0].repair_status = .failed;
    next_indexes[0].repair_active_generation_serviceable = false;
    var existing_runtime = [_]table_manager.RuntimeGroupStatusReport{.{
        .table_id = 1,
        .group_id = 2,
        .store_id = 3,
        .node_id = 4,
        .updated_at_ns = 500,
        .indexes = existing_indexes[0..],
    }};
    var next_runtime = existing_runtime;
    next_runtime[0].updated_at_ns = 1;
    next_runtime[0].indexes = next_indexes[0..];
    const existing: table_manager.StoreRecord = .{
        .store_id = 3,
        .node_id = 4,
        .reporter_incarnation = 0x1111,
        .status_generation = 8,
        .runtime_statuses = existing_runtime[0..],
    };

    var observation: StoreObservation = .{
        .store_id = 3,
        .reporter_incarnation = 0x2222,
        .status_generation = 100,
        .runtime_statuses = next_runtime[0..],
    };
    try std.testing.expect(!try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, true));

    observation.reporter_incarnation = existing.reporter_incarnation;
    observation.status_generation = existing.status_generation - 1;
    try std.testing.expect(!try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, true));

    observation.status_generation = existing.status_generation;
    try std.testing.expect(!try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, true));

    // Generation, rather than incomparable wall time, authorizes the active
    // process to publish the transition and to delete an omitted repair fact.
    observation.status_generation = existing.status_generation + 1;
    try std.testing.expect(try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, true));
    observation.runtime_statuses = &.{};
    try std.testing.expect(try observationChangesRecordWithRepairStatus(std.testing.allocator, existing, observation, true));

    var legacy_existing = existing;
    legacy_existing.reporter_incarnation = 0;
    legacy_existing.status_generation = 0;
    observation.reporter_incarnation = 0;
    observation.status_generation = 0;
    observation.runtime_statuses = next_runtime[0..];
    try std.testing.expect(!try observationChangesRecordWithRepairStatus(std.testing.allocator, legacy_existing, observation, true));
    next_runtime[0].updated_at_ns = existing_runtime[0].updated_at_ns + 1;
    try std.testing.expect(try observationChangesRecordWithRepairStatus(std.testing.allocator, legacy_existing, observation, true));
}

test "store observer preserves committed repair facts while capability is unknown" {
    var existing_indexes = [_]table_manager.RuntimeIndexStatusReport{.{
        .name = "visual_idx",
        .kind = "dense_vector",
        .doc_count = 10,
        .coverage_generation = 7,
        .coverage_config_hash = 8,
        .coverage_identity_ready = true,
        .lifecycle_work_class = .repair,
        .repair_status = .rebuilding,
        .repair_active_generation_serviceable = true,
    }};
    var existing_runtime = [_]table_manager.RuntimeGroupStatusReport{.{
        .table_id = 1,
        .table_name = "products",
        .group_id = 2,
        .store_id = 3,
        .node_id = 4,
        .updated_at_ns = 200 * std.time.ns_per_ms,
        .status_generation = 10,
        .source = "runtime",
        .freshness = "fresh",
        .indexes = existing_indexes[0..],
    }};
    var records = [_]table_manager.StoreRecord{try table_manager.cloneStore(std.testing.allocator, .{
        .store_id = 3,
        .node_id = 4,
        .runtime_statuses = existing_runtime[0..],
    })};
    defer table_manager.freeStore(std.testing.allocator, records[0]);

    var observed_indexes = existing_indexes;
    observed_indexes[0].doc_count = 11;
    observed_indexes[0].lifecycle_work_class = .repair;
    observed_indexes[0].repair_status = .failed;
    observed_indexes[0].repair_active_generation_serviceable = false;
    var observed_runtime = existing_runtime;
    observed_runtime[0].indexes = observed_indexes[0..];
    const observation = StoreObservation{
        .store_id = 3,
        .runtime_statuses = observed_runtime[0..],
    };

    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );
    try std.testing.expect(records[0].runtime_statuses[0].indexes[0].repair_active_generation_serviceable);

    // Missing or changed kind without a complete identity is not proof of a
    // catalog replacement. This covers legacy JSON, where kind defaults empty.
    observed_indexes[0].doc_count = 12;
    observed_indexes[0].kind = "";
    observed_indexes[0].coverage_identity_ready = false;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqualStrings("dense_vector", records[0].runtime_statuses[0].indexes[0].kind);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );

    observed_indexes[0].kind = "sparse_vector";
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqualStrings("dense_vector", records[0].runtime_statuses[0].indexes[0].kind);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );

    // A different but incomplete materialization identity has no authority to
    // erase the committed repair fact.
    observed_indexes[0].kind = "dense_vector";
    observed_indexes[0].doc_count = 13;
    observed_indexes[0].coverage_generation = 9;
    observed_indexes[0].coverage_config_hash = 0;
    observed_indexes[0].coverage_identity_ready = false;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );
    try std.testing.expect(records[0].runtime_statuses[0].indexes[0].repair_active_generation_serviceable);

    // Missing causal metadata on either side is ambiguous and must fail closed.
    observed_indexes[0].coverage_identity_ready = true;
    observed_runtime[0].updated_at_ns = 0;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );

    observed_runtime[0].updated_at_ns = 300 * std.time.ns_per_ms;
    records[0].runtime_statuses[0].updated_at_ns = 0;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );
    records[0].runtime_statuses[0].updated_at_ns = 200 * std.time.ns_per_ms;

    // A complete but older cached identity still has no deletion authority.
    // Producer generations can reset, so even a larger generation does not
    // override a regressed cross-process timestamp.
    observed_runtime[0].updated_at_ns = 100 * std.time.ns_per_ms;
    observed_runtime[0].status_generation = 99;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 11), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expectEqual(
        table_manager.IndexRepairStatus.rebuilding,
        records[0].runtime_statuses[0].indexes[0].repair_status.?,
    );

    // Once the producer supplies a complete, newer replacement identity, it
    // must not inherit repair state from the retired materialization. A lower
    // process-local generation remains valid after a producer restart.
    observed_runtime[0].updated_at_ns = 300 * std.time.ns_per_ms;
    observed_runtime[0].status_generation = 1;
    try std.testing.expectEqual(
        @as(usize, 1),
        try applyObservationsOwnedWithRepairStatus(std.testing.allocator, &records, &.{observation}, false),
    );
    try std.testing.expectEqual(@as(u64, 13), records[0].runtime_statuses[0].indexes[0].doc_count);
    try std.testing.expect(records[0].runtime_statuses[0].indexes[0].repair_status == null);
    try std.testing.expect(!records[0].runtime_statuses[0].indexes[0].repair_active_generation_serviceable);
}

test "metadata store observer detects exact voter set changes at a stable count" {
    const original_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 103 }, null);
    const changed_fingerprint = table_manager.voterSetFingerprint(&.{ 101, 102, 104 }, null);
    var existing_groups = [_]table_manager.GroupStatusReport{.{
        .group_id = 101,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = original_fingerprint,
    }};
    var changed_groups = [_]table_manager.GroupStatusReport{.{
        .group_id = 101,
        .local_voter = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = changed_fingerprint,
    }};
    const existing = table_manager.StoreRecord{
        .store_id = 21,
        .node_id = 101,
        .role = "data",
        .group_statuses = existing_groups[0..],
    };
    const observation = StoreObservation{
        .store_id = 21,
        .group_statuses = changed_groups[0..],
    };

    try std.testing.expect(try observationChangesRecord(std.testing.allocator, existing, observation));
}

test "store observer classifies placement status from health and pressure" {
    const preferred = classifyStore(.{
        .store_id = 1,
        .node_id = 1,
        .role = "data",
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 900,
        .lease_pressure = 10,
        .read_load = 15,
        .write_load = 8,
    });
    try std.testing.expectEqual(PlacementStatusTag.preferred, preferred.tag);
    try std.testing.expectEqual(@as(u8, 0), preferred.priority);
    try std.testing.expect(preferred.retain_current);

    const constrained = classifyStore(.{
        .store_id = 2,
        .node_id = 2,
        .role = "data",
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 800,
        .lease_pressure = 60,
        .read_load = 20,
        .write_load = 10,
    });
    try std.testing.expectEqual(PlacementStatusTag.constrained, constrained.tag);
    try std.testing.expect(constrained.retain_current);

    const overloaded = classifyStore(.{
        .store_id = 3,
        .node_id = 3,
        .role = "data",
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 850,
        .lease_pressure = 95,
        .read_load = 200,
        .write_load = 140,
    });
    try std.testing.expectEqual(PlacementStatusTag.overloaded, overloaded.tag);
    try std.testing.expect(!overloaded.retain_current);

    const excluded = classifyStore(.{
        .store_id = 4,
        .node_id = 4,
        .role = "data",
        .live = false,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 900,
    });
    try std.testing.expectEqual(PlacementStatusTag.excluded, excluded.tag);
    try std.testing.expect(!excluded.retain_current);
}

test "store observer heartbeat inventory preserves duplicate multiplicity" {
    const alloc = std.testing.allocator;
    const prior = [_]table_manager.GroupStatusReport{ .{ .group_id = 1 }, .{ .group_id = 1 }, .{ .group_id = 2 } };
    try validateHeartbeatInventory(alloc, &prior, &.{ .{ .group_id = 2 }, .{ .group_id = 1 }, .{ .group_id = 1 } });
    try std.testing.expectError(error.StoreReportBaseMismatch, validateHeartbeatInventory(alloc, &prior, &.{ .{ .group_id = 2 }, .{ .group_id = 2 }, .{ .group_id = 1 } }));
    try std.testing.expectError(error.StoreReportBaseMismatch, validateHeartbeatInventory(alloc, &prior, prior[0..2]));
}

test "store observer repair admission allocation failures preserve owned records" {
    const Case = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var indexes = [_]table_manager.RuntimeIndexStatusReport{.{ .name = "text", .kind = "full_text", .repair_status = .waiting, .coverage_generation = 1, .coverage_config_hash = 2, .coverage_identity_ready = true }};
            var runtimes = [_]table_manager.RuntimeGroupStatusReport{.{ .table_id = 1, .group_id = 7, .store_id = 20, .node_id = 30, .indexes = &indexes }};
            var records = [_]table_manager.StoreRecord{try table_manager.cloneStore(alloc, .{ .store_id = 20, .node_id = 30, .runtime_statuses = &runtimes })};
            defer table_manager.freeStore(alloc, records[0]);
            const observation: StoreObservation = .{ .store_id = 20, .health_class = "changed", .available_bytes = 10, .runtime_statuses = &runtimes };
            _ = applyObservationsOwnedWithRepairStatus(alloc, &records, &.{observation}, false) catch |err| {
                try std.testing.expectEqual(@as(u64, 0), records[0].available_bytes);
                try std.testing.expectEqualStrings("healthy", records[0].health_class);
                return err;
            };
            try std.testing.expectEqual(@as(u64, 10), records[0].available_bytes);
            try std.testing.expect(records[0].runtime_statuses[0].indexes[0].repair_status == .waiting);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "store observer borrowed admission preserves prior ownership through allocation failures" {
    const Case = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var indexes = [_]table_manager.RuntimeIndexStatusReport{.{ .name = "text", .kind = "full_text", .lifecycle_work_class = .repair, .repair_status = .waiting, .coverage_generation = 1, .coverage_config_hash = 2, .coverage_identity_ready = true }};
            var runtimes = [_]table_manager.RuntimeGroupStatusReport{.{ .table_id = 1, .group_id = 7, .store_id = 20, .node_id = 30, .indexes = &indexes }};
            const prior = try table_manager.cloneStore(alloc, .{ .store_id = 20, .node_id = 30, .runtime_statuses = &runtimes });
            defer table_manager.freeStore(alloc, prior);
            const observation: StoreObservation = .{ .store_id = 20, .health_class = "changed", .available_bytes = 10, .runtime_statuses = &runtimes };
            const admitted = admitObservation(alloc, prior, observation, false) catch |err| {
                try std.testing.expectEqual(@as(u64, 0), prior.available_bytes);
                try std.testing.expectEqualStrings("healthy", prior.health_class);
                try std.testing.expect(prior.runtime_statuses[0].indexes[0].repair_status == .waiting);
                return err;
            };
            const replacement = admitted.?;
            defer table_manager.freeStore(alloc, replacement);
            try std.testing.expectEqual(@as(u64, 10), replacement.available_bytes);
            try std.testing.expect(replacement.runtime_statuses[0].indexes[0].repair_status == .waiting);
            try std.testing.expectEqual(@as(u64, 0), prior.available_bytes);
            try std.testing.expectEqualStrings("healthy", prior.health_class);
            try std.testing.expect(prior.runtime_statuses.ptr != replacement.runtime_statuses.ptr);
            try std.testing.expect(runtimes[0].indexes[0].repair_status == .waiting);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "runtime status output counters participate in change detection" {
    var report = table_manager.RuntimeEnrichmentStatusReport{};
    try std.testing.expect(runtimeEnrichmentStatusEqual(report, report));
    report.output_counts.transcribe.terminal = 1;
    try std.testing.expect(!runtimeEnrichmentStatusEqual(.{}, report));
    report.output_counts = .{};
    report.output_counts_available = true;
    try std.testing.expect(!runtimeEnrichmentStatusEqual(.{}, report));
}
