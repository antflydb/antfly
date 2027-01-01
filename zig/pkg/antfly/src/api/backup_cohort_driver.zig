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

//! The existing cluster-backup attempt's metadata/native-pin adapter. Uploads
//! remain owned by backups.zig; this adapter never holds a write fence across
//! an upload and never substitutes a fresh snapshot for a missing durable pin.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const cohort = @import("antfly_local_sources").metadata_backup_cohort;
const metadata = @import("../metadata/table_manager.zig");
const metadata_api = @import("../metadata/api.zig");
const operation = @import("antfly_local_sources").api_operation;
const reads = @import("antfly_local_sources").api_table_read_source;
const writes = @import("antfly_local_sources").api_table_write_source;
const router_api = @import("table_router.zig");
const catalog_api = @import("table_catalog.zig");
const LookupBudget = @import("../replication/read_admission.zig").LookupBudget;
const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
const identity = @import("antfly_local_sources").storage_db_doc_identity;
const seal = @import("antfly_local_sources").storage_db_native_backup_seal;
var diagnostic_gate: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};

pub const idForAttempt = @import("backups.zig").backupCohortIdForAttempt;

pub const PolicyPins = std.AutoHashMapUnmanaged(u64, cohort.TableProof.Policy);

/// A repository head identifies the location and connection. A catalog
/// discovery also knows the immutable plan, even as the worker advances.
pub const RecoverySource = struct {
    location: []const u8,
    connection: []const u8,
    head: ?@import("backups.zig").ClusterBackupAttemptHead = null,
    plan_digest: ?[32]u8 = null,

    pub fn fromListed(alloc: std.mem.Allocator, job: cohort.Job) !RecoverySource {
        try job.validate();
        if (job.attempt_id.len == 0 or job.id != idForAttempt(job.attempt_id)) return error.InvalidBackupCohort;
        return .{ .location = job.location, .connection = job.connection, .plan_digest = try job.planDigest(alloc) };
    }

    /// Even a terminal result must belong to the requested attempt and
    /// repository. Only background recovery can finish unpinned cleanup
    /// after a head replacement has released all table locks.
    pub fn needsRecovery(self: RecoverySource, attempt: []const u8, job: cohort.Job, digest: [32]u8) !bool {
        if (!std.mem.eql(u8, job.attempt_id, attempt)) return error.BackupCohortChanged;
        try self.requireCurrent(job, digest);
        return !job.terminal() and (self.head == null or cohort.locksTables(job.state.phase));
    }

    fn requireCurrent(self: RecoverySource, job: cohort.Job, digest: [32]u8) !void {
        if (!std.mem.eql(u8, job.location, self.location) or
            !std.mem.eql(u8, job.connection, self.connection)) return error.BackupCohortChanged;
        if (self.plan_digest) |expected| if (!std.mem.eql(u8, &expected, &digest)) return error.BackupCohortChanged;
        if (self.head) |head| if (!std.mem.eql(u8, head.attempt_id, job.attempt_id)) return error.BackupCohortChanged;
    }
};

// Identity and drain observations share one request lifetime. A late
// response, including a missing record, cannot advance the worker.
fn topologyLookup(alloc: std.mem.Allocator, read: reads.TableReadSource, request: operation.RequestContext, table: []const u8, key: []const u8, mode: enum { identity, status }) !?reads.LookupResponse {
    var result = read.lookup(alloc, table, key, .{
        .relational_topology_json = switch (mode) {
            .identity => "{\"mode\":\"identity\"}",
            .status => "{\"mode\":\"status\"}",
        },
        .execution_deadline_ns = request.deadline_ns,
        .execution_io = request.deadline_io,
        .cancellation = request.cancellation,
    }, .read_index) catch |err| {
        if (err == error.StorageReadTemporarilyUnavailable) try request.ensureActive();
        return err;
    };
    errdefer if (result) |*response| response.deinit(alloc);
    try request.ensureActive();
    return result;
}

// Cold owners may serve documents before the native topology reader is
// ready. Retry only this read, before constructing or publishing the job.
// Keep a finite bound even for callers without a request deadline.
fn admissionIdentity(alloc: std.mem.Allocator, io: std.Io, read: reads.TableReadSource, request: operation.RequestContext, table: []const u8, key: []const u8) !reads.LookupResponse {
    var delay_ms: u32 = 25;
    const attempts = 16;
    for (0..attempts) |attempt| {
        try request.ensureActive();
        const result = topologyLookup(alloc, read, request, table, key, .identity) catch |err| switch (err) {
            error.StorageReadTemporarilyUnavailable, error.CatalogRoutingSnapshotTimeout, error.GroupLeaderUnavailable, error.NotLeader => {
                if (attempt + 1 == attempts) return err;
                const remaining = try request.remainingTimeoutMs();
                try io.sleep(.fromMilliseconds(@min(delay_ms, remaining orelse delay_ms)), .awake);
                delay_ms = @min(250, delay_ms * 2);
                continue;
            },
            else => return err,
        };
        return result orelse error.TableNotFound;
    }
    unreachable;
}

pub fn Session(comptime Source: type) type {
    return struct {
        const Self = @This();
        alloc: std.mem.Allocator,
        source: Source,
        read: reads.TableReadSource,
        write: writes.TableWriteSource,
        request: operation.RequestContext,
        parsed: std.json.Parsed(cohort.Job),
        seal_capacity: []cohort.SealReceipt,
        plan_digest: [32]u8,

        pub fn deinit(self: *Self) void {
            self.parsed.deinit();
        }

        fn writeCheckpoint(source: Source, alloc: std.mem.Allocator, write: @import("../metadata/storage/apply_store.zig").BackupCohortWrite, request: operation.RequestContext, phase: cohort.Phase) !void {
            // A pre-admission redirect can retry the same revision. Never
            // refresh an assigned worker or replay a lost acknowledgement.
            const attempts = 3;
            for (0..attempts) |attempt| {
                try request.ensureActive();
                source.compareAndSetBackupCohort(alloc, write, request) catch |err| {
                    if (phase == .publishing or request.metadata_work != null or attempt + 1 == attempts) return err;
                    if (err == error.MetadataMutationNotApplied or @import("../metadata/authority.zig").isMutationNotAdmittedError(err)) continue;
                    return err;
                };
                return;
            }
            unreachable;
        }

        /// Wait only on the exact predecessor (absence for a new job).
        /// An interrupted observation cannot turn a lost reply into a
        /// definite rejection, even if the worker is no longer assigned.
        fn observe(source: Source, alloc: std.mem.Allocator, read: reads.TableReadSource, write: writes.TableWriteSource, original: operation.RequestContext, id: u64, prior: ?*const Self, write_error: ?anyerror) !Self {
            const failure = write_error orelse error.MetadataMutationOutcomeUnknown;
            // Distinguish a missing checkpoint after an acknowledged write
            // from a lost reply. These diagnostics never authorize resubmission.
            var last_read: []const u8 = "NotRead";
            errdefer if (prior == null and diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs())) {
                std.log.warn("backup admission unresolved reply={s} observation={s}", .{
                    if (write_error) |err| @errorName(err) else "Acknowledged", last_read,
                });
            };
            // Each remote read already retries across the roster. Give the
            // whole observation one catalog lookup budget, even if the enclosing
            // backup allows an hour for copying data.
            const budget = LookupBudget.start(LookupBudget.catalog_timeout_ms);
            const request = budget.bind(original) catch return failure;
            for ([_]u32{ 0, 10, 25, 50, 100, 200, 250 }) |delay_ms| {
                if (delay_ms > 0) {
                    if (failure != error.MetadataMutationOutcomeUnknown) return failure;
                    const remaining = request.remainingTimeoutMs() catch return failure;
                    if ((remaining orelse std.math.maxInt(u32)) <= delay_ms) return failure;
                    @import("antfly_platform").time.sleepNs(@as(u64, delay_ms) * std.time.ns_per_ms);
                }
                request.ensureActive() catch return failure;
                var current = (load(alloc, source, read, write, request, id) catch |err| {
                    last_read = @errorName(err);
                    // The successor may have the checkpoint before its read
                    // barrier is ready. Only repeat the observation. A corrupt
                    // record or a lost grant must never authorize another CAS.
                    if (@import("../metadata/authority.zig").isRetryableError(err)) continue;
                    switch (@as(anyerror, err)) {
                        error.RemoteUnavailable, error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded => continue,
                        else => return failure,
                    }
                }) orelse {
                    last_read = "Absent";
                    if (prior == null) continue;
                    return failure;
                };
                if (prior) |previous| {
                    if (current.sameCheckpoint(previous)) {
                        current.deinit();
                        continue;
                    }
                }
                // Only the receipt lookup borrows the shorter deadline.
                current.request = original;
                return current;
            }
            return failure;
        }

        fn sameCheckpoint(self: *const Self, previous: *const Self) bool {
            const lhs = self.parsed.value;
            const rhs = previous.parsed.value;
            return lhs.revision == rhs.revision and lhs.state.phase == rhs.state.phase and lhs.state.cursor == rhs.state.cursor and
                std.mem.eql(u8, &self.plan_digest, &previous.plan_digest) and
                std.meta.eql(lhs.manifest_sha256, rhs.manifest_sha256) and sameSeals(lhs.seals, rhs.seals);
        }

        fn sameSeals(lhs: []const cohort.SealReceipt, rhs: []const cohort.SealReceipt) bool {
            if (lhs.len != rhs.len) return false;
            for (lhs, rhs) |a, b| if (!std.meta.eql(a, b)) return false;
            return true;
        }

        pub fn admit(alloc: std.mem.Allocator, io: std.Io, source: Source, read: reads.TableReadSource, write: writes.TableWriteSource, request: operation.RequestContext, router: router_api.HostedGroupRouter, catalog: catalog_api.CatalogSource, snapshot: *const metadata_api.AdminSnapshot, marker: anytype, policies: *const PolicyPins, location: []const u8, connection: []const u8) !Self {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const selected = try a.dupe(@TypeOf(marker.tables[0]), marker.tables);
            stable_sort.sort(@TypeOf(marker.tables[0]), selected, {}, struct {
                fn less(_: void, left: @TypeOf(marker.tables[0]), right: @TypeOf(marker.tables[0])) bool {
                    return std.mem.order(u8, left.name, right.name) == .lt;
                }
            }.less);
            var proofs = std.ArrayListUnmanaged(cohort.TableProof).empty;
            var owners = std.ArrayListUnmanaged(cohort.Owner).empty;
            const id = idForAttempt(marker.attempt_id);
            for (selected) |selection| {
                const table = for (snapshot.tables) |value| {
                    if (std.mem.eql(u8, value.name, selection.name)) break value;
                } else return error.TableNotFound;
                const trigger_source = try @import("sql/triggers/backup.zig").capture(a, source, request, table);
                try proofs.append(a, .{ .required_policy = policies.get(table.table_id), .schema_only = marker.format == .native and (if (table.sql_persistence) |native| native.kind == .unlogged else false), .table_id = table.table_id, .name = table.name, .definition = metadata.tableDefinitionFingerprint(table), .manifest_definition = cohort.manifestDefinition(table.name, table.description, table.schema_json, table.read_schema_json, table.indexes_json, table.replication_sources_json), .trigger_source_columns_digest = if (trigger_source) |value| value.digest else null });
                if (proofs.items[proofs.items.len - 1].schema_only) continue;
                var ranges = std.ArrayListUnmanaged(metadata.RangeRecord).empty;
                for (snapshot.ranges) |range| if (range.table_id == table.table_id) try ranges.append(a, range);
                metadata.sortKeyspaceRanges(metadata.RangeRecord, ranges.items);
                for (ranges.items) |range| {
                    var response = try admissionIdentity(alloc, io, read, request, table.name, range.start_key);
                    defer response.deinit(alloc);
                    const Identity = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Identity;
                    const native = try record_reader.parseFromSlice(Identity, a, response.json, .{ .allocate = .alloc_always });
                    if (!native.value.backup_seal_supported) return error.BackupSealBackendUnsupported;
                    if (native.value.namespace.table_id != table.table_id) return error.CatalogChanged;
                    var route = (try router_api.resolveGroupRoute(alloc, catalog, router, range.group_id, .prefer_leader)) orelse return error.GroupLeaderUnavailable;
                    defer route.deinit(alloc);
                    const capture_node = switch (route) {
                        .local => router.localNodeId(),
                        .remote => |remote| remote.node_id,
                    };
                    if (capture_node == 0) return error.BackupPinSourceUnavailable;
                    try owners.append(a, .{ .table_name = table.name, .range_start = range.start_key, .range_end = range.end_key orelse "", .artifact_id = selection.artifact_backup_id, .capture_node_id = capture_node, .fence = .{ .transition_id = id, .attempt = 1, .admission_epoch = native.value.next_epoch, .owner_group_id = range.group_id, .peer_group_id = range.group_id, .role = .backup_snapshot, .namespace = native.value.namespace, .catalog_digest = native.value.catalog_digest } });
                }
            }
            const proof_json = try std.json.Stringify.valueAlloc(a, .{ .tables = proofs.items, .owners = owners.items }, .{});
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(proof_json, &digest, .{});
            const job: cohort.Job = .{ .id = id, .revision = 1, .backup_id = marker.cluster_backup_id, .attempt_id = marker.attempt_id, .artifact_format = switch (marker.format) {
                .native => .native,
                .portable => .portable,
            }, .location = location, .connection = connection, .tables = proofs.items, .state = .{ .phase = if (owners.items.len == 0) .exporting else .freezing, .metadata_digest = digest, .owners = owners.items } };
            return submitAdmission(alloc, source, read, write, request, job);
        }

        fn submitAdmission(alloc: std.mem.Allocator, source: Source, read: reads.TableReadSource, write: writes.TableWriteSource, request: operation.RequestContext, job: cohort.Job) !Self {
            try job.validate();
            const digest = try job.planDigest(alloc);
            const encoded = try std.json.Stringify.valueAlloc(alloc, job, .{});
            defer alloc.free(encoded);
            const result = writeCheckpoint(source, alloc, .{ .job_id = job.id, .expected_revision = 0, .value = encoded }, request, job.state.phase);
            const failure: ?anyerror = if (result) null else |err| switch (err) {
                error.MetadataMutationOutcomeUnknown, error.BackupCohortChanged => err,
                else => return err,
            };
            // Even an acknowledged admission needs the current progress, which
            // may be served by another voter. Keep the original attempt identity.
            var current = try observe(source, alloc, read, write, request, job.id, null, failure);
            errdefer current.deinit();
            if (!std.mem.eql(u8, &current.plan_digest, &digest)) return failure orelse error.BackupCohortChanged;
            return current;
        }

        pub fn load(alloc: std.mem.Allocator, source: Source, read: reads.TableReadSource, write: writes.TableWriteSource, request: operation.RequestContext, id: u64) !?Self {
            try request.ensureActive();
            const encoded = (try source.getBackupCohort(alloc, id, request)) orelse {
                try request.ensureActive();
                return null;
            };
            defer alloc.free(encoded);
            try request.ensureActive();
            var parsed = try record_reader.parseFromSlice(cohort.Job, alloc, encoded, .{ .allocate = .alloc_always });
            errdefer parsed.deinit();
            try parsed.value.validate();
            if (parsed.value.id != id) return error.InvalidBackupCohort;
            const seal_capacity = try parsed.arena.allocator().alloc(cohort.SealReceipt, parsed.value.state.owners.len);
            if (parsed.value.seals.len > seal_capacity.len) return error.InvalidBackupCohort;
            @memcpy(seal_capacity[0..parsed.value.seals.len], parsed.value.seals);
            parsed.value.seals = seal_capacity[0..parsed.value.seals.len];
            const digest = try parsed.value.planDigest(alloc);
            try request.ensureActive();
            return .{ .alloc = alloc, .source = source, .read = read, .write = write, .request = request, .parsed = parsed, .seal_capacity = seal_capacity, .plan_digest = digest };
        }

        fn checkpoint(self: *Self, phase: cohort.Phase, cursor: usize, receipt: ?cohort.SealReceipt, digest: ?[32]u8) !void {
            var zig017_return_error: ?anyerror = null;
            errdefer if (zig017_return_error) |err| self.logFailure("checkpoint", err);
            (self.request.ensureActive() catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            var replacement: cohort.Progress = .{ .revision = self.parsed.value.revision + 1, .phase = phase, .cursor = cursor, .owner_count = @intCast(self.parsed.value.state.owners.len), .plan_digest = self.plan_digest, .manifest_sha256 = self.parsed.value.manifest_sha256 };
            if (digest) |value| replacement.manifest_sha256 = value;
            const json = (std.json.Stringify.valueAlloc(self.alloc, replacement, .{}) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer self.alloc.free(json);
            var expected = self.parsed.value;
            try replacement.applyTo(&expected);
            if (receipt) |value| {
                // Append outside the visible slice until persistence is proven.
                if (expected.seals.len >= self.seal_capacity.len) return error.InvalidBackupCohort;
                self.seal_capacity[expected.seals.len] = value;
                expected.seals = self.seal_capacity[0 .. expected.seals.len + 1];
            }
            writeCheckpoint(self.source, self.alloc, .{ .job_id = self.parsed.value.id, .expected_revision = self.parsed.value.revision, .value = json, .seal = receipt }, self.request, phase) catch |err| {
                if (err == error.BackupCohortChanged or err == error.MetadataMutationOutcomeUnknown) {
                    if (try self.adoptCheckpoint(replacement, receipt, err)) return;
                }
                zig017_return_error = err;
                return err;
            };
            self.parsed.value = expected;
        }

        // Each cancellation phase takes one checkpoint per owner, or a
        // single phase transition for an all-schema-only cohort.
        fn cancellationStep(phase: cohort.Phase, cursor: usize, owners: usize) ?usize {
            const width = @max(1, owners);
            return switch (phase) {
                .cancelling => cursor,
                .cancel_reclaiming => width + cursor,
                .cancelled => 2 * width,
                else => null,
            };
        }

        fn adoptCheckpoint(self: *Self, expected: cohort.Progress, receipt: ?cohort.SealReceipt, failure: anyerror) !bool {
            var current = try observe(self.source, self.alloc, self.read, self.write, self.request, self.parsed.value.id, self, failure);
            var adopted = false;
            defer if (!adopted) current.deinit();
            const job = current.parsed.value;
            if (job.id != self.parsed.value.id or !std.mem.eql(u8, &current.plan_digest, &expected.plan_digest) or
                !std.meta.eql(job.manifest_sha256, expected.manifest_sha256)) return false;
            // Once publication is fenced, concurrent cleanup may pass our
            // checkpoint before either a conflict or a lost reply reaches us.
            // Only cancellation can follow a later durable cursor. Capture
            // and publication still require the exact revision and seal.
            if (job.revision == expected.revision) {
                if (job.state.phase != expected.phase or job.state.cursor != expected.cursor) return false;
            } else {
                if (receipt != null or job.revision < expected.revision) return false;
                const from = cancellationStep(expected.phase, expected.cursor, job.state.owners.len) orelse return false;
                const to = cancellationStep(job.state.phase, job.state.cursor, job.state.owners.len) orelse return false;
                if (to <= from or job.revision - expected.revision != to - from) return false;
            }
            const previous = self.parsed.value.seals.len;
            if (job.seals.len != previous + @intFromBool(receipt != null)) return false;
            if (!sameSeals(job.seals[0..previous], self.parsed.value.seals)) return false;
            if (receipt) |sealed| if (!std.meta.eql(job.seals[previous], sealed)) return false;
            self.deinit();
            self.* = current;
            adopted = true;
            return true;
        }

        fn next(self: *Self, phase: cohort.Phase, receipt: ?cohort.SealReceipt) !void {
            const state = self.parsed.value.state;
            if (state.owners.len == 0 or state.cursor + 1 == state.owners.len) try self.checkpoint(phase, 0, receipt, null) else try self.checkpoint(state.phase, state.cursor + 1, receipt, null);
        }

        fn control(self: *Self, owner: cohort.Owner, action: @FieldType(topology.Command, "action")) !void {
            var zig017_return_error: ?anyerror = null;
            errdefer if (zig017_return_error) |err| self.logFailure(@tagName(action), err);
            (self.request.ensureActive() catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            _ = ((self.write.batch(self.alloc, owner.table_name, .{ .relational_topology = .{ .fence = owner.fence, .action = action } }) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            })) orelse return zig017_failure: {
                zig017_return_error = error.TableNotFound;
                break :zig017_failure error.TableNotFound;
            };
        }

        fn pin(self: *Self, owner: cohort.Owner, command: seal.Request) ![]u8 {
            var zig017_return_error: ?anyerror = null;
            errdefer if (zig017_return_error) |err| self.logFailure("pin", err);
            (self.request.ensureActive() catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            return ((self.write.backupPinControl(self.alloc, owner.table_name, owner.fence.owner_group_id, command, .{ .deadline_ns = self.request.deadline_ns orelse return zig017_failure: {
                zig017_return_error = error.InvalidArgument;
                break :zig017_failure error.InvalidArgument;
            }, .cancellation = self.request.cancellation, .capture_node_id = owner.capture_node_id }) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            })) orelse return zig017_failure: {
                zig017_return_error = error.BackupPinSourceUnavailable;
                break :zig017_failure error.BackupPinSourceUnavailable;
            };
        }

        pub const Preparation = enum { advanced, waiting, retry_freeze, ready };

        // Recovery may retry failed actions frequently. Keep diagnostics
        // process-bounded, and never log row data or repository credentials.
        fn logFailure(self: *const Self, action: []const u8, err: anyerror) void {
            if (!diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs())) return;
            const state = self.parsed.value.state;
            std.log.warn("backup cohort action failed action={s} phase={s} owner_ordinal={d} group_id={d} revision={d} class={s}", .{
                action, @tagName(state.phase), state.cursor, if (state.owners.len == 0) @as(u64, 0) else state.owners[state.cursor].fence.owner_group_id, self.parsed.value.revision, @errorName(err),
            });
        }

        /// One owner action per slice; callers delay only while waiting. No table-size
        /// work occurs before this reaches exporting.
        pub fn prepareSlice(self: *Self) !Preparation {
            try self.request.ensureActive();
            const state = self.parsed.value.state;
            if (state.owners.len == 0) {
                try state.validate();
                return if (state.phase == .exporting or state.phase == .publishing or state.phase == .reclaiming or state.phase == .completed) .ready else error.Canceled;
            }
            const owner = state.owners[state.cursor];
            switch (state.phase) {
                .freezing => {
                    self.control(owner, .begin) catch |err| switch (err) {
                        // A newly placed shard can serve a committed document
                        // before its topology reader is ready. Retry admission
                        // with the same fence and cursor under the request
                        // deadline. Never replay an unknown commit outcome.
                        error.IntegrityTopologyBusy,
                        error.CatalogRoutingSnapshotTimeout,
                        error.StorageReadTemporarilyUnavailable,
                        error.PreDispatchDecisionAdmissionUnavailable,
                        => return .retry_freeze,
                        else => return err,
                    };
                    try self.next(.draining, null);
                },
                .draining => {
                    var response = (topologyLookup(self.alloc, self.read, self.request, owner.table_name, owner.range_start, .status) catch |err| {
                        if (err == error.StorageReadTemporarilyUnavailable) return .waiting;
                        if (err == error.Canceled or err == error.DeadlineExceeded) return err;
                        self.logFailure("drain_status", err);
                        return err;
                    }) orelse return error.TableNotFound;
                    defer response.deinit(self.alloc);
                    const status = try record_reader.parseFromSlice(cohort.Observation, self.alloc, response.json, .{});
                    defer status.deinit();
                    if (status.value.fence == null or !status.value.fence.?.eql(owner.fence)) return error.BackupCohortFenceLost;
                    if (!status.value.drained) return .waiting;
                    try self.next(.capturing, null);
                },
                .capturing => {
                    // Yield the owner lease and preserve the exact pin and fence.
                    // The coordinator bounds the backoff by the original deadline.
                    const body = self.pin(owner, .{ .seal = .{ .id = owner.artifact_id, .fence = owner.fence } }) catch |err| switch (err) {
                        error.IndexRebuilding, error.EnrichmentRetryInProgress => return .waiting,
                        else => return err,
                    };
                    defer self.alloc.free(body);
                    const parsed = try record_reader.parseFromSlice(seal.Handle, self.alloc, body, .{});
                    defer parsed.deinit();
                    if (!parsed.value.fence.eql(owner.fence)) return error.BackupCohortFenceLost;
                    try self.next(.releasing, .{ .handle = parsed.value, .source_node_id = owner.capture_node_id });
                },
                .releasing => {
                    try self.control(owner, .release);
                    try self.next(.exporting, null);
                },
                .exporting, .publishing, .reclaiming, .completed => return .ready,
                .cancelling, .cancel_reclaiming, .cancelled => return error.Canceled,
            }
            return if (self.parsed.value.state.phase == .exporting) .ready else .advanced;
        }

        /// Called only after ALL selected immutable table manifests have been
        /// verified/published by the existing artifact publisher.
        pub fn exported(self: *Self) !void {
            while (self.parsed.value.state.phase == .exporting) try self.next(.publishing, null);
            if (self.parsed.value.state.phase != .publishing) return error.BackupCohortChanged;
        }

        /// Recovery can be the first observer of the immutable aggregate.
        /// The admission digest excludes progress and native seal receipts.
        /// Check those against the durable checkpoint before releasing locks
        /// or pins. During reclamation committed() also pins the full digest.
        pub fn requirePublication(self: *const Self, proof: cohort.Job, manifest: *const @import("backups.zig").ClusterBackupManifest) !void {
            const current = self.parsed.value;
            switch (current.state.phase) {
                .publishing => if (proof.revision != current.revision) return error.BackupCohortChanged,
                .reclaiming => if (current.manifest_sha256 == null or proof.revision == 0 or proof.revision >= current.revision) return error.BackupCohortChanged,
                else => return error.BackupCohortChanged,
            }
            if (proof.id != current.id or proof.state.phase != .publishing or proof.state.cursor != 0 or proof.manifest_sha256 != null or
                proof.seals.len != current.state.owners.len or !sameSeals(proof.seals, current.seals) or
                !std.mem.eql(u8, &(try proof.planDigest(self.alloc)), &self.plan_digest)) return error.BackupCohortChanged;

            try self.requireAggregate(manifest, .recovery);
        }

        pub fn requireAggregate(self: *const Self, manifest: *const @import("backups.zig").ClusterBackupManifest, mode: @import("backups.zig").CohortAggregateMode) !void {
            try @import("backups.zig").requireCohortAggregate(self.alloc, self.parsed.value, manifest, mode);
        }

        pub fn committed(self: *Self, digest: [32]u8) !void {
            if (self.parsed.value.state.phase == .publishing) try self.checkpoint(.reclaiming, 0, null, digest);
            if (self.parsed.value.manifest_sha256 == null or !std.mem.eql(u8, &self.parsed.value.manifest_sha256.?, &digest)) return error.BackupCohortChanged;
            while (self.parsed.value.state.phase == .reclaiming) {
                if (self.parsed.value.state.owners.len == 0) {
                    try self.checkpoint(.completed, 0, null, null);
                    continue;
                }
                const owner = self.parsed.value.state.owners[self.parsed.value.state.cursor];
                // Receipts are appended in the immutable owner's ordinal
                // order and reconstructed in that order by the durable getter.
                // Reclaim must stay O(owners), not search every seal per owner.
                const ordinal = self.parsed.value.state.cursor;
                if (ordinal >= self.parsed.value.seals.len) return error.BackupCohortChanged;
                const receipt = self.parsed.value.seals[ordinal];
                if (!receipt.handle.fence.eql(owner.fence) or receipt.source_node_id != owner.capture_node_id) return error.BackupCohortChanged;
                const body = try self.pin(owner, .{ .release = receipt.handle });
                self.alloc.free(body);
                try self.next(.completed, null);
            }
        }

        /// This durable phase follows the publication fence and release of
        /// the last table lock. A later job may already own the public ID.
        /// Finish only the pins named by this job's checked owner fences.
        pub fn resumeFencedCancellation(self: *Self) !bool {
            if (self.parsed.value.state.phase != .cancel_reclaiming) return false;
            try self.request.ensureActive();
            if (self.parsed.value.manifest_sha256 != null) return error.BackupCohortChanged;
            try self.canceledAfterPublicationFence();
            return true;
        }

        /// Caller has already fenced repository publication using the existing
        /// attempt writer/cleanup protocol, not a racy manifest absence check.
        pub fn canceledAfterPublicationFence(self: *Self) !void {
            if (self.parsed.value.state.phase == .completed or self.parsed.value.state.phase == .reclaiming) return error.BackupCohortAlreadyCommitted;
            if (self.parsed.value.state.phase != .cancelling and self.parsed.value.state.phase != .cancel_reclaiming and self.parsed.value.state.phase != .cancelled) try self.checkpoint(.cancelling, 0, null, null);
            while (self.parsed.value.state.phase == .cancelling) {
                if (self.parsed.value.state.owners.len == 0) {
                    try self.checkpoint(.cancel_reclaiming, 0, null, null);
                    continue;
                }
                const owner = self.parsed.value.state.owners[self.parsed.value.state.cursor];
                try self.control(owner, .cancel);
                try self.next(.cancel_reclaiming, null);
            }
            while (self.parsed.value.state.phase == .cancel_reclaiming) {
                if (self.parsed.value.state.owners.len == 0) {
                    try self.checkpoint(.cancelled, 0, null, null);
                    continue;
                }
                const owner = self.parsed.value.state.owners[self.parsed.value.state.cursor];
                const body = try self.pin(owner, .{ .cancel = owner.fence });
                self.alloc.free(body);
                try self.next(.cancelled, null);
            }
        }
    };
}

test "backup cohort admission waits for producer drain without advancing or replaying unknown outcomes" {
    const A = std.mem.Allocator;
    const Fake = struct {
        failure: ?anyerror = error.IntegrityTopologyBusy,
        identity_reads: usize = 0,
        revoked_drains: usize = 0,
        revoke_lookup: ?*std.atomic.Value(bool) = null,
        actions: usize = 0,
        checkpoints: usize = 0,
        recovered: ?cohort.Job = null,
        checkpoint_failure: ?anyerror = null,
        checkpoint_failures: []const anyerror = &.{},
        expected_revision: u64 = 1,
        cancel_pins: usize = 0,
        fn pin(ptr: *anyopaque, alloc: A, _: []const u8, group: u64, req: seal.Request, _: @import("antfly_local_sources").api_backup_contract.BackupOperationControl) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 2), group);
            if (req == .cancel) {
                try std.testing.expectEqual(@as(u64, 1), req.cancel.transition_id);
                self.cancel_pins += 1;
                return try alloc.dupe(u8, "{}");
            }
            try std.testing.expectEqualStrings("pin", req.seal.id);
            try std.testing.expectEqual(@as(u64, 1), req.seal.fence.transition_id);
            return self.failure.?;
        }
        fn batch(ptr: *anyopaque, _: A, _: []const u8, req: @import("antfly_local_sources").storage_db_types.BatchRequest) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.actions += 1;
            try std.testing.expectEqual(.begin, req.relational_topology.?.action);
            try std.testing.expectEqual(@as(u64, 1), req.relational_topology.?.fence.transition_id);
            if (self.failure) |err| return err;
            return {};
        }
        fn lookup(ptr: *anyopaque, alloc: A, _: []const u8, _: []const u8, opts: @import("antfly_local_sources").storage_db_types.LookupOptions, consistency: @import("../raft/read_gate.zig").ReadConsistency) !?reads.LookupResponse {
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expect(opts.relational_topology_json.len != 0);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"identity\"}")) {
                self.identity_reads += 1;
                if (self.revoke_lookup) |flag| {
                    flag.store(true, .release);
                    if (self.identity_reads == 4) return null;
                    return .{ .json = try alloc.dupe(u8, "{}"), .version = 1 };
                }
                if (self.identity_reads == 2) return null;
                if (self.identity_reads > 2) return error.CatalogChanged;
            } else if (self.revoke_lookup) |flag| {
                try std.testing.expectEqualStrings("{\"mode\":\"status\"}", opts.relational_topology_json);
                try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), opts.execution_deadline_ns);
                const cancellation = opts.cancellation orelse return error.MissingCancellation;
                try std.testing.expect(!cancellation.isCancelled());
                flag.store(true, .release);
                try std.testing.expect(cancellation.isCancelled());
                self.revoked_drains += 1;
                if (self.revoked_drains == 2) return null;
                if (self.revoked_drains == 3) return .{ .json = try alloc.dupe(u8, "{}"), .version = 1 };
            }
            return error.StorageReadTemporarilyUnavailable;
        }
        fn compareAndSetBackupCohort(self: *@This(), _: A, req: anytype, _: operation.RequestContext) !void {
            self.checkpoints += 1;
            try std.testing.expectEqual(self.expected_revision, req.expected_revision);
            if (self.checkpoint_failures.len != 0) {
                const err = self.checkpoint_failures[0];
                self.checkpoint_failures = self.checkpoint_failures[1..];
                return err;
            }
            if (self.checkpoint_failure) |err| return err;
        }
        fn getBackupCohort(self: *@This(), alloc: A, id: u64, _: operation.RequestContext) !?[]u8 {
            const current = self.recovered orelse return null;
            try std.testing.expectEqual(current.id, id);
            return try std.json.Stringify.valueAlloc(alloc, current, .{});
        }
    };
    const job: cohort.Job = .{ .id = 1, .revision = 1, .backup_id = "backup", .location = "file:///fixture", .connection = "default", .tables = &.{.{ .table_id = 1, .name = "docs", .definition = @splat(1) }}, .state = .{ .metadata_digest = @splat(2), .owners = &.{.{ .table_name = "docs", .range_start = "", .range_end = "", .artifact_id = "pin", .fence = .{ .transition_id = 1, .attempt = 1, .admission_epoch = 1, .owner_group_id = 2, .peer_group_id = 2, .role = .backup_snapshot, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .catalog_digest = @splat(3) } }} } };
    const a = std.testing.allocator;
    const json = try std.json.Stringify.valueAlloc(a, job, .{});
    defer a.free(json);
    var fake: Fake = .{};
    var write_vtable: writes.TableWriteSource.VTable = undefined;
    write_vtable.batch = Fake.batch;
    var read_vtable: reads.TableReadSource.VTable = undefined;
    read_vtable.lookup = Fake.lookup;
    read_vtable.privacy_policy_version = null;
    var session: Session(*Fake) = .{ .alloc = a, .source = &fake, .read = .{ .ptr = &fake, .vtable = &read_vtable }, .write = .{ .ptr = &fake, .vtable = &write_vtable }, .request = .{}, .parsed = try std.json.parseFromSlice(cohort.Job, a, json, .{}), .seal_capacity = &.{}, .plan_digest = try job.planDigest(a) };
    defer session.deinit();
    try std.testing.expectError(error.TableNotFound, admissionIdentity(a, std.testing.io, session.read, .{}, "docs", ""));
    try std.testing.expectEqual(@as(usize, 2), fake.identity_reads);
    try std.testing.expectError(error.CatalogChanged, admissionIdentity(a, std.testing.io, session.read, .{}, "docs", ""));
    try std.testing.expectError(error.DeadlineExceeded, admissionIdentity(a, std.testing.io, session.read, .{ .deadline_ns = 0 }, "docs", ""));
    try std.testing.expectEqual(@as(usize, 3), fake.identity_reads);
    var stopped = std.atomic.Value(bool).init(false);
    fake.revoke_lookup = &stopped;
    for (0..2) |_| {
        stopped.store(false, .release);
        try std.testing.expectError(error.Canceled, admissionIdentity(a, std.testing.io, session.read, .{ .cancellation = .fromAtomic(&stopped) }, "docs", ""));
    }
    try std.testing.expectEqual(@as(usize, 5), fake.identity_reads);
    fake.revoke_lookup = null;
    try std.testing.expectEqual(@as(usize, 0), fake.actions);
    try std.testing.expectEqual(@as(usize, 0), fake.checkpoints);
    try std.testing.expectEqual(.retry_freeze, try session.prepareSlice());
    try std.testing.expectEqual(@as(u64, 1), session.parsed.value.revision);
    try std.testing.expectEqual(.freezing, session.parsed.value.state.phase);
    try std.testing.expectEqual(@as(usize, 0), fake.checkpoints);
    const failures = [_]anyerror{
        error.CatalogRoutingSnapshotTimeout,
        error.StorageReadTemporarilyUnavailable,
        error.PreDispatchDecisionAdmissionUnavailable,
    };
    for (failures) |failure| {
        fake.failure = failure;
        try std.testing.expectEqual(.retry_freeze, try session.prepareSlice());
        try std.testing.expectEqual(@as(u64, 1), session.parsed.value.revision);
        try std.testing.expectEqual(.freezing, session.parsed.value.state.phase);
        try std.testing.expectEqual(@as(usize, 0), session.parsed.value.state.cursor);
        try std.testing.expectEqual(@as(usize, 0), fake.checkpoints);
    }
    fake.failure = error.CommitDecisionUnknown;
    try std.testing.expectError(error.CommitDecisionUnknown, session.prepareSlice());
    try std.testing.expectEqual(@as(usize, failures.len + 2), fake.actions);
    try std.testing.expectEqual(@as(usize, 0), fake.checkpoints);
    fake.failure = null;
    try std.testing.expectEqual(.advanced, try session.prepareSlice());
    try std.testing.expectEqual(@as(usize, failures.len + 3), fake.actions);
    try std.testing.expectEqual(@as(usize, 1), fake.checkpoints);
    try std.testing.expectEqual(.draining, session.parsed.value.state.phase);
    try std.testing.expectEqual(.waiting, try session.prepareSlice());
    try std.testing.expectEqual(.draining, session.parsed.value.state.phase);
    try std.testing.expectEqual(@as(u64, 2), session.parsed.value.revision);
    session.request.deadline_ns = std.math.maxInt(u64);
    session.request.cancellation = .fromAtomic(&stopped);
    fake.revoke_lookup = &stopped;
    // A transient failure, a miss, and a live response all lose authority.
    for (0..3) |_| {
        stopped.store(false, .release);
        try std.testing.expectError(error.Canceled, session.prepareSlice());
    }
    try std.testing.expectEqual(@as(usize, 3), fake.revoked_drains);
    try std.testing.expectEqual(@as(usize, 1), fake.checkpoints);
    try std.testing.expectEqual(.draining, session.parsed.value.state.phase);
    try std.testing.expectEqual(@as(u64, 2), session.parsed.value.revision);
    fake.revoke_lookup = null;
    session.request.cancellation = .none;
    write_vtable.backup_pin_control = Fake.pin;
    session.parsed.value.state.phase = .capturing;
    const revision = session.parsed.value.revision;
    for ([_]anyerror{ error.IndexRebuilding, error.EnrichmentRetryInProgress }) |failure| {
        fake.failure = failure;
        try std.testing.expectEqual(.waiting, try session.prepareSlice());
        try std.testing.expectEqual(.capturing, session.parsed.value.state.phase);
        try std.testing.expectEqual(revision, session.parsed.value.revision);
        try std.testing.expectEqual(@as(usize, 1), fake.checkpoints);
    }
    fake.failure = error.BackupRepositoryBusy;
    try std.testing.expectError(error.BackupRepositoryBusy, session.prepareSlice());
    session.parsed.value.state.phase = .draining;
    try std.testing.expectEqual(@as(usize, 1), fake.checkpoints);
    var canceled: std.atomic.Value(bool) = .init(true);
    session.request.cancellation = .fromAtomic(&canceled);
    try std.testing.expectError(error.Canceled, session.prepareSlice());
    try std.testing.expectEqual(@as(usize, failures.len + 3), fake.actions);

    session.request = .{};
    var mismatched = job;
    mismatched.revision = 3;
    mismatched.state.phase = .capturing;
    fake.expected_revision = 2;
    fake.checkpoint_failure = error.MetadataMutationOutcomeUnknown;
    fake.recovered = mismatched;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, session.checkpoint(.freezing, 0, null, null));
    try std.testing.expectEqual(@as(u64, 2), session.parsed.value.revision);
    try session.checkpoint(.capturing, 0, null, null);
    try std.testing.expectEqual(@as(u64, 3), session.parsed.value.revision);
    try std.testing.expectEqual(.capturing, session.parsed.value.state.phase);
    try std.testing.expectEqual(@as(usize, failures.len + 3), fake.actions);

    // A leadership change before the catalog accepts the CAS is retryable.
    session.parsed.value.state.phase = .freezing;
    fake.expected_revision = 3;
    fake.recovered = null;
    fake.checkpoint_failure = null;
    fake.checkpoint_failures = &.{ error.NotLeader, error.MetadataMutationNotApplied };
    const prior_checkpoints = fake.checkpoints;
    try session.checkpoint(.draining, 0, null, null);
    try std.testing.expectEqual(prior_checkpoints + 3, fake.checkpoints);
    try std.testing.expectEqual(@as(u64, 4), session.parsed.value.revision);

    // Read the exact durable checkpoint without submitting a second write.
    var recovered = job;
    recovered.revision = 5;
    recovered.state.phase = .capturing;
    fake.expected_revision = 4;
    fake.recovered = recovered;
    fake.checkpoint_failures = &.{ error.MetadataMutationOutcomeUnknown, error.NotLeader, error.ProposalDropped };
    try session.checkpoint(.capturing, 0, null, null);
    try std.testing.expectEqual(@as(u64, 5), session.parsed.value.revision);
    try std.testing.expectEqual(@as(usize, 2), fake.checkpoint_failures.len);
    fake.checkpoint_failures = &.{};
    try std.testing.expectEqual(@as(usize, failures.len + 3), fake.actions);

    for ([_]anyerror{ error.BackupCohortChanged, error.MetadataMutationOutcomeUnknown }) |failure| {
        session.parsed.value.revision = 6;
        session.parsed.value.state.phase = .cancelling;
        fake.expected_revision = 6;
        fake.checkpoint_failure = failure;
        var recovered_cancel = job;
        recovered_cancel.revision = 6;
        recovered_cancel.state.phase = .cancelling;
        fake.recovered = recovered_cancel;
        try std.testing.expectError(failure, session.checkpoint(.cancel_reclaiming, 0, null, null));
        // A higher revision alone cannot move cleanup back to the write
        // fences or skip past the single remaining pin checkpoint.
        recovered_cancel.revision = 8;
        fake.recovered = recovered_cancel;
        try std.testing.expectError(failure, session.checkpoint(.cancel_reclaiming, 0, null, null));
        recovered_cancel.state.phase = .cancelled;
        recovered_cancel.revision = 9;
        fake.recovered = recovered_cancel;
        try std.testing.expectError(failure, session.checkpoint(.cancel_reclaiming, 0, null, null));
        try std.testing.expectEqual(@as(u64, 6), session.parsed.value.revision);
        recovered_cancel.revision = 8;
        recovered_cancel.location = "file:///other";
        fake.recovered = recovered_cancel;
        try std.testing.expectError(failure, session.checkpoint(.cancel_reclaiming, 0, null, null));
        recovered_cancel.location = job.location;
        fake.recovered = recovered_cancel;
        try session.checkpoint(.cancel_reclaiming, 0, null, null);
        try std.testing.expectEqual(@as(u64, 8), session.parsed.value.revision);
        try std.testing.expectEqual(.cancelled, session.parsed.value.state.phase);
    }
    // A completed cancellation fence is authoritative even when another
    // generation now owns this logical ID. The stale worker cannot dispatch.
    fake = .{ .expected_revision = 7 };
    session.parsed.value.revision = 7;
    session.parsed.value.state.phase = .cancelling;
    try std.testing.expect(!try session.resumeFencedCancellation());
    session.parsed.value.state.phase = .cancel_reclaiming;
    session.request.deadline_ns = std.math.maxInt(u64);
    session.request.cancellation = .fromAtomic(&canceled);
    try std.testing.expectError(error.Canceled, session.resumeFencedCancellation());
    session.request.cancellation = .none;
    session.parsed.value.manifest_sha256 = @splat(3);
    try std.testing.expectError(error.BackupCohortChanged, session.resumeFencedCancellation());
    try std.testing.expectEqual(@as(usize, 0), fake.cancel_pins);
    session.parsed.value.manifest_sha256 = null;
    try std.testing.expect(try session.resumeFencedCancellation());
    try std.testing.expectEqual(.cancelled, session.parsed.value.state.phase);
    try std.testing.expect(!try session.resumeFencedCancellation());
    try std.testing.expectEqual(@as(usize, 1), fake.cancel_pins);
    try std.testing.expectEqual(@as(usize, 1), fake.checkpoints);
    try std.testing.expectEqual(@as(usize, 0), fake.actions);
}

test "backup cohort discovery pins the repository and plan across concurrent progress" {
    const a = std.testing.allocator;
    var job: cohort.Job = .{
        .id = idForAttempt("original"),
        .revision = 1,
        .attempt_id = "original",
        .backup_id = "backup",
        .location = "file:///fixture",
        .connection = "default",
        .tables = &.{.{ .table_id = 1, .name = "docs", .definition = @splat(1), .schema_only = true }},
        .state = .{ .phase = .exporting, .metadata_digest = @splat(2), .owners = &.{} },
    };
    const listed = try RecoverySource.fromListed(a, job);
    const head: RecoverySource = .{ .location = job.location, .connection = job.connection, .head = .{ .attempt_id = job.attempt_id, .generation = 2, .state = .failed } };
    job.revision += 1;
    job.state.phase = .publishing;
    const current = try job.planDigest(a);
    try listed.requireCurrent(job, current);
    try head.requireCurrent(job, current);
    // A direct rollback has the attempt and repository even if it has
    // already removed the marker. A head reader can stop after lock release.
    const direct = RecoverySource{ .location = job.location, .connection = job.connection };
    var settled = job;
    settled.state.phase = .reclaiming;
    settled.manifest_sha256 = @as([32]u8, @splat(1));
    try std.testing.expect(try direct.needsRecovery(job.attempt_id, settled, current));
    try std.testing.expect(!try head.needsRecovery(job.attempt_id, settled, current));
    settled.state.phase = .completed;
    try std.testing.expect(!try direct.needsRecovery(job.attempt_id, settled, current));
    try std.testing.expectError(error.BackupCohortChanged, direct.needsRecovery("other", settled, current));
    settled.connection = "other";
    try std.testing.expectError(error.BackupCohortChanged, direct.needsRecovery(job.attempt_id, settled, current));
    settled.connection = job.connection;
    settled.location = "file:///other";
    try std.testing.expectError(error.BackupCohortChanged, direct.needsRecovery(job.attempt_id, settled, current));

    job.attempt_id = "replacement";
    try std.testing.expectError(error.BackupCohortChanged, head.requireCurrent(job, current));
    job.attempt_id = "original";
    job.location = "file:///other";
    try std.testing.expectError(error.BackupCohortChanged, head.requireCurrent(job, current));
    job.location = listed.location;
    job.connection = "other";
    try std.testing.expectError(error.BackupCohortChanged, listed.requireCurrent(job, current));
    job.connection = listed.connection;
    job.backup_id = "different";
    try std.testing.expectError(error.BackupCohortChanged, listed.requireCurrent(job, try job.planDigest(a)));
    job.id ^= 2;
    try std.testing.expectError(error.InvalidBackupCohort, RecoverySource.fromListed(a, job));
}

test "backup cohort recovery binds published owner seals and retained artifacts before reclamation" {
    const a = std.testing.allocator;
    const Stored = struct {
        job: cohort.Job,
        fn getBackupCohort(self: @This(), alloc: std.mem.Allocator, id: u64, _: operation.RequestContext) !?[]u8 {
            try std.testing.expectEqual(self.job.id, id);
            return try std.json.Stringify.valueAlloc(alloc, self.job, .{});
        }
    };
    const attempt = "afbg-0123456789abcdef0123456789abcdef";
    const fence: topology.Fence = .{ .transition_id = idForAttempt(attempt), .attempt = 1, .owner_group_id = 301, .peer_group_id = 301, .role = .backup_snapshot, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) };
    const owner: cohort.Owner = .{ .table_name = "docs", .range_start = "", .range_end = "", .fence = fence, .artifact_id = attempt ++ "-a-1", .capture_node_id = 44 };
    const receipt: cohort.SealReceipt = .{ .source_node_id = 44, .handle = .{ .fence = fence, .digest = @splat(2) } };
    const published: cohort.Job = .{
        .id = fence.transition_id,
        .revision = 9,
        .attempt_id = attempt,
        .backup_id = "daily",
        .location = "file:///fixture",
        .connection = "default",
        .tables = &.{
            .{ .table_id = 9, .name = "docs", .definition = @splat(1) },
            .{ .table_id = 10, .name = "scratch", .definition = @splat(2), .schema_only = true },
        },
        .state = .{ .phase = .publishing, .metadata_digest = @splat(3), .owners = &.{owner} },
        .seals = &.{receipt},
    };
    var session = (try Session(Stored).load(a, .{ .job = published }, undefined, undefined, .{}, published.id)).?;
    defer session.deinit();
    const backups = @import("backups.zig");
    var tables = [_]backups.ClusterTableBackupEntry{
        .{ .name = "scratch", .table_backup_id = attempt ++ "-t-0", .artifact_backup_id = attempt ++ "-a-0" },
        .{ .name = "docs", .table_backup_id = attempt ++ "-t-1", .artifact_backup_id = attempt ++ "-a-1" },
    };
    const manifest: backups.ClusterBackupManifest = .{ .backup_id = published.backup_id, .location = published.location, .timestamp = "now", .antfly_version = "test", .expected_table_count = 2, .completed_table_count = 2, .tables = &tables };
    try session.requireAggregate(&manifest, .publishing);
    try session.requirePublication(published, &manifest);
    var changed = published;
    changed.seals = &.{};
    try std.testing.expectEqual(session.plan_digest, try changed.planDigest(a));
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(changed, &manifest));
    var other = receipt;
    other.handle.digest[0] ^= 1;
    changed.seals = &.{other};
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(changed, &manifest));
    changed = published;
    changed.revision -= 1;
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(changed, &manifest));
    changed = published;
    changed.state.phase = .exporting;
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(changed, &manifest));
    tables[0].artifact_backup_id = attempt ++ "-a-1";
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(published, &manifest));
    tables[0].artifact_backup_id = attempt ++ "-a-0";
    tables[1].table_backup_id = attempt ++ "-t-2";
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(published, &manifest));
    tables[1].table_backup_id = attempt ++ "-t-1";
    tables[1].artifact_backup_id = "older-capture";
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(published, &manifest));
    tables[1].artifact_backup_id = null;
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(published, &manifest));
    tables[1].artifact_backup_id = attempt ++ "-a-1";
    session.parsed.value.state.phase = .reclaiming;
    session.parsed.value.revision += 1;
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(published, &manifest));
    session.parsed.value.manifest_sha256 = @as([32]u8, @splat(4));
    try session.requirePublication(published, &manifest);
    changed = published;
    changed.revision = 0;
    try std.testing.expectError(error.BackupCohortChanged, session.requirePublication(changed, &manifest));

    var original = published;
    original.tables = published.tables[0..1];
    var retained = owner;
    retained.artifact_id = attempt ++ "-a-0";
    original.state.owners = &.{retained};
    var old = (try Session(Stored).load(a, .{ .job = original }, undefined, undefined, .{}, original.id)).?;
    defer old.deinit();
    tables[1].artifact_backup_id = null;
    tables[1].table_backup_id = attempt ++ "-t-0";
    var legacy = manifest;
    legacy.tables = tables[1..];
    legacy.expected_table_count = 1;
    legacy.completed_table_count = 1;
    try std.testing.expectError(error.BackupCohortChanged, old.requireAggregate(&legacy, .publishing));
    try old.requirePublication(original, &legacy);
    tables[1].table_backup_id = attempt ++ "-t-1";
    try std.testing.expectError(error.BackupCohortChanged, old.requirePublication(original, &legacy));
    tables[1].table_backup_id = original.backup_id;
    try old.requirePublication(original, &legacy);

    var protected = original.tables[0];
    protected.required_policy = .{ .generation = 4, .catalog_epoch = 2 };
    original.tables = &.{protected};
    var current = (try Session(Stored).load(a, .{ .job = original }, undefined, undefined, .{}, original.id)).?;
    defer current.deinit();
    try std.testing.expectError(error.BackupCohortChanged, current.requirePublication(original, &legacy));
    tables[1].artifact_backup_id = retained.artifact_id;
    try current.requirePublication(original, &legacy);
}

test "backup cohort ambiguous publication requires exact durable state without resubmission" {
    const A = std.mem.Allocator;
    const Fake = struct {
        writes_count: usize = 0,
        reads_count: usize = 0,
        first_read_deadline: ?u64 = null,
        last_read_deadline: ?u64 = null,
        observed: ?cohort.Job = null,
        delayed: ?cohort.Job = null,
        revoke_read: ?*std.atomic.Value(bool) = null,
        read_failure: ?anyerror = null,
        failure: ?anyerror = error.MetadataMutationOutcomeUnknown,
        expected_revision: u64 = 7,

        fn compareAndSetBackupCohort(self: *@This(), _: A, req: anytype, _: operation.RequestContext) !void {
            self.writes_count += 1;
            try std.testing.expectEqual(self.expected_revision, req.expected_revision);
            if (self.failure) |err| return err;
        }

        fn getBackupCohort(self: *@This(), alloc: A, id: u64, context: operation.RequestContext) !?[]u8 {
            if (self.reads_count == 0) self.first_read_deadline = context.deadline_ns;
            self.last_read_deadline = context.deadline_ns;
            self.reads_count += 1;
            try std.testing.expectEqual(@as(u64, 1), id);
            if (self.read_failure) |err| {
                self.read_failure = null;
                return err;
            }
            if (self.revoke_read) |flag| flag.store(true, .release);
            const observed = self.observed orelse return null;
            if (self.delayed) |next_job| self.observed = next_job;
            return try std.json.Stringify.valueAlloc(alloc, observed, .{});
        }
    };
    const a = std.testing.allocator;
    const job: cohort.Job = .{
        .id = 1,
        .revision = 7,
        .attempt_id = "original",
        .backup_id = "backup",
        .location = "file:///fixture",
        .connection = "default",
        .tables = &.{.{ .table_id = 1, .name = "docs", .definition = @splat(1), .schema_only = true }},
        .state = .{ .phase = .exporting, .metadata_digest = @splat(2), .owners = &.{} },
    };
    const json = try std.json.Stringify.valueAlloc(a, job, .{});
    defer a.free(json);
    var fake: Fake = .{};
    var session: Session(*Fake) = .{
        .alloc = a,
        .source = &fake,
        .read = undefined,
        .write = undefined,
        .request = .{},
        .parsed = try std.json.parseFromSlice(cohort.Job, a, json, .{}),
        .seal_capacity = &.{},
        .plan_digest = try job.planDigest(a),
    };
    defer session.deinit();
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, session.exported());
    fake.observed = job;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, session.exported());
    fake.observed.?.revision = 8;
    fake.observed.?.state.phase = .publishing;
    fake.observed.?.attempt_id = "different";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, session.exported());
    fake.observed.?.attempt_id = job.attempt_id;
    fake.observed.?.state.metadata_digest = @splat(3);
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, session.exported());
    fake.observed.?.state.metadata_digest = job.state.metadata_digest;
    fake.failure = error.MetadataMutationNotApplied;
    try std.testing.expectError(error.MetadataMutationNotApplied, session.exported());
    try std.testing.expectEqual(@as(u64, 7), session.parsed.value.revision);
    try std.testing.expectEqual(.exporting, session.parsed.value.state.phase);
    fake.failure = error.MetadataMutationOutcomeUnknown;
    fake.delayed = fake.observed;
    fake.observed = job;
    // The replacement voter can be reachable before its catalog is readable.
    // It then observes the predecessor before the publishing CAS becomes visible.
    fake.read_failure = error.MetadataSnapshotUnavailable;
    try session.exported();
    try std.testing.expectEqual(@as(u64, 8), session.parsed.value.revision);
    try std.testing.expectEqual(.publishing, session.parsed.value.state.phase);
    try std.testing.expectEqual(@as(usize, 6), fake.writes_count);
    try std.testing.expectEqual(@as(usize, 13), fake.reads_count);
    fake.observed.?.id = 2;
    try std.testing.expectError(error.InvalidBackupCohort, Session(*Fake).load(a, &fake, undefined, undefined, .{}, 1));

    // Losing the assignment during the confirming read cannot authorize
    // advancement, even when the exact expected admission has committed.
    var initial = job;
    initial.revision = 1;
    var stopped = std.atomic.Value(bool).init(false);
    var rotated: Fake = .{ .observed = initial, .expected_revision = 0, .revoke_read = &stopped };
    const owner = operation.RequestContext{ .cancellation = .fromAtomic(&stopped) };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Session(*Fake).submitAdmission(a, &rotated, undefined, undefined, owner, initial));
    try std.testing.expectError(error.Canceled, Session(*Fake).load(a, &rotated, undefined, undefined, owner, initial.id));
    try std.testing.expectEqual(@as(usize, 1), rotated.reads_count);
    try std.testing.expectEqual(@as(usize, 1), rotated.writes_count);
    rotated.observed = null;
    stopped.store(false, .release);
    try std.testing.expectError(error.Canceled, Session(*Fake).load(a, &rotated, undefined, undefined, owner, initial.id));
    try std.testing.expectEqual(@as(usize, 2), rotated.reads_count);

    const deadline = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s;
    var shorter: Fake = .{ .expected_revision = 0, .observed = initial };
    var recovered = try Session(*Fake).submitAdmission(a, &shorter, undefined, undefined, .{ .deadline_ns = deadline }, initial);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(?u64, deadline), shorter.first_read_deadline);
    try std.testing.expectEqual(shorter.first_read_deadline, recovered.request.deadline_ns);
    try std.testing.expectEqual(@as(usize, 1), shorter.writes_count);

    for ([_]?anyerror{ null, error.MetadataMutationOutcomeUnknown }) |reply| {
        var cold: Fake = .{
            .failure = reply,
            .expected_revision = 0,
            .read_failure = error.MetadataLinearizableReadTimeout,
            .observed = initial,
        };
        var admitted = try Session(*Fake).submitAdmission(a, &cold, undefined, undefined, .{}, initial);
        defer admitted.deinit();
        try std.testing.expectEqualStrings(initial.attempt_id, admitted.parsed.value.attempt_id);
        // Losing the first read must not buy a second catalog budget. A
        // confirmed backup keeps the original deadline for later phases.
        const cutoff = cold.first_read_deadline orelse return error.MissingObservationDeadline;
        try std.testing.expectEqual(cold.first_read_deadline, cold.last_read_deadline);
        try std.testing.expect(cutoff <= LookupBudget.start(LookupBudget.catalog_timeout_ms).cutoff.?);
        try std.testing.expectEqual(@as(?u64, null), admitted.request.deadline_ns);
        try std.testing.expectEqual(@as(usize, 1), cold.writes_count);
        try std.testing.expectEqual(@as(usize, 2), cold.reads_count);

        cold.observed.?.attempt_id = "other";
        try std.testing.expectError(reply orelse error.BackupCohortChanged, Session(*Fake).submitAdmission(a, &cold, undefined, undefined, .{}, initial));
        try std.testing.expectEqual(@as(usize, 2), cold.writes_count);
        try std.testing.expectEqual(@as(usize, 3), cold.reads_count);

        cold.observed = initial;
        cold.read_failure = error.Forbidden;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Session(*Fake).submitAdmission(a, &cold, undefined, undefined, .{}, initial));
        try std.testing.expectEqual(@as(usize, 3), cold.writes_count);
        try std.testing.expectEqual(@as(usize, 4), cold.reads_count);
    }
}
