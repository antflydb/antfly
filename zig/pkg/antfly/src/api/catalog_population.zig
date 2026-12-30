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

//! Catalog population and native relation recovery share the same durable
//! job queue. The API has checked the caller and the execution guard. Carry
//! the assignment through the last store operation under the queue lock.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const api_operation = @import("antfly_local_sources").api_operation;
const restore_jobs = @import("restore_jobs.zig");

pub fn execute(self: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("../metadata/query_population_job.zig").Request) anyerror![]u8 {
    const control = restore_jobs.Control.fromRequest(context);
    switch (request) {
        .admit => |req| {
            try self.requireGenerationAuthority(req.destination_authorization_principal, req.table_names.?, true);
            if (req.source_kind == .empty_generation) {
                // TRUNCATE CASCADE also fences unchanged external parents.
                // Recheck their actual current ACLs at the metadata owner.
                var region = std.heap.ArenaAllocator.init(a);
                defer region.deinit();
                const scratch = region.allocator();
                const plan = try record_reader.parseFromSliceLeaky(@import("../metadata/restore_staging.zig").Plan, scratch, req.generation_plan_json.?, .{});
                const parents = try scratch.alloc([]const u8, plan.external_fk_parents.len);
                for (plan.external_fk_parents, parents) |parent, *name| name.* = parent.table.name;
                try self.requireGenerationAuthority(req.destination_authorization_principal, parents, true);
            }
            const result = try self.restore_job_store.startControlled(a, req, true, control);
            const bound = try @import("../metadata/query_population_job.zig").bindAdmission(a, self.source, context, result);
            defer switch (bound.result) {
                inline else => |bytes| a.free(bytes),
            };
            self.schedulePendingRestoreJobs() catch {};
            return std.json.Stringify.valueAlloc(a, bound, .{});
        },
        .recover_native_entry => |recovery| {
            const contract = @import("../metadata/query_population_job.zig");
            const native = recovery.entry.descriptor;
            const observed_bytes = try self.source.systemCatalog(a, context, .{ .sql_relation_boot_read = .{ .node = native.owner_node_id, .binding_table = recovery.entry.table_id } });
            defer a.free(observed_bytes);
            var observed = try record_reader.parseFromSlice(@import("../metadata/sql/relation_lifecycle/boots.zig").Observation, a, observed_bytes, .{});
            defer observed.deinit();
            if (!observed.value.registration_current or observed.value.record == null or !std.meta.eql(observed.value.record.?, recovery.boot)) return error.SqlRelationOwnerChanged;
            if (native.kind == .unlogged) {
                const actual = observed.value.initialized orelse return error.SqlRelationRecoveryIncomplete;
                if (!std.mem.eql(u8, &try actual.digest(), &try recovery.entry.initialized.?.digest()) or !actual.binding.descriptor.eql(native)) return error.SqlRelationOwnerChanged;
                @import("sql/catalog/truncate.zig").recoverNativeLoss(self, a, recovery.boot, recovery.entry, context) catch |err| switch (err) {
                    error.SqlRelationRecoveryIncomplete => return std.json.Stringify.valueAlloc(a, contract.NativeRecoveryResult{ .phase = .pending }, .{}),
                    else => return err,
                };
                // This planner's successful path still requires a later
                // canonical entry/retirement proof, never admission alone.
                return std.json.Stringify.valueAlloc(a, contract.NativeRecoveryResult{ .phase = .pending }, .{});
            }
            @import("sql/catalog/temporary_lifecycle.zig").retireLostNativeEntry(self, a, recovery.boot, recovery.entry, context) catch |err| switch (err) {
                error.SqlRelationRecoveryIncomplete => return std.json.Stringify.valueAlloc(a, contract.NativeRecoveryResult{ .phase = .pending }, .{}),
                else => return err,
            };
            // TEMP helper returns only after the exact canonical scope
            // checkpoint proves this entry irreversibly retired.
            return std.json.Stringify.valueAlloc(a, contract.NativeRecoveryResult{ .phase = .retired }, .{});
        },
        .cancel_lost_native => |lost| {
            const stages = @import("../metadata/restore_staging.zig");
            const job_wire = @import("../metadata/query_population_job.zig");
            const job_id = std.mem.readInt(u64, lost.scope.plan_id[0..8], .little);
            const bytes = (try self.restore_job_store.loadAssigned(a, job_id, control.owner)) orelse return error.RestoreStagingScopeChanged;
            defer a.free(bytes);
            var state = try record_reader.parseFromSlice(restore_jobs.JobState, a, bytes, .{ .ignore_unknown_fields = true });
            defer state.deinit();
            const actual_scope = try stages.idForAttempt(job_id, state.value.staging_attempt_id);
            if (state.value.source_kind != .query_population or !std.mem.eql(u8, &actual_scope, &lost.scope.plan_id)) return error.RestoreStagingScopeChanged;
            const raw = (try self.source.getRestoreStaging(a, actual_scope, context)) orelse return error.RestoreStagingScopeChanged;
            defer a.free(raw);
            var job = try record_reader.parseFromSlice(stages.Job, a, raw, .{ .allocate = .alloc_always });
            defer job.deinit();
            if (!std.mem.eql(u8, &job.value.plan.id, &actual_scope) or !std.mem.eql(u8, &job.value.plan_digest, &lost.scope.plan_digest) or !std.mem.eql(u8, &try job.value.plan.digest(a), &lost.scope.plan_digest) or job.value.plan.targets.len != 1) return error.RestoreStagingScopeChanged;
            const target = job.value.plan.targets[0];
            const native = target.table.sql_persistence orelse return error.InvalidSqlRelationPersistence;
            if (target.table.table_id != lost.table_id or target.ranges.len != 1 or target.native_reset != null or target.rewrite != null or target.schema_only_snapshot != null or target.source_artifacts.len != 0) return error.RestoreStagingScopeChanged;
            const observed_bytes = try self.source.systemCatalog(a, context, .{ .sql_relation_boot_read = .{ .node = native.owner_node_id, .binding_table = lost.table_id, .creation_scope = lost.scope } });
            defer a.free(observed_bytes);
            var observed = try record_reader.parseFromSlice(@import("../metadata/sql/relation_lifecycle/boots.zig").Observation, a, observed_bytes, .{});
            defer observed.deinit();
            try lost.requireObserved(target, observed.value);
            const reference: job_wire.Reference = .{ .job_id = job_id, .namespace = state.value.idempotency_namespace, .key = state.value.idempotency_key, .fingerprint = state.value.request_fingerprint, .plan_digest = lost.scope.plan_digest };
            // Only the actual metadata job owner touches its Store. The
            // standard cancellation retains its immutable principal and
            // runs the existing staged owner/cooperative cleanup lane.
            return self.executeQueryPopulationJob(a, context, .{ .cancel = reference });
        },
        .observe, .cancel => |ref| {
            const bytes = (try self.restore_job_store.loadAssigned(a, ref.job_id, control.owner)) orelse return a.dupe(u8, "null");
            defer a.free(bytes);
            var parsed = try record_reader.parseFromSlice(restore_jobs.JobState, a, bytes, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try ref.requireState(a, parsed.value);
            // A phase read needs only the immutable job identity already
            // joined by the producer. Do not decode its potentially large
            // staging plan on every status poll. Cancellation additionally
            // checks the plan before mutating that job.
            if (request == .observe) return a.dupe(u8, bytes);
            const stage_id = try @import("../metadata/restore_staging.zig").idForAttempt(ref.job_id, 1);
            const stage_bytes = (try self.source.getRestoreStaging(a, stage_id, context)) orelse return error.NotFound;
            defer a.free(stage_bytes);
            var staged = try record_reader.parseFromSlice(@import("../metadata/restore_staging.zig").Job, a, stage_bytes, .{});
            defer staged.deinit();
            if (!std.mem.eql(u8, &staged.value.plan_digest, &ref.plan_digest)) return error.IdempotencyConflict;
            const cancelled = try self.restore_job_store.cancelControlled(a, ref.job_id, control);
            self.signalRestoreRetryWakeup();
            self.schedulePendingRestoreJobs() catch {};
            return cancelled orelse a.dupe(u8, "null");
        },
    }
}
