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

//! Authorize a single authoritative job record, then submit a cancellation
//! against exactly that record. A failed receipt can only be resolved by
//! observing a durable result. It never starts another write.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const jobs = @import("restore_jobs.zig");
const authority = @import("../metadata/authority.zig");

pub const Outcome = union(enum) {
    current: []u8,
    missing,
    unavailable,
    unknown,
};

fn unavailable(err: anyerror) bool {
    return authority.isRetryableError(err) or switch (err) {
        error.RestoreJobPersistenceUnavailable,
        error.QuorumUnavailable,
        error.ReadSlotUnavailable,
        error.ReadApplyBudgetExhausted,
        error.RecoveryRequired,
        error.ApplicationRecoveryRequired,
        => true,
        else => false,
    };
}

pub fn execute(store: *jobs.Store, alloc: std.mem.Allocator, job_id: u64, cancel: bool, permissions: anytype) !Outcome {
    var reconcile: enum { none, rejected, uncertain } = .none;
    for (0..4) |attempt| {
        const observed = (store.observeRecord(alloc, job_id) catch |err| {
            if (reconcile == .uncertain) return .unknown;
            if (unavailable(err)) return .unavailable;
            return err;
        }) orelse return if (reconcile == .uncertain) .unknown else .missing;
        var own_record = true;
        defer if (own_record) alloc.free(observed.record);
        var state = try record_reader.parseFromSlice(jobs.JobState, alloc, observed.record, .{ .ignore_unknown_fields = true });
        defer state.deinit();
        const allowed = permissions.allows(state.value) catch |err| {
            if (reconcile == .uncertain) return .unknown;
            if (unavailable(err)) return .unavailable;
            return err;
        };
        if (!allowed) return .missing;
        if (!cancel or state.value.cancel_requested or jobs.isTerminal(state.value.phase)) {
            own_record = false;
            return .{ .current = observed.record };
        }
        switch (reconcile) {
            .uncertain => return .unknown,
            .rejected => return .unavailable,
            .none => {},
        }
        if (attempt == 3) return .unavailable;
        const result = store.cancelObserved(alloc, observed) catch |err| {
            if (err == error.RestoreJobObservationChanged) continue;
            // A proved rejection may be retried after a new authority check.
            // Even a concurrent terminal result must pass authorization.
            if (err == error.RestoreJobCommitNotApplied or err == error.RestoreJobFenced or
                err == error.MetadataMutationNotApplied or authority.isMutationNotAdmittedError(err))
            {
                reconcile = .rejected;
            } else if (err == error.MetadataMutationOutcomeUnknown or unavailable(err)) {
                reconcile = .uncertain;
            } else return err;
            continue;
        };
        return .{ .current = result };
    }
    return if (reconcile == .uncertain) .unknown else .unavailable;
}
