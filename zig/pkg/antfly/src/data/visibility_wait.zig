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

//! Bound the visibility wait for an already-applied shard write.
const std = @import("std");
const types = @import("antfly_local_sources").storage_db_types;
const catalog = @import("../api/table_catalog.zig");

pub const VisibilityWait = struct {
    clock: catalog.RoutingBudget,
    cancellation: types.CancellationToken,

    /// Only after a confirmed apply, leave room to release the owner,
    /// serialize the pending receipt and deliver it to the forwarding peer.
    /// Owner waits yield in 50 ms slices. The transport reserve alone is
    /// also 50 ms and can be consumed by one such slice under contention.
    pub fn afterApply(budget: catalog.RoutingBudget, cancellation: types.CancellationToken) VisibilityWait {
        var clock = budget;
        if (clock.deadline_ns) |deadline| {
            const remaining = deadline -| clock.nowNs();
            const reserve = @min(remaining / 4, 250 * std.time.ns_per_ms);
            clock.deadline_ns = deadline - reserve;
        }
        return .{ .clock = clock, .cancellation = cancellation };
    }

    pub fn token(self: *const VisibilityWait) types.CancellationToken {
        return .{ .ptr = self, .is_cancelled_fn = isCancelled };
    }

    pub fn requestContext(self: *const VisibilityWait) @import("antfly_local_sources").api_operation.RequestContext {
        return .{
            .deadline_ns = self.clock.deadline_ns,
            .deadline_io = self.clock.io,
            .cancellation = self.token(),
        };
    }

    fn isCancelled(ptr: *const anyopaque) bool {
        const self: *const VisibilityWait = @ptrCast(@alignCast(ptr));
        return self.cancellation.isCancelled() or self.clock.cancellation.isCancelled() or self.expired();
    }

    fn expired(self: VisibilityWait) bool {
        const deadline = self.clock.deadline_ns orelse return false;
        return self.clock.nowNs() >= deadline;
    }

    pub fn classify(self: VisibilityWait, err: anyerror) anyerror {
        return switch (err) {
            error.Canceled, error.Cancelled, error.EnrichmentWaitCanceled => if (self.expired()) error.EnrichmentWaitTimeout else error.EnrichmentWaitCanceled,
            error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout => error.EnrichmentWaitTimeout,
            error.EnrichmentWaitTimeout, error.EnrichmentRetryInProgress, error.EnrichmentWorkerFailed => err,
            error.StorageUnavailable,
            error.StorageReadTemporarilyUnavailable,
            error.StorageBusy,
            error.StorageOwnerAdmissionPending,
            error.StorageKernelOwnerTransitionRequired,
            error.StorageKernelOwnerUnavailable,
            error.ResourceBudgetExceeded,
            error.OutOfMemory,
            => error.EnrichmentRetryInProgress,
            else => {
                std.log.warn("applied write visibility requires repair err={s}", .{@errorName(err)});
                return error.EnrichmentWorkerFailed;
            },
        };
    }
};
