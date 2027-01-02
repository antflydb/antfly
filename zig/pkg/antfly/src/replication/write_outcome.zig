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

/// Local application does not prove remote standby durability. A caller
/// waiting on the latter must continue waiting or reconcile, never reissue.
pub const Outcome = enum {
    rejected,
    committed,
    applied,
    unknown,

    pub fn mayResubmit(self: Outcome) bool {
        return self == .rejected;
    }
};

// Local to one fresh, anonymous row batch. Only an explicit refusal or
// proven non-delivery can return a forwarded attempt to preparation.
pub const RowDispatch = enum {
    preparing,
    submitted,

    pub fn forwardedFailure(self: RowDispatch, err: anyerror) anyerror {
        // Only a leader refusal before dispatch permits another hop.
        if (self == .preparing and (err == error.LeaderUnavailable or err == error.GroupLeaderUnavailable)) return err;
        const classified = self.failure(err);
        return if (classified == error.PreDispatchDecisionAdmissionUnavailable) error.StorageReadTemporarilyUnavailable else classified;
    }

    pub fn failure(self: RowDispatch, err: anyerror) anyerror {
        const refusal = switch (err) {
            error.StorageBusy, error.GenerationTransitionActive, error.ReadIndexTimeout => error.PreDispatchDecisionAdmissionUnavailable,
            else => preDispatchRoutingError(err, true),
        };
        if (self == .preparing) return refusal;
        if (err == error.Timeout or err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled)
            return error.RaftBatchWriteOutcomeUnknown;
        if (refusal == err) return err;
        if (refusal == error.PreDispatchDecisionAdmissionUnavailable or refusal == error.PreDispatchCatalogGenerationChanged)
            return error.RaftBatchWriteOutcomeUnknown;
        return err;
    }
};

/// Losing a peer connection can interrupt the request or its reply. This
/// identifies a transport failure without establishing a delivery state.
pub fn isPeerConnectionFailure(err: anyerror) bool {
    return switch (err) {
        error.AddressUnavailable,
        error.ConnectionRefused,
        error.ConnectionFailed,
        error.ConnectionReset,
        error.ConnectionResetByPeer,
        error.ConnectionAborted,
        error.ConnectionClosed,
        error.HttpConnectionClosing,
        error.BrokenPipe,
        error.EndOfStream,
        error.UnexpectedEof,
        error.NotConnected,
        error.UpstreamResponseTruncated,
        error.HostUnreachable,
        error.NetworkUnreachable,
        => true,
        else => false,
    };
}

/// Classify one failed HTTP attempt before considering any prior attempts,
/// transaction state or request identity. Explicit send evidence overrides
/// the error name. Older executors can prove only a refused connection.
pub fn transportFailure(delivery: @import("antfly_local_sources").common_http_http_common.RequestDeliveryTracker.State, err: anyerror) Outcome {
    return switch (delivery) {
        .not_sent => .rejected,
        .may_have_been_sent => .unknown,
        .unknown => if (err == error.ConnectionRefused) .rejected else .unknown,
    };
}

test "transport failure preserves possible delivery even on connection refusal" {
    for ([_]anyerror{ error.Timeout, error.AddressUnavailable, error.ConnectionRefused, error.ConnectionResetByPeer, error.HttpConnectionClosing, error.UpstreamResponseTruncated, error.Canceled }) |err| {
        try std.testing.expect(transportFailure(.not_sent, err).mayResubmit());
        try std.testing.expectEqual(Outcome.unknown, transportFailure(.may_have_been_sent, err));
        try std.testing.expectEqual(err == error.ConnectionRefused, transportFailure(.unknown, err).mayResubmit());
    }
}

/// Scope this classifier to the stateless batch coordinator. Only its
/// explicit pre-dispatch and durable-abort markers permit a new attempt.
pub fn batchFailure(err: anyerror) Outcome {
    return classifyBatchFailure(err) orelse .unknown;
}

/// Null leaves validation and other application errors to the caller.
/// Transport errors during commit can occur on a later RPC even when a
/// connection attempt failed. They cannot establish non-admission.
pub fn classifyBatchFailure(err: anyerror) ?Outcome {
    if (isPeerConnectionFailure(err)) return .unknown;
    return switch (err) {
        error.TopologyChanged,
        error.PreDispatchDecisionAdmissionUnavailable,
        error.PreDispatchCatalogGenerationChanged,
        error.TransactionPrepareAbortedUnavailable,
        => .rejected,
        error.CommitVisibilityNotSatisfied,
        error.CommitPropagationIncomplete,
        error.EnrichmentWaitCanceled,
        error.EnrichmentWaitTimeout,
        error.EnrichmentRetryInProgress,
        error.EnrichmentWorkerFailed,
        => .committed,
        error.HASyncCommitWouldBlock,
        error.HASyncCommitWaitLimitExceeded,
        error.HASyncCommitWaitMissingContext,
        error.HASyncCommitWaitStandbyNotInPolicy,
        => .applied,
        // Failure to prove the abort can also mean the participant
        // reported a prior commit. Neither case permits stateless replay.
        error.AbortDecisionNotDurable,
        error.CommitDecisionUnknown,
        error.DurabilityOutcomeUnknown,
        // A lost quorum can interrupt both a read and an in-flight
        // proposal. Only the caller that observed the phase can retry it.
        error.QuorumUnavailable,
        error.CatalogOccupancyNotReady,
        error.ReadUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.RaftBatchWriteOutcomeUnknown,
        error.RaftBatchWritePartialOutcome,
        error.Timeout,
        error.DeadlineExceeded,
        error.Canceled,
        error.Cancelled,
        error.ClientShuttingDown,
        => .unknown,
        else => null,
    };
}

/// A resumed identity may have an earlier decision even if this attempt
/// failed before dispatch.
pub fn preDispatchRoutingError(err: anyerror, fresh: bool) anyerror {
    // The failed RPC looked up a route or admission cut. Only a fresh
    // request rules out an earlier attempt under the same identity.
    if (fresh and isPeerConnectionFailure(err)) return error.PreDispatchDecisionAdmissionUnavailable;
    return switch (err) {
        error.CatalogGenerationChanged => if (fresh) error.PreDispatchCatalogGenerationChanged else err,
        // A routing deadline before the first dispatch cannot leave a
        // pending mutation. A resumed request may have an earlier decision.
        error.Timeout, error.DeadlineExceeded => if (fresh) error.PreDispatchDecisionAdmissionUnavailable else err,
        error.CatalogRouteFenceUnsupported,
        error.CatalogRoutingSnapshotTimeout,
        error.CatalogRoutingUnavailable,
        error.CatalogProjectionRefreshRequired,
        error.CatalogOccupancyNotReady,
        error.MetadataSnapshotHeadMismatch,
        error.QuorumUnavailable,
        error.ReadUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.NotLeader,
        => if (fresh) error.PreDispatchDecisionAdmissionUnavailable else error.StorageReadTemporarilyUnavailable,
        else => err,
    };
}

test "stateless retry requires evidence of rejection" {
    for ([_]anyerror{ error.Timeout, error.DeadlineExceeded, error.QuorumUnavailable, error.ReadUnavailable, error.StorageReadTemporarilyUnavailable, error.CatalogOccupancyNotReady, error.AddressUnavailable, error.HttpConnectionClosing, error.ConnectionResetByPeer }) |err| {
        try std.testing.expect(batchFailure(preDispatchRoutingError(err, true)).mayResubmit());
        try std.testing.expectEqual(@as(?Outcome, .unknown), classifyBatchFailure(preDispatchRoutingError(err, false)));
        try std.testing.expect(!batchFailure(err).mayResubmit());
    }
    try std.testing.expectEqual(Outcome.committed, batchFailure(error.CommitVisibilityNotSatisfied));
    try std.testing.expectEqual(Outcome.applied, batchFailure(error.HASyncCommitWaitLimitExceeded));
    for ([_]anyerror{ error.RaftBatchWriteOutcomeUnknown, error.AbortDecisionNotDurable, error.CommitDecisionUnknown, error.DurabilityOutcomeUnknown, error.CatalogOccupancyNotReady, error.QuorumUnavailable }) |err|
        try std.testing.expectEqual(Outcome.unknown, classifyBatchFailure(err).?);
    for ([_]Outcome{ .committed, .applied, .unknown }) |stage| try std.testing.expect(!stage.mayResubmit());
}
