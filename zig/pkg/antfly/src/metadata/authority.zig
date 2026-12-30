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

pub const MutationOutcome = enum { unknown, not_applied };

pub const unavailable_message = "metadata authority unavailable";
const retryable = [_]anyerror{
    error.MetadataTopologyNotSubmitted,
    error.NotLeader,
    error.ProposalDropped,
    error.LeaderTransferInProgress,
    error.MetadataLinearizableReadTimeout,
    error.MetadataSnapshotHeadMismatch,
    error.MetadataSnapshotUnavailable,
    error.ReconcileLeaseNotHeld,
    error.NativeRestoreIdentityProtocolUnavailable,
};

/// Metadata operations that lost their linearizable authority may be retried
/// against the current leader. Keep this classification shared so embedded,
/// public HTTP, and metadata HTTP paths expose the same availability contract.
pub fn isRetryableError(err: anyerror) bool {
    return std.mem.indexOfScalar(anyerror, &retryable, err) != null;
}

/// Recognize the authority diagnostic only. A mutating caller must
/// independently establish non-admission before acting on it.
pub fn isAuthorityUnavailable(status: u16, body: []const u8) bool {
    if (status != 503) return false;
    if (std.mem.eql(u8, body, unavailable_message)) return true;
    inline for (retryable) |err| {
        if (std.mem.eql(u8, body, @errorName(err))) return true;
    }
    return false;
}

/// Side-effecting clients may replay a mutation only when validation or
/// consensus rejected it before assigning a log index. Keep this deliberately narrower than the
/// general authority retry set: read timeouts and reconcile-lease failures do
/// not prove that a preceding mutation was never admitted.
pub fn isMutationNotAdmittedError(err: anyerror) bool {
    return switch (err) {
        error.MetadataTopologyNotSubmitted,
        error.NotLeader,
        error.ProposalDropped,
        error.LeaderTransferInProgress,
        => true,
        else => false,
    };
}

/// Only for snapshot, lease and placement checks before the first topology
/// mutation (including node registration). A lease renewal can itself have
/// committed, but no command for this transition has been submitted.
pub fn beforeTopologyIntent(err: anyerror) anyerror {
    return switch (err) {
        error.ReconcileLeaseNotHeld,
        error.MetadataLinearizableReadTimeout,
        error.MetadataSnapshotHeadMismatch,
        error.MetadataSnapshotUnavailable,
        => error.MetadataMutationNotApplied,
        else => err,
    };
}

/// Once an earlier step in a compound metadata operation may have been
/// admitted, a later pre-admission rejection no longer proves that the whole
/// HTTP mutation is safe to replay. A later command proven not applied also
/// says nothing about the earlier prefix. Preserve that distinction so
/// transport adapters cannot accidentally emit the strong non-admission
/// contract for a partially completed operation.
pub fn afterPossibleAdmission(err: anyerror) anyerror {
    return if (isMutationNotAdmittedError(err) or err == error.MetadataMutationNotApplied)
        error.MetadataMutationOutcomeUnknown
    else
        err;
}

test "metadata authority retry classification is fail closed" {
    for ([_]anyerror{ error.ReconcileLeaseNotHeld, error.MetadataLinearizableReadTimeout, error.MetadataSnapshotHeadMismatch, error.MetadataSnapshotUnavailable }) |err| {
        try std.testing.expectEqual(error.MetadataMutationNotApplied, beforeTopologyIntent(err));
        try std.testing.expect(!isMutationNotAdmittedError(err));
        try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, afterPossibleAdmission(beforeTopologyIntent(err)));
    }
    for ([_]anyerror{ error.NotLeader, error.MetadataProposalApplyTimeout, error.MetadataMutationOutcomeUnknown, error.Canceled, error.InvalidCatalogRecord }) |err|
        try std.testing.expectEqual(err, beforeTopologyIntent(err));
    try std.testing.expect(isRetryableError(error.NotLeader));
    try std.testing.expect(isRetryableError(error.ProposalDropped));
    try std.testing.expect(isRetryableError(error.LeaderTransferInProgress));
    try std.testing.expect(isRetryableError(error.MetadataLinearizableReadTimeout));
    try std.testing.expect(isRetryableError(error.MetadataSnapshotHeadMismatch));
    try std.testing.expect(isRetryableError(error.MetadataSnapshotUnavailable));
    try std.testing.expect(!isMutationNotAdmittedError(error.MetadataSnapshotUnavailable));
    try std.testing.expect(isRetryableError(error.ReconcileLeaseNotHeld));
    try std.testing.expect(isRetryableError(error.NativeRestoreIdentityProtocolUnavailable));
    try std.testing.expect(!isRetryableError(error.InvalidArguments));
    try std.testing.expect(!isRetryableError(error.OutOfMemory));
}

test "metadata mutation non-admission classification excludes ambiguous authority failures" {
    try std.testing.expect(isMutationNotAdmittedError(error.NotLeader));
    try std.testing.expect(isMutationNotAdmittedError(error.ProposalDropped));
    try std.testing.expect(isMutationNotAdmittedError(error.LeaderTransferInProgress));
    try std.testing.expect(!isMutationNotAdmittedError(error.MetadataLinearizableReadTimeout));
    try std.testing.expect(!isMutationNotAdmittedError(error.ReconcileLeaseNotHeld));
    try std.testing.expect(!isMutationNotAdmittedError(error.OutOfMemory));
    try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, afterPossibleAdmission(error.NotLeader));
    try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, afterPossibleAdmission(error.MetadataMutationNotApplied));
    try std.testing.expectEqual(error.OutOfMemory, afterPossibleAdmission(error.OutOfMemory));
}

/// Leadership preparation rebuilds the durable restore queue before dispatching
/// the public request. Its own writes may be ambiguous, but no user mutation has
/// run, so a later request may safely retry preparation from committed state.
/// Do not use this broader set for errors from the dispatched request itself.
pub fn isRetryableLeadershipPreparationError(err: anyerror) bool {
    return isRetryableError(err) or switch (err) {
        error.MetadataProposalSuperseded,
        error.MetadataProposalApplyTimeout,
        error.MetadataMutationOutcomeUnknown,
        => true,
        else => false,
    };
}

test "restore leadership preparation retries ambiguity without permitting mutation replay" {
    for ([_]anyerror{ error.MetadataProposalSuperseded, error.MetadataProposalApplyTimeout, error.MetadataMutationOutcomeUnknown }) |err| {
        try std.testing.expect(isRetryableLeadershipPreparationError(err));
        try std.testing.expect(!isRetryableError(err));
        try std.testing.expect(!isMutationNotAdmittedError(err));
    }
    try std.testing.expect(!isRetryableLeadershipPreparationError(error.CorruptRestoreJobStore));
    try std.testing.expect(!isRetryableLeadershipPreparationError(error.RestoreJobPersistenceUnavailable));
}

/// The restore worker can lose its authority between routing and a job
/// lookup. Only read requests can be retried on this evidence alone.
pub fn retryRestoreRead(is_get: bool, err: anyerror) bool {
    return is_get and (err == error.CatalogPublicationProofPending or isRetryableError(err));
}

test "restore polls retry incomplete catalog proofs without allowing mutation replay" {
    for ([_]anyerror{ error.CatalogPublicationProofPending, error.MetadataSnapshotUnavailable, error.NotLeader }) |err| {
        try std.testing.expect(retryRestoreRead(true, err));
        try std.testing.expect(!retryRestoreRead(false, err));
    }
    try std.testing.expect(!retryRestoreRead(true, error.CorruptRestoreJobStore));
    try std.testing.expect(!retryRestoreRead(true, error.MetadataMutationOutcomeUnknown));
}
