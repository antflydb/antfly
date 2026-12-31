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

//! Data-only terminal SQL session completion rules.
//! Kept independent of API coordination and storage-owner clients.
const registry = @import("../system_catalog/prepared_transactions.zig");

/// A ready local delivery receipt is not the physical participant ACK.
/// The existing canonical handoff deletes the retained operation only AFTER
/// native peer/coordinator ACKs. Keep the indexing-only early scope release.
pub fn sessionRequiresPhysicalRecovery(progress: registry.CommitProgress, record: registry.Record) bool {
    if (record.phase == .retired) return false;
    return progress != .indexing or record.phase != .resolved or
        record.native_lock_releases != record.nativeLockMask();
}

/// This path already owns an immutable purpose and terminal decision. An
/// uncertain phase-two ACK or bounded recovery yield remains pending under
/// that SAME identity; it never authorizes another SQL submission.
pub fn sessionPhysicalRecoveryFailure(err: anyerror) anyerror {
    return switch (err) {
        // A concurrent metadata publication can supersede the exact
        // prefix of the phase-two ACK. Reobserve the retained seal under
        // the same deadline before advancing the existing operation.
        // A concurrent handoff removes the operation. Only the next
        // authenticated observation of the sealed receipt can prove it.
        error.SqlPreparedTransactionNotFound,
        error.MetadataMutationNotApplied,
        error.CatalogGenerationChanged,
        error.CommitDecisionUnknown,
        => error.MetadataMutationOutcomeUnknown,
        else => err,
    };
}

/// The driver supplies authenticated retained-state observation and one existing
/// recovery quantum. There is deliberately no SQL execution or plan-refresh
/// callback. The outer budget covers multiple bounded delivery attempts.
pub fn drainSealedSession(driver: anytype) !void {
    var quanta: u8 = 0;
    while (true) {
        try driver.check();
        const complete = driver.step() catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => false,
            // A participant pass may have a shorter deadline than the
            // owning command. Only reobserve the same durable seal while
            // the original budget and cancellation token still permit it.
            error.DeadlineExceeded => {
                try driver.check();
                try driver.pause();
                continue;
            },
            else => return err,
        };
        if (complete) return;
        quanta += 1;
        if (quanta == 8) {
            try driver.pause();
            quanta = 0;
        }
    }
}

test "SQL implicit abort rejoins exact owned terminal abort after sealed rejection and multiple release quanta" {
    const std = @import("std");
    const Driver = struct {
        expected: [16]u8 = @splat(7),
        retained: [16]u8 = @splat(7),
        calls: usize = 0,
        pauses: usize = 0,
        checks: usize = 0,
        release_quanta: usize = 0,
        canceled: bool = false,
        unknown: bool = false,
        committed: bool = false,
        acknowledged: bool = false,
        lose_reply: bool = true,
        lost_handoff: bool = false,
        timed_out_pass: bool = false,
        expired: bool = false,
        expire_during_pass: bool = false,
        replace_after_handoff: bool = false,
        pub fn check(self: *@This()) !void {
            self.checks += 1;
            if (self.canceled or self.checks > 40) return error.Canceled;
            if (self.expired) return error.DeadlineExceeded;
        }
        pub fn step(self: *@This()) !bool {
            self.calls += 1;
            if (!std.mem.eql(u8, &self.expected, &self.retained)) return error.ExternalTransactionDecisionChanged;
            if (self.acknowledged) return true;
            if (self.timed_out_pass and self.calls == 1) {
                if (self.replace_after_handoff) self.retained = @splat(8);
                if (self.expire_during_pass) self.expired = true;
                return error.DeadlineExceeded;
            }
            if (self.lost_handoff and self.calls == 1) {
                if (self.replace_after_handoff) self.retained = @splat(8);
                return sessionPhysicalRecoveryFailure(error.SqlPreparedTransactionNotFound);
            }
            if (self.unknown) return error.MetadataMutationOutcomeUnknown;
            if (!self.committed) self.release_quanta += 1;
            if (self.release_quanta == 2) return sessionPhysicalRecoveryFailure(error.MetadataMutationNotApplied);
            if (self.lose_reply and self.release_quanta == 5) {
                self.lose_reply = false;
                return error.MetadataMutationOutcomeUnknown;
            }
            if (self.committed or self.release_quanta == 19) self.acknowledged = true;
            return false;
        }
        pub fn pause(self: *@This()) !void {
            self.pauses += 1;
        }
    };
    // A definite rejected admission still has more than one full work quantum
    // of retained native locks. Lost replies never mean completion by absence.
    try std.testing.expectEqual(error.ExternalTransactionDecisionChanged, sessionPhysicalRecoveryFailure(error.ExternalTransactionDecisionChanged));
    var rejected: Driver = .{};
    try drainSealedSession(&rejected);
    try std.testing.expectEqual(@as(usize, 19), rejected.release_quanta);
    try std.testing.expectEqual(@as(usize, 20), rejected.calls);
    try std.testing.expectEqual(@as(usize, 2), rejected.pauses);
    try std.testing.expect(rejected.acknowledged);
    var unknown: Driver = .{ .unknown = true };
    try std.testing.expectError(error.Canceled, drainSealedSession(&unknown));
    try std.testing.expect(!unknown.acknowledged and unknown.release_quanta == 0);
    var committed: Driver = .{ .committed = true };
    try drainSealedSession(&committed);
    try std.testing.expect(committed.committed and committed.acknowledged);
    try std.testing.expectEqual(@as(usize, 0), committed.release_quanta);
    // Losing the retained row between a sealed cut and a recovery call
    // requires a new receipt observation, including another seal check.
    var rejoin: Driver = .{ .committed = true, .lost_handoff = true };
    try drainSealedSession(&rejoin);
    try std.testing.expect(rejoin.acknowledged);
    try std.testing.expectEqual(3, rejoin.calls);
    var replaced: Driver = .{ .committed = true, .lost_handoff = true, .replace_after_handoff = true };
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, drainSealedSession(&replaced));
    try std.testing.expect(!replaced.acknowledged);
    // A two-second participant delivery pass can expire before the
    // caller's budget. Retry observation, including the seal check.
    var delayed: Driver = .{ .timed_out_pass = true };
    try drainSealedSession(&delayed);
    try std.testing.expect(delayed.acknowledged);
    try std.testing.expectEqual(19, delayed.release_quanta);
    var changed: Driver = .{ .timed_out_pass = true, .replace_after_handoff = true };
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, drainSealedSession(&changed));
    try std.testing.expectEqual(0, changed.release_quanta);
    var expired: Driver = .{ .timed_out_pass = true, .expire_during_pass = true };
    try std.testing.expectError(error.DeadlineExceeded, drainSealedSession(&expired));
    try std.testing.expectEqual(1, expired.calls);
    var foreign: Driver = .{ .retained = @splat(8) };
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, drainSealedSession(&foreign));
    try std.testing.expectEqual(@as(usize, 0), foreign.release_quanta);
    var canceled: Driver = .{ .canceled = true };
    try std.testing.expectError(error.Canceled, drainSealedSession(&canceled));
    try std.testing.expectEqual(@as(usize, 0), canceled.calls);
}

/// Completion is observed from the same durable Session cut as its retained
/// immutable seal, including after acknowledgement. Admission getters reject
/// those terminal records and therefore cannot establish this proof.
pub const SealedOutcome = enum { unknown, aborted, committed, committed_pending, committed_repair_required };

/// Decision and physical release must come from one immutable session read.
/// A later read can fail even after the exact receipt was acknowledged.
pub const SealedObservation = struct {
    outcome: SealedOutcome = .unknown,
    acknowledged: bool = false,

    pub fn fromSession(state: anytype, expected_seal: []const u8) SealedObservation {
        const outcome = sealedTerminalOutcome(state, expected_seal);
        if (outcome == .unknown) return .{};
        return .{ .outcome = outcome, .acknowledged = state.external_receipt_acknowledged };
    }
};

pub fn sealedTerminalOutcome(state: anytype, expected_seal: []const u8) SealedOutcome {
    const std = @import("std");
    const seal = state.external_preparation orelse return .unknown;
    if (!std.mem.eql(u8, seal, expected_seal)) return .unknown;
    if (state.terminal_abort) return if (state.terminal_commit == null) .aborted else .unknown;
    const terminal = state.terminal_commit orelse return .unknown;
    return switch (terminal.status) {
        .committed => if (terminal.repair_required) .committed_repair_required else .committed,
        .committed_recovery_pending, .committed_visibility_pending => .committed_pending,
    };
}
