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

//! Source-side split admission against an applied projection.
const std = @import("std");

/// Use the same admission rules with either storage's native projection or
/// the linked storage owner's wire projection.
pub fn Policy(comptime State: type, comptime Terminal: type, comptime Kind: type) type {
    return struct {
        pub const Plan = enum { propose, idempotent };

        pub fn plan(
            state: ?State,
            terminal: ?Terminal,
            transition_id: u64,
            attempt_epoch: u64,
            destination_group_id: u64,
            kind: Kind,
            split_key: []const u8,
        ) !Plan {
            if (terminal) |completed| {
                if (attempt_epoch < completed.attempt_epoch) return .idempotent;
                if (attempt_epoch == completed.attempt_epoch) {
                    try validateTerminalIdentity(completed, transition_id, attempt_epoch, destination_group_id, split_key);
                    return switch (kind) {
                        .prepare, .start => .idempotent,
                        .finalize => if (completed.outcome == .finalized) .idempotent else error.ConflictingSplitTransition,
                        .rollback, .cancel => if (completed.outcome == .rolled_back) .idempotent else error.ConflictingSplitTransition,
                    };
                }
            }
            const current = state orelse return switch (kind) {
                .prepare, .cancel => .propose,
                .start => error.SplitInProgress,
                .finalize, .rollback => .idempotent,
            };

            switch (kind) {
                .prepare => switch (current.phase) {
                    .none => return .propose,
                    .rolling_back => return error.SplitInProgress,
                    .prepare, .splitting, .finalizing => {
                        try validateIdentity(current, transition_id, attempt_epoch, destination_group_id, split_key);
                        return .idempotent;
                    },
                },
                .start => switch (current.phase) {
                    .prepare => {
                        try validateIdentity(current, transition_id, attempt_epoch, destination_group_id, split_key);
                        return .propose;
                    },
                    .splitting, .finalizing => {
                        try validateIdentity(current, transition_id, attempt_epoch, destination_group_id, split_key);
                        return .idempotent;
                    },
                    .none, .rolling_back => return error.SplitInProgress,
                },
                .finalize => switch (current.phase) {
                    .splitting, .finalizing => {
                        try validateIdentity(current, transition_id, attempt_epoch, destination_group_id, split_key);
                        return .propose;
                    },
                    .none => return .idempotent,
                    .prepare, .rolling_back => return error.SplitInProgress,
                },
                .rollback, .cancel => switch (current.phase) {
                    .prepare, .splitting, .finalizing, .rolling_back => {
                        try validateIdentity(current, transition_id, attempt_epoch, destination_group_id, split_key);
                        return .propose;
                    },
                    .none => return if (kind == .cancel) .propose else .idempotent,
                },
            }
        }

        pub fn validateTransfer(
            state: State,
            transition_id: u64,
            attempt_epoch: u64,
            destination_group_id: u64,
        ) !void {
            try validateIdentity(state, transition_id, attempt_epoch, destination_group_id, null);
            if (state.phase != .splitting and state.phase != .finalizing) return error.SplitInProgress;
        }

        pub fn validateObservation(
            state: State,
            transition_id: u64,
            attempt_epoch: u64,
            destination_group_id: u64,
        ) !void {
            if (state.phase == .none) return;
            try validateIdentity(state, transition_id, attempt_epoch, destination_group_id, null);
        }

        fn validateIdentity(
            state: State,
            transition_id: u64,
            attempt_epoch: u64,
            destination_group_id: u64,
            split_key: ?[]const u8,
        ) !void {
            if (state.transition_id != transition_id or state.attempt_epoch != attempt_epoch or
                state.new_shard_id != destination_group_id)
                return error.ConflictingSplitTransition;
            if (split_key) |expected| {
                if (!std.mem.eql(u8, state.split_key, expected)) return error.ConflictingSplitTransition;
            }
        }

        pub fn validateTerminalIdentity(
            terminal: Terminal,
            transition_id: u64,
            attempt_epoch: u64,
            destination_group_id: u64,
            split_key: ?[]const u8,
        ) !void {
            if (terminal.transition_id != transition_id or terminal.attempt_epoch != attempt_epoch or
                terminal.destination_group_id != destination_group_id)
                return error.ConflictingSplitTransition;
            if (split_key) |expected| {
                if (!std.mem.eql(u8, terminal.split_key, expected)) return error.ConflictingSplitTransition;
            }
        }
    };
}
