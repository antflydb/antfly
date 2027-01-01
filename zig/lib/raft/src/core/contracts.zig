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

//! Records and callbacks shared with application and persistence owners.
pub const types = @import("types.zig");
pub const Entry = types.Entry;
pub const ConfChange = types.ConfChange;
pub const ConfChangeV2 = types.ConfChangeV2;
pub const HardState = types.HardState;
pub const ReadState = types.ReadState;
pub const Ready = @import("ready.zig").Ready;

/// Runs synchronously on the Raft owner, at append admission. The callback must
/// be read-only. Applications can reduce their durable fence plus the retained
/// log suffix to fence membership before a barrier has reached application.
/// Supplying the entire retained suffix lets the application use its own
/// durable applied watermark (which can lead Raft's async apply acknowledgement).
pub const ProposalAdmission = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque, Context) anyerror!void,

    pub const Origin = enum { local, forwarded };

    pub const Context = struct {
        group_id: types.GroupId,
        conf_state: types.ConfState,
        applied_index: types.Index,
        pending_conf_index: types.Index,
        first_index: types.Index,
        retained_entries: []const types.Entry,
        proposed_entries: []const types.Entry,
        origin: Origin = .forwarded,
        /// Set only for an identified local proposal. Forwarding must never
        /// silently discard the identity used by the admission check.
        request_id: ?u128 = null,
    };
};
