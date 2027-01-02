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

//! Operator-visible state shared by the scheduler, host and management API.
const types = @import("../core/types.zig");

pub const QuarantineReason = enum {
    outbound_ready_too_large,
    apply_ready_too_large,
    persistence_ready_too_large,
};

/// Operator-visible state for a group stopped by a non-retryable host safety
/// invariant. The payload is allocation-free and remains available until an
/// explicit operator resume or group removal.
pub const GroupQuarantine = struct {
    /// Monotonic process-local incident identity used to fence operator
    /// acknowledgements. Zero is never issued.
    incident_id: u64,
    reason: QuarantineReason,
    observed_bytes: usize,
    configured_limit: usize,
    first_observed_round: u64,
    last_observed_round: u64,
    occurrences: u64 = 1,
};

pub const GroupQuarantineStatus = struct {
    group_id: types.GroupId,
    quarantine: GroupQuarantine,
    current_limit: usize,
    max_recovery_bytes: usize,
    can_resume: bool,
};

pub const ResumeQuarantineOptions = struct {
    expected_incident_id: u64,
    /// Optional one-shot allowance for this incident's retained Ready. The
    /// process-wide safety limit is never changed.
    new_limit_bytes: ?usize = null,
};
