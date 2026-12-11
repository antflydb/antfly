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

//! Eligibility and recovery-point policy for hot-standby promotion.

pub const PromotionCheck = struct {
    required_lsn: ?u64 = null,
    fencing_confirmed: bool = false,
    force: bool = false,
};

pub const PromotionMode = enum {
    blocked,
    safe,
    forced,
    lossy,
};

pub const PromotionAssessment = struct {
    required_lsn: u64,
    received_lsn: u64,
    applied_lsn: u64,
    has_required_lsn: bool,
    caught_up_to_received: bool,
    fencing_confirmed: bool,
    force: bool,
    mode: PromotionMode,
    data_loss_possible: bool,
    safe: bool,
    requires_fencing: bool,
    requires_force: bool,
    can_promote: bool,
};

pub fn assessProgress(received_lsn: u64, applied_lsn: u64, check: PromotionCheck) PromotionAssessment {
    const required_lsn = check.required_lsn orelse received_lsn;
    const has_required_lsn = received_lsn >= required_lsn;
    const caught_up_to_received = applied_lsn >= received_lsn;
    const data_loss_possible = !has_required_lsn or !caught_up_to_received or applied_lsn < required_lsn;
    const requires_fencing = !check.fencing_confirmed and !check.force;
    const requires_force = data_loss_possible and !check.force;
    const safe = check.fencing_confirmed and !data_loss_possible;
    const can_promote = !requires_fencing and !requires_force;
    return .{
        .required_lsn = required_lsn,
        .received_lsn = received_lsn,
        .applied_lsn = applied_lsn,
        .has_required_lsn = has_required_lsn,
        .caught_up_to_received = caught_up_to_received,
        .fencing_confirmed = check.fencing_confirmed,
        .force = check.force,
        .mode = promotionMode(.{
            .force = check.force,
            .data_loss_possible = data_loss_possible,
            .can_promote = can_promote,
        }),
        .data_loss_possible = data_loss_possible,
        .safe = safe,
        .requires_fencing = requires_fencing,
        .requires_force = requires_force,
        .can_promote = can_promote,
    };
}

pub fn promotionMode(input: struct {
    force: bool,
    data_loss_possible: bool,
    can_promote: bool,
}) PromotionMode {
    if (!input.can_promote) return .blocked;
    if (input.data_loss_possible) return .lossy;
    if (input.force) return .forced;
    return .safe;
}
