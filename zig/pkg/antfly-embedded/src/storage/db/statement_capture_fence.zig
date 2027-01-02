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

//! Owner-local primary and replay capture leases. Clients retain only a handle.
const Admission = @import("read_session_source_types").types.snapshot_admission.SnapshotAdmission;
pub const Implementation = struct {
    owner: ?*const anyopaque = null,
    primary: Admission.CaptureLease,
    replay: Admission.CaptureLease,
    ranked_only: bool = false,

    // The pair owns the active leases. A ranked reference carries only the
    // gate identities needed for validation. It cannot authorize a generic
    // snapshot, release an individual gate, or lend a mutation lease.
    pub fn shareRanked(self: *@This()) void {
        self.primary.admission.ranked.publish(self.owner.?, &self.primary, &self.replay);
        self.ranked_only = true;
    }

    pub fn tryJoinRanked(owner: *const anyopaque, primary: *Admission, replay: *Admission) ?@This() {
        if (!primary.ranked.tryJoin(owner, replay)) return null;
        return .{
            .owner = owner,
            .primary = .{ .admission = primary, .active = false },
            .replay = .{ .admission = replay, .physical = false, .active = false },
            .ranked_only = true,
        };
    }

    pub fn permitsRanked(self: *const @This(), owner: *const anyopaque, primary: *Admission, replay: *Admission) bool {
        if (self.primary.admission != primary or self.replay.admission != replay) return false;
        return if (self.ranked_only) self.owner == owner else self.primary.active and self.replay.active;
    }

    pub fn release(self: *@This()) void {
        // Revoke the borrowed owner capability before releasing its leases.
        // A retained pointer must not authorize capture after exclusion ends.
        self.owner = null;
        if (self.ranked_only) {
            self.ranked_only = false;
            self.primary.admission.ranked.release();
            return;
        }
        self.replay.release();
        self.primary.release();
    }
};
