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

//! Managed point and range plans both use the committed voter order.
//! Cache ordinals only. Every request still resolves its own endpoints,
//! validates the current cohort and grant, and obtains a fresh read fence.
const std = @import("std");

/// Only a starting ordinal in the current metadata cut. A collision or
/// leadership change costs an extra probe. Never retain grants or URLs.
pub const VoterHints = struct {
    const Slot = std.atomic.Value(u64);
    slots: [64]Slot = @splat(.init(0)),

    fn tag(route: anytype) u64 {
        const cluster = std.hash.Wyhash.hash(route.range.group_id, &route.range.metadata_incarnation);
        return std.hash.Wyhash.hash(cluster, &route.cohort_digest) << 8;
    }

    fn slot(self: *VoterHints, route: anytype) *Slot {
        return &self.slots[@intCast(route.range.group_id % self.slots.len)];
    }

    pub fn first(self: *VoterHints, route: anytype) usize {
        const value = self.slot(route).load(.monotonic);
        const ordinal = value & 0xff;
        return if (value == (tag(route) | ordinal) and ordinal < route.replicas.len) @intCast(ordinal) else 0;
    }

    pub fn remember(self: *VoterHints, route: anytype, index: usize) void {
        if (index <= 0xff) self.slot(route).store(tag(route) | index, .monotonic);
    }
};
