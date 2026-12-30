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

//! A borrowed, process-local reference to one physical storage incarnation.
//! The admitting owner stays live until the statement has taken its pin.
//! Rewrapping a DEK changes its envelope, not this incarnation. A replacement
//! backend always has a separate reader count, even for a restored copy.
const std = @import("std");

const Generation = @This();
pub const Readers = std.atomic.Value(usize);

store_id: [16]u8,
readers: *Readers,

/// The caller owns the physical DB until it has acquired the pin. A
/// memory-only primary or unprotected LSM has no key generation to hold.
pub fn fromPrimary(db: anytype) ?Generation {
    const backend = db.core.primary_store_owner.lsmBackend() orelse return null;
    return backend.statementKeyGeneration();
}

pub fn pinPrimary(db: anytype) Pin {
    const generation = fromPrimary(db) orelse return .{};
    return generation.pin();
}

/// Take one pin per admitted statement, shared by its native descendants.
/// Never copy the key, retain the wrapping provider, or look it up per page.
pub fn pin(self: @This()) Pin {
    _ = self.readers.fetchAdd(1, .monotonic);
    return .{ .generation = self };
}

pub const Pin = struct {
    generation: ?Generation = null,

    pub fn deinit(self: *Pin) void {
        const held = self.generation orelse return;
        self.generation = null;
        // The backend may be reclaimed immediately after this decrement.
        const previous = held.readers.fetchSub(1, .acq_rel);
        std.debug.assert(previous != 0);
    }
};
