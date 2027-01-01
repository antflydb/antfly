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

//! Storage-local dependency of a physical snapshot. Its primary transaction
//! and index readers already own the versioned data. This reference keeps
//! their backend (including the open DEK) live through the last destructor,
//! even for ranked plans which need no primary iterator. It is never a
//! logical timestamp, a distributed identifier or an admission authority.
const std = @import("std");
const Retention = @This();

pub const Readers = std.atomic.Value(usize);
pub const Stats = struct { store_id: [16]u8, readers: *Readers };

readers: ?*Readers = null,

/// The storage owner remains live through capture. Plaintext and memory
/// stores need no extra accounting. Do not retain a provider or a KEK.
pub fn capture(db: anytype) Retention {
    const backend = db.core.primary_store_owner.lsmBackend() orelse return .{};
    return backend.retainSnapshot();
}

pub fn acquire(readers: *Readers) Retention {
    _ = readers.fetchAdd(1, .monotonic);
    return .{ .readers = readers };
}

pub fn deinit(self: *Retention) void {
    const readers = self.readers orelse return;
    self.readers = null;
    // The backend may be reclaimed as soon as we release this reference.
    const previous = readers.fetchSub(1, .acq_rel);
    std.debug.assert(previous != 0);
}
