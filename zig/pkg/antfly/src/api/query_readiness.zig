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

//! Bound readiness polling to a single retained snapshot per dispatch.
//! A failed attempt may already have published a cursor on some shards.
const std = @import("std");

pub const Readiness = struct {
    captured: bool = false,

    pub fn canRetry(self: Readiness, timeout_ns: u64) bool {
        return timeout_ns != 0 and !self.captured;
    }
};

test "one failed retained query cannot consume the cursor pool" {
    var state: Readiness = .{};
    try std.testing.expect(state.canRetry(5000));
    try std.testing.expect(!state.canRetry(0));
    var cuts: usize = 0;
    while (cuts < 64) {
        cuts += 1;
        state.captured = true;
        if (!state.canRetry(5000)) break;
    }
    try std.testing.expectEqual(@as(usize, 1), cuts);
}
