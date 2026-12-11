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

//! Apply drops its pins without taking the registry lock. The caller holds
//! that lock while accounting for releases or deciding exclusive admission.
const std = @import("std");

pub fn account(active: *usize, pending: *std.atomic.Value(usize)) void {
    const released = pending.swap(0, .acq_rel);
    std.debug.assert(released <= active.*);
    active.* -= released;
}

pub fn solePreparationPin(active: *usize, pending: *std.atomic.Value(usize)) bool {
    std.debug.assert(active.* != 0);
    if (active.* > 1 and pending.load(.acquire) != 0) account(active, pending);
    return active.* == 1;
}

test "publication waits for a live pin and accepts the final deferred release once" {
    var active: usize = 4; // Preparation, a reader, and two apply pins.
    var pending = std.atomic.Value(usize).init(1);
    try std.testing.expect(!solePreparationPin(&active, &pending));
    active -= 1; // The reader finishes.
    try std.testing.expect(!solePreparationPin(&active, &pending));
    _ = pending.fetchAdd(1, .release);
    try std.testing.expect(solePreparationPin(&active, &pending));
    account(&active, &pending); // Late control worker.
    try std.testing.expectEqual(@as(usize, 1), active);
}
