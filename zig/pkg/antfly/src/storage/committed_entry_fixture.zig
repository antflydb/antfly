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

const std = @import("std");
const client = @import("kernel_owner_client.zig");

/// Direct compiled-owner fixtures lack MultiRaft's retained-Ready driver.
/// Mirror its transient admission classification while preserving exactly the
/// same committed body, term, and index; all semantic failures still escape.
pub fn apply(owner: *client.Owner, table: []const u8, body: []const u8, term: u64, index: u64) !client.Response {
    return applyWithin(owner, table, body, term, index, 2 * std.time.ns_per_s);
}

pub fn applyWithin(owner: *client.Owner, table: []const u8, body: []const u8, term: u64, index: u64, budget_ns: u64) !client.Response {
    if (!@import("builtin").is_test) @compileError("committed-entry replay fixture is test-only");
    const clock = @import("antfly_platform").time;
    const deadline = clock.monotonicNs() +| budget_ns;
    while (true) {
        return owner.replicatedBatchAtRaftEntryJson(table, body, term, index) catch |err| switch (err) {
            error.RaftApplyWriterUnavailable => {
                if (clock.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(2), .awake);
                continue;
            },
            else => return err,
        };
    }
}
