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

//! Coordinate a complete immutable export after admission. The adapter
//! reports uncertain effects separately from definite rejection.
const contract = @import("contract.zig");

comptime {
    @export(&run, .{ .name = contract.symbol, .visibility = .hidden });
}

fn run(req: *const contract.Request) callconv(.c) contract.Outcome {
    if (req.tables == 0) return .failed;
    if (req.prepare) |prepare| {
        var backoff: u32 = 25;
        while (true) switch (prepare(req.ptr)) {
            .ready => break,
            .advanced => backoff = 25,
            .waiting => if (!req.wait(req.ptr, 10)) return .failed,
            .retry_freeze => {
                if (!req.wait(req.ptr, backoff)) return .failed;
                backoff = @min(250, backoff *| 2);
            },
            else => return .failed,
        };
    }

    var partial = false;
    var uncertain = false;
    var index: usize = 0;
    while (index < req.tables) : (index +%= 1) {
        switch (req.snapshot(req.ptr, index)) {
            .durable => {},
            .missing => partial = true,
            // Still report the other requested tables. A later failure
            // cannot authorize rollback while an owner may still write.
            .uncertain => uncertain = true,
            .failed => return if (uncertain) .unknown else .failed,
            else => return .unknown,
        }
    }
    if (uncertain) return .retained;
    if (partial) return .partial;
    return switch (req.publish(req.ptr)) {
        .committed => .committed,
        .refused => .failed,
        else => .unknown,
    };
}
