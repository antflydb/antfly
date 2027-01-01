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

//! Opt-in measurement for trainers that do not publish per-step timings.
//! Drain queued setup and scoring before the first update and include the
//! last optimizer write. Never add a synchronization inside an update.
const std = @import("std");
const platform = @import("antfly_platform");
const Context = @import("../ops/cuda/context.zig").CudaContext;

pub const Window = struct {
    start: ?u64 = null,

    pub fn begin(ctx: *Context) !Window {
        if (!platform.env.getenvBoolDefault("ANTFLY_TRAIN_WINDOW", false)) return .{};
        try ctx.synchronize();
        return .{ .start = platform.time.monotonicNs() };
    }

    pub fn finish(self: Window, ctx: *Context, updates: usize) !void {
        const start = self.start orelse return;
        try ctx.synchronize();
        const elapsed = platform.time.monotonicNs() -| start;
        std.debug.print("training_window updates={d} elapsed_ns={d} peak_bytes={d}\n", .{ updates, elapsed, ctx.device_allocations.snapshot().physical_peak });
    }
};
