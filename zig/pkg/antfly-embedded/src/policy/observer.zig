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

//! Where storage mechanisms report hook inputs for shadow evaluation.
//!
//! The policy registry lives with the API; storage mechanisms such as the
//! algebraic index may be compiled into a separate engine archive. The API
//! installs one C-ABI callback here (through `storage/engine.zig`, which
//! crosses into the engine archive when it is separate), and mechanisms call
//! `observe`. Without a callback, observing costs one atomic load.
const std = @import("std");
const hooks = @import("hooks.zig");

pub const Callback = *const fn (hook: u8, inputs: [*]const i64, len: usize) callconv(.c) void;

var current: std.atomic.Value(?Callback) = .init(null);

pub fn set(callback: ?Callback) void {
    current.store(callback, .release);
}

pub fn installed() bool {
    return current.load(.acquire) != null;
}

/// Reports a mechanism's hook input. The decision stays the mechanism's.
pub fn observe(id: hooks.Id, inputs: []const i64) void {
    const callback = current.load(.acquire) orelse return;
    callback(@intFromEnum(id), inputs.ptr, inputs.len);
}

test "observer forwards only when a callback is installed" {
    const Recorder = struct {
        var calls: usize = 0;
        var last_hook: u8 = 0;
        fn record(hook: u8, _: [*]const i64, len: usize) callconv(.c) void {
            calls += 1;
            last_hook = hook;
            std.debug.assert(len == 3);
        }
    };
    const inputs = [_]i64{ 1, 2, 3 };
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 0), Recorder.calls);
    set(Recorder.record);
    defer set(null);
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 1), Recorder.calls);
    try std.testing.expectEqual(@intFromEnum(hooks.Id.storage_materialize), Recorder.last_hook);
}
