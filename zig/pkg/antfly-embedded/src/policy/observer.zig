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
//! installs one C-ABI table here (through `storage/engine.zig`, which
//! crosses into the engine archive when it is separate), and mechanisms ask
//! `wanted` before building inputs, then `observe`. Without a table, or
//! without a policy for the hook, a mechanism pays one atomic load and one call.
const std = @import("std");
const hooks = @import("hooks.zig");

/// Static C-ABI table the API installs. `configured` is the cheap probe a
/// mechanism asks before building inputs; `observe` evaluates them.
pub const Observer = extern struct {
    configured: *const fn (hook: u8) callconv(.c) bool,
    observe: *const fn (hook: u8, inputs: [*]const i64, len: usize) callconv(.c) void,
};

var current: std.atomic.Value(?*const Observer) = .init(null);

pub fn set(table: ?*const Observer) void {
    current.store(table, .release);
}

/// Whether a policy is installed for `id`. Mechanisms skip building inputs
/// when it is not.
pub fn wanted(id: hooks.Id) bool {
    const table = current.load(.acquire) orelse return false;
    return table.configured(@backingInt(id));
}

/// Reports a mechanism's hook input. The decision stays the mechanism's.
pub fn observe(id: hooks.Id, inputs: []const i64) void {
    const table = current.load(.acquire) orelse return;
    table.observe(@backingInt(id), inputs.ptr, inputs.len);
}

test "observer forwards only when a callback is installed" {
    const Recorder = struct {
        var calls: usize = 0;
        var last_hook: u8 = 0;
        fn configured(hook: u8) callconv(.c) bool {
            return hook == @backingInt(hooks.Id.storage_materialize);
        }
        fn record(hook: u8, _: [*]const i64, len: usize) callconv(.c) void {
            calls += 1;
            last_hook = hook;
            std.debug.assert(len == 3);
        }
    };
    const inputs = [_]i64{ 1, 2, 3 };
    try std.testing.expect(!wanted(.storage_materialize));
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 0), Recorder.calls);
    const table: Observer = .{ .configured = Recorder.configured, .observe = Recorder.record };
    set(&table);
    try std.testing.expect(wanted(.storage_materialize));
    try std.testing.expect(!wanted(.storage_split_shard));
    defer set(null);
    observe(.storage_materialize, &inputs);
    try std.testing.expectEqual(@as(usize, 1), Recorder.calls);
    try std.testing.expectEqual(@backingInt(hooks.Id.storage_materialize), Recorder.last_hook);
}
