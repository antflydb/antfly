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

//! Allocation-free diagnostics owned by one inference WASM instance.
const std = @import("std");

pub const Kind = enum(u32) { none = 0, failure = 1, panic = 2 };
pub var kind: Kind = .none;
var last_message: []const u8 = "";
var panic_message: [512]u8 = undefined;

pub fn clear() void {
    last_message = "";
    kind = .none;
}

pub fn record(err: anyerror) void {
    last_message = @errorName(err);
    kind = .failure;
}

pub fn message() []const u8 {
    return last_message;
}

pub fn fail(err: anyerror) u32 {
    record(err);
    return 0;
}

fn browserPanic(text: []const u8, _: ?usize) noreturn {
    const len = @min(text.len, panic_message.len);
    @memcpy(panic_message[0..len], text[0..len]);
    last_message = panic_message[0..len];
    kind = .panic;
    @trap();
}

pub const panic = std.debug.FullPanic(browserPanic);
