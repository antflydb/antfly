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

/// Standby replay decodes native WAL batches on the server's main thread.
/// The macOS default can exhaust during a Debug build's JSON decoding.
/// Preserve the hard limit and any higher soft limit set by the operator.
pub fn reserveForReplay() void {
    if (comptime @import("builtin").os.tag != .macos) return;
    var limit = std.posix.getrlimit(.STACK) catch return;
    const desired = @min(limit.max, 32 * 1024 * 1024);
    if (limit.cur >= desired) return;
    limit.cur = desired;
    std.posix.setrlimit(.STACK, limit) catch return;
}
