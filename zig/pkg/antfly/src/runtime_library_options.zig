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

//! Standard-library settings for the server's independently linked Zig archives.
//! Process entry points and external library products retain their own settings.
const std = @import("std");
const builtin = @import("builtin");

// Each archive otherwise reserves a separate 256 KiB alternate signal stack
// in every thread's static TLS block. The release server links several such
// archives. Keep Zig's full default stack for tests, safety-checked code and
// any build in which its fault handler can use it. This setting is unrelated
// to a worker's execution stack or to a guest runtime's stack.
pub const options: std.Options = if (builtin.is_test or std.debug.runtime_safety or std.debug.default_enable_segfault_handler)
    .{}
else
    .{ .signal_stack_size = null };

// StdHttpExecutor routes HTTPS through HTTPX. Only these archives use
// std.http exclusively for plain HTTP with redirects disabled.
pub const httpx_options: std.Options = blk: {
    var result = options;
    result.http_disable_tls = true;
    break :blk result;
};
