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

extern fn antfly_test_expect_error_logs(count: usize) callconv(.c) void;

/// Declares the exact number of error-level logs that the current test expects.
/// Multiple calls are additive. The custom test runner resets and verifies this
/// count at every test boundary.
pub fn expectErrorLogs(count: usize) void {
    if (count == 0) @panic("expected error log count must be greater than zero");
    antfly_test_expect_error_logs(count);
}

extern fn antfly_test_fault_log(fired: ?*const bool, line: [*]const u8, len: usize) callconv(.c) void;

/// A fault can interrupt the write either side of a publish. Only the latter
/// logs. Match one exact line after injection and always end the scope before
/// checking recovery on the same thread.
pub fn beginFaultLog(fired: *const bool, line: []const u8) void {
    if (line.len == 0 or line.len > 512) @panic("invalid fault diagnostic");
    antfly_test_fault_log(fired, line.ptr, line.len);
}

pub fn endFaultLog() void {
    antfly_test_fault_log(null, "".ptr, 0);
}
