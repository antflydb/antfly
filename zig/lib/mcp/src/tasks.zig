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

//! Tasks extension (`io.modelcontextprotocol/tasks`). A `tools/call` may
//! answer with a durable task instead of its result; the client then polls
//! `tasks/get`, answers `inputRequests` with `tasks/update`, and may request
//! cooperative cancellation with `tasks/cancel`. The protocol core only
//! encodes tasks; durability belongs to the `TaskProvider` implementation,
//! which must create the task before the `tools/call` response is sent.

const std = @import("std");

pub const extension_id = "io.modelcontextprotocol/tasks";
pub const max_task_id_len = 128;

pub const Status = enum {
    working,
    input_required,
    completed,
    failed,
    cancelled,

    pub fn terminal(self: Status) bool {
        return switch (self) {
            .completed, .failed, .cancelled => true,
            .working, .input_required => false,
        };
    }
};

pub const TaskError = struct {
    code: i64,
    message: []const u8,
    data: ?std.json.Value = null,
};

/// The tool result a completed task carries. Mirrors `CallToolResult` in the
/// protocol core without importing it, so this file stays standalone.
pub const ToolResult = struct {
    is_error: bool = false,
    text: []const u8 = "",
    structured: ?std.json.Value = null,
};

pub const Task = struct {
    task_id: []const u8,
    status: Status,
    status_message: ?[]const u8 = null,
    created_at_ms: u64,
    last_updated_at_ms: u64,
    /// Retention from creation. Null means the server keeps it indefinitely.
    ttl_ms: ?u64,
    poll_interval_ms: ?u64 = null,
    /// Required when `status == .completed`.
    result: ?ToolResult = null,
    /// Required when `status == .failed`; a JSON-RPC error, not `isError`.
    failure: ?TaskError = null,
    /// Present when `status == .input_required`. Keys must never be reused
    /// over the task's lifetime.
    input_requests: ?std.json.Value = null,
};

/// Printable ASCII without spaces, at most 128 bytes (Claude Code's limit,
/// which every caller should meet).
pub fn validTaskId(task_id: []const u8) bool {
    if (task_id.len == 0 or task_id.len > max_task_id_len) return false;
    for (task_id) |byte| if (byte <= 0x20 or byte >= 0x7f) return false;
    return true;
}

/// RFC 3339 UTC timestamp with millisecond precision.
pub fn formatTimestamp(buf: *[24]u8, unix_ms: u64) []const u8 {
    const seconds = unix_ms / std.time.ms_per_s;
    const millis: u16 = @intCast(unix_ms % std.time.ms_per_s);
    const epoch: std.time.epoch.EpochSeconds = .{ .secs = seconds };
    const year_day = epoch.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch.getDaySeconds();
    return std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>3}Z", .{
        year_day.year,
        month_day.month.numeric(),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
        millis,
    }) catch unreachable;
}

/// Encode the task object. `result_type` is "task" for a CreateTaskResult
/// and "complete" for a `tasks/get` result. `encode_result` turns the stored
/// tool result into its wire shape (content, isError, structuredContent).
pub fn taskValue(
    alloc: std.mem.Allocator,
    task: Task,
    result_type: []const u8,
    encoded_result: ?std.json.Value,
) !std.json.Value {
    var out = std.json.ObjectMap.empty;
    try out.put(alloc, "resultType", .{ .string = result_type });
    try out.put(alloc, "taskId", .{ .string = task.task_id });
    try out.put(alloc, "status", .{ .string = @tagName(task.status) });
    if (task.status_message) |message| try out.put(alloc, "statusMessage", .{ .string = message });
    const created = try alloc.create([24]u8);
    try out.put(alloc, "createdAt", .{ .string = formatTimestamp(created, task.created_at_ms) });
    const updated = try alloc.create([24]u8);
    try out.put(alloc, "lastUpdatedAt", .{ .string = formatTimestamp(updated, task.last_updated_at_ms) });
    try out.put(alloc, "ttlMs", if (task.ttl_ms) |ttl| .{ .integer = @intCast(@min(ttl, std.math.maxInt(i64))) } else .null);
    if (task.poll_interval_ms) |interval| try out.put(alloc, "pollIntervalMs", .{ .integer = @intCast(@min(interval, std.math.maxInt(i64))) });
    switch (task.status) {
        .completed => if (encoded_result) |result| try out.put(alloc, "result", result),
        .failed => if (task.failure) |failure| {
            var err = std.json.ObjectMap.empty;
            try err.put(alloc, "code", .{ .integer = failure.code });
            try err.put(alloc, "message", .{ .string = failure.message });
            if (failure.data) |data| try err.put(alloc, "data", data);
            try out.put(alloc, "error", .{ .object = err });
        },
        .input_required => if (task.input_requests) |requests| try out.put(alloc, "inputRequests", requests),
        .working, .cancelled => {},
    }
    return .{ .object = out };
}

test "task timestamps are RFC 3339 UTC with milliseconds" {
    var buf: [24]u8 = undefined;
    try std.testing.expectEqualStrings("1970-01-01T00:00:00.000Z", formatTimestamp(&buf, 0));
    try std.testing.expectEqualStrings("2025-11-25T10:30:00.042Z", formatTimestamp(&buf, 1764066600042));
}

test "task ids are bounded printable ASCII" {
    try std.testing.expect(validTaskId("research:0123abcd"));
    try std.testing.expect(!validTaskId(""));
    try std.testing.expect(!validTaskId("has space"));
    const long_id: [129]u8 = @splat('x');
    try std.testing.expect(!validTaskId(&long_id));
}
