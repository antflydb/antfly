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

pub const std = @import("std");
const cli = @import("io.zig");
pub const antfly_client = @import("antfly-client");
pub const platform_time = @import("antfly_platform").time;

pub const restore_poll_interval_ms: u64 = 1000;
pub const restore_poll_ambiguous_grace_polls: u8 = 5;
pub const RestorePollDisposition = enum { use_data, retry, invalid };
const RestoreResponse = antfly_client.openapi.ApiResponse(antfly_client.types.RestoreJob);

/// A detached lookup and all later polls share one deadline. For a new
/// restore, waiting starts once the admission response is available.
pub const WaitBudget = struct {
    started_ns: u64,
    timeout_ns: u64,

    pub fn start(timeout_ms: u64) WaitBudget {
        return .{
            .started_ns = platform_time.monotonicNs(),
            .timeout_ns = timeout_ms *| std.time.ns_per_ms,
        };
    }

    pub fn remainingNsAt(self: WaitBudget, now_ns: u64) error{RestoreWaitTimeout}!u64 {
        const elapsed_ns = now_ns -| self.started_ns;
        if (elapsed_ns >= self.timeout_ns) return error.RestoreWaitTimeout;
        return self.timeout_ns - elapsed_ns;
    }

    fn pause(self: WaitBudget, io: std.Io) !void {
        const poll_ns = restore_poll_interval_ms * std.time.ns_per_ms;
        const delay_ns = @min(poll_ns, try self.remainingNsAt(platform_time.monotonicNs()));
        io.sleep(std.Io.Duration.fromNanoseconds(@intCast(delay_ns)), .awake) catch return error.RestoreWaitInterrupted;
    }

    /// The first detached GET can reach a lagging follower too. A valid
    /// observation or a permanent error ends this consecutive retry window.
    pub fn lookup(self: WaitBudget, client: *antfly_client.AntflyClient, io: std.Io, job_id: []const u8) !RestoreResponse {
        var poll_state = RestorePollState{};
        while (true) {
            var response = try self.fetch(client, job_id);
            if (poll_state.observe(response.status_code, response.data != null) != .retry) return response;
            response.deinit();
            try self.pause(io);
        }
    }

    fn fetch(self: WaitBudget, client: *antfly_client.AntflyClient, job_id: []const u8) !RestoreResponse {
        const left_ns = try self.remainingNsAt(platform_time.monotonicNs());
        // httpx uses zero to disable its timeout. Round up, then enforce
        // the precise deadline again after receiving and decoding the body.
        const left_ms = 1 + (left_ns - 1) / std.time.ns_per_ms;
        var response = client.getRestoreJobResponseWithTimeout(job_id, left_ms) catch |err| {
            if (err == error.Timeout) return error.RestoreWaitTimeout;
            _ = try self.remainingNsAt(platform_time.monotonicNs());
            return err;
        };
        errdefer response.deinit();
        _ = try self.remainingNsAt(platform_time.monotonicNs());
        return response;
    }
};

pub const RestorePollState = struct {
    consecutive_ambiguous_polls: u8 = 0,

    pub fn observe(self: *RestorePollState, status_code: u16, has_data: bool) RestorePollDisposition {
        if (has_data) {
            self.consecutive_ambiguous_polls = 0;
            return .use_data;
        }

        return switch (status_code) {
            // Explicitly transient responses reset the bounded ambiguity
            // streak. The overall restore timeout still bounds retries.
            408, 429, 502, 503, 504 => blk: {
                self.consecutive_ambiguous_polls = 0;
                break :blk .retry;
            },
            // A follower can briefly lack a newly committed job, and an
            // upstream can emit a short 500 burst. Bound only consecutive
            // ambiguous observations so a late blip does not terminate an
            // otherwise healthy long-running restore.
            404, 500 => blk: {
                if (self.consecutive_ambiguous_polls >= restore_poll_ambiguous_grace_polls) break :blk .invalid;
                self.consecutive_ambiguous_polls += 1;
                break :blk .retry;
            },
            else => .invalid,
        };
    }
};

fn waitForAcceptedRestore(
    client: *antfly_client.AntflyClient,
    io: std.Io,
    initial: antfly_client.types.RestoreJob,
    budget: WaitBudget,
) !RestoreResponse {
    while (true) {
        var response = try budget.lookup(client, io, initial.job_id);
        const job = if (response.data) |*data| data.value else return response;
        antfly_client.AntflyClient.verifyRestoreProgress(initial, job) catch |err| {
            response.deinit();
            return err;
        };
        if (isTerminalRestorePhase(job.phase)) return response;
        response.deinit();
        try budget.pause(io);
    }
}

pub fn writeRestoreResponse(
    allocator: std.mem.Allocator,
    io: std.Io,
    client: *antfly_client.AntflyClient,
    accepted: *RestoreResponse,
    budget: ?WaitBudget,
) !void {
    cli.expectHttpSuccess(accepted.*);
    const initial = if (accepted.data) |*data| data.value else return error.InvalidRestoreResponse;
    if (budget == null or isTerminalRestorePhase(initial.phase)) {
        try cli.writeJson(allocator, io, initial);
        return restorePhaseResult(initial.phase);
    }

    var terminal = waitForAcceptedRestore(client, io, initial, budget.?) catch |err| {
        try cli.writeJson(allocator, io, initial);
        return err;
    };
    defer terminal.deinit();
    if (terminal.data == null) try cli.writeJson(allocator, io, initial);
    cli.expectHttpSuccess(terminal);
    const job = if (terminal.data) |*data| data.value else return error.InvalidRestoreResponse;
    try cli.writeJson(allocator, io, job);
    return restorePhaseResult(job.phase);
}

fn isTerminalRestorePhase(phase: []const u8) bool {
    return std.mem.eql(u8, phase, "succeeded") or std.mem.eql(u8, phase, "failed") or std.mem.eql(u8, phase, "cancelled");
}

fn restorePhaseResult(phase: []const u8) !void {
    if (std.mem.eql(u8, phase, "failed")) return error.RestoreJobFailed;
    if (std.mem.eql(u8, phase, "cancelled")) return error.RestoreJobCancelled;
}
