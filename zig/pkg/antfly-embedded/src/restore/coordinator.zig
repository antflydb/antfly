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

//! Bounded staged restore execution. A slice resumes from the durable plan
//! and cursor. Only the adapter can admit a transition or attest a receipt.
const std = @import("std");
const contract = @import("contract.zig");
const Request = contract.Request;
const Cursor = contract.Cursor;
const Reply = contract.Reply;
const Outcome = contract.Outcome;

comptime {
    if (!@import("builtin").is_test)
        @export(&run, .{ .name = contract.symbol, .visibility = .hidden });
}

fn failure(reply: Reply) Outcome {
    return switch (reply) {
        .failed => .failed,
        .unknown => .unknown,
        else => .invalid,
    };
}

fn checkpoint(req: *const Request, cursor: Cursor, result: Outcome) Outcome {
    if (cursor.phase == req.initial.phase and cursor.owner == req.initial.owner) return result;
    var progress = cursor;
    const reply = req.execute(req.ptr, .checkpoint, &progress);
    return if (reply == .ok) result else failure(reply);
}

fn run(req: *const Request) callconv(.c) Outcome {
    // Save only a verified prefix. A receipt can commit on the last step of
    // a slice, so keep the scheduling phase distinct from the returned state.
    var observed = req.initial;
    var cursor = observed;
    const deadline = req.now(req.ptr) +| 250 * std.time.ns_per_ms;
    var i: u8 = 0;
    while (i < 64) : (i +%= 1) {
        if (i != 0 and req.now(req.ptr) >= deadline) break;
        const attempt = req.attempt(req.ptr);
        switch (attempt) {
            .failed => return .failed,
            .fenced => return .fenced,
            .active, .cancelled => {},
            else => return .invalid,
        }
        if (attempt == .cancelled or req.failed) switch (observed.phase) {
            .published, .activating, .canceling, .canceled => {},
            .importing, .validating, .cutover, .preparing_sources => {
                // Metadata may refuse cancellation after irreversible cutover.
                // Continue from its actual decision, never a speculative one.
                const reply = req.execute(req.ptr, .begin_cancel, &observed);
                if (reply != .ok) return failure(reply);
            },
            else => return .invalid,
        };
        if (observed.phase != cursor.phase) observed.owner = 0;
        cursor = observed;
        const phase = cursor.phase;
        if (@backingInt(phase) > @backingInt(contract.Phase.preparing_sources)) return .invalid;
        if (phase == .canceled) {
            const reply = req.execute(req.ptr, .resolve_canceled, &observed);
            if (reply != .ok) return failure(reply);
            return if (req.failed) .rejected else .canceled;
        }
        if (req.rewrite and (phase == .preparing_sources or phase == .importing)) {
            switch (req.execute(req.ptr, .rewrite, &observed)) {
                .ok => continue,
                .pending_pass => return .yield,
                else => |reply| return failure(reply),
            }
        }
        if (phase == .importing and req.import_window) {
            const reply = req.execute(req.ptr, .import_window, &observed);
            if (reply != .ok) return failure(reply);
            cursor.owner = observed.owner;
            continue;
        }
        if (phase == .published) {
            switch (req.execute(req.ptr, .publish_window, &observed)) {
                .advanced => {
                    cursor.owner = observed.owner;
                    continue;
                },
                .unavailable => {},
                // The catalog is already published. Even when a delivery
                // reply is lost, keep the prefix verified before this window.
                .failed, .unknown => |reply| return checkpoint(req, cursor, failure(reply)),
                else => |reply| return failure(reply),
            }
        }
        const owner_result = req.execute(req.ptr, .owner, &observed);
        cursor.owner = observed.owner;
        switch (owner_result) {
            .advanced => {
                const next, const overflow = @addWithOverflow(cursor.owner, 1);
                if (overflow != 0) return .invalid;
                cursor.owner = next;
                observed.owner = cursor.owner;
                continue;
            },
            .ok => continue,
            .drained => {},
            else => |reply| return failure(reply),
        }
        switch (phase) {
            .preparing_sources, .importing => return .validation_pending,
            .validating, .cutover, .activating => {
                const reply = req.execute(req.ptr, .advance_catalog, &observed);
                if (reply != .ok and reply != .published_request) return failure(reply);
                if (req.population and phase == .validating and reply == .published_request and observed.phase == .validating)
                    return .generation_changed;
                if (observed.phase == phase and cursor.revision == observed.revision) return .wait;
            },
            .canceling => {
                const reply = req.execute(req.ptr, .finish_cancel, &observed);
                if (reply != .ok) return failure(reply);
            },
            .published => {
                // Activate parent admissions only after all target receipts.
                // On restart ACKs are replayable until resolution is durable.
                const ack = req.execute(req.ptr, .acknowledge_parents, &observed);
                if (ack != .ok) return failure(ack);
                const reply = req.execute(req.ptr, .resolve_published, &observed);
                return if (reply == .ok) .published else failure(reply);
            },
            .canceled => return .invalid,
            else => return .invalid,
        }
    }
    return checkpoint(req, cursor, .yield);
}
