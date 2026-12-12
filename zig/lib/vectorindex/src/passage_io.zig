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

// Linux charges physical input in 512-byte sectors to the faulting/issuing
// thread. Child workers, readahead and merged device commands need separate
// device counters. Never subtract overlapping process-wide samples per query.
const std = @import("std");
const builtin = @import("builtin");
const supported = builtin.is_test and builtin.os.tag == .linux;
const Sample = struct {
    sectors: usize,
    faults: usize,
    fn take() ?Sample {
        if (!supported) return null;
        var u: std.os.linux.rusage = undefined;
        if (std.os.linux.getrusage(1, &u) != 0) return null; // RUSAGE_THREAD
        return .{ .sectors = @intCast(u.inblock), .faults = @intCast(u.majflt) };
    }
};
const Stage = enum { search, rerank, identity, projection, other };
const Counters = struct {
    bytes: usize = 0,
    faults: usize = 0,
};
const State = struct {
    active: Stage = .other,
    totals: std.enums.EnumArray(Stage, Counters) = .initFill(.{}),
    previous: Sample,
    failed: bool = false,
    fn enter(s: *State, stage: Stage) Stage {
        const prev = s.active;
        s.active = stage;
        const sample = Sample.take() orelse {
            s.failed = true;
            return prev;
        };
        const count = s.totals.getPtr(prev);
        count.bytes += (sample.sectors -| s.previous.sectors) * 512;
        count.faults += sample.faults -| s.previous.faults;
        s.previous = sample;
        return prev;
    }
};
threadlocal var current: ?State = null;

pub fn begin() !void {
    if (current != null) return error.NestedIoMeasurement;
    current = .{ .previous = Sample.take() orelse return error.ThreadAccountingUnavailable };
}
pub fn enter(stage: Stage) Stage {
    if (supported) if (current) |*s| return s.enter(stage);
    return .other;
}
pub fn end(ordinal: usize) void {
    if (current) |*s| {
        defer current = null;
        _ = s.enter(.other);
        const totals = s.totals;
        std.debug.print("passage_thread_io ordinal={d} valid={} search_bytes={d} rerank_bytes={d} identity_bytes={d} projection_bytes={d} other_bytes={d} search_faults={d} rerank_faults={d} identity_faults={d} projection_faults={d} other_faults={d}\n", .{ ordinal, !s.failed, totals.get(.search).bytes, totals.get(.rerank).bytes, totals.get(.identity).bytes, totals.get(.projection).bytes, totals.get(.other).bytes, totals.get(.search).faults, totals.get(.rerank).faults, totals.get(.identity).faults, totals.get(.projection).faults, totals.get(.other).faults });
    }
}
