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

//! A model change selects existing work by its provenance. Source version
//! predicates alone cannot fence a seed-only mutation. Keep one row's point
//! witnesses until admission, without retaining an MVCC lease over inference.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const readiness = @import("artifact_producer_readiness.zig");
const Digest = [32]u8;

pub const Guard = struct {
    generation: u64,
    document: []const u8,
    output: []const u8,
    evidence: []const u8,
    marker: ?[]const u8 = null,
    expected: Witness = undefined,

    const Witness = struct {
        value: ?Digest,
        evidence: ?Digest,
        seed: ?Digest,
        primary: ?u64,
        authority: ?publication.Authority,
        input: ?publication.Position = null,
        artifact: ?publication.Position = null,
    };

    pub fn optional(txn: anytype, key: []const u8) !?[]const u8 {
        return txn.get(key) catch |err| if (err == error.NotFound) null else return err;
    }

    fn digest(bytes: ?[]const u8) ?Digest {
        var d: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes orelse return null, &d, .{});
        return d;
    }

    pub fn observe(self: *const Guard, a: std.mem.Allocator, txn: anytype, value: ?[]const u8, evidence: ?[]const u8, seed: ?[]const u8) !Witness {
        var observed: Witness = .{
            .value = digest(value),
            .evidence = digest(evidence),
            .seed = digest(seed),
            .primary = try readiness.localPrimaryRevision(a, txn, self.document),
            .authority = try publication.authority(txn),
        };
        if (observed.authority) |owner| {
            observed.input = try publication.inputRevision(txn, owner.namespace, self.document);
            observed.artifact = try publication.artifactRevision(txn, owner.namespace, self.output);
        }
        return observed;
    }

    pub fn check(self: *const Guard, a: std.mem.Allocator, store: anytype, generation: u64) !void {
        if (generation != self.generation) return error.EnrichmentSourceChanged;
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const current = try self.observe(a, &txn, try optional(&txn, self.output), try optional(&txn, self.evidence), if (self.marker) |key| try optional(&txn, key) else null);
        if (!std.meta.eql(current, self.expected)) return error.ModelReplaySuperseded;
    }
};

test "model replay rejects a seed-only change between selection and admission" {
    const Store = struct {
        output: ?[]const u8 = null,
        receipt: ?[]const u8 = null,
        marker: ?[]const u8 = null,
        pub fn beginProbeTxn(self: *@This()) !@This() {
            return self.*;
        }
        pub fn abort(_: *@This()) void {}
        pub fn get(self: *@This(), key: []const u8) error{ NotFound, ReadFailed }![]const u8 {
            if (std.mem.eql(u8, key, "out")) return self.output orelse error.NotFound;
            if (std.mem.eql(u8, key, "proof")) return self.receipt orelse error.NotFound;
            if (std.mem.eql(u8, key, "seed")) return self.marker orelse error.NotFound;
            return error.NotFound;
        }
    };
    const a = std.testing.allocator;
    var store: Store = .{};
    var guard: Guard = .{ .generation = 1, .document = "doc", .output = "out", .evidence = "proof", .marker = "seed" };
    guard.expected = try guard.observe(a, &store, null, null, null);
    try guard.check(a, &store, 1);
    store.output = "same text";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
    store.receipt = "generated";
    guard.expected = try guard.observe(a, &store, store.output, store.receipt, null);
    try guard.check(a, &store, 1);
    try std.testing.expectError(error.EnrichmentSourceChanged, guard.check(a, &store, 2));
    store.marker = "manual";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
    store.marker = null;
    store.receipt = "new model";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
}
