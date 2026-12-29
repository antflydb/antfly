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

//! Mutation policy is independent of the log used to order an operation.
//! The caller authenticates the request, checks the write gate and binds a
//! route. Only a lookup at an authoritative applied cut can produce .absent.
//! A changing cut must cause conditional submission to fail before proposal.
const std = @import("std");

pub const Digest = [32]u8;
pub const ClientReceipt = struct {
    key: Digest,
    digest: Digest,

    /// The public id already includes the credential. Scope the physical
    /// marker by target, independently of the current leader or LSN.
    pub fn init(table: []const u8, group: u64, id: u128, fingerprint: Digest) !ClientReceipt {
        if (table.len == 0 or group == 0 or id == 0) return error.InvalidRequestIdentity;
        var scope: [24]u8 = undefined;
        std.mem.writeInt(u64, scope[0..8], group, .big);
        std.mem.writeInt(u128, scope[8..24], id, .big);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly:document-receipt:v1\x00");
        hash.update(&scope);
        hash.update(table);
        return .{ .key = hash.finalResult(), .digest = fingerprint };
    }
};

pub fn fingerprintOf(canonical: []const u8) Digest {
    var hash: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(canonical, &hash, .{});
    return hash;
}

/// Preserve the durable domain of existing graph claims.
pub fn graphReservation(fingerprint: Digest) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:graph-reservation:v1\x00");
    hash.update(&fingerprint);
    return hash.finalResult();
}

pub const Constraints = struct {
    graph: bool = false,
    integrity: bool = false,
    participants: bool = false,
    source: bool = false,

    pub fn coordinated(self: Constraints) bool {
        return self.graph or self.integrity or self.participants or self.source;
    }
};

pub const History = union(enum) {
    absent,
    committed: Digest,
    // The request exists but its outcome is not yet covered by this read.
    pending,
};

pub const Decision = union(enum) {
    replay,
    conflict,
    ordinary,
    coordinate: Constraints,
    resume_graph,
    retry,
};

/// Decide once, before computing a new postimage. A recorded reservation
/// survives removal of the constraint that created it. An incomplete lookup
/// is never authorization to submit a new command.
pub fn decide(fingerprint: Digest, history: History, constraints: Constraints) Decision {
    switch (history) {
        .pending => return .retry,
        .committed => |original| {
            if (std.mem.eql(u8, &original, &fingerprint)) return .replay;
            if (std.mem.eql(u8, &original, &graphReservation(fingerprint))) return .resume_graph;
            return .conflict;
        },
        .absent => return plan(constraints),
    }
}

pub fn requireOrdinary(constraints: Constraints) !void {
    if (plan(constraints) != .ordinary) return error.TopologyChanged;
}

pub fn plan(constraints: Constraints) Decision {
    if (constraints.coordinated()) return .{ .coordinate = constraints };
    return .ordinary;
}

test "mutation admission preserves original outcomes across constraint and leader changes" {
    const expect = std.testing.expect;
    const id = fingerprintOf("increment");
    const scope = try ClientReceipt.init("docs", 4, 8, id);
    try expect(!std.meta.eql(scope.key, (try ClientReceipt.init("other", 4, 8, id)).key));
    try expect(!std.meta.eql(scope.key, (try ClientReceipt.init("docs", 5, 8, id)).key));
    try std.testing.expectError(error.InvalidRequestIdentity, ClientReceipt.init("docs", 4, 0, id));
    try expect(decide(id, .absent, .{}) == .ordinary);
    for ([_]Constraints{ .{ .graph = true }, .{ .participants = true }, .{ .source = true }, .{ .integrity = true } }) |constraints| {
        try expect(decide(id, .absent, constraints) == .coordinate);
        try expect(decide(id, .pending, constraints) == .retry);
        try expect(decide(id, .{ .committed = id }, constraints) == .replay);
        try expect(decide(id, .{ .committed = fingerprintOf("different") }, constraints) == .conflict);
    }
    try expect(decide(id, .{ .committed = graphReservation(id) }, .{}) == .resume_graph);
}
