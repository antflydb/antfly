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

// SPDX-License-Identifier: Apache-2.0

//! Durable evidence from both QuePaxa groups for one ordered split publication.
const std = @import("std");
const placement = @import("initial_placement.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const protocol = @import("topology_protocol.zig");

const ConsensusProof = @import("detached_proof.zig").ConsensusProof;
// The largest publication contains two three-signature quorums.
pub const max_observation_bytes = 20 * 1024;
pub const max_bytes = 2 * 3 * max_observation_bytes + 8 * 1024;

pub const Scope = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    reservation: placement.SplitReservation,
    destination_group: u64,
    sequence: u64,
    // Absence denotes the original placement, which signs epoch one.
    source_epoch: ?u64 = null,

    pub fn jsonStringify(self: Scope, writer: anytype) !void {
        try placement.writePlacementJson(self, writer, &.{"source_epoch"});
    }

    pub fn epochFor(self: Scope, role: Role) u64 {
        return if (role == .source) self.source_epoch orelse 1 else 1;
    }

    pub fn decoderVersion(_: Scope, _: usize) u16 {
        return protocol.consensus_proof_version;
    }

    pub fn validate(self: Scope) !void {
        try group_ids.requireDataGroupId(self.destination_group);
        try self.reservation.validate(self.destination_group);
        if (self.source_epoch) |epoch| if (epoch <= 1) return error.InvalidQuePaxaSplitCutover;
        if (self.metadata_group == 0 or self.table_id == 0 or
            std.mem.allEqual(u8, &self.metadata_incarnation, 0))
            return error.InvalidQuePaxaSplitCutover;
    }
};

pub const Role = enum(u8) { source = 1, destination = 2 };

pub const Cut = struct {
    index: u64,
    digest: [32]u8,

    pub fn validate(self: Cut) !void {
        if (self.index == 0 or std.mem.allEqual(u8, &self.digest, 0))
            return error.InvalidQuePaxaSplitCutover;
    }
};

pub const Publication = struct {
    cut: Cut,
    sequence: u64,
};

pub const suffix = "/quepaxa/split-cutover-receipt";
pub const readiness_suffix = "/quepaxa/split-cutover-readiness-mldsa87";
pub const max_request_bytes = 2048;

pub const Readiness = struct {
    root_incarnation: u128,
    pq_key_id: [32]u8,
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    epoch: u64,
    node_id: u64,
};

pub const Request = struct {
    scope: Scope,
    role: Role,
    expected_cut: ?Cut = null,

    pub fn group(self: Request) u64 {
        return switch (self.role) {
            .source => self.scope.reservation.source_group_id,
            .destination => self.scope.destination_group,
        };
    }

    pub fn validate(self: Request) !void {
        try self.scope.validate();
        if (self.expected_cut) |cut| try cut.validate();
    }
};

pub const Observation = struct {
    cut: Cut,
    receipt: Receipt,
};

pub const Port = struct {
    ptr: *anyopaque,
    ready: ?*const fn (*anyopaque, u64, Readiness) bool = null,
    capture_fn: @FieldType(VTable, "capture"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Context = @import("antfly_local_sources").api_operation.RequestContext;
    const VTable = struct {
        capture: *const fn (*anyopaque, std.mem.Allocator, u64, Request, Context) anyerror!Observation,
    };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn capture(self: Port, alloc: std.mem.Allocator, group: u64, request: Request, context: Context) !Observation {
        return Boundary.call("capture", self.boundary_dispatch, self.capture_fn, .{ self.ptr, alloc, group, request, context });
    }
};

pub const Receipt = struct {
    node_id: u64,
    proof: ConsensusProof,

    /// Source voters attest to the finalized boundary and destination ack.
    /// Destination voters attest to completed import and replay at that sequence.
    pub fn sign(scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member, root: signing.State, pq: *const signing.PqIdentity) !Receipt {
        if (root.root_incarnation != member.root_incarnation or
            !std.mem.eql(u8, &root.public_key, &member.root_public_key))
            return error.WrongReplicaRoot;
        return .{
            .node_id = member.node_id,
            .proof = try ConsensusProof.sign(.quepaxa_split_cutover, root, pq, try message(scope, role, cut, member)),
        };
    }

    pub fn verify(self: *const Receipt, scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member) !void {
        if (self.node_id != member.node_id) return error.InvalidQuePaxaSplitCutover;
        try self.proof.verify(.quepaxa_split_cutover, member.root_public_key, try message(scope, role, cut, member));
    }
};

pub const Quorum = struct {
    cut: Cut,
    receipts: []const Receipt,

    pub fn matchesVoterCount(self: Quorum, count: usize) bool {
        return placement.supportsHostedVoterCount(count) and self.receipts.len == count / 2 + 1;
    }

    fn validate(self: Quorum) !void {
        try self.cut.validate();
        if (self.receipts.len != 2 and self.receipts.len != 3) return error.InvalidQuePaxaSplitCutover;
        for (self.receipts, 0..) |*receipt, i| {
            if (receipt.node_id == 0) return error.InvalidQuePaxaSplitCutover;
            for (self.receipts[0..i]) |*previous| {
                if (receipt.node_id == previous.node_id) return error.InvalidQuePaxaSplitCutover;
            }
        }
    }
};

pub const Command = struct {
    scope: Scope,
    source: Quorum,
    destination: Quorum,

    pub fn voterCount(self: Command) usize {
        return self.source.receipts.len * 2 - 1;
    }

    pub fn decode(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
        if (bytes.len > max_bytes) return error.InvalidQuePaxaSplitCutover;
        const parsed = try std.json.parseFromSlice(Command, alloc, bytes, .{});
        errdefer parsed.deinit();
        try parsed.value.scope.validate();
        try parsed.value.source.validate();
        try parsed.value.destination.validate();
        if (parsed.value.source.receipts.len != parsed.value.destination.receipts.len) return error.InvalidQuePaxaSplitCutover;
        return parsed;
    }
};

pub fn requiredDecoder(_: std.mem.Allocator, _: []const u8) std.mem.Allocator.Error!u16 {
    return protocol.consensus_proof_version;
}

fn message(scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member) ![32]u8 {
    try scope.validate();
    try cut.validate();
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly-quepaxa-split-cutover-v3");
    var epoch: [8]u8 = undefined;
    std.mem.writeInt(u64, &epoch, scope.epochFor(.source), .big);
    hash.update(&epoch);
    hash.update(&.{@backingInt(role)});
    hash.update(&scope.metadata_incarnation);
    hash.update(&cut.digest);
    for ([_]u64{
        scope.metadata_group,              scope.table_id,
        scope.reservation.transition_id,   scope.reservation.attempt_epoch,
        scope.reservation.source_group_id, scope.destination_group,
        scope.sequence,                    cut.index,
        member.node_id,                    member.store_id,
    }) |value| {
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, value, .big);
        hash.update(&encoded);
    }
    var root: [16]u8 = undefined;
    std.mem.writeInt(u128, &root, member.root_incarnation, .big);
    hash.update(&root);
    return hash.finalResult();
}
