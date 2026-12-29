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

//! Receipt envelopes and their membership-bound decoder requirements.
//! Compute the wire floor once for both engines. A certified catalog must
//! also validate its active membership at the conditional submission cut.
const std = @import("std");
const metadata_storage = @import("storage/mod.zig");
const protocol = @import("topology_protocol.zig");
const wire = @import("schema_reader_wire.zig");
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const GroupFloor = @import("hybrid_proof.zig").GroupFloor;

fn generationVersion(command: metadata_storage.TransitionCommand) u16 {
    // Initial create and retirement reuse the generation owner's receipts
    // even when the transition does not repeat the FK publication plan.
    return switch (command) {
        .apply_fk_initial_create, .apply_fk_generation_publication, .apply_table_retirement, .apply_system_catalog => |bytes| if (wire.requiresFkGenerationMldsa87(bytes))
            ProofPolicy.fk_generation.version()
        else
            0,
        else => 0,
    };
}

pub fn envelopeVersion(command: metadata_storage.TransitionCommand) u16 {
    const receipt_version = if (command == .apply_sql_prepared_transaction and wire.requiresReplicationReceiptsMldsa87(command.apply_sql_prepared_transaction))
        GroupFloor.replication_receipts.version()
    else
        0;
    const native_child_version: u16 = if (command == .apply_fk_initial_create and wire.requiresParentBootLoss(command.apply_fk_initial_create))
        protocol.parent_boot_loss_version
    else if (command == .apply_fk_initial_create and wire.requiresRemoteParentLoss(command.apply_fk_initial_create))
        protocol.remote_parent_loss_version
    else if (command == .apply_fk_initial_create and wire.requiresLostInitialChild(command.apply_fk_initial_create))
        protocol.lost_initial_child_version
    else if (command == .apply_fk_initial_create and wire.requiresNativeInitialChild(command.apply_fk_initial_create))
        ProofPolicy.native_initial_child.version()
    else
        0;
    return @max(receipt_version, generationVersion(command), native_child_version, publicationVersion(command));
}

/// A publication proof may be delivered in a catalog advancement or in a
/// prepared vote. Every submitter must demand the same decoder for its bytes.
pub fn publicationVersion(command: metadata_storage.TransitionCommand) u16 {
    const collection_version: u16 = if (command == .apply_system_catalog and wire.requiresLogicalCollectionMldsa87(command.apply_system_catalog))
        ProofPolicy.logical_collection.version()
    else
        0;
    const capture_version: u16 = switch (command) {
        .apply_system_catalog, .apply_sql_prepared_transaction => |bytes| if (wire.requiresLogicalCaptureMldsa87(bytes))
            ProofPolicy.logical_capture.version()
        else
            0,
        else => 0,
    };
    return @max(collection_version, capture_version);
}

/// A generation receipt alone does not activate native child creation.
/// That operation requires its own decoder even for a parent-only step.
pub fn membershipFloor(command: metadata_storage.TransitionCommand, required: u16) ?u16 {
    if (required == ProofPolicy.fk_generation.version() and generationVersion(command) == required)
        return if (command == .apply_fk_initial_create) ProofPolicy.native_initial_child.version() else required;
    // Retirement predates the first complete hybrid enrollment floor.
    // Check the enrolled SQL decoder on this membership before admission.
    if (command == .ack_initial_fk_retirement and required == ProofPolicy.initial_fk_retirement.version())
        return ProofPolicy.sql_binding.version();
    const proof = switch (command) {
        .ack_relational_index_publication, .complete_relational_index_source, .accept_relational_index_delivery => required == ProofPolicy.index_publication.version(),
        .apply_schema_validation => required == ProofPolicy.schema_validation.version() or
            required == protocol.fenced_schema_validation_version or required == protocol.consensus_proof_version,
        .apply_fk_initial_create => required == GroupFloor.initial_child.version() or
            required == ProofPolicy.native_initial_child.version() or required == protocol.lost_initial_child_version or
            required == protocol.remote_parent_loss_version or required == protocol.parent_boot_loss_version,
        .apply_sql_prepared_transaction => required == ProofPolicy.logical_capture.version() or required == GroupFloor.replication_bootstrap.version() or required == GroupFloor.replication_receipts.version(),
        .apply_system_catalog => required == ProofPolicy.logical_collection.version() or required == ProofPolicy.logical_capture.version(),
        else => false,
    };
    return if (proof) required else null;
}

pub fn requireActivation(active: ?protocol.Activation, expected: protocol.Activation) !void {
    if (active == null or !active.?.satisfies(expected)) return error.TableTopologyProtocolUpgradeRequired;
}

test "catalog receipt activation binds generation retirement to the same evidence and membership" {
    const retirement: metadata_storage.TransitionCommand = .{ .ack_initial_fk_retirement = "{}" };
    try std.testing.expectEqual(@as(?u16, ProofPolicy.sql_binding.version()), membershipFloor(retirement, ProofPolicy.initial_fk_retirement.version()));
    try std.testing.expect(membershipFloor(retirement, protocol.store_root_enrollment_version) == null);
    const encoded =
        \\{"ack":{"evidence":{"source":{"fk_generation_mldsa87":"signature"}}}}
    ;
    const unrelated =
        \\{"note":"fk_generation_mldsa87"}
    ;
    const floor = ProofPolicy.fk_generation.version();
    const roster: protocol.Activation = .{
        .version = floor,
        .incarnation = @splat(1),
        .member_count = 3,
        .membership_fingerprint = @splat(7),
    };
    for ([_]metadata_storage.TransitionCommand{
        .{ .apply_table_retirement = encoded },
        .{ .apply_system_catalog = encoded },
        .{ .apply_fk_generation_publication = encoded },
    }) |command| {
        const required = try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(std.testing.allocator, command);
        try std.testing.expectEqual(floor, required);
        var expected = roster;
        expected.version = membershipFloor(command, required) orelse return error.MissingDecoder;
        try requireActivation(roster, expected);
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, requireActivation(null, expected));
        var different = roster;
        different.version -= 1;
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, requireActivation(different, expected));
        different.version = protocol.current_version;
        different.membership_fingerprint[0] ^= 1;
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, requireActivation(different, expected));
        different = roster;
        different.incarnation[0] ^= 1;
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, requireActivation(different, expected));
    }
    try std.testing.expectEqual(@as(?u16, ProofPolicy.native_initial_child.version()), membershipFloor(.{ .apply_fk_initial_create = encoded }, floor));
    try std.testing.expect(membershipFloor(.{ .apply_table_retirement = unrelated }, floor) == null);
    try std.testing.expect(membershipFloor(.{ .apply_schema_validation = encoded }, floor) == null);
}

test "catalog receipt activation binds QuePaxa schema replay to the consensus proof decoder" {
    const command: metadata_storage.TransitionCommand = .{ .apply_schema_validation =
        \\{"adopt_root":{"lineage":{"quepaxa_repl\u0061y":{"proof":{}}},"proposal":{"bootstrap":{"schema_validation_mldsa87":"signature"}}}}
    };
    const required = try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(std.testing.allocator, command);
    try std.testing.expectEqual(protocol.consensus_proof_version, required);
    const expected: protocol.Activation = .{
        .version = membershipFloor(command, required) orelse return error.MissingDecoder,
        .incarnation = @splat(1),
        .member_count = 3,
        .membership_fingerprint = @splat(7),
    };
    try requireActivation(expected, expected);
    var previous = expected;
    previous.version = protocol.fenced_schema_validation_version;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, requireActivation(previous, expected));
}
