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

//! Checkpoint verification uses the original physical root. A live reporter
//! or a newer store incarnation cannot vouch for an earlier signature.
const std = @import("std");
const ledger = @import("ledger.zig");
const roots = @import("root_epoch.zig");
const enrollment = @import("../store_root_enrollment.zig");
const protocol = @import("../topology_protocol.zig");
const wire = @import("../schema_reader_wire.zig");
const hybrid = @import("../hybrid_proof.zig");

// Require an explicit decision for every new durable record kind. Snapshot
// version selection and checkpoint verification use the same registry.
fn codec(comptime kind: ledger.Kind) ?type {
    return switch (kind) {
        .preparation => ledger.PreparationRecord,
        .proof => ledger.ProofRecord,
        .parent => @import("parent.zig").Record,
        .proof_history => roots.HistoricalProofRecord,
        .root_epoch => roots.EpochRecord,
        .plan, .head, .owner, .active, .input, .parent_image, .owner_namespace, .participants, .type_active, .sequence_active, .sequence_namespace, .sequence_database, .sequence_outcome, .object_rename_source, .retirement_active => null,
    };
}

fn requiresHybrid(kind: ledger.Kind, bytes: []const u8) !bool {
    switch (kind) {
        inline else => |tag| if (comptime codec(tag) == null) return false,
    }
    // publication.Record frames canonical JSON with a header and digest.
    if (bytes.len < 44) return error.InvalidCatalogRecord;
    return wire.requiresSchemaValidationMldsa87(bytes[12 .. bytes.len - 32]);
}

/// Return the minimum decoder for this record. The snapshot and HA
/// checkpoint paths must enforce the same floor, even for terminal jobs.
pub fn verifyRecord(a: std.mem.Allocator, reader: anytype, group: u64, kind: ledger.Kind, bytes: []const u8) !u16 {
    const baseline = protocol.schema_validation_publication_version;
    if (kind == .object_rename_source) return protocol.sql_object_annotations_version;
    if (kind == .plan) {
        var version: u16 = baseline;
        if (wire.requiresObjectRenames(bytes)) version = @max(version, protocol.sql_object_annotations_version);
        if (wire.requiresSchemaCommandFence(bytes)) version = @max(version, protocol.fenced_schema_validation_version);
        if (wire.requiresPartitionMembership(bytes)) version = @max(version, protocol.sql_partition_membership_version);
        return version;
    }
    // verifyGroup separately checks classical signatures, canonical encoding,
    // proof digests and lineage. Never impose a newer floor on legacy records.
    if (!try requiresHybrid(kind, bytes)) return baseline;
    switch (kind) {
        inline else => |tag| {
            const Record = (comptime codec(tag)) orelse return error.InvalidCatalogRecord;
            const value = Record.decode(bytes) catch return error.InvalidCatalogRecord;
            switch (tag) {
                .preparation => try verifyReceipt(a, reader, group, value),
                .parent => try verifyReceipt(a, reader, group, value.signed),
                .proof, .proof_history => {
                    const observation = if (tag == .proof) value else value.signed;
                    switch (observation) {
                        inline else => |signed| try verifyReceipt(a, reader, group, signed),
                    }
                },
                .root_epoch => switch (value.request.proposal) {
                    inline .audited, .audited_native => |audit| try verifyReceipt(a, reader, group, audit.observation),
                    inline .bootstrap, .native_bootstrap => |certificate| try verifyReceipt(a, reader, group, certificate),
                },
                else => unreachable,
            }
        },
    }
    return hybrid.Policy.schema_validation.version();
}

fn verifyReceipt(a: std.mem.Allocator, reader: anytype, group: u64, receipt: anytype) !void {
    const identity = receipt.proof.identity;
    var buf: [256]u8 = undefined;
    const raw = reader.get(try enrollment.key(&buf, group, identity.store_id, identity.root_incarnation)) catch |err| switch (err) {
        error.NotFound => return error.InvalidCatalogRecord,
        else => return err,
    };
    const enrolled = identity.confirmedIdentity(a, raw) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidCatalogRecord,
    };
    const public = try hybrid.retainedVerifier(reader, group, enrolled, true);
    receipt.verifyCountersignature(a, public) catch return error.InvalidCatalogRecord;
}
