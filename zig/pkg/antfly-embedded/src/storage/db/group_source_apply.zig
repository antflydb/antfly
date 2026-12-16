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

//! Deterministic grouped controls staged into the ordinary owner commit.
const std = @import("std");
const contract = @import("group_source_contract.zig");
const mutations = @import("group_source_mutations.zig");
const state = @import("group_source_state.zig");
const index = @import("group_source_index.zig");
const snapshot = @import("group_source_snapshot.zig");
const keys = @import("../internal_keys.zig");
const A = std.mem.Allocator;

pub fn stage(a: A, overlay: *mutations.Overlay, command: contract.Command, next_sequence: u64, horizons: []const u16) !snapshot.Staged {
    try command.validate();
    const empty = snapshot.Staged{ .changed = &.{}, .deleted = &.{}, .sequence = 0 };
    switch (command.action) {
        .invalidate => {
            try @import("group_source_propagation.zig").advanceHorizons(a, overlay, command.invalidate.?.owner, command.invalidate.?.event, horizons);
        },
        .claim => {
            const value = command.claim.?;
            _ = try state.claim(a, overlay, value.group, value.pending, value.owner, value.now_ms, value.ttl_ms);
        },
        .heartbeat => {
            const value = command.held.?;
            try state.heartbeat(a, overlay, value.group, value.partition, value.lease, value.now_ms, value.ttl_ms);
        },
        .publish => {
            var prepared = try snapshot.Prepared.init(a, command.artifact, command.publish.?, try state.readSnapshot(a, overlay, command.publish.?.held.group, command.publish.?.held.partition));
            defer prepared.deinit();
            return snapshot.stage(keys, a, overlay, &prepared, command.publish.?, next_sequence);
        },
        .finish => {
            const value = command.finish.?;
            const observed = (try state.readSnapshot(a, overlay, value.held.group, value.held.partition)) orelse return error.EnrichmentSourceChanged;
            if (!matchesFinishedSnapshot(observed, value, overlay.source_revision != null)) return error.EnrichmentSourceChanged;
            for (observed.units) |document| if (!try overlay.sourceSettled(document)) return error.ArtifactPublicationPending;
            for (observed.retired) |document| if (!try overlay.sourceSettled(document)) return error.ArtifactPublicationPending;
            try state.finish(a, overlay, value.held.group, value.held.partition, value.held.lease, value.held.now_ms, value.publication);
            for (observed.retired) |document| try @import("artifact_completion_progress.zig").clearGroupReady(overlay, overlay.completion_root, document);
        },
        .acknowledge, .acknowledge_at_local_cut => {
            const value = command.acknowledge.?;
            const selected = try decode(a, value.key_base64);
            const raw = try decode(a, value.observed_base64);
            const event = try index.readInvalidation(a, selected, raw);
            if (!std.meta.eql(event.definition, command.definition) or !std.mem.eql(u8, event.document, value.document)) return error.InvalidGroupedSourceCommand;
            const observed = if (command.action == .acknowledge_at_local_cut) local: {
                if (overlay.source_revision == null) return error.InvalidGroupedSourceCommand;
                break :local (try index.observationAtLocalCut(a, overlay, selected, raw, event)) orelse return empty;
            } else raw;
            if (value.delivery) |delivered| {
                _ = try index.setDelivery(a, overlay, selected, observed, delivered);
            } else _ = try index.acknowledge(a, overlay, selected, observed);
        },
        .backfill, .retire, .activate, .activate_catalog => return error.GroupedSourceBaselinePending,
    }
    return empty;
}
fn matchesFinishedSnapshot(observed: state.Snapshot, finish: contract.Finish, ordered: bool) bool {
    const receiver_local = ordered and finish.through_sequence == contract.Finish.receiver_local_sequence;
    return (receiver_local or observed.sequence == finish.through_sequence) and
        observed.revision == finish.held.lease.revision and
        std.mem.eql(u8, &observed.input_digest, &finish.input_digest);
}

test "grouped sources production finish verifies the receiver replay cut" {
    const definition: index.Definition = .{ .table_incarnation = 5, .configuration = @splat(1) };
    const observed: state.Snapshot = .{ .revision = 8, .input_digest = @splat(2), .units = &.{}, .sequence = 44 };
    var finish: contract.Finish = .{
        .held = .{
            .group = .{ .definition = definition, .key = "group" },
            .partition = .{ .group = "group", .segment = "turn", .cell = 0 },
            .lease = .{ .owner = @splat(3), .token = 1, .revision = 8, .partition = @splat(4), .expires_ms = 100 },
            .now_ms = 10,
        },
        .input_digest = observed.input_digest,
        .through_sequence = 41,
        .publication = @splat(5),
    };
    try std.testing.expect(!matchesFinishedSnapshot(observed, finish, true));
    finish.through_sequence = observed.sequence;
    try std.testing.expect(matchesFinishedSnapshot(observed, finish, false));

    finish.through_sequence = contract.Finish.receiver_local_sequence;
    try std.testing.expect(matchesFinishedSnapshot(observed, finish, true));
    try std.testing.expect(!matchesFinishedSnapshot(observed, finish, false));
    finish.held.lease.revision += 1;
    try std.testing.expect(!matchesFinishedSnapshot(observed, finish, true));
    finish.held.lease.revision -= 1;
    finish.input_digest = @splat(6);
    try std.testing.expect(!matchesFinishedSnapshot(observed, finish, true));
}

fn decode(a: A, raw: []const u8) ![]u8 {
    const decoder = std.base64.standard.Decoder;
    const bytes = try a.alloc(u8, decoder.calcSizeForSlice(raw) catch return error.InvalidGroupedSourceCommand);
    decoder.decode(bytes, raw) catch return error.InvalidGroupedSourceCommand;
    return bytes;
}
