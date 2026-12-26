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

//! Protocol 16 couples catalog installation and ordered producer authority.
//! A copy admission cannot leave the catalog at one epoch and publication at
//! another. The writer's existing catalog/topology fence authorizes this step.
const std = @import("std");
const inventory = @import("artifact_inventory.zig");
const publication = @import("artifact_publication.zig");
const model_fence_key = "\x00\x00__metadata__:artifact_model_fence";
const recovery_fence_key = "\x00\x00__metadata__:artifact_ocr_recovery_fence";
const window_fence_key = "\x00\x00__metadata__:artifact_window_set_fence";
const reader_provenance_fence_key = "\x00\x00__metadata__:artifact_reader_provenance_fence";

/// Only capable replicas can install protocol 20. Older log entries retain
/// their original physical effects during catch-up and mixed-version rollout.
pub fn windowSetFenced(txn: anytype, active: publication.Authority) !bool {
    return hasAuthorityMarker(txn, window_fence_key, active);
}

pub fn readerProvenanceFenced(txn: anytype, active: publication.Authority) !bool {
    return hasAuthorityMarker(txn, reader_provenance_fence_key, active);
}

pub fn modelFenced(txn: anytype, active: publication.Authority) !bool {
    return hasAuthorityMarker(txn, model_fence_key, active);
}

pub fn recoveryFenced(txn: anytype, active: publication.Authority) !bool {
    return hasAuthorityMarker(txn, recovery_fence_key, active);
}

fn hasAuthorityMarker(txn: anytype, marker_key: []const u8, active: publication.Authority) !bool {
    const raw = txn.get(marker_key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    if (raw.len != 64) return error.ArtifactCatalogCorrupt;
    return std.mem.readInt(u64, raw[0..8], .big) == active.epoch and
        std.mem.eql(u8, raw[8..32], &active.namespace) and
        std.mem.eql(u8, raw[32..64], &active.catalog_digest);
}

fn stageReaderMarkers(txn: anytype, command: inventory.Command) !void {
    if (command.binding.effect_protocol >= inventory.scalar_window_retirement_protocol) {
        var marker: [64]u8 = undefined;
        std.mem.writeInt(u64, marker[0..8], command.binding.epoch, .big);
        @memcpy(marker[8..32], &command.namespace);
        @memcpy(marker[32..64], &command.binding.digest);
        try txn.put(window_fence_key, &marker);
        if (command.binding.effect_protocol >= inventory.model_rotation_protocol)
            try txn.put(model_fence_key, &marker);
        if (command.binding.effect_protocol >= inventory.ocr_recovery_protocol)
            try txn.put(recovery_fence_key, &marker);
        if (command.binding.effect_protocol >= inventory.document_reader_provenance_protocol)
            try txn.put(reader_provenance_fence_key, &marker);
    }
}

pub fn stage(a: std.mem.Allocator, txn: anytype, command: inventory.Command) !void {
    if (!command.binding.activatesWithCatalog()) return;
    try stageReaderMarkers(txn, command);
    const active = try publication.authority(txn);
    if (active) |value| if (value.epoch == command.binding.epoch and std.mem.eql(u8, &value.namespace, &command.namespace) and std.mem.eql(u8, &value.catalog_digest, &command.binding.digest)) return;
    var activation = publication.Command{ .mode = .activate, .namespace = command.namespace, .authority_epoch = command.binding.epoch, .catalog_digest = command.binding.digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
    activation.publication_digest = activation.digest();
    try activation.validate(a);
    var layout = try @import("artifact_coverage_layout.zig").Layout.prepare(a, command.catalogs, @import("artifact_coverage_epoch.zig").forCommand(activation));
    defer layout.deinit();
    _ = try layout.initializeEmpty(txn);
    try @import("artifact_authored_acceptance.zig").stageCatalogTransition(txn, command, active);
    try publication.stageAuthority(txn, activation);
    const authority = (try publication.authority(txn)).?;
    try @import("artifact_producer_obligations.zig").begin(a, txn, authority);
    try @import("artifact_producer_validation.zig").begin(a, txn, authority);
}

test "ordered media window fence uses only its compact authority marker" {
    const Reader = struct {
        marker: ?[]const u8 = null,

        pub fn get(self: @This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualStrings(window_fence_key, key);
            return self.marker orelse error.NotFound;
        }
    };
    const active: publication.Authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) };
    try std.testing.expect(!try windowSetFenced(Reader{}, active));
    var bytes: [64]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], active.epoch, .big);
    @memcpy(bytes[8..32], &active.namespace);
    @memcpy(bytes[32..64], &active.catalog_digest);
    const reader: Reader = .{ .marker = &bytes };
    try std.testing.expect(try windowSetFenced(reader, active));
    bytes[63] ^= 1;
    try std.testing.expect(!try windowSetFenced(reader, active));
}

test "document reader provenance marker is installed only for the v10 catalog floor" {
    const Txn = struct {
        marker: ?[64]u8 = null,

        fn put(self: *@This(), key: []const u8, bytes: []const u8) !void {
            if (std.mem.eql(u8, key, reader_provenance_fence_key)) self.marker = bytes[0..64].*;
        }

        fn get(self: *const @This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualStrings(reader_provenance_fence_key, key);
            return if (self.marker) |*marker| marker else error.NotFound;
        }
    };
    var txn = Txn{};
    const active: publication.Authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) };
    var command: inventory.Command = .{ .namespace = active.namespace, .catalogs = .{}, .binding = .{
        .epoch = active.epoch,
        .digest = active.catalog_digest,
        .semantic_digest = @splat(4),
        .effect_protocol = inventory.artifact_seed_protocol,
    } };
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(!try readerProvenanceFenced(&txn, active));
    command.binding.effect_protocol = inventory.document_reader_provenance_protocol;
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(try readerProvenanceFenced(&txn, active));
    var successor = active;
    successor.epoch += 1;
    try std.testing.expect(!try readerProvenanceFenced(&txn, successor));
}

test "OCR recovery fence requires an installed decoder floor at the exact authority" {
    const Txn = struct {
        marker: ?[64]u8 = null,
        fn put(self: *@This(), key: []const u8, bytes: []const u8) !void {
            if (std.mem.eql(u8, key, recovery_fence_key)) self.marker = bytes[0..64].*;
        }
        fn get(self: *const @This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualStrings(recovery_fence_key, key);
            return if (self.marker) |*marker| marker else error.NotFound;
        }
    };
    var txn = Txn{};
    var active: publication.Authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) };
    var command: inventory.Command = .{ .namespace = active.namespace, .catalogs = .{}, .binding = .{ .epoch = active.epoch, .digest = active.catalog_digest, .semantic_digest = @splat(4), .effect_protocol = inventory.document_reader_provenance_protocol } };
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(!try recoveryFenced(&txn, active));
    command.binding.effect_protocol = inventory.ocr_recovery_protocol;
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(try recoveryFenced(&txn, active));
    active.epoch += 1;
    try std.testing.expect(!try recoveryFenced(&txn, active));
}

test "content aware OCR ordered attribution requires the matching model protocol and authority" {
    const Txn = struct {
        marker: ?[64]u8 = null,
        fn put(self: *@This(), key: []const u8, bytes: []const u8) !void {
            if (std.mem.eql(u8, key, model_fence_key)) self.marker = bytes[0..64].*;
        }
        fn get(self: *const @This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualStrings(model_fence_key, key);
            return if (self.marker) |*marker| marker else error.NotFound;
        }
    };
    var txn = Txn{};
    var active: publication.Authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) };
    var command: inventory.Command = .{ .namespace = active.namespace, .catalogs = .{}, .binding = .{ .epoch = active.epoch, .digest = active.catalog_digest, .semantic_digest = @splat(4), .effect_protocol = inventory.ocr_recovery_protocol } };
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(!try modelFenced(&txn, active));
    command.binding.effect_protocol = inventory.model_rotation_protocol;
    try stageReaderMarkers(&txn, command);
    try std.testing.expect(try modelFenced(&txn, active));
    active.epoch += 1;
    try std.testing.expect(!try modelFenced(&txn, active));
}
