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

//! Offline recovery of the public enrollment rows of one authenticated
//! metadata checkpoint. The caller's independent digest is the authority.
//! Never infer enrollment from a current reporter or a supplied signing key.
const std = @import("std");
const checkpoint = @import("../storage/hot_standby/metadata_effects.zig");
const enrollment = @import("store_root_enrollment.zig");
const managed_policy = @import("managed_checkpoint_policy.zig");
const checkpoint_change = @import("managed_checkpoint_change.zig");
const successor_archive = @import("managed_successor_archive.zig");
const managed_cohort = @import("managed_replica_cohort.zig");
const rollout = @import("managed_checkpoint_rollout.zig");
const topology = @import("topology_protocol.zig");
const hybrid = @import("hybrid_proof.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const Sha256 = std.crypto.hash.sha2.Sha256;
const magic = "AFVER001";
const invalid = error.InvalidVerifierArchive;

pub const Report = struct {
    version: u8 = 1,
    checkpoint_sha256: [64]u8,
    output_sha256: [64]u8,
    size_bytes: u64,
    enrollments: u64 = 0,
    pq_verifiers: u64 = 0,
    restored_rows: u64 = 0,
};

// Enrollment addresses are shorter than 128 bytes. A longer application
// key can be compared with any enrollment using just this prefix.
const Row = struct {
    header: [12]u8,
    prefix: [128]u8,
    key_len: u32,
    value_len: u64,

    fn read(reader: *std.Io.Reader) !?Row {
        var row: Row = undefined;
        const n = try reader.readSliceShort(&row.header);
        if (n == 0) return null;
        if (n != row.header.len) return invalid;
        row.key_len = std.mem.readInt(u32, row.header[0..4], .little);
        row.value_len = std.mem.readInt(u64, row.header[4..12], .little);
        if (row.key_len == 0 or row.key_len +| row.value_len > checkpoint.max_row_bytes) return invalid;
        try reader.readSliceAll(row.prefix[0..@min(row.prefix.len, row.key_len)]);
        return row;
    }

    fn key(self: *const Row) []const u8 {
        return self.prefix[0..@min(self.key_len, self.prefix.len)];
    }

    fn parent(self: *const Row) ?[]const u8 {
        const address = self.key();
        if (self.key_len != address.len) return null;
        const root = enrollment.recordParent(address) orelse return null;
        // Irreversible activation markers and all other policy state must
        // survive in the input checkpoint itself.
        if (root.len == address.len or std.mem.eql(u8, address[root.len..], enrollment.pq_key_suffix)) return root;
        return null;
    }
};

const PublicRows = struct {
    const Commitment = struct {
        group: u64,
        digest: [32]u8,
        archive: successor_archive.AddressSequence = .{},
        has_change: bool = false,

        fn requiresFloor(self: *const Commitment) bool {
            return self.archive.present() or self.has_change;
        }
    };

    previous: [128]u8 = undefined,
    len: usize = 0,
    pending: ?[32]u8 = null,
    verified: ?[32]u8 = null,
    group: ?u64 = null,
    required_version: u16,
    active_version: u16 = 0,
    cluster: ?[32]u8 = null,
    // Cohorts, successor archives, pending changes, floors and rollouts
    // sort in that order. Keep only one commitment per private cohort.
    cohorts: std.ArrayList(Commitment) = .empty,
    archive_index: usize = 0,
    change_index: usize = 0,
    waiting_for_start: ?u64 = null,
    last_approval: u64 = 0,
    ballot_files: ?u64 = null,
    cohort_index: usize = 0,
    floor_count: usize = 0,
    floor_index: usize = 0,
    waiting_for_intent: ?u64 = null,
    managed_key: [128]u8 = undefined,
    managed_len: usize = 0,
    policies: checkpoint.ProofPolicies,
    seen: checkpoint.ProofPolicies = .{},
    value: [enrollment.Identity.max_record_bytes]u8 = undefined,

    fn bindGroup(self: *PublicRows, group: u64) !void {
        if (self.group) |prior| {
            if (group != prior) return invalid;
        } else self.group = group;
    }

    fn bindCluster(self: *PublicRows, cluster: [32]u8) !void {
        if (self.cluster) |prior| {
            if (!std.meta.eql(prior, cluster)) return invalid;
        } else self.cluster = cluster;
    }

    /// The public archive cannot supply a private roster. Compute its
    /// commitment from the original input even for verify-only merges.
    fn cohortHasher(self: *PublicRows, a: std.mem.Allocator, row: *const Row) !?std.crypto.hash.Blake3 {
        const key = row.key();
        const prefix = managed_cohort.all_groups_prefix;
        if (!self.policies.managed_checkpoint or !std.mem.startsWith(u8, key, prefix)) return null;
        if (self.active_version != 0 or row.key_len != key.len or row.value_len == 0 or row.value_len > managed_cohort.max_bytes)
            return invalid;
        const rest = key[prefix.len..];
        const split = std.mem.indexOfScalar(u8, rest, ':') orelse return invalid;
        const owner = std.fmt.parseInt(u64, rest[0..split], 10) catch return invalid;
        const group = std.fmt.parseInt(u64, rest[split + 1 ..], 16) catch return invalid;
        var buf: [128]u8 = undefined;
        if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(group) or
            !std.mem.eql(u8, key, try managed_cohort.key(&buf, owner, group))) return invalid;
        try self.bindGroup(owner);
        if (self.cohorts.getLastOrNull()) |last| if (last.group >= group) return invalid;
        try self.cohorts.append(a, .{ .group = group, .digest = undefined });
        return managed_cohort.durableHasher();
    }

    fn managedKey(self: *PublicRows, row: *const Row, group: u64, version: u16, limit: usize) !void {
        const key = row.key();
        if (!self.policies.managed_checkpoint or self.active_version < version or row.key_len != key.len or
            row.value_len == 0 or row.value_len > limit or
            !std.mem.lessThan(u8, self.managed_key[0..self.managed_len], key)) return invalid;
        try self.bindGroup(group);
        self.managed_len = key.len;
        @memcpy(self.managed_key[0..key.len], key);
    }

    fn transitionCohort(self: *PublicRows, index: *usize, data: u64) !*Commitment {
        const rows = self.cohorts.items;
        while (index.* < rows.len and rows[index.*].group < data) index.* += 1;
        if (index.* == rows.len or rows[index.*].group != data) return invalid;
        return &rows[index.*];
    }

    fn managedValue(self: *PublicRows, a: std.mem.Allocator, input: *std.Io.Reader, row: *const Row, buffer: []u8) !?[]const u8 {
        const key = row.key();
        const head = "metadata:";
        const start = head.len + 16;
        if (key.len <= start or !std.mem.startsWith(u8, key, head) or
            !std.mem.startsWith(u8, key[start..], ":managed-checkpoint-")) return null;

        // Only check the ordered addresses and their policy dependencies
        // here. The metadata owner authenticates the private chain and votes
        // at installation. Stream their values through the bounded copy loop.
        if (successor_archive.recordGroup(key) catch return invalid) |owner| {
            try self.managedKey(row, owner, topology.managed_checkpoint_successor_version, successor_archive.max_value_bytes);
            const address = (try successor_archive.decodeKey(owner, key)).?;
            const roster = try self.transitionCohort(&self.archive_index, address.data);
            roster.archive.observe(address) catch return invalid;
            return null;
        }
        if (checkpoint_change.recordGroup(key) catch return invalid) |owner| {
            try self.managedKey(row, owner, topology.managed_checkpoint_successor_version, checkpoint_change.max_command_bytes);
            const address = (try checkpoint_change.decodeKey(owner, key)).?;
            const roster = try self.transitionCohort(&self.change_index, address.data);
            roster.has_change = true;
            // Both files and approvals use the successor's one-based
            // replica slots. Before collection, files may arrive in any
            // subset. A ballot requires the complete contiguous roster.
            if (self.waiting_for_start) |prior| if (prior != address.data) return invalid;
            self.waiting_for_start = address.data;
            const tip = roster.archive.terminal() catch return invalid;
            if (tip) |published| if (address.slot > published.slots) return invalid;
            switch (address.part) {
                .approval => self.last_approval = address.slot,
                .ballot => self.ballot_files = 0,
                .file => if (self.ballot_files) |*count| {
                    if (address.slot != count.* + 1) return invalid;
                    count.* = address.slot;
                },
                .start => {
                    if (self.ballot_files) |count| {
                        if (count < 2 or self.last_approval > count) return invalid;
                        if (tip) |published| if (published.slots != count) return invalid;
                    } else if (self.last_approval != 0) return invalid;
                    self.waiting_for_start = null;
                    self.last_approval = 0;
                    self.ballot_files = null;
                },
            }
            return null;
        }
        if (!std.mem.startsWith(u8, key[start..], ":managed-checkpoint-proof-")) return null;
        const group = std.fmt.parseInt(u64, key[head.len..start], 16) catch return invalid;
        var buf: [144]u8 = undefined;
        const floor_prefix = try managed_policy.keyPrefix(&buf, group);
        const floor = std.mem.startsWith(u8, key, floor_prefix);
        if (!floor and !std.mem.startsWith(u8, key, try rollout.prefix(&buf, group))) return null;
        try self.managedKey(row, group, topology.managed_checkpoint_pq_version, buffer.len);
        const value = buffer[0..@intCast(row.value_len)];
        try input.readSliceAll(value);
        if (floor) {
            const current = try managed_policy.decodeSnapshotRow(floor_prefix, key, value);
            try self.bindCluster(current.scope.metadata_incarnation);
            const rows = self.cohorts.items;
            const data_group = current.scope.data_group;
            while (self.cohort_index < rows.len and rows[self.cohort_index].group < data_group) : (self.cohort_index += 1) {
                if (rows[self.cohort_index].requiresFloor()) return invalid;
            }
            if (self.cohort_index == rows.len or rows[self.cohort_index].group != data_group or
                !std.mem.eql(u8, &rows[self.cohort_index].digest, &current.cohort)) return invalid;
            const tip = rows[self.cohort_index].archive.terminal() catch return invalid;
            if (tip) |published| if (published.revision != current.revision) return invalid;
            // Reuse the consumed prefix to index just the activated groups.
            rows[self.floor_count] = rows[self.cohort_index];
            self.floor_count += 1;
            self.cohort_index += 1;
        } else {
            const decoded = try rollout.decodeSnapshotRow(a, group, key, value);
            const groups = self.cohorts.items[0..self.floor_count];
            while (self.floor_index < groups.len and groups[self.floor_index].group < decoded.group)
                self.floor_index += 1;
            if (self.floor_index < groups.len and groups[self.floor_index].group == decoded.group) return invalid;
            // Approval keys sort before their intent. The next group cannot
            // start until the previous group's intent has been observed.
            if (self.waiting_for_intent) |pending| if (pending != decoded.group) return invalid;
            if (decoded.intent_cluster) |owner| {
                try self.bindCluster(owner);
                self.waiting_for_intent = null;
            } else self.waiting_for_intent = decoded.group;
        }
        self.seen.managed_checkpoint = true;
        return value;
    }

    // Policy rows must be supplied by the checkpoint, never the public
    // archive. Other private records continue through the bounded copy loop.
    fn policyValue(self: *PublicRows, a: std.mem.Allocator, input: *std.Io.Reader, row: *const Row, buffer: []u8) !?[]const u8 {
        const key = row.key();
        // The private topology record sorts before the policy rows.
        // Neither public verifiers nor the checkpoint flags can grant
        // authority to activate a decoder that the cluster never adopted.
        if (std.mem.startsWith(u8, key, topology.activation_prefix)) {
            if (self.active_version != 0 or row.key_len != key.len or row.value_len > topology.max_activation_bytes) return invalid;
            const group = std.fmt.parseInt(u64, key[topology.activation_prefix.len..], 10) catch return invalid;
            var address: [160]u8 = undefined;
            if (group == 0 or !std.mem.eql(u8, key, try topology.activationKey(&address, group))) return invalid;
            const value = buffer[0..@intCast(row.value_len)];
            try input.readSliceAll(value);
            const active = try topology.decodeActivation(a, value);
            if (active.version < self.required_version) return invalid;
            try self.bindGroup(group);
            try self.bindCluster(active.incarnation);
            self.active_version = active.version;
            return value;
        }
        // The metadata owner validates the private chain. Repair must still
        // require the activated replacement decoder before copying an edge.
        if (enrollment.authorityAddress(key) catch return invalid) |address| {
            if (self.active_version < topology.store_root_replacement_version or row.key_len != key.len or row.value_len == 0)
                return invalid;
            try self.bindGroup(address.group);
            return null;
        }
        if (try self.managedValue(a, input, row, buffer)) |value| return value;
        if (key.len != row.key_len) return null;
        if (std.mem.eql(u8, key, checkpoint.outbox_key)) return invalid;
        if (hybrid.GroupFloor.address(key)) |address| {
            if (self.active_version == 0) return invalid;
            try self.bindGroup(address.group);
            if (row.value_len > buffer.len) return invalid;
            const value = buffer[0..@intCast(row.value_len)];
            try input.readSliceAll(value);
            try self.policies.observeFloor(&self.seen, address.group, .{ .key = key, .value = value }, invalid);
            return value;
        }
        if (enrollment.recordParent(key)) |parent| {
            // The merged stream is ordered by enrollment, verifier, then
            // activation. Never carry a verifier into the next incarnation.
            const id = self.verified orelse return invalid;
            if (!self.policies.native_restore or row.value_len != id.len or
                !std.mem.eql(u8, key[parent.len..], enrollment.native_restore_pq_required_suffix) or
                self.len != parent.len + enrollment.pq_key_suffix.len or
                !std.mem.eql(u8, parent, self.previous[0..parent.len])) return invalid;
            const value = buffer[0..id.len];
            try input.readSliceAll(value);
            if (!std.mem.eql(u8, &id, value)) return invalid;
            self.verified = null;
            self.seen.native_restore = true;
            return value;
        }
        return null;
    }

    fn consume(self: *PublicRows, a: std.mem.Allocator, input: *std.Io.Reader, row: *const Row, report: *Report) ![]const u8 {
        const parent = row.parent() orelse return invalid;
        if (row.value_len > self.value.len or !std.mem.lessThan(u8, self.previous[0..self.len], row.key())) return invalid;
        const bytes = self.value[0..@intCast(row.value_len)];
        try input.readSliceAll(bytes);
        if (parent.len == row.key_len) {
            if (self.pending != null) return invalid;
            const id = try enrollment.Identity.decodeRecord(a, bytes);
            const group = try std.fmt.parseInt(u64, parent["metadata:".len..][0..16], 16);
            var buf: [128]u8 = undefined;
            if (!std.mem.eql(u8, parent, try enrollment.key(&buf, group, id.store_id, id.root_incarnation))) return invalid;
            try self.bindGroup(group);
            try self.bindCluster(id.metadata_incarnation);
            // Historical classical roots need no PQ decoder. Any ML-DSA
            // enrollment must already be covered by the checkpoint itself.
            if (id.pq_key_id != null and self.active_version < topology.pq_store_root_version) return invalid;
            self.verified = null;
            self.pending = id.pq_key_id;
            report.enrollments += 1;
        } else {
            if (!std.mem.eql(u8, parent, self.previous[0..self.len])) return invalid;
            _ = try hybrid.enrolledKey(self.pending orelse return invalid, bytes);
            self.verified = self.pending;
            self.pending = null;
            report.pq_verifiers += 1;
        }
        self.len = row.key_len;
        @memcpy(self.previous[0..self.len], row.key());
        return bytes;
    }
};

fn transform(a: std.mem.Allocator, input: *std.Io.Reader, archive: ?*std.Io.Reader, writer: anytype, expected: [32]u8) !Report {
    var report = Report{ .checkpoint_sha256 = std.fmt.bytesToHex(expected, .lower), .output_sha256 = undefined, .size_bytes = 0 };
    var hash = Sha256.init(.{});
    const header = (try input.takeArray(8)).*;
    const policies = try checkpoint.ProofPolicies.fromCheckpoint(&header);
    if (archive) |source| {
        if (!std.mem.eql(u8, try source.takeArray(8), magic) or !std.mem.eql(u8, try source.takeArray(32), &expected)) return invalid;
        try writer.write(&header);
    } else {
        hash.update(&header);
        try writer.write(magic);
        try writer.write(&expected);
    }
    // Match installation even when the only marker belongs to one root.
    var required: u16 = if (policies.managed_checkpoint) topology.managed_checkpoint_pq_version else 0;
    if (policies.native_restore) required = @max(required, hybrid.Policy.native_restore.version());
    inline for (comptime std.meta.tags(hybrid.GroupFloor).*) |floor| {
        if (@field(policies, @tagName(floor))) required = @max(required, floor.version());
    }
    var public: PublicRows = .{ .policies = policies, .required_version = required };
    defer public.cohorts.deinit(a);
    var buffer: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var current = try Row.read(input);
    var saved = if (archive) |source| try Row.read(source) else null;
    while (current != null or saved != null) {
        if (saved) |*record| {
            const order = if (current) |*row| std.mem.order(u8, record.key(), row.key()) else .lt;
            if (order != .gt) {
                const value = try public.consume(a, archive.?, record, &report);
                if (order == .eq) {
                    if (current.?.value_len != value.len) return invalid;
                    try input.readSliceAll(buffer[0..value.len]);
                    if (!std.mem.eql(u8, buffer[0..value.len], value)) return invalid;
                    current = try Row.read(input);
                } else report.restored_rows += 1;
                try writer.write(&record.header);
                try writer.write(record.key());
                try writer.write(value);
                saved = try Row.read(archive.?);
                continue;
            }
        }
        const row = &current.?;
        if (archive == null) {
            hash.update(&row.header);
            hash.update(row.key());
        } else {
            if (row.parent() != null) return invalid;
            try writer.write(&row.header);
            try writer.write(row.key());
        }
        if (row.parent() != null) {
            const value = try public.consume(a, input, row, &report);
            hash.update(value);
            try writer.write(&row.header);
            try writer.write(row.key());
            try writer.write(value);
        } else if (try public.policyValue(a, input, row, &buffer)) |marker| {
            if (archive == null) hash.update(marker) else try writer.write(marker);
        } else {
            var roster = try public.cohortHasher(a, row);
            defer if (roster) |*state| std.crypto.secureZero(u8, std.mem.asBytes(state));
            var left = row.value_len + row.key_len - row.key().len;
            while (left != 0) {
                const chunk = buffer[0..@min(buffer.len, left)];
                try input.readSliceAll(chunk);
                if (roster) |*state| state.update(chunk);
                if (archive == null) hash.update(chunk) else try writer.write(chunk);
                left -= chunk.len;
            }
            if (roster) |*state| state.final(&public.cohorts.items[public.cohorts.items.len - 1].digest);
        }
        current = try Row.read(input);
    }
    if (public.pending != null or public.waiting_for_intent != null or public.waiting_for_start != null or
        report.enrollments == 0 or !std.meta.eql(policies, public.seen)) return invalid;
    for (public.cohorts.items[public.cohort_index..]) |*roster| if (roster.requiresFloor()) return invalid;
    const output = try writer.finish();
    const actual = if (archive == null) hash.finalResult() else output.sha256;
    if (!std.mem.eql(u8, &actual, &expected)) return error.CheckpointDigestMismatch;
    report.output_sha256 = std.fmt.bytesToHex(output.sha256, .lower);
    report.size_bytes = output.size_bytes;
    return report;
}

// Exercise the restore merge without staging a second plaintext copy.
const DigestWriter = struct {
    hash: Sha256 = .init(.{}),
    size: u64 = 0,

    fn write(self: *@This(), bytes: []const u8) !void {
        self.size = try std.math.add(u64, self.size, bytes.len);
        self.hash.update(bytes);
    }

    fn finish(self: *@This()) !checkpoint.CheckpointArtifact {
        return .{ .size_bytes = self.size, .sha256 = self.hash.finalResult() };
    }
};

pub fn verify(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: []const u8, expected: [32]u8) !Report {
    var writer: DigestWriter = .{};
    defer std.crypto.secureZero(u8, std.mem.asBytes(&writer));
    return process(a, io, path, sidecar, &writer, expected);
}

fn process(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: ?[]const u8, writer: anytype, expected: [32]u8) !Report {
    const dir = std.Io.Dir.cwd();
    const file = try dir.openFile(io, path, .{});
    defer file.close(io);
    const archive = if (sidecar) |name| try dir.openFile(io, name, .{}) else null;
    defer if (archive) |source| source.close(io);
    var buf: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var archive_buf: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &archive_buf);
    var reader = file.reader(io, &buf);
    var saved = if (archive) |source| source.reader(io, &archive_buf) else null;
    return transform(a, &reader.interface, if (saved) |*src| &src.interface else null, writer, expected);
}

pub fn run(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: ?[]const u8, output: []const u8, expected: [32]u8) !Report {
    const dir = std.Io.Dir.cwd();
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const tmp = try std.fmt.allocPrint(a, "{s}.partial-{x}", .{ output, nonce });
    defer a.free(tmp);
    const destination = try dir.createFile(io, tmp, .{ .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer dir.deleteFile(io, tmp) catch {};
    const report = blk: {
        defer destination.close(io);
        var writer: checkpoint.CheckpointWriter = .{ .file = destination, .io = io };
        defer std.crypto.secureZero(u8, &writer.buffer);
        break :blk try process(a, io, path, sidecar, &writer, expected);
    };
    try std.Io.Dir.renamePreserve(dir, tmp, dir, output, io);
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(output) orelse ".");
    return report;
}
