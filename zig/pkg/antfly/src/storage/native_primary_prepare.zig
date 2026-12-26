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

//! Storage kernel implementation of the node-local native primary admission.
const std = @import("std");
const local = @import("antfly_local_sources");
const abi = @import("kernel_owner_abi");
const policy = local.common_config.primary_key_policy;
const db_mod = local.storage_db_selected_root.db;

/// The backend retains the wrapping provider for the owner's lifetime.
pub const Keys = struct {
    keyring_path: []u8,
    keyring: local.common_secret_keyring.Keyring,
    primary_owner: [64]u8,
    journal_owner: [64]u8,
    binding: policy.Binding,
    policy_id: policy.PolicyId,

    pub fn init(a: std.mem.Allocator, io: std.Io, request: *const abi.NativePrimaryPrepareRequest) !*Keys {
        const binding: policy.Binding = .{
            .metadata_incarnation = request.metadata_incarnation,
            .replica_root_incarnation = std.mem.readInt(u128, &request.root_incarnation, .big),
            .group_id = request.group_id,
            .role = .{ .table_primary = .{ .table_id = request.table_id, .shard_id = request.shard_id, .range_id = request.range_id } },
        };
        const policy_id: policy.PolicyId = .{ .bytes = request.policy_id };
        const primary_owner = try binding.owner(policy_id);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/native-primary/change-journal/v1");
        hash.update(&primary_owner);
        const journal_owner = std.fmt.bytesToHex(hash.finalResult(), .lower);
        const path = try a.dupe(u8, request.keyring_path.slice());
        errdefer a.free(path);
        const keys = try a.create(Keys);
        keys.* = .{
            .keyring_path = path,
            .keyring = .{ .alloc = a, .io = io, .path = path },
            .primary_owner = primary_owner,
            .journal_owner = journal_owner,
            .binding = binding,
            .policy_id = policy_id,
        };
        return keys;
    }

    pub fn deinit(self: *Keys, a: std.mem.Allocator) void {
        a.free(self.keyring_path);
        a.destroy(self);
    }

    pub fn configure(self: *Keys, opts: *db_mod.OpenOptions, create: bool) void {
        const io = self.keyring.io;
        const provider = self.keyring.provider();
        opts.table_storage = .{ .primary_key_policy_id = self.policy_id };
        opts.managed_primary_binding = self.binding;
        opts.primary_backend.lsm.backend.create_if_missing = create;
        opts.primary_backend.lsm.directory_key = .{
            .io = io,
            .provider = provider,
            .owner = &self.primary_owner,
            .index_format = local.common_directory_key.IndexFormat.current,
        };
        opts.change_journal_directory_key = .{
            .io = io,
            .provider = provider,
            .owner = &self.journal_owner,
        };
    }
};

pub fn preparedRange(request: *const abi.NativePrimaryPrepareRequest) local.storage_byte_range.ByteRange {
    return .{ .start = request.range_start.slice(), .end = request.range_end.slice() };
}

pub fn requirePrepared(a: std.mem.Allocator, db: *db_mod.DB, request: *const abi.NativePrimaryPrepareRequest) !void {
    const actual = db.getRange();
    const expected = preparedRange(request);
    if (!std.mem.eql(u8, actual.start, expected.start) or !std.mem.eql(u8, actual.end, expected.end))
        return error.InvalidPrimaryKeyPolicyBinding;
    const installed = (try db.getSchemaJson(a)) orelse return error.InvalidPrimaryKeyPolicyBinding;
    defer a.free(installed);
    if (!std.mem.eql(u8, installed, request.schema_json.slice())) return error.InvalidPrimaryKeyPolicyBinding;
}

pub fn prepare(a: std.mem.Allocator, runtime: *db_mod.background_runtime.BackendRuntime, request: *const abi.NativePrimaryPrepareRequest) !void {
    const io = runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const create = request.create != 0;
    const identity: local.storage_db_doc_identity.Namespace = .{ .table_id = request.table_id, .shard_id = request.shard_id, .range_id = request.range_id };
    const keys = try Keys.init(a, io, request);
    defer keys.deinit(a);
    var opts: db_mod.OpenOptions = .{
        .identity_namespace = identity,
        .online_source_authority = .raft,
        .require_existing_catalog = !create,
        .backend_runtime = runtime,
        .open_mode = if (create) .writer_no_replay else .query_readonly,
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .start_independent_maintenance = false,
        .start_resolver_workers = false,
        .initial_owner_range = if (create) .{ .range = preparedRange(request), .namespace = identity } else null,
    };
    keys.configure(&opts, create);
    const path = request.path.slice();
    if (create) try std.Io.Dir.cwd().createDir(io, path, .default_dir);
    var db = try db_mod.DB.open(a, path, opts);
    defer db.close();
    if (create) {
        try db.setSchemaJson(a, request.schema_json.slice());
        try db.sync(true);
    }
    try requirePrepared(a, &db, request);
}
