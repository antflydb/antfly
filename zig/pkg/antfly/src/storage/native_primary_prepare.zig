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

pub fn prepare(a: std.mem.Allocator, runtime: *db_mod.background_runtime.BackendRuntime, request: *const abi.NativePrimaryPrepareRequest) !void {
    const io = runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const create = request.create != 0;
    const namespace: policy.Namespace = .{ .table_id = request.table_id, .shard_id = request.shard_id, .range_id = request.range_id };
    const identity: local.storage_db_doc_identity.Namespace = .{ .table_id = request.table_id, .shard_id = request.shard_id, .range_id = request.range_id };
    const range: local.storage_byte_range.ByteRange = .{ .start = request.range_start.slice(), .end = request.range_end.slice() };
    const schema_json = request.schema_json.slice();
    const policy_id: policy.PolicyId = .{ .bytes = request.policy_id };
    const binding: policy.Binding = .{
        .metadata_incarnation = request.metadata_incarnation,
        .replica_root_incarnation = std.mem.readInt(u128, &request.root_incarnation, .big),
        .group_id = request.group_id,
        .role = .{ .table_primary = namespace },
    };
    const owner = try binding.owner(policy_id);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = request.keyring_path.slice() };
    var opts: db_mod.OpenOptions = .{
        .table_storage = .{ .primary_key_policy_id = policy_id },
        .managed_primary_binding = binding,
        .identity_namespace = identity,
        .backend_runtime = runtime,
        .open_mode = if (create) .writer_no_replay else .query_readonly,
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .start_independent_maintenance = false,
        .start_resolver_workers = false,
        .initial_owner_range = if (create) .{ .range = range, .namespace = identity } else null,
    };
    opts.primary_backend.lsm.backend.create_if_missing = create;
    opts.primary_backend.lsm.directory_key = .{
        .io = io,
        .provider = ring.provider(),
        .owner = &owner,
        .index_format = .paged_vector_metadata,
    };
    const path = request.path.slice();
    if (create) try std.Io.Dir.cwd().createDir(io, path, .default_dir);
    var db = try db_mod.DB.open(a, path, opts);
    defer db.close();
    const actual = db.getRange();
    if (!std.mem.eql(u8, actual.start, range.start) or !std.mem.eql(u8, actual.end, range.end))
        return error.InvalidPrimaryKeyPolicyBinding;
    if (create) {
        try db.setSchemaJson(a, schema_json);
        try db.sync(true);
    } else {
        const installed = (try db.getSchemaJson(a)) orelse return error.InvalidPrimaryKeyPolicyBinding;
        defer a.free(installed);
        if (!std.mem.eql(u8, installed, schema_json)) return error.InvalidPrimaryKeyPolicyBinding;
    }
}
