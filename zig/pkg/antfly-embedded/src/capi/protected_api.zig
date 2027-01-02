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

//! Credential-bearing access to named protected tables under the normal
//! embedded root handle. The generic table API never receives a raw child DB.
const h = @import("handles.zig");
const api = @import("db.zig");
const catalog = @import("tables.zig");
const protected = @import("protected_tables.zig");
const std = h.std;
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const Slice = h.capi.Slice;
const Buffer = h.capi.Buffer;
const Code = h.capi.ErrorCode;
const CopyLimits = @import("../storage/lite/protected_copy.zig").Limits;

fn call(ptr: ?*anyopaque, comptime write: bool, args: anytype, comptime body: anytype) Code {
    h.capi.clearLastError();
    const guard = api.enterHandleWithIntent(ptr, .exclusive, if (write) .mutation else .read_only) orelse return h.capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |code| return code;
    catalog.requireDatabase(guard.handle) catch |err| return h.capi.mapError(err);
    @call(.auto, body, .{guard.handle} ++ args) catch |err| return switch (@as(anyerror, err)) {
        // Match archive key failures without disclosing the key ID, path,
        // or which generation of a resumable operation needed the key.
        error.Unavailable => h.capi.recordError(.invalid_argument, "protected table wrapping key unavailable"),
        else => h.capi.mapError(err),
    };
    return .ok;
}

pub fn antfly_db_set_protected_table_authority(ptr: ?*anyopaque, options: Slice, secret: Slice) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_protected_table_authority), .{ .name = "antfly_db_set_protected_table_authority" }), .{ ptr, options, secret });
    return call(ptr, false, .{ options.bytes(), secret.bytes() }, configure);
}
fn configure(root: *h.Handle, options: []const u8, secret: []const u8) !void {
    if (root.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    if (root.protected_authority != null) return error.InvalidArgument;
    root.protected_authority = try protected.Mount.init(root.alloc, options, secret);
}

pub fn antfly_db_set_protected_table_revisions(ptr: ?*anyopaque, auth_revision: u64, catalog_epoch: u64) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_protected_table_revisions), .{ .name = "antfly_db_set_protected_table_revisions" }), .{ ptr, auth_revision, catalog_epoch });
    return call(ptr, false, .{ auth_revision, catalog_epoch }, revise);
}
fn revise(root: *h.Handle, auth_revision: u64, catalog_epoch: u64) !void {
    const authority = root.protected_authority orelse return error.Forbidden;
    if (auth_revision < authority.revision.load(.acquire) or catalog_epoch < authority.epoch.load(.acquire)) return error.InvalidArgument;
    authority.revision.store(auth_revision, .release);
    authority.epoch.store(catalog_epoch, .release);
}

/// The trusted issuer needs the reserved table ID and policy generation to
/// construct its signed proof. This metadata contains no provider secrets.
pub fn antfly_db_protected_table_policy(ptr: ?*anyopaque, name: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_table_policy), .{ .name = "antfly_db_protected_table_policy" }), .{ ptr, name, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), out }, policy);
}
fn policy(root: *h.Handle, name: []const u8, out: *Buffer) !void {
    try catalog.loadCatalog(root);
    const id = root.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const enrollment = root.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    if (root.protected_authority) |mounted| try mounted.verifyCatalogEnrollment(enrollment.value);
    out.* = try api.stringifyJson(enrollment.value);
}

pub fn antfly_db_protected_put(ptr: ?*anyopaque, name: Slice, token: Slice, key: Slice, public_json: Slice, private: Slice) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_put), .{ .name = "antfly_db_protected_put" }), .{ ptr, name, token, key, public_json, private });
    return call(ptr, true, .{ name.bytes(), token.bytes(), key.bytes(), public_json.bytes(), private.bytes() }, put);
}
fn put(root: *h.Handle, name: []const u8, proof: []const u8, key: []const u8, json: []const u8, bytes: []const u8) !void {
    switch (try catalog.getWritableProtected(root, name)) {
        .document => |t| {
            if (bytes.len != 0) return error.InvalidArgument;
            try t.put(proof, key, json);
        },
        .relational => |t| try t.put(proof, key, json, bytes),
    }
}

pub fn antfly_db_protected_document_batch(ptr: ?*anyopaque, name: Slice, token: Slice, intents: ?[*]const h.capi.WriteIntent, count: usize) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_document_batch), .{ .name = "antfly_db_protected_document_batch" }), .{ ptr, name, token, intents, count });
    const Table = @import("../storage/lite/protected_documents.zig").Table;
    if ((intents == null and count != 0) or count > Table.max_batch_count) return h.capi.mapError(error.InvalidArgument);
    return call(ptr, true, .{ name.bytes(), token.bytes(), if (intents) |items| items[0..count] else &.{} }, documentBatch);
}

fn documentBatch(root: *h.Handle, name: []const u8, proof: []const u8, intents: []const h.capi.WriteIntent) !void {
    const table = try catalog.getWritableProtected(root, name);
    if (table != .document) return error.InvalidArgument;
    const Table = @import("../storage/lite/protected_documents.zig").Table;
    const mutations = try root.alloc.alloc(Table.Mutation, intents.len);
    defer root.alloc.free(mutations);
    for (intents, mutations) |intent, *mutation| {
        if (intent.key.ptr == null or (intent.value.ptr == null and intent.value.len != 0) or (intent.is_delete and intent.value.len != 0)) return error.InvalidArgument;
        mutation.* = .{ .key = intent.key.bytes(), .document = if (intent.is_delete) null else intent.value.bytes() };
    }
    try table.document.batch(proof, mutations);
}

pub fn antfly_db_protected_document_patch(ptr: ?*anyopaque, name: Slice, token: Slice, key: Slice, operations: Slice, expected: ?*const u64) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_document_patch), .{ .name = "antfly_db_protected_document_patch" }), .{ ptr, name, token, key, operations, expected });
    for ([_]Slice{ name, token, key, operations }) |arg| if (arg.ptr == null) return h.capi.mapError(error.InvalidArgument);
    return call(ptr, true, .{ name.bytes(), token.bytes(), key.bytes(), operations.bytes(), if (expected) |v| @as(?u64, v.*) else null }, documentPatch);
}

fn documentPatch(root: *h.Handle, name: []const u8, proof: []const u8, row: []const u8, operations: []const u8, expected: ?u64) !void {
    const owner = try catalog.getWritableProtected(root, name);
    if (owner != .document) return error.InvalidArgument;
    try owner.document.patch(proof, row, operations, expected);
}

pub fn antfly_db_protected_document_get_versioned(ptr: ?*anyopaque, name: Slice, token: Slice, key: Slice, decrypt: bool, version_ptr: ?*u64, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_document_get_versioned), .{ .name = "antfly_db_protected_document_get_versioned" }), .{ ptr, name, token, key, decrypt, version_ptr, out_ptr });
    if (version_ptr) |v| v.* = 0;
    if (out_ptr) |buf| buf.* = .{};
    const version = version_ptr orelse return h.capi.mapError(error.InvalidArgument);
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    for ([_]Slice{ name, token, key }) |arg| if (arg.ptr == null) return h.capi.mapError(error.InvalidArgument);
    return call(ptr, false, .{ name.bytes(), token.bytes(), key.bytes(), decrypt, version, out }, getVersioned);
}

fn getVersioned(root: *h.Handle, name: []const u8, proof: []const u8, row: []const u8, decrypt: bool, version: *u64, out: *Buffer) !void {
    const owner = try catalog.getProtected(root, name);
    if (owner != .document) return error.InvalidArgument;
    const doc = (try owner.document.getVersioned(std.heap.c_allocator, proof, row, decrypt, version)) orelse return error.NotFound;
    out.* = .{ .ptr = doc.bytes.ptr, .len = doc.bytes.len };
}

pub fn antfly_db_protected_get(ptr: ?*anyopaque, name: Slice, token: Slice, key: Slice, decrypt: bool, out_ptr: ?*Buffer, bytes_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_get), .{ .name = "antfly_db_protected_get" }), .{ ptr, name, token, key, decrypt, out_ptr, bytes_ptr });
    if (out_ptr) |b| b.* = .{};
    if (bytes_ptr) |b| b.* = .{};
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    const bytes = bytes_ptr orelse return h.capi.mapError(error.InvalidArgument);
    if (out == bytes) return h.capi.mapError(error.InvalidArgument);
    return call(ptr, false, .{ name.bytes(), token.bytes(), key.bytes(), decrypt, out, bytes }, get);
}
fn get(root: *h.Handle, name: []const u8, proof: []const u8, key: []const u8, decrypt: bool, out: *Buffer, bytes: *Buffer) !void {
    const a = std.heap.c_allocator;
    switch (try catalog.getProtected(root, name)) {
        .document => |t| {
            const document = (try t.get(a, proof, key, decrypt)) orelse return error.NotFound;
            out.* = .{ .ptr = document.bytes.ptr, .len = document.bytes.len };
        },
        .relational => |t| {
            const row = (try t.get(a, proof, key, decrypt)) orelse return error.NotFound;
            out.* = .{ .ptr = row.public_json.ptr, .len = row.public_json.len };
            if (row.private_value) |v| bytes.* = .{ .ptr = v.bytes.ptr, .len = v.bytes.len };
        },
    }
}

pub fn antfly_db_protected_delete(ptr: ?*anyopaque, name: Slice, token: Slice, key: Slice) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_delete), .{ .name = "antfly_db_protected_delete" }), .{ ptr, name, token, key });
    return call(ptr, true, .{ name.bytes(), token.bytes(), key.bytes() }, delete);
}
fn delete(root: *h.Handle, name: []const u8, proof: []const u8, key: []const u8) !void {
    switch (try catalog.getWritableProtected(root, name)) {
        inline else => |t| try t.delete(proof, key),
    }
}

pub fn antfly_db_protected_select_json(ptr: ?*anyopaque, name: Slice, token: Slice, sql: Slice, parameters: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_select_json), .{ .name = "antfly_db_protected_select_json" }), .{ ptr, name, token, sql, parameters, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), token.bytes(), sql.bytes(), parameters.bytes(), false, out }, select);
}

pub fn antfly_db_protected_select_decrypted_json(ptr: ?*anyopaque, name: Slice, token: Slice, sql: Slice, parameters: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_select_decrypted_json), .{ .name = "antfly_db_protected_select_decrypted_json" }), .{ ptr, name, token, sql, parameters, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), token.bytes(), sql.bytes(), parameters.bytes(), true, out }, select);
}
fn select(root: *h.Handle, name: []const u8, proof: []const u8, sql: []const u8, params: []const u8, decrypt: bool, out: *Buffer) !void {
    const t = try catalog.getProtected(root, name);
    if (t != .relational) return error.UnsupportedProtectedSql;
    const authority = root.protected_authority orelse return error.Forbidden;
    const memory = authority.options.sql_limits.memory_bytes;
    if (params.len > memory or sql.len > memory) return error.SqlWorkingMemoryLimitExceeded;
    // The parameter arena, compilation and returned rows can coexist.
    // A shared parent budget also covers the encoded response at handoff.
    var budget: @import("../sql/memory_budget.zig") = .{
        .backing = root.alloc,
        .limit = memory,
        .erase_on_free = true,
    };
    const a = budget.allocator();
    var args = record_reader.parseFromSlice([]const std.json.Value, a, if (params.len == 0) "[]" else params, .{}) catch |err| {
        if (err == error.OutOfMemory and budget.isExhausted()) return error.SqlWorkingMemoryLimitExceeded;
        return err;
    };
    defer args.deinit();
    var result = (if (decrypt)
        t.relational.queryProtected(a, proof, sql, args.value)
    else
        t.relational.queryPublic(a, proof, sql, args.value)) catch |err| {
        if (err == error.OutOfMemory and budget.isExhausted()) return error.SqlWorkingMemoryLimitExceeded;
        return err;
    };
    defer result.deinit();
    const size = std.fmt.count("{f}", .{std.json.fmt(result.output, .{})});
    if (size > memory -| budget.live) return error.SqlWorkingMemoryLimitExceeded;
    // Allocate once, so no retired growing buffer can retain plaintext.
    const bytes = try std.heap.c_allocator.alloc(u8, size);
    var encoded: Buffer = .{ .ptr = bytes.ptr, .len = bytes.len };
    errdefer api.antfly_buffer_free_zero(&encoded);
    const written = try std.fmt.bufPrint(bytes, "{f}", .{std.json.fmt(result.output, .{})});
    if (written.len != size) return error.InvalidSqlBackendResponse;
    // Encoding a large result can outlive the signed read proof.
    if (decrypt) try t.relational.confirmProtectedRead(proof) else try t.relational.confirmPublicRead(proof);
    out.* = encoded;
}

pub fn antfly_db_protected_key_dependencies(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_key_dependencies), .{ .name = "antfly_db_protected_key_dependencies" }), .{ ptr, name, operator_secret, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), operator_secret.bytes(), out }, keyDependencies);
}

fn keyDependencies(root: *h.Handle, name: []const u8, secret: []const u8, out: *Buffer) !void {
    const authority = root.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    try catalog.loadCatalog(root);
    if (root.pending_enrollments.get(name)) |entry| {
        if (entry.value.migration == null or root.open_mode == .status_only) return error.Forbidden;
        var arena = std.heap.ArenaAllocator.init(root.alloc);
        defer arena.deinit();
        const verified = try protected.verifyMigration(root, arena.allocator(), entry.value, .{});
        const owner = try protected.openRecordedFile(root.alloc, authority.io.io(), verified.path, try authority.config(verified.confirmed), verified.confirmed.relational_schema);
        defer owner.close();
        const dependencies = switch (owner) {
            inline else => |t| try t.keyDependenciesJson(std.heap.c_allocator, secret),
        };
        out.* = .{ .ptr = dependencies.ptr, .len = dependencies.len };
        return;
    }
    const bytes = if (authority.options.offline_key_inventory)
        try protected.offlineKeyDependencies(std.heap.c_allocator, root, name, secret)
    else switch (try catalog.getProtected(root, name)) {
        inline else => |t| try t.keyDependenciesJson(std.heap.c_allocator, secret),
    };
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
}

pub fn antfly_db_protected_inventory_files(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_inventory_files), .{ .name = "antfly_db_protected_inventory_files" }), .{ ptr, name, operator_secret, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), operator_secret.bytes(), out }, inventoryFiles);
}

fn inventoryFiles(root: *h.Handle, name: []const u8, secret: []const u8, out: *Buffer) !void {
    if (!h.liteOpenModeCanWrite(root.open_mode)) return error.ReadOnly;
    const authority = root.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    try catalog.loadCatalog(root);
    if (root.pending_enrollments.get(name)) |entry| {
        if (entry.value.migration == null) return error.Forbidden;
        var arena = std.heap.ArenaAllocator.init(root.alloc);
        defer arena.deinit();
        const verified = try protected.verifyMigration(root, arena.allocator(), entry.value, .{});
        const bytes = try protected.inventoryPendingMigration(root, verified);
        out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
        return;
    }
    const id = root.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = root.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    const bytes = try protected.inventoryGenerations(root, id, record.value);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
}

pub fn antfly_db_protected_verify_retired_file(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, generation_suffix: Slice) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_verify_retired_file), .{ .name = "antfly_db_protected_verify_retired_file" }), .{ ptr, name, operator_secret, generation_suffix });
    return call(ptr, false, .{ name.bytes(), operator_secret.bytes(), generation_suffix.bytes(), null, false, null }, verifyRetiredFile);
}

pub fn antfly_db_protected_retired_key_dependencies(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, generation_suffix: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_retired_key_dependencies), .{ .name = "antfly_db_protected_retired_key_dependencies" }), .{ ptr, name, operator_secret, generation_suffix, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ name.bytes(), operator_secret.bytes(), generation_suffix.bytes(), null, true, out }, verifyRetiredFile);
}

fn verifyRetiredFile(root: *h.Handle, name: []const u8, secret: []const u8, suffix: []const u8, timeout_ms: ?u32, dependencies: bool, out: ?*Buffer) !void {
    if (!h.liteOpenModeCanWrite(root.open_mode)) return error.ReadOnly;
    const authority = root.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    const version = try protected.decodeGenerationVersion(suffix);
    const work = try (CopyLimits{ .timeout_ms = timeout_ms }).start(authority.io.io());
    try catalog.loadCatalog(root);
    const id = root.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = root.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    var report = @import("../storage/lite/protected_documents.zig").DependencyReport{ .allocator = std.heap.c_allocator };
    // Hold the result until the reservation fence and final path identity
    // have also been verified. A failed verification cannot publish bytes.
    errdefer if (report.bytes) |bytes| report.allocator.free(bytes);
    try protected.verifyRetiredGeneration(root, id, record.value, version, secret, if (dependencies) &report else null, work);
    if (out) |target| {
        if (!dependencies) {
            target.* = try api.stringifyJson(true);
            return;
        }
        const bytes = report.bytes orelse return error.SourceFileChanged;
        target.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    }
}

pub fn antfly_db_protected_reclaim_retired_file(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, generation_suffix: Slice, envelope_sha256: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_reclaim_retired_file), .{ .name = "antfly_db_protected_reclaim_retired_file" }), .{ ptr, name, operator_secret, generation_suffix, envelope_sha256, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), generation_suffix.bytes(), envelope_sha256.bytes(), null, out }, reclaimRetiredFile);
}

fn reclaimRetiredFile(root: *h.Handle, name: []const u8, secret: []const u8, suffix: []const u8, digest: []const u8, timeout_ms: ?u32, out: *Buffer) !void {
    if (!h.liteOpenModeCanWrite(root.open_mode)) return error.ReadOnly;
    const authority = root.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    if (digest.len != 0 and digest.len != 32) return error.InvalidArgument;
    const version = try protected.decodeGenerationVersion(suffix);
    const work = try (CopyLimits{ .timeout_ms = timeout_ms }).start(authority.io.io());
    try catalog.loadCatalog(root);
    const id = root.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = root.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    const removed = try protected.reclaimRetiredGeneration(root, id, record.value, version, if (digest.len == 0) null else digest[0..32].*, secret, work);
    out.* = try api.stringifyJson(removed);
}

/// Bounded operations use the same signed predecessor and removal paths as
/// the non-timed API. Resolve the intent before acquiring the root guard.
pub fn antfly_db_protected_retired_file(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, request: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_retired_file), .{ .name = "antfly_db_protected_retired_file" }), .{ ptr, name, operator_secret, request, out_ptr });
    h.capi.clearLastError();
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    const bytes = request.bytes();
    if (bytes.len > 1024) return h.capi.mapError(error.InvalidArgument);
    const Request = struct {
        action: enum { verify, dependencies, reclaim },
        version: ?[]const u8,
        envelope_sha256: ?[]const u8 = null,
        timeout_ms: u32,
    };
    const parsed = std.json.parseFromSlice(Request, std.heap.c_allocator, bytes, .{}) catch return h.capi.mapError(error.InvalidArgument);
    defer parsed.deinit();
    const op = parsed.value;
    if (op.timeout_ms == 0 or (op.version != null and op.version.?.len == 0)) return h.capi.mapError(error.InvalidArgument);
    const suffix = op.version orelse "";
    if (op.action == .reclaim) {
        const digest = if (op.envelope_sha256) |hex| operationHex(32, hex) catch return h.capi.mapError(error.InvalidArgument) else null;
        const raw: []const u8 = if (digest) |*d| d else "";
        return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), suffix, raw, op.timeout_ms, out }, reclaimRetiredFile);
    }
    if (op.envelope_sha256 != null) return h.capi.mapError(error.InvalidArgument);
    return call(ptr, false, .{ name.bytes(), operator_secret.bytes(), suffix, op.timeout_ms, op.action == .dependencies, out }, verifyRetiredFile);
}

pub fn antfly_db_protected_rewrap_key(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, request: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_rewrap_key), .{ .name = "antfly_db_protected_rewrap_key" }), .{ ptr, name, operator_secret, request, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), request.bytes(), out }, rewrap);
}

fn rewrap(root: *h.Handle, name: []const u8, secret: []const u8, request: []const u8, out: *Buffer) !void {
    if (request.len > 4096) return error.InvalidArgument;
    const Request = struct {
        scope: catalog.RotationScope,
        key_id: []const u8,
        cancel: bool = false,
        timeout_ms: ?u32 = null,
        operation_id: ?[]const u8 = null,
        stage_only: bool = false,
        max_file_bytes: ?u64 = null,
        verified_successor: ?struct { version: []const u8, file_envelope_sha256: []const u8 } = null,
    };
    const parsed = try record_reader.parseFromSlice(Request, root.alloc, request, .{});
    defer parsed.deinit();
    const op = parsed.value;
    const authority = root.protected_authority orelse return error.Forbidden;
    const changed = try catalog.rewrapProtected(root, name, secret, op.scope, op.key_id, .{
        .work = try (CopyLimits{ .timeout_ms = op.timeout_ms }).start(authority.io.io()),
        .cancel = op.cancel,
        .operation_id = if (op.operation_id) |id| try operationHex(16, id) else null,
        .stage_only = op.stage_only,
        .max_file_bytes = op.max_file_bytes,
        .verified_successor = if (op.verified_successor) |receipt| .{
            .version = try operationHex(16, receipt.version),
            .file_envelope_sha256 = try operationHex(32, receipt.file_envelope_sha256),
        } else null,
    });
    out.* = try api.stringifyJson(changed);
}

pub fn antfly_db_protected_pending_migrations(ptr: ?*anyopaque, operator_secret: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_pending_migrations), .{ .name = "antfly_db_protected_pending_migrations" }), .{ ptr, operator_secret, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, false, .{ operator_secret.bytes(), out }, pendingMigrations);
}

fn pendingMigrations(root: *h.Handle, secret: []const u8, out: *Buffer) !void {
    const authority = root.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    try catalog.loadCatalog(root);
    // Discovery must work even if a key provider is temporarily unavailable.
    // Authenticate the catalog receipt without claiming the file is readable.
    const Item = struct {
        table: []const u8,
        table_id: u64,
        rows: u64,
        source_sha256: []const u8,
        file_sha256: ?[]const u8,
        state: enum { copying, cancelling, verified },
        file_id: []const u8,
        // The offline coordinator pins the exact private stage through close.
        stage_id: []const u8,
        operation_id: ?[]const u8,

        fn less(_: void, x: @This(), y: @This()) bool {
            return x.table_id < y.table_id;
        }
    };
    var arena = std.heap.ArenaAllocator.init(root.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var items: std.ArrayList(Item) = .empty;
    var pending = root.pending_enrollments.valueIterator();
    while (pending.next()) |entry| {
        const job = entry.value.migration orelse continue;
        const expected = try entry.value.migrationTag(root.alloc, secret);
        if (!std.crypto.timing_safe.eql([32]u8, expected, entry.value.reservation.tag)) return error.Forbidden;
        try authority.verifyCatalogEnrollment(entry.value.protection);
        try items.append(a, .{
            .table = entry.value.protection.policy.table,
            .table_id = entry.value.protection.policy.table_id,
            .rows = job.rows,
            .source_sha256 = try std.fmt.allocPrint(a, "{x}", .{&job.source_sha256}),
            .file_sha256 = if (job.file_sha256) |digest| try std.fmt.allocPrint(a, "{x}", .{&digest}) else null,
            .state = if (job.cancelling) .cancelling else if (job.file_sha256 == null) .copying else .verified,
            .file_id = try std.fmt.allocPrint(a, "{x}", .{&entry.value.reservation.file_id}),
            .stage_id = try std.fmt.allocPrint(a, "{x}", .{&job.stage}),
            .operation_id = if (job.operation_id) |id| try std.fmt.allocPrint(a, "{x}", .{&id}) else null,
        });
    }
    stable_sort.sort(Item, items.items, {}, Item.less);
    out.* = try api.stringifyJson(items.items);
}

pub fn antfly_db_protected_cancel_plaintext_copy(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, file_id: Slice) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_cancel_plaintext_copy), .{ .name = "antfly_db_protected_cancel_plaintext_copy" }), .{ ptr, name, operator_secret, file_id });
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), file_id.bytes() }, cancelPlaintextCopy);
}

fn cancelPlaintextCopy(root: *h.Handle, name: []const u8, secret: []const u8, id: []const u8) !void {
    if (id.len != 32) return error.InvalidArgument;
    var file_id: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&file_id, id) catch return error.InvalidArgument;
    try catalog.cancelPlaintextCopy(root, name, secret, file_id);
}

pub fn antfly_db_protected_migrate_plaintext(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, schema: Slice, source: Slice, source_sha256: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_migrate_plaintext), .{ .name = "antfly_db_protected_migrate_plaintext" }), .{ ptr, name, operator_secret, schema, source, source_sha256, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), schema.bytes(), source.bytes(), source_sha256.bytes(), false, null, out }, migratePlaintext);
}

pub fn antfly_db_protected_stage_plaintext(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, schema: Slice, source: Slice, source_sha256: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_stage_plaintext), .{ .name = "antfly_db_protected_stage_plaintext" }), .{ ptr, name, operator_secret, schema, source, source_sha256, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), schema.bytes(), source.bytes(), source_sha256.bytes(), true, null, out }, migratePlaintext);
}

pub fn antfly_db_protected_stage_plaintext_page(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, schema: Slice, source: Slice, source_sha256: Slice, window: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_stage_plaintext_page), .{ .name = "antfly_db_protected_stage_plaintext_page" }), .{ ptr, name, operator_secret, schema, source, source_sha256, window, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), schema.bytes(), source.bytes(), source_sha256.bytes(), true, window.bytes(), out }, migratePlaintext);
}

pub fn antfly_db_protected_finish_plaintext(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, schema: Slice, request: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_finish_plaintext), .{ .name = "antfly_db_protected_finish_plaintext" }), .{ ptr, name, operator_secret, schema, request, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), schema.bytes(), request.bytes(), out }, finishPlaintext);
}

fn operationHex(comptime n: usize, input: []const u8) ![n]u8 {
    if (input.len != n * 2) return error.InvalidArgument;
    for (input) |digit| if (!std.ascii.isDigit(digit) and (digit < 'a' or digit > 'f')) return error.InvalidArgument;
    var value: [n]u8 = undefined;
    _ = std.fmt.hexToBytes(&value, input) catch return error.InvalidArgument;
    return value;
}

fn finishPlaintext(root: *h.Handle, name: []const u8, secret: []const u8, schema: []const u8, request: []const u8, out: *Buffer) !void {
    const Request = struct {
        publish: bool,
        table_id: u64,
        file_id: []const u8,
        stage_id: []const u8,
        operation_id: ?[]const u8,
        source_sha256: []const u8,
        file_sha256: []const u8,
        rows: u64,
        timeout_ms: ?u32 = null,
    };
    if (request.len > 1024) return error.InvalidArgument;
    const parsed = std.json.parseFromSlice(Request, root.alloc, request, .{ .duplicate_field_behavior = .@"error" }) catch return error.InvalidArgument;
    defer parsed.deinit();
    const req = parsed.value;
    const limits: @import("../storage/lite/protected_copy.zig").Limits = .{ .timeout_ms = req.timeout_ms };
    const authority = root.protected_authority orelse return error.Forbidden;
    const result = try catalog.migratePlaintext(root, name, secret, schema, try operationHex(32, req.source_sha256), !req.publish, .{ .verified = .{
        .table_id = req.table_id,
        .file_id = try operationHex(16, req.file_id),
        .stage_id = try operationHex(16, req.stage_id),
        .operation_id = if (req.operation_id) |id| try operationHex(16, id) else null,
        .file_sha256 = try operationHex(32, req.file_sha256),
        .rows = req.rows,
        .work = try limits.start(authority.io.io()),
    } });
    try migrationReceipt(out, result, false);
}

fn migratePlaintext(root: *h.Handle, name: []const u8, secret: []const u8, schema: []const u8, source: []const u8, sha256: []const u8, stage_only: bool, window_json: ?[]const u8, out: *Buffer) !void {
    if (sha256.len != 64) return error.InvalidArgument;
    var digest: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, sha256) catch return error.InvalidArgument;
    const Window = @import("../storage/lite/protected_documents.zig").Table.CopyWindow;
    const window: ?Window = if (window_json) |bytes| blk: {
        if (bytes.len > 256) return error.InvalidArgument;
        const Request = struct {
            operation_id: []const u8,
            max_rows: u32,
            after_rows: u64,
            copy_limits: @import("../storage/lite/protected_copy.zig").Limits = .{},
        };
        const parsed = std.json.parseFromSlice(Request, root.alloc, bytes, .{ .duplicate_field_behavior = .@"error" }) catch return error.InvalidArgument;
        defer parsed.deinit();
        const id = try operationHex(16, parsed.value.operation_id);
        const authority = root.protected_authority orelse return error.Forbidden;
        break :blk .{
            .operation_id = id,
            .max_rows = parsed.value.max_rows,
            .after_rows = parsed.value.after_rows,
            .work = try parsed.value.copy_limits.start(authority.io.io()),
        };
    } else null;
    const result = try catalog.migratePlaintext(root, name, secret, schema, digest, stage_only, .{ .copy = .{ .source = source, .window = window } });
    try migrationReceipt(out, result, window != null);
}

fn migrationReceipt(out: *Buffer, result: @import("../storage/lite/protected_documents.zig").Table.MigrationReceipt, bounded: bool) !void {
    if (bounded) {
        out.* = try api.stringifyJson(.{ .rows = result.rows, .resumed_rows = result.resumed_rows, .source_sha256 = std.fmt.bytesToHex(result.source_sha256, .lower)[0..], .file_id = std.fmt.bytesToHex(result.enrollment.file_id, .lower)[0..], .verified = result.copy_complete });
        return;
    }
    out.* = try api.stringifyJson(.{ .rows = result.rows, .resumed_rows = result.resumed_rows, .source_sha256 = std.fmt.bytesToHex(result.source_sha256, .lower)[0..], .file_id = std.fmt.bytesToHex(result.enrollment.file_id, .lower)[0..] });
}

pub fn antfly_db_protected_rekey_field(ptr: ?*anyopaque, name: Slice, operator_secret: Slice, request: Slice, out_ptr: ?*Buffer) callconv(.c) Code {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_protected_rekey_field), .{ .name = "antfly_db_protected_rekey_field" }), .{ ptr, name, operator_secret, request, out_ptr });
    const out = out_ptr orelse return h.capi.mapError(error.InvalidArgument);
    out.* = .{};
    return call(ptr, true, .{ name.bytes(), operator_secret.bytes(), request.bytes(), out }, rekey);
}

fn rekey(root: *h.Handle, name: []const u8, secret: []const u8, request: []const u8, out: *Buffer) !void {
    const operation = @import("field_rekey.zig");
    if (request.len > 4096) return error.InvalidArgument;
    const parsed = try record_reader.parseFromSlice(operation.Request, root.alloc, request, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    out.* = try api.stringifyJson(try operation.advance(root, name, secret, parsed.value));
}

comptime {
    @import("exports.zig").publish(@This(), &.{ "antfly_db_set_protected_table_authority", "antfly_db_set_protected_table_revisions", "antfly_db_protected_table_policy", "antfly_db_protected_put", "antfly_db_protected_document_batch", "antfly_db_protected_document_patch", "antfly_db_protected_document_get_versioned", "antfly_db_protected_get", "antfly_db_protected_delete", "antfly_db_protected_select_json", "antfly_db_protected_select_decrypted_json", "antfly_db_protected_key_dependencies", "antfly_db_protected_inventory_files", "antfly_db_protected_verify_retired_file", "antfly_db_protected_retired_key_dependencies", "antfly_db_protected_reclaim_retired_file", "antfly_db_protected_retired_file", "antfly_db_protected_rewrap_key", "antfly_db_protected_rekey_field", "antfly_db_protected_migrate_plaintext", "antfly_db_protected_stage_plaintext", "antfly_db_protected_stage_plaintext_page", "antfly_db_protected_finish_plaintext", "antfly_db_protected_pending_migrations", "antfly_db_protected_cancel_plaintext_copy" });
}

test "capi named protected table enrollment guards ordinary access and database backups across reopen" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    const base = try dir.dir.realPathFileAlloc(io, ".", temp);
    const path = try std.fmt.allocPrintSentinel(temp, "{s}/medical", .{base}, 0);
    try dir.dir.writeFile(io, .{ .sub_path = "disk", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try dir.dir.writeFile(io, .{ .sub_path = "field", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const disk = try dir.dir.realPathFileAlloc(io, "disk", temp);
    const field = try dir.dir.realPathFileAlloc(io, "field", temp);
    const options: protected.Options = .{ .issuer = "hospital", .database = "main", .auth_revision = 7, .catalog_epoch = 4, .file_keyring = disk, .field_keyring = field };
    const cfg = Slice.fromSlice(try std.json.Stringify.valueAlloc(temp, options, .{}));
    const secret = "11111111111111111111111111111111";
    const name = Slice.fromSlice("vitals");
    const key = Slice.fromSlice("visit");
    const public = Slice.fromSlice("{\"visits\":3}");
    const private = Slice.fromSlice("private-marker\x00\xff");
    const schema =
        \\{"version":1,"storage_mode":"protected_relational","managed_encryption":{"field":"notes","read_role":"11111111111111111111111111111111","write_role":"22222222222222222222222222222222","decrypt_role":"33333333333333333333333333333333"},"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"visits":{"type":"integer"},"notes":{"type":"blob"}},"required":["visits","notes"],"additionalProperties":false}}}}
    ;
    var root: ?*anyopaque = null;
    defer api.antfly_db_close(root);
    try std.testing.expectEqual(Code.ok, api.antfly_db_open(path, &root));
    var archive: Buffer = .{};
    defer api.antfly_buffer_free(&archive);
    try std.testing.expectEqual(Code.ok, api.antfly_db_backup(root, &archive));
    try std.testing.expect(catalog.antfly_db_create_table_json(root, name, .fromSlice(schema)) != .ok);
    try std.testing.expectEqual(Code.ok, antfly_db_set_protected_table_authority(root, cfg, .fromSlice(secret)));
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_create_table_json(root, name, .fromSlice(schema)));
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_create_table_json(root, .fromSlice("public_docs"), .fromSlice("{}")));
    var listing: Buffer = .{};
    defer api.antfly_buffer_free(&listing);
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_list_tables_json(root, &listing));
    try std.testing.expectEqualStrings("[\"default\",\"public_docs\",\"vitals\"]", listing.ptr.?[0..listing.len]);
    var descriptor: Buffer = .{};
    defer api.antfly_buffer_free(&descriptor);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_table_policy(root, name, &descriptor));
    const enroll = try std.json.parseFromSliceLeaky(@import("../storage/lite/embedded_catalog.zig").Protection, temp, descriptor.ptr.?[0..descriptor.len], .{});
    try std.testing.expectEqualStrings("vitals", enroll.policy.table);
    const roles = @import("../usermgr/row_policy_authority.zig");
    const alias = @import("../system_catalog/privileges.zig").role_alias_prefix;
    const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
    const rdr = "11111111111111111111111111111111";
    const writer = "22222222222222222222222222222222";
    const hidden = "33333333333333333333333333333333";
    const reader = Slice.fromSlice(try roles.sign(temp, secret, options.issuer, .{ .principal = "reader", .roles = &.{alias ++ rdr}, .sql_roles = &.{rdr}, .auth_revision = 7 }, enroll.policy.principalScope(.read), now));
    const author = Slice.fromSlice(try roles.sign(temp, secret, options.issuer, .{ .principal = "writer", .roles = &.{alias ++ writer}, .sql_roles = &.{writer}, .auth_revision = 7 }, enroll.policy.principalScope(.write), now));
    const clinician = Slice.fromSlice(try roles.sign(temp, secret, options.issuer, .{ .principal = "doctor", .roles = &.{ alias ++ rdr, alias ++ hidden }, .sql_roles = &.{ rdr, hidden }, .auth_revision = 7 }, enroll.policy.principalScope(.read), now));
    try std.testing.expectEqual(Code.ok, antfly_db_protected_put(root, name, author, key, public, private));
    var generic: ?*anyopaque = null;
    try std.testing.expect(catalog.antfly_db_open_table(root, name, &generic) != .ok);
    try std.testing.expect(catalog.antfly_db_drop_table(root, name) != .ok);
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_open_table(root, .fromSlice("public_docs"), &generic));
    api.antfly_db_close(generic);
    var rejected: Buffer = .{};
    try std.testing.expect(api.antfly_db_backup(root, &rejected) != .ok);
    try std.testing.expect(rejected.ptr == null);
    try std.testing.expect(api.antfly_db_backup_json(root, .fromSlice("{\"tables\":[\"vitals\"]}"), &rejected) != .ok);
    var selected: Buffer = .{};
    defer api.antfly_buffer_free(&selected);
    try std.testing.expectEqual(Code.ok, api.antfly_db_backup_json(root, .fromSlice("{\"tables\":[\"public_docs\"]}"), &selected));
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_drop_table(root, .fromSlice("public_docs")));
    var rows: Buffer = .{};
    defer api.antfly_buffer_free(&rows);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_select_json(root, name, reader, .fromSlice("SELECT visits FROM vitals WHERE visits = $1"), .fromSlice("[3]"), &rows));
    try std.testing.expect(std.mem.indexOf(u8, rows.ptr.?[0..rows.len], "visits") != null);
    try std.testing.expectEqual(Code.invalid_argument, antfly_db_protected_select_json(root, name, clinician, .fromSlice("SELECT notes FROM vitals"), .fromSlice("[]"), &rejected));

    const select_private = Slice.fromSlice("SELECT notes FROM vitals WHERE visits = $1");
    const arguments = Slice.fromSlice("[3]");
    try std.testing.expect(antfly_db_protected_select_decrypted_json(root, name, reader, select_private, arguments, &rejected) != .ok);
    try std.testing.expect(rejected.ptr == null and rejected.len == 0);
    var decrypted: Buffer = .{};
    defer api.antfly_buffer_free_zero(&decrypted);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_select_decrypted_json(root, name, clinician, select_private, arguments, &decrypted));
    const decoded = try std.json.parseFromSliceLeaky(std.json.Value, temp, decrypted.ptr.?[0..decrypted.len], .{});
    try std.testing.expectEqualStrings("\\x707269766174652d6d61726b657200ff", decoded.object.get("rows").?.array.items[0].array.items[0].string);

    const documents = Slice.fromSlice("reports");
    const doc_schema =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reviewer","write_role":"author","decrypt_role":"doctor"}}
    ;
    try std.testing.expectEqual(Code.ok, catalog.antfly_db_create_table_json(root, documents, .fromSlice(doc_schema)));
    var doc_descriptor: Buffer = .{};
    defer api.antfly_buffer_free(&doc_descriptor);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_table_policy(root, documents, &doc_descriptor));
    const doc = try std.json.parseFromSliceLeaky(@import("../storage/lite/embedded_catalog.zig").Protection, temp, doc_descriptor.ptr.?[0..doc_descriptor.len], .{});
    const doc_write = Slice.fromSlice(try roles.sign(temp, secret, options.issuer, .{ .principal = "writer", .roles = &.{"author"}, .auth_revision = 7 }, doc.policy.principalScope(.write), now));
    const doc_read = Slice.fromSlice(try roles.sign(temp, secret, options.issuer, .{ .principal = "reviewer", .roles = &.{"reviewer"}, .auth_revision = 7 }, doc.policy.principalScope(.read), now));
    const empty = Slice.fromSlice("");
    try std.testing.expectEqual(Code.ok, antfly_db_protected_put(root, documents, doc_write, key, .fromSlice("{\"visits\":3,\"notes\":\"sensitive\"}"), empty));
    try std.testing.expect(antfly_db_protected_put(root, documents, author, key, public, empty) != .ok);
    api.antfly_db_close(root);
    root = null;
    var report: Buffer = .{};
    defer api.antfly_buffer_free(&report);
    try std.testing.expect(api.antfly_restore_backup_json(path, null, .{ .ptr = archive.ptr, .len = archive.len }, true, &report) != .ok);
    try std.testing.expectEqual(Code.ok, api.antfly_db_open(path, &root));
    var result: Buffer = .{};
    var bytes: Buffer = .{};
    defer api.antfly_buffer_free_zero(&result);
    defer api.antfly_buffer_free_zero(&bytes);
    try std.testing.expect(antfly_db_protected_get(root, name, reader, key, false, &result, &bytes) != .ok);
    try std.testing.expectEqual(Code.ok, antfly_db_set_protected_table_authority(root, cfg, .fromSlice(secret)));
    try std.testing.expect(antfly_db_protected_get(root, name, reader, key, true, &result, &bytes) != .ok);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_get(root, name, clinician, key, true, &result, &bytes));
    try std.testing.expectEqualStrings(public.bytes(), result.ptr.?[0..result.len]);
    try std.testing.expectEqualSlices(u8, private.bytes(), bytes.ptr.?[0..bytes.len]);
    var visible: Buffer = .{};
    var no_private: Buffer = .{};
    defer api.antfly_buffer_free_zero(&visible);
    try std.testing.expectEqual(Code.ok, antfly_db_protected_get(root, documents, doc_read, key, false, &visible, &no_private));
    try std.testing.expectEqualStrings(public.bytes(), visible.ptr.?[0..visible.len]);
    try std.testing.expect(no_private.ptr == null);
    try std.testing.expectEqual(Code.ok, antfly_db_set_protected_table_revisions(root, 8, 5));
    try std.testing.expect(antfly_db_protected_select_decrypted_json(root, name, clinician, select_private, arguments, &rejected) != .ok);
    try std.testing.expect(rejected.ptr == null and rejected.len == 0);
    try std.testing.expect(antfly_db_protected_delete(root, name, author, key) != .ok);
}
