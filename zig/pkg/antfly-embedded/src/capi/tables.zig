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

//! Durable logical table ownership for an embedded database. Table IDs never
//! repeat: DROP followed by CREATE cannot expose the previous table's data.
const h = @import("handles.zig");
const api = @import("db.zig");
const std = h.std;
const stable_sort = @import("../common/stable_sort.zig");
const catalog = @import("../storage/lite/embedded_catalog.zig");
const protected = @import("protected_tables.zig");
pub const catalog_key = catalog.key;
const Record = catalog.Record;
pub const Table = struct {
    name: []u8,
    id: u64,
    namespace: []u8,
    directory_key_owner: [64]u8 = undefined,
    db: h.db_mod.DB,
    context_host: @import("context_dependencies.zig").Host = .{},
    // The open mutex protects the transition from an internal recovery
    // handle to a namespace other tables' workers may read.
    context_admission: enum { pending, blocked, published } = .pending,
    owned_query_embedder: @FieldType(h.db_mod.DB, "resolution_embedder") = null,
};

fn openTable(handle: *h.Handle, name: []const u8, id: u64) !*Table {
    const alloc = handle.alloc;
    const table = try alloc.create(Table);
    errdefer alloc.destroy(table);
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const namespace = try catalog.namespaceAlloc(alloc, id);
    errdefer alloc.free(namespace);
    const path = if (handle.owned_lite_backend != null)
        try alloc.dupe(u8, handle.embedded_path orelse return error.UnsupportedSqlExecution)
    else
        try std.fs.path.join(alloc, &.{ handle.embedded_path orelse return error.UnsupportedSqlExecution, namespace });
    defer alloc.free(path);
    var options = handle.embedded_open_options;
    options.open_mode = handle.open_mode;
    if (options.embedded_directory_upgrade) |*admission| {
        admission.parent = .{ .manager = handle.db.core.index_manager, .store = handle.db.core.store };
    }
    options.backend_runtime = handle.db.backend_runtime;
    options.identity_namespace = .{ .table_id = id, .shard_id = id, .range_id = id };
    options.prefer_existing_identity_namespace = false;
    options.online_source_authority = .native;
    // The root restores this namespace's managed providers after open. Do not
    // start a temporary providerless runtime against a persisted replay tail.
    if (handle.embedded_native_providers) options.enrichment = null;
    if (handle.owned_lite_backend) |*backend| try backend.configureDbOpenOptionsForNamespace(&options, namespace);
    // Any C API caller's thread can open a table; its stack is not ours.
    // Opens are rare (tables stay open), so each gets its own thread rather
    // than queueing behind the owner's runtime opens.
    table.* = .{ .name = owned_name, .id = id, .namespace = namespace, .db = undefined };
    if (handle.directory_keys) |keys| options.primary_backend.lsm.directory_key = keys.table(id, &table.directory_key_owner);
    table.db = try @import("lite_connection.zig").callOnOpenStack(null, h.db_mod.DB.open, .{ alloc, path, options });
    table.db.local_execution.row_policy_table_name = table.name;
    errdefer {
        table.db.close();
        if (table.owned_query_embedder) |embedder| embedder.deinit(alloc);
    }
    if (handle.lite_scheduling_owner) |owner|
        table.db.borrowed_group_source_state = try owner.groupSourceState(&table.db);
    @import("entity_sink.zig").attach(handle, &table.db);
    try @import("context_dependencies.zig").attach(handle, table);
    try api.refreshLiteManagedEmbeddingRuntimeForDatabase(handle, &table.db, table.name, &table.owned_query_embedder);
    if (handle.embedded_open_options.start_optional_runtime_workers) table.db.startResidentBackgroundWorkersIfNeeded();
    return table;
}

fn destroy(handle: *h.Handle, table: *Table) void {
    handle.context_directory.retire(table, handle.embedded_table_records.get(table.name) != table.id);
    if (handle.lease_snapshot) table.db.closeImmutableSnapshot() else table.db.close();
    if (table.owned_query_embedder) |embedder| embedder.deinit(handle.alloc);
    handle.alloc.free(table.name);
    handle.alloc.free(table.namespace);
    handle.alloc.destroy(table);
}

pub fn closeAll(handle: *h.Handle) void {
    var owners = handle.protected_owners.valueIterator();
    while (owners.next()) |owner| owner.close();
    handle.protected_owners.deinit(handle.alloc);
    handle.protected_owners = .empty;
    var iterator = handle.embedded_tables.valueIterator();
    while (iterator.next()) |table| destroy(handle, table.*);
    handle.embedded_tables.deinit(handle.alloc);
    handle.embedded_tables = .empty;
    handle.embedded_table_errors.deinit(handle.alloc);
    handle.embedded_table_errors = .empty;
    clearCatalogRecords(handle);
}

fn clearCatalogRecords(handle: *h.Handle) void {
    var pending = handle.pending_enrollments.valueIterator();
    while (pending.next()) |record| record.deinit();
    handle.pending_enrollments.deinit(handle.alloc);
    handle.pending_enrollments = .empty;
    var records = handle.protected_records.valueIterator();
    while (records.next()) |record| record.deinit();
    handle.protected_records.deinit(handle.alloc);
    handle.protected_records = .empty;
    var names = handle.embedded_table_records.keyIterator();
    while (names.next()) |name| handle.alloc.free(name.*);
    handle.embedded_table_records.deinit(handle.alloc);
    handle.embedded_table_records = .empty;
    handle.embedded_catalog_loaded = false;
    handle.embedded_tables_discovered = false;
}

/// Catalog discovery never opens an index/provider belonging to another table.
pub fn loadCatalog(handle: *h.Handle) !void {
    if (handle.embedded_catalog_loaded) return;
    var read = try handle.db.core.store.beginReadTxn();
    defer read.abort();
    const bytes = read.get(catalog_key) catch |err| switch (err) {
        error.NotFound => {
            handle.embedded_catalog_loaded = true;
            return;
        },
        else => return err,
    };
    const parsed = try catalog.decode(handle.alloc, bytes);
    defer parsed.deinit();
    errdefer clearCatalogRecords(handle);
    for (parsed.value.reservations) |reservation| {
        const owned = try reservation.clone(handle.alloc);
        errdefer owned.deinit();
        try handle.pending_enrollments.putNoClobber(handle.alloc, owned.value.protection.policy.table, owned);
    }
    for (parsed.value.tables) |record| {
        if (record.protection) |policy| {
            const owned = try policy.clone(handle.alloc);
            errdefer owned.deinit();
            try handle.protected_records.putNoClobber(handle.alloc, record.id, owned);
        }
        const name = try handle.alloc.dupe(u8, record.name);
        errdefer handle.alloc.free(name);
        try handle.embedded_table_records.putNoClobber(handle.alloc, name, record.id);
    }
    try handle.context_directory.load(handle.alloc, handle.embedded_table_records);
    handle.embedded_next_table_id = parsed.value.next_id;
    handle.embedded_catalog_loaded = true;
}

/// Explicit database-wide maintenance opens its namespaces; normal open/status
/// and point access do not require unrelated tables to be healthy.
pub fn load(handle: *h.Handle) !void {
    handle.embedded_tables_discovered = false;
    try loadCatalog(handle);
    if (handle.protected_records.count() != 0 or handle.pending_enrollments.count() != 0) return error.Forbidden;
    try loadOrdinary(handle);
}

/// Protected schemas cannot own outgoing foreign keys, resolver bindings, or
/// references into generic table storage. Load every possible ordinary owner.
pub fn loadOrdinary(handle: *h.Handle) !void {
    try loadCatalog(handle);
    var entries = handle.embedded_table_records.iterator();
    while (entries.next()) |entry| {
        if (!handle.protected_records.contains(entry.value_ptr.*)) _ = try get(handle, entry.key_ptr.*);
    }
    handle.embedded_tables_discovered = !admissionDeferred(handle);
}

/// Integrity and unqualified DDL need every namespace, including inbound FK
/// owners. This is handle-local: a refreshed native view starts undiscovered
/// even when its durable recovery state is known clean. Cache discovery so
/// repeated statements do not enumerate/open every table again.
pub fn ensureDiscovered(handle: *h.Handle) !void {
    if (!handle.embedded_tables_discovered) try loadAvailable(handle);
}

/// Background discovery isolates a broken namespace and exposes its error in
/// pending-work diagnostics instead of stranding healthy tables' maintenance.
pub fn loadAvailable(handle: *h.Handle) !void {
    // Retain diagnostics until each namespace passes admission. A partial
    // rescan must not hide a failed cached DB or mark discovery complete.
    handle.embedded_tables_discovered = false;
    try loadCatalog(handle);
    var entries = handle.embedded_table_records.iterator();
    while (entries.next()) |entry| {
        if (handle.protected_records.contains(entry.value_ptr.*)) continue;
        const name = entry.key_ptr.*;
        _ = get(handle, name) catch |err| {
            handle.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
            defer handle.embedded_table_open_mutex.unlock(h.handleLockIo());
            // A concurrent retry may already have readmitted this table.
            if (handle.embedded_tables.get(name)) |table| if (admitted(handle, table)) continue;
            try handle.embedded_table_errors.put(handle.alloc, name, @errorName(err));
            continue;
        };
    }
    // Keep unavailable namespaces retryable on hosted handles too: they may
    // have no maintenance worker to retry a transient open failure for us.
    handle.embedded_tables_discovered = handle.embedded_table_errors.count() == 0 and !admissionDeferred(handle);
}

fn persist(handle: *h.Handle) !void {
    const records = try handle.alloc.alloc(Record, handle.embedded_table_records.count());
    defer handle.alloc.free(records);
    var iterator = handle.embedded_table_records.iterator();
    for (records) |*record| {
        const table = iterator.next().?;
        record.* = .{ .name = table.key_ptr.*, .id = table.value_ptr.*, .protection = if (handle.protected_records.get(table.value_ptr.*)) |policy| policy.value else null };
    }
    stable_sort.sort(Record, records, {}, struct {
        fn less(_: void, a: Record, b: Record) bool {
            return std.mem.lessThan(u8, a.name, b.name);
        }
    }.less);
    const reservations = try handle.alloc.alloc(catalog.Reservation, handle.pending_enrollments.count());
    defer handle.alloc.free(reservations);
    var pending = handle.pending_enrollments.valueIterator();
    for (reservations) |*reserved| reserved.* = pending.next().?.value;
    stable_sort.sort(catalog.Reservation, reservations, {}, struct {
        fn less(_: void, left: catalog.Reservation, right: catalog.Reservation) bool {
            return left.protection.policy.table_id < right.protection.policy.table_id;
        }
    }.less);
    const bytes = try catalog.encode(handle.alloc, .{ .next_id = handle.embedded_next_table_id, .tables = records, .reservations = reservations });
    defer handle.alloc.free(bytes);
    var write = try handle.db.core.store.beginWriteTxn();
    errdefer write.abort();
    try write.put(catalog_key, bytes);
    write.commit() catch {
        // An uncertain catalog publication cannot be followed by operations
        // using the old in-memory catalog. Reopening reloads durable truth.
        handle.sql_decision_uncertain = true;
        return error.SqlMutationOutcomeUnknown;
    };
}

pub fn noteReaderVersion(handle: *h.Handle) !void {
    const root = handle.parent_handle orelse handle;
    if (root == handle) return;
    const database = handle.database();
    const version = try database.core.index_manager.authoritativeReaderVersion(database.core.store);
    // Temporary fences belong to the child's reservation. Status combines the
    // effective versions of loaded tables; only permanent format requirements
    // are stamped into the root. Preserve a root reservation's baseline too.
    try root.db.core.index_manager.aggregateAuthoritativeReaderVersion(root.db.core.store, version);
}

pub fn requireDatabase(handle: *h.Handle) !void {
    if (handle.parent_id != null) return error.InvalidArgument;
    if (handle.storage_owner_context != null or handle.storage_owner_path != null or handle.storage_owner_group_id != 0 or handle.readable_lease_hook != null) return error.UnsupportedSqlExecution;
}

/// Borrow the physical namespace while the database/table handle is pinned.
pub fn storageName(handle: *h.Handle, name: []const u8) ![]const u8 {
    _ = try get(handle, name);
    if (std.mem.eql(u8, name, "default")) return "embedded/tables/1";
    handle.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
    defer handle.embedded_table_open_mutex.unlock(h.handleLockIo());
    return handle.embedded_tables.get(name).?.namespace;
}

/// Read schema declarations at the captured Lite root without constructing
/// index/provider runtimes. This is metadata, not a serving-capability proof;
/// integrity reads still open and validate every owner they actually use.
pub fn liteSchemaJson(handle: *h.Handle, alloc: std.mem.Allocator, id: u64) !?[]u8 {
    const backend = if (handle.owned_lite_backend) |*value| value else return error.UnsupportedSqlExecution;
    const namespace = try catalog.namespaceAlloc(alloc, id);
    defer alloc.free(namespace);
    var options: h.db_mod.OpenOptions = .{};
    try backend.configureDbOpenOptionsForNamespace(&options, namespace);
    var probe = try options.primary_runtime_store.?.beginProbe();
    defer probe.abort();
    const json = probe.get(@import("../storage/internal_keys.zig").public_schema_json_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try alloc.dupe(u8, json);
}

pub fn get(handle: *h.Handle, name: []const u8) !*h.db_mod.DB {
    const opened = try openNamespace(handle, name);
    if (opened.pending) |table| try @import("context_dependencies.zig").restoreInputs(handle.alloc, handle, table);
    return opened.db;
}

const Opened = struct { db: *h.db_mod.DB, pending: ?*Table = null };

/// Native recovery opens participants internally, bypassing per-namespace
/// admission. Directory and legacy stores recover the catalog as a whole.
fn admissionDeferred(handle: *h.Handle) bool {
    if (!handle.sql_ddl_recovering) return false;
    const backend = if (handle.owned_lite_backend) |*value| value else return false;
    const storage = backend.native_docstore orelse return false;
    return storage.file.header.indexed_reclamation;
}

/// Open just this namespace. Context input discovery drives its own worklist.
pub fn openNamespace(handle: *h.Handle, name: []const u8) !Opened {
    const opened = try getUnrecovered(handle, name);
    @import("sql_ddl.zig").requireRecovered(handle, opened.db, name) catch |err| {
        if (opened.db == &handle.db) return err;
        handle.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
        defer handle.embedded_table_open_mutex.unlock(h.handleLockIo());
        const table = handle.embedded_tables.get(name) orelse return err;
        if (&table.db != opened.db) return err;
        // A cached namespace can become unavailable again. Preserve its
        // identity and existing pins, but stop new lookups and deliveries
        // before allocating the diagnostic.
        handle.context_directory.withdraw(table);
        handle.embedded_tables_discovered = false;
        const owned_name = handle.embedded_table_records.getKey(name) orelse return err;
        try handle.embedded_table_errors.put(handle.alloc, owned_name, @errorName(err));
        return err;
    };
    const table = opened.pending orelse return opened;
    if (admissionDeferred(handle)) return .{ .db = opened.db };
    // Recovery runs outside the open mutex and can itself resolve tables.
    // Keep producers private until the entire discovery worklist succeeds.
    // A failed attempt then naturally retries from its cached namespace.
    const producer = h.liteOpenModeCanWrite(handle.open_mode) and table.db.core.index_manager.hasAssetContextSources();
    handle.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
    defer handle.embedded_table_open_mutex.unlock(h.handleLockIo());
    if (admitted(handle, table)) return .{ .db = opened.db };
    if (table.context_admission == .blocked) table.context_admission = .pending;
    if (producer) return opened;
    if (table.context_admission != .published) try handle.context_directory.publish(handle.alloc, table);
    _ = handle.embedded_table_errors.remove(name);
    return .{ .db = opened.db };
}

/// Under embedded_table_open_mutex, a cached namespace can still have a
/// failed recovery or input restoration from the last discovery pass.
pub fn admitted(handle: *h.Handle, table: *const Table) bool {
    return table.context_admission == .published and
        (handle.embedded_table_errors.count() == 0 or !handle.embedded_table_errors.contains(table.name));
}

fn getUnrecovered(handle: *h.Handle, name: []const u8) !Opened {
    try loadCatalog(handle);
    if (std.mem.eql(u8, name, "default")) return .{ .db = &handle.db };
    handle.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
    defer handle.embedded_table_open_mutex.unlock(h.handleLockIo());
    const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
    if (handle.protected_records.contains(id)) return error.Forbidden;
    if (handle.embedded_tables.get(name)) |table| return .{
        .db = &table.db,
        .pending = if (admitted(handle, table)) null else table,
    };
    // Reserve before publishing a borrowable table. An allocation failure
    // after open would have to join readers under their own open mutex.
    try handle.embedded_tables.ensureUnusedCapacity(handle.alloc, 1);
    const table = openTable(handle, name, id) catch |err| {
        const owned_name = handle.embedded_table_records.getKey(name).?;
        try handle.embedded_table_errors.put(handle.alloc, owned_name, @errorName(err));
        return err;
    };
    handle.embedded_tables.putAssumeCapacityNoClobber(table.name, table);
    return .{ .db = &table.db, .pending = table };
}

pub fn create(handle: *h.Handle, name: []const u8, schema: []const u8, if_not_exists: bool) !void {
    try api.requireEmbeddedCatalogOwnership(handle);
    try requireDatabase(handle);
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.SqlReadOnlyTransaction;
    if (name.len == 0 or name.len > 1024 or std.mem.indexOfScalar(u8, name, 0) != null or !std.unicode.utf8ValidateSlice(name)) return error.InvalidSqlParameters;
    var enrollment = std.heap.ArenaAllocator.init(handle.alloc);
    defer enrollment.deinit();
    try loadCatalog(handle);
    const declaration = try protected.declaration(enrollment.allocator(), handle, name, handle.embedded_next_table_id, schema);
    if (handle.pending_enrollments.get(name)) |pending| {
        if (pending.value.migration != null) return error.TableAlreadyExists;
        if (!pending.value.matches(declaration orelse return error.TableAlreadyExists)) return error.TableAlreadyExists;
        try handle.context_directory.beginChange();
        defer handle.context_directory.endChange();
        @import("sql_ddl.zig").invalidate(handle);
        return finishProtected(handle, pending.value);
    }
    if (std.mem.eql(u8, name, "default") or handle.embedded_table_records.contains(name)) {
        if (if_not_exists) {
            if (declaration != null) return error.TableAlreadyExists;
            _ = try get(handle, name);
            return;
        }
        return error.TableAlreadyExists;
    }
    try handle.context_directory.beginChange();
    defer handle.context_directory.endChange();
    @import("sql_ddl.zig").invalidate(handle);
    if (declaration) |description| {
        try createProtected(handle, description);
        return;
    }
    var parsed_schema = try h.tables_api.parseValidatedTableSchema(handle.alloc, schema);
    defer parsed_schema.deinit(handle.alloc);
    const id = handle.embedded_next_table_id;
    handle.embedded_next_table_id = std.math.add(u64, id, 1) catch return error.SqlProgramLimitExceeded;
    // Reserve the ID durably before opening a namespace. A failed create
    // leaves an unreachable namespace, never one that can later be reused.
    try persist(handle);
    const table = try openTable(handle, name, id);
    errdefer destroy(handle, table);
    try handle.context_directory.publish(handle.alloc, table);
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const fks = try parsed_schema.relationalForeignKeyDefinitions(a);
    var full_schema: ?[]const u8 = null;
    if (fks.len != 0) {
        var bare = try std.json.parseFromSliceLeaky(std.json.Value, a, schema, .{});
        const version = std.math.add(u32, parsed_schema.version, 1) catch return error.SqlProgramLimitExceeded;
        try bare.object.put(a, "version", .{ .integer = version });
        full_schema = try std.json.Stringify.valueAlloc(a, bare, .{});
        try bare.object.put(a, "version", .{ .integer = parsed_schema.version });
        try bare.object.put(a, "foreign_keys", .{ .array = std.array_list.Managed(std.json.Value).init(a) });
        try table.db.setSchemaJson(handle.alloc, try std.json.Stringify.valueAlloc(a, bare, .{}));
    } else try table.db.setSchemaJson(handle.alloc, schema);
    try h.antfly.lite.connection.provisionDefaultFullTextIndex(&table.db);
    try handle.embedded_tables.putNoClobber(handle.alloc, table.name, table);
    errdefer _ = handle.embedded_tables.remove(table.name);
    const owned_name = try handle.alloc.dupe(u8, name);
    errdefer handle.alloc.free(owned_name);
    try handle.embedded_table_records.putNoClobber(handle.alloc, owned_name, id);
    errdefer _ = handle.embedded_table_records.remove(name);
    if (full_schema) |target| {
        var adapter = @import("sql.zig").Adapter(h.antfly){ .handle = handle, .db = &table.db, .table_name = name };
        try @import("sql_fk.zig").publishInitial(&adapter, a, target, parsed_schema.version);
    } else try persist(handle);
}

const MigrationCopy = struct {
    handle: *h.Handle,
    reservation: catalog.Reservation,
    source_sha256: [32]u8,
    operation_id: ?[16]u8 = null,

    fn reserve(raw: *anyopaque, stage: [16]u8) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var entry = self.reservation;
        entry.migration = .{ .stage = stage, .operation_id = self.operation_id, .source_sha256 = self.source_sha256, .file_sha256 = null, .rows = 0 };
        entry.reservation.tag = try entry.migrationTag(self.handle.alloc, self.handle.protected_authority.?.secret);
        try reserveProtected(self.handle, entry);
    }

    fn discard(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const handle = self.handle;
        const pending = handle.pending_enrollments.fetchRemove(self.reservation.protection.policy.table).?;
        errdefer handle.pending_enrollments.putAssumeCapacity(pending.key, pending.value);
        try persist(handle);
        pending.value.deinit();
    }

    fn update(self: *@This(), job: catalog.Migration) !void {
        const handle = self.handle;
        const entry = &handle.pending_enrollments.getPtr(self.reservation.protection.policy.table).?.value;
        const before = entry.*;
        errdefer entry.* = before;
        entry.migration = job;
        entry.migration.?.operation_id = before.migration.?.operation_id;
        entry.reservation.tag = try entry.migrationTag(handle.alloc, handle.protected_authority.?.secret);
        try persist(handle);
    }
};

/// Only an unpublished, unverified copy may be discarded. Commit the intent
/// before unlinking so a crash can never turn a missing file into permission
/// to restart or publish a different candidate.
pub fn cancelPlaintextCopy(handle: *h.Handle, name: []const u8, secret: []const u8, file_id: [16]u8) !void {
    const authority = handle.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    try api.requireEmbeddedCatalogOwnership(handle);
    try requireDatabase(handle);
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.SqlReadOnlyTransaction;
    try loadCatalog(handle);
    if (handle.embedded_table_records.contains(name)) return error.TableAlreadyExists;
    const pending = handle.pending_enrollments.get(name) orelse return error.UndefinedTable;
    var job = pending.value.migration orelse return error.Forbidden;
    if (job.file_sha256 != null or !std.mem.eql(u8, &file_id, &pending.value.reservation.file_id)) return error.Forbidden;

    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const confirmed = try protected.authenticateMigration(handle, a, pending.value);
    const locations = try protected.migrationLocations(handle, a, confirmed, job.stage);
    if (locations.installed) return error.SourceFileChanged;
    const io = authority.io.io();
    const cwd = std.Io.Dir.cwd();
    const fs = @import("antfly_runtime_fs").fs_paths;
    var copy: MigrationCopy = .{ .handle = handle, .reservation = pending.value, .source_sha256 = job.source_sha256 };

    const stage = cwd.openDir(io, locations.stage_dir, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => if (job.cancelling) null else return error.SourceFileChanged,
        else => return err,
    };
    if (stage) |dir| {
        {
            defer dir.close(io);
            const candidate = dir.statFile(io, "table.aflite", .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => if (job.cancelling) null else return error.SourceFileChanged,
                else => return err,
            };
            if (candidate) |stat| {
                if (stat.kind != .file) return error.SourceFileChanged;
                const verified = try protected.verifyMigration(handle, a, pending.value, .{});
                if (!job.cancelling) {
                    job.cancelling = true;
                    try copy.update(job);
                }
                // Keep the authenticated inode available until its private
                // lock region has been checked and durably removed.
                try protected.migrationLocks(a, io, dir, locations.stage_dir, verified.path, .remove);
                try fs.syncDirPortable(io, locations.stage_dir);
                try dir.deleteFile(io, "table.aflite");
            }
            try @import("../storage/lite/protected_documents.zig").Table.removePortableImport(io, dir);
            try fs.syncDirPortable(io, locations.stage_dir);
        }
        // Unknown entries prevent completion and are never removed recursively.
        try cwd.deleteDir(io, locations.stage_dir);
    }
    try fs.syncDirPortable(io, std.fs.path.dirname(locations.stage_dir).?);
    try MigrationCopy.discard(&copy);
}

/// An approved stage can only be reopened or published. Its request has
/// no source location and cannot initiate (or continue) a copy.
pub const MigrationInput = union(enum) {
    copy: struct {
        source: []const u8,
        window: ?@import("../storage/lite/protected_documents.zig").Table.CopyWindow,
    },
    verified: struct {
        table_id: u64,
        stage_id: [16]u8,
        file_id: [16]u8,
        operation_id: ?[16]u8,
        rows: u64,
        file_sha256: [32]u8,
        work: @import("../storage/lite/protected_copy.zig").Work,
    },

    fn verify(self: @This(), entry: catalog.Reservation) !void {
        const expected = self.verified;
        const job = entry.migration orelse return error.SourceFileChanged;
        const digest = job.file_sha256 orelse return error.SourceFileChanged;
        if (job.cancelling or entry.protection.policy.table_id != expected.table_id or
            !std.mem.eql(u8, &entry.reservation.file_id, &expected.file_id) or
            !std.mem.eql(u8, &job.stage, &expected.stage_id) or
            !std.meta.eql(job.operation_id, expected.operation_id) or
            job.rows != expected.rows or !std.mem.eql(u8, &digest, &expected.file_sha256))
            return error.SourceFileChanged;
    }
};

pub fn migratePlaintext(handle: *h.Handle, name: []const u8, secret: []const u8, schema: []const u8, digest: [32]u8, stage_only: bool, input: MigrationInput) !@import("../storage/lite/protected_documents.zig").Table.MigrationReceipt {
    const values = @import("../storage/lite/protected_documents.zig");
    const authority = handle.protected_authority orelse return error.Forbidden;
    try values.requireOperator(authority.secret, secret);
    try api.requireEmbeddedCatalogOwnership(handle);
    try requireDatabase(handle);
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.SqlReadOnlyTransaction;
    if (name.len == 0 or name.len > 1024 or std.mem.indexOfScalar(u8, name, 0) != null or !std.unicode.utf8ValidateSlice(name)) return error.InvalidArgument;
    const window = if (input == .copy) input.copy.window else null;
    const work: @import("../storage/lite/protected_copy.zig").Work = switch (input) {
        .verified => |approval| approval.work,
        .copy => |copy| blk: {
            if (copy.source.len == 0 or std.mem.indexOfScalar(u8, copy.source, 0) != null) return error.InvalidArgument;
            break :blk if (copy.window) |bounded| bounded.work else .{};
        },
    };
    try work.check();
    try loadCatalog(handle);
    if (std.mem.eql(u8, name, "default") or handle.embedded_table_records.contains(name)) return error.TableAlreadyExists;
    try handle.context_directory.beginChange();
    defer handle.context_directory.endChange();
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const pending = handle.pending_enrollments.get(name);
    if (input == .verified) try input.verify((pending orelse return error.SourceFileChanged).value);
    const id = if (pending) |entry| entry.value.protection.policy.table_id else handle.embedded_next_table_id;
    const desc = (try protected.declaration(a, handle, name, id, schema)) orelse return error.InvalidProtectedFieldPolicy;
    const base = handle.embedded_path orelse return error.InvalidArgument;
    const path = try protected.pathAlloc(a, base, .{ .id = id, .name = name, .protection = desc });
    const io = authority.io.io();
    @import("sql_ddl.zig").invalidate(handle);
    if (pending) |entry| {
        const job = entry.value.migration orelse return error.TableAlreadyExists;
        if (job.cancelling) return error.Forbidden;
        if (window) |request| {
            if (job.operation_id == null or !std.mem.eql(u8, &job.operation_id.?, &request.operation_id))
                return error.SourceFileChanged;
        } else if (job.operation_id != null and job.file_sha256 == null) return error.Forbidden;
        if (!entry.value.matches(desc) or !std.mem.eql(u8, &job.source_sha256, &digest)) return error.SourceFileChanged;
    }
    if (window) |request| {
        if (!stage_only or request.max_rows == 0 or request.max_rows > 256 or std.mem.allEqual(u8, &request.operation_id, 0)) return error.InvalidArgument;
        if (pending) |entry| {
            const job = entry.value.migration.?;
            if (job.file_sha256 != null and (job.rows < request.after_rows or job.rows - request.after_rows > request.max_rows))
                return error.SourceFileChanged;
        } else if (request.after_rows != 0) return error.SourceFileChanged;
    }
    if (input == .copy and (pending == null or pending.?.value.migration.?.file_sha256 == null)) {
        var copy: MigrationCopy = .{
            .handle = handle,
            .reservation = if (pending) |entry| entry.value else try protected.reserve(handle, desc),
            .source_sha256 = digest,
            .operation_id = if (window) |request| request.operation_id else null,
        };
        var session: values.Table.CopySession = .{ .context = &copy, .reserve = MigrationCopy.reserve, .discard = MigrationCopy.discard, .window = window };
        const cfg = if (pending) |entry| blk: {
            const confirmed = try protected.authenticateMigration(handle, a, entry.value);
            session.resume_stage = entry.value.migration.?.stage;
            const locations = try protected.migrationLocations(handle, a, confirmed, session.resume_stage.?);
            if (locations.installed) return error.SourceFileChanged;
            _ = try protected.stagedMigrationPath(a, io, locations.stage_dir);
            break :blk try authority.config(confirmed);
        } else blk: {
            var initial = try authority.config(desc);
            initial.enrollment = .{ .reserved = copy.reservation.reservation };
            try protected.ensureTableDirectory(io, base, path);
            break :blk initial;
        };
        const candidate = try values.Table.preparePlaintext(handle.alloc, io, input.copy.source, path, digest, cfg, desc.relational_schema, &session);
        defer candidate.retain();
        // A private prefix only advances the cursor inside the encrypted
        // file. The signed catalog gets its digest after full cold verification.
        if (!candidate.receipt.copy_complete) return candidate.receipt;
        try copy.update(try candidate.checkpoint(work));
        if (stage_only) return candidate.receipt;
    }

    const entry = handle.pending_enrollments.get(name).?.value;
    const job = entry.migration.?;
    if (job.file_sha256 == null) return error.InvalidEmbeddedTableCatalog;
    const verified = try protected.verifyMigration(handle, a, entry, work);
    const result: values.Table.MigrationReceipt = .{ .enrollment = verified.receipt, .rows = job.rows, .source_sha256 = job.source_sha256, .resumed_rows = job.resumed_rows };
    if (stage_only) return result;
    // A failed catalog commit can leave the exact verified file at either
    // location. Never replace another installation or open a writer until
    // the name and its authenticated policy have committed together.
    if (!verified.installed) try std.Io.Dir.cwd().renamePreserve(verified.path, .cwd(), path, io);
    const fs = @import("antfly_runtime_fs").fs_paths;
    try fs.syncDirPortable(io, std.fs.path.dirname(path).?);
    // The signed reservation still owns this directory after rename. A
    // cleanup failure must remain retryable without the plaintext source.
    const cwd = std.Io.Dir.cwd();
    const stage = cwd.openDir(io, verified.stage_dir, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => if (verified.installed) null else return error.SourceFileChanged,
        else => return err,
    };
    if (stage) |dir| {
        {
            defer dir.close(io);
            try protected.migrationLocks(a, io, dir, verified.stage_dir, path, .remove);
            try fs.syncDirPortable(io, verified.stage_dir);
        }
        try cwd.deleteDir(io, verified.stage_dir);
        try fs.syncDirPortable(io, std.fs.path.dirname(path).?);
    }
    try publishProtected(handle, verified.confirmed, null);
    return result;
}

fn reserveProtected(handle: *h.Handle, reservation: catalog.Reservation) !void {
    const description = reservation.protection;
    const owned = try reservation.clone(handle.alloc);
    errdefer owned.deinit();
    try handle.pending_enrollments.putNoClobber(handle.alloc, owned.value.protection.policy.table, owned);
    errdefer _ = handle.pending_enrollments.remove(description.policy.table);
    handle.embedded_next_table_id = std.math.add(u64, description.policy.table_id, 1) catch return error.SqlProgramLimitExceeded;
    errdefer handle.embedded_next_table_id = description.policy.table_id;
    // Pending names stay outside the map used to list and open tables.
    try persist(handle);
}

fn createProtected(handle: *h.Handle, description: catalog.Protection) !void {
    const reservation = try protected.reserve(handle, description);
    try reserveProtected(handle, reservation);
    return finishProtected(handle, reservation);
}

fn finishProtected(handle: *h.Handle, reservation: catalog.Reservation) !void {
    const description = reservation.protection;
    const id = description.policy.table_id;
    const record: Record = .{ .id = id, .name = description.policy.table, .protection = description };
    const owner = try protected.mountNamed(handle, record, .{ .provision = .{ .reservation = reservation.reservation } });
    errdefer owner.close();
    var confirmed = description;
    const secret = handle.protected_authority.?.secret;
    const receipt = switch (owner) {
        inline else => |table| try table.signedEnrollment(secret),
    };
    try reservation.reservation.confirm(receipt);
    confirmed.enrolled_file_id = receipt.file_id;
    confirmed.enrollment_tag = receipt.tag;
    try publishProtected(handle, confirmed, owner);
}

fn publishProtected(handle: *h.Handle, confirmed: catalog.Protection, owner: ?protected.Owner) !void {
    const id = confirmed.policy.table_id;
    try handle.protected_authority.?.verifyCatalogEnrollment(confirmed);
    const owned = try confirmed.clone(handle.alloc);
    errdefer owned.deinit();
    const name = try handle.alloc.dupe(u8, confirmed.policy.table);
    errdefer handle.alloc.free(name);
    if (owner) |live| try handle.protected_owners.putNoClobber(handle.alloc, id, live);
    errdefer if (owner != null) {
        _ = handle.protected_owners.remove(id);
    };
    try handle.protected_records.putNoClobber(handle.alloc, id, owned);
    errdefer _ = handle.protected_records.remove(id);
    try handle.embedded_table_records.putNoClobber(handle.alloc, name, id);
    errdefer _ = handle.embedded_table_records.remove(name);
    const pending = handle.pending_enrollments.fetchRemove(name).?;
    errdefer handle.pending_enrollments.putAssumeCapacity(pending.key, pending.value);
    try persist(handle);
    pending.value.deinit();
}

/// Called with the root handle guard. Protected owners cannot escape through
/// the raw DB handle used by generic SQL, maintenance and logical backup.
pub fn getProtected(handle: *h.Handle, name: []const u8) !protected.Owner {
    try requireDatabase(handle);
    if (handle.open_mode == .status_only) return error.Forbidden;
    try loadCatalog(handle);
    const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = handle.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    if (handle.protected_owners.get(id)) |owner| return owner;
    const owner = try protected.mountNamed(handle, .{ .id = id, .name = name, .protection = record.value }, .open);
    errdefer owner.close();
    try handle.protected_owners.putNoClobber(handle.alloc, id, owner);
    return owner;
}

pub fn getWritableProtected(handle: *h.Handle, name: []const u8) !protected.Owner {
    const owner = try getProtected(handle, name);
    const id = handle.embedded_table_records.get(name).?;
    try handle.protected_records.get(id).?.value.requireStable();
    return owner;
}

/// Replace the descriptor only after its catalog commit. An uncertain outcome
/// invalidates the root handle and forces a cold catalog read.
pub fn replaceProtection(handle: *h.Handle, id: u64, next: catalog.Protection) !void {
    const record = handle.protected_records.getPtr(id).?;
    const replacement = try next.clone(handle.alloc);
    errdefer replacement.deinit();
    const previous = record.*;
    record.* = replacement;
    errdefer record.* = previous;
    try persist(handle);
    previous.deinit();
}

pub const RotationScope = enum { file, field };

/// Include the authenticated predecessor in the same catalog write that
/// publishes the successor. The caller owns the temporary allocations.
pub fn rememberRetiredGeneration(a: std.mem.Allocator, previous: catalog.Protection, next: *catalog.Protection, owner: protected.Owner, secret: []const u8) !void {
    if (next.file_rotation == null) return error.InvalidEmbeddedTableCatalog;
    try next.appendRetiredFile(a, previous.retired_generations, .{
        .version = previous.activeFileVersion(),
        .rewrap_operation_id = if (previous.file_rewrap) |job| job.operation_id else null,
        .keys = switch (owner) {
            inline else => |t| try t.generationKeyDependencies(a, secret),
        },
    }, secret);
}

pub const RewrapStep = struct {
    operation_id: ?[16]u8 = null,
    stage_only: bool = false,
    cancel: bool = false,
    max_file_bytes: ?u64 = null,
    verified_successor: ?struct { version: [16]u8, file_envelope_sha256: [32]u8 } = null,
    work: @import("../storage/lite/protected_copy.zig").Work = .{},

    fn validate(self: RewrapStep, scope: RotationScope) !void {
        if (self.cancel and (scope != .file or self.stage_only or self.verified_successor != null or self.max_file_bytes != null)) return error.InvalidArgument;
        if (self.operation_id) |id| {
            if (scope != .file or std.mem.allEqual(u8, &id, 0)) return error.InvalidArgument;
            if (!self.cancel and !self.stage_only and self.verified_successor == null) return error.InvalidArgument;
        } else if (self.stage_only or self.verified_successor != null or self.max_file_bytes != null) return error.InvalidArgument;
        if (self.max_file_bytes == 0) return error.InvalidArgument;
        if (self.verified_successor) |proof| if (std.mem.allEqual(u8, &proof.version, 0)) return error.InvalidArgument;
    }

    fn matchPending(self: RewrapStep, pending: catalog.FileRewrap, key_id: []const u8) !void {
        if (!std.meta.eql(self.operation_id, pending.operation_id) or
            !std.mem.eql(u8, pending.successor.wrapping_key_id, key_id)) return error.FileBusy;
        if (self.verified_successor) |proof| {
            const recorded = pending.verified_envelope_sha256 orelse return error.SourceFileChanged;
            if (!std.mem.eql(u8, &proof.version, &pending.successor.version) or
                !std.crypto.timing_safe.eql([32]u8, proof.file_envelope_sha256, recorded))
                return error.SourceFileChanged;
        }
        if (pending.published and (self.stage_only or self.cancel)) return error.SourceFileChanged;
    }

    /// Later cancellations do not supersede a publication. A later
    /// publication does, even if the wrapping key ID is reused.
    fn completed(self: RewrapStep, a: std.mem.Allocator, descriptor: catalog.Protection, owner: protected.Owner, secret: []const u8, key_id: []const u8) !bool {
        const operation = self.operation_id orelse return false;
        const history = descriptor.retired_generations orelse return false;
        var latest = true;
        var i = history.files.len;
        while (i > 0) {
            i -= 1;
            const file = history.files[i];
            if (file.cancelled_rekey) |job| {
                if (std.mem.eql(u8, &job.operation_id, &operation)) return error.SourceFileChanged;
                continue;
            }
            if (file.rewrap_operation_id) |op| if (std.mem.eql(u8, &operation, &op)) {
                if (file.cancelled_rewrap) {
                    if (!self.cancel or !std.mem.eql(u8, file.keys.file_wrapping_key_id, key_id)) return error.SourceFileChanged;
                    return true;
                }
                if (!latest or self.stage_only or self.cancel) return error.SourceFileChanged;
                const proof = self.verified_successor orelse return error.SourceFileChanged;
                const current = descriptor.activeFileVersion() orelse return error.SourceFileChanged;
                if (!std.mem.eql(u8, &proof.version, &current)) return error.SourceFileChanged;
                const keys = switch (owner) {
                    inline else => |table| try table.generationKeyDependencies(a, secret),
                };
                if (!std.mem.eql(u8, &file.keys.file_id, &keys.file_id) or
                    !std.mem.eql(u8, keys.file_wrapping_key_id, key_id) or
                    !std.crypto.timing_safe.eql([32]u8, proof.file_envelope_sha256, keys.file_envelope_sha256 orelse return error.SourceFileChanged))
                    return error.SourceFileChanged;
                try self.work.check();
                return true;
            };
            if (!file.cancelled_rewrap) latest = false;
        }
        return false;
    }
};

/// The caller holds the root mutation guard. The destination stays private
/// until its wrapping key has been checked on a cold open and the catalog
/// transaction has committed. Retain the predecessor for pinned readers.
pub fn rewrapProtected(handle: *h.Handle, name: []const u8, secret: []const u8, scope: RotationScope, key_id: []const u8, step: RewrapStep) !bool {
    try step.validate(scope);
    const work = step.work;
    const cancel = step.cancel;
    try work.check();
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.ReadOnly;
    const authority = handle.protected_authority orelse return error.Forbidden;
    try @import("../storage/lite/protected_documents.zig").requireOperator(authority.secret, secret);
    if (scope == .field) {
        if (cancel) return error.InvalidArgument;
        const owner = try getWritableProtected(handle, name);
        var wrapping = authority.field orelse return error.ProtectedFieldKeyRequired;
        wrapping.wrapping_key_id = key_id;
        try wrapping.validate();
        return switch (owner) {
            inline else => |t| t.rewrapFieldKeyTo(secret, wrapping.provider(), key_id, work),
        };
    }
    try requireDatabase(handle);
    try loadCatalog(handle);
    const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = handle.protected_records.getPtr(id) orelse return error.InvalidProtectedFieldPolicy;
    try authority.verifyCatalogEnrollment(record.value);
    if (record.value.field_rekey) |other| if (other.rows_copied == null) return error.FileBusy;
    const io = authority.io.io();
    const sealed_source = if (record.value.file_rewrap) |pending| blk: {
        try step.matchPending(pending, key_id);
        if (pending.verified_envelope_sha256 != null and !pending.source_fenced) return error.SourceFileChanged;
        break :blk !pending.published and pending.verified_envelope_sha256 != null;
    } else step.verified_successor != null;
    // The sealed source cannot change during verification or become a
    // different predecessor at cutover. Opening an idle Lite writer here
    // could checkpoint the file even when the operation only inspects it.
    // The published job still needs its successor writer to release the fence.
    const cold_source = sealed_source and !cancel and !handle.protected_owners.contains(id);
    const owner = if (cold_source) cold: {
        if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
        const source = try protected.pathAlloc(handle.alloc, handle.embedded_path orelse return error.InvalidArgument, .{ .id = id, .name = name, .protection = record.value });
        defer handle.alloc.free(source);
        break :cold try protected.openRecordedFile(handle.alloc, io, source, try authority.config(record.value), record.value.relational_schema);
    } else try getProtected(handle, name);
    defer if (cold_source) owner.close();
    var wrapping = authority.disk;
    wrapping.wrapping_key_id = key_id;
    var scratch = std.heap.ArenaAllocator.init(handle.alloc);
    defer scratch.deinit();
    if (record.value.file_rewrap) |pending| {
        if (pending.published) {
            try work.check();
            try finishFileRewrap(handle, id, record.value, owner, secret, pending);
            return true;
        }
    } else {
        if (try step.completed(scratch.allocator(), record.value, owner, secret, key_id)) return false;
        if (step.verified_successor != null) return error.SourceFileChanged;
        if (cancel) return false;
        const already = switch (owner) {
            inline else => |t| try t.fileUsesWrappingKey(secret, key_id),
        };
        if (already) {
            if (step.operation_id != null) return error.SourceFileChanged;
            return false;
        }
        try wrapping.validate();
        var version: [16]u8 = undefined;
        try io.randomSecure(&version);
        if (std.mem.allEqual(u8, &version, 0)) return error.InvalidArgument;
        const keys = switch (owner) {
            inline else => |t| try t.generationKeyDependencies(scratch.allocator(), secret),
        };
        var plan: catalog.FileRewrap = .{
            .operation_id = step.operation_id,
            .source_version = record.value.activeFileVersion(),
            .file_id = keys.file_id,
            .successor = .{ .version = version, .wrapping_key_id = key_id },
        };
        plan.tag = try plan.authenticate(handle.alloc, record.value.policy.id, secret);
        var rewrap_record = record.value;
        rewrap_record.file_rewrap = plan;
        rewrap_record.enrolled_file_id = keys.file_id;
        try work.check();
        try replaceProtection(handle, id, rewrap_record);
    }
    var job = record.value.file_rewrap.?;
    if (cancel) {
        var candidate = record.value;
        candidate.file_rotation = job.successor;
        const path = try protected.pathAlloc(handle.alloc, handle.embedded_path.?, .{ .id = id, .name = name, .protection = candidate });
        defer handle.alloc.free(path);
        var cleared = record.value;
        cleared.file_rewrap = null;
        if (std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })) |_| {
            var keys = switch (owner) {
                inline else => |table| try table.generationKeyDependencies(scratch.allocator(), secret),
            };
            keys.file_wrapping_key_id = job.successor.wrapping_key_id;
            keys.file_envelope_sha256 = null;
            try cleared.appendRetiredFile(scratch.allocator(), record.value.retired_generations, .{
                .version = job.successor.version,
                .keys = keys,
                .cancelled_rewrap = true,
                .rewrap_operation_id = job.operation_id,
            }, secret);
        } else |err| {
            if (err != error.FileNotFound) return err;
            try @import("antfly_runtime_fs").fs_paths.syncDirPortable(io, std.fs.path.dirname(path).?);
        }
        try work.check();
        try fileRewrapFence(owner, secret, job.successor.version, .release);
        try replaceProtection(handle, id, cleared);
        return true;
    }
    try wrapping.validate();
    if (!job.source_fenced) {
        try work.check();
        try fileRewrapFence(owner, secret, job.successor.version, .install);
        job.source_fenced = true;
        job.tag = try job.authenticate(handle.alloc, record.value.policy.id, secret);
        var fenced = record.value;
        fenced.file_rewrap = job;
        try replaceProtection(handle, id, fenced);
        job = record.value.file_rewrap.?;
    }
    try fileRewrapFence(owner, secret, job.successor.version, .verify);
    const previous = record.value;
    var next = previous;
    next.file_rotation = job.successor;
    next.file_rewrap = null;
    try rememberRetiredGeneration(scratch.allocator(), previous, &next, owner, secret);
    const destination: Record = .{ .id = id, .name = name, .protection = next };
    const path = try protected.pathAlloc(handle.alloc, handle.embedded_path.?, destination);
    defer handle.alloc.free(path);
    const limit = step.max_file_bytes orelse std.math.maxInt(u64);
    if (std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })) |existing| {
        if (existing.kind != .file) return error.SourceFileChanged;
        if (existing.size > limit) return error.LiteStorageBudgetExceeded;
        // The previous attempt could have stopped after the rename.
        try @import("antfly_runtime_fs").fs_paths.syncDirPortable(io, std.fs.path.dirname(path).?);
    } else |err| {
        if (err != error.FileNotFound) return err;
        // Never silently regenerate a sealed candidate with a new envelope.
        if (job.verified_envelope_sha256 != null or step.verified_successor != null) return error.SourceFileChanged;
        switch (owner) {
            inline else => |t| _ = try t.copyRewrappedFileWithWork(secret, path, wrapping.provider(), key_id, limit, work),
        }
    }
    try work.check();
    const file = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (file.kind != .file) return error.SourceFileChanged;
    if (file.size > limit) return error.LiteStorageBudgetExceeded;
    const opened = if (step.stage_only)
        try protected.openRecordedFile(handle.alloc, io, path, try authority.config(next), next.relational_schema)
    else
        try protected.mountNamed(handle, destination, .open);
    var cached = false;
    defer if (!cached) opened.close();
    try fileRewrapFence(opened, secret, job.successor.version, .verify);
    // Also re-admit a successor left by a lost reply after the rename.
    // Verify the mounted generation, including the active page tree, before
    // the catalog can select it. The source stays fenced on cancellation.
    const envelope = switch (opened) {
        inline else => |table| verified: {
            const keys = try table.generationKeyDependencies(scratch.allocator(), secret);
            if (!std.mem.eql(u8, &keys.file_id, &job.file_id) or
                !std.mem.eql(u8, keys.file_wrapping_key_id, key_id)) return error.SourceFileChanged;
            const actual = keys.file_envelope_sha256 orelse return error.SourceFileChanged;
            if (job.verified_envelope_sha256) |expected| {
                if (!std.crypto.timing_safe.eql([32]u8, expected, actual)) return error.SourceFileChanged;
            }
            try table.verifyFileIntegrity(secret, work);
            const checked = try table.inventoryFileStat(secret);
            if (checked.inode != file.inode) return error.SourceFileChanged;
            if (checked.size > limit) return error.LiteStorageBudgetExceeded;
            break :verified actual;
        },
    };
    const observed = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (observed.kind != .file or observed.inode != file.inode) return error.SourceFileChanged;
    if (observed.size > limit) return error.LiteStorageBudgetExceeded;
    if (step.stage_only) {
        // Keep the source selected and fenced. Repeated verification is
        // read-only once the cold successor has a signed envelope receipt.
        try work.check();
        if (job.verified_envelope_sha256 == null) {
            job.verified_envelope_sha256 = envelope;
            job.tag = try job.authenticate(handle.alloc, previous.policy.id, secret);
            var staged = previous;
            staged.file_rewrap = job;
            try replaceProtection(handle, id, staged);
        }
        return true;
    }
    job.published = true;
    job.tag = try job.authenticate(handle.alloc, next.policy.id, secret);
    next.file_rewrap = job;
    // Once the commit starts, finish the in-process handoff even if the
    // deadline expires. A lost response is reconciled using file_rewrap.
    try work.check();
    try replaceProtection(handle, id, next);
    // Only replace an existing cache entry. Offline cutover closes both
    // handles before returning, so its next inventory is a cold observation.
    if (!cold_source) {
        handle.protected_owners.getPtr(id).?.* = opened;
        cached = true;
        owner.close();
    }
    try finishFileRewrap(handle, id, record.value, opened, secret, record.value.file_rewrap.?);
    return true;
}

fn fileRewrapFence(owner: protected.Owner, secret: []const u8, version: [16]u8, mode: @import("../storage/lite/protected_documents.zig").Table.FenceMode) !void {
    switch (owner) {
        inline else => |table| try table.fieldRekeyFence(secret, version, mode),
    }
}

fn finishFileRewrap(handle: *h.Handle, id: u64, record: catalog.Protection, owner: protected.Owner, secret: []const u8, job: catalog.FileRewrap) !void {
    const wrapped = switch (owner) {
        inline else => |table| try table.fileUsesWrappingKey(secret, job.successor.wrapping_key_id),
    };
    if (!wrapped) return error.SourceFileChanged;
    try fileRewrapFence(owner, secret, job.successor.version, .release);
    var cleared = record;
    cleared.file_rewrap = null;
    try replaceProtection(handle, id, cleared);
}

/// An admitted initial publication owns this reserved namespace even before
/// its logical table becomes visible in the durable catalog.
pub fn recoverCreate(handle: *h.Handle, name: []const u8, id: u64) !void {
    try loadOrdinary(handle);
    if (handle.protected_records.contains(id) or handle.pending_enrollments.contains(name)) return error.Forbidden;
    var pending = handle.pending_enrollments.valueIterator();
    while (pending.next()) |entry| if (entry.value.protection.policy.table_id == id) return error.Forbidden;
    if (handle.embedded_table_records.get(name)) |current| if (handle.protected_records.contains(current)) return error.Forbidden;
    if (handle.embedded_tables.get(name)) |existing| {
        if (existing.id != id) return error.IdentityNamespaceMismatch;
        return;
    }
    try handle.context_directory.beginChange();
    defer handle.context_directory.endChange();
    if (std.mem.eql(u8, name, "default") or id >= handle.embedded_next_table_id) return error.InvalidGenerationPublication;
    const table = try openTable(handle, name, id);
    errdefer destroy(handle, table);
    try handle.context_directory.publish(handle.alloc, table);
    try handle.embedded_tables.putNoClobber(handle.alloc, table.name, table);
    errdefer _ = handle.embedded_tables.remove(table.name);
    const owned_name = try handle.alloc.dupe(u8, name);
    errdefer handle.alloc.free(owned_name);
    try handle.embedded_table_records.putNoClobber(handle.alloc, owned_name, id);
}

pub fn publishCreated(handle: *h.Handle) !void {
    try persist(handle);
}

pub fn drop(handle: *h.Handle, name: []const u8, if_exists: bool) !void {
    try api.requireEmbeddedCatalogOwnership(handle);
    try requireDatabase(handle);
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.SqlReadOnlyTransaction;
    try loadCatalog(handle);
    if (handle.embedded_table_records.get(name)) |id| if (handle.protected_records.contains(id)) return error.Forbidden;
    try loadOrdinary(handle);
    const table = handle.embedded_tables.get(name) orelse {
        if (if_exists) return;
        return error.UndefinedTable;
    };
    try ensureTableUnused(handle, name, table.id);
    if (table.db.core.identity_namespace.table_id != handle.db.core.identity_namespace.table_id) try checkDependency(handle, &handle.db, name);
    var others = handle.embedded_tables.valueIterator();
    while (others.next()) |other| {
        if (other.* == table) continue;
        try checkDependency(handle, &other.*.db, name);
    }
    // Retire outgoing FK generations at every parent before the namespace
    // becomes unreachable. A durable publication job also owns the final DROP.
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (try table.db.getSchemaJson(a)) |bytes| {
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{});
        const parsed = try h.tables_api.parseValidatedTableSchema(a, bytes);
        const fks = try parsed.relationalForeignKeyDefinitions(a);
        if (fks.len != 0) {
            try schema.object.put(a, "foreign_keys", .{ .array = std.array_list.Managed(std.json.Value).init(a) });
            const version = std.math.add(u32, parsed.version, 1) catch return error.SqlProgramLimitExceeded;
            try schema.object.put(a, "version", .{ .integer = version });
            const target = try std.json.Stringify.valueAlloc(a, schema, .{});
            var adapter = @import("sql.zig").Adapter(h.antfly){ .handle = handle, .db = &table.db, .table_name = name };
            if (try @import("sql_fk.zig").publish(&adapter, a, target, parsed.version, true)) return;
        }
    }
    try finishDrop(handle, name);
}

fn ensureTableUnused(handle: *h.Handle, name: []const u8, table_id: u64) !void {
    if (handle.lite_connection_context) |connection| try connection.ensureOtherConnectionsCanDrop();
    for (handle.table_handles.items) |id| {
        const child, const slot = h.handleRegistry().enter(id) orelse continue;
        defer h.HandleRegistry.leave(slot);
        // A child can still cache a pointer into a retired generation. That
        // address may have been reused by an unrelated table after refresh.
        if (child.selected_table_name) |selected_name| {
            if (child.selected_table_id == table_id and std.mem.eql(u8, selected_name, name)) return error.SqlStatementReadUnavailable;
        }
    }
    var sessions = handle.sql_sessions.valueIterator();
    while (sessions.next()) |session| {
        for (session.*.entries.items) |entry| {
            if (std.mem.eql(u8, entry.table.physical_name, name)) return error.SqlStatementReadUnavailable;
        }
    }
    // A stream owns snapshots and borrows this table's runtime until close.
    if (handle.sql_cursors.count() != 0) return error.SqlStatementReadUnavailable;
}

/// Recovery calls this only after the exact outgoing generation retirement.
pub fn finishDrop(handle: *h.Handle, name: []const u8) !void {
    try handle.context_directory.beginChange();
    defer handle.context_directory.endChange();
    const table = handle.embedded_tables.get(name) orelse return;
    // Durable FK jobs can finish a drop during recovery on another connection.
    // Recheck borrowed resources before retiring the shared table runtime.
    try ensureTableUnused(handle, name, table.id);
    const dropped_id = table.id;
    {
        _ = handle.embedded_tables.remove(name);
        errdefer handle.embedded_tables.putAssumeCapacity(table.name, table);
        const record = handle.embedded_table_records.fetchRemove(name) orelse return error.UndefinedTable;
        errdefer handle.embedded_table_records.putAssumeCapacity(record.key, record.value);
        try persist(handle);
        // Diagnostics borrow the durable catalog's name.
        _ = handle.embedded_table_errors.remove(record.key);
        handle.alloc.free(record.key);
    }
    destroy(handle, table);
    @import("context_dependencies.zig").retireDependent(handle, dropped_id);
}

fn checkDependency(handle: *h.Handle, db: *h.db_mod.DB, name: []const u8) !void {
    const schema = (try db.getSchemaJson(handle.alloc)) orelse return;
    defer handle.alloc.free(schema);
    const parsed = try std.json.parseFromSlice(std.json.Value, handle.alloc, schema, .{});
    defer parsed.deinit();
    const fks = parsed.value.object.get("foreign_keys") orelse return;
    if (fks == .array) for (fks.array.items) |fk| {
        const parent = if (fk == .object) fk.object.get("parent_table") else null;
        if (parent) |value| if (value == .string and std.mem.eql(u8, value.string, name)) return error.SqlDependentConstraint;
    };
}

pub fn antfly_db_create_table_json(ptr: ?*anyopaque, name: h.capi.Slice, schema: h.capi.Slice) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_create_table_json), .{ .name = "antfly_db_create_table_json" }), .{ ptr, name, schema });
    h.capi.clearLastError();
    const guard = api.enterHandle(ptr, .exclusive) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    create(guard.handle, name.bytes(), schema.bytes(), false) catch |err| return h.capi.mapError(err);
    return .ok;
}
pub fn antfly_db_drop_table(ptr: ?*anyopaque, name: h.capi.Slice) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_drop_table), .{ .name = "antfly_db_drop_table" }), .{ ptr, name });
    h.capi.clearLastError();
    const guard = api.enterHandle(ptr, .exclusive) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    drop(guard.handle, name.bytes(), false) catch |err| return h.capi.mapError(err);
    return .ok;
}
pub fn antfly_db_list_tables_json(ptr: ?*anyopaque, out: *h.capi.Buffer) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_list_tables_json), .{ .name = "antfly_db_list_tables_json" }), .{ ptr, out });
    h.capi.clearLastError();
    out.* = .{};
    const guard = api.enterHandleWithIntent(ptr, .exclusive, .read_only) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.parent_id != null) return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": table catalog operations require a root database handle");
    loadCatalog(handle) catch |err| return h.capi.mapError(err);
    const names = handle.alloc.alloc([]const u8, handle.embedded_table_records.count() + 1) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(names);
    names[0] = "default";
    var iterator = handle.embedded_table_records.keyIterator();
    for (names[1..]) |*name| name.* = iterator.next().?.*;
    @import("../storage/sort_strings.zig").sort(names);
    out.* = api.stringifyJson(names) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// Table handles use the existing document, index, and enrichment APIs. They
/// borrow the namespace and are invalidated safely when the database closes.
pub fn antfly_db_open_table(ptr: ?*anyopaque, name: h.capi.Slice, out: *?*anyopaque) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_open_table), .{ .name = "antfly_db_open_table" }), .{ ptr, name, out });
    h.capi.clearLastError();
    out.* = null;
    const guard = api.enterHandleWithIntent(ptr, .exclusive, .read_only) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const root = guard.handle;
    requireDatabase(root) catch |err| return h.capi.mapError(err);
    var i: usize = 0;
    while (i < root.table_handles.items.len) {
        if (h.handleRegistry().enter(root.table_handles.items[i])) |entry| {
            h.HandleRegistry.leave(entry[1]);
            i += 1;
        } else {
            _ = root.table_handles.swapRemove(i);
        }
    }
    if (root.table_handles.items.len >= 1024) return h.capi.recordError(.busy, @src().fn_name ++ ": open table handle limit (1024) exceeded");
    const db = get(root, name.bytes()) catch |err| return h.capi.mapError(err);
    const child = root.alloc.create(h.Handle) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    child.* = .{ .alloc = root.alloc, .db = undefined, .selected_db = db, .parent_id = ptr, .parent_handle = root, .open_mode = root.open_mode, .lite_profile = root.lite_profile, .lite_generated_enrichment_replay = root.lite_generated_enrichment_replay };
    child.selected_table_name = root.alloc.dupe(u8, name.bytes()) catch |err| {
        root.alloc.destroy(child);
        return h.capi.mapErrorContext(err, @src().fn_name ++ ": allocating the selected table name");
    };
    child.selected_table_id = db.core.identity_namespace.table_id;
    const id = h.handleRegistry().register(child) catch |err| {
        root.alloc.free(child.selected_table_name.?);
        root.alloc.destroy(child);
        return h.capi.mapErrorContext(err, @src().fn_name ++ ": registering the table handle");
    };
    root.table_handles.append(root.alloc, id) catch |err| {
        h.closeHandleId(id);
        return h.capi.mapErrorContext(err, @src().fn_name ++ ": tracking the open table handle");
    };
    out.* = id;
    return .ok;
}

comptime {
    _ = @import("protected_api.zig");
    @import("exports.zig").publish(@This(), &.{
        "antfly_db_create_table_json",
        "antfly_db_drop_table",
        "antfly_db_list_tables_json",
        "antfly_db_open_table",
    });
}
