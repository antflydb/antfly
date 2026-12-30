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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const antfly_client = @import("antfly-client");
const cli = @import("mod.zig");
const hbs = @import("handlebars");

const default_batch_size: usize = 1000;
// A successful load must establish a visibility boundary for commands that
// immediately inspect the table (notably `index wait`). Raft `propose` only
// acknowledges acceptance, so the API default could let a subsequent status
// request observe the pre-load empty table before the proposed writes applied.
const default_load_sync_level: antfly_client.types.SyncLevel = .write;
const default_read_buffer_bytes: usize = 1024 * 1024;
const default_max_line_bytes: usize = 16 * 1024 * 1024;
const default_batch_bytes: usize = 8 * 1024 * 1024;
const checkpoint_version: u32 = 1;
const checkpoint_max_bytes: usize = 1024 * 1024;

const MutationOptions = struct {
    table_name: ?[]const u8 = null,
    key: ?[]const u8 = null,
    value_json: ?[]const u8 = null,
    sync_level: ?antfly_client.types.SyncLevel = null,
};

const MutationParseIssue = union(enum) {
    missing_value: []const u8,
    duplicate: []const u8,
    unknown: []const u8,
    invalid_sync_level: []const u8,
};

const MutationParseResult = union(enum) {
    value: MutationOptions,
    issue: MutationParseIssue,
};

fn parseMutationOptions(iterator: std.process.Args.Iterator, allow_document: bool) MutationParseResult {
    var args = iterator;
    var options: MutationOptions = .{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            if (options.table_name != null) return .{ .issue = .{ .duplicate = arg } };
            options.table_name = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--key")) {
            if (options.key != null) return .{ .issue = .{ .duplicate = arg } };
            options.key = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (allow_document and (std.mem.eql(u8, arg, "--document") or std.mem.eql(u8, arg, "--value"))) {
            if (options.value_json != null) return .{ .issue = .{ .duplicate = arg } };
            options.value_json = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--sync-level")) {
            if (options.sync_level != null) return .{ .issue = .{ .duplicate = arg } };
            const raw = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            options.sync_level = parseSyncLevel(raw) orelse return .{ .issue = .{ .invalid_sync_level = raw } };
        } else {
            return .{ .issue = .{ .unknown = arg } };
        }
    }
    return .{ .value = options };
}

fn fatalMutationParseIssue(issue: MutationParseIssue) noreturn {
    switch (issue) {
        .missing_value => |flag| cli.argumentError("{s} requires a value", .{flag}),
        .duplicate => |flag| cli.argumentError("{s} may only be provided once", .{flag}),
        .unknown => |flag| cli.argumentError("unknown mutation option: {s}", .{flag}),
        .invalid_sync_level => |value| cli.argumentError("invalid --sync-level value: {s}", .{value}),
    }
}

pub fn insert(allocator: std.mem.Allocator, _: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const options = switch (parseMutationOptions(args.*, true)) {
        .value => |value| value,
        .issue => |issue| fatalMutationParseIssue(issue),
    };
    const tbl = options.table_name orelse cli.argumentError("--table is required", .{});
    const k = options.key orelse cli.argumentError("--key is required", .{});
    const v = options.value_json orelse cli.argumentError("--document is required", .{});

    var parsed = try record_reader.parseFromSlice(std.json.ArrayHashMap(std.json.Value), allocator, v, .{});
    defer parsed.deinit();

    var inserts: std.json.ArrayHashMap(std.json.ArrayHashMap(std.json.Value)) = .{};
    defer inserts.deinit(allocator);
    try inserts.map.put(allocator, k, parsed.value);

    var resp = try client.batch(tbl, .{
        .inserts = inserts,
        // A point mutation is durable primary work by default. Generated
        // indexes are supervised asynchronous projections; callers that need
        // a stronger visibility barrier can request it explicitly.
        .sync_level = options.sync_level orelse .write,
    });
    defer resp.deinit();
    try cli.output.mutationResponse(resp);
    if (!cli.isAgent()) cli.output.notice("Insert successful.\n", .{});
}

pub fn delete(_: std.mem.Allocator, _: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const options = switch (parseMutationOptions(args.*, false)) {
        .value => |value| value,
        .issue => |issue| fatalMutationParseIssue(issue),
    };
    const tbl = options.table_name orelse cli.argumentError("--table is required", .{});
    const k = options.key orelse cli.argumentError("--key is required", .{});

    const deletes = [_][]const u8{k};
    var resp = try client.batch(tbl, .{
        .deletes = &deletes,
        .sync_level = options.sync_level orelse .write,
    });
    defer resp.deinit();
    try cli.output.mutationResponse(resp);
    if (cli.isAgent()) return;
    if (resp.data) |data| {
        if (data.value.deleted) |deleted| {
            cli.output.notice("Delete successful. Deleted: {d}\n", .{deleted});
        } else {
            cli.output.notice("Delete successful.\n", .{});
        }
    }
}

const LoadOptions = struct {
    table_name: []const u8,
    file_path: []const u8,
    batch_size: usize = default_batch_size,
    max_batches: ?usize = null,
    id_field: ?[]const u8 = null,
    id_template: ?[]const u8 = null,
    sync_level: ?antfly_client.types.SyncLevel = null,
    read_buffer_bytes: usize = default_read_buffer_bytes,
    max_line_bytes: usize = default_max_line_bytes,
    batch_bytes: usize = default_batch_bytes,
    checkpoint_path: ?[]const u8 = null,
    resume_load: bool = false,
    checkpoint_enabled: bool = true,
    dry_run: bool = false,
    max_errors: ?u64 = null,
};

const LoadStats = struct {
    stop_reason: enum { eof, max_batches } = .eof,
    batches_this_run: u64 = 0,
    complete: bool = false,
    lines_seen: u64 = 0,
    loaded: u64 = 0,
    committed: u64 = 0,
    sent: u64 = 0,
    batch_count: u64 = 0,
    invalid_json: u64 = 0,
    bad_id: u64 = 0,
    empty_line: u64 = 0,
    too_long: u64 = 0,
    duplicate_in_batch: u64 = 0,

    fn rejected(self: LoadStats) u64 {
        return self.invalid_json + self.bad_id + self.too_long;
    }
};

const FileMetadata = struct {
    size: u64,
    mtime_ns: i128,
};

const LoadCheckpoint = struct {
    version: u32 = checkpoint_version,
    source_path: []const u8,
    source_size: u64,
    source_mtime_ns: i128,
    table_name: []const u8,
    id_field: ?[]const u8 = null,
    id_template: ?[]const u8 = null,
    sync_level: ?[]const u8 = null,
    offset: u64 = 0,
    line_number: u64 = 0,
    loaded: u64 = 0,
    committed: u64 = 0,
    invalid_json: u64 = 0,
    bad_id: u64 = 0,
    too_long: u64 = 0,
    empty_line: u64 = 0,
    duplicate_in_batch: u64 = 0,
    batch_count: u64 = 0,
};

const Line = struct {
    bytes: []const u8,
    line_number: u64,
    start_offset: u64,
    end_offset: u64,
};

const TooLongLine = struct {
    line_number: u64,
    start_offset: u64,
    end_offset: u64,
    byte_len: usize,
};

const LineScanner = struct {
    alloc: std.mem.Allocator,
    max_line_bytes: usize,
    pending: std.ArrayListUnmanaged(u8) = .empty,
    pending_base_offset: u64 = 0,
    consumed: usize = 0,
    scan_index: usize = 0,
    next_line_number: u64 = 1,
    discarding_too_long: bool = false,
    discard_start_offset: u64 = 0,
    discarded_len: usize = 0,

    fn init(alloc: std.mem.Allocator, max_line_bytes: usize, start_offset: u64, start_line_number: u64) LineScanner {
        return .{
            .alloc = alloc,
            .max_line_bytes = max_line_bytes,
            .pending_base_offset = start_offset,
            .next_line_number = start_line_number,
        };
    }

    pub fn deinit(self: *LineScanner) void {
        self.pending.deinit(self.alloc);
    }

    fn feed(self: *LineScanner, bytes: []const u8, chunk_offset: u64, sink: anytype) !void {
        var rest = bytes;
        var rest_offset = chunk_offset;
        while (rest.len > 0) {
            if (self.discarding_too_long) {
                if (std.mem.indexOfScalar(u8, rest, '\n')) |newline_index| {
                    self.discarded_len += newline_index;
                    try sink.handleTooLong(.{
                        .line_number = self.next_line_number,
                        .start_offset = self.discard_start_offset,
                        .end_offset = rest_offset + newline_index + 1,
                        .byte_len = self.discarded_len,
                    });
                    self.next_line_number += 1;
                    self.discarding_too_long = false;
                    self.discarded_len = 0;
                    rest = rest[newline_index + 1 ..];
                    rest_offset += newline_index + 1;
                    self.pending_base_offset = rest_offset;
                } else {
                    self.discarded_len += rest.len;
                    return;
                }
                continue;
            }

            try self.pending.appendSlice(self.alloc, rest);
            try self.emitCompleteLines(sink);
            try self.enterDiscardIfCurrentLineTooLong();
            return;
        }
    }

    fn finish(self: *LineScanner, sink: anytype) !void {
        if (self.discarding_too_long) {
            try sink.handleTooLong(.{
                .line_number = self.next_line_number,
                .start_offset = self.discard_start_offset,
                .end_offset = self.discard_start_offset + self.discarded_len,
                .byte_len = self.discarded_len,
            });
            self.next_line_number += 1;
            self.discarding_too_long = false;
            self.discarded_len = 0;
            return;
        }

        if (self.pending.items.len > self.consumed) {
            const raw = self.pending.items[self.consumed..];
            const line = trimLine(raw);
            if (line.len > self.max_line_bytes) {
                try sink.handleTooLong(.{
                    .line_number = self.next_line_number,
                    .start_offset = self.pending_base_offset + self.consumed,
                    .end_offset = self.pending_base_offset + self.pending.items.len,
                    .byte_len = line.len,
                });
            } else {
                try sink.handleLine(.{
                    .bytes = line,
                    .line_number = self.next_line_number,
                    .start_offset = self.pending_base_offset + self.consumed,
                    .end_offset = self.pending_base_offset + self.pending.items.len,
                });
            }
            self.next_line_number += 1;
        }
        self.pending.clearRetainingCapacity();
        self.pending_base_offset = 0;
        self.consumed = 0;
        self.scan_index = 0;
    }

    fn emitCompleteLines(self: *LineScanner, sink: anytype) !void {
        while (self.scan_index < self.pending.items.len) : (self.scan_index += 1) {
            if (self.pending.items[self.scan_index] != '\n') continue;

            const raw = self.pending.items[self.consumed..self.scan_index];
            const line = trimLine(raw);
            if (line.len > self.max_line_bytes) {
                try sink.handleTooLong(.{
                    .line_number = self.next_line_number,
                    .start_offset = self.pending_base_offset + self.consumed,
                    .end_offset = self.pending_base_offset + self.scan_index + 1,
                    .byte_len = line.len,
                });
            } else {
                try sink.handleLine(.{
                    .bytes = line,
                    .line_number = self.next_line_number,
                    .start_offset = self.pending_base_offset + self.consumed,
                    .end_offset = self.pending_base_offset + self.scan_index + 1,
                });
            }
            self.next_line_number += 1;
            self.consumed = self.scan_index + 1;
        }
        self.compactIfUseful();
    }

    fn enterDiscardIfCurrentLineTooLong(self: *LineScanner) !void {
        const current_len = self.pending.items.len - self.consumed;
        if (current_len <= self.max_line_bytes) return;

        self.discarding_too_long = true;
        self.discard_start_offset = self.pending_base_offset + self.consumed;
        self.discarded_len = current_len;
        self.pending.clearRetainingCapacity();
        self.pending_base_offset = self.discard_start_offset + current_len;
        self.consumed = 0;
        self.scan_index = 0;
    }

    fn compactIfUseful(self: *LineScanner) void {
        if (self.consumed == 0) return;
        if (self.consumed < 4096 and self.consumed * 2 < self.pending.items.len) return;

        const remaining = self.pending.items[self.consumed..];
        std.mem.copyForwards(u8, self.pending.items[0..remaining.len], remaining);
        self.pending.items.len = remaining.len;
        self.pending_base_offset += self.consumed;
        self.scan_index -= self.consumed;
        self.consumed = 0;
    }
};

const BatchBuilder = struct {
    parent_alloc: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    inserts: std.json.ArrayHashMap(std.json.ArrayHashMap(std.json.Value)) = .{},
    docs: usize = 0,
    bytes: usize = 0,

    fn init(parent_alloc: std.mem.Allocator) BatchBuilder {
        return .{
            .parent_alloc = parent_alloc,
            .arena = std.heap.ArenaAllocator.init(parent_alloc),
        };
    }

    pub fn deinit(self: *BatchBuilder) void {
        self.arena.deinit();
    }

    fn allocator(self: *BatchBuilder) std.mem.Allocator {
        return self.arena.allocator();
    }

    fn reset(self: *BatchBuilder) void {
        self.inserts = .{};
        self.docs = 0;
        self.bytes = 0;
        _ = self.arena.reset(.retain_capacity);
    }

    fn shouldFlushBeforeAdd(self: *const BatchBuilder, line_len: usize, opts: LoadOptions) bool {
        if (self.docs == 0) return false;
        return self.docs >= opts.batch_size or self.bytes + line_len > opts.batch_bytes;
    }
};

const LoadProcessor = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    client: ?*antfly_client.AntflyClient,
    opts: LoadOptions,
    file_meta: FileMetadata,
    stats: LoadStats = .{},
    processed_offset: u64 = 0,
    processed_line: u64 = 0,
    checkpoint_path: ?[]const u8 = null,
    batch: BatchBuilder,
    line_arena: std.heap.ArenaAllocator,
    id_template: ?hbs.Template = null,

    fn init(
        alloc: std.mem.Allocator,
        io: std.Io,
        client: ?*antfly_client.AntflyClient,
        opts: LoadOptions,
        file_meta: FileMetadata,
        checkpoint_path: ?[]const u8,
        start: ?LoadCheckpoint,
    ) !LoadProcessor {
        var processor = LoadProcessor{
            .alloc = alloc,
            .io = io,
            .client = client,
            .opts = opts,
            .file_meta = file_meta,
            .processed_offset = if (start) |cp| cp.offset else 0,
            .processed_line = if (start) |cp| cp.line_number else 0,
            .checkpoint_path = checkpoint_path,
            .batch = BatchBuilder.init(alloc),
            .line_arena = std.heap.ArenaAllocator.init(alloc),
        };
        errdefer processor.deinit();
        if (opts.id_template) |template_source| {
            processor.id_template = try hbs.Template.init(alloc, template_source);
        }
        if (start) |cp| {
            processor.stats.lines_seen = cp.line_number;
            processor.stats.loaded = cp.loaded;
            processor.stats.committed = cp.committed;
            processor.stats.invalid_json = cp.invalid_json;
            processor.stats.bad_id = cp.bad_id;
            processor.stats.too_long = cp.too_long;
            processor.stats.empty_line = cp.empty_line;
            processor.stats.duplicate_in_batch = cp.duplicate_in_batch;
            processor.stats.batch_count = cp.batch_count;
        }
        return processor;
    }

    pub fn deinit(self: *LoadProcessor) void {
        if (self.id_template) |*template| template.deinit();
        self.line_arena.deinit();
        self.batch.deinit();
    }

    fn handleLine(self: *LoadProcessor, line: Line) !void {
        if (self.stopForBatchLimit()) return error.LoadBatchLimitReached;
        if (line.bytes.len != 0 and self.batch.shouldFlushBeforeAdd(line.bytes.len, self.opts)) {
            try self.flushBatch();
            // The triggering line belongs to the next invocation.
            if (self.stopForBatchLimit()) return error.LoadBatchLimitReached;
        }
        self.stats.lines_seen = line.line_number;
        if (line.bytes.len == 0) {
            self.stats.empty_line += 1;
            self.processed_offset = line.end_offset;
            self.processed_line = line.line_number;
            return;
        }

        _ = self.line_arena.reset(.retain_capacity);
        const line_alloc = self.line_arena.allocator();
        const parsed_for_id = record_reader.parseFromSliceLeaky(std.json.ArrayHashMap(std.json.Value), line_alloc, line.bytes, .{
            .allocate = .alloc_always,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => {
                self.stats.invalid_json += 1;
                self.processed_offset = line.end_offset;
                self.processed_line = line.line_number;
                try self.checkErrorLimit();
                return;
            },
        };

        const batch_alloc = self.batch.allocator();
        const doc_id = self.documentId(batch_alloc, .{ .object = parsed_for_id.map }, line.bytes) catch |err| switch (err) {
            error.BadDocumentId => {
                self.processed_offset = line.end_offset;
                self.processed_line = line.line_number;
                return;
            },
            else => return err,
        };
        const is_duplicate = self.batch.inserts.map.contains(doc_id);
        if (is_duplicate) {
            self.stats.duplicate_in_batch += 1;
        }
        const parsed = record_reader.parseFromSliceLeaky(std.json.ArrayHashMap(std.json.Value), batch_alloc, line.bytes, .{
            .allocate = .alloc_always,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => {
                self.stats.invalid_json += 1;
                self.processed_offset = line.end_offset;
                self.processed_line = line.line_number;
                try self.checkErrorLimit();
                return;
            },
        };
        try self.batch.inserts.map.put(batch_alloc, doc_id, parsed);
        if (!is_duplicate) {
            self.batch.docs += 1;
            self.stats.loaded += 1;
        }
        self.batch.bytes += line.bytes.len + doc_id.len;
        self.processed_offset = line.end_offset;
        self.processed_line = line.line_number;

        if (self.batch.docs >= self.opts.batch_size or self.batch.bytes >= self.opts.batch_bytes) {
            try self.flushBatch();
        }
    }

    fn handleTooLong(self: *LoadProcessor, line: TooLongLine) !void {
        if (self.stopForBatchLimit()) return error.LoadBatchLimitReached;
        self.stats.lines_seen = line.line_number;
        self.stats.too_long += 1;
        self.processed_offset = line.end_offset;
        self.processed_line = line.line_number;
        try self.checkErrorLimit();
    }

    fn documentId(self: *LoadProcessor, batch_alloc: std.mem.Allocator, parsed: std.json.Value, line: []const u8) ![]const u8 {
        if (self.opts.id_field) |field| {
            if (parsed != .object) {
                self.stats.bad_id += 1;
                try self.checkErrorLimit();
                return error.BadDocumentId;
            }
            const val = parsed.object.get(field) orelse {
                self.stats.bad_id += 1;
                try self.checkErrorLimit();
                return error.BadDocumentId;
            };
            if (val != .string) {
                self.stats.bad_id += 1;
                try self.checkErrorLimit();
                return error.BadDocumentId;
            }
            return try batch_alloc.dupe(u8, val.string);
        }

        if (self.id_template) |*template| {
            const line_alloc = self.line_arena.allocator();
            const context = try jsonToHandlebarsValue(line_alloc, parsed);
            const rendered = template.renderSimple(line_alloc, context) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => {
                    self.stats.bad_id += 1;
                    try self.checkErrorLimit();
                    return error.BadDocumentId;
                },
            };
            const trimmed = std.mem.trim(u8, rendered, " \t\r\n");
            if (trimmed.len == 0) {
                self.stats.bad_id += 1;
                try self.checkErrorLimit();
                return error.BadDocumentId;
            }
            return try batch_alloc.dupe(u8, trimmed);
        }

        const hash = std.hash.Wyhash.hash(0, line);
        return try std.fmt.allocPrint(batch_alloc, "{x}", .{hash});
    }

    fn checkErrorLimit(self: *LoadProcessor) !void {
        if (self.opts.max_errors) |max_errors| {
            if (self.stats.rejected() > max_errors) return error.TooManyLoadErrors;
        }
    }

    fn stopForBatchLimit(self: *const LoadProcessor) bool {
        const limit = self.opts.max_batches orelse return false;
        return self.stats.batches_this_run >= limit;
    }

    fn flushBatch(self: *LoadProcessor) !void {
        if (self.batch.docs == 0) return;
        if (self.stopForBatchLimit()) return error.LoadBatchLimitReached;

        if (!self.opts.dry_run) {
            var resp = try self.client.?.batch(self.opts.table_name, .{
                .inserts = self.batch.inserts,
                .sync_level = effectiveLoadSyncLevel(self.opts.sync_level),
            });
            defer resp.deinit();
            if (cli.output.policy.enveloped()) try cli.output.mutationResponse(resp);
            self.stats.committed += @intCast(self.batch.docs);
            if (self.opts.checkpoint_enabled) {
                if (self.checkpoint_path) |path| try self.writeCheckpoint(path);
            }
        }

        self.stats.sent += @intCast(self.batch.docs);
        self.stats.batch_count += 1;
        self.stats.batches_this_run += 1;
        cli.output.notice("Batch {d}: loaded {d} items (total loaded: {d}, rejected: {d})\n", .{
            self.stats.batch_count,
            self.batch.docs,
            self.stats.loaded,
            self.stats.rejected(),
        });
        self.batch.reset();
    }

    fn writeCheckpoint(self: *LoadProcessor, path: []const u8) !void {
        const checkpoint = LoadCheckpoint{
            .source_path = self.opts.file_path,
            .source_size = self.file_meta.size,
            .source_mtime_ns = self.file_meta.mtime_ns,
            .table_name = self.opts.table_name,
            .id_field = self.opts.id_field,
            .id_template = self.opts.id_template,
            .sync_level = syncLevelName(effectiveLoadSyncLevel(self.opts.sync_level)),
            .offset = self.processed_offset,
            .line_number = self.processed_line,
            .loaded = self.stats.loaded,
            .committed = self.stats.committed,
            .invalid_json = self.stats.invalid_json,
            .bad_id = self.stats.bad_id,
            .too_long = self.stats.too_long,
            .empty_line = self.stats.empty_line,
            .duplicate_in_batch = self.stats.duplicate_in_batch,
            .batch_count = self.stats.batch_count + 1,
        };
        try writeCheckpointAtomically(self.alloc, self.io, path, checkpoint);
    }
};

pub fn load(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const opts = parseLoadOptions(args);
    const checkpoint_path = if (opts.checkpoint_enabled and opts.checkpoint_path == null)
        try defaultCheckpointPath(allocator, opts.file_path)
    else
        null;
    defer if (checkpoint_path) |path| allocator.free(path);

    const effective_checkpoint_path = opts.checkpoint_path orelse checkpoint_path;
    _ = try runLoad(allocator, io, client, opts, effective_checkpoint_path);
}

const LoadOption = enum {
    table,
    file,
    size,
    max_batches,
    id_field,
    id_template,
    sync_level,
    read_buffer_bytes,
    max_line_bytes,
    batch_bytes,
    checkpoint,
    resume_load,
    no_checkpoint,
    dry_run,
    max_errors,
    strict,
};

fn loadOption(arg: []const u8) ?LoadOption {
    if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) return .table;
    if (std.mem.eql(u8, arg, "--file") or std.mem.eql(u8, arg, "-f")) return .file;
    if (std.mem.eql(u8, arg, "--size")) return .size;
    if (std.mem.eql(u8, arg, "--max-batches")) return .max_batches;
    if (std.mem.eql(u8, arg, "--id-field")) return .id_field;
    if (std.mem.eql(u8, arg, "--id-template")) return .id_template;
    if (std.mem.eql(u8, arg, "--sync-level")) return .sync_level;
    if (std.mem.eql(u8, arg, "--read-buffer-bytes")) return .read_buffer_bytes;
    if (std.mem.eql(u8, arg, "--max-line-bytes")) return .max_line_bytes;
    if (std.mem.eql(u8, arg, "--batch-bytes")) return .batch_bytes;
    if (std.mem.eql(u8, arg, "--checkpoint")) return .checkpoint;
    if (std.mem.eql(u8, arg, "--resume")) return .resume_load;
    if (std.mem.eql(u8, arg, "--no-checkpoint")) return .no_checkpoint;
    if (std.mem.eql(u8, arg, "--dry-run")) return .dry_run;
    if (std.mem.eql(u8, arg, "--max-errors")) return .max_errors;
    if (std.mem.eql(u8, arg, "--strict")) return .strict;
    return null;
}

const LoadOptionValues = struct {
    table_name: ?[]const u8 = null,
    file_path: ?[]const u8 = null,
    batch_size: usize = default_batch_size,
    max_batches: ?usize = null,
    id_field: ?[]const u8 = null,
    id_template: ?[]const u8 = null,
    sync_level: ?antfly_client.types.SyncLevel = null,
    read_buffer_bytes: usize = default_read_buffer_bytes,
    max_line_bytes: usize = default_max_line_bytes,
    batch_bytes: usize = default_batch_bytes,
    checkpoint_path: ?[]const u8 = null,
    resume_load: bool = false,
    checkpoint_enabled: bool = true,
    dry_run: bool = false,
    max_errors: ?u64 = null,
};

const LoadConflict = enum {
    id_selector,
    checkpoint_disabled,
    resume_without_checkpoint,
    stdin_checkpoint,
    error_policy,
};

const LoadParseIssue = union(enum) {
    legacy_batches,
    missing_value: []const u8,
    duplicate: []const u8,
    unknown: []const u8,
    invalid_integer: struct { flag: []const u8, value: []const u8 },
    non_positive: struct { flag: []const u8, value: []const u8 },
    invalid_sync_level: []const u8,
    missing_required: []const u8,
    conflict: LoadConflict,
};

const LoadParseResult = union(enum) { value: LoadOptions, issue: LoadParseIssue };

fn takeLoadOptionValue(args: *std.process.Args.Iterator, flag: []const u8) union(enum) {
    value: []const u8,
    issue: LoadParseIssue,
} {
    const raw = args.next() orelse return .{ .issue = .{ .missing_value = flag } };
    // Fail closed instead of consuming the next switch as data. In particular,
    // swallowing --dry-run can turn a validation-only invocation into a write.
    // Values that intentionally begin with '-' can be expressed with an
    // explicit relative path (for example ./--input.jsonl).
    if (std.mem.eql(u8, raw, "-") and loadOption(flag) == .file) return .{ .value = raw };
    if (std.mem.startsWith(u8, raw, "-")) return .{ .issue = .{ .missing_value = flag } };
    return .{ .value = raw };
}

fn parseLoadOptionsIterator(iterator: std.process.Args.Iterator) LoadParseResult {
    var args = iterator;
    var values: LoadOptionValues = .{};
    var seen = std.EnumSet(LoadOption).empty;

    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--batches") or std.mem.startsWith(u8, arg, "--batches=")) return .{ .issue = .legacy_batches };
        const option = loadOption(arg) orelse return .{ .issue = .{ .unknown = arg } };
        if (seen.contains(option)) return .{ .issue = .{ .duplicate = arg } };
        seen.insert(option);

        switch (option) {
            .table, .file, .id_field, .id_template, .checkpoint => {
                const raw = switch (takeLoadOptionValue(&args, arg)) {
                    .value => |value| value,
                    .issue => |issue| return .{ .issue = issue },
                };
                switch (option) {
                    .table => values.table_name = raw,
                    .file => values.file_path = raw,
                    .id_field => values.id_field = raw,
                    .id_template => values.id_template = raw,
                    .checkpoint => values.checkpoint_path = raw,
                    else => unreachable,
                }
            },
            .sync_level => {
                const raw = switch (takeLoadOptionValue(&args, arg)) {
                    .value => |value| value,
                    .issue => |issue| return .{ .issue = issue },
                };
                values.sync_level = parseSyncLevel(raw) orelse return .{ .issue = .{ .invalid_sync_level = raw } };
            },
            .size, .max_batches, .read_buffer_bytes, .max_line_bytes, .batch_bytes => {
                const raw = switch (takeLoadOptionValue(&args, arg)) {
                    .value => |value| value,
                    .issue => |issue| return .{ .issue = issue },
                };
                const parsed = std.fmt.parseUnsigned(usize, raw, 10) catch
                    return .{ .issue = .{ .invalid_integer = .{ .flag = arg, .value = raw } } };
                if (parsed == 0) return .{ .issue = .{ .non_positive = .{ .flag = arg, .value = raw } } };
                switch (option) {
                    .size => values.batch_size = parsed,
                    .max_batches => values.max_batches = parsed,
                    .read_buffer_bytes => values.read_buffer_bytes = parsed,
                    .max_line_bytes => values.max_line_bytes = parsed,
                    .batch_bytes => values.batch_bytes = parsed,
                    else => unreachable,
                }
            },
            .max_errors => {
                const raw = switch (takeLoadOptionValue(&args, arg)) {
                    .value => |value| value,
                    .issue => |issue| return .{ .issue = issue },
                };
                values.max_errors = std.fmt.parseUnsigned(u64, raw, 10) catch
                    return .{ .issue = .{ .invalid_integer = .{ .flag = arg, .value = raw } } };
            },
            .resume_load => values.resume_load = true,
            .no_checkpoint => values.checkpoint_enabled = false,
            .dry_run => values.dry_run = true,
            .strict => values.max_errors = 0,
        }
    }

    if (seen.contains(.id_field) and seen.contains(.id_template)) return .{ .issue = .{ .conflict = .id_selector } };
    if (seen.contains(.checkpoint) and seen.contains(.no_checkpoint)) return .{ .issue = .{ .conflict = .checkpoint_disabled } };
    if (seen.contains(.resume_load) and seen.contains(.no_checkpoint)) return .{ .issue = .{ .conflict = .resume_without_checkpoint } };
    if (seen.contains(.strict) and seen.contains(.max_errors)) return .{ .issue = .{ .conflict = .error_policy } };
    const table_name = values.table_name orelse return .{ .issue = .{ .missing_required = "--table" } };
    const file_path = values.file_path orelse return .{ .issue = .{ .missing_required = "--file" } };
    if (isStdin(file_path)) {
        if (values.resume_load or values.checkpoint_path != null) return .{ .issue = .{ .conflict = .stdin_checkpoint } };
        values.checkpoint_enabled = false;
    }

    return .{ .value = .{
        .table_name = table_name,
        .file_path = file_path,
        .batch_size = values.batch_size,
        .max_batches = values.max_batches,
        .id_field = values.id_field,
        .id_template = values.id_template,
        .sync_level = values.sync_level,
        .read_buffer_bytes = values.read_buffer_bytes,
        .max_line_bytes = values.max_line_bytes,
        .batch_bytes = values.batch_bytes,
        .checkpoint_path = values.checkpoint_path,
        .resume_load = values.resume_load,
        .checkpoint_enabled = values.checkpoint_enabled,
        .dry_run = values.dry_run,
        .max_errors = values.max_errors,
    } };
}

fn fatalLoadParseIssue(issue: LoadParseIssue) noreturn {
    switch (issue) {
        .legacy_batches => cli.argumentError("--batches was ambiguous and has been removed. Use --max-batches N to limit this invocation or omit it to load through EOF", .{}),
        .missing_value => |flag| cli.argumentError("{s} requires a value", .{flag}),
        .duplicate => |flag| cli.argumentError("{s} may only be provided once", .{flag}),
        .unknown => |flag| cli.argumentError("unknown load flag: {s}", .{flag}),
        .invalid_integer => |value| cli.argumentError("invalid {s} value: {s}", .{ value.flag, value.value }),
        .non_positive => |value| cli.argumentError("{s} must be greater than zero", .{value.flag}),
        .invalid_sync_level => |value| cli.argumentError("invalid --sync-level value: {s}", .{value}),
        .missing_required => |flag| cli.argumentError("{s} is required", .{flag}),
        .conflict => |conflict| switch (conflict) {
            .id_selector => cli.argumentError("--id-field and --id-template are mutually exclusive", .{}),
            .checkpoint_disabled => cli.argumentError("--checkpoint cannot be used with --no-checkpoint", .{}),
            .stdin_checkpoint => cli.argumentError("stdin cannot be checkpointed or resumed. Use a regular file", .{}),
            .resume_without_checkpoint => cli.argumentError("--resume cannot be used with --no-checkpoint", .{}),
            .error_policy => cli.argumentError("use only one of --strict or --max-errors", .{}),
        },
    }
}

fn parseLoadOptions(args: *std.process.Args.Iterator) LoadOptions {
    return switch (parseLoadOptionsIterator(args.*)) {
        .value => |value| value,
        .issue => |issue| fatalLoadParseIssue(issue),
    };
}

fn parseSyncLevel(text: []const u8) ?antfly_client.types.SyncLevel {
    if (std.mem.eql(u8, text, "propose")) return .propose;
    if (std.mem.eql(u8, text, "write")) return .write;
    if (std.mem.eql(u8, text, "query")) return .query;
    if (std.mem.eql(u8, text, "full_text")) return .full_text;
    if (std.mem.eql(u8, text, "enrichments")) return .enrichments;
    if (std.mem.eql(u8, text, "full_index")) return .full_index;
    return null;
}

fn effectiveLoadSyncLevel(configured: ?antfly_client.types.SyncLevel) antfly_client.types.SyncLevel {
    return configured orelse default_load_sync_level;
}

fn checkpointSyncLevelMatches(
    checkpoint_level: ?[]const u8,
    configured: ?antfly_client.types.SyncLevel,
) bool {
    if (checkpoint_level) |checkpoint| {
        const checkpoint_sync = parseSyncLevel(checkpoint) orelse return false;
        const requested = effectiveLoadSyncLevel(configured);
        return checkpoint_sync == requested or
            ((checkpoint_sync == .query or checkpoint_sync == .full_text) and
                (requested == .query or requested == .full_text));
    }
    // Checkpoint v1 originally encoded an omitted option as null, when the
    // API default was propose. Both propose and the stronger current write
    // boundary are safe continuations; other explicit levels remain a config
    // mismatch just as before.
    return configured == null or configured == .propose or configured == .write;
}

fn syncLevelName(level: antfly_client.types.SyncLevel) []const u8 {
    return switch (level) {
        .propose => "propose",
        .write => "write",
        .query => "query",
        .full_text => "full_text",
        .enrichments => "enrichments",
        .full_index => "full_index",
    };
}

fn isStdin(path: []const u8) bool {
    return std.mem.eql(u8, path, "-") or std.mem.eql(u8, path, "/dev/stdin");
}

fn readLoadInput(processor: *LoadProcessor, reader: *std.Io.Reader) !void {
    var offset = processor.processed_offset;
    var scanner = LineScanner.init(processor.alloc, processor.opts.max_line_bytes, offset, processor.processed_line + 1);
    defer scanner.deinit();
    const buffer = try processor.alloc.alloc(u8, processor.opts.read_buffer_bytes);
    defer processor.alloc.free(buffer);

    while (true) {
        // A cap reached exactly at EOF is complete. Check buffered bytes
        // first, then probe for just one byte, including on a pipe.
        const capped = processor.stopForBatchLimit();
        if (capped and offset > processor.processed_offset) return error.LoadBatchLimitReached;
        var slices = [_][]u8{if (capped) buffer[0..1] else buffer};
        const n = reader.readVec(&slices) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) continue;
        if (capped) return error.LoadBatchLimitReached;
        try scanner.feed(buffer[0..n], offset, processor);
        offset += n;
    }
    try scanner.finish(processor);
    try processor.flushBatch();
}

fn runLoad(
    allocator: std.mem.Allocator,
    io: std.Io,
    client: ?*antfly_client.AntflyClient,
    opts: LoadOptions,
    checkpoint_path: ?[]const u8,
) !LoadStats {
    const stdin = isStdin(opts.file_path);
    const file_meta: FileMetadata = if (stdin) .{ .size = 0, .mtime_ns = 0 } else try statFile(io, opts.file_path);
    var checkpoint_parsed: ?std.json.Parsed(LoadCheckpoint) = null;
    defer if (checkpoint_parsed) |parsed| parsed.deinit();

    const checkpoint = if (opts.resume_load) blk: {
        const path = checkpoint_path orelse return error.CheckpointDisabled;
        checkpoint_parsed = try loadCheckpoint(allocator, io, path);
        try validateCheckpoint(checkpoint_parsed.?.value, opts, file_meta);
        break :blk checkpoint_parsed.?.value;
    } else null;

    const start_offset = if (checkpoint) |cp| cp.offset else 0;
    const file = if (stdin)
        std.Io.File.stdin()
    else if (std.fs.path.isAbsolute(opts.file_path))
        try std.Io.Dir.openFileAbsolute(io, opts.file_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, opts.file_path, .{});
    defer if (!stdin) file.close(io);

    var reader = if (stdin) file.readerStreaming(io, &.{}) else file.reader(io, &.{});
    if (start_offset != 0) try reader.seekTo(start_offset);
    var processor = try LoadProcessor.init(allocator, io, client, opts, file_meta, checkpoint_path, checkpoint);
    defer processor.deinit();

    readLoadInput(&processor, &reader.interface) catch |err| switch (err) {
        error.LoadBatchLimitReached => processor.stats.stop_reason = .max_batches,
        else => return err,
    };
    processor.stats.complete = processor.stats.stop_reason == .eof and processor.stats.rejected() == 0;
    cli.output.notice(
        "Bulk load {s}. stop_reason={s} loaded={d} committed={d} sent={d} rejected={d} invalid_json={d} bad_id={d} too_long={d} empty={d} duplicate_in_batch={d}\n",
        .{
            if (processor.stats.complete) "command successful" else "partial",
            @tagName(processor.stats.stop_reason),
            processor.stats.loaded,
            processor.stats.committed,
            processor.stats.sent,
            processor.stats.rejected(),
            processor.stats.invalid_json,
            processor.stats.bad_id,
            processor.stats.too_long,
            processor.stats.empty_line,
            processor.stats.duplicate_in_batch,
        },
    );
    if (cli.output.useJson()) {
        const previous = cli.output.context;
        defer cli.output.context = previous;
        cli.output.context = .{
            .scope = .operation,
            .execution = if (processor.stats.complete) .complete else .partial,
        };
        try cli.writeJson(allocator, io, .{
            .load = processor.stats,
            .sync_level = @tagName(effectiveLoadSyncLevel(opts.sync_level)),
            .dry_run = opts.dry_run,
        });
    }
    return processor.stats;
}

fn trimLine(line: []const u8) []const u8 {
    if (line.len > 0 and line[line.len - 1] == '\r') return line[0 .. line.len - 1];
    return line;
}

fn statFile(io: std.Io, path: []const u8) !FileMetadata {
    const stat = if (std.fs.path.isAbsolute(path)) blk: {
        var file = try std.Io.Dir.openFileAbsolute(io, path, .{});
        defer file.close(io);
        break :blk try file.stat(io);
    } else try std.Io.Dir.cwd().statFile(io, path, .{});
    return .{
        .size = stat.size,
        .mtime_ns = stat.mtime.toNanoseconds(),
    };
}

fn defaultCheckpointPath(alloc: std.mem.Allocator, file_path: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}.antfly-load.checkpoint", .{file_path});
}

fn loadCheckpoint(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !std.json.Parsed(LoadCheckpoint) {
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(checkpoint_max_bytes));
    defer alloc.free(raw);
    return try record_reader.parseFromSlice(LoadCheckpoint, alloc, raw, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    });
}

fn validateCheckpoint(cp: LoadCheckpoint, opts: LoadOptions, meta: FileMetadata) !void {
    if (cp.version != checkpoint_version) return error.InvalidLoadCheckpoint;
    if (!std.mem.eql(u8, cp.source_path, opts.file_path)) return error.InvalidLoadCheckpoint;
    if (cp.source_size != meta.size or cp.source_mtime_ns != meta.mtime_ns) return error.InvalidLoadCheckpoint;
    if (!std.mem.eql(u8, cp.table_name, opts.table_name)) return error.InvalidLoadCheckpoint;
    if (!optionalStringEql(cp.id_field, opts.id_field)) return error.InvalidLoadCheckpoint;
    if (!optionalStringEql(cp.id_template, opts.id_template)) return error.InvalidLoadCheckpoint;
    if (!checkpointSyncLevelMatches(cp.sync_level, opts.sync_level)) return error.InvalidLoadCheckpoint;
    if (cp.offset > meta.size) return error.InvalidLoadCheckpoint;
}

fn optionalStringEql(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

fn jsonToHandlebarsValue(arena: std.mem.Allocator, value: std.json.Value) std.mem.Allocator.Error!hbs.Value {
    return switch (value) {
        .null => .null,
        .bool => |b| .{ .boolean = b },
        .integer => |i| .{ .integer = i },
        .float => |f| .{ .float = f },
        .number_string => |s| .{ .string = s },
        .string => |s| .{ .string = s },
        .array => |arr| blk: {
            const items = try arena.alloc(hbs.Value, arr.items.len);
            for (arr.items, 0..) |item, i| {
                items[i] = try jsonToHandlebarsValue(arena, item);
            }
            break :blk .{ .array = items };
        },
        .object => |obj| blk: {
            var map: hbs.ValueMap = .{};
            var it = obj.iterator();
            while (it.next()) |entry| {
                try map.put(arena, entry.key_ptr.*, try jsonToHandlebarsValue(arena, entry.value_ptr.*));
            }
            break :blk .{ .map = map };
        },
    };
}

fn writeCheckpointAtomically(alloc: std.mem.Allocator, io: std.Io, path: []const u8, checkpoint: LoadCheckpoint) !void {
    const encoded = try std.json.Stringify.valueAlloc(alloc, checkpoint, .{});
    defer alloc.free(encoded);

    if (std.fs.path.dirname(path)) |parent| {
        if (!std.fs.path.isAbsolute(parent)) try std.Io.Dir.cwd().createDirPath(io, parent);
    }

    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp", .{path});
    defer alloc.free(tmp_path);

    {
        var file = if (std.fs.path.isAbsolute(tmp_path))
            try std.Io.Dir.createFileAbsolute(io, tmp_path, .{ .truncate = true })
        else
            try std.Io.Dir.cwd().createFile(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(encoded);
        try writer.end();
        try file.sync(io);
    }

    std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), path, io) catch |err| {
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
        return err;
    };
}

test "mutation parser defaults to write and accepts an explicit visibility barrier" {
    var valid_argv = [_][*:0]const u8{ "--table", "docs", "--key", "doc:a", "--document", "{}" };
    const valid = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = valid_argv[0..] }), true);
    try std.testing.expectEqualStrings("docs", valid.value.table_name.?);
    try std.testing.expectEqualStrings("{}", valid.value.value_json.?);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.write, valid.value.sync_level orelse .write);

    var full_index_argv = [_][*:0]const u8{ "--table", "docs", "--key", "doc:a", "--document", "{}", "--sync-level", "full_index" };
    const full_index = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = full_index_argv[0..] }), true);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.full_index, full_index.value.sync_level.?);

    var unknown_argv = [_][*:0]const u8{ "--table", "docs", "--key", "doc:a", "--typo", "value" };
    const unknown = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = unknown_argv[0..] }), false);
    try std.testing.expectEqualStrings("--typo", unknown.issue.unknown);

    var duplicate_argv = [_][*:0]const u8{ "--table", "docs", "-t", "other" };
    const duplicate = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = duplicate_argv[0..] }), false);
    try std.testing.expectEqualStrings("-t", duplicate.issue.duplicate);

    var missing_argv = [_][*:0]const u8{"--document"};
    const missing = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = missing_argv[0..] }), true);
    try std.testing.expectEqualStrings("--document", missing.issue.missing_value);

    var delete_document_argv = [_][*:0]const u8{ "--document", "{}" };
    const delete_document = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = delete_document_argv[0..] }), false);
    try std.testing.expectEqualStrings("--document", delete_document.issue.unknown);

    var invalid_sync_argv = [_][*:0]const u8{ "--sync-level", "eventual" };
    const invalid_sync = parseMutationOptions(std.process.Args.Iterator.init(.{ .vector = invalid_sync_argv[0..] }), false);
    try std.testing.expectEqualStrings("eventual", invalid_sync.issue.invalid_sync_level);
}

test "load parser rejects missing duplicate conflicting and malformed options" {
    var valid_argv = [_][*:0]const u8{
        "--table",          "docs",
        "--file",           "docs.jsonl",
        "--id-field",       "id",
        "--size",           "25",
        "--sync-level",     "full_index",
        "--checkpoint",     "load.checkpoint",
        "--max-errors",     "3",
        "--batch-bytes",    "4096",
        "--max-line-bytes", "8192",
    };
    const valid = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = valid_argv[0..] }));
    try std.testing.expectEqualStrings("docs", valid.value.table_name);
    try std.testing.expectEqual(@as(usize, 25), valid.value.batch_size);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.full_index, valid.value.sync_level.?);
    try std.testing.expectEqual(@as(?u64, 3), valid.value.max_errors);

    var missing_checkpoint_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--checkpoint" };
    const missing_checkpoint = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = missing_checkpoint_argv[0..] }));
    try std.testing.expectEqualStrings("--checkpoint", missing_checkpoint.issue.missing_value);

    var missing_id_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--id-field" };
    const missing_id = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = missing_id_argv[0..] }));
    try std.testing.expectEqualStrings("--id-field", missing_id.issue.missing_value);

    var swallowed_dry_run_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--id-field", "--dry-run" };
    const swallowed_dry_run = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = swallowed_dry_run_argv[0..] }));
    try std.testing.expectEqualStrings("--id-field", swallowed_dry_run.issue.missing_value);

    var duplicate_argv = [_][*:0]const u8{ "--table", "docs", "-t", "other", "--file", "docs.jsonl" };
    const duplicate = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = duplicate_argv[0..] }));
    try std.testing.expectEqualStrings("-t", duplicate.issue.duplicate);

    var conflict_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--checkpoint", "state", "--no-checkpoint" };
    const conflict = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = conflict_argv[0..] }));
    try std.testing.expectEqual(LoadConflict.checkpoint_disabled, conflict.issue.conflict);

    var strict_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--strict", "--max-errors", "2" };
    const strict = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = strict_argv[0..] }));
    try std.testing.expectEqual(LoadConflict.error_policy, strict.issue.conflict);

    var zero_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--size", "0" };
    const zero = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = zero_argv[0..] }));
    try std.testing.expectEqualStrings("--size", zero.issue.non_positive.flag);

    var unknown_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--chekpoint", "state" };
    const unknown = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = unknown_argv[0..] }));
    try std.testing.expectEqualStrings("--chekpoint", unknown.issue.unknown);
}

test "line scanner handles split lines crlf final line and long lines" {
    const alloc = std.testing.allocator;

    const Sink = struct {
        lines: std.ArrayListUnmanaged([]u8) = .empty,
        too_long: u64 = 0,
        last_end: u64 = 0,

        pub fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
            for (self.lines.items) |line| allocator.free(line);
            self.lines.deinit(allocator);
        }

        fn handleLine(self: *@This(), line: Line) !void {
            self.last_end = line.end_offset;
            try self.lines.append(alloc, try alloc.dupe(u8, line.bytes));
        }

        fn handleTooLong(self: *@This(), _: TooLongLine) !void {
            self.too_long += 1;
        }
    };

    var sink = Sink{};
    defer sink.deinit(alloc);
    var scanner = LineScanner.init(alloc, 6, 0, 1);
    defer scanner.deinit();

    try scanner.feed("ab", 0, &sink);
    try scanner.feed("c\r\nde", 2, &sink);
    try scanner.feed("f\n012345", 7, &sink);
    // Enter discard mode before the newline. The next record must still
    // checkpoint at its absolute byte position, including discarded bytes.
    try scanner.feed("67", 15, &sink);
    try scanner.feed("8\nz", 17, &sink);
    try scanner.finish(&sink);

    try std.testing.expectEqual(@as(usize, 3), sink.lines.items.len);
    try std.testing.expectEqualStrings("abc", sink.lines.items[0]);
    try std.testing.expectEqualStrings("def", sink.lines.items[1]);
    try std.testing.expectEqualStrings("z", sink.lines.items[2]);
    try std.testing.expectEqual(@as(u64, 1), sink.too_long);
    try std.testing.expectEqual(@as(u64, 20), sink.last_end);
}

test "load processor allocates parsed strings independent of streaming buffer" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_field = "id",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    var backing = try alloc.dupe(
        u8,
        "{\"id\":\"doc-1\",\"body\":\"first boundary value\"}\n{\"id\":\"doc-2\",\"body\":\"second boundary value\"}",
    );
    defer alloc.free(backing);

    var scanner = LineScanner.init(alloc, 1024, 0, 1);
    defer scanner.deinit();
    try scanner.feed(backing[0..17], 0, &processor);
    @memset(backing[0..17], 'x');
    try scanner.feed(backing[17..], 17, &processor);
    @memset(backing, 'y');
    try scanner.finish(&processor);

    try std.testing.expectEqual(@as(usize, 2), processor.batch.docs);
    const doc1 = processor.batch.inserts.map.get("doc-1").?;
    const doc2 = processor.batch.inserts.map.get("doc-2").?;
    try std.testing.expectEqualStrings("first boundary value", doc1.map.get("body").?.string);
    try std.testing.expectEqualStrings("second boundary value", doc2.map.get("body").?.string);
}

test "load processor rejects malformed json and bad ids" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_field = "id",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    try processor.handleLine(.{ .bytes = "{\"id\":\"ok\",\"v\":1}", .line_number = 1, .start_offset = 0, .end_offset = 17 });
    try processor.handleLine(.{ .bytes = "{", .line_number = 2, .start_offset = 18, .end_offset = 19 });
    try processor.handleLine(.{ .bytes = "{\"id\":7}", .line_number = 3, .start_offset = 20, .end_offset = 28 });

    try std.testing.expectEqual(@as(u64, 1), processor.stats.loaded);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.invalid_json);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.bad_id);
}

test "load processor advances resume cursor for tolerated rejected and empty lines" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_field = "id",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    try processor.handleLine(.{ .bytes = "{\"id\":\"ok\",\"v\":1}", .line_number = 1, .start_offset = 0, .end_offset = 17 });
    try std.testing.expectEqual(@as(u64, 17), processor.processed_offset);
    try std.testing.expectEqual(@as(u64, 1), processor.processed_line);

    try processor.handleLine(.{ .bytes = "{", .line_number = 2, .start_offset = 18, .end_offset = 20 });
    try std.testing.expectEqual(@as(u64, 20), processor.processed_offset);
    try std.testing.expectEqual(@as(u64, 2), processor.processed_line);

    try processor.handleLine(.{ .bytes = "{\"id\":7}", .line_number = 3, .start_offset = 21, .end_offset = 29 });
    try std.testing.expectEqual(@as(u64, 29), processor.processed_offset);
    try std.testing.expectEqual(@as(u64, 3), processor.processed_line);

    try processor.handleLine(.{ .bytes = "", .line_number = 4, .start_offset = 30, .end_offset = 31 });
    try std.testing.expectEqual(@as(u64, 31), processor.processed_offset);
    try std.testing.expectEqual(@as(u64, 4), processor.processed_line);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.invalid_json);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.bad_id);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.empty_line);
}

test "load processor handles duplicate ids as last write wins without inflating loaded count" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_field = "id",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    try processor.handleLine(.{ .bytes = "{\"id\":\"dup\",\"v\":1}", .line_number = 1, .start_offset = 0, .end_offset = 18 });
    try processor.handleLine(.{ .bytes = "{\"id\":\"dup\",\"v\":2}", .line_number = 2, .start_offset = 19, .end_offset = 37 });

    try std.testing.expectEqual(@as(u64, 1), processor.stats.loaded);
    try std.testing.expectEqual(@as(usize, 1), processor.batch.docs);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.duplicate_in_batch);
    try std.testing.expectEqual(@as(u64, 0), processor.stats.rejected());
    try std.testing.expectEqual(@as(u64, 37), processor.processed_offset);
    const doc = processor.batch.inserts.map.get("dup").?;
    try std.testing.expectEqual(@as(i64, 2), doc.map.get("v").?.integer);
}

test "load processor renders ids from handlebars template" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_template = "{{tenant}}:{{nested.id}}",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    try processor.handleLine(.{ .bytes = "{\"tenant\":\"acme\",\"nested\":{\"id\":\"doc-7\"},\"body\":\"ok\"}", .line_number = 1, .start_offset = 0, .end_offset = 55 });

    try std.testing.expectEqual(@as(u64, 1), processor.stats.loaded);
    try std.testing.expect(processor.batch.inserts.map.contains("acme:doc-7"));
}

test "load processor rejects empty rendered id template" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var processor = try LoadProcessor.init(alloc, io, null, .{
        .table_name = "t",
        .file_path = "in.ndjson",
        .id_template = "{{missing}}",
        .dry_run = true,
        .checkpoint_enabled = false,
    }, .{ .size = 100, .mtime_ns = 1 }, null, null);
    defer processor.deinit();

    try processor.handleLine(.{ .bytes = "{\"id\":\"doc-1\"}", .line_number = 1, .start_offset = 0, .end_offset = 14 });

    try std.testing.expectEqual(@as(u64, 0), processor.stats.loaded);
    try std.testing.expectEqual(@as(u64, 1), processor.stats.bad_id);
}

test "load sync level parser supports public values" {
    try std.testing.expectEqual(antfly_client.types.SyncLevel.propose, parseSyncLevel("propose").?);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.write, parseSyncLevel("write").?);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.full_text, parseSyncLevel("full_text").?);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.enrichments, parseSyncLevel("enrichments").?);
    try std.testing.expectEqual(antfly_client.types.SyncLevel.full_index, parseSyncLevel("full_index").?);
    try std.testing.expect(parseSyncLevel("aknn") == null);
    try std.testing.expect(parseSyncLevel("full-text") == null);
}

test "load parser defaults to applied write visibility" {
    var argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl" };
    const parsed = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = argv[0..] }));
    try std.testing.expect(parsed.value.sync_level == null);
    try std.testing.expectEqual(
        antfly_client.types.SyncLevel.write,
        effectiveLoadSyncLevel(parsed.value.sync_level),
    );

    var propose_argv = [_][*:0]const u8{ "--table", "docs", "--file", "docs.jsonl", "--sync-level", "propose" };
    const propose = parseLoadOptionsIterator(std.process.Args.Iterator.init(.{ .vector = propose_argv[0..] }));
    try std.testing.expectEqual(
        antfly_client.types.SyncLevel.propose,
        effectiveLoadSyncLevel(propose.value.sync_level),
    );
}

test "checkpoint validation rejects changed source and load config" {
    const cp = LoadCheckpoint{
        .source_path = "a.ndjson",
        .source_size = 10,
        .source_mtime_ns = 99,
        .table_name = "t",
        .id_field = "id",
        .sync_level = "write",
        .offset = 4,
    };
    try validateCheckpoint(cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_field = "id",
        .sync_level = .write,
    }, .{ .size = 10, .mtime_ns = 99 });
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(cp, .{
        .table_name = "other",
        .file_path = "a.ndjson",
        .id_field = "id",
        .sync_level = .write,
    }, .{ .size = 10, .mtime_ns = 99 }));
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_field = null,
        .sync_level = .write,
    }, .{ .size = 10, .mtime_ns = 99 }));
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_field = "id",
        .sync_level = .full_text,
    }, .{ .size = 10, .mtime_ns = 99 }));
    try validateCheckpoint(cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_field = "id",
    }, .{ .size = 10, .mtime_ns = 99 });
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_field = "id",
        .sync_level = .propose,
    }, .{ .size = 10, .mtime_ns = 99 }));

    const template_cp = LoadCheckpoint{
        .source_path = "a.ndjson",
        .source_size = 10,
        .source_mtime_ns = 99,
        .table_name = "t",
        .id_template = "{{tenant}}:{{id}}",
        .offset = 4,
    };
    try validateCheckpoint(template_cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_template = "{{tenant}}:{{id}}",
    }, .{ .size = 10, .mtime_ns = 99 });
    try validateCheckpoint(template_cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_template = "{{tenant}}:{{id}}",
        .sync_level = .propose,
    }, .{ .size = 10, .mtime_ns = 99 });
    try validateCheckpoint(template_cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_template = "{{tenant}}:{{id}}",
        .sync_level = .write,
    }, .{ .size = 10, .mtime_ns = 99 });
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(template_cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_template = "{{tenant}}:{{id}}",
        .sync_level = .full_index,
    }, .{ .size = 10, .mtime_ns = 99 }));
    try std.testing.expectError(error.InvalidLoadCheckpoint, validateCheckpoint(template_cp, .{
        .table_name = "t",
        .file_path = "a.ndjson",
        .id_template = "{{id}}",
    }, .{ .size = 10, .mtime_ns = 99 }));
}

test "load checkpoint owns strings independently of read buffer" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/loader.checkpoint", .{tmp.sub_path});

    {
        var file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = true });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(
            "{\"version\":1,\"source_path\":\"a.ndjson\",\"source_size\":10,\"source_mtime_ns\":99,\"table_name\":\"docs\",\"id_template\":\"{{tenant}}:{{id}}\",\"sync_level\":\"write\",\"offset\":4,\"line_number\":1}",
        );
        try writer.end();
    }

    var parsed = try loadCheckpoint(alloc, io, path);
    defer parsed.deinit();

    const scratch = try alloc.alloc(u8, 4096);
    defer alloc.free(scratch);
    @memset(scratch, 'x');

    try validateCheckpoint(parsed.value, .{
        .table_name = "docs",
        .file_path = "a.ndjson",
        .id_template = "{{tenant}}:{{id}}",
        .sync_level = .write,
    }, .{ .size = 10, .mtime_ns = 99 });
    try std.testing.expectEqual(@as(u64, 4), parsed.value.offset);
    try std.testing.expectEqualStrings("docs", parsed.value.table_name);
}

test "dry-run load streams boundary-straddling ndjson without bogus invalid json" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/loader-boundary.ndjson", .{tmp.sub_path});

    {
        var file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = true });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        for (0..2000) |i| {
            try writer.interface.print(
                "{{\"id\":\"doc-{d}\",\"body\":\"boundary text value {d} with enough bytes to cross small buffers\"}}",
                .{ i, i },
            );
            if (i + 1 < 2000) try writer.interface.writeByte('\n');
        }
        try writer.end();
    }

    const stats = try runLoad(alloc, io, null, .{
        .table_name = "docs",
        .file_path = path,
        .batch_size = 17,
        .id_field = "id",
        .read_buffer_bytes = 31,
        .max_line_bytes = 1024,
        .batch_bytes = 2048,
        .checkpoint_enabled = false,
        .dry_run = true,
    }, null);

    try std.testing.expect(stats.complete);
    try std.testing.expect(stats.batch_count > 100);
    try std.testing.expectEqual(@as(u64, 2000), stats.loaded);
    try std.testing.expectEqual(@as(u64, 2000), stats.sent);
    try std.testing.expectEqual(@as(u64, 0), stats.committed);
    try std.testing.expectEqual(@as(u64, 0), stats.invalid_json);
    try std.testing.expectEqual(@as(u64, 0), stats.bad_id);
    try std.testing.expectEqual(@as(u64, 0), stats.too_long);
}
