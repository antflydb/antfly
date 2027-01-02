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

//! Storage-free binary contract for bounded data-Raft projection results.
//! Large pages cross the compiled kernel boundary once as an owned buffer;
//! neither physical DB types nor one callback per record leak to consumers.

const std = @import("std");
const merge_contract = @import("antfly_local_sources").storage_db_merge_contract;

/// Hard envelope for single-entry control-lane recovery. Larger families need
/// their own streaming contract, not an unbounded projection allocation.
pub const max_committed_entry_bytes: usize = 128 * 1024 * 1024;

pub const TopologyRejection = enum(u8) { busy = 1, scope_changed = 2 };

/// Local apply state that fences an ordinary replicated batch.
pub const BatchAdmission = struct {
    protocol_version: u16 = 0,
    split_active: bool = false,
    split_finalized: bool = false,
    merge_source_blocked: bool = false,
    merge_receiver: ?merge_contract.State = null,

    pub fn deinit(self: *BatchAdmission, alloc: std.mem.Allocator) void {
        if (self.merge_receiver) |*state| state.deinit(alloc);
        self.* = undefined;
    }

    pub fn encode(self: BatchAdmission, alloc: std.mem.Allocator) ![]u8 {
        var writer = try Writer.init(alloc, .batch_admission);
        errdefer writer.deinit();
        var flags: u8 = 0;
        if (self.split_active) flags |= 1;
        if (self.split_finalized) flags |= 2;
        if (self.merge_source_blocked) flags |= 4;
        try writer.byte(flags);
        try writer.int(u16, self.protocol_version);
        if (self.merge_receiver) |state| try merge_contract.encode(&writer.bytes_list, alloc, state);
        return writer.finish();
    }

    pub fn decode(alloc: std.mem.Allocator, encoded: []const u8) !BatchAdmission {
        var reader = try Reader.init(encoded, .batch_admission);
        const flags = try reader.byte();
        if (flags & ~@as(u8, 7) != 0) return error.InvalidProjectionWire;
        return .{
            .protocol_version = try reader.int(u16),
            .split_active = flags & 1 != 0,
            .split_finalized = flags & 2 != 0,
            .merge_source_blocked = flags & 4 != 0,
            .merge_receiver = if (reader.position < encoded.len) try merge_contract.decodeAlloc(alloc, encoded[reader.position..]) else null,
        };
    }
};

const magic = "AFRP";
const format_version: u8 = 1;

const Kind = enum(u8) {
    split_control = 1,
    handoff_metadata = 2,
    group_state_page = 3,
    split_deltas = 4,
    byte_range = 5,
    batch_admission = 6,
    statement_predecessor = 7,
    native_return = 8,
};

/// Only protected transfer bytes cross the storage boundary. The owner
/// retains the local primary and transfer providers.
pub const NativeReturn = struct {
    term: u64,
    bytes: []const u8,
    manifest: []const u8,

    pub fn encode(self: NativeReturn, alloc: std.mem.Allocator) ![]u8 {
        var writer = try Writer.init(alloc, .native_return);
        errdefer writer.deinit();
        try writer.int(u64, self.term);
        try writer.bytes(self.manifest);
        try writer.bytes(self.bytes);
        return writer.finish();
    }

    pub fn decode(input: []const u8) !NativeReturn {
        var reader = try Reader.init(input, .native_return);
        const term = try reader.int(u64);
        const manifest = try reader.borrowedBytes();
        const bytes = try reader.borrowedBytes();
        try reader.finish();
        if (term == 0 or manifest.len == 0 or bytes.len == 0) return error.InvalidProjectionWire;
        return .{ .term = term, .manifest = manifest, .bytes = bytes };
    }
};

/// The receiver chooses the wire shape from its own transfer policy.
/// A protected return always carries both independently approved digests.
pub const ReturnVerification = struct {
    plan: [32]u8,
    expected_receipts: ?[32]u8,

    pub const max_len = 64;

    pub fn encodedLen(protected: bool) usize {
        return if (protected) max_len else 32;
    }

    pub fn encode(self: ReturnVerification, protected: bool, buffer: *[max_len]u8) ![]const u8 {
        if (protected != (self.expected_receipts != null)) return error.UnsupportedRaftReturnHost;
        buffer[0..32].* = self.plan;
        if (self.expected_receipts) |digest| buffer[32..64].* = digest;
        return buffer[0..encodedLen(protected)];
    }

    pub fn decode(bytes: []const u8, protected: bool) !ReturnVerification {
        if (bytes.len != encodedLen(protected)) return error.InvalidProjectionWire;
        return .{
            .plan = bytes[0..32].*,
            .expected_receipts = if (protected) bytes[32..64].* else null,
        };
    }
};

/// Recovery only. Recheck the active route digest before using this
/// result. Never use a raw projection alone as evidence of native apply.
pub const StatementPredecessor = struct {
    current_route: [32]u8,
    frozen_term: u64,
    frozen_index: u64,
    raw_term: u64,
    raw_index: u64,
    plan: [32]u8,
    bounds: [32]u8,
    copy: [32]u8,

    pub fn encode(self: @This(), alloc: std.mem.Allocator) ![]u8 {
        var writer = try Writer.init(alloc, .statement_predecessor);
        errdefer writer.deinit();
        try writer.int(u64, self.frozen_term);
        try writer.int(u64, self.frozen_index);
        try writer.int(u64, self.raw_term);
        try writer.int(u64, self.raw_index);
        inline for (.{ self.current_route, self.plan, self.bounds, self.copy }) |bytes|
            try writer.bytes_list.appendSlice(alloc, &bytes);
        return writer.finish();
    }

    pub fn decode(encoded: []const u8) !@This() {
        var reader = try Reader.init(encoded, .statement_predecessor);
        const term = try reader.int(u64);
        const index = try reader.int(u64);
        const raw_term = try reader.int(u64);
        const raw_index = try reader.int(u64);
        if (term == 0 or index == 0 or raw_term < term or raw_index <= index or reader.encoded.len - reader.position != 128)
            return error.InvalidProjectionWire;
        const bytes = reader.encoded[reader.position..];
        return .{
            .current_route = bytes[0..32].*,
            .frozen_term = term,
            .frozen_index = index,
            .raw_term = raw_term,
            .raw_index = raw_index,
            .plan = bytes[32..64].*,
            .bounds = bytes[64..96].*,
            .copy = bytes[96..128].*,
        };
    }
};

pub const ReturnReceiptMatch = union(enum) {
    encoded: u256,
    logical: [32]u8,
    /// Read the durable identity and outcome together for mutation admission.
    history,
};

/// One immutable imported receipt. Keep request conflicts distinct from a
/// missing receipt: only the latter allows ordinary proposal admission.
pub const ReturnLookup = struct {
    plan: [32]u8,
    request: u128,
    match: ReturnReceiptMatch,

    pub const encoded_len = 81;

    pub fn encode(self: ReturnLookup) [encoded_len]u8 {
        var result: [encoded_len]u8 = undefined;
        result[0..32].* = self.plan;
        std.mem.writeInt(u128, result[32..48], self.request, .little);
        switch (self.match) {
            .encoded => |value| {
                result[48] = 0;
                std.mem.writeInt(u256, result[49..81], value, .big);
            },
            .logical => |digest| {
                result[48] = 1;
                result[49..81].* = digest;
            },
            .history => {
                result[48] = 2;
                @memset(result[49..81], 0);
            },
        }
        return result;
    }

    pub fn decode(bytes: []const u8) !ReturnLookup {
        if (bytes.len != encoded_len) return error.InvalidProjectionWire;
        return .{
            .plan = bytes[0..32].*,
            .request = std.mem.readInt(u128, bytes[32..48], .little),
            .match = switch (bytes[48]) {
                0 => .{ .encoded = std.mem.readInt(u256, bytes[49..81], .big) },
                1 => .{ .logical = bytes[49..81].* },
                2 => if (std.mem.allEqual(u8, bytes[49..81], 0)) .history else return error.InvalidProjectionWire,
                else => return error.InvalidProjectionWire,
            },
        };
    }
};

pub const ReturnStatus = enum(u8) {
    ok,
    missing_origin,
    conflicting_handoff,
    incomplete,
    wrong_application,
    request_conflict,
    invalid_snapshot,

    pub fn fromError(err: anyerror) ?ReturnStatus {
        return switch (err) {
            error.MissingHandoffOrigin => .missing_origin,
            error.ConflictingHandoff => .conflicting_handoff,
            error.IncompleteHandoff => .incomplete,
            error.WrongHandoffApplication => .wrong_application,
            error.RequestConflict => .request_conflict,
            error.InvalidGroupStateSnapshot => .invalid_snapshot,
            else => null,
        };
    }

    pub fn check(raw: u8) !void {
        const status = std.enums.fromInt(ReturnStatus, raw) orelse return error.InvalidProjectionWire;
        return switch (status) {
            .ok => {},
            .missing_origin => error.MissingHandoffOrigin,
            .conflicting_handoff => error.ConflictingHandoff,
            .incomplete => error.IncompleteHandoff,
            .wrong_application => error.WrongHandoffApplication,
            .request_conflict => error.RequestConflict,
            .invalid_snapshot => error.InvalidGroupStateSnapshot,
        };
    }
};

pub const ReturnReceipt = struct {
    index: u64,
    outcome: [4]u8,
    fingerprint: ?[32]u8 = null,

    pub const encoded_len = 13;
    pub const history_len = encoded_len + 1 + 32;

    pub fn encode(self: ReturnReceipt) [encoded_len]u8 {
        var result: [encoded_len]u8 = undefined;
        result[0] = @backingInt(ReturnStatus.ok);
        std.mem.writeInt(u64, result[1..9], self.index, .little);
        result[9..13].* = self.outcome;
        return result;
    }

    pub fn decode(bytes: []const u8) !?ReturnReceipt {
        if (bytes.len == 0) return null;
        if (bytes.len == 1 and bytes[0] != @backingInt(ReturnStatus.ok)) {
            try ReturnStatus.check(bytes[0]);
        }
        if (bytes.len != encoded_len) return error.InvalidProjectionWire;
        try ReturnStatus.check(bytes[0]);
        const index = std.mem.readInt(u64, bytes[1..9], .little);
        if (index == 0) return error.InvalidProjectionWire;
        return .{ .index = index, .outcome = bytes[9..13].* };
    }

    /// Only a history request exchanges the original fingerprint. A raw
    /// receipt without a fingerprint still occupies its request ID.
    pub fn encodeHistory(self: ReturnReceipt) [history_len]u8 {
        var result: [history_len]u8 = undefined;
        result[0..encoded_len].* = self.encode();
        result[encoded_len] = @intFromBool(self.fingerprint != null);
        result[encoded_len + 1 ..].* = self.fingerprint orelse @splat(0);
        return result;
    }

    pub fn decodeHistory(bytes: []const u8) !?ReturnReceipt {
        if (bytes.len <= 1) return decode(bytes);
        if (bytes.len != history_len) return error.InvalidProjectionWire;
        var receipt = (try decode(bytes[0..encoded_len])) orelse return error.InvalidProjectionWire;
        const digest = bytes[encoded_len + 1 ..][0..32].*;
        receipt.fingerprint = switch (bytes[encoded_len]) {
            0 => if (std.mem.allEqual(u8, &digest, 0)) null else return error.InvalidProjectionWire,
            1 => digest,
            else => return error.InvalidProjectionWire,
        };
        return receipt;
    }
};

pub const SplitPhase = enum(u8) {
    none = 0,
    prepare = 1,
    splitting = 2,
    finalizing = 3,
    rolling_back = 4,
};

pub const SplitTerminalOutcome = enum(u8) {
    finalized = 1,
    rolled_back = 2,
};

pub const ByteRange = @import("antfly_local_sources").storage_byte_range.ByteRange;

pub const SplitState = struct {
    phase: SplitPhase,
    transition_id: u64,
    attempt_epoch: u64,
    split_key: []u8,
    new_shard_id: u64,
    original_range_end: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        freeBytes(alloc, self.split_key);
        freeBytes(alloc, self.original_range_end);
        self.* = undefined;
    }
};

pub const SplitTerminal = struct {
    transition_id: u64,
    attempt_epoch: u64,
    destination_group_id: u64,
    split_key: []u8,
    outcome: SplitTerminalOutcome,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        freeBytes(alloc, self.split_key);
        self.* = undefined;
    }
};

pub const SplitAcknowledgement = struct {
    transition_id: u64,
    attempt_epoch: u64,
    destination_group_id: u64,
    delta_sequence: u64,
};

pub const SplitControlObservation = struct {
    range_missing: bool = false,
    state: ?SplitState = null,
    terminal: ?SplitTerminal = null,
    acknowledgement: ?SplitAcknowledgement = null,
    delta_sequence: u64 = 0,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        if (self.state) |*value| value.deinit(alloc);
        if (self.terminal) |*value| value.deinit(alloc);
        self.* = undefined;
    }
};

pub const SplitHandoffMetadata = struct {
    byte_range: ByteRange,
    split_state: SplitState,
    base_delta_sequence: u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.byte_range.deinit(alloc);
        self.split_state.deinit(alloc);
        self.* = undefined;
    }
};

pub const KeyValue = struct {
    key: []u8,
    value: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        freeBytes(alloc, self.key);
        freeBytes(alloc, self.value);
        self.* = undefined;
    }
};

pub const GroupStatePage = struct {
    entries: []KeyValue,
    exhausted: bool,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        alloc.free(self.entries);
        self.* = undefined;
    }
};

pub const SplitDelta = struct {
    sequence: u64,
    timestamp: u64,
    writes: []KeyValue,
    deletes: [][]u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        for (self.writes) |*write| write.deinit(alloc);
        alloc.free(self.writes);
        for (self.deletes) |key| freeBytes(alloc, key);
        alloc.free(self.deletes);
        self.* = undefined;
    }
};

pub const SplitDeltas = struct {
    items: []SplitDelta,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        for (self.items) |*delta| delta.deinit(alloc);
        alloc.free(self.items);
        self.* = undefined;
    }
};

pub fn encodeSplitControlAlloc(alloc: std.mem.Allocator, observation: anytype) ![]u8 {
    var writer = try Writer.init(alloc, .split_control);
    errdefer writer.deinit();
    var flags: u8 = 0;
    if (observation.state != null) flags |= 1;
    if (observation.terminal != null) flags |= 2;
    if (observation.acknowledgement != null) flags |= 4;
    if (observation.range_missing) flags |= 8;
    try writer.byte(flags);
    try writer.int(u64, observation.delta_sequence);
    if (observation.state) |state| try writeSplitState(&writer, state);
    if (observation.terminal) |terminal| try writeSplitTerminal(&writer, terminal);
    if (observation.acknowledgement) |ack| try writeSplitAcknowledgement(&writer, ack);
    return try writer.finish();
}

pub fn decodeSplitControlAlloc(alloc: std.mem.Allocator, encoded: []const u8) !SplitControlObservation {
    var reader = try Reader.init(encoded, .split_control);
    const flags = try reader.byte();
    if (flags & ~@as(u8, 15) != 0) return error.InvalidProjectionWire;
    var result = SplitControlObservation{ .range_missing = flags & 8 != 0, .delta_sequence = try reader.int(u64) };
    errdefer result.deinit(alloc);
    if (flags & 1 != 0) result.state = try readSplitState(&reader, alloc);
    if (flags & 2 != 0) result.terminal = try readSplitTerminal(&reader, alloc);
    if (flags & 4 != 0) result.acknowledgement = try readSplitAcknowledgement(&reader);
    try reader.finish();
    return result;
}

pub fn encodeHandoffMetadataAlloc(alloc: std.mem.Allocator, handoff: anytype) ![]u8 {
    var writer = try Writer.init(alloc, .handoff_metadata);
    errdefer writer.deinit();
    try writeRange(&writer, handoff.byte_range);
    try writeSplitState(&writer, handoff.split_state);
    try writer.int(u64, handoff.base_delta_sequence);
    return try writer.finish();
}

pub fn decodeHandoffMetadataAlloc(alloc: std.mem.Allocator, encoded: []const u8) !SplitHandoffMetadata {
    var reader = try Reader.init(encoded, .handoff_metadata);
    var byte_range = try readRange(&reader, alloc);
    errdefer byte_range.deinit(alloc);
    var split_state = try readSplitState(&reader, alloc);
    errdefer split_state.deinit(alloc);
    const result = SplitHandoffMetadata{
        .byte_range = byte_range,
        .split_state = split_state,
        .base_delta_sequence = try reader.int(u64),
    };
    try reader.finish();
    return result;
}

pub fn encodeRangeAlloc(alloc: std.mem.Allocator, byte_range: anytype) ![]u8 {
    var writer = try Writer.init(alloc, .byte_range);
    errdefer writer.deinit();
    try writeRange(&writer, byte_range);
    return try writer.finish();
}

pub fn decodeRangeAlloc(alloc: std.mem.Allocator, encoded: []const u8) !ByteRange {
    var reader = try Reader.init(encoded, .byte_range);
    var result = try readRange(&reader, alloc);
    errdefer result.deinit(alloc);
    try reader.finish();
    return result;
}

pub fn encodeGroupStatePageAlloc(alloc: std.mem.Allocator, page: anytype) ![]u8 {
    var writer = try Writer.init(alloc, .group_state_page);
    errdefer writer.deinit();
    try writer.byte(@intFromBool(page.exhausted));
    try writer.count(page.entries.len);
    for (page.entries) |entry| {
        try writer.bytes(entry.key);
        try writer.bytes(entry.value);
    }
    return try writer.finish();
}

pub fn decodeGroupStatePageAlloc(alloc: std.mem.Allocator, encoded: []const u8) !GroupStatePage {
    var reader = try Reader.init(encoded, .group_state_page);
    const exhausted_raw = try reader.byte();
    if (exhausted_raw > 1) return error.InvalidProjectionWire;
    const count = try reader.count();
    const entries = try alloc.alloc(KeyValue, count);
    var initialized: usize = 0;
    errdefer {
        for (entries[0..initialized]) |*entry| entry.deinit(alloc);
        alloc.free(entries);
    }
    while (initialized < entries.len) : (initialized += 1) {
        const key = try reader.bytesAlloc(alloc);
        errdefer freeBytes(alloc, key);
        entries[initialized] = .{
            .key = key,
            .value = try reader.bytesAlloc(alloc),
        };
    }
    try reader.finish();
    return .{ .entries = entries, .exhausted = exhausted_raw != 0 };
}

pub fn encodeSplitDeltasAlloc(alloc: std.mem.Allocator, deltas: anytype) ![]u8 {
    var writer = try Writer.init(alloc, .split_deltas);
    errdefer writer.deinit();
    try writer.count(deltas.len);
    for (deltas) |delta| {
        try writer.int(u64, delta.sequence);
        try writer.int(u64, delta.timestamp);
        try writer.count(delta.writes.len);
        try writer.count(delta.deletes.len);
        for (delta.writes) |write| {
            try writer.bytes(write.key);
            try writer.bytes(write.value);
        }
        for (delta.deletes) |key| try writer.bytes(key);
    }
    return try writer.finish();
}

pub fn decodeSplitDeltasAlloc(alloc: std.mem.Allocator, encoded: []const u8) !SplitDeltas {
    var reader = try Reader.init(encoded, .split_deltas);
    const items = try alloc.alloc(SplitDelta, try reader.count());
    var initialized: usize = 0;
    errdefer {
        for (items[0..initialized]) |*delta| delta.deinit(alloc);
        alloc.free(items);
    }
    while (initialized < items.len) : (initialized += 1) {
        const sequence = try reader.int(u64);
        const timestamp = try reader.int(u64);
        const write_count = try reader.count();
        const delete_count = try reader.count();
        const writes = try alloc.alloc(KeyValue, write_count);
        var writes_initialized: usize = 0;
        errdefer {
            for (writes[0..writes_initialized]) |*write| write.deinit(alloc);
            alloc.free(writes);
        }
        while (writes_initialized < writes.len) : (writes_initialized += 1) {
            const key = try reader.bytesAlloc(alloc);
            errdefer freeBytes(alloc, key);
            writes[writes_initialized] = .{
                .key = key,
                .value = try reader.bytesAlloc(alloc),
            };
        }
        const deletes = try alloc.alloc([]u8, delete_count);
        var deletes_initialized: usize = 0;
        errdefer {
            for (deletes[0..deletes_initialized]) |key| freeBytes(alloc, key);
            alloc.free(deletes);
        }
        while (deletes_initialized < deletes.len) : (deletes_initialized += 1)
            deletes[deletes_initialized] = try reader.bytesAlloc(alloc);
        items[initialized] = .{
            .sequence = sequence,
            .timestamp = timestamp,
            .writes = writes,
            .deletes = deletes,
        };
    }
    try reader.finish();
    return .{ .items = items };
}

fn writeRange(writer: *Writer, byte_range: anytype) !void {
    try writer.bytes(byte_range.start);
    try writer.bytes(byte_range.end);
}

fn readRange(reader: *Reader, alloc: std.mem.Allocator) !ByteRange {
    const start = try reader.bytesAlloc(alloc);
    errdefer freeBytes(alloc, start);
    return .{ .start = start, .end = try reader.bytesAlloc(alloc) };
}

fn writeSplitState(writer: *Writer, state: anytype) !void {
    try writer.byte(@backingInt(state.phase));
    try writer.int(u64, state.transition_id);
    try writer.int(u64, state.attempt_epoch);
    try writer.bytes(state.split_key);
    try writer.int(u64, state.new_shard_id);
    try writer.bytes(state.original_range_end);
}

fn readSplitState(reader: *Reader, alloc: std.mem.Allocator) !SplitState {
    const phase = std.enums.fromInt(SplitPhase, try reader.byte()) orelse return error.InvalidProjectionWire;
    const transition_id = try reader.int(u64);
    const attempt_epoch = try reader.int(u64);
    const split_key = try reader.bytesAlloc(alloc);
    errdefer freeBytes(alloc, split_key);
    const new_shard_id = try reader.int(u64);
    return .{
        .phase = phase,
        .transition_id = transition_id,
        .attempt_epoch = attempt_epoch,
        .split_key = split_key,
        .new_shard_id = new_shard_id,
        .original_range_end = try reader.bytesAlloc(alloc),
    };
}

fn writeSplitTerminal(writer: *Writer, terminal: anytype) !void {
    try writer.int(u64, terminal.transition_id);
    try writer.int(u64, terminal.attempt_epoch);
    try writer.int(u64, terminal.destination_group_id);
    try writer.bytes(terminal.split_key);
    try writer.byte(@backingInt(terminal.outcome));
}

fn readSplitTerminal(reader: *Reader, alloc: std.mem.Allocator) !SplitTerminal {
    const transition_id = try reader.int(u64);
    const attempt_epoch = try reader.int(u64);
    const destination_group_id = try reader.int(u64);
    const split_key = try reader.bytesAlloc(alloc);
    errdefer freeBytes(alloc, split_key);
    const outcome = std.enums.fromInt(SplitTerminalOutcome, try reader.byte()) orelse
        return error.InvalidProjectionWire;
    return .{
        .transition_id = transition_id,
        .attempt_epoch = attempt_epoch,
        .destination_group_id = destination_group_id,
        .split_key = split_key,
        .outcome = outcome,
    };
}

fn writeSplitAcknowledgement(writer: *Writer, acknowledgement: anytype) !void {
    try writer.int(u64, acknowledgement.transition_id);
    try writer.int(u64, acknowledgement.attempt_epoch);
    try writer.int(u64, acknowledgement.destination_group_id);
    try writer.int(u64, acknowledgement.delta_sequence);
}

fn readSplitAcknowledgement(reader: *Reader) !SplitAcknowledgement {
    return .{
        .transition_id = try reader.int(u64),
        .attempt_epoch = try reader.int(u64),
        .destination_group_id = try reader.int(u64),
        .delta_sequence = try reader.int(u64),
    };
}

const Writer = struct {
    alloc: std.mem.Allocator,
    bytes_list: std.ArrayListUnmanaged(u8) = .empty,

    fn init(alloc: std.mem.Allocator, kind: Kind) !Writer {
        var self = Writer{ .alloc = alloc };
        errdefer self.deinit();
        try self.bytes_list.appendSlice(alloc, magic);
        try self.bytes_list.append(alloc, format_version);
        try self.bytes_list.append(alloc, @backingInt(kind));
        return self;
    }

    pub fn deinit(self: *Writer) void {
        self.bytes_list.deinit(self.alloc);
    }

    fn finish(self: *Writer) ![]u8 {
        return try self.bytes_list.toOwnedSlice(self.alloc);
    }

    fn byte(self: *Writer, value: u8) !void {
        try self.bytes_list.append(self.alloc, value);
    }

    fn int(self: *Writer, comptime T: type, value: T) !void {
        var encoded: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &encoded, value, .little);
        try self.bytes_list.appendSlice(self.alloc, &encoded);
    }

    fn count(self: *Writer, value: usize) !void {
        if (value > std.math.maxInt(u32)) return error.ProjectionWireTooLarge;
        try self.int(u32, @intCast(value));
    }

    fn bytes(self: *Writer, value: []const u8) !void {
        try self.count(value.len);
        try self.bytes_list.appendSlice(self.alloc, value);
    }
};

const Reader = struct {
    encoded: []const u8,
    position: usize,

    fn init(encoded: []const u8, expected: Kind) !Reader {
        if (encoded.len < magic.len + 2 or
            !std.mem.eql(u8, encoded[0..magic.len], magic) or
            encoded[magic.len] != format_version or
            encoded[magic.len + 1] != @backingInt(expected))
            return error.InvalidProjectionWire;
        return .{ .encoded = encoded, .position = magic.len + 2 };
    }

    fn finish(self: *Reader) !void {
        if (self.position != self.encoded.len) return error.InvalidProjectionWire;
    }

    fn byte(self: *Reader) !u8 {
        if (self.position >= self.encoded.len) return error.InvalidProjectionWire;
        defer self.position += 1;
        return self.encoded[self.position];
    }

    fn int(self: *Reader, comptime T: type) !T {
        if (@sizeOf(T) > self.encoded.len - self.position) return error.InvalidProjectionWire;
        const value = std.mem.readInt(T, self.encoded[self.position..][0..@sizeOf(T)], .little);
        self.position += @sizeOf(T);
        return value;
    }

    fn count(self: *Reader) !usize {
        return @intCast(try self.int(u32));
    }

    fn borrowedBytes(self: *Reader) ![]const u8 {
        const len = try self.count();
        if (len > self.encoded.len - self.position) return error.InvalidProjectionWire;
        defer self.position += len;
        return self.encoded[self.position..][0..len];
    }

    fn bytesAlloc(self: *Reader, alloc: std.mem.Allocator) ![]u8 {
        return alloc.dupe(u8, try self.borrowedBytes());
    }
};

fn freeBytes(alloc: std.mem.Allocator, value: []u8) void {
    if (value.len > 0) alloc.free(value);
}

test "projection wire requires exactly the approved return commitments for the configured host" {
    const t = std.testing;
    const clear: ReturnVerification = .{ .plan = @splat(3), .expected_receipts = null };
    const managed: ReturnVerification = .{ .plan = clear.plan, .expected_receipts = @as([32]u8, @splat(5)) };
    var buffer: [ReturnVerification.max_len]u8 = undefined;
    try t.expectError(error.UnsupportedRaftReturnHost, clear.encode(true, &buffer));
    try t.expectError(error.UnsupportedRaftReturnHost, managed.encode(false, &buffer));
    const short = try clear.encode(false, &buffer);
    try t.expectEqualDeep(clear, try ReturnVerification.decode(short, false));
    try t.expectError(error.InvalidProjectionWire, ReturnVerification.decode(short, true));
    const full = try managed.encode(true, &buffer);
    try t.expectEqualSlices(u8, &clear.plan, full[0..32]);
    try t.expectEqualSlices(u8, &managed.expected_receipts.?, full[32..64]);
    try t.expectEqualDeep(managed, try ReturnVerification.decode(full, true));
    try t.expectError(error.InvalidProjectionWire, ReturnVerification.decode(full, false));
    try t.expectError(error.InvalidProjectionWire, ReturnVerification.decode(full[0..63], true));
    const trailing = buffer ++ [_]u8{0};
    try t.expectError(error.InvalidProjectionWire, ReturnVerification.decode(&trailing, true));
}

test "return history carries the original identity and result without changing exact match responses" {
    const lookup: ReturnLookup = .{ .plan = @splat(42), .request = 17, .match = .history };
    var encoded = lookup.encode();
    try std.testing.expectEqualDeep(lookup, try ReturnLookup.decode(&encoded));
    encoded[49] = 1;
    try std.testing.expectError(error.InvalidProjectionWire, ReturnLookup.decode(&encoded));
    encoded[48] = 3;
    try std.testing.expectError(error.InvalidProjectionWire, ReturnLookup.decode(&encoded));

    const receipt: ReturnReceipt = .{ .index = 7, .outcome = .{ 4, 3, 2, 1 }, .fingerprint = @as([32]u8, @splat(9)) };
    const history = receipt.encodeHistory();
    try std.testing.expectEqualDeep(receipt, (try ReturnReceipt.decodeHistory(&history)).?);
    var raw = receipt;
    raw.fingerprint = null;
    try std.testing.expectEqualDeep(raw, (try ReturnReceipt.decodeHistory(&raw.encodeHistory())).?);
    try std.testing.expectEqualDeep(raw, (try ReturnReceipt.decode(&receipt.encode())).?);
    try std.testing.expect((try ReturnReceipt.decodeHistory("")) == null);
    try std.testing.expectError(error.ConflictingHandoff, ReturnReceipt.decodeHistory(&.{@backingInt(ReturnStatus.conflicting_handoff)}));
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decodeHistory(&receipt.encode()));
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decode(&history));
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decodeHistory(history[0 .. history.len - 1]));
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decodeHistory(&(history ++ [_]u8{0})));
    var malformed = history;
    malformed[ReturnReceipt.encoded_len] = 0;
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decodeHistory(&malformed));
    malformed[ReturnReceipt.encoded_len] = 2;
    try std.testing.expectError(error.InvalidProjectionWire, ReturnReceipt.decodeHistory(&malformed));
}

test "projection wire round trips bounded pages and deltas" {
    const alloc = std.testing.allocator;
    const page = .{
        .entries = &[_]struct { key: []const u8, value: []const u8 }{
            .{ .key = "a", .value = "one" },
            .{ .key = "b", .value = "two" },
        },
        .exhausted = false,
    };
    const encoded_page = try encodeGroupStatePageAlloc(alloc, page);
    defer alloc.free(encoded_page);
    var decoded_page = try decodeGroupStatePageAlloc(alloc, encoded_page);
    defer decoded_page.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), decoded_page.entries.len);
    try std.testing.expectEqualStrings("two", decoded_page.entries[1].value);
    try std.testing.expect(!decoded_page.exhausted);

    const deltas = &[_]struct {
        sequence: u64,
        timestamp: u64,
        writes: []const struct { key: []const u8, value: []const u8 },
        deletes: []const []const u8,
    }{.{
        .sequence = 8,
        .timestamp = 9,
        .writes = &.{.{ .key = "k", .value = "v" }},
        .deletes = &.{"gone"},
    }};
    const encoded_deltas = try encodeSplitDeltasAlloc(alloc, deltas);
    defer alloc.free(encoded_deltas);
    var decoded_deltas = try decodeSplitDeltasAlloc(alloc, encoded_deltas);
    defer decoded_deltas.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 8), decoded_deltas.items[0].sequence);
    try std.testing.expectEqualStrings("gone", decoded_deltas.items[0].deletes[0]);
}

test "projection wire round trips split control and handoff" {
    const alloc = std.testing.allocator;
    const state = SplitState{
        .phase = SplitPhase.splitting,
        .transition_id = @as(u64, 11),
        .attempt_epoch = @as(u64, 12),
        .split_key = @constCast("m"),
        .new_shard_id = @as(u64, 13),
        .original_range_end = @constCast("z"),
    };
    const observation = .{
        .range_missing = false,
        .state = @as(?SplitState, state),
        .terminal = @as(?SplitTerminal, null),
        .acknowledgement = @as(?SplitAcknowledgement, .{
            .transition_id = 11,
            .attempt_epoch = 12,
            .destination_group_id = 13,
            .delta_sequence = 14,
        }),
        .delta_sequence = @as(u64, 15),
    };
    const encoded = try encodeSplitControlAlloc(alloc, observation);
    defer alloc.free(encoded);
    var decoded = try decodeSplitControlAlloc(alloc, encoded);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(SplitPhase.splitting, decoded.state.?.phase);
    try std.testing.expectEqualStrings("m", decoded.state.?.split_key);
    try std.testing.expectEqual(@as(u64, 14), decoded.acknowledgement.?.delta_sequence);

    const handoff = .{
        .byte_range = .{ .start = @as([]const u8, "a"), .end = @as([]const u8, "z") },
        .split_state = state,
        .base_delta_sequence = @as(u64, 19),
    };
    const encoded_handoff = try encodeHandoffMetadataAlloc(alloc, handoff);
    defer alloc.free(encoded_handoff);
    var decoded_handoff = try decodeHandoffMetadataAlloc(alloc, encoded_handoff);
    defer decoded_handoff.deinit(alloc);
    try std.testing.expectEqualStrings("a", decoded_handoff.byte_range.start);
    try std.testing.expectEqualStrings("z", decoded_handoff.byte_range.end);
    try std.testing.expectEqual(@as(u64, 19), decoded_handoff.base_delta_sequence);
}

test "projection wire rejects truncation and trailing bytes" {
    const alloc = std.testing.allocator;
    const prior: StatementPredecessor = .{
        .current_route = @splat(1),
        .frozen_term = 3,
        .frozen_index = 4,
        .raw_term = 4,
        .raw_index = 6,
        .plan = @splat(2),
        .bounds = @splat(3),
        .copy = @splat(4),
    };
    const cut = try prior.encode(alloc);
    defer alloc.free(cut);
    try std.testing.expectEqualDeep(prior, try StatementPredecessor.decode(cut));
    for (0..cut.len) |size| try std.testing.expectError(error.InvalidProjectionWire, StatementPredecessor.decode(cut[0..size]));
    const longer = try std.mem.concat(alloc, u8, &.{ cut, "x" });
    defer alloc.free(longer);
    try std.testing.expectError(error.InvalidProjectionWire, StatementPredecessor.decode(longer));
    const encoded = try encodeRangeAlloc(alloc, .{ .start = "a", .end = "z" });
    defer alloc.free(encoded);
    try std.testing.expectError(error.InvalidProjectionWire, decodeRangeAlloc(alloc, encoded[0 .. encoded.len - 1]));
    const with_trailing = try std.mem.concat(alloc, u8, &.{ encoded, "x" });
    defer alloc.free(with_trailing);
    try std.testing.expectError(error.InvalidProjectionWire, decodeRangeAlloc(alloc, with_trailing));
}

pub const MergeSourcePhase = enum(u8) {
    accepting = 1,
    finalized = 2,
    rolled_back = 3,
};

/// Durable donor-side range-merge fence. `applied_index` is the exact Raft
/// index of the lifecycle command, and therefore the receiver watermark that
/// must be covered before metadata can retire a finalized donor.
pub const AppliedMergeSourceState = struct {
    transition_id: u64,
    receiver_group_id: u64,
    phase: MergeSourcePhase,
    applied_index: u64,
};
