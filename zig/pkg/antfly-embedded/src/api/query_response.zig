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

//! Owned JSON response passed across table runtime callback boundaries.

const std = @import("std");
const callbacks = @import("../runtime_callback_abi.zig");
const types = @import("../storage/db/types.zig");

fn checkActive(deadline_ns: ?u64, cancellation: ?types.CancellationToken) !void {
    if (cancellation) |token| if (token.isCancelled()) return error.Cancelled;
    const deadline = deadline_ns orelse return;
    if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
}

pub fn checkDeadline(req: *const types.SearchRequest) !void {
    try checkActive(req.execution_deadline_ns, req.cancellation);
}

fn checkGrant(grant: ?types.SearchRequest.DerivedRelease, deadline_ns: ?u64, cancellation: ?types.CancellationToken) !void {
    try checkActive(deadline_ns, cancellation);
    if (grant) |release| {
        try release.revalidate();
        try checkActive(deadline_ns, cancellation);
    }
}

/// A nested read borrows its coordinator's grant synchronously. Never
/// forward the callback as authority to another shard or retain it on a
/// shared reader. Live authorization can itself block past cancellation.
pub fn checkCoordinator(req: *const types.SearchRequest) !void {
    try checkGrant(req.derived_release, req.execution_deadline_ns, req.cancellation);
}

/// A physical owner can outlive the stack frame that admitted a read.
/// Keep the membership, producer audience, privacy fence and budget intact.
/// Only the coordinator invokes the borrowed release callback.
pub fn ownerRequest(input: types.SearchRequest) types.SearchRequest {
    var owner = input;
    owner.derived_release = null;
    return owner;
}

/// Providers may translate or retry an attempt failure. Keep the first
/// rejected admission local to one request, across cache and media callbacks.
pub const ProviderAdmission = struct {
    release: ?types.SearchRequest.DerivedRelease,
    deadline_ns: ?u64 = null,
    cancellation: ?types.CancellationToken = null,
    failure: ?anyerror = null,

    pub fn revalidate(self: *@This()) !void {
        if (self.failure) |err| return err;
        checkGrant(self.release, self.deadline_ns, self.cancellation) catch |err| {
            self.failure = err;
            return err;
        };
    }

    pub fn check(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try self.revalidate();
    }
};

pub fn permissionFailure(failure: anyerror) bool {
    return switch (failure) {
        error.AccessDenied, error.Forbidden, error.Unauthorized, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => true,
        else => false,
    };
}

/// A transient owner failure must not route a revoked request to another
/// replica. Keep a decisive permission failure from the owner unchanged.
pub fn coordinatorFailure(req: *const types.SearchRequest, failure: anyerror) anyerror {
    if (permissionFailure(failure)) return failure;
    checkCoordinator(req) catch |err| return err;
    return failure;
}

pub const QueryResponse = struct {
    /// Internal group-query response header used to carry the storage snapshot
    /// selected by the shard. This stays outside the public query JSON contract.
    pub const identity_read_generation_header = "X-Antfly-Identity-Read-Generation";

    json: []u8,
    /// Present only after synchronous delivery to a caller-owned sink. JSON is
    /// empty in that case; internal/group callers continue receiving owned JSON.
    delivered_bytes: ?usize = null,
    identity_read_generation: ?u64 = null,
    pub fn deinit(self: *QueryResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.json);
        self.* = undefined;
    }
};

/// Borrowed public result. A non-null encoded source replaces `_source` for
/// that hit and carries the same producer-validated public projection as wire
/// delivery. Column/other typed producers retain `_source`. Both forms expire
/// when the synchronous consumer returns; neither grants query authority.
pub const ResultView = struct {
    result: @import("antfly_metadata_openapi").QueryResult,
    encoded_sources: []const ?@import("antfly-json").RawObject = &.{},
};

/// Run exactly once at the handoff to the consumer, after potentially
/// slow hydration, serialization or spill preparation. The producer owns
/// this callback and keeps the read leases alive through the handoff.
pub const DeliveryValidation = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque) anyerror!void,

    pub fn validate(self: @This()) !void {
        try self.check(self.ptr);
    }
};

// Typed rows and graph relations are borrowed by the caller's runtime.
// A wrapper can replace either callback without replacing the wire sink.
fn Consumer(comptime Value: type) type {
    return struct {
        ptr: *anyopaque,
        consume: *const fn (*anyopaque, Value) anyerror!void,
        boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,
        const Self = @This();
        const Abi = callbacks.Boundary(struct { consume: @FieldType(Self, "consume") });

        pub fn deliver(self: Self, value: Value) !void {
            try Abi.call("consume", self.boundary_dispatch, self.consume, .{ self.ptr, value });
        }
    };
}

/// Synchronous delivery: the producer retains query state until the final write
/// returns. start runs only after validation and exact byte counting, allowing
/// transports to reject a response before committing headers. Backpressure and
/// disconnects propagate through write; no background producer outlives a query.
pub const Delivery = struct {
    // Producer validation is local. Authorization belongs to the request
    // owner and can cross back from a separately compiled storage runtime.
    pub const Authorization = types.SearchRequest.DerivedRelease;
    /// Borrowed from the current request. Never retain on a shared reader.
    authorization: ?Authorization = null,
    prefer_retained_snapshot: bool = false,
    ptr: *anyopaque,
    /// Optional in-process consumer of the same admitted public result. The
    /// borrow ends when consume returns; retain only caller-owned copies.
    typed_result: ?Consumer(ResultView) = null,
    /// Internal synchronous graph relation handoff. This preserves native
    /// per-binding depth/distance without expanding the public graph schema.
    /// The receiver must copy values before returning; the graph snapshot and
    /// authorization lease remain owned by the producer throughout the call.
    native_graph_result: ?Consumer([]const types.GraphSearchResult) = null,
    boundary_dispatch: Abi.Dispatch = local_dispatch,
    start_fn: *const fn (*anyopaque, usize) anyerror!void,
    write_fn: *const fn (*anyopaque, []const u8) anyerror!void,
    max_bytes: usize = std.math.maxInt(usize),
    preparation_bytes: usize = 4 * 1024 * 1024,
    spill_io: ?std.Io = null,
    /// Public transport owns the result until completion. Once spooled, source
    /// leases can be released eagerly; reusable/internal callers leave false.
    consume_columns: bool = false,
    /// Synchronous bounded preparation while the producer's snapshot is leased.
    /// Only consumed/spooled delivery invokes this; reusable results stay eager.
    hydrator: ?struct {
        ptr: *anyopaque,
        load: *const fn (*anyopaque, std.mem.Allocator, []@import("../storage/db/types.zig").SearchHit) anyerror!void,
        release: *const fn (*anyopaque, []@import("../storage/db/types.zig").SearchHit) void,
    } = null,
    const Abi = callbacks.Boundary(struct {
        start: @FieldType(Delivery, "start_fn"),
        write: @FieldType(Delivery, "write_fn"),
    });
    pub const local_dispatch = Abi.local_dispatch;

    pub fn start(self: Delivery, size: usize) !void {
        try Abi.call("start", self.boundary_dispatch, self.start_fn, .{ self.ptr, size });
    }

    pub fn write(self: Delivery, bytes: []const u8) !void {
        try Abi.call("write", self.boundary_dispatch, self.write_fn, .{ self.ptr, bytes });
    }

    /// Public typed rows do not attest graph enumeration or retained query
    /// continuation. A native graph consumer instead receives the complete
    /// engine relation and validates truncation before publishing SQL rows.
    pub fn forQuery(requested: ?Delivery, has_retained_cut: bool, has_graph: bool) ?Delivery {
        const sink = requested orelse return null;
        if (has_graph and sink.native_graph_result != null) return sink;
        if (has_retained_cut or has_graph) return null;
        return sink;
    }

    pub const Writer = struct {
        sink: Delivery,
        /// Local request controls only. The read owner and the coordinator
        /// validate the prepared result once before headers are committed.
        progress: ?DeliveryValidation = null,
        buffer: [16 * 1024]u8 = undefined,
        writer: std.Io.Writer = undefined,
        failure: ?anyerror = null,
        pub fn init(self: *@This(), sink: Delivery) void {
            self.sink = sink;
            self.writer = .{ .vtable = &.{ .drain = drain }, .buffer = &self.buffer };
        }
        fn send(self: *@This(), bytes: []const u8) std.Io.Writer.Error!void {
            if (bytes.len == 0) return;
            // A single drain may make several blocking writes, even when
            // it was entered from one already-checked plan segment.
            if (self.progress) |guard| guard.validate() catch |err| {
                self.failure = err;
                return error.WriteFailed;
            };
            self.sink.write(bytes) catch |err| {
                self.failure = err;
                return error.WriteFailed;
            };
        }
        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("writer", w));
            try self.send(w.buffered());
            w.end = 0;
            var count: usize = 0;
            for (data[0 .. data.len - 1]) |bytes| {
                try self.send(bytes);
                count += bytes.len;
            }
            const pattern = data[data.len - 1];
            for (0..splat) |_| try self.send(pattern);
            return count + pattern.len * splat;
        }
    };
};
