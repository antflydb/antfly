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

//! Transport-neutral contracts shared by API-kernel operations.
//!
//! Nothing in this module depends on httpx or on the legacy HTTP request and
//! response types. HTTP, internal callers, and future compiled-boundary
//! adapters may all construct these values without manufacturing a wire
//! request.

const std = @import("std");
const platform_time = @import("antfly_platform").time;

pub const GroupWorkToken = @import("../common/group_work.zig").Token;

pub const ApiError = error{
    Canceled,
    DeadlineExceeded,
    Unauthorized,
    Forbidden,
    NotFound,
    InvalidArgument,
    Conflict,
    Unsupported,
    CapacityExhausted,
    Unavailable,
    Internal,
};

/// Borrowed cancellation source. The owner must keep `ptr` alive for the
/// complete operation call. A callback keeps the kernel independent of the
/// transport's concrete cancellation representation.
pub const CancellationToken = @import("antfly_cancellation").CancellationToken;

/// Authenticated identity projected into an operation. Permissions stay in
/// the authorization policy layer; operations receive only the identity they
/// need for ownership, auditing, and row-policy semantics.
pub const Principal = struct {
    kind: Kind,
    subject: []const u8,

    pub const Kind = enum {
        user,
        service,
        internal,
    };
};

/// An admission permit remains owned by the ingress adapter. The request
/// context borrows it so downstream code can preserve the reservation across
/// nested operations without releasing it accidentally.
pub const AdmissionReservation = struct {
    ptr: *anyopaque,
    release_fn: *const fn (*anyopaque) void,
    released: bool = false,

    pub fn release(self: *AdmissionReservation) void {
        if (self.released) return;
        self.released = true;
        self.release_fn(self.ptr);
    }
};

/// Bounded, request-owned diagnostic context. Operations may populate this
/// while unwinding an error so ingress adapters can return actionable details
/// without thread-local state or heap allocation.
pub const GraphMetricRejectionDiagnostic = struct {
    graph_index_name: [256]u8 = undefined,
    graph_index_name_len: u16 = 0,
    metric_name: [128]u8 = undefined,
    metric_name_len: u8 = 0,
    materializer_fingerprint: u64 = 0,

    pub fn graphIndexName(self: *const GraphMetricRejectionDiagnostic) []const u8 {
        return self.graph_index_name[0..self.graph_index_name_len];
    }

    pub fn metricName(self: *const GraphMetricRejectionDiagnostic) []const u8 {
        return self.metric_name[0..self.metric_name_len];
    }
};

pub fn remainingRetryAfterSeconds(retry_not_before_ns: u64) ?u32 {
    const remaining = retry_not_before_ns -| platform_time.monotonicNs();
    if (remaining == 0) return null;
    return @intCast(@min(std.math.maxInt(u32), (remaining +| (std.time.ns_per_s - 1)) / std.time.ns_per_s));
}

pub const RequestDiagnostics = struct {
    query_embedding_retry_not_before_ns: u64 = 0,
    query_started_ns: ?u64 = null,
    query_deadline_ns: ?u64 = null,
    request_id: []const u8 = "",

    query_principal: ?Principal = null,
    graph_metric_rejection: ?GraphMetricRejectionDiagnostic = null,

    pub fn recordGraphMetricRejection(
        self: *RequestDiagnostics,
        graph_index_name: []const u8,
        metric_name: []const u8,
        materializer_fingerprint: u64,
    ) void {
        var diagnostic = GraphMetricRejectionDiagnostic{
            .materializer_fingerprint = materializer_fingerprint,
        };
        const graph_len = @min(graph_index_name.len, diagnostic.graph_index_name.len);
        @memcpy(diagnostic.graph_index_name[0..graph_len], graph_index_name[0..graph_len]);
        diagnostic.graph_index_name_len = @intCast(graph_len);
        const metric_len = @min(metric_name.len, diagnostic.metric_name.len);
        @memcpy(diagnostic.metric_name[0..metric_len], metric_name[0..metric_len]);
        diagnostic.metric_name_len = @intCast(metric_len);
        self.graph_metric_rejection = diagnostic;
    }
};

pub const RowPolicyIntegrityRead = struct {
    pub const Proof = struct { token: []const u8, database: []const u8 };
    ptr: *anyopaque,
    authorize: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!?Proof,
};

pub const SQLCompletionOwner = struct {
    id: u64,
    schema_version: u32,
    kind: enum { table, fk_initial, fk_generation, restore } = .table,
    publication_id: ?[16]u8 = null,
};

/// A public batch retry is bound to the selected shard and the authenticated
/// credential. The HTTP adapter derives the opaque ID before dispatch.
pub const ShardWriteIdentity = struct {
    group: u64,
    id: u128,
    windowed_incarnation: ?[32]u8 = null,
    /// Trusted ingress can restrict a request to a prior terminal outcome.
    /// Never forwarded or encoded as part of a replicated mutation.
    receipt_only: bool = false,
};

/// Borrowed by one synchronous public batch. Both the coordinator and the
/// response encoder can run on different workers or in separate runtimes.
pub const BatchFailure = struct {
    error_name: ?[]const u8 = null,
    transaction_id: ?[32]u8 = null,
};

pub const CatalogTiming = @import("catalog_timing.zig");

/// The owner calls notify once on the calling thread after pinning its
/// transaction. If admission fails before the pin the caller keeps its fence.
/// This capability is process-local and cannot be supplied in catalog JSON.
pub const CatalogCapture = struct {
    ctx: ?*anyopaque = null,
    notify: ?*const fn (?*anyopaque) callconv(.c) void = null,

    pub fn beforePin(self: CatalogCapture, context: RequestContext) RequestContext {
        var admitted = context;
        // An active callback can re-enter the metadata service. Only deadlines
        // are safe until the caller releases its fence.
        if (self.notify != null) admitted.cancellation = .none;
        return admitted;
    }
};

pub const RequestContext = struct {
    pub fn noteBatchFailure(self: RequestContext, err: anyerror) void {
        if (self.batch_failure) |failure| failure.error_name = @errorName(err);
    }

    pub fn checkCatalogIncarnation(self: RequestContext, epoch: ?@import("../system_catalog/relation_reconciliation.zig").Epoch) !void {
        const expected = self.bound_catalog_incarnation orelse return;
        if (epoch == null or !std.mem.eql(u8, &expected, &epoch.?.incarnation)) return error.CatalogGenerationChanged;
    }

    pub fn expectedMetadataIncarnation(self: RequestContext) ?[32]u8 {
        return std.fmt.bytesToHex(self.bound_catalog_incarnation orelse return null, .lower);
    }

    pub fn checkMetadataIncarnation(self: RequestContext, actual: ?[32]u8) !void {
        const expected = self.expectedMetadataIncarnation() orelse return;
        if (actual == null or !std.mem.eql(u8, &expected, &actual.?)) return error.CatalogGenerationChanged;
    }

    pub fn markSQLSubmission(self: RequestContext) void {
        if (self.sql_completion_submission) |observed| observed.* = true;
    }
    /// Local correlation only. No request pointers or client-supplied IDs.
    write_trace_id: u128 = 0,
    /// Optional, borrowed only by the synchronous root catalog read.
    catalog_timing: ?*CatalogTiming = null,
    /// Incarnation attested when a pgwire portal bound its physical targets.
    /// PUT enrichment with If-None-Match: * must not update a prior declaration.
    create_artifact_only: bool = false,
    model_catalog_guard: ?[32]u8 = null,
    bound_catalog_incarnation: ?[16]u8 = null,
    batch_identity: ?ShardWriteIdentity = null,
    /// Owned by the authenticated forwarding handler until synchronous
    /// delivery returns. Never a user-provided or persisted authority.
    batch_submission: ?*@import("../storage/db/types.zig").mutation_admission.Submission = null,
    batch_failure: ?*BatchFailure = null,

    /// Borrowed native admission observer; never decoded from request JSON.
    /// Set only at the first possible durable submission (or existing job).
    sql_completion_submission: ?*bool = null,
    /// Borrowed by the catalog owner. Only an observed, applied comparison
    /// with no mutation may set this, never a failed proposal or receipt read.
    catalog_compare_rejected: ?*bool = null,
    /// Optional capability from the same authoritative prepared snapshot.
    sql_scope_supersession_ready: ?*bool = null,
    /// Output for one sequence snapshot. Only elides redundant decoder
    /// preparation. The mutation still verifies current membership.
    sql_sequence_decoder_ready: ?*bool = null,
    /// Background artifact producers cannot turn a declarer's decrypt
    /// privilege into reusable plaintext. Set by trusted execution ingress.
    forbid_managed_field_decryption: bool = false,
    /// Borrowed native ingress capability. The coordinator must reserve an
    /// owner proof before sealing a mutation; never deserialize this from SQL.
    sql_completion: ?struct {
        ptr: *anyopaque,
        prepare_transaction: *const fn (*anyopaque, [16]u8) anyerror!void,
        prepare_metadata: ?*const fn (*anyopaque, SQLCompletionOwner) anyerror!void = null,
        reject_metadata: ?*const fn (*anyopaque, SQLCompletionOwner) anyerror!void = null,
    } = null,
    /// Borrowed socket-bound SELinux signer. Never forwarded or decoded.
    sql_selinux_ingress: ?@import("../system_catalog/security_labels.zig").KernelRelabel.Ingress = null,
    /// Captured by the durable SQL command owner. Catalog adapters bind this
    /// into their existing mutation identities before any forwarding.
    sql_command_fence: ?*const @import("../storage/pessimistic_lock/authority.zig").CommandFence = null,
    /// Session identity captured from the authenticated durable connection
    /// under its command lease. Never parsed from public request JSON or
    /// borrowed from a cached table owner. Native host epochs are per table.
    sql_relation_owner: ?@import("../common/relation_persistence.zig").Owner = null,
    /// Captured by the restore scheduler before it starts an attempt. Native
    /// callers turn it into a typed catalog mutation at the boundary.
    restore_work: ?GroupWorkToken = null,
    /// Process-local body-bound signer for native range activation. Never decoded.
    sql_relation_owner_minter: ?@import("../common/relation_owner_authority.zig").Minter = null,
    /// Borrowed preparation broker; never serialized or invoked by Raft apply.
    column_sequences: ?@import("../system_catalog/column_sequences.zig").Provider = null,
    /// Live trigger coordinator; never accepted from public or replicated JSON.
    table_triggers: ?@import("../sql/trigger_provider.zig").Provider = null,
    /// Captured by the authenticated SQL transaction owner, never decoded
    /// from public request JSON. Shared by normalization and FK cascades.
    sql_transaction_micros: ?i64 = null,
    /// Private coordinator capability; never serialized or accepted publicly.
    row_policy_integrity_read: ?RowPolicyIntegrityRead = null,
    /// Native service admission only; never reconstructed from user input.
    native_service: ?@import("../common/service_ownership.zig").Owner = null,
    /// Granted only after administrator authentication by a trusted native
    /// ingress. Metadata HTTP never reconstructs this from request JSON.
    setting_admin: bool = false,
    /// Exact authenticated SQL credential principal; distinct from username
    /// for API keys and derived only by trusted API/pgwire ingress.
    setting_read_principal: ?[]const u8 = null,
    /// Granted only by the authenticated internal metadata transport after
    /// verifying a body-bound policy-install read grant. Never infer it from
    /// a serialized catalog request or forwarded user identity.
    row_policy_install_authority: bool = false,
    /// Internal body-bound authorization for fenced FK schema publication.
    /// Never accepted from public SQL or a client-provided catalog payload.
    fk_generation_publication_authority: bool = false,
    /// Granted by authenticated, body-bound internal index-owner reads only.
    /// Never reconstructed from a public SQL or serialized request payload.
    index_publication_authority: bool = false,
    /// Body-bound internal schema-validation owner reads. Never derived from
    /// setting administrator/index-owner grants or serialized request fields.
    schema_validation_authority: bool = false,
    /// Set only by the administrator-authorized relational recovery routes.
    relational_recovery: enum { none, repair, retry, retire } = .none,
    relational_retirement_target: ?[]const u8 = null,
    relational_retirement_drop: bool = false,
    /// Borrowed authority for a locally scheduled shard retirement step.
    /// Receivers never reconstruct this from an HTTP request.
    retirement_work_token: ?[]const u8 = null,
    /// Local catalog coordinator authority. The HTTP transport never creates it.
    metadata_work: ?GroupWorkToken = null,
    cancellation: CancellationToken = .none,
    /// Absolute monotonic deadline. This deliberately does not use a wall
    /// clock or a transport timeout duration.
    deadline_ns: ?u64 = null,
    deadline_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    /// Execution capability for bounded request fanout. Independent of the
    /// deadline clock: native-monotonic HTTP budgets can still schedule Io.
    fanout_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    /// Borrowed request identity used for correlation. An empty value means
    /// the caller did not supply one; adapters may generate one in middleware.
    request_id: []const u8 = "",
    query_started_ns: ?u64 = null,
    principal: ?Principal = null,
    /// Request-lifetime capability for writes discovered after initial route
    /// admission (for example FK cascades). Adapters retain the admitted
    /// credential scopes; a username alone cannot reconstruct API-key rights.
    table_write_authorization: ?TableWriteAuthorization = null,
    /// Admitted credential scopes for source tables discovered by read fanout.
    /// Authorize public logical names after catalog reverse binding.
    table_read_authorization: ?TableReadAuthorization = null,
    /// Borrowed authenticated ingress credential, never serialized or
    /// reconstructed from `principal`. Only ApiHttpServer may interpret this
    /// opaque capability when minting a table-scoped RLS write proof.
    row_policy_credential: ?*const anyopaque = null,
    /// Trusted synchronous policy signer. The provider handles only its
    /// admitted physical table identities and cannot cross serialization.
    row_policy_proof_provider: ?RowPolicyProofProvider = null,
    admission: ?*AdmissionReservation = null,
    /// Borrowed for the duration of the operation. This is deliberately
    /// request-scoped: std.Io tasks may resume on a different worker thread.
    /// Owned by the synchronous public batch adapter. Only the coordinator
    /// writes this receipt. Background decisions never retain the context.
    batch_decision: ?*?@import("../storage/db/types.zig").StatementMinimum = null,

    diagnostics: ?*RequestDiagnostics = null,
    /// Durable hash of an externally sourced table definition that was
    /// authorized before asynchronous restore admission.
    destination_authorization_fingerprint: []const u8 = "",
    /// Credential identity that authorized durable background destinations.
    /// Workers re-resolve this principal against the live user/key store.
    destination_authorization_principal: []const u8 = "",
    /// Borrowed, authenticated internal route capability. HTTP adapters keep
    /// the encoded form borrowed and transport-neutral operations decode it
    /// only when a group-local read is actually dispatched.
    catalog_route_fence_json: []const u8 = "",
    /// Set by the authenticated routed Raft ingress for DAG commit receipts.
    internal_dag_source_resolution: bool = false,

    pub fn ensureActive(self: RequestContext) ApiError!void {
        // This is a fallible operation checkpoint, not a transport probe.
        // Preserve scoped expiry rather than collapsing it into a client
        // disconnect through isCancelled(). Unknown fence failures still abort.
        self.cancellation.check() catch |err| return switch (err) {
            error.DeadlineExceeded => error.DeadlineExceeded,
            else => error.Canceled,
        };
        try self.ensureDeadlineActive();
    }

    /// Nonblocking transport probe. Keep explicit parent probes separate from
    /// fallible checkpoints, which can renew leases or use task-local I/O.
    pub fn isCancellationRequested(self: RequestContext) bool {
        // isCancelled() otherwise falls back to the owner's check_fn.
        if (self.cancellation.is_cancelled_fn != null and self.cancellation.isCancelled()) return true;
        self.ensureDeadlineActive() catch return true;
        return false;
    }

    /// Borrow this context for a synchronous call that accepts only a
    /// cancellation token. Preserve any caller-supplied checkpoint error.
    pub fn deadlineCancellation(self: *const RequestContext) CancellationToken {
        if (self.deadline_ns == null) return self.cancellation;
        return .{
            .ptr = self,
            .is_cancelled_fn = struct {
                fn probe(raw: *const anyopaque) bool {
                    const context: *const RequestContext = @ptrCast(@alignCast(raw));
                    return context.isCancellationRequested();
                }
            }.probe,
            .check_fn = struct {
                fn check(raw: *const anyopaque) !void {
                    const context: *const RequestContext = @ptrCast(@alignCast(raw));
                    try context.cancellation.check();
                    try context.ensureDeadlineActive();
                }
            }.check,
        };
    }

    fn deadlineNowNs(self: RequestContext) ApiError!u64 {
        const borrow = self.deadline_io orelse return platform_time.monotonicNs();
        var receiver = borrow.receive() catch return error.Internal;
        return @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds));
    }

    /// Check time without calling a fallible cancellation callback.
    pub fn ensureDeadlineActive(self: RequestContext) ApiError!void {
        if (self.deadline_ns) |deadline| {
            if (try self.deadlineNowNs() >= deadline) return error.DeadlineExceeded;
        }
    }

    /// Remaining request budget for transports with relative millisecond timeouts.
    /// Round up so a live sub-millisecond budget never becomes an unbounded zero.
    pub fn remainingTimeoutMs(self: RequestContext) !?u32 {
        // A relative timeout needs no conversion to a different epoch.
        // In particular, host scheduling cannot spend a borrowed IO budget.
        try self.ensureActive();
        const deadline = self.deadline_ns orelse return null;
        const now = try self.deadlineNowNs();
        if (now >= deadline) return error.DeadlineExceeded;
        const millis = std.math.divCeil(u64, deadline - now, std.time.ns_per_ms) catch unreachable;
        return @intCast(@min(millis, std.math.maxInt(u32)));
    }

    /// Preserve remaining time when entering native owners or HTTP timeout
    /// APIs, whose absolute clock is platform monotonic rather than Io awake.
    pub fn platformDeadline(self: RequestContext) !RequestContext {
        try self.ensureActive();
        const borrow = self.deadline_io orelse return self;
        // A consumer can supply its own platform cutoff for an unbounded
        // request. Do not leave a borrowed epoch attached to that cutoff.
        var normalized = self;
        normalized.deadline_io = null;
        const deadline = self.deadline_ns orelse return normalized;
        const platform_now = platform_time.monotonicNs();
        var receiver = try borrow.receive();
        const source_now: u64 = @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds));
        if (source_now >= deadline) return error.DeadlineExceeded;
        normalized.deadline_ns = platform_now +| (deadline - source_now);
        return normalized;
    }
};

pub const RowPolicyProofProvider = struct {
    /// A durable request must replay authorization at the exact instant
    /// used to sign it, even if the wall clock moves before submission.
    pub const Admission = struct {
        proof: []u8,
        admitted_at_seconds: i64,

        pub fn bytes(value: ?Admission) ?[]u8 {
            return if (value) |signed| signed.proof else null;
        }
    };
    pub const Result = union(enum) { unhandled, handled: ?Admission };
    ptr: *const anyopaque,
    sign: *const fn (*const anyopaque, std.mem.Allocator, u64, []const u8, []const u8, ?u32, @import("../usermgr/row_policy_authority.zig").Purpose) anyerror!Result,
};

pub const TableReadAuthorization = TableWriteAuthorization;

pub const TableWriteAuthorization = struct {
    ptr: *const anyopaque,
    allows: *const fn (*const anyopaque, []const u8) bool,
};

/// A synchronous sink applies backpressure by not returning from `writeAll`
/// until the bytes have been accepted or the operation has failed. The sink
/// is transport-owned and borrowed for the duration of `produce`.
pub const StreamSink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        write_all: *const fn (*anyopaque, []const u8) anyerror!void,
        flush: *const fn (*anyopaque) anyerror!void,
        close: *const fn (*anyopaque) anyerror!void,
    };

    pub fn writeAll(self: StreamSink, bytes: []const u8) !void {
        try self.vtable.write_all(self.ptr, bytes);
    }

    pub fn flush(self: StreamSink) !void {
        try self.vtable.flush(self.ptr);
    }

    pub fn close(self: StreamSink) !void {
        try self.vtable.close(self.ptr);
    }
};

pub const StreamProducer = struct {
    ptr: *anyopaque,
    produce_fn: *const fn (*anyopaque, RequestContext, StreamSink) anyerror!void,

    pub fn produce(self: StreamProducer, request: RequestContext, sink: StreamSink) !void {
        try request.ensureActive();
        try self.produce_fn(self.ptr, request, sink);
    }
};

pub const JsonResult = struct {
    bytes: []const u8,
};

pub const BytesResult = struct {
    bytes: []const u8,
    content_type: []const u8 = "application/octet-stream",
};

pub const StatusResult = struct {
    status: u16 = 204,
};

pub const OperationResult = union(enum) {
    json: JsonResult,
    bytes: BytesResult,
    stream: StreamProducer,
    empty: StatusResult,
};

test "request context observes cancellation before deadline" {
    var signal = std.atomic.Value(bool).init(true);
    const request = RequestContext{
        .cancellation = CancellationToken.fromAtomic(&signal),
        .deadline_ns = 0,
    };
    try std.testing.expectError(error.Canceled, request.ensureActive());
}

test "request context observes cancellation before deadline without renewing leases in probes" {
    const Owner = struct {
        checks: usize = 0,
        lost: bool = false,
        disconnected: bool = false,

        fn renew(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            if (self.lost) return error.Forbidden;
        }

        fn probe(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.disconnected;
        }
    };
    const t = std.testing;
    var owner = Owner{};
    const parent = RequestContext{ .cancellation = .{ .ptr = &owner, .check_fn = Owner.renew } };
    try t.expect(!parent.isCancellationRequested());
    var bounded = parent;
    bounded.deadline_ns = std.math.maxInt(u64);
    const transport = bounded.deadlineCancellation();
    try t.expect(!transport.isCancelled());
    try t.expectEqual(@as(usize, 0), owner.checks);

    try bounded.ensureActive();
    owner.lost = true;
    try t.expect(!transport.isCancelled());
    try t.expectEqual(@as(usize, 1), owner.checks);
    try t.expectError(error.Forbidden, transport.check());
    try t.expectError(error.Canceled, bounded.ensureActive());
    try t.expectEqual(@as(usize, 3), owner.checks);

    owner.lost = false;
    var expired = parent;
    expired.deadline_ns = 0;
    try t.expect(expired.deadlineCancellation().isCancelled());
    try t.expectEqual(@as(usize, 3), owner.checks);
    try t.expectError(error.DeadlineExceeded, expired.deadlineCancellation().check());

    var connected = bounded;
    connected.cancellation.is_cancelled_fn = Owner.probe;
    const live = connected.deadlineCancellation();
    try t.expect(!live.isCancelled());
    owner.disconnected = true;
    try t.expect(live.isCancelled());
    try t.expectEqual(@as(usize, 4), owner.checks);
}

test "admission reservation releases exactly once" {
    const Counter = struct {
        count: usize = 0,

        fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
        }
    };
    var counter = Counter{};
    var reservation = AdmissionReservation{
        .ptr = &counter,
        .release_fn = Counter.release,
    };
    reservation.release();
    reservation.release();
    try std.testing.expectEqual(@as(usize, 1), counter.count);
}

test "serverless request diagnostics remain isolated across interleaved operations" {
    var first = RequestDiagnostics{};
    var second = RequestDiagnostics{};

    first.recordGraphMetricRejection("graph-a", "pagerank", 11);
    second.recordGraphMetricRejection("graph-b", "degree", 22);

    const first_rejection = first.graph_metric_rejection.?;
    const second_rejection = second.graph_metric_rejection.?;
    try std.testing.expectEqualStrings("graph-a", first_rejection.graphIndexName());
    try std.testing.expectEqualStrings("pagerank", first_rejection.metricName());
    try std.testing.expectEqual(@as(u64, 11), first_rejection.materializer_fingerprint);
    try std.testing.expectEqualStrings("graph-b", second_rejection.graphIndexName());
    try std.testing.expectEqualStrings("degree", second_rejection.metricName());
    try std.testing.expectEqual(@as(u64, 22), second_rejection.materializer_fingerprint);
}

pub const requireNativeServiceAccess = @import("../common/service_ownership.zig").requireAccess;
