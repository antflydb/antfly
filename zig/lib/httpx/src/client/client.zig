// Copyright 2026 Antfly, Inc.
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

//! HTTP Client Implementation for httpx.zig
//!
//! HTTP/1.1 and HTTP/2 client over TCP with optional TLS (HTTPS).
//!
//! ## HTTP/2 Support
//!
//! Set `http2_enabled` or `force_http2` in `ClientConfig`. The client uses
//! "prior knowledge" mode (RFC 7540 §3.4), sending the h2 connection preface
//! directly. ALPN negotiation is not available (Zig stdlib limitation).
//!
//! One h2 connection is maintained per host:port in `h2_conns`. When the Io
//! backend supports fibers, a background receive-loop fiber pumps frames
//! continuously, enabling true stream multiplexing — multiple request fibers
//! can share the connection, with writes serialized via `write_mutex` and
//! per-stream completion signaled via `Io.Event`. Without fiber support,
//! frames are pumped inline (one request at a time).

const std = @import("std");
const array_list_writer_mod = @import("../util/array_list_writer.zig");
const arrayListWriter = array_list_writer_mod.arrayListWriter;
const serializeToSlice = array_list_writer_mod.serializeToSlice;
const mem = std.mem;
const Allocator = mem.Allocator;
const Io = std.Io;
const HostName = Io.net.HostName;

const types = @import("../core/types.zig");
const meta = @import("../core/meta.zig");
const Headers = @import("../core/headers.zig").Headers;
const HeaderName = @import("../core/headers.zig").HeaderName;
const Uri = @import("../core/uri.zig").Uri;
const Request = @import("../core/request.zig").Request;
const Response = @import("../core/response.zig").Response;
const AttemptObserver = @import("../core/attempt_observer.zig").AttemptObserver;
const Status = @import("../core/status.zig").Status;
const socket_mod = @import("../net/socket.zig");
const Socket = socket_mod.Socket;
const Address = socket_mod.Address;
const AddressFilter = socket_mod.AddressFilter;
const resolveAddress = socket_mod.resolveAddress;
const resolveAddressFiltered = socket_mod.resolveAddressFiltered;
const SocketIoReader = socket_mod.SocketIoReader;
const SocketIoWriter = socket_mod.SocketIoWriter;
const SliceIoReader = socket_mod.SliceIoReader;
const PrefixedReader = socket_mod.PrefixedReader;
const ContentLengthReader = socket_mod.ContentLengthReader;
const ChunkedBodyReader = socket_mod.ChunkedBodyReader;
const IoReaderHelpers = socket_mod.IoReaderHelpers;
const Parser = @import("../protocol/parser.zig").Parser;
const TlsConfig = @import("../tls/tls.zig").TlsConfig;
const TlsSession = @import("../tls/tls.zig").TlsSession;
const ConnectionPool = @import("pool.zig").ConnectionPool;
const TlsPool = @import("pool.zig").TlsPool;
const TlsConnection = @import("pool.zig").TlsConnection;
const common = @import("../util/common.zig");
const flate = std.compress.flate;
const h2_mod = @import("../protocol/h2_connection.zig");
const H2Connection = h2_mod.H2Connection;
const hpack = @import("../protocol/hpack.zig");
const Stream = @import("../protocol/stream.zig").Stream;

const H1ReadResult = struct {
    response: Response,
    reusable: bool,
};

/// A persistent HTTP/1 connection is reusable only when both the connection
/// semantics and the response framing permit another message on the socket.
/// Close-delimited bodies consume EOF as their terminator, so they can never
/// be returned to the pool even if the headers otherwise request keep-alive.
fn parsedResponseReusable(parser: *const Parser, req_method: types.Method) bool {
    const code = parser.status_code orelse return false;
    const has_no_body = req_method == .HEAD or
        (code >= 100 and code < 200) or code == 204 or code == 304;
    const self_delimited = has_no_body or parser.chunked or parser.content_length != null;
    return self_delimited and parser.headers.isKeepAlive(parser.version);
}

/// Shared admission for HTTP/1 clients using a dedicated bounded transport
/// executor. Reserve the complete request task graph before submitting any
/// watchdog or network work. Queueing does not occupy that executor's workers.
/// The owner must drain every client before destroying this value or its I/O.
pub const RequestLimit = extern struct {
    capacity: u32,
    active: u32 = 0,
    max_bytes: u64 = 0,
    active_bytes: u64 = 0,
    demand_waiters: u32 = 0,
    lock_word: u32 = 0,

    fn lock(self: *RequestLimit) void {
        while (@cmpxchgWeak(u32, &self.lock_word, 0, 1, .acquire, .monotonic) != null) std.atomic.spinLoopHint();
    }
    fn unlock(self: *RequestLimit) void {
        @atomicStore(u32, &self.lock_word, 0, .release);
    }
    fn charge(self: *const RequestLimit, bytes: u64) u64 {
        // A required oversized transfer runs alone under its caller's response
        // limit. Ordinary transfers share the bounded in-flight allowance.
        return if (self.max_bytes == 0) 0 else @min(bytes, self.max_bytes);
    }
    fn acquire(self: *RequestLimit, io: Io, deadline_ms: ?i64, cancellation: ?CancellationToken) !void {
        return self.acquireBudget(io, deadline_ms, cancellation, 0, false);
    }
    fn acquireBudget(self: *RequestLimit, io: Io, deadline_ms: ?i64, cancellation: ?CancellationToken, bytes: u64, speculative: bool) !void {
        return self.acquireBudgetWaiting(io, deadline_ms, cancellation, bytes, speculative, false);
    }
    fn acquireBudgetWaiting(self: *RequestLimit, io: Io, deadline_ms: ?i64, cancellation: ?CancellationToken, bytes: u64, speculative: bool, wait_for_speculation: bool) !void {
        if (!speculative) _ = @atomicRmw(u32, &self.demand_waiters, .Add, 1, .acq_rel);
        defer if (!speculative) {
            _ = @atomicRmw(u32, &self.demand_waiters, .Sub, 1, .acq_rel);
        };
        while (true) {
            try io.checkCancel();
            if (cancellation) |token| if (token.isCancelled()) return error.Cancelled;
            try ensureRequestDeadline(io, deadline_ms);
            self.lock();
            const slots = if (speculative) self.capacity -| 2 else self.capacity;
            const blocked = speculative and @atomicLoad(u32, &self.demand_waiters, .acquire) != 0;
            const charged = self.charge(bytes);
            if (!blocked and self.active < slots and (self.max_bytes == 0 or charged <= self.max_bytes -| self.active_bytes)) {
                _ = @atomicRmw(u32, &self.active, .Add, 1, .acq_rel);
                self.active_bytes += charged;
                self.unlock();
                return;
            }
            self.unlock();
            if ((speculative and (!wait_for_speculation or self.capacity <= 2)) or self.capacity == 0) return error.ConcurrencyUnavailable;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
    }
    fn release(self: *RequestLimit) void {
        self.releaseBudget(0);
    }
    fn releaseBudget(self: *RequestLimit, bytes: u64) void {
        self.lock();
        defer self.unlock();
        const previous = @atomicRmw(u32, &self.active, .Sub, 1, .acq_rel);
        std.debug.assert(previous != 0 and self.active_bytes >= self.charge(bytes));
        self.active_bytes -= self.charge(bytes);
    }
};

/// HTTP client configuration.
fn sameRequestOrigin(expected: Uri, actual: Uri) bool {
    const scheme = expected.scheme orelse return false;
    const default_port: u16 = if (std.ascii.eqlIgnoreCase(scheme, "https")) 443 else if (std.ascii.eqlIgnoreCase(scheme, "http")) 80 else return false;
    return expected.userinfo == null and actual.userinfo == null and
        std.ascii.eqlIgnoreCase(scheme, actual.scheme orelse return false) and
        std.ascii.eqlIgnoreCase(expected.host orelse return false, actual.host orelse return false) and
        (expected.port orelse default_port) == (actual.port orelse default_port);
}

test "request origin includes scheme, host and effective port" {
    const expected = try Uri.parse("https://gateway.internal/v1");
    try std.testing.expect(sameRequestOrigin(expected, try Uri.parse("https://GATEWAY.internal:443/v1/messages")));
    for ([_][]const u8{
        "http://gateway.internal:443/v1/messages",
        "https://gateway.internal:8443/v1/messages",
        "https://gateway.internal.example/v1/messages",
        "https://gateway.internal@other.internal/v1/messages",
        "https://user@gateway.internal/v1/messages",
    }) |url| try std.testing.expect(!sameRequestOrigin(expected, try Uri.parse(url)));
}

test "origin-scoped clients require the policy-aware streaming API" {
    const a = std.testing.allocator;
    var client = Client.initWithConfig(a, std.testing.io, .{
        .request_origin = try Uri.parse("https://gateway.internal"),
    });
    defer client.deinit();
    var request = try Request.init(a, .GET, "https://gateway.internal/v1");
    defer request.deinit();
    try std.testing.expectError(error.ScopedRequestRequiresWriter, client.requestStream(&request));
}

test "scoped header policy takes precedence over adapter headers" {
    const a = std.testing.allocator;
    var req = try Request.init(a, .GET, "https://gateway.internal/v1");
    defer req.deinit();
    var client = Client.initWithConfig(a, std.testing.io, .{ .default_headers = &.{.{ "X-Billing", "operator" }} });
    defer client.deinit();
    const adapter: []const [2][]const u8 = &.{.{ "x-billing", "adapter" }};
    try client.applyRequestHeaders(&req.headers, adapter);
    try std.testing.expectEqualStrings("adapter", req.headers.get("X-Billing").?);
    client.config.request_origin = try Uri.parse("https://gateway.internal");
    try client.applyRequestHeaders(&req.headers, adapter);
    try std.testing.expectEqualStrings("operator", req.headers.get("X-Billing").?);
}

pub const AttemptResultObserver = @import("../core/attempt_observer.zig").AttemptResultObserver;

pub const RequestHeaders = struct {
    context: *const anyopaque,
    apply: *const fn (*const anyopaque, *Headers) anyerror!void,
};

pub const EquivalentRoute = @import("equivalent_route.zig").EquivalentRoute;

pub const ClientConfig = struct {
    /// Operator-attested alternate ingress for one logical API base. Both
    /// strings must outlive the client. Ordinary HTTP clients have no binding.
    equivalent_route: ?EquivalentRoute = null,
    request_limit: ?*RequestLimit = null,
    query_request_limit: ?*RequestLimit = null,
    speculative_io: bool = false,
    /// An already admitted seed worker may wait outside the transport executor.
    /// Demand still has priority and two reserved slots; ordinary hints decline.
    wait_for_speculative_io: bool = false,
    attempt_observer: ?AttemptObserver = null,
    attempt_result_observer: ?AttemptResultObserver = null,
    base_url: ?[]const u8 = null,
    timeouts: types.Timeouts = .{},
    retry_policy: types.RetryPolicy = .{},
    redirect_policy: types.RedirectPolicy = .{},
    default_headers: ?[]const [2][]const u8 = null,
    /// Borrowed policy header source called for each request.
    request_headers: ?RequestHeaders = null,
    /// Restrict request helpers to this origin and disable redirects. The
    /// caller owns the URI backing storage for the lifetime of the client.
    request_origin: ?Uri = null,
    user_agent: []const u8 = meta.default_user_agent,
    max_response_size: usize = types.default_max_body_size,
    /// Optional body ceiling for 4xx/5xx responses, independent of the request
    /// ceiling but still bounded by max_response_size. A longer error body does
    /// not hide the status: buffered requests drop the body, set
    /// `Response.body_omitted` and apply the retry policy as usual. Writer
    /// requests return ResponseTooLarge. A zero limit lets buffered requests
    /// return after the headers even when the first body byte never arrives.
    max_error_response_size: ?usize = null,
    max_response_headers: usize = 256,
    /// Optional separate allocation domain for HTTP/1 body collection,
    /// including decompression fallback buffers. Must outlive returned bodies.
    http1_response_body_allocator: ?Allocator = null,
    /// Default request lifetime for adapters whose provider interface does not
    /// expose per-call HTTP options. An explicit RequestOptions cancellation
    /// source takes precedence. The token is borrowed for the client's
    /// lifetime.
    request_cancellation: ?CancellationToken = null,
    verify_ssl: bool = true,
    /// Optional explicit CA bundle file. When set, system roots are not loaded.
    tls_ca_file: ?[]const u8 = null,
    /// Fixed when the connection pools are created. Initialize a new client to change policy.
    tls_key_exchange: @FieldType(TlsConfig, "key_exchange_policy") = .hybrid_on_tls,
    /// Raise the handshake minimum for HTTPS in mixed deployments. Only
    /// tls_key_exchange decides whether an explicit HTTP URL is permitted.
    /// Both settings are immutable for the lifetime of a connection pool.
    https_profile: enum { inherit, mlkem1024_mldsa87 } = .inherit,
    tls_handshake_observer: @FieldType(TlsConfig, "handshake_observer") = null,
    /// Enable HTTP/2 via "prior knowledge" mode (RFC 7540 §3.4).
    /// The client sends the h2 preface directly without ALPN negotiation.
    /// When Zig's stdlib exposes ALPN, this will additionally negotiate h2.
    http2_enabled: bool = false,
    /// Alias for `http2_enabled`. When true, the client always speaks HTTP/2
    /// to every host, regardless of ALPN (which the stdlib doesn't support yet).
    force_http2: bool = false,
    http3_enabled: bool = false,
    keep_alive: bool = true,
    pool_max_connections: u32 = 20,
    pool_max_per_host: u32 = 5,
    max_cookies: usize = 1000,
    /// Disable cookie persistence for credentialed or policy-constrained
    /// transports where ambient state must not cross requests.
    cookies_enabled: bool = true,
    /// Cache only addresses that have completed a TCP connection. A failed
    /// cached address is evicted before the next DNS lookup. Ignored when an
    /// explicit address filter is installed.
    cache_resolved_addresses: bool = false,
    /// Cancel requests already admitted when `shutdown` or `deinit` closes the
    /// client. Admission is always closed and drained before transport state is
    /// destroyed; this option additionally interrupts blocked network I/O.
    /// Runtime owners should enable it when provider state and the client share
    /// a coordinated lifetime.
    cancel_in_flight_on_shutdown: bool = false,
    /// Optional connection-time address policy. When set, pooled HTTP/1
    /// connections and the resolved-address cache are bypassed so every new
    /// connection uses a freshly vetted result.
    address_filter: ?AddressFilter = null,
    /// Keep HTTP/1 connections alive under `address_filter`. Each connection's
    /// address is vetted when it is opened and then reused without resolving
    /// again, so the policy must not change during the client's lifetime.
    pool_filtered_connections: bool = false,
    /// Send a PING health check after this many ms of no frames received on
    /// an H2 connection. 0 = disabled. Similar to Go's http2.Transport.ReadIdleTimeout.
    h2_read_idle_timeout_ms: u64 = 30_000,
    /// Total time for the PING writer lock, frame write and ACK (ms).
    /// Similar to Go's http2.Transport.PingTimeout. Only used when read_idle_timeout > 0.
    h2_ping_timeout_ms: u64 = 15_000,

    fn handshakePolicy(self: *const ClientConfig) @FieldType(TlsConfig, "key_exchange_policy") {
        return switch (self.https_profile) {
            .inherit => self.tls_key_exchange,
            .mlkem1024_mldsa87 => .require_mlkem1024_mldsa87,
        };
    }
};

/// Per-request options.
pub const RequestOptions = struct {
    delivery_observer: ?Request.DeliveryObserver = null,
    attempt_observer: ?AttemptObserver = null,
    attempt_result_observer: ?AttemptResultObserver = null,
    /// Recompute this trusted forwarding header immediately before serializing
    /// request headers, after quota, connection setup and send-lock waits.
    /// Retries and redirects consume the same request-wide deadline.
    remaining_timeout_header: ?[]const u8 = null,
    /// Leave bounded time for the peer to return a structured deadline
    /// response. Never deduct more than 5% of a short remaining budget.
    response_reserve_ms: u64 = 0,
    headers: ?[]const [2][]const u8 = null,
    body: ?[]const u8 = null,
    /// Body borrowed only until the synchronous request call returns. Unlike
    /// `body`, this is not duplicated into Request-owned storage. It is suited
    /// to already-owned large envelopes whose lifetime spans redirects and
    /// retries. At most one body representation may be set.
    borrowed_body: ?[]const u8 = null,
    /// Single-use upload, borrowed until requestToWriter returns. Response
    /// reads and chunked upload run concurrently; redirects/retries are disabled.
    body_stream: ?Request.BodyStream = null,
    /// Replayable borrowed body segments. The outer slice and all segment
    /// bytes must remain valid until the synchronous request returns. At most
    /// one body representation may be set.
    borrowed_body_segments: ?[]const []const u8 = null,
    json: ?[]const u8 = null,
    /// Total request budget, including retries and redirects. Zero disables it.
    timeout_ms: ?u64 = null,
    follow_redirects: ?bool = null,
    /// Per-request response ceiling, unless max_error_response_size applies.
    /// This may lower, but never raise, the client-wide maximum.
    max_response_size: ?usize = null,
    /// Per-request retry ceiling. Zero forbids replay even when the borrowed
    /// client is configured to retry non-idempotent methods.
    max_retries: ?u32 = null,
    /// Opt in only when server-side preconditions make replay safe, even after
    /// an ambiguous successful commit. Does not raise retry limits or permit
    /// replay of streaming bodies or partially delivered writer responses.
    replay_safe: bool = false,
    /// Override ambient cookie persistence for this request. Credentialed API
    /// clients should set this false even when borrowing a general client.
    cookies_enabled: ?bool = null,
    /// Borrowed transport-neutral cancellation source. It must remain valid
    /// until the request method returns.
    cancellation: ?CancellationToken = null,
};

const RequestHeadSerializer = struct {
    request: *const Request,

    pub fn serialize(self: *const @This(), writer: anytype) !void {
        try self.request.serializeHead(writer);
    }
};

fn serializeRequestHeadAlloc(allocator: Allocator, request: *const Request) ![]u8 {
    const serializer = RequestHeadSerializer{ .request = request };
    return serializeToSlice(allocator, &serializer);
}

fn nonEmptySegmentCount(segments: []const []const u8) usize {
    var count: usize = 0;
    for (segments) |segment| count += @intFromBool(segment.len > 0);
    return count;
}

fn writeRequestBodyH2(h2: *H2Connection, writer: anytype, stream_id: u31, request: *const Request, pump: anytype) !void {
    if (request.body) |body| return h2.writeDataWithCredit(writer, stream_id, body, true, pump);
    const segments = request.body_segments orelse return;
    var remaining = nonEmptySegmentCount(segments);
    for (segments) |segment| {
        if (segment.len == 0) continue;
        remaining -= 1;
        try h2.writeDataWithCredit(writer, stream_id, segment, remaining == 0, pump);
    }
}

const InlineH2Pump = struct {
    entry: *H2PoolEntry,
    read_ms: u64,
    write_ms: u64,

    pub fn readForCredit(self: @This(), h2: *H2Connection, writer: anytype, deadline: Io.Timeout) !void {
        const socket = &self.entry.socket;
        if (deadline.toDurationFromNow(h2.io)) |duration| {
            if (duration.raw.toNanoseconds() <= 0) return error.Timeout;
            const remaining_ms: u64 = @intCast(@max(1, duration.raw.toMilliseconds()));
            socket.setRequestDeadline(requestDeadlineMs(h2.io, remaining_ms));
        }
        defer socket.setRequestDeadline(null);
        _ = if (self.entry.is_tls)
            try h2.processOneFrame(try self.entry.session.getReader(), writer)
        else
            try h2.processOneFrame(socket, writer);
        // A deadline-bound read or control write may have set native socket options.
        try socket.setRecvTimeout(self.read_ms);
        try socket.setSendTimeout(self.write_ms);
    }
};

fn requestCookiesEnabled(config: ClientConfig, options: RequestOptions) bool {
    return options.cookies_enabled orelse config.cookies_enabled;
}

pub const CancellationToken = struct {
    ptr: *const anyopaque,
    is_cancelled_fn: *const fn (*const anyopaque) bool,
    /// Optional futex word whose value changes when cancellation is
    /// published. Callback-only tokens remain supported through bounded
    /// polling; coordinated owners can provide this word for an immediate
    /// wake without coupling the client to their cancellation type.
    wake_word: ?*const std.atomic.Value(u32) = null,

    pub fn fromAtomic(signal: *const std.atomic.Value(bool)) CancellationToken {
        return .{
            .ptr = signal,
            .is_cancelled_fn = struct {
                fn call(raw: *const anyopaque) bool {
                    const value: *const std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
                    return value.load(.acquire);
                }
            }.call,
        };
    }

    pub fn fromCallback(
        ptr: ?*const anyopaque,
        is_cancelled_fn: ?*const fn (*const anyopaque) bool,
    ) ?CancellationToken {
        return .{
            .ptr = ptr orelse return null,
            .is_cancelled_fn = is_cancelled_fn orelse return null,
        };
    }

    pub fn isCancelled(self: CancellationToken) bool {
        return self.is_cancelled_fn(self.ptr);
    }
};

const cancellation_poll_interval_ms: u64 = 25;

/// Joining a std.Io task does not guarantee that its executor has recycled the
/// concurrency slot yet. Give that handoff a bounded grace period, shared by
/// both branches of an operation. Retry admission only: concurrent failure
/// guarantees the function was not started, so this cannot replay a send.
const TaskAdmission = struct {
    io: Io,
    cancellation: ?CancellationToken,
    request_deadline_ms: ?i64,
    expires_ns: i96,
    attempts: usize = 0,

    fn init(io: Io, deadline_ms: ?i64, cancellation: ?CancellationToken) TaskAdmission {
        return .{ .io = io, .cancellation = cancellation, .request_deadline_ms = deadline_ms, .expires_ns = Io.Clock.awake.now(io).nanoseconds +| 25 * std.time.ns_per_ms };
    }

    fn check(self: *TaskAdmission) !i96 {
        try self.io.checkCancel();
        if (self.cancellation) |signal| if (signal.isCancelled()) return error.Cancelled;
        const now = Io.Clock.awake.now(self.io).nanoseconds;
        if (self.request_deadline_ms) |deadline| if (now >= @as(i96, deadline) * std.time.ns_per_ms) return error.Timeout;
        return now;
    }

    fn concurrent(self: *TaskAdmission, select: anytype, comptime field: @TypeOf(select.*).Field, function: anytype, args: std.meta.ArgsTuple(@TypeOf(function))) !void {
        while (true) {
            _ = try self.check();
            // Always allow the initial attempt. The budget caps waiting, not
            // successful admission after an unrelated executor suspension.
            select.concurrent(field, function, args) catch |err| switch (err) {
                error.ConcurrencyUnavailable => {
                    self.attempts += 1;
                    const now = try self.check();
                    const deadline = @min(self.expires_ns, if (self.request_deadline_ms) |value| @as(i96, value) * std.time.ns_per_ms else self.expires_ns);
                    if (self.attempts >= 32 or now >= deadline) return err;
                    const delay_ns = @min(@as(u64, @intCast(deadline - now)), @as(u64, 100_000) << @as(u6, @intCast(@min(self.attempts - 1, 4))));
                    try self.io.sleep(.fromNanoseconds(@intCast(delay_ns)), .awake);
                    continue;
                },
            };
            return;
        }
    }
};

const RequestWatchdogOutcome = enum {
    stopped,
    cancelled,
    timed_out,
};

/// Admission consumes the same deadline as network work; never restart a full
/// timeout after waiting for an executor slot.
fn waitForRequestDeadline(io: Io, stop: *const std.atomic.Value(u32), cancellation: ?CancellationToken, deadline_ms: ?i64) anyerror!RequestWatchdogOutcome {
    return waitForRequestWatchdog(io, stop, cancellation, if (deadline_ms) |deadline| @as(i128, deadline) * std.time.ns_per_ms else null);
}

/// Waits for request completion, application cancellation, or the
/// whole-request deadline.
///
/// Keep these signals in one select branch. The no-cancellation path parks on
/// one wakeable deadline; callback-backed cancellation polls the same futex at
/// a short interval. The request winner explicitly wakes the watchdog, so a
/// successful response never waits for either interval or the request timeout.
fn waitForRequestCancellationOrTimeout(
    io: Io,
    stop: *const std.atomic.Value(u32),
    cancellation: ?CancellationToken,
    timeout_ms: u64,
) anyerror!RequestWatchdogOutcome {
    const deadline_ns: ?i128 = if (timeout_ms == 0)
        null
    else
        Io.Clock.awake.now(io).nanoseconds +| @as(i128, timeout_ms) * std.time.ns_per_ms;
    return waitForRequestWatchdog(io, stop, cancellation, deadline_ns);
}

fn waitForRequestWatchdog(io: Io, stop: *const std.atomic.Value(u32), cancellation: ?CancellationToken, deadline_ns: ?i128) anyerror!RequestWatchdogOutcome {
    while (true) {
        if (stop.load(.acquire) != 0) return .stopped;
        if (cancellation) |signal| {
            if (signal.isCancelled()) return .cancelled;
        }
        const wait_ms = if (deadline_ns) |deadline| blk: {
            const now_ns = Io.Clock.awake.now(io).nanoseconds;
            if (now_ns >= deadline) return .timed_out;
            const remaining_ms = @max(
                @as(i128, 1),
                @divFloor(deadline - now_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms),
            );
            const bounded_remaining_ms: u64 = @intCast(remaining_ms);
            break :blk if (cancellation != null)
                @min(cancellation_poll_interval_ms, bounded_remaining_ms)
            else
                bounded_remaining_ms;
        } else cancellation_poll_interval_ms;
        // A futex keeps the ordinary no-cancellation path parked until its
        // actual deadline, while request completion can wake it immediately.
        // Coordinated cancellation sources may supply their own wake word;
        // callback-only cancellation still gets the bounded poll interval.
        const wait_word = if (cancellation) |signal|
            signal.wake_word orelse stop
        else
            stop;
        const expected = wait_word.load(.acquire);
        // Close the observation-to-park race. A cancellation publisher may
        // have changed the wake word after the checks at the top of the loop.
        if (stop.load(.acquire) != 0) return .stopped;
        if (cancellation) |signal| {
            if (signal.isCancelled()) return .cancelled;
        }
        // Cancellation is the only futex error. Do not inspect the runtime-local
        // error tag returned by a borrowed I/O executor from another archive.
        Io.futexWaitTimeout(
            io,
            u32,
            &wait_word.raw,
            expected,
            .{ .duration = .{
                .clock = .awake,
                .raw = .fromMilliseconds(@intCast(wait_ms)),
            } },
        ) catch return .stopped;
    }
}

fn stopRequestWatchdog(
    io: Io,
    stop: *std.atomic.Value(u32),
    cancellation: ?CancellationToken,
) void {
    stop.store(1, .release);
    Io.futexWake(io, u32, &stop.raw, std.math.maxInt(u32));
    if (cancellation) |signal| {
        if (signal.wake_word) |wake_word| {
            Io.futexWake(io, u32, &wake_word.raw, std.math.maxInt(u32));
        }
    }
}

fn shouldUseHttp2(config: ClientConfig) bool {
    return config.http2_enabled or config.force_http2;
}

fn shouldSendConnectionClose(config: ClientConfig) bool {
    return !shouldPoolHttp1(config) and !(config.keep_alive and shouldUseHttp2(config));
}

fn shouldPoolHttp1(config: ClientConfig) bool {
    return config.keep_alive and (config.address_filter == null or config.pool_filtered_connections);
}

test "pooled filtered connections vet each new address and reuse accepted ones" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Policy = struct {
        accept: bool,
        calls: usize = 0,
        fn accepts(raw: ?*const anyopaque, _: Address) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw.?)));
            self.calls += 1;
            return self.accept;
        }
    };
    const Server = struct {
        fn serve(listener: *std.Io.net.Server, server_io: Io, connections: *usize) !void {
            const stream = try listener.accept(server_io);
            defer stream.close(server_io);
            connections.* += 1;
            var read_buffer: [1024]u8 = undefined;
            var write_buffer: [128]u8 = undefined;
            var reader = stream.reader(server_io, &read_buffer);
            var writer = stream.writer(server_io, &write_buffer);
            for (0..2) |_| {
                while (true) if ((try reader.interface.takeDelimiterInclusive('\n')).len == 2) break;
                try writer.interface.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                try writer.interface.flush();
            }
        }
    };
    var address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try address.listen(io, .{});
    defer listener.deinit(io);
    const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}/", .{listener.socket.address.getPort()});
    defer a.free(url);

    var denied: Policy = .{ .accept = false };
    var rejecting = Client.initWithConfig(a, io, .{
        .address_filter = .{ .context = &denied, .acceptsFn = Policy.accepts },
        .pool_filtered_connections = true,
        .retry_policy = .noRetry(),
    });
    defer rejecting.deinit();
    try std.testing.expectError(error.AddressRejected, rejecting.get(url, .{}));
    try std.testing.expectEqual(1, denied.calls);

    var connections: usize = 0;
    var serving = try io.concurrent(Server.serve, .{ &listener, io, &connections });
    var policy: Policy = .{ .accept = true };
    var client = Client.initWithConfig(a, io, .{
        .address_filter = .{ .context = &policy, .acceptsFn = Policy.accepts },
        .pool_filtered_connections = true,
    });
    defer client.deinit();
    for (0..2) |_| {
        var response = try client.get(url, .{ .timeout_ms = 5000 });
        defer response.deinit();
        try std.testing.expectEqualStrings("ok", response.body.?);
    }
    try serving.await(io);
    try std.testing.expectEqual(1, connections);
    try std.testing.expectEqual(1, policy.calls);
}

test "filtered HTTP1 connections advertise close when pools are bypassed" {
    const Policy = struct {
        fn acceptAll(_: ?*const anyopaque, _: Address) bool {
            return true;
        }
    };

    try std.testing.expect(shouldSendConnectionClose(.{ .address_filter = .{ .acceptsFn = Policy.acceptAll } }));
    try std.testing.expect(!shouldSendConnectionClose(.{
        .address_filter = .{ .acceptsFn = Policy.acceptAll },
        .http2_enabled = true,
    }));
    try std.testing.expect(!shouldSendConnectionClose(.{
        .address_filter = .{ .acceptsFn = Policy.acceptAll },
        .pool_filtered_connections = true,
    }));
    try std.testing.expect(shouldSendConnectionClose(.{ .keep_alive = false, .http2_enabled = true }));
    try std.testing.expect(!shouldSendConnectionClose(.{}));
}

/// Interrupts an exclusive socket directly. On multiplexed HTTP/2 connections
/// it resets only the published request stream.
const RequestInterrupt = struct {
    mutex: Io.Mutex = Io.Mutex.init,
    cancelled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    external_cancellation: ?CancellationToken = null,
    socket: ?*Socket = null,
    h2_entry: ?*H2PoolEntry = null,
    h2_stream_id: ?u31 = null,

    fn publish(self: *RequestInterrupt, socket: *Socket, io: Io) error{Cancelled}!void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        // Cancellation may win while connect is completing, before the
        // watchdog has a socket to interrupt. Reject this attempt and let its
        // owner close/evict it. Shutdown is itself cancelable and cannot be
        // relied on to prevent a subsequent unguarded blocking read.
        if (self.isCancellationRequested()) return error.Cancelled;
        socket.setRequestCancellation(isCancellationRequestedOpaque, self);
        self.socket = socket;
    }

    fn clear(self: *RequestInterrupt, socket: *Socket, io: Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.socket == socket) {
            socket.setRequestCancellation(null, null);
            self.socket = null;
        }
    }

    fn isCancellationRequested(self: *const RequestInterrupt) bool {
        if (self.cancelled.load(.acquire)) return true;
        return if (self.external_cancellation) |signal| signal.isCancelled() else false;
    }

    fn isCancellationRequestedOpaque(context: ?*anyopaque) bool {
        const self: *const RequestInterrupt = @ptrCast(@alignCast(context orelse return false));
        return self.isCancellationRequested();
    }

    fn publishH2(self: *RequestInterrupt, entry: *H2PoolEntry, stream_id: u31, io: Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.h2_entry = entry;
        self.h2_stream_id = stream_id;
        if (self.isCancellationRequested()) {
            self.h2_entry = null;
            self.h2_stream_id = null;
            self.cancelH2Locked(entry, stream_id, io);
        }
    }

    fn clearH2(self: *RequestInterrupt, entry: *H2PoolEntry, stream_id: u31, io: Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.h2_entry == entry and self.h2_stream_id == stream_id) {
            self.h2_entry = null;
            self.h2_stream_id = null;
        }
    }

    fn cancelH2Locked(_: *RequestInterrupt, entry: *H2PoolEntry, stream_id: u31, io: Io) void {
        var watch = startH2CleanupWatch(entry, io);
        defer if (watch) |*task| task.cancel(io);
        const h2 = &entry.h2;
        h2.write_mutex.lockUncancelable(io);
        const stream = h2.stream_manager.getStream(stream_id) orelse {
            h2.write_mutex.unlock(io);
            return;
        };
        // A finished or removed stream is no longer ours to reset. In
        // particular, never append RST_STREAM after a completed response.
        if (stream.completed) {
            h2.write_mutex.unlock(io);
            return;
        }
        stream.stream_error = error.Cancelled;
        stream.completed = true;
        stream.reset();
        resetH2Stream(entry, stream_id);
        // Posting while still holding write_mutex is paired with waiter
        // teardown below: a woken owner must acquire this mutex to unregister
        // its pointer before destroying it, so no producer can retain a raw
        // waiter pointer across destruction.
        stream.completion_event.set(io);
        if (stream.data_event) |event| event.set(io);
        h2.write_mutex.unlock(io);

        // A body blocked on flow control can now observe stream_error.
        h2.notifySendCredit(io);
    }

    fn cancel(self: *RequestInterrupt, io: Io) void {
        self.cancelled.store(true, .release);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.socket) |socket| socket.abortRequest();
        if (self.h2_entry) |entry| {
            const stream_id = self.h2_stream_id.?;
            self.h2_entry = null;
            self.h2_stream_id = null;
            self.cancelH2Locked(entry, stream_id, io);
        }
    }
};

pub const WriterProgress = struct {
    bytes_written: u64,
    total_bytes: ?u64,
};

pub const WriterProgressCallback = *const fn (progress: WriterProgress, context: ?*anyopaque) void;

fn requestDeadlineMs(io: Io, timeout_ms: u64) ?i64 {
    if (timeout_ms == 0) return null;
    const bounded_timeout = std.math.cast(i64, timeout_ms) orelse std.math.maxInt(i64);
    return common.milliTimestamp(io) +| bounded_timeout;
}

fn ensureRequestDeadline(io: Io, deadline_ms: ?i64) !void {
    const deadline = deadline_ms orelse return;
    if (common.milliTimestamp(io) >= deadline) return error.Timeout;
}

fn waitForPoolChange(io: Io, generation: *std.atomic.Value(u32), observed: u32, deadline_ms: ?i64) !void {
    const poll_ms: i64 = cancellation_poll_interval_ms;
    const wait_ms = if (deadline_ms) |end| @min(poll_ms, end - common.milliTimestamp(io)) else poll_ms;
    if (wait_ms <= 0) return error.Timeout;
    try io.futexWaitTimeout(u32, &generation.raw, observed, .{ .duration = .{ .raw = .fromMilliseconds(wait_ms), .clock = .awake } });
}

/// Busy pools apply backpressure before any request bytes are sent. Admission
/// shares the whole-request deadline and remains cancelable without a socket.
fn acquirePooledConnection(comptime Entry: type, pool: anytype, client: ?*Client, io: Io, host: []const u8, port: u16, deadline_ms: ?i64, interrupt: *const RequestInterrupt) !*Entry {
    while (true) {
        try io.checkCancel();
        if (interrupt.isCancellationRequested()) return error.Cancelled;
        try ensureRequestDeadline(io, deadline_ms);
        // Observe before checkout so a release between failure and parking
        // changes the futex value and cannot leave the request asleep.
        const observed = pool.availability_epoch.load(.acquire);
        const shared_epoch = if (client) |owner| owner.connection_slots.generation.load(.acquire) else 0;
        const checkout = if (comptime @hasDecl(@TypeOf(pool.*), "getConnectionWithSlots"))
            pool.getConnectionWithSlots(host, port, if (client) |owner| &owner.connection_slots else null)
        else
            pool.getConnection(host, port);
        return checkout catch |err| switch (@as(anyerror, err)) {
            error.GlobalPoolExhausted => {
                try client.?.waitForSocket(shared_epoch, deadline_ms);
                continue;
            },
            error.PoolExhausted, error.PoolExhaustedForHost => {
                try waitForPoolChange(io, &pool.availability_epoch, observed, deadline_ms);
                continue;
            },
            else => return err,
        };
    }
}

test "busy H1 pool admission wakes on release without increasing capacity" {
    const Fixture = struct {
        availability_epoch: std.atomic.Value(u32) = .init(0),
        ready: std.atomic.Value(bool) = .init(false),
        entry: u8 = 1,
        fn getConnection(self: *@This(), _: []const u8, _: u16) anyerror!*u8 {
            if (!self.ready.load(.acquire)) return error.PoolExhaustedForHost;
            return &self.entry;
        }
        fn release(self: *@This(), io: Io) !void {
            try io.sleep(.fromMilliseconds(10), .awake);
            self.ready.store(true, .release);
            _ = self.availability_epoch.fetchAdd(1, .release);
            Io.futexWake(io, u32, &self.availability_epoch.raw, std.math.maxInt(u32));
        }
    };
    var pool: Fixture = .{};
    var interrupt: RequestInterrupt = .{};
    var release = try std.testing.io.concurrent(Fixture.release, .{ &pool, std.testing.io });
    defer release.cancel(std.testing.io) catch {};
    const entry = try acquirePooledConnection(u8, &pool, null, std.testing.io, "host", 443, common.milliTimestamp(std.testing.io) + 1000, &interrupt);
    try std.testing.expect(entry == &pool.entry);
    try release.await(std.testing.io);
}

test "busy H1 pool admission uses the original deadline" {
    var pool = ConnectionPool.initWithConfig(std.testing.allocator, std.testing.io, .{ .max_connections = 0 }, .{});
    defer pool.deinit();
    var interrupt: RequestInterrupt = .{};
    try std.testing.expectError(error.Timeout, acquirePooledConnection(@import("pool.zig").Connection, &pool, null, std.testing.io, "host", 80, common.milliTimestamp(std.testing.io) + 10, &interrupt));
}

test "busy H1 pool admission cancels before a socket exists" {
    const Cancel = struct {
        fn run(interrupt: *RequestInterrupt, io: Io) !void {
            try io.sleep(.fromMilliseconds(10), .awake);
            interrupt.cancelled.store(true, .release);
        }
    };
    var pool = ConnectionPool.initWithConfig(std.testing.allocator, std.testing.io, .{ .max_connections = 0 }, .{});
    defer pool.deinit();
    var interrupt: RequestInterrupt = .{};
    var cancel = try std.testing.io.concurrent(Cancel.run, .{ &interrupt, std.testing.io });
    defer cancel.cancel(std.testing.io) catch {};
    try std.testing.expectError(error.Cancelled, acquirePooledConnection(@import("pool.zig").Connection, &pool, null, std.testing.io, "host", 80, common.milliTimestamp(std.testing.io) + 1000, &interrupt));
    try cancel.await(std.testing.io);
}

// A pooled peer can reset between checkout and timeout setup. Replace at most
// one such connection before publishing the request socket. No headers, body,
// output or attempt-cancellation pointer have been exposed at this point.
fn acquirePreparedConnection(comptime Entry: type, pool: anytype, client: ?*Client, io: Io, host: []const u8, port: u16, deadline_ms: ?i64, interrupt: *const RequestInterrupt, recv_ms: u64, send_ms: u64) !*Entry {
    var replaced = false;
    while (true) {
        const entry = try acquirePooledConnection(Entry, pool, client, io, host, port, deadline_ms, interrupt);
        Client.applyTimeouts(&entry.socket, recv_ms, send_ms, deadline_ms) catch |err| {
            pool.evictConnection(entry);
            try io.checkCancel();
            if (interrupt.isCancellationRequested()) return error.Cancelled;
            try ensureRequestDeadline(io, deadline_ms);
            if (err == error.ConnectionResetByPeer and !replaced) {
                replaced = true;
                continue;
            }
            return err;
        };
        return entry;
    }
}

test "H1 reset pooled sockets reconnect before buffered and writer POST transmission" {
    if (!@import("builtin").os.tag.isDarwin()) return error.SkipZigTest;
    const TestServer = @import("../testing.zig").TestServer;
    const a = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true }) |streamed| {
        var server = try TestServer.start(a, io, &.{.{ .method = .POST, .path = "/", .respond = .{ .body = "once" } }});
        defer server.deinit();
        var client = Client.initWithConfig(a, io, .{ .keep_alive = true });
        defer client.deinit();
        const stale = try client.pool.getConnection("127.0.0.1", server.port);
        var peer = try server.listener.accept();
        peer.socket.abortRequest();
        peer.socket.close();
        var byte: [1]u8 = undefined;
        try std.testing.expectError(error.ConnectionResetByPeer, std.posix.read(stale.socket.handle, &byte));
        // SO_ERROR was consumed by recv; timeout setup must still recognize
        // the defunct socket instead of reporting an invalid option.
        try std.testing.expectError(error.ConnectionResetByPeer, stale.socket.setRecvTimeout(25));
        try std.testing.expectError(error.ConnectionResetByPeer, stale.socket.setSendTimeout(25));
        client.pool.releaseConnection(stale);
        var serving = try io.concurrent(TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(a);
        const options: RequestOptions = .{ .body = "mutation", .max_retries = 0, .timeout_ms = 3000 };
        var response = if (streamed)
            try client.requestToWriter(.POST, server.baseUrl(), options, arrayListWriter(&out, a), null, null)
        else
            try client.request(.POST, server.baseUrl(), options);
        defer response.deinit();
        try serving.await(io);
        try std.testing.expectEqualStrings("once", if (streamed) out.items else response.body.?);
        try std.testing.expectEqualSlices(usize, &.{1}, server.route_hits);
        try std.testing.expectEqual(@as(usize, 0), client.pool.active_count);
    }
}

fn isSafeUnsentRetryError(err: anyerror) bool {
    return switch (err) {
        error.GoawayRefused,
        error.MaxConcurrentStreamsExceeded,
        error.StreamIdExhausted,
        => true,
        else => false,
    };
}

// Keep the typed transport path and durable error-name consumers in sync.
const retryable_transport_errors = .{
    // SERVFAIL / EAI_AGAIN. NXDOMAIN and malformed resolver config stay terminal.
    error.NameServerFailure,
    error.ConnectionReset,
    error.ConnectionResetByPeer,
    error.ConnectionAborted,
    error.ConnectionTimedOut,
    error.ConnectionTimeout,
    // Socket idle timers preserve this tag through TLS. The retry loop checks
    // the total request deadline before considering transport replay.
    error.Timeout,
    error.BrokenPipe,
    error.ConnectionClosed,
    error.ConnectionRefused,
    error.Closed,
    error.NotConnected,
    error.EndOfStream,
    error.UnexpectedEof,
    error.ReadFailed,
    error.WriteFailed,
    error.RecvFailed,
    error.SendFailed,
};

/// Classifies transient transport failures, independently of replay safety.
/// Callers must still gate retries by operation semantics and a total deadline.
pub fn isRetryableTransportError(err: anyerror) bool {
    inline for (retryable_transport_errors) |candidate| if (err == candidate) return true;
    return false;
}

/// The same classification for persisted diagnostics, without inventing runtime
/// error-set ordinals or changing the operation's replay policy.
pub fn isRetryableTransportErrorName(name: []const u8) bool {
    inline for (retryable_transport_errors) |candidate| {
        if (std.mem.eql(u8, name, @errorName(candidate))) return true;
    }
    return false;
}

test "transport classification survives durable error names without authorizing TLS replay" {
    inline for (retryable_transport_errors) |err| {
        try std.testing.expect(isRetryableTransportError(err));
        try std.testing.expect(isRetryableTransportErrorName(@errorName(err)));
    }
    inline for (.{ error.AccessDenied, error.Unauthorized, error.TlsBadRecordMac, error.TlsAlert, error.TlsTransportReadFailed, error.UnknownProviderError }) |err| {
        try std.testing.expect(!isRetryableTransportError(err));
        try std.testing.expect(!isRetryableTransportErrorName(@errorName(err)));
    }
    try std.testing.expect(!isRetryableTransportErrorName(""));
    try std.testing.expect(!isRetryableTransportErrorName("error.ConnectionRefused"));
}

/// Request interceptor function type.
pub const RequestInterceptor = *const fn (*Request, ?*anyopaque) anyerror!void;

/// Response interceptor function type.
pub const ResponseInterceptor = *const fn (*Response, ?*anyopaque) anyerror!void;

/// Interceptor with context.
pub const Interceptor = struct {
    request_fn: ?RequestInterceptor = null,
    response_fn: ?ResponseInterceptor = null,
    context: ?*anyopaque = null,
};

/// Flushes encrypted records at frame boundaries before waiting for a peer.
const H2TlsWriter = struct {
    session: *TlsSession,

    pub fn writeAll(self: @This(), bytes: []const u8) !void {
        try (try self.session.getWriter()).writeAll(bytes);
    }

    pub fn flushFrame(self: @This()) !void {
        try self.session.flush();
    }
};

fn resetH2Stream(entry: *H2PoolEntry, stream_id: u31) void {
    const result = if (entry.is_tls)
        entry.h2.sendRstStream(H2TlsWriter{ .session = &entry.session }, stream_id, .cancel)
    else
        entry.h2.sendRstStream(&entry.socket, stream_id, .cancel);
    result catch {
        entry.broken.store(true, .release);
        entry.socket.shutdown();
        entry.h2.notifySendCredit(entry.io);
    };
}

fn watchH2Cleanup(entry: *H2PoolEntry, io: Io) void {
    io.sleep(.fromMilliseconds(entry.cleanup_timeout_ms), .awake) catch return;
    entry.broken.store(true, .release);
    entry.socket.shutdown();
    entry.h2.notifySendCredit(io);
}

fn startH2CleanupWatch(entry: *H2PoolEntry, io: Io) ?Io.Future(void) {
    return io.concurrent(watchH2Cleanup, .{ entry, io }) catch {
        entry.broken.store(true, .release);
        entry.socket.shutdown();
        entry.h2.notifySendCredit(io);
        return null;
    };
}

/// Heap-allocated for socket and TLS pointer stability. A background reader
/// multiplexes streams when available, otherwise one lease pumps frames inline.
const H2PoolEntry = struct {
    owns_slot: bool = false,
    cleanup_timeout_ms: u32 = 1000,
    socket: Socket,
    session: TlsSession,
    h2: H2Connection,
    is_tls: bool,
    broken: std.atomic.Value(bool) = .init(false),
    /// Once removed from h2_conns, no new request may acquire this entry.
    /// Existing request leases keep it alive until they release.
    retired: bool = false,
    active_requests: u32 = 0,
    /// Owned map key retained after retirement so the final lease can free it.
    retired_key: ?[]const u8 = null,
    /// Tracks the background receive-loop fiber (if spawned).
    recv_group: Io.Group = Io.Group.init,
    /// True when a receive-loop fiber is actively pumping frames.
    recv_running: bool = false,
    /// Tracks the PING health-check fiber.
    ping_group: Io.Group = Io.Group.init,
    /// Monotonic timestamp (ms) of the last received frame, updated by the
    /// receive loop fiber and read by the ping timer fiber.
    last_frame_ts: std.atomic.Value(i64) = .init(0),
    /// Client config for timeout values (set during creation).
    read_idle_timeout_ms: u64 = 0,
    ping_timeout_ms: u64 = 15_000,
    io: Io = undefined,
};

const TlsSessionIoReader = struct {
    inner: *TlsSession,
    max_read: usize,
    reader_iface: Io.Reader,
    read_error: ?TlsSession.ReadError = null,
    const max_empty_reads: usize = 5000;

    fn init(inner: *TlsSession, max_read: usize, buffer: []u8) TlsSessionIoReader {
        return .{
            .inner = inner,
            .max_read = max_read,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *TlsSessionIoReader {
        return @fieldParentPtr("reader_iface", r);
    }

    fn checkReadError(self: *const TlsSessionIoReader) TlsSession.ReadError!void {
        if (self.read_error) |err| return err;
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        var iovecs_buffer: [8][]u8 = undefined;
        const dest_n, const data_size = try r.writableVector(&iovecs_buffer, bufs);
        const dest = iovecs_buffer[0..dest_n];
        if (dest.len == 0 or dest[0].len == 0) return 0;

        const read_buf = dest[0][0..@min(dest[0].len, p.max_read)];
        var empty_read_policy = EmptyReadPolicy.init(max_empty_reads);

        while (true) {
            p.read_error = null;
            const n = p.inner.read(read_buf) catch |err| {
                p.read_error = err;
                return error.ReadFailed;
            };

            switch (empty_read_policy.observe(n)) {
                .done => {
                    if (n > data_size) {
                        r.end += n - data_size;
                        return data_size;
                    }
                    return n;
                },
                .retry => sleepAfterEmptyRead(p.inner.io),
                .eof => return error.EndOfStream,
            }
        }
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

const EmptyReadPolicy = struct {
    empty_reads: usize = 0,
    max_empty_reads: usize,

    const Decision = enum {
        done,
        retry,
        eof,
    };

    fn init(max_empty_reads: usize) EmptyReadPolicy {
        return .{ .max_empty_reads = max_empty_reads };
    }

    fn observe(self: *EmptyReadPolicy, n: usize) Decision {
        if (n != 0) {
            self.empty_reads = 0;
            return .done;
        }
        self.empty_reads += 1;
        if (self.empty_reads >= self.max_empty_reads) return .eof;
        return .retry;
    }
};

fn sleepAfterEmptyRead(io: Io) void {
    // Zero-duration sleep yields to the Io scheduler without the 1ms penalty
    // that was throttling large TLS downloads to ~2 KiB/s. TLS reads can
    // return 0 bytes between record boundaries, triggering thousands of sleeps.
    io.sleep(Io.Duration.zero, .awake) catch {};
}

/// One atomic word closes request admission and counts committed borrowers, so
/// teardown cannot race between an "is closing" check and the lease increment.
const RequestGate = struct {
    const closed_bit: usize = @as(usize, 1) << (@bitSizeOf(usize) - 1);
    const count_mask: usize = closed_bit - 1;

    state: std.atomic.Value(usize) = .init(0),
    shutdown_wake: std.atomic.Value(u32) = .init(0),
    drain_mutex: Io.Mutex = .init,
    drained: Io.Condition = .init,

    fn tryAcquire(self: *RequestGate, io: Io) !RequestLease {
        var observed = self.state.load(.acquire);
        while (true) {
            if (observed & closed_bit != 0) return error.ClientShuttingDown;
            const count = observed & count_mask;
            if (count == count_mask) return error.TooManyConcurrentRequests;
            if (self.state.cmpxchgWeak(observed, observed + 1, .acq_rel, .acquire)) |actual| {
                observed = actual;
                continue;
            }
            return .{ .gate = self, .io = io };
        }
    }

    fn release(self: *RequestGate, io: Io) void {
        var observed = self.state.load(.acquire);
        while (true) {
            std.debug.assert(observed & count_mask != 0);
            if (observed == closed_bit | 1) {
                // Remain counted while waiting for the drain lock. Publishing
                // zero first would let shutdown return and destroy this gate
                // before our broadcast/unlock finished.
                self.drain_mutex.lockUncancelable(io);
                defer self.drain_mutex.unlock(io);
                const previous = self.state.fetchSub(1, .acq_rel);
                std.debug.assert(previous == closed_bit | 1);
                self.drained.broadcast(io);
                return;
            }
            // Open admission and non-final releases retain the atomic fast
            // path. If close races with the last open release, its CAS fails
            // and retries through the synchronized final-release path above.
            if (self.state.cmpxchgWeak(observed, observed - 1, .acq_rel, .acquire)) |actual| {
                observed = actual;
                continue;
            }
            return; // No gate access after relinquishing this reference.
        }
    }

    fn closeAndDrain(self: *RequestGate, io: Io) void {
        self.close(io);
        self.drain(io);
    }

    fn close(self: *RequestGate, io: Io) void {
        _ = self.state.fetchOr(closed_bit, .acq_rel);
        self.shutdown_wake.store(1, .release);
        Io.futexWake(io, u32, &self.shutdown_wake.raw, std.math.maxInt(u32));
    }

    fn drain(self: *RequestGate, io: Io) void {
        self.drain_mutex.lockUncancelable(io);
        defer self.drain_mutex.unlock(io);
        while (self.active() != 0) self.drained.waitUncancelable(io, &self.drain_mutex);
    }

    fn active(self: *const RequestGate) usize {
        return self.state.load(.acquire) & count_mask;
    }

    fn isClosed(self: *const RequestGate) bool {
        return self.state.load(.acquire) & closed_bit != 0;
    }
};

const RequestLease = struct {
    gate: *RequestGate,
    io: Io,

    pub fn deinit(self: *RequestLease) void {
        self.gate.release(self.io);
        self.* = undefined;
    }
};

const CombinedCancellation = struct {
    gate: *const RequestGate,
    external: ?CancellationToken,

    fn token(self: *const CombinedCancellation) CancellationToken {
        return .{
            .ptr = self,
            .is_cancelled_fn = isCancelled,
            .wake_word = &self.gate.shutdown_wake,
        };
    }

    fn isCancelled(raw: *const anyopaque) bool {
        const self: *const CombinedCancellation = @ptrCast(@alignCast(raw));
        return self.gate.isClosed() or if (self.external) |external| external.isCancelled() else false;
    }
};

/// HTTP Client.
pub const Client = struct {
    allocator: Allocator,
    io: Io,
    config: ClientConfig,
    interceptors: std.ArrayListUnmanaged(Interceptor) = .empty,
    cookies: std.StringHashMapUnmanaged([]const u8) = .{},
    cookie_mutex: Io.Mutex = Io.Mutex.init,
    pool: ConnectionPool,
    tls_pool: TlsPool,
    initial_key_exchange: @FieldType(ClientConfig, "tls_key_exchange"),
    initial_https_profile: @FieldType(ClientConfig, "https_profile"),
    /// Cached HTTP/2 connections keyed by "host:port".
    h2_conns: std.StringHashMapUnmanaged(*H2PoolEntry) = .{},
    /// Protects h2_conns from concurrent fiber access during connection
    /// creation (getOrCreateH2Conn yields on DNS, connect, TLS handshake).
    h2_mutex: Io.Mutex = Io.Mutex.init,
    h2_opening: std.StringHashMapUnmanaged(void) = .empty,
    h2_generation: std.atomic.Value(u32) = .init(0),
    connection_slots: @import("pool.zig").ConnectionSlots,
    resolved_addresses: std.StringHashMapUnmanaged(Address) = .{},
    resolved_addresses_mutex: Io.Mutex = Io.Mutex.init,
    request_gate: RequestGate = .{},

    const Self = @This();

    /// An H2 pool entry remains valid for the lifetime of this lease. Leases
    /// are acquired under h2_mutex, closing the handoff race with replacement.
    const H2Lease = struct {
        client: *Self,
        entry: *H2PoolEntry,
        active: bool = true,

        fn release(self: *H2Lease) void {
            if (!self.active) return;
            self.active = false;
            self.client.releaseH2Lease(self.entry);
        }
    };

    /// Creates a new HTTP client with default configuration.
    pub fn init(allocator: Allocator, io: Io) Self {
        return initWithConfig(allocator, io, .{});
    }

    /// Creates a new HTTP client with custom configuration.
    pub fn initWithConfig(allocator: Allocator, io: Io, config: ClientConfig) Self {
        const pool_cfg = @import("pool.zig").PoolConfig{
            .max_connections = config.pool_max_connections,
            .max_per_host = config.pool_max_per_host,
        };
        return .{
            .allocator = allocator,
            .io = io,
            .config = config,
            .connection_slots = .{ .io = io, .limit = config.pool_max_connections },
            .pool = ConnectionPool.initWithConfig(allocator, io, pool_cfg, .{ .address_filter = config.address_filter }),
            .initial_key_exchange = config.tls_key_exchange,
            .initial_https_profile = config.https_profile,
            .tls_pool = TlsPool.initWithConfig(allocator, io, pool_cfg, .{
                .verify_ssl = config.verify_ssl,
                .ca_file = config.tls_ca_file,
                .key_exchange_policy = config.handshakePolicy(),
                .handshake_observer = config.tls_handshake_observer,
                .address_filter = config.address_filter,
            }),
        };
    }

    /// Hard response-body ceiling applied by this client. Higher-level
    /// resource planners use the same value to reserve parser/response peaks.
    pub fn maxResponseSize(self: *const Self) usize {
        return self.config.max_response_size;
    }

    /// Heap bytes needed by the buffered HTTP/1 body collector, excluding
    /// response headers, connection state and caller-owned request buffers.
    /// Both encoded and decoded bodies obey max_body_bytes. During decompression
    /// the encoded buffer survives an output growth: encoded + old output + new
    /// output. Derive capacities from the collector's actual ArrayList policy,
    /// including alloc/copy/free fallback when the allocator cannot remap.
    /// Collector capacity is capped at the enforced body limit.
    pub fn bufferedResponseBodyPeakBytes(max_body_bytes: usize) error{Overflow}!usize {
        if (max_body_bytes == 0) return 0;
        return std.math.mul(usize, max_body_bytes, 3);
    }

    /// Releases all allocated resources.
    pub fn deinit(self: *Self) void {
        self.shutdown();
        self.interceptors.deinit(self.allocator);
        var it = self.cookies.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.*);
        }
        self.cookies.deinit(self.allocator);
        self.pool.deinit();
        self.tls_pool.deinit();
        var address_it = self.resolved_addresses.iterator();
        while (address_it.next()) |entry| self.allocator.free(entry.key_ptr.*);
        self.resolved_addresses.deinit(self.allocator);

        // Clean up cached HTTP/2 connections.
        var h2_it = self.h2_conns.iterator();
        while (h2_it.next()) |entry| {
            self.destroyH2Entry(entry.value_ptr.*);
            self.allocator.free(entry.key_ptr.*);
        }
        self.h2_conns.deinit(self.allocator);
        std.debug.assert(self.h2_opening.count() == 0);
        self.h2_opening.deinit(self.allocator);
    }

    /// Closes request admission and waits until all admitted requests return.
    /// Safe to call before provider state that borrows this client is destroyed.
    pub fn shutdown(self: *Self) void {
        self.beginShutdown();
        self.drainShutdown();
    }

    /// Publish shutdown and in-flight cancellation without waiting. Composite
    /// owners use this on every dependent client before draining any one lane,
    /// avoiding dependency cycles between nested HTTP requests.
    pub fn beginShutdown(self: *Self) void {
        self.request_gate.close(self.io);
    }

    /// Wait for all request leases after shutdown has been published.
    pub fn drainShutdown(self: *Self) void {
        self.request_gate.drain(self.io);
    }

    /// Number of requests that have committed admission and have not yet
    /// returned their lifecycle lease. Owners use this to report shutdown
    /// blockers before entering the unconditional drain in `shutdown`.
    pub fn activeRequestCount(self: *const Self) usize {
        return self.request_gate.active();
    }

    /// Adds an interceptor to the client.
    pub fn addInterceptor(self: *Self, interceptor: Interceptor) !void {
        try self.interceptors.append(self.allocator, interceptor);
    }

    fn transferBytes(self: *const Self, method: types.Method, request_options: RequestOptions) usize {
        // HEAD has no response body, including on errors. Charging the default
        // 100 MiB ceiling would monopolize a byte gate for a metadata probe.
        const success = @min(request_options.max_response_size orelse self.config.max_response_size, self.config.max_response_size);
        const response = if (method == .HEAD) 0 else @max(success, self.responseSizeLimitForStatus(success, 500));
        // Unknown-length duplex uploads run exclusively under each configured
        // byte allowance. Slot-only gates retain their normal concurrency.
        if (request_options.body_stream != null) return std.math.maxInt(usize);
        var body_bytes: usize = 0;
        if (request_options.body) |body| body_bytes +|= body.len;
        if (request_options.borrowed_body) |body| body_bytes +|= body.len;
        if (request_options.json) |body| body_bytes +|= body.len;
        if (request_options.borrowed_body_segments) |segments| for (segments) |body| {
            body_bytes +|= body.len;
        };
        return response +| body_bytes;
    }

    /// Makes an HTTP request.
    fn applyRequestHeaders(self: *const Self, headers: *Headers, adapter_headers: ?[]const [2][]const u8) !void {
        try headers.set(HeaderName.USER_AGENT, self.config.user_agent);
        // Managed headers are operator policy. Ordinary client defaults
        // retain their existing precedence below per-request headers.
        const scoped = self.config.request_origin != null;
        if (scoped) try setRequestHeaders(headers, adapter_headers);
        try setRequestHeaders(headers, self.config.default_headers);
        if (self.config.request_headers) |source| try source.apply(source.context, headers);
        if (!scoped) try setRequestHeaders(headers, adapter_headers);
    }

    fn setRequestHeaders(headers: *Headers, entries: ?[]const [2][]const u8) !void {
        for (entries orelse return) |header| try headers.set(header[0], header[1]);
    }

    pub fn request(self: *Self, method: types.Method, url: []const u8, reqOpts: RequestOptions) !Response {
        const deadline_ms = requestDeadlineMs(self.io, reqOpts.timeout_ms orelse self.config.timeouts.request_ms);
        var lease = try self.request_gate.tryAcquire(self.io);
        defer lease.deinit();
        var queued_cancellation = CombinedCancellation{ .gate = &self.request_gate, .external = reqOpts.cancellation orelse self.config.request_cancellation };
        const transfer_bytes = self.transferBytes(method, reqOpts);
        if (self.config.query_request_limit) |limit| try limit.acquireBudgetWaiting(self.io, deadline_ms, queued_cancellation.token(), transfer_bytes, self.config.speculative_io, self.config.wait_for_speculative_io);
        defer if (self.config.query_request_limit) |limit| limit.releaseBudget(transfer_bytes);
        if (self.config.request_limit) |limit| try limit.acquireBudgetWaiting(self.io, deadline_ms, queued_cancellation.token(), transfer_bytes, self.config.speculative_io, self.config.wait_for_speculative_io);
        defer if (self.config.request_limit) |limit| limit.releaseBudget(transfer_bytes);
        if (!self.config.cancel_in_flight_on_shutdown) return self.requestInternal(method, url, reqOpts, 0, deadline_ms);

        var cancellation = CombinedCancellation{ .gate = &self.request_gate, .external = reqOpts.cancellation orelse self.config.request_cancellation };
        var coordinated = reqOpts;
        coordinated.cancellation = cancellation.token();
        return self.requestInternal(method, url, coordinated, 0, deadline_ms);
    }

    /// Makes an HTTP request and streams the response body to `writer`.
    /// The returned response contains status and headers; the body is not retained.
    pub fn requestToWriter(
        self: *Self,
        method: types.Method,
        url: []const u8,
        reqOpts: RequestOptions,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !Response {
        const deadline_ms = requestDeadlineMs(self.io, reqOpts.timeout_ms orelse self.config.timeouts.request_ms);
        var lease = try self.request_gate.tryAcquire(self.io);
        defer lease.deinit();
        var queued_cancellation = CombinedCancellation{ .gate = &self.request_gate, .external = reqOpts.cancellation orelse self.config.request_cancellation };
        const transfer_bytes = self.transferBytes(method, reqOpts);
        if (self.config.query_request_limit) |limit| try limit.acquireBudgetWaiting(self.io, deadline_ms, queued_cancellation.token(), transfer_bytes, self.config.speculative_io, self.config.wait_for_speculative_io);
        defer if (self.config.query_request_limit) |limit| limit.releaseBudget(transfer_bytes);
        if (self.config.request_limit) |limit| try limit.acquireBudgetWaiting(self.io, deadline_ms, queued_cancellation.token(), transfer_bytes, self.config.speculative_io, self.config.wait_for_speculative_io);
        defer if (self.config.request_limit) |limit| limit.releaseBudget(transfer_bytes);
        if (!self.config.cancel_in_flight_on_shutdown) return self.requestToWriterInternal(method, url, reqOpts, writer, progress_cb, progress_ctx, 0, deadline_ms);

        var cancellation = CombinedCancellation{ .gate = &self.request_gate, .external = reqOpts.cancellation orelse self.config.request_cancellation };
        var coordinated = reqOpts;
        coordinated.cancellation = cancellation.token();
        return self.requestToWriterInternal(method, url, coordinated, writer, progress_cb, progress_ctx, 0, deadline_ms);
    }

    pub fn getToWriter(
        self: *Self,
        url: []const u8,
        reqOpts: RequestOptions,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !Response {
        return self.requestToWriter(.GET, url, reqOpts, writer, progress_cb, progress_ctx);
    }

    fn bindRequestAuthority(req: *Request) !void {
        var buffer: [264]u8 = undefined;
        const authority = try req.uri.httpAuthority(&buffer);
        if (!std.ascii.eqlIgnoreCase(req.headers.get(HeaderName.HOST) orelse "", authority))
            try req.headers.set(HeaderName.HOST, authority);
    }

    fn effectiveRouteAlloc(self: *Self, full_url: []const u8, depth: u32) !?EquivalentRoute.Target {
        if (self.config.request_origin) |origin| {
            if (!sameRequestOrigin(origin, try Uri.parse(full_url))) return error.RequestOriginMismatch;
        }
        const route = self.config.equivalent_route orelse return null;
        const physical = (try route.resolve(self.allocator, full_url)) orelse return null;
        errdefer if (physical.owned) |owned| self.allocator.free(owned);
        if (depth != 0 or !self.config.verify_ssl) return error.InvalidEquivalentRoute;
        return physical;
    }

    fn requestInternal(self: *Self, method: types.Method, url: []const u8, reqOpts: RequestOptions, depth: u32, deadline_ms: ?i64) !Response {
        try ensureRequestDeadline(self.io, deadline_ms);
        const owned_url = if (self.config.base_url) |base|
            try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ base, url })
        else
            null;
        defer if (owned_url) |u| self.allocator.free(u);
        const full_url = owned_url orelse url;

        const routed = try self.effectiveRouteAlloc(full_url, depth);
        defer if (routed) |target| if (target.owned) |owned| self.allocator.free(owned);
        var req = try Request.init(self.allocator, method, if (routed) |target| target.url else full_url);
        defer req.deinit();
        req.max_response_size = reqOpts.max_response_size;
        req.max_retries = reqOpts.max_retries;
        req.replay_safe = reqOpts.replay_safe;
        req.attempt_observer = reqOpts.attempt_observer orelse self.config.attempt_observer;
        req.attempt_result_observer = reqOpts.attempt_result_observer orelse self.config.attempt_result_observer;
        req.remaining_timeout_header = reqOpts.remaining_timeout_header;
        req.response_reserve_ms = reqOpts.response_reserve_ms;
        req.delivery_observer = reqOpts.delivery_observer;

        try self.applyRequestHeaders(&req.headers, reqOpts.headers);

        if (routed != null) try bindRequestAuthority(&req);
        if (shouldSendConnectionClose(self.config) and !req.headers.contains(HeaderName.CONNECTION)) {
            try req.headers.set(HeaderName.CONNECTION, "close");
        }

        if (@intFromBool(reqOpts.body != null) +
            @intFromBool(reqOpts.borrowed_body != null) +
            @intFromBool(reqOpts.body_stream != null) +
            @intFromBool(reqOpts.borrowed_body_segments != null) +
            @intFromBool(reqOpts.json != null) > 1)
            return error.ConflictingRequestBodies;
        if (reqOpts.body) |body| {
            try req.setBody(body);
        }

        if (reqOpts.body_stream != null) return error.StreamingRequestRequiresWriter;

        if (reqOpts.borrowed_body) |body| {
            try req.setBorrowedBody(body);
        }

        if (reqOpts.borrowed_body_segments) |segments| {
            try req.setBorrowedBodySegments(segments);
        }

        if (reqOpts.json) |json_body| {
            try req.setJson(json_body);
        }

        // Request compressed responses unless the caller already set Accept-Encoding.
        if (!req.headers.contains(HeaderName.ACCEPT_ENCODING)) {
            try req.headers.set(HeaderName.ACCEPT_ENCODING, "gzip, deflate");
        }

        const cookies_enabled = routed == null and requestCookiesEnabled(self.config, reqOpts);
        if (cookies_enabled) try self.attachCookies(&req);

        for (self.interceptors.items) |interceptor| {
            if (interceptor.request_fn) |f| {
                try f(&req, interceptor.context);
            }
        }

        var response = try self.executeRequest(
            &req,
            reqOpts.timeout_ms,
            deadline_ms,
            reqOpts.cancellation orelse self.config.request_cancellation,
        );
        var response_owned = true;
        errdefer if (response_owned) response.deinit();

        if (cookies_enabled) try self.storeCookies(&response);

        for (self.interceptors.items) |interceptor| {
            if (interceptor.response_fn) |f| {
                try f(&response, interceptor.context);
            }
        }

        const should_follow = routed == null and self.config.request_origin == null and reqOpts.body_stream == null and (reqOpts.follow_redirects orelse
            self.config.redirect_policy.follow_redirects);
        if (should_follow and response.isRedirect()) {
            if (depth >= self.config.redirect_policy.max_redirects) {
                return error.TooManyRedirects;
            }

            const location = response.headers.get(HeaderName.LOCATION) orelse {
                return error.InvalidResponse;
            };

            const next_url = try self.resolveRedirectUrl(req.uri, location);
            defer self.allocator.free(next_url);

            const next_method = self.config.redirect_policy.getRedirectMethod(response.status.code, req.method);
            // Release this hop before following; a continuation error must
            // not run cleanup again on the already released response.
            response.deinit();
            response_owned = false;
            // A precondition/idempotency key on this target need not protect
            // the redirect destination. Its caller must admit replay there.
            var next_options = reqOpts;
            next_options.replay_safe = false;
            return self.requestInternal(next_method, next_url, next_options, depth + 1, deadline_ms);
        }

        return response;
    }

    fn requestToWriterInternal(
        self: *Self,
        method: types.Method,
        url: []const u8,
        reqOpts: RequestOptions,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        depth: u32,
        deadline_ms: ?i64,
    ) !Response {
        try ensureRequestDeadline(self.io, deadline_ms);
        const owned_url = if (self.config.base_url) |base|
            try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ base, url })
        else
            null;
        defer if (owned_url) |u| self.allocator.free(u);
        const full_url = owned_url orelse url;

        const routed = try self.effectiveRouteAlloc(full_url, depth);
        defer if (routed) |target| if (target.owned) |owned| self.allocator.free(owned);
        var req = try Request.init(self.allocator, method, if (routed) |target| target.url else full_url);
        defer req.deinit();
        req.max_response_size = reqOpts.max_response_size;
        req.max_retries = reqOpts.max_retries;
        req.replay_safe = reqOpts.replay_safe;
        req.attempt_observer = reqOpts.attempt_observer orelse self.config.attempt_observer;
        req.attempt_result_observer = reqOpts.attempt_result_observer orelse self.config.attempt_result_observer;
        req.remaining_timeout_header = reqOpts.remaining_timeout_header;
        req.response_reserve_ms = reqOpts.response_reserve_ms;
        req.delivery_observer = reqOpts.delivery_observer;

        try self.applyRequestHeaders(&req.headers, reqOpts.headers);

        if (routed != null) try bindRequestAuthority(&req);
        if (shouldSendConnectionClose(self.config) and !req.headers.contains(HeaderName.CONNECTION)) {
            try req.headers.set(HeaderName.CONNECTION, "close");
        }

        if (@intFromBool(reqOpts.body != null) +
            @intFromBool(reqOpts.borrowed_body != null) +
            @intFromBool(reqOpts.body_stream != null) +
            @intFromBool(reqOpts.borrowed_body_segments != null) +
            @intFromBool(reqOpts.json != null) > 1)
            return error.ConflictingRequestBodies;
        if (reqOpts.body) |body| {
            try req.setBody(body);
        }

        if (reqOpts.body_stream) |source| try req.setBodyStream(source);

        if (reqOpts.borrowed_body) |body| {
            try req.setBorrowedBody(body);
        }

        if (reqOpts.borrowed_body_segments) |segments| {
            try req.setBorrowedBodySegments(segments);
        }

        if (reqOpts.json) |json_body| {
            try req.setJson(json_body);
        }

        if (!req.headers.contains(HeaderName.ACCEPT_ENCODING)) {
            try req.headers.set(HeaderName.ACCEPT_ENCODING, "gzip, deflate");
        }

        const cookies_enabled = routed == null and requestCookiesEnabled(self.config, reqOpts);
        if (cookies_enabled) try self.attachCookies(&req);

        for (self.interceptors.items) |interceptor| {
            if (interceptor.request_fn) |f| {
                try f(&req, interceptor.context);
            }
        }

        var response = try self.executeRequestToWriter(
            &req,
            reqOpts.timeout_ms,
            deadline_ms,
            writer,
            progress_cb,
            progress_ctx,
            reqOpts.cancellation orelse self.config.request_cancellation,
        );
        var response_owned = true;
        errdefer if (response_owned) response.deinit();

        if (cookies_enabled) try self.storeCookies(&response);

        for (self.interceptors.items) |interceptor| {
            if (interceptor.response_fn) |f| {
                try f(&response, interceptor.context);
            }
        }

        const should_follow = routed == null and self.config.request_origin == null and reqOpts.body_stream == null and (reqOpts.follow_redirects orelse
            self.config.redirect_policy.follow_redirects);
        if (should_follow and response.isRedirect()) {
            if (depth >= self.config.redirect_policy.max_redirects) {
                return error.TooManyRedirects;
            }

            const location = response.headers.get(HeaderName.LOCATION) orelse {
                return error.InvalidResponse;
            };

            const next_url = try self.resolveRedirectUrl(req.uri, location);
            defer self.allocator.free(next_url);

            const next_method = self.config.redirect_policy.getRedirectMethod(response.status.code, req.method);
            // Release this hop before following; a continuation error must
            // not run cleanup again on the already released response.
            response.deinit();
            response_owned = false;
            var next_options = reqOpts;
            next_options.replay_safe = false;
            return self.requestToWriterInternal(next_method, next_url, next_options, writer, progress_cb, progress_ctx, depth + 1, deadline_ms);
        }

        return response;
    }

    /// Executes the actual HTTP request.
    fn executeRequest(self: *Self, req: *Request, timeout_override_ms: ?u64, deadline_ms: ?i64, cancellation: ?CancellationToken) !Response {
        if (cancellation) |signal| if (signal.isCancelled()) return error.Cancelled;
        try ensureRequestDeadline(self.io, deadline_ms);
        var interrupt: RequestInterrupt = .{ .external_cancellation = cancellation };
        if (deadline_ms == null and cancellation == null)
            return self.executeRequestWithRetries(req, timeout_override_ms, deadline_ms, &interrupt);

        // The caller already waits for the network task. Park it on the
        // completion word with the original deadline instead of reserving a
        // second worker for the watchdog. Keep DNS and connect cancellable
        // even before a socket is available to interrupt.
        const Result = union(enum) { request: anyerror!Response };
        const Task = struct {
            fn run(client: *Self, request_value: *Request, socket_timeout: ?u64, deadline: ?i64, control: *RequestInterrupt, done: *std.atomic.Value(u32)) anyerror!Response {
                defer stopRequestWatchdog(client.io, done, control.external_cancellation);
                return client.executeRequestWithRetries(request_value, socket_timeout, deadline, control);
            }
        };
        var done = std.atomic.Value(u32).init(0);
        var buffer: [1]Result = undefined;
        var select = Io.Select(Result).init(self.io, &buffer);
        var admission = TaskAdmission.init(self.io, deadline_ms, cancellation);
        try admission.concurrent(&select, .request, Task.run, .{ self, req, timeout_override_ms, deadline_ms, &interrupt, &done });
        const result = wait: {
            errdefer {
                interrupt.cancel(self.io);
                while (select.cancel()) |late| {
                    if (late.request) |value| {
                        var response = value;
                        response.deinit();
                    } else |_| {}
                }
            }
            switch (try waitForRequestDeadline(self.io, &done, cancellation, deadline_ms)) {
                .timed_out => return error.Timeout,
                .cancelled => return error.Cancelled,
                .stopped => {
                    if (cancellation) |signal| if (signal.isCancelled()) return error.Cancelled;
                    // Cancellation of the waiting task also stops a futex wait.
                    if (done.load(.acquire) == 0) return error.Canceled;
                },
            }
            // Completion is signaled just before the task publishes its result.
            // Join before releasing any request-owned memory.
            break :wait try select.await();
        };
        select.cancelDiscard();
        if (cancellation) |signal| if (signal.isCancelled()) {
            if (result.request) |value| {
                var response = value;
                response.deinit();
            } else |_| {}
            return error.Cancelled;
        };
        return result.request;
    }

    fn executeRequestWithRetries(self: *Self, req: *Request, timeout_override_ms: ?u64, deadline_ms: ?i64, interrupt: *RequestInterrupt) !Response {
        const policy = self.config.retry_policy;
        const max_retries = @min(req.max_retries orelse policy.max_retries, policy.max_retries);
        const can_retry_method = req.replay_safe or (!policy.retry_only_idempotent) or req.method.isIdempotent();

        var attempt: u32 = 0;
        while (true) {
            if (interrupt.isCancellationRequested()) return error.Cancelled;
            var res = self.executeRequestOnce(req, timeout_override_ms, deadline_ms, interrupt) catch |err| {
                if (interrupt.isCancellationRequested()) return error.Cancelled;
                // Socket and Io.Reader adapters may need to translate a
                // cancellation into their narrower transport error set. They
                // re-publish the task cancellation before doing so; consume
                // that signal here so a caller never observes RecvFailed,
                // SendFailed, or InvalidResponse for its own Future cancel.
                self.io.checkCancel() catch return error.Canceled;
                ensureRequestDeadline(self.io, deadline_ms) catch return error.Timeout;
                const safe_unsent = isSafeUnsentRetryError(err);
                const replayable_transport = policy.retry_on_connection_error and
                    can_retry_method and isRetryableTransportError(err);
                if ((safe_unsent or replayable_transport) and
                    attempt < max_retries)
                {
                    attempt += 1;
                    const delay_ms = policy.calculateDelay(attempt);
                    if (delay_ms > 0) {
                        try self.io.sleep(Io.Duration.fromMilliseconds(@intCast(delay_ms)), .awake);
                    }
                    continue;
                }
                return err;
            };

            if (can_retry_method and attempt < max_retries and policy.shouldRetryStatus(res.status.code)) {
                res.deinit();
                attempt += 1;
                const delay_ms = policy.calculateDelay(attempt);
                if (delay_ms > 0) {
                    try self.io.sleep(Io.Duration.fromMilliseconds(@intCast(delay_ms)), .awake);
                }
                continue;
            }

            return res;
        }
    }

    fn executeRequestToWriter(
        self: *Self,
        req: *Request,
        timeout_override_ms: ?u64,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        cancellation: ?CancellationToken,
    ) !Response {
        if (cancellation) |signal| return self.executeRequestToWriterCancellable(req, timeout_override_ms, deadline_ms, writer, progress_cb, progress_ctx, signal);
        try ensureRequestDeadline(self.io, deadline_ms);
        var interrupt: RequestInterrupt = .{};
        if (deadline_ms == null) return self.executeRequestToWriterWithRetries(req, timeout_override_ms, deadline_ms, writer, progress_cb, progress_ctx, &interrupt);

        const Writer = @TypeOf(writer);
        const RequestResult = anyerror!Response;
        const SelectResult = union(enum) {
            request: RequestResult,
            watchdog: anyerror!RequestWatchdogOutcome,
        };
        const Task = struct {
            fn requestTask(
                client: *Self,
                request_value: *Request,
                socket_timeout_ms: ?u64,
                request_deadline_ms: ?i64,
                output: Writer,
                callback: ?WriterProgressCallback,
                callback_context: ?*anyopaque,
                request_interrupt: *RequestInterrupt,
            ) RequestResult {
                return client.executeRequestToWriterWithRetries(request_value, socket_timeout_ms, request_deadline_ms, output, callback, callback_context, request_interrupt);
            }

            fn watchdogTask(io: Io, stop: *const std.atomic.Value(u32), deadline: ?i64) anyerror!RequestWatchdogOutcome {
                return waitForRequestDeadline(io, stop, null, deadline);
            }

            fn drainLateResult(result: SelectResult) void {
                switch (result) {
                    .request => |request_result| {
                        if (request_result) |response_value| {
                            var response = response_value;
                            response.deinit();
                        } else |_| {}
                    },
                    .watchdog => {},
                }
            }
        };

        var select_buffer: [2]SelectResult = undefined;
        var select = Io.Select(SelectResult).init(self.io, &select_buffer);
        var watchdog_stop = std.atomic.Value(u32).init(0);
        var admission = TaskAdmission.init(self.io, deadline_ms, null);
        try admission.concurrent(&select, .watchdog, Task.watchdogTask, .{ self.io, &watchdog_stop, deadline_ms });
        admission.concurrent(&select, .request, Task.requestTask, .{ self, req, timeout_override_ms, deadline_ms, writer, progress_cb, progress_ctx, &interrupt }) catch |err| {
            stopRequestWatchdog(self.io, &watchdog_stop, null);
            while (select.cancel()) |late| Task.drainLateResult(late);
            return err;
        };
        errdefer {
            interrupt.cancel(self.io);
            while (select.cancel()) |late| Task.drainLateResult(late);
        }

        const first = try select.await();
        switch (first) {
            .request => |request_result| {
                stopRequestWatchdog(self.io, &watchdog_stop, null);
                select.cancelDiscard();
                return try request_result;
            },
            .watchdog => |watchdog_result| {
                interrupt.cancel(self.io);
                while (select.cancel()) |late| Task.drainLateResult(late);
                return switch (try watchdog_result) {
                    .timed_out => error.Timeout,
                    .cancelled => unreachable,
                    .stopped => error.Canceled,
                };
            },
        }
    }

    fn executeRequestToWriterCancellable(
        self: *Self,
        req: *Request,
        timeout_override_ms: ?u64,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        cancellation: CancellationToken,
    ) !Response {
        if (cancellation.isCancelled()) return error.Cancelled;
        try ensureRequestDeadline(self.io, deadline_ms);
        var interrupt: RequestInterrupt = .{ .external_cancellation = cancellation };
        const Writer = @TypeOf(writer);
        const RequestResult = anyerror!Response;
        const SelectResult = union(enum) {
            request: RequestResult,
            watchdog: anyerror!RequestWatchdogOutcome,
        };
        const Task = struct {
            fn requestTask(client: *Self, request_value: *Request, socket_timeout_ms: ?u64, request_deadline_ms: ?i64, output: Writer, callback: ?WriterProgressCallback, callback_context: ?*anyopaque, request_interrupt: *RequestInterrupt) RequestResult {
                return client.executeRequestToWriterWithRetries(request_value, socket_timeout_ms, request_deadline_ms, output, callback, callback_context, request_interrupt);
            }

            fn watchdogTask(io: Io, stop: *const std.atomic.Value(u32), signal: CancellationToken, deadline: ?i64) anyerror!RequestWatchdogOutcome {
                return waitForRequestDeadline(io, stop, signal, deadline);
            }

            fn drainLateResult(result: SelectResult) void {
                switch (result) {
                    .request => |request_result| if (request_result) |response_value| {
                        var response = response_value;
                        response.deinit();
                    } else |_| {},
                    .watchdog => {},
                }
            }
        };

        var select_buffer: [2]SelectResult = undefined;
        var select = Io.Select(SelectResult).init(self.io, &select_buffer);
        var watchdog_stop = std.atomic.Value(u32).init(0);
        var admission = TaskAdmission.init(self.io, deadline_ms, cancellation);
        try admission.concurrent(&select, .watchdog, Task.watchdogTask, .{ self.io, &watchdog_stop, cancellation, deadline_ms });
        admission.concurrent(&select, .request, Task.requestTask, .{ self, req, timeout_override_ms, deadline_ms, writer, progress_cb, progress_ctx, &interrupt }) catch |err| {
            stopRequestWatchdog(self.io, &watchdog_stop, cancellation);
            while (select.cancel()) |late| Task.drainLateResult(late);
            return err;
        };
        errdefer {
            interrupt.cancel(self.io);
            while (select.cancel()) |late| Task.drainLateResult(late);
        }
        const first = try select.await();
        switch (first) {
            .request => |request_result| {
                stopRequestWatchdog(self.io, &watchdog_stop, cancellation);
                select.cancelDiscard();
                if (cancellation.isCancelled()) {
                    if (request_result) |response_value| {
                        var response = response_value;
                        response.deinit();
                    } else |_| {}
                    return error.Cancelled;
                }
                return try request_result;
            },
            .watchdog => |watchdog_result| {
                interrupt.cancel(self.io);
                while (select.cancel()) |late| Task.drainLateResult(late);
                return switch (try watchdog_result) {
                    .cancelled => error.Cancelled,
                    .timed_out => error.Timeout,
                    .stopped => if (cancellation.isCancelled()) error.Cancelled else error.Canceled,
                };
            },
        }
    }

    fn executeRequestToWriterWithRetries(
        self: *Self,
        req: *Request,
        timeout_override_ms: ?u64,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        interrupt: *RequestInterrupt,
    ) !Response {
        // Once a generic writer observes bytes, replaying the request can
        // duplicate or corrupt caller-owned output. Without transactional
        // writer semantics there is no safe way to distinguish a pre-send
        // failure from a partially committed response, so this API performs
        // exactly one attempt.
        if (interrupt.isCancellationRequested()) return error.Cancelled;
        return self.executeRequestToWriterOnce(
            req,
            timeout_override_ms,
            deadline_ms,
            writer,
            progress_cb,
            progress_ctx,
            interrupt,
        ) catch |err| {
            if (interrupt.isCancellationRequested()) return error.Cancelled;
            self.io.checkCancel() catch return error.Canceled;
            ensureRequestDeadline(self.io, deadline_ms) catch return error.Timeout;
            return err;
        };
    }

    fn applyTimeouts(socket: *Socket, recv_ms: u64, send_ms: u64, deadline_ms: ?i64) !void {
        // Always reset pooled sockets so a prior request's shorter absolute
        // deadline cannot leak into the next request.
        //
        // An absolute deadline means the outer request watchdog owns this
        // attempt. It cancels the task and shuts down the published socket,
        // waking blocking I/O. Per-operation Select timers would duplicate
        // that watchdog, consume two executor tasks for every read/write, and
        // can run eagerly before a completed operation is observed when the
        // async lane is saturated.
        if (deadline_ms != null) {
            try socket.setRecvTimeout(0);
            try socket.setSendTimeout(0);
            socket.setRequestDeadline(null);
            return;
        }
        try socket.setRecvTimeout(recv_ms);
        try socket.setSendTimeout(send_ms);
        socket.setRequestDeadline(null);
    }

    fn connectHost(self: *Self, host: []const u8, port: u16, deadline_ms: ?i64) !Socket {
        const timeout_ms = self.config.timeouts.connect_ms;
        // The whole-request task already owns cancellation of DNS/connect.
        // When its deadline is tighter, a nested connect task/watchdog adds
        // concurrency demand without providing an additional timeout bound.
        if (deadline_ms) |deadline| {
            try ensureRequestDeadline(self.io, deadline);
            const remaining_ms: u64 = @intCast(@max(0, deadline - common.milliTimestamp(self.io)));
            if (timeout_ms == 0 or remaining_ms <= timeout_ms)
                return self.connectHostDirect(host, port);
        }
        return self.connectHostWithTimeout(host, port, timeout_ms);
    }

    fn connectHostWithTimeout(self: *Self, host: []const u8, port: u16, timeout_ms: u64) !Socket {
        if (timeout_ms == 0) return self.connectHostDirect(host, port);

        const ConnectResult = anyerror!Socket;
        const SelectResult = union(enum) {
            connect: ConnectResult,
            watchdog: anyerror!RequestWatchdogOutcome,
        };
        const Task = struct {
            fn connectTask(client: *Self, target_host: []const u8, target_port: u16) ConnectResult {
                return client.connectHostDirect(target_host, target_port);
            }

            fn watchdogTask(io: Io, stop: *const std.atomic.Value(u32), deadline: ?i64) anyerror!RequestWatchdogOutcome {
                return waitForRequestDeadline(io, stop, null, deadline);
            }

            fn drainLateResult(result: SelectResult) void {
                switch (result) {
                    .connect => |connect_result| if (connect_result) |socket_value| {
                        var socket = socket_value;
                        socket.close();
                    } else |_| {},
                    .watchdog => {},
                }
            }
        };

        var select_buffer: [2]SelectResult = undefined;
        var select = Io.Select(SelectResult).init(self.io, &select_buffer);
        var watchdog_stop = std.atomic.Value(u32).init(0);
        const connect_deadline_ms = requestDeadlineMs(self.io, timeout_ms);
        var admission = TaskAdmission.init(self.io, connect_deadline_ms, null);
        try admission.concurrent(&select, .watchdog, Task.watchdogTask, .{ self.io, &watchdog_stop, connect_deadline_ms });
        admission.concurrent(&select, .connect, Task.connectTask, .{ self, host, port }) catch |err| {
            stopRequestWatchdog(self.io, &watchdog_stop, null);
            while (select.cancel()) |late| Task.drainLateResult(late);
            return err;
        };
        errdefer while (select.cancel()) |late| Task.drainLateResult(late);

        const first = try select.await();
        switch (first) {
            .connect => |connect_result| {
                stopRequestWatchdog(self.io, &watchdog_stop, null);
                select.cancelDiscard();
                return try connect_result;
            },
            .watchdog => |watchdog_result| {
                while (select.cancel()) |late| Task.drainLateResult(late);
                return switch (try watchdog_result) {
                    .timed_out => error.Timeout,
                    .cancelled, .stopped => unreachable,
                };
            },
        }
    }

    fn connectHostDirect(self: *Self, host: []const u8, port: u16) !Socket {
        var socket = try self.connectHostAddress(host, port);
        // HTTP headers and bodies may be separate writes. Nagle plus delayed
        // ACK otherwise adds a timer per request on persistent H1 sockets.
        // Match H2's existing low-latency policy, including direct/TLS paths.
        socket.setNoDelay(true) catch {};
        return socket;
    }
    fn connectHostAddress(self: *Self, host: []const u8, port: u16) !Socket {
        if (self.config.address_filter != null) {
            const address = try resolveAddressFiltered(self.io, host, port, self.config.address_filter);
            return try Socket.connect(address, self.io);
        }
        if (!self.config.cache_resolved_addresses) {
            return try Socket.connectHost(host, port, self.io);
        }

        var key_buffer: [HostName.max_len + 8]u8 = undefined;
        const key = std.fmt.bufPrint(&key_buffer, "{s}:{d}", .{ host, port }) catch
            return error.InvalidHostName;
        if (self.cachedResolvedAddress(key)) |address| {
            if (Socket.connect(address, self.io)) |socket| return socket else |_| {
                self.removeCachedResolvedAddress(key);
            }
        }

        const connected = try Socket.connectHostResolved(host, port, self.io);
        self.cacheResolvedAddress(key, connected.address) catch {};
        return connected.socket;
    }

    fn cachedResolvedAddress(self: *Self, key: []const u8) ?Address {
        self.resolved_addresses_mutex.lockUncancelable(self.io);
        defer self.resolved_addresses_mutex.unlock(self.io);
        return self.resolved_addresses.get(key);
    }

    fn removeCachedResolvedAddress(self: *Self, key: []const u8) void {
        self.resolved_addresses_mutex.lockUncancelable(self.io);
        const removed = self.resolved_addresses.fetchRemove(key);
        self.resolved_addresses_mutex.unlock(self.io);
        if (removed) |entry| self.allocator.free(entry.key);
    }

    fn cacheResolvedAddress(self: *Self, key: []const u8, address: Address) !void {
        const owned_key = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned_key);

        self.resolved_addresses_mutex.lockUncancelable(self.io);
        defer self.resolved_addresses_mutex.unlock(self.io);
        const result = try self.resolved_addresses.getOrPut(self.allocator, owned_key);
        if (result.found_existing) {
            self.allocator.free(owned_key);
        } else {
            result.key_ptr.* = owned_key;
        }
        result.value_ptr.* = address;
    }

    fn responseSizeLimit(self: *const Self, req: *const Request) usize {
        return @min(req.max_response_size orelse self.config.max_response_size, self.config.max_response_size);
    }

    fn responseSizeLimitForStatus(self: *const Self, success_limit: usize, status: u16) usize {
        if (status >= 400 and status < 600) {
            if (self.config.max_error_response_size) |limit|
                return @min(limit, self.config.max_response_size);
        }
        return success_limit;
    }

    fn checkedResponseSize(current: usize, incoming: usize, limit: usize) !usize {
        if (current > limit or incoming > limit - current)
            return error.ResponseTooLarge;
        return current + incoming;
    }

    fn normalizeH2ResponseError(err: anyerror) anyerror {
        return switch (err) {
            error.StreamDataOverflow => error.ResponseTooLarge,
            error.H2PreSendTimeout => error.Timeout,
            else => err,
        };
    }

    fn configureH2ResponseStream(self: *const Self, stream: *Stream, req: *const Request) void {
        stream.max_data_size = self.responseSizeLimit(req);
        stream.max_error_data_size = if (self.config.max_error_response_size) |limit|
            @min(limit, self.config.max_response_size)
        else
            null;
    }

    /// Allocates and publishes a locally initiated stream while holding the
    /// same mutex used by the receive loop and stream teardown. A pooled H2
    /// connection is intentionally shared by concurrent callers, so both the
    /// next-stream-id counter and the unmanaged stream map require this lock.
    fn createH2ResponseStream(self: *const Self, h2: *H2Connection, req: *const Request) !*Stream {
        h2.write_mutex.lockUncancelable(self.io);
        defer h2.write_mutex.unlock(self.io);
        if (h2.transport_closed or h2.goaway_received.load(.acquire)) return error.ConnectionClosed;
        const stream = try h2.stream_manager.createStream();
        self.configureH2ResponseStream(stream, req);
        return stream;
    }

    fn mayRetryConnectionError(err: anyerror) bool {
        // Local response-policy failures are deterministic. Retrying them
        // wastes bandwidth and, for writer requests, could duplicate output.
        return err != error.ResponseTooLarge;
    }

    fn observeAttemptResult(self: *Self, req: *Request, started: ?i96, result: ?*const Response, err: ?anyerror) void {
        if (req.attempt_result_observer) |sink| {
            const elapsed = Io.Clock.awake.now(self.io).nanoseconds -| started.?;
            if (req.attempt_report_request == null) {
                var nonce: [16]u8 = undefined;
                self.io.random(&nonce);
                req.attempt_report_request = std.mem.readInt(u128, &nonce, .little);
            }
            req.attempt_report_number +|= 1;
            sink.record(sink.context, .{ .request = req.attempt_report_request.?, .number = req.attempt_report_number }, @intCast(std.math.clamp(elapsed, 0, std.math.maxInt(u64))), result, err);
        }
    }

    fn executeRequestOnce(self: *Self, req: *Request, timeout_override_ms: ?u64, deadline_ms: ?i64, interrupt: *RequestInterrupt) !Response {
        const observer = req.attempt_observer;
        if (observer) |hook| try hook.before(hook.ptr, .{
            .io = self.io,
            .deadline_ms = deadline_ms,
            .cancellation_ptr = interrupt,
            .is_cancelled = attemptCancelled,
            .body_bytes = req.bodyLen(),
            .output_tokens = hook.output_tokens,
        });
        const started = if (req.attempt_result_observer != null) Io.Clock.awake.now(self.io).nanoseconds else null;
        var response = self.executeRequestOnceUnobserved(req, timeout_override_ms, deadline_ms, interrupt) catch |err| {
            self.observeAttemptResult(req, started, null, err);
            if (observer) |hook| hook.after(hook.ptr, null);
            return err;
        };
        if (observer) |hook| hook.after(hook.ptr, &response);
        self.observeAttemptResult(req, started, &response, null);
        return response;
    }

    fn attemptCancelled(ptr: *const anyopaque) bool {
        const interrupt: *const RequestInterrupt = @ptrCast(@alignCast(ptr));
        return @constCast(interrupt).isCancellationRequested();
    }

    // Called at the wire boundary, after connection setup and send-lock waits.
    fn prepareRequestSend(self: *Self, req: *Request, deadline_ms: ?i64) !void {
        try ensureRequestDeadline(self.io, deadline_ms);
        if (req.remaining_timeout_header) |name| if (deadline_ms) |deadline| {
            const now = @divFloor(Io.Clock.awake.now(self.io).nanoseconds, std.time.ns_per_ms);
            const remaining: u64 = @intCast(@max(1, @as(i96, deadline) - now));
            var buffer: [20]u8 = undefined;
            const forwarded = remaining - @min(req.response_reserve_ms, remaining / 20);
            try req.headers.set(name, try std.fmt.bufPrint(&buffer, "{d}", .{forwarded}));
        };
    }

    fn checkKeyExchangePolicy(self: *const Self, is_tls: bool) !void {
        if (self.config.tls_key_exchange != self.initial_key_exchange or
            self.config.https_profile != self.initial_https_profile or
            self.config.handshakePolicy() != self.tls_pool.context.key_exchange_policy or
            (self.initial_key_exchange.requiresTls() and !is_tls))
            return error.TlsKeyExchangePolicyMismatch;
    }

    fn executeRequestOnceUnobserved(self: *Self, req: *Request, timeout_override_ms: ?u64, deadline_ms: ?i64, interrupt: *RequestInterrupt) !Response {
        try ensureRequestDeadline(self.io, deadline_ms);
        try self.checkKeyExchangePolicy(req.uri.isTls());
        const host = req.uri.host orelse return error.InvalidUri;
        const port = req.uri.effectivePort();
        // Use request_ms as a fallback ceiling for socket timeouts when the
        // specific read/write timeouts are not set via per-request override.
        const timeout_ms = timeout_override_ms orelse blk: {
            if (self.config.timeouts.request_ms > 0) break :blk self.config.timeouts.request_ms;
            break :blk self.config.timeouts.read_ms;
        };
        const write_timeout_ms = timeout_override_ms orelse blk: {
            if (self.config.timeouts.request_ms > 0) break :blk self.config.timeouts.request_ms;
            break :blk self.config.timeouts.write_ms;
        };

        // HTTP/2 "prior knowledge" path (RFC 7540 §3.4).
        // Reuses a pooled connection per host when available.
        if (shouldUseHttp2(self.config)) {
            const is_tls = req.uri.isTls();
            var lease = try self.getOrCreateH2Conn(host, port, is_tls, deadline_ms, interrupt);
            defer lease.release();
            const entry = lease.entry;
            const result = self.executeH2OnPooled(entry, req, deadline_ms, interrupt) catch |err| {
                // Only mark the connection broken for transport/framing errors.
                // Stream-level errors (MaxConcurrentStreamsExceeded, ContentLengthMismatch,
                // StreamDataOverflow) don't indicate a bad connection — other streams
                // may still be healthy.
                switch (err) {
                    // A caller cancellation only reset its own stream. The
                    // shared H2 connection remains usable by other requests.
                    error.Cancelled,
                    // This request expired before HEADERS publication. Other
                    // streams and the connection's transport remain healthy.
                    error.H2PreSendTimeout,
                    error.MaxConcurrentStreamsExceeded,
                    error.ContentLengthMismatch,
                    error.StreamDataOverflow,
                    => {},
                    else => entry.broken.store(true, .release),
                }
                if (interrupt.isCancellationRequested()) return error.Cancelled;
                return normalizeH2ResponseError(err);
            };
            // Mark broken if peer sent GOAWAY — next request gets a fresh connection.

            return result;
        }

        if (req.uri.isTls()) {
            if (shouldPoolHttp1(self.config)) {
                var tls_conn = try acquirePreparedConnection(TlsConnection, &self.tls_pool, self, self.io, host, port, deadline_ms, interrupt, timeout_ms, write_timeout_ms);
                var ok = false;
                defer {
                    if (ok) self.tls_pool.releaseConnection(tls_conn) else self.tls_pool.evictConnection(tls_conn);
                }

                try interrupt.publish(&tls_conn.socket, self.io);
                defer interrupt.clear(&tls_conn.socket, self.io);
                errdefer if (interrupt.isCancellationRequested()) (&tls_conn.socket).abortRequest();
                return self.executeOnTls(&tls_conn.session, req, deadline_ms, &ok);
            }

            // Non-pooled TLS fallback (keep_alive disabled).
            try self.reserveSocket(deadline_ms, interrupt);
            defer self.connection_slots.release();
            var socket = try self.connectHost(host, port, deadline_ms);
            defer socket.close();
            try applyTimeouts(&socket, timeout_ms, write_timeout_ms, deadline_ms);
            try interrupt.publish(&socket, self.io);
            defer interrupt.clear(&socket, self.io);
            errdefer if (interrupt.isCancellationRequested()) (&socket).abortRequest();
            return self.executeOnNewTls(&socket, host, req, deadline_ms);
        }

        if (shouldPoolHttp1(self.config)) {
            var conn = try acquirePreparedConnection(@import("pool.zig").Connection, &self.pool, self, self.io, host, port, deadline_ms, interrupt, timeout_ms, write_timeout_ms);
            var ok = false;
            defer {
                if (ok) self.pool.releaseConnection(conn) else self.pool.evictConnection(conn);
            }

            try interrupt.publish(&conn.socket, self.io);
            defer interrupt.clear(&conn.socket, self.io);
            errdefer if (interrupt.isCancellationRequested()) (&conn.socket).abortRequest();
            return self.executeOnSocket(&conn.socket, req, deadline_ms, &ok);
        }

        try self.reserveSocket(deadline_ms, interrupt);
        defer self.connection_slots.release();
        var socket = try self.connectHost(host, port, deadline_ms);
        defer socket.close();
        try applyTimeouts(&socket, timeout_ms, write_timeout_ms, deadline_ms);
        try interrupt.publish(&socket, self.io);
        defer interrupt.clear(&socket, self.io);
        errdefer if (interrupt.isCancellationRequested()) (&socket).abortRequest();
        return self.executeOnSocket(&socket, req, deadline_ms, null);
    }

    fn executeRequestToWriterOnce(
        self: *Self,
        req: *Request,
        timeout_override_ms: ?u64,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        interrupt: *RequestInterrupt,
    ) !Response {
        if (req.attempt_observer) |hook| try hook.before(hook.ptr, .{
            .io = self.io,
            .deadline_ms = deadline_ms,
            .cancellation_ptr = interrupt,
            .is_cancelled = attemptCancelled,
            .body_bytes = req.bodyLen(),
            .output_tokens = hook.output_tokens,
        });
        const started = if (req.attempt_result_observer != null) Io.Clock.awake.now(self.io).nanoseconds else null;
        var response = self.executeRequestToWriterOnceUnobserved(req, timeout_override_ms, deadline_ms, writer, progress_cb, progress_ctx, interrupt) catch |err| {
            self.observeAttemptResult(req, started, null, err);
            if (req.attempt_observer) |hook| hook.after(hook.ptr, null);
            return err;
        };
        if (req.attempt_observer) |hook| hook.after(hook.ptr, &response);
        self.observeAttemptResult(req, started, &response, null);
        return response;
    }

    fn executeRequestToWriterOnceUnobserved(
        self: *Self,
        req: *Request,
        timeout_override_ms: ?u64,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        interrupt: *RequestInterrupt,
    ) !Response {
        try self.checkKeyExchangePolicy(req.uri.isTls());
        const host = req.uri.host orelse return error.InvalidUri;
        const port = req.uri.effectivePort();
        const timeout_ms = timeout_override_ms orelse blk: {
            if (self.config.timeouts.request_ms > 0) break :blk self.config.timeouts.request_ms;
            break :blk self.config.timeouts.read_ms;
        };
        const write_timeout_ms = timeout_override_ms orelse blk: {
            if (self.config.timeouts.request_ms > 0) break :blk self.config.timeouts.request_ms;
            break :blk self.config.timeouts.write_ms;
        };

        if (req.body_stream == null and shouldUseHttp2(self.config)) {
            var res = try self.executeRequestOnceUnobserved(req, timeout_override_ms, deadline_ms, interrupt);
            errdefer res.deinit();
            if (!res.isRedirect()) try notifyStreamingWriterResponse(writer, res);
            try writeBufferedBody(&res, writer, progress_cb, progress_ctx);
            return res;
        }

        try ensureRequestDeadline(self.io, deadline_ms);

        if (req.uri.isTls()) {
            if (shouldPoolHttp1(self.config)) {
                var tls_conn = try acquirePreparedConnection(TlsConnection, &self.tls_pool, self, self.io, host, port, deadline_ms, interrupt, timeout_ms, write_timeout_ms);
                var ok = false;
                defer {
                    if (ok) self.tls_pool.releaseConnection(tls_conn) else self.tls_pool.evictConnection(tls_conn);
                }

                try interrupt.publish(&tls_conn.socket, self.io);
                defer interrupt.clear(&tls_conn.socket, self.io);
                errdefer if (interrupt.isCancellationRequested()) (&tls_conn.socket).abortRequest();
                return self.executeOnTlsToWriter(&tls_conn.session, req, deadline_ms, writer, progress_cb, progress_ctx, &ok);
            }

            try self.reserveSocket(deadline_ms, interrupt);
            defer self.connection_slots.release();
            var socket = try self.connectHost(host, port, deadline_ms);
            defer socket.close();
            try applyTimeouts(&socket, timeout_ms, write_timeout_ms, deadline_ms);
            try interrupt.publish(&socket, self.io);
            defer interrupt.clear(&socket, self.io);
            errdefer if (interrupt.isCancellationRequested()) (&socket).abortRequest();
            return self.executeOnNewTlsToWriter(&socket, host, req, deadline_ms, writer, progress_cb, progress_ctx);
        }

        if (shouldPoolHttp1(self.config)) {
            var conn = try acquirePreparedConnection(@import("pool.zig").Connection, &self.pool, self, self.io, host, port, deadline_ms, interrupt, timeout_ms, write_timeout_ms);
            var ok = false;
            defer {
                if (ok) self.pool.releaseConnection(conn) else self.pool.evictConnection(conn);
            }

            try interrupt.publish(&conn.socket, self.io);
            defer interrupt.clear(&conn.socket, self.io);
            errdefer if (interrupt.isCancellationRequested()) (&conn.socket).abortRequest();
            return self.executeOnSocketToWriter(&conn.socket, req, deadline_ms, writer, progress_cb, progress_ctx, &ok);
        }

        try self.reserveSocket(deadline_ms, interrupt);
        defer self.connection_slots.release();
        var socket = try self.connectHost(host, port, deadline_ms);
        defer socket.close();
        try applyTimeouts(&socket, timeout_ms, write_timeout_ms, deadline_ms);
        try interrupt.publish(&socket, self.io);
        defer interrupt.clear(&socket, self.io);
        errdefer if (interrupt.isCancellationRequested()) (&socket).abortRequest();
        return self.executeOnSocketToWriter(&socket, req, deadline_ms, writer, progress_cb, progress_ctx, null);
    }

    /// Sends request and reads response over a plain TCP socket.
    /// If `keep_alive_out` is non-null, sets it based on the response's keep-alive header.
    fn executeOnSocket(self: *Self, socket: *Socket, req: *Request, deadline_ms: ?i64, keep_alive_out: ?*bool) !Response {
        try self.prepareRequestSend(req, deadline_ms);
        const request_head = try serializeRequestHeadAlloc(self.allocator, req);
        defer self.allocator.free(request_head);
        req.notifySend();
        try socket.sendAll(request_head);
        try req.writeBody(socket);
        const result = try self.readResponse(socket, req.method, self.responseSizeLimit(req));
        if (keep_alive_out) |out| {
            out.* = result.reusable;
        }
        return result.response;
    }

    fn executeOnSocketToWriter(
        self: *Self,
        socket: *Socket,
        req: *Request,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        keep_alive_out: ?*bool,
    ) !Response {
        try self.prepareRequestSend(req, deadline_ms);
        const request_head = try serializeRequestHeadAlloc(self.allocator, req);
        defer self.allocator.free(request_head);
        req.notifySend();
        try socket.sendAll(request_head);
        if (req.body_stream != null) return self.executeDuplex(socket, socket, req, writer, progress_cb, progress_ctx);
        try req.writeBody(socket);
        const result = try self.readResponseToWriter(
            socket,
            req.method,
            self.responseSizeLimit(req),
            writer,
            progress_cb,
            progress_ctx,
        );
        if (keep_alive_out) |out| {
            out.* = result.reusable;
        }
        return result.response;
    }

    /// Sends request and reads response over an established TLS session.
    /// If `keep_alive_out` is non-null, sets it based on the response's keep-alive header.
    fn executeOnTls(self: *Self, session: *TlsSession, req: *Request, deadline_ms: ?i64, keep_alive_out: ?*bool) !Response {
        try self.prepareRequestSend(req, deadline_ms);
        const request_head = try serializeRequestHeadAlloc(self.allocator, req);
        defer self.allocator.free(request_head);
        const w = try session.getWriter();
        req.notifySend();
        try w.writeAll(request_head);
        try req.writeBody(w);
        try session.flush();
        const result = try self.readResponse(session, req.method, self.responseSizeLimit(req));
        if (keep_alive_out) |out| {
            out.* = result.reusable;
        }
        return result.response;
    }

    fn executeOnTlsToWriter(
        self: *Self,
        session: *TlsSession,
        req: *Request,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
        keep_alive_out: ?*bool,
    ) !Response {
        try self.prepareRequestSend(req, deadline_ms);
        const request_head = try serializeRequestHeadAlloc(self.allocator, req);
        defer self.allocator.free(request_head);
        const w = try session.getWriter();
        req.notifySend();
        try w.writeAll(request_head);
        if (req.body_stream != null) {
            try session.flush();
            return self.executeDuplex(session, w, req, writer, progress_cb, progress_ctx);
        }
        try req.writeBody(w);
        try session.flush();
        const result = try self.readResponseToWriter(
            session,
            req.method,
            self.responseSizeLimit(req),
            writer,
            progress_cb,
            progress_ctx,
        );
        if (keep_alive_out) |out| {
            out.* = result.reusable;
        }
        return result.response;
    }

    /// The request source and response sink are borrowed until both tasks are
    /// joined. Cancellation tears down blocked uploads on early peer responses.
    fn executeDuplex(self: *Self, transport: anytype, output: anytype, req: *Request, writer: anytype, progress_cb: ?WriterProgressCallback, progress_ctx: ?*anyopaque) !Response {
        const Upload = struct {
            fn run(source: Request.BodyStream, target: @TypeOf(output), connection: @TypeOf(transport), failure: *?anyerror) Io.Cancelable!void {
                send(source, target, connection) catch |err| {
                    failure.* = err;
                    if (source.on_abort) |notify| notify(source.context, err);
                    if (comptime @TypeOf(connection) == *TlsSession) {
                        if (connection.socket) |socket| socket.abortRequest();
                    } else connection.abortRequest();
                };
            }
            fn send(source: Request.BodyStream, target: @TypeOf(output), connection: @TypeOf(transport)) !void {
                var chunk: [16384]u8 = undefined;
                while (true) {
                    const count = try source.read(source.context, &chunk);
                    if (count > chunk.len) return error.InvalidRequestBody;
                    if (count == 0) break;
                    var header: [32]u8 = undefined;
                    try target.writeAll(try std.fmt.bufPrint(&header, "{x}\r\n", .{count}));
                    try target.writeAll(chunk[0..count]);
                    try target.writeAll("\r\n");
                    if (comptime @TypeOf(connection) == *TlsSession) try connection.flush();
                }
                try target.writeAll("0\r\n\r\n");
                if (comptime @TypeOf(connection) == *TlsSession) try connection.flush();
            }
        };
        var failure: ?anyerror = null;
        var group: Io.Group = .init;
        try group.concurrent(self.io, Upload.run, .{ req.body_stream.?, output, transport, &failure });
        defer group.cancel(self.io);
        const result = try self.readResponseToWriter(transport, req.method, self.responseSizeLimit(req), writer, progress_cb, progress_ctx);
        // Cancel and join even when the peer terminates before upload EOF.
        group.cancel(self.io);
        if (failure) |err| if (err != error.Canceled and err != error.Cancelled) {
            var response = result.response;
            response.deinit();
            return err;
        };
        return result.response;
    }

    /// Creates a new TLS session on a socket and executes a request.
    fn executeOnNewTls(self: *Self, socket: *Socket, host: []const u8, req: *Request, deadline_ms: ?i64) !Response {
        var tls_cfg = if (self.config.verify_ssl) TlsConfig.init(self.allocator) else TlsConfig.insecure(self.allocator);
        tls_cfg.ca_file = self.config.tls_ca_file;
        tls_cfg.key_exchange_policy = self.tls_pool.context.key_exchange_policy;
        tls_cfg.handshake_observer = self.config.tls_handshake_observer;
        var session = TlsSession.init(tls_cfg, self.io);
        defer session.deinit();
        session.attachSocket(socket);
        try session.handshake(host);
        return self.executeOnTls(&session, req, deadline_ms, null);
    }

    fn executeOnNewTlsToWriter(
        self: *Self,
        socket: *Socket,
        host: []const u8,
        req: *Request,
        deadline_ms: ?i64,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !Response {
        var tls_cfg = if (self.config.verify_ssl) TlsConfig.init(self.allocator) else TlsConfig.insecure(self.allocator);
        tls_cfg.ca_file = self.config.tls_ca_file;
        tls_cfg.key_exchange_policy = self.tls_pool.context.key_exchange_policy;
        tls_cfg.handshake_observer = self.config.tls_handshake_observer;
        var session = TlsSession.init(tls_cfg, self.io);
        defer session.deinit();
        session.attachSocket(socket);
        try session.handshake(host);
        return self.executeOnTlsToWriter(&session, req, deadline_ms, writer, progress_cb, progress_ctx, null);
    }

    fn watchH2Setup(io: Io, deadline_ms: i64, socket: *Socket) void {
        const remaining = deadline_ms - common.milliTimestamp(io);
        if (remaining > 0) io.sleep(.fromMilliseconds(remaining), .awake) catch return;
        socket.shutdown();
    }

    fn finishH2Handshake(self: *Self, entry: *H2PoolEntry, host: []const u8) !void {
        if (entry.is_tls) {
            try entry.session.handshake(host);
            const writer: H2TlsWriter = .{ .session = &entry.session };
            try entry.h2.sendClientPreface(writer);
            try self.exchangeH2Settings(&entry.h2, try entry.session.getReader(), writer);
        } else {
            try entry.h2.sendClientPreface(&entry.socket);
            try self.exchangeH2Settings(&entry.h2, &entry.socket, &entry.socket);
        }
    }

    fn evictIdleSocket(self: *Self) bool {
        if (self.pool.evictOneIdle() or self.tls_pool.evictOneIdle()) return true;
        self.h2_mutex.lockUncancelable(self.io);
        var it = self.h2_conns.iterator();
        const removed = while (it.next()) |item| {
            if (item.value_ptr.*.active_requests == 0)
                break self.h2_conns.fetchRemove(item.key_ptr.*);
        } else null;
        self.h2_mutex.unlock(self.io);
        if (removed) |item| {
            self.destroyH2Entry(item.value);
            self.allocator.free(item.key);
            return true;
        }
        return false;
    }

    fn waitForSocket(self: *Self, generation: u32, deadline_ms: ?i64) !void {
        if (self.evictIdleSocket()) return;
        try waitForPoolChange(self.io, &self.connection_slots.generation, generation, deadline_ms);
    }

    fn reserveSocket(self: *Self, deadline_ms: ?i64, interrupt: *const RequestInterrupt) !void {
        while (true) {
            try ensureRequestDeadline(self.io, deadline_ms);
            if (interrupt.isCancellationRequested()) return error.Cancelled;
            if (self.request_gate.isClosed()) return error.ClientClosed;
            const generation = self.connection_slots.generation.load(.acquire);
            if (self.connection_slots.acquire()) return;
            try self.waitForSocket(generation, deadline_ms);
        }
    }

    /// Gets or creates a pooled HTTP/2 connection for the given host:port.
    /// The connection preface and SETTINGS exchange happen once on creation;
    /// subsequent requests reuse the same TCP/TLS + H2Connection state.
    ///
    /// The mutex is held only for map lookups and insertion — not across
    /// blocking I/O (DNS, TCP connect, TLS handshake, SETTINGS exchange).
    /// Concurrent callers share one in-progress handshake per scheme, host and port.
    fn getOrCreateH2Conn(self: *Self, host: []const u8, port: u16, is_tls: bool, request_deadline_ms: ?i64, interrupt: *RequestInterrupt) !H2Lease {
        const deadline_ms = if (requestDeadlineMs(self.io, self.config.timeouts.connect_ms)) |setup|
            @min(request_deadline_ms orelse setup, setup)
        else
            request_deadline_ms;
        var key_buf: [280]u8 = undefined;
        const key = std.fmt.bufPrint(&key_buf, "{s}:{s}:{d}", .{ if (is_tls) "https" else "http", host, port }) catch return error.InvalidUri;
        while (true) {
            try ensureRequestDeadline(self.io, deadline_ms);
            if (interrupt.isCancellationRequested()) return error.Cancelled;
            self.h2_mutex.lockUncancelable(self.io);
            defer self.h2_mutex.unlock(self.io);
            var inline_busy = false;
            if (self.h2_conns.get(key)) |entry| {
                if (!entry.retired and !entry.broken.load(.acquire) and !entry.h2.goaway_received.load(.acquire)) {
                    if (entry.recv_running or entry.active_requests == 0) {
                        entry.active_requests += 1;
                        return .{ .client = self, .entry = entry };
                    }
                    inline_busy = true;
                }
            }
            if (!inline_busy and !self.h2_opening.contains(key)) {
                // The elected caller owns this stack key through deferred removal.
                try self.h2_opening.put(self.allocator, key, {});
                break;
            }
            const generation = self.h2_generation.load(.acquire);
            self.h2_mutex.unlock(self.io);
            {
                defer self.h2_mutex.lockUncancelable(self.io);
                try waitForPoolChange(self.io, &self.h2_generation, generation, deadline_ms);
            }
        }
        defer {
            self.h2_mutex.lockUncancelable(self.io);
            _ = self.h2_opening.remove(key);
            _ = self.h2_generation.fetchAdd(1, .release);
            self.h2_mutex.unlock(self.io);
            self.io.futexWake(u32, &self.h2_generation.raw, std.math.maxInt(u32));
        }
        try self.reserveSocket(deadline_ms, interrupt);
        errdefer self.connection_slots.release();

        // --- Phase 2: Create connection without lock (blocking I/O) ---
        const entry = try self.allocator.create(H2PoolEntry);
        entry.* = .{
            .socket = undefined,
            .session = undefined,
            .h2 = undefined,
            .is_tls = is_tls,
        };
        errdefer self.allocator.destroy(entry);

        const connect_limit = self.config.timeouts.connect_ms;
        const connect_timeout: u64 = if (deadline_ms) |deadline| timeout: {
            const left = deadline - common.milliTimestamp(self.io);
            if (left <= 0) return error.Timeout;
            const ms: u64 = @intCast(left);
            break :timeout if (connect_limit == 0) ms else @min(connect_limit, ms);
        } else connect_limit;
        entry.socket = try self.connectHostWithTimeout(host, port, connect_timeout);
        // Join any workers and retire TLS while the descriptor is still owned.
        errdefer entry.socket.close();
        try interrupt.publish(&entry.socket, self.io);
        var published = true;
        defer if (published) interrupt.clear(&entry.socket, self.io);
        try applyTimeouts(&entry.socket, self.config.timeouts.read_ms, self.config.timeouts.write_ms, deadline_ms);
        entry.socket.setNoDelay(true) catch {};
        entry.socket.setKeepAlive(true) catch {};

        entry.is_tls = is_tls;
        entry.broken.store(false, .release);

        if (is_tls) {
            var tls_cfg = if (self.config.verify_ssl) TlsConfig.init(self.allocator) else TlsConfig.insecure(self.allocator);
            tls_cfg.ca_file = self.config.tls_ca_file;
            tls_cfg.key_exchange_policy = self.tls_pool.context.key_exchange_policy;
            tls_cfg.handshake_observer = self.config.tls_handshake_observer;
            tls_cfg.alpn_protocols = &.{}; // Explicit HTTP/2 prior knowledge.
            entry.session = TlsSession.init(tls_cfg, self.io);
            entry.session.attachSocket(&entry.socket);
        } else {
            // Initialize a dummy session (deinit is safe on un-handshaked session).
            entry.session = TlsSession.init(TlsConfig.init(self.allocator), self.io);
        }
        // Both cleartext and TLS entries own an initialized session here.
        errdefer entry.session.deinit();

        entry.h2 = H2Connection.initClient(self.allocator, self.io);
        entry.h2.max_stream_data_size = self.config.max_response_size;
        entry.io = self.io;
        entry.last_frame_ts.store(common.milliTimestamp(self.io), .release);
        entry.read_idle_timeout_ms = self.config.h2_read_idle_timeout_ms;
        entry.ping_timeout_ms = self.config.h2_ping_timeout_ms;
        errdefer entry.h2.deinit();

        {
            var deadline_watch: ?Io.Future(void) = if (deadline_ms) |deadline|
                try self.io.concurrent(watchH2Setup, .{ self.io, deadline, &entry.socket })
            else
                null;
            defer if (deadline_watch) |*watch| watch.cancel(self.io);
            self.finishH2Handshake(entry, host) catch |err| {
                try ensureRequestDeadline(self.io, deadline_ms);
                return err;
            };
        }

        try ensureRequestDeadline(self.io, deadline_ms);
        interrupt.clear(&entry.socket, self.io);
        published = false;
        if (interrupt.isCancellationRequested()) return error.Cancelled;
        try entry.socket.setRecvTimeout(0);
        try entry.socket.setSendTimeout(self.config.timeouts.write_ms);
        // Spawn background fibers before taking the lock for insertion.
        if (entry.recv_group.concurrent(self.io, h2RecvLoopFiber, .{entry})) {
            entry.recv_running = true;
            if (self.config.h2_read_idle_timeout_ms > 0) {
                entry.ping_group.concurrent(self.io, h2PingTimerFiber, .{entry}) catch {};
            }
        } else |_| {}

        errdefer if (entry.recv_running) {
            entry.socket.shutdown();
            entry.recv_group.await(self.io) catch {};
            entry.ping_group.cancel(self.io);
        };

        self.h2_mutex.lockUncancelable(self.io);
        const previous = replace: {
            defer self.h2_mutex.unlock(self.io);
            const slot = try self.h2_conns.getOrPut(self.allocator, key);
            if (!slot.found_existing) {
                slot.key_ptr.* = self.allocator.dupe(u8, key) catch |err| {
                    _ = self.h2_conns.remove(key);
                    return err;
                };
            }
            const stale = if (slot.found_existing) slot.value_ptr.* else null;
            if (stale) |other| {
                // The old lease must own its key independently of the new entry.
                const replacement = try self.allocator.dupe(u8, key);
                other.retired_key = slot.key_ptr.*;
                slot.key_ptr.* = replacement;
                other.retired = true;
                other.broken.store(true, .release);
            }
            slot.value_ptr.* = entry;
            entry.owns_slot = true;
            entry.active_requests = 1;
            break :replace if (stale != null and stale.?.active_requests == 0) stale else null;
        };
        if (previous) |other| self.destroyRetiredH2Entry(other);
        return .{ .client = self, .entry = entry };
    }

    /// The entry owns the descriptor until its final lease and both workers retire.
    fn destroyH2Entry(self: *Self, entry: *H2PoolEntry) void {
        if (entry.recv_running) {
            entry.socket.shutdown();
            entry.recv_group.await(self.io) catch {};
            entry.ping_group.cancel(self.io);
        }
        entry.h2.deinit();
        entry.session.deinit();
        entry.socket.close();
        if (entry.owns_slot) self.connection_slots.release();
        self.allocator.destroy(entry);
    }

    fn destroyRetiredH2Entry(self: *Self, entry: *H2PoolEntry) void {
        const key = entry.retired_key orelse unreachable;
        self.destroyH2Entry(entry);
        self.allocator.free(key);
    }

    fn releaseH2Lease(self: *Self, entry: *H2PoolEntry) void {
        var destroy: ?*H2PoolEntry = null;
        self.h2_mutex.lockUncancelable(self.io);
        std.debug.assert(entry.active_requests > 0);
        entry.active_requests -= 1;
        if (entry.active_requests == 0 and entry.owns_slot) self.connection_slots.notifyAvailable();
        if (!entry.recv_running and entry.active_requests == 0) {
            _ = self.h2_generation.fetchAdd(1, .release);
            self.io.futexWake(u32, &self.h2_generation.raw, std.math.maxInt(u32));
        }
        if (entry.retired and entry.active_requests == 0) destroy = entry;
        self.h2_mutex.unlock(self.io);
        // Teardown may await fibers, and must never run while h2_mutex is held.
        if (destroy) |retired| self.destroyRetiredH2Entry(retired);
    }

    /// Reads frames until the server's initial SETTINGS has been received and ACKed.
    /// Gives up after 64 non-SETTINGS frames to prevent hangs against misbehaving peers.
    fn exchangeH2Settings(self: *Self, h2: *H2Connection, reader: anytype, writer: anytype) !void {
        var settings_received = false;
        var frame_count: u32 = 0;
        while (!settings_received) {
            if (frame_count >= 64) return error.ProtocolError;
            var frame = try h2.readFrame(reader);
            defer frame.deinit(self.allocator);
            frame_count += 1;
            if (frame.header.frame_type == .settings and frame.header.flags & H2Connection.FLAG_ACK == 0) {
                try h2.handleSettings(&frame, writer);
                settings_received = true;
            } else {
                _ = try h2.dispatchFrame(&frame, writer);
            }
        }
    }

    /// Background receive-loop fiber for multiplexed H2 connections.
    /// Drains accepted streams across GOAWAY until the transport closes.
    /// Updates `last_frame_ts` on each frame so the ping timer fiber
    /// can detect idle connections.
    fn h2RecvLoopFiber(entry: *H2PoolEntry) Io.Cancelable!void {
        if (entry.is_tls) {
            const r = entry.session.getReader() catch {
                entry.broken.store(true, .release);
                return;
            };
            const w: H2TlsWriter = .{ .session = &entry.session };
            h2RecvLoop(entry, r, w);
        } else {
            h2RecvLoop(entry, &entry.socket, &entry.socket);
        }
        // h2RecvLoop marks the connection broken on exit.
    }

    fn h2RecvLoop(entry: *H2PoolEntry, reader: anytype, writer: anytype) void {
        // Mark broken BEFORE signaling streams so that retrying request fibers
        // (woken by signalAllStreams) see entry.broken=true and don't reuse
        // this dead connection.
        var last_err: anyerror = error.ConnectionClosed;
        defer entry.h2.signalAllStreams(last_err);
        defer entry.socket.shutdown();
        defer {
            entry.broken.store(true, .release);
        }
        while (true) {
            _ = entry.h2.processOneFrameLocked(reader, writer) catch |err| switch (err) {
                error.ConnectionClosed => return,
                else => {
                    last_err = err;
                    return;
                },
            };
            entry.last_frame_ts.store(common.milliTimestamp(entry.io), .release);
        }
    }

    /// PING health-check fiber. Runs alongside the receive loop.
    /// Sleeps for `read_idle_timeout_ms`, then checks if any frames were
    /// received since the last check. If not, sends a PING and waits for
    /// ACK within `ping_timeout_ms`. On timeout, shuts down the socket to
    /// tear down the connection (similar to Go's http2.Transport health check).
    fn h2PingTimerFiber(entry: *H2PoolEntry) Io.Cancelable!void {
        const idle_ms = entry.read_idle_timeout_ms;
        if (idle_ms == 0) return;

        while (!entry.broken.load(.acquire)) {
            // Sleep for the idle timeout period.
            entry.io.sleep(Io.Duration.fromMilliseconds(@intCast(idle_ms)), .awake) catch return;

            if (entry.broken.load(.acquire)) return;

            // Check if we received any frame during the sleep period.
            const now = common.milliTimestamp(entry.io);
            const since_last = now - entry.last_frame_ts.load(.acquire);
            if (since_last < @as(i64, @intCast(idle_ms))) continue;

            h2PingProbe(entry) catch |err| switch (err) {
                error.ConcurrencyUnavailable => continue,
                else => return,
            };
            // ACK received — connection is alive. Update timestamp.
            entry.last_frame_ts.store(common.milliTimestamp(entry.io), .release);
        }
    }

    fn exchangeH2Ping(entry: *H2PoolEntry, done: *Io.Event) anyerror!void {
        defer done.set(entry.io);
        {
            try entry.h2.write_mutex.lock(entry.io);
            defer entry.h2.write_mutex.unlock(entry.io);
            entry.h2.ping_ack_event.reset();
            const payload = "h2ping\x00\x00".*;
            if (entry.is_tls) {
                try entry.h2.sendPing(H2TlsWriter{ .session = &entry.session }, payload);
            } else {
                try entry.h2.sendPing(&entry.socket, payload);
            }
        }
        try entry.h2.ping_ack_event.wait(entry.io);
    }

    fn h2PingProbe(entry: *H2PoolEntry) !void {
        const io = entry.io;
        const deadline = Io.Clock.Timestamp.fromNow(io, .{ .raw = .fromNanoseconds(@as(i96, entry.ping_timeout_ms) * std.time.ns_per_ms), .clock = .awake });
        var done: Io.Event = .unset;
        // Failure to schedule a probe says nothing about a live connection.
        var exchange = try io.concurrent(exchangeH2Ping, .{ entry, &done });
        // Interrupt the physical write before joining the worker. Only the
        // connection owner closes the descriptor after its leases drain.
        errdefer {
            entry.broken.store(true, .release);
            entry.socket.shutdown();
            entry.h2.notifySendCredit(io);
            exchange.cancel(io) catch {};
        }
        try done.waitTimeout(io, .{ .deadline = deadline });
        if (Io.Clock.Timestamp.now(io, .awake).compare(.gte, deadline)) return error.Timeout;
        try exchange.await(io);
    }

    /// Caller holds the connection write lock. Refresh only after all setup
    /// and lock waits, before HPACK sees the request's remaining budget.
    fn sendH2RequestHead(self: *Self, entry: *H2PoolEntry, req: *Request, stream_id: u31, deadline_ms: ?i64) !void {
        self.prepareRequestSend(req, deadline_ms) catch |err| {
            // Keep expiry during local setup distinct from a Timeout raised
            // by TLS, framing or socket I/O. Only the former preserves the
            // pooled connection; the public boundary still returns Timeout.
            return if (err == error.Timeout) error.H2PreSendTimeout else err;
        };
        // Build request pseudo-headers.
        const method_str = if (req.method == .CUSTOM)
            req.custom_method orelse "CUSTOM"
        else
            req.method.toString();
        const scheme = req.uri.scheme orelse "http";
        var authority_buffer: [264]u8 = undefined;
        const authority = try req.uri.httpAuthority(&authority_buffer);
        var path_buf = std.ArrayListUnmanaged(u8).empty;
        defer path_buf.deinit(self.allocator);
        const alw = arrayListWriter(&path_buf, self.allocator);
        try alw.writeAll(req.uri.path);
        if (req.uri.query) |q| {
            try alw.writeAll("?");
            try alw.writeAll(q);
        }
        const path = path_buf.items;

        var extra = std.ArrayListUnmanaged(hpack.HeaderEntry).empty;
        defer extra.deinit(self.allocator);
        for (req.headers.entries.items) |he| {
            if (std.ascii.eqlIgnoreCase(he.name, "host")) continue;
            if (std.ascii.eqlIgnoreCase(he.name, "connection")) continue;
            if (std.ascii.eqlIgnoreCase(he.name, "transfer-encoding")) continue;
            if (std.ascii.eqlIgnoreCase(he.name, "upgrade")) continue;
            try extra.append(self.allocator, .{ .name = he.name, .value = he.value });
        }

        const h2_headers = try H2Connection.buildRequestHeaders(
            method_str,
            path,
            scheme,
            authority,
            extra.items,
            self.allocator,
        );
        defer self.allocator.free(h2_headers);

        if (entry.is_tls) {
            const writer: H2TlsWriter = .{ .session = &entry.session };
            req.notifySend();
            try entry.h2.sendHeaders(writer, stream_id, h2_headers, !req.hasBody());
        } else {
            req.notifySend();
            try entry.h2.sendHeaders(&entry.socket, stream_id, h2_headers, !req.hasBody());
        }
    }

    /// Executes a request on a pooled H2 connection. Creates a stream, sends
    /// the request, pumps frames until complete, and extracts the response.
    ///
    /// In multiplexed mode (recv_running=true), the background receive fiber
    /// pumps frames while this fiber waits on a per-stream event.
    /// In fallback mode, frames are pumped inline via awaitStreamComplete.
    fn executeH2OnPooled(self: *Self, entry: *H2PoolEntry, req: *Request, deadline_ms: ?i64, interrupt: *RequestInterrupt) !Response {
        const h2 = &entry.h2;
        const stream = self.createH2ResponseStream(h2, req) catch |err| {
            if (err == error.ConnectionClosed) entry.broken.store(true, .release);
            return err;
        };
        const stream_id = stream.id;
        defer if (entry.recv_running) interrupt.clearH2(entry, stream_id, self.io);
        errdefer {
            h2.write_mutex.lockUncancelable(self.io);
            defer h2.write_mutex.unlock(self.io);
            h2.stream_manager.removeStream(stream_id);
        }

        const has_body = req.hasBody();

        if (entry.recv_running) {
            // Multiplexed mode: the background fiber pumps frames while this
            // request waits on synchronization state owned by the stream.

            // Serialize frame writes via the connection's write mutex.
            {
                h2.write_mutex.lockUncancelable(self.io);
                defer h2.write_mutex.unlock(self.io);
                // Cancellation before request HEADERS have reached the wire is
                // local-only: emitting RST_STREAM for an idle stream violates
                // RFC 7540 and can kill the shared connection.
                if (interrupt.isCancellationRequested()) return error.Cancelled;
                const published = h2.stream_manager.getStream(stream_id) orelse
                    return error.ConnectionClosed;
                if (published.stream_error) |err| return normalizeH2ResponseError(err);
                if (published.completed) return error.ConnectionClosed;
                try self.sendH2RequestHead(entry, req, stream_id, deadline_ms);
            }

            // Publish cancellation immediately after HEADERS, before
            // potentially blocking on request-body flow control, so
            // cancellation owns a live stream.
            interrupt.publishH2(entry, stream_id, self.io);

            if (has_body) {
                h2.write_mutex.lockUncancelable(self.io);
                defer h2.write_mutex.unlock(self.io);
                if (entry.is_tls) {
                    const w: H2TlsWriter = .{ .session = &entry.session };
                    try writeBufferedRequestBodyH2(h2, w, stream, req, null);
                } else {
                    try writeBufferedRequestBodyH2(h2, &entry.socket, stream, req, null);
                }
            }

            // Wait for the receive loop to deliver the response.
            try stream.completion_event.wait(self.io);
        } else {
            // The inline owner has the sole lease and is the only frame reader.
            // Interrupt the socket directly so cancellation never mutates its
            // stream map or writes TLS frames concurrently with that reader.
            try interrupt.publish(&entry.socket, self.io);
            defer {
                interrupt.clear(&entry.socket, self.io);
                if (h2.transport_closed or interrupt.isCancellationRequested()) entry.broken.store(true, .release);
            }
            try self.sendH2RequestHead(entry, req, stream_id, deadline_ms);
            const pump: InlineH2Pump = .{ .entry = entry, .read_ms = self.config.timeouts.read_ms, .write_ms = self.config.timeouts.write_ms };
            try entry.socket.setRecvTimeout(pump.read_ms);
            if (entry.is_tls) {
                const writer: H2TlsWriter = .{ .session = &entry.session };
                if (has_body) try writeBufferedRequestBodyH2(h2, writer, stream, req, pump);
                h2.awaitStreamComplete(try entry.session.getReader(), writer, stream_id) catch |err| if (!omitsErrorBody(stream, err)) return err;
            } else {
                if (has_body) try writeBufferedRequestBodyH2(h2, &entry.socket, stream, req, pump);
                h2.awaitStreamComplete(&entry.socket, &entry.socket, stream_id) catch |err| if (!omitsErrorBody(stream, err)) return err;
            }
        }

        // Extract an owned response snapshot while holding the mailbox lock.
        // Cancellation may race the request task after the completion wake,
        // and trailing frames can otherwise invalidate header/body slices.
        defer {
            h2.write_mutex.lockUncancelable(self.io);
            defer h2.write_mutex.unlock(self.io);
            h2.stream_manager.removeStream(stream_id);
        }

        var status_code: ?u16 = null;
        var response_headers = Headers.init(self.allocator);
        errdefer response_headers.deinit();
        var response_body: ?[]u8 = null;
        errdefer if (response_body) |body| self.allocator.free(body);
        var body_omitted = false;

        {
            h2.write_mutex.lockUncancelable(self.io);
            defer h2.write_mutex.unlock(self.io);
            const s = h2.stream_manager.getStream(stream_id) orelse return error.InvalidResponse;
            if (s.stream_error) |err| {
                if (!omitsErrorBody(s, err)) return err;
                // END_STREAM on final headers can also stop a blocked
                // request upload, without discarding any response bytes.
                body_omitted = !s.end_stream_received;
            }

            // Headers were decoded in deliverToMailbox (receive loop) to
            // avoid concurrent HPACK decode races on the shared hpack_ctx.
            const decoded_headers = s.request_headers orelse return error.InvalidResponse;
            for (decoded_headers) |h| {
                if (mem.eql(u8, h.name, ":status")) {
                    status_code = std.fmt.parseInt(u16, h.value, 10) catch return error.InvalidResponse;
                } else if (h.name.len > 0 and h.name[0] != ':') {
                    try response_headers.append(h.name, h.value);
                }
            }

            if (s.data_buf.items.len > 0 and !body_omitted) {
                const limit = self.responseSizeLimitForStatus(self.responseSizeLimit(req), status_code orelse return error.InvalidResponse);
                if (s.data_buf.items.len > limit) return error.ResponseTooLarge;
                response_body = try self.allocator.dupe(u8, s.data_buf.items);
            }
        }

        const code = status_code orelse return error.InvalidResponse;
        var res = Response.init(self.allocator, code);
        res.version = .HTTP_2;
        res.headers.deinit();
        res.headers = response_headers;
        res.body_omitted = body_omitted;

        if (response_body) |body| {
            res.body = body;
            res.body_owned = true;
            response_body = null;
        }

        return res;
    }

    // A peer can reject a POST before granting any upload credit. A stopped
    // upload in that case already has a complete error response in the
    // mailbox. Preserve its headers and do not dispatch a second request.
    fn writeBufferedRequestBodyH2(h2: *H2Connection, writer: anytype, stream: *Stream, req: *const Request, pump: anytype) !void {
        writeRequestBodyH2(h2, writer, stream.id, req, pump) catch |err| {
            if (!omitsErrorBody(stream, err)) return err;
        };
    }

    /// Whether `err` only means that the body of an error response was too long.
    fn omitsErrorBody(stream: *const Stream, err: anyerror) bool {
        // If cancelling this body broke the wire, the inline owner also
        // retires the transport. The completed response is still usable.
        if (!stream.error_limit_selected) return false;
        if (err == error.StreamDataOverflow) return true;
        if (err != error.ConnectionClosed or !stream.completed) return false;
        const terminal = stream.stream_error orelse return false;
        return terminal == error.StreamDataOverflow;
    }

    /// Incremental reader for an HTTP/2 response body.
    /// Reads DATA frame payloads as they arrive from the receive loop.
    pub const H2StreamReader = struct {
        stream: *Stream,
        io: Io,
        h2: *H2Connection,
        entry: *H2PoolEntry,
        data_event: *Io.Event,
        allocator: Allocator,
        lease: ?H2Lease = null,
        request_lease: ?RequestLease = null,
        read_timeout: Io.Timeout = .none,

        /// Reads up to `buf.len` bytes. Blocks until data is available.
        /// Returns 0 at EOF. Returns error.Timeout if no data arrives
        /// within the configured read_timeout.
        pub fn read(self: *H2StreamReader, buf: []u8) !usize {
            while (true) {
                self.h2.write_mutex.lockUncancelable(self.io);
                const avail = self.stream.data_buf.items.len - self.stream.read_offset;
                if (avail > 0) {
                    const n = @min(avail, buf.len);
                    const start = self.stream.read_offset;
                    @memcpy(buf[0..n], self.stream.data_buf.items[start..][0..n]);
                    self.stream.read_offset += n;
                    if (self.stream.read_offset >= Stream.compact_threshold) {
                        self.stream.compactDataBuf();
                    }
                    self.h2.write_mutex.unlock(self.io);
                    return n;
                }
                if (self.stream.stream_error) |err| {
                    self.h2.write_mutex.unlock(self.io);
                    return normalizeH2ResponseError(err);
                }
                if (self.stream.completed) {
                    self.h2.write_mutex.unlock(self.io);
                    return 0;
                }

                // Reset event, re-check buffer (handles race with receive loop),
                // then release the mailbox lock before waiting.
                self.data_event.reset();
                const avail2 = self.stream.data_buf.items.len - self.stream.read_offset;
                if (avail2 > 0) {
                    self.h2.write_mutex.unlock(self.io);
                    continue;
                }
                if (self.stream.stream_error) |err| {
                    self.h2.write_mutex.unlock(self.io);
                    return normalizeH2ResponseError(err);
                }
                if (self.stream.completed) {
                    self.h2.write_mutex.unlock(self.io);
                    return 0;
                }
                self.h2.write_mutex.unlock(self.io);

                self.data_event.waitTimeout(self.io, self.read_timeout) catch |err| switch (err) {
                    error.Timeout => return error.Timeout,
                    error.Canceled => return error.Canceled,
                };
            }
        }

        /// Releases the stream. Sends RST_STREAM(CANCEL) if the stream
        /// hasn't completed, telling the server to stop sending DATA frames.
        pub fn close(self: *H2StreamReader) void {
            Client.cleanupH2Stream(
                self.entry,
                self.stream.id,
                self.data_event,
                true,
                self.io,
                self.allocator,
            );
            if (self.lease) |*lease| lease.release();
            if (self.request_lease) |*lease| lease.deinit();
        }
    };

    /// Detaches a streaming response's receive-loop pointers while holding the
    /// same mutex that protects mailbox delivery.  Once the event is detached
    /// and the stream removed, no producer can retain either allocation; only
    /// then is it safe to destroy the event.  `headers_sent` distinguishes a
    /// locally allocated idle stream from one the peer can still be sending on.
    fn cleanupH2Stream(
        entry: *H2PoolEntry,
        stream_id: u31,
        data_event: ?*Io.Event,
        headers_sent: bool,
        io: Io,
        allocator: Allocator,
    ) void {
        const h2 = &entry.h2;
        var watch: ?Io.Future(void) = null;
        defer if (watch) |*task| task.cancel(io);
        if (!h2.write_mutex.tryLock()) {
            watch = startH2CleanupWatch(entry, io);
            h2.write_mutex.lockUncancelable(io);
        }
        const cancel_peer = prepareH2StreamCleanupLocked(h2, stream_id, data_event, headers_sent);
        if (cancel_peer) {
            if (watch == null) watch = startH2CleanupWatch(entry, io);
            resetH2Stream(entry, stream_id);
        }
        h2.stream_manager.removeStream(stream_id);
        h2.write_mutex.unlock(io);

        if (data_event) |event| allocator.destroy(event);
    }

    /// Prepares a stream for teardown while `h2.write_mutex` is held.
    /// Returns whether the peer must be told about cancellation before the
    /// caller removes the stream.
    fn prepareH2StreamCleanupLocked(
        h2: *H2Connection,
        stream_id: u31,
        data_event: ?*Io.Event,
        headers_sent: bool,
    ) bool {
        const stream = h2.stream_manager.getStream(stream_id) orelse return false;
        if (data_event) |event| {
            if (stream.data_event == event) stream.data_event = null;
        }
        // Never RST an idle stream: before HEADERS reaches the peer it is only
        // a local allocation. Once HEADERS is live, reset it before removal so
        // the peer does not retain a half-open stream.
        if (!headers_sent or stream.completed) return false;
        stream.stream_error = error.Cancelled;
        stream.completed = true;
        stream.reset();
        return true;
    }

    /// Response from a streaming H2 request. Contains response headers
    /// and an incremental reader for the response body.
    pub const H2StreamResponse = struct {
        status_code: u16,
        headers: Headers,
        reader: H2StreamReader,

        pub fn deinit(self: *H2StreamResponse) void {
            self.reader.close();
            self.headers.deinit();
        }
    };

    /// Sends an HTTP/2 request and returns response headers + an incremental
    /// body reader. The caller reads DATA frames as they arrive without
    /// waiting for END_STREAM. Requires multiplexed mode (recv_running=true).
    pub fn requestStream(self: *Self, req: *Request) !H2StreamResponse {
        // This low-level API takes a fully constructed request and bypasses
        // request policy and attempt reporting. Scoped callers must use the
        // policy-aware streaming API.
        if (self.config.request_origin != null or (self.config.equivalent_route != null and self.config.equivalent_route.?.covers(req.uri.raw))) return error.ScopedRequestRequiresWriter;
        if (req.body_stream != null) return error.StreamingRequestRequiresWriter;
        try self.checkKeyExchangePolicy(req.uri.isTls());
        const host = req.uri.host orelse return error.InvalidUri;
        const is_tls = req.uri.isTls();
        const port = req.uri.effectivePort();
        var request_lease = try self.request_gate.tryAcquire(self.io);
        errdefer request_lease.deinit();
        var interrupt: RequestInterrupt = .{};
        var lease = try self.getOrCreateH2Conn(host, port, is_tls, requestDeadlineMs(self.io, self.config.timeouts.request_ms), &interrupt);
        var lease_transferred = false;
        defer if (!lease_transferred) lease.release();
        const entry = lease.entry;
        if (!entry.recv_running) return error.MultiplexingRequired;

        const h2 = &entry.h2;
        const stream = self.createH2ResponseStream(h2, req) catch |err| {
            if (err == error.ConnectionClosed) entry.broken.store(true, .release);
            return err;
        };
        const stream_id = stream.id;
        var data_event: ?*Io.Event = null;
        var headers_sent = false;
        errdefer cleanupH2Stream(entry, stream_id, data_event, headers_sent, self.io, self.allocator);

        // Heap-allocate event for pointer stability and timed waits.
        data_event = try self.allocator.create(Io.Event);
        data_event.?.* = .unset;

        const has_body = req.hasBody();

        // Send request frames under write mutex.
        {
            h2.write_mutex.lockUncancelable(self.io);
            defer h2.write_mutex.unlock(self.io);
            const published = h2.stream_manager.getStream(stream_id) orelse
                return error.ConnectionClosed;
            if (published.stream_error) |err| return normalizeH2ResponseError(err);
            if (published.completed) return error.ConnectionClosed;
            // The receive loop reads and signals this pointer while holding
            // write_mutex; publish it under that same lock before HEADERS.
            published.data_event = data_event;
            try self.sendH2RequestHead(entry, req, stream_id, null);
            headers_sent = true;
            if (entry.is_tls) {
                const w: H2TlsWriter = .{ .session = &entry.session };
                if (has_body) try writeRequestBodyH2(h2, w, stream_id, req, null);
            } else {
                if (has_body) try writeRequestBodyH2(h2, &entry.socket, stream_id, req, null);
            }
        }

        // Wait for HEADERS response (not END_STREAM) with timeout.
        const header_timeout: Io.Timeout = if (self.config.timeouts.read_ms > 0)
            .{ .duration = .{
                .raw = Io.Duration.fromMilliseconds(@intCast(self.config.timeouts.read_ms)),
                .clock = .awake,
            } }
        else
            .none;
        while (true) {
            h2.write_mutex.lockUncancelable(self.io);
            if (stream.got_headers or stream.completed) {
                h2.write_mutex.unlock(self.io);
                break;
            }
            data_event.?.reset();
            if (stream.got_headers or stream.completed) {
                h2.write_mutex.unlock(self.io);
                break;
            }
            h2.write_mutex.unlock(self.io);
            data_event.?.waitTimeout(self.io, header_timeout) catch |err| switch (err) {
                error.Timeout => return error.Timeout,
                error.Canceled => return error.Canceled,
            };
        }
        var status_code: ?u16 = null;
        var response_headers = Headers.init(self.allocator);
        errdefer response_headers.deinit();

        {
            h2.write_mutex.lockUncancelable(self.io);
            defer h2.write_mutex.unlock(self.io);
            if (stream.stream_error) |err| return normalizeH2ResponseError(err);

            // Copy decoded headers while the receive loop cannot replace or
            // extend the stream mailbox with trailing header blocks.
            const decoded_headers = stream.request_headers orelse return error.InvalidResponse;
            for (decoded_headers) |h| {
                if (mem.eql(u8, h.name, ":status")) {
                    status_code = std.fmt.parseInt(u16, h.value, 10) catch
                        return error.InvalidResponse;
                } else if (h.name.len > 0 and h.name[0] != ':') {
                    try response_headers.append(h.name, h.value);
                }
            }
        }

        const code = try transferStreamLeaseAfterStatus(&lease_transferred, status_code);
        return .{
            .status_code = code,
            .headers = response_headers,
            .reader = .{
                .stream = stream,
                .io = self.io,
                .h2 = h2,
                .entry = entry,
                .data_event = data_event.?,
                .allocator = self.allocator,
                .lease = lease,
                .request_lease = request_lease,
                .read_timeout = header_timeout,
            },
        };
    }

    /// Validates the required H2 status before the returned stream reader owns
    /// its pool-entry lease. This keeps requestStream's error defer in charge
    /// of releasing leases for malformed response headers.
    fn transferStreamLeaseAfterStatus(lease_transferred: *bool, status_code: ?u16) !u16 {
        const code = status_code orelse return error.InvalidResponse;
        lease_transferred.* = true;
        return code;
    }

    /// Unified response reader parameterized on the read source.
    /// `ReadSource` is either `*Socket` (TCP) or `*TlsSession` (HTTPS).
    ///
    /// Streaming pipeline: parse headers only → build Io.Reader chain
    /// (leftover → socket/TLS → content-length/chunked → decompress) → read into output.
    /// Only one copy of the body is ever in memory at a time.
    fn readResponse(self: *Self, source: anytype, req_method: types.Method, max_response_size: usize) !H1ReadResult {
        var parser = Parser.initResponse(self.allocator);
        defer parser.deinit();
        parser.max_body_size = max_response_size;
        parser.max_headers = self.config.max_response_headers;
        parser.headers_only = true;

        var buf: [16 * 1024]u8 = undefined;
        var leftover: usize = 0;
        var informational_count: u8 = 0;

        while (true) {
            while (!parser.isComplete()) {
                if (leftover > 0) {
                    const consumed = try parser.feed(buf[0..leftover]);
                    if (consumed < leftover) {
                        std.mem.copyForwards(u8, buf[0 .. leftover - consumed], buf[consumed..leftover]);
                    }
                    leftover -= consumed;
                    continue;
                }

                if (leftover >= buf.len) return error.InvalidResponse;
                const n = try recvFrom(source, buf[leftover..]);
                if (n == 0) break;
                // This phase parses response headers into a fixed stack buffer.
                // The caller-specific body ceiling is enforced by the streaming
                // body pipeline after framing and decompression.
                const total = leftover + n;
                const consumed = try parser.feed(buf[0..total]);
                leftover = total - consumed;
                if (consumed > 0 and leftover > 0) {
                    std.mem.copyForwards(u8, buf[0..leftover], buf[consumed..total]);
                }
            }

            parser.finishEof();
            // EOF before complete headers is transport truncation. Parser
            // syntax errors still propagate from feed as terminal failures.
            if (!parser.isComplete()) return error.UnexpectedEof;

            if (parser.status_code) |code| {
                if (code >= 100 and code < 200) {
                    informational_count += 1;
                    if (informational_count > 20) return error.TooManyInformationalResponses;
                    parser.reset();
                    parser.headers_only = true;
                    continue;
                }
            }
            break;
        }

        const reusable = parsedResponseReusable(&parser, req_method);
        const response = try self.buildStreamingResponse(&parser, source, buf[0..leftover], req_method, max_response_size);
        return .{
            .response = response,
            // The rest of an omitted body is still on the connection.
            .reusable = reusable and !response.body_omitted,
        };
    }

    fn readResponseToWriter(
        self: *Self,
        source: anytype,
        req_method: types.Method,
        max_response_size: usize,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !H1ReadResult {
        var parser = Parser.initResponse(self.allocator);
        defer parser.deinit();
        parser.max_body_size = max_response_size;
        parser.max_headers = self.config.max_response_headers;
        parser.headers_only = true;

        var buf: [16 * 1024]u8 = undefined;
        var leftover: usize = 0;
        var informational_count: u8 = 0;

        while (true) {
            while (!parser.isComplete()) {
                if (leftover > 0) {
                    const consumed = try parser.feed(buf[0..leftover]);
                    if (consumed < leftover) {
                        std.mem.copyForwards(u8, buf[0 .. leftover - consumed], buf[consumed..leftover]);
                    }
                    leftover -= consumed;
                    continue;
                }

                if (leftover >= buf.len) return error.InvalidResponse;
                const n = try recvFrom(source, buf[leftover..]);
                if (n == 0) break;
                const total = leftover + n;
                const consumed = try parser.feed(buf[0..total]);
                leftover = total - consumed;
                if (consumed > 0 and leftover > 0) {
                    std.mem.copyForwards(u8, buf[0..leftover], buf[consumed..total]);
                }
            }

            parser.finishEof();
            // EOF before complete headers is transport truncation. Parser
            // syntax errors still propagate from feed as terminal failures.
            if (!parser.isComplete()) return error.UnexpectedEof;

            if (parser.status_code) |code| {
                if (code >= 100 and code < 200) {
                    informational_count += 1;
                    if (informational_count > 20) return error.TooManyInformationalResponses;
                    parser.reset();
                    parser.headers_only = true;
                    continue;
                }
            }
            break;
        }

        const reusable = parsedResponseReusable(&parser, req_method);
        return .{
            .response = try self.writeStreamingResponse(
                &parser,
                source,
                buf[0..leftover],
                req_method,
                max_response_size,
                writer,
                progress_cb,
                progress_ctx,
            ),
            .reusable = reusable,
        };
    }

    /// Read bytes from either a Socket or a TlsSession into `buf`.
    fn recvFrom(source: anytype, buf: []u8) !usize {
        const Source = @TypeOf(source);
        if (Source == *Socket) {
            return source.recv(buf);
        } else if (Source == *TlsSession) {
            var empty_read_policy = EmptyReadPolicy.init(TlsSessionIoReader.max_empty_reads);
            while (true) {
                const n = try source.read(buf);
                switch (empty_read_policy.observe(n)) {
                    .done => return n,
                    .retry => sleepAfterEmptyRead(source.io),
                    .eof => return 0,
                }
            }
        } else {
            @compileError("recvFrom: unsupported source type " ++ @typeName(Source));
        }
    }

    /// Wraps `source` (Socket or TlsSession) into a uniform `Io.Reader` for the reader chain.
    fn sourceToIoReader(source: anytype, socket_reader: *SocketIoReader, tls_reader: *TlsSessionIoReader, io_buf: []u8) !*Io.Reader {
        const Source = @TypeOf(source);
        if (Source == *Socket) {
            socket_reader.* = SocketIoReader.init(source, io_buf);
            return &socket_reader.reader_iface;
        } else if (Source == *TlsSession) {
            tls_reader.* = TlsSessionIoReader.init(source, io_buf.len, io_buf);
            return &tls_reader.reader_iface;
        } else {
            @compileError("sourceToIoReader: unsupported source type " ++ @typeName(Source));
        }
    }

    fn readSomeOnce(reader: *Io.Reader, buf: []u8) !usize {
        var iov = [_][]u8{buf};
        return reader.readVec(&iov);
    }
    const ResponseContentCoding = enum {
        gzip,
        deflate,
    };

    fn responseContentCoding(headers: *const Headers) ?ResponseContentCoding {
        const raw_value = headers.get(HeaderName.CONTENT_ENCODING) orelse return null;
        const value = std.mem.trim(u8, raw_value, " \t");
        if (std.ascii.eqlIgnoreCase(value, "gzip") or std.ascii.eqlIgnoreCase(value, "x-gzip")) return .gzip;
        if (std.ascii.eqlIgnoreCase(value, "deflate")) return .deflate;
        return null;
    }

    /// RFC 9110 defines `deflate` as a zlib-wrapped stream. Some deployed HTTP
    /// servers instead send a raw RFC 1951 stream. A valid raw stream can begin
    /// with bytes that also form an RFC 1950 header, so this is only a hint:
    /// callers must fall back to raw decoding if zlib validation fails.
    fn hasZlibHeader(prefix: []const u8) bool {
        if (prefix.len < 2) return false;
        const cmf = prefix[0];
        const flg = prefix[1];
        const header = (@as(u16, cmf) << 8) | flg;
        return cmf & 0x0f == 8 and cmf >> 4 <= 7 and header % 31 == 0;
    }

    /// Bound encoded bytes independently of decoded output without retaining
    /// the wire body. Probing one byte at the ceiling distinguishes exact EOF
    /// from oversized input; the probe is never exposed to the decompressor.
    const BoundedBodyReader = struct {
        inner: *Io.Reader,
        remaining: usize,
        exceeded: bool = false,
        reader_iface: Io.Reader,

        fn init(inner: *Io.Reader, limit: usize, buffer: []u8) BoundedBodyReader {
            return .{ .inner = inner, .remaining = limit, .reader_iface = .{ .vtable = &vtable, .buffer = buffer, .seek = 0, .end = 0 } };
        }
        fn checkLimit(self: *const BoundedBodyReader) !void {
            if (self.exceeded) return error.ResponseTooLarge;
        }
        fn readVec(reader: *Io.Reader, buffers: [][]u8) Io.Reader.Error!usize {
            const self: *BoundedBodyReader = @fieldParentPtr("reader_iface", reader);
            // Reader.fill passes no caller buffers: writableVector supplies
            // our internal buffer, whose newly read bytes must advance end.
            var vector: [8][]u8 = undefined;
            const count, const data_size = try reader.writableVector(&vector, buffers);
            if (count == 0 or vector[0].len == 0) return 0;
            if (self.remaining == 0) {
                var probe: [1]u8 = undefined;
                if (try readSomeOnce(self.inner, &probe) == 0) return error.EndOfStream;
                self.exceeded = true;
                return error.ReadFailed;
            }
            const n = try readSomeOnce(self.inner, vector[0][0..@min(vector[0].len, self.remaining)]);
            if (n == 0) return error.EndOfStream;
            self.remaining -= n;
            if (n > data_size) {
                reader.end += n - data_size;
                return data_size;
            }
            return n;
        }
        const vtable = IoReaderHelpers.makeVTable(readVec);
    };

    const BoundedBodyListWriter = struct {
        allocator: Allocator,
        output: *std.ArrayListUnmanaged(u8),
        limit: usize,
        pub fn writeAll(self: @This(), bytes: []const u8) !void {
            try appendBoundedBody(self.allocator, self.output, bytes, self.limit);
        }
    };

    fn verifyContentFooter(hasher: *flate.Container.Hasher, metadata: flate.Container.Metadata) !void {
        switch (hasher.*) {
            .gzip => |*gzip| if (metadata.gzip.crc != gzip.crc.final() or metadata.gzip.count != gzip.count) return error.DecompressionFailed,
            .zlib => |zlib| if (metadata.zlib.adler != zlib.adler) return error.DecompressionFailed,
            .raw => {},
        }
    }

    /// Decode every gzip member before reporting completion. Encoded-byte
    /// accounting and HTTP framing belong to the bounded input adapter; this
    /// helper owns the aggregate decoded ceiling and each member's integrity.
    fn writeGzipMembers(input: *Io.Reader, writer: anytype, max_size: usize, progress_cb: ?WriterProgressCallback, progress_ctx: ?*anyopaque) !usize {
        var total: usize = 0;
        var members: usize = 0;
        var window: [flate.max_window_len]u8 = undefined;
        var output: [16 * 1024]u8 = undefined;
        while (true) {
            if (members != 0) {
                // Common gzip producers pad with zeroes. Skip padding in
                // buffered spans, while retaining the encoded input ceiling.
                while (true) {
                    const next = input.peekGreedy(1) catch |err| {
                        if (err == error.EndOfStream) return total;
                        return err;
                    };
                    if (next[0] != 0) break;
                    input.toss(next.len - std.mem.trimStart(u8, next, "\x00").len);
                }
            }
            var decoder = flate.Decompress.init(input, .gzip, &window);
            var checksum = flate.Container.Hasher.init(.gzip);
            while (true) {
                const n = decoder.reader.readSliceShort(&output) catch return error.DecompressionFailed;
                if (n == 0) break;
                const next_total = try checkedResponseSize(total, n, max_size);
                try writer.writeAll(output[0..n]);
                checksum.update(output[0..n]);
                total = next_total;
                if (progress_cb) |cb| cb(.{ .bytes_written = @intCast(total), .total_bytes = null }, progress_ctx);
            }
            // std.flate exposes trailer values but does not verify them.
            try verifyContentFooter(&checksum, decoder.container_metadata);
            members += 1;
        }
    }

    fn appendBoundedBody(a: Allocator, output: *std.ArrayListUnmanaged(u8), bytes: []const u8, limit: usize) !void {
        const required = try checkedResponseSize(output.items.len, bytes.len, limit);
        if (required > output.capacity) try output.ensureTotalCapacityPrecise(a, @min(limit, std.ArrayListUnmanaged(u8).growCapacity(required)));
        output.appendSliceAssumeCapacity(bytes);
    }

    fn appendDecompressed(
        allocator: Allocator,
        encoded: []const u8,
        container: flate.Container,
        output: *std.ArrayListUnmanaged(u8),
        max_size: usize,
    ) !void {
        var encoded_reader: Io.Reader = .fixed(encoded);
        var decompress_window: [flate.max_window_len]u8 = undefined;
        var decompressor = flate.Decompress.init(&encoded_reader, container, &decompress_window);
        var read_buf: [16 * 1024]u8 = undefined;
        var checksum = flate.Container.Hasher.init(container);

        while (true) {
            const n = decompressor.reader.readSliceShort(&read_buf) catch |err| {
                if (err == error.EndOfStream) break;
                return error.DecompressionFailed;
            };
            if (n == 0) break;
            _ = try checkedResponseSize(output.items.len, n, max_size);
            try appendBoundedBody(allocator, output, read_buf[0..n], max_size);
            checksum.update(read_buf[0..n]);
        }
        try verifyContentFooter(&checksum, decompressor.container_metadata);
    }

    fn appendDeflateDecompressed(
        allocator: Allocator,
        encoded: []const u8,
        output: *std.ArrayListUnmanaged(u8),
        max_size: usize,
    ) !void {
        const original_len = output.items.len;
        if (hasZlibHeader(encoded)) {
            appendDecompressed(allocator, encoded, .zlib, output, max_size) catch |err| {
                output.items.len = original_len;
                if (err != error.DecompressionFailed) return err;
                try appendDecompressed(allocator, encoded, .raw, output, max_size);
            };
            return;
        }
        try appendDecompressed(allocator, encoded, .raw, output, max_size);
    }

    fn takeParsedResponse(parser: *Parser, code: u16) Response {
        var res = Response.init(parser.allocator, code);
        res.version = parser.version;
        res.headers.deinit();
        res.headers = parser.headers;
        parser.headers = Headers.init(parser.allocator);
        return res;
    }

    /// Recover errors hidden by Io.Reader's narrow error set. In particular,
    /// incomplete framing is retryable transport truncation; invalid chunk
    /// syntax is a terminal protocol error. TLS errors are checked first.
    fn checkBodyFramingError(parser: *const Parser, content_length: *const ContentLengthReader, chunked: *const ChunkedBodyReader) !void {
        if (parser.chunked) {
            try chunked.checkReadError();
        } else if (parser.content_length != null) {
            try content_length.checkReadError();
        }
    }

    /// Builds a Response by streaming the body through an Io.Reader chain.
    /// After headers are parsed, the chain is: leftover bytes → network → framing → decompress → output.
    fn buildStreamingResponse(
        self: *Self,
        parser: *Parser,
        source: anytype,
        leftover: []const u8,
        req_method: types.Method,
        success_response_size: usize,
    ) !Response {
        const code = parser.status_code orelse return error.InvalidResponse;
        const error_limited = parser.status_code_is_three_digits and code >= 400 and code < 600 and
            self.config.max_error_response_size != null;
        const max_response_size = if (error_limited)
            self.responseSizeLimitForStatus(success_response_size, code)
        else
            success_response_size;
        var res = takeParsedResponse(parser, code);
        errdefer res.deinit();

        // RFC 7230 §3.3: Responses to HEAD and 1xx/204/304 status codes
        // MUST NOT contain a message body regardless of headers.
        const no_body_status = (code >= 100 and code < 200) or code == 204 or code == 304;
        const has_body = !no_body_status and req_method != .HEAD and
            (parser.chunked or (parser.content_length orelse 1) > 0);
        if (!has_body) return res;
        if (error_limited and max_response_size == 0) {
            // Unread bytes prevent reusing this HTTP/1 connection.
            res.body_omitted = true;
            return res;
        }

        self.readStreamingBody(&res, parser, source, leftover, max_response_size) catch |err| {
            if (err != error.ResponseTooLarge or !error_limited) return err;
            res.body_omitted = true;
        };
        return res;
    }

    fn readStreamingBody(
        self: *Self,
        res: *Response,
        parser: *Parser,
        source: anytype,
        leftover: []const u8,
        max_response_size: usize,
    ) !void {
        const content_coding = responseContentCoding(&res.headers);

        // --- Build the Io.Reader chain (all stack-allocated) ---

        var source_io_buf: [8192]u8 = undefined;
        var socket_reader: SocketIoReader = undefined;
        var tls_reader: TlsSessionIoReader = undefined;
        const raw_reader = try sourceToIoReader(source, &socket_reader, &tls_reader, &source_io_buf);

        // Layer 1: Prepend any leftover bytes from header parsing.
        var prefix_buf: [8192]u8 = undefined;
        var prefixed = PrefixedReader.init(leftover, raw_reader, &prefix_buf);
        const body_source: *Io.Reader = if (leftover.len > 0)
            &prefixed.reader_iface
        else
            raw_reader;

        // Layer 2: Apply transfer framing (Content-Length limit or chunked decode).
        var cl_buf: [8192]u8 = undefined;
        var cl_reader: ContentLengthReader = undefined;
        var chunked_buf: [8192]u8 = undefined;
        var chunked_reader: ChunkedBodyReader = undefined;

        const framed_reader: *Io.Reader = if (parser.chunked) blk: {
            chunked_reader = ChunkedBodyReader.init(body_source, &chunked_buf);
            break :blk &chunked_reader.reader_iface;
        } else if (parser.content_length) |len| blk: {
            if (len > std.math.maxInt(usize) or len > max_response_size) return error.ResponseTooLarge;
            cl_reader = ContentLengthReader.init(body_source, @intCast(len), &cl_buf);
            break :blk &cl_reader.reader_iface;
        } else blk: {
            // No Content-Length, not chunked — body delimited by connection close.
            break :blk body_source;
        };

        const close_delimited_body = !parser.chunked and parser.content_length == null;

        // --- Read from the chain into a single output buffer ---
        const body_allocator = self.config.http1_response_body_allocator orelse self.allocator;
        var result = std.ArrayListUnmanaged(u8).empty;
        errdefer result.deinit(body_allocator);
        const max_size = max_response_size;

        // Pre-allocate hint: use content_length if known (and not compressed).
        if (content_coding == null) {
            if (parser.content_length) |len| {
                if (len > max_size) return error.ResponseTooLarge;
                if (len <= std.math.maxInt(usize)) {
                    try result.ensureTotalCapacityPrecise(body_allocator, @intCast(len));
                }
            }
        }

        var read_buf: [16 * 1024]u8 = undefined;

        if (content_coding == .gzip) {
            var encoded_buffer: [8192]u8 = undefined;
            var encoded = BoundedBodyReader.init(framed_reader, max_size, &encoded_buffer);
            const output = BoundedBodyListWriter{ .allocator = body_allocator, .output = &result, .limit = max_size };
            _ = writeGzipMembers(&encoded.reader_iface, output, max_size, null, null) catch |err| {
                try encoded.checkLimit();
                if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                return err;
            };
        } else if (content_coding == .deflate) {
            var compressed = std.ArrayListUnmanaged(u8).empty;
            defer compressed.deinit(body_allocator);

            while (true) {
                const n = readSomeOnce(framed_reader, &read_buf) catch |err| {
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    if (err == error.ReadFailed and close_delimited_body) break;
                    return error.InvalidResponse;
                };
                if (n == 0) break;
                _ = try checkedResponseSize(compressed.items.len, n, max_size);
                try appendBoundedBody(body_allocator, &compressed, read_buf[0..n], max_size);
            }

            try appendDeflateDecompressed(body_allocator, compressed.items, &result, max_size);
        } else {
            while (true) {
                const n = readSomeOnce(framed_reader, &read_buf) catch |err| {
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    if (err == error.ReadFailed and close_delimited_body) break;
                    return error.InvalidResponse;
                };
                if (n == 0) break;
                _ = try checkedResponseSize(result.items.len, n, max_size);
                try appendBoundedBody(body_allocator, &result, read_buf[0..n], max_size);
            }
        }

        if (result.items.len > 0) {
            res.body = try result.toOwnedSlice(body_allocator);
            res.body_owned = true;
            res.body_allocator = body_allocator;
        }

        // Remove encoding/length headers when decompression was applied.
        if (content_coding != null) {
            _ = res.headers.remove(HeaderName.CONTENT_ENCODING);
            _ = res.headers.remove(HeaderName.CONTENT_LENGTH);
        }
    }

    fn writeStreamingResponse(
        self: *Self,
        parser: *Parser,
        source: anytype,
        leftover: []const u8,
        req_method: types.Method,
        success_response_size: usize,
        writer: anytype,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !Response {
        const code = parser.status_code orelse return error.InvalidResponse;
        const max_response_size = if (parser.status_code_is_three_digits)
            self.responseSizeLimitForStatus(success_response_size, code)
        else
            success_response_size;
        var res = takeParsedResponse(parser, code);
        errdefer res.deinit();

        const no_body_status = (code >= 100 and code < 200) or code == 204 or code == 304;
        const has_body = !no_body_status and req_method != .HEAD and
            (parser.chunked or (parser.content_length orelse 1) > 0);
        const is_redirect = code >= 300 and code < 400;
        if (!is_redirect) try notifyStreamingWriterResponse(writer, res);
        if (!has_body) return res;

        const content_coding = responseContentCoding(&res.headers);

        var source_io_buf: [8192]u8 = undefined;
        var socket_reader: SocketIoReader = undefined;
        var tls_reader: TlsSessionIoReader = undefined;
        const raw_reader = try sourceToIoReader(source, &socket_reader, &tls_reader, &source_io_buf);

        var prefix_buf: [8192]u8 = undefined;
        var prefixed = PrefixedReader.init(leftover, raw_reader, &prefix_buf);
        const body_source: *Io.Reader = if (leftover.len > 0)
            &prefixed.reader_iface
        else
            raw_reader;

        var cl_buf: [8192]u8 = undefined;
        var cl_reader: ContentLengthReader = undefined;
        var chunked_buf: [8192]u8 = undefined;
        var chunked_reader: ChunkedBodyReader = undefined;

        const framed_reader: *Io.Reader = if (parser.chunked) blk: {
            chunked_reader = ChunkedBodyReader.init(body_source, &chunked_buf);
            break :blk &chunked_reader.reader_iface;
        } else if (parser.content_length) |len| blk: {
            if (len > std.math.maxInt(usize)) return error.ResponseTooLarge;
            if (len > max_response_size) return error.ResponseTooLarge;
            cl_reader = ContentLengthReader.init(body_source, @intCast(len), &cl_buf);
            break :blk &cl_reader.reader_iface;
        } else blk: {
            break :blk body_source;
        };

        const close_delimited_body = !parser.chunked and parser.content_length == null;
        const progress_total = if (content_coding == null and !parser.chunked) parser.content_length else null;
        var written_total: usize = 0;

        var read_buf: [16 * 1024]u8 = undefined;

        if (is_redirect) {
            while (true) {
                const n = readSomeOnce(framed_reader, &read_buf) catch |err| {
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    if (err == error.ReadFailed and close_delimited_body) break;
                    return error.InvalidResponse;
                };
                if (n == 0) break;
                written_total = try checkedResponseSize(
                    written_total,
                    n,
                    max_response_size,
                );
            }
        } else if (content_coding == .gzip) {
            var encoded_buffer: [8192]u8 = undefined;
            var encoded = BoundedBodyReader.init(framed_reader, max_response_size, &encoded_buffer);
            written_total = writeGzipMembers(&encoded.reader_iface, writer, max_response_size, progress_cb, progress_ctx) catch |err| {
                try encoded.checkLimit();
                if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                return err;
            };
        } else if (content_coding == .deflate) {
            var bounded_buffer: [8192]u8 = undefined;
            var bounded = BoundedBodyReader.init(framed_reader, max_response_size, &bounded_buffer);
            var encoded_prefix: [2]u8 = undefined;
            var encoded_prefix_len: usize = 0;
            while (encoded_prefix_len < encoded_prefix.len) {
                const n = readSomeOnce(&bounded.reader_iface, encoded_prefix[encoded_prefix_len..]) catch |err| {
                    try bounded.checkLimit();
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    if (err == error.ReadFailed and close_delimited_body) break;
                    return error.InvalidResponse;
                };
                if (n == 0) break;
                encoded_prefix_len += n;
            }

            var encoded_prefix_buffer: [8192]u8 = undefined;
            var encoded_reader = PrefixedReader.init(
                encoded_prefix[0..encoded_prefix_len],
                &bounded.reader_iface,
                &encoded_prefix_buffer,
            );

            if (hasZlibHeader(encoded_prefix[0..encoded_prefix_len])) {
                const body_allocator = self.config.http1_response_body_allocator orelse parser.allocator;
                var encoded = std.ArrayListUnmanaged(u8).empty;
                defer encoded.deinit(body_allocator);
                while (true) {
                    const n = readSomeOnce(&encoded_reader.reader_iface, &read_buf) catch |err| {
                        try bounded.checkLimit();
                        if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                        try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                        if (err == error.EndOfStream) break;
                        if (err == error.ReadFailed and close_delimited_body) break;
                        return error.InvalidResponse;
                    };
                    if (n == 0) break;
                    _ = try checkedResponseSize(encoded.items.len, n, max_response_size);
                    try appendBoundedBody(body_allocator, &encoded, read_buf[0..n], max_response_size);
                }

                var decoded = std.ArrayListUnmanaged(u8).empty;
                defer decoded.deinit(body_allocator);
                try appendDeflateDecompressed(
                    body_allocator,
                    encoded.items,
                    &decoded,
                    max_response_size,
                );
                try writer.writeAll(decoded.items);
                written_total = decoded.items.len;
                if (progress_cb) |cb| cb(.{
                    .bytes_written = @intCast(written_total),
                    .total_bytes = null,
                }, progress_ctx);
            } else {
                var decompress_window: [flate.max_window_len]u8 = undefined;
                var decompressor = flate.Decompress.init(
                    &encoded_reader.reader_iface,
                    .raw,
                    &decompress_window,
                );

                while (true) {
                    const n = decompressor.reader.readSliceShort(&read_buf) catch |err| {
                        try bounded.checkLimit();
                        if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                        try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                        // Only the decoder's EndOfStream proves the final
                        // DEFLATE block completed. HTTP connection-close EOF
                        // inside a block is ReadFailed, not codec completion.
                        if (err == error.EndOfStream) break;
                        return error.DecompressionFailed;
                    };
                    if (n == 0) break;
                    const next_total = try checkedResponseSize(
                        written_total,
                        n,
                        max_response_size,
                    );
                    try writer.writeAll(read_buf[0..n]);
                    written_total = next_total;
                    if (progress_cb) |cb| cb(.{
                        .bytes_written = @intCast(written_total),
                        .total_bytes = null,
                    }, progress_ctx);
                }
            }
            // A raw decoder may finish before its HTTP body. Drain through
            // the same counter, so padding cannot evade the encoded ceiling.
            while (true) {
                const n = readSomeOnce(&bounded.reader_iface, &read_buf) catch |err| {
                    try bounded.checkLimit();
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    return err;
                };
                if (n == 0) break;
            }
        } else {
            while (true) {
                const n = readSomeOnce(framed_reader, &read_buf) catch |err| {
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    if (err == error.ReadFailed and close_delimited_body) break;
                    return error.InvalidResponse;
                };
                if (n == 0) break;
                const next_total = try checkedResponseSize(
                    written_total,
                    n,
                    max_response_size,
                );
                try writer.writeAll(read_buf[0..n]);
                written_total = next_total;
                if (progress_cb) |cb| cb(.{
                    .bytes_written = @intCast(written_total),
                    .total_bytes = progress_total,
                }, progress_ctx);
            }
        }

        if (content_coding != null) {
            _ = res.headers.remove(HeaderName.CONTENT_ENCODING);
            _ = res.headers.remove(HeaderName.CONTENT_LENGTH);
        }

        // A decoder can finish before the HTTP terminal chunk/trailers.
        // Validate that framing without buffering or publishing extra bytes.
        if (content_coding != null and (parser.chunked or parser.content_length != null)) {
            var discarded: usize = 0;
            while (true) {
                const n = readSomeOnce(framed_reader, &read_buf) catch |err| {
                    if (@TypeOf(source) == *TlsSession) try tls_reader.checkReadError();
                    try checkBodyFramingError(parser, &cl_reader, &chunked_reader);
                    if (err == error.EndOfStream) break;
                    return err;
                };
                if (n == 0) break;
                discarded = try checkedResponseSize(discarded, n, max_response_size);
            }
        }
        return res;
    }

    fn writeBufferedBody(res: *Response, writer: anytype, progress_cb: ?WriterProgressCallback, progress_ctx: ?*anyopaque) !void {
        if (res.body) |body| {
            try writer.writeAll(body);
            if (progress_cb) |cb| cb(.{ .bytes_written = body.len, .total_bytes = res.contentLength() }, progress_ctx);
            res.releaseBody();
        }
    }

    fn notifyStreamingWriterResponse(writer: anytype, response: Response) !void {
        const WriterType = @TypeOf(writer);
        const WriterBase = switch (@typeInfo(WriterType)) {
            .pointer => |pointer| pointer.child,
            else => WriterType,
        };
        if (@hasDecl(WriterBase, "startResponse")) try writer.startResponse(response);
    }

    fn readChunkedTlsBody(
        self: *Self,
        source: *TlsSession,
        leftover: []const u8,
        progress_cb: ?WriterProgressCallback,
        progress_ctx: ?*anyopaque,
    ) !?[]u8 {
        var framed = std.ArrayListUnmanaged(u8).empty;
        defer framed.deinit(self.allocator);
        var empty_read_policy = EmptyReadPolicy.init(TlsSessionIoReader.max_empty_reads);

        if (leftover.len > 0) {
            try framed.appendSlice(self.allocator, leftover);
            if (framed.items.len > self.config.max_response_size) return error.ResponseTooLarge;
            if (progress_cb) |cb| cb(.{ .bytes_written = framed.items.len, .total_bytes = null }, progress_ctx);
        }

        while (true) {
            if (findChunkedMessageEnd(framed.items)) |end| {
                return try self.allocator.dupe(u8, framed.items[0..end]);
            }

            var read_buf: [2048]u8 = undefined;
            const n = recvFrom(source, &read_buf) catch |err| {
                if (err == error.ReadFailed) continue;
                return error.InvalidResponse;
            };
            switch (empty_read_policy.observe(n)) {
                .done => {},
                .retry => {
                    sleepAfterEmptyRead(source.io);
                    continue;
                },
                .eof => return error.InvalidResponse,
            }
            if (framed.items.len + n > self.config.max_response_size) return error.ResponseTooLarge;
            try framed.appendSlice(self.allocator, read_buf[0..n]);
            if (progress_cb) |cb| cb(.{ .bytes_written = framed.items.len, .total_bytes = null }, progress_ctx);
        }
    }

    fn findChunkedMessageEnd(data: []const u8) ?usize {
        var pos: usize = 0;
        while (true) {
            const line_rel = std.mem.indexOf(u8, data[pos..], "\r\n") orelse return null;
            const line = data[pos .. pos + line_rel];
            pos += line_rel + 2;

            const hex_end = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
            const hex = std.mem.trim(u8, line[0..hex_end], " \t");
            const chunk_len = std.fmt.parseInt(usize, hex, 16) catch return null;

            if (chunk_len == 0) {
                while (true) {
                    const trailer_rel = std.mem.indexOf(u8, data[pos..], "\r\n") orelse return null;
                    if (trailer_rel == 0) return pos + 2;
                    pos += trailer_rel + 2;
                }
            }

            if (data.len < pos + chunk_len + 2) return null;
            if (!std.mem.eql(u8, data[pos + chunk_len .. pos + chunk_len + 2], "\r\n")) return null;
            pos += chunk_len + 2;
        }
    }

    fn decodeChunkedBody(allocator: Allocator, data: []const u8, max_size: usize) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(allocator);

        var pos: usize = 0;
        while (true) {
            const line_rel = std.mem.indexOf(u8, data[pos..], "\r\n") orelse return error.InvalidResponse;
            const line = data[pos .. pos + line_rel];
            pos += line_rel + 2;

            const hex_end = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
            const hex = std.mem.trim(u8, line[0..hex_end], " \t");
            const chunk_len = std.fmt.parseInt(usize, hex, 16) catch return error.InvalidResponse;

            if (chunk_len == 0) {
                while (true) {
                    const trailer_rel = std.mem.indexOf(u8, data[pos..], "\r\n") orelse return error.InvalidResponse;
                    pos += trailer_rel + 2;
                    if (trailer_rel == 0) return out.toOwnedSlice(allocator);
                }
            }

            if (data.len < pos + chunk_len + 2) return error.InvalidResponse;
            if (!std.mem.eql(u8, data[pos + chunk_len .. pos + chunk_len + 2], "\r\n")) return error.InvalidResponse;
            if (out.items.len + chunk_len > max_size) return error.ResponseTooLarge;
            try out.appendSlice(allocator, data[pos .. pos + chunk_len]);
            pos += chunk_len + 2;
        }
    }

    fn resolveRedirectUrl(self: *Self, base: Uri, location: []const u8) ![]u8 {
        // Absolute URL.
        if (mem.indexOf(u8, location, "://") != null) {
            // Only allow http/https schemes to prevent open redirects (e.g. file://, ftp://).
            // Use case-insensitive comparison per RFC 3986 §3.1 (schemes are case-insensitive).
            const has_http = location.len >= 7 and std.ascii.eqlIgnoreCase(location[0..7], "http://");
            const has_https = location.len >= 8 and std.ascii.eqlIgnoreCase(location[0..8], "https://");
            if ((base.isTls() and has_http) or (!has_http and !has_https)) {
                return error.UnsafeRedirect;
            }
            return self.allocator.dupe(u8, location);
        }

        const scheme = base.scheme orelse "http";
        const host = base.host orelse return error.InvalidUri;
        const port = base.effectivePort();

        if (location.len > 0 and location[0] == '/') {
            return std.fmt.allocPrint(self.allocator, "{s}://{s}:{d}{s}", .{ scheme, host, port, location });
        }

        // Relative to current path.
        const base_path = base.path;
        const slash = mem.lastIndexOfScalar(u8, base_path, '/') orelse 0;
        const prefix = base_path[0 .. slash + 1];
        return std.fmt.allocPrint(self.allocator, "{s}://{s}:{d}{s}{s}", .{ scheme, host, port, prefix, location });
    }

    fn attachCookies(self: *Self, req: *Request) !void {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        if (self.cookies.count() == 0) return;

        var list = std.ArrayListUnmanaged(u8).empty;
        defer list.deinit(self.allocator);
        const writer = arrayListWriter(&list, self.allocator);

        var it = self.cookies.iterator();
        var first = true;
        while (it.next()) |entry| {
            if (!first) try writer.writeAll("; ");
            first = false;
            try writer.print("{s}={s}", .{ entry.key_ptr.*, entry.value_ptr.* });
        }

        if (list.items.len > 0) {
            try req.headers.set(HeaderName.COOKIE, list.items);
        }
    }

    fn storeCookies(self: *Self, res: *const Response) !void {
        // Collect Set-Cookie values outside the lock to minimize contention.
        for (res.headers.entries.items) |entry| {
            if (!std.ascii.eqlIgnoreCase(entry.name, HeaderName.SET_COOKIE)) continue;
            const pair = common.parseSetCookiePair(entry.value) orelse continue;
            self.cookie_mutex.lockUncancelable(self.io);
            defer self.cookie_mutex.unlock(self.io);
            try self.setCookieLocked(pair.name, pair.value);
        }
    }

    const containsCrLf = @import("../core/headers.zig").containsCrLf;

    /// Returns true if a cookie name or value contains characters that could
    /// enable header injection (CR, LF) or malform the Cookie header (;).
    fn isSafeCookieToken(s: []const u8) bool {
        if (containsCrLf(s)) return false;
        return std.mem.indexOfScalar(u8, s, ';') == null;
    }

    fn setCookieLocked(self: *Self, name: []const u8, value: []const u8) !void {
        // Reject cookies with characters that enable header injection (CRLF)
        // or malform the Cookie header (semicolon in value).
        if (!isSafeCookieToken(name) or !isSafeCookieToken(value)) return;

        const gop = try self.cookies.getOrPut(self.allocator, name);

        if (gop.found_existing) {
            // Allocate new value BEFORE freeing old to avoid dangling pointer on OOM.
            const new_value = try self.allocator.dupe(u8, value);
            self.allocator.free(gop.value_ptr.*);
            gop.value_ptr.* = new_value;
            return;
        }

        // New entry path.
        // count() includes the newly reserved slot, so >= max means at capacity.
        if (self.cookies.count() >= self.config.max_cookies) {
            // Undo the slot reservation.
            self.cookies.removeByPtr(gop.key_ptr);
            return;
        }
        gop.key_ptr.* = try self.allocator.dupe(u8, name);
        errdefer {
            // If the value dupe below fails, undo the partial insertion
            // so the map doesn't hold a key with an uninitialized value.
            self.allocator.free(gop.key_ptr.*);
            self.cookies.removeByPtr(gop.key_ptr);
        }

        gop.value_ptr.* = try self.allocator.dupe(u8, value);
    }

    /// Adds or replaces a cookie in the in-memory client cookie jar.
    pub fn setCookie(self: *Self, name: []const u8, value: []const u8) !void {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        return self.setCookieLocked(name, value);
    }

    /// Returns a cookie value from the in-memory cookie jar.
    pub fn getCookie(self: *Self, name: []const u8) ?[]const u8 {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        return self.cookies.get(name);
    }

    /// Removes a cookie from the in-memory cookie jar.
    pub fn removeCookie(self: *Self, name: []const u8) bool {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        if (self.cookies.fetchRemove(name)) |removed| {
            self.allocator.free(removed.key);
            self.allocator.free(removed.value);
            return true;
        }
        return false;
    }

    /// Clears all cookies from the in-memory cookie jar.
    pub fn clearCookies(self: *Self) void {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        var it = self.cookies.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.*);
        }
        self.cookies.clearRetainingCapacity();
    }

    /// Returns true if a cookie with the given name exists in the jar.
    pub fn hasCookie(self: *Self, name: []const u8) bool {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        return self.cookies.contains(name);
    }

    /// Returns the number of cookies currently stored in the jar.
    pub fn cookieCount(self: *Self) usize {
        self.cookie_mutex.lockUncancelable(self.io);
        defer self.cookie_mutex.unlock(self.io);
        return self.cookies.count();
    }

    /// GET request convenience method.
    pub fn get(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.GET, url, reqOpts);
    }

    /// POST request convenience method.
    pub fn post(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.POST, url, reqOpts);
    }

    /// PUT request convenience method.
    pub fn put(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.PUT, url, reqOpts);
    }

    /// DELETE request convenience method.
    pub fn delete(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.DELETE, url, reqOpts);
    }

    /// PATCH request convenience method.
    pub fn patch(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.PATCH, url, reqOpts);
    }

    /// HEAD request convenience method.
    pub fn head(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.HEAD, url, reqOpts);
    }

    /// OPTIONS request convenience method.
    pub fn options(self: *Self, url: []const u8, reqOpts: RequestOptions) !Response {
        return self.request(.OPTIONS, url, reqOpts);
    }
};

test "Client initialization" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    try std.testing.expectEqualStrings(meta.default_user_agent, client.config.user_agent);
}

test "Client rejects an already cancelled request" {
    var client = Client.init(std.testing.allocator, std.testing.io);
    defer client.deinit();
    var cancellation = std.atomic.Value(bool).init(true);
    try std.testing.expectError(
        error.Cancelled,
        client.get("http://127.0.0.1:1/never", .{ .cancellation = .fromAtomic(&cancellation) }),
    );
}

test "ClientConfig supplies cancellation to provider adapters" {
    var cancellation = std.atomic.Value(bool).init(true);
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{
        .request_cancellation = .fromAtomic(&cancellation),
    });
    defer client.deinit();
    try std.testing.expectError(
        error.Cancelled,
        client.get("http://127.0.0.1:1/never", .{}),
    );
}

test "Client rejects callback-backed cancellation" {
    const State = struct {
        canceled: bool,

        fn isCancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.canceled;
        }
    };

    var state = State{ .canceled = true };
    const token = CancellationToken.fromCallback(&state, State.isCancelled).?;
    var client = Client.init(std.testing.allocator, std.testing.io);
    defer client.deinit();
    try std.testing.expectError(
        error.Cancelled,
        client.get("http://127.0.0.1:1/never", .{ .cancellation = token }),
    );
}

test "Client with config" {
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{
        .base_url = "https://api.example.com",
        .user_agent = "TestClient/1.0",
    });
    defer client.deinit();

    try std.testing.expectEqualStrings("https://api.example.com", client.config.base_url.?);
}

test "Response parsing" {
    const allocator = std.testing.allocator;
    const data = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n\r\n{\"status\":\"ok\"}";

    var parser = Parser.initResponse(allocator);
    defer parser.deinit();

    _ = try parser.feed(data);
    try std.testing.expect(parser.isComplete());

    const code = parser.status_code orelse return error.InvalidResponse;
    try std.testing.expectEqual(@as(u16, 200), code);
    try std.testing.expectEqualStrings("application/json", parser.headers.get("Content-Type").?);
}

test "parsed HTTP 1.0 response is not reusable by default" {
    const allocator = std.testing.allocator;
    const data = "HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";

    var parser = Parser.initResponse(allocator);
    defer parser.deinit();

    _ = try parser.feed(data);
    try std.testing.expect(parser.isComplete());

    var response = Client.takeParsedResponse(&parser, parser.status_code orelse return error.InvalidResponse);
    defer response.deinit();

    try std.testing.expectEqual(types.Version.HTTP_1_0, response.version);
    try std.testing.expect(!response.headers.isKeepAlive(response.version));
}

test "HTTP 1 response reuse requires persistent self-delimited framing" {
    var parser = Parser.initResponse(std.testing.allocator);
    defer parser.deinit();
    parser.status_code = 200;

    try std.testing.expect(!parsedResponseReusable(&parser, .GET));

    parser.content_length = 0;
    try std.testing.expect(parsedResponseReusable(&parser, .GET));

    try parser.headers.set("Connection", "close");
    try std.testing.expect(!parsedResponseReusable(&parser, .GET));

    try parser.headers.set("Connection", "keep-alive");
    parser.version = .HTTP_1_0;
    try std.testing.expect(parsedResponseReusable(&parser, .GET));

    parser.content_length = null;
    try std.testing.expect(!parsedResponseReusable(&parser, .GET));

    parser.version = .HTTP_1_1;
    _ = parser.headers.remove("Connection");
    try std.testing.expect(parsedResponseReusable(&parser, .HEAD));
    parser.status_code = 204;
    try std.testing.expect(parsedResponseReusable(&parser, .GET));
}

test "Client stores Set-Cookie headers" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    var response = Response.init(allocator, 200);
    defer response.deinit();

    try response.headers.append("Set-Cookie", "session=abc123; Path=/; HttpOnly");
    try response.headers.append("Set-Cookie", "theme=dark; Path=/");

    try client.storeCookies(&response);

    try std.testing.expectEqualStrings("abc123", client.cookies.get("session").?);
    try std.testing.expectEqualStrings("dark", client.cookies.get("theme").?);
}

test "Client attaches Cookie header from jar" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    try client.setCookie("session", "abc123");
    try client.setCookie("theme", "dark");

    var request = try Request.init(allocator, .GET, "https://example.com/");
    defer request.deinit();

    try client.attachCookies(&request);

    const cookie_header = request.headers.get("Cookie") orelse return error.TestUnexpectedResult;
    try std.testing.expect(mem.indexOf(u8, cookie_header, "session=abc123") != null);
    try std.testing.expect(mem.indexOf(u8, cookie_header, "theme=dark") != null);
}

test "Client cookie jar public API" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    try client.setCookie("session", "abc123");
    try std.testing.expectEqualStrings("abc123", client.getCookie("session").?);

    const removed = client.removeCookie("session");
    try std.testing.expect(removed);
    try std.testing.expect(client.getCookie("session") == null);

    try client.setCookie("theme", "dark");
    try client.setCookie("lang", "en");
    client.clearCookies();
    try std.testing.expectEqual(@as(usize, 0), client.cookies.count());
}

test "Client method convenience functions" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    // Compile-time check that convenience methods exist.
    const request_ptr: *const fn (*Client, types.Method, []const u8, RequestOptions) anyerror!Response = Client.request;
    const options_ptr: *const fn (*Client, []const u8, RequestOptions) anyerror!Response = Client.options;
    _ = request_ptr;
    _ = options_ptr;
}

test "Client hasCookie and cookieCount" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    try std.testing.expectEqual(@as(usize, 0), client.cookieCount());
    try std.testing.expect(!client.hasCookie("session"));

    try client.setCookie("session", "abc123");
    try std.testing.expectEqual(@as(usize, 1), client.cookieCount());
    try std.testing.expect(client.hasCookie("session"));
}

test "request cookie override is independent of the shared client default" {
    try std.testing.expect(requestCookiesEnabled(.{ .cookies_enabled = true }, .{}));
    try std.testing.expect(!requestCookiesEnabled(.{ .cookies_enabled = true }, .{ .cookies_enabled = false }));
    try std.testing.expect(requestCookiesEnabled(.{ .cookies_enabled = false }, .{ .cookies_enabled = true }));
}

test "Client response size limit" {
    const config = ClientConfig{};
    try std.testing.expectEqual(@as(usize, 100 * 1024 * 1024), config.max_response_size);
}

test "Client config retry policy defaults" {
    const config = ClientConfig{};
    try std.testing.expectEqual(@as(u32, 3), config.retry_policy.max_retries);
}

const DnsRetryFixture = struct {
    var calls = std.atomic.Value(usize).init(0);
    var failures: usize = 0;
    var lookup_error: HostName.LookupError = error.NameServerFailure;
    var cancellation: ?*std.atomic.Value(bool) = null;

    fn reset(fail_count: usize, err: HostName.LookupError) void {
        calls.store(0, .release);
        failures = fail_count;
        lookup_error = err;
        cancellation = null;
    }

    fn lookup(_: ?*anyopaque, _: HostName, resolved: *Io.Queue(HostName.LookupResult), options: HostName.LookupOptions) HostName.LookupError!void {
        const io = std.testing.io;
        defer resolved.close(io);
        const call = calls.fetchAdd(1, .acq_rel);
        if (cancellation) |signal| signal.store(true, .release);
        if (call < failures) return lookup_error;
        resolved.putOne(io, .{ .address = .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = options.port } } }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Closed => unreachable,
        };
    }
};

test "DNS retry recovers idempotent GET and HEAD without external DNS" {
    const TestServer = @import("../testing.zig").TestServer;
    const io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.netLookup = DnsRetryFixture.lookup;
    const fault_io: Io = .{ .userdata = io.userdata, .vtable = &vtable };
    const Attempts = struct {
        entries: [3]AttemptResultObserver.Attempt = undefined,
        count: usize = 0,

        fn record(raw: *anyopaque, attempt: AttemptResultObserver.Attempt, _: u64, _: ?*const Response, _: ?anyerror) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.count < self.entries.len) self.entries[self.count] = attempt;
            self.count += 1;
        }
    };
    var previous_request: ?u128 = null;
    for ([_]types.Method{ .GET, .HEAD }) |method| {
        DnsRetryFixture.reset(2, error.NameServerFailure);
        var server = try TestServer.start(std.testing.allocator, io, &.{.{ .method = method, .path = "/", .respond = .{ .body = "ok" } }});
        defer server.deinit();
        var serving = try io.concurrent(TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        const url = try std.fmt.allocPrint(std.testing.allocator, "http://model-download.test:{d}/", .{server.port});
        defer std.testing.allocator.free(url);
        var attempts: Attempts = .{};
        var client = Client.initWithConfig(std.testing.allocator, fault_io, .{
            .keep_alive = false,
            .attempt_result_observer = .{ .context = &attempts, .record = Attempts.record },
            .retry_policy = .{ .initial_delay_ms = 1 },
            .timeouts = .{ .request_ms = 2_000 },
        });
        defer client.deinit();
        var response = try client.request(method, url, .{});
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        try std.testing.expectEqual(@as(usize, 3), DnsRetryFixture.calls.load(.acquire));
        try std.testing.expectEqual(@as(usize, 3), attempts.count);
        const request = attempts.entries[0].request;
        if (previous_request) |previous| try std.testing.expect(request != previous);
        for (attempts.entries, 1..) |attempt, number| {
            try std.testing.expectEqual(request, attempt.request);
            try std.testing.expectEqual(@as(u32, @intCast(number)), attempt.number);
        }
        previous_request = request;
        try serving.await(io);
    }
}

test "DNS retry preserves terminal lookup errors method policy and attempt bound" {
    const io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.netLookup = DnsRetryFixture.lookup;
    const fault_io: Io = .{ .userdata = io.userdata, .vtable = &vtable };
    const Case = struct { method: types.Method = .GET, err: HostName.LookupError, expected_calls: usize };
    for ([_]Case{
        .{ .err = error.NameServerFailure, .expected_calls = 4 },
        .{ .method = .POST, .err = error.NameServerFailure, .expected_calls = 1 },
        .{ .err = error.UnknownHostName, .expected_calls = 1 },
        .{ .err = error.ResolvConfParseFailed, .expected_calls = 1 },
        .{ .err = error.InvalidDnsARecord, .expected_calls = 1 },
    }) |case| {
        DnsRetryFixture.reset(100, case.err);
        var client = Client.initWithConfig(std.testing.allocator, fault_io, .{
            .keep_alive = false,
            .retry_policy = .{ .initial_delay_ms = 1 },
            .timeouts = .{ .request_ms = 2_000 },
        });
        defer client.deinit();
        try std.testing.expectError(case.err, client.request(case.method, "http://model-download.test/", .{}));
        try std.testing.expectEqual(case.expected_calls, DnsRetryFixture.calls.load(.acquire));
    }
}

test "DNS retry backoff obeys the original request deadline and cancellation" {
    const io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.netLookup = DnsRetryFixture.lookup;
    const fault_io: Io = .{ .userdata = io.userdata, .vtable = &vtable };
    var client = Client.initWithConfig(std.testing.allocator, fault_io, .{
        .keep_alive = false,
        .retry_policy = .{ .initial_delay_ms = 5_000 },
        .timeouts = .{ .request_ms = 50 },
    });
    defer client.deinit();
    DnsRetryFixture.reset(100, error.NameServerFailure);
    try std.testing.expectError(error.Timeout, client.get("http://model-download.test/", .{}));
    try std.testing.expectEqual(@as(usize, 1), DnsRetryFixture.calls.load(.acquire));

    DnsRetryFixture.reset(100, error.NameServerFailure);
    var cancelled = std.atomic.Value(bool).init(false);
    DnsRetryFixture.cancellation = &cancelled;
    defer DnsRetryFixture.cancellation = null;
    try std.testing.expectError(error.Cancelled, client.get("http://model-download.test/", .{
        .timeout_ms = 2_000,
        .cancellation = .fromAtomic(&cancelled),
    }));
    try std.testing.expectEqual(@as(usize, 1), DnsRetryFixture.calls.load(.acquire));
}

test "per-request retry ceiling overrides unsafe global replay policy" {
    const io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.netLookup = DnsRetryFixture.lookup;
    const fault_io: Io = .{ .userdata = io.userdata, .vtable = &vtable };
    for ([_]u32{ 0, 1, 100 }) |ceiling| {
        DnsRetryFixture.reset(100, error.NameServerFailure);
        var client = Client.initWithConfig(std.testing.allocator, fault_io, .{
            .retry_policy = .{ .max_retries = 2, .initial_delay_ms = 0, .retry_only_idempotent = false },
        });
        defer client.deinit();
        try std.testing.expectError(error.NameServerFailure, client.post("http://sql-retry.test/", .{ .max_retries = ceiling }));
        try std.testing.expectEqual(@as(usize, @min(ceiling, 2) + 1), DnsRetryFixture.calls.load(.acquire));
    }
}

test "Client config redirect policy defaults" {
    const config = ClientConfig{};
    try std.testing.expectEqual(@as(u32, 10), config.redirect_policy.max_redirects);
}

test "Client config keep alive default" {
    const config = ClientConfig{};
    try std.testing.expect(config.keep_alive);
}

test "Client interceptor management" {
    const allocator = std.testing.allocator;
    var client = Client.init(allocator, std.testing.io);
    defer client.deinit();

    try client.addInterceptor(.{
        .request_fn = null,
        .response_fn = null,
        .context = null,
    });

    try std.testing.expectEqual(@as(usize, 1), client.interceptors.items.len);
}

test "Client config base URL" {
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{
        .base_url = "https://api.example.com",
    });
    defer client.deinit();

    try std.testing.expect(client.config.base_url != null);
    try std.testing.expectEqualStrings("https://api.example.com", client.config.base_url.?);
}

test "Client HTTP version default" {
    const config = ClientConfig{};
    try std.testing.expect(!config.http2_enabled);
    try std.testing.expect(!config.http3_enabled);
}

test "Client config max_response_headers default" {
    const config = ClientConfig{};
    try std.testing.expectEqual(@as(usize, 256), config.max_response_headers);
}

test "Client config limits are customizable" {
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{
        .max_response_size = 1024,
        .max_response_headers = 32,
    });
    defer client.deinit();

    try std.testing.expectEqual(@as(usize, 1024), client.config.max_response_size);
    try std.testing.expectEqual(@as(usize, 32), client.config.max_response_headers);
}

test "Client per-request response limit only lowers the configured ceiling" {
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{
        .max_response_size = 1024,
    });
    defer client.deinit();
    var request = try Request.init(allocator, .GET, "http://example.com/");
    defer request.deinit();

    try std.testing.expectEqual(@as(usize, 1024), client.responseSizeLimit(&request));
    request.max_response_size = 64;
    try std.testing.expectEqual(@as(usize, 64), client.responseSizeLimit(&request));
    request.max_response_size = 2048;
    try std.testing.expectEqual(@as(usize, 1024), client.responseSizeLimit(&request));
    request.max_response_size = 0;
    try std.testing.expectEqual(@as(usize, 0), client.responseSizeLimit(&request));
    var stream = Stream.init(1);
    client.configureH2ResponseStream(&stream, &request);
    try std.testing.expectEqual(@as(?usize, 0), stream.max_data_size);
    try std.testing.expectEqual(
        @as(usize, 16),
        try Client.checkedResponseSize(8, 8, 16),
    );
    try std.testing.expectError(
        error.ResponseTooLarge,
        Client.checkedResponseSize(std.math.maxInt(usize), 1, std.math.maxInt(usize)),
    );
    try std.testing.expectEqual(
        error.ResponseTooLarge,
        Client.normalizeH2ResponseError(error.StreamDataOverflow),
    );
    try std.testing.expect(!Client.mayRetryConnectionError(error.ResponseTooLarge));
    try std.testing.expect(Client.mayRetryConnectionError(error.ConnectionClosed));
}

test "SliceIoReader reads slice data" {
    const data = "hello, world!";
    var buf: [64]u8 = undefined;
    var reader = SliceIoReader.init(data, &buf);

    var out: [64]u8 = undefined;
    var iov = [_][]u8{out[0..]};
    const n = try reader.reader_iface.readVec(&iov);
    try std.testing.expectEqualStrings(data, out[0..n]);

    // Second read should return EndOfStream.
    var iov2 = [_][]u8{out[0..]};
    try std.testing.expectError(error.EndOfStream, reader.reader_iface.readVec(&iov2));
}

test "EmptyReadPolicy retries transient empty reads and resets after progress" {
    var policy = EmptyReadPolicy.init(3);

    try std.testing.expectEqual(EmptyReadPolicy.Decision.retry, policy.observe(0));
    try std.testing.expectEqual(@as(usize, 1), policy.empty_reads);

    try std.testing.expectEqual(EmptyReadPolicy.Decision.retry, policy.observe(0));
    try std.testing.expectEqual(@as(usize, 2), policy.empty_reads);

    try std.testing.expectEqual(EmptyReadPolicy.Decision.done, policy.observe(128));
    try std.testing.expectEqual(@as(usize, 0), policy.empty_reads);

    try std.testing.expectEqual(EmptyReadPolicy.Decision.retry, policy.observe(0));
    try std.testing.expectEqual(@as(usize, 1), policy.empty_reads);
}

test "EmptyReadPolicy reaches eof after max transient empty reads" {
    var policy = EmptyReadPolicy.init(2);

    try std.testing.expectEqual(EmptyReadPolicy.Decision.retry, policy.observe(0));
    try std.testing.expectEqual(EmptyReadPolicy.Decision.eof, policy.observe(0));
    try std.testing.expectEqual(@as(usize, 2), policy.empty_reads);
}

test "findChunkedMessageEnd finds terminal chunk" {
    const body = "5\r\nhello\r\n0\r\n\r\nextra";
    try std.testing.expectEqual(@as(?usize, 15), Client.findChunkedMessageEnd(body));
}

test "findChunkedMessageEnd handles trailers" {
    const body = "5\r\nhello\r\n0\r\nX-Test: ok\r\n\r\n";
    try std.testing.expectEqual(@as(?usize, body.len), Client.findChunkedMessageEnd(body));
}

test "findChunkedMessageEnd returns null for incomplete body" {
    try std.testing.expectEqual(@as(?usize, null), Client.findChunkedMessageEnd("5\r\nhello\r\n0\r\n"));
}

test "decodeChunkedBody decodes payload" {
    const allocator = std.testing.allocator;
    const decoded = try Client.decodeChunkedBody(allocator, "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n", 64);
    defer allocator.free(decoded);
    try std.testing.expectEqualStrings("hello world", decoded);
}

test "decodeChunkedBody handles trailers" {
    const allocator = std.testing.allocator;
    const decoded = try Client.decodeChunkedBody(allocator, "5\r\nhello\r\n0\r\nX-Test: ok\r\n\r\n", 64);
    defer allocator.free(decoded);
    try std.testing.expectEqualStrings("hello", decoded);
}

test "client resolveAddress falls back to hostname lookup" {
    const addr = try resolveAddress(std.testing.io, "localhost", 443);
    switch (addr) {
        .ip4 => |ip4| try std.testing.expectEqual(@as(u16, 443), ip4.port),
        .ip6 => |ip6| try std.testing.expectEqual(@as(u16, 443), ip6.port),
    }
}

test "H2StreamReader reads pre-buffered data and returns EOF" {
    const allocator = std.testing.allocator;

    // Set up an H2Connection with a stream that has pre-buffered data.
    var entry = H2PoolEntry{
        .socket = undefined,
        .session = undefined,
        .h2 = H2Connection.initClient(allocator, std.testing.io),
        .is_tls = false,
    };
    defer entry.h2.deinit();
    const h2 = &entry.h2;

    const stream = try h2.stream_manager.createStream();
    const stream_id = stream.id;

    // Simulate receive loop having delivered data.
    try stream.data_buf.appendSlice(allocator, "hello world");
    stream.completed = true; // END_STREAM already received

    // Create a heap-allocated event (as requestStream would).
    const data_event = try allocator.create(Io.Event);
    data_event.* = .unset;
    stream.data_event = data_event;

    var reader = Client.H2StreamReader{
        .stream = stream,
        .io = std.testing.io,
        .h2 = h2,
        .entry = &entry, // completed=true means close() skips socket/TLS access.
        .data_event = data_event,
        .allocator = allocator,
    };

    // Read first chunk.
    var buf: [5]u8 = undefined;
    const n1 = try reader.read(&buf);
    try std.testing.expectEqual(@as(usize, 5), n1);
    try std.testing.expectEqualStrings("hello", &buf);

    // Read second chunk.
    var buf2: [10]u8 = undefined;
    const n2 = try reader.read(&buf2);
    try std.testing.expectEqual(@as(usize, 6), n2);
    try std.testing.expectEqualStrings(" world", buf2[0..n2]);

    // Next read should return 0 (EOF) since completed=true and no more data.
    const n3 = try reader.read(&buf2);
    try std.testing.expectEqual(@as(usize, 0), n3);

    // Clean up — close frees the event and removes the stream.
    reader.close();

    // Verify stream was removed.
    try std.testing.expect(h2.stream_manager.getStream(stream_id) == null);
}

test "H2 entry lease defers retired teardown while another request is in flight" {
    var client = Client.init(std.testing.allocator, std.testing.io);
    defer client.deinit();

    var entry = H2PoolEntry{
        .socket = undefined,
        .session = undefined,
        .h2 = H2Connection.initClient(std.testing.allocator, std.testing.io),
        .is_tls = false,
        .retired = true,
        .active_requests = 2,
    };
    defer entry.h2.deinit();

    var old_request = Client.H2Lease{ .client = &client, .entry = &entry };
    old_request.release();

    // Replacing the broken map entry must not tear down its socket/H2 state
    // until the final old request releases its lease.
    try std.testing.expectEqual(@as(u32, 1), entry.active_requests);
    try std.testing.expect(entry.retired);
}

test "pooled H2 stream creation serializes ids and map publication" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = Client.init(alloc, io);
    defer client.deinit();
    var h2 = H2Connection.initClient(alloc, io);
    defer h2.deinit();
    var request = try Request.init(alloc, .GET, "http://example.com/");
    defer request.deinit();

    const stream_count = 64;
    var ids: [stream_count]u31 = undefined;
    var failed = std.atomic.Value(bool).init(false);
    const Worker = struct {
        fn run(c: *Client, conn: *H2Connection, req: *Request, out: *u31, did_fail: *std.atomic.Value(bool)) std.Io.Cancelable!void {
            const stream = c.createH2ResponseStream(conn, req) catch {
                did_fail.store(true, .release);
                return;
            };
            out.* = stream.id;
        }
    };

    var group = std.Io.Group.init;
    for (&ids) |*id| try group.concurrent(io, Worker.run, .{ &client, &h2, &request, id, &failed });
    try group.await(io);
    try std.testing.expect(!failed.load(.acquire));

    std.mem.sort(u31, &ids, {}, std.sort.asc(u31));
    for (ids, 0..) |id, i| try std.testing.expectEqual(@as(u31, @intCast(i * 2 + 1)), id);
    h2.write_mutex.lockUncancelable(io);
    defer h2.write_mutex.unlock(io);
    try std.testing.expectEqual(@as(u32, stream_count), h2.stream_manager.activeStreamCount());
}

test "H2 stream response without status releases its retired lease" {
    var client = Client.init(std.testing.allocator, std.testing.io);
    defer client.deinit();

    var entry = H2PoolEntry{
        .socket = undefined,
        .session = undefined,
        .h2 = H2Connection.initClient(std.testing.allocator, std.testing.io),
        .is_tls = false,
        .retired = true,
        // Keep one synthetic in-flight request so release avoids socket
        // teardown; that lets this regression assert the lease accounting.
        .active_requests = 2,
    };
    defer entry.h2.deinit();

    {
        var lease = Client.H2Lease{ .client = &client, .entry = &entry };
        var lease_transferred = false;
        defer if (!lease_transferred) lease.release();

        try std.testing.expectError(
            error.InvalidResponse,
            Client.transferStreamLeaseAfterStatus(&lease_transferred, null),
        );
        try std.testing.expect(!lease_transferred);
    }
    try std.testing.expectEqual(@as(u32, 1), entry.active_requests);
}

test "H2 stream cleanup detaches receiver before resetting a published stream" {
    const allocator = std.testing.allocator;
    var h2 = H2Connection.initClient(allocator, std.testing.io);
    defer h2.deinit();

    const published = try h2.stream_manager.createStream();
    const published_event = try allocator.create(Io.Event);
    published_event.* = .unset;
    published.data_event = published_event;

    h2.write_mutex.lockUncancelable(std.testing.io);
    try std.testing.expect(Client.prepareH2StreamCleanupLocked(&h2, published.id, published_event, true));
    // The receive loop takes this mutex before delivering an event, so after
    // this detach it cannot retain the event pointer across destruction.
    try std.testing.expect(published.data_event == null);
    try std.testing.expectEqual(error.Cancelled, published.stream_error.?);
    try std.testing.expect(published.completed);
    try std.testing.expectEqual(.closed, published.state);
    h2.stream_manager.removeStream(published.id);
    h2.write_mutex.unlock(std.testing.io);
    allocator.destroy(published_event);

    // A stream that never sent HEADERS is local-only and must not be reset.
    const idle = try h2.stream_manager.createStream();
    const idle_event = try allocator.create(Io.Event);
    idle_event.* = .unset;
    idle.data_event = idle_event;

    h2.write_mutex.lockUncancelable(std.testing.io);
    try std.testing.expect(!Client.prepareH2StreamCleanupLocked(&h2, idle.id, idle_event, false));
    try std.testing.expect(idle.data_event == null);
    try std.testing.expect(!idle.completed);
    try std.testing.expectEqual(.open, idle.state);
    h2.stream_manager.removeStream(idle.id);
    h2.write_mutex.unlock(std.testing.io);
    allocator.destroy(idle_event);
}

test "raw deflate fallback handles a valid zlib-looking prefix" {
    const allocator = std.testing.allocator;
    var expected: [156]u8 = undefined;
    for (&expected, 0..) |*byte, i| byte.* = @intCast(i);

    var encoded: [166]u8 = undefined;
    @memcpy(encoded[0..5], &[_]u8{ 0x78, 0x9c, 0x00, 0x63, 0xff });
    @memcpy(encoded[5..161], &expected);
    @memcpy(encoded[161..], &[_]u8{ 0x01, 0x00, 0x00, 0xff, 0xff });

    var decoded = std.ArrayListUnmanaged(u8).empty;
    defer decoded.deinit(allocator);
    try Client.appendDeflateDecompressed(allocator, &encoded, &decoded, 1024);
    try std.testing.expectEqualSlices(u8, &expected, decoded.items);
}

const test_tls_cert_pem = @embedFile("../tls/testdata/localhost-cert.pem");

const test_tls_key_pem =
    "-----BEGIN PRIVATE KEY-----\n" ++
    "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC2xcMBAlfPhDkC\n" ++
    "hihgwtceX7qK0QNg5bIbbp8LpZwD0VVtrEboRgfiVDgepePt5gRSaYGXl4Qy6Miy\n" ++
    "iK0vMigTNPSUCpYdPe0mnxx3tQpd/U38haVcx5GyBVCvBuYy6C8rVCMJg7Xl6OEf\n" ++
    "CdhTJYkeSZKUc2fU/lZp5UANTHqFAr0zc0v35FhYNGE0nHsusvl2mfN8WDOJrt+6\n" ++
    "ifdkyIktXltYRpZyFwc9QnS996N3hq5+BuAwouh4EbkiTcm3MpFgIC/hVwYw+zIo\n" ++
    "gPXm4xcHsQYURbbMfOHdfoD5cCG5Lf324GOAxB+yAFzz0hQOC9LTtg659ihAJbBe\n" ++
    "4WXo0sfRAgMBAAECggEBAKl7Goc+B/UKs96uTpTjN50XwZ/ljw90D0M2wc6IA/La\n" ++
    "UzA+twW9oqPx2pQ42fGJAGr3IM9UFacriqda69S+2sBss3rvkiGNgfH1Su2J+BIN\n" ++
    "yBooR52QBX8hRJ74c8+y08KG43J4Kt0FpHMmquz2+n4WVRDJLvgn3DOX/FwYleft\n" ++
    "f+xoqta3DCFGtHZMF+tC+eGg+bsqzBMFMBAlda7jfF0t3ifXWzUusxd27/2wwhNb\n" ++
    "3w/Z1mQ1j7QJ6SGYzN/NZ1Zwdb3YEycWaOsfJO37fTGpyIZIVBU8tQaj5lp4nLwW\n" ++
    "UfV2A/oXsGHGagji6Sw70urIh/sycziJ0vCHW4Nj6dECgYEA30xjuj3gZELK9+uo\n" ++
    "xSSQWzuox0MAH/FsLI/Ma1NeiZXVWIeTdvz4huF7Vdk3LXbQbZusLGEaywl9ky8z\n" ++
    "Qy/zfoh4oQgxmmkg9xdT/BYAR/aZLBazxXgiP6px/kBFplwqQNNrBO/WJhdlkY3n\n" ++
    "/kAwbTy6S2PX6Pal41+4VhFp55UCgYEA0YoHWGewuh87XGYYn+fKdjVnOBglpJ7Z\n" ++
    "DJOdDnuBjLRx4fz4powKOa4Nf2IdG7Ti8lnfbyRVnqLlU8nN4F3T2wXTI9+yi5Fa\n" ++
    "PtXHVvvsdpcaOgLBn3K0zC8tiGERv80sUnt0SPFWzmGgc+gciMSQbg8CY+2F9ljb\n" ++
    "oczF4+OPoE0CgYEAgK79Ke9OyXjUj1t3v2T67BjNg0fRYpc2x9d27sL00EVQ1dwL\n" ++
    "156hetmmwiqT6dd29jOoXUr4rdmiTJf+6tFPebQcEHEwZNQA82S2OahUMSSj0Qyk\n" ++
    "PUCmPBp15xgTC3RBxWoRWp78wqbpGaC1+Yf0YH+GvLulSdQadZZMHQ2cAqECgYAI\n" ++
    "424EVgGtI34FIV+SCOcRtJo4Su3t2b8jRW+4GY0ZRt4909lIV1BnufZgnOzXLAkk\n" ++
    "dqN/t27aV9aag0j0Z4aBF/Io52hPe070s2TNT8psDWTTaSKFfPwmXSn1SwjRtgZX\n" ++
    "SV1ZasNf5cxEnmf3dT8bLA/R5VV1abeHWYRbcl+5UQKBgFb7yLIfRKB20/pweq7K\n" ++
    "AEdOYn36ga4pqau+KzCfrGSaDrmLeSsTv1HllbzMmFPvkii37jL5Atej9xgGCN6a\n" ++
    "hUGD1Pe7h3tDx0LBYV5oGEuiVT9dR86tnDcGOvxpEFQ4yM1TZldx6yCOKxYLfKy3\n" ++
    "JMeM5NYvCYUaVB1WBRw3p6jL\n" ++
    "-----END PRIVATE KEY-----\n";

const python_tls_server_script =
    "import pathlib\n" ++
    "import socket\n" ++
    "import ssl\n" ++
    "import time\n" ++
    "import sys\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "cert = sys.argv[2]\n" ++
    "key = sys.argv[3]\n" ++
    "request_out = pathlib.Path(sys.argv[4])\n" ++
    "\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(1)\n" ++
    "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n" ++
    "ctx.load_cert_chain(certfile=cert, keyfile=key)\n" ++
    "while True:\n" ++
    "    conn, _ = listener.accept()\n" ++
    "    with conn:\n" ++
    "        try:\n" ++
    "            with ctx.wrap_socket(conn, server_side=True) as tls_conn:\n" ++
    "                data = b''\n" ++
    "                while b'\\r\\n\\r\\n' not in data:\n" ++
    "                    chunk = tls_conn.recv(4096)\n" ++
    "                    if not chunk:\n" ++
    "                        break\n" ++
    "                    data += chunk\n" ++
    "                if not data:\n" ++
    "                    continue\n" ++
    "                request_out.write_bytes(data)\n" ++
    "                tls_conn.sendall(b'HTTP/1.1 200 OK\\r\\nContent-Length: 2\\r\\nConnection: close\\r\\n\\r\\nok')\n" ++
    "                break\n" ++
    "        except ssl.SSLError:\n" ++
    "            continue\n" ++
    "listener.close()\n";

const python_tls_chunked_compressed_server_script =
    "import gzip\n" ++
    "import socket\n" ++
    "import ssl\n" ++
    "import sys\n" ++
    "import zlib\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "cert = sys.argv[2]\n" ++
    "key = sys.argv[3]\n" ++
    "mode = sys.argv[4]\n" ++
    "body = b'{\"ok\":true}\\n'\n" ++
    "if mode == 'gzip':\n" ++
    "    payload = gzip.compress(body)\n" ++
    "    content_encoding = b'GZip'\n" ++
    "elif mode == 'deflate-zlib':\n" ++
    "    payload = zlib.compress(body)\n" ++
    "    content_encoding = b'deflate'\n" ++
    "elif mode == 'deflate-raw':\n" ++
    "    compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)\n" ++
    "    payload = compressor.compress(body) + compressor.flush()\n" ++
    "    content_encoding = b'deflate'\n" ++
    "else:\n" ++
    "    raise ValueError('unknown compression mode: ' + mode)\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(1)\n" ++
    "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n" ++
    "ctx.load_cert_chain(certfile=cert, keyfile=key)\n" ++
    "while True:\n" ++
    "    conn, _ = listener.accept()\n" ++
    "    with conn:\n" ++
    "        try:\n" ++
    "            with ctx.wrap_socket(conn, server_side=True) as tls_conn:\n" ++
    "                data = b''\n" ++
    "                while b'\\r\\n\\r\\n' not in data:\n" ++
    "                    chunk = tls_conn.recv(4096)\n" ++
    "                    if not chunk:\n" ++
    "                        break\n" ++
    "                    data += chunk\n" ++
    "                if not data:\n" ++
    "                    continue\n" ++
    "                tls_conn.sendall(\n" ++
    "                    b'HTTP/1.1 200 OK\\r\\n'\n" ++
    "                    b'Content-Type: application/json\\r\\n'\n" ++
    "                    b'Transfer-Encoding: chunked\\r\\n'\n" ++
    "                    b'Content-Encoding: ' + content_encoding + b'\\r\\n'\n" ++
    "                    b'Connection: close\\r\\n\\r\\n'\n" ++
    "                )\n" ++
    "                tls_conn.sendall(format(len(payload), 'x').encode() + b'\\r\\n')\n" ++
    "                tls_conn.sendall(payload + b'\\r\\n0\\r\\n\\r\\n')\n" ++
    "                try:\n" ++
    "                    tls_conn.settimeout(2)\n" ++
    "                    tls_conn.unwrap().close()\n" ++
    "                except (ssl.SSLError, OSError):\n" ++
    "                    pass\n" ++
    "                break\n" ++
    "        except ssl.SSLError:\n" ++
    "            continue\n" ++
    "listener.close()\n";

const python_redirect_writer_server_script =
    "import socketserver\n" ++
    "import sys\n" ++
    "from http.server import BaseHTTPRequestHandler\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "redirect_body = b'redirect-body'\n" ++
    "final_body = b'final-payload'\n" ++
    "\n" ++
    "class Handler(BaseHTTPRequestHandler):\n" ++
    "    protocol_version = 'HTTP/1.1'\n" ++
    "    def do_GET(self):\n" ++
    "        if self.path == '/redirect':\n" ++
    "            self.send_response(307)\n" ++
    "            self.send_header('Location', '/final')\n" ++
    "            self.send_header('Content-Length', str(len(redirect_body)))\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(redirect_body)\n" ++
    "            return\n" ++
    "        if self.path == '/final':\n" ++
    "            self.send_response(200)\n" ++
    "            self.send_header('Content-Length', str(len(final_body)))\n" ++
    "            self.send_header('Connection', 'close')\n" ++
    "            self.end_headers()\n" ++
    "            self.wfile.write(final_body)\n" ++
    "            return\n" ++
    "        self.send_response(404)\n" ++
    "        self.send_header('Content-Length', '0')\n" ++
    "        self.send_header('Connection', 'close')\n" ++
    "        self.end_headers()\n" ++
    "    def log_message(self, fmt, *args):\n" ++
    "        pass\n" ++
    "\n" ++
    "class ReuseTCPServer(socketserver.TCPServer):\n" ++
    "    allow_reuse_address = True\n" ++
    "\n" ++
    "with ReuseTCPServer(('127.0.0.1', port), Handler) as httpd:\n" ++
    "    print(httpd.server_address[1], flush=True)\n" ++
    "    httpd.serve_forever()\n";

const python_tls_fixed_keepalive_server_script =
    "import pathlib\n" ++
    "import socket\n" ++
    "import ssl\n" ++
    "import sys\n" ++
    "import time\n" ++
    "\n" ++
    "cert = sys.argv[1]\n" ++
    "key = sys.argv[2]\n" ++
    "port_file = sys.argv[3]\n" ++
    "payload = (b'0123456789abcdef' * 16384)\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', 0))\n" ++
    "listener.listen(1)\n" ++
    "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n" ++
    "ctx.load_cert_chain(certfile=cert, keyfile=key)\n" ++
    "pathlib.Path(port_file).write_text(str(listener.getsockname()[1]))\n" ++
    "while True:\n" ++
    "    conn, _ = listener.accept()\n" ++
    "    with conn:\n" ++
    "        try:\n" ++
    "            with ctx.wrap_socket(conn, server_side=True) as tls_conn:\n" ++
    "                data = b''\n" ++
    "                while b'\\r\\n\\r\\n' not in data:\n" ++
    "                    chunk = tls_conn.recv(4096)\n" ++
    "                    if not chunk:\n" ++
    "                        break\n" ++
    "                    data += chunk\n" ++
    "                if not data:\n" ++
    "                    continue\n" ++
    "                hdr = (\n" ++
    "                    b'HTTP/1.1 200 OK\\r\\n'\n" ++
    "                    b'Content-Type: text/plain\\r\\n'\n" ++
    "                    b'Content-Length: ' + str(len(payload)).encode() + b'\\r\\n'\n" ++
    "                    b'Connection: keep-alive\\r\\n\\r\\n'\n" ++
    "                )\n" ++
    "                tls_conn.sendall(hdr)\n" ++
    "                tls_conn.sendall(payload)\n" ++
    "                time.sleep(2.0)\n" ++
    "                break\n" ++
    "        except ssl.SSLError:\n" ++
    "            continue\n" ++
    "listener.close()\n";

const python_tls_head_keepalive_server_script =
    "import socket\n" ++
    "import ssl\n" ++
    "import sys\n" ++
    "import time\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "cert = sys.argv[2]\n" ++
    "key = sys.argv[3]\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(1)\n" ++
    "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n" ++
    "ctx.load_cert_chain(certfile=cert, keyfile=key)\n" ++
    "conn, _ = listener.accept()\n" ++
    "with conn:\n" ++
    "    with ctx.wrap_socket(conn, server_side=True) as tls_conn:\n" ++
    "        data = b''\n" ++
    "        while b'\\r\\n\\r\\n' not in data:\n" ++
    "            chunk = tls_conn.recv(4096)\n" ++
    "            if not chunk:\n" ++
    "                break\n" ++
    "            data += chunk\n" ++
    "        tls_conn.sendall(\n" ++
    "            b'HTTP/1.1 403 Forbidden\\r\\n'\n" ++
    "            b'Content-Length: 243\\r\\n'\n" ++
    "            b'Content-Type: application/xml\\r\\n'\n" ++
    "            b'Connection: keep-alive\\r\\n\\r\\n'\n" ++
    "        )\n" ++
    "        time.sleep(30.0)\n" ++
    "listener.close()\n";

const python_close_delimited_server_script =
    "import socket\n" ++
    "import sys\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(4)\n" ++
    "for _ in range(4):\n" ++
    "    conn, _ = listener.accept()\n" ++
    "    with conn:\n" ++
    "        data = b''\n" ++
    "        while b'\\r\\n\\r\\n' not in data:\n" ++
    "            chunk = conn.recv(4096)\n" ++
    "            if not chunk:\n" ++
    "                break\n" ++
    "            data += chunk\n" ++
    "        conn.sendall(b'HTTP/1.1 200 OK\\r\\nContent-Type: text/plain\\r\\n\\r\\nok')\n" ++
    "listener.close()\n";

const python_slow_drip_server_script =
    "import socket\n" ++
    "import sys\n" ++
    "import time\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(1)\n" ++
    "conn, _ = listener.accept()\n" ++
    "with conn:\n" ++
    "    data = b''\n" ++
    "    while b'\\r\\n\\r\\n' not in data:\n" ++
    "        chunk = conn.recv(4096)\n" ++
    "        if not chunk:\n" ++
    "            break\n" ++
    "        data += chunk\n" ++
    "    conn.sendall(b'HTTP/1.1 200 OK\\r\\nContent-Length: 10\\r\\nConnection: close\\r\\n\\r\\n')\n" ++
    "    try:\n" ++
    "        for _ in range(10):\n" ++
    "            conn.sendall(b'x')\n" ++
    "            time.sleep(0.1)\n" ++
    "    except (BrokenPipeError, ConnectionResetError):\n" ++
    "        pass\n" ++
    "listener.close()\n";

const python_bounded_response_server_script =
    "import socket\n" ++
    "import sys\n" ++
    "\n" ++
    "port = int(sys.argv[1])\n" ++
    "listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n" ++
    "listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n" ++
    "listener.bind(('127.0.0.1', port))\n" ++
    "listener.listen(4)\n" ++
    "print(listener.getsockname()[1], flush=True)\n" ++
    "for _ in range(int(sys.argv[2]) if len(sys.argv) > 2 else 4):\n" ++
    "    conn, _ = listener.accept()\n" ++
    "    with conn:\n" ++
    "        data = b''\n" ++
    "        while b'\\r\\n\\r\\n' not in data:\n" ++
    "            chunk = conn.recv(4096)\n" ++
    "            if not chunk:\n" ++
    "                break\n" ++
    "            data += chunk\n" ++
    "        body = b'x' * 32\n" ++
    "        conn.sendall(b'HTTP/1.1 200 OK\\r\\nContent-Length: 32\\r\\nConnection: close\\r\\n\\r\\n' + body)\n" ++
    "listener.close()\n";

fn reserveEphemeralPort(io: Io) !u16 {
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try socket_mod.TcpListener.init(listen_addr, io);
    defer listener.deinit();
    return listener.getLocalAddress().ip4.port;
}

fn getWithRetry(client: *Client, io: Io, url: []const u8, max_attempts: usize) !Response {
    return requestWithRetry(client, io, .GET, url, max_attempts);
}

fn requestWithRetry(client: *Client, io: Io, method: types.Method, url: []const u8, max_attempts: usize) !Response {
    var attempts: usize = 0;
    while (attempts < max_attempts) : (attempts += 1) {
        return client.request(method, url, .{}) catch |err| {
            if (err != error.ConnectionRefused or attempts + 1 >= max_attempts) return err;
            io.sleep(Io.Duration.fromMilliseconds(100), .awake) catch {};
            continue;
        };
    }
    unreachable;
}

test "close-delimited H1 responses are evicted for buffered and writer requests" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_close_delimited_server_script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(Io.Duration.fromMilliseconds(500), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = true,
        .retry_policy = .{ .max_retries = 0 },
    });
    defer client.deinit();

    for (0..2) |_| {
        var response = try getWithRetry(&client, io, url, 20);
        defer response.deinit();
        try std.testing.expectEqualStrings("ok", response.body.?);
        try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
    }

    for (0..2) |_| {
        var output = std.ArrayListUnmanaged(u8).empty;
        defer output.deinit(allocator);
        var response = try client.getToWriter(
            url,
            .{},
            arrayListWriter(&output, allocator),
            null,
            null,
        );
        defer response.deinit();
        try std.testing.expectEqualStrings("ok", output.items);
        try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
    }
}

test "buffered H1 timeout evicts an interrupted pooled connection" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_slow_drip_server_script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(Io.Duration.fromMilliseconds(500), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = true,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 120, .read_ms = 1_000, .write_ms = 1_000 },
    });
    defer client.deinit();

    try std.testing.expectError(error.Timeout, getWithRetry(&client, io, url, 20));
    try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
}

test "per-request response limit rejects the body before allocation" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_bounded_response_server_script });
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", "0" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    var stdout_buffer: [64]u8 = undefined;
    var stdout_reader = child.stdout.?.readerStreaming(io, &stdout_buffer);
    const port_line = (try stdout_reader.interface.takeDelimiter('\n')) orelse return error.TestServerExited;
    const port = try std.fmt.parseUnsigned(u16, port_line, 10);

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
    });
    defer client.deinit();

    try std.testing.expectError(
        error.ResponseTooLarge,
        client.request(.GET, url, .{ .max_response_size = 16 }),
    );

    var streamed = std.ArrayListUnmanaged(u8).empty;
    defer streamed.deinit(allocator);
    try std.testing.expectError(
        error.ResponseTooLarge,
        client.getToWriter(
            url,
            .{ .max_response_size = 16 },
            arrayListWriter(&streamed, allocator),
            null,
            null,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), streamed.items.len);
}

test "request task admission bounds handoff retries cancellation and deadlines" {
    const Fixture = struct {
        ns: i96 = 0,
        sleeps: usize = 0,
        task_canceled: bool = false,
        external_canceled: std.atomic.Value(bool) = .init(false),
        cancel_on_sleep: enum { none, task, external } = .none,
        frozen_clock: bool = false,
        fn now(raw: ?*anyopaque, _: Io.Clock) Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.ns };
        }
        fn check(raw: ?*anyopaque) Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.task_canceled) return error.Canceled;
        }
        fn sleep(raw: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.sleeps += 1;
            if (!self.frozen_clock) self.ns += timeout.duration.raw.nanoseconds;
            switch (self.cancel_on_sleep) {
                .none => {},
                .task => self.task_canceled = true,
                .external => self.external_canceled.store(true, .release),
            }
            try check(raw);
        }
    };
    const Select = struct {
        pub const Field = enum { request };
        failures: usize,
        attempts: usize = 0,
        fn concurrent(self: *@This(), comptime _: Field, function: anytype, args: anytype) Io.ConcurrentError!void {
            self.attempts += 1;
            if (self.attempts <= self.failures) return error.ConcurrencyUnavailable;
            @call(.auto, function, args);
        }
        fn send(count: *usize) void {
            count.* += 1;
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.now = Fixture.now;
    vtable.checkCancel = Fixture.check;
    vtable.sleep = Fixture.sleep;
    var fixture: Fixture = .{};
    const io: Io = .{ .userdata = &fixture, .vtable = &vtable };
    var sends: usize = 0;
    var select: Select = .{ .failures = 3 };
    var admission = TaskAdmission.init(io, 1000, null);
    try admission.concurrent(&select, .request, Select.send, .{&sends});
    try std.testing.expectEqual(@as(usize, 1), sends);
    try std.testing.expectEqual(@as(usize, 3), fixture.sleeps);

    // Permanent saturation stays bounded, even without a ticking clock.
    for ([_]bool{ false, true }) |frozen| {
        fixture = .{ .frozen_clock = frozen };
        select = .{ .failures = std.math.maxInt(usize) };
        admission = .init(io, null, null);
        try std.testing.expectError(error.ConcurrencyUnavailable, admission.concurrent(&select, .request, Select.send, .{&sends}));
        try std.testing.expect(select.attempts <= 32);
        try std.testing.expect(fixture.ns <= 25 * std.time.ns_per_ms);
    }
    fixture = .{};
    select = .{ .failures = std.math.maxInt(usize) };
    admission = .init(io, 1, null);
    try std.testing.expectError(error.Timeout, admission.concurrent(&select, .request, Select.send, .{&sends}));
    try std.testing.expect(fixture.ns < 2 * std.time.ns_per_ms);
    for ([_]@TypeOf(fixture.cancel_on_sleep){ .task, .external }) |cancel| {
        fixture = .{ .cancel_on_sleep = cancel };
        select = .{ .failures = std.math.maxInt(usize) };
        admission = .init(io, null, .fromAtomic(&fixture.external_canceled));
        const expected = if (cancel == .task) error.Canceled else error.Cancelled;
        try std.testing.expectError(expected, admission.concurrent(&select, .request, Select.send, .{&sends}));
        try std.testing.expectEqual(@as(usize, 1), select.attempts);
    }
    try std.testing.expectEqual(@as(usize, 1), sends);
    fixture = .{ .ns = 2 * std.time.ns_per_ms };
    var stop = std.atomic.Value(u32).init(0);
    try std.testing.expectEqual(RequestWatchdogOutcome.timed_out, try waitForRequestDeadline(io, &stop, null, 1));
    // Time spent admitting the watchdog cannot restart the expired deadline.
    try std.testing.expectEqual(@as(usize, 0), fixture.sleeps);
}

test "request task admission saturation refuses before sending" {
    const allocator = std.testing.allocator;
    var io_impl = Io.Threaded.init(allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(1) });
    defer io_impl.deinit();
    const io = io_impl.io();
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .connect_ms = 30_000, .request_ms = 30_000 },
    });
    defer client.deinit();
    var sends = std.atomic.Value(usize).init(0);
    const observer: Request.DeliveryObserver = .{
        .context = &sends,
        .before_send = struct {
            fn send(raw: *anyopaque) void {
                const count: *std.atomic.Value(usize) = @ptrCast(@alignCast(raw));
                _ = count.fetchAdd(1, .monotonic);
            }
        }.send,
    };
    var cancel = std.atomic.Value(bool).init(false);
    const signals = [_]?CancellationToken{ null, .fromAtomic(&cancel) };
    {
        var blocked: Io.Event = .unset;
        var busy = try io.concurrent(Io.Event.wait, .{ &blocked, io });
        defer busy.cancel(io) catch {};
        for (signals) |signal| {
            const options: RequestOptions = .{ .cancellation = signal, .delivery_observer = observer };
            try std.testing.expectError(error.ConcurrencyUnavailable, client.get("http://127.0.0.1:1/", options));
        }
    }
    // Streaming still admits a watchdog before its network task.
    for (signals) |signal| {
        const options: RequestOptions = .{ .cancellation = signal, .delivery_observer = observer };
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(allocator);
        try std.testing.expectError(error.ConcurrencyUnavailable, client.getToWriter("http://127.0.0.1:1/", options, arrayListWriter(&bytes, allocator), null, null));
        try std.testing.expectEqual(@as(usize, 0), bytes.items.len);
    }
    try std.testing.expectError(error.ConcurrencyUnavailable, client.connectHost("127.0.0.1", 1, null));
    try std.testing.expectEqual(@as(usize, 0), sends.load(.acquire));
}

test "request task admission needs only one worker for bounded buffered requests" {
    const TestServer = @import("../testing.zig").TestServer;
    const allocator = std.testing.allocator;
    var pool = Io.Threaded.init(allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(1) });
    defer pool.deinit();
    var client = Client.initWithConfig(allocator, pool.io(), .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .connect_ms = 5000, .request_ms = 5000 },
    });
    defer client.deinit();
    var cancelled = std.atomic.Value(bool).init(false);
    for ([_]?CancellationToken{ null, .fromAtomic(&cancelled) }) |signal| {
        var server = try TestServer.start(allocator, std.testing.io, &.{.{ .method = .GET, .path = "/", .respond = .{ .body = "ok" } }});
        defer server.deinit();
        var serving = try std.testing.io.concurrent(TestServer.handleOne, .{&server});
        defer serving.cancel(std.testing.io) catch {};
        var response = try client.get(server.baseUrl(), .{ .cancellation = signal });
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        try serving.await(std.testing.io);
        try std.testing.expectEqual(@as(usize, 1), server.routeHitCount(0));
    }
}

test "request task admission drains a dispatched mutation when the waiting caller is cancelled" {
    const fixture = @import("../testing.zig");
    const io = std.testing.io;
    const Task = struct {
        var received: Io.Event = .unset;

        fn observe(_: fixture.RequestInfo) !void {
            received.set(std.testing.io);
        }

        fn send(client: *Client, url: []const u8) !void {
            var response = try client.request(.POST, url, .{ .borrowed_body = "mutation" });
            response.deinit();
        }
    };
    Task.received = .unset;
    var server = try fixture.TestServer.start(std.testing.allocator, io, &.{.{
        .method = .POST,
        .path = "/",
        .assert_request = Task.observe,
        .respond = .{ .wait_for_disconnect_ms = 5000 },
    }});
    defer server.deinit();
    var serving = try io.concurrent(fixture.TestServer.handleOne, .{&server});
    defer serving.cancel(io) catch {};
    var client = Client.initWithConfig(std.testing.allocator, io, .{
        .keep_alive = true,
        .timeouts = .{ .request_ms = 30_000 },
    });
    defer client.deinit();
    var caller = try io.concurrent(Task.send, .{ &client, server.baseUrl() });
    defer caller.cancel(io) catch {};
    try Task.received.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    try std.testing.expectError(error.Canceled, caller.cancel(io));
    // abortRequest uses zero linger on native sockets. The server can
    // observe a reset instead of EOF, but must never time out.
    serving.await(io) catch |err| switch (err) {
        error.RecvFailed => {},
        else => return err,
    };
    try std.testing.expectEqual(@as(usize, 1), server.routeHitCount(0));
    try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
}

test "successful H1 requests do not wait for their timeout deadline" {
    const allocator = std.testing.allocator;
    const rounds = 8;
    // Reproduce a saturated async pool deterministically. A watchdog submitted
    // with `Io.async` runs eagerly in this configuration and blocks its caller
    // before the completed request result can be observed.
    var io_impl = std.Io.Threaded.init(allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(2) });
    defer io_impl.deinit();
    const io = io_impl.io();
    const fixture_io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(fixture_io, .{ .sub_path = "server.py", .data = python_bounded_response_server_script });
    var child = std.process.spawn(fixture_io, .{
        .argv = &.{ "python3", "server.py", "0", std.fmt.comptimePrint("{d}", .{4 * rounds}) },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(fixture_io);
    var stdout_buffer: [64]u8 = undefined;
    var stdout_reader = child.stdout.?.readerStreaming(fixture_io, &stdout_buffer);
    const port_line = (try stdout_reader.interface.takeDelimiter('\n')) orelse return error.TestServerExited;
    const port = try std.fmt.parseUnsigned(u16, port_line, 10);

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .connect_ms = 30_000, .request_ms = 30_000, .read_ms = 30_000, .write_ms = 30_000 },
    });
    defer client.deinit();
    var cancellation = std.atomic.Value(bool).init(false);
    var sends = std.atomic.Value(usize).init(0);
    const observer: Request.DeliveryObserver = .{
        .context = &sends,
        .before_send = struct {
            fn observe(context: *anyopaque) void {
                const count: *std.atomic.Value(usize) = @ptrCast(@alignCast(context));
                _ = count.fetchAdd(1, .monotonic);
            }
        }.observe,
    };

    const started_ms = common.milliTimestamp(io);
    // Sequential requests must also tolerate the interval between group
    // completion and the executor returning its worker to the admission pool.
    for (0..rounds) |_| {
        var ordinary_response = try client.get(url, .{ .delivery_observer = observer });
        ordinary_response.deinit();

        var ordinary_streamed = std.ArrayListUnmanaged(u8).empty;
        defer ordinary_streamed.deinit(allocator);
        var ordinary_streamed_response = try client.getToWriter(
            url,
            .{ .delivery_observer = observer },
            arrayListWriter(&ordinary_streamed, allocator),
            null,
            null,
        );
        ordinary_streamed_response.deinit();
        try std.testing.expectEqual(@as(usize, 32), ordinary_streamed.items.len);

        var response = try client.get(url, .{ .cancellation = .fromAtomic(&cancellation), .delivery_observer = observer });
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);

        var streamed = std.ArrayListUnmanaged(u8).empty;
        defer streamed.deinit(allocator);
        var streamed_response = try client.getToWriter(
            url,
            .{ .cancellation = .fromAtomic(&cancellation), .delivery_observer = observer },
            arrayListWriter(&streamed, allocator),
            null,
            null,
        );
        defer streamed_response.deinit();
        try std.testing.expectEqual(@as(usize, 32), streamed.items.len);
    }
    try std.testing.expectEqual(@as(usize, 4 * rounds), sends.load(.acquire));
    try std.testing.expect(common.milliTimestamp(io) - started_ms < 2_000 * rounds);
}

test "request cancellation before socket publication prevents sending" {
    const allocator = std.testing.allocator;
    const fixture_io = std.testing.io;
    const TestServer = @import("../testing.zig").TestServer;
    const Fixture = struct {
        fn canceledShutdown(_: ?*anyopaque, _: Io.net.Socket.Handle, _: Io.net.ShutdownHow) Io.net.ShutdownError!void {
            // A request task canceled while connect completes can reach socket
            // publication with cancellation still pending. Shutdown is itself
            // a cancellation point, so it need not perform the syscall.
            return error.Canceled;
        }

        fn serve(server: *TestServer) !void {
            server.handleOne() catch |err| switch (err) {
                error.EmptyRequest => {}, // The canceled attempt closed before sending.
                else => return err,
            };
        }
    };
    var vtable = fixture_io.vtable.*;
    vtable.netShutdown = Fixture.canceledShutdown;
    const io: Io = .{ .userdata = fixture_io.userdata, .vtable = &vtable };
    for ([_]bool{ false, true }) |keep_alive| {
        for ([_]bool{ false, true }) |streamed| {
            var server = try TestServer.start(allocator, fixture_io, &.{.{ .method = .POST, .path = "/", .respond = .{ .body = "ok" } }});
            defer server.deinit();
            var serving = try fixture_io.concurrent(Fixture.serve, .{&server});
            defer serving.cancel(fixture_io) catch {};
            var client = Client.initWithConfig(allocator, io, .{ .keep_alive = keep_alive });
            defer client.deinit();
            var req = try Request.init(allocator, .POST, server.baseUrl());
            defer req.deinit();
            try req.setBody("mutation");
            var interrupt: RequestInterrupt = .{};
            // Force the watchdog to win after the retry/admission checks but
            // before the newly connected socket is published.
            interrupt.cancelled.store(true, .release);
            var bytes: std.ArrayListUnmanaged(u8) = .empty;
            defer bytes.deinit(allocator);
            const result = if (streamed)
                client.executeRequestToWriterOnce(&req, null, null, arrayListWriter(&bytes, allocator), null, null, &interrupt)
            else
                client.executeRequestOnce(&req, null, null, &interrupt);
            if (result) |response_value| {
                var response = response_value;
                response.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                try std.testing.expectEqual(error.Cancelled, err);
            }
            // Both the shared socket ceiling and pooled checkout reject before dialing.
            serving.cancel(fixture_io) catch {};
            try std.testing.expectEqual(@as(usize, 0), server.routeHitCount(0));
            try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
            try std.testing.expectEqual(@as(usize, 0), bytes.items.len);
        }
    }
}

test "H1 transport cancellation interrupts an active response read" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_slow_drip_server_script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(Io.Duration.fromMilliseconds(500), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 30_000, .read_ms = 30_000, .write_ms = 30_000 },
    });
    defer client.deinit();

    var cancellation = std.atomic.Value(bool).init(false);
    const CancelTask = struct {
        fn run(task_io: Io, signal: *std.atomic.Value(bool)) void {
            task_io.sleep(Io.Duration.fromMilliseconds(120), .awake) catch {};
            signal.store(true, .release);
        }
    };
    var cancel_future = try io.concurrent(CancelTask.run, .{ io, &cancellation });
    defer cancel_future.await(io);

    const started_ms = common.milliTimestamp(io);
    try std.testing.expectError(
        error.Cancelled,
        client.get(url, .{ .cancellation = .fromAtomic(&cancellation) }),
    );
    try std.testing.expect(common.milliTimestamp(io) - started_ms < 1_000);
}

test "writer H1 timeout evicts an interrupted pooled connection" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_slow_drip_server_script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);
    io.sleep(Io.Duration.fromMilliseconds(500), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = true,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 120, .read_ms = 1_000, .write_ms = 1_000 },
    });
    defer client.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);
    const started_ms = common.milliTimestamp(io);
    try std.testing.expectError(error.Timeout, client.getToWriter(url, .{}, arrayListWriter(&out, allocator), null, null));
    const elapsed_ms = common.milliTimestamp(io) - started_ms;
    try std.testing.expect(elapsed_ms < 750);
    try std.testing.expectEqual(@as(usize, 0), client.pool.stats().total);
}

test "TLS defaults require hybrid exchange and forbid redirects to plaintext" {
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    try std.testing.expectEqual(.hybrid_on_tls, client.config.tls_key_exchange);
    try client.checkKeyExchangePolicy(false);
    try client.checkKeyExchangePolicy(true);
    const origin = try Uri.parse("https://localhost/");
    try std.testing.expectError(error.UnsafeRedirect, client.resolveRedirectUrl(origin, "http://localhost/"));
}

test "TLS client refuses policy edits on a running connection pool" {
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    client.config.tls_key_exchange = .require_hybrid;
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, client.get("https://localhost", .{}));
}

test "TLS mixed peer profile strengthens HTTPS without changing scheme admission" {
    var mixed = Client.initWithConfig(std.testing.allocator, std.testing.io, .{ .https_profile = .mlkem1024_mldsa87 });
    defer mixed.deinit();
    try mixed.checkKeyExchangePolicy(false);
    try mixed.checkKeyExchangePolicy(true);
    try std.testing.expectEqual(.require_mlkem1024_mldsa87, mixed.tls_pool.context.key_exchange_policy);
    try std.testing.expectError(error.UnsafeRedirect, mixed.resolveRedirectUrl(try Uri.parse("https://localhost/"), "http://localhost/"));
    mixed.config.https_profile = .inherit;
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, mixed.checkKeyExchangePolicy(true));

    var strict = Client.initWithConfig(std.testing.allocator, std.testing.io, .{
        .tls_key_exchange = .require_hybrid,
        .https_profile = .mlkem1024_mldsa87,
    });
    defer strict.deinit();
    try strict.checkKeyExchangePolicy(true);
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, strict.checkKeyExchangePolicy(false));
    strict.config.tls_key_exchange = .hybrid_on_tls;
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, strict.checkKeyExchangePolicy(false));
}

test "TLS PQ policy enforces the selected group against OpenSSL" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    const available = std.process.run(alloc, io, .{ .argv = &.{ "openssl", "list", "-tls1_3", "-tls-groups" } }) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    defer alloc.free(available.stdout);
    defer alloc.free(available.stderr);
    if (std.mem.indexOf(u8, available.stdout, "SecP384r1MLKEM1024") == null) return error.SkipZigTest;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    const ca_path = try tmp.dir.realPathFileAlloc(io, "cert.pem", alloc);
    defer alloc.free(ca_path);

    const Case = struct { group: []const u8, policy: @FieldType(ClientConfig, "tls_key_exchange"), accepted: bool, tls12: bool = false };
    const Event = struct {
        info: ?@import("../tls/tls.zig").HandshakeInfo = null,
        fn record(ptr: *anyopaque, _: []const u8, info: @import("../tls/tls.zig").HandshakeInfo) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.info = info;
        }
    };
    for ([_]Case{
        .{ .group = "SecP384r1MLKEM1024", .policy = .hybrid_on_tls, .accepted = true },
        .{ .group = "X25519MLKEM768", .policy = .hybrid_on_tls, .accepted = true },
        .{ .group = "P-256", .policy = .hybrid_on_tls, .accepted = false },
        .{ .group = "P-256", .policy = .hybrid_on_tls, .accepted = false, .tls12 = true },
        .{ .group = "X25519MLKEM768:P-256", .policy = .prefer_hybrid, .accepted = true },
        .{ .group = "P-256", .policy = .prefer_hybrid, .accepted = true },
        .{ .group = "P-256", .policy = .prefer_hybrid, .accepted = false, .tls12 = true },
        .{ .group = "SecP384r1MLKEM1024", .policy = .require_mlkem1024, .accepted = true },
        .{ .group = "X25519MLKEM768", .policy = .require_hybrid, .accepted = true },
        .{ .group = "X25519MLKEM768", .policy = .require_mlkem1024, .accepted = false },
        .{ .group = "P-256", .policy = .require_hybrid, .accepted = false },
        .{ .group = "P-256", .policy = .compatible, .accepted = true },
        .{ .group = "P-256", .policy = .compatible, .accepted = true, .tls12 = true },
        .{ .group = "P-256", .policy = .require_hybrid, .accepted = false, .tls12 = true },
    }) |case| {
        const port = try reserveEphemeralPort(io);
        var address_buf: [32]u8 = undefined;
        const address = try std.fmt.bufPrint(&address_buf, "127.0.0.1:{d}", .{port});
        var child = try std.process.spawn(io, .{
            .argv = &.{ "openssl", "s_server", "-accept", address, if (case.tls12) "-tls1_2" else "-tls1_3", "-groups", case.group, "-cert", "cert.pem", "-key", "key.pem", "-www", "-quiet" },
            .cwd = .{ .dir = tmp.dir },
            .stdin = .ignore,
            .stdout = .ignore,
            .stderr = .ignore,
        });
        defer child.kill(io);
        var event = Event{};
        var client = Client.initWithConfig(alloc, io, .{
            .tls_handshake_observer = .{ .context = &event, .record = Event.record },
            .tls_key_exchange = case.policy,
            .tls_ca_file = ca_path,
            .retry_policy = .{ .max_retries = 0 },
            .timeouts = .{ .request_ms = 3000 },
        });
        defer client.deinit();
        var url_buf: [64]u8 = undefined;
        const url = try std.fmt.bufPrint(&url_buf, "https://{s}/", .{address});
        if (case.accepted) {
            var response = try getWithRetry(&client, io, url, 20);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
        } else {
            try std.testing.expectError(error.TlsAlert, getWithRetry(&client, io, url, 20));
            try std.testing.expect(event.info == null);
        }
        if (case.accepted) {
            const negotiated = event.info orelse return error.MissingHandshakeInfo;
            try std.testing.expectEqual(if (case.tls12) std.crypto.tls.ProtocolVersion.tls_1_2 else .tls_1_3, negotiated.version);
            try std.testing.expectEqualStrings(if (std.mem.eql(u8, case.group, "P-256")) "secp256r1" else std.mem.sliceTo(case.group, ':'), negotiated.groupName());
        }
        if (case.policy.requiresTls()) try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, client.get("http://127.0.0.1/", .{}));
    }
}

test "TLS requires ML-DSA-87 authentication and ML-KEM-1024 against OpenSSL" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    const available = std.process.run(alloc, io, .{ .argv = &.{ "openssl", "list", "-tls1_3", "-tls-signature-algorithms" } }) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    defer alloc.free(available.stdout);
    defer alloc.free(available.stderr);
    if (std.mem.indexOf(u8, available.stdout, "mldsa87") == null) return error.SkipZigTest;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "classical.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "classical.key", .data = test_tls_key_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "leaf.ext", .data = "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "client-only.ext", .data = "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=IP:127.0.0.1\n" });
    const commands: []const []const []const u8 = &.{
        &.{ "openssl", "req", "-new", "-x509", "-newkey", "ML-DSA-87", "-noenc", "-subj", "/CN=Antfly PQ Test CA", "-days", "2", "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", "pq-ca.key", "-out", "pq-ca.pem" },
        &.{ "openssl", "req", "-new", "-newkey", "ML-DSA-87", "-noenc", "-subj", "/CN=Antfly Test Server", "-keyout", "leaf.key", "-out", "leaf.csr" },
        &.{ "openssl", "x509", "-req", "-in", "leaf.csr", "-CA", "pq-ca.pem", "-CAkey", "pq-ca.key", "-set_serial", "1", "-days", "1", "-extfile", "leaf.ext", "-out", "leaf.pem" },
        &.{ "openssl", "x509", "-req", "-in", "leaf.csr", "-CA", "classical.pem", "-CAkey", "classical.key", "-set_serial", "2", "-days", "1", "-extfile", "leaf.ext", "-out", "classical-issued.pem" },
        &.{ "openssl", "x509", "-req", "-in", "leaf.csr", "-CA", "pq-ca.pem", "-CAkey", "pq-ca.key", "-set_serial", "3", "-days", "1", "-extfile", "client-only.ext", "-out", "client-only.pem" },
    };
    for (commands) |argv| {
        const result = try std.process.run(alloc, io, .{ .argv = argv, .cwd = .{ .dir = tmp.dir } });
        defer alloc.free(result.stdout);
        defer alloc.free(result.stderr);
        if (result.term != .exited or result.term.exited != 0) {
            std.debug.print("OpenSSL certificate generation failed: {s}\n", .{result.stderr});
            return error.CertificateGenerationFailed;
        }
    }

    const Case = struct {
        group: []const u8 = "SecP384r1MLKEM1024",
        leaf: []const u8 = "leaf.pem",
        key: []const u8 = "leaf.key",
        trust: []const u8 = "pq-ca.pem",
        failure: ?anyerror = null,
        verify_ssl: bool = true,
        mixed: bool = false,
    };
    for ([_]Case{
        .{},
        .{ .mixed = true },
        .{ .mixed = true, .group = "X25519MLKEM768", .failure = error.TlsAlert },
        .{ .mixed = true, .leaf = "classical.pem", .key = "classical.key", .trust = "classical.pem", .failure = error.TlsAlert },
        .{ .group = "X25519MLKEM768", .failure = error.TlsAlert },
        .{ .leaf = "classical.pem", .key = "classical.key", .trust = "classical.pem", .failure = error.TlsAlert },
        .{ .leaf = "classical-issued.pem", .trust = "classical.pem", .failure = error.TlsAuthenticationPolicyMismatch },
        .{ .trust = "classical.pem", .failure = error.TlsCertificateNotVerified },
        .{ .leaf = "client-only.pem", .failure = error.TlsAuthenticationPolicyMismatch },
        .{ .verify_ssl = false, .failure = error.TlsAuthenticationPolicyMismatch },
    }) |case| {
        const ca_path = try tmp.dir.realPathFileAlloc(io, case.trust, alloc);
        defer alloc.free(ca_path);
        const port = try reserveEphemeralPort(io);
        var address_buf: [32]u8 = undefined;
        const address = try std.fmt.bufPrint(&address_buf, "127.0.0.1:{d}", .{port});
        var child = try std.process.spawn(io, .{
            .argv = &.{ "openssl", "s_server", "-accept", address, "-tls1_3", "-groups", case.group, "-cert", case.leaf, "-key", case.key, "-www", "-quiet" },
            .cwd = .{ .dir = tmp.dir },
            .stdin = .ignore,
            .stdout = .ignore,
            .stderr = .ignore,
        });
        defer child.kill(io);
        var client = Client.initWithConfig(alloc, io, .{
            .tls_key_exchange = if (case.mixed) .hybrid_on_tls else .require_mlkem1024_mldsa87,
            .https_profile = if (case.mixed) .mlkem1024_mldsa87 else .inherit,
            .keep_alive = !case.mixed,
            .tls_ca_file = ca_path,
            .verify_ssl = case.verify_ssl,
            .retry_policy = .{ .max_retries = 0 },
            .timeouts = .{ .request_ms = 3000 },
        });
        defer client.deinit();
        var url_buf: [64]u8 = undefined;
        const url = try std.fmt.bufPrint(&url_buf, "https://{s}/", .{address});
        if (case.failure) |failure| {
            try std.testing.expectError(failure, getWithRetry(&client, io, url, 20));
        } else {
            var response = try getWithRetry(&client, io, url, 20);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
        }
    }
}

test "HTTPS verified round trip preserves separate bounded transport and body ownership" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_tls_server_script });

    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{
            "python3",
            "server.py",
            port_arg,
            "cert.pem",
            "key.pem",
            "request.bin",
        },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);

    io.sleep(Io.Duration.fromMilliseconds(1000), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "https://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);

    const ca_path = try tmp.dir.realPathFileAlloc(io, "cert.pem", allocator);
    defer allocator.free(ca_path);
    const Quota = @import("../util/quota_allocator.zig").QuotaAllocator;
    var overall = Quota{ .backing = allocator, .limit = (8 << 20) + try Client.bufferedResponseBodyPeakBytes(4096) };
    defer std.debug.assert(overall.live == 0);
    var quota = Quota{ .backing = overall.allocator(), .limit = 8 << 20 };
    defer std.debug.assert(quota.live == 0);
    var client = Client.initWithConfig(quota.allocator(), io, .{
        .http1_response_body_allocator = overall.allocator(),
        .max_response_size = 4096,
        .tls_key_exchange = .compatible,
        .tls_ca_file = ca_path,
        .keep_alive = false,
        .verify_ssl = true,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 2_000, .read_ms = 2_000, .write_ms = 2_000 },
    });
    defer client.deinit();

    var resp = try getWithRetry(&client, io, url, 50);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try std.testing.expectEqualStrings("ok", resp.body orelse "");

    const request = try tmp.dir.readFileAlloc(io, "request.bin", allocator, .limited(4096));
    defer allocator.free(request);
    const expected_host = try std.fmt.allocPrint(allocator, "Host: 127.0.0.1:{d}\r\n", .{port});
    defer allocator.free(expected_host);
    try std.testing.expect(std.mem.startsWith(u8, request, "GET / HTTP/1.1\r\n"));
    try std.testing.expect(std.mem.indexOf(u8, request, expected_host) != null);
    try std.testing.expect(std.mem.indexOf(u8, request, "Connection: close\r\n") != null);
}

fn expectChunkedCompressedResponse(mode: []const u8, to_writer: bool) !void {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_tls_chunked_compressed_server_script });

    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{
            "python3",
            "server.py",
            port_arg,
            "cert.pem",
            "key.pem",
            mode,
        },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);

    io.sleep(Io.Duration.fromMilliseconds(1000), .awake) catch {};

    const url = try std.fmt.allocPrint(allocator, "https://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);

    const ca_path = try tmp.dir.realPathFileAlloc(io, "cert.pem", allocator);
    defer allocator.free(ca_path);
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .verify_ssl = true,
        .tls_key_exchange = .compatible,
        .tls_ca_file = ca_path,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 2_000, .read_ms = 2_000, .write_ms = 2_000 },
    });
    defer client.deinit();

    if (to_writer) {
        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(allocator);
        var resp = client.getToWriter(url, .{}, arrayListWriter(&out, allocator), null, null) catch |err| {
            std.debug.print("compressed HTTPS writer mode={s} error={s}\n", .{ mode, @errorName(err) });
            return err;
        };
        defer resp.deinit();

        try std.testing.expectEqual(@as(u16, 200), resp.status.code);
        try std.testing.expect(resp.body == null);
        try std.testing.expectEqualStrings("{\"ok\":true}\n", out.items);
    } else {
        var resp = getWithRetry(&client, io, url, 50) catch |err| {
            std.debug.print("compressed HTTPS mode={s} error={s}\n", .{ mode, @errorName(err) });
            return err;
        };
        defer resp.deinit();

        try std.testing.expectEqual(@as(u16, 200), resp.status.code);
        try std.testing.expectEqualStrings("{\"ok\":true}\n", resp.body orelse "");
        try std.testing.expect(resp.headers.get(HeaderName.CONTENT_ENCODING) == null);
        try std.testing.expect(resp.headers.get(HeaderName.CONTENT_LENGTH) == null);
    }
}

test "HTTPS client handles supported chunked content encodings" {
    for ([_][]const u8{ "gzip", "deflate-zlib", "deflate-raw" }) |mode| {
        try expectChunkedCompressedResponse(mode, false);
    }
}

test "HTTPS client streams supported chunked content encodings to writer" {
    for ([_][]const u8{ "gzip", "deflate-zlib", "deflate-raw" }) |mode| {
        try expectChunkedCompressedResponse(mode, true);
    }
}

test "requestToWriter follows redirects without streaming intermediate redirect body" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_redirect_writer_server_script });

    var child = std.process.spawn(io, .{
        .argv = &.{
            "python3",
            "server.py",
            "0",
        },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);

    // The child owns the listening port and signals readiness after bind.
    // Reserving/releasing a port and sleeping cannot establish either fact.
    var stdout_buffer: [64]u8 = undefined;
    var stdout_reader = child.stdout.?.readerStreaming(io, &stdout_buffer);
    const port_line = (try stdout_reader.interface.takeDelimiter('\n')) orelse return error.TestServerExited;
    const port = try std.fmt.parseUnsigned(u16, port_line, 10);

    const url = try std.fmt.allocPrint(allocator, "http://127.0.0.1:{d}/redirect", .{port});
    defer allocator.free(url);

    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 2_000, .read_ms = 2_000, .write_ms = 2_000 },
    });
    defer client.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    var resp = try client.getToWriter(url, .{}, arrayListWriter(&out, allocator), null, null);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try std.testing.expect(resp.body == null);
    try std.testing.expectEqualStrings("final-payload", out.items);
}

test "HTTPS client streams fixed content-length body with keep-alive to writer" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_tls_fixed_keepalive_server_script });

    var child = std.process.spawn(io, .{
        .argv = &.{
            "python3",
            "server.py",
            "cert.pem",
            "key.pem",
            "port.txt",
        },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);

    // Python binds port zero and publishes the selected port only after the
    // TLS context is ready, avoiding both port-reuse and fixed-sleep races.
    var port: ?u16 = null;
    var attempt: usize = 0;
    while (attempt < 100 and port == null) : (attempt += 1) {
        const raw = tmp.dir.readFileAlloc(io, "port.txt", allocator, .limited(32)) catch |err| switch (err) {
            error.FileNotFound => {
                io.sleep(Io.Duration.fromMilliseconds(50), .awake) catch {};
                continue;
            },
            else => return err,
        };
        defer allocator.free(raw);
        port = std.fmt.parseInt(u16, std.mem.trim(u8, raw, " \t\r\n"), 10) catch null;
        if (port == null) io.sleep(Io.Duration.fromMilliseconds(50), .awake) catch {};
    }
    const server_port = port orelse return error.TestExpectedEqual;

    const url = try std.fmt.allocPrint(allocator, "https://127.0.0.1:{d}/", .{server_port});
    defer allocator.free(url);

    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .tls_key_exchange = .compatible,
        .verify_ssl = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 5_000, .read_ms = 5_000, .write_ms = 5_000 },
    });
    defer client.deinit();

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    var resp = try client.getToWriter(url, .{}, arrayListWriter(&out, allocator), null, null);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try std.testing.expectEqual(@as(usize, 16 * 16384), out.items.len);
    try std.testing.expect(resp.body == null);
}

test "HTTPS HEAD returns after headers on a keep-alive connection" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    const port = try reserveEphemeralPort(io);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = python_tls_head_keepalive_server_script });

    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});

    var child = std.process.spawn(io, .{
        .argv = &.{
            "python3",
            "server.py",
            port_arg,
            "cert.pem",
            "key.pem",
        },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer child.kill(io);

    const url = try std.fmt.allocPrint(allocator, "https://127.0.0.1:{d}/object", .{port});
    defer allocator.free(url);

    var client = Client.initWithConfig(allocator, io, .{
        .tls_key_exchange = .compatible,
        .verify_ssl = false,
        .retry_policy = .{ .max_retries = 0 },
        .timeouts = .{ .request_ms = 5_000, .read_ms = 5_000, .write_ms = 5_000 },
    });
    defer client.deinit();

    var resp = try requestWithRetry(&client, io, .HEAD, url, 50);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 403), resp.status.code);
    try std.testing.expect(resp.body == null);
    try std.testing.expectEqualStrings("243", resp.headers.get(HeaderName.CONTENT_LENGTH).?);
}

// Tests for decompressBody and responseFromParser were removed — these methods
// were replaced by the streaming decompression pipeline in buildStreamingResponse.

test "request gate retains the last borrower until release owns the drain lock" {
    const Interleave = struct {
        gate: *RequestGate,
        observed_active: usize = 0,
        drained_during_release: bool = false,
        fn wait(raw: ?*anyopaque, _: *const u32, _: u32) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            // The shutdown actor owns the lock when release tries to enter.
            // If it sees zero here it may finish draining and free the client.
            self.observed_active = self.gate.active();
            self.gate.drain_mutex.unlock(std.testing.io);
            if (self.observed_active == 0) {
                self.gate.drain(std.testing.io);
                self.drained_during_release = true;
            }
        }
        fn wake(_: ?*anyopaque, ptr: *const u32, count: u32) void {
            std.testing.io.vtable.futexWake(std.testing.io.userdata, ptr, count);
        }
    };
    var gate: RequestGate = .{};
    _ = try gate.tryAcquire(std.testing.io);
    gate.close(std.testing.io);
    gate.drain_mutex.lockUncancelable(std.testing.io);
    var schedule: Interleave = .{ .gate = &gate };
    var vtable = std.testing.io.vtable.*;
    vtable.futexWaitUncancelable = Interleave.wait;
    vtable.futexWake = Interleave.wake;
    gate.release(.{ .userdata = &schedule, .vtable = &vtable });
    try std.testing.expectEqual(@as(usize, 1), schedule.observed_active);
    try std.testing.expect(!schedule.drained_during_release);
    gate.drain(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), gate.active());
}

test "request gate closes admission and drains a committed borrower" {
    const io = std.testing.io;
    var gate: RequestGate = .{};
    var lease = try gate.tryAcquire(io);
    var shutdown_done = std.atomic.Value(bool).init(false);

    const Task = struct {
        fn shutdown(request_gate: *RequestGate, done: *std.atomic.Value(bool)) std.Io.Cancelable!void {
            request_gate.closeAndDrain(std.testing.io);
            done.store(true, .release);
        }
    };

    var group = std.Io.Group.init;
    try group.concurrent(io, Task.shutdown, .{ &gate, &shutdown_done });
    while (!gate.isClosed()) try io.sleep(.fromMilliseconds(1), .awake);

    try std.testing.expectError(error.ClientShuttingDown, gate.tryAcquire(io));
    try std.testing.expect(!shutdown_done.load(.acquire));
    lease.deinit();
    try group.await(io);
    try std.testing.expect(shutdown_done.load(.acquire));
}

test "request gate shutdown immediately wakes a cancellation watchdog" {
    const io = std.testing.io;
    var gate: RequestGate = .{};
    var combined = CombinedCancellation{ .gate = &gate, .external = null };
    const cancellation = combined.token();
    var stop = std.atomic.Value(u32).init(0);
    var started = std.atomic.Value(bool).init(false);
    var outcome: RequestWatchdogOutcome = undefined;

    const Task = struct {
        fn watch(
            signal: CancellationToken,
            stop_signal: *const std.atomic.Value(u32),
            has_started: *std.atomic.Value(bool),
            result: *RequestWatchdogOutcome,
        ) anyerror!void {
            has_started.store(true, .release);
            result.* = try waitForRequestCancellationOrTimeout(
                std.testing.io,
                stop_signal,
                signal,
                std.time.ms_per_hour,
            );
        }
    };

    var future = io.async(Task.watch, .{ cancellation, &stop, &started, &outcome });
    while (!started.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    gate.close(io);
    try future.await(io);
    try std.testing.expectEqual(RequestWatchdogOutcome.cancelled, outcome);
}

test "request watchdog reports parent task cancellation as stopped" {
    const io = std.testing.io;
    var stop = std.atomic.Value(u32).init(0);
    var started = std.atomic.Value(bool).init(false);

    const Task = struct {
        fn watch(
            stop_signal: *const std.atomic.Value(u32),
            has_started: *std.atomic.Value(bool),
        ) anyerror!RequestWatchdogOutcome {
            has_started.store(true, .release);
            return waitForRequestCancellationOrTimeout(
                std.testing.io,
                stop_signal,
                null,
                std.time.ms_per_hour,
            );
        }
    };

    var future = io.async(Task.watch, .{ &stop, &started });
    while (!started.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    try std.testing.expectEqual(RequestWatchdogOutcome.stopped, try future.cancel(io));
}

test "error envelopes preserve success ceilings and the client hard ceiling" {
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{
        .max_response_size = 1024,
        .max_error_response_size = 4096,
    });
    defer client.deinit();
    for ([_]u16{ 200, 206, 301 }) |status|
        try std.testing.expectEqual(@as(usize, 256), client.responseSizeLimitForStatus(256, status));
    for ([_]u16{ 400, 404, 503 }) |status|
        try std.testing.expectEqual(@as(usize, 1024), client.responseSizeLimitForStatus(256, status));
    var request = try Request.init(std.testing.allocator, .GET, "http://example.test/");
    defer request.deinit();
    request.max_response_size = 256;
    var stream = Stream.init(1);
    client.configureH2ResponseStream(&stream, &request);
    try std.testing.expectEqual(@as(?usize, 256), stream.max_data_size);
    try std.testing.expectEqual(@as(?usize, 1024), stream.max_error_data_size);
    client.config.max_error_response_size = null;
    try std.testing.expectEqual(@as(usize, 256), client.responseSizeLimitForStatus(256, 404));
    client.configureH2ResponseStream(&stream, &request);
    try std.testing.expectEqual(@as(?usize, 256), stream.max_data_size);
    try std.testing.expectEqual(@as(?usize, null), stream.max_error_data_size);
    for ([_]usize{ 0, 128 }) |error_limit| {
        client.config.max_error_response_size = error_limit;
        try std.testing.expectEqual(error_limit, client.responseSizeLimitForStatus(256, 404));
        try std.testing.expectEqual(@as(usize, 256), client.responseSizeLimitForStatus(256, 200));
        client.configureH2ResponseStream(&stream, &request);
        try std.testing.expectEqual(@as(?usize, 256), stream.max_data_size);
        try std.testing.expectEqual(@as(?usize, error_limit), stream.max_error_data_size);
    }
}

test "H1 error envelopes use actual status for buffered and writer responses" {
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{ .max_error_response_size = 4096 });
    defer client.deinit();
    var session = TlsSession.init(TlsConfig.insecure(allocator), std.testing.io);
    defer session.deinit();
    const Case = struct {
        status: u16,
        body_bytes: usize,
        accepted: bool,
        error_limit: ?usize = 4096,
        raw_status: ?[]const u8 = null,
    };
    const cases = [_]Case{
        .{ .status = 404, .body_bytes = 352, .accepted = true },
        .{ .status = 404, .body_bytes = 4097, .accepted = false },
        .{ .status = 200, .body_bytes = 257, .accepted = false },
        .{ .status = 206, .body_bytes = 257, .accepted = false },
        .{ .status = 206, .body_bytes = 256, .accepted = true },
        .{ .status = 404, .body_bytes = 256, .accepted = true, .error_limit = null },
        .{ .status = 404, .body_bytes = 257, .accepted = false, .error_limit = null },
        .{ .status = 404, .body_bytes = 1, .accepted = false, .error_limit = 0 },
        .{ .status = 404, .body_bytes = 128, .accepted = true, .error_limit = 128 },
        .{ .status = 404, .body_bytes = 129, .accepted = false, .error_limit = 128 },
        .{ .status = 404, .body_bytes = 257, .accepted = false, .raw_status = "0404" },
        .{ .status = 404, .body_bytes = 257, .accepted = false, .raw_status = "+404" },
        .{ .status = 404, .body_bytes = 257, .accepted = false, .raw_status = "4_04" },
    };
    const payload = @as([4097]u8, @splat('e'));
    for (cases) |case| {
        client.config.max_error_response_size = case.error_limit;
        for ([_]bool{ false, true }) |to_writer| {
            var parser = Parser.initResponse(allocator);
            defer parser.deinit();
            parser.headers_only = true;
            const head = if (case.raw_status) |status|
                try std.fmt.allocPrint(allocator, "HTTP/1.1 {s} Response\r\nContent-Length: {d}\r\n\r\n", .{ status, case.body_bytes })
            else
                try std.fmt.allocPrint(allocator, "HTTP/1.1 {d} Response\r\nContent-Length: {d}\r\n\r\n", .{ case.status, case.body_bytes });
            defer allocator.free(head);
            _ = try parser.feed(head);
            try std.testing.expectEqual(case.raw_status == null, parser.status_code_is_three_digits);
            var output = std.ArrayListUnmanaged(u8).empty;
            defer output.deinit(allocator);
            const result = if (to_writer)
                client.writeStreamingResponse(&parser, &session, payload[0..case.body_bytes], .GET, 256, arrayListWriter(&output, allocator), null, null)
            else
                client.buildStreamingResponse(&parser, &session, payload[0..case.body_bytes], .GET, 256);
            if (case.accepted) {
                var response = try result;
                defer response.deinit();
                try std.testing.expectEqual(case.body_bytes, if (to_writer) output.items.len else response.body.?.len);
            } else if (!to_writer and case.raw_status == null and case.status == 404 and case.error_limit != null) {
                var response = try result;
                defer response.deinit();
                try std.testing.expectEqual(404, response.status.code);
                try std.testing.expect(response.body_omitted and response.body == null);
            } else {
                try std.testing.expectError(error.ResponseTooLarge, result);
                try std.testing.expectEqual(@as(usize, 0), output.items.len);
            }
        }
    }
}

test "oversized error bodies keep their status, retry and close the connection" {
    const TestServer = @import("../testing.zig").TestServer;
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const page = @as([20_000]u8, @splat('e'));
    var server = try TestServer.start(allocator, io, &.{.{ .path = "/", .respond = .{ .status = 503, .body = &page } }});
    defer server.deinit();
    const Serve = struct {
        fn run(target: *TestServer) !void {
            // Closing with unread data can reset the server's socket.
            for (0..3) |_| target.handleOne() catch {};
        }
    };
    var serving = try io.concurrent(Serve.run, .{&server});
    defer serving.cancel(io) catch {};
    var client = Client.initWithConfig(allocator, io, .{
        .keep_alive = true,
        .max_error_response_size = 4096,
        .retry_policy = .{ .max_retries = 2, .initial_delay_ms = 1 },
        .timeouts = .{ .connect_ms = 5000, .request_ms = 5000 },
    });
    defer client.deinit();
    var response = try client.get(server.baseUrl(), .{ .max_response_size = 16 });
    defer response.deinit();
    try std.testing.expectEqual(503, response.status.code);
    try std.testing.expect(response.body_omitted and response.body == null);
    try serving.await(io);
    try std.testing.expectEqual(3, server.routeHitCount(0));
    try std.testing.expectEqual(0, client.pool.stats().total);
}

test "error envelope writer preserves upstream response start ordering" {
    const Writer = struct {
        starts: usize = 0,
        writes: usize = 0,
        bytes: usize = 0,
        status: u16 = 0,
        content_length: ?u64 = null,
        reject: bool = false,

        pub fn startResponse(self: *@This(), response: Response) !void {
            try std.testing.expectEqual(@as(usize, 0), self.starts);
            try std.testing.expectEqual(@as(usize, 0), self.writes);
            self.starts += 1;
            self.status = response.status.code;
            self.content_length = response.contentLength();
            if (self.reject) return error.FixtureResponseRejected;
        }

        pub fn writeAll(self: *@This(), bytes: []const u8) !void {
            try std.testing.expectEqual(@as(usize, 1), self.starts);
            self.writes += 1;
            self.bytes += bytes.len;
        }
    };
    const Case = struct {
        code: u16,
        method: types.Method = .GET,
        bytes: usize,
        expected_bytes: usize,
        expected_error: ?anyerror = null,
        reject: bool = false,
    };
    const cases = [_]Case{
        .{ .code = 404, .bytes = 352, .expected_bytes = 352 },
        .{ .code = 200, .bytes = 256, .expected_bytes = 256 },
        .{ .code = 200, .bytes = 257, .expected_bytes = 0, .expected_error = error.ResponseTooLarge },
        .{ .code = 404, .bytes = 4097, .expected_bytes = 0, .expected_error = error.ResponseTooLarge },
        .{ .code = 404, .method = .HEAD, .bytes = 352, .expected_bytes = 0 },
        .{ .code = 204, .bytes = 0, .expected_bytes = 0 },
        .{ .code = 302, .bytes = 1, .expected_bytes = 0 },
        .{ .code = 404, .bytes = 352, .expected_bytes = 0, .expected_error = error.FixtureResponseRejected, .reject = true },
    };
    const allocator = std.testing.allocator;
    var client = Client.initWithConfig(allocator, std.testing.io, .{ .max_error_response_size = 4096 });
    defer client.deinit();
    var session = TlsSession.init(TlsConfig.insecure(allocator), std.testing.io);
    defer session.deinit();
    const payload = @as([4097]u8, @splat('e'));
    for (cases) |case| {
        var writer: Writer = .{ .reject = case.reject };
        var parser = Parser.initResponse(allocator);
        defer parser.deinit();
        parser.headers_only = true;
        const head = try std.fmt.allocPrint(allocator, "HTTP/1.1 {d} Response\r\nContent-Length: {d}\r\n\r\n", .{ case.code, case.bytes });
        defer allocator.free(head);
        _ = try parser.feed(head);
        try std.testing.expect(parser.isComplete());
        const result = client.writeStreamingResponse(&parser, &session, payload[0..case.bytes], case.method, 256, &writer, null, null);
        defer if (result) |response| {
            var owned = response;
            owned.deinit();
        } else |_| {};
        if (case.expected_error) |expected| {
            try std.testing.expectError(expected, result);
        } else {
            _ = try result;
        }
        const redirect = case.code >= 300 and case.code < 400;
        try std.testing.expectEqual(@as(usize, if (redirect) 0 else 1), writer.starts);
        if (!redirect) {
            try std.testing.expectEqual(case.code, writer.status);
            try std.testing.expectEqual(@as(?u64, @intCast(case.bytes)), writer.content_length);
        }
        try std.testing.expectEqual(case.expected_bytes, writer.bytes);
        if (case.expected_bytes == 0) try std.testing.expectEqual(@as(usize, 0), writer.writes);
    }
}

test "residual TLS buffered header failure terminates" {
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    var session = TlsSession.init(TlsConfig.insecure(std.testing.allocator), std.testing.io);
    defer session.deinit();
    std.debug.print("RESIDUAL_RED TLS header buffered expects terminal error\n", .{});
    try std.testing.expectError(error.TlsTransportReadFailed, client.readResponse(&session, .PUT, 1024));
}

test "residual TLS writer header failure terminates" {
    var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    var session = TlsSession.init(TlsConfig.insecure(std.testing.allocator), std.testing.io);
    defer session.deinit();
    var output = std.ArrayListUnmanaged(u8).empty;
    defer output.deinit(std.testing.allocator);
    std.debug.print("RESIDUAL_RED TLS header writer expects terminal error\n", .{});
    try std.testing.expectError(error.TlsTransportReadFailed, client.readResponseToWriter(&session, .PUT, 1024, arrayListWriter(&output, std.testing.allocator), null, null));
    try std.testing.expectEqual(@as(usize, 0), output.items.len);
}

const ResidualTlsBodyTest = struct {
    fn run(comptime framing: []const u8, comptime to_writer: bool, head: []const u8) !void {
        const allocator = std.testing.allocator;
        var client = Client.initWithConfig(allocator, std.testing.io, .{});
        defer client.deinit();
        var session = TlsSession.init(TlsConfig.insecure(allocator), std.testing.io);
        defer session.deinit();
        var parser = Parser.initResponse(allocator);
        defer parser.deinit();
        parser.headers_only = true;
        _ = try parser.feed(head);
        try std.testing.expect(parser.isComplete());
        std.debug.print("RESIDUAL_RED TLS body framing={s} writer={} expects terminal error\n", .{ framing, to_writer });
        if (to_writer) {
            var output = std.ArrayListUnmanaged(u8).empty;
            defer output.deinit(allocator);
            const result = client.writeStreamingResponse(&parser, &session, "", .PUT, 1024, arrayListWriter(&output, allocator), null, null);
            if (result) |response| {
                var owned = response;
                owned.deinit();
                return error.ExpectedTerminalTlsFailure;
            } else |_| {}
            try std.testing.expectError(error.TlsTransportReadFailed, result);
        } else {
            const result = client.buildStreamingResponse(&parser, &session, "", .PUT, 1024);
            if (result) |response| {
                var owned = response;
                owned.deinit();
                return error.ExpectedTerminalTlsFailure;
            } else |_| {}
            try std.testing.expectError(error.TlsTransportReadFailed, result);
        }
    }
};

test "residual TLS content-length buffered preserves error" {
    try ResidualTlsBodyTest.run("content-length", false, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n");
}

test "residual TLS content-length writer preserves error" {
    try ResidualTlsBodyTest.run("content-length", true, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n");
}

test "residual TLS chunked buffered preserves error" {
    try ResidualTlsBodyTest.run("chunked", false, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n");
}

test "residual TLS chunked writer preserves error" {
    try ResidualTlsBodyTest.run("chunked", true, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n");
}

test "residual TLS gzip buffered preserves error" {
    try ResidualTlsBodyTest.run("gzip", false, "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nContent-Encoding: gzip\r\n\r\n");
}

test "residual TLS gzip writer preserves error" {
    try ResidualTlsBodyTest.run("gzip", true, "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nContent-Encoding: gzip\r\n\r\n");
}

test "residual TLS deflate buffered preserves error" {
    try ResidualTlsBodyTest.run("deflate", false, "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nContent-Encoding: deflate\r\n\r\n");
}

test "residual TLS deflate writer preserves error" {
    try ResidualTlsBodyTest.run("deflate", true, "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nContent-Encoding: deflate\r\n\r\n");
}

test "residual TLS close-delimited buffered preserves error" {
    try ResidualTlsBodyTest.run("close-delimited", false, "HTTP/1.1 200 OK\r\n\r\n");
}

test "residual TLS close-delimited writer preserves error" {
    try ResidualTlsBodyTest.run("close-delimited", true, "HTTP/1.1 200 OK\r\n\r\n");
}

test "residual terminal TLS errors remain outside PUT retry aliases" {
    try std.testing.expect(types.Method.PUT.isIdempotent());
    try std.testing.expect((types.RetryPolicy{}).retry_on_connection_error);
    try std.testing.expect((types.RetryPolicy{}).max_retries > 0);
    inline for (.{ error.Canceled, error.Cancelled, error.TlsTransportReadFailed, error.TlsAlert, error.TlsBadLength, error.TlsBadRecordMac, error.TlsConnectionTruncated, error.TlsDecodeError, error.TlsRecordOverflow, error.TlsUnexpectedMessage, error.TlsIllegalParameter, error.TlsSequenceOverflow }) |err| {
        try std.testing.expect(!isRetryableTransportError(err));
        try std.testing.expect(!isSafeUnsentRetryError(err));
    }
}

test "request redirects share a deadline for buffered streaming and cancellable requests" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    // Leave enough time to reach the final hop under concurrent build load.
    // Resetting the budget at each redirect still exceeds the elapsed bound.
    for ([_]bool{ false, true }) |to_writer| {
        for ([_]bool{ false, true }) |coordinated| {
            var server = try TestServer.start(alloc, io, &.{
                .{ .path = "/first", .respond = .{ .status = 307, .headers = &.{.{ .name = "Location", .value = "/second" }}, .delay_ns = 400 * std.time.ns_per_ms } },
                .{ .path = "/second", .respond = .{ .status = 307, .headers = &.{.{ .name = "Location", .value = "/final" }}, .delay_ns = 400 * std.time.ns_per_ms } },
                .{ .path = "/final", .respond = .{ .body = "ready", .delay_ns = 3000 * std.time.ns_per_ms } },
            });
            defer server.deinit();
            const Task = struct {
                fn serve(ts: *TestServer) Io.Cancelable!void {
                    for (0..3) |_| ts.handleOne() catch return;
                }
            };
            var group: Io.Group = .init;
            try group.concurrent(io, Task.serve, .{&server});
            defer group.cancel(io);
            var client = Client.initWithConfig(alloc, io, .{
                .keep_alive = false,
                .cancel_in_flight_on_shutdown = coordinated,
                .retry_policy = .{ .max_retries = 0 },
                .timeouts = .{ .request_ms = 1500 },
            });
            defer client.deinit();
            const url = try std.fmt.allocPrint(alloc, "{s}/first", .{server.baseUrl()});
            defer alloc.free(url);
            var output = std.ArrayListUnmanaged(u8).empty;
            defer output.deinit(alloc);
            const start = common.milliTimestamp(io);
            // Exercise both default and per-request budgets.
            const opts: RequestOptions = .{ .timeout_ms = if (coordinated) 1500 else null };
            if (to_writer) {
                try std.testing.expectError(error.Timeout, client.getToWriter(url, opts, arrayListWriter(&output, alloc), null, null));
                try std.testing.expectEqual(@as(usize, 0), output.items.len);
            } else {
                try std.testing.expectError(error.Timeout, client.get(url, opts));
            }
            try std.testing.expect(common.milliTimestamp(io) - start < 2000);
            try std.testing.expectEqualSlices(usize, &.{ 1, 1, 1 }, server.route_hits);
            try std.testing.expectEqual(@as(usize, 0), client.activeRequestCount());
        }
    }
}

test "request redirect error paths release responses exactly once" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct { location: ?[]const u8, max_redirects: u32 = 10, expected: anyerror };
    for ([_]bool{ false, true }) |to_writer| {
        for ([_]Case{
            .{ .location = null, .expected = error.InvalidResponse },
            .{ .location = "/final", .max_redirects = 0, .expected = error.TooManyRedirects },
            .{ .location = "/final", .expected = error.UnexpectedEof },
        }) |case| {
            var header: [1]@import("../testing.zig").HeaderPair = .{.{ .name = "Location", .value = case.location orelse "" }};
            var server = try TestServer.start(alloc, io, &.{
                .{ .path = "/redirect", .respond = .{ .status = 307, .body = "redirect-body", .headers = if (case.location != null) &header else &.{} } },
                .{ .path = "/final", .respond = .{ .disconnect_before_response = true } },
            });
            defer server.deinit();
            const Task = struct {
                fn serve(ts: *TestServer) Io.Cancelable!void {
                    for (0..2) |_| ts.handleOne() catch return;
                }
            };
            var group: Io.Group = .init;
            try group.concurrent(io, Task.serve, .{&server});
            defer group.cancel(io);
            var client = Client.initWithConfig(alloc, io, .{
                .keep_alive = false,
                .retry_policy = .{ .max_retries = 0 },
                .redirect_policy = .{ .max_redirects = case.max_redirects },
            });
            defer client.deinit();
            const url = try std.fmt.allocPrint(alloc, "{s}/redirect", .{server.baseUrl()});
            defer alloc.free(url);
            var output = std.ArrayListUnmanaged(u8).empty;
            defer output.deinit(alloc);
            if (to_writer) {
                try std.testing.expectError(case.expected, client.getToWriter(url, .{}, arrayListWriter(&output, alloc), null, null));
                try std.testing.expectEqual(@as(usize, 0), output.items.len);
            } else {
                try std.testing.expectError(case.expected, client.get(url, .{}));
            }
        }
    }
}

test "request redirects preserve unlimited budgets and successful response ownership" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true }) |to_writer| {
        var server = try TestServer.start(alloc, io, &.{
            .{ .path = "/redirect", .respond = .{ .status = 307, .body = "redirect-body", .headers = &.{.{ .name = "Location", .value = "/final" }}, .delay_ns = 20 * std.time.ns_per_ms } },
            .{ .path = "/final", .respond = .{ .body = "ready" } },
        });
        defer server.deinit();
        const Task = struct {
            fn serve(ts: *TestServer) Io.Cancelable!void {
                for (0..2) |_| ts.handleOne() catch return;
            }
        };
        var group: Io.Group = .init;
        try group.concurrent(io, Task.serve, .{&server});
        defer group.cancel(io);
        var client = Client.initWithConfig(alloc, io, .{ .keep_alive = false, .timeouts = .{ .request_ms = 1 } });
        defer client.deinit();
        const url = try std.fmt.allocPrint(alloc, "{s}/redirect", .{server.baseUrl()});
        defer alloc.free(url);
        var output = std.ArrayListUnmanaged(u8).empty;
        defer output.deinit(alloc);
        var response = if (to_writer)
            try client.getToWriter(url, .{ .timeout_ms = 0 }, arrayListWriter(&output, alloc), null, null)
        else
            try client.get(url, .{ .timeout_ms = 0 });
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        try std.testing.expectEqualStrings("ready", if (to_writer) output.items else response.body.?);
    }
}

test "client body framing preserves truncation and syntax errors without replaying streamed output" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct { body: []const u8, chunked: bool = false, truncate: ?usize = null, expected: anyerror };
    for ([_]bool{ false, true }) |to_writer| {
        for ([_]Case{
            .{ .body = "ready", .truncate = 2, .expected = error.UnexpectedEof },
            .{ .body = "5\r\nready\r\n", .chunked = true, .expected = error.UnexpectedEof },
            .{ .body = "5\r\nre", .chunked = true, .expected = error.UnexpectedEof },
            .{ .body = "0\r\n", .chunked = true, .expected = error.UnexpectedEof },
            .{ .body = "z\r\n", .chunked = true, .expected = error.InvalidResponse },
            .{ .body = "1\r\nx!", .chunked = true, .expected = error.InvalidResponse },
        }) |case| {
            var server = try TestServer.start(alloc, io, &.{
                .{ .path = "/", .respond = .{ .body = case.body, .chunked = case.chunked, .truncate_body_at = case.truncate } },
            });
            defer server.deinit();
            var serving = try io.concurrent(TestServer.handleOne, .{&server});
            defer serving.cancel(io) catch {};
            var client = Client.initWithConfig(alloc, io, .{ .keep_alive = false, .retry_policy = .{ .max_retries = if (to_writer) 3 else 0 } });
            defer client.deinit();
            var output = std.ArrayListUnmanaged(u8).empty;
            defer output.deinit(alloc);
            if (to_writer) {
                try std.testing.expectError(case.expected, client.getToWriter(server.baseUrl(), .{}, arrayListWriter(&output, alloc), null, null));
            } else {
                try std.testing.expectError(case.expected, client.get(server.baseUrl(), .{}));
            }
            try std.testing.expectEqualSlices(usize, &.{1}, server.route_hits);
        }
    }
}

test "client compressed bodies validate complete HTTP framing before success" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    // gzip.compress(b"ready", mtime=0), including its checksum/footer.
    const encoded = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\x4a\x4d\x4c\xa9\x04\x00\xaf\x85\x95\x28\x05\x00\x00\x00";
    const complete = try std.fmt.allocPrint(alloc, "{x}\r\n{s}\r\n0\r\n\r\n", .{ encoded.len, encoded });
    defer alloc.free(complete);
    for ([_]bool{ false, true }) |to_writer| {
        for ([_]bool{ false, true }) |chunked| {
            for ([_]bool{ false, true }) |truncated| {
                const wire = if (chunked) complete else encoded;
                var server = try TestServer.start(alloc, io, &.{
                    .{ .path = "/", .respond = .{ .body = wire, .chunked = chunked, .truncate_body_at = if (truncated) wire.len - (if (chunked) @as(usize, 5) else 2) else null, .headers = &.{.{ .name = "Content-Encoding", .value = "gzip" }} } },
                });
                defer server.deinit();
                var serving = try io.concurrent(TestServer.handleOne, .{&server});
                defer serving.cancel(io) catch {};
                var client = Client.initWithConfig(alloc, io, .{ .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
                defer client.deinit();
                var output = std.ArrayListUnmanaged(u8).empty;
                defer output.deinit(alloc);
                const result = if (to_writer)
                    client.getToWriter(server.baseUrl(), .{}, arrayListWriter(&output, alloc), null, null)
                else
                    client.get(server.baseUrl(), .{});
                if (truncated) {
                    try std.testing.expectError(error.UnexpectedEof, result);
                } else {
                    var response = try result;
                    defer response.deinit();
                    try std.testing.expectEqualStrings("ready", if (to_writer) output.items else response.body.?);
                }
            }
        }
    }
}

test "client body replay preserves method safety after truncation" {
    const TestServer = @import("../testing.zig").TestServer;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct { method: types.Method, replay_safe: bool = false, max_retries: ?u32 = null, succeeds: bool };
    for ([_]Case{
        .{ .method = .GET, .succeeds = true },
        .{ .method = .POST, .succeeds = false },
        .{ .method = .POST, .replay_safe = true, .succeeds = true },
        .{ .method = .POST, .replay_safe = true, .max_retries = 0, .succeeds = false },
    }) |case| {
        const method = case.method;
        var server = try TestServer.start(alloc, io, &.{
            .{ .method = method, .path = "/", .max_uses = 1, .respond = .{ .body = "ready", .truncate_body_at = 2 } },
            .{ .method = method, .path = "/", .respond = .{ .body = "ready" } },
        });
        defer server.deinit();
        const Task = struct {
            fn serve(ts: *TestServer) Io.Cancelable!void {
                for (0..2) |_| ts.handleOne() catch return;
            }
        };
        var group: Io.Group = .init;
        try group.concurrent(io, Task.serve, .{&server});
        defer group.cancel(io);
        var client = Client.initWithConfig(alloc, io, .{ .keep_alive = false, .retry_policy = .{ .initial_delay_ms = 1 } });
        defer client.deinit();
        if (case.succeeds) {
            var response = try client.request(method, server.baseUrl(), .{ .replay_safe = case.replay_safe, .max_retries = case.max_retries });
            defer response.deinit();
            try std.testing.expectEqualStrings("ready", response.body.?);
            try std.testing.expectEqualSlices(usize, &.{ 1, 1 }, server.route_hits);
        } else {
            try std.testing.expectError(error.UnexpectedEof, client.request(method, server.baseUrl(), .{ .replay_safe = case.replay_safe, .max_retries = case.max_retries }));
            try std.testing.expectEqualSlices(usize, &.{ 1, 0 }, server.route_hits);
        }
    }
}

test "HTTPS client uploads large immutable packs without truncation" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    const script =
        \\import os, socket, ssl, sys
        \\context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        \\context.load_cert_chain('cert.pem', 'key.pem')
        \\listener = socket.socket()
        \\listener.bind(('127.0.0.1', int(sys.argv[1])))
        \\listener.listen()
        \\versions = [ssl.TLSVersion.TLSv1_2]
        \\if ssl.HAS_TLSv1_3:
        \\    versions.append(ssl.TLSVersion.TLSv1_3)
        \\with open('versions.tmp', 'w') as ready:
        \\    ready.write(str(len(versions)))
        \\os.replace('versions.tmp', 'versions.txt')
        \\for version in versions:
        \\    context.minimum_version = version
        \\    context.maximum_version = version
        \\    raw, _ = listener.accept()
        \\    with context.wrap_socket(raw, server_side=True) as connection:
        \\        connection.settimeout(30)
        \\        for _ in range(4):
        \\            data = b''
        \\            while b'\r\n\r\n' not in data:
        \\                chunk = connection.recv(4096)
        \\                if not chunk:
        \\                    raise RuntimeError('Truncated request headers')
        \\                data += chunk
        \\            headers, body = data.split(b'\r\n\r\n', 1)
        \\            length = int(next(line.split(b':', 1)[1] for line in headers.split(b'\r\n') if line.lower().startswith(b'content-length:')))
        \\            received = len(body)
        \\            assert received <= length and body == b'*' * received
        \\            while received < length:
        \\                chunk = connection.recv(min(65536, length-received))
        \\                if not chunk:
        \\                    raise RuntimeError('Truncated request body')
        \\                assert chunk == b'*' * len(chunk)
        \\                received += len(chunk)
        \\            connection.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok')
        \\listener.close()
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    const url = try std.fmt.allocPrint(allocator, "https://127.0.0.1:{d}/", .{port});
    defer allocator.free(url);
    const ready_deadline = common.milliTimestamp(io) + 30_000;
    const version_bytes = while (true) {
        break tmp.dir.readFileAlloc(io, "versions.txt", allocator, .limited(8)) catch |err| switch (err) {
            error.FileNotFound => {
                if (common.milliTimestamp(io) >= ready_deadline) return error.TlsFixtureStartupTimeout;
                try io.sleep(Io.Duration.fromMilliseconds(10), .awake);
                continue;
            },
            else => return err,
        };
    };
    defer allocator.free(version_bytes);
    const version_count = try std.fmt.parseInt(usize, version_bytes, 10);
    try std.testing.expect(version_count >= 1 and version_count <= 2);
    for (0..version_count) |_| {
        var client = Client.initWithConfig(allocator, io, .{
            .keep_alive = true,
            .tls_key_exchange = .compatible,
            .verify_ssl = false,
            .retry_policy = .{ .max_retries = 0 },
            // This is a multi-MiB integrity campaign, including Debug crypto
            // and allocator instrumentation. Short deadline/cancellation
            // behavior is covered by the dedicated watchdog regressions.
            .timeouts = .{ .request_ms = 30_000, .read_ms = 30_000, .write_ms = 30_000 },
        });
        defer client.deinit();
        for ([_]usize{ 24 * 1024, 1024 * 1024, 8 * 1024 * 1024 }) |size| {
            errdefer std.debug.print("TLS upload failed size={d}\n", .{size});
            const body = try allocator.alloc(u8, size);
            defer allocator.free(body);
            @memset(body, '*');
            var response = try client.post(url, .{ .body = body });
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
            try std.testing.expectEqualStrings("ok", response.body orelse "");
        }
        // Fill the TLS plaintext buffer exactly. Ciphertext framing needs extra
        // space, so one encryption pass cannot necessarily consume all of it.
        const capacity = @import("../tls/client_compat.zig").min_buffer_len;
        const body = try allocator.alloc(u8, capacity);
        defer allocator.free(body);
        @memset(body, '*');
        var request = try Request.init(allocator, .POST, url);
        defer request.deinit();
        try request.setBorrowedBody(body);
        const head = try serializeRequestHeadAlloc(allocator, &request);
        defer allocator.free(head);
        try request.setBorrowedBody(body[0 .. capacity - head.len]);
        const exact_head = try serializeRequestHeadAlloc(allocator, &request);
        defer allocator.free(exact_head);
        try std.testing.expectEqual(capacity, exact_head.len + request.bodyLen());
        var response = try client.executeRequest(&request, null, null, null);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        try std.testing.expectEqualStrings("ok", response.body orelse "");
    }
    std.debug.print("TLS buffer boundary verified protocol_versions={d}\n", .{version_count});
}

test "requestToWriter duplex upload observes response chunks before upload EOF and joins early rejection" {
    const TestServer = @import("../testing.zig").TestServer;
    const State = struct {
        io: Io,
        opening: Io.Event = .unset,
        partial: Io.Event = .unset,
        reads: usize = 0,
        aborted: ?anyerror = null,
        bytes: [64]u8 = undefined,
        len: usize = 0,

        fn onAbort(raw: *anyopaque, err: anyerror) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.aborted = err;
        }
        fn read(raw: *anyopaque, dest: []u8) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.reads == 0) {
                try self.opening.wait(self.io);
                @memcpy(dest[0..4], "pcm!");
                self.reads += 1;
                return 4;
            }
            try self.partial.wait(self.io);
            self.reads += 1;
            return 0;
        }
        pub fn writeAll(self: *@This(), bytes: []const u8) !void {
            if (bytes.len > self.bytes.len - self.len) return error.TestResponseTooLarge;
            @memcpy(self.bytes[self.len..][0..bytes.len], bytes);
            self.len += bytes.len;
            if (std.mem.indexOf(u8, self.bytes[0..self.len], "opening") != null) self.opening.set(self.io);
            if (std.mem.indexOf(u8, self.bytes[0..self.len], "partial") != null) self.partial.set(self.io);
        }
    };
    const Peer = struct {
        fn exact(socket: *Socket, expected: []const u8) !void {
            for (expected) |byte| {
                var actual: [1]u8 = undefined;
                if (try socket.recv(&actual) != 1 or actual[0] != byte) return error.InvalidTestRequest;
            }
        }
        fn run(server: *TestServer, reject: bool, failure: *?anyerror) Io.Cancelable!void {
            serve(server, reject) catch |err| {
                failure.* = err;
            };
        }
        fn serve(server: *TestServer, reject: bool) !void {
            const connection = try server.listener.accept();
            var socket = connection.socket;
            defer socket.close();
            var head: [4096]u8 = undefined;
            var len: usize = 0;
            while (len < head.len) {
                if (try socket.recv(head[len..][0..1]) != 1) return error.EndOfStream;
                len += 1;
                if (std.mem.endsWith(u8, head[0..len], "\r\n\r\n")) break;
            }
            if (std.mem.indexOf(u8, head[0..len], "chunked") == null) return error.InvalidTestRequest;
            if (reject) {
                try socket.writeAll("HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                return;
            }
            try socket.writeAll("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n7\r\nopening\r\n");
            try exact(&socket, "4\r\npcm!\r\n");
            try socket.writeAll("7\r\npartial\r\n");
            try exact(&socket, "0\r\n\r\n");
            try socket.writeAll("4\r\ndone\r\n0\r\n\r\n");
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true }) |reject| {
        var server = try TestServer.start(a, io, &.{});
        defer server.deinit();
        var failure: ?anyerror = null;
        var group: Io.Group = .init;
        try group.concurrent(io, Peer.run, .{ &server, reject, &failure });
        defer group.cancel(io);
        var state: State = .{ .io = io };
        var client = Client.initWithConfig(a, io, .{ .keep_alive = false });
        defer client.deinit();
        var response = try client.requestToWriter(.POST, server.baseUrl(), .{ .body_stream = .{ .context = &state, .read = State.read, .on_abort = State.onAbort }, .timeout_ms = 3000 }, &state, null, null);
        defer response.deinit();
        try group.await(io);
        if (failure) |err| return err;
        try std.testing.expectEqual(@as(u16, if (reject) 409 else 200), response.status.code);
        if (reject) {
            try std.testing.expect(state.aborted != null and state.aborted.? == error.Canceled);
        } else {
            try std.testing.expect(state.aborted == null);
            try std.testing.expectEqualStrings("openingpartialdone", state.bytes[0..state.len]);
            try std.testing.expectEqual(@as(usize, 2), state.reads);
        }
    }
}

test "H1 direct connections disable Nagle" {
    if (@import("builtin").os.tag != .linux and @import("builtin").os.tag != .macos) return error.SkipZigTest;
    const io = std.testing.io;
    var listener = try @import("../net/socket.zig").TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var client = Client.init(std.testing.allocator, io);
    defer client.deinit();
    var socket = try client.connectHostDirect("127.0.0.1", listener.getLocalAddress().getPort());
    defer socket.close();
    var value: c_int = 0;
    var size: std.posix.socklen_t = @sizeOf(c_int);
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.posix.system.getsockopt(socket.handle, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, @ptrCast(&value), &size)));
    try std.testing.expect(value != 0);
}

test "admitted transport reports submission and refreshes forwarded remaining deadline" {
    const Probe = struct {
        calls: usize = 0,
        fn submitted(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
        fn before(_: *anyopaque, _: AttemptObserver.Context) !void {}
        fn after(_: *anyopaque, _: ?*const Response) void {}
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var client = Client.initWithConfig(a, io, .{});
    defer client.deinit();
    var req = try Request.init(a, .POST, "http://localhost/generate");
    defer req.deinit();
    var probe: Probe = .{};
    req.attempt_observer = .{ .ptr = &probe, .before = Probe.before, .after = Probe.after, .delivery = .{ .context = &probe, .before_send = Probe.submitted } };
    req.remaining_timeout_header = "X-Remaining-Ms";
    try req.headers.set("X-Remaining-Ms", "300000");
    const now: i64 = @intCast(@divFloor(Io.Clock.awake.now(io).nanoseconds, std.time.ns_per_ms));
    try client.prepareRequestSend(&req, now + 1000);
    const first = try std.fmt.parseInt(u64, req.headers.get("X-Remaining-Ms").?, 10);
    try std.testing.expect(first > 0 and first <= 1000);
    req.response_reserve_ms = 2000;
    try client.prepareRequestSend(&req, now + 300000);
    const reserved = try std.fmt.parseInt(u64, req.headers.get("X-Remaining-Ms").?, 10);
    try std.testing.expect(reserved > 297000 and reserved <= 298000);
    try client.prepareRequestSend(&req, now + 1000);
    const short = try std.fmt.parseInt(u64, req.headers.get("X-Remaining-Ms").?, 10);
    try std.testing.expect(short > 0 and short <= 950);
    try client.prepareRequestSend(&req, now + 100);
    const second = try std.fmt.parseInt(u64, req.headers.get("X-Remaining-Ms").?, 10);
    try std.testing.expect(second > 0 and second <= 100 and second < first);
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
    req.notifySend();
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try std.testing.expectError(error.Timeout, client.prepareRequestSend(&req, now - 1));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
}

test "admitted transport refreshes forwarded budgets after TLS setup for buffered and streaming requests" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    const script =
        \\import os, socket, ssl, sys, time
        \\context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        \\context.load_cert_chain('cert.pem', 'key.pem')
        \\listener = socket.socket()
        \\listener.bind(('127.0.0.1', int(sys.argv[1])))
        \\listener.listen()
        \\with open('ready.tmp', 'w') as ready:
        \\    ready.write('ready')
        \\os.replace('ready.tmp', 'ready')
        \\for index in range(5):
        \\    raw, _ = listener.accept()
        \\    raw.settimeout(10)
        \\    time.sleep(0.25)
        \\    try:
        \\        with context.wrap_socket(raw, server_side=True) as connection:
        \\            data = b''
        \\            while b'\r\n\r\n' not in data:
        \\                chunk = connection.recv(4096)
        \\                if not chunk:
        \\                    raise RuntimeError('request ended before headers')
        \\                data += chunk
        \\            assert index < 4, 'expired request reached the peer'
        \\            head, body = data.split(b'\r\n\r\n', 1)
        \\            headers = dict(line.split(b':', 1) for line in head.lower().split(b'\r\n')[1:])
        \\            length = int(headers[b'content-length'])
        \\            while len(body) < length:
        \\                body += connection.recv(length - len(body))
        \\            remaining = headers[b'x-remaining-ms'].strip()
        \\            connection.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: ' + str(len(remaining)).encode() + b'\r\nConnection: close\r\n\r\n' + remaining)
        \\    except OSError:
        \\        if index < 4:
        \\            raise
        \\listener.close()
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    const ready_deadline = common.milliTimestamp(io) + 30_000;
    while (true) {
        const ready = tmp.dir.readFileAlloc(io, "ready", a, .limited(8)) catch |err| switch (err) {
            error.FileNotFound => {
                if (common.milliTimestamp(io) >= ready_deadline) return error.TlsFixtureStartupTimeout;
                try io.sleep(Io.Duration.fromMilliseconds(10), .awake);
                continue;
            },
            else => return err,
        };
        a.free(ready);
        break;
    }
    const url = try std.fmt.allocPrint(a, "https://127.0.0.1:{d}/probe", .{port});
    defer a.free(url);
    const Probe = struct {
        sends: usize = 0,
        fn submitted(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.sends += 1;
        }
    };
    var probe: Probe = .{};
    for ([_]bool{ false, true }) |pooled| {
        for ([_]bool{ false, true }) |streaming| {
            var client = Client.initWithConfig(a, io, .{ .keep_alive = pooled, .tls_key_exchange = .compatible, .verify_ssl = false });
            defer client.deinit();
            const options: RequestOptions = .{
                .body = "{}",
                .timeout_ms = 10_000,
                .remaining_timeout_header = "X-Remaining-Ms",
                .delivery_observer = .{ .context = &probe, .before_send = Probe.submitted },
                .max_retries = 0,
            };
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(a);
            var response = if (streaming)
                try client.requestToWriter(.POST, url, options, arrayListWriter(&out, a), null, null)
            else
                try client.post(url, options);
            defer response.deinit();
            const forwarded = try std.fmt.parseInt(u64, if (streaming) out.items else response.body.?, 10);
            // The peer withholds its TLS handshake for at least 250 ms.
            // Allow timing granularity without depending on response latency.
            try std.testing.expect(forwarded > 0 and forwarded <= 9_800);
        }
    }
    try std.testing.expectEqual(@as(usize, 4), probe.sends);
    var client = Client.initWithConfig(a, io, .{ .keep_alive = false, .tls_key_exchange = .compatible, .verify_ssl = false });
    defer client.deinit();
    try std.testing.expectError(error.Timeout, client.post(url, .{
        .body = "{}",
        .timeout_ms = 50,
        .remaining_timeout_header = "X-Remaining-Ms",
        .delivery_observer = .{ .context = &probe, .before_send = Probe.submitted },
        .max_retries = 0,
    }));
    try std.testing.expectEqual(@as(usize, 4), probe.sends);
    const term = try child.wait(io);
    try std.testing.expect(term == .exited and term.exited == 0);
}

test "admitted transport H2 pre-send expiry retains the cached connection and transport timeouts invalidate it" {
    const TestServer = @import("../testing.zig").TestServer;
    const Clock = struct {
        var reads: usize = 0;
        var expire: bool = true;
        fn now(_: ?*anyopaque, _: Io.Clock) Io.Timestamp {
            const n = reads;
            reads += 1;
            // Expire between admission and HEADERS preparation, without
            // sleeps, watchdog races or actual connection failure.
            return .{ .nanoseconds = if (expire and n > 0) 2 * std.time.ns_per_ms else 0 };
        }
    };
    const Probe = struct {
        entry: *H2PoolEntry,
        sends: usize = 0,
        transport_timeout: bool = false,
        fn beforeSend(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.sends += 1;
            if (self.transport_timeout) {
                // The callback runs under write_mutex, like receive-side
                // stream error publication. sendHeaders surfaces this error
                // from the transport, after deadline preparation succeeded.
                var streams = self.entry.h2.stream_manager.streams.valueIterator();
                const stream = streams.next().?.*;
                stream.stream_error = error.Timeout;
            }
        }
    };
    const a = std.testing.allocator;
    const host_io = std.testing.io;
    for ([_]bool{ false, true }) |multiplexed| {
        var server = try TestServer.start(a, host_io, &.{});
        defer server.deinit();
        var socket = try Socket.connect(server.listener.getLocalAddress(), host_io);
        defer socket.close();
        const accepted = try server.listener.accept();
        var peer = accepted.socket;
        defer peer.close();
        var vtable = host_io.vtable.*;
        vtable.now = Clock.now;
        const io: Io = .{ .userdata = host_io.userdata, .vtable = &vtable };
        var client = Client.initWithConfig(a, io, .{ .force_http2 = true });
        defer client.deinit();
        var entry: H2PoolEntry = .{
            .socket = socket,
            .session = TlsSession.init(TlsConfig.insecure(a), host_io),
            .h2 = H2Connection.initClient(a, io),
            .is_tls = false,
            .recv_running = multiplexed,
            // Only multiplexed connections can have a sibling reader.
            .active_requests = @intFromBool(multiplexed),
        };
        defer entry.session.deinit();
        defer entry.h2.deinit();
        try client.h2_conns.put(a, "http:fixture:80", &entry);
        defer _ = client.h2_conns.remove("http:fixture:80");
        var req = try Request.init(a, .POST, "http://fixture/generate");
        defer req.deinit();
        req.remaining_timeout_header = "X-Remaining-Ms";
        var probe: Probe = .{ .entry = &entry };
        req.delivery_observer = .{ .context = &probe, .before_send = Probe.beforeSend };
        var interrupt: RequestInterrupt = .{};
        Clock.reads = 0;
        Clock.expire = true;
        try std.testing.expectError(error.Timeout, client.executeRequestOnceUnobserved(&req, 1, 1, &interrupt));
        try std.testing.expect(!entry.broken.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), probe.sends);
        try std.testing.expectEqual(@as(u32, 0), entry.h2.stream_manager.activeStreamCount());
        try std.testing.expectEqual(@as(u32, @intFromBool(multiplexed)), entry.active_requests);
        var reused = try client.getOrCreateH2Conn("fixture", 80, false, null, &interrupt);
        try std.testing.expectEqual(&entry, reused.entry);
        reused.release();
        // A transport-originated Timeout must still invalidate the connection;
        // do not implement expiry preservation by blanket-ignoring Timeout.
        Clock.reads = 0;
        Clock.expire = false;
        probe.transport_timeout = true;
        try std.testing.expectError(error.Timeout, client.executeRequestOnceUnobserved(&req, 1, 1, &interrupt));
        try std.testing.expect(entry.broken.load(.acquire));
        try std.testing.expectEqual(@as(usize, 1), probe.sends);
        try std.testing.expectEqual(@as(u32, 0), entry.h2.stream_manager.activeStreamCount());
        try std.testing.expectEqual(@as(u32, @intFromBool(multiplexed)), entry.active_requests);
    }
}

test "request task admission shares whole-request capacity and releases before transport failure" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var limit: RequestLimit = .{ .capacity = 1 };
    try limit.acquire(io, null, null);
    var held = true;
    defer if (held) limit.release();
    var configured_cancel = std.atomic.Value(bool).init(false);
    var client = Client.initWithConfig(a, io, .{ .request_cancellation = .fromAtomic(&configured_cancel), .request_limit = &limit, .retry_policy = .{ .max_retries = 0 } });
    defer client.deinit();
    const deadline = std.math.cast(i64, @divFloor(Io.Clock.awake.now(io).nanoseconds, std.time.ns_per_ms)).? - 1;
    try std.testing.expectError(error.Timeout, limit.acquire(io, deadline, null));
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Cancelled, limit.acquire(io, null, .fromAtomic(&canceled)));
    try std.testing.expectEqual(@as(u32, 1), @atomicLoad(u32, &limit.active, .acquire));
    try std.testing.expectError(error.Timeout, client.get("http://127.0.0.1:1/", .{ .timeout_ms = 1 }));
    try std.testing.expectEqual(@as(usize, 0), client.activeRequestCount());
    configured_cancel.store(true, .release);
    try std.testing.expectError(error.Cancelled, client.get("http://127.0.0.1:1/", .{}));
    configured_cancel.store(false, .release);
    var bytes = std.ArrayList(u8).empty;
    defer bytes.deinit(a);
    try std.testing.expectError(error.Timeout, client.getToWriter("http://127.0.0.1:1/", .{ .timeout_ms = 1 }, arrayListWriter(&bytes, a), null, null));
    try std.testing.expectEqual(@as(usize, 0), bytes.items.len);
    try std.testing.expectEqual(@as(u32, 1), @atomicLoad(u32, &limit.active, .acquire));
    limit.release();
    held = false;
    // With a grant, an invalid URL fails before sending. Both buffered and
    // streamed calls must return their shared slot on this path.
    _ = client.get("invalid://", .{}) catch {};
    try std.testing.expectEqual(@as(u32, 0), @atomicLoad(u32, &limit.active, .acquire));
    _ = client.getToWriter("invalid://", .{}, arrayListWriter(&bytes, a), null, null) catch {};
    try std.testing.expectEqual(@as(u32, 0), @atomicLoad(u32, &limit.active, .acquire));
}

test "request task admission cancels queued clients on shutdown and recovers shared capacity" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var limit: RequestLimit = .{ .capacity = 1 };
    try limit.acquire(io, null, null);
    var client = Client.initWithConfig(a, io, .{ .request_limit = &limit });
    defer client.deinit();
    const Task = struct {
        fn run(c: *Client) !void {
            var response = try c.get("http://127.0.0.1:1/", .{});
            response.deinit();
        }
    };
    var pending = try io.concurrent(Task.run, .{&client});
    defer _ = pending.cancel(io) catch {};
    while (client.activeRequestCount() == 0) try io.sleep(.fromMilliseconds(1), .awake);
    client.beginShutdown();
    try std.testing.expectError(error.Cancelled, pending.await(io));
    client.drainShutdown();
    try std.testing.expectEqual(@as(usize, 0), client.activeRequestCount());
    try std.testing.expectEqual(@as(u32, 1), @atomicLoad(u32, &limit.active, .acquire));
    limit.release();
    try limit.acquire(io, null, null);
    limit.release();
}

test "request task admission keeps transport independent of a fully occupied caller executor" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const TestServer = @import("../testing.zig").TestServer;
    var server = try TestServer.start(a, io, &.{.{ .path = "/ready", .respond = .{ .body = "ready" } }});
    defer server.deinit();
    var callers = Io.Threaded.init(a, .{ .async_limit = .nothing, .concurrent_limit = .limited(4) });
    defer callers.deinit();
    var transport = Io.Threaded.init(a, .{ .async_limit = .nothing, .concurrent_limit = .limited(32) });
    defer transport.deinit();
    var limit: RequestLimit = .{ .capacity = 4 };
    var entered = std.atomic.Value(u32).init(0);
    const url = try std.fmt.allocPrint(a, "{s}/ready", .{server.baseUrl()});
    defer a.free(url);
    const Task = struct {
        fn serve(ts: *TestServer) !void {
            for (0..4) |_| try ts.handleOne();
        }
        fn fetch(caller_io: Io, transport_io: Io, budget: *RequestLimit, count: *std.atomic.Value(u32), endpoint: []const u8) anyerror!void {
            _ = count.fetchAdd(1, .acq_rel);
            while (count.load(.acquire) != 4) try caller_io.sleep(.fromMilliseconds(1), .awake);
            var client = Client.initWithConfig(std.testing.allocator, transport_io, .{ .request_limit = budget, .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
            defer client.deinit();
            var response = try client.get(endpoint, .{ .timeout_ms = 5000 });
            defer response.deinit();
            try std.testing.expectEqualStrings("ready", response.body.?);
        }
    };
    var serving = try io.concurrent(Task.serve, .{&server});
    defer _ = serving.cancel(io) catch {};
    var requests: [4]?Io.Future(anyerror!void) = @splat(null);
    defer for (&requests) |*pending| {
        if (pending.*) |*future| _ = future.cancel(callers.io()) catch {};
    };
    for (&requests) |*pending| pending.* = try callers.io().concurrent(Task.fetch, .{ callers.io(), transport.io(), &limit, &entered, url });
    for (&requests) |*pending| {
        const result = pending.*.?.await(callers.io());
        pending.* = null;
        try result;
    }
    try serving.await(io);
    try std.testing.expectEqual(@as(u32, 0), @atomicLoad(u32, &limit.active, .acquire));
}

test "request task admission shares byte quotas and reserves demand capacity ahead of speculation" {
    const io = std.testing.io;
    var limit: RequestLimit = .{ .capacity = 8, .max_bytes = 16 };
    try limit.acquireBudget(io, null, null, 12, false);
    try std.testing.expectEqual(@as(u64, 12), limit.active_bytes);
    try std.testing.expectError(error.ConcurrencyUnavailable, limit.acquireBudget(io, null, null, 8, true));
    try std.testing.expectEqual(@as(u32, 1), @atomicLoad(u32, &limit.active, .acquire));
    limit.releaseBudget(12);
    try limit.acquireBudget(io, null, null, 128, false);
    try std.testing.expectEqual(@as(u64, 16), limit.active_bytes);
    try std.testing.expectError(error.ConcurrencyUnavailable, limit.acquireBudget(io, null, null, 1, true));
    limit.releaseBudget(128);
    _ = @atomicRmw(u32, &limit.demand_waiters, .Add, 1, .acq_rel);
    try std.testing.expectError(error.ConcurrencyUnavailable, limit.acquireBudget(io, null, null, 1, true));
    _ = @atomicRmw(u32, &limit.demand_waiters, .Sub, 1, .acq_rel);
    for (0..6) |_| try limit.acquireBudget(io, null, null, 1, true);
    try std.testing.expectError(error.ConcurrencyUnavailable, limit.acquireBudget(io, null, null, 1, true));
    for (0..2) |_| try limit.acquireBudget(io, null, null, 1, false);
    for (0..8) |_| limit.releaseBudget(1);
    try std.testing.expectEqual(@as(u64, 0), limit.active_bytes);
    try std.testing.expectEqual(@as(u32, 0), @atomicLoad(u32, &limit.active, .acquire));
}

test "request task admission keeps HEAD metadata probes independent of full body quotas" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    const TestServer = @import("../testing.zig").TestServer;
    var server = try TestServer.start(a, io, &.{.{ .method = .HEAD, .path = "/metadata", .respond = .{ .status = 200, .body = "" } }});
    defer server.deinit();
    var serving = try io.concurrent(TestServer.handleOne, .{&server});
    defer _ = serving.cancel(io) catch {};
    var limit: RequestLimit = .{ .capacity = 3, .max_bytes = 16 };
    try limit.acquireBudget(io, null, null, 16, false);
    defer limit.releaseBudget(16);
    var client = Client.initWithConfig(a, io, .{ .request_limit = &limit, .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
    defer client.deinit();
    const url = try std.fmt.allocPrint(a, "{s}/metadata", .{server.baseUrl()});
    defer a.free(url);
    var response = try client.request(.HEAD, url, .{ .timeout_ms = 1000 });
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    try serving.await(io);
    try std.testing.expectEqual(@as(u64, 16), limit.active_bytes);
    try std.testing.expectEqual(@as(u32, 1), @atomicLoad(u32, &limit.active, .acquire));
}

test "request task admission lets admitted seeds wait without displacing demand or extending deadlines" {
    const io = std.testing.io;
    var limit: RequestLimit = .{ .capacity = 3, .max_bytes = 16 };
    try limit.acquireBudget(io, null, null, 16, false);
    var held = true;
    defer if (held) limit.releaseBudget(16);
    var entered = std.atomic.Value(bool).init(false);
    var acquired = std.atomic.Value(bool).init(false);
    const Task = struct {
        fn run(budget: *RequestLimit, started: *std.atomic.Value(bool), ready: *std.atomic.Value(bool), cancellation: ?CancellationToken) !void {
            started.store(true, .release);
            try budget.acquireBudgetWaiting(std.testing.io, null, cancellation, 1, true, true);
            defer budget.releaseBudget(1);
            ready.store(true, .release);
        }
    };
    var seed = try io.concurrent(Task.run, .{ &limit, &entered, &acquired, null });
    defer _ = seed.cancel(io) catch {};
    while (!entered.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    try std.testing.expect(!acquired.load(.acquire));
    // Already queued demand outranks the waiting seed even after bytes free.
    _ = @atomicRmw(u32, &limit.demand_waiters, .Add, 1, .acq_rel);
    limit.releaseBudget(16);
    held = false;
    try limit.acquireBudget(io, null, null, 16, false);
    held = true;
    _ = @atomicRmw(u32, &limit.demand_waiters, .Sub, 1, .acq_rel);
    try std.testing.expect(!acquired.load(.acquire));
    try std.testing.expectError(error.Timeout, limit.acquireBudgetWaiting(io, requestDeadlineMs(io, 5), null, 1, true, true));
    limit.releaseBudget(16);
    held = false;
    try seed.await(io);
    try std.testing.expect(acquired.load(.acquire));
    entered.store(false, .release);
    acquired.store(false, .release);
    var canceled = std.atomic.Value(bool).init(false);
    try limit.acquireBudget(io, null, null, 16, false);
    held = true;
    var stopped = try io.concurrent(Task.run, .{ &limit, &entered, &acquired, CancellationToken.fromAtomic(&canceled) });
    defer _ = stopped.cancel(io) catch {};
    while (!entered.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    canceled.store(true, .release);
    try std.testing.expectError(error.Cancelled, stopped.await(io));
    try std.testing.expect(!acquired.load(.acquire));
    limit.releaseBudget(16);
    held = false;
    try std.testing.expectEqual(@as(u32, 0), @atomicLoad(u32, &limit.active, .acquire));
    try std.testing.expectEqual(@as(u64, 0), limit.active_bytes);
}

test "buffered response peak rejects unrepresentable admission bounds" {
    try std.testing.expectEqual(@as(usize, 0), try Client.bufferedResponseBodyPeakBytes(0));
    try std.testing.expectError(error.Overflow, Client.bufferedResponseBodyPeakBytes(std.math.maxInt(usize)));
    try std.testing.expectError(error.Overflow, Client.bufferedResponseBodyPeakBytes(std.math.maxInt(usize) / 2));
}

test "buffered gzip streams within two body buffers and enforces encoded and decoded ceilings" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const payload = try a.alloc(u8, 65500);
    defer a.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    // A complete gzip member containing one stored (uncompressed) DEFLATE
    // block. Near-equal wire/output sizes expose accidental wire buffering.
    const encoded = try a.alloc(u8, payload.len + 23);
    defer a.free(encoded);
    @memcpy(encoded[0..10], "\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff");
    encoded[10] = 1;
    std.mem.writeInt(u16, encoded[11..13], @intCast(payload.len), .little);
    std.mem.writeInt(u16, encoded[13..15], ~@as(u16, @intCast(payload.len)), .little);
    @memcpy(encoded[15..][0..payload.len], payload);
    std.mem.writeInt(u32, encoded[encoded.len - 8 ..][0..4], std.hash.Crc32.hash(payload), .little);
    std.mem.writeInt(u32, encoded[encoded.len - 4 ..][0..4], @intCast(payload.len), .little);
    const compressed_zeroes = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xed\xc1\x01\x0d\x00\x00\x00\xc2\xa0\xf7\x4f\x6d\x0f\x07\x14\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xef\x06\x78\xf9\x28\xad\xdc\xff\x00\x00";
    const cases = [_]struct { limit: usize, truncated: bool = false, wire: ?[]const u8 = null, expected: ?anyerror = null }{
        .{ .limit = 65536 },
        .{ .limit = 65510, .expected = error.ResponseTooLarge }, // encoded bound only
        .{ .limit = 1024, .wire = compressed_zeroes, .expected = error.ResponseTooLarge }, // decoded bound only
        .{ .limit = 65536, .truncated = true, .expected = error.DecompressionFailed },
    };
    for (cases) |case| {
        var server = try @import("../testing.zig").TestServer.start(a, io, &.{.{ .path = "/", .respond = .{ .body = case.wire orelse if (case.truncated) encoded[0 .. encoded.len - 4] else encoded, .headers = &.{.{ .name = "Content-Encoding", .value = "gzip" }} } }});
        defer server.deinit();
        var serving = try io.concurrent(@import("../testing.zig").TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var non_remapping = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
        var body_quota = @import("../util/quota_allocator.zig").QuotaAllocator{ .backing = non_remapping.allocator(), .limit = 2 * 65536 };
        var client = Client.initWithConfig(a, io, .{ .http1_response_body_allocator = body_quota.allocator(), .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
        defer client.deinit();
        const result = client.get(server.baseUrl(), .{ .max_response_size = case.limit });
        if (case.expected) |expected| try std.testing.expectError(expected, result) else {
            var response = try result;
            defer response.deinit();
            try std.testing.expectEqualSlices(u8, payload, response.body.?);
            try std.testing.expect(!body_quota.exceeded);
        }
        try std.testing.expectEqual(@as(usize, 0), body_quota.live);
    }
}

test "compressed responses share complete members integrity and bounds across buffered and writer paths" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const TestServer = @import("../testing.zig").TestServer;
    const hello = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00";
    const multi = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\xcf\x2f\xca\x49\x01\x00\x43\x11\x77\x3a\x05\x00\x00\x00";
    const padded = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\xcf\x2f\xca\x49\x01\x00\x43\x11\x77\x3a\x05\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    const empty = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    const bad_crc = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf7\xf9\x81\xed\x06\x00\x00\x00";
    const bad_size = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x07\x00\x00\x00";
    const bad_second = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\xcf\x2f\xca\x49\x01\x00\x42\x11\x77\x3a\x05\x00\x00\x00";
    const truncated_second = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\xcf\x2f\xca\x49\x01\x00\x43\x11\x77\x3a\x05";
    const junk = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x67\x61\x72\x62\x61\x67\x65";
    const decoded_over = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xed\xc1\x01\x0d\x00\x00\x00\xc2\xa0\xf7\x4f\x6d\x0f\x07\x14\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xef\x06\x78\xf9\x28\xad\xdc\xff\x00\x00";
    const encoded_over = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x57\x00\x00\xf6\xf9\x81\xed\x06\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    const zlib_valid = "\x78\x9c\xcb\x48\xcd\xc9\xc9\x57\x28\xcf\x2f\xca\x49\x01\x00\x1a\x0b\x04\x5d";
    const zlib_bad = "\x78\x9c\xcb\x48\xcd\xc9\xc9\x57\x28\xcf\x2f\xca\x49\x01\x00\x1a\x0b\x04\x5c";
    const raw_valid = "\xcb\x48\xcd\xc9\xc9\x57\x28\xcf\x2f\xca\x49\x01\x00";
    const raw_over = "\xcb\x48\xcd\xc9\xc9\x57\x28\xcf\x2f\xca\x49\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    const cases = [_]struct { wire: []const u8, coding: []const u8 = "gzip", decoded: []const u8 = "", limit: usize = 256, expected: ?anyerror = null }{
        .{ .wire = hello, .decoded = "hello " },
        .{ .wire = multi, .decoded = "hello world" },
        .{ .wire = padded, .decoded = "hello world" },
        .{ .wire = empty },
        .{ .wire = bad_crc, .expected = error.DecompressionFailed },
        .{ .wire = bad_size, .expected = error.DecompressionFailed },
        .{ .wire = bad_second, .expected = error.DecompressionFailed },
        .{ .wire = truncated_second, .expected = error.DecompressionFailed },
        .{ .wire = junk, .expected = error.DecompressionFailed },
        .{ .wire = decoded_over, .limit = 1024, .expected = error.ResponseTooLarge },
        .{ .wire = encoded_over, .limit = 64, .expected = error.ResponseTooLarge },
        .{ .wire = zlib_valid, .coding = "deflate", .decoded = "hello world" },
        .{ .wire = zlib_bad, .coding = "deflate", .expected = error.DecompressionFailed },
        .{ .wire = raw_valid, .coding = "deflate", .decoded = "hello world" },
        .{ .wire = "\x03\x00", .coding = "deflate" }, // valid empty final block
        .{ .wire = hello[0 .. hello.len - 1], .expected = error.DecompressionFailed },
        .{ .wire = "\x07", .coding = "deflate", .expected = error.DecompressionFailed }, // reserved block type
        .{ .wire = raw_valid[0 .. raw_valid.len - 1], .coding = "deflate", .expected = error.DecompressionFailed },
        .{ .wire = raw_valid[0 .. raw_valid.len - 3], .coding = "deflate", .expected = error.DecompressionFailed },
        .{ .wire = zlib_valid[0 .. zlib_valid.len - 1], .coding = "deflate", .expected = error.DecompressionFailed },
        .{ .wire = raw_over, .coding = "deflate", .limit = 64, .expected = error.ResponseTooLarge },
    };
    for ([_]bool{ false, true }) |to_writer| {
        for ([_]enum { content_length, chunked, close_delimited }{ .content_length, .chunked, .close_delimited }) |framing| {
            const chunked = framing == .chunked;
            for (cases) |case| {
                const wire = if (chunked) try std.fmt.allocPrint(a, "{x}\r\n{s}\r\n0\r\n\r\n", .{ case.wire.len, case.wire }) else try a.dupe(u8, case.wire);
                defer a.free(wire);
                var server = try TestServer.start(a, io, &.{.{ .path = "/", .respond = .{ .body = wire, .chunked = chunked, .close_delimited = framing == .close_delimited, .headers = &.{.{ .name = "Content-Encoding", .value = case.coding }} } }});
                defer server.deinit();
                var serving = try io.concurrent(TestServer.handleOne, .{&server});
                defer serving.cancel(io) catch {};
                var client = Client.initWithConfig(a, io, .{ .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
                defer client.deinit();
                var output = std.ArrayListUnmanaged(u8).empty;
                defer output.deinit(a);
                const result = if (to_writer) client.getToWriter(server.baseUrl(), .{ .max_response_size = case.limit }, arrayListWriter(&output, a), null, null) else client.get(server.baseUrl(), .{ .max_response_size = case.limit });
                if (result) |value| {
                    var reply = value;
                    defer reply.deinit();
                    if (case.expected != null) return error.AcceptedInvalidCompressedResponse;
                    try std.testing.expectEqualStrings(case.decoded, if (to_writer) output.items else reply.body orelse "");
                } else |err| {
                    if (case.expected) |expected| try std.testing.expectEqual(expected, err) else return err;
                }
                try std.testing.expect(output.items.len <= case.limit);
            }
        }
    }
}

test "request task admission accounts every body representation error ceilings and unknown streams" {
    const Probe = struct {
        process: *RequestLimit,
        query: *RequestLimit,
        expected: usize,
        calls: usize = 0,
        fn before(raw: *anyopaque, _: AttemptObserver.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(@as(u64, @min(self.expected, 64)), self.process.active_bytes);
            try std.testing.expectEqual(@as(u64, @min(self.expected, 32)), self.query.active_bytes);
            return error.AdmissionObserved;
        }
        fn after(_: *anyopaque, _: ?*const Response) void {}
        fn read(_: *anyopaque, _: []u8) !usize {
            return error.UploadMustNotStart;
        }
    };
    var marker: u8 = 0;
    const cases = [_]struct { options: RequestOptions, expected: usize = 17, method: types.Method = .POST, error_limit: ?usize = null }{
        .{ .options = .{ .body = "1234567890123456", .max_response_size = 1 } },
        .{ .options = .{ .borrowed_body = "1234567890123456", .max_response_size = 1 } },
        .{ .options = .{ .json = "1234567890123456", .max_response_size = 1 } },
        .{ .options = .{ .borrowed_body_segments = &.{ "12345678", "90123456" }, .max_response_size = 1 } },
        .{ .options = .{ .borrowed_body = "1234567890123456", .max_response_size = 1 }, .expected = 49, .error_limit = 33 },
        .{ .options = .{ .borrowed_body = "1234567890123456", .max_response_size = 1 }, .method = .HEAD, .expected = 16, .error_limit = 33 },
        .{ .options = .{ .body_stream = .{ .context = &marker, .read = Probe.read }, .max_response_size = 1 }, .expected = std.math.maxInt(usize) },
    };
    for (cases) |case| for ([_]bool{ false, true }) |streamed_response| {
        if (case.options.body_stream != null and !streamed_response) continue;
        var process: RequestLimit = .{ .capacity = 8, .max_bytes = 64 };
        var query: RequestLimit = .{ .capacity = 8, .max_bytes = 32 };
        var probe: Probe = .{ .process = &process, .query = &query, .expected = case.expected };
        var client = Client.initWithConfig(std.testing.allocator, std.testing.io, .{ .request_limit = &process, .query_request_limit = &query, .max_error_response_size = case.error_limit, .retry_policy = .{ .max_retries = 0 }, .attempt_observer = .{ .ptr = &probe, .before = Probe.before, .after = Probe.after } });
        defer client.deinit();
        if (streamed_response) {
            var output: std.ArrayList(u8) = .empty;
            defer output.deinit(std.testing.allocator);
            try std.testing.expectError(error.AdmissionObserved, client.requestToWriter(case.method, "http://127.0.0.1:1/", case.options, arrayListWriter(&output, std.testing.allocator), null, null));
        } else try std.testing.expectError(error.AdmissionObserved, client.request(case.method, "http://127.0.0.1:1/", case.options));
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expectEqual(@as(u32, 0), process.active);
        try std.testing.expectEqual(@as(u64, 0), process.active_bytes);
        try std.testing.expectEqual(@as(u32, 0), query.active);
        try std.testing.expectEqual(@as(u64, 0), query.active_bytes);
    };
}

test "request replay admission does not follow a redirect" {
    const TestServer = @import("../testing.zig").TestServer;
    const a = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true }) |to_writer| {
        var server = try TestServer.start(a, io, &.{
            .{ .method = .POST, .path = "/start", .respond = .{ .status = 307, .headers = &.{.{ .name = "Location", .value = "/final" }} } },
            .{ .method = .POST, .path = "/final", .max_uses = 1, .respond = .{ .status = 503 } },
            .{ .method = .POST, .path = "/final", .respond = .{ .body = "replayed" } },
        });
        defer server.deinit();
        const Task = struct {
            fn serve(ts: *TestServer) Io.Cancelable!void {
                for (0..3) |_| ts.handleOne() catch return;
            }
        };
        var group: Io.Group = .init;
        try group.concurrent(io, Task.serve, .{&server});
        defer group.cancel(io);
        var client = Client.initWithConfig(a, io, .{ .keep_alive = false, .retry_policy = .{ .initial_delay_ms = 1 } });
        defer client.deinit();
        const Check = struct {
            fn intercept(req: *Request, _: ?*anyopaque) !void {
                if (std.mem.eql(u8, req.uri.path, "/final")) try std.testing.expect(!req.replay_safe);
            }
        };
        try client.addInterceptor(.{ .request_fn = Check.intercept });
        const url = try server.url("/start");
        defer a.free(url);
        var output: std.ArrayListUnmanaged(u8) = .empty;
        defer output.deinit(a);
        const options: RequestOptions = .{ .borrowed_body = "immutable", .replay_safe = true, .timeout_ms = 3000 };
        var response = if (to_writer)
            try client.requestToWriter(.POST, url, options, arrayListWriter(&output, a), null, null)
        else
            try client.request(.POST, url, options);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 503), response.status.code);
        try std.testing.expectEqualSlices(usize, &.{ 1, 1, 0 }, server.route_hits);
    }
}

test "socket idle timeouts retry admitted requests without extending total deadlines" {
    const TestServer = @import("../testing.zig").TestServer;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct { method: types.Method = .POST, replay_safe: bool = false, retries: u32 = 3, deadline_ms: u64 = 0, success: bool = false };
    for ([_]Case{
        .{ .method = .GET, .success = true },
        .{ .replay_safe = true, .success = true },
        .{},
        .{ .replay_safe = true, .retries = 0 },
        .{ .replay_safe = true, .deadline_ms = 50 },
    }) |case| {
        var server = try TestServer.start(a, io, &.{
            // Serve the next attempt as soon as the client times out. A
            // fixed delay can consume the retry's own idle timeout, too.
            .{ .method = case.method, .path = "/", .max_uses = 1, .respond = .{ .wait_for_disconnect_ms = 5_000 } },
            .{ .method = case.method, .path = "/", .respond = .{ .body = "recovered" } },
        });
        defer server.deinit();
        const Task = struct {
            fn run(s: *TestServer) Io.Cancelable!void {
                for (0..2) |_| s.handleOne() catch return;
            }
        };
        var group: Io.Group = .init;
        try group.concurrent(io, Task.run, .{&server});
        defer group.cancel(io);
        var client = Client.initWithConfig(a, io, .{
            .keep_alive = false,
            .timeouts = .{ .read_ms = 100, .request_ms = case.deadline_ms },
            .retry_policy = .{ .max_retries = case.retries, .initial_delay_ms = 1 },
        });
        defer client.deinit();
        const result = client.request(case.method, server.baseUrl(), .{ .borrowed_body = "payload", .replay_safe = case.replay_safe });
        if (case.success) {
            var response = try result;
            defer response.deinit();
            try std.testing.expectEqualStrings("recovered", response.body.?);
            try group.await(io);
            try std.testing.expectEqualSlices(usize, &.{ 1, 1 }, server.route_hits);
        } else {
            try std.testing.expectError(error.Timeout, result);
            group.cancel(io);
            try std.testing.expectEqualSlices(usize, &.{ 1, 0 }, server.route_hits);
        }
    }
}

test "provider route binds buffered and streaming requests to the alternate TLS host" {
    const a = std.testing.allocator;
    const logical = "https://model.example/ai/v1";
    const Probe = struct {
        fn observe(req: *Request, _: ?*anyopaque) anyerror!void {
            try std.testing.expectEqualStrings("private.example", req.uri.host.?);
            try std.testing.expectEqualStrings("private.example:8443", req.headers.get(HeaderName.HOST).?);
            try std.testing.expectEqualStrings("Bearer fixture", req.headers.get("Authorization").?);
            try std.testing.expectEqualStrings("/ai/v1/read", req.uri.path);
            return error.ObservedProviderRequest;
        }
    };
    var client = Client.initWithConfig(a, std.testing.io, .{
        .equivalent_route = try EquivalentRoute.init(logical, "https://private.example:8443/ai/v1"),
        .request_origin = try Uri.parse(logical),
        .cookies_enabled = false,
    });
    defer client.deinit();
    try client.addInterceptor(.{ .request_fn = Probe.observe });
    const opts: RequestOptions = .{ .headers = &.{ .{ "Authorization", "Bearer fixture" }, .{ "Host", "model.example" } } };
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try std.testing.expectError(error.ObservedProviderRequest, client.get(logical ++ "/read", opts));
    try std.testing.expectError(error.ObservedProviderRequest, client.getToWriter(logical ++ "/read", opts, arrayListWriter(&bytes, a), null, null));
    try std.testing.expectError(error.RequestOriginMismatch, client.get("https://private.example:8443/ai/v1/read", opts));
    client.config.request_origin = null;
    const selected = "https://private.example:8443/ai/v1/read";
    try std.testing.expectError(error.ObservedProviderRequest, client.get(selected, opts));
    try std.testing.expectError(error.InvalidEquivalentRoute, client.effectiveRouteAlloc(selected, 1));
    client.config.verify_ssl = false;
    try std.testing.expectError(error.InvalidEquivalentRoute, client.get(logical ++ "/read", opts));
    try std.testing.expectError(error.InvalidEquivalentRoute, client.getToWriter(selected, opts, arrayListWriter(&bytes, a), null, null));
}

test "H2 setup deadline physically interrupts silent settings without published interrupter" {
    const Server = struct {
        fn serve(listener: *socket_mod.TcpListener, io: Io) !void {
            var peer = try listener.accept();
            defer peer.socket.close();
            peer.socket.enableNativeTimeouts();
            try peer.socket.setRecvTimeout(2_000);
            var reader = peer.socket.reader();
            var h2 = H2Connection.initServer(std.testing.allocator, io);
            defer h2.deinit();
            try h2.readClientPreface(&reader);
            var settings = try h2.readFrame(&reader);
            defer settings.deinit(std.testing.allocator);
            try std.testing.expect(settings.header.frame_type == .settings);
            // Never send server SETTINGS. The unpublished connection has no
            // background reader or request interrupter to close it for us.
            var bytes: [128]u8 = undefined;
            while (true) {
                const n = std.posix.read(peer.socket.handle, &bytes) catch |err| switch (err) {
                    error.ConnectionResetByPeer => break,
                    else => return err,
                };
                if (n == 0) break;
            }
        }
    };
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var server = try io.concurrent(Server.serve, .{ &listener, io });
    defer server.cancel(io) catch {};
    var client = Client.initWithConfig(std.testing.allocator, io, .{ .http2_enabled = true, .h2_read_idle_timeout_ms = 0, .timeouts = .{ .connect_ms = 0 } });
    defer client.deinit();
    var interrupt = RequestInterrupt{};
    const started = common.milliTimestamp(io);
    try std.testing.expectError(error.Timeout, client.getOrCreateH2Conn("127.0.0.1", listener.getLocalAddress().getPort(), false, started + 300, &interrupt));
    try server.await(io);
    try std.testing.expect(common.milliTimestamp(io) - started < 2_000);
    try std.testing.expectEqual(@as(usize, 0), client.connection_slots.used.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), client.h2_opening.count());
    try std.testing.expectEqual(@as(usize, 0), client.h2_conns.count());
    try std.testing.expect(interrupt.socket == null and interrupt.h2_entry == null);
}

test "H2 cleanup lock deadline wakes the physical holder before retirement" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var socket = try Socket.connect(listener.getLocalAddress(), io);
    defer socket.close();
    var accepted = try listener.accept();
    defer accepted.socket.close();
    var entry: H2PoolEntry = .{ .socket = socket, .session = undefined, .h2 = H2Connection.initClient(alloc, io), .is_tls = false, .io = io, .cleanup_timeout_ms = 30 };
    defer entry.h2.deinit();
    var held: Io.Event = .unset;
    const Worker = struct {
        fn run(target: *H2PoolEntry, ready: *Io.Event) !void {
            target.h2.write_mutex.lockUncancelable(target.io);
            defer target.h2.write_mutex.unlock(target.io);
            ready.set(target.io);
            var byte: [1]u8 = undefined;
            _ = target.socket.recv(&byte) catch |err| switch (err) {
                error.RecvFailed => return,
                else => return err,
            };
        }
    };
    var holder = try io.concurrent(Worker.run, .{ &entry, &held });
    defer holder.cancel(io) catch {};
    try held.wait(io);
    Client.cleanupH2Stream(&entry, 1, null, false, io, alloc);
    try holder.await(io);
    try std.testing.expect(entry.broken.load(.acquire));
}

test "cold H2 callers share one SETTINGS exchange and return the socket slot" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    const port = listener.getLocalAddress().getPort();
    var client = Client.initWithConfig(a, io, .{ .pool_max_connections = 3, .h2_read_idle_timeout_ms = 0 });
    defer client.deinit();
    const Worker = struct {
        const Observer = struct {
            polls: std.atomic.Value(u32) = .init(0),
            waiting: Io.Event = .unset,
            fn poll(raw: *const anyopaque) bool {
                const self: *@This() = @constCast(@as(*const @This(), @ptrCast(@alignCast(raw))));
                if (self.polls.fetchAdd(1, .monotonic) == 1) self.waiting.set(std.testing.io);
                return false;
            }
        };
        fn acquire(c: *Client, endpoint: u16, observer: ?*Observer) !Client.H2Lease {
            var interrupt: RequestInterrupt = .{ .external_cancellation = if (observer) |value| .{ .ptr = value, .is_cancelled_fn = Observer.poll } else null };
            return c.getOrCreateH2Conn("127.0.0.1", endpoint, false, common.milliTimestamp(c.io) + 3000, &interrupt);
        }
    };
    var first = try io.concurrent(Worker.acquire, .{ &client, port, @as(?*Worker.Observer, null) });
    defer if (first.cancel(io)) |v| {
        var lease = v;
        lease.release();
    } else |_| {};
    var accepted = try listener.accept();
    defer accepted.socket.close();
    var h2 = H2Connection.initServer(a, io);
    defer h2.deinit();
    var reader = accepted.socket.reader();
    try h2.readClientPreface(&reader);
    var observer: Worker.Observer = .{};
    var second = try io.concurrent(Worker.acquire, .{ &client, port, @as(?*Worker.Observer, &observer) });
    defer if (second.cancel(io)) |v| {
        var lease = v;
        lease.release();
    } else |_| {};
    try observer.waiting.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    try std.testing.expectEqual(@as(usize, 1), client.connection_slots.used.load(.acquire));
    try h2.sendSettings(&accepted.socket);
    // The futures retain their active leases until the deferred joins above.
    const one = try first.await(io);
    const two = try second.await(io);
    try std.testing.expectEqual(one.entry, two.entry);
    try std.testing.expectEqual(@as(usize, 1), client.connection_slots.used.load(.acquire));
}

test "TLS H2 delivers a small request and drains its accepted stream after GOAWAY" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const port = try reserveEphemeralPort(io);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "cert.pem", .data = test_tls_cert_pem });
    try tmp.dir.writeFile(io, .{ .sub_path = "key.pem", .data = test_tls_key_pem });
    const script =
        \\import os, socket, ssl, sys
        \\ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        \\ctx.load_cert_chain('cert.pem', 'key.pem')
        \\with socket.socket() as listener:
        \\    listener.bind(('127.0.0.1', int(sys.argv[1])))
        \\    listener.listen()
        \\    open('ready.tmp', 'w').close()
        \\    os.replace('ready.tmp', 'ready')
        \\    raw, _ = listener.accept()
        \\    raw.settimeout(3)
        \\    with ctx.wrap_socket(raw, server_side=True) as peer:
        \\        def take(n):
        \\            data = b''
        \\            while len(data) < n:
        \\                chunk = peer.recv(n - len(data))
        \\                if not chunk: raise EOFError()
        \\                data += chunk
        \\            return data
        \\        def frame(t, f, sid, data=b''):
        \\            peer.sendall(len(data).to_bytes(3, 'big') + bytes([t, f]) + sid.to_bytes(4, 'big') + data)
        \\        def read():
        \\            h = take(9)
        \\            return h[3], h[4], int.from_bytes(h[5:9], 'big'), take(int.from_bytes(h[:3], 'big'))
        \\        assert take(24) == b'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'
        \\        assert read()[0] == 4
        \\        frame(4, 0, 0)
        \\        assert read()[:3] == (4, 1, 0)
        \\        t, f, sid, _ = read()
        \\        assert t == 1 and f & 1
        \\        frame(7, 0, 0, sid.to_bytes(4, 'big') + bytes(4))
        \\        frame(1, 4, sid, bytes([0x88]))
        \\        frame(0, 1, sid, b'ok')
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = script });
    var port_buf: [16]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_buf, "{d}", .{port});
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", port_arg },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    const ready_deadline = common.milliTimestamp(io) + 30_000;
    while (true) {
        const ready = tmp.dir.readFileAlloc(io, "ready", a, .limited(8)) catch |err| switch (err) {
            error.FileNotFound => {
                if (common.milliTimestamp(io) >= ready_deadline) return error.TlsFixtureStartupTimeout;
                try io.sleep(Io.Duration.fromMilliseconds(10), .awake);
                continue;
            },
            else => return err,
        };
        a.free(ready);
        break;
    }
    const url = try std.fmt.allocPrint(a, "https://127.0.0.1:{d}/probe", .{port});
    defer a.free(url);
    var client = Client.initWithConfig(a, io, .{ .tls_key_exchange = .compatible, .verify_ssl = false, .force_http2 = true, .timeouts = .{ .read_ms = 3000 } });
    defer client.deinit();
    var request = try Request.init(a, .GET, url);
    defer request.deinit();
    {
        var response = try client.requestStream(&request);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status_code);
        try std.testing.expectEqual(@as(usize, 1), client.activeRequestCount());
        client.beginShutdown();
        try std.testing.expectError(error.ClientShuttingDown, client.requestStream(&request));
        var body: [2]u8 = undefined;
        var received: usize = 0;
        while (received < body.len) {
            const n = try response.reader.read(body[received..]);
            if (n == 0) return error.MissingResponseBody;
            received += n;
        }
        try std.testing.expectEqualStrings("ok", &body);
    }
    client.drainShutdown();
    try std.testing.expectEqual(@as(usize, 0), client.activeRequestCount());
}

test "H2 ping timeout interrupts but leaves the socket descriptor with its owner" {
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var entry: H2PoolEntry = .{
        .socket = try Socket.connect(listener.getLocalAddress(), io),
        .h2 = H2Connection.initClient(std.testing.allocator, io),
        .session = undefined,
        .is_tls = false,
        .io = io,
        .read_idle_timeout_ms = 1,
        .ping_timeout_ms = 1,
    };
    // Observe the handle lifetime independently of OS-specific socket options
    // on an already shut-down connection.
    const Probe = struct {
        var closes: usize = 0;
        var shutdowns: usize = 0;
        fn close(_: ?*anyopaque, _: []const Io.net.Socket) void {
            closes += 1;
        }
        fn shutdown(userdata: ?*anyopaque, handle: Io.net.Socket.Handle, how: Io.net.ShutdownHow) Io.net.ShutdownError!void {
            shutdowns += 1;
            return std.testing.io.vtable.netShutdown(userdata, handle, how);
        }
    };
    var physical = entry.socket;
    defer physical.close();
    var observe = io.vtable.*;
    observe.netClose = Probe.close;
    observe.netShutdown = Probe.shutdown;
    entry.socket.io.vtable = &observe;
    defer entry.h2.deinit();
    var peer = try listener.accept();
    defer peer.socket.close();
    try Client.h2PingTimerFiber(&entry);
    try std.testing.expect(entry.broken.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), Probe.closes);
    try std.testing.expectEqual(@as(usize, 1), Probe.shutdowns);
}

test "buffered H2 error headers end a blocked upload without replay" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var socket = try Socket.connect(listener.getLocalAddress(), io);
    defer socket.close();
    var peer = try listener.accept();
    defer peer.socket.close();
    var entry: H2PoolEntry = .{ .socket = socket, .is_tls = false, .io = io, .session = undefined, .h2 = H2Connection.initClient(a, io) };
    defer entry.h2.deinit();
    var server = H2Connection.initServer(a, io);
    defer server.deinit();
    var client = Client.initWithConfig(a, io, .{ .force_http2 = true, .max_error_response_size = 0, .retry_policy = .{ .max_retries = 0 }, .timeouts = .{ .read_ms = 500 } });
    defer client.deinit();
    try client.h2_conns.put(a, "http:fixture:80", &entry);
    defer _ = client.h2_conns.remove("http:fixture:80");
    try entry.h2.applyPeerSettings(&.{ 0, 4, 0, 0, 0, 0 });
    for ([_]u31{ 1, 3, 5 }) |id| {
        if (id == 3) try server.sendHeaders(&peer.socket, id, &.{.{ .name = ":status", .value = "103" }}, false);
        try server.sendHeaders(&peer.socket, id, &.{
            .{ .name = ":status", .value = "429" },
            .{ .name = "retry-after", .value = "7" },
        }, id == 5);
        var post = try Request.init(a, .POST, "http://fixture/search");
        defer post.deinit();
        try post.setBorrowedBody("query");
        var interrupt: RequestInterrupt = .{};
        var response = try client.executeRequestOnce(&post, null, null, &interrupt);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 429), response.status.code);
        try std.testing.expectEqualStrings("7", response.headers.get("retry-after").?);
        try std.testing.expect(response.body == null);
        try std.testing.expectEqual(id != 5, response.body_omitted);
        try std.testing.expect(!entry.broken.load(.acquire));
    }
}

test "oversized H2 error bodies keep their status and the shared connection" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var socket = try Socket.connect(listener.getLocalAddress(), io);
    defer socket.close();
    var peer = try listener.accept();
    defer peer.socket.close();
    var entry: H2PoolEntry = .{ .socket = socket, .is_tls = false, .io = io, .session = undefined, .h2 = H2Connection.initClient(a, io) };
    defer entry.h2.deinit();
    var server = H2Connection.initServer(a, io);
    defer server.deinit();
    var client = Client.initWithConfig(a, io, .{ .force_http2 = true, .max_error_response_size = 128, .retry_policy = .{ .max_retries = 0 }, .timeouts = .{ .read_ms = 2_000 } });
    defer client.deinit();
    try client.h2_conns.put(a, "http:fixture:80", &entry);
    defer _ = client.h2_conns.remove("http:fixture:80");
    const body = @as([129]u8, @splat('e'));
    // Also leave stream 7 open without sending DATA. Only that response
    // should be abandoned. Late DATA must not affect the next request.
    for ([_]u8{ 0x8d, 0x88, 0x88, 0x8d, 0x88 }, [_]usize{ 129, 129, 2, 0, 2 }, [_]u31{ 1, 3, 5, 7, 9 }) |status, length, id| {
        if (id == 7) client.config.max_error_response_size = 0;
        if (id == 9) try server.writeFrame(&peer.socket, .data, H2Connection.FLAG_END_STREAM, 7, "late");
        try server.writeFrame(&peer.socket, .headers, H2Connection.FLAG_END_HEADERS, id, &.{status});
        if (id != 7) try server.writeFrame(&peer.socket, .data, H2Connection.FLAG_END_STREAM, id, body[0..length]);
        var interrupt: RequestInterrupt = .{};
        var get = try Request.init(a, .GET, "http://fixture/");
        defer get.deinit();
        get.max_response_size = 16;
        const result = client.executeRequestOnce(&get, null, null, &interrupt);
        if (id == 3) {
            try std.testing.expectError(error.ResponseTooLarge, result);
        } else {
            var response = try result;
            defer response.deinit();
            const omitted = id == 1 or id == 7;
            try std.testing.expectEqual(@as(u16, if (omitted) 404 else 200), response.status.code);
            try std.testing.expectEqual(omitted, response.body_omitted);
            try std.testing.expectEqual(@as(usize, if (omitted) 0 else 2), if (response.body) |bytes| bytes.len else 0);
        }
        try std.testing.expect(!entry.broken.load(.acquire));
    }
}

test "exclusive inline H2 uploads pump peer credit and cancellation retires a silent socket" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var socket = try Socket.connect(listener.getLocalAddress(), io);
    defer socket.close();
    var peer = try listener.accept();
    defer peer.socket.close();
    try peer.socket.setRecvTimeout(2_000);
    var entry: H2PoolEntry = .{ .socket = socket, .is_tls = false, .io = io, .session = undefined, .h2 = H2Connection.initClient(a, io) };
    defer entry.h2.deinit();
    try entry.h2.applyPeerSettings(&.{ 0, 4, 0, 0, 0, 2 });
    entry.h2.stream_manager.connection_send_window = 3;
    var server = H2Connection.initServer(a, io);
    defer server.deinit();
    var client = Client.initWithConfig(a, io, .{ .force_http2 = true, .timeouts = .{ .read_ms = 2_000 } });
    defer client.deinit();
    try client.h2_conns.put(a, "http:fixture:80", &entry);
    defer _ = client.h2_conns.remove("http:fixture:80");
    var interrupt: RequestInterrupt = .{};
    var post = try Request.init(a, .POST, "http://fixture/upload");
    defer post.deinit();
    try post.setBorrowedBody("abcde");
    try server.sendWindowUpdate(&peer.socket, 0, 2);
    try server.sendWindowUpdate(&peer.socket, 1, 3);
    try server.writeFrame(&peer.socket, .headers, H2Connection.FLAG_END_HEADERS | H2Connection.FLAG_END_STREAM, 1, &.{0x88});
    var response = try client.executeRequestOnce(&post, null, null, &interrupt);
    defer response.deinit();
    const Peer = struct {
        fn expectFrame(h2: *H2Connection, wire: *Socket, kind: @import("../protocol/http.zig").Http2FrameType, body: ?[]const u8) !void {
            var frame = try h2.readFrame(wire);
            defer frame.deinit(h2.allocator);
            try std.testing.expectEqual(kind, frame.header.frame_type);
            if (body) |bytes| try std.testing.expectEqualSlices(u8, bytes, frame.payload);
        }
        fn cancelAfterHeaders(h2: *H2Connection, wire: *Socket, stop: *RequestInterrupt) !void {
            try expectFrame(h2, wire, .headers, null);
            stop.cancel(h2.io);
        }
    };
    try Peer.expectFrame(&server, &peer.socket, .headers, null);
    try Peer.expectFrame(&server, &peer.socket, .data, "ab");
    try Peer.expectFrame(&server, &peer.socket, .data, "cde");
    try std.testing.expect(!entry.broken.load(.acquire));
    var get = try Request.init(a, .GET, "http://fixture/silent");
    defer get.deinit();
    var cancel = try io.concurrent(Peer.cancelAfterHeaders, .{ &server, &peer.socket, &interrupt });
    defer cancel.cancel(io) catch {};
    try std.testing.expectError(error.Cancelled, client.executeRequestOnce(&get, null, null, &interrupt));
    try cancel.await(io);
    try std.testing.expect(entry.broken.load(.acquire));
    try std.testing.expect(interrupt.socket == null and interrupt.h2_entry == null);
}

test "H2 health probe bounds physical lock wire and ACK waits with one deadline" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const Mode = enum { healthy, held_lock, blocked_wire, missing_ack, expired, no_worker };
    const Probe = struct {
        entry: *H2PoolEntry,
        done: Io.Event = .unset,
        result: anyerror!void = undefined,
        fn run(self: *@This()) void {
            self.result = Client.h2PingProbe(self.entry);
            self.done.set(self.entry.io);
        }
    };
    const Peer = struct {
        fn run(socket: *Socket, io: Io) anyerror!void {
            var server = H2Connection.initServer(std.testing.allocator, io);
            defer server.deinit();
            var frame = try server.readFrame(socket);
            defer frame.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u8, 6), @backingInt(frame.header.frame_type));
            try std.testing.expectEqualStrings("h2ping\x00\x00", frame.payload);
            try server.handlePing(&frame, socket);
        }
        fn receive(entry: *H2PoolEntry) anyerror!void {
            _ = try entry.h2.processOneFrameLocked(&entry.socket, &entry.socket);
        }
    };
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    for (std.enums.values(Mode)) |mode| {
        var listener = try socket_mod.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
        defer listener.deinit();
        var socket = try Socket.connect(listener.getLocalAddress(), io);
        defer socket.close();
        var accepted = try listener.accept();
        defer accepted.socket.close();
        if (!socket.native_timeouts) return error.SkipZigTest;
        try socket.setRecvTimeout(500);
        try accepted.socket.setRecvTimeout(500);
        if (mode == .blocked_wire) {
            const receive_size: u32 = 4096;
            try std.posix.setsockopt(accepted.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, std.mem.asBytes(&receive_size));
            try socket.setSendTimeout(10);
            var payload: [64 * 1024]u8 = @splat('p');
            var saturated = false;
            for (0..4096) |_| {
                _ = socket.send(&payload) catch |err| {
                    if (err != error.Timeout) return err;
                    saturated = true;
                    break;
                };
            }
            try std.testing.expect(saturated);
            try socket.setSendTimeout(0);
        }
        var entry: H2PoolEntry = .{ .socket = socket, .session = undefined, .h2 = H2Connection.initClient(alloc, io), .is_tls = false, .io = io, .ping_timeout_ms = if (mode == .healthy) 500 else if (mode == .expired) 0 else 30 };
        defer entry.h2.deinit();
        if (mode == .no_worker) {
            var threaded = Io.Threaded.init(alloc, .{ .concurrent_limit = .limited(0) });
            defer threaded.deinit();
            entry.io = threaded.io();
            try std.testing.expectError(error.ConcurrencyUnavailable, Client.h2PingProbe(&entry));
            try std.testing.expect(!entry.broken.load(.acquire));
            try std.testing.expectEqual(1, try socket.send("x"));
            var byte: [1]u8 = undefined;
            try std.testing.expectEqual(1, try accepted.socket.recv(&byte));
            try std.testing.expectEqualStrings("x", &byte);
            continue;
        }
        // A stale ready event cannot rescue a missing or expired ACK.
        entry.h2.ping_ack_event.set(io);
        var locked = mode == .held_lock;
        if (locked) try std.testing.expect(entry.h2.write_mutex.tryLock());
        defer if (locked) entry.h2.write_mutex.unlock(io);
        var peer: ?Io.Future(anyerror!void) = null;
        defer if (peer) |*task| task.cancel(io) catch {};
        var receive: ?Io.Future(anyerror!void) = null;
        defer if (receive) |*task| task.cancel(io) catch {};
        if (mode == .healthy) {
            peer = try io.concurrent(Peer.run, .{ &accepted.socket, io });
            receive = try io.concurrent(Peer.receive, .{&entry});
        }
        var probe: Probe = .{ .entry = &entry };
        var task = try io.concurrent(Probe.run, .{&probe});
        defer {
            // Even a broken implementation must relinquish the injected holder
            // before joining its task; observation never retires entry ownership.
            if (locked) {
                entry.h2.write_mutex.unlock(io);
                locked = false;
            }
            task.cancel(io);
        }
        try probe.done.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
        task.await(io);
        if (mode == .healthy) {
            try probe.result;
            try peer.?.await(io);
            peer = null;
            try receive.?.await(io);
            receive = null;
            try std.testing.expect(!entry.broken.load(.acquire));
        } else {
            try std.testing.expectError(error.Timeout, probe.result);
            try std.testing.expect(entry.broken.load(.acquire));
        }
        if (locked) {
            try std.testing.expect(!entry.h2.write_mutex.tryLock());
        } else {
            try std.testing.expect(entry.h2.write_mutex.tryLock());
            entry.h2.write_mutex.unlock(io);
        }
        try std.testing.expectEqual(@as(usize, 0), entry.h2.stream_manager.activeStreamCount());
        if (mode == .missing_ack) {
            var frame: [17]u8 = undefined;
            var received: usize = 0;
            while (received < frame.len) {
                const n = try accepted.socket.recv(frame[received..]);
                if (n == 0) return error.TestUnexpectedResult;
                received += n;
            }
            try std.testing.expectEqual(@as(u8, 6), frame[3]);
            try std.testing.expectEqualStrings("h2ping\x00\x00", frame[9..]);
        }
    }
}
