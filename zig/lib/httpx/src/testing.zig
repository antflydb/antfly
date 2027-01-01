//! Test utilities for httpx.zig, inspired by Go's httptest package.
//!
//! Provides a `TestServer` that listens on an ephemeral port and returns
//! canned HTTP responses, making it easy to write round-trip tests for
//! HTTP clients.
//!
//! ## Usage
//!
//! ```zig
//! var ts = try TestServer.start(alloc, io, &.{
//!     .{ .method = .POST, .path = "/embed", .respond = .{ .body = "{\"ok\":true}" } },
//! });
//! defer ts.deinit();
//!
//! var client = ts.client();
//! defer client.deinit();
//! // ... make requests in a concurrent fiber, call ts.handleOne() to serve each one.
//! ```

const std = @import("std");
const mem = std.mem;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const socket_mod = @import("net/socket.zig");
const Socket = socket_mod.Socket;
const Address = socket_mod.Address;
const TcpListener = socket_mod.TcpListener;
const Parser = @import("protocol/parser.zig").Parser;
const client_mod = @import("client/client.zig");
const Client = client_mod.Client;
const types = @import("core/types.zig");

/// Specification for a canned response.
pub const ResponseSpec = struct {
    status: u16 = 200,
    headers: []const HeaderPair = &.{},
    body: ?[]const u8 = null,
    /// Body contains transfer-encoded wire bytes; do not emit Content-Length.
    chunked: bool = false,
    /// Omit both framing headers; the connection close terminates the body.
    close_delimited: bool = false,
    content_type: ?[]const u8 = null,
    /// Delay the response on the borrowed `std.Io` clock. This is logical time
    /// under VoprIo and wall time under Threaded.
    delay_ns: u64 = 0,
    /// Advertise the complete body length but close after this many bytes.
    /// Useful for deterministic truncated-response campaigns.
    truncate_body_at: ?usize = null,
    /// Accept and read the request, then close without writing a response.
    disconnect_before_response: bool = false,
    /// Leave the request unanswered until the client closes its connection.
    /// The upper bound protects a test with a broken client timeout.
    wait_for_disconnect_ms: ?u64 = null,
};

pub const HeaderPair = struct {
    name: []const u8,
    value: []const u8,
};

pub const RequestInfo = struct {
    method: types.Method,
    /// Complete HTTP request target exactly as received.
    target: []const u8,
    /// Path component used for route matching (never includes `?query`).
    path: []const u8,
    /// Query string without the leading `?`, or an empty slice.
    query: []const u8,
    headers: []const HeaderPair,
    body: []const u8,

    pub fn header(self: RequestInfo, name: []const u8) ?[]const u8 {
        for (self.headers) |entry| {
            if (std.ascii.eqlIgnoreCase(entry.name, name)) return entry.value;
        }
        return null;
    }
};

/// A canned route: matches method + path, returns a fixed response.
pub const Route = struct {
    method: types.Method = .GET,
    path: []const u8,
    respond: ResponseSpec = .{},
    assert_request: ?*const fn (RequestInfo) anyerror!void = null,
    /// Maximum times this route may match. `null` means unlimited. Multiple
    /// routes with the same method/path can therefore express a response
    /// sequence such as 503 followed by success.
    max_uses: ?usize = null,
};

/// A lightweight test server that listens on an ephemeral port and
/// returns canned HTTP/1.1 responses for registered routes.
pub const TestServer = struct {
    allocator: Allocator,
    io: Io,
    listener: TcpListener,
    port: u16,
    routes: []const Route,
    route_hits: []usize,
    base_url_buf: [64]u8 = undefined,
    base_url_len: usize = 0,
    /// Explicit request cap for fixtures exercising large encoded media.
    max_request_bytes: usize = 8192,

    const Self = @This();

    /// Starts a test server bound to 127.0.0.1 on an OS-assigned port.
    pub fn start(allocator: Allocator, io: Io, routes: []const Route) !Self {
        return startWithBacklog(allocator, io, routes, 8);
    }

    /// Size the listen backlog for fixtures that exercise concurrent connects.
    pub fn startWithBacklog(allocator: Allocator, io: Io, routes: []const Route, backlog: u31) !Self {
        const addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
        var listener = try TcpListener.initWithOptions(addr, io, .{
            .kernel_backlog = backlog,
            .reuse_address = true,
        });
        errdefer listener.deinit();

        const route_hits = try allocator.alloc(usize, routes.len);
        errdefer allocator.free(route_hits);
        @memset(route_hits, 0);

        const bound_addr = listener.getLocalAddress();
        const port = bound_addr.getPort();

        var self = Self{
            .allocator = allocator,
            .io = io,
            .listener = listener,
            .port = port,
            .routes = routes,
            .route_hits = route_hits,
        };

        const written = std.fmt.bufPrint(&self.base_url_buf, "http://127.0.0.1:{d}", .{port}) catch unreachable;
        self.base_url_len = written.len;

        return self;
    }

    /// Returns the base URL (e.g. "http://127.0.0.1:54321").
    pub fn baseUrl(self: *const Self) []const u8 {
        return self.base_url_buf[0..self.base_url_len];
    }

    /// Returns a full URL by appending the path to the base URL.
    /// Caller owns the returned slice.
    pub fn url(self: *Self, path: []const u8) ![]const u8 {
        return std.fmt.allocPrint(self.allocator, "{s}{s}", .{ self.baseUrl(), path });
    }

    /// Creates an httpx Client pointed at this test server.
    pub fn client(self: *const Self) Client {
        return Client.initWithConfig(self.allocator, self.io, .{
            .base_url = self.baseUrl(),
            .keep_alive = false,
        });
    }

    /// Accepts one connection and serves it with a canned response.
    ///
    /// Reads the HTTP request line to determine the method and path,
    /// matches against registered routes, and writes back the response.
    /// Returns an error if no route matches (sends 404 first).
    pub fn handleOne(self: *Self) !void {
        const conn = try self.listener.accept();
        var sock = conn.socket;
        defer sock.close();

        // Read full request (request line + headers + optional body).
        var stack_buf: [8192]u8 = undefined;
        const owned = if (self.max_request_bytes > stack_buf.len) try self.allocator.alloc(u8, self.max_request_bytes) else null;
        defer if (owned) |bytes| self.allocator.free(bytes);
        const buf = owned orelse stack_buf[0..@min(stack_buf.len, self.max_request_bytes)];
        var total: usize = 0;
        while (total < buf.len) {
            const reader = sock.reader();
            const n = reader.read(buf[total..]) catch break;
            if (n == 0) break;
            total += n;

            // Check if we've received the end of headers.
            if (mem.indexOf(u8, buf[0..total], "\r\n\r\n") != null) break;
        }

        if (total == 0) return error.EmptyRequest;

        var req_data = buf[0..total];
        const header_end = mem.indexOf(u8, req_data, "\r\n\r\n") orelse return error.MalformedRequest;

        // Parse request line: "METHOD /path HTTP/1.1\r\n"
        const first_line_end = mem.indexOf(u8, req_data, "\r\n") orelse return error.MalformedRequest;
        const request_line = req_data[0..first_line_end];

        const method_end = mem.indexOf(u8, request_line, " ") orelse return error.MalformedRequest;
        const method_str = request_line[0..method_end];

        const path_start = method_end + 1;
        const path_end = mem.indexOfPos(u8, request_line, path_start, " ") orelse return error.MalformedRequest;
        const target = request_line[path_start..path_end];
        const query_start = mem.indexOfScalar(u8, target, '?');
        const path = if (query_start) |index| target[0..index] else target;
        const query = if (query_start) |index| target[index + 1 ..] else "";

        const method = parseMethod(method_str) orelse return error.UnknownMethod;

        var headers = std.ArrayList(HeaderPair).empty;
        defer headers.deinit(self.allocator);
        var line_it = mem.splitSequence(u8, req_data[first_line_end + 2 .. header_end], "\r\n");
        while (line_it.next()) |line| {
            if (line.len == 0) continue;
            const colon = mem.indexOf(u8, line, ":") orelse continue;
            try headers.append(self.allocator, .{
                .name = mem.trim(u8, line[0..colon], " \t"),
                .value = mem.trim(u8, line[colon + 1 ..], " \t"),
            });
        }
        const body_start = header_end + 4;
        const content_length = contentLength(headers.items);
        if (content_length > buf.len - body_start) return error.RequestTooLarge;
        while (total < body_start + content_length and total < buf.len) {
            const reader = sock.reader();
            const n = reader.read(buf[total..]) catch break;
            if (n == 0) break;
            total += n;
        }
        req_data = buf[0..total];
        const body = if (body_start <= req_data.len) req_data[body_start..] else "";

        // Find matching route.
        var matched: ?*const Route = null;
        for (self.routes, 0..) |*r, route_index| {
            if (r.method == method and mem.eql(u8, r.path, path)) {
                if (r.max_uses) |limit| {
                    if (self.route_hits[route_index] >= limit) continue;
                }
                self.route_hits[route_index] += 1;
                matched = r;
                break;
            }
        }

        if (matched) |route| {
            if (route.assert_request) |assert_request| {
                try assert_request(.{
                    .method = method,
                    .target = target,
                    .path = path,
                    .query = query,
                    .headers = headers.items,
                    .body = body,
                });
            }
            try writeResponse(self.allocator, self.io, &sock, route.respond);
        } else {
            try writeResponse(self.allocator, self.io, &sock, .{ .status = 404, .body = "not found" });
        }
    }

    pub fn routeHitCount(self: *const Self, route_index: usize) usize {
        return self.route_hits[route_index];
    }

    pub fn deinit(self: *Self) void {
        self.listener.deinit();
        self.allocator.free(self.route_hits);
    }

    fn writeResponse(alloc: Allocator, io: Io, sock: *Socket, spec: ResponseSpec) !void {
        if (spec.delay_ns != 0) try io.sleep(.fromNanoseconds(@intCast(spec.delay_ns)), .awake);
        if (spec.disconnect_before_response) return;
        if (spec.wait_for_disconnect_ms) |limit| {
            if (limit == 0) return error.InvalidTimeout;
            try sock.setRecvTimeout(limit);
            var extra: [1]u8 = undefined;
            if (try sock.recv(&extra) != 0) return error.UnexpectedRequestData;
            return;
        }

        // Build headers, then send headers + body in one sendAll call.
        const reason = statusReason(spec.status);
        const ct = spec.content_type orelse "application/json";
        const body = spec.body orelse "";

        var header_buffer = Io.Writer.Allocating.init(alloc);
        defer header_buffer.deinit();
        try header_buffer.writer.print("HTTP/1.1 {d} {s}\r\nContent-Type: {s}\r\n", .{ spec.status, reason, ct });
        if (spec.chunked) {
            try header_buffer.writer.writeAll("Transfer-Encoding: chunked\r\n");
        } else if (!spec.close_delimited) {
            try header_buffer.writer.print("Content-Length: {d}\r\n", .{body.len});
        }
        try header_buffer.writer.writeAll("Connection: close\r\n");
        for (spec.headers) |entry| try header_buffer.writer.print("{s}: {s}\r\n", .{ entry.name, entry.value });
        try header_buffer.writer.writeAll("\r\n");
        const header = header_buffer.written();

        // Concatenate header + body so we can send in one call.
        const transmitted_len = @min(spec.truncate_body_at orelse body.len, body.len);
        const full = try alloc.alloc(u8, header.len + transmitted_len);
        defer alloc.free(full);
        @memcpy(full[0..header.len], header);
        @memcpy(full[header.len..], body[0..transmitted_len]);

        try sock.sendAll(full);
    }

    fn parseMethod(s: []const u8) ?types.Method {
        if (mem.eql(u8, s, "GET")) return .GET;
        if (mem.eql(u8, s, "POST")) return .POST;
        if (mem.eql(u8, s, "PUT")) return .PUT;
        if (mem.eql(u8, s, "DELETE")) return .DELETE;
        if (mem.eql(u8, s, "PATCH")) return .PATCH;
        if (mem.eql(u8, s, "HEAD")) return .HEAD;
        if (mem.eql(u8, s, "OPTIONS")) return .OPTIONS;
        return null;
    }

    fn contentLength(headers: []const HeaderPair) usize {
        for (headers) |entry| {
            if (!std.ascii.eqlIgnoreCase(entry.name, "Content-Length")) continue;
            return std.fmt.parseUnsigned(usize, entry.value, 10) catch 0;
        }
        return 0;
    }

    fn statusReason(code: u16) []const u8 {
        return switch (code) {
            200 => "OK",
            201 => "Created",
            204 => "No Content",
            400 => "Bad Request",
            404 => "Not Found",
            500 => "Internal Server Error",
            else => "OK",
        };
    }
};

test "TestServer serves canned response" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var ts = try TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/hello", .respond = .{ .body = "{\"msg\":\"hi\"}" } },
        .{ .method = .POST, .path = "/echo", .respond = .{ .status = 201, .body = "{\"ok\":true}" } },
    });
    defer ts.deinit();

    try std.testing.expect(ts.port != 0);

    // Verify the base URL is well-formed.
    const base = ts.baseUrl();
    try std.testing.expect(mem.startsWith(u8, base, "http://127.0.0.1:"));
}

test "raw HTTP response parsing" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    // Set up a TCP listener.
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.initWithOptions(listen_addr, io, .{
        .kernel_backlog = 1,
        .reuse_address = true,
    });
    defer listener.deinit();

    const bound_addr = listener.getLocalAddress();
    const port = bound_addr.getPort();

    var group = Io.Group.init;

    // Result slot visible to both fibers.
    var client_body: ?[]const u8 = null;
    var client_ok: bool = false;
    var client_done: bool = false;

    const ClientFiber = struct {
        fn run(a: Allocator, test_io: Io, p: u16, body_out: *?[]const u8, ok_out: *bool, done_out: *bool) Io.Cancelable!void {
            defer done_out.* = true;

            const test_url = std.fmt.allocPrint(a, "http://127.0.0.1:{d}/hello", .{p}) catch return;
            defer a.free(test_url);

            var c = Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer c.deinit();

            var resp = c.get(test_url, .{}) catch return;
            defer resp.deinit();

            ok_out.* = resp.ok();
            // Dupe the body so it survives the response deinit.
            if (resp.body) |b| {
                body_out.* = a.dupe(u8, b) catch null;
            }
        }
    };

    group.concurrent(io, ClientFiber.run, .{ alloc, io, port, &client_body, &client_ok, &client_done }) catch {
        return; // no fiber support
    };

    // Server: accept and respond.
    const conn = try listener.accept();
    var sock = conn.socket;
    defer sock.close();

    // Read request.
    var buf: [4096]u8 = undefined;
    const rdr = sock.reader();
    _ = try rdr.read(&buf);

    // Write response.
    const resp_str = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"msg\":\"hi\"}";
    try sock.sendAll(resp_str);

    // Wait for client fiber.
    group.await(io) catch {};

    defer if (client_body) |b| alloc.free(b);

    try std.testing.expect(client_done);
    try std.testing.expect(client_ok);
    try std.testing.expectEqualStrings("{\"msg\":\"hi\"}", client_body orelse "NO BODY");
}

const TestClientOutcome = struct {
    completed_successfully: std.atomic.Value(bool) = .init(false),

    fn complete(self: *@This()) void {
        self.completed_successfully.store(true, .release);
    }

    fn expectSuccess(self: *@This()) !void {
        try std.testing.expect(self.completed_successfully.load(.acquire));
    }
};

test "TestServer round trip GET" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var ts = try TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/hello", .respond = .{ .body = "{\"msg\":\"hi\"}" } },
    });
    defer ts.deinit();

    var group = Io.Group.init;
    var outcome = TestClientOutcome{};

    const ClientFiber = struct {
        fn run(a: Allocator, test_io: Io, base: []const u8, result: *TestClientOutcome) Io.Cancelable!void {
            var c = Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer c.deinit();

            const test_url = std.fmt.allocPrint(a, "{s}/hello", .{base}) catch return;
            defer a.free(test_url);

            var resp = c.get(test_url, .{}) catch return;
            defer resp.deinit();

            std.testing.expect(resp.ok()) catch return;
            std.testing.expectEqualStrings("{\"msg\":\"hi\"}", resp.body orelse "") catch return;
            result.complete();
        }
    };

    group.concurrent(io, ClientFiber.run, .{ alloc, io, ts.baseUrl(), &outcome }) catch {
        // No fiber support — skip test.
        return;
    };

    // Server: handle one request.
    try ts.handleOne();

    // Wait for client fiber.
    try group.await(io);
    try outcome.expectSuccess();
}

test "TestServer matches path separately from query" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Assert = struct {
        fn request(info: RequestInfo) !void {
            try std.testing.expectEqualStrings("/models", info.path);
            try std.testing.expectEqualStrings("model=owner%2Fmodel&task=read", info.query);
            try std.testing.expectEqualStrings(
                "/models?model=owner%2Fmodel&task=read",
                info.target,
            );
        }
    };
    var ts = try TestServer.start(alloc, io, &.{.{
        .method = .GET,
        .path = "/models",
        .assert_request = Assert.request,
        .respond = .{ .body = "{}" },
    }});
    defer ts.deinit();

    var group = Io.Group.init;
    var outcome = TestClientOutcome{};
    const ClientFiber = struct {
        fn run(a: Allocator, test_io: Io, base: []const u8, result: *TestClientOutcome) Io.Cancelable!void {
            var c = Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer c.deinit();
            const url_value = std.fmt.allocPrint(
                a,
                "{s}/models?model=owner%2Fmodel&task=read",
                .{base},
            ) catch return;
            defer a.free(url_value);
            var response = c.get(url_value, .{}) catch return;
            defer response.deinit();
            std.testing.expect(response.ok()) catch return;
            result.complete();
        }
    };
    group.concurrent(io, ClientFiber.run, .{ alloc, io, ts.baseUrl(), &outcome }) catch return;
    try ts.handleOne();
    try group.await(io);
    try outcome.expectSuccess();
}

test "TestServer round trip POST" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var ts = try TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/embed", .respond = .{ .status = 200, .body = "{\"vectors\":[[1.0,2.0]]}" } },
    });
    defer ts.deinit();

    var group = Io.Group.init;
    var outcome = TestClientOutcome{};

    const ClientFiber = struct {
        fn run(a: Allocator, test_io: Io, base: []const u8, result: *TestClientOutcome) Io.Cancelable!void {
            var c = Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer c.deinit();

            const test_url = std.fmt.allocPrint(a, "{s}/embed", .{base}) catch return;
            defer a.free(test_url);

            var resp = c.post(test_url, .{ .json = "{\"model\":\"test\",\"input\":[\"hello\"]}" }) catch return;
            defer resp.deinit();

            std.testing.expect(resp.ok()) catch return;
            const body = resp.body orelse "";
            std.testing.expect(mem.indexOf(u8, body, "vectors") != null) catch return;
            result.complete();
        }
    };

    group.concurrent(io, ClientFiber.run, .{ alloc, io, ts.baseUrl(), &outcome }) catch {
        return;
    };

    try ts.handleOne();
    try group.await(io);
    try outcome.expectSuccess();
}

test "TestServer 404 for unmatched route" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var ts = try TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/exists", .respond = .{ .body = "yes" } },
    });
    defer ts.deinit();

    var group = Io.Group.init;
    var outcome = TestClientOutcome{};

    const ClientFiber = struct {
        fn run(a: Allocator, test_io: Io, base: []const u8, result: *TestClientOutcome) Io.Cancelable!void {
            var c = Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer c.deinit();

            const test_url = std.fmt.allocPrint(a, "{s}/nope", .{base}) catch return;
            defer a.free(test_url);

            var resp = c.get(test_url, .{}) catch return;
            defer resp.deinit();

            std.testing.expect(!resp.ok()) catch return;
            std.testing.expectEqual(@as(u16, 404), resp.status.code) catch return;
            result.complete();
        }
    };

    group.concurrent(io, ClientFiber.run, .{ alloc, io, ts.baseUrl(), &outcome }) catch {
        return;
    };

    try ts.handleOne();
    try group.await(io);
    try outcome.expectSuccess();
}

/// Exercise an actual provider client through the repository's loopback
/// TLS proxy. Only the first connection permits both the required group
/// and server signature. Every other case must fail before sending HTTP.
pub fn exerciseStrictTlsProxy(proxy: []const u8, routes: []const Route, comptime check: fn (*TestServer, []const u8, []const u8, bool) anyerror!void) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const identity = try std.process.run(alloc, io, .{
        .argv = &.{ proxy, "--generate-test-identity", "identity" },
        .cwd = .{ .dir = tmp.dir },
    });
    defer alloc.free(identity.stdout);
    defer alloc.free(identity.stderr);
    if (identity.term != .exited or identity.term.exited != 0) return error.CertificateGenerationFailed;
    const ca = try tmp.dir.realPathFileAlloc(io, "identity/ca.pem", alloc);
    defer alloc.free(ca);

    const controls = [_]struct { flag: ?[]const u8 = null, classical_auth: bool = false }{
        .{}, .{ .flag = "--classical" }, .{ .flag = "--mlkem768" }, .{ .classical_auth = true },
    };
    for (controls) |control| {
        var server = try TestServer.start(alloc, io, routes);
        defer server.deinit();
        const args = [_][]const u8{
            proxy,
            "--upstream",
            server.baseUrl(),
            "--cert",
            if (control.classical_auth) "identity/classical-cert.pem" else "identity/cert.pem",
            "--key",
            if (control.classical_auth) "identity/classical-key.pem" else "identity/key.pem",
            control.flag orelse "",
        };
        var child = try std.process.spawn(io, .{
            .argv = args[0..if (control.flag == null) args.len - 1 else args.len],
            .cwd = .{ .dir = tmp.dir },
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .ignore,
        });
        defer child.kill(io);
        var buffer: [128]u8 = undefined;
        var reader = child.stdout.?.readerStreaming(io, &buffer);
        const endpoint = (try reader.interface.takeDelimiter('\n')) orelse return error.TestServerExited;
        try std.testing.expect(std.mem.startsWith(u8, endpoint, "https://localhost:"));

        try check(&server, endpoint, ca, control.flag != null or control.classical_auth);
    }
}
