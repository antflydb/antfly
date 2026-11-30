// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");

/// A deployment administrator attests both HTTPS bases serve the same models,
/// tenant scope and authorization audience. Preserve the entire request suffix.
pub const EquivalentRoute = struct {
    logical: []const u8,
    transport: []const u8,

    pub fn init(logical: []const u8, transport: []const u8) !EquivalentRoute {
        try validateBase(logical);
        try validateBase(transport);
        if (!std.mem.eql(u8, logical, transport) and (within(logical, transport) or within(transport, logical)))
            return error.InvalidEquivalentRoute;
        return .{ .logical = logical, .transport = transport };
    }

    fn validateBase(base: []const u8) !void {
        const prefix = "https://";
        if (!std.mem.startsWith(u8, base, prefix)) return error.InvalidEquivalentRoute;
        const path = std.mem.indexOfScalarPos(u8, base, prefix.len, '/') orelse return error.InvalidEquivalentRoute;
        const authority = base[prefix.len..path];
        var fields = std.mem.splitScalar(u8, authority, ':');
        const host = fields.first();
        if (fields.next()) |port| {
            if (port.len == 0 or fields.next() != null) return error.InvalidEquivalentRoute;
            for (port) |c| if (!std.ascii.isDigit(c)) return error.InvalidEquivalentRoute;
            const n = std.fmt.parseInt(u16, port, 10) catch return error.InvalidEquivalentRoute;
            if (n == 0) return error.InvalidEquivalentRoute;
        }
        if (host.len == 0 or host.len > 253 or base[base.len - 1] == '/') return error.InvalidEquivalentRoute;
        var labels = std.mem.splitScalar(u8, if (host[host.len - 1] == '.') host[0 .. host.len - 1] else host, '.');
        while (labels.next()) |label| {
            if (label.len == 0 or label.len > 63 or label[0] == '-' or label[label.len - 1] == '-') return error.InvalidEquivalentRoute;
            for (label) |c| if (!std.ascii.isAlphanumeric(c) and c != '-') return error.InvalidEquivalentRoute;
        }
        try validatePath(base[path..]);
    }

    fn validatePath(path: []const u8) !void {
        var parts = std.mem.splitScalar(u8, path, '/');
        while (parts.next()) |part| {
            if (std.mem.eql(u8, part, "..") or std.mem.eql(u8, part, ".")) return error.InvalidEquivalentRoute;
            for (part) |c| if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "-_.~:@", c) == null) return error.InvalidEquivalentRoute;
        }
        if (std.mem.indexOf(u8, path, "//") != null) return error.InvalidEquivalentRoute;
    }

    fn within(base: []const u8, url: []const u8) bool {
        if (!std.mem.startsWith(u8, url, base)) return false;
        const suffix = url[base.len..];
        return suffix.len == 0 or suffix[0] == '/' or suffix[0] == '?' or suffix[0] == '#';
    }

    pub fn covers(self: EquivalentRoute, url: []const u8) bool {
        return within(self.logical, url) or within(self.transport, url);
    }

    pub const Target = struct {
        url: []const u8,
        owned: ?[]u8 = null,
    };

    /// Adapters may already have selected the transport for credential lookup.
    /// Both entry points require the same per-request transport policy.
    pub fn resolve(self: EquivalentRoute, alloc: std.mem.Allocator, url: []const u8) !?Target {
        const logical = within(self.logical, url);
        if (!logical and !within(self.transport, url)) return null;
        const suffix = url[if (logical) self.logical.len else self.transport.len..];
        if (std.mem.indexOfScalar(u8, suffix, '#') != null) return error.InvalidEquivalentRoute;
        const query = std.mem.indexOfScalar(u8, suffix, '?') orelse suffix.len;
        try validatePath(suffix[0..query]);
        for (suffix[query..]) |c| if (c <= ' ' or c == 0x7f) return error.InvalidEquivalentRoute;
        if (!logical) return .{ .url = url };
        const mapped = try std.mem.concat(alloc, u8, &.{ self.transport, suffix });
        return .{ .url = mapped, .owned = mapped };
    }
};

test "equivalent ingress preserves operations and queries within the logical API" {
    const a = std.testing.allocator;
    const route = try EquivalentRoute.init("https://public.example/ai/v1", "https://private.example/ai/v1");
    inline for (.{ "/read", "/embed", "/generate", "/extract", "/models?model=x%2Fy" }) |suffix| {
        const physical = (try route.resolve(a, "https://public.example/ai/v1" ++ suffix)).?;
        defer a.free(physical.owned.?);
        try std.testing.expectEqualStrings("https://private.example/ai/v1" ++ suffix, physical.url);
    }
    inline for (.{ "https://public.example/ai/v10/embed", "https://other.example/ai/v1/read" }) |url|
        try std.testing.expect((try route.resolve(a, url)) == null);
    inline for (.{ "/../admin", "/%2e%2e/admin", "//admin", "/read#fragment", "#fragment" }) |suffix|
        try std.testing.expectError(error.InvalidEquivalentRoute, route.resolve(a, "https://public.example/ai/v1" ++ suffix));
    inline for (.{ "http://b/api", "https://a@b/api", "https://a/api?secret=x", "https://a/", "https://a..b/api", "https://-a/api" }) |base|
        try std.testing.expectError(error.InvalidEquivalentRoute, EquivalentRoute.init(base, route.transport));
}
