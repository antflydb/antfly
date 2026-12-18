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
const A = std.mem.Allocator;
pub const Profile = struct {
    sources_url: ?[]const u8 = null,
    sources_credential_command: []const []const u8 = &.{},

    require_publication_proofs: bool = false,
    url: []const u8,
    credential_command: []const []const u8 = &.{},
};

fn apiUrl(a: A, raw: []const u8) ![]const u8 {
    const url = std.mem.trimEnd(u8, raw, "/");
    try @import("providers.zig").validateCustom(url);
    return if (std.mem.endsWith(u8, url, "/db/v1")) url else try std.mem.concat(a, u8, &.{ url, "/db/v1" });
}

fn profilePath(a: A, home: []const u8, name: []const u8) ![]const u8 {
    if (name.len == 0 or name.len > 128 or name[0] == '.') return error.InvalidProfileName;
    for (name) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.') return error.InvalidProfileName;
    return std.fmt.allocPrint(a, "{s}/.config/antfly/profiles/{s}.json", .{ home, name });
}

pub fn resolve(a: A, options_allocator: A, io: std.Io, env: *const std.process.Environ.Map, options: *@import("options.zig").Options) !Profile {
    const home = env.get("HOME");
    var name = options.source_profile;
    const raw = options.source_endpoint orelse env.get("ANTFLY_URL");
    if (name == null and raw == null and env.get("ANTFLY_SOURCES_URL") == null) {
        name = env.get("ANTFLY_PROFILE");
        if (name == null) if (home) |h| {
            const path = try std.fs.path.join(a, &.{ h, ".config", "antfly", "current" });
            const active = std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(256)) catch |err| switch (err) {
                error.FileNotFound => null,
                else => return err,
            };
            if (active) |n| name = std.mem.trim(u8, n, " \r\n\t");
        };
    }
    var selected: ?Profile = null;
    if (name) |n| {
        const path = try profilePath(a, home orelse return error.MissingHome, n);
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(65536));
        var profile = try std.json.parseFromSliceLeaky(Profile, a, bytes, .{});
        profile.url = try apiUrl(a, profile.url);
        if (profile.credential_command.len > 64) return error.InvalidCredentialCommand;
        selected = profile;
    }
    var endpoint = if (selected) |profile| profile.url else raw;
    if (home) |h| {
        const path = try std.fs.path.join(a, &.{ h, ".config", "antfly", "sources", "sources.json" });
        const data = std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1024 * 1024)) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        if (data) |bytes| {
            const local = try std.json.parseFromSliceLeaky(struct { endpoint: []const u8, principals: []const []const u8 = &.{} }, a, bytes, .{ .ignore_unknown_fields = true });
            if (endpoint == null) endpoint = local.endpoint;
            if (std.mem.eql(u8, try apiUrl(a, endpoint.?), local.endpoint)) try options.source_principals.appendSlice(options_allocator, local.principals);
        }
    }
    if (selected) |profile| return profile;
    const url = try apiUrl(a, endpoint orelse "http://localhost:8080/db/v1");
    if (options.source_endpoint == null or (env.get("ANTFLY_URL") != null and std.mem.eql(u8, url, try apiUrl(a, env.get("ANTFLY_URL").?)))) {
        if (env.get("ANTFLY_TOKEN")) |token| options.table_token = token;
    }
    return .{ .url = url, .sources_url = if (options.source_endpoint == null) env.get("ANTFLY_SOURCES_URL") else null };
}

const Context = struct { url: []const u8, token: []const u8 };
pub const Session = struct {
    arena: std.heap.ArenaAllocator,
    io: std.Io,
    profile: Profile,
    service: bool = false,
    context: Context,
    subject: ?[]const u8 = null,
    source_proofs: std.StringHashMapUnmanaged([]const u8) = .empty,
    source_publications: std.StringHashMapUnmanaged([]const u8) = .empty,
    mutex: std.Io.Mutex = .init,
    pub fn init(a: A, io: std.Io, profile: Profile, token_value: ?[]const u8) !Session {
        return initFor(a, io, profile, token_value, false);
    }
    pub fn initService(a: A, io: std.Io, url: []const u8, command: []const []const u8, token_value: ?[]const u8) !Session {
        return initFor(a, io, .{ .url = url, .credential_command = command }, token_value, true);
    }
    fn initFor(a: A, io: std.Io, profile: Profile, token_value: ?[]const u8, service: bool) !Session {
        var self: Session = .{ .arena = .init(a), .io = io, .profile = profile, .context = undefined, .service = service };
        errdefer self.arena.deinit();
        self.context = if (profile.credential_command.len > 0) try self.loadContext() else .{ .url = profile.url, .token = token_value orelse "" };
        return self;
    }
    pub fn jsonStringify(self: *const Session, writer: anytype) !void {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(self.context.token, &digest, .{});
        try writer.write(.{ .endpoint = self.context.url, .credential_scope = digest });
    }
    pub fn deinit(self: *Session) void {
        self.arena.deinit();
    }
    fn loadContext(self: *Session) !Context {
        var scratch = std.heap.ArenaAllocator.init(self.arena.child_allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        const result = try std.process.run(a, self.io, .{
            .argv = self.profile.credential_command,
            .stdout_limit = .limited(1024 * 1024),
            .stderr_limit = .limited(4096),
            .timeout = .{ .duration = .{ .raw = .fromMilliseconds(60000), .clock = .awake } },
        });
        if (!result.term.success()) return error.AuthenticationRequired;
        const result_context = try std.json.parseFromSliceLeaky(struct { url: ?[]const u8 = null, token: []const u8 }, a, result.stdout, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (result_context.url) |url| if (!std.mem.eql(u8, if (self.service) std.mem.trimEnd(u8, url, "/") else try apiUrl(a, url), self.profile.url)) return error.CredentialEndpointChanged;
        if (result_context.token.len == 0 or std.mem.indexOfAny(u8, result_context.token, "\r\n") != null) return error.InvalidCredential;
        return .{ .url = self.profile.url, .token = try self.arena.allocator().dupe(u8, result_context.token) };
    }
    pub fn fenced(self: *const Session) bool {
        return self.subject != null;
    }
    pub fn token(self: *Session) []const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.context.token;
    }
    pub fn refresh(self: *Session, rejected: []const u8) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        // Coalesce concurrent refreshes. Retain earlier token buffers until all
        // workers finish; callers may still hold immutable header slices.
        if (!std.mem.eql(u8, rejected, self.context.token)) return;
        if (self.profile.credential_command.len == 0) return error.AuthenticationRequired;
        const updated = try self.loadContext();
        if (!std.mem.eql(u8, updated.url, self.context.url)) return error.ConnectionContextChanged;
        self.context = updated;
    }
    pub fn checkSubject(self: *Session, subject: ?[]const u8) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        try self.checkSubjectLocked(subject);
    }
    fn checkSubjectLocked(self: *Session, subject: ?[]const u8) !void {
        const actual = subject orelse return error.InvalidIdentity;
        if (actual.len == 0 or actual.len > 512) return error.InvalidIdentity;
        if (self.subject) |expected| {
            if (!std.mem.eql(u8, expected, actual)) return error.IdentityChanged;
        } else self.subject = try self.arena.allocator().dupe(u8, actual);
    }
    pub fn sourceProof(self: *Session, id: []const u8) ?[]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.source_proofs.get(id);
    }
    pub fn sourcePublication(self: *Session, id: []const u8) ?[]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.source_publications.get(id);
    }
    pub fn checkSource(self: *Session, id: []const u8, subject: ?[]const u8, proof: ?[]const u8, publication: ?[]const u8) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        if (!self.fenced()) return;
        try self.checkSubjectLocked(subject);
        const actual = proof orelse return error.InvalidSourcePolicy;
        if (actual.len == 0 or actual.len > 128) return error.InvalidSourcePolicy;
        for (actual) |char| if (!std.ascii.isAlphanumeric(char) and char != '_' and char != '-') return error.InvalidSourcePolicy;
        const fence = publication orelse return error.InvalidSourcePublication;
        if (fence.len == 0 or fence.len > 128) return error.InvalidSourcePublication;
        for (fence) |char| if (!std.ascii.isAlphanumeric(char) and char != '_' and char != '-') return error.InvalidSourcePublication;
        if (self.source_publications.get(id)) |expected| {
            if (!std.mem.eql(u8, expected, fence)) return error.SourcePublicationChanged;
        }
        if (self.source_proofs.get(id)) |expected| {
            if (!std.mem.eql(u8, expected, actual)) return error.SourceAccessChanged;
        } else {
            if (self.source_proofs.count() >= 1000) return error.DiscoveryBudgetExceeded;
            const a = self.arena.allocator();
            try self.source_proofs.put(a, try a.dupe(u8, id), try a.dupe(u8, actual));
            try self.source_publications.put(a, try a.dupe(u8, id), try a.dupe(u8, fence));
        }
    }
};
