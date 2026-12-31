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
const httpx = @import("httpx");
const S = []const u8;
fn eq(a: S, b: S) bool {
    return std.mem.eql(u8, a, b);
}
pub const usage =
    \\antfly generators|deciders list
    \\antfly generators|deciders create|set NAME --provider PROVIDER --model MODEL [--api-key-ref KEY]
    \\antfly generators|deciders delete NAME
    \\antfly sources configure [--decider NAME] [--generator NAME] [--threshold N] [--allow-live-inference true|false]
    \\antfly sources settings
    \\antfly secrets set KEY < key-file
    \\Use --profile NAME or ANTFLY_SOURCES_URL and ANTFLY_SOURCES_TOKEN.
    \\
;
pub fn handles(cmd: S) bool {
    return eq(cmd, "generators") or eq(cmd, "deciders") or eq(cmd, "sources") or eq(cmd, "secrets");
}
const Change = struct {
    action: S = "",
    name: ?S = null,
    provider: ?S = null,
    model: ?S = null,
    api_key_ref: ?S = null,
    decider: ?S = null,
    generator: ?S = null,
    threshold: ?f64 = null,
    allow_live_inference: ?bool = null,
    value: ?S = null,
};
const Service = struct { url: S, token: S };
fn service(a: std.mem.Allocator, io: std.Io, env: *const std.process.Environ.Map, profile: ?S) !Service {
    if (profile == null) if (env.get("ANTFLY_SOURCES_URL")) |raw| return .{ .url = std.mem.trimEnd(u8, raw, "/"), .token = env.get("ANTFLY_SOURCES_TOKEN") orelse return error.MissingSourceServiceCredential };
    const home = env.get("HOME") orelse return error.MissingHome;
    const root = try std.fs.path.join(a, &.{ home, ".config", "antfly" });
    const name = profile orelse env.get("ANTFLY_PROFILE") orelse std.mem.trim(u8, try std.Io.Dir.cwd().readFileAlloc(io, try std.fs.path.join(a, &.{ root, "current" }), a, .limited(256)), " \r\n\t");
    if (name.len == 0 or name.len > 128 or name[0] == '.') return error.InvalidProfile;
    for (name) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '-' and ch != '_' and ch != '.') return error.InvalidProfile;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, try std.fmt.allocPrint(a, "{s}/profiles/{s}.json", .{ root, name }), a, .limited(65536));
    const p = try record_reader.parseFromSliceLeaky(struct { sources_url: S, sources_credential_command: []const S }, a, raw, .{ .ignore_unknown_fields = true });
    if (p.sources_credential_command.len == 0 or p.sources_credential_command.len > 64) return error.InvalidCredentialCommand;
    const r = try std.process.run(a, io, .{ .argv = p.sources_credential_command, .stdout_limit = .limited(65536), .stderr_limit = .limited(4096), .timeout = .{ .duration = .{ .raw = .fromMilliseconds(60000), .clock = .awake } } });
    if (!r.term.success()) return error.AuthenticationRequired;
    const auth = try record_reader.parseFromSliceLeaky(struct { token: S, url: ?S = null }, a, r.stdout, .{ .ignore_unknown_fields = true });
    const url = std.mem.trimEnd(u8, p.sources_url, "/");
    if (auth.url) |u| if (!eq(url, std.mem.trimEnd(u8, u, "/"))) return error.CredentialEndpointChanged;
    return .{ .url = url, .token = auth.token };
}
pub fn run(init: std.process.Init, io: std.Io, cmd: S, args: *std.process.Args.Iterator) !void {
    var arena = std.heap.ArenaAllocator.init(init.gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const op = args.next() orelse return error.InvalidArguments;
    var c: Change = .{};
    var profile: ?S = null;
    if (eq(cmd, "secrets")) {
        if (!eq(op, "set")) return error.InvalidArguments;
        c.action = "set_secret";
        c.name = args.next() orelse return error.InvalidArguments;
    } else if (eq(cmd, "sources")) {
        if (eq(op, "configure")) c.action = "configure" else if (!eq(op, "settings")) return error.InvalidArguments;
    } else if (!eq(op, "list")) {
        if (!eq(op, "create") and !eq(op, "set") and !eq(op, "delete")) return error.InvalidArguments;
        c.action = try std.fmt.allocPrint(a, "{s}_{s}", .{ op, cmd[0 .. cmd.len - 1] });
        c.name = args.next() orelse return error.InvalidArguments;
    }
    while (args.next()) |key| {
        const v = args.next() orelse return error.InvalidArguments;
        if (eq(key, "--profile")) {
            profile = v;
            continue;
        }
        if (eq(c.action, "configure")) {
            if (eq(key, "--decider")) c.decider = v else if (eq(key, "--generator")) c.generator = v else if (eq(key, "--threshold")) c.threshold = try std.fmt.parseFloat(f64, v) else if (eq(key, "--allow-live-inference")) c.allow_live_inference = if (eq(v, "true")) true else if (eq(v, "false")) false else return error.InvalidArguments else return error.InvalidArguments;
        } else if (eq(op, "create") or (eq(op, "set") and !eq(cmd, "secrets"))) {
            if (eq(key, "--model")) c.model = v else if (eq(key, "--provider")) c.provider = v else if (eq(key, "--api-key-ref")) c.api_key_ref = v else return error.InvalidArguments;
        } else return error.InvalidArguments;
    }
    const s = try service(a, io, init.environ_map, profile);
    const uri = try std.Uri.parse(s.url);
    if (uri.host == null or uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) return error.InvalidEndpoint;
    const host = uri.host.?.percent_encoded;
    if (!eq(uri.scheme, "https") and !(eq(uri.scheme, "http") and (eq(host, "localhost") or eq(host, "127.0.0.1") or eq(host, "[::1]")))) return error.InvalidEndpoint;
    if (s.token.len == 0 or std.mem.indexOfAny(u8, s.token, "\r\n") != null) return error.InvalidCredential;
    var buffer: [16386]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    if (eq(c.action, "set_secret")) {
        if (try std.Io.File.stdin().isTty(io)) return error.SecretRequiresStdinPipe;
        var reader = std.Io.File.stdin().readerStreaming(io, &buffer);
        c.value = std.mem.trimEnd(u8, try reader.interface.takeDelimiter('\n') orelse return error.MissingSecret, "\r");
    }
    const url = try std.mem.concat(a, u8, &.{ s.url, "/inference" });
    const headers = [_][2]S{ .{ "Authorization", try std.fmt.allocPrint(a, "Bearer {s}", .{s.token}) }, .{ "Content-Type", "application/json" } };
    var http = httpx.Client.init(init.gpa, io);
    defer http.deinit();
    var result = if (c.action.len == 0) try http.get(url, .{ .headers = &headers, .timeout_ms = 30000, .max_response_size = 262144, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false }) else try http.post(url, .{ .headers = &headers, .borrowed_body = try std.json.Stringify.valueAlloc(a, c, .{ .emit_null_optional_fields = false }), .timeout_ms = 30000, .max_response_size = 262144, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false });
    defer result.deinit();
    if (!result.ok()) {
        std.debug.print("Source service returned HTTP {d}\n", .{result.status.code});
        return error.SourceServiceUnavailable;
    }
    if (c.value != null) return;
    try std.Io.File.stdout().writeStreamingAll(io, result.body orelse return error.InvalidSourceResponse);
}
