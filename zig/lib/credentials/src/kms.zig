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

//! AWS KMS symmetric wrapping. All routing and key authorization come from
//! the operator's keyring. The persisted envelope supplies only a lookup ID.
const std = @import("std");
const aws = @import("aws.zig");
const sigv4 = @import("sigv4.zig");
const httpx = @import("httpx");
const A = std.mem.Allocator;
const b64 = std.base64.standard;
const max_blob = 6144;

pub const Options = struct {
    endpoint: ?[]const u8 = null,
    ca_file: ?[]const u8 = null,
    tls_key_exchange: httpx.tls.KeyExchangePolicy = .require_hybrid,
};
const Key = struct { region: []const u8, suffix: []const u8 };

fn parseKey(id: []const u8) !Key {
    var parts = std.mem.splitScalar(u8, id, ':');
    if (!std.mem.eql(u8, parts.next().?, "arn")) return error.InvalidKmsKey;
    const partition = parts.next() orelse return error.InvalidKmsKey;
    const suffix: []const u8 = if (std.mem.eql(u8, partition, "aws-cn")) "amazonaws.com.cn" else if (std.mem.eql(u8, partition, "aws") or std.mem.eql(u8, partition, "aws-us-gov")) "amazonaws.com" else return error.InvalidKmsKey;
    if (!std.mem.eql(u8, parts.next() orelse "", "kms")) return error.InvalidKmsKey;
    const region = parts.next() orelse return error.InvalidKmsKey;
    if (region.len == 0 or region.len > 63) return error.InvalidKmsKey;
    for (region) |c| if (!std.ascii.isLower(c) and !std.ascii.isDigit(c) and c != '-') return error.InvalidKmsKey;
    const account = parts.next() orelse return error.InvalidKmsKey;
    if (account.len != 12) return error.InvalidKmsKey;
    for (account) |c| if (!std.ascii.isDigit(c)) return error.InvalidKmsKey;
    const resource = parts.next() orelse return error.InvalidKmsKey;
    if (parts.next() != null or !std.mem.startsWith(u8, resource, "key/") or resource.len <= 4) return error.InvalidKmsKey;
    for (resource[4..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '-') return error.InvalidKmsKey;
    return .{ .region = region, .suffix = suffix };
}

pub fn validate(id: []const u8, options: Options) !void {
    _ = try parseKey(id);
    if (options.ca_file) |path| if (!std.fs.path.isAbsolute(path)) return error.InvalidKmsEndpoint;
    if (options.endpoint) |endpoint| {
        const uri = try std.Uri.parse(endpoint);
        if (!std.mem.eql(u8, uri.scheme, "https") or uri.host == null or uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) return error.InvalidKmsEndpoint;
        if (!uri.path.isEmpty() and !std.mem.eql(u8, uri.path.percent_encoded, "/")) return error.InvalidKmsEndpoint;
        for (endpoint) |c| if (c <= 0x20 or c == 0x7f or c == '%' or c == '\\') return error.InvalidKmsEndpoint;
    }
}

const Operation = enum { encrypt, decrypt };

/// This context hash covers the framed record identity and wrapping key ARN.
/// It avoids putting application key names directly in a CloudTrail event.
fn call(a: A, io: std.Io, options: Options, id: []const u8, context: []const u8, input: []const u8, comptime operation: Operation) ![]u8 {
    if (input.len == 0 or input.len > max_blob) return error.CorruptInput;
    try validate(id, options);
    const key = try parseKey(id);
    const endpoint = if (options.endpoint) |url| try a.dupe(u8, url) else try std.fmt.allocPrint(a, "https://kms.{s}.{s}/", .{ key.region, key.suffix });
    defer a.free(endpoint);
    const uri = try std.Uri.parse(endpoint);
    const host = try std.fmt.allocPrint(a, "{f}", .{uri.fmt(.{ .authority = true, .port = true })});
    defer a.free(host);

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(context, &digest, .{});
    const binding = std.fmt.bytesToHex(digest, .lower);
    const encryption_context = .{ .@"antfly-envelope-v1" = binding[0..] };
    const encoded = try a.alloc(u8, b64.Encoder.calcSize(input.len));
    defer {
        std.crypto.secureZero(u8, encoded);
        a.free(encoded);
    }
    _ = b64.Encoder.encode(encoded, input);
    const body = try std.json.Stringify.valueAlloc(a, if (operation == .encrypt)
        .{ .KeyId = id, .EncryptionAlgorithm = "SYMMETRIC_DEFAULT", .EncryptionContext = encryption_context, .Plaintext = encoded }
    else
        .{ .KeyId = id, .EncryptionAlgorithm = "SYMMETRIC_DEFAULT", .EncryptionContext = encryption_context, .CiphertextBlob = encoded }, .{});
    defer {
        std.crypto.secureZero(u8, body);
        a.free(body);
    }

    const control = aws.RequestContext.init(io, 15000, null);
    var discovery = httpx.Client.init(a, io);
    defer discovery.deinit();
    var credentials = try aws.resolveCredentialsUncached(a, &discovery, key.region, .default, control);
    defer {
        std.crypto.secureZero(u8, @constCast(credentials.secret_access_key));
        if (credentials.session_token) |token| std.crypto.secureZero(u8, @constCast(token));
        credentials.deinit(a);
    }
    const date = try sigv4.formatAmzDateAlloc(a, try aws.unixSecondsFromTimestamp(std.Io.Timestamp.now(io, .real)));
    defer a.free(date);
    const hash = try sigv4.sha256HexAlloc(a, body);
    defer a.free(hash);
    var headers: [7][2][]const u8 = undefined;
    headers[0..5].* = .{
        .{ "content-type", "application/x-amz-json-1.1" },                                                  .{ "host", host },
        .{ "x-amz-content-sha256", hash },                                                                  .{ "x-amz-date", date },
        .{ "x-amz-target", if (operation == .encrypt) "TrentService.Encrypt" else "TrentService.Decrypt" },
    };
    var count: usize = 5;
    if (credentials.session_token) |token| {
        headers[count] = .{ "x-amz-security-token", token };
        count += 1;
    }
    const signature = try sigv4.authorizationValueAlloc(a, credentials, key.region, "kms", "POST", "/", headers[0..count], hash, date, date[0..8]);
    defer a.free(signature);
    headers[count] = .{ "authorization", signature };
    var http = httpx.Client.initWithConfig(a, io, .{
        .tls_ca_file = options.ca_file,
        .tls_key_exchange = options.tls_key_exchange,
        .keep_alive = false,
        .cookies_enabled = false,
        .max_response_size = 16384,
    });
    defer http.deinit();
    var response = try http.request(.POST, endpoint, .{ .headers = headers[0 .. count + 1], .borrowed_body = body, .follow_redirects = false, .max_retries = 0, .timeout_ms = try control.remainingTimeoutMs(io) });
    defer response.deinit();
    const raw = response.body orelse return error.Unavailable;
    defer std.crypto.secureZero(u8, @constCast(raw));
    if (response.status.code != 200) return error.Unavailable;
    const Reply = struct { KeyId: []const u8, EncryptionAlgorithm: []const u8, CiphertextBlob: ?[]const u8 = null, Plaintext: ?[]const u8 = null };
    var parsed = try std.json.parseFromSlice(Reply, a, raw, .{ .allocate = .alloc_if_needed, .ignore_unknown_fields = true });
    defer parsed.deinit();
    defer if (parsed.value.Plaintext) |v| std.crypto.secureZero(u8, @constCast(v));
    if (!std.mem.eql(u8, parsed.value.KeyId, id) or !std.mem.eql(u8, parsed.value.EncryptionAlgorithm, "SYMMETRIC_DEFAULT")) return error.CorruptInput;
    const result = (if (operation == .encrypt) parsed.value.CiphertextBlob else parsed.value.Plaintext) orelse return error.CorruptInput;
    const n = try b64.Decoder.calcSizeForSlice(result);
    if (n == 0 or n > max_blob or (operation == .decrypt and n != 32)) return error.CorruptInput;
    const out = try a.alloc(u8, n);
    errdefer {
        std.crypto.secureZero(u8, out);
        a.free(out);
    }
    try b64.Decoder.decode(out, result);
    return out;
}

pub fn wrap(a: A, io: std.Io, options: Options, id: []const u8, context: []const u8, key: *const [32]u8) ![]u8 {
    return call(a, io, options, id, context, key, .encrypt) catch |err| return providerError(err);
}

pub fn unwrap(a: A, io: std.Io, options: Options, id: []const u8, context: []const u8, blob: []const u8, key: *[32]u8) !void {
    const plain = call(a, io, options, id, context, blob, .decrypt) catch |err| return providerError(err);
    defer {
        std.crypto.secureZero(u8, plain);
        a.free(plain);
    }
    key.* = plain[0..32].*;
}

// Keep service, credential-discovery and transport details on the provider
// side of the native storage ABI. The caller can retry an unavailable key.
fn providerError(err: anyerror) anyerror {
    return switch (err) {
        error.OutOfMemory, error.Canceled, error.CorruptInput => err,
        else => error.Unavailable,
    };
}
