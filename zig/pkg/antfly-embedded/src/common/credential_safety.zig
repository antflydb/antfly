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

/// Returns true for field names that commonly carry credentials. The check is
/// deliberately conservative because callers use it to keep public and
/// durable semantic configuration credential-free.
pub fn fieldNameIsSensitive(field: []const u8) bool {
    if (std.ascii.eqlIgnoreCase(field, "authorization") or
        std.ascii.eqlIgnoreCase(field, "proxy-authorization") or
        std.ascii.eqlIgnoreCase(field, "cookie") or
        std.ascii.eqlIgnoreCase(field, "set-cookie") or
        std.ascii.eqlIgnoreCase(field, "credentials_path") or
        std.ascii.eqlIgnoreCase(field, "private_key") or
        std.ascii.eqlIgnoreCase(field, "secret")) return true;

    var normalized_buffer: [128]u8 = undefined;
    if (field.len > normalized_buffer.len) return true;
    var normalized_len: usize = 0;
    for (field) |byte| {
        if (!std.ascii.isAlphanumeric(byte)) continue;
        normalized_buffer[normalized_len] = std.ascii.toLower(byte);
        normalized_len += 1;
    }
    const normalized = normalized_buffer[0..normalized_len];
    if (normalized.len == 0) return true;
    const exact_sensitive = [_][]const u8{
        "auth", "code", "cookie", "credentials", "key", "password", "secret", "sig", "token", "xauth",
    };
    for (exact_sensitive) |candidate| {
        if (std.mem.eql(u8, normalized, candidate)) return true;
    }
    const sensitive_components = [_][]const u8{
        "apikey", "accesskey", "secretkey", "privatekey", "subscriptionkey", "authtoken", "authkey",
    };
    for (sensitive_components) |component| {
        if (std.mem.indexOf(u8, normalized, component) != null) return true;
    }
    const sensitive_suffixes = [_][]const u8{
        "password", "passwd", "secret", "token", "credential", "signature", "authorization",
    };
    for (sensitive_suffixes) |suffix| {
        if (std.mem.endsWith(u8, normalized, suffix)) return true;
    }
    return false;
}

pub fn containsSecretReference(value: []const u8) bool {
    return std.mem.indexOf(u8, value, "${secret:") != null;
}

/// Provider endpoint slots shared by public redaction and durable validation.
pub fn fieldNameIsEndpoint(field: []const u8) bool {
    return std.ascii.eqlIgnoreCase(field, "url") or
        std.ascii.eqlIgnoreCase(field, "api_url") or
        std.ascii.eqlIgnoreCase(field, "base_url") or
        std.ascii.eqlIgnoreCase(field, "endpoint") or
        std.ascii.eqlIgnoreCase(field, "endpoint_url");
}

/// Detect credentials embedded in URL authority, query, or fragment fields.
/// Query keys are percent-decoded before classification so alternate spelling
/// cannot bypass the durable credential-free configuration boundary.
pub fn urlContainsCredentials(url: []const u8) bool {
    const authority_start = if (std.mem.indexOf(u8, url, "://")) |scheme_end|
        scheme_end + 3
    else if (std.mem.startsWith(u8, url, "//"))
        @as(usize, 2)
    else
        null;
    if (authority_start) |start| {
        var authority_end = url.len;
        for (url[start..], start..) |byte, index| {
            if (byte == '/' or byte == '?' or byte == '#') {
                authority_end = index;
                break;
            }
        }
        const authority = url[start..authority_end];
        if (std.mem.indexOfScalar(u8, authority, '@')) |at| {
            if (!isAzureContainerScheme(url[0..start]) or std.mem.indexOfScalar(u8, authority[0..at], ':') != null) return true;
        }
    }

    const fragment_start = std.mem.indexOfScalar(u8, url, '#');
    if (std.mem.indexOfScalar(u8, url, '?')) |query_marker| {
        if (fragment_start == null or query_marker < fragment_start.?) {
            const query_end = fragment_start orelse url.len;
            if (parameterListContainsCredentials(url[query_marker + 1 .. query_end])) return true;
        }
    }
    if (fragment_start) |marker| {
        return parameterListContainsCredentials(url[marker + 1 ..]);
    }
    return false;
}

/// abfss://container@account.dfs.core.windows.net names a container, not a user.
fn isAzureContainerScheme(prefix: []const u8) bool {
    for ([_][]const u8{ "abfss://", "abfs://", "wasbs://", "wasb://" }) |scheme|
        if (std.ascii.eqlIgnoreCase(prefix, scheme)) return true;
    return false;
}

fn parameterListContainsCredentials(encoded_parameters: []const u8) bool {
    var parameters = std.mem.tokenizeAny(u8, encoded_parameters, "&;");
    while (parameters.next()) |parameter| {
        const key = parameter[0 .. std.mem.indexOfScalar(u8, parameter, '=') orelse parameter.len];
        if (encodedParameterKeyIsSensitive(key)) return true;
    }
    return false;
}

fn encodedParameterKeyIsSensitive(encoded: []const u8) bool {
    var decoded_buffer: [128]u8 = undefined;
    if (encoded.len > decoded_buffer.len) return true;
    var decoded_len: usize = 0;
    var index: usize = 0;
    while (index < encoded.len) {
        if (encoded[index] == '%') {
            if (index + 2 >= encoded.len) return true;
            const high = std.fmt.charToDigit(encoded[index + 1], 16) catch return true;
            const low = std.fmt.charToDigit(encoded[index + 2], 16) catch return true;
            decoded_buffer[decoded_len] = @intCast((high << 4) | low);
            decoded_len += 1;
            index += 3;
            continue;
        }
        decoded_buffer[decoded_len] = if (encoded[index] == '+') ' ' else encoded[index];
        decoded_len += 1;
        index += 1;
    }
    const key = std.mem.trim(u8, decoded_buffer[0..decoded_len], &std.ascii.whitespace);
    // Escaped separators remain part of one literal name, not another
    // credential parameter (for example note%26token=example).
    if (std.mem.indexOfAny(u8, key, "&;=") != null) return false;
    return fieldNameIsSensitive(key);
}

/// Scrub a request-owned provider configuration before public inspection.
/// Generated deciders wrap providers under generator; fallback configurations
/// can add further arrays/objects. Traverse all of them without recursion.
/// Callers clone first so durable execution credentials remain untouched.
pub fn redactPublicProviderConfig(a: std.mem.Allocator, root: *std.json.Value) !void {
    var pending: std.ArrayList(*std.json.Value) = .empty;
    defer pending.deinit(a);
    try pending.append(a, root);
    while (pending.pop()) |value| switch (value.*) {
        .object => |*object| {
            var index: usize = 0;
            while (index < object.count()) {
                const field = object.keys()[index];
                const entry = object.values()[index];
                if (fieldNameIsSensitive(field) or (entry == .string and
                    (containsSecretReference(entry.string) or (fieldNameIsEndpoint(field) and urlContainsCredentials(entry.string)))))
                {
                    _ = object.swapRemove(field);
                } else index += 1;
            }
            // Queue children only after removals: map compaction moves values.
            for (object.values()) |*child| try pending.append(a, child);
        },
        .array => |*array| for (array.items) |*child| try pending.append(a, child),
        else => {},
    };
}

test "credential URL detection covers authority query fragment and secret references" {
    try std.testing.expect(urlContainsCredentials("https://alice:password@example.com/v1"));
    try std.testing.expect(urlContainsCredentials("https://example.com/v1?api_key=secret"));
    try std.testing.expect(urlContainsCredentials("https://example.com/v1?access%5Fkey%5Fid=secret"));
    try std.testing.expect(urlContainsCredentials("https://example.com/v1#access_token=secret"));
    try std.testing.expect(!urlContainsCredentials("https://example.com/v1?timeout=10#section"));
    try std.testing.expect(!urlContainsCredentials("abfss://lake@account.dfs.core.windows.net/events"));
    try std.testing.expect(urlContainsCredentials("abfss://lake:password@account.dfs.core.windows.net/events"));
    try std.testing.expect(urlContainsCredentials("abfss://lake@account.dfs.core.windows.net/events?sig=secret"));
    try std.testing.expect(containsSecretReference("${secret:inference_url}"));
}

test "URL credential aliases preserve encoded parameter boundaries" {
    for ([_][]const u8{
        "https://example.com?api_key=secret",
        "https://example.com?%61pi_key=secret",
        "https://example.com?bearer_token=secret",
        "https://example.com?api-token=secret",
        "https://example.com#capability_token=secret",
        "https://example.com?note=example;api_key=secret",
    }) |url| try std.testing.expect(urlContainsCredentials(url));
    for ([_][]const u8{
        "https://example.com?note=literal%26token%3Dexample",
        "https://example.com?note%26token=literal",
        "https://example.com?note%3Dtoken=literal",
    }) |url| try std.testing.expect(!urlContainsCredentials(url));
}
