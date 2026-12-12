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

//! SigV4 header signing for AWS requests with an empty query string.
const std = @import("std");
const aws = @import("aws.zig");
const HeaderPair = [2][]const u8;

pub fn authorizationValueAlloc(alloc: std.mem.Allocator, creds: aws.Credentials, region: []const u8, service: []const u8, method: []const u8, path: []const u8, headers: []const HeaderPair, payload_hash: []const u8, amz_date: []const u8, scope_date: []const u8) ![]u8 {
    var canonical_headers = try canonicalHeadersAlloc(alloc, headers);
    defer canonical_headers.deinit(alloc);
    const canonical_path = try canonicalUriPathAlloc(alloc, path);
    defer alloc.free(canonical_path);
    const canonical_request = try std.fmt.allocPrint(alloc, "{s}\n{s}\n\n{s}\n{s}\n{s}", .{ method, canonical_path, canonical_headers.header_block, canonical_headers.signed_headers, payload_hash });
    defer {
        std.crypto.secureZero(u8, canonical_request);
        alloc.free(canonical_request);
    }
    const canonical_hash = try sha256HexAlloc(alloc, canonical_request);
    defer alloc.free(canonical_hash);
    const scope = try std.fmt.allocPrint(alloc, "{s}/{s}/{s}/aws4_request", .{ scope_date, region, service });
    defer alloc.free(scope);
    const string_to_sign = try std.fmt.allocPrint(alloc, "AWS4-HMAC-SHA256\n{s}\n{s}\n{s}", .{ amz_date, scope, canonical_hash });
    defer alloc.free(string_to_sign);
    const signature = try sign(alloc, creds.secret_access_key, scope_date, region, service, string_to_sign);
    return try std.fmt.allocPrint(alloc, "AWS4-HMAC-SHA256 Credential={s}/{s}, SignedHeaders={s}, Signature={s}", .{ creds.access_key_id, scope, canonical_headers.signed_headers, &signature });
}

pub fn canonicalUriPathAlloc(alloc: std.mem.Allocator, encoded_path: []const u8) ![]u8 {
    return try aws.percentEncodePathSegmentAlloc(alloc, encoded_path);
}

const CanonicalHeaders = struct {
    header_block: []u8,
    signed_headers: []u8,
    pub fn deinit(self: *CanonicalHeaders, alloc: std.mem.Allocator) void {
        std.crypto.secureZero(u8, self.header_block);
        alloc.free(self.header_block);
        alloc.free(self.signed_headers);
        self.* = undefined;
    }
};

fn canonicalHeadersAlloc(alloc: std.mem.Allocator, headers: []const HeaderPair) !CanonicalHeaders {
    const sorted = try alloc.dupe(HeaderPair, headers);
    defer alloc.free(sorted);
    std.mem.sort(HeaderPair, sorted, {}, struct {
        fn lessThan(_: void, a: HeaderPair, b: HeaderPair) bool {
            return std.mem.lessThan(u8, a[0], b[0]);
        }
    }.lessThan);
    var block = std.ArrayListUnmanaged(u8).empty;
    errdefer block.deinit(alloc);
    var names = std.ArrayListUnmanaged(u8).empty;
    errdefer names.deinit(alloc);
    for (sorted, 0..) |pair, i| {
        try block.appendSlice(alloc, pair[0]);
        try block.append(alloc, ':');
        try block.appendSlice(alloc, std.mem.trim(u8, pair[1], " \t\r\n"));
        try block.append(alloc, '\n');
        if (i > 0) try names.append(alloc, ';');
        try names.appendSlice(alloc, pair[0]);
    }
    const signed = try names.toOwnedSlice(alloc);
    errdefer alloc.free(signed);
    return .{ .header_block = try block.toOwnedSlice(alloc), .signed_headers = signed };
}

pub fn formatAmzDateAlloc(alloc: std.mem.Allocator, unix_seconds: u64) ![]u8 {
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = unix_seconds };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch_seconds.getDaySeconds();
    return try std.fmt.allocPrint(alloc, "{d:0>4}{d:0>2}{d:0>2}T{d:0>2}{d:0>2}{d:0>2}Z", .{
        year_day.year,
        @backingInt(month_day.month),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
    });
}

pub fn formatScopeDateAlloc(alloc: std.mem.Allocator, unix_seconds: u64) ![]u8 {
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = unix_seconds };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    return try std.fmt.allocPrint(alloc, "{d:0>4}{d:0>2}{d:0>2}", .{ year_day.year, @backingInt(month_day.month), month_day.day_index + 1 });
}

fn sign(alloc: std.mem.Allocator, secret: []const u8, date: []const u8, region: []const u8, service: []const u8, message: []const u8) ![64]u8 {
    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const initial = try std.fmt.allocPrint(alloc, "AWS4{s}", .{secret});
    defer {
        std.crypto.secureZero(u8, initial);
        alloc.free(initial);
    }
    var keys: [4][Hmac.mac_length]u8 = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&keys));
    Hmac.create(&keys[0], date, initial);
    Hmac.create(&keys[1], region, &keys[0]);
    Hmac.create(&keys[2], service, &keys[1]);
    Hmac.create(&keys[3], "aws4_request", &keys[2]);
    var mac: [Hmac.mac_length]u8 = undefined;
    Hmac.create(&mac, message, &keys[3]);
    return std.fmt.bytesToHex(mac, .lower);
}

pub fn sha256HexAlloc(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(body, &digest, .{});
    return alloc.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
}
