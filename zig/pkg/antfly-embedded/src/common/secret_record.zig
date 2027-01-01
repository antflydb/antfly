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

//! AFSE envelope-encrypted records. Persistence, authorization, and trusted
//! current-revision selection belong to the backend, not this codec.
const std = @import("std");
const contract = @import("secret_contract.zig");
const callback = @import("../runtime_callback_abi.zig");
const Legacy = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;

// AFSE reserves the same nonce field and tag width for both record
// versions. AES-GCM authenticates the whole header, including the suffix.
const wire_nonce_bytes = 24;
comptime {
    std.debug.assert(Aes.key_length == Legacy.key_length);
    std.debug.assert(Aes.tag_length == Legacy.tag_length);
    std.debug.assert(wire_nonce_bytes == Legacy.nonce_length and Aes.nonce_length <= wire_nonce_bytes);
}

pub const Identity = contract.Identity;
pub const SecretBytes = contract.SecretBytes;
pub const DataKey = [Aes.key_length]u8;
pub const version: u16 = 1;
pub const algorithm: u16 = 1; // XChaCha20-Poly1305
const aes_version: u16 = 2;
const aes_algorithm: u16 = 2;
pub const max_wrapped_key_bytes = 64 * 1024;
pub const header_bytes = 54;
pub const max_record_bytes = header_bytes + 3 * contract.max_identity_bytes + max_wrapped_key_bytes + contract.max_value_bytes + Aes.tag_length;
const magic = "AFSE";

pub const Cipher = enum {
    xchacha20_poly1305,
    aes256_gcm,

    pub fn name(self: Cipher) []const u8 {
        return switch (self) {
            .aes256_gcm => "aes256-gcm",
            .xchacha20_poly1305 => "xchacha20-poly1305",
        };
    }
};

pub const WrappedKey = struct {
    /// Stable, concrete wrapping key identifier, not an alias whose target can change.
    key_id: []u8,
    bytes: []u8,
    /// Cipher to use for new payloads protected by this one-time data key.
    cipher: Cipher = .aes256_gcm,

    pub fn deinit(self: *WrappedKey, alloc: std.mem.Allocator) void {
        alloc.free(self.key_id);
        alloc.free(self.bytes);
        self.* = undefined;
    }
};

/// The host owns this provider and its key material. Never resolve its bootstrap
/// credentials through the native store it unlocks. Callbacks may perform I/O;
/// they must never execute inside deterministic Raft apply.
pub const KeyProvider = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    /// A table-scoped provider authenticates a second AFSE envelope in
    /// wrapped_key. Its outer ID identifies the table.
    wrapping: Wrapping = .direct,
    pub const Wrapping = enum { direct, scoped };
    const Boundary = callback.Boundary(VTable);
    pub const VTable = struct {
        wrap: *const fn (*anyopaque, std.mem.Allocator, Identity, *const DataKey) anyerror!WrappedKey,
        unwrap: *const fn (*anyopaque, Identity, []const u8, []const u8, *DataKey) anyerror!void,
    };

    fn wrap(self: KeyProvider, alloc: std.mem.Allocator, identity: Identity, key: *const DataKey) !WrappedKey {
        return Boundary.call("wrap", self.dispatch, self.vtable.wrap, .{ self.ptr, alloc, identity, key });
    }

    fn unwrap(self: KeyProvider, identity: Identity, key_id: []const u8, wrapped: []const u8, key: *DataKey) !void {
        return Boundary.call("unwrap", self.dispatch, self.vtable.unwrap, .{ self.ptr, identity, key_id, wrapped, key });
    }
};

/// Borrowed, UNAUTHENTICATED view. Decode validates framing only. Never use
/// these fields for authorization or to choose the expected current identity.
pub const View = struct {
    cipher: Cipher,
    identity: Identity,
    key_id: []const u8,
    wrapped_key: []const u8,
    nonce: [wire_nonce_bytes]u8,
    ciphertext: []const u8,
    tag: [Aes.tag_length]u8,
    associated_data: []const u8,
};

/// Generates both the data key and nonce with fallible OS-backed entropy.
/// Returns ciphertext only; no production API accepts caller-supplied nonces.
pub fn seal(alloc: std.mem.Allocator, io: std.Io, provider: KeyProvider, identity: Identity, plaintext: []const u8) ![]u8 {
    try identity.validate();
    if (plaintext.len > contract.max_value_bytes) return error.InvalidArgument;
    var key: DataKey = undefined;
    defer std.crypto.secureZero(u8, &key);
    try io.randomSecure(&key);
    var nonce: [wire_nonce_bytes]u8 = undefined;
    try io.randomSecure(&nonce);
    var wrapped = try provider.wrap(alloc, identity, &key);
    defer wrapped.deinit(alloc);
    try contract.validateName(wrapped.key_id);
    if (wrapped.bytes.len == 0 or wrapped.bytes.len > max_wrapped_key_bytes) return error.InvalidArgument;
    return encode(alloc, identity, plaintext, wrapped, nonce, &key);
}

fn encode(alloc: std.mem.Allocator, identity: Identity, plaintext: []const u8, wrapped: WrappedKey, nonce: [wire_nonce_bytes]u8, key: *const DataKey) ![]u8 {
    // AFSE v1 is read-only for credentials from released servers.
    if (wrapped.cipher != .aes256_gcm) return error.UnsupportedVersion;
    const prefix_len = header_bytes + identity.scope.len + identity.key.len + wrapped.key_id.len + wrapped.bytes.len;
    const out = try alloc.alloc(u8, prefix_len + plaintext.len + Aes.tag_length);
    @memcpy(out[0..4], magic);
    std.mem.writeInt(u16, out[4..6], aes_version, .little);
    std.mem.writeInt(u16, out[6..8], aes_algorithm, .little);
    std.mem.writeInt(u64, out[8..16], identity.revision, .little);
    std.mem.writeInt(u16, out[16..18], @intCast(identity.scope.len), .little);
    std.mem.writeInt(u16, out[18..20], @intCast(identity.key.len), .little);
    std.mem.writeInt(u16, out[20..22], @intCast(wrapped.key_id.len), .little);
    std.mem.writeInt(u32, out[22..26], @intCast(wrapped.bytes.len), .little);
    std.mem.writeInt(u32, out[26..30], @intCast(plaintext.len), .little);
    @memcpy(out[30..54], &nonce);
    var offset: usize = header_bytes;
    for ([_][]const u8{ identity.scope, identity.key, wrapped.key_id, wrapped.bytes }) |field| {
        @memcpy(out[offset..][0..field.len], field);
        offset += field.len;
    }
    var tag: [Aes.tag_length]u8 = undefined;
    const ciphertext = out[prefix_len..][0..plaintext.len];
    const associated = out[0..prefix_len];
    // Each record has a freshly generated, independent data key. AES-GCM
    // uses the first 12 nonce bytes and authenticates the full header.
    Aes.encrypt(ciphertext, &tag, plaintext, associated, nonce[0..Aes.nonce_length].*, key.*);
    @memcpy(out[out.len - Aes.tag_length ..], &tag);
    return out;
}

pub fn decode(encoded: []const u8) !View {
    if (encoded.len < header_bytes + Aes.tag_length or encoded.len > max_record_bytes) return error.CorruptInput;
    if (!std.mem.eql(u8, encoded[0..4], magic)) return error.CorruptInput;
    const wire_version = std.mem.readInt(u16, encoded[4..6], .little);
    const wire_algorithm = std.mem.readInt(u16, encoded[6..8], .little);
    const cipher: Cipher = if (wire_version == version and wire_algorithm == algorithm)
        .xchacha20_poly1305
    else if (wire_version == aes_version and wire_algorithm == aes_algorithm)
        .aes256_gcm
    else
        return error.UnsupportedVersion;
    const scope_len: usize = std.mem.readInt(u16, encoded[16..18], .little);
    const key_len: usize = std.mem.readInt(u16, encoded[18..20], .little);
    const key_id_len: usize = std.mem.readInt(u16, encoded[20..22], .little);
    const wrapped_len: usize = std.mem.readInt(u32, encoded[22..26], .little);
    const ciphertext_len: usize = std.mem.readInt(u32, encoded[26..30], .little);
    if (scope_len == 0 or scope_len > contract.max_identity_bytes or
        key_len == 0 or key_len > contract.max_identity_bytes or
        key_id_len == 0 or key_id_len > contract.max_identity_bytes or
        wrapped_len == 0 or wrapped_len > max_wrapped_key_bytes or
        ciphertext_len > contract.max_value_bytes) return error.CorruptInput;
    // Bounds above make these sums safe even on 32-bit hosts.
    const prefix_len = header_bytes + scope_len + key_len + key_id_len + wrapped_len;
    if (encoded.len != prefix_len + ciphertext_len + Aes.tag_length) return error.CorruptInput;
    const identity = Identity{
        .scope = encoded[header_bytes..][0..scope_len],
        .key = encoded[header_bytes + scope_len ..][0..key_len],
        .revision = std.mem.readInt(u64, encoded[8..16], .little),
    };
    identity.validate() catch return error.CorruptInput;
    const key_id = encoded[header_bytes + scope_len + key_len ..][0..key_id_len];
    contract.validateName(key_id) catch return error.CorruptInput;
    return .{
        .cipher = cipher,
        .identity = identity,
        .key_id = key_id,
        .wrapped_key = encoded[prefix_len - wrapped_len .. prefix_len],
        .nonce = encoded[30..54].*,
        .ciphertext = encoded[prefix_len..][0..ciphertext_len],
        .tag = encoded[encoded.len - Aes.tag_length ..][0..Aes.tag_length].*,
        .associated_data = encoded[0..prefix_len],
    };
}

/// The owner frees encoded with the caller's allocator. The receipt borrows
/// its identity from these authenticated bytes and moves with them.
pub const SealedEnvelope = struct {
    encoded: []u8,
    dependency: KeyDependency,
};

/// One fixed authenticated payload per storage owner. Credential records
/// have separate historical read rules and never supply a storage key.
pub fn KeyEnvelope(comptime size: usize, comptime invalid_payload: anyerror) type {
    comptime std.debug.assert(size > 0 and size <= contract.max_value_bytes);
    return struct {
        const Self = @This();
        provider: KeyProvider,
        identity: Identity,

        /// Limit reads before allocating a buffer or contacting a provider.
        /// Owners can pin narrower identity fields when the layout fixes them.
        pub fn maxEncodedBytes(comptime bounds: struct {
            scope: usize = contract.max_identity_bytes,
            key: usize = contract.max_identity_bytes,
        }) usize {
            comptime {
                std.debug.assert(bounds.scope > 0 and bounds.scope <= contract.max_identity_bytes);
                std.debug.assert(bounds.key > 0 and bounds.key <= contract.max_identity_bytes);
            }
            return header_bytes + bounds.scope + bounds.key + contract.max_identity_bytes +
                max_wrapped_key_bytes + size + Aes.tag_length;
        }

        /// Borrow the provider's concrete wrapping reference from the issued
        /// bytes without a second provider call. Retain the descriptor before
        /// releasing the encoded envelope if the mount outlives it.
        pub fn wrapTracked(self: Self, a: std.mem.Allocator, io: std.Io, payload: *const [size]u8) !SealedEnvelope {
            const encoded = try seal(a, io, self.provider, self.identity, payload);
            errdefer a.free(encoded);
            const dependency = try KeyDependency.fromAuthenticated(encoded, self.provider.wrapping);
            return .{ .encoded = encoded, .dependency = dependency };
        }

        /// Reopen an issued replacement before publication. Check both the
        /// concrete wrapper identity and the payload using the destination
        /// provider. This is an enrollment or rotation check, never page I/O.
        pub fn verifyIssued(self: Self, issued: SealedEnvelope, expected: *const [size]u8) !void {
            var recovered: [size]u8 = undefined;
            defer std.crypto.secureZero(u8, &recovered);
            const actual = try self.unlock(issued.encoded, &recovered);
            if (!actual.eql(issued.dependency) or !std.crypto.timing_safe.eql([size]u8, recovered, expected.*))
                return invalid_payload;
        }

        /// The descriptor borrows the authenticated envelope. No provider
        /// is retained by the unwrapped key or consulted per page.
        pub fn unlock(self: Self, encoded: []const u8, out: *[size]u8) !KeyDependency {
            errdefer std.crypto.secureZero(u8, out);
            try self.identity.validate();
            const view = try decode(encoded);
            if (view.cipher != .aes256_gcm) return error.UnsupportedVersion;
            if (view.ciphertext.len != size) return invalid_payload;
            try authenticate(self.provider, self.identity, view, out);
            return KeyDependency.authenticatedView(view, self.provider.wrapping);
        }
    };
}

/// Only returned after authentication. The revision identifies the
/// enclosed object. The concrete provider key ID identifies its wrapper.
pub const KeyDependency = struct {
    identity: Identity,
    key_id: []const u8,
    cipher: Cipher,

    pub const Role = enum { directory, restore_spool, cache_envelope, root_envelope, backup_stream, file, field, raft_snapshot, raft_manifest, raft_projection, raft_primary, raft_selection, raft_transfer_payload, raft_transfer_witness, raft_transfer_primary, raft_transfer_frozen };
    pub const Recovery = enum { cold_reopen_and_read, restore_and_read, disposable };

    /// Borrowed inventory projection. Only the authenticated envelope cipher
    /// belongs here. A rewrap need not change any payload or page cipher.
    pub const Descriptor = struct {
        version: u8 = 1,
        role: Role,
        scope: []const u8,
        member: []const u8,
        revision: contract.Revision,
        key_reference: []const u8,
        // AFSE stores the concrete provider ID as one opaque string. Never
        // reinterpret the object's revision as a provider key version.
        key_version: ?[]const u8 = null,
        cipher: []const u8,
        recovery: Recovery,

        /// New inventory members need only the descriptor. Preserve the
        /// explicit null provider version even in a compact parent report.
        pub fn writeDependency(self: Descriptor, stream: anytype) @TypeOf(stream.*).Error!void {
            const saved = stream.options;
            defer stream.options = saved;
            stream.options = .{};
            try stream.objectField("key_dependency");
            try stream.write(self);
        }

        /// Existing flat and compound reports also expose the same opaque ID.
        pub fn writeIdentity(self: Descriptor, stream: anytype) @TypeOf(stream.*).Error!void {
            try self.writeDependency(stream);
            try stream.objectField("wrapping_key_id");
            try stream.write(self.key_reference);
        }
    };

    /// Only for an envelope just issued or authenticated by its owner,
    /// including a mounted reader verifying an authenticated file header.
    /// Never infer nesting from labels or arbitrary provider output.
    pub fn fromAuthenticated(encoded: []const u8, wrapping: KeyProvider.Wrapping) !KeyDependency {
        return authenticatedView(try decode(encoded), wrapping);
    }

    fn authenticatedView(view: View, wrapping: KeyProvider.Wrapping) !KeyDependency {
        const authority = switch (wrapping) {
            .direct => view,
            .scoped => try decode(view.wrapped_key),
        };
        return .{ .identity = authority.identity, .key_id = authority.key_id, .cipher = authority.cipher };
    }

    pub fn eql(self: KeyDependency, other: KeyDependency) bool {
        return self.identity.eql(other.identity) and self.cipher == other.cipher and std.mem.eql(u8, self.key_id, other.key_id);
    }

    /// Storage-owned receipt. A single allocation keeps the public identity
    /// usable after the source envelope or provider has gone away. It travels
    /// with the backing generation on publication.
    pub const Registration = struct {
        alloc: std.mem.Allocator,
        bytes: []u8,
        value: KeyDependency,

        pub fn deinit(self: *Registration) void {
            self.alloc.free(self.bytes);
            self.* = undefined;
        }
    };

    pub fn register(self: KeyDependency, a: std.mem.Allocator) !Registration {
        const scope_end = self.identity.scope.len;
        const member_end = scope_end + self.identity.key.len;
        const bytes = try std.mem.concat(a, u8, &.{ self.identity.scope, self.identity.key, self.key_id });
        return .{
            .alloc = a,
            .bytes = bytes,
            .value = .{
                .identity = .{
                    .scope = bytes[0..scope_end],
                    .key = bytes[scope_end..member_end],
                    .revision = self.identity.revision,
                },
                .key_id = bytes[member_end..],
                .cipher = self.cipher,
            },
        };
    }

    /// Keep the authenticated identity after the backing AFSE buffer is released.
    pub fn dupe(self: KeyDependency, a: std.mem.Allocator) !KeyDependency {
        const scope = try a.dupe(u8, self.identity.scope);
        errdefer a.free(scope);
        const member = try a.dupe(u8, self.identity.key);
        errdefer a.free(member);
        return .{
            .identity = .{ .scope = scope, .key = member, .revision = self.identity.revision },
            .key_id = try a.dupe(u8, self.key_id),
            .cipher = self.cipher,
        };
    }

    /// Only for owned dependencies returned by dupe.
    pub fn free(self: KeyDependency, a: std.mem.Allocator) void {
        a.free(self.identity.scope);
        a.free(self.identity.key);
        a.free(self.key_id);
    }

    pub fn describe(self: KeyDependency, role: Role) Descriptor {
        return .{
            .role = role,
            .scope = self.identity.scope,
            .member = self.identity.key,
            .revision = self.identity.revision,
            .key_reference = self.key_id,
            .cipher = self.cipher.name(),
            .recovery = switch (role) {
                .cache_envelope => .disposable,
                .backup_stream => .restore_and_read,
                .directory, .restore_spool, .root_envelope, .file, .field, .raft_snapshot, .raft_manifest, .raft_projection, .raft_primary, .raft_selection, .raft_transfer_payload, .raft_transfer_witness, .raft_transfer_primary, .raft_transfer_frozen => .cold_reopen_and_read,
            },
        };
    }

    /// All single-envelope inventory reports share a wire contract. Preserve
    /// flat CLI fields by projecting the same descriptor in one serialization.
    pub fn reportJson(self: KeyDependency, a: std.mem.Allocator, comptime role: Role, fields: anytype, comptime options: std.json.Stringify.Options) ![]u8 {
        const Report = struct {
            dependency: KeyDependency,
            details: @TypeOf(fields),
            pub fn jsonStringify(report: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
                try report.dependency.writeReport(stream, role, report.details, options);
            }
        };
        return std.json.Stringify.valueAlloc(a, Report{ .dependency = self, .details = fields }, .{});
    }

    /// Inline the same projection in compound inspection reports without
    /// allocating or reparsing a separate JSON document for each member.
    pub fn writeReport(self: KeyDependency, stream: anytype, comptime role: Role, fields: anytype, comptime options: std.json.Stringify.Options) @TypeOf(stream.*).Error!void {
        const saved = stream.options;
        defer stream.options = saved;
        const descriptor = self.describe(role);
        const Fields = @TypeOf(fields);
        const legacy_cipher = if (role == .cache_envelope) "cipher" else "envelope_cipher";
        comptime {
            for (.{ "key_dependency", "wrapping_key_id", legacy_cipher }) |reserved| {
                if (@hasField(Fields, reserved)) @compileError("duplicate key dependency field: " ++ reserved);
            }
        }
        try stream.beginObject();
        stream.options = options;
        inline for (@typeInfo(Fields).@"struct".field_names) |name| {
            const value = @field(fields, name);
            if (options.emit_null_optional_fields or @typeInfo(@TypeOf(value)) != .optional or value != null) {
                try stream.objectField(name);
                try stream.write(value);
            }
        }
        stream.options = .{};
        try descriptor.writeIdentity(stream);
        try stream.objectField(legacy_cipher);
        try stream.write(descriptor.cipher);
        if (role == .cache_envelope) {
            try stream.objectField("recovery");
            try stream.write(descriptor.recovery);
        }
        try stream.endObject();
    }
};

fn authenticate(provider: KeyProvider, expected: Identity, view: View, out: []u8) !void {
    if (!expected.eql(view.identity) or out.len != view.ciphertext.len) return error.CorruptInput;
    var key: DataKey = undefined;
    defer std.crypto.secureZero(u8, &key);
    try provider.unwrap(expected, view.key_id, view.wrapped_key, &key);
    switch (view.cipher) {
        .xchacha20_poly1305 => Legacy.decrypt(out, view.ciphertext, view.tag, view.associated_data, view.nonce, key) catch return error.CorruptInput,
        .aes256_gcm => Aes.decrypt(out, view.ciphertext, view.tag, view.associated_data, view.nonce[0..Aes.nonce_length].*, key) catch return error.CorruptInput,
    }
}

/// `expected` must come from the trusted storage index/committed revision, not
/// decode(encoded). AEAD alone cannot detect replay of an older valid record.
pub fn open(alloc: std.mem.Allocator, provider: KeyProvider, expected: Identity, encoded: []const u8) !SecretBytes {
    try expected.validate();
    const record = try decode(encoded);
    if (!expected.eql(record.identity)) return error.CorruptInput;
    var result = SecretBytes{ .bytes = try alloc.alloc(u8, record.ciphertext.len) };
    errdefer result.deinit(alloc);
    try authenticate(provider, expected, record, result.bytes);
    return result;
}

// Test-only authenticated wrapping provider; never used as a production key source.
const TestProvider = struct {
    key: DataKey = @as([32]u8, @splat(7)),
    unavailable: bool = false,
    unwrap_calls: usize = 0,
    fn provider(self: *@This()) KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
    fn wrap(ptr: *anyopaque, alloc: std.mem.Allocator, identity: Identity, key: *const DataKey) !WrappedKey {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.unavailable) return error.Unavailable;
        const id = try alloc.dupe(u8, "test-key-1");
        errdefer alloc.free(id);
        const bytes = try alloc.alloc(u8, 24 + 32 + 16);
        errdefer alloc.free(bytes);
        try std.Options.debug_io.randomSecure(bytes[0..24]);
        var tag: [16]u8 = undefined;
        Legacy.encrypt(bytes[24..56], &tag, key, identity.scope, bytes[0..24].*, self.key);
        @memcpy(bytes[56..72], &tag);
        return .{ .key_id = id, .bytes = bytes };
    }
    fn unwrap(ptr: *anyopaque, identity: Identity, key_id: []const u8, bytes: []const u8, key: *DataKey) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.unwrap_calls += 1;
        if (self.unavailable) return error.Unavailable;
        if (!std.mem.eql(u8, key_id, "test-key-1") or bytes.len != 72) return error.CorruptInput;
        Legacy.decrypt(key, bytes[24..56], bytes[56..72].*, identity.scope, bytes[0..24].*, self.key) catch return error.CorruptInput;
    }
};

const test_identity = Identity{ .scope = "tenant-1", .key = "provider.token", .revision = 42 };

test "secret record round trips binary and empty values with randomized ciphertext" {
    const alloc = std.testing.allocator;
    var provider = TestProvider{};
    for ([_][]const u8{ "", "credential\x00\xff" }) |plaintext| {
        const encoded = try seal(alloc, std.Options.debug_io, provider.provider(), test_identity, plaintext);
        defer alloc.free(encoded);
        var opened = try open(alloc, provider.provider(), test_identity, encoded);
        defer opened.deinit(alloc);
        try std.testing.expectEqualSlices(u8, plaintext, opened.bytes);
        const another = try seal(alloc, std.Options.debug_io, provider.provider(), test_identity, plaintext);
        defer alloc.free(another);
        try std.testing.expect(!std.mem.eql(u8, encoded, another));
        try std.testing.expectEqual(@as(u64, 42), (try decode(encoded)).identity.revision);
    }
}

test "secret record rejects every modified byte truncation trailing data and identity substitution" {
    const alloc = std.testing.allocator;
    var provider = TestProvider{};
    const encoded = try seal(alloc, std.Options.debug_io, provider.provider(), test_identity, "credential");
    defer alloc.free(encoded);
    for (0..encoded.len) |i| {
        encoded[i] ^= 1;
        if (open(alloc, provider.provider(), test_identity, encoded)) |value| {
            var unexpected = value;
            unexpected.deinit(alloc);
            return error.TestUnexpectedResult;
        } else |_| {}
        encoded[i] ^= 1;
        try std.testing.expectError(error.CorruptInput, decode(encoded[0..i]));
    }
    const extended = try std.mem.concat(alloc, u8, &.{ encoded, "\x00" });
    defer alloc.free(extended);
    try std.testing.expectError(error.CorruptInput, decode(extended));
    const before = provider.unwrap_calls;
    for ([_]Identity{
        .{ .scope = "tenant-2", .key = test_identity.key, .revision = 42 },
        .{ .scope = test_identity.scope, .key = "other.token", .revision = 42 },
        .{ .scope = test_identity.scope, .key = test_identity.key, .revision = 43 },
    }) |identity| try std.testing.expectError(error.CorruptInput, open(alloc, provider.provider(), identity, encoded));
    try std.testing.expectEqual(before, provider.unwrap_calls);
    provider.key[0] ^= 1;
    try std.testing.expectError(error.CorruptInput, open(alloc, provider.provider(), test_identity, encoded));
    provider.key[0] ^= 1;
    provider.unavailable = true;
    try std.testing.expectError(error.Unavailable, open(alloc, provider.provider(), test_identity, encoded));
    try std.testing.expectError(error.Unavailable, seal(alloc, std.Options.debug_io, provider.provider(), test_identity, "credential"));
}

test "secret record validates bounds and refuses unsupported formats" {
    const alloc = std.testing.allocator;
    var provider = TestProvider{};
    const encoded = try seal(alloc, std.Options.debug_io, provider.provider(), test_identity, "value");
    defer alloc.free(encoded);
    encoded[4] = 3;
    try std.testing.expectError(error.UnsupportedVersion, decode(encoded));
    encoded[4] = 2;
    encoded[6] = 1;
    try std.testing.expectError(error.UnsupportedVersion, decode(encoded));
    encoded[6] = 2;
    @memset(encoded[22..30], 255);
    try std.testing.expectError(error.CorruptInput, decode(encoded));
    try std.testing.expectError(error.InvalidArgument, seal(alloc, std.Options.debug_io, provider.provider(), .{ .scope = "", .key = "key", .revision = 1 }, "value"));
    try std.testing.expectError(error.InvalidArgument, seal(alloc, std.Options.debug_io, provider.provider(), .{ .scope = "s", .key = "key", .revision = 0 }, "value"));
}

test "secret record fails closed without entropy and cleans up allocation failures" {
    var provider = TestProvider{};
    try std.testing.expectError(error.EntropyUnavailable, seal(std.testing.allocator, std.Io.failing, provider.provider(), test_identity, "value"));
    const Scenario = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var keys = TestProvider{};
            const record = try seal(alloc, std.Options.debug_io, keys.provider(), test_identity, "private-value");
            defer alloc.free(record);
            try std.testing.expect(std.mem.indexOf(u8, record, "private-value") == null);
            var plaintext = try open(alloc, keys.provider(), test_identity, record);
            defer plaintext.deinit(alloc);
            try std.testing.expectEqualStrings("private-value", plaintext.bytes);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "secret record wire matches independent libsodium and AES-GCM vectors" {
    // Generated with PyNaCl 1.6.2 crypto_aead_xchacha20poly1305_ietf_encrypt.
    // Python prefix: struct.pack('<4sHHQHHHII24s', b'AFSE', 1, 1, 42,
    //   8, 14, 15, 18, 12, bytes(range(24))) followed by the four strings.
    const hex = "41465345010001002a0000000000000008000e000f00120000000c000000000102030405060708090a0b0c0d0e0f101112131415161774656e616e742d3170726f76696465722e746f6b656e746573742d766563746f722d6b656b6f70617175652d777261707065642d6b6579fdb06a1bf5bcf9c75228263104ee82ac52a02fb97c897f869a64588b";
    var expected: [hex.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&expected, hex);
    var key: DataKey = undefined;
    for (&key, 0..) |*byte, i| byte.* = @intCast(i);
    defer std.crypto.secureZero(u8, &key);
    var nonce: [24]u8 = undefined;
    for (&nonce, 0..) |*byte, i| byte.* = @intCast(i);
    var wrapped = WrappedKey{ .cipher = .xchacha20_poly1305, .key_id = @constCast("test-vector-kek"), .bytes = @constCast("opaque-wrapped-key") };
    try std.testing.expectError(error.UnsupportedVersion, encode(std.testing.allocator, test_identity, "credential\x00\xff", wrapped, nonce, &key));
    const FixedVectorProvider = struct {
        fn wrap(_: *anyopaque, _: std.mem.Allocator, _: Identity, _: *const DataKey) !WrappedKey {
            return error.Unavailable;
        }
        fn unwrap(_: *anyopaque, _: Identity, id: []const u8, blob: []const u8, output: *DataKey) !void {
            if (!std.mem.eql(u8, id, "test-vector-kek") or !std.mem.eql(u8, blob, "opaque-wrapped-key")) return error.CorruptInput;
            for (output, 0..) |*byte, i| byte.* = @intCast(i);
        }
    };
    var context: u8 = 0;
    const provider = KeyProvider{ .ptr = &context, .vtable = &.{ .wrap = FixedVectorProvider.wrap, .unwrap = FixedVectorProvider.unwrap } };
    var plaintext = try open(std.testing.allocator, provider, test_identity, &expected);
    defer plaintext.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u8, "credential\x00\xff", plaintext.bytes);

    // Node crypto AES-256-GCM with the v2 header and the first 12 nonce bytes.
    wrapped.cipher = .aes256_gcm;
    const aes = try encode(std.testing.allocator, test_identity, "credential\x00\xff", wrapped, nonce, &key);
    defer std.testing.allocator.free(aes);
    const aes_tail = "2470b37fa08bb672ec2d97740b0159cf9e1a78968631f6b35e5b0e61";
    var expected_tail: [aes_tail.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&expected_tail, aes_tail);
    try std.testing.expectEqualSlices(u8, &expected_tail, aes[aes.len - expected_tail.len ..]);
    var aes_plaintext = try open(std.testing.allocator, provider, test_identity, aes);
    defer aes_plaintext.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u8, plaintext.bytes, aes_plaintext.bytes);
    aes[4] = 1;
    aes[6] = 1;
    try std.testing.expectError(error.CorruptInput, open(std.testing.allocator, provider, test_identity, aes));
}

test "secret record storage key envelope verifies the exact replacement receipt and payload" {
    const a = std.testing.allocator;
    var backend: TestProvider = .{};
    const owner: KeyEnvelope(32, error.CorruptInput) = .{ .provider = backend.provider(), .identity = test_identity };
    const payload: DataKey = @splat(12);
    const issued = try owner.wrapTracked(a, std.testing.io, &payload);
    defer a.free(issued.encoded);
    try std.testing.expectEqual(0, backend.unwrap_calls);
    try owner.verifyIssued(issued, &payload);
    var stale = issued;
    stale.dependency.key_id = "earlier-version";
    try std.testing.expectError(error.CorruptInput, owner.verifyIssued(stale, &payload));
    const other: DataKey = @splat(7);
    try std.testing.expectError(error.CorruptInput, owner.verifyIssued(issued, &other));
}

test "secret record storage key envelope rejects malformed payloads before provider access and clears outputs" {
    const a = std.testing.allocator;
    var backend: TestProvider = .{};
    const envelope: KeyEnvelope(32, error.BadKeySize) = .{ .provider = backend.provider(), .identity = test_identity };
    const payload: DataKey = @splat(12);
    const issued = try envelope.wrapTracked(a, std.testing.io, &payload);
    const encoded = issued.encoded;
    defer a.free(encoded);
    var out: DataKey = undefined;
    const dependency = try envelope.unlock(encoded, &out);
    try std.testing.expectEqualSlices(u8, &payload, &out);
    try std.testing.expect(dependency.identity.eql(test_identity));
    try std.testing.expectEqualStrings("test-key-1", dependency.key_id);
    try std.testing.expectEqual(.aes256_gcm, dependency.cipher);
    encoded[4] = version;
    encoded[6] = algorithm;
    try std.testing.expectError(error.UnsupportedVersion, envelope.unlock(encoded, &out));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
    try std.testing.expectEqual(1, backend.unwrap_calls);
    encoded[4] = aes_version;
    encoded[6] = aes_algorithm;
    var mismatch = envelope;
    mismatch.identity.revision += 1;
    try std.testing.expectError(error.CorruptInput, mismatch.unlock(encoded, &out));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
    const short = try seal(a, std.testing.io, backend.provider(), test_identity, "short");
    defer a.free(short);
    try std.testing.expectError(error.BadKeySize, envelope.unlock(short, &out));
    try std.testing.expectEqual(1, backend.unwrap_calls);
    encoded[encoded.len - 1] ^= 1;
    try std.testing.expectError(error.CorruptInput, envelope.unlock(encoded, &out));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
    try std.testing.expectEqual(2, backend.unwrap_calls);
}

test "secret record storage key envelope rejects both size mismatches without unwrapping" {
    const a = std.testing.allocator;
    var backend: TestProvider = .{};
    const Envelope = KeyEnvelope(4, error.BadKeySize);
    const envelope: Envelope = .{ .provider = backend.provider(), .identity = test_identity };
    const bound = Envelope.maxEncodedBytes(.{ .scope = test_identity.scope.len, .key = test_identity.key.len });
    try std.testing.expectEqual(header_bytes + test_identity.scope.len + test_identity.key.len +
        contract.max_identity_bytes + max_wrapped_key_bytes + 4 + Aes.tag_length, bound);
    for ([_][]const u8{ "123", "12345" }) |plaintext| {
        const encoded = try seal(a, std.testing.io, backend.provider(), test_identity, plaintext);
        defer a.free(encoded);
        var out: [4]u8 = @splat(0xff);
        try std.testing.expectError(error.BadKeySize, envelope.unlock(encoded, &out));
        try std.testing.expect(std.mem.allEqual(u8, &out, 0));
    }
    try std.testing.expectEqual(0, backend.unwrap_calls);
}

test "backup preflight secret record dependency architecture shares one versioned envelope projection across lifecycle roles" {
    const a = std.testing.allocator;
    var backend: TestProvider = .{};
    const envelope: KeyEnvelope(32, error.BadKeySize) = .{ .provider = backend.provider(), .identity = test_identity };
    const payload: DataKey = @splat(12);
    const issued = try envelope.wrapTracked(a, std.testing.io, &payload);
    const encoded = issued.encoded;
    defer a.free(encoded);
    var out: DataKey = undefined;
    defer std.crypto.secureZero(u8, &out);
    const dependency = try envelope.unlock(encoded, &out);
    backend.unavailable = true;
    inline for (std.enums.values(KeyDependency.Role)) |role| {
        const raw = try dependency.reportJson(a, role, .{ .extra = @as(?u8, null), .counter = @as(u32, 42) }, .{ .emit_null_optional_fields = false });
        defer a.free(raw);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        const report = parsed.value.object;
        const descriptor = report.get("key_dependency").?.object;
        try std.testing.expectEqual(1, descriptor.get("version").?.integer);
        try std.testing.expectEqualStrings(@tagName(role), descriptor.get("role").?.string);
        try std.testing.expectEqualStrings(test_identity.scope, descriptor.get("scope").?.string);
        try std.testing.expectEqualStrings(test_identity.key, descriptor.get("member").?.string);
        try std.testing.expectEqual(42, descriptor.get("revision").?.integer);
        try std.testing.expect(descriptor.get("key_version").? == .null);
        try std.testing.expectEqualStrings("test-key-1", descriptor.get("key_reference").?.string);
        try std.testing.expectEqualStrings(descriptor.get("key_reference").?.string, report.get("wrapping_key_id").?.string);
        try std.testing.expectEqualStrings(descriptor.get("cipher").?.string, report.get(if (role == .cache_envelope) "cipher" else "envelope_cipher").?.string);
        try std.testing.expect(!report.contains("extra") and report.get("counter").?.integer == 42);
        try std.testing.expectEqualStrings(switch (role) {
            .backup_stream => "restore_and_read",
            .cache_envelope => "disposable",
            else => "cold_reopen_and_read",
        }, descriptor.get("recovery").?.string);
    }
    try std.testing.expectEqual(1, backend.unwrap_calls);
}
