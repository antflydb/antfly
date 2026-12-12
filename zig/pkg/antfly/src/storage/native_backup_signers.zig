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

//! Outbound transport for independently managed backup manifest signers.
const std = @import("std");
const httpx = @import("httpx");
const attestation = @import("backup_manifest_attestation.zig");
const archive = @import("antfly_local_sources").storage_encrypted_backup;

const content_type = "application/octet-stream";
const max_token_bytes = 4096;
const max_config_bytes = 16 * 1024;

pub fn signingRequiredFromEnvironment(environment: *const std.process.Environ.Map) !bool {
    const value = environment.get("ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING") orelse return false;
    if (std.mem.eql(u8, value, "1")) return true;
    if (std.mem.eql(u8, value, "0")) return false;
    return error.InvalidBackupSignerConfiguration;
}

pub fn requiredPolicyFromEnvironment(alloc: std.mem.Allocator, io: std.Io, environment: *const std.process.Environ.Map) !?attestation.PublicationPolicy {
    const path = environment.get("ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY") orelse return null;
    if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupSignerConfiguration;
    return try attestation.PublicationPolicy.load(alloc, io, path);
}

fn selectPublicationCipher(policy: ?attestation.PublicationPolicy, launch: ?archive.Cipher) !?archive.Cipher {
    const enrolled = policy orelse return launch;
    const cipher = enrolled.write_cipher orelse return launch;
    if (launch) |requested| {
        if (requested != cipher) return error.InvalidBackupWriteCipherPolicy;
    }
    return cipher;
}

pub fn requiredWriteCipher(policy: ?attestation.PublicationPolicy) !?archive.Cipher {
    return selectPublicationCipher(policy, try archive.requiredWriteCipher());
}

pub fn requireSigning(required: bool, pin: ?attestation.PolicyPin, configured: ?*const attestation.Policy) !void {
    const policy = configured orelse {
        if (required or pin != null) return error.NativeBackupManifestSigningRequired;
        return;
    };
    if (pin) |expected| {
        if (!std.meta.eql(expected, policy.pin())) return error.NativeBackupManifestPolicyChanged;
    }
}

pub const Configuration = struct {
    const Document = struct {
        version: u32,
        policy_file: []const u8,
        openssl_library: []const u8,
        mldsa: Endpoint,
        slhdsa: Endpoint,
    };

    document: std.json.Parsed(Document),
    policy: attestation.Policy,
    provider: attestation.OpenSslVerifier,

    pub fn loadFromEnvironment(alloc: std.mem.Allocator, io: std.Io, environment: *const std.process.Environ.Map) !?Configuration {
        const path = environment.get("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG") orelse return null;
        if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupSignerConfiguration;
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_config_bytes + 1));
        defer alloc.free(encoded);
        if (encoded.len > max_config_bytes) return error.InvalidBackupSignerConfiguration;
        const document = try std.json.parseFromSlice(Document, alloc, encoded, .{ .allocate = .alloc_always });
        errdefer document.deinit();
        const value = document.value;
        if (value.version != 1 or !std.fs.path.isAbsolute(value.policy_file) or
            std.mem.eql(u8, value.mldsa.uri, value.slhdsa.uri) or
            std.mem.eql(u8, value.mldsa.credential_file, value.slhdsa.credential_file))
            return error.InvalidBackupSignerConfiguration;

        try value.mldsa.validate();
        try value.slhdsa.validate();
        const policy = try attestation.loadPolicy(alloc, io, value.policy_file);
        var provider = try attestation.OpenSslVerifier.open(value.openssl_library);
        errdefer provider.close();
        return .{ .document = document, .policy = policy, .provider = provider };
    }

    pub fn deinit(self: *Configuration) void {
        self.provider.close();
        self.document.deinit();
        self.* = undefined;
    }

    pub fn mldsa(self: *const Configuration) Endpoint {
        return self.document.value.mldsa;
    }

    pub fn slhdsa(self: *const Configuration) Endpoint {
        return self.document.value.slhdsa;
    }
};

pub const Endpoint = struct {
    uri: []const u8,
    credential_file: []const u8,
    ca_file: ?[]const u8 = null,

    pub fn validate(self: Endpoint) !void {
        for (self.uri) |byte| {
            if (std.ascii.isControl(byte) or std.ascii.isWhitespace(byte)) return error.InvalidBackupSignerEndpoint;
        }
        const uri = std.Uri.parse(self.uri) catch return error.InvalidBackupSignerEndpoint;
        const host = uri.host orelse return error.InvalidBackupSignerEndpoint;
        if (!std.mem.eql(u8, uri.scheme, "https") or host.isEmpty() or uri.user != null or uri.password != null or
            uri.query != null or uri.fragment != null or !std.fs.path.isAbsolute(self.credential_file))
            return error.InvalidBackupSignerEndpoint;
        if (self.ca_file) |path| {
            if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupSignerEndpoint;
        }
    }

    /// Sends the binary statement to the independently configured signer.
    pub fn fetch(
        self: Endpoint,
        alloc: std.mem.Allocator,
        io: std.Io,
        statement: *const [attestation.statement_bytes]u8,
        signature: []u8,
        timeout_ms: u32,
        cancellation: ?httpx.client_mod.CancellationToken,
    ) !void {
        try self.validate();
        if (timeout_ms == 0) return error.DeadlineExceeded;
        if (signature.len != attestation.mldsa_signature_bytes and signature.len != attestation.slhdsa_signature_bytes)
            return error.InvalidBackupAttestation;
        const credential = std.Io.Dir.cwd().readFileAlloc(io, self.credential_file, alloc, .limited(max_token_bytes + 1)) catch |err| switch (err) {
            error.Canceled, error.OutOfMemory => return err,
            else => return error.BackupAttestationSignerUnavailable,
        };
        defer {
            std.crypto.secureZero(u8, credential);
            alloc.free(credential);
        }
        const token = std.mem.trim(u8, credential, "\r\n");
        if (!validToken(token)) return error.InvalidBackupSignerCredential;
        const authorization = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
        defer {
            std.crypto.secureZero(u8, authorization);
            alloc.free(authorization);
        }

        var client = httpx.Client.initWithConfig(alloc, io, .{
            .tls_key_exchange = .require_mlkem1024_mldsa87,
            .tls_ca_file = self.ca_file,
            .redirect_policy = httpx.types.RedirectPolicy.noFollow(),
            .max_response_size = signature.len,
        });
        defer client.deinit();
        var reply = client.post(self.uri, .{
            .borrowed_body = statement,
            .headers = &.{
                .{ "authorization", authorization },
                .{ "content-type", content_type },
                .{ "accept", content_type },
                .{ "x-antfly-signature-context", attestation.signature_context },
            },
            .cookies_enabled = false,
            .follow_redirects = false,
            .max_retries = 0,
            .timeout_ms = timeout_ms,
            .max_response_size = signature.len,
            .cancellation = cancellation,
        }) catch |err| switch (err) {
            error.Canceled, error.Cancelled => return error.Canceled,
            error.OutOfMemory => return err,
            else => return error.BackupAttestationSignerUnavailable,
        };
        defer reply.deinit();
        try copySignature(reply.status.code, reply.headers.get("content-type"), reply.body, signature);
    }
};

fn validToken(bytes: []const u8) bool {
    if (bytes.len == 0 or bytes.len > max_token_bytes) return false;
    for (bytes) |byte| {
        if (!std.ascii.isAlphanumeric(byte) and std.mem.indexOfScalar(u8, "-._~+/=", byte) == null)
            return false;
    }
    return true;
}

fn copySignature(status: u16, mime: ?[]const u8, body: ?[]const u8, signature: []u8) !void {
    if (status != 200) return error.BackupAttestationSignerUnavailable;
    const content = body orelse return error.InvalidBackupAttestation;
    if (!std.mem.eql(u8, mime orelse "", content_type) or content.len != signature.len)
        return error.InvalidBackupAttestation;
    @memcpy(signature, content);
}

test "backup signer endpoint rejects redirection, malformed credentials and invalid response lengths" {
    const endpoint: Endpoint = .{
        .uri = "https://backup-signer.example/manifest/v1",
        .credential_file = "/trusted/credential",
        .ca_file = "/trusted/ca.pem",
    };
    try endpoint.validate();
    var bad = endpoint;
    bad.uri = "http://backup-signer.example/manifest/v1";
    try std.testing.expectError(error.InvalidBackupSignerEndpoint, bad.validate());
    bad.uri = "https://anyone@backup-signer.example/manifest/v1";
    try std.testing.expectError(error.InvalidBackupSignerEndpoint, bad.validate());
    bad.uri = "https://backup-signer.example/manifest/v1?token=secret";
    try std.testing.expectError(error.InvalidBackupSignerEndpoint, bad.validate());
    try std.testing.expect(validToken("signed-token.012_ABC="));
    try std.testing.expect(!validToken("invalid\r\nheader"));
    var bytes: [3]u8 = undefined;
    try std.testing.expectError(error.BackupAttestationSignerUnavailable, copySignature(307, content_type, "123", &bytes));
    try std.testing.expectError(error.InvalidBackupAttestation, copySignature(200, content_type, "12", &bytes));
    try std.testing.expectError(error.InvalidBackupAttestation, copySignature(200, "text/plain", "123", &bytes));
    try copySignature(200, content_type, "123", &bytes);
    try std.testing.expectEqualSlices(u8, "123", &bytes);
}

test "backup signer configuration validates the launch requirement and configuration path" {
    const a = std.testing.allocator;
    var environment = std.process.Environ.Map.init(a);
    defer environment.deinit();
    try std.testing.expect((try Configuration.loadFromEnvironment(a, std.testing.io, &environment)) == null);
    try std.testing.expect((try requiredPolicyFromEnvironment(a, std.testing.io, &environment)) == null);
    try std.testing.expect(!try signingRequiredFromEnvironment(&environment));
    try environment.put("ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING", "1");
    try std.testing.expect(try signingRequiredFromEnvironment(&environment));
    try std.testing.expect((try Configuration.loadFromEnvironment(a, std.testing.io, &environment)) == null);
    try environment.put("ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING", "0");
    try std.testing.expect(!try signingRequiredFromEnvironment(&environment));
    try environment.put("ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING", "invalid");
    try std.testing.expectError(error.InvalidBackupSignerConfiguration, signingRequiredFromEnvironment(&environment));
    try environment.put("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG", "relative.json");
    try std.testing.expectError(error.InvalidBackupSignerConfiguration, Configuration.loadFromEnvironment(a, std.testing.io, &environment));
    try environment.put("ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY", "relative.json");
    try std.testing.expectError(error.InvalidBackupSignerConfiguration, requiredPolicyFromEnvironment(a, std.testing.io, &environment));
}

test "backup signer requires the independently pinned repository generation and both keys" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const policy: attestation.Policy = .{
        .repository_id = @splat(1),
        .generation = 3,
        .mldsa_public_key = @splat(2),
        .slhdsa_public_key = @splat(3),
    };
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    const repository_hex = std.fmt.bytesToHex(policy.repository_id, .lower);
    const mldsa_hex = std.fmt.bytesToHex(policy.mldsa_public_key, .lower);
    const slhdsa_hex = std.fmt.bytesToHex(policy.slhdsa_public_key, .lower);
    const encoded = try std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .repository_id = repository_hex[0..],
        .generation = policy.generation,
        .mldsa_public_key = mldsa_hex[0..],
        .slhdsa_public_key = slhdsa_hex[0..],
    }, .{});
    defer a.free(encoded);
    try directory.dir.writeFile(io, .{ .sub_path = "writer-policy.json", .data = encoded });
    const path = try directory.dir.realPathFileAlloc(io, "writer-policy.json", a);
    defer a.free(path);
    var environment = std.process.Environ.Map.init(a);
    defer environment.deinit();
    try environment.put("ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY", path);
    const required = (try requiredPolicyFromEnvironment(a, io, &environment)).?;
    const pin = required.signers;
    try std.testing.expectEqual(policy.pin(), pin);
    try std.testing.expectEqual(@as(?archive.Cipher, null), required.write_cipher);
    try std.testing.expectEqual(@as(?archive.Cipher, .xchacha20_poly1305), try selectPublicationCipher(required, .xchacha20_poly1305));
    const enrolled: attestation.PublicationPolicy = .{ .signers = pin, .write_cipher = .aes256_gcm };
    try std.testing.expectEqual(@as(?archive.Cipher, .aes256_gcm), try selectPublicationCipher(enrolled, null));
    try std.testing.expectEqual(@as(?archive.Cipher, .aes256_gcm), try selectPublicationCipher(enrolled, .aes256_gcm));
    try std.testing.expectError(error.InvalidBackupWriteCipherPolicy, selectPublicationCipher(enrolled, .xchacha20_poly1305));
    try requireSigning(false, null, null);
    try std.testing.expectError(error.NativeBackupManifestSigningRequired, requireSigning(true, null, null));
    try std.testing.expectError(error.NativeBackupManifestSigningRequired, requireSigning(false, pin, null));
    try requireSigning(false, pin, &policy);

    var alternate = policy;
    alternate.generation -= 1;
    try std.testing.expectError(error.NativeBackupManifestPolicyChanged, requireSigning(false, pin, &alternate));
    alternate = policy;
    alternate.repository_id[0] ^= 1;
    try std.testing.expectError(error.NativeBackupManifestPolicyChanged, requireSigning(false, pin, &alternate));
    alternate = policy;
    alternate.mldsa_public_key[0] ^= 1;
    try std.testing.expectError(error.NativeBackupManifestPolicyChanged, requireSigning(false, pin, &alternate));
    alternate = policy;
    alternate.slhdsa_public_key[0] ^= 1;
    try std.testing.expectError(error.NativeBackupManifestPolicyChanged, requireSigning(false, pin, &alternate));
}

test "backup signer requires a live deadline before opening its credential" {
    const endpoint: Endpoint = .{ .uri = "https://backup-signer.example/manifest/v1", .credential_file = "/trusted/credential" };
    var signature: [attestation.mldsa_signature_bytes]u8 = undefined;
    const statement: [attestation.statement_bytes]u8 = @splat(0);
    try std.testing.expectError(error.DeadlineExceeded, endpoint.fetch(std.testing.allocator, std.testing.io, &statement, &signature, 0, null));
}
