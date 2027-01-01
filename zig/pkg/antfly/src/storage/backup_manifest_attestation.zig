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

//! Detached dual signatures over a versioned repository manifest statement.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const BackupCipher = @import("antfly_local_sources").storage_encrypted_backup.Cipher;

const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const MLDSA87 = signing.MLDSA87;
const Sha256 = std.crypto.hash.sha2.Sha256;
const Sha512 = std.crypto.hash.sha2.Sha512;

const format = "AFMS\x01";
pub const signature_context = "antfly-backup-manifest-v1";
pub const mldsa_signature_bytes = @sizeOf(signing.PqSignature);
pub const slhdsa_signature_bytes = 29_792;
pub const signature_set_bytes = format.len + mldsa_signature_bytes + slhdsa_signature_bytes;
pub const statement_bytes = format.len + 32 + 8 + 32 + 32 + Sha512.digest_length;

/// Durable identity of the independently configured verification policy.
pub const PolicyPin = struct {
    repository_id: [32]u8,
    generation: u64,
    mldsa_key_sha256: [Sha256.digest_length]u8,
    slhdsa_key_sha256: [Sha256.digest_length]u8,
};

pub const Policy = struct {
    /// Stable identity provisioned independently of the repository contents.
    repository_id: [32]u8,
    generation: u64,
    mldsa_public_key: signing.PqPublicKey,
    slhdsa_public_key: [64]u8,

    pub fn pin(policy: *const Policy) PolicyPin {
        var fingerprint: PolicyPin = .{
            .repository_id = policy.repository_id,
            .generation = policy.generation,
            .mldsa_key_sha256 = undefined,
            .slhdsa_key_sha256 = undefined,
        };
        Sha256.hash(&policy.mldsa_public_key, &fingerprint.mldsa_key_sha256, .{});
        Sha256.hash(&policy.slhdsa_public_key, &fingerprint.slhdsa_key_sha256, .{});
        return fingerprint;
    }

    /// Both signers receive these exact bytes and the fixed signature context.
    /// The digest commits to the entire canonical manifest, including its
    /// parent and physical object inventory, with no per-object signing.
    pub fn statement(policy: *const Policy, canonical_manifest: []const u8) ![statement_bytes]u8 {
        if (std.mem.allEqual(u8, &policy.repository_id, 0) or policy.generation == 0 or canonical_manifest.len == 0)
            return error.InvalidBackupAttestationPolicy;

        var result: [statement_bytes]u8 = undefined;
        result[0..format.len].* = format.*;
        const body = result[format.len..];
        const identity = policy.pin();
        body[0..32].* = identity.repository_id;
        std.mem.writeInt(u64, body[32..40], identity.generation, .big);
        body[40..72].* = identity.mldsa_key_sha256;
        body[72..104].* = identity.slhdsa_key_sha256;
        Sha512.hash(canonical_manifest, body[104..168], .{});
        return result;
    }
};

/// A recovery process loads verifier configuration from its trusted host
/// environment before handling any requests. An incomplete configuration is
/// a startup error.
pub const RecoveryPolicy = struct {
    const max_retained_policies = 32;
    const max_retained_config_bytes = 64 * 1024;
    pub const RetainedEntry = struct {
        policy: Policy,
        pin: PolicyPin,
    };
    const RetainedDocument = struct {
        version: u32,
        policy_files: []const []const u8,
    };

    alloc: std.mem.Allocator,
    active: RetainedEntry,
    retained: []const RetainedEntry = &.{},
    provider: OpenSslVerifier,

    pub fn fromEnvironment(alloc: std.mem.Allocator, io: std.Io, environment: *const std.process.Environ.Map) !?RecoveryPolicy {
        const policy_file = environment.get("ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY");
        const library_path = environment.get("ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY");
        const retained_file = environment.get("ANTFLY_NATIVE_RESTORE_RETAINED_MANIFEST_POLICIES");
        if (policy_file == null and library_path == null and retained_file == null) return null;
        const path = policy_file orelse return error.InvalidBackupAttestationPolicy;
        const library = library_path orelse return error.InvalidBackupAttestationPolicy;
        if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupAttestationPolicy;
        const policy = try loadPolicy(alloc, io, path);
        var provider = try OpenSslVerifier.open(library);
        errdefer provider.close();
        const active = try verifiedEntry(&provider, policy);
        const retained = if (retained_file) |file|
            try loadRetained(alloc, io, &provider, file, active)
        else
            &.{};
        return .{ .alloc = alloc, .active = active, .retained = retained, .provider = provider };
    }

    pub fn deinit(self: *RecoveryPolicy) void {
        if (self.retained.len != 0) self.alloc.free(self.retained);
        self.provider.close();
    }

    /// A borrowed view for restore workers. Keep the owning policy and
    /// provider alive until the last request finishes.
    pub const Verification = struct {
        active: *const RetainedEntry,
        retained: []const RetainedEntry = &.{},
        verifier: SlhDsaSha2_256sVerifier,

        /// Fresh admissions use the active policy. Resumed work needs the
        /// exact repository and signers authenticated at admission.
        pub fn select(self: Verification, pinned: ?PolicyPin) !*const Policy {
            return selectPolicy(self.active, self.retained, pinned);
        }
    };

    pub fn verification(self: *RecoveryPolicy) Verification {
        return .{ .active = &self.active, .retained = self.retained, .verifier = self.provider.verifier() };
    }

    fn selectPolicy(active: *const RetainedEntry, retained: []const RetainedEntry, pinned: ?PolicyPin) !*const Policy {
        const required = pinned orelse return &active.policy;
        if (std.meta.eql(required, active.pin)) return &active.policy;
        for (retained) |*entry| {
            if (std.meta.eql(required, entry.pin)) return &entry.policy;
        }
        return error.BackupAttestationPolicyChanged;
    }

    fn verifiedEntry(provider: *OpenSslVerifier, policy: Policy) !RetainedEntry {
        _ = try manifestVerifier(&policy);
        try provider.requirePublicKey(&policy.slhdsa_public_key);
        return .{ .policy = policy, .pin = policy.pin() };
    }

    fn loadRetained(alloc: std.mem.Allocator, io: std.Io, provider: *OpenSslVerifier, manifest_path: []const u8, active: RetainedEntry) ![]const RetainedEntry {
        if (!std.fs.path.isAbsolute(manifest_path)) return error.InvalidBackupAttestationPolicy;
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, manifest_path, alloc, .limited(max_retained_config_bytes));
        defer alloc.free(encoded);
        const document = record_reader.parseFromSlice(RetainedDocument, alloc, encoded, .{}) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidBackupAttestationPolicy,
        };
        defer document.deinit();
        if (document.value.version != 1 or document.value.policy_files.len > max_retained_policies)
            return error.InvalidBackupAttestationPolicy;
        if (document.value.policy_files.len == 0) return &.{};
        const entries = try alloc.alloc(RetainedEntry, document.value.policy_files.len);
        errdefer alloc.free(entries);
        for (document.value.policy_files, 0..) |path, index| {
            if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupAttestationPolicy;
            const entry = try verifiedEntry(provider, try loadPolicy(alloc, io, path));
            try validateRetained(active.pin, entries[0..index], entry.pin);
            entries[index] = entry;
        }
        return entries;
    }

    fn validateRetained(active: PolicyPin, existing: []const RetainedEntry, candidate: PolicyPin) !void {
        if (!std.mem.eql(u8, &candidate.repository_id, &active.repository_id) or candidate.generation >= active.generation)
            return error.InvalidBackupAttestationPolicy;
        for (existing) |entry| {
            if (candidate.generation == entry.pin.generation) return error.InvalidBackupAttestationPolicy;
        }
    }
};

test "backup recovery requires exact retained verifier enrollment" {
    var old: Policy = .{
        .repository_id = @splat(11),
        .generation = 2,
        .mldsa_public_key = @splat(12),
        .slhdsa_public_key = @splat(13),
    };
    var current = old;
    current.generation = 3;
    current.mldsa_public_key[0] ^= 1;
    current.slhdsa_public_key[0] ^= 1;
    const active: RecoveryPolicy.RetainedEntry = .{ .policy = current, .pin = current.pin() };
    const retained = [_]RecoveryPolicy.RetainedEntry{.{ .policy = old, .pin = old.pin() }};
    try RecoveryPolicy.validateRetained(active.pin, &.{}, retained[0].pin);
    try std.testing.expectEqual(@as(u64, 3), (try RecoveryPolicy.selectPolicy(&active, &retained, null)).generation);
    try std.testing.expectEqual(&retained[0].policy, try RecoveryPolicy.selectPolicy(&active, &retained, old.pin()));
    try std.testing.expectError(error.BackupAttestationPolicyChanged, RecoveryPolicy.selectPolicy(&active, &.{}, old.pin()));
    old.slhdsa_public_key[0] ^= 1;
    try std.testing.expectError(error.BackupAttestationPolicyChanged, RecoveryPolicy.selectPolicy(&active, &retained, old.pin()));
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, RecoveryPolicy.validateRetained(active.pin, &retained, old.pin()));
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, RecoveryPolicy.validateRetained(active.pin, &.{}, current.pin()));
    old.repository_id[0] ^= 1;
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, RecoveryPolicy.validateRetained(active.pin, &.{}, old.pin()));
}

pub const max_policy_bytes = 16 * 1024;

const PolicyDocument = struct {
    version: u32,
    repository_id: []const u8,
    generation: u64,
    mldsa_public_key: []const u8,
    slhdsa_public_key: []const u8,
    write_cipher: ?[]const u8 = null,

    fn decode(document: PolicyDocument) !Policy {
        if (document.generation == 0) return error.InvalidBackupAttestationPolicy;
        const repository_id = try decodePolicyHex(32, document.repository_id);
        if (std.mem.allEqual(u8, &repository_id, 0)) return error.InvalidBackupAttestationPolicy;
        return .{
            .repository_id = repository_id,
            .generation = document.generation,
            .mldsa_public_key = try decodePolicyHex(@sizeOf(signing.PqPublicKey), document.mldsa_public_key),
            .slhdsa_public_key = try decodePolicyHex(64, document.slhdsa_public_key),
        };
    }

    fn parse(alloc: std.mem.Allocator, encoded: []const u8) !std.json.Parsed(PolicyDocument) {
        if (encoded.len == 0 or encoded.len > max_policy_bytes) return error.InvalidBackupAttestationPolicy;
        return record_reader.parseFromSlice(PolicyDocument, alloc, encoded, .{}) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => error.InvalidBackupAttestationPolicy,
        };
    }
};

pub fn loadPolicy(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !Policy {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_policy_bytes + 1));
    defer alloc.free(bytes);
    return try parsePolicy(alloc, bytes);
}

pub fn parsePolicy(alloc: std.mem.Allocator, encoded: []const u8) !Policy {
    const parsed = try PolicyDocument.parse(alloc, encoded);
    defer parsed.deinit();
    const document = parsed.value;
    if (document.version != 1 or document.write_cipher != null) return error.InvalidBackupAttestationPolicy;
    return document.decode();
}

/// This launch policy lives outside repository contents and restore state.
/// Its encryption requirement applies to fresh ciphertext only.
pub const PublicationPolicy = struct {
    signers: PolicyPin,
    write_cipher: BackupCipher = .aes256_gcm,

    pub fn load(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !PublicationPolicy {
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_policy_bytes + 1));
        defer alloc.free(encoded);
        return parse(alloc, encoded);
    }

    fn parse(alloc: std.mem.Allocator, encoded: []const u8) !PublicationPolicy {
        const parsed = try PolicyDocument.parse(alloc, encoded);
        defer parsed.deinit();
        const document = parsed.value;
        if (document.version != 2) return error.InvalidBackupAttestationPolicy;
        const write_cipher = BackupCipher.parse(document.write_cipher orelse return error.InvalidBackupAttestationPolicy) catch
            return error.InvalidBackupAttestationPolicy;
        const policy = try document.decode();
        return .{ .signers = policy.pin(), .write_cipher = write_cipher };
    }
};

test "version two publication policy requires a supported cipher and preserves the recovery identity" {
    const a = std.testing.allocator;
    const repository_id = std.fmt.bytesToHex(@as([32]u8, @splat(1)), .lower);
    const mldsa = std.fmt.bytesToHex(@as(signing.PqPublicKey, @splat(2)), .lower);
    const slhdsa = std.fmt.bytesToHex(@as([64]u8, @splat(3)), .lower);
    var document: PolicyDocument = .{
        .version = 1,
        .repository_id = &repository_id,
        .generation = 4,
        .mldsa_public_key = &mldsa,
        .slhdsa_public_key = &slhdsa,
    };
    const options: std.json.Stringify.Options = .{ .emit_null_optional_fields = false };
    const historical = try std.json.Stringify.valueAlloc(a, document, options);
    defer a.free(historical);
    const pin = (try parsePolicy(a, historical)).pin();
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, PublicationPolicy.parse(a, historical));
    document.version = 2;
    const missing = try std.json.Stringify.valueAlloc(a, document, options);
    defer a.free(missing);
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, PublicationPolicy.parse(a, missing));
    document.write_cipher = "aes256";
    const invalid = try std.json.Stringify.valueAlloc(a, document, options);
    defer a.free(invalid);
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, PublicationPolicy.parse(a, invalid));
    document.write_cipher = "aes256-gcm";
    const enrolled = try std.json.Stringify.valueAlloc(a, document, options);
    defer a.free(enrolled);
    try std.testing.expectEqual(PublicationPolicy{ .signers = pin, .write_cipher = .aes256_gcm }, try PublicationPolicy.parse(a, enrolled));
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, parsePolicy(a, enrolled));
}

fn decodePolicyHex(comptime size: usize, hex: []const u8) ![size]u8 {
    if (hex.len != size * 2) return error.InvalidBackupAttestationPolicy;
    for (hex) |ch| {
        if (!std.ascii.isDigit(ch) and (ch < 'a' or ch > 'f'))
            return error.InvalidBackupAttestationPolicy;
    }
    var decoded: [size]u8 = undefined;
    _ = std.fmt.hexToBytes(&decoded, hex) catch return error.InvalidBackupAttestationPolicy;
    return decoded;
}

/// The caller supplies the recovery host's trusted FIPS 205 implementation.
/// Returning an error from either verifier prevents attestation acceptance.
pub const SlhDsaSha2_256sVerifier = struct {
    // The provider can live in a different native owner archive.
    pub const Outcome = enum(u8) { valid, invalid, unavailable };

    context: *anyopaque,
    verify: *const fn (
        *anyopaque,
        *const [64]u8,
        *const [statement_bytes]u8,
        *const [slhdsa_signature_bytes]u8,
    ) callconv(.c) Outcome,
};

/// Optional provider loaded from the recovery host's trusted configuration.
pub const OpenSslVerifier = struct {
    const Key = opaque {};
    const DigestContext = opaque {};
    const Param = extern struct {
        key: ?[*:0]const u8,
        data_type: c_uint,
        data: ?*anyopaque,
        data_size: usize,
        return_size: usize,
    };
    const algorithm = "SLH-DSA-SHA2-256s";

    lib: std.DynLib,
    new_key: *const fn (?*anyopaque, [*:0]const u8, ?[*:0]const u8, [*]const u8, usize) callconv(.c) ?*Key,
    free_key: *const fn (*Key) callconv(.c) void,
    new_context: *const fn () callconv(.c) ?*DigestContext,
    free_context: *const fn (*DigestContext) callconv(.c) void,
    verify_init: *const fn (*DigestContext, ?*?*anyopaque, ?[*:0]const u8, ?*anyopaque, ?[*:0]const u8, *Key, [*]const Param) callconv(.c) c_int,
    digest_verify: *const fn (*DigestContext, [*]const u8, usize, [*]const u8, usize) callconv(.c) c_int,
    octet_param: *const fn ([*:0]const u8, *anyopaque, usize) callconv(.c) Param,

    pub fn open(path: []const u8) !OpenSslVerifier {
        if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupAttestationProviderPath;
        var lib = std.DynLib.open(path) catch return error.BackupAttestationProviderUnavailable;
        errdefer lib.close();
        return .{
            .lib = lib,
            .new_key = try lookup(&lib, "new_key", "EVP_PKEY_new_raw_public_key_ex"),
            .free_key = try lookup(&lib, "free_key", "EVP_PKEY_free"),
            .new_context = try lookup(&lib, "new_context", "EVP_MD_CTX_new"),
            .free_context = try lookup(&lib, "free_context", "EVP_MD_CTX_free"),
            .verify_init = try lookup(&lib, "verify_init", "EVP_DigestVerifyInit_ex"),
            .digest_verify = try lookup(&lib, "digest_verify", "EVP_DigestVerify"),
            .octet_param = try lookup(&lib, "octet_param", "OSSL_PARAM_construct_octet_string"),
        };
    }

    fn lookup(lib: *std.DynLib, comptime field: []const u8, name: [:0]const u8) !@FieldType(OpenSslVerifier, field) {
        return lib.lookup(@FieldType(OpenSslVerifier, field), name) orelse error.BackupAttestationProviderUnavailable;
    }

    pub fn close(self: *OpenSslVerifier) void {
        self.lib.close();
        self.* = undefined;
    }

    fn requirePublicKey(self: *OpenSslVerifier, public_key: *const [64]u8) !void {
        const key = self.new_key(null, algorithm, null, public_key, public_key.len) orelse
            return error.BackupAttestationProviderUnavailable;
        self.free_key(key);
    }

    pub fn verifier(self: *OpenSslVerifier) SlhDsaSha2_256sVerifier {
        return .{ .context = self, .verify = verifySlh };
    }

    fn verifySlh(
        context: *anyopaque,
        public_key: *const [64]u8,
        statement: *const [statement_bytes]u8,
        signature: *const [slhdsa_signature_bytes]u8,
    ) callconv(.c) SlhDsaSha2_256sVerifier.Outcome {
        const self: *OpenSslVerifier = @ptrCast(@alignCast(context));
        const key = self.new_key(null, algorithm, null, public_key, public_key.len) orelse
            return .unavailable;
        defer self.free_key(key);
        const digest_context = self.new_context() orelse return .unavailable;
        defer self.free_context(digest_context);
        var domain = signature_context.*;
        const params = [_]Param{
            self.octet_param("context-string", &domain, domain.len),
            std.mem.zeroes(Param),
        };
        if (self.verify_init(digest_context, null, null, null, null, key, &params) != 1)
            return .unavailable;
        return if (self.digest_verify(digest_context, signature, signature.len, statement, statement.len) == 1) .valid else .invalid;
    }
};

pub fn encodeSignatureSet(
    mldsa: *const [mldsa_signature_bytes]u8,
    slhdsa: *const [slhdsa_signature_bytes]u8,
) [signature_set_bytes]u8 {
    var result: [signature_set_bytes]u8 = undefined;
    result[0..format.len].* = format.*;
    result[format.len..][0..mldsa_signature_bytes].* = mldsa.*;
    result[format.len + mldsa_signature_bytes ..].* = slhdsa.*;
    return result;
}

pub fn verify(
    policy: *const Policy,
    canonical_manifest: []const u8,
    encoded: []const u8,
    slhdsa: SlhDsaSha2_256sVerifier,
) !void {
    return verifyStatement(policy, &(try policy.statement(canonical_manifest)), encoded, slhdsa);
}

// The repository policy pins both independent signers. Reuse only the
// signature codec, without any root enrollment or classical fallback.
fn manifestVerifier(policy: *const Policy) !signing.PqVerifier {
    return signing.PqVerifier.init(&policy.mldsa_public_key, signature_context) catch
        return error.InvalidBackupAttestationPolicy;
}

pub fn verifyStatement(
    policy: *const Policy,
    statement: *const [statement_bytes]u8,
    encoded: []const u8,
    slhdsa: SlhDsaSha2_256sVerifier,
) !void {
    if (encoded.len != signature_set_bytes or !std.mem.startsWith(u8, encoded, format))
        return error.InvalidBackupAttestation;
    const verifier = try manifestVerifier(policy);
    verifier.verify(statement, encoded[format.len..][0..mldsa_signature_bytes]) catch
        return error.InvalidBackupAttestation;
    switch (slhdsa.verify(
        slhdsa.context,
        &policy.slhdsa_public_key,
        statement,
        encoded[format.len + mldsa_signature_bytes ..][0..slhdsa_signature_bytes],
    )) {
        .valid => {},
        .invalid => return error.InvalidBackupAttestation,
        .unavailable => return error.BackupAttestationProviderUnavailable,
    }
}

test "backup attestation binds both signers to the repository, policy and manifest" {
    const Stub = struct {
        calls: usize = 0,
        available: bool = true,

        fn verifySlh(
            context: *anyopaque,
            key: *const [64]u8,
            statement: *const [statement_bytes]u8,
            signature: *const [slhdsa_signature_bytes]u8,
        ) callconv(.c) SlhDsaSha2_256sVerifier.Outcome {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.calls += 1;
            if (!self.available) return .unavailable;
            if (key[0] != 2 or statement[format.len] != 1 or signature[0] != 3)
                return .invalid;
            return .valid;
        }
    };
    const pair = try MLDSA87.KeyPair.generateDeterministic(@splat(7));
    const policy: Policy = .{
        .repository_id = @splat(1),
        .generation = 42,
        .mldsa_public_key = pair.public_key.toBytes(),
        .slhdsa_public_key = @splat(2),
    };
    const a = std.testing.allocator;
    var environment = std.process.Environ.Map.init(a);
    defer environment.deinit();
    try std.testing.expect((try RecoveryPolicy.fromEnvironment(a, std.testing.io, &environment)) == null);
    try environment.put("ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY", "relative.json");
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, RecoveryPolicy.fromEnvironment(a, std.testing.io, &environment));
    try environment.put("ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY", "/trusted/libcrypto.so");
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, RecoveryPolicy.fromEnvironment(a, std.testing.io, &environment));

    const repository_hex = std.fmt.bytesToHex(policy.repository_id, .lower);
    const mldsa_hex = std.fmt.bytesToHex(policy.mldsa_public_key, .lower);
    const slhdsa_hex = std.fmt.bytesToHex(policy.slhdsa_public_key, .lower);
    const policy_document = try std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .repository_id = repository_hex[0..],
        .generation = policy.generation,
        .mldsa_public_key = mldsa_hex[0..],
        .slhdsa_public_key = slhdsa_hex[0..],
    }, .{});
    defer a.free(policy_document);
    try std.testing.expectEqualDeep(policy, try parsePolicy(a, policy_document));
    const unknown_field = try std.fmt.allocPrint(a, "{{\"openssl_library\":\"/untrusted.so\",{s}", .{policy_document[1..]});
    defer a.free(unknown_field);
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, parsePolicy(a, unknown_field));
    const duplicate_version = try std.fmt.allocPrint(a, "{{\"version\":1,{s}", .{policy_document[1..]});
    defer a.free(duplicate_version);
    try std.testing.expectError(error.InvalidBackupAttestationPolicy, parsePolicy(a, duplicate_version));

    const manifest = "{\"schema_version\":2}";
    const statement = try policy.statement(manifest);
    const signature = try pair.signWithContext(&statement, null, signature_context);
    const slhdsa: [slhdsa_signature_bytes]u8 = @splat(3);
    var encoded = encodeSignatureSet(&signature.toBytes(), &slhdsa);
    var stub: Stub = .{};
    const verifier: SlhDsaSha2_256sVerifier = .{ .context = &stub, .verify = Stub.verifySlh };
    try verify(&policy, manifest, &encoded, verifier);
    try std.testing.expectEqual(1, stub.calls);

    // Deliberately reuse the fixture key to isolate domain separation.
    const root: signing.PqIdentity = .{
        .root_incarnation = 1,
        .seed = @splat(7),
        .key_id = signing.pqKeyId(&policy.mldsa_public_key),
    };
    const family = @import("../metadata/detached_proof.zig").Family.source_apply;
    const wrong_context = try family.signRaw(&root, &statement);
    try family.verifyRaw(&policy.mldsa_public_key, &statement, &wrong_context);
    try std.testing.expectError(error.Forbidden, family.verifyRaw(&policy.mldsa_public_key, &statement, &signature.toBytes()));
    const wrong_set = encodeSignatureSet(&wrong_context, &slhdsa);
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&policy, manifest, &wrong_set, verifier));
    try std.testing.expectEqual(1, stub.calls);

    try std.testing.expectError(error.InvalidBackupAttestation, verify(&policy, "other manifest", &encoded, verifier));
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&policy, manifest, encoded[0 .. encoded.len - 1], verifier));

    var changed = policy;
    changed.repository_id[0] ^= 1;
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&changed, manifest, &encoded, verifier));
    changed = policy;
    changed.generation += 1;
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&changed, manifest, &encoded, verifier));
    changed = policy;
    changed.slhdsa_public_key[0] ^= 1;
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&changed, manifest, &encoded, verifier));
    const unrelated = try MLDSA87.KeyPair.generateDeterministic(@splat(8));
    changed = policy;
    changed.mldsa_public_key = unrelated.public_key.toBytes();
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&changed, manifest, &encoded, verifier));
    try std.testing.expectEqual(1, stub.calls);

    encoded[format.len + mldsa_signature_bytes] ^= 1;
    try std.testing.expectError(error.InvalidBackupAttestation, verify(&policy, manifest, &encoded, verifier));
    try std.testing.expectEqual(2, stub.calls);
    stub.available = false;
    try std.testing.expectError(error.BackupAttestationProviderUnavailable, verify(&policy, manifest, &encoded, verifier));
}
