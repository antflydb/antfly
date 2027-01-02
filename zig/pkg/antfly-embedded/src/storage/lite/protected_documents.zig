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

//! Dedicated Lite tables with a managed document string or relational bytea
//! column. Each file purpose fences generic SQL, document, index and backup
//! access. The private value and public fields share the native row commit.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const db = @import("connection.zig");
const RequestContext = @import("../../api/operation.zig").RequestContext;
const record = @import("../../common/secret_record.zig");
const contract = @import("../../common/secret_contract.zig");
pub const principal_authority = @import("../../usermgr/row_policy_authority.zig");
pub const Keyring = @import("../../common/secret_keyring.zig").Keyring;
const roles = principal_authority;
const fs = @import("antfly_runtime_fs").fs_paths;
const A = std.mem.Allocator;
const value_suite: record.Cipher = .aes256_gcm;
const Cipher = std.crypto.aead.aes_gcm.Aes256Gcm;
const FileCipher = @import("file_cipher.zig").FileCipher;
const field_domain = "antfly/lite/aes256-gcm/managed-value/v1";
const ManagedKeyEnvelope = record.KeyEnvelope(@sizeOf(record.DataKey), error.CorruptInput);
const Sha = std.crypto.hash.sha2.Sha256;
const salt_len = FileCipher.salt_len;
pub const field_overhead = salt_len + Cipher.tag_length;
const CopyWork = @import("protected_copy.zig").Work;
const max_document = 256 * 1024;

pub const DependencyReport = struct {
    allocator: A,
    bytes: ?[]u8 = null,
};

pub const GenerationKeyDependencies = struct {
    file_id: [16]u8,
    file_cipher: @import("file_cipher.zig").Suite,
    file_wrapping_key_id: []const u8,
    field_wrapping_key_id: []const u8,
    file_envelope_sha256: ?[32]u8 = null,

    pub fn jsonStringify(self: GenerationKeyDependencies, writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "file_id", "file_cipher", "file_wrapping_key_id", "field_wrapping_key_id" }) |field| {
            try writer.objectField(field);
            try writer.write(@field(self, field));
        }
        if (self.file_envelope_sha256) |digest| {
            try writer.objectField("file_envelope_sha256");
            try writer.write(digest);
        }
        try writer.endObject();
    }
};
const max_string = 64 * 1024;
const envelope_prefix = "AFPV1.";
pub const column_schema = @import("protected_column_schema.zig");
const ColumnSchema = column_schema;
pub const column_values = @import("protected_column_values.zig");

pub const definition = @import("protected_table_definition.zig");
pub const document_filter = @import("protected_document_filter.zig");
pub const Policy = definition.Policy;
pub const SqlLimits = @import("protected_column_sql.zig").Limits;

const QueryBudget = @import("../../sql/memory_budget.zig");

/// Per point read, set by the trusted owner. The grant cannot raise it.
pub const DocumentLimits = struct {
    const maximum = @import("../../sql/resource_limits.zig").default_memory_bytes;
    memory_bytes: usize = maximum,
    /// All selected plaintext and one decoded envelope, including its
    /// salt and tag. Zero allows public reads without opening any value.
    decryption_bytes: usize = maximum,

    pub fn validate(self: DocumentLimits) !void {
        if (self.memory_bytes == 0 or self.memory_bytes > maximum or self.decryption_bytes > maximum)
            return error.InvalidArgument;
    }
};

/// Only the local caller receives these counters. No paths, values or
/// sizes of unselected fields appear in the report.
pub const DocumentWork = struct {
    primary_lookups: usize = 0,
    matched: bool = false,
    decryption_bytes: usize = 0,
    decrypted_cells: usize = 0,
    result_bytes: usize = 0,
};

const key_policy = @import("../../common/primary_key_policy.zig");
pub const Replica = key_policy.ManagedTableReplica;

const enrollment_record = "\x00antfly/protected-table/enrollment/v1";
/// Catalog reservation and installed receipts use independent MAC domains.
pub const EnrollmentReservation = struct {
    file_id: [16]u8,
    tag: [32]u8,

    installed_digest: [32]u8,

    pub fn confirm(self: EnrollmentReservation, receipt: EnrollmentReceipt) !void {
        if (!std.mem.eql(u8, &self.file_id, &receipt.file_id)) return error.Forbidden;
        const proof: key_policy.ManagedFileProof = .{ .file_id = receipt.file_id, .tag = receipt.tag };
        if (!std.crypto.timing_safe.eql([32]u8, self.installed_digest, proof.installedDigest())) return error.Forbidden;
    }

    pub fn create(a: A, io: std.Io, policy: Policy, issuer: []const u8, schema: ?[]const u8, secret: []const u8) !EnrollmentReservation {
        return createForOwner(a, io, policy, issuer, schema, secret, null);
    }

    pub fn createForOwner(a: A, io: std.Io, policy: Policy, issuer: []const u8, schema: ?[]const u8, secret: []const u8, replica: ?Replica) !EnrollmentReservation {
        if (secret.len < 32) return error.Forbidden;
        var file_id: [16]u8 = undefined;
        try io.randomSecure(&file_id);
        const description = try std.json.Stringify.valueAlloc(a, policy, .{});
        defer a.free(description);
        const binding = try bindingForOwner(policy, description, issuer, schema, replica);
        const expected = try key_policy.ManagedFileExpectation.init(secret, binding, file_id);
        return .{ .file_id = file_id, .tag = enrollmentTag(.reservation, secret, binding, file_id), .installed_digest = expected.installed_digest };
    }
};

pub const EnrollmentReceipt = struct {
    file_id: [16]u8,
    tag: [32]u8,

    pub fn expectedForEmbedded(a: A, policy: Policy, issuer: []const u8, schema: ?[]const u8, secret: []const u8, file_id: [16]u8) !EnrollmentReceipt {
        if (secret.len < 32) return error.Forbidden;
        const description = try std.json.Stringify.valueAlloc(a, policy, .{});
        defer a.free(description);
        const binding = try bindingForOwner(policy, description, issuer, schema, null);
        return .{ .file_id = file_id, .tag = signEnrollment(secret, binding, file_id) };
    }

    pub fn verify(self: EnrollmentReceipt, a: A, policy: Policy, issuer: []const u8, schema: ?[]const u8, secret: []const u8) !void {
        return self.verifyForOwner(a, policy, issuer, schema, secret, null);
    }

    pub fn verifyForOwner(self: EnrollmentReceipt, a: A, policy: Policy, issuer: []const u8, schema: ?[]const u8, secret: []const u8, replica: ?Replica) !void {
        if (secret.len < 32) return error.Forbidden;
        const description = try std.json.Stringify.valueAlloc(a, policy, .{});
        defer a.free(description);
        try self.verifyBinding(secret, try bindingForOwner(policy, description, issuer, schema, replica));
    }

    fn verifyBinding(self: EnrollmentReceipt, secret: []const u8, binding: [32]u8) !void {
        const proof: key_policy.ManagedFileProof = .{ .file_id = self.file_id, .tag = self.tag };
        try proof.verify(.installed, secret, binding);
    }
};

fn signEnrollment(secret: []const u8, binding: [32]u8, file_id: [16]u8) [32]u8 {
    return enrollmentTag(.installed, secret, binding, file_id);
}

const enrollmentTag = key_policy.ManagedFileProof.tagFor;

fn bindingForOwner(policy: Policy, description: []const u8, issuer: []const u8, schema: ?[]const u8, replica: ?Replica) ![32]u8 {
    return bindOwnerPolicy(policy, key_policy.managedTablePolicyDigest(description, issuer, schema), replica);
}

fn bindOwnerPolicy(policy: Policy, base: [32]u8, replica: ?Replica) ![32]u8 {
    if (replica) |owner| {
        if (policy.proof_binding == null) return error.InvalidProtectedFieldPolicy;
        return owner.bindFile(policy.table_id, policy.id, base);
    }
    return base;
}

/// The host owns the providers and live principal revision for the handle's
/// lifetime. The signing secret and immutable policy are copied at open.
pub const Config = struct {
    policy: Policy,
    issuer: []const u8,
    /// Authenticates physical enrollment and privileged key operations.
    signing_secret: []const u8,
    /// A separate row-grant verifier when supplied by the owner.
    grant_secret: ?[]const u8 = null,
    auth_revision: *const std.atomic.Value(u64),
    /// Live SQL ACL/membership epoch of the authenticated catalog. Required by
    /// relational handles. The immutable enrollment epoch is its lower bound.
    sql_catalog_epoch: ?*const std.atomic.Value(u64) = null,
    /// Local query admission only. Never included in a policy commitment,
    /// backup, replication request, or signed read grant.
    sql_limits: SqlLimits = .{},
    document_limits: DocumentLimits = .{},
    file_keys: record.KeyProvider,
    field_keys: ?record.KeyProvider,
    replica: ?Replica = null,
    file_cipher: ?@import("file_cipher.zig").Suite = null,
    file_wrapping_key_id: ?[]const u8 = null,
    provision_field_wrapping_key_id: ?[]const u8 = null,
    enrolled_file_id: ?[16]u8 = null,
    enrollment: union(enum) { issue, reserved: EnrollmentReservation, confirmed: [32]u8 } = .issue,

    /// Statement admission takes the catalog epoch from the SQL ACL snapshot
    /// that supplied the roles. Recheck it against the live catalog at use.
    pub fn sqlPrincipalScope(self: Config, access: roles.Access, admitted_epoch: u64) !roles.Scope {
        const current = self.sql_catalog_epoch orelse return error.InvalidProtectedColumnPolicy;
        if (current.load(.acquire) != admitted_epoch or admitted_epoch < self.policy.catalog_epoch) return error.Forbidden;
        var scope = self.policy.principalScope(access);
        scope.catalog_epoch = admitted_epoch;
        return scope;
    }
};

/// Providers and wrapping-key IDs from the authorized successor plan.
pub const ReplicaCheckpointKeys = struct {
    file: record.KeyProvider,
    field: record.KeyProvider,
    file_key_id: []const u8,
    field_key_id: []const u8,
};

pub const ReplicaCheckpointWrappingIds = struct {
    file: []const u8,
    field: []const u8,
};

pub fn validateEnrollment(a: A, io: std.Io, config: Config, schema: ?[]const u8) !void {
    if (config.field_keys == null) return error.ProtectedFieldKeyRequired;
    const state = try State.allocate(a, io, config, schema);
    state.destroy();
}

/// Verify the concrete destination and round-trip the exact key before
/// publishing either a field-key or a file-scope rotation.
fn wrapForRotation(owner: ManagedKeyEnvelope, a: A, io: std.Io, key: *const record.DataKey, target: []const u8) !record.SealedEnvelope {
    const issued = try owner.wrapTracked(a, io, key);
    errdefer a.free(issued.encoded);
    if (!std.mem.eql(u8, issued.dependency.key_id, target)) return error.InvalidArgument;
    try owner.verifyIssued(issued, key);
    return issued;
}

const FileKeys = struct {
    provider: record.KeyProvider,
    io: std.Io,
    binding: [32]u8,
    relational: bool,
    rotation_key_id: ?[]const u8 = null,
    enrolled_file_id: ?[16]u8 = null,

    fn scopeEnvelope(self: *FileKeys, id: record.Identity, buffer: []u8) !ManagedKeyEnvelope {
        return .{ .provider = self.provider, .identity = try self.expected(id, buffer) };
    }

    fn label(self: *FileKeys) []const u8 {
        return if (self.relational) "protected-column-v2" else "protected-document-v2";
    }

    fn expected(self: *FileKeys, id: record.Identity, buffer: []u8) !record.Identity {
        if (id.revision != 1 or id.key.len != 32) return error.InvalidProtectedFieldPolicy;
        const Suite = @import("file_cipher.zig").Suite;
        if (!std.mem.eql(u8, id.scope, Suite.aes256_gcm.keyScope())) return error.InvalidProtectedFieldPolicy;
        const revision: u64 = 2;
        if (self.enrolled_file_id) |file_id| {
            const required = std.fmt.bytesToHex(file_id, .lower);
            if (!std.mem.eql(u8, id.key, &required)) return error.InvalidProtectedFieldPolicy;
        }
        const scope = if (self.relational) "antfly/lite/protected-column-file/v2" else "antfly/lite/protected-document-file/v2";
        return .{ .scope = scope, .key = try std.fmt.bufPrint(buffer, "{x}/{s}", .{ &self.binding, id.key }), .revision = revision };
    }

    fn wrap(ptr: *anyopaque, a: A, id: record.Identity, key: *const record.DataKey) !record.WrappedKey {
        const self: *FileKeys = @ptrCast(@alignCast(ptr));
        var buf: [97]u8 = undefined;
        const owner = try self.scopeEnvelope(id, &buf);
        const issued = if (self.rotation_key_id) |target|
            try wrapForRotation(owner, a, self.io, key, target)
        else
            try owner.wrapTracked(a, self.io, key);
        errdefer a.free(issued.encoded);
        return .{ .key_id = try std.fmt.allocPrint(a, "{s}/{x}", .{ self.label(), &self.binding }), .bytes = issued.encoded };
    }

    fn unwrap(ptr: *anyopaque, id: record.Identity, key_id: []const u8, wrapped: []const u8, key: *record.DataKey) !void {
        const self: *FileKeys = @ptrCast(@alignCast(ptr));
        var buf: [97]u8 = undefined;
        var id_buf: [96]u8 = undefined;
        const expected_id = try std.fmt.bufPrint(&id_buf, "{s}/{x}", .{ self.label(), &self.binding });
        if (!std.mem.eql(u8, key_id, expected_id)) return error.InvalidProtectedFieldPolicy;
        if (self.rotation_key_id) |target| if (!std.mem.eql(u8, (try record.decode(wrapped)).key_id, target)) return error.InvalidProtectedFieldPolicy;
        const owner = try self.scopeEnvelope(id, &buf);
        _ = try owner.unlock(wrapped, key);
    }

    fn scoped(self: *FileKeys) record.KeyProvider {
        return .{ .ptr = self, .wrapping = .scoped, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
};

fn protectedFieldScope(relational: bool) []const u8 {
    return if (relational) "antfly/protected-column/field-key/v1" else "antfly/protected-document/field-key/v1";
}

fn protectedFieldCatalogKey(relational: bool) []const u8 {
    return if (relational) "\x00antfly/protected-column/field-key/v1" else "\x00antfly/protected-document/field-key/v1";
}

fn fieldIdentityId(scope: []const u8, binding: [32]u8, file_id: [16]u8) [64]u8 {
    var hash = Sha.init(.{});
    hash.update(scope);
    hash.update("\x00");
    hash.update(&binding);
    hash.update(&file_id);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

pub const ReplicaKeyAudit = struct {
    binding: [32]u8,
    file_id: [16]u8,
    relational: bool,
    file_keys: record.KeyProvider,
    field_keys: record.KeyProvider,
};

/// Read only after the generation has authenticated both file key layers.
/// The scope key identifier borrows the generation envelope.
const FileProtection = struct {
    dependency: record.KeyDependency,
    envelope_cipher: record.Cipher,

    fn fromAuthenticated(envelope: []const u8) !FileProtection {
        const outer = try record.decode(envelope);
        return .{
            .dependency = try record.KeyDependency.fromAuthenticated(envelope, .scoped),
            .envelope_cipher = outer.cipher,
        };
    }
};

fn envelopeDigest(bytes: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    Sha.hash(bytes, &digest, .{});
    return digest;
}

pub const ReplicaKeyEvidence = struct {
    file_envelope_sha256: [32]u8,
    field_envelope_sha256: [32]u8,
    file: record.KeyDependency,
    field: record.KeyDependency,
    file_envelope_cipher: record.Cipher,
    field_value_cipher: record.Cipher,
    file_cipher: @import("file_cipher.zig").Suite,

    pub fn deinit(self: ReplicaKeyEvidence, a: A) void {
        self.file.free(a);
        self.field.free(a);
    }
};

/// Open the enrolled replica file read-only and authenticate both wrappers.
/// The operator provides the owner binding and file ID from trusted metadata.
/// Report authenticated envelope digests for reconciliation without disclosing key material.
pub fn auditReplicaKeys(a: A, io: std.Io, path: []const u8, input: ReplicaKeyAudit) !ReplicaKeyEvidence {
    const native = @import("native.zig");
    var scoped: FileKeys = .{
        .io = io,
        .provider = input.file_keys,
        .binding = input.binding,
        .relational = input.relational,
        .enrolled_file_id = input.file_id,
    };
    var file = try native.NativeFile.openClosedCopyWithIo(a, io, path, scoped.scoped());
    defer file.close();
    var generation = (try file.captureGenerationKey(a)) orelse return error.LiteFileKeyRequired;
    defer generation.deinit(a);
    if (!std.mem.eql(u8, &generation.cipher.file_id, &input.file_id)) return error.InvalidProtectedFieldPolicy;

    const field = (try file.getCatalogRecordAlloc(a, protectedFieldCatalogKey(input.relational))) orelse
        return error.ProtectedFieldKeyRequired;
    defer a.free(field);
    const scope = protectedFieldScope(input.relational);
    const id = fieldIdentityId(scope, input.binding, input.file_id);
    const owner: ManagedKeyEnvelope = .{ .provider = input.field_keys, .identity = .{ .scope = scope, .key = &id, .revision = 1 } };
    var material: record.DataKey = undefined;
    defer std.crypto.secureZero(u8, &material);
    const view = try owner.unlock(field, &material);
    const protection = try FileProtection.fromAuthenticated(generation.envelope);
    const file_dependency = try protection.dependency.dupe(a);
    errdefer file_dependency.free(a);
    return .{
        .file_envelope_sha256 = envelopeDigest(generation.envelope),
        .field_envelope_sha256 = envelopeDigest(field),
        .file = file_dependency,
        .field = try view.dupe(a),
        .file_cipher = generation.cipher.suite,
        .file_envelope_cipher = protection.envelope_cipher,
        .field_value_cipher = value_suite,
    };
}

/// Maintenance can transfer key custody. A row-level read, write, or
/// decrypt credential cannot authorize it.
pub fn requireOperator(secret: []const u8, supplied: []const u8) !void {
    if (supplied.len < 32 or supplied.len > 4096) return error.Forbidden;
    var expected: [32]u8 = undefined;
    var actual: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &expected);
    defer std.crypto.secureZero(u8, &actual);
    Sha.hash(secret, &expected, .{});
    Sha.hash(supplied, &actual, .{});
    if (!std.crypto.timing_safe.eql([32]u8, expected, actual)) return error.Forbidden;
}

const State = struct {
    alloc: A,
    io: std.Io,
    arena: std.heap.ArenaAllocator,
    config: Config,
    file_keys: FileKeys,
    policy_digest: [32]u8 = undefined,
    connection: db.Connection = undefined,
    field_id: [64]u8 = undefined,
    frozen: std.atomic.Value(bool) = .init(false),
    wrapped: []u8 = &.{},
    // Borrowed from wrapped. The enclosing Lite catalog authenticates
    // membership even on a public-only mount. Recovery still requires
    // verifying the field key through the independent field provider.
    field_dependency: ?record.KeyDependency = null,
    mutex: std.Io.Mutex = .init,
    rekey_mutex: std.Io.Mutex = .init,
    rekey_fence_sync_pending: bool = false,
    pruned_conditional_outcomes_through: u64 = 0,
    field_key: ?record.DataKey = null,
    column_schema: ?ColumnSchema.Schema = null,
    schema_bytes: ?[]const u8 = null,

    fn allocate(a: A, io: std.Io, cfg: Config, schema: ?[]const u8) !*State {
        try cfg.sql_limits.validate();
        try cfg.document_limits.validate();
        if (cfg.signing_secret.len < 32 or cfg.auth_revision.load(.acquire) == 0) return error.InvalidProtectedFieldPolicy;
        if (cfg.grant_secret) |grant_key| {
            if (grant_key.len < 32 or grant_key.len > 4096 or std.mem.eql(u8, grant_key, cfg.signing_secret))
                return error.InvalidProtectedFieldPolicy;
        }
        const state = try a.create(State);
        errdefer a.destroy(state);
        state.* = .{ .alloc = a, .io = io, .arena = .init(a), .config = cfg, .file_keys = .{ .provider = cfg.file_keys, .io = io, .binding = undefined, .relational = schema != null, .enrolled_file_id = cfg.enrolled_file_id } };
        errdefer state.arena.deinit();
        const scratch = state.arena.allocator();
        if (state.config.sql_limits.encrypted_spill) |*spill| spill.directory = try scratch.dupe(u8, spill.directory);
        if (cfg.file_wrapping_key_id) |id| {
            state.config.file_wrapping_key_id = try scratch.dupe(u8, id);
            state.file_keys.rotation_key_id = state.config.file_wrapping_key_id;
        }
        if (cfg.provision_field_wrapping_key_id) |id| state.config.provision_field_wrapping_key_id = try scratch.dupe(u8, id);
        state.column_schema = try (definition.Definition{ .issuer = cfg.issuer, .policy = cfg.policy, .relational_schema = schema }).validate(scratch);
        const description = try std.json.Stringify.valueAlloc(scratch, cfg.policy, .{});
        state.config.policy = try record_reader.parseFromSliceLeaky(Policy, scratch, description, .{ .allocate = .alloc_always });
        state.config.issuer = try scratch.dupe(u8, cfg.issuer);
        if (schema) |bytes| {
            const live_epoch = cfg.sql_catalog_epoch orelse return error.InvalidProtectedColumnPolicy;
            if (live_epoch.load(.acquire) < cfg.policy.catalog_epoch) return error.InvalidProtectedColumnPolicy;
            state.schema_bytes = try scratch.dupe(u8, bytes);
        }
        if (cfg.replica != null and cfg.enrollment == .issue) return error.InvalidProtectedFieldPolicy;
        if (cfg.replica != null) {
            const enrolled_cipher = if (cfg.policy.file_cipher) |cipher| cipher.suite() else null;
            if (cfg.file_cipher != enrolled_cipher) return error.InvalidProtectedFieldPolicy;
        }
        state.policy_digest = key_policy.managedTablePolicyDigest(description, cfg.issuer, schema);
        state.file_keys.binding = try bindOwnerPolicy(cfg.policy, state.policy_digest, cfg.replica);
        if (cfg.enrollment == .reserved) {
            if (cfg.enrolled_file_id != null) return error.InvalidProtectedFieldPolicy;
            const reserved = cfg.enrollment.reserved;
            const tag = enrollmentTag(.reservation, cfg.signing_secret, state.file_keys.binding, reserved.file_id);
            if (!std.crypto.timing_safe.eql([32]u8, tag, reserved.tag)) return error.Forbidden;
            const expected = try key_policy.ManagedFileExpectation.init(cfg.signing_secret, state.file_keys.binding, reserved.file_id);
            if (!std.crypto.timing_safe.eql([32]u8, reserved.installed_digest, expected.installed_digest)) return error.Forbidden;
            state.file_keys.enrolled_file_id = reserved.file_id;
        }
        if (cfg.enrollment == .confirmed) {
            const receipt: EnrollmentReceipt = .{ .file_id = cfg.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy, .tag = cfg.enrollment.confirmed };
            try receipt.verifyBinding(cfg.signing_secret, state.file_keys.binding);
        }
        const signing = try scratch.dupe(u8, cfg.signing_secret);
        errdefer std.crypto.secureZero(u8, signing);
        state.config.signing_secret = signing;
        state.config.grant_secret = if (cfg.grant_secret) |grant_key| try scratch.dupe(u8, grant_key) else null;
        return state;
    }

    fn destroy(self: *State) void {
        self.alloc.free(self.wrapped);
        if (self.field_key) |*key| std.crypto.secureZero(u8, key);
        std.crypto.secureZero(u8, @constCast(self.config.signing_secret));
        if (self.config.grant_secret) |grant_key| std.crypto.secureZero(u8, @constCast(grant_key));
        self.arena.deinit();
        self.alloc.destroy(self);
    }

    fn setFileIdentity(self: *State) !void {
        const cipher = self.connection.backend.native_docstore.?.file.page_cipher orelse return error.InvalidProtectedFieldPolicy;
        self.field_id = fieldIdentityId(self.keyScope(), self.file_keys.binding, cipher.file_id);
        // Pin the staged file before publishing its path. Reopening after
        // rename must prove control of this same physical file.
        self.config.enrolled_file_id = cipher.file_id;
        self.file_keys.enrolled_file_id = cipher.file_id;
    }

    fn keyScope(self: *State) []const u8 {
        return protectedFieldScope(self.column_schema != null);
    }

    fn catalogKey(self: *State) []const u8 {
        return protectedFieldCatalogKey(self.column_schema != null);
    }

    fn keyIdentity(self: *State) record.Identity {
        return .{ .scope = self.keyScope(), .key = &self.field_id, .revision = 1 };
    }

    fn authorized(self: *State, token: []const u8, access: roles.Access, decrypt: bool) !void {
        _ = try self.admit(token, access, decrypt);
    }

    const FieldMask = std.StaticBitSet(definition.max_protected_fields);

    pub const Grant = struct {
        access: roles.Access,
        decrypted_fields: FieldMask = .empty,
        readable_indexes: ColumnSchema.IndexMask = .empty,
        revision: u64,
        epoch: u64,
        expires: i64,
        principal_instance: ?[16]u8 = null,

        fn requirePrincipal(self: Grant, expected: [16]u8) !void {
            const actual = self.principal_instance orelse return error.Forbidden;
            if (!std.crypto.timing_safe.eql([16]u8, actual, expected)) return error.Forbidden;
        }

        pub fn check(self: Grant, state: *State) !void {
            const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
            if (self.revision != state.config.auth_revision.load(.acquire) or self.expires < now or self.expires > now +| roles.ttl_seconds)
                return error.Forbidden;
            if (state.column_schema != null and self.epoch != state.config.sql_catalog_epoch.?.load(.acquire)) return error.Forbidden;
            if (self.access == .write and state.frozen.load(.acquire)) return error.FileBusy;
        }
    };

    pub fn admit(self: *State, token: []const u8, access: roles.Access, decrypt: bool) !Grant {
        var verified = try self.admitVerified(token, access, decrypt, false);
        defer verified.proof.deinit();
        return verified.grant;
    }

    const VerifiedGrant = struct {
        grant: Grant,
        proof: std.json.Parsed(roles.Payload),
    };

    // Keep the signed selection alive only for an owner projecting its point
    // reply. No borrowed paths or principal data escape in a retained Grant.
    fn admitVerified(self: *State, token: []const u8, access: roles.Access, decrypt: bool, project_document: bool) !VerifiedGrant {
        const p = self.config.policy;
        const now = @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s);
        var scope = p.principalScope(access);
        if (self.column_schema != null) {
            scope.catalog_epoch = self.config.sql_catalog_epoch.?.load(.acquire);
            if (scope.catalog_epoch < p.catalog_epoch) return error.Forbidden;
        }
        var proof = try roles.verify(self.alloc, self.config.grant_secret orelse self.config.signing_secret, self.config.issuer, scope, @intCast(now), token);
        errdefer proof.deinit();
        const user = proof.value;
        if (user.purpose != .ordinary or user.policy_principal != null or user.setting_principal != null)
            return error.Forbidden;
        if (user.document_projection.len != 0 and (self.column_schema != null or (!decrypt and !project_document))) return error.Forbidden;
        if (user.document_filter_json != null and (self.column_schema != null or !project_document)) return error.Forbidden;
        if (user.sql_projection != null and (self.column_schema == null or !decrypt)) return error.Forbidden;
        const grants = if (self.column_schema != null) user.sql_roles else user.roles;
        if (!hasRole(grants, if (access == .write) p.write_role else p.read_role)) return error.Forbidden;
        var fields: FieldMask = .empty;
        if (decrypt) {
            if (access != .read) return error.Forbidden;
            if (p.decrypt_roles.len != 0) {
                for (p.decrypt_roles, 0..) |role, i| if (hasRole(grants, role)) fields.set(i);
            } else if (hasRole(grants, p.decrypt_role)) {
                for (0..p.paths().len) |i| fields.set(i);
            }
            if (fields.count() == 0) return error.Forbidden;
            // A role can cover several columns. A signed SQL projection
            // requires every requested ordinal and grants no siblings.
            if (user.sql_projection) |mask| {
                const selected: FieldMask = .{ .mask = mask };
                if (!selected.subsetOf(fields)) return error.Forbidden;
                fields = selected;
            }
            // An explicit decrypt request still requires decrypt authority
            // even when its signed projection selects only public fields.
            if (user.document_projection.len != 0) {
                for (p.paths(), 0..) |path, i| {
                    if (!user.selectsDocumentPath(path)) fields.unset(i);
                }
            }
        }
        var readable_indexes: ColumnSchema.IndexMask = .empty;
        if (access == .read) if (self.column_schema) |schema| {
            for (schema.indexes, 0..) |index, i| {
                if (index.read_role == null or hasRole(grants, index.read_role.?)) readable_indexes.set(i);
            }
        };
        const grant: Grant = .{
            .access = access,
            .decrypted_fields = fields,
            .readable_indexes = readable_indexes,
            .revision = user.auth_revision,
            .epoch = user.catalog_epoch,
            .expires = user.expires,
            .principal_instance = user.managed_principal_instance,
        };
        try grant.check(self);
        return .{ .grant = grant, .proof = proof };
    }

    /// Document and column point reads have one I/O boundary. In particular
    /// an absent row or filter miss discloses information, even when no field
    /// key is resolved. Revalidate both the grant and the request after I/O.
    fn lookupGranted(self: *State, a: A, grant: Grant, row: []const u8, options: db_types.LookupOptions, context: *const RequestContext) !?db_types.LookupResult {
        try context.ensureActive();
        var opts = options;
        opts.execution_deadline_ns = context.deadline_ns;
        opts.execution_io = context.deadline_io;
        opts.cancellation = if (context.cancellation.ptr != null) context.cancellation else null;
        var result = self.connection.db.lookup(a, row, opts) catch |err| {
            // The storage probe uses bool cancellation. Preserve a scoped
            // timeout or caller cancellation reported by the request owner.
            if (err == error.Timeout or err == error.Cancelled) try context.ensureActive();
            return err;
        };
        errdefer if (result) |*saved| saved.deinit(a);
        try grant.check(self);
        try context.ensureActive();
        return result;
    }

    fn commitGranted(self: *State, grant: Grant, request: db_types.BatchRequest) !void {
        // The rekey fence must cover the final grant check and durable write.
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        try grant.check(self);
        try self.connection.db.batch(request);
    }

    fn fieldEnvelope(self: *State, provider: record.KeyProvider) ManagedKeyEnvelope {
        return .{ .provider = provider, .identity = self.keyIdentity() };
    }

    fn installFieldEnvelope(self: *State, owned: []u8, dependency: record.KeyDependency) void {
        self.alloc.free(self.wrapped);
        self.wrapped = owned;
        self.field_dependency = dependency;
    }

    fn secret(self: *State) !*const record.DataKey {
        const provider = self.config.field_keys orelse return error.ProtectedFieldKeyRequired;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.field_key == null) {
            var key: record.DataKey = undefined;
            defer std.crypto.secureZero(u8, &key);
            const verified = try self.fieldEnvelope(provider).unlock(self.wrapped, &key);
            if (!verified.eql(self.field_dependency orelse return error.ProtectedFieldKeyRequired)) return error.CorruptInput;
            self.field_key = key;
        }
        return &self.field_key.?;
    }

    /// Re-read the committed envelope even if this owner has a cached data
    /// key. This makes a retry after an uncertain publication authenticate
    /// the surviving credential before acknowledging the rotation.
    fn rewrapField(self: *State, destination: record.KeyProvider, target_id: []const u8, work: CopyWork) !bool {
        try work.check();
        try contract.validateName(target_id);
        if (!db.openModeCanWrite(self.connection.open_mode)) return error.ReadOnly;
        const source = self.config.field_keys orelse return error.ProtectedFieldKeyRequired;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.frozen.load(.acquire)) return error.FileBusy;
        const store = self.connection.backend.native_docstore.?;
        const existing = try store.getCatalogRecordAlloc(self.alloc, self.catalogKey()) orelse return error.ProtectedFieldKeyRequired;
        var retained = false;
        defer if (!retained) self.alloc.free(existing);
        const current = try record.decode(existing);
        const already = std.mem.eql(u8, current.key_id, target_id);
        var plain: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &plain);
        const verified = try self.fieldEnvelope(if (already) destination else source).unlock(existing, &plain);
        try work.check();
        if (already) {
            self.installFieldEnvelope(existing, verified);
            retained = true;
            return false;
        }
        const next = try wrapForRotation(self.fieldEnvelope(destination), self.alloc, self.io, &plain, target_id);
        errdefer self.alloc.free(next.encoded);
        // Check before the durable update. The write, sync and in-memory
        // switch form one non-interruptible commit boundary.
        try work.check();
        try store.putCatalogRecord(self.catalogKey(), next.encoded);
        try self.connection.db.sync(true);
        self.installFieldEnvelope(next.encoded, next.dependency);
        return true;
    }

    fn authenticatedGeneration(s: *State) !@import("native.zig").GenerationKey {
        var generation = try s.connection.backend.native_docstore.?.file.captureGenerationKey(s.alloc) orelse return error.LiteFileKeyRequired;
        errdefer generation.deinit(s.alloc);
        const file_cipher = @import("file_cipher.zig").FileCipher;
        var verified: record.KeyDependency = undefined;
        var recovered = try file_cipher.unlockWithDependency(s.file_keys.scoped(), generation.cipher.file_id, generation.envelope, &verified);
        defer recovered.deinit();
        if (!std.crypto.timing_safe.eql(record.DataKey, recovered.key, generation.cipher.key)) return error.CorruptInput;
        const registered = (try s.connection.backend.native_docstore.?.file.keyDependency()) orelse return error.LiteFileKeyRequired;
        if (!verified.eql(registered)) return error.SourceFileChanged;
        return generation;
    }

    fn fileWrappingId(envelope: []const u8) ![]const u8 {
        return (try FileProtection.fromAuthenticated(envelope)).dependency.key_id;
    }

    fn authenticatedFieldRecord(s: *State) ![]u8 {
        return s.authenticatedFieldRecordWithDependency(null);
    }

    fn authenticatedFieldRecordWithDependency(s: *State, dependency: ?*record.KeyDependency) ![]u8 {
        const provider = s.config.field_keys orelse return error.ProtectedFieldKeyRequired;
        const encoded = try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.alloc, s.catalogKey()) orelse return error.ProtectedFieldKeyRequired;
        errdefer s.alloc.free(encoded);
        // A cluster may reopen an unacknowledged reservation after its file
        // was published locally. Enforce the original pin before attesting.
        if (s.config.replica != null) if (s.config.provision_field_wrapping_key_id) |expected| {
            if (!std.mem.eql(u8, (try record.decode(encoded)).key_id, expected)) return error.InvalidProtectedFieldPolicy;
        };
        var key: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &key);
        const verified = try s.fieldEnvelope(provider).unlock(encoded, &key);
        if (dependency) |out| out.* = verified;
        return encoded;
    }

    // A provider can block while an operator revokes a grant. Recheck
    // after resolving the key, before decrypting a row or page.
    fn readKey(self: *State, grant: Grant) !*const record.DataKey {
        const key = try self.secret();
        try grant.check(self);
        return key;
    }

    /// Replace only requested envelopes. Never publish the storage row's
    /// ciphertext to SQL. The page owns the plaintext and erases it on release.
    pub fn revealSqlPage(self: *State, a: A, grant: Grant, selected: FieldMask, rows: []@import("../../sql/catalog.zig").Row) ![]const []u8 {
        if (selected.count() == 0 or rows.len == 0) return &.{};
        if (grant.access != .read or !selected.subsetOf(grant.decrypted_fields)) return error.Forbidden;
        try grant.check(self);
        const scalar = @import("../../sql/scalar.zig");
        const paths = self.config.policy.paths();
        var key: ?*const record.DataKey = try self.readKey(grant);
        const secrets = try a.alloc([]u8, rows.len * selected.count());
        var used: usize = 0;
        errdefer for (secrets[0..used]) |secret_bytes| std.crypto.secureZero(u8, secret_bytes);
        for (rows) |*row| {
            const cells = row.typed_cells orelse return error.InvalidSqlBackendResponse;
            if (cells.columnar != null) return error.InvalidSqlBackendResponse;
            const values = try a.dupe(scalar.Datum, cells.values);
            var it = selected.iterator(.{});
            while (it.next()) |ordinal| {
                const name = paths[ordinal];
                const slot = cells.layout.ordinals.get(name) orelse return error.InvalidSqlBackendResponse;
                const cell = try row.cell(name);
                if (cell.sql_null or cell.value != .string) return error.CorruptInput;
                const binary = try a.create(scalar.ByteaValue);
                const plain = try self.unsealWithKey(a, row.id, self.fieldContext(name), cell.value.string, &key);
                secrets[used] = plain.bytes;
                used += 1;
                binary.* = .{ .bytes = plain.bytes };
                values[slot] = scalar.Datum.typedBytes(binary);
            }
            row.typed_cells.?.values = values;
        }
        try grant.check(self);
        return secrets;
    }

    fn fieldContext(self: *const State, path: []const u8) ?[]const u8 {
        return if (self.config.policy.fields.len != 0) path else null;
    }

    fn associated(self: *State, row: []const u8, path: ?[]const u8) [32]u8 {
        var hash = Sha.init(.{});
        hash.update(if (self.column_schema != null)
            if (path != null) "antfly/protected-column/bytea-column/v2\x00" else "antfly/protected-column/bytea/v1\x00"
        else if (path != null)
            "antfly/protected-document/string-path/v2\x00"
        else
            "antfly/protected-document/string/v1\x00");
        hash.update(&self.field_id);
        if (path) |leaf| {
            hash.update(leaf);
            hash.update("\x00");
        }
        hash.update(row);
        return hash.finalResult();
    }

    fn seal(self: *State, a: A, row: []const u8, path: ?[]const u8, string: []const u8) ![]u8 {
        if (string.len > max_string) return error.ProtectedFieldTooLarge;
        const sealed = try a.alloc(u8, field_overhead + string.len);
        defer a.free(sealed);
        const salt = sealed[0..salt_len];
        try self.io.randomSecure(salt);
        var value_key = FileCipher.recordKey(try self.secret(), salt.*, field_domain);
        defer std.crypto.secureZero(u8, &value_key);
        Cipher.encrypt(sealed[field_overhead..], sealed[salt_len..field_overhead], string, &self.associated(row, path), salt[0..Cipher.nonce_length].*, value_key);
        const prefix = if (self.column_schema == null) envelope_prefix else "";
        const result = try a.alloc(u8, prefix.len + std.base64.standard.Encoder.calcSize(sealed.len));
        @memcpy(result[0..prefix.len], prefix);
        _ = std.base64.standard.Encoder.encode(result[prefix.len..], sealed);
        return result;
    }

    fn plainSize(self: *const State, encoded: []const u8) !usize {
        const prefix = if (self.column_schema == null) envelope_prefix else "";
        if (!std.mem.startsWith(u8, encoded, prefix)) return error.CorruptInput;
        const n = std.base64.standard.Decoder.calcSizeForSlice(encoded[prefix.len..]) catch return error.CorruptInput;
        if (n < field_overhead or n - field_overhead > max_string) return error.CorruptInput;
        return n - field_overhead;
    }

    fn unseal(self: *State, a: A, row: []const u8, path: ?[]const u8, encoded: []const u8) !record.SecretBytes {
        var key: ?*const record.DataKey = null;
        return self.unsealWithKey(a, row, path, encoded, &key);
    }

    // The field key is immutable after first unlock and belongs to the
    // owner. Borrow it lazily for this page only, never across admission.
    fn unsealWithKey(self: *State, a: A, row: []const u8, path: ?[]const u8, encoded: []const u8, key: *?*const record.DataKey) !record.SecretBytes {
        const prefix = if (self.column_schema == null) envelope_prefix else "";
        const plain_size = try self.plainSize(encoded);
        const n = field_overhead + plain_size;
        // Page arenas can reclaim the last allocation. Keep the decoded
        // envelope temporary even when plaintext lives until page release.
        const plain = try a.alloc(u8, plain_size);
        errdefer {
            std.crypto.secureZero(u8, plain);
            a.free(plain);
        }
        const sealed = try a.alloc(u8, n);
        defer a.free(sealed);
        try std.base64.standard.Decoder.decode(sealed, encoded[prefix.len..]);
        if (key.* == null) key.* = try self.secret();
        var value_key = FileCipher.recordKey(key.*.?, sealed[0..salt_len].*, field_domain);
        defer std.crypto.secureZero(u8, &value_key);
        try Cipher.decrypt(plain, sealed[field_overhead..], sealed[salt_len..field_overhead].*, &self.associated(row, path), sealed[0..Cipher.nonce_length].*, value_key);
        return .{ .bytes = plain };
    }
};

fn hasRole(grants: []const []const u8, role: []const u8) bool {
    for (grants) |grant| if (std.mem.eql(u8, grant, role)) return true;
    return false;
}

const validField = definition.validField;
const validPath = definition.validPath;
const max_path_depth = definition.max_path_depth;
const max_protected_fields = definition.max_protected_fields;

const LocatedField = struct { parent: *std.json.ObjectMap, leaf: []const u8, value: *std.json.Value };

fn locateField(root: *std.json.Value, path: []const u8) ?LocatedField {
    var current = root;
    var parts = std.mem.splitScalar(u8, path, '.');
    while (parts.next()) |part| {
        if (current.* != .object) return null;
        const next = current.object.getPtr(part) orelse return null;
        if (parts.peek() == null) return .{ .parent = &current.object, .leaf = part, .value = next };
        current = next;
    }
    return null;
}

const PrivateDocumentInputs = struct {
    values: [max_protected_fields]*std.json.Value = undefined,
    plaintext: [max_protected_fields][]u8 = undefined,
    count: usize = 0,

    fn wipe(self: *PrivateDocumentInputs) void {
        for (self.plaintext[0..self.count]) |bytes| std.crypto.secureZero(u8, bytes);
    }
};

fn privateDocumentInputs(root: *std.json.Value, paths: []const []const u8) !PrivateDocumentInputs {
    var fields: PrivateDocumentInputs = .{};
    errdefer fields.wipe();
    var failure: ?anyerror = null;
    for (paths) |path| {
        const found = locateField(root, path) orelse {
            if (failure == null) failure = error.ProtectedFieldRequired;
            continue;
        };
        if (found.value.* != .string) {
            if (failure == null) failure = error.UnsupportedProtectedDocument;
            continue;
        }
        const bytes = @constCast(found.value.string);
        fields.values[fields.count] = found.value;
        fields.plaintext[fields.count] = bytes;
        fields.count += 1;
        if (bytes.len > max_string and failure == null) failure = error.ProtectedFieldTooLarge;
    }
    if (failure) |err| return err;
    return fields;
}

fn checkRow(row: []const u8) !void {
    if (row.len == 0 or row.len > 1024 or row[0] == 0 or
        @import("../internal_keys.zig").isInternalUserKey(row) or
        @import("../db/execution_resources.zig").isSplitMetadataKey(row) or
        @import("../db/group_source_identity.zig").isAnchor(row)) return error.InvalidProtectedDocumentKey;
}

fn checkDocumentObject(value: std.json.Value, nested: bool, depth: usize, remaining: *usize) !void {
    if (value != .object or depth > max_path_depth or value.object.count() > remaining.*) return error.UnsupportedProtectedDocument;
    remaining.* -= value.object.count();
    for (value.object.keys(), value.object.values()) |name, child| {
        if (!validField(name) or child == .array) return error.UnsupportedProtectedDocument;
        if (child == .object) {
            if (!nested) return error.UnsupportedProtectedDocument;
            try checkDocumentObject(child, nested, depth + 1, remaining);
        }
    }
}

fn parseDocument(a: A, json: []const u8, limit: usize, nested: bool) !std.json.Parsed(std.json.Value) {
    if (json.len > limit) return error.ProtectedFieldTooLarge;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{ .allocate = .alloc_always, .max_value_len = limit, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    var remaining: usize = 256;
    try checkDocumentObject(parsed.value, nested, 1, &remaining);
    return parsed;
}

const StagedFile = struct {
    allocator: A,
    io: std.Io,
    dir: []u8,
    path: []u8,
    token: [16]u8,

    fn init(a: A, io: std.Io, parent: []const u8) !StagedFile {
        var random: [16]u8 = undefined;
        try io.randomSecure(&random);
        const dir = try std.fmt.allocPrint(a, "{s}/.antfly-protected-{x}", .{ parent, &random });
        errdefer a.free(dir);
        try std.Io.Dir.cwd().createDir(io, dir, .fromMode(0o700));
        errdefer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
        return .{ .allocator = a, .io = io, .dir = dir, .token = random, .path = try std.fs.path.join(a, &.{ dir, "table.aflite" }) };
    }

    fn reopenStage(a: A, io: std.Io, parent: []const u8, token: [16]u8) !StagedFile {
        const dir = try std.fmt.allocPrint(a, "{s}/.antfly-protected-{x}", .{ parent, &token });
        errdefer a.free(dir);
        if ((try std.Io.Dir.cwd().statFile(io, dir, .{ .follow_symlinks = false })).kind != .directory) return error.SourceFileChanged;
        const path = try std.fs.path.join(a, &.{ dir, "table.aflite" });
        errdefer a.free(path);
        if ((try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })).kind != .file) return error.SourceFileChanged;
        return .{ .allocator = a, .io = io, .dir = dir, .path = path, .token = token };
    }

    fn deinit(self: StagedFile) void {
        std.Io.Dir.cwd().deleteTree(self.io, self.dir) catch {};
        self.release();
    }

    fn release(self: StagedFile) void {
        self.allocator.free(self.path);
        self.allocator.free(self.dir);
    }
};

/// No generic DB handle or index builder is exposed for this file. Only these
/// authenticated operations can submit values to the actual document owner.
pub const Table = opaque {
    fn state(self: *Table) *State {
        return @ptrCast(@alignCast(self));
    }

    pub fn create(a: A, io: std.Io, path: []const u8, config: Config) !*Table {
        return createWithSchema(a, io, path, config, null);
    }

    pub const MigrationReceipt = struct {
        enrollment: EnrollmentReceipt,
        source_sha256: [32]u8,
        rows: u64,
        resumed_rows: u64 = 0,
        copy_complete: bool = true,
    };

    /// The catalog owns the reservation. A controller supplies the acknowledged
    /// high-water mark so a lost response cannot consume a second window.
    pub const CopyWindow = struct {
        operation_id: [16]u8,
        after_rows: u64,
        max_rows: u32,
        work: CopyWork = .{},
    };

    pub const CopySession = struct {
        context: *anyopaque,
        reserve: *const fn (*anyopaque, [16]u8) anyerror!void,
        discard: *const fn (*anyopaque) anyerror!void,
        resume_stage: ?[16]u8 = null,
        window: ?CopyWindow = null,
        retained: bool = false,
    };

    /// Convert a detached, immutable single-table Lite image. The operator
    /// supplies its trusted SHA-256 and a reservation for a new file. Nothing
    /// is installed until the closed candidate passes a full read-only scan.
    pub fn migratePlaintext(a: A, io: std.Io, source_path: []const u8, destination: []const u8, expected_sha256: [32]u8, config: Config, schema: ?[]const u8) !MigrationReceipt {
        const candidate = try preparePlaintext(a, io, source_path, destination, expected_sha256, config, schema, null);
        defer candidate.deinit();
        try std.Io.Dir.cwd().renamePreserve(candidate.stage.path, .cwd(), destination, io);
        try fs.syncDirPortable(io, std.fs.path.dirname(destination) orelse ".");
        return candidate.receipt;
    }

    pub const Candidate = struct {
        stage: StagedFile,
        receipt: MigrationReceipt,

        pub fn deinit(self: Candidate) void {
            self.stage.deinit();
        }

        /// The durable catalog now owns the staged file, including when
        /// publication returned an uncertain commit outcome.
        pub fn retain(self: Candidate) void {
            self.stage.release();
        }

        pub fn checkpoint(self: Candidate, work: CopyWork) !@import("embedded_catalog.zig").Migration {
            const io = self.stage.io;
            if (!self.receipt.copy_complete) return error.InvalidArgument;
            const digest = try migrationDigest(io, self.stage.path, work);
            try fs.syncDirPortable(io, self.stage.dir);
            try fs.syncDirPortable(io, std.fs.path.dirname(self.stage.dir) orelse ".");
            try work.check();
            return .{ .stage = self.stage.token, .source_sha256 = self.receipt.source_sha256, .file_sha256 = digest, .rows = self.receipt.rows, .resumed_rows = self.receipt.resumed_rows };
        }
    };

    pub fn migrationDigest(io: std.Io, path: []const u8, work: CopyWork) ![32]u8 {
        try work.check();
        const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false });
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file) return error.SourceFileChanged;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        try @import("../../api/backups.zig").hashFileContentsCancellable(io, file, stat, &hash, work.cancellation());
        return hash.finalResult();
    }

    pub fn preparePlaintext(a: A, io: std.Io, source_path: []const u8, destination: []const u8, expected_sha256: [32]u8, config: Config, schema: ?[]const u8, session: ?*CopySession) !Candidate {
        const work: CopyWork = if (session != null and session.?.window != null) session.?.window.?.work else .{};
        try work.check();
        const resuming = session != null and session.?.resume_stage != null;
        if (session) |copy| if (copy.window) |window| {
            if (window.max_rows == 0 or window.max_rows > 256 or
                (!resuming and window.after_rows != 0)) return error.InvalidArgument;
        };
        const validate_now = !resuming or session.?.window == null;
        if (config.replica != null or (if (resuming)
            config.enrollment != .confirmed or config.enrolled_file_id == null
        else
            config.enrollment != .reserved or config.enrolled_file_id != null)) return error.InvalidProtectedFieldPolicy;
        // Older released Lite file layouts require the matching writer's
        // portable export. Import into a disposable encrypted root and scan
        // only primary values. Never publish or serve its derived indexes.
        if (std.mem.endsWith(u8, source_path, ".afb")) {
            const file = try std.Io.Dir.cwd().openFile(io, source_path, .{});
            defer file.close(io);
            const stat = try file.stat(io);
            if (stat.size > 16 * 1024 * 1024 * 1024) return error.StreamTooLong;
            if (validate_now) try @import("antfly_source_root").antfly_sources.lite_restore_staging.validateLiteRestoreArchive(a, io, source_path, file, stat, expected_sha256, work.cancellation());
            return migrateSource(a, io, source_path, null, file, stat, destination, expected_sha256, config, schema, session, work);
        }
        var source = try db.Connection.open(a, source_path, .query_readonly);
        defer source.close();
        const native = source.backend.native_docstore orelse return error.InvalidProtectedFieldPolicy;
        if (native.file.page_cipher != null) return error.InvalidProtectedFieldPolicy;
        const file = native.file.file;
        const stat = try file.stat(io);
        if (validate_now) try verifySource(io, file, stat, expected_sha256, work);
        return migrateSource(a, io, source_path, &source, file, stat, destination, expected_sha256, config, schema, session, work);
    }

    fn validateMigrationSource(a: A, source: *db.Connection, schema: ?[]const u8) !void {
        // A root with named tables cannot be flattened into one policy.
        {
            var txn = try source.db.core.store.beginReadTxn();
            defer txn.abort();
            if (txn.get(@import("embedded_catalog.zig").key)) |_| {
                return error.InvalidProtectedFieldPolicy;
            } else |err| if (err != error.NotFound) return err;
        }
        const stored_schema = try source.db.getSchemaJson(a);
        defer if (stored_schema) |bytes| a.free(bytes);
        if ((schema == null) != (stored_schema == null)) return error.InvalidProtectedColumnPolicy;
        if (schema) |bytes| {
            const expected = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
            defer expected.deinit();
            const existing = try std.json.parseFromSlice(std.json.Value, a, stored_schema.?, .{});
            defer existing.deinit();
            if (!source.db.usesRelationalStorage() or !@import("../../api/json_helpers.zig").jsonValuesEqual(expected.value, existing.value))
                return error.InvalidProtectedColumnPolicy;
        }
        // Only public indexes described by the protected schema are rebuilt.
        // Never transfer a plaintext search index into a protected file.
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        for (try source.db.listIndexes(arena.allocator())) |index| {
            if (!std.mem.eql(u8, index.name, @import("../../common/full_text_index_defaults.zig").default_full_text_index_name))
                return error.InvalidProtectedFieldPolicy;
        }
    }

    // Only the encrypted disposable import and its private lock sidecars.
    // The candidate and unknown entries must survive this cleanup.
    pub fn removePortableImport(io: std.Io, dir: std.Io.Dir) !void {
        for ([_][]const u8{ "import.aflite", "import.aflite.lock", "import.aflite.aflite-lock" }) |name| {
            const stat = dir.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            if (stat.kind != .file) return error.SourceFileChanged;
            try dir.deleteFile(io, name);
        }
    }

    // A bounded import keeps one read-only encrypted image. Both the
    // original generation and the exact closed image are pinned by the
    // destination catalog. Recreate disposable scratch if it disappeared
    // after a crash. Never adopt an unrelated file from the stage.
    const migration_input_key = "\x00antfly/protected-table/copy-input/v1";

    fn inputGeneration(expected: [32]u8, stat: std.Io.File.Stat, portable: bool) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(&expected);
        hash.update(&.{@intFromBool(portable)});
        @import("../../api/backups.zig").hashLocalArtifactStat(&hash, stat);
        return hash.finalResult();
    }

    const MigrationInput = struct {
        raw: std.Io.File,
        stat: std.Io.File.Stat,
        expected: [32]u8,
        path: []const u8,
        mirror: ?[]const u8,
        mirror_digest: ?[32]u8 = null,
        work: CopyWork,

        fn validate(input: MigrationInput, a: A, io: std.Io) !void {
            if (input.mirror != null) {
                try @import("antfly_source_root").antfly_sources.lite_restore_staging.validateLiteRestoreArchive(a, io, input.path, input.raw, input.stat, input.expected, input.work.cancellation());
            } else try verifySource(io, input.raw, input.stat, input.expected, input.work);
        }

        fn prepare(input: *MigrationInput, target: *State, io: std.Io, stage: StagedFile, bounded: bool, resuming: bool, imported: *?db.Connection) !void {
            const a = target.alloc;
            const store = target.connection.backend.native_docstore.?;
            const source_stamp = inputGeneration(input.expected, input.stat, input.mirror != null);
            const saved = if (bounded and resuming) try store.getCatalogRecordAlloc(a, migration_input_key) else null;
            defer if (saved) |receipt_bytes| a.free(receipt_bytes);
            if (saved) |receipt_bytes| {
                const want_len: usize = if (input.mirror == null) 32 else 96;
                if (receipt_bytes.len != want_len or !std.mem.eql(u8, receipt_bytes[0..32], &source_stamp))
                    return error.SourceFileChanged;
            } else if (resuming and bounded) {
                // A crash can follow reservation but precede the first pin.
                try input.validate(a, io);
            }
            const path = input.mirror orelse {
                if (bounded and saved == null) try store.putCatalogRecord(migration_input_key, &source_stamp);
                return;
            };
            const opts: db.Connection.Options = .{
                .file_key_provider = target.config.file_keys,
                .file_cipher = target.config.file_cipher,
                .create_default_full_text_index = false,
            };
            var reuse = false;
            var image_digest: [32]u8 = undefined;
            if (saved) |receipt_bytes| {
                if (std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })) |existing| {
                    if (existing.kind != .file) return error.SourceFileChanged;
                    image_digest = receipt_bytes[32..64].*;
                    const generation = inputGeneration(image_digest, existing, true);
                    if (!std.mem.eql(u8, &generation, receipt_bytes[64..])) return error.SourceFileChanged;
                    reuse = true;
                } else |err| switch (err) {
                    error.FileNotFound => try input.validate(a, io),
                    else => return err,
                }
            }
            if (!reuse) {
                if (resuming) {
                    const dir = try std.Io.Dir.cwd().openDir(io, stage.dir, .{ .follow_symlinks = false });
                    defer dir.close(io);
                    try removePortableImport(io, dir);
                }
                imported.* = try db.Connection.createWithOptions(a, path, true, opts);
                const staging = &imported.*.?;
                if (staging.backend.native_docstore.?.file.page_cipher == null) return error.InvalidProtectedFieldPolicy;
                try staging.db.importPortableFileIntoUnpublishedEmpty(a, io, input.raw, input.stat.size, db.embeddedRootIdentity(), input.work.cancellation());
                try staging.db.sync(true);
                // A single invocation scans its own disposable import. Keep
                // that connection through both scans instead of unwrapping a
                // key for scratch that cannot survive this operation. The
                // protected candidate still gets an independent cold reopen.
                if (!bounded) return;
                // Resumable pages must bind the exact closed image that later
                // invocations can reopen under their own key authority.
                staging.close();
                imported.* = null;
                try verifySource(io, input.raw, input.stat, input.expected, input.work);
                try fs.syncDirPortable(io, stage.dir);
                image_digest = try migrationDigest(io, path, input.work);
            }
            imported.* = try db.Connection.openWithOptions(a, path, .query_readonly, opts);
            const reader = &imported.*.?;
            const native = reader.backend.native_docstore orelse return error.SourceFileChanged;
            if (native.file.page_cipher == null) return error.InvalidProtectedFieldPolicy;
            if (bounded) {
                const stamp = inputGeneration(image_digest, try native.file.file.stat(io), true);
                if (reuse) {
                    if (!std.mem.eql(u8, &stamp, saved.?[64..])) return error.SourceFileChanged;
                } else {
                    const pin = source_stamp ++ image_digest ++ stamp;
                    try store.putCatalogRecord(migration_input_key, &pin);
                }
                input.mirror_digest = image_digest;
            }
        }

        fn finish(input: MigrationInput, io: std.Io, source: *db.Connection, complete: bool) !void {
            if (!@import("../../api/backups.zig").localArtifactStatsEqual(try input.raw.stat(io), input.stat))
                return error.SourceFileChanged;
            if (!complete) return;
            try verifySource(io, input.raw, input.stat, input.expected, input.work);
            if (input.mirror_digest) |pin| {
                const file = source.backend.native_docstore.?.file.file;
                try verifySource(io, file, try file.stat(io), pin, input.work);
            }
        }
    };

    fn migrateSource(a: A, io: std.Io, source_path: []const u8, direct: ?*db.Connection, file: std.Io.File, stat: std.Io.File.Stat, destination: []const u8, expected_sha256: [32]u8, config: Config, schema: ?[]const u8, session: ?*CopySession, work: CopyWork) !Candidate {
        try work.check();
        if (direct) |source| try validateMigrationSource(a, source, schema);
        const parent = std.fs.path.dirname(destination) orelse ".";
        const token = if (session) |copy| copy.resume_stage else null;
        const stage = if (token) |id| try StagedFile.reopenStage(a, io, parent, id) else try StagedFile.init(a, io, parent);
        var uncertain = false;
        errdefer {
            if (token != null or (session != null and session.?.retained)) {
                // A synchronous error during a new import can roll back the
                // reservation. Never delete after an uncertain catalog write.
                if (token == null and !uncertain) {
                    const copy = session.?;
                    if (copy.discard(copy.context)) |_| stage.deinit() else |_| stage.release();
                } else stage.release();
            } else stage.deinit();
        }
        // The portable reader can be as large as the whole source. Create it
        // only after the reservation owns this directory so a crash leaves
        // no unrelated stage for the operator to discover or reclaim.
        const import_path = if (direct == null) try std.fs.path.join(a, &.{ stage.dir, "import.aflite" }) else null;
        defer if (import_path) |path| a.free(path);
        var imported: ?db.Connection = null;
        defer if (imported) |*reader| reader.close();
        var source: *db.Connection = undefined;
        var input: MigrationInput = .{ .raw = file, .stat = stat, .expected = expected_sha256, .path = source_path, .mirror = import_path, .work = work };
        const receipt: MigrationReceipt = blk: {
            const writer = if (token != null)
                try openWithSchema(a, io, stage.path, config, false, schema)
            else
                try createWithSchema(a, io, stage.path, config, schema);
            defer writer.close();
            const installed = try writer.signedEnrollment(config.signing_secret);
            if (config.enrollment == .reserved) try config.enrollment.reserved.confirm(installed);
            if (session) |copy| if (token == null) {
                try fs.syncDirPortable(io, stage.dir);
                try fs.syncDirPortable(io, parent);
                copy.reserve(copy.context, stage.token) catch |err| {
                    uncertain = err == error.SqlMutationOutcomeUnknown;
                    copy.retained = uncertain;
                    return err;
                };
                copy.retained = true;
            };
            try work.check();
            try input.prepare(writer.state(), io, stage, session != null and session.?.window != null, token != null, &imported);
            source = direct orelse &imported.?;
            if (imported != null) try validateMigrationSource(a, source, schema);
            const progress = try migrateRows(source, writer.state(), false, if (session != null) expected_sha256 else null, if (session) |copy| copy.window else null, work);
            if (progress.complete and schema == null) try migrateDocumentFloor(source, writer.state(), false);
            try writer.state().connection.db.sync(true);
            break :blk .{ .enrollment = installed, .source_sha256 = expected_sha256, .rows = progress.rows, .resumed_rows = progress.resumed, .copy_complete = progress.complete };
        };
        try work.check();
        if (receipt.copy_complete) {
            var confirmed = config;
            confirmed.enrollment = .{ .confirmed = receipt.enrollment.tag };
            confirmed.enrolled_file_id = receipt.enrollment.file_id;
            const reader = try openWithSchema(a, io, stage.path, confirmed, true, schema);
            defer reader.close();
            _ = try reader.confirmEnrollment(config.signing_secret);
            if ((try migrateRows(source, reader.state(), true, null, null, work)).rows != receipt.rows) return error.SourceFileChanged;
            if (schema == null) try migrateDocumentFloor(source, reader.state(), true);
        }
        try input.finish(io, source, receipt.copy_complete);
        if (!receipt.copy_complete) return .{ .stage = stage, .receipt = receipt };
        if (imported) |*reader| {
            reader.close();
            imported = null;
            const dir = try std.Io.Dir.cwd().openDir(io, stage.dir, .{ .follow_symlinks = false });
            defer dir.close(io);
            try removePortableImport(io, dir);
            try fs.syncDirPortable(io, stage.dir);
        }
        return .{ .stage = stage, .receipt = receipt };
    }

    fn verifySource(io: std.Io, file: std.Io.File, stat: std.Io.File.Stat, expected: [32]u8, work: CopyWork) !void {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        try @import("../../api/backups.zig").hashFileContentsCancellable(io, file, stat, &hash, work.cancellation());
        if (!std.mem.eql(u8, &hash.finalResult(), &expected)) return error.SourceFileChanged;
    }

    // Deleted rows are absent from scans. Their revisions must still fence
    // subsequent reinsertion, including for a completely empty image.
    fn migrateDocumentFloor(source: *db.Connection, target: *State, verify: bool) !void {
        const key = @import("../ttl.zig").document_version_watermark_key;
        const original = source.db.core.store.get(target.alloc, key) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        defer target.alloc.free(original);
        if (original.len != 8) return error.InvalidTimestamp;
        const store = target.connection.db.core.store;
        const current = store.get(target.alloc, key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (current) |bytes| {
            defer target.alloc.free(bytes);
            if (bytes.len != 8) return error.InvalidTimestamp;
            if (std.mem.readInt(u64, bytes[0..8], .little) >= std.mem.readInt(u64, original[0..8], .little)) return;
        }
        if (verify) return error.SourceFileChanged;
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(key, original);
        try txn.commit();
    }

    const copy_cursor_key = "\x00antfly/protected-table/plaintext-copy/v1";

    const CopyProgress = struct { rows: u64, resumed: u64, complete: bool };

    fn migrateRows(source: *db.Connection, target: *State, verify: bool, digest: ?[32]u8, window: ?CopyWindow, work: CopyWork) !CopyProgress {
        try work.check();
        const a = target.alloc;
        const store = target.connection.backend.native_docstore.?;
        var pending: RekeyBatch = .{ .alloc = a, .target = target, .work = work };
        defer pending.deinit();
        // The cursor is encrypted with the candidate. Its identity binds the
        // source cut and physical recipient, even across a replica rollback.
        var cursor: [56 + 1024]u8 = undefined;
        var after: []const u8 = "";
        var rows: u64 = 0;
        if (digest) |pin| {
            cursor[0..32].* = pin;
            cursor[32..48].* = target.config.enrolled_file_id.?;
            if (try store.getCatalogRecordAlloc(a, copy_cursor_key)) |saved| {
                defer a.free(saved);
                if (saved.len <= 56 or saved.len > cursor.len or !std.mem.eql(u8, saved[0..48], cursor[0..48])) return error.SourceFileChanged;
                rows = std.mem.readInt(u64, saved[48..56], .little);
                if (rows == 0) return error.CorruptInput;
                @memcpy(cursor[56..saved.len], saved[56..]);
                after = cursor[56..saved.len];
                try checkRow(after);
            }
        }
        const resumed = rows;
        if (window) |bounded| {
            if (resumed < bounded.after_rows or resumed - bounded.after_rows > bounded.max_rows)
                return error.SourceFileChanged;
            // The previous attempt synced its encrypted cursor and lost its
            // reply. Reissue the receipt without appending any more rows.
            if (resumed != bounded.after_rows)
                return .{ .rows = resumed, .resumed = resumed, .complete = false };
        }
        // A crash may leave a committed prefix beyond the durable cursor.
        // Verify that prefix exactly before appending any missing rows.
        var reconcile = digest != null;
        while (true) {
            try work.check();
            const limit: u32 = if (window) |bounded| bounded.max_rows else 256;
            const options: db_types.ScanOptions = .{ .resume_from_key = after.len != 0, .limit = if (window != null) limit + 1 else limit };
            var page = try source.db.scan(a, after, "", options);
            defer page.deinit(a);
            var existing: usize = 0;
            if (verify or reconcile) {
                var copied = try target.connection.db.scan(a, after, "", options);
                defer copied.deinit(a);
                existing = copied.hashes.len;
                if (existing > page.hashes.len or (verify and existing != page.hashes.len)) return error.SourceFileChanged;
                for (page.hashes[0..existing], copied.hashes) |want, got| {
                    if (!std.mem.eql(u8, want.id, got.id)) return error.SourceFileChanged;
                }
                if (existing < page.hashes.len) reconcile = false;
            }
            if (page.hashes.len == 0) break;
            for (page.hashes[0..@min(limit, page.hashes.len)], 0..) |entry, i| {
                try checkRow(entry.id);
                if (std.mem.order(u8, after, entry.id) != .lt) return error.SourceFileChanged;
                try work.check();
                try migrateRow(source, &pending, entry.id, i < existing);
                @memcpy(cursor[56..][0..entry.id.len], entry.id);
                after = cursor[56..][0..entry.id.len];
                rows = try std.math.add(u64, rows, 1);
            }
            try pending.flush();
            try work.check();
            if (digest != null) {
                std.mem.writeInt(u64, cursor[48..56], rows, .little);
                try store.putCatalogRecord(copy_cursor_key, cursor[0 .. 56 + after.len]);
                try target.connection.db.sync(true);
            }
            if (window != null) return .{ .rows = rows, .resumed = resumed, .complete = page.hashes.len <= limit };
        }
        return .{ .rows = rows, .resumed = resumed, .complete = true };
    }

    fn migrateRow(source: *db.Connection, pending: *RekeyBatch, row: []const u8, verify: bool) !void {
        const target = pending.target;
        const a = target.alloc;
        // Relational rows expose the source time by default. Replay also
        // needs the independent write version from the timestamp sidecar.
        const options: db_types.LookupOptions = .{ .include_all_fields = true, .include_primary_version = true, .prefer_stored_relational_version = target.schema_bytes != null };
        var saved = (try source.db.lookup(a, row, options)) orelse return error.SourceFileChanged;
        defer saved.deinit(a);
        defer std.crypto.secureZero(u8, saved.json);
        const version = saved.version orelse return error.CorruptInput;
        const ttl = @import("../ttl.zig");
        const origin = try ttl.readSourceTimestamp(source.db.core.store, a, row);
        var parsed = try parseDocument(a, saved.json, max_document, target.config.policy.nested());
        defer parsed.deinit();
        const paths = target.config.policy.paths();
        var fields = try privateDocumentInputs(&parsed.value, paths);
        defer fields.wipe();
        var prior: ?std.json.Parsed(std.json.Value) = null;
        defer if (prior) |*value| value.deinit();
        if (verify) {
            var copy = (try target.connection.db.lookup(a, row, options)) orelse return error.SourceFileChanged;
            defer copy.deinit(a);
            if (copy.version != version or origin != try ttl.readSourceTimestamp(target.connection.db.core.store, a, row)) return error.SourceFileChanged;
            prior = try parseDocument(a, copy.json, 2 * max_document, target.config.policy.nested());
        }
        const scratch = parsed.arena.allocator();
        for (paths, fields.values[0..fields.count]) |path, field| {
            // Relational blob JSON carries base64, documents carry UTF-8.
            var decoded: ?[]u8 = null;
            defer if (decoded) |bytes| std.crypto.secureZero(u8, bytes);
            if (target.column_schema != null) {
                const decoder = std.base64.standard.Decoder;
                decoded = try scratch.alloc(u8, try decoder.calcSizeForSlice(field.string));
                try decoder.decode(decoded.?, field.string);
            }
            const plain = decoded orelse field.string;
            if (prior) |*other| {
                const cell = (locateField(&other.value, path) orelse return error.CorruptInput).value;
                if (cell.* != .string) return error.CorruptInput;
                var opened = try target.unseal(a, row, target.fieldContext(path), cell.string);
                defer opened.deinit(a);
                if (!std.mem.eql(u8, opened.bytes, plain)) return error.SourceFileChanged;
                field.* = cell.*;
            } else {
                field.* = .{ .string = try target.seal(scratch, row, target.fieldContext(path), plain) };
            }
        }
        if (prior) |other| {
            if (!@import("../../api/json_helpers.zig").jsonValuesEqual(parsed.value, other.value)) return error.SourceFileChanged;
            return;
        }
        try pending.append(row, try std.json.Stringify.valueAlloc(a, parsed.value, .{}), version, origin);
    }

    /// Retrying a catalog reservation reads the already installed child. Only
    /// a missing path may create a fresh wrapped key and unpublished file.
    pub fn provision(a: A, io: std.Io, path: []const u8, config: Config) !*Table {
        return provisionWithSchema(a, io, path, config, null);
    }

    fn provisionWithSchema(a: A, io: std.Io, path: []const u8, config: Config, schema: ?[]const u8) !*Table {
        if (config.enrollment != .reserved) return error.InvalidProtectedFieldPolicy;
        std.Io.Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
            error.FileNotFound => {
                if (createWithSchema(a, io, path, config, schema)) |created| return created else |create_err| {
                    if (create_err != error.PathAlreadyExists) return create_err;
                }
            },
            else => return err,
        };
        const s = try State.allocate(a, io, config, schema);
        errdefer s.destroy();
        const id = config.enrollment.reserved.file_id;
        s.config.enrolled_file_id = id;
        s.config.enrollment = .{ .confirmed = signEnrollment(config.signing_secret, s.file_keys.binding, id) };
        const opened = try mount(s, path, false);
        errdefer s.connection.close();
        _ = try opened.confirmEnrollment(config.signing_secret);
        return opened;
    }

    fn createWithSchema(a: A, io: std.Io, path: []const u8, config: Config, schema: ?[]const u8) !*Table {
        // Creation always starts a fresh identity. An admitted identity can
        // reopen a previous create, but cannot authorize a replacement.
        if (config.enrolled_file_id != null or config.enrollment == .confirmed) return error.InvalidProtectedFieldPolicy;
        const field_provider = config.field_keys orelse return error.ProtectedFieldKeyRequired;
        const s = try State.allocate(a, io, config, schema);
        errdefer s.destroy();
        const parent = std.fs.path.dirname(path) orelse ".";
        const staging = try StagedFile.init(a, io, parent);
        defer staging.deinit();
        const candidate = staging.path;
        {
            if (config.enrollment == .reserved) {
                // A catalog assigns the file ID, while the native owner always
                // generates a fresh data key locally and immediately wraps it.
                const native = @import("native.zig");
                var cipher: native.FileKey = .{
                    .file_id = config.enrollment.reserved.file_id,
                    .key = undefined,
                    .suite = config.file_cipher orelse .aes256_gcm,
                };
                defer cipher.deinit();
                try io.randomSecure(&cipher.key);
                var generation = try native.GenerationKey.wrap(a, io, &cipher, s.file_keys.scoped(), native.default_page_size);
                defer generation.deinit(a);
                s.connection = try db.Connection.createGeneration(a, candidate, true, .{ .create_default_full_text_index = false }, &generation);
            } else s.connection = try db.Connection.createWithOptions(a, candidate, true, .{
                .file_key_provider = s.file_keys.scoped(),
                .file_cipher = config.file_cipher,
                .create_default_full_text_index = false,
            });
            defer s.connection.close();
            if (s.schema_bytes) |bytes| {
                try s.connection.db.setSchemaJson(a, bytes);
                for (s.column_schema.?.indexes) |index| {
                    // A fresh file has zero rows. Finish the durable index job
                    // before the candidate can become visible to its caller.
                    try s.connection.db.ensureRelationalIndexesReady(&.{index.name}, .none, null);
                }
            }
            try s.setFileIdentity();
            {
                const tag = signEnrollment(s.config.signing_secret, s.file_keys.binding, s.config.enrolled_file_id.?);
                try s.connection.backend.native_docstore.?.putCatalogRecord(enrollment_record, &tag);
                s.config.enrollment = .{ .confirmed = tag };
            }
            var key: record.DataKey = undefined;
            defer std.crypto.secureZero(u8, &key);
            try io.randomSecure(&key);
            const issued = try s.fieldEnvelope(field_provider).wrapTracked(a, io, &key);
            defer a.free(issued.encoded);
            if (config.provision_field_wrapping_key_id) |expected| {
                if (!std.mem.eql(u8, issued.dependency.key_id, expected)) return error.InvalidProtectedFieldPolicy;
            }
            try s.connection.backend.native_docstore.?.putCatalogRecord(s.catalogKey(), issued.encoded);
            try s.connection.db.sync(true);
        }
        try std.Io.Dir.cwd().renamePreserve(candidate, .cwd(), path, io);
        try fs.syncDirPortable(io, parent);
        return try mount(s, path, false);
    }

    pub fn open(a: A, io: std.Io, path: []const u8, config: Config, read_only: bool) !*Table {
        return openWithSchema(a, io, path, config, read_only, null);
    }

    fn openWithSchema(a: A, io: std.Io, path: []const u8, config: Config, read_only: bool, schema: ?[]const u8) !*Table {
        if (config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        const s = try State.allocate(a, io, config, schema);
        errdefer s.destroy();
        return try mount(s, path, read_only);
    }

    fn mount(s: *State, path: []const u8, read_only: bool) !*Table {
        if (s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        s.connection = try db.Connection.openWithOptions(s.alloc, path, if (read_only) .query_readonly else .writer, .{
            .file_key_provider = s.file_keys.scoped(),
            .file_cipher = s.config.file_cipher,
        });
        errdefer s.connection.close();
        if (s.schema_bytes) |expected| {
            const stored = (try s.connection.db.getSchemaJson(s.alloc)) orelse return error.InvalidProtectedColumnPolicy;
            defer s.alloc.free(stored);
            if (!std.mem.eql(u8, expected, stored) or !s.connection.db.usesRelationalStorage()) return error.InvalidProtectedColumnPolicy;
        }
        try s.setFileIdentity();
        {
            const saved = try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.alloc, enrollment_record) orelse return error.InvalidProtectedFieldPolicy;
            defer s.alloc.free(saved);
            if (saved.len != 32 or !std.crypto.timing_safe.eql([32]u8, saved[0..32].*, s.config.enrollment.confirmed)) return error.InvalidProtectedFieldPolicy;
        }
        if (try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.alloc, rekey_fence)) |fence| {
            defer s.alloc.free(fence);
            if (fence.len != 0 and fence.len != 16) return error.CorruptInput;
            s.frozen.store(fence.len != 0, .release);
        }
        s.wrapped = try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.alloc, s.catalogKey()) orelse return error.ProtectedFieldKeyRequired;
        const dependency = try record.KeyDependency.fromAuthenticated(s.wrapped, .direct);
        if (!dependency.identity.eql(s.keyIdentity())) return error.CorruptInput;
        s.field_dependency = dependency;
        return @ptrCast(s);
    }

    pub fn close(self: *Table) void {
        const s = self.state();
        s.connection.close();
        s.destroy();
    }

    /// Rewrap the existing private data key under the operator-selected active
    /// wrapping key in the mounted field provider. Row keys, ciphertext, and
    /// index pages remain valid. A verified completed retry returns false.
    pub fn rewrapFieldKey(self: *Table, operator_secret: []const u8, target_id: []const u8) !bool {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        return s.rewrapField(s.config.field_keys orelse return error.ProtectedFieldKeyRequired, target_id, .{});
    }

    /// The destination provider is borrowed for the rewrap. The mounted
    /// provider must continue to unwrap all keys used by this table.
    pub fn rewrapFieldKeyTo(self: *Table, operator_secret: []const u8, destination: record.KeyProvider, target_id: []const u8, work: CopyWork) !bool {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        return s.rewrapField(destination, target_id, work);
    }

    /// Compare the authenticated disk envelope and prove the provider can
    /// unlock it now. A mounted page key alone cannot acknowledge a retry.
    pub fn fileUsesWrappingKey(self: *Table, operator_secret: []const u8, target_id: []const u8) !bool {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        try contract.validateName(target_id);
        var generation = try s.authenticatedGeneration();
        defer generation.deinit(s.alloc);
        return std.mem.eql(u8, try State.fileWrappingId(generation.envelope), target_id);
    }

    pub const RekeyProgress = struct { rows_copied: u64, complete: bool };
    pub const FenceMode = enum { install, verify, release };
    const rekey_fence = "\x00antfly/protected-field/source-fence/v1";
    const rekey_checkpoint = "\x00antfly/protected-field/rekey-progress/v1";
    const replica_import_checkpoint = "\x00antfly/protected-field/replica-import-progress/v1";
    // The checkpoint is stored only in the encrypted successor. Its cursor
    // is the exact binary row identity, including embedded zero bytes.
    const progress_header = 16 + 16 + 8 + 1;
    const replica_rows_magic = "AFLTR001";

    fn replicaRowsManifest(policy_digest: [32]u8, receipt: ?db_types.OrderedApplyReceipt) [56]u8 {
        const pos: db_types.OrderedApplyReceipt = receipt orelse .{ .term = 0, .index = 0 };
        var manifest: [56]u8 = undefined;
        manifest[0..8].* = replica_rows_magic.*;
        manifest[8..40].* = policy_digest;
        std.mem.writeInt(u64, manifest[40..48], pos.term, .little);
        std.mem.writeInt(u64, manifest[48..56], pos.index, .little);
        return manifest;
    }

    fn replicaProofBytes(proof: ?ColumnTable.OutcomeProof) [34]u8 {
        var bytes: [34]u8 = @splat(0);
        if (proof) |value| {
            bytes[0] = 1;
            bytes[1..33].* = value.digest;
            bytes[33] = @backingInt(value.outcome);
        }
        return bytes;
    }

    /// Bind a transfer to the same retained SQL receipt and policy on
    /// initial export and on a subsequent authenticated membership change.
    pub fn replicaCheckpointManifest(policy_digest: [32]u8, receipt: ?ColumnTable.AppliedReceipt) [90]u8 {
        const position = if (receipt) |covered| covered.position else null;
        const proof = if (receipt) |covered| covered.proof else null;
        return replicaRowsManifest(policy_digest, position) ++ replicaProofBytes(proof);
    }

    /// Emit the logical primary rows into a scoped authenticated stream.
    /// Only the fresh stream key is wrapped for transfer. The donor's file
    /// and field data keys stay in its native owner.
    pub fn exportReplicaRows(self: *Table, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, output: *std.Io.Writer) !void {
        const source = self.state();
        try requireOperator(source.config.signing_secret, operator_secret);
        if (source.config.replica == null or source.config.enrollment != .confirmed or db.openModeCanWrite(source.connection.open_mode))
            return error.InvalidProtectedFieldPolicy;
        const receipt = try self.replicaArchiveReceipt();
        const position = if (receipt) |covered| covered.position else null;
        if (!std.meta.eql(position, expected)) return error.SourceFileChanged;
        const manifest = replicaCheckpointManifest(source.policy_digest, receipt);
        const codec = @import("../encrypted_backup.zig");
        var sealer = try codec.Sealer.initScoped(source.alloc, source.io, provider, identity, &manifest, output);
        defer sealer.deinit(source.alloc);
        const out = &sealer.interface;
        var last: [1024]u8 = undefined;
        var after: []const u8 = "";
        const limit: u32 = 128;
        while (true) {
            var page = try source.connection.db.scan(source.alloc, after, "", .{ .resume_from_key = after.len != 0, .limit = limit });
            defer page.deinit(source.alloc);
            for (page.hashes) |entry| try writeReplicaRow(source, entry.id, out);
            if (page.hashes.len < limit) break;
            const key = page.hashes[page.hashes.len - 1].id;
            @memcpy(last[0..key.len], key);
            after = last[0..key.len];
        }
        try out.writeInt(u32, 0, .little);
        if (source.schema_bytes != null and expected != null) {
            try ColumnTable.writeReplicaMarkers(source, ColumnTable.outcome_key_prefix, expected.?, out);
            try ColumnTable.writeReplicaMarkers(source, ColumnTable.operation_key_prefix, expected.?, out);
        }
        try sealer.finish();
    }

    /// Open the captured encrypted inode on a private staging lane. Row
    /// streaming reads a stable receipt even as the live file advances.
    pub fn exportReplicaCheckpoint(self: *Table, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, destination: []const u8) !void {
        const source = self.state();
        const parent = std.fs.path.dirname(destination) orelse ".";
        const staging = try StagedFile.init(source.alloc, source.io, parent);
        defer staging.deinit();
        try self.copyReplicaArchiveSnapshot(operator_secret, staging.path, expected);
        const checkpoint = try openWithSchema(source.alloc, source.io, staging.path, source.config, true, source.schema_bytes);
        defer checkpoint.close();
        const output = try std.Io.Dir.cwd().createFile(source.io, destination, .{ .exclusive = true, .permissions = .fromMode(0o600) });
        errdefer std.Io.Dir.cwd().deleteFile(source.io, destination) catch {};
        defer output.close(source.io);
        var buffer: [32 * 1024]u8 = undefined;
        var stream = output.writer(source.io, &buffer);
        try checkpoint.exportReplicaRows(operator_secret, expected, provider, identity, &stream.interface);
        try stream.end();
        try output.sync(source.io);
    }

    /// Import to an empty private enrollment. A caller discards the staged
    /// file after any failure and publishes the completed checkpoint with its
    /// matching projection through the Raft owner.
    pub fn importReplicaRows(self: *Table, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64) !u64 {
        const target = self.state();
        const a = target.alloc;
        try requireOperator(target.config.signing_secret, operator_secret);
        if (target.config.replica == null or target.config.enrollment != .confirmed or
            !db.openModeCanWrite(target.connection.open_mode) or target.frozen.load(.acquire)) return error.InvalidProtectedFieldPolicy;
        if (try self.orderedApplyReceipt() != null) return error.InvalidManagedApplyIdentity;
        {
            var first = try target.connection.db.scan(a, "", "", .{ .limit = 1 });
            defer first.deinit(a);
            if (first.hashes.len != 0) return error.InvalidManagedApplyIdentity;
        }
        const codec = @import("../encrypted_backup.zig");
        var opener = try codec.Opener.initScoped(a, provider, input, identity, max_plaintext_bytes);
        defer opener.deinit(a);
        const header = replicaRowsManifest(target.policy_digest, expected);
        const manifest = opener.manifest.bytes;
        if (manifest.len != header.len + 34 or !std.mem.eql(u8, manifest[0..header.len], &header)) return error.InvalidManagedApplyIdentity;
        var reader: ReplicaRowsReader = .{ .opener = &opener };
        var pending: RekeyBatch = .{ .alloc = a, .target = target, .work = .{} };
        defer pending.deinit();
        var key: [1024]u8 = undefined;
        var last: [1024]u8 = undefined;
        var last_len: usize = 0;
        var rows: u64 = 0;
        while (true) {
            const size = try reader.int(u32);
            if (size == 0) break;
            if (size > key.len) return error.InvalidProtectedDocumentKey;
            const row = key[0..size];
            try reader.read(row);
            try checkRow(row);
            if (std.mem.order(u8, last[0..last_len], row) != .lt) return error.CorruptInput;
            try readReplicaRow(&reader, &pending, row);
            @memcpy(last[0..row.len], row);
            last_len = row.len;
            rows = try std.math.add(u64, rows, 1);
        }
        try pending.flush();
        if (target.schema_bytes != null and expected != null) {
            try ColumnTable.readReplicaMarkers(target, ColumnTable.outcome_key_prefix, expected.?, &reader);
            try ColumnTable.readReplicaMarkers(target, ColumnTable.operation_key_prefix, expected.?, &reader);
        }
        if (reader.pending.len != 0 or try opener.nextFrame() != null) return error.CorruptInput;
        const proof = if (target.schema_bytes != null and expected != null) present: {
            var read = try target.connection.db.core.store.beginReadTxn();
            defer read.abort();
            break :present try ColumnTable.readOutcomeProof(&read, &ColumnTable.outcomeKey(expected.?.index), expected.?.term);
        } else null;
        if (!std.mem.eql(u8, manifest[header.len..], &replicaProofBytes(proof))) return error.InvalidManagedApplyIdentity;
        try target.connection.db.sync(true);
        if (expected) |receipt| try recordImportedPosition(target, receipt);
        return rows;
    }

    /// Build a private successor for this confirmed enrollment. Keep the
    /// file ID expected by metadata and generate fresh file and field keys.
    /// The caller coordinates publication with the matching Raft projection.
    pub fn stageReplicaCheckpoint(self: *Table, operator_secret: []const u8, expected: ?ColumnTable.AppliedReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64, destination: []const u8) !void {
        try self.stageReplicaCheckpointWithKeys(operator_secret, expected, provider, identity, input, max_plaintext_bytes, destination, null);
    }

    /// Stage with the providers and IDs selected by an authorized rotation.
    pub fn stageReplicaCheckpointWithKeys(self: *Table, operator_secret: []const u8, expected: ?ColumnTable.AppliedReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64, destination: []const u8, wrapping: ?ReplicaCheckpointKeys) !void {
        const owner = self.state();
        try requireOperator(owner.config.signing_secret, operator_secret);
        if (owner.config.replica == null or owner.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        const file_id = owner.config.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy;
        const commitment = try key_policy.ManagedFileExpectation.init(operator_secret, owner.file_keys.binding, file_id);
        var successor_config = owner.config;
        if (wrapping) |keys| {
            try contract.validateName(keys.file_key_id);
            try contract.validateName(keys.field_key_id);
            successor_config.file_keys = keys.file;
            successor_config.field_keys = keys.field;
            successor_config.file_wrapping_key_id = keys.file_key_id;
            successor_config.provision_field_wrapping_key_id = keys.field_key_id;
        }
        var provision_config = successor_config;
        provision_config.enrolled_file_id = null;
        provision_config.enrollment = .{ .reserved = .{
            .file_id = file_id,
            .tag = enrollmentTag(.reservation, operator_secret, owner.file_keys.binding, file_id),
            .installed_digest = commitment.installed_digest,
        } };
        const parent = std.fs.path.dirname(destination) orelse ".";
        const staging = try StagedFile.init(owner.alloc, owner.io, parent);
        defer staging.deinit();
        {
            const target = try createWithSchema(owner.alloc, owner.io, staging.path, provision_config, owner.schema_bytes);
            defer target.close();
            const position = if (expected) |receipt| receipt.position else null;
            _ = try target.importReplicaRows(operator_secret, position, provider, identity, input, max_plaintext_bytes);
        }
        const wrapping_ids: ReplicaCheckpointWrapping = if (wrapping) |keys| .{ .require_ids = .{ .file = keys.file_key_id, .field = keys.field_key_id } } else .none;
        if (!std.meta.eql(try verifyReplicaCheckpointWithConfig(owner, operator_secret, staging.path, successor_config, wrapping_ids), expected))
            return error.InvalidManagedApplyIdentity;
        try std.Io.Dir.cwd().renamePreserve(staging.path, .cwd(), destination, owner.io);
        fs.syncDirPortable(owner.io, parent) catch return error.OutcomeUnknown;
    }

    pub fn verifyReplicaCheckpoint(self: *Table, operator_secret: []const u8, path: []const u8, wrapping: ReplicaCheckpointWrapping) !?ColumnTable.AppliedReceipt {
        const owner = self.state();
        try requireOperator(owner.config.signing_secret, operator_secret);
        if (owner.config.replica == null or owner.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        return verifyReplicaCheckpointWithConfig(owner, operator_secret, path, owner.config, wrapping);
    }

    fn verifyReplicaCheckpointWithConfig(owner: *const State, operator_secret: []const u8, path: []const u8, config: Config, wrapping: ReplicaCheckpointWrapping) !?ColumnTable.AppliedReceipt {
        const target = try openWithSchema(owner.alloc, owner.io, path, config, true, owner.schema_bytes);
        defer target.close();
        _ = try target.verifiedArchiveFileIdWithWrapping(operator_secret, wrapping);
        return target.replicaArchiveReceipt();
    }

    fn recordImportedPosition(target: *State, receipt: db_types.OrderedApplyReceipt) !void {
        const receipts = @import("../db/apply_receipts.zig");
        var encoded: [receipts.ordered_apply_receipt_value_len]u8 = undefined;
        const entry = receipts.orderedApplyReceiptWrite(receipt, &encoded);
        try target.connection.db.core.store.put(entry.key, entry.value);
        try target.connection.db.sync(true);
    }

    const ReplicaRowsReader = struct {
        opener: *@import("../encrypted_backup.zig").Opener,
        pending: []const u8 = &.{},

        fn read(self: *ReplicaRowsReader, output: []u8) !void {
            var remaining = output;
            while (remaining.len != 0) {
                if (self.pending.len == 0) self.pending = (try self.opener.nextFrame()) orelse return error.EndOfStream;
                const count = @min(remaining.len, self.pending.len);
                @memcpy(remaining[0..count], self.pending[0..count]);
                remaining = remaining[count..];
                self.pending = self.pending[count..];
            }
        }

        fn int(self: *ReplicaRowsReader, comptime T: type) !T {
            var bytes: [@sizeOf(T)]u8 = undefined;
            try self.read(&bytes);
            return std.mem.readInt(T, &bytes, .little);
        }
    };

    fn readReplicaRow(reader: *ReplicaRowsReader, pending: *RekeyBatch, row: []const u8) !void {
        const a = pending.alloc;
        const target = pending.target;
        const version = try reader.int(u64);
        const ttl_source: ?i128 = switch (try reader.int(u8)) {
            0 => null,
            1 => try reader.int(i128),
            else => return error.CorruptInput,
        };
        const length = try reader.int(u32);
        if (length == 0 or length > 2 * max_document) return error.CorruptInput;
        const skeleton = try a.alloc(u8, length);
        defer a.free(skeleton);
        try reader.read(skeleton);
        var parsed = try parseDocument(a, skeleton, 2 * max_document, target.config.policy.nested());
        defer parsed.deinit();
        for (target.config.policy.paths()) |path| {
            const field = (locateField(&parsed.value, path) orelse return error.CorruptInput).value;
            if (field.* != .null) return error.CorruptInput;
            const size = try reader.int(u32);
            if (size > max_string) return error.ProtectedFieldTooLarge;
            var private: record.SecretBytes = .{ .bytes = try a.alloc(u8, size) };
            defer private.deinit(a);
            try reader.read(private.bytes);
            field.* = .{ .string = try target.seal(parsed.arena.allocator(), row, target.fieldContext(path), private.bytes) };
        }
        const encoded = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        try pending.append(row, encoded, version, ttl_source);
    }

    fn writeReplicaRow(source: *State, row: []const u8, out: *std.Io.Writer) !void {
        try checkRow(row);
        const a = source.alloc;
        const options: @import("../db/types.zig").LookupOptions = .{
            .include_all_fields = true,
            // Document lookups return their stored version with the primary
            // observation. The relational path reads the version itself.
            .include_primary_version = source.schema_bytes == null,
            .prefer_stored_relational_version = source.schema_bytes != null,
        };
        var saved = (try source.connection.db.lookup(a, row, options)) orelse return error.SourceFileChanged;
        defer saved.deinit(a);
        const version = saved.version orelse return error.CorruptInput;
        const ttl = try @import("../ttl.zig").readSourceTimestamp(source.connection.db.core.store, a, row);
        var parsed = try parseDocument(a, saved.json, 2 * max_document, source.config.policy.nested());
        defer parsed.deinit();
        const paths = source.config.policy.paths();
        var ciphertext: [definition.max_protected_fields][]const u8 = undefined;
        for (paths, ciphertext[0..paths.len]) |path, *encoded| {
            const field = (locateField(&parsed.value, path) orelse return error.CorruptInput).value;
            if (field.* != .string) return error.CorruptInput;
            encoded.* = field.string;
            field.* = .null;
        }
        const skeleton = try std.json.Stringify.valueAlloc(parsed.arena.allocator(), parsed.value, .{});
        try out.writeInt(u32, @intCast(row.len), .little);
        try out.writeAll(row);
        try out.writeInt(u64, version, .little);
        try out.writeByte(@intFromBool(ttl != null));
        if (ttl) |origin| try out.writeInt(i128, origin, .little);
        try out.writeInt(u32, @intCast(skeleton.len), .little);
        try out.writeAll(skeleton);
        for (paths, ciphertext[0..paths.len]) |path, encoded| {
            var private = try source.unseal(a, row, source.fieldContext(path), encoded);
            defer private.deinit(a);
            try out.writeInt(u32, @intCast(private.bytes.len), .little);
            try out.writeAll(private.bytes);
        }
    }

    pub fn verifyFieldWrapper(self: *Table, operator_secret: []const u8, expected: []const u8) !void {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        const field = try s.authenticatedFieldRecord();
        defer s.alloc.free(field);
        if (!std.mem.eql(u8, (try record.decode(field)).key_id, expected)) return error.InvalidProtectedFieldPolicy;
    }

    /// The owner holds the sole writer handle. Anchor the freeze to the source
    /// image itself so maintenance commits and cold opens keep the cut valid.
    pub fn fieldRekeyFence(self: *Table, secret: []const u8, successor: [16]u8, mode: FenceMode) !void {
        const s = self.state();
        try requireOperator(s.config.signing_secret, secret);
        s.rekey_mutex.lockUncancelable(s.io);
        defer s.rekey_mutex.unlock(s.io);
        try updateRekeyFence(s, successor, mode);
    }

    fn updateRekeyFence(s: *State, successor: [16]u8, mode: FenceMode) !void {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        const store = s.connection.backend.native_docstore.?;
        const saved = try store.getCatalogRecordAlloc(s.alloc, rekey_fence);
        defer if (saved) |bytes| s.alloc.free(bytes);
        const frozen = if (saved) |bytes| bytes.len != 0 else false;
        if (frozen and !std.mem.eql(u8, saved.?, &successor)) return error.SourceFileChanged;
        if (mode == .verify and (!frozen or s.rekey_fence_sync_pending)) return error.SourceFileChanged;
        if ((mode == .install and !frozen) or (mode == .release and frozen)) {
            s.frozen.store(true, .release);
            s.rekey_fence_sync_pending = true;
            try store.putCatalogRecord(rekey_fence, if (mode == .release) "" else &successor);
        }
        // A retry may see a record written before a failed sync.
        if (mode != .verify and s.rekey_fence_sync_pending) {
            try s.connection.db.sync(true);
            s.rekey_fence_sync_pending = false;
        }
        s.frozen.store(mode != .release, .release);
    }

    pub const RekeyWindow = union(enum) {
        next,
        /// A repeated turn observes at most the page committed since this cursor.
        after_rows: u64,
        /// Verification and publication cannot extend an incomplete copy.
        sealed_rows: u64,
    };

    /// Copy a bounded page from the fenced source into an independently
    /// enrolled successor. A crash can leave a prefix copied before its
    /// checkpoint. Authenticate such rows and preserve their write versions.
    pub fn copyFieldRekeyPage(self: *Table, destination: *Table, operator_secret: []const u8, limit: u32) !RekeyProgress {
        return self.advanceFieldRekey(destination, operator_secret, limit, .next, .{});
    }

    /// A verified turn must only observe the completed copy. A missing or
    /// earlier checkpoint cannot turn a publication retry into another copy.
    pub fn advanceFieldRekey(self: *Table, destination: *Table, operator_secret: []const u8, limit: u32, window: RekeyWindow, work: CopyWork) !RekeyProgress {
        try work.check();
        const source = self.state();
        const target = destination.state();
        try requireOperator(source.config.signing_secret, operator_secret);
        try requireOperator(target.config.signing_secret, operator_secret);
        if (!std.mem.eql(u8, &source.file_keys.binding, &target.file_keys.binding)) return error.InvalidProtectedFieldPolicy;
        const source_id = source.config.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy;
        const target_id = target.config.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy;
        if (std.mem.eql(u8, &source_id, &target_id)) return error.InvalidProtectedFieldPolicy;
        source.rekey_mutex.lockUncancelable(source.io);
        defer source.rekey_mutex.unlock(source.io);
        try updateRekeyFence(source, target_id, .verify);
        return copyRekeyRowsPage(source, target, limit, null, window, work);
    }

    /// Reseal rows from a verified read-only checkpoint into a private,
    /// independently enrolled replica. The transfer manifest supplies the
    /// primary image digest and selected receipt. Replay metadata is installed
    /// separately, before the caller publishes the staged replica.
    pub fn copyReplicaImportPage(self: *Table, destination: *Table, source_secret: []const u8, target_secret: []const u8, image_digest: [32]u8, expected: ?db_types.OrderedApplyReceipt, limit: u32) !RekeyProgress {
        try self.requireReplicaImport(destination, source_secret, target_secret, image_digest, expected);
        if (try destination.orderedApplyReceipt() != null) return error.InvalidProtectedFieldPolicy;
        return copyRekeyRowsPage(self.state(), destination.state(), limit, image_digest, .next, .{});
    }

    fn requireReplicaImport(self: *Table, destination: *Table, source_secret: []const u8, target_secret: []const u8, image_digest: [32]u8, expected: ?db_types.OrderedApplyReceipt) !void {
        const source = self.state();
        const target = destination.state();
        try requireOperator(source.config.signing_secret, source_secret);
        try requireOperator(target.config.signing_secret, target_secret);
        const donor = source.config.replica orelse return error.InvalidProtectedFieldPolicy;
        const recipient = target.config.replica orelse return error.InvalidProtectedFieldPolicy;
        if (source.config.enrollment != .confirmed or target.config.enrollment != .confirmed or
            db.openModeCanWrite(source.connection.open_mode) or !std.meta.eql(donor.group, recipient.group) or
            std.mem.eql(u8, &donor.store_enrollment, &recipient.store_enrollment) or
            !std.mem.eql(u8, &source.policy_digest, &target.policy_digest) or std.mem.allEqual(u8, &image_digest, 0))
            return error.InvalidProtectedFieldPolicy;
        const receipt = try self.orderedApplyReceipt();
        if (!std.meta.eql(receipt, expected)) return error.SourceFileChanged;
        if (!db.openModeCanWrite(target.connection.open_mode)) return error.ReadOnly;
    }

    /// Finish a private import. The ordered cursor becomes durable only after
    /// the row copy and all replay metadata commits have succeeded.
    pub fn finishReplicaImport(self: *Table, destination: *Table, source_secret: []const u8, target_secret: []const u8, image_digest: [32]u8, expected: ?db_types.OrderedApplyReceipt) !void {
        try self.requireReplicaImport(destination, source_secret, target_secret, image_digest, expected);
        const source = self.state();
        const target = destination.state();
        const source_id = source.config.enrolled_file_id orelse return error.InvalidManagedApplyIdentity;
        const target_id = target.config.enrolled_file_id orelse return error.InvalidManagedApplyIdentity;
        const saved = (try target.connection.backend.native_docstore.?.getCatalogRecordAlloc(target.alloc, replica_import_checkpoint)) orelse return error.InvalidManagedApplyIdentity;
        defer target.alloc.free(saved);
        if (saved.len < progress_header + 32 or saved.len > progress_header + 32 + 1024 or saved[40] != 1 or
            !std.mem.eql(u8, saved[0..16], &source_id) or !std.mem.eql(u8, saved[16..32], &target_id) or
            !std.mem.eql(u8, saved[progress_header..][0..32], &image_digest)) return error.InvalidManagedApplyIdentity;
        const position = expected orelse return;
        const source_receipt = try self.replicaArchiveReceipt();
        if (try destination.replicaArchiveReceipt()) |current| {
            if (!std.meta.eql(source_receipt, @as(?ColumnTable.AppliedReceipt, current))) return error.InvalidManagedApplyIdentity;
            try target.connection.db.sync(true);
            return;
        }
        if (source.schema_bytes != null) {
            try ColumnTable.copyReplicaMarkers(source, target, ColumnTable.outcome_key_prefix, position);
            try ColumnTable.copyReplicaMarkers(source, target, ColumnTable.operation_key_prefix, position);
        }
        try target.connection.db.sync(true);
        try recordImportedPosition(target, position);
        const restored = try destination.replicaArchiveReceipt();
        if (!std.meta.eql(source_receipt, restored)) return error.InvalidManagedApplyIdentity;
    }

    fn copyRekeyRowsPage(source: *State, target: *State, limit: u32, image_digest: ?[32]u8, window: RekeyWindow, work: CopyWork) !RekeyProgress {
        try work.check();
        const source_id = source.config.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy;
        const target_id = target.config.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy;
        if (limit == 0 or limit > 256 or std.mem.eql(u8, &source_id, &target_id)) return error.InvalidProtectedFieldPolicy;
        if (!db.openModeCanWrite(target.connection.open_mode)) return error.ReadOnly;

        const progress_key = if (image_digest != null) replica_import_checkpoint else rekey_checkpoint;
        const header_size: usize = progress_header + @as(usize, if (image_digest != null) 32 else 0);
        const store = target.connection.backend.native_docstore.?;
        const retained = try store.getCatalogRecordAlloc(source.alloc, progress_key);
        defer if (retained) |bytes| source.alloc.free(bytes);
        var rows: u64 = 0;
        var after: []const u8 = "";
        if (retained) |bytes| {
            if (bytes.len < header_size or bytes.len > header_size + 1024 or
                !std.mem.eql(u8, bytes[0..16], &source_id) or !std.mem.eql(u8, bytes[16..32], &target_id) or bytes[40] > 1) return error.CorruptInput;
            if (image_digest) |digest| {
                if (!std.mem.eql(u8, &digest, bytes[progress_header..header_size])) return error.SourceFileChanged;
            }
            rows = std.mem.readInt(u64, bytes[32..40], .little);
            after = bytes[header_size..];
            if ((rows == 0) != (after.len == 0)) return error.CorruptInput;
        }
        const done = if (retained) |bytes| bytes[40] == 1 else false;
        switch (window) {
            .next => {},
            .sealed_rows => |expected| if (!done or expected != rows) return error.SourceFileChanged,
            .after_rows => |cursor| {
                if (cursor > rows or rows - cursor > limit) return error.SourceFileChanged;
                // A non-final page is always full. Only the last page may be
                // short, including a sealed empty source.
                if (!done and cursor != rows and rows - cursor != limit) return error.SourceFileChanged;
            },
        }
        if (done or (window == .after_rows and window.after_rows != rows)) {
            // The last attempt may have lost its sync acknowledgement.
            try target.connection.db.sync(true);
            return .{ .rows_copied = rows, .complete = done };
        }
        // One lookahead identity avoids an empty final publication call. A
        // target range seek locates the prefix written before an interrupted
        // checkpoint, instead of doing a target lookup for every fresh row.
        const options: @import("../db/types.zig").ScanOptions = .{ .resume_from_key = after.len != 0, .limit = limit + 1 };
        var page = try source.connection.db.scan(source.alloc, after, "", options);
        defer page.deinit(source.alloc);
        var previous = try target.connection.db.scan(source.alloc, after, "", options);
        defer previous.deinit(source.alloc);
        if (previous.hashes.len > page.hashes.len) return error.InvalidProtectedFieldPolicy;
        for (previous.hashes, page.hashes[0..previous.hashes.len]) |found, wanted| {
            if (!std.mem.eql(u8, found.id, wanted.id)) return error.InvalidProtectedFieldPolicy;
        }
        var pending: RekeyBatch = .{ .alloc = source.alloc, .target = target, .work = work };
        defer pending.deinit();
        const count = @min(page.hashes.len, limit);
        for (page.hashes[0..count], 0..) |entry, i| {
            try checkRow(entry.id);
            try work.check();
            try copyRekeyRow(source, &pending, entry.id, i < previous.hashes.len);
            after = entry.id;
        }
        try pending.flush();
        try work.check();
        rows = try std.math.add(u64, rows, count);
        const complete = count == page.hashes.len;
        var next: [progress_header + 32 + 1024]u8 = undefined;
        next[0..16].* = source_id;
        next[16..32].* = target_id;
        std.mem.writeInt(u64, next[32..40], rows, .little);
        next[40] = @intFromBool(complete);
        if (image_digest) |digest| next[progress_header..][0..32].* = digest;
        @memcpy(next[header_size..][0..after.len], after);
        try store.putCatalogRecord(progress_key, next[0 .. header_size + after.len]);
        try target.connection.db.sync(true);
        return .{ .rows_copied = rows, .complete = complete };
    }

    // Keep only ciphertext between row transforms. Replay metadata lets a
    // single storage commit restore distinct versions in any primary-key order.
    const RekeyBatch = struct {
        alloc: A,
        target: *State,
        writes: std.ArrayListUnmanaged(@import("../db/types.zig").BatchWrite) = .empty,
        versions: std.StringHashMapUnmanaged(u64) = .empty,
        ttl_sources: std.StringHashMapUnmanaged(i128) = .empty,
        bytes: usize = 0,
        work: CopyWork,

        fn releaseRows(self: *RekeyBatch) void {
            for (self.writes.items) |write| {
                self.alloc.free(write.key);
                self.alloc.free(write.value);
            }
            self.writes.clearRetainingCapacity();
            self.versions.clearRetainingCapacity();
            self.ttl_sources.clearRetainingCapacity();
            self.bytes = 0;
        }

        fn deinit(self: *RekeyBatch) void {
            self.releaseRows();
            self.writes.deinit(self.alloc);
            self.versions.deinit(self.alloc);
            self.ttl_sources.deinit(self.alloc);
        }

        fn append(self: *RekeyBatch, key: []const u8, ciphertext: []u8, version: u64, ttl_source: ?i128) !void {
            errdefer self.alloc.free(ciphertext);
            if (try self.work.needsFlush(self.bytes, key.len, ciphertext.len)) try self.flush();
            const bytes = ciphertext.len + key.len;
            const owned_key = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(owned_key);
            try self.versions.putNoClobber(self.alloc, owned_key, version);
            if (ttl_source) |origin| try self.ttl_sources.putNoClobber(self.alloc, owned_key, origin);
            try self.writes.append(self.alloc, .{ .key = owned_key, .value = ciphertext });
            self.bytes += bytes;
        }

        fn flush(self: *RekeyBatch) !void {
            try self.work.check();
            if (self.writes.items.len == 0) return;
            try self.target.connection.db.batchInternal(.{ .writes = self.writes.items, .sync_level = .write }, null, .{
                .restore_timestamps = &self.versions,
                .restore_ttl_sources = &self.ttl_sources,
                .preserve_logical_values = true,
            });
            self.releaseRows();
        }
    };

    fn copyRekeyRow(source: *State, pending: *RekeyBatch, row: []const u8, already_copied: bool) !void {
        const target = pending.target;
        const a = source.alloc;
        const options: @import("../db/types.zig").LookupOptions = .{
            .include_all_fields = true,
            .include_primary_version = true,
            .prefer_stored_relational_version = source.schema_bytes != null,
        };
        var saved = (try source.connection.db.lookup(a, row, options)) orelse return error.SourceFileChanged;
        defer saved.deinit(a);
        const version = saved.version orelse return error.CorruptInput;
        const ttl = @import("../ttl.zig");
        const ttl_source = try ttl.readSourceTimestamp(source.connection.db.core.store, a, row);
        var parsed = try parseDocument(a, saved.json, 2 * max_document, source.config.policy.nested());
        defer parsed.deinit();
        var prior_doc: ?std.json.Parsed(std.json.Value) = null;
        defer if (prior_doc) |*other| other.deinit();
        if (already_copied) {
            var prior = (try target.connection.db.lookup(a, row, options)) orelse return error.SourceFileChanged;
            defer prior.deinit(a);
            if (prior.version != version or ttl_source != try ttl.readSourceTimestamp(target.connection.db.core.store, a, row)) return error.InvalidProtectedFieldPolicy;
            prior_doc = try parseDocument(a, prior.json, 2 * max_document, target.config.policy.nested());
        }
        for (source.config.policy.paths()) |path| {
            const field = (locateField(&parsed.value, path) orelse return error.CorruptInput).value;
            if (field.* != .string) return error.CorruptInput;
            var private = try source.unseal(a, row, source.fieldContext(path), field.string);
            defer private.deinit(a);
            if (prior_doc) |*other| {
                const copy = (locateField(&other.value, path) orelse return error.CorruptInput).value;
                if (copy.* != .string) return error.CorruptInput;
                var verified = try target.unseal(a, row, target.fieldContext(path), copy.string);
                defer verified.deinit(a);
                if (!std.mem.eql(u8, verified.bytes, private.bytes)) return error.InvalidProtectedFieldPolicy;
                field.* = copy.*;
            } else {
                const sealed = try target.seal(parsed.arena.allocator(), row, target.fieldContext(path), private.bytes);
                field.* = .{ .string = sealed };
            }
        }
        if (prior_doc) |other| {
            if (!@import("../../api/json_helpers.zig").jsonValuesEqual(parsed.value, other.value))
                return error.InvalidProtectedFieldPolicy;
            return;
        }
        const encoded = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        try pending.append(row, encoded, version, ttl_source);
    }

    /// Read both enrolled key envelopes and prove current control of their
    /// providers before publishing this physical identity in the catalog.
    pub fn confirmEnrollment(self: *Table, operator_secret: []const u8) ![16]u8 {
        return self.confirmEnrollmentWithWrapping(operator_secret, .none);
    }

    pub const ReplicaCheckpointWrapping = union(enum) {
        none,
        require_ids: ReplicaCheckpointWrappingIds,
        require_digest: [32]u8,
    };

    fn confirmEnrollmentWithWrapping(self: *Table, operator_secret: []const u8, wrapping: ReplicaCheckpointWrapping) ![16]u8 {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        var generation = try s.authenticatedGeneration();
        defer generation.deinit(s.alloc);
        const encoded = try s.authenticatedFieldRecord();
        defer s.alloc.free(encoded);
        switch (wrapping) {
            .none => {},
            .require_ids => |ids| {
                if (!std.mem.eql(u8, ids.file, try State.fileWrappingId(generation.envelope)) or
                    !std.mem.eql(u8, ids.field, (try record.decode(encoded)).key_id)) return error.Forbidden;
            },
            .require_digest => |expected| {
                const digest = try key_policy.managedReplicaWrappingDigest(try State.fileWrappingId(generation.envelope), (try record.decode(encoded)).key_id);
                if (!std.crypto.timing_safe.eql([32]u8, expected, digest)) return error.Forbidden;
            },
        }
        return generation.cipher.file_id;
    }

    pub fn requireReplicaWrappingDigest(self: *Table, operator_secret: []const u8, digest: [32]u8) !void {
        _ = try self.confirmEnrollmentWithWrapping(operator_secret, .{ .require_digest = digest });
    }

    /// The offline coordinator holds the exclusive embedded handle. Surface
    /// any outstanding writer error before closing it and bind the next
    /// read-only observation to the file we actually opened.
    pub fn inventoryFileStat(self: *Table, operator_secret: []const u8) !std.Io.File.Stat {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        if (db.openModeCanWrite(s.connection.open_mode)) try s.connection.db.sync(true);
        return s.connection.backend.native_docstore.?.file.file.stat(s.io);
    }

    /// Reauthenticate the two active wrappers even if their unwrapped data
    /// keys are cached. This evidence describes only the selected generation.
    pub fn keyDependenciesJson(self: *Table, a: A, operator_secret: []const u8) ![]u8 {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        var generation = try s.authenticatedGeneration();
        defer generation.deinit(s.alloc);
        var verified: record.KeyDependency = undefined;
        const field = try s.authenticatedFieldRecordWithDependency(&verified);
        defer s.alloc.free(field);
        return dependencyJson(a, s, &generation, verified, field);
    }

    fn dependencyJson(a: A, s: *State, generation: *const @import("native.zig").GenerationKey, verified: record.KeyDependency, field: []const u8) ![]u8 {
        // Both file layers and the field record are already authenticated.
        // Read their metadata without another provider call.
        const protection = try FileProtection.fromAuthenticated(generation.envelope);
        const file_record = protection.dependency.describe(.file);
        const field_record = verified.describe(.field);
        // Rewrapping back to a previous key ID changes the envelope without
        // changing its owner or provider. Bind the exact authenticated bytes.
        const file_digest = envelopeDigest(generation.envelope);
        const field_digest = envelopeDigest(field);
        // Keep the flat projection for SDKs and report both authenticated
        // members against the same physical owner for recovery tooling.
        return std.json.Stringify.valueAlloc(a, .{
            .file_id = std.fmt.bytesToHex(generation.cipher.file_id, .lower)[0..],
            .policy_id = std.fmt.bytesToHex(s.config.policy.id, .lower)[0..],
            .file_cipher = generation.cipher.suite.name(),
            .file_envelope_cipher = protection.envelope_cipher.name(),
            .file_scope_cipher = file_record.cipher,
            .field_value_cipher = value_suite.name(),
            .field_envelope_cipher = field_record.cipher,
            .file_wrapping_key_id = file_record.key_reference,
            .field_wrapping_key_id = field_record.key_reference,
            .key_dependencies = .{
                .kind = @as([]const u8, if (s.column_schema != null) "relational" else "document"),
                .primary_binding = std.fmt.bytesToHex(s.file_keys.binding, .lower)[0..],
                .file_envelope_sha256 = std.fmt.bytesToHex(file_digest, .lower)[0..],
                .field_envelope_sha256 = std.fmt.bytesToHex(field_digest, .lower)[0..],
                .file = file_record,
                .field = field_record,
            },
        }, .{});
    }

    /// Capture the predecessor's wrapper identifiers from the authenticated
    /// file. The field envelope is inside authenticated pages. Its provider
    /// may be unavailable during a file-only rewrap.
    pub fn generationKeyDependencies(self: *Table, a: A, operator_secret: []const u8) !GenerationKeyDependencies {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        var generation = try s.authenticatedGeneration();
        defer generation.deinit(s.alloc);
        const field = (try s.connection.backend.native_docstore.?.getCatalogRecordAlloc(s.alloc, s.catalogKey())) orelse
            return error.ProtectedFieldKeyRequired;
        defer s.alloc.free(field);
        const envelope = try record.KeyDependency.fromAuthenticated(field, .direct);
        if (!envelope.identity.eql(s.keyIdentity())) return error.CorruptInput;
        if (!envelope.eql(s.field_dependency orelse return error.ProtectedFieldKeyRequired)) return error.SourceFileChanged;
        const registered = (try s.connection.backend.native_docstore.?.file.keyDependency()) orelse return error.LiteFileKeyRequired;
        const file_wrapping_key_id = try a.dupe(u8, registered.key_id);
        errdefer a.free(file_wrapping_key_id);
        var envelope_digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(generation.envelope, &envelope_digest, .{});
        return .{
            .file_id = generation.cipher.file_id,
            .file_cipher = generation.cipher.suite,
            .file_wrapping_key_id = file_wrapping_key_id,
            .field_wrapping_key_id = try a.dupe(u8, envelope.key_id),
            .file_envelope_sha256 = envelope_digest,
        };
    }

    pub fn verifyGenerationKeyDependencies(self: *Table, operator_secret: []const u8, expected: GenerationKeyDependencies, report: ?*DependencyReport) !std.Io.File.Stat {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        var generation = try s.authenticatedGeneration();
        defer generation.deinit(s.alloc);
        if (!std.mem.eql(u8, &generation.cipher.file_id, &expected.file_id) or
            generation.cipher.suite != expected.file_cipher or
            !std.mem.eql(u8, try State.fileWrappingId(generation.envelope), expected.file_wrapping_key_id)) return error.SourceFileChanged;
        if (expected.file_envelope_sha256) |recorded| {
            var actual: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(generation.envelope, &actual, .{});
            if (!std.crypto.timing_safe.eql([32]u8, recorded, actual)) return error.SourceFileChanged;
        }
        var verified: record.KeyDependency = undefined;
        const field = try s.authenticatedFieldRecordWithDependency(&verified);
        defer s.alloc.free(field);
        if (!std.mem.eql(u8, verified.key_id, expected.field_wrapping_key_id)) return error.SourceFileChanged;
        if (report) |out| out.bytes = try dependencyJson(out.allocator, s, &generation, verified, field);
        return s.connection.backend.native_docstore.?.file.file.stat(s.io);
    }

    pub fn signedEnrollment(self: *Table, operator_secret: []const u8) !EnrollmentReceipt {
        const id = try self.confirmEnrollment(operator_secret);
        const s = self.state();
        if (s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        return .{ .file_id = id, .tag = s.config.enrollment.confirmed };
    }

    /// The integrity walk checks the recoverable active image using the
    /// native store's page, tree, allocator and redo validation.
    pub fn verifyArchiveAccess(self: *Table, operator_secret: []const u8) !void {
        _ = try self.verifiedArchiveFileId(operator_secret);
    }

    pub fn verifiedArchiveFileId(self: *Table, operator_secret: []const u8) ![16]u8 {
        return self.verifiedArchiveFileIdWithWrapping(operator_secret, .none);
    }

    fn verifiedArchiveFileIdWithWrapping(self: *Table, operator_secret: []const u8, wrapping: ReplicaCheckpointWrapping) ![16]u8 {
        const id = try self.confirmEnrollmentWithWrapping(operator_secret, wrapping);
        const checked = try self.state().connection.backend.check();
        if (!checked.valid) return error.CorruptInput;
        return id;
    }

    /// Copy a stable ciphertext-only child image. Publish the new path only
    /// after a cold verification of the captured policy and both key scopes.
    pub fn copyArchiveSnapshot(self: *Table, operator_secret: []const u8, destination: []const u8) !void {
        return self.copyArchiveSnapshotAt(operator_secret, destination, .ordinary);
    }

    /// Export the encrypted primary image only if it contains the exact
    /// ordered receipt selected by the caller. Null selects an empty receipt.
    /// Check the staged image, since the source can commit during capture.
    pub fn copyReplicaArchiveSnapshot(self: *Table, operator_secret: []const u8, destination: []const u8, expected: ?db_types.OrderedApplyReceipt) !void {
        return self.copyArchiveSnapshotAt(operator_secret, destination, .{ .replica = expected });
    }

    const ArchiveCut = union(enum) { ordinary, replica: ?db_types.OrderedApplyReceipt };

    fn replicaArchiveReceipt(self: *Table) !?ColumnTable.AppliedReceipt {
        if (self.state().schema_bytes != null) {
            const columns: *ColumnTable = @ptrCast(self);
            return columns.appliedReceipt();
        }
        const position = (try self.orderedApplyReceipt()) orelse return null;
        return .{ .position = position, .proof = null };
    }

    fn copyArchiveSnapshotAt(self: *Table, operator_secret: []const u8, destination: []const u8, cut: ArchiveCut) !void {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        if (s.config.field_keys == null) return error.ProtectedFieldKeyRequired;
        const source_receipt = if (cut == .replica) receipt: {
            if (s.config.replica == null or s.config.enrollment != .confirmed)
                return error.InvalidProtectedFieldPolicy;
            if (cut.replica) |expected| {
                if (expected.term == 0 or expected.index == 0) return error.InvalidManagedApplyIdentity;
            }
            const read = try self.replicaArchiveReceipt();
            const position = if (read) |value| value.position else null;
            if (!std.meta.eql(cut.replica, position)) return error.SourceFileChanged;
            break :receipt read;
        } else null;
        const parent = std.fs.path.dirname(destination) orelse ".";
        const staging = try StagedFile.init(s.alloc, s.io, parent);
        defer staging.deinit();
        _ = try s.connection.backend.copyStableSnapshot(staging.path, false);
        {
            const candidate = try Table.openWithSchema(s.alloc, s.io, staging.path, s.config, true, s.schema_bytes);
            defer candidate.close();
            try candidate.verifyArchiveAccess(operator_secret);
            if (cut == .replica and !std.meta.eql(source_receipt, try candidate.replicaArchiveReceipt()))
                return error.SourceFileChanged;
        }
        try std.Io.Dir.cwd().renamePreserve(staging.path, .cwd(), destination, s.io);
        fs.syncDirPortable(s.io, parent) catch return error.OutcomeUnknown;
    }

    /// Produce a complete standalone physical snapshot under the destination
    /// wrapping key. The file identity and field-record AAD are preserved.
    pub fn copyRewrappedFile(self: *Table, operator_secret: []const u8, destination: []const u8, provider: record.KeyProvider, target_id: []const u8) !@import("backend.zig").StableSnapshotReport {
        return self.copyRewrappedFileWithWork(operator_secret, destination, provider, target_id, std.math.maxInt(u64), .{});
    }

    pub fn copyRewrappedFileWithWork(self: *Table, operator_secret: []const u8, destination: []const u8, provider: record.KeyProvider, target_id: []const u8, limit: u64, work: CopyWork) !@import("backend.zig").StableSnapshotReport {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        try contract.validateName(target_id);
        var keys = s.file_keys;
        keys.provider = provider;
        keys.rotation_key_id = target_id;
        try work.check();
        const cancel: @import("../maintenance.zig").CancelToken = .{ .parent = work.cancellation() };
        return s.connection.backend.copyStableSnapshotWithLimits(destination, false, .{ .rotation = .{ .mode = .rewrap, .provider = keys.scoped() } }, limit, if (work.deadline != null) &cancel else null) catch |err| switch (err) {
            error.QueryCandidateBudgetExceeded => return error.LiteStorageBudgetExceeded,
            else => return err,
        };
    }

    /// Check the recoverable committed image before enrollment or unlink.
    /// The caller separately verifies the exact signed key and file identity.
    pub fn verifyFileIntegrity(self: *Table, operator_secret: []const u8, work: CopyWork) !void {
        const s = self.state();
        try requireOperator(s.config.signing_secret, operator_secret);
        try work.check();
        const cancel: @import("../maintenance.zig").CancelToken = .{ .parent = work.cancellation() };
        const checked = try s.connection.backend.checkWithCancel(&cancel);
        if (!checked.valid) return error.CorruptInput;
        try work.check();
    }

    pub const Mutation = struct {
        key: []const u8,
        /// A null value deletes the document.
        document: ?[]const u8,

        fn payload(self: Mutation) ?MutationPayload {
            return .{ .json = self.document orelse return null };
        }
    };

    pub const max_batch_count = 1024;
    pub const max_batch_bytes = 16 * 1024 * 1024;

    fn encodeDocument(s: *State, row: []const u8, json: []const u8) ![]u8 {
        try checkRow(row);
        var parsed = try parseDocument(s.alloc, json, max_document, s.config.policy.nested());
        defer parsed.deinit();
        var fields = try privateDocumentInputs(&parsed.value, s.config.policy.paths());
        defer fields.wipe();
        for (s.config.policy.paths(), fields.values[0..fields.count]) |path, value| {
            const encoded = try s.seal(parsed.arena.allocator(), row, s.fieldContext(path), value.string);
            value.* = .{ .string = encoded };
        }
        return std.json.Stringify.valueAlloc(s.alloc, parsed.value, .{});
    }

    pub fn put(self: *Table, token: []const u8, row: []const u8, json: []const u8) !void {
        const s = self.state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        const stored = try encodeDocument(s, row, json);
        defer s.alloc.free(stored);
        // Wrapping on first use can contact an external provider. Recheck the
        // role revision and token lifetime before submitting the mutation.
        try s.commitGranted(grant, .{ .writes = &.{.{ .key = row, .value = stored }}, .sync_level = .write });
    }

    pub fn batch(self: *Table, token: []const u8, mutations: []const Mutation) !void {
        const s = self.state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        if (mutations.len == 0) return;
        var prepared = try prepareMutations(s, mutations);
        defer prepared.deinit(s.alloc);
        // Wrapping can contact an external provider. Recheck the admitted
        // principal before the native commit.
        try s.commitGranted(grant, prepared.request());
    }

    pub fn authorizeCommitted(self: *Table, token: []const u8, mutations: []const Mutation) !void {
        try authorizeCommittedMutations(self.state(), token, mutations, null);
    }

    /// Apply an already authorized Raft entry through a managed file owner.
    /// The row mutations and the ordered receipt share one primary commit.
    pub fn applyCommitted(self: *Table, position: CommittedPosition, mutations: []const Mutation) !void {
        try applyCommittedMutations(self.state(), position, mutations, false);
    }

    pub fn orderedApplyReceipt(self: *Table) !?db_types.OrderedApplyReceipt {
        const s = self.state();
        if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        return s.connection.db.orderedApplyReceipt();
    }

    /// Accept the scalar subset of the public document transform operations.
    /// The native mutation sees ciphertext for a private replacement, and
    /// unchanged private fields never require the field wrapping provider.
    pub fn patch(self: *Table, token: []const u8, row: []const u8, json: []const u8, expected_version: ?u64) !void {
        const s = self.state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        try checkRow(row);
        if (json.len > max_document) return error.ProtectedFieldTooLarge;
        // JSON decoding can retain escaped private strings even on failure.
        // Keep its complete parse region bounded and wipe it on every exit.
        const storage = try s.alloc.alloc(u8, 8192 + 8 * json.len);
        defer {
            std.crypto.secureZero(u8, storage);
            s.alloc.free(storage);
        }
        var fixed = std.heap.FixedBufferAllocator.init(storage);
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, fixed.allocator(), json, .{ .duplicate_field_behavior = .@"error", .max_value_len = max_document }) catch |err| switch (err) {
            error.OutOfMemory => return error.ProtectedFieldTooLarge,
            else => return error.InvalidArgument,
        };
        if (parsed != .array or parsed.array.items.len == 0 or parsed.array.items.len > 256) return error.InvalidArgument;
        const mutation = @import("../db/mutation_values.zig");
        var scratch = std.heap.ArenaAllocator.init(s.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        const ops = try a.alloc(mutation.TransformOp, parsed.array.items.len);
        for (parsed.array.items, ops) |item, *operation| {
            if (item != .object) return error.InvalidArgument;
            const op = item.object.get("op") orelse return error.InvalidArgument;
            const path = item.object.get("path") orelse return error.InvalidArgument;
            if (op != .string or path != .string) return error.InvalidArgument;
            const field = if (std.mem.startsWith(u8, path.string, "$.")) path.string[2..] else path.string;
            if (!validPath(field, s.config.policy.nested())) return error.UnsupportedProtectedDocument;
            const target = definition.classifyPath(s.config.policy.paths(), field);
            if (target == .overlaps_private) return error.UnsupportedProtectedDocument;
            const verb = for ([_]mutation.TransformOpType{ .set, .unset, .inc, .min, .max }) |v| {
                if (std.mem.eql(u8, op.string, mutation.transformOpText(v))) break v;
            } else return error.UnsupportedProtectedDocument;
            const private = target == .private;
            if (private and verb != .set) return error.UnsupportedProtectedDocument;
            const value = item.object.get("value");
            if (item.object.count() != @as(usize, if (verb == .unset) 2 else 3) or (value == null) != (verb == .unset)) return error.InvalidArgument;
            if (value) |v| {
                if (v == .array or (private and v != .string)) return error.UnsupportedProtectedDocument;
                if (v == .object) {
                    if (verb != .set or !s.config.policy.nested()) return error.UnsupportedProtectedDocument;
                    var remaining: usize = 256;
                    try checkDocumentObject(v, true, 1, &remaining);
                }
                if (verb != .set and v != .integer and v != .float) return error.InvalidArgument;
                if (private and v.string.len > max_string) return error.ProtectedFieldTooLarge;
            }
            operation.* = .{ .op = verb, .path = field };
        }
        var encoded = false;
        // Preflight the postimage against the managed size/field limits. The
        // native version and content digest fence tie it to this exact read.
        for (0..8) |_| {
            try grant.check(s);
            var previous = (try s.connection.db.lookup(s.alloc, row, .{ .include_all_fields = true, .include_primary_digest = true })) orelse {
                if (expected_version) |v| if (v != 0) return error.VersionConflict;
                return;
            };
            defer previous.deinit(s.alloc);
            const version = previous.version orelse return error.CorruptInput;
            if (expected_version) |expected| if (version != expected) return error.VersionConflict;
            if (!encoded) {
                for (ops, parsed.array.items) |*operation, item| {
                    const value = item.object.get("value") orelse continue;
                    operation.value_json = if (definition.classifyPath(s.config.policy.paths(), operation.path) == .private)
                        try std.json.Stringify.valueAlloc(a, try s.seal(a, row, s.fieldContext(operation.path), value.string), .{})
                    else
                        try std.json.Stringify.valueAlloc(a, value, .{});
                }
                encoded = true;
            }
            const candidate = (try @import("../db/transform.zig").resolveDocumentTransform(s.alloc, previous.json, .{ .key = row, .operations = ops })).?;
            defer s.alloc.free(candidate);
            var checked = try parseDocument(s.alloc, candidate, 2 * max_document, s.config.policy.nested());
            defer checked.deinit();
            var plaintext_size = candidate.len;
            for (s.config.policy.paths()) |path| {
                const private = (locateField(&checked.value, path) orelse return error.ProtectedFieldRequired).value.*;
                if (private != .string) return error.CorruptInput;
                const plain = try s.plainSize(private.string);
                plaintext_size -= private.string.len - plain;
            }
            if (plaintext_size > max_document) return error.ProtectedFieldTooLarge;
            s.commitGranted(grant, .{
                .writes = &.{.{ .key = row, .value = candidate }},
                .predicates = &.{.{ .key = row, .expected_version = version, .expected_content_digest = previous.expected_content_digest orelse return error.CorruptInput }},
                .sync_level = .write,
            }) catch |err| {
                if (err == error.VersionConflict and expected_version == null) continue;
                return err;
            };
            return;
        }
        return error.VersionConflict;
    }

    pub fn get(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool) !?record.SecretBytes {
        return self.getControlled(a, token, row, decrypt, &.{});
    }

    pub fn getControlled(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool, context: *const RequestContext) !?record.SecretBytes {
        return self.readPoint(a, token, row, .{ .decrypt = decrypt, .context = context });
    }

    pub fn getVersioned(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool, version: *u64) !?record.SecretBytes {
        return self.readPoint(a, token, row, .{ .decrypt = decrypt, .reply = .{ .embedded = version } });
    }

    /// Managed HTTP reads project public siblings at the file owner. Embedded
    /// reads use the signed selection only to limit private field decryption.
    pub fn getProjectedVersioned(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool, version: *u64) !?record.SecretBytes {
        return self.getProjectedVersionedControlled(a, token, row, decrypt, version, &.{});
    }

    pub fn getProjectedVersionedControlled(self: *Table, a: A, token: []const u8, row: []const u8, decrypt: bool, version: *u64, context: *const RequestContext) !?record.SecretBytes {
        return self.readPoint(a, token, row, .{ .decrypt = decrypt, .reply = .{ .projected = version }, .context = context });
    }

    pub const PointOptions = struct {
        decrypt: bool = false,
        reply: union(enum) { embedded: ?*u64, projected: *u64 } = .{ .embedded = null },
        context: *const RequestContext = &.{},
        work: ?*DocumentWork = null,
    };

    // A point plan borrows only this call's verified proof. Rebinding on
    // every request keeps projection, policy and revocation on one lifetime.
    const DocumentPlan = struct {
        grant: State.Grant,
        fields: []const []const u8 = &.{},
        filter: ?document_filter.Plan = null,
        version: ?*u64 = null,
        context: *const RequestContext = &.{},
        work: *DocumentWork,
    };

    pub fn readPoint(self: *Table, a: A, token: []const u8, row: []const u8, options: PointOptions) !?record.SecretBytes {
        var local: DocumentWork = .{};
        const work = options.work orelse &local;
        work.* = .{};
        const s = self.state();
        try options.context.ensureActive();
        const projected = options.reply == .projected;
        var verified = try s.admitVerified(token, .read, options.decrypt, projected);
        defer verified.proof.deinit();
        var memory: QueryBudget = .{ .backing = a, .limit = s.config.document_limits.memory_bytes, .erase_on_free = true };
        const filter = if (verified.proof.value.document_filter_json) |json|
            document_filter.Plan.bind(memory.allocator(), json, s.config.policy) catch |err| switch (err) {
                error.OutOfMemory => return if (memory.isExhausted()) error.ProtectedReadLimitExceeded else err,
                else => return error.Forbidden,
            }
        else
            null;
        const plan: DocumentPlan = .{
            .grant = verified.grant,
            .fields = if (projected) verified.proof.value.document_projection else &.{},
            .filter = filter,
            .version = switch (options.reply) {
                .embedded => |version| version,
                .projected => |version| version,
            },
            .context = options.context,
            .work = work,
        };
        return readDocument(s, &memory, plan, row) catch |err| {
            if (err == error.OutOfMemory and memory.isExhausted()) return error.ProtectedReadLimitExceeded;
            return err;
        };
    }

    fn readDocument(s: *State, memory: *QueryBudget, plan: DocumentPlan, row: []const u8) !?record.SecretBytes {
        try checkRow(row);
        if (plan.filter != null and plan.version == null) return error.Forbidden;
        const a = memory.allocator();
        // The primary lookup evaluates the bound public operands before it
        // copies a matching row from the snapshot that supplies its version.
        var projection: document_filter.SourceProjection = .{};
        const source = projection.bind(plan.fields, s.config.policy.paths());
        try plan.grant.check(s);
        plan.work.primary_lookups = 1;
        var saved = (try s.lookupGranted(a, plan.grant, row, .{
            .fields = source,
            .include_all_fields = source.len == 0,
            .preserve_json_numbers = source.len != 0,
            .include_primary_version = plan.version != null,
            .credential_filter_json = if (plan.filter) |predicate| predicate.json else "",
        }, plan.context)) orelse return null;
        defer saved.deinit(a);
        if (plan.version != null and saved.version == null) return error.CorruptInput;
        plan.work.matched = true;
        const output = try revealDocument(s, memory, plan, row, saved.json);
        if (plan.version) |out| out.* = saved.version.?;
        return output;
    }

    fn admitEnvelopes(s: *State, memory: *QueryBudget, plan: DocumentPlan, root: *std.json.Value) !void {
        // Check the framing of every enrolled path before asking for the
        // field key. Only the selected cells need any plaintext workspace.
        var retained: usize = 0;
        var scratch: usize = 0;
        for (s.config.policy.paths(), 0..) |path, i| {
            try plan.context.ensureActive();
            const located = locateField(root, path) orelse return error.CorruptInput;
            if (located.value.* != .string) return error.CorruptInput;
            const bytes = try s.plainSize(located.value.string);
            if (plan.grant.decrypted_fields.isSet(i)) {
                retained += bytes;
                scratch = @max(scratch, bytes + field_overhead);
            }
        }
        // At most 16 fields of 64 KiB each. Ciphertext decode is
        // temporary, while plaintext survives until serialization.
        const required = retained + scratch;
        if (required > s.config.document_limits.decryption_bytes or required > memory.limit -| memory.live)
            return error.ProtectedReadLimitExceeded;
        plan.work.decryption_bytes = required;
    }

    fn revealDocument(s: *State, memory: *QueryBudget, plan: DocumentPlan, row: []const u8, stored: []const u8) !record.SecretBytes {
        const a = memory.allocator();
        const grant = plan.grant;
        const context = plan.context;
        var parsed = try parseDocument(a, stored, 2 * max_document, s.config.policy.nested());
        defer parsed.deinit();
        try admitEnvelopes(s, memory, plan, &parsed.value);
        try grant.check(s);
        var revealed: [max_protected_fields]record.SecretBytes = undefined;
        var count: usize = 0;
        var key: ?*const record.DataKey = null;
        defer for (revealed[0..count]) |*secret| secret.deinit(a);
        for (s.config.policy.paths(), 0..) |path, i| {
            try context.ensureActive();
            // orderedRemove can move siblings. Resolve each leaf afresh.
            const located = locateField(&parsed.value, path) orelse return error.CorruptInput;
            const value = located.value;
            if (grant.decrypted_fields.isSet(i)) {
                if (key == null) {
                    key = try s.readKey(grant);
                    try context.ensureActive();
                }
                revealed[count] = try s.unsealWithKey(a, row, s.fieldContext(path), value.string, &key);
                value.* = .{ .string = revealed[count].bytes };
                count += 1;
                plan.work.decrypted_cells = count;
            } else {
                _ = located.parent.orderedRemove(located.leaf);
            }
        }
        try context.ensureActive();
        const query = @import("../db/document_query.zig");
        const fields = plan.fields;
        var view = if (fields.len == 0) parsed.value else try query.projectLookupView(a, parsed.value, .{ .fields = fields, .include_all_fields = false });
        defer if (fields.len != 0) query.deinitProjectionView(a, &view);
        // The caller keeps the result after the request allocator expires.
        // Charge it before allocation and never grow a plaintext buffer.
        const size = std.fmt.count("{f}", .{std.json.fmt(view, .{})});
        if (size > memory.limit -| memory.live) return error.ProtectedReadLimitExceeded;
        var output: record.SecretBytes = .{ .bytes = try memory.backing.alloc(u8, size) };
        errdefer output.deinit(memory.backing);
        const written = try std.fmt.bufPrint(output.bytes, "{f}", .{std.json.fmt(view, .{})});
        if (written.len != size) return error.CorruptInput;
        try grant.check(s);
        try context.ensureActive();
        plan.work.result_bytes = size;
        return output;
    }

    pub fn delete(self: *Table, token: []const u8, row: []const u8) !void {
        try self.deleteMatching(token, row, &.{});
    }

    fn deleteMatching(self: *Table, token: []const u8, row: []const u8, predicates: []const db_types.TransactionVersionPredicate) !void {
        const s = self.state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        try checkRow(row);
        try s.commitGranted(grant, .{ .deletes = &.{row}, .predicates = predicates, .sync_level = .write });
    }
};

/// One relational file, addressed by native row key. Public columns and the
/// encrypted bytea payload share the native packed row and commit lifetime.
pub const ColumnTable = opaque {
    fn table(self: *ColumnTable) *Table {
        return @ptrCast(self);
    }

    pub fn create(a: A, io: std.Io, path: []const u8, cfg: Config, schema: []const u8) !*ColumnTable {
        return @ptrCast(try Table.createWithSchema(a, io, path, cfg, schema));
    }

    pub fn provision(a: A, io: std.Io, path: []const u8, cfg: Config, schema: []const u8) !*ColumnTable {
        return @ptrCast(try Table.provisionWithSchema(a, io, path, cfg, schema));
    }

    pub fn open(a: A, io: std.Io, path: []const u8, cfg: Config, schema: []const u8, read_only: bool) !*ColumnTable {
        return @ptrCast(try Table.openWithSchema(a, io, path, cfg, read_only, schema));
    }

    pub fn close(self: *ColumnTable) void {
        self.table().close();
    }

    pub fn rewrapFieldKey(self: *ColumnTable, operator_secret: []const u8, target_id: []const u8) !bool {
        return self.table().rewrapFieldKey(operator_secret, target_id);
    }

    pub fn rewrapFieldKeyTo(self: *ColumnTable, operator_secret: []const u8, destination: record.KeyProvider, target_id: []const u8, work: CopyWork) !bool {
        return self.table().rewrapFieldKeyTo(operator_secret, destination, target_id, work);
    }

    pub fn verifyFieldWrapper(self: *ColumnTable, operator_secret: []const u8, expected: []const u8) !void {
        return self.table().verifyFieldWrapper(operator_secret, expected);
    }

    pub fn fieldRekeyFence(self: *ColumnTable, secret: []const u8, successor: [16]u8, mode: Table.FenceMode) !void {
        return self.table().fieldRekeyFence(secret, successor, mode);
    }

    pub fn copyFieldRekeyPage(self: *ColumnTable, destination: *ColumnTable, operator_secret: []const u8, limit: u32) !Table.RekeyProgress {
        return self.table().copyFieldRekeyPage(destination.table(), operator_secret, limit);
    }

    pub fn advanceFieldRekey(self: *ColumnTable, destination: *ColumnTable, operator_secret: []const u8, limit: u32, window: Table.RekeyWindow, work: CopyWork) !Table.RekeyProgress {
        return self.table().advanceFieldRekey(destination.table(), operator_secret, limit, window, work);
    }

    pub fn copyReplicaImportPage(self: *ColumnTable, destination: *ColumnTable, source_secret: []const u8, target_secret: []const u8, image_digest: [32]u8, expected: ?db_types.OrderedApplyReceipt, limit: u32) !Table.RekeyProgress {
        return self.table().copyReplicaImportPage(destination.table(), source_secret, target_secret, image_digest, expected, limit);
    }

    pub fn exportReplicaRows(self: *ColumnTable, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, output: *std.Io.Writer) !void {
        try self.table().exportReplicaRows(operator_secret, expected, provider, identity, output);
    }

    pub fn exportReplicaCheckpoint(self: *ColumnTable, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, destination: []const u8) !void {
        try self.table().exportReplicaCheckpoint(operator_secret, expected, provider, identity, destination);
    }

    pub fn importReplicaRows(self: *ColumnTable, operator_secret: []const u8, expected: ?db_types.OrderedApplyReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64) !u64 {
        return self.table().importReplicaRows(operator_secret, expected, provider, identity, input, max_plaintext_bytes);
    }

    pub fn stageReplicaCheckpoint(self: *ColumnTable, operator_secret: []const u8, expected: ?AppliedReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64, destination: []const u8) !void {
        try self.table().stageReplicaCheckpoint(operator_secret, expected, provider, identity, input, max_plaintext_bytes, destination);
    }

    pub fn stageReplicaCheckpointWithKeys(self: *ColumnTable, operator_secret: []const u8, expected: ?AppliedReceipt, provider: record.KeyProvider, identity: record.Identity, input: *std.Io.Reader, max_plaintext_bytes: u64, destination: []const u8, wrapping: ReplicaCheckpointKeys) !void {
        try self.table().stageReplicaCheckpointWithKeys(operator_secret, expected, provider, identity, input, max_plaintext_bytes, destination, wrapping);
    }

    pub fn verifyReplicaCheckpoint(self: *ColumnTable, operator_secret: []const u8, path: []const u8, wrapping: Table.ReplicaCheckpointWrapping) !?AppliedReceipt {
        return self.table().verifyReplicaCheckpoint(operator_secret, path, wrapping);
    }

    pub fn finishReplicaImport(self: *ColumnTable, destination: *ColumnTable, source_secret: []const u8, target_secret: []const u8, image_digest: [32]u8, expected: ?db_types.OrderedApplyReceipt) !void {
        return self.table().finishReplicaImport(destination.table(), source_secret, target_secret, image_digest, expected);
    }

    pub fn inventoryFileStat(self: *ColumnTable, operator_secret: []const u8) !std.Io.File.Stat {
        return self.table().inventoryFileStat(operator_secret);
    }

    pub fn keyDependenciesJson(self: *ColumnTable, a: A, operator_secret: []const u8) ![]u8 {
        return self.table().keyDependenciesJson(a, operator_secret);
    }

    pub fn generationKeyDependencies(self: *ColumnTable, a: A, operator_secret: []const u8) !GenerationKeyDependencies {
        return self.table().generationKeyDependencies(a, operator_secret);
    }

    pub fn verifyGenerationKeyDependencies(self: *ColumnTable, operator_secret: []const u8, expected: GenerationKeyDependencies, report: ?*DependencyReport) !std.Io.File.Stat {
        return self.table().verifyGenerationKeyDependencies(operator_secret, expected, report);
    }

    pub fn signedEnrollment(self: *ColumnTable, operator_secret: []const u8) !EnrollmentReceipt {
        return self.table().signedEnrollment(operator_secret);
    }

    pub fn confirmEnrollment(self: *ColumnTable, operator_secret: []const u8) ![16]u8 {
        return self.table().confirmEnrollment(operator_secret);
    }

    pub fn requireReplicaWrappingDigest(self: *ColumnTable, operator_secret: []const u8, digest: [32]u8) !void {
        try self.table().requireReplicaWrappingDigest(operator_secret, digest);
    }

    pub fn verifyArchiveAccess(self: *ColumnTable, operator_secret: []const u8) !void {
        return self.table().verifyArchiveAccess(operator_secret);
    }

    pub fn verifiedArchiveFileId(self: *ColumnTable, operator_secret: []const u8) ![16]u8 {
        return self.table().verifiedArchiveFileId(operator_secret);
    }

    pub fn copyArchiveSnapshot(self: *ColumnTable, operator_secret: []const u8, destination: []const u8) !void {
        return self.table().copyArchiveSnapshot(operator_secret, destination);
    }

    pub fn copyReplicaArchiveSnapshot(self: *ColumnTable, operator_secret: []const u8, destination: []const u8, expected: ?db_types.OrderedApplyReceipt) !void {
        return self.table().copyReplicaArchiveSnapshot(operator_secret, destination, expected);
    }

    pub fn fileUsesWrappingKey(self: *ColumnTable, operator_secret: []const u8, target_id: []const u8) !bool {
        return self.table().fileUsesWrappingKey(operator_secret, target_id);
    }

    pub fn verifyFileIntegrity(self: *ColumnTable, operator_secret: []const u8, work: CopyWork) !void {
        return self.table().verifyFileIntegrity(operator_secret, work);
    }

    pub fn copyRewrappedFileWithWork(self: *ColumnTable, operator_secret: []const u8, destination: []const u8, provider: record.KeyProvider, target_id: []const u8, limit: u64, work: CopyWork) !@import("backend.zig").StableSnapshotReport {
        return self.table().copyRewrappedFileWithWork(operator_secret, destination, provider, target_id, limit, work);
    }

    pub fn copyRewrappedFile(self: *ColumnTable, operator_secret: []const u8, destination: []const u8, provider: record.KeyProvider, target_id: []const u8) !@import("backend.zig").StableSnapshotReport {
        return self.table().copyRewrappedFile(operator_secret, destination, provider, target_id);
    }

    pub const RowMutation = struct {
        public_json: []const u8,
        private_value: []const u8,
    };

    pub const Mutation = struct {
        key: []const u8,
        /// A null value deletes the row.
        row: ?RowMutation,

        fn payload(self: Mutation) ?MutationPayload {
            const row = self.row orelse return null;
            return .{ .json = row.public_json, .private_value = row.private_value };
        }
    };

    fn encodeRow(s: *State, row: []const u8, public_json: []const u8, private: []const u8) ![]u8 {
        try checkRow(row);
        var parsed = try parseDocument(s.alloc, public_json, max_document, false);
        defer parsed.deinit();
        try s.column_schema.?.checkPublic(parsed.value);
        const names = s.config.policy.paths();
        var private_cells: [max_protected_fields][]const u8 = undefined;
        const values = private_cells[0..names.len];
        try decodePrivate(s, private, values);
        const a = parsed.arena.allocator();
        for (names, values) |name, value| {
            const sealed = try s.seal(a, row, s.fieldContext(name), value);
            try parsed.value.object.put(a, name, .{ .string = sealed });
        }
        return std.json.Stringify.valueAlloc(s.alloc, parsed.value, .{});
    }

    fn decodePrivate(s: *const State, bytes: []const u8, values: [][]const u8) !void {
        if (s.config.policy.fields.len == 0) {
            if (bytes.len > max_string) return error.ProtectedFieldTooLarge;
            values[0] = bytes;
        } else try column_values.decode(bytes, s.config.policy.paths(), values);
    }

    pub fn put(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, private: []const u8) !void {
        try self.storeRow(token, row, public_json, private, &.{});
    }

    /// Insert a complete row under the write grant. The primary-key absence
    /// check is atomic with the encrypted row and public index changes.
    pub fn insert(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, private: []const u8) !void {
        try self.storeRow(token, row, public_json, private, &.{.{
            .key = row,
            .expected_version = 0,
            .unique_absence = true,
        }});
    }

    fn storeRow(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, private: []const u8, predicates: []const db_types.TransactionVersionPredicate) !void {
        const s = self.table().state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        const stored = try encodeRow(s, row, public_json, private);
        defer s.alloc.free(stored);
        try s.commitGranted(grant, .{
            .writes = &.{.{ .key = row, .value = stored }},
            .predicates = predicates,
            .sync_level = .write,
        });
    }

    /// Replace the public projection of an existing row. The protected
    /// column's ciphertext is copied from the same snapshot as the version
    /// and digest used to admit the write.
    pub fn replacePublic(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, expected_version: u64) !void {
        return self.replace(token, row, public_json, expected_version, null);
    }

    /// Update a subset of the protected columns from one versioned preimage.
    /// The caller supplies AFPC1 entries for the selected columns in policy order.
    pub fn replacePrivateColumns(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, expected_version: u64, subset: []const u8) !void {
        return self.replace(token, row, public_json, expected_version, subset);
    }

    fn replace(self: *ColumnTable, token: []const u8, row: []const u8, public_json: []const u8, expected_version: u64, subset: ?[]const u8) !void {
        const s = self.table().state();
        const grant = try s.admit(token, .write, false);
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        const replacement = try prepareReplacement(s, row, public_json, expected_version, subset);
        defer s.alloc.free(replacement.value);
        try s.commitGranted(grant, .{
            .writes = &.{.{ .key = row, .value = replacement.value }},
            .predicates = &.{.{ .key = row, .expected_version = expected_version, .expected_content_digest = replacement.digest }},
            .sync_level = .write,
        });
    }

    const PublicReplacement = struct { value: []u8, digest: [32]u8 };

    fn prepareReplacement(s: *State, row: []const u8, public_json: []const u8, expected_version: u64, subset: ?[]const u8) !PublicReplacement {
        try checkRow(row);
        var public = try parseDocument(s.alloc, public_json, max_document, false);
        defer public.deinit();
        const names = s.config.policy.paths();
        try s.column_schema.?.checkPublic(public.value);
        var previous = (try s.connection.db.lookup(s.alloc, row, .{
            .fields = names,
            .include_primary_digest = true,
            .prefer_stored_relational_version = s.config.replica != null,
        })) orelse return error.VersionConflict;
        defer previous.deinit(s.alloc);
        const version = previous.version orelse return error.CorruptInput;
        if (version != expected_version) return error.VersionConflict;
        const digest = previous.expected_content_digest orelse return error.CorruptInput;
        var stored = try parseDocument(s.alloc, previous.json, 2 * max_document, false);
        defer stored.deinit();
        var replacements: [max_protected_fields]?[]const u8 = @splat(null);
        if (subset) |payload| try decodeReplacement(s, payload, replacements[0..names.len]);
        var lengths: [max_protected_fields]usize = undefined;
        for (names, replacements[0..names.len], lengths[0..names.len]) |name, replacement, *len| {
            const sealed = stored.value.object.get(name) orelse return error.CorruptInput;
            if (sealed != .string) return error.CorruptInput;
            len.* = if (replacement) |bytes| bytes.len else try s.plainSize(sealed.string);
        }
        if (subset != null) try column_values.requireSize(names, lengths[0..names.len]);
        for (names, replacements[0..names.len]) |name, replacement| {
            const sealed = if (replacement) |bytes|
                try s.seal(public.arena.allocator(), row, s.fieldContext(name), bytes)
            else
                stored.value.object.get(name).?.string;
            try public.value.object.put(public.arena.allocator(), name, .{ .string = sealed });
        }
        return .{ .value = try std.json.Stringify.valueAlloc(s.alloc, public.value, .{}), .digest = digest };
    }

    fn decodeReplacement(s: *const State, bytes: []const u8, values: []?[]const u8) !void {
        if (s.config.policy.fields.len == 0) return error.InvalidProtectedRow;
        try column_values.decodeSubset(bytes, s.config.policy.fields, values);
    }

    pub fn authorizeCommitted(self: *ColumnTable, token: []const u8, mutations: []const Mutation) !void {
        try authorizeCommittedMutations(self.table().state(), token, mutations, null);
    }

    pub fn applyCommitted(self: *ColumnTable, position: CommittedPosition, mutations: []const Mutation) !void {
        try applyCommittedMutations(self.table().state(), position, mutations, false);
    }

    pub fn applyCommittedVersioned(self: *ColumnTable, position: CommittedPosition, mutations: []const Mutation) !void {
        try applyCommittedMutations(self.table().state(), position, mutations, true);
    }

    pub const ConditionalMutation = struct {
        key: []const u8,
        public_json: ?[]const u8,
        private_value: []const u8 = "",
        condition: union(enum) { absent, version: u64, preserve_private: u64, replace_private_columns: u64, missing },

        fn payload(self: ConditionalMutation) ?MutationPayload {
            return .{
                .json = self.public_json orelse return null,
                .private_value = self.private_value,
                .replacement = switch (self.condition) {
                    .preserve_private => .preserve,
                    .replace_private_columns => .subset,
                    else => .full,
                },
            };
        }

        fn versionPredicate(self: ConditionalMutation) !db_types.TransactionVersionPredicate {
            const present = self.public_json != null;
            return switch (self.condition) {
                .absent => if (present)
                    .{ .key = self.key, .expected_version = 0, .unique_absence = true }
                else
                    error.InvalidBatchRequest,
                .version => |version| if (version != 0 and (present or self.private_value.len == 0))
                    .{ .key = self.key, .expected_version = version }
                else
                    error.InvalidBatchRequest,
                .preserve_private => |version| if (version != 0 and present and self.private_value.len == 0)
                    .{ .key = self.key, .expected_version = version }
                else
                    error.InvalidBatchRequest,
                .replace_private_columns => |version| if (version != 0 and present and self.private_value.len != 0)
                    .{ .key = self.key, .expected_version = version }
                else
                    error.InvalidBatchRequest,
                .missing => if (!present and self.private_value.len == 0)
                    .{ .key = self.key, .expected_version = 0 }
                else
                    error.InvalidBatchRequest,
            };
        }
    };

    pub const CommittedOutcome = @import("../managed_operation.zig").Outcome;
    pub const OutcomeProof = struct {
        digest: [32]u8,
        outcome: CommittedOutcome,
    };
    pub const AppliedReceipt = struct {
        position: db_types.OrderedApplyReceipt,
        proof: ?OutcomeProof,
    };
    const outcome_key_prefix = "\x00\x00__metadata__:managed-conditional/";
    const operation_key_prefix = "\x00\x00__metadata__:managed-operation/";
    const OutcomeKey = [outcome_key_prefix.len + 8]u8;
    const OutcomeValue = [8 + 32 + 1]u8;
    const OperationKey = [operation_key_prefix.len + Operation.identity_len]u8;
    const OperationValue = [32 + 8 + 8 + 1]u8;
    const max_pruned_outcomes = 32;

    pub const Operation = @import("../managed_operation.zig").Operation;

    fn operationKey(operation: Operation) OperationKey {
        var result: OperationKey = undefined;
        @memcpy(result[0..operation_key_prefix.len], operation_key_prefix);
        operation.writeIdentity(result[operation_key_prefix.len..]);
        return result;
    }

    pub const OperationResult = @import("../managed_operation.zig").Observation;

    pub fn readTrackedOperation(self: *ColumnTable, token: []const u8, operation: Operation, quorum_applied: u64) !OperationResult {
        const s = self.table().state();
        const grant = try s.admit(token, .write, false);
        try grant.requirePrincipal(operation.principal);
        const result = try self.operationResult(operation, quorum_applied);
        try grant.check(s);
        return result;
    }

    /// The caller supplies an authenticated quorum cut. A read begun after
    /// that barrier may observe a newer committed primary position.
    pub fn operationResult(self: *ColumnTable, operation: Operation, quorum_applied: u64) !OperationResult {
        const s = self.table().state();
        if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        try operation.validate();
        var read = try s.connection.db.core.store.beginReadTxn();
        defer read.abort();
        const receipt = try @import("../db/apply_receipts.zig").readOrderedApplyReceiptTxn(&read);
        return readOperation(&read, operation, @max(quorum_applied, if (receipt) |value| value.index else 0));
    }

    fn readOperation(read: anytype, operation: Operation, through: u64) !OperationResult {
        if (through < operation.observed_index) return error.InvalidManagedApplyIdentity;
        if (through - operation.observed_index >= Operation.retention_positions) return .expired;
        const key = operationKey(operation);
        const raw = read.get(&key) catch |err| switch (err) {
            error.NotFound => return .unknown,
            else => return err,
        };
        if (raw.len != @sizeOf(OperationValue)) return error.InvalidManagedApplyIdentity;
        const term = std.mem.readInt(u64, raw[32..40], .big);
        const index = std.mem.readInt(u64, raw[40..48], .big);
        const outcome = std.enums.fromInt(CommittedOutcome, raw[48]) orelse return error.InvalidManagedApplyIdentity;
        if (term == 0 or index <= operation.observed_index or index > through or
            index - operation.observed_index >= Operation.retention_positions or
            outcome == .operation_id_conflict or outcome == .operation_id_expired) return error.InvalidManagedApplyIdentity;
        if (!std.crypto.timing_safe.eql([32]u8, raw[0..32].*, operation.intent_digest)) return .intent_conflict;
        return .{ .committed = .{ .term = term, .index = index, .outcome = outcome } };
    }

    fn checkOperation(s: *State, operation: ?Operation, position: u64) !OperationResult {
        const identified = operation orelse return .unknown;
        var read = try s.connection.db.core.store.beginReadTxn();
        defer read.abort();
        return readOperation(&read, identified, position);
    }

    /// The current ordered position and its optional conditional outcome
    /// come from the same authenticated primary snapshot. Outcome pruning
    /// only removes markers at positions below the incoming commit.
    pub fn appliedReceipt(self: *ColumnTable) !?AppliedReceipt {
        const s = self.table().state();
        if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        var read = try s.connection.db.core.store.beginReadTxn();
        defer read.abort();
        const position = (try @import("../db/apply_receipts.zig").readOrderedApplyReceiptTxn(&read)) orelse return null;
        const key = outcomeKey(position.index);
        return .{ .position = position, .proof = try readOutcomeProof(&read, &key, position.term) };
    }

    fn outcomeKey(index: u64) OutcomeKey {
        var key: OutcomeKey = undefined;
        @memcpy(key[0..outcome_key_prefix.len], outcome_key_prefix);
        std.mem.writeInt(u64, key[outcome_key_prefix.len..][0..8], index, .big);
        return key;
    }

    pub fn authorizeCommittedConditional(self: *ColumnTable, token: []const u8, mutations: []const ConditionalMutation) !void {
        try authorizeCommittedMutations(self.table().state(), token, mutations, null);
        try validateConditional(mutations, false);
    }

    pub fn authorizeTrackedConditional(self: *ColumnTable, token: []const u8, mutations: []const ConditionalMutation, operation: Operation) !void {
        try operation.validate();
        try authorizeCommittedMutations(self.table().state(), token, mutations, operation.principal);
        try validateConditional(mutations, true);
    }

    fn validateConditional(mutations: []const ConditionalMutation, tracked: bool) !void {
        for (mutations) |mutation| {
            if (mutation.condition == .missing and (!tracked or mutations.len != 1)) return error.InvalidBatchRequest;
            _ = try mutation.versionPredicate();
        }
    }

    /// Apply one admitted command, or advance its position with a durable
    /// conflict. The Raft host supplies the durable applied watermark. Its
    /// projection owns outcomes at or below that watermark, so this commit
    /// can reclaim those private copies while preserving replay of newer ones.
    pub fn applyCommittedConditional(self: *ColumnTable, position: CommittedPosition, command_digest: [32]u8, mutations: []const ConditionalMutation, durable_applied: u64) !CommittedOutcome {
        return self.applyConditional(position, command_digest, mutations, durable_applied, null);
    }

    pub fn applyTrackedConditional(self: *ColumnTable, position: CommittedPosition, command_digest: [32]u8, mutations: []const ConditionalMutation, durable_applied: u64, operation: Operation) !CommittedOutcome {
        try operation.validate();
        if (operation.observed_index >= position.index) return error.InvalidManagedApplyIdentity;
        return self.applyConditional(position, command_digest, mutations, durable_applied, operation);
    }

    fn applyConditional(self: *ColumnTable, position: CommittedPosition, command_digest: [32]u8, mutations: []const ConditionalMutation, durable_applied: u64, operation: ?Operation) !CommittedOutcome {
        const s = self.table().state();
        if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
        if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
        if (position.term == 0 or position.index == 0 or position.committed_at_ns <= 0 or mutations.len == 0) return error.InvalidBatchRequest;
        if (durable_applied >= position.index) return error.InvalidManagedApplyIdentity;
        try validateConditional(mutations, operation != null);
        const marker_key = outcomeKey(position.index);
        if (try readOutcome(s, &marker_key, position.term, command_digest)) |outcome| return outcome;
        const receipt: db_types.OrderedApplyReceipt = .{ .term = position.term, .index = position.index };
        if (try s.connection.db.orderedMutationAlreadyApplied(receipt))
            return (try readOutcome(s, &marker_key, position.term, command_digest)) orelse error.InvalidManagedApplyIdentity;
        if (s.frozen.load(.acquire)) return error.FileBusy;

        const initial = try checkOperation(s, operation, position.index);
        const pending: []const ConditionalMutation = if (initial == .unknown) mutations else &.{};
        const success: CommittedOutcome = if (pending.len == 1 and pending[0].condition == .missing) .no_match else .applied;
        const insert_count = if (pending.len != 0) try validateMutationLimits(s, pending) else 0;
        const writes = try s.alloc.alloc(db_types.BatchWrite, insert_count);
        defer s.alloc.free(writes);
        @memset(writes, .{ .key = "", .value = "" });
        defer for (writes) |write| {
            if (write.value.len != 0) s.alloc.free(write.value);
        };
        const deletes = try s.alloc.alloc([]const u8, pending.len - insert_count);
        defer s.alloc.free(deletes);
        var deleted: usize = 0;
        const predicates = try s.alloc.alloc(db_types.TransactionVersionPredicate, pending.len);
        defer s.alloc.free(predicates);
        for (pending, predicates) |mutation, *predicate| predicate.* = try mutation.versionPredicate();

        // Resolve the public-only preimages first. A stale preimage rejects
        // the entire ordered batch without resolving a field key or sealing
        // values from any other row in that batch.
        var preparation_error: ?anyerror = null;
        var insert_at: usize = 0;
        for (pending, predicates) |mutation, *predicate| {
            if (mutation.condition == .missing) continue;
            const public_json = mutation.public_json orelse {
                deletes[deleted] = mutation.key;
                deleted += 1;
                continue;
            };
            const write = &writes[insert_at];
            insert_at += 1;
            write.key = mutation.key;
            if (mutation.condition == .preserve_private or mutation.condition == .replace_private_columns) {
                const subset = if (mutation.condition == .replace_private_columns) mutation.private_value else null;
                const replacement = prepareReplacement(s, mutation.key, public_json, predicate.expected_version, subset) catch |err| switch (err) {
                    error.VersionConflict, error.ProtectedFieldTooLarge => {
                        preparation_error = err;
                        break;
                    },
                    else => return err,
                };
                predicate.expected_content_digest = replacement.digest;
                write.value = replacement.value;
            }
        }
        if (preparation_error == null) {
            insert_at = 0;
            for (pending) |mutation| if (mutation.public_json) |public_json| {
                const write = &writes[insert_at];
                insert_at += 1;
                if (mutation.condition == .preserve_private or mutation.condition == .replace_private_columns) continue;
                write.value = encodeRow(s, mutation.key, public_json, mutation.private_value) catch |err| {
                    preparation_error = err;
                    break;
                };
            };
        }

        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        if (try readOutcome(s, &marker_key, position.term, command_digest)) |outcome| return outcome;
        if (try s.connection.db.orderedMutationAlreadyApplied(receipt)) return error.InvalidManagedApplyIdentity;
        if (s.frozen.load(.acquire)) return error.FileBusy;
        const retried = (try checkOperation(s, operation, position.index)).outcome();
        if (retried == null and pending.len == 0) return error.InvalidManagedApplyIdentity;
        var obsolete: [max_pruned_outcomes]OutcomeKey = undefined;
        var obsolete_operations: [max_pruned_outcomes]OperationKey = undefined;
        var prune_keys: [2 * max_pruned_outcomes][]const u8 = undefined;
        const prune_count = if (durable_applied > s.pruned_conditional_outcomes_through)
            try gatherObsoleteMarkers(s, outcome_key_prefix, durable_applied, &obsolete)
        else
            0;
        for (prune_keys[0..prune_count], obsolete[0..prune_count]) |*key, *stored| key.* = stored;
        const operation_prune_count = if (operation != null and position.index >= Operation.retention_positions)
            try gatherObsoleteMarkers(s, operation_key_prefix, position.index - Operation.retention_positions, &obsolete_operations)
        else
            0;
        for (prune_keys[prune_count..][0..operation_prune_count], obsolete_operations[0..operation_prune_count]) |*key, *stored| key.* = stored;

        var marker: OutcomeValue = undefined;
        std.mem.writeInt(u64, marker[0..8], position.term, .big);
        marker[8..40].* = command_digest;
        const KVPair = @import("../docstore.zig").KVPair;
        var marker_writes: [2]KVPair = undefined;
        marker_writes[0] = .{ .key = &marker_key, .value = &marker };
        var marker_count: usize = 1;
        var operation_key: OperationKey = undefined;
        var operation_value: OperationValue = undefined;
        if (operation) |identified| {
            if (retried == null) {
                operation_key = operationKey(identified);
                operation_value[0..32].* = identified.intent_digest;
                std.mem.writeInt(u64, operation_value[32..40], position.term, .big);
                std.mem.writeInt(u64, operation_value[40..48], position.index, .big);
                marker_writes[1] = .{ .key = &operation_key, .value = &operation_value };
                marker_count += 1;
            }
        }
        var primary_committed = false;
        const options: @import("../db/execution_resources.zig").BatchExecutionOptions = .{
            .validate_range_ownership = false,
            .wait_for_sync_level = false,
            .bypass_replication_write_gate = true,
            .ordered_apply_receipt = receipt,
            .ordered_history_commit_time_ns = position.committed_at_ns,
            .ordered_relational_version = true,
            .source_producer = .ordinary,
            .outcome_marker_writes = marker_writes[0..marker_count],
            .extra_store_deletes = prune_keys[0 .. prune_count + operation_prune_count],
            .primary_committed = &primary_committed,
        };
        const outcome = if (retried) |known|
            known
        else if (preparation_error) |err|
            try resolvePreparationConflict(s, predicates, err)
        else result: {
            marker[40] = @backingInt(success);
            if (marker_count == 2) operation_value[48] = marker[40];
            s.connection.db.batchInternal(.{
                .writes = writes,
                .deletes = deletes[0..deleted],
                .predicates = predicates,
                .sync_level = .write,
                .timestamp_ns = @intCast(position.committed_at_ns),
                .source_producer = .ordinary,
            }, null, options) catch |err| {
                if (!primary_committed) break :result switch (err) {
                    error.VersionConflict => CommittedOutcome.version_conflict,
                    error.UniqueConstraintViolation => CommittedOutcome.duplicate_key,
                    else => return err,
                };
            };
            break :result success;
        };
        if (retried != null or (outcome != .applied and outcome != .no_match)) {
            marker[40] = @backingInt(outcome);
            if (marker_count == 2) operation_value[48] = marker[40];
            s.connection.db.batchInternal(.{ .sync_level = .write, .source_producer = .ordinary }, null, options) catch |err| {
                if (!primary_committed) return err;
            };
        }
        if (primary_committed) {
            if (prune_count < max_pruned_outcomes)
                s.pruned_conditional_outcomes_through = @max(durable_applied, s.pruned_conditional_outcomes_through);
            return outcome;
        }
        return (try readOutcome(s, &marker_key, position.term, command_digest)) orelse error.InvalidManagedApplyIdentity;
    }

    /// Resolve the first failing predicate in the same order as a full commit.
    /// A missing field key can delay a mutation that passes the predicates.
    fn resolvePreparationConflict(s: *State, predicates: []const db_types.TransactionVersionPredicate, cause: anyerror) !CommittedOutcome {
        const native = try s.alloc.alloc(@import("../transactions.zig").VersionPredicate, predicates.len);
        defer s.alloc.free(native);
        for (predicates, native) |predicate, *check| check.* = .{
            .key = predicate.key,
            .expected_version = predicate.expected_version,
            .expected_content_digest = predicate.expected_content_digest,
            .unique_absence = predicate.unique_absence,
        };
        s.connection.db.core.checkVersionPredicates(native, null) catch |err| switch (err) {
            error.VersionConflict => return .version_conflict,
            error.UniqueConstraintViolation => return .duplicate_key,
            else => return err,
        };
        if (cause == error.VersionConflict) return error.InvalidManagedApplyIdentity;
        if (cause == error.ProtectedFieldTooLarge) return .value_too_large;
        return cause;
    }

    fn gatherObsoleteMarkers(s: *State, comptime prefix: []const u8, through: u64, obsolete: anytype) !usize {
        var read = try s.connection.backend.native_docstore.?.beginRead();
        defer read.abort();
        var cursor = try read.openKeyCursor();
        defer cursor.close();
        var count: usize = 0;
        var next = cursor.seekAtOrAfter(prefix);
        while (count < obsolete.len) : (next = cursor.next()) {
            const key = next catch |err| switch (err) {
                error.NotFound => break,
                else => return err,
            };
            if (!std.mem.startsWith(u8, key, prefix)) break;
            const key_length = @sizeOf(@TypeOf(obsolete[0]));
            if (key.len != key_length) return error.InvalidManagedApplyIdentity;
            if (std.mem.readInt(u64, key[prefix.len..][0..8], .big) > through) break;
            obsolete[count] = key[0..key_length].*;
            count += 1;
        }
        return count;
    }

    fn replayMarkerStart(comptime prefix: []const u8, cut: db_types.OrderedApplyReceipt) [prefix.len + 8]u8 {
        const operations = comptime std.mem.eql(u8, prefix, operation_key_prefix);
        var start: [prefix.len + 8]u8 = undefined;
        @memcpy(start[0..prefix.len], prefix);
        const first = if (operations and cut.index >= Operation.retention_positions) cut.index - Operation.retention_positions + 1 else 0;
        std.mem.writeInt(u64, start[prefix.len..][0..8], first, .big);
        return start;
    }

    fn validateReplicaMarker(comptime prefix: []const u8, key: []const u8, value: []const u8, cut: db_types.OrderedApplyReceipt) !void {
        const operations = comptime std.mem.eql(u8, prefix, operation_key_prefix);
        const marker_index = std.mem.readInt(u64, key[prefix.len..][0..8], .big);
        if (operations) {
            if (value.len != @sizeOf(OperationValue) or marker_index >= cut.index or cut.index - marker_index >= Operation.retention_positions)
                return error.InvalidManagedApplyIdentity;
            const term = std.mem.readInt(u64, value[32..40], .big);
            const index = std.mem.readInt(u64, value[40..48], .big);
            const outcome = std.enums.fromInt(CommittedOutcome, value[48]) orelse return error.InvalidManagedApplyIdentity;
            if (term == 0 or term > cut.term or index <= marker_index or index > cut.index or
                (index == cut.index and term != cut.term) or outcome == .operation_id_conflict or outcome == .operation_id_expired)
                return error.InvalidManagedApplyIdentity;
            var identity: [Operation.wire_len]u8 = undefined;
            identity[0..Operation.identity_len].* = key[prefix.len..][0..Operation.identity_len].*;
            identity[Operation.identity_len..].* = value[0..32].*;
            _ = try Operation.decode(&identity);
            return;
        }
        if (value.len != @sizeOf(OutcomeValue) or marker_index == 0 or marker_index > cut.index) return error.InvalidManagedApplyIdentity;
        const term = std.mem.readInt(u64, value[0..8], .big);
        if (term == 0 or term > cut.term or (marker_index == cut.index and term != cut.term) or
            std.enums.fromInt(CommittedOutcome, value[40]) == null) return error.InvalidManagedApplyIdentity;
    }

    fn writeReplicaMarkers(source: *State, comptime prefix: []const u8, cut: db_types.OrderedApplyReceipt, output: *std.Io.Writer) !void {
        const key_len = if (comptime std.mem.eql(u8, prefix, operation_key_prefix)) @sizeOf(OperationKey) else @sizeOf(OutcomeKey);
        var read = try source.connection.backend.native_docstore.?.beginRead();
        defer read.abort();
        var cursor = try read.openKeyCursor();
        defer cursor.close();
        const start = replayMarkerStart(prefix, cut);
        var next = cursor.seekAtOrAfter(&start);
        while (true) : (next = cursor.next()) {
            const raw = next catch |err| {
                if (err != error.NotFound) return err;
                break;
            };
            if (!std.mem.startsWith(u8, raw, prefix)) break;
            if (raw.len != key_len) return error.InvalidManagedApplyIdentity;
            const key = raw[0..key_len].*;
            const value = try read.get(&key);
            try validateReplicaMarker(prefix, &key, value, cut);
            try output.writeByte(1);
            try output.writeAll(key[prefix.len..]);
            try output.writeAll(value);
        }
        try output.writeByte(0);
    }

    fn readReplicaMarkers(target: *State, comptime prefix: []const u8, cut: db_types.OrderedApplyReceipt, input: *Table.ReplicaRowsReader) !void {
        const operations = comptime std.mem.eql(u8, prefix, operation_key_prefix);
        const Key = if (operations) OperationKey else OutcomeKey;
        const Value = if (operations) OperationValue else OutcomeValue;
        var key: Key = undefined;
        var previous: ?Key = null;
        @memcpy(key[0..prefix.len], prefix);
        while (true) {
            var write = try target.connection.db.core.store.beginWriteTxn();
            errdefer write.abort();
            for (0..128) |_| {
                switch (try input.int(u8)) {
                    0 => {
                        try write.commit();
                        return;
                    },
                    1 => {},
                    else => return error.InvalidManagedApplyIdentity,
                }
                try input.read(key[prefix.len..]);
                if (previous) |last| if (std.mem.order(u8, &last, &key) != .lt) return error.InvalidManagedApplyIdentity;
                var value: Value = undefined;
                try input.read(&value);
                try validateReplicaMarker(prefix, &key, &value, cut);
                try write.put(&key, &value);
                previous = key;
            }
            try write.commit();
        }
    }

    fn copyReplicaMarkers(source: *State, target: *State, comptime prefix: []const u8, cut: db_types.OrderedApplyReceipt) !void {
        const key_len = if (comptime std.mem.eql(u8, prefix, operation_key_prefix)) @sizeOf(OperationKey) else @sizeOf(OutcomeKey);
        var read = try source.connection.backend.native_docstore.?.beginRead();
        defer read.abort();
        var cursor = try read.openKeyCursor();
        defer cursor.close();
        const start = replayMarkerStart(prefix, cut);
        var next = cursor.seekAtOrAfter(&start);
        while (true) {
            var write = try target.connection.db.core.store.beginWriteTxn();
            var done = false;
            errdefer write.abort();
            for (0..128) |_| {
                const raw = next catch |err| {
                    if (err != error.NotFound) return err;
                    done = true;
                    break;
                };
                if (!std.mem.startsWith(u8, raw, prefix)) {
                    done = true;
                    break;
                }
                if (raw.len != key_len) return error.InvalidManagedApplyIdentity;
                const key = raw[0..key_len].*;
                const value = try read.get(&key);
                try validateReplicaMarker(prefix, &key, value, cut);
                try write.put(&key, value);
                next = cursor.next();
            }
            try write.commit();
            if (done) return;
        }
    }

    fn readOutcome(s: *State, key: []const u8, term: u64, command_digest: [32]u8) !?CommittedOutcome {
        var read = try s.connection.backend.native_docstore.?.beginRead();
        defer read.abort();
        const proof = (try readOutcomeProof(&read, key, term)) orelse return null;
        if (!std.crypto.timing_safe.eql([32]u8, proof.digest, command_digest)) return error.InvalidManagedApplyIdentity;
        return proof.outcome;
    }

    fn readOutcomeProof(read: anytype, key: []const u8, term: u64) !?OutcomeProof {
        const value = read.get(key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (value.len != @sizeOf(OutcomeValue) or std.mem.readInt(u64, value[0..8], .big) != term) return error.InvalidManagedApplyIdentity;
        return .{
            .digest = value[8..40].*,
            .outcome = std.enums.fromInt(CommittedOutcome, value[40]) orelse return error.InvalidManagedApplyIdentity,
        };
    }

    pub const Row = struct {
        public_json: []u8,
        private_value: ?record.SecretBytes,

        pub fn deinit(self: *Row, a: A) void {
            a.free(self.public_json);
            if (self.private_value) |*value| value.deinit(a);
            self.* = undefined;
        }
    };

    pub fn get(self: *ColumnTable, a: A, token: []const u8, row: []const u8, decrypt: bool) !?Row {
        return self.lookupRow(a, token, row, decrypt, null, &.{});
    }

    pub fn getVersioned(self: *ColumnTable, a: A, token: []const u8, row: []const u8, decrypt: bool, version: *u64) !?Row {
        return self.lookupRow(a, token, row, decrypt, version, &.{});
    }

    pub fn getControlled(self: *ColumnTable, a: A, token: []const u8, row: []const u8, decrypt: bool, version: ?*u64, context: *const RequestContext) !?Row {
        return self.lookupRow(a, token, row, decrypt, version, context);
    }

    fn lookupRow(self: *ColumnTable, a: A, token: []const u8, row: []const u8, decrypt: bool, version: ?*u64, context: *const RequestContext) !?Row {
        try context.ensureActive();
        const s = self.table().state();
        const grant = try s.admit(token, .read, decrypt);
        try checkRow(row);
        const schema = s.column_schema.?;
        var projected: [ColumnSchema.max_columns][]const u8 = undefined;
        var saved = (try s.lookupGranted(a, grant, row, .{
            .fields = projectedFields(s, null, grant.decrypted_fields, &projected),
            .include_all_fields = false,
            .prefer_stored_relational_version = version != null and s.config.replica != null,
        }, context)) orelse return null;
        defer saved.deinit(a);
        const observed = if (version != null) saved.version orelse return error.CorruptInput else 0;
        if (version != null and observed == 0 and s.config.replica != null) return error.CorruptInput;

        var parsed = try parseDocument(a, saved.json, 2 * max_document, false);
        defer parsed.deinit();
        try context.ensureActive();
        var field_key: ?*const record.DataKey = if (decrypt) try s.readKey(grant) else null;
        var private = if (decrypt) try revealPrivate(s, a, grant.decrypted_fields, row, &parsed.value, &field_key, context) else null;
        errdefer if (private) |*value| value.deinit(a);
        try context.ensureActive();
        try schema.checkPublic(parsed.value);
        const public = if (decrypt) try std.json.Stringify.valueAlloc(a, parsed.value, .{}) else saved.json;
        errdefer if (decrypt) a.free(public);
        try grant.check(s);
        try context.ensureActive();
        if (!decrypt) saved.json = &.{};
        if (version) |out| out.* = observed;
        return .{ .public_json = public, .private_value = private };
    }

    fn projectedFields(s: *const State, projection: ?ColumnSchema.PublicMask, selected: State.FieldMask, output: *[ColumnSchema.max_columns][]const u8) []const []const u8 {
        const schema = s.column_schema.?;
        var count: usize = 0;
        for (schema.columns.keys(), schema.columns.values(), 0..) |name, kind, i| {
            if (kind == .blob) continue;
            if (projection) |mask| if (!mask.isSet(i)) continue;
            output[count] = name;
            count += 1;
        }
        const names = s.config.policy.paths();
        var fields = selected.iterator(.{});
        while (fields.next()) |ordinal| : (count += 1) output[count] = names[ordinal];
        return output[0..count];
    }

    fn revealPrivate(s: *State, a: A, selected: State.FieldMask, row: []const u8, value: *std.json.Value, field_key: *?*const record.DataKey, context: ?*const RequestContext) !record.SecretBytes {
        const names = s.config.policy.paths();
        var decoded: [max_protected_fields]record.SecretBytes = undefined;
        var count: usize = 0;
        defer for (decoded[0..count]) |*secret| secret.deinit(a);
        var cells: [max_protected_fields][]const u8 = undefined;
        var revealed_names: [max_protected_fields][]const u8 = undefined;
        var ordinals = selected.iterator(.{});
        while (ordinals.next()) |ordinal| {
            if (context) |request| try request.ensureActive();
            const name = names[ordinal];
            const removed = value.object.fetchOrderedRemove(name) orelse return error.CorruptInput;
            if (removed.value != .string) return error.CorruptInput;
            const secret = try s.unsealWithKey(a, row, s.fieldContext(name), removed.value.string, field_key);
            if (s.config.policy.fields.len == 0) return secret;
            decoded[count] = secret;
            cells[count] = secret.bytes;
            revealed_names[count] = name;
            count += 1;
        }
        return .{ .bytes = try column_values.encode(a, revealed_names[0..count], cells[0..count]) };
    }

    /// Query the public relational projection with the ordinary Antfly SQL
    /// compiler and a single native statement snapshot.
    pub fn queryPublic(self: *ColumnTable, a: A, token: []const u8, sql: []const u8, parameters: []const std.json.Value) !@import("../../sql/runtime.zig").Result {
        return @import("protected_column_sql.zig").execute(a, self.table().state(), token, false, sql, parameters);
    }

    /// Explicitly opt in to bytea inputs authorized by the live SQL grant.
    /// A signed projection restricts every expression, including predicates.
    pub fn queryProtected(self: *ColumnTable, a: A, token: []const u8, sql: []const u8, parameters: []const std.json.Value) !@import("../../sql/runtime.zig").Result {
        return @import("protected_column_sql.zig").execute(a, self.table().state(), token, true, sql, parameters);
    }

    /// Revalidate the same signed proof before releasing serialized results.
    pub fn confirmPublicRead(self: *ColumnTable, token: []const u8) !void {
        try self.table().state().authorized(token, .read, false);
    }

    pub fn confirmProtectedRead(self: *ColumnTable, token: []const u8) !void {
        try self.table().state().authorized(token, .read, true);
    }

    const RelationalRows = @FieldType(db.Connection, "db").RelationalRows;

    pub const RangeOptions = struct {
        const ReaderValues = @import("../read_reader_values.zig");
        const Scan = @import("../../sql/catalog.zig").Scan;
        pub const Condition = ReaderValues.Condition;
        pub const max_public_keys = Scan.max_managed_primary_keys;

        /// The managed range wire and compiled storage owner admit one
        /// bounded request. All predicates share its byte allowance.
        pub const max_request_bytes = 2 * 1024 * 1024;
        pub const max_conditions = 256;

        pub const PredicateBudget = struct {
            remaining: u64 = max_request_bytes,

            pub fn charge(self: *@This(), column: u64, collation: u64, text: u64) bool {
                const cost = column +| collation +| text;
                if (cost > self.remaining) return false;
                self.remaining -= cost;
                return true;
            }
        };
        pub const max_public_columns = ColumnSchema.max_columns;
        pub const Candidates = Scan.ManagedCandidates;

        /// Null returns all public columns. Empty selects the identity
        /// and any explicitly granted private cells, with no public data.
        public_columns: ?[]const []const u8 = null,
        public_candidates: ?Candidates = null,

        lower: ?ReaderValues.PrimaryBound = null,
        upper: ?ReaderValues.PrimaryBound = null,
        conditions: []const Condition = &.{},
        private_columns: []const []const u8 = &.{},
        public_primary_keys: []const []const u8 = &.{},

        pub fn selectionBytes(keys: []const []const u8, order: ?Candidates) usize {
            var bytes = keys.len *| @sizeOf([]const u8);
            for (keys) |key| bytes +|= key.len;
            if (order) |ranking| bytes +|= @import("managed_candidates.zig").Selection.retainedBytes(ranking);
            return bytes;
        }

        pub fn validPublicKeys(keys: []const []const u8) bool {
            if (keys.len > max_public_keys) return false;
            var bytes: usize = 0;
            for (keys, 0..) |key, i| {
                checkRow(key) catch return false;
                bytes += key.len;
                if (bytes > Scan.max_managed_key_bytes or !std.unicode.utf8ValidateSlice(key) or
                    std.mem.indexOfScalar(u8, key, 0) != null or
                    (i != 0 and std.mem.order(u8, keys[i - 1], key) != .lt)) return false;
            }
            return true;
        }

        pub fn copyPublicKeys(a: A, keys: []const []const u8) ![]const []const u8 {
            if (!validPublicKeys(keys)) return error.InvalidArgument;
            const owned = try a.alloc([]const u8, keys.len);
            errdefer a.free(owned);
            var initialized: usize = 0;
            errdefer for (owned[0..initialized]) |key| a.free(key);
            for (keys, owned) |key, *copy| {
                copy.* = try a.dupe(u8, key);
                initialized += 1;
            }
            return owned;
        }

        pub fn freePublicKeys(a: A, keys: []const []const u8) void {
            for (keys) |key| a.free(key);
            a.free(keys);
        }
    };

    /// Open one primary snapshot for all pages. Bounds and predicates are
    /// evaluated on the ordinal rows before any selected column is revealed.
    /// Close the cursor before closing its owning table.
    pub fn openRange(self: *ColumnTable, token: []const u8, options: RangeOptions) !*RangeCursor {
        const s = self.table().state();
        const grant = try s.admit(token, .read, options.private_columns.len != 0);
        for ([_]?RelationalRows.PrimaryBound{ options.lower, options.upper }) |maybe| {
            const bound = maybe orelse continue;
            if (bound.key.len == 0 or bound.key.len > 1024) return error.InvalidProtectedDocumentKey;
        }
        const schema = s.column_schema.?;
        for (options.conditions) |condition| {
            const kind = schema.columns.get(condition.column) orelse return error.InvalidArgument;
            if (kind == .blob) return error.Forbidden;
        }

        const names = s.config.policy.paths();
        var selected: State.FieldMask = .empty;
        for (options.private_columns) |name| {
            const ordinal = for (names, 0..) |candidate, i| {
                if (std.mem.eql(u8, candidate, name)) break i;
            } else return error.InvalidArgument;
            if (selected.isSet(ordinal)) return error.InvalidArgument;
            selected.set(ordinal);
        }
        if (!selected.subsetOf(grant.decrypted_fields)) return error.Forbidden;
        const projection = try schema.publicProjection(options.public_columns);
        var candidates = if (options.public_candidates) |order| blk: {
            if (options.public_primary_keys.len != 0 or selected.count() == 0 or !order.valid() or
                !order.validProjection(options.public_columns)) return error.InvalidArgument;
            const kind = schema.columns.get(order.column) orelse return error.InvalidArgument;
            if (kind == .blob) return error.Forbidden;
            if (kind != .integer and kind != .boolean) return error.InvalidArgument;
            break :blk try @import("managed_candidates.zig").Selection.init(s.alloc, order);
        } else null;
        errdefer if (candidates) |*selection| selection.deinit(s.alloc);
        // Limit the physical planner before it checks readiness or samples
        // candidates. Exact postings can score on the same transaction as
        // winner hydration. Recheck all potential index grants on each page.
        const at_most_one = options.lower != null and options.upper != null and
            std.mem.order(u8, options.lower.?.key, options.upper.?.key) != .lt;
        const indexes = ColumnSchema.IndexAccess.select(schema, grant.readable_indexes, options.conditions, if (at_most_one or options.public_primary_keys.len != 0) .primary else .ordered_equality);
        var projected: [ColumnSchema.max_columns][]const u8 = undefined;
        const cursor = try s.alloc.create(RangeCursor.Cursor);
        errdefer s.alloc.destroy(cursor);
        var read = try s.connection.db.beginRelationalRows(s.alloc, .{
            .fields = projectedFields(s, projection, selected, &projected),
            .allowed_indexes = indexes.names(),
            .auto_index = indexes.names().len != 0,
            .primary_ordered_equality = indexes.names().len != 0,
            .typed_page_fields = if (candidates) |order| &.{order.column} else null,
            .primary_lower = options.lower,
            .primary_upper = options.upper,
            .conditions = options.conditions,
            .prefer_stored_relational_version = s.config.replica != null,
        });
        errdefer read.deinit();
        // The position belongs to this reader's authenticated transaction.
        // A separate live lookup could advance between open and capture.
        const position = if (s.config.replica != null) try read.orderedApplyReceipt() else null;
        try grant.check(s);
        cursor.* = .{
            .state = s,
            .position = position,
            .reader = read,
            .public_projection = projection,
            .read_indexes = indexes.ordinals,
            .selected = selected,
            .revision = grant.revision,
            .epoch = grant.epoch,
            .candidates = candidates,
            .keys = try RangeOptions.copyPublicKeys(s.alloc, options.public_primary_keys),
        };
        return @ptrCast(cursor);
    }

    pub const RangeCursor = opaque {
        pub const Budget = @import("../read_session_values.zig").Budget;

        const Cursor = struct {
            state: *State,
            reader: RelationalRows.Reader,
            position: ?db_types.OrderedApplyReceipt,
            selected: State.FieldMask,
            public_projection: ?ColumnSchema.PublicMask,
            read_indexes: ColumnSchema.IndexMask,
            revision: u64,
            epoch: u64,
            keys: []const []const u8,
            candidates: ?@import("managed_candidates.zig").Selection,
            next_key: usize = 0,
            failed: bool = false,

            // Advance by at most one native page per authorization check.
            // Only public scores and row identities survive a page boundary.
            fn selectPage(c: *Cursor, a: A, budget: Budget) !Page {
                const selection = &c.candidates.?;
                // The caller's row goal bounds hydrated output. This phase
                // emits no rows. Scan one bounded page of public scores per
                // grant check, retaining the record, byte and time limits.
                var scores = budget;
                scores.rows = @min(budget.records, 1024);
                var page = try c.reader.nextTypedPage(a, c.state.io, scores);
                defer page.deinit();
                for (page.rows) |row| {
                    try c.state.io.checkCancel();
                    try checkRow(row.key);
                    if (c.state.config.replica != null and row.version == 0) return error.CorruptInput;
                    try selection.observeRow(c.state.column_schema.?, row);
                }
                if (!page.more) selection.seal();
                return .{
                    .rows = &.{},
                    .more = page.more or selection.count != 0,
                    .work = measure(page, page.rows.len),
                };
            }

            // Point hydration uses the same pinned primary reader as the
            // contiguous path. Its bounds, TTL and public predicates run
            // before projection, so holes never enter field decryption.
            fn sparsePage(c: *Cursor, a: A, budget: Budget) !RelationalRows.Page {
                const time = @import("antfly_platform").time;
                const started = time.monotonicNs();
                var arena = std.heap.ArenaAllocator.init(a);
                errdefer arena.deinit();
                const owned = arena.allocator();
                const key_count = if (c.candidates) |selection| selection.count else c.keys.len;
                const rows = try owned.alloc(RelationalRows.Row, @min(key_count - c.next_key, budget.rows));
                var count: usize = 0;
                var bytes: usize = 0;
                var examined: usize = 0;
                const target = if (budget.target_bytes == 0) budget.output_bytes else budget.target_bytes;
                while (c.next_key < key_count and count < rows.len and examined < budget.records) : (c.next_key += 1) {
                    if (examined != 0 and (bytes >= target or time.monotonicNs() - started >= budget.time_ns)) break;
                    try c.state.io.checkCancel();
                    var scratch = std.heap.ArenaAllocator.init(a);
                    defer scratch.deinit();
                    const temp = scratch.allocator();
                    const key = if (c.candidates) |selection| selection.keyAt(c.next_key) else c.keys[c.next_key];
                    examined += 1;
                    const row = try c.reader.lookupTypedRow(temp, key) orelse {
                        if (c.candidates != null) return error.InvalidProtectedRangeCursor;
                        continue;
                    };
                    if (c.candidates) |selection| try selection.requireVersion(c.next_key, row.version);
                    if (!std.mem.eql(u8, row.key, key)) return error.CorruptInput;
                    const json = try std.json.Stringify.valueAlloc(temp, row.typed orelse return error.CorruptInput, .{});
                    const size = key.len + json.len;
                    if (size > budget.output_bytes) return error.RelationalRowResultTooLarge;
                    // On a byte boundary the unconsumed key is retried on
                    // the same snapshot. A single legal row may exceed target.
                    if (count != 0 and size > target -| bytes) break;
                    rows[count] = .{
                        .key = key,
                        .json = try owned.dupe(u8, json),
                        .version = row.version,
                        .schema_version = row.schema_version,
                        .semantic_hash = row.semantic_hash,
                    };
                    count += 1;
                    bytes += size;
                }
                return .{ .arena = arena, .rows = rows[0..count], .more = c.next_key < key_count, .records_examined = examined, .primary_lookups = examined, .output_bytes = bytes };
            }
        };

        pub const Entry = struct {
            key: []u8,
            version: u64,
            row: Row,

            pub fn deinit(self: *Entry, a: A) void {
                self.row.deinit(a);
                a.free(self.key);
            }
        };

        pub const Work = @import("../../sql/catalog.zig").ManagedPageWork;

        fn measure(page: RelationalRows.Page, scores: usize) Work {
            return .{
                .records_examined = @intCast(page.records_examined),
                .primary_lookups = @intCast(page.primary_lookups),
                .public_scores = @intCast(scores),
                .projected_bytes = @intCast(page.output_bytes),
            };
        }

        pub const Page = struct {
            rows: []Entry,
            more: bool,
            work: Work = .{},

            pub fn deinit(self: *Page, a: A) void {
                for (self.rows) |*entry| entry.deinit(a);
                a.free(self.rows);
                self.* = undefined;
            }
        };

        fn inner(self: *RangeCursor) *Cursor {
            return @ptrCast(@alignCast(self));
        }

        pub fn orderedApplyReceipt(self: *RangeCursor) ?db_types.OrderedApplyReceipt {
            return self.inner().position;
        }

        pub fn close(self: *RangeCursor) void {
            const c = self.inner();
            c.reader.deinit();
            if (c.candidates) |*selection| selection.deinit(c.state.alloc);
            RangeOptions.freePublicKeys(c.state.alloc, c.keys);
            c.state.alloc.destroy(c);
        }

        pub fn next(self: *RangeCursor, a: A, token: []const u8, requested: Budget) !Page {
            const c = self.inner();
            var budget = requested;
            budget.resolve_primary_end = true;
            if (c.failed) return error.InvalidProtectedRangeCursor;
            try budget.validate();
            if (budget.native_cells) return error.InvalidArgument;
            const s = c.state;
            const decrypt = c.selected.count() != 0;
            const grant = try s.admit(token, .read, decrypt);
            if (grant.revision != c.revision or grant.epoch != c.epoch or
                !c.selected.subsetOf(grant.decrypted_fields) or
                !c.read_indexes.subsetOf(grant.readable_indexes)) return error.Forbidden;

            // Once the native page advances, a failure in authorization or
            // decryption makes this cursor terminal rather than skipping rows.
            errdefer c.failed = true;
            if (c.candidates != null and !c.candidates.?.sealed) {
                const scores = try c.selectPage(a, budget);
                try grant.check(s);
                return scores;
            }
            var native = if (c.keys.len != 0 or c.candidates != null) try c.sparsePage(a, budget) else try c.reader.nextPage(a, s.io, budget);
            defer native.deinit();
            try grant.check(s);
            var field_key: ?*const record.DataKey = if (decrypt and native.rows.len != 0) try s.readKey(grant) else null;
            const rows = try a.alloc(Entry, native.rows.len);
            errdefer a.free(rows);
            var initialized: usize = 0;
            errdefer for (rows[0..initialized]) |*entry| entry.deinit(a);
            for (native.rows, rows) |stored, *entry| {
                try checkRow(stored.key);
                if (s.config.replica != null and stored.version == 0) return error.CorruptInput;
                var parsed = try parseDocument(a, stored.json, 2 * max_document, false);
                defer parsed.deinit();
                var private = if (decrypt) try revealPrivate(s, a, c.selected, stored.key, &parsed.value, &field_key, null) else null;
                errdefer if (private) |*value| value.deinit(a);
                try s.column_schema.?.checkProjection(parsed.value, c.public_projection);
                const key = try a.dupe(u8, stored.key);
                errdefer a.free(key);
                const public = if (decrypt) try std.json.Stringify.valueAlloc(a, parsed.value, .{}) else try a.dupe(u8, stored.json);
                entry.* = .{ .key = key, .version = stored.version, .row = .{ .public_json = public, .private_value = private } };
                initialized += 1;
            }
            try grant.check(s);
            return .{ .rows = rows, .more = native.more, .work = measure(native, 0) };
        }
    };

    pub const IndexValue = union(enum) { keyword: []const u8, integer: i64, boolean: bool };

    /// A snapshot over one enrolled public equality index. Close before the
    /// parent table. Each page requires a current read proof for the table.
    pub const IndexCursor = opaque {
        const Cursor = struct {
            state: *State,
            reader: RelationalRows.Reader,
            index_ordinal: usize,
        };

        fn inner(self: *IndexCursor) *Cursor {
            return @ptrCast(@alignCast(self));
        }

        pub fn close(self: *IndexCursor) void {
            const c = self.inner();
            c.reader.deinit();
            c.state.alloc.destroy(c);
        }

        pub const Page = struct {
            arena: std.heap.ArenaAllocator,
            keys: []const []const u8,
            more: bool,

            pub fn deinit(self: *Page) void {
                self.arena.deinit();
                self.* = undefined;
            }
        };

        pub fn next(self: *IndexCursor, a: A, token: []const u8, limit: usize) !Page {
            const c = self.inner();
            const grant = try c.state.admit(token, .read, false);
            if (!grant.readable_indexes.isSet(c.index_ordinal)) return error.Forbidden;
            var native = try c.reader.nextPage(a, c.state.io, .{ .rows = limit });
            defer native.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            errdefer arena.deinit();
            const keys = try arena.allocator().alloc([]const u8, native.rows.len);
            for (native.rows, keys) |row, *key| key.* = try arena.allocator().dupe(u8, row.key);
            try grant.check(c.state);
            return .{ .arena = arena, .keys = keys, .more = native.more };
        }
    };

    pub fn publicEqual(self: *ColumnTable, token: []const u8, name: []const u8, value: IndexValue) !*IndexCursor {
        const s = self.table().state();
        const grant = try s.admit(token, .read, false);
        const schema = s.column_schema.?;
        const ordinal = for (schema.indexes, 0..) |index, i| {
            if (std.mem.eql(u8, name, index.name)) break i;
        } else return error.IndexNotFound;
        if (!grant.readable_indexes.isSet(ordinal)) return error.Forbidden;
        const index = schema.indexes[ordinal];
        const bound: RelationalRows.Value = switch (schema.columns.get(index.column).?) {
            .keyword => if (value == .keyword) .{ .string = value.keyword } else return error.InvalidProtectedIndexValue,
            .integer => if (value == .integer) .{ .integer = value.integer } else return error.InvalidProtectedIndexValue,
            .boolean => if (value == .boolean) .{ .boolean = value.boolean } else return error.InvalidProtectedIndexValue,
            .blob => unreachable,
        };
        const c = try s.alloc.create(IndexCursor.Cursor);
        errdefer s.alloc.destroy(c);
        c.* = .{ .state = s, .index_ordinal = ordinal, .reader = try s.connection.db.beginRelationalRows(s.alloc, .{
            .index = index.name,
            .fields = &.{},
            .lower = .{ .values = &.{bound} },
            .upper = .{ .values = &.{bound} },
        }) };
        return @ptrCast(c);
    }

    pub fn delete(self: *ColumnTable, token: []const u8, row: []const u8) !void {
        try self.table().delete(token, row);
    }

    /// Delete an existing row at the observed version. An obsolete version
    /// leaves both the protected row and its public indexes unchanged.
    pub fn deleteVersioned(self: *ColumnTable, token: []const u8, row: []const u8, expected_version: u64) !void {
        if (expected_version == 0) return error.InvalidArgument;
        try self.table().deleteMatching(token, row, &.{.{ .key = row, .expected_version = expected_version }});
    }
};

const db_types = @import("../db/types.zig");

pub const CommittedPosition = struct {
    term: u64,
    index: u64,
    committed_at_ns: i64,
};

const MutationPayload = struct {
    json: []const u8,
    private_value: ?[]const u8 = null,
    replacement: enum { full, preserve, subset } = .full,
};

const PreparedMutations = struct {
    writes: []db_types.BatchWrite,
    deletes: [][]const u8,

    fn deinit(self: PreparedMutations, a: A) void {
        for (self.writes) |write| a.free(write.value);
        a.free(self.writes);
        a.free(self.deletes);
    }

    fn request(self: PreparedMutations) db_types.BatchRequest {
        return .{ .writes = self.writes, .deletes = self.deletes, .sync_level = .write };
    }
};

fn validateMutationLimits(s: *State, mutations: anytype) !usize {
    if (mutations.len > Table.max_batch_count) return error.ProtectedFieldTooLarge;
    var remaining: usize = Table.max_batch_bytes;
    var keys: std.StringHashMapUnmanaged(void) = .empty;
    defer keys.deinit(s.alloc);
    try keys.ensureTotalCapacity(s.alloc, @intCast(mutations.len));
    var insert_count: usize = 0;
    for (mutations) |mutation| {
        try checkRow(mutation.key);
        if (keys.getOrPutAssumeCapacity(mutation.key).found_existing) return error.InvalidProtectedDocumentKey;
        remaining = std.math.sub(usize, remaining, mutation.key.len) catch return error.ProtectedFieldTooLarge;
        if (mutation.payload()) |payload| {
            if (payload.json.len > max_document) return error.ProtectedFieldTooLarge;
            remaining = std.math.sub(usize, remaining, payload.json.len) catch return error.ProtectedFieldTooLarge;
            if (payload.private_value) |bytes| {
                if (bytes.len > max_string) return error.ProtectedFieldTooLarge;
                remaining = std.math.sub(usize, remaining, bytes.len) catch return error.ProtectedFieldTooLarge;
            }
            insert_count += 1;
        }
    }
    return insert_count;
}

fn prepareMutations(s: *State, mutations: anytype) !PreparedMutations {
    const insert_count = try validateMutationLimits(s, mutations);
    const writes = try s.alloc.alloc(db_types.BatchWrite, insert_count);
    errdefer s.alloc.free(writes);
    const deletes = try s.alloc.alloc([]const u8, mutations.len - insert_count);
    errdefer s.alloc.free(deletes);
    var written: usize = 0;
    errdefer for (writes[0..written]) |item| s.alloc.free(item.value);
    var deleted: usize = 0;
    for (mutations) |mutation| {
        if (mutation.payload()) |payload| {
            const encoded = if (payload.private_value) |bytes|
                try ColumnTable.encodeRow(s, mutation.key, payload.json, bytes)
            else
                try Table.encodeDocument(s, mutation.key, payload.json);
            writes[written] = .{ .key = mutation.key, .value = encoded };
            written += 1;
        } else {
            deletes[deleted] = mutation.key;
            deleted += 1;
        }
    }
    return .{ .writes = writes, .deletes = deletes };
}

fn authorizeCommittedMutations(s: *State, token: []const u8, mutations: anytype, principal: ?[16]u8) !void {
    if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
    if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
    const grant = try s.admit(token, .write, false);
    if (principal) |expected| try grant.requirePrincipal(expected);
    _ = try validateMutationLimits(s, mutations);
    for (mutations) |mutation| {
        const payload = mutation.payload() orelse continue;
        var parsed = try parseDocument(s.alloc, payload.json, max_document, s.config.policy.nested());
        defer parsed.deinit();
        if (s.column_schema) |schema| {
            try schema.checkPublic(parsed.value);
            const bytes = payload.private_value orelse return error.InvalidProtectedRow;
            switch (payload.replacement) {
                .full => {
                    var cells: [max_protected_fields][]const u8 = undefined;
                    try ColumnTable.decodePrivate(s, bytes, cells[0..schema.private_count]);
                },
                .preserve => if (bytes.len != 0) return error.InvalidProtectedRow,
                .subset => {
                    var cells: [max_protected_fields]?[]const u8 = undefined;
                    try ColumnTable.decodeReplacement(s, bytes, cells[0..schema.private_count]);
                },
            }
        } else {
            var fields = try privateDocumentInputs(&parsed.value, s.config.policy.paths());
            fields.wipe();
        }
    }
    try grant.check(s);
}

fn applyCommittedMutations(s: *State, position: CommittedPosition, mutations: anytype, ordered_relational_version: bool) !void {
    if (s.config.replica == null or s.config.enrollment != .confirmed) return error.InvalidProtectedFieldPolicy;
    if (!db.openModeCanWrite(s.connection.open_mode)) return error.ReadOnly;
    if (position.committed_at_ns <= 0) return error.InvalidBatchRequest;
    const receipt: db_types.OrderedApplyReceipt = .{ .term = position.term, .index = position.index };
    if (try s.connection.db.orderedMutationAlreadyApplied(receipt)) return;
    if (s.frozen.load(.acquire)) return error.FileBusy;
    var prepared = try prepareMutations(s, mutations);
    defer prepared.deinit(s.alloc);
    s.mutex.lockUncancelable(s.io);
    defer s.mutex.unlock(s.io);
    if (s.frozen.load(.acquire)) return error.FileBusy;
    var request = prepared.request();
    request.source_producer = .ordinary;
    request.timestamp_ns = @intCast(position.committed_at_ns);
    if (!ordered_relational_version) return s.connection.db.applyOrderedTimestampedMutation(request, receipt, position.committed_at_ns, true);
    try s.connection.db.batchInternal(request, null, .{
        .validate_range_ownership = false,
        .wait_for_sync_level = false,
        .bypass_replication_write_gate = true,
        .ordered_apply_receipt = receipt,
        .ordered_history_commit_time_ns = position.committed_at_ns,
        .ordered_relational_version = true,
        .source_producer = .ordinary,
    });
}

test "protected Lite plaintext migration verifies every row before installation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try tmp.dir.writeFile(io, .{ .sub_path = "disk", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "field", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var disk: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "disk", scratch) };
    var field: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "field", scratch) };
    const dir = std.fs.path.dirname(disk.path).?;
    var revision: std.atomic.Value(u64) = .init(7);
    var epoch: std.atomic.Value(u64) = .init(4);
    const signing = "11111111111111111111111111111111";
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"by_visits","keys":[{"column":"visits"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"visits":{"type":"integer"},"notes":{"type":"blob"}},"required":["visits","notes"],"additionalProperties":false}}}}
    ;
    for ([_]?[]const u8{ null, schema_json }, 0..) |schema, mode| {
        const path = try std.fmt.allocPrint(scratch, "{s}/plain-{d}.aflite", .{ dir, mode });
        const dest = try std.fmt.allocPrint(scratch, "{s}/protected-{d}.aflite", .{ dir, mode });
        const rdr = "11111111111111111111111111111111";
        const priv = "33333333333333333333333333333333";
        const policy: Policy = .{ .id = @splat(12), .database = "test", .table = "vitals", .table_id = 8, .field = "notes", .generation = 1, .catalog_epoch = 4, .read_role = rdr, .write_role = "22222222222222222222222222222222", .decrypt_role = priv };
        var cfg: Config = .{ .sql_catalog_epoch = if (schema != null) &epoch else null, .policy = policy, .issuer = "hospital", .signing_secret = signing, .auth_revision = &revision, .file_keys = disk.provider(), .field_keys = field.provider(), .enrollment = .{ .reserved = try EnrollmentReservation.create(a, io, policy, "hospital", schema, signing) } };
        const row = if (schema != null) "{\"visits\":3,\"notes\":\"AP8B\"}" else "{\"visits\":3,\"notes\":\"private-migration-canary\"}";
        const count = 257;
        {
            var source = try db.Connection.createWithOptions(a, path, true, .{ .create_default_full_text_index = schema == null });
            defer source.close();
            if (schema) |bytes| {
                try source.db.setSchemaJson(a, bytes);
                try source.db.ensureRelationalIndexesReady(&.{"by_visits"}, .none, null);
            }
            var writes: [count]db_types.BatchWrite = undefined;
            var versions: std.StringHashMapUnmanaged(u64) = .empty;
            var timestamps: std.StringHashMapUnmanaged(i128) = .empty;
            for (&writes, 0..) |*write, i| {
                const key = try std.fmt.allocPrint(scratch, "row-{d}", .{i});
                write.* = .{ .key = key, .value = row };
                try versions.put(scratch, key, 8000 + i);
                try timestamps.put(scratch, key, 9000 + i);
            }
            try source.db.batchInternal(.{ .writes = &writes, .sync_level = .write }, null, .{ .restore_timestamps = &versions, .restore_ttl_sources = &timestamps, .preserve_logical_values = true });
            if (schema == null) {
                var txn = try source.db.core.store.beginWriteTxn();
                errdefer txn.abort();
                var high: [8]u8 = undefined;
                std.mem.writeInt(u64, &high, std.math.maxInt(u64) - 7, .little);
                try txn.put(@import("../ttl.zig").document_version_watermark_key, &high);
                try txn.commit();
            }
            try source.db.sync(true);
        }
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, scratch, .limited(64 * 1024 * 1024));
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
        try std.testing.expectError(error.SourceFileChanged, Table.migratePlaintext(a, io, path, dest, @splat(0), cfg, schema));
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, dest, .{}));
        const result = try Table.migratePlaintext(a, io, path, dest, digest, cfg, schema);
        try std.testing.expectEqual(@as(u64, count), result.rows);
        try cfg.enrollment.reserved.confirm(result.enrollment);
        cfg.enrollment = .{ .confirmed = result.enrollment.tag };
        cfg.enrolled_file_id = result.enrollment.file_id;
        const alias = @import("../../system_catalog/privileges.zig").role_alias_prefix;
        const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
        const doctor = try roles.sign(scratch, signing, cfg.issuer, .{ .principal = "alice", .roles = &.{ alias ++ rdr, alias ++ priv, rdr, priv }, .sql_roles = &.{ rdr, priv }, .auth_revision = 7 }, policy.principalScope(.read), now);
        var version: u64 = 0;
        if (schema) |spec| {
            const reader = try ColumnTable.open(a, io, dest, cfg, spec, true);
            defer reader.close();
            var value = (try reader.getVersioned(a, doctor, "row-256", true, &version)).?;
            defer value.deinit(a);
            try std.testing.expectEqualSlices(u8, &.{ 0, 255, 1 }, value.private_value.?.bytes);
            try std.testing.expectEqual(@as(u64, 9256), version);
            var saved = (try reader.table().state().connection.db.lookup(a, "row-256", .{ .include_primary_version = true, .prefer_stored_relational_version = true })).?;
            defer saved.deinit(a);
            version = saved.version.?;
            const matches = try reader.publicEqual(doctor, "by_visits", .{ .integer = 3 });
            defer matches.close();
            var page = try matches.next(a, doctor, 2);
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 2), page.keys.len);
        } else {
            const reader = try Table.open(a, io, dest, cfg, true);
            defer reader.close();
            var value = (try reader.getVersioned(a, doctor, "row-256", true, &version)).?;
            defer value.deinit(a);
            try std.testing.expect(std.mem.indexOf(u8, value.bytes, "private-migration-canary") != null);
            const floor = try reader.state().connection.db.core.store.get(a, @import("../ttl.zig").document_version_watermark_key);
            defer a.free(floor);
            try std.testing.expectEqual(@as(u64, std.math.maxInt(u64) - 7), std.mem.readInt(u64, floor[0..8], .little));
            try std.testing.expectEqual(@as(?i128, 9256), try @import("../ttl.zig").readSourceTimestamp(reader.state().connection.db.core.store, a, "row-256"));
        }
        try std.testing.expectEqual(@as(u64, 8256), version);
    }
}

const RevokingProvider = struct {
    inner: record.KeyProvider,
    counter: *std.atomic.Value(u64),
    calls: usize = 0,

    fn wrap(_: *anyopaque, _: A, _: record.Identity, _: *const record.DataKey) !record.WrappedKey {
        return error.UnexpectedWrap;
    }

    fn unwrap(raw: *anyopaque, identity: record.Identity, id: []const u8, wrapped: []const u8, out: *record.DataKey) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try self.inner.vtable.unwrap(self.inner.ptr, identity, id, wrapped, out);
        self.calls += 1;
        _ = self.counter.fetchAdd(1, .release);
    }
};

fn testEnrolledConfig(config: Config, owner: anytype) !Config {
    const receipt = try owner.signedEnrollment(config.signing_secret);
    var confirmed = config;
    confirmed.enrolled_file_id = receipt.file_id;
    confirmed.enrollment = .{ .confirmed = receipt.tag };
    return confirmed;
}

test "protected Lite documents encrypt the actual document field and enforce scoped role proofs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "file.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "value.json", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var disk: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "file.json", scratch) };
    var field: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "value.json", scratch) };
    const path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "patients.aflite" });
    const policy: Policy = .{ .id = @splat(11), .database = "test", .table = "patients", .table_id = 7, .field = "notes", .generation = 1, .catalog_epoch = 4, .read_role = "reader", .write_role = "writer", .decrypt_role = "clinician" };
    var revision: std.atomic.Value(u64) = .init(8);
    const signing = "11111111111111111111111111111111";
    const cfg: Config = .{ .policy = policy, .issuer = "hospital", .signing_secret = signing, .auth_revision = &revision, .file_keys = disk.provider(), .field_keys = field.provider() };
    const marker = "managed-field-plaintext-41dcd3";
    const patient = "{\"name\":\"Public\",\"notes\":\"" ++ marker ++ "\"}";
    var enrolled: Config = undefined;
    {
        const table = try Table.create(a, io, path, cfg);
        defer table.close();
        enrolled = try testEnrolledConfig(cfg, table);
        const evidence_bytes = try table.keyDependenciesJson(scratch, signing);
        const evidence = (try std.json.parseFromSliceLeaky(std.json.Value, scratch, evidence_bytes, .{})).object;
        try std.testing.expectEqual(10, evidence.count());
        const dependencies = evidence.get("key_dependencies").?.object;
        try std.testing.expectEqualStrings("document", dependencies.get("kind").?.string);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(table.state().file_keys.binding, .lower), dependencies.get("primary_binding").?.string);
        try std.testing.expectEqualStrings(&table.state().field_id, dependencies.get("field").?.object.get("member").?.string);
        try std.testing.expectEqualStrings("disk", dependencies.get("file").?.object.get("key_reference").?.string);
        try std.testing.expectEqualStrings("disk", evidence.get("file_wrapping_key_id").?.string);
        try std.testing.expectEqualStrings("field", evidence.get("field_wrapping_key_id").?.string);
        try std.testing.expect(table.state().connection.db.indexGeneration(@import("../../common/full_text_index_defaults.zig").default_full_text_index_name) == null);
        {
            var pinned = enrolled;
            const other_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "other-patients.aflite" });
            // The same policy ID, scope, issuer and two providers permit a
            // separate initial enrollment; its physical receipt must differ.
            const other = try Table.create(a, io, other_path, cfg);
            const other_id = try other.confirmEnrollment(signing);
            other.close();
            try std.testing.expect(!std.mem.eql(u8, &pinned.enrolled_file_id.?, &other_id));
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.open(a, io, other_path, pinned, false));
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.create(a, io, other_path, pinned));
            var issuing = cfg;
            issuing.enrollment = .issue;
            const signed_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "signed.aflite" });
            const signed_table = try Table.create(a, io, signed_path, issuing);
            const receipt = try signed_table.signedEnrollment(signing);
            signed_table.close();
            try receipt.verify(a, cfg.policy, cfg.issuer, null, signing);
            const other_signer = "22222222222222222222222222222222";
            try std.testing.expectError(error.Forbidden, receipt.verify(a, cfg.policy, cfg.issuer, null, other_signer));
            var changed_policy = cfg.policy;
            changed_policy.generation += 1;
            try std.testing.expectError(error.Forbidden, receipt.verify(a, changed_policy, cfg.issuer, null, signing));
            var signed_cfg = cfg;
            signed_cfg.enrolled_file_id = receipt.file_id;
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.open(a, io, signed_path, signed_cfg, false));
            signed_cfg.enrollment = .{ .confirmed = receipt.tag };
            signed_cfg.signing_secret = other_signer;
            try std.testing.expectError(error.Forbidden, Table.open(a, io, signed_path, signed_cfg, true));
            // Correct public configuration and independently valid outer tag
            // still have to match the original protected catalog record.
            signed_cfg.enrollment = .{ .confirmed = signEnrollment(other_signer, table.state().file_keys.binding, receipt.file_id) };
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.open(a, io, signed_path, signed_cfg, true));
            signed_cfg.signing_secret = signing;
            signed_cfg.enrollment = .{ .confirmed = receipt.tag };
            signed_cfg.field_keys = null;
            const signed_reader = try Table.open(a, io, signed_path, signed_cfg, true);
            signed_reader.close();
            const reserved_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "reserved.aflite" });
            var reserved_cfg = cfg;
            const reservation = try EnrollmentReservation.create(a, io, cfg.policy, cfg.issuer, null, signing);
            reserved_cfg.enrollment = .{ .reserved = reservation };
            reserved_cfg.file_wrapping_key_id = "wrong-file";
            try std.testing.expectError(error.InvalidArgument, Table.provision(a, io, reserved_path, reserved_cfg));
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, reserved_path, .{}));
            reserved_cfg.file_wrapping_key_id = "disk";
            reserved_cfg.provision_field_wrapping_key_id = "wrong-field";
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.provision(a, io, reserved_path, reserved_cfg));
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, reserved_path, .{}));
            reserved_cfg.provision_field_wrapping_key_id = "field";
            const initialized = try Table.provision(a, io, reserved_path, reserved_cfg);
            const installed = try initialized.signedEnrollment(signing);
            initialized.close();
            try reservation.confirm(installed);
            var damaged = reservation;
            damaged.installed_digest[0] ^= 1;
            try std.testing.expectError(error.Forbidden, damaged.confirm(installed));
            reserved_cfg.enrollment = .{ .reserved = damaged };
            try std.testing.expectError(error.Forbidden, Table.provision(a, io, reserved_path, reserved_cfg));
            reserved_cfg.enrollment = .{ .reserved = reservation };
            try std.testing.expectEqual(reservation.file_id, installed.file_id);
            try std.testing.expect(!std.mem.eql(u8, &reservation.tag, &installed.tag));
            const resumed = try Table.provision(a, io, reserved_path, reserved_cfg);
            try std.testing.expectEqual(installed, try resumed.signedEnrollment(signing));
            resumed.close();
            // A different valid signed reservation for the same schema and
            // keys cannot claim this file. A ready tag cannot reserve an ID.
            const separate = try EnrollmentReservation.create(a, io, cfg.policy, cfg.issuer, null, signing);
            reserved_cfg.enrollment = .{ .reserved = separate };
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, Table.provision(a, io, reserved_path, reserved_cfg));
            reserved_cfg.enrollment = .{ .reserved = .{ .file_id = installed.file_id, .tag = installed.tag, .installed_digest = reservation.installed_digest } };
            try std.testing.expectError(error.Forbidden, Table.provision(a, io, reserved_path, reserved_cfg));
            reserved_cfg.enrollment = .{ .reserved = reservation };
            reserved_cfg.field_keys = null;
            try std.testing.expectError(error.ProtectedFieldKeyRequired, Table.provision(a, io, reserved_path, reserved_cfg));
            var replica_cfg = cfg;
            replica_cfg.policy.proof_binding = .{ .namespace = "medical", .physical_name = "table:7" };
            const replica: Replica = .{ .group = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .metadata_group_id = 1, .group_id = 11, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } }, .store_enrollment = @splat(4) };
            const plan = try EnrollmentReservation.createForOwner(a, io, replica_cfg.policy, cfg.issuer, null, signing, replica);
            replica_cfg.enrollment = .{ .reserved = plan };
            replica_cfg.replica = replica;
            const path_replica = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "replica.aflite" });
            const existing = try Table.provision(a, io, path_replica, replica_cfg);
            const installed_replica = try existing.signedEnrollment(signing);
            existing.close();
            try plan.confirm(installed_replica);
            try installed_replica.verifyForOwner(a, replica_cfg.policy, cfg.issuer, null, signing, replica);
            try std.testing.expectError(error.Forbidden, installed_replica.verify(a, replica_cfg.policy, cfg.issuer, null, signing));
            var replacement = replica;
            replacement.store_enrollment = @splat(5);
            try std.testing.expectError(error.Forbidden, installed_replica.verifyForOwner(a, replica_cfg.policy, cfg.issuer, null, signing, replacement));
            replica_cfg.replica = replacement;
            try std.testing.expectError(error.Forbidden, Table.provision(a, io, path_replica, replica_cfg));
            var another = replica;
            another.group.namespace.range_id += 1;
            try std.testing.expectError(error.Forbidden, installed_replica.verifyForOwner(a, replica_cfg.policy, cfg.issuer, null, signing, another));
            replica_cfg.enrollment = .{ .confirmed = installed_replica.tag };
            replica_cfg.enrolled_file_id = installed_replica.file_id;
            try std.testing.expectError(error.Forbidden, Table.open(a, io, path_replica, replica_cfg, true));
            replica_cfg.replica = replica;
            const position: CommittedPosition = .{ .term = 1, .index = 2, .committed_at_ns = 123 };
            {
                const writer = try Table.open(a, io, path_replica, replica_cfg, false);
                defer writer.close();
                try writer.applyCommitted(position, &.{.{ .key = "replica-row", .document = patient }});
            }
            const reopened_replica = try Table.open(a, io, path_replica, replica_cfg, true);
            defer reopened_replica.close();
            const checkpoint_position: db_types.OrderedApplyReceipt = .{ .term = position.term, .index = position.index };
            const transfer_id: record.Identity = .{ .scope = "antfly/test/replica-transfer", .key = "document-checkpoint", .revision = 1 };
            var wire = std.Io.Writer.Allocating.init(a);
            defer wire.deinit();
            try reopened_replica.exportReplicaRows(signing, checkpoint_position, disk.provider(), transfer_id, &wire.writer);
            try std.testing.expect(std.mem.indexOf(u8, wire.written(), marker) == null);
            var encrypted: std.Io.Reader = .fixed(wire.written());
            const codec = @import("../encrypted_backup.zig");
            var transfer = try codec.Opener.initScoped(a, disk.provider(), &encrypted, transfer_id, 16 * 1024 * 1024);
            defer transfer.deinit(a);
            var decoded = std.Io.Reader.fixed((try transfer.nextFrame()).?);
            const row_len = try decoded.takeInt(u32, .little);
            try std.testing.expectEqualStrings("replica-row", try decoded.take(row_len));
            const version = try decoded.takeInt(u64, .little);
            try std.testing.expect(version != 0);
            try std.testing.expect((try transfer.nextFrame()) == null);
            const snapshot = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "pinned.aflite" });
            try table.copyArchiveSnapshot(signing, snapshot);
            pinned.field_keys = null;
            const restored = try Table.open(a, io, snapshot, pinned, true);
            restored.close();
        }
        const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
        const issue = struct {
            fn token(alloc: A, p: Policy, access: roles.Access, grants: []const []const u8, t: i64) ![]u8 {
                return roles.sign(alloc, signing, "hospital", .{ .principal = "Alice", .roles = grants, .auth_revision = 8 }, p.principalScope(access), t);
            }
        }.token;
        const put = try issue(scratch, policy, .write, &.{"writer"}, now);
        const read = try issue(scratch, policy, .read, &.{"reader"}, now);
        const decrypt = try issue(scratch, policy, .read, &.{ "reader", "clinician" }, now);
        {
            var nested_cfg = cfg;
            nested_cfg.policy.field = "patient.clinical.notes";
            nested_cfg.policy.table_id += 1;
            nested_cfg.policy.table = "records";
            const file = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "records.aflite" });
            const records = try Table.create(a, io, file, nested_cfg);
            defer records.close();
            const author = try issue(scratch, nested_cfg.policy, .write, &.{"writer"}, now);
            const reader = try issue(scratch, nested_cfg.policy, .read, &.{"reader"}, now);
            const doctor = try issue(scratch, nested_cfg.policy, .read, &.{ "reader", "clinician" }, now);
            const input =
                \\{"patient":{"clinical":{"notes":"nested-secret","visits":2}},"public":{"notes":"public"}}
            ;
            try records.put(author, "key", input);
            const stored = (try records.state().connection.db.get(a, "key")).?;
            defer a.free(stored);
            try std.testing.expect(std.mem.indexOf(u8, stored, "nested-secret") == null);
            try std.testing.expect(std.mem.indexOf(u8, stored, envelope_prefix) != null);
            var redacted = (try records.get(a, reader, "key", false)).?;
            defer redacted.deinit(a);
            try std.testing.expectEqualStrings(
                \\{"patient":{"clinical":{"visits":2}},"public":{"notes":"public"}}
            , redacted.bytes);
            try records.patch(author, "key",
                \\[{"op":"$inc","path":"patient.clinical.visits","value":1},{"op":"$set","path":"$.patient.clinical.notes","value":"replacement"}]
            , null);
            inline for (.{
                \\[{"op":"$unset","path":"$.patient"}]
                ,
                \\[{"op":"$set","path":"patient.clinical","value":{"notes":"clear"}}]
                ,
                \\[{"op":"$set","path":"patient.clinical.notes.value","value":"clear"}]
                ,
                \\[{"op":"$set","path":"patient..clinical.notes","value":"clear"}]
                ,
            }) |invalid| try std.testing.expectError(error.UnsupportedProtectedDocument, records.patch(author, "key", invalid, null));
            var recovered = (try records.get(a, doctor, "key", true)).?;
            defer recovered.deinit(a);
            try std.testing.expectEqualStrings(
                \\{"patient":{"clinical":{"notes":"replacement","visits":3}},"public":{"notes":"public"}}
            , recovered.bytes);
        }
        {
            var multi = cfg;
            multi.policy.proof_binding = .{ .namespace = "medical", .physical_name = "table:7" };
            multi.policy.id = @splat(31);
            multi.policy.field = "";
            multi.policy.fields = &.{ "patient.notes", "patient.diagnosis", "account" };
            const file = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "multiple-fields.aflite" });
            const next_file = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "multiple-fields-rekeyed.aflite" });
            const reports = try Table.create(a, io, file, multi);
            defer reports.close();
            const author = try issue(scratch, multi.policy, .write, &.{"writer"}, now);
            const reader = try issue(scratch, multi.policy, .read, &.{"reader"}, now);
            const doctor = try issue(scratch, multi.policy, .read, &.{ "reader", "clinician" }, now);
            const input = "{\"patient\":{\"notes\":\"secret-notes\",\"diagnosis\":\"secret-diagnosis\",\"visits\":2},\"account\":\"secret-account\"}";
            try reports.put(author, "row", input);
            const projected: roles.PinnedRoles = .{
                .principal = "Alice",
                .roles = &.{ "reader", "clinician" },
                .auth_revision = 8,
                .document_projection = &.{ "-patient.diagnosis", "patient.*" },
            };
            const read_scope = multi.policy.principalScope(.read);
            const selected = try roles.sign(scratch, signing, cfg.issuer, projected, read_scope, now);
            try std.testing.expectError(error.InvalidRowPolicyPrincipal, roles.sign(scratch, signing, cfg.issuer, projected, multi.policy.principalScope(.write), now));
            try std.testing.expectError(error.InvalidRowPolicyPrincipal, roles.sign(scratch, signing, cfg.issuer, projected, policy.principalScope(.read), now));
            try std.testing.expectError(error.Forbidden, reports.get(a, selected, "row", false));
            var observed_version: u64 = 0;
            var limited = (try reports.getVersioned(a, selected, "row", true, &observed_version)).?;
            defer limited.deinit(a);
            try std.testing.expect(observed_version != 0);
            try std.testing.expectEqualStrings("{\"patient\":{\"notes\":\"secret-notes\",\"visits\":2}}", limited.bytes);
            var restricted = projected;
            restricted.roles = &.{"reader"};
            const denied = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
            try std.testing.expectError(error.Forbidden, reports.get(a, denied, "row", true));
            {
                var owner_version: u64 = 0;
                var work: DocumentWork = .{};
                const options: Table.PointOptions = .{ .decrypt = true, .reply = .{ .projected = &owner_version }, .work = &work };
                const limits = &reports.state().config.document_limits;
                const initial = limits.*;
                defer limits.* = initial;
                const one_cell = 2 * "secret-notes".len + field_overhead;
                limits.decryption_bytes = one_cell - 1;
                try std.testing.expectError(error.ProtectedReadLimitExceeded, reports.readPoint(a, selected, "row", options));
                try std.testing.expectEqual(@as(usize, 0), work.decrypted_cells);
                try std.testing.expectEqual(@as(u64, 0), owner_version);
                limits.decryption_bytes = one_cell;
                var nested = (try reports.readPoint(a, selected, "row", options)).?;
                defer nested.deinit(a);
                try std.testing.expectEqual(DocumentWork{
                    .primary_lookups = 1,
                    .matched = true,
                    .decryption_bytes = one_cell,
                    .decrypted_cells = 1,
                    .result_bytes = nested.bytes.len,
                }, work);
                try std.testing.expectError(error.ProtectedReadLimitExceeded, reports.readPoint(a, doctor, "row", options));
                try std.testing.expectEqual(@as(usize, 0), work.decrypted_cells);
                limits.* = initial;
                try std.testing.expectEqual(observed_version, owner_version);
                try std.testing.expectEqualStrings(limited.bytes, nested.bytes);
                try std.testing.expectError(error.Forbidden, reports.getProjectedVersioned(a, denied, "row", true, &owner_version));
                try std.testing.expectError(error.Forbidden, reports.getVersioned(a, denied, "row", false, &owner_version));

                // A signed public projection never confers decrypt authority,
                // even if the caller flips the flag after grant issuance.
                restricted.document_projection = &.{ "account", "account" };
                const only_private = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
                var empty = (try reports.getProjectedVersioned(a, only_private, "row", false, &owner_version)).?;
                defer empty.deinit(a);
                try std.testing.expectEqualStrings("{}", empty.bytes);
                try std.testing.expectError(error.Forbidden, reports.getProjectedVersioned(a, only_private, "row", true, &owner_version));
                try std.testing.expectEqual(observed_version, owner_version);

                // Without a field provider, a decrypting reader can still
                // select public leaves. Private siblings must stay unopened.
                const state = reports.state();
                const provider = state.config.field_keys;
                state.config.field_keys = null;
                defer state.config.field_keys = provider;
                restricted = projected;
                restricted.document_projection = &.{ "patient.visits", "patient.visits" };
                const visits = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
                limits.decryption_bytes = 0;
                var plain = (try reports.readPoint(a, visits, "row", options)).?;
                try std.testing.expect(work.matched);
                try std.testing.expectEqual(@as(usize, 0), work.decrypted_cells);
                try std.testing.expectEqual(@as(usize, 0), work.decryption_bytes);
                defer plain.deinit(a);
                try std.testing.expectEqualStrings("{\"patient\":{\"visits\":2}}", plain.bytes);
                try std.testing.expectError(error.ProtectedReadLimitExceeded, reports.readPoint(a, selected, "row", options));
                limits.* = initial;
                try std.testing.expectError(error.ProtectedFieldKeyRequired, reports.getProjectedVersioned(a, selected, "row", true, &owner_version));
                limits.decryption_bytes = 0;
                try std.testing.expectEqual(observed_version, owner_version);

                // The filter uses a public sibling omitted from the projection.
                // Nonmatches need no key and must not publish the row version.
                restricted.document_projection = &.{"account"};
                for ([_][]const u8{
                    "{\"term\":{\"patient.visits\":3}}",
                    "{\"term\":{\"patient.visits\":\"2\"}}",
                    "{\"term\":{\"absent\":true}}",
                }) |nonmatch| {
                    restricted.document_filter_json = nonmatch;
                    const filtered = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
                    owner_version = 0;
                    try std.testing.expect((try reports.readPoint(a, filtered, "row", options)) == null);
                    try std.testing.expectEqual(DocumentWork{ .primary_lookups = 1 }, work);
                    try std.testing.expectEqual(@as(u64, 0), owner_version);
                    // No non-projecting entry point may drop a signed filter.
                    try std.testing.expectError(error.Forbidden, reports.get(a, filtered, "row", true));
                    try std.testing.expectError(error.Forbidden, reports.getVersioned(a, filtered, "row", true, &owner_version));
                }
                restricted.document_filter_json = "{\"term\":{\"path\":\"patient.visits\",\"value\":2}}";
                const match = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
                try std.testing.expectError(error.ProtectedReadLimitExceeded, reports.readPoint(a, match, "row", options));
                limits.* = initial;
                try std.testing.expectError(error.ProtectedFieldKeyRequired, reports.getProjectedVersioned(a, match, "row", true, &owner_version));
                try std.testing.expectEqual(@as(u64, 0), owner_version);
            }
            restricted = projected;
            restricted.document_projection = &.{};
            restricted.document_filter_json = "{\"term\":{\"path\":\"patient.visits\",\"value\":2}}";
            const matching = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
            var all_fields = (try reports.getProjectedVersioned(a, matching, "row", true, &observed_version)).?;
            defer all_fields.deinit(a);
            try std.testing.expectEqualStrings(input, all_fields.bytes);
            for ([_][]const u8{
                "{\"term\":{\"patient\":\"x\"}}",
                "{\"term\":{\"patient.notes\":\"x\"}}",
                "{\"term\":{\"account.part\":\"x\"}}",
                "{\"conjuncts\":[{\"term\":{\"absent\":true}},{\"term\":{\"account\":1}}]}",
                "{\"term\":{\"path\":\"account\",\"path\":\"patient.visits\",\"value\":2}}",
            }) |forbidden| {
                restricted.document_filter_json = forbidden;
                const proof = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);
                try std.testing.expectError(error.Forbidden, reports.getProjectedVersioned(a, proof, "missing", true, &observed_version));
                try std.testing.expectError(error.Forbidden, reports.getProjectedVersioned(a, proof, "row", true, &observed_version));
            }
            {
                const state = reports.state();
                const grant = try state.admit(doctor, .read, true);
                const nonmatch = try document_filter.Plan.bind(a, "{\"term\":{\"patient.visits\":3}}", multi.policy);
                revision.store(9, .release);
                defer revision.store(8, .release);
                var memory: QueryBudget = .{ .backing = a, .limit = max_document };
                var work: DocumentWork = .{};
                try std.testing.expectError(error.Forbidden, Table.readDocument(state, &memory, .{
                    .grant = grant,
                    .version = &observed_version,
                    .filter = nonmatch,
                    .work = &work,
                }, "row"));
                try std.testing.expectEqual(DocumentWork{}, work);
                try std.testing.expectError(error.Forbidden, reports.getProjectedVersioned(a, matching, "row", true, &observed_version));
            }
            restricted = projected;
            restricted.document_projection = &.{"-patient"};
            const account_only = try roles.sign(scratch, signing, cfg.issuer, restricted, read_scope, now);

            try std.testing.expectError(error.ProtectedFieldRequired, reports.put(author, "row", "{\"patient\":{\"notes\":\"incomplete\"},\"account\":\"replacement\"}"));
            var public = (try reports.get(a, reader, "row", false)).?;
            defer public.deinit(a);
            try std.testing.expectEqualStrings("{\"patient\":{\"visits\":2}}", public.bytes);
            try std.testing.expectError(error.Forbidden, reports.get(a, reader, "row", true));
            try std.testing.expectError(error.UnsupportedProtectedDocument, reports.patch(author, "row", "[{\"op\":\"$unset\",\"path\":\"patient\"}]", null));
            try reports.patch(author, "row",
                \\[{"op":"$set","path":"patient.diagnosis","value":"updated-diagnosis"},{"op":"$set","path":"account","value":"updated-account"},{"op":"$inc","path":"patient.visits","value":1}]
            , null);
            var clear = (try reports.get(a, doctor, "row", true)).?;
            defer clear.deinit(a);
            try std.testing.expectEqualStrings("{\"patient\":{\"notes\":\"secret-notes\",\"diagnosis\":\"updated-diagnosis\",\"visits\":3},\"account\":\"updated-account\"}", clear.bytes);
            const successor = try Table.create(a, io, next_file, multi);
            defer successor.close();
            const successor_id = try successor.confirmEnrollment(signing);
            try reports.fieldRekeyFence(signing, successor_id, .install);
            try std.testing.expect((try reports.copyFieldRekeyPage(successor, signing, 8)).complete);
            var restored = (try successor.get(a, doctor, "row", true)).?;
            defer restored.deinit(a);
            try std.testing.expectEqualStrings(clear.bytes, restored.bytes);
            const stored = (try reports.state().connection.db.get(a, "row")).?;
            defer a.free(stored);
            try std.testing.expect(std.mem.indexOf(u8, stored, "secret-notes") == null);
            try std.testing.expect(std.mem.indexOf(u8, stored, "updated-diagnosis") == null);
            try std.testing.expect(std.mem.indexOf(u8, stored, "updated-account") == null);
            var corrupt = try parseDocument(a, stored, 2 * max_document, true);
            defer corrupt.deinit();
            const left = locateField(&corrupt.value, "patient.notes").?.value;
            const right = locateField(&corrupt.value, "patient.diagnosis").?.value;
            std.mem.swap(std.json.Value, left, right);
            const swapped = try std.json.Stringify.valueAlloc(a, corrupt.value, .{});
            defer a.free(swapped);
            try reports.state().connection.db.batch(.{ .writes = &.{.{ .key = "row", .value = swapped }}, .sync_level = .write });
            // Both swapped leaves have the same decrypt role as account.
            // Only a pre-decryption projection can still read account.
            var account = (try reports.get(a, account_only, "row", true)).?;
            defer account.deinit(a);
            try std.testing.expectEqualStrings("{\"patient\":{\"visits\":3},\"account\":\"updated-account\"}", account.bytes);
            var full_version: u64 = 0;
            var versioned = (try reports.getVersioned(a, account_only, "row", true, &full_version)).?;
            defer versioned.deinit(a);
            try std.testing.expectEqualStrings(account.bytes, versioned.bytes);
            var narrowed = (try reports.getProjectedVersioned(a, account_only, "row", true, &observed_version)).?;
            defer narrowed.deinit(a);
            try std.testing.expectEqualStrings("{\"account\":\"updated-account\"}", narrowed.bytes);
            try std.testing.expectEqual(full_version, observed_version);
            try std.testing.expectError(error.AuthenticationFailed, reports.getProjectedVersioned(a, selected, "row", true, &observed_version));
            try std.testing.expectError(error.AuthenticationFailed, reports.get(a, selected, "row", true));
            try std.testing.expectError(error.AuthenticationFailed, reports.get(a, doctor, "row", true));
        }
        try table.put(put, "one", patient);
        {
            const database = &table.state().connection.db;
            var hashed = (try database.lookup(a, "one", .{ .include_primary_digest = true })).?;
            defer hashed.deinit(a);
            var versioned = (try database.lookup(a, "one", .{ .include_primary_version = true })).?;
            defer versioned.deinit(a);
            try std.testing.expect(hashed.expected_content_digest != null);
            try std.testing.expect(versioned.expected_content_digest == null);
            try std.testing.expectEqual(hashed.version, versioned.version);
            try std.testing.expectEqualSlices(u8, hashed.json, versioned.json);
        }
        const pair: []const Table.Mutation = &.{ .{ .key = "two", .document = patient }, .{ .key = "three", .document = patient } };
        try std.testing.expectError(error.Forbidden, table.batch(read, pair));
        try table.batch(put, pair);
        {
            const unrelated_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "unrelated-rows.aflite" });
            {
                const unrelated = try Table.create(a, io, unrelated_path, cfg);
                defer unrelated.close();
                try unrelated.put(put, "not-in-source", patient);
                const unrelated_id = try unrelated.confirmEnrollment(signing);
                try table.fieldRekeyFence(signing, unrelated_id, .install);
                try std.testing.expectError(error.InvalidProtectedFieldPolicy, table.copyFieldRekeyPage(unrelated, signing, 8));
                try table.fieldRekeyFence(signing, unrelated_id, .release);
            }
            const next_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "field-rekey.aflite" });
            const newer = try Table.create(a, io, next_path, cfg);
            const successor = try newer.confirmEnrollment(signing);
            const resume_cfg = try testEnrolledConfig(cfg, newer);
            {
                defer newer.close();
                try std.testing.expectError(error.Forbidden, table.copyFieldRekeyPage(newer, read, 1));
                try std.testing.expectError(error.InvalidProtectedFieldPolicy, table.copyFieldRekeyPage(table, signing, 1));
                try std.testing.expectError(error.SourceFileChanged, table.copyFieldRekeyPage(newer, signing, 1));
                const wrong_successor: [16]u8 = @splat(0x71);
                try table.fieldRekeyFence(signing, wrong_successor, .install);
                try std.testing.expectError(error.SourceFileChanged, table.copyFieldRekeyPage(newer, signing, 1));
                try table.fieldRekeyFence(signing, wrong_successor, .release);
                try table.fieldRekeyFence(signing, successor, .install);
                table.state().rekey_fence_sync_pending = true;
                try std.testing.expectError(error.SourceFileChanged, table.copyFieldRekeyPage(newer, signing, 1));
                try table.fieldRekeyFence(signing, successor, .install);
                try std.testing.expect(!table.state().rekey_fence_sync_pending);
                // The row commit survived but the progress record did not.
                var partial: Table.RekeyBatch = .{ .alloc = a, .target = newer.state(), .work = .{} };
                defer partial.deinit();
                try Table.copyRekeyRow(table.state(), &partial, "one", false);
                try partial.flush();
                const page = try table.copyFieldRekeyPage(newer, signing, 1);
                try std.testing.expectEqual(@as(u64, 1), page.rows_copied);
                try std.testing.expectError(error.FileBusy, table.batch(put, pair));
                try std.testing.expectError(error.FileBusy, table.rewrapFieldKey(signing, "replacement"));
                try std.testing.expectError(error.FileBusy, table.patch(put, "one", "[{\"op\":\"$set\",\"path\":\"notes\",\"value\":\"changed\"}]", null));
                try std.testing.expect(!page.complete);
            }
            const resumed = try Table.open(a, io, next_path, resume_cfg, false);
            defer resumed.close();
            try std.testing.expectError(error.SourceFileChanged, table.advanceFieldRekey(resumed, signing, 2, .{ .sealed_rows = 1 }, .{}));
            const expired: CopyWork = .{ .deadline = .{ .io = io, .ns = std.math.minInt(i96) } };
            try std.testing.expectError(error.Canceled, Table.migrationDigest(io, next_path, expired));
            try std.testing.expectError(error.Canceled, table.advanceFieldRekey(resumed, signing, 2, .{ .after_rows = 1 }, expired));
            // The committed prefix remains replayable after a deadline.
            const replay = try table.advanceFieldRekey(resumed, signing, 1, .{ .after_rows = 0 }, .{});
            try std.testing.expect(!replay.complete and replay.rows_copied == 1);
            try std.testing.expectError(error.SourceFileChanged, table.advanceFieldRekey(resumed, signing, 1, .{ .after_rows = 2 }, .{}));
            const final = try table.advanceFieldRekey(resumed, signing, 2, .{ .after_rows = 1 }, .{});
            try std.testing.expectEqual(final, try table.advanceFieldRekey(resumed, signing, 2, .{ .after_rows = 1 }, .{}));
            try std.testing.expectError(error.SourceFileChanged, table.advanceFieldRekey(resumed, signing, 2, .{ .after_rows = 0 }, .{}));
            try std.testing.expect(final.complete);
            try std.testing.expectEqual(@as(u64, 3), final.rows_copied);
            try std.testing.expectEqual(final, try table.copyFieldRekeyPage(resumed, signing, 2));
            try std.testing.expectError(error.SourceFileChanged, table.advanceFieldRekey(resumed, signing, 2, .{ .sealed_rows = 2 }, .{}));
            try std.testing.expectEqual(final, try table.advanceFieldRekey(resumed, signing, 2, .{ .sealed_rows = 3 }, .{}));
            try table.fieldRekeyFence(signing, successor, .release);
            try std.testing.expectError(error.SourceFileChanged, table.copyFieldRekeyPage(resumed, signing, 2));
            var original_version: u64 = 0;
            var copied_version: u64 = 0;
            var original = (try table.getVersioned(a, decrypt, "one", true, &original_version)).?;
            defer original.deinit(a);
            var recovered = (try resumed.getVersioned(a, decrypt, "one", true, &copied_version)).?;
            defer recovered.deinit(a);
            try std.testing.expectEqual(original_version, copied_version);
            try std.testing.expectEqualSlices(u8, original.bytes, recovered.bytes);
            try std.testing.expect(!std.mem.eql(u8, try table.state().secret(), try resumed.state().secret()));
        }

        const raw_two = (try table.state().connection.db.get(scratch, "two")).?;
        const raw_three = (try table.state().connection.db.get(scratch, "three")).?;
        try std.testing.expect(!std.mem.eql(u8, raw_two, raw_three));
        try std.testing.expect(std.mem.indexOf(u8, raw_two, marker) == null);
        try std.testing.expectError(error.ProtectedFieldRequired, table.batch(put, &.{ .{ .key = "two", .document = null }, .{ .key = "four", .document = patient }, .{ .key = "five", .document = "{}" } }));
        try std.testing.expectError(error.InvalidProtectedDocumentKey, table.batch(put, &.{ .{ .key = "two", .document = null }, .{ .key = "two", .document = patient } }));
        try std.testing.expectEqualStrings(raw_two, (try table.state().connection.db.get(scratch, "two")).?);
        try std.testing.expect((try table.get(a, read, "four", false)) == null);
        try table.batch(put, &.{ .{ .key = "two", .document = null }, .{ .key = "four", .document = patient } });
        try std.testing.expect((try table.get(a, read, "two", false)) == null);
        var fourth = (try table.get(a, decrypt, "four", true)).?;
        defer fourth.deinit(a);
        try std.testing.expectEqualStrings(patient, fourth.bytes);
        var before_version: u64 = undefined;
        var before = (try table.getVersioned(a, read, "four", false, &before_version)).?;
        defer before.deinit(a);
        const pre = try std.json.parseFromSliceLeaky(std.json.Value, scratch, (try table.state().connection.db.get(scratch, "four")).?, .{});
        const mutation = "[{\"op\":\"$set\",\"path\":\"$.visits\",\"value\":2},{\"op\":\"$inc\",\"path\":\"visits\",\"value\":1}]";
        try table.patch(put, "four", mutation, before_version);
        const post = try std.json.parseFromSliceLeaky(std.json.Value, scratch, (try table.state().connection.db.get(scratch, "four")).?, .{});
        try std.testing.expectEqualStrings(pre.object.get("notes").?.string, post.object.get("notes").?.string);
        try std.testing.expectEqual(@as(i64, 3), post.object.get("visits").?.integer);
        try std.testing.expectError(error.VersionConflict, table.patch(put, "four", mutation, before_version));
        try std.testing.expectError(error.Forbidden, table.patch(read, "four", mutation, null));
        try std.testing.expectError(error.UnsupportedProtectedDocument, table.patch(put, "four", "[{\"op\":\"$unset\",\"path\":\"notes\"}]", null));
        try table.patch(put, "absent", mutation, null);
        try std.testing.expect((try table.get(a, read, "absent", false)) == null);
        try table.patch(put, "four", "[{\"op\":\"$set\",\"path\":\"notes\",\"value\":\"replacement\"}]", null);
        var after_version: u64 = undefined;
        var after = (try table.getVersioned(a, decrypt, "four", true, &after_version)).?;
        defer after.deinit(a);
        try std.testing.expect(before_version != after_version);
        try std.testing.expect(std.mem.indexOf(u8, after.bytes, "replacement") != null);
        const stored_patch = (try table.state().connection.db.get(scratch, "four")).?;
        try std.testing.expect(std.mem.indexOf(u8, stored_patch, "replacement") == null);
        const raw = (try table.state().connection.db.get(scratch, "one")).?;
        try std.testing.expect(std.mem.indexOf(u8, raw, marker) == null);
        try table.put(put, "one", patient);
        const again = (try table.state().connection.db.get(scratch, "one")).?;
        try std.testing.expect(!std.mem.eql(u8, raw, again));
        var public = (try table.get(a, read, "one", false)).?;
        defer public.deinit(a);
        try std.testing.expectEqualStrings("{\"name\":\"Public\"}", public.bytes);
        try std.testing.expectError(error.Forbidden, table.get(a, read, "one", true));
        try std.testing.expectError(error.Forbidden, table.put(read, "two", patient));
        var clear = (try table.get(a, decrypt, "one", true)).?;
        defer clear.deinit(a);
        try std.testing.expectEqualStrings(patient, clear.bytes);
        try std.testing.expectError(error.UnsupportedProtectedDocument, table.put(put, "two", "{\"items\":[],\"notes\":\"x\"}"));
        try std.testing.expectError(error.ProtectedFieldRequired, table.put(put, "two", "{\"name\":\"Missing\"}"));
        var other = policy;
        other.table_id += 1;
        const other_token = try issue(scratch, other, .read, &.{ "reader", "clinician" }, now);
        try std.testing.expectError(error.Forbidden, table.get(a, other_token, "one", true));
        // The test can inspect the real row beneath the role API. Even a
        // transplanted ciphertext in a genuine stored document cannot open.
        try table.state().connection.db.batch(.{ .writes = &.{.{ .key = "two", .value = raw }}, .sync_level = .write });
        try std.testing.expectError(error.AuthenticationFailed, table.get(a, decrypt, "two", true));
        try table.delete(put, "two");
        try std.testing.expect((try table.get(a, decrypt, "two", true)) == null);
        // Replay the admitted read across a revision change between admission
        // and the miss. Neither variant can report absence or set a version.
        const before_revoke = try table.state().admit(decrypt, .read, true);
        var absent_version: u64 = 77;
        try std.testing.expect((try table.getVersioned(a, decrypt, "two", true, &absent_version)) == null);
        revision.store(9, .release);
        var memory: QueryBudget = .{ .backing = a, .limit = max_document };
        var work: DocumentWork = .{};
        try std.testing.expectError(error.Forbidden, Table.readDocument(table.state(), &memory, .{ .grant = before_revoke, .work = &work }, "two"));
        try std.testing.expectError(error.Forbidden, Table.readDocument(table.state(), &memory, .{
            .grant = before_revoke,
            .version = &absent_version,
            .fields = &.{"name"},
            .work = &work,
        }, "two"));
        try std.testing.expectEqual(@as(u64, 77), absent_version);
        try std.testing.expectError(error.Forbidden, table.get(a, decrypt, "one", true));
        revision.store(8, .release);
    }
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(64 << 20));
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    try tmp.dir.writeFile(io, .{ .sub_path = "restored.aflite", .data = bytes });
    const copy = try tmp.dir.realPathFileAlloc(io, "restored.aflite", scratch);
    try std.testing.expectError(error.LiteFileKeyRequired, db.Connection.open(a, copy, .query_readonly));
    try std.testing.expectError(error.Unavailable, db.Connection.openWithOptions(a, copy, .query_readonly, .{ .file_key_provider = disk.provider() }));
    const stage = @import("antfly_source_root").antfly_sources.lite_restore_staging;
    try std.testing.expectError(error.Unavailable, stage.stageAfliteRestoreBackupWithOptions(a, copy, "patients", "retained", "file:///unused", .{ .file_key_provider = disk.provider(), .staging_dir = std.fs.path.dirname(copy) }));
    var wrong = enrolled;
    wrong.policy.decrypt_role = "reader2";
    try std.testing.expectError(error.Forbidden, Table.open(a, io, copy, wrong, true));
    var public_cfg = enrolled;
    public_cfg.field_keys = null;
    const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
    const token = try roles.sign(scratch, signing, "hospital", .{ .principal = "Alice", .roles = &.{ "reader", "clinician" }, .auth_revision = 8 }, policy.principalScope(.read), now);
    const author = try roles.sign(scratch, signing, "hospital", .{ .principal = "Alice", .roles = &.{"writer"}, .auth_revision = 8 }, policy.principalScope(.write), now);
    // The file owner must stop as soon as a key provider returns to a
    // canceled request. An invalid envelope distinguishes an early stop
    // from cancellation detected only after attempting decryption.
    for ([_]bool{ false, true }) |invalid_envelope| {
        var resolved = std.atomic.Value(u64).init(0);
        var probe: RevokingProvider = .{ .inner = enrolled.field_keys.?, .counter = &resolved };
        var guarded = enrolled;
        guarded.field_keys = .{ .ptr = &probe, .vtable = &.{ .wrap = RevokingProvider.wrap, .unwrap = RevokingProvider.unwrap } };
        const restored = try Table.open(a, io, copy, guarded, true);
        defer restored.close();
        var version: u64 = 77;
        const expired: RequestContext = .{ .deadline_ns = 0 };
        try std.testing.expectError(error.DeadlineExceeded, restored.getProjectedVersionedControlled(a, token, "missing", true, &version, &expired));
        try std.testing.expectEqual(@as(usize, 0), probe.calls);
        const stop_on_key: RequestContext = .{ .cancellation = .{ .ptr = &resolved, .is_cancelled_fn = struct {
            fn stopped(raw: *const anyopaque) bool {
                const calls: *const std.atomic.Value(u64) = @ptrCast(@alignCast(raw));
                return calls.load(.acquire) != 0;
            }
        }.stopped } };
        if (invalid_envelope) {
            const state = restored.state();
            const grant = try state.admit(token, .read, true);
            var work: DocumentWork = .{};
            var memory: QueryBudget = .{ .backing = a, .limit = max_document, .erase_on_free = true };
            const plan: Table.DocumentPlan = .{ .grant = grant, .work = &work, .context = &stop_on_key };
            try std.testing.expectError(error.CorruptInput, Table.revealDocument(state, &memory, plan, "one", "{\"notes\":\"invalid\"}"));
            try std.testing.expectEqual(@as(usize, 0), probe.calls);
            // Admit a correctly framed record with an invalid tag. The
            // cancellation after key resolution must still win over AEAD.
            const invalid: [field_overhead + 1]u8 = @splat(0);
            var encoded: [std.base64.standard.Encoder.calcSize(invalid.len)]u8 = undefined;
            _ = std.base64.standard.Encoder.encode(&encoded, &invalid);
            var malformed: [128]u8 = undefined;
            const stored = try std.fmt.bufPrint(&malformed, "{{\"notes\":\"{s}{s}\"}}", .{ envelope_prefix, &encoded });
            try std.testing.expectError(error.Canceled, Table.revealDocument(state, &memory, plan, "one", stored));
            try std.testing.expectEqual(@as(usize, 0), work.decrypted_cells);
        } else {
            try std.testing.expectError(error.Canceled, restored.getProjectedVersionedControlled(a, token, "one", true, &version, &stop_on_key));
        }
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expectEqual(@as(u64, 77), version);
        try std.testing.expectError(error.Canceled, restored.getControlled(a, token, "missing", true, &stop_on_key));
        var fresh = (try restored.getProjectedVersioned(a, token, "one", true, &version)).?;
        defer fresh.deinit(a);
        try std.testing.expectEqualStrings(patient, fresh.bytes);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
    }
    {
        var probe: RevokingProvider = .{ .inner = enrolled.field_keys.?, .counter = &revision };
        var guarded = enrolled;
        guarded.field_keys = .{ .ptr = &probe, .vtable = &.{ .wrap = RevokingProvider.wrap, .unwrap = RevokingProvider.unwrap } };
        const restored = try Table.open(a, io, copy, guarded, true);
        defer restored.close();
        defer revision.store(8, .release);
        var version: u64 = 0;
        try std.testing.expectError(error.Forbidden, restored.getVersioned(a, token, "one", true, &version));
        try std.testing.expectEqual(@as(u64, 0), version);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expectError(error.Forbidden, restored.get(a, token, "one", true));
    }
    {
        const restored = try Table.open(a, io, copy, public_cfg, true);
        defer restored.close();
        var visible = (try restored.get(a, token, "one", false)).?;
        defer visible.deinit(a);
        try std.testing.expectEqualStrings("{\"name\":\"Public\"}", visible.bytes);
        try std.testing.expectError(error.ProtectedFieldKeyRequired, restored.get(a, token, "one", true));
        try std.testing.expectError(error.ReadOnly, restored.delete(author, "one"));
    }
    const next = "{\"name\":\"New patient\",\"notes\":\"unrelated\"}";
    {
        const resumed = try Table.open(a, io, copy, enrolled, false);
        defer resumed.close();
        var cold = (try resumed.get(a, token, "one", true)).?;
        defer cold.deinit(a);
        try std.testing.expectEqualStrings(patient, cold.bytes);
        try resumed.delete(author, "one");
        try std.testing.expect((try resumed.get(a, token, "one", true)) == null);
        try resumed.put(author, "one", next);
        var reinserted = (try resumed.get(a, token, "one", true)).?;
        defer reinserted.deinit(a);
        try std.testing.expectEqualStrings(next, reinserted.bytes);
        const raw_before = (try resumed.state().connection.db.get(scratch, "one")).?;
        try tmp.dir.writeFile(io, .{ .sub_path = "value.json", .data =
            \\{"active":"field2","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},{"id":"field2","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
        });
        try std.testing.expectError(error.InvalidArgument, resumed.rewrapFieldKey(signing, "not-active"));
        const expired: CopyWork = .{ .deadline = .{ .io = io, .ns = std.math.minInt(i96) } };
        try std.testing.expectError(error.Canceled, resumed.rewrapFieldKeyTo(signing, enrolled.field_keys.?, "field2", expired));
        try std.testing.expectEqualStrings("field", resumed.state().field_dependency.?.key_id);
        try std.testing.expect(try resumed.rewrapFieldKey(signing, "field2"));
        try std.testing.expectEqualStrings("field2", resumed.state().field_dependency.?.key_id);
        const raw_after = (try resumed.state().connection.db.get(scratch, "one")).?;
        try std.testing.expectEqualSlices(u8, raw_before, raw_after);
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "value.json", .data =
        \\{"active":"field2","keys":[{"id":"field2","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const rotated = try Table.open(a, io, copy, enrolled, false);
    defer rotated.close();
    try std.testing.expect(!try rotated.rewrapFieldKey(signing, "field2"));
    try std.testing.expectEqualStrings("field2", rotated.state().field_dependency.?.key_id);
    var recovered = (try rotated.get(a, token, "one", true)).?;
    defer recovered.deinit(a);
    try std.testing.expectEqualStrings(next, recovered.bytes);
    const rotated_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "isolated.aflite" });
    try std.testing.expect(try rotated.fileUsesWrappingKey(signing, "disk"));
    try std.testing.expect(!try rotated.fileUsesWrappingKey(signing, "different"));
    try std.testing.expectError(error.Forbidden, rotated.fileUsesWrappingKey(token, "disk"));
    try tmp.dir.writeFile(io, .{ .sub_path = "recovery.json", .data =
        \\{"active":"recovery","keys":[{"id":"recovery","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]}
    });
    var recovery_disk = Keyring{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "recovery.json", scratch) };
    try std.testing.expectError(error.Forbidden, rotated.copyRewrappedFile(token, rotated_path, recovery_disk.provider(), "recovery"));
    try std.testing.expectError(error.InvalidArgument, rotated.copyRewrappedFile(signing, rotated_path, recovery_disk.provider(), "wrong"));
    const stopped: CopyWork = .{ .deadline = .{ .io = io, .ns = std.math.minInt(i96) } };
    try std.testing.expectError(error.Canceled, rotated.copyRewrappedFileWithWork(signing, rotated_path, recovery_disk.provider(), "recovery", 1, stopped));
    try std.testing.expectError(error.LiteStorageBudgetExceeded, rotated.copyRewrappedFileWithWork(signing, rotated_path, recovery_disk.provider(), "recovery", 1, .{}));
    try std.testing.expectError(error.Canceled, rotated.verifyFileIntegrity(signing, stopped));
    try std.testing.expectError(error.Forbidden, rotated.verifyFileIntegrity(token, .{}));
    const report = try rotated.copyRewrappedFile(signing, rotated_path, recovery_disk.provider(), "recovery");
    try std.testing.expect(report.page_count > 0);
    try std.testing.expectError(error.PathAlreadyExists, rotated.copyRewrappedFile(signing, rotated_path, recovery_disk.provider(), "recovery"));
    try std.testing.expectError(error.Unavailable, Table.open(a, io, rotated_path, enrolled, true));
    var copied_cfg = enrolled;
    copied_cfg.file_keys = recovery_disk.provider();
    const recopy = try Table.open(a, io, rotated_path, copied_cfg, true);
    defer recopy.close();
    try std.testing.expect(try recopy.fileUsesWrappingKey(signing, "recovery"));
    try recopy.verifyFileIntegrity(signing, .{});
    var after_copy = (try recopy.get(a, token, "one", true)).?;
    defer after_copy.deinit(a);
    try std.testing.expectEqualStrings(next, after_copy.bytes);
    const archive_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "archive.aflite" });
    try std.testing.expectError(error.Forbidden, recopy.copyArchiveSnapshot(token, archive_path));
    try recopy.copyArchiveSnapshot(signing, archive_path);
    try std.testing.expectError(error.PathAlreadyExists, recopy.copyArchiveSnapshot(signing, archive_path));
    {
        const archived = try Table.open(a, io, archive_path, copied_cfg, true);
        defer archived.close();
        try archived.verifyArchiveAccess(signing);
        var archived_row = (try archived.get(a, token, "one", true)).?;
        defer archived_row.deinit(a);
        try std.testing.expectEqualStrings(next, archived_row.bytes);
    }
    var missing_historical_field_key = copied_cfg;
    missing_historical_field_key.field_keys = disk.provider();
    const unusable = try Table.open(a, io, archive_path, missing_historical_field_key, true);
    defer unusable.close();
    try std.testing.expectError(error.Unavailable, unusable.verifyArchiveAccess(signing));
    const refused_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "refused.aflite" });
    try std.testing.expectError(error.Unavailable, unusable.copyArchiveSnapshot(signing, refused_path));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, refused_path, .{}));
}

test "protected Lite relational columns and public indexes enforce live SQL grants" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "disk", .data =
        \\{"active":"disk","keys":[{"id":"disk","cipher":"aes256-gcm","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "private", .data =
        \\{"active":"private","keys":[{"id":"private","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var disk: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "disk", scratch) };
    var field: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "private", scratch) };
    const path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "typed.aflite" });
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"by_visits","keys":[{"column":"visits"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"visits":{"type":"integer"},"notes":{"type":"blob"}},"required":["visits","notes"],"additionalProperties":false}}}}
    ;
    const rdr = "11111111111111111111111111111111";
    const wr = "22222222222222222222222222222222";
    const priv = "33333333333333333333333333333333";
    const alias = @import("../../system_catalog/privileges.zig").role_alias_prefix;
    const policy: Policy = .{ .id = @splat(12), .database = "test", .table = "vitals", .table_id = 8, .field = "notes", .generation = 1, .catalog_epoch = 4, .read_role = rdr, .write_role = wr, .decrypt_role = priv };
    var revision: std.atomic.Value(u64) = .init(7);
    var epoch: std.atomic.Value(u64) = .init(policy.catalog_epoch);
    const cfg: Config = .{ .sql_catalog_epoch = &epoch, .policy = policy, .issuer = "hospital", .signing_secret = "11111111111111111111111111111111", .auth_revision = &revision, .file_keys = disk.provider(), .field_keys = field.provider() };
    const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
    const author = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "alice", .roles = &.{alias ++ wr}, .sql_roles = &.{wr}, .auth_revision = 7 }, policy.principalScope(.write), now);
    const doctor = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "alice", .roles = &.{ alias ++ rdr, alias ++ priv }, .sql_roles = &.{ rdr, priv }, .auth_revision = 7 }, policy.principalScope(.read), now);
    const reader = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "bob", .roles = &.{alias ++ rdr}, .sql_roles = &.{rdr}, .auth_revision = 7 }, policy.principalScope(.read), now);
    const native = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "native", .roles = &.{ rdr, priv }, .auth_revision = 7 }, policy.principalScope(.read), now);
    {
        const multi_schema =
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"visits":{"type":"integer"},"notes":{"type":"blob"},"attachment":{"type":"blob"}},"required":["visits","notes","attachment"],"additionalProperties":false}}}}
        ;
        const multi_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "multi.aflite" });
        var multi = cfg;
        multi.policy.field = "";
        multi.policy.fields = &.{ "attachment", "notes" };
        const notes_reader = "44444444444444444444444444444444";
        multi.policy.decrypt_role = "";
        multi.policy.decrypt_roles = &.{ priv, notes_reader };
        const both = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
            .principal = "alice",
            .roles = &.{ alias ++ rdr, alias ++ priv, alias ++ notes_reader },
            .sql_roles = &.{ rdr, priv, notes_reader },
            .auth_revision = 7,
        }, multi.policy.principalScope(.read), now);
        const payload = try column_values.encode(scratch, multi.policy.fields, &.{ "", "private-binary\x00\xff" });
        {
            var shared = cfg;
            shared.policy.field = "";
            shared.policy.fields = multi.policy.fields;
            shared.policy.proof_binding = .{ .namespace = "public", .physical_name = "table:8" };
            const shared_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "shared.aflite" });
            const enrolled = try ColumnTable.create(a, io, shared_path, shared, multi_schema);
            defer enrolled.close();
            const write = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "alice", .roles = &.{alias ++ wr}, .sql_roles = &.{wr}, .auth_revision = 7 }, shared.policy.principalScope(.write), now);
            try enrolled.insert(write, "row", "{\"visits\":3}", payload);
            const scoped = shared.policy.principalScope(.read);
            var claims: roles.PinnedRoles = .{
                .principal = "alice",
                .roles = &.{ alias ++ rdr, alias ++ priv },
                .sql_roles = &.{ rdr, priv },
                .auth_revision = 7,
                .sql_projection = 1,
            };
            const first = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, claims, scoped, now);
            var limited = (try enrolled.get(a, first, "row", true)).?;
            defer limited.deinit(a);
            try std.testing.expectEqualSlices(u8, try column_values.encode(scratch, &.{"attachment"}, &.{""}), limited.private_value.?.bytes);
            try std.testing.expectError(error.Forbidden, enrolled.openRange(first, .{ .private_columns = &.{"notes"} }));
            try std.testing.expectError(error.UnknownColumn, enrolled.queryProtected(a, first, "SELECT visits FROM vitals WHERE octet_length(notes) > 0", &.{}));
            var first_result = try enrolled.queryProtected(a, first, "SELECT octet_length(attachment) FROM vitals WHERE visits = 3 AND attachment IS NOT NULL", &.{});
            defer first_result.deinit();
            try std.testing.expectEqual(@as(usize, 1), first_result.output.rows.len);
            try std.testing.expectEqualStrings("0", first_result.output.rows[0][0].string);
            const cursor = try enrolled.openRange(first, .{ .private_columns = &.{"attachment"} });
            defer cursor.close();
            claims.sql_projection = 2;
            const second = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, claims, scoped, now);
            try std.testing.expectError(error.Forbidden, cursor.next(a, second, .{ .rows = 1 }));
            var page = try cursor.next(a, first, .{ .rows = 1 });
            defer page.deinit(a);
            try std.testing.expectEqual(@as(usize, 1), page.rows.len);
            claims.sql_projection = 5;
            const invalid = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, claims, scoped, now);
            try std.testing.expectError(error.Forbidden, enrolled.get(a, invalid, "row", true));
            claims.sql_projection = 0;
            try std.testing.expectError(error.InvalidRowPolicyPrincipal, roles.sign(scratch, cfg.signing_secret, cfg.issuer, claims, scoped, now));
            claims.sql_projection = 1;
            claims.document_projection = &.{"notes"};
            try std.testing.expectError(error.InvalidRowPolicyPrincipal, roles.sign(scratch, cfg.signing_secret, cfg.issuer, claims, scoped, now));
        }
        const owner = try ColumnTable.create(a, io, multi_path, multi, multi_schema);
        {
            multi = try testEnrolledConfig(multi, owner);
            defer owner.close();
            try owner.insert(author, "first", "{\"visits\":3}", payload);
            try std.testing.expectError(error.InvalidProtectedRow, owner.put(author, "first", "{\"visits\":9}", payload[0 .. payload.len - 1]));
            try std.testing.expectError(error.Forbidden, owner.get(a, reader, "first", true));
            var full = (try owner.get(a, both, "first", true)).?;
            defer full.deinit(a);
            try std.testing.expectEqualStrings("{\"visits\":3}", full.public_json);
            try std.testing.expectEqualSlices(u8, payload, full.private_value.?.bytes);

            try std.testing.expectError(error.Forbidden, owner.queryProtected(a, reader, "SELECT notes FROM vitals", &.{}));
            try std.testing.expectError(error.UndefinedColumn, owner.queryProtected(a, doctor, "SELECT notes FROM vitals", &.{}));
            var sql = try owner.queryProtected(a, both, "SELECT octet_length(notes) FROM vitals WHERE octet_length(attachment) = 0", &.{});
            defer sql.deinit();
            try std.testing.expectEqual(@as(usize, 1), sql.output.rows.len);
            try std.testing.expectEqualStrings("16", sql.output.rows[0][0].string);

            const state = owner.table().state();
            const underlying = &state.connection.db;
            {
                // The scoring page must not copy private ciphertext either.
                // Its projection is an owned subset of the lookup projection.
                try std.testing.expectError(error.InvalidRelationalRowsRequest, underlying.beginRelationalRows(a, .{
                    .fields = &.{"visits"},
                    .typed_page_fields = &.{"notes"},
                }));
                try std.testing.expectError(error.InvalidRelationalRowsRequest, underlying.beginRelationalRows(a, .{
                    .fields = &.{ "visits", "notes" },
                    .typed_page_fields = &.{ "visits", "visits" },
                }));
                var scoring_field = "visits".*;
                var narrow = try underlying.beginRelationalRows(a, .{
                    .fields = &.{ "notes", "visits" },
                    .typed_page_fields = &.{&scoring_field},
                });
                defer narrow.deinit();
                @memset(&scoring_field, 0);
                var scores = try narrow.nextTypedPage(a, state.io, .{ .time_ns = std.time.ns_per_s });
                defer scores.deinit();
                try std.testing.expectEqual(@as(usize, 1), scores.rows.len);
                const score = scores.rows[0].typed.?.object;
                try std.testing.expect(score.count() == 1 and score.get("visits").?.integer == 3);
                const fetched = (try narrow.lookupTypedRow(scratch, scores.rows[0].key)).?;
                try std.testing.expectEqual(scores.rows[0].version, fetched.version);
                try std.testing.expect(fetched.typed.?.object.get("notes") != null);
            }
            const raw = (try underlying.get(a, "first")).?;
            defer a.free(raw);
            var stored = try parseDocument(a, raw, max_document, false);
            defer stored.deinit();
            const notes = stored.value.object.getPtr("notes").?;
            const attachment = stored.value.object.getPtr("attachment").?;
            std.mem.swap(std.json.Value, notes, attachment);
            const swapped = try std.json.Stringify.valueAlloc(a, stored.value, .{});
            defer a.free(swapped);
            try underlying.batch(.{ .writes = &.{.{ .key = "first", .value = swapped }}, .sync_level = .write });
            try std.testing.expectError(error.AuthenticationFailed, owner.get(a, both, "first", true));
            try std.testing.expectError(error.AuthenticationFailed, owner.queryProtected(a, both, "SELECT notes FROM vitals", &.{}));

            // The prefix interval excludes the corrupt row before decryption.
            var pruned_result = try owner.queryProtected(a, both, "SELECT notes FROM vitals WHERE left(_id, 1) > 'f'", &.{});
            defer pruned_result.deinit();
            try std.testing.expectEqual(@as(usize, 0), pruned_result.output.rows.len);

            // A malformed, unrequested envelope is outside this projection.
            // Use a valid typed blob shorter than the field AEAD envelope.
            const truncated = try std.json.Stringify.valueAlloc(a, .{ .visits = 3, .attachment = notes.string, .notes = "" }, .{});
            defer a.free(truncated);
            try underlying.batch(.{ .writes = &.{.{ .key = "first", .value = truncated }}, .sync_level = .write });
            var partial = try owner.queryProtected(a, both, "SELECT octet_length(attachment) FROM vitals", &.{});
            defer partial.deinit();
            try std.testing.expectEqual(@as(usize, 1), partial.output.rows.len);
            try std.testing.expectEqualStrings("0", partial.output.rows[0][0].string);
            try std.testing.expectError(error.CorruptInput, owner.queryProtected(a, both, "SELECT notes FROM vitals", &.{}));
            var projected_version: u64 = 0;
            var projected = (try owner.getVersioned(a, doctor, "first", true, &projected_version)).?;
            defer projected.deinit(a);
            try std.testing.expect(projected_version != 0);
            try std.testing.expectEqualStrings("{\"visits\":3}", projected.public_json);
            const expected_projection = try column_values.encode(scratch, &.{"attachment"}, &.{""});
            try std.testing.expectEqualSlices(u8, expected_projection, projected.private_value.?.bytes);
            try std.testing.expectError(error.CorruptInput, owner.get(a, both, "first", true));
            {
                // An ID-only public projection does not constrain filters or
                // admit columns through the public side of the reader.
                const keys_only: ColumnTable.RangeOptions = .{
                    .public_columns = &.{},
                    .public_primary_keys = &.{"first"},
                    .conditions = &.{.{ .column = "visits", .op = .gt, .value = .{ .integer = 2 } }},
                };
                const ids = try owner.openRange(reader, keys_only);
                defer ids.close();
                var identities = try ids.next(a, reader, .{ .time_ns = std.time.ns_per_s });
                defer identities.deinit(a);
                try std.testing.expectEqual(1, identities.rows.len);
                try std.testing.expectEqualStrings("first", identities.rows[0].key);
                try std.testing.expectEqualStrings("{}", identities.rows[0].row.public_json);
                try std.testing.expect(identities.rows[0].row.private_value == null);

                var one = keys_only;
                one.private_columns = &.{"attachment"};
                const cells = try owner.openRange(doctor, one);
                defer cells.close();
                var private_only = try cells.next(a, doctor, .{ .time_ns = std.time.ns_per_s });
                defer private_only.deinit(a);
                try std.testing.expectEqual(1, private_only.rows.len);
                try std.testing.expectEqualStrings("{}", private_only.rows[0].row.public_json);
                try std.testing.expectEqualSlices(u8, expected_projection, private_only.rows[0].row.private_value.?.bytes);
                try std.testing.expectError(error.Forbidden, owner.openRange(both, .{ .public_columns = &.{"notes"} }));
                try std.testing.expectError(error.InvalidArgument, owner.openRange(both, .{ .public_columns = &.{"typo"} }));
                try std.testing.expectError(error.InvalidArgument, owner.openRange(both, .{ .public_columns = &.{ "visits", "visits" } }));
            }
            {
                // A rejected public predicate must not open the malformed
                // notes envelope, but still requires the selected grant.
                const exact: ColumnTable.RangeOptions = .{
                    .lower = .{ .key = "first", .inclusive = true },
                    .upper = .{ .key = "first", .inclusive = true },
                    .conditions = &.{.{ .column = "visits", .op = .gt, .value = .{ .integer = 3 } }},
                    .private_columns = multi.policy.fields,
                };
                try std.testing.expectError(error.Forbidden, owner.openRange(doctor, exact));
                const excluded = try owner.openRange(both, exact);
                defer excluded.close();
                try std.testing.expectError(error.Forbidden, excluded.next(a, doctor, .{ .rows = 1 }));
                var empty = try excluded.next(a, both, .{ .rows = 1, .records = 1 });
                defer empty.deinit(a);
                try std.testing.expectEqual(@as(usize, 0), empty.rows.len);
                try std.testing.expectEqual(1, empty.work.records_examined);
                try std.testing.expect(!empty.more);
            }
            {
                const damaged = try owner.openRange(both, .{ .private_columns = multi.policy.fields });
                defer damaged.close();
                try std.testing.expectError(error.CorruptInput, damaged.next(a, both, .{ .rows = 1 }));
                try std.testing.expectError(error.InvalidProtectedRangeCursor, damaged.next(a, both, .{ .rows = 1 }));
            }
            {
                // The malformed envelope lies inside the span but neither
                // explicit alternative selects it. Both still need a grant.
                const holes: ColumnTable.RangeOptions = .{
                    .public_primary_keys = &.{ "a", "z" },
                    .private_columns = multi.policy.fields,
                };
                try std.testing.expectError(error.Forbidden, owner.openRange(doctor, holes));
                const sparse = try owner.openRange(both, holes);
                defer sparse.close();
                var missing = try sparse.next(a, both, .{ .time_ns = std.time.ns_per_s });
                defer missing.deinit(a);
                try std.testing.expect(missing.rows.len == 0 and !missing.more);
            }
            try owner.insert(author, "upper", "{\"visits\":42}", payload);
            {
                // The embedded planner uses the same certificates. The
                // malformed loser also makes eager decryption observable.
                for ([_][]const u8{
                    "SELECT octet_length(notes) FROM vitals ORDER BY visits DESC LIMIT 1",
                    "SELECT octet_length(v.notes) FROM vitals AS v ORDER BY v.visits DESC, v._id LIMIT 1",
                    "SELECT octet_length(v.notes) FROM vitals AS v WHERE v.visits = 42",
                    "SELECT octet_length(notes) FROM vitals WHERE _id IN ('a','upper','z')",
                    "SELECT octet_length(v.notes) FROM vitals AS v WHERE v._id IN ('a','upper','z')",
                }) |query| {
                    var result = owner.queryProtected(a, both, query, &.{}) catch |err| {
                        std.debug.print("protected projection failed for {s}: {s}\n", .{ query, @errorName(err) });
                        return err;
                    };
                    defer result.deinit();
                    try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
                    try std.testing.expectEqualStrings("16", result.output.rows[0][0].string);
                }
                try std.testing.expectError(error.CorruptInput, owner.queryProtected(a, both, "SELECT notes FROM vitals ORDER BY visits ASC LIMIT 1", &.{}));
                try std.testing.expectError(error.CorruptInput, owner.queryProtected(a, both, "SELECT notes FROM vitals WHERE octet_length(notes) > 0 ORDER BY visits DESC LIMIT 1", &.{}));
                try std.testing.expectError(error.CorruptInput, owner.queryProtected(a, both, "SELECT notes FROM vitals WHERE _id IN ('first','upper')", &.{}));
            }
            {
                // A public top-K scan must never open the malformed losing
                // envelope. Fetch the winner from this exact snapshot even
                // after a concurrent write changes the public ordering.
                const options: ColumnTable.RangeOptions = .{
                    .private_columns = multi.policy.fields,
                    .public_candidates = .{ .column = "visits", .descending = true, .count = 1 },
                };
                try std.testing.expectError(error.Forbidden, owner.openRange(doctor, options));
                var no_score = options;
                no_score.public_columns = &.{};
                try std.testing.expectError(error.InvalidArgument, owner.openRange(both, no_score));
                try std.testing.expectError(error.Forbidden, owner.openRange(both, .{
                    .private_columns = multi.policy.fields,
                    .public_candidates = .{ .column = "notes", .descending = false, .count = 1 },
                }));
                const ranked = try owner.openRange(both, options);
                defer ranked.close();
                {
                    var first = try ranked.next(a, both, .{ .rows = 1, .records = 1 });
                    defer first.deinit(a);
                    try std.testing.expect(first.more and first.rows.len == 0);
                    try std.testing.expectEqual(1, first.work.records_examined);
                    try std.testing.expectEqual(0, first.work.primary_lookups);
                    try std.testing.expect(!ranked.inner().candidates.?.sealed);
                }
                {
                    // Two records exhaust the two public score pages. Do
                    // not require a third allowance just to discover EOF.
                    var decision = try ranked.next(a, both, .{ .rows = 1, .records = 1 });
                    defer decision.deinit(a);
                    try std.testing.expect(decision.more and decision.rows.len == 0);
                    try std.testing.expectEqual(1, decision.work.records_examined);
                    try std.testing.expectEqual(1, decision.work.public_scores);
                    try std.testing.expect(ranked.inner().candidates.?.sealed);
                }
                try std.testing.expectError(error.Forbidden, ranked.next(a, reader, .{}));
                try owner.put(author, "upper", "{\"visits\":0}", payload);
                var winner = try ranked.next(a, both, .{ .time_ns = std.time.ns_per_s });
                defer winner.deinit(a);
                try std.testing.expect(!winner.more and winner.rows.len == 1);
                try std.testing.expectEqual(1, winner.work.records_examined);
                try std.testing.expectEqual(1, winner.work.primary_lookups);
                try std.testing.expectEqual(0, winner.work.public_scores);
                try std.testing.expect(winner.work.projected_bytes > 0);
                try std.testing.expectEqualStrings("upper", winner.rows[0].key);
                try std.testing.expectEqualStrings("{\"visits\":42}", winner.rows[0].row.public_json);
                try std.testing.expectEqualSlices(u8, payload, winner.rows[0].row.private_value.?.bytes);
            }
            try owner.put(author, "upper", "{\"visits\":42}", payload);
            try underlying.batch(.{ .writes = &.{.{ .key = "first", .value = raw }}, .sync_level = .write });

            try owner.insert(author, "below", "{\"visits\":30}", payload);
            try owner.insert(author, "second", "{\"visits\":31}", payload);
            try owner.insert(author, "third", "{\"visits\":0}", payload);
            try std.testing.expectError(error.Forbidden, owner.openRange(doctor, .{ .private_columns = &.{"notes"} }));
            try std.testing.expectError(error.Forbidden, owner.openRange(both, .{
                .conditions = &.{.{ .column = "notes", .op = .is_null }},
            }));
            {
                const range = try owner.openRange(doctor, .{
                    .lower = .{ .key = "first" },
                    .upper = .{ .key = "upper", .inclusive = false },
                    .conditions = &.{.{ .column = "visits", .op = .gte, .value = .{ .integer = 3 } }},
                    .private_columns = &.{"attachment"},
                });
                defer range.close();
                var later = "second".*;
                const sparse = try owner.openRange(doctor, .{
                    .lower = .{ .key = "first" },
                    .upper = .{ .key = "upper", .inclusive = false },
                    .public_primary_keys = &.{ "below", "first", "inserted", &later, "third", "upper" },
                    .conditions = &.{.{ .column = "visits", .op = .gte, .value = .{ .integer = 3 } }},
                    .private_columns = &.{"attachment"},
                });
                defer sparse.close();
                @memset(&later, 'x');
                try std.testing.expectError(error.Forbidden, sparse.next(a, reader, .{}));
                var small = try sparse.next(a, both, .{ .target_bytes = 1, .time_ns = std.time.ns_per_s });
                defer small.deinit(a);
                try std.testing.expect(small.more and small.rows.len == 1);
                try std.testing.expectEqualStrings("first", small.rows[0].key);
                try std.testing.expectError(error.Forbidden, range.next(a, reader, .{ .rows = 1 }));
                var first = try range.next(a, both, .{ .rows = 1 });
                defer first.deinit(a);
                try std.testing.expect(first.more);
                try std.testing.expectEqual(@as(usize, 1), first.rows.len);
                try std.testing.expectEqualStrings("first", first.rows[0].key);
                try std.testing.expectEqualSlices(u8, expected_projection, first.rows[0].row.private_value.?.bytes);
                try owner.put(author, "second", "{\"visits\":32}", payload);
                try owner.insert(author, "inserted", "{\"visits\":33}", payload);
                var rest = try sparse.next(a, doctor, .{ .time_ns = std.time.ns_per_s });
                defer rest.deinit(a);
                try std.testing.expect(!rest.more and rest.rows.len == 1);
                try std.testing.expectEqualStrings("second", rest.rows[0].key);
                try std.testing.expectEqualStrings("{\"visits\":31}", rest.rows[0].row.public_json);
                try std.testing.expectEqualSlices(u8, expected_projection, rest.rows[0].row.private_value.?.bytes);
                var second = try range.next(a, doctor, .{ .rows = 1, .records = 1 });
                defer second.deinit(a);
                try std.testing.expect(second.more);
                try std.testing.expectEqual(@as(usize, 1), second.rows.len);
                try std.testing.expectEqualStrings("second", second.rows[0].key);
                try std.testing.expectEqualStrings("{\"visits\":31}", second.rows[0].row.public_json);
                try std.testing.expectEqualSlices(u8, expected_projection, second.rows[0].row.private_value.?.bytes);
                // The third record still consumes a visit. Its public
                // predicate excludes it before any private materialization.
                var filtered = try range.next(a, doctor, .{ .rows = 1, .records = 1 });
                defer filtered.deinit(a);
                try std.testing.expectEqual(1, filtered.work.records_examined);
                try std.testing.expectEqual(0, filtered.rows.len);
                try std.testing.expect(!filtered.more);
                revision.store(8, .release);
                defer revision.store(7, .release);
                try std.testing.expectError(error.Forbidden, range.next(a, doctor, .{}));
                try std.testing.expectError(error.Forbidden, sparse.next(a, doctor, .{}));
                const refreshed = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
                    .principal = "alice",
                    .roles = &.{ alias ++ rdr, alias ++ priv },
                    .sql_roles = &.{ rdr, priv },
                    .auth_revision = 8,
                }, multi.policy.principalScope(.read), now);
                try std.testing.expectError(error.Forbidden, range.next(a, refreshed, .{}));
            }

            var version: u64 = 0;
            var current = (try owner.getVersioned(a, reader, "first", false, &version)).?;
            defer current.deinit(a);
            const subset = try column_values.encode(scratch, &.{"notes"}, &.{"replacement\xff"});
            try std.testing.expectError(error.VersionConflict, owner.replacePrivateColumns(author, "first", "{\"visits\":9}", version - 1, subset));
            try owner.replacePrivateColumns(author, "first", "{\"visits\":3}", version, subset);
            var changed = (try owner.get(a, both, "first", true)).?;
            defer changed.deinit(a);
            const expected = try column_values.encode(scratch, multi.policy.fields, &.{ "", "replacement\xff" });
            try std.testing.expectEqualSlices(u8, expected, changed.private_value.?.bytes);
            try owner.put(author, "first", "{\"visits\":3}", payload);
        }
        var public_keys = multi;
        public_keys.field_keys = null;
        {
            const reopened = try ColumnTable.open(a, io, multi_path, public_keys, multi_schema, false);
            defer reopened.close();
            var version: u64 = 0;
            var public = (try reopened.getVersioned(a, reader, "first", false, &version)).?;
            defer public.deinit(a);
            try std.testing.expect(public.private_value == null);
            try std.testing.expectError(error.ProtectedFieldKeyRequired, reopened.get(a, both, "first", true));
            {
                const range = try reopened.openRange(reader, .{ .lower = .{ .key = "first" }, .upper = .{ .key = "first" } });
                defer range.close();
                var page = try range.next(a, reader, .{ .rows = 8 });
                defer page.deinit(a);
                try std.testing.expectEqual(@as(usize, 1), page.rows.len);
                try std.testing.expect(page.rows[0].row.private_value == null);
            }
            try reopened.replacePublic(author, "first", "{\"visits\":4}", version);
            var result = try reopened.queryPublic(a, reader, "SELECT * FROM vitals WHERE visits = 4", &.{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        }
        {
            // The fast probe stays live, but the request's fallible
            // checkpoint expires as the cold provider unlocks the key.
            var resolved = std.atomic.Value(u64).init(0);
            var probe: RevokingProvider = .{ .inner = field.provider(), .counter = &resolved };
            var guarded = multi;
            guarded.field_keys = .{ .ptr = &probe, .vtable = &.{ .wrap = RevokingProvider.wrap, .unwrap = RevokingProvider.unwrap } };
            const held = try ColumnTable.open(a, io, multi_path, guarded, multi_schema, true);
            defer held.close();
            const Expiry = struct {
                fn active(_: *const anyopaque) bool {
                    return false;
                }
                fn check(raw: *const anyopaque) !void {
                    const calls: *const std.atomic.Value(u64) = @ptrCast(@alignCast(raw));
                    if (calls.load(.acquire) != 0) return error.DeadlineExceeded;
                }
            };
            const stop_on_key: RequestContext = .{ .cancellation = .{ .ptr = &resolved, .is_cancelled_fn = Expiry.active, .check_fn = Expiry.check } };
            var version: u64 = 77;
            try std.testing.expect((try held.getControlled(a, both, "missing", true, &version, &stop_on_key)) == null);
            try std.testing.expectEqual(@as(usize, 0), probe.calls);
            try std.testing.expectError(error.DeadlineExceeded, held.getControlled(a, both, "first", true, &version, &stop_on_key));
            try std.testing.expectEqual(@as(u64, 77), version);
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
            try std.testing.expectError(error.DeadlineExceeded, held.getControlled(a, reader, "first", false, null, &stop_on_key));
            var fresh = (try held.getVersioned(a, both, "first", true, &version)).?;
            defer fresh.deinit(a);
            try std.testing.expectEqualSlices(u8, payload, fresh.private_value.?.bytes);
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
        }
        // Change the authorization revision or catalog epoch from inside
        // the provider, after admission and before any plaintext is read.
        const Read = enum { point, range, sql };
        for ([_]Read{ .point, .range, .sql }) |read_path| {
            for ([_]*std.atomic.Value(u64){ &revision, &epoch }) |counter| {
                const original = counter.load(.acquire);
                defer counter.store(original, .release);
                var probe: RevokingProvider = .{ .inner = field.provider(), .counter = counter };
                var guarded = multi;
                guarded.field_keys = .{ .ptr = &probe, .vtable = &.{ .wrap = RevokingProvider.wrap, .unwrap = RevokingProvider.unwrap } };
                const table = try ColumnTable.open(a, io, multi_path, guarded, multi_schema, true);
                defer table.close();
                var public = try table.queryProtected(a, both, "SELECT visits FROM vitals WHERE _id = 'first'", &.{});
                defer public.deinit();
                try std.testing.expectEqual(@as(usize, 1), public.output.rows.len);
                var empty = try table.queryProtected(a, both, "SELECT notes FROM vitals WHERE _id = 'missing'", &.{});
                defer empty.deinit();
                try std.testing.expectEqual(@as(usize, 0), empty.output.rows.len);
                for ([_][]const u8{
                    "SELECT v.notes FROM vitals AS v WHERE v.visits = -1",
                    "SELECT notes FROM vitals WHERE _id IN ('a', 'z')",
                    "SELECT v.notes FROM vitals AS v WHERE v._id IN ('a', 'z')",
                    // Visits are 4 on the build and 32/33 on the probe.
                    // These nonempty scans have no transferable WHERE
                    // bound on visits. A public hash miss must skip unwrap.
                    "SELECT v.notes FROM vitals v JOIN vitals b ON v.visits=b.visits WHERE b._id='first' AND v._id>'first'",
                    "SELECT v.notes FROM vitals v JOIN vitals b ON v.visits=b.visits WHERE b._id='first' AND v._id IN ('second','inserted')",
                }) |query| {
                    errdefer std.debug.print("disjoint public query opened a protected field in {s}\n", .{query});
                    var skipped = try table.queryProtected(a, both, query, &.{});
                    defer skipped.deinit();
                    try std.testing.expectEqual(@as(usize, 0), skipped.output.rows.len);
                }
                try std.testing.expectEqual(@as(usize, 0), probe.calls);
                if (read_path == .point) {
                    var version: u64 = 0;
                    try std.testing.expectError(error.Forbidden, table.getVersioned(a, both, "first", true, &version));
                    try std.testing.expectEqual(@as(u64, 0), version);
                } else if (read_path == .range) {
                    const range = try table.openRange(both, .{ .private_columns = &.{"notes"} });
                    defer range.close();
                    try std.testing.expectError(error.Forbidden, range.next(a, both, .{ .rows = 1 }));
                    try std.testing.expectError(error.InvalidProtectedRangeCursor, range.next(a, both, .{}));
                } else {
                    try std.testing.expectError(error.Forbidden, table.queryProtected(a, both, "SELECT notes FROM vitals WHERE _id = 'first'", &.{}));
                }
                try std.testing.expectEqual(@as(usize, 1), probe.calls);
                try std.testing.expectError(error.Forbidden, table.queryProtected(a, both, "SELECT notes FROM vitals", &.{}));
                var scope = multi.policy.principalScope(.read);
                scope.catalog_epoch = epoch.load(.acquire);
                const fresh = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
                    .principal = "alice",
                    .roles = &.{ alias ++ rdr, alias ++ notes_reader },
                    .sql_roles = &.{ rdr, notes_reader },
                    .auth_revision = revision.load(.acquire),
                }, scope, now);
                var current = try table.queryProtected(a, fresh, "SELECT octet_length(notes) FROM vitals WHERE _id = 'first'", &.{});
                defer current.deinit();
                try std.testing.expectEqual(@as(usize, 1), current.output.rows.len);
                try std.testing.expectEqualStrings("16", current.output.rows[0][0].string);
                try std.testing.expectError(error.UndefinedColumn, table.queryProtected(a, fresh, "SELECT attachment FROM vitals", &.{}));
                try std.testing.expectEqual(@as(usize, 1), probe.calls);
            }
        }
        const reopened = try ColumnTable.open(a, io, multi_path, multi, multi_schema, true);
        defer reopened.close();
        var full = (try reopened.get(a, both, "first", true)).?;
        defer full.deinit(a);
        try std.testing.expectEqualStrings("{\"visits\":4}", full.public_json);
        try std.testing.expectEqualSlices(u8, payload, full.private_value.?.bytes);
    }
    {
        const index_role = "44444444444444444444444444444444";
        var guarded = cfg;
        guarded.policy.id = @splat(13);
        guarded.policy.index_read_roles = &.{.{ .index = "by_visits", .role = index_role }};
        const index_reader = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
            .principal = "bob",
            .roles = &.{ alias ++ rdr, alias ++ index_role },
            .sql_roles = &.{ rdr, index_role },
            .auth_revision = 7,
        }, guarded.policy.principalScope(.read), now);
        const guarded_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "guarded-index.aflite" });
        {
            const owner = try ColumnTable.create(a, io, guarded_path, guarded, schema);
            defer owner.close();
            guarded = try testEnrolledConfig(guarded, owner);
            try owner.insert(author, "one", "{\"visits\":3}", "private");
            for ([_][]const u8{ "ad", "abc", "aa", "ab" }) |id|
                try owner.insert(author, id, "{\"visits\":4}", "private");
            for ([_][]const u8{ "d0", "d1", "d2", "d3", "d4", "d5", "d6", "d7" }) |id|
                try owner.insert(author, id, "{\"visits\":2}", "other");
        }
        const owner = try ColumnTable.open(a, io, guarded_path, guarded, schema, true);
        defer owner.close();
        try std.testing.expectError(error.Forbidden, owner.publicEqual(reader, "by_visits", .{ .integer = 3 }));
        try std.testing.expectError(error.Forbidden, owner.publicEqual(doctor, "by_visits", .{ .integer = 3 }));
        {
            const options: ColumnTable.RangeOptions = .{
                .conditions = &.{.{ .column = "visits", .op = .eq, .value = .{ .integer = 4 } }},
                .public_columns = &.{},
                .lower = .{ .key = "aa", .inclusive = false },
                .upper = .{ .key = "abc", .inclusive = true },
            };
            // A public predicate is legal with just table access. Only a
            // permitted reader may use the index to satisfy that predicate.
            for ([_][]const u8{ reader, index_reader }, 0..) |token, granted| {
                const range = try owner.openRange(token, options);
                defer range.close();
                try std.testing.expectEqual(granted, range.inner().read_indexes.count());
                if (comptime @hasField(ColumnTable.RelationalRows.Reader, "index")) {
                    if (granted == 1) {
                        try std.testing.expectEqualStrings("by_visits", range.inner().reader.index.?.name);
                    } else try std.testing.expect(range.inner().reader.index == null);
                }
                if (granted == 1) try std.testing.expectError(error.Forbidden, range.next(a, reader, .{}));
                const expected = [_][]const u8{ "ab", "abc" };
                var seen: usize = 0;
                for (0..12) |_| {
                    var rows = try range.next(a, token, .{ .rows = 1, .records = 1, .time_ns = std.time.ns_per_s });
                    defer rows.deinit(a);
                    // Seek past "aa" and stop before "ad". Neither record
                    // may consume the first or last one-record page.
                    if (granted == 1) try std.testing.expectEqual(@as(usize, @intFromBool(seen < expected.len)), rows.rows.len);
                    // The opaque reader exposes the same primary fallback
                    // work without lending its internal index descriptor.
                    try std.testing.expectEqual(granted * rows.rows.len, rows.work.primary_lookups);
                    for (rows.rows) |entry| {
                        try std.testing.expect(seen < expected.len);
                        try std.testing.expectEqualStrings(expected[seen], entry.key);
                        try std.testing.expectEqualStrings("{}", entry.row.public_json);
                        seen += 1;
                    }
                    if (!rows.more) break;
                } else return error.TestExpectedEqual;
                try std.testing.expectEqual(expected.len, seen);
            }
            var point = options;
            point.lower = .{ .key = "abc", .inclusive = true };
            const single = try owner.openRange(index_reader, point);
            defer single.close();
            try std.testing.expectEqual(0, single.inner().read_indexes.count());
            var singleton = try single.next(a, index_reader, .{ .rows = 1, .time_ns = std.time.ns_per_s });
            defer singleton.deinit(a);
            try std.testing.expectEqual(1, singleton.rows.len);
            try std.testing.expectEqualStrings("abc", singleton.rows[0].key);
            var inequality = options;
            inequality.conditions = &.{.{ .column = "visits", .op = .gt, .value = .{ .integer = 2 } }};
            const primary = try owner.openRange(index_reader, inequality);
            defer primary.close();
            try std.testing.expectEqual(0, primary.inner().read_indexes.count());
        }
        // Score the same ties on a primary scan and a permitted posting
        // list. Only the second reader may skip the nine unrelated rows.
        const indexed_doctor = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
            .principal = "alice",
            .roles = &.{ alias ++ rdr, alias ++ priv, alias ++ index_role },
            .sql_roles = &.{ rdr, priv, index_role },
            .auth_revision = 7,
        }, guarded.policy.principalScope(.read), now);
        for ([_][]const u8{ doctor, indexed_doctor }, 0..) |token, granted| {
            const options: ColumnTable.RangeOptions = .{
                .private_columns = &.{"notes"},
                .public_candidates = .{ .column = "visits", .descending = true, .count = 2 },
                .conditions = &.{.{ .column = "visits", .op = .eq, .value = .{ .integer = 4 } }},
            };
            const ranked = try owner.openRange(token, options);
            defer ranked.close();
            try std.testing.expectEqual(granted, ranked.inner().read_indexes.count());
            var visited: usize = 0;
            var scored: usize = 0;
            var lookups: usize = 0;
            for (0..16) |_| {
                var scores = try ranked.next(a, token, .{ .records = 2, .time_ns = std.time.ns_per_s });
                defer scores.deinit(a);
                try std.testing.expect(scores.more and scores.rows.len == 0);
                visited += scores.work.records_examined;
                scored += scores.work.public_scores;
                lookups += scores.work.primary_lookups;
                if (ranked.inner().candidates.?.sealed) break;
            } else return error.TestExpectedEqual;
            try std.testing.expectEqual(@as(usize, if (granted == 0) 13 else 4), visited);
            try std.testing.expectEqual(4, scored);
            try std.testing.expectEqual(4 * granted, lookups);
            // A new token may still decrypt notes but lack the posting grant.
            if (granted == 1) try std.testing.expectError(error.Forbidden, ranked.next(a, doctor, .{}));
            var winners = try ranked.next(a, token, .{ .time_ns = std.time.ns_per_s });
            defer winners.deinit(a);
            try std.testing.expect(!winners.more);
            try std.testing.expectEqual(2, winners.work.primary_lookups);
            try std.testing.expectEqual(2, winners.rows.len);
            for (winners.rows, [_][]const u8{ "aa", "ab" }) |entry, key| {
                try std.testing.expectEqualStrings(key, entry.key);
                try std.testing.expectEqualStrings("private", entry.row.private_value.?.bytes);
            }
            var sql_page = try owner.queryProtected(a, token, "SELECT v._id, octet_length(v.notes) FROM vitals v WHERE v.visits = 4 ORDER BY v.visits DESC, v._id LIMIT 1 OFFSET 1", &.{});
            defer sql_page.deinit();
            try std.testing.expectEqual(1, sql_page.output.rows.len);
            try std.testing.expectEqualStrings("ab", sql_page.output.rows[0][0].string);
            try std.testing.expectEqualStrings("7", sql_page.output.rows[0][1].string);
        }
        const matches = try owner.publicEqual(index_reader, "by_visits", .{ .integer = 3 });
        defer matches.close();
        try std.testing.expectError(error.Forbidden, matches.next(a, reader, 1));
        var page = try matches.next(a, index_reader, 1);
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.keys.len);
        try std.testing.expectEqualStrings("one", page.keys[0]);

        for ([_][]const u8{ reader, index_reader }) |token| {
            var result = try owner.queryPublic(a, token, "SELECT visits FROM vitals WHERE visits = 3", &.{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
            try std.testing.expectEqualStrings("3", result.output.rows[0][0].string);
        }
        if (comptime @hasField(ColumnTable.RelationalRows.Reader, "index")) {
            const underlying = &owner.table().state().connection.db;
            var request: ColumnTable.RelationalRows.Request = .{
                .auto_index = true,
                .fields = &.{"visits"},
                .conditions = &.{.{ .column = "visits", .op = .eq, .value = .{ .integer = 3 } }},
                .allowed_indexes = &.{},
            };
            var restricted = try underlying.beginRelationalRows(a, request);
            defer restricted.deinit();
            try std.testing.expect(restricted.index == null);
            request.allowed_indexes = &.{"by_visits"};
            var allowed = try underlying.beginRelationalRows(a, request);
            defer allowed.deinit();
            try std.testing.expectEqualStrings("by_visits", allowed.index.?.name);
            request.index = "by_visits";
            request.allowed_indexes = &.{};
            try std.testing.expectError(error.Forbidden, underlying.beginRelationalRows(a, request));
        }
        revision.store(8, .release);
        defer revision.store(7, .release);
        try std.testing.expectError(error.Forbidden, matches.next(a, index_reader, 1));
    }
    const marker = "private-binary-value\x00\xff\x01";
    const pubrow = "{\"visits\":3}";
    {
        var replica_cfg = cfg;
        replica_cfg.policy.proof_binding = .{ .namespace = "public", .physical_name = "table:8" };
        const replica: Replica = .{
            .group = .{
                .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                .metadata_group_id = 1,
                .group_id = 11,
                .namespace = .{ .table_id = 8, .shard_id = 9, .range_id = 11 },
            },
            .store_enrollment = @splat(4),
        };
        replica_cfg.replica = replica;
        replica_cfg.enrollment = .{ .reserved = try EnrollmentReservation.createForOwner(a, io, replica_cfg.policy, cfg.issuer, schema, cfg.signing_secret, replica) };
        const replica_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "conditional-relational.aflite" });
        const initial: []const ColumnTable.ConditionalMutation = &.{.{
            .key = "visit",
            .public_json = pubrow,
            .private_value = marker,
            .condition = .absent,
        }};
        const pre_upgrade: CommittedPosition = .{ .term = 1, .index = 1, .committed_at_ns = 99 };
        const first: CommittedPosition = .{ .term = 1, .index = 2, .committed_at_ns = 100 };
        const duplicate: CommittedPosition = .{ .term = 1, .index = 3, .committed_at_ns = 200 };
        // Admission clocks may go backward when leadership changes. The
        // version still advances and the actual source time is preserved.
        const update: CommittedPosition = .{ .term = 2, .index = 4, .committed_at_ns = 90 };
        const stale: CommittedPosition = .{ .term = 2, .index = 5, .committed_at_ns = 400 };
        const first_version = try @import("../ttl.zig").orderedRelationalVersion(first.index);
        const stale_delete: []const ColumnTable.ConditionalMutation = &.{.{ .key = "visit", .public_json = null, .condition = .{ .version = first_version } }};
        const stale_update: []const ColumnTable.ConditionalMutation = &.{
            .{ .key = "unpublished", .public_json = pubrow, .private_value = marker, .condition = .absent },
            .{ .key = "visit", .public_json = pubrow, .condition = .{ .preserve_private = first_version } },
        };
        const stale_batch: CommittedPosition = .{ .term = 2, .index = 6, .committed_at_ns = 500 };
        {
            const owner = try ColumnTable.provision(a, io, replica_path, replica_cfg, schema);
            defer owner.close();
            try owner.applyCommitted(pre_upgrade, &.{.{ .key = "legacy", .row = .{ .public_json = pubrow, .private_value = marker } }});
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try owner.applyCommittedConditional(first, @splat(1), initial, 0));
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.duplicate_key, try owner.applyCommittedConditional(duplicate, @splat(2), initial, 0));
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try owner.applyCommittedConditional(update, @splat(3), &.{.{
                .key = "visit",
                .public_json = "{\"visits\":7}",
                .condition = .{ .preserve_private = first_version },
            }}, 0));
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try owner.applyCommittedConditional(stale, @splat(4), stale_delete, 0));
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try owner.applyCommittedConditional(stale_batch, @splat(5), stale_update, 0));
            const receipt = try owner.signedEnrollment(cfg.signing_secret);
            replica_cfg.enrollment = .{ .confirmed = receipt.tag };
            replica_cfg.enrolled_file_id = receipt.file_id;
        }
        {
            const description = try std.json.Stringify.valueAlloc(scratch, replica_cfg.policy, .{});
            const binding = try bindingForOwner(replica_cfg.policy, description, cfg.issuer, schema, replica);
            const audit_input: ReplicaKeyAudit = .{
                .binding = binding,
                .file_id = replica_cfg.enrolled_file_id.?,
                .relational = true,
                .file_keys = disk.provider(),
                .field_keys = field.provider(),
            };
            const keys = try auditReplicaKeys(a, io, replica_path, audit_input);
            defer keys.deinit(a);
            try std.testing.expectEqualStrings("disk", keys.file.key_id);
            try std.testing.expectEqualStrings("private", keys.field.key_id);
            try std.testing.expectEqual(.aes256_gcm, keys.file_envelope_cipher);
            try std.testing.expectEqual(.aes256_gcm, keys.file.cipher);
            try std.testing.expectEqual(.aes256_gcm, keys.field.cipher);
            try std.testing.expectEqual(.aes256_gcm, keys.field_value_cipher);
            const file_dep = keys.file.describe(.file);
            const field_dep = keys.field.describe(.field);
            try std.testing.expectEqualStrings("antfly/lite/protected-column-file/v2", file_dep.scope);
            const expected_member = try std.fmt.allocPrint(a, "{x}/{x}", .{ &binding, &audit_input.file_id });
            defer a.free(expected_member);
            try std.testing.expectEqualStrings(expected_member, file_dep.member);
            try std.testing.expectEqualStrings(protectedFieldScope(true), field_dep.scope);
            try std.testing.expectEqualStrings(&fieldIdentityId(field_dep.scope, binding, audit_input.file_id), field_dep.member);
            var wrong_identity = audit_input;
            wrong_identity.relational = false;
            try std.testing.expectError(error.InvalidProtectedFieldPolicy, auditReplicaKeys(a, io, replica_path, wrong_identity));
        }
        const tracked: ColumnTable.Operation = .{
            .observed_index = 13,
            .principal = @splat(11),
            .id = @splat(12),
            .intent_digest = @splat(13),
        };
        const reopened = try ColumnTable.open(a, io, replica_path, replica_cfg, schema, false);
        var reopened_live = true;
        defer if (reopened_live) reopened.close();
        const recovered_receipt = (try reopened.appliedReceipt()).?;
        try std.testing.expectEqual(stale_batch.term, recovered_receipt.position.term);
        try std.testing.expectEqual(stale_batch.index, recovered_receipt.position.index);
        try std.testing.expectEqual(@as([32]u8, @splat(5)), recovered_receipt.proof.?.digest);
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, recovered_receipt.proof.?.outcome);
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try reopened.applyCommittedConditional(first, @splat(1), initial, 0));
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.duplicate_key, try reopened.applyCommittedConditional(duplicate, @splat(2), initial, 0));
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try reopened.applyCommittedConditional(stale, @splat(4), stale_delete, 0));
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try reopened.applyCommittedConditional(stale_batch, @splat(5), stale_update, 0));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.applyCommittedConditional(duplicate, @splat(6), initial, 0));
        const retire: CommittedPosition = .{ .term = 2, .index = 7, .committed_at_ns = 600 };
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try reopened.applyCommittedConditional(retire, @splat(6), stale_delete, 3));
        const after_prune = (try reopened.appliedReceipt()).?;
        try std.testing.expectEqual(retire.index, after_prune.position.index);
        try std.testing.expectEqual(@as([32]u8, @splat(6)), after_prune.proof.?.digest);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.applyCommittedConditional(duplicate, @splat(2), initial, 0));
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try reopened.applyCommittedConditional(stale, @splat(4), stale_delete, 3));
        const replica_reader = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
            .principal = "bob",
            .roles = &.{alias ++ rdr},
            .sql_roles = &.{rdr},
            .auth_revision = 7,
        }, replica_cfg.policy.principalScope(.read), now);
        const deferred_insert: CommittedPosition = .{ .term = 2, .index = 11, .committed_at_ns = 703 };
        const new_row: []const ColumnTable.ConditionalMutation = &.{.{
            .key = "new",
            .public_json = "{\"visits\":8}",
            .private_value = marker,
            .condition = .absent,
        }};
        {
            // After reopening, no key has been loaded into the column owner.
            // The stale public update can reject the whole batch while the
            // private key provider is offline.
            try tmp.dir.rename("private", tmp.dir, "private-offline", io);
            defer tmp.dir.rename("private-offline", tmp.dir, "private", io) catch unreachable;
            const offline: CommittedPosition = .{ .term = 2, .index = 8, .committed_at_ns = 700 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try reopened.applyCommittedConditional(offline, @splat(7), stale_update, 3));
            const mixed: CommittedPosition = .{ .term = 2, .index = 9, .committed_at_ns = 701 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.duplicate_key, try reopened.applyCommittedConditional(mixed, @splat(8), &.{
                initial[0],
                .{ .key = "legacy", .public_json = pubrow, .condition = .{ .preserve_private = first_version } },
            }, 3));
            const offline_duplicate: CommittedPosition = .{ .term = 2, .index = 10, .committed_at_ns = 702 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.duplicate_key, try reopened.applyCommittedConditional(offline_duplicate, @splat(9), initial, 3));
            try std.testing.expectError(error.Unavailable, reopened.applyCommittedConditional(deferred_insert, @splat(10), new_row, 3));
            try std.testing.expect((try reopened.get(a, replica_reader, "new", false)) == null);
            var public_version: u64 = undefined;
            var public_row = (try reopened.getVersioned(a, replica_reader, "visit", false, &public_version)).?;
            defer public_row.deinit(a);
            try std.testing.expectEqualStrings("{\"visits\":7}", public_row.public_json);
            try std.testing.expect(public_row.private_value == null);
            try std.testing.expectEqual(try @import("../ttl.zig").orderedRelationalVersion(update.index), public_version);
            for ([_]i64{ 3, 7 }, [_][]const u8{ "legacy", "visit" }) |visits, key| {
                const matches = try reopened.publicEqual(replica_reader, "by_visits", .{ .integer = visits });
                defer matches.close();
                var page = try matches.next(a, replica_reader, 10);
                defer page.deinit();
                try std.testing.expectEqual(@as(usize, 1), page.keys.len);
                try std.testing.expectEqualStrings(key, page.keys[0]);
                try std.testing.expect(!page.more);
            }
            try std.testing.expectError(error.IndexNotFound, reopened.publicEqual(replica_reader, "notes", .{ .keyword = marker }));
        }
        {
            const old = try reopened.openRange(replica_reader, .{ .lower = .{ .key = "new" }, .upper = .{ .key = "new" } });
            defer old.close();
            try std.testing.expectEqual(@as(u64, 10), old.orderedApplyReceipt().?.index);
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try reopened.applyCommittedConditional(deferred_insert, @splat(10), new_row, 3));
            const current = try reopened.openRange(replica_reader, .{ .lower = .{ .key = "new" }, .upper = .{ .key = "new" } });
            defer current.close();
            try std.testing.expectEqual(deferred_insert.index, current.orderedApplyReceipt().?.index);
            try std.testing.expectEqual(@as(u64, 10), old.orderedApplyReceipt().?.index);
            var before = try old.next(a, replica_reader, .{ .time_ns = std.time.ns_per_s });
            defer before.deinit(a);
            try std.testing.expectEqual(@as(usize, 0), before.rows.len);
            try std.testing.expect(!before.more);
            var after = try current.next(a, replica_reader, .{ .time_ns = std.time.ns_per_s });
            defer after.deinit(a);
            try std.testing.expectEqual(@as(usize, 1), after.rows.len);
            try std.testing.expectEqualStrings("new", after.rows[0].key);
        }
        const replica_doctor = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{ .principal = "alice", .roles = &.{ alias ++ rdr, alias ++ priv }, .sql_roles = &.{ rdr, priv }, .auth_revision = 7 }, replica_cfg.policy.principalScope(.read), now);
        var version: u64 = undefined;
        var recovered = (try reopened.getVersioned(a, replica_doctor, "visit", true, &version)).?;
        defer recovered.deinit(a);
        try std.testing.expectEqual(try @import("../ttl.zig").orderedRelationalVersion(update.index), version);
        try std.testing.expectEqualStrings("{\"visits\":7}", recovered.public_json);
        try std.testing.expectEqualSlices(u8, marker, recovered.private_value.?.bytes);
        try std.testing.expect((try reopened.getVersioned(a, replica_doctor, "unpublished", true, &version)) == null);
        var source_lookup = (try reopened.table().state().connection.db.lookup(a, "visit", .{ .include_all_fields = true })) orelse return error.TestUnexpectedResult;
        defer source_lookup.deinit(a);
        try std.testing.expectEqual(update.committed_at_ns, @as(i64, @intCast(source_lookup.version.?)));

        const legacy_wire: CommittedPosition = .{ .term = 2, .index = 12, .committed_at_ns = 90 };
        try reopened.applyCommittedVersioned(legacy_wire, &.{.{ .key = "visit", .row = .{ .public_json = pubrow, .private_value = marker } }});
        var refreshed = (try reopened.getVersioned(a, replica_doctor, "visit", false, &version)).?;
        defer refreshed.deinit(a);
        try std.testing.expectEqual(try @import("../ttl.zig").orderedRelationalVersion(legacy_wire.index), version);
        var legacy = (try reopened.getVersioned(a, replica_doctor, "legacy", false, &version)).?;
        defer legacy.deinit(a);
        try std.testing.expectEqual(@as(u64, 99), version);
        const migrate: CommittedPosition = .{ .term = 2, .index = 13, .committed_at_ns = 90 };
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try reopened.applyCommittedConditional(migrate, @splat(10), &.{.{
            .key = "legacy",
            .public_json = pubrow,
            .condition = .{ .preserve_private = version },
        }}, 3));
        var migrated = (try reopened.getVersioned(a, replica_doctor, "legacy", true, &version)).?;
        defer migrated.deinit(a);
        try std.testing.expectEqual(try @import("../ttl.zig").orderedRelationalVersion(migrate.index), version);
        try std.testing.expectEqualSlices(u8, marker, migrated.private_value.?.bytes);
        const inserted: CommittedPosition = .{ .term = 3, .index = 14, .committed_at_ns = 100 };
        const mutation: []const ColumnTable.ConditionalMutation = &.{.{
            .key = "retry-test",
            .public_json = pubrow,
            .private_value = marker,
            .condition = .absent,
        }};
        var tracked_roles: roles.PinnedRoles = .{
            .principal = "alice",
            .roles = &.{alias ++ wr},
            .sql_roles = &.{wr},
            .auth_revision = 7,
        };
        const ordinary_grant = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, tracked_roles, replica_cfg.policy.principalScope(.write), now);
        try std.testing.expectError(error.Forbidden, reopened.authorizeTrackedConditional(ordinary_grant, mutation, tracked));
        try std.testing.expectError(error.Forbidden, reopened.readTrackedOperation(ordinary_grant, tracked, 13));
        tracked_roles.managed_principal_instance = tracked.principal;
        const tracked_grant = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, tracked_roles, replica_cfg.policy.principalScope(.write), now);
        try reopened.authorizeTrackedConditional(tracked_grant, mutation, tracked);
        var different_principal = tracked;
        different_principal.principal[0] ^= 1;
        try std.testing.expectError(error.Forbidden, reopened.authorizeTrackedConditional(tracked_grant, mutation, different_principal));
        try std.testing.expectError(error.Forbidden, reopened.readTrackedOperation(tracked_grant, different_principal, 13));
        try std.testing.expect((try reopened.readTrackedOperation(tracked_grant, tracked, 13)) == .unknown);
        try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try reopened.applyTrackedConditional(inserted, @splat(14), mutation, 3, tracked));
        const checkpoint_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "conditional-checkpoint.aflite" });
        const checkpoint_receipt = (try reopened.appliedReceipt()).?;
        try std.testing.expectError(error.SourceFileChanged, reopened.copyReplicaArchiveSnapshot(cfg.signing_secret, checkpoint_path, .{ .term = inserted.term, .index = inserted.index - 1 }));
        try std.testing.expectError(error.SourceFileChanged, reopened.copyReplicaArchiveSnapshot(cfg.signing_secret, checkpoint_path, null));
        // These rejected staging attempts left the publication name free.
        try reopened.copyReplicaArchiveSnapshot(cfg.signing_secret, checkpoint_path, checkpoint_receipt.position);
        reopened.close();
        reopened_live = false;
        {
            const owner = try ColumnTable.open(a, io, replica_path, replica_cfg, schema, false);
            defer owner.close();
            const receipt = (try owner.operationResult(tracked, 14)).committed;
            try std.testing.expectEqual(@as(u64, 3), receipt.term);
            try std.testing.expectEqual(@as(u64, 14), receipt.index);
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, receipt.outcome);
            const retry_delete: []const ColumnTable.ConditionalMutation = &.{.{
                .key = "retry-test",
                .public_json = null,
                .condition = .{ .version = try @import("../ttl.zig").orderedRelationalVersion(14) },
            }};
            const retry: CommittedPosition = .{ .term = 4, .index = 15, .committed_at_ns = 101 };
            {
                try tmp.dir.rename("private", tmp.dir, "private-offline", io);
                defer tmp.dir.rename("private-offline", tmp.dir, "private", io) catch unreachable;
                // A retry may carry a newly evaluated preimage. The committed
                // logical intent determines the result before opening keys.
                const replacement: []const ColumnTable.ConditionalMutation = &.{.{
                    .key = "retry-test",
                    .public_json = "{\"visits\":42}",
                    .private_value = marker,
                    .condition = .{ .version = try @import("../ttl.zig").orderedRelationalVersion(14) },
                }};
                try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try owner.applyTrackedConditional(retry, @splat(15), replacement, 3, tracked));
            }
            try std.testing.expectEqualDeep(receipt, (try owner.operationResult(tracked, retry.index)).committed);
            var different = tracked;
            different.intent_digest[0] ^= 1;
            const conflicting: CommittedPosition = .{ .term = 4, .index = 16, .committed_at_ns = 102 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.operation_id_conflict, try owner.applyTrackedConditional(conflicting, @splat(16), retry_delete, 3, different));
            try std.testing.expect((try owner.operationResult(different, conflicting.index)) == .intent_conflict);
            different.principal[0] ^= 1;
            try std.testing.expect((try owner.operationResult(different, conflicting.index)) == .unknown);
            var no_match = tracked;
            no_match.id[0] ^= 1;
            no_match.observed_index = conflicting.index;
            const missing = [_]ColumnTable.ConditionalMutation{.{ .key = "arrives-later", .public_json = null, .condition = .missing }};
            const missing_position: CommittedPosition = .{ .term = 4, .index = 17, .committed_at_ns = 103 };
            try std.testing.expectError(error.InvalidBatchRequest, owner.applyCommittedConditional(missing_position, @splat(18), &missing, 3));
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.no_match, try owner.applyTrackedConditional(missing_position, @splat(18), &missing, 3, no_match));
            const appeared: CommittedPosition = .{ .term = 4, .index = 18, .committed_at_ns = 104 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.applied, try owner.applyCommittedConditional(appeared, @splat(19), &.{.{
                .key = "arrives-later",
                .public_json = pubrow,
                .private_value = marker,
                .condition = .absent,
            }}, 3));
            const replayed: CommittedPosition = .{ .term = 5, .index = 19, .committed_at_ns = 105 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.no_match, try owner.applyTrackedConditional(replayed, @splat(20), &.{.{
                .key = "arrives-later",
                .public_json = null,
                .condition = .{ .version = try @import("../ttl.zig").orderedRelationalVersion(appeared.index) },
            }}, 3, no_match));
            const receipt_no_match = (try owner.operationResult(no_match, replayed.index)).committed;
            try std.testing.expectEqual(missing_position.index, receipt_no_match.index);
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.no_match, receipt_no_match.outcome);
            var stale_absence = no_match;
            stale_absence.id[0] ^= 2;
            const stale_position: CommittedPosition = .{ .term = 5, .index = 20, .committed_at_ns = 106 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.version_conflict, try owner.applyTrackedConditional(stale_position, @splat(21), &missing, 3, stale_absence));
            const expired: CommittedPosition = .{ .term = 5, .index = tracked.observed_index + ColumnTable.Operation.retention_positions, .committed_at_ns = 107 };
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.operation_id_expired, try owner.applyTrackedConditional(expired, @splat(17), retry_delete, 3, tracked));
            try std.testing.expect((try owner.operationResult(tracked, expired.index)) == .expired);
            {
                const state = owner.table().state();
                var read = try state.connection.db.core.store.beginReadTxn();
                defer read.abort();
                const retired_key = ColumnTable.operationKey(tracked);
                try std.testing.expectError(error.NotFound, read.get(&retired_key));
            }
            const last = (try owner.appliedReceipt()).?;
            try std.testing.expectEqual(expired.index, last.position.index);
            try std.testing.expectEqual(ColumnTable.CommittedOutcome.operation_id_expired, last.proof.?.outcome);
            const reader_proof = try roles.sign(scratch, cfg.signing_secret, cfg.issuer, .{
                .principal = "bob",
                .roles = &.{alias ++ rdr},
                .sql_roles = &.{rdr},
                .auth_revision = 7,
            }, replica_cfg.policy.principalScope(.read), now);
            var kept = (try owner.get(a, reader_proof, "retry-test", false)).?;
            defer kept.deinit(a);
            try std.testing.expectEqualStrings(pubrow, kept.public_json);
            var arrived = (try owner.get(a, reader_proof, "arrives-later", false)).?;
            defer arrived.deinit(a);
            try std.testing.expectEqualStrings(pubrow, arrived.public_json);

            const archived = try ColumnTable.open(a, io, checkpoint_path, replica_cfg, schema, true);
            defer archived.close();
            try std.testing.expectEqualDeep(checkpoint_receipt, (try archived.appliedReceipt()).?);
            try std.testing.expectEqualDeep(receipt, (try archived.operationResult(tracked, inserted.index)).committed);
            var checkpoint_version: u64 = undefined;
            var checkpoint_row = (try archived.getVersioned(a, replica_doctor, "retry-test", true, &checkpoint_version)).?;
            defer checkpoint_row.deinit(a);
            try std.testing.expectEqual(try @import("../ttl.zig").orderedRelationalVersion(inserted.index), checkpoint_version);
            try std.testing.expectEqualSlices(u8, marker, checkpoint_row.private_value.?.bytes);
            const checkpoint_ttl = try @import("../ttl.zig").readSourceTimestamp(archived.table().state().connection.db.core.store, a, "retry-test");

            try tmp.dir.writeFile(io, .{ .sub_path = "recipient-keys", .data =
                \\{"active":"recipient","keys":[{"id":"recipient","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
            });
            var recipient_keys: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "recipient-keys", scratch) };
            {
                const codec = @import("../encrypted_backup.zig");
                const transfer_id: record.Identity = .{ .scope = "antfly/test/replica-transfer", .key = "cohort-11/term-3/index-14", .revision = 1 };
                var wire = std.Io.Writer.Allocating.init(a);
                defer wire.deinit();
                try std.testing.expectError(error.SourceFileChanged, archived.exportReplicaRows(replica_cfg.signing_secret, null, recipient_keys.provider(), transfer_id, &wire.writer));
                try std.testing.expectEqual(@as(usize, 0), wire.written().len);
                try archived.exportReplicaRows(replica_cfg.signing_secret, checkpoint_receipt.position, recipient_keys.provider(), transfer_id, &wire.writer);
                try std.testing.expect(std.mem.indexOf(u8, wire.written(), marker) == null);
                var encrypted_rows: std.Io.Reader = .fixed(wire.written());
                var opener = try codec.Opener.initScoped(a, recipient_keys.provider(), &encrypted_rows, transfer_id, 16 * 1024 * 1024);
                defer opener.deinit(a);
                try std.testing.expectEqualSlices(u8, Table.replica_rows_magic, opener.manifest.bytes[0..8]);
                try std.testing.expectEqual(checkpoint_receipt.position.index, std.mem.readInt(u64, opener.manifest.bytes[48..56], .little));
                var found = false;
                while (try opener.nextFrame()) |frame| found = found or std.mem.indexOf(u8, frame, marker) != null;
                try std.testing.expect(found);
            }
            const recipient_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "recipient.aflite" });
            var recipient_cfg = replica_cfg;
            recipient_cfg.file_keys = recipient_keys.provider();
            recipient_cfg.field_keys = recipient_keys.provider();
            recipient_cfg.signing_secret = "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr";
            recipient_cfg.replica.?.store_enrollment = @splat(7);
            recipient_cfg.enrolled_file_id = null;
            recipient_cfg.enrollment = .{ .reserved = try EnrollmentReservation.createForOwner(a, io, recipient_cfg.policy, recipient_cfg.issuer, schema, recipient_cfg.signing_secret, recipient_cfg.replica) };
            const image = try std.Io.Dir.cwd().readFileAlloc(io, checkpoint_path, a, .limited(16 * 1024 * 1024));
            defer a.free(image);
            var image_digest: [32]u8 = undefined;
            Sha.hash(image, &image_digest, .{});
            {
                const recipient = try ColumnTable.provision(a, io, recipient_path, recipient_cfg, schema);
                defer recipient.close();
                const enrolled = try recipient.signedEnrollment(recipient_cfg.signing_secret);
                recipient_cfg.enrollment = .{ .confirmed = enrolled.tag };
                recipient_cfg.enrolled_file_id = enrolled.file_id;
                try std.testing.expectError(error.Forbidden, archived.copyReplicaImportPage(recipient, replica_cfg.signing_secret, replica_cfg.signing_secret, image_digest, checkpoint_receipt.position, 1));
                try std.testing.expectError(error.SourceFileChanged, archived.copyReplicaImportPage(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, null, 1));
                const page = try archived.copyReplicaImportPage(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, checkpoint_receipt.position, 1);
                try std.testing.expectEqual(@as(u64, 1), page.rows_copied);
                try std.testing.expect(!page.complete);
                try std.testing.expectError(error.InvalidManagedApplyIdentity, archived.finishReplicaImport(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, checkpoint_receipt.position));
            }
            {
                const recipient = try ColumnTable.open(a, io, recipient_path, recipient_cfg, schema, false);
                defer recipient.close();
                var wrong_image = image_digest;
                wrong_image[0] ^= 1;
                try std.testing.expectError(error.SourceFileChanged, archived.copyReplicaImportPage(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, wrong_image, checkpoint_receipt.position, 2));
                const page = try archived.copyReplicaImportPage(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, checkpoint_receipt.position, 256);
                try std.testing.expect(page.complete);
                try std.testing.expect((try recipient.appliedReceipt()) == null);
                try archived.finishReplicaImport(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, checkpoint_receipt.position);
                try archived.finishReplicaImport(recipient, replica_cfg.signing_secret, recipient_cfg.signing_secret, image_digest, checkpoint_receipt.position);
                const recipient_doctor = try roles.sign(scratch, recipient_cfg.signing_secret, recipient_cfg.issuer, .{
                    .principal = "alice",
                    .roles = &.{ alias ++ rdr, alias ++ priv },
                    .sql_roles = &.{ rdr, priv },
                    .auth_revision = 7,
                }, recipient_cfg.policy.principalScope(.read), now);
                var recovered_version: u64 = undefined;
                var imported_row = (try recipient.getVersioned(a, recipient_doctor, "retry-test", true, &recovered_version)).?;
                defer imported_row.deinit(a);
                try std.testing.expectEqual(checkpoint_version, recovered_version);
                try std.testing.expectEqual(checkpoint_ttl, try @import("../ttl.zig").readSourceTimestamp(recipient.table().state().connection.db.core.store, a, "retry-test"));
                try std.testing.expectEqualSlices(u8, marker, imported_row.private_value.?.bytes);
            }
            {
                const recipient = try ColumnTable.open(a, io, recipient_path, recipient_cfg, schema, true);
                defer recipient.close();
                try std.testing.expectEqualDeep(checkpoint_receipt, (try recipient.appliedReceipt()).?);
                try std.testing.expectEqualDeep(receipt, (try recipient.operationResult(tracked, inserted.index)).committed);
            }
            {
                var stream_cfg = recipient_cfg;
                stream_cfg.replica.?.store_enrollment = @splat(8);
                stream_cfg.enrolled_file_id = null;
                stream_cfg.enrollment = .{ .reserved = try EnrollmentReservation.createForOwner(a, io, stream_cfg.policy, stream_cfg.issuer, schema, stream_cfg.signing_secret, stream_cfg.replica) };
                const stream_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "stream-recipient.aflite" });
                const stream_recipient = try ColumnTable.provision(a, io, stream_path, stream_cfg, schema);
                var stream_open = true;
                defer if (stream_open) stream_recipient.close();
                const stream_enrollment = try stream_recipient.signedEnrollment(stream_cfg.signing_secret);
                stream_cfg.enrollment = .{ .confirmed = stream_enrollment.tag };
                stream_cfg.enrolled_file_id = stream_enrollment.file_id;
                const transfer_id: record.Identity = .{ .scope = "antfly/test/replica-transfer", .key = "stream-recipient/cut-14", .revision = 1 };
                var wire = std.Io.Writer.Allocating.init(a);
                defer wire.deinit();
                try archived.exportReplicaRows(replica_cfg.signing_secret, checkpoint_receipt.position, recipient_keys.provider(), transfer_id, &wire.writer);
                var wrong_position: std.Io.Reader = .fixed(wire.written());
                try std.testing.expectError(error.InvalidManagedApplyIdentity, stream_recipient.importReplicaRows(stream_cfg.signing_secret, null, recipient_keys.provider(), transfer_id, &wrong_position, 16 * 1024 * 1024));
                var incoming_rows: std.Io.Reader = .fixed(wire.written());
                try std.testing.expect(try stream_recipient.importReplicaRows(stream_cfg.signing_secret, checkpoint_receipt.position, recipient_keys.provider(), transfer_id, &incoming_rows, 16 * 1024 * 1024) > 1);
                const stream_doctor = try roles.sign(scratch, stream_cfg.signing_secret, stream_cfg.issuer, .{
                    .principal = "alice",
                    .roles = &.{ alias ++ rdr, alias ++ priv },
                    .sql_roles = &.{ rdr, priv },
                    .auth_revision = 7,
                }, stream_cfg.policy.principalScope(.read), now);
                var version_after_stream: u64 = undefined;
                var row_after_stream = (try stream_recipient.getVersioned(a, stream_doctor, "retry-test", true, &version_after_stream)).?;
                defer row_after_stream.deinit(a);
                try std.testing.expectEqual(checkpoint_version, version_after_stream);
                try std.testing.expectEqual(checkpoint_ttl, try @import("../ttl.zig").readSourceTimestamp(stream_recipient.table().state().connection.db.core.store, a, "retry-test"));
                try std.testing.expectEqualSlices(u8, marker, row_after_stream.private_value.?.bytes);
                stream_recipient.close();
                stream_open = false;
                const cold_stream_recipient = try ColumnTable.open(a, io, stream_path, stream_cfg, schema, true);
                defer cold_stream_recipient.close();
                try std.testing.expectEqualDeep(checkpoint_receipt, (try cold_stream_recipient.appliedReceipt()).?);
                try std.testing.expectEqualDeep(receipt, (try cold_stream_recipient.operationResult(tracked, inserted.index)).committed);
                const successor_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "stream-successor.aflite" });
                var successor_input: std.Io.Reader = .fixed(wire.written());
                try cold_stream_recipient.stageReplicaCheckpoint(stream_cfg.signing_secret, checkpoint_receipt, recipient_keys.provider(), transfer_id, &successor_input, 16 * 1024 * 1024, successor_path);
                const successor = try ColumnTable.open(a, io, successor_path, stream_cfg, schema, true);
                defer successor.close();
                try std.testing.expectEqual(stream_enrollment.file_id, try successor.verifiedArchiveFileId(stream_cfg.signing_secret));
                try std.testing.expectEqualDeep(checkpoint_receipt, (try successor.appliedReceipt()).?);
                try std.testing.expectEqualDeep(receipt, (try successor.operationResult(tracked, inserted.index)).committed);
                var original_generation = try cold_stream_recipient.table().state().authenticatedGeneration();
                defer original_generation.deinit(a);
                var successor_generation = try successor.table().state().authenticatedGeneration();
                defer successor_generation.deinit(a);
                try std.testing.expect(!std.crypto.timing_safe.eql(record.DataKey, original_generation.cipher.key, successor_generation.cipher.key));

                try tmp.dir.writeFile(io, .{ .sub_path = "rotated-file-keys", .data =
                    \\{"active":"rotated-file","keys":[{"id":"rotated-file","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]}
                });
                try tmp.dir.writeFile(io, .{ .sub_path = "rotated-field-keys", .data =
                    \\{"active":"rotated-field","keys":[{"id":"rotated-field","key":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}]}
                });
                var rotated_disk: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "rotated-file-keys", scratch) };
                var rotated_field: Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "rotated-field-keys", scratch) };
                const wrapping: ReplicaCheckpointKeys = .{
                    .file = rotated_disk.provider(),
                    .field = rotated_field.provider(),
                    .file_key_id = "rotated-file",
                    .field_key_id = "rotated-field",
                };
                const rotated_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "rotated-successor.aflite" });
                var wrong_keys = wrapping;
                wrong_keys.field_key_id = "recipient";
                var wrong_input: std.Io.Reader = .fixed(wire.written());
                try std.testing.expectError(error.InvalidProtectedFieldPolicy, cold_stream_recipient.stageReplicaCheckpointWithKeys(stream_cfg.signing_secret, checkpoint_receipt, recipient_keys.provider(), transfer_id, &wrong_input, 16 * 1024 * 1024, rotated_path, wrong_keys));
                try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, rotated_path, .{}));

                var rotated_input: std.Io.Reader = .fixed(wire.written());
                try cold_stream_recipient.stageReplicaCheckpointWithKeys(stream_cfg.signing_secret, checkpoint_receipt, recipient_keys.provider(), transfer_id, &rotated_input, 16 * 1024 * 1024, rotated_path, wrapping);
                var rotated_cfg = stream_cfg;
                rotated_cfg.file_keys = wrapping.file;
                rotated_cfg.field_keys = wrapping.field;
                rotated_cfg.file_wrapping_key_id = wrapping.file_key_id;
                rotated_cfg.provision_field_wrapping_key_id = wrapping.field_key_id;
                const rotated = try ColumnTable.open(a, io, rotated_path, rotated_cfg, schema, true);
                defer rotated.close();
                try std.testing.expectEqual(stream_enrollment.file_id, try rotated.verifiedArchiveFileId(rotated_cfg.signing_secret));
                try std.testing.expectEqualDeep(checkpoint_receipt, (try rotated.appliedReceipt()).?);
                try std.testing.expectEqualDeep(receipt, (try rotated.operationResult(tracked, inserted.index)).committed);
                var rotated_row = (try rotated.getVersioned(a, stream_doctor, "retry-test", true, &version_after_stream)).?;
                defer rotated_row.deinit(a);
                try std.testing.expectEqual(checkpoint_version, version_after_stream);
                try std.testing.expectEqualSlices(u8, marker, rotated_row.private_value.?.bytes);
                var rotated_generation = try rotated.table().state().authenticatedGeneration();
                defer rotated_generation.deinit(a);
                try std.testing.expect(!std.crypto.timing_safe.eql(record.DataKey, original_generation.cipher.key, rotated_generation.cipher.key));
                const before_field = (try cold_stream_recipient.table().state().secret()).*;
                const after_field = (try rotated.table().state().secret()).*;
                try std.testing.expect(!std.crypto.timing_safe.eql(record.DataKey, before_field, after_field));
                if (ColumnTable.open(a, io, rotated_path, stream_cfg, schema, true)) |opened| {
                    opened.close();
                    return error.TestUnexpectedResult;
                } else |_| {}
            }
            try std.testing.expect((try archived.get(a, reader_proof, "arrives-later", false)) == null);
        }
    }
    for ([_][]const u8{ "relational_indexes", "primary_key", "unique_constraints", "foreign_keys", "checks", "generated", "ttl", "triggers" }) |kind| {
        const unsupported = try std.fmt.allocPrint(scratch, "{{\"{s}\":[\"notes\"],{s}", .{ kind, schema[1..] });
        try std.testing.expectError(error.InvalidProtectedColumnPolicy, ColumnTable.create(a, io, path, cfg, unsupported));
    }
    var enrolled: Config = undefined;
    {
        const t = try ColumnTable.create(a, io, path, cfg, schema);
        defer t.close();
        enrolled = try testEnrolledConfig(cfg, t);
        const underlying = &t.table().state().connection.db;
        try std.testing.expect(underlying.usesRelationalStorage());
        try std.testing.expect(underlying.indexGeneration(@import("../../common/full_text_index_defaults.zig").default_full_text_index_name) == null);
        try t.insert(author, "one", pubrow, marker);
        try std.testing.expectError(error.UniqueConstraintViolation, t.insert(author, "one", "{\"visits\":99}", "replacement"));
        {
            const next_path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(path).?, "rekey-column.aflite" });
            const newer = try ColumnTable.create(a, io, next_path, cfg, schema);
            defer newer.close();
            const successor = try newer.confirmEnrollment(cfg.signing_secret);
            try t.fieldRekeyFence(cfg.signing_secret, successor, .install);
            const progress = try t.copyFieldRekeyPage(newer, cfg.signing_secret, 4);
            try t.fieldRekeyFence(cfg.signing_secret, successor, .release);
            try std.testing.expect(progress.complete and progress.rows_copied == 1);
            var recovered = (try newer.get(a, doctor, "one", true)).?;
            defer recovered.deinit(a);
            try std.testing.expectEqualSlices(u8, marker, recovered.private_value.?.bytes);
        }

        for ([_][]const u8{ "\x01private", "splitstate:one", "splitdelta:one", "\x00catalog" }) |reserved|
            try std.testing.expectError(error.InvalidProtectedDocumentKey, t.delete(author, reserved));
        try std.testing.expectError(error.InvalidProtectedRow, t.put(author, "one", "{\"visits\":\"3\"}", marker));
        try std.testing.expectError(error.InvalidProtectedRow, t.put(author, "one", "{\"notes\":\"manual\"}", marker));
        const rk = try @import("../internal_keys.zig").relationalRowKeyAlloc(scratch, "one");
        const packed_row = (try underlying.core.getStoreValue(scratch, rk)).?;
        try std.testing.expect(std.mem.startsWith(u8, packed_row, "AROW"));
        try std.testing.expect(std.mem.indexOf(u8, packed_row, marker) == null);
        var first_version: u64 = undefined;
        var redacted = (try t.getVersioned(a, reader, "one", false, &first_version)).?;
        defer redacted.deinit(a);
        try std.testing.expectEqualStrings(pubrow, redacted.public_json);
        try std.testing.expect(redacted.private_value == null and first_version != 0);
        try t.put(author, "one", pubrow, marker);
        const overwritten = (try underlying.core.getStoreValue(scratch, rk)).?;
        try std.testing.expect(!std.mem.eql(u8, packed_row, overwritten));
        try std.testing.expectError(error.Forbidden, t.get(a, native, "one", false));
        try std.testing.expectError(error.Forbidden, t.get(a, reader, "one", true));
        var next_version: u64 = undefined;
        var plain = (try t.getVersioned(a, doctor, "one", true, &next_version)).?;
        defer plain.deinit(a);
        try std.testing.expect(next_version != first_version);
        try std.testing.expectEqualStrings(pubrow, plain.public_json);
        try std.testing.expectEqualSlices(u8, marker, plain.private_value.?.bytes);
        const stored = (try underlying.get(scratch, "one")).?;
        const state = t.table().state();
        const admitted_before_freeze = try state.admit(author, .write, false);
        const successor: [16]u8 = @splat(7);
        try t.fieldRekeyFence(cfg.signing_secret, successor, .install);
        try std.testing.expectError(error.FileBusy, state.commitGranted(admitted_before_freeze, .{
            .writes = &.{.{ .key = "one", .value = stored }},
            .sync_level = .write,
        }));
        try t.fieldRekeyFence(cfg.signing_secret, successor, .release);
        try std.testing.expectError(error.Forbidden, t.replacePublic(reader, "one", "{\"visits\":4}", next_version));
        try std.testing.expectError(error.VersionConflict, t.replacePublic(author, "one", "{\"visits\":4}", first_version));
        try std.testing.expectError(error.VersionConflict, t.replacePublic(author, "absent", "{\"visits\":4}", 0));
        try std.testing.expectError(error.InvalidProtectedRow, t.replacePublic(author, "one", "{\"visits\":4,\"notes\":\"override\"}", next_version));
        try t.replacePublic(author, "one", "{\"visits\":4}", next_version);
        const changed = (try underlying.get(scratch, "one")).?;
        var prior = try parseDocument(a, stored, 2 * max_document, false);
        defer prior.deinit();
        var updated = try parseDocument(a, changed, 2 * max_document, false);
        defer updated.deinit();
        try std.testing.expectEqualStrings(prior.value.object.get("notes").?.string, updated.value.object.get("notes").?.string);
        var changed_version: u64 = undefined;
        var changed_public = (try t.getVersioned(a, reader, "one", false, &changed_version)).?;
        defer changed_public.deinit(a);
        try std.testing.expect(changed_version != next_version);
        try std.testing.expectEqualStrings("{\"visits\":4}", changed_public.public_json);
        var preserved = (try t.get(a, doctor, "one", true)).?;
        defer preserved.deinit(a);
        try std.testing.expectEqualSlices(u8, marker, preserved.private_value.?.bytes);
        for ([_]i64{ 3, 4 }) |visits| {
            const matches = try t.publicEqual(reader, "by_visits", .{ .integer = visits });
            defer matches.close();
            var page = try matches.next(a, reader, 2);
            defer page.deinit();
            if (visits == 4) {
                try std.testing.expectEqual(@as(usize, 1), page.keys.len);
                try std.testing.expectEqualStrings("one", page.keys[0]);
            } else try std.testing.expectEqual(@as(usize, 0), page.keys.len);
        }
        try t.replacePublic(author, "one", pubrow, changed_version);
        try underlying.batch(.{ .writes = &.{.{ .key = "two", .value = stored }}, .sync_level = .write });
        try std.testing.expectError(error.AuthenticationFailed, t.get(a, doctor, "two", true));
        var two_version: u64 = undefined;
        var second = (try t.getVersioned(a, reader, "two", false, &two_version)).?;
        defer second.deinit(a);
        try std.testing.expect(two_version > 1);
        try std.testing.expectError(error.VersionConflict, t.deleteVersioned(author, "two", two_version - 1));
        try t.deleteVersioned(author, "two", two_version);
        try std.testing.expect((try t.get(a, reader, "two", false)) == null);
    }
    try std.testing.expectError(error.Forbidden, Table.open(a, io, path, enrolled, true));
    try std.testing.expectError(error.Unavailable, db.Connection.openWithOptions(a, path, .query_readonly, .{ .file_key_provider = disk.provider() }));
    try std.testing.expectError(error.Unavailable, db.Connection.openOrCreateWithOptions(a, path, .{ .file_key_provider = disk.provider() }));
    try std.testing.expectError(error.Unavailable, db.Connection.createWithOptions(a, path, false, .{ .file_key_provider = disk.provider() }));
    const other_schema = try std.mem.replaceOwned(u8, scratch, schema, "integer", "keyword");
    try std.testing.expectError(error.Forbidden, ColumnTable.open(a, io, path, enrolled, other_schema, true));
    try std.testing.expectError(error.Unavailable, @import("antfly_source_root").antfly_sources.lite_restore_staging.stageAfliteRestoreBackupWithOptions(a, path, "vitals", "portable", "file:///unused", .{ .file_key_provider = disk.provider(), .staging_dir = std.fs.path.dirname(path) }));
    var public_cfg = enrolled;
    public_cfg.field_keys = null;
    {
        const t = try ColumnTable.open(a, io, path, public_cfg, schema, true);
        defer t.close();
        var public = (try t.get(a, reader, "one", false)).?;
        defer public.deinit(a);
        try std.testing.expectEqualStrings(pubrow, public.public_json);
        try std.testing.expect(public.private_value == null);
        try std.testing.expectError(error.ProtectedFieldKeyRequired, t.get(a, doctor, "one", true));
        try std.testing.expectError(error.ReadOnly, t.delete(author, "one"));
        try std.testing.expectError(error.Forbidden, t.publicEqual(native, "by_visits", .{ .integer = 3 }));
        try std.testing.expectError(error.IndexNotFound, t.publicEqual(reader, "notes", .{ .integer = 3 }));
        try std.testing.expectError(error.InvalidProtectedIndexValue, t.publicEqual(reader, "by_visits", .{ .keyword = "3" }));
        const matches = try t.publicEqual(reader, "by_visits", .{ .integer = 3 });
        defer matches.close();
        var page = try matches.next(a, reader, 128);
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.keys.len);
        try std.testing.expectEqualStrings("one", page.keys[0]);
        var sql_rows = try t.queryPublic(a, reader, "SELECT visits FROM vitals WHERE visits = $1", &.{.{ .integer = 3 }});
        defer sql_rows.deinit();
        try std.testing.expectEqual(@as(usize, 1), sql_rows.output.rows.len);
        try std.testing.expectEqual(@import("../../sql/ast.zig").ColumnType.integer, sql_rows.output.columns[0].type);
        try std.testing.expectEqualStrings("3", sql_rows.output.rows[0][0].string);
        try std.testing.expectError(error.Forbidden, t.queryPublic(a, native, "SELECT visits FROM vitals", &.{}));
        try std.testing.expectError(error.UnsupportedProtectedSql, t.queryPublic(a, reader, "DELETE FROM vitals", &.{}));
        try std.testing.expectError(error.UndefinedColumn, t.queryPublic(a, reader, "SELECT notes FROM vitals", &.{}));
        try std.testing.expectError(error.UndefinedColumn, t.queryPublic(a, reader, "SELECT visits FROM vitals WHERE notes IS NOT NULL", &.{}));
        epoch.store(5, .release);
        try std.testing.expectError(error.Forbidden, matches.next(a, reader, 128));
        try std.testing.expectError(error.Forbidden, t.get(a, doctor, "one", true));
        try std.testing.expectError(error.Forbidden, enrolled.sqlPrincipalScope(.read, 4));
    }
    const fresh_author = try roles.sign(scratch, enrolled.signing_secret, enrolled.issuer, .{ .principal = "alice", .roles = &.{alias ++ wr}, .sql_roles = &.{wr}, .auth_revision = 7 }, try enrolled.sqlPrincipalScope(.write, 5), now);
    const fresh_doctor = try roles.sign(scratch, enrolled.signing_secret, enrolled.issuer, .{ .principal = "alice", .roles = &.{ alias ++ rdr, alias ++ priv }, .sql_roles = &.{ rdr, priv }, .auth_revision = 7 }, try enrolled.sqlPrincipalScope(.read, 5), now);
    {
        const writer = try ColumnTable.open(a, io, path, public_cfg, schema, false);
        defer writer.close();
        var version: u64 = undefined;
        var original = (try writer.getVersioned(a, fresh_doctor, "one", false, &version)).?;
        defer original.deinit(a);
        try std.testing.expectError(error.ProtectedFieldKeyRequired, writer.put(fresh_author, "one", "{\"visits\":4}", marker));
        try writer.replacePublic(fresh_author, "one", "{\"visits\":4}", version);
    }
    const t = try ColumnTable.open(a, io, path, enrolled, schema, false);
    defer t.close();
    var cold = (try t.get(a, fresh_doctor, "one", true)).?;
    defer cold.deinit(a);
    try std.testing.expectEqualStrings("{\"visits\":4}", cold.public_json);
    try std.testing.expectEqualSlices(u8, marker, cold.private_value.?.bytes);
    {
        const stale = try t.publicEqual(fresh_doctor, "by_visits", .{ .integer = 3 });
        defer stale.close();
        var page = try stale.next(a, fresh_doctor, 1);
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 0), page.keys.len);
    }
    try t.delete(fresh_author, "one");
    try std.testing.expect((try t.get(a, fresh_doctor, "one", true)) == null);
    try t.put(fresh_author, "one", pubrow, "");
    var empty = (try t.get(a, fresh_doctor, "one", true)).?;
    defer empty.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), empty.private_value.?.bytes.len);
    revision.store(8, .release);
    try std.testing.expectError(error.Forbidden, t.get(a, fresh_doctor, "one", true));
    // Use the same authenticated credential and SQL role signer as pgwire's
    // catalog admission. A read-limited API key cannot mint a write proof.
    const mgr = @import("../../usermgr/user_manager.zig");
    const sql = @import("../../system_catalog/privileges.zig");
    var store = mgr.MemoryStore.init(a);
    defer store.deinit();
    var policies = @import("antfly_casbin").MemoryAdapter.init(a);
    defer policies.deinit();
    var manager = try mgr.UserManager.init(a, store.iface(), try mgr.initDefaultEnforcer(a, policies.iface()));
    defer manager.deinit();
    var perm = try mgr.Permission.initOwned(a, .table, policy.table, .read);
    defer perm.deinit(a);
    var user = try manager.createUser("hospital_reader", "test-password", &.{perm});
    defer user.deinit(a);
    var api_key = try manager.createApiKey(user.username, "public", &.{perm}, &.{}, null);
    defer api_key.deinit(a);
    var authenticated = try manager.validateApiKey(api_key.key.key_id, api_key.key_secret);
    defer authenticated.deinit(a);
    const credential = try std.fmt.allocPrint(scratch, "api-key:{s}", .{api_key.key.key_id});
    const read_role: sql.Role = .{ .id = 1, .instance = @splat(0x11), .name = "public_reader", .creator = .bootstrap };
    var grant: mgr.UserManager.SqlDelegation = .{ .principal_instance = authenticated.user_instance_id, .required = sql.Access.bit(.select), .roles = &.{read_role} };
    revision.store(manager.role_revision, .release);
    const sql_reader = try manager.signRowPolicySqlRolesAuthorized(scratch, authenticated.username, credential, policy.table, grant, enrolled.signing_secret, enrolled.issuer, try enrolled.sqlPrincipalScope(.read, 5), now);
    const public_index = try t.publicEqual(sql_reader, "by_visits", .{ .integer = 3 });
    defer public_index.close();
    var public_keys = try public_index.next(a, sql_reader, 1);
    defer public_keys.deinit();
    try std.testing.expectEqualStrings("one", public_keys.keys[0]);
    try std.testing.expectError(error.Forbidden, t.get(a, sql_reader, "one", true));
    grant.required = sql.Access.bit(.update);
    try std.testing.expectError(error.Forbidden, manager.signRowPolicySqlRolesAuthorized(scratch, authenticated.username, credential, policy.table, grant, enrolled.signing_secret, enrolled.issuer, try enrolled.sqlPrincipalScope(.write, 5), now));
}
