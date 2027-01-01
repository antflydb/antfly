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

//! Native metadata authority for immutable external-lake index generations.
//! Builder leases and published coverage are pinned with the table definition.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const manifest = @import("../serverless/segment/sidecar_manifest.zig");
const base = @import("../serverless/manifest/base_source.zig");
const artifacts = @import("../serverless/manifest/artifact_ref.zig");
pub const max_json_bytes: usize = 256 * 1024;
pub const max_artifacts: usize = 256;
pub const Digest = [32]u8;
pub const Token = [16]u8;
pub const DirectoryRef = struct { artifact_id: []const u8, checksum: []const u8, byte_len: u64, count: u32 };
pub const max_directory_artifacts: usize = 4096;
pub const native_reader_protocol: u16 = 103;

fn validateReaderProtocol(protocol: u16) !void {
    if (protocol != native_reader_protocol) return error.InvalidLakeIndexCatalog;
}
pub const max_contributions: usize = 1024 * 1024;
pub const max_directory_bytes: usize = 16 * 1024 * 1024;
/// Physical namespace plus a named connection for current credential lookup.
/// Credentials are never copied into publication metadata.
pub const StoreLocator = struct {
    /// Stable type identity across independently analyzed native owners.
    pub const Protocol = enum { filesystem, s3, gcs, azure_blob };
    version: u16 = 1,
    protocol: Protocol,
    connection: ?[]const u8 = null,
    bucket: []const u8,
    prefix: []const u8,
    root: []const u8,
    tls: bool = true,
    filesystem_namespace: ?Digest = null,
    pub fn validate(self: StoreLocator) !void {
        if (self.bucket.len == 0 or self.root.len == 0 or self.bucket.len > 1024 or self.prefix.len > 8192 or self.root.len > 8192) return error.InvalidLakeIndexCatalog;
        if (self.connection) |connection| if (connection.len == 0 or connection.len > 1024) return error.InvalidLakeIndexCatalog;
        switch (self.version) {
            1 => if (self.filesystem_namespace != null or (self.protocol == .filesystem) != (self.connection == null)) return error.InvalidLakeIndexCatalog,
            2 => {
                if (self.protocol != .filesystem or self.connection == null or self.prefix.len == 0) return error.InvalidLakeIndexCatalog;
                if (std.mem.allEqual(u8, &(self.filesystem_namespace orelse return error.InvalidLakeIndexCatalog), 0)) return error.InvalidLakeIndexCatalog;
            },
            else => return error.InvalidLakeIndexCatalog,
        }
        if (self.protocol != .filesystem and std.mem.indexOfAny(u8, self.root, "@?#") != null) return error.InvalidLakeIndexCatalog;
    }
};
pub const Signature = struct {
    desired: Digest,
    source: Digest,
    credentials: Digest,
    store: Digest,
    pub fn validate(self: Signature) !void {
        inline for (@typeInfo(Signature).@"struct".field_names) |field_name| if (std.mem.allEqual(u8, &@field(self, field_name), 0)) return error.InvalidLakeIndexCatalog;
    }
};
pub const Attempt = struct {
    reader_protocol: u16 = native_reader_protocol,
    store_locator: ?StoreLocator = null,
    generation: u64,
    token: Token,
    signature: Signature,
    started_at_ms: u64,
    lease_expires_at_ms: u64,
    fn validate(self: Attempt) !void {
        try validateReaderProtocol(self.reader_protocol);
        if (self.store_locator) |locator| try locator.validate();
        try self.signature.validate();
        if (self.generation == 0 or std.mem.allEqual(u8, &self.token, 0) or self.lease_expires_at_ms <= self.started_at_ms) return error.InvalidLakeIndexCatalog;
    }
};
pub const ReductionRange = struct { first: Digest, last: Digest, files: u32 };
pub const FileContribution = struct {
    /// Authenticated Patricia-tree bounds permit path-copy file updates.
    /// Absent on legacy reductions; those reconcile once before delta reuse.
    radix: ?ReductionRange = null,
    file: Digest,
    recipe: Digest,
    name: []const u8,
    artifact: artifacts.ArtifactRef,
    /// Lookup identities owned by this reduction node: two children and at
    /// most 64 range aliases. null identifies legacy records without ownership.
    owned: ?[]const Digest = null,
    /// Incoming ownership edges, including publication roots. Protocol 28
    /// directories maintain these counts transactionally in the immutable tree.
    references: u32 = 0,
};
pub const CloudRetentionCertificate = struct {
    version: u8 = 1,
    until_ms: u64,
    roots: []const Digest,
    binding: Digest,
};
pub const CloudVacuumProgress = struct { cutoff: u64 = 0, proof: ?Digest = null, after: ?Digest = null, done: bool = false };
pub const CloudNavigationPage = struct { ref: artifacts.ProviderGenerationRef, body: []const u8 };
pub const CloudGenerations = struct {
    navigation: []const CloudNavigationPage = &.{},
    bootstrap: []const ProviderLocator = &.{},
    root: artifacts.ProviderGenerationRef,
    complete: bool = false,
    vacuum: CloudVacuumProgress = .{},
    certificate: ?CloudRetentionCertificate = null,
    pub fn jsonStringify(self: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.navigation.len != 0) return stream.write(.{ .root = self.root, .complete = self.complete, .vacuum = self.vacuum, .certificate = self.certificate, .bootstrap = self.bootstrap, .navigation = self.navigation });
        if (self.bootstrap.len == 0) return stream.write(.{ .root = self.root, .complete = self.complete, .vacuum = self.vacuum, .certificate = self.certificate });
        return stream.write(.{ .root = self.root, .complete = self.complete, .vacuum = self.vacuum, .certificate = self.certificate, .bootstrap = self.bootstrap });
    }
};
pub const ProviderLocator = struct {
    id: []const u8,
    bytes: u64,
    generation: []const u8,
    retention_until_ms: u64 = 0,
};
pub const OpeningBundle = struct {
    artifact: artifacts.ArtifactRef,
    decoded_bytes: u32,
    /// Optional publication-authenticated bootstrap selector. It avoids a
    /// dependent map-page read for this seed only, never other artifacts.
    provider_generation: ?[]const u8 = null,
    provider_locators: []const ProviderLocator = &.{},
    pub fn jsonStringify(self: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.provider_locators.len != 0) return stream.write(.{ .artifact = self.artifact, .decoded_bytes = self.decoded_bytes, .provider_generation = self.provider_generation, .provider_locators = self.provider_locators });
        if (self.provider_generation) |generation| return stream.write(.{ .artifact = self.artifact, .decoded_bytes = self.decoded_bytes, .provider_generation = generation });
        return stream.write(.{ .artifact = self.artifact, .decoded_bytes = self.decoded_bytes });
    }
};
/// Private, fenced construction receipts. They never satisfy an index
/// declaration and are dropped from completed serving publications.
pub const ConstructionWork = struct {
    name: []const u8,
    manifest: artifacts.ArtifactRef,
};
pub const Publication = struct {
    reader_protocol: u16 = native_reader_protocol,
    /// Recovery checkpoints exclude the unavailable serving publication from
    /// subsequent attempts while retaining its authority until replacement.
    reuse_published: bool = true,
    store_locator: ?StoreLocator = null,
    namespace: ?Digest = null,
    generation: u64,
    token: Token,
    signature: Signature,
    published_at_ms: u64,
    base_source: base.BaseSourceDescriptor,
    inventory: artifacts.ArtifactRef,
    source_navigation: ?artifacts.ArtifactRef = null,
    /// Authenticated logical identity and relocation state, in this publication cut.
    row_identity: ?artifacts.ArtifactRef = null,
    /// Optional immutable cache seeds. They never replace source, credential,
    /// generation or reader-retention admission. Missing bundles fall back to
    /// the original authenticated artifacts.
    opening_bundles: []const OpeningBundle = &.{},
    construction: []const ConstructionWork = &.{},
    declarations: []const manifest.DeclaredArtifact = &.{},
    directory: ?DirectoryRef = null,
    cloud_generations: ?CloudGenerations = null,
    file_contributions: []const FileContribution = &.{},
    /// Hydration-only authenticated tree reference; serialization retains the directory.
    contribution_index: ?[]const u8 = null,
    contribution_roots: []const Digest = &.{},
    contribution_ownership_version: u16 = 0,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "reader_protocol", "reuse_published", "store_locator", "namespace", "generation", "token", "signature", "published_at_ms", "base_source", "inventory", "source_navigation", "row_identity" }) |name| {
            try writer.objectField(name);
            try writer.write(@field(self, name));
        }
        if (self.directory) |directory| {
            try writer.objectField("directory");
            try writer.write(directory);
        } else {
            try writer.objectField("declarations");
            try writer.write(self.declarations);
        }
        if (self.construction.len != 0) {
            try writer.objectField("construction");
            try writer.write(self.construction);
        }
        try writer.objectField("cloud_generations");
        try writer.write(self.cloud_generations);
        if (self.opening_bundles.len != 0) {
            try writer.objectField("opening_bundles");
            try writer.write(self.opening_bundles);
        }
        try writer.endObject();
    }
    pub fn validate(self: Publication) !void {
        try validateReaderProtocol(self.reader_protocol);
        if (self.opening_bundles.len > 4) return error.InvalidLakeIndexCatalog;
        var locator_count: usize = 0;
        for (self.opening_bundles) |bundle| {
            if (bundle.provider_locators.len != 0 and self.cloud_generations == null) return error.InvalidLakeIndexCatalog;
            locator_count += bundle.provider_locators.len;
            if (locator_count > 128) return error.InvalidLakeIndexCatalog;
            for (bundle.provider_locators) |locator| {
                if (locator.id.len == 0 or locator.id.len > 512 or locator.bytes == 0 or locator.bytes > 32 * 1024 * 1024 or locator.generation.len == 0 or locator.generation.len > 4096 or std.mem.eql(u8, locator.generation, "null")) return error.InvalidLakeIndexCatalog;
            }
            if (bundle.provider_generation) |generation| if (generation.len == 0 or generation.len > 4096 or std.mem.eql(u8, generation, "null")) return error.InvalidLakeIndexCatalog;
            if (bundle.artifact.kind != .doc_values or bundle.artifact.metadata_version != 1 or bundle.artifact.byte_len > 5 * 1024 * 1024 or bundle.decoded_bytes < 5 or bundle.decoded_bytes > 4 * 1024 * 1024) return error.InvalidLakeIndexCatalog;
            try artifactValid(bundle.artifact);
        }
        if (self.construction.len > max_artifacts) return error.InvalidLakeIndexCatalog;
        for (self.construction, 0..) |work, ordinal| {
            if (work.name.len == 0 or work.name.len > 128 or work.manifest.kind != .doc_values or work.manifest.metadata_version != 1 or work.manifest.byte_len > 1024 * 1024) return error.InvalidLakeIndexCatalog;
            try artifactValid(work.manifest);
            for (self.construction[0..ordinal]) |previous| if (std.mem.eql(u8, previous.name, work.name)) return error.InvalidLakeIndexCatalog;
        }
        if (self.cloud_generations) |cloud| {
            try cloud.root.validate();
            if (cloud.navigation.len > 17) return error.InvalidLakeIndexCatalog;
            var navigation_bytes: usize = 0;
            for (cloud.navigation, 0..) |page, i| {
                try page.ref.validate();
                if (page.body.len != page.ref.byte_len or page.body.len > 32 * 1024 -| navigation_bytes) return error.InvalidLakeIndexCatalog;
                navigation_bytes += page.body.len;
                for (cloud.navigation[0..i]) |prior| if (std.mem.eql(u8, prior.ref.artifact_id, page.ref.artifact_id)) return error.InvalidLakeIndexCatalog;
            }
            if (cloud.bootstrap.len > 32) return error.InvalidLakeIndexCatalog;
            for (cloud.bootstrap, 0..) |locator, i| {
                if (locator.id.len == 0 or locator.id.len > 512 or locator.bytes == 0 or locator.bytes > 32 * 1024 * 1024 or locator.generation.len == 0 or locator.generation.len > 4096 or std.mem.eql(u8, locator.generation, "null")) return error.InvalidLakeIndexCatalog;
                for (cloud.bootstrap[0..i]) |prior| if (std.mem.eql(u8, prior.id, locator.id)) return error.InvalidLakeIndexCatalog;
            }
            if (cloud.certificate) |certificate| {
                if (!cloud.complete or certificate.version != 1 or certificate.until_ms == 0 or certificate.until_ms > cloud.root.retention_until_ms or certificate.roots.len == 0 or certificate.roots.len > 4096 or std.mem.allEqual(u8, &certificate.binding, 0)) return error.InvalidLakeIndexCatalog;
                for (certificate.roots, 0..) |root, i| if (i != 0 and std.mem.order(u8, &certificate.roots[i - 1], &root) != .lt) return error.InvalidLakeIndexCatalog;
            }
        }
        if (self.store_locator) |locator| try locator.validate();
        if (self.namespace) |namespace| if (std.mem.allEqual(u8, &namespace, 0)) return error.InvalidLakeIndexCatalog;
        if (self.generation == 0 or std.mem.allEqual(u8, &self.token, 0) or self.declarations.len > (if (self.directory != null) max_directory_artifacts else max_artifacts)) return error.InvalidLakeIndexCatalog;
        if (self.directory) |directory| {
            if (directory.count > max_directory_artifacts or directory.byte_len > max_directory_bytes or (self.declarations.len != 0 and self.declarations.len != directory.count)) return error.InvalidLakeIndexCatalog;
            try artifactValid(.{ .kind = .doc_values, .artifact_id = directory.artifact_id, .checksum = directory.checksum, .byte_len = directory.byte_len });
        }
        if (self.file_contributions.len > max_contributions) return error.InvalidLakeIndexCatalog;
        for (self.file_contributions) |contribution| {
            if (contribution.name.len == 0 or contribution.name.len > 128 or std.mem.allEqual(u8, &contribution.file, 0) or std.mem.allEqual(u8, &contribution.recipe, 0) or contribution.artifact.kind != .algebraic_segment) return error.InvalidLakeIndexCatalog;
            try artifactValid(contribution.artifact);
        }
        try self.signature.validate();
        try self.base_source.validate();
        switch (self.base_source) {
            .external_parquet, .external_iceberg => {},
            else => return error.InvalidLakeIndexCatalog,
        }
        if (self.source_navigation) |navigation| {
            if (navigation.kind != .doc_values or (navigation.metadata_version != 2 and navigation.metadata_version != 3 and navigation.metadata_version != 4)) return error.InvalidLakeIndexCatalog;
            try artifactValid(navigation);
        }
        if (self.row_identity) |identity| {
            if (self.source_navigation == null or identity.kind != .doc_values or identity.metadata_version != 2) return error.InvalidLakeIndexCatalog;
            try artifactValid(identity);
        }
        try artifactValid(self.inventory);
        if (self.inventory.kind != .external_base_source) return error.InvalidLakeIndexCatalog;
        // Paged inventory closure is reachable through the mandatory source
        // navigation root.
        if (self.inventory.metadata_version > 1 or (self.inventory.metadata_version == 1 and self.source_navigation == null)) return error.InvalidLakeIndexCatalog;
        const source = switch (self.base_source) {
            .external_parquet, .external_iceberg => |v| v,
            else => unreachable,
        };
        if (source.file_inventory_artifact == null or !std.mem.eql(u8, source.file_inventory_artifact.?, self.inventory.artifact_id)) return error.InvalidLakeIndexCatalog;
        // Logical relocation carries original index bindings. The serving
        // selector authenticates the certificate, exact closure and both cuts
        // before any consumer can bypass physical snapshot binding.
        if (self.row_identity != null) try (manifest.Manifest{ .artifacts = self.declarations }).validate() else try manifest.validateManifestAgainstBaseSource(.{ .artifacts = self.declarations }, self.base_source);
        for (self.declarations) |declaration| {
            if (declaration.name.len > 128) return error.InvalidLakeIndexCatalog;
            try artifactValid(declaration.artifact);
        }
    }
};
pub const Failure = struct {
    generation: u64,
    desired: Digest,
    reason: []const u8,
    retry_at_ms: u64,
};
pub const State = struct {
    version: u16 = 1,
    namespace: ?Digest = null,
    generation: u64 = 0,
    pending: ?Attempt = null,
    published: ?Publication = null,
    /// Partial roots are resumable build inputs, never a serving publication.
    checkpoint: ?Publication = null,
    failure: ?Failure = null,
    pub fn validate(self: State) !void {
        if (self.version != 1) return error.InvalidLakeIndexCatalog;
        if (self.namespace) |namespace| if (std.mem.allEqual(u8, &namespace, 0)) return error.InvalidLakeIndexCatalog;
        if (self.pending) |attempt| {
            try attempt.validate();
            if (attempt.generation != self.generation or self.failure != null) return error.InvalidLakeIndexCatalog;
        }
        if (self.published) |publication| {
            try publication.validate();
            if (publication.construction.len != 0) return error.InvalidLakeIndexCatalog;
            if (publication.namespace != null and !std.meta.eql(publication.namespace, self.namespace)) return error.InvalidLakeIndexCatalog;
            if (publication.generation > self.generation or (self.pending != null and publication.generation >= self.pending.?.generation)) return error.InvalidLakeIndexCatalog;
        }
        if (self.checkpoint) |saved| {
            try saved.validate();
            if (!std.meta.eql(saved.namespace, self.namespace) or saved.generation > self.generation) return error.InvalidLakeIndexCatalog;
            if (self.pending) |attempt| if (!std.meta.eql(saved.signature, attempt.signature)) return error.InvalidLakeIndexCatalog;
            if (self.published) |ready| if (saved.generation <= ready.generation) return error.InvalidLakeIndexCatalog;
        }
        if (self.failure) |failure| {
            if (failure.generation != self.generation or failure.reason.len == 0 or failure.reason.len > 512 or std.mem.allEqual(u8, &failure.desired, 0)) return error.InvalidLakeIndexCatalog;
            if (self.published) |publication| if (publication.generation >= failure.generation) return error.InvalidLakeIndexCatalog;
        }
    }
    /// The returned state borrows an earlier publication. Serialize it before
    /// releasing the parsed old catalog or any builder-owned declaration.
    pub fn begin(self: State, signature: Signature, token: Token, now_ms: u64, lease_ms: u64) !State {
        try self.validate();
        try signature.validate();
        if (self.pending) |attempt| if (attempt.lease_expires_at_ms > now_ms and std.meta.eql(attempt.signature, signature)) return error.LakeIndexBuildInProgress;
        var next = self;
        next.generation = std.math.add(u64, self.generation, 1) catch return error.LakeIndexGenerationExhausted;
        next.pending = .{ .reader_protocol = native_reader_protocol, .generation = next.generation, .token = token, .signature = signature, .started_at_ms = now_ms, .lease_expires_at_ms = std.math.add(u64, now_ms, lease_ms) catch return error.InvalidLakeIndexCatalog };
        next.failure = null;
        if (next.checkpoint) |saved| if (!std.meta.eql(saved.signature, signature)) {
            next.checkpoint = null;
        };
        try next.validate();
        return next;
    }
    pub fn saveCheckpoint(self: State, saved: Publication, now_ms: u64) !State {
        try self.validate();
        const attempt = self.pending orelse return error.LakeIndexPublicationFenceChanged;
        if (!std.meta.eql(saved.namespace, self.namespace) or !std.meta.eql(saved.signature, attempt.signature) or
            saved.generation != attempt.generation or !std.mem.eql(u8, &saved.token, &attempt.token) or
            now_ms < attempt.started_at_ms or now_ms >= attempt.lease_expires_at_ms or saved.published_at_ms != now_ms or
            saved.reader_protocol != attempt.reader_protocol or !try locatorEqual(std.heap.page_allocator, saved.store_locator, attempt.store_locator)) return error.LakeIndexPublicationFenceChanged;
        var next = self;
        next.checkpoint = saved;
        try next.validate();
        return next;
    }
    /// Discard unusable derived work without releasing the current build lease.
    pub fn discardCheckpoint(self: State, token: Token, now_ms: u64) !State {
        try self.validate();
        const attempt = self.pending orelse return error.LakeIndexPublicationFenceChanged;
        if (!std.mem.eql(u8, &attempt.token, &token) or now_ms < attempt.started_at_ms or now_ms >= attempt.lease_expires_at_ms) return error.LakeIndexPublicationFenceChanged;
        var next = self;
        next.checkpoint = null;
        try next.validate();
        return next;
    }
    pub fn publish(self: State, publication: Publication, now_ms: u64) !State {
        try self.validate();
        if (publication.construction.len != 0) return error.InvalidLakeIndexCatalog;
        if (!std.meta.eql(self.namespace, publication.namespace)) return error.LakeIndexPublicationFenceChanged;
        const attempt = self.pending orelse return error.LakeIndexPublicationFenceChanged;
        if (attempt.reader_protocol != publication.reader_protocol or !try locatorEqual(std.heap.page_allocator, attempt.store_locator, publication.store_locator)) return error.LakeIndexPublicationFenceChanged;
        if (!std.mem.eql(u8, &attempt.token, &publication.token) or attempt.generation != publication.generation or !std.meta.eql(attempt.signature, publication.signature) or now_ms < attempt.started_at_ms or now_ms >= attempt.lease_expires_at_ms or publication.published_at_ms != now_ms) return error.LakeIndexPublicationFenceChanged;
        var next = self;
        next.pending = null;
        next.published = publication;
        next.checkpoint = null;
        next.failure = null;
        try next.validate();
        return next;
    }
    pub fn fail(self: State, token: Token, reason: []const u8, retry_at_ms: u64) !State {
        try self.validate();
        const attempt = self.pending orelse return error.LakeIndexPublicationFenceChanged;
        if (!std.mem.eql(u8, &attempt.token, &token)) return error.LakeIndexPublicationFenceChanged;
        var next = self;
        next.pending = null;
        next.failure = .{ .generation = attempt.generation, .desired = attempt.signature.desired, .reason = reason, .retry_at_ms = retry_at_ms };
        try next.validate();
        return next;
    }
    pub fn renew(self: State, token: Token, now_ms: u64, lease_ms: u64) !State {
        try self.validate();
        const attempt = self.pending orelse return error.LakeIndexPublicationFenceChanged;
        if (!std.mem.eql(u8, &attempt.token, &token) or now_ms < attempt.started_at_ms or now_ms >= attempt.lease_expires_at_ms) return error.LakeIndexPublicationFenceChanged;
        var next = self;
        next.pending.?.lease_expires_at_ms = @max(attempt.lease_expires_at_ms, std.math.add(u64, now_ms, lease_ms) catch return error.InvalidLakeIndexCatalog);
        try next.validate();
        return next;
    }
    pub fn clear(self: State) !State {
        try self.validate();
        return .{ .namespace = self.namespace, .generation = std.math.add(u64, self.generation, 1) catch return error.LakeIndexGenerationExhausted };
    }
};
fn artifactValid(ref: artifacts.ArtifactRef) !void {
    if (ref.artifact_id.len == 0 or ref.artifact_id.len > 512 or ref.byte_len == 0 or ref.checksum.len != 64) return error.InvalidLakeIndexCatalog;
    for (ref.checksum) |byte| if (!std.ascii.isHex(byte)) return error.InvalidLakeIndexCatalog;
}
pub fn parse(a: A, bytes: []const u8) !std.json.Parsed(State) {
    if (bytes.len > max_json_bytes) return error.InvalidLakeIndexCatalog;
    const parsed = try record_reader.parseFromSlice(State, a, if (bytes.len == 0) "{}" else bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}
pub fn encode(a: A, state: State) ![]u8 {
    try state.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, state, .{});
    errdefer a.free(bytes);
    if (bytes.len > max_json_bytes) return error.InvalidLakeIndexCatalog;
    return bytes;
}
fn part(hash: *std.crypto.hash.sha2.Sha256, bytes: []const u8) void {
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, @intCast(bytes.len), .little);
    hash.update(&length);
    hash.update(bytes);
}
/// Only target schema/index semantics participate. The transitional read
/// schema is a serving projection, not a build input: finalizing it must not
/// invalidate an immutable index built for the same target schema.
pub fn desiredFingerprint(a: A, table: anytype) !Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    // v16 fences bounded interval summaries and corrected nullable proofs.
    // Endpoint metadata migrates independently of reusable native payloads.
    hash.update("native-lake-index-definition-v16");
    var id: [8]u8 = undefined;
    std.mem.writeInt(u64, &id, table.table_id, .little);
    hash.update(&id);
    part(&hash, table.name);
    part(&hash, table.schema_json);
    // The digest participates in replicated admission. Allocation failures
    // must abort/retry the operation, never select another fingerprint.
    const aliases = @import("../api/index_aliases.zig");
    const physical = try aliases.physicalProjectionIfNeeded(a, table.indexes_json);
    defer if (physical) |bytes| a.free(bytes);
    part(&hash, physical orelse table.indexes_json);
    return hash.finalResult();
}

test "external lake desired publication survives target read schema finalization" {
    var table: @import("../common/topology_records.zig").TableRecord = .{ .table_id = 4, .name = "lake", .schema_json = "target", .read_schema_json = "previous", .indexes_json = "indexes" };
    const expected = try desiredFingerprint(std.testing.allocator, table);
    table.read_schema_json = "";
    try std.testing.expectEqual(expected, try desiredFingerprint(std.testing.allocator, table));
    table.schema_json = "changed target";
    try std.testing.expect(!std.mem.eql(u8, &expected, &(try desiredFingerprint(std.testing.allocator, table))));
}

test "metadata.lake index leases fence expiry retries and changed sources" {
    const signature: Signature = .{ .desired = @splat(1), .source = @splat(2), .credentials = @splat(3), .store = @splat(4) };
    const first = try (State{}).begin(signature, @splat(1), 100, 20);
    try std.testing.expectError(error.LakeIndexBuildInProgress, first.begin(signature, @splat(2), 101, 20));
    const retry = try first.begin(signature, @splat(2), 120, 20);
    try std.testing.expectEqual(@as(u64, 2), retry.generation);
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, retry.fail(@splat(1), "late worker", 200));
    const failed = try retry.fail(@splat(2), "source changed", 200);
    const bytes = try encode(std.testing.allocator, failed);
    defer std.testing.allocator.free(bytes);
    var parsed = try parse(std.testing.allocator, bytes);
    defer parsed.deinit();
    try std.testing.expectEqualStrings("source changed", parsed.value.failure.?.reason);
    var changed = signature;
    changed.source = @splat(9);
    const replacement = try first.begin(changed, @splat(3), 101, 20);
    try std.testing.expectEqual(@as(u64, 2), replacement.generation);
    try std.testing.expectError(error.InvalidLakeIndexCatalog, parse(std.testing.allocator, "{\"version\":2}"));
}

pub fn publicationEqual(a: A, left: ?Publication, right: ?Publication) !bool {
    if (left == null or right == null) return left == null and right == null;
    const first = try std.json.Stringify.valueAlloc(a, left.?, .{});
    defer a.free(first);
    const second = try std.json.Stringify.valueAlloc(a, right.?, .{});
    defer a.free(second);
    return std.mem.eql(u8, first, second);
}
/// Replicas enforce structural lease transitions deterministically. The
/// publishing coordinator separately checks wall-clock expiry before append.
pub fn transitionAllowed(a: A, before: anytype, after: anytype) !bool {
    if (std.mem.eql(u8, before.lake_index_catalog_json, after.lake_index_catalog_json)) return true;
    var old = try parse(a, before.lake_index_catalog_json);
    defer old.deinit();
    var next = try parse(a, after.lake_index_catalog_json);
    defer next.deinit();
    const previous = old.value;
    const replacement = next.value;
    if (!std.meta.eql(previous.namespace, replacement.namespace)) {
        if (previous.namespace != null or replacement.namespace == null or replacement.generation != previous.generation +| 1 or replacement.pending == null) return false;
    }
    // Dropping every retained root still advances the durable attempt counter.
    if (replacement.generation == previous.generation +| 1 and replacement.generation > previous.generation) {
        if (replacement.pending) |attempt| {
            return std.mem.eql(u8, &attempt.signature.desired, &(try desiredFingerprint(a, after))) and
                replacement.failure == null and try publicationEqual(a, previous.published, replacement.published) and
                (if (replacement.checkpoint) |saved| std.meta.eql(saved.signature, attempt.signature) and try publicationEqual(a, previous.checkpoint, saved) else true);
        }
        return replacement.published == null and replacement.failure == null and replacement.checkpoint == null;
    }
    if (replacement.generation != previous.generation) return false;
    const attempt = previous.pending orelse return false;
    if (!try publicationEqual(a, previous.checkpoint, replacement.checkpoint)) {
        if (replacement.checkpoint) |saved| {
            if (replacement.pending == null or saved.generation != attempt.generation or !std.mem.eql(u8, &saved.token, &attempt.token) or
                !std.meta.eql(saved.signature, attempt.signature) or saved.published_at_ms < attempt.started_at_ms or
                saved.published_at_ms >= attempt.lease_expires_at_ms or saved.reader_protocol != attempt.reader_protocol or
                !try locatorEqual(a, saved.store_locator, attempt.store_locator)) return false;
        } else if (replacement.failure != null) return false;
    }
    if (replacement.pending) |renewed| {
        return renewed.generation == attempt.generation and std.mem.eql(u8, &renewed.token, &attempt.token) and
            renewed.reader_protocol == attempt.reader_protocol and try locatorEqual(a, renewed.store_locator, attempt.store_locator) and
            std.meta.eql(renewed.signature, attempt.signature) and renewed.started_at_ms == attempt.started_at_ms and
            renewed.lease_expires_at_ms >= attempt.lease_expires_at_ms and replacement.failure == null and
            try publicationEqual(a, previous.published, replacement.published);
    }
    if (replacement.failure) |failure| {
        return failure.generation == attempt.generation and std.mem.eql(u8, &failure.desired, &attempt.signature.desired) and
            try publicationEqual(a, previous.published, replacement.published);
    }
    const publication = replacement.published orelse return false;
    return publication.generation == attempt.generation and std.mem.eql(u8, &publication.token, &attempt.token) and
        publication.reader_protocol == attempt.reader_protocol and try locatorEqual(a, publication.store_locator, attempt.store_locator) and
        std.meta.eql(publication.signature, attempt.signature) and std.mem.eql(u8, &publication.signature.desired, &(try desiredFingerprint(a, after))) and
        publication.published_at_ms >= attempt.started_at_ms and publication.published_at_ms < attempt.lease_expires_at_ms;
}

fn locatorEqual(a: A, left: ?StoreLocator, right: ?StoreLocator) !bool {
    const before = try std.json.Stringify.valueAlloc(a, left, .{});
    defer a.free(before);
    const after = try std.json.Stringify.valueAlloc(a, right, .{});
    defer a.free(after);
    return std.mem.eql(u8, before, after);
}

test "metadata.lake index reopens a v0.3.0 serving publication and resumes its checkpoint" {
    const a = std.testing.allocator;
    // Encoded by v0.3.0 State.begin, publish, begin and saveCheckpoint.
    var reopened = try parse(a, @embedFile("testdata/v0.3.0-lake-index.json"));
    defer reopened.deinit();
    const state = reopened.value;
    try std.testing.expectEqual(@as(u64, 1), state.published.?.generation);
    try std.testing.expectEqualStrings("inventory", state.published.?.inventory.artifact_id);
    const pending = state.pending.?;
    const resumed = try state.begin(pending.signature, @splat('7'), pending.lease_expires_at_ms, 20);
    try std.testing.expectEqualDeep(state.published, resumed.published);
    var ready = resumed.checkpoint.?;
    try std.testing.expectEqualStrings("bulk-progress", ready.construction[0].manifest.artifact_id);
    ready.construction = &.{};
    ready.generation = resumed.generation;
    ready.token = resumed.pending.?.token;
    ready.published_at_ms = pending.lease_expires_at_ms + 1;
    const finished = try resumed.publish(ready, ready.published_at_ms);
    try std.testing.expectEqual(@as(u64, 3), finished.published.?.generation);
    try std.testing.expect(finished.checkpoint == null and finished.pending == null);
}

test "metadata.lake index opening publication preserves ready roots and fences changed definitions" {
    const a = std.testing.allocator;
    const Table = @import("../common/topology_records.zig").TableRecord;
    var table: Table = .{ .table_id = 4, .name = "lake", .schema_json = "{}" };
    const signature: Signature = .{ .desired = try desiredFingerprint(std.testing.allocator, table), .source = @splat(2), .credentials = @splat(3), .store = @splat(4) };
    const attempt = try (State{}).begin(signature, @splat(5), 100, 20);
    const inventory: artifacts.ArtifactRef = .{ .artifact_id = "inventory", .kind = .external_base_source, .byte_len = 42, .checksum = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" };
    const publication: Publication = .{
        .reader_protocol = attempt.pending.?.reader_protocol,
        .generation = attempt.generation,
        .token = attempt.pending.?.token,
        .signature = signature,
        .published_at_ms = 101,
        .base_source = .{ .external_parquet = .{ .format = .parquet_prefix, .source_uri = "s3://bucket/lake", .snapshot_id = "snapshot", .schema_fingerprint = "schema", .file_inventory_artifact = inventory.artifact_id } },
        .inventory = inventory,
        .declarations = &.{},
    };
    const plain_bytes = try std.json.Stringify.valueAlloc(a, publication, .{});
    defer a.free(plain_bytes);
    try std.testing.expect(std.mem.indexOf(u8, plain_bytes, "opening_bundles") == null);
    var accelerated = publication;
    accelerated.opening_bundles = &.{.{ .artifact = .{ .kind = .doc_values, .metadata_version = 1, .artifact_id = "bundle", .checksum = inventory.checksum, .byte_len = 128 }, .decoded_bytes = 1024 }};
    try accelerated.validate();
    const accelerated_bytes = try std.json.Stringify.valueAlloc(a, accelerated, .{});
    defer a.free(accelerated_bytes);
    const roundtrip = try std.json.parseFromSlice(Publication, a, accelerated_bytes, .{});
    defer roundtrip.deinit();
    try roundtrip.value.validate();
    try std.testing.expectEqual(@as(usize, 1), roundtrip.value.opening_bundles.len);
    try std.testing.expect(std.mem.indexOf(u8, accelerated_bytes, "provider_generation") == null);
    var hinted_bundle = accelerated.opening_bundles[0];
    hinted_bundle.provider_generation = "provider-version";
    accelerated.opening_bundles = &.{hinted_bundle};
    const hinted_bytes = try std.json.Stringify.valueAlloc(a, accelerated, .{});
    defer a.free(hinted_bytes);
    const hinted = try std.json.parseFromSlice(Publication, a, hinted_bytes, .{});
    defer hinted.deinit();
    try hinted.value.validate();
    try std.testing.expectEqualStrings("provider-version", hinted.value.opening_bundles[0].provider_generation.?);
    var located = accelerated;
    var map_id: [175]u8 = @splat('0');
    @memcpy(map_id[0..7], "sha256:");
    @memcpy(map_id[7..71], inventory.checksum);
    @memcpy(map_id[71..78], ":graph:");
    map_id[142] = ':';
    located.cloud_generations = .{ .root = .{ .artifact_id = &map_id, .checksum = inventory.checksum, .byte_len = 42, .generation = "map-version" } };
    var located_bundle = hinted_bundle;
    located_bundle.provider_locators = &.{.{ .id = &map_id, .bytes = 42, .generation = "payload-version" }};
    located.opening_bundles = &.{located_bundle};
    const located_bytes = try std.json.Stringify.valueAlloc(a, located, .{});
    defer a.free(located_bytes);
    const located_roundtrip = try std.json.parseFromSlice(Publication, a, located_bytes, .{});
    defer located_roundtrip.deinit();
    try located_roundtrip.value.validate();
    try std.testing.expectEqualStrings("payload-version", located_roundtrip.value.opening_bundles[0].provider_locators[0].generation);
    located.cloud_generations = null;
    try std.testing.expectError(error.InvalidLakeIndexCatalog, located.validate());
    hinted_bundle.provider_generation = "";
    accelerated.opening_bundles = &.{hinted_bundle};
    try std.testing.expectError(error.InvalidLakeIndexCatalog, accelerated.validate());
    accelerated.opening_bundles = roundtrip.value.opening_bundles;
    var paged = publication;
    paged.inventory.metadata_version = 1;
    try std.testing.expectError(error.InvalidLakeIndexCatalog, paged.validate());
    paged.namespace = @splat(1);
    paged.source_navigation = .{ .kind = .doc_values, .metadata_version = 4, .artifact_id = "navigation", .byte_len = 42, .checksum = inventory.checksum };
    try paged.validate();
    for (0..native_reader_protocol) |protocol| {
        var invalid_attempt = attempt.pending.?;
        invalid_attempt.reader_protocol = @intCast(protocol);
        try std.testing.expectError(error.InvalidLakeIndexCatalog, invalid_attempt.validate());
        var invalid_reader = publication;
        invalid_reader.reader_protocol = @intCast(protocol);
        try std.testing.expectError(error.InvalidLakeIndexCatalog, invalid_reader.validate());
    }
    var private = publication;
    var work_manifest = inventory;
    work_manifest.kind = .doc_values;
    work_manifest.metadata_version = 1;
    private.construction = &.{.{ .name = "dense", .manifest = work_manifest }};
    try private.validate();
    var unsupported_manifest = work_manifest;
    unsupported_manifest.metadata_version = 2;
    var unsupported_work = private;
    unsupported_work.construction = &.{.{ .name = "dense", .manifest = unsupported_manifest }};
    try std.testing.expectError(error.InvalidLakeIndexCatalog, unsupported_work.validate());
    private.opening_bundles = accelerated.opening_bundles;
    const private_bytes = try std.json.Stringify.valueAlloc(a, private, .{});
    defer a.free(private_bytes);
    const private_roundtrip = try std.json.parseFromSlice(Publication, a, private_bytes, .{});
    defer private_roundtrip.deinit();
    try private_roundtrip.value.validate();
    try std.testing.expectEqual(@as(usize, 1), private_roundtrip.value.construction.len);
    try std.testing.expectEqual(@as(usize, 1), private_roundtrip.value.opening_bundles.len);
    private.opening_bundles = &.{};
    _ = try attempt.saveCheckpoint(private, 101);
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.saveCheckpoint(private, attempt.pending.?.lease_expires_at_ms));
    var stale_work = private;
    stale_work.token[0] ^= 1;
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.saveCheckpoint(stale_work, 101));
    try std.testing.expectError(error.InvalidLakeIndexCatalog, attempt.publish(private, 101));
    var invalid_serving = attempt;
    invalid_serving.pending = null;
    invalid_serving.published = private;
    try std.testing.expectError(error.InvalidLakeIndexCatalog, invalid_serving.validate());
    private.construction = &.{};
    try private.validate();
    const without_work_bytes = try std.json.Stringify.valueAlloc(a, private, .{});
    defer a.free(without_work_bytes);
    try std.testing.expect(std.mem.indexOf(u8, without_work_bytes, "construction") == null);
    var future = publication;
    future.reader_protocol = native_reader_protocol + 1;
    try std.testing.expectError(error.InvalidLakeIndexCatalog, future.validate());
    const building_bytes = try encode(a, attempt);
    defer a.free(building_bytes);
    var building = table;
    building.lake_index_catalog_json = building_bytes;
    try std.testing.expect(try transitionAllowed(a, table, building));
    const checkpointed = try attempt.saveCheckpoint(publication, 101);
    const discarded = try checkpointed.discardCheckpoint(attempt.pending.?.token, 102);
    try std.testing.expect(discarded.checkpoint == null);
    try std.testing.expectEqualDeep(attempt.pending, discarded.pending);
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, checkpointed.discardCheckpoint(@splat(9), 102));
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, checkpointed.discardCheckpoint(attempt.pending.?.token, 99));
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, checkpointed.discardCheckpoint(attempt.pending.?.token, 120));
    const checkpoint_bytes = try encode(a, checkpointed);
    defer a.free(checkpoint_bytes);
    var checkpoint_table = building;
    checkpoint_table.lake_index_catalog_json = checkpoint_bytes;
    try std.testing.expect(try transitionAllowed(a, building, checkpoint_table));
    try std.testing.expect(try transitionAllowed(a, checkpoint_table, building));
    var stolen = discarded;
    stolen.pending.?.token = @splat(9);
    const stolen_bytes = try encode(a, stolen);
    defer a.free(stolen_bytes);
    var stolen_table = building;
    stolen_table.lake_index_catalog_json = stolen_bytes;
    try std.testing.expect(!try transitionAllowed(a, checkpoint_table, stolen_table));
    const ready = try attempt.publish(publication, 101);
    const ready_bytes = try encode(a, ready);
    defer a.free(ready_bytes);
    var published = building;
    published.lake_index_catalog_json = ready_bytes;
    try std.testing.expect(try transitionAllowed(a, building, published));
    var parsed = try parse(a, ready_bytes);
    defer parsed.deinit();
    try std.testing.expectEqualStrings("inventory", parsed.value.published.?.inventory.artifact_id);
    try std.testing.expectEqualStrings("snapshot", parsed.value.published.?.base_source.external_parquet.snapshot_id);
    var stale = publication;
    stale.reader_protocol = 0;
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.publish(stale, 101));
    stale = publication;
    stale.token = @splat(6);
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.publish(stale, 101));
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.publish(publication, 120));
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.publish(publication, 99));
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.publish(publication, 102));
    const renewal = try attempt.renew(attempt.pending.?.token, 119, 20);
    try std.testing.expectEqual(@as(u64, 139), renewal.pending.?.lease_expires_at_ms);
    try std.testing.expectError(error.LakeIndexPublicationFenceChanged, attempt.renew(attempt.pending.?.token, 120, 20));
    table.indexes_json = "{\"changed\":{}}";
    var changed = published;
    changed.indexes_json = table.indexes_json;
    try std.testing.expect(try transitionAllowed(a, published, changed));
    var invalid_publication = published;
    invalid_publication.indexes_json = table.indexes_json;
    try std.testing.expect(!try transitionAllowed(a, building, invalid_publication));
    var changed_signature = signature;
    changed_signature.desired = try desiredFingerprint(std.testing.allocator, table);
    const rebuild = try ready.begin(changed_signature, @splat(7), 200, 20);
    const rebuild_bytes = try encode(a, rebuild);
    defer a.free(rebuild_bytes);
    var rebuilding = changed;
    rebuilding.lake_index_catalog_json = rebuild_bytes;
    try std.testing.expect(try transitionAllowed(a, changed, rebuilding));
    try std.testing.expectEqual(@as(u64, 1), rebuild.published.?.generation);
    const failure = try rebuild.fail(@splat(7), "changed object", 300);
    const failure_bytes = try encode(a, failure);
    defer a.free(failure_bytes);
    var failed = rebuilding;
    failed.lake_index_catalog_json = failure_bytes;
    try std.testing.expect(try transitionAllowed(a, rebuilding, failed));
    try std.testing.expectEqual(@as(u64, 1), failure.published.?.generation);
    const cleared = try failure.clear();
    const cleared_bytes = try encode(a, cleared);
    defer a.free(cleared_bytes);
    var empty = failed;
    empty.lake_index_catalog_json = cleared_bytes;
    try std.testing.expect(try transitionAllowed(a, failed, empty));
    try std.testing.expect(!try transitionAllowed(a, failed, table));
}

fn cloneQueryDefinitionFaultCase(a: A) !void {
    const domain = @import("../system_catalog/domain.zig");
    const table: @import("../common/topology_records.zig").TableRecord = .{ .table_id = 4, .name = "lake", .storage = .{ .engine = .object }, .object_storage_generation = 11, .schema_json = "schema", .read_schema_json = "read schema", .indexes_json = "indexes", .lake_index_catalog_json = "{\"generation\":7}" };
    const copy = try domain.QueryDefinition.fromTable(table).clone(a);
    defer copy.deinit(a);
    try std.testing.expectEqualStrings(table.lake_index_catalog_json, copy.lake_index_catalog_json);
    try std.testing.expect(copy.lake_index_catalog_json.ptr != table.lake_index_catalog_json.ptr);
    const encoded = try std.json.Stringify.valueAlloc(a, copy, .{});
    defer a.free(encoded);
    var decoded = try record_reader.parseFromSlice(domain.QueryDefinition, a, encoded, .{ .allocate = .alloc_always });
    defer decoded.deinit();
    try std.testing.expectEqualStrings(table.lake_index_catalog_json, decoded.value.lake_index_catalog_json);
    try std.testing.expectEqual(table.table_id, decoded.value.table_id);
    try std.testing.expectEqual(table.object_storage_generation, decoded.value.object_storage_generation);
}

test "metadata.lake index query definitions own publication bytes under allocation failures" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, cloneQueryDefinitionFaultCase, .{});
    const a = std.testing.allocator;
    const table: @import("../common/topology_records.zig").TableRecord = .{ .table_id = 4, .name = "lake", .schema_json = "schema" };
    const bytes = try std.json.Stringify.valueAlloc(a, @import("../system_catalog/domain.zig").QueryDefinition.fromTable(table), .{});
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "lake_index_catalog_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "object_storage_generation") == null);
    const table_bytes = try std.json.Stringify.valueAlloc(a, table, .{});
    defer a.free(table_bytes);
    try std.testing.expect(std.mem.indexOf(u8, table_bytes, "lake_index_catalog_json") == null);
}

test "index alias swaps preserve external lake physical publication fingerprints" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const aliases = @import("../api/index_aliases.zig");
    var table: @import("../common/topology_records.zig").TableRecord = .{ .table_id = 4, .name = "lake", .schema_json = "target", .indexes_json = "{\"a\":{\"type\":\"full_text\"},\"b\":{\"type\":\"full_text\"}}" };
    const expected = try desiredFingerprint(std.testing.allocator, table);
    const ready = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true}", .{});
    table.indexes_json = try aliases.put(a, table.indexes_json, "live", .{ .index = "a", .idempotency_key = "1" }, ready, 1);
    try std.testing.expectEqual(expected, try desiredFingerprint(std.testing.allocator, table));
    table.indexes_json = try aliases.put(a, table.indexes_json, "live", .{ .index = "b", .expected_index = "a", .idempotency_key = "2" }, ready, 2);
    try std.testing.expectEqual(expected, try desiredFingerprint(std.testing.allocator, table));
    table.indexes_json = try aliases.queryProjection(a, table.indexes_json);
    try std.testing.expectEqual(expected, try desiredFingerprint(std.testing.allocator, table));
}

test "metadata.lake index alias fingerprints propagate allocation failures" {
    const T = @import("../common/topology_records.zig").TableRecord;
    const plain: T = .{ .table_id = 4, .name = "lake", .schema_json = "target", .indexes_json = "{\"a\":{\"type\":\"full_text\"}}" };
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const expected = try desiredFingerprint(failing.allocator(), plain);
    var aliased = plain;
    aliased.indexes_json = "{\"a\":{\"type\":\"full_text\"},\"_index_aliases\":{}}";
    try std.testing.expectError(error.OutOfMemory, desiredFingerprint(failing.allocator(), aliased));
    const Check = struct {
        fn run(a: A, table: T, digest: Digest) !void {
            try std.testing.expectEqual(digest, try desiredFingerprint(a, table));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{ aliased, expected });
}

test "metadata.lake index alias admission retries allocation failures" {
    const a = std.testing.allocator;
    const T = @import("../common/topology_records.zig").TableRecord;
    const before: T = .{ .table_id = 4, .name = "lake", .schema_json = "target", .indexes_json = "{\"a\":{\"type\":\"full_text\"},\"_index_aliases\":{}}" };
    const signature: Signature = .{ .desired = try desiredFingerprint(a, before), .source = @splat(2), .credentials = @splat(3), .store = @splat(4) };
    const pending = try (State{}).begin(signature, @splat(5), 100, 20);
    const bytes = try encode(a, pending);
    defer a.free(bytes);
    var after = before;
    after.lake_index_catalog_json = bytes;
    const Check = struct {
        fn run(allocator: A, old: T, next: T) !void {
            try std.testing.expect(try transitionAllowed(allocator, old, next));
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{ before, after });
}
