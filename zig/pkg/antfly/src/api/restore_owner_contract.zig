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

//! Pure, private shared-restore owner request and response contract.
const std = @import("std");
const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
const metadata_staging = @import("../metadata/restore_provisioning_contract.zig");
const backups = @import("antfly_local_sources").api_backup_contract;
/// Includes the 4 MiB rewrite program, a base64-encoded 1 MiB source
/// chunk, and their binary-safe JSON byte-array expansion (at most four
/// bytes per input byte). Fixed scope/certificate overhead fits in the
/// remaining >10 MiB. This is below the existing 64 MiB HTTP body limit.
pub const max_request_bytes = 32 * 1024 * 1024;

pub fn validateRequestSize(size: usize) !void {
    // An immutable oversized request cannot be repaired by retrying its job.
    if (size > max_request_bytes) return error.InvalidBackupRequest;
}
pub const Source = struct {
    location: []const u8,
    connection: []const u8 = "",
    artifact: metadata_staging.SourceArtifact,
    /// Private rewrite transport. Its artifact digest is the immutable logical
    /// certificate digest, not a repository object's byte checksum.
    peer_descriptor: ?@import("antfly_local_sources").storage_db_source_artifact_transfer.Descriptor = null,
};
pub const Request = struct {
    /// Routing hint captured from the admitted immutable target. The receiver
    /// rejoins the actual job descriptor before choosing an execution lane.
    native_execution: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    /// Read-only fixed capability projection under this exact owner scope.
    native_empty_identity: bool = false,
    /// Local cold mount may verify the durable publication without completing
    /// unrelated index work added after that publication.
    published_receipt_only: bool = false,
    scope: staging.Scope,
    action: enum { begin, import_page, status, validate, install_generation_admissions, publish, cancel, install_native_empty, capture_initial },
    generation_admissions: ?staging.InstallGenerationAdmissions = null,
    native_empty_install: ?@import("antfly_local_sources").storage_db_native_empty_generation.Install = null,
    source: ?Source = null,
    source_chunk: ?@import("antfly_local_sources").storage_db_source_artifact_transfer.ReadResponse = null,
    rewrite: ?@import("antfly_local_sources").storage_db_relational_rewrite_contract.Intent = null,
    rewrite_tail: ?@import("antfly_local_sources").storage_db_relational_rewrite_contract.TailChunk = null,
    rewrite_finish: ?@import("antfly_local_sources").storage_db_relational_rewrite_contract.FinalReceipt = null,
    population_page: ?@import("antfly_local_sources").storage_db_relational_population_contract.Page = null,
    population_complete: ?@import("antfly_local_sources").storage_db_relational_population_contract.Completion = null,
    max_rows: u16 = 128,
    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return ((comptime std.mem.eql(u8, field, "native_empty_identity")) and !self.native_empty_identity) or
            ((comptime std.mem.eql(u8, field, "published_receipt_only")) and !self.published_receipt_only) or
            ((comptime std.mem.eql(u8, field, "native_execution")) and self.native_execution == null) or
            ((comptime std.mem.eql(u8, field, "native_empty_install")) and self.native_empty_install == null);
    }
    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }
    /// A post-proposal receipt read must not replay import-only data or final
    /// cut commands. Its exact scope is all the authority a status read needs.
    pub fn statusRead(self: Request) Request {
        return .{ .scope = self.scope, .action = .status, .max_rows = self.max_rows, .native_execution = self.native_execution };
    }
    pub fn validate(self: Request, group_id: u64) !void {
        try self.scope.validate();
        if (self.published_receipt_only and (self.action != .status or self.native_empty_identity or self.native_execution != null))
            return error.InvalidRestoreStagingCommand;
        if (self.native_empty_identity and (self.action != .status or !self.scope.empty_generation or self.scope.native_empty_origin == null or self.source != null or self.source_chunk != null or self.rewrite != null or self.rewrite_tail != null or self.rewrite_finish != null or self.generation_admissions != null or self.native_empty_install != null or self.population_page != null or self.population_complete != null)) return error.InvalidRestoreStagingCommand;
        if (self.native_execution) |native| try native.validate();
        if (self.action == .capture_initial) {
            const binding = self.scope.population orelse return error.InvalidRestoreStagingCommand;
            const rows = binding.transaction_rows orelse return error.InvalidRestoreStagingCommand;
            if (rows.image != .frozen) return error.InvalidRestoreStagingCommand;
        }
        if (self.scope.population) |binding| {
            const fields = @as(u8, @intFromBool(self.population_page != null)) + @intFromBool(self.population_complete != null);
            if ((self.action == .import_page and fields != 1) or (self.action != .import_page and fields != 0) or
                self.source != null or self.source_chunk != null or self.rewrite != null or self.rewrite_tail != null or self.rewrite_finish != null or self.generation_admissions != null)
                return error.InvalidRestoreStagingCommand;
            if (self.population_page) |page| {
                _ = try page.digest();
                if (!std.mem.eql(u8, &page.binding, &try binding.digest()) or page.rows.len > self.max_rows) return error.RestoreStagingScopeChanged;
            }
            if (self.population_complete) |receipt| if (!std.mem.eql(u8, &receipt.binding, &try binding.digest())) return error.RestoreStagingScopeChanged;
        } else if (self.population_page != null or self.population_complete != null) return error.InvalidRestoreStagingCommand;
        if ((self.action == .install_generation_admissions) != (self.generation_admissions != null)) return error.InvalidRestoreStagingCommand;
        if ((self.action == .install_native_empty) != (self.native_empty_install != null)) return error.InvalidRestoreStagingCommand;
        if (self.native_empty_install) |command| {
            try command.validate();
            const origin = self.scope.native_empty_origin orelse return error.InvalidRestoreStagingCommand;
            if (!std.meta.eql(origin, command.origin)) return error.RestoreStagingScopeChanged;
            if (self.native_execution == null or self.native_execution.?.kind != .unlogged or !self.scope.empty_generation or
                !std.mem.eql(u8, &command.scope, &self.scope.digest()) or self.source != null or self.source_chunk != null or
                self.rewrite != null or self.rewrite_tail != null or self.rewrite_finish != null) return error.InvalidRestoreStagingCommand;
        }
        if (self.generation_admissions) |command| {
            try command.validate();
            if (!std.mem.eql(u8, &command.scope, &self.scope.digest()) or self.source != null or self.source_chunk != null or
                self.rewrite != null or self.rewrite_tail != null or self.rewrite_finish != null)
                return error.InvalidRestoreStagingCommand;
        }
        if (self.scope.empty_generation and (self.action == .import_page or self.source != null or self.source_chunk != null or self.rewrite != null or self.rewrite_tail != null or self.rewrite_finish != null)) return error.InvalidRestoreStagingCommand;
        if (self.scope.target_namespace.shard_id != group_id or self.max_rows == 0 or self.max_rows > 128) return error.InvalidRestoreStagingCommand;
        if (self.source_chunk != null and (self.action != .import_page or self.source == null or self.source.?.peer_descriptor == null or self.rewrite_tail != null or self.rewrite_finish != null)) return error.InvalidRestoreStagingCommand;
        if (self.rewrite) |intent| {
            try intent.validate();
            const binding = self.scope.rewrite orelse return error.InvalidRestoreStagingCommand;
            if (!std.mem.eql(u8, &intent.program_digest, &binding.program_digest)) return error.RestoreStagingScopeChanged;
        }
        if (self.rewrite_tail) |chunk| {
            try chunk.validate();
            const binding = self.scope.rewrite orelse return error.InvalidRestoreStagingCommand;
            if (self.action != .import_page or self.source != null or self.rewrite == null or self.rewrite_finish != null or
                !std.mem.eql(u8, &chunk.pin, &binding.retained_pin)) return error.InvalidRestoreStagingCommand;
        }
        if (self.rewrite_finish) |receipt| {
            if (self.action != .import_page or self.source != null or self.rewrite == null) return error.InvalidRestoreStagingCommand;
            try receipt.validate(self.scope.rewrite orelse return error.InvalidRestoreStagingCommand);
        }
        if (self.action == .import_page and self.scope.population == null) {
            if ((self.rewrite == null) != (self.scope.rewrite == null)) return error.InvalidRestoreStagingCommand;
            if (self.rewrite_tail != null or self.rewrite_finish != null) return;
            const source = self.source orelse return error.RestoreSourceProofMissing;
            if ((source.location.len == 0 and source.peer_descriptor == null) or source.location.len > 4096 or source.connection.len > 256 or
                source.artifact.target_group_id != group_id or !source.artifact.source_namespace.eql(self.scope.source_namespace) or
                !std.mem.eql(u8, &source.artifact.artifact_sha256, &self.scope.source_artifact_digest)) return error.RestoreStagingScopeChanged;
            if (source.peer_descriptor) |descriptor| try validatePeerSource(source, self.scope, descriptor);
            try backups.validateArtifactRelativePath(source.artifact.snapshot_path);
        }
    }
};
pub const Response = struct {
    required_row_policy: ?staging.Digest = null,
    restored_document_version: u64 = 0,
    native_empty_identity: ?@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Identity = null,
    phase: staging.Phase,
    rows: u64,
    receipt: staging.Digest,
    generation_admission_receipt: ?staging.Digest = null,
    native_empty_receipt: ?staging.Digest = null,
    native_empty_commit: ?@import("antfly_local_sources").storage_db_native_empty_generation.Receipt = null,
    native_empty_acceptance: ?@import("../metadata/native_restore_acceptance.zig").Acceptance = null,
    population: ?@import("antfly_local_sources").storage_db_relational_population_contract.Cursor = null,
    frozen_image: ?@import("antfly_local_sources").storage_db_relational_frozen_contract.Handle = null,
    rewrite: ?@import("antfly_local_sources").storage_db_relational_rewrite_contract.Progress = null,
    tail_next: u32 = 0,
    source_next_offset: u64 = 0,
    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return ((comptime std.mem.eql(u8, field, "restored_document_version")) and self.restored_document_version == 0) or
            ((comptime std.mem.eql(u8, field, "required_row_policy")) and self.required_row_policy == null) or
            ((comptime std.mem.eql(u8, field, "native_empty_identity")) and self.native_empty_identity == null) or
            ((comptime std.mem.eql(u8, field, "native_empty_receipt")) and self.native_empty_receipt == null) or
            ((comptime std.mem.eql(u8, field, "native_empty_commit")) and self.native_empty_commit == null) or
            ((comptime std.mem.eql(u8, field, "frozen_image")) and self.frozen_image == null) or
            ((comptime std.mem.eql(u8, field, "native_empty_acceptance")) and self.native_empty_acceptance == null);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, writer);
    }
};

pub fn validatePeerSource(source: Source, scope: staging.Scope, descriptor: @import("antfly_local_sources").storage_db_source_artifact_transfer.Descriptor) !void {
    const binding = scope.rewrite orelse return error.RestoreSourceProofMissing;
    try binding.validate();
    const source_scope = binding.source_scope orelse return error.RestoreSourceProofMissing;
    const artifact_binding = source.artifact.rewrite orelse return error.RestoreSourceProofMissing;
    if (!std.meta.eql(binding, artifact_binding)) return error.RestoreStagingScopeChanged;
    try descriptor.scope.validate();
    const certificate_digest = try descriptor.certificate.digest();
    if (source.location.len != 0 or source.connection.len != 0 or source.artifact.format != .portable or source.artifact.cohort_seal != null or source.artifact.repository_schema_digest != null or
        descriptor.total_bytes == 0 or descriptor.total_bytes > std.math.maxInt(i64) or descriptor.total_bytes != source.artifact.artifact_size_bytes or
        !std.meta.eql(descriptor.scope, source_scope) or !source_scope.receiver_namespace.eql(scope.target_namespace) or !descriptor.certificate.cut.namespace.eql(scope.source_namespace) or
        descriptor.certificate.cut.applied_index != binding.source_applied_index or descriptor.certificate.cut.retained_start != binding.retained_start or
        !std.mem.eql(u8, &certificate_digest, &binding.snapshot_certificate) or !std.mem.eql(u8, &certificate_digest, &source.artifact.artifact_sha256)) return error.RestoreStagingScopeChanged;
}
