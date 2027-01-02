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

//! Borrowed input shared by restore planning and trigger preparation.
//! The request owns the manifests, names and catalog projections.
const backup = @import("antfly_local_sources").api_backup_contract;

pub const SourceTable = struct {
    source_table_id: u64,
    /// Fresh destination allocation from the authenticated target catalog cut,
    /// never copied from a portable manifest or source Resource.
    destination_relation_oid: ?u64 = null,
    manifest: *const backup.TableBackupManifest,
    trigger_destination_incarnation: ?[16]u8 = null,
    trigger_routines: []const @import("antfly_local_sources").sql_catalog.trigger_restore.RoutineMove = &.{},
    catalog_binding: ?@import("antfly_local_sources").system_catalog_domain.Resource = null,
    existing_name: ?[]const u8 = null,
    destination_name: ?[]const u8 = null,
    /// In-memory admission from the durable cluster request, never a
    /// property of the backup or its destination spelling.
    schema_only_overwrite: bool = false,
    /// Exact primary identities from the authenticated cohort, in manifest
    /// shard order. They are not inferred from potentially historical group IDs.
    repository_schema_digest: ?[32]u8 = null,
    native_descriptor: ?@import("antfly_local_sources").system_catalog_domain.RelationPersistence.Descriptor = null,
    namespaces: []const @import("antfly_local_sources").storage_db_doc_identity.Namespace = &.{},
    seals: []const @import("antfly_local_sources").storage_db_native_backup_seal.Handle = &.{},
};
