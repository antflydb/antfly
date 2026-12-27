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

//! Bind table and catalog handlers for every metadata server. These binding
//! functions own no engine state. A public call opens a session for precisely
//! one request and recovers only from proven non-application.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const metadata_table_manager = @import("table_manager.zig");
const extension_operations = @import("extension_operations.zig");
const service = @import("service.zig");

pub fn bind(comptime VTable: type, comptime Session: type, comptime host: VTable) VTable {
    const Call = @import("catalog_session.zig").PublicCall(Session);
    const Binding = @import("catalog_tables.zig").Callbacks(Session, .deferred);
    const Restore = struct {
        fn progress(ptr: *anyopaque, _: std.mem.Allocator, request: operation.RequestContext, sync: metadata_table_manager.RestoreProgressSync) !void {
            // A batch may have applied a prefix. Only the session can
            // decide whether to retry the current entry.
            var call = Call.init(ptr, request);
            return service.syncRestoreProgressWithContext(call.servicePtr(), request, sync);
        }
    };
    var methods = host;
    methods.system_catalog = Call.systemCatalog;
    methods.create_table = Binding.create;
    methods.create_table_with_context = Binding.createWithContext;
    methods.replace_table_definition = Binding.replace;
    methods.replace_table_definition_stamped = Binding.replaceStamped;
    methods.replace_table_definition_stamped_with_context = Binding.replaceWithContext;
    methods.drop_table = Binding.drop;
    methods.drop_table_with_context = Binding.dropWithContext;
    methods.drop_table_exact_with_context = Binding.dropExact;
    methods.update_schema = Binding.updateSchema;
    methods.mutate_schema = Binding.schema;
    methods.mutate_schema_with_context = Binding.schemaWithContext;
    methods.create_index = Binding.createIndex;
    methods.drop_index = Binding.dropIndex;
    methods.mutate_index_with_context = Binding.indexWithContext;
    methods.put_artifact_enrichment = Binding.putEnrichment;
    methods.delete_artifact_enrichment = Binding.deleteEnrichment;
    methods.restore_table = Binding.restoreTable;
    methods.restore_table_with_context = Binding.restoreTableWithContext;
    methods.sync_restore_progress = Restore.progress;
    methods.extension_mutation = extension_operations.forService(Session);
    // A protocol adapter may provide primitives. Shared callbacks cannot
    // be overridden or silently replaced while installing the public API.
    inline for (@typeInfo(VTable).@"struct".field_names) |field| {
        if (comptime @typeInfo(@FieldType(VTable, field)) == .optional) {
            if (@field(host, field) != null and @field(methods, field) != @field(host, field))
                @compileError("protocol adapter overrides catalog operation: " ++ field);
        }
    }
    return methods;
}
