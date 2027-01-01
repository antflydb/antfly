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

const service = @import("metadata/service.zig");
const catalog_projection_reader = @import("metadata/catalog_projection_reader.zig");
const admin_read_operations = @import("metadata/admin_read_operations.zig");
const admin_mutation_operations = @import("metadata/admin_mutation_operations.zig");
const extension_operations = @import("metadata/extension_operations.zig");
const node_operations = @import("metadata/node_operations.zig");
const table_operations = @import("metadata/table_operations.zig");
const http_client = @import("metadata/http_client.zig");
const http_routes = @import("metadata/http_routes.zig");
const http_server = @import("metadata/http_server.zig");

test {
    _ = @import("api/schema_validation/plan_builder.zig");
    _ = @import("metadata/schema_validation/plan.zig");
    _ = @import("metadata/schema_validation/attestation.zig");
    _ = @import("metadata/detached_proof.zig");
    _ = @import("metadata/standalone_native_owner.zig");
    _ = @import("metadata/schema_validation/bootstrap.zig");
    _ = @import("metadata/sql/relation_lifecycle/boot_wire.zig");
    _ = @import("metadata/sql/relation_lifecycle/target_images.zig");
    _ = @import("metadata/sql/relation_lifecycle/restore_terminal.zig");
    _ = @import("metadata/native_restore_acceptance.zig");
    _ = @import("metadata/storage/apply_store.zig");
    _ = @import("api/logical_replication_publisher_attestation.zig");
    _ = @import("system_catalog/replication/installation.zig");
    _ = @import("api/store_root_enrollment_http.zig");
    _ = @import("metadata/hybrid_proof.zig");
    _ = @import("metadata/schema_reader_wire.zig");
    _ = @import("metadata/topology_protocol.zig");
    _ = @import("metadata/quepaxa_catalog.zig");
    _ = @import("metadata/quepaxa_catalog_host.zig");
    _ = @import("system_catalog/operations.zig");
    _ = @import("system_catalog/journaled_mutation.zig");
    _ = @import("metadata/catalog_store_root.zig");
    _ = @import("metadata/resolver_authority.zig");
    _ = service;
    _ = @import("system_catalog/server_call.zig");
    _ = @import("metadata/relation_reconciliation_worker.zig");
    _ = catalog_projection_reader;
    _ = admin_read_operations;
    _ = admin_mutation_operations;
    _ = extension_operations;
    _ = node_operations;
    _ = table_operations;
    _ = http_client;
    _ = http_routes;
    _ = http_server;
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

test "system catalog bounded transfer and outbox discovery" {
    _ = @import("metadata/snapshot_transfer.zig");
    _ = @import("metadata/store_report_update.zig");
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

// Focused readiness filters must import the service even when the broad
// unnamed import test is filtered out.
test "selected owner readiness transition index discovery" {
    _ = service;
}

test "catalog projection cancellation and publication discovery" {
    _ = @import("metadata/catalog_projection_reader.zig");
}

test "metadata changefeed state transport discovery" {
    _ = http_client;
    _ = http_server;
}

test "SQL pgwire native metadata system catalog HTTP discovery" {
    _ = http_server;
}

test "index alias metadata HTTP discovery" {
    _ = http_server;
    _ = http_client;
}

// Activation coverage must be explicit in the focused worker target.
test "statement recovery discovery" {
    _ = service;
    _ = @import("metadata/quepaxa_catalog_runtime.zig");
}
