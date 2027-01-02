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

const std = @import("std");
const support = @import("../../../build_support/antfly/test_support.zig");
const chainLabeledFilteredTests = @import("../../../build_support/antfly/test_support.zig").chainLabeledFilteredTests;
const selectTestFilters = @import("../../../build_support/antfly/test_support.zig").selectTestFilters;
const addFilteredTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addFilteredTestRunArtifact;

pub const AddTestsOptions = struct {
    stripped_native_arm64_linux_debug: bool,
    target: std.Build.ResolvedTarget,
    antfly_test_mod: *std.Build.Module,
    public_document_vopr_tests: *std.Build.Step.Compile,
    metadata_storage_test_mod: *std.Build.Module,
};
pub const AddTestsResult = struct {
    run_lib_metadata_vopr_data_tests: *std.Build.Step.Run,
    lib_metadata_runtime_filters: []const []const u8,
    lib_metadata_test_step: *std.Build.Step,
    run_lib_metadata_vopr_virtual_smoke_tests: *std.Build.Step.Run,
    run_lib_metadata_vopr_tests: *std.Build.Step.Run,
    lib_metadata_vopr_chaos_tests: *std.Build.Step.Compile,
    lib_metadata_vopr_transition_chaos_filters: []const []const u8,
    lib_metadata_vopr_public_chaos_filters: []const []const u8,
    lib_metadata_vopr_placement_chaos_filters: []const []const u8,
    lib_metadata_vopr_public_integration_test_step: *std.Build.Step,
};

// All public document scenarios share the production DataServer artifact.
// Keep the per-fault process isolation and progress labels used by both soak steps.
pub fn chainPublicChaosTests(
    b: *std.Build,
    artifact: *std.Build.Step.Compile,
    filters: []const []const u8,
    previous: ?*std.Build.Step,
) *std.Build.Step {
    var tail = previous;
    for (filters) |filter| {
        const run = b.addRunArtifact(artifact);
        run.addArgs(&.{ "--suite-filter", filter });
        const label = b.fmt("lib-metadata-vopr-public-chaos-test: {s}", .{filter});
        tail = support.chainLabeledRunStep(b, run, label, tail);
    }
    return tail.?;
}

pub fn addTests(b: *std.Build, options: AddTestsOptions) AddTestsResult {
    const target = options.target;
    const antfly_test_mod = options.antfly_test_mod;
    const public_document_vopr_tests = options.public_document_vopr_tests;
    const lib_metadata_runtime_filters = selectTestFilters(b, &.{"metadata."});
    const lib_metadata_test_step = b.step("antfly-metadata-test", "Run root-module metadata tests only");
    const extension_store_filters: []const []const u8 = &.{
        "SQL extension native outcomes abort staged effects and preserve exact membership across cold reopen",
        "SQL extension native package controls preserve explicit defaults and retained promotions across cold backup",
        "SQL extension standalone auxiliary registry owns actual native creation comments and cold membership",
        "SQL extension promotion observations distinguish evicted outcomes from losing CAS",
        "SQL extension operator controls remain outside immutable package artifacts",
        "standalone metadata released JSON replay verifies imported ranges and preserves auxiliary state",
        "SQL extension auxiliary presence preserves opaque records and recognizes escaped controls",
    };
    const extension_store_tests = b.addTest(.{
        .root_module = options.metadata_storage_test_mod,
        .filters = extension_store_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const extension_store_run = addFilteredTestRunArtifact(b, extension_store_tests);
    extension_store_run.addArg("--require-no-skips");
    const extension_store_inventory = b.addRunArtifact(extension_store_tests);
    extension_store_inventory.addArg("--list-tests");
    const extension_store_audit = b.addSystemCommand(&.{"python3"});
    extension_store_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (extension_store_filters) |filter| extension_store_audit.addArgs(&.{ "--filter", filter });
    extension_store_audit.addArg("--inventory");
    extension_store_audit.addFileArg2(extension_store_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    extension_store_run.step.dependOn(&extension_store_audit.step);
    b.step("antfly-metadata-sql-extension-test", "Verify native extension catalog atomic outcomes and cold membership").dependOn(&extension_store_run.step);
    const native_routing_filters: []const []const u8 = &.{ "SQL native runtime reports preserve catalog projection and publication proofs across observation time", "SQL native transaction session custody preserves standalone routing projection across cold reopen" };
    const native_routing_tests = b.addTest(.{
        .root_module = options.metadata_storage_test_mod,
        .filters = native_routing_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const native_routing_run = addFilteredTestRunArtifact(b, native_routing_tests);
    native_routing_run.addArg("--require-no-skips");
    const native_routing_inventory = b.addRunArtifact(native_routing_tests);
    native_routing_inventory.addArg("--list-tests");
    const native_routing_audit = b.addSystemCommand(&.{"python3"});
    native_routing_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (native_routing_filters) |filter| native_routing_audit.addArgs(&.{ "--filter", filter });
    native_routing_audit.addArg("--inventory");
    native_routing_audit.addFileArg2(native_routing_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    native_routing_run.step.dependOn(&native_routing_audit.step);
    b.step("antfly-metadata-native-routing-projection-test", "Verify runtime observations retain routing cuts without weakening publication proofs").dependOn(&native_routing_run.step);
    const scope_retirement_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL scope retirement", "system catalog qualified DROP", "system catalog relation namespace transaction journal", "SQL command fence ordinary catalog DDL journals", "SQL command fence TEMP UNIQUE", "metadata raft apply store snapshot key registry", "relational index publication terminal ACK snapshot key registry", "SQL logical relation native reverse lookup survives cold publication", "SQL relation lifetime retired native group pointers preserve full width namespace and reject noncanonical aliases", "SQL relation lifetime retired native group pointers refuse active journals and never infer retirement from absence", "SQL relation lifetime native restore acceptance binds actual image position attempt and current initialized Boot", "SQL relation lifetime compact scope receipts retain the native decoder requirement", "SQL relation lifetime provisioning head binds native descriptor and preserves permanent legacy bytes", "SQL relation lifetime compact planning preserves native execution class and ordinary omission", "SQL relation lifetime clean adoption binds exact prior receipt and immutable image", "SQL relation lifetime native catalog publication requires data6 and persists the future-owner floor", "SQL relation lifetime native restore authority reads bind exact hidden plan and owner without Raft placement", "SQL relation lifetime lost directory retirement requires the accepting metadata proof", "SQL relation lifetime cached write validation requires current authenticated connection owner", "SQL relation lifetime TEMP source binding preserves exact registration and all Owner fields", "SQL relation lifetime TEMP source binding rejects successor replacement and cold index corruption", "SQL relation lifetime TEMP source cleanup fences only its admitted backend across reincarnation", "SQL relation lifetime abandoned TEMP discovery uses exact completed source and never fences successor", "SQL native generation retirement", "SQL native image", "SQL native empty", "SQL native unpublished", "SQL native prepared", "SQL native restore terminal", "SQL prepared native retirement", "SQL prepared transaction terminal session ACK requires canonical native handoff and retains cold replay outcomes", "SQL prepared transaction named lock participant survives bounded cold handoff and resolution without its source", "native restore capability", "trigger restore cold lease", "SQL table trigger source qualification", "SQL table trigger decoder", "SQL native population cancellation", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_support.zig").addTestCheckStep(b, scope_retirement_tests, "antfly-metadata-scope-retirement-check", "Type-check the owning metadata retirement tests without emitting their binary");
    const scope_retirement_run = addFilteredTestRunArtifact(b, scope_retirement_tests);
    scope_retirement_run.addArg("--require-no-skips");
    b.step("antfly-metadata-scope-retirement-test", "Verify exact ancestor retirement membership and native cold capture").dependOn(&scope_retirement_run.step);
    const graph_logical_contract = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL prepared graph request", "graph preparation binds nonce", "SQL logical relation", "SQL relation persistence projection", "SQL relation OID", "SQL trigger logical identity", "SQL trigger restore takes logical identity", "SQL trigger frame uses stable logical identity", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_logical_contract_run = addFilteredTestRunArtifact(b, graph_logical_contract);
    graph_logical_contract_run.addArg("--require-no-skips");
    b.step("antfly-metadata-graph-logical-test", "Qualify shared graph transaction and trigger contracts").dependOn(&graph_logical_contract_run.step);

    const coupled_policy_tests = b.addTest(.{
        .root_module = options.metadata_storage_test_mod,
        .filters = &.{ "row-policy coupled schema", "main privacy progress CAS retains table and ancestor retirement cuts until actual cancellation across cold reopen" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_support.zig").addTestCheckStep(b, coupled_policy_tests, "antfly-metadata-coupled-policy-check", "Type-check paired schema and policy metadata tests without emitting their binary");
    const coupled_policy_run = addFilteredTestRunArtifact(b, coupled_policy_tests);
    coupled_policy_run.addArg("--require-no-skips");
    b.step("antfly-metadata-coupled-policy-test", "Verify paired schema/policy admission, exact historical completion and cold publication").dependOn(&coupled_policy_run.step);

    const graph_committed_tests = b.addTest(.{
        .root_module = options.metadata_storage_test_mod,
        .filters = &.{"graph preparation native committed admission"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_committed_run = addFilteredTestRunArtifact(b, graph_committed_tests);
    graph_committed_run.addArg("--require-no-skips");
    b.step("antfly-metadata-graph-committed-test", "Verify native graph admission outcomes and reader floors across mixed stores and cold Raft replay").dependOn(&graph_committed_run.step);
    const storage_query_binding_tests = b.addTest(.{
        .root_module = options.metadata_storage_test_mod,
        .filters = &.{ "resolver curation namespace propagation owns Lite query descriptors", "metadata raft apply store query definition validates the physical record and releases failed projections", "metadata raft apply store catalog projection uses storage snapshot independently from apply mutex", "system catalog native memory ownership survives raft replay and reopen", "system catalog SQL ownership preserves physical schema visibility", "SQL authorization catalog table creation captures defaults atomically and drop retires ACL references", "SQL table trigger source physical query bindings retain incomplete and corrupt coverage refusal", "SQL logical relation native reverse lookup survives cold publication and rejects missing orphan substituted indexes", "SQL table trigger source no sequence table publication persists typed and document attributes through cold snapshot", "SQL table trigger source generation handoff captures retained state without sequence ownership", "SQL TRUNCATE preparation", "SQL relation OID", "trigger catalog stages routine edges atomically and previews without writes", "SQL relation lifetime native restore authority reads bind exact hidden plan and owner without Raft placement", "staged trigger handoff validates actual source attributes and recomputes fresh physical state" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const storage_query_binding_run = addFilteredTestRunArtifact(b, storage_query_binding_tests);
    storage_query_binding_run.addArg("--require-no-skips");
    b.step("antfly-metadata-storage-query-binding-test", "Verify same-cut physical query definitions and identity-only catalog projections").dependOn(&storage_query_binding_run.step);

    const presentation_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL COMMENT table descriptions", "SQL COMMENT column", "system catalog resource comments", "system catalog merged service ownership", "system catalog definite naming diagnostics", "system catalog USING rewrite decoder", "system catalog schema reader publication", "schema validation publication text binding", "catalog projection schema reader facts", "relational topology admission rejects lifecycle proposals before encoding on mixed metadata versions", "metadata module compiles", "metadata storage module compiles", "presentation SQL domain", "presentation control decoder", "presentation malformed restore" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const presentation_run = addFilteredTestRunArtifact(b, presentation_tests);
    presentation_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-presentation-test", "Verify bounded body-authorized SQL presentation mutations")
        .dependOn(&presentation_run.step);
    const historical_fk_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "FK historical reference", "system catalog relation namespace transaction FK source epochs", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const historical_fk_run = addFilteredTestRunArtifact(b, historical_fk_tests);
    historical_fk_run.addArg("--require-no-skips");
    b.step("antfly-metadata-fk-historical-reference-test", "Verify explicit historical reference decoder capability and legacy publication admission")
        .dependOn(&historical_fk_run.step);
    const sequence_counter_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "sequence catalog", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sequence_counter_run = addFilteredTestRunArtifact(b, sequence_counter_tests);
    sequence_counter_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sequence-counter-test", "Verify bounded sequence counter transactions, exact retry receipts and native cold reopening")
        .dependOn(&sequence_counter_run.step);
    const role_default_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL role defaults decoder", "SQL database defaults decoder", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const role_default_run = addFilteredTestRunArtifact(b, role_default_tests);
    role_default_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-role-defaults-test", "Verify role default decoder admission, apply, restore and cold replay barriers").dependOn(&role_default_run.step);
    const sql_object_annotation_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "system catalog SQL object annotations", "catalog object annotation", "catalog object rename", "system catalog object rename decoder", "catalog object index annotation reads", "compiler SQL COMMENT index and constraint", "SQL view catalog forwarded rejections preserve exact identity", "system catalog definite naming diagnostics", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_object_annotation_run = addFilteredTestRunArtifact(b, sql_object_annotation_tests);
    sql_object_annotation_run.addArg("--require-no-skips");
    const sql_object_model_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/object_annotations_test_root.zig"),
        .target = target,
        .optimize = antfly_test_mod.optimize,
    }) });
    const sql_object_annotation_step = b.step("antfly-metadata-sql-object-annotations-test", "Verify native object annotations, stale bindings, snapshots and cold recovery");
    sql_object_annotation_step.dependOn(&sql_object_annotation_run.step);
    sql_object_annotation_step.dependOn(&b.addRunArtifact(sql_object_model_tests).step);
    const sql_index_projection_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api/index_annotation_projection.zig"),
        .target = target,
        .optimize = antfly_test_mod.optimize,
    }) });
    sql_object_annotation_step.dependOn(&b.addRunArtifact(sql_index_projection_tests).step);
    const sql_column_identity_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "system catalog resource comments", "system catalog SQL column identities", "SQL column identities", "SQL view catalog", "metadata raft apply store snapshot key registry covers every durable projection class", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_column_identity_run = addFilteredTestRunArtifact(b, sql_column_identity_tests);
    sql_column_identity_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-column-identities-test", "Verify durable SQL source attributes with schema publication, Raft replay, snapshots and cold reopen")
        .dependOn(&sql_column_identity_run.step);
    b.step("antfly-metadata-sql-view-catalog-test", "Verify view record identity, replacement and source binding contracts alongside durable source attributes")
        .dependOn(&sql_column_identity_run.step);
    const creation_source_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "system catalog creation sources", "column sequence defaults require exact", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const creation_source_run = addFilteredTestRunArtifact(b, creation_source_tests);
    creation_source_run.addArg("--require-no-skips");
    b.step("antfly-metadata-creation-sources-test", "Verify atomic schema read dependencies, decoder barriers and cold creation replay").dependOn(&creation_source_run.step);
    const sql_prepared_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL prepared transaction", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_prepared_run = addFilteredTestRunArtifact(b, sql_prepared_tests);
    sql_prepared_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-prepared-test", "Verify durable GID admission, immutable decision cohorts, native snapshots and exact retry outcomes").dependOn(&sql_prepared_run.step);
    const sql_authorization_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL authorization catalog", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_authorization_run = addFilteredTestRunArtifact(b, sql_authorization_tests);
    sql_authorization_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-authorization-test", "Verify atomic SQL role and privilege catalogs, exact outcomes and cold recovery").dependOn(&sql_authorization_run.step);
    const graph_row_policy_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "row-policy ENABLE admits primary-rechecked", "row-policy graph publication requires durable", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_row_policy_run = addFilteredTestRunArtifact(b, graph_row_policy_tests);
    graph_row_policy_run.addArg("--require-no-skips");
    b.step("antfly-metadata-graph-row-policy-test", "Verify graph policy native owner admission, durable downgrade fencing and cold checkpoint closure").dependOn(&graph_row_policy_run.step);
    const sql_routine_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "SQL routine catalog", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_routine_run = addFilteredTestRunArtifact(b, sql_routine_tests);
    sql_routine_run.addArg("--require-no-skips");
    b.step("antfly-metadata-sql-routine-test", "Verify callable overloads, native publication and bounded catalog outcome recovery").dependOn(&sql_routine_run.step);
    const query_artifact_tests = b.addTest(.{
        .name = "metadata-query-artifact-tests",
        .root_module = antfly_test_mod,
        .filters = &.{ "metadata.lake", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = 8 * 1024 * 1024 * 1024,
    });
    b.step("antfly-metadata-query-artifacts-test", "Verify query store ownership codecs and metadata snapshot recovery")
        .dependOn(&addFilteredTestRunArtifact(b, query_artifact_tests).step);
    const online_merge_driver_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "metadata.online_merge_driver.", "metadata transition driver DAG cutover", "metadata raft apply store online merge DAG cutover", "metadata module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-online-merge-driver-test", "Run bounded online merge probes, authority and preparation contracts")
        .dependOn(&addFilteredTestRunArtifact(b, online_merge_driver_tests).step);
    const backup_cohort_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "backup cohort", "native restore manifest requirement", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-backup-cohort-test", "Run durable backup cohort admission and recovery contracts").dependOn(&addFilteredTestRunArtifact(b, backup_cohort_tests).step);
    const restore_staging_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "relational integrity restore staging", "restore staging authority", "SQL relation population", "SQL generation intents keyed content", "SQL generation population seals repeated frozen births", "SQL generation intents frozen tuple keys", "SQL relation OID reservation rejoins exact restore phase binding and immutable plan", "SQL relation lifetime native restore authority reads bind exact hidden plan and owner without Raft placement", "graph retirement digest", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const restore_staging_run = addFilteredTestRunArtifact(b, restore_staging_tests);
    restore_staging_run.addArg("--require-no-skips");
    b.step("antfly-metadata-restore-staging-test", "Run atomic hidden restore target publication contracts").dependOn(&restore_staging_run.step);
    const relational_topology_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "metadata http service catalog cache is independent", "relational integrity metadata topology", "relational topology admission", "metadata raft apply store transition codec", "initializes one durable snapshotted cluster incarnation", "metadata incarnation rejects unsupported", "fences transition identity and active removal", "metadata reconciler publishes table contracts", "atomically fences table replacement during a range transition", "metadata.table storage extension", "standalone metadata", "metadata table topology protocol", "store-root enrollment status is an admin-bound read", "metadata lifecycle reconciles hidden generation", "metadata module compiles", "metadata storage module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-relational-topology-test", "Run distributed integrity topology capability and admission contracts").dependOn(&addFilteredTestRunArtifact(b, relational_topology_tests).step);
    const store_root_signing_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "store root PQ migration pins authority",
            "store-root enrollment requires cluster admin",
            "store root enrollment activates the newest supported proof policy",
            "SQL relation lifetime native routing keeps session issuers separate",
            "SQL relation lifetime native local routing bypasses active raft replicas",
            "initial child root receipt requires enrollment",
            "initial child ML-DSA policy survives Raft snapshots",
            "store-root PQ pin lookup requires exact administrative HTTP authority",
            "table listing omits control-only store and runtime capabilities",
            "store-root readiness returns only an exact durable v17 activation",
            "store registration preserves physical replica root identity",
            "store root readiness accepts only authenticated complete decoder proof",
            "store-root enrollment status is a body-bound admin read and preserves pending and conflicting identities",
            "metadata server can expose admin listener endpoints",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-store-root-signing-test", "Run v18 store-root signing decoder, registration, and readiness admission contracts").dependOn(&addFilteredTestRunArtifact(b, store_root_signing_tests).step);

    const lib_metadata_table_workflow_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "table workflow can drive real metadata service topology and split setup",
            "table workflow can drive placement intents through the real metadata control loop",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_table_workflow_tests = addFilteredTestRunArtifact(b, lib_metadata_table_workflow_tests);
    const lib_metadata_table_workflow_test_step = b.step("antfly-metadata-table-workflow-test", "Run focused metadata table workflow tests");
    lib_metadata_table_workflow_test_step.dependOn(&run_lib_metadata_table_workflow_tests.step);

    const lib_metadata_vopr_http_integration_default_filters = [_][]const u8{"metadata VOPR http cluster"};
    const lib_metadata_vopr_http_integration_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &lib_metadata_vopr_http_integration_default_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const lib_metadata_vopr_http_integration_test_step = b.step("lib-metadata-vopr-http-integration-test", "Run metadata VOPR HTTP cluster fixtures, including native HTTP integration");
    // The broad HTTP inventory includes tests compiled by both roots. Run each
    // document case on the linked owner, and all other controls on the physical root.
    support.addOwnerTestRuns(b, lib_metadata_vopr_http_integration_test_step, &.{
        .{ .artifact = lib_metadata_vopr_http_integration_tests, .filters = lib_metadata_vopr_http_integration_tests.filters, .skip_filters = public_document_vopr_tests.filters },
        .{ .artifact = public_document_vopr_tests, .filters = public_document_vopr_tests.filters },
    }, &.{});

    const lib_metadata_vopr_virtual_transport_default_filters = [_][]const u8{
        "metadata VOPR http cluster drives table placement convergence",
        "metadata VOPR http cluster converges placement after candidate churn",
        "metadata VOPR http cluster drives split intent through the control loop",
        "metadata VOPR http cluster drives merge intent through the control loop (relational control)",
        "metadata VOPR http cluster drives automatic split through the control loop",
        "metadata VOPR http cluster drives automatic merge through the control loop (relational control)",
        "metadata VOPR http cluster publishes split topology after finalize",
        "metadata VOPR http cluster publishes merge topology after finalize (relational control)",
        "metadata VOPR http cluster provisions split destination replicas across nodes",
        "metadata VOPR http cluster retires merge donor replicas across nodes (relational control)",
    };
    const lib_metadata_vopr_virtual_transport_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &lib_metadata_vopr_virtual_transport_default_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const lib_metadata_vopr_virtual_transport_test_step = b.step("lib-metadata-vopr-virtual-transport-test", "Run metadata virtual-Raft-transport convergence tests; median-key fixtures also use native HTTP");
    support.addOwnerTestRuns(b, lib_metadata_vopr_virtual_transport_test_step, &.{
        .{ .artifact = lib_metadata_vopr_virtual_transport_tests, .filters = lib_metadata_vopr_virtual_transport_tests.filters },
        .{ .artifact = public_document_vopr_tests, .filters = &.{
            "metadata VOPR http cluster uses live median key for automatic split planning",
            "metadata VOPR http cluster uses remote live median key when metadata leader is not a shard replica",
        } },
    }, &.{});

    const lib_metadata_vopr_virtual_smoke_default_filters = [_][]const u8{
        "metadata VOPR candidate status marks explicitly supplied disk sizes known",
        "metadata VOPR split runtime preserves source identity namespace",
        "metadata VOPR source seeding preserves arbitrary keys and open range bounds",
        "metadata VOPR merge runtime records doc identity reassignment opt-in",
        "metadata VOPR http cluster drives table placement convergence",
        "metadata VOPR http cluster drives split intent through the control loop",
        "metadata VOPR recovery skips an isolated candidate",
    };
    const lib_metadata_vopr_virtual_smoke_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &lib_metadata_vopr_virtual_smoke_default_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_vopr_virtual_smoke_tests = addFilteredTestRunArtifact(b, lib_metadata_vopr_virtual_smoke_tests);
    const lib_metadata_vopr_virtual_smoke_test_step = b.step("lib-metadata-vopr-virtual-smoke-test", "Run fast metadata virtual-transport smoke tests");
    lib_metadata_vopr_virtual_smoke_test_step.dependOn(&run_lib_metadata_vopr_virtual_smoke_tests.step);

    const lib_metadata_vopr_default_filters = [_][]const u8{
        "metadata VOPR seeded smoke campaign",
        "metadata VOPR records crash interval and durable-state restart lifecycle",
    };
    const lib_metadata_vopr_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &lib_metadata_vopr_default_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_vopr_tests = addFilteredTestRunArtifact(b, lib_metadata_vopr_tests);
    const lib_metadata_vopr_test_step = b.step("antfly-metadata-vopr-test", "Run seeded metadata virtual-operation campaign tests");
    lib_metadata_vopr_test_step.dependOn(&run_lib_metadata_vopr_tests.step);

    const lib_metadata_vopr_replay_stability_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"metadata VOPR trace exactly replays 100 consecutive times"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_vopr_replay_stability_tests = addFilteredTestRunArtifact(b, lib_metadata_vopr_replay_stability_tests);
    const lib_metadata_vopr_replay_stability_step = b.step(
        "metadata-vopr-replay-stability-test",
        "Exact-replay one metadata VOPR trace 100 consecutive times",
    );
    lib_metadata_vopr_replay_stability_step.dependOn(&run_lib_metadata_vopr_replay_stability_tests.step);

    // Production API/DataServer fixtures share the large runtime root. macOS
    // ReleaseSafe compiles measured 16.55 GB for DataServer and 16.15 GB for
    // metadata public-data tests; reserve the same 18 GiB as full-cluster
    // histories. Keep Linux's separately measured 7 GiB reservation.
    const production_vopr_compile_max_rss = @import("../../../build_support/antfly/test_support.zig").productionVoprCompileMaxRss(target);
    const lib_metadata_vopr_data_tests = b.addTest(.{
        // The public campaign must run the same linked DataServer profile
        // as the focused statement activation and handoff regressions.
        .root_module = options.public_document_vopr_tests.root_module,
        .max_rss = production_vopr_compile_max_rss,
        .filters = &.{"metadata VOPR distributed data survives split partition node restart and modeled storage crash"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_vopr_data_tests = addFilteredTestRunArtifact(b, lib_metadata_vopr_data_tests);
    const lib_metadata_vopr_data_test_step = b.step("lib-metadata-vopr-data-test", "Run the distributed public-data VOPR durability scenario");
    lib_metadata_vopr_data_test_step.dependOn(&run_lib_metadata_vopr_data_tests.step);

    const lib_metadata_vopr_chaos_default_filters = [_][]const u8{
        "metadata VOPR expanded generated workload campaign",
    };
    const lib_metadata_vopr_chaos_tests = b.addTest(.{
        // The default campaign compile peaked at 12,182,839,296 bytes.
        .max_rss = if (options.stripped_native_arm64_linux_debug and selectTestFilters(b, &.{}).len == 0) 13 * 1024 * 1024 * 1024 else 0,
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &lib_metadata_vopr_chaos_default_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_vopr_chaos_tests = addFilteredTestRunArtifact(b, lib_metadata_vopr_chaos_tests);
    const lib_metadata_vopr_chaos_test_step = b.step("antfly-metadata-vopr-chaos-test", "Run expanded metadata VOPR generated workload campaigns");
    lib_metadata_vopr_chaos_test_step.dependOn(&run_lib_metadata_vopr_chaos_tests.step);

    const lib_metadata_vopr_transition_chaos_default_filters = [_][]const u8{
        "metadata VOPR http cluster completes automatic split after metadata leader restart",
        "metadata VOPR http cluster completes automatic split after metadata leader partition",
        "metadata VOPR http cluster completes automatic split under delayed raft transport",
        "metadata VOPR http cluster completes automatic split after leader restart under delayed raft transport",
        "metadata VOPR http cluster completes automatic split after source group leader restart",
        "metadata VOPR http cluster completes automatic split after destination group leader restart",
        "metadata VOPR http cluster completes automatic split after leader partition under delayed raft transport",
        "metadata VOPR http cluster completes automatic merge after metadata leader restart (relational control)",
        "metadata VOPR http cluster completes automatic merge after donor group leader restart (relational control)",
        "metadata VOPR http cluster completes automatic merge after receiver group leader restart (relational control)",
        "metadata VOPR http cluster completes automatic merge after metadata leader partition (relational control)",
        "metadata VOPR http cluster completes automatic merge under delayed raft transport (relational control)",
        "metadata VOPR http cluster completes automatic merge after leader restart under delayed raft transport (relational control)",
        "metadata VOPR http cluster completes automatic merge after leader partition under delayed raft transport (relational control)",
        "metadata VOPR http cluster survives leader restart before forced automatic split reconcile",
    };
    const lib_metadata_vopr_public_chaos_default_filters = [_][]const u8{
        "metadata VOPR http cluster serves public traffic across automatic split under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic split after leader restart under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic split after source leader restart under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic split after leader partition under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic split after metadata leader partition",
        "metadata VOPR http cluster serves public traffic across automatic merge under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic merge after leader restart under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic merge after donor leader restart under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic merge after leader partition under delayed raft transport",
        "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader partition",
        "metadata VOPR http cluster serves public traffic across automatic merge without an injected fault",
        "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader restart",
        "metadata VOPR http cluster serves public traffic across automatic merge after donor group leader restart",
        "metadata VOPR http cluster serves public traffic across automatic merge after receiver group leader restart",
        "metadata VOPR http cluster recovers automatic merge after a lost receipt and two leader transfers",
    };
    const lib_metadata_vopr_placement_chaos_default_filters = [_][]const u8{
        "metadata VOPR http cluster survives metadata leader restart during placement reconcile",
        "metadata VOPR http cluster drops table topology across leader restart",
    };
    const lib_metadata_vopr_transition_chaos_filters = selectTestFilters(b, &lib_metadata_vopr_transition_chaos_default_filters);
    const lib_metadata_vopr_public_chaos_filters = selectTestFilters(b, &lib_metadata_vopr_public_chaos_default_filters);
    const lib_metadata_vopr_placement_chaos_filters = selectTestFilters(b, &lib_metadata_vopr_placement_chaos_default_filters);

    const lib_metadata_vopr_transition_chaos_test_step = b.step("lib-metadata-vopr-transition-chaos-test", "Run metadata VOPR split/merge transition restart and partition chaos tests");
    var metadata_transition_chaos_progress_tail: ?*std.Build.Step = null;
    metadata_transition_chaos_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-transition-chaos-test", lib_metadata_vopr_transition_chaos_filters, metadata_transition_chaos_progress_tail);
    lib_metadata_vopr_transition_chaos_test_step.dependOn(metadata_transition_chaos_progress_tail.?);

    const lib_metadata_vopr_public_chaos_test_step = b.step("lib-metadata-vopr-public-chaos-test", "Run metadata VOPR public traffic split/merge chaos tests");
    var metadata_public_chaos_progress_tail: ?*std.Build.Step = null;
    metadata_public_chaos_progress_tail = chainPublicChaosTests(b, public_document_vopr_tests, lib_metadata_vopr_public_chaos_filters, metadata_public_chaos_progress_tail);
    lib_metadata_vopr_public_chaos_test_step.dependOn(metadata_public_chaos_progress_tail.?);

    const lib_metadata_vopr_placement_chaos_test_step = b.step("lib-metadata-vopr-placement-chaos-test", "Run metadata VOPR placement restart chaos tests");
    var metadata_placement_chaos_progress_tail: ?*std.Build.Step = null;
    metadata_placement_chaos_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-placement-chaos-test", lib_metadata_vopr_placement_chaos_filters, metadata_placement_chaos_progress_tail);
    lib_metadata_vopr_placement_chaos_test_step.dependOn(metadata_placement_chaos_progress_tail.?);

    const lib_metadata_vopr_chaos_soak_test_step = b.step("lib-metadata-vopr-chaos-soak-test", "Run metadata VOPR delayed/restart/partition chaos tests");
    var metadata_chaos_progress_tail: ?*std.Build.Step = null;
    metadata_chaos_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-transition-chaos-test", lib_metadata_vopr_transition_chaos_filters, metadata_chaos_progress_tail);
    metadata_chaos_progress_tail = chainPublicChaosTests(b, public_document_vopr_tests, lib_metadata_vopr_public_chaos_filters, metadata_chaos_progress_tail);
    metadata_chaos_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-placement-chaos-test", lib_metadata_vopr_placement_chaos_filters, metadata_chaos_progress_tail);
    lib_metadata_vopr_chaos_soak_test_step.dependOn(metadata_chaos_progress_tail.?);

    const lib_metadata_vopr_public_integration_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "public api linearizable read driver ignores a delayed earlier generation",
            "metadata VOPR http cluster seeds default admin for auth-enabled public api",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // This broad macOS ReleaseFast simulation root has measured above
        // 12 GiB. Reserve its observed class without serializing the suite.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024,
    });
    const lib_metadata_vopr_public_integration_test_step = b.step("lib-metadata-vopr-public-integration-test", "Run metadata public lifecycle/split/merge integration tests");
    support.addOwnerTestRuns(b, lib_metadata_vopr_public_integration_test_step, &.{
        .{ .artifact = lib_metadata_vopr_public_integration_tests, .filters = lib_metadata_vopr_public_integration_tests.filters },
        .{ .artifact = public_document_vopr_tests, .filters = &.{
            "metadata VOPR http cluster serves public lifecycle from a non-host node after public create",
            "metadata VOPR http cluster forwards public split flow from a non-host node after public create",
            "metadata VOPR http cluster forwards public merge flow from a non-host node after public create",
        } },
    }, &.{});

    return .{
        .run_lib_metadata_vopr_data_tests = run_lib_metadata_vopr_data_tests,
        .lib_metadata_runtime_filters = lib_metadata_runtime_filters,
        .lib_metadata_test_step = lib_metadata_test_step,
        .run_lib_metadata_vopr_virtual_smoke_tests = run_lib_metadata_vopr_virtual_smoke_tests,
        .run_lib_metadata_vopr_tests = run_lib_metadata_vopr_tests,
        .lib_metadata_vopr_chaos_tests = lib_metadata_vopr_chaos_tests,
        .lib_metadata_vopr_transition_chaos_filters = lib_metadata_vopr_transition_chaos_filters,
        .lib_metadata_vopr_public_chaos_filters = lib_metadata_vopr_public_chaos_filters,
        .lib_metadata_vopr_placement_chaos_filters = lib_metadata_vopr_placement_chaos_filters,
        .lib_metadata_vopr_public_integration_test_step = lib_metadata_vopr_public_integration_test_step,
    };
}
