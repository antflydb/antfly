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
const store_report_baseline = @import("store_report_baseline.zig");
const runtime_status_protocol = @import("runtime_status_protocol.zig");
const snapshot_transfer = @import("snapshot_transfer.zig");
const store_report_update = @import("store_report_update.zig");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const system_catalog_operations = @import("../system_catalog/operations.zig");
const ant_json = @import("antfly-json");
const httpx = @import("httpx");
const group_ids = @import("antfly_local_sources").common_group_ids;
const metadata_api = @import("api.zig");
const metadata_authority = @import("authority.zig");
const metadata_admin = @import("admin.zig");
const admin_read_operations = @import("admin_read_operations.zig");
const admin_mutation_operations = @import("admin_mutation_operations.zig");
const extension_operations = @import("extension_operations.zig");
const node_operations = @import("node_operations.zig");
const table_operations = @import("table_operations.zig");
const operation = @import("antfly_local_sources").api_operation;
const raft_mutation_forwarding = @import("../api/raft_mutation_forwarding.zig");
const extension_domain = @import("../extensions/mod.zig");
const extension_lifecycle = @import("../extensions/lifecycle.zig");
const extension_table_ownership = @import("../extensions/table_ownership.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_table_workflow = @import("table_workflow.zig");
const metadata_reconciler = @import("reconciler.zig");
const metadata_transition_state = @import("transition_state.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const http_common = @import("../raft/transport/http_common.zig");
const backups_api = @import("../api/backups.zig");
const http_route_helpers = @import("../api/http_route_helpers.zig");
const indexes_api = @import("../api/indexes.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const tables_api = @import("../api/tables.zig");
const api_table_catalog = @import("../api/table_catalog.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const routes = @import("http_routes.zig");
const service = @import("service.zig");
const table_topology_mutations = @import("table_topology_mutations.zig");

const max_forwarded_table_create_body_bytes = tables_api.max_table_create_transport_bytes;

fn validateForwardedCreateTableBodySize(body_len: usize) !void {
    if (body_len > max_forwarded_table_create_body_bytes)
        return error.CreateTableRequestTooLarge;
}

/// Linux Debug registration can nest a retained catalog apply inside an
/// HTTP request. Both consensus backends need the same worker stack.
pub const catalog_handler_stack_size: usize = if (@import("builtin").os.tag == .linux and @import("builtin").mode == .debug)
    32 * 1024 * 1024
else
    std.Thread.SpawnConfig.default_stack_size;

pub const MetadataHttpServerConfig = struct {
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,
    /// Non-secret capability marker used by deployment controllers to prove
    /// that every upgraded metadata process is actually enforcing the
    /// configured internal-service authentication rollout mode.
    internal_service_auth_capability: ?[]const u8 = null,
    secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore = null,
};

pub const SplitRequest = table_operations.SplitRequest;
pub const MergeRequest = table_operations.MergeRequest;

pub const NodeShutdownRequest = struct {
    type: []const u8 = "remove",
    reason: []const u8 = "",
};

pub const NodeShutdownStoreStatus = admin_read_operations.NodeShutdownStoreStatus;
pub const NodeShutdownStatus = admin_read_operations.NodeShutdownStatus;

const RestoreExtensionsRequest = struct {
    installed_extensions: []const extension_domain.InstalledExtension = &.{},
    extension_members: []const extension_domain.ExtensionMember = &.{},
    extension_dependencies: []const extension_domain.ExtensionDependency = &.{},
};

pub const ReplaceTableDefinitionRequest = struct {
    expected: metadata_table_manager.TableRecord,
    definition: metadata_table_manager.TableRecord,
};

pub const ReseedExactCutoverResult = table_operations.ReseedExactCutoverResult;

fn systemCatalogServiceCall(comptime Service: type) *const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
    return struct {
        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const svc: *Service = @ptrCast(@alignCast(ptr));
            // Metadata service internals use native CPU deadlines. Keep the
            // borrowed ingress clock until this concrete service boundary.
            var native = context;
            native.deadline_ns = (api_table_catalog.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
            native.deadline_io = null;
            if (comptime Service == service.MetadataHttpService) {
                switch (input) {
                    .transaction_session_read, .transaction_session_compare => return transactionSessionCall(svc, alloc, native, input),
                    else => {},
                }
            }
            return system_catalog_operations.call(svc, alloc, native, input);
        }
    }.call;
}

fn transactionSessionCall(svc: *service.MetadataHttpService, a: std.mem.Allocator, request: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
    if (!request.setting_admin) return error.Forbidden;
    const wire = @import("transaction_session_wire.zig");
    const catalog = try svc.catalogIdentity();
    const identity: wire.Identity = .{ .group = catalog.metadata_group_id, .incarnation = catalog.metadata_incarnation };
    switch (call) {
        .transaction_session_read => |query| {
            if (query.cut == null) try svc.ensureSessionLinearizableRead(request);
            try request.ensureActive();
            const projected = svc.projectedStore() orelse return error.MissingMetadataStore;
            var txn = try projected.openSessionRead(a, identity.group);
            defer txn.abort();
            return wire.read(a, &txn, identity, query);
        },
        .transaction_session_compare => |compare| {
            if (!std.meta.eql(compare.identity, identity)) return error.CatalogGenerationChanged;
            const record = @import("transaction_session_record.zig");
            const frame = try wire.decodeBytes(a, compare.frame, wire.max_compare_bytes);
            defer a.free(frame);
            const changes = try record.decode(a, frame);
            defer a.free(changes.changes);
            try svc.ensureSessionLinearizableRead(request);
            {
                const projected = svc.projectedStore() orelse return error.MissingMetadataStore;
                var txn = try projected.openSessionRead(a, identity.group);
                defer txn.abort();
                if (!try record.matches(&txn, a, identity.group, changes)) return a.dupe(u8, "false");
            }
            const command: @import("storage/mod.zig").TransitionCommand = .{ .apply_transaction_sessions = frame };
            const version = try service.transitionRequiredCoordinatedDecoderVersion(a, command);
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(request, version);
            const term = (try svc.localSessionLeadershipTerm(request)) orelse return error.NotLeader;
            const accepted = try a.dupe(u8, "true");
            errdefer a.free(accepted);
            const rejected = try a.dupe(u8, "false");
            errdefer a.free(rejected);
            var submitted = false;
            // The read and decoder enrollment above cannot mutate the session.
            // Preserve the Raft admission evidence even if result lookup fails.
            defer if (submitted) request.markSQLSubmission();
            const applied = svc.proposeSessionCommandObserved(frame, term, &submitted, request) catch |err|
                return if (submitted) error.MetadataMutationOutcomeUnknown else err;
            a.free(if (applied) rejected else accepted);
            return if (applied) accepted else rejected;
        },
        else => unreachable,
    }
}

fn systemCatalogIdentityCall(comptime Service: type) *const fn (*anyopaque) anyerror!metadata_api.CatalogIdentity {
    return struct {
        fn call(ptr: *anyopaque) !metadata_api.CatalogIdentity {
            const svc: *Service = @ptrCast(@alignCast(ptr));
            return svc.catalogIdentity();
        }
    }.call;
}

fn storeRootReadinessCall(comptime Service: type) *const fn (*anyopaque, operation.RequestContext) anyerror!metadata_api.StoreRootReadiness {
    return struct {
        fn call(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.StoreRootReadiness {
            const protocol = @import("topology_protocol.zig");
            // Reprobe the current store decoder even if an older activation
            // still satisfies the UUID floor after the last member upgraded.
            return storeDecoderReadinessCall(Service, protocol.privacy_version)(ptr, request) catch |err| switch (err) {
                error.TableTopologyProtocolUpgradeRequired => storeDecoderReadinessCall(Service, protocol.store_root_uuid_decoder_version)(ptr, request),
                else => err,
            };
        }
    }.call;
}

fn schemaReaderReadinessCall(comptime Service: type) *const fn (*anyopaque, operation.RequestContext) anyerror!metadata_api.StoreDecoderReadiness {
    return struct {
        fn call(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.StoreDecoderReadiness {
            const svc: *Service = @ptrCast(@alignCast(ptr));
            try svc.ensureSchemaReaderDecoderReadyWithContext(request);
            return storeDecoderReadinessCall(Service, @import("topology_protocol.zig").schema_reader_capability_version)(ptr, request);
        }
    }.call;
}

fn storeDecoderReadinessCall(comptime Service: type, comptime required_version: u16) *const fn (*anyopaque, operation.RequestContext) anyerror!metadata_api.StoreDecoderReadiness {
    return decoderReadinessCall(Service, required_version, metadata_api.StoreDecoderReadiness);
}

fn decoderReadinessCall(comptime Service: type, comptime required_version: u16, comptime Result: type) *const fn (*anyopaque, operation.RequestContext) anyerror!Result {
    return struct {
        fn call(ptr: *anyopaque, request: operation.RequestContext) !Result {
            const svc: *Service = @ptrCast(@alignCast(ptr));
            const proof = try svc.ensureTableTopologyProtocolReadyWithContext(request, required_version);
            const incarnation = proof.metadata_incarnation orelse return error.MetadataIncarnationUnavailable;
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const activation = (try store.topologyActivation(svc.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
            if (!activation.satisfies(.{
                .version = required_version,
                .incarnation = incarnation,
                .member_count = proof.protected_member_count,
                .membership_fingerprint = proof.protected_membership_fingerprint,
            })) return error.TableTopologyProtocolUpgradeRequired;
            try svc.validateTableTopologyProtocolReadinessWithContext(request, proof);
            if (comptime Result == metadata_api.GraphPublicationJournalReadiness) return .{
                .activated_version = activation.version,
                .metadata_group_id = svc.metadata_group_id,
                .metadata_incarnation = incarnation,
            };
            return .{ .activated_version = activation.version };
        }
    }.call;
}

test "store-root readiness returns only an exact durable v17 activation" {
    const protocol = @import("topology_protocol.zig");
    const incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation = "0123456789abcdef0123456789abcdef".*;
    const proof: service.TableTopologyProtocolReadiness = .{
        .term = 7,
        .required_version = protocol.store_root_uuid_decoder_version,
        .metadata_incarnation = incarnation,
        .protected_member_count = 2,
        .protected_membership_fingerprint = @splat(3),
    };
    const FakeStore = struct {
        activation: ?protocol.Activation,
        fn topologyActivation(self: *@This(), _: u64) !?protocol.Activation {
            return self.activation;
        }
    };
    const Fake = struct {
        metadata_group_id: u64 = 21,
        store: FakeStore,
        proof: service.TableTopologyProtocolReadiness,
        validated: bool = false,
        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: operation.RequestContext, required: u16) !service.TableTopologyProtocolReadiness {
            if (required > self.proof.required_version) return error.TableTopologyProtocolUpgradeRequired;
            try std.testing.expectEqual(self.proof.required_version, required);
            return self.proof;
        }
        pub fn projectedStore(self: *@This()) ?*FakeStore {
            return &self.store;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, ready: service.TableTopologyProtocolReadiness) !void {
            try std.testing.expectEqualDeep(self.proof, ready);
            self.validated = true;
        }
    };
    const activation: protocol.Activation = .{
        .version = 17,
        .incarnation = incarnation,
        .member_count = 2,
        .membership_fingerprint = proof.protected_membership_fingerprint,
    };
    var fake: Fake = .{ .store = .{ .activation = activation }, .proof = proof };
    const call = comptime storeRootReadinessCall(Fake);
    try std.testing.expectEqual(@as(u16, 17), (try call(&fake, .{})).activated_version);
    try std.testing.expect(fake.validated);
    fake.validated = false;
    fake.store.activation.?.membership_fingerprint[0] ^= 1;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    try std.testing.expect(!fake.validated);
    fake.store.activation = null;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    var signing_proof = proof;
    signing_proof.required_version = protocol.store_root_signing_decoder_version;
    var signing_fake: Fake = .{ .store = .{ .activation = activation }, .proof = signing_proof };
    const signing_call = comptime storeDecoderReadinessCall(Fake, protocol.store_root_signing_decoder_version);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, signing_call(&signing_fake, .{}));
    signing_fake.store.activation.?.version = protocol.store_root_signing_decoder_version;
    try std.testing.expectEqual(protocol.store_root_signing_decoder_version, (try signing_call(&signing_fake, .{})).activated_version);
    signing_fake.validated = false;
    signing_fake.store.activation.?.member_count += 1;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, signing_call(&signing_fake, .{}));
    try std.testing.expect(!signing_fake.validated);

    var graph_proof = proof;
    graph_proof.required_version = protocol.graph_publication_journal_version;
    var graph_fake: Fake = .{ .store = .{ .activation = activation }, .proof = graph_proof };
    const graph_call = comptime decoderReadinessCall(Fake, protocol.graph_publication_journal_version, metadata_api.GraphPublicationJournalReadiness);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, graph_call(&graph_fake, .{}));
    graph_fake.store.activation.?.version = protocol.graph_publication_journal_version;
    try std.testing.expectEqualDeep(metadata_api.GraphPublicationJournalReadiness{
        .activated_version = protocol.graph_publication_journal_version,
        .metadata_group_id = graph_fake.metadata_group_id,
        .metadata_incarnation = incarnation,
    }, try graph_call(&graph_fake, .{}));
    graph_fake.validated = false;
    graph_fake.store.activation.?.membership_fingerprint[0] ^= 1;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, graph_call(&graph_fake, .{}));
    try std.testing.expect(!graph_fake.validated);
}

test "system catalog schema reader readiness binds exact durable membership after activation" {
    const protocol = @import("topology_protocol.zig");
    const Fake = struct {
        metadata_group_id: u64 = 21,
        prepared: bool = false,
        validated: bool = false,
        fail_validation: bool = false,
        activation: ?protocol.Activation = null,
        proof: service.TableTopologyProtocolReadiness,
        pub fn ensureSchemaReaderDecoderReadyWithContext(self: *@This(), _: operation.RequestContext) !void {
            self.prepared = true;
        }
        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: operation.RequestContext, required: u16) !service.TableTopologyProtocolReadiness {
            try std.testing.expect(self.prepared);
            try std.testing.expectEqual(protocol.schema_reader_capability_version, required);
            return self.proof;
        }
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn topologyActivation(self: *@This(), _: u64) !?protocol.Activation {
            return self.activation;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, _: service.TableTopologyProtocolReadiness) !void {
            if (self.fail_validation) return error.TableTopologyProtocolUpgradeRequired;
            self.validated = true;
        }
    };
    const proof: service.TableTopologyProtocolReadiness = .{
        .term = 7,
        .required_version = protocol.schema_reader_capability_version,
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .protected_member_count = 2,
        .protected_membership_fingerprint = @splat(3),
    };
    var fake: Fake = .{ .proof = proof };
    const call = comptime schemaReaderReadinessCall(Fake);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    try std.testing.expect(!fake.validated);
    fake.activation = .{ .version = protocol.schema_reader_capability_version, .incarnation = proof.metadata_incarnation.?, .member_count = 2, .membership_fingerprint = @splat(3) };
    try std.testing.expectEqual(protocol.schema_reader_capability_version, (try call(&fake, .{})).activated_version);
    fake.validated = false;
    fake.activation.?.membership_fingerprint[0] ^= 1;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    try std.testing.expect(!fake.validated);
    fake.activation.?.membership_fingerprint = @splat(3);
    fake.activation.?.version -= 1;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    fake.activation.?.version = protocol.schema_reader_capability_version;
    fake.fail_validation = true;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(&fake, .{}));
    try std.testing.expect(!fake.validated);
}

pub const AdminSource = struct {
    ptr: *anyopaque,
    quorum_ranked_sql: bool = false,
    vtable: *const VTable,
    reconciles_drains: bool = false,
    source_scopes: ?@import("../api/source_scope_metadata.zig").Port = null,
    changefeeds: ?@import("../api/changefeed_metadata.zig").Port = null,

    pub const VTable = struct {
        catalog_identity: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.CatalogIdentity = null,
        system_catalog: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 = null,

        head: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.MetadataHead = null,
        linearizable_head: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.MetadataHead = null,
        ensure_store_root_readiness: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.StoreRootReadiness = null,
        ensure_store_root_signing_readiness: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.StoreRootReadiness = null,
        ensure_schema_reader_readiness: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.StoreDecoderReadiness = null,
        ensure_graph_publication_journal_readiness: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.GraphPublicationJournalReadiness = null,
        linearizable_snapshot: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.AdminSnapshot = null,
        provisioning_snapshot: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, node_id: u64) anyerror!@import("restore_staging.zig").ProvisioningSnapshot = null,
        statement_barrier: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, routes.StatementPreparationRequest) anyerror!routes.StatementBarrierGrant = null,
        statement_source: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, routes.StatementPreparationRequest) anyerror!routes.StatementSourceGrant = null,
        statement_parent: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, routes.StatementPreparationRequest) anyerror!routes.StatementParentReply = null,
        statement_split_delivery: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, routes.StatementPreparationRequest) anyerror!routes.StatementSplitReply = null,
        statement_preparation: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, routes.StatementPreparationRequest) anyerror!@import("storage/statement_activation.zig").Intent = null,
        restore_staging_authority: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: @import("restore_staging.zig").AuthorityRequest) anyerror!@import("restore_staging.zig").AuthorityResponse = null,
        runtime_topology: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.MetadataRuntimeTopology = null,
        status: *const fn (ptr: *anyopaque) anyerror!metadata_api.MetadataStatus,
        planning_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
        peer_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
        control_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
        admin_snapshot: *const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot,
        routing_snapshot: *const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = unsupportedRoutingSnapshot,
        table_routing_snapshot: ?*const fn (ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_routing_snapshot: ?*const fn (ptr: *anyopaque, request: operation.RequestContext) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_table_projection: ?*const fn (*anyopaque, []const u8, operation.RequestContext) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_table_routing_snapshot: ?*const fn (ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_routing_token: ?*const fn (*anyopaque, operation.RequestContext) anyerror!metadata_api.CatalogRoutingChangeToken = null,
        owner_readiness: ?*const fn (*anyopaque, metadata_api.OwnerReadinessRequest, operation.RequestContext) anyerror!metadata_api.OwnerReadiness = null,
        decision_admission: ?*const fn (*anyopaque, metadata_api.DecisionAdmissionRequest, operation.RequestContext) anyerror!metadata_api.DecisionAdmission = null,
        raft_snapshot_policy: ?*const fn (*anyopaque, u64, operation.RequestContext) anyerror!metadata_api.RaftSnapshotPolicy = null,
        privacy_policy_binding: ?*const fn (*anyopaque, []const u8, operation.RequestContext) anyerror!metadata_api.PrivacyPolicyBinding = null,
        free_routing_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void = unsupportedFreeRoutingSnapshot,
        wait_for_routing_change: ?*const fn (ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) anyerror!metadata_api.CatalogRoutingChangeResult = null,
        validate_publication: ?*const fn (ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) anyerror!bool = null,
        validate_table_publication: ?*const fn (ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) anyerror!bool = null,
        validate_group_retirement: ?*const fn (
            ptr: *anyopaque,
            contract: metadata_api.CatalogGroupRetirementContract,
        ) anyerror!metadata_api.CatalogGroupRetirementValidation = null,
        free_admin_snapshot: *const fn (ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void,
        preflight_table_mutation_authority: ?*const fn (ptr: *anyopaque) anyerror!void = null,
        recover_table_mutation_authority: ?*const fn (ptr: *anyopaque, remaining_ms: u32) anyerror!void = null,
        create_table: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!void = null,
        create_table_with_context: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!void = null,
        replace_table_definition: ?*const fn (ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) anyerror!void = null,
        replace_table_definition_stamped: ?*const fn (ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) anyerror!metadata_api.CatalogMutationStamp = null,
        replace_table_definition_stamped_with_context: ?*const fn (*anyopaque, operation.RequestContext, metadata_table_manager.TableRecord, metadata_table_manager.TableRecord) anyerror!metadata_api.CatalogMutationStamp = null,
        restore_table: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) anyerror!void = null,
        restore_table_with_context: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            request: operation.RequestContext,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) anyerror!void = null,
        drop_table: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) anyerror!void = null,
        drop_table_with_context: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) anyerror!void = null,
        drop_table_exact_with_context: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) anyerror!table_topology_mutations.DropResult = null,
        update_schema: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) anyerror!void = null,
        mutate_schema: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected_version: ?u32) anyerror!tables_api.SchemaMutationResult = null,
        mutate_schema_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, tables_api.SchemaMutationMode, []const u8, ?u32) anyerror!tables_api.SchemaMutationResult = null,
        create_index: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) anyerror!void = null,
        drop_index: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) anyerror!void = null,
        mutate_index_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, []const u8, ?[]const u8) anyerror!void = null,
        put_artifact_enrichment: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) anyerror!void = null,
        delete_artifact_enrichment: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) anyerror!void = null,
        upsert_node: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) anyerror!void = null,
        request_node_shutdown: ?*const fn (ptr: *anyopaque, node_id: u64) anyerror!void = null,
        cancel_node_shutdown: ?*const fn (ptr: *anyopaque, node_id: u64) anyerror!void = null,
        finalize_node_shutdown: ?*const fn (ptr: *anyopaque, node_id: u64) anyerror!void = null,
        upsert_store: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) anyerror!void = null,
        report_store_baseline: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, bytes: []const u8) anyerror!store_report_baseline.Progress = null,

        report_store_update: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, bytes: []const u8) anyerror!store_report_update.Cursor = null,
        report_store_status: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) anyerror!void = null,
        upsert_schema_progress_batch: ?*const fn (ptr: *anyopaque, context: operation.RequestContext, records: []const metadata_table_manager.SchemaProgressRecord) anyerror!void = null,
        upsert_schema_progress: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.SchemaProgressRecord) anyerror!void = null,
        upsert_restore_progress: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.RestoreProgressRecord) anyerror!void = null,
        remove_restore_progress: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, identity: metadata_table_manager.RestoreProgressIdentity) anyerror!void = null,
        sync_restore_progress: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, sync: metadata_table_manager.RestoreProgressSync) anyerror!void = null,
        trigger_reallocate: ?*const fn (ptr: *anyopaque) anyerror!void = null,
        request_split: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: SplitRequest) anyerror!void = null,
        request_merge: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: MergeRequest) anyerror!void = null,
        reseed_replication_source_exact_cutover: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) anyerror!ReseedExactCutoverResult = null,
        install_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        update_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        drop_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) anyerror!void = null,
        enable_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension = null,
        disable_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension = null,
        configure_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        restore_extensions: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, installed: []const extension_domain.InstalledExtension, members: []const extension_domain.ExtensionMember, dependencies: []const extension_domain.ExtensionDependency) anyerror!void = null,
        record_json_response_allocation: ?*const fn (ptr: *anyopaque, bytes: usize) void = null,
    };

    pub fn head(self: AdminSource) !metadata_api.MetadataHead {
        if (self.vtable.head) |head_fn| return try head_fn(self.ptr);
        const current_status = try self.status();
        return .{
            .metadata_group_id = current_status.metadata_group_id,
            .metadata_incarnation = current_status.metadata_incarnation,
            .metadata_epoch = current_status.metadata_epoch,
        };
    }

    pub fn linearizableHead(self: AdminSource, request: operation.RequestContext) !metadata_api.MetadataHead {
        const fn_ptr = self.vtable.linearizable_head orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, request);
    }

    pub fn ensureStoreRootReadiness(self: AdminSource, request: operation.RequestContext) !metadata_api.StoreRootReadiness {
        const fn_ptr = self.vtable.ensure_store_root_readiness orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, request);
    }

    pub fn ensureStoreRootSigningReadiness(self: AdminSource, request: operation.RequestContext) !metadata_api.StoreRootReadiness {
        const fn_ptr = self.vtable.ensure_store_root_signing_readiness orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, request);
    }

    pub fn ensureGraphPublicationJournalReadiness(self: AdminSource, request: operation.RequestContext) !metadata_api.GraphPublicationJournalReadiness {
        const fn_ptr = self.vtable.ensure_graph_publication_journal_readiness orelse return error.UnsupportedOperation;
        return fn_ptr(self.ptr, request);
    }

    pub fn ensureSchemaReaderReadiness(self: AdminSource, request: operation.RequestContext) !metadata_api.StoreDecoderReadiness {
        const fn_ptr = self.vtable.ensure_schema_reader_readiness orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, request);
    }

    pub fn linearizableSnapshot(self: AdminSource, request: operation.RequestContext) !metadata_api.AdminSnapshot {
        const fn_ptr = self.vtable.linearizable_snapshot orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, request);
    }

    pub fn status(self: AdminSource) !metadata_api.MetadataStatus {
        return try self.vtable.status(self.ptr);
    }

    pub fn runtimeTopology(self: AdminSource) !metadata_api.MetadataRuntimeTopology {
        const topology_fn = self.vtable.runtime_topology orelse return error.UnsupportedOperation;
        return try topology_fn(self.ptr);
    }

    pub fn adminSnapshot(self: AdminSource) !metadata_api.AdminSnapshot {
        return try self.vtable.admin_snapshot(self.ptr);
    }

    pub fn routingSnapshot(self: AdminSource, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        return try self.vtable.routing_snapshot(self.ptr, deadline_ns);
    }

    pub fn tableRoutingSnapshot(self: AdminSource, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const capture = self.vtable.table_routing_snapshot orelse return error.UnsupportedOperation;
        return try capture(self.ptr, table_name, deadline_ns);
    }

    pub fn linearizableRoutingSnapshot(self: AdminSource, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const capture = self.vtable.linearizable_routing_snapshot orelse return error.UnsupportedOperation;
        return try capture(self.ptr, request);
    }

    pub fn linearizableTableRoutingSnapshot(self: AdminSource, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const capture = self.vtable.linearizable_table_routing_snapshot orelse return error.UnsupportedOperation;
        return try capture(self.ptr, table_name, request);
    }

    pub fn freeRoutingSnapshot(self: AdminSource, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        self.vtable.free_routing_snapshot(self.ptr, snapshot);
    }

    pub fn waitForRoutingChange(
        self: AdminSource,
        observed_token: metadata_api.CatalogRoutingChangeToken,
        deadline_ns: u64,
        confirm_absence: bool,
    ) !metadata_api.CatalogRoutingChangeResult {
        const wait = self.vtable.wait_for_routing_change orelse return error.UnsupportedOperation;
        return try wait(self.ptr, observed_token, deadline_ns, confirm_absence);
    }

    pub fn validatePublication(self: AdminSource, contract: metadata_api.CatalogPublicationContract) !bool {
        const validate = self.vtable.validate_publication orelse return error.UnsupportedOperation;
        return try validate(self.ptr, contract);
    }

    pub fn validateTablePublication(self: AdminSource, contract: metadata_api.CatalogTablePublicationContract) !bool {
        const validate = self.vtable.validate_table_publication orelse return error.UnsupportedOperation;
        return try validate(self.ptr, contract);
    }

    pub fn validateGroupRetirement(
        self: AdminSource,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const validate = self.vtable.validate_group_retirement orelse return error.UnsupportedOperation;
        return try validate(self.ptr, contract);
    }

    pub fn freeAdminSnapshot(self: AdminSource, snapshot: *metadata_api.AdminSnapshot) void {
        self.vtable.free_admin_snapshot(self.ptr, snapshot);
    }

    pub fn preflightTableMutationAuthority(self: AdminSource) !void {
        const preflight = self.vtable.preflight_table_mutation_authority orelse return;
        try preflight(self.ptr);
    }

    pub fn recoverTableMutationAuthority(self: AdminSource, remaining_ms: u32) !void {
        const recover = self.vtable.recover_table_mutation_authority orelse return error.NotLeader;
        try recover(self.ptr, remaining_ms);
    }

    pub fn createTable(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        const fn_ptr = self.vtable.create_table orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, req);
    }

    pub fn createTableWithContext(self: AdminSource, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        if (self.vtable.create_table_with_context) |create|
            return try create(self.ptr, alloc, request, table_name, req);
        try request.ensureActive();
        return try self.createTable(alloc, table_name, req);
    }

    pub fn replaceTableDefinition(self: AdminSource, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const fn_ptr = self.vtable.replace_table_definition orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, expected, replacement);
    }

    pub fn replaceTableDefinitionStamped(self: AdminSource, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !?metadata_api.CatalogMutationStamp {
        if (self.vtable.replace_table_definition_stamped) |fn_ptr|
            return try fn_ptr(self.ptr, expected, replacement);
        try self.replaceTableDefinition(expected, replacement);
        return null;
    }

    pub fn restoreTable(
        self: AdminSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        const fn_ptr = self.vtable.restore_table orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, location_uri, connection, artifact_backup_id, manifest);
    }

    pub fn restoreTableWithContext(
        self: AdminSource,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        if (self.vtable.restore_table_with_context) |restore|
            return try restore(self.ptr, alloc, request, table_name, location_uri, connection, artifact_backup_id, manifest);
        try request.ensureActive();
        return try self.restoreTable(alloc, table_name, location_uri, connection, artifact_backup_id, manifest);
    }

    pub fn dropTable(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8) !void {
        const fn_ptr = self.vtable.drop_table orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name);
    }

    pub fn dropTableWithContext(self: AdminSource, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !void {
        if (self.vtable.drop_table_with_context) |drop|
            return try drop(self.ptr, alloc, request, table_name);
        try request.ensureActive();
        return try self.dropTable(alloc, table_name);
    }

    pub fn dropTableExactWithContext(
        self: AdminSource,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        table_name: []const u8,
    ) !table_topology_mutations.DropResult {
        if (self.vtable.drop_table_exact_with_context) |drop|
            return try drop(self.ptr, alloc, request, table_name);
        try self.dropTableWithContext(alloc, request, table_name);
        return .{ .table_id = 0, .expected_transition_generation = 0, .group_ids = try alloc.alloc(u64, 0) };
    }

    pub fn updateSchema(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
        const fn_ptr = self.vtable.update_schema orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, schema_json);
    }

    pub fn mutateSchema(
        self: AdminSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        mode: tables_api.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !tables_api.SchemaMutationResult {
        const fn_ptr = self.vtable.mutate_schema orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, mode, body, expected_version);
    }

    pub fn createIndex(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const fn_ptr = self.vtable.create_index orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, index_name, index_json);
    }

    pub fn dropIndex(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const fn_ptr = self.vtable.drop_index orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, index_name);
    }

    pub fn putArtifactEnrichment(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
        const fn_ptr = self.vtable.put_artifact_enrichment orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, enrichment_name, enrichment_json);
    }

    pub fn deleteArtifactEnrichment(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) !void {
        const fn_ptr = self.vtable.delete_artifact_enrichment orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, enrichment_name);
    }

    pub fn upsertNode(self: AdminSource, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
        const fn_ptr = self.vtable.upsert_node orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, record);
    }

    pub fn requestNodeShutdown(self: AdminSource, node_id: u64) !void {
        const fn_ptr = self.vtable.request_node_shutdown orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, node_id);
    }

    pub fn cancelNodeShutdown(self: AdminSource, node_id: u64) !void {
        const fn_ptr = self.vtable.cancel_node_shutdown orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, node_id);
    }

    pub fn finalizeNodeShutdown(self: AdminSource, node_id: u64) !void {
        const fn_ptr = self.vtable.finalize_node_shutdown orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, node_id);
    }

    pub fn upsertStore(self: AdminSource, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
        const fn_ptr = self.vtable.upsert_store orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, record);
    }

    pub fn reportStoreStatus(self: AdminSource, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
        const fn_ptr = self.vtable.report_store_status orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, report);
    }

    pub fn upsertSchemaProgress(self: AdminSource, alloc: std.mem.Allocator, record: metadata_table_manager.SchemaProgressRecord) !void {
        const fn_ptr = self.vtable.upsert_schema_progress orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, record);
    }

    pub fn upsertRestoreProgress(self: AdminSource, alloc: std.mem.Allocator, record: metadata_table_manager.RestoreProgressRecord) !void {
        const fn_ptr = self.vtable.upsert_restore_progress orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, record);
    }

    pub fn removeRestoreProgress(self: AdminSource, alloc: std.mem.Allocator, identity: metadata_table_manager.RestoreProgressIdentity) !void {
        const fn_ptr = self.vtable.remove_restore_progress orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, identity);
    }

    pub fn syncRestoreProgress(self: AdminSource, alloc: std.mem.Allocator, sync: metadata_table_manager.RestoreProgressSync) !void {
        const fn_ptr = self.vtable.sync_restore_progress orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, sync);
    }

    pub fn triggerReallocate(self: AdminSource) !void {
        const fn_ptr = self.vtable.trigger_reallocate orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr);
    }

    pub fn requestSplit(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, req: SplitRequest) !void {
        const fn_ptr = self.vtable.request_split orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, req);
    }

    pub fn requestMerge(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, req: MergeRequest) !void {
        const fn_ptr = self.vtable.request_merge orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, req);
    }

    pub fn reseedReplicationSourceExactCutover(self: AdminSource, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
        const fn_ptr = self.vtable.reseed_replication_source_exact_cutover orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, table_name, source_ordinal);
    }

    pub fn installExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.install_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name, req);
    }

    pub fn updateExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.update_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name, req);
    }

    pub fn dropExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) !void {
        const fn_ptr = self.vtable.drop_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name, req);
    }

    pub fn enableExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.enable_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name);
    }

    pub fn disableExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.disable_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name);
    }

    pub fn configureExtension(self: AdminSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.configure_extension orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, name, req);
    }

    pub fn restoreExtensions(
        self: AdminSource,
        alloc: std.mem.Allocator,
        installed: []const extension_domain.InstalledExtension,
        members: []const extension_domain.ExtensionMember,
        dependencies: []const extension_domain.ExtensionDependency,
    ) !void {
        const fn_ptr = self.vtable.restore_extensions orelse return error.UnsupportedOperation;
        return try fn_ptr(self.ptr, alloc, installed, members, dependencies);
    }

    pub fn recordJsonResponseAllocation(self: AdminSource, bytes: usize) void {
        const fn_ptr = self.vtable.record_json_response_allocation orelse return;
        fn_ptr(self.ptr, bytes);
    }

    pub fn fromMetadataService(svc: *service.MetadataService) AdminSource {
        return .{
            .ptr = svc,
            .source_scopes = @import("../api/source_scope_metadata.zig").Port.fromService(svc),
            .changefeeds = @import("../api/changefeed_metadata.zig").Port.fromService(svc),
            .vtable = &.{
                .system_catalog = comptime systemCatalogServiceCall(service.MetadataService),
                .catalog_identity = comptime systemCatalogIdentityCall(service.MetadataService),
                .head = metadataServiceHead,
                .linearizable_head = metadataServiceLinearizableHead,
                .ensure_store_root_readiness = comptime storeRootReadinessCall(service.MetadataService),
                .ensure_store_root_signing_readiness = comptime storeDecoderReadinessCall(service.MetadataService, @import("topology_protocol.zig").store_root_signing_decoder_version),
                .ensure_schema_reader_readiness = comptime schemaReaderReadinessCall(service.MetadataService),
                .ensure_graph_publication_journal_readiness = comptime decoderReadinessCall(service.MetadataService, @import("topology_protocol.zig").graph_publication_journal_version, metadata_api.GraphPublicationJournalReadiness),
                .linearizable_snapshot = metadataServiceLinearizableSnapshot,
                .runtime_topology = metadataServiceRuntimeTopology,
                .status = metadataServiceStatus,
                .admin_snapshot = metadataServiceAdminSnapshot,
                .provisioning_snapshot = metadataServiceProvisioningSnapshot,
                .restore_staging_authority = metadataServiceRestoreStagingAuthority,
                .routing_snapshot = metadataServiceRoutingSnapshot,
                .table_routing_snapshot = metadataServiceTableRoutingSnapshot,
                .linearizable_routing_snapshot = metadataServiceLinearizableRoutingSnapshot,
                .linearizable_table_projection = metadataServiceLinearizableTableProjection,
                .linearizable_table_routing_snapshot = metadataServiceLinearizableTableRoutingSnapshot,
                .linearizable_routing_token = metadataServiceRoutingToken,
                .owner_readiness = metadataServiceOwnerReadiness,
                .decision_admission = metadataServiceDecisionAdmission,
                .raft_snapshot_policy = metadataServiceRaftSnapshotPolicy,
                .privacy_policy_binding = metadataServicePrivacyPolicyBinding,
                .free_routing_snapshot = metadataServiceFreeRoutingSnapshot,
                .wait_for_routing_change = metadataServiceWaitForRoutingChange,
                .validate_publication = metadataServiceValidatePublication,
                .validate_table_publication = metadataServiceValidateTablePublication,
                .validate_group_retirement = metadataServiceValidateGroupRetirement,
                .free_admin_snapshot = metadataServiceFreeAdminSnapshot,
                .preflight_table_mutation_authority = metadataServicePreflightTableMutationAuthority,
                .create_table = metadataServiceCreateTable,
                .create_table_with_context = metadataServiceCreateTableWithContext,
                .replace_table_definition = metadataServiceReplaceTableDefinition,
                .replace_table_definition_stamped = metadataServiceReplaceTableDefinitionStamped,
                .restore_table = metadataServiceRestoreTable,
                .restore_table_with_context = metadataServiceRestoreTableWithContext,
                .drop_table = metadataServiceDropTable,
                .drop_table_with_context = metadataServiceDropTableWithContext,
                .drop_table_exact_with_context = metadataServiceDropTableExactWithContext,
                .update_schema = metadataServiceUpdateSchema,
                .mutate_schema = metadataServiceMutateSchema,
                .create_index = metadataServiceCreateIndex,
                .drop_index = metadataServiceDropIndex,
                .put_artifact_enrichment = metadataServicePutArtifactEnrichment,
                .delete_artifact_enrichment = metadataServiceDeleteArtifactEnrichment,
                .upsert_node = metadataServiceUpsertNode,
                .request_node_shutdown = metadataServiceRequestNodeShutdown,
                .cancel_node_shutdown = metadataServiceCancelNodeShutdown,
                .finalize_node_shutdown = metadataServiceFinalizeNodeShutdown,
                .upsert_store = metadataServiceUpsertStore,
                .report_store_status = metadataServiceReportStoreStatus,
                .upsert_schema_progress = metadataServiceUpsertSchemaProgress,
                .upsert_schema_progress_batch = metadataServiceUpsertSchemaProgressBatch,
                .upsert_restore_progress = metadataServiceUpsertRestoreProgress,
                .remove_restore_progress = metadataServiceRemoveRestoreProgress,
                .sync_restore_progress = metadataServiceSyncRestoreProgress,
                .trigger_reallocate = metadataServiceTriggerReallocate,
                .request_split = metadataServiceRequestSplit,
                .request_merge = metadataServiceRequestMerge,
                .reseed_replication_source_exact_cutover = metadataServiceReseedReplicationSourceExactCutover,
                .install_extension = metadataServiceInstallExtension,
                .update_extension = metadataServiceUpdateExtension,
                .drop_extension = metadataServiceDropExtension,
                .enable_extension = metadataServiceEnableExtension,
                .disable_extension = metadataServiceDisableExtension,
                .configure_extension = metadataServiceConfigureExtension,
                .restore_extensions = metadataServiceRestoreExtensions,
                .record_json_response_allocation = metadataServiceRecordJsonResponseAllocation,
            },
        };
    }

    pub fn fromMetadataHttpService(svc: *service.MetadataHttpService) AdminSource {
        return .{
            .ptr = svc,
            .source_scopes = @import("../api/source_scope_metadata.zig").Port.fromService(svc),
            .changefeeds = @import("../api/changefeed_metadata.zig").Port.fromService(svc),
            .vtable = &.{
                .system_catalog = comptime systemCatalogServiceCall(service.MetadataHttpService),
                .catalog_identity = comptime systemCatalogIdentityCall(service.MetadataHttpService),
                .head = metadataHttpServiceHead,
                .linearizable_head = metadataHttpServiceLinearizableHead,
                .ensure_store_root_readiness = comptime storeRootReadinessCall(service.MetadataHttpService),
                .ensure_store_root_signing_readiness = comptime storeDecoderReadinessCall(service.MetadataHttpService, @import("topology_protocol.zig").store_root_signing_decoder_version),
                .ensure_schema_reader_readiness = comptime schemaReaderReadinessCall(service.MetadataHttpService),
                .ensure_graph_publication_journal_readiness = comptime decoderReadinessCall(service.MetadataHttpService, @import("topology_protocol.zig").graph_publication_journal_version, metadata_api.GraphPublicationJournalReadiness),
                .linearizable_snapshot = metadataHttpServiceLinearizableSnapshot,
                .runtime_topology = metadataHttpServiceRuntimeTopology,
                .status = metadataHttpServiceStatus,
                .control_snapshot = metadataHttpServiceControlSnapshot,
                .peer_snapshot = metadataHttpServicePeerSnapshot,
                .planning_snapshot = metadataHttpServicePlanningSnapshot,
                .admin_snapshot = metadataHttpServiceAdminSnapshot,
                .provisioning_snapshot = metadataHttpServiceProvisioningSnapshot,
                .statement_preparation = metadataHttpServiceStatementPreparation,
                .statement_barrier = metadataHttpServiceStatementBarrier,
                .statement_source = metadataHttpServiceStatementSource,
                .statement_parent = metadataHttpServiceStatementParent,
                .statement_split_delivery = metadataHttpServiceStatementSplitDelivery,
                .restore_staging_authority = metadataHttpServiceRestoreStagingAuthority,
                .routing_snapshot = metadataHttpServiceRoutingSnapshot,
                .table_routing_snapshot = metadataHttpServiceTableRoutingSnapshot,
                .linearizable_routing_snapshot = metadataHttpServiceLinearizableRoutingSnapshot,
                .linearizable_table_projection = metadataHttpServiceLinearizableTableProjection,
                .linearizable_table_routing_snapshot = metadataHttpServiceLinearizableTableRoutingSnapshot,
                .linearizable_routing_token = metadataHttpServiceRoutingToken,
                .owner_readiness = metadataHttpServiceOwnerReadiness,
                .decision_admission = metadataHttpServiceDecisionAdmission,
                .raft_snapshot_policy = metadataHttpServiceRaftSnapshotPolicy,
                .privacy_policy_binding = metadataHttpServicePrivacyPolicyBinding,
                .free_routing_snapshot = metadataHttpServiceFreeRoutingSnapshot,
                .wait_for_routing_change = metadataHttpServiceWaitForRoutingChange,
                .validate_publication = metadataHttpServiceValidatePublication,
                .validate_table_publication = metadataHttpServiceValidateTablePublication,
                .validate_group_retirement = metadataHttpServiceValidateGroupRetirement,
                .free_admin_snapshot = metadataHttpServiceFreeAdminSnapshot,
                .preflight_table_mutation_authority = metadataHttpServicePreflightTableMutationAuthority,
                .recover_table_mutation_authority = metadataHttpServiceRecoverTableMutationAuthority,
                .create_table = metadataHttpServiceCreateTable,
                .create_table_with_context = metadataHttpServiceCreateTableWithContext,
                .replace_table_definition = metadataHttpServiceReplaceTableDefinition,
                .replace_table_definition_stamped = metadataHttpServiceReplaceTableDefinitionStamped,
                .restore_table = metadataHttpServiceRestoreTable,
                .restore_table_with_context = metadataHttpServiceRestoreTableWithContext,
                .drop_table = metadataHttpServiceDropTable,
                .drop_table_with_context = metadataHttpServiceDropTableWithContext,
                .drop_table_exact_with_context = metadataHttpServiceDropTableExactWithContext,
                .update_schema = metadataHttpServiceUpdateSchema,
                .mutate_schema = metadataHttpServiceMutateSchema,
                .create_index = metadataHttpServiceCreateIndex,
                .drop_index = metadataHttpServiceDropIndex,
                .put_artifact_enrichment = metadataHttpServicePutArtifactEnrichment,
                .delete_artifact_enrichment = metadataHttpServiceDeleteArtifactEnrichment,
                .upsert_node = metadataHttpServiceUpsertNode,
                .request_node_shutdown = metadataHttpServiceRequestNodeShutdown,
                .cancel_node_shutdown = metadataHttpServiceCancelNodeShutdown,
                .finalize_node_shutdown = metadataHttpServiceFinalizeNodeShutdown,
                .upsert_store = metadataHttpServiceUpsertStore,
                .report_store_status = metadataHttpServiceReportStoreStatus,
                .report_store_baseline = metadataHttpServiceReportStoreBaseline,

                .report_store_update = metadataHttpServiceReportStoreUpdate,
                .upsert_schema_progress = metadataHttpServiceUpsertSchemaProgress,
                .upsert_schema_progress_batch = metadataHttpServiceUpsertSchemaProgressBatch,
                .upsert_restore_progress = metadataHttpServiceUpsertRestoreProgress,
                .remove_restore_progress = metadataHttpServiceRemoveRestoreProgress,
                .sync_restore_progress = metadataHttpServiceSyncRestoreProgress,
                .trigger_reallocate = metadataHttpServiceTriggerReallocate,
                .request_split = metadataHttpServiceRequestSplit,
                .request_merge = metadataHttpServiceRequestMerge,
                .reseed_replication_source_exact_cutover = metadataHttpServiceReseedReplicationSourceExactCutover,
                .install_extension = metadataHttpServiceInstallExtension,
                .update_extension = metadataHttpServiceUpdateExtension,
                .drop_extension = metadataHttpServiceDropExtension,
                .enable_extension = metadataHttpServiceEnableExtension,
                .disable_extension = metadataHttpServiceDisableExtension,
                .configure_extension = metadataHttpServiceConfigureExtension,
                .restore_extensions = metadataHttpServiceRestoreExtensions,
                .record_json_response_allocation = metadataHttpServiceRecordJsonResponseAllocation,
            },
        };
    }

    fn unsupportedRoutingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
        return error.CatalogRoutingUnavailable;
    }

    fn unsupportedFreeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
        unreachable;
    }

    fn metadataServiceHead(ptr: *anyopaque) !metadata_api.MetadataHead {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return svc.head();
    }

    fn sameSnapshotFence(before: service.AdminSnapshotFence, after: service.AdminSnapshotFence) bool {
        return service.sameAdminSnapshotFence(before, after);
    }

    /// The read-index barrier establishes authority, while the before/after
    /// status token makes the multi-collection AdminSnapshot capture atomic.
    /// Optimistic retries avoid holding the Raft runtime lock while cloning a
    /// potentially large response.
    fn coherentLinearizableSnapshot(
        comptime Service: type,
        svc: *Service,
        request: operation.RequestContext,
    ) !metadata_api.AdminSnapshot {
        return service.coherentLinearizableAdminSnapshot(Service, svc, request);
    }

    fn metadataServiceLinearizableHead(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.MetadataHead {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        return svc.head();
    }

    fn metadataServiceLinearizableSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try coherentLinearizableSnapshot(service.MetadataService, svc, request);
    }

    fn captureProvisioningSnapshot(comptime Service: type, svc: *Service, alloc: std.mem.Allocator, request: operation.RequestContext, node_id: u64) !@import("restore_staging.zig").ProvisioningSnapshot {
        if (node_id == 0) return error.InvalidArgument;
        try svc.ensureLinearizableReadWithContext(request);
        for (0..3) |_| {
            try request.ensureActive();
            const before = try svc.adminSnapshotFence();
            const captured_head = svc.head();
            var unscoped = try svc.captureProvisioningCatalog(alloc);
            defer unscoped.deinit(alloc);
            const placements = try svc.listProjectedPlacementIntents(alloc);
            defer svc.freeProjectedPlacementIntents(alloc, placements);
            var catalog = try @import("restore_staging.zig").scopeProvisioningForNode(alloc, unscoped, node_id, placements);
            errdefer catalog.deinit(alloc);
            const after = try svc.adminSnapshotFence();
            if (service.sameAdminSnapshotFence(before, after)) return .{
                .node_id = node_id,
                .metadata_group_id = captured_head.metadata_group_id,
                .metadata_incarnation = captured_head.metadata_incarnation orelse return error.MetadataIncarnationUnavailable,
                .metadata_epoch = captured_head.metadata_epoch,
                .catalog = catalog,
            };
            catalog.deinit(alloc);
        }
        return error.MetadataLinearizableReadTimeout;
    }

    fn metadataServiceProvisioningSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, node_id: u64) !@import("restore_staging.zig").ProvisioningSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return captureProvisioningSnapshot(service.MetadataService, svc, alloc, request, node_id);
    }

    fn metadataHttpServiceProvisioningSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, node_id: u64) !@import("restore_staging.zig").ProvisioningSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return captureProvisioningSnapshot(service.MetadataHttpService, svc, alloc, request, node_id);
    }

    pub const RestoreAuthorityScope = struct {
        group: u64,
        incarnation: ?metadata_api.MetadataClusterIncarnation,
        generation: u64,
    };

    pub fn captureRestoreStagingAuthority(comptime Service: type, svc: *Service, alloc: std.mem.Allocator, request: operation.RequestContext, input: @import("restore_staging.zig").AuthorityRequest) !@import("restore_staging.zig").AuthorityResponse {
        const Raft = struct {
            fn scope(source: *Service) !RestoreAuthorityScope {
                const fence = try source.adminSnapshotFence();
                return .{ .group = fence.metadata_group_id, .incarnation = fence.metadata_incarnation, .generation = fence.metadata_raft_term };
            }

            fn head(source: *Service) !metadata_api.MetadataHead {
                return source.head();
            }
        };
        return captureRestoreStagingAuthorityFenced(svc, alloc, request, input, Raft.scope, Raft.head);
    }

    pub fn captureRestoreStagingAuthorityFenced(
        svc: anytype,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        input: @import("restore_staging.zig").AuthorityRequest,
        comptime captureScope: anytype,
        comptime captureHead: anytype,
    ) !@import("restore_staging.zig").AuthorityResponse {
        try input.validate();
        if (input.rewrite_donor != null) return error.RestoreStagingScopeChanged;
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const owner_group = input.owner_group orelse if (input.receipt) |receipt| receipt.owner_group else null;
        for (0..3) |_| {
            try request.ensureActive();
            const before = try captureScope(svc);
            // Renew the barrier for every retry under the current voting scope.
            try svc.ensureLinearizableReadWithContext(request);
            const authority_head = try captureHead(svc);
            if (before.group != authority_head.metadata_group_id or
                !std.meta.eql(before.incarnation, authority_head.metadata_incarnation)) return error.MetadataSnapshotUnavailable;
            // The host's existing internal-service middleware authenticates a
            // cluster service claim. node_id is scoped against durable actual
            // placement grants, not treated as cryptographic per-node proof.
            if (!try store.restoreStagingAuthorityAllowed(alloc, svc.metadata_group_id, input.plan_id, input.node_id, owner_group)) return error.RestoreStagingScopeChanged;
            var result: @import("restore_staging.zig").AuthorityResponse = .{
                .node_id = input.node_id,
                .plan_id = input.plan_id,
                .metadata_group_id = authority_head.metadata_group_id,
                .metadata_incarnation = authority_head.metadata_incarnation orelse return error.MetadataIncarnationUnavailable,
                .metadata_epoch = authority_head.metadata_epoch,
                .progress = try store.loadRestoreStagingProgress(alloc, svc.metadata_group_id, input.plan_id),
            };
            errdefer result.deinit(alloc);
            if (result.progress != null) {
                if (input.include_plan) {
                    if (try store.loadRestoreStaging(alloc, svc.metadata_group_id, input.plan_id)) |loaded_value| {
                        var loaded = loaded_value;
                        defer loaded.deinit();
                        result.job_json = try std.json.Stringify.valueAlloc(alloc, loaded.value, .{});
                    }
                }
                if (input.receipt) |receipt| {
                    if (try store.loadRestoreStagingReceipt(alloc, svc.metadata_group_id, input.plan_id, receipt.state, receipt.owner_group)) |bytes| {
                        defer alloc.free(bytes);
                        if (bytes.len != 32) return error.InvalidRestoreStaging;
                        result.receipt = bytes[0..32].*;
                    }
                }
            }
            try request.ensureActive();
            const after_progress = try store.loadRestoreStagingProgress(alloc, svc.metadata_group_id, input.plan_id);
            if (!std.meta.eql(before, try captureScope(svc))) return error.NotLeader;
            // Unrelated catalog updates can advance the global epoch.
            // Recheck the exact placement grant and the plan's own revision.
            if (std.meta.eql(result.progress, after_progress)) {
                if (!try store.restoreStagingAuthorityAllowed(alloc, svc.metadata_group_id, input.plan_id, input.node_id, owner_group)) return error.RestoreStagingScopeChanged;
                try result.validate(input);
                return result;
            }
            result.deinit(alloc);
        }
        return error.MetadataLinearizableReadTimeout;
    }

    fn metadataServiceRestoreStagingAuthority(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: @import("restore_staging.zig").AuthorityRequest) !@import("restore_staging.zig").AuthorityResponse {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return captureRestoreStagingAuthority(service.MetadataService, svc, alloc, request, input);
    }

    fn metadataHttpServiceStatementBarrier(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !routes.StatementBarrierGrant {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.statementBarrierGrant(alloc, try svc.statementLeaderTerm(request), input, request);
    }
    fn metadataHttpServiceStatementSource(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !routes.StatementSourceGrant {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.statementSourceGrant(alloc, try svc.statementLeaderTerm(request), input, request);
    }

    fn metadataHttpServiceStatementParent(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !routes.StatementParentReply {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const receiver = input.split_receiver orelse return error.InvalidTableTransitionFence;
        const action = input.parent orelse return error.InvalidTableTransitionFence;
        const term = try svc.statementLeaderTerm(request);
        const grant = try svc.statementParentGrant(alloc, term, input.table, input.name, receiver, input.digest, action == .retire, request);
        return routes.StatementParentReply.encode(alloc, receiver, try grant.descriptor.encode(alloc), grant.retirement);
    }

    fn metadataHttpServiceStatementSplitDelivery(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !routes.StatementSplitReply {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const receiver = input.split_receiver orelse return error.InvalidTableTransitionFence;
        try request.ensureActive();
        const term = try svc.statementLeaderTerm(request);
        const delivery = try svc.loadStatementSplitDelivery(alloc, term, input.table, receiver, input.digest, request);
        defer alloc.free(delivery.decision);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const record = try store.getTable(alloc, svc.metadata_group_id, input.table) orelse return error.InvalidTableTransitionFence;
        if (record.table_id != input.table or record.statement_timeline == null or !std.mem.eql(u8, record.name, input.name))
            return error.InvalidTableTransitionFence;
        const reply = try routes.StatementSplitReply.encode(alloc, receiver, delivery.decision, delivery.parent_key);
        if (try svc.statementLeaderTerm(request) != term) return error.NotLeader;
        try request.ensureActive();
        return reply;
    }

    fn metadataHttpServiceStatementPreparation(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !@import("storage/statement_activation.zig").Intent {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        const term = try svc.statementLeaderTerm(request);
        try svc.ensureLinearizableReadWithContext(request);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const plan = try readStatementPreparation(store, svc.metadata_group_id, alloc, request, input);
        if (try svc.statementLeaderTerm(request) != term) return error.NotLeader;
        try request.ensureActive();
        return plan;
    }

    pub fn readStatementPreparation(store: anytype, group: u64, alloc: std.mem.Allocator, request: operation.RequestContext, input: routes.StatementPreparationRequest) !@import("storage/statement_activation.zig").Intent {
        const activation = @import("storage/statement_activation.zig");
        const budget = @import("antfly_local_sources").api_routing_budget.RoutingBudget{
            .deadline_ns = request.deadline_ns orelse return error.InvalidArgument,
            .cancellation = request.cancellation,
        };
        const bytes = try store.getStatementPreparationWithBudget(alloc, group, input.table, budget) orelse return error.MissingStatementPreparation;
        const plan = try activation.decode(alloc, activation.Intent, bytes);
        if (plan.metadata_group != group or plan.table != input.table or !std.meta.eql(try plan.digest(alloc), input.digest))
            return error.InvalidTableTransitionFence;
        const record = try store.getTable(alloc, group, input.table) orelse return error.MissingStatementPreparation;
        if (record.table_id != input.table or record.statement_timeline != null or !std.mem.eql(u8, record.name, input.name))
            return error.InvalidTableTransitionFence;
        try request.ensureActive();
        return plan;
    }

    fn metadataHttpServiceRestoreStagingAuthority(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, input: @import("restore_staging.zig").AuthorityRequest) !@import("restore_staging.zig").AuthorityResponse {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return captureRestoreStagingAuthority(service.MetadataHttpService, svc, alloc, request, input);
    }

    fn metadataServiceStatus(ptr: *anyopaque) !metadata_api.MetadataStatus {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.status();
    }

    fn metadataServiceRuntimeTopology(ptr: *anyopaque) !metadata_api.MetadataRuntimeTopology {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.runtimeTopology();
    }

    fn metadataServiceAdminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.adminSnapshot();
    }

    fn metadataServiceRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.catalogRoutingSnapshot(deadline_ns);
    }

    fn metadataServiceTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
    }

    fn metadataServiceLinearizableRoutingSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try service.linearizableCatalogRoutingSnapshot(service.MetadataService, svc, request);
    }

    fn linearizableTableProjection(svc: anytype, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const deadline = (api_table_catalog.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = request.deadline_ns, .io = request.deadline_io });
        const point = store.captureCatalogTableProjection(svc.alloc, svc.metadata_group_id, table_name, deadline) catch |err| switch (err) {
            error.InvalidDerivedCatalogIndex => return error.MetadataSnapshotUnavailable,
            else => return err,
        };
        return .{
            .metadata_group_id = svc.metadata_group_id,
            .metadata_incarnation = point.metadata_incarnation,
            .catalog_revision = point.catalog_revision,
            .change_token = .{
                .metadata_group_id = svc.metadata_group_id,
                .metadata_incarnation = point.metadata_incarnation,
                .revision = point.catalog_revision,
            },
            .tables = point.tables,
            .ranges = point.ranges,
        };
    }

    fn metadataServiceLinearizableTableProjection(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return linearizableTableProjection(svc, table_name, request);
    }

    fn metadataServiceLinearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        return try svc.catalogTableRoutingSnapshot(table_name, request.deadline_ns);
    }

    fn metadataServiceRoutingToken(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.CatalogRoutingChangeToken {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        try svc.ensureLinearizableReadWithContext(request);
        const token = try svc.catalogRoutingChangeToken();
        try request.ensureActive();
        return token;
    }

    fn metadataServiceOwnerReadiness(ptr: *anyopaque, input: metadata_api.OwnerReadinessRequest, request: operation.RequestContext) !metadata_api.OwnerReadiness {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        const result = try svc.ownerReadiness(input, .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation });
        try request.ensureActive();
        return result;
    }

    fn metadataServiceDecisionAdmission(ptr: *anyopaque, input: metadata_api.DecisionAdmissionRequest, request: operation.RequestContext) !metadata_api.DecisionAdmission {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        const result = try svc.decisionAdmission(input, .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation });
        try request.ensureActive();
        return result;
    }

    fn metadataServiceRaftSnapshotPolicy(ptr: *anyopaque, group_id: u64, request: operation.RequestContext) !metadata_api.RaftSnapshotPolicy {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return store.raftSnapshotPolicy(svc.alloc, svc.metadata_group_id, group_id);
    }

    fn metadataServicePrivacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.PrivacyPolicyBinding {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        const native = try request.platformDeadline();
        return svc.privacyPolicyBinding(table_name, native.deadline_ns);
    }

    fn metadataServiceFreeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        svc.freeCatalogRoutingSnapshot(snapshot);
    }

    fn metadataServiceWaitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) !metadata_api.CatalogRoutingChangeResult {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.waitForCatalogRoutingChange(observed_token, deadline_ns, confirm_absence);
    }

    fn metadataServiceValidatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.validatePublication(contract);
    }

    fn metadataServiceValidateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.validateTablePublication(contract);
    }

    fn metadataServiceValidateGroupRetirement(
        ptr: *anyopaque,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try svc.validateGroupRetirement(contract);
    }

    fn metadataServiceFreeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        svc.freeAdminSnapshot(snapshot);
    }

    fn flushMetadataServiceMutation(svc: *service.MetadataService) !void {
        _ = svc;
    }

    fn flushMetadataHttpServiceMutation(svc: *service.MetadataHttpService) !void {
        _ = svc;
    }

    fn replaceTableDefinitionOnService(
        svc: anytype,
        expected: metadata_table_manager.TableRecord,
        replacement: metadata_table_manager.TableRecord,
    ) !void {
        _ = try replaceTableDefinitionOnServiceStamped(svc, expected, replacement);
    }

    pub fn replaceTableDefinitionOnServiceStamped(
        svc: anytype,
        expected: metadata_table_manager.TableRecord,
        replacement: metadata_table_manager.TableRecord,
    ) !metadata_api.CatalogMutationStamp {
        if (try service.admitPrivacyProgressOnService(svc, expected, replacement))
            return svc.replaceTableDefinitionStamped(expected, replacement);
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        try service.validateCurrentTableDefinitionOnService(svc, &snapshot, expected, replacement);
        try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(std.heap.page_allocator, replacement.indexes_json);
        try managed_embedder.validateEmbeddingProducerOwnershipJson(std.heap.page_allocator, replacement.indexes_json);
        if (try extension_table_ownership.definitionMutationTouchesOwnedState(
            std.heap.page_allocator,
            &snapshot,
            expected,
            replacement,
        )) return error.ExtensionOwnedObject;
        return try svc.replaceTableDefinitionStamped(expected, replacement);
    }

    fn metadataServiceCreateTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        return metadataServiceCreateTableWithContext(ptr, alloc, .{}, table_name, req);
    }

    fn metadataServiceCreateTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try table_topology_mutations.create(svc, alloc, request, table_name, req);
    }

    fn metadataServiceReplaceTableDefinition(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try replaceTableDefinitionOnService(svc, expected, replacement);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceReplaceTableDefinitionStamped(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        const stamp = try replaceTableDefinitionOnServiceStamped(svc, expected, replacement);
        try flushMetadataServiceMutation(svc);
        return stamp;
    }

    fn metadataServiceRestoreTable(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        return metadataServiceRestoreTableWithContext(ptr, alloc, .{}, table_name, location_uri, connection, artifact_backup_id, manifest);
    }

    fn metadataServiceRestoreTableWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try persistRestoreTableIntent(svc, alloc, request, table_name, location_uri, connection, artifact_backup_id, manifest);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceDropTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) !void {
        return metadataServiceDropTableWithContext(ptr, alloc, .{}, table_name);
    }

    fn metadataServiceDropTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !void {
        var result = try metadataServiceDropTableExactWithContext(ptr, alloc, request, table_name);
        defer result.deinit(alloc);
    }

    fn metadataServiceDropTableExactWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !table_topology_mutations.DropResult {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return try table_topology_mutations.drop(svc, alloc, request, table_name);
    }

    pub fn mutateSchemaOnService(
        svc: anytype,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        mode: tables_api.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !tables_api.SchemaMutationResult {
        // Unconditional mutations retry a generation race against the newest
        // authoritative document. Conditional mutations must surface the race
        // to the caller instead of silently changing their precondition.
        const max_attempts = 8;
        for (0..max_attempts) |attempt| {
            var snapshot = try svc.adminSnapshot();
            defer svc.freeAdminSnapshot(&snapshot);
            const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
            if (extensionOwnsTableShape(&snapshot, table_name)) return error.ExtensionOwnedObject;
            if (expected_version) |expected| {
                if (try tables_api.schemaVersion(table.schema_json) != expected)
                    return error.SchemaVersionChanged;
            }

            const updated = try tables_api.applySchemaMutationRecord(alloc, table, mode, body);
            defer metadata_table_manager.freeTable(alloc, updated);
            svc.replaceTableDefinition(table.*, updated) catch |err| switch (err) {
                error.MetadataMutationNotApplied => if (attempt + 1 < max_attempts) continue else return err,
                error.TableGenerationChanged => {
                    if (expected_version != null) return error.SchemaVersionChanged;
                    continue;
                },
                else => return err,
            };
            return .{
                .version = try tables_api.schemaVersion(updated.schema_json),
                .schema_json = try alloc.dupe(u8, updated.schema_json),
            };
        }
        return error.TableGenerationChanged;
    }

    fn metadataServiceUpdateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
        var result = try metadataServiceMutateSchema(ptr, alloc, table_name, .replace, schema_json, null);
        result.deinit(alloc);
    }

    fn metadataServiceMutateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables_api.SchemaMutationResult {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        const result = try mutateSchemaOnService(svc, alloc, table_name, mode, body, expected_version);
        errdefer {
            var owned = result;
            owned.deinit(alloc);
        }
        try flushMetadataServiceMutation(svc);
        return result;
    }

    pub fn mutateIndexOnService(
        svc: anytype,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
        index_json: ?[]const u8,
    ) !void {
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        if (extensionOwnsIndex(&snapshot, table_name, index_name)) return error.ExtensionOwnedObject;

        const indexes_json = if (index_json) |definition|
            try indexes_api.addIndexToTableIndexesJson(alloc, table.indexes_json, index_name, definition)
        else
            (try indexes_api.removeIndexFromTableIndexesJson(alloc, table.indexes_json, index_name)) orelse return error.IndexNotFound;
        defer alloc.free(indexes_json);
        try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, indexes_json);
        try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, indexes_json);
        var replacement = table.*;
        replacement.indexes_json = indexes_json;
        try svc.replaceTableDefinition(table.*, replacement);
    }

    fn metadataServiceCreateIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try mutateIndexOnService(svc, alloc, table_name, index_name, index_json);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceDropIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try mutateIndexOnService(svc, alloc, table_name, index_name, null);
        try flushMetadataServiceMutation(svc);
    }

    pub fn mutateArtifactEnrichmentOnService(svc: anytype, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: ?[]const u8) !void {
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        if (extensionOwnsEnrichment(&snapshot, table_name, enrichment_name)) return error.ExtensionOwnedObject;
        const indexes = if (enrichment_json) |definition|
            try indexes_api.addEnrichmentToTableIndexesJson(alloc, table.indexes_json, enrichment_name, definition)
        else
            (try indexes_api.removeEnrichmentFromTableIndexesJson(alloc, table.indexes_json, enrichment_name)) orelse return error.EnrichmentNotFound;
        defer alloc.free(indexes);
        try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, indexes);
        try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, indexes);
        var updated = table.*;
        updated.indexes_json = indexes;
        try svc.replaceTableDefinition(table.*, updated);
    }

    fn metadataServicePutArtifactEnrichment(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try mutateArtifactEnrichmentOnService(svc, alloc, table_name, enrichment_name, enrichment_json);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceDeleteArtifactEnrichment(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try mutateArtifactEnrichmentOnService(svc, alloc, table_name, enrichment_name, null);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceUpsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeStore(alloc, record);
        try svc.registerStore(record);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceUpsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeNode(alloc, record);
        try svc.registerNode(record);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceRequestNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.requestNodeShutdown(node_id);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceCancelNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.cancelNodeShutdown(node_id);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceFinalizeNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.finalizeNodeShutdown(node_id);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceReportStoreStatus(ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        defer freeStoreStatusReport(alloc, report);
        try svc.reportStoreStatus(report);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceUpsertSchemaProgressBatch(ptr: *anyopaque, context: operation.RequestContext, records: []const metadata_table_manager.SchemaProgressRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.upsertSchemaProgressBatch(context, records);
    }

    fn metadataServiceUpsertSchemaProgress(ptr: *anyopaque, _: std.mem.Allocator, record: metadata_table_manager.SchemaProgressRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.upsertSchemaProgress(record);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceUpsertRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, record: metadata_table_manager.RestoreProgressRecord) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.upsertRestoreProgress(record);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceRemoveRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, identity: metadata_table_manager.RestoreProgressIdentity) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.removeRestoreProgress(identity.table_id, identity.node_id, identity.group_id);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceSyncRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, sync: metadata_table_manager.RestoreProgressSync) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.syncRestoreProgress(sync);
    }

    fn metadataServiceTriggerReallocate(ptr: *anyopaque) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.requestReallocation(platform_clock.Clock.real().nowRealtimeMs());
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceRequestSplit(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: SplitRequest) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return requestTableSplitOnService(svc, alloc, table_name, req, flushMetadataServiceMutation);
    }

    fn metadataServiceRequestMerge(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: MergeRequest) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        return requestTableMergeOnService(svc, alloc, table_name, req, flushMetadataServiceMutation);
    }

    // Split admission acknowledges the durable proposal. Status reads observe apply.
    fn requestTableSplitOnService(
        svc: anytype,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: SplitRequest,
        comptime finish: anytype,
    ) !void {
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        const intent = (try prepareSplitIntent(&snapshot, table_name, req)) orelse return;

        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        _ = try workflow.requestSplit(svc, intent);
        try finish(svc);
    }

    fn requestTableMergeOnService(
        svc: anytype,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: MergeRequest,
        comptime finish: anytype,
    ) !void {
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        try group_ids.requireDataGroupId(req.donor_group_id);
        try group_ids.requireDataGroupId(req.receiver_group_id);
        try validateMergeDocIdentityCompatibility(&snapshot, req.donor_group_id, req.receiver_group_id, req.allow_doc_identity_reassignment);

        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        try workflow.bootstrapDesiredFromCommitted(svc);
        _ = try workflow.requestMerge(svc, .{
            .transition_id = req.transition_id orelse defaultMergeTransitionId(table_name),
            .table_id = table.table_id,
            .donor_group_id = req.donor_group_id,
            .receiver_group_id = req.receiver_group_id,
            .allow_doc_identity_reassignment = req.allow_doc_identity_reassignment,
        });
        try finish(svc);
    }

    fn metadataServiceReseedReplicationSourceExactCutover(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        svc.cdc_runtime_mutex.lockUncancelable(std.Options.debug_io);
        defer svc.cdc_runtime_mutex.unlock(std.Options.debug_io);
        return try reseedReplicationSourceExactCutoverForService(service.MetadataService, svc, alloc, table_name, source_ordinal, flushMetadataServiceMutation);
    }

    fn metadataServiceInstallExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.installOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        if (!req.dry_run) try flushMetadataServiceMutation(svc);
        return installed;
    }

    fn metadataServiceUpdateExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.updateOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        if (!req.dry_run) try flushMetadataServiceMutation(svc);
        return installed;
    }

    fn metadataServiceDropExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try extension_lifecycle.dropOnService(svc, alloc, name, req);
        if (!req.dry_run) try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceEnableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.enableOnService(svc, alloc, name);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataServiceMutation(svc);
        return installed;
    }

    fn metadataServiceDisableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.disableOnService(svc, alloc, name);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataServiceMutation(svc);
        return installed;
    }

    fn metadataServiceConfigureExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.configureOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataServiceMutation(svc);
        return installed;
    }

    fn metadataServiceRestoreExtensions(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        installed: []const extension_domain.InstalledExtension,
        members: []const extension_domain.ExtensionMember,
        dependencies: []const extension_domain.ExtensionDependency,
    ) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try extension_lifecycle.restoreOnService(svc, installed, members, dependencies);
        try flushMetadataServiceMutation(svc);
    }

    fn metadataServiceRecordJsonResponseAllocation(ptr: *anyopaque, bytes: usize) void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        svc.recordJsonResponseAllocation(bytes);
    }

    fn metadataHttpServiceStatus(ptr: *anyopaque) !metadata_api.MetadataStatus {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.status();
    }

    fn metadataHttpServiceHead(ptr: *anyopaque) !metadata_api.MetadataHead {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.head();
    }

    fn metadataHttpServiceLinearizableHead(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.MetadataHead {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        return svc.head();
    }

    fn metadataHttpServiceLinearizableSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try coherentLinearizableSnapshot(service.MetadataHttpService, svc, request);
    }

    fn metadataHttpServiceRuntimeTopology(ptr: *anyopaque) !metadata_api.MetadataRuntimeTopology {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.runtimeTopology();
    }

    fn metadataHttpServicePlanningSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.planningSnapshot();
    }
    fn metadataHttpServicePeerSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.peerSnapshot();
    }
    fn metadataHttpServiceControlSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.controlSnapshot();
    }
    fn metadataHttpServiceAdminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.adminSnapshot();
    }

    fn metadataHttpServiceRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.catalogRoutingSnapshot(deadline_ns);
    }

    fn metadataHttpServiceTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.catalogTableRoutingSnapshot(table_name, deadline_ns);
    }

    fn metadataHttpServiceLinearizableRoutingSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try service.linearizableCatalogRoutingSnapshot(service.MetadataHttpService, svc, request);
    }

    fn metadataHttpServiceLinearizableTableProjection(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return linearizableTableProjection(svc, table_name, request);
    }

    fn metadataHttpServiceLinearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        return try svc.catalogTableRoutingSnapshot(table_name, request.deadline_ns);
    }

    fn metadataHttpServiceRoutingToken(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.CatalogRoutingChangeToken {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        try svc.ensureLinearizableReadWithContext(request);
        const token = try svc.catalogRoutingChangeToken();
        try request.ensureActive();
        return token;
    }

    fn metadataHttpServiceOwnerReadiness(ptr: *anyopaque, input: metadata_api.OwnerReadinessRequest, request: operation.RequestContext) !metadata_api.OwnerReadiness {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        const result = try svc.ownerReadiness(input, .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation });
        try request.ensureActive();
        return result;
    }

    fn metadataHttpServiceDecisionAdmission(ptr: *anyopaque, input: metadata_api.DecisionAdmissionRequest, request: operation.RequestContext) !metadata_api.DecisionAdmission {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        const result = try svc.decisionAdmission(input, .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation });
        try request.ensureActive();
        return result;
    }

    fn metadataHttpServiceRaftSnapshotPolicy(ptr: *anyopaque, group_id: u64, request: operation.RequestContext) !metadata_api.RaftSnapshotPolicy {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        try request.ensureActive();
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return store.raftSnapshotPolicy(svc.alloc, svc.metadata_group_id, group_id);
    }

    fn metadataHttpServicePrivacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.PrivacyPolicyBinding {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.ensureLinearizableReadWithContext(request);
        const native = try request.platformDeadline();
        return svc.privacyPolicyBinding(table_name, native.deadline_ns);
    }

    fn metadataHttpServiceFreeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        svc.freeCatalogRoutingSnapshot(snapshot);
    }

    fn metadataHttpServiceWaitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) !metadata_api.CatalogRoutingChangeResult {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.waitForCatalogRoutingChange(observed_token, deadline_ns, confirm_absence);
    }

    fn metadataHttpServiceValidatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        // Followers use Raft's built-in ReadIndex forwarding and wait until
        // the returned committed index is applied locally.
        return try svc.validatePublication(contract);
    }

    fn metadataHttpServiceValidateTablePublication(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.validateTablePublication(contract);
    }

    fn metadataHttpServiceValidateGroupRetirement(
        ptr: *anyopaque,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try svc.validateGroupRetirement(contract);
    }

    fn metadataHttpServiceFreeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        svc.freeAdminSnapshot(snapshot);
    }

    fn metadataServicePreflightTableMutationAuthority(ptr: *anyopaque) !void {
        const svc: *service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.ensureLocalTableMutationAuthority();
    }

    fn metadataHttpServicePreflightTableMutationAuthority(ptr: *anyopaque) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.ensureLocalTableMutationAuthority();
    }

    fn metadataHttpServiceRecoverTableMutationAuthority(ptr: *anyopaque, remaining_ms: u32) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var campaign_allowed = true;
        switch (try svc.resolveTableMutationRouteWithCampaign(&campaign_allowed, remaining_ms)) {
            .local => {},
            .forward => return error.NotLeader,
        }
    }

    fn metadataHttpServiceCreateTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        return metadataHttpServiceCreateTableWithContext(ptr, alloc, .{}, table_name, req);
    }

    fn metadataHttpServiceCreateTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try table_topology_mutations.create(svc, alloc, request, table_name, req);
    }

    fn metadataHttpServiceReplaceTableDefinition(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try replaceTableDefinitionOnService(svc, expected, replacement);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceReplaceTableDefinitionStamped(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const stamp = try replaceTableDefinitionOnServiceStamped(svc, expected, replacement);
        try flushMetadataHttpServiceMutation(svc);
        return stamp;
    }

    fn metadataHttpServiceRestoreTable(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        return metadataHttpServiceRestoreTableWithContext(ptr, alloc, .{}, table_name, location_uri, connection, artifact_backup_id, manifest);
    }

    fn metadataHttpServiceRestoreTableWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        request: operation.RequestContext,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try persistRestoreTableIntent(svc, alloc, request, table_name, location_uri, connection, artifact_backup_id, manifest);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceDropTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) !void {
        return metadataHttpServiceDropTableWithContext(ptr, alloc, .{}, table_name);
    }

    fn metadataHttpServiceDropTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var result = try table_topology_mutations.drop(svc, alloc, request, table_name);
        defer result.deinit(alloc);
    }

    fn metadataHttpServiceDropTableExactWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !table_topology_mutations.DropResult {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try table_topology_mutations.drop(svc, alloc, request, table_name);
    }

    fn metadataHttpServiceUpdateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
        var result = try metadataHttpServiceMutateSchema(ptr, alloc, table_name, .replace, schema_json, null);
        result.deinit(alloc);
    }

    fn metadataHttpServiceMutateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables_api.SchemaMutationResult {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        const result = try mutateSchemaOnService(svc, alloc, table_name, mode, body, expected_version);
        errdefer {
            var owned = result;
            owned.deinit(alloc);
        }
        try flushMetadataHttpServiceMutation(svc);
        return result;
    }

    fn metadataHttpServiceCreateIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try mutateIndexOnService(svc, alloc, table_name, index_name, index_json);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceDropIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try mutateIndexOnService(svc, alloc, table_name, index_name, null);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServicePutArtifactEnrichment(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try mutateArtifactEnrichmentOnService(svc, alloc, table_name, enrichment_name, enrichment_json);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceDeleteArtifactEnrichment(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try mutateArtifactEnrichmentOnService(svc, alloc, table_name, enrichment_name, null);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceUpsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeStore(alloc, record);
        try svc.registerStore(record);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceUpsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeNode(alloc, record);
        try svc.registerNode(record);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceRequestNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.requestNodeShutdown(node_id);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceCancelNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.cancelNodeShutdown(node_id);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceFinalizeNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.finalizeNodeShutdown(node_id);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceReportStoreBaseline(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, bytes: []const u8) !store_report_baseline.Progress {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.reportStoreBaseline(alloc, context, bytes);
    }
    fn metadataHttpServiceReportStoreUpdate(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, bytes: []const u8) !store_report_update.Cursor {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return svc.reportStoreUpdate(alloc, context, bytes);
    }

    fn metadataHttpServiceReportStoreStatus(ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        defer freeStoreStatusReport(alloc, report);
        try svc.reportStoreStatus(report);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceUpsertSchemaProgressBatch(ptr: *anyopaque, context: operation.RequestContext, records: []const metadata_table_manager.SchemaProgressRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.upsertSchemaProgressBatch(context, records);
    }

    fn metadataHttpServiceUpsertSchemaProgress(ptr: *anyopaque, _: std.mem.Allocator, record: metadata_table_manager.SchemaProgressRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.upsertSchemaProgress(record);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceUpsertRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, record: metadata_table_manager.RestoreProgressRecord) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.upsertRestoreProgress(record);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceRemoveRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, identity: metadata_table_manager.RestoreProgressIdentity) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.removeRestoreProgress(identity.table_id, identity.node_id, identity.group_id);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceSyncRestoreProgress(ptr: *anyopaque, _: std.mem.Allocator, sync: metadata_table_manager.RestoreProgressSync) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.syncRestoreProgress(sync);
    }

    fn metadataHttpServiceTriggerReallocate(ptr: *anyopaque) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try svc.requestReallocation(platform_clock.Clock.real().nowRealtimeMs());
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceRequestSplit(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: SplitRequest) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return requestTableSplitOnService(svc, alloc, table_name, req, flushMetadataHttpServiceMutation);
    }

    fn metadataHttpServiceRequestMerge(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: MergeRequest) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return requestTableMergeOnService(svc, alloc, table_name, req, flushMetadataHttpServiceMutation);
    }

    fn metadataHttpServiceReseedReplicationSourceExactCutover(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        return try reseedReplicationSourceExactCutoverForService(service.MetadataHttpService, svc, alloc, table_name, source_ordinal, flushMetadataHttpServiceMutation);
    }

    fn metadataHttpServiceInstallExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.installOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        if (!req.dry_run) try flushMetadataHttpServiceMutation(svc);
        return installed;
    }

    fn metadataHttpServiceUpdateExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.updateOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        if (!req.dry_run) try flushMetadataHttpServiceMutation(svc);
        return installed;
    }

    fn metadataHttpServiceDropExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try extension_lifecycle.dropOnService(svc, alloc, name, req);
        if (!req.dry_run) try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceEnableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.enableOnService(svc, alloc, name);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataHttpServiceMutation(svc);
        return installed;
    }

    fn metadataHttpServiceDisableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.disableOnService(svc, alloc, name);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataHttpServiceMutation(svc);
        return installed;
    }

    fn metadataHttpServiceConfigureExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) !extension_domain.InstalledExtension {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var installed = try extension_lifecycle.configureOnService(svc, alloc, name, req);
        errdefer installed.deinitOwned(alloc);
        try flushMetadataHttpServiceMutation(svc);
        return installed;
    }

    fn metadataHttpServiceRestoreExtensions(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        installed: []const extension_domain.InstalledExtension,
        members: []const extension_domain.ExtensionMember,
        dependencies: []const extension_domain.ExtensionDependency,
    ) !void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        try extension_lifecycle.restoreOnService(svc, installed, members, dependencies);
        try flushMetadataHttpServiceMutation(svc);
    }

    fn metadataHttpServiceRecordJsonResponseAllocation(ptr: *anyopaque, bytes: usize) void {
        const svc: *service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        svc.recordJsonResponseAllocation(bytes);
    }
};

fn routeQueryFromWire(query: metadata_api.CatalogRouteQuery) api_table_catalog.RouteQuery {
    return switch (query.selector) {
        .table => .table,
        .all_ranges => .all_ranges,
        .key => .{ .key = query.key },
        .span => .{ .span = .{ .from_key = query.from_key, .to_key = query.to_key } },
        .group => .{ .group = query.group_id },
    };
}

fn cloneRoutePlanForWireUntil(
    alloc: std.mem.Allocator,
    plan: api_table_catalog.CatalogRoutePlan,
    deadline_ns: u64,
) !metadata_api.CatalogRoutePlan {
    const wire = metadata_api.CatalogRoutePlan{
        .metadata_group_id = plan.metadata_group_id,
        .metadata_incarnation = plan.metadata_incarnation,
        .catalog_revision = plan.catalog_revision,
        .table_id = plan.table_id,
        .topology_epoch = plan.topology_epoch,
        .requires_statement_timeline = plan.requires_statement_timeline,
        .statement_timeline = plan.statement_timeline,
        .groups = plan.groups,
    };
    return wire.cloneForServing(alloc, api_table_catalog.RoutingBudget.init(deadline_ns));
}

pub const MetadataHttpServer = struct {
    /// Keep peer-supplied routing work bounded even when an older or malformed
    /// caller omits a budget. This matches the metadata client's transport
    /// timeout while still honoring any shorter ingress or forwarded budget.
    const max_routing_request_budget_ms: u64 = 5_000;

    alloc: std.mem.Allocator = std.heap.page_allocator,
    transfers: snapshot_transfer.Transfers = .{},
    native_recovery: ?@import("query_population_job.zig").Port = null,
    source: AdminSource,
    secret_publication: ?*@import("secret_store.zig").Backend = null,
    changefeed_scan: ?@import("../api/changefeed_metadata.zig").ScanPort = null,
    pg_publications: ?@import("pg_publication.zig").Port = null,
    internal_service_auth_capability: ?[]const u8 = null,
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,
    secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore = null,

    pub fn init(alloc: std.mem.Allocator, cfg: MetadataHttpServerConfig, source: AdminSource) MetadataHttpServer {
        return .{
            .alloc = alloc,
            .source = source,
            .internal_service_auth_capability = cfg.internal_service_auth_capability,
            .setting_authority_secret = cfg.setting_authority_secret,
            .setting_authority_issuer = cfg.setting_authority_issuer,
            .secret_store = cfg.secret_store,
        };
    }

    pub fn deinit(self: *MetadataHttpServer) void {
        self.transfers.deinit(self.alloc);
        self.* = undefined;
    }

    /// Registers the metadata administration contract as concrete contextual
    /// routes. Unknown paths are rejected by httpx and never enter the
    /// metadata operation layer.
    pub fn registerNodeLifecycle(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const node_shutdown_path = routes.Routes.internal_nodes_prefix ++ ":node_id" ++ routes.Routes.internal_node_shutdown_suffix;
        try server.get(node_shutdown_path, httpx.Handler.bind(self, metadataNodeShutdownStatus));
        try server.put(node_shutdown_path, httpx.Handler.bind(self, metadataRequestNodeShutdown));
        try server.delete(node_shutdown_path, httpx.Handler.bind(self, metadataCancelNodeShutdown));
        const node_path = routes.Routes.internal_nodes_prefix ++ ":node_id";
        try server.delete(node_path, httpx.Handler.bind(self, metadataFinalizeNodeShutdown));
    }

    pub fn registerReallocation(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_reallocate, httpx.Handler.bind(self, metadataTriggerReallocate));
    }

    pub fn registerRoutes(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try self.registerCatalogSnapshotTransfer(server);
        try server.post(snapshot_transfer.peer_path, httpx.Handler.bind(self, metadataPeerSnapshotPage));
        try server.post(snapshot_transfer.planning_path, httpx.Handler.bind(self, metadataPlanningSnapshotPage));
        try server.get(routes.Routes.health, httpx.Handler.bind(self, metadataHealth));
        try self.registerCatalogHeads(server);
        // POST prevents intermediary GET caches from bypassing the read-index
        // barrier that gives this endpoint its meaning.
        try self.registerStoreReadiness(server);
        try self.registerLinearizableAdminSnapshot(server);
        try self.registerProvisioningSnapshot(server);
        try self.registerRestoreStagingAuthority(server);
        try self.registerAuthoritativeRoutingReads(server);
        try self.registerCatalogCompatibilityReads(server);
        try server.post(routes.Routes.internal_graph_publication_journal_readiness, httpx.Handler.bind(self, metadataGraphPublicationJournalReadiness));
        try server.post(routes.Routes.internal_raft_snapshot_policy, httpx.Handler.bind(self, metadataRaftSnapshotPolicy));
        try self.registerSourceScopeCapture(server);
        try self.registerPgPublicationState(server);
        try self.registerChangefeedState(server);
        try server.post(routes.Routes.internal_routing_change, httpx.Handler.bind(self, metadataRoutingChange));
        try server.post(routes.Routes.internal_routing_authority, httpx.Handler.bind(self, metadataRoutingChange));
        try server.post(routes.Routes.internal_await_route, httpx.Handler.bind(self, metadataAwaitRoute));
        try self.registerRuntimeTopology(server);
        try self.registerStatus(server);
        try server.get(routes.Routes.active_transitions, httpx.Handler.bind(self, metadataActiveTransitions));
        try server.get(
            routes.Routes.table_ranges_prefix ++ ":table_id" ++ routes.Routes.table_ranges_suffix,
            httpx.Handler.bind(self, metadataTableRanges),
        );
        try server.get(
            routes.Routes.group_placement_prefix ++ ":group_id" ++ routes.Routes.group_placement_suffix,
            httpx.Handler.bind(self, metadataGroupPlacement),
        );
        try self.registerNodeLifecycle(server);
        try self.registerNodeRegistration(server);
        try self.registerStoreReporting(server);
        try server.postWithBodyLimit(@import("secret_store.zig").publication_path, @import("secret_store.zig").max_forward_bytes, httpx.Handler.bind(self, metadataSecretPublish));
        try self.registerSecretRead(server);
        try self.registerSystemCatalog(server);
        try self.registerSchemaValidation(server);
        try self.registerTableRetirement(server);
        try self.registerScopeRetirement(server);
        try self.registerCatalogPublicationChecks(server);
        try server.post(routes.Routes.internal_catalog_group_retirement_check, httpx.Handler.bind(self, metadataCatalogGroupRetirementCheck));
        try self.registerReallocation(server);
        try self.registerSchemaProgress(server);
        try server.post(routes.Routes.internal_restore_progress, httpx.Handler.bind(self, metadataUpsertRestoreProgress));
        try server.postWithBodyLimit(
            routes.Routes.internal_restore_progress_sync,
            metadata_table_manager.max_restore_progress_sync_body_bytes,
            httpx.Handler.bind(self, metadataSyncRestoreProgress),
        );
        try server.post(routes.Routes.internal_restore_progress_remove, httpx.Handler.bind(self, metadataRemoveRestoreProgress));
        try server.post(routes.Routes.internal_extension_restore, httpx.Handler.bind(self, metadataRestoreExtensions));
        const extension_path = routes.Routes.internal_extensions_prefix ++ ":extension_name";
        try server.post(extension_path, httpx.Handler.bind(self, metadataInstallExtension));
        try server.post(extension_path ++ routes.Routes.internal_extension_update_suffix, httpx.Handler.bind(self, metadataUpdateExtension));
        try server.post(extension_path ++ routes.Routes.internal_extension_drop_suffix, httpx.Handler.bind(self, metadataDropExtension));
        try server.post(extension_path ++ routes.Routes.internal_extension_enable_suffix, httpx.Handler.bind(self, metadataEnableExtension));
        try server.post(extension_path ++ routes.Routes.internal_extension_disable_suffix, httpx.Handler.bind(self, metadataDisableExtension));
        try server.put(extension_path ++ routes.Routes.internal_extension_config_suffix, httpx.Handler.bind(self, metadataConfigureExtension));

        const table_path = routes.Routes.internal_tables_prefix ++ ":table_name";
        try self.registerTableLifecycleMutations(server);
        try self.registerTableDefinitionMutations(server);
        try server.post(table_path ++ routes.Routes.internal_table_restore_suffix, httpx.Handler.bind(self, metadataRestoreTable));
        try self.registerTableTopologyMutations(server);
    }

    pub fn registerTableTopologyMutations(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const path = routes.Routes.internal_tables_prefix ++ ":table_name";
        try server.post(path ++ routes.Routes.internal_split_suffix, httpx.Handler.bind(self, metadataRequestTableSplit));
        try server.post(path ++ routes.Routes.internal_merge_suffix, httpx.Handler.bind(self, metadataRequestTableMerge));
    }

    pub fn registerSourceScopeCapture(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const scopes = @import("../api/source_scope_metadata.zig");
        try server.postWithBodyLimit(scopes.path, scopes.wire.max_request_bytes, httpx.Handler.bind(self, metadataSourceScopeCapture));
    }

    fn metadataSecretPublish(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const backend = self.secret_publication orelse return ctx.status(503).text("secret source unavailable");
        const body = (try ctx.body()) orelse return ctx.status(400).text("invalid request");
        backend.acceptForwarded(ctx.allocator, body) catch |err| switch (err) {
            error.Unauthorized => return ctx.status(403).text("forbidden"),
            error.InvalidArgument, error.CorruptInput => return ctx.status(400).text("invalid request"),
            else => return ctx.status(503).text("secret source unavailable"),
        };
        return ctx.status(204).text("");
    }

    pub fn registerSecretRead(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(@import("../common/secret_delivery.zig").path, @import("../common/secret_delivery.zig").max_request_bytes, httpx.Handler.bind(self, metadataSecretRead));
    }

    fn metadataSecretRead(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const store = self.secret_store orelse return ctx.status(503).text("secret source unavailable");
        const grant = ctx.header("X-Antfly-Secret-Grant") orelse return ctx.status(403).text("forbidden");
        const body = (try ctx.body()) orelse return ctx.status(400).text("invalid request");
        const encrypted = @import("../common/secret_delivery.zig").serve(ctx.allocator, store, grant, body) catch |err| switch (err) {
            error.Unauthorized => return ctx.status(403).text("forbidden"),
            error.InvalidArgument => return ctx.status(400).text("invalid request"),
            else => return ctx.status(503).text("secret source unavailable"),
        };
        defer ctx.allocator.free(encrypted);
        try ctx.setHeader("Cache-Control", "no-store");
        try ctx.setHeader("Content-Type", "application/octet-stream");
        _ = ctx.response.body(encrypted);
        return ctx.response.build();
    }

    fn metadataSystemCatalog(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSystemCatalogImpl(ctx, .json);
    }

    fn metadataSchemaValidation(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSystemCatalogImpl(ctx, .schema);
    }

    fn metadataTableRetirement(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSystemCatalogImpl(ctx, .retirement);
    }

    fn metadataScopeRetirement(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSystemCatalogImpl(ctx, .scope);
    }

    pub fn registerQueryPopulationJob(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(routes.Routes.internal_query_population_job, @import("query_population_job.zig").max_command_bytes, httpx.Handler.bind(self, metadataQueryPopulationJob));
    }

    fn metadataQueryPopulationJob(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSystemCatalogImpl(ctx, .population);
    }

    fn metadataSystemCatalogImpl(self: *MetadataHttpServer, ctx: *httpx.Context, transport: enum { json, schema, retirement, scope, population }) !httpx.Response {
        const raw_population = transport == .population;
        const raw_scope = transport == .scope;
        const raw_schema = transport == .schema;
        const raw_retirement = transport == .retirement;
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
        const body = (try ctx.body()) orelse return ctx.status(400).text("missing body");
        const Call = @import("../system_catalog/server_call.zig").Call;
        const ledger = @import("schema_validation/ledger.zig");
        const maximum: usize = if (raw_population) @import("query_population_job.zig").max_command_bytes else if (raw_scope) @import("retirement/scope/wire.zig").max_command_bytes else if (raw_retirement) @import("retirement/table/ledger.zig").max_command_bytes else if (raw_schema) (if (ledger.requiresAdmissionAuthority(body)) ledger.max_command_bytes else ledger.max_control_command_bytes) else system_catalog.max_command_bytes;
        if (body.len > maximum) return ctx.status(413).text("catalog request too large");
        var parsed: ?std.json.Parsed(Call) = null;
        defer if (parsed) |*value| value.deinit();
        var scope: ?std.json.Parsed(@import("retirement/scope/wire.zig").Request) = null;
        defer if (scope) |*value| value.deinit();
        var population: ?std.json.Parsed(@import("query_population_job.zig").Request) = null;
        defer if (population) |*value| value.deinit();
        const input: Call = if (raw_population) blk: {
            if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("population admission requires raw transport");
            population = std.json.parseFromSlice(@import("query_population_job.zig").Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid population job control");
            if (!population.?.value.isMutation()) return ctx.status(415).text("population observations require catalog read transport");
            break :blk .{ .query_population_job = population.?.value };
        } else if (raw_scope) blk: {
            if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("lifecycle submission requires raw transport");
            scope = std.json.parseFromSlice(@import("retirement/scope/wire.zig").Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid scope retirement");
            break :blk .{ .scope_retirement_submit = scope.?.value };
        } else if (raw_retirement) blk: {
            if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("lifecycle submission requires raw transport");
            break :blk .{ .table_retirement_submit = body };
        } else if (raw_schema) blk: {
            if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream"))
                return ctx.status(415).text("schema validation requires binary transport");
            break :blk .{ .schema_validation_submit = body };
        } else blk: {
            parsed = std.json.parseFromSlice(Call, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid catalog request");
            if ((parsed.?.value == .query_population_job and parsed.?.value.query_population_job.isMutation()) or parsed.?.value == .schema_validation_submit or parsed.?.value == .table_retirement_submit or parsed.?.value == .scope_retirement_submit)
                return ctx.status(415).text("schema validation requires binary transport");
            break :blk parsed.?.value;
        };
        // Ticket pages name a physical store. The shared service/read grant
        // authenticates a node, not that store, so admitting this call would
        // let one node enumerate another store's retirement work. Keep the
        // transport closed until store-bound principal verification exists.
        if (input == .fk_initial_retirement_page)
            return ctx.status(501).text("store-bound initial FK retirement reads are not active");
        // This transport authenticates the calling service, not a setting
        // administrator. Never infer an admin grant from request JSON.
        const authority = @import("../system_catalog/setting_authority.zig");
        const admin_grant = input.requiresAdministrativeGrant();
        const fk_publication_read = input == .sql_completion_ready or input == .sql_completion_reference or input == .fk_publication_completion or input == .fk_generation_publication_status or input == .fk_generation_publication_work or input == .fk_generation_publication_decision or input == .fk_generation_publication_source_decision or input == .fk_initial_create_prepare or input == .fk_initial_child_decision or input == .fk_initial_create_status or input == .fk_generation_table_locked or input == .fk_initial_create_work or input == .fk_initial_parent_decision;
        // The status stamp contains no principal or policy body, but it still
        // requires a real service token. In migration mode the host accepts
        // tokenless legacy internal calls; this operation must not use that
        // exception. A supplied token is verified by the host middleware even
        // during migration.
        const cursor_read = input == .resolve_many and input.resolve_many.cursor_bindings.len != 0;
        if ((input == .native_primary_preparation_cut or input == .native_primary_writer_cut or input == .native_primary_writer_resume_cut or input == .native_primary_canceled_restore_mount) and ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("native primary preparation requires an authenticated service");
        if ((input == .native_primary_point_route or input == .native_primary_backup_route or input == .native_primary_backup_plan or input == .native_primary_retirement_route or input == .native_primary_canceled_restore_range or input == .advance_native_canceled_restore_range or input == .confirm_native_canceled_restore_drained_voter or input == .native_primary_drain_scope or input == .native_primary_reclaim_cut or input == .native_primary_canceled_restore_reclaim_cut or input == .verify_native_primary_retirement_support or input == .published_table_listing) and
            ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("native primary metadata requires an authenticated service");
        if ((input == .managed_table_file or input == .managed_file_work_page or
            input == .managed_file_provision_ticket or input == .managed_raft_bootstrap_ticket or input == .managed_cohort_attestation_scope or input == .managed_file_offer_assignment) and
            ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("managed table file enrollment requires an authenticated service");
        if (input == .quepaxa_replica_admission and ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("replica admission requires an authenticated service");
        if ((input == .policy_publication_status or cursor_read) and
            ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("policy publication status requires an authenticated service");
        if (admin_grant or input.requiresSettingAuthorityReadGrant()) {
            if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null) return ctx.status(403).text("setting authority requires an authenticated service");
            authority.verify(
                self.setting_authority_secret orelse return ctx.status(403).text("setting authority unavailable"),
                self.setting_authority_issuer orelse return ctx.status(403).text("setting authority unavailable"),
                if (admin_grant) .admin else .read,
                body,
                @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)),
                ctx.header(authority.header_name) orelse return ctx.status(403).text("setting authority grant required"),
            ) catch return ctx.status(403).text("invalid setting authority grant");
        }
        const forwarding = (raft_mutation_forwarding.parseValues(
            ctx.header(routes.Routes.raft_mutation_remaining_ms_header),
            ctx.header(routes.Routes.raft_mutation_forwards_remaining_header),
            ctx.header(routes.Routes.raft_mutation_campaign_allowed_header),
            .{ .max_remaining_ms = raft_mutation_forwarding.max_remaining_ms, .max_forwards = raft_mutation_forwarding.max_forwards },
        ) catch return ctx.status(400).text("invalid forwarding context")) orelse return ctx.status(400).text("missing forwarding context");
        var context = systemCatalogRequestContext(ctx, forwarding.remaining_ms);
        context.setting_admin = admin_grant;
        if (input == .native_memory_create or input == .native_memory_drop) context.native_service = .memory;
        context.row_policy_install_authority = cursor_read or input == .policy_install_snapshot or input == .policy_publication_status or input == .policy_publication_work or input == .policy_publication_mutate or input == .policy_publication_begin or
            (admin_grant and input == .policy_definition_mutate and input.policy_definition_mutate.enable_on_put);
        context.fk_generation_publication_authority = fk_publication_read or input == .sql_completion_reference_mutate or input == .fk_generation_publication_begin or input == .fk_generation_publication_mutate or input == .fk_initial_create_begin or input == .fk_initial_create_mutate;
        context.index_publication_authority = input.isRelationalIndexOwnerCall();
        context.schema_validation_authority = input.isSchemaValidationCall();
        const callback = self.source.vtable.system_catalog orelse return ctx.status(426).text("catalog upgrade required");
        // Existing data servers read the catalog identity headers on resolver
        // mutations. Keep those headers during rolling data-server upgrades.
        const identity_reader = if (!input.isMutation() or input == .resolver_authority_mutate)
            self.source.vtable.catalog_identity orelse return ctx.status(426).text("catalog identity upgrade required")
        else
            null;
        const read_identity = if (identity_reader) |read| read(self.source.ptr) catch |err|
            return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err)) else null;
        // An exact catalog receipt is read behind the backend's linearizable
        // read barrier. A follower can serve it without proposal authority.
        if (input != .sql_catalog_outcome)
            self.source.preflightTableMutationAuthority() catch |err| return metadataMutationError(ctx, err);
        var submitted = false;
        context.sql_completion_submission = &submitted;
        var compare_rejected = false;
        if (input == .resolver_authority_mutate) context.catalog_compare_rejected = &compare_rejected;
        var scope_supersession_ready = false;
        if (input == .sql_prepared_read) context.sql_scope_supersession_ready = &scope_supersession_ready;
        // Default to unknown before invoking an owner. Any later allocation
        // failure must not preserve a stale not-proposed response header.
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
        if (input.isMutation() and !input.tracksSQLSubmission()) context.markSQLSubmission();
        // A QuePaxa restore worker has its own fenced ownership generation.
        // Use the same authenticated ingress and outcome tracking as Raft.
        const response = (if (raw_population and self.native_recovery != null)
            self.native_recovery.?.execute(self.native_recovery.?.ptr, ctx.allocator, context, input.query_population_job)
        else
            callback(self.source.ptr, ctx.allocator, context, input)) catch |err| {
            if (err == error.MetadataMutationNotApplied) return metadataMutationError(ctx, err);
            if (compare_rejected and (err == error.CatalogGenerationChanged or err == error.ResolverCurationConflict)) {
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_applied);
                return ctx.status(409).text(@errorName(err));
            }
            if (!submitted) {
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
                // A stale snapshot is a routing failure only while the
                // owner can prove this request never reached proposal.
                if (metadata_authority.isRetryableError(err)) return ctx.status(503).text(@errorName(err));
            } else if (input == .mutate) {
                std.log.warn("catalog mutation failed after possible submission kind={s} action={s} err={s}", .{ @tagName(input.mutate.mutation.kind), @tagName(input.mutate.mutation.action), @errorName(err) });
            }
            return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
        };
        defer ctx.allocator.free(response);
        if (read_identity) |before| {
            const after = identity_reader.?(self.source.ptr) catch |err|
                return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
            if (!std.meta.eql(before, after))
                return ctx.status(503).text("metadata identity changed during catalog read");
            const incarnation = after.metadata_incarnation;
            // Header insertion owns its copy; avoid leaking temporary values
            // when the HTTP context uses a general-purpose allocator.
            var group_buf: [20]u8 = undefined;
            try ctx.setHeader("x-antfly-catalog-metadata-group", try std.fmt.bufPrint(&group_buf, "{d}", .{after.metadata_group_id}));
            try ctx.setHeader("x-antfly-catalog-metadata-incarnation", &incarnation);
            // Only acknowledge a completed, identity-stable read. A QuePaxa
            // owner has checked the complete live membership at this cut.
            if (input.requiresSqlSnapshotCapability()) try ctx.setHeader(@import("http_client.zig").MetadataHttpClient.sql_snapshot_header, if (self.source.quorum_ranked_sql) "2" else "1");
            if (scope_supersession_ready) try ctx.setHeader(@import("http_client.zig").MetadataHttpClient.sql_scope_supersession_header, "1");
        }
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_committed);
        try ctx.setHeader("content-type", input.responseContentType());
        if (input.isSchemaValidationCall() or input == .transaction_session_read) try ctx.setHeader("cache-control", "no-store");
        _ = ctx.response.body(response);
        return ctx.response.build();
    }

    fn requestContext(ctx: *httpx.Context) operation.RequestContext {
        return .{
            .cancellation = if (ctx.cancellation != null or ctx.cancellation_probe != null) .{
                .ptr = ctx,
                .is_cancelled_fn = struct {
                    fn call(raw: *const anyopaque) bool {
                        const context: *const httpx.Context = @ptrCast(@alignCast(raw));
                        return context.isCancellationRequested();
                    }
                }.call,
            } else .none,
            .request_id = ctx.header("x-request-id") orelse "",
            .deadline_ns = ctx.application_deadline_ns,
        };
    }

    fn systemCatalogRequestContext(ctx: *httpx.Context, remaining_ms: u32) operation.RequestContext {
        var context = requestContext(ctx);
        context.deadline_io = if (ctx.application_deadline_io) |io| @import("antfly_runtime_abi").io_abi.Borrow.init(&io) else null;
        const clock = api_table_catalog.RoutingBudget.initIo(null, ctx.io);
        const forwarded_deadline = clock.nowNs() +| @as(u64, remaining_ms) * std.time.ns_per_ms;
        const admitted = clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        context.deadline_ns = @min(forwarded_deadline, admitted orelse forwarded_deadline);
        context.deadline_io = clock.io;
        return context;
    }

    fn readOperations(self: *MetadataHttpServer) admin_read_operations.Operations {
        return .{ .source = .{
            .ptr = self,
            .vtable = &.{
                .head = readHead,
                .linearizable_head = readLinearizableHead,
                .linearizable_snapshot = readLinearizableSnapshot,
                .status = readStatus,
                .admin_snapshot = readSnapshot,
                .free_admin_snapshot = freeReadSnapshot,
            },
        } };
    }

    fn readHead(ptr: *anyopaque) !metadata_api.MetadataHead {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.head();
    }

    fn readLinearizableHead(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.MetadataHead {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.linearizableHead(request);
    }

    fn readLinearizableSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.AdminSnapshot {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.linearizableSnapshot(request);
    }

    fn readStatus(ptr: *anyopaque) !metadata_api.MetadataStatus {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.status();
    }

    fn readSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.adminSnapshot();
    }

    fn freeReadSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        self.source.freeAdminSnapshot(snapshot);
    }

    fn trackedJson(self: *MetadataHttpServer, ctx: *httpx.Context, value: anytype) !httpx.Response {
        const response = try ctx.json(value);
        self.source.recordJsonResponseAllocation(if (response.body) |body| body.len else 0);
        return response;
    }

    const BudgetedRoutingSnapshotJson = struct {
        const Failure = enum { canceled, timed_out };

        snapshot: metadata_api.CatalogRoutingSnapshot,
        ctx: *const httpx.Context,
        failure: *?Failure,

        fn checkpoint(self: @This()) error{WriteFailed}!void {
            if (self.ctx.isCancellationRequested()) {
                self.failure.* = .canceled;
                return error.WriteFailed;
            }
            if (self.ctx.application_deadline_ns) |deadline_ns| {
                if (platform_time.monotonicNs() >= deadline_ns) {
                    self.failure.* = .timed_out;
                    return error.WriteFailed;
                }
            }
        }

        fn checkpointIndex(self: @This(), index: usize) error{WriteFailed}!void {
            if (index % 64 == 0) try self.checkpoint();
        }

        /// Keep materialized JSON responses interruptible without changing the
        /// public wire schema. A checkpoint per fixed-size batch avoids a
        /// clock read for every catalog record.
        pub fn jsonStringify(self: @This(), jw: anytype) !void {
            comptime {
                const expected_fields = [_][]const u8{
                    "metadata_group_id",
                    "metadata_incarnation",
                    "catalog_revision",
                    "change_token",
                    "tables",
                    "ranges",
                };
                const actual_fields = @typeInfo(metadata_api.CatalogRoutingSnapshot).@"struct".field_names;
                if (actual_fields.len != expected_fields.len) {
                    @compileError("update budgeted routing snapshot serialization for the new wire field");
                }
                for (expected_fields, actual_fields) |expected, actual| {
                    if (!std.mem.eql(u8, expected, actual)) {
                        @compileError("budgeted routing snapshot serialization is out of sync with the wire type");
                    }
                }
            }
            try self.checkpoint();
            try jw.beginObject();
            try jw.objectField("metadata_group_id");
            try jw.write(self.snapshot.metadata_group_id);
            try jw.objectField("metadata_incarnation");
            try jw.write(self.snapshot.metadata_incarnation);
            try jw.objectField("catalog_revision");
            try jw.write(self.snapshot.catalog_revision);
            try jw.objectField("change_token");
            try jw.write(self.snapshot.change_token);
            try jw.objectField("tables");
            try jw.beginArray();
            for (self.snapshot.tables, 0..) |table, index| {
                try self.checkpointIndex(index);
                try jw.write(table);
            }
            try jw.endArray();
            try jw.objectField("ranges");
            try jw.beginArray();
            for (self.snapshot.ranges, 0..) |range, index| {
                try self.checkpointIndex(index);
                try jw.write(range);
            }
            try jw.endArray();
            try jw.endObject();
            try self.checkpoint();
        }
    };

    fn trackedRoutingSnapshotJsonUntil(
        self: *MetadataHttpServer,
        ctx: *httpx.Context,
        snapshot: metadata_api.CatalogRoutingSnapshot,
    ) !httpx.Response {
        var failure: ?BudgetedRoutingSnapshotJson.Failure = null;
        var response = ctx.json(BudgetedRoutingSnapshotJson{
            .snapshot = snapshot,
            .ctx = ctx,
            .failure = &failure,
        }) catch |err| {
            if (failure) |cause| return metadataReadError(ctx, switch (cause) {
                .canceled => error.Canceled,
                .timed_out => error.CatalogRoutingSnapshotTimeout,
            });
            return err;
        };
        if (ctx.isCancellationRequested()) {
            response.deinit();
            return metadataReadError(ctx, error.Canceled);
        }
        if (ctx.application_deadline_ns) |deadline_ns| {
            if (platform_time.monotonicNs() >= deadline_ns) {
                response.deinit();
                return metadataReadError(ctx, error.CatalogRoutingSnapshotTimeout);
            }
        }
        self.source.recordJsonResponseAllocation(if (response.body) |body| body.len else 0);
        return response;
    }

    /// Do not publish a successful or authoritative-negative route result if
    /// response encoding consumed the remainder of the caller's budget.
    fn trackedCatalogRouteResultUntil(
        self: *MetadataHttpServer,
        ctx: *httpx.Context,
        value: metadata_api.CatalogRouteResolveResult,
        deadline_ns: u64,
    ) !httpx.Response {
        var response = try ctx.json(value);
        if (value.disposition == .timed_out or platform_time.monotonicNs() < deadline_ns) {
            self.source.recordJsonResponseAllocation(if (response.body) |body| body.len else 0);
            return response;
        }
        response.deinit();
        return try self.trackedJson(ctx, metadata_api.CatalogRouteResolveResult{
            .disposition = .timed_out,
            .token = value.token,
        });
    }

    fn executeTypedHandlerForTest(
        self: *MetadataHttpServer,
        method: httpx.Method,
        uri: []const u8,
        params: []const httpx.RouteParam,
        comptime handler: anytype,
    ) !httpx.Response {
        var request = try httpx.Request.init(std.testing.allocator, method, uri);
        defer request.deinit();
        var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
        defer ctx.deinit();
        ctx.params = params;
        return handler(self, &ctx);
    }

    fn executeTypedHandlerWithBodyForTest(
        self: *MetadataHttpServer,
        method: httpx.Method,
        uri: []const u8,
        params: []const httpx.RouteParam,
        body: []const u8,
        comptime handler: anytype,
    ) !httpx.Response {
        var request = try httpx.Request.init(std.testing.allocator, method, uri);
        defer request.deinit();
        try request.setBody(body);
        var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
        defer ctx.deinit();
        ctx.params = params;
        return handler(self, &ctx);
    }

    fn metadataReadError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
        if (metadata_authority.isRetryableError(err)) {
            try ctx.setHeader("Retry-After", "1");
            try ctx.setHeader(http_common.metadata_not_leader_header, http_common.metadata_not_leader_value);
            return ctx.status(503).text("metadata authority unavailable");
        }
        return switch (err) {
            error.InvalidArgument => ctx.status(400).text("invalid path parameter"),
            error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
            error.Canceled => ctx.status(408).text("request canceled"),
            error.CatalogPublicationProofPending => ctx.status(503).text(@errorName(err)),
            error.DeadlineExceeded,
            error.CatalogRoutingSnapshotTimeout,
            => ctx.status(504).text("request deadline exceeded"),
            else => err,
        };
    }

    fn metadataHealth(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        self.readOperations().health(requestContext(ctx)) catch |err| return metadataReadError(ctx, err);
        return ctx.text("ok");
    }

    fn metadataHead(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const result = self.readOperations().head(requestContext(ctx)) catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataCapabilities(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.trackedJson(ctx, metadata_api.MetadataCapabilities{});
    }

    fn metadataLinearizableHead(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const request = requestContext(ctx);
        const result = self.readOperations().linearizableHead(request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataStoreRootReadiness(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        // Existing internal-service middleware authenticates the capability;
        // reject a request without the claim even if that middleware is
        // accidentally omitted in a test or future host configuration.
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("authenticated service required");
        const request = requestContext(ctx);
        const result = self.source.ensureStoreRootReadiness(request) catch |err| return metadataMutationError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataStoreRootSigningReadiness(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("authenticated service required");
        const request = requestContext(ctx);
        const result = self.source.ensureStoreRootSigningReadiness(request) catch |err| return metadataMutationError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataGraphPublicationJournalReadiness(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("authenticated service required");
        const request = requestContext(ctx);
        const result = self.source.ensureGraphPublicationJournalReadiness(request) catch |err| return metadataMutationError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataSchemaReaderReadiness(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("authenticated service required");
        const request = requestContext(ctx);
        const result = self.source.ensureSchemaReaderReadiness(request) catch |err| return metadataMutationError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataLinearizableSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const operations = self.readOperations();
        const request = requestContext(ctx);
        var result = operations.linearizableSnapshot(request) catch |err| return metadataReadError(ctx, err);
        defer operations.freeSnapshot(&result);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn metadataProvisioningSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const callback = self.source.vtable.provisioning_snapshot orelse return ctx.status(501).text("unsupported");
        const body = (try ctx.body()) orelse return ctx.status(400).text("missing provisioning owner");
        if (body.len > 256) return ctx.status(400).text("invalid provisioning owner");
        var parsed = std.json.parseFromSlice(@import("restore_staging.zig").ProvisioningRequest, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid provisioning owner");
        defer parsed.deinit();
        if (parsed.value.node_id == 0) return ctx.status(400).text("invalid provisioning owner");
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        var result = callback(self.source.ptr, ctx.allocator, requestContext(ctx), parsed.value.node_id) catch |err| return metadataReadError(ctx, err);
        defer result.catalog.deinit(ctx.allocator);
        return self.trackedJson(ctx, result);
    }

    fn metadataRestoreStagingAuthority(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const callback = self.source.vtable.restore_staging_authority orelse return ctx.status(501).text("unsupported");
        const body = (try ctx.body()) orelse return ctx.status(400).text("missing staging owner");
        if (body.len == 0 or body.len > 2048) return ctx.status(400).text("invalid staging owner");
        var parsed = std.json.parseFromSlice(@import("restore_staging.zig").AuthorityRequest, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid staging owner");
        defer parsed.deinit();
        parsed.value.validate() catch return ctx.status(400).text("invalid staging owner");
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        var result = callback(self.source.ptr, ctx.allocator, requestContext(ctx), parsed.value) catch |err| switch (err) {
            error.RestoreStagingScopeChanged => return ctx.status(403).text("restore staging scope changed"),
            else => return metadataReadError(ctx, err),
        };
        defer result.deinit(ctx.allocator);
        return self.trackedJson(ctx, result);
    }

    fn routingTimeoutMs(ctx: *const httpx.Context) !u64 {
        const raw = ctx.header(routes.routing_remaining_ms_header) orelse return max_routing_request_budget_ms;
        const remaining_ms = std.fmt.parseUnsigned(u64, raw, 10) catch return error.InvalidArgument;
        if (remaining_ms == 0) return error.CatalogRoutingSnapshotTimeout;
        return @min(remaining_ms, max_routing_request_budget_ms);
    }

    fn applyRoutingBudget(ctx: *httpx.Context) !void {
        const now_ns = platform_time.monotonicNs();
        const routed_deadline = now_ns +| (try routingTimeoutMs(ctx)) * std.time.ns_per_ms;
        const deadline_ns = @min(routed_deadline, @import("../request_deadline.zig").platformDeadline(ctx) orelse routed_deadline);
        if (platform_time.monotonicNs() >= deadline_ns) return error.CatalogRoutingSnapshotTimeout;
        ctx.application_deadline_ns = deadline_ns;
        ctx.application_deadline_io = null;
    }

    fn privacyPolicyRequestContext(ctx: *httpx.Context) !operation.RequestContext {
        @import("../request_deadline.zig").tighten(ctx, try routingTimeoutMs(ctx));
        var request = requestContext(ctx);
        request.deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&ctx.io);
        try request.ensureActive();
        return request;
    }

    fn metadataLinearizableRoutingSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        var result = self.source.linearizableRoutingSnapshot(request) catch |err| return metadataReadError(ctx, err);
        defer self.source.freeRoutingSnapshot(&result);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedRoutingSnapshotJsonUntil(ctx, result);
    }

    pub fn registerCatalogPublicationChecks(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_catalog_publication_check, httpx.Handler.bind(self, metadataCatalogPublicationCheck));
        try server.post(routes.Routes.internal_catalog_table_publication_check, httpx.Handler.bind(self, metadataCatalogTablePublicationCheck));
    }

    pub fn registerCatalogHeads(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.get(routes.Routes.head, httpx.Handler.bind(self, metadataHead));
        try server.post(routes.Routes.internal_linearizable_head, httpx.Handler.bind(self, metadataLinearizableHead));
    }

    pub fn registerStatus(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.get(routes.Routes.status, httpx.Handler.bind(self, metadataStatus));
    }

    pub fn registerSchemaProgress(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(routes.Routes.internal_schema_progress_batch, 16384, httpx.Handler.bind(self, metadataUpsertSchemaProgressBatch));
        try server.post(routes.Routes.internal_schema_progress, httpx.Handler.bind(self, metadataUpsertSchemaProgress));
    }

    pub fn registerRuntimeTopology(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.get(routes.Routes.runtime_topology, httpx.Handler.bind(self, metadataRuntimeTopology));
    }

    pub fn registerSystemCatalog(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post("/internal/v1/system-catalog", httpx.Handler.bind(self, metadataSystemCatalog));
        // Population plans use the same catalog authority with a larger body
        // budget than the ordinary catalog envelope.
        try self.registerQueryPopulationJob(server);
    }

    pub fn registerSchemaValidation(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(routes.Routes.internal_schema_validation, @import("schema_validation/ledger.zig").max_command_bytes, httpx.Handler.bind(self, metadataSchemaValidation));
    }

    pub fn registerTableRetirement(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(routes.Routes.internal_table_retirement, @import("retirement/table/ledger.zig").max_command_bytes, httpx.Handler.bind(self, metadataTableRetirement));
    }

    pub fn registerScopeRetirement(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(routes.Routes.internal_scope_retirement, @import("retirement/scope/wire.zig").max_command_bytes, httpx.Handler.bind(self, metadataScopeRetirement));
    }

    pub fn registerStoreReporting(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const node_path = routes.Routes.internal_nodes_prefix ++ ":node_id";
        try server.post(node_path ++ routes.Routes.internal_node_status_suffix, httpx.Handler.bind(self, metadataReportNodeStatus));
        try server.post(node_path ++ routes.Routes.internal_node_status_suffix ++ "/heartbeat", httpx.Handler.bind(self, metadataReportNodeHeartbeat));
        try server.post(node_path ++ routes.Routes.internal_node_status_suffix ++ "/baseline", httpx.Handler.bind(self, metadataReportNodeBaseline));
        try server.post(node_path ++ routes.Routes.internal_node_status_suffix ++ "/update", httpx.Handler.bind(self, metadataReportNodeUpdate));
    }

    pub fn registerStoreReadiness(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_store_root_readiness, httpx.Handler.bind(self, metadataStoreRootReadiness));
        try server.post(routes.Routes.internal_store_root_signing_readiness, httpx.Handler.bind(self, metadataStoreRootSigningReadiness));
        try server.post(routes.Routes.internal_schema_reader_readiness, httpx.Handler.bind(self, metadataSchemaReaderReadiness));
    }

    pub fn registerNodeRegistration(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_nodes, httpx.Handler.bind(self, metadataRegisterNode));
    }

    pub fn registerNodeRegistrationBackend(server: *httpx.Server, backend: *node_operations.RegistrationBackend) !void {
        try server.post(routes.Routes.internal_nodes, httpx.Handler.bind(backend, metadataRegisterNodeWithBackend));
    }

    pub fn registerCatalogSnapshotTransfer(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(snapshot_transfer.path, httpx.Handler.bind(self, metadataSnapshotPage));
    }

    pub fn registerProvisioningSnapshot(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_provisioning_snapshot, httpx.Handler.bind(self, metadataProvisioningSnapshot));
    }

    pub fn registerRestoreStagingAuthority(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_restore_staging_authority, httpx.Handler.bind(self, metadataRestoreStagingAuthority));
    }

    pub fn registerLinearizableAdminSnapshot(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_linearizable_snapshot, httpx.Handler.bind(self, metadataLinearizableSnapshot));
    }

    pub fn registerCatalogCompatibilityReads(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.get(routes.Routes.capabilities, httpx.Handler.bind(self, metadataCapabilities));
        try server.get(routes.Routes.routing_snapshot, httpx.Handler.bind(self, metadataRoutingSnapshot));
        try server.post(routes.Routes.internal_table_routing_snapshot, httpx.Handler.bind(self, metadataTableRoutingSnapshot));
        try server.post(routes.Routes.internal_privacy_policy_binding, httpx.Handler.bind(self, metadataPrivacyPolicyBinding));
        try server.get(routes.Routes.admin_snapshot, httpx.Handler.bind(self, metadataSnapshot));
    }

    pub fn registerAuthoritativeRoutingReads(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.post(routes.Routes.internal_linearizable_routing_snapshot, httpx.Handler.bind(self, metadataLinearizableRoutingSnapshot));
        try server.post(routes.Routes.internal_linearizable_table_routing_snapshot, httpx.Handler.bind(self, metadataLinearizableTableRoutingSnapshot));
        try server.post(routes.Routes.internal_routing_token, httpx.Handler.bind(self, metadataRoutingToken));
        try server.post(routes.Routes.internal_statement_preparation, httpx.Handler.bind(self, metadataStatementPreparation));
        try server.post(routes.Routes.internal_owner_readiness, httpx.Handler.bind(self, metadataOwnerReadiness));
        try server.post(routes.Routes.internal_decision_admission, httpx.Handler.bind(self, metadataDecisionAdmission));
        try server.post(routes.Routes.internal_transaction_admission, httpx.Handler.bind(self, metadataDecisionAdmission));
    }

    fn parseTableRoutingSnapshotRequest(ctx: *httpx.Context) !std.json.Parsed(metadata_api.CatalogTableRoutingSnapshotRequest) {
        const body = (try ctx.body()) orelse "";
        const parsed = std.json.parseFromSlice(metadata_api.CatalogTableRoutingSnapshotRequest, ctx.allocator, body, .{
            .allocate = .alloc_always,
        }) catch return error.InvalidArgument;
        errdefer parsed.deinit();
        if (parsed.value.table_name.len == 0) return error.InvalidArgument;
        return parsed;
    }

    fn metadataTableRoutingSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        var parsed = parseTableRoutingSnapshotRequest(ctx) catch return ctx.status(400).text("invalid table routing snapshot request");
        defer parsed.deinit();
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        var result = self.source.tableRoutingSnapshot(parsed.value.table_name, request.deadline_ns) catch |err| return metadataReadError(ctx, err);
        defer self.source.freeRoutingSnapshot(&result);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedRoutingSnapshotJsonUntil(ctx, result);
    }

    fn metadataRoutingToken(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        const capture = self.source.vtable.linearizable_routing_token orelse return ctx.status(404).text("routing token unsupported");
        const token = capture(self.source.ptr, request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(token);
    }

    fn metadataStatementPreparation(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        // Host middleware validates the service signature. Never accept its
        // unsigned migration allowance for an installation authority read.
        const token = ctx.header(@import("../api/internal_service_auth.zig").header_name) orelse return ctx.status(403).text("authenticated service required");
        if (token.len == 0 or self.internal_service_auth_capability == null) return ctx.status(403).text("authenticated service required");
        if (ctx.header(routes.routing_remaining_ms_header) == null or ctx.application_deadline_invalid)
            return ctx.status(400).text("shared budget required");
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        if (body.len == 0 or body.len > 8192) return ctx.status(400).text("invalid preparation request");
        var parsed = std.json.parseFromSlice(routes.StatementPreparationRequest, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid preparation request");
        defer parsed.deinit();
        parsed.value.validate() catch return ctx.status(400).text("invalid preparation request");
        var scratch = std.heap.ArenaAllocator.init(ctx.allocator);
        defer scratch.deinit();
        const request = requestContext(ctx);
        if (parsed.value.barrier_round != null) {
            const lookup = self.source.vtable.statement_barrier orelse return ctx.status(503).text("split barrier unavailable");
            const reply = lookup(self.source.ptr, scratch.allocator(), request, parsed.value) catch |err| switch (err) {
                error.InvalidTableTransitionFence, error.InvalidTimelineOwner => return ctx.status(409).text("split barrier changed"),
                else => return metadataReadError(ctx, err),
            };
            try ctx.setHeader("Cache-Control", "no-store");
            request.ensureActive() catch |err| return metadataReadError(ctx, err);
            return ctx.json(reply);
        }
        if (parsed.value.source_step != null) {
            const lookup = self.source.vtable.statement_source orelse return ctx.status(503).text("split source unavailable");
            const reply = lookup(self.source.ptr, scratch.allocator(), request, parsed.value) catch |err| switch (err) {
                error.InvalidTableTransitionFence, error.InvalidTimelineOwner => return ctx.status(409).text("split source changed"),
                else => return metadataReadError(ctx, err),
            };
            try ctx.setHeader("Cache-Control", "no-store");
            request.ensureActive() catch |err| return metadataReadError(ctx, err);
            return ctx.json(reply);
        }
        if (parsed.value.parent != null) {
            const lookup = self.source.vtable.statement_parent orelse return ctx.status(503).text("split parent unavailable");
            const reply = lookup(self.source.ptr, scratch.allocator(), request, parsed.value) catch |err| switch (err) {
                error.InvalidTableTransitionFence, error.InvalidTimelineOwner => return ctx.status(409).text("split phase changed"),
                else => return metadataReadError(ctx, err),
            };
            try ctx.setHeader("Cache-Control", "no-store");
            request.ensureActive() catch |err| return metadataReadError(ctx, err);
            return ctx.json(reply);
        }
        if (parsed.value.split_receiver != null) {
            const lookup = self.source.vtable.statement_split_delivery orelse return ctx.status(503).text("split delivery unavailable");
            const reply = lookup(self.source.ptr, scratch.allocator(), request, parsed.value) catch |err| switch (err) {
                error.InvalidTableTransitionFence, error.InvalidTimelineOwner => return ctx.status(409).text("split decision changed"),
                else => return metadataReadError(ctx, err),
            };
            try ctx.setHeader("Cache-Control", "no-store");
            request.ensureActive() catch |err| return metadataReadError(ctx, err);
            return ctx.json(reply);
        }
        const capture = self.source.vtable.statement_preparation orelse return ctx.status(503).text("statement preparation unavailable");
        const plan = capture(self.source.ptr, scratch.allocator(), request, parsed.value) catch |err| switch (err) {
            error.InvalidTableTransitionFence, error.MissingStatementPreparation => return ctx.status(409).text("statement preparation changed"),
            else => return metadataReadError(ctx, err),
        };
        try ctx.setHeader("Cache-Control", "no-store");
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(plan);
    }

    fn metadataOwnerReadiness(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_api.OwnerReadinessRequest, ctx.allocator, body, .{ .allocate = .alloc_always }) catch return ctx.status(400).text("invalid owner readiness request");
        defer parsed.deinit();
        if (parsed.value.table_id == 0 or parsed.value.owners.len == 0 or parsed.value.owners.len > 1024) return ctx.status(400).text("invalid owner readiness request");
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        const capture = self.source.vtable.owner_readiness orelse return ctx.status(503).text("owner readiness unavailable");
        const result = capture(self.source.ptr, parsed.value, request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(result);
    }

    fn metadataSourceScopeCapture(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const scopes = @import("../api/source_scope_metadata.zig");
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null) return ctx.status(403).text("authenticated service required");
        if (ctx.header(routes.routing_remaining_ms_header) == null) return ctx.status(400).text("shared budget required");
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const input = scopes.wire.decodeRequest(ctx.allocator, (try ctx.body()) orelse "") catch |err| return if (err == error.OutOfMemory) err else ctx.status(400).text("invalid source scope request");
        const identity_fn = self.source.vtable.catalog_identity orelse return ctx.status(503).text("metadata identity unavailable");
        const identity = identity_fn(self.source.ptr) catch |err| return metadataReadError(ctx, err);
        if (identity.metadata_group_id != input.query.metadata_group_id or !std.meta.eql(identity.metadata_incarnation, input.query.metadata_incarnation)) return ctx.status(409).text("metadata identity mismatch");
        const port = self.source.source_scopes orelse return ctx.status(503).text("source scope authority unavailable");
        var request = requestContext(ctx);
        request.principal = .{ .kind = .internal, .subject = "source-scope-maintenance" };
        var snapshot = port.read(ctx.allocator, input, request) catch |err| switch (err) {
            error.SourceBindingConflict, error.InvalidMetadataIncarnation => return ctx.status(409).text("source scope changed"),
            error.InvalidSourceControl => return ctx.status(400).text("invalid source scope request"),
            else => return metadataReadError(ctx, err),
        };
        defer snapshot.deinit(ctx.allocator);
        const after = identity_fn(self.source.ptr) catch |err| return metadataReadError(ctx, err);
        if (!std.meta.eql(identity, after)) return ctx.status(409).text("metadata identity changed during capture");
        try request.ensureActive();
        const encoded = try scopes.wire.encodeReply(ctx.allocator, input, snapshot);
        defer ctx.allocator.free(encoded);
        try ctx.setHeader(scopes.ack_header, scopes.ack_value);
        try ctx.setHeader("content-type", "application/json");
        _ = ctx.response.body(encoded);
        return ctx.response.build();
    }

    pub fn registerPgPublicationState(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const publication = @import("pg_publication.zig");
        try server.postWithBodyLimit(publication.path, publication.max_transport_bytes, httpx.Handler.bind(self, metadataPgPublication));
    }

    fn metadataPgPublication(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const publication = @import("pg_publication.zig");
        const outcome = routes.Routes.raft_mutation_outcome_header;
        try ctx.setHeader(outcome, routes.Routes.raft_mutation_outcome_not_proposed);
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text("authenticated service required");
        if (ctx.header(routes.routing_remaining_ms_header) == null) return ctx.status(400).text("shared budget required");
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const bytes = (try ctx.body()) orelse return ctx.status(400).text("missing publication operation");
        if (bytes.len > publication.max_transport_bytes) return ctx.status(400).text("publication operation too large");
        var parsed = std.json.parseFromSlice(publication.Request, ctx.allocator, bytes, .{}) catch
            return ctx.status(400).text("invalid publication operation");
        defer parsed.deinit();
        const input = parsed.value;
        input.validate() catch return ctx.status(400).text("invalid publication operation");
        const identity_fn = self.source.vtable.catalog_identity orelse return ctx.status(503).text("metadata identity unavailable");
        const identity = identity_fn(self.source.ptr) catch |err| return metadataReadError(ctx, err);
        if (identity.metadata_group_id != input.group or !std.meta.eql(identity.metadata_incarnation, input.incarnation))
            return ctx.status(409).text("metadata identity mismatch");
        const port = self.pg_publications orelse return ctx.status(503).text("publication service unavailable");
        var request = requestContext(ctx);
        request.principal = .{ .kind = .internal, .subject = "pg-publication-maintenance" };
        var observed: ?std.json.Parsed(publication.Record) = null;
        defer if (observed) |*record| record.deinit();
        var reply: publication.Reply = .{ .group = input.group, .incarnation = input.incarnation, .database = input.database, .name = input.name, .record = null };
        if (input.write) |write| {
            try ctx.setHeader(outcome, routes.Routes.raft_mutation_outcome_unknown);
            port.mutateRecord(ctx.allocator, write, request) catch |err| switch (err) {
                error.PgPublicationConflict => {
                    try ctx.setHeader(outcome, routes.Routes.raft_mutation_outcome_not_proposed);
                    return ctx.status(409).text("publication revision conflict");
                },
                else => return ctx.status(503).text("publication mutation outcome unknown"),
            };
            reply.record = write.next;
            try ctx.setHeader(outcome, routes.Routes.raft_mutation_outcome_committed);
        } else {
            observed = port.readRecord(ctx.allocator, input.database, input.name, request) catch |err| return metadataReadError(ctx, err);
            if (observed) |record| reply.record = record.value;
        }
        return ctx.json(reply);
    }

    pub fn registerChangefeedState(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const feeds = @import("../api/changefeed_metadata.zig");
        try server.postWithBodyLimit(feeds.path, feeds.max_wire_bytes, httpx.Handler.bind(self, metadataChangefeedState));
    }

    fn metadataChangefeedState(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const feeds = @import("../api/changefeed_metadata.zig");
        const control = @import("changefeed_control.zig");
        // The host verifies supplied credentials even in migration mode. The
        // tokenless migration exception must never expose private feed state.
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null) return ctx.status(403).text("authenticated service required");
        if (ctx.header(routes.routing_remaining_ms_header) == null) return ctx.status(400).text("shared budget required");
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        var parsed = feeds.parseRequest(ctx.allocator, (try ctx.body()) orelse "") catch return ctx.status(400).text("invalid changefeed state request");
        defer parsed.deinit();
        const identity_fn = self.source.vtable.catalog_identity orelse return ctx.status(503).text("metadata identity unavailable");
        const identity = identity_fn(self.source.ptr) catch |err| return metadataReadError(ctx, err);
        if (identity.metadata_group_id != parsed.value.metadata_group_id or !std.mem.eql(u8, &identity.metadata_incarnation, &parsed.value.metadata_incarnation)) return ctx.status(409).text("metadata identity mismatch");
        const port = self.source.changefeeds orelse return ctx.status(503).text("changefeed authority unavailable");
        var request = requestContext(ctx);
        request.principal = .{ .kind = .internal, .subject = "changefeed-maintenance" };
        var reply: feeds.Reply = .{ .action = parsed.value.action, .metadata_group_id = identity.metadata_group_id, .metadata_incarnation = identity.metadata_incarnation };
        switch (parsed.value.action) {
            .read => {
                const bytes = port.read(ctx.allocator, parsed.value.id.?, request) catch |err| return metadataReadError(ctx, err);
                defer ctx.allocator.free(bytes);
                reply.id = parsed.value.id;
                reply.state = bytes;
                return ctx.json(reply);
            },
            .authority => {
                reply.authority = port.authority(ctx.allocator, request) catch |err| return metadataReadError(ctx, err);
                return ctx.json(reply);
            },
            .scan_maintenance => {
                const scan_port = self.changefeed_scan orelse return ctx.status(503).text("changefeed maintenance unavailable");
                const input = parsed.value.scan.?;
                const result = scan_port.scan(ctx.allocator, input, request) catch |err| return metadataReadError(ctx, err);
                reply.scan = .{ .request = input, .ids = result.items(), .next = result.next };
                return ctx.json(reply);
            },
            .mutate => {
                var write = control.parseWrite(ctx.allocator, parsed.value.write.?) catch return ctx.status(400).text("invalid changefeed write");
                defer write.deinit();
                // Once delegated, every failure may follow a committed proposal.
                // Do not downgrade a failed observation into non-admission.
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
                port.mutate(ctx.allocator, write.value, request) catch return ctx.status(503).text("changefeed mutation outcome unknown");
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_committed);
                return ctx.json(reply);
            },
        }
    }

    fn metadataDecisionAdmission(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_api.DecisionAdmissionRequest, ctx.allocator, body, .{ .allocate = .alloc_always }) catch return ctx.status(400).text("invalid decision admission request");
        defer parsed.deinit();
        if (parsed.value.table_id == 0 or parsed.value.table_name.len == 0) return ctx.status(400).text("invalid decision admission request");
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        const capture = self.source.vtable.decision_admission orelse return ctx.status(503).text("decision admission unavailable");
        const result = capture(self.source.ptr, parsed.value, request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(result);
    }

    fn metadataRaftSnapshotPolicy(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(struct { group_id: u64 }, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid snapshot group");
        defer parsed.deinit();
        if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(parsed.value.group_id)) return ctx.status(400).text("invalid snapshot group");
        const read = self.source.vtable.raft_snapshot_policy orelse return ctx.status(503).text("snapshot policy unavailable");
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        const result = read(self.source.ptr, parsed.value.group_id, request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(result);
    }

    fn metadataPrivacyPolicyBinding(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const request = privacyPolicyRequestContext(ctx) catch |err| return metadataReadError(ctx, err);
        var parsed = parseTableRoutingSnapshotRequest(ctx) catch return ctx.status(400).text("invalid privacy binding request");
        defer parsed.deinit();
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        const capture = self.source.vtable.privacy_policy_binding orelse return ctx.status(503).text("privacy binding unavailable");
        const binding = capture(self.source.ptr, parsed.value.table_name, request) catch |err| return metadataReadError(ctx, err);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return ctx.json(binding);
    }

    fn metadataLinearizableTableRoutingSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        var parsed = parseTableRoutingSnapshotRequest(ctx) catch return ctx.status(400).text("invalid table routing snapshot request");
        defer parsed.deinit();
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        var result = self.source.linearizableTableRoutingSnapshot(parsed.value.table_name, request) catch |err| return metadataReadError(ctx, err);
        defer self.source.freeRoutingSnapshot(&result);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedRoutingSnapshotJsonUntil(ctx, result);
    }

    fn metadataRoutingChange(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        const parsed = std.json.parseFromSlice(metadata_api.CatalogRoutingChangeRequest, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid routing change request");
        defer parsed.deinit();
        const requested_deadline_ns = ctx.application_deadline_ns orelse return ctx.status(400).text("routing deadline required");
        // A watch is only one failover probe. Never let a partitioned or stale
        // replica consume the caller's complete routing deadline.
        const deadline_ns = @min(
            requested_deadline_ns,
            platform_time.monotonicNs() +| 250 * std.time.ns_per_ms,
        );
        const result = self.source.waitForRoutingChange(parsed.value.observed_token, deadline_ns, parsed.value.confirm_absence) catch |err|
            return metadataReadError(ctx, err);
        return self.trackedJson(ctx, result);
    }

    fn captureAwaitRoute(
        self: *MetadataHttpServer,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        query: api_table_catalog.RouteQuery,
        request: operation.RequestContext,
    ) !struct { token: metadata_api.CatalogRoutingChangeToken, plan: ?api_table_catalog.CatalogRoutePlan } {
        const budget: api_table_catalog.RoutingBudget = .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation };
        var snapshot = if (self.source.vtable.linearizable_table_projection) |capture|
            try capture(self.source.ptr, table_name, request)
        else
            try self.source.linearizableRoutingSnapshot(request);
        defer self.source.freeRoutingSnapshot(&snapshot);
        return .{
            .token = snapshot.change_token,
            .plan = try api_table_catalog.routePlanFromSnapshotWithBudget(alloc, snapshot, table_name, query, budget),
        };
    }

    fn metadataAwaitRoute(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const body = (try ctx.body()) orelse "";
        const parsed = std.json.parseFromSlice(metadata_api.CatalogRouteResolveRequest, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid catalog route request");
        defer parsed.deinit();
        const deadline_ns = ctx.application_deadline_ns orelse return ctx.status(400).text("routing deadline required");
        const query = routeQueryFromWire(parsed.value.query);

        while (true) {
            if (platform_time.monotonicNs() >= deadline_ns) {
                return self.trackedJson(ctx, metadata_api.CatalogRouteResolveResult{ .disposition = .timed_out });
            }
            const capture = self.captureAwaitRoute(ctx.allocator, parsed.value.query.table_name, query, requestContext(ctx)) catch |err| switch (err) {
                error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return self.trackedJson(ctx, metadata_api.CatalogRouteResolveResult{ .disposition = .timed_out }),
                else => return metadataReadError(ctx, err),
            };
            const token = capture.token;
            var local_plan = capture.plan;
            if (local_plan) |*plan| {
                defer plan.deinit(ctx.allocator);
                var wire_plan = cloneRoutePlanForWireUntil(ctx.allocator, plan.*, deadline_ns) catch |err| switch (err) {
                    error.CatalogRoutingSnapshotTimeout => return self.trackedJson(ctx, metadata_api.CatalogRouteResolveResult{ .disposition = .timed_out, .token = token }),
                    else => return metadataReadError(ctx, err),
                };
                defer wire_plan.deinit(ctx.allocator);
                return self.trackedCatalogRouteResultUntil(ctx, metadata_api.CatalogRouteResolveResult{
                    .disposition = .found,
                    .token = token,
                    .plan = wire_plan,
                }, deadline_ns);
            }

            const change = self.source.waitForRoutingChange(token, deadline_ns, true) catch |err| switch (err) {
                error.CatalogRoutingSnapshotTimeout, error.DeadlineExceeded, error.MetadataLinearizableReadTimeout => return self.trackedJson(ctx, metadata_api.CatalogRouteResolveResult{ .disposition = .timed_out, .token = token }),
                else => return metadataReadError(ctx, err),
            };
            switch (change.effectiveDisposition()) {
                .unchanged => return self.trackedCatalogRouteResultUntil(ctx, metadata_api.CatalogRouteResolveResult{
                    .disposition = .not_found,
                    .token = change.token,
                }, deadline_ns),
                .authority_changed => return self.trackedCatalogRouteResultUntil(ctx, metadata_api.CatalogRouteResolveResult{
                    .disposition = .authority_changed,
                    .token = change.token,
                }, deadline_ns),
                .advanced, .replica_behind => continue,
            }
        }
    }

    fn metadataRuntimeTopology(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const result = self.source.runtimeTopology() catch |err| return metadataReadError(ctx, err);
        if (self.internal_service_auth_capability) |capability| {
            try ctx.setHeader("X-Antfly-Internal-Service-Auth", capability);
        }
        return self.trackedJson(ctx, result);
    }

    pub fn metadataStatus(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const result = self.readOperations().status(requestContext(ctx)) catch |err| return metadataReadError(ctx, err);
        try ctx.setHeader(metadata_api.frontier_decoder_header, "1");
        if (metadata_api.timeline_decoder_ready) try ctx.setHeader(metadata_api.timeline_decoder_header, "1");
        if (metadata_api.statement_split_decoder_ready) try ctx.setHeader(metadata_api.statement_split_decoder_header, "1");
        if (metadata_api.mounted_timeline_decoder_ready) try ctx.setHeader(metadata_api.mounted_timeline_decoder_header, "1");
        if (metadata_api.statement_parents_decoder_ready) try ctx.setHeader(metadata_api.statement_parents_decoder_header, "1");
        if (metadata_api.mounted_split_decoder_ready) try ctx.setHeader(metadata_api.mounted_split_decoder_header, "1");
        if (self.internal_service_auth_capability) |capability| {
            try ctx.setHeader("X-Antfly-Internal-Service-Auth", capability);
        }
        return self.trackedJson(ctx, result);
    }

    fn metadataSnapshotPage(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSnapshotPageImpl(ctx) catch |err| switch (err) {
            error.ResourceRequestTooLarge => ctx.status(413).text("snapshot exceeds transfer budget"),
            error.ResourceTemporarilyUnavailable => blk: {
                try ctx.setHeader("Retry-After", "1");
                break :blk ctx.status(503).text("snapshot transfer capacity exhausted");
            },
            error.InvalidRequest => ctx.status(400).text("invalid snapshot request"),
            else => metadataReadError(ctx, err),
        };
    }
    fn metadataPeerSnapshotPage(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        if (self.source.vtable.peer_snapshot == null) return ctx.status(404).text("unsupported peer view");
        return self.metadataSnapshotPageWithView(ctx, .peers) catch |err| switch (err) {
            error.ResourceRequestTooLarge => ctx.status(413).text("peer view exceeds transfer budget"),
            error.ResourceTemporarilyUnavailable => blk: {
                try ctx.setHeader("Retry-After", "1");
                break :blk ctx.status(503).text("peer view transfer capacity exhausted");
            },
            error.InvalidRequest => ctx.status(400).text("invalid peer view request"),
            else => metadataReadError(ctx, err),
        };
    }

    fn metadataPlanningSnapshotPage(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        if (self.source.vtable.planning_snapshot == null) return ctx.status(404).text("unsupported planning view");
        return self.metadataSnapshotPageWithView(ctx, .planning) catch |err| switch (err) {
            error.ResourceRequestTooLarge => ctx.status(413).text("planning view exceeds transfer budget"),
            error.ResourceTemporarilyUnavailable => blk: {
                try ctx.setHeader("Retry-After", "1");
                break :blk ctx.status(503).text("planning view transfer capacity exhausted");
            },
            error.InvalidRequest => ctx.status(400).text("invalid planning view request"),
            else => metadataReadError(ctx, err),
        };
    }

    fn metadataSnapshotPageImpl(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return self.metadataSnapshotPageWithView(ctx, .catalog);
    }

    fn metadataSnapshotPageWithView(self: *MetadataHttpServer, ctx: *httpx.Context, view: enum { catalog, peers, planning }) !httpx.Response {
        var parsed = std.json.parseFromSlice(snapshot_transfer.Request, ctx.allocator, (try ctx.body()) orelse "{}", .{}) catch return error.InvalidRequest;
        defer parsed.deinit();
        var request = parsed.value;
        if (view != .catalog) request.control = true;
        if (view == .catalog and request.token == 0 and self.source.vtable.control_snapshot == null) request.control = false;
        const transfer = self.transfers.lane(request);
        if (request.token == 0) {
            if (request.offset != 0 or request.release) return ctx.status(400).text("invalid snapshot offset");
            request.token = try transfer.reserve(self.alloc, platform_time.monotonicNs());
            errdefer transfer.cancel(self.alloc, request.token);
            try requestContext(ctx).ensureActive();
            var snapshot = if (view == .peers) blk: {
                if (request.linearizable) _ = try self.source.linearizableHead(requestContext(ctx));
                break :blk try self.source.vtable.peer_snapshot.?(self.source.ptr);
            } else if (view == .planning) blk: {
                if (request.linearizable) _ = try self.source.linearizableHead(requestContext(ctx));
                break :blk try self.source.vtable.planning_snapshot.?(self.source.ptr);
            } else if (request.control) blk: {
                if (request.linearizable) _ = try self.source.linearizableHead(requestContext(ctx));
                break :blk try self.source.vtable.control_snapshot.?(self.source.ptr);
            } else if (request.linearizable)
                try self.source.linearizableSnapshot(requestContext(ctx))
            else
                try self.source.adminSnapshot();
            defer self.source.freeAdminSnapshot(&snapshot);
            // Negotiate once, before freezing the bytes for every page of this transfer.
            runtime_status_protocol.projectSnapshotProfile(&snapshot.status, ctx.header(runtime_status_protocol.snapshot_profile_header));
            const bytes = try snapshot_transfer.encodeAdminBounded(self.alloc, &snapshot, transfer.snapshot_limit);
            errdefer self.alloc.free(bytes);
            try requestContext(ctx).ensureActive();
            try transfer.publish(bytes, request.token, platform_time.monotonicNs());
        }
        const page = transfer.read(self.alloc, ctx.allocator, request, platform_time.monotonicNs()) catch |err| {
            if (request.release and err == error.CatalogGenerationChanged) return ctx.status(204).text("");
            if (err == error.CatalogGenerationChanged) return ctx.status(409).text("snapshot transfer expired");
            return err;
        };
        defer ctx.allocator.free(page.bytes);
        var token_buffer: [20]u8 = undefined;
        var total_buffer: [20]u8 = undefined;
        try ctx.setHeader("X-Antfly-Snapshot-Token", try std.fmt.bufPrint(&token_buffer, "{d}", .{page.token}));
        try ctx.setHeader("X-Antfly-Snapshot-Bytes", try std.fmt.bufPrint(&total_buffer, "{d}", .{page.total}));
        return ctx.status(200).text(page.bytes);
    }

    fn metadataSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const operations = self.readOperations();
        var result = operations.snapshot(requestContext(ctx)) catch |err| return metadataReadError(ctx, err);
        defer operations.freeSnapshot(&result);
        return self.trackedJson(ctx, result);
    }

    fn metadataRoutingSnapshot(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        applyRoutingBudget(ctx) catch |err| return metadataReadError(ctx, err);
        const request = requestContext(ctx);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        var result = self.source.routingSnapshot(request.deadline_ns) catch |err| return metadataReadError(ctx, err);
        defer self.source.freeRoutingSnapshot(&result);
        request.ensureActive() catch |err| return metadataReadError(ctx, err);
        return self.trackedRoutingSnapshotJsonUntil(ctx, result);
    }

    fn metadataActiveTransitions(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        var result = self.readOperations().activeTransitions(ctx.allocator, requestContext(ctx)) catch |err| return metadataReadError(ctx, err);
        defer result.deinit(ctx.allocator);
        return self.trackedJson(ctx, result);
    }

    fn numericParam(ctx: *httpx.Context, name: []const u8, allow_zero: bool) !u64 {
        const value = ctx.param(name) orelse return error.InvalidArgument;
        const parsed = std.fmt.parseUnsigned(u64, value, 10) catch return error.InvalidArgument;
        if (!allow_zero and parsed == 0) return error.InvalidArgument;
        return parsed;
    }

    fn metadataTableRanges(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_id = numericParam(ctx, "table_id", true) catch |err| return metadataReadError(ctx, err);
        const records = self.readOperations().tableRanges(ctx.allocator, requestContext(ctx), table_id) catch |err| return metadataReadError(ctx, err);
        defer ctx.allocator.free(records);
        return self.trackedJson(ctx, records);
    }

    fn metadataGroupPlacement(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const group_id = numericParam(ctx, "group_id", true) catch |err| return metadataReadError(ctx, err);
        const records = self.readOperations().groupPlacement(ctx.allocator, requestContext(ctx), group_id) catch |err| return metadataReadError(ctx, err);
        defer ctx.allocator.free(records);
        return self.trackedJson(ctx, records);
    }

    fn metadataNodeShutdownStatus(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        var result = self.readOperations().nodeShutdownStatus(ctx.allocator, requestContext(ctx), node_id) catch |err| return metadataReadError(ctx, err);
        defer result.deinit(ctx.allocator);
        return self.trackedJson(ctx, result);
    }

    fn mutationOperations(self: *MetadataHttpServer) admin_mutation_operations.Operations {
        return .{ .source = .{
            .ptr = self,
            .vtable = &.{
                .validate_publication = validatePublicationOperation,
                .validate_table_publication = validateTablePublicationOperation,
                .validate_group_retirement = validateGroupRetirementOperation,
                .trigger_reallocate = triggerReallocateOperation,
                .upsert_schema_progress = upsertSchemaProgressOperation,
                .upsert_restore_progress = upsertRestoreProgressOperation,
                .remove_restore_progress = removeRestoreProgressOperation,
                .sync_restore_progress = syncRestoreProgressOperation,
            },
        } };
    }

    fn validatePublicationOperation(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.validatePublication(contract);
    }

    fn validateTablePublicationOperation(ptr: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.validateTablePublication(contract);
    }

    fn validateGroupRetirementOperation(
        ptr: *anyopaque,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.validateGroupRetirement(contract);
    }

    fn triggerReallocateOperation(ptr: *anyopaque) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.triggerReallocate();
    }

    fn upsertSchemaProgressOperation(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.SchemaProgressRecord) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.upsertSchemaProgress(alloc, record);
    }

    fn upsertRestoreProgressOperation(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.RestoreProgressRecord) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.upsertRestoreProgress(alloc, record);
    }

    fn removeRestoreProgressOperation(ptr: *anyopaque, alloc: std.mem.Allocator, identity: metadata_table_manager.RestoreProgressIdentity) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.removeRestoreProgress(alloc, identity);
    }

    fn syncRestoreProgressOperation(ptr: *anyopaque, alloc: std.mem.Allocator, sync: metadata_table_manager.RestoreProgressSync) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.syncRestoreProgress(alloc, sync);
    }

    fn metadataMutationError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
        if (err == error.InvalidTableDefinitionReplacement) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
            return ctx.status(400).text("invalid table definition replacement");
        }
        if (err == error.IndexReferencedByAlias or err == error.IndexAliasGraphConflict or err == error.PrivacyManagedGraph or err == error.PrivacyUnknownArtifactSource) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
            return ctx.status(409).text(@errorName(err));
        }
        if (err == error.ResolverCurationConflict) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
            return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
        }
        if (err == error.MetadataMutationNotApplied) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_applied);
            try ctx.setHeader("Retry-After", "1");
            return ctx.status(503).text("metadata mutation was superseded before application; retry on the current leader");
        }
        if (err == error.UnsupportedOperation) return ctx.status(405).text("unsupported operation");
        if (err == error.InvalidRestoreProgressRequest)
            return ctx.status(400).text("invalid restore progress request");
        if (err == error.ReallocationProtocolUpgradeRequired)
            return ctx.status(503).text("metadata voter upgrade required");
        if (err == error.TableTopologyProtocolUpgradeRequired) {
            try ctx.setHeader("Retry-After", "1");
            try ctx.setHeader(
                routes.Routes.raft_mutation_outcome_header,
                routes.Routes.raft_mutation_outcome_not_proposed,
            );
            return ctx.status(426).text("metadata topology protocol upgrade required");
        }
        if (err == error.MetadataTopologyCommandTooLarge) {
            // Encoding rejected the complete command before Raft
            // admission. Preserve that replay proof and return an actionable
            // capacity response instead of a generic server error.
            try ctx.setHeader(
                routes.Routes.raft_mutation_outcome_header,
                routes.Routes.raft_mutation_outcome_not_proposed,
            );
            return ctx.status(413).text("table topology exceeds the 3 MiB metadata command limit; reduce the initial shard count or table definition size");
        }
        if (metadata_authority.isMutationNotAdmittedError(err)) {
            // Raft rejected this command before assigning a log index. Only
            // this narrower proof authorizes an at-most-once client to route
            // the same mutation to another metadata replica.
            try ctx.setHeader(
                http_common.metadata_mutation_not_admitted_header,
                http_common.metadata_mutation_not_admitted_value,
            );
            // The handler changes this header to `unknown` immediately before
            // execution. Restore the stronger outcome when Raft proves that
            // it never assigned a log index so the forwarding client may
            // safely rediscover the leader and retry.
            try ctx.setHeader(
                routes.Routes.raft_mutation_outcome_header,
                routes.Routes.raft_mutation_outcome_not_proposed,
            );
        }
        if (err == error.MetadataMutationOutcomeUnknown) {
            // Authority moved after the mutation may have been admitted. Emit
            // the broad retry hint without the non-admission proof so
            // at-most-once clients converge through observation instead of a
            // blind replay.
            try ctx.setHeader("Retry-After", "1");
            try ctx.setHeader(http_common.metadata_not_leader_header, http_common.metadata_not_leader_value);
            return ctx.status(503).text("metadata authority unavailable");
        }
        return metadataReadError(ctx, err);
    }

    fn metadataCatalogPublicationCheck(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_api.CatalogPublicationContract, ctx.allocator, body, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch return ctx.status(400).text("invalid catalog publication contract");
        defer parsed.deinit();
        const valid = self.mutationOperations().validatePublication(requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(if (valid) 204 else 409).text("");
    }

    fn metadataCatalogTablePublicationCheck(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_api.CatalogTablePublicationContract, ctx.allocator, body, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch return ctx.status(400).text("invalid catalog table publication contract");
        defer parsed.deinit();
        const valid = self.mutationOperations().validateTablePublication(requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(if (valid) 204 else 409).text("");
    }

    fn metadataCatalogGroupRetirementCheck(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_api.CatalogGroupRetirementContract, ctx.allocator, body, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch return ctx.status(400).text("invalid catalog group-retirement contract");
        defer parsed.deinit();
        const validation = self.mutationOperations().validateGroupRetirement(
            requestContext(ctx),
            parsed.value,
        ) catch |err| return metadataMutationError(ctx, err);
        return self.trackedJson(ctx, validation);
    }

    fn metadataTriggerReallocate(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        self.mutationOperations().triggerReallocate(requestContext(ctx)) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataUpsertSchemaProgressBatch(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        if (body.len > 16384) return ctx.status(413).text("schema progress batch too large");
        var parsed = std.json.parseFromSlice([]const metadata_table_manager.SchemaProgressRecord, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid schema progress batch");
        defer parsed.deinit();
        metadata_table_manager.validateSchemaProgressBatch(parsed.value) catch return ctx.status(400).text("invalid schema progress batch");
        const apply = self.source.vtable.upsert_schema_progress_batch orelse return ctx.status(405).text("unsupported");
        apply(self.source.ptr, requestContext(ctx), parsed.value) catch |err| return metadataMutationError(ctx, err);
        return ctx.status(200).text("applied");
    }

    fn metadataUpsertSchemaProgress(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_table_manager.SchemaProgressRecord, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid schema progress request");
        defer parsed.deinit();
        self.mutationOperations().upsertSchemaProgress(ctx.allocator, requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataUpsertRestoreProgress(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_table_manager.RestoreProgressRecord, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid restore progress request");
        defer parsed.deinit();
        self.mutationOperations().upsertRestoreProgress(ctx.allocator, requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataRemoveRestoreProgress(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_table_manager.RestoreProgressIdentity, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid restore progress removal request");
        defer parsed.deinit();
        self.mutationOperations().removeRestoreProgress(ctx.allocator, requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataSyncRestoreProgress(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        var parsed = std.json.parseFromSlice(metadata_table_manager.RestoreProgressSync, ctx.allocator, body, .{}) catch
            return ctx.status(400).text("invalid restore progress sync request");
        defer parsed.deinit();
        self.mutationOperations().syncRestoreProgress(ctx.allocator, requestContext(ctx), parsed.value) catch |err|
            return metadataMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn extensionOperations(self: *MetadataHttpServer) extension_operations.Operations {
        return .{ .source = .{ .ptr = self, .vtable = &.{
            .install = installExtensionOperation,
            .update = updateExtensionOperation,
            .drop = dropExtensionOperation,
            .enable = enableExtensionOperation,
            .disable = disableExtensionOperation,
            .configure = configureExtensionOperation,
            .restore = restoreExtensionsOperation,
        } } };
    }

    fn installExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, request: extension_domain.InstallExtensionRequest) !extension_domain.InstalledExtension {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.installExtension(alloc, name, request);
    }

    fn updateExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, request: extension_domain.UpdateExtensionRequest) !extension_domain.InstalledExtension {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.updateExtension(alloc, name, request);
    }

    fn dropExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, request: extension_domain.DropExtensionRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.dropExtension(alloc, name, request);
    }

    fn enableExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.enableExtension(alloc, name);
    }

    fn disableExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.disableExtension(alloc, name);
    }

    fn configureExtensionOperation(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, request: extension_domain.ConfigureExtensionRequest) !extension_domain.InstalledExtension {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.configureExtension(alloc, name, request);
    }

    fn restoreExtensionsOperation(ptr: *anyopaque, alloc: std.mem.Allocator, installed: []const extension_domain.InstalledExtension, members: []const extension_domain.ExtensionMember, dependencies: []const extension_domain.ExtensionDependency) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.restoreExtensions(alloc, installed, members, dependencies);
    }

    fn extensionName(ctx: *httpx.Context) ![]const u8 {
        const name = ctx.param("extension_name") orelse return error.InvalidArgument;
        if (name.len == 0) return error.InvalidArgument;
        return name;
    }

    fn extensionError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
        if (err == error.ExtensionLifecycleConflict) {
            try ctx.setHeader(
                routes.Routes.extension_lifecycle_error_header,
                routes.Routes.extension_lifecycle_error_conflict,
            );
            return ctx.status(409).text("extension lifecycle conflicted with a concurrent catalog transition; retry after observing current state");
        }
        return switch (err) {
            error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
            error.PackageNotFound, error.ExtensionNotInstalled, error.TableNotFound => ctx.status(404).text("not found"),
            error.ExtensionAlreadyInstalled => ctx.status(409).text("extension already installed"),
            error.DependentExtensionExists => ctx.status(409).text("dependent extension exists"),
            error.RequiredExtensionNotInstalled => ctx.status(409).text("required extension not installed"),
            error.UnsupportedManifestApiVersion,
            error.UnsupportedPackageKind,
            error.UnsupportedExtensionScope,
            error.UnsupportedObjectKindForV1,
            error.PackageVersionMismatch,
            error.UpdatePathNotFound,
            error.ExtensionDisabled,
            error.ExtensionLifecycleBusy,
            error.InvalidCreateTableRequest,
            error.InvalidCreateIndexRequest,
            error.InvalidTableIndexMetadata,
            error.InvalidEmbeddingArtifactProducer,
            error.InvalidExtensionEnrichment,
            error.InvalidEnrichmentConfig,
            error.ConflictingEnrichmentConfig,
            error.UnrequestedCapabilityGrant,
            error.InvalidJsonObject,
            error.EmptyName,
            error.InvalidIdentifier,
            error.MemberTableOutsideScope,
            => ctx.status(400).text("invalid extension lifecycle request"),
            else => metadataReadError(ctx, err),
        };
    }

    fn metadataInstallExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var parsed = std.json.parseFromSlice(extension_domain.InstallExtensionRequest, ctx.allocator, jsonBodyOrEmptyObject((try ctx.body()) orelse ""), .{ .allocate = .alloc_always, .ignore_unknown_fields = true }) catch
            return ctx.status(400).text("invalid extension install request");
        defer parsed.deinit();
        var installed = self.extensionOperations().install(ctx.allocator, requestContext(ctx), name, parsed.value) catch |err| return extensionError(ctx, err);
        defer installed.deinitOwned(ctx.allocator);
        return self.trackedJson(ctx, installed);
    }

    fn metadataUpdateExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var parsed = std.json.parseFromSlice(extension_domain.UpdateExtensionRequest, ctx.allocator, jsonBodyOrEmptyObject((try ctx.body()) orelse ""), .{ .allocate = .alloc_always, .ignore_unknown_fields = true }) catch
            return ctx.status(400).text("invalid extension update request");
        defer parsed.deinit();
        var installed = self.extensionOperations().update(ctx.allocator, requestContext(ctx), name, parsed.value) catch |err| return extensionError(ctx, err);
        defer installed.deinitOwned(ctx.allocator);
        return self.trackedJson(ctx, installed);
    }

    fn metadataDropExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var parsed = std.json.parseFromSlice(extension_domain.DropExtensionRequest, ctx.allocator, jsonBodyOrEmptyObject((try ctx.body()) orelse ""), .{ .allocate = .alloc_always, .ignore_unknown_fields = true }) catch
            return ctx.status(400).text("invalid extension drop request");
        defer parsed.deinit();
        self.extensionOperations().drop(ctx.allocator, requestContext(ctx), name, parsed.value) catch |err| return extensionError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataEnableExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var installed = self.extensionOperations().enable(ctx.allocator, requestContext(ctx), name) catch |err| return extensionError(ctx, err);
        defer installed.deinitOwned(ctx.allocator);
        return self.trackedJson(ctx, installed);
    }

    fn metadataDisableExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var installed = self.extensionOperations().disable(ctx.allocator, requestContext(ctx), name) catch |err| return extensionError(ctx, err);
        defer installed.deinitOwned(ctx.allocator);
        return self.trackedJson(ctx, installed);
    }

    fn metadataConfigureExtension(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const name = extensionName(ctx) catch |err| return extensionError(ctx, err);
        var parsed = std.json.parseFromSlice(extension_domain.ConfigureExtensionRequest, ctx.allocator, jsonBodyOrEmptyObject((try ctx.body()) orelse ""), .{ .allocate = .alloc_always, .ignore_unknown_fields = true }) catch
            return ctx.status(400).text("invalid extension config request");
        defer parsed.deinit();
        var installed = self.extensionOperations().configure(ctx.allocator, requestContext(ctx), name, parsed.value) catch |err| return extensionError(ctx, err);
        defer installed.deinitOwned(ctx.allocator);
        return self.trackedJson(ctx, installed);
    }

    fn metadataRestoreExtensions(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        var parsed = std.json.parseFromSlice(RestoreExtensionsRequest, ctx.allocator, (try ctx.body()) orelse "", .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch return ctx.status(400).text("invalid extension restore request");
        defer parsed.deinit();
        self.extensionOperations().restore(ctx.allocator, requestContext(ctx), parsed.value.installed_extensions, parsed.value.extension_members, parsed.value.extension_dependencies) catch |err| switch (err) {
            error.UnsupportedManifestApiVersion,
            error.UnsupportedPackageKind,
            error.UnsupportedExtensionScope,
            error.UnsupportedObjectKindForV1,
            error.InvalidJsonObject,
            error.EmptyName,
            error.InvalidIdentifier,
            error.MemberTableOutsideScope,
            => return ctx.status(400).text("invalid extension restore request"),
            else => return extensionError(ctx, err),
        };
        return ctx.status(202).text("accepted");
    }

    fn nodeOperations(self: *MetadataHttpServer) node_operations.Operations {
        return .{ .source = .{
            .ptr = self,
            .vtable = &.{
                .snapshot = nodeSnapshotOperation,
                .free_snapshot = freeNodeSnapshotOperation,
                .upsert_node = upsertNodeOperation,
                .upsert_store = upsertStoreOperation,
                .report_store_status = reportStoreStatusOperation,
                .request_shutdown = requestNodeShutdownOperation,
                .cancel_shutdown = cancelNodeShutdownOperation,
                .finalize_shutdown = finalizeNodeShutdownOperation,
                .trigger_reallocate = triggerReallocateOperation,
            },
            .supports_upsert_node = self.source.vtable.upsert_node != null,
            .supports_upsert_store = self.source.vtable.upsert_store != null,
            .supports_report_store_status = self.source.vtable.report_store_status != null,
            .reconciles_drains = self.source.reconciles_drains,
            .supports_request_shutdown = self.source.vtable.request_node_shutdown != null,
            .supports_cancel_shutdown = self.source.vtable.cancel_node_shutdown != null,
            .supports_finalize_shutdown = self.source.vtable.finalize_node_shutdown != null,
        } };
    }

    fn nodeSnapshotOperation(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.adminSnapshot();
    }

    fn freeNodeSnapshotOperation(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        self.source.freeAdminSnapshot(snapshot);
    }

    fn upsertNodeOperation(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.upsertNode(alloc, record);
    }

    fn upsertStoreOperation(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.upsertStore(alloc, record);
    }

    fn reportStoreStatusOperation(ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.reportStoreStatus(alloc, report);
    }

    fn requestNodeShutdownOperation(ptr: *anyopaque, node_id: u64) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.requestNodeShutdown(node_id);
    }

    fn cancelNodeShutdownOperation(ptr: *anyopaque, node_id: u64) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.cancelNodeShutdown(node_id);
    }

    fn finalizeNodeShutdownOperation(ptr: *anyopaque, node_id: u64) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.finalizeNodeShutdown(node_id);
    }

    fn nodeMutationError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
        return switch (err) {
            error.InvalidArgument, error.StoreIdentityMismatch, error.InvalidStoreReporterFence, error.InvalidNodeID => ctx.status(400).text("invalid node request"),
            error.NodeNotFound, error.UnknownStore => ctx.status(404).text("node not found"),
            error.StoreReportBaseMismatch => ctx.status(409).text("store report generation changed; send a full report"),
            error.ResourceTemporarilyUnavailable => ctx.status(503).text("report admission capacity exhausted"),
            error.RuntimeStatusProtocolUnavailable => ctx.status(503).text("runtime status protocol is not ready"),
            error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown => ctx.status(503).text("store report outcome unavailable"),
            error.CatalogCommandTooLarge, error.MetadataTopologyCommandTooLarge => ctx.status(413).text("report command exceeds budget"),
            error.ActiveNodeFinalizeRejected => ctx.status(409).text("node is not ready to finalize"),
            error.RelationalTopologyProtocolUpgradeRequired => ctx.status(409).text("upgrade every table-serving data runtime to the current relational topology protocol before registration or constrained split/merge"),
            error.SchemaReaderUpgradeRequired => ctx.status(409).text("upgrade the table-serving schema reader to the activated semantic and ASCH decoder floor before registration"),
            error.TableTopologyProtocolUpgradeRequired => ctx.status(426).text("upgrade every metadata voter and learner to the decoder version required by this store registration"),
            error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
            else => metadataReadError(ctx, err),
        };
    }

    fn nodeLifecycleMutationError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
        if (err == error.MetadataMutationOutcomeUnknown) {
            // An earlier lifecycle command may already be durable even though
            // a follow-up reallocation step lost authority. Expose only the
            // broad observation hint; replay is not proven safe.
            try ctx.setHeader("Retry-After", "1");
            try ctx.setHeader(http_common.metadata_not_leader_header, http_common.metadata_not_leader_value);
            return ctx.status(503).text("metadata mutation outcome unknown");
        }
        if (metadata_authority.isMutationNotAdmittedError(err)) {
            try ctx.setHeader(
                http_common.metadata_mutation_not_admitted_header,
                http_common.metadata_mutation_not_admitted_value,
            );
        }
        return nodeMutationError(ctx, err);
    }

    fn metadataRegisterNode(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        return handleNodeRegistration(self.nodeOperations(), ctx);
    }

    fn metadataRegisterNodeWithBackend(backend: *node_operations.RegistrationBackend, ctx: *httpx.Context) !httpx.Response {
        return handleNodeRegistration(backend.*, ctx);
    }

    fn handleNodeRegistration(source: anytype, ctx: *httpx.Context) !httpx.Response {
        const body = (try ctx.body()) orelse "";
        const node = parseNodeRecord(ctx.allocator, body) catch return ctx.status(400).text("invalid node registration request");
        var registration = node_operations.Registration{ .node = node };
        defer registration.deinit(ctx.allocator);
        if (parseNodeRegistrationIncludesStore(ctx.allocator, body) catch return ctx.status(400).text("invalid node registration request")) {
            registration.store = parseStoreRecord(ctx.allocator, body) catch return ctx.status(400).text("invalid node registration request");
        }
        source.register(ctx.allocator, requestContext(ctx), &registration) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => return ctx.status(503).text("metadata registration outcome unknown"),
            error.StoreIdentityMismatch => return ctx.status(400).text("store identity must match node identity"),
            error.MetadataMutationNotApplied, error.MetadataTopologyCommandTooLarge => return metadataMutationError(ctx, err),
            else => return nodeLifecycleMutationError(ctx, err),
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataReportNodeStatus(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        const report = parseNodeStatusReport(ctx.allocator, (try ctx.body()) orelse "", node_id) catch
            return ctx.status(400).text("invalid node status request");
        var owned = node_operations.StatusReport{ .value = report };
        defer owned.deinit(ctx.allocator);
        self.nodeOperations().reportStatus(ctx.allocator, requestContext(ctx), &owned) catch |err| return nodeMutationError(ctx, err);
        try ctx.setHeader(metadata_table_manager.store_runtime_reference_header, "1");
        return ctx.status(202).text("accepted");
    }

    fn metadataReportNodeBaseline(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        const body = (try ctx.body()) orelse return ctx.status(400).text("missing report update");
        if (body.len > store_report_baseline.max_chunk_bytes) return ctx.status(413).text("report chunk exceeds upload budget");
        var parsed = std.json.parseFromSlice(struct { report: struct { store_id: u64 } }, ctx.allocator, body, .{ .ignore_unknown_fields = true }) catch return ctx.status(400).text("invalid report update");
        defer parsed.deinit();
        if (parsed.value.report.store_id != node_id) return ctx.status(400).text("store identity mismatch");
        const apply = self.source.vtable.report_store_baseline orelse return ctx.status(404).text("unsupported");
        const cursor = apply(self.source.ptr, ctx.allocator, requestContext(ctx), body) catch |err| return nodeMutationError(ctx, err);
        return ctx.status(200).json(cursor);
    }
    fn metadataReportNodeUpdate(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        const body = (try ctx.body()) orelse return ctx.status(400).text("missing report update");
        var parsed = std.json.parseFromSlice(struct { report: struct { store_id: u64 } }, ctx.allocator, body, .{ .ignore_unknown_fields = true }) catch return ctx.status(400).text("invalid report update");
        defer parsed.deinit();
        if (parsed.value.report.store_id != node_id) return ctx.status(400).text("store identity mismatch");
        const apply = self.source.vtable.report_store_update orelse return ctx.status(404).text("unsupported");
        const cursor = apply(self.source.ptr, ctx.allocator, requestContext(ctx), body) catch |err| return nodeMutationError(ctx, err);
        return ctx.status(200).json(cursor);
    }

    fn metadataReportNodeHeartbeat(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        var report = parseNodeStatusReport(ctx.allocator, (try ctx.body()) orelse "", node_id) catch return ctx.status(400).text("invalid node heartbeat");
        report.runtime_reference = true;
        var owned = node_operations.StatusReport{ .value = report };
        defer owned.deinit(ctx.allocator);
        if (report.runtime_statuses.len != 0 or report.reporter_incarnation == 0) return ctx.status(400).text("invalid runtime reference");
        self.nodeOperations().reportStatus(ctx.allocator, requestContext(ctx), &owned) catch |err| return nodeMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataRequestNodeShutdown(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        parseNodeShutdownRequest(ctx.allocator, (try ctx.body()) orelse "") catch
            return ctx.status(400).text("invalid node shutdown request");
        self.nodeOperations().requestShutdown(ctx.allocator, requestContext(ctx), node_id) catch |err| return nodeLifecycleMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataCancelNodeShutdown(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        self.nodeOperations().cancelShutdown(ctx.allocator, requestContext(ctx), node_id) catch |err| return nodeLifecycleMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn metadataFinalizeNodeShutdown(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const node_id = numericParam(ctx, "node_id", false) catch return ctx.status(404).text("not found");
        self.nodeOperations().finalizeShutdown(requestContext(ctx), node_id) catch |err| return nodeLifecycleMutationError(ctx, err);
        return ctx.status(202).text("accepted");
    }

    fn tableOperations(self: *MetadataHttpServer) table_operations.Operations {
        const vtable: table_operations.Source.VTable = .{
            .create_table = createTableOperation,
            .create_table_with_context = createTableOperationWithContext,
            .replace_definition = replaceTableDefinitionOperation,
            .replace_definition_with_context = replaceTableDefinitionOperationWithContext,
            .restore_table = restoreTableOperation,
            .restore_table_with_context = restoreTableOperationWithContext,
            .drop_table = dropTableOperation,
            .drop_table_with_context = dropTableOperationWithContext,
            .update_schema = updateTableSchemaOperation,
            .mutate_schema_with_context = mutateTableSchemaOperation,
            .create_index = createTableIndexOperation,
            .drop_index = dropTableIndexOperation,
            .mutate_index_with_context = mutateTableIndexOperationWithContext,
            .put_enrichment = putTableEnrichmentOperation,
            .delete_enrichment = deleteTableEnrichmentOperation,
            .validate_split = validateTableSplitOperation,
            .request_split = requestTableSplitOperation,
            .validate_merge = validateTableMergeOperation,
            .request_merge = requestTableMergeOperation,
            .reseed_exact_cutover = reseedTableExactCutoverOperation,
        };
        return .{ .source = .{ .ptr = self, .vtable = &comptime vtable } };
    }

    fn createTableOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, request: tables_api.CreateTableRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.createTable(alloc, table_name, request);
    }

    fn createTableOperationWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, create_request: tables_api.CreateTableRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.createTableWithContext(alloc, request, table_name, create_request);
    }

    fn replaceTableDefinitionOperation(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.replaceTableDefinition(expected, replacement);
    }

    fn replaceTableDefinitionOperationWithContext(ptr: *anyopaque, request: operation.RequestContext, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !?metadata_api.CatalogMutationStamp {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        if (self.source.vtable.replace_table_definition_stamped_with_context) |replace|
            return try replace(self.source.ptr, request, expected, replacement);
        return self.source.replaceTableDefinitionStamped(expected, replacement);
    }

    fn restoreTableOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, request: table_operations.RestoreRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.restoreTable(alloc, table_name, request.location, request.connection, request.artifact_backup_id, &request.manifest);
    }

    fn restoreTableOperationWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, table_name: []const u8, request: table_operations.RestoreRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.restoreTableWithContext(alloc, context, table_name, request.location, request.connection, request.artifact_backup_id, &request.manifest);
    }

    fn dropTableOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.dropTable(alloc, table_name);
    }

    fn dropTableOperationWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.dropTableWithContext(alloc, request, table_name);
    }

    fn updateTableSchemaOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.updateSchema(alloc, table_name, schema_json);
    }

    fn mutateTableSchemaOperation(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables_api.SchemaMutationResult {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        if (self.source.vtable.mutate_schema_with_context) |mutate|
            return mutate(self.source.ptr, alloc, request, table_name, mode, body, expected_version);
        return self.source.mutateSchema(alloc, table_name, mode, body, expected_version);
    }

    fn createTableIndexOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.createIndex(alloc, table_name, index_name, index_json);
    }

    fn dropTableIndexOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.dropIndex(alloc, table_name, index_name);
    }

    fn mutateTableIndexOperationWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, index_name: []const u8, index_json: ?[]const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        if (self.source.vtable.mutate_index_with_context) |mutate|
            return mutate(self.source.ptr, alloc, request, table_name, index_name, index_json);
        if (index_json) |definition| return self.source.createIndex(alloc, table_name, index_name, definition);
        return self.source.dropIndex(alloc, table_name, index_name);
    }

    fn putTableEnrichmentOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.putArtifactEnrichment(alloc, table_name, enrichment_name, enrichment_json);
    }

    fn deleteTableEnrichmentOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.deleteArtifactEnrichment(alloc, table_name, enrichment_name);
    }

    fn validateTableSplitOperation(ptr: *anyopaque, table_name: []const u8, request: SplitRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return validateSplitRequestDocIdentity(self.source, table_name, request);
    }

    fn requestTableSplitOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, request: SplitRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.requestSplit(alloc, table_name, request);
    }

    fn validateTableMergeOperation(ptr: *anyopaque, table_name: []const u8, request: MergeRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return validateMergeRequestDocIdentity(self.source, table_name, request);
    }

    fn requestTableMergeOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, request: MergeRequest) !void {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.requestMerge(alloc, table_name, request);
    }

    fn reseedTableExactCutoverOperation(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
        const self: *MetadataHttpServer = @ptrCast(@alignCast(ptr));
        return self.source.reseedReplicationSourceExactCutover(alloc, table_name, source_ordinal);
    }

    fn requiredParam(ctx: *httpx.Context, name: []const u8) ![]const u8 {
        const value = ctx.param(name) orelse return error.InvalidArgument;
        if (value.len == 0) return error.InvalidArgument;
        return value;
    }

    fn metadataCreateTable(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        self.source.preflightTableMutationAuthority() catch |err| return metadataMutationError(ctx, err);
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        return self.executeMetadataCreateTable(ctx, requestContext(ctx), table_name, (try ctx.body()) orelse "");
    }

    pub fn registerTableDefinitionMutations(self: *MetadataHttpServer, server: *httpx.Server) !void {
        const path = routes.Routes.internal_tables_prefix ++ ":table_name";
        try server.post(
            path ++ routes.Routes.internal_table_replication_sources_infix ++ ":source_ordinal" ++ routes.Routes.internal_table_reseed_exact_cutover_suffix,
            httpx.Handler.bind(self, metadataReseedReplicationSourceExactCutover),
        );
        try server.put(path ++ routes.Routes.internal_table_definition_suffix, httpx.Handler.bind(self, metadataReplaceTableDefinition));
        try server.put(path ++ routes.Routes.internal_table_definition_stamped_suffix, httpx.Handler.bind(self, metadataReplaceTableDefinitionStamped));
        try server.put(path ++ routes.Routes.internal_table_schema_suffix, httpx.Handler.bind(self, metadataUpdateTableSchema));
        try server.postWithBodyLimit(
            path ++ routes.Routes.internal_table_schema_mutation_suffix,
            tables_api.max_table_create_body_bytes,
            httpx.Handler.bind(self, metadataMutateTableSchema),
        );
        const index_path = path ++ routes.Routes.internal_table_indexes_infix ++ ":index_name";
        try server.put(index_path, httpx.Handler.bind(self, metadataCreateTableIndex));
        try server.delete(index_path, httpx.Handler.bind(self, metadataDropTableIndex));
        const enrichment_path = path ++ routes.Routes.internal_table_enrichments_infix ++ ":enrichment_name";
        try server.put(enrichment_path, httpx.Handler.bind(self, metadataPutTableEnrichment));
        try server.delete(enrichment_path, httpx.Handler.bind(self, metadataDeleteTableEnrichment));
    }

    pub fn registerTableLifecycleMutations(self: *MetadataHttpServer, server: *httpx.Server) !void {
        try server.postWithBodyLimit(
            routes.Routes.internal_forwarded_table_mutation,
            max_forwarded_table_create_body_bytes,
            httpx.Handler.bind(self, metadataTableMutationForwarded),
        );
        const table_path = routes.Routes.internal_tables_prefix ++ ":table_name";
        try server.postWithBodyLimit(table_path, tables_api.max_table_create_body_bytes, httpx.Handler.bind(self, metadataCreateTable));
        try server.delete(table_path, httpx.Handler.bind(self, metadataDropTable));
    }

    fn metadataTableMutationForwarded(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const forwarding = (raft_mutation_forwarding.parseValues(
            ctx.header(routes.Routes.raft_mutation_remaining_ms_header),
            ctx.header(routes.Routes.raft_mutation_forwards_remaining_header),
            ctx.header(routes.Routes.raft_mutation_campaign_allowed_header),
            .{ .max_remaining_ms = 5_000, .max_forwards = 2 },
        ) catch return ctx.status(400).text("invalid raft mutation forwarding context")) orelse
            return ctx.status(400).text("missing raft mutation forwarding context");
        // Forwarded mutation endpoints require the complete routing context;
        // accepting a headerless request would bypass hop/deadline ownership.
        var forwarded_request = requestContext(ctx);
        forwarded_request.deadline_ns = platform_time.monotonicNs() +|
            @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms;
        try ctx.setHeader(
            routes.Routes.raft_mutation_outcome_header,
            routes.Routes.raft_mutation_outcome_not_proposed,
        );
        const body = (try ctx.body()) orelse "";
        validateForwardedCreateTableBodySize(body.len) catch
            return ctx.status(413).text("table mutation request too large");
        var forwarded = std.json.parseFromSlice(
            routes.ForwardedTableMutation,
            ctx.allocator,
            body,
            .{ .allocate = .alloc_always },
        ) catch return ctx.status(400).text("invalid forwarded table mutation");
        defer forwarded.deinit();
        if (forwarded.value.protocol_version != routes.Routes.table_mutation_protocol_version)
            return ctx.status(426).text("unsupported table mutation protocol");
        if (forwarded.value.kind == .drop_table) {
            tables_api.validateInternalTableMutationName(forwarded.value.table_name) catch
                return ctx.status(400).text("invalid table name");
        } else {
            tables_api.validateTableMutationName(forwarded.value.table_name) catch
                return ctx.status(400).text("invalid table name");
        }
        var create_request: ?tables_api.CreateTableRequest = null;
        defer if (create_request) |*request| request.deinit(ctx.allocator);
        switch (forwarded.value.kind) {
            .create_table => {
                const definition_json = forwarded.value.definition_json orelse
                    return ctx.status(400).text("missing create table definition");
                tables_api.validateTableCreateBodySize(definition_json.len) catch
                    return ctx.status(413).text("create table request too large");
                create_request = parseCreateTableRequest(ctx.allocator, definition_json) catch |err| switch (err) {
                    error.CreateTableShardCountOutOfRange => return ctx.status(400).text(tables_api.table_initial_ranges_error_message),
                    else => return ctx.status(400).text("invalid create table request"),
                };
            },
            .drop_table => if (forwarded.value.definition_json != null)
                return ctx.status(400).text("drop table definition must be absent"),
        }
        // Campaigning can disturb a healthy leader. Do it only after every
        // bounded, deterministic request validation has succeeded.
        self.source.preflightTableMutationAuthority() catch |err| {
            if (err != error.NotLeader or !forwarding.campaign_allowed)
                return metadataMutationError(ctx, err);
            self.source.recoverTableMutationAuthority(forwarding.remaining_ms) catch |recover_err|
                return metadataMutationError(ctx, recover_err);
        };
        try ctx.setHeader(
            routes.Routes.raft_mutation_outcome_header,
            routes.Routes.raft_mutation_outcome_unknown,
        );
        var response = switch (forwarded.value.kind) {
            .create_table => try self.executeMetadataCreateTableParsed(
                ctx,
                forwarded_request,
                forwarded.value.table_name,
                create_request.?,
            ),
            .drop_table => try self.executeMetadataDropTable(ctx, forwarded_request, forwarded.value.table_name),
        };
        if (response.status.code >= 200 and response.status.code < 300) {
            try response.headers.set(
                routes.Routes.raft_mutation_outcome_header,
                routes.Routes.raft_mutation_outcome_committed,
            );
        }
        return response;
    }

    fn executeMetadataCreateTable(
        self: *MetadataHttpServer,
        ctx: *httpx.Context,
        request_context: operation.RequestContext,
        table_name: []const u8,
        definition_json: []const u8,
    ) !httpx.Response {
        tables_api.validateTableCreateBodySize(definition_json.len) catch
            return ctx.status(413).text("create table request too large");
        var request = parseCreateTableRequest(ctx.allocator, definition_json) catch |err| switch (err) {
            error.CreateTableShardCountOutOfRange => return ctx.status(400).text(tables_api.table_initial_ranges_error_message),
            else => return ctx.status(400).text("invalid create table request"),
        };
        defer request.deinit(ctx.allocator);
        return self.executeMetadataCreateTableParsed(ctx, request_context, table_name, request);
    }

    fn executeMetadataCreateTableParsed(
        self: *MetadataHttpServer,
        ctx: *httpx.Context,
        request_context: operation.RequestContext,
        table_name: []const u8,
        request: tables_api.CreateTableRequest,
    ) !httpx.Response {
        self.tableOperations().create(ctx.allocator, request_context, table_name, request) catch |err| switch (err) {
            error.TableAlreadyExists => return ctx.status(409).text("table already exists"),
            error.InvalidCreateTableRequest, error.UnsupportedCreateTableRequest, error.InvalidArgument => return ctx.status(400).text("invalid create table request"),
            error.ManagedPrimaryKeyPolicyUnavailable => return ctx.status(501).text("managed primary key policies are unavailable on this server"),
            error.ObjectTablePlacementUnsupported => return ctx.status(400).text("object tables do not accept num_shards or replication sources"),
            error.ExternalTableReplicationSourcesUnsupported => return ctx.status(400).text(tables_api.external_table_replication_sources_error_message),
            error.InvalidTableStorageSettings, error.VectorStoreRequiresLocalSingleShardTable => return ctx.status(400).text("vector_store requires a fresh local single-shard standalone table without replication"),
            error.CreateTableShardCountOutOfRange => return ctx.status(400).text(tables_api.table_initial_ranges_error_message),
            error.UnsupportedOperation => return ctx.status(405).text("unsupported operation"),
            error.CreateTableRequestTooLarge => {
                try ctx.setHeader(
                    routes.Routes.raft_mutation_outcome_header,
                    routes.Routes.raft_mutation_outcome_not_proposed,
                );
                return ctx.status(413).text("create table request too large");
            },
            else => return metadataMutationError(ctx, err),
        };
        return ctx.status(201).text("created");
    }

    fn metadataReplaceTableDefinition(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        var parsed = std.json.parseFromSlice(ReplaceTableDefinitionRequest, ctx.allocator, (try ctx.body()) orelse "", .{ .allocate = .alloc_always }) catch
            return ctx.status(400).text("invalid table definition replacement");
        defer parsed.deinit();
        self.tableOperations().replaceDefinition(requestContext(ctx), table_name, parsed.value.expected, parsed.value.definition) catch |err| switch (err) {
            error.TableNameMismatch => return ctx.status(400).text("table definition name mismatch"),
            error.ExpectedTableNameMismatch => return ctx.status(400).text("expected table definition name mismatch"),
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.TableGenerationChanged => return ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject, error.UnsupportedOperation => return ctx.status(405).text("method not allowed"),
            else => return metadataMutationError(ctx, err),
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataReplaceTableDefinitionStamped(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        // Capability failure must occur before the legacy mutation is
        // admitted. A new client can then safely retry the stable v0.2 route
        // and treat the missing receipt as generic reconciliation ownership.
        if (self.source.vtable.replace_table_definition_stamped == null and self.source.vtable.replace_table_definition_stamped_with_context == null)
            return ctx.status(405).text("method not allowed");
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        var parsed = std.json.parseFromSlice(ReplaceTableDefinitionRequest, ctx.allocator, (try ctx.body()) orelse "", .{ .allocate = .alloc_always }) catch
            return ctx.status(400).text("invalid table definition replacement");
        defer parsed.deinit();
        const stamp = self.tableOperations().replaceDefinitionStamped(requestContext(ctx), table_name, parsed.value.expected, parsed.value.definition) catch |err| switch (err) {
            error.TableNameMismatch => return ctx.status(400).text("table definition name mismatch"),
            error.ExpectedTableNameMismatch => return ctx.status(400).text("expected table definition name mismatch"),
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.TableGenerationChanged => return ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject, error.UnsupportedOperation => return ctx.status(405).text("method not allowed"),
            else => return metadataMutationError(ctx, err),
        };
        const committed = stamp orelse return ctx.status(405).text("method not allowed");
        return ctx.status(202).json(committed);
    }

    fn metadataDropTable(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        self.source.preflightTableMutationAuthority() catch |err| return metadataMutationError(ctx, err);
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        return self.executeMetadataDropTable(ctx, requestContext(ctx), table_name);
    }

    fn executeMetadataDropTable(
        self: *MetadataHttpServer,
        ctx: *httpx.Context,
        request_context: operation.RequestContext,
        table_name: []const u8,
    ) !httpx.Response {
        var result = self.source.dropTableExactWithContext(
            ctx.allocator,
            request_context,
            table_name,
        ) catch |err| switch (err) {
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            // Both checks run in captureTableDropAdmission before submission.
            error.ConstraintRetirementRequired, error.ExtensionOwnedObject => {
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
                if (err == error.ConstraintRetirementRequired) {
                    try ctx.setHeader(routes.Routes.table_mutation_error_header, routes.Routes.table_mutation_error_constraint_retirement);
                    return ctx.status(409).text("constraint retirement required");
                }
                try ctx.setHeader(
                    routes.Routes.table_mutation_error_header,
                    routes.Routes.table_mutation_error_extension_owned,
                );
                return ctx.status(409).text("table is owned by an extension");
            },
            error.UnsupportedOperation => return ctx.status(405).text("unsupported operation"),
            else => return metadataMutationError(ctx, err),
        };
        defer result.deinit(ctx.allocator);
        return ctx.json(.{
            .table_id = result.table_id,
            .expected_transition_generation = result.expected_transition_generation,
            .cleanup = "replica_catalog_retirement_v1",
        });
    }

    fn metadataUpdateTableSchema(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        self.tableOperations().updateSchema(ctx.allocator, requestContext(ctx), table_name, (try ctx.body()) orelse "") catch |err| switch (err) {
            error.SchemaInUse => return ctx.status(409).text("prepared transactions still use the current storage mode; resolve them before changing it"),
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.TableGenerationChanged => return ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject => return ctx.status(405).text("method not allowed"),
            error.UnsupportedOperation => return ctx.status(405).text("unsupported operation"),
            error.InvalidSchemaUpdateRequest, error.InvalidCreateTableRequest => return ctx.status(400).text("invalid schema update request"),
            else => return metadataReadError(ctx, err),
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataMutateTableSchema(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const mode_text = ctx.header("X-Antfly-Schema-Mutation-Mode") orelse
            return ctx.status(400).text("missing schema mutation mode");
        const mode: tables_api.SchemaMutationMode = if (std.mem.eql(u8, mode_text, "replace"))
            .replace
        else if (std.mem.eql(u8, mode_text, "merge-patch"))
            .merge_patch
        else
            return ctx.status(400).text("invalid schema mutation mode");
        const expected_version: ?u32 = if (ctx.header("X-Antfly-Expected-Schema-Version")) |raw|
            std.fmt.parseUnsigned(u32, raw, 10) catch
                return ctx.status(400).text("invalid expected schema version")
        else
            null;

        var result = self.tableOperations().mutateSchema(
            ctx.allocator,
            requestContext(ctx),
            table_name,
            mode,
            (try ctx.body()) orelse "",
            expected_version,
        ) catch |err| switch (err) {
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.SchemaVersionChanged, error.TableGenerationChanged => return ctx.status(409).text("schema version changed"),
            error.ForeignKeyGenerationPublicationRequired => {
                try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
                try ctx.setHeader(routes.Routes.table_mutation_error_header, routes.Routes.table_mutation_error_fk_publication);
                return ctx.status(409).text("foreign key generation publication required");
            },
            error.SchemaInUse => return ctx.status(409).text("prepared transactions still use the current storage mode; resolve them before changing it"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject => return ctx.status(405).text("method not allowed"),
            error.UnsupportedOperation => return ctx.status(405).text("unsupported operation"),
            error.InvalidSchemaUpdateRequest, error.InvalidCreateTableRequest, error.SchemaVersionManagedByBackend => return ctx.status(400).text("invalid schema update request"),
            else => return metadataMutationError(ctx, err),
        };
        defer result.deinit(ctx.allocator);
        return ctx.json(.{ .version = result.version, .schema_json = result.schema_json });
    }

    fn metadataCreateTableIndex(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const index_name = requiredParam(ctx, "index_name") catch return ctx.status(400).text("invalid index name");
        self.tableOperations().createIndex(ctx.allocator, requestContext(ctx), table_name, index_name, (try ctx.body()) orelse "") catch |err| switch (err) {
            error.TableNotFound => return ctx.status(404).text("table not found"),
            error.TableGenerationChanged => return ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => return ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject => return ctx.status(405).text("method not allowed"),
            error.UnsupportedOperation => return ctx.status(405).text("unsupported operation"),
            error.InvalidTableIndexMetadata, error.InvalidCreateIndexRequest, error.UnsupportedCreateTableRequest => return ctx.status(400).text("unsupported index configuration"),
            else => return metadataMutationError(ctx, err),
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataDropTableIndex(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const index_name = requiredParam(ctx, "index_name") catch return ctx.status(400).text("invalid index name");
        self.tableOperations().dropIndex(ctx.allocator, requestContext(ctx), table_name, index_name) catch |err| {
            if (isArtifactDependencyConflict(err)) return artifactDependencyConflict(ctx);
            return switch (err) {
                error.TableNotFound, error.IndexNotFound => ctx.status(404).text("index not found"),
                error.TableGenerationChanged => ctx.status(409).text("table generation changed"),
                error.TableTransitionActive => ctx.status(409).text("table transition active"),
                error.ExtensionOwnedObject => ctx.status(405).text("method not allowed"),
                error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
                else => metadataMutationError(ctx, err),
            };
        };
        return ctx.status(204).text("");
    }

    fn decodedEnrichmentParams(ctx: *httpx.Context) !struct { table_name: []u8, enrichment_name: []u8 } {
        const raw_table = requiredParam(ctx, "table_name") catch return error.InvalidTableName;
        const table_name = http_route_helpers.decodePercentEncodedPathComponentAlloc(ctx.allocator, raw_table) catch |err| switch (err) {
            error.InvalidArgument => return error.InvalidTableName,
            else => return err,
        };
        errdefer ctx.allocator.free(table_name);
        const raw_enrichment = requiredParam(ctx, "enrichment_name") catch return error.InvalidEnrichmentName;
        return .{
            .table_name = table_name,
            .enrichment_name = http_route_helpers.decodePercentEncodedPathComponentAlloc(ctx.allocator, raw_enrichment) catch |err| switch (err) {
                error.InvalidArgument => return error.InvalidEnrichmentName,
                else => return err,
            },
        };
    }

    fn metadataPutTableEnrichment(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const params = decodedEnrichmentParams(ctx) catch |err| switch (err) {
            error.InvalidTableName => return ctx.status(400).text("invalid table name"),
            error.InvalidEnrichmentName => return ctx.status(400).text("invalid artifact enrichment name"),
            else => return err,
        };
        defer ctx.allocator.free(params.table_name);
        defer ctx.allocator.free(params.enrichment_name);
        self.tableOperations().putEnrichment(ctx.allocator, requestContext(ctx), params.table_name, params.enrichment_name, (try ctx.body()) orelse "") catch |err|
            return tableEnrichmentError(ctx, err, false);
        return ctx.status(202).text("accepted");
    }

    fn metadataDeleteTableEnrichment(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const params = decodedEnrichmentParams(ctx) catch |err| switch (err) {
            error.InvalidTableName => return ctx.status(400).text("invalid table name"),
            error.InvalidEnrichmentName => return ctx.status(400).text("invalid artifact enrichment name"),
            else => return err,
        };
        defer ctx.allocator.free(params.table_name);
        defer ctx.allocator.free(params.enrichment_name);
        self.tableOperations().deleteEnrichment(ctx.allocator, requestContext(ctx), params.table_name, params.enrichment_name) catch |err|
            return tableEnrichmentError(ctx, err, true);
        return ctx.status(204).text("");
    }

    fn tableEnrichmentError(ctx: *httpx.Context, err: anyerror, deleting: bool) !httpx.Response {
        if (deleting and isArtifactDependencyConflict(err)) return artifactDependencyConflict(ctx);
        return switch (err) {
            error.TableNotFound => ctx.status(404).text(if (deleting) "artifact enrichment not found" else "table not found"),
            error.EnrichmentNotFound => ctx.status(404).text(if (deleting) "artifact enrichment not found" else "table not found"),
            error.TableGenerationChanged => ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => ctx.status(409).text("table transition active"),
            error.ExtensionOwnedObject => ctx.status(405).text("method not allowed"),
            error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
            error.EnrichmentInUse => ctx.status(409).text("remove dependent dense indexes before changing embedding cardinality"),
            error.InvalidTableIndexMetadata, error.InvalidExtensionEnrichment, error.InvalidEnrichmentConfig, error.ConflictingEnrichmentConfig => ctx.status(400).text("unsupported artifact enrichment configuration"),
            else => metadataReadError(ctx, err),
        };
    }

    fn isArtifactDependencyConflict(err: anyerror) bool {
        return switch (err) {
            error.InvalidEnrichmentConfig,
            error.ConflictingEnrichmentConfig,
            error.MissingEmbeddingArtifactEnrichment,
            error.MissingEmbeddingArtifactProducer,
            error.InvalidEmbeddingArtifactProducer,
            error.EmbeddingArtifactDimensionRequired,
            error.ConflictingEmbeddingArtifactDimensions,
            => true,
            else => false,
        };
    }

    fn artifactDependencyConflict(ctx: *httpx.Context) !httpx.Response {
        try ctx.setHeader(
            routes.Routes.table_mutation_error_header,
            routes.Routes.table_mutation_error_artifact_dependency,
        );
        return ctx.status(409).text("artifact dependency prevents deletion");
    }

    fn metadataRestoreTable(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const table_name = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        var parsed = std.json.parseFromSlice(table_operations.RestoreRequest, ctx.allocator, (try ctx.body()) orelse "", .{ .allocate = .alloc_always }) catch
            return ctx.status(400).text("invalid restore request");
        defer parsed.deinit();
        self.tableOperations().restore(ctx.allocator, requestContext(ctx), table_name, parsed.value) catch |err| {
            if (backups_api.backupLocationErrorMessage(err)) |msg| return ctx.status(400).text(msg);
            return switch (err) {
                error.TableAlreadyExists => blk: {
                    try ctx.setHeader(routes.Routes.table_mutation_error_header, routes.Routes.table_restore_error_already_exists);
                    break :blk ctx.status(409).text("table already exists");
                },
                error.TableTransitionActive => blk: {
                    try ctx.setHeader(routes.Routes.table_mutation_error_header, routes.Routes.table_restore_error_transition_active);
                    break :blk ctx.status(409).text("table topology is changing; retry after the transition completes");
                },
                error.InvalidBackupRequest, error.UnsupportedBackupFormat, error.UnsupportedBackupMigrationState => ctx.status(400).text("invalid restore request"),
                error.InvalidTableTopologyMutation => ctx.status(400).text("backup manifest contains an invalid table topology"),
                error.MetadataTopologyCommandTooLarge => blk: {
                    try ctx.setHeader(
                        routes.Routes.raft_mutation_outcome_header,
                        routes.Routes.raft_mutation_outcome_not_proposed,
                    );
                    break :blk ctx.status(413).text("restore topology exceeds the 3 MiB metadata command limit; restore a backup with fewer shards");
                },
                error.BackupIntegrityMissing,
                error.BackupArtifactIntegrityMismatch,
                error.BackupArtifactMissing,
                error.BackupArtifactFormatMismatch,
                => ctx.status(400).text(backups_api.integrity_failure_message),
                error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
                else => metadataReadError(ctx, err),
            };
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataRequestTableSplit(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const raw_table = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const table_name = http_route_helpers.decodePercentEncodedPathComponentAlloc(ctx.allocator, raw_table) catch return ctx.status(400).text("invalid table name");
        defer ctx.allocator.free(table_name);
        const split_request = parseSplitRequest(ctx.allocator, (try ctx.body()) orelse "") catch
            return ctx.status(400).text("invalid split request");
        defer ctx.allocator.free(split_request.split_key);
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
        self.tableOperations().requestSplit(ctx.allocator, requestContext(ctx), table_name, split_request) catch |err| {
            if (metadata_authority.isRetryableError(err) or err == error.MetadataMutationOutcomeUnknown or err == error.MetadataMutationNotApplied)
                return metadataMutationError(ctx, err);
            if (err == error.MetadataProposalApplyTimeout)
                return metadataMutationError(ctx, error.MetadataMutationOutcomeUnknown);
            return switch (err) {
                error.TableNotFound, error.RangeNotFound => ctx.status(404).text("not found"),
                error.DocIdentityNamespaceMismatch => ctx.status(409).text("doc identity namespace mismatch"),
                error.SplitInProgress, error.ConflictingSplitTransition => ctx.status(409).text("split already in progress"),
                error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
                error.Canceled, error.DeadlineExceeded => metadataReadError(ctx, err),
                else => ctx.status(400).text("invalid split request"),
            };
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataRequestTableMerge(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const raw_table = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const table_name = http_route_helpers.decodePercentEncodedPathComponentAlloc(ctx.allocator, raw_table) catch return ctx.status(400).text("invalid table name");
        defer ctx.allocator.free(table_name);
        const merge_request = parseMergeRequest(ctx.allocator, (try ctx.body()) orelse "") catch
            return ctx.status(400).text("invalid merge request");
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
        self.tableOperations().requestMerge(ctx.allocator, requestContext(ctx), table_name, merge_request) catch |err| {
            if (metadata_authority.isRetryableError(err) or err == error.MetadataMutationOutcomeUnknown or err == error.MetadataMutationNotApplied)
                return metadataMutationError(ctx, err);
            if (err == error.MetadataProposalApplyTimeout)
                return metadataMutationError(ctx, error.MetadataMutationOutcomeUnknown);
            return switch (err) {
                error.TableNotFound, error.RangeNotFound => ctx.status(404).text("not found"),
                error.DocIdentityNamespaceMismatch => ctx.status(409).text("doc identity namespace mismatch"),
                error.ConflictingMergeTransition, error.TableTransitionActive => ctx.status(409).text("merge already in progress"),
                error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
                error.Canceled, error.DeadlineExceeded => metadataReadError(ctx, err),
                else => ctx.status(400).text("invalid merge request"),
            };
        };
        return ctx.status(202).text("accepted");
    }

    fn metadataReseedReplicationSourceExactCutover(self: *MetadataHttpServer, ctx: *httpx.Context) !httpx.Response {
        const raw_table = requiredParam(ctx, "table_name") catch return ctx.status(400).text("invalid table name");
        const table_name = http_route_helpers.decodePercentEncodedPathComponentAlloc(ctx.allocator, raw_table) catch return ctx.status(400).text("invalid table name");
        defer ctx.allocator.free(table_name);
        const raw_source_ordinal = requiredParam(ctx, "source_ordinal") catch return ctx.status(400).text("invalid replication source");
        const source_ordinal = std.fmt.parseInt(u32, raw_source_ordinal, 10) catch return ctx.status(400).text("invalid replication source");
        var result = self.tableOperations().reseedExactCutover(ctx.allocator, requestContext(ctx), table_name, source_ordinal) catch |err| return switch (err) {
            error.StoredDestinationAuthorizationRevoked => ctx.status(403).text("replication destination authorization revoked"),
            error.TableNotFound, error.UnknownReplicationSource => ctx.status(404).text("not found"),
            error.InvalidReplicationSourceConfig, error.UnsupportedReplicationSource => ctx.status(400).text("invalid replication source"),
            error.TableGenerationChanged => ctx.status(409).text("table generation changed"),
            error.TableTransitionActive => ctx.status(409).text("table transition active"),
            error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
            error.SourcePayloadStorageUnavailable => ctx.status(503).text("source payload storage unavailable"),
            else => metadataMutationError(ctx, err),
        };
        defer result.deinit(ctx.allocator);
        _ = ctx.status(202);
        return self.trackedJson(ctx, result);
    }
};

const InternalTableRestoreRequest = table_operations.RestoreRequest;

/// The ingress data node validates and content-binds the manifest using the
/// named connection. Metadata persists that authority identifier and exact
/// artifact identity without requiring backup credentials itself.
fn testInternalTableRestoreRequestBodyAlloc(
    alloc: std.mem.Allocator,
    backup_id: []const u8,
    table_name: []const u8,
    location: []const u8,
    connection: []const u8,
) ![]u8 {
    const manifest = backups_api.TableBackupManifest{
        .format = .native,
        .backup_id = backup_id,
        .table_name = table_name,
        .description = "test restore manifest",
        .schema_json = "",
        .read_schema_json = "",
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .shards = &.{.{
            .group_id = 7001,
            .start_key = "",
            .end_key = null,
            .snapshot_path = "artifacts/groups/7001",
            .artifact_size_bytes = 0,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        }},
    };
    return try std.json.Stringify.valueAlloc(alloc, InternalTableRestoreRequest{
        .backup_id = backup_id,
        .artifact_backup_id = backup_id,
        .location = location,
        .connection = connection,
        .manifest = manifest,
    }, .{});
}

fn parseSplitRequest(alloc: std.mem.Allocator, body: []const u8) !SplitRequest {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidSplitRequest,
    };
    const split_key = root.get("split_key") orelse return error.InvalidSplitRequest;
    if (split_key != .string) return error.InvalidSplitRequest;

    return .{
        .split_key = try alloc.dupe(u8, split_key.string),
        .source_group_id = if (root.get("source_group_id")) |value| try parseU64Field(value) else null,
        .destination_group_id = if (root.get("destination_group_id")) |value| try parseU64Field(value) else null,
        .transition_id = if (root.get("transition_id")) |value| try parseU64Field(value) else null,
    };
}

fn parseMergeRequest(alloc: std.mem.Allocator, body: []const u8) !MergeRequest {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidMergeRequest,
    };
    return .{
        .donor_group_id = try parseU64Field(root.get("donor_group_id") orelse return error.InvalidMergeRequest),
        .receiver_group_id = try parseU64Field(root.get("receiver_group_id") orelse return error.InvalidMergeRequest),
        .transition_id = if (root.get("transition_id")) |value| try parseU64Field(value) else null,
        .allow_doc_identity_reassignment = if (root.get("allow_doc_identity_reassignment")) |value| switch (value) {
            .bool => |flag| flag,
            else => return error.InvalidMergeRequest,
        } else false,
    };
}

fn parseCreateTableRequest(alloc: std.mem.Allocator, body: []const u8) !tables_api.CreateTableRequest {
    return try tables_api.parseStoredCreateTableRequest(alloc, body);
}

const RestoreMetadataSpec = struct {
    table: metadata_table_manager.TableRecord,
    ranges: []metadata_table_manager.RangeRecord,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        metadata_table_manager.freeTable(alloc, self.table);
        for (self.ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(self.ranges);
        self.* = undefined;
    }
};

fn loadRestoreMetadataSpec(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    location_uri: []const u8,
    connection: []const u8,
    artifact_backup_id: []const u8,
    manifest: *const backups_api.TableBackupManifest,
) !RestoreMetadataSpec {
    try backups_api.validateTableManifest(alloc, manifest, manifest.backup_id);
    if (manifest.artifact_integrity_mode != .declared)
        return error.BackupIntegrityMissing;
    if (!std.mem.eql(u8, manifest.table_name, table_name) and
        !(system_catalog.isRestoreTarget(table_name) catch false)) return error.InvalidBackupRequest;
    const table = backups_api.deriveRestoreTableRecord(alloc, table_name, location_uri, manifest) catch {
        return error.InvalidBackupRequest;
    };
    errdefer metadata_table_manager.freeTable(alloc, table);
    const ranges = try backups_api.deriveRestoreRanges(
        alloc,
        table.table_id,
        location_uri,
        connection,
        artifact_backup_id,
        manifest,
    );
    errdefer {
        for (ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(ranges);
    }
    return .{
        .table = table,
        .ranges = ranges,
    };
}

fn persistRestoreTableIntent(
    service_impl: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    table_name: []const u8,
    location_uri: []const u8,
    connection: []const u8,
    artifact_backup_id: []const u8,
    manifest: *const backups_api.TableBackupManifest,
) !void {
    var spec = try loadRestoreMetadataSpec(
        alloc,
        table_name,
        location_uri,
        connection,
        artifact_backup_id,
        manifest,
    );
    defer spec.deinit(alloc);

    try table_topology_mutations.restore(service_impl, alloc, request, spec.table, spec.ranges);
}

const ParsedGroupStatus = struct {
    group_id: u64,
    relocation_generation: ?u64 = null,
    raft_applied_index: ?u64 = null,
    raft_term: ?u64 = null,
    raft_membership_index: ?u64 = null,
    doc_count: ?u64 = null,
    disk_bytes: ?u64 = null,
    disk_bytes_known: ?bool = null,
    empty: ?bool = null,
    created_at_millis: ?u64 = null,
    updated_at_millis: ?u64 = null,
    observed_reallocation_request_id: ?u128 = null,
    local_leader: ?bool = null,
    local_voter: ?bool = null,
    voter_count: ?u16 = null,
    voter_set_known: ?bool = null,
    voter_set_fingerprint: ?metadata_table_manager.VoterSetFingerprint = null,
    joint_consensus: ?bool = null,
    transition_pending: ?bool = null,
    replay_required: ?bool = null,
    replay_caught_up: ?bool = null,
    cutover_ready: ?bool = null,
    reads_ready_after_cutover: ?bool = null,
};

const ParsedRuntimeIndexStatus = struct {
    name: ?[]const u8 = null,
    kind: ?[]const u8 = null,
    load_error: ?[]const u8 = null,
    doc_count: ?u64 = null,
    term_count: ?u64 = null,
    edge_count: ?u64 = null,
    graph_counts_pending: ?bool = null,
    graph_relation_drops: ?@import("antfly_local_sources").common_index_repair_status.GraphRelationDrops = null,
    node_count: ?u64 = null,
    root_node: ?u64 = null,
    publication_target_count: ?u64 = null,
    publication_target_ready: ?bool = null,
    serving_snapshot_ready: ?bool = null,
    coverage_produced_count: ?u64 = null,
    coverage_skipped_count: ?u64 = null,
    coverage_terminal_failed_count: ?u64 = null,
    coverage_generation: ?u64 = null,
    coverage_config_hash: ?u64 = null,
    coverage_identity_ready: ?bool = null,
    coverage_summary_ready: ?bool = null,
    backfill_active: ?bool = null,
    backfill_progress_millis: ?u16 = null,
    replay_applied_sequence: ?u64 = null,
    replay_target_sequence: ?u64 = null,
    capacity_blocked: ?bool = null,
    floor_shortfall_bytes: ?u64 = null,
    replay_catch_up_required: ?bool = null,
    dense_vector_projection_pending: ?bool = null,
    dense_native_storage_phase: ?metadata_table_manager.DenseNativeStoragePhase = null,
    embedding_activity_observed: ?bool = null,
    embedding_activity: ?ParsedRuntimeEmbeddingActivityStatus = null,
    source_replay: ?[]ParsedRuntimeIndexSourceReplayStatus = null,
    lifecycle_work_class: ?metadata_table_manager.IndexLifecycleWorkClass = null,
    repair_status: ?metadata_table_manager.IndexRepairStatus = null,
    repair_active_generation_serviceable: ?bool = null,
};

const ParsedRuntimeEmbeddingActivityStatus = struct {
    epoch: ?u64 = null,
    sample_sequence: ?u64 = null,
    phase: ?metadata_table_manager.RuntimeEmbeddingActivityStatusReport.Phase = null,
    chunks_created: ?u64 = null,
    embedding_batches_completed: ?u64 = null,
    embeddings_computed: ?u64 = null,
    active_batch_size: ?u64 = null,
    last_progress_at_ms: ?u64 = null,
};

const ParsedRuntimeIndexSourceReplayStatus = struct {
    artifact_name: ?[]const u8 = null,
    published_sequence: ?u64 = null,
    target_sequence: ?u64 = null,
    failed: ?bool = null,
    producer_complete: ?bool = null,
};

const ParsedRuntimeGroupStatus = struct {
    table_id: ?u64 = null,
    table_name: ?[]const u8 = null,
    group_id: ?u64 = null,
    store_id: ?u64 = null,
    node_id: ?u64 = null,
    updated_at_ns: ?u64 = null,
    source: ?[]const u8 = null,
    freshness: ?[]const u8 = null,
    topology_generation: ?u64 = null,
    lsm_root_generation: ?u64 = null,
    status_generation: ?u64 = null,
    target_observation_revision: ?u64 = null,
    target_observation_complete: ?bool = null,
    doc_count: ?u64 = null,
    disk_bytes: ?u64 = null,
    disk_bytes_known: ?bool = null,
    created_at_millis: ?u64 = null,
    index_count: ?u32 = null,
    enrichment: ?metadata_table_manager.RuntimeEnrichmentStatusReport = null,
    async_indexing_active: ?bool = null,
    async_startup_active: ?bool = null,
    async_dense_catch_up_active: ?bool = null,
    async_bulk_coalescing_active: ?bool = null,
    doc_identity: ?metadata_table_manager.RuntimeDocIdentityStatusReport = null,
    doc_set_planning: ?metadata_table_manager.RuntimeDocSetPlanningStatusReport = null,
    indexes: ?[]ParsedRuntimeIndexStatus = null,
};

fn parseStoreRecord(alloc: std.mem.Allocator, body: []const u8) !metadata_table_manager.StoreRecord {
    const Parsed = struct {
        store_id: u64,
        node_id: u64,
        reporter_incarnation: ?u64 = null,
        replica_root_incarnation: ?u128 = null,
        replica_root_public_key: ?[32]u8 = null,
        status_generation: ?u64 = null,
        artifact_sources_protocol_version: ?u16 = null,
        native_generation_restore_version: ?u16 = null,
        dense_native_storage_protocol_version: ?u16 = null,
        relational_topology_protocol_version: ?u16 = null,
        schema_reader: metadata_table_manager.SchemaReaderCapabilities = .{},
        api_url: ?[]const u8 = null,
        raft_url: ?[]const u8 = null,
        role: ?[]const u8 = null,
        health_class: ?[]const u8 = null,
        failure_domain: ?[]const u8 = null,
        live: ?bool = null,
        drain_requested: ?bool = null,
        capacity_bytes: ?u64 = null,
        available_bytes: ?u64 = null,
        lease_pressure: ?u32 = null,
        read_load: ?u32 = null,
        write_load: ?u32 = null,
        active_backfills: ?u32 = null,
        backfill_progress_millis: ?u16 = null,
        group_statuses: ?[]ParsedGroupStatus = null,
        runtime_statuses: ?[]ParsedRuntimeGroupStatus = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.store_id == 0 or parsed.value.node_id == 0) return error.InvalidNodeID;
    if (!parsed.value.schema_reader.validForReporter(parsed.value.reporter_incarnation orelse 0)) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.reporterFenceValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.status_generation orelse 0,
    )) return error.InvalidStoreReporterFence;
    if ((parsed.value.replica_root_incarnation orelse 0) != 0 and (parsed.value.reporter_incarnation orelse 0) == 0)
        return error.InvalidStoreReporterFence;
    if (parsed.value.replica_root_public_key) |public_key| {
        // StoreRecord's default zero key is serialized by the data client.
        // It is the wire representation of an unsigned root, not a signing
        // claim; a nonzero key still requires a fenced physical root.
        if ((!std.mem.allEqual(u8, &public_key, 0) and
            (parsed.value.replica_root_incarnation orelse 0) == 0) or
            (parsed.value.reporter_incarnation orelse 0) == 0) return error.InvalidStoreReporterFence;
    }
    if (!metadata_table_manager.artifactSourcesProtocolValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.artifact_sources_protocol_version orelse 0,
    )) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.denseNativeStorageProtocolValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.dense_native_storage_protocol_version orelse 0,
    )) return error.InvalidStoreReporterFence;
    const group_statuses = try cloneParsedGroupStatuses(alloc, parsed.value.group_statuses orelse &.{});
    errdefer metadata_table_manager.freeGroupStatuses(alloc, group_statuses);
    const runtime_statuses = try cloneParsedRuntimeGroupStatuses(alloc, parsed.value.runtime_statuses orelse &.{});
    errdefer metadata_table_manager.freeRuntimeGroupStatusReports(alloc, runtime_statuses);
    if ((parsed.value.relational_topology_protocol_version orelse 0) > metadata_table_manager.relational_topology_protocol_version or
        ((parsed.value.relational_topology_protocol_version orelse 0) != 0 and (parsed.value.reporter_incarnation orelse 0) == 0)) return error.InvalidStoreReporterFence;
    return .{
        .store_id = parsed.value.store_id,
        .node_id = parsed.value.node_id,
        .reporter_incarnation = parsed.value.reporter_incarnation orelse 0,
        .replica_root_incarnation = parsed.value.replica_root_incarnation orelse 0,
        .replica_root_public_key = parsed.value.replica_root_public_key orelse @splat(0),
        .status_generation = parsed.value.status_generation orelse 0,
        .artifact_sources_protocol_version = parsed.value.artifact_sources_protocol_version orelse 0,
        .native_generation_restore_version = parsed.value.native_generation_restore_version orelse 0,
        .dense_native_storage_protocol_version = parsed.value.dense_native_storage_protocol_version orelse 0,
        .relational_topology_protocol_version = parsed.value.relational_topology_protocol_version orelse 0,
        .schema_reader = parsed.value.schema_reader,
        .api_url = try alloc.dupe(u8, parsed.value.api_url orelse ""),
        .raft_url = try alloc.dupe(u8, parsed.value.raft_url orelse ""),
        .role = try alloc.dupe(u8, parsed.value.role orelse "data"),
        .health_class = try alloc.dupe(u8, parsed.value.health_class orelse "healthy"),
        .failure_domain = try alloc.dupe(u8, parsed.value.failure_domain orelse ""),
        .live = parsed.value.live orelse true,
        .drain_requested = parsed.value.drain_requested orelse false,
        .capacity_bytes = parsed.value.capacity_bytes orelse 0,
        .available_bytes = parsed.value.available_bytes orelse 0,
        .lease_pressure = parsed.value.lease_pressure orelse 0,
        .read_load = parsed.value.read_load orelse 0,
        .write_load = parsed.value.write_load orelse 0,
        .active_backfills = parsed.value.active_backfills orelse 0,
        .backfill_progress_millis = parsed.value.backfill_progress_millis orelse 1000,
        .group_statuses = group_statuses,
        .runtime_statuses = runtime_statuses,
    };
}

fn parseNodeRecord(alloc: std.mem.Allocator, body: []const u8) !metadata_table_manager.NodeRecord {
    const Parsed = struct {
        node_id: u64,
        role: ?[]const u8 = null,
        lifecycle: ?[]const u8 = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.node_id == 0) return error.InvalidNodeID;
    if (parsed.value.lifecycle) |lifecycle| {
        if (!metadata_table_manager.nodeLifecycleActive(lifecycle)) return error.InvalidNodeLifecycle;
    }
    const role = try alloc.dupe(u8, parsed.value.role orelse "data");
    errdefer alloc.free(role);
    return .{
        .node_id = parsed.value.node_id,
        .role = role,
        .lifecycle = try alloc.dupe(u8, parsed.value.lifecycle orelse metadata_table_manager.node_lifecycle_active),
    };
}

fn parseNodeRegistrationIncludesStore(alloc: std.mem.Allocator, body: []const u8) !bool {
    const Parsed = struct {
        store_id: ?u64 = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    return parsed.value.store_id != null;
}

fn parseNodeShutdownRequest(alloc: std.mem.Allocator, body: []const u8) !void {
    if (body.len == 0) return;
    const Parsed = struct {
        type: ?[]const u8 = null,
        reason: ?[]const u8 = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.type) |shutdown_type| {
        if (!std.mem.eql(u8, shutdown_type, "remove")) return error.UnsupportedNodeShutdownType;
    }
}

fn parseNodeStatusReport(alloc: std.mem.Allocator, body: []const u8, node_id: u64) !metadata_table_manager.StoreStatusReport {
    const Parsed = struct {
        store_id: ?u64 = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.store_id) |store_id| {
        if (store_id != node_id) return error.NodeStatusStoreMismatch;
        return try parseStoreStatusReport(alloc, body);
    }

    const report = try parseStoreStatusReportWithDefaultStoreID(alloc, body, node_id);
    errdefer freeStoreStatusReport(alloc, report);
    return report;
}

fn parseStoreStatusReport(alloc: std.mem.Allocator, body: []const u8) !metadata_table_manager.StoreStatusReport {
    return try parseStoreStatusReportWithDefaultStoreID(alloc, body, null);
}

fn parseStoreStatusReportWithDefaultStoreID(alloc: std.mem.Allocator, body: []const u8, default_store_id: ?u64) !metadata_table_manager.StoreStatusReport {
    const Parsed = struct {
        store_id: ?u64 = null,
        embedding_activity_protocol_version: ?u16 = null,
        embedding_activity_sequence: ?u64 = null,
        reporter_incarnation: ?u64 = null,
        status_generation: ?u64 = null,
        artifact_sources_protocol_version: ?u16 = null,
        dense_native_storage_protocol_version: ?u16 = null,
        relational_topology_protocol_version: ?u16 = null,
        schema_reader: metadata_table_manager.SchemaReaderCapabilities = .{},
        live: ?bool = null,
        health_class: ?[]const u8 = null,
        capacity_bytes: ?u64 = null,
        available_bytes: ?u64 = null,
        lease_pressure: ?u32 = null,
        read_load: ?u32 = null,
        write_load: ?u32 = null,
        active_backfills: ?u32 = null,
        backfill_progress_millis: ?u16 = null,
        group_statuses: ?[]ParsedGroupStatus = null,
        runtime_statuses: ?[]ParsedRuntimeGroupStatus = null,
    };

    const parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (!parsed.value.schema_reader.validForReporter(parsed.value.reporter_incarnation orelse 0)) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.reporterFenceValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.status_generation orelse 0,
    )) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.embeddingActivityReportValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.embedding_activity_protocol_version orelse 0,
        parsed.value.embedding_activity_sequence orelse 0,
    )) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.artifactSourcesProtocolValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.artifact_sources_protocol_version orelse 0,
    )) return error.InvalidStoreReporterFence;
    if (!metadata_table_manager.denseNativeStorageProtocolValid(
        parsed.value.reporter_incarnation orelse 0,
        parsed.value.dense_native_storage_protocol_version orelse 0,
    )) return error.InvalidStoreReporterFence;
    const group_statuses = try cloneParsedGroupStatuses(alloc, parsed.value.group_statuses orelse &.{});
    errdefer metadata_table_manager.freeGroupStatuses(alloc, group_statuses);
    const runtime_statuses = try cloneParsedRuntimeGroupStatuses(alloc, parsed.value.runtime_statuses orelse &.{});
    errdefer metadata_table_manager.freeRuntimeGroupStatusReports(alloc, runtime_statuses);
    if (!metadata_table_manager.embeddingActivitySamplesValid(
        parsed.value.embedding_activity_protocol_version orelse 0,
        runtime_statuses,
    )) return error.InvalidStoreReporterFence;
    const store_id = parsed.value.store_id orelse default_store_id orelse return error.MissingStoreID;
    if (store_id == 0) return error.InvalidNodeID;
    if ((parsed.value.relational_topology_protocol_version orelse 0) > metadata_table_manager.relational_topology_protocol_version or
        ((parsed.value.relational_topology_protocol_version orelse 0) != 0 and (parsed.value.reporter_incarnation orelse 0) == 0)) return error.InvalidStoreReporterFence;
    return .{
        .store_id = store_id,
        .embedding_activity_protocol_version = parsed.value.embedding_activity_protocol_version orelse 0,
        .embedding_activity_sequence = parsed.value.embedding_activity_sequence orelse 0,
        .reporter_incarnation = parsed.value.reporter_incarnation orelse 0,
        .status_generation = parsed.value.status_generation orelse 0,
        .artifact_sources_protocol_version = parsed.value.artifact_sources_protocol_version orelse 0,
        .dense_native_storage_protocol_version = parsed.value.dense_native_storage_protocol_version orelse 0,
        .relational_topology_protocol_version = parsed.value.relational_topology_protocol_version orelse 0,
        .schema_reader = parsed.value.schema_reader,
        .live = parsed.value.live orelse true,
        .health_class = try alloc.dupe(u8, parsed.value.health_class orelse "healthy"),
        .capacity_bytes = parsed.value.capacity_bytes orelse 0,
        .available_bytes = parsed.value.available_bytes orelse 0,
        .lease_pressure = parsed.value.lease_pressure orelse 0,
        .read_load = parsed.value.read_load orelse 0,
        .write_load = parsed.value.write_load orelse 0,
        .active_backfills = parsed.value.active_backfills orelse 0,
        .backfill_progress_millis = parsed.value.backfill_progress_millis orelse 1000,
        .group_statuses = group_statuses,
        .runtime_statuses = runtime_statuses,
    };
}

fn cloneParsedGroupStatuses(
    alloc: std.mem.Allocator,
    parsed_group_statuses: anytype,
) ![]metadata_table_manager.GroupStatusReport {
    const out = try alloc.alloc(metadata_table_manager.GroupStatusReport, parsed_group_statuses.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| metadata_table_manager.freeGroupStatus(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (parsed_group_statuses, 0..) |parsed, i| {
        out[i] = .{
            .group_id = parsed.group_id,
            .relocation_generation = parsed.relocation_generation orelse 0,
            .raft_applied_index = parsed.raft_applied_index orelse 0,
            .raft_term = parsed.raft_term orelse 0,
            .raft_membership_index = parsed.raft_membership_index orelse 0,
            .doc_count = parsed.doc_count orelse 0,
            .disk_bytes = parsed.disk_bytes orelse 0,
            .disk_bytes_known = parsed.disk_bytes_known orelse false,
            .empty = parsed.empty orelse true,
            .created_at_millis = parsed.created_at_millis orelse 0,
            .updated_at_millis = parsed.updated_at_millis orelse 0,
            .observed_reallocation_request_id = parsed.observed_reallocation_request_id orelse 0,
            .local_leader = parsed.local_leader orelse false,
            .local_voter = parsed.local_voter orelse false,
            .voter_count = parsed.voter_count orelse 0,
            .voter_set_known = parsed.voter_set_known orelse false,
            .voter_set_fingerprint = parsed.voter_set_fingerprint orelse @as([metadata_table_manager.voter_set_fingerprint_len]u8, @splat(0)),
            .joint_consensus = parsed.joint_consensus orelse false,
            .transition_pending = parsed.transition_pending orelse false,
            .replay_required = parsed.replay_required orelse false,
            .replay_caught_up = parsed.replay_caught_up orelse false,
            .cutover_ready = parsed.cutover_ready orelse false,
            .reads_ready_after_cutover = parsed.reads_ready_after_cutover orelse false,
        };
        initialized += 1;
    }
    return out;
}

fn cloneParsedRuntimeGroupStatuses(
    alloc: std.mem.Allocator,
    parsed_runtime_statuses: []const ParsedRuntimeGroupStatus,
) ![]metadata_table_manager.RuntimeGroupStatusReport {
    const out = try alloc.alloc(metadata_table_manager.RuntimeGroupStatusReport, parsed_runtime_statuses.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| metadata_table_manager.freeRuntimeGroupStatusReport(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (parsed_runtime_statuses, 0..) |parsed, i| {
        out[i] = try cloneParsedRuntimeGroupStatus(alloc, parsed);
        initialized += 1;
    }
    return out;
}

fn cloneParsedRuntimeGroupStatus(
    alloc: std.mem.Allocator,
    parsed: ParsedRuntimeGroupStatus,
) !metadata_table_manager.RuntimeGroupStatusReport {
    const indexes = try cloneParsedRuntimeIndexStatuses(alloc, parsed.indexes orelse &.{});
    errdefer metadata_table_manager.freeRuntimeIndexStatusReports(alloc, indexes);
    const table_name = try alloc.dupe(u8, parsed.table_name orelse "");
    errdefer alloc.free(table_name);
    const source = try alloc.dupe(u8, parsed.source orelse "unknown");
    errdefer alloc.free(source);
    const freshness = try alloc.dupe(u8, parsed.freshness orelse "unknown");
    errdefer alloc.free(freshness);
    const enrichment = try metadata_table_manager.cloneRuntimeEnrichmentStatusReport(
        alloc,
        parsed.enrichment orelse metadata_table_manager.RuntimeEnrichmentStatusReport{},
    );
    errdefer metadata_table_manager.freeRuntimeEnrichmentStatusReport(alloc, enrichment);
    return .{
        .table_id = parsed.table_id orelse 0,
        .table_name = table_name,
        .group_id = parsed.group_id orelse 0,
        .store_id = parsed.store_id orelse 0,
        .node_id = parsed.node_id orelse 0,
        .updated_at_ns = parsed.updated_at_ns orelse 0,
        .source = source,
        .freshness = freshness,
        .topology_generation = parsed.topology_generation orelse 0,
        .lsm_root_generation = parsed.lsm_root_generation orelse 0,
        .status_generation = parsed.status_generation orelse 0,
        .target_observation_revision = parsed.target_observation_revision orelse 0,
        // v0.2.0 reporters predate this field and their v12 profile carries
        // the historical converged interpretation. Current reporters send an
        // explicit false whenever the commit watermark is pending.
        .target_observation_complete = parsed.target_observation_complete orelse true,
        .doc_count = parsed.doc_count orelse 0,
        .disk_bytes = parsed.disk_bytes orelse 0,
        .disk_bytes_known = parsed.disk_bytes_known orelse false,
        .created_at_millis = parsed.created_at_millis orelse 0,
        .index_count = parsed.index_count orelse @intCast(indexes.len),
        .enrichment = enrichment,
        .async_indexing_active = parsed.async_indexing_active orelse false,
        .async_startup_active = parsed.async_startup_active orelse (parsed.async_indexing_active orelse false),
        .async_dense_catch_up_active = parsed.async_dense_catch_up_active orelse (parsed.async_indexing_active orelse false),
        .async_bulk_coalescing_active = parsed.async_bulk_coalescing_active orelse (parsed.async_indexing_active orelse false),
        .doc_identity = parsed.doc_identity orelse .{},
        .doc_set_planning = parsed.doc_set_planning orelse .{},
        .indexes = indexes,
    };
}

fn cloneParsedRuntimeIndexStatuses(
    alloc: std.mem.Allocator,
    parsed_indexes: []const ParsedRuntimeIndexStatus,
) ![]metadata_table_manager.RuntimeIndexStatusReport {
    const out = try alloc.alloc(metadata_table_manager.RuntimeIndexStatusReport, parsed_indexes.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| metadata_table_manager.freeRuntimeIndexStatusReport(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (parsed_indexes, 0..) |parsed, i| {
        out[i] = try cloneParsedRuntimeIndexStatus(alloc, parsed);
        initialized += 1;
    }
    return out;
}

fn cloneParsedRuntimeIndexStatus(
    alloc: std.mem.Allocator,
    parsed: ParsedRuntimeIndexStatus,
) !metadata_table_manager.RuntimeIndexStatusReport {
    const lifecycle_work_class = parsed.lifecycle_work_class orelse .none;
    if ((parsed.repair_status != null) != (lifecycle_work_class == .repair))
        return error.InvalidRuntimeStatus;
    const name = try alloc.dupe(u8, parsed.name orelse "");
    errdefer alloc.free(name);
    const kind = try alloc.dupe(u8, parsed.kind orelse "");
    errdefer alloc.free(kind);
    const load_error = if (parsed.load_error) |value| try alloc.dupe(u8, value) else null;
    errdefer if (load_error) |value| alloc.free(value);
    const parsed_sources = parsed.source_replay orelse &.{};
    const source_replay = try alloc.alloc(metadata_table_manager.RuntimeIndexSourceReplayStatusReport, parsed_sources.len);
    var source_count: usize = 0;
    errdefer {
        for (source_replay[0..source_count]) |source| alloc.free(source.artifact_name);
        if (source_replay.len > 0) alloc.free(source_replay);
    }
    for (parsed_sources, 0..) |source, i| {
        const artifact_name = source.artifact_name orelse return error.InvalidRuntimeStatus;
        if (artifact_name.len == 0) return error.InvalidRuntimeStatus;
        source_replay[i] = .{
            .artifact_name = try alloc.dupe(u8, artifact_name),
            .published_sequence = source.published_sequence orelse 0,
            .target_sequence = source.target_sequence orelse 0,
            .failed = source.failed orelse false,
            .producer_complete = source.producer_complete orelse false,
        };
        source_count += 1;
    }
    return .{
        .name = name,
        .kind = kind,
        .load_error = load_error,
        .doc_count = parsed.doc_count orelse 0,
        .term_count = parsed.term_count orelse 0,
        .edge_count = parsed.edge_count orelse 0,
        .graph_counts_pending = parsed.graph_counts_pending orelse false,
        .graph_relation_drops = parsed.graph_relation_drops orelse .{},
        .node_count = parsed.node_count orelse 0,
        .root_node = parsed.root_node orelse 0,
        .publication_target_count = parsed.publication_target_count orelse 0,
        .publication_target_ready = parsed.publication_target_ready orelse false,
        .serving_snapshot_ready = parsed.serving_snapshot_ready orelse false,
        .coverage_produced_count = parsed.coverage_produced_count orelse 0,
        .coverage_skipped_count = parsed.coverage_skipped_count orelse 0,
        .coverage_terminal_failed_count = parsed.coverage_terminal_failed_count orelse 0,
        .coverage_generation = parsed.coverage_generation orelse 0,
        .coverage_config_hash = parsed.coverage_config_hash orelse 0,
        .coverage_identity_ready = parsed.coverage_identity_ready orelse false,
        .coverage_summary_ready = parsed.coverage_summary_ready orelse false,
        .backfill_active = parsed.backfill_active orelse false,
        .backfill_progress_millis = parsed.backfill_progress_millis orelse 0,
        .replay_applied_sequence = parsed.replay_applied_sequence orelse 0,
        .replay_target_sequence = parsed.replay_target_sequence orelse 0,
        .capacity_blocked = parsed.capacity_blocked orelse false,
        .floor_shortfall_bytes = parsed.floor_shortfall_bytes,
        .replay_catch_up_required = parsed.replay_catch_up_required orelse false,
        .dense_vector_projection_pending = parsed.dense_vector_projection_pending orelse false,
        .dense_native_storage_phase = parsed.dense_native_storage_phase orelse .legacy,
        .embedding_activity_observed = parsed.embedding_activity_observed orelse false,
        .embedding_activity = if (parsed.embedding_activity) |activity| .{
            .epoch = activity.epoch orelse 0,
            .sample_sequence = activity.sample_sequence orelse 0,
            .phase = activity.phase orelse .idle,
            .chunks_created = activity.chunks_created orelse 0,
            .embedding_batches_completed = activity.embedding_batches_completed orelse 0,
            .embeddings_computed = activity.embeddings_computed orelse 0,
            .active_batch_size = activity.active_batch_size orelse 0,
            .last_progress_at_ms = activity.last_progress_at_ms orelse 0,
        } else .{},
        .source_replay = source_replay,
        .lifecycle_work_class = lifecycle_work_class,
        .repair_status = parsed.repair_status,
        .repair_active_generation_serviceable = parsed.repair_status != null and
            (parsed.repair_active_generation_serviceable orelse false),
    };
}

test "metadata status JSON preserves compact managed index admission state" {
    const alloc = std.testing.allocator;
    const report = try parseStoreStatusReport(alloc,
        \\{"store_id":20,"reporter_incarnation":77,"embedding_activity_protocol_version":2,"embedding_activity_sequence":3,"runtime_statuses":[{"group_id":10,"indexes":[{"name":"thumbnail","kind":"dense_vector","publication_target_count":2500,"publication_target_ready":true,"serving_snapshot_ready":true,"embedding_activity_observed":true,"embedding_activity":{"epoch":7,"sample_sequence":2,"phase":"waiting_retry","chunks_created":9,"embedding_batches_completed":2,"embeddings_computed":8,"active_batch_size":4,"last_progress_at_ms":1787990400000},"lifecycle_work_class":"repair","repair_status":"waiting","repair_active_generation_serviceable":true,"dense_vector_projection_pending":true,"dense_native_storage_phase":"native_validating"},{"name":"legacy","kind":"full_text","repair_active_generation_serviceable":true},{"name":"mixed_version","coverage_generation":7,"coverage_config_hash":8}]}]}
    );
    defer freeStoreStatusReport(alloc, report);

    try std.testing.expectEqual(@as(usize, 1), report.runtime_statuses.len);
    const indexes = report.runtime_statuses[0].indexes;
    try std.testing.expectEqual(@as(usize, 3), indexes.len);
    try std.testing.expectEqual(metadata_table_manager.IndexRepairStatus.waiting, indexes[0].repair_status.?);
    try std.testing.expect(indexes[0].repair_active_generation_serviceable);
    try std.testing.expect(indexes[0].dense_vector_projection_pending);
    try std.testing.expectEqual(metadata_table_manager.DenseNativeStoragePhase.native_validating, indexes[0].dense_native_storage_phase);
    try std.testing.expect(indexes[0].publication_target_ready);
    try std.testing.expectEqual(@as(u64, 2500), indexes[0].publication_target_count);
    try std.testing.expect(indexes[0].serving_snapshot_ready);
    try std.testing.expect(indexes[0].embedding_activity_observed);
    try std.testing.expectEqual(@as(u64, 7), indexes[0].embedding_activity.epoch);
    try std.testing.expectEqual(@as(u64, 2), indexes[0].embedding_activity.sample_sequence);
    try std.testing.expectEqual(@as(u64, 8), indexes[0].embedding_activity.embeddings_computed);
    try std.testing.expectEqual(metadata_table_manager.RuntimeEmbeddingActivityStatusReport.Phase.waiting_retry, indexes[0].embedding_activity.phase);
    // Proof without a repair lifecycle is not actionable and must not survive
    // normalization from a malformed or mixed-version producer.
    try std.testing.expect(indexes[1].repair_status == null);
    try std.testing.expect(!indexes[1].repair_active_generation_serviceable);
    try std.testing.expect(!indexes[1].dense_vector_projection_pending);
    try std.testing.expectEqual(metadata_table_manager.DenseNativeStoragePhase.legacy, indexes[1].dense_native_storage_phase);
    // A mixed-version producer can omit both fields. Preserve that absence as
    // an incomplete identity so it cannot authorize repair-state deletion.
    try std.testing.expectEqualStrings("", indexes[2].kind);
    try std.testing.expect(!indexes[2].coverage_identity_ready);
}

test "system catalog schema reader admission rejects incomplete unknown and unfenced capabilities" {
    const alloc = std.testing.allocator;
    const readers = @import("antfly_local_sources").common_schema_readers;
    const future_semantic = try std.json.Stringify.valueAlloc(alloc, .{ .store_id = 20, .node_id = 20, .reporter_incarnation = 77, .schema_reader = .{ .semantic_ceiling = readers.current_semantic_version + 1, .encoding_ceiling = readers.current_encoding_version } }, .{});
    defer alloc.free(future_semantic);
    const future_encoding = try std.json.Stringify.valueAlloc(alloc, .{ .store_id = 20, .node_id = 20, .reporter_incarnation = 77, .schema_reader = .{ .semantic_ceiling = readers.current_semantic_version, .encoding_ceiling = readers.current_encoding_version + 1 } }, .{});
    defer alloc.free(future_encoding);
    const json =
        \\{"store_id":20,"node_id":20,"reporter_incarnation":77,"schema_reader":{"semantic_ceiling":30,"encoding_ceiling":31}}
    ;
    const registration = try parseStoreRecord(alloc, json);
    defer metadata_table_manager.freeStore(alloc, registration);
    const heartbeat = try parseStoreStatusReport(alloc, json);
    defer freeStoreStatusReport(alloc, heartbeat);
    try std.testing.expectEqual(@as(u32, 30), registration.schema_reader.semantic_ceiling);
    try std.testing.expectEqual(@as(u32, 31), registration.schema_reader.encoding_ceiling);
    try std.testing.expectEqualDeep(registration.schema_reader, heartbeat.schema_reader);
    try std.testing.expectEqual(@as(u16, 0), registration.relational_topology_protocol_version);
    const invalid = [_][]const u8{
        \\{"store_id":20,"node_id":20,"schema_reader":{"semantic_ceiling":30,"encoding_ceiling":31}}
        ,
        \\{"store_id":20,"node_id":20,"reporter_incarnation":77,"schema_reader":{"semantic_ceiling":30}}
        ,
        future_semantic,
        future_encoding,
    };
    for (invalid) |body| {
        try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreRecord(alloc, body));
        try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreStatusReport(alloc, body));
    }
    const legacy = try parseStoreRecord(alloc,
        \\{"store_id":20,"node_id":20}
    );
    defer metadata_table_manager.freeStore(alloc, legacy);
    try std.testing.expect(!legacy.schema_reader.known());
}

test "relational topology admission JSON preserves capability in registrations and heartbeats" {
    const alloc = std.testing.allocator;
    for ([_]u16{ metadata_table_manager.coordinated_integrity_protocol_version, metadata_table_manager.query_population_protocol_version }) |version| {
        const json = try std.fmt.allocPrint(alloc, "{{\"store_id\":20,\"node_id\":20,\"reporter_incarnation\":77,\"relational_topology_protocol_version\":{d}}}", .{version});
        defer alloc.free(json);
        const registration = try parseStoreRecord(alloc, json);
        defer metadata_table_manager.freeStore(alloc, registration);
        try std.testing.expectEqual(version, registration.relational_topology_protocol_version);
        const heartbeat = try parseStoreStatusReport(alloc, json);
        defer freeStoreStatusReport(alloc, heartbeat);
        try std.testing.expectEqual(version, heartbeat.relational_topology_protocol_version);
    }
    try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreRecord(alloc, "{\"store_id\":20,\"node_id\":20,\"relational_topology_protocol_version\":2}"));
    const future = try std.fmt.allocPrint(alloc, "{{\"store_id\":20,\"reporter_incarnation\":77,\"relational_topology_protocol_version\":{d}}}", .{metadata_table_manager.relational_topology_protocol_version + 1});
    defer alloc.free(future);
    try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreStatusReport(alloc, future));
}

test "store registration preserves physical replica root identity" {
    const alloc = std.testing.allocator;
    const registration = try parseStoreRecord(alloc,
        \\{"store_id":20,"node_id":20,"reporter_incarnation":77,"replica_root_incarnation":340282366920938463463374607431768211455}
    );
    defer metadata_table_manager.freeStore(alloc, registration);
    try std.testing.expectEqual(std.math.maxInt(u128), registration.replica_root_incarnation);
    try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreRecord(alloc,
        \\{"store_id":20,"node_id":20,"replica_root_incarnation":42}
    ));
    const signing_json = try std.json.Stringify.valueAlloc(alloc, .{
        .store_id = @as(u64, 20),
        .node_id = @as(u64, 20),
        .reporter_incarnation = @as(u64, 77),
        .replica_root_incarnation = @as(u128, 42),
        .replica_root_public_key = @as([32]u8, @splat(7)),
    }, .{});
    defer alloc.free(signing_json);
    const signing = try parseStoreRecord(alloc, signing_json);
    defer metadata_table_manager.freeStore(alloc, signing);
    try std.testing.expectEqualSlices(u8, &(@as([32]u8, @splat(7))), &signing.replica_root_public_key);
    const invalid_signing_json = try std.json.Stringify.valueAlloc(alloc, .{
        .store_id = @as(u64, 20),
        .node_id = @as(u64, 20),
        .reporter_incarnation = @as(u64, 77),
        .replica_root_public_key = @as([32]u8, @splat(7)),
    }, .{});
    defer alloc.free(invalid_signing_json);
    try std.testing.expectError(error.InvalidStoreReporterFence, parseStoreRecord(alloc, invalid_signing_json));
    const unenrolled_json = try std.json.Stringify.valueAlloc(alloc, .{
        .store_id = @as(u64, 20),
        .node_id = @as(u64, 20),
        .reporter_incarnation = @as(u64, 77),
        .replica_root_public_key = @as([32]u8, @splat(0)),
    }, .{});
    defer alloc.free(unenrolled_json);
    const unenrolled = try parseStoreRecord(alloc, unenrolled_json);
    defer metadata_table_manager.freeStore(alloc, unenrolled);
    try std.testing.expectEqual(@as(u128, 0), unenrolled.replica_root_incarnation);
    try std.testing.expect(std.mem.allEqual(u8, &unenrolled.replica_root_public_key, 0));
}

fn parseU64Field(value: std.json.Value) !u64 {
    return switch (value) {
        .integer => |int_value| std.math.cast(u64, int_value) orelse error.InvalidIntegerField,
        else => error.InvalidIntegerField,
    };
}

fn reseedReplicationSourceExactCutoverForService(
    comptime ServiceType: type,
    svc: *ServiceType,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    source_ordinal: u32,
    comptime flushFn: fn (*ServiceType) anyerror!void,
) !ReseedExactCutoverResult {
    var snapshot = try svc.adminSnapshot();
    defer svc.freeAdminSnapshot(&snapshot);
    const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    const updated = try prepareReseededTable(alloc, table.*, source_ordinal, svc.destination_authorizer);
    defer alloc.free(updated.table.replication_sources_json);
    errdefer {
        alloc.free(updated.slot_name);
        alloc.free(updated.publication_name);
    }
    // The hosted worker must be able to advance retirement while the
    // request waits. Hold its mutex only for the catalog publication.
    if (comptime ServiceType == service.MetadataHttpService) {
        try svc.awaitNativeReplicationSourceReseed(alloc, table.*, source_ordinal);
        svc.cdc_runtime_mutex.lockUncancelable(std.Options.debug_io);
    }
    defer if (comptime ServiceType == service.MetadataHttpService) {
        svc.cdc_runtime_mutex.unlock(std.Options.debug_io);
    };
    // The replacement runtime claims a new authority and cleans up the
    // superseded provider resources under the same provider lock.
    try svc.replaceTableDefinition(table.*, updated.table);
    try flushFn(svc);
    return .{
        .slot_name = updated.slot_name,
        .publication_name = updated.publication_name,
    };
}

pub const ReseededTable = struct {
    table: metadata_table_manager.TableRecord,
    slot_name: []u8,
    publication_name: []u8,
};

pub fn prepareReseededTable(
    a: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    ordinal: u32,
    authorizer: ?@import("antfly_local_sources").api_stored_destination_authorization.Authorizer,
) !ReseededTable {
    // The Iceberg WAL binds a table to one source epoch. Rotating the
    // provider first would strand its replacement snapshot behind that cut.
    if (table.storage.engine == .object) return error.UnsupportedOperation;
    const updated = try cloneTableWithReseededExactCutoverSource(a, table, ordinal);
    const unsealed = updated.table.replication_sources_json;
    defer a.free(unsealed);
    errdefer {
        a.free(updated.slot_name);
        a.free(updated.publication_name);
    }
    var sealed = updated;
    sealed.table.replication_sources_json = try @import("antfly_local_sources").api_stored_destination_authorization.resealReplicationSourceReplacementAlloc(
        a,
        table.replication_sources_json,
        unsealed,
        ordinal,
        table.name,
        authorizer,
    );
    return sealed;
}

fn cloneTableWithReseededExactCutoverSource(
    alloc: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    source_ordinal: u32,
) !ReseededTable {
    const seed: u64 = @intCast(@divTrunc(platform_time.monotonicNs(), std.time.ns_per_ms));
    const reseeded = try reseedReplicationSourcesExactCutoverAlloc(alloc, table.name, table.replication_sources_json, source_ordinal, seed);
    errdefer {
        alloc.free(reseeded.replication_sources_json);
        alloc.free(reseeded.slot_name);
        alloc.free(reseeded.publication_name);
    }
    var updated = table;
    updated.replication_sources_json = reseeded.replication_sources_json;
    return .{
        .table = updated,
        .slot_name = reseeded.slot_name,
        .publication_name = reseeded.publication_name,
    };
}

const ReseededReplicationSources = struct {
    replication_sources_json: []u8,
    slot_name: []u8,
    publication_name: []u8,
};

fn reseedReplicationSourcesExactCutoverAlloc(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    replication_sources_json: []const u8,
    source_ordinal: u32,
    seed: u64,
) !ReseededReplicationSources {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const arena_alloc = arena.allocator();

    const parsed = try std.json.parseFromSlice(std.json.Value, arena_alloc, replication_sources_json, .{});
    const items = switch (parsed.value) {
        .array => |array| array.items,
        else => return error.InvalidReplicationSourceConfig,
    };
    if (source_ordinal >= items.len) return error.UnknownReplicationSource;
    if (items[source_ordinal] != .object) return error.InvalidReplicationSourceConfig;

    const source = &items[source_ordinal].object;
    const type_value = source.get("type") orelse return error.InvalidReplicationSourceConfig;
    if (type_value != .string or !std.mem.eql(u8, type_value.string, "postgres")) return error.UnsupportedReplicationSource;
    const postgres_table_value = source.get("postgres_table") orelse return error.InvalidReplicationSourceConfig;
    if (postgres_table_value != .string) return error.InvalidReplicationSourceConfig;

    const slot_name = try deriveFreshPostgresIdentifierAlloc(alloc, "antfly", table_name, postgres_table_value.string, source_ordinal, seed);
    errdefer alloc.free(slot_name);
    const publication_name = try deriveFreshPostgresIdentifierAlloc(alloc, "antfly_pub", table_name, postgres_table_value.string, source_ordinal, seed);
    errdefer alloc.free(publication_name);

    try source.put(arena_alloc, "slot_name", .{ .string = try arena_alloc.dupe(u8, slot_name) });
    try source.put(arena_alloc, "publication_name", .{ .string = try arena_alloc.dupe(u8, publication_name) });
    try source.put(arena_alloc, "require_exact_cutover", .{ .bool = true });

    return .{
        .replication_sources_json = try std.json.Stringify.valueAlloc(alloc, parsed.value, .{}),
        .slot_name = slot_name,
        .publication_name = publication_name,
    };
}

fn deriveFreshPostgresIdentifierAlloc(
    alloc: std.mem.Allocator,
    prefix: []const u8,
    table_name: []const u8,
    postgres_table: []const u8,
    source_ordinal: u32,
    seed: u64,
) ![]u8 {
    const raw = try std.fmt.allocPrint(alloc, "{s}_{s}_{s}_{d}_{d}", .{ prefix, table_name, postgres_table, source_ordinal, seed });
    defer alloc.free(raw);
    return try sanitizePostgresIdentifierAlloc(alloc, raw, 63);
}

fn deriveDefaultPostgresSlotNameAlloc(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    postgres_table: []const u8,
) ![]u8 {
    const raw = try std.fmt.allocPrint(alloc, "antfly_{s}_{s}", .{ table_name, postgres_table });
    defer alloc.free(raw);
    return try sanitizePostgresIdentifierAlloc(alloc, raw, 63);
}

fn deriveDefaultPostgresPublicationNameAlloc(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    postgres_table: []const u8,
) ![]u8 {
    const raw = try std.fmt.allocPrint(alloc, "antfly_pub_{s}_{s}", .{ table_name, postgres_table });
    defer alloc.free(raw);
    return try sanitizePostgresIdentifierAlloc(alloc, raw, 63);
}

fn sanitizePostgresIdentifierAlloc(
    alloc: std.mem.Allocator,
    raw: []const u8,
    max_len: usize,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    for (raw) |byte| {
        if (out.items.len >= max_len) break;
        if (std.ascii.isAlphanumeric(byte) or byte == '_') {
            try out.append(alloc, std.ascii.toLower(byte));
        } else {
            try out.append(alloc, '_');
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn findTableByName(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) ?*const metadata_table_manager.TableRecord {
    for (snapshot.tables) |*table| {
        if (std.mem.eql(u8, table.name, table_name)) return table;
    }
    return null;
}

fn extensionMemberTableName(member: extension_domain.ExtensionMember) ?[]const u8 {
    if (member.table_name.len != 0) return member.table_name;
    if (member.scope.kind == .table) return member.scope.table_name;
    return null;
}

fn extensionOwnsIndex(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8, index_name: []const u8) bool {
    for (snapshot.extension_members) |member| {
        if (member.object_kind != .index) continue;
        const member_table = extensionMemberTableName(member) orelse continue;
        if (std.mem.eql(u8, member_table, table_name) and std.mem.eql(u8, member.object_name, index_name)) return true;
    }
    return false;
}

fn extensionOwnsEnrichment(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8, enrichment_name: []const u8) bool {
    for (snapshot.extension_members) |member| {
        if (member.object_kind != .enrichment) continue;
        const member_table = extensionMemberTableName(member) orelse continue;
        if (std.mem.eql(u8, member_table, table_name) and std.mem.eql(u8, member.object_name, enrichment_name)) return true;
    }
    return false;
}

fn extensionOwnsTableSchema(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) bool {
    for (snapshot.extension_members) |member| {
        if (member.object_kind != .table_schema) continue;
        const member_table = extensionMemberTableName(member) orelse continue;
        if (std.mem.eql(u8, member_table, table_name)) return true;
    }
    return false;
}

fn extensionOwnsTableDataShape(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) bool {
    for (snapshot.extension_members) |member| {
        if (member.object_kind != .data_shape) continue;
        const shape_kind = member.shape_kind orelse continue;
        if (shape_kind != .document and shape_kind != .row) continue;
        const member_table = extensionMemberTableName(member) orelse continue;
        if (std.mem.eql(u8, member_table, table_name)) return true;
    }
    return false;
}

fn extensionOwnsTableShape(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) bool {
    return extensionOwnsTableSchema(snapshot, table_name) or extensionOwnsTableDataShape(snapshot, table_name);
}

fn extensionOwnsTableScopedObject(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) bool {
    for (snapshot.extension_members) |member| {
        const member_table = extensionMemberTableName(member) orelse continue;
        if (std.mem.eql(u8, member_table, table_name)) return true;
    }
    return false;
}

test "metadata http extension ownership helpers protect internal table mutations" {
    var tables = [_]metadata_table_manager.TableRecord{.{
        .table_id = 7,
        .name = "memories",
        .placement_role = "data",
    }};
    var members = [_]extension_domain.ExtensionMember{
        .{
            .extension_name = "memoryaf",
            .scope = .{ .kind = .table, .table_name = "memories" },
            .object_kind = .table_schema,
            .object_name = "memory_record",
            .table_name = "memories",
        },
        .{
            .extension_name = "memoryaf",
            .scope = .{ .kind = .table, .table_name = "memories" },
            .object_kind = .index,
            .object_name = "memory_text",
            .table_name = "memories",
        },
        .{
            .extension_name = "memoryaf",
            .scope = .{ .kind = .table, .table_name = "memories" },
            .object_kind = .enrichment,
            .object_name = "memory_embed",
        },
        .{
            .extension_name = "memoryaf",
            .scope = .{ .kind = .table, .table_name = "memory_events" },
            .object_kind = .data_shape,
            .object_name = "memory_event",
            .shape_kind = .row,
        },
    };
    var snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = tables[0..],
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .extension_members = members[0..],
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };

    try std.testing.expect(extensionOwnsTableScopedObject(&snapshot, "memories"));
    try std.testing.expect(extensionOwnsTableSchema(&snapshot, "memories"));
    try std.testing.expect(extensionOwnsIndex(&snapshot, "memories", "memory_text"));
    try std.testing.expect(!extensionOwnsTableSchema(&snapshot, "memory_events"));
    try std.testing.expect(extensionOwnsTableDataShape(&snapshot, "memory_events"));
    try std.testing.expect(extensionOwnsTableShape(&snapshot, "memory_events"));
    try std.testing.expect(!extensionOwnsIndex(&snapshot, "memories", "manual_text"));
    try std.testing.expect(!extensionOwnsTableScopedObject(&snapshot, "sessions"));
}

fn findRangeForKey(ranges: []const metadata_table_manager.RangeRecord, table_id: u64, key: []const u8) ?u64 {
    for (ranges) |record| {
        if (record.table_id != table_id) continue;
        if (key.len > 0 and record.start_key.len > 0 and std.mem.order(u8, key, record.start_key) == .lt) continue;
        if (record.end_key) |end_key| {
            if (std.mem.order(u8, key, end_key) != .lt) continue;
        }
        return record.group_id;
    }
    return null;
}

fn findSplitById(
    records: []const metadata_transition_state.SplitTransitionRecord,
    transition_id: u64,
) ?metadata_transition_state.SplitTransitionRecord {
    for (records) |record| {
        if (record.transition_id == transition_id) return record;
    }
    return null;
}

fn findActiveSplitForSource(
    records: []const metadata_transition_state.SplitTransitionRecord,
    source_group_id: u64,
) ?metadata_transition_state.SplitTransitionRecord {
    for (records) |record| {
        if (record.source_group_id == source_group_id and
            record.phase != .finalized and
            record.phase != .rolled_back)
        {
            return record;
        }
    }
    return null;
}

pub fn prepareSplitIntent(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8, req: SplitRequest) !?metadata_table_manager.SplitIntent {
    return prepareSplitIntentWithPolicy(snapshot, table_name, req, .stable);
}

fn splitDestinationSeed(snapshot: *const metadata_api.AdminSnapshot, table_id: u64, source: u64, active: ?metadata_transition_state.SplitTransitionRecord) !u64 {
    // Admission increments the source epoch. A retry during an active
    // attempt must derive the same destination even after that increment.
    const attempt = if (active) |record| record.attempt_epoch else for (snapshot.ranges) |range| {
        if (range.group_id == source and range.table_id == table_id)
            break std.math.add(u64, range.split_attempt_epoch, 1) catch return error.SplitAttemptEpochExhausted;
    } else return error.RangeNotFound;
    // A revoked genesis permanently reserves its group ID. Bind the
    // allocation to the table and source as well as the attempt so that
    // dropping and recreating a table cannot resurrect its destination.
    var identity: [24]u8 = undefined;
    std.mem.writeInt(u64, identity[0..8], table_id, .little);
    std.mem.writeInt(u64, identity[8..16], source, .little);
    std.mem.writeInt(u64, identity[16..24], attempt, .little);
    return std.hash.Wyhash.hash(0x53504c47, &identity);
}

pub fn prepareSplitIntentWithPolicy(
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    req: SplitRequest,
    policy: enum { stable, per_attempt },
) !?metadata_table_manager.SplitIntent {
    const table = findTableByName(snapshot, table_name) orelse return error.TableNotFound;
    const source_group_id = req.source_group_id orelse findRangeForKey(snapshot.ranges, table.table_id, req.split_key) orelse return error.RangeNotFound;
    try group_ids.requireDataGroupId(source_group_id);
    try validateSplitDocIdentityCompatibility(snapshot, source_group_id);
    const active_split = findActiveSplitForSource(snapshot.split_transitions, source_group_id);
    const destination_group_id = req.destination_group_id orelse deriveGroupId(table_name, req.split_key, switch (policy) {
        .stable => 0x53504c47,
        .per_attempt => try splitDestinationSeed(snapshot, table.table_id, source_group_id, active_split),
    }, source_group_id);
    try group_ids.requireDataGroupId(destination_group_id);
    const transition_id = req.transition_id orelse deriveTransitionId(table_name, req.split_key, 0x53504c54);
    if (active_split) |active| {
        if (splitRequestMatches(active, transition_id, source_group_id, destination_group_id, req.split_key)) return null;
        return error.SplitInProgress;
    }
    return .{
        .transition_id = transition_id,
        .table_id = table.table_id,
        .source_group_id = source_group_id,
        .destination_group_id = destination_group_id,
        .split_key = req.split_key,
    };
}

fn splitRequestMatches(
    record: metadata_transition_state.SplitTransitionRecord,
    transition_id: u64,
    source_group_id: u64,
    destination_group_id: u64,
    split_key: []const u8,
) bool {
    return record.transition_id == transition_id and
        record.source_group_id == source_group_id and
        record.destination_group_id == destination_group_id and
        record.split_key != null and
        std.mem.eql(u8, record.split_key.?, split_key);
}

fn validateMergeDocIdentityCompatibility(
    snapshot: *const metadata_api.AdminSnapshot,
    donor_group_id: u64,
    receiver_group_id: u64,
    allow_doc_identity_reassignment: bool,
) !void {
    const donor = findMergedGroupStatus(snapshot.merged_group_statuses, donor_group_id) orelse return error.DocIdentityNamespaceMismatch;
    const receiver = findMergedGroupStatus(snapshot.merged_group_statuses, receiver_group_id) orelse return error.DocIdentityNamespaceMismatch;
    if (donor.doc_identity_reassignment_active or receiver.doc_identity_reassignment_active) return error.DocIdentityNamespaceMismatch;
    if (donor.doc_identity_namespace_conflict or receiver.doc_identity_namespace_conflict) return error.DocIdentityNamespaceMismatch;
    if (donor.doc_identity.rebuild_required or receiver.doc_identity.rebuild_required) return error.DocIdentityNamespaceMismatch;
    if (donor.doc_identity.ordinal_capacity_exhausted or receiver.doc_identity.ordinal_capacity_exhausted) return error.DocIdentityNamespaceMismatch;
    if (!runtimeDocIdentityHasOrdinalRows(donor.doc_identity) or !runtimeDocIdentityHasOrdinalRows(receiver.doc_identity)) return;
    if (allow_doc_identity_reassignment) return;
    if (!runtimeDocIdentitySameNamespace(donor.doc_identity, receiver.doc_identity)) return error.DocIdentityNamespaceMismatch;
}

fn validateMergeRequestDocIdentity(source: AdminSource, table_name: []const u8, req: MergeRequest) !void {
    var snapshot = try source.adminSnapshot();
    defer source.freeAdminSnapshot(&snapshot);
    _ = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    try validateMergeDocIdentityCompatibility(&snapshot, req.donor_group_id, req.receiver_group_id, req.allow_doc_identity_reassignment);
}

fn validateSplitDocIdentityCompatibility(
    snapshot: *const metadata_api.AdminSnapshot,
    source_group_id: u64,
) !void {
    const source = findMergedGroupStatus(snapshot.merged_group_statuses, source_group_id) orelse return error.DocIdentityNamespaceMismatch;
    if (source.doc_identity_reassignment_active) return error.DocIdentityNamespaceMismatch;
    if (source.doc_identity_namespace_conflict) return error.DocIdentityNamespaceMismatch;
    if (source.doc_identity.rebuild_required) return error.DocIdentityNamespaceMismatch;
    if (source.doc_identity.ordinal_capacity_exhausted) return error.DocIdentityNamespaceMismatch;
}

fn validateSplitRequestDocIdentity(source: AdminSource, table_name: []const u8, req: SplitRequest) !void {
    var snapshot = try source.adminSnapshot();
    defer source.freeAdminSnapshot(&snapshot);
    const table = findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    const source_group_id = req.source_group_id orelse findRangeForKey(snapshot.ranges, table.table_id, req.split_key) orelse return error.RangeNotFound;
    try validateSplitDocIdentityCompatibility(&snapshot, source_group_id);
}

fn findMergedGroupStatus(statuses: []const metadata_reconciler.MergedGroupStatus, group_id: u64) ?metadata_reconciler.MergedGroupStatus {
    for (statuses) |status| {
        if (status.group_id == group_id) return status;
    }
    return null;
}

fn runtimeDocIdentityHasOrdinalRows(stats: metadata_table_manager.RuntimeDocIdentityStatusReport) bool {
    return stats.next_ordinal != 1 or
        stats.allocated_ordinals != 0 or
        stats.state_rows != 0 or
        stats.live_ordinals != 0 or
        stats.tombstone_ordinals != 0;
}

fn runtimeDocIdentitySameNamespace(
    left: metadata_table_manager.RuntimeDocIdentityStatusReport,
    right: metadata_table_manager.RuntimeDocIdentityStatusReport,
) bool {
    return left.namespace_table_id == right.namespace_table_id and
        left.namespace_shard_id == right.namespace_shard_id and
        left.namespace_range_id == right.namespace_range_id;
}

pub fn defaultMergeTransitionId(table_name: []const u8) u64 {
    return deriveTransitionId(table_name, table_name, 0x4d524754);
}

fn deriveTransitionId(table_name: []const u8, key: []const u8, seed: u64) u64 {
    var hasher = std.hash.Wyhash.init(seed);
    hasher.update(table_name);
    hasher.update(&[_]u8{0});
    hasher.update(key);
    const id = hasher.final();
    return if (id == 0) 1 else id;
}

fn deriveGroupId(table_name: []const u8, key: []const u8, seed: u64, reserved: u64) u64 {
    var hasher = std.hash.Wyhash.init(seed);
    hasher.update(table_name);
    hasher.update(&[_]u8{0});
    hasher.update(key);
    var id = group_ids.dataGroupIdFromHash(hasher.final());
    if (id == 0 or id == reserved) id +%= 1;
    if (id == 0 or group_ids.isSystemGroupId(id)) return group_ids.dataGroupIdFromHash(reserved +% 1);
    return id;
}

fn jsonBodyOrEmptyObject(body: []const u8) []const u8 {
    return if (body.len == 0) "{}" else body;
}

test "metadata route wire conversion preserves activation and native execution" {
    const a = std.testing.allocator;
    const deadline = platform_time.monotonicNs() + std.time.ns_per_s;
    var groups = [_]api_table_catalog.CatalogGroupRoute{.{
        .group_id = 7001,
        .range_id = 71,
        .identity_namespace = .{ .table_id = 7, .shard_id = 7001, .range_id = 71 },
    }};
    var plan = api_table_catalog.CatalogRoutePlan{
        .metadata_group_id = 91,
        .metadata_incarnation = @as([32]u8, @splat('a')),
        .catalog_revision = 12,
        .table_id = 7,
        .topology_epoch = 8,
        .groups = &groups,
    };
    var legacy = try cloneRoutePlanForWireUntil(a, plan, deadline);
    defer legacy.deinit(a);
    const bytes = try std.json.Stringify.valueAlloc(a, legacy, .{});
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "statement_timeline") == null);
    plan.requires_statement_timeline = true;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, cloneRoutePlanForWireUntil(a, plan, deadline));
    const Timeline = @typeInfo(@FieldType(metadata_api.CatalogRouteFence, "statement_timeline")).optional.child;
    plan.statement_timeline = try Timeline.derive(plan.metadata_incarnation.?, plan.table_id, 4);
    var active = try cloneRoutePlanForWireUntil(a, plan, deadline);
    defer active.deinit(a);
    const encoded = try std.json.Stringify.valueAlloc(a, active, .{});
    defer a.free(encoded);
    const decoded = try std.json.parseFromSlice(metadata_api.CatalogRoutePlan, a, encoded, .{});
    defer decoded.deinit();
    try std.testing.expect(decoded.value.requires_statement_timeline);
    try std.testing.expectEqualDeep(plan.statement_timeline, decoded.value.statement_timeline);
    plan.statement_timeline = null;
    plan.requires_statement_timeline = false;
    groups[0].execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10 } };
    var native = try cloneRoutePlanForWireUntil(a, plan, deadline);
    defer native.deinit(a);
    try std.testing.expectEqualDeep(groups[0].execution, native.groups[0].execution);
}

test "metadata route wire conversion preserves its absolute deadline" {
    const Source = struct {
        json_responses: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{ .ptr = self, .vtable = &.{
                .status = status,
                .admin_snapshot = adminSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .record_json_response_allocation = recordJsonResponseAllocation,
            } };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn recordJsonResponseAllocation(ptr: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.json_responses += 1;
        }
    };

    var groups = [_]api_table_catalog.CatalogGroupRoute{
        .{
            .group_id = 7001,
            .range_id = 71,
            .identity_namespace = .{ .table_id = 7, .shard_id = 7001, .range_id = 71 },
        },
        .{
            .group_id = 7002,
            .range_id = 72,
            .identity_namespace = .{ .table_id = 7, .shard_id = 7002, .range_id = 72 },
        },
    };
    const local_plan = api_table_catalog.CatalogRoutePlan{
        .metadata_group_id = 91,
        .metadata_incarnation = null,
        .catalog_revision = 12,
        .table_id = 7,
        .topology_epoch = 8,
        .groups = groups[0..],
    };

    var wire_plan = try cloneRoutePlanForWireUntil(
        std.testing.allocator,
        local_plan,
        platform_time.monotonicNs() + std.time.ns_per_s,
    );
    defer wire_plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 2), wire_plan.groups.len);
    try std.testing.expectEqual(@as(u64, 7002), wire_plan.groups[1].group_id);
    try std.testing.expectError(
        error.CatalogRoutingSnapshotTimeout,
        cloneRoutePlanForWireUntil(
            std.testing.allocator,
            local_plan,
            platform_time.monotonicNs(),
        ),
    );

    var source = Source{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var request = try httpx.Request.init(std.testing.allocator, .POST, routes.Routes.internal_await_route);
    defer request.deinit();
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();
    var response = try server.trackedCatalogRouteResultUntil(
        &ctx,
        .{ .disposition = .not_found, .token = .{ .metadata_group_id = 91, .revision = 12 } },
        platform_time.monotonicNs(),
    );
    defer response.deinit();
    const parsed = try std.json.parseFromSlice(metadata_api.CatalogRouteResolveResult, std.testing.allocator, response.body.?, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(metadata_api.CatalogRouteResolveResult.Disposition.timed_out, parsed.value.disposition);
    try std.testing.expectEqual(@as(u64, 12), parsed.value.token.revision);
    try std.testing.expectEqual(@as(usize, 1), source.json_responses);

    const empty_snapshot = metadata_api.CatalogRoutingSnapshot{
        .metadata_group_id = 91,
        .catalog_revision = 12,
        .change_token = .{ .metadata_group_id = 91, .revision = 12 },
        .tables = &.{},
        .ranges = &.{},
    };
    var expired_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer expired_request.deinit();
    var expired_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &expired_request);
    defer expired_ctx.deinit();
    expired_ctx.application_deadline_ns = 1;
    var expired_response = try server.trackedRoutingSnapshotJsonUntil(&expired_ctx, empty_snapshot);
    defer expired_response.deinit();
    try std.testing.expectEqual(@as(u16, 504), expired_response.status.code);
    try std.testing.expectEqualStrings("request deadline exceeded", expired_response.body.?);
    try std.testing.expectEqual(@as(usize, 1), source.json_responses);

    var canceled = std.atomic.Value(bool).init(true);
    var canceled_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer canceled_request.deinit();
    var canceled_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &canceled_request);
    defer canceled_ctx.deinit();
    canceled_ctx.cancellation = &canceled;
    var canceled_response = try server.trackedRoutingSnapshotJsonUntil(&canceled_ctx, empty_snapshot);
    defer canceled_response.deinit();
    try std.testing.expectEqual(@as(u16, 408), canceled_response.status.code);
    try std.testing.expectEqualStrings("request canceled", canceled_response.body.?);
    try std.testing.expectEqual(@as(usize, 1), source.json_responses);

    const CancelAfterCheckpoints = struct {
        checks: usize = 0,

        fn isCanceled(ptr: ?*const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr.?)));
            self.checks += 1;
            return self.checks >= 3;
        }
    };
    var projection_tables = @as([65]metadata_table_manager.TableRecord, @splat(.{ .table_id = 7, .name = "docs" }));
    const large_snapshot = metadata_api.CatalogRoutingSnapshot{
        .metadata_group_id = 91,
        .catalog_revision = 12,
        .change_token = .{ .metadata_group_id = 91, .revision = 12 },
        .tables = &projection_tables,
        .ranges = &.{},
    };
    var cancellation_probe = CancelAfterCheckpoints{};
    var interrupted_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer interrupted_request.deinit();
    var interrupted_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &interrupted_request);
    defer interrupted_ctx.deinit();
    interrupted_ctx.cancellation_probe = .{
        .ptr = &cancellation_probe,
        .is_cancelled = CancelAfterCheckpoints.isCanceled,
    };
    var interrupted_response = try server.trackedRoutingSnapshotJsonUntil(&interrupted_ctx, large_snapshot);
    defer interrupted_response.deinit();
    try std.testing.expectEqual(@as(u16, 408), interrupted_response.status.code);
    try std.testing.expectEqualStrings("request canceled", interrupted_response.body.?);
    try std.testing.expectEqual(@as(usize, 3), cancellation_probe.checks);
    try std.testing.expectEqual(@as(usize, 1), source.json_responses);

    var snapshot_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer snapshot_request.deinit();
    var snapshot_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &snapshot_request);
    defer snapshot_ctx.deinit();
    snapshot_ctx.application_deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
    var snapshot_response = try server.trackedRoutingSnapshotJsonUntil(&snapshot_ctx, empty_snapshot);
    defer snapshot_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), snapshot_response.status.code);
    const parsed_snapshot = try std.json.parseFromSlice(
        metadata_api.CatalogRoutingSnapshot,
        std.testing.allocator,
        snapshot_response.body.?,
        .{},
    );
    defer parsed_snapshot.deinit();
    try std.testing.expectEqual(@as(u64, 91), parsed_snapshot.value.metadata_group_id);
    try std.testing.expectEqual(@as(u64, 12), parsed_snapshot.value.change_token.revision);
    try std.testing.expectEqual(@as(usize, 2), source.json_responses);
}

fn freeStoreStatusReport(alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) void {
    node_operations.freeStoreStatusReport(alloc, report);
}

test "metadata http server reports reallocation protocol upgrade gating" {
    const UpgradeGatedSource = struct {
        fn iface(_: *@This()) AdminSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn triggerReallocate(_: *anyopaque) !void {
            return error.ReallocationProtocolUpgradeRequired;
        }
    };

    var source = UpgradeGatedSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var response = try server.executeTypedHandlerForTest(.POST, routes.Routes.internal_reallocate, &.{}, MetadataHttpServer.metadataTriggerReallocate);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 503), response.status.code);
    try std.testing.expectEqualStrings("metadata voter upgrade required", response.body.?);
}

fn expectCatalogAdministrativeGrants(calls: []const @import("../system_catalog/server_call.zig").Call) !void {
    const a = std.testing.allocator;
    const Call = @import("../system_catalog/server_call.zig").Call;
    const authority = @import("../system_catalog/setting_authority.zig");
    const service_auth = @import("../api/internal_service_auth.zig");
    const Fixture = struct {
        calls: usize = 0,
        identity_reads: usize = 0,
        expected: std.meta.Tag(Call) = .snapshot,
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn identity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.identity_reads += 1;
            return .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".* };
        }
        fn catalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, call: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.expected, std.meta.activeTag(call));
            try std.testing.expect(context.setting_admin);
            try std.testing.expect(!context.row_policy_install_authority and !context.fk_generation_publication_authority and !context.index_publication_authority and !context.schema_validation_authority);
            self.calls += 1;
            return alloc.dupe(u8, "{}");
        }
    };
    var fixture: Fixture = .{};
    var server = MetadataHttpServer.init(a, .{ .setting_authority_secret = "sequence-grant-fixture", .setting_authority_issuer = "cluster-fixture" }, .{ .ptr = &fixture, .vtable = &.{ .status = Fixture.status, .admin_snapshot = Fixture.snapshot, .free_admin_snapshot = Fixture.freeSnapshot, .system_catalog = Fixture.catalog, .catalog_identity = Fixture.identity } });
    // Authorization/framing only; this callback never admits synthetic DDL.
    for (calls) |call| {
        fixture.expected = std.meta.activeTag(call);
        const raw_population = call == .query_population_job and call.query_population_job.isMutation();
        const body = if (raw_population) try std.json.Stringify.valueAlloc(a, call.query_population_job, .{}) else try std.json.Stringify.valueAlloc(a, call, .{});
        defer a.free(body);
        const tampered = try std.fmt.allocPrint(a, "{s} ", .{body});
        defer a.free(tampered);
        const now: i64 = @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s));
        const grant = try authority.sign(a, "sequence-grant-fixture", "cluster-fixture", .admin, body, now);
        defer a.free(grant);
        const wrong = try authority.sign(a, "sequence-grant-fixture", "cluster-fixture", .read, body, now);
        defer a.free(wrong);
        const before = fixture.calls;
        const reads = fixture.identity_reads;
        for (0..5) |mode| {
            var req = try httpx.Request.init(a, .POST, if (raw_population) routes.Routes.internal_query_population_job else "/internal/v1/system-catalog");
            defer req.deinit();
            try req.setBody(if (mode == 4) tampered else body);
            if (raw_population) try req.headers.append("content-type", "application/octet-stream");
            if (mode != 0) try req.headers.append(service_auth.header_name, "host-verified-service-token");
            if (mode != 1) try req.headers.append(authority.header_name, if (mode == 2) wrong else grant);
            try req.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try req.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try req.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            var ctx = httpx.Context.init(a, std.testing.io, &req);
            defer ctx.deinit();
            var response = if (raw_population) try server.metadataQueryPopulationJob(&ctx) else try server.metadataSystemCatalog(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, if (mode == 3) 200 else 403), response.status.code);
        }
        try std.testing.expectEqual(before + 1, fixture.calls);
        try std.testing.expectEqual(reads + @as(usize, if (call.isMutation()) 0 else 2), fixture.identity_reads);
    }
}

test "transaction session catalog access requires a body-bound administrative grant" {
    try expectCatalogAdministrativeGrants(&.{
        .{ .transaction_session_read = .{ .selection = .epoch } },
        .{ .transaction_session_compare = .{
            .identity = .{ .group = 1, .incarnation = @splat('1') },
            .frame = "c2Vzc2lvbg",
        } },
    });
}

test "sequence catalog HTTP grants bind exact bodies and keep status reads nonmutating" {
    const Call = @import("../system_catalog/server_call.zig").Call;
    const sequence = @import("../system_catalog/sequence_catalog.zig");
    const request: sequence.Mutation = .{ .admission = .{ .nonce = @splat(1), .head = 0 }, .target = .{ .table = "counter" }, .namespace_id = 2, .incarnation = @splat(7), .operation = .{ .create = .{ .options = .{} } } };
    const counter: sequence.CounterRequest = .{ .target = request.target, .namespace_id = 2, .sequence_id = 41, .incarnation = request.incarnation, .request = .{ .expected = .{ .generation = 1, .revision = 1, .last_value = 1, .is_called = false }, .request_id = @splat(1), .operation = .reserve } };
    try expectCatalogAdministrativeGrants(&[_]Call{ .sql_sequence_prepare, .{ .sql_sequence_snapshot = .{ .targets = &.{request.target} } }, .{ .sql_sequence_admission_head = {} }, .{ .sql_sequence_mutate = request }, .{ .sql_sequence_outcome = request }, .{ .sql_sequence_counter_mutate = counter }, .{ .sql_sequence_counter_outcome = counter } });
}

test "managed table file reservations require exact administrative HTTP authority" {
    const wire = @import("managed_table_file.zig");
    const Call = @import("../system_catalog/server_call.zig").Call;
    // This fixture tests the transport independently of storage admission.
    var plan = std.mem.zeroes(wire.Plan);
    plan.identity.metadata_incarnation = "11111111111111111111111111111111".*;
    plan.group.metadata_incarnation = plan.identity.metadata_incarnation;
    const reserve: Call = .{ .managed_table_file = .{ .reserve = plan } };
    try std.testing.expect(reserve.requiresAdministrativeGrant() and reserve.isMutation());
    const birth: Call = .{ .reserve_managed_table = std.mem.zeroes(@import("managed_table_birth.zig").Request) };
    try std.testing.expect(birth.requiresAdministrativeGrant() and birth.isMutation());
    const cohort: Call = .{ .admit_managed_replica_cohort = std.mem.zeroes(@import("managed_replica_cohort.zig").Cohort) };
    try std.testing.expect(cohort.requiresAdministrativeGrant() and cohort.isMutation());
    const assemble: Call = .{ .assemble_managed_replica_cohort = .{ .range_group = 7, .policy_id = @splat(1) } };
    try std.testing.expect(assemble.requiresAdministrativeGrant() and assemble.isMutation());
    const reserve_files: Call = .{ .reserve_managed_cohort_files = .{ .range_group = 7, .policy_id = @splat(1) } };
    try std.testing.expect(reserve_files.requiresAdministrativeGrant() and reserve_files.isMutation());
    const advance_table: Call = .{ .advance_managed_table = .{ .enrollment = .{ .target = .{ .table = "records" }, .policy_id = @splat(1) } } };
    try std.testing.expect(advance_table.requiresAdministrativeGrant() and advance_table.isMutation());
    const readiness: Call = .{ .managed_table_readiness = .{ .table_id = 7, .policy_id = @splat(1) } };
    try std.testing.expect(readiness.requiresAdministrativeGrant() and !readiness.isMutation());
    const enrollment: Call = .{ .managed_table_enrollment_status = .{ .target = .{ .table = "records" }, .policy_id = @splat(1) } };
    try std.testing.expect(enrollment.requiresAdministrativeGrant() and !enrollment.isMutation());
    const seal: Call = .{ .seal_managed_table = .{ .table_id = 7, .policy_id = @splat(1), .catalog_epoch = 2, .ranges = 1, .copies = 3, .installation = @splat(2), .evidence = @splat(3) } };
    try std.testing.expect(seal.requiresAdministrativeGrant() and seal.isMutation());
    const point: Call = .{ .managed_table_point_route = .{ .target = .{ .table = "records" }, .key_hex = "80" } };
    try std.testing.expect(point.requiresAdministrativeGrant() and !point.isMutation());
    const range_plan: Call = .{ .managed_table_range_plan = .{
        .target = .{ .table = "records" },
        .sql_principal = .{ .kind = .user, .instance = @splat(1) },
    } };
    try std.testing.expect(range_plan.requiresAdministrativeGrant() and !range_plan.isMutation());
    const advance: Call = .{ .advance_managed_table_grants = .{ .table_id = 7, .policy_id = @splat(1), .installation = @splat(2), .expected_revision = 1 } };
    try std.testing.expect(advance.requiresAdministrativeGrant() and advance.isMutation());
    const publish: Call = .{ .publish_managed_table = .{ .table_id = 7, .policy_id = @splat(1), .installation = @splat(2) } };
    try std.testing.expect(publish.requiresAdministrativeGrant() and publish.isMutation());
    try expectCatalogAdministrativeGrants(&.{ reserve, birth, cohort, assemble, reserve_files, advance_table, readiness, enrollment, seal, point, range_plan, advance, publish });
    const ack: Call = .{ .managed_table_file = .{ .acknowledge = .{ .plan = plan, .installed = .{ .mldsa87 = @splat(0), .file = .{ .file_id = @splat(1), .tag = @splat(2) }, .root = .{ .identity = plan.identity, .authority = .{ .raft = 1 }, .reporter_incarnation = 1, .root_generation = 1, .signature = @splat(0) } } } } };
    try std.testing.expect(ack.isMutation() and !ack.requiresAdministrativeGrant());
    const bootstrap: Call = .{ .managed_raft_bootstrap_ticket = std.mem.zeroes(wire.TicketRequest) };
    try std.testing.expect(!bootstrap.isMutation() and !bootstrap.requiresAdministrativeGrant());
}

test "store-root PQ pin lookup requires exact administrative HTTP authority" {
    const Identity = @import("store_root_enrollment.zig").Identity;
    const first: Identity = .{
        .metadata_incarnation = "11111111111111111111111111111111".*,
        .node_id = 2,
        .store_id = 3,
        .root_incarnation = 7,
        .public_key = @splat(1),
    };
    var second = first;
    second.node_id = 4;
    second.store_id = 5;
    second.root_incarnation = 8;
    try expectCatalogAdministrativeGrants(&.{.{ .store_root_pq_pins = .{ first, second } }});
}

test "SQL scope retirement population preparation requires exact administrative HTTP authority" {
    const Call = @import("../system_catalog/server_call.zig").Call;
    const request: Call = .{ .query_population_prepare = .{ .namespace_id = 2, .logical_name = "projection", .materialized_view = true, .physical_name = "table:11111111111111111111111111111111", .candidate = .{ .table_id = 0, .name = "", .schema_json = "{}" } } };
    try std.testing.expect(request.requiresAdministrativeGrant());
    try std.testing.expect(request.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!request.isMutation());
    try expectCatalogAdministrativeGrants(&.{request});
}

test "SQL scope retirement population job admission observation cancellation require exact administrative HTTP authority" {
    const wire = @import("query_population_job.zig");
    const jobs = @import("../api/restore_jobs.zig");
    const ref: wire.Reference = .{ .job_id = try jobs.jobIdForIdempotency(std.testing.allocator, "population", "capture"), .namespace = "population", .key = "capture", .fingerprint = &@as([64]u8, @splat('a')), .plan_digest = @splat(2) };
    try expectCatalogAdministrativeGrants(&.{
        .{ .query_population_job = .{ .admit = .{ .scope = .cluster, .source_kind = .query_population, .backup_id = "definition", .location = "metadata://query-population", .connection = "internal", .idempotency_namespace = "population", .idempotency_key = "capture", .table_names = &.{"projection"}, .generation_plan_json = "{}" } } },
        .{ .query_population_job = .{ .observe = ref } },
        .{ .query_population_job = .{ .cancel = ref } },
    });
}

test "system catalog read identity avoids diagnostic inventories and fences replacement" {
    const Fixture = struct {
        reads: usize = 0,
        replace_identity: bool = false,
        status_reads: usize = 0,
        index_reads: usize = 0,
        schema_reads: usize = 0,
        schema_submits: usize = 0,
        schema_command: ?[]const u8 = null,
        schema_error: ?anyerror = null,
        schema_effect: bool = false,
        scope_supersession_ready: bool = false,
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn identity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            return .{
                .metadata_group_id = 1,
                .metadata_incarnation = if (self.replace_identity and self.reads % 2 == 0)
                    "22222222222222222222222222222222".*
                else
                    "11111111111111111111111111111111".*,
            };
        }
        fn catalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            try context.ensureActive();
            if (call == .sql_prepared_read) {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try std.testing.expect(context.setting_admin);
                context.sql_scope_supersession_ready.?.* = self.scope_supersession_ready;
            }
            if (call == .schema_validation_submit) {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.schema_submits += 1;
                try std.testing.expect(context.schema_validation_authority);
                try std.testing.expect(!context.index_publication_authority);
                try std.testing.expect(!context.fk_generation_publication_authority);
                try std.testing.expectEqual(call.requiresAdministrativeGrant(), context.setting_admin);
                try std.testing.expectEqualSlices(u8, self.schema_command.?, call.schema_validation_submit);
                if (self.schema_effect) context.markSQLSubmission();
                if (self.schema_error) |err| return err;
            }
            if (call == .policy_publication_status) {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.status_reads += 1;
                try std.testing.expect(context.row_policy_install_authority);
                try std.testing.expect(!context.setting_admin);
            }
            if (call.isRelationalIndexOwnerCall()) {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.index_reads += 1;
                try std.testing.expect(context.index_publication_authority);
                try std.testing.expect(!context.fk_generation_publication_authority);
                try std.testing.expect(!context.setting_admin);
            }
            if (call.schemaValidationLookup() != null) {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.schema_reads += 1;
                try std.testing.expect(context.schema_validation_authority);
                try std.testing.expect(!context.index_publication_authority);
                try std.testing.expect(!context.fk_generation_publication_authority);
                try std.testing.expect(!context.setting_admin);
                if (call == .schema_validation_owner_read and call.schema_validation_owner_read.projection == .inputs) return alloc.dupe(u8, "\x00\xffASVI-transport-fixture");
                if (call == .schema_validation_receipt_read) return std.json.Stringify.valueAlloc(alloc, @import("schema_validation/receipt.zig").Observation{ .lookup = call.schema_validation_receipt_read.lookup }, .{});
            }
            return alloc.dupe(u8, "{}");
        }
    };
    const alloc = std.testing.allocator;
    var fixture = Fixture{};
    var vtable = AdminSource.VTable{
        .status = Fixture.status,
        .admin_snapshot = Fixture.snapshot,
        .free_admin_snapshot = Fixture.freeSnapshot,
        .system_catalog = Fixture.catalog,
        .catalog_identity = Fixture.identity,
    };
    var server = MetadataHttpServer.init(alloc, .{ .setting_authority_secret = "separate-setting-authority-secret", .setting_authority_issuer = "cluster-a" }, .{ .ptr = &fixture, .vtable = &vtable });
    const body = try std.json.Stringify.valueAlloc(alloc, @as(@import("../system_catalog/server_call.zig").Call, .snapshot), .{});
    defer alloc.free(body);
    for ([_]u16{ 200, 503, 426 }) |expected| {
        fixture.reads = 0;
        fixture.replace_identity = expected == 503;
        if (expected == 426) vtable.catalog_identity = null;
        var request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
        defer request.deinit();
        try request.setBody(body);
        try request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
        try request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
        try request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
        var ctx = httpx.Context.init(alloc, std.testing.io, &request);
        defer ctx.deinit();
        var response = try server.metadataSystemCatalog(&ctx);
        defer response.deinit();
        try std.testing.expectEqual(expected, response.status.code);
        try std.testing.expectEqual(@as(usize, if (expected == 426) 0 else 2), fixture.reads);
        if (expected == 200) {
            try std.testing.expectEqualStrings("{}", response.body.?);
            try std.testing.expectEqualStrings("11111111111111111111111111111111", response.headers.get("x-antfly-catalog-metadata-incarnation").?);
        }
    }
    {
        const authority = @import("../system_catalog/setting_authority.zig");
        const header = @import("http_client.zig").MetadataHttpClient.sql_scope_supersession_header;
        const prepared = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .sql_prepared_read = .{ .operation = @splat(1) } }, .{});
        defer alloc.free(prepared);
        const grant = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .admin, prepared, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(grant);
        vtable.catalog_identity = Fixture.identity;
        fixture.replace_identity = false;
        for ([_]bool{ false, true }) |ready| {
            fixture.scope_supersession_ready = ready;
            var request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
            defer request.deinit();
            try request.setBody(prepared);
            try request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            try request.headers.append(@import("../api/internal_service_auth.zig").header_name, "host-verified-service-token");
            try request.headers.append(authority.header_name, grant);
            var ctx = httpx.Context.init(alloc, std.testing.io, &request);
            defer ctx.deinit();
            var response = try server.metadataSystemCatalog(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
            try std.testing.expectEqualStrings("{}", response.body.?);
            if (ready) {
                try std.testing.expectEqualStrings("1", response.headers.get(header).?);
            } else {
                try std.testing.expect(response.headers.get(header) == null);
            }
        }
        vtable.catalog_identity = null;
    }
    // The principal-independent publication stamp needs a service token, but
    // no body-bound setting grant. A tokenless legacy-migration request cannot
    // acquire even this narrow read authority.
    const status_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .policy_publication_status = 7 }, .{});
    defer alloc.free(status_body);
    var status_request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
    defer status_request.deinit();
    try status_request.setBody(status_body);
    try status_request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
    try status_request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
    try status_request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
    var unauthenticated_ctx = httpx.Context.init(alloc, std.testing.io, &status_request);
    defer unauthenticated_ctx.deinit();
    var unauthenticated = try server.metadataSystemCatalog(&unauthenticated_ctx);
    defer unauthenticated.deinit();
    try std.testing.expectEqual(@as(u16, 403), unauthenticated.status.code);
    try std.testing.expectEqual(@as(usize, 0), fixture.status_reads);
    vtable.catalog_identity = Fixture.identity;
    try status_request.headers.append(@import("../api/internal_service_auth.zig").header_name, "host-verified-service-token");
    var authenticated_ctx = httpx.Context.init(alloc, std.testing.io, &status_request);
    defer authenticated_ctx.deinit();
    var authenticated = try server.metadataSystemCatalog(&authenticated_ctx);
    defer authenticated.deinit();
    try std.testing.expectEqual(@as(u16, 200), authenticated.status.code);
    try std.testing.expectEqual(@as(usize, 1), fixture.status_reads);
    // A caller cannot smuggle the native setting-admin capability through
    // the service-authenticated catalog JSON route.
    const admin_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .setting_mutate = .{ .drop = "app.tenant" } }, .{});
    defer alloc.free(admin_body);
    var admin_request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
    defer admin_request.deinit();
    try admin_request.setBody(admin_body);
    var admin_ctx = httpx.Context.init(alloc, std.testing.io, &admin_request);
    defer admin_ctx.deinit();
    var rejected = try server.metadataSystemCatalog(&admin_ctx);
    defer rejected.deinit();
    try std.testing.expectEqual(@as(u16, 403), rejected.status.code);
    // Even a service-authenticated caller cannot invent an administrator
    // grant; the second proof is signed over this exact mutation body.
    const service_auth = @import("../api/internal_service_auth.zig");
    const service_token = try service_auth.tokenAlloc(alloc, .{ .secret = "0123456789abcdef0123456789abcdef", .issuer = "cluster-a" }, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
    defer alloc.free(service_token);
    try admin_request.headers.append(service_auth.header_name, service_token);
    try admin_request.headers.append(@import("../system_catalog/setting_authority.zig").header_name, "v1:9999999999:0000");
    var spoofed_ctx = httpx.Context.init(alloc, std.testing.io, &admin_request);
    defer spoofed_ctx.deinit();
    var spoofed = try server.metadataSystemCatalog(&spoofed_ctx);
    defer spoofed.deinit();
    try std.testing.expectEqual(@as(u16, 403), spoofed.status.code);
    const scope_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .setting_snapshot = .{ .principal = "alice", .database = "main" } }, .{});
    defer alloc.free(scope_body);
    const authority = @import("../system_catalog/setting_authority.zig");
    const read_grant = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .read, scope_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
    defer alloc.free(read_grant);
    var read_request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
    defer read_request.deinit();
    try read_request.setBody(scope_body);
    try read_request.headers.append(service_auth.header_name, service_token);
    try read_request.headers.append(authority.header_name, read_grant);
    try read_request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
    try read_request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
    try read_request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
    var read_ctx = httpx.Context.init(alloc, std.testing.io, &read_request);
    defer read_ctx.deinit();
    vtable.catalog_identity = Fixture.identity;
    var read_response = try server.metadataSystemCatalog(&read_ctx);
    defer read_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), read_response.status.code);
    try read_request.setBody("{\"setting_snapshot\":{\"principal\":\"mallory\",\"database\":\"main\"}}");
    var changed_ctx = httpx.Context.init(alloc, std.testing.io, &read_request);
    defer changed_ctx.deinit();
    var changed = try server.metadataSystemCatalog(&changed_ctx);
    defer changed.deinit();
    try std.testing.expectEqual(@as(u16, 403), changed.status.code);
    const index_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .relational_index_owner_decision = .{
        .table_id = 1,
        .group_id = 2,
        .id = @splat(3),
        .operation = .fence,
    } }, .{});
    defer alloc.free(index_body);
    const index_grant = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .read, index_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
    defer alloc.free(index_grant);
    var index_request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
    defer index_request.deinit();
    try index_request.setBody(index_body);
    try index_request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
    try index_request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
    try index_request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
    {
        var denied_ctx = httpx.Context.init(alloc, std.testing.io, &index_request);
        defer denied_ctx.deinit();
        var denied = try server.metadataSystemCatalog(&denied_ctx);
        defer denied.deinit();
        try std.testing.expectEqual(@as(u16, 403), denied.status.code);
    }
    try index_request.headers.append(service_auth.header_name, service_token);
    {
        var denied_ctx = httpx.Context.init(alloc, std.testing.io, &index_request);
        defer denied_ctx.deinit();
        var denied = try server.metadataSystemCatalog(&denied_ctx);
        defer denied.deinit();
        try std.testing.expectEqual(@as(u16, 403), denied.status.code);
    }
    try index_request.headers.append(authority.header_name, index_grant);
    {
        var granted_ctx = httpx.Context.init(alloc, std.testing.io, &index_request);
        defer granted_ctx.deinit();
        var granted = try server.metadataSystemCatalog(&granted_ctx);
        defer granted.deinit();
        try std.testing.expectEqual(@as(u16, 200), granted.status.code);
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.index_reads);
    for ([_]@import("schema_validation/read.zig").OwnerReadRequest{
        .{ .lookup = .{ .group = 1, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) }, .ordinal = 0 },
        .{ .lookup = .{ .group = 1, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) }, .ordinal = 0, .projection = .inputs },
    }) |read| {
        const call: @import("../system_catalog/server_call.zig").Call = .{ .schema_validation_owner_read = read };
        const read_body = try std.json.Stringify.valueAlloc(alloc, call, .{});
        defer alloc.free(read_body);
        const good = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .read, read_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(good);
        const wrong = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .admin, read_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(wrong);
        for (0..4) |mode| {
            var req = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
            defer req.deinit();
            try req.setBody(read_body);
            try req.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try req.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try req.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            if (mode != 0) try req.headers.append(service_auth.header_name, service_token);
            if (mode != 1) try req.headers.append(authority.header_name, if (mode == 2) wrong else good);
            var ctx = httpx.Context.init(alloc, std.testing.io, &req);
            defer ctx.deinit();
            var response = try server.metadataSystemCatalog(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, if (mode == 3) 200 else 403), response.status.code);
            if (mode != 3) continue;
            try std.testing.expectEqualStrings(read.contentType(), response.headers.get("content-type").?);
            try std.testing.expectEqualStrings("no-store", response.headers.get("cache-control").?);
            try std.testing.expectEqualSlices(u8, if (read.projection == .inputs) "\x00\xffASVI-transport-fixture" else "{}", response.body.?);
            var changed_call = call;
            changed_call.schema_validation_owner_read.lookup.id[0] ^= 1;
            const changed_body = try std.json.Stringify.valueAlloc(alloc, changed_call, .{});
            defer alloc.free(changed_body);
            try req.setBody(changed_body);
            var tampered_ctx = httpx.Context.init(alloc, std.testing.io, &req);
            defer tampered_ctx.deinit();
            var tampered = try server.metadataSystemCatalog(&tampered_ctx);
            defer tampered.deinit();
            try std.testing.expectEqual(@as(u16, 403), tampered.status.code);
        }
    }
    try std.testing.expectEqual(@as(usize, 2), fixture.schema_reads);
    {
        const receipts = @import("schema_validation/receipt.zig");
        const lookup: @import("schema_validation/read.zig").Lookup = .{ .group = 1, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) };
        const receipt_request: receipts.Request = .{ .lookup = lookup, .expected = .admission };
        const receipt_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .schema_validation_receipt_read = receipt_request }, .{});
        defer alloc.free(receipt_body);
        const grant = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .read, receipt_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(grant);
        for ([_]bool{ false, true }) |authorized| {
            var req = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
            defer req.deinit();
            try req.setBody(receipt_body);
            try req.headers.append(service_auth.header_name, service_token);
            try req.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try req.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try req.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            if (authorized) try req.headers.append(authority.header_name, grant);
            var ctx = httpx.Context.init(alloc, std.testing.io, &req);
            defer ctx.deinit();
            var response = try server.metadataSystemCatalog(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, if (authorized) 200 else 403), response.status.code);
            if (authorized) {
                var observed = try std.json.parseFromSlice(receipts.Observation, alloc, response.body.?, .{});
                defer observed.deinit();
                try std.testing.expect(!try observed.value.isAcknowledged(receipt_request));
                try std.testing.expectEqualStrings("no-store", response.headers.get("cache-control").?);
            }
        }
        try std.testing.expectEqual(@as(usize, 3), fixture.schema_reads);
    }
    // Authorization/framing fixture only: the callback does not admit these
    // synthetic commands. Real command validation belongs to the ledger/store.
    for ([_][]const u8{ "SVBI\x01\x00\x00\x00\xff\x00raw-begin", "raw-owner-command\x00\xff" }) |command| {
        fixture.schema_command = command;
        const admission = @import("schema_validation/ledger.zig").requiresAdmissionAuthority(command);
        const good = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", if (admission) .admin else .read, command, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(good);
        const wrong = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", if (admission) .read else .admin, command, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(wrong);
        const prior_reads = fixture.reads;
        const prior_submits = fixture.schema_submits;
        for (0..7) |mode| {
            var req = try httpx.Request.init(alloc, .POST, routes.Routes.internal_schema_validation);
            defer req.deinit();
            const raw_body = if (mode == 4) try std.fmt.allocPrint(alloc, "{s}tampered", .{command}) else try alloc.dupe(u8, command);
            defer alloc.free(raw_body);
            const json = if (mode == 5) try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .schema_validation_submit = command }, .{}) else null;
            defer if (json) |bytes| alloc.free(bytes);
            try req.setBody(json orelse raw_body);
            try req.headers.append("content-type", if (mode == 6) "application/json" else "application/octet-stream");
            if (mode != 3) try req.headers.append(service_auth.header_name, service_token);
            if (mode != 2) try req.headers.append(authority.header_name, if (mode == 1) wrong else good);
            try req.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try req.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try req.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            var ctx = httpx.Context.init(alloc, std.testing.io, &req);
            defer ctx.deinit();
            var response = if (mode == 5) try server.metadataSystemCatalog(&ctx) else try server.metadataSchemaValidation(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(@as(u16, if (mode == 0) 200 else if (mode >= 5) 415 else 403), response.status.code);
            try std.testing.expectEqualStrings(if (mode == 0) routes.Routes.raft_mutation_outcome_committed else routes.Routes.raft_mutation_outcome_not_proposed, response.headers.get(routes.Routes.raft_mutation_outcome_header).?);
            if (mode == 0) try std.testing.expectEqualStrings("no-store", response.headers.get("cache-control").?);
        }
        try std.testing.expectEqual(prior_reads, fixture.reads);
        try std.testing.expectEqual(prior_submits + 1, fixture.schema_submits);
        for ([_]struct { failure: anyerror, submitted: bool }{
            .{ .failure = error.CatalogOccupancyNotReady, .submitted = false },
            .{ .failure = error.MetadataMutationOutcomeUnknown, .submitted = true },
            .{ .failure = error.MetadataSnapshotHeadMismatch, .submitted = false },
            .{ .failure = error.MetadataSnapshotHeadMismatch, .submitted = true },
        }) |case| {
            fixture.schema_error = case.failure;
            fixture.schema_effect = case.submitted;
            var req = try httpx.Request.init(alloc, .POST, routes.Routes.internal_schema_validation);
            defer req.deinit();
            try req.setBody(command);
            try req.headers.append("content-type", "application/octet-stream");
            try req.headers.append(service_auth.header_name, service_token);
            try req.headers.append(authority.header_name, good);
            try req.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try req.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try req.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            var ctx = httpx.Context.init(alloc, std.testing.io, &req);
            defer ctx.deinit();
            var response = try server.metadataSchemaValidation(&ctx);
            defer response.deinit();
            try std.testing.expectEqual(if (case.submitted) system_catalog.httpStatus(case.failure) else @as(u16, 503), response.status.code);
            try std.testing.expectEqualStrings(if (!fixture.schema_effect) routes.Routes.raft_mutation_outcome_not_proposed else routes.Routes.raft_mutation_outcome_unknown, response.headers.get(routes.Routes.raft_mutation_outcome_header).?);
        }
        fixture.schema_error = null;
        fixture.schema_effect = false;
    }
    const index_ack = try @import("relational_index/publication.zig").testing.fencedAck();
    const Call = @import("../system_catalog/server_call.zig").Call;
    for ([_]Call{ .{ .relational_index_owner_ack = index_ack }, .{ .relational_index_owner_ack_status = index_ack } }) |call| {
        const ack_body = try std.json.Stringify.valueAlloc(alloc, call, .{});
        defer alloc.free(ack_body);
        var ack_request = try httpx.Request.init(alloc, .POST, "/internal/v1/system-catalog");
        defer ack_request.deinit();
        try ack_request.setBody(ack_body);
        try ack_request.headers.append(service_auth.header_name, service_token);
        try ack_request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
        try ack_request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
        try ack_request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
        {
            var denied_ctx = httpx.Context.init(alloc, std.testing.io, &ack_request);
            defer denied_ctx.deinit();
            var denied = try server.metadataSystemCatalog(&denied_ctx);
            defer denied.deinit();
            try std.testing.expectEqual(@as(u16, 403), denied.status.code);
        }
        const grant = try authority.sign(alloc, "separate-setting-authority-secret", "cluster-a", .read, ack_body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
        defer alloc.free(grant);
        try ack_request.headers.append(authority.header_name, grant);
        var granted_ctx = httpx.Context.init(alloc, std.testing.io, &ack_request);
        defer granted_ctx.deinit();
        var granted = try server.metadataSystemCatalog(&granted_ctx);
        defer granted.deinit();
        try std.testing.expectEqual(@as(u16, 200), granted.status.code);
    }
    try std.testing.expectEqual(@as(usize, 3), fixture.index_reads);
    const other_body = try std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/server_call.zig").Call{ .relational_index_owner_decision = .{
        .table_id = 1,
        .group_id = 2,
        .id = @splat(3),
        .operation = .cancel,
    } }, .{});
    defer alloc.free(other_body);
    try index_request.setBody(other_body);
    {
        var denied_ctx = httpx.Context.init(alloc, std.testing.io, &index_request);
        defer denied_ctx.deinit();
        var denied = try server.metadataSystemCatalog(&denied_ctx);
        defer denied.deinit();
        try std.testing.expectEqual(@as(u16, 403), denied.status.code);
    }
    try std.testing.expectEqual(@as(usize, 3), fixture.index_reads);
}

test "system catalog forwarding retains its executor clock and tighter ingress deadline" {
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 7 * std.time.ns_per_s });
    defer clock.deinit();
    var request = try httpx.Request.init(std.testing.allocator, .POST, "/internal/v1/system-catalog");
    defer request.deinit();
    var ctx = httpx.Context.init(std.testing.allocator, clock.io(), &request);
    defer ctx.deinit();
    const forwarded = MetadataHttpServer.systemCatalogRequestContext(&ctx, 2000);
    try std.testing.expectEqual(@as(?u64, 9 * std.time.ns_per_s), forwarded.deadline_ns);
    try std.testing.expect(forwarded.deadline_io != null);
    try forwarded.ensureActive();
    ctx.application_deadline_io = clock.io();
    ctx.application_deadline_ns = 8 * std.time.ns_per_s;
    const narrowed = MetadataHttpServer.systemCatalogRequestContext(&ctx, 2000);
    try std.testing.expectEqual(ctx.application_deadline_ns, narrowed.deadline_ns);
    try clock.advance(std.time.ns_per_s);
    try std.testing.expectError(error.DeadlineExceeded, narrowed.ensureActive());
    try std.testing.expectError(error.DeadlineExceeded, MetadataHttpServer.systemCatalogRequestContext(&ctx, 2000).ensureActive());
    // Native ingress contracts are translated once, without refreshing them.
    ctx.application_deadline_io = null;
    ctx.application_deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, MetadataHttpServer.systemCatalogRequestContext(&ctx, 2000).ensureActive());
}

test "metadata routing server converts relative budget to local deadline" {
    const RoutingSource = struct {
        const tables = [_]metadata_table_manager.TableRecord{
            .{
                .table_id = 7,
                .name = "docs",
                .placement_role = "data",
                .schema_json = "{\"document\":{}}",
                .indexes_json = "{\"full_text_index_v0\":{\"kind\":\"full_text\"}}",
            },
        };
        const ranges = [_]metadata_table_manager.RangeRecord{
            .{ .range_id = 4, .group_id = 71, .table_id = 7, .start_key = "", .end_key = null },
        };

        observed_deadline_ns: ?u64 = null,
        observed_change_token: ?metadata_api.CatalogRoutingChangeToken = null,
        observed_confirm_absence: bool = false,
        observed_table_name: bool = false,
        point_reads: usize = 0,
        publication_pending: bool = false,

        fn iface(self: *@This()) AdminSource {
            return .{ .ptr = self, .vtable = &.{
                .status = status,
                .admin_snapshot = adminSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .routing_snapshot = routingSnapshot,
                .table_routing_snapshot = tableRoutingSnapshot,
                .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                .linearizable_table_projection = linearizableTablePoint,
                .linearizable_table_routing_snapshot = linearizableTableRoutingSnapshot,
                .free_routing_snapshot = freeRoutingSnapshot,
                .wait_for_routing_change = waitForRoutingChange,
            } };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observed_deadline_ns = deadline_ns;
            return .{
                .metadata_group_id = 1,
                .catalog_revision = 9,
                .change_token = .{ .metadata_group_id = 1, .revision = 9 },
                .tables = @constCast(tables[0..]),
                .ranges = @constCast(ranges[0..]),
            };
        }

        fn linearizableRoutingSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
            return routingSnapshot(ptr, request.deadline_ns);
        }

        fn linearizableTablePoint(ptr: *anyopaque, name: []const u8, _: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", name);
            if (self.publication_pending) return error.CatalogPublicationProofPending;
            self.point_reads += 1;
            return .{
                .metadata_group_id = 1,
                .catalog_revision = 9,
                .change_token = .{ .metadata_group_id = 1, .revision = 9 },
                .tables = @constCast(&tables),
                .ranges = @constCast(&ranges),
            };
        }

        fn tableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observed_table_name = std.mem.eql(u8, table_name, "docs");
            return routingSnapshot(ptr, deadline_ns);
        }

        fn linearizableTableRoutingSnapshot(ptr: *anyopaque, table_name: []const u8, request: operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
            return tableRoutingSnapshot(ptr, table_name, request.deadline_ns);
        }

        fn freeRoutingSnapshot(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}

        fn waitForRoutingChange(ptr: *anyopaque, observed_token: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) !metadata_api.CatalogRoutingChangeResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observed_change_token = observed_token;
            self.observed_deadline_ns = deadline_ns;
            self.observed_confirm_absence = confirm_absence;
            return .{ .token = .{ .revision = 9 }, .disposition = .advanced, .changed = true };
        }
    };

    var source = RoutingSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer request.deinit();
    try request.headers.append(routes.routing_remaining_ms_header, "250");
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();

    const before_ns = platform_time.monotonicNs();
    var response = try server.metadataRoutingSnapshot(&ctx);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    const observed = source.observed_deadline_ns orelse return error.TestExpectedDeadline;
    try std.testing.expect(observed >= before_ns + 250 * std.time.ns_per_ms);
    try std.testing.expect(observed <= platform_time.monotonicNs() + 250 * std.time.ns_per_ms);

    var default_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer default_request.deinit();
    var default_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &default_request);
    defer default_ctx.deinit();
    const default_before_ns = platform_time.monotonicNs();
    try MetadataHttpServer.applyRoutingBudget(&default_ctx);
    const default_deadline_ns = default_ctx.application_deadline_ns orelse return error.TestExpectedDeadline;
    try std.testing.expect(default_deadline_ns >= default_before_ns + (MetadataHttpServer.max_routing_request_budget_ms - 100) * std.time.ns_per_ms);
    try std.testing.expect(default_deadline_ns <= platform_time.monotonicNs() + MetadataHttpServer.max_routing_request_budget_ms * std.time.ns_per_ms);

    var capped_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer capped_request.deinit();
    try capped_request.headers.append(routes.routing_remaining_ms_header, "60000");
    var capped_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &capped_request);
    defer capped_ctx.deinit();
    const capped_before_ns = platform_time.monotonicNs();
    try MetadataHttpServer.applyRoutingBudget(&capped_ctx);
    const capped_deadline_ns = capped_ctx.application_deadline_ns orelse return error.TestExpectedDeadline;
    try std.testing.expect(capped_deadline_ns >= capped_before_ns + (MetadataHttpServer.max_routing_request_budget_ms - 100) * std.time.ns_per_ms);
    try std.testing.expect(capped_deadline_ns <= platform_time.monotonicNs() + MetadataHttpServer.max_routing_request_budget_ms * std.time.ns_per_ms);

    var ingress_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer ingress_request.deinit();
    try ingress_request.headers.append(routes.routing_remaining_ms_header, "2000");
    var ingress_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &ingress_request);
    defer ingress_ctx.deinit();
    const ingress_deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
    ingress_ctx.application_deadline_ns = ingress_deadline_ns;
    try MetadataHttpServer.applyRoutingBudget(&ingress_ctx);
    try std.testing.expectEqual(ingress_deadline_ns, ingress_ctx.application_deadline_ns.?);

    source.observed_deadline_ns = null;
    var canceled = std.atomic.Value(bool).init(true);
    var canceled_request = try httpx.Request.init(std.testing.allocator, .GET, routes.Routes.routing_snapshot);
    defer canceled_request.deinit();
    var canceled_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &canceled_request);
    defer canceled_ctx.deinit();
    canceled_ctx.cancellation = &canceled;
    var canceled_response = try server.metadataRoutingSnapshot(&canceled_ctx);
    defer canceled_response.deinit();
    try std.testing.expectEqual(@as(u16, 408), canceled_response.status.code);
    try std.testing.expect(source.observed_deadline_ns == null);

    source.observed_deadline_ns = null;
    var linearizable_request = try httpx.Request.init(
        std.testing.allocator,
        .POST,
        routes.Routes.internal_linearizable_routing_snapshot,
    );
    defer linearizable_request.deinit();
    try linearizable_request.headers.append(routes.routing_remaining_ms_header, "125");
    var linearizable_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &linearizable_request);
    defer linearizable_ctx.deinit();
    const linearizable_before_ns = platform_time.monotonicNs();
    var linearizable_response = try server.metadataLinearizableRoutingSnapshot(&linearizable_ctx);
    defer linearizable_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), linearizable_response.status.code);
    const linearizable_observed = source.observed_deadline_ns orelse return error.TestExpectedDeadline;
    try std.testing.expect(linearizable_observed >= linearizable_before_ns + 125 * std.time.ns_per_ms);
    try std.testing.expect(linearizable_observed <= platform_time.monotonicNs() + 125 * std.time.ns_per_ms);

    source.observed_deadline_ns = null;
    var table_request = try httpx.Request.init(
        std.testing.allocator,
        .POST,
        routes.Routes.internal_table_routing_snapshot,
    );
    defer table_request.deinit();
    table_request.body = "{\"table_name\":\"docs\"}";
    try table_request.headers.append(routes.routing_remaining_ms_header, "125");
    var table_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &table_request);
    defer table_ctx.deinit();
    var table_response = try server.metadataTableRoutingSnapshot(&table_ctx);
    defer table_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), table_response.status.code);
    try std.testing.expect(source.observed_table_name);
    const parsed_table = try std.json.parseFromSlice(metadata_api.CatalogRoutingSnapshot, std.testing.allocator, table_response.body.?, .{});
    defer parsed_table.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_table.value.tables.len);
    try std.testing.expectEqualStrings("{\"document\":{}}", parsed_table.value.tables[0].schema_json);
    try std.testing.expectEqualStrings("{\"full_text_index_v0\":{\"kind\":\"full_text\"}}", parsed_table.value.tables[0].indexes_json);

    source.observed_deadline_ns = null;
    var change_request = try httpx.Request.init(
        std.testing.allocator,
        .POST,
        routes.Routes.internal_routing_change,
    );
    defer change_request.deinit();
    change_request.body = "{\"observed_token\":{\"metadata_group_id\":4,\"revision\":8},\"confirm_absence\":true}";
    try change_request.headers.append(routes.routing_remaining_ms_header, "100");
    var change_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &change_request);
    defer change_ctx.deinit();
    var change_response = try server.metadataRoutingChange(&change_ctx);
    defer change_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), change_response.status.code);
    try std.testing.expectEqual(@as(u64, 8), source.observed_change_token.?.revision);
    try std.testing.expect(source.observed_confirm_absence);
    const parsed_change = try std.json.parseFromSlice(metadata_api.CatalogRoutingChangeResult, std.testing.allocator, change_response.body.?, .{});
    defer parsed_change.deinit();
    try std.testing.expect(parsed_change.value.changed);
    try std.testing.expectEqual(@as(u64, 9), parsed_change.value.token.revision);

    source.observed_deadline_ns = null;
    var route_request = try httpx.Request.init(
        std.testing.allocator,
        .POST,
        routes.Routes.internal_await_route,
    );
    defer route_request.deinit();
    route_request.body = "{\"query\":{\"table_name\":\"docs\",\"selector\":\"all_ranges\"}}";
    try route_request.headers.append(routes.routing_remaining_ms_header, "100");
    var route_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &route_request);
    defer route_ctx.deinit();
    var route_response = try server.metadataAwaitRoute(&route_ctx);
    defer route_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), route_response.status.code);
    const parsed_route = try std.json.parseFromSlice(metadata_api.CatalogRouteResolveResult, std.testing.allocator, route_response.body.?, .{});
    defer parsed_route.deinit();
    try std.testing.expectEqual(metadata_api.CatalogRouteResolveResult.Disposition.found, parsed_route.value.disposition);
    try std.testing.expectEqual(@as(u64, 71), parsed_route.value.plan.?.groups[0].group_id);
    try std.testing.expectEqual(@as(usize, 1), source.point_reads);
    try std.testing.expect(source.observed_deadline_ns == null);

    source.publication_pending = true;
    var pending_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &route_request);
    defer pending_ctx.deinit();
    var pending_response = try server.metadataAwaitRoute(&pending_ctx);
    defer pending_response.deinit();
    try std.testing.expectEqual(@as(u16, 503), pending_response.status.code);
    try std.testing.expectEqualStrings("CatalogPublicationProofPending", pending_response.body.?);
}

test "metadata http server serves status and filtered admin routes" {
    const FakeSource = struct {
        const incarnation: metadata_api.MetadataClusterIncarnation = "77777777777777777777777777777777".*;
        const voter_set_fingerprint: metadata_api.MetadataRaftVoterSetFingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".*;

        fn iface(_: *@This()) AdminSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .head = head,
                    .runtime_topology = runtimeTopology,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .validate_publication = validatePublication,
                    .validate_table_publication = validateTablePublication,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 77, .metadata_incarnation = incarnation, .metadata_epoch = 5 };
        }

        fn runtimeTopology(_: *anyopaque) !metadata_api.MetadataRuntimeTopology {
            return .{
                .metadata_group_id = 77,
                .metadata_incarnation = incarnation,
                .metadata_raft_local_node_id = 2,
                .metadata_raft_role = "follower",
                .metadata_raft_leader_id = 1,
                .metadata_raft_term = 9,
                .metadata_raft_local_voter = true,
                .metadata_raft_voter_count = 3,
                .metadata_raft_voter_set_fingerprint = voter_set_fingerprint,
                .metadata_raft_learner_count = 2,
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{
                .metadata_group_id = 77,
                .metadata_incarnation = incarnation,
                .metadata_epoch = 5,
                .metadata_raft_voter_set_fingerprint = voter_set_fingerprint,
                .metadata_raft_joint_consensus = true,
                .metadata_raft_learner_count = 2,
                .metrics = .{},
                .projected_tables = 1,
                .projected_tables_with_replication_sources = 1,
                .projected_replication_sources = 2,
                .projected_replication_source_statuses_reseed_recommended = 1,
                .projected_replication_source_lag_millis_max = 34,
                .projected_replication_source_observed_lag_millis_max = 56,
                .projected_replication_source_statuses_with_source_commit_timestamp = 1,
                .projected_ranges = 2,
                .projected_stores = 1,
                .backfill_stores = 1,
                .active_backfills = 2,
            };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_incarnation = incarnation, .metadata_epoch = 5, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{
                    .{ .table_id = 1, .name = "docs", .placement_role = "data" },
                })[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
                    .{ .group_id = 11, .table_id = 1, .doc_identity_shard_id = 10, .doc_identity_range_id = 10, .start_key = "doc:m", .end_key = "doc:z" },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{
                    .{ .store_id = 7, .node_id = 1, .role = "data", .health_class = "healthy", .failure_domain = "rack-a", .active_backfills = 2, .backfill_progress_millis = 350 },
                })[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{
                    .{ .record = .{ .group_id = 10, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = @constCast((&[_]u64{2})[0..]) },
                })[0..]),
                .local_bootstrap_statuses = @constCast((&[_]@import("../raft/host.zig").BootstrapStatus{
                    .{
                        .group_id = 10,
                        .kind = .backup_db_snapshot_restore,
                        .phase = .failed,
                        .attempts = 2,
                        .last_updated_at_millis = 1234,
                        .last_error = "InvalidBackupLocation",
                        .backup_id = "snap1",
                        .snapshot_path = "snap1/groups/10",
                    },
                })[0..]),
                .replication_source_statuses = @constCast((&[_]metadata_table_manager.ReplicationSourceStatusRecord{
                    .{
                        .table_id = 1,
                        .source_ordinal = 0,
                        .source_kind = "postgres",
                        .external_table = "users",
                        .cutover_mode = "exported_snapshot",
                        .slot_name = "antfly_postgres_users_docs",
                        .publication_name = "antfly_pub_postgres_users_docs",
                        .phase = "snapshot",
                        .checkpoint = "lsn:0/16B6A50",
                        .snapshot_offset = 2,
                        .prepared_checkpoint = "lsn:0/16B6A50",
                        .stream_checkpoint = "lsn:0/16B6A50",
                        .lag_records = 12,
                        .lag_millis = 34,
                        .last_source_commit_at_ms = 1200,
                        .updated_at_ms = 555,
                    },
                })[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{
                    .{ .transition_id = 9001, .attempt_epoch = 1, .source_group_id = 10, .destination_group_id = 12, .phase = .bootstrap_peer },
                })[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{
                    .{ .transition_id = 9010, .donor_group_id = 11, .receiver_group_id = 10, .phase = .prepare },
                })[0..]),
                .merged_group_statuses = @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                    .{
                        .group_id = 10,
                        .doc_identity_reassignment_active = true,
                        .doc_identity = .{
                            .namespace_table_id = 1,
                            .namespace_shard_id = 10,
                            .namespace_range_id = 10,
                            .next_ordinal = 6,
                            .allocated_ordinals = 5,
                            .live_ordinals = 5,
                        },
                    },
                })[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn validatePublication(_: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
            var snapshot = try adminSnapshot(undefined);
            return contract.matches(&snapshot);
        }

        fn validateTablePublication(_: *anyopaque, contract: metadata_api.CatalogTablePublicationContract) !bool {
            var snapshot = try adminSnapshot(undefined);
            return contract.matches(&snapshot);
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{
        .internal_service_auth_capability = "v1; mode=migration",
    }, source.iface());

    var topology_resp = try server.executeTypedHandlerForTest(.GET, routes.Routes.runtime_topology, &.{}, MetadataHttpServer.metadataRuntimeTopology);
    defer topology_resp.deinit();
    try std.testing.expectEqual(@as(u16, 200), topology_resp.status.code);
    try std.testing.expectEqualStrings(
        "v1; mode=migration",
        topology_resp.headers.get("x-antfly-internal-service-auth").?,
    );
    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        "{\"metadata_group_id\":77,\"metadata_raft_local_node_id\":2,\"metadata_raft_role\":\"follower\",\"metadata_raft_leader_id\":1,\"metadata_raft_term\":9,\"metadata_raft_local_voter\":true,\"metadata_raft_voter_count\":3,\"metadata_raft_learner_count\":2}",
        topology_resp.body.?,
    );
    try std.testing.expect(std.mem.indexOf(u8, topology_resp.body.?, "\"projected_tables\"") == null);

    var status_resp = try server.executeTypedHandlerForTest(.GET, routes.Routes.status, &.{}, MetadataHttpServer.metadataStatus);
    defer status_resp.deinit();
    try std.testing.expectEqual(@as(u16, 200), status_resp.status.code);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"metadata_group_id\":77") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"metadata_raft_voter_set_fingerprint\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"metadata_raft_joint_consensus\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"metadata_raft_learner_count\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_tables_with_replication_sources\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_replication_sources\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_replication_source_lag_millis_max\":34") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_replication_source_observed_lag_millis_max\":56") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_replication_source_statuses_with_source_commit_timestamp\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"projected_replication_source_statuses_reseed_recommended\":1") != null);

    const table_params = [_]httpx.RouteParam{.{ .name = "table_id", .value = "1" }};
    var ranges_resp = try server.executeTypedHandlerForTest(.GET, "/metadata/v1/tables/1/ranges", &table_params, MetadataHttpServer.metadataTableRanges);
    defer ranges_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, ranges_resp.body.?, "\"group_id\":10") != null);
    try std.testing.expect(std.mem.indexOf(u8, ranges_resp.body.?, "\"group_id\":11") != null);
    try std.testing.expect(std.mem.indexOf(u8, ranges_resp.body.?, "\"doc_identity_shard_id\":10") != null);
    try std.testing.expect(std.mem.indexOf(u8, ranges_resp.body.?, "\"doc_identity_range_id\":10") != null);

    const group_params = [_]httpx.RouteParam{.{ .name = "group_id", .value = "10" }};
    var placement_resp = try server.executeTypedHandlerForTest(.GET, "/metadata/v1/groups/10/placement", &group_params, MetadataHttpServer.metadataGroupPlacement);
    defer placement_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, placement_resp.body.?, "\"group_id\":10") != null);

    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "1" }};
    var shutdown_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/1/shutdown", &node_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer shutdown_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, shutdown_resp.body.?, "\"phase\":\"active\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, shutdown_resp.body.?, "\"safe_to_terminate\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, shutdown_resp.body.?, "\"pending_groups\":[10]") != null);

    var snapshot_resp = try server.executeTypedHandlerForTest(.GET, routes.Routes.admin_snapshot, &.{}, MetadataHttpServer.metadataSnapshot);
    defer snapshot_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"local_bootstrap_statuses\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"phase\":\"failed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"backup_id\":\"snap1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"snapshot_path\":\"snap1/groups/10\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"replication_source_statuses\"") != null);

    const publication_body = try std.json.Stringify.valueAlloc(std.testing.allocator, metadata_api.CatalogPublicationContract{
        .metadata_group_id = 77,
        .metadata_incarnation = FakeSource.incarnation,
        .table_id = 1,
        .table_name = "docs",
        .schema_json = "",
        .indexes_json = "{}",
        .range = .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
    }, .{});
    defer std.testing.allocator.free(publication_body);
    var publication_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_catalog_publication_check, &.{}, publication_body, MetadataHttpServer.metadataCatalogPublicationCheck);
    defer publication_resp.deinit();
    try std.testing.expectEqual(@as(u16, 204), publication_resp.status.code);
    const table_publication_body = try std.json.Stringify.valueAlloc(std.testing.allocator, metadata_api.CatalogTablePublicationContract{
        .metadata_group_id = 77,
        .metadata_incarnation = FakeSource.incarnation,
        .table_id = 1,
        .table_name = "docs",
        .schema_json = "",
        .indexes_json = "{}",
        .topology = metadata_api.catalogTableTopology(1, (&[_]metadata_table_manager.RangeRecord{
            .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
            .{ .group_id = 11, .table_id = 1, .doc_identity_shard_id = 10, .doc_identity_range_id = 10, .start_key = "doc:m", .end_key = "doc:z" },
        })[0..]),
    }, .{});
    defer std.testing.allocator.free(table_publication_body);
    var table_publication_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_catalog_table_publication_check, &.{}, table_publication_body, MetadataHttpServer.metadataCatalogTablePublicationCheck);
    defer table_publication_resp.deinit();
    try std.testing.expectEqual(@as(u16, 204), table_publication_resp.status.code);
    const foreign_group_publication_body = try std.json.Stringify.valueAlloc(std.testing.allocator, metadata_api.CatalogPublicationContract{
        .metadata_group_id = 78,
        .metadata_incarnation = FakeSource.incarnation,
        .table_id = 1,
        .table_name = "docs",
        .schema_json = "",
        .indexes_json = "{}",
        .range = .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
    }, .{});
    defer std.testing.allocator.free(foreign_group_publication_body);
    var foreign_group_publication_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_catalog_publication_check, &.{}, foreign_group_publication_body, MetadataHttpServer.metadataCatalogPublicationCheck);
    defer foreign_group_publication_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), foreign_group_publication_resp.status.code);
    const foreign_incarnation_publication_body = try std.json.Stringify.valueAlloc(std.testing.allocator, metadata_api.CatalogPublicationContract{
        .metadata_group_id = 77,
        .metadata_incarnation = "78787878787878787878787878787878".*,
        .table_id = 1,
        .table_name = "docs",
        .schema_json = "",
        .indexes_json = "{}",
        .range = .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
    }, .{});
    defer std.testing.allocator.free(foreign_incarnation_publication_body);
    var foreign_incarnation_publication_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_catalog_publication_check, &.{}, foreign_incarnation_publication_body, MetadataHttpServer.metadataCatalogPublicationCheck);
    defer foreign_incarnation_publication_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), foreign_incarnation_publication_resp.status.code);
    const stale_publication_body = try std.json.Stringify.valueAlloc(std.testing.allocator, metadata_api.CatalogPublicationContract{
        .metadata_group_id = 77,
        .metadata_incarnation = FakeSource.incarnation,
        .table_id = 1,
        .table_name = "docs",
        .schema_json = "",
        .indexes_json = "{}",
        .range = .{ .group_id = 10, .table_id = 1, .start_key = "doc:b", .end_key = "doc:m" },
    }, .{});
    defer std.testing.allocator.free(stale_publication_body);
    var stale_publication_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_catalog_publication_check, &.{}, stale_publication_body, MetadataHttpServer.metadataCatalogPublicationCheck);
    defer stale_publication_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), stale_publication_resp.status.code);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"replication_source_action_hints\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"source_kind\":\"postgres\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"external_table\":\"users\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"cutover_mode\":\"exported_snapshot\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"slot_name\":\"antfly_postgres_users_docs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"publication_name\":\"antfly_pub_postgres_users_docs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"snapshot_offset\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"prepared_checkpoint\":\"lsn:0/16B6A50\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"stream_checkpoint\":\"lsn:0/16B6A50\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"lag_records\":12") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"lag_millis\":34") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"last_source_commit_at_ms\":1200") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"doc_identity_shard_id\":10") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"doc_identity_range_id\":10") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"merged_group_statuses\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"doc_identity_reassignment_active\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_resp.body.?, "\"namespace_range_id\":10") != null);

    var active_resp = try server.executeTypedHandlerForTest(.GET, routes.Routes.active_transitions, &.{}, MetadataHttpServer.metadataActiveTransitions);
    defer active_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, active_resp.body.?, "\"transition_id\":9001") != null);
    try std.testing.expect(std.mem.indexOf(u8, active_resp.body.?, "\"transition_id\":9010") != null);
}

test "metadata http server preserves extension-owned table drop conflicts" {
    const FakeSource = struct {
        fn iface(_: *@This()) AdminSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .drop_table = dropTable,
                    .update_schema = updateSchema,
                    .create_index = createIndex,
                    .drop_index = dropIndex,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 77, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        pub fn dropTable(_: *anyopaque, _: std.mem.Allocator, name: []const u8) !void {
            if (std.mem.eql(u8, name, "parent")) return error.ConstraintRetirementRequired;
            return error.ExtensionOwnedObject;
        }

        pub fn updateSchema(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.ExtensionOwnedObject;
        }

        pub fn createIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8) !void {
            return error.ExtensionOwnedObject;
        }

        pub fn dropIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.ExtensionOwnedObject;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "memories" }};
    const index_params = [_]httpx.RouteParam{
        .{ .name = "table_name", .value = "memories" },
        .{ .name = "index_name", .value = "memory_text" },
    };

    var schema_resp = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/tables/memories/schema", &table_params, "{}", MetadataHttpServer.metadataUpdateTableSchema);
    defer schema_resp.deinit();
    try std.testing.expectEqual(@as(u16, 405), schema_resp.status.code);

    var create_index_resp = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/tables/memories/indexes/memory_text", &index_params, "{\"type\":\"full_text\"}", MetadataHttpServer.metadataCreateTableIndex);
    defer create_index_resp.deinit();
    try std.testing.expectEqual(@as(u16, 405), create_index_resp.status.code);

    var drop_index_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/tables/memories/indexes/memory_text", &index_params, MetadataHttpServer.metadataDropTableIndex);
    defer drop_index_resp.deinit();
    try std.testing.expectEqual(@as(u16, 405), drop_index_resp.status.code);

    var drop_table_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/tables/memories", &table_params, MetadataHttpServer.metadataDropTable);
    defer drop_table_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), drop_table_resp.status.code);
    try std.testing.expectEqualStrings(
        routes.Routes.table_mutation_error_extension_owned,
        drop_table_resp.headers.get(routes.Routes.table_mutation_error_header).?,
    );

    const parent = [_]httpx.RouteParam{.{ .name = "table_name", .value = "parent" }};
    var blocked = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/tables/parent", &parent, MetadataHttpServer.metadataDropTable);
    defer blocked.deinit();
    try std.testing.expectEqual(@as(u16, 409), blocked.status.code);
    try std.testing.expectEqualStrings(routes.Routes.table_mutation_error_constraint_retirement, blocked.headers.get(routes.Routes.table_mutation_error_header).?);
    try std.testing.expectEqualStrings(routes.Routes.raft_mutation_outcome_not_proposed, blocked.headers.get(routes.Routes.raft_mutation_outcome_header).?);
}

test "index alias metadata http server replaces a table definition through compare-and-swap" {
    const FakeSource = struct {
        replaced: bool = false,
        reject_not_leader: bool = false,
        rejection: ?anyerror = null,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .replace_table_definition = replaceTableDefinition,
                    .replace_table_definition_stamped = replaceTableDefinitionStamped,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn replaceTableDefinition(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.reject_not_leader) return error.NotLeader;
            if (self.rejection) |err| return err;
            if (expected.table_id != 42 or !std.mem.eql(u8, expected.description, "original")) return error.TableGenerationChanged;
            try std.testing.expectEqual(@as(u64, 42), replacement.table_id);
            try std.testing.expectEqualStrings("docs", replacement.name);
            try std.testing.expectEqualStrings("restored", replacement.description);
            self.replaced = true;
        }

        fn replaceTableDefinitionStamped(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            try replaceTableDefinition(ptr, expected, replacement);
            return .{
                .metadata_group_id = 1,
                .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                .term = 2,
                .index = 3,
            };
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};
    var response = try server.executeTypedHandlerWithBodyForTest(
        .PUT,
        "/internal/v1/tables/docs/definition",
        &table_params,
        \\{"expected":{"table_id":42,"name":"docs","description":"original"},"definition":{"table_id":42,"name":"docs","description":"restored"}}
    ,
        MetadataHttpServer.metadataReplaceTableDefinition,
    );
    defer response.deinit();

    try std.testing.expectEqual(@as(u16, 202), response.status.code);
    try std.testing.expectEqualStrings("accepted", response.body.?);
    try std.testing.expect(source.replaced);

    source.replaced = false;
    var stamped_response = try server.executeTypedHandlerWithBodyForTest(
        .PUT,
        "/internal/v1/tables/docs/definition:stamped",
        &table_params,
        \\{"expected":{"table_id":42,"name":"docs","description":"original"},"definition":{"table_id":42,"name":"docs","description":"restored"}}
    ,
        MetadataHttpServer.metadataReplaceTableDefinitionStamped,
    );
    defer stamped_response.deinit();
    try std.testing.expectEqual(@as(u16, 202), stamped_response.status.code);
    var stamp = try std.json.parseFromSlice(
        metadata_api.CatalogMutationStamp,
        std.testing.allocator,
        stamped_response.body.?,
        .{},
    );
    defer stamp.deinit();
    try std.testing.expectEqual(@as(u64, 1), stamp.value.metadata_group_id);
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &stamp.value.metadata_incarnation);
    try std.testing.expectEqual(@as(u64, 2), stamp.value.term);
    try std.testing.expectEqual(@as(u64, 3), stamp.value.index);
    try std.testing.expect(source.replaced);

    source.reject_not_leader = true;
    var rejected_response = try server.executeTypedHandlerWithBodyForTest(
        .PUT,
        "/internal/v1/tables/docs/definition:stamped",
        &table_params,
        \\{"expected":{"table_id":42,"name":"docs","description":"original"},"definition":{"table_id":42,"name":"docs","description":"restored"}}
    ,
        MetadataHttpServer.metadataReplaceTableDefinitionStamped,
    );
    defer rejected_response.deinit();
    try std.testing.expectEqual(@as(u16, 503), rejected_response.status.code);
    try std.testing.expectEqualStrings(
        http_common.metadata_mutation_not_admitted_value,
        rejected_response.headers.get(http_common.metadata_mutation_not_admitted_header).?,
    );
    source.reject_not_leader = false;
    for ([_]anyerror{ error.IndexReferencedByAlias, error.IndexAliasGraphConflict }) |err| {
        source.rejection = err;
        inline for (.{ MetadataHttpServer.metadataReplaceTableDefinition, MetadataHttpServer.metadataReplaceTableDefinitionStamped }) |handler| {
            var conflict = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/tables/docs/definition", &table_params,
                \\{"expected":{"table_id":42,"name":"docs","description":"original"},"definition":{"table_id":42,"name":"docs","description":"restored"}}
            , handler);
            defer conflict.deinit();
            try std.testing.expectEqual(@as(u16, 409), conflict.status.code);
            try std.testing.expectEqualStrings(@errorName(err), conflict.body.?);
            try std.testing.expectEqualStrings(routes.Routes.raft_mutation_outcome_not_proposed, conflict.headers.get(routes.Routes.raft_mutation_outcome_header).?);
        }
    }
}

test "metadata http server registers nodes and marks node stores draining for shutdown" {
    const FakeSource = struct {
        nodes: [2]metadata_table_manager.NodeRecord = .{
            .{ .node_id = 9, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
            .{ .node_id = 99, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
        },
        stores: [2]metadata_table_manager.StoreRecord = .{
            .{ .store_id = 9, .node_id = 9, .role = "data", .health_class = "healthy", .live = true },
            .{ .store_id = 99, .node_id = 99, .role = "data", .health_class = "healthy", .live = true },
        },
        node_count: usize = 0,
        store_count: usize = 1,
        reallocate_triggered: bool = false,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .upsert_node = upsertNode,
                    .upsert_store = upsertStore,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .nodes = self.nodes[0..self.node_count],
                .stores = self.stores[0..self.store_count],
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn upsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            defer metadata_table_manager.freeNode(alloc, record);
            const index: usize = if (record.node_id == 9) 0 else if (record.node_id == 99) 1 else return;
            if (index >= self.node_count) self.node_count = index + 1;
            self.nodes[index].lifecycle = if (metadata_table_manager.nodeLifecycleActive(record.lifecycle))
                metadata_table_manager.node_lifecycle_active
            else
                metadata_table_manager.node_lifecycle_draining;
        }

        fn upsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            defer metadata_table_manager.freeStore(alloc, record);
            const index: usize = if (record.store_id == 9) 0 else if (record.store_id == 99) 1 else return;
            if (index >= self.store_count) self.store_count = index + 1;
            self.stores[index].drain_requested = record.drain_requested;
        }

        fn triggerReallocate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reallocate_triggered = true;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());

    var node_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"node_id\":9,\"role\":\"data\"}", MetadataHttpServer.metadataRegisterNode);
    defer node_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), node_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.node_count);
    try std.testing.expect(metadata_table_manager.nodeLifecycleActive(source.nodes[0].lifecycle));

    var draining_register_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"node_id\":99,\"role\":\"data\",\"lifecycle\":\"draining\"}", MetadataHttpServer.metadataRegisterNode);
    defer draining_register_resp.deinit();
    try std.testing.expectEqual(@as(u16, 400), draining_register_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.node_count);
    try std.testing.expect(!source.stores[1].drain_requested);

    const node_9_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "9" }};
    var shutdown_resp = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/nodes/9/shutdown", &node_9_params, "{\"type\":\"remove\",\"reason\":\"test\"}", MetadataHttpServer.metadataRequestNodeShutdown);
    defer shutdown_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), shutdown_resp.status.code);
    try std.testing.expect(std.mem.eql(u8, source.nodes[0].lifecycle, metadata_table_manager.node_lifecycle_draining));
    try std.testing.expect(source.stores[0].drain_requested);
    try std.testing.expect(source.reallocate_triggered);

    var register_node_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"node_id\":9,\"role\":\"data\"}", MetadataHttpServer.metadataRegisterNode);
    defer register_node_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), register_node_resp.status.code);
    try std.testing.expect(std.mem.eql(u8, source.nodes[0].lifecycle, metadata_table_manager.node_lifecycle_draining));

    var register_node_store_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":9,\"node_id\":9,\"role\":\"data\",\"health_class\":\"healthy\",\"live\":true}", MetadataHttpServer.metadataRegisterNode);
    defer register_node_store_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), register_node_store_resp.status.code);
    try std.testing.expect(source.stores[0].drain_requested);

    var status_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/9/shutdown", &node_9_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer status_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"phase\":\"complete\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"safe_to_terminate\":true") != null);

    source.reallocate_triggered = false;
    var cancel_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9/shutdown", &node_9_params, MetadataHttpServer.metadataCancelNodeShutdown);
    defer cancel_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), cancel_resp.status.code);
    try std.testing.expect(metadata_table_manager.nodeLifecycleActive(source.nodes[0].lifecycle));
    try std.testing.expect(!source.stores[0].drain_requested);
    try std.testing.expect(source.reallocate_triggered);

    var cancelled_status_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/9/shutdown", &node_9_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer cancelled_status_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, cancelled_status_resp.body.?, "\"phase\":\"active\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, cancelled_status_resp.body.?, "\"safe_to_terminate\":false") != null);

    var post_cancel_register_node_store_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":9,\"node_id\":9,\"role\":\"data\",\"health_class\":\"healthy\",\"live\":true}", MetadataHttpServer.metadataRegisterNode);
    defer post_cancel_register_node_store_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), post_cancel_register_node_store_resp.status.code);
    try std.testing.expect(!source.stores[0].drain_requested);

    source.reallocate_triggered = false;
    var retry_cancel_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9/shutdown", &node_9_params, MetadataHttpServer.metadataCancelNodeShutdown);
    defer retry_cancel_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), retry_cancel_resp.status.code);
    try std.testing.expect(!source.reallocate_triggered);

    const node_99_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "99" }};
    var retry_resp = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/nodes/99/shutdown", &node_99_params, "{\"type\":\"remove\"}", MetadataHttpServer.metadataRequestNodeShutdown);
    defer retry_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), retry_resp.status.code);
    try std.testing.expectEqual(@as(usize, 2), source.node_count);
    try std.testing.expect(std.mem.eql(u8, source.nodes[1].lifecycle, metadata_table_manager.node_lifecycle_draining));

    var register_unknown_store_resp = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":99,\"node_id\":99,\"role\":\"data\",\"health_class\":\"healthy\",\"live\":true}", MetadataHttpServer.metadataRegisterNode);
    defer register_unknown_store_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), register_unknown_store_resp.status.code);
    try std.testing.expect(source.stores[1].drain_requested);

    var unknown_status_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/99/shutdown", &node_99_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer unknown_status_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, unknown_status_resp.body.?, "\"phase\":\"complete\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, unknown_status_resp.body.?, "\"safe_to_terminate\":true") != null);
}

test "metadata http server reports unknown shutdown node safe to terminate" {
    const FakeSource = struct {
        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .nodes = @constCast((&[_]metadata_table_manager.NodeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());

    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "42" }};
    var status_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/42/shutdown", &node_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer status_resp.deinit();
    try std.testing.expectEqual(@as(u16, 200), status_resp.status.code);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"phase\":\"not_found\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"safe_to_terminate\":true") != null);
}

test "metadata http server appends explicit shutdown commands even when snapshot appears unchanged" {
    const FakeSource = struct {
        nodes: [1]metadata_table_manager.NodeRecord = .{
            .{ .node_id = 9, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
        },
        request_count: usize = 0,
        cancel_count: usize = 0,
        reallocate_count: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .request_node_shutdown = requestNodeShutdown,
                    .cancel_node_shutdown = cancelNodeShutdown,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .nodes = self.nodes[0..],
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn requestNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 9), node_id);
            self.request_count += 1;
        }

        fn cancelNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 9), node_id);
            self.cancel_count += 1;
        }

        fn triggerReallocate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reallocate_count += 1;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "9" }};

    var cancel_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9/shutdown", &node_params, MetadataHttpServer.metadataCancelNodeShutdown);
    defer cancel_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), cancel_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.cancel_count);
    try std.testing.expectEqual(@as(usize, 1), source.reallocate_count);

    source.nodes[0].lifecycle = metadata_table_manager.node_lifecycle_draining;
    var request_resp = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/nodes/9/shutdown", &node_params, "{\"type\":\"remove\"}", MetadataHttpServer.metadataRequestNodeShutdown);
    defer request_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), request_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.request_count);
    try std.testing.expectEqual(@as(usize, 2), source.reallocate_count);
}

test "metadata http server finalizes node shutdown through explicit command" {
    const FakeSource = struct {
        finalize_count: usize = 0,
        reallocate_count: usize = 0,
        nodes: [1]metadata_table_manager.NodeRecord = .{
            .{ .node_id = 9, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
        },

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .finalize_node_shutdown = finalizeNodeShutdown,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .nodes = self.nodes[0..],
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn finalizeNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 9), node_id);
            self.finalize_count += 1;
        }

        fn triggerReallocate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reallocate_count += 1;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "9" }};

    var active_finalize_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9", &node_params, MetadataHttpServer.metadataFinalizeNodeShutdown);
    defer active_finalize_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), active_finalize_resp.status.code);
    try std.testing.expectEqual(@as(usize, 0), source.finalize_count);
    try std.testing.expectEqual(@as(usize, 0), source.reallocate_count);

    source.nodes[0].lifecycle = metadata_table_manager.node_lifecycle_draining;
    var finalize_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9", &node_params, MetadataHttpServer.metadataFinalizeNodeShutdown);
    defer finalize_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), finalize_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.finalize_count);
    try std.testing.expectEqual(@as(usize, 1), source.reallocate_count);
}

test "metadata http server rejects finalizing active store-only node" {
    const FakeSource = struct {
        finalize_count: usize = 0,
        stores: [1]metadata_table_manager.StoreRecord = .{
            .{ .store_id = 9, .node_id = 9, .role = "data", .health_class = "healthy", .live = true },
        },

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .finalize_node_shutdown = finalizeNodeShutdown,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .nodes = &.{},
                .stores = self.stores[0..],
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn finalizeNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 9), node_id);
            self.finalize_count += 1;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "9" }};

    var active_finalize_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9", &node_params, MetadataHttpServer.metadataFinalizeNodeShutdown);
    defer active_finalize_resp.deinit();
    try std.testing.expectEqual(@as(u16, 409), active_finalize_resp.status.code);
    try std.testing.expectEqual(@as(usize, 0), source.finalize_count);

    source.stores[0].drain_requested = true;
    var draining_finalize_resp = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9", &node_params, MetadataHttpServer.metadataFinalizeNodeShutdown);
    defer draining_finalize_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), draining_finalize_resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.finalize_count);
}

test "metadata http server stale registration from another admin instance cannot redrain cancelled node" {
    const FakeSource = struct {
        nodes: [1]metadata_table_manager.NodeRecord = .{
            .{ .node_id = 9, .role = "data", .lifecycle = metadata_table_manager.node_lifecycle_active },
        },
        stores: [1]metadata_table_manager.StoreRecord = .{
            .{ .store_id = 9, .node_id = 9, .role = "data", .health_class = "healthy", .live = true },
        },
        stage_next_store: bool = false,
        pending_store: ?metadata_table_manager.StoreRecord = null,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .upsert_node = upsertNode,
                    .upsert_store = upsertStore,
                    .trigger_reallocate = triggerReallocate,
                },
            };
        }

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            if (self.pending_store) |record| metadata_table_manager.freeStore(alloc, record);
            self.pending_store = null;
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .nodes = self.nodes[0..],
                .stores = self.stores[0..],
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn upsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            defer metadata_table_manager.freeNode(alloc, record);
            self.nodes[0].lifecycle = if (metadata_table_manager.nodeLifecycleActive(record.lifecycle))
                metadata_table_manager.node_lifecycle_active
            else
                metadata_table_manager.node_lifecycle_draining;
        }

        fn upsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            defer metadata_table_manager.freeStore(alloc, record);
            if (self.stage_next_store) {
                self.stage_next_store = false;
                self.pending_store = try metadata_table_manager.cloneStore(alloc, record);
                return;
            }
            self.applyStore(record);
        }

        fn triggerReallocate(_: *anyopaque) !void {}

        fn applyPendingStore(self: *@This(), alloc: std.mem.Allocator) !void {
            const record = self.pending_store orelse return error.MissingPendingStore;
            self.pending_store = null;
            defer metadata_table_manager.freeStore(alloc, record);
            self.applyStore(record);
        }

        fn applyStore(self: *@This(), record: metadata_table_manager.StoreRecord) void {
            if (!metadata_table_manager.nodeLifecycleActive(self.nodes[0].lifecycle)) {
                self.stores[0].drain_requested = true;
                return;
            }
            self.stores[0].drain_requested = record.drain_requested and self.stores[0].drain_requested;
        }
    };

    var source = FakeSource{};
    defer source.deinit(std.testing.allocator);
    var server_a = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var server_b = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "9" }};

    var shutdown_resp = try server_a.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/nodes/9/shutdown", &node_params, "{\"type\":\"remove\"}", MetadataHttpServer.metadataRequestNodeShutdown);
    defer shutdown_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), shutdown_resp.status.code);
    try std.testing.expect(source.stores[0].drain_requested);

    source.stage_next_store = true;
    var stale_register_resp = try server_a.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":9,\"node_id\":9,\"role\":\"data\",\"health_class\":\"healthy\",\"live\":true}", MetadataHttpServer.metadataRegisterNode);
    defer stale_register_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), stale_register_resp.status.code);
    try std.testing.expect(source.pending_store.?.drain_requested);

    var cancel_resp = try server_b.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/9/shutdown", &node_params, MetadataHttpServer.metadataCancelNodeShutdown);
    defer cancel_resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), cancel_resp.status.code);
    try std.testing.expect(metadata_table_manager.nodeLifecycleActive(source.nodes[0].lifecycle));
    try std.testing.expect(!source.stores[0].drain_requested);

    try source.applyPendingStore(std.testing.allocator);
    try std.testing.expect(!source.stores[0].drain_requested);
}

test "metadata http server keeps shutdown unsafe while local group statuses remain" {
    const FakeSource = struct {
        const group_statuses = [_]metadata_table_manager.GroupStatusReport{.{
            .group_id = 44,
            .updated_at_millis = 10,
            .local_leader = false,
            .local_voter = true,
            .voter_count = 1,
        }};
        stores: [1]metadata_table_manager.StoreRecord = .{.{
            .store_id = 4,
            .node_id = 4,
            .role = "data",
            .health_class = "healthy",
            .live = true,
            .drain_requested = true,
            .group_statuses = @constCast(group_statuses[0..]),
        }},

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 77, .metadata_epoch = 5, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .stores = self.stores[0..],
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());

    const node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "4" }};
    var status_resp = try server.executeTypedHandlerForTest(.GET, "/internal/v1/nodes/4/shutdown", &node_params, MetadataHttpServer.metadataNodeShutdownStatus);
    defer status_resp.deinit();
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"phase\":\"blocked\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"blocked\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"blocked_reason\":\"InsufficientShardVoters\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"message\":\"Node hosts a shard with no other voters") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"safe_to_terminate\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"group_status_count\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_resp.body.?, "\"pending_groups\":[44]") != null);
}

test "metadata status uses the typed httpx handler" {
    const FakeSource = struct {
        fn iface(_: *@This()) AdminSource {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .head = head,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 1900, .metadata_epoch = 8 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{
                .metadata_group_id = 1900,
                .metadata_epoch = 8,
                .metrics = .{},
                .projected_tables = 1,
                .projected_ranges = 1,
            };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1900, .metadata_epoch = 8, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{
                    .{ .table_id = 1, .name = "docs", .placement_role = "data" },
                })[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:z" },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var resp = try server.executeTypedHandlerForTest(.GET, routes.Routes.status, &.{}, MetadataHttpServer.metadataStatus);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try std.testing.expect(std.mem.indexOf(u8, resp.body.?, "\"metadata_group_id\":1900") != null);
}

test "restore staging authority HTTP rejects unscoped requests and preserves leader retry hints" {
    const staging = @import("restore_staging.zig");
    const Fake = struct {
        calls: usize = 0,
        leader: bool = true,
        fn source(self: *@This()) AdminSource {
            return .{ .ptr = self, .vtable = &.{ .restore_staging_authority = authority, .status = status, .admin_snapshot = snapshot, .free_admin_snapshot = freeSnapshot } };
        }
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn authority(raw: *anyopaque, _: std.mem.Allocator, request: operation.RequestContext, input: staging.AuthorityRequest) !staging.AuthorityResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(request.deadline_ns != null);
            try request.ensureActive();
            if (!self.leader) return error.NotLeader;
            if (input.node_id != 4) return error.RestoreStagingScopeChanged;
            return .{ .node_id = input.node_id, .plan_id = input.plan_id, .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".*, .metadata_epoch = 2, .progress = .{ .state = .canceled, .revision = 8 } };
        }
    };
    var fake: Fake = .{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, fake.source());
    // Even a legacy-permissive host must not expose pending activation
    // receipts to an unsigned caller, regardless of the request body.
    {
        server.internal_service_auth_capability = "v1; mode=migration";
        defer server.internal_service_auth_capability = null;
        const lookup = try std.json.Stringify.valueAlloc(std.testing.allocator, routes.StatementPreparationRequest{ .table = 7, .name = "docs", .digest = @splat(1), .split_receiver = 11 }, .{});
        defer std.testing.allocator.free(lookup);
        var denied = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_statement_preparation, &.{}, lookup, MetadataHttpServer.metadataStatementPreparation);
        defer denied.deinit();
        try std.testing.expectEqual(@as(u16, 403), denied.status.code);
        var response = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_statement_preparation, &.{}, "{}", MetadataHttpServer.metadataStatementPreparation);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 403), response.status.code);
    }
    const valid: staging.AuthorityRequest = .{ .node_id = 4, .plan_id = @splat(255) };
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, valid, .{});
    defer std.testing.allocator.free(encoded);
    {
        var response = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_restore_staging_authority, &.{}, encoded, MetadataHttpServer.metadataRestoreStagingAuthority);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        var parsed = try std.json.parseFromSlice(staging.AuthorityResponse, std.testing.allocator, response.body.?, .{});
        defer parsed.deinit();
        try parsed.value.validate(valid);
        try std.testing.expectEqual(staging.State.canceled, parsed.value.progress.?.state);
    }
    {
        var invalid = valid;
        invalid.node_id = 0;
        const body = try std.json.Stringify.valueAlloc(std.testing.allocator, invalid, .{});
        defer std.testing.allocator.free(body);
        var response = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_restore_staging_authority, &.{}, body, MetadataHttpServer.metadataRestoreStagingAuthority);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 400), response.status.code);
        try std.testing.expectEqual(@as(usize, 1), fake.calls);
    }
    {
        var unauthorized = valid;
        unauthorized.node_id = 5;
        const body = try std.json.Stringify.valueAlloc(std.testing.allocator, unauthorized, .{});
        defer std.testing.allocator.free(body);
        var response = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_restore_staging_authority, &.{}, body, MetadataHttpServer.metadataRestoreStagingAuthority);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 403), response.status.code);
    }
    fake.leader = false;
    var unavailable = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_restore_staging_authority, &.{}, encoded, MetadataHttpServer.metadataRestoreStagingAuthority);
    defer unavailable.deinit();
    try std.testing.expectEqual(@as(u16, 503), unavailable.status.code);
    try std.testing.expectEqualStrings(http_common.metadata_not_leader_value, unavailable.headers.get(http_common.metadata_not_leader_header).?);
}

test "restore staging authority capture is fenced compact and former-owner scoped" {
    const staging = @import("restore_staging.zig");
    const Fake = struct {
        metadata_group_id: u64 = 77,
        fences: usize = 0,
        barriers: usize = 0,
        progress_reads: usize = 0,
        plan_reads: usize = 0,
        allowed: bool = true,
        remaining_grants: ?usize = null,
        term_changes: bool = false,
        pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
            try request.ensureActive();
            self.barriers += 1;
        }
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn head(_: *@This()) metadata_api.MetadataHead {
            return .{ .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".*, .metadata_epoch = 2 };
        }
        pub fn adminSnapshotFence(self: *@This()) !service.AdminSnapshotFence {
            const epoch: u64 = self.fences + 1;
            self.fences += 1;
            return .{ .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".*, .metadata_raft_term = if (self.term_changes) epoch else 1, .metadata_raft_commit_index = epoch, .metadata_raft_applied_index = epoch, .projection_epoch = epoch, .catalog_epoch = epoch, .placement_epoch = epoch, .reconcile_lease_epoch = epoch, .transition_epoch = epoch };
        }
        pub fn restoreStagingAuthorityAllowed(self: *@This(), _: std.mem.Allocator, group: u64, id: staging.Id, node: u64, owner: ?u64) !bool {
            try std.testing.expectEqual(@as(u64, 77), group);
            try std.testing.expectEqual(@as(u64, 4), node);
            try std.testing.expectEqual(@as(staging.Id, @splat(255)), id);
            try std.testing.expectEqual(@as(?u64, 301), owner);
            if (self.remaining_grants) |*remaining| {
                if (remaining.* == 0) return false;
                remaining.* -= 1;
            }
            return self.allowed;
        }
        pub fn loadRestoreStagingProgress(self: *@This(), _: std.mem.Allocator, _: u64, _: staging.Id) !?staging.Progress {
            self.progress_reads += 1;
            return .{ .state = .canceled, .revision = if (self.progress_reads == 1) 11 else 12, .completed_owners = 3 };
        }
        pub fn loadRestoreStaging(self: *@This(), _: std.mem.Allocator, _: u64, _: staging.Id) !?std.json.Parsed(staging.Job) {
            self.plan_reads += 1;
            return error.TestUnexpectedResult;
        }
        pub fn loadRestoreStagingReceipt(_: *@This(), alloc: std.mem.Allocator, _: u64, _: staging.Id, _: staging.State, _: u64) !?[]u8 {
            return try alloc.dupe(u8, &(@as(staging.Digest, @splat(255))));
        }
    };
    var fake: Fake = .{};
    const input: staging.AuthorityRequest = .{ .node_id = 4, .plan_id = @splat(255), .receipt = .{ .state = .canceling, .owner_group = 301 } };
    var result = try AdminSource.captureRestoreStagingAuthority(Fake, &fake, std.testing.allocator, .{}, input);
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(staging.State.canceled, result.progress.?.state);
    try std.testing.expectEqual(@as(usize, 2), fake.barriers);
    try std.testing.expectEqual(@as(usize, 4), fake.progress_reads);
    try std.testing.expectEqual(@as(usize, 0), fake.plan_reads);
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, result, .{});
    defer std.testing.allocator.free(encoded);
    var decoded = try std.json.parseFromSlice(staging.AuthorityResponse, std.testing.allocator, encoded, .{});
    defer decoded.deinit();
    try decoded.value.validate(input);
    try std.testing.expectEqual(@as(staging.Digest, @splat(255)), decoded.value.receipt.?);
    fake.allowed = false;
    try std.testing.expectError(error.RestoreStagingScopeChanged, AdminSource.captureRestoreStagingAuthority(Fake, &fake, std.testing.allocator, .{}, input));
    try std.testing.expectEqual(@as(usize, 4), fake.progress_reads);
    fake.allowed = true;
    fake.term_changes = true;
    try std.testing.expectError(error.NotLeader, AdminSource.captureRestoreStagingAuthority(Fake, &fake, std.testing.allocator, .{}, input));
    fake.term_changes = false;
    fake.remaining_grants = 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, AdminSource.captureRestoreStagingAuthority(Fake, &fake, std.testing.allocator, .{}, input));
}

test "metadata changefeed state transport rejects unsigned migration requests" {
    const Fake = struct {
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var marker: u8 = 0;
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &marker, .vtable = &.{ .status = Fake.status, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.free } });
    var response = try server.executeTypedHandlerWithBodyForTest(.POST, @import("../api/changefeed_metadata.zig").path, &.{}, "{\"version\":1,\"action\":\"authority\"}", MetadataHttpServer.metadataChangefeedState);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 403), response.status.code);
}

test "metadata pg publication transport recovers an exact write after acknowledgement loss" {
    const publication = @import("pg_publication.zig");
    const feed = @import("changefeed_control.zig");
    const a = std.testing.allocator;
    const Fake = struct {
        alloc: std.mem.Allocator,
        metadata_group_id: u64 = 77,
        stored: ?[]u8 = null,
        proposals: u64 = 0,
        lose_ack: bool = true,

        fn identity(_: *anyopaque) !metadata_api.CatalogIdentity {
            return .{ .metadata_group_id = 77, .metadata_incarnation = @splat(1) };
        }
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), request: operation.RequestContext) !void {
            try request.ensureActive();
        }
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), request: operation.RequestContext, version: u16) !void {
            try request.ensureActive();
            try std.testing.expectEqual(publication.protocol_version, version);
        }
        pub fn getPgPublication(self: *@This(), allocator: std.mem.Allocator, group: u64, database: feed.Digest, name: []const u8) !?std.json.Parsed(publication.Record) {
            try std.testing.expectEqual(self.metadata_group_id, group);
            try std.testing.expectEqual(@as(feed.Digest, @splat(2)), database);
            try std.testing.expectEqualStrings("rows_pub", name);
            return if (self.stored) |bytes| try publication.parseRecord(allocator, bytes) else null;
        }
        pub fn proposeTransitionCommandWithReceiptObserved(self: *@This(), command: anytype, submitted: ?*bool) !u64 {
            var write = try publication.parseWrite(self.alloc, command.apply_pg_publication);
            defer write.deinit();
            const bytes = try std.json.Stringify.valueAlloc(self.alloc, write.value.next, .{});
            if (self.stored) |old| self.alloc.free(old);
            self.stored = bytes;
            self.proposals += 1;
            submitted.?.* = true;
            return self.proposals;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            if (self.lose_ack) return error.TestLostAcknowledgement;
        }
    };
    var fake: Fake = .{ .alloc = a };
    defer if (fake.stored) |bytes| a.free(bytes);
    var server = MetadataHttpServer.init(a, .{}, .{
        .ptr = &fake,
        .vtable = &.{ .catalog_identity = Fake.identity, .status = Fake.status, .admin_snapshot = undefined, .free_admin_snapshot = undefined },
    });
    server.pg_publications = publication.Port.fromService(&fake);
    const input: publication.Request = .{
        .group = 77,
        .incarnation = @splat(1),
        .database = @splat(2),
        .name = "rows_pub",
        .write = .{ .expected_revision = 0, .next = .{
            .database = @splat(2),
            .name = "rows_pub",
            .owner = @splat(3),
            .revision = 1,
            .members = &.{.{
                .table = .{ .table_id = 7, .binding = @splat(4), .policy_revision = 1, .contract = .native_relational },
                .permission_name = "rows",
                .namespace = "public",
                .name = "rows",
                .oid = 42,
                .identity = .default,
                .key_columns = &.{"id"},
            }},
        } },
    };
    const body = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(body);
    for ([_]u16{ 403, 503, 200 }) |status| {
        var request = try httpx.Request.init(a, .POST, publication.path);
        defer request.deinit();
        try request.setBody(body);
        if (status != 403) try request.setHeader(@import("../api/internal_service_auth.zig").header_name, "verified-by-host-fixture");
        try request.setHeader(routes.routing_remaining_ms_header, "1000");
        var ctx = httpx.Context.init(a, std.testing.io, &request);
        defer ctx.deinit();
        var response = try server.metadataPgPublication(&ctx);
        defer response.deinit();
        try std.testing.expectEqual(status, response.status.code);
        try std.testing.expectEqual(@as(u64, if (status == 403) 0 else 1), fake.proposals);
        if (status == 200) {
            var parsed = try std.json.parseFromSlice(publication.Reply, a, response.body.?, .{});
            defer parsed.deinit();
            try parsed.value.validate(input);
        }
    }
}

test "metadata changefeed state transport correlates sparse bounded maintenance scans" {
    const feeds = @import("../api/changefeed_metadata.zig");
    const control = @import("changefeed_control.zig");
    const a = std.testing.allocator;
    const Fake = struct {
        fn identity(_: *anyopaque) !metadata_api.CatalogIdentity {
            return .{ .metadata_group_id = 77, .metadata_incarnation = @splat(1) };
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, input: feeds.ScanRequest, request: operation.RequestContext) !control.MaintenanceScan {
            try std.testing.expectEqualStrings("changefeed-maintenance", request.principal.?.subject);
            try std.testing.expectEqual(@as(u64, 200), input.now);
            try std.testing.expectEqual(@as(control.Id, @splat(2)), input.after.?);
            return .{ .next = @splat(3) };
        }
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
    };
    var marker: u8 = 0;
    var server = MetadataHttpServer.init(a, .{}, .{
        .ptr = &marker,
        .vtable = &.{ .catalog_identity = Fake.identity, .status = Fake.status, .admin_snapshot = undefined, .free_admin_snapshot = undefined },
        .changefeeds = .{ .ptr = &marker, .read_fn = undefined, .mutate_fn = undefined, .authority_fn = undefined },
    });
    server.changefeed_scan = .{ .ptr = &marker, .scan_fn = Fake.scan };
    const input: feeds.Request = .{ .action = .scan_maintenance, .metadata_group_id = 77, .metadata_incarnation = @splat(1), .scan = .{ .now = 200, .after = @splat(2) } };
    const body = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(body);
    var request = try httpx.Request.init(a, .POST, feeds.path);
    defer request.deinit();
    try request.setBody(body);
    try request.setHeader(@import("../api/internal_service_auth.zig").header_name, "verified-by-host-fixture");
    try request.setHeader(routes.routing_remaining_ms_header, "1000");
    var ctx = httpx.Context.init(a, std.testing.io, &request);
    defer ctx.deinit();
    var response = try server.metadataChangefeedState(&ctx);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    var reply = try std.json.parseFromSlice(feeds.Reply, a, response.body.?, .{});
    defer reply.deinit();
    try reply.value.validate(a, input);
    try std.testing.expectEqual(@as(usize, 0), reply.value.scan.?.ids.len);
    reply.value.scan.?.next = input.scan.?.after;
    try std.testing.expectError(error.ChangefeedCorrupt, reply.value.validate(a, input));
}

test "metadata changefeed state transport fences cluster identity before authority access" {
    const feeds = @import("../api/changefeed_metadata.zig");
    const control = @import("changefeed_control.zig");
    const a = std.testing.allocator;
    const Fake = struct {
        calls: usize = 0,
        fn identity(_: *anyopaque) !metadata_api.CatalogIdentity {
            return .{ .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".* };
        }
        fn authority(raw: *anyopaque, _: std.mem.Allocator, request: operation.RequestContext) !?control.Stamp {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try request.ensureActive();
            try std.testing.expectEqualStrings("changefeed-maintenance", request.principal.?.subject);
            self.calls += 1;
            return .{ .incarnation = @splat(9), .sequence = 42 };
        }
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var fake: Fake = .{};
    var server = MetadataHttpServer.init(a, .{}, .{ .ptr = &fake, .vtable = &.{ .catalog_identity = Fake.identity, .status = Fake.status, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.free }, .changefeeds = .{ .ptr = &fake, .read_fn = undefined, .mutate_fn = undefined, .authority_fn = Fake.authority } });
    for ([_]u64{ 78, 77 }) |group_id| {
        const input: feeds.Request = .{ .action = .authority, .metadata_group_id = group_id, .metadata_incarnation = "11111111111111111111111111111111".* };
        const body = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(body);
        var request = try httpx.Request.init(a, .POST, feeds.path);
        defer request.deinit();
        try request.setBody(body);
        // Direct handler fixture: token verification belongs to host middleware.
        try request.setHeader(@import("../api/internal_service_auth.zig").header_name, "verified-by-host-fixture");
        try request.setHeader(routes.routing_remaining_ms_header, "1000");
        var ctx = httpx.Context.init(a, std.testing.io, &request);
        defer ctx.deinit();
        var response = try server.metadataChangefeedState(&ctx);
        defer response.deinit();
        if (group_id == 78) {
            try std.testing.expectEqual(@as(u16, 409), response.status.code);
            try std.testing.expectEqual(@as(usize, 0), fake.calls);
        } else {
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
            var reply = try std.json.parseFromSlice(feeds.Reply, a, response.body.?, .{});
            defer reply.deinit();
            try reply.value.validate(a, input);
            try std.testing.expect(std.mem.indexOf(u8, response.body.?, "\"scan\"") == null);
            try std.testing.expectEqual(@as(u64, 42), reply.value.authority.?.sequence);
            try std.testing.expectEqual(@as(usize, 1), fake.calls);
        }
    }
}

test "metadata linearizable head uses the fenced source operation" {
    const FakeSource = struct {
        calls: usize = 0,
        const incarnation: metadata_api.MetadataClusterIncarnation = "22222222222222222222222222222222".*;

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .linearizable_head = linearizableHead,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn linearizableHead(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.MetadataHead {
            try request.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{ .metadata_group_id = 77, .metadata_incarnation = incarnation, .metadata_epoch = 18 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var resp = try server.executeTypedHandlerForTest(
        .POST,
        routes.Routes.internal_linearizable_head,
        &.{},
        MetadataHttpServer.metadataLinearizableHead,
    );
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        \\{"metadata_group_id":77,"metadata_incarnation":"22222222222222222222222222222222","metadata_epoch":18}
    ,
        resp.body.?,
    );
    try std.testing.expectEqual(@as(usize, 1), source.calls);
}

test "metadata linearizable snapshot fences and frees one owned response" {
    const FakeSource = struct {
        calls: usize = 0,
        frees: usize = 0,
        const incarnation: metadata_api.MetadataClusterIncarnation = "22222222222222222222222222222222".*;

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .linearizable_snapshot = linearizableSnapshot,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn linearizableSnapshot(ptr: *anyopaque, request: operation.RequestContext) !metadata_api.AdminSnapshot {
            try request.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{
                .status = .{
                    .metadata_group_id = 77,
                    .metadata_incarnation = incarnation,
                    .metadata_epoch = 3,
                    .metrics = .{},
                },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }

        fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.frees += 1;
            snapshot.* = undefined;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var resp = try server.executeTypedHandlerForTest(
        .POST,
        routes.Routes.internal_linearizable_snapshot,
        &.{},
        MetadataHttpServer.metadataLinearizableSnapshot,
    );
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status.code);
    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        \\{"status":{"metadata_group_id":77,"metadata_incarnation":"22222222222222222222222222222222","metadata_epoch":3},"tables":[]}
    ,
        resp.body.?,
    );
    try std.testing.expectEqual(@as(usize, 1), source.calls);
    try std.testing.expectEqual(@as(usize, 1), source.frees);

    var legacy_server = MetadataHttpServer.init(std.testing.allocator, .{}, .{
        .ptr = &source,
        .vtable = &.{
            .status = FakeSource.status,
            .admin_snapshot = FakeSource.adminSnapshot,
            .free_admin_snapshot = FakeSource.freeAdminSnapshot,
        },
    });
    var legacy_resp = try legacy_server.executeTypedHandlerForTest(
        .POST,
        routes.Routes.internal_linearizable_snapshot,
        &.{},
        MetadataHttpServer.metadataLinearizableSnapshot,
    );
    defer legacy_resp.deinit();
    try std.testing.expectEqual(@as(u16, 405), legacy_resp.status.code);
}

test "metadata linearizable snapshot detects concurrent projection changes" {
    const incarnation: metadata_api.MetadataClusterIncarnation = "22222222222222222222222222222222".*;
    const before = service.AdminSnapshotFence{
        .metadata_group_id = 77,
        .metadata_incarnation = incarnation,
        .metadata_raft_term = 4,
        .metadata_raft_commit_index = 5,
        .metadata_raft_applied_index = 5,
        .projection_epoch = 6,
        .catalog_epoch = 7,
        .placement_epoch = 8,
        .reconcile_lease_epoch = 9,
        .transition_epoch = 10,
    };
    var after = before;
    try std.testing.expect(AdminSource.sameSnapshotFence(before, after));

    after.metadata_raft_commit_index += 1;
    // Pending committed work has not changed the applied snapshot.
    try std.testing.expect(AdminSource.sameSnapshotFence(before, after));
    after.metadata_raft_commit_index = before.metadata_raft_commit_index;
    after.metadata_raft_applied_index += 1;
    try std.testing.expect(!AdminSource.sameSnapshotFence(before, after));
    after.metadata_raft_applied_index = before.metadata_raft_applied_index;
    after.projection_epoch += 1;
    try std.testing.expect(!AdminSource.sameSnapshotFence(before, after));
    after.projection_epoch = before.projection_epoch;
    after.metadata_group_id += 1;
    try std.testing.expect(!AdminSource.sameSnapshotFence(before, after));
}

test "coherent linearizable snapshot retries a torn capture and preserves request context" {
    const FakeService = struct {
        barrier_calls: usize = 0,
        fence_calls: usize = 0,
        snapshot_calls: usize = 0,
        frees: usize = 0,
        saw_request_id: bool = false,
        torn_captures: usize = 1,
        commit_only: bool = false,
        cancel_after_capture: ?usize = null,
        cancel_signal: ?*std.atomic.Value(bool) = null,

        const incarnation: metadata_api.MetadataClusterIncarnation = "22222222222222222222222222222222".*;

        pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
            try request.ensureActive();
            self.barrier_calls += 1;
            self.saw_request_id = std.mem.eql(u8, request.request_id, "snapshot-test");
        }

        fn fence(epoch: u64) service.AdminSnapshotFence {
            return .{
                .metadata_group_id = 77,
                .metadata_incarnation = incarnation,
                .metadata_raft_term = 4,
                .metadata_raft_commit_index = epoch,
                .metadata_raft_applied_index = epoch,
                .projection_epoch = epoch,
                .catalog_epoch = epoch,
                .placement_epoch = epoch,
                .reconcile_lease_epoch = epoch,
                .transition_epoch = epoch,
            };
        }

        pub fn adminSnapshotFence(self: *@This()) !service.AdminSnapshotFence {
            defer self.fence_calls += 1;
            var captured = fence(if (self.commit_only) 1 else @min((self.fence_calls + 1) / 2, self.torn_captures) + 1);
            if (self.commit_only) captured.metadata_raft_commit_index = self.fence_calls + 1;
            return captured;
        }

        pub fn adminSnapshot(self: *@This()) !metadata_api.AdminSnapshot {
            self.snapshot_calls += 1;
            if (self.cancel_after_capture) |limit| {
                if (self.snapshot_calls >= limit) self.cancel_signal.?.store(true, .release);
            }
            return .{
                .status = .{
                    .metadata_group_id = 77,
                    .metadata_incarnation = incarnation,
                    .metadata_epoch = self.snapshot_calls,
                    .metrics = .{},
                },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        pub fn freeAdminSnapshot(self: *@This(), snapshot: *metadata_api.AdminSnapshot) void {
            self.frees += 1;
            snapshot.* = undefined;
        }
    };

    var fake = FakeService{};
    var snapshot = try AdminSource.coherentLinearizableSnapshot(FakeService, &fake, .{
        .request_id = "snapshot-test",
    });

    try std.testing.expect(fake.saw_request_id);
    try std.testing.expectEqual(@as(usize, 1), fake.barrier_calls);
    try std.testing.expectEqual(@as(usize, 2), fake.snapshot_calls);
    try std.testing.expectEqual(@as(usize, 1), fake.frees);
    try std.testing.expectEqual(@as(u64, 2), snapshot.status.metadata_epoch);
    fake.freeAdminSnapshot(&snapshot);
    try std.testing.expectEqual(@as(usize, 2), fake.frees);

    // More than three real projection collisions must not exhaust a request
    // that still has time to capture a coherent view.
    var busy = FakeService{ .torn_captures = 4 };
    var settled = try AdminSource.coherentLinearizableSnapshot(FakeService, &busy, .{});
    try std.testing.expectEqual(@as(usize, 1), busy.barrier_calls);
    try std.testing.expectEqual(@as(usize, 5), busy.snapshot_calls);
    try std.testing.expectEqual(@as(usize, 4), busy.frees);
    try std.testing.expectEqual(@as(u64, 5), settled.status.metadata_epoch);
    busy.freeAdminSnapshot(&settled);
    try std.testing.expectEqual(@as(usize, 5), busy.frees);

    // Commit advancement alone cannot tear an unchanged applied projection.
    var commits = FakeService{ .commit_only = true };
    var unchanged = try AdminSource.coherentLinearizableSnapshot(FakeService, &commits, .{});
    try std.testing.expectEqual(@as(usize, 1), commits.snapshot_calls);
    commits.freeAdminSnapshot(&unchanged);

    // Churn must remain cancelable, including cleanup of the last capture.
    var canceled = std.atomic.Value(bool).init(false);
    var canceling = FakeService{ .torn_captures = 100, .cancel_after_capture = 5, .cancel_signal = &canceled };
    try std.testing.expectError(error.Canceled, AdminSource.coherentLinearizableSnapshot(FakeService, &canceling, .{
        .cancellation = operation.CancellationToken.fromAtomic(&canceled),
    }));
    try std.testing.expectEqual(@as(usize, 5), canceling.snapshot_calls);
    try std.testing.expectEqual(@as(usize, 5), canceling.frees);

    var expired = FakeService{};
    try std.testing.expectError(error.DeadlineExceeded, AdminSource.coherentLinearizableSnapshot(FakeService, &expired, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 0), expired.snapshot_calls);
}

test "metadata http server accepts internal reallocate and split merge routes" {
    const FakeSource = struct {
        reallocate_count: usize = 0,
        restore_count: usize = 0,
        split_count: usize = 0,
        merge_count: usize = 0,
        node_count: usize = 0,
        store_count: usize = 0,
        store_status_count: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .head = head,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .upsert_node = upsertNode,
                    .upsert_store = upsertStore,
                    .report_store_status = reportStoreStatus,
                    .trigger_reallocate = triggerReallocate,
                    .restore_table = restoreTable,
                    .request_split = requestSplit,
                    .request_merge = requestMerge,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 1,
                    .name = "docs",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{
                        .group_id = 9,
                        .range_id = 9,
                        .table_id = 1,
                        .start_key = "doc:a",
                        .end_key = "doc:m",
                    },
                    .{
                        .group_id = 10,
                        .range_id = 10,
                        .table_id = 1,
                        .start_key = "doc:m",
                        .end_key = "doc:z",
                    },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                .merged_group_statuses = @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                    .{ .group_id = 9 },
                    .{ .group_id = 10 },
                })[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn triggerReallocate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reallocate_count += 1;
        }

        fn upsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
            defer metadata_table_manager.freeNode(alloc, record);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7), record.node_id);
            self.node_count += 1;
        }

        fn upsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
            defer metadata_table_manager.freeStore(alloc, record);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7), record.store_id);
            try std.testing.expectEqual(@as(u64, 7), record.node_id);
            self.store_count += 1;
        }

        fn reportStoreStatus(ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
            defer freeStoreStatusReport(alloc, report);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7), report.store_id);
            try std.testing.expectEqualStrings("healthy", report.health_class);
            try std.testing.expectEqual(@as(usize, 1), report.group_statuses.len);
            try std.testing.expectEqual(@as(u64, 9), report.group_statuses[0].group_id);
            try std.testing.expectEqual(
                @as(u128, 0x1234_5678_9abc_def0_1234_5678_9abc_def0),
                report.group_statuses[0].observed_reallocation_request_id,
            );
            self.store_status_count += 1;
        }

        pub fn restoreTable(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualStrings("file:///tmp/out", location_uri);
            try std.testing.expectEqualStrings("test-backups", connection);
            try std.testing.expectEqualStrings("snap1", artifact_backup_id);
            try std.testing.expectEqualStrings("snap1", manifest.backup_id);
            try std.testing.expectEqualStrings("docs", manifest.table_name);
            self.restore_count += 1;
        }

        fn requestSplit(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: SplitRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualStrings("doc:m", req.split_key);
            self.split_count += 1;
        }

        fn requestMerge(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: MergeRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqual(@as(u64, 10), req.donor_group_id);
            try std.testing.expectEqual(@as(u64, 9), req.receiver_group_id);
            try std.testing.expect(req.allow_doc_identity_reassignment);
            self.merge_count += 1;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());

    var reallocate = try server.executeTypedHandlerForTest(.POST, routes.Routes.internal_reallocate, &.{}, MetadataHttpServer.metadataTriggerReallocate);
    defer reallocate.deinit();
    try std.testing.expectEqual(@as(u16, 202), reallocate.status.code);

    var zero_node = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"node_id\":0}", MetadataHttpServer.metadataRegisterNode);
    defer zero_node.deinit();
    try std.testing.expectEqual(@as(u16, 400), zero_node.status.code);

    var zero_store = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":0,\"node_id\":0}", MetadataHttpServer.metadataRegisterNode);
    defer zero_store.deinit();
    try std.testing.expectEqual(@as(u16, 400), zero_store.status.code);

    var mismatched_store = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":7,\"node_id\":1}", MetadataHttpServer.metadataRegisterNode);
    defer mismatched_store.deinit();
    try std.testing.expectEqual(@as(u16, 400), mismatched_store.status.code);

    const zero_node_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "0" }};
    var zero_node_status = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/nodes/0/status", &zero_node_params, "{\"health_class\":\"healthy\"}", MetadataHttpServer.metadataReportNodeStatus);
    defer zero_node_status.deinit();
    try std.testing.expectEqual(@as(u16, 404), zero_node_status.status.code);

    var zero_node_shutdown = try server.executeTypedHandlerWithBodyForTest(.PUT, "/internal/v1/nodes/0/shutdown", &zero_node_params, "{\"type\":\"remove\"}", MetadataHttpServer.metadataRequestNodeShutdown);
    defer zero_node_shutdown.deinit();
    try std.testing.expectEqual(@as(u16, 404), zero_node_shutdown.status.code);

    var zero_node_finalize = try server.executeTypedHandlerForTest(.DELETE, "/internal/v1/nodes/0", &zero_node_params, MetadataHttpServer.metadataFinalizeNodeShutdown);
    defer zero_node_finalize.deinit();
    try std.testing.expectEqual(@as(u16, 404), zero_node_finalize.status.code);

    var store = try server.executeTypedHandlerWithBodyForTest(.POST, routes.Routes.internal_nodes, &.{}, "{\"store_id\":7,\"node_id\":7}", MetadataHttpServer.metadataRegisterNode);
    defer store.deinit();
    try std.testing.expectEqual(@as(u16, 202), store.status.code);

    const node_7_params = [_]httpx.RouteParam{.{ .name = "node_id", .value = "7" }};
    var store_status = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/nodes/7/status", &node_7_params, "{\"store_id\":7,\"health_class\":\"healthy\",\"group_statuses\":[{\"group_id\":9,\"observed_reallocation_request_id\":24197857203266734864793317670504947440}]}", MetadataHttpServer.metadataReportNodeStatus);
    defer store_status.deinit();
    try std.testing.expectEqual(@as(u16, 202), store_status.status.code);

    const restore_body = try testInternalTableRestoreRequestBodyAlloc(
        std.testing.allocator,
        "snap1",
        "docs",
        "file:///tmp/out",
        "test-backups",
    );
    defer std.testing.allocator.free(restore_body);
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};
    var restore = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/restore", &table_params, restore_body, MetadataHttpServer.metadataRestoreTable);
    defer restore.deinit();
    try std.testing.expectEqual(@as(u16, 202), restore.status.code);

    var split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/split", &table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
    defer split.deinit();
    try std.testing.expectEqual(@as(u16, 202), split.status.code);

    var merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/merge", &table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9,\"allow_doc_identity_reassignment\":true}", MetadataHttpServer.metadataRequestTableMerge);
    defer merge.deinit();
    try std.testing.expectEqual(@as(u16, 202), merge.status.code);

    // Internal clients percent-encode physical catalog names (including the
    // table: prefix). Resolve decoded names, and reject malformed escapes
    // before reaching the topology mutation source.
    const encoded_table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "%64ocs" }};
    var encoded_split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/%64ocs/split", &encoded_table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
    defer encoded_split.deinit();
    try std.testing.expectEqual(@as(u16, 202), encoded_split.status.code);
    var encoded_merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/%64ocs/merge", &encoded_table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9,\"allow_doc_identity_reassignment\":true}", MetadataHttpServer.metadataRequestTableMerge);
    defer encoded_merge.deinit();
    try std.testing.expectEqual(@as(u16, 202), encoded_merge.status.code);
    const invalid_table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs%ZZ" }};
    var invalid_split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs%ZZ/split", &invalid_table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
    defer invalid_split.deinit();
    try std.testing.expectEqual(@as(u16, 400), invalid_split.status.code);
    var invalid_merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs%ZZ/merge", &invalid_table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9}", MetadataHttpServer.metadataRequestTableMerge);
    defer invalid_merge.deinit();
    try std.testing.expectEqual(@as(u16, 400), invalid_merge.status.code);

    try std.testing.expectEqual(@as(usize, 1), source.reallocate_count);
    try std.testing.expectEqual(@as(usize, 1), source.node_count);
    try std.testing.expectEqual(@as(usize, 1), source.store_count);
    try std.testing.expectEqual(@as(usize, 1), source.store_status_count);
    try std.testing.expectEqual(@as(usize, 1), source.restore_count);
    try std.testing.expectEqual(@as(usize, 2), source.split_count);
    try std.testing.expectEqual(@as(usize, 2), source.merge_count);
}

test "metadata http server rejects split and merge during active doc identity reassignment before source mutation" {
    const FakeSource = struct {
        split_count: usize = 0,
        merge_count: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .head = head,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .request_split = requestSplit,
                    .request_merge = requestMerge,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 1,
                    .name = "docs",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{
                        .group_id = 9,
                        .range_id = 9,
                        .table_id = 1,
                        .start_key = "doc:a",
                        .end_key = "doc:m",
                    },
                    .{
                        .group_id = 10,
                        .range_id = 10,
                        .table_id = 1,
                        .start_key = "doc:m",
                        .end_key = "doc:z",
                    },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                .merged_group_statuses = @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                    .{ .group_id = 9, .doc_identity_reassignment_active = true },
                    .{ .group_id = 10, .doc_identity_reassignment_active = true },
                })[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn requestSplit(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: SplitRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.split_count += 1;
        }

        fn requestMerge(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: MergeRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.merge_count += 1;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};

    var split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/split", &table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
    defer split.deinit();
    try std.testing.expectEqual(@as(u16, 409), split.status.code);
    try std.testing.expectEqualStrings("doc identity namespace mismatch", split.body.?);

    var merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/merge", &table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9,\"allow_doc_identity_reassignment\":true}", MetadataHttpServer.metadataRequestTableMerge);
    defer merge.deinit();
    try std.testing.expectEqual(@as(u16, 409), merge.status.code);
    try std.testing.expectEqualStrings("doc identity namespace mismatch", merge.body.?);

    try std.testing.expectEqual(@as(usize, 0), source.split_count);
    try std.testing.expectEqual(@as(usize, 0), source.merge_count);
}

test "metadata http server maps source split merge doc identity conflicts" {
    const FakeSource = struct {
        split_count: usize = 0,
        failure: anyerror = error.DocIdentityNamespaceMismatch,
        merge_count: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .head = head,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .request_split = requestSplit,
                    .request_merge = requestMerge,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 1,
                    .name = "docs",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{
                        .group_id = 9,
                        .range_id = 9,
                        .table_id = 1,
                        .start_key = "doc:a",
                        .end_key = "doc:m",
                    },
                    .{
                        .group_id = 10,
                        .range_id = 10,
                        .table_id = 1,
                        .start_key = "doc:m",
                        .end_key = "doc:z",
                    },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                .merged_group_statuses = @constCast((&[_]metadata_reconciler.MergedGroupStatus{
                    .{ .group_id = 9 },
                    .{ .group_id = 10 },
                })[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn requestSplit(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: SplitRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualStrings("doc:m", req.split_key);
            self.split_count += 1;
            return self.failure;
        }

        fn requestMerge(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: MergeRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqual(@as(u64, 10), req.donor_group_id);
            try std.testing.expectEqual(@as(u64, 9), req.receiver_group_id);
            self.merge_count += 1;
            return self.failure;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};

    var split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/split", &table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
    defer split.deinit();
    try std.testing.expectEqual(@as(u16, 409), split.status.code);
    try std.testing.expectEqualStrings("doc identity namespace mismatch", split.body.?);

    var merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/merge", &table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9}", MetadataHttpServer.metadataRequestTableMerge);
    defer merge.deinit();
    try std.testing.expectEqual(@as(u16, 409), merge.status.code);
    try std.testing.expectEqualStrings("doc identity namespace mismatch", merge.body.?);

    try std.testing.expectEqual(@as(usize, 1), source.split_count);
    try std.testing.expectEqual(@as(usize, 1), source.merge_count);
    for ([_]anyerror{
        error.NotLeader,
        error.MetadataLinearizableReadTimeout,
        error.MetadataMutationOutcomeUnknown,
        error.MetadataProposalApplyTimeout,
        error.MetadataMutationNotApplied,
    }) |failure| {
        source.failure = failure;
        var unavailable_split = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/split", &table_params, "{\"split_key\":\"doc:m\"}", MetadataHttpServer.metadataRequestTableSplit);
        defer unavailable_split.deinit();
        var unavailable_merge = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/merge", &table_params, "{\"donor_group_id\":10,\"receiver_group_id\":9}", MetadataHttpServer.metadataRequestTableMerge);
        defer unavailable_merge.deinit();
        for ([_]*httpx.Response{ &unavailable_split, &unavailable_merge }) |response| {
            try std.testing.expectEqual(@as(u16, 503), response.status.code);
            const outcome = response.headers.get(routes.Routes.raft_mutation_outcome_header).?;
            try std.testing.expectEqualStrings(
                if (failure == error.NotLeader) routes.Routes.raft_mutation_outcome_not_proposed else if (failure == error.MetadataMutationNotApplied) routes.Routes.raft_mutation_outcome_not_applied else routes.Routes.raft_mutation_outcome_unknown,
                outcome,
            );
            try std.testing.expectEqual(failure == error.NotLeader, response.headers.get(http_common.metadata_mutation_not_admitted_header) != null);
        }
    }
}

test "metadata merge request validation rejects incompatible doc identity namespaces" {
    var statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{
            .group_id = 91,
            .doc_identity = .{
                .namespace_table_id = 9,
                .namespace_shard_id = 91,
                .namespace_range_id = 9001,
                .next_ordinal = 12,
                .allocated_ordinals = 11,
            },
        },
        .{
            .group_id = 92,
            .doc_identity = .{
                .namespace_table_id = 9,
                .namespace_shard_id = 92,
                .namespace_range_id = 9002,
                .next_ordinal = 7,
                .allocated_ordinals = 6,
            },
        },
    };
    const snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
        .merged_group_statuses = @constCast(statuses[0..]),
    };

    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 92, false),
    );
    try validateMergeDocIdentityCompatibility(&snapshot, 91, 92, true);

    statuses[0].doc_identity.rebuild_required = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 92, true),
    );
    statuses[0].doc_identity.rebuild_required = false;
    statuses[1].doc_identity_namespace_conflict = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 92, true),
    );
    statuses[1].doc_identity_namespace_conflict = false;
    statuses[0].doc_identity_reassignment_active = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 92, true),
    );
    statuses[0].doc_identity_reassignment_active = false;
    statuses[0].doc_identity.ordinal_capacity_exhausted = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 92, true),
    );
    statuses[0].doc_identity.ordinal_capacity_exhausted = false;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 93, false),
    );
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 91, 93, true),
    );
}

test "metadata merge validation handles rolling mixed-version doc identity status fixtures" {
    var statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{
            .group_id = 101,
            // Old binaries report no ordinal rows. Merge validation must not
            // require a namespace until both sides advertise DOCID metadata.
            .doc_identity = .{},
        },
        .{
            .group_id = 102,
            .doc_identity = .{
                .namespace_table_id = 10,
                .namespace_shard_id = 102,
                .namespace_range_id = 1002,
                .next_ordinal = 12,
                .allocated_ordinals = 11,
            },
        },
    };
    const snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
        .merged_group_statuses = @constCast(statuses[0..]),
    };

    try validateMergeDocIdentityCompatibility(&snapshot, 101, 102, false);

    statuses[0].doc_identity_reassignment_active = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 101, 102, true),
    );
    statuses[0].doc_identity_reassignment_active = false;

    statuses[0].doc_identity = .{
        .namespace_table_id = 10,
        .namespace_shard_id = 101,
        .namespace_range_id = 1001,
        .next_ordinal = 3,
        .allocated_ordinals = 2,
    };
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateMergeDocIdentityCompatibility(&snapshot, 101, 102, false),
    );
    try validateMergeDocIdentityCompatibility(&snapshot, 101, 102, true);
}

test "metadata split request validation rejects stale doc identity namespace" {
    var statuses = [_]metadata_reconciler.MergedGroupStatus{.{
        .group_id = 91,
        .doc_identity = .{
            .namespace_table_id = 9,
            .namespace_shard_id = 91,
            .namespace_range_id = 9001,
            .next_ordinal = 12,
            .allocated_ordinals = 11,
        },
    }};
    const snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
        .merged_group_statuses = @constCast(statuses[0..]),
    };

    try validateSplitDocIdentityCompatibility(&snapshot, 91);
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateSplitDocIdentityCompatibility(&snapshot, 92),
    );

    statuses[0].doc_identity.rebuild_required = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateSplitDocIdentityCompatibility(&snapshot, 91),
    );
    statuses[0].doc_identity.rebuild_required = false;
    statuses[0].doc_identity_namespace_conflict = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateSplitDocIdentityCompatibility(&snapshot, 91),
    );
    statuses[0].doc_identity_namespace_conflict = false;
    statuses[0].doc_identity_reassignment_active = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateSplitDocIdentityCompatibility(&snapshot, 91),
    );
    statuses[0].doc_identity_reassignment_active = false;
    statuses[0].doc_identity.ordinal_capacity_exhausted = true;
    try std.testing.expectError(
        error.DocIdentityNamespaceMismatch,
        validateSplitDocIdentityCompatibility(&snapshot, 91),
    );
}

test "metadata http server returns 400 for invalid internal restore backup locations" {
    const FakeSource = struct {
        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .restore_table = restoreTable,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 2, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        pub fn restoreTable(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: []const u8, _: *const backups_api.TableBackupManifest) !void {
            return error.MissingEndpoint;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());

    const restore_body = try testInternalTableRestoreRequestBodyAlloc(
        std.testing.allocator,
        "snap1",
        "docs",
        "s3://bucket/out",
        "test-backups",
    );
    defer std.testing.allocator.free(restore_body);
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};
    var restore = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs/restore", &table_params, restore_body, MetadataHttpServer.metadataRestoreTable);
    defer restore.deinit();
    try std.testing.expectEqual(@as(u16, 400), restore.status.code);
    try std.testing.expect(std.mem.startsWith(u8, restore.headers.get("content-type").?, "text/plain"));
    try std.testing.expectEqualStrings(
        "missing S3-compatible endpoint; set AWS_ENDPOINT_URL for s3:// backups",
        restore.body.?,
    );
}

test "metadata http server accepts reseed exact cutover route" {
    const FakeSource = struct {
        reseed_table_name: ?[]const u8 = null,
        reseed_source_ordinal: ?u32 = null,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .head = head,
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .reseed_replication_source_exact_cutover = reseedReplicationSourceExactCutover,
                },
            };
        }

        fn head(_: *anyopaque) !metadata_api.MetadataHead {
            return .{ .metadata_group_id = 1, .metadata_epoch = 3 };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metadata_epoch = 3, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 3, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
            snapshot.* = undefined;
        }

        fn reseedReplicationSourceExactCutover(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reseed_table_name = table_name;
            self.reseed_source_ordinal = source_ordinal;
            return .{
                .slot_name = try alloc.dupe(u8, "fresh_slot"),
                .publication_name = try alloc.dupe(u8, "fresh_pub"),
            };
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const reseed_params = [_]httpx.RouteParam{
        .{ .name = "table_name", .value = "table%3Adocs" },
        .{ .name = "source_ordinal", .value = "1" },
    };
    var resp = try server.executeTypedHandlerForTest(.POST, "/internal/v1/tables/table%3Adocs/replication-sources/1/reseed-exact-cutover", &reseed_params, MetadataHttpServer.metadataReseedReplicationSourceExactCutover);
    defer resp.deinit();
    try std.testing.expectEqual(@as(u16, 202), resp.status.code);
    try std.testing.expectEqualStrings("table:docs", source.reseed_table_name.?);
    try std.testing.expectEqual(@as(u32, 1), source.reseed_source_ordinal.?);
    try std.testing.expect(std.mem.indexOf(u8, resp.body.?, "\"slot_name\":\"fresh_slot\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body.?, "\"publication_name\":\"fresh_pub\"") != null);
}

test "metadata http server returns retryable authority response when reconcile lease is not held" {
    const FakeSource = struct {
        create_calls: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .status = status,
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .create_table = createTable,
                },
            };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.UnexpectedStatusCall;
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.UnexpectedAdminSnapshotCall;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        pub fn createTable(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            table_name: []const u8,
            _: tables_api.CreateTableRequest,
        ) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            self.create_calls += 1;
            return error.ReconcileLeaseNotHeld;
        }
    };

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    const table_params = [_]httpx.RouteParam{.{ .name = "table_name", .value = "docs" }};
    var resp = try server.executeTypedHandlerWithBodyForTest(.POST, "/internal/v1/tables/docs", &table_params, "{}", MetadataHttpServer.metadataCreateTable);
    defer resp.deinit();

    try std.testing.expectEqual(@as(u16, 503), resp.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.create_calls);
    try std.testing.expectEqualStrings(http_common.metadata_not_leader_value, resp.headers.get(http_common.metadata_not_leader_header).?);
    try std.testing.expect(resp.headers.get(http_common.metadata_mutation_not_admitted_header) == null);
}

test "forwarded table mutation uses its single campaign allowance" {
    const FakeSource = struct {
        recovered: bool = false,
        recover_calls: usize = 0,
        create_calls: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{ .ptr = self, .vtable = &.{
                .status = status,
                .admin_snapshot = adminSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .preflight_table_mutation_authority = preflight,
                .recover_table_mutation_authority = recover,
                .create_table = createTable,
            } };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.UnexpectedAdminSnapshotCall;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn preflight(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.recovered) return error.NotLeader;
        }

        fn recover(ptr: *anyopaque, remaining_ms: u32) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u32, 500), remaining_ms);
            self.recover_calls += 1;
            self.recovered = true;
        }

        pub fn createTable(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, _: tables_api.CreateTableRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            self.create_calls += 1;
        }
    };

    const body = try std.json.Stringify.valueAlloc(std.testing.allocator, routes.ForwardedTableMutation{
        .kind = .create_table,
        .table_name = "docs",
        .definition_json = "{}",
    }, .{ .emit_null_optional_fields = false });
    defer std.testing.allocator.free(body);
    var request = try httpx.Request.init(std.testing.allocator, .POST, routes.Routes.internal_forwarded_table_mutation);
    defer request.deinit();
    try request.setHeader(routes.Routes.raft_mutation_remaining_ms_header, "500");
    try request.setHeader(routes.Routes.raft_mutation_forwards_remaining_header, "1");
    try request.setHeader(routes.Routes.raft_mutation_campaign_allowed_header, "true");
    try request.setBody(body);
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var response = try server.metadataTableMutationForwarded(&ctx);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 201), response.status.code);
    try std.testing.expectEqual(@as(usize, 1), source.recover_calls);
    try std.testing.expectEqual(@as(usize, 1), source.create_calls);
    try std.testing.expectEqualStrings(
        routes.Routes.raft_mutation_outcome_committed,
        response.headers.get(routes.Routes.raft_mutation_outcome_header).?,
    );
}

test "invalid forwarded table mutation never preflights or campaigns" {
    const FakeSource = struct {
        preflight_calls: usize = 0,
        recover_calls: usize = 0,

        fn iface(self: *@This()) AdminSource {
            return .{ .ptr = self, .vtable = &.{
                .status = status,
                .admin_snapshot = adminSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .preflight_table_mutation_authority = preflight,
                .recover_table_mutation_authority = recover,
            } };
        }

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.UnexpectedAdminSnapshotCall;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn preflight(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.preflight_calls += 1;
            return error.NotLeader;
        }

        fn recover(ptr: *anyopaque, _: u32) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.recover_calls += 1;
        }
    };

    const body = try std.json.Stringify.valueAlloc(std.testing.allocator, routes.ForwardedTableMutation{
        .kind = .create_table,
        .table_name = "docs",
        .definition_json = "{",
    }, .{ .emit_null_optional_fields = false });
    defer std.testing.allocator.free(body);
    var request = try httpx.Request.init(std.testing.allocator, .POST, routes.Routes.internal_forwarded_table_mutation);
    defer request.deinit();
    try request.setHeader(routes.Routes.raft_mutation_remaining_ms_header, "500");
    try request.setHeader(routes.Routes.raft_mutation_forwards_remaining_header, "1");
    try request.setHeader(routes.Routes.raft_mutation_campaign_allowed_header, "true");
    try request.setBody(body);
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();

    var source = FakeSource{};
    var server = MetadataHttpServer.init(std.testing.allocator, .{}, source.iface());
    var response = try server.metadataTableMutationForwarded(&ctx);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 400), response.status.code);
    try std.testing.expectEqual(@as(usize, 0), source.preflight_calls);
    try std.testing.expectEqual(@as(usize, 0), source.recover_calls);
    try std.testing.expectEqualStrings(
        routes.Routes.raft_mutation_outcome_not_proposed,
        response.headers.get(routes.Routes.raft_mutation_outcome_header).?,
    );
}

test "table topology mutation non-application response never claims non-admission" {
    var request = try httpx.Request.init(std.testing.allocator, .POST, routes.Routes.internal_forwarded_table_mutation);
    defer request.deinit();
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();
    try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
    var response = try MetadataHttpServer.metadataMutationError(&ctx, error.MetadataMutationNotApplied);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 503), response.status.code);
    try std.testing.expectEqualStrings(routes.Routes.raft_mutation_outcome_not_applied, response.headers.get(routes.Routes.raft_mutation_outcome_header).?);
    try std.testing.expect(response.headers.get(http_common.metadata_mutation_not_admitted_header) == null);
}

test "metadata mutation pre-admission responses prove proposal was not admitted" {
    const errors = [_]anyerror{
        error.NotLeader,
        error.ProposalDropped,
        error.LeaderTransferInProgress,
    };
    for (errors) |err| {
        var request = try httpx.Request.init(std.testing.allocator, .POST, "/internal/v1/reallocate");
        defer request.deinit();
        var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
        defer ctx.deinit();

        var resp = try MetadataHttpServer.metadataMutationError(&ctx, err);
        defer resp.deinit();
        try std.testing.expectEqual(@as(u16, 503), resp.status.code);
        try std.testing.expectEqualStrings(
            http_common.metadata_mutation_not_admitted_value,
            resp.headers.get(http_common.metadata_mutation_not_admitted_header).?,
        );
    }
}

test "metadata node lifecycle distinguishes pre-admission rejection from partial outcome" {
    var rejected_request = try httpx.Request.init(std.testing.allocator, .PUT, "/internal/v1/nodes/9/shutdown");
    defer rejected_request.deinit();
    var rejected_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &rejected_request);
    defer rejected_ctx.deinit();

    var rejected = try MetadataHttpServer.nodeLifecycleMutationError(&rejected_ctx, error.ProposalDropped);
    defer rejected.deinit();
    try std.testing.expectEqual(@as(u16, 503), rejected.status.code);
    try std.testing.expectEqualStrings(
        http_common.metadata_mutation_not_admitted_value,
        rejected.headers.get(http_common.metadata_mutation_not_admitted_header).?,
    );

    var partial_request = try httpx.Request.init(std.testing.allocator, .PUT, "/internal/v1/nodes/9/shutdown");
    defer partial_request.deinit();
    var partial_ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &partial_request);
    defer partial_ctx.deinit();

    var partial = try MetadataHttpServer.nodeLifecycleMutationError(&partial_ctx, error.MetadataMutationOutcomeUnknown);
    defer partial.deinit();
    try std.testing.expectEqual(@as(u16, 503), partial.status.code);
    try std.testing.expect(partial.headers.get(http_common.metadata_mutation_not_admitted_header) == null);
    try std.testing.expectEqualStrings(
        http_common.metadata_not_leader_value,
        partial.headers.get(http_common.metadata_not_leader_header).?,
    );
}

test "metadata node protocol readiness is unavailable without whole-request retry proof" {
    var request = try httpx.Request.init(std.testing.allocator, .POST, routes.Routes.internal_nodes);
    defer request.deinit();
    var ctx = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer ctx.deinit();
    var response = try MetadataHttpServer.nodeMutationError(&ctx, error.RuntimeStatusProtocolUnavailable);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 503), response.status.code);
    // Registration may already have persisted its node before store admission
    // needs a newer profile. Do not claim the whole request was unadmitted.
    try std.testing.expect(response.headers.get(http_common.metadata_mutation_not_admitted_header) == null);
}

test "public execution routing budgets translate the ingress executor clock" {
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 7 * std.time.ns_per_s });
    defer clock.deinit();
    var request = try httpx.Request.init(std.testing.allocator, .POST, "/internal/v1/routing-snapshot");
    defer request.deinit();
    var ctx = httpx.Context.init(std.testing.allocator, clock.io(), &request);
    defer ctx.deinit();
    @import("../request_deadline.zig").tighten(&ctx, 100);
    const before = platform_time.monotonicNs();
    try MetadataHttpServer.applyRoutingBudget(&ctx);
    const after = platform_time.monotonicNs();
    try std.testing.expect(ctx.application_deadline_io == null);
    try std.testing.expect(ctx.application_deadline_ns.? >= before + 100 * std.time.ns_per_ms);
    try std.testing.expect(ctx.application_deadline_ns.? <= after + 100 * std.time.ns_per_ms);
    @import("../request_deadline.zig").tighten(&ctx, 50);
    try clock.advance(50 * std.time.ns_per_ms);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, MetadataHttpServer.applyRoutingBudget(&ctx));

    ctx.application_deadline_ns = null;
    try request.headers.append(routes.routing_remaining_ms_header, "250");
    @import("../request_deadline.zig").tighten(&ctx, 100);
    const privacy_request = try MetadataHttpServer.privacyPolicyRequestContext(&ctx);
    try std.testing.expect(privacy_request.deadline_io != null);
    try std.testing.expectEqual(@as(?u64, 7150 * std.time.ns_per_ms), privacy_request.deadline_ns);
    try clock.advance(100 * std.time.ns_per_ms);
    try std.testing.expectError(error.DeadlineExceeded, privacy_request.ensureActive());
    try std.testing.expectError(error.DeadlineExceeded, MetadataHttpServer.privacyPolicyRequestContext(&ctx));
}

test "SQL pgwire native metadata system catalog distinguishes preflight from accepted failures" {
    const a = std.testing.allocator;
    const Fixture = struct {
        mode: enum { preflight, accepted, not_applied } = .preflight,
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn catalog(ptr: *anyopaque, _: std.mem.Allocator, context: operation.RequestContext, _: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            if (fixture.mode != .preflight) context.markSQLSubmission();
            if (fixture.mode == .not_applied) return error.MetadataMutationNotApplied;
            if (fixture.mode == .preflight) return error.MetadataSnapshotUnavailable;
            return error.DeadlineExceeded;
        }
    };
    var fixture: Fixture = .{};
    const Call = @import("../system_catalog/server_call.zig").Call;
    const authority = @import("../system_catalog/setting_authority.zig");
    const secret = "sql-submission-fixture-secret";
    const issuer = "sql-submission-fixture";
    var server = MetadataHttpServer.init(a, .{ .setting_authority_secret = secret, .setting_authority_issuer = issuer }, .{ .ptr = &fixture, .vtable = &.{ .status = Fixture.status, .admin_snapshot = Fixture.snapshot, .free_admin_snapshot = Fixture.freeSnapshot, .system_catalog = Fixture.catalog } });
    const calls = [_]Call{
        .{ .transaction_session_compare = .{ .identity = .{ .group = 1, .incarnation = @splat('1') }, .frame = "c2Vzc2lvbg" } },
        .{ .sql_lock_mutate = .{
            .admission = .{ .nonce = @splat(1), .head = 0 },
            .incarnation = @splat(2),
            .standalone = false,
            .database = 1,
            .actor = .{ .session_user = .bootstrap, .credential = "" },
            .backend = .{ .incarnation = @splat(2), .id = @splat(3), .fence = 1 },
            .operation = .close_step,
        } },
        .{ .sql_prepared_mutate = .{
            .admission = .{ .nonce = @splat(1), .head = 0 },
            .incarnation = @splat(2),
            .database_id = 1,
            .actor = .{ .session_user = .bootstrap, .credential = "" },
            .operation = .{ .acknowledge_receipt = .{
                .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(3), .admission_digest = @splat(4), .expires_at_unix_ns = 10 },
                .txn_id = @splat(5),
            } },
        } },
        .{ .mutate = .{ .mutation = .{ .action = .create, .kind = .database, .name = "submission" } } },
        .{ .sql_type_mutate = .{
            .admission = .{ .nonce = @splat(1), .head = 0 },
            .target = .{ .table = "submission_enum" },
            .namespace_id = 2,
            .incarnation = @splat(7),
            .operation = .{ .create_enum = .{ .labels = &.{"open"}, .owner = .auth_disabled } },
        } },
    };
    for (calls) |call| {
        const body = try std.json.Stringify.valueAlloc(a, call, .{});
        defer a.free(body);
        const now: i64 = @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s));
        const grant = try authority.sign(a, secret, issuer, .admin, body, now);
        defer a.free(grant);
        for ([_]@FieldType(Fixture, "mode"){ .preflight, .accepted, .not_applied }) |mode| {
            fixture.mode = mode;
            var request = try httpx.Request.init(a, .POST, "/internal/v1/system-catalog");
            defer request.deinit();
            try request.setBody(body);
            try request.headers.append(@import("../api/internal_service_auth.zig").header_name, "host-verified-service-token");
            try request.headers.append(authority.header_name, grant);
            try request.headers.append(routes.Routes.raft_mutation_remaining_ms_header, "5000");
            try request.headers.append(routes.Routes.raft_mutation_forwards_remaining_header, "0");
            try request.headers.append(routes.Routes.raft_mutation_campaign_allowed_header, "false");
            var context = httpx.Context.init(a, std.testing.io, &request);
            defer context.deinit();
            var response = try server.metadataSystemCatalog(&context);
            defer response.deinit();
            try std.testing.expect(response.status.code >= 400);
            if (mode == .not_applied) try std.testing.expectEqual(@as(u16, 503), response.status.code);
            const outcome = switch (mode) {
                .preflight => routes.Routes.raft_mutation_outcome_not_proposed,
                .accepted => routes.Routes.raft_mutation_outcome_unknown,
                .not_applied => routes.Routes.raft_mutation_outcome_not_applied,
            };
            try std.testing.expectEqualStrings(outcome, response.headers.get(routes.Routes.raft_mutation_outcome_header).?);
        }
    }
}

test "metadata source scope HTTP fences identities and refuses unsigned captures" {
    const scopes = @import("../api/source_scope_metadata.zig");
    const a = std.testing.allocator;
    const Fake = struct {
        calls: usize = 0,
        changed_after_read: bool = false,
        fn identity(raw: *anyopaque) !metadata_api.CatalogIdentity {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .metadata_group_id = 77, .metadata_incarnation = if (self.changed_after_read and self.calls != 0) "22222222222222222222222222222222".* else "11111111111111111111111111111111".* };
        }
        fn read(raw: *anyopaque, alloc: std.mem.Allocator, input: scopes.wire.Request, request: operation.RequestContext) !scopes.wire.capture.Snapshot {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try request.ensureActive();
            try std.testing.expectEqualStrings("source-scope-maintenance", request.principal.?.subject);
            self.calls += 1;
            return .{ .cut = .{ .group_id = input.query.metadata_group_id, .incarnation = input.query.metadata_incarnation, .index = 42 }, .spec = .{ .actor_table_id = input.query.actor_table_id, .source_id = input.query.source_id, .generation = 1, .binding = @splat(3), .checkpoint_owner = .{ .metadata_group_id = 77, .metadata_incarnation = input.query.metadata_incarnation, .namespace = @splat(4), .root_generation = 0, .group_id = 17 } }, .phase = .active, .actor_revision = 1, .live_definition = true, .checkpoint_table = try alloc.dupe(u8, "checkpoint") };
        }
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn snapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var fake: Fake = .{};
    var server = MetadataHttpServer.init(a, .{}, .{ .ptr = &fake, .vtable = &.{ .catalog_identity = Fake.identity, .status = Fake.status, .admin_snapshot = Fake.snapshot, .free_admin_snapshot = Fake.free }, .source_scopes = .{ .ptr = &fake, .read_fn = Fake.read } });
    var unsigned = try server.executeTypedHandlerWithBodyForTest(.POST, scopes.path, &.{}, "{}", MetadataHttpServer.metadataSourceScopeCapture);
    defer unsigned.deinit();
    try std.testing.expectEqual(@as(u16, 403), unsigned.status.code);
    for ([_]u64{ 78, 77, 77 }) |group| {
        const input: scopes.wire.Request = .{ .version = 1, .query = .{ .metadata_group_id = group, .metadata_incarnation = "11111111111111111111111111111111".*, .actor_table_id = 7, .source_id = @splat(2), .minimum_applied_index = 40 } };
        const body = try scopes.wire.encodeRequest(a, input);
        defer a.free(body);
        var request = try httpx.Request.init(a, .POST, scopes.path);
        defer request.deinit();
        try request.setBody(body);
        // This direct-handler fixture delegates signature verification to host middleware.
        try request.setHeader(@import("../api/internal_service_auth.zig").header_name, "verified-by-host-fixture");
        try request.setHeader(routes.routing_remaining_ms_header, "1000");
        var ctx = httpx.Context.init(a, std.testing.io, &request);
        defer ctx.deinit();
        const changed = fake.changed_after_read;
        var response = try server.metadataSourceScopeCapture(&ctx);
        defer response.deinit();
        if (group == 78 or changed) {
            try std.testing.expectEqual(@as(u16, 409), response.status.code);
            if (group == 78) try std.testing.expectEqual(@as(usize, 0), fake.calls);
        } else {
            try std.testing.expectEqual(@as(u16, 200), response.status.code);
            var result = try scopes.wire.decodeReply(a, input, response.body.?);
            defer result.deinit(a);
            try std.testing.expectEqual(@as(u64, 42), result.cut.index);
            fake.calls = 0;
            fake.changed_after_read = true;
        }
    }
}
