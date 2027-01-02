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

//! Catalog RPCs used by the data gateway. Endpoint affinity, negotiated
//! capabilities and cache ownership stay with the runtime. All system
//! commands use the same request envelope and policy, including new tags.
const std = @import("std");
const delivery = @import("remote_catalog_delivery.zig");
const record_reader = @import("antfly-json").records;
const antfly = @import("runtime_root.zig");
const platform_time = @import("antfly_platform").time;
const convergence = @import("../metadata/catalog_convergence.zig");
const features = antfly.metadata_api.catalog_capabilities;
const VTable = antfly.public_api.http_server.StatusSource.VTable;

pub fn Client(comptime RemoteMetadataSource: type, comptime deps: anytype) type {
    return struct {
        const remote_metadata_snapshot_timeout_ns = deps.remote_metadata_snapshot_timeout_ns;
        const lockAtomic = deps.lockAtomic;
        const isRetryableControlPlaneTransportError = deps.isRetryableControlPlaneTransportError;
        const stringifyJsonAlloc = deps.stringifyJsonAlloc;
        const freeAdminSnapshotOwned = deps.freeAdminSnapshotOwned;
        const requestDeadlineOnClock = RemoteMetadataSource.requestDeadlineOnClock;
        const remoteLinearizableSnapshot = RemoteMetadataSource.remoteLinearizableSnapshot;

        pub fn methods(comptime base: VTable) VTable {
            var result = base;
            result.system_catalog = remoteSystemCatalog;
            result.table_record = remoteTableRecord;
            result.create_table = remoteCreateTable;
            result.create_table_with_receipt = remoteCreateTableWithReceipt;
            result.privacy_mutation = remotePrivacyMutation;
            result.replace_table_definition = remoteReplaceTableDefinition;
            result.replace_table_definition_stamped = remoteReplaceTableDefinitionStamped;
            result.get_lake_index_lifecycle = remoteGetLakeIndexLifecycle;
            result.mutate_lake_index_lifecycle = remoteMutateLakeIndexLifecycle;
            result.restore_table = remoteRestoreTable;
            result.drop_table = remoteDropTable;
            result.drop_table_exact = remoteDropTableExact;
            result.update_schema = remoteUpdateSchema;
            result.mutate_schema = remoteMutateSchema;
            result.create_index = remoteCreateIndex;
            result.drop_index = remoteDropIndex;
            result.drop_index_stamped = remoteDropIndexStamped;
            result.put_artifact_enrichment = remotePutArtifactEnrichment;
            result.delete_artifact_enrichment = remoteDeleteArtifactEnrichment;
            result.wait_catalog = remoteWaitCatalog;
            result.install_extension = remoteInstallExtension;
            result.update_extension = remoteUpdateExtension;
            result.drop_extension = remoteDropExtension;
            result.enable_extension = remoteEnableExtension;
            result.disable_extension = remoteDisableExtension;
            result.configure_extension = remoteConfigureExtension;
            result.restore_extensions = remoteRestoreExtensions;
            return features.bind(VTable, .gateway, features.all, result);
        }

        pub fn remoteValidateCatalogPublication(
            ptr: *anyopaque,
            contract: antfly.metadata_api.CatalogPublicationContract,
        ) !bool {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            var last_err: anyerror = error.NotLeader;
            const endpoints = self.metadataAuthorityOrder();
            for (0..self.base_uris.len) |attempt| {
                const index = endpoints.index(attempt);
                var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
                defer arena.deinit();
                const scratch = arena.allocator();
                var metadata_client = self.metadataClient(scratch);
                const valid = metadata_client.validateCatalogPublication(self.base_uris[index], contract) catch |err| {
                    last_err = err;
                    continue;
                };
                return valid;
            }
            return last_err;
        }

        pub fn remoteValidateCatalogTablePublication(
            ptr: *anyopaque,
            contract: antfly.metadata_api.CatalogTablePublicationContract,
        ) !bool {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            var last_err: anyerror = error.NotLeader;
            const endpoints = self.metadataAuthorityOrder();
            for (0..self.base_uris.len) |attempt| {
                const index = endpoints.index(attempt);
                var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
                defer arena.deinit();
                const scratch = arena.allocator();
                var metadata_client = self.metadataClient(scratch);
                const valid = metadata_client.validateCatalogTablePublication(self.base_uris[index], contract) catch |err| {
                    last_err = err;
                    continue;
                };
                return valid;
            }
            return last_err;
        }

        pub fn remoteValidateCatalogGroupRetirement(
            ptr: *anyopaque,
            contract: antfly.metadata_api.CatalogGroupRetirementContract,
        ) !antfly.metadata_api.CatalogGroupRetirementValidation {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            var last_err: anyerror = error.NotLeader;
            const endpoints = self.metadataAuthorityOrder();
            for (0..self.base_uris.len) |attempt| {
                const index = endpoints.index(attempt);
                var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
                defer arena.deinit();
                const scratch = arena.allocator();
                var metadata_client = self.metadataClient(scratch);
                const validation = metadata_client.validateCatalogGroupRetirement(
                    self.base_uris[index],
                    contract,
                ) catch |err| {
                    last_err = err;
                    continue;
                };
                return validation;
            }
            return last_err;
        }

        pub fn readSystemCatalog(self: *RemoteMetadataSource, alloc: std.mem.Allocator, request: antfly.public_api.operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            return readSystemCatalogAtIdentity(self, alloc, request, input, null);
        }

        pub fn readSystemCatalogAtIdentity(self: *RemoteMetadataSource, alloc: std.mem.Allocator, request: antfly.public_api.operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call, expected: ?antfly.metadata_api.CatalogIdentity) ![]u8 {
            // The forwarding envelope bounds one RPC, not the complete read.
            // Share the caller's existing snapshot allowance across attempts so
            // a slow/failed peer cannot consume a fresh budget or prematurely
            // terminate write validation while its caller still has time left.
            const deadline = try requestDeadlineOnClock(request, self.awakeNs(), remote_metadata_snapshot_timeout_ns);
            // Pin the endpoint order for each pass. Concurrent successful calls
            // may change affinity, but must not cause this read to skip a peer.
            const wire_limit_ms = antfly.public_api.raft_mutation_forwarding.max_remaining_ms;
            const probe = input.shortReadProbe();
            const start_ns = self.awakeNs();
            var attempts: usize = 0;
            defer if (probe and self.awakeNs() -| start_ns >= std.time.ns_per_s) {
                std.log.debug("slow catalog read selector={s} attempts={} elapsed_ms={}", .{ @tagName(input), attempts, (self.awakeNs() -| start_ns) / std.time.ns_per_ms });
            };
            const cancellation_poll_ns = 10 * std.time.ns_per_ms;
            var retry_delay_ns: u64 = cancellation_poll_ns;
            var attempt_limit_ms: u32 = if (probe and self.base_uris.len > 1) @min(delivery.initial_read_probe_ms, wire_limit_ms) else wire_limit_ms;
            while (true) {
                const endpoints = self.metadataAuthorityOrder();
                var terminal_error: ?anyerror = null;
                var unsupported_peer = false;
                for (0..self.base_uris.len) |attempt| {
                    try request.ensureActive();
                    const now_ns = self.awakeNs();
                    if (now_ns >= deadline) return error.DeadlineExceeded;
                    // The caller may already have spent most of its budget.
                    // Reserve a share for each untried voter on the initial
                    // probe pass, even when less than 500 ms remains.
                    const attempt_end = if (probe and attempts < self.base_uris.len)
                        delivery.attemptDeadline(now_ns, deadline, self.base_uris.len - attempt)
                    else
                        deadline;
                    const remaining_ns = attempt_end - now_ns;
                    const index = endpoints.index(attempt);
                    var client = self.metadataClient(alloc);
                    var cancellation = antfly.raft.transport.http_common.RequestCancellation.fromToken(request.cancellation);
                    const attempt_ms: u32 = @intCast(@min(
                        attempt_limit_ms,
                        @max(1, remaining_ns / std.time.ns_per_ms),
                    ));
                    attempts += 1;
                    var sample: antfly.public_api.operation.CatalogTiming = .{};
                    const profile = if (input == .resolve_many) request.catalog_timing else null;
                    var accepted = false;
                    defer if (profile) |result| result.includeAttempt(&sample, accepted);
                    const read = client.readSystemCatalogObserved(self.base_uris[index], input, attempt_ms, &cancellation, if (profile != null) &sample else null) catch |err| {
                        switch (input.readFailure(err, self.sql_snapshot_floor != 0)) {
                            .snapshot_unavailable => return error.SqlStatementReadUnavailable,
                            .propagate => return err,
                            .unsupported_peer => {
                                unsupported_peer = true;
                                continue;
                            },
                            .ordinary => {},
                        }
                        switch (err) {
                            error.ConcurrencyUnavailable => continue,
                            error.InvalidCatalogName, error.CatalogNotFound, error.CheckpointActivationChanged, error.CatalogGenerationChanged, error.NativePrimaryRetired, error.RestoreJobFenced, error.GenerationPublicationNotFound, error.GenerationPublicationChanged, error.InvalidGenerationPublication, error.UnsupportedNativeIndexOwner, error.CatalogPublicationProofPending, error.CatalogCommandTooLarge, error.OutOfMemory, error.Cancelled, error.Canceled => return err,
                            // A failed connection or handshake has no catalog
                            // response. Keep trying the configured peers within
                            // the same read deadline and identity checks.
                            error.TlsError => continue,
                            else => {
                                if (!antfly.metadata.authority.isRetryableError(err) and
                                    !isRetryableControlPlaneTransportError(err) and err != error.RemoteUnavailable)
                                    terminal_error = err;
                                continue;
                            },
                        }
                    };
                    errdefer read.deinit(alloc);
                    try request.ensureActive();
                    if (self.awakeNs() >= deadline) return error.DeadlineExceeded;
                    if (expected) |identity| {
                        if (read.metadata_group_id != identity.metadata_group_id or
                            !std.mem.eql(u8, &read.metadata_incarnation, &identity.metadata_incarnation))
                            return error.CatalogGenerationChanged;
                    }
                    self.acceptMetadataIdentity(read.metadata_group_id, read.metadata_incarnation) catch |err| {
                        read.deinit(alloc);
                        terminal_error = err;
                        continue;
                    };
                    // A predecessor may answer locally without checking its peers.
                    // A successful body alone cannot qualify the read on QuePaxa.
                    if (self.sql_snapshot_floor != 0 and input.requiresSqlSnapshotCapability() and read.sql_snapshot_version < self.sql_snapshot_floor)
                        return error.SqlStatementReadUnavailable;
                    accepted = true;
                    self.noteMetadataAuthoritySuccess(index);
                    if (request.sql_scope_supersession_ready) |ready| ready.* = read.sql_scope_supersession_ready;
                    if (request.sql_sequence_decoder_ready) |ready| ready.* = read.sql_sequence_decoder_ready;
                    return read.body;
                }
                if (terminal_error) |err| return err;
                // An old metadata peer cannot hide an available scoped cut.
                // Choose the legacy selector only after trying the configured
                // peers and receiving an explicit unsupported response.
                if (unsupported_peer) return error.UnsupportedOperation;
                attempt_limit_ms = @min(wire_limit_ms, attempt_limit_ms *| 2);
                // Back off only after every endpoint failed. During a sustained
                // outage, polling cancellation must not probe the whole roster.
                const retry_at = @min(deadline, self.awakeNs() +| retry_delay_ns);
                retry_delay_ns = @min(250 * std.time.ns_per_ms, 2 * retry_delay_ns);
                while (true) {
                    try request.ensureActive();
                    const now = self.awakeNs();
                    if (now >= deadline) return error.DeadlineExceeded;
                    if (now >= retry_at) break;
                    try self.io.sleep(.fromNanoseconds(@intCast(@min(retry_at - now, cancellation_poll_ns))), .awake);
                }
            }
        }

        pub fn readWriteValidation(self: *RemoteMetadataSource, alloc: std.mem.Allocator, request: antfly.public_api.operation.RequestContext, name: []const u8) ![]u8 {
            try request.ensureActive();
            const started = self.awakeNs();
            var remaining: u64 = remote_metadata_snapshot_timeout_ns;
            if (request.deadline_ns) |deadline| {
                const now = if (request.deadline_io) |borrow| clock: {
                    var receiver = try borrow.receive();
                    break :clock @as(u64, @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds)));
                } else platform_time.monotonicNs();
                remaining = @min(remaining, deadline -| now);
            }
            var bounded = request;
            bounded.deadline_ns = started +| remaining;
            bounded.deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&self.io);
            const slot = &self.validation_slots[std.hash.Wyhash.hash(0, name) % self.validation_slots.len];
            while (!slot.mutex.tryLock()) {
                try bounded.ensureActive();
                try self.io.sleep(.fromMilliseconds(1), .awake);
            }
            defer slot.mutex.unlock();
            while (true) {
                try bounded.ensureActive();
                lockAtomic(&self.cache_mutex);
                const generation = self.snapshot_invalidation_generation;
                self.cache_mutex.unlock();
                // The durable catalog revision includes extension membership but
                // excludes heartbeats. Check it once per validation batch, not per
                // row. A wall-clock TTL is unsafe: a completed remote DDL need not
                // invalidate this process's routing cache. Only coalesce a read
                // that STARTED after this request, so its linearization cannot
                // precede a schema change completed before the request began.
                const head = head: {
                    while (!self.validation_head_mutex.tryLock()) {
                        try bounded.ensureActive();
                        try self.io.sleep(.fromMilliseconds(1), .awake);
                    }
                    defer self.validation_head_mutex.unlock();
                    if (self.validation_head) |cached| if (self.validation_head_generation == generation and self.validation_head_started_ns > started) break :head cached;
                    const head_started = self.awakeNs();
                    const bytes = try readSystemCatalog(self, alloc, bounded, .write_validation_revision);
                    defer alloc.free(bytes);
                    var parsed = try record_reader.parseFromSlice(antfly.metadata_api.MetadataHead, alloc, bytes, .{});
                    defer parsed.deinit();
                    self.validation_head = parsed.value;
                    self.validation_head_started_ns = head_started;
                    self.validation_head_generation = generation;
                    break :head parsed.value;
                };
                if (slot.entry) |entry| if (entry.invalidation == generation and std.meta.eql(entry.head, head) and std.mem.eql(u8, entry.name, name)) {
                    try bounded.ensureActive();
                    return alloc.dupe(u8, entry.bytes);
                };
                const bytes = try readSystemCatalog(self, alloc, bounded, .{ .write_validation = name });
                errdefer alloc.free(bytes);
                try bounded.ensureActive();
                lockAtomic(&self.cache_mutex);
                const current = self.snapshot_invalidation_generation;
                self.cache_mutex.unlock();
                if (generation != current) {
                    alloc.free(bytes);
                    continue;
                }
                // A huge definition is valid but must not evict the cache's memory
                // bound: at most 128 * 256 KiB plus bounded table-name storage.
                if (bytes.len <= 256 * 1024 and name.len <= 1024) {
                    const owned_name = try self.alloc.dupe(u8, name);
                    errdefer self.alloc.free(owned_name);
                    const owned_bytes = try self.alloc.dupe(u8, bytes);
                    slot.clear(self.alloc);
                    slot.entry = .{ .name = owned_name, .bytes = owned_bytes, .head = head, .invalidation = generation };
                }
                return bytes;
            }
        }

        pub fn isSystemCatalogMutation(input: @import("../system_catalog/server_call.zig").Call) bool {
            return input.isMutation();
        }

        pub fn systemCatalogInvalidatesCatalog(self: *RemoteMetadataSource, input: @import("../system_catalog/server_call.zig").Call) bool {
            return @import("../system_catalog/operation_policy.zig").invalidatesProjection(self.alloc, input);
        }

        fn remoteTableRecord(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8) !?antfly.metadata.TableRecord {
            return readCatalogTable(ptr, a, name, .{});
        }

        fn readCatalogTable(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, context: antfly.public_api.operation.RequestContext) !?antfly.metadata.TableRecord {
            const bytes = try remoteSystemCatalog(ptr, a, context, .{ .table_record_read = name });
            defer a.free(bytes);
            var parsed = try record_reader.parseFromSlice(?antfly.metadata.TableRecord, a, bytes, .{ .allocate = .alloc_always });
            defer parsed.deinit();
            return if (parsed.value) |table| try antfly.metadata.table_manager.cloneTable(a, table) else null;
        }

        fn remoteGetLakeIndexLifecycle(ptr: *anyopaque, a: std.mem.Allocator, table_id: u64, request: antfly.public_api.operation.RequestContext) ![]u8 {
            return remoteSystemCatalog(ptr, a, request, .{ .lake_index_lifecycle_read = table_id });
        }
        fn remoteMutateLakeIndexLifecycle(ptr: *anyopaque, table_id: u64, revision: u64, mutation: @import("../metadata/lake_index_lifecycle.zig").Mutation, request: antfly.public_api.operation.RequestContext) !void {
            var context = request;
            // This callback is a private service capability, selected only after
            // the API has authorized the external table read.
            context.setting_admin = true;
            var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
            defer arena.deinit();
            _ = try remoteSystemCatalog(ptr, arena.allocator(), context, .{ .lake_index_lifecycle_mutate = .{ .table_id = table_id, .expected_revision = revision, .mutation = mutation } });
        }

        pub fn remoteSystemCatalog(ptr: *anyopaque, alloc: std.mem.Allocator, request: antfly.public_api.operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try request.ensureActive();
            try input.authorizeDelegation(request);
            if (input.policy().requiresLocalAssignment()) return error.Forbidden;
            if (input.policy().read_strategy == .write_validation) return readWriteValidation(self, alloc, request, input.write_validation);
            if (!isSystemCatalogMutation(input)) return readSystemCatalog(self, alloc, request, input);
            // Even ambiguous definition writes may have committed new topology.
            // Independent ownership/counter journals cannot change this catalog
            // cut; clearing it here would fence the request that issued them.
            const invalidates_catalog = systemCatalogInvalidatesCatalog(self, input);
            defer if (invalidates_catalog) self.invalidateCache();
            const direct_owner = input.policy().route == .assigned_worker;
            // An enclosing SQL statement can already have submitted another
            // operation. Track this delivery separately across discovery and
            // forwarding, then monotonically propagate its witness.
            var possible_submission = false;
            var tracked = request;
            tracked.sql_completion_submission = &possible_submission;
            defer if (possible_submission) request.markSQLSubmission();
            return self.withMetadataMutationApiClientControlled([]u8, struct {
                fn call(
                    remote: *RemoteMetadataSource,
                    client: *antfly.metadata_http_client.MetadataHttpClient,
                    base_uri: []const u8,
                    forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                    ctx: anytype,
                ) ![]u8 {
                    try ctx.request.ensureActive();
                    const is_schema_begin = ctx.input == .schema_validation_submit and @import("../metadata/schema_validation/ledger.zig").requiresAdmissionAuthority(ctx.input.schema_validation_submit);
                    if (@import("builtin").is_test) {
                        if (is_schema_begin and remote.test_faults.schema_begin_reply_lost.load(.acquire)) _ = remote.test_faults.schema_begin_replays.fetchAdd(1, .monotonic);
                    }
                    var bounded = forwarding;
                    if (ctx.request.deadline_ns) |deadline| {
                        const now: u64 = if (ctx.request.deadline_io) |borrow| blk: {
                            var receiver = try borrow.receive();
                            break :blk @intCast(@max(0, std.Io.Clock.awake.now(receiver.io()).nanoseconds));
                        } else @import("antfly_platform").time.monotonicNs();
                        if (now >= deadline) return error.DeadlineExceeded;
                        bounded.remaining_ms = @intCast(@min(bounded.remaining_ms, @max(1, (deadline - now) / std.time.ns_per_ms)));
                    }
                    var cancellation = antfly.raft.transport.http_common.RequestCancellation.fromToken(ctx.request.cancellation);
                    const bytes = try client.forwardSystemCatalogWithControl(base_uri, ctx.input, bounded, ctx.request.setting_admin, .{ .cancellation = &cancellation, .submitted = ctx.request.sql_completion_submission });
                    defer client.alloc.free(bytes);
                    if (@import("builtin").is_test) {
                        // Real HTTP, metadata preflight, proposal, committed apply
                        // and exact acceptance all ran. Lose ONLY their reply;
                        // recovery must read that retained identity, not replay.
                        if (is_schema_begin and remote.test_faults.lose_schema_begin_reply.swap(false, .acq_rel)) {
                            remote.test_faults.schema_begin_reply_lost.store(true, .release);
                            return error.MetadataMutationOutcomeUnknown;
                        }
                    }
                    return ctx.alloc.dupe(u8, bytes) catch return error.MetadataMutationOutcomeUnknown;
                }
            }.call, .{ .alloc = alloc, .request = tracked, .input = input }, tracked, .{
                .routing = if (direct_owner) .assigned_worker else .forwardable,
                .invalidation = .caller_managed,
                .retry = input.policy().retry,
            }) catch |err| return input.routedMutationError(err, possible_submission);
        }

        fn remoteCreateTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: antfly.public_api.tables.CreateTableRequest) !void {
            _ = try remoteCreateTableWithReceipt(ptr, alloc, table_name, req);
        }

        fn remoteCreateTableWithReceipt(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: antfly.public_api.tables.CreateTableRequest) !?antfly.metadata.topology_protocol.CreateReceipt {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try antfly.public_api.table_contract.encodeCreateTableRequest(alloc, req);
            defer alloc.free(body);
            defer self.invalidateCache();
            return self.withMetadataMutationApiClient(?antfly.metadata.topology_protocol.CreateReceipt, struct {
                fn call(
                    _: *RemoteMetadataSource,
                    client: *antfly.metadata_http_client.MetadataHttpClient,
                    base_uri: []const u8,
                    forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                    ctx: anytype,
                ) !?antfly.metadata.topology_protocol.CreateReceipt {
                    return client.forwardTableCreateWithReceipt(
                        base_uri,
                        ctx.table_name,
                        ctx.body,
                        forwarding,
                    );
                }
            }.call, .{ .table_name = table_name, .body = body });
        }

        fn remotePrivacyMutation(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8, if_match: ?[]const u8, scan: bool, request: antfly.public_api.operation.RequestContext) !@import("../api/privacy.zig").Response {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            defer self.invalidateCache();
            // Policy installation and scan admission both publish under
            // privacyAuthority. A command coordinator may lack that assignment.
            return self.withMetadataMutationApiClientControlled(@import("../api/privacy.zig").Response, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, _: antfly.public_api.raft_mutation_forwarding.Context, ctx: anytype) !@import("../api/privacy.zig").Response {
                    var result = try client.forwardPrivacyMutation(base_uri, ctx.table, ctx.body, ctx.if_match, ctx.scan, ctx.request);
                    defer result.deinit(client.alloc);
                    return result.cloneMutation(ctx.a);
                }
            }.call, .{ .a = a, .table = table, .body = body, .if_match = if_match, .scan = scan, .request = request }, request, .{ .routing = .assigned_worker, .invalidation = .caller_managed });
        }

        fn remoteReplaceTableDefinition(ptr: *anyopaque, expected: antfly.metadata.TableRecord, replacement: antfly.metadata.TableRecord) !void {
            var zig017_return_error: ?anyerror = null;
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const invalidates_catalog = !try antfly.metadata.table_manager.privacyProgressOnly(self.alloc, expected, replacement);
            const body = (std.json.Stringify.valueAlloc(self.alloc, .{
                .expected = expected,
                .definition = replacement,
            }, .{}) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer self.alloc.free(body);
            errdefer if (zig017_return_error) |err| if (invalidates_catalog and err == error.MetadataMutationOutcomeUnknown)
                self.invalidateCache();
            (self.withMetadataMutationApiClientControlled(void, struct {
                fn call(
                    source: *RemoteMetadataSource,
                    client: *antfly.metadata_http_client.MetadataHttpClient,
                    base_uri: []const u8,
                    forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                    ctx: anytype,
                ) !void {
                    try client.replaceTableDefinitionWithBudget(base_uri, ctx.table_name, ctx.body, .{
                        .deadline_ns = source.awakeNs() +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms,
                        .io = source.io,
                    });
                }
            }.call, .{ .table_name = replacement.name, .body = body }, null, .{ .retry = .conditional }) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            if (invalidates_catalog) self.invalidateCache();
        }

        fn remoteReplaceTableDefinitionStamped(ptr: *anyopaque, expected: antfly.metadata.TableRecord, replacement: antfly.metadata.TableRecord) !?antfly.metadata_api.CatalogMutationStamp {
            var zig017_return_error: ?anyerror = null;
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const invalidates_catalog = !try antfly.metadata.table_manager.privacyProgressOnly(self.alloc, expected, replacement);
            const body = (std.json.Stringify.valueAlloc(self.alloc, .{
                .expected = expected,
                .definition = replacement,
            }, .{}) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer self.alloc.free(body);
            errdefer if (zig017_return_error) |err| if (invalidates_catalog and err == error.MetadataMutationOutcomeUnknown)
                self.invalidateCache();
            const stamp = (self.withMetadataMutationApiClientControlled(?antfly.metadata_api.CatalogMutationStamp, struct {
                fn call(
                    source: *RemoteMetadataSource,
                    client: *antfly.metadata_http_client.MetadataHttpClient,
                    base_uri: []const u8,
                    forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                    ctx: anytype,
                ) !?antfly.metadata_api.CatalogMutationStamp {
                    return try client.tryReplaceTableDefinitionStampedWithBudget(base_uri, ctx.table_name, ctx.body, .{
                        .deadline_ns = source.awakeNs() +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms,
                        .io = source.io,
                    });
                }
            }.call, .{ .table_name = replacement.name, .body = body }, null, .{ .retry = .conditional }) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            if (invalidates_catalog) self.invalidateCache();
            return stamp;
        }

        fn remoteDropTable(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8) !void {
            var result = try remoteDropTableExact(ptr, std.heap.page_allocator, .{ .name = table_name });
            result.deinit(std.heap.page_allocator);
        }

        fn remoteDropTableExact(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            target: antfly.metadata.topology_protocol.DropTarget,
        ) !antfly.metadata.topology_protocol.DropResult {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const Context = struct {
                target: antfly.metadata.topology_protocol.DropTarget,
                result_alloc: std.mem.Allocator,
            };
            const result = try self.withMetadataMutationApiClient(
                antfly.metadata.topology_protocol.DropResult,
                struct {
                    fn call(
                        _: *RemoteMetadataSource,
                        client: *antfly.metadata_http_client.MetadataHttpClient,
                        base_uri: []const u8,
                        forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                        ctx: Context,
                    ) !antfly.metadata.topology_protocol.DropResult {
                        var remote = try client.forwardBoundTableDrop(
                            base_uri,
                            ctx.target,
                            forwarding,
                        );
                        defer remote.deinit(client.alloc);
                        return .{
                            .table_id = remote.table_id,
                            .expected_transition_generation = remote.expected_transition_generation,
                            .group_ids = try ctx.result_alloc.dupe(u64, remote.group_ids),
                        };
                    }
                }.call,
                Context{ .target = target, .result_alloc = alloc },
            );
            self.invalidateCache();
            return result;
        }

        /// Direct catalog routes do not forward. Give each candidate a private
        /// client bounded by the remaining budget and preserve the mutation
        /// driver's stricter failover rules even for replies with a JSON body.
        fn withDirectTableMutation(self: *RemoteMetadataSource, comptime T: type, comptime callFn: anytype, ctx: anytype) !T {
            const Adapter = struct {
                fn call(source: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, uri: []const u8, forwarding: antfly.public_api.raft_mutation_forwarding.Context, context: @TypeOf(ctx)) !T {
                    var scoped = client.*;
                    scoped.table_mutation_budget = .{
                        .deadline_ns = source.awakeNs() +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms,
                        .io = source.io,
                    };
                    return callFn(source, &scoped, uri, context);
                }
            };
            return self.withMetadataMutationApiClientControlled(T, Adapter.call, ctx, null, .{ .routing = .direct });
        }

        fn remoteRestoreTable(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            request: antfly.public_api.operation.RequestContext,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const antfly.public_api.backups.TableBackupManifest,
        ) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try request.ensureActive();
            const body = try std.json.Stringify.valueAlloc(alloc, .{
                .backup_id = manifest.backup_id,
                .artifact_backup_id = artifact_backup_id,
                .location = location_uri,
                .connection = connection,
                .manifest = manifest.*,
            }, .{});
            defer alloc.free(body);
            self.withMetadataMutationApiClientControlled(void, struct {
                fn call(
                    source: *RemoteMetadataSource,
                    client: *antfly.metadata_http_client.MetadataHttpClient,
                    base_uri: []const u8,
                    forwarding: antfly.public_api.raft_mutation_forwarding.Context,
                    ctx: anytype,
                ) !void {
                    // Discovery may have spent most of the original request.
                    // Recheck its owner before dispatch on the metadata clock.
                    const remaining_ns = @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms;
                    const deadline = try requestDeadlineOnClock(ctx.request, source.awakeNs(), remaining_ns);
                    const signal = antfly.raft.transport.http_common.RequestCancellation.fromToken(ctx.request.cancellation);
                    try client.restoreTableWithBudget(base_uri, ctx.table_name, ctx.body, .{
                        .deadline_ns = deadline,
                        .io = source.io,
                        .cancellation = &signal,
                    });
                }
            }.call, .{ .table_name = table_name, .body = body, .request = request }, request, .{ .routing = .direct }) catch |err| {
                // Normalize exhausted discovery and proven pre-admission
                // failures only. A lost acknowledgement must remain unknown.
                switch (err) {
                    error.NotLeader, error.RaftMutationRequestNotSent, error.Timeout, error.Cancelled => try request.ensureActive(),
                    else => {},
                }
                return err;
            };
            self.invalidateCache();
        }

        fn remoteUpdateSchema(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try withDirectTableMutation(self, void, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !void {
                    try client.updateSchema(base_uri, ctx.table_name, ctx.schema_json);
                }
            }.call, .{ .table_name = table_name, .schema_json = schema_json });
            self.invalidateCache();
        }

        fn remoteMutateSchema(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            mode: antfly.public_api.tables.SchemaMutationMode,
            body: []const u8,
            expected_version: ?u32,
        ) !antfly.public_api.tables.SchemaMutationResult {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const Context = struct {
                alloc: std.mem.Allocator,
                table_name: []const u8,
                mode: antfly.public_api.tables.SchemaMutationMode,
                body: []const u8,
                expected_version: ?u32,
            };
            const result = try withDirectTableMutation(
                self,
                antfly.public_api.tables.SchemaMutationResult,
                struct {
                    fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: Context) !antfly.public_api.tables.SchemaMutationResult {
                        var remote = try client.mutateSchema(base_uri, ctx.table_name, ctx.mode, ctx.body, ctx.expected_version);
                        defer remote.deinit(client.alloc);
                        return .{
                            .version = remote.version,
                            .schema_json = ctx.alloc.dupe(u8, remote.schema_json) catch return error.MetadataMutationOutcomeUnknown,
                        };
                    }
                }.call,
                Context{
                    .alloc = alloc,
                    .table_name = table_name,
                    .mode = mode,
                    .body = body,
                    .expected_version = expected_version,
                },
            );
            self.invalidateCache();
            return result;
        }

        fn remoteCreateIndex(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try self.withMetadataMutationApiClient(void, struct {
                fn call(source: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, forwarding: antfly.public_api.raft_mutation_forwarding.Context, ctx: anytype) !void {
                    try client.createIndexWithBudget(base_uri, ctx.table_name, ctx.index_name, ctx.index_json, .{
                        .deadline_ns = source.awakeNs() +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms,
                        .io = source.io,
                    });
                }
            }.call, .{ .table_name = table_name, .index_name = index_name, .index_json = index_json });
            self.invalidateCache();
        }

        fn remoteDropIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
            _ = try remoteDropIndexStamped(ptr, alloc, table_name, index_name);
        }

        fn remoteDropIndexStamped(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !?antfly.metadata_api.CatalogMutationStamp {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            defer self.invalidateCache();
            return self.withMetadataMutationApiClient(?antfly.metadata_api.CatalogMutationStamp, struct {
                fn call(source: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, forwarding: antfly.public_api.raft_mutation_forwarding.Context, ctx: anytype) !?antfly.metadata_api.CatalogMutationStamp {
                    return client.dropIndexStampedWithBudget(base_uri, ctx.table_name, ctx.index_name, .{
                        .deadline_ns = source.awakeNs() +| @as(u64, forwarding.remaining_ms) * std.time.ns_per_ms,
                        .io = source.io,
                    });
                }
            }.call, .{ .table_name = table_name, .index_name = index_name });
        }

        fn remotePutArtifactEnrichment(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8, enrichment_json: []const u8) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try withDirectTableMutation(self, void, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !void {
                    try client.putArtifactEnrichment(base_uri, ctx.table_name, ctx.artifact_name, ctx.enrichment_json);
                }
            }.call, .{ .table_name = table_name, .artifact_name = artifact_name, .enrichment_json = enrichment_json });
            self.invalidateCache();
        }

        fn remoteDeleteArtifactEnrichment(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            try withDirectTableMutation(self, void, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !void {
                    try client.deleteArtifactEnrichment(base_uri, ctx.table_name, ctx.artifact_name);
                }
            }.call, .{ .table_name = table_name, .artifact_name = artifact_name });
            self.invalidateCache();
        }

        fn remoteInstallExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
            req: antfly.extensions.InstallExtensionRequest,
        ) !antfly.extensions.InstalledExtension {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try stringifyJsonAlloc(alloc, req);
            defer alloc.free(body);
            const installed = try withDirectTableMutation(self, antfly.extensions.InstalledExtension, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !antfly.extensions.InstalledExtension {
                    var parsed = try client.installExtension(base_uri, ctx.extension_name, ctx.body);
                    defer parsed.deinit();
                    return try antfly.extensions.cloneInstalledExtensionAlloc(ctx.alloc, parsed.value);
                }
            }.call, .{ .alloc = alloc, .extension_name = extension_name, .body = body });
            if (!req.dry_run) self.invalidateCache();
            return installed;
        }

        fn remoteUpdateExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
            req: antfly.extensions.UpdateExtensionRequest,
        ) !antfly.extensions.InstalledExtension {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try stringifyJsonAlloc(alloc, req);
            defer alloc.free(body);
            const installed = try withDirectTableMutation(self, antfly.extensions.InstalledExtension, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !antfly.extensions.InstalledExtension {
                    var parsed = try client.updateExtension(base_uri, ctx.extension_name, ctx.body);
                    defer parsed.deinit();
                    return try antfly.extensions.cloneInstalledExtensionAlloc(ctx.alloc, parsed.value);
                }
            }.call, .{ .alloc = alloc, .extension_name = extension_name, .body = body });
            if (!req.dry_run) self.invalidateCache();
            return installed;
        }

        fn remoteDropExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
            req: antfly.extensions.DropExtensionRequest,
        ) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try stringifyJsonAlloc(alloc, req);
            defer alloc.free(body);
            try withDirectTableMutation(self, void, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !void {
                    try client.dropExtension(base_uri, ctx.extension_name, ctx.body);
                }
            }.call, .{ .extension_name = extension_name, .body = body });
            if (!req.dry_run) self.invalidateCache();
        }

        fn remoteEnableExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
        ) !antfly.extensions.InstalledExtension {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const installed = try withDirectTableMutation(self, antfly.extensions.InstalledExtension, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !antfly.extensions.InstalledExtension {
                    var parsed = try client.enableExtension(base_uri, ctx.extension_name);
                    defer parsed.deinit();
                    return try antfly.extensions.cloneInstalledExtensionAlloc(ctx.alloc, parsed.value);
                }
            }.call, .{ .alloc = alloc, .extension_name = extension_name });
            self.invalidateCache();
            return installed;
        }

        fn remoteDisableExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
        ) !antfly.extensions.InstalledExtension {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const installed = try withDirectTableMutation(self, antfly.extensions.InstalledExtension, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !antfly.extensions.InstalledExtension {
                    var parsed = try client.disableExtension(base_uri, ctx.extension_name);
                    defer parsed.deinit();
                    return try antfly.extensions.cloneInstalledExtensionAlloc(ctx.alloc, parsed.value);
                }
            }.call, .{ .alloc = alloc, .extension_name = extension_name });
            self.invalidateCache();
            return installed;
        }

        fn remoteConfigureExtension(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            extension_name: []const u8,
            req: antfly.extensions.ConfigureExtensionRequest,
        ) !antfly.extensions.InstalledExtension {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try stringifyJsonAlloc(alloc, req);
            defer alloc.free(body);
            const installed = try withDirectTableMutation(self, antfly.extensions.InstalledExtension, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: anytype) !antfly.extensions.InstalledExtension {
                    var parsed = try client.configureExtension(base_uri, ctx.extension_name, ctx.body);
                    defer parsed.deinit();
                    return try antfly.extensions.cloneInstalledExtensionAlloc(ctx.alloc, parsed.value);
                }
            }.call, .{ .alloc = alloc, .extension_name = extension_name, .body = body });
            self.invalidateCache();
            return installed;
        }

        fn remoteRestoreExtensions(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            installed: []const antfly.extensions.InstalledExtension,
            members: []const antfly.extensions.ExtensionMember,
            dependencies: []const antfly.extensions.ExtensionDependency,
        ) !void {
            const self: *RemoteMetadataSource = @ptrCast(@alignCast(ptr));
            const body = try stringifyJsonAlloc(alloc, .{
                .installed_extensions = installed,
                .extension_members = members,
                .extension_dependencies = dependencies,
            });
            defer alloc.free(body);
            try withDirectTableMutation(self, void, struct {
                fn call(_: *RemoteMetadataSource, client: *antfly.metadata_http_client.MetadataHttpClient, base_uri: []const u8, ctx: []const u8) !void {
                    try client.restoreExtensions(base_uri, ctx);
                }
            }.call, body);
            self.invalidateCache();
        }

        /// An older catalog depends on a data-side trigger. Never treat the
        /// gateway observation itself as authority for a reset.
        pub const PressureHints = struct {
            after: ?@import("../metadata/changefeed_control.zig").Id = null,
            due_ms: u64 = 0,

            pub fn step(
                self: *@This(),
                remote: *RemoteMetadataSource,
                status: antfly.public_api.http_server.StatusSource,
                roots: anytype,
                local: anytype,
                alloc: std.mem.Allocator,
                now: u64,
                request: antfly.public_api.operation.RequestContext,
            ) !void {
                if (status.supports(.changefeed_pressure)) {
                    self.* = .{};
                    return;
                }
                const leadership = local orelse return;
                const metadata = status.changefeeds orelse return;
                const feeds = @import("../api/changefeed_public.zig");
                const monotonic_ms = platform_time.monotonicNs() / std.time.ns_per_ms;
                if (monotonic_ms < self.due_ms) return;
                self.due_ms = monotonic_ms +| 5_000;
                const pressure_page = remote.scanChangefeedMaintenance(alloc, .{
                    .now = now,
                    .after = self.after,
                    .pressure = true,
                }, request) catch |err| switch (err) {
                    error.InvalidChangefeed, error.UnexpectedHttpStatus, error.DeadlineExceeded => return,
                    else => return err,
                };
                for (pressure_page.items()) |id| {
                    try request.ensureActive();
                    feeds.probeNativeFeedPressure(metadata, roots, leadership, alloc, id, request) catch |err| switch (err) {
                        error.ChangefeedConflict,
                        error.ChangefeedResynchronizationRequired,
                        error.InvalidHistoryAdmission,
                        error.GroupLeaderUnavailable,
                        error.ReadUnavailable,
                        error.StorageReadTemporarilyUnavailable,
                        => {},
                        else => return err,
                    };
                    self.after = id;
                }
                self.after = pressure_page.next;
                if (pressure_page.next != null) self.due_ms = monotonic_ms +| 1_000;
            }
        };

        const CatalogObservation = struct {
            source: *RemoteMetadataSource,
            context: antfly.public_api.operation.RequestContext,

            pub fn nowNs(self: @This()) u64 {
                return self.source.awakeNs();
            }

            pub fn observe(self: @This(), name: []const u8, demand: convergence.Demand, first: bool, deadline: u64) !bool {
                try self.context.ensureActive();
                var context = self.context;
                context.deadline_ns = deadline;
                context.deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&self.source.io);
                if (demand == .committed_schema) {
                    const a = self.source.alloc;
                    const table = (try readCatalogTable(self.source, a, name, context)) orelse return false;
                    defer antfly.metadata.table_manager.freeTable(a, table);
                    return demand.committed_schema.matches(a, table);
                }
                var snapshot = try fetchLifecycleSnapshot(self.source, first, deadline, context);
                defer freeAdminSnapshotOwned(self.source.alloc, &snapshot);
                return demand.matches(self.source.alloc, &snapshot, name, .routed);
            }

            pub fn advance(self: @This(), _: []const u8, delay: u64, _: bool) !void {
                try self.context.ensureActive();
                try self.source.io.sleep(.fromNanoseconds(delay), .awake);
            }
        };

        fn remoteWaitCatalog(ptr: *anyopaque, request: convergence.Request) !void {
            const driver = CatalogObservation{ .source = @ptrCast(@alignCast(ptr)), .context = request.context };
            const budget: convergence.Budget = .{};
            const deadline = try requestDeadlineOnClock(request.context, driver.nowNs(), budget.timeout_ns);
            return convergence.wait(driver, request.name, request.demand, .{ .deadline_ns = deadline });
        }

        /// Lifecycle barriers guard name reuse and generation publication. An
        /// ordinary cached/follower snapshot may legitimately lag and therefore
        /// cannot prove absence or that a matching definition is the new
        /// incarnation. Prefer the metadata service's linearizable snapshot,
        /// which also installs the fenced result in the process cache. The
        /// fallback is only for servers that do not expose that capability.
        fn fetchLifecycleSnapshot(self: *RemoteMetadataSource, first: bool, deadline: u64, input: antfly.public_api.operation.RequestContext) !antfly.metadata_api.AdminSnapshot {
            if (first) {
                if (@import("builtin").is_test)
                    _ = self.test_faults.lifecycle_linearizable_snapshot_calls.fetchAdd(1, .release);
                if (try remoteLinearizableSnapshot(self, input)) |snapshot| return snapshot;
            }
            return self.fetchSnapshotWithBudget(.{
                .deadline_ns = @min(deadline, self.awakeNs() +| remote_metadata_snapshot_timeout_ns),
                .io = self.io,
            });
        }
    };
}
