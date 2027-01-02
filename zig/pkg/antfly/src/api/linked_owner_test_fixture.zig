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

//! Consumer integration wiring. Only test roots import this fixture; the
//! production provider has no dependency on its source or test allocator.
const std = @import("std");
const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const owner_source = @import("kernel_owner_source.zig");
const client = @import("../storage/kernel_owner_client.zig");
const services = @import("../storage/kernel_runtime_services.zig");
const test_allocator = std.testing.allocator;
const read_gate = @import("../raft/read_gate.zig");

/// The fixture is the cluster administrator for this disposable deployment.
/// Registration only advertises a key; it must not silently approve a root.
/// Use the real signed enrollment and Raft apply path before campaigns need it.
pub fn enrollOwnedTestRoot(
    alloc: std.mem.Allocator,
    io: std.Io,
    metadata: *@import("../metadata/runtime.zig").Server,
    data: *@import("../data/runtime.zig").DataServer,
    root_dir: []const u8,
) !void {
    const local = @import("antfly_local_sources");
    const enrollment = @import("../metadata/store_root_enrollment.zig");
    const keys = local.storage_db_root_signing_identity;
    var root = try keys.load(alloc, io, root_dir);
    defer std.crypto.secureZero(u8, &root.seed);
    const registration = data.store_registration orelse return error.StoreRegistrationUnavailable;
    const identity: enrollment.Identity = .{
        .metadata_incarnation = try metadata.server.svc.metadataIncarnation() orelse return error.MetadataIncarnationUnavailable,
        .node_id = registration.node_id,
        .store_id = registration.store_id,
        .root_incarnation = root.root_incarnation,
        .public_key = root.public_key,
    };

    const enrollment_http = @import("store_root_enrollment_http.zig");
    var pq = try keys.preparePqIdentity(alloc, io, root_dir);
    defer std.crypto.secureZero(u8, &pq.seed);
    const encoded = try enrollment_http.encodePqEnrollmentAlloc(alloc, identity, root, pq);
    defer alloc.free(encoded);
    const envelope = try std.json.parseFromSlice(enrollment_http.Request, alloc, encoded, .{});
    defer envelope.deinit();
    const approval = try envelope.value.toDomain();
    const source = @import("status_source.zig").StatusSource.fromMetadataHttpService(metadata.server.svc);
    const platform = @import("antfly_platform");
    const context: local.api_operation.RequestContext = .{ .setting_admin = true, .deadline_ns = platform.time.monotonicNs() +| 15 * std.time.ns_per_s };
    const response = source.systemCatalog(alloc, context, .{ .store_root_enroll = approval }) catch |err| switch (err) {
        error.MetadataMutationOutcomeUnknown => null,
        else => return err,
    };
    if (response) |bytes| alloc.free(bytes);
    // Unknown admission is observed, not replayed or assumed successful.
    const observed = try source.systemCatalog(alloc, context, .{ .store_root_enrollment_status = approval.identity });
    defer alloc.free(observed);
    var confirmed = try std.json.parseFromSlice(enrollment.Identity, alloc, observed, .{});
    defer confirmed.deinit();
    try std.testing.expectEqualDeep(approval.identity, confirmed.value);
}

pub const Bound = struct {
    context: client.Context,
    source: *table_writes.ProvisionedTableWriteSource,
    owner: *owner_source.ProvisionedKernelOwnerSource,

    pub fn init(source: *table_writes.ProvisionedTableWriteSource) !Bound {
        const alloc = std.testing.allocator;
        var context = client.Context{};
        var allocator_bridge = services.memory.Allocator.fromStd(&test_allocator);
        var io_bridge: ?services.executor.Borrow = null;
        if (source.backend_runtime) |runtime| {
            if (runtime.usesBorrowedIo()) {
                const io = runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
                io_bridge = .init(&io);
            }
        }
        try context.ensureWithRuntime(.{
            .allocator = &allocator_bridge,
            .io = if (io_bridge) |*borrow| borrow else null,
        });
        errdefer context.deinit();
        const owner = try alloc.create(owner_source.ProvisionedKernelOwnerSource);
        owner.* = .init(alloc, source.replica_root_dir, source.catalog, read_gate.alreadyReadSafeBarrier());
        _ = owner.withStorageContextHandle(context.handle.?);
        _ = owner.withGroupVisibleRootGeneration(source.group_visible_root_generation);
        _ = owner.withTransactionRecoverySource(source.transactionRecoverySource());
        if (source.runtime_status_cache) |cache| _ = owner.withRuntimeStatusCache(cache);
        _ = source.withLocalWriteSource(owner.writeSource());
        _ = source.withStorageSnapshotSource(owner.snapshotSource());
        _ = source.withStorageMaintenanceSource(owner.maintenanceSource());
        return .{ .context = context, .source = source, .owner = owner };
    }

    pub fn deinit(self: *Bound) void {
        // Source workers retain callbacks into the owner. Drain them before
        // releasing the real compiled provider and its handles.
        self.source.deinit();
        self.deinitOwner();
    }

    pub fn deinitOwner(self: *Bound) void {
        self.owner.deinit();
        std.testing.allocator.destroy(self.owner);
        self.context.deinit();
        self.* = undefined;
    }
};
