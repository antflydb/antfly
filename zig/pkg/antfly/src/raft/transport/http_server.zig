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
const raft_engine = @import("raft_engine");
const common_http = @import("../../common/http/mod.zig");
const data_raft_protocol = @import("../../common/data_raft_protocol.zig");
const common = @import("http_common.zig");
const http_snapshot = @import("http_snapshot.zig");
const routes = @import("routes.zig");
const snapshot_transfer = @import("snapshot_transfer.zig");
const managed_peer = @import("managed_snapshot_peer.zig");
const managed_cohort = @import("managed_cohort.zig");
const cohort_snapshot = @import("../../data/storage/managed_apply_snapshot.zig");
const local = @import("antfly_local_sources");

pub const HttpServerConfig = struct {
    raft_directory_transfer: bool = false,
    managed_cohort_router: ?*managed_cohort.Router = null,
    managed_peer_authority: ?managed_peer.Authority = null,
    max_managed_checkpoint_bytes: usize = http_snapshot.default_max_snapshot_bytes,
    max_request_bytes: usize = common_http.default_max_request_bytes,
};

pub const BatchHandler = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        handle_peer_batch: *const fn (ptr: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) anyerror!void,
    };

    pub fn handlePeerBatch(self: BatchHandler, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
        return try self.vtable.handle_peer_batch(self.ptr, batch);
    }
};

pub const SnapshotStore = struct {
    /// Selected by the producer or verified peer admission. Never infer
    /// required protection from bytes supplied by a chunk writer.
    pub const Payload = enum {
        ordinary,
        protected_native,
        signed_cohort,

        /// The cohort namespace is reserved. Protected live transfers may
        /// also use caller-provided IDs, so the policy travels with the file.
        pub fn fromArtifact(id: []const u8, protected: bool) !Payload {
            if (!protected) {
                if (managed_peer.reservesArtifactId(id)) return error.ManagedSnapshotPeerRejected;
                return .ordinary;
            }
            return if (managed_peer.isCohortArtifact(id)) .signed_cohort else .protected_native;
        }

        pub fn prefixBytes(self: Payload) usize {
            return switch (self) {
                .ordinary => 0,
                .protected_native => local.storage_encrypted_backup.cipher_prefix_bytes,
                .signed_cohort => cohort_snapshot.transfer_magic.len,
            };
        }

        pub fn accepts(self: Payload, bytes: []const u8) bool {
            if (cohort_snapshot.isCohortTransfer(bytes)) return self == .signed_cohort;
            return self != .signed_cohort and managed_peer.Image.matchesProtection(bytes, self == .protected_native);
        }
    };

    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        put_snapshot: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8, body: []const u8) anyerror!void,
        get_snapshot: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) anyerror![]u8,
        release_snapshot: ?*const fn (ptr: *anyopaque, snapshot_id: []const u8) anyerror!void = null,
        begin_chunked_snapshot: ?*const fn (ptr: *anyopaque, manifest: snapshot_transfer.Manifest, snapshot_id: []const u8, payload: Payload) anyerror!void = null,
        put_snapshot_chunk: ?*const fn (ptr: *anyopaque, snapshot_id: []const u8, generation: snapshot_transfer.Generation, offset: u64, body: []const u8) anyerror!void = null,
        commit_chunked_snapshot: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            snapshot_id: []const u8,
            generation: snapshot_transfer.Generation,
            materialize: bool,
        ) anyerror!?raft_engine.core.types.Snapshot = null,
        get_snapshot_upload_manifest: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) anyerror!snapshot_transfer.Manifest = null,
        get_snapshot_manifest: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) anyerror!snapshot_transfer.Manifest = null,
        get_snapshot_chunk: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8, generation: snapshot_transfer.Generation, offset: u64, max_len: usize) anyerror![]u8 = null,
        abort_chunked_snapshot: ?*const fn (ptr: *anyopaque, snapshot_id: []const u8, generation: snapshot_transfer.Generation) anyerror!void = null,
        release_chunked_snapshot: ?*const fn (ptr: *anyopaque, snapshot_id: []const u8, generation: snapshot_transfer.Generation) anyerror!void = null,
        max_chunk_bytes: ?*const fn (ptr: *anyopaque) usize = null,
    };

    pub fn putSnapshot(self: SnapshotStore, alloc: std.mem.Allocator, snapshot_id: []const u8, body: []const u8) !void {
        return try self.vtable.put_snapshot(self.ptr, alloc, snapshot_id, body);
    }

    pub fn getSnapshot(self: SnapshotStore, alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        return try self.vtable.get_snapshot(self.ptr, alloc, snapshot_id);
    }

    pub fn supportsChunkedTransfer(self: SnapshotStore) bool {
        return self.vtable.begin_chunked_snapshot != null and self.vtable.put_snapshot_chunk != null and
            self.vtable.commit_chunked_snapshot != null and self.vtable.get_snapshot_manifest != null and
            self.vtable.get_snapshot_upload_manifest != null and self.vtable.get_snapshot_chunk != null and
            self.vtable.abort_chunked_snapshot != null and
            self.vtable.release_chunked_snapshot != null;
    }

    pub fn maxChunkBytes(self: SnapshotStore, server_max_request_bytes: usize) usize {
        const store_max = if (self.vtable.max_chunk_bytes) |get_max|
            get_max(self.ptr)
        else
            snapshot_transfer.max_chunk_bytes;
        return @min(
            snapshot_transfer.max_chunk_bytes,
            @min(server_max_request_bytes, store_max),
        );
    }

    /// Publish an already captured pair without assembling either image in
    /// memory. The store verifies the final digest before exposing the ID.
    /// The owner must recheck leadership before sending the returned offer.
    pub fn publishCohortCheckpoint(self: SnapshotStore, a: std.mem.Allocator, payload: cohort_snapshot.CohortPayload, leader_term: u64, voters: []const u64, max_bytes: usize, max_chunk_bytes: usize, context: local.api_operation.RequestContext) !managed_cohort.CheckpointOffer {
        if (!self.supportsChunkedTransfer()) return error.SnapshotTransferProtocolUpgradeRequired;
        const bytes = try payload.transferBytes();
        if (bytes > max_bytes) return error.SnapshotTooLarge;
        const cut = payload.files.manifest.cut;
        if (!local.common_group_ids.isDataGroupId(cut.group) or cut.term > leader_term or
            std.mem.indexOfScalar(u64, voters, cut.donor) == null) return error.InvalidSnapshotRetention;
        _ = try managed_peer.membershipDigest(voters, leader_term);
        const chunk_size = @min(self.maxChunkBytes(max_chunk_bytes), 64 * 1024);
        if (chunk_size < snapshot_transfer.min_chunk_bytes) return error.InvalidSnapshotChunkSize;

        const Sha256 = std.crypto.hash.sha2.Sha256;
        var hashing = std.Io.Writer.Hashing(Sha256).init(&.{});
        try payload.writeTransfer(&hashing.writer, context);
        try hashing.writer.flush();
        const members = try a.dupe(u64, voters);
        defer a.free(members);
        const published = try managed_peer.checkpointManifest(a, cut.group, cut.donor, .{
            .index = cut.index,
            .term = cut.term,
            .conf_state = .{ .voters = members },
        }, bytes, hashing.hasher.finalResult());
        const id = managed_peer.cohortArtifactId(published.id);
        try context.ensureActive();
        try self.vtable.begin_chunked_snapshot.?(self.ptr, published.manifest, &id, .signed_cohort);
        errdefer self.vtable.abort_chunked_snapshot.?(self.ptr, &id, published.id) catch {};
        // Bounded positional writes go directly into the store's unpublished
        // file. A second read also detects changes to either captured inode.
        var sink: CohortChunkWriter = .{
            .store = self,
            .id = &id,
            .generation = published.id,
            .chunk_size = chunk_size,
        };
        payload.writeTransfer(&sink.writer, context) catch |err| return sink.failure orelse err;
        if (sink.offset != bytes) return error.SnapshotArtifactSizeMismatch;
        try context.ensureActive();
        if (try self.vtable.commit_chunked_snapshot.?(self.ptr, a, &id, published.id, false)) |unexpected| {
            var owned = unexpected;
            owned.deinit(a);
        }
        return .{
            .leader_term = leader_term,
            .term = cut.term,
            .index = cut.index,
            .bytes = bytes,
            .generation = published.id,
            .manifest_sha256 = snapshot_transfer.digest(payload.sealed_manifest),
        };
    }
};

const CohortChunkWriter = struct {
    store: SnapshotStore,
    id: []const u8,
    generation: snapshot_transfer.Generation,
    chunk_size: usize,
    offset: u64 = 0,
    failure: ?anyerror = null,
    writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },

    fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *CohortChunkWriter = @alignCast(@fieldParentPtr("writer", writer));
        for (data[0 .. data.len - 1]) |part| try self.push(part);
        for (0..splat) |_| try self.push(data[data.len - 1]);
        return std.Io.Writer.countSplat(data, splat);
    }

    fn push(self: *CohortChunkWriter, bytes: []const u8) std.Io.Writer.Error!void {
        var left = bytes;
        while (left.len != 0) {
            const chunk = left[0..@min(left.len, self.chunk_size)];
            self.store.vtable.put_snapshot_chunk.?(self.store.ptr, self.id, self.generation, self.offset, chunk) catch |err| {
                self.failure = err;
                return error.WriteFailed;
            };
            self.offset += chunk.len;
            left = left[chunk.len..];
        }
    }
};

pub const SnapshotUpload = struct {
    group_id: u64,
    from: u64,
    to: u64,
    term: u64,
    snapshot: raft_engine.core.types.Snapshot,
    admission_reserved: bool = false,
};

pub const SnapshotUploadAdmission = struct {
    group_id: u64,
    to: u64,
    data_len: u64,
};

pub const SnapshotUploadHandler = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Optional byte-weighted preflight. When present, cancel must also be
        /// present. The reservation transfers to handle_snapshot_upload,
        /// which owns releasing it whether handling succeeds or fails.
        admit_snapshot_upload: ?*const fn (ptr: *anyopaque, admission: SnapshotUploadAdmission) anyerror!void = null,
        cancel_snapshot_upload: ?*const fn (ptr: *anyopaque, admission: SnapshotUploadAdmission) void = null,
        /// Takes ownership of `upload.snapshot` whether it succeeds or fails.
        handle_snapshot_upload: *const fn (ptr: *anyopaque, upload: SnapshotUpload) anyerror!void,
    };

    pub fn handleSnapshotUpload(self: SnapshotUploadHandler, upload: SnapshotUpload) !void {
        return try self.vtable.handle_snapshot_upload(self.ptr, upload);
    }

    pub fn admitSnapshotUpload(self: SnapshotUploadHandler, admission: SnapshotUploadAdmission) !bool {
        const admit = self.vtable.admit_snapshot_upload orelse return false;
        if (self.vtable.cancel_snapshot_upload == null)
            return error.InvalidSnapshotAdmissionHandler;
        try admit(self.ptr, admission);
        return true;
    }

    pub fn cancelSnapshotUpload(self: SnapshotUploadHandler, admission: SnapshotUploadAdmission) void {
        if (self.vtable.cancel_snapshot_upload) |cancel| cancel(self.ptr, admission);
    }
};

pub const HttpServer = struct {
    const snapshot_protocol_header = "x-antfly-raft-snapshot-protocol";
    const snapshot_operation_header = "x-antfly-raft-snapshot-operation";
    const snapshot_offset_header = "x-antfly-raft-snapshot-offset";
    const snapshot_chunk_length_header = "x-antfly-raft-snapshot-chunk-length";
    const snapshot_generation_header = "x-antfly-raft-snapshot-generation";

    alloc: std.mem.Allocator,
    cfg: HttpServerConfig,
    codec: raft_engine.runtime.MessageCodec,
    batch_handler: BatchHandler,
    quepaxa_peer: ?common.RequestExecutor = null,
    snapshot_store: ?SnapshotStore = null,
    snapshot_upload_handler: ?SnapshotUploadHandler = null,
    managed_checkpoint_mutex: std.atomic.Mutex = .unlocked,

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: HttpServerConfig,
        codec: raft_engine.runtime.MessageCodec,
        batch_handler: BatchHandler,
        snapshot_store: ?SnapshotStore,
        snapshot_upload_handler: ?SnapshotUploadHandler,
    ) HttpServer {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .codec = codec,
            .batch_handler = batch_handler,
            .snapshot_store = snapshot_store,
            .snapshot_upload_handler = snapshot_upload_handler,
        };
    }

    pub fn start(self: *HttpServer) !void {
        _ = self;
    }

    pub fn executor(self: *HttpServer) common.RequestExecutor {
        return .{
            .ptr = self,
            .vtable = &.{
                .execute = execute,
            },
        };
    }

    /// Materialize a missing immutable pull artifact from a verified WAL inode.
    /// The existing v2 artifact store validates and atomically publishes chunks.
    fn prepareManagedRead(self: *HttpServer, authority: managed_peer.Authority, transfer: managed_peer.Transfer) !void {
        if (!self.managed_checkpoint_mutex.tryLock()) return error.ReadUnavailable;
        defer self.managed_checkpoint_mutex.unlock();
        const store = self.snapshot_store orelse return error.MissingSnapshotStore;
        if (!store.supportsChunkedTransfer() or authority.local_node_id != transfer.from) return error.ManagedSnapshotPeerRejected;
        const pinned_id = managed_peer.artifactId(transfer.generation);
        const cohort_id = managed_peer.cohortArtifactId(transfer.generation);
        const id: []const u8 = if (transfer.cohort == null) &pinned_id else &cohort_id;
        if (store.vtable.get_snapshot_manifest.?(store.ptr, self.alloc, id)) |stored| {
            var manifest = stored;
            defer manifest.deinit(self.alloc);
            const encoded = try snapshot_transfer.encode(self.alloc, manifest);
            defer self.alloc.free(encoded);
            if (manifest.group_id != transfer.group or manifest.from != 0 or manifest.to != transfer.from or !std.mem.eql(u8, &transfer.generation, &try snapshot_transfer.generationFromEncodedManifest(encoded))) return error.ManagedSnapshotPeerRejected;
            try authority.requireDonorCheckpoint(self.alloc, transfer, manifest.metadata);
            return;
        } else |err| if (err != error.FileNotFound) return err;

        // Cohort images are published as an immutable pair before they are
        // offered. Only a placement-pinned read can build from the common WAL.
        if (transfer.cohort != null) return error.ReadUnavailable;
        const open = authority.open_checkpoint orelse return error.ManagedSnapshotPeerRejected;
        var source = try open(authority.ptr, self.alloc, transfer);
        defer source.deinit(self.alloc);
        try authority.requireDonorCheckpoint(self.alloc, transfer, source.metadata);
        const chunk_size = @min(store.maxChunkBytes(self.cfg.max_request_bytes), 64 * 1024);
        if (chunk_size < snapshot_transfer.min_chunk_bytes) return error.InvalidSnapshotChunkSize;
        const buf = try self.alloc.alloc(u8, chunk_size);
        defer self.alloc.free(buf);

        const published = try managed_peer.describeCheckpoint(self.alloc, &source, transfer.group, transfer.from, self.cfg.max_managed_checkpoint_bytes, buf, .{});
        const manifest = published.manifest;
        const generation = published.id;
        const size = manifest.data_len;
        if (!std.mem.eql(u8, &transfer.generation, &generation)) return error.ManagedSnapshotPeerRejected;
        try store.vtable.begin_chunked_snapshot.?(store.ptr, manifest, id, .protected_native);
        errdefer store.vtable.abort_chunked_snapshot.?(store.ptr, id, generation) catch {};
        const reader = try source.reader(self.alloc, .{});
        defer reader.deinit();
        var offset: u64 = 0;
        while (offset < size) {
            const part = buf[0..@min(size - offset, buf.len)];
            reader.interface.readSliceAll(part) catch |err| return reader.failure orelse err;
            try store.vtable.put_snapshot_chunk.?(store.ptr, id, generation, offset, part);
            offset += part.len;
        }
        try reader.finish();
        try authority.requireDonorCheckpoint(self.alloc, transfer, source.metadata);
        if (try store.vtable.commit_chunked_snapshot.?(store.ptr, self.alloc, id, generation, false)) |unexpected| {
            var owned = unexpected;
            owned.deinit(self.alloc);
        }
    }

    /// Use one capability check for the local voter and its peer response.
    pub fn batchDecoder(self: *const HttpServer) u16 {
        return if (self.cfg.raft_directory_transfer and self.snapshot_store != null and self.snapshot_store.?.supportsChunkedTransfer() and self.snapshot_store.?.maxChunkBytes(self.cfg.max_request_bytes) > 0) data_raft_protocol.raft_portable_native_snapshot_protocol_version else data_raft_protocol.batch_protocol_version;
    }

    pub fn handle(self: *HttpServer, req: common.HttpRequest) !common.HttpResponse {
        if (std.mem.eql(u8, req.uri, managed_cohort.open_path) or std.mem.eql(u8, req.uri, managed_cohort.batch_path) or
            std.mem.eql(u8, req.uri, managed_cohort.checkpoint_path) or
            std.mem.eql(u8, req.uri, managed_cohort.checkpoint_activation_path) or
            std.mem.eql(u8, req.uri, managed_cohort.membership_barrier_path) or
            std.mem.eql(u8, req.uri, managed_cohort.rotation_readiness_path) or
            managed_cohort.rowActivationProtocol(req.uri) != null)
        {
            const router = self.cfg.managed_cohort_router orelse return self.textResponse(404, "managed cohort unavailable");
            if (req.body.len > self.cfg.max_request_bytes) return self.textResponse(413, "request too large");
            return router.handle(self.alloc, req);
        }
        if (req.method == .POST and std.mem.eql(u8, req.uri, managed_peer.path)) {
            const authority = managed_peer.Authority.withCredentials(self.cfg.managed_peer_authority) orelse return self.textResponse(404, "managed snapshot negotiation unavailable");
            if (req.body.len > managed_peer.limit) return self.textResponse(413, "request too large");
            const answer = authority.respond(self.alloc, req.body) catch |err| switch (err) {
                error.OutOfMemory, error.ReadUnavailable, error.MetadataUnavailable => return err,
                else => return self.textResponse(403, "managed snapshot negotiation rejected"),
            };
            errdefer self.alloc.free(answer.body);
            if (answer.read) |t| self.prepareManagedRead(authority, t) catch |err| switch (err) {
                error.OutOfMemory, error.ReadUnavailable, error.MetadataUnavailable => return err,
                else => return error.ManagedSnapshotPeerRejected,
            };
            return .{ .status = 200, .content_type = try self.alloc.dupe(u8, "application/octet-stream"), .body = answer.body };
        }
        if (std.mem.eql(u8, req.uri, routes.Routes.quepaxa_peer)) {
            const endpoint = self.quepaxa_peer orelse return .{ .status = 404 };
            if (req.body.len > self.cfg.max_request_bytes) return .{ .status = 413 };
            return endpoint.execute(self.alloc, req);
        }
        if (routes.Routes.matchSnapshotUploadV2(req.uri) != null or
            routes.Routes.matchSnapshotFetchV2(req.uri) != null)
        {
            const version = req.header(snapshot_protocol_header) orelse
                return error.MissingSnapshotTransferHeader;
            if (!std.mem.eql(u8, version, "2"))
                return error.UnsupportedSnapshotTransferProtocol;
            return (try self.handleChunkedSnapshot(req)) orelse
                return error.InvalidSnapshotTransferOperation;
        }
        // V1 routes never interpret a framed transfer operation. Keeping the
        // namespaces disjoint prevents a mismatched client from decoding a v2
        // manifest as a legacy snapshot body.
        if (req.header(snapshot_protocol_header) != null)
            return error.UnsupportedSnapshotTransferRoute;
        if (std.mem.eql(u8, req.uri, routes.Routes.health) and req.method == .GET) {
            return .{
                .status = 200,
                .content_type = try self.alloc.dupe(u8, "text/plain"),
                .body = try self.alloc.dupe(u8, "ok"),
            };
        }
        if (std.mem.eql(u8, req.uri, routes.Routes.capabilities) and req.method == .GET) {
            const content_type = try self.alloc.dupe(u8, "application/json");
            errdefer self.alloc.free(content_type);
            return .{
                .status = 200,
                .content_type = content_type,
                .body = try std.fmt.allocPrint(
                    self.alloc,
                    "{{\"data_raft_batch_protocol_version\":{d},\"statement_v1\":{},\"artifact_effect_protocol\":{d},\"snapshot_transfer_protocol_version\":{d},\"snapshot_transfer_route_version\":{d},\"snapshot_max_chunk_bytes\":{d}}}",
                    .{
                        self.batchDecoder(),
                        data_raft_protocol.statement_decoder_version,
                        data_raft_protocol.artifact_reader_protocol,
                        if (self.snapshot_store) |store|
                            if (store.supportsChunkedTransfer()) snapshot_transfer.protocol_version else 0
                        else
                            0,
                        if (self.snapshot_store) |store|
                            if (store.supportsChunkedTransfer()) snapshot_transfer.http_route_version else 0
                        else
                            0,
                        if (self.snapshot_store) |store|
                            if (store.supportsChunkedTransfer()) store.maxChunkBytes(self.cfg.max_request_bytes) else 0
                        else
                            0,
                    },
                ),
            };
        }
        if (std.mem.eql(u8, req.uri, routes.Routes.raft_batch) and req.method == .POST) {
            if (req.body.len > self.cfg.max_request_bytes) return error.RequestTooLarge;
            const decoded = try self.codec.decodeFrame(self.alloc, .{
                .bytes = @constCast(req.body),
                .media_type = req.content_type orelse "application/octet-stream",
            });
            defer self.codec.freeDecoded(self.alloc, decoded);
            switch (decoded) {
                .raft_peer_batch => |batch| {
                    for (batch.groups) |group| for (group.messages) |msg| {
                        if (msg.msg_type == .snapshot and (try self.managedGroup(group.group_id) or
                            (if (msg.snapshot) |image| !managed_peer.Image.matchesProtection(image.data, false) else false))) return error.ManagedSnapshotPeerRejected;
                    };
                    try self.batch_handler.handlePeerBatch(batch);
                },
                else => return error.UnsupportedFrame,
            }
            return .{
                .status = 202,
                .content_type = try self.alloc.dupe(u8, "text/plain"),
                .body = try self.alloc.dupe(u8, "accepted"),
            };
        }
        if (req.method == .POST) {
            if (routes.Routes.matchSnapshotUpload(req.uri)) |snapshot_id| {
                if (managed_peer.reservesArtifactId(snapshot_id)) return error.ManagedSnapshotPeerRejected;
                const header_state = snapshotUploadHeaderState(req);
                if (self.snapshot_upload_handler != null and
                    (header_state == .partial or (header_state == .absent and self.snapshot_store == null)))
                {
                    return error.InvalidSnapshotUploadHeaders;
                }

                if (self.snapshot_upload_handler) |handler| {
                    if (header_state == .complete) {
                        var live_upload = (try parseSnapshotUpload(self.alloc, req)) orelse unreachable;
                        errdefer live_upload.snapshot.deinit(self.alloc);
                        if (try self.managedGroup(live_upload.group_id) or !managed_peer.Image.matchesProtection(live_upload.snapshot.data, false)) return error.ManagedSnapshotPeerRejected;
                        const upload = live_upload;
                        live_upload.snapshot = .{};
                        try handler.handleSnapshotUpload(upload);
                    } else if (self.snapshot_store) |store| {
                        try store.putSnapshot(self.alloc, snapshot_id, req.body);
                    }
                } else if (self.snapshot_store) |store| {
                    try store.putSnapshot(self.alloc, snapshot_id, req.body);
                } else {
                    return error.MissingSnapshotStore;
                }
                return .{
                    .status = 201,
                    .content_type = try self.alloc.dupe(u8, "text/plain"),
                    .body = try self.alloc.dupe(u8, "stored"),
                };
            }
        }
        if (req.method == .GET) {
            if (routes.Routes.matchSnapshotFetch(req.uri)) |snapshot_id| {
                if (managed_peer.reservesArtifactId(snapshot_id)) return error.ManagedSnapshotPeerRejected;
                const store = self.snapshot_store orelse return error.MissingSnapshotStore;
                const body = store.getSnapshot(self.alloc, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(404, "snapshot artifact not found"),
                    else => return err,
                };
                errdefer self.alloc.free(body);
                return .{
                    .status = 200,
                    .content_type = try self.alloc.dupe(u8, "application/x-antflydb-raft-snapshot"),
                    .body = body,
                };
            }
        }
        if (req.method == .DELETE) {
            if (routes.Routes.matchSnapshotFetch(req.uri)) |snapshot_id| {
                if (managed_peer.reservesArtifactId(snapshot_id)) return error.ManagedSnapshotPeerRejected;
                const store = self.snapshot_store orelse return error.MissingSnapshotStore;
                // Legacy snapshot release was added after the v1 fetch
                // contract. Older or minimal stores intentionally rely on
                // TTL cleanup, so capability absence is a normal protocol
                // response rather than a handler failure (and must not emit
                // an error log for every compatible legacy transfer).
                const release = store.vtable.release_snapshot orelse
                    return try self.textResponse(501, "snapshot artifact release unsupported");
                release(store.ptr, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                };
                return try self.textResponse(204, "");
            }
        }
        return .{
            .status = 404,
            .content_type = try self.alloc.dupe(u8, "text/plain"),
            .body = try self.alloc.dupe(u8, "not found"),
        };
    }

    fn handleChunkedSnapshot(self: *HttpServer, req: common.HttpRequest) !?common.HttpResponse {
        const store = self.snapshot_store orelse return error.MissingSnapshotStore;
        // A v1 store may receive a v2 manifest probe during a rolling upgrade.
        // Fall through to its ordinary fetch response so the client can detect
        // the legacy content type without treating capability discovery as an
        // application failure.
        if (!store.supportsChunkedTransfer()) return null;
        const operation = req.header(snapshot_operation_header) orelse return error.InvalidSnapshotTransferOperation;

        if (routes.Routes.matchSnapshotUploadV2(req.uri)) |snapshot_id| {
            if (managed_peer.reservesArtifactId(snapshot_id)) return error.ManagedSnapshotPeerRejected;
            if (std.mem.eql(u8, operation, "begin") and req.method == .POST) {
                if (req.body.len > self.cfg.max_request_bytes) return error.RequestTooLarge;
                var manifest = try snapshot_transfer.decode(self.alloc, req.body);
                defer manifest.deinit(self.alloc);
                try validateManifestRequest(req, manifest);
                const generation = try parseRequiredGenerationHeader(req);
                const body_generation = try snapshot_transfer.generationFromEncodedManifest(req.body);
                if (!std.mem.eql(
                    u8,
                    &generation,
                    &body_generation,
                )) return error.SnapshotGenerationMismatch;
                const grant = req.header(managed_peer.grant_header);
                try self.requireManagedGrant(manifest, generation, grant);
                try store.vtable.begin_chunked_snapshot.?(store.ptr, manifest, snapshot_id, if (grant != null) .protected_native else .ordinary);
                return try self.textResponse(201, "snapshot upload initialized");
            }
            if (std.mem.eql(u8, operation, "chunk") and req.method == .PUT) {
                if (req.body.len > self.cfg.max_request_bytes) return error.RequestTooLarge;
                const offset = try parseRequiredU64Header(req, snapshot_offset_header);
                const generation = try parseRequiredGenerationHeader(req);
                var manifest = store.vtable.get_snapshot_upload_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(409, "snapshot upload not initialized"),
                    else => return err,
                };
                defer manifest.deinit(self.alloc);
                try validateManifestRequest(req, manifest);
                try store.vtable.put_snapshot_chunk.?(store.ptr, snapshot_id, generation, offset, req.body);
                return try self.textResponse(202, "snapshot chunk accepted");
            }
            if (std.mem.eql(u8, operation, "commit") and req.method == .POST) {
                const generation = try parseRequiredGenerationHeader(req);
                var manifest = store.vtable.get_snapshot_upload_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(409, "snapshot upload not initialized"),
                    else => return err,
                };
                defer manifest.deinit(self.alloc);
                try validateManifestRequest(req, manifest);
                // Artifact publication and live Raft delivery share the v2
                // upload machinery but have different commit semantics. An
                // artifact must remain committed for a later bootstrap fetch;
                // only a live delivery is materialized into the local host.
                const handler = self.commitHandlerForManifest(manifest);
                const managed_grant = req.header(managed_peer.grant_header);
                try self.requireManagedGrant(manifest, generation, managed_grant);
                const admission: SnapshotUploadAdmission = .{
                    .group_id = manifest.group_id,
                    .to = manifest.to,
                    .data_len = manifest.data_len,
                };
                var admitted = if (handler) |live_handler|
                    try live_handler.admitSnapshotUpload(admission)
                else
                    false;
                errdefer if (admitted) handler.?.cancelSnapshotUpload(admission);
                var snapshot = try store.vtable.commit_chunked_snapshot.?(
                    store.ptr,
                    self.alloc,
                    snapshot_id,
                    generation,
                    handler != null,
                );
                errdefer if (snapshot) |*owned| owned.deinit(self.alloc);
                if (handler) |live_handler| {
                    const materialized = snapshot orelse return error.SnapshotMaterializationMissing;
                    if (!managed_peer.Image.matchesProtection(materialized.data, managed_grant != null)) {
                        try store.vtable.release_chunked_snapshot.?(store.ptr, snapshot_id, generation);
                        return error.ManagedSnapshotPeerRejected;
                    }
                    const upload: SnapshotUpload = .{
                        .group_id = manifest.group_id,
                        .from = manifest.from,
                        .to = manifest.to,
                        .term = manifest.request_term,
                        .snapshot = snapshot orelse return error.SnapshotMaterializationMissing,
                        .admission_reserved = admitted,
                    };
                    snapshot = null;
                    admitted = false;
                    try live_handler.handleSnapshotUpload(upload);
                    store.vtable.release_chunked_snapshot.?(store.ptr, snapshot_id, generation) catch |err| {
                        std.log.warn("committed live snapshot cleanup deferred snapshot_id={s} err={s}", .{
                            snapshot_id,
                            @errorName(err),
                        });
                    };
                } else if (snapshot) |*unexpected| {
                    // Defensive ownership handling for custom stores that
                    // materialize despite the explicit artifact-only request.
                    unexpected.deinit(self.alloc);
                    snapshot = null;
                }
                return try self.textResponse(201, "snapshot committed");
            }
            if (std.mem.eql(u8, operation, "abort") and req.method == .DELETE) {
                const generation = try parseRequiredGenerationHeader(req);
                var manifest = store.vtable.get_snapshot_upload_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(204, ""),
                    else => return err,
                };
                defer manifest.deinit(self.alloc);
                try validateManifestRequest(req, manifest);
                if (store.vtable.abort_chunked_snapshot) |abort| try abort(store.ptr, snapshot_id, generation);
                return try self.textResponse(204, "");
            }
            return error.InvalidSnapshotTransferOperation;
        }

        if (routes.Routes.matchSnapshotFetchV2(req.uri)) |snapshot_id| {
            const approved = try self.authorizeManagedRead(snapshot_id, req.header(managed_peer.read_grant_header));
            if (std.mem.eql(u8, operation, "manifest") and req.method == .GET) {
                var manifest = store.vtable.get_snapshot_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(404, "snapshot artifact not found"),
                    else => return err,
                };
                defer manifest.deinit(self.alloc);
                const body = try snapshot_transfer.encode(self.alloc, manifest);
                errdefer self.alloc.free(body);
                const generation = try snapshot_transfer.generationFromEncodedManifest(body);
                try self.requireManagedRead(manifest, generation, approved);
                const encoded_generation = snapshot_transfer.encodeGeneration(generation);
                const headers = try self.alloc.alloc(common.Header, 1);
                errdefer self.alloc.free(headers);
                headers[0] = .{
                    .name = try self.alloc.dupe(u8, snapshot_generation_header),
                    .value = undefined,
                };
                errdefer self.alloc.free(headers[0].name);
                headers[0].value = try self.alloc.dupe(u8, &encoded_generation);
                errdefer self.alloc.free(headers[0].value);
                return .{
                    .status = 200,
                    .content_type = try self.alloc.dupe(u8, "application/x-antflydb-raft-snapshot-manifest-v2"),
                    .headers = headers,
                    .body = body,
                };
            }
            if (std.mem.eql(u8, operation, "chunk") and req.method == .GET) {
                const offset = try parseRequiredU64Header(req, snapshot_offset_header);
                const requested_len = try parseRequiredU64Header(req, snapshot_chunk_length_header);
                const generation = try parseRequiredGenerationHeader(req);
                const max_len = std.math.cast(usize, requested_len) orelse return error.InvalidSnapshotChunkLength;
                if (max_len == 0 or max_len > snapshot_transfer.max_chunk_bytes)
                    return error.InvalidSnapshotChunkLength;
                if (self.cfg.managed_peer_authority != null or managed_peer.reservesArtifactId(snapshot_id)) {
                    var manifest = store.vtable.get_snapshot_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                        error.FileNotFound => return try self.textResponse(404, "snapshot artifact not found"),
                        else => return err,
                    };
                    defer manifest.deinit(self.alloc);
                    try self.requireManagedRead(manifest, generation, approved);
                }
                const body = store.vtable.get_snapshot_chunk.?(store.ptr, self.alloc, snapshot_id, generation, offset, max_len) catch |err| switch (err) {
                    error.FileNotFound => return try self.textResponse(404, "snapshot artifact not found"),
                    else => return err,
                };
                errdefer self.alloc.free(body);
                return .{
                    .status = 200,
                    .content_type = try self.alloc.dupe(u8, "application/x-antflydb-raft-snapshot-chunk-v2"),
                    .body = body,
                };
            }
            if (std.mem.eql(u8, operation, "release") and req.method == .DELETE) {
                const generation = try parseRequiredGenerationHeader(req);
                if (self.cfg.managed_peer_authority != null or managed_peer.reservesArtifactId(snapshot_id)) {
                    var manifest = store.vtable.get_snapshot_manifest.?(store.ptr, self.alloc, snapshot_id) catch |err| switch (err) {
                        error.FileNotFound => return try self.textResponse(204, ""),
                        else => return err,
                    };
                    defer manifest.deinit(self.alloc);
                    try self.requireManagedRead(manifest, generation, approved);
                    if (managed_peer.reservesArtifactId(snapshot_id)) return try self.textResponse(204, "");
                }
                store.vtable.release_chunked_snapshot.?(store.ptr, snapshot_id, generation) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                };
                return try self.textResponse(204, "");
            }
            return error.InvalidSnapshotTransferOperation;
        }
        return null;
    }

    fn textResponse(self: *HttpServer, status: u16, body: []const u8) !common.HttpResponse {
        const content_type = try self.alloc.dupe(u8, "text/plain");
        errdefer self.alloc.free(content_type);
        return .{
            .status = status,
            .content_type = content_type,
            .body = try self.alloc.dupe(u8, body),
        };
    }

    fn managedGroup(self: *HttpServer, group: u64) !bool {
        const authority = self.cfg.managed_peer_authority orelse return false;
        return authority.requires_protection(authority.ptr, group);
    }

    // Authenticate before any artifact lookup, including the lease renewal
    // performed by get_snapshot_manifest.
    fn authorizeManagedRead(self: *HttpServer, snapshot_id: []const u8, grant: ?[]const u8) !?managed_peer.Transfer {
        if (!managed_peer.reservesArtifactId(snapshot_id)) {
            if (grant != null) return error.ManagedSnapshotPeerRejected;
            return null;
        }
        const proof = grant orelse return error.ManagedSnapshotPeerRejected;
        const authority = self.cfg.managed_peer_authority orelse return error.ManagedSnapshotPeerRejected;
        const cohort = managed_peer.isCohortArtifact(snapshot_id);
        const generation = if (cohort) try managed_peer.cohortArtifactGeneration(snapshot_id) else try managed_peer.artifactGeneration(snapshot_id);
        const transfer = try managed_peer.ReadGrant.transferFromHeader(proof, authority.local_node_id, generation);
        if (cohort != (transfer.cohort != null)) return error.ManagedSnapshotPeerRejected;
        authority.admit(self.alloc, transfer, proof[managed_peer.ReadGrant.proofOffset(transfer)..]) catch |err| switch (err) {
            error.OutOfMemory, error.ReadUnavailable, error.MetadataUnavailable => return err,
            else => return error.ManagedSnapshotPeerRejected,
        };
        return transfer;
    }

    fn requireManagedRead(self: *HttpServer, manifest: snapshot_transfer.Manifest, generation: snapshot_transfer.Generation, approved: ?managed_peer.Transfer) !void {
        if (approved) |t| {
            if (manifest.group_id != t.group or manifest.from != 0 or manifest.to != t.from or !std.mem.eql(u8, &t.generation, &generation)) return error.ManagedSnapshotPeerRejected;
        } else if (try self.managedGroup(manifest.group_id)) return error.ManagedSnapshotPeerRejected;
    }

    fn requireManagedGrant(self: *HttpServer, manifest: snapshot_transfer.Manifest, id: snapshot_transfer.Generation, grant: ?[]const u8) !void {
        if (try self.managedGroup(manifest.group_id) != (grant != null)) return error.ManagedSnapshotPeerRejected;
        if (grant) |signature| {
            if (self.commitHandlerForManifest(manifest) == null) return error.ManagedSnapshotPeerRejected;
            const authority = self.cfg.managed_peer_authority orelse return error.ManagedSnapshotPeerRejected;
            authority.verifyGrantAndCheckpoint(self.alloc, .{ .group = manifest.group_id, .from = manifest.from, .to = manifest.to, .generation = id }, signature, .recipient, .{ .metadata = manifest.metadata, .leader_term = manifest.request_term }) catch |err| switch (err) {
                error.OutOfMemory, error.ReadUnavailable, error.MetadataUnavailable => return err,
                else => return error.ManagedSnapshotPeerRejected,
            };
        }
    }

    fn commitHandlerForManifest(
        self: *const HttpServer,
        manifest: snapshot_transfer.Manifest,
    ) ?SnapshotUploadHandler {
        return switch (manifest.purpose()) {
            .bootstrap_artifact => null,
            .live_install => self.snapshot_upload_handler,
        };
    }

    fn parseRequiredU64Header(req: common.HttpRequest, name: []const u8) !u64 {
        const encoded = req.header(name) orelse return error.MissingSnapshotTransferHeader;
        return std.fmt.parseInt(u64, encoded, 10) catch return error.InvalidSnapshotTransferHeader;
    }

    fn parseRequiredGenerationHeader(req: common.HttpRequest) !snapshot_transfer.Generation {
        const encoded = req.header(snapshot_generation_header) orelse
            return error.MissingSnapshotTransferHeader;
        return snapshot_transfer.decodeGeneration(encoded);
    }

    fn validateManifestRequest(req: common.HttpRequest, manifest: snapshot_transfer.Manifest) !void {
        if (try parseRequiredU64Header(req, "x-antfly-raft-group-id") != manifest.group_id or
            try parseRequiredU64Header(req, "x-antfly-raft-from-node-id") != manifest.from or
            try parseRequiredU64Header(req, "x-antfly-raft-to-node-id") != manifest.to or
            try parseRequiredU64Header(req, "x-antfly-raft-term") != manifest.request_term)
        {
            return error.SnapshotTransferIdentityMismatch;
        }
    }

    fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
        const self: *HttpServer = @ptrCast(@alignCast(ptr));
        var response = self.handle(req) catch |err| switch (err) {
            error.SnapshotAdmissionBackpressure => try self.textResponse(503, "snapshot admission temporarily unavailable"),
            error.SnapshotArtifactTooLarge => try self.textResponse(413, "snapshot artifact exceeds configured capacity"),
            error.SnapshotArtifactPressure => try self.textResponse(429, "snapshot artifact capacity temporarily unavailable; retry later"),
            error.ManagedSnapshotPeerRejected => try self.textResponse(403, "managed snapshot authorization rejected"),
            error.ReadUnavailable, error.MetadataUnavailable => try self.textResponse(503, "snapshot authority temporarily unavailable"),
            error.SnapshotGenerationMismatch => try self.textResponse(409, "snapshot artifact generation changed"),
            error.RequestTooLarge, error.SnapshotTooLarge => try self.textResponse(413, "snapshot request too large"),
            else => return err,
        };
        if (response.owner_allocator == null) response.owner_allocator = self.alloc;
        return response;
    }
};

const SnapshotUploadHeaderState = enum {
    absent,
    partial,
    complete,
};

fn snapshotUploadHeaderState(req: common.HttpRequest) SnapshotUploadHeaderState {
    const group_present = req.header("x-antfly-raft-group-id") != null;
    const from_present = req.header("x-antfly-raft-from-node-id") != null;
    const to_present = req.header("x-antfly-raft-to-node-id") != null;
    const term_present = req.header("x-antfly-raft-term") != null;
    var present_count: usize = 0;
    if (group_present) present_count += 1;
    if (from_present) present_count += 1;
    if (to_present) present_count += 1;
    if (term_present) present_count += 1;
    if (present_count == 0) return .absent;
    if (present_count == 4) return .complete;
    return .partial;
}

fn parseSnapshotUpload(alloc: std.mem.Allocator, req: common.HttpRequest) !?SnapshotUpload {
    const group_header = req.header("x-antfly-raft-group-id") orelse return null;
    const from_header = req.header("x-antfly-raft-from-node-id") orelse return null;
    const to_header = req.header("x-antfly-raft-to-node-id") orelse return null;
    const term_header = req.header("x-antfly-raft-term") orelse return null;
    return .{
        .group_id = try std.fmt.parseInt(u64, group_header, 10),
        .from = try std.fmt.parseInt(u64, from_header, 10),
        .to = try std.fmt.parseInt(u64, to_header, 10),
        .term = try std.fmt.parseInt(u64, term_header, 10),
        .snapshot = try http_snapshot.HttpSnapshotTransport.decodeSnapshotEnvelope(alloc, req.body),
    };
}

test "http server module compiles" {
    _ = HttpServerConfig;
    _ = BatchHandler;
    _ = SnapshotStore;
    _ = HttpServer;
}

test "http server exposes health and data raft protocol capabilities" {
    const Handler = struct {
        fn iface(_: *@This()) BatchHandler {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(_: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            _ = batch;
        }
    };

    var handler = Handler{};
    var server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), handler.iface(), null, null);
    const executor = server.executor();
    var resp = try executor.execute(std.testing.allocator, .{
        .method = .GET,
        .uri = routes.Routes.health,
    });
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), resp.status);

    var capabilities = try executor.execute(std.testing.allocator, .{
        .method = .GET,
        .uri = routes.Routes.capabilities,
    });
    defer capabilities.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), capabilities.status);
    const Parsed = struct {
        statement_v1: u16,
        data_raft_batch_protocol_version: u16,
        artifact_effect_protocol: u16,
        snapshot_transfer_protocol_version: u32,
        snapshot_transfer_route_version: u32,
        snapshot_max_chunk_bytes: usize,
    };
    const parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, capabilities.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(
        data_raft_protocol.batch_protocol_version,
        parsed.value.data_raft_batch_protocol_version,
    );
    try std.testing.expectEqual(data_raft_protocol.statement_decoder_version, parsed.value.statement_v1);
    try std.testing.expectEqual(data_raft_protocol.artifact_reader_protocol, parsed.value.artifact_effect_protocol);
    try std.testing.expectEqual(@as(u32, 0), parsed.value.snapshot_transfer_protocol_version);
    try std.testing.expectEqual(@as(u32, 0), parsed.value.snapshot_transfer_route_version);
    try std.testing.expectEqual(@as(usize, 0), parsed.value.snapshot_max_chunk_bytes);
}

test "http server advertises isolated snapshot routes only for complete stores" {
    const Handler = struct {
        fn handlePeerBatch(_: *anyopaque, _: raft_engine.runtime.transport_iface.PeerBatch) !void {}
    };
    const Store = struct {
        fn iface(self: *@This()) SnapshotStore {
            return .{ .ptr = self, .vtable = &.{
                .put_snapshot = put,
                .get_snapshot = get,
                .begin_chunked_snapshot = begin,
                .put_snapshot_chunk = putChunk,
                .commit_chunked_snapshot = commit,
                .get_snapshot_upload_manifest = getManifest,
                .get_snapshot_manifest = getManifest,
                .get_snapshot_chunk = getChunk,
                .abort_chunked_snapshot = discard,
                .release_chunked_snapshot = discard,
            } };
        }
        fn put(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {}
        fn get(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8) ![]u8 {
            return try alloc.alloc(u8, 0);
        }
        fn begin(_: *anyopaque, _: snapshot_transfer.Manifest, _: []const u8, _: SnapshotStore.Payload) !void {}
        fn putChunk(_: *anyopaque, _: []const u8, _: snapshot_transfer.Generation, _: u64, _: []const u8) !void {}
        fn commit(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: snapshot_transfer.Generation, _: bool) !?raft_engine.core.types.Snapshot {
            return null;
        }
        fn getManifest(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !snapshot_transfer.Manifest {
            return error.NotUsed;
        }
        fn getChunk(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: snapshot_transfer.Generation, _: u64, _: usize) ![]u8 {
            return try alloc.alloc(u8, 0);
        }
        fn discard(_: *anyopaque, _: []const u8, _: snapshot_transfer.Generation) !void {}
    };

    var handler_context: u8 = 0;
    const handler: BatchHandler = .{ .ptr = &handler_context, .vtable = &.{ .handle_peer_batch = Handler.handlePeerBatch } };
    var store = Store{};
    var server = HttpServer.init(
        std.testing.allocator,
        .{},
        raft_engine.runtime.BinaryCodec.codec(),
        handler,
        store.iface(),
        null,
    );
    var capabilities = try server.executor().execute(std.testing.allocator, .{
        .method = .GET,
        .uri = routes.Routes.capabilities,
    });
    defer capabilities.deinit(std.testing.allocator);
    const Parsed = struct {
        snapshot_transfer_protocol_version: u32,
        snapshot_transfer_route_version: u32,
        snapshot_max_chunk_bytes: usize,
    };
    const parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, capabilities.body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    try std.testing.expectEqual(
        snapshot_transfer.protocol_version,
        parsed.value.snapshot_transfer_protocol_version,
    );
    try std.testing.expectEqual(
        snapshot_transfer.http_route_version,
        parsed.value.snapshot_transfer_route_version,
    );
    try std.testing.expectEqual(
        snapshot_transfer.max_chunk_bytes,
        parsed.value.snapshot_max_chunk_bytes,
    );

    const UploadHandler = struct {
        fn handle(_: *anyopaque, _: SnapshotUpload) !void {}
    };
    server.snapshot_upload_handler = .{
        .ptr = &handler_context,
        .vtable = &.{ .handle_snapshot_upload = UploadHandler.handle },
    };
    const artifact_manifest: snapshot_transfer.Manifest = .{
        .group_id = 1,
        .from = 0,
        .to = 7,
        .request_term = 0,
        .metadata = .{},
        .data_len = 0,
        .digest = snapshot_transfer.digest(""),
    };
    try std.testing.expect(server.commitHandlerForManifest(artifact_manifest) == null);
    var live_manifest = artifact_manifest;
    live_manifest.from = 6;
    try std.testing.expect(server.commitHandlerForManifest(live_manifest) != null);
}

test "http server decodes raft batch requests and dispatches them" {
    const Handler = struct {
        seen: usize = 0,

        fn iface(self: *@This()) BatchHandler {
            return .{
                .ptr = self,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(ptr: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen += batch.groups.len;
        }
    };

    var handler = Handler{};
    var server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), handler.iface(), null, null);

    const msg = raft_engine.core.Message{
        .msg_type = .heartbeat,
        .from = 1,
        .to = 2,
        .term = 3,
    };
    const batch = raft_engine.runtime.transport_iface.PeerBatch{
        .peer_id = 2,
        .groups = (&[_]raft_engine.runtime.transport_iface.GroupMessageBatch{
            .{
                .group_id = 55,
                .messages = (&[_]raft_engine.core.Message{msg})[0..],
            },
        })[0..],
    };
    const frame = try raft_engine.runtime.BinaryCodec.codec().encodePeerBatch(std.testing.allocator, batch);
    defer raft_engine.runtime.BinaryCodec.codec().freeFrame(std.testing.allocator, frame);

    var resp = try server.handle(.{
        .method = .POST,
        .uri = routes.Routes.raft_batch,
        .content_type = frame.media_type,
        .body = frame.bytes,
    });
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expectEqual(@as(usize, 1), handler.seen);
}

test "http server stores and fetches snapshot bodies by route" {
    const Store = struct {
        body: ?[]u8 = null,

        fn iface(self: *@This()) SnapshotStore {
            return .{
                .ptr = self,
                .vtable = &.{
                    .put_snapshot = putSnapshot,
                    .get_snapshot = getSnapshot,
                    .release_snapshot = releaseSnapshot,
                },
            };
        }

        fn legacyIface(self: *@This()) SnapshotStore {
            return .{
                .ptr = self,
                .vtable = &.{
                    .put_snapshot = putSnapshot,
                    .get_snapshot = getSnapshot,
                },
            };
        }

        fn putSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8, body: []const u8) !void {
            _ = snapshot_id;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.body) |existing| alloc.free(existing);
            self.body = try alloc.dupe(u8, body);
        }

        fn getSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
            _ = snapshot_id;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try alloc.dupe(u8, self.body orelse return error.FileNotFound);
        }

        fn releaseSnapshot(ptr: *anyopaque, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.body) |body| std.testing.allocator.free(body);
            self.body = null;
        }
    };

    const Noop = struct {
        fn iface(_: *@This()) BatchHandler {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(_: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            _ = batch;
        }
    };

    var store = Store{};
    defer if (store.body) |body| std.testing.allocator.free(body);
    var noop = Noop{};
    var server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), noop.iface(), store.iface(), null);

    const missing_path = try routes.Routes.snapshotFetchPath(std.testing.allocator, "missing");
    defer std.testing.allocator.free(missing_path);
    var missing = try server.handle(.{ .method = .GET, .uri = missing_path });
    defer missing.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 404), missing.status);

    const upload_path = try routes.Routes.snapshotUploadPath(std.testing.allocator, "snap-7");
    defer std.testing.allocator.free(upload_path);
    var upload = try server.handle(.{
        .method = .POST,
        .uri = upload_path,
        .body = "snapshot-body",
    });
    defer upload.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 201), upload.status);

    const fetch_path = try routes.Routes.snapshotFetchPath(std.testing.allocator, "snap-7");
    defer std.testing.allocator.free(fetch_path);
    var fetch = try server.handle(.{
        .method = .GET,
        .uri = fetch_path,
    });
    defer fetch.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), fetch.status);
    try std.testing.expectEqualStrings("snapshot-body", fetch.body);

    var release = try server.handle(.{ .method = .DELETE, .uri = fetch_path });
    defer release.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 204), release.status);
    var released = try server.handle(.{ .method = .GET, .uri = fetch_path });
    defer released.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 404), released.status);

    var legacy_server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), noop.iface(), store.legacyIface(), null);
    var unsupported_release = try legacy_server.handle(.{ .method = .DELETE, .uri = fetch_path });
    defer unsupported_release.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 501), unsupported_release.status);
    try std.testing.expectEqualStrings("snapshot artifact release unsupported", unsupported_release.body);
}

test "http server dispatches live snapshot uploads to handler" {
    const Noop = struct {
        fn iface(_: *@This()) BatchHandler {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(_: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            _ = batch;
        }
    };

    const Handler = struct {
        seen: usize = 0,
        group_id: u64 = 0,
        from: u64 = 0,
        to: u64 = 0,
        term: u64 = 0,
        index: u64 = 0,
        data: ?[]u8 = null,

        fn iface(self: *@This()) SnapshotUploadHandler {
            return .{
                .ptr = self,
                .vtable = &.{
                    .handle_snapshot_upload = handleSnapshotUpload,
                },
            };
        }

        pub fn deinit(self: *@This()) void {
            if (self.data) |data| std.testing.allocator.free(data);
            self.* = undefined;
        }

        fn handleSnapshotUpload(ptr: *anyopaque, upload: SnapshotUpload) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var owned = upload;
            defer owned.snapshot.deinit(std.testing.allocator);
            self.seen += 1;
            self.group_id = upload.group_id;
            self.from = upload.from;
            self.to = upload.to;
            self.term = upload.term;
            self.index = upload.snapshot.metadata.index;
            if (self.data) |data| std.testing.allocator.free(data);
            self.data = try std.testing.allocator.dupe(u8, upload.snapshot.data);
        }
    };

    const Store = struct {
        put_calls: usize = 0,

        fn iface(self: *@This()) SnapshotStore {
            return .{
                .ptr = self,
                .vtable = &.{
                    .put_snapshot = putSnapshot,
                    .get_snapshot = getSnapshot,
                },
            };
        }

        fn putSnapshot(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.put_calls += 1;
        }

        fn getSnapshot(_: *anyopaque, _: std.mem.Allocator, _: []const u8) ![]u8 {
            return error.UnexpectedFetch;
        }
    };

    var noop = Noop{};
    var store = Store{};
    var handler = Handler{};
    defer handler.deinit();
    var server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), noop.iface(), store.iface(), handler.iface());

    var voters = [_]u64{ 1, 2, 3 };
    const snapshot_body = try http_snapshot.HttpSnapshotTransport.encodeSnapshotEnvelope(std.testing.allocator, .{
        .metadata = .{
            .index = 42,
            .term = 7,
            .conf_state = .{ .voters = voters[0..] },
        },
        .data = @constCast("live-snapshot"),
    });
    defer std.testing.allocator.free(snapshot_body);

    const upload_path = try routes.Routes.snapshotUploadPath(std.testing.allocator, "snap-live");
    defer std.testing.allocator.free(upload_path);
    const headers = [_]common.RequestHeader{
        .{ .name = "x-antfly-raft-group-id", .value = "91" },
        .{ .name = "x-antfly-raft-from-node-id", .value = "1" },
        .{ .name = "x-antfly-raft-to-node-id", .value = "2" },
        .{ .name = "x-antfly-raft-term", .value = "8" },
    };
    var resp = try server.handle(.{
        .method = .POST,
        .uri = upload_path,
        .headers = &headers,
        .body = snapshot_body,
    });
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 201), resp.status);
    try std.testing.expectEqual(@as(usize, 1), handler.seen);
    try std.testing.expectEqual(@as(u64, 91), handler.group_id);
    try std.testing.expectEqual(@as(u64, 1), handler.from);
    try std.testing.expectEqual(@as(u64, 2), handler.to);
    try std.testing.expectEqual(@as(u64, 8), handler.term);
    try std.testing.expectEqual(@as(u64, 42), handler.index);
    try std.testing.expectEqualStrings("live-snapshot", handler.data.?);
    try std.testing.expectEqual(@as(usize, 0), store.put_calls);
}

test "http server rejects malformed live snapshot upload metadata" {
    const Noop = struct {
        fn iface(_: *@This()) BatchHandler {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(_: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            _ = batch;
        }
    };

    const Handler = struct {
        seen: usize = 0,

        fn iface(self: *@This()) SnapshotUploadHandler {
            return .{
                .ptr = self,
                .vtable = &.{
                    .handle_snapshot_upload = handleSnapshotUpload,
                },
            };
        }

        fn handleSnapshotUpload(ptr: *anyopaque, upload: SnapshotUpload) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var owned = upload;
            defer owned.snapshot.deinit(std.testing.allocator);
            self.seen += 1;
        }
    };

    const Store = struct {
        put_calls: usize = 0,

        fn iface(self: *@This()) SnapshotStore {
            return .{
                .ptr = self,
                .vtable = &.{
                    .put_snapshot = putSnapshot,
                    .get_snapshot = getSnapshot,
                },
            };
        }

        fn putSnapshot(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.put_calls += 1;
        }

        fn getSnapshot(_: *anyopaque, _: std.mem.Allocator, _: []const u8) ![]u8 {
            return error.UnexpectedFetch;
        }
    };

    var noop = Noop{};
    var handler = Handler{};
    const upload_path = try routes.Routes.snapshotUploadPath(std.testing.allocator, "snap-live");
    defer std.testing.allocator.free(upload_path);

    var handler_only_server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), noop.iface(), null, handler.iface());
    try std.testing.expectError(error.InvalidSnapshotUploadHeaders, handler_only_server.handle(.{
        .method = .POST,
        .uri = upload_path,
        .body = "snapshot-body",
    }));
    try std.testing.expectEqual(@as(usize, 0), handler.seen);

    var store = Store{};
    var store_and_handler_server = HttpServer.init(std.testing.allocator, .{}, raft_engine.runtime.BinaryCodec.codec(), noop.iface(), store.iface(), handler.iface());
    const partial_headers = [_]common.RequestHeader{
        .{ .name = "x-antfly-raft-group-id", .value = "91" },
    };
    try std.testing.expectError(error.InvalidSnapshotUploadHeaders, store_and_handler_server.handle(.{
        .method = .POST,
        .uri = upload_path,
        .headers = &partial_headers,
        .body = "snapshot-body",
    }));
    try std.testing.expectEqual(@as(usize, 0), store.put_calls);
    try std.testing.expectEqual(@as(usize, 0), handler.seen);

    const v2_headers = [_]common.RequestHeader{
        .{ .name = HttpServer.snapshot_protocol_header, .value = "2" },
        .{ .name = HttpServer.snapshot_operation_header, .value = "begin" },
    };
    try std.testing.expectError(error.UnsupportedSnapshotTransferRoute, store_and_handler_server.handle(.{
        .method = .POST,
        .uri = upload_path,
        .headers = &v2_headers,
        .body = "snapshot-body",
    }));
    try std.testing.expectEqual(@as(usize, 0), store.put_calls);
}
