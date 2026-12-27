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

//! Recover published membership from the catalog without the operator's
//! journal. Follow the committed checksums backwards, then present the
//! manifests to the checkpoint decoder in publication order.
const std = @import("std");
const managed = @import("managed_replica.zig");
const wire = @import("../metadata/managed_table_file.zig");
const archive = @import("../metadata/managed_successor_archive.zig");
const handoff = @import("../metadata/managed_checkpoint_handoff.zig");
const lineage = @import("storage/managed_decoder_lineage.zig");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const Query = @import("../metadata/managed_checkpoint_policy.zig").Query;
const Assignment = @import("../metadata/managed_checkpoint_assignment.zig").Assignment;
const A = std.mem.Allocator;

pub const Chain = struct {
    head: ?*archive.Verified = null,
    prefix: ?*lineage.Prefix = null,
    history: []const lineage.Archive = &.{},

    pub const Source = struct {
        io: std.Io,
        registry: local.common_config.primary_key_policy.SnapshotRegistry,
    };

    pub fn deinit(self: *Chain, a: A) void {
        if (self.prefix) |prefix| a.destroy(prefix);
        if (self.head) |head| {
            head.deinit(a);
            a.destroy(head);
        }
        self.* = undefined;
    }

    pub fn load(a: A, catalog: managed.ManagedFileCatalog, context: Context, ticket: wire.BootstrapTicket, request: wire.TicketRequest, source: Source) !Chain {
        try context.ensureActive();
        if (ticket.handoff == null) return error.CheckpointProofDowngrade;
        return fetch(a, catalog, context, .{ .ticket = &ticket }, try handoff.query(a, ticket, request), source);
    }

    pub fn loadOriginal(a: A, catalog: managed.ManagedFileCatalog, context: Context, ticket: wire.BootstrapTicket, request: wire.TicketRequest, source: Source, operation: [32]u8) !Chain {
        try context.ensureActive();
        if (ticket.handoff == null) return error.CheckpointProofDowngrade;
        return fetch(a, catalog, context, .{ .ticket = &ticket }, try handoff.queryOriginal(a, ticket, request, operation), source);
    }

    /// A learner has no file on the predecessor roster. Its own live
    /// assignment, authenticated by the catalog, grants read access only
    /// to the history of the operation's pinned predecessor.
    pub fn loadAssigned(a: A, catalog: managed.ManagedFileCatalog, context: Context, job: *const Assignment, request: wire.TicketRequest, source: Source) !Chain {
        try context.ensureActive();
        return fetch(a, catalog, context, .{ .job = job }, try job.history(request), source);
    }

    const Input = union(enum) { ticket: *const wire.BootstrapTicket, job: *const Assignment };

    fn read(a: A, catalog: managed.ManagedFileCatalog, context: Context, input: Input, query: Query) !archive.Verified {
        try context.ensureActive();
        const bytes = try catalog.call(catalog.ptr, a, context, .{ .managed_checkpoint_authority = query });
        defer a.free(bytes);
        try context.ensureActive();
        return switch (input) {
            .ticket => |ticket| handoff.open(a, query, ticket.*, bytes),
            .job => |job| job.openHistory(a, query, bytes),
        };
    }

    fn fetch(a: A, catalog: managed.ManagedFileCatalog, context: Context, input: Input, first: Query, source: Source) !Chain {
        try context.ensureActive();
        var query = first;
        const pinned = (query.handoff orelse return error.CheckpointProofDowngrade).terminal;
        const head = try a.create(archive.Verified);
        errdefer a.destroy(head);
        head.* = try read(a, catalog, context, input, query);
        errdefer head.deinit(a);
        try context.ensureActive();
        if (!std.meta.eql(head.archive.anchors.published, pinned.published) or !std.meta.eql(head.checksum, pinned.checksum))
            return error.CheckpointActivationChanged;
        head.archive.files = head.plan;
        const singleton: *[1]lineage.Archive = @ptrCast(&head.archive);
        var result: Chain = .{ .head = head, .history = singleton };
        const previous = head.previous() orelse return result;
        query = try handoff.previous(query, previous);

        // Only an earlier generation needs its own pass. Keep the current
        // publication for install and verify it against the actual cold
        // projection. All older responses can be released as we go.
        try context.ensureActive();
        const scope = head.archive.anchors.previous.scope;
        var transfer = try source.registry.resolve(a, source.io, .{ .bytes = scope.primary_policy }, scope.range);
        defer transfer.deinit(a);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = source.io, .path = transfer.keyring_path };
        const authority: @import("storage/managed_apply_snapshot.zig").Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const prefix = try a.create(lineage.Prefix);
        errdefer a.destroy(prefix);
        prefix.* = .{ .scope = transfer.scope };
        while (true) {
            var proof = try read(a, catalog, context, input, query);
            defer proof.deinit(a);
            try prefix.prepend(a, authority, &proof.archive);
            try context.ensureActive();
            // previous() enforces a strict decrease in the authenticated
            // revision, and each response is checked against the live tip.
            query = try handoff.previous(query, proof.previous() orelse break);
        }
        head.archive.prefix = prefix;
        result.prefix = prefix;
        return result;
    }
};
