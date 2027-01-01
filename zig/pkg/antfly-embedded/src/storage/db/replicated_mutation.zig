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

//! Borrowed, normalized mutations executed by the local database. Wire version
//! selection and server provenance interpretation belong to ingress adapters.
const types = @import("types.zig");
pub const ContextDependencyEffects = struct {
    namespace: @import("doc_identity_namespace.zig").Namespace,
    entry: types.OrderedApplyReceipt,
    effects: []const @import("enrichment/context_dependency_command.zig").CommittedEffect,
    row_digests: ?bool = null,
    inherited_rows: ?bool = null,
    statement_audience: ?bool = null,

    pub fn jsonStringify(self: ContextDependencyEffects, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("namespace");
        try writer.write(self.namespace);
        try writer.objectField("entry");
        try writer.write(self.entry);
        try writer.objectField("effects");
        try writer.write(self.effects);
        if (self.row_digests) |marked| {
            try writer.objectField("row_digests");
            try writer.write(marked);
        }
        if (self.inherited_rows) |marked| {
            try writer.objectField("inherited_rows");
            try writer.write(marked);
        }
        if (self.statement_audience) |marked| {
            try writer.objectField("statement_audience");
            try writer.write(marked);
        }
        try writer.endObject();
    }

    pub fn validate(self: ContextDependencyEffects) !void {
        const max_effects = @import("enrichment/context_dependency_command.zig").max_effects;
        // Plan writes and deletes, rebuilds, two keys per outbox
        // acknowledgement, and the applied-plan receipt ring.
        if (self.entry.term == 0 or self.entry.index == 0 or self.effects.len > 4 * max_effects + 1 or
            self.row_digests == false or self.inherited_rows == false or self.statement_audience == false)
            return error.InvalidContextDependencyCommand;
    }
};

pub const DagPublicationSeal = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    seal: @import("artifact_publication_transport.zig").DagSeal,
    commit_version: u64,
    prepare: @import("../transactions.zig").DagPublicationPrepareImage,
    fenced_inputs_digest: [32]u8,

    pub fn validate(self: DagPublicationSeal) !void {
        if (self.entry.term == 0 or self.seal.upload.created_index == 0 or self.entry.index <= self.seal.upload.created_index or self.commit_version == 0)
            return error.InvalidBatchRequest;
        try self.owner.validate();
        try self.prepare.validate();
    }
};

pub const DagPublicationActivation = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    seal: @import("artifact_publication_transport.zig").DagSeal,

    pub fn validate(self: DagPublicationActivation) !void {
        if (self.entry.term == 0 or self.seal.upload.created_index == 0 or self.entry.index <= self.seal.upload.created_index)
            return error.InvalidBatchRequest;
        try self.owner.validate();
        if (@import("std").mem.allEqual(u8, &self.seal.source_binding_digest, 0))
            return error.InvalidBatchRequest;
    }
};

pub const DagPublicationResolution = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    seal: @import("artifact_publication_transport.zig").DagSeal,

    outcome: enum { committed, graph_cycle, aborted },
    commit_version: u64,
    resolved_participant: ?[]const u8,
    acceptances: []const types.DagSourceAcceptance,

    pub fn validate(self: DagPublicationResolution) !void {
        const std = @import("std");
        const tx = self.seal.upload.transactionId();
        try (DagPublicationActivation{ .entry = self.entry, .owner = self.owner, .seal = self.seal }).validate();
        if (self.commit_version == 0 or self.acceptances.len > 64 or
            (self.outcome == .committed) != (self.acceptances.len != 0))
            return error.InvalidBatchRequest;
        for (self.acceptances) |acceptance| {
            const receipt = acceptance.remote_receipt orelse return error.InvalidBatchRequest;
            if (acceptance.vote.replacements.len != 0 or acceptance.authority_namespace == null or acceptance.source_coverage == null or
                receipt.outcome != .accepted or !std.mem.eql(u8, &acceptance.vote.attempt.transaction, &tx) or
                !std.meta.eql(acceptance.vote.attempt, receipt.attempt) or
                !std.mem.eql(u8, &acceptance.vote.domain, &receipt.domain))
                return error.InvalidBatchRequest;
        }
    }

    pub fn request(self: DagPublicationResolution) types.ExternalTransactionResolution {
        return .{
            .txn_id = self.seal.upload.transactionId(),
            .owner = self.owner,
            .status = if (self.outcome == .committed) .committed else .aborted,
            .commit_version = self.commit_version,
            .ordered_receipt = self.entry,
            .resolved_participant = self.resolved_participant,
            .dag_source_acceptances = self.acceptances,
            .dag_publication_cycle = self.outcome == .graph_cycle,
        };
    }
};

pub const DagPublicationPresealAbort = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    upload: @import("artifact_publication_transport.zig").DagCustody,
    commit_version: u64,
    resolved_participant: ?[]const u8,

    pub fn validate(self: DagPublicationPresealAbort) !void {
        const std = @import("std");
        if (self.entry.term == 0 or self.upload.created_index == 0 or self.entry.index <= self.upload.created_index or
            self.commit_version == 0 or std.mem.allEqual(u8, &self.upload.digest, 0) or
            std.mem.allEqual(u8, &self.upload.root, 0))
            return error.InvalidBatchRequest;
        try self.owner.validate();
    }
};

pub const DagAuthorityVote = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    transaction: types.TxnId,
    participant: union(enum) {
        separate: @import("../transactions.zig").DagAuthorityBeginImage,
        source: @import("artifact_publication_transport.zig").DagSeal,
    },
    schema: @import("../transactions.zig").SchemaBinding,
    votes: []const @import("../transactions.zig").DagDomainPrepare,

    pub fn validate(self: DagAuthorityVote) !void {
        const std = @import("std");
        if (self.entry.term == 0 or self.entry.index == 0 or self.namespace.table_id == 0 or
            std.mem.allEqual(u8, &self.transaction, 0) or self.votes.len == 0 or self.votes.len > 64)
            return error.InvalidBatchRequest;
        try self.owner.validate();
        switch (self.participant) {
            .separate => |begin| try begin.validate(),
            .source => |seal| {
                const upload = seal.upload;
                if (std.mem.allEqual(u8, &seal.source_binding_digest, 0)) return error.InvalidBatchRequest;
                if (upload.created_index == 0 or upload.created_index >= self.entry.index or
                    !std.mem.eql(u8, &upload.transactionId(), &self.transaction) or
                    !std.mem.eql(u8, &upload.namespace, &@import("online_source_contract.zig").namespaceBytes(self.namespace)))
                    return error.InvalidBatchRequest;
            },
        }
        for (self.votes, 0..) |vote, i| {
            if (!std.mem.eql(u8, &vote.attempt.transaction, &self.transaction) or
                (i != 0 and std.mem.order(u8, &self.votes[i - 1].domain, &vote.domain) != .lt))
                return error.InvalidBatchRequest;
        }
    }
};

pub const DagAuthorityActivation = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    transaction: types.TxnId,
    seal: ?@import("artifact_publication_transport.zig").DagSeal,
    vote_digest: [32]u8,

    pub fn validate(self: DagAuthorityActivation) !void {
        const std = @import("std");
        if (self.entry.term == 0 or self.entry.index == 0 or self.namespace.table_id == 0 or
            std.mem.allEqual(u8, &self.transaction, 0) or std.mem.allEqual(u8, &self.vote_digest, 0))
            return error.InvalidBatchRequest;
        try self.owner.validate();
        if (self.seal) |seal| {
            try (DagPublicationActivation{ .entry = self.entry, .owner = self.owner, .seal = seal }).validate();
            if (!std.mem.eql(u8, &self.transaction, &seal.upload.transactionId()) or
                !std.mem.eql(u8, &seal.upload.namespace, &@import("online_source_contract.zig").namespaceBytes(self.namespace)))
                return error.InvalidBatchRequest;
        }
    }
};

pub const DagAuthorityTerminal = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    transaction: types.TxnId,
    outcome: enum { committed, aborted },
    commit_version: u64,
    resolved_participant: ?[]const u8,
    vote_digest: ?[32]u8,

    pub fn validate(self: DagAuthorityTerminal) !void {
        const std = @import("std");
        if (self.entry.term == 0 or self.entry.index == 0 or self.namespace.table_id == 0 or self.commit_version == 0 or
            std.mem.allEqual(u8, &self.transaction, 0) or (self.outcome == .committed and self.vote_digest == null))
            return error.InvalidBatchRequest;
        if (self.vote_digest) |digest| {
            if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidBatchRequest;
        }
        try self.owner.validate();
    }
};

pub const DagReceiptRelease = struct {
    entry: types.OrderedApplyReceipt,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    transaction: types.TxnId,
    commit_version: u64,
    scope: union(enum) {
        authority: [32]u8,
        source: @import("artifact_publication_transport.zig").DagCustody,
    },
    participants: []const []const u8,

    pub fn validate(self: DagReceiptRelease) !void {
        const std = @import("std");
        if (self.entry.term == 0 or self.entry.index == 0 or self.namespace.table_id == 0 or self.commit_version == 0 or
            std.mem.allEqual(u8, &self.transaction, 0) or self.participants.len == 0 or self.participants.len > 64)
            return error.InvalidBatchRequest;
        try self.owner.validate();
        switch (self.scope) {
            .authority => |digest| if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidBatchRequest,
            .source => |upload| {
                if (upload.created_index == 0 or upload.created_index >= self.entry.index or
                    !std.mem.eql(u8, &self.transaction, &upload.transactionId()) or
                    !std.mem.eql(u8, &upload.namespace, &@import("online_source_contract.zig").namespaceBytes(self.namespace)))
                    return error.InvalidBatchRequest;
            },
        }
        for (self.participants) |participant| {
            if (participant.len == 0) return error.InvalidBatchRequest;
        }
    }
};

pub const JournaledFinalizeOutcome = union(enum) {
    accepted,
    rejected: @import("artifact_publication.zig").Rejection,
};

pub const Batch = struct {
    /// Identity of the original client request, independent of the replay cursor.
    client_receipt: ?types.ClientReceipt = null,
    dag_publication_seal: ?DagPublicationSeal = null,
    dag_publication_activation: ?DagPublicationActivation = null,
    dag_publication_resolution: ?DagPublicationResolution = null,
    dag_publication_preseal_abort: ?DagPublicationPresealAbort = null,
    dag_authority_vote: ?DagAuthorityVote = null,
    dag_authority_activation: ?DagAuthorityActivation = null,
    dag_authority_terminal: ?DagAuthorityTerminal = null,
    dag_receipt_release: ?DagReceiptRelease = null,
    journaled_finalize_outcome: ?JournaledFinalizeOutcome = null,
    accepted_inherited_publication: bool = false,
    index_owner_control: ?@import("relational/indexes/owner_control.zig").Frame = null,
    context_dependency_effects: ?ContextDependencyEffects = null,
    request: types.BatchRequest,
    receipt: Receipt = .none,
    pub const Receipt = union(enum) {
        none,
        ordered: types.OrderedApplyReceipt,
        native: @import("receipt_position.zig").Native,
        online_source: u64,
    };
};
