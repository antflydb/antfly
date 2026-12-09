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

    pub fn validate(self: ContextDependencyEffects) !void {
        const max_effects = @import("enrichment/context_dependency_command.zig").max_effects;
        // Plan writes and deletes, rebuilds, two keys per outbox
        // acknowledgement, and the applied-plan receipt ring.
        if (self.entry.term == 0 or self.entry.index == 0 or self.effects.len > 4 * max_effects + 1)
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

pub const JournaledFinalizeOutcome = union(enum) {
    accepted,
    rejected: @import("artifact_publication.zig").Rejection,
};

pub const Batch = struct {
    dag_publication_seal: ?DagPublicationSeal = null,
    dag_publication_activation: ?DagPublicationActivation = null,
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
