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

//! Same-table coordinator reads borrow authority from the admitted request.
//! Never use this across a table boundary. A foreign target needs its own
//! authorization and publication audience from the graph authorizer.

const Request = @import("antfly_local_sources").storage_db_types.SearchRequest;

pub const Membership = enum {
    /// Candidate membership and final hydration use the admitted retrieval
    /// predicate, which already includes row authorization.
    retrieval,
    /// Identity scans and already-selected IDs must still satisfy row policy.
    /// Retrieval filters may belong to another relation or contain the very
    /// predicate being resolved (for example a reachable leaf).
    authorized_rows,
};

const controls = .{
    "authorization_filter_query_json",
    "graph_table_read_authorizer",
    "recorded_context_audience",
    "privacy_policy_version",
    "index_alias_fences",
    "prepared_read_table_id",
    "identity_read_generation",
    "remote_snapshot",
    "native_query_cut",
    "lake_read",
    "graph_owning_table",
    "graph_ttl_now_ns",
    "execution_deadline_ns",
    "cancellation",
};

/// Copy the admission checks, never a previous check's result or an owned
/// filter. A later owner read must recheck the original version and audience.
/// Result projections and physical execution plans belong to the operation.
pub fn derive(parent: Request, comptime scope: Membership, operation: Request) Request {
    var child = operation;
    inline for (controls) |field| @field(child, field) = @field(parent, field);
    // Parsed and resolved membership is valid only for the exact predicate
    // that created it. Never let a reused operation supply an admission result.
    child.parsed_filter = null;
    child.parsed_exclusion = null;
    child.parsed_filters = null;
    child.exclusion_query_json = "";
    child.resolved_doc_filter = null;
    child.resolved_doc_filter_owned = false;
    child.resolved_doc_filter_wire_context = null;
    child.resolved_text_doc_filter = null;
    child.native_key_predicate = null;
    child.value_search_candidate_keys = &.{};
    child.filter_query_json = parent.authorization_filter_query_json;
    if (scope == .retrieval) {
        if (parent.filter_query_json.len != 0) {
            child.filter_query_json = parent.filter_query_json;
            if (parent.parsed_filter) |parsed| {
                if (parsed.matches(child.filter_query_json)) child.parsed_filter = parsed;
            }
        }
        inline for (.{
            "doc_filter_bindings",     "parsed_filters",  "parsed_exclusion",
            "exclusion_query_json",    "filter_prefix",   "filter_doc_ids",
            "filter_doc_ids_positive", "exclude_doc_ids",
        }) |field| @field(child, field) = @field(parent, field);
    }
    return child;
}

test "artifact graph expansion never borrows stale parsed membership for row policy" {
    const std = @import("std");
    const predicates = @import("antfly_local_sources").storage_db_query_predicate;
    const stale = try predicates.parseOwned(std.testing.allocator,
        \\{"doc_id":["stale"]}
    );
    defer predicates.destroyOwned(std.testing.allocator, stale);
    const operation = Request{
        .parsed_filter = stale,
        .filter_query_json = stale.source,
        .resolved_doc_filter = stale,
        .resolved_text_doc_filter = stale,
    };
    var parent = Request{ .authorization_filter_query_json =
        \\{"doc_id":["allowed"]}
    };
    inline for (.{ Membership.authorized_rows, Membership.retrieval }) |scope| {
        const child = derive(parent, scope, operation);
        try std.testing.expectEqualStrings(parent.authorization_filter_query_json, child.filter_query_json);
        try std.testing.expect(child.parsed_filter == null);
        try std.testing.expect(child.resolved_doc_filter == null and child.resolved_text_doc_filter == null);
    }
    parent.filter_query_json = parent.authorization_filter_query_json;
    parent.parsed_filter = stale;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_filter == null);
    parent.filter_query_json = stale.source;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_filter == stale);
}
