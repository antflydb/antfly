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

//! Source-compatible request and ranked-batch values. No physical Reader state.
const std = @import("std");
const Allocator = std.mem.Allocator;
const tuples = @import("db/relational/indexes/keys.zig");
const predicates = @import("db/relational/indexes/predicate.zig");
const codec = @import("db/algebraic/relational_row_codec.zig");
pub const ExpressionKeyIdentity = @import("relational_index.zig").ExpressionKeyIdentity;

pub const TypedLayout = @import("../sql/catalog.zig").Row.TypedLayout;
pub const OrdinalRowView = codec.OrdinalRowView;
pub const LookupBudget = struct {
    /// A soft delivery target. A single row may exceed it.
    target_bytes: usize,
    /// Includes every key passed to a physical batch, even on retry.
    records: usize = std.math.maxInt(usize),
};

pub const Hydrated = struct {
    rows: []const ?@import("read_session_values.zig").Row,
    /// Input prefix delivered (including misses), used only for continuation.
    consumed: usize,
    /// All primary probes issued, including any not delivered on this page.
    primary_lookups: usize,
    output_bytes: usize,
};

pub const Value = tuples.Value;
pub const Condition = predicates.Condition;
/// Bounds use index order, including descending components. A partial tuple
/// denotes the whole matching left prefix, not an implicit NULL suffix.
pub const Bound = struct { values: []const Value, inclusive: bool = true };
pub const PrimaryBound = struct { key: []const u8, inclusive: bool = true };
/// Internal authorization/legacy-filter adapter. Context is borrowed for the
/// reader's lifetime; it sees the verified full typed row before projection.
pub const RowFilter = struct {
    context: *anyopaque,
    matches: *const fn (*anyopaque, Allocator, []const u8, codec.OrdinalRowView) anyerror!bool,
    callback_dispatch: @import("named_callback.zig").Dispatch = NativeBoundary.local_dispatch,
    const NativeCallbacks = struct { matches: @FieldType(RowFilter, "matches") };
    const NativeBoundary = @import("named_callback.zig").Boundary(NativeCallbacks);
    pub fn matchesRow(self: RowFilter, alloc: Allocator, key: []const u8, row: codec.OrdinalRowView) !bool {
        return NativeBoundary.call("matches", self.callback_dispatch, self.matches, .{ self.context, alloc, key, row });
    }
};
pub const ExpressionEquality = struct {
    identity: ExpressionKeyIdentity,
    fold_ascii: bool = false,
    value: Value,
};
pub const Request = struct {
    expression_equalities: []const ExpressionEquality = &.{},
    reverse: bool = false,
    cypher_projection_json: []const u8 = "",
    cypher_presence_fields: []const []const u8 = &.{},
    include_primary_digest: bool = false,
    /// Report the stored mutation version, separately from the ordinal row's
    /// write timestamp used to evaluate TTL.
    prefer_stored_relational_version: bool = false,
    /// Stateful internal readers already retain a cursor; public stateless
    /// pages opt in to owned external continuation tokens.
    include_cursor: bool = false,
    /// Null selects primary-key order. Named indexes must have a durable
    /// ready proof for this exact generation and owned range.
    index: ?[]const u8 = null,
    /// Bounded planner hint for equality prefixes, range suffixes and proven partial indexes.
    auto_index: bool = false,
    /// An authorized automatic scan may switch indexes while preserving
    /// ascending primary order only for a single exact index tuple.
    /// The explicit allowlist also limits the planner's cardinality probes.
    primary_ordered_equality: bool = false,
    /// A null list leaves the ordinary index planner unrestricted.
    allowed_indexes: ?[]const []const u8 = null,
    after: ?[]const u8 = null,
    lower: ?Bound = null,
    upper: ?Bound = null,
    primary_lower: ?PrimaryBound = null,
    primary_upper: ?PrimaryBound = null,
    expected_schema_version: ?u32 = null,
    row_filter: ?RowFilter = null,
    /// Explicit column names. Empty means an empty projection, not SELECT *.
    fields: []const []const u8 = &.{},
    /// Optionally narrow sequential typed pages to a subset of fields.
    /// Point lookups still hydrate the original projection from the same
    /// snapshot. An authorized exact-equality index may score the
    /// primary records before point hydration on that transaction.
    typed_page_fields: ?[]const []const u8 = null,
    /// Conjunction of typed comparisons; SQL UNKNOWN does not match WHERE.
    conditions: []const Condition = &.{},

    pub fn allowsIndex(self: Request, name: []const u8) bool {
        const allowed = self.allowed_indexes orelse return true;
        return for (allowed) |candidate| {
            if (std.mem.eql(u8, candidate, name)) break true;
        } else false;
    }
};

/// Read-side work only, never authenticated schema-publication authority.
/// At most one row is returned: the first violation, with an empty projection
/// and its owned key. An empty page with more=true is unfinished coverage.
pub const NullabilityPage = struct {
    page: @import("read_session_values.zig").Page,
    rows_examined: usize,
    violation_column: ?usize,
    /// Owned physical continuation, valid through deinit. It is not an
    /// authenticated source cut or permission to skip a durable prefix.
    after: []const u8,

    pub fn deinit(self: *NullabilityPage) void {
        self.page.deinit();
        self.* = undefined;
    }
};

pub const NullabilityResume = struct { projection_identity: [32]u8, after: []const u8 };

pub const ForeignKeyValidationPage = struct {
    scan: NullabilityPage,
    witness: foreign_validation.Witness,

    pub fn deinit(self: *@This()) void {
        self.scan.deinit();
        self.* = undefined;
    }
};
pub const ForeignKeyReplayBoundary = struct {
    scan: NullabilityReplayBoundary,
    witness: foreign_validation.Witness,
};

/// A bounded replay assertion, never proof of coverage by itself. The reader
/// independently visits the prefix and compares every field before advancing.
pub const NullabilityReplayBoundary = @import("db/relational/schema_change/schema_owner_contract.zig").NullabilityReplayBoundary;

pub const nullability = @import("db/relational/schema_change/nullability.zig");
pub const foreign_validation = @import("db/foreign_key_validation.zig");
pub const domain_row = @import("../schema/domain_row.zig");
pub const domain_handoff = @import("../schema/domain_handoff.zig");
