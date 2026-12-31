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

// Immutable, schema-independent SQL IR. Every slice/pointer belongs to Compiled.
pub const Scalar = union(enum) {
    literal: Value,
    column: []const u8,
    unary: struct { op: Unary, operand: *const Scalar },
    binary: struct { op: Binary, left: *const Scalar, right: *const Scalar },
    call: struct {
        name: []const u8,
        operator: bool = false,
        /// Statement-bound definition; never retained in durable SQL text.
        aggregate: ?*const @import("routine_bindings.zig").Aggregate = null,
        args: []const *const Scalar,
        star: bool = false,
        distinct: bool = false,
        filter: ?*const Scalar = null,
        window: ?Window = null,
        subquery: ?*const Select = null,
        /// Ordered inputs are the last within_group.orders.len arguments. Keeping
        /// expressions in args makes ordinary dependency, authorization and
        /// parameter visitors see every input without a second hidden tree.
        /// Earlier arguments belong to the grouped direct-argument domain.
        within_group: ?*const WithinGroup = null,
    },
    cast: struct {
        operand: *const Scalar,
        type: ColumnType,
        temporal_kind: ?@import("temporal/value.zig").Kind = null,
        element_type: ?@import("array/value.zig").ElementType = null,
        numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
        /// Normalized declaration spelling, resolved once during preparation.
        named_type: ?Name = null,
        /// Immutable statement-bound type; durable SQL retains its type-name intent.
        enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
        domain_view: ?*const @import("../schema/domain_value.zig").View = null,
        /// Coercion origin controls binding diagnostics, not execution identity.
        coercion: enum { explicit, function } = .explicit,
        context: @import("../system_catalog/casts.zig").Context = .explicit,
        pub fn withOperand(self: @This(), operand: *const Scalar) @This() {
            var result = self;
            result.operand = operand;
            return result;
        }
    },
    case_when: struct { branches: []const Branch, otherwise: ?*const Scalar = null },
    in_list: struct { operand: *const Scalar, values: []const *const Scalar, negated: bool = false },

    pub const Unary = enum { positive, negative, not, is_null, is_not_null, is_true, is_not_true, is_false, is_not_false, is_unknown, is_not_unknown };
    pub const Binary = enum { add, subtract, multiply, divide, modulo, concat, eq, neq, lt, lte, gt, gte, @"and", @"or", is_distinct, is_not_distinct, like, ilike, json_get, json_text };
    pub const Branch = struct { condition: *const Scalar, value: *const Scalar };
    pub const Ordering = struct { descending: bool = false, nulls_first: ?bool = null };
    /// Cold metadata is indirect: ordinary scalar nodes must not retain a
    /// slice/optional discriminator for a rarely used aggregate clause.
    pub const WithinGroup = struct { orders: []const Ordering, ordinary: bool = false };
};

pub const Name = struct {
    database: ?[]const u8 = null,
    namespace: ?[]const u8 = null,
    table: []const u8,
};

pub const Value = union(enum) {
    null,
    boolean: bool,
    integer: i64,
    number: f64,
    /// Exact SQL numeric spelling, owned by the compiled statement. Decimal,
    /// scientific and oversized integer literals never cross floating point.
    numeric: []const u8,
    string: []const u8,
    /// One-based positional parameter. Binding never mutates the compiled IR.
    parameter: u32,
};

pub const Comparison = enum { eq, neq, lt, lte, gt, gte };
pub const BinaryPredicate = struct { left: *const Predicate, right: *const Predicate };
pub const Predicate = union(enum) {
    scalar: *const Scalar,
    comparison: struct { field: []const u8, op: Comparison, value: Value },
    is_null: struct { field: []const u8, negated: bool = false },
    conjunction: BinaryPredicate,
    disjunction: BinaryPredicate,
    negation: *const Predicate,
};

pub const Projection = struct {
    field: []const u8 = "",
    alias: ?[]const u8 = null,
    expression: ?*const Scalar = null,
    /// SELECT wildcard, expanded against the pinned visible source layout.
    /// field is empty for * or the source qualifier for qualifier.*.
    wildcard: bool = false,
    /// Transient wildcard-expansion ordinal in the caller's pinned layout.
    /// Consumed during lowering, never resolved by a user-visible column name.
    bound_column: ?usize = null,
};
pub const Order = struct {
    field: []const u8 = "",
    expression: ?*const Scalar = null,
    position: ?u32 = null,
    descending: bool = false,
    nulls_first: ?bool = null,
};
pub const Window = struct {
    reference: ?[]const u8 = null,
    copy_reference: bool = false,
    partition: []const *const Scalar = &.{},
    order: []const Order = &.{},
    frame: ?Frame = null,
    pub const Bound = union(enum) { unbounded_preceding, preceding: Value, current, following: Value, unbounded_following };
    pub const Exclusion = enum { no_others, current, group, ties };
    pub const Frame = struct { mode: enum { rows, range, groups }, start: Bound, end: Bound = .current, exclusion: Exclusion = .no_others };
};
/// Syntax owns only names and modes. Execution joins stable native resource
/// identities and transaction authority after binding and authorization.
pub const LockWait = enum { block, nowait, skip_locked };
pub const RowLockClause = struct {
    mode: @import("../storage/pessimistic_lock/contract.zig").RowMode,
    relations: []const []const u8 = &.{},
    wait: LockWait = .block,
};
pub const RowLocking = struct { clauses: []const RowLockClause };
pub const TableLock = struct {
    pub const Target = struct { name: Name, only: bool = false };
    targets: []const Target,
    mode: @import("../storage/pessimistic_lock/contract.zig").TableMode = .access_exclusive,
    wait: LockWait = .block,
};

pub const Select = struct {
    /// A relation graph has already classified user callables for this owner.
    catalog_calls_bound: bool = false,
    /// Cold lock intent must survive lowering, including pagination. A missing
    /// execution provider must reject it before opening an unlocked producer.
    locking: ?*const RowLocking = null,
    /// null is a bag; an empty list is DISTINCT over output slots; otherwise
    /// the expressions identify PostgreSQL DISTINCT ON's first-row groups.
    distinct: ?[]const *const Scalar = null,
    /// Compiler-owned INSERT VALUES source, bounded by max_insert_rows. Its
    /// additional relation nodes must not raise the budget for user SQL.
    generated_values: bool = false,
    values_arms: []const *const Select = &.{},
    windows: []const NamedWindow = &.{},
    set_operation: ?struct { kind: SetKind, all: bool, left: *const Select, right: *const Select } = null,
    table: ?Name = null,
    source: ?*const Relation = null,
    ctes: []const Cte = &.{},
    /// Empty means all visible columns. count_all is mutually exclusive.
    columns: []const Projection = &.{},
    /// Compiler-owned row-assignment boundary. Wildcards are checked only
    /// after expansion against the pinned source layout, before any capture.
    required_output_columns: ?usize = null,
    count_all: bool = false,
    count_alias: ?[]const u8 = null,
    predicate: ?*const Predicate = null,
    group_by: []const *const Scalar = &.{},
    having: ?*const Scalar = null,
    order_by: []const Order = &.{},
    // Internal binding-domain marker: lowered window orders must not expand
    // output aliases a second time when entering their virtual-table binder.
    order_aliases_expanded: bool = false,
    limit: ?Value = null,
    offset: ?Value = null,
    /// Compiler-only scalar-query demand, applied after validating the user's
    /// LIMIT and after the child's ordering/OFFSET/grouping semantics.
    scalar_cardinality_limit: bool = false,
    /// A compiler-owned transparent selection frame already carries the
    /// enclosing query's outer bindings; do not append them a second time.
    selection_staged: bool = false,
    /// Internal sorted prefix includes OFFSET rows for post-sort projection.
    /// The enclosing consumer applies OFFSET only after those values exist.
    selection_prefix: bool = false,
    /// Compiler-only wrapper over an explicit result list. Forward bound
    /// outputs by ordinal after the inner query expands any user wildcards.
    forward_bound_outputs: bool = false,
    /// Compiler-only ordinal forwarding; its width is not a user projection
    /// or a physical storage-field request. Retained-memory limits still apply.
    internal_projection: bool = false,
    /// Compiler-owned grouping/window input; output reads live above it.
    phase_inputs: bool = false,
    /// Bound outer-frame columns are invocation constants, not grouping keys.
    /// In particular they survive a global aggregate's empty input.
    invocation_constants: []const []const u8 = &.{},

    pub fn capRows(self: Select, requested: usize) usize {
        return if (self.scalar_cardinality_limit) @min(requested, 2) else requested;
    }
};
pub const NamedWindow = struct {
    name: []const u8,
    window: Window,
    /// Partition inputs followed by order inputs with scheduled scalar
    /// producers, demanded even when no output uses the window.
    staged_inputs: ?[]const bool = null,
};

pub const PhaseScope = struct {
    /// Forwarded source identities; null denotes a hidden computed result.
    columns: []const ?[]const u8,
    grouped: bool,
};
pub const SetKind = enum {
    @"union",
    intersect,
    except,

    /// INTERSECT ALL and EXCEPT ALL compare entire rows to compute
    /// multiplicity. Only UNION ALL can stream without retaining keys.
    pub fn comparesRows(self: SetKind, all: bool) bool {
        return switch (self) {
            .@"union" => !all,
            .intersect, .except => true,
        };
    }
};
pub const Cte = struct {
    pub const Materialization = enum { automatic, materialized, not_materialized };
    name: []const u8,
    columns: []const []const u8 = &.{},
    query: *const Select,
    recursive: bool = false,
    materialization: Materialization = .automatic,
    /// A table function constructs its whole declared row before the
    /// caller projects it. Ordinary CTEs can still prune unused fields.
    construct_all_fields: bool = false,
    /// A statement-effect definition binds only earlier sibling slots.
    statement_cte_visibility: ?usize = null,
};
/// A linear graph MATCH is a typed relation. Every alias retains its native
/// identity and expansion depth; SQL projection and pagination run afterwards.
pub const Graph = struct {
    index: []const u8,
    start: Value,
    aliases: []const []const u8,
    edge_types: []const []const u8,
    /// A table-valued graph producer returns unique native hydrated hits for
    /// this binding. Canonical MATCH instead exposes every alias binding.
    hit_alias: ?[]const u8 = null,
};

pub const Search = struct { request: Value, limit: ?Value = null };
/// Native graph relation, sharing source-spanned graph IR with standalone
/// Cypher. SQL output aliases retain SQL identifier folding and scope.
pub const GraphTable = struct { name: Name, query: @import("cypher").ast.Query, parameters: []const []const u8 };
pub const Relation = union(enum) {
    /// FROM UNNEST expands typed arrays in storage order, zipping multiple
    /// arguments with SQL NULL padding. Function inputs are implicitly lateral.
    unnest: struct {
        /// pgp_armor_headers expands one text program into key/value rows.
        armor_headers: bool = false,
        args: []const *const Scalar,
        alias: ?[]const u8 = null,
        columns: []const []const u8 = &.{},
        ordinality: bool = false,
        qualified: bool = false,
    },
    table: struct {
        name: Name,
        search: ?*const Search = null,
        graph: ?*const GraphTable = null,
        graph_search: ?*const Graph = null,
        alias: ?[]const u8 = null,
        mutation_target: bool = false,
        mutation_document: bool = false,
        mutation_presence: bool = false,
        /// Compiler-owned RETURNING input, never a physical table scan.
        prepared_rows: bool = false,
    },
    derived: struct {
        query: *const Select,
        alias: []const u8,
        columns: []const []const u8 = &.{},
        hidden: bool = false,
        lateral: bool = false,
        /// Internal selection boundary, not a user-visible derived scope.
        preserve_scope: bool = false,
        /// Typed aggregate/window boundary retaining its lexical source names.
        phase_scope: ?*const PhaseScope = null,
    },
    join: struct {
        kind: JoinKind,
        left: *const Relation,
        right: *const Relation,
        condition: ?*const Scalar = null,
        /// Schema-bound keys, lowered to equality predicates and a merged
        /// projection by relation binding. Never combined with an ON clause.
        keys: union(enum) { none, using: []const []const u8, natural } = .none,
        using_alias: ?[]const u8 = null,
        /// Compiler-only left-domain demand. A masked LEFT LATERAL producer
        /// is not opened or evaluated for an undemanded row.
        demand: ?*const Scalar = null,
        /// Compiler-owned row assignment: zero rows produce SQL NULL cells;
        /// a second row is an error before any output from this producer.
        single_row: bool = false,
        /// Compiler-owned NULL-aware membership, not a SQL join condition.
        membership: ?struct { probes: []const *const Scalar, correlations: usize, alias: []const u8 } = null,
    },
};
pub const JoinKind = enum { inner, left, right, full, cross };
pub const Insert = struct {
    /// Target names are derived from the pinned relational declaration order.
    implicit_columns: bool = false,
    overriding: enum { none, system, user } = .none,
    alias: ?[]const u8 = null,
    conflict: ?Conflict = null,
    returning: ?[]const Projection = null,
    table: Name,
    columns: []const []const u8,
    rows: []const []const Value = &.{},
    /// Per-cell native DEFAULT markers for VALUES, including generated VALUES
    /// sources. Omitted cells are normalized with the rest of the row image.
    defaults: []const []const bool = &.{},
    source: ?*const Select = null,
    /// Original literal cells retained only when VALUES subqueries are lowered
    /// through the bounded INSERT-source path. Target binding applies the
    /// same assignment coercion as ordinary VALUES before set type inference.
    values_source_rows: []const []const Value = &.{},
    /// Aligned with rows/cells. Literal cells keep the direct binding path.
    expressions: []const []const ?*const Scalar = &.{},

    pub fn ignoresIdentity(self: Insert, column: @import("catalog.zig").Column) bool {
        return self.overriding == .user and if (column.sequence_default) |binding| binding.generation != .serial else false;
    }

    pub fn isDefault(self: Insert, row: usize, cell: usize) bool {
        return self.defaults.len != 0 and self.defaults[row][cell];
    }
};
pub const Conflict = struct {
    columns: []const []const u8,
    constraint_name: ?[]const u8 = null,
    expressions: []const *const Scalar = &.{},
    /// Optional predicate used to infer partial unique arbiters. It is distinct
    /// from the DO UPDATE predicate, which runs only after an arbiter conflict.
    arbiter_predicate: ?*const Scalar = null,
    assignments: []const Assignment = &.{},
    predicate: ?*const Scalar = null,
    /// Hidden INSERT-source outputs for scalar assignment subqueries. Each
    /// output is captured before conflict-owner reads and aligned by input row.
    capture_count: usize = 0,
    /// A direct scalar subquery evaluated only for an owner-selected update.
    deferred_count: usize = 0,
};
pub const Assignment = struct { field: []const u8, value: Value = .null, expression: ?*const Scalar = null, use_default: bool = false, capture_ordinal: ?usize = null, capture_span: usize = 0, capture_expression: ?*const Scalar = null, deferred_scalar: bool = false };
pub const Update = struct { table: Name, alias: ?[]const u8 = null, source: ?*const Relation = null, ctes: []const Cte = &.{}, assignments: []const Assignment, predicate: ?*const Predicate = null, returning: ?[]const Projection = null };
pub const Delete = struct { table: Name, alias: ?[]const u8 = null, source: ?*const Relation = null, ctes: []const Cte = &.{}, predicate: ?*const Predicate = null, returning: ?[]const Projection = null };
pub const Merge = struct {
    table: Name,
    alias: ?[]const u8 = null,
    source: *const Relation,
    ctes: []const Cte = &.{},
    condition: *const Scalar,
    arms: []const Arm,
    returning: ?[]const Projection = null,
    pub const Arm = struct {
        matched: bool,
        predicate: ?*const Scalar = null,
        action: Action,
        pub const Action = union(enum) {
            update: []const Assignment,
            delete,
            insert: struct { columns: []const []const u8, values: []const ?*const Scalar },
            nothing,
        };
    };
};
/// Array element identity belongs to the accompanying binding descriptor;
/// an array is never represented as a JSON column or an unknown NULL type.
pub fn scalarTypeOf(kind: @import("array/value.zig").ElementType) ColumnType {
    return switch (kind) {
        .text => .string,
        .uuid => .uuid,
        .int16, .int32, .int64 => .integer,
        .float32, .float64, .numeric => .number,
        .boolean => .boolean,
        .jsonb => .json,
    };
}

pub const ColumnType = enum { string, uuid, integer, number, boolean, datetime, json, array, numrange, daterange, tsrange, tstzrange, enumeration, bytea, void };
pub const ForeignKey = struct {
    not_valid: bool = false,
    name: []const u8,
    name_generated: bool = false,
    columns: []const []const u8,
    /// Unbound SQL identity. Qualification survives until native catalog binding.
    parent: Name,
    parent_columns: []const []const u8,
    on_delete: []const u8 = "no_action",
    on_update: []const u8 = "no_action",
    match: []const u8 = "simple",
    deferrable: bool = false,
    timing: []const u8 = "immediate",
};
pub const Column = struct {
    name: []const u8,
    type: ColumnType,
    /// Declaration spelling resolves once before schema lowering. Executable
    /// views borrow the statement preparation owner, never a catalog cache.
    named_type: ?Name = null,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_view: ?*const @import("../schema/domain_value.zig").View = null,
    /// Exact declared builtin identity, including an array's element width.
    /// Declared array dimensions are not PostgreSQL type identity and are not
    /// retained here. Durable schema admission must not infer this from rows.
    element_type: ?@import("array/value.zig").ElementType = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    nullable: bool = true,
    default_expression: ?*const Scalar = null,
    generated_expression: ?*const Scalar = null,
    sequence: ?@import("../system_catalog/column_sequences.zig").Creation = null,
    references: ?ForeignKey = null,
};
/// Native document schema declarations are deliberately separate from SQL row
/// columns: neither representation may silently discard the other's contract.
pub const DocumentTable = struct {
    default_type: ?[]const u8 = null,
    enforce_types: bool = false,
    schemas: []const struct { name: []const u8, schema_json: []const u8 },
};
/// LIKE copies declarations, never live index/counter/layout ownership.
pub const LikeOption = enum { comments, compression, constraints, defaults, generated, identity, indexes, statistics, storage };
pub const LikeOptions = packed struct {
    comments: bool = false,
    compression: bool = false,
    constraints: bool = false,
    defaults: bool = false,
    generated: bool = false,
    identity: bool = false,
    indexes: bool = false,
    statistics: bool = false,
    storage: bool = false,

    pub fn set(self: *@This(), option: LikeOption, include: bool) void {
        switch (option) {
            inline else => |tag| @field(self.*, @tagName(tag)) = include,
        }
    }
    pub fn setAll(self: *@This(), include: bool) void {
        const std = @import("std");
        inline for (comptime std.meta.tags(LikeOption)) |option| self.set(option, include);
    }
};
pub const LikeTable = struct { source: Name, column_offset: usize, options: LikeOptions = .{} };

pub const PartitionBound = union(enum) { minvalue, maxvalue, expression: *const Scalar };
pub const PartitionRange = struct { lower: PartitionBound, upper: PartitionBound };
pub const PartitionBy = struct { columns: []const []const u8 };
pub const PartitionOf = struct { parent: Name, bounds: PartitionRange };
pub const PartitionAlter = union(enum) {
    attach: struct { child: Name, bounds: PartitionRange },
    detach: Name,
};

pub const ManagedClusterEnrollment = struct {
    primary_policy: [16]u8,
    enrollment_id: [16]u8,
};
pub const ManagedEncryption = struct {
    relational: bool,
    grants_json: []const u8,
    cluster: ?ManagedClusterEnrollment = null,
};
pub const CreateTable = struct { partition_by: ?PartitionBy = null, partition_of: ?PartitionOf = null, table: Name, columns: []const Column, constraints: []const SchemaChange = &.{}, like_tables: []const LikeTable = &.{}, if_not_exists: bool = false, tablespace: ?[]const u8 = null, document: ?*const DocumentTable = null, managed_encryption: ?ManagedEncryption = null, persistence: RelationPopulation.Persistence = .permanent, on_commit: ?RelationPopulation.OnCommit = null };
pub const DropTable = struct { table: Name, if_exists: bool = false, cascade: bool = false };
/// Immutable SQL intent, not a catalog identity. OWNED BY names must bind to
/// stable relation/attribute IDs in the authoritative catalog transaction.
pub const SequenceOptions = struct {
    values: @import("../system_catalog/sequences.zig").Options = .{},
    data_type: ?Name = null,
    /// Quoted "integer" is a type name, not the INTEGER grammar alias.
    data_type_quoted: bool = false,
    cache: ?i64 = null,
    owned_by: union(enum) {
        unchanged,
        none,
        column: struct { table: Name, column: []const u8 },
    } = .unchanged,

    /// Only the transaction-pinned catalog resolver may supply owner IDs.
    /// Neither a name nor a column ordinal is an allocation credential.
    pub fn bind(self: SequenceOptions, resolved: struct {
        integer: ?@import("../system_catalog/sequences.zig").Integer = null,
        owner: ?@import("../system_catalog/sequences.zig").OwnedBy = null,
    }) !@import("../system_catalog/sequences.zig").Options {
        if (self.values.owned_by != .unchanged or self.values.integer != null or self.values.cache != null) return error.InvalidSequenceDefinition;
        if ((self.data_type != null) != (resolved.integer != null) or (self.data_type_quoted and self.data_type == null)) return error.InvalidSequenceDefinition;
        var options = self.values;
        options.integer = resolved.integer;
        // Value validation belongs after object lookup, not in the parser:
        // ALTER of a missing sequence must not become a CACHE-value error.
        if (self.cache) |count| options.cache = @import("std").math.cast(u64, count) orelse return error.InvalidSequenceDefinition;
        options.owned_by = switch (self.owned_by) {
            .unchanged => if (resolved.owner == null) .unchanged else return error.InvalidSequenceDefinition,
            .none => if (resolved.owner == null) .none else return error.InvalidSequenceDefinition,
            .column => .{ .column = resolved.owner orelse return error.InvalidSequenceDefinition },
        };
        if (resolved.owner) |owner| try owner.validate();
        return options;
    }
};
/// A source query and destination intent, never a published relation identity.
pub const RelationPopulation = struct {
    pub const Persistence = @import("../common/relation_persistence.zig").Kind;
    pub const OnCommit = @import("../common/relation_persistence.zig").OnCommit;
    operation: enum { create_table_as, select_into, create_materialized_view, refresh_materialized_view },
    name: Name,
    query: ?*const Select = null,
    /// Stored materialized-view definitions retain exact source query text.
    /// SELECT INTO has no durable query definition and uses its parsed AST.
    query_sql: ?[]const u8 = null,
    columns: []const []const u8 = &.{},
    persistence: Persistence = .permanent,
    on_commit: ?OnCommit = null,
    if_not_exists: bool = false,
    with_data: bool = true,
    concurrently: bool = false,
    tablespace: ?[]const u8 = null,
    pub fn materialized(self: @This()) bool {
        return self.operation == .create_materialized_view or self.operation == .refresh_materialized_view;
    }
    pub fn ddl(self: @This()) CatalogDdl {
        return .{ .kind = if (self.materialized()) .view else .table, .action = .populate, .name = self.name, .population = self };
    }
};

/// SQL maintenance intent. Physical execution is bound to a table generation
/// by the catalog adapter, never supplied by the SQL client.
pub const Maintenance = struct {
    operation: enum { vacuum, analyze, reindex, cluster },
    cluster_index: ?[]const u8 = null,
    full: bool = false,
    verbose: bool = false,
    analyze: bool = false,
    columns: []const []const u8 = &.{},
};

pub const Authorization = struct {
    pub const Grantee = union(enum) { public, role: []const u8 };
    operation: enum { grant, revoke, create_role, drop_role },
    scope: enum { roles, tables, all_tables, defaults } = .roles,
    privileges: []const @import("../system_catalog/privileges.zig").Privilege = &.{},
    all_privileges: bool = false,
    roles: []const []const u8 = &.{},
    grantees: []const Grantee = &.{},
    tables: []const Name = &.{},
    schemas: []const Name = &.{},
    default_owners: []const []const u8 = &.{},
    option: bool = false,
    option_only: bool = false,
    cascade: bool = false,
};

pub const DomainCheck = struct {
    name: ?[]const u8 = null,
    expression: *const Scalar,
    not_valid: bool = false,
};
pub const DomainDefinition = union(enum) {
    create: struct { base: Column, checks: []const DomainCheck },
    set_not_null: bool,
    set_default: ?*const Scalar,
    add_check: DomainCheck,
    validate_check: []const u8,
    drop_check: struct { name: []const u8, if_exists: bool = false, cascade: bool = false },
};

pub const NativeIndex = struct {
    pub const OperatorClass = @import("../system_catalog/native_indexes.zig").GinOperatorClass;
    field: []const u8,
    analyzer: []const u8 = "standard",
    method: enum { full_text, gin } = .full_text,
    operator_class: ?OperatorClass = null,
};

test {
    _ = @import("../system_catalog/domain.zig");
    _ = @import("native_collation.zig");
    _ = @import("collation_binding.zig");
    _ = @import("../common/sql_collation_layout.zig");
}

pub const CatalogDdl = struct {
    partition: ?PartitionAlter = null,
    collation_definition: ?struct { locale: []const u8, deterministic: bool = true } = null,
    kind: enum { database, namespace, tablespace, table, index, view, role, sequence, function, procedure, operator, aggregate, cast, named_type, extension, publication, subscription, collation },
    action: enum { create, drop, rename, set_tablespace, alter_schema, truncate, setting_default, comment, alter_sequence, populate, maintenance, security_label },
    name: Name,
    new_name: ?[]const u8 = null,
    tablespace: ?[]const u8 = null,
    location: ?[]const u8 = null,
    conditional: bool = false,
    schema_change: ?SchemaChange = null,
    truncate_tables: []const Name = &.{},
    restart_identity: bool = false,
    cascade: bool = false,
    force: bool = false,
    trigger: ?@import("trigger_definition.zig").Syntax = null,
    /// Index names are namespace relations, not names of their owning table.
    index_table: ?Name = null,
    native_index: ?NativeIndex = null,
    index_targets: []const Name = &.{},
    concurrently: bool = false,
    view_definition: ?ViewDefinition = null,
    setting_default: ?struct { name: []const u8, all: bool = false, database: ?[]const u8, value: ?Value } = null,
    authorization: ?Authorization = null,
    security_label: ?struct { provider: ?[]const u8, label: ?[]const u8 } = null,
    comment_value: ?[]const u8 = null,
    comment_column: ?[]const u8 = null,
    comment_object: ?@import("../system_catalog/object_annotations.zig").Key = null,
    /// Database-scoped package identity; schema selects the contained objects.
    extension_options: ?struct { schema: ?[]const u8 = null, version: ?[]const u8 = null } = null,
    sequence_options: ?SequenceOptions = null,
    sequence_targets: []const Name = &.{},
    population: ?RelationPopulation = null,
    materialized: bool = false,
    routine: ?RoutineDefinition = null,
    routine_signature: ?[]const RoutineDefinition.Type = null,
    operator_function: ?Name = null,
    replication: ?@import("replication_ddl.zig").Syntax = null,
    maintenance: ?Maintenance = null,
    named_type_kind: enum { enumeration, domain } = .enumeration,
    domain_definition: ?DomainDefinition = null,
    enum_definition: ?union(enum) {
        create: []const []const u8,
        add: struct { label: []const u8, placement: @import("../system_catalog/named_types.zig").Placement = .end, if_not_exists: bool = false },
    } = null,
    cast_definition: ?struct {
        source: RoutineDefinition.Type,
        target: RoutineDefinition.Type,
        function: ?Name = null,
        context: @import("../system_catalog/casts.zig").Context = .explicit,
        method: enum { function, inout, binary } = .function,
    } = null,
    aggregate_definition: ?struct {
        state: RoutineDefinition.Type,
        transition: Name,
        final: ?Name = null,
        initial: ?[]const u8 = null,
        replace: bool = false,
    } = null,
};
/// A typed SQL declaration, owned by the compiled request. Durable publication
/// supplies catalog/owner identities independently of this syntax tree.
pub const RoutineDefinition = struct {
    pub const Type = struct {
        kind: ColumnType,
        element_type: ?@import("array/value.zig").ElementType = null,
        temporal_kind: ?@import("temporal/value.zig").Kind = null,
    };
    pub const Argument = struct { name: ?[]const u8 = null, type: Type };
    arguments: []const Argument,
    result: ?Type = null,
    returns_trigger: bool = false,
    language: enum { sql, plpgsql } = .sql,
    body: ?[]const u8,
    planner_support: ?Name = null,
    replace: bool = false,
    strict: bool = false,
    volatility: enum { immutable, stable, @"volatile" } = .@"volatile",
};
/// Compiler-owned view intent. The parsed query is reused for semantic
/// preparation; retained text is for durable definition/rebinding, not execution.
pub const ViewDefinition = struct {
    query: *const Select,
    query_sql: []const u8,
    columns: []const []const u8 = &.{},
    replace: bool = false,
    security_invoker: bool = false,
    security_barrier: bool = false,
};
pub const SchemaChange = union(enum) {
    drop_constraint: []const u8,
    rename_constraint: struct { name: []const u8, new_name: []const u8 },
    validate_constraint: []const u8,
    add_unique: struct { name: []const u8, columns: []const []const u8, without_overlaps_column: ?[]const u8 = null, include_columns: []const []const u8 = &.{}, name_generated: bool = false, primary: bool = false, deferrable: bool = false, timing: []const u8 = "immediate", nulls_not_distinct: bool = false },
    add_check: struct { name: []const u8, expression: *const Scalar, name_generated: bool = false, not_valid: bool = false },
    add_foreign_key: ForeignKey,
    create_index: struct { name: []const u8, keys: []const Order, include_columns: []const []const u8 = &.{}, unique: bool = false, predicate: ?*const Scalar = null, nulls_not_distinct: bool = false },
    drop_index: []const u8,
    add_column: Column,
    drop_column: []const u8,
    rename_column: struct { name: []const u8, new_name: []const u8 },
    set_default: struct { column: []const u8, expression: *const Scalar },
    drop_default: []const u8,
    set_nullability: struct { column: []const u8, nullable: bool },
    set_type: struct { column: Column, using: *const Scalar },

    /// Provenance is internal compiler data, never inferred from the spelling
    /// of an identifier or persisted as an editable public-schema attribute.
    replica_identity: enum { default, full },

    pub fn generatedConstraintName(self: SchemaChange) ?[]const u8 {
        return switch (self) {
            .add_unique => |rule| if (rule.name_generated) rule.name else null,
            .add_check => |rule| if (rule.name_generated) rule.name else null,
            .add_foreign_key => |rule| if (rule.name_generated) rule.name else null,
            .add_column => |column| if (column.references) |rule| (if (rule.name_generated) rule.name else null) else null,
            else => null,
        };
    }
};
pub const PolicyDdl = struct {
    /// SET TENANT KEY installs and publishes the restrictive policy together.
    tenant_key: ?[]const u8 = null,
    for_migration: bool = false,
    action: enum { create, alter, drop, enable, disable },
    name: []const u8,
    table: Name,
    if_exists: bool = false,
    command: enum { all, select, insert, update, delete } = .all,
    roles: []const []const u8 = &.{},
    role_targets: []const Authorization.Grantee = &.{},
    roles_specified: bool = false,
    permissive: bool = true,
    using: ?*const Scalar = null,
    using_specified: bool = false,
    with_check: ?*const Scalar = null,
    check_specified: bool = false,
};
pub const CopyOptions = struct {
    format: enum { text, csv, binary } = .text,
    delimiter: ?u8 = null,
    null_string: ?[]const u8 = null,
    quote: ?u8 = null,
    escape: ?u8 = null,
    freeze: bool = false,
    header: bool = false,
    header_match: bool = false,
    force_null_all: bool = false,
    force_not_null_all: bool = false,
    force_null_columns: []const []const u8 = &.{},
    force_not_null_columns: []const []const u8 = &.{},
    default_string: ?[]const u8 = null,
    on_error: enum { stop, ignore } = .stop,
    reject_limit: ?u64 = null,
    log_verbosity: enum { default, verbose, silent } = .default,
    force_quote_all: bool = false,
    force_quote_columns: []const []const u8 = &.{},

    /// Leaky clone into the caller's description/portal arena. Plan-cache
    /// leases need not outlive Parse/Describe results.
    pub fn clone(self: @This(), allocator: @import("std").mem.Allocator) !@This() {
        var result = self;
        if (self.null_string) |text| result.null_string = try allocator.dupe(u8, text);
        const columns = try allocator.alloc([]const u8, self.force_quote_columns.len);
        for (columns, self.force_quote_columns) |*out, column| out.* = try allocator.dupe(u8, column);
        result.force_quote_columns = columns;
        inline for (.{ "force_null_columns", "force_not_null_columns" }) |field| {
            const names = try allocator.alloc([]const u8, @field(self, field).len);
            for (names, @field(self, field)) |*out, name| out.* = try allocator.dupe(u8, name);
            @field(result, field) = names;
        }
        if (self.default_string) |text| result.default_string = try allocator.dupe(u8, text);
        return result;
    }

    pub fn delimiterByte(self: @This()) u8 {
        return self.delimiter orelse if (self.format == .csv) ',' else '\t';
    }
    pub fn nullBytes(self: @This()) []const u8 {
        return self.null_string orelse if (self.format == .csv) "" else "\\N";
    }
    pub fn quoteByte(self: @This()) u8 {
        return self.quote orelse '"';
    }
    pub fn escapeByte(self: @This()) u8 {
        return self.escape orelse self.quoteByte();
    }
    pub fn validate(self: @This()) !void {
        const std = @import("std");
        if (self.format == .binary and (self.delimiter != null or self.null_string != null or self.header or self.quote != null or self.escape != null or self.force_quote_all or self.force_quote_columns.len != 0)) return error.SqlInvalidParameterValue;
        if (self.format != .csv and (self.quote != null or self.escape != null or self.force_quote_all or self.force_quote_columns.len != 0)) return error.SqlInvalidParameterValue;
        if (self.format == .binary and (self.header_match or self.default_string != null or self.on_error != .stop)) return error.InvalidSqlSyntax;
        if (self.format != .csv and (self.force_null_all or self.force_not_null_all or self.force_null_columns.len != 0 or self.force_not_null_columns.len != 0)) return error.UnsupportedSqlShape;
        if (self.reject_limit) |limit| if (limit == 0 or self.on_error != .ignore) return error.SqlInvalidParameterValue;
        if (self.default_string) |marker| {
            if (std.mem.eql(u8, marker, self.nullBytes())) return error.UnsupportedSqlShape;
            if (marker.len > 1024 or std.mem.indexOfAny(u8, marker, "\x00\n\r") != null or !std.unicode.utf8ValidateSlice(marker)) return error.SqlInvalidParameterValue;
            if (std.mem.indexOfScalar(u8, marker, self.delimiterByte()) != null or (self.format == .csv and std.mem.indexOfScalar(u8, marker, self.quoteByte()) != null)) return error.SqlInvalidParameterValue;
        }
        const delimiter = self.delimiterByte();
        if (delimiter == 0 or delimiter >= 128 or delimiter == '\n' or delimiter == '\r') return error.SqlInvalidParameterValue;
        if (self.format == .text and (delimiter == '\\' or delimiter == '.' or std.ascii.isDigit(delimiter) or std.ascii.isLower(delimiter))) return error.SqlInvalidParameterValue;
        if (self.quoteByte() == 0 or self.quoteByte() >= 128 or self.escapeByte() == 0 or self.escapeByte() >= 128 or (self.format == .csv and delimiter == self.quoteByte())) return error.SqlInvalidParameterValue;
        const nulls = self.nullBytes();
        if (nulls.len > 1024 or std.mem.indexOfAny(u8, nulls, "\x00\n\r") != null or !std.unicode.utf8ValidateSlice(nulls)) return error.SqlInvalidParameterValue;
        if (std.mem.indexOfScalar(u8, nulls, delimiter) != null) return error.SqlInvalidParameterValue;
        if (self.format == .csv and std.mem.indexOfScalar(u8, nulls, self.quoteByte()) != null) return error.SqlInvalidParameterValue;
    }
};

pub const Begin = struct {
    isolation: @import("session.zig").Isolation = .read_committed,
    mode: @import("session.zig").ReadMode = .read_write,
    isolation_specified: bool = false,
    mode_specified: bool = false,
    deferrable: ?bool = null,
    syntax: enum { begin, start_transaction } = .begin,

    pub fn options(self: Begin) @import("session.zig").Begin {
        return .{ .isolation = self.isolation, .mode = self.mode, .deferrable = self.deferrable orelse false };
    }

    pub fn commandTag(self: Begin) []const u8 {
        return switch (self.syntax) {
            .begin => "BEGIN",
            .start_transaction => "START TRANSACTION",
        };
    }
};

/// Execution options are independent: per-node timing, total summary time,
/// planner estimates and measured buffer work must not imply each other.
pub const Explain = struct {
    statement: *const Statement,
    format: enum { text, json } = .text,
    verbose: bool = false,
    analyze: bool = false,
    costs: bool = true,
    buffers: ?bool = null,
    timing: ?bool = null,
    summary: ?bool = null,
    settings: bool = false,
    wal: bool = false,
    pub fn timingEnabled(self: Explain) bool {
        return self.timing orelse self.analyze;
    }
    pub fn summaryEnabled(self: Explain) bool {
        return self.summary orelse self.analyze;
    }
    pub fn buffersEnabled(self: Explain) bool {
        return self.buffers orelse self.analyze;
    }
    pub fn validate(self: Explain) !void {
        if (!self.analyze and (self.wal or self.timingEnabled())) return error.SqlInvalidParameterValue;
    }
};

pub const PreparedTransaction = struct { action: enum { prepare, commit, rollback }, gid: []const u8 };

/// One immutable statement-level WITH graph. Read-only WITH keeps Select.ctes;
/// only graphs containing mutation producers use this boundary. Query bodies
/// stay Select-sized so ordinary WITH does not acquire Statement allocations.
pub const StatementCte = struct {
    name: []const u8,
    columns: []const []const u8 = &.{},
    materialization: Cte.Materialization = .automatic,
    body: union(enum) { query: *const Select, mutation: *const Statement },
};
pub const EffectBlock = struct {
    definitions: []const StatementCte,
    statement: *const Statement,
    recursive: bool = false,
};

pub const notifications = @import("notification.zig");

pub const CopyTarget = union(enum) { file: []const u8, program: []const u8 };

pub const Statement = union(enum) {
    notification: notifications.Command,
    effect_block: EffectBlock,
    /// Read plan plus output contract. Ordinary execute must never silently
    /// expose this as SELECT; the COPY-capable stream owns protocol framing.
    copy_to: struct { query: *const Select, options: CopyOptions, implicit_columns: bool = false, target: ?CopyTarget = null },
    /// Input belongs to a transactional client stream, never ordinary execute.
    copy_from: struct { table: Name, columns: []const []const u8, options: CopyOptions, predicate: ?*const Predicate = null, target: ?CopyTarget = null },
    explain: Explain,
    select: Select,
    lock_table: TableLock,
    insert: Insert,
    update: Update,
    delete: Delete,
    merge: Merge,
    create_table: CreateTable,
    drop_table: DropTable,
    catalog_ddl: CatalogDdl,
    policy_ddl: PolicyDdl,
    begin: Begin,
    commit,
    rollback,
    savepoint: []const u8,
    rollback_to_savepoint: []const u8,
    release_savepoint: []const u8,
    set_constraints: struct { names: []const []const u8, deferred: bool },
    set_transaction: @import("session.zig").Characteristics,
    prepared_transaction: PreparedTransaction,
    call: struct { name: Name, arguments: []const *const Scalar },

    /// Shared by HTTP and pgwire admission. COPY streams own their separate
    /// writer admission; writable WITH always reserves the mutation lane.
    pub fn requiresWriteAdmission(self: Statement) bool {
        return switch (self) {
            .select => |query| query.locking != null,
            .explain, .copy_to, .copy_from => false,
            .lock_table, .notification => true,
            .effect_block, .call, .insert, .update, .delete, .merge, .create_table, .drop_table, .catalog_ddl, .policy_ddl, .begin, .commit, .rollback, .savepoint, .rollback_to_savepoint, .release_savepoint, .set_constraints, .set_transaction, .prepared_transaction => true,
        };
    }
};

/// Only target postimages need a reserved write stamp. DELETE retains its
/// captured preimage; SELECT and literal strings never start a transaction.
pub fn returningWriteVersion(statement: Statement) bool {
    if (statement == .effect_block) {
        for (statement.effect_block.definitions) |definition| switch (definition.body) {
            .query => {},
            .mutation => |mutation| if (returningWriteVersion(mutation.*)) return true,
        };
        return returningWriteVersion(statement.effect_block.statement.*);
    }
    const projections = switch (statement) {
        .insert => |v| v.returning,
        .update => |v| v.returning,
        .merge => |v| v.returning,
        else => return false,
    } orelse return false;
    for (projections) |projection| {
        if (projection.expression) |expression| {
            if (versionExpression(expression)) return true;
        } else if (!projection.wildcard and versionName(projection.field)) return true;
    }
    return false;
}

fn versionName(name: []const u8) bool {
    const std = @import("std");
    return std.mem.eql(u8, name, "_version") or std.mem.endsWith(u8, name, "\x00_version");
}

fn versionExpression(expression: *const Scalar) bool {
    return switch (expression.*) {
        .literal => false,
        .column => |name| versionName(name),
        .cast => |v| versionExpression(v.operand),
        .unary => |v| versionExpression(v.operand),
        .binary => |v| versionExpression(v.left) or versionExpression(v.right),
        .call => |v| blk: {
            for (v.args) |arg| if (versionExpression(arg)) break :blk true;
            if (v.filter) |filter| if (versionExpression(filter)) break :blk true;
            // Scalar subqueries own captured read versions, not target images.
            break :blk false;
        },
        .case_when => |v| blk: {
            for (v.branches) |branch| if (versionExpression(branch.condition) or versionExpression(branch.value)) break :blk true;
            break :blk if (v.otherwise) |other| versionExpression(other) else false;
        },
        .in_list => |v| blk: {
            if (versionExpression(v.operand)) break :blk true;
            for (v.values) |item| if (versionExpression(item)) break :blk true;
            break :blk false;
        },
    };
}
