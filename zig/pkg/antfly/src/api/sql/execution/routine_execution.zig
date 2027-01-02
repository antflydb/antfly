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

//! Statement-owned native SQL callables. Metadata and body preparation are
//! bounded admission work; row execution retains only typed immutable programs.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const native = catalog.routines;
const routines = @import("../../../system_catalog/routines.zig");
const execution = @import("execution.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const domain = local.system_catalog_domain;
const A = std.mem.Allocator;

pub fn snapshot(root: *execution.Adapter, a: A, request: routines.SnapshotRequest) !routines.Snapshot {
    try root.context.ensureActive();
    if (root.server.cfg.auth_enabled and root.identity.* == null) return error.Forbidden;
    if (!root.server.source.supports(.sql_routines)) return error.UnsupportedSqlExecution;
    var context = root.context;
    context.setting_admin = true;
    const bytes = try root.server.source.systemCatalog(a, context, .{ .sql_routine_snapshot = request });
    defer a.free(bytes);
    const result = try record_reader.parseFromSliceLeaky(routines.Snapshot, a, bytes, .{ .allocate = .alloc_always });
    try result.validate(request);
    return result;
}

pub fn targets(root: *execution.Adapter, a: A, input: local.sql_ast.Name) ![]const domain.Target {
    const path = root.ddl_search_path;
    const unqualified = input.database == null and input.namespace == null and path != null;
    const capacity: usize = if (unqualified) path.?.len else 1;
    var result: std.ArrayList(domain.Target) = .empty;
    for (0..capacity) |i| {
        const target: domain.Target = .{ .database = input.database orelse root.database, .namespace = if (unqualified) path.?.entries[i].slice() else input.namespace orelse root.namespace, .table = input.table };
        try target.validate();
        if (!try @import("../catalog/catalog_auth.zig").namespaceUsage(root.identity.*, a, target)) {
            if (!unqualified) return error.Forbidden;
            continue;
        }
        try result.append(a, target);
    }
    if (result.items.len == 0) return error.SqlUndefinedFunction;
    return result.toOwnedSlice(a);
}

pub const Owner = struct {
    const Identity = struct { id: u64, generation: u32 };
    control: A,
    lease: local.sql_runtime.Result.ExecutionLease,
    root: *execution.Adapter,
    memory: local.sql_runtime.MemoryOwner,
    budget: local.sql_memory_budget,
    arena: std.heap.ArenaAllocator,
    names: std.StringHashMapUnmanaged(*const native.bindings.Resolved) = .empty,
    bodies: std.AutoHashMapUnmanaged(Identity, *const native.bindings.Resolved) = .empty,
    procedure_names: std.StringHashMapUnmanaged(*native.procedures.Resolved) = .empty,
    aggregate_names: std.StringHashMapUnmanaged(?*const native.bindings.Aggregate) = .empty,
    cast_cuts: std.StringHashMapUnmanaged(@import("../../../system_catalog/casts.zig").Snapshot) = .empty,
    cast_functions: std.StringHashMapUnmanaged(*const native.bindings.Resolved) = .empty,
    declaration_cuts: std.StringHashMapUnmanaged(routines.Snapshot) = .empty,
    settings: ?local.sql_setting_catalog.View = null,
    depth: usize = 0,
    wasm_modules: std.ArrayListUnmanaged(*WasmModule) = .empty,
    /// Preparation-only observation of the actual pinned callable declarations.
    /// The observer cannot resolve or execute anything at the row receiver.
    capture_observer: ?struct { ptr: *anyopaque, observe: *const fn (*anyopaque, routines.Snapshot, routines.Snapshot.Found, ?[]const u8) anyerror!void } = null,

    pub fn create(root: *execution.Adapter) !*Owner {
        const control = root.server.alloc;
        const self = try control.create(Owner);
        errdefer control.destroy(self);
        const memory = try @import("memory_owner.zig").create(control, control, root.server.shared_resource_manager orelse &root.server.local_resource_manager);
        errdefer memory.deinit();
        self.* = .{ .control = control, .lease = .{ .ptr = self, .release = release }, .root = root, .memory = memory, .budget = .{ .backing = memory.allocator, .limit = native.preparation_bytes, .pressure = memory.pressure }, .arena = undefined };
        self.arena = .init(self.budget.allocator());
        return self;
    }
    pub fn release(raw: *anyopaque) void {
        (@as(*Owner, @ptrCast(@alignCast(raw)))).deinit();
    }
    pub fn deinit(self: *Owner) void {
        const control = self.control;
        self.deinitWasmModules();
        if (self.settings) |*settings| settings.deinit();
        self.arena.deinit();
        self.memory.deinit();
        control.destroy(self);
    }
    fn captureSettings(self: *Owner, a: A) !void {
        if (self.settings == null) if (self.root.settingCapture()) |settings_capture| {
            self.settings = try local.sql_setting_catalog.View.capture(a, settings_capture.owner, settings_capture.scope, settings_capture.overlay);
            try self.settings.?.pinSqlUser(settings_capture.sql_user);
        };
    }
    fn resolver(self: *Owner) native.bindings.Resolver {
        return self.resolverFor(false);
    }
    fn resolverFor(self: *Owner, dynamic: bool) native.bindings.Resolver {
        return .{ .ptr = self, .resolve = if (dynamic) dynamicResolve else resolve, .resolve_operator = if (dynamic) resolveDynamicOperator else resolveOperator, .resolve_aggregate = resolveAggregate, .resolve_cast = if (dynamic) resolveDynamicCast else resolveCast, .resolve_reference = if (dynamic) resolveDynamicReference else resolveReference };
    }
    fn resolveCast(raw: *anyopaque, _: A, source: local.sql_scalar.Type, target: local.sql_scalar.Type, context: catalog.casts.Context) anyerror!?*const native.bindings.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookupCast(source, target, context, false, true);
    }
    fn resolveDynamicCast(raw: *anyopaque, _: A, source: local.sql_scalar.Type, target: local.sql_scalar.Type, context: catalog.casts.Context) anyerror!?*const native.bindings.Resolved {
        return (@as(*Owner, @ptrCast(@alignCast(raw)))).lookupCast(source, target, context, true, true);
    }
    fn lookupCast(self: *Owner, source: local.sql_scalar.Type, target: local.sql_scalar.Type, context: catalog.casts.Context, dynamic: bool, execute: bool) !?*const native.bindings.Resolved {
        if (!self.root.server.source.supports(.sql_casts)) return null;
        const casts = @import("../../../system_catalog/casts.zig");
        const Binding = @import("../session/prepared.zig").Binding;
        try self.root.context.ensureActive();
        if (self.root.server.cfg.auth_enabled and self.root.identity.* == null) return error.Forbidden;
        const pair: catalog.casts.Pair = .{
            .source = try native.storageType(.{ .kind = source.kind orelse return null, .element_type = source.element_type, .temporal_kind = source.temporal_kind }),
            .target = try native.storageType(.{ .kind = target.kind orelse return null, .element_type = target.element_type, .temporal_kind = target.temporal_kind }),
        };
        // Immutable builtin objects cannot be overridden by CREATE CAST.
        // Their ordinary conversions need neither metadata nor a manifest.
        if (catalog.builtin_casts.exists(pair)) return null;
        const a = self.arena.allocator();
        const key = try std.fmt.allocPrint(a, "{d}:{s}", .{ @intFromBool(dynamic), try pair.keyAlloc(a) });
        const cut = self.cast_cuts.get(key) orelse captured: {
            if (self.cast_cuts.count() >= 128) return error.SqlProgramLimitExceeded;
            const request: casts.SnapshotRequest = .{ .database = self.root.database, .pair = pair, .expected_revision = self.root.revision };
            var private = self.root.context;
            private.setting_admin = true;
            const bytes = try self.root.server.source.systemCatalog(a, private, .{ .sql_cast_snapshot = request });
            defer a.free(bytes);
            const snapshot_ = try record_reader.parseFromSliceLeaky(casts.Snapshot, a, bytes, .{ .allocate = .alloc_always });
            try snapshot_.validate(request);
            self.root.revision = snapshot_.revision;
            const manifest = try Binding.fromCast(a, self.root.database, snapshot_, pair);
            if (!dynamic) if (self.root.prepared_bindings) |bindings| try Binding.verifyCast(bindings, manifest);
            if (!dynamic) if (self.root.collect_prepared_bindings) |bindings| {
                if (bindings.items.len >= 64) return error.SqlProgramLimitExceeded;
                try bindings.append(a, manifest);
            };
            try self.cast_cuts.put(a, key, snapshot_);
            break :captured snapshot_;
        };
        const record = cut.record orelse return null;
        if (!execute) return error.UnsupportedSqlShape;
        if (!record.definition.context.allows(context)) return if (context == .assignment) error.SqlAssignmentTypeMismatch else error.SqlCannotCoerce;
        if (self.cast_functions.get(key)) |ready| return ready;
        var scratch: [3]catalog.casts.Type = undefined;
        const use = record.definition.functionUse(&scratch);
        const arguments = try a.alloc(native.bindings.Argument, use.arguments.len);
        for (use.arguments, arguments) |kind, *argument| argument.* = .{ .type = native.runtimeType(kind) };
        const ready = try self.lookupReference(use.reference, arguments, dynamic);
        try self.cast_functions.put(a, key, ready);
        return ready;
    }
    fn resolveAggregate(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!?*const native.bindings.Aggregate {
        const self: *Owner = @ptrCast(@alignCast(raw));
        try self.root.context.ensureActive();
        const a = self.arena.allocator();
        const key = try std.json.Stringify.valueAlloc(a, .{ .name = name, .arguments = arguments }, .{});
        if (self.aggregate_names.get(key)) |ready| return ready;
        if (self.aggregate_names.count() >= 128) return error.SqlProgramLimitExceeded;
        // Prepared scalar functions already have a different captured kind.
        // Classification must not turn their valid manifest into an absent
        // aggregate witness or re-resolve their function identity by name.
        if (self.root.prepared_bindings) |manifests| {
            const plain = if (std.mem.lastIndexOfScalar(u8, name, 0)) |separator| name[separator + 1 ..] else name;
            var aggregate = false;
            var function = false;
            for (manifests) |manifest| if (std.mem.eql(u8, manifest.name, plain)) {
                aggregate = aggregate or manifest.kind == .aggregate;
                function = function or manifest.kind == .function;
            };
            if (function and !aggregate) {
                try self.aggregate_names.put(a, key, null);
                return null;
            }
        }
        const record = self.capture(name, arguments, .aggregate, false) catch |err| {
            if (err == error.SqlUndefinedFunction or err == error.SqlWrongObjectType) {
                try self.aggregate_names.put(a, key, null);
                return null;
            }
            return err;
        };
        const ready = try native.prepareAggregate(a, record, self.resolver());
        try self.aggregate_names.put(a, key, ready);
        return ready;
    }
    fn resolveOperator(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookupKind(name, arguments, .operator, false);
    }
    fn resolveDynamicOperator(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookupKind(name, arguments, .operator, true);
    }
    fn resolveReference(raw: *anyopaque, _: A, reference: routines.records.FunctionReference, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        return (@as(*Owner, @ptrCast(@alignCast(raw)))).lookupReference(reference, arguments, false);
    }
    fn resolveDynamicReference(raw: *anyopaque, _: A, reference: routines.records.FunctionReference, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        return (@as(*Owner, @ptrCast(@alignCast(raw)))).lookupReference(reference, arguments, true);
    }
    pub fn triggerEnvironment(self: *Owner) !struct { resolver: native.bindings.Resolver, settings: ?*const local.sql_setting_catalog.View } {
        try self.captureSettings(self.arena.allocator());
        return .{ .resolver = self.resolverFor(true), .settings = if (self.settings) |*settings| settings else null };
    }
    fn retainManifest(self: *Owner, a: A, cut: routines.Snapshot, found: routines.Snapshot.Found, dynamic: bool, lookup_name: ?[]const u8) !void {
        if (self.capture_observer) |observer| try observer.observe(observer.ptr, cut, found, lookup_name);
        const Binding = @import("../session/prepared.zig").Binding;
        var manifest = try Binding.fromRoutine(a, cut.scopes[found.scope].target, found.record, cut.incarnation, cut.revision);
        manifest.routine_namespace_id = cut.scopes[found.scope].namespace_id;
        manifest.routine_lookup = lookup_name;
        if (!dynamic) if (self.root.prepared_bindings) |bindings| try Binding.verifyRoutine(bindings, manifest);
        if (!dynamic) if (self.root.collect_prepared_bindings) |bindings| {
            for (bindings.items) |entry| if (entry.kind == manifest.kind and entry.id == manifest.id and (lookup_name == null or (entry.routine_lookup != null and std.mem.eql(u8, entry.routine_lookup.?, lookup_name.?)))) {
                try Binding.verifyRoutine(&.{entry}, manifest);
                return;
            };
            if (bindings.items.len >= 64) return error.SqlProgramLimitExceeded;
            try bindings.append(a, manifest);
        };
    }
    fn lookupReference(self: *Owner, reference: routines.records.FunctionReference, arguments: []const native.bindings.Argument, dynamic: bool) !*const native.bindings.Resolved {
        const a = self.arena.allocator();
        const cut = try snapshot(self.root, a, .{ .targets = &.{}, .reference = reference, .expected_revision = self.root.revision });
        const found = cut.found orelse return error.CatalogGenerationChanged;
        const target = cut.scopes[found.scope].target;
        if (!try @import("../catalog/catalog_auth.zig").namespaceUsage(self.root.identity.*, a, target)) return error.Forbidden;
        if (found.record.kind != .function or found.record.id != reference.id or found.record.definition.arguments.len != arguments.len) return error.CatalogGenerationChanged;
        if (self.root.server.cfg.auth_enabled and found.record.definition.owner == .auth_disabled) return error.Forbidden;
        self.root.revision = cut.revision;
        try self.retainManifest(a, cut, found, dynamic, null);
        const identity: Identity = .{ .id = found.record.id, .generation = found.record.generation };
        if (self.bodies.get(identity)) |ready| return ready;
        if (self.depth >= 32) return error.SqlProgramLimitExceeded;
        self.depth += 1;
        defer self.depth -= 1;
        try self.captureSettings(a);
        const ready = try self.prepareBody(found.record, dynamic);
        try self.bodies.put(a, identity, ready);
        return ready;
    }
    fn resolve(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookup(name, arguments, false) catch |err| {
            if (err == error.OutOfMemory and self.budget.exhausted) return error.SqlWorkingMemoryLimitExceeded;
            return self.memory.mapError(err);
        };
    }
    fn capture(self: *Owner, name: []const u8, arguments: []const native.bindings.Argument, routine_kind: routines.records.Kind, dynamic: bool) !routines.records.Record {
        const a = self.arena.allocator();
        var parts = std.mem.splitScalar(u8, name, 0);
        const first = parts.next() orelse return error.SqlUndefinedFunction;
        const second = parts.next();
        const third = parts.next();
        if (parts.next() != null) return error.SqlUndefinedFunction;
        const reference: local.sql_ast.Name = if (third) |last| .{ .database = first, .namespace = second.?, .table = last } else if (second) |last| .{ .namespace = first, .table = last } else .{ .table = first };
        const inputs = try a.alloc(routines.records.Input, arguments.len);
        for (arguments, inputs) |argument, *input| {
            input.* = .{ .unknown_literal = argument.unknown_literal };
            if (argument.type.kind) |kind| input.type = try native.storageType(.{ .kind = kind, .element_type = argument.type.element_type, .temporal_kind = argument.type.temporal_kind });
        }
        var pinned: ?@import("../session/prepared.zig").Binding = null;
        if (!dynamic) if (self.root.prepared_bindings) |manifests| {
            var candidates: std.ArrayList(routines.records.Header) = .empty;
            for (manifests) |manifest| {
                const family = if (routine_kind == .operator) manifest.kind == .operator else manifest.kind == .function or manifest.kind == .procedure or manifest.kind == .aggregate;
                if (!family or manifest.routine_lookup == null or !std.mem.eql(u8, manifest.routine_lookup.?, name)) continue;
                try candidates.append(a, .{ .id = manifest.id, .signature = manifest.routine_signature orelse return error.CatalogGenerationChanged });
            }
            const selected = (try routines.records.choose(a, candidates.items, inputs)) orelse return error.CatalogGenerationChanged;
            for (manifests) |manifest| if (manifest.id == selected.id and manifest.routine_lookup != null and std.mem.eql(u8, manifest.routine_lookup.?, name)) {
                pinned = manifest;
                break;
            };
        };
        const scope: []const domain.Target = if (pinned != null) &.{} else try targets(self.root, a, reference);
        const request: routines.SnapshotRequest = if (pinned) |manifest| .{ .targets = &.{}, .reference = .{ .database = manifest.database, .namespace = manifest.namespace, .name = manifest.name, .namespace_id = manifest.routine_namespace_id orelse return error.CatalogGenerationChanged, .id = manifest.id }, .kind = std.meta.stringToEnum(routines.records.Kind, @tagName(manifest.kind)).?, .expected_revision = self.root.revision } else .{ .targets = scope, .arguments = inputs, .expected_revision = self.root.revision, .kind = if (routine_kind == .operator) .operator else null };
        // Function/aggregate classification and body binding share one pinned
        // declaration. Do not transfer/parse a large body twice or select the
        // callable kind at one revision and execute it at another.
        const declaration_key = try std.json.Stringify.valueAlloc(a, .{ .targets = scope, .reference = request.reference, .signature = request.signature, .arguments = request.arguments, .operator = routine_kind == .operator, .dynamic = dynamic }, .{});
        const cut = self.declaration_cuts.get(declaration_key) orelse fresh: {
            if (self.declaration_cuts.count() >= 512) return error.SqlProgramLimitExceeded;
            const captured = try snapshot(self.root, a, request);
            try self.declaration_cuts.put(a, declaration_key, captured);
            break :fresh captured;
        };
        self.root.revision = cut.revision;
        const found = cut.found orelse return if (routine_kind == .procedure) error.SqlUndefinedProcedure else if (routine_kind == .operator) error.SqlUndefinedOperator else error.SqlUndefinedFunction;
        if (pinned != null and !try @import("../catalog/catalog_auth.zig").namespaceUsage(self.root.identity.*, a, cut.scopes[found.scope].target)) return error.Forbidden;
        if (found.record.kind != routine_kind) return error.SqlWrongObjectType;
        if (self.root.server.cfg.auth_enabled and found.record.definition.owner == .auth_disabled) return error.Forbidden;
        try self.retainManifest(a, cut, found, dynamic, name);
        return found.record;
    }
    fn dynamicResolve(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookup(name, arguments, true) catch |err| {
            if (err == error.OutOfMemory and self.budget.exhausted) return error.SqlWorkingMemoryLimitExceeded;
            return self.memory.mapError(err);
        };
    }
    fn resolveProcedure(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) anyerror!*native.procedures.Resolved {
        const self: *Owner = @ptrCast(@alignCast(raw));
        return self.lookupProcedure(name, arguments) catch |err| {
            if (err == error.OutOfMemory and self.budget.exhausted) return error.SqlWorkingMemoryLimitExceeded;
            return self.memory.mapError(err);
        };
    }
    fn lookupProcedure(self: *Owner, name: []const u8, arguments: []const native.bindings.Argument) !*native.procedures.Resolved {
        const a = self.arena.allocator();
        try self.root.context.ensureActive();
        const key = try std.json.Stringify.valueAlloc(a, .{ .name = name, .arguments = arguments }, .{});
        if (self.procedure_names.get(key)) |ready| return ready;
        if (self.procedure_names.count() >= 128) return error.SqlProgramLimitExceeded;
        const record = try self.capture(name, arguments, .procedure, false);
        try self.captureSettings(a);
        const backend = self.root.backend();
        const ready = try native.procedures.prepare(a, record, self.resolverFor(true), backend.sequence_resolver, if (self.settings) |*settings| settings else null);
        try self.procedure_names.put(a, key, ready);
        return ready;
    }
    fn lookup(self: *Owner, name: []const u8, arguments: []const native.bindings.Argument, dynamic: bool) !*const native.bindings.Resolved {
        return self.lookupKind(name, arguments, .function, dynamic);
    }
    const WasmModule = struct {
        runtime: @import("../../../extensions/wasmtime_runtime.zig").PreparedSql,
        reservation: local.storage_resource_manager.Reservation,
        binding: routines.records.WasmBinding,
        fn matches(self: *const @This(), binding: routines.records.WasmBinding) bool {
            return std.mem.eql(u8, &self.binding.package_digest, &binding.package_digest) and
                std.mem.eql(u8, &self.binding.artifact_digest, &binding.artifact_digest) and
                std.mem.eql(u8, self.binding.runtime_name, binding.runtime_name) and
                std.mem.eql(u8, self.binding.entrypoint, binding.entrypoint);
        }
    };
    const WasmCall = struct {
        module: *WasmModule,
        export_name: []const u8,
        arguments: []const routines.records.Argument,
        output: routines.records.Type,
        const Value = struct { sql_null: bool = false, text: ?[]const u8 = null };
        const Input = struct { type: routines.records.Type, sql_null: bool, text: ?[]const u8 };
        fn invoke(raw: *anyopaque, a: A, args: []const local.sql_scalar.Datum, limits: local.sql_scalar.EvalLimits) !local.sql_scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (args.len != self.arguments.len) return error.InvalidSqlProgram;
            if (limits.checkpoint) |check| try check(limits.checkpoint_context);
            var scratch = std.heap.ArenaAllocator.init(a);
            defer scratch.deinit();
            const temp = scratch.allocator();
            const inputs = try temp.alloc(Input, args.len);
            for (args, self.arguments, inputs) |datum, declared, *input| {
                const descriptor = native.runtimeType(declared.type);
                const admitted = try local.sql_describe.coerceDatumTyped(temp, datum, descriptor);
                const value = try local.sql_scalar.assignText(temp, admitted, descriptor.element_type, limits);
                if (!value.sql_null and value.value != .string) return error.SqlTypeMismatch;
                input.* = .{ .type = declared.type, .sql_null = value.sql_null, .text = if (value.sql_null) null else value.value.string };
            }
            const request = try std.json.Stringify.valueAlloc(temp, .{ .version = @as(u16, 1), .arguments = inputs, .result = self.output }, .{});
            if (request.len > limits.input_bytes) return error.SqlProgramLimitExceeded;
            const reply = try self.module.runtime.invokeExport(temp, self.export_name, request);
            if (limits.checkpoint) |check| try check(limits.checkpoint_context);
            if (reply.len > limits.output_bytes) return error.SqlProgramLimitExceeded;
            return decodeResult(a, self.output, reply, limits);
        }
        fn decodeResult(a: A, output: routines.records.Type, reply: []const u8, limits: local.sql_scalar.EvalLimits) !local.sql_scalar.Datum {
            if (reply.len > limits.output_bytes or reply.len > @import("../../../extensions/wasmtime_runtime.zig").PreparedSql.max_json_bytes) return error.SqlProgramLimitExceeded;
            var parsed = std.json.parseFromSlice(Value, a, reply, .{}) catch |err| return switch (err) {
                error.OutOfMemory => err,
                else => error.SqlTypeMismatch,
            };
            defer parsed.deinit();
            if (parsed.value.sql_null) {
                if (parsed.value.text != null) return error.SqlTypeMismatch;
                return .{};
            }
            const text = parsed.value.text orelse return error.SqlTypeMismatch;
            var frame = try local.sql_parameter_frame.Frame.prepare(a, &.{native.runtimeType(output)}, &.{.{ .text = text }}, .{ .bytes = @min(limits.output_bytes, @import("../../../extensions/wasmtime_runtime.zig").PreparedSql.max_json_bytes) });
            defer frame.deinit();
            return local.sql_operators.cloneDatum(a, frame.values[0]);
        }
    };

    fn deinitWasmModules(self: *Owner) void {
        for (self.wasm_modules.items) |module| {
            module.runtime.deinit();
            module.reservation.release();
            self.control.destroy(module);
        }
        self.wasm_modules.deinit(self.control);
    }
    fn prepareWasmModule(self: *Owner, binding: routines.records.WasmBinding) !*WasmModule {
        try binding.validate();
        return for (self.wasm_modules.items) |ready| {
            if (ready.matches(binding)) break ready;
        } else new_module: {
            if (self.wasm_modules.items.len >= 4) return error.SqlProgramLimitExceeded;
            const io = self.root.server.sharedApiIo() orelse return error.BackendRuntimeIoUnavailable;
            const prepared = try self.control.create(WasmModule);
            errdefer self.control.destroy(prepared);
            const manager = self.root.server.shared_resource_manager orelse &self.root.server.local_resource_manager;
            const policy = @import("../../../extensions/wasmtime_runtime.zig").PreparedSql;
            var reservation = try manager.reserve(.sql_execution_working_set, policy.sql_memory_bytes);
            errdefer reservation.release();
            prepared.* = .{ .binding = binding, .reservation = reservation, .runtime = try policy.prepare(self.memory.allocator, binding, .{ .io = io, .package_store_root = self.root.server.cfg.extension_package_store_dir, .fuel = policy.sql_fuel, .max_memory_bytes = @intCast(policy.sql_memory_bytes) }) };
            errdefer prepared.runtime.deinit();
            // Multiplier one preserves ordinary host/slice hard limits. This
            // is measured retained-code admission, never an oversized waiver.
            const retained = try prepared.runtime.retainedBytes();
            try reservation.growBoundedOversized(retained - policy.sql_memory_bytes, 1);
            prepared.reservation = reservation;
            try self.wasm_modules.append(self.control, prepared);
            break :new_module prepared;
        };
    }
    fn prepareBody(self: *Owner, record: routines.records.Record, dynamic: bool) !*const native.bindings.Resolved {
        const a = self.arena.allocator();
        const binding = record.definition.wasm orelse return native.prepare(a, record, self.resolverFor(dynamic), if (self.settings) |*settings| settings else null);
        try record.validate();
        const module = try self.prepareWasmModule(binding);
        const call = try a.create(WasmCall);
        call.* = .{ .module = module, .export_name = binding.export_name, .arguments = record.definition.arguments, .output = record.definition.result.? };
        // Pure typed metadata remains usable by ordinary binder/effect
        // accounting. The package callback is mandatory for execution; no
        // storage/remote parser can manufacture this statement-owned pointer.
        var shape = record;
        shape.definition.language = .sql;
        shape.definition.wasm = null;
        shape.definition.body = "SELECT NULL";
        const typed = try native.prepare(a, shape, self.resolverFor(dynamic), if (self.settings) |*settings| settings else null);
        const resolved = try a.create(native.bindings.Resolved);
        resolved.* = typed.*;
        resolved.native_call = .{ .ptr = call, .invoke = WasmCall.invoke };
        return resolved;
    }

    fn lookupKind(self: *Owner, name: []const u8, arguments: []const native.bindings.Argument, kind: routines.records.Kind, dynamic: bool) !*const native.bindings.Resolved {
        const a = self.arena.allocator();
        try self.root.context.ensureActive();
        const key = try std.json.Stringify.valueAlloc(a, .{ .name = name, .arguments = arguments, .kind = kind, .dynamic = dynamic }, .{});
        if (self.names.get(key)) |ready| return ready;
        if (self.depth >= 32 or self.names.count() >= 512) return error.SqlProgramLimitExceeded;
        self.depth += 1;
        defer self.depth -= 1;
        const record = try self.capture(name, arguments, kind, dynamic);
        const identity: Identity = .{ .id = record.id, .generation = record.generation };
        if (self.bodies.get(identity)) |ready| {
            try self.names.put(a, key, ready);
            return ready;
        }
        try self.captureSettings(a);
        const ready = try self.prepareBody(record, dynamic);
        try self.bodies.put(a, identity, ready);
        try self.names.put(a, key, ready);
        return ready;
    }
};

pub fn bind(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) !*const native.bindings.Resolved {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.routine_owner == null) root.routine_owner = try Owner.create(root);
    const owner = root.routine_owner.?;
    return Owner.resolve(owner, owner.arena.allocator(), name, arguments);
}

pub fn bindProcedure(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) !*native.procedures.Resolved {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.routine_owner == null) root.routine_owner = try Owner.create(root);
    return Owner.resolveProcedure(root.routine_owner.?, undefined, name, arguments);
}

pub fn bindOperator(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) !*const native.bindings.Resolved {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.routine_owner == null) root.routine_owner = try Owner.create(root);
    return Owner.resolveOperator(root.routine_owner.?, undefined, name, arguments);
}

pub fn bindAggregate(raw: *anyopaque, _: A, name: []const u8, arguments: []const native.bindings.Argument) !?*const native.bindings.Aggregate {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.routine_owner == null) root.routine_owner = try Owner.create(root);
    return Owner.resolveAggregate(root.routine_owner.?, undefined, name, arguments);
}

pub fn bindCast(raw: *anyopaque, _: A, source: local.sql_scalar.Type, target: local.sql_scalar.Type, context: catalog.casts.Context) !?*const native.bindings.Resolved {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.routine_owner == null) root.routine_owner = try Owner.create(root);
    return Owner.resolveCast(root.routine_owner.?, undefined, source, target, context);
}

pub fn persistedResolver(root: *execution.Adapter) native.bindings.Resolver {
    return .{ .ptr = root, .resolve = struct {
        fn reject(_: *anyopaque, _: A, _: []const u8, _: []const native.bindings.Argument) anyerror!*const native.bindings.Resolved {
            return error.UnsupportedSqlShape;
        }
    }.reject, .resolve_cast = struct {
        fn reject(raw: *anyopaque, _: A, source: local.sql_scalar.Type, target: local.sql_scalar.Type, context: catalog.casts.Context) anyerror!?*const native.bindings.Resolved {
            const adapter: *execution.Adapter = @ptrCast(@alignCast(raw));
            if (adapter.routine_owner == null) adapter.routine_owner = try Owner.create(adapter);
            return adapter.routine_owner.?.lookupCast(source, target, context, false, false);
        }
    }.reject };
}

test "SQL WASM typed callable JSON preserves null exact numbers arrays temporal and range domains" {
    const a = std.testing.allocator;
    const cases = [_]struct { type: routines.records.Type, text: []const u8 }{
        .{ .type = .{ .scalar = .text }, .text = "typed\nstring" },
        .{ .type = .{ .scalar = .numeric }, .text = "9007199254740993.1200" },
        .{ .type = .{ .scalar = .date }, .text = "2024-02-29" },
        .{ .type = .{ .scalar = .timestamp_tz }, .text = "2024-01-01 12:30:00+00" },
        .{ .type = .{ .scalar = .numrange }, .text = "[1.25,9007199254740993)" },
        .{ .type = .{ .scalar = .int64, .array = true }, .text = "[-1:1]={1,NULL,9007199254740993}" },
        .{ .type = .{ .scalar = .jsonb }, .text = "null" },
    };
    for (cases) |case| {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const temp = scratch.allocator();
        var frame = try local.sql_parameter_frame.Frame.prepare(a, &.{native.runtimeType(case.type)}, &.{.{ .text = case.text }}, .{});
        defer frame.deinit();
        const encoded = try local.sql_scalar.assignText(temp, frame.values[0], native.runtimeType(case.type).element_type, .{});
        const reply = try std.json.Stringify.valueAlloc(temp, Owner.WasmCall.Value{ .text = encoded.value.string }, .{});
        const result = try Owner.WasmCall.decodeResult(temp, case.type, reply, .{});
        try std.testing.expectEqual(std.math.Order.eq, try local.sql_scalar.compareDatums(frame.values[0], result));
        try std.testing.expect(!result.sql_null);
    }
    try std.testing.expect((try Owner.WasmCall.decodeResult(a, .{ .scalar = .jsonb }, "{\"sql_null\":true}", .{})).sql_null);
    try std.testing.expectError(error.SqlTypeMismatch, Owner.WasmCall.decodeResult(a, .{ .scalar = .int64 }, "{\"sql_null\":true,\"text\":\"7\"}", .{}));
    try std.testing.expectError(error.SqlTypeMismatch, Owner.WasmCall.decodeResult(a, .{ .scalar = .int64 }, "{}", .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, Owner.WasmCall.decodeResult(a, .{ .scalar = .text }, "{\"text\":\"large\"}", .{ .output_bytes = 1 }));
}

test "SQL WASM statement shares actual immutable modules across exports and retains one bounded reservation" {
    const a = std.testing.allocator;
    const runtime = @import("../../../extensions/wasmtime_runtime.zig");
    const resources = local.storage_resource_manager;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const bytes = try runtime.test_support.markerModule(a, 1);
    defer a.free(bytes);
    const package_digest: [32]u8 = @splat(7);
    const hex = std.fmt.bytesToHex(package_digest, .lower);
    const directory = try std.fmt.allocPrint(a, "sha256/{s}", .{hex});
    defer a.free(directory);
    const path = try std.fmt.allocPrint(a, "{s}/marker.wasm", .{directory});
    defer a.free(path);
    try tmp.dir.createDirPath(std.testing.io, directory);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = path, .data = bytes });
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    var binding: routines.records.WasmBinding = .{ .package_name = "test", .package_version = "1", .package_digest = package_digest, .artifact = "marker.wasm", .artifact_digest = digest, .runtime_name = "pure", .entrypoint = "antfly_extension_call_tool", .export_name = "first" };
    var manager = resources.ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 16 * 1024 * 1024 } });
    defer manager.deinit(a);
    // Exercise only the actual module admission helper. The fixture supplies
    // its documented I/O/budget inputs, with no metadata/provider substitute.
    var server: http.ApiHttpServer = undefined;
    server.cfg.imported_runtime_io = .{ .api = std.testing.io };
    server.cfg.extension_package_store_dir = root;
    server.shared_resource_manager = &manager;
    var adapter: execution.Adapter = undefined;
    adapter.server = &server;
    {
        var owner: Owner = undefined;
        owner.control = a;
        owner.root = &adapter;
        owner.memory = .{ .allocator = a, .ptr = undefined, .release = undefined };
        owner.wasm_modules = .empty;
        defer owner.deinitWasmModules();
        const first = try owner.prepareWasmModule(binding);
        const charged = try first.runtime.retainedBytes();
        try std.testing.expect(first.runtime.compiled_image_bytes > 0);
        try std.testing.expectEqual(runtime.PreparedSql.sql_memory_bytes + @as(u64, @intCast(bytes.len)) + first.runtime.compiled_image_bytes, charged);
        try std.testing.expectEqual(@as(usize, 1), owner.wasm_modules.items.len);
        try std.testing.expectEqual(charged, manager.sliceStats(.sql_execution_working_set).used_bytes);
        try tmp.dir.deleteFile(std.testing.io, path);
        binding.export_name = "second";
        const second = try owner.prepareWasmModule(binding);
        try std.testing.expect(first == second);
        try std.testing.expectEqual(@as(usize, 1), owner.wasm_modules.items.len);
        for ([_][]const u8{ "first", "second" }) |name| {
            const reply = try second.runtime.invokeExport(a, name, "{\"arguments\":[{\"text\":\"5\"}]}");
            defer a.free(reply);
            try std.testing.expectEqualStrings("{\"sql_null\":false,\"text\":\"6\"}", reply);
        }
        try std.testing.expectEqual(charged, manager.sliceStats(.sql_execution_working_set).used_bytes);
        // Different immutable content cannot borrow the first module or its
        // credit. Admission fails before any unavailable artifact is opened.
        binding.artifact_digest[0] ^= 1;
        try std.testing.expectError(error.ResourceBudgetExceeded, owner.prepareWasmModule(binding));
        try std.testing.expectEqual(@as(usize, 1), owner.wasm_modules.items.len);
        try std.testing.expectEqual(charged, manager.sliceStats(.sql_execution_working_set).used_bytes);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.sql_execution_working_set).used_bytes);
}
