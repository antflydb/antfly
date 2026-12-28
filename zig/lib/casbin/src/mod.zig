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

const Allocator = std.mem.Allocator;

pub const DefinitionMap = std.StringArrayHashMapUnmanaged([][]u8);

const Section = enum {
    none,
    request_definition,
    policy_definition,
    role_definition,
    matchers,
};

pub const Model = struct {
    alloc: Allocator,
    request_definitions: DefinitionMap = .{},
    policy_definitions: DefinitionMap = .{},
    role_definitions: DefinitionMap = .{},
    matchers: DefinitionMap = .{},

    pub fn fromString(alloc: Allocator, raw: []const u8) !Model {
        var model = Model{ .alloc = alloc };
        errdefer model.deinit();

        var current_section: Section = .none;

        var lines = std.mem.tokenizeScalar(u8, raw, '\n');
        while (lines.next()) |line_raw| {
            const line = std.mem.trim(u8, line_raw, " \t\r");
            if (line.len == 0 or line[0] == '#') continue;
            if (line[0] == '[' and line[line.len - 1] == ']') {
                current_section = parseSection(line[1 .. line.len - 1]) orelse return error.UnsupportedModelSection;
                continue;
            }

            const eq = std.mem.indexOfScalar(u8, line, '=') orelse return error.InvalidModelLine;
            const key = std.mem.trim(u8, line[0..eq], " \t");
            const value = std.mem.trim(u8, line[eq + 1 ..], " \t");
            switch (current_section) {
                .request_definition => try putTokens(&model.request_definitions, alloc, key, value),
                .policy_definition => try putTokens(&model.policy_definitions, alloc, key, value),
                .role_definition => try putTokens(&model.role_definitions, alloc, key, value),
                .matchers => try putLiteral(&model.matchers, alloc, key, value),
                .none => return error.InvalidModelLine,
            }
        }

        try model.validate();
        return model;
    }

    pub fn deinit(self: *Model) void {
        deinitDefinitionMap(self.alloc, &self.request_definitions);
        deinitDefinitionMap(self.alloc, &self.policy_definitions);
        deinitDefinitionMap(self.alloc, &self.role_definitions);
        deinitDefinitionMap(self.alloc, &self.matchers);
        self.* = undefined;
    }

    pub fn validate(self: *const Model) !void {
        const request = self.request_definitions.get("r") orelse return error.MissingRequestDefinition;
        const policy = self.policy_definitions.get("p") orelse return error.MissingPolicyDefinition;
        const grouping = self.role_definitions.get("g") orelse return error.MissingRoleDefinition;
        const matcher = self.matchers.get("m") orelse return error.MissingMatcherDefinition;
        if (!tokensEqual(request, &.{ "sub", "typ", "obj", "act" })) return error.UnsupportedRequestDefinition;
        if (!tokensEqual(policy, &.{ "sub", "typ", "obj", "act" })) return error.UnsupportedPolicyDefinition;
        if (!tokensEqual(grouping, &.{ "_", "_" })) return error.UnsupportedRoleDefinition;
        if (matcher.len != 1) return error.UnsupportedMatcherDefinition;
    }
};

pub const Rule = struct {
    ptype: []u8,
    fields: [][]u8,

    pub fn initOwned(alloc: Allocator, ptype: []const u8, fields: []const []const u8) !Rule {
        const owned_ptype = try alloc.dupe(u8, ptype);
        errdefer alloc.free(owned_ptype);
        const owned_fields = try alloc.alloc([]u8, fields.len);
        errdefer alloc.free(owned_fields);
        var filled: usize = 0;
        errdefer {
            for (owned_fields[0..filled]) |field| alloc.free(field);
        }
        for (fields, 0..) |field, i| {
            owned_fields[i] = try alloc.dupe(u8, field);
            filled += 1;
        }
        return .{
            .ptype = owned_ptype,
            .fields = owned_fields,
        };
    }

    pub fn clone(self: Rule, alloc: Allocator) !Rule {
        return try initOwned(alloc, self.ptype, self.fieldSlice());
    }

    pub fn deinit(self: *Rule, alloc: Allocator) void {
        alloc.free(self.ptype);
        for (self.fields) |field| alloc.free(field);
        alloc.free(self.fields);
        self.* = undefined;
    }

    pub fn fieldSlice(self: Rule) []const []const u8 {
        return @ptrCast(self.fields);
    }
};

pub const Adapter = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        load_policies: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]Rule,
        add_policies: *const fn (ptr: *anyopaque, alloc: Allocator, rules: []const Rule) anyerror!void,
        /// Only adapters that cannot lose an acknowledgement may opt in.
        failure_preserves_policy: bool = false,
        replace_policy: ?*const fn (ptr: *anyopaque, previous: Rule, replacement: Rule) anyerror!void = null,
        remove_policies: *const fn (ptr: *anyopaque, rules: []const Rule) anyerror!void,
        remove_filtered_policy: *const fn (ptr: *anyopaque, ptype: []const u8, field_index: usize, field_values: []const []const u8) anyerror!usize,
    };

    pub fn loadPolicies(self: Adapter, alloc: Allocator) ![]Rule {
        return try self.vtable.load_policies(self.ptr, alloc);
    }

    pub fn addPolicies(self: Adapter, alloc: Allocator, rules: []const Rule) !void {
        return try self.vtable.add_policies(self.ptr, alloc, rules);
    }

    pub fn removePolicies(self: Adapter, rules: []const Rule) !void {
        return try self.vtable.remove_policies(self.ptr, rules);
    }

    pub fn removeFilteredPolicy(self: Adapter, ptype: []const u8, field_index: usize, field_values: []const []const u8) !usize {
        return try self.vtable.remove_filtered_policy(self.ptr, ptype, field_index, field_values);
    }
};

pub const MemoryAdapter = struct {
    alloc: Allocator,
    rules: std.ArrayList(Rule) = .empty,

    const iface_vtable: Adapter.VTable = .{
        .load_policies = loadPolicies,
        .add_policies = addPolicies,
        .failure_preserves_policy = true,
        .replace_policy = replacePolicy,
        .remove_policies = removePolicies,
        .remove_filtered_policy = removeFilteredPolicy,
    };

    pub fn init(alloc: Allocator) MemoryAdapter {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *MemoryAdapter) void {
        for (self.rules.items) |*rule| rule.deinit(self.alloc);
        self.rules.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn iface(self: *MemoryAdapter) Adapter {
        return .{
            .ptr = self,
            .vtable = &iface_vtable,
        };
    }

    fn loadPolicies(ptr: *anyopaque, alloc: Allocator) ![]Rule {
        const self: *MemoryAdapter = @ptrCast(@alignCast(ptr));
        const out = try alloc.alloc(Rule, self.rules.items.len);
        errdefer alloc.free(out);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |*rule| rule.deinit(alloc);
        }
        for (self.rules.items, 0..) |rule, i| {
            out[i] = try rule.clone(alloc);
            filled += 1;
        }
        return out;
    }

    fn addPolicies(ptr: *anyopaque, alloc: Allocator, rules: []const Rule) !void {
        const self: *MemoryAdapter = @ptrCast(@alignCast(ptr));
        _ = alloc;
        var prepared: std.ArrayList(Rule) = .empty;
        defer {
            for (prepared.items) |*rule| rule.deinit(self.alloc);
            prepared.deinit(self.alloc);
        }
        for (rules) |rule| {
            if (self.contains(rule)) continue;
            const duplicate = for (prepared.items) |prior| {
                if (rulesEqual(prior, rule)) break true;
            } else false;
            if (duplicate) continue;
            var owned = try rule.clone(self.alloc);
            errdefer owned.deinit(self.alloc);
            try prepared.append(self.alloc, owned);
        }
        try self.rules.ensureUnusedCapacity(self.alloc, prepared.items.len);
        self.rules.appendSliceAssumeCapacity(prepared.items);
        prepared.clearRetainingCapacity();
    }

    fn replacePolicy(ptr: *anyopaque, previous: Rule, replacement: Rule) !void {
        const self: *MemoryAdapter = @ptrCast(@alignCast(ptr));
        for (self.rules.items) |*rule| {
            if (!rulesEqual(rule.*, previous)) continue;
            const prepared = try replacement.clone(self.alloc);
            rule.deinit(self.alloc);
            rule.* = prepared;
            return;
        }
        return error.PolicyConflict;
    }

    fn removePolicies(ptr: *anyopaque, rules: []const Rule) !void {
        const self: *MemoryAdapter = @ptrCast(@alignCast(ptr));
        var i: usize = 0;
        while (i < self.rules.items.len) {
            var should_remove = false;
            for (rules) |rule| {
                if (rulesEqual(self.rules.items[i], rule)) {
                    should_remove = true;
                    break;
                }
            }
            if (!should_remove) {
                i += 1;
                continue;
            }
            self.rules.items[i].deinit(self.alloc);
            _ = self.rules.swapRemove(i);
        }
    }

    fn removeFilteredPolicy(ptr: *anyopaque, ptype: []const u8, field_index: usize, field_values: []const []const u8) !usize {
        const self: *MemoryAdapter = @ptrCast(@alignCast(ptr));
        var removed: usize = 0;
        var i: usize = 0;
        while (i < self.rules.items.len) {
            if (!ruleMatchesFilter(self.rules.items[i], ptype, field_index, field_values)) {
                i += 1;
                continue;
            }
            self.rules.items[i].deinit(self.alloc);
            _ = self.rules.swapRemove(i);
            removed += 1;
        }
        return removed;
    }

    fn contains(self: *const MemoryAdapter, rule: Rule) bool {
        for (self.rules.items) |existing| {
            if (rulesEqual(existing, rule)) return true;
        }
        return false;
    }
};

pub const Enforcer = struct {
    alloc: Allocator,
    model: Model,
    adapter: Adapter,
    policies: std.ArrayList(Rule) = .empty,
    auto_save: bool = false,
    // Hold the already allocated candidate if neither the adapter reply nor
    // its readback establishes which version is durable.
    unconfirmed: std.ArrayList(Rule) = .empty,

    pub fn init(alloc: Allocator, model: Model, adapter: Adapter) !Enforcer {
        const loaded = try adapter.loadPolicies(alloc);
        return .{
            .alloc = alloc,
            .model = model,
            .adapter = adapter,
            .policies = .fromOwnedSlice(loaded),
        };
    }

    pub fn deinit(self: *Enforcer) void {
        self.model.deinit();
        for (self.policies.items) |*rule| rule.deinit(self.alloc);
        self.policies.deinit(self.alloc);
        for (self.unconfirmed.items) |*rule| rule.deinit(self.alloc);
        self.unconfirmed.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn enableAutoSave(self: *Enforcer, enabled: bool) void {
        self.auto_save = enabled;
    }

    pub fn addPolicies(self: *Enforcer, rules: []const []const []const u8) !bool {
        return try self.addNamedPolicies("p", rules);
    }

    pub fn addPolicy(self: *Enforcer, fields: []const []const u8) !bool {
        return try self.addNamedPolicy("p", fields);
    }

    pub fn addNamedPolicy(self: *Enforcer, ptype: []const u8, fields: []const []const u8) !bool {
        return try self.addNamedPolicies(ptype, &.{fields});
    }

    pub fn addNamedPolicies(self: *Enforcer, ptype: []const u8, rules: []const []const []const u8) !bool {
        var new_rules = std.ArrayList(Rule).empty;
        defer {
            for (new_rules.items) |*rule| rule.deinit(self.alloc);
            new_rules.deinit(self.alloc);
        }

        for (rules) |fields| {
            var rule = try Rule.initOwned(self.alloc, ptype, fields);
            errdefer rule.deinit(self.alloc);
            const duplicate = for (new_rules.items) |prior| {
                if (rulesEqual(prior, rule)) break true;
            } else false;
            if (self.contains(rule) or duplicate) {
                rule.deinit(self.alloc);
                continue;
            }
            try new_rules.append(self.alloc, rule);
        }
        if (new_rules.items.len == 0) return false;
        // Reserve all memory before crossing the durable adapter boundary.
        // A failed save cannot publish a partial grant, and successful commit
        // is followed only by infallible ownership transfer, not allocation.
        try self.policies.ensureUnusedCapacity(self.alloc, new_rules.items.len);
        if (self.auto_save) try self.adapter.addPolicies(self.alloc, new_rules.items);
        self.policies.appendSliceAssumeCapacity(new_rules.items);
        new_rules.clearRetainingCapacity();
        return true;
    }

    fn singleton(rules: []Rule, ptype: []const u8, prefix: []const []const u8) !?*Rule {
        var existing: ?*Rule = null;
        outer: for (rules) |*rule| {
            if (!std.mem.eql(u8, rule.ptype, ptype) or rule.fields.len < prefix.len) continue;
            for (prefix, 0..) |field, i| {
                if (!std.mem.eql(u8, field, rule.fields[i])) continue :outer;
            }
            if (existing != null) return error.PolicyConflict;
            existing = rule;
        }
        return existing;
    }

    pub fn requireConfirmed(self: *const Enforcer, ptype: []const u8, field_index: usize, fields: []const []const u8) !void {
        for (self.unconfirmed.items) |rule| {
            if (ruleMatchesFilter(rule, ptype, field_index, fields)) return error.PolicyOutcomeUnknown;
        }
    }

    fn replacementCommitted(self: *Enforcer, prior: ?*Rule, prepared: Rule, key_fields: usize) !bool {
        // A durable adapter can lose its reply after commit. Only the exact
        // singleton in a fresh adapter snapshot proves the new restriction.
        const loaded = try self.adapter.loadPolicies(self.alloc);
        defer {
            for (loaded) |*rule| rule.deinit(self.alloc);
            self.alloc.free(loaded);
        }
        const persisted = try singleton(loaded, prepared.ptype, prepared.fieldSlice()[0..key_fields]) orelse {
            if (prior != null) return error.PolicyConflict;
            return false;
        };
        if (rulesEqual(persisted.*, prepared)) return true;
        if (prior != null and rulesEqual(persisted.*, prior.?.*)) return false;
        return error.PolicyConflict;
    }

    /// A singleton policy is identified by an exact, non-wildcard field
    /// prefix. Never publish a gap between removing and adding a restriction.
    pub fn setNamedPolicy(self: *Enforcer, ptype: []const u8, fields: []const []const u8, key_fields: usize) !bool {
        if (key_fields == 0 or key_fields >= fields.len) return error.InvalidPolicyKey;
        const prefix = fields[0..key_fields];
        for (prefix) |field| if (field.len == 0) return error.InvalidPolicyKey;
        const existing = try singleton(self.policies.items, ptype, prefix);
        const pending = for (self.unconfirmed.items, 0..) |rule, index| {
            if (!ruleMatchesFilter(rule, ptype, 0, prefix)) continue;
            if (!self.auto_save or rule.fields.len != fields.len) return error.PolicyOutcomeUnknown;
            for (fields, rule.fields) |value, saved| {
                if (!std.mem.eql(u8, value, saved)) return error.PolicyOutcomeUnknown;
            }
            break index;
        } else null;
        if (existing) |prior| {
            if (pending == null and prior.fields.len == fields.len) {
                for (fields[key_fields..], prior.fields[key_fields..]) |value, saved| {
                    if (!std.mem.eql(u8, value, saved)) break;
                } else return false;
            }
        } else try self.policies.ensureUnusedCapacity(self.alloc, 1);

        if (self.auto_save and pending == null and !self.adapter.vtable.failure_preserves_policy) try self.unconfirmed.ensureUnusedCapacity(self.alloc, 1);
        var prepared = if (pending) |index| self.unconfirmed.items[index] else try Rule.initOwned(self.alloc, ptype, fields);
        var owned = pending == null;
        errdefer if (owned) prepared.deinit(self.alloc);
        const already_committed = if (pending != null)
            self.replacementCommitted(existing, prepared, key_fields) catch return error.PolicyOutcomeUnknown
        else
            false;
        if (self.auto_save and !already_committed) {
            const result = if (existing) |prior| blk: {
                const replace = self.adapter.vtable.replace_policy orelse return error.AtomicPolicyReplacementUnsupported;
                break :blk replace(self.adapter.ptr, prior.*, prepared);
            } else self.adapter.addPolicies(self.alloc, &.{prepared});
            result catch |err| {
                if (self.adapter.vtable.failure_preserves_policy) return err;
                const committed = self.replacementCommitted(existing, prepared, key_fields) catch {
                    if (owned) {
                        self.unconfirmed.appendAssumeCapacity(prepared);
                        owned = false;
                    }
                    return error.PolicyOutcomeUnknown;
                };
                if (!committed) {
                    // A confirmed preimage ends the uncertainty even though
                    // the requested update still failed.
                    if (pending) |index| {
                        var resolved = self.unconfirmed.swapRemove(index);
                        resolved.deinit(self.alloc);
                    }
                    return err;
                }
            };
        }
        if (pending) |index| _ = self.unconfirmed.swapRemove(index);
        if (existing) |prior| {
            prior.deinit(self.alloc);
            prior.* = prepared;
        } else self.policies.appendAssumeCapacity(prepared);
        return true;
    }

    pub fn removeFilteredPolicy(self: *Enforcer, field_index: usize, field_values: []const []const u8) !bool {
        return try self.removeFilteredNamedPolicy("p", field_index, field_values);
    }

    pub fn removeFilteredGroupingPolicy(self: *Enforcer, field_index: usize, field_values: []const []const u8) !bool {
        return try self.removeFilteredNamedPolicy("g", field_index, field_values);
    }

    fn removalCommitted(self: *Enforcer, prior: Rule, prefix: []const []const u8) !bool {
        const loaded = try self.adapter.loadPolicies(self.alloc);
        defer {
            for (loaded) |*rule| rule.deinit(self.alloc);
            self.alloc.free(loaded);
        }
        const current = try singleton(loaded, prior.ptype, prefix) orelse return true;
        if (!rulesEqual(current.*, prior)) return error.PolicyConflict;
        return false;
    }

    /// A pending removal owns only the exact key prefix. A pending set
    /// always includes a value, so neither operation can resolve the other.
    pub fn removeNamedSingleton(self: *Enforcer, ptype: []const u8, prefix: []const []const u8) !bool {
        if (prefix.len == 0) return error.InvalidPolicyKey;
        for (prefix) |field| if (field.len == 0) return error.InvalidPolicyKey;
        const pending = for (self.unconfirmed.items, 0..) |rule, i| {
            if (!ruleMatchesFilter(rule, ptype, 0, prefix)) continue;
            if (!self.auto_save or rule.fields.len != prefix.len) return error.PolicyOutcomeUnknown;
            break i;
        } else null;
        const prior = try singleton(self.policies.items, ptype, prefix) orelse return false;
        if (prior.fields.len <= prefix.len) return error.InvalidPolicyKey;
        if (self.auto_save) {
            const confirmed = if (pending != null)
                self.removalCommitted(prior.*, prefix) catch return error.PolicyOutcomeUnknown
            else
                false;
            if (!confirmed) {
                var marker: ?Rule = null;
                defer if (marker) |*rule| rule.deinit(self.alloc);
                if (pending == null and !self.adapter.vtable.failure_preserves_policy) {
                    try self.unconfirmed.ensureUnusedCapacity(self.alloc, 1);
                    marker = try Rule.initOwned(self.alloc, ptype, prefix);
                }
                self.adapter.removePolicies(&.{prior.*}) catch |err| {
                    if (self.adapter.vtable.failure_preserves_policy) return err;
                    const removed = self.removalCommitted(prior.*, prefix) catch {
                        if (marker) |rule| {
                            self.unconfirmed.appendAssumeCapacity(rule);
                            marker = null;
                        }
                        return error.PolicyOutcomeUnknown;
                    };
                    if (!removed) {
                        if (pending) |i| {
                            var resolved = self.unconfirmed.swapRemove(i);
                            resolved.deinit(self.alloc);
                        }
                        return err;
                    }
                };
            }
        }
        if (pending) |i| {
            var resolved = self.unconfirmed.swapRemove(i);
            resolved.deinit(self.alloc);
        }
        for (self.policies.items, 0..) |*rule, i| {
            if (rule != prior) continue;
            var removed = self.policies.swapRemove(i);
            removed.deinit(self.alloc);
            return true;
        }
        unreachable;
    }

    pub fn removeFilteredNamedPolicy(self: *Enforcer, ptype: []const u8, field_index: usize, field_values: []const []const u8) !bool {
        try self.requireConfirmed(ptype, field_index, field_values);
        const present = for (self.policies.items) |rule| {
            if (ruleMatchesFilter(rule, ptype, field_index, field_values)) break true;
        } else false;
        if (!present) return false;
        if (self.auto_save) _ = try self.adapter.removeFilteredPolicy(ptype, field_index, field_values);
        var removed_any = false;
        var i: usize = 0;
        while (i < self.policies.items.len) {
            if (!ruleMatchesFilter(self.policies.items[i], ptype, field_index, field_values)) {
                i += 1;
                continue;
            }
            self.policies.items[i].deinit(self.alloc);
            _ = self.policies.swapRemove(i);
            removed_any = true;
        }
        return removed_any;
    }

    pub fn enforce(self: *const Enforcer, sub: []const u8, typ: []const u8, obj: []const u8, act: []const u8) !bool {
        for (self.policies.items) |rule| {
            if (!std.mem.eql(u8, rule.ptype, "p")) continue;
            if (rule.fields.len < 4) continue;
            if (!try self.subjectMatches(sub, rule.fields[0])) continue;
            if (!matchField(typ, rule.fields[1])) continue;
            if (!matchField(obj, rule.fields[2])) continue;
            if (!matchField(act, rule.fields[3])) continue;
            return true;
        }
        return false;
    }

    pub fn getPermissionsForUser(self: *const Enforcer, alloc: Allocator, username: []const u8) ![]Rule {
        var out = std.ArrayList(Rule).empty;
        errdefer {
            for (out.items) |*rule| rule.deinit(alloc);
            out.deinit(alloc);
        }
        for (self.policies.items) |rule| {
            if (!std.mem.eql(u8, rule.ptype, "p")) continue;
            if (!try self.subjectMatches(username, rule.fields[0])) continue;
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try rule.clone(alloc));
        }
        return try out.toOwnedSlice(alloc);
    }

    pub fn getFilteredNamedPolicy(
        self: *const Enforcer,
        alloc: Allocator,
        ptype: []const u8,
        field_index: usize,
        field_values: []const []const u8,
    ) ![]Rule {
        try self.requireConfirmed(ptype, field_index, field_values);
        var out = std.ArrayList(Rule).empty;
        errdefer {
            for (out.items) |*rule| rule.deinit(alloc);
            out.deinit(alloc);
        }
        for (self.policies.items) |rule| {
            if (!ruleMatchesFilter(rule, ptype, field_index, field_values)) continue;
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try rule.clone(alloc));
        }
        return try out.toOwnedSlice(alloc);
    }

    fn contains(self: *const Enforcer, rule: Rule) bool {
        for (self.policies.items) |existing| {
            if (rulesEqual(existing, rule)) return true;
        }
        return false;
    }

    fn subjectMatches(self: *const Enforcer, subject: []const u8, policy_subject: []const u8) !bool {
        if (std.mem.eql(u8, subject, policy_subject)) return true;
        var queue = std.ArrayList([]const u8).empty;
        defer queue.deinit(self.alloc);
        // Both the subject and the policy fields outlive this traversal.
        var visited = std.StringHashMapUnmanaged(void){};
        defer visited.deinit(self.alloc);

        try queue.append(self.alloc, subject);
        try visited.put(self.alloc, subject, {});
        var index: usize = 0;
        while (index < queue.items.len) : (index += 1) {
            const current = queue.items[index];
            for (self.policies.items) |rule| {
                if (!std.mem.eql(u8, rule.ptype, "g")) continue;
                if (rule.fields.len < 2) continue;
                if (!std.mem.eql(u8, current, rule.fields[0])) continue;
                if (std.mem.eql(u8, rule.fields[1], policy_subject)) return true;
                if ((try visited.getOrPut(self.alloc, rule.fields[1])).found_existing) continue;
                try queue.append(self.alloc, rule.fields[1]);
            }
        }
        return false;
    }
};

fn putTokens(map: *DefinitionMap, alloc: Allocator, key: []const u8, value: []const u8) !void {
    const tokens = try parseTokens(alloc, value);
    errdefer freeTokens(alloc, tokens);
    const gop = try map.getOrPut(alloc, key);
    if (gop.found_existing) return error.DuplicateDefinition;
    gop.key_ptr.* = try alloc.dupe(u8, key);
    gop.value_ptr.* = tokens;
}

fn putLiteral(map: *DefinitionMap, alloc: Allocator, key: []const u8, value: []const u8) !void {
    const tokens = try alloc.alloc([]u8, 1);
    errdefer alloc.free(tokens);
    tokens[0] = try alloc.dupe(u8, value);
    errdefer alloc.free(tokens[0]);
    const gop = try map.getOrPut(alloc, key);
    if (gop.found_existing) return error.DuplicateDefinition;
    gop.key_ptr.* = try alloc.dupe(u8, key);
    gop.value_ptr.* = tokens;
}

fn parseSection(name: []const u8) ?Section {
    if (std.mem.eql(u8, name, "request_definition")) return .request_definition;
    if (std.mem.eql(u8, name, "policy_definition")) return .policy_definition;
    if (std.mem.eql(u8, name, "role_definition")) return .role_definition;
    if (std.mem.eql(u8, name, "matchers")) return .matchers;
    return null;
}

fn parseTokens(alloc: Allocator, value: []const u8) ![][]u8 {
    var parts = std.ArrayList([]u8).empty;
    errdefer {
        for (parts.items) |part| alloc.free(part);
        parts.deinit(alloc);
    }
    var iter = std.mem.tokenizeAny(u8, value, ", ");
    while (iter.next()) |part| {
        if (part.len == 0) continue;
        try parts.append(alloc, try alloc.dupe(u8, part));
    }
    return try parts.toOwnedSlice(alloc);
}

fn freeTokens(alloc: Allocator, tokens: [][]u8) void {
    for (tokens) |token| alloc.free(token);
    alloc.free(tokens);
}

fn deinitDefinitionMap(alloc: Allocator, map: *DefinitionMap) void {
    var it = map.iterator();
    while (it.next()) |entry| {
        alloc.free(entry.key_ptr.*);
        freeTokens(alloc, entry.value_ptr.*);
    }
    map.deinit(alloc);
}

fn tokensEqual(actual: [][]u8, expected: []const []const u8) bool {
    if (actual.len != expected.len) return false;
    for (actual, expected) |lhs, rhs| {
        if (!std.mem.eql(u8, lhs, rhs)) return false;
    }
    return true;
}

fn rulesEqual(lhs: Rule, rhs: Rule) bool {
    if (!std.mem.eql(u8, lhs.ptype, rhs.ptype)) return false;
    if (lhs.fields.len != rhs.fields.len) return false;
    for (lhs.fields, rhs.fields) |lhs_field, rhs_field| {
        if (!std.mem.eql(u8, lhs_field, rhs_field)) return false;
    }
    return true;
}

fn ruleMatchesFilter(rule: Rule, ptype: []const u8, field_index: usize, field_values: []const []const u8) bool {
    if (!std.mem.eql(u8, rule.ptype, ptype)) return false;
    for (field_values, 0..) |value, i| {
        if (value.len == 0) continue;
        const idx = field_index + i;
        if (idx >= rule.fields.len) return false;
        if (!std.mem.eql(u8, rule.fields[idx], value)) return false;
    }
    return true;
}

fn matchField(requested: []const u8, policy: []const u8) bool {
    return std.mem.eql(u8, policy, "*") or std.mem.eql(u8, requested, policy);
}

test "model parses Go usermgr RBAC model" {
    const alloc = std.testing.allocator;
    const raw =
        \\[request_definition]
        \\r = sub, typ, obj, act
        \\
        \\[policy_definition]
        \\p = sub, typ, obj, act
        \\p2 = sub, obj, filter
        \\
        \\[role_definition]
        \\g = _, _
        \\
        \\[matchers]
        \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
    ;
    var model = try Model.fromString(alloc, raw);
    defer model.deinit();
    try std.testing.expect(model.policy_definitions.contains("p"));
    try std.testing.expect(model.policy_definitions.contains("p2"));
    try std.testing.expect(model.role_definitions.contains("g"));
}

test "enforcer matches direct and grouped policies" {
    const alloc = std.testing.allocator;
    const raw =
        \\[request_definition]
        \\r = sub, typ, obj, act
        \\[policy_definition]
        \\p = sub, typ, obj, act
        \\[role_definition]
        \\g = _, _
        \\[matchers]
        \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
    ;
    var adapter = MemoryAdapter.init(alloc);
    defer adapter.deinit();
    var enforcer = try Enforcer.init(alloc, try Model.fromString(alloc, raw), adapter.iface());
    defer enforcer.deinit();
    enforcer.enableAutoSave(true);

    try std.testing.expect(try enforcer.addPolicies(&.{
        &.{ "alice", "table", "docs", "read" },
        &.{ "reader", "table", "docs", "write" },
    }));
    try std.testing.expect(try enforcer.addNamedPolicies("g", &.{
        &.{ "bob", "reader" },
    }));

    try std.testing.expect(try enforcer.enforce("alice", "table", "docs", "read"));
    try std.testing.expect(!(try enforcer.enforce("alice", "table", "docs", "write")));
    try std.testing.expect(try enforcer.enforce("bob", "table", "docs", "write"));
    try std.testing.expect(try enforcer.addNamedPolicies("g", &.{
        &.{ "intern", "bob" },
        &.{ "reader", "intern" },
    }));
    // Share the immutable policy fixture while injecting failures only into
    // the transient traversal. A cycle also exercises key deduplication.
    const Trial = struct {
        fn run(scratch: Allocator, original: *const Enforcer) !void {
            var view = original.*;
            view.alloc = scratch;
            try std.testing.expect(try view.enforce("intern", "table", "docs", "write"));
            try std.testing.expect(!try view.enforce("intern", "table", "docs", "read"));
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Trial.run, .{&enforcer});
}

test "enforcer remove filtered policy mirrors Go user deletion shape" {
    const alloc = std.testing.allocator;
    const raw =
        \\[request_definition]
        \\r = sub, typ, obj, act
        \\[policy_definition]
        \\p = sub, typ, obj, act
        \\[role_definition]
        \\g = _, _
        \\[matchers]
        \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
    ;
    var adapter = MemoryAdapter.init(alloc);
    defer adapter.deinit();
    var enforcer = try Enforcer.init(alloc, try Model.fromString(alloc, raw), adapter.iface());
    defer enforcer.deinit();
    enforcer.enableAutoSave(true);

    _ = try enforcer.addPolicies(&.{
        &.{ "alice", "table", "docs", "read" },
        &.{ "alice", "table", "logs", "write" },
        &.{ "bob", "table", "docs", "read" },
    });
    try std.testing.expect(try enforcer.removeFilteredPolicy(0, &.{"alice"}));
    try std.testing.expect(!(try enforcer.enforce("alice", "table", "docs", "read")));
    try std.testing.expect(try enforcer.enforce("bob", "table", "docs", "read"));
}

test "enforcer publishes grants and revocations only after durable adapter success" {
    const alloc = std.testing.allocator;
    const Failing = struct {
        store: MemoryAdapter,
        fail: bool = false,
        fn load(ptr: *anyopaque, allocator: Allocator) ![]Rule {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.store.iface().loadPolicies(allocator);
        }
        fn add(ptr: *anyopaque, allocator: Allocator, rules: []const Rule) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail) return error.InjectedPolicyPersistenceFailure;
            return self.store.iface().addPolicies(allocator, rules);
        }
        fn remove(ptr: *anyopaque, rules: []const Rule) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail) return error.InjectedPolicyPersistenceFailure;
            return self.store.iface().removePolicies(rules);
        }
        fn filtered(ptr: *anyopaque, ptype: []const u8, index: usize, values: []const []const u8) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail) return error.InjectedPolicyPersistenceFailure;
            return self.store.iface().removeFilteredPolicy(ptype, index, values);
        }
    };
    var backing: Failing = .{ .store = MemoryAdapter.init(alloc) };
    defer backing.store.deinit();
    const raw =
        \\[request_definition]
        \\r = sub, typ, obj, act
        \\[policy_definition]
        \\p = sub, typ, obj, act
        \\[role_definition]
        \\g = _, _
        \\[matchers]
        \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
    ;
    var enforcer = try Enforcer.init(alloc, try Model.fromString(alloc, raw), .{ .ptr = &backing, .vtable = &.{ .load_policies = Failing.load, .add_policies = Failing.add, .remove_policies = Failing.remove, .remove_filtered_policy = Failing.filtered } });
    defer enforcer.deinit();
    enforcer.enableAutoSave(true);
    _ = try enforcer.addPolicy(&.{ "reader", "table", "docs", "read" });
    _ = try enforcer.addNamedPolicy("g", &.{ "alice", "reader" });
    backing.fail = true;
    try std.testing.expectError(error.InjectedPolicyPersistenceFailure, enforcer.addNamedPolicies("g", &.{ &.{ "bob", "reader" }, &.{ "carol", "reader" } }));
    try std.testing.expectEqual(@as(usize, 2), enforcer.policies.items.len);
    try std.testing.expectEqual(@as(usize, 2), backing.store.rules.items.len);
    try std.testing.expect(!try enforcer.enforce("bob", "table", "docs", "read"));
    try std.testing.expectError(error.InjectedPolicyPersistenceFailure, enforcer.removeFilteredGroupingPolicy(0, &.{"alice"}));
    try std.testing.expect(try enforcer.enforce("alice", "table", "docs", "read"));
    backing.fail = false;
    _ = try enforcer.addNamedPolicies("g", &.{ &.{ "bob", "reader" }, &.{ "bob", "reader" } });
    try std.testing.expectEqual(@as(usize, 3), enforcer.policies.items.len);
    try std.testing.expectEqual(@as(usize, 3), backing.store.rules.items.len);
    try std.testing.expect(try enforcer.removeFilteredGroupingPolicy(0, &.{"alice"}));
    try std.testing.expect(!try enforcer.enforce("alice", "table", "docs", "read"));
    try std.testing.expectEqual(@as(usize, 2), backing.store.rules.items.len);
}

test "memory policy adapter preserves a complete preimage at every batch allocation failure" {
    const Trial = struct {
        fn run(alloc: Allocator) !void {
            var adapter = MemoryAdapter.init(alloc);
            defer adapter.deinit();
            adapter.iface().addPolicies(alloc, &.{ .{ .ptype = @constCast("g"), .fields = @constCast(&[_][]u8{ @constCast("alice"), @constCast("reader") }) }, .{ .ptype = @constCast("g"), .fields = @constCast(&[_][]u8{ @constCast("bob"), @constCast("reader") }) } }) catch |err| {
                try std.testing.expectEqual(@as(usize, 0), adapter.rules.items.len);
                return err;
            };
            try std.testing.expectEqual(@as(usize, 2), adapter.rules.items.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Trial.run, .{});
}

test "enforcer returns Go-shaped permission tuples" {
    const alloc = std.testing.allocator;
    const raw =
        \\[request_definition]
        \\r = sub, typ, obj, act
        \\[policy_definition]
        \\p = sub, typ, obj, act
        \\[role_definition]
        \\g = _, _
        \\[matchers]
        \\m = g(r.sub, p.sub) && (r.typ == p.typ || p.typ == "*") && (r.obj == p.obj || p.obj == "*") && (r.act == p.act || p.act == "*")
    ;
    var adapter = MemoryAdapter.init(alloc);
    defer adapter.deinit();
    var enforcer = try Enforcer.init(alloc, try Model.fromString(alloc, raw), adapter.iface());
    defer enforcer.deinit();
    _ = try enforcer.addPolicies(&.{
        &.{ "alice", "table", "docs", "read" },
    });
    const permissions = try enforcer.getPermissionsForUser(alloc, "alice");
    defer {
        for (permissions) |*rule| rule.deinit(alloc);
        alloc.free(permissions);
    }
    try std.testing.expectEqual(@as(usize, 1), permissions.len);
    try std.testing.expectEqualStrings("p", permissions[0].ptype);
    try std.testing.expectEqualStrings("alice", permissions[0].fields[0]);
    try std.testing.expectEqualStrings("table", permissions[0].fields[1]);
    try std.testing.expectEqualStrings("docs", permissions[0].fields[2]);
    try std.testing.expectEqualStrings("read", permissions[0].fields[3]);
}

test "singleton replacement preserves the original restriction on every allocation failure" {
    const Trial = struct {
        fn run(a: Allocator) !void {
            var store = MemoryAdapter.init(a);
            defer store.deinit();
            var enforcer = try Enforcer.init(a, .{ .alloc = a }, store.iface());
            defer enforcer.deinit();
            enforcer.enableAutoSave(true);
            const first = [_][]const u8{ "reader", "docs", "old" };
            const next = [_][]const u8{ "reader", "docs", "new" };
            try std.testing.expect(try enforcer.setNamedPolicy("p2", &first, 2));
            try std.testing.expect(!try enforcer.setNamedPolicy("p2", &first, 2));
            const changed = enforcer.setNamedPolicy("p2", &next, 2) catch |err| {
                try std.testing.expectEqual(@as(usize, 1), enforcer.policies.items.len);
                try std.testing.expectEqual(@as(usize, 1), store.rules.items.len);
                try std.testing.expectEqualStrings("old", store.rules.items[0].fields[2]);
                try std.testing.expect(rulesEqual(store.rules.items[0], enforcer.policies.items[0]));
                return err;
            };
            try std.testing.expect(changed);
            try std.testing.expectEqualStrings("new", store.rules.items[0].fields[2]);
            try std.testing.expect(rulesEqual(store.rules.items[0], enforcer.policies.items[0]));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Trial.run, .{});
}
