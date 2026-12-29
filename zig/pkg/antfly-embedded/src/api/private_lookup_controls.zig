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

//! A shared structural classifier for private controls that return no document
//! values. This is not admission authority: receivers still verify the real
//! command, connection, route, restore scope and receipt before any control.
const std = @import("std");
const Options = @import("../storage/db/types.zig").LookupOptions;
pub const Kind = enum { policy_receipt, sql_lock, handoff_install, handoff_identity };
pub const handoff_install = "{\"mode\":\"generation_handoff_install\"}";
pub const handoff_identity = "{\"mode\":\"generation_handoff_identity\"}";

fn allowed(comptime extra: []const []const u8, comptime name: []const u8) bool {
    if (std.mem.eql(u8, name, "execution_deadline_ns") or std.mem.eql(u8, name, "execution_io") or std.mem.eql(u8, name, "cancellation")) return true;
    for (extra) |field| if (std.mem.eql(u8, field, name)) return true;
    return false;
}

/// All unlisted fields, including privacy_original/version, row/digest/null
/// selectors, principal credentials and other control tags, stay default.
/// Reflection makes newly added effects fail closed rather than disappear
/// from a manually maintained negative list.
pub fn optionsMatch(comptime kind: Kind, opts: Options) bool {
    return onlyFields(opts, switch (kind) {
        .policy_receipt => &.{"row_policy_receipt"},
        .sql_lock => &.{ "sql_lock_query_json", "relation_owner_minter", "sql_lock_read_index_certified" },
        .handoff_install, .handoff_identity => &.{ "relational_topology_json", "restore_staging_scope", "restore_staging_plan_id" },
    });
}

fn onlyFields(opts: Options, comptime extra: []const []const u8) bool {
    const defaults: Options = .{};
    inline for (@typeInfo(Options).@"struct".field_names, @typeInfo(Options).@"struct".field_types) |name, T| {
        if (comptime !allowed(extra, name)) {
            if (comptime @typeInfo(T) == .pointer and @typeInfo(T).pointer.size == .slice) {
                if (@field(opts, name).len != 0) return false;
            } else if (!std.meta.eql(@field(opts, name), @field(defaults, name))) return false;
        }
    }
    return true;
}

/// Routing eligibility is separate from classify(). These controls still
/// require the privacy fence and the recipient's full command validation.
pub fn isCapturedGroupRead(key: []const u8, opts: Options) bool {
    if (!opts.route_captured_group or !onlyFields(opts, &.{
        "route_captured_group", "retry_remote_read_index", "privacy_policy_version", "relational_integrity_catalog", "relational_topology_json",
    })) return false;
    const json = opts.relational_topology_json;
    if (opts.relational_integrity_catalog) return json.len == 0;
    if (std.mem.eql(u8, json, "{\"mode\":\"identity\"}")) return true;
    return key.len == 0 and std.mem.startsWith(u8, json, "{\"mode\":\"context_read\",\"context\":{");
}

/// Routing hints only. A native status probe still crosses the ordinary
/// privacy and owner checks and must carry exactly one read-only control.
pub fn isCapturedNativeStatus(opts: Options) bool {
    if (!opts.route_captured_group or !onlyFields(opts, &.{
        "route_captured_group",       "privacy_policy_version",       "relational_topology_json",
        "relational_activation_json", "relational_index_status_json",
    })) return false;
    if (opts.relational_topology_json.len != 0)
        return opts.relational_activation_json.len == 0 and opts.relational_index_status_json.len == 0 and
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"sql_relation_binding\"}");
    if (opts.relational_activation_json.len != 0)
        return opts.relational_index_status_json.len == 0 and
            std.mem.eql(u8, opts.relational_activation_json, "{\"mode\":\"status\"}");
    return opts.relational_index_status_json.len != 0;
}

pub fn classify(key: []const u8, opts: Options) ?Kind {
    if (key.len != 0) return null;
    if (opts.row_policy_receipt != null and optionsMatch(.policy_receipt, opts)) return .policy_receipt;
    if (opts.sql_lock_query_json.len != 0 and opts.sql_lock_query_json.len <= 32768 and optionsMatch(.sql_lock, opts)) return .sql_lock;
    if (opts.restore_staging_scope != null and opts.restore_staging_plan_id != null) {
        if (std.mem.eql(u8, opts.relational_topology_json, handoff_install) and optionsMatch(.handoff_install, opts)) return .handoff_install;
        if (std.mem.eql(u8, opts.relational_topology_json, handoff_identity) and optionsMatch(.handoff_identity, opts)) return .handoff_identity;
    }
    return null;
}

pub fn isHandoff(key: []const u8, opts: Options) bool {
    return if (classify(key, opts)) |kind| kind == .handoff_install or kind == .handoff_identity else false;
}

pub fn requireReceipt(key: []const u8, opts: Options) !void {
    if (classify(key, opts) != .policy_receipt) return error.InvalidRowPolicyReceipt;
}

/// Existing SQL-lock option guards may validate before checking whether this
/// is a native cleanup control. Preserve their separate key/body/MAC checks.
pub fn requireSqlLockOptions(opts: Options) !void {
    if (!optionsMatch(.sql_lock, opts)) return error.InvalidLockScope;
}
