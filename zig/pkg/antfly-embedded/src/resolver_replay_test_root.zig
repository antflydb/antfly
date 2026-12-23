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

//! Focused storage-owned resolver replay regressions.
pub const antfly_sources = @import("source_owner_storage.zig");
test {
    _ = @import("storage/db/artifact_input_test.zig");
    _ = @import("storage/db/runtime_callbacks.zig");
    _ = @import("storage/db/resolver_curation.zig");
    _ = @import("storage/db/resolution_runtime.zig");
    _ = @import("storage/db/promotion_runtime.zig");
    _ = @import("storage/db/catalog/resolver_catalog.zig");
    _ = @import("storage/db/db.zig");
}

test "resolver curation routes shared keys but rejects cross-domain aliases and decisions" {
    const std = @import("std");
    const catalog = @import("storage/db/catalog/resolver_catalog.zig");
    const policy = @import("storage/db/resolver_namespace.zig");
    const domains = @import("storage/db/resolver_domain.zig");
    const a = std.testing.allocator;
    const prefix = "knowledge/v1/people/{domain}/";
    const red = "knowledge/v1/people/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/";
    const blue = "knowledge/v1/people/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/";
    const cfg: catalog.ResolverConfig = .{ .name = "facts", .table = "entities", .source_artifact = "kg", .resolution_artifact = "out", .candidate_key_prefix = prefix, .key_template = prefix ++ "{{ slug _entity.text }}" };
    try cfg.validate();
    const encoded = try catalog.serializeCatalog(a, &.{cfg});
    defer a.free(encoded);
    try std.testing.expectEqual(catalog.shared_domain_reader_version, try catalog.catalogReaderVersion(a, encoded));
    try std.testing.expectEqualStrings("knowledge/v1/people/", policy.routePrefix(cfg.key_template));
    try std.testing.expect(policy.keyInNamespace(cfg.key_template, red ++ "alice"));
    try std.testing.expect(!policy.keyInNamespace(cfg.key_template, "knowledge/v1/people/invalid/alice"));
    try std.testing.expectError(error.InvalidResolverConfig, domains.bind(a, prefix, cfg.key_template, "query"));
    var bad = cfg;
    bad.merges = &.{.{ .key = red ++ "alice", .target = red ++ "alice_smith" }};
    try bad.validate();
    bad.merges = &.{.{ .key = red ++ "alice", .target = blue ++ "alice" }};
    try std.testing.expectError(error.InvalidResolverConfig, bad.validate());
    bad = cfg;
    bad.aliases = &.{.{ .key = blue ++ "alice", .target = red ++ "alice" }};
    try std.testing.expectError(error.InvalidResolverConfig, bad.validate());
    bad = cfg;
    bad.suppress_json = "{\"texts\":[\"Alice\"]}";
    try std.testing.expectError(error.InvalidResolverConfig, bad.validate());
    bad = cfg;
    bad.curation_json = "{\"distinct\":[{\"from\":\"" ++ red ++ "alice\",\"to\":\"" ++ blue ++ "alice\"}]}";
    try std.testing.expectError(error.InvalidResolverConfig, bad.validate());
}
