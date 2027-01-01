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

//! The direct writer and mounted public server use the same document
//! workload. Cross-table joins require a coordinated read on mounted owners.
const std = @import("std");
const Client = @import("http_client.zig").ApiHttpClient;
const metadata_openapi = @import("antfly_metadata_openapi");
const test_contract_helpers = @import("test_contract_helpers.zig");

pub fn seed(client: *Client, base_uri: []const u8) !void {
    const batch_body = try test_contract_helpers.normalizeBatchRequest(std.testing.allocator,
        \\{"sync_level":"full_text","inserts":{"doc:a":{"title":"alpha","body":"hello full text world","status":"published","score":10,"created_at":"2026-03-01T00:00:00Z"},"doc:b":{"title":"beta","body":"secondary document","status":"draft","score":3,"created_at":"2026-03-10T00:00:00Z"},"doc:c":{"title":"gamma","body":"hello filtered world","status":"published","score":8,"created_at":"2026-03-20T00:00:00Z"}}}
    );
    defer std.testing.allocator.free(batch_body);
    var batch = try client.fetchBatch(base_uri, "docs", batch_body);
    defer batch.deinit(std.testing.allocator);
    var parsed_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, std.testing.allocator, batch.body, .{});
    defer parsed_batch.deinit();
    try std.testing.expectEqual(@as(i64, 3), parsed_batch.value.inserted.?);

    const customers_batch_body = try test_contract_helpers.normalizeBatchRequest(std.testing.allocator,
        \\{"sync_level":"full_text","inserts":{"cust:a":{"name":"Alice","tier":"gold","address_id":"addr:a"},"cust:b":{"name":"Bob","tier":"silver","address_id":"addr:b"},"cust:z":{"name":"Zoe","tier":"gold","address_id":"addr:z"}}}
    );
    defer std.testing.allocator.free(customers_batch_body);
    var customers_batch = try client.fetchBatch(base_uri, "customers", customers_batch_body);
    defer customers_batch.deinit(std.testing.allocator);
    var parsed_customers_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, std.testing.allocator, customers_batch.body, .{});
    defer parsed_customers_batch.deinit();
    try std.testing.expectEqual(@as(i64, 3), parsed_customers_batch.value.inserted.?);

    const addresses_batch_body = try test_contract_helpers.normalizeBatchRequest(std.testing.allocator,
        \\{"sync_level":"full_text","inserts":{"addr:a":{"city":"Austin","state":"TX"},"addr:b":{"city":"Boston","state":"MA"},"addr:z":{"city":"Zurich","state":"ZH"}}}
    );
    defer std.testing.allocator.free(addresses_batch_body);
    var addresses_batch = try client.fetchBatch(base_uri, "addresses", addresses_batch_body);
    defer addresses_batch.deinit(std.testing.allocator);
    var parsed_addresses_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, std.testing.allocator, addresses_batch.body, .{});
    defer parsed_addresses_batch.deinit();
    try std.testing.expectEqual(@as(i64, 3), parsed_addresses_batch.value.inserted.?);
}

pub fn associate(client: *Client, base_uri: []const u8) !void {
    const joined_batch_body = try test_contract_helpers.normalizeBatchRequest(std.testing.allocator,
        \\{"sync_level":"full_text","transforms":[{"key":"doc:a","operations":[{"op":"$set","path":"customer_id","value":"cust:a"}]},{"key":"doc:b","operations":[{"op":"$set","path":"customer_id","value":"cust:b"}]},{"key":"doc:c","operations":[{"op":"$set","path":"customer_id","value":"cust:missing"}]}]}
    );
    defer std.testing.allocator.free(joined_batch_body);
    var joined_batch = try client.fetchBatch(base_uri, "docs", joined_batch_body);
    defer joined_batch.deinit(std.testing.allocator);
    var parsed_joined_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, std.testing.allocator, joined_batch.body, .{});
    defer parsed_joined_batch.deinit();
    try std.testing.expectEqual(@as(i64, 3), parsed_joined_batch.value.transformed.?);
}

pub fn expectJoins(client: *Client, base_uri: []const u8) !void {
    const join_query_body = try std.testing.allocator.dupe(u8,
        \\{"full_text_search":{"query":"body:hello OR body:secondary"},"fields":["title"],"limit":5,"profile":true,"join":{"right_table":"customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"right_fields":["name","tier"]}}
    );
    defer std.testing.allocator.free(join_query_body);
    var join_query = try client.fetchQuery(base_uri, "docs", join_query_body);
    defer join_query.deinit(std.testing.allocator);
    errdefer std.debug.print("join_query returned {s}\n", .{join_query.body});
    var join_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.testing.allocator, join_query.body, .{});
    defer join_responses.deinit();

    try std.testing.expectEqual(@as(usize, 1), join_responses.value.responses.?.len);
    const join_response = join_responses.value.responses.?[0];
    const join_hits = join_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 2), join_hits.len);
    const base_join_profile = join_response.profile.?.object.get("join").?.object;
    try std.testing.expectEqualStrings("broadcast", base_join_profile.get("strategy_used").?.string);
    // Shared provisioned storage publishes writer-owned runtime cardinalities
    // even in this embedded fixture, so the planner can make the same
    // statistics-aware broadcast decision as a production data server.
    try std.testing.expect(base_join_profile.get("planner_used_stats").?.bool);
    try std.testing.expect(!base_join_profile.get("shuffle_candidate").?.bool);
    try std.testing.expect(!base_join_profile.get("forced_broadcast_fallback").?.bool);

    var saw_alice = false;
    var saw_bob = false;
    for (join_hits) |hit| {
        const source_value = hit._source.?.map;
        try std.testing.expect(source_value.get("customer_id") == null);
        const title = source_value.get("title").?.string;
        const joined_name = source_value.get("customers.name").?.string;
        const joined_tier = source_value.get("customers.tier").?.string;
        if (std.mem.eql(u8, title, "alpha")) {
            saw_alice = true;
            try std.testing.expectEqualStrings("Alice", joined_name);
            try std.testing.expectEqualStrings("gold", joined_tier);
        } else if (std.mem.eql(u8, title, "beta")) {
            saw_bob = true;
            try std.testing.expectEqualStrings("Bob", joined_name);
            try std.testing.expectEqualStrings("silver", joined_tier);
        } else {
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expect(saw_alice);
    try std.testing.expect(saw_bob);

    const shuffle_join_query_body = try std.testing.allocator.dupe(u8,
        \\{"full_text_search":{"query":"body:hello OR body:secondary"},"fields":["title"],"limit":5,"profile":true,"join":{"right_table":"customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"strategy_hint":"shuffle","right_fields":["name","tier"]}}
    );
    defer std.testing.allocator.free(shuffle_join_query_body);
    var shuffle_join_query = try client.fetchQuery(base_uri, "docs", shuffle_join_query_body);
    defer shuffle_join_query.deinit(std.testing.allocator);
    errdefer std.debug.print("shuffle_join_query returned {s}\n", .{shuffle_join_query.body});
    var shuffle_join_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.testing.allocator, shuffle_join_query.body, .{});
    defer shuffle_join_responses.deinit();

    try std.testing.expectEqual(@as(usize, 1), shuffle_join_responses.value.responses.?.len);
    const shuffle_join_profile = shuffle_join_responses.value.responses.?[0].profile.?.object.get("join").?.object;
    try std.testing.expectEqualStrings("shuffle", shuffle_join_profile.get("strategy_used").?.string);
    try std.testing.expectEqual(@as(i64, 2), shuffle_join_profile.get("rows_matched").?.integer);
    try std.testing.expectEqual(@as(i64, 1), shuffle_join_profile.get("rows_unmatched_left").?.integer);
    try std.testing.expect(shuffle_join_profile.get("shuffle_partitions").?.integer > 0);
    try std.testing.expect(!shuffle_join_profile.get("forced_broadcast_fallback").?.bool);

    const filtered_nested_join_query_body = try std.testing.allocator.dupe(u8,
        \\{"full_text_search":{"query":"body:hello OR body:secondary"},"fields":["title"],"limit":5,"profile":true,"join":{"right_table":"customers","join_type":"left","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"right_filters":{"filter_query":{"query":"tier:gold"}},"strategy_hint":"broadcast","nested_join":{"right_table":"addresses","join_type":"left","on":{"left_field":"address_id","right_field":"_id","operator":"eq"},"right_fields":["city"]},"right_fields":["name","addresses.city"]}}
    );
    defer std.testing.allocator.free(filtered_nested_join_query_body);
    var filtered_nested_join_query = try client.fetchQuery(base_uri, "docs", filtered_nested_join_query_body);
    defer filtered_nested_join_query.deinit(std.testing.allocator);
    errdefer std.debug.print("filtered_nested_join_query returned {s}\n", .{filtered_nested_join_query.body});
    var filtered_nested_join_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.testing.allocator, filtered_nested_join_query.body, .{});
    defer filtered_nested_join_responses.deinit();

    try std.testing.expectEqual(@as(usize, 1), filtered_nested_join_responses.value.responses.?.len);
    const filtered_nested_response = filtered_nested_join_responses.value.responses.?[0];
    const filtered_nested_hits = filtered_nested_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 3), filtered_nested_hits.len);
    const join_profile = filtered_nested_response.profile.?.object.get("join").?.object;
    try std.testing.expectEqualStrings("broadcast", join_profile.get("strategy_used").?.string);
    try std.testing.expectEqual(@as(i64, 1), join_profile.get("rows_matched").?.integer);
    try std.testing.expectEqual(@as(i64, 2), join_profile.get("rows_unmatched_left").?.integer);

    var saw_left_alpha = false;
    var saw_left_beta = false;
    var saw_left_gamma = false;
    for (filtered_nested_hits) |hit| {
        const source_value = hit._source.?.map;
        try std.testing.expect(source_value.get("customer_id") == null);
        const title = source_value.get("title").?.string;
        if (std.mem.eql(u8, title, "alpha")) {
            saw_left_alpha = true;
            try std.testing.expectEqualStrings("Alice", source_value.get("customers.name").?.string);
            try std.testing.expectEqualStrings("Austin", source_value.get("customers.addresses.city").?.string);
        } else if (std.mem.eql(u8, title, "beta")) {
            saw_left_beta = true;
            try std.testing.expect(source_value.get("customers.name") == null);
            try std.testing.expect(source_value.get("customers.addresses.city") == null);
        } else if (std.mem.eql(u8, title, "gamma")) {
            saw_left_gamma = true;
            try std.testing.expect(source_value.get("customers.name") == null);
            try std.testing.expect(source_value.get("customers.addresses.city") == null);
        } else {
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expect(saw_left_alpha);
    try std.testing.expect(saw_left_beta);
    try std.testing.expect(saw_left_gamma);

    const right_join_query_body = try std.testing.allocator.dupe(u8,
        \\{"full_text_search":{"query":"body:hello OR body:secondary"},"fields":["title"],"limit":10,"profile":true,"join":{"right_table":"customers","join_type":"right","on":{"left_field":"customer_id","right_field":"_id","operator":"eq"},"right_fields":["name","tier"]}}
    );
    defer std.testing.allocator.free(right_join_query_body);
    var right_join_query = try client.fetchQuery(base_uri, "docs", right_join_query_body);
    defer right_join_query.deinit(std.testing.allocator);
    errdefer std.debug.print("right_join_query returned {s}\n", .{right_join_query.body});
    var right_join_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.testing.allocator, right_join_query.body, .{});
    defer right_join_responses.deinit();

    try std.testing.expectEqual(@as(usize, 1), right_join_responses.value.responses.?.len);
    const right_join_response = right_join_responses.value.responses.?[0];
    const right_join_hits = right_join_response.hits.?.hits.?;
    try std.testing.expectEqual(@as(usize, 3), right_join_hits.len);
    const right_join_profile = right_join_response.profile.?.object.get("join").?.object;
    try std.testing.expectEqualStrings("broadcast", right_join_profile.get("strategy_used").?.string);
    try std.testing.expectEqual(@as(i64, 2), right_join_profile.get("rows_matched").?.integer);
    try std.testing.expectEqual(@as(i64, 1), right_join_profile.get("rows_unmatched_left").?.integer);
    try std.testing.expectEqual(@as(i64, 1), right_join_profile.get("rows_unmatched_right").?.integer);

    var saw_right_alpha = false;
    var saw_right_beta = false;
    var saw_right_zoe = false;
    for (right_join_hits) |hit| {
        const source_value = hit._source.?.map;
        const joined_name = source_value.get("customers.name").?.string;
        if (std.mem.eql(u8, joined_name, "Alice")) {
            saw_right_alpha = true;
            try std.testing.expectEqualStrings("alpha", source_value.get("title").?.string);
        } else if (std.mem.eql(u8, joined_name, "Bob")) {
            saw_right_beta = true;
            try std.testing.expectEqualStrings("beta", source_value.get("title").?.string);
        } else if (std.mem.eql(u8, joined_name, "Zoe")) {
            saw_right_zoe = true;
            try std.testing.expect(source_value.get("title").? == .null);
            try std.testing.expectEqualStrings("gold", source_value.get("customers.tier").?.string);
        } else {
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expect(saw_right_alpha);
    try std.testing.expect(saw_right_beta);
    try std.testing.expect(saw_right_zoe);
}
