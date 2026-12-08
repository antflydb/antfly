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
const credential_safety = @import("../common/credential_safety.zig");
const embeddings_openapi = @import("antfly_embeddings_openapi");

/// Written by identities before embedder input types were derived from model
/// capabilities. Accepted on read and ignored: what a model accepts does not
/// change the vectors it produces.
pub const legacy_identity_multimodal_field = "multimodal";

pub const ComparisonConfig = struct {
    provider: []const u8,
    model: []const u8,
    url: ?[]const u8,
    region: ?[]const u8 = null,
    location: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    request_format: ?[]const u8 = null,
    task_encoding: ?[]const u8 = null,
    input_type: ?[]const u8 = null,
    truncate: ?[]const u8 = null,
    retrieval: ?embeddings_openapi.EmbeddingRetrievalConfig = null,
    model_identity: ?[]const u8 = null,
};

pub fn sparseFlag(value: std.json.Value) !?bool {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const version = object.get("version") orelse return null;
    if (version != .integer) return error.InvalidEmbeddingArtifactProducer;
    if (version.integer < 2) return null;
    if (version.integer != 2) return error.InvalidEmbeddingArtifactProducer;
    const sparse = object.get("sparse") orelse return error.InvalidEmbeddingArtifactProducer;
    return switch (sparse) {
        .bool => |enabled| enabled,
        else => error.InvalidEmbeddingArtifactProducer,
    };
}

/// Parse a credential-free v2 identity. Unversioned executable recipes return null.
/// The comparison configuration borrows its strings from the identity.
pub fn parse(value: std.json.Value) !?ComparisonConfig {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    _ = (try sparseFlag(value)) orelse return null;
    var fields = object.iterator();
    while (fields.next()) |field| {
        const allowed = std.mem.eql(u8, field.key_ptr.*, "version") or
            std.mem.eql(u8, field.key_ptr.*, "provider") or
            std.mem.eql(u8, field.key_ptr.*, "model") or
            std.mem.eql(u8, field.key_ptr.*, "endpoint") or
            std.mem.eql(u8, field.key_ptr.*, "region") or
            std.mem.eql(u8, field.key_ptr.*, "project_id") or
            std.mem.eql(u8, field.key_ptr.*, "request_format") or
            std.mem.eql(u8, field.key_ptr.*, "task_encoding") or
            std.mem.eql(u8, field.key_ptr.*, "sparse") or
            // Identities written before input types were derived from
            // capabilities carry this; it no longer affects identity.
            std.mem.eql(u8, field.key_ptr.*, legacy_identity_multimodal_field) or
            std.mem.eql(u8, field.key_ptr.*, "input_type") or
            std.mem.eql(u8, field.key_ptr.*, "truncate") or
            std.mem.eql(u8, field.key_ptr.*, "query_input_type") or
            std.mem.eql(u8, field.key_ptr.*, "document_input_type") or
            std.mem.eql(u8, field.key_ptr.*, "query_instruction") or
            std.mem.eql(u8, field.key_ptr.*, "model_identity");
        if (!allowed) return error.InvalidEmbeddingArtifactProducer;
    }
    if (object.get("url") != null or object.get("api_url") != null or object.get("base_url") != null)
        return error.InvalidEmbeddingArtifactProducer;

    const provider = object.get("provider") orelse return error.InvalidEmbeddingArtifactProducer;
    const model = object.get("model") orelse return error.InvalidEmbeddingArtifactProducer;
    const endpoint = object.get("endpoint") orelse return error.InvalidEmbeddingArtifactProducer;
    if (provider != .string or provider.string.len == 0 or
        model != .string or
        endpoint != .string or endpoint.string.len == 0)
    {
        return error.InvalidEmbeddingArtifactProducer;
    }
    if (credential_safety.containsSecretReference(endpoint.string) or credential_safety.urlContainsCredentials(endpoint.string))
        return error.InvalidEmbeddingArtifactProducer;
    const embedded = std.mem.eql(u8, endpoint.string, "antfly:embedded");
    if (embedded and !std.mem.eql(u8, provider.string, "antfly"))
        return error.InvalidEmbeddingArtifactProducer;

    const optionalString = struct {
        fn get(source: std.json.ObjectMap, name: []const u8) !?[]const u8 {
            const field = source.get(name) orelse return null;
            if (field != .string) return error.InvalidEmbeddingArtifactProducer;
            return field.string;
        }
    }.get;
    if (object.get(legacy_identity_multimodal_field)) |field| {
        if (field != .bool) return error.InvalidEmbeddingArtifactProducer;
    }
    // The identity uses a provider-neutral region field; execution uses the
    // provider's own configuration spelling. Never re-resolve a pinned Vertex
    // location from the comparison process's environment.
    const pinned_region = try optionalString(object, "region");
    const vertex = std.mem.eql(u8, provider.string, "vertex");
    const retrieval: embeddings_openapi.EmbeddingRetrievalConfig = .{
        .query_input_type = try optionalString(object, "query_input_type"),
        .document_input_type = try optionalString(object, "document_input_type"),
        .query_instruction = try optionalString(object, "query_instruction"),
    };
    return .{
        .provider = provider.string,
        .model = model.string,
        .url = if (embedded) null else endpoint.string,
        .region = if (vertex) null else pinned_region,
        .location = if (vertex) pinned_region else null,
        .project_id = try optionalString(object, "project_id"),
        .request_format = try optionalString(object, "request_format"),
        .task_encoding = try optionalString(object, "task_encoding"),
        .input_type = try optionalString(object, "input_type"),
        .truncate = try optionalString(object, "truncate"),
        .retrieval = if (retrieval.query_input_type != null or retrieval.document_input_type != null or retrieval.query_instruction != null) retrieval else null,
        .model_identity = try optionalString(object, "model_identity"),
    };
}
