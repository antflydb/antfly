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

pub const work_quantum = @import("work_quantum.zig");
pub const ordered_tree = @import("ordered_tree.zig");
pub const ordered_pages = @import("ordered_pages.zig");
pub const transactional_store = @import("transactional_store.zig");
pub const immutable_log = @import("immutable_log.zig");
pub const conditional_root = @import("conditional_root.zig");
pub const wasm_host = @import("wasm_host.zig");
pub const types = @import("types.zig");
pub const operation_metrics = @import("operation_metrics.zig");
pub const client = @import("client.zig");
pub const filesystem = @import("filesystem.zig");
pub const durable_directory = @import("durable_directory.zig");
pub const memory = @import("memory.zig");
pub const s3 = @import("s3.zig");
pub const gcs = @import("gcs.zig");
pub const azure = @import("azure.zig");
pub const s3_compat = @import("s3_compat.zig");
pub const scripted_fault = @import("scripted_fault.zig");
pub const purge = @import("purge.zig");

pub const ObjectRevision = types.ObjectRevision;
pub const ObjectMetadata = types.ObjectMetadata;
pub const ObjectChecksum = types.ObjectChecksum;
pub const ObjectChecksumAlgorithm = types.ObjectChecksumAlgorithm;
pub const ObjectChecksumScope = types.ObjectChecksumScope;
pub const ObjectChecksumType = types.ObjectChecksumType;
pub const VersionRetention = types.VersionRetention;
pub const UploadSource = types.UploadSource;
pub const FileUploadSource = types.FileUploadSource;
pub const PutOptions = types.PutOptions;
pub const PutObjectRequest = types.PutObjectRequest;
pub const BucketOptions = types.BucketOptions;
pub const GetOptions = types.GetOptions;
pub const GetObjectRequest = types.GetObjectRequest;
pub const StatOptions = types.StatOptions;
pub const CancellationToken = types.CancellationToken;
pub const DeleteOptions = types.DeleteOptions;
pub const ListOptions = types.ListOptions;
pub const ListObjectVersionsOptions = types.ListObjectVersionsOptions;
pub const ByteRange = types.ByteRange;
pub const PutResult = types.PutResult;
pub const GetResult = types.GetResult;
pub const ObjectPart = types.ObjectPart;
pub const ObjectAttributes = types.ObjectAttributes;
pub const ListEntry = types.ListEntry;
pub const ListResult = types.ListResult;
pub const ObjectVersionEntry = types.ObjectVersionEntry;
pub const ListObjectVersionsResult = types.ListObjectVersionsResult;
pub const StoredCopy = types.StoredCopy;
pub const ListStoredCopiesOptions = types.ListStoredCopiesOptions;
pub const ListStoredCopiesResult = types.ListStoredCopiesResult;

pub const Client = client.Client;
pub const FilesystemClient = filesystem.FilesystemClient;
pub const MemoryClient = memory.MemoryClient;
pub const ScriptedFaultClient = scripted_fault.Client;
pub const S3 = s3;
pub const Gcs = gcs;
pub const Azure = azure;

pub const S3Scheme = s3_compat.Scheme;
pub const S3AddressingStyle = s3_compat.AddressingStyle;
pub const S3Credentials = s3_compat.Credentials;
pub const S3Config = s3_compat.Config;
pub const S3EndpointResolution = s3_compat.EndpointResolution;
pub const S3RequestShape = s3_compat.RequestShape;
pub const S3Path = s3_compat.S3Path;
pub const resolveS3EndpointAlloc = s3_compat.resolveEndpointAlloc;
pub const s3CredentialsFromEnvAlloc = s3_compat.credentialsFromEnvAlloc;
pub const parseCanonicalS3UrlAlloc = s3_compat.parseCanonicalS3UrlAlloc;
pub const extractBucketFromS3UrlAlloc = s3_compat.extractBucketFromUrlAlloc;
pub const s3ObjectUriAlloc = s3_compat.objectUriAlloc;
pub const s3PutObjectShapeAlloc = s3_compat.putObjectShapeAlloc;

test "objectstore module compiles" {
    _ = work_quantum;
    _ = purge;
    _ = ordered_tree;
    _ = ordered_pages;
    _ = immutable_log;
    _ = conditional_root;
    _ = transactional_store;
    _ = types;
    _ = client;
    _ = filesystem;
    _ = memory;
    _ = s3;
    _ = gcs;
    _ = azure;
    _ = azure.auth;
    _ = ordered_reads;
    _ = parallel;
    _ = transfer;
    _ = s3_compat;
    _ = scripted_fault;
    _ = wasm_host;
    _ = ObjectMetadata;
    _ = PutOptions;
    _ = GetOptions;
    _ = StatOptions;
    _ = CancellationToken;
    _ = DeleteOptions;
    _ = ListOptions;
    _ = ListObjectVersionsOptions;
    _ = ByteRange;
    _ = PutResult;
    _ = GetResult;
    _ = ObjectPart;
    _ = ObjectAttributes;
    _ = ListEntry;
    _ = ListResult;
    _ = ObjectVersionEntry;
    _ = ListObjectVersionsResult;
    _ = Client;
    _ = FilesystemClient;
    _ = MemoryClient;
    _ = ScriptedFaultClient;
    _ = S3;
    _ = Gcs;
    _ = Azure;
    _ = S3Scheme;
    _ = S3AddressingStyle;
    _ = S3Credentials;
    _ = S3Config;
    _ = S3EndpointResolution;
    _ = S3RequestShape;
    _ = S3Path;
    _ = resolveS3EndpointAlloc;
    _ = s3CredentialsFromEnvAlloc;
    _ = parseCanonicalS3UrlAlloc;
    _ = extractBucketFromS3UrlAlloc;
    _ = s3ObjectUriAlloc;
    _ = s3PutObjectShapeAlloc;
}

/// Bounded fan-out for independent requests to one provider.
pub const ordered_reads = @import("ordered_reads.zig");
pub const parallel = @import("parallel.zig");
pub const transfer = @import("transfer.zig");

/// Shared strict HTTP/provider timestamp parsing.
pub const retention_time = @import("retention_time.zig");

test {
    _ = @import("storage_tls_test.zig");
}
