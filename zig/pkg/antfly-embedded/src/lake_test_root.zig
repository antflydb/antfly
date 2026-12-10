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

pub const antfly_sources = @import("source_owner_storage.zig");

test {
    _ = @import("serverless/query/lake_serving.zig");
    _ = @import("serverless/query/lake_stream.zig");
    _ = @import("serverless/query/lake_parquet_rowgroup.zig");
    _ = @import("serverless/query/lake_parquet_encoded.zig");
    _ = @import("serverless/query/lake_parquet_page.zig");
    _ = @import("serverless/query/lake_parquet_vector.zig");
    _ = @import("serverless/query/lake_parquet_metadata.zig");
    _ = @import("serverless/external_source/mod.zig");
    _ = @import("serverless/external_source/codec.zig");
    _ = @import("serverless/external_source/lake_catalog/mod.zig");
    _ = @import("serverless/lake_host.zig");
    _ = @import("storage/rowsource/identity.zig");
    _ = @import("storage/db/column_source.zig");
    _ = @import("storage/db/native_query_warming.zig");
    _ = @import("storage/db/native_query_reuse.zig");
    _ = @import("sql/lake_cursor.zig");
    _ = @import("sql/lake_values.zig");
}
