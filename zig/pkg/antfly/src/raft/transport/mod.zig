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

pub const http_common = @import("http_common.zig");
pub const http_driver = @import("http_driver.zig");
pub const io_http_executor = @import("../../common/http/io_http_executor.zig");
pub const http_server = @import("http_server.zig");
pub const http_snapshot = @import("http_snapshot.zig");
pub const httpx_runtime = @import("httpx_runtime.zig");
pub const snapshot_transfer = @import("snapshot_transfer.zig");
pub const file_snapshot_store = @import("file_snapshot_store.zig");
pub const host_batch_handler = @import("host_batch_handler.zig");
pub const stack = @import("stack.zig");
pub const routes = @import("routes.zig");
pub const std_http_executor = @import("std_http_executor.zig");
pub const std_http_listener = @import("std_http_listener.zig");

pub const HttpRequest = http_common.HttpRequest;
pub const RequestHeader = http_common.RequestHeader;
pub const HttpHeader = http_common.Header;
pub const HttpResponse = http_common.HttpResponse;
pub const HttpMethod = http_common.Method;
pub const IoHttpExecutor = io_http_executor.IoHttpExecutor;
pub const IoHttpExecutorConfig = io_http_executor.IoHttpExecutorConfig;
pub const RequestExecutor = http_common.RequestExecutor;
pub const HttpFrameDriver = http_driver.HttpFrameDriver;
pub const QuePaxaRouter = @import("../../quepaxa/mod.zig").Router;
pub const QuePaxaFollower = @import("../../quepaxa/mod.zig").Follower;
pub const QuePaxaPeer = @import("../../quepaxa/mod.zig").Peer;
pub const HttpServer = http_server.HttpServer;
pub const HttpSnapshotTransport = http_snapshot.HttpSnapshotTransport;
pub const HttpxRuntime = httpx_runtime.Runtime;
pub const AbsoluteHttpExecutor = httpx_runtime.AbsoluteExecutor;
pub const FileSnapshotStore = file_snapshot_store.FileSnapshotStore;
pub const FileSnapshotStoreConfig = file_snapshot_store.FileSnapshotStoreConfig;
pub const SnapshotArtifactPolicy = file_snapshot_store.SnapshotArtifactPolicy;
pub const HostBatchHandler = host_batch_handler.HostBatchHandler;
pub const HttpTransportStack = stack.HttpTransportStack;
pub const HttpTransportStackConfig = stack.HttpTransportStackConfig;
pub const Routes = routes.Routes;
pub const StdHttpExecutor = std_http_executor.StdHttpExecutor;
pub const StdHttpExecutorConfig = std_http_executor.StdHttpExecutorConfig;
pub const StdHttpListener = std_http_listener.StdHttpListener;
pub const StdHttpListenerConfig = std_http_listener.StdHttpListenerConfig;

test "raft transport module compiles" {
    _ = HttpRequest;
    _ = RequestHeader;
    _ = HttpHeader;
    _ = HttpResponse;
    _ = HttpMethod;
    _ = IoHttpExecutor;
    _ = IoHttpExecutorConfig;
    _ = RequestExecutor;
    _ = HttpFrameDriver;
    _ = HttpServer;
    _ = HttpSnapshotTransport;
    _ = HttpxRuntime;
    _ = AbsoluteHttpExecutor;
    _ = FileSnapshotStore;
    _ = FileSnapshotStoreConfig;
    _ = SnapshotArtifactPolicy;
    _ = HostBatchHandler;
    _ = HttpTransportStack;
    _ = HttpTransportStackConfig;
    _ = Routes;
    _ = StdHttpExecutor;
    _ = StdHttpExecutorConfig;
    _ = StdHttpListener;
    _ = StdHttpListenerConfig;
}
