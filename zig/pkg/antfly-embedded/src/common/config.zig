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
const record_reader = @import("antfly-json").records;
const builtin = @import("builtin");
const common_openapi = @import("antfly_common_openapi");
const inference_config_openapi = @import("antfly_inference_config_openapi");
const logging_openapi = @import("antfly_logging_openapi");
const middleware_openapi = @import("antfly_middleware_openapi");
const scraping = @import("antfly_scraping");
const scraping_openapi = @import("antfly_scraping_openapi");
const s3_openapi = @import("antfly_s3_openapi");
const provider_registry = @import("provider_registry.zig");
const secrets = @import("secrets.zig");
const transcribing = @import("antfly_transcribing");
const readers = @import("antfly_readers");
const synthesizing = @import("antfly_synthesizing");
const platform = @import("antfly_platform");
const graph_work_budget = @import("../graph/work_budget.zig");

const default_max_shard_size_bytes: u64 = 64 * 1024 * 1024;

pub const StorageEngine = common_openapi.StorageEngine;
const default_max_shards_per_table: u32 = 20;
const default_config_shards_per_table: u32 = 3;
const default_standalone_shards_per_table: u32 = 1;
pub const default_health_port: u16 = 4200;
pub const default_query_max_concurrent_requests: u32 = 32;
pub const default_write_max_concurrent_requests: u32 = 16;
pub const default_inference_max_concurrent_requests: u32 = 32;
pub const default_mcp_max_tool_result_bytes: u32 = 96 * 1024;
pub const minimum_mcp_max_tool_result_bytes: u32 = 512;
pub const default_backup_operation_timeout_ms: u64 = 60 * 60 * 1_000;
pub const max_backup_operation_timeout_ms: u64 = 24 * 60 * 60 * 1_000;
pub const provider_recipe_migration = @import("provider_recipe_migration.zig");
pub const provider_transport_route = @import("provider_transport_route.zig");
pub const default_inference_connection_id = "default-inference";
pub const named_inference_connection_id = "named-inference";
pub const local_inference_connection_id = "local-inference";

pub const DeploymentMode = enum {
    embedded,
    distributed,
    standalone,
    serverless,

    pub fn isStandalone(self: DeploymentMode) bool {
        return self == .standalone;
    }

    pub fn supportsLite(self: DeploymentMode) bool {
        return self == .standalone or self == .embedded;
    }
};

pub const primary_key_policy = @import("primary_key_policy.zig");
pub const TenantProfile = @import("tenant_profile.zig").Profile;
pub const TenantAdmission = @import("tenant_profile.zig").Admission;

pub const Config = struct {
    registry: provider_registry.Registry,
    transcribers: transcribing.Registry,
    readers: readers.Registry,
    text_to_speech: synthesizing.Registry,
    public_inference: PublicInferenceConfig = .{},
    auth_enabled: bool = false,
    tenant_isolation: ?TenantProfile = null,
    deployment_mode: DeploymentMode = .distributed,
    health_enabled: bool = true,
    health_port: ?u16 = null,
    log: ?logging_openapi.Config = null,
    server_tls_configured: bool = false,
    cors: ?CorsConfig = null,
    resources: platform.resource_policy.Resources = .{},
    mcp: McpConfig = .{},
    pgwire: ?PgwireConfig = null,
    backup: BackupConfig = .{},
    metadata: MetadataConfig = .{},
    storage: StorageConfig = .{},
    lake_cache: LakeCacheConfig = .{},
    lake_indexes: LakeIndexConfig = .{},
    transaction_sessions: TransactionSessionConfig = .{},
    ha: ?HotStandbyConfig = null,
    inference: InferenceConfig = .{},
    remote_content: ?RemoteContentConfig = null,
    connections: ConnectionsConfig = .{},
    connectors: ConnectorsConfig = .{},
    shard_allocation: ShardAllocationConfig = .{},

    pub const PublicInferenceConfig = struct {
        enabled: bool = false,
        default_timeout_ms: u32 = 120_000,
        max_timeout_ms: u32 = 3_600_000,

        pub fn validate(self: PublicInferenceConfig) !void {
            if (self.default_timeout_ms == 0 or self.default_timeout_ms > self.max_timeout_ms or self.max_timeout_ms > 3_600_000)
                return error.InvalidConfig;
        }

        /// Parse every occurrence to reject duplicate budgets before dispatch.
        /// Existing ingress deadlines may narrow this budget, never extend it.
        pub fn deadline(self: PublicInferenceConfig, headers: anytype, now: u64, existing: ?u64) !u64 {
            try self.validate();
            var timeout_ms = self.default_timeout_ms;
            var seen = false;
            for (headers) |entry| if (std.ascii.eqlIgnoreCase(entry.name, "X-Antfly-Inference-Timeout-Ms")) {
                if (seen or entry.value.len == 0) return error.InvalidInferenceRequest;
                seen = true;
                for (entry.value) |byte| if (byte < '0' or byte > '9') return error.InvalidInferenceRequest;
                timeout_ms = std.fmt.parseUnsigned(u32, entry.value, 10) catch return error.InvalidInferenceRequest;
                if (timeout_ms == 0 or timeout_ms > self.max_timeout_ms) return error.InvalidInferenceRequest;
            };
            return @min(now +| @as(u64, timeout_ms) * std.time.ns_per_ms, existing orelse std.math.maxInt(u64));
        }
    };

    pub const McpConfig = struct {
        /// Zero disables the serialized MCP tool-result compatibility guard.
        max_tool_result_bytes: u32 = default_mcp_max_tool_result_bytes,
    };

    pub const PgwireConfig = struct {
        enabled: bool = false,
        bind_host: ?[]const u8 = null,
        bind_port: u16 = 5432,
        max_connections: u16 = 32,
        max_transactions: u16 = 8,
        max_transaction_waiters: u16 = 32,
        max_session_bytes: u32 = 256 << 20,
        max_retained_bytes: u32 = 128 << 20,
        transaction_wait_timeout_ms: u32 = 5000,
        idle_timeout_ms: u32 = 60000,
        idle_transaction_timeout_ms: u32 = 60000,
        externally_protected_transport: bool = false,
        /// Publication selected at slot creation for native no-snapshot mode.
        /// START_REPLICATION must request the same bound publication.
        replication_publication: ?[]const u8 = null,
        replication_spool: ?ReplicationSpool = null,

        pub const ReplicationSpool = struct {
            directory: []const u8,
            namespace: [32]u8,
            keyring_path: ?[]const u8 = null,

            fn deinit(self: ReplicationSpool, alloc: std.mem.Allocator) void {
                alloc.free(self.directory);
                if (self.keyring_path) |path| alloc.free(path);
            }
        };
    };

    pub const BackupConfig = struct {
        /// End-to-end execution ceiling for one table or cluster backup. The
        /// durable writer lease remains a separate cleanup safety envelope.
        operation_timeout_ms: u64 = default_backup_operation_timeout_ms,
    };

    fn parseGenerationBatching(alloc: std.mem.Allocator, raw: ?std.json.Value) !platform.inference_settings.GenerationBatching {
        const object = raw orelse return .{};
        const value = object.object.get("generation_batching") orelse return .{};
        const parsed = try record_reader.parseFromValue(platform.inference_settings.GenerationBatching, alloc, value, .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        return parsed.value;
    }

    fn parseCooperativeExecution(alloc: std.mem.Allocator, raw: ?std.json.Value) !platform.inference_settings.CooperativeExecution {
        const object = raw orelse return .{};
        const value = object.object.get("cooperative_execution") orelse return .{};
        const parsed = try record_reader.parseFromValue(platform.inference_settings.CooperativeExecution, alloc, value, .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        return parsed.value;
    }

    pub const MetadataConfig = struct {
        pub const NodeUrl = struct {
            node_id: u64,
            url: []u8,
        };

        orchestration_urls: []NodeUrl = &.{},
        raft_urls: []NodeUrl = &.{},

        pub fn deinit(self: *MetadataConfig, alloc: std.mem.Allocator) void {
            for (self.orchestration_urls) |entry| alloc.free(entry.url);
            if (self.orchestration_urls.len > 0) alloc.free(self.orchestration_urls);
            for (self.raft_urls) |entry| alloc.free(entry.url);
            if (self.raft_urls.len > 0) alloc.free(self.raft_urls);
            self.* = undefined;
        }
    };

    /// The Zig HTTP server currently relies on trusted reverse-proxy TLS
    /// termination. Every role must reject a configured server TLS block
    /// instead of silently serving plaintext.
    pub fn validateServerTlsConfig(configured: bool) !void {
        if (configured) return error.ServerTlsUnsupported;
    }

    pub const LakeCacheConfig = struct {
        enabled: bool = true,
        root: ?[]u8 = null,
        keyring_path: ?[]u8 = null,
        max_memory_bytes: usize = 64 * 1024 * 1024,
        max_disk_bytes: usize = 10 * 1024 * 1024 * 1024,
        max_entries: usize = 16_384,
        max_write_queue_bytes: usize = 32 * 1024 * 1024,
        max_write_queue_entries: usize = 16,
        protected_bytes: usize = 256 * 1024 * 1024,
    };
    pub const LakeIndexConfig = struct {
        /// Opt in after upgrading all writers; ownership is durably fenced.
        serving_cuts: struct { enabled: bool = false } = .{},
        /// Optional verified identity construction owns an independent scratch
        /// quota. Exhaustion selects physical rebuilding, never unavailability.
        row_identity: struct { max_spill_bytes: u64 = 1024 * 1024 * 1024 } = .{},
        /// Enable retention certificates only after qualifying the configured
        /// provider's exact-version retention enforcement. Generation pinning
        /// and ordinary complete auditing do not require this option.
        cloud_generations: struct { qualified_retention: bool = false } = .{},
        /// Optional planning prefetch; required reads and publication proofs remain authoritative.
        navigation_warming: struct { enabled: bool = true } = .{},
        query_cursors: struct {
            retention_ms: u64 = 300_000,
            /// Per-shard disposable local cursor cache.
            max_native_cuts: usize = 64,
            max_native_retained_bytes: u64 = 64 * 1024 * 1024 * 1024,
            /// Store-wide durable bindings and conservative inventory bytes.
            max_durable_native_cuts: usize = 4096,
            max_durable_native_bytes: u64 = 64 * 1024 * 1024 * 1024,
            /// One optional local checkpoint; never a speculative durable upload.
            max_native_warm_bytes: u64 = 256 * 1024 * 1024,
            /// Explicit opt-in only. Serverless immutable reads use their own pins.
            background_warming: ?bool = null,
        } = .{},
        text_cache: struct {
            /// Maximum corpus admitted by one streaming ranking window.
            admission_window_segments: u8 = 64,
            admission_window_bytes: u64 = 32 * 1024 * 1024,
            max_seekable_artifact_bytes: u64 = 64 * 1024 * 1024 * 1024,
            max_heap_bytes: usize = 256 * 1024 * 1024,
        } = .{},
        artifact_gc: struct {
            enabled: bool = true,
            dry_run: bool = false,
            interval_ms: u64 = 30_000,
            max_deleted: usize = 4096,
            max_marked: usize = 262144,
            max_read_bytes: u64 = 512 * 1024 * 1024,
        } = .{},

        pub fn nativeSnapshotWarmingEnabled(self: LakeIndexConfig, deployment: DeploymentMode) bool {
            _ = deployment;
            return self.query_cursors.background_warming orelse false;
        }
    };

    pub const ManagedRangeFiles = struct {
        field_keyring: []u8,
        operator_secret_file: []u8,

        fn deinit(self: ManagedRangeFiles, a: std.mem.Allocator) void {
            a.free(self.field_keyring);
            a.free(self.operator_secret_file);
        }
    };

    pub const ArtifactProtection = struct {
        keyring_path: []u8,
        namespace: []u8,

        retained: []const Retained = &.{},
        collect_plaintext_root: ?[]u8 = null,

        pub const Retained = struct {
            connection: []u8,
            bucket: []u8,
            prefix: []u8,
            keyring_path: []u8,
            namespace: []u8,

            pub fn policy(self: Retained) ArtifactProtection {
                return .{ .keyring_path = self.keyring_path, .namespace = self.namespace };
            }
            pub fn location(self: Retained) ObjectStorageLocation {
                return .{ .connection = self.connection, .bucket = self.bucket, .prefix = self.prefix };
            }
            fn deinit(self: Retained, a: std.mem.Allocator) void {
                inline for (@typeInfo(Retained).@"struct".field_names) |name| a.free(@field(self, name));
            }
            fn parseEntry(a: std.mem.Allocator, raw: std.json.Value) !Retained {
                if (raw != .object or !objectContainsOnly(raw.object, &.{ "connection", "bucket", "prefix", "keyring_path", "namespace" })) return error.InvalidConfig;
                const connection = try requiredStringFieldDup(a, raw.object, "connection");
                errdefer a.free(connection);
                const bucket = try requiredStringFieldDup(a, raw.object, "bucket");
                errdefer a.free(bucket);
                const prefix = try requiredStringFieldDup(a, raw.object, "prefix");
                errdefer a.free(prefix);
                const path = try parseKeyringPath(a, raw.object);
                errdefer a.free(path);
                return .{ .connection = connection, .bucket = bucket, .prefix = prefix, .keyring_path = path, .namespace = try requiredStringFieldDup(a, raw.object, "namespace") };
            }
        };

        fn deinit(self: ArtifactProtection, a: std.mem.Allocator) void {
            a.free(self.keyring_path);
            a.free(self.namespace);
            if (self.collect_plaintext_root) |root| a.free(root);
            for (self.retained) |entry| entry.deinit(a);
            a.free(self.retained);
        }

        pub fn identity(self: ArtifactProtection) ![32]u8 {
            var id: [32]u8 = undefined;
            if (self.namespace.len != 64) return error.InvalidConfig;
            _ = std.fmt.hexToBytes(&id, self.namespace) catch return error.InvalidConfig;
            if (std.mem.allEqual(u8, &id, 0)) return error.InvalidConfig;
            return id;
        }

        fn parse(a: std.mem.Allocator, raw: std.json.Value) !ArtifactProtection {
            if (raw != .object or !objectContainsOnly(raw.object, &.{ "keyring_path", "namespace", "retained", "collect_plaintext_root" })) return error.InvalidConfig;
            const path = try parseKeyringPath(a, raw.object);
            errdefer a.free(path);
            const namespace = try requiredStringFieldDup(a, raw.object, "namespace");
            errdefer a.free(namespace);
            var result = ArtifactProtection{ .keyring_path = path, .namespace = namespace };
            const active = try result.identity();
            result.collect_plaintext_root = try optionalStringFieldDup(a, raw.object, "collect_plaintext_root");
            errdefer if (result.collect_plaintext_root) |root| a.free(root);
            if (result.collect_plaintext_root) |root| {
                if (!std.fs.path.isAbsolute(root) or root.len > 4096 or std.mem.indexOfScalar(u8, root, 0) != null or !std.mem.eql(u8, std.fs.path.basename(root), "artifacts")) return error.InvalidConfig;
                var parts = std.mem.splitScalar(u8, root[1..], '/');
                while (parts.next()) |part| if (part.len == 0 or std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return error.InvalidConfig;
            }
            if (raw.object.get("retained")) |list| {
                if (list != .array or list.array.items.len > 256) return error.InvalidConfig;
                const entries = try a.alloc(Retained, list.array.items.len);
                var count: usize = 0;
                errdefer {
                    for (entries[0..count]) |entry| entry.deinit(a);
                    a.free(entries);
                }
                for (list.array.items, 0..) |item, index| {
                    entries[index] = try Retained.parseEntry(a, item);
                    count += 1;
                    const id = try entries[index].policy().identity();
                    if (std.meta.eql(active, id)) return error.InvalidConfig;
                    for (entries[0..index]) |prior| if (std.meta.eql(try prior.policy().identity(), id)) return error.InvalidConfig;
                }
                result.retained = entries;
            }
            return result;
        }
    };

    /// Lake and serverless caches can mix decrypted ranges from every
    /// table and object store. Resolve at node scope before opening files.
    pub fn allowsPlaintextQueryCache(config: *const Config) bool {
        if (config.lake_cache.keyring_path != null) return false;
        if (config.pgwire) |pg| if (pg.replication_spool) |spool| {
            if (spool.keyring_path != null) return false;
        };
        const storage = &config.storage;
        return storage.artifact_protection == null and storage.lite_file_keyring == null and
            storage.primary_keyring_dir == null and storage.snapshot_keyring_dir == null and
            storage.managed_range_files == null and storage.managed_grant_secret_file == null;
    }

    pub const StorageConfig = struct {
        artifact_protection: ?ArtifactProtection = null,
        engine: common_openapi.StorageEngine = .local,
        lite_path: ?[]u8 = null,
        lite_fsync: bool = true,
        lite_file_keyring: ?[]u8 = null,
        local_base_dir: ?[]u8 = null,
        primary_keyring_dir: ?[]u8 = null,
        snapshot_keyring_dir: ?[]u8 = null,
        managed_range_files: ?ManagedRangeFiles = null,
        managed_grant_secret_file: ?[]u8 = null,
        object_connection: ?[]u8 = null,
        object_bucket: ?[]u8 = null,
        object_prefix: ?[]u8 = null,
        object_lanes: ObjectStorageLanes = .{},
        artifacts: ObjectStorageLocation = .{},

        pub fn snapshotKeyRegistry(self: *const StorageConfig) primary_key_policy.SnapshotRegistry {
            return .{ .directory = self.snapshot_keyring_dir };
        }

        pub fn primaryKeyRegistry(self: *const StorageConfig) primary_key_policy.Registry {
            return .{ .directory = self.primary_keyring_dir };
        }

        pub fn loadManagedGrantSecret(self: *const StorageConfig, a: std.mem.Allocator, io: std.Io) !?[]u8 {
            const path = self.managed_grant_secret_file orelse return null;
            const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(4096));
            errdefer {
                std.crypto.secureZero(u8, bytes);
                a.free(bytes);
            }
            if (bytes.len < 32) return error.InvalidConfig;
            return bytes;
        }

        pub fn deinit(self: *StorageConfig, alloc: std.mem.Allocator) void {
            if (self.lite_path) |value| alloc.free(value);
            if (self.lite_file_keyring) |value| alloc.free(value);
            if (self.local_base_dir) |value| alloc.free(value);
            if (self.primary_keyring_dir) |value| alloc.free(value);
            if (self.snapshot_keyring_dir) |value| alloc.free(value);
            if (self.managed_range_files) |files| files.deinit(alloc);
            if (self.managed_grant_secret_file) |path| alloc.free(path);
            if (self.object_connection) |value| alloc.free(value);
            if (self.object_bucket) |value| alloc.free(value);
            if (self.object_prefix) |value| alloc.free(value);
            if (self.artifact_protection) |policy| policy.deinit(alloc);
            self.object_lanes.deinit(alloc);
            self.artifacts.deinit(alloc);
            self.* = undefined;
        }
    };

    pub const ObjectStorageLocation = struct {
        connection: ?[]u8 = null,
        bucket: ?[]u8 = null,
        prefix: ?[]u8 = null,

        pub fn deinit(self: *ObjectStorageLocation, alloc: std.mem.Allocator) void {
            if (self.connection) |value| alloc.free(value);
            if (self.bucket) |value| alloc.free(value);
            if (self.prefix) |value| alloc.free(value);
            self.* = .{};
        }
    };

    pub const ObjectStorageLanes = struct {
        artifacts: ObjectStorageLocation = .{},
        manifests: ObjectStorageLocation = .{},
        wal: ObjectStorageLocation = .{},
        progress: ObjectStorageLocation = .{},
        catalog: ObjectStorageLocation = .{},

        pub fn deinit(self: *ObjectStorageLanes, alloc: std.mem.Allocator) void {
            self.artifacts.deinit(alloc);
            self.manifests.deinit(alloc);
            self.wal.deinit(alloc);
            self.progress.deinit(alloc);
            self.catalog.deinit(alloc);
            self.* = .{};
        }
    };

    pub const TransactionSessionConfig = struct {
        ttl_seconds: u64 = 3600,
        cleanup_interval_seconds: u64 = 60,
        max_count: usize = 1024,
        max_record_bytes: usize = 16 * 1024 * 1024,
        max_savepoints: usize = 64,
    };

    /// Settings shared by standalone startup and the standby admin CLI.
    pub const HotStandbyConfig = struct {
        admin_url: ?[]const u8 = null,
        admin_token_env: ?[]const u8 = null,
        cluster_id: ?u64 = null,
        shard_id: ?u64 = null,
        table_id: ?u64 = null,
        timeline_id: ?u64 = null,
        epoch: ?u64 = null,
        primary_log: ?[]const u8 = null,
        primary_slots: ?[]const u8 = null,
        primary_node_id: ?[]const u8 = null,
        seed_capture_root: ?[]const u8 = null,
        standby_log: ?[]const u8 = null,
        standby_progress: ?[]const u8 = null,
        standby_node_id: ?[]const u8 = null,
        standby_upstream_url: ?[]const u8 = null,
        standby_slot: ?[]const u8 = null,
        sync_mode: ?[]const u8 = null,
        sync_selection: ?[]const u8 = null,
        sync_required: ?usize = null,
        sync_standbys: []const []const u8 = &.{},
        sync_failure: ?[]const u8 = null,
        retention_max_lag_lsn: ?u64 = null,
        retention_max_retained_bytes: ?u64 = null,
        retention_max_retained_age_ns: ?u64 = null,
        fence_wal: ?[]const u8 = null,
        former_primary_log: ?[]const u8 = null,

        pub fn wantsPrimary(self: HotStandbyConfig) bool {
            return self.primary_log != null or self.primary_slots != null;
        }

        pub fn wantsStandby(self: HotStandbyConfig) bool {
            return self.standby_log != null or self.standby_progress != null;
        }

        pub fn deinit(self: *HotStandbyConfig, alloc: std.mem.Allocator) void {
            inline for (.{
                "admin_url",       "admin_token_env",      "primary_log",  "primary_slots",
                "primary_node_id", "seed_capture_root",    "standby_log",  "standby_progress",
                "standby_node_id", "standby_upstream_url", "standby_slot", "sync_mode",
                "sync_selection",  "sync_failure",         "fence_wal",    "former_primary_log",
            }) |field| {
                if (@field(self, field)) |value| alloc.free(value);
            }
            for (self.sync_standbys) |name| alloc.free(name);
            if (self.sync_standbys.len > 0) alloc.free(self.sync_standbys);
            self.* = undefined;
        }
    };

    pub const InferenceConfig = struct {
        pub const KernelJitConfig = struct {
            pub const Mode = enum {
                off,
                shadow,
                on,
                required,
            };

            mode: Mode = .off,
            cache_dir: ?[]u8 = null,
            max_cache_bytes_mb: usize = 1024,
            preload_budget_ms: u64 = 300_000,

            pub fn validate(self: KernelJitConfig) !void {
                if (self.cache_dir) |path| {
                    if (path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null)
                        return error.InvalidKernelJitCacheDir;
                }
                if (self.preload_budget_ms < 1_000 or self.preload_budget_ms > 3_600_000)
                    return error.InvalidKernelJitPreloadBudget;
                if (self.max_cache_bytes_mb > 1024 * 1024)
                    return error.InvalidKernelJitCacheBudget;
            }

            pub fn deinit(self: *KernelJitConfig, alloc: std.mem.Allocator) void {
                if (self.cache_dir) |value| alloc.free(value);
                self.* = undefined;
            }
        };

        pub const PromptCacheConfig = struct {
            pub const Mode = enum {
                simple,
                block_hash,
                radix,
            };

            enabled: bool = false,
            mode: Mode = .block_hash,
            max_bytes_mb: usize = 512,
            min_tokens: usize = 64,
            ttl_ms: u64 = 300_000,
        };
        pub const WarmModelConfig = struct {
            pub const CudaPrecision = enum { auto, fp32, fp16, bf16 };
            pub const ResidencyMode = enum {
                auto,
                resident,
                streamed,
            };

            cuda_precision: ?CudaPrecision = null,
            kind: []u8,
            name: []u8,
            pin: bool = true,
            backend: ?[]u8 = null,
            format: ?[]u8 = null,
            quantization: ?[]u8 = null,
            residency_mode: ?ResidencyMode = null,
            memory_budget_mb: ?u32 = null,

            pub fn deinit(self: *WarmModelConfig, alloc: std.mem.Allocator) void {
                alloc.free(self.kind);
                alloc.free(self.name);
                if (self.backend) |value| alloc.free(value);
                if (self.format) |value| alloc.free(value);
                if (self.quantization) |value| alloc.free(value);
                self.* = undefined;
            }
        };

        api_url: ?[]u8 = null,
        api_key: ?[]u8 = null,
        models_dir: ?[]u8 = null,
        ml_dir: ?[]u8 = null,
        content_security: ?ContentSecurityConfig = null,
        s3_credentials: ?S3CredentialsConfig = null,
        preload: []WarmModelConfig = &.{},
        kernel_jit: KernelJitConfig = .{},
        prompt_cache: PromptCacheConfig = .{},
        keep_alive: ?[]u8 = null,
        // True only when `antfly inference run`'s merged config (nested
        // `inference.prompt_cache`) explicitly set a `prompt_cache` object.
        // `PromptCacheConfig.enabled` defaults to false once that object is
        // present, but the run server's own built-in default is enabled=true;
        // this flag lets callers keep that default when the key is absent
        // entirely. Never populated by the generic `Config.parseFromSlice`
        // openapi path.
        prompt_cache_configured: bool = false,
        generation_batching: platform.inference_settings.GenerationBatching = .{},
        cooperative_execution: platform.inference_settings.CooperativeExecution = .{},
        max_loaded_models: ?i64 = null,
        http_max_body_mb: usize = 10,

        pub fn deinit(self: *InferenceConfig, alloc: std.mem.Allocator) void {
            if (self.api_url) |value| alloc.free(value);
            if (self.api_key) |value| alloc.free(value);
            if (self.models_dir) |value| alloc.free(value);
            if (self.ml_dir) |value| alloc.free(value);
            if (self.content_security) |*security| security.deinit(alloc);
            if (self.s3_credentials) |*credentials| credentials.deinit(alloc);
            for (self.preload) |*model| model.deinit(alloc);
            if (self.preload.len > 0) alloc.free(self.preload);
            self.kernel_jit.deinit(alloc);
            if (self.keep_alive) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    pub const S3CredentialsConfig = scraping.S3CredentialsConfig;
    pub const ContentSecurityConfig = scraping.ContentSecurityConfig;

    pub const CorsConfig = struct {
        enabled: ?bool = null,
        /// Omitted or empty origins deny cross-origin access; "*" is explicit opt-in.
        allowed_origins: ?[]const []u8 = null,
        allowed_methods: ?[]const []u8 = null,
        allowed_headers: ?[]const []u8 = null,
        exposed_headers: ?[]const []u8 = null,
        allow_credentials: ?bool = null,
        max_age: ?u32 = null,

        pub fn deinit(self: *CorsConfig, alloc: std.mem.Allocator) void {
            if (self.allowed_origins) |values| freeOwnedStringSlice(alloc, values);
            if (self.allowed_methods) |values| freeOwnedStringSlice(alloc, values);
            if (self.allowed_headers) |values| freeOwnedStringSlice(alloc, values);
            if (self.exposed_headers) |values| freeOwnedStringSlice(alloc, values);
            self.* = undefined;
        }
    };

    pub const S3CredentialConfig = scraping.S3CredentialConfig;
    pub const HTTPCredentialConfig = scraping.HTTPCredentialConfig;
    pub const RemoteContentConfig = scraping.RemoteContentConfig;

    pub const ConnectionsConfig = std.StringArrayHashMapUnmanaged(ConnectionConfig);

    /// Integration policy, separate from named connections and login providers.
    pub const ConnectorsConfig = struct {
        chatgpt: struct { enabled: ?bool = null } = .{},

        pub fn allowsLocalChatGPT(self: @This()) bool {
            return self.chatgpt.enabled orelse true;
        }
    };

    pub const ConnectionKind = enum {
        inference,
        web_search,
        external_io,
        cdc,
    };

    pub const ExternalIoProtocol = enum {
        s3,
        gcs,
        azure_blob,
        filesystem,
        http,
    };

    pub const S3AddressingStyle = enum { path, virtual_hosted };
    pub const BucketProvisioning = enum { require_existing, create_if_missing };
    pub const AwsCredentialSource = enum { default, static, profile, web_identity };
    pub const GcsCredentialSource = scraping.GcsCredentialSource;
    pub const AzureCredentialSource = scraping.AzureCredentialSource;
    pub const AzureCredentialConfig = scraping.AzureCredentialConfig;

    pub const AwsCredentialConfig = struct {
        source: AwsCredentialSource = .default,
        access_key_id: ?[]u8 = null,
        secret_access_key: ?[]u8 = null,
        session_token: ?[]u8 = null,
        profile: ?[]u8 = null,
        shared_credentials_file: ?[]u8 = null,
        role_arn: ?[]u8 = null,
        token_file: ?[]u8 = null,
        session_name: ?[]u8 = null,
        sts_endpoint: ?[]u8 = null,

        pub fn deinit(self: *AwsCredentialConfig, alloc: std.mem.Allocator) void {
            if (self.access_key_id) |value| alloc.free(value);
            if (self.secret_access_key) |value| alloc.free(value);
            if (self.session_token) |value| alloc.free(value);
            if (self.profile) |value| alloc.free(value);
            if (self.shared_credentials_file) |value| alloc.free(value);
            if (self.role_arn) |value| alloc.free(value);
            if (self.token_file) |value| alloc.free(value);
            if (self.session_name) |value| alloc.free(value);
            if (self.sts_endpoint) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    pub const GcsCredentialConfig = scraping.GcsCredentialConfig;

    pub const ConnectionConfig = struct {
        display_name: ?[]u8 = null,
        provider: ?[]u8 = null,
        kind: ConnectionKind,
        capabilities: []const []u8 = &.{},
        inference: ?InferenceConnectionConfig = null,
        web_search: ?WebSearchConnectionConfig = null,
        external_io: ?ExternalIoConnectionConfig = null,
        cdc: ?CdcConnectionConfig = null,

        pub fn deinit(self: *ConnectionConfig, alloc: std.mem.Allocator) void {
            if (self.display_name) |value| alloc.free(value);
            if (self.provider) |value| alloc.free(value);
            freeOwnedStringSlice(alloc, self.capabilities);
            if (self.inference) |*inference| inference.deinit(alloc);
            if (self.web_search) |*web_search| web_search.deinit(alloc);
            if (self.external_io) |*external_io| external_io.deinit(alloc);
            if (self.cdc) |*cdc| cdc.deinit(alloc);
            self.* = undefined;
        }
    };

    pub const InferenceConnectionConfig = struct {
        provider: []u8,
        url: ?[]u8 = null,
        discovery_url: ?[]u8 = null,
        api_key: ?[]u8 = null,
        tls_ca_file: ?[]u8 = null,
        allow_private_ips: ?bool = null,
        headers: std.StringArrayHashMapUnmanaged([]u8) = .empty,
        attribution: ?InferenceAttribution = null,

        region: ?[]u8 = null,
        project_id: ?[]u8 = null,
        location: ?[]u8 = null,
        credentials_path: ?[]u8 = null,
        workspace_id: ?[]u8 = null,
        account_id: ?[]u8 = null,
        gateway_id: ?[]u8 = null,
        max_image_input_tokens: ?u64 = null,
        names: []const []u8 = &.{},
        configured_model_types: []const []u8 = &.{},

        pub const InferenceAttribution = struct {
            header: []u8,
            principals: std.StringArrayHashMapUnmanaged([]u8) = .empty,
            workloads: std.StringArrayHashMapUnmanaged([]u8) = .empty,
            tenants: std.StringArrayHashMapUnmanaged([]u8) = .empty,
            projects: std.StringArrayHashMapUnmanaged([]u8) = .empty,

            fn deinit(self: *InferenceAttribution, alloc: std.mem.Allocator) void {
                alloc.free(self.header);
                deinitInferenceHeaderMap(alloc, &self.principals);
                deinitInferenceHeaderMap(alloc, &self.workloads);
                deinitInferenceHeaderMap(alloc, &self.tenants);
                deinitInferenceHeaderMap(alloc, &self.projects);
            }
        };

        /// Resolve per-invocation secrets into a supplied arena, then bind the
        /// caller's transport limits to this operator-configured destination.
        pub fn clientConfig(self: InferenceConnectionConfig, arena: std.mem.Allocator, secret_store: ?*secrets.FileStore, base: @import("httpx").ClientConfig) !@import("httpx").ClientConfig {
            return self.clientConfigForPrincipal(arena, secret_store, base, null);
        }

        pub fn clientConfigForPrincipal(self: InferenceConnectionConfig, arena: std.mem.Allocator, secret_store: ?*secrets.FileStore, base: @import("httpx").ClientConfig, principal: ?[]const u8) !@import("httpx").ClientConfig {
            return self.clientConfigForIdentity(arena, secret_store, base, if (principal) |name| .{ .principal = name } else null);
        }

        pub fn clientConfigForIdentity(self: InferenceConnectionConfig, arena: std.mem.Allocator, secret_store: ?*secrets.FileStore, base: @import("httpx").ClientConfig, identity: ?InferenceAttributionIdentity) !@import("httpx").ClientConfig {
            return self.clientConfigForIdentityWithDefaultURL(arena, secret_store, base, identity, null);
        }

        pub fn clientConfigForIdentityWithDefaultURL(self: InferenceConnectionConfig, arena: std.mem.Allocator, secret_store: ?*secrets.FileStore, base: @import("httpx").ClientConfig, identity: ?InferenceAttributionIdentity, default_url: ?[]const u8) !@import("httpx").ClientConfig {
            var config = try self.transportConfigWithDefaultURL(base, default_url);
            config.default_headers = try resolveInferenceHeadersForIdentity(arena, secret_store, self.headers, self.attribution, identity);
            return config;
        }

        pub fn transportConfig(self: InferenceConnectionConfig, base: @import("httpx").ClientConfig) !@import("httpx").ClientConfig {
            return self.transportConfigWithDefaultURL(base, null);
        }

        pub fn transportConfigWithDefaultURL(self: InferenceConnectionConfig, base: @import("httpx").ClientConfig, default_url: ?[]const u8) !@import("httpx").ClientConfig {
            const url = self.url orelse default_url orelse return error.ConnectionURLMissing;
            if (!validInferenceURL(url)) return error.InvalidConnectionURL;
            var config = base;
            config.equivalent_route = try @import("provider_transport_route.zig").configured();
            config.request_origin = @import("httpx").Uri.parse(url) catch return error.InvalidConnectionURL;
            config.base_url = null;
            config.tls_ca_file = self.tls_ca_file;
            config.address_filter = inferenceAddressFilter(self.allow_private_ips) orelse config.address_filter;
            config.verify_ssl = true;
            config.cookies_enabled = false;
            return config;
        }

        pub fn deinit(self: *InferenceConnectionConfig, alloc: std.mem.Allocator) void {
            alloc.free(self.provider);
            if (self.url) |value| alloc.free(value);
            if (self.discovery_url) |value| alloc.free(value);
            if (self.api_key) |value| alloc.free(value);
            if (self.tls_ca_file) |value| alloc.free(value);
            if (self.region) |value| alloc.free(value);
            if (self.project_id) |value| alloc.free(value);
            if (self.location) |value| alloc.free(value);
            if (self.credentials_path) |value| alloc.free(value);
            if (self.workspace_id) |value| alloc.free(value);
            if (self.account_id) |value| alloc.free(value);
            if (self.gateway_id) |value| alloc.free(value);
            deinitInferenceHeaderMap(alloc, &self.headers);
            if (self.attribution) |*attribution| attribution.deinit(alloc);
            freeOwnedStringSlice(alloc, self.names);
            freeOwnedStringSlice(alloc, self.configured_model_types);
            self.* = undefined;
        }
    };

    pub const WebSearchConnectionConfig = struct {
        service: ?[]u8 = null,
        max_results: ?u32 = null,
        timeout_ms: ?u32 = null,
        safe_search: ?bool = null,
        language: ?[]u8 = null,
        region: ?[]u8 = null,
        include_content: ?bool = null,
        include_highlights: ?bool = null,
        api_key: ?[]u8 = null,
        endpoint: ?[]u8 = null,
        project_id: ?[]u8 = null,
        location: ?[]u8 = null,
        data_store: ?[]u8 = null,
        serving_config: ?[]u8 = null,
        credentials_path: ?[]u8 = null,
        include_domains: []const []u8 = &.{},
        exclude_domains: []const []u8 = &.{},

        pub fn deinit(self: *WebSearchConnectionConfig, alloc: std.mem.Allocator) void {
            if (self.service) |value| alloc.free(value);
            if (self.language) |value| alloc.free(value);
            if (self.region) |value| alloc.free(value);
            if (self.api_key) |value| alloc.free(value);
            if (self.endpoint) |value| alloc.free(value);
            if (self.project_id) |value| alloc.free(value);
            if (self.location) |value| alloc.free(value);
            if (self.data_store) |value| alloc.free(value);
            if (self.serving_config) |value| alloc.free(value);
            if (self.credentials_path) |value| alloc.free(value);
            freeOwnedStringSlice(alloc, self.include_domains);
            freeOwnedStringSlice(alloc, self.exclude_domains);
            self.* = undefined;
        }
    };

    pub const ExternalIoConnectionConfig = struct {
        protocol: ExternalIoProtocol,
        endpoint: ?[]u8 = null,
        region: ?[]u8 = null,
        sse_kms_key_id: ?[]u8 = null,
        addressing_style: S3AddressingStyle = .virtual_hosted,
        bucket_provisioning: BucketProvisioning = .require_existing,
        buckets: []const []u8 = &.{},
        prefix: ?[]u8 = null,
        hosts: []const []u8 = &.{},
        headers: std.StringArrayHashMapUnmanaged([]u8) = .{},
        credentials: AwsCredentialConfig = .{},
        gcs_credentials: GcsCredentialConfig = .{},
        azure_credentials: AzureCredentialConfig = .{},
        /// Azure storage account name.
        account: ?[]u8 = null,
        project_id: ?[]u8 = null,
        upload_endpoint: ?[]u8 = null,
        root: ?[]u8 = null,
        use_ssl: ?bool = null,

        pub fn deinit(self: *ExternalIoConnectionConfig, alloc: std.mem.Allocator) void {
            if (self.endpoint) |value| alloc.free(value);
            if (self.region) |value| alloc.free(value);
            if (self.sse_kms_key_id) |value| alloc.free(value);
            freeOwnedStringSlice(alloc, self.buckets);
            if (self.prefix) |value| alloc.free(value);
            freeOwnedStringSlice(alloc, self.hosts);
            var it = self.headers.iterator();
            while (it.next()) |entry| {
                alloc.free(entry.key_ptr.*);
                alloc.free(entry.value_ptr.*);
            }
            self.headers.deinit(alloc);
            self.credentials.deinit(alloc);
            self.gcs_credentials.deinit(alloc);
            self.azure_credentials.deinit(alloc);
            if (self.account) |value| alloc.free(value);
            if (self.project_id) |value| alloc.free(value);
            if (self.upload_endpoint) |value| alloc.free(value);
            if (self.root) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    pub const azure_credential_fields = [_][]const u8{ "account_key", "sas_token", "tenant_id", "client_id", "client_secret", "token_file", "authority_host" };

    /// Owned credential material for an external-I/O client snapshot.
    /// The node config retains `${secret:...}` references; callers resolve an
    /// owned snapshot immediately before constructing a client so rotations
    /// take effect without a process restart.
    pub const ResolvedExternalIoCredentials = struct {
        aws: AwsCredentialConfig = .{},
        gcs: GcsCredentialConfig = .{},
        azure: AzureCredentialConfig = .{},

        pub fn deinit(self: *ResolvedExternalIoCredentials, alloc: std.mem.Allocator) void {
            self.aws.deinit(alloc);
            self.gcs.deinit(alloc);
            self.azure.deinit(alloc);
            self.* = undefined;
        }

        pub fn apply(self: *const ResolvedExternalIoCredentials, external: ExternalIoConnectionConfig) ExternalIoConnectionConfig {
            var resolved = external;
            resolved.credentials = self.aws;
            resolved.gcs_credentials = self.gcs;
            resolved.azure_credentials = self.azure;
            return resolved;
        }
    };

    pub fn resolveExternalIoCredentials(
        alloc: std.mem.Allocator,
        external: ExternalIoConnectionConfig,
        secret_store: ?*secrets.FileStore,
    ) !ResolvedExternalIoCredentials {
        var resolved = ResolvedExternalIoCredentials{
            .aws = .{ .source = external.credentials.source },
            .gcs = .{ .source = external.gcs_credentials.source },
            .azure = .{ .source = external.azure_credentials.source },
        };
        errdefer resolved.deinit(alloc);

        resolved.aws.access_key_id = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.access_key_id);
        resolved.aws.secret_access_key = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.secret_access_key);
        resolved.aws.session_token = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.session_token);
        resolved.aws.profile = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.profile);
        resolved.aws.shared_credentials_file = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.shared_credentials_file);
        resolved.aws.role_arn = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.role_arn);
        resolved.aws.token_file = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.token_file);
        resolved.aws.session_name = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.session_name);
        resolved.aws.sts_endpoint = try resolveOptionalConnectionSecret(alloc, secret_store, external.credentials.sts_endpoint);

        resolved.gcs.bearer_token = try resolveOptionalConnectionSecret(alloc, secret_store, external.gcs_credentials.bearer_token);
        resolved.gcs.service_account_json = try resolveOptionalConnectionSecret(alloc, secret_store, external.gcs_credentials.service_account_json);
        resolved.gcs.credentials_path = try resolveOptionalConnectionSecret(alloc, secret_store, external.gcs_credentials.credentials_path);
        resolved.gcs.scope = try resolveOptionalConnectionSecret(alloc, secret_store, external.gcs_credentials.scope);

        inline for (azure_credential_fields) |name| {
            @field(resolved.azure, name) = try resolveOptionalConnectionSecret(alloc, secret_store, @field(external.azure_credentials, name));
        }
        return resolved;
    }

    pub const CdcConnectionConfig = struct {
        provider: []u8,
        dsn: ?[]u8 = null,
        table_name: ?[]u8 = null,
        source_ordinal: ?u32 = null,
        external_table: ?[]u8 = null,
        slot_name: ?[]u8 = null,
        publication_name: ?[]u8 = null,

        pub fn deinit(self: *CdcConnectionConfig, alloc: std.mem.Allocator) void {
            alloc.free(self.provider);
            if (self.dsn) |value| alloc.free(value);
            if (self.table_name) |value| alloc.free(value);
            if (self.external_table) |value| alloc.free(value);
            if (self.slot_name) |value| alloc.free(value);
            if (self.publication_name) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    pub const ShardAllocationConfig = struct {
        default_shards_per_table: u32 = default_config_shards_per_table,
        max_shard_size_bytes: u64 = default_max_shard_size_bytes,
        min_shard_size_bytes: u64 = 0,
        min_shards_per_table: u32 = 1,
        max_shards_per_table: u32 = default_max_shards_per_table,
        disable_shard_alloc: bool = true,
        auto_range_transition_per_table_limit: u32 = 1,
        auto_range_transition_cluster_limit: u32 = 1,
        shard_cooldown_millis: u64 = 60 * std.time.ms_per_s,
        min_shard_merge_age_millis: u64 = 5 * 60 * std.time.ms_per_s,
    };

    pub fn parseFromSlice(alloc: std.mem.Allocator, raw: []const u8) !Config {
        return try parseFromSliceWithSecrets(alloc, raw, null);
    }

    pub fn parseFromSliceWithSecrets(
        alloc: std.mem.Allocator,
        raw: []const u8,
        secret_store: ?*secrets.FileStore,
    ) !Config {
        return try parseFromSliceWithSecretsForDeployment(alloc, raw, secret_store, null);
    }

    const ConfigInput = struct {
        parsed: std.json.Parsed(std.json.Value),
        unresolved: ?std.json.Parsed(std.json.Value) = null,
        replacements: std.ArrayList([]u8) = .empty,

        fn init(alloc: std.mem.Allocator, raw: []const u8, store: ?*secrets.FileStore) !ConfigInput {
            var input: ConfigInput = .{ .parsed = try parseConfigTree(alloc, raw) };
            errdefer input.deinit(alloc);
            const root = input.parsed.value.object;
            if (root.contains("ha")) return error.InvalidConfig;
            if (root.get("secrets")) |value| {
                var secret_config = try secrets.parseConfig(alloc, value);
                secret_config.deinit();
            }
            try resolveSecretReferencesInValue(alloc, &input.parsed.value, store, &input.replacements, .config_root);
            // Only startup substitutions change the registry-adjusted tree.
            // Preserve references for consumers resolving credentials at use time.
            if (input.replacements.items.len != 0) input.unresolved = try parseConfigTree(alloc, raw);
            return input;
        }

        fn deinit(self: *ConfigInput, alloc: std.mem.Allocator) void {
            if (self.unresolved) |*tree| tree.deinit();
            for (self.replacements.items) |value| alloc.free(value);
            self.replacements.deinit(alloc);
            self.parsed.deinit();
        }

        fn parseConfigTree(alloc: std.mem.Allocator, raw: []const u8) !std.json.Parsed(std.json.Value) {
            var tree = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .allocate = .alloc_always });
            errdefer tree.deinit();
            try @import("model_replacement.zig").applyRegistry(tree.arena.allocator(), &tree.value);
            return tree;
        }
    };

    pub fn parseFromSliceWithSecretsForDeployment(
        alloc: std.mem.Allocator,
        raw: []const u8,
        secret_store: ?*secrets.FileStore,
        expected_deployment: ?DeploymentMode,
    ) !Config {
        var config_input = try ConfigInput.init(alloc, raw, secret_store);
        defer config_input.deinit(alloc);
        const root = config_input.parsed.value.object;
        const raw_root = if (config_input.unresolved) |*tree| tree.value.object else root;
        if (root.contains("public_inference")) try validateObjectMemberFields(root, "public_inference", &.{ "enabled", "default_timeout_ms", "max_timeout_ms" });
        const public_inference_enabled = if (root.get("public_inference")) |policy|
            try optionalBoolField(policy.object, "enabled") orelse false
        else
            false;
        const public_inference: PublicInferenceConfig = if (root.get("public_inference")) |policy| .{
            .enabled = public_inference_enabled,
            .default_timeout_ms = try optionalU32Field(policy.object, "default_timeout_ms") orelse 120_000,
            .max_timeout_ms = try optionalU32Field(policy.object, "max_timeout_ms") orelse 3_600_000,
        } else .{};
        try public_inference.validate();
        platform.inference_settings.validateCanonicalLocations(root) catch return error.InvalidConfig;
        const resources = if (root.get("resources")) |value|
            platform.resource_policy.Resources.parse(alloc, value) catch return error.InvalidConfig
        else
            platform.resource_policy.Resources{};
        var mcp_max_tool_result_bytes = default_mcp_max_tool_result_bytes;
        if (root.get("mcp")) |mcp_value| {
            try validateObjectMemberFields(root, "mcp", &.{"max_tool_result_bytes"});
            const mcp_object = switch (mcp_value) {
                .object => |object| object,
                else => return error.InvalidConfig,
            };
            mcp_max_tool_result_bytes = try optionalU32Field(mcp_object, "max_tool_result_bytes") orelse default_mcp_max_tool_result_bytes;
            if (mcp_max_tool_result_bytes != 0 and
                mcp_max_tool_result_bytes < minimum_mcp_max_tool_result_bytes)
            {
                return error.InvalidConfig;
            }
        }
        var backup_operation_timeout_ms = default_backup_operation_timeout_ms;
        if (root.get("backup")) |backup_value| {
            try validateObjectMemberFields(root, "backup", &.{"operation_timeout_seconds"});
            const backup_object = switch (backup_value) {
                .object => |object| object,
                else => return error.InvalidConfig,
            };
            const timeout_seconds = try optionalU64Field(backup_object, "operation_timeout_seconds") orelse
                default_backup_operation_timeout_ms / 1_000;
            if (timeout_seconds == 0 or timeout_seconds > max_backup_operation_timeout_ms / 1_000)
                return error.InvalidConfig;
            backup_operation_timeout_ms = timeout_seconds * 1_000;
        }

        var validated = record_reader.parseFromValue(common_openapi.Config, alloc, config_input.parsed.value, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidConfig,
        };
        defer validated.deinit();

        const deployment_mode = try deploymentModeFromObject(root, expected_deployment);
        try validateStorageFromOpenApi(deployment_mode, root, validated.value.storage);
        const lake_cache = try parseLakeCacheConfig(alloc, root.get("lake_cache"));
        errdefer if (lake_cache.root) |path| alloc.free(path);
        errdefer if (lake_cache.keyring_path) |path| alloc.free(path);
        const lake_indexes = try parseLakeIndexConfig(alloc, root.get("lake_indexes"));
        var storage_config = try storageFromOpenApi(alloc, validated.value.storage, root.get("storage"));
        errdefer storage_config.deinit(alloc);
        var connections = try parseConnectionsConfig(alloc, root.get("connections"));
        errdefer deinitConnectionsConfig(alloc, &connections);
        try validateStorageConnections(&storage_config, &connections);
        var connectors: ConnectorsConfig = .{};
        if (root.get("connectors")) |value| {
            try validateObjectMemberFields(root, "connectors", &.{"chatgpt"});
            if (value.object.get("chatgpt")) |chatgpt| {
                try validateObjectMemberFields(value.object, "chatgpt", &.{"enabled"});
                connectors.chatgpt.enabled = try optionalBoolField(chatgpt.object, "enabled");
            }
        }

        var registry = try provider_registry.Registry.parseFromValue(alloc, .{ .object = raw_root });
        errdefer registry.deinit();
        inline for (.{ .{ "extractor_configs", "models.extract" }, .{ "rewriter_configs", "models.rewrite" }, .{ "predictor_configs", "models.predict" } }) |binding_kind| {
            for (@field(registry, binding_kind[0]).values()) |binding| {
                if (binding.generator != null) continue;
                if (std.mem.eql(u8, binding.connection, local_inference_connection_id)) continue;
                if (std.mem.eql(u8, binding.connection, default_inference_connection_id)) {
                    const inference = root.get("inference") orelse return error.InvalidConfig;
                    if (inference != .object or inference.object.get("api_url") == null) return error.InvalidConfig;
                    continue;
                }
                const connection = connections.get(binding.connection) orelse return error.InvalidConfig;
                if (connection.kind != .inference) return error.InvalidConfig;
                const configured = connection.inference orelse return error.InvalidConfig;
                if (!std.mem.eql(u8, configured.provider, "antfly")) return error.InvalidConfig;
                var qualified = false;
                for (connection.capabilities) |capability| {
                    if (std.mem.eql(u8, capability, binding_kind[1])) qualified = true;
                }
                if (!qualified) return error.InvalidConfig;
            }
        }
        var transcribers = if (root.get("transcribers")) |transcribers_value|
            try transcribing.Registry.parseFromValue(alloc, transcribers_value)
        else
            transcribing.Registry.init(alloc);
        errdefer transcribers.deinit();
        var reader_registry = if (root.get("readers")) |readers_value|
            try readers.Registry.parseFromValue(alloc, readers_value)
        else
            readers.Registry.init(alloc);
        errdefer reader_registry.deinit();
        var text_to_speech = if (root.get("text_to_speech")) |text_to_speech_value|
            try synthesizing.Registry.parseFromValue(alloc, text_to_speech_value)
        else
            synthesizing.Registry.init(alloc);
        errdefer text_to_speech.deinit();

        const prompt_cache = if (validated.value.inference) |inference|
            try promptCacheFromOpenApi(inference.prompt_cache)
        else
            Config.InferenceConfig.PromptCacheConfig{};
        var kernel_jit = if (validated.value.inference) |inference|
            try kernelJitFromOpenApi(alloc, inference.kernel_jit)
        else
            Config.InferenceConfig.KernelJitConfig{};
        errdefer kernel_jit.deinit(alloc);
        var pgwire: ?PgwireConfig = null;
        if (root.get("pgwire")) |value| {
            try validateObjectMemberFields(root, "pgwire", &.{ "enabled", "bind_host", "bind_port", "max_connections", "max_transactions", "max_transaction_waiters", "max_session_bytes", "max_retained_bytes", "transaction_wait_timeout_ms", "idle_timeout_ms", "idle_transaction_timeout_ms", "externally_protected_transport", "replication_publication", "replication_spool" });
            const object = switch (value) {
                .object => |object| object,
                else => return error.InvalidConfig,
            };
            const port = try optionalU32Field(object, "bind_port") orelse 5432;
            const connections_count = try optionalU32Field(object, "max_connections") orelse 32;
            const defaults = PgwireConfig{};
            const transactions = try optionalU32Field(object, "max_transactions") orelse defaults.max_transactions;
            const waiters = try optionalU32Field(object, "max_transaction_waiters") orelse defaults.max_transaction_waiters;
            const session_bytes = try optionalU32Field(object, "max_session_bytes") orelse defaults.max_session_bytes;
            const retained_bytes = try optionalU32Field(object, "max_retained_bytes") orelse defaults.max_retained_bytes;
            if (session_bytes == 0 or retained_bytes == 0) return error.InvalidConfig;
            const wait_ms = try optionalU32Field(object, "transaction_wait_timeout_ms") orelse defaults.transaction_wait_timeout_ms;
            const idle_ms = try optionalU32Field(object, "idle_timeout_ms") orelse defaults.idle_timeout_ms;
            const idle_transaction_ms = try optionalU32Field(object, "idle_transaction_timeout_ms") orelse defaults.idle_transaction_timeout_ms;
            if (idle_ms == 0 or idle_transaction_ms == 0) return error.InvalidConfig;
            if (transactions == 0 or transactions > 65535 or waiters > 65535 or wait_ms == 0) return error.InvalidConfig;
            if (port == 0 or port > 65535 or connections_count == 0 or connections_count > 65535) return error.InvalidConfig;
            const host = if (object.get("bind_host")) |host| switch (host) {
                .string => |string| string,
                else => return error.InvalidConfig,
            } else null;
            if (host) |name| if (name.len == 0 or name.len > 253) return error.InvalidConfig;
            const publication = if (object.get("replication_publication")) |name| switch (name) {
                .string => |string| string,
                else => return error.InvalidConfig,
            } else null;
            if (publication) |name| {
                if (name.len == 0 or name.len > 63 or !std.unicode.utf8ValidateSlice(name) or std.mem.indexOfScalar(u8, name, 0) != null)
                    return error.InvalidConfig;
            }
            const spool: ?PgwireConfig.ReplicationSpool = if (object.get("replication_spool")) |spool_value| spool_config: {
                try validateObjectMemberFields(object, "replication_spool", &.{ "directory", "namespace", "keyring_path" });
                const fields = spool_value.object;
                const directory = fields.get("directory") orelse return error.InvalidConfig;
                const namespace = fields.get("namespace") orelse return error.InvalidConfig;
                if (directory != .string or namespace != .string or
                    !std.fs.path.isAbsolute(directory.string) or directory.string.len > 4096 or
                    std.mem.indexOfScalar(u8, directory.string, 0) != null or namespace.string.len != 64)
                    return error.InvalidConfig;
                var id: [32]u8 = undefined;
                _ = std.fmt.hexToBytes(&id, namespace.string) catch return error.InvalidConfig;
                if (std.mem.allEqual(u8, &id, 0)) return error.InvalidConfig;
                const keyring = if (fields.get("keyring_path")) |path| keyring: {
                    if (path != .string or !std.fs.path.isAbsolute(path.string) or path.string.len > 4096 or
                        std.mem.indexOfScalar(u8, path.string, 0) != null) return error.InvalidConfig;
                    break :keyring try alloc.dupe(u8, path.string);
                } else null;
                errdefer if (keyring) |path| alloc.free(path);
                break :spool_config .{ .directory = try alloc.dupe(u8, directory.string), .namespace = id, .keyring_path = keyring };
            } else null;
            errdefer if (spool) |parsed_spool| parsed_spool.deinit(alloc);
            const owned_publication = if (publication) |name| try alloc.dupe(u8, name) else null;
            errdefer if (owned_publication) |name| alloc.free(name);
            pgwire = .{
                .enabled = try optionalBoolField(object, "enabled") orelse false,
                .bind_port = @intCast(port),
                .max_connections = @intCast(connections_count),
                .max_transactions = @intCast(transactions),
                .max_transaction_waiters = @intCast(waiters),
                .max_session_bytes = session_bytes,
                .max_retained_bytes = retained_bytes,
                .transaction_wait_timeout_ms = wait_ms,
                .idle_timeout_ms = idle_ms,
                .idle_transaction_timeout_ms = idle_transaction_ms,
                .externally_protected_transport = try optionalBoolField(object, "externally_protected_transport") orelse false,
                .bind_host = if (host) |name| try alloc.dupe(u8, name) else null,
                .replication_publication = owned_publication,
                .replication_spool = spool,
            };
        }
        errdefer if (pgwire) |wire| {
            if (wire.bind_host) |host| alloc.free(host);
            if (wire.replication_publication) |publication| alloc.free(publication);
            if (wire.replication_spool) |spool| spool.deinit(alloc);
        };
        // Selecting the tenant profile always selects authentication. An
        // explicit contradiction remains a configuration error.
        const auth_enabled = try optionalBoolField(root, "enable_auth") orelse (root.get("tenant_isolation") != null);
        const tenant_profile: ?TenantProfile = if (root.get("tenant_isolation")) |input| blk: {
            if (!auth_enabled) return error.InvalidConfig;
            var parsed = record_reader.parseFromValue(TenantProfile, alloc, input, .{}) catch return error.InvalidConfig;
            defer parsed.deinit();
            var profile = parsed.value;
            try profile.validate();
            if (pgwire) |wire| {
                if (wire.enabled and (!profile.pgwire_reads or wire.replication_publication != null or wire.replication_spool != null)) return error.InvalidConfig;
            }
            try profile.cloneTables(alloc);
            break :blk profile;
        } else null;
        errdefer if (tenant_profile) |profile| profile.freeTables(alloc);
        return .{
            .tenant_isolation = tenant_profile,
            .pgwire = pgwire,
            .connectors = connectors,
            .registry = registry,
            .transcribers = transcribers,
            .readers = reader_registry,
            .text_to_speech = text_to_speech,
            .public_inference = public_inference,
            .auth_enabled = auth_enabled,
            .deployment_mode = deployment_mode,
            .health_enabled = try optionalBoolField(root, "health_enabled") orelse true,
            .health_port = if (validated.value.health_port) |value|
                std.math.cast(u16, value) orelse return error.InvalidConfig
            else
                default_health_port,
            .log = validated.value.log,
            .server_tls_configured = if (root.get("tls")) |v| v != .null else false,
            .cors = if (validated.value.cors) |cors| try corsFromOpenApi(alloc, cors) else null,
            .resources = resources,
            .mcp = .{ .max_tool_result_bytes = mcp_max_tool_result_bytes },
            .backup = .{ .operation_timeout_ms = backup_operation_timeout_ms },
            .metadata = try parseMetadataConfig(
                alloc,
                root,
                if (validated.value.metadata) |metadata| metadata.orchestration_urls else null,
            ),
            .storage = storage_config,
            .lake_cache = lake_cache,
            .lake_indexes = lake_indexes,
            .transaction_sessions = try transactionSessionConfigFromOpenApi(validated.value.transaction_sessions),
            .ha = try hotStandbyConfigFromOpenApi(alloc, validated.value.hot_standby),
            .inference = if (validated.value.inference) |inference| .{
                .api_url = if (inference.api_url) |url| (if (url.len > 0) try alloc.dupe(u8, url) else null) else null,
                .api_key = try rawOptionalStringField(alloc, raw_root.get("inference"), "api_key"),
                .models_dir = if (inference.models_dir) |value| try alloc.dupe(u8, value) else null,
                .ml_dir = if (inference.ml_dir) |value| try alloc.dupe(u8, value) else null,
                .content_security = if (inference.content_security) |security| try contentSecurityFromOpenApi(alloc, security) else null,
                .s3_credentials = try parseRawInferenceS3Credentials(alloc, raw_root, inference.s3_credentials),
                .preload = try parseInferencePreloadModels(alloc, raw_root.get("inference")),
                .kernel_jit = kernel_jit,
                .prompt_cache = prompt_cache,
                .keep_alive = if (inference.keep_alive) |value| try alloc.dupe(u8, value) else null,
                .generation_batching = try parseGenerationBatching(alloc, raw_root.get("inference")),
                .cooperative_execution = try parseCooperativeExecution(alloc, raw_root.get("inference")),
                .max_loaded_models = inference.max_loaded_models,
                .http_max_body_mb = if (inference.http_max_body_mb) |value| std.math.cast(usize, value) orelse return error.InvalidConfig else 10,
            } else .{},
            .remote_content = try remoteContentForConnections(alloc, raw_root.get("remote_content"), &connections),
            .connections = connections,
            .shard_allocation = .{
                .default_shards_per_table = try optionalU32Field(root, "default_shards_per_table") orelse if (deployment_mode.supportsLite()) default_standalone_shards_per_table else default_config_shards_per_table,
                .max_shard_size_bytes = try optionalU64Field(root, "max_shard_size_bytes") orelse default_max_shard_size_bytes,
                .min_shard_size_bytes = try optionalU64Field(root, "min_shard_size_bytes") orelse 0,
                .min_shards_per_table = try optionalU32Field(root, "min_shards_per_table") orelse 1,
                .max_shards_per_table = try optionalU32Field(root, "max_shards_per_table") orelse default_max_shards_per_table,
                .disable_shard_alloc = try optionalBoolField(root, "disable_shard_alloc") orelse true,
                .auto_range_transition_per_table_limit = try optionalU32Field(root, "auto_range_transition_per_table_limit") orelse 1,
                .auto_range_transition_cluster_limit = try optionalU32Field(root, "auto_range_transition_cluster_limit") orelse 1,
                .shard_cooldown_millis = try optionalU64Field(root, "shard_cooldown_millis") orelse 60 * std.time.ms_per_s,
                .min_shard_merge_age_millis = try optionalU64Field(root, "min_shard_merge_age_millis") orelse 5 * 60 * std.time.ms_per_s,
            },
        };
    }

    fn storageFromOpenApi(
        alloc: std.mem.Allocator,
        storage: ?common_openapi.StorageConfig,
        raw_storage: ?std.json.Value,
    ) !StorageConfig {
        var parsed: StorageConfig = .{};
        errdefer parsed.deinit(alloc);

        const value = storage orelse return parsed;
        parsed.engine = value.engine;
        if (raw_storage) |raw| {
            if (raw != .object) return error.InvalidConfig;
            if (raw.object.get("artifacts")) |location| {
                if (location != .object or !objectContainsOnly(location.object, &.{ "connection", "bucket", "prefix" })) return error.InvalidConfig;
                const connection = location.object.get("connection") orelse return error.InvalidConfig;
                const bucket = location.object.get("bucket") orelse return error.InvalidConfig;
                if (connection != .string or connection.string.len == 0 or bucket != .string or bucket.string.len < 3 or bucket.string.len > 63) return error.InvalidConfig;
            }
            if (raw.object.get("artifact_protection")) |policy| parsed.artifact_protection = try ArtifactProtection.parse(alloc, policy);
            parsed.artifacts = try parseObjectStorageLocation(alloc, raw.object.get("artifacts"));
        }

        switch (parsed.engine) {
            .lite => {
                const lite = value.lite.?;
                parsed.lite_path = try alloc.dupe(u8, lite.path);
                parsed.lite_fsync = lite.fsync orelse true;
                if (lite.file_keyring) |path| parsed.lite_file_keyring = try alloc.dupe(u8, path);
            },
            .local => {
                const local = value.local.?;
                if (local.base_dir) |base_dir| parsed.local_base_dir = try alloc.dupe(u8, base_dir);
                if (local.snapshot_keyring_dir) |dir| {
                    parsed.snapshot_keyring_dir = try alloc.dupe(u8, dir);
                    try parsed.snapshotKeyRegistry().validate();
                }
                if (local.primary_keyring_dir) |dir| {
                    parsed.primary_keyring_dir = try alloc.dupe(u8, dir);
                    try parsed.primaryKeyRegistry().validate();
                }
                if (local.managed_grant_secret_file) |path| {
                    if (!std.fs.path.isAbsolute(path) or path.len >= std.fs.max_path_bytes or std.mem.indexOfScalar(u8, path, 0) != null)
                        return error.InvalidConfig;
                    if (local.managed_operator_secret_file) |operator| if (std.mem.eql(u8, operator, path)) return error.InvalidConfig;
                    parsed.managed_grant_secret_file = try alloc.dupe(u8, path);
                }
                if (local.managed_field_keyring != null or local.managed_operator_secret_file != null) {
                    if (parsed.primary_keyring_dir == null) return error.InvalidConfig;
                    const field_path = local.managed_field_keyring orelse return error.InvalidConfig;
                    const operator_path = local.managed_operator_secret_file orelse return error.InvalidConfig;
                    for ([_][]const u8{ field_path, operator_path }) |path| {
                        if (!std.fs.path.isAbsolute(path) or path.len >= std.fs.max_path_bytes or
                            std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidConfig;
                    }
                    const owned_field = try alloc.dupe(u8, field_path);
                    errdefer alloc.free(owned_field);
                    const owned_operator = try alloc.dupe(u8, operator_path);
                    errdefer alloc.free(owned_operator);
                    parsed.managed_range_files = .{
                        .field_keyring = owned_field,
                        .operator_secret_file = owned_operator,
                    };
                }
            },
            .object => {
                const storage_value = raw_storage orelse return error.InvalidConfig;
                if (storage_value != .object) return error.InvalidConfig;
                const object_value = storage_value.object.get("object") orelse return error.InvalidConfig;
                if (object_value != .object) return error.InvalidConfig;
                parsed.object_connection = try requiredStringFieldDup(alloc, object_value.object, "connection");
                parsed.object_bucket = try requiredStringFieldDup(alloc, object_value.object, "bucket");
                parsed.object_prefix = try optionalStringFieldDup(alloc, object_value.object, "prefix");
                if (object_value.object.get("lanes")) |lanes| {
                    if (lanes != .object) return error.InvalidConfig;
                    parsed.object_lanes.artifacts = try parseObjectStorageLocation(alloc, lanes.object.get("artifacts"));
                    parsed.object_lanes.manifests = try parseObjectStorageLocation(alloc, lanes.object.get("manifests"));
                    parsed.object_lanes.wal = try parseObjectStorageLocation(alloc, lanes.object.get("wal"));
                    parsed.object_lanes.progress = try parseObjectStorageLocation(alloc, lanes.object.get("progress"));
                    parsed.object_lanes.catalog = try parseObjectStorageLocation(alloc, lanes.object.get("catalog"));
                }
            },
        }

        return parsed;
    }

    fn transactionSessionConfigFromOpenApi(value: ?common_openapi.TransactionSessionConfig) !TransactionSessionConfig {
        const cfg = value orelse return .{};
        return .{
            .ttl_seconds = try boundedPositiveInt(u64, cfg.ttl_seconds, 60, 604800, 3600),
            .cleanup_interval_seconds = try boundedPositiveInt(u64, cfg.cleanup_interval_seconds, 1, 3600, 60),
            .max_count = try boundedPositiveInt(usize, cfg.max_count, 1, 65536, 1024),
            .max_record_bytes = try boundedPositiveInt(usize, cfg.max_record_bytes, 65536, 67108864, 16 * 1024 * 1024),
            .max_savepoints = try boundedPositiveInt(usize, cfg.max_savepoints, 1, 1024, 64),
        };
    }

    fn optionalOwnedString(alloc: std.mem.Allocator, value: ?[]const u8) !?[]const u8 {
        const raw = value orelse return null;
        const trimmed = std.mem.trim(u8, raw, " \t\r\n");
        if (trimmed.len == 0) return null;
        return try alloc.dupe(u8, trimmed);
    }

    fn optionalNonNegativeU64(value: ?i64) !?u64 {
        const raw = value orelse return null;
        if (raw < 0) return error.InvalidConfig;
        return @intCast(raw);
    }

    fn hotStandbyConfigFromOpenApi(alloc: std.mem.Allocator, value: ?common_openapi.HotStandbyConfig) !?HotStandbyConfig {
        const cfg = value orelse return null;
        var out = HotStandbyConfig{};
        errdefer out.deinit(alloc);
        if (cfg.admin) |admin| {
            out.admin_url = try optionalOwnedString(alloc, admin.url);
            out.admin_token_env = try optionalOwnedString(alloc, admin.token_env);
        }
        if (cfg.identity) |identity| {
            out.cluster_id = try optionalNonNegativeU64(identity.cluster_id);
            out.shard_id = try optionalNonNegativeU64(identity.shard_id);
            out.table_id = try optionalNonNegativeU64(identity.table_id);
            out.timeline_id = try optionalNonNegativeU64(identity.timeline_id);
            out.epoch = try optionalNonNegativeU64(identity.epoch);
        }
        if (cfg.primary) |primary| {
            out.primary_log = try optionalOwnedString(alloc, primary.log);
            out.primary_slots = try optionalOwnedString(alloc, primary.slots);
            out.primary_node_id = try optionalOwnedString(alloc, primary.node_id);
            out.seed_capture_root = try optionalOwnedString(alloc, primary.seed_capture_root);
        }
        if (cfg.standby) |standby| {
            out.standby_log = try optionalOwnedString(alloc, standby.log);
            out.standby_progress = try optionalOwnedString(alloc, standby.progress);
            out.standby_node_id = try optionalOwnedString(alloc, standby.node_id);
            out.standby_upstream_url = try optionalOwnedString(alloc, standby.upstream_url);
            out.standby_slot = try optionalOwnedString(alloc, standby.slot);
        }
        if (cfg.sync) |sync| {
            out.sync_mode = try optionalOwnedString(alloc, sync.mode);
            out.sync_selection = try optionalOwnedString(alloc, sync.selection);
            if (sync.required) |required| {
                if (required < 1) return error.InvalidConfig;
                out.sync_required = @intCast(required);
            }
            out.sync_failure = try optionalOwnedString(alloc, sync.failure);
            if (sync.standbys) |standbys| {
                var names = try std.ArrayListUnmanaged([]const u8).initCapacity(alloc, standbys.len);
                errdefer {
                    for (names.items) |name| alloc.free(name);
                    names.deinit(alloc);
                }
                for (standbys) |name| {
                    const owned = (try optionalOwnedString(alloc, name)) orelse return error.InvalidConfig;
                    names.appendAssumeCapacity(owned);
                }
                out.sync_standbys = try names.toOwnedSlice(alloc);
            }
        }
        if (cfg.retention) |retention| {
            out.retention_max_lag_lsn = try optionalNonNegativeU64(retention.max_lag_lsn);
            out.retention_max_retained_bytes = try optionalNonNegativeU64(retention.max_retained_bytes);
            out.retention_max_retained_age_ns = try optionalNonNegativeU64(retention.max_retained_age_ns);
        }
        out.fence_wal = try optionalOwnedString(alloc, cfg.fence_wal);
        out.former_primary_log = try optionalOwnedString(alloc, cfg.former_primary_log);
        return out;
    }

    fn validateStorageFromOpenApi(
        deployment_mode: DeploymentMode,
        root: std.json.ObjectMap,
        storage: ?common_openapi.StorageConfig,
    ) !void {
        const value = storage orelse return;
        const storage_value = root.get("storage") orelse return error.InvalidConfig;
        const storage_object = switch (storage_value) {
            .object => |object| object,
            else => return error.InvalidConfig,
        };
        if (!objectContainsOnly(storage_object, &.{ "engine", "lite", "local", "object", "artifacts", "artifact_protection" })) return error.InvalidConfig;
        const engine = value.engine;
        const has_lite = value.lite != null;
        const has_local = value.local != null;
        const has_object = value.object != null;
        const selected_count: u8 = @as(u8, @intFromBool(has_lite)) + @as(u8, @intFromBool(has_local)) + @as(u8, @intFromBool(has_object));
        if (selected_count > 1) return error.InvalidConfig;

        switch (engine) {
            .lite => {
                if (!deployment_mode.supportsLite()) return error.InvalidConfig;
                try validateObjectMemberFields(storage_object, "lite", &.{ "path", "fsync", "file_keyring" });
                const lite = value.lite orelse return error.InvalidConfig;
                if (storage_object.get("lite").?.object.contains("file_keyring")) {
                    const path = lite.file_keyring orelse return error.InvalidConfig;
                    if (path.len == 0 or path.len > std.fs.max_path_bytes or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidConfig;
                }
                if (!std.mem.endsWith(u8, lite.path, ".aflite")) return error.InvalidConfig;
                if (has_local or has_object) return error.InvalidConfig;
                if ((try optionalU32Field(root, "replication_factor") orelse 1) != 1) return error.InvalidConfig;
                if ((try optionalU32Field(root, "default_shards_per_table") orelse 1) != 1) return error.InvalidConfig;
                if (try optionalBoolField(root, "disable_shard_alloc")) |disabled| {
                    if (!disabled) return error.InvalidConfig;
                }
                if (root.get("metadata")) |metadata| {
                    if (metadata != .object) return error.InvalidConfig;
                    inline for (.{ "orchestration_urls", "raft_urls" }) |field_name| {
                        if (metadata.object.get(field_name)) |urls| {
                            if (urls != .object or urls.object.count() != 0) return error.InvalidConfig;
                        }
                    }
                }
            },
            .local => {
                if (has_lite or has_object) return error.InvalidConfig;
                _ = value.local orelse return error.InvalidConfig;
                const local_value = storage_object.get("local") orelse return error.InvalidConfig;
                const local_object = switch (local_value) {
                    .object => |object| object,
                    else => return error.InvalidConfig,
                };
                if (!objectContainsOnly(local_object, &.{ "base_dir", "primary_keyring_dir", "snapshot_keyring_dir", "managed_field_keyring", "managed_operator_secret_file", "managed_grant_secret_file" })) return error.InvalidConfig;
            },
            .object => {
                if (deployment_mode != .serverless) return error.InvalidConfig;
                try validateObjectMemberFields(storage_object, "object", &.{ "connection", "bucket", "prefix", "lanes" });
                _ = value.object orelse return error.InvalidConfig;
                if (has_lite or has_local) return error.InvalidConfig;
                const object_value = storage_object.get("object") orelse return error.InvalidConfig;
                if (object_value != .object) return error.InvalidConfig;
                const connection = try requiredStringField(object_value.object, "connection");
                const bucket = try requiredStringField(object_value.object, "bucket");
                if (connection.len == 0 or bucket.len < 3 or bucket.len > 63) return error.InvalidConfig;
                if (object_value.object.get("lanes")) |lanes| try validateObjectStorageLanes(lanes);
            },
        }
    }

    pub fn deinit(self: *Config) void {
        if (self.tenant_isolation) |profile| profile.freeTables(self.registry.allocator);
        if (self.pgwire) |wire| {
            if (wire.bind_host) |host| self.registry.allocator.free(host);
            if (wire.replication_publication) |publication| self.registry.allocator.free(publication);
            if (wire.replication_spool) |spool| spool.deinit(self.registry.allocator);
        }
        if (self.cors) |*cors| cors.deinit(self.registry.allocator);
        self.metadata.deinit(self.registry.allocator);
        self.storage.deinit(self.registry.allocator);
        if (self.lake_cache.root) |path| self.registry.allocator.free(path);
        if (self.lake_cache.keyring_path) |path| self.registry.allocator.free(path);
        self.inference.deinit(self.registry.allocator);
        if (self.ha) |*ha| ha.deinit(self.registry.allocator);
        self.transcribers.deinit();
        self.readers.deinit();
        self.text_to_speech.deinit();
        if (self.remote_content) |*remote_content| remote_content.deinit(self.registry.allocator);
        deinitConnectionsConfig(self.registry.allocator, &self.connections);
        self.registry.deinit();
        self.* = undefined;
    }

    pub fn effectiveAntflyContentSecurity(self: *const Config) ?*const ContentSecurityConfig {
        return scraping.effectiveContentSecurity(
            if (self.inference.content_security) |*security| security else null,
            if (self.remote_content) |*remote_content|
                if (remote_content.security) |*security| security else null
            else
                null,
        );
    }
};

pub fn loadFromPath(alloc: std.mem.Allocator, path: []const u8) !Config {
    return try loadFromPathWithSecrets(alloc, path, null);
}

pub fn loadFromPathWithSecrets(
    alloc: std.mem.Allocator,
    path: []const u8,
    secret_store: ?*secrets.FileStore,
) !Config {
    return loadFromPathWithSecretsWithIo(alloc, std.Options.debug_io, path, secret_store);
}

pub fn loadFromPathWithSecretsWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    secret_store: ?*secrets.FileStore,
) !Config {
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(16 * 1024 * 1024));
    defer alloc.free(raw);
    return Config.parseFromSliceWithSecrets(alloc, raw, secret_store) catch |err| {
        platform.inference_settings.diagnoseInvalidConfig(alloc, raw);
        return err;
    };
}

pub fn loadFromPathWithSecretsForDeployment(
    alloc: std.mem.Allocator,
    path: []const u8,
    secret_store: ?*secrets.FileStore,
    deployment_mode: DeploymentMode,
) !Config {
    return loadFromPathWithSecretsForDeploymentWithIo(alloc, std.Options.debug_io, path, secret_store, deployment_mode);
}

pub fn loadFromPathWithSecretsForDeploymentWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    secret_store: ?*secrets.FileStore,
    deployment_mode: DeploymentMode,
) !Config {
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(16 * 1024 * 1024));
    defer alloc.free(raw);
    return Config.parseFromSliceWithSecretsForDeployment(alloc, raw, secret_store, deployment_mode) catch |err| {
        platform.inference_settings.diagnoseInvalidConfig(alloc, raw);
        return err;
    };
}

pub fn resolveLocalRoleBaseDir(alloc: std.mem.Allocator, cfg: ?*const Config, role: []const u8) ![]u8 {
    const base = try resolveLocalBaseDir(alloc, cfg);
    defer alloc.free(base);
    return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ base, role });
}

pub fn resolveLocalBaseDir(alloc: std.mem.Allocator, cfg: ?*const Config) ![]u8 {
    if (cfg) |loaded| {
        if (loaded.storage.local_base_dir) |dir| {
            return try alloc.dupe(u8, dir);
        }
    }
    return try defaultLocalBaseDir(alloc);
}

pub const defaultLocalBaseDir = @import("paths.zig").defaultLocalBaseDir;

fn parseMetadataConfig(
    alloc: std.mem.Allocator,
    root: std.json.ObjectMap,
    go_orchestration_urls: ?std.json.ArrayHashMap([]const u8),
) !Config.MetadataConfig {
    const orchestration_urls: []Config.MetadataConfig.NodeUrl = if (go_orchestration_urls) |values|
        try parseNodeUrls(alloc, values)
    else
        &.{};
    errdefer freeNodeUrls(alloc, orchestration_urls);

    const raft_urls: []Config.MetadataConfig.NodeUrl = (try parseObjectNodeUrlsField(alloc, root, "metadata", "raft_urls")) orelse &.{};
    errdefer freeNodeUrls(alloc, raft_urls);

    return .{
        .orchestration_urls = orchestration_urls,
        .raft_urls = raft_urls,
    };
}

fn parseNodeUrls(
    alloc: std.mem.Allocator,
    values: std.json.ArrayHashMap([]const u8),
) ![]Config.MetadataConfig.NodeUrl {
    if (values.map.count() == 0) return &.{};
    const keys = values.map.keys();
    const urls = values.map.values();
    var out = try alloc.alloc(Config.MetadataConfig.NodeUrl, values.map.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |entry| alloc.free(entry.url);
        alloc.free(out);
    }
    for (keys, urls, 0..) |key, url, i| {
        out[i] = .{
            .node_id = try parseNodeId(key),
            .url = try alloc.dupe(u8, url),
        };
        initialized += 1;
    }
    return out;
}

fn parseObjectNodeUrlsField(
    alloc: std.mem.Allocator,
    root: std.json.ObjectMap,
    object_name: []const u8,
    field_name: []const u8,
) !?[]Config.MetadataConfig.NodeUrl {
    const object_value = root.get(object_name) orelse return null;
    if (object_value != .object) return error.InvalidConfig;
    const field_value = object_value.object.get(field_name) orelse return null;
    const field_object = switch (field_value) {
        .object => |object| object,
        else => return error.InvalidConfig,
    };
    if (field_object.count() == 0) return &.{};
    var out = try alloc.alloc(Config.MetadataConfig.NodeUrl, field_object.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |entry| alloc.free(entry.url);
        alloc.free(out);
    }
    var it = field_object.iterator();
    while (it.next()) |entry| {
        const url = switch (entry.value_ptr.*) {
            .string => |value| value,
            else => return error.InvalidConfig,
        };
        out[initialized] = .{
            .node_id = try parseNodeId(entry.key_ptr.*),
            .url = try alloc.dupe(u8, url),
        };
        initialized += 1;
    }
    return out;
}

fn freeNodeUrls(alloc: std.mem.Allocator, values: []const Config.MetadataConfig.NodeUrl) void {
    for (values) |entry| alloc.free(entry.url);
    if (values.len > 0) alloc.free(values);
}

fn parseNodeId(raw: []const u8) !u64 {
    return std.fmt.parseInt(u64, raw, 10) catch
        std.fmt.parseInt(u64, raw, 16) catch
        error.InvalidConfig;
}

fn optionalBoolField(root: std.json.ObjectMap, field_name: []const u8) !?bool {
    const value = root.get(field_name) orelse return null;
    return switch (value) {
        .bool => value.bool,
        else => error.InvalidConfig,
    };
}

fn deploymentModeFromObject(root: std.json.ObjectMap, expected: ?DeploymentMode) !DeploymentMode {
    if (root.get("deployment_mode")) |value| {
        if (value != .string) return error.InvalidConfig;
        const info = @typeInfo(DeploymentMode).@"enum";
        inline for (info.field_names, info.field_values) |reflected_name, field_value| {
            if (std.mem.eql(u8, value.string, reflected_name)) {
                const configured: DeploymentMode = @fromBackingInt(@intCast(field_value));
                if (expected) |required| if (configured != required) return error.DeploymentModeMismatch;
                return configured;
            }
        }
        return error.InvalidConfig;
    }
    return expected orelse .distributed;
}

fn optionalU32Field(root: std.json.ObjectMap, field_name: []const u8) !?u32 {
    const value = root.get(field_name) orelse return null;
    return switch (value) {
        .integer => std.math.cast(u32, value.integer) orelse error.InvalidConfig,
        else => error.InvalidConfig,
    };
}

fn optionalU64Field(root: std.json.ObjectMap, field_name: []const u8) !?u64 {
    const value = root.get(field_name) orelse return null;
    return switch (value) {
        .integer => std.math.cast(u64, value.integer) orelse error.InvalidConfig,
        else => error.InvalidConfig,
    };
}

test "common config loads an optional node-local primary key policy registry" {
    const a = std.testing.allocator;
    var cfg = try Config.parseFromSlice(a, "{\"storage\":{\"engine\":\"local\",\"local\":{\"primary_keyring_dir\":\"/run/antfly/keyrings\"}}}");
    defer cfg.deinit();
    try std.testing.expectEqualStrings("/run/antfly/keyrings", cfg.storage.primaryKeyRegistry().directory.?);
    try std.testing.expect(cfg.storage.snapshotKeyRegistry().directory == null);
    var portable = try Config.parseFromSlice(a, "{\"storage\":{\"engine\":\"local\",\"local\":{\"snapshot_keyring_dir\":\"/run/antfly/transfer\"}}}");
    defer portable.deinit();
    try std.testing.expectEqualStrings("/run/antfly/transfer", portable.storage.snapshotKeyRegistry().directory.?);
    try std.testing.expect(portable.storage.primaryKeyRegistry().directory == null);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, "{\"storage\":{\"engine\":\"local\",\"local\":{\"snapshot_keyring_dir\":\"relative\"}}}"));
    var plain = try Config.parseFromSlice(a, "{}");
    defer plain.deinit();
    try std.testing.expect(plain.storage.primaryKeyRegistry().directory == null);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, "{\"storage\":{\"engine\":\"local\",\"local\":{\"primary_keyring_dir\":\"relative\"}}}"));
}

test "common config requires paired absolute managed range key files and a primary registry" {
    const a = std.testing.allocator;
    var cfg = try Config.parseFromSlice(a,
        \\{"storage":{"engine":"local","local":{"primary_keyring_dir":"/run/antfly/primary","managed_field_keyring":"/run/antfly/fields.json","managed_operator_secret_file":"/run/antfly/operator"}}}
    );
    defer cfg.deinit();
    const files = cfg.storage.managed_range_files.?;
    try std.testing.expectEqualStrings("/run/antfly/fields.json", files.field_keyring);
    try std.testing.expectEqualStrings("/run/antfly/operator", files.operator_secret_file);
    try std.testing.expect(cfg.storage.managed_grant_secret_file == null);
    var separated = try Config.parseFromSlice(a,
        \\{"storage":{"engine":"local","local":{"primary_keyring_dir":"/run/antfly/primary","managed_field_keyring":"/run/antfly/fields.json","managed_operator_secret_file":"/run/antfly/operator","managed_grant_secret_file":"/run/antfly/grant"}}}
    );
    defer separated.deinit();
    try std.testing.expectEqualStrings("/run/antfly/grant", separated.storage.managed_grant_secret_file.?);
    var serving = try Config.parseFromSlice(a,
        \\{"storage":{"engine":"local","local":{"managed_grant_secret_file":"/run/antfly/grant"}}}
    );
    defer serving.deinit();
    try std.testing.expect(serving.storage.managed_range_files == null);
    try std.testing.expectEqualStrings("/run/antfly/grant", serving.storage.managed_grant_secret_file.?);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a,
        \\{"storage":{"engine":"local","local":{"managed_grant_secret_file":"relative"}}}
    ));
    for ([_][]const u8{
        \\{"storage":{"engine":"local","local":{"primary_keyring_dir":"/run/antfly/primary","managed_field_keyring":"/run/antfly/fields.json"}}}
        ,
        \\{"storage":{"engine":"local","local":{"managed_field_keyring":"/run/antfly/fields.json","managed_operator_secret_file":"/run/antfly/operator"}}}
        ,
        \\{"storage":{"engine":"local","local":{"primary_keyring_dir":"/run/antfly/primary","managed_field_keyring":"/run/antfly/fields.json","managed_operator_secret_file":"relative"}}}
        ,
    }) |raw| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, raw));
}

test "common config rejects multiple storage engines without integer overflow" {
    for ([_][]const u8{
        "{\"storage\":{\"engine\":\"local\",\"local\":{},\"object\":{\"connection\":\"data\",\"bucket\":\"data\"}}}",
        "{\"storage\":{\"engine\":\"local\",\"local\":{},\"lite\":{\"path\":\"data.aflite\"}}}",
        "{\"storage\":{\"engine\":\"local\",\"local\":{},\"lite\":{\"path\":\"data.aflite\"},\"object\":{\"connection\":\"data\",\"bucket\":\"data\"}}}",
    }) |raw| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator, raw));
}

test "common config keeps Lite as a storage engine independent of standalone topology" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "standalone",
        \\  "storage": {
        \\    "engine": "lite",
        \\    "lite": { "path": "data.antfly.aflite", "fsync": true, "file_keyring": "secrets/file.json" }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(DeploymentMode.standalone, cfg.deployment_mode);
    try std.testing.expectEqual(common_openapi.StorageEngine.lite, cfg.storage.engine);
    try std.testing.expectEqualStrings("data.antfly.aflite", cfg.storage.lite_path.?);
    try std.testing.expect(cfg.storage.lite_fsync);
    try std.testing.expectEqualStrings("secrets/file.json", cfg.storage.lite_file_keyring.?);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"deployment_mode":"standalone","storage":{"engine":"lite","lite":{"path":"data.aflite","file_keyring":""}}}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"deployment_mode":"standalone","storage":{"engine":"lite","lite":{"path":"data.aflite","file_keyring":null}}}
    ));
}

test "common config rejects Lite storage for distributed topology" {
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "distributed",
        \\  "storage": {
        \\    "engine": "lite",
        \\    "lite": { "path": "data.aflite" }
        \\  }
        \\}
    ));
}

test "common config resolves capability-scoped object storage connections and lane overrides" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": {
        \\    "data": {
        \\      "kind": "external_io",
        \\      "capabilities": ["storage.primary"],
        \\      "external_io": { "protocol": "s3", "region": "us-west-2", "buckets": ["data-bucket"] }
        \\    },
        \\    "wal": {
        \\      "kind": "external_io",
        \\      "capabilities": ["storage.primary"],
        \\      "external_io": { "protocol": "s3", "endpoint": "minio:9000", "use_ssl": false, "buckets": ["wal-bucket"] }
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "object",
        \\    "object": {
        \\      "connection": "data",
        \\      "bucket": "data-bucket",
        \\      "prefix": "cluster",
        \\      "lanes": { "wal": { "connection": "wal", "bucket": "wal-bucket", "prefix": "cluster-wal" } }
        \\    }
        \\  }
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(common_openapi.StorageEngine.object, cfg.storage.engine);
    try std.testing.expectEqualStrings("data", cfg.storage.object_connection.?);
    try std.testing.expectEqualStrings("wal", cfg.storage.object_lanes.wal.connection.?);
    try std.testing.expectEqualStrings("wal-bucket", cfg.storage.object_lanes.wal.bucket.?);
    try std.testing.expectEqualStrings("us-west-2", cfg.connections.get("data").?.external_io.?.region.?);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": { "data": { "kind": "external_io", "capabilities": ["remote.read"], "external_io": { "protocol": "s3" } } },
        \\  "storage": { "engine": "object", "object": { "connection": "data", "bucket": "data-bucket" } }
        \\}
    ));
}

test "common config protected artifacts require scoped filesystem placement and a pinned namespace" {
    const a = std.testing.allocator;
    const valid =
        \\{"storage":{"engine":"local","local":{},"artifacts":{"connection":"private","bucket":"owned","prefix":"tenant/indexes"},"artifact_protection":{"keyring_path":"/keys/artifacts","namespace":"4242424242424242424242424242424242424242424242424242424242424242"}},
        \\"connections":{"private":{"kind":"external_io","capabilities":["storage.primary"],"external_io":{"protocol":"filesystem","root":"/volume"}}}}
    ;
    var config = try Config.parseFromSlice(a, valid);
    defer config.deinit();
    try std.testing.expectEqual(@as([32]u8, @splat(0x42)), try config.storage.artifact_protection.?.identity());
    for ([_][2][]const u8{
        .{ "/keys/artifacts", "keys/relative" },
        .{ "\"keyring_path\":", "\"collect_plaintext_root\":\"relative/artifacts\",\"keyring_path\":" },
        .{ "\"keyring_path\":", "\"collect_plaintext_root\":\"/tmp/../artifacts\",\"keyring_path\":" },
        .{ "tenant/indexes", "tenant/../other" },
        .{ "owned", "bad/bucket" },
        .{ "storage.primary", "backup.write" },
        .{ "42424242", "00000000" },
        .{ "keyring_path", "typo" },
        .{ "\"protocol\":\"filesystem\",\"root\":\"/volume\"", "\"protocol\":\"s3\",\"buckets\":[\"owned\"]" },
    }) |change| {
        const invalid = try std.mem.replaceOwned(u8, a, valid, change[0], change[1]);
        defer a.free(invalid);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, invalid));
    }
}

test "common config retained protected artifact roots require distinct scoped locations and namespaces" {
    const a = std.testing.allocator;
    const valid =
        \\{"storage":{"engine":"local","local":{},"artifacts":{"connection":"private","bucket":"owned","prefix":"new"},"artifact_protection":{"keyring_path":"/keys/new","namespace":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        \\"retained":[{"connection":"private","bucket":"owned","prefix":"old","keyring_path":"/keys/prior","namespace":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}},
        \\"connections":{"private":{"kind":"external_io","capabilities":["storage.primary"],"external_io":{"protocol":"filesystem","root":"/volume"}}}}
    ;
    var config = try Config.parseFromSlice(a, valid);
    defer config.deinit();
    const entry = config.storage.artifact_protection.?.retained[0];
    try std.testing.expectEqual(@as([32]u8, @splat(0xbb)), try entry.policy().identity());
    for ([_][2][]const u8{
        .{ "bbbbbbbb", "AAAAAAAA" },
        .{ "\"old\"", "\"new\"" },
        .{ "\"old\"", "\"../tenant\"" },
        .{ "/keys/prior", "relative" },
        .{ "\"retained\":[{\"connection\":\"private\"", "\"retained\":[{\"connection\":\"missing\"" },
        .{ "\"old\"", "\"old\",\"extra\":true" },
        .{ "\"retained\":[", "\"retained\":[{}," },
    }) |change| {
        const invalid = try std.mem.replaceOwned(u8, a, valid, change[0], change[1]);
        defer a.free(invalid);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, invalid));
    }
}

test "common config native artifact storage is independent and capability scoped" {
    const alloc = std.testing.allocator;
    const template =
        \\{{"deployment_mode":"distributed","storage":{{"engine":"local","local":{{}},"artifacts":{s}}},
        \\"connections":{{"artifacts":{{"kind":"external_io","capabilities":["{s}"],"external_io":{{"protocol":"s3","buckets":["artifact-bucket"],"prefix":"cluster"}}}}}}}}
    ;
    const valid = try std.fmt.allocPrint(alloc, template, .{ "{\"connection\":\"artifacts\",\"bucket\":\"artifact-bucket\",\"prefix\":\"cluster/native-lake-indexes\"}", "storage.primary" });
    defer alloc.free(valid);
    var cfg = try Config.parseFromSlice(alloc, valid);
    defer cfg.deinit();
    try std.testing.expectEqual(common_openapi.StorageEngine.local, cfg.storage.engine);
    try std.testing.expectEqualStrings("artifacts", cfg.storage.artifacts.connection.?);
    try std.testing.expectEqualStrings("cluster/native-lake-indexes", cfg.storage.artifacts.prefix.?);
    const invalid = [_][]const u8{
        "{}",
        "{\"connection\":\"artifacts\"}",
        "{\"connection\":\"\",\"bucket\":\"artifact-bucket\"}",
        "{\"connection\":\"artifacts\",\"bucket\":\"other-bucket\",\"prefix\":\"cluster/native-lake-indexes\"}",
        "{\"connection\":\"artifacts\",\"bucket\":\"artifact-bucket\",\"prefix\":\"cluster-other\"}",
        "{\"connection\":\"artifacts\",\"bucket\":\"artifact-bucket\",\"prefix\":\"cluster/native-lake-indexes\",\"typo\":true}",
    };
    for (invalid) |location| {
        const json = try std.fmt.allocPrint(alloc, template, .{ location, "storage.primary" });
        defer alloc.free(json);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, json));
    }
    const read_only = try std.fmt.allocPrint(alloc, template, .{ "{\"connection\":\"artifacts\",\"bucket\":\"artifact-bucket\",\"prefix\":\"cluster/native-lake-indexes\"}", "lake.read" });
    defer alloc.free(read_only);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, read_only));
}

test "common config isolates named AWS credential sources and rejects credential typos" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": {
        \\    "data": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "s3", "buckets": ["data-bucket"], "credentials": { "source": "profile", "profile": "data-account", "shared_credentials_file": "/secrets/data-credentials" } } },
        \\    "wal": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "s3", "buckets": ["wal-bucket"], "credentials": { "source": "web_identity", "role_arn": "arn:aws:iam::1:role/wal", "token_file": "/secrets/wal-token" } } }
        \\  },
        \\  "storage": { "engine": "object", "object": { "connection": "data", "bucket": "data-bucket", "lanes": { "wal": { "connection": "wal", "bucket": "wal-bucket" } } } }
        \\}
    );
    defer cfg.deinit();
    const data = cfg.connections.get("data").?.external_io.?.credentials;
    try std.testing.expectEqual(Config.AwsCredentialSource.profile, data.source);
    try std.testing.expectEqualStrings("data-account", data.profile.?);
    const wal = cfg.connections.get("wal").?.external_io.?.credentials;
    try std.testing.expectEqual(Config.AwsCredentialSource.web_identity, wal.source);
    try std.testing.expectEqualStrings("/secrets/wal-token", wal.token_file.?);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": { "data": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "s3", "buckets": ["data-bucket"], "credentials": { "source": "static", "access_key": "typo", "secret_access_key": "secret" } } } },
        \\  "storage": { "engine": "object", "object": { "connection": "data", "bucket": "data-bucket" } }
        \\}
    ));
}

test "common config requires an explicit unique S3 bucket allowlist" {
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "archive": { "kind": "external_io", "capabilities": ["backup.write"], "external_io": { "protocol": "s3" } }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "archive": { "kind": "external_io", "capabilities": ["backup.write"], "external_io": { "protocol": "s3", "buckets": ["archive-bucket", "archive-bucket"] } }
        \\  }
        \\}
    ));
}

test "common config keeps GCS and filesystem connection credentials protocol scoped" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "reader": { "kind": "external_io", "capabilities": ["restore.read"], "external_io": { "protocol": "gcs", "buckets": ["archive-bucket"], "project_id": "reader-project", "credentials": { "source": "service_account", "credentials_path": "/secrets/gcs-reader.json" } } },
        \\    "local": { "kind": "external_io", "capabilities": ["backup.write"], "external_io": { "protocol": "filesystem", "root": "/var/lib/antfly/backups" } }
        \\  }
        \\}
    );
    defer cfg.deinit();
    const reader = cfg.connections.get("reader").?.external_io.?;
    try std.testing.expectEqual(Config.ExternalIoProtocol.gcs, reader.protocol);
    try std.testing.expectEqual(Config.GcsCredentialSource.service_account, reader.gcs_credentials.source);
    try std.testing.expectEqualStrings("/secrets/gcs-reader.json", reader.gcs_credentials.credentials_path.?);
    try std.testing.expectEqualStrings("/var/lib/antfly/backups", cfg.connections.get("local").?.external_io.?.root.?);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "reader": { "kind": "external_io", "capabilities": ["restore.read"], "external_io": { "protocol": "gcs", "buckets": ["archive-bucket"], "region": "us-west-2" } }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "local": { "kind": "external_io", "capabilities": ["backup.write"], "external_io": { "protocol": "filesystem", "root": "relative/backups" } }
        \\  }
        \\}
    ));
}

test "common config validates Azure Blob connections" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "archive": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "azure_blob", "account": "antflydata", "buckets": ["antfly-data"], "prefix": "prod", "credentials": { "source": "shared_key", "account_key": "literal-key" } } },
        \\    "aks": { "kind": "external_io", "capabilities": ["backup.write"], "external_io": { "protocol": "azure_blob", "account": "antflydata", "buckets": ["backups"], "credentials": { "source": "workload_identity" } } }
        \\  }
        \\}
    );
    defer cfg.deinit();
    const archive = cfg.connections.get("archive").?.external_io.?;
    try std.testing.expectEqual(Config.ExternalIoProtocol.azure_blob, archive.protocol);
    try std.testing.expectEqualStrings("antflydata", archive.account.?);
    var resolved = try Config.resolveExternalIoCredentials(std.testing.allocator, archive, null);
    defer resolved.deinit(std.testing.allocator);
    try std.testing.expectEqual(Config.AzureCredentialSource.shared_key, resolved.apply(archive).azure_credentials.source);
    try std.testing.expectEqualStrings("literal-key", resolved.apply(archive).azure_credentials.account_key.?);

    for ([_][]const u8{
        // Account is required, and names cannot smuggle a host.
        \\{ "protocol": "azure_blob", "buckets": ["backups"] }
        ,
        \\{ "protocol": "azure_blob", "account": "acct.evil", "buckets": ["backups"] }
        ,
        \\{ "protocol": "azure_blob", "account": "antflydata", "buckets": ["backups@other.blob.core.windows.net"] }
        ,
        \\{ "protocol": "azure_blob", "account": "antflydata", "buckets": [] }
        ,
        \\{ "protocol": "azure_blob", "account": "antflydata", "buckets": ["backups"], "region": "eastus" }
        ,
        \\{ "protocol": "azure_blob", "account": "antflydata", "buckets": ["backups"], "credentials": { "source": "shared_key" } }
        ,
        \\{ "protocol": "azure_blob", "account": "antflydata", "buckets": ["backups"], "credentials": { "source": "managed_identity", "account_key": "x" } }
        ,
    }) |external| {
        const json = try std.fmt.allocPrint(std.testing.allocator, "{{\"connections\":{{\"bad\":{{\"kind\":\"external_io\",\"capabilities\":[\"backup.write\"],\"external_io\":{s}}}}}}}", .{external});
        defer std.testing.allocator.free(json);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator, json));
    }
}

test "common config command deployment context supplies topology and rejects conflicting assertions" {
    var cfg = try Config.parseFromSliceWithSecretsForDeployment(std.testing.allocator,
        \\{
        \\  "storage": { "engine": "lite", "lite": { "path": "data.aflite" } }
        \\}
    , null, .standalone);
    defer cfg.deinit();
    try std.testing.expectEqual(DeploymentMode.standalone, cfg.deployment_mode);
    try std.testing.expectError(error.DeploymentModeMismatch, Config.parseFromSliceWithSecretsForDeployment(std.testing.allocator,
        \\{
        \\  "deployment_mode": "distributed",
        \\  "storage": { "engine": "local", "local": {} }
        \\}
    , null, .standalone));
}

test "common config object storage connections enforce key prefix boundaries" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": {
        \\    "data": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "s3", "buckets": ["data-bucket"], "prefix": "tenant-a", "bucket_provisioning": "require_existing" } }
        \\  },
        \\  "storage": { "engine": "object", "object": { "connection": "data", "bucket": "data-bucket", "prefix": "tenant-a" } }
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(Config.BucketProvisioning.require_existing, cfg.connections.get("data").?.external_io.?.bucket_provisioning);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "serverless",
        \\  "connections": {
        \\    "data": { "kind": "external_io", "capabilities": ["storage.primary"], "external_io": { "protocol": "s3", "buckets": ["data-bucket"], "prefix": "tenant-a" } }
        \\  },
        \\  "storage": { "engine": "object", "object": { "connection": "data", "bucket": "data-bucket", "prefix": "tenant-b" } }
        \\}
    ));
}

test "common config gives embedded Lite a single shard default" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "embedded",
        \\  "storage": {
        \\    "engine": "lite",
        \\    "lite": { "path": "embedded.aflite" }
        \\  }
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u32, 1), cfg.shard_allocation.default_shards_per_table);
}

test "common config rejects distributed controls with Lite storage" {
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "standalone",
        \\  "storage": { "engine": "lite", "lite": { "path": "data.aflite" } },
        \\  "disable_shard_alloc": false
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "deployment_mode": "standalone",
        \\  "storage": { "engine": "lite", "lite": { "path": "data.aflite" } },
        \\  "metadata": { "orchestration_urls": { "1": "http://127.0.0.1:7001" } }
        \\}
    ));
}

fn optionalObjectStringFieldDup(
    alloc: std.mem.Allocator,
    root: std.json.ObjectMap,
    object_name: []const u8,
    field_name: []const u8,
) !?[]u8 {
    const object_value = root.get(object_name) orelse return null;
    if (object_value != .object) return error.InvalidConfig;
    const field_value = object_value.object.get(field_name) orelse return null;
    return switch (field_value) {
        .string => try alloc.dupe(u8, field_value.string),
        else => error.InvalidConfig,
    };
}

fn rawOptionalStringField(
    alloc: std.mem.Allocator,
    object_value: ?std.json.Value,
    field_name: []const u8,
) !?[]u8 {
    const value = object_value orelse return null;
    if (value != .object) return error.InvalidConfig;
    const field_value = value.object.get(field_name) orelse return null;
    return switch (field_value) {
        .string => try alloc.dupe(u8, field_value.string),
        else => error.InvalidConfig,
    };
}

fn remoteContentForConnections(
    alloc: std.mem.Allocator,
    raw: ?std.json.Value,
    connections: *const Config.ConnectionsConfig,
) !?Config.RemoteContentConfig {
    var result: ?Config.RemoteContentConfig = if (raw) |value| try parseRemoteContentConfig(alloc, value) else null;
    errdefer if (result) |*cfg| cfg.deinit(alloc);
    var it = connections.iterator();
    while (it.next()) |entry| {
        const connection = entry.value_ptr;
        if (connection.kind != .external_io) continue;
        const external = connection.external_io orelse continue;
        if (external.protocol != .gcs and external.protocol != .azure_blob) continue;
        var fetch_allowed = false;
        for (connection.capabilities) |capability| if (std.mem.eql(u8, capability, "content.fetch")) {
            fetch_allowed = true;
            break;
        };
        if (!fetch_allowed) continue;
        if (result == null) result = .{};
        if (external.protocol == .azure_blob) {
            try result.?.azure_connections.put(alloc, entry.key_ptr.*, .{
                .account = external.account,
                .endpoint = external.endpoint,
                .buckets = external.buckets,
                .prefix = external.prefix,
                .credentials = external.azure_credentials,
            });
            continue;
        }
        try result.?.gcs_connections.put(alloc, entry.key_ptr.*, .{
            .buckets = external.buckets,
            .prefix = external.prefix,
            .project_id = external.project_id,
            .endpoint = external.endpoint,
            .credentials = external.gcs_credentials,
        });
    }
    return result;
}

fn parseRemoteContentConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.RemoteContentConfig {
    const parsed = try record_reader.parseFromValue(scraping_openapi.RemoteContentConfig, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    var cfg = Config.RemoteContentConfig{
        .security = if (parsed.value.security) |security| try contentSecurityFromOpenApi(alloc, security) else null,
        .default_s3 = if (parsed.value.default_s3) |name| try alloc.dupe(u8, name) else null,
    };
    errdefer cfg.deinit(alloc);

    if (value != .object) return error.InvalidConfig;

    if (value.object.get("s3")) |raw_s3| {
        if (raw_s3 != .object) return error.InvalidConfig;
        var it = raw_s3.object.iterator();
        while (it.next()) |entry| {
            const key = try alloc.dupe(u8, entry.key_ptr.*);
            errdefer alloc.free(key);
            var credential = try parseRemoteContentS3Credential(alloc, entry.value_ptr.*);
            errdefer credential.deinit(alloc);
            const gop = try cfg.s3.getOrPut(alloc, key);
            if (gop.found_existing) {
                alloc.free(key);
                credential.deinit(alloc);
                return error.InvalidConfig;
            }
            gop.key_ptr.* = key;
            gop.value_ptr.* = credential;
        }
    }

    if (value.object.get("http")) |raw_http| {
        if (raw_http != .object) return error.InvalidConfig;
        var it = raw_http.object.iterator();
        while (it.next()) |entry| {
            const key = try alloc.dupe(u8, entry.key_ptr.*);
            errdefer alloc.free(key);
            var credential = try parseRemoteContentHttpCredential(alloc, entry.value_ptr.*);
            errdefer credential.deinit(alloc);
            const gop = try cfg.http.getOrPut(alloc, key);
            if (gop.found_existing) {
                alloc.free(key);
                credential.deinit(alloc);
                return error.InvalidConfig;
            }
            gop.key_ptr.* = key;
            gop.value_ptr.* = credential;
        }
    }

    return cfg;
}

/// Encode the effective remote-content security snapshot for the separately
/// compiled storage owner. The facade can represent a hot-reload publisher, so
/// acquire it before reading the current policy.
pub fn remoteContentSecurityJsonAlloc(
    alloc: std.mem.Allocator,
    remote_content: ?*const scraping.RemoteContentConfig,
) ![]u8 {
    const configured = remote_content orelse return try alloc.dupe(u8, "");
    var snapshot = try configured.acquire();
    defer snapshot.deinit();
    const security = snapshot.config.security orelse scraping.ContentSecurityConfig{};
    return try std.json.Stringify.valueAlloc(alloc, security, .{});
}

/// Preserve destination policy and every scoped credential (S3, HTTP and GCS)
/// across the storage-owner boundary, where table enrichments render remote
/// templates. Secret references stay unresolved until the destination has
/// passed credential selection and scope validation.
pub fn remoteContentSnapshotJsonAlloc(
    alloc: std.mem.Allocator,
    remote_content: *const scraping.RemoteContentConfig,
) ![]u8 {
    var snapshot = try remote_content.acquire();
    defer snapshot.deinit();
    return remoteContentConfigJsonAlloc(alloc, snapshot.config);
}

pub const RemoteContentSnapshotUpdate = struct {
    revision: [32]u8,
    /// Null means the caller's revision still names the acquired publication.
    json: ?[]u8 = null,
};

test "remote content snapshot updates hash mutable configurations and roll back allocation failures" {
    const Harness = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var data = try std.json.parseFromSlice(scraping.RemoteContentSnapshotData, alloc,
                \\{"default_s3":"r2","s3":[{"name":"r2","credential":{"buckets":["media"],"secret_access_key":"${secret:key}"}}],"http":[{"name":"github","base_url":"https://api.github.com/","headers":[{"name":"Authorization","value":"${secret:token}"}]}]}
            , .{ .allocate = .alloc_always });
            defer data.deinit();
            var config = try data.value.configAlloc(alloc);
            defer scraping.RemoteContentSnapshotData.deinitConfig(&config, alloc);
            const facade = &config;
            const initial = try remoteContentSnapshotUpdateAlloc(alloc, facade, null);
            defer alloc.free(initial.json.?);
            const same = try remoteContentSnapshotUpdateAlloc(alloc, facade, &initial.revision);
            try std.testing.expect(same.json == null);
            facade.http.getPtr("github").?.headers.clearRetainingCapacity();
            // Removed strings still belong to the parsed snapshot arena.
            const changed = try remoteContentSnapshotUpdateAlloc(alloc, facade, &initial.revision);
            defer alloc.free(changed.json.?);
            try std.testing.expect(!std.mem.eql(u8, &initial.revision, &changed.revision));
            var parsed = try std.json.parseFromSlice(scraping.RemoteContentSnapshotData, alloc, changed.json.?, .{ .allocate = .alloc_always });
            defer parsed.deinit();
            var restored = try parsed.value.configAlloc(alloc);
            defer scraping.RemoteContentSnapshotData.deinitConfig(&restored, alloc);
            try std.testing.expectEqualStrings("${secret:key}", restored.getS3("r2").?.secret_access_key.?);
            try std.testing.expectEqual(@as(usize, 0), restored.getHttp("github").?.headers.count());
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

/// Check the identity held by the same lease as the configuration. A separate
/// health read could race a reload and associate bytes with the wrong revision.
/// Publishers without immutable identities retain the safe serialize/hash path.
/// That fallback costs O(serialized configuration bytes) even when unchanged;
/// a cheap warm path requires a revision bound to an immutable publication.
pub fn remoteContentSnapshotUpdateAlloc(
    alloc: std.mem.Allocator,
    remote_content: *const scraping.RemoteContentConfig,
    previous: ?*const [32]u8,
) !RemoteContentSnapshotUpdate {
    var snapshot = try remote_content.acquire();
    defer snapshot.deinit();
    if (snapshot.revision) |revision| {
        if (previous) |old| if (std.mem.eql(u8, old, &revision)) return .{ .revision = revision };
    }
    const json = try remoteContentConfigJsonAlloc(alloc, snapshot.config);
    const revision = snapshot.revision orelse blk: {
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(json, &hash, .{});
        break :blk hash;
    };
    if (previous) |old| if (std.mem.eql(u8, old, &revision)) {
        alloc.free(json);
        return .{ .revision = revision };
    };
    return .{ .revision = revision, .json = json };
}

fn remoteContentConfigJsonAlloc(alloc: std.mem.Allocator, config: *const scraping.RemoteContentConfig) ![]u8 {
    const Data = scraping.RemoteContentSnapshotData;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();

    const s3 = try scratch.alloc(Data.NamedS3Credential, config.s3.count());
    for (config.s3.keys(), config.s3.values(), s3) |name, credential, *out| {
        out.* = .{ .name = name, .credential = credential };
    }
    const http = try scratch.alloc(Data.NamedHttpCredential, config.http.count());
    for (config.http.keys(), config.http.values(), http) |name, credential, *out| {
        const headers = try scratch.alloc(Data.NamedHttpCredential.Header, credential.headers.count());
        for (credential.headers.keys(), credential.headers.values(), headers) |header_name, value, *header| {
            header.* = .{ .name = header_name, .value = value };
        }
        out.* = .{ .name = name, .base_url = credential.base_url, .headers = headers, .security = credential.security };
    }
    const gcs = try scratch.alloc(Data.NamedGcsConnection, config.gcs_connections.count());
    for (config.gcs_connections.keys(), config.gcs_connections.values(), gcs) |name, connection, *out| {
        out.* = .{ .name = name, .connection = connection };
    }
    const azure = try scratch.alloc(Data.NamedAzureConnection, config.azure_connections.count());
    for (config.azure_connections.keys(), config.azure_connections.values(), azure) |name, connection, *out| {
        out.* = .{ .name = name, .connection = connection };
    }
    return try std.json.Stringify.valueAlloc(alloc, Data{
        .security = config.security orelse .{},
        .default_s3 = config.default_s3,
        .s3 = s3,
        .http = http,
        .gcs_connections = gcs,
        .azure_connections = azure,
    }, .{});
}

fn parseRemoteContentS3Credential(alloc: std.mem.Allocator, value: std.json.Value) !Config.S3CredentialConfig {
    const scraping_cfg = try record_reader.parseFromValue(scraping_openapi.S3CredentialConfig, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer scraping_cfg.deinit();

    const s3_cfg = try record_reader.parseFromValue(s3_openapi.Credentials, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer s3_cfg.deinit();

    return .{
        .endpoint = if (s3_cfg.value.endpoint) |endpoint| try alloc.dupe(u8, endpoint) else null,
        .use_ssl = s3_cfg.value.use_ssl,
        .access_key_id = if (s3_cfg.value.access_key_id) |id| try alloc.dupe(u8, id) else null,
        .secret_access_key = if (s3_cfg.value.secret_access_key) |secret| try alloc.dupe(u8, secret) else null,
        .session_token = if (s3_cfg.value.session_token) |token| try alloc.dupe(u8, token) else null,
        .buckets = if (scraping_cfg.value.buckets) |buckets| try dupOwnedStringSlice(alloc, buckets) else null,
        .security = if (scraping_cfg.value.security) |security| try contentSecurityFromOpenApi(alloc, security) else null,
    };
}

fn s3CredentialsFromOpenApi(
    alloc: std.mem.Allocator,
    value: s3_openapi.Credentials,
) !Config.S3CredentialsConfig {
    return .{
        .endpoint = if (value.endpoint) |endpoint| try alloc.dupe(u8, endpoint) else null,
        .use_ssl = value.use_ssl,
        .access_key_id = if (value.access_key_id) |id| try alloc.dupe(u8, id) else null,
        .secret_access_key = if (value.secret_access_key) |secret| try alloc.dupe(u8, secret) else null,
        .session_token = if (value.session_token) |token| try alloc.dupe(u8, token) else null,
    };
}

fn parseRawInferenceS3Credentials(
    alloc: std.mem.Allocator,
    raw_root: std.json.ObjectMap,
    fallback: ?s3_openapi.Credentials,
) !?Config.S3CredentialsConfig {
    if (raw_root.get("inference")) |inference_value| {
        if (inference_value == .object) {
            if (inference_value.object.get("s3_credentials")) |credentials_value| {
                const parsed = try record_reader.parseFromValue(s3_openapi.Credentials, alloc, credentials_value, .{
                    .allocate = .alloc_always,
                    .ignore_unknown_fields = true,
                });
                defer parsed.deinit();
                return try s3CredentialsFromOpenApi(alloc, parsed.value);
            }
        }
    }
    return if (fallback) |credentials| try s3CredentialsFromOpenApi(alloc, credentials) else null;
}

fn parseRemoteContentHttpCredential(alloc: std.mem.Allocator, value: std.json.Value) !Config.HTTPCredentialConfig {
    const parsed = try record_reader.parseFromValue(scraping_openapi.HTTPCredentialConfig, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    var cfg = Config.HTTPCredentialConfig{
        .base_url = if (parsed.value.base_url) |base_url| try alloc.dupe(u8, base_url) else null,
        .security = if (parsed.value.security) |security| try contentSecurityFromOpenApi(alloc, security) else null,
    };
    errdefer cfg.deinit(alloc);

    if (parsed.value.headers) |headers| {
        var it = headers.map.iterator();
        while (it.next()) |entry| {
            const key = try alloc.dupe(u8, entry.key_ptr.*);
            errdefer alloc.free(key);
            const header_value = try alloc.dupe(u8, entry.value_ptr.*);
            errdefer alloc.free(header_value);
            const gop = try cfg.headers.getOrPut(alloc, key);
            if (gop.found_existing) {
                alloc.free(key);
                alloc.free(header_value);
                return error.InvalidConfig;
            }
            gop.key_ptr.* = key;
            gop.value_ptr.* = header_value;
        }
    }

    return cfg;
}

fn parseConnectionsConfig(alloc: std.mem.Allocator, maybe_value: ?std.json.Value) !Config.ConnectionsConfig {
    var connections = Config.ConnectionsConfig{};
    errdefer deinitConnectionsConfig(alloc, &connections);

    const value = maybe_value orelse return connections;
    if (value != .object) return error.InvalidConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, local_inference_connection_id) or std.mem.eql(u8, entry.key_ptr.*, default_inference_connection_id) or std.mem.eql(u8, entry.key_ptr.*, named_inference_connection_id)) return error.InvalidConfig;
        const id = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(id);
        var connection = try parseConnectionConfig(alloc, entry.value_ptr.*);
        errdefer connection.deinit(alloc);

        const gop = try connections.getOrPut(alloc, id);
        if (gop.found_existing) {
            alloc.free(id);
            connection.deinit(alloc);
            return error.InvalidConfig;
        }
        gop.key_ptr.* = id;
        gop.value_ptr.* = connection;
    }

    return connections;
}

fn deinitConnectionsConfig(alloc: std.mem.Allocator, connections: *Config.ConnectionsConfig) void {
    var it = connections.iterator();
    while (it.next()) |entry| {
        alloc.free(entry.key_ptr.*);
        entry.value_ptr.deinit(alloc);
    }
    connections.deinit(alloc);
}

fn validateArtifactLocation(location: Config.ObjectStorageLocation, connections: *const Config.ConnectionsConfig) !void {
    const name = location.connection orelse return error.InvalidConfig;
    if (name.len == 0 or name.len > 1024) return error.InvalidConfig;
    const connection = connections.get(name) orelse return error.InvalidConfig;
    const external = connection.external_io orelse return error.InvalidConfig;
    if (connection.kind != .external_io or external.protocol != .filesystem) return error.InvalidConfig;
    const bucket = location.bucket orelse return error.InvalidConfig;
    if (bucket.len < 3 or bucket.len > 63 or std.mem.indexOfAny(u8, bucket, "/\\\x00") != null) return error.InvalidConfig;
    if (location.prefix) |prefix| {
        if (prefix.len > 4096 or std.mem.indexOfAny(u8, prefix, "\\\x00") != null) return error.InvalidConfig;
        var parts = std.mem.splitScalar(u8, prefix, '/');
        while (parts.next()) |part| if (part.len == 0 or std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return error.InvalidConfig;
    }
    for (connection.capabilities) |capability| {
        if (std.mem.eql(u8, capability, "storage.primary")) break;
    } else return error.InvalidConfig;
}

fn sameArtifactRoot(a: Config.ObjectStorageLocation, b: Config.ObjectStorageLocation) bool {
    return std.mem.eql(u8, a.connection.?, b.connection.?) and std.mem.eql(u8, a.prefix orelse "native-lake-indexes", b.prefix orelse "native-lake-indexes");
}

fn validateStorageConnections(
    storage: *const Config.StorageConfig,
    connections: *const Config.ConnectionsConfig,
) !void {
    if (storage.artifact_protection) |policy| {
        try validateArtifactLocation(storage.artifacts, connections);
        for (policy.retained, 0..) |entry, i| {
            const location = entry.location();
            try validateArtifactLocation(location, connections);
            if (sameArtifactRoot(location, storage.artifacts)) return error.InvalidConfig;
            for (policy.retained[0..i]) |prior| if (sameArtifactRoot(location, prior.location())) return error.InvalidConfig;
        }
    } else if (storage.artifacts.connection != null or storage.artifacts.bucket != null or storage.artifacts.prefix != null) {
        try validateStorageConnection(connections, storage.artifacts.connection orelse return error.InvalidConfig, storage.artifacts.bucket orelse return error.InvalidConfig, storage.artifacts.prefix, "", "native-lake-indexes");
    }
    if (storage.engine != .object) return;
    const default_connection = storage.object_connection orelse return error.InvalidConfig;
    const default_bucket = storage.object_bucket orelse return error.InvalidConfig;
    const default_prefix = storage.object_prefix orelse "";
    const lanes = [_]Config.ObjectStorageLocation{
        storage.object_lanes.artifacts,
        storage.object_lanes.manifests,
        storage.object_lanes.wal,
        storage.object_lanes.progress,
        storage.object_lanes.catalog,
    };
    const lane_names = [_][]const u8{ "artifacts", "manifests", "wal", "progress", "catalog" };
    for (lanes, lane_names) |lane, lane_name| {
        try validateStorageConnection(
            connections,
            lane.connection orelse default_connection,
            lane.bucket orelse default_bucket,
            lane.prefix,
            default_prefix,
            lane_name,
        );
    }
}

fn validateStorageConnection(
    connections: *const Config.ConnectionsConfig,
    connection_id: []const u8,
    bucket: []const u8,
    explicit_prefix: ?[]const u8,
    default_prefix: []const u8,
    lane_name: []const u8,
) !void {
    const connection = connections.get(connection_id) orelse return error.InvalidConfig;
    if (connection.kind != .external_io) return error.InvalidConfig;
    const external = connection.external_io orelse return error.InvalidConfig;
    if (external.protocol != .s3 and external.protocol != .gcs and external.protocol != .azure_blob) return error.InvalidConfig;
    var authorized = false;
    for (connection.capabilities) |capability| {
        if (std.mem.eql(u8, capability, "storage.primary")) {
            authorized = true;
            break;
        }
    }
    if (!authorized) return error.InvalidConfig;
    if (external.buckets.len == 0) return error.InvalidConfig;
    authorized = false;
    for (external.buckets) |allowed| {
        if (std.mem.eql(u8, allowed, bucket)) {
            authorized = true;
            break;
        }
    }
    if (!authorized) return error.InvalidConfig;
    if (external.prefix) |scope| {
        const normalized_scope = std.mem.trim(u8, scope, "/");
        if (normalized_scope.len > 0) {
            if (explicit_prefix) |target| {
                if (!prefixContains(normalized_scope, std.mem.trim(u8, target, "/"))) return error.InvalidConfig;
            } else {
                const normalized_default = std.mem.trim(u8, default_prefix, "/");
                if (normalized_default.len > 0) {
                    if (!derivedPrefixWithin(normalized_scope, normalized_default, lane_name)) return error.InvalidConfig;
                } else if (!prefixContains(normalized_scope, lane_name)) {
                    return error.InvalidConfig;
                }
            }
        }
    }
}

fn derivedPrefixWithin(scope: []const u8, base: []const u8, lane: []const u8) bool {
    if (prefixContains(scope, base)) return true;
    if (!std.mem.startsWith(u8, scope, base) or scope.len <= base.len or scope[base.len] != '/') return false;
    return prefixContains(scope[base.len + 1 ..], lane);
}

fn prefixContains(scope: []const u8, target: []const u8) bool {
    if (scope.len == 0) return true;
    if (!std.mem.startsWith(u8, target, scope)) return false;
    return target.len == scope.len or (target.len > scope.len and target[scope.len] == '/');
}

fn parseConnectionConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.ConnectionConfig {
    if (value != .object) return error.InvalidConfig;
    if (!objectContainsOnly(value.object, &.{ "display_name", "provider", "kind", "capabilities", "inference", "web_search", "external_io", "cdc" })) return error.InvalidConfig;
    const kind = try requiredEnumField(Config.ConnectionKind, value.object, "kind");
    const selected_member = switch (kind) {
        .inference => "inference",
        .web_search => "web_search",
        .external_io => "external_io",
        .cdc => "cdc",
    };
    for ([_][]const u8{ "inference", "web_search", "external_io", "cdc" }) |member| {
        if (std.mem.eql(u8, member, selected_member)) {
            if (value.object.get(member) == null) return error.InvalidConfig;
        } else if (value.object.get(member) != null) return error.InvalidConfig;
    }
    var connection = Config.ConnectionConfig{
        .display_name = try optionalStringFieldDup(alloc, value.object, "display_name"),
        .provider = try optionalStringFieldDup(alloc, value.object, "provider"),
        .kind = kind,
        .capabilities = try requiredStringArrayField(alloc, value.object, "capabilities"),
    };
    errdefer connection.deinit(alloc);

    switch (kind) {
        .inference => connection.inference = try parseInferenceConnectionConfig(alloc, value.object.get("inference") orelse return error.InvalidConfig),
        .web_search => {
            if (connection.provider == null) return error.InvalidConfig;
            connection.web_search = try parseWebSearchConnectionConfig(alloc, value.object.get("web_search") orelse return error.InvalidConfig);
        },
        .external_io => connection.external_io = try parseExternalIoConnectionConfig(alloc, value.object.get("external_io") orelse return error.InvalidConfig),
        .cdc => connection.cdc = try parseCdcConnectionConfig(alloc, value.object.get("cdc") orelse return error.InvalidConfig),
    }
    return connection;
}

pub const InferenceModelReference = struct {
    connection: []const u8,
    model: []const u8,

    pub fn parse(id: []const u8) !?InferenceModelReference {
        const prefix = "connections/";
        if (!std.mem.startsWith(u8, id, prefix)) return null;
        const rest = id[prefix.len..];
        const separator = std.mem.indexOf(u8, rest, "/models/") orelse return error.InvalidModelIdentity;
        const connection = rest[0..separator];
        const model = rest[separator + "/models/".len ..];
        if (connection.len == 0 or model.len == 0 or std.mem.indexOfScalar(u8, connection, '/') != null) return error.InvalidModelIdentity;
        try validateInferenceModelPath(model);
        return .{ .connection = connection, .model = model };
    }
};

pub fn validateInferenceModelPath(model: []const u8) !void {
    for (model) |byte| {
        if (std.ascii.isControl(byte) or std.mem.indexOfScalar(u8, "?%#\\", byte) != null)
            return error.InvalidModelIdentity;
    }
    var segments = std.mem.splitScalar(u8, model, '/');
    while (segments.next()) |segment| {
        if (segment.len == 0 or std.mem.eql(u8, segment, ".") or std.mem.eql(u8, segment, ".."))
            return error.InvalidModelIdentity;
    }
}

test "connection model references preserve qualified model names and reject unsafe paths" {
    const valid = (try InferenceModelReference.parse("connections/aws/models/vendor/model:0")).?;
    try std.testing.expectEqualStrings("vendor/model:0", valid.model);
    for ([_][]const u8{ "a/../b", "a//b", "a?b", "a%2fb", "a\x00b" }) |model| {
        try std.testing.expectError(error.InvalidModelIdentity, validateInferenceModelPath(model));
    }
}

pub fn resolveInferenceConnection(connections: *const Config.ConnectionsConfig, id: []const u8, capability: []const u8) !Config.InferenceConnectionConfig {
    const connection = connections.get(id) orelse return error.ConnectionNotFound;
    if (connection.kind != .inference) return error.ConnectionNotInference;
    try requireInferenceCapability(connection.capabilities, capability);
    return connection.inference orelse error.InvalidConfig;
}

pub fn requireInferenceCapability(capabilities: []const []const u8, required: []const u8) !void {
    for (capabilities) |capability| {
        if (std.mem.eql(u8, capability, required)) return;
    }
    return error.ConnectionCapabilityMissing;
}

pub fn inferenceAddressFilter(allow_private_ips: ?bool) ?@import("httpx").AddressFilter {
    if (allow_private_ips == false) return scraping.globalAddressFilter();
    return null;
}

pub fn validInferenceURL(raw_url: []const u8) bool {
    if (std.mem.indexOfAny(u8, raw_url, "?#") != null) return false;
    const parsed = std.Uri.parse(raw_url) catch return false;
    return parsed.host != null and parsed.user == null and parsed.password == null and
        (std.ascii.eqlIgnoreCase(parsed.scheme, "http") or std.ascii.eqlIgnoreCase(parsed.scheme, "https"));
}

// The allocator belongs to the invocation or discovery request arena.
pub fn resolveInferenceHeaders(
    arena: std.mem.Allocator,
    secret_store: ?*secrets.FileStore,
    raw_headers: std.StringArrayHashMapUnmanaged([]u8),
) ![]const [2][]const u8 {
    if (raw_headers.count() == 0) return &.{};
    if (raw_headers.count() > max_inference_connection_headers) return error.InvalidConfig;
    const headers = try arena.alloc([2][]const u8, raw_headers.count());
    for (raw_headers.keys(), raw_headers.values(), headers) |name, raw, *header| {
        const value = try secrets.resolveReferenceOwned(arena, secret_store, raw);
        if (!validInferenceHeaderValue(value)) return error.InvalidConfig;
        header.* = .{ name, value };
    }
    return headers;
}

fn deinitInferenceHeaderMap(alloc: std.mem.Allocator, headers: *std.StringArrayHashMapUnmanaged([]u8)) void {
    for (headers.keys(), headers.values()) |key, value| {
        alloc.free(key);
        alloc.free(value);
    }
    headers.deinit(alloc);
}

pub const InferenceAttributionScope = struct { tenant: []const u8, project: ?[]const u8 = null };

pub const InferenceAttributionIdentity = union(enum) {
    principal: []const u8,
    scope: InferenceAttributionScope,
    workload: Workload,

    pub const Workload = struct {
        operation: enum { index_embed, index_extract, index_generate, index_decide, index_transcribe, index_read },
        physical_table: []const u8,
    };

    pub fn billingScope(identity: ?InferenceAttributionIdentity) ?InferenceAttributionScope {
        return switch (identity orelse return null) {
            .scope => |value| value,
            else => null,
        };
    }
};

/// The caller supplies metadata from an authenticated identity. The slices
/// borrow the supplied arena and are suitable for an admission-time snapshot.
pub fn inferenceScopeFromAuthenticatedMetadata(arena: std.mem.Allocator, metadata_json: []const u8) !?InferenceAttributionScope {
    if (metadata_json.len == 0) return null;
    const value = std.json.parseFromSliceLeaky(std.json.Value, arena, metadata_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    if (value != .object) return null;
    const tenant = value.object.get("tenant_id");
    const project = value.object.get("project_id");
    if (tenant == null and project == null) return null;
    // An explicitly malformed scope must fail the scope lookup rather than
    // letting a mixed policy charge a different username billing account.
    if (tenant == null or tenant.? != .string or (project != null and project.? != .string))
        return .{ .tenant = "" };
    return .{ .tenant = tenant.?.string, .project = if (project) |attribute| attribute.string else null };
}

pub fn authenticatedInferenceAttribution(
    mapping: ?Config.InferenceConnectionConfig.InferenceAttribution,
    principal: ?[]const u8,
    scope: ?InferenceAttributionScope,
) ?InferenceAttributionIdentity {
    const rules = mapping orelse return null;
    const username = principal orelse return null;
    if (scope) |value| {
        if (rules.tenants.count() != 0 or rules.projects.count() != 0) return .{ .scope = value };
    }
    return .{ .principal = username };
}

pub fn resolveAttributedInferenceHeaders(
    arena: std.mem.Allocator,
    secret_store: ?*secrets.FileStore,
    static: std.StringArrayHashMapUnmanaged([]u8),
    attribution: ?Config.InferenceConnectionConfig.InferenceAttribution,
    principal: ?[]const u8,
) ![]const [2][]const u8 {
    return resolveInferenceHeadersForIdentity(arena, secret_store, static, attribution, if (principal) |name| .{ .principal = name } else null);
}

pub fn resolveInferenceHeadersForIdentity(
    arena: std.mem.Allocator,
    secret_store: ?*secrets.FileStore,
    static: std.StringArrayHashMapUnmanaged([]u8),
    attribution: ?Config.InferenceConnectionConfig.InferenceAttribution,
    identity: ?InferenceAttributionIdentity,
) ![]const [2][]const u8 {
    const mapping = attribution orelse return resolveInferenceHeaders(arena, secret_store, static);
    const raw = try selectInferenceAttribution(arena, mapping, identity);
    const value = try secrets.resolveReferenceOwned(arena, secret_store, raw);
    if (!validInferenceHeaderValue(value)) return error.InvalidConfig;
    const fixed = try resolveInferenceHeaders(arena, secret_store, static);
    const header = [_][2][]const u8{.{ mapping.header, value }};
    return std.mem.concat(arena, [2][]const u8, &.{ fixed, &header });
}

fn validAttributionScopeComponent(value: []const u8) bool {
    if (value.len == 0) return false;
    for (value) |byte| if (byte == '/' or std.ascii.isControl(byte)) return false;
    return true;
}

pub fn selectInferenceAttribution(
    scratch: std.mem.Allocator,
    mapping: Config.InferenceConnectionConfig.InferenceAttribution,
    identity: ?InferenceAttributionIdentity,
) ![]const u8 {
    return switch (identity orelse return error.InferenceAttributionDenied) {
        .principal => |username| mapping.principals.get(username),
        .scope => |scope| blk: {
            if (!validAttributionScopeComponent(scope.tenant)) return error.InferenceAttributionDenied;
            const project = scope.project orelse break :blk mapping.tenants.get(scope.tenant);
            if (!validAttributionScopeComponent(project)) return error.InferenceAttributionDenied;
            const key = try std.fmt.allocPrint(scratch, "{s}/{s}", .{ scope.tenant, project });
            break :blk mapping.projects.get(key);
        },
        .workload => |workload| blk: {
            if (workload.physical_table.len == 0) return error.InferenceAttributionDenied;
            const key = try std.fmt.allocPrint(scratch, "{s}/{s}", .{ @tagName(workload.operation), workload.physical_table });
            break :blk mapping.workloads.get(key);
        },
    } orelse return error.InferenceAttributionDenied;
}

pub const InferenceRequestHeaders = struct {
    fixed: std.StringArrayHashMapUnmanaged([]u8),
    billing: ?[2][]const u8,
    secret_store: ?*secrets.FileStore,

    /// Retain the authorized unresolved references. The immutable connection
    /// config and secret store outlive the client holding this source.
    pub fn init(arena: std.mem.Allocator, connection: Config.InferenceConnectionConfig, secret_store: ?*secrets.FileStore, identity: ?InferenceAttributionIdentity) !InferenceRequestHeaders {
        const billing: ?[2][]const u8 = if (connection.attribution) |mapping|
            .{ mapping.header, try selectInferenceAttribution(arena, mapping, identity) }
        else
            null;
        return .{ .fixed = connection.headers, .billing = billing, .secret_store = secret_store };
    }

    pub fn source(self: *const InferenceRequestHeaders) @import("httpx").RequestHeaders {
        return .{ .context = self, .apply = apply };
    }

    fn apply(raw: *const anyopaque, out: *@import("httpx").Headers) !void {
        const self: *const InferenceRequestHeaders = @ptrCast(@alignCast(raw));
        for (self.fixed.keys(), self.fixed.values()) |name, reference| {
            try self.applyOne(out, name, reference);
        }
        if (self.billing) |billing| try self.applyOne(out, billing[0], billing[1]);
    }

    fn applyOne(self: *const InferenceRequestHeaders, out: *@import("httpx").Headers, name: []const u8, reference: []const u8) !void {
        if (secrets.parseSecretReference(reference) == null) {
            if (!validInferenceHeaderValue(reference)) return error.InvalidConfig;
            return out.set(name, reference);
        }
        const value = try secrets.resolveReferenceOwned(out.allocator, self.secret_store, reference);
        defer {
            std.crypto.secureZero(u8, value);
            out.allocator.free(value);
        }
        if (!validInferenceHeaderValue(value)) return error.InvalidConfig;
        try out.set(name, value);
    }
};

fn parseInferenceAttribution(alloc: std.mem.Allocator, value: std.json.Value) !Config.InferenceConnectionConfig.InferenceAttribution {
    if (value != .object or !objectContainsOnly(value.object, &.{ "header", "principals", "workloads", "tenants", "projects" })) return error.InvalidConfig;
    var result: Config.InferenceConnectionConfig.InferenceAttribution = .{ .header = try requiredStringFieldDup(alloc, value.object, "header") };
    errdefer result.deinit(alloc);
    if (!validInferenceHeaderName(result.header)) return error.InvalidConfig;
    if (value.object.get("principals")) |principals| try parseInferenceAttributionMap(alloc, principals, &result.principals);
    if (value.object.get("workloads")) |workloads| try parseInferenceAttributionMap(alloc, workloads, &result.workloads);
    if (value.object.get("tenants")) |tenants| try parseInferenceAttributionMap(alloc, tenants, &result.tenants);
    if (value.object.get("projects")) |projects| try parseInferenceAttributionMap(alloc, projects, &result.projects);
    if (result.principals.count() == 0 and result.workloads.count() == 0 and result.tenants.count() == 0 and result.projects.count() == 0) return error.InvalidConfig;
    return result;
}

fn parseInferenceAttributionMap(alloc: std.mem.Allocator, value: std.json.Value, result: *std.StringArrayHashMapUnmanaged([]u8)) !void {
    if (value != .object) return error.InvalidConfig;
    for (value.object.keys(), value.object.values()) |name, raw| {
        if (name.len == 0 or raw != .string or !validInferenceHeaderValue(raw.string)) return error.InvalidConfig;
        const key = try alloc.dupe(u8, name);
        errdefer alloc.free(key);
        const billing_value = try alloc.dupe(u8, raw.string);
        errdefer alloc.free(billing_value);
        try result.put(alloc, key, billing_value);
    }
}

pub const max_inference_connection_headers = 16;

fn parseInferenceConnectionConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.InferenceConnectionConfig {
    if (value != .object) return error.InvalidConfig;
    if (!objectContainsOnly(value.object, &.{ "provider", "url", "discovery_url", "api_key", "tls_ca_file", "allow_private_ips", "headers", "attribution", "region", "project_id", "location", "credentials_path", "workspace_id", "account_id", "gateway_id", "names", "configured_model_types", "max_image_input_tokens" })) return error.InvalidConfig;
    const image_tokens = try optionalU64Field(value.object, "max_image_input_tokens");
    if (image_tokens == 0) return error.InvalidConfig;
    var cfg: Config.InferenceConnectionConfig = .{
        .provider = try requiredStringFieldDup(alloc, value.object, "provider"),
        .max_image_input_tokens = image_tokens,
    };
    errdefer cfg.deinit(alloc);
    cfg.url = try optionalStringFieldDup(alloc, value.object, "url");
    cfg.discovery_url = try optionalStringFieldDup(alloc, value.object, "discovery_url");
    if (cfg.discovery_url) |url| {
        if (!std.mem.eql(u8, cfg.provider, "cloudflare") or !validInferenceURL(url)) return error.InvalidConfig;
    }
    cfg.api_key = try optionalStringFieldDup(alloc, value.object, "api_key");
    cfg.allow_private_ips = try optionalBoolField(value.object, "allow_private_ips");
    cfg.tls_ca_file = try optionalStringFieldDup(alloc, value.object, "tls_ca_file");
    if (cfg.tls_ca_file) |path| {
        if (!std.fs.path.isAbsolute(path) or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidConfig;
        const url = cfg.url orelse return error.InvalidConfig;
        const uri = std.Uri.parse(url) catch return error.InvalidConfig;
        if (!std.ascii.eqlIgnoreCase(uri.scheme, "https") or uri.host == null or uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) return error.InvalidConfig;
    }
    cfg.region = try optionalStringFieldDup(alloc, value.object, "region");
    cfg.project_id = try optionalStringFieldDup(alloc, value.object, "project_id");
    cfg.location = try optionalStringFieldDup(alloc, value.object, "location");
    cfg.credentials_path = try optionalStringFieldDup(alloc, value.object, "credentials_path");
    cfg.workspace_id = try optionalStringFieldDup(alloc, value.object, "workspace_id");
    cfg.account_id = try optionalStringFieldDup(alloc, value.object, "account_id");
    cfg.gateway_id = try optionalStringFieldDup(alloc, value.object, "gateway_id");
    if (std.mem.eql(u8, cfg.provider, "cloudflare")) {
        const routing = @import("antfly_embeddings").cloudflare;
        routing.identifier(cfg.account_id orelse return error.InvalidConfig) catch return error.InvalidConfig;
        if (cfg.gateway_id) |gateway| routing.identifier(gateway) catch return error.InvalidConfig;
    } else if (cfg.account_id != null or cfg.gateway_id != null) return error.InvalidConfig;
    cfg.names = try optionalStringArrayField(alloc, value.object, "names") orelse &.{};
    cfg.configured_model_types = try optionalStringArrayField(alloc, value.object, "configured_model_types") orelse &.{};

    if (value.object.get("headers")) |headers| {
        if (headers != .object or headers.object.count() > max_inference_connection_headers) return error.InvalidConfig;
        for (headers.object.keys(), headers.object.values()) |name, raw| {
            if (!validInferenceHeaderName(name) or raw != .string or !validInferenceHeaderValue(raw.string)) return error.InvalidConfig;
            for (cfg.headers.keys()) |existing| {
                if (std.ascii.eqlIgnoreCase(existing, name)) return error.InvalidConfig;
            }
            const key = try alloc.dupe(u8, name);
            errdefer alloc.free(key);
            const header_value = try alloc.dupe(u8, raw.string);
            errdefer alloc.free(header_value);
            try cfg.headers.put(alloc, key, header_value);
        }
    }
    if (value.object.get("attribution")) |raw| {
        cfg.attribution = try parseInferenceAttribution(alloc, raw);
        if (cfg.headers.count() == max_inference_connection_headers) return error.InvalidConfig;
        for (cfg.headers.keys()) |name| {
            if (std.ascii.eqlIgnoreCase(name, cfg.attribution.?.header)) return error.InvalidConfig;
        }
    }
    if (cfg.headers.count() > 0 or cfg.tls_ca_file != null or cfg.attribution != null or cfg.allow_private_ips != null) {
        if (cfg.url) |url| {
            if (!validInferenceURL(url)) return error.InvalidConfig;
        } else if (std.mem.eql(u8, cfg.provider, "antfly")) return error.InvalidConfig;
        const supported = [_][]const u8{ "antfly", "openai", "anthropic", "openrouter", "ollama", "cohere", "gemini", "vertex", "bedrock", "cloudflare", "jev", "elevenlabs", "pioneer" };
        for (supported) |provider| {
            if (std.mem.eql(u8, cfg.provider, provider)) break;
        } else return error.InvalidConfig;
    }
    return cfg;
}

fn validInferenceHeaderName(name: []const u8) bool {
    if (name.len == 0 or name.len > 128) return false;
    for (name) |byte| {
        if (!std.ascii.isAlphanumeric(byte) and std.mem.indexOfScalar(u8, "!#$%&'*+-.^_`|~", byte) == null) return false;
    }
    if (std.ascii.startsWithIgnoreCase(name, "x-antfly-") or std.ascii.startsWithIgnoreCase(name, "proxy-")) return false;
    for ([_][]const u8{
        "authorization",     "host",              "content-length",         "content-type",    "content-encoding",
        "transfer-encoding", "connection",        "upgrade",                "keep-alive",      "te",
        "trailer",           "anthropic-version", "anthropic-workspace-id", "anthropic-beta",  "expect",
        "cookie",            "set-cookie",        "forwarded",              "accept-encoding", "x-api-key",
        "cf-aig-gateway-id",
    }) |reserved| {
        if (std.ascii.eqlIgnoreCase(name, reserved)) return false;
    }
    return !std.ascii.startsWithIgnoreCase(name, "x-forwarded-") and
        !std.ascii.startsWithIgnoreCase(name, "x-goog-") and
        !std.ascii.startsWithIgnoreCase(name, "x-amz-");
}

pub fn validInferenceHeaderValue(value: []const u8) bool {
    if (value.len > 4096) return false;
    for (value) |byte| {
        if (byte < 0x20 or byte > 0x7e) return false;
    }
    return true;
}

fn parseWebSearchConnectionConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.WebSearchConnectionConfig {
    if (value != .object) return error.InvalidConfig;
    if (!objectContainsOnly(value.object, &.{ "service", "max_results", "timeout_ms", "safe_search", "language", "region", "include_content", "include_highlights", "api_key", "endpoint", "project_id", "location", "data_store", "serving_config", "credentials_path", "include_domains", "exclude_domains" })) return error.InvalidConfig;
    return .{
        .service = try optionalStringFieldDup(alloc, value.object, "service"),
        .max_results = try optionalU32Field(value.object, "max_results"),
        .timeout_ms = try optionalU32Field(value.object, "timeout_ms"),
        .safe_search = try optionalBoolField(value.object, "safe_search"),
        .language = try optionalStringFieldDup(alloc, value.object, "language"),
        .region = try optionalStringFieldDup(alloc, value.object, "region"),
        .include_content = try optionalBoolField(value.object, "include_content"),
        .include_highlights = try optionalBoolField(value.object, "include_highlights"),
        .api_key = try optionalStringFieldDup(alloc, value.object, "api_key"),
        .endpoint = try optionalStringFieldDup(alloc, value.object, "endpoint"),
        .project_id = try optionalStringFieldDup(alloc, value.object, "project_id"),
        .location = try optionalStringFieldDup(alloc, value.object, "location"),
        .data_store = try optionalStringFieldDup(alloc, value.object, "data_store"),
        .serving_config = try optionalStringFieldDup(alloc, value.object, "serving_config"),
        .credentials_path = try optionalStringFieldDup(alloc, value.object, "credentials_path"),
        .include_domains = try optionalStringArrayField(alloc, value.object, "include_domains") orelse &.{},
        .exclude_domains = try optionalStringArrayField(alloc, value.object, "exclude_domains") orelse &.{},
    };
}

fn parseExternalIoConnectionConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.ExternalIoConnectionConfig {
    if (value != .object) return error.InvalidConfig;
    var cfg = Config.ExternalIoConnectionConfig{
        .protocol = try requiredEnumField(Config.ExternalIoProtocol, value.object, "protocol"),
    };
    errdefer cfg.deinit(alloc);
    switch (cfg.protocol) {
        .s3 => {
            if (!objectContainsOnly(value.object, &.{ "protocol", "endpoint", "region", "sse_kms_key_id", "addressing_style", "bucket_provisioning", "buckets", "prefix", "credentials", "use_ssl" })) return error.InvalidConfig;
            cfg.endpoint = try optionalStringFieldDup(alloc, value.object, "endpoint");
            cfg.region = try optionalStringFieldDup(alloc, value.object, "region");
            cfg.sse_kms_key_id = try optionalStringFieldDup(alloc, value.object, "sse_kms_key_id");
            cfg.addressing_style = try optionalEnumField(Config.S3AddressingStyle, value.object, "addressing_style") orelse .virtual_hosted;
            cfg.bucket_provisioning = try optionalEnumField(Config.BucketProvisioning, value.object, "bucket_provisioning") orelse .require_existing;
            cfg.buckets = try optionalStringArrayField(alloc, value.object, "buckets") orelse &.{};
            cfg.prefix = try optionalStringFieldDup(alloc, value.object, "prefix");
            cfg.credentials = try parseAwsCredentialConfig(alloc, value.object.get("credentials"));
            cfg.use_ssl = try optionalBoolField(value.object, "use_ssl");
        },
        .gcs => {
            if (!objectContainsOnly(value.object, &.{ "protocol", "endpoint", "upload_endpoint", "project_id", "bucket_provisioning", "buckets", "prefix", "credentials" })) return error.InvalidConfig;
            cfg.endpoint = try optionalStringFieldDup(alloc, value.object, "endpoint");
            cfg.upload_endpoint = try optionalStringFieldDup(alloc, value.object, "upload_endpoint");
            cfg.project_id = try optionalStringFieldDup(alloc, value.object, "project_id");
            cfg.bucket_provisioning = try optionalEnumField(Config.BucketProvisioning, value.object, "bucket_provisioning") orelse .require_existing;
            cfg.buckets = try optionalStringArrayField(alloc, value.object, "buckets") orelse &.{};
            cfg.prefix = try optionalStringFieldDup(alloc, value.object, "prefix");
            cfg.gcs_credentials = try parseGcsCredentialConfig(alloc, value.object.get("credentials"));
        },
        .azure_blob => {
            if (!objectContainsOnly(value.object, &.{ "protocol", "account", "endpoint", "bucket_provisioning", "buckets", "prefix", "credentials" })) return error.InvalidConfig;
            cfg.account = try requiredStringFieldDup(alloc, value.object, "account");
            scraping.validateAzureAccount(cfg.account.?) catch return error.InvalidConfig;
            cfg.endpoint = try optionalStringFieldDup(alloc, value.object, "endpoint");
            cfg.bucket_provisioning = try optionalEnumField(Config.BucketProvisioning, value.object, "bucket_provisioning") orelse .require_existing;
            cfg.buckets = try optionalStringArrayField(alloc, value.object, "buckets") orelse &.{};
            for (cfg.buckets) |container| scraping.validateAzureContainer(container) catch return error.InvalidConfig;
            cfg.prefix = try optionalStringFieldDup(alloc, value.object, "prefix");
            cfg.azure_credentials = try parseAzureCredentialConfig(alloc, value.object.get("credentials"));
        },
        .filesystem => {
            if (!objectContainsOnly(value.object, &.{ "protocol", "root" })) return error.InvalidConfig;
            cfg.root = try requiredStringFieldDup(alloc, value.object, "root");
            if (cfg.root.?.len == 0 or !std.fs.path.isAbsolute(cfg.root.?)) return error.InvalidConfig;
        },
        .http => {
            if (!objectContainsOnly(value.object, &.{ "protocol", "hosts", "headers" })) return error.InvalidConfig;
            cfg.hosts = try optionalStringArrayField(alloc, value.object, "hosts") orelse &.{};
        },
    }

    if (cfg.protocol == .s3 or cfg.protocol == .gcs or cfg.protocol == .azure_blob) {
        if (cfg.buckets.len == 0 or cfg.buckets.len > 64) return error.InvalidConfig;
        for (cfg.buckets, 0..) |bucket, i| {
            if (bucket.len < 3 or bucket.len > 63 or !std.mem.eql(u8, bucket, std.mem.trim(u8, bucket, " \t\r\n"))) {
                return error.InvalidConfig;
            }
            for (cfg.buckets[0..i]) |previous| {
                if (std.mem.eql(u8, previous, bucket)) return error.InvalidConfig;
            }
        }
    }

    if (value.object.get("headers")) |headers| {
        if (headers != .object) return error.InvalidConfig;
        var it = headers.object.iterator();
        while (it.next()) |entry| {
            const key = try alloc.dupe(u8, entry.key_ptr.*);
            errdefer alloc.free(key);
            const header_value = switch (entry.value_ptr.*) {
                .string => |string| try alloc.dupe(u8, string),
                else => return error.InvalidConfig,
            };
            errdefer alloc.free(header_value);
            const gop = try cfg.headers.getOrPut(alloc, key);
            if (gop.found_existing) {
                alloc.free(key);
                alloc.free(header_value);
                return error.InvalidConfig;
            }
            gop.key_ptr.* = key;
            gop.value_ptr.* = header_value;
        }
    }

    return cfg;
}

fn parseGcsCredentialConfig(alloc: std.mem.Allocator, maybe_value: ?std.json.Value) !Config.GcsCredentialConfig {
    const value = maybe_value orelse return .{};
    if (value != .object or !objectContainsOnly(value.object, &.{ "source", "bearer_token", "service_account_json", "credentials_path", "scope" })) return error.InvalidConfig;
    var cfg = Config.GcsCredentialConfig{
        .source = try requiredEnumField(Config.GcsCredentialSource, value.object, "source"),
        .bearer_token = try optionalStringFieldDup(alloc, value.object, "bearer_token"),
        .service_account_json = try optionalStringFieldDup(alloc, value.object, "service_account_json"),
        .credentials_path = try optionalStringFieldDup(alloc, value.object, "credentials_path"),
        .scope = try optionalStringFieldDup(alloc, value.object, "scope"),
    };
    errdefer cfg.deinit(alloc);
    switch (cfg.source) {
        .default => if (cfg.bearer_token != null or cfg.service_account_json != null or cfg.credentials_path != null) return error.InvalidConfig,
        .bearer_token => if (cfg.bearer_token == null or cfg.service_account_json != null or cfg.credentials_path != null) return error.InvalidConfig,
        .service_account => if ((cfg.service_account_json == null) == (cfg.credentials_path == null) or cfg.bearer_token != null) return error.InvalidConfig,
    }
    return cfg;
}

fn parseAzureCredentialConfig(alloc: std.mem.Allocator, maybe_value: ?std.json.Value) !Config.AzureCredentialConfig {
    const value = maybe_value orelse return .{};
    if (value != .object or !objectContainsOnly(value.object, &(.{"source"} ++ Config.azure_credential_fields))) return error.InvalidConfig;
    var cfg = Config.AzureCredentialConfig{ .source = try requiredEnumField(Config.AzureCredentialSource, value.object, "source") };
    errdefer cfg.deinit(alloc);
    inline for (Config.azure_credential_fields) |name| @field(cfg, name) = try optionalStringFieldDup(alloc, value.object, name);
    cfg.validate() catch return error.InvalidConfig;
    return cfg;
}

fn parseAwsCredentialConfig(alloc: std.mem.Allocator, maybe_value: ?std.json.Value) !Config.AwsCredentialConfig {
    const value = maybe_value orelse return .{};
    if (value != .object) return error.InvalidConfig;
    const source = try requiredEnumField(Config.AwsCredentialSource, value.object, "source");
    const allowed = switch (source) {
        .default => &[_][]const u8{"source"},
        .static => &[_][]const u8{ "source", "access_key_id", "secret_access_key", "session_token" },
        .profile => &[_][]const u8{ "source", "profile", "shared_credentials_file" },
        .web_identity => &[_][]const u8{ "source", "role_arn", "token_file", "session_name", "sts_endpoint" },
    };
    if (!objectContainsOnly(value.object, allowed)) return error.InvalidConfig;
    var cfg = Config.AwsCredentialConfig{ .source = source };
    errdefer cfg.deinit(alloc);
    cfg.access_key_id = try optionalStringFieldDup(alloc, value.object, "access_key_id");
    cfg.secret_access_key = try optionalStringFieldDup(alloc, value.object, "secret_access_key");
    cfg.session_token = try optionalStringFieldDup(alloc, value.object, "session_token");
    cfg.profile = try optionalStringFieldDup(alloc, value.object, "profile");
    cfg.shared_credentials_file = try optionalStringFieldDup(alloc, value.object, "shared_credentials_file");
    cfg.role_arn = try optionalStringFieldDup(alloc, value.object, "role_arn");
    cfg.token_file = try optionalStringFieldDup(alloc, value.object, "token_file");
    cfg.session_name = try optionalStringFieldDup(alloc, value.object, "session_name");
    cfg.sts_endpoint = try optionalStringFieldDup(alloc, value.object, "sts_endpoint");
    switch (source) {
        .default => {},
        .static => if (cfg.access_key_id == null or cfg.secret_access_key == null) return error.InvalidConfig,
        .profile => if (cfg.profile == null) return error.InvalidConfig,
        .web_identity => if (cfg.role_arn == null or cfg.token_file == null) return error.InvalidConfig,
    }
    return cfg;
}

fn parseCdcConnectionConfig(alloc: std.mem.Allocator, value: std.json.Value) !Config.CdcConnectionConfig {
    if (value != .object) return error.InvalidConfig;
    if (!objectContainsOnly(value.object, &.{ "provider", "dsn", "table_name", "source_ordinal", "external_table", "slot_name", "publication_name" })) return error.InvalidConfig;
    return .{
        .provider = try requiredStringFieldDup(alloc, value.object, "provider"),
        .dsn = try optionalStringFieldDup(alloc, value.object, "dsn"),
        .table_name = try optionalStringFieldDup(alloc, value.object, "table_name"),
        .source_ordinal = try optionalU32Field(value.object, "source_ordinal"),
        .external_table = try optionalStringFieldDup(alloc, value.object, "external_table"),
        .slot_name = try optionalStringFieldDup(alloc, value.object, "slot_name"),
        .publication_name = try optionalStringFieldDup(alloc, value.object, "publication_name"),
    };
}

fn requiredEnumField(comptime T: type, object: std.json.ObjectMap, field_name: []const u8) !T {
    const value = object.get(field_name) orelse return error.InvalidConfig;
    if (value != .string) return error.InvalidConfig;
    return std.meta.stringToEnum(T, value.string) orelse error.InvalidConfig;
}

fn requiredStringField(object: std.json.ObjectMap, field_name: []const u8) ![]const u8 {
    const value = object.get(field_name) orelse return error.InvalidConfig;
    if (value != .string) return error.InvalidConfig;
    return value.string;
}

fn parseObjectStorageLocation(
    alloc: std.mem.Allocator,
    maybe_value: ?std.json.Value,
) !Config.ObjectStorageLocation {
    const value = maybe_value orelse return .{};
    if (value != .object) return error.InvalidConfig;
    var location: Config.ObjectStorageLocation = .{};
    errdefer location.deinit(alloc);
    location.connection = try optionalStringFieldDup(alloc, value.object, "connection");
    location.bucket = try optionalStringFieldDup(alloc, value.object, "bucket");
    location.prefix = try optionalStringFieldDup(alloc, value.object, "prefix");
    return location;
}

fn validateObjectStorageLanes(value: std.json.Value) !void {
    if (value != .object or !objectContainsOnly(value.object, &.{ "artifacts", "manifests", "wal", "progress", "catalog" }))
        return error.InvalidConfig;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object or
            !objectContainsOnly(entry.value_ptr.object, &.{ "connection", "bucket", "prefix" }))
            return error.InvalidConfig;
        if (entry.value_ptr.object.get("connection")) |connection| {
            if (connection != .string or connection.string.len == 0) return error.InvalidConfig;
        }
        if (entry.value_ptr.object.get("bucket")) |bucket| {
            if (bucket != .string or bucket.string.len < 3 or bucket.string.len > 63) return error.InvalidConfig;
        }
    }
}

fn optionalEnumField(comptime T: type, object: std.json.ObjectMap, field_name: []const u8) !?T {
    const value = object.get(field_name) orelse return null;
    if (value != .string) return error.InvalidConfig;
    return std.meta.stringToEnum(T, value.string) orelse error.InvalidConfig;
}

fn objectContainsOnly(object: std.json.ObjectMap, allowed: []const []const u8) bool {
    var it = object.iterator();
    while (it.next()) |entry| {
        var found = false;
        for (allowed) |field| {
            if (std.mem.eql(u8, entry.key_ptr.*, field)) {
                found = true;
                break;
            }
        }
        if (!found) return false;
    }
    return true;
}

fn validateObjectMemberFields(parent: std.json.ObjectMap, name: []const u8, allowed: []const []const u8) !void {
    const value = parent.get(name) orelse return error.InvalidConfig;
    const object = switch (value) {
        .object => |member| member,
        else => return error.InvalidConfig,
    };
    if (!objectContainsOnly(object, allowed)) return error.InvalidConfig;
}

fn boundedPositiveInt(comptime T: type, value: ?i64, min: T, max: T, default_value: T) !T {
    const raw = value orelse return default_value;
    const cast = std.math.cast(T, raw) orelse return error.InvalidConfig;
    if (cast < min or cast > max) return error.InvalidConfig;
    return cast;
}

fn requiredStringFieldDup(alloc: std.mem.Allocator, object: std.json.ObjectMap, field_name: []const u8) ![]u8 {
    return try optionalStringFieldDup(alloc, object, field_name) orelse error.InvalidConfig;
}

fn optionalStringFieldDup(alloc: std.mem.Allocator, object: std.json.ObjectMap, field_name: []const u8) !?[]u8 {
    const value = object.get(field_name) orelse return null;
    return switch (value) {
        .string => try alloc.dupe(u8, value.string),
        else => error.InvalidConfig,
    };
}

fn requiredStringArrayField(alloc: std.mem.Allocator, object: std.json.ObjectMap, field_name: []const u8) ![]const []u8 {
    return try optionalStringArrayField(alloc, object, field_name) orelse error.InvalidConfig;
}

fn optionalStringArrayField(alloc: std.mem.Allocator, object: std.json.ObjectMap, field_name: []const u8) !?[]const []u8 {
    const value = object.get(field_name) orelse return null;
    if (value != .array) return error.InvalidConfig;
    const out = try alloc.alloc([]u8, value.array.items.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |entry| alloc.free(entry);
        alloc.free(out);
    }
    for (value.array.items, 0..) |item, i| {
        out[i] = switch (item) {
            .string => |string| try alloc.dupe(u8, string),
            else => return error.InvalidConfig,
        };
        filled = i + 1;
    }
    return out;
}

fn kernelJitFromOpenApi(
    alloc: std.mem.Allocator,
    value: ?inference_config_openapi.KernelJitConfig,
) !Config.InferenceConfig.KernelJitConfig {
    const config = value orelse return .{};
    const max_cache_bytes_mb = std.math.cast(usize, config.max_cache_bytes_mb orelse 1024) orelse
        return error.InvalidConfig;
    const preload_budget_ms = std.math.cast(u64, config.preload_budget_ms orelse 300_000) orelse
        return error.InvalidConfig;
    var result = Config.InferenceConfig.KernelJitConfig{
        .mode = if (config.mode) |mode| switch (mode) {
            .off => .off,
            .shadow => .shadow,
            .on => .on,
            .required => .required,
        } else .off,
        .cache_dir = if (config.cache_dir) |path| try alloc.dupe(u8, path) else null,
        .max_cache_bytes_mb = max_cache_bytes_mb,
        .preload_budget_ms = preload_budget_ms,
    };
    errdefer result.deinit(alloc);
    result.validate() catch return error.InvalidConfig;
    return result;
}

fn promptCacheFromOpenApi(
    value: ?inference_config_openapi.PromptCacheConfig,
) !Config.InferenceConfig.PromptCacheConfig {
    const config = value orelse return .{};
    const mode_name = config.mode orelse "block_hash";
    const mode: Config.InferenceConfig.PromptCacheConfig.Mode = if (std.mem.eql(u8, mode_name, "simple"))
        .simple
    else if (std.mem.eql(u8, mode_name, "block_hash"))
        .block_hash
    else if (std.mem.eql(u8, mode_name, "radix"))
        .radix
    else
        return error.InvalidConfig;
    const max_bytes_mb = std.math.cast(usize, config.max_bytes_mb orelse 512) orelse return error.InvalidConfig;
    const min_tokens = std.math.cast(usize, config.min_tokens orelse 64) orelse return error.InvalidConfig;
    const ttl_ms = std.math.cast(u64, config.ttl_ms orelse 300_000) orelse return error.InvalidConfig;
    const max_config_bytes_mb = std.math.maxInt(usize) / (1024 * 1024);
    const max_config_ttl_ms: u64 = @intCast(std.math.maxInt(i64));
    if (max_bytes_mb > max_config_bytes_mb or ttl_ms > max_config_ttl_ms) {
        return error.InvalidConfig;
    }
    return .{
        .enabled = config.enabled orelse false,
        .mode = mode,
        .max_bytes_mb = max_bytes_mb,
        .min_tokens = min_tokens,
        .ttl_ms = ttl_ms,
    };
}
// Shared by unified configuration and the standalone inference CLI loader.
pub fn parseInferencePreloadModels(
    alloc: std.mem.Allocator,
    raw_inference: ?std.json.Value,
) ![]Config.InferenceConfig.WarmModelConfig {
    const value = raw_inference orelse return &.{};
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidConfig,
    };
    const preload_value = object.get("preload") orelse return &.{};
    if (preload_value != .array) return error.InvalidConfig;

    const out = try alloc.alloc(Config.InferenceConfig.WarmModelConfig, preload_value.array.items.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*model| model.deinit(alloc);
        alloc.free(out);
    }

    for (preload_value.array.items, 0..) |item, i| {
        const model_object = switch (item) {
            .object => |entry| entry,
            else => return error.InvalidConfig,
        };
        if (!objectContainsOnly(model_object, &.{ "kind", "name", "pin", "backend", "cuda_precision", "format", "quantization", "residency_mode", "memory_budget_mb" }))
            return error.InvalidConfig;
        // Include the partially parsed entry in error cleanup as soon as any
        // owned fields can be allocated (e.g. a missing name after kind).
        out[i] = .{ .kind = &.{}, .name = &.{} };
        filled = i + 1;
        out[i].kind = try requiredStringFieldDup(alloc, model_object, "kind");
        out[i].name = try requiredStringFieldDup(alloc, model_object, "name");
        out[i].pin = try optionalBoolField(model_object, "pin") orelse true;
        out[i].backend = try optionalStringFieldDup(alloc, model_object, "backend");
        out[i].cuda_precision = try optionalEnumField(Config.InferenceConfig.WarmModelConfig.CudaPrecision, model_object, "cuda_precision");
        out[i].format = try optionalStringFieldDup(alloc, model_object, "format");
        out[i].quantization = try optionalStringFieldDup(alloc, model_object, "quantization");
        out[i].residency_mode = try optionalEnumField(
            Config.InferenceConfig.WarmModelConfig.ResidencyMode,
            model_object,
            "residency_mode",
        );
        out[i].memory_budget_mb = try optionalU32Field(model_object, "memory_budget_mb");
    }
    return out;
}

fn contentSecurityFromOpenApi(
    alloc: std.mem.Allocator,
    value: scraping_openapi.ContentSecurityConfig,
) !Config.ContentSecurityConfig {
    var out = Config.ContentSecurityConfig{};
    errdefer out.deinit(alloc);
    out.allowed_hosts = if (value.allowed_hosts) |hosts| try dupOwnedStringSlice(alloc, hosts) else null;
    out.block_private_ips = value.block_private_ips;
    out.nat64_prefixes = if (value.nat64_prefixes) |prefixes| try dupOwnedStringSlice(alloc, prefixes) else null;
    out.max_download_size_bytes = if (value.max_download_size_bytes) |bytes|
        std.math.cast(u64, bytes) orelse return error.InvalidConfig
    else
        null;
    out.download_timeout_seconds = if (value.download_timeout_seconds) |seconds|
        std.math.cast(u32, seconds) orelse return error.InvalidConfig
    else
        null;
    out.max_image_dimension = if (value.max_image_dimension) |dimension|
        std.math.cast(u32, dimension) orelse return error.InvalidConfig
    else
        null;
    out.allowed_paths = if (value.allowed_paths) |paths| try dupOwnedStringSlice(alloc, paths) else null;
    out.source_media_base_urls = if (value.source_media_base_urls) |urls| try dupOwnedStringSlice(alloc, urls) else null;
    out.user_agent = if (value.user_agent) |user_agent| try alloc.dupe(u8, user_agent) else null;
    scraping.validateNat64Prefixes(out) catch return error.InvalidConfig;
    return out;
}

fn corsFromOpenApi(
    alloc: std.mem.Allocator,
    value: middleware_openapi.CORSConfig,
) !Config.CorsConfig {
    return .{
        .enabled = value.enabled,
        .allowed_origins = if (value.allowed_origins) |values| try dupOwnedStringSlice(alloc, values) else null,
        .allowed_methods = if (value.allowed_methods) |values| try dupOwnedStringSlice(alloc, values) else null,
        .allowed_headers = if (value.allowed_headers) |values| try dupOwnedStringSlice(alloc, values) else null,
        .exposed_headers = if (value.exposed_headers) |values| try dupOwnedStringSlice(alloc, values) else null,
        .allow_credentials = value.allow_credentials,
        .max_age = if (value.max_age) |max_age|
            std.math.cast(u32, max_age) orelse return error.InvalidConfig
        else
            null,
    };
}

fn dupOwnedStringSlice(alloc: std.mem.Allocator, values: []const []const u8) ![]const []u8 {
    const out = try alloc.alloc([]u8, values.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |value| alloc.free(value);
        alloc.free(out);
    }
    for (values, 0..) |value, i| {
        out[i] = try alloc.dupe(u8, value);
        filled = i + 1;
    }
    return out;
}

fn freeOwnedStringSlice(alloc: std.mem.Allocator, values: []const []u8) void {
    if (values.len == 0) return;
    for (values) |value| alloc.free(value);
    alloc.free(values);
}

fn resolveOptionalConnectionSecret(
    alloc: std.mem.Allocator,
    secret_store: ?*secrets.FileStore,
    raw: ?[]const u8,
) !?[]u8 {
    const value = raw orelse return null;
    return try secrets.resolveReferenceOwned(alloc, secret_store, value);
}

const SecretResolutionContext = enum {
    config_root,
    connections,
    connection,
    external_io,
    inference_connection,
    inference_root,
    normal,
};

fn resolveSecretReferencesInValue(
    alloc: std.mem.Allocator,
    value: *std.json.Value,
    secret_store: ?*secrets.FileStore,
    replacement_strings: *std.ArrayList([]u8),
    context: SecretResolutionContext,
) !void {
    switch (value.*) {
        .string => |raw| {
            if (secrets.parseSecretReference(raw) == null) return;
            const resolved = try secrets.resolveReferenceOwned(alloc, secret_store, raw);
            errdefer alloc.free(resolved);
            try replacement_strings.append(alloc, resolved);
            value.* = .{ .string = resolved };
        },
        .array => |*arr| {
            for (arr.items) |*item| try resolveSecretReferencesInValue(alloc, item, secret_store, replacement_strings, .normal);
        },
        .object => |*obj| {
            var it = obj.iterator();
            while (it.next()) |entry| {
                // These subtrees are parsed from raw configuration and resolve
                // operational credentials at use time, after native startup.
                if (context == .config_root) {
                    const key = entry.key_ptr.*;
                    if (std.mem.eql(u8, key, "secrets") or std.mem.eql(u8, key, "generators") or
                        std.mem.eql(u8, key, "embedders") or std.mem.eql(u8, key, "rerankers") or std.mem.eql(u8, key, "deciders") or
                        std.mem.eql(u8, key, "remote_content")) continue;
                }
                // External-I/O credentials are operational secrets: retain
                // references in the immutable node config and resolve them at
                // each backup, restore, or probe. This makes rotation effective
                // without weakening bucket/prefix authorization. Other config
                // secrets keep their established startup-resolution behavior.
                const child_context: SecretResolutionContext = switch (context) {
                    .config_root => if (std.mem.eql(u8, entry.key_ptr.*, "connections")) .connections else if (std.mem.eql(u8, entry.key_ptr.*, "inference")) .inference_root else .normal,
                    .connections => .connection,
                    .connection => if (std.mem.eql(u8, entry.key_ptr.*, "external_io")) .external_io else if (std.mem.eql(u8, entry.key_ptr.*, "inference") or std.mem.eql(u8, entry.key_ptr.*, "web_search")) .inference_connection else .normal,
                    .inference_connection => if (std.mem.eql(u8, entry.key_ptr.*, "api_key") or std.mem.eql(u8, entry.key_ptr.*, "headers") or std.mem.eql(u8, entry.key_ptr.*, "attribution")) continue else .normal,
                    .inference_root => if (std.mem.eql(u8, entry.key_ptr.*, "api_key") or std.mem.eql(u8, entry.key_ptr.*, "s3_credentials")) continue else .normal,
                    .external_io => if (std.mem.eql(u8, entry.key_ptr.*, "credentials")) continue else .normal,
                    .normal => .normal,
                };
                try resolveSecretReferencesInValue(alloc, entry.value_ptr, secret_store, replacement_strings, child_context);
            }
        },
        else => {},
    }
}

test "common config model replacements use the effective decider and reranker models" {
    const a = std.testing.allocator;
    var cfg = try Config.parseFromSlice(a,
        \\{"deciders":{"labels":{"provider":"jev","model":""}},
        \\ "rerankers":{"search":{"provider":"cohere","field":"body"}},
        \\ "model_replacements":{"deciders/labels":{"model":"jev-v2"},
        \\                       "rerankers/search":{"model":"rank-v4","provider":"cohere"}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqualStrings("jev-v2", (try cfg.registry.getDeciderConfig("labels")).modelName());
    try std.testing.expectEqualStrings("rank-v4", (try cfg.registry.getRerankerConfig("search")).model);
}

test "common config model replacements write only the provider speech selector" {
    const a = std.testing.allocator;
    var cfg = try Config.parseFromSlice(a,
        \\{"text_to_speech":{"basic":{"provider":"openai"},
        \\                   "narration":{"provider":"elevenlabs","voice_id":"speaker","model_id":"eleven_multilingual_v2"}},
        \\ "model_replacements":{"text_to_speech/basic":{"model":"tts-1-hd"},
        \\                       "text_to_speech/narration":{"model":"eleven_turbo_v2_5"}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqualStrings("tts-1-hd", (try cfg.text_to_speech.getConfig("basic")).model.?);
    const voice = try cfg.text_to_speech.getConfig("narration");
    try std.testing.expect(voice.model == null);
    try std.testing.expectEqualStrings("eleven_turbo_v2_5", voice.model_id.?);
    try std.testing.expectEqualStrings("speaker", voice.voice_id.?);
}

test "common config model replacements reject ignored and incompatible speech selectors" {
    const a = std.testing.allocator;
    inline for (.{
        "{\"provider\":\"vertex\",\"model\":\"ignored\"}",
        "{\"provider\":\"cloudflare\",\"account_id\":\"worker\",\"model\":\"@cf/myshell-ai/melotts\"}",
        "{\"provider\":\"elevenlabs\",\"model\":\"ambiguous\",\"model_id\":\"first\"}",
    }) |speech| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, "{\"text_to_speech\":{\"speech\":" ++ speech ++ "},\"model_replacements\":{\"text_to_speech/speech\":{\"model\":\"@cf/cloudflare/clef\"}}}"));
    }
}

test "common config model replacements verify the runtime binding default connection" {
    const a = std.testing.allocator;
    const base =
        \\{"predictors":{"risk":{"model":"old"}},"model_replacements":{"predictors/risk":{"model":"new","connection":
    ;
    var cfg = try Config.parseFromSlice(a, base ++ "\"local-inference\"}}}");
    defer cfg.deinit();
    try std.testing.expectEqualStrings("new", cfg.registry.predictor_configs.get("risk").?.model);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, base ++ "\"other\"}}}"));
}

test "common config model replacements reject unsupported speech models" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a,
        \\{"transcribers":{"speech":{"provider":"cloudflare","account_id":"worker","model":"@cf/openai/whisper-large-v3-turbo"}},
        \\ "model_replacements":{"transcribers/speech":{"model":"@cf/cloudflare/clef"}}}
    ));
}

test "common config model replacements can override implicit provider defaults" {
    const a = std.testing.allocator;
    var cfg = try Config.parseFromSlice(a,
        \\{"readers":{"image":{"provider":"openai"}},
        \\ "transcribers":{"speech":{"provider":"openai","model":null}},
        \\ "model_replacements":{"readers/image":{"model":"image-next","provider":"openai"},
        \\                       "transcribers/speech":{"model":"speech-next"}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqualStrings("image-next", (try cfg.readers.getConfig("image")).model.?);
    try std.testing.expectEqualStrings("speech-next", (try cfg.transcribers.getConfig("speech")).model.?);
}

test "common config model replacements honor the typed decider default provider" {
    const a = std.testing.allocator;
    const base =
        \\{"deciders":{"labels":{"model":"old"}},"model_replacements":{"deciders/labels":{"model":"new","provider":
    ;
    var cfg = try Config.parseFromSlice(a, base ++ "\"antfly\"}}}");
    defer cfg.deinit();
    const labels = try cfg.registry.getDeciderConfig("labels");
    try std.testing.expect(labels.provider == .antfly);
    try std.testing.expectEqualStrings("new", labels.model);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, base ++ "\"openai\"}}}"));
}

test "common config model replacements keep qualified model names inside one connection" {
    const a = std.testing.allocator;
    const base =
        \\{"generators":{"advisor":{"provider":"antfly","model":"connections/models/models/old"}},
        \\"model_replacements":{"generators/advisor":{"model":
    ;
    const valid = "connections/models/models/vendor/model.v1:latest";
    const asserted = base ++ "\"" ++ valid ++ "\",\"connection\":";
    var matched = try Config.parseFromSlice(a, asserted ++ "\"models\"}}}");
    defer matched.deinit();
    try std.testing.expectEqualStrings(valid, (try matched.registry.getGeneratorConfig("advisor")).model);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, asserted ++ "\"other\"}}}"));
    var cfg = try Config.parseFromSlice(a, base ++ "\"" ++ valid ++ "\"}}}");
    defer cfg.deinit();
    try std.testing.expectEqualStrings(valid, (try cfg.registry.getGeneratorConfig("advisor")).model);
    inline for (.{ "other", "connections/other/models/new", "connections/models/models/", "connections/models/models/./new" }) |invalid| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, base ++ "\"" ++ invalid ++ "\"}}}"));
    }
    const models = @import("model_replacement.zig");
    try std.testing.expect(!models.sameConnection("connections/a/b/models/old", "connections/a/b/models/new"));
    try std.testing.expect(!models.sameConnection("connections//models/old", "connections//models/new"));
    try std.testing.expect(!models.sameConnection("connections/site/models/", "connections/site/models/new"));
}

test "common config model replacements resolve named inference without changing the embedding space" {
    const models = @import("model_replacement.zig");
    try std.testing.expect(!models.sameConnection("original", "connections/other/models/next"));
    try std.testing.expect(!models.sameConnection("connections/private/models/old", "connections/other/models/next"));
    try std.testing.expect(models.sameConnection("connections/private/models/old", "connections/private/models/next"));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"deciders":{"labels":{"decision_method":"embedding_similarity","model":"old"}},"model_replacements":{"deciders/labels":{"model":"new"}}}
    ));
    const alloc = std.testing.allocator;
    const base =
        \\{"generators":{"advisor":{"provider":"antfly","model":"old"}},
        \\"rerankers":{"search":{"provider":"antfly","model":"old","field":"body"}},
        \\"embedders":{"vectors":{"provider":"antfly","model":"fixed"}},
        \\"model_replacements":
    ;
    const replacements =
        \\{"generators/advisor":{"model":"new","provider":"antfly"},
        \\"rerankers/search":{"model":"other","reprocess":{"selection":"none"}}}}
    ;
    var cfg = try Config.parseFromSlice(alloc, base ++ replacements);
    defer cfg.deinit();
    try std.testing.expectEqualStrings("other", (try cfg.registry.getRerankerConfig("search")).model);
    try std.testing.expectEqualStrings("new", (try cfg.registry.getGeneratorConfig("advisor")).model);
    inline for (.{ "embedders/vectors", "rerankers/unknown" }) |name| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, base ++ "{\"" ++ name ++ "\":{\"model\":\"other\"}}}"));
    }
    inline for (.{ "\"provider\":\"other\"", "\"api_url\":\"http://wrong\"", "\"reprocess\":{\"selection\":\"all\"}" }) |bad| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, base ++ "{\"rerankers/search\":{\"model\":\"other\"," ++ bad ++ "}}}"));
    }
}

test "common config parses provider maps" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "enable_auth": true,
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4,
        \\  "shard_cooldown_millis": 90000,
        \\  "min_shard_merge_age_millis": 180000,
        \\  "generators": {
        \\    "primary": { "provider": "antfly", "model": "m1" }
        \\  },
        \\  "embedders": {
        \\    "embedder": { "provider": "antfly" }
        \\  },
        \\  "rerankers": {
        \\    "reranker": { "provider": "antfly", "model": "local-reranker", "field": "body" }
        \\  },
        \\  "chunkers": {
        \\    "fixed": { "provider": "antfly" }
        \\  },
        \\  "transcribers": {
        \\    "whisper-local": { "provider": "antfly", "api_url": "http://127.0.0.1:8080", "model": "openai/whisper-base" }
        \\  },
        \\  "text_to_speech": {
        \\    "nova": { "provider": "openai", "model": "tts-1", "voice": "nova" }
        \\  },
        \\  "chains": {
        \\    "default": [{ "generator": "primary" }]
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 1), cfg.metadata.orchestration_urls.len);
    try std.testing.expectEqual(@as(u64, 1), cfg.metadata.orchestration_urls[0].node_id);
    try std.testing.expectEqualStrings("http://127.0.0.1:7001", cfg.metadata.orchestration_urls[0].url);
    try std.testing.expect(cfg.auth_enabled);
    try std.testing.expectEqualStrings("antflydb", cfg.storage.local_base_dir.?);
    try std.testing.expectEqualStrings("primary", cfg.registry.defaultGeneratorName().?);
    try std.testing.expectEqualStrings("embedder", cfg.registry.defaultEmbedderName().?);
    try std.testing.expectEqualStrings("reranker", cfg.registry.defaultRerankerName().?);
    try std.testing.expectEqualStrings("fixed", cfg.registry.defaultChunkerName().?);
    try std.testing.expectEqualStrings("default", cfg.registry.defaultChainName().?);
    try std.testing.expectEqualStrings("whisper-local", cfg.transcribers.defaultProviderName().?);
    try std.testing.expectEqualStrings("nova", cfg.text_to_speech.defaultProviderName().?);
    try std.testing.expectEqual(transcribing.Provider.antfly, (try cfg.transcribers.getConfig(null)).provider);
    try std.testing.expectEqual(synthesizing.Provider.openai, (try cfg.text_to_speech.getConfig(null)).provider);
    try std.testing.expectEqual(@as(u32, 1), cfg.shard_allocation.default_shards_per_table);
    try std.testing.expectEqual(@as(u64, 1024), cfg.shard_allocation.max_shard_size_bytes);
    try std.testing.expectEqual(@as(u32, 4), cfg.shard_allocation.max_shards_per_table);
    try std.testing.expectEqual(@as(u64, 90000), cfg.shard_allocation.shard_cooldown_millis);
    try std.testing.expectEqual(@as(u64, 180000), cfg.shard_allocation.min_shard_merge_age_millis);
}

test "common config extracts antfly settings" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": {
        \\      "base_dir": "antflydb"
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4,
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8083",
        \\    "models_dir": "/tmp/models",
        \\    "ml_dir": "/tmp/ml",
        \\    "kernel_jit": {
        \\      "mode": "shadow",
        \\      "cache_dir": "/tmp/antfly-jit",
        \\      "max_cache_bytes_mb": 256,
        \\      "preload_budget_ms": 120000
        \\    },
        \\    "prompt_cache": {
        \\      "enabled": true,
        \\      "mode": "simple",
        \\      "max_bytes_mb": 256,
        \\      "min_tokens": 48,
        \\      "ttl_ms": 120000
        \\    },
        \\    "keep_alive": "1m30s",
        \\    "max_loaded_models": 4,
        \\    "preload": [
        \\      {
        \\        "kind": "generator",
        \\        "name": "antflydb/gemma-e2b",
        \\        "backend": "metal",
        \\        "format": "gguf",
        \\        "quantization": "q4_k"
        \\      }
        \\    ],
        \\    "content_security": {
        \\      "allowed_hosts": [
        \\        "models.example.com"
        \\      ],
        \\      "block_private_ips": true
        \\    },
        \\    "s3_credentials": {
        \\      "endpoint": "s3.amazonaws.com",
        \\      "access_key_id": "antfly-key",
        \\      "secret_access_key": "antfly-secret"
        \\    }
        \\  },
        \\  "resources": {
        \\    "query": {
        \\      "admission": {
        \\        "max_concurrent_requests": 11
        \\      }
        \\    },
        \\    "write": {
        \\      "admission": {
        \\        "max_concurrent_requests": 5
        \\      }
        \\    },
        \\    "inference": {
        \\      "admission": {
        \\        "max_concurrent_requests": 7
        \\      }
        \\    }
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 1), cfg.metadata.orchestration_urls.len);
    try std.testing.expectEqual(@as(u64, 1), cfg.metadata.orchestration_urls[0].node_id);
    try std.testing.expectEqualStrings("http://127.0.0.1:7001", cfg.metadata.orchestration_urls[0].url);
    try std.testing.expectEqualStrings("antflydb", cfg.storage.local_base_dir.?);
    try std.testing.expectEqualStrings("http://127.0.0.1:8083", cfg.inference.api_url.?);
    try std.testing.expectEqualStrings("/tmp/models", cfg.inference.models_dir.?);
    try std.testing.expectEqualStrings("/tmp/ml", cfg.inference.ml_dir.?);
    try std.testing.expectEqual(@as(u32, 11), cfg.resources.query.admission.max_concurrent_requests);
    try std.testing.expectEqual(@as(u32, 5), cfg.resources.write.admission.max_concurrent_requests);
    try std.testing.expectEqual(@as(u32, 7), cfg.resources.inference.admission.max_concurrent_requests);
    try std.testing.expectEqual(Config.InferenceConfig.KernelJitConfig.Mode.shadow, cfg.inference.kernel_jit.mode);
    try std.testing.expectEqualStrings("/tmp/antfly-jit", cfg.inference.kernel_jit.cache_dir.?);
    try std.testing.expectEqual(@as(usize, 256), cfg.inference.kernel_jit.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 120_000), cfg.inference.kernel_jit.preload_budget_ms);
    try std.testing.expect(cfg.inference.prompt_cache.enabled);
    try std.testing.expectEqual(Config.InferenceConfig.PromptCacheConfig.Mode.simple, cfg.inference.prompt_cache.mode);
    try std.testing.expectEqual(@as(usize, 256), cfg.inference.prompt_cache.max_bytes_mb);
    try std.testing.expectEqual(@as(usize, 48), cfg.inference.prompt_cache.min_tokens);
    try std.testing.expectEqual(@as(u64, 120_000), cfg.inference.prompt_cache.ttl_ms);
    try std.testing.expectEqualStrings("1m30s", cfg.inference.keep_alive.?);
    try std.testing.expectEqual(@as(?i64, 4), cfg.inference.max_loaded_models);
    try std.testing.expectEqual(@as(usize, 1), cfg.inference.preload.len);
    try std.testing.expectEqualStrings("generator", cfg.inference.preload[0].kind);
    try std.testing.expectEqualStrings("antflydb/gemma-e2b", cfg.inference.preload[0].name);
    try std.testing.expectEqualStrings("metal", cfg.inference.preload[0].backend.?);
    try std.testing.expectEqualStrings("gguf", cfg.inference.preload[0].format.?);
    try std.testing.expectEqualStrings("q4_k", cfg.inference.preload[0].quantization.?);
    try std.testing.expectEqualStrings("models.example.com", cfg.inference.content_security.?.allowed_hosts.?[0]);
    try std.testing.expectEqual(@as(?bool, true), cfg.inference.content_security.?.block_private_ips);
    try std.testing.expectEqualStrings("s3.amazonaws.com", cfg.inference.s3_credentials.?.endpoint.?);
    try std.testing.expectEqualStrings("antfly-key", cfg.inference.s3_credentials.?.access_key_id.?);
    try std.testing.expectEqualStrings("antfly-secret", cfg.inference.s3_credentials.?.secret_access_key.?);
}

test "common config preserves disabled foreground admission" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{"resources":{"query":{"admission":{"max_concurrent_requests":0}},"write":{"admission":{"max_concurrent_requests":0}},"inference":{"admission":{"max_concurrent_requests":0}}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u32, 0), cfg.resources.query.admission.max_concurrent_requests);
    try std.testing.expectEqual(@as(u32, 0), cfg.resources.write.admission.max_concurrent_requests);
    try std.testing.expectEqual(@as(u32, 0), cfg.resources.inference.admission.max_concurrent_requests);
}

test "common config rejects unknown admission settings" {
    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(std.testing.allocator,
            \\{"resources":{"query":{"admission":{"max_concurent_requests":1}}}}
        ),
    );
    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(std.testing.allocator,
            \\{"resources":{"writes":{"admission":{"max_concurrent_requests":1}}}}
        ),
    );
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"inference":{"admission":{"max_concurrent_requests":1}}}
    ));
}

test "common config parses inference preload" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "preload": [
        \\      { "kind": "generator", "name": "antflydb/gemma-e2b", "format": "gguf", "quantization": "q8", "residency_mode": "streamed", "memory_budget_mb": 4096 },
        \\      { "kind": "reranker", "name": "BAAI/bge-reranker", "backend": "native", "format": "onnx" }
        \\    ]
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 2), cfg.inference.preload.len);
    try std.testing.expectEqualStrings("generator", cfg.inference.preload[0].kind);
    try std.testing.expectEqualStrings("antflydb/gemma-e2b", cfg.inference.preload[0].name);
    try std.testing.expectEqualStrings("gguf", cfg.inference.preload[0].format.?);
    try std.testing.expectEqualStrings("q8", cfg.inference.preload[0].quantization.?);
    try std.testing.expectEqual(
        Config.InferenceConfig.WarmModelConfig.ResidencyMode.streamed,
        cfg.inference.preload[0].residency_mode.?,
    );
    try std.testing.expectEqual(@as(?u32, 4096), cfg.inference.preload[0].memory_budget_mb);
    try std.testing.expectEqualStrings("reranker", cfg.inference.preload[1].kind);
    try std.testing.expectEqualStrings("BAAI/bge-reranker", cfg.inference.preload[1].name);
    try std.testing.expectEqualStrings("native", cfg.inference.preload[1].backend.?);
    try std.testing.expectEqualStrings("onnx", cfg.inference.preload[1].format.?);
}

test "common config rejects model-specific and unknown preload tuning fields" {
    const fields = .{
        .{ "load_strategy", "\"pipeline\"" },
        .{ "load_workers", "6" },
        .{ "load_staging_mb", "384" },
        .{ "prepared_pack", "\"required\"" },
        .{ "drop_host_cache_after_load", "true" },
        .{ "startup_strategy", "\"prefetch\"" },
        .{ "prepared_pak", "\"required\"" },
    };
    inline for (fields) |field| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(
            std.testing.allocator,
            "{\"inference\":{\"preload\":[{\"kind\":\"generator\",\"name\":\"gemma-a4b\",\"" ++ field[0] ++ "\":" ++ field[1] ++ "}]}}",
        ));
    }
}

test "common config rejects invalid prompt cache policy" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "prompt_cache": { "mode": "linear" }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "prompt_cache": { "max_bytes_mb": -1 }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "prompt_cache": { "min_tokens": -1 }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "prompt_cache": { "ttl_ms": -1 }
        \\  }
        \\}
    ));

    const bytes_overflow = try std.fmt.allocPrint(
        alloc,
        "{{\"inference\":{{\"api_url\":\"http://127.0.0.1:8090\",\"prompt_cache\":{{\"max_bytes_mb\":{d}}}}}}}",
        .{std.math.maxInt(usize) / (1024 * 1024) + 1},
    );
    defer alloc.free(bytes_overflow);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, bytes_overflow));
}

test "common config rejects invalid kernel JIT policy" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "kernel_jit": { "preload_budget_ms": 999 }
        \\  }
        \\}
    ));
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8090",
        \\    "kernel_jit": { "cache_dir": "" }
        \\  }
        \\}
    ));
}
test "common config defaults shard scalar fields" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(u32, default_config_shards_per_table), cfg.shard_allocation.default_shards_per_table);
    try std.testing.expectEqual(@as(u64, default_max_shard_size_bytes), cfg.shard_allocation.max_shard_size_bytes);
    try std.testing.expectEqual(@as(u32, default_max_shards_per_table), cfg.shard_allocation.max_shards_per_table);
}

test "common config treats go orchestration urls as metadata api discovery urls" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7101",
        \\      "2": "http://127.0.0.1:7102"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 2), cfg.metadata.orchestration_urls.len);
    try std.testing.expectEqual(@as(u64, 1), cfg.metadata.orchestration_urls[0].node_id);
    try std.testing.expectEqualStrings("http://127.0.0.1:7101", cfg.metadata.orchestration_urls[0].url);
    try std.testing.expectEqual(@as(u64, 2), cfg.metadata.orchestration_urls[1].node_id);
    try std.testing.expectEqualStrings("http://127.0.0.1:7102", cfg.metadata.orchestration_urls[1].url);
    try std.testing.expectEqual(@as(usize, 0), cfg.metadata.raft_urls.len);
}

test "common config preserves remote content logging and storage fields" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "log": {
        \\    "level": "debug",
        \\    "style": "json"
        \\  },
        \\  "health_port": 4200,
        \\  "deployment_mode": "standalone",
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "remote_content": {
        \\    "security": {
        \\      "allowed_hosts": ["example.com", "cdn.example.com"],
        \\      "block_private_ips": true,
        \\      "nat64_prefixes": ["2001:470:64::/96"],
        \\      "max_download_size_bytes": 104857600,
        \\      "download_timeout_seconds": 30,
        \\      "max_image_dimension": 2048
        \\    },
        \\    "default_s3": "primary",
        \\    "s3": {
        \\      "primary": {
        \\        "endpoint": "s3.amazonaws.com",
        \\        "access_key_id": "test-key",
        \\        "secret_access_key": "test-secret",
        \\        "buckets": ["docs-*"]
        \\      }
        \\    },
        \\    "http": {
        \\      "internal-api": {
        \\        "base_url": "https://docs.internal.com",
        \\        "headers": {
        \\          "Authorization": "Bearer abc"
        \\        }
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(DeploymentMode.standalone, cfg.deployment_mode);
    try std.testing.expect(cfg.health_enabled);
    try std.testing.expectEqual(@as(?u16, 4200), cfg.health_port);
    try std.testing.expectEqual(logging_openapi.Level.debug, cfg.log.?.level.?);
    try std.testing.expectEqual(logging_openapi.Style.json, cfg.log.?.style.?);
    try std.testing.expectEqualStrings("antflydb", cfg.storage.local_base_dir.?);

    const remote_content = cfg.remote_content.?;
    try std.testing.expectEqualStrings("primary", remote_content.default_s3.?);
    try std.testing.expectEqual(@as(?bool, true), remote_content.security.?.block_private_ips);
    try std.testing.expectEqual(@as(?u64, 104857600), remote_content.security.?.max_download_size_bytes);
    try std.testing.expectEqualStrings("example.com", remote_content.security.?.allowed_hosts.?[0]);
    try std.testing.expectEqualStrings("2001:470:64::/96", remote_content.security.?.nat64_prefixes.?[0]);

    const s3_credential = remote_content.getS3("primary").?;
    try std.testing.expectEqualStrings("s3.amazonaws.com", s3_credential.endpoint.?);
    try std.testing.expectEqualStrings("test-key", s3_credential.access_key_id.?);
    try std.testing.expectEqualStrings("test-secret", s3_credential.secret_access_key.?);
    try std.testing.expectEqualStrings("docs-*", s3_credential.buckets.?[0]);

    const http_credential = remote_content.getHttp("internal-api").?;
    try std.testing.expectEqualStrings("https://docs.internal.com", http_credential.base_url.?);
    try std.testing.expectEqualStrings("Bearer abc", http_credential.headers.get("Authorization").?);
}

test "common config rejects invalid NAT64 translation prefixes" {
    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(
            std.testing.allocator,
            "{\"remote_content\":{\"security\":{\"nat64_prefixes\":[\"2001:470::/72\"]}}}",
        ),
    );
}

test "common config parses public connections map" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "connections": {
        \\    "openai-prod": {
        \\      "display_name": "OpenAI prod",
        \\      "kind": "inference",
        \\      "capabilities": ["models.generate", "models.embed", "agents.use"],
        \\      "inference": {
        \\        "provider": "openai",
        \\        "url": "https://api.openai.com/v1",
        \\        "api_key": "sk-test",
        \\        "names": ["primary-generator", "primary-embedder"],
        \\        "configured_model_types": ["generator", "embedder"]
        \\      }
        \\    },
        \\    "docs-site": {
        \\      "kind": "external_io",
        \\      "capabilities": ["content.fetch", "indexing.use", "agents.use"],
        \\      "external_io": {
        \\        "protocol": "http",
        \\        "hosts": ["https://docs.example.com"],
        \\        "headers": {
        \\          "Authorization": "Bearer abc"
        \\        }
        \\      }
        \\    },
        \\    "agent-web": {
        \\      "kind": "web_search",
        \\      "provider": "exa",
        \\      "capabilities": ["web.search", "web.semantic_search", "web.fetch", "agents.use"],
        \\      "web_search": {
        \\        "max_results": 10,
        \\        "safe_search": true,
        \\        "include_content": true,
        \\        "include_highlights": true,
        \\        "api_key": "exa-test-key",
        \\        "include_domains": ["docs.example.com"]
        \\      }
        \\    },
        \\    "users-pg": {
        \\      "kind": "cdc",
        \\      "capabilities": ["cdc.read_stream"],
        \\      "cdc": {
        \\        "provider": "postgres",
        \\        "dsn": "postgres://example",
        \\        "table_name": "users",
        \\        "source_ordinal": 0,
        \\        "external_table": "public.users"
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 4), cfg.connections.count());

    const inference = cfg.connections.get("openai-prod").?;
    try std.testing.expectEqual(Config.ConnectionKind.inference, inference.kind);
    try std.testing.expectEqualStrings("OpenAI prod", inference.display_name.?);
    try std.testing.expectEqualStrings("models.generate", inference.capabilities[0]);
    try std.testing.expectEqualStrings("openai", inference.inference.?.provider);
    try std.testing.expectEqualStrings("primary-embedder", inference.inference.?.names[1]);
    try std.testing.expectEqualStrings("embedder", inference.inference.?.configured_model_types[1]);

    const external_io = cfg.connections.get("docs-site").?;
    try std.testing.expectEqual(Config.ConnectionKind.external_io, external_io.kind);
    try std.testing.expectEqual(Config.ExternalIoProtocol.http, external_io.external_io.?.protocol);
    try std.testing.expectEqualStrings("https://docs.example.com", external_io.external_io.?.hosts[0]);
    try std.testing.expectEqualStrings("Bearer abc", external_io.external_io.?.headers.get("Authorization").?);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "connections": {
        \\    "local-inference": {
        \\      "kind": "inference",
        \\      "capabilities": ["models.generate"],
        \\      "inference": { "provider": "antfly", "url": "https://platform.antfly.io" }
        \\    }
        \\  }
        \\}
    ));

    const web_search = cfg.connections.get("agent-web").?;
    try std.testing.expectEqual(Config.ConnectionKind.web_search, web_search.kind);
    try std.testing.expectEqualStrings("exa", web_search.provider.?);
    try std.testing.expectEqualStrings("web.semantic_search", web_search.capabilities[1]);
    try std.testing.expectEqual(@as(?u32, 10), web_search.web_search.?.max_results);
    try std.testing.expectEqual(true, web_search.web_search.?.safe_search.?);
    try std.testing.expectEqual(true, web_search.web_search.?.include_content.?);
    try std.testing.expectEqualStrings("exa-test-key", web_search.web_search.?.api_key.?);
    try std.testing.expectEqualStrings("docs.example.com", web_search.web_search.?.include_domains[0]);

    const cdc = cfg.connections.get("users-pg").?;
    try std.testing.expectEqual(Config.ConnectionKind.cdc, cdc.kind);
    try std.testing.expectEqualStrings("postgres", cdc.cdc.?.provider);
    try std.testing.expectEqualStrings("users", cdc.cdc.?.table_name.?);
    try std.testing.expectEqual(@as(?u32, 0), cdc.cdc.?.source_ordinal);
}

test "common config preserves tls and cors fields" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "tls": {
        \\    "cert": "/tmp/server.crt",
        \\    "key": "/tmp/server.key"
        \\  },
        \\  "cors": {
        \\    "enabled": true,
        \\    "allowed_origins": ["https://example.com", "https://app.example.com"],
        \\    "allowed_methods": ["GET", "POST", "PUT", "DELETE"],
        \\    "allowed_headers": ["Content-Type", "Authorization"],
        \\    "allow_credentials": true,
        \\    "max_age": 7200
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectError(error.ServerTlsUnsupported, Config.validateServerTlsConfig(cfg.server_tls_configured));
    try std.testing.expectEqual(@as(?bool, true), cfg.cors.?.enabled);
    try std.testing.expectEqualStrings("https://example.com", cfg.cors.?.allowed_origins.?[0]);
    try std.testing.expectEqualStrings("DELETE", cfg.cors.?.allowed_methods.?[3]);
    try std.testing.expectEqualStrings("Authorization", cfg.cors.?.allowed_headers.?[1]);
    try std.testing.expectEqual(@as(?bool, true), cfg.cors.?.allow_credentials);
    try std.testing.expectEqual(@as(?u32, 7200), cfg.cors.?.max_age);
}

test "common config preserves named audio provider maps and defaults" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4,
        \\  "transcribers": {
        \\    "whisper-local": {
        \\      "provider": "antfly",
        \\      "api_url": "http://127.0.0.1:8080",
        \\      "model": "openai/whisper-base"
        \\    },
        \\    "whisper-remote": {
        \\      "provider": "openai",
        \\      "model": "whisper-1"
        \\    }
        \\  },
        \\  "text_to_speech": {
        \\    "narrator": {
        \\      "provider": "openai",
        \\      "model": "tts-1",
        \\      "voice": "nova"
        \\    },
        \\    "premium": {
        \\      "provider": "elevenlabs",
        \\      "voice_id": "voice-123"
        \\    }
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    try std.testing.expectEqualStrings("whisper-local", cfg.transcribers.defaultProviderName().?);
    try std.testing.expectEqualStrings("narrator", cfg.text_to_speech.defaultProviderName().?);
    try std.testing.expectEqual(transcribing.Provider.antfly, (try cfg.transcribers.getConfig(null)).provider);
    try std.testing.expectEqualStrings("openai/whisper-base", (try cfg.transcribers.getConfig(null)).model.?);
    try std.testing.expectEqual(synthesizing.Provider.elevenlabs, (try cfg.text_to_speech.getConfig("premium")).provider);
    try std.testing.expectEqualStrings("voice-123", (try cfg.text_to_speech.getConfig("premium")).voice_id.?);
}

test "common config only preserves a separate tree for startup substitutions" {
    const a = std.testing.allocator;
    var input = try Config.ConfigInput.init(a,
        \\{"generators":{"example":{"api_key":"${secret:deferred}"}}}
    , null);
    defer input.deinit(a);
    try std.testing.expect(input.unresolved == null);
    try std.testing.expectError(error.InvalidConfig, Config.ConfigInput.init(a, "[]", null));
}

test "common config resolves secret references through the provided store" {
    const alloc = std.testing.allocator;
    const store_path = ".zig-cache/test-config-secrets.json";
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteFile(io_impl.io(), store_path) catch {};
    }
    var secret_store = try secrets.FileStore.init(alloc, store_path);
    defer secret_store.deinit();
    var stored = try secret_store.put(alloc, "inference.api_url", "http://127.0.0.1:8089");
    stored.deinit(alloc);

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4,
        \\  "inference": {
        \\    "api_url": "${secret:inference.api_url}"
        \\  }
        \\}
    ;
    var input = try Config.ConfigInput.init(alloc, raw, &secret_store);
    defer input.deinit(alloc);
    try std.testing.expectEqualStrings("${secret:inference.api_url}", input.unresolved.?.value.object.get("inference").?.object.get("api_url").?.string);
    try std.testing.expectEqualStrings("http://127.0.0.1:8089", input.parsed.value.object.get("inference").?.object.get("api_url").?.string);

    var cfg = try Config.parseFromSliceWithSecrets(alloc, raw, &secret_store);
    defer cfg.deinit();
    try std.testing.expectEqualStrings("http://127.0.0.1:8089", cfg.inference.api_url.?);
}

test "common config external io credentials retain references and observe secret rotation" {
    const alloc = std.testing.allocator;
    const store_path = ".zig-cache/test-connection-secret-rotation.json";
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteFile(io_impl.io(), store_path) catch {};
    }
    var secret_store = try secrets.FileStore.init(alloc, store_path);
    defer secret_store.deinit();
    var first_key = try secret_store.put(alloc, "archive.key", "KEY-ONE");
    defer first_key.deinit(alloc);
    var first_secret = try secret_store.put(alloc, "archive.secret", "SECRET-ONE");
    defer first_secret.deinit(alloc);

    const raw =
        \\{
        \\  "storage": { "engine": "local", "local": { "base_dir": "antflydb" } },
        \\  "connections": {
        \\    "archive": {
        \\      "kind": "external_io",
        \\      "capabilities": ["backup.write"],
        \\      "external_io": {
        \\        "protocol": "s3",
        \\        "buckets": ["archive-bucket"],
        \\        "credentials": {
        \\          "source": "static",
        \\          "access_key_id": "${secret:archive.key}",
        \\          "secret_access_key": "${secret:archive.secret}"
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ;
    var cfg = try Config.parseFromSliceWithSecrets(alloc, raw, &secret_store);
    defer cfg.deinit();
    const external = cfg.connections.get("archive").?.external_io.?;
    try std.testing.expectEqualStrings("${secret:archive.key}", external.credentials.access_key_id.?);
    try std.testing.expectEqualStrings("${secret:archive.secret}", external.credentials.secret_access_key.?);

    var resolved = try Config.resolveExternalIoCredentials(alloc, external, &secret_store);
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("KEY-ONE", resolved.aws.access_key_id.?);
    try std.testing.expectEqualStrings("SECRET-ONE", resolved.aws.secret_access_key.?);

    var rotated_key = try secret_store.put(alloc, "archive.key", "KEY-TWO");
    defer rotated_key.deinit(alloc);
    var rotated_secret = try secret_store.put(alloc, "archive.secret", "SECRET-TWO");
    defer rotated_secret.deinit(alloc);
    var rotated = try Config.resolveExternalIoCredentials(alloc, external, &secret_store);
    defer rotated.deinit(alloc);
    try std.testing.expectEqualStrings("KEY-TWO", rotated.aws.access_key_id.?);
    try std.testing.expectEqualStrings("SECRET-TWO", rotated.aws.secret_access_key.?);
}

test "common config inherits antfly content security from remote content" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "remote_content": {
        \\    "security": {
        \\      "block_private_ips": true,
        \\      "allowed_hosts": ["cdn.example.com"]
        \\    }
        \\  },
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8083"
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const effective = cfg.effectiveAntflyContentSecurity().?;
    try std.testing.expectEqual(@as(?bool, true), effective.block_private_ips);
    try std.testing.expectEqualStrings("cdn.example.com", effective.allowed_hosts.?[0]);
}

test "common config prefers antfly content security over inherited remote content security" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "remote_content": {
        \\    "security": {
        \\      "block_private_ips": true,
        \\      "allowed_hosts": ["cdn.example.com"]
        \\    }
        \\  },
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8083",
        \\    "content_security": {
        \\      "block_private_ips": false,
        \\      "allowed_hosts": ["models.example.com"]
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const effective = cfg.effectiveAntflyContentSecurity().?;
    try std.testing.expectEqual(@as(?bool, false), effective.block_private_ips);
    try std.testing.expectEqualStrings("models.example.com", effective.allowed_hosts.?[0]);
}

test "common config treats empty antfly content security as inheritable" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "remote_content": {
        \\    "security": {
        \\      "block_private_ips": true,
        \\      "allowed_hosts": ["cdn.example.com"]
        \\    }
        \\  },
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8083",
        \\    "content_security": {}
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const effective = cfg.effectiveAntflyContentSecurity().?;
    try std.testing.expectEqual(@as(?bool, true), effective.block_private_ips);
    try std.testing.expectEqualStrings("cdn.example.com", effective.allowed_hosts.?[0]);
}

test "common config preserves live secret references inside remote content credentials" {
    const alloc = std.testing.allocator;
    const store_path = ".zig-cache/test-remote-content-secrets.json";
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteFile(io_impl.io(), store_path) catch {};
    }
    var secret_store = try secrets.FileStore.init(alloc, store_path);
    defer secret_store.deinit();
    var stored_access = try secret_store.put(alloc, "aws.key", "AKIA-TEST");
    defer stored_access.deinit(alloc);
    var stored_secret = try secret_store.put(alloc, "aws.secret", "SECRET-TEST");
    defer stored_secret.deinit(alloc);
    var stored_header = try secret_store.put(alloc, "remote.token", "Bearer super-secret");
    defer stored_header.deinit(alloc);

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb" }
        \\  },
        \\  "remote_content": {
        \\    "default_s3": "primary",
        \\    "s3": {
        \\      "primary": {
        \\        "endpoint": "s3.amazonaws.com",
        \\        "access_key_id": "${secret:aws.key}",
        \\        "secret_access_key": "${secret:aws.secret}"
        \\      }
        \\    },
        \\    "http": {
        \\      "internal-api": {
        \\        "base_url": "https://docs.internal.com",
        \\        "headers": {
        \\          "Authorization": "${secret:remote.token}"
        \\        }
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;

    var cfg = try Config.parseFromSliceWithSecrets(alloc, raw, &secret_store);
    defer cfg.deinit();

    const remote_content = cfg.remote_content.?;
    const s3_credential = remote_content.getS3("primary").?;
    try std.testing.expectEqualStrings("${secret:aws.key}", s3_credential.access_key_id.?);
    try std.testing.expectEqualStrings("${secret:aws.secret}", s3_credential.secret_access_key.?);

    const http_credential = remote_content.getHttp("internal-api").?;
    try std.testing.expectEqualStrings("${secret:remote.token}", http_credential.headers.get("Authorization").?);
}

test "common config resolves local role base dir from config" {
    const alloc = std.testing.allocator;
    var cfg = Config{
        .registry = provider_registry.Registry.init(alloc),
        .transcribers = transcribing.Registry.init(alloc),
        .readers = readers.Registry.init(alloc),
        .text_to_speech = synthesizing.Registry.init(alloc),
        .storage = .{
            .local_base_dir = try alloc.dupe(u8, "/tmp/antflydb"),
        },
    };
    defer cfg.deinit();

    const base = try resolveLocalRoleBaseDir(alloc, &cfg, "standalone");
    defer alloc.free(base);
    try std.testing.expectEqualStrings("/tmp/antflydb/standalone", base);
}

test "common config resolves stable local role base dir by default" {
    const alloc = std.testing.allocator;
    const default_base = try defaultLocalBaseDir(alloc);
    defer alloc.free(default_base);
    const expected = try std.fs.path.join(alloc, &.{ default_base, "standalone" });
    defer alloc.free(expected);

    const base = try resolveLocalRoleBaseDir(alloc, null, "standalone");
    defer alloc.free(base);
    try std.testing.expectEqualStrings(expected, base);
}

test "common config parses minimal config with admission defaults" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc, "{}");
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 0), cfg.metadata.orchestration_urls.len);
    try std.testing.expectEqual(@as(usize, 0), cfg.metadata.raft_urls.len);
    try std.testing.expect(cfg.storage.local_base_dir == null);
    try std.testing.expect(cfg.health_enabled);
    try std.testing.expectEqual(@as(?u16, default_health_port), cfg.health_port);
    try std.testing.expectEqual(default_query_max_concurrent_requests, cfg.resources.query.admission.max_concurrent_requests);
    try std.testing.expectEqual(default_write_max_concurrent_requests, cfg.resources.write.admission.max_concurrent_requests);
    try std.testing.expectEqual(default_inference_max_concurrent_requests, cfg.resources.inference.admission.max_concurrent_requests);
    try std.testing.expectEqual(graph_work_budget.default_max_explored_nodes, cfg.resources.query.request_limits.graph.max_explored_nodes);
    try std.testing.expectEqual(graph_work_budget.default_max_explored_edges, cfg.resources.query.request_limits.graph.max_explored_edges);
    try std.testing.expectEqual(graph_work_budget.default_max_retained_state_bytes, cfg.resources.query.request_limits.graph.max_retained_state_bytes);
    try std.testing.expectEqual(graph_work_budget.default_max_distinct_identities, cfg.resources.query.request_limits.graph.max_distinct_identities);
    try std.testing.expectEqual(default_mcp_max_tool_result_bytes, cfg.mcp.max_tool_result_bytes);
    try std.testing.expectEqual(default_backup_operation_timeout_ms, cfg.backup.operation_timeout_ms);
    try std.testing.expectEqual(@as(u32, default_config_shards_per_table), cfg.shard_allocation.default_shards_per_table);
    try std.testing.expectEqual(@as(u64, default_max_shard_size_bytes), cfg.shard_allocation.max_shard_size_bytes);
    try std.testing.expectEqual(@as(u32, default_max_shards_per_table), cfg.shard_allocation.max_shards_per_table);
    try std.testing.expect(cfg.shard_allocation.disable_shard_alloc);
    try std.testing.expectEqual(Config.InferenceConfig.KernelJitConfig.Mode.off, cfg.inference.kernel_jit.mode);
    try std.testing.expect(cfg.inference.kernel_jit.cache_dir == null);
    try std.testing.expectEqual(@as(usize, 1024), cfg.inference.kernel_jit.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 300_000), cfg.inference.kernel_jit.preload_budget_ms);
    try std.testing.expect(!cfg.inference.prompt_cache.enabled);
    try std.testing.expectEqual(Config.InferenceConfig.PromptCacheConfig.Mode.block_hash, cfg.inference.prompt_cache.mode);
    try std.testing.expectEqual(@as(usize, 512), cfg.inference.prompt_cache.max_bytes_mb);
    try std.testing.expectEqual(@as(usize, 64), cfg.inference.prompt_cache.min_tokens);
    try std.testing.expectEqual(@as(u64, 300_000), cfg.inference.prompt_cache.ttl_ms);
}

test "common config validates backup operation timeout" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(
        alloc,
        "{\"backup\":{\"operation_timeout_seconds\":7200}}",
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u64, 7_200_000), cfg.backup.operation_timeout_ms);

    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(alloc, "{\"backup\":{\"operation_timeout_seconds\":0}}"),
    );
    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(alloc, "{\"backup\":{\"operation_timeout_seconds\":86401}}"),
    );
    try std.testing.expectError(
        error.InvalidConfig,
        Config.parseFromSlice(alloc, "{\"backup\":{\"operation_timeout_seconds\":3600,\"unknown\":true}}"),
    );
}

test "common config parses operator-owned graph execution ceilings" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{"resources":{"query":{"request_limits":{"graph":{"max_explored_nodes":4096,"max_explored_edges":8192,"max_explored_edge_bytes":1048576,"max_scanned_anchors":2048,"max_intermediate_states":1024,"max_retained_state_bytes":2097152,"max_distinct_identities":512,"max_distinct_state_bytes":524288}}}}}
    );
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 4096), cfg.resources.query.request_limits.graph.max_explored_nodes);
    try std.testing.expectEqual(@as(usize, 8192), cfg.resources.query.request_limits.graph.max_explored_edges);
    try std.testing.expectEqual(@as(usize, 1_048_576), cfg.resources.query.request_limits.graph.max_explored_edge_bytes);
    try std.testing.expectEqual(@as(usize, 2048), cfg.resources.query.request_limits.graph.max_scanned_anchors);
    try std.testing.expectEqual(@as(usize, 1024), cfg.resources.query.request_limits.graph.max_intermediate_states);
    try std.testing.expectEqual(@as(usize, 2_097_152), cfg.resources.query.request_limits.graph.max_retained_state_bytes);
    try std.testing.expectEqual(@as(usize, 512), cfg.resources.query.request_limits.graph.max_distinct_identities);
    try std.testing.expectEqual(@as(usize, 524_288), cfg.resources.query.request_limits.graph.max_distinct_state_bytes);
}

test "common config parses MCP tool result compatibility budget" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{"mcp":{"max_tool_result_bytes":131072}}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u32, 128 * 1024), cfg.mcp.max_tool_result_bytes);

    var disabled = try Config.parseFromSlice(std.testing.allocator,
        \\{"mcp":{"max_tool_result_bytes":0}}
    );
    defer disabled.deinit();
    try std.testing.expectEqual(@as(u32, 0), disabled.mcp.max_tool_result_bytes);

    var minimum = try Config.parseFromSlice(std.testing.allocator,
        \\{"mcp":{"max_tool_result_bytes":512}}
    );
    defer minimum.deinit();
    try std.testing.expectEqual(minimum_mcp_max_tool_result_bytes, minimum.mcp.max_tool_result_bytes);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"mcp":{"max_tool_result_bytes":511}}
    ));

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator,
        \\{"mcp":{"unknown":1}}
    ));
}

test "common config parses opt-in radix prompt cache mode" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc, "{\"inference\":{\"api_url\":\"http://127.0.0.1:8090\",\"prompt_cache\":{\"enabled\":true,\"mode\":\"radix\"}}}");
    defer cfg.deinit();
    try std.testing.expect(cfg.inference.prompt_cache.enabled);
    try std.testing.expectEqual(Config.InferenceConfig.PromptCacheConfig.Mode.radix, cfg.inference.prompt_cache.mode);
}

test "common config can disable health server" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc, "{\"health_enabled\": false}");
    defer cfg.deinit();

    try std.testing.expect(!cfg.health_enabled);
    try std.testing.expectEqual(@as(?u16, default_health_port), cfg.health_port);
}

test "common config rejects unsupported built-in server TLS" {
    try Config.validateServerTlsConfig(false);
    try std.testing.expectError(error.ServerTlsUnsupported, Config.validateServerTlsConfig(true));
}

test "common config accepts partial metadata and storage objects" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc,
        \\{
        \\  "metadata": {},
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": {}
        \\  }
        \\}
    );
    defer cfg.deinit();

    try std.testing.expectEqual(@as(usize, 0), cfg.metadata.orchestration_urls.len);
    try std.testing.expect(cfg.storage.local_base_dir == null);
    try std.testing.expectEqual(@as(u32, default_config_shards_per_table), cfg.shard_allocation.default_shards_per_table);
}

test "common config rejects removed top-level storage backend fields" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": {},
        \\    "data": "local"
        \\  }
        \\}
    ));

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "storage": {
        \\    "engine": "local",
        \\    "local": { "base_dir": "antflydb", "data": "s3" }
        \\  }
        \\}
    ));

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{
        \\  "deployment_mode": "standalone",
        \\  "storage": {
        \\    "engine": "lite",
        \\    "lite": { "path": "./data.aflite", "unknown": true }
        \\  }
        \\}
    ));
}

test "common config parses the standby section" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc,
        \\{
        \\  "hot_standby": {
        \\    "admin": { "url": "http://127.0.0.1:8080", "token_env": "ANTFLY_STANDBY_ADMIN_TOKEN" },
        \\    "identity": { "cluster_id": 7, "timeline_id": 3, "epoch": 2 },
        \\    "primary": { "log": "/var/lib/antfly/ha/primary.wal", "slots": "/var/lib/antfly/ha/slots", "node_id": "primary-a" },
        \\    "sync": { "mode": "remote-apply", "selection": "all", "standbys": ["standby-a", "standby-b"], "failure": "block" },
        \\    "retention": { "max_lag_lsn": 4096 },
        \\    "fence_wal": "/var/lib/antfly/ha/fence.wal"
        \\  }
        \\}
    );
    defer cfg.deinit();
    const ha = cfg.ha.?;
    try std.testing.expectEqualStrings("http://127.0.0.1:8080", ha.admin_url.?);
    try std.testing.expectEqualStrings("ANTFLY_STANDBY_ADMIN_TOKEN", ha.admin_token_env.?);
    try std.testing.expectEqual(@as(u64, 7), ha.cluster_id.?);
    try std.testing.expect(ha.shard_id == null);
    try std.testing.expectEqual(@as(u64, 3), ha.timeline_id.?);
    try std.testing.expectEqual(@as(u64, 2), ha.epoch.?);
    try std.testing.expectEqualStrings("/var/lib/antfly/ha/primary.wal", ha.primary_log.?);
    try std.testing.expectEqualStrings("primary-a", ha.primary_node_id.?);
    try std.testing.expect(ha.wantsPrimary());
    try std.testing.expect(!ha.wantsStandby());
    try std.testing.expectEqualStrings("remote-apply", ha.sync_mode.?);
    try std.testing.expectEqual(@as(usize, 2), ha.sync_standbys.len);
    try std.testing.expectEqualStrings("standby-b", ha.sync_standbys[1]);
    try std.testing.expectEqual(@as(u64, 4096), ha.retention_max_lag_lsn.?);
    try std.testing.expectEqualStrings("/var/lib/antfly/ha/fence.wal", ha.fence_wal.?);
    try std.testing.expect(ha.former_primary_log == null);

    var empty = try Config.parseFromSlice(alloc, "{}");
    defer empty.deinit();
    try std.testing.expect(empty.ha == null);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{ "ha": { "identity": { "cluster_id": -1 } } }
    ));
}

test "common config accepts hot_standby and rejects the removed ha key" {
    const alloc = std.testing.allocator;

    // `hot_standby` parses exactly like the legacy `ha` section did.
    var via_hot_standby = try Config.parseFromSlice(alloc,
        \\{
        \\  "hot_standby": {
        \\    "admin": { "url": "http://127.0.0.1:8080", "token_env": "ANTFLY_STANDBY_ADMIN_TOKEN" },
        \\    "identity": { "cluster_id": 7, "timeline_id": 3, "epoch": 2 },
        \\    "primary": { "log": "/var/lib/antfly/ha/primary.wal", "slots": "/var/lib/antfly/ha/slots", "node_id": "primary-a" }
        \\  }
        \\}
    );
    defer via_hot_standby.deinit();
    const hs = via_hot_standby.ha.?;
    try std.testing.expectEqualStrings("http://127.0.0.1:8080", hs.admin_url.?);
    try std.testing.expectEqual(@as(u64, 7), hs.cluster_id.?);
    try std.testing.expectEqualStrings("primary-a", hs.primary_node_id.?);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, "{\"ha\":{}}"));
}

test "common config validates protected pgwire spool keyring paths" {
    const a = std.testing.allocator;
    const prefix =
        \\{"pgwire":{"replication_spool":{"directory":"/mnt/cdc","namespace":"4242424242424242424242424242424242424242424242424242424242424242","keyring_path":
    ;
    var config = try Config.parseFromSlice(a, prefix ++ "\"/run/keys/spool.json\"}}}");
    defer config.deinit();
    try std.testing.expectEqualStrings("/run/keys/spool.json", config.pgwire.?.replication_spool.?.keyring_path.?);
    inline for (.{ "null", "false", "\"\"", "\"local.json\"", "\"/a\\u0000b\"" }) |invalid| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, prefix ++ invalid ++ "}}}"));
    }
}

test "common config parses bounded pgwire listener policy" {
    var config = try Config.parseFromSlice(std.testing.allocator,
        \\{"pgwire":{"enabled":true,"bind_host":"127.0.0.1","bind_port":15432,"max_connections":8,"max_transactions":2,"max_transaction_waiters":0,"transaction_wait_timeout_ms":450,"max_session_bytes":2097152,"max_retained_bytes":262144,"idle_transaction_timeout_ms":750,"replication_publication":"changes","replication_spool":{"directory":"/mnt/cdc","namespace":"4242424242424242424242424242424242424242424242424242424242424242"}}}
    );
    defer config.deinit();
    try std.testing.expect(config.pgwire.?.enabled);
    try std.testing.expectEqualStrings("127.0.0.1", config.pgwire.?.bind_host.?);
    try std.testing.expectEqual(@as(u16, 15432), config.pgwire.?.bind_port);
    try std.testing.expectEqual(@as(u16, 2), config.pgwire.?.max_transactions);
    try std.testing.expectEqual(@as(u16, 0), config.pgwire.?.max_transaction_waiters);
    try std.testing.expectEqual(@as(u32, 2097152), config.pgwire.?.max_session_bytes);
    try std.testing.expectEqual(@as(u32, 262144), config.pgwire.?.max_retained_bytes);
    try std.testing.expectEqual(@as(u32, 450), config.pgwire.?.transaction_wait_timeout_ms);
    try std.testing.expectEqual(@as(u32, 60000), config.pgwire.?.idle_timeout_ms);
    try std.testing.expectEqual(@as(u32, 750), config.pgwire.?.idle_transaction_timeout_ms);
    var long_idle = try Config.parseFromSlice(std.testing.allocator,
        \\{"pgwire":{"idle_timeout_ms":300000}}
    );
    defer long_idle.deinit();
    try std.testing.expectEqual(@as(u32, 300000), long_idle.pgwire.?.idle_timeout_ms);
    try std.testing.expectEqual(@as(u32, 60000), long_idle.pgwire.?.idle_transaction_timeout_ms);
    try std.testing.expect(!config.pgwire.?.externally_protected_transport);
    try std.testing.expectEqualStrings("changes", config.pgwire.?.replication_publication.?);
    try std.testing.expectEqualStrings("/mnt/cdc", config.pgwire.?.replication_spool.?.directory);
    try std.testing.expectEqual(@as([32]u8, @splat(0x42)), config.pgwire.?.replication_spool.?.namespace);
    for ([_][]const u8{
        \\{"pgwire":{"max_transactions":0}}
        ,
        \\{"pgwire":{"max_transaction_waiters":65536}}
        ,
        \\{"pgwire":{"transaction_wait_timeout_ms":0}}
        ,
        \\{"pgwire":{"idle_timeout_ms":0}}
        ,
        \\{"pgwire":{"idle_transaction_timeout_ms":0}}
        ,
        \\{"pgwire":{"max_connections":0}}
        ,
        \\{"pgwire":{"bind_port":65536}}
        ,
        \\{"pgwire":{"allow_insecure":true}}
        ,
        \\{"pgwire":{"replication_spool":[]}}
        ,
        \\{"pgwire":{"replication_spool":{"directory":"/mnt/cdc","namespace":"00"}}}
        ,
        \\{"pgwire":{"replication_spool":{"directory":"relative","namespace":"4242424242424242424242424242424242424242424242424242424242424242"}}}
    }) |raw| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator, raw));
}

test "common config parses bounded transaction session policy" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc,
        \\{
        \\  "transaction_sessions": {
        \\    "ttl_seconds": 7200,
        \\    "cleanup_interval_seconds": 30,
        \\    "max_count": 256,
        \\    "max_record_bytes": 1048576,
        \\    "max_savepoints": 16
        \\  }
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u64, 7200), cfg.transaction_sessions.ttl_seconds);
    try std.testing.expectEqual(@as(u64, 30), cfg.transaction_sessions.cleanup_interval_seconds);
    try std.testing.expectEqual(@as(usize, 256), cfg.transaction_sessions.max_count);
    try std.testing.expectEqual(@as(usize, 1048576), cfg.transaction_sessions.max_record_bytes);
    try std.testing.expectEqual(@as(usize, 16), cfg.transaction_sessions.max_savepoints);

    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc,
        \\{"transaction_sessions":{"ttl_seconds":1}}
    ));
}

test "common config applies standalone shard defaults when standalone mode is set" {
    const alloc = std.testing.allocator;
    var cfg = try Config.parseFromSlice(alloc,
        \\{"deployment_mode": "standalone"}
    );
    defer cfg.deinit();

    try std.testing.expectEqual(DeploymentMode.standalone, cfg.deployment_mode);
    try std.testing.expectEqual(@as(u32, default_standalone_shards_per_table), cfg.shard_allocation.default_shards_per_table);
    try std.testing.expectEqual(@as(u64, default_max_shard_size_bytes), cfg.shard_allocation.max_shard_size_bytes);
    try std.testing.expectEqual(@as(u32, default_max_shards_per_table), cfg.shard_allocation.max_shards_per_table);
    try std.testing.expect(cfg.shard_allocation.disable_shard_alloc);
}

test "common config bootstraps named secret sources before resolving credentials" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(dir);
    const secret_path = try std.fmt.allocPrint(alloc, "{s}/secrets.json", .{dir});
    defer alloc.free(secret_path);
    const config_path = try std.fmt.allocPrint(alloc, "{s}/config.json", .{dir});
    defer alloc.free(config_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "secrets.json", .data = "{\"secrets\":[{\"key\":\"test.key\",\"value\":\"credential\"}]}" });
    const raw = try std.fmt.allocPrint(alloc,
        \\{{"secrets":{{"sources":[{{"name":"platform","type":"file","path":"{s}"}}],"environment":false}},
        \\"connections":{{"test":{{"kind":"inference","capabilities":["models.generate"],"inference":{{"provider":"openai","api_key":"${{secret:test.key}}"}}}}}}}}
    , .{secret_path});
    defer alloc.free(raw);
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = raw });
    var store = (try secrets.initFromConfigPathWithIo(alloc, io, config_path, &.{})).?;
    defer store.deinit();
    var cfg = try loadFromPathWithSecretsForDeploymentWithIo(alloc, io, config_path, &store, .standalone);
    defer cfg.deinit();
    try std.testing.expect(!store.writable);
    try std.testing.expect(!store.environment_enabled);
    const resolved = (try store.getOwned(alloc, "test.key")).?;
    defer alloc.free(resolved);
    try std.testing.expectEqualStrings("credential", resolved);
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(alloc, "{\"secrets\":{\"environment\":\"false\"}}"));
}

fn parseKeyringPath(a: std.mem.Allocator, object: std.json.ObjectMap) ![]u8 {
    const path = try requiredStringFieldDup(a, object, "keyring_path");
    errdefer a.free(path);
    if (!std.fs.path.isAbsolute(path) or path.len > 4096 or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidConfig;
    return path;
}

fn parseLakeCacheConfig(a: std.mem.Allocator, value: ?std.json.Value) !Config.LakeCacheConfig {
    var config: Config.LakeCacheConfig = .{};
    const input = value orelse return config;
    if (input != .object) return error.InvalidConfig;
    var fields = input.object.iterator();
    while (fields.next()) |field| {
        var known = false;
        inline for (@typeInfo(Config.LakeCacheConfig).@"struct".field_names) |name| {
            if (std.mem.eql(u8, field.key_ptr.*, name)) known = true;
        }
        if (!known) return error.InvalidConfig;
    }
    config.enabled = try optionalBoolField(input.object, "enabled") orelse config.enabled;
    inline for (.{ "max_memory_bytes", "max_disk_bytes", "max_entries", "max_write_queue_bytes", "max_write_queue_entries", "protected_bytes" }) |name| {
        const number = try optionalU64Field(input.object, name) orelse @field(config, name);
        if (number == 0 and !std.mem.eql(u8, name, "protected_bytes")) return error.InvalidConfig;
        @field(config, name) = std.math.cast(usize, number) orelse return error.InvalidConfig;
    }
    config.root = try optionalStringFieldDup(a, input.object, "root");
    errdefer if (config.root) |path| a.free(path);
    if (config.root) |path| if (path.len == 0) return error.InvalidConfig;
    if (input.object.contains("keyring_path")) config.keyring_path = try parseKeyringPath(a, input.object);
    return config;
}

fn parseLakeIndexConfig(a: std.mem.Allocator, value: ?std.json.Value) !Config.LakeIndexConfig {
    const input = value orelse return .{};
    var parsed = record_reader.parseFromValue(Config.LakeIndexConfig, a, input, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidConfig;
    defer parsed.deinit();
    const text = parsed.value.text_cache;
    if (text.max_seekable_artifact_bytes == 0 or text.max_seekable_artifact_bytes > 1024 * 1024 * 1024 * 1024 or text.max_heap_bytes == 0 or @as(u64, text.max_heap_bytes) > 64 * 1024 * 1024 * 1024) return error.InvalidConfig;
    if (text.admission_window_segments == 0 or text.admission_window_segments > 64 or text.admission_window_bytes == 0 or text.admission_window_bytes > 32 * 1024 * 1024) return error.InvalidConfig;
    const cursors = parsed.value.query_cursors;
    if (cursors.retention_ms < 1000 or cursors.retention_ms > std.time.ms_per_hour or cursors.max_native_cuts == 0 or cursors.max_native_cuts > 4096 or cursors.max_native_retained_bytes == 0 or cursors.max_native_retained_bytes > 1024 * 1024 * 1024 * 1024) return error.InvalidConfig;
    if (cursors.max_durable_native_cuts == 0 or cursors.max_durable_native_cuts > 4096 or cursors.max_durable_native_bytes == 0 or cursors.max_durable_native_bytes > 1024 * 1024 * 1024 * 1024 or cursors.max_native_warm_bytes == 0 or cursors.max_native_warm_bytes > 1024 * 1024 * 1024 * 1024) return error.InvalidConfig;
    const gc = parsed.value.artifact_gc;
    if (gc.interval_ms < 1000 or gc.interval_ms > std.time.ms_per_day or gc.max_deleted == 0 or gc.max_deleted > 65536 or gc.max_marked == 0 or gc.max_marked > 1048576 or gc.max_read_bytes == 0 or gc.max_read_bytes > 1024 * 1024 * 1024) return error.InvalidConfig;
    return parsed.value;
}

test "external lake native snapshot warming defaults by deployment and accepts explicit overrides" {
    const a = std.testing.allocator;
    var defaults = try Config.parseFromSlice(a, "{}");
    defer defaults.deinit();
    try std.testing.expect(defaults.lake_indexes.query_cursors.background_warming == null);
    inline for (std.meta.tags(DeploymentMode)) |deployment| {
        try std.testing.expect(!defaults.lake_indexes.nativeSnapshotWarmingEnabled(deployment));
    }
    for ([_]bool{ false, true }) |enabled| {
        const bytes = try std.json.Stringify.valueAlloc(a, .{ .lake_indexes = .{ .query_cursors = .{ .background_warming = enabled } } }, .{});
        defer a.free(bytes);
        var config = try Config.parseFromSlice(a, bytes);
        defer config.deinit();
        inline for (std.meta.tags(DeploymentMode)) |deployment| {
            try std.testing.expectEqual(enabled, config.lake_indexes.nativeSnapshotWarmingEnabled(deployment));
        }
    }
    try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, "{\"lake_indexes\":{\"query_cursors\":{\"background_warming\":\"false\"}}}"));
}

test "external lake native artifact collection config validates bounded operator controls" {
    const a = std.testing.allocator;
    var configured = try Config.parseFromSlice(a, "{\"lake_indexes\":{\"artifact_gc\":{\"dry_run\":true,\"interval_ms\":15000,\"max_deleted\":32}}}");
    defer configured.deinit();
    try std.testing.expect(configured.lake_indexes.artifact_gc.enabled);
    try std.testing.expect(configured.lake_indexes.artifact_gc.dry_run);
    try std.testing.expectEqual(@as(usize, 32), configured.lake_indexes.artifact_gc.max_deleted);
    for ([_][]const u8{
        "{\"lake_indexes\":{\"artifact_gc\":{\"interval_ms\":0}}}",
        "{\"lake_indexes\":{\"artifact_gc\":{\"max_deleted\":0}}}",
        "{\"lake_indexes\":{\"artifact_gc\":{\"unknown\":1}}}",
        "{\"lake_indexes\":{\"text_cache\":{\"admission_window_segments\":0}}}",
        "{\"lake_indexes\":{\"text_cache\":{\"admission_window_segments\":65}}}",
        "{\"lake_indexes\":{\"text_cache\":{\"admission_window_bytes\":0}}}",
        "{\"lake_indexes\":{\"unknown\":1}}",
    }) |invalid| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, invalid));
}

test "common config persistent lake cache defaults overrides and bounds" {
    const a = std.testing.allocator;
    var defaults = try Config.parseFromSlice(a, "{}");
    defer defaults.deinit();
    try std.testing.expectEqual(@as(usize, 32 * 1024 * 1024), defaults.lake_cache.max_write_queue_bytes);
    var configured = try Config.parseFromSlice(a, "{\"lake_cache\":{\"enabled\":false,\"root\":\"/tmp/lake-cache\",\"max_disk_bytes\":10737418240,\"max_entries\":256,\"protected_bytes\":0}}");
    defer configured.deinit();
    try std.testing.expect(!configured.lake_cache.enabled);
    try std.testing.expectEqualStrings("/tmp/lake-cache", configured.lake_cache.root.?);
    try std.testing.expectEqual(@as(usize, 256), configured.lake_cache.max_entries);
    try std.testing.expectEqual(@as(usize, 0), configured.lake_cache.protected_bytes);
    var keyed = try Config.parseFromSlice(a,
        \\{"lake_cache":{"root":"/cache","keyring_path":"/keys/cache"}}
    );
    defer keyed.deinit();
    try std.testing.expectEqualStrings("/keys/cache", keyed.lake_cache.keyring_path.?);
    try std.testing.expect(!keyed.allowsPlaintextQueryCache());
    for ([_][]const u8{
        "{\"lake_cache\":{\"max_disk_bytes\":0}}",
        "{\"lake_cache\":{\"max_entries\":-1}}",
        "{\"lake_cache\":{\"root\":\"\"}}",
        "{\"lake_cache\":{\"unknown\":1}}",
        "{\"lake_cache\":{\"keyring_path\":\"relative\"}}",
        "{\"lake_cache\":{\"keyring_path\":null}}",
        "{\"lake_cache\":{\"root\":\"/cache\",\"keyring_path\":\"/keys/cache\"},\"lake_indexes\":false}",
    }) |invalid| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, invalid));
}

test "common config parses ChatGPT connector policy and rejects misspellings" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "{}", "{\"chatgpt\":{}}", "{\"chatgpt\":{\"enabled\":true}}", "{\"chatgpt\":{\"enabled\":false}}" }, 0..) |connectors, index| {
        const raw = try std.fmt.allocPrint(a, "{{\"storage\":{{\"engine\":\"local\",\"local\":{{\"base_dir\":\"antflydb\"}}}},\"connectors\":{s}}}", .{connectors});
        defer a.free(raw);
        var cfg = try Config.parseFromSlice(a, raw);
        defer cfg.deinit();
        try std.testing.expectEqual(index != 3, cfg.connectors.allowsLocalChatGPT());
    }
    for ([_][]const u8{ "false", "{\"chatgpt\":false}", "{\"chatgpt\":{\"enable\":false}}", "{\"chatgpt\":{\"enabled\":\"false\"}}", "{\"unknown\":{}}" }) |connectors| {
        const raw = try std.fmt.allocPrint(a, "{{\"connectors\":{s}}}", .{connectors});
        defer a.free(raw);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, raw));
    }
}

test "external lake cursor retention and capacity policy reject unbounded admission" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "{\"lake_indexes\":{\"query_cursors\":{\"retention_ms\":0}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"retention_ms\":3600001}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_native_cuts\":0}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_durable_native_cuts\":0}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_durable_native_cuts\":4097}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_durable_native_bytes\":0}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_native_warm_bytes\":0}}}",
        "{\"lake_indexes\":{\"query_cursors\":{\"max_native_retained_bytes\":0}}}",
    }) |bytes| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, bytes));
}

test "provider registry gateway public inference policy defaults off and requires explicit opt-in" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "{}", "{\"public_inference\":{}}", "{\"public_inference\":{\"enabled\":false}}" }) |body| {
        var config = try Config.parseFromSlice(a, body);
        defer config.deinit();
        try std.testing.expect(!config.public_inference.enabled);
    }
    var config = try Config.parseFromSlice(a, "{\"public_inference\":{\"enabled\":true}}");
    defer config.deinit();
    try std.testing.expect(config.public_inference.enabled);
    for ([_][]const u8{
        "{\"public_inference\":false}",
        "{\"public_inference\":{\"enabled\":\"false\"}}",
        "{\"public_inference\":{\"enable\":false}}",
    }) |invalid| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, invalid));
}

test "provider registry gateway connection image token bounds are positive and optional" {
    const a = std.testing.allocator;
    for ([_][]const u8{ ",\"max_image_input_tokens\":8192", "" }) |bound| {
        const input = try std.fmt.allocPrint(a, "{{\"connections\":{{\"vendor\":{{\"kind\":\"inference\",\"capabilities\":[\"models.decide\"],\"inference\":{{\"provider\":\"openai\"{s}}}}}}}}}", .{bound});
        defer a.free(input);
        var config = try Config.parseFromSlice(a, input);
        defer config.deinit();
        const actual = config.connections.get("vendor").?.inference.?.max_image_input_tokens;
        try std.testing.expectEqual(if (bound.len == 0) @as(?u64, null) else @as(?u64, 8192), actual);
    }
    for ([_][]const u8{ "0", "-1", "\"8192\"" }) |bound| {
        const input = try std.fmt.allocPrint(a, "{{\"connections\":{{\"vendor\":{{\"kind\":\"inference\",\"capabilities\":[\"models.decide\"],\"inference\":{{\"provider\":\"openai\",\"max_image_input_tokens\":{s}}}}}}}}}", .{bound});
        defer a.free(input);
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, input));
    }
}

test "inference connection admits policy headers on managed Cloudflare routing" {
    const a = std.testing.allocator;
    var config = try Config.parseFromSlice(a,
        \\{"connections":{"workers":{"kind":"inference","capabilities":["models.rerank"],"inference":{"provider":"cloudflare","url":"https://gateway.internal/rerank","account_id":"account","gateway_id":"gateway","headers":{"X-Billing-Team":"workers"}}}}}
    );
    defer config.deinit();
    const connection = config.connections.get("workers").?.inference.?;
    try std.testing.expectEqualStrings("gateway", connection.gateway_id.?);
    try std.testing.expectEqualStrings("workers", connection.headers.get("X-Billing-Team").?);
}

test "inference connection rejects invalid Cloudflare routing configuration" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"provider":"cloudflare"}
        ,
        \\{"provider":"cloudflare","account_id":"../account"}
        ,
        \\{"provider":"cloudflare","account_id":"account","gateway_id":"bad/id"}
        ,
        \\{"provider":"openai","account_id":"account"}
        ,
    }) |raw| {
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidConfig, parseInferenceConnectionConfig(a, parsed.value));
    }
}

test "native inference connection validates operator headers" {
    const a = std.testing.allocator;
    var config = try Config.parseFromSlice(a,
        \\{"connections":{"gateway":{"kind":"inference","capabilities":["models.generate"],"inference":{"provider":"antfly","url":"https://gateway.internal","headers":{"X-Billing-Team":"search","X-Gateway-Token":"${secret:gateway.token}"}}}}}
    );
    defer config.deinit();
    const headers = config.connections.get("gateway").?.inference.?.headers;
    try std.testing.expectEqualStrings("search", headers.get("X-Billing-Team").?);
    try std.testing.expectEqualStrings("${secret:gateway.token}", headers.get("X-Gateway-Token").?);

    for ([_][]const u8{
        \\{"cf-aig-gateway-id":"override"}
        ,
        \\{"Authorization":"override"}
        ,
        \\{"x-antfly-inference-timeout-ms":"500"}
        ,
        \\{"X-Billing":"a","x-billing":"b"}
        ,
        \\{"X-Billing":"a\r\nb"}
        ,
        \\{"Bad Header":"value"}
        ,
        \\{"X-Billing":123}
        ,
    }) |invalid_headers| {
        const raw = try std.fmt.allocPrint(a, "{{\"provider\":\"antfly\",\"url\":\"https://gateway.internal\",\"headers\":{s}}}", .{invalid_headers});
        defer a.free(raw);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidConfig, parseInferenceConnectionConfig(a, parsed.value));
    }
}

test "inference connection attribution resolves only mapped authenticated usernames" {
    const a = std.testing.allocator;
    const raw =
        \\{"provider":"openai","url":"https://gateway.internal","headers":{"X-Product":"search"},"attribution":{"header":"X-Billing-Team","principals":{"alice":"team-17","bob":"team-23"}}}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    var cfg = try parseInferenceConnectionConfig(a, parsed.value);
    defer cfg.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scoped = try cfg.clientConfigForPrincipal(arena.allocator(), null, .{}, "alice");
    const headers = scoped.default_headers.?;
    try std.testing.expectEqual(@as(usize, 2), headers.len);
    try std.testing.expectEqualStrings("X-Billing-Team", headers[1][0]);
    try std.testing.expectEqualStrings("team-17", headers[1][1]);
    try std.testing.expectError(error.InferenceAttributionDenied, cfg.clientConfigForPrincipal(arena.allocator(), null, .{}, null));
    try std.testing.expectError(error.InferenceAttributionDenied, cfg.clientConfigForPrincipal(arena.allocator(), null, .{}, "team-17"));
}

test "inference attribution distinguishes tenants, projects, and usernames" {
    const a = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"header":"X-Billing-Team","principals":{"acme":"user"},"tenants":{"acme":"tenant"},"projects":{"acme/search":"project"}}
    , .{});
    defer parsed.deinit();
    var attribution = try parseInferenceAttribution(a, parsed.value);
    defer attribution.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.testing.expectEqualStrings("user", try selectInferenceAttribution(scratch, attribution, .{ .principal = "acme" }));
    try std.testing.expectEqualStrings("tenant", try selectInferenceAttribution(scratch, attribution, .{ .scope = .{ .tenant = "acme" } }));
    try std.testing.expectEqualStrings("project", try selectInferenceAttribution(scratch, attribution, .{ .scope = .{ .tenant = "acme", .project = "search" } }));
    const malformed = try inferenceScopeFromAuthenticatedMetadata(scratch, "{\"tenant_id\":\"acme\",\"project_id\":42}");
    try std.testing.expectError(error.InferenceAttributionDenied, selectInferenceAttribution(scratch, attribution, authenticatedInferenceAttribution(attribution, "acme", malformed)));
    try std.testing.expectError(error.InferenceAttributionDenied, selectInferenceAttribution(scratch, attribution, .{ .scope = .{ .tenant = "other", .project = "search" } }));
    try std.testing.expectError(error.InferenceAttributionDenied, selectInferenceAttribution(scratch, attribution, .{ .scope = .{ .tenant = "acme", .project = "missing" } }));
}

test "inference connection workload grants do not authorize public principals" {
    const a = std.testing.allocator;
    const raw =
        \\{"provider":"openai","url":"https://gateway.internal","attribution":{"header":"X-Billing-Team","workloads":{"index_embed/physical-docs":"index-team","index_extract/physical-docs":"extraction-team","index_generate/physical-docs":"generation-team"}}}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    var cfg = try parseInferenceConnectionConfig(a, parsed.value);
    defer cfg.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const embedding = try cfg.clientConfigForIdentity(scratch, null, .{}, .{ .workload = .{ .operation = .index_embed, .physical_table = "physical-docs" } });
    const extraction = try cfg.clientConfigForIdentity(scratch, null, .{}, .{ .workload = .{ .operation = .index_extract, .physical_table = "physical-docs" } });
    try std.testing.expectEqualStrings("index-team", embedding.default_headers.?[0][1]);
    try std.testing.expectEqualStrings("extraction-team", extraction.default_headers.?[0][1]);
    const generation = try cfg.clientConfigForIdentity(scratch, null, .{}, .{ .workload = .{ .operation = .index_generate, .physical_table = "physical-docs" } });
    try std.testing.expectEqualStrings("generation-team", generation.default_headers.?[0][1]);
    try std.testing.expectError(error.InferenceAttributionDenied, cfg.clientConfigForPrincipal(scratch, null, .{}, "index_embed/physical-docs"));
    try std.testing.expectError(error.InferenceAttributionDenied, cfg.clientConfigForIdentity(scratch, null, .{}, .{ .workload = .{ .operation = .index_embed, .physical_table = "another-table" } }));
}

test "inference connection request headers observe workload secret rotation" {
    const a = std.testing.allocator;
    const path = try std.fmt.allocPrint(a, ".zig-cache/test-inference-header-rotation-{d}.json", .{platform.time.monotonicNs()});
    defer a.free(path);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    defer std.Io.Dir.cwd().deleteFile(io_impl.io(), path) catch {};
    var store = try secrets.FileStore.init(a, path);
    defer store.deinit();
    const raw =
        \\{"provider":"openai","url":"https://gateway.internal","attribution":{"header":"X-Billing-Team","workloads":{"index_embed/docs":"${secret:index.team}"}}}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    var cfg = try parseInferenceConnectionConfig(a, parsed.value);
    defer cfg.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const resolver = try InferenceRequestHeaders.init(arena.allocator(), cfg, &store, .{ .workload = .{ .operation = .index_embed, .physical_table = "docs" } });
    const source = resolver.source();
    for ([_][]const u8{ "before-rotation", "after-rotation" }) |value| {
        var stored = try store.put(a, "index.team", value);
        defer stored.deinit(a);
        var outbound = @import("httpx").Headers.init(a);
        defer outbound.deinit();
        try source.apply(source.context, &outbound);
        try std.testing.expectEqualStrings(value, outbound.get("X-Billing-Team").?);
    }
}

test "inference connection transport binds headers to its effective origin" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"provider":"openai","allow_private_ips":false,"headers":{"X-Billing-Team":"search"}}
    , .{});
    defer parsed.deinit();
    var cfg = try parseInferenceConnectionConfig(a, parsed.value);
    defer cfg.deinit(a);

    const default_url = "https://api.openai.com/v1";
    try std.testing.expectError(error.ConnectionURLMissing, cfg.transportConfig(.{}));
    const standard = try cfg.clientConfigForIdentityWithDefaultURL(scratch, null, .{}, null, default_url);
    try std.testing.expectEqualStrings("api.openai.com", standard.request_origin.?.host.?);
    try std.testing.expectEqualStrings("search", standard.default_headers.?[0][1]);
    try std.testing.expect(standard.address_filter != null);
    try std.testing.expect(standard.verify_ssl);

    cfg.url = try a.dupe(u8, "https://gateway.internal/v1");
    const custom = try cfg.clientConfigForIdentityWithDefaultURL(scratch, null, .{}, null, default_url);
    try std.testing.expectEqualStrings("gateway.internal", custom.request_origin.?.host.?);
    try std.testing.expectEqualStrings("search", custom.default_headers.?[0][1]);
}

test "inference connection public-only policy rejects loopback and private addresses" {
    const filter = inferenceAddressFilter(false).?;
    for ([_][]const u8{ "127.0.0.1", "10.0.0.12", "169.254.169.254", "::1", "fd00::1" }) |literal| {
        try std.testing.expect(!filter.accepts(try std.Io.net.IpAddress.parse(literal, 443)));
    }
    try std.testing.expect(filter.accepts(try std.Io.net.IpAddress.parse("8.8.8.8", 443)));
    try std.testing.expect(inferenceAddressFilter(true) == null);
    try std.testing.expect(inferenceAddressFilter(null) == null);
}

test "inference connection CA bundle requires an absolute path and explicit HTTPS origin" {
    const a = std.testing.allocator;
    const accepted =
        \\{"provider":"openai","url":"https://gateway.internal/v1","tls_ca_file":"/etc/antfly/private-gateway.pem"}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, accepted, .{});
    defer parsed.deinit();
    var cfg = try parseInferenceConnectionConfig(a, parsed.value);
    defer cfg.deinit(a);
    try std.testing.expectEqualStrings("/etc/antfly/private-gateway.pem", cfg.tls_ca_file.?);

    for ([_][]const u8{
        \\{"provider":"openai","url":"https://gateway.internal","tls_ca_file":"relative.pem"}
        ,
        \\{"provider":"openai","url":"http://gateway.internal","tls_ca_file":"/ca.pem"}
        ,
        \\{"provider":"openai","url":"https://user@gateway.internal","tls_ca_file":"/ca.pem"}
        ,
        \\{"provider":"openai","tls_ca_file":"/ca.pem"}
        ,
    }) |rejected| {
        const invalid = try std.json.parseFromSlice(std.json.Value, a, rejected, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidConfig, parseInferenceConnectionConfig(a, invalid.value));
    }
}

test "public inference deadlines validate server policy and bounded caller metadata" {
    const a = std.testing.allocator;
    var config = try Config.parseFromSlice(a,
        \\{"public_inference":{"enabled":true,"default_timeout_ms":240000,"max_timeout_ms":600000}}
    );
    defer config.deinit();
    const policy = config.public_inference;
    const Header = struct { name: []const u8, value: []const u8 };
    const now: u64 = 10;
    try std.testing.expectEqual(now + 240_000 * std.time.ns_per_ms, try policy.deadline(&[_]Header{}, now, null));
    const permitted = [_]Header{.{ .name = "x-antfly-inference-timeout-ms", .value = "300000" }};
    try std.testing.expectEqual(now + 300_000 * std.time.ns_per_ms, try policy.deadline(&permitted, now, null));
    try std.testing.expectEqual(now, try policy.deadline(&permitted, now, now));
    for ([_][]const u8{ "", "0", "-1", "+1", " 1", "1 ", "1.1", "1,2", "600001", "4294967296", "18446744073709551616" }) |text| {
        const headers = [_]Header{.{ .name = "X-Antfly-Inference-Timeout-Ms", .value = text }};
        try std.testing.expectError(error.InvalidInferenceRequest, policy.deadline(&headers, now, null));
    }
    try std.testing.expectError(error.InvalidInferenceRequest, policy.deadline(&[_]Header{
        .{ .name = "X-Antfly-Inference-Timeout-Ms", .value = "1" },
        .{ .name = "x-antfly-inference-timeout-ms", .value = "1" },
    }, now, null));
    for ([_][]const u8{
        \\{"public_inference":{"default_timeout_ms":0}}
        ,
        \\{"public_inference":{"default_timeout_ms":300000,"max_timeout_ms":120000}}
        ,
        \\{"public_inference":{"max_timeout_ms":3600001}}
        ,
        \\{"public_inference":{"max_timeout_ms":-1}}
        ,
    }) |body| try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(a, body));
}

test "external lake connection capabilities preserve explicit workflow names" {
    const a = std.testing.allocator;
    const raw =
        \\{"connections":{"source":{"kind":"external_io","capabilities":["lake.read","lake.write","read","write","restore.read"],"external_io":{"protocol":"filesystem","root":"/tmp/lake"}}}}
    ;
    var cfg = try Config.parseFromSlice(a, raw);
    defer cfg.deinit();
    const caps = cfg.connections.get("source").?.capabilities;
    for (caps, [_][]const u8{ "lake.read", "lake.write", "read", "write", "restore.read" }) |actual, expected| try std.testing.expectEqualStrings(expected, actual);
    const Fault = struct {
        fn run(out: std.mem.Allocator, input: []const u8) !void {
            var config = try Config.parseFromSlice(out, input);
            defer config.deinit();
            try std.testing.expectEqualStrings("lake.read", config.connections.get("source").?.capabilities[0]);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Fault.run, .{raw});
}

test "common config resources share byte and inference request policy" {
    var cfg = try Config.parseFromSlice(std.testing.allocator,
        \\{"resources":{"memory":{"max_bytes":536870912},"inference":{"memory":{"max_device_bytes":21474836480},"admission":{"max_concurrent_requests":1,"max_work_units":8},"request_limits":{"max_output_tokens_per_item":64}}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 536870912), cfg.resources.memory.max_bytes);
    try std.testing.expectEqual(@as(usize, 21474836480), cfg.resources.inference.memory.max_device_bytes);
    try std.testing.expectEqual(@as(?usize, 64), cfg.resources.inference.request_limits.max_output_tokens_per_item);
    inline for (.{ "{\"admission\":{}}", "{\"graph_execution\":{}}", "{\"inference\":{\"max_concurrent_requests\":1}}" }) |raw| {
        try std.testing.expectError(error.InvalidConfig, Config.parseFromSlice(std.testing.allocator, raw));
    }
}

test "Azure content views require the fetch capability" {
    var config = try Config.parseFromSlice(std.testing.allocator,
        \\{"connections":{
        \\ "fetch":{"kind":"external_io","capabilities":["content.fetch"],"external_io":{"protocol":"azure_blob","account":"antflydata","buckets":["originals"],"prefix":"objects"}},
        \\ "storage":{"kind":"external_io","capabilities":["storage.primary"],"external_io":{"protocol":"azure_blob","account":"antflydata","buckets":["private-data"]}}
        \\}}
    );
    defer config.deinit();
    const views = config.remote_content.?.azure_connections;
    try std.testing.expectEqual(@as(usize, 1), views.count());
    try std.testing.expectEqualStrings("antflydata", views.get("fetch").?.account.?);
    try std.testing.expectEqualStrings("objects", views.get("fetch").?.prefix.?);
}

test "GCS content views require explicit connection capability and borrow scoped configuration" {
    const a = std.testing.allocator;
    const raw =
        \\{"connections":{
        \\ "fetch":{"kind":"external_io","capabilities":["content.fetch"],"external_io":{"protocol":"gcs","buckets":["originals"],"prefix":"objects/sha256","credentials":{"source":"default"}}},
        \\ "storage":{"kind":"external_io","capabilities":["objects.read"],"external_io":{"protocol":"gcs","buckets":["private-backups"],"credentials":{"source":"default"}}}
        \\}}
    ;
    var config = try Config.parseFromSlice(a, raw);
    defer config.deinit();
    const remote = config.remote_content.?;
    try std.testing.expectEqual(@as(usize, 1), remote.gcs_connections.count());
    const view = remote.gcs_connections.get("fetch").?;
    try std.testing.expectEqualStrings("originals", view.buckets[0]);
    try std.testing.expectEqualStrings("objects/sha256", view.prefix.?);
    try std.testing.expectEqual(Config.GcsCredentialSource.default, view.credentials.source);
    try std.testing.expect(remote.gcs_connections.get("storage") == null);
    try std.testing.expect(view.prefix.?.ptr == config.connections.get("fetch").?.external_io.?.prefix.?.ptr);
}
