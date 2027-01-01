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

pub const split_bench_root = "pkg/antfly/src/split_bench_root.zig";
pub const wal_bench_root = "pkg/antfly/src/wal_bench_root.zig";
pub const derived_log_bench_root = "pkg/antfly/src/derived_log_bench_root.zig";
pub const storage_bench_root = "pkg/antfly/src/storage_bench_root.zig";
const addFilteredTestRunArtifact = @import("tests.zig").addFilteredTestRunArtifact;
const addSnowballModule = @import("../../../build_support/embedded/snowball.zig").addSnowballModule;
const makeStorageModule = @import("../../../build_support/embedded/storage.zig").makeStorageModule;
const makeRootBuildOptions = @import("../../../build_support/embedded/storage.zig").makeRootBuildOptions;

const std = @import("std");
const AntflyRootImports = @import("../../../build_support/antfly/imports.zig").AntflyRootImports;

pub const AddBenchmarksOptions = struct {
    quepaxa: *std.Build.Module,
    vopr: *std.Build.Module,
    api_bench_standalone: bool,
    optimize: std.lang.Optimize,
    strip: bool,
    with_tla: bool,
    antfly_imports: AntflyRootImports,
    antfly_mod: *std.Build.Module,
    antfly_test_mod: *std.Build.Module,
    run_lib_ha_compat_tests: *std.Build.Step.Run,
    compiled_recall_tests: *std.Build.Step.Compile,
    conformance_fetch: bool,
    conformance_fixtures: []const u8,
};
pub const AddBenchmarksResult = struct {
    recall_ci_test_step: *std.Build.Step,
    quepaxa_vopr_test_step: *std.Build.Step,
};

fn addQuePaxaReplica(b: *std.Build, options: AddBenchmarksOptions, voter_count: usize, name: []const u8) *std.Build.Step.Compile {
    const module = b.createModule(.{
        .root_source_file = b.path("bench/consensus/replica_process.zig"),
        .target = options.antfly_imports.platform_target,
        .optimize = options.optimize,
        .strip = options.strip,
    });
    module.addImport("antfly", options.antfly_mod);
    module.addImport("raft_engine", options.antfly_imports.raft_engine);
    module.addImport("quepaxa", options.quepaxa);
    const fixture_options = b.addOptions();
    fixture_options.addOption(usize, "voter_count", voter_count);
    module.addOptions("quepaxa_process_options", fixture_options);
    options.antfly_imports.build_info.link(module);
    return b.addExecutable(.{ .name = name, .root_module = module });
}

pub fn addBenchmarks(b: *std.Build, options: AddBenchmarksOptions) AddBenchmarksResult {
    const api_bench_standalone = options.api_bench_standalone;
    const target = options.antfly_imports.platform_target;
    const optimize = options.optimize;
    const with_tla = options.with_tla;
    const raft_engine_mod = options.antfly_imports.raft_engine;
    const httpx_mod = options.antfly_imports.httpx;
    const platform_mod = options.antfly_imports.platform;
    const bloom_mod = options.antfly_imports.bloom;
    const vector_mod = options.antfly_imports.vector;
    const structlog_mod = options.antfly_imports.structlog;
    const hash_mod = options.antfly_imports.hash;
    const vectorindex_mod = options.antfly_imports.vectorindex;
    const fst_mod = options.antfly_imports.fst;
    const antfly_imports = options.antfly_imports;
    const antfly_mod = options.antfly_mod;
    const antfly_test_mod = options.antfly_test_mod;
    const run_lib_ha_compat_tests = options.run_lib_ha_compat_tests;
    const compiled_recall_tests = options.compiled_recall_tests;
    const role_default_bench = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("bench/sql_role_defaults.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    role_default_bench.root_module.addImport("sql_settings", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/system_catalog/settings.zig"),
        .target = target,
        .optimize = optimize,
    }));
    b.step("sql-role-default-bench", "Benchmark maximum-sized role settings validation and no-op comparison").dependOn(&b.addRunArtifact(role_default_bench).step);
    const shard_comparison = b.createModule(.{
        .root_source_file = b.path("bench/consensus/shard_comparison.zig"),
        .strip = options.strip,
        .target = target,
        .optimize = optimize,
    });
    const quepaxa_mod = options.quepaxa;
    const quepaxa_tests = b.addRunArtifact(b.addTest(.{ .root_module = quepaxa_mod }));
    b.step("quepaxa-test", "Run QuePaxa protocol contracts").dependOn(&quepaxa_tests.step);
    const receipt_memory = b.createModule(.{
        .root_source_file = b.path("bench/consensus/compacted_receipt_memory.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    receipt_memory.addImport("quepaxa", quepaxa_mod);
    const receipt_memory_run = b.addRunArtifact(b.addExecutable(.{
        .name = "quepaxa-receipt-memory",
        .root_module = receipt_memory,
    }));
    if (b.option(bool, "quepaxa-receipt-churn", "Measure two full windows of command receipts") orelse false) receipt_memory_run.addArg("--churn");
    b.step("quepaxa-receipt-memory-bench", "Measure heap retained by recovered compacted receipts").dependOn(&receipt_memory_run.step);
    shard_comparison.addImport("quepaxa", quepaxa_mod);
    shard_comparison.addImport("raft_engine", raft_engine_mod);
    shard_comparison.addImport("vopr", options.vopr);
    const consensus_options = b.addOptions();
    consensus_options.addOption(?u64, "seed", b.option(u64, "consensus-vopr-seed", "Replay one consensus VOPR seed instead of the default campaign"));
    shard_comparison.addOptions("consensus_vopr_options", consensus_options);
    const shard_comparison_tests = b.addTest(.{
        .root_module = shard_comparison,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Reuse the same executable. The aggregate runs only the safety cases,
    // without the benchmark's timed workload or its report on stdout.
    const protocol_vopr = b.addRunArtifact(shard_comparison_tests);
    protocol_vopr.addArgs(&.{
        "--require-no-skips",
        "--test-filter",
        "competing proposals replay exactly under arbitrary VOPR packet order",
        "--test-filter",
        "survivors recover a fast decision after the proposer crashes before announcing it",
        "--test-filter",
        "ordered prefixes and request deduplication replay across minority loss",
    });
    const quepaxa_vopr_test_step = b.step("quepaxa-vopr-test", "Replay QuePaxa proposer races and ordered three- and five-voter recovery");
    quepaxa_vopr_test_step.dependOn(&protocol_vopr.step);

    const run_shard_comparison = b.addRunArtifact(shard_comparison_tests);
    run_shard_comparison.stdio = .inherit;
    run_shard_comparison.step.dependOn(&quepaxa_tests.step);
    b.step("shard-consensus-bench", "Compare Raft and QuePaxa under deterministic shard faults")
        .dependOn(&run_shard_comparison.step);

    // Native lake probes use the product source graph so generated options,
    // SDK inputs and platform dependencies are rebuilt after cache collection.
    const lake_imports = @import("../../../build_support/antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    const lake_build = b.step("lake-native-bench-build", "Build and install the native lake performance probes");
    inline for (.{
        .{ "typed_spill_merge_probe", "lake-typed-merge-bench", "typed spill merge full sort probe" },
        .{ "spill_residency_probe", "lake-spill-residency-bench", "lake budget governed spill residency probe" },
        .{ "source_capture_probe", "lake-source-capture-bench", "lake streaming source capture probe" },
    }) |probe| {
        const module = b.createModule(.{ .root_source_file = b.path("bench/lake/" ++ probe[0] ++ ".zig"), .target = target, .optimize = optimize });
        lake_imports.configure(b, module, true);
        module.addImport("local", module.import_table.get("antfly_local_sources").?);
        const binary = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .name = probe[1], .root_module = module, .filters = &.{probe[2]}, .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result) });
        const install = b.addInstallArtifact(binary, .{});
        lake_build.dependOn(&install.step);
        b.step(probe[1] ++ "-build", "Build and install " ++ probe[1]).dependOn(&install.step);
        b.step(probe[1], "Run " ++ probe[1]).dependOn(&b.addRunArtifact(binary).step);
    }
    const system_catalog_bench = b.addExecutable(.{
        .name = "antfly-system-catalog-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/benchmarks/system_catalog.zig"),
            .target = target,
            .optimize = .fast,
        }),
    });
    system_catalog_bench.root_module.addImport("system_catalog", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/system_catalog/domain.zig"),
        .target = target,
        .optimize = .fast,
    }));
    b.step("antfly-system-catalog-bench", "Benchmark indexed catalog lookups and mutation planning").dependOn(&b.addRunArtifact(system_catalog_bench).step);
    // Benchmarks sharing the product graph use its selected optimization mode.
    // Pass -Doptimize=fast for performance measurements.
    const system_catalog_routing_bench = b.addExecutable(.{
        .name = "antfly-system-catalog-routing-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/system_catalog_routing_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const catalog_bench_imports = @import("../../../build_support/antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    catalog_bench_imports.configure(b, system_catalog_routing_bench.root_module, true);
    b.step("antfly-system-catalog-routing-bench", "Benchmark rebuilt and retained indexed routing generations").dependOn(&b.addRunArtifact(system_catalog_routing_bench).step);
    const native_bench_options = makeRootBuildOptions(b, false, false, true, false, false);
    const split_bench_root_mod = makeStorageBenchModule(b, split_bench_root, optimize, native_bench_options, antfly_imports);
    split_bench_root_mod.addImport("antfly_schema_openapi", antfly_imports.schema_openapi);
    split_bench_root_mod.addImport("antfly_regex", antfly_imports.regex);
    const split_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/split_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    split_bench_mod.addImport("split_storage", split_bench_root_mod);

    const split_bench = b.addExecutable(.{
        .name = "split_bench",
        .root_module = split_bench_mod,
    });

    const split_bench_step = b.step("split-bench", "Build and install split_bench");
    split_bench_step.dependOn(&b.addInstallArtifact(split_bench, .{}).step);

    const storage_bench_step = b.step("antfly-storage-bench", "Build and install storage benchmarks and comparisons");

    const backend_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/backend_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    backend_bench_mod.addImport("antfly_zig", antfly_mod);
    const backend_bench = b.addExecutable(.{
        .name = "backend_bench",
        .root_module = backend_bench_mod,
    });

    const backend_bench_step = b.step("backend-bench", "Build and install backend_bench");
    backend_bench_step.dependOn(&b.addInstallArtifact(backend_bench, .{}).step);

    const graph_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/graph/main.zig"),
        .target = target,
        .optimize = optimize,
    });
    graph_bench_mod.addImport("antfly_zig", antfly_mod);
    const graph_bench = b.addExecutable(.{
        .name = "antfly-graph-bench",
        .root_module = graph_bench_mod,
        // This consumer code-generates the source DB. Account for its full
        // storage closure before overlapping it with compiled runtime owners.
        // Retain the conservative storage envelope until separately measured.
        .max_rss = @import("runtime_memory.zig").runtimeCompileMaxRss(.storage_kernel, .{
            .host = b.graph.host.result,
            .target = target.result,
            .optimize = optimize,
            .strip = graph_bench_mod.strip orelse false,
            .cpu_inference = false,
            .sanitize_thread = options.antfly_imports.sanitize_thread,
        }),
    });
    b.step("antfly-graph-bench", "Build and install graph preparation and query benchmarks").dependOn(&b.addInstallArtifact(graph_bench, .{}).step);

    const lsm_backend_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/lsm_backend_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    lsm_backend_bench_mod.addImport("antfly_zig", antfly_mod);
    const lsm_backend_bench = b.addExecutable(.{
        .name = "lsm_backend_bench",
        .root_module = lsm_backend_bench_mod,
    });

    const lsm_backend_bench_step = b.step("lsm-backend-bench", "Build and install lsm_backend_bench");
    lsm_backend_bench_step.dependOn(&b.addInstallArtifact(lsm_backend_bench, .{}).step);

    const hbc_storage_read_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/hbc_storage_read_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_storage_read_bench_mod.addImport("antfly-zig", antfly_mod);
    const hbc_storage_read_bench = b.addExecutable(.{
        .name = "hbc_storage_read_bench",
        .root_module = hbc_storage_read_bench_mod,
    });

    const hbc_storage_read_bench_step = b.step("hbc-storage-read-bench", "Build and install hbc_storage_read_bench");
    hbc_storage_read_bench_step.dependOn(&b.addInstallArtifact(hbc_storage_read_bench, .{}).step);

    const lsm_write_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/lsm_write_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    const lsm_write_bench_root_mod = makeStorageBenchModule(b, "pkg/antfly/src/lsm_write_bench_root.zig", optimize, native_bench_options, antfly_imports);
    lsm_write_bench_mod.addImport("antfly_zig", lsm_write_bench_root_mod);
    const lsm_write_bench = b.addExecutable(.{
        .name = "lsm_write_bench",
        .root_module = lsm_write_bench_mod,
    });

    const lsm_write_bench_step = b.step("lsm-write-bench", "Build and install lsm_write_bench");
    lsm_write_bench_step.dependOn(&b.addInstallArtifact(lsm_write_bench, .{}).step);

    const lsm_write_bench_compare_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/lsm_write_bench_compare.zig"),
        .target = target,
        .optimize = optimize,
    });
    const lsm_write_bench_compare = b.addExecutable(.{
        .name = "lsm_write_bench_compare",
        .root_module = lsm_write_bench_compare_mod,
    });

    const lsm_write_bench_compare_step = b.step("lsm-write-bench-compare", "Build and install lsm_write_bench_compare");
    lsm_write_bench_compare_step.dependOn(&b.addInstallArtifact(lsm_write_bench_compare, .{}).step);

    const text_segment_write_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/text_segment_write_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    const text_segment_bench_root_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/text_segment_bench_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    text_segment_bench_root_mod.addImport("bloom", bloom_mod);
    text_segment_bench_root_mod.addImport("antfly_fst", fst_mod);
    text_segment_bench_root_mod.addImport("antfly_platform", platform_mod);
    text_segment_bench_root_mod.addImport("antfly_hash", hash_mod);
    text_segment_write_bench_mod.addImport("antfly_text_bench", text_segment_bench_root_mod);
    const text_segment_write_bench = b.addExecutable(.{
        .name = "text_segment_write_bench",
        .root_module = text_segment_write_bench_mod,
    });

    const text_segment_write_bench_step = b.step("text-segment-write-bench", "Build and install text_segment_write_bench");
    text_segment_write_bench_step.dependOn(&b.addInstallArtifact(text_segment_write_bench, .{}).step);

    const lsm_backend_bench_compare_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/lsm_backend_bench_compare.zig"),
        .target = target,
        .optimize = optimize,
    });
    const lsm_backend_bench_compare = b.addExecutable(.{
        .name = "lsm_backend_bench_compare",
        .root_module = lsm_backend_bench_compare_mod,
    });

    const lsm_backend_bench_compare_step = b.step("lsm-backend-bench-compare", "Build and install lsm_backend_bench_compare");
    lsm_backend_bench_compare_step.dependOn(&b.addInstallArtifact(lsm_backend_bench_compare, .{}).step);

    const wal_bench_wal_mod = makeStorageBenchModule(b, wal_bench_root, optimize, native_bench_options, antfly_imports);
    // Server fixtures also reach voter_wal through the storage test root.
    // Keep that file and its types in a single module.
    wal_bench_wal_mod.addImport("quepaxa", quepaxa_mod);
    const quepaxa_wal_test = b.createModule(.{
        .root_source_file = b.path("bench/consensus/wal_recovery_test.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    quepaxa_wal_test.addImport("wal", wal_bench_wal_mod);
    quepaxa_wal_test.addImport("quepaxa", quepaxa_mod);
    const run_quepaxa_wal_test = b.addRunArtifact(b.addTest(.{
        .root_module = quepaxa_wal_test,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .filters = &.{"QuePaxa "},
    }));
    b.step("quepaxa-wal-test", "Verify QuePaxa recovery on the Antfly WAL").dependOn(&run_quepaxa_wal_test.step);

    const quepaxa_http = b.step("quepaxa-http-test", "Verify QuePaxa shard and metadata replication over peer HTTP");
    const return_experiment = b.step("experimental-native-return-http-test", "Run isolated unsupported native return experiments");
    inline for (.{
        .{ "quepaxa-shard-http-test", "http_replication_test.zig", "Verify shard recovery and quorum reads" },
        .{ "quepaxa-metadata-http-test", "metadata_replication_test.zig", "Verify metadata job handoff through cold recovery" },
    }) |suite| {
        const module = b.createModule(.{
            .root_source_file = b.path("bench/consensus/" ++ suite[1]),
            .target = target,
            .optimize = optimize,
            .strip = options.strip,
        });
        module.addImport("antfly", antfly_mod);
        module.addImport("raft_engine", raft_engine_mod);
        module.addImport("quepaxa", quepaxa_mod);
        if (comptime std.mem.eql(u8, suite[1], "metadata_replication_test.zig")) module.addImport("httpx", httpx_mod);
        const http_tests = b.addTest(.{
            .root_module = module,
            .filters = &.{"QuePaxa HTTP"},
            // Both shard vote repair and metadata failover require a
            // named outcome in the same component log as the candidate.
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        // The Debug catalog fixtures keep a quorum and hybrid proof
        // payloads on the test thread while replaying retained snapshots.
        if (comptime std.mem.eql(u8, suite[1], "metadata_replication_test.zig")) {
            if (optimize == .debug) http_tests.stack_size = 32 * 1024 * 1024;
        }
        const run = b.addRunArtifact(http_tests);
        b.step(suite[0], suite[2]).dependOn(&run.step);
        quepaxa_http.dependOn(&run.step);

        // Cross-backend experiments do not qualify a supported recovery path.
        const experimental = b.addTest(.{
            .root_module = module,
            .filters = &.{"experimental native return HTTP"},
        });
        if (optimize == .debug) experimental.stack_size = 32 * 1024 * 1024;
        return_experiment.dependOn(&b.addRunArtifact(experimental).step);
    }

    const replica_exe = addQuePaxaReplica(b, options, 3, "quepaxa-test-replica");
    const crash_test = b.addSystemCommand(&.{"python3"});
    crash_test.addFileArg(b.path("bench/consensus/process_recovery.py"));
    crash_test.addArtifactArg(replica_exe);
    crash_test.setCwd(b.path("."));
    crash_test.has_side_effects = true;
    const five_voter_exe = addQuePaxaReplica(b, options, 5, "quepaxa-test-replica-five-voter");
    const five_voter_test = b.addSystemCommand(&.{"python3"});
    five_voter_test.addFileArg(b.path("bench/consensus/process_recovery.py"));
    five_voter_test.addArtifactArg(five_voter_exe);
    five_voter_test.addArg("--five-voters");
    five_voter_test.setCwd(b.path("."));
    five_voter_test.has_side_effects = true;
    b.step("quepaxa-five-voter-process-test", "Verify QuePaxa durability across cold five-voter quorums").dependOn(&five_voter_test.step);
    const process_test = b.step("quepaxa-process-test", "Kill and cold-restart independent QuePaxa voting processes");
    process_test.dependOn(&crash_test.step);
    process_test.dependOn(&five_voter_test.step);

    const local_batch_recovery = b.addSystemCommand(&.{"python3"});
    local_batch_recovery.addFileArg(b.path("bench/consensus/local_batch_recovery.py"));
    local_batch_recovery.addArtifactArg(replica_exe);
    local_batch_recovery.addPassthruArgs();
    local_batch_recovery.setCwd(b.path("."));
    local_batch_recovery.has_side_effects = true;
    b.step("quepaxa-local-batch-recovery-test", "Recover a chosen write cohort after losing all proposer replies").dependOn(&local_batch_recovery.step);

    const raft_replica_module = b.createModule(.{
        .root_source_file = b.path("bench/consensus/raft_replica_process.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    raft_replica_module.addImport("antfly", antfly_mod);
    raft_replica_module.addImport("raft_engine", raft_engine_mod);
    raft_replica_module.addImport("local", antfly_mod.import_table.get("antfly_local_sources").?);
    options.antfly_imports.build_info.link(raft_replica_module);
    const raft_replica = b.addExecutable(.{ .name = "raft-bench-replica", .root_module = raft_replica_module });
    b.step("shard-consensus-raft-fixture", "Build the durable Raft process fixture").dependOn(&raft_replica.step);
    const write_receipts = b.addSystemCommand(&.{"python3"});
    write_receipts.addFileArg(b.path("bench/consensus/write_receipts.py"));
    write_receipts.addArtifactArg(raft_replica);
    write_receipts.addArtifactArg(replica_exe);
    write_receipts.setCwd(b.path("."));
    write_receipts.has_side_effects = true;
    b.step("shard-consensus-write-receipts-test", "Qualify group write guarantees across quorum loss and cold recovery").dependOn(&write_receipts.step);
    const cold_handoff = b.addSystemCommand(&.{"python3"});
    cold_handoff.addFileArg(b.path("bench/consensus/raft_handoff.py"));
    cold_handoff.addArtifactArg(raft_replica);
    cold_handoff.addArtifactArg(replica_exe);
    cold_handoff.addPassthruArgs();
    cold_handoff.setCwd(b.path("."));
    cold_handoff.has_side_effects = true;
    const handoff_step = b.step("quepaxa-raft-handoff-test", "Seal a durable Raft shard and cold-start QuePaxa from its verified snapshot");
    handoff_step.dependOn(&cold_handoff.step);
    const receipt_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replication/handoff.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    receipt_module.addImport("replication_checkpoint", antfly_imports.replication_checkpoint);
    // The standalone receipt tests only borrow the manifest and cipher
    // header codecs. Importing the server's catalog would bring this same
    // handoff module back through antfly_root. The embedded suite owns
    // tests of the codecs themselves.
    const receipt_codecs = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/source_catalog_control.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    const codec_selection = b.addOptions();
    codec_selection.addOption([]const []const u8, "names", &.{});
    receipt_codecs.addOptions("antfly_local_test_sources", codec_selection);
    receipt_codecs.addImport("antfly_test_source_root", receipt_module);
    receipt_codecs.addImport("antfly_source_root", receipt_codecs);
    receipt_codecs.addImport("antfly_platform", antfly_imports.platform);
    receipt_codecs.addImport("antfly_cancellation", antfly_imports.cancellation);
    receipt_codecs.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
    receipt_module.addImport("antfly_local_sources", receipt_codecs);
    receipt_module.addImport("quepaxa", quepaxa_mod);
    receipt_module.addImport("raft_engine", raft_engine_mod);
    const receipt_tests = b.addTest(.{ .root_module = receipt_module });
    handoff_step.dependOn(&b.addRunArtifact(receipt_tests).step);
    const source_tests = b.createModule(.{
        .root_source_file = b.path("bench/consensus/handoff_fixture.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    source_tests.addImport("antfly", antfly_mod);
    source_tests.addImport("quepaxa", quepaxa_mod);
    source_tests.addImport("raft_engine", raft_engine_mod);
    const source_storage_tests = b.addRunArtifact(b.addTest(.{ .root_module = source_tests }));
    handoff_step.dependOn(&source_storage_tests.step);
    b.step("quepaxa-raft-handoff-storage-test", "Verify cold handoff storage fences and staging").dependOn(&source_storage_tests.step);

    const durable_comparison = b.addSystemCommand(&.{"python3"});
    durable_comparison.addFileArg(b.path("bench/consensus/durable_comparison.py"));
    durable_comparison.addArtifactArg(raft_replica);
    durable_comparison.addArtifactArg(replica_exe);
    durable_comparison.addPassthruArgs();
    durable_comparison.setCwd(b.path("."));
    durable_comparison.has_side_effects = true;
    b.step("shard-consensus-durable-bench", "Compare Raft and QuePaxa writes across durable voting processes").dependOn(&durable_comparison.step);

    const native_row_comparison = b.addSystemCommand(&.{"python3"});
    native_row_comparison.addFileArg(b.path("bench/consensus/native_row_comparison.py"));
    native_row_comparison.addArtifactArg(replica_exe);
    native_row_comparison.addArg("--raft");
    native_row_comparison.addArtifactArg(raft_replica);
    native_row_comparison.addArgs(&.{ "--require-paired-wal", "--require-follower-wal" });
    native_row_comparison.addPassthruArgs();
    native_row_comparison.setCwd(b.path("."));
    native_row_comparison.has_side_effects = true;
    b.step("shard-consensus-native-row-bench", "Compare durable native inserts and updates").dependOn(&native_row_comparison.step);

    const wal_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/wal_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    wal_bench_mod.addImport("wal", wal_bench_wal_mod);

    const wal_bench = b.addExecutable(.{
        .name = "wal_bench",
        .root_module = wal_bench_mod,
    });

    const benchmark_io_test_step = b.step("benchmark-io-test", "Check benchmark I/O accounting and partial-start cleanup");
    const wal_bench_io_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = wal_bench_mod,
        .filters = &.{"benchmark partial startup"},
    });
    benchmark_io_test_step.dependOn(&b.addRunArtifact(wal_bench_io_tests).step);

    const wal_bench_step = b.step("antfly-storage-wal-bench", "Build and install wal_bench");
    wal_bench_step.dependOn(&b.addInstallArtifact(wal_bench, .{}).step);

    const derived_log_bench_root_mod = makeStorageBenchModule(b, derived_log_bench_root, optimize, native_bench_options, antfly_imports);
    const derived_log_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/derived_log_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    derived_log_bench_mod.addImport("derived_log", derived_log_bench_root_mod);

    const derived_log_bench = b.addExecutable(.{
        .name = "derived_log_bench",
        .root_module = derived_log_bench_mod,
    });

    const derived_log_bench_io_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = derived_log_bench_mod,
        .filters = &.{"benchmark partial startup"},
    });
    benchmark_io_test_step.dependOn(&b.addRunArtifact(derived_log_bench_io_tests).step);

    const derived_log_bench_step = b.step("antfly-storage-db-derived-bench", "Build and install derived_log_bench");
    derived_log_bench_step.dependOn(&b.addInstallArtifact(derived_log_bench, .{}).step);

    // Benchmark executable
    const bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    bench_mod.addImport("antfly-zig", antfly_mod);

    const bench = b.addExecutable(.{
        .name = "bench",
        .root_module = bench_mod,
    });

    const bench_step = b.step("bench", "Build and install bench");
    bench_step.dependOn(&b.addInstallArtifact(bench, .{}).step);

    // Quickstart-shaped benchmark: mirrors the workload of
    // `test_text_quickstart_and_document_artifact` (e2e/antfly/test_quickstart.py)
    // so the per-iteration cost can be compared against the per-primitive
    // numbers reported by `bench`. Uses a slim root module so it only depends
    // on text/search code (and skips OpenAPI codegen).
    const quickstart_bench_root_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/quickstart_bench_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    quickstart_bench_root_mod.addImport("antfly_fst", fst_mod);
    quickstart_bench_root_mod.addImport("bloom", bloom_mod);
    quickstart_bench_root_mod.addImport("antfly_platform", platform_mod);
    quickstart_bench_root_mod.addImport("antfly_hash", hash_mod);
    addSnowballModule(b, quickstart_bench_root_mod);

    const quickstart_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/quickstart_bench.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    quickstart_bench_mod.addImport("antfly_quickstart_bench", quickstart_bench_root_mod);

    const quickstart_bench = b.addExecutable(.{
        .name = "quickstart_bench",
        .root_module = quickstart_bench_mod,
    });

    const quickstart_bench_step = b.step("quickstart-bench", "Build and install quickstart_bench");
    quickstart_bench_step.dependOn(&b.addInstallArtifact(quickstart_bench, .{}).step);

    const compat_mod = b.createModule(.{
        .root_source_file = b.path("bench/compat_runner.zig"),
        .target = target,
        .optimize = optimize,
    });
    compat_mod.addImport("antfly-zig", antfly_mod);

    const compat = b.addExecutable(.{
        .name = "compat_runner",
        .root_module = compat_mod,
    });

    const run_compat = b.addRunArtifact(compat);
    run_compat.addArg("compat/cases");
    const compat_step = b.step("compat", "Run the shared compatibility corpus");
    compat_step.dependOn(&run_compat.step);
    compat_step.dependOn(&run_lib_ha_compat_tests.step);

    const search_benchmark_index_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_benchmark_index.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_benchmark_index_mod.addImport("antfly-zig", antfly_mod);
    const search_benchmark_index = b.addExecutable(.{
        .name = "search_benchmark_index",
        .root_module = search_benchmark_index_mod,
    });
    const install_search_benchmark_index = b.addInstallArtifact(search_benchmark_index, .{});

    const search_benchmark_query_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_benchmark_query.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_benchmark_query_mod.addImport("antfly-zig", antfly_mod);
    const search_benchmark_query = b.addExecutable(.{
        .name = "search_benchmark_query",
        .root_module = search_benchmark_query_mod,
    });
    const install_search_benchmark_query = b.addInstallArtifact(search_benchmark_query, .{});

    const search_benchmark_common_test_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_benchmark_common.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_benchmark_common_test_mod.addImport("antfly-zig", antfly_mod);
    const search_benchmark_common_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = search_benchmark_common_test_mod,
    });
    const run_search_benchmark_common_tests = b.addRunArtifact(search_benchmark_common_tests);
    const search_bench_test_step = b.step("search-bench-test", "Run search benchmark grammar and protocol tests");
    search_bench_test_step.dependOn(&run_search_benchmark_common_tests.step);

    const search_performance_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "search bool conjunction query",
            "search bool should-only query",
            "streaming boolean scorer matches all-hit reference on randomized corpus",
            "search pure bool should uses WAND top-k",
            "search term phrase uses exact positional BM25 top-k",
            "streaming phrase scorer matches randomized positional reference",
            "phrase filter exact adjacency",
            "phrase filter with slop",
            "prefix filter seeks late range in large term dictionary",
            "prefix filter uses a materialized companion with old-segment fallback",
            "wildcard filter seeks by literal prefix in large term dictionary",
            "wildcard filter without operators uses one exact lookup",
            "wildcard filter with leading operator still scans the whole dictionary",
            "fuzzy filter prunes dead dictionary prefixes without decoding them",
            "fuzzy filter pruning matches the unpruned reference on a mixed dictionary",
            "regexp filter prunes dead dictionary prefixes without decoding them",
            "exact inclusive term range preserves prefix constant scores",
            "multi_match bool_prefix preserves root semantics and bounds shingle prefixes",
            "segment term statistics stay immutable while tombstones mask hits",
            "retained snapshots share tombstones and immutable BM25 statistics",
            "concurrent searches safely observe in-place deletion publication",
            "resolved ordinal filters subtract non-visible complement without live probes",
            "db one real delete keeps filtered full text on complement path across restart",
            "PostingsIterator positional seek decodes only selected records",
            "PostingsIterator deferred positional seek decodes only accepted candidates",
            "PostingsIterator streams deferred grouped positions without scratch arrays",
            "production reader rejects branch-only v24-v37 formats",
            "v12 positions are bit-packed smaller than raw u32",
            "v12 reads back positions with wide packed deltas",
            "current one posting block retains one global impact bound",
            "v29 impact frequency escape remains a conservative upper bound",
            "v29 adaptive impact IDs use runs and round-trip",
            "v29 one-payload-block postings omit sparse impact range IDs",
            "v30 contiguous grouped positions retain direct document round-trip",
            "v31 inline single-document postings retain frequency positions and direct iteration",
            "v32 posting-count metadata derives chunk ordinal and document count",
            "v33 constant-frequency blocks omit packed frequency payload",
            "v34 five-bit impact frequencies are conservative upper bounds",
            "v35 full posting blocks use portable vertical BP128 for docs and frequencies",
            "portable vertical BP128 round-trips every bit width",
            "portable vertical BP128 fuses document delta prefix sums",
            "PostingsIterator advanceTo uses sparse skip data for long postings",
            "current reader reopens origin-main v23 postings and block-max layout",
            "index-only stored fields preserve ordinals key ranges and merges",
            "v25 field norms match Tantivy quantization",
            "BM25 term scorer retains query-invariant arithmetic",
            "BM25 bound table matches packed impact and norm domains",
            "snapshot BM25 bound table cache is reused and bounded",
            "v25 norm table uses one byte per document and reads legacy packed norms",
            "v22 term dictionary block values compact one-hit terms and delta postings offsets",
            "v23 term dictionary stores front-coded blocks indexed by block ceiling",
            "v40 term counts agree across packed and rebalanced dictionary tails",
            "streaming merge dictionary spans blocks and rebuilds exact bloom",
            "external lake range segment admission defers dictionary diagnostics across replacements",
            "top-k limits results",
            "scorer executes into external top-k collector",
            "WAND pivot bound remains conservative across later high-impact blocks",
            "single-term block scan preserves a later higher-impact chunk",
            "single-term equality pruning retains earliest cutoff ties",
            "block-max scorer proves sparse matches complete below top-k",
            "pure conjunction block pruning retains earliest cutoff ties",
            "pure conjunction metadata scan preserves later competitive block",
            "multi-segment filter execution",
            "multi-segment search merges per-segment top-k globally",
            "fragmented snapshot retains segment bound pruning",
            "bool fallback applies native doc number constraints",
            "count candidate scan",
            "candidate predicates run before",
            "search with stats aggregation",
            "match_all applies native doc number constraints",
            "db text kernel search matches projected search without stored bodies",
            "split preserves postings when text segments omit source bodies",
            "text score query exposes score top k sort profile",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_search_performance_tests = addFilteredTestRunArtifact(b, search_performance_tests);
    const search_performance_test_step = b.step("search-performance-test", "Run focused full-text scorer regression tests");
    search_performance_test_step.dependOn(&run_search_performance_tests.step);

    const search_benchmark_codec_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_benchmark_codec_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_benchmark_codec_bench_mod.addImport("antfly-zig", antfly_mod);
    const search_benchmark_codec_bench = b.addExecutable(.{
        .name = "search_benchmark_codec_bench",
        .root_module = search_benchmark_codec_bench_mod,
    });
    const install_search_benchmark_codec_bench = b.addInstallArtifact(search_benchmark_codec_bench, .{});

    const search_bench_codec_step = b.step("search-bench-codec-bench", "Build and install search_benchmark_codec_bench");
    search_bench_codec_step.dependOn(&b.addInstallArtifact(search_benchmark_codec_bench, .{}).step);

    const search_benchmark_bitpack_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_benchmark_bitpack_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_benchmark_bitpack_bench_mod.addImport("antfly-zig", antfly_mod);
    const search_benchmark_bitpack_bench = b.addExecutable(.{
        .name = "search_benchmark_bitpack_bench",
        .root_module = search_benchmark_bitpack_bench_mod,
    });
    const install_search_benchmark_bitpack_bench = b.addInstallArtifact(search_benchmark_bitpack_bench, .{});

    const search_bench_bitpack_step = b.step("search-bench-bitpack-bench", "Build and install search_benchmark_bitpack_bench");
    search_bench_bitpack_step.dependOn(&b.addInstallArtifact(search_benchmark_bitpack_bench, .{}).step);

    const search_impact_layout_analyze_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/search_impact_layout_analyze.zig"),
        .target = target,
        .optimize = optimize,
    });
    search_impact_layout_analyze_mod.addImport("antfly-zig", antfly_mod);
    const search_impact_layout_analyze = b.addExecutable(.{
        .name = "search_impact_layout_analyze",
        .root_module = search_impact_layout_analyze_mod,
    });

    const search_impact_layout_analyze_step = b.step("search-impact-layout-analyze", "Build and install search_impact_layout_analyze");
    search_impact_layout_analyze_step.dependOn(&b.addInstallArtifact(search_impact_layout_analyze, .{}).step);

    const wand_skip_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/wand_skip_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    wand_skip_bench_mod.addImport("antfly-zig", antfly_mod);
    const wand_skip_bench = b.addExecutable(.{
        .name = "wand_skip_bench",
        .root_module = wand_skip_bench_mod,
    });

    const wand_skip_bench_step = b.step("wand-skip-bench", "Build and install wand_skip_bench");
    wand_skip_bench_step.dependOn(&b.addInstallArtifact(wand_skip_bench, .{}).step);

    const search_bench_build_step = b.step("search-bench", "Build search-benchmark-game antfly-zig adapter and search codec benchmark binaries");
    search_bench_build_step.dependOn(&install_search_benchmark_index.step);
    search_bench_build_step.dependOn(&install_search_benchmark_query.step);
    search_bench_build_step.dependOn(&install_search_benchmark_codec_bench.step);
    search_bench_build_step.dependOn(&install_search_benchmark_bitpack_bench.step);

    const merge_cycle_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/merge_cycle_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    merge_cycle_mod.addImport("antfly-zig", antfly_mod);

    const merge_cycle = b.addExecutable(.{
        .name = "merge_cycle_bench",
        .root_module = merge_cycle_mod,
    });

    const merge_cycle_step = b.step("merge-cycle", "Build and install merge_cycle_bench");
    merge_cycle_step.dependOn(&b.addInstallArtifact(merge_cycle, .{}).step);

    const merge_cost_mod = b.createModule(.{
        .root_source_file = b.path("bench/full_text/merge_cost_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    merge_cost_mod.addImport("antfly-zig", antfly_mod);

    const merge_cost = b.addExecutable(.{
        .name = "merge_cost_bench",
        .root_module = merge_cost_mod,
    });

    const merge_cost_step = b.step("merge-cost", "Build and install merge_cost_bench");
    merge_cost_step.dependOn(&b.addInstallArtifact(merge_cost, .{}).step);

    const hbc_parity_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/tools/hbc_parity.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_parity_mod.addImport("antfly-zig", antfly_mod);

    const hbc_parity = b.addExecutable(.{
        .name = "hbc_parity",
        .root_module = hbc_parity_mod,
    });

    const hbc_parity_step = b.step("hbc-parity", "Build and install hbc_parity");
    hbc_parity_step.dependOn(&b.addInstallArtifact(hbc_parity, .{}).step);

    const hbc_isolate_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/tools/hbc_isolate.zig"),
        .target = target,
        .optimize = optimize,
    });
    const hbc_isolate_root_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/hbc_isolate_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    const hbc_isolate_build_options = b.addOptions();
    hbc_isolate_build_options.addOption(bool, "storage_sim_soak", false);
    hbc_isolate_build_options.addOption(bool, "with_tla", with_tla);
    hbc_isolate_build_options.addOption(bool, "link_libc", true);
    hbc_isolate_build_options.addOption(bool, "standalone_runtime_focused_test", false);
    hbc_isolate_build_options.addOption(bool, "bench_minimal_deps", true);
    hbc_isolate_root_mod.addOptions("build_options", hbc_isolate_build_options);
    hbc_isolate_root_mod.addImport("bloom", bloom_mod);
    hbc_isolate_root_mod.addImport("antfly_vector", vector_mod);
    hbc_isolate_root_mod.addImport("antfly_vectorindex", vectorindex_mod);
    hbc_isolate_root_mod.addImport("antfly_platform", platform_mod);
    hbc_isolate_root_mod.addImport("antfly_hash", hash_mod);
    antfly_imports.configureRuntimeContracts(hbc_isolate_root_mod);
    antfly_imports.storage_boundary.configureSources(hbc_isolate_root_mod, false, false);
    @import("../../../build_support/embedded/source_owner.zig").registerStorageIndependent(hbc_isolate_root_mod);
    hbc_isolate_root_mod.addImport("antfly-json", antfly_imports.json);
    hbc_isolate_root_mod.addImport("structlog", structlog_mod);
    hbc_isolate_mod.addImport("antfly_hbc_isolate_root", hbc_isolate_root_mod);

    const hbc_isolate = b.addExecutable(.{
        .name = "hbc_isolate",
        .root_module = hbc_isolate_mod,
    });

    const hbc_isolate_step = b.step("hbc-isolate", "Build and install hbc_isolate");
    hbc_isolate_step.dependOn(&b.addInstallArtifact(hbc_isolate, .{}).step);

    // HBC-only comparisons do not need the server's inference library.
    const hbc_read_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/hbc_read_main.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_read_mod.addImport("antfly-zig", hbc_isolate_root_mod);
    const hbc_read = b.addExecutable(.{ .name = "hbc_read_bench", .root_module = hbc_read_mod });
    b.step("hbc-read-bench", "Build standalone HBC build/recall benchmark").dependOn(&b.addInstallArtifact(hbc_read, .{}).step);

    const build_quality_mod = b.createModule(.{
        .root_source_file = b.path("tools/bench_build_quality.zig"),
        .target = target,
        .optimize = optimize,
    });
    build_quality_mod.addImport("antfly_hbc_isolate_root", hbc_isolate_root_mod);
    const build_quality = b.addExecutable(.{ .name = "bench_build_quality", .root_module = build_quality_mod });
    const build_quality_step = b.step("bench-build-quality", "Build bounded-bootstrap held-out recall benchmark");
    build_quality_step.dependOn(&b.addInstallArtifact(build_quality, .{}).step);

    const segments_mod = b.createModule(.{ .root_source_file = b.path("tools/bench_hbc_segments.zig"), .target = target, .optimize = optimize });
    segments_mod.addImport("antfly_hbc_isolate_root", hbc_isolate_root_mod);
    const segments = b.addExecutable(.{ .name = "bench_hbc_segments", .root_module = segments_mod });
    b.step("bench-hbc-segments", "Compare disk-backed HBC replay and streamed cosine segments").dependOn(&b.addInstallArtifact(segments, .{}).step);
    const segments_io_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = segments_mod,
        .filters = &.{"HBC geometry accepts a fresh cgroup"},
    });
    benchmark_io_test_step.dependOn(&b.addRunArtifact(segments_io_tests).step);

    const publication_mod = b.createModule(.{ .root_source_file = b.path("tools/bench_hbc_publication.zig"), .target = target, .optimize = optimize });
    publication_mod.addImport("antfly_hbc_isolate_root", hbc_isolate_root_mod);
    const publication = b.addExecutable(.{ .name = "bench_hbc_publication", .root_module = publication_mod });
    b.step("bench-hbc-publication", "Qualify native publication from a sealed HBC projection").dependOn(&b.addInstallArtifact(publication, .{}).step);

    const zstd_bench_mod = b.createModule(.{ .root_source_file = b.path("tools/bench_zstd.zig"), .target = target, .optimize = optimize });
    zstd_bench_mod.addImport("antfly_compress", options.antfly_imports.compress);
    const zstd_bench = b.addExecutable(.{ .name = "bench_zstd", .root_module = zstd_bench_mod });
    b.step("bench-zstd", "Compare bounded native Huffman lookup with standard Zstandard decoding").dependOn(&b.addInstallArtifact(zstd_bench, .{}).step);

    const spool_tests = b.addTest(.{
        .root_module = options.antfly_test_mod,
        .filters = &.{ "spooled bulk", "offline lake build configuration", "stable generation finalization", "authoritative external-vector HBC", "experimental posting checkpoint reopens", "native posting initial acceleration", "prepared posting activation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("bulk-spool-test", "Verify bounded offline HBC construction, publication and failure cleanup")
        .dependOn(&b.addRunArtifact(spool_tests).step);

    const dense_stack_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/dense_stack_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    dense_stack_bench_mod.addImport("antfly-zig", antfly_mod);
    dense_stack_bench_mod.addImport("local", antfly_mod.import_table.get("antfly_local_sources").?);
    options.antfly_imports.build_info.link(dense_stack_bench_mod);

    const dense_stack_bench = b.addExecutable(.{
        .name = "dense_stack_bench",
        .root_module = dense_stack_bench_mod,
    });

    const dense_stack_bench_step = b.step("dense-stack-bench", "Build and install dense_stack_bench");
    dense_stack_bench_step.dependOn(&b.addInstallArtifact(dense_stack_bench, .{}).step);

    const storage_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    const storage_bench_root_mod = b.createModule(.{
        .root_source_file = b.path(storage_bench_root),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureStorageBenchmark(b, storage_bench_root_mod);
    storage_bench_mod.addImport("antfly-zig", storage_bench_root_mod);
    options.antfly_imports.build_info.link(storage_bench_mod);
    storage_bench_mod.addImport("antfly_platform", platform_mod);

    const storage_bench = b.addExecutable(.{
        .name = "storage_bench",
        .root_module = storage_bench_mod,
        .max_rss = 14 * 1024 * 1024 * 1024,
    });

    storage_bench_step.dependOn(&b.addInstallArtifact(storage_bench, .{}).step);

    const filtered_vector_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = storage_bench_root_mod,
        .filters = &.{
            "built-in exact dense scorer filters metadata",
            "native exact lookup costs affect",
            "one percent native filter routes through integrated dense search exactly",
            "transient leann vectors become stubs and are re-embedded on demand",
            "production external scorers use bounded cache-first artifact batches",
            "hbc multi-bit codes refine leaf admission and survive reopen",
            "hbc route observation counts external distance timing once",
        },
    });
    b.step("filtered-vector-integration-test", "Run filtered HBC and LEANN integration regressions")
        .dependOn(&b.addRunArtifact(filtered_vector_tests).step);

    // Keep focused DB workloads in separate compile artifacts under the same
    // owner target. Combining them with the API/HBC driver made a batch-only
    // edit rebuild the entire driver; see the build measurements in BENCHMARKS.md.
    // Share the production module configuration, including generated inputs;
    // the workloads explicitly supply their own deterministic providers.
    const db_workloads = .{
        .{ "batch_bench", "bench/storage/batch_bench.zig" },
        .{ "replay_bench", "bench/storage/replay_bench.zig" },
        .{ "open_bench", "bench/storage/open_bench.zig" },
        .{ "artifact_rebuild_bench", "bench/storage/artifact_rebuild_bench.zig" },
    };
    inline for (db_workloads) |workload| {
        const module = b.createModule(.{
            .root_source_file = b.path(workload[1]),
            .target = target,
            .optimize = optimize,
        });
        module.addImport("antfly-zig", storage_bench_root_mod);
        options.antfly_imports.build_info.link(module);
        const artifact = b.addExecutable(.{
            .name = workload[0],
            .root_module = module,
            // Normalized standalone workloads measured up to 6 GiB; leave
            // headroom for compiler/platform variation in the shared scheduler.
            .max_rss = 8 * 1024 * 1024 * 1024,
        });
        storage_bench_step.dependOn(&b.addInstallArtifact(artifact, .{}).step);
    }

    const rw_lock_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/rw_lock_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    rw_lock_bench_mod.addImport("antfly-zig", antfly_mod);

    const rw_lock_bench = b.addExecutable(.{
        .name = "rw_lock_bench",
        .root_module = rw_lock_bench_mod,
    });

    const rw_lock_bench_step = b.step("rw-lock-bench", "Build and install rw_lock_bench");
    rw_lock_bench_step.dependOn(&b.addInstallArtifact(rw_lock_bench, .{}).step);

    const provisioned_warmup_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/provisioned_warmup_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    provisioned_warmup_bench_mod.addImport("antfly-zig", antfly_mod);

    const provisioned_warmup_bench = b.addExecutable(.{
        .name = "provisioned_warmup_bench",
        .root_module = provisioned_warmup_bench_mod,
    });

    const provisioned_warmup_bench_step = b.step("provisioned-warmup-bench", "Build and install provisioned_warmup_bench");
    provisioned_warmup_bench_step.dependOn(&b.addInstallArtifact(provisioned_warmup_bench, .{}).step);

    const public_query_guardrail_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/public_query_guardrail.zig"),
        .target = target,
        .optimize = optimize,
    });
    public_query_guardrail_mod.addImport("antfly-zig", antfly_mod);
    public_query_guardrail_mod.addImport("httpx", httpx_mod);
    const public_query_guardrail_build_options = b.addOptions();
    public_query_guardrail_build_options.addOption(bool, "standalone_only", false);
    public_query_guardrail_mod.addOptions("public_query_guardrail_build_options", public_query_guardrail_build_options);

    const public_query_guardrail = b.addExecutable(.{
        .name = "api_bench",
        .root_module = public_query_guardrail_mod,
    });

    const api_bench_step = b.step("antfly-api-bench", "Build and install API benchmarks");
    if (!api_bench_standalone) api_bench_step.dependOn(&b.addInstallArtifact(public_query_guardrail, .{}).step);

    // Internal stage measurements own a concrete server. The standalone driver
    // reuses the production executable and its compiled runtime kernels, so
    // it omits in-process handler code.
    const public_query_standalone_guardrail_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/public_query_guardrail.zig"),
        .target = target,
        .optimize = optimize,
    });
    public_query_standalone_guardrail_mod.addImport("antfly-zig", antfly_mod);
    public_query_standalone_guardrail_mod.addImport("httpx", httpx_mod);
    const public_query_standalone_guardrail_build_options = b.addOptions();
    public_query_standalone_guardrail_build_options.addOption(bool, "standalone_only", true);
    public_query_standalone_guardrail_mod.addOptions("public_query_guardrail_build_options", public_query_standalone_guardrail_build_options);
    const public_query_standalone_guardrail = b.addExecutable(.{
        .name = "api_standalone_bench",
        .root_module = public_query_standalone_guardrail_mod,
    });

    if (api_bench_standalone) api_bench_step.dependOn(&b.addInstallArtifact(public_query_standalone_guardrail, .{}).step);
    const raft_apply_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/raft_apply_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    raft_apply_bench_mod.addImport("antfly-zig", antfly_mod);
    raft_apply_bench_mod.addImport("raft_engine", raft_engine_mod);

    const raft_apply_bench = b.addExecutable(.{
        .name = "raft_apply_bench",
        .root_module = raft_apply_bench_mod,
    });

    const raft_apply_bench_step = b.step("raft-apply-bench", "Build and install raft_apply_bench");
    raft_apply_bench_step.dependOn(&b.addInstallArtifact(raft_apply_bench, .{}).step);

    const managed_host_wal_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/storage/managed_host_wal_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    managed_host_wal_bench_mod.addImport("antfly-zig", antfly_mod);
    managed_host_wal_bench_mod.addImport("raft_engine", raft_engine_mod);

    const managed_host_wal_bench = b.addExecutable(.{
        .name = "managed_host_wal_bench",
        .root_module = managed_host_wal_bench_mod,
    });

    const managed_host_wal_bench_step = b.step("managed-host-wal-bench", "Build and install managed_host_wal_bench");
    managed_host_wal_bench_step.dependOn(&b.addInstallArtifact(managed_host_wal_bench, .{}).step);

    const dense_profile_summary = b.addExecutable(.{
        .name = "dense_profile_summary",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/vectors/dense_profile_summary.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });

    const dense_profile_summary_step = b.step("dense-profile-summary", "Build and install dense_profile_summary");
    dense_profile_summary_step.dependOn(&b.addInstallArtifact(dense_profile_summary, .{}).step);

    const sparse_split_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/sparse_split_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    sparse_split_bench_mod.addImport("antfly-zig", antfly_mod);

    const sparse_split_bench = b.addExecutable(.{
        .name = "sparse_split_bench",
        .root_module = sparse_split_bench_mod,
    });

    const sparse_split_bench_step = b.step("sparse-split-bench", "Build and install sparse_split_bench");
    sparse_split_bench_step.dependOn(&b.addInstallArtifact(sparse_split_bench, .{}).step);

    const rabitq_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/rabitq_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    rabitq_bench_mod.addImport("antfly-zig", antfly_mod);
    rabitq_bench_mod.addImport("antfly_vector", vector_mod);

    const rabitq_bench = b.addExecutable(.{
        .name = "rabitq_bench",
        .root_module = rabitq_bench_mod,
    });

    const rabitq_bench_step = b.step("rabitq-bench", "Build and install rabitq_bench");
    rabitq_bench_step.dependOn(&b.addInstallArtifact(rabitq_bench, .{}).step);

    const recall_harness_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/recall_harness.zig"),
        .target = target,
        .optimize = optimize,
    });
    recall_harness_mod.addImport("antfly-zig", antfly_mod);

    const recall_harness = b.addExecutable(.{
        .name = "recall_harness",
        .root_module = recall_harness_mod,
    });

    const recall_harness_step = b.step("recall-harness", "Build and install recall_harness");
    recall_harness_step.dependOn(&b.addInstallArtifact(recall_harness, .{}).step);

    const hbc_nyt_recall_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/hbc_nyt_recall.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_nyt_recall_mod.addImport("antfly-zig", antfly_mod);
    const hbc_nyt_recall = b.addExecutable(.{
        .name = "hbc_nyt_recall",
        .root_module = hbc_nyt_recall_mod,
    });
    const hbc_nyt_recall_step = b.step("hbc-nyt-recall", "Build and install hbc_nyt_recall (HBC recall vs candidate heap size)");
    hbc_nyt_recall_step.dependOn(&b.addInstallArtifact(hbc_nyt_recall, .{}).step);

    // Allow full CI to compile this ReleaseFast executable alongside the
    // release-scale regressions, then reuse the cached artifact for the recall
    // phase instead of paying its compile cost on the recall critical path.

    // Recall datasets are hash-pinned in testdata/vectorsets.manifest.json and
    // fetched into the shared conformance fixture cache instead of living in
    // every checkout. -Dconformance-fetch=false makes missing files fail.
    const vectorsets_dir = b.pathJoin(&.{ options.conformance_fixtures, "antfly-vectorsets" });
    const fetch_vectorsets = b.addSystemCommand(&.{"python3"});
    fetch_vectorsets.setName("fetch hash-pinned recall vectorsets");
    fetch_vectorsets.addFileArg2(b.path("tools/fetch_vectorsets.py"), .{ .make_absolute = true });
    fetch_vectorsets.addArg("--manifest");
    fetch_vectorsets.addFileArg2(b.path("testdata/vectorsets.manifest.json"), .{ .make_absolute = true });
    fetch_vectorsets.addArgs(&.{ "--dest", vectorsets_dir });
    if (!options.conformance_fetch) fetch_vectorsets.addArg("--no-fetch");
    // Re-verify the cache on every run; hashing 140 MB is cheap and keeps a
    // corrupted or partially deleted cache from passing.
    fetch_vectorsets.has_side_effects = true;
    fetch_vectorsets.stdio = .inherit;

    // RaBitQ parity lives in lib/vector, whose ordinary test binary is filtered
    // to cancellation checks; run it here against the same datasets.
    const quantizer_recall_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "vector-quantizer-recall-test",
        .root_module = vector_mod,
        .filters = &.{"RaBitQuantizer recall matches Go fixture subset"},
    });

    const run_recall_checks = b.addSystemCommand(&.{"python3"});
    run_recall_checks.setName("run storage, quantizer, and per-metric recall checks concurrently");
    run_recall_checks.addFileArg2(b.path("tools/run_recall_checks.py"), .{ .make_absolute = true });
    run_recall_checks.addArg("--test-executable");
    run_recall_checks.addArtifactArg2(compiled_recall_tests, .{ .make_absolute = true });
    run_recall_checks.addArg("--quantizer-test-executable");
    run_recall_checks.addArtifactArg2(quantizer_recall_tests, .{ .make_absolute = true });
    run_recall_checks.addArg("--harness-executable");
    run_recall_checks.addArtifactArg2(recall_harness, .{ .make_absolute = true });
    run_recall_checks.addArgs(&.{ "--dataset-dir", vectorsets_dir });
    run_recall_checks.has_side_effects = true;
    run_recall_checks.step.dependOn(&fetch_vectorsets.step);
    run_recall_checks.stdio = .inherit;
    run_recall_checks.step.max_rss = 12 * 1024 * 1024 * 1024;
    const recall_ci_test_step = b.step(
        "antfly-recall-conformance",
        "Fetch hash-pinned vectorsets and run storage, quantizer, and per-metric recall checks",
    );
    recall_ci_test_step.dependOn(&run_recall_checks.step);
    // Deprecated name kept so in-flight scripts and branches keep working.

    return .{
        .recall_ci_test_step = recall_ci_test_step,
        .quepaxa_vopr_test_step = quepaxa_vopr_test_step,
    };
}

fn makeStorageBenchModule(
    b: *std.Build,
    root: []const u8,
    optimize: std.lang.Optimize,
    options: *std.Build.Step.Options,
    imports: AntflyRootImports,
) *std.Build.Module {
    const module = makeStorageModule(b, root, imports.platform_target, optimize, options, imports.platform, imports.hash);
    imports.configureRuntimeContracts(module);
    module.addImport("antfly_credentials", imports.credentials);
    // WAL recovery can load a keyring through the shared storage sources.
    module.addImport("antfly-json", imports.json);
    imports.storage_boundary.configureSources(module, false, false);
    module.addImport("bloom", imports.bloom);
    return module;
}
