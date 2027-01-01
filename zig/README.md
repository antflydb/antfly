# antfly-zig

`antfly-zig` is the Zig monorepo for AntflyDB and the inference
runtime. The repository contains product packages, shared libraries, benchmark
harnesses, compatibility suites, and Python end-to-end tests that exercise the
same checked-in source tree.

## Reusing local build outputs

With Zig 0.17.0 on macOS and Linux, plain `zig build` automatically
maintains its own local cache in both `zig/` and `zig/pkg/inference/`.
The [build graph](build_support/antfly/cache_records.zig) records completed
compilations. The next build processes those records before compiling.
For example, after building revision A and then B, the next build can
retire A. Each cache has its own index and budget.

The memory-bounded launcher (`make -C zig build`, `make -C zig test`, or
`python3 tools/run_bounded_zig_build.py -- build <step>`) continues to
collect immediately after a successful build. Both paths share
`.zig-cache/antfly-outputs-v9.json`. Older index versions are ignored.
A cache hit can bring an existing output under management when its manifest
is unique.

The recorder identifies symbolic paths by their Zig base and subpath,
so an SDK include path no longer excludes the target or its dependents.

Each compiler step has its own retention profile. It includes target and
linker settings, test filters on that step, the modules it imports, and
the profiles of linked dependencies. It preserves the order of include,
library and runtime search paths, framework settings, and per-file and
grouped C compiler flags. Switching frame-pointer settings or changing
`-Dblas-root` on a target that uses it keeps both binaries reusable.
Changing a filter on an unrelated test leaves the executable's profile
unchanged.

Generated options and inline module sources distinguish build variants.
For file, directory and untracked path options, the profile includes the
option name, tracking mode and source path.
When `addCopyFile` copies different sources to the same destination, the
recorder keeps a binary for each source path. Editing a file in place
replaces the previous binary for that path. Copies of generated options and
inline modules retain their original configuration even through multiple
copies or renames.
The recorder treats top-level `[32]u8` options ending in `_digest` as source
fingerprints. Their values still trigger Zig rebuilds, and the new output
replaces the previous revision within that profile. Job counts, memory
reservations and summary verbosity don't split profiles.

The graph skips ambiguous profiles and steps that don't emit binaries.
Each tracked step records its output directory and compiler inputs, including
on cache hits. If a library compiles before a later step fails, its record
survives in the local cache.
Failed and overlapping launcher builds contribute their observed inputs.
Only a successful rebuild of the same target replaces that input list. A
superseded output keeps its dependencies while another consumer still
needs it, even when the dependencies appear only in the build graph.
When several profiles share an output, each keeps its own pending inputs.
Reusing the output replaces only that profile’s inputs. Cleanup removes consumers before their inputs and
skips dependency cycles. It saves dependencies from manifests in the index
before unlinking them so an interrupted cleanup can safely retry.
Each index update includes the IDs of the journals it consumed. A retry
can discard those journals without replaying superseded observations.
The next update drops IDs for journals that have already been removed.

Existing v9 indexes remain readable. Pending inputs without a recorded
profile stay protected until the output retires. Older indexes that stored
only output IDs can recover inputs from manifests or later builds.

The wrapper holds a shared lock while Zig runs. After a successful exit it
needs exclusive access to merge the records and retire superseded outputs.
If another invocation publishes records during the build, the wrapper keeps
both versions until an uncontested build establishes which one to reuse.
It checks for other active builds with `scripts/cache_gc_activity.sh` and
uses `zig cache-cat` to check changed manifests for additional consumers.
It retains shared inputs until all consumers release them and invalidates
stale link manifests before deleting their files so a revert can rebuild.
After partial cache cleanup, a missing consumer stops retaining its inputs
only when its output directory and manifest are both gone. A dangling
symlink or an inconclusive filesystem check keeps the inputs protected.

**Direct builds and concurrency**

Zig 0.17 can run several requested targets at once. A single shared step
runs before compilation so finishing one target cannot trigger deletion
while another is running. It uses Python 3.9+ and the repository’s process
activity check, excluding only its own Maker process. It skips cleanup if
it cannot verify the cache is private and idle. Watch and server modes
skip collection. Use `-Drecord-compiler-outputs=false` to omit the steps.

Each successful compiler step publishes a record under
`antfly-direct-v9-<pid>` in the local cache, even if a later test fails.
A failed compile never publishes a replacement. An interrupted record is
ignored. The next uncontested build consumes the records. The launcher
also consumes preceding direct records when switching between workflows.

Both paths accept a private cache inside this worktree selected with
`--cache-dir` or `ZIG_LOCAL_CACHE_DIR`. They keep the index in that cache.
They skip redirected paths, other worktrees and disposable `zig-local`
caches. If the selected global directory exactly matches the private local
directory, direct collection skips the mixed cache. The launcher puts
global entries under its `global/` child.
It leaves separate global caches and `zig-out` alone.

**Unmanaged compiler outputs**

When processing compiler records, the collector reports
managed and unmanaged allocated bytes before cleanup and the bytes retired.
These counts cover flat object directories with compiler artifacts and
exclude multiply linked files. Filesystem compression or shared blocks can
make the change in free space smaller.

The default unmanaged budget is 8192 MiB per local cache. Override it with
`ANTFLY_ZIG_UNMANAGED_MIB`. Zero requests all eligible historical outputs.
This is a soft limit. Current profiles, pending graph dependencies, manifest
inputs, multiply owned outputs and recently modified files stay protected.
A sweep selects up to 256 of the oldest unreferenced directories containing
a Zig `_zcu.o` or `_zcu.obj` marker. The directory, files and any owning
manifest must have been unchanged for 30 minutes. The launcher rechecks
the selected files and invalidates their manifests before removal.
It skips symlinks, shared files and nested directories. A large cache can
take several builds to drain, and unrelated files can keep it above budget.

After establishing a baseline, preview a rebuild with
`ANTFLY_ZIG_CACHE_GC=dry-run make -C zig build`. Preview leaves the index
unchanged. Use `ANTFLY_ZIG_CACHE_GC=0` to disable collection. For other
artifacts, preview the broader cleanup from the repository
root with `make gc DRY_RUN=1`.

## Evented enrichment executor

Linux enrichment can use `EventedExecutor.io()` for fiber concurrency, timers,
cancellation, and positional file I/O. The backend must be initialized and used
on the same OS thread. Its allocation stays at a stable address until `deinit`;
complete or cancel tasks before teardown. Production transports and LSM I/O
continue to use Threaded because upstream Evented networking is incomplete.

Run `zig build evented-enrichment-test` on native Linux to validate scheduling,
cancellation, file I/O, and teardown. This gate requires working io_uring,
including `SINGLE_ISSUER` (Linux 6.0+) and a seccomp policy allowing its syscalls;
backend initialization reports unsupported kernels or denied syscalls as errors.
The ordinary Raft suite skips this optional backend test when io_uring is
denied or unavailable; the dedicated gate remains strict. On other operating
systems the test checks the unsupported-backend result.

`lib/platform/src/io_uring_compat.zig` is the MIT-licensed Zig 0.17.0
`std/Io/Uring.zig` with the release vtable repaired: remove obsolete process-path
entries, add inherited directory/file descriptor hooks, and import `std` by
module name. The upstream source checksum is recorded in the file. Recheck and
remove this compatibility copy when upgrading to a release with a working backend.

## Repository Layout

```text
pkg/
  antfly/            AntflyDB server, API, metadata, storage, search, raft
  antfly-client/     Zig client package
  grepaf/       Native local regex and decision-based source search CLI
  antfly-embedded/   Embedded Antfly package and WASM smoke surface
  inference/         Inference runtime, OpenAPI server, tools, web UI
  inference-client/  Zig inference client package

lib/
  audio/             Shared audio decode and PCM boundary
  image/             Shared image decode/encode/preprocess boundary
  raft/              Reusable raft library
  httpx/             HTTP client/server helpers
  objectstore/       Object storage abstraction
  openapi/           OpenAPI code generator
  vectorindex/       Vector search primitives
  ...                Other shared Zig libraries used by pkg/*

bench/
  full_text/         Full-text indexing/query/codec benchmarks
  graph/             Graph-pattern latency and demand-working-set benchmarks
  storage/           LSM, WAL, replay, open, and storage-path benches
  vectors/           Dense, HBC, RaBitQ, recall, and sparse vector benches
  baselines/         Checked benchmark baseline JSONL outputs

e2e/
  antfly/            Antfly product-level pytest suite
  inference/         Inference product-level pytest suite

compat/              Shared compatibility corpus and Go comparison harnesses
specs/               Formal specifications and model-checking inputs
scripts/             Repository tooling scripts
tools/               Developer tools
testdata/            Shared checked-in fixture data
```

Root-level Markdown files are design and operating notes for active AntflyDB
areas. Library-specific design docs live next to their libraries, for example
`lib/image/IMAGE.md` and `lib/audio/AUDIO.md`. Inference-specific design docs
currently live under `pkg/inference/`.

## Build Requirements

- Zig `0.17.0` (the official release pinned by CI and container builds).
- Supported native toolchain hosts include macOS 15+ and Linux 5.10+.
  Zig 0.17 raises the macOS standard-library minimum from 13 to 15; the
  macOS packaging workflow already uses a macOS 15 runner.
- `uv` for Python e2e suites and repository helper scripts.
- Optional native runtime dependencies for some inference features, such as
  FFmpeg, CUDA, or Metal. The build detects available local support and
  exposes flags such as `-Dmetal=...` and `-Dcuda=...`. ONNX models run on
  Antfly's own ONNX implementation and need no external runtime.

The [0.17 release notes](https://ziglang.org/download/0.17.0/release-notes.html)
also describe changes that can compile successfully while changing behavior:

- Array/vector `@bitCast` now uses logical bits independently of host byte
  order. Binary encoders must not combine array bitcasts with `nativeToLittle`
  or `nativeToBig`; use explicit `std.mem.writeInt` byte order, or logical
  bitcasts with `@byteSwap` for big-endian output. Protobuf and HBC key tests
  evaluate real encoders at compile time so cross-compilation checks bytes too.
- Stack-first allocations use the release's `std.heap.BufferFirstAllocator`
  with caller-owned, aligned buffers. The release notes call this redesigned
  API `StackFallbackAllocator`.
- Configure-time macOS SDK discovery through `xcrun` poisons the configuration
  cache so switching Xcode cannot silently retain a previous SDK path.
- LLVM loop vectorization remains disabled in 0.17. Keep explicit SIMD kernels
  and benchmark inference performance before attributing changes to the upgrade.
- Incremental compilation with `-fincremental --watch` is an optional Linux
  x86_64 development workflow. Release/qualification builds retain their
  existing compiler and linker settings.

## Common Builds

```sh
zig build
make test
zig build antfly
./zig-out/bin/antfly --help
```

Native builds include the local model runtime by default. To build a server
and C library for remote inference or caller-supplied vectors, run from `zig/`

```sh
python3 tools/run_bounded_zig_build.py -- build antfly capi -Dlocal-inference=false
```

This omits the local engine and its worker. Set `inference.api_url` to use
a separate Antfly inference service. Storage, distributed roles, search,
remote providers and caller-supplied vectors remain available. Local
`antfly inference` commands and C API inference handles require the default
build. Standalone rejects embedded model flags and configured preloads
before opening storage, and ignores the local engine's JIT environment
setting. The option applies to native products, independently of the WASM
bundle and standalone inference package.

With Zig 0.17.0, use `-Dstrip=true -j6` for the remote-only Debug server
on Apple Silicon or x86-64 GNU/Linux. On Linux, also pass `-Dcpu=baseline`.
The bounded wrapper permits overlapping storage compiles when the memory
budget allows. See [compiler reservations](COMPILATION.md#stripped-remote-only-builds).

The inference runtime also has a package-local build file. From the repository root, use the
delegated root steps when possible:

```sh
zig build inference-run
zig build inference-test
zig build inference-wasm
zig build inference-bench-linalg
zig build inference-bench-audio
```

For package-local inference work:

```sh
cd pkg/inference
zig build -Dshared-lib-root=../..
zig build test -Dshared-lib-root=../..
```

## Tests

Large allocation-heavy lake fixtures use `CheckedTestAllocator`: ownership,
poisoning, write-after-free and leak checks stay enabled without capturing a
stack for each successful allocation. Set `ANTFLY_TEST_ALLOCATOR_TRACES=1` to
rerun with full allocation traces, and `ANTFLY_TEST_TIMINGS=1` to print per-test
setup, body and cleanup times. For example, from `zig/`:

```sh
ANTFLY_TEST_ALLOCATOR_TRACES=1 ZIG_GLOBAL_CACHE_DIR=.zig-cache/global \
  ~/bin/zig build lake-integration-test \
  -Dtest-filter='external lake native ordered indexes spill real Parquet' -j1
```


The default Zig test target runs unit, simulation, chaos, and checked recall
coverage:

```sh
make test
```

Focused targets are useful while iterating:

```sh
make unit-test
zig build antfly-storage-db-test
zig build antfly-storage-test
zig build antfly-metadata-test
zig build lib-image-test
zig build antfly-audio-test
zig build raft-vopr-test
zig build inference-test
```

Build with the official [Zig 0.17.0 release](https://ziglang.org/download/0.17.0/release-notes.html).
The Make targets run aggregate tests with Zig’s scheduler and an
RSS budget of 80% of the detected cgroup or host memory. Set
`ANTFLY_ZIG_MAX_RSS` to an explicit byte count when a smaller local budget is
needed. From the repository root, use `make zig-test` or `make zig-unit-test`.
Use `-Dtest-filter="pattern"` for compile-time selection; arguments after `--`
are forwarded to the selected executable or runtime test runner.

Native binaries, benchmarks, and tests omit debug information and error return
traces by default in all release modes (`safe`, `fast`, and `small`). Debug builds
retain both. Safe builds still perform runtime safety checks.
Use `-Dstrip=false` to profile an optimized build or `-Dstrip=true` to strip
a Debug build. The top-level optimization mode sets the default for the whole
native build graph so shared modules and their consumers agree on error tracing.
For WASM debugging, use `-Dwasm-strip=false` for the embedded bundle or
`-Dserverless-debug=true` for the serverless host. Inference WASM retains
debug information unless you explicitly pass `-Dstrip=true`.

Linux unit CI uses `-Dunit-test-cache-release=true` (also supported for local macOS runs) to release each completed
test artifact after every selected test run and inventory reader has exited.
This retains Debug checks and symbols while bounding retained disk usage by
live consumers. Use it only with the combined `zig build unit-test` invocation and a private
cache named `zig-local`. This option requires a disposable compiler cache; retire its
outputs and manifests together before any subsequent build invocation. Local
unit builds keep their reusable cache by default. `tools/report_test_cache.py`
reports retained objects, archives, and executables after the unit phase.

Use `antfly_platform.allocator.checkAllAllocationFailures` for allocation-failure
enumeration. It retains leak and OOM checking while disabling backing-allocator
remaps, which can otherwise make allocation counts vary between iterations.

Native API and model fixtures use `integration_test.zig` or
`*_integration_test.zig`: they exercise mounted services or model pipelines
in-process through Zig test targets. Model benchmark programs use `_bench.zig`,
and codec corpus programs use `_runner.zig`. The Python E2E suites exercise the
built executables and are split by product:

```sh
scripts/ci/zig-antfly-e2e-pytest.sh e2e/antfly
uv run --project e2e/inference pytest -q e2e/inference
```

The Antfly runner uses up to four pytest workers, schedules historically slow
independent tests first, and keeps shared fixtures on one worker. Antfly process
and cluster work has a separate concurrency budget of two. Set
`ANTFLY_E2E_WORKERS` and `ANTFLY_E2E_PROCESS_SLOTS` to tune those limits, or set
`ANTFLY_E2E_WORKERS=1` for a sequential debugging run. Test duration history is
stored under `e2e/antfly/.pytest_cache` locally and in the ARC cache in CI.
Session-scoped process fixtures retain their process slot for the lifetime of
the worker; transient function- and module-scoped fixtures release theirs after
their queued work completes.
The scheduler infers process ownership and fixture scope for the standard E2E
fixtures. Custom fixtures can place
`@e2e_resource("antfly_process")` from `e2e_scheduler` immediately below
`@pytest.fixture`; the fixture's effective scope determines its isolation
boundary, including indirect parametrization scope overrides. Package-scoped
fixtures stay on one worker for their package, while a session-scoped fixture
automatically retains a process slot for the worker's lifetime. Inferred
session identities are fixture-definition-specific; add
`lifetime="session", identity="shared_runtime"` on wrapper fixtures that share a
longer-lived process. Tests that launch a process directly can use
`@pytest.mark.e2e_resource("antfly_process")`. Tests with unusual sharing
requirements can use
`@pytest.mark.e2e_isolation("test")` or `@pytest.mark.e2e_isolation("module")`.

Some e2e tests start local binaries from `zig-out/bin`; build the relevant
binary first when running those tests directly:

```sh
zig build antfly
(cd pkg/inference && zig build -Dshared-lib-root=../..)
```

Model-backed inference tests may require local model fixtures or environment
configuration. The suite keeps those tests skippable when the required assets
are not present.

## Benchmarks

Artifact targets build and install into `zig-out/bin`. Run binaries directly,
so a comparison can build once and execute several workloads:

```sh
zig build antfly-graph-bench antfly-storage-bench -Doptimize=fast
./zig-out/bin/antfly-graph-bench pattern --mode exact --fanout 10000 --target-degree 100000
./zig-out/bin/antfly-graph-bench pattern --mode generic --fanout 10000 --target-degree 100000
```

[BENCHMARKS.md](BENCHMARKS.md) lists binaries, previous smoke/stress arguments,
and the DB query matrix. Conformance fixture setup is documented in
[TESTING.md](TESTING.md).

Run each graph-pattern mode in a fresh process. The JSON output reports p50,
p95, and p99 latency and query-allocation high-water marks. Process RSS is an
OS high-water mark; use `--warmup 0 --samples 1` for a cold-query RSS comparison.

The [`bench/full_text/search-benchmark-game/engines`](bench/full_text/search-benchmark-game/engines)
directory holds adapters for the external `search-benchmark-game` harness:
`antfly-zig` delegates to the root `search-bench` step, and `tantivy-kernel` is
the Tantivy comparison engine. See [the full-text benchmark](bench/full_text/BENCHMARK.md).

### Stable sorting and JSON decoding

Use `common/stable_sort.zig` in embedded code or
`@import("antfly_local_sources").common_stable_sort` in server code when
equal keys must retain input order. Debug shares the rotation code and uses
up to 512 elements of stack scratch, capped at 32 KiB unless a single element
is larger. Large merges can move O(n log² n) elements over the whole sort.
Other modes alias `std.mem.sort`.

Use `@import("antfly-json").records` for typed server and embedded reads.
Debug shares field lookup for ordinary structs of up to 255 fields.
Small value-tree conversions (fewer than eight fields), custom parse hooks,
tuples and unsupported layouts use standard decoding. Other modes use
`std.json` directly. Dynamic `std.json.Value` trees and scalar reads can use
the standard parser directly. The standalone WAL-only WebAssembly host
keeps its two standard reads to avoid a new build dependency.

Generated HTTP body parsers use `antfly-json.openApi` in all modes. It
checks schema metadata before using the shared reader and delegates
unsupported schemas to the standard parser. Change the module configuration
in `build_support/openapi.zig` and regenerate the checked-in sources together.

Run `python3 tools/measure_json_wire.py HEAD --operation collections --rounds 31`
from this directory. Use `--operation structures` for stable sort and placement
maps. Use `--operation cache-wire` for three borrowed-pointer maps and five
replication envelopes. It checks the removed entries and the hash of the
serialized bytes against standard map and writer implementations. Compare paired timings and stripped size separately. Some controls
use the same implementation in both binaries, so a small nonzero difference
can reflect code placement or measurement variability.

### PDF-only iteration

Build the native PDF machinery without the Antfly server or storage kernel:

```sh
zig build lib-pdf-bench -Dpdf-optimize=debug -j1
./zig-out/bin/lib-pdf-bench dump-text input.pdf output.txt
zig build lib-pdf-test -Doptimize=debug -j1
```

`dump-text` writes native UTF-8 text using the same page-text/region extraction API
as the production document pipeline, without OCR or server postprocessing. It
propagates page extraction errors rather than silently skipping failed pages.
Create the output directory first.

The isolated executable defaults to `fast`; use `-Dpdf-optimize=debug`
for short edit/build/debug cycles, and omit it for optimized benchmark runs.
`--prefix /path/to/run` installs a separate `bin/lib-pdf-bench` so baseline and
candidate executables can be retained independently. Also use a separate
`--cache-dir /path/to/cache` for each source revision, especially with cloned
worktrees: a separate install prefix does not isolate Zig's cached build graph.
Antfly's Circus `benchmarks/ParseBench-harness/text_content_driver.py` scores this
command's output against upstream content rules without running an Antfly server.

## Generated Code

OpenAPI-generated Zig sources and Snowball-generated Zig stemmers are checked
in where they are part of normal builds. Regeneration is wired through build
steps and scripts rather than ad-hoc editing. Keep generated output, caches,
downloaded models, and local runtime state out of commits unless the repository
explicitly tracks them.

Common generated/local-output directories include:

```text
zig-out/
.zig-cache/
.zig-global-cache/
.pytest_cache/
e2e/*/.venv/
pkg/inference/.debug/
```

## Development Notes

- Prefer adding shared, reusable code under `lib/` and product-specific code
  under `pkg/antfly` or `pkg/inference`.
- Keep package and library README files local when they explain how to use that
  component directly.
- Keep long-lived design docs near the subsystem they describe. Move stale
  planning docs into current design/status docs instead of adding more
  top-level files.
- Preserve build step names when moving benchmark or test sources; scripts and
  compatibility harnesses depend on those names.

### Index and artifact maintenance

Maintenance commands use the normal server URL and credentials. Work stays with
its server-side owner; these commands never open the server's DB files.

```sh
antfly index maintenance issues --table docs --index embeddings
antfly index maintenance repair --table docs --index embeddings
antfly index maintenance rebuild --table docs --index embeddings
antfly index maintenance status --table docs --index embeddings
antfly index maintenance pause --table docs --index embeddings --repair-id 17
antfly index maintenance resume --table docs --index embeddings --repair-id 17

antfly index maintenance refresh --table docs --index graph --metric rank
antfly index maintenance rebuild --table docs --index graph --metric rank
antfly index maintenance pause --table docs --index graph --metric rank
antfly index maintenance resume --table docs --index graph --metric rank

antfly artifact maintenance issues --table docs --limit 50
antfly artifact maintenance repair --table docs --limit 50
```

Index/artifact `repair` and index `rebuild` create a durable table repair job and
advance its first bounded pass. Use the returned job ID with `maintenance status`,
`maintenance advance`, or `maintenance cancel`, together with `--table` and
`--job`. Job IDs already identify their resource; additional resource filters
are rejected. `--once` instead runs one bounded repair pass; `--cursor` continues
artifact or index repair pages. Index rebuild explicitly forces a replacement
generation.
Index `pause`, `resume`, and `cancel` start durable control jobs. The server
advances them across all table groups, including after restart; `--repair-id`
fences every pass against a newer attempt. `--once` runs a bounded control pass;
continue its `next_cursor` with `--cursor` and optionally `--limit`. Cancelling a
control job stops its remaining work; it does not reverse controls already
applied. Control-job creation uses `/repair/control-jobs`, so older servers
reject it instead of mistaking it for ordinary repair. Graph actions require
`--metric` and use the
existing graph-index lifecycle API. Graph `delete` clears materialization and
disables automatic maintenance; it does not drop the index configuration.
`index maintenance status` returns the index status, including its graph metrics.

Artifact `reprocess` and its existing `job` commands retain their reprocessing
semantics. Repair commands use the shared table repair API and job store.

The former `graph-metric-maintenance` and hidden worker commands are removed
from the product binary. Worker launch, injected time, and lease/crash controls
live in the process integration fixture; they are not operator commands.

## CLI and library builds

`zig build antfly` installs the public `antfly` executable and dashboard assets.
Use `antfly lite` for local files and `antfly inference` for model operations.
`zig build libantfly` installs the in-process database/inference library, header,
and pkg-config metadata; `zig build release` builds both surfaces. The independent
`zig build --build-file embedded.build.zig libantfly` composition needs no server
implementations. All first-party code uses Apache-2.0.

The inference package can still compile `antfly-inference-dev` for backend
qualification and benchmark scripts. This direct-command development tool is
not a public CLI or a release archive product. End-user instructions use `antfly`.
Model-specific measurement commands live only there, as
`antfly-inference-dev <architecture> <subcommand> --model <dir>` (for example
`inkling2 generate`, `gliner extract`, `gpt pack`). `-Ddev-architectures=a,b`
builds it with only those architecture families, which compiles one model's
code instead of all of them; tests and other artifacts ignore the option.
