# Native CPU Backend

## Goal

Make the native CPU path portable by default:

- builds and runs without `libopenblas` installed
- shares pure Zig kernels with WASM where practical
- uses system BLAS only as optional acceleration

The public/backend name is `native`. System BLAS remains an optional acceleration layer underneath it.

## Why

Today two concerns are coupled:

1. whether the native CPU backend exists
2. whether the build can link a system BLAS implementation

That makes Linux and cross-platform builds more fragile than they need to be. The code already contains pure Zig SIMD/scalar fallbacks for the hot GEMM entry points, so the right move is to make the portable CPU backend always available and treat OpenBLAS/Accelerate as an optimization layer.

## Status

- Native CPU backend availability is decoupled from system BLAS linkage.
- `-Dblas=auto|linked|off` controls native CPU BLAS acceleration.
- Linux x86-64 and Arm64 GNU builds prefer runtime-loaded OpenBLAS when installed, with native fallback.
- Native builds report the `native` backend explicitly.
- Backend identity stays `native`.
- Shared pure Zig kernels live in `lib/linalg` and are reused by native and WASM.
- Optional system BLAS roots on non-macOS have explicit build/docs support.
- CLI/help/version surfaces describe native vs system BLAS cleanly.

## Design

### Availability decoupled from acceleration

Native builds always expose the CPU fallback backend.

- `build_options.enable_native` means the portable CPU backend is available.
- `build_options.enable_system_blas` controls whether `cblas`/Accelerate is imported and linked.

### Shared kernel layer

`lib/linalg/src/mod.zig` is the shared pure Zig linear algebra module for:

- `sgemm`
- `sgemmTransA`
- `sgemmTransB`
- simple normalization/reduction helpers where reuse is clean

`src/backends/native.zig` is a thin dispatch layer:

- use system BLAS when available
- otherwise call the shared Zig kernels

WASM calls the same shared kernels directly where that reduces duplication.

### Backend surface

The public backend surface is consistent across:

- backend enums
- backend selection logic
- CLI choices
- server version reporting
- docs

### Optional system BLAS configuration

Linux x86-64 and Arm64 GNU builds enable optional runtime OpenBLAS by default. Install
`libopenblas0-pthread` on Debian/Ubuntu to accelerate native inference. The
official amd64 and arm64 `zig/Dockerfile.runtime` images includes it. The executable has
no required OpenBLAS dependency and still starts and runs native kernels when
the library is absent. Mac Accelerate and portable musl builds are unchanged.

Build policy (shared by the root and standalone inference builds):

| Option | Behavior |
| --- | --- |
| `-Dblas=auto` (default) | Keep macOS Accelerate linkage; permit optional runtime OpenBLAS on Linux x86-64 and Arm64 GNU when `ANTFLY_INFERENCE_BLAS` asks for it; use native kernels otherwise. An explicit `-Dblas-root` selects link-time BLAS, preserving existing behavior. |
| `-Dblas=linked` | Require link-time system BLAS: Accelerate on macOS, OpenBLAS elsewhere. Requires a native build with libc. |
| `-Dblas=off` | Disable both link-time BLAS and runtime loading; use native kernels. |

`-Dblas-root=/path` supplies include/library/runtime search paths for linked
OpenBLAS. It does not override `-Dblas=off`.

The deprecated `-Dsystem-blas` and `-Druntime-openblas` flags remain accepted
when `-Dblas` is absent, with their previous independent meanings. In particular,
`-Dsystem-blas=false` disables linkage but still permits runtime loading by
default; use `-Dblas=off` to disable both. Do not combine either deprecated flag
with `-Dblas`: the build rejects that ambiguous configuration.

Runtime controls for optional loading (read once on first native matrix operation):

- `ANTFLY_INFERENCE_BLAS=off` (default): use the native kernels and never load
  OpenBLAS. They match or beat OpenBLAS on the shapes inference runs, and
  OpenBLAS keeps its threads spinning between calls, taking cores from storage
  and query work; see `docs/design/inference/cpu-gemm-vs-openblas.md`. `auto`
  prefers compatible OpenBLAS and otherwise uses the native kernels;
  `openblas` requires it and fails explicitly if unavailable.
- `ANTFLY_INFERENCE_SPIN_US` sets how long native GEMM workers spin for the
  next kernel before parking (default 100). Waking a parked thread costs
  30-160 us on virtualized hosts, as much as a single-row GEMM. `0` disables
  the spinning workers and dispatches through the caller's runtime instead.
- `ANTFLY_OPENBLAS_LIBRARY=/absolute/path/libopenblas.so.0` selects a custom
  library. Otherwise the system loader searches for `libopenblas.so.0`.
- `OPENBLAS_NUM_THREADS` requests the BLAS thread count. The default is two,
  clamped to the existing native CPU budget (affinity, cgroup quota, maximum
  eight workers, and `ANTFLY_INFERENCE_CPU_THREADS`). Explicit requests are
  also clamped to that budget. The selected count is logged once.

The runtime path supports LP64 pthread OpenBLAS. It rejects ILP64, OpenMP,
sequential, and incomplete libraries before calling GEMM, using native fallback
in `auto` mode. It initializes the library once and retains it for process
lifetime. OpenBLAS thread settings are process-wide; configure them before
starting inference. These controls do not change explicitly linked BLAS builds.

Run `python3 zig/tools/verify_runtime_openblas.py` from the repository root to
check loading, fallback, thread limits, and numerical behavior on either supported
Linux architecture. Fixture builds stay under the checkout’s `.zig-cache` and
are removed on exit. Add `--openblas-library /path/to/libopenblas.so.0` to test
an installed library too.

### Explicit link-time BLAS

Non-macOS native acceleration is configured with:

- `-Dblas-root=/path`
- `-Dblas=linked`

This configures include/library/runtime search paths for the linked BLAS library only.

## Constraints

- Do not regress WASM portability.
- Do not make the native CPU backend depend on an external inference runtime; ONNX models run on the native ONNX importer.
- Prefer narrow, verified refactors over a one-shot rename across the whole tree.

## Quantized GGUF Dispatch Policy

Quantized GGUF weights use direct native kernels by default. The native backend
dispatches quantized linear, pair, and triple operations through the shared
quantized kernel dispatcher, which selects the prepared activation/panel route
for the current format and shape.

Dense dequant+SGEMM remains an explicit rollout and benchmark path:

- `ANTFLY_QUANT_DEQUANT_SGEMM=1` enables the supported-format dense dequant
  path.
- `ANTFLY_QUANT_DEQUANT_SGEMM_CACHE_BYTES` bounds the persistent f32 cache.
- `ANTFLY_QUANT_DEQUANT_CACHE=0` disables the persistent dense cache.
- `ANTFLY_QUANT_DEQUANT_SGEMM_SCRATCH=1` enables transient dense scratch for
  benchmark/debug runs.

Cache denial falls back to the direct quant kernel instead of silently
materializing transient f32 weights. Low-level per-format force knobs exist in
code for kernel development and benchmark sweeps, but they are not part of the
normal native backend configuration. Production paths should rely on dispatcher
defaults and the bounded dequant controls above.

Quantized direct kernels use the persistent native worker pool by default. Use
`ANTFLY_QUANT_PARALLEL=0` for single-threaded debugging,
`ANTFLY_QUANT_PARALLEL_WORKERS` to cap worker count, and
`ANTFLY_QUANT_PARALLEL_DEBUG=1` to print dispatch decisions.

## Notes

- macOS can keep using `Accelerate` by default when system BLAS acceleration is enabled.
- On non-macOS, `-Dblas=linked` links OpenBLAS, and `-Dblas-root=/path` points the build at an explicit OpenBLAS-style install with `include/` and `lib/`.
- Performance work belongs after the portability boundary is correct.

## CPU reader and transcription execution

`antfly inference read MODEL_DIR IMAGE --backend native` supports both
encoder-decoder readers and generator-backed readers such as LightOnOCR-3.
Generator-backed reads use the same resident executor, output-completion checks,
and resource admission as HTTP `/read`, without starting an HTTP server. The
`--prompt`, `--max-tokens`, `--warmup-iters`, `--measure-iters`, and `--json-timing`
options also apply. Encoder-decoder-only `--cache-dtype` overrides are rejected
for generator-backed readers. Benchmark output identifies the executor and
whether encoder-decoder kernel telemetry is available; unavailable counters
must not be treated as proof of a generation optimization being disabled.

Whisper's transient model workspace is separately charged to the process
resource manager. The document's 512 MiB allocation ceiling still bounds its
source, metadata and transcript output; it does not cap encoder/decoder tensor
workspace. An admitted model does not imply that every execution fits: process
memory refusal remains an admission error and should be retried after capacity
is available.

For Arm CPU comparisons, use a GNU executable and a compatible LP64 pthread
OpenBLAS. An Arm64 portable musl executable cannot dynamically load GNU
OpenBLAS. Record the library's version/selected CPU kernel, CPU affinity,
thread count, peak memory, model revision, and output correctness. Arm64
OpenBLAS support alone does not establish that a package uses SVE: the library
build and its runtime dispatch determine that, independently of Antfly.
