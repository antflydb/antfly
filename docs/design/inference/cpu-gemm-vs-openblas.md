# CPU f32 GEMM against OpenBLAS

Qualification of `zig/lib/linalg` single-precision GEMM against OpenBLAS
0.3.34 (`SkylakeX` kernel) on a 4-core AVX-512 Xeon at 2.1 GHz with a
260 MiB L3. Three routes are measured: `sgemm` (`C = A·B`, B stored
`[k, n]`), `sgemmTransB` (`C = A·Bᵀ`, B stored `[n, k]`), and
`sgemmTransBPrepacked` (B already in prepacked column groups). OpenBLAS runs
`cblas_sgemm` with the matching transpose flag, and `cblas_sgemv` for one
row, which is how numpy routes a single-row product.

## Changes

- `sgemm` packs B into column panels and reuses the transposed route's panel
  kernel (`packed_gemm.panelColumns` with `Layout.k_by_n`) from 16 rows on
  AVX2 hosts. Before this, it streamed B rows with stride `n` for every
  6-row tile and ran the AVX2 object even on AVX-512 hosts: 11–13 GF/s on
  one core, 0.1–0.4× OpenBLAS.
- `sgemm` below 16 rows (`gemm.sgemmFewRowsColumns`) adds four rows of B into
  each output vector per pass and splits output columns across workers.
- `sgemmTransB` below a register tile keeps `R × C` independent accumulator
  chains (`transBFewRows`) instead of one chain per column. Few-row column
  workers make one call per worker, not one per row, so B streams once.
  Every output is still one dot product with the same operations, so
  results stay bit-identical to the row route.
- Prepacked weights below a register tile (`prepackedFewRows`) stream each
  column group once against up to four rows. The panel tile computed `mr`
  rows and discarded all but one. Even and odd steps of k accumulate
  separately, so these sums differ from the panel tile in rounding only.
- Panel calls whose B is at least 1 MiB of f32 are threaded even below the
  flop threshold, as the transposed few-row route already was.
- GEMM workers spin between kernels (`pool.dispatchKernelJobs`). Waking a
  parked thread on this host costs 30–160 µs, as much as a whole single-row
  product, and decode issues those back to back. The workers spin for
  `ANTFLY_INFERENCE_SPIN_US` (default 100) after each job, then park. One
  caller owns them at a time; a concurrent or nested caller uses its Io or
  the Sync pool. Jobs now start within about 1 µs of dispatch; through
  `Io.Group` they started 50–90 µs late.
- The runtime OpenBLAS loader defaults to off (`ANTFLY_INFERENCE_BLAS=off`).
  `auto` and `openblas` still load it on request.
- `PanelTile` takes the target's register count. AVX2, AVX-512, wasm and
  baseline x86 keep their tiles; Neon moves from 4 × 2 to 6 × 4 sums.
- The panel export is now `antfly_x86_sgemm_panels` /
  `antfly_x86_avx512_sgemm_panels`, taking a `Layout` instead of a
  prepacked flag, and `beta`.
- Panel GEMMs apply `beta` inside the kernel. With `beta == 0`, the first
  block of k stores its sums, so C is neither cleared nor read. Other values
  scale each worker's own columns. Before this, the caller cleared all of C
  on one thread before dispatch: 1 MiB at 512³ and 4 MiB at 1024³, while
  three workers waited. In paired runs this took 512³ from 0.77–0.88× to
  1.09–1.17× OpenBLAS, 1024³ from 0.83–0.93× to 1.01–1.04×, and one
  prepacked row up by 1.2×.
- The few-row kernels prefetch in software:
  - `sgemmFewRowsColumns` (A·B) prefetches 8 rows of B ahead, since each row
    starts a new page: 1.14–1.29× at 1–8 rows.
  - `transBFewRows` (A·Bᵀ) prefetches the next column tile's rows into L2
    while the current tile computes: 1.08–1.5× at 1–8 rows on weights
    streamed from DRAM.
  - `prepackedRowGroup` prefetches its column group 32 steps of k ahead:
    1.07–1.7× at 1–8 rows.

## Method

- Both libraries run in one process on the same buffers and alternate per
  trial (best of 3–5). Each shape cycles through enough distinct B matrices
  for 192 MiB, which is less than this host's L3. With the prepacked copies
  the working set is larger than L3, so which buffer is warm depended on run
  order: OpenBLAS ran the identical GEMV at 32 or 43 GF/s depending only on
  which path came first. Few-row shapes are therefore also measured with a
  1 GiB rotation (`BUDGET_MB=1024`), one process per library and path, so
  both libraries stream B from DRAM.
- **1 core:** the process is pinned with `taskset -c 0`, OpenBLAS is set to
  1 thread, and Zig runs without an `Io`.
- **4 cores:** OpenBLAS worker threads keep spinning after a call and slowed
  whichever library ran next by up to 2× in one process. So Zig-only and
  OpenBLAS-only processes alternate three times, and the table keeps the
  best of each. Repeat runs still vary by about ±10%.

## Results

GF/s, Zig / OpenBLAS (ratio). The prepacked column compares against
OpenBLAS `A·Bᵀ`.

1 core:

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 6 / 6 (1.02×) | 5 / 5 (1.00×) | 6 / 5 (1.06×) |
| 1 × 4096 × 1024 | 6 / 6 (1.05×) | 6 / 6 (1.02×) | 6 / 6 (0.89×) |
| 4 × 1024 × 1024 | 21 / 7 (3.07×) | 17 / 7 (2.24×) | 14 / 8 (1.78×) |
| 8 × 1024 × 1024 | 25 / 16 (1.60×) | 21 / 16 (1.38×) | 21 / 15 (1.44×) |
| 16 × 1024 × 1024 | 37 / 22 (1.70×) | 31 / 29 (1.08×) | 34 / 28 (1.21×) |
| 16 × 4096 × 1024 | 34 / 24 (1.41×) | 31 / 29 (1.07×) | 37 / 28 (1.35×) |
| 64 × 1024 × 1024 | 92 / 61 (1.51×) | 79 / 71 (1.11×) | 87 / 70 (1.25×) |
| 100 × 4096 × 1024 | 96 / 82 (1.17×) | 75 / 74 (1.02×) | 82 / 57 (1.43×) |
| 100 × 1024 × 4096 | 105 / 77 (1.37×) | 84 / 78 (1.07×) | 98 / 76 (1.29×) |
| 100 × 1024 × 1024 | 106 / 76 (1.39×) | 93 / 80 (1.15×) | 96 / 80 (1.20×) |
| 230 × 4096 × 1024 | 112 / 103 (1.09×) | 106 / 106 (1.00×) | 114 / 106 (1.08×) |
| 230 × 1024 × 4096 | 105 / 101 (1.04×) | 108 / 104 (1.04×) | 114 / 103 (1.10×) |
| 230 × 1024 × 1024 | 118 / 100 (1.18×) | 104 / 105 (0.98×) | 118 / 102 (1.16×) |
| 750 × 4096 × 1024 | 120 / 121 (0.99×) | 118 / 121 (0.97×) | 124 / 124 (1.00×) |
| 750 × 1024 × 4096 | 124 / 118 (1.05×) | 121 / 110 (1.09×) | 114 / 116 (0.99×) |
| 512 × 512 × 512 | 127 / 116 (1.09×) | 127 / 116 (1.10×) | 120 / 112 (1.07×) |
| 1024 × 1024 × 1024 | 127 / 122 (1.05×) | 117 / 118 (0.99×) | 127 / 124 (1.03×) |
| 2048 × 2048 × 2048 | 120 / 125 (0.96×) | 116 / 125 (0.92×) | 121 / 127 (0.96×) |

4 cores, with spinning GEMM workers:

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 16 / 18 (0.92×) | 28 / 26 (1.08×) | 22 / 26 (0.85×) |
| 1 × 4096 × 1024 | 22 / 21 (1.05×) | 23 / 22 (1.04×) | 22 / 22 (1.04×) |
| 4 × 1024 × 1024 | 25 / 25 (1.02×) | 67 / 28 (2.44×) | 53 / 28 (1.87×) |
| 8 × 1024 × 1024 | 34 / 45 (0.75×) | 84 / 48 (1.74×) | 77 / 48 (1.61×) |
| 16 × 1024 × 1024 | 117 / 85 (1.37×) | 104 / 97 (1.08×) | 103 / 99 (1.04×) |
| 16 × 4096 × 1024 | 131 / 83 (1.58×) | 108 / 75 (1.44×) | 127 / 92 (1.38×) |
| 64 × 1024 × 1024 | 239 / 171 (1.40×) | 203 / 169 (1.20×) | 218 / 166 (1.32×) |
| 100 × 4096 × 1024 | 290 / 206 (1.40×) | 256 / 268 (0.95×) | 253 / 230 (1.10×) |
| 100 × 1024 × 4096 | 244 / 208 (1.18×) | 240 / 225 (1.07×) | 276 / 233 (1.19×) |
| 100 × 1024 × 1024 | 276 / 237 (1.16×) | 248 / 242 (1.02×) | 281 / 237 (1.18×) |
| 230 × 4096 × 1024 | 325 / 267 (1.22×) | 297 / 273 (1.09×) | 295 / 278 (1.06×) |
| 230 × 1024 × 4096 | 294 / 272 (1.08×) | 302 / 304 (0.99×) | 365 / 266 (1.37×) |
| 230 × 1024 × 1024 | 280 / 271 (1.03×) | 272 / 276 (0.99×) | 290 / 261 (1.11×) |
| 750 × 4096 × 1024 | 404 / 335 (1.21×) | 330 / 318 (1.04×) | 306 / 327 (0.94×) |
| 750 × 1024 × 4096 | 422 / 382 (1.10×) | 350 / 371 (0.94×) | 370 / 319 (1.16×) |
| 512 × 512 × 512 | 256 / 309 (0.83×) | 247 / 275 (0.90×) | 245 / 277 (0.89×) |
| 1024 × 1024 × 1024 | 352 / 352 (1.00×) | 329 / 393 (0.84×) | 356 / 355 (1.00×) |
| 2048 × 2048 × 2048 | 377 / 373 (1.01×) | 441 / 457 (0.96×) | 427 / 379 (1.13×) |

Spinning against dispatch through `Io.Group` (`ANTFLY_INFERENCE_SPIN_US=0`),
Zig GF/s at 1–8 rows, 4 cores. Plain `A·B` at 4–8 rows is within this
host's noise; repeat runs moved it by up to 70%.

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 10 → 16 | 16 → 28 | 16 → 22 |
| 1 × 4096 × 1024 | 20 → 22 | 20 → 23 | 19 → 22 |
| 4 × 1024 × 1024 | 30 → 25 | 48 → 67 | 39 → 53 |
| 8 × 1024 × 1024 | 39 → 34 | 56 → 84 | 54 → 77 |

Before these changes, `sgemm` on one core measured 11–13 GF/s from 100 rows
up (0.10–0.17× OpenBLAS). Prepacked weights measured 3.1–3.8 GF/s at one row
on 1 and 4 cores (0.5× and 0.15–0.44×). `sgemmTransB` at 8 rows on 4 cores
measured 0.60–0.74×.

## Open gaps

- **512³ and 1024³ `A·Bᵀ` on 4 cores (0.83–0.90×).** Workers split output
  columns only, so each one reads all of A per block of B, and 512 columns
  leave each of four workers a single 128-column block. Splitting rows as
  well, or blocking A for L2, is the likely fix.
- **`sgemm` at 8 rows on 4 cores (0.75×).** Two four-row groups stream B
  twice. One eight-row group was rejected (below).
- **One prepacked row at 1024 × 1024 on 4 cores (0.85×).**
- The Neon tile and every Arm block size are unmeasured. Qualify them with
  `zig build build-linalg-blas` and `install-linalg-tests
  -Dtarget=aarch64-linux-gnu` on an Arm host.

## Plan: generated SVE, SME and AMX kernels

One kernel source, many targets. `packed_gemm.zig` already compiles once per
x86 target (`x86_avx2.zig`, `x86_avx512.zig`) with the register tile chosen at
compile time from `PanelTile(lanes, registers)`. The plan extends that
descriptor and the per-target object list. It does not add a second
generator, which `ops/AGENTS.md` forbids.

1. **Descriptor.** Grow `PanelTile` into a target record:
   - lanes and register count;
   - how A reaches the FMA: a scalar broadcast, or an indexed-lane FMA
     (Neon `fmla v.4s, v.4s, v.s[i]` lets one A vector feed four rows);
   - accumulator form: vector FMA, or an outer-product tile (SME ZA, AMX);
   - `depth` and `block_columns`, which follow L1/L2 size, not registers.

   Every object instantiates the same kernels from its record.
2. **AArch64 dispatch.** Mirror `x86.zig`:
   - kernels `neon` (baseline, built in), `sve` and `sme`;
   - detection through `getauxval(AT_HWCAP/AT_HWCAP2)` on Linux and
     `hw.optional.arm.FEAT_SME` on macOS;
   - an override in `ANTFLY_INFERENCE_ARM_KERNEL`, like
     `ANTFLY_INFERENCE_X86_KERNEL`.
3. **Neon (this PR).** The tile is now 6 × 4 vectors: 24 of the 32 q
   registers hold sums. It was 4 × 2, which used 8. The Arm sweep below
   still has to confirm the tile and the block sizes.
4. **SVE.** Zig vectors have a fixed width, and SVE's width is set by the
   hardware. So the plan builds one object per vector length:
   - 256-bit for Graviton3, which doubles Neon's lanes;
   - 512-bit for A64FX.

   The object is chosen at run time from the length the hardware reports
   (`cntw`). On 128-bit SVE (Graviton4, Grace) f32 GEMM gains little over
   Neon, so those hosts keep the Neon tile. First check whether LLVM lowers
   fixed `@Vector` code to SVE for a pinned length. If it does not, the
   kernel body becomes an assembly template generated from the record.
5. **SME** (Apple M4 and later, upcoming Arm server cores). The kernel runs
   outer products (`FMOPA`) into the four f32 ZA tiles, in streaming mode
   for a whole packed block. It needs:
   - A packed as k-major `mr` panels, alongside the existing B column groups;
   - generated inline-assembly bodies for `smstart`/`smstop`, tile
     zero/load/store and the k loop. Streaming mode cannot run Neon code,
     so packing stays outside it.

   On Apple silicon this is expected to be the largest step for f32.
6. **AMX** (Sapphire Rapids and later). AMX tiles take bf16 and int8, plus
   fp16 on Granite Rapids, but not f32. So AMX serves:
   - f16/bf16 prepacked weights and the q8 routes;
   - f32 work only through an opt-in mode that converts A to bf16, since
     that changes numerics.

   It needs Linux `arch_prctl(ARCH_REQ_XCOMP_PERM)` once per process, and
   tile configuration per kernel.
7. **Validation.** Each object runs the linalg suite under its kernel
   override against f64 references, as the x86 objects do today. qemu-user
   covers SVE and SME correctness in CI. Qualification sweeps append to this
   report from real hosts: Graviton3 (SVE-256), Graviton4 or Grace (Neon),
   Apple M4 (SME) and Sapphire Rapids (AMX). Each sweep compares against
   OpenBLAS, with Accelerate added on macOS.

Order: the Neon sweep, then the AArch64 dispatch scaffold with SME, then
SVE-256, then AMX bf16 as an opt-in.

## Rejected prototypes

- Software prefetch eight k-steps ahead with `locality = 0` in the prepacked
  few-row kernel: one row fell from 0.91× to 0.49× OpenBLAS.
- Exact panel-tile summation order in the prepacked few-row kernel (one
  accumulator chain per vector): 0.85–0.95× at one row, against 0.97–1.03×
  with separate even and odd chains in paired runs.
- Running calls below the threading threshold on one thread instead of
  spinning workers: one row runs 2–4× faster on 4 threads than on one,
  because bandwidth scales with cores.
- Depth 512 with 128-column B blocks (also 512 × 256 and 384 × 256):
  geometric mean 1.00× of the current 256 × 256 on 1 and 4 cores over 16–2048
  rows, with single shapes moving ±20% either way.
- One eight-row group in `sgemmFewRowsColumns` on AVX-512, two k steps per
  pass: 1.31× at 8 rows on one core but 0.64× on four (median of 8
  alternating runs), so it was not kept.
- Comparing the two libraries in one process on 4 cores: OpenBLAS spinning
  halved the Zig results that followed it (see Method).
- At 512³ and 1024³ on 4 cores, paired against the kernel without them (each
  quarter-sized job alone runs at the full single-core rate, 141 GF/s):
  - splitting rows as well as columns across workers: 0.92–1.05×;
  - packing each 6-row tile of A before its panels: 0.73–1.07×;
  - prefetching the next tile of A: 0.91–1.05×;
  - prefetching a tile's C rows before its k loop: 0.92–1.05×;
  - pinning each spinning worker to one CPU: 0.92–1.04×.
- One prepacked row:
  - two column groups streamed together: 0.79–0.91×;
  - split-k halves: 0.93×;
  - prefetch distances of 8, 16 or 64 steps, or into L2 only: each lost at
    some row count to 32 steps into L1.

## Validation

- **linalg tests:** all 90 pass with `ANTFLY_INFERENCE_X86_KERNEL=avx512`,
  `avx2` and `portable`. They and `build-linalg-blas` cross-compile for
  `aarch64-linux-gnu`, which found a 4-lane compile error (also on wasm)
  now fixed; they have not run on Arm. The wasm32 module builds. New tests:
  - The spinning pool runs every job once across bursts, parks and busy
    fallbacks.
  - `sgemm` panel and few-row routes against a direct product, at tail rows
    and columns and unaligned column splits.
  - Few-row transposed tiles against f64.
  - Prepacked few-row groups against the decoded panel result.
- **Parakeet TDT and CTC f32:** transcripts identical on 73/73 clips. Peak
  memory is unchanged.
