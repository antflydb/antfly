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
| 1 × 1024 × 1024 | 9 / 8 (1.15×) | 8 / 8 (1.11×) | 8 / 7 (1.04×) |
| 1 × 4096 × 1024 | 8 / 7 (1.08×) | 8 / 8 (1.11×) | 7 / 7 (0.99×) |
| 4 × 1024 × 1024 | 30 / 10 (2.87×) | 31 / 11 (2.96×) | 28 / 10 (2.64×) |
| 8 × 1024 × 1024 | 33 / 21 (1.58×) | 23 / 18 (1.24×) | 26 / 18 (1.47×) |
| 16 × 1024 × 1024 | 56 / 40 (1.40×) | 42 / 34 (1.21×) | 52 / 35 (1.48×) |
| 16 × 4096 × 1024 | 47 / 37 (1.27×) | 39 / 34 (1.14×) | 52 / 35 (1.48×) |
| 64 × 1024 × 1024 | 106 / 86 (1.22×) | 92 / 83 (1.11×) | 105 / 84 (1.25×) |
| 100 × 4096 × 1024 | 112 / 99 (1.14×) | 104 / 96 (1.08×) | 116 / 96 (1.21×) |
| 100 × 1024 × 4096 | 120 / 104 (1.16×) | 106 / 97 (1.10×) | 117 / 97 (1.20×) |
| 100 × 1024 × 1024 | 122 / 105 (1.16×) | 110 / 99 (1.11×) | 115 / 98 (1.17×) |
| 230 × 4096 × 1024 | 130 / 124 (1.05×) | 127 / 121 (1.05×) | 132 / 123 (1.07×) |
| 230 × 1024 × 4096 | 133 / 124 (1.07×) | 127 / 122 (1.04×) | 132 / 123 (1.08×) |
| 230 × 1024 × 1024 | 131 / 123 (1.07×) | 127 / 123 (1.03×) | 133 / 121 (1.09×) |
| 750 × 4096 × 1024 | 141 / 139 (1.01×) | 138 / 139 (1.00×) | 140 / 139 (1.00×) |
| 750 × 1024 × 4096 | 142 / 140 (1.01×) | 140 / 140 (1.00×) | 141 / 139 (1.02×) |
| 512 × 512 × 512 | 146 / 139 (1.05×) | 144 / 132 (1.09×) | 145 / 132 (1.10×) |
| 1024 × 1024 × 1024 | 146 / 143 (1.02×) | 144 / 146 (0.99×) | 144 / 142 (1.01×) |
| 2048 × 2048 × 2048 | 144 / 148 (0.97×) | 140 / 142 (0.99×) | 138 / 148 (0.93×) |

4 cores. Rows 1–8 are medians of 6 runs with one process per library and
path; larger shapes are the best of 3 alternating Zig-only and
OpenBLAS-only processes.

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 26 / 28 (0.93×) | 30 / 25 (1.23×) | 36 / 29 (1.24×) |
| 1 × 4096 × 1024 | 33 / 29 (1.16×) | 34 / 26 (1.29×) | 36 / 28 (1.29×) |
| 4 × 1024 × 1024 | 76 / 38 (2.00×) | 109 / 33 (3.33×) | 103 / 34 (2.98×) |
| 8 × 1024 × 1024 | 84 / 70 (1.19×) | 149 / 63 (2.36×) | 98 / 62 (1.57×) |
| 16 × 1024 × 1024 | 195 / 114 (1.72×) | 181 / 108 (1.67×) | 178 / 110 (1.61×) |
| 16 × 4096 × 1024 | 196 / 153 (1.28×) | 156 / 129 (1.21×) | 206 / 130 (1.58×) |
| 64 × 1024 × 1024 | 380 / 270 (1.41×) | 333 / 242 (1.38×) | 352 / 261 (1.35×) |
| 100 × 4096 × 1024 | 437 / 314 (1.39×) | 412 / 317 (1.30×) | 417 / 330 (1.26×) |
| 100 × 1024 × 4096 | 416 / 343 (1.21×) | 374 / 327 (1.14×) | 416 / 335 (1.24×) |
| 100 × 1024 × 1024 | 411 / 328 (1.26×) | 388 / 323 (1.20×) | 402 / 322 (1.25×) |
| 230 × 4096 × 1024 | 482 / 400 (1.20×) | 490 / 392 (1.25×) | 489 / 394 (1.24×) |
| 230 × 1024 × 4096 | 486 / 380 (1.28×) | 464 / 388 (1.20×) | 486 / 369 (1.32×) |
| 230 × 1024 × 1024 | 480 / 372 (1.29×) | 471 / 369 (1.28×) | 482 / 366 (1.32×) |
| 750 × 4096 × 1024 | 548 / 525 (1.04×) | 523 / 526 (0.99×) | 547 / 513 (1.07×) |
| 750 × 1024 × 4096 | 527 / 485 (1.09×) | 520 / 482 (1.08×) | 527 / 494 (1.07×) |
| 512 × 512 × 512 | 471 / 421 (1.12×) | 482 / 407 (1.18×) | 480 / 425 (1.13×) |
| 1024 × 1024 × 1024 | 501 / 513 (0.98×) | 523 / 499 (1.05×) | 512 / 506 (1.01×) |
| 2048 × 2048 × 2048 | 551 / 553 (1.00×) | 558 / 552 (1.01×) | 563 / 556 (1.01×) |

4 cores, 1–8 rows, B streamed from DRAM (1 GiB rotation), medians of 6:

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 17 / 16 (1.08×) | 20 / 20 (1.01×) | 22 / 19 (1.16×) |
| 1 × 4096 × 1024 | 21 / 20 (1.07×) | 23 / 21 (1.08×) | 19 / 20 (0.94×) |
| 4 × 1024 × 1024 | 58 / 26 (2.18×) | 81 / 28 (2.88×) | 80 / 29 (2.76×) |
| 8 × 1024 × 1024 | 68 / 54 (1.25×) | 110 / 57 (1.94×) | 77 / 57 (1.35×) |

Spinning against dispatch through `Io.Group` (`ANTFLY_INFERENCE_SPIN_US=0`),
Zig GF/s at 1–8 rows, 4 cores, measured before the prefetch and `beta`
changes. Plain `A·B` at 4–8 rows is within this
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

- **2048³ on one core (0.93–0.99×)** and **1024³ `A·B` on 4 cores
  (0.98×)** are within this host's run-to-run noise but have not been
  ahead consistently.
- **One row on 4 cores** moves between 0.93× and 1.29× from run to run.
  Cache-resident results depend on which copy of B the previous path left
  warm. With B from DRAM, every path is at 0.94–1.16×.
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
- **Parakeet TDT and CTC f32:** transcripts identical on 73/73 clips before
  and after the `beta` and prefetch changes. Peak memory is unchanged. Wall
  time for the 73 clips went from 49.0 to 36.6 s (TDT) and from 46.0 to
  32.2 s (CTC), against 55.4 s for PyTorch (TDT). These runs were not
  paired, so part of the difference may be host load.
- **New test:** `beta = 0` over a C of NaNs, on the A·Bᵀ, q4_0 panel and
  f32/f16 prepacked routes, at full row tiles and at three rows.
