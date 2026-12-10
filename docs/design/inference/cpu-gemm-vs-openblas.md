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
- The panel export is now `antfly_x86_sgemm_panels` /
  `antfly_x86_avx512_sgemm_panels`, taking a `Layout` instead of a
  prepacked flag.

## Method

- Both libraries run in one process on the same buffers and alternate per
  trial (best of 5). Each shape cycles through enough distinct B matrices
  for 192 MiB, which is less than this host's L3, so these are
  cache-resident timings.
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

4 cores:

| m × n × k | A·B | A·Bᵀ | A·Bᵀ prepacked |
| --- | --- | --- | --- |
| 1 × 1024 × 1024 | 11 / 23 (0.46×) | 17 / 37 (0.45×) | 15 / 38 (0.38×) |
| 1 × 4096 × 1024 | 20 / 24 (0.86×) | 22 / 24 (0.92×) | 20 / 25 (0.82×) |
| 4 × 1024 × 1024 | 36 / 25 (1.46×) | 50 / 30 (1.69×) | 44 / 30 (1.49×) |
| 8 × 1024 × 1024 | 44 / 51 (0.86×) | 66 / 54 (1.23×) | 66 / 58 (1.13×) |
| 16 × 1024 × 1024 | 109 / 79 (1.38×) | 96 / 92 (1.04×) | 106 / 87 (1.22×) |
| 16 × 4096 × 1024 | 114 / 92 (1.24×) | 97 / 108 (0.90×) | 100 / 105 (0.95×) |
| 64 × 1024 × 1024 | 225 / 222 (1.01×) | 180 / 216 (0.83×) | 208 / 215 (0.96×) |
| 100 × 4096 × 1024 | 266 / 263 (1.01×) | 289 / 284 (1.02×) | 269 / 230 (1.17×) |
| 100 × 1024 × 4096 | 259 / 238 (1.09×) | 235 / 259 (0.91×) | 254 / 262 (0.97×) |
| 100 × 1024 × 1024 | 253 / 254 (1.00×) | 232 / 257 (0.90×) | 302 / 259 (1.16×) |
| 230 × 4096 × 1024 | 310 / 284 (1.09×) | 285 / 310 (0.92×) | 383 / 295 (1.30×) |
| 230 × 1024 × 4096 | 413 / 304 (1.36×) | 371 / 313 (1.18×) | 410 / 323 (1.27×) |
| 230 × 1024 × 1024 | 326 / 287 (1.13×) | 269 / 265 (1.02×) | 298 / 293 (1.02×) |
| 750 × 4096 × 1024 | 342 / 364 (0.94×) | 341 / 432 (0.79×) | 430 / 438 (0.98×) |
| 750 × 1024 × 4096 | 409 / 355 (1.15×) | 445 / 387 (1.15×) | 366 / 419 (0.87×) |
| 512 × 512 × 512 | 296 / 348 (0.85×) | 314 / 321 (0.98×) | 287 / 304 (0.95×) |
| 1024 × 1024 × 1024 | 381 / 423 (0.90×) | 369 / 388 (0.95×) | 420 / 418 (1.00×) |
| 2048 × 2048 × 2048 | 454 / 381 (1.19×) | 424 / 454 (0.93×) | 467 / 481 (0.97×) |

Before these changes, `sgemm` on one core measured 11–13 GF/s from 100 rows
up (0.10–0.17× OpenBLAS). Prepacked weights measured 3.1–3.8 GF/s at one row
on 1 and 4 cores (0.5× and 0.15–0.44×). `sgemmTransB` at 8 rows on 4 cores
measured 0.60–0.74×.

## Open gaps

- **One row on 4 cores (0.4–0.9×).** This is dispatch cost. Four empty
  jobs take 26 µs through `pool.dispatchJobsIo` and 130 µs through the
  Sync pool (`dispatchJobs`). A 1024 × 1024 single-row product takes about
  80 µs on 4 cores, and OpenBLAS's threads spin between calls. Closing
  this needs a cheaper hand-off, such as spin-then-park GEMM workers. That
  trades idle CPU for latency and is a runtime policy decision.
- **750+ rows and large square shapes on 4 cores (0.8–1.0×).** Workers split
  output columns only, so each one reads all of A per block of B. Splitting
  rows as well, or blocking A for L2, is the likely fix.
- **`sgemm` at 8 rows on 4 cores (0.86×).** Two four-row groups stream B
  twice.
- The runtime OpenBLAS loader (`backends/openblas.zig`, policy `auto`) still
  takes every `backends/native.sgemm*` call when `libopenblas.so.0` is
  present. Whether to route by shape instead is a separate policy change.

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
- Comparing the two libraries in one process on 4 cores: OpenBLAS spinning
  halved the Zig results that followed it (see Method).

## Validation

- **linalg tests:** all 88 pass with `ANTFLY_INFERENCE_X86_KERNEL=avx512`,
  `avx2` and `portable`. New tests:
  - `sgemm` panel and few-row routes against a direct product, at tail rows
    and columns and unaligned column splits.
  - Few-row transposed tiles against f64.
  - Prepacked few-row groups against the decoded panel result.
- **Parakeet TDT and CTC f32:** transcripts identical on 73/73 clips. Peak
  memory is unchanged.
