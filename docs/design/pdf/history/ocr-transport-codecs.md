# Lossless page transport qualification

Keep PNG as the default for PDF OCR. Encoding exact lossless WebP can preserve a full-resolution scan under an 8 MiB transport limit, but its scratch usage and encode time vary substantially. An optional bounded encoder would need admission for its workspace as well as the retained output, reader capability discovery, and cancellation. This benchmark uses libwebp only in the opt-in executable.

## Same-raster measurements

Apple Silicon, one process per encoder, five sequential encodes of the same RGBA buffer. Times are median wall milliseconds per encode, including output allocation. Peak RSS is the maximum for the whole process. Each pair uses the same 150 DPI Antfly page raster. The EFTA00000830 test uses PDF-declared sampling and the other pages use automatic sampling.

| Page | PNG bytes | WebP bytes | PNG ms | WebP ms | PNG / WebP peak MiB |
|---|---:|---:|---:|---:|---:|
| Simple text fixture | 12,454 | 236 | 20.82 | 9.13 | 10.5 / 29.3 |
| Scanned table fixture | 1,416 | 436 | 0.16 | 0.37 | 2.5 / 5.3 |
| Two-line scanned fixture | 127,283 | 61,096 | 16.48 | 89.98 | 6.9 / 35.1 |
| EFTA00000830 | 691,924 | 694,068 | 64.26 | 803.95 | 14.0 / 112.6 |
| EFTA00003387 | 14,980,981 | 7,779,616 | 546.44 | 2,808.07 | 100.2 / 236.6 |

Across 23 scans selected because PNG exceeded the limit, standard-effort lossless WebP fit 20. Decoding to RGBA yielded identical bytes for all 23 pairs. This subset measures recovery potential. The table measures encoder cost in isolation. Neither measures sustained corpus indexing throughput.

### Where WebP spends the time

A second experiment varied only libwebp 1.6.0's method on the same RGBA input. Lossless and exact remained enabled, with quality 75 and a single encoder thread. Entries are encoded bytes and median milliseconds. EFTA00000830 used five encodes per method and EFTA00003387 used three.

| Page | WebP method 0 | WebP method 1 | WebP method 4 |
|---|---:|---:|---:|
| EFTA00000830 | 766,216 / 145 | 667,914 / 870 | 694,068 / 768 |
| EFTA00003387 | 8,641,582 / 847 | 7,803,952 / 2,552 | 7,779,616 / 2,674 |

On EFTA00000830 the PNG control in this run took 60 ms. A separate 3-second sampling profile of method 4 showed the hottest encoder routines collecting color-transform statistics, filling the backward-reference hash chain, and evaluating entropy costs. Antfly's PNG encoder streams rows with filter zero into Deflate. Both were timed in memory, without rendering, networking, or inference. Lower effort reduced encoding time, but method 0 exceeded the 8,388,608-byte ceiling on EFTA00003387. Method 1 fit on that page. The choice of effort can determine whether the full-resolution page is usable.

## Reproduction

Install libwebp with pkg-config metadata available. From the Zig workspace build the two opt-in tools. The example uses the checked-in scanned table. Substitute a representative PDF and pass the width and height from the sampling report to the encoder.

```sh
zig build lib-pdf-bench ocr-encode-bench
zig-out/bin/lib-pdf-bench sampling-report lib/pdf/testdata/scanned_table_fixture.pdf 150 1 /tmp/table
ffmpeg -v error -i /tmp/table-auto.png -pix_fmt rgba -f rawvideo /tmp/table.rgba
zig-out/bin/ocr-encode-bench png 134 100 /tmp/table.rgba 5
zig-out/bin/ocr-encode-bench webp 134 100 /tmp/table.rgba 5
zig-out/bin/ocr-encode-bench webp 134 100 /tmp/table.rgba 5 0
```

Each line reports codec, encoded bytes, and elapsed nanoseconds. The raw input is loaded once before timing. Use `/usr/bin/time -l` on macOS or `/usr/bin/time -v` on Linux for peak process residency. The optional final WebP argument selects method 0–6 and defaults to 4. All methods preserve transparent RGB exactly. PDF painting, disk reads, and inference are outside the timed loop. [WebP encoder options](https://developers.google.com/speed/webp/docs/cwebp)
