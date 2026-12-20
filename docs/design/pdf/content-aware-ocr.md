# Content-aware PDF OCR

Set `ocr.content_aware` to true on an automatic PDF reader. Omit the field to preserve the previous producer and catalog requirements. The feature changes the extraction recipe, so qualify a separate artifact before replacing a serving generation.

```json
{
  "ocr": {
    "mode": "auto",
    "content_aware": true,
    "reader": {"provider": "antfly", "model": "lightonai/LightOnOCR-3-0.8B"}
  }
}
```

## Decision and evidence

Native extraction still runs first. A page whose only trigger is `too_short` can use this path. Forced OCR and visual descriptions use independent configurations. Setting the option to true with either mode is invalid. Standalone images, corrupted text, reader recovery, retries of previously failed pages and degraded renders retain the original reader path.

| Decision | Requirement | Observable outcome |
| --- | --- | --- |
| covered | Complete, aligned text-only native evidence, direct mappings and spans covering every substantive byte. Exclude hidden runs, identifier-only pages and possible redactions. | Native text retained, `skipped_covered` |
| blank | No native runs or substantive text and an entirely opaque white raster | `skipped_blank` with unknown text quality |
| region | A compact interior envelope around **all** nonwhite pixels, including faint marks. Keep padding and decline extreme aspect ratios. | One standard reader request with `ink_region:left:top:right:bottom` in the trigger reasons |
| uncertain | Any remaining case, including ambiguous photographs, transparent pixels, excessive size and unsupported codecs | Original page sent to the configured reader |

A crop contains all disconnected marks together to preserve order and table structure. The detector never estimates a negative from downsampled pixels. It does not infer the absence of text on a photograph. The existing PaddleOCR detector belongs to its multistage recognition pipeline. There is no requirement to install a second reader.

Page dimensions remain those of the original render. Validate reader region boxes in crop coordinates and translate them before the normal page rotation and grounding checks. Discard untyped aggregate crop boxes. Keep native review overlays, recovery and captions independent. Both skips count as OCR not applicable and do not claim an inference attempt.

Detection runs within admitted render windows before compacting reader batches. A borrowed raster is cropped in place. For PNG, decode one page at a time under the window allocator, cap analysis at 4 Mi pixels and cap replacement bytes at the original wire size. WebP falls back to the full reader. Content-aware producers avoid speculative single-page reads and cross-producer window sharing. A deployment can therefore see **lower** throughput on dense workloads. The default path keeps these optimizations.

The existing unit fingerprint includes extraction status and trigger reasons. No new unit layout is required. Ordered catalogs containing the option, even explicit false, require effect protocol 26. Upgrade replicas before writing the new recipe.

## Qualification

Enable `ANTFLY_INFERENCE_READ_PROFILE=1`. Compare `phase=ocr_route` and `phase=ocr_batch` for the same source fingerprints. Route logs report detector elapsed time, original pixels and reader pixels. Sum completed batches and count skips separately. Use wall time for throughput because render and inference overlap.

Run identical pinned pages with and without the switch, using the same hardware, models, budgets and warmup. Include Grepstein-like photographs with Bates numbers, small signs, rotated labels, ruled forms, scans, blank pages and mixed pages. Keep protected originals and labels outside the repository. The synthetic geometry cases run in `ocr_routing.zig`. Include dense controls and verify visual grounding manually before activation.

Write one sorted JSONL row per page per run with unique `id`, PDF `sha256`, `text`, `failed`, actual reader `calls`, input `pixels` and measured `gpu_ms`. Supply independently checked `reference` text on baseline rows. Count recovery work and account for shared GPU batches only once. Never infer GPU time from pixel counts.

```sh
python3 scripts/bench/ocr_routing.py baseline.jsonl candidate.jsonl --baseline-seconds 120 --candidate-seconds 110
```

The comparison rejects unpaired pages, new failures and newly missing reference words per page. It is a recall screen. Also check reordered text, numeric identifiers, false additions and citations. Do not enable by default without quality and throughput evidence.

## Grounding and rollout

The detector decides which pixels reach the reader. It cannot tell a photo from a scan. Do not use an empty detection or a model-generated description as proof that text is absent. The candidate for mixed pages is one LightOnOCR-3 0.8B grounding pass with selective 4B recovery. Compare it with ordinary transcription plus independent captioning before adding a separate detector. Both models accept the exact prompt `grounding`. Their [model documentation](https://huggingface.co/lightonai/LightOnOCR-3-0.8B) describes normalized 0–1000 coordinates.

Keep a single read result bound to its page and producer. Project text blocks to literal evidence, image descriptions to generated evidence and chart interpretations to a separate derived structure. Preserve continuation labels, original byte offsets and page coordinates. Accept inline and standalone markers. Reject malformed, ambiguous or truncated output before publishing. Reconcile native identifiers independently, preserve reviewed text and retry only the affected task. Sending the raw grounding string to a literal index would mix model descriptions with quotations. The current visual reader selects descriptions independently. This change does not combine the two producers or select a new model.

For a reader-only smoke test, run the following with a pinned local model and DejaVu Sans installed.

```sh
uv run --no-project --with pillow python scripts/bench/ocr_sign.py --antfly ./zig/zig-out/bin/antfly --model "$MODEL_DIR"
```

On one CUDA host, a synthetic 1200×1600 sign gave the following warm means in milliseconds (one warmup and three reads per frame, 256 tokens). All three lines were present in both frames. These are isolated CLI timings from a pre-existing binary, excluding PDF rendering, detection and network overhead. Profiling differed between modes. They are not GPU kernel times or an end-to-end speedup.

| Reader | Whole frame | Padded crop |
| --- | ---: | ---: |
| 0.8B transcription | 1418 | 186 |
| 0.8B grounding | 2544 | 343 |
| 4B grounding | 3812 | 1399 |

The pixel detector declined to crop or skip any of 11 sampled Grepstein first pages. On two separately saved failure pages at a 2048-token cap, both grounded readers preserved both native identifiers. Plain 0.8B transcription truncated on one. The grounded readers differed on an additional footer block. Identifier agreement alone does not establish complete recall. Require independently checked literal and visual labels, measured GPU usage and end-to-end throughput before changing automatic defaults. Preserve existing producer identities on upgrades.

## Detection and unified page routing

The Python SDK exposes a candidate pipeline for rendered pages. It runs independently of the database enrichment scheduler. A server-side PDF reader using `prompt: "grounding"` projects literal blocks before evaluating quality or corroborating recovery. A visual producer still publishes separately. To generate both outputs from **one** model call, use the SDK coordinator below and a dedicated candidate table. No existing artifact or reviewer journal is replaced.

```python
from antfly.paddle_detection import PaddleDetector
from antfly.page_routing import route_page

# Reuse this session across pages. Supply local, verified DB detector weights.
detector = PaddleDetector("mobile.onnx", side=512, threads=4)
page = route_page(
    rendered_page, inference_client, primary_model,
    detector=detector, recovery=recovery_model, max_regions=4,
)
if not page.issues:
    receipt = page.publish(db_client, "page_candidates",
                           source_sha256=pdf_digest, page_number=page_number)
```

Use immutable model references and an opaque Pillow RGB or RGBA page up to 4 Mi pixels. The optional detector requires RapidOCR 3.10.1 and ONNX Runtime. The [mobile detector export](https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv5/det/ch_PP-OCRv5_det_mobile.onnx) is verified against the SHA-256 in the adapter before session creation. No automatic download or recognizer initialization occurs. For remote detection use `ReaderDetector(client, model)` or `detect(client, model, images)` from the same routing module. This uses the existing authenticated `/ai/v1/read` transport with the exact prompt `detect` on a multistage reader. It disables recognition, layout and ordering stages on a borrowed view. Deploy the updated reader or configure a detector-only model before use. Requests accept up to four images and 8 Mi pixels in total, executed serially in the multistage backend. Remote regions use pixel boxes and confidence. The CPU adapter additionally exposes polygons.

Provide `native` as trusted, source-bound Block instances in page pixels. Only assert `native_complete` for a completely covered text-only page. Do not pass stale reviews or infer completeness from detector silence. A forced read bypasses all skips. Otherwise retain verified native text, skip opaque white pages or request grounding. A full-page grounding response produces literal, description and chart fields plus attributed blocks in one document. Index these fields independently. Generated evidence must not serve as a quotation. Keep rendered page number, PDF digest and candidate key in citations. Store candidates separately from accepted evidence. Check the returned batch receipt before proceeding. Publishing identical output reuses the key. Changed evidence creates a new candidate.

The coordinator never discards pixels based solely on detection. Check detector coverage against native and grounded text, then use padded crops for uncovered or damaged blocks. A truncated or malformed primary can trigger one full retry. A truncated crop, conflicting overlap, incomplete coverage or missing literal evidence requires review. The region cap is per page in addition to any full retry. The caller owns admission across pages and may provide a cancellation check between calls. Native session execution uses the existing inference admission and cancellation controls. The optional ONNX Runtime adapter is synchronous and checks cancellation between calls only. No automatic transport retries or promotion occur.

### CPU qualification

```sh
PYTHONPATH=py/packages/sdk/src uv run --no-project --with ./py/packages/sdk \
  --with rapidocr==3.10.1 --with onnxruntime python scripts/bench/paddle_detection.py \
  mobile.onnx pages/*.png --side 512 --threads 4
```

On eleven saved first pages on an M4 Max, four-thread CPU detection at a 512-pixel limit took a median 14–20 ms from decoded pixels across trials. A repeated run including PNG decode took 41 ms. At 960 pixels the same repeated run took 77 ms decoded and 94 ms including PNG. A pre-existing local native CLI binary with the same ONNX weights took about 385 and 939 ms respectively including PNG. Its build optimization settings were not verified. These measurements do not isolate an operator regression. The 512-pixel detector returned 141 boxes versus 171 at 960. Counts are not recall. Do not lower the resolution globally based on latency.

The two-page CUDA trial exposed padded detector boxes around tight footer predictions. The coverage check accounts for this geometry. One remaining crop truncated at 2048 tokens. The page retained the primary description and literal footer and was held for review. Qualify mixed pages against independently verified text, labels and citations before enabling this on live traffic.

A future optional multimodal classifier could prioritize ambiguous pages using a small CPU vision encoder. It must be able to abstain, and must not authorize evidence deletion. Training is deferred pending measured gaps on labeled pages.
