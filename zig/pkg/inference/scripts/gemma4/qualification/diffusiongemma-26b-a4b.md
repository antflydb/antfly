# DiffusionGemma 26B-A4B native qualification

The source is Google's BF16 safetensors checkpoint at revision `cd40195554d3cfcb56f34b9adfb66efc790ed5b6`. All eleven shards were downloaded and their SHA-256 digests matched the repository LFS objects. The index declares 51,647,562,456 tensor bytes, including the vision encoder and projector. [Model files](https://huggingface.co/google/diffusiongemma-26B-A4B-it/tree/cd40195554d3cfcb56f34b9adfb66efc790ed5b6)

The BF16 first-refinement gate passes on both measured GPUs with their respective source-arithmetic options. On the NVIDIA GB10 the canonical native model matched all 67,108,864 FP32 logits bit-for-bit. On the Apple M4 Max the public CLI matched 256/256 argmaxes for its Paris chat and had relative L2 below 0.000001. [CUDA canonical checkpoint receipt](diffusiongemma-cuda-native-reference.json) · [Metal public CLI receipt](diffusiongemma-metal-public-first-pass.json)

## Weights

On Glowworm, the converter and quantizer from llama.cpp diffusion branch revision `1093adc1d29917ea740f5bd21cde3e0d6bda3909` produced a BF16 text GGUF and a 14,449,414,400-byte Q4_0 text GGUF. The latter has SHA-256 `c46ebc69ee5fdaeeb13a1c94e765821988070277f21f31d3928d4c6845486a7f`. Conversion preserves the decoder self-conditioning MLP and the encoder's separate per-layer scalars. The GGUF reader reports architecture `diffusion-gemma`, 423 F32 tensors, 268 Q4_0 tensors and one Q6_K tensor. All 60 fused gate/up and down expert tensors are Q4_0. The self-conditioning gate/up matrices have GGUF dimensions [2816, 2112], the down matrix [2112, 2816] and the pre-norm [2816]. The original BF16 shards supply the vision weights. Runtime loading, task accuracy and performance are separate gates. [Converter](https://github.com/danielhanchen/llama.cpp/blob/1093adc1d29917ea740f5bd21cde3e0d6bda3909/conversion/diffusion_gemma.py)

## December 6 correctness and timing

On Metal, the Wolfspider-built inference development executable with the opt-in MPS arithmetic provider, padded vision attention, and source RMS normalization on the raw invoice produced the correct answer and matched all 256 first-pass argmax IDs. Full-logit relative L2 was 0.0950 against upstream MPS, above the 0.03 gate. With identical projected rows, the first encoder discrepancy affected 710 of 808,192 values, all in token row 278 at layer 17. The first decoder discrepancy appeared at layer 18. Replaying the reference router logits gave the same top eight experts for all 287 encoder rows. Within encoder layer 17, its input matched exactly and 93 attention-output words differed at row 278. Replaying only that attention layer with scalar inverse frequencies reproduced all 93 differences. Using the checkpoint’s registered frequencies matched all 808,192 upstream output words. All sampled decoder layer 17 stages matched exactly. The forward and reverse videos both named all four colors in order, with relative L2 of 0.2061 and 0.2439 respectively. [Full-logit and layer comparisons](diffusiongemma-metal-upstream-media-controls.json)

With registered rotary frequencies, the inference development executable answered the raw invoice with 12345. Relative L2 fell to 0.0000001814, with 256/256 argmaxes matching across the 67,108,864 logits. Forward and reverse raw-video errors were 0.18057 and 0.23126 (252/256 and 253/256 argmaxes). The full package and the video layer comparisons require separate qualification. [Per-input receipts](diffusiongemma-metal-upstream-media-controls.json) · [Reproducible first-pass check](../check_diffusiongemma_first_pass.py)


On Glowworm the managed CUDA loader preserved all 512 native IDs and all 29 pass fingerprints across three long requests. The parallel-read variant also preserved that trajectory. Other work on the host affected both engines’ timings, so those runs do not select a loader. Isolated fused-expert and rotary controls matched 847,728 and 3,067,906 reference words respectively. [Paired receipts](diffusiongemma-cuda-v10-managed-pairs.json) · [Device and loader controls](diffusiongemma-gb10-expert-read-controls.json)

On the same v12 executable with pass fingerprint tracing enabled, three rotating trials per loader at 45/512 selected direct reads for the expert banks and tied embedding. Median fresh time was 39.504 s, first commit 30.403 s and loaded generation 14.042 s. Uploads took 39.919, 31.866 and 12.955 s respectively. Managed reads of the expert banks alone took 49.098, 39.815 and 13.996 s. Every run preserved both commits, all 512 IDs and all 29 pass fingerprints. Direct reads still spent 25.462 s outside generation against the 9 s budget. A separate direct-loader trace measured 24.392 s loading weights, including 6.466 s inside the 60 expert-bank loads. Process storage reads rose from 0.02 GB near layer 0 to 5.93 GB at the start of the last gate/up bank despite warming the file. The fork spent 5.918 s inside model loading and 1.664 s creating its context. Its model-load interval read 52.019 GB through process reads and 0.689 GB from storage, with peak RSS of 1.945 GB at return. [Loader trials](diffusiongemma-gb10-expert-read-controls.json)

At 45/512 with the direct loader, median loaded time over two untraced runs was 13.958 s with the original reduction and expanded KV, 12.861 s with only fused expert reduction, 13.321 s with only compact grouped KV, and 12.166 s with both. Each combination separately matched all 67,108,864 reference logits, all 29 pass fingerprints, both commits and all 512 native IDs. [Paired screening receipts](diffusiongemma-gb10-expert-read-controls.json)

In separate Nsight Systems runs, the two changes together reduced GPU kernel launches from 297,835 to 259,705. Primitive broadcasts fell from 13,080 launches taking 2.089 s to 3,780 taking 0.587 s. Fused reduction alone removed all 7,200 broadcasts with 2,816 thread blocks. Summed kernel time fell from 13.049 to 10.981 s. The untraced runs above measure the effect on loaded wall time. [Four kernel profiles](diffusiongemma-gb10-refinement-kernel-profiles.json)

Five alternating fresh-process pairs with direct reads and both arithmetic changes preserved all 512 native IDs. Antfly took a median 66.317 s fresh, 11.897 s loaded and 58.301 s to first commit. The pinned fork took 20.298, 9.838 and 14.712 s. Native fresh time ranged from 31.837 to 72.446 s. Peak process RSS reached roughly 50 GB native and 4.9 GB in the fork. The receipts include Linux storage reads and pre-run memory pressure for each pair. [All five pairs](diffusiongemma-gb10-direct-combined-five-pairs.csv)

On the short Paris request, five alternating direct-loader pairs produced the frozen five native IDs in two passes. Native / pinned medians were 48.981 / 10.538 s fresh, 1.223 / 1.049 s loaded and 45.998 / 9.588 s to first commit. The median fresh-minus-loaded interval was 47.488 / 9.486 s. [Short-request receipts](diffusiongemma-gb10-direct-paris-five-pairs.csv)

The v12 ordinary CLI completed the same request twice in 445.217 and 444.902 s fresh, taking 437.307 and 437.528 s after load. Both runs took 36 passes, emitted two blocks and matched the frozen reference-mode continuation at 31 of 512 positions. Those results prompted a change to the public text entry point. On SM121 it now checks BF16 checkpoint geometry, device support and memory admission before selecting resident experts and device sampling. The new public path requires its own numerical and timing receipts. [Ordinary CLI controls](diffusiongemma-gb10-v12-ordinary-text.json)

## Reference refinements

The [capture script](../capture_diffusiongemma_refinement.py) records the prompt, initial canvas, first-pass logits, sampled IDs, acceptance mask, renoised second canvas and second-pass logits. Its cache-length checks passed for both refinements. The BF16 Transformers 5.25.1 CPU capture on Glowworm used PyTorch 2.14.1+cu130, eager attention and seed 17. The safetensors receipt SHA-256 is `f9ca88505d2ed47431561a27e321e008703f658ec81830ad2cf214b9bc8c727c`. An earlier GPU reference load encountered a CUDA primary-context out-of-memory error.

The Zig sampler consumed the real first-pass logits across all 256 positions and 262,144 vocabulary entries. Every argmax ID, accepted position and BF16 self-conditioning value matched the reference. One position was accepted on this pass. The maximum entropy difference from PyTorch's F32 categorical entropy was 0.000150204, exceeding the initial 0.00005 absolute check on 42 rows with its relative allowance. An independent F64 log-softmax calculation put the maximum absolute error at 0.000000234 for Zig and 0.000150313 for the PyTorch F32 output. These comparisons use reference decoder logits. The native forward pass and two committed blocks through the CLI remain to be qualified.

## Performance gates

For both CUDA and Metal, compare text, image and video separately against a verified same-model llama.cpp implementation with matching vision weights, preprocessing, canvas and sampler settings. Measure prompt and media encoding, first committed text, short and long end-to-end latency, committed throughput and peak memory. Record each engine's refinement-pass count and output quality. A missing model or modality implementation in the comparator leaves the corresponding speed gate open.

## CUDA comparator check

The pinned fork's evaluation executable ran on Glowworm with all layers offloaded and the exact prompt and initial canvas from the Transformers receipt. Across 256 positions, Q4_0 matched 11 reference argmax IDs in the unified graph and six with separate prompt prefill and canvas decoding. The corresponding BF16 GGUF controls matched 169 and 159. The mean absolute error over all logits was 6.173 and 6.735 for Q4_0, versus 2.023 and 1.167 for BF16. These results leave the comparator and quantization quality gates open. The native sampler's agreement on supplied reference logits does not cover this decoder-forward discrepancy.

The request-level block generation loop now drives prompt encoding, refinements, publication and encoder-cache updates. A deterministic fixture verified that two committed blocks require one intervening encoder-cache extension, and that its input consists only of the first block's finalized IDs. Separate checks cover cancellation after a pass, truncation to a one-token limit and EOS inside the second block. These tests exercise the request loop with a fixture decoder. Native model-forward and public CLI qualification remain open.

Quantizing only the 60 expert matrices to Q4_0 and retaining the BF16 dense matrices and embeddings recovered 86 of 256 reference argmax IDs on the cached CUDA comparison. Across all logits, mean absolute error was 3.3540, RMS error 4.0634 and maximum absolute error 23.5887. The mixed GGUF SHA-256 is `2803866d2063b33b0547bd17a9e32487ebd1447efa233845cdd53dea35310cbc`. Both the dense-weight precision and the remaining BF16 comparator discrepancy matter when interpreting these measurements.

A native Metal self-conditioning test used actual checkpoint weights and four canvas positions (0, 1, 127 and 255). Relative L2 errors against the Transformers BF16 activations were 0.001659 on the initial pass and 0.004031 on the conditioned pass. Maximum absolute errors were 0.014193 and 0.037476 respectively. The fixture SHA-256 is `be11360fe91733b052412086c1154e572bc81e34142df894a575a5bd74243496`. This test covers the conditioning MLP, residual and output normalization. Full decoder logits require the subsequent transformer layers.

Glowworm's CUDA backend ran the same four positions with relative L2 errors of 0.001658 and 0.004031. Maximum absolute errors were 0.014200 and 0.037471. On both backends the conditioned pass includes the real nonzero soft-embedding input.

Running the new hook in the complete two-refinement Transformers forward pass produced a fixture with SHA-256 `ef8d7c0ce98db287379e1d68ca9616c7b562e15a2ee21b5b5a0de9b5c002062b`. All nine tensors were elementwise identical to the isolated fixture above. The CUDA hardware test passed again using the hook's output directly.

### First-pass decoder attention

CUDA and Metal each ran both real attention layouts from the first unpadded refinement. Each of the 256 queries attended to the 11-position prompt and all 256 canvas positions at unit QK scale. For the first sliding layer, 16 query heads shared eight KV heads at dimension 256. For the first full layer, they shared two KV heads at dimension 512. Relative L2 error against the BF16 Transformers attention output was 0.006498 for the sliding layer and 0.002217 for the full layer on each backend. The comparisons span every position and channel. The native grouped operation folds adjacent query heads into matrix rows and uses one softmax across prefix and canvas.

These checks use the reference model’s projected queries and joined keys and values. Native QKV projection, cache construction, a full decoder layer and CLI block generation still need independent qualification. The fixtures can be recaptured with `--attention-output-dir` and supplied individually through `ANTFLY_DIFFUSIONGEMMA_ATTENTION_FIXTURE`. The original sliding and full fixture SHA-256 digests were `a4a86868001fb6e28bec6f21496b89870baa3feb80dba63e90a25d8b0248f559` and `37f3f05ae24e1388daa91f8c09706d9f01c630952a8d953595bfb4cdd536c8c5`.

A second run supplied the 11 prompt rows and 256 canvas rows as independent head-major key/value tensors. The native decoder joined them along the sequence dimension into request-local temporaries for each refinement. Both layouts retained the same measured errors on CUDA and Metal. This validates the attention read path with reference projection values. Constructing those cache entries in the native encoder remains open.

The native loader now binds the four self-conditioning tensors from the diffusion GGUF, validates their matrix dimensions, and retains the device operands across refinements. Glowworm ran the comparison against all three complete GGUFs. BF16 and expert-only Q4 each reproduced the previously measured CUDA conditioning errors (relative L2 0.001658 initial and 0.004031 conditioned). The full Q4_0 file had the same initial error but reached 0.094473 relative L2 and 0.399545 maximum absolute error on the conditioned pass, exceeding the 0.02 fixture threshold. Keeping the three conditioning projections in BF16 is warranted for this subgraph. It cannot account for the separate first-pass argmax disagreement because the initial pass has no previous conditioning signal.

Metal ran the same GGUF loader against a four-tensor subset of the BF16 file. All four tensor shapes, dtypes and payloads were checked against the original before transfer. The Metal errors were 0.001659 and 0.004031. This verifies the conditioning weights and graph on Metal without loading the complete text model.

The native decoder now applies the checkpoint's attention output projection to the grouped attention result. CUDA and Metal both measured relative L2 error of 0.003304 for sliding layer 0 and 0.002171 for full layer 5 against the BF16 Transformers output. Each comparison covers 256 positions × 2,816 hidden channels. Both backends used the same two BF16 GGUF matrices, byte-checked against the complete checkpoint. The test starts from reference Q/K/V and uses the split encoder prefix and canvas described above.

Use `--projection-output-dir` during reference capture to save the hidden input, sine/cosine tables and projected output for each attention type. Set `ANTFLY_DIFFUSIONGEMMA_PROJECTION_FIXTURE` alongside the matching attention fixture and `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF` to run the projected comparison. All seven refinement reference tensors, including both logit tensors and the accepted-position mask, matched the earlier capture exactly with the projection hooks installed.

### Attention from encoder and decoder hidden states

CUDA and Metal now form the prompt keys and values from 11 encoder hidden states and the canvas queries, keys and values from 256 decoder hidden states. The same native attention weights serve both inputs. Decoder rotary positions start at 11. Full attention normalizes the unrotated key projection for its values and uses 128 active rotary dimensions across a 512-wide head. Sliding attention has a separate value matrix and rotates the full 256-wide head. The dedicated loader reads the GGUF backbone metadata and rotary factor tensor. Glowworm ran the complete expert-Q4 GGUF. Metal used a byte-checked subset of the participating tensors with the diffusion metadata copied from the BF16 GGUF.

| Relative L2 error against Transformers | Sliding layer 0 | Full layer 5 |
|---|---:|---:|
| Encoder prefix keys | 0.002884 | 0.002579 |
| Encoder prefix values | 0.002246 | 0.002411 |
| Projected output using reference prefix, native canvas | 0.003785 | 0.002406 |
| Projected output using native prefix and canvas | 0.003793 | 0.002410 |

Both GPUs produced the displayed errors. These tests consume captured hidden states at the attention inputs of two layers. They cover the complete attention branch from normalized hidden states through output projection. Upstream layer normalization, feed-forward and expert execution, and a complete native refinement remain to be qualified. Set `ANTFLY_DIFFUSIONGEMMA_CHECK_QKV=1` with both fixtures and the GGUF to reproduce. Current projection captures include the encoder hidden states used for the prefix check.

## Encoder cache transitions and parallel feed-forward layers

The native per-layer cache now appends committed encoder projections at the absolute sequence offset. Full layers retain all committed positions. Sliding layers retain the last window minus one positions. Each replacement is prepared before the prior prefix is released. On CUDA and Metal, splitting the 11 reference rows into 5 and 6 reproduced the projected prefix and the following 256-row canvas attention on both layer types. With the test window set to four, both appends evicted rows, the absolute position reached 11, and the three retained keys and values matched the same suffix from the untrimmed cache bit for bit. This exercises eviction using real encoder activations.

The native feed-forward implementation now computes the post-attention residual, the normalized shared gate/up/GELU/down path, and the final branch sum, norm, residual and per-side layer scale. The test supplies the routed branch's post-normalized tensor from Transformers. It computes the other branch and the residual from checkpoint weights on the selected GPU. For the decoder it checks all 256 canvas positions. For the encoder it checks all 11 prompt positions. The table gives relative L2 errors against the BF16 CPU reference. The two devices agreed to the digits shown for the shared output and final output.

| Side and layer | Shared output, CUDA / Metal | Final output, CUDA / Metal |
|---|---:|---:|
| Encoder 0, sliding | 0.003050 / 0.003050 | 0.003794 / 0.003794 |
| Encoder 5, full | 0.003283 / 0.003283 | 0.003589 / 0.003589 |
| Decoder 0, sliding | 0.002940 / 0.002940 | 0.003841 / 0.003841 |
| Decoder 5, full | 0.002595 / 0.002595 | 0.003338 / 0.003338 |

The CUDA comparison caught a scale-order error on encoder layer 0. Scaling one summand produced relative L2 error 11.239622. Scaling the whole sum lowered it to 0.003794. Metal used a byte-checked 71 MB subset of the shared weights, SHA-256 `381ae35c1ccca561f9da1d416e05f81dd1276a668a9dcfa0131f0e61017b219b`. CUDA loaded these weights from the full expert-Q4 checkpoint. The reference capture accepts `--layer-output-dir` and records expert IDs and weights for the subsequent routed-branch comparison. The native hardware test takes `ANTFLY_DIFFUSIONGEMMA_LAYER_FIXTURE_DIR` and `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF`. End-to-end two-block generation still requires the routed branch and whole-model execution.

### Expert router before the first refinement

The native layer projects its post-attention residual to all 128 expert logits using the checkpoint's learned router scale, inverse square root of the hidden width and router matrix. The reference capture records the output of the router projection alongside the selected expert IDs and weights. Both GPU tests measured all 11 encoder rows and all 256 decoder rows from each sampled layer. Membership compares the eight highest native logits with the reference expert set, using ascending expert index to resolve native ties. The test continues to supply the routed expert output from the reference.

| Side and layer | CUDA relative L2 | Metal relative L2 | Matching expert IDs on each GPU | Rows with exact top-eight membership |
|---|---:|---:|---:|---:|
| Encoder 0, sliding | 0.002334 | 0.002334 | 87 / 88 | 10 / 11 |
| Encoder 5, full | 0.002117 | 0.002117 | 88 / 88 | 11 / 11 |
| Decoder 0, sliding | 0.002485 | 0.002485 | 2,021 / 2,048 | 229 / 256 |
| Decoder 5, full | 0.002129 | 0.002130 | 2,007 / 2,048 | 215 / 256 |

A CPU replay isolated the arithmetic using the captured BF16 residual as input. F32 normalization, scaling and projection matched 2,004 of 2,048 selected IDs on decoder layer 5. Rounding the normalized activation, learned-channel product, hidden-width scaling and projection at their reference BF16 boundaries reproduced every captured logit and all eight selected IDs on every row of all four fixtures. This identifies a precision difference before expert execution. Metal loaded a byte-verified subset with SHA-256 `080835b8d848e112463385fb3049b0a110aa865c2651d94975905d16735d1e5f`. CUDA loaded the full expert-Q4 GGUF.

The native router now applies those BF16 boundaries on both devices, including the preceding post-attention normalization and residual sum. CUDA uses its existing BF16 rounding operation. Metal uses a device unary operation with F32 output storage. A separate Metal device test covers signed zero, subnormals, both tie directions, overflow, infinity, NaN, shape and preservation of the input. The new native hardware gate requires relative L2 below 0.0005 for both the residual and router logits and checks that every selected reference expert reaches the native eighth-place score.

| Side and layer | Rounded CUDA logit relative L2 | Rounded Metal logit relative L2 | Rows with identical selection using index tie-break |
|---|---:|---:|---:|
| Encoder 0, sliding | 0.000000 | 0.000198 | 10 / 11 |
| Encoder 5, full | 0.000000 | 0.000000 | 11 / 11 |
| Decoder 0, sliding | 0.000066 | 0.000172 | 237 / 256 |
| Decoder 5, full | 0.000060 | 0.000111 | 223 / 256 |

Both GPUs passed the cutoff check on all 534 rows and all 4,272 reference expert memberships. Each difference in this fixed-index selection involved a tie at the eighth score. Equal logits can lead to different routed expert outputs depending on which tied expert is evaluated. These measurements cover the checkpoint router projection and scores. The routed expert matrices and complete refinement output still need native qualification.

### Causal text encoder attention on CUDA and Metal

The text encoder projects normalized prompt activations through the checkpoint's shared attention weights at absolute positions. Within each chunk, a query can see the retained prefix and earlier rows including itself. The sliding layer also clips visibility to its window. The cache publishes its new rows after successful output projection. The current implementation materializes attention scores and a causal bias for the chunk.

On the 11-token text fixture, the native output after the attention output projection was compared with the Transformers encoder attention hook. Running all 11 rows together and splitting them into chunks of 5 and 6 gave the same relative L2 error to six decimal places. Layer 0 (sliding) measured 0.005460 and layer 5 (full) measured 0.003863 on both Glowworm CUDA and local Metal. The following decoder refinement still passed its native-prefix projection check on each backend. To reproduce, supply the corresponding encoder-side layer output capture as `ANTFLY_DIFFUSIONGEMMA_ENCODER_ATTENTION_FIXTURE` alongside the existing projection, QKV and attention fixtures. This check covers text at two sampled layers. Image/video visibility, complete layer execution and two-block CLI generation remain open.

### Normalized and learned expert routing weights

The native layer now selects eight experts per token from its checkpoint router logits, renormalizes their probabilities and applies each selected expert's learned `ffn_down_exps.scale`. The sampled checkpoint tests use the shared host selector after GPU logit computation when the backend declines device selection. Each aligned expert ID is compared against the Transformers hook's final scaled weight. Across encoder sliding/full and decoder sliding/full, 87/88, 88/88, 2,029/2,048 and 2,015/2,048 selected IDs aligned. CUDA relative L2 for the aligned weights rounded to 0.000000 in all four cases. Metal measured 0.000000, 0.000000, 0.000595 and 0.000363. The mismatched selections at tied cutoffs still need end-to-end expert-output comparison. The Metal BF16 subset including the learned scales has SHA-256 `3da46c20179067d4cc774f0330ad2451c6ea15e6eb17b1dffa4830bdd9713635`.

### Routed branch precision with fixed reference routes

Glowworm replayed the experts for sliding layer 0 and full-attention layer 5 using the Transformers fixture residual, expert IDs and scaled routing weights. All four weight variants used the same PyTorch CUDA BF16 computation and checkpoint pre/post RMS norms. Quantized expert weights were unpacked before the BF16 projections. Each 11-position encoder case activated 40 distinct experts. The 256-position decoder activated 71 experts in layer 0 and 65 in layer 5. [Per-layer errors and cosine similarities](diffusiongemma-expert-quantization.csv)

| Routed output relative L2 vs Transformers | Encoder layer 0 | Encoder layer 5 | Decoder layer 0 | Decoder layer 5 |
|---|---:|---:|---:|---:|
| BF16 GGUF | 0.00440 | 0.00423 | 0.00420 | 0.00419 |
| Expert-only Q4_0 GGUF | 0.06704 | 0.07677 | 0.04353 | 0.04480 |
| Q8_0 experts | 0.00660 | 0.00735 | 0.00539 | 0.00532 |
| Q6_K gate/up and Q8_0 down | 0.01093 | 0.01291 | 0.00752 | 0.00811 |

These differences arise with identical routing decisions and measure one branch before the shared FFN and residual addition. The BF16 replay provides a layer-level reference for native execution. Whole-model output quality still requires qualification.

The two-layer Q6_K fixture uses Q8_0 for the down projection because its reduction width of 704 does not fit a 256-element Q6_K block. On the native CUDA complete-layer test, Q8_0 encoder and decoder relative errors were 0.014361 and 0.018407 at layer 0, and 0.004960 and 0.020231 at layer 5. For the mixed Q6_K/Q8_0 fixture the corresponding values were 0.014770, 0.018418, 0.005517 and 0.020366. Both complete-layer tests passed.

The full expert-only Q8_0 text GGUF on Glowworm is 29,130,224,896 bytes with SHA-256 `e966d83b48e23c7daeb52905f9eed5710a939ec6baf7db5070a2234d3d270b20`. Verification against the BF16 source found all 692 tensor names and dimensions intact, all 60 expert tensors in Q8_0, and the remaining 632 payloads byte-identical.

The complete expert-only Q8_0 model failed the 0.03 first-refinement threshold on Glowworm. With the same 11-token prompt and 256-position canvas, its native CUDA logits matched 43/256 argmax positions against Transformers CUDA (relative L2 0.291932) and 84/256 against Transformers CPU (0.297792). The packed BF16 generator matched 159/256 against Transformers CUDA at relative L2 0.260621. The two frozen single-layer checks understate the full checkpoint discrepancy.

To reproduce the Q8_0 artifact, use the BF16 text GGUF above and the quantizer and Python GGUF reader from fork revision `1093adc1d29917ea740f5bd21cde3e0d6bda3909`. The 209 preservation rules generated from the BF16 metadata matched the conversion run’s rules exactly.

```sh
python3 - <<'PYTHON' > preserve-dense.txt
import re
from gguf import GGUFReader

for tensor in GGUFReader("text-bf16.gguf").tensors:
    if tensor.tensor_type.name == "BF16" and not tensor.name.endswith("_exps.weight"):
        print(re.escape(tensor.name) + "=bf16")
PYTHON
llama-quantize --tensor-type-file preserve-dense.txt --token-embedding-type bf16 \
  text-bf16.gguf text-expert-q8_0.gguf Q8_0 8
```


### Native complete encoder and decoder layers

The Zig layer now computes input normalization, attention, both FFN branches, route selection, residual and output scaling directly from the BF16 GGUF. The bounded expert implementation uploads the selected expert slices, executes the three projections on the GPU and accumulates the weighted outputs on the host. The encoder publishes updated layer KV after the complete layer succeeds. Refinement borrows that prefix.

On Glowworm each test started from the Transformers layer-input hidden states. The 11-position encoder populated an empty layer cache, then the 256-position decoder used that native cache and left the committed length at 11. Full output relative L2 on sliding layer 0 was 0.014319 for the encoder and 0.018349 for the decoder. Global layer 5 measured 0.004556 and 0.020216. All four passed the complete-layer check. This run sampled two of the thirty layers.

A separate check provided the reference attention output while computing the routed and shared branches in Zig. All four BF16 layer outputs passed the existing 0.02 limit. The expert-only Q4_0 checkpoint exceeded it at encoder layer 0, with 0.074354 relative L2 for the routed output and 0.027264 for the complete feed-forward result. BF16 remains the reference for the first native refinement pass.

The CUDA self-conditioning projection also ran against four positions from the following refinement pass. Applying softmax to the reference processed logits and projecting through the checkpoint's tied embeddings gave relative L2 error 0.000465 against the reference soft embeddings.

### Whole-model first refinement on CUDA

The BF16 native model encoded all 11 reference prompt IDs, retained an 11-position prefix in every layer and refined all 256 reference canvas IDs using all 30 layers. Its first logits matched the Transformers argmax at **146/256 positions**. Full-logit relative L2 was **0.331886** against the 0.03 criterion. This run failed whole-model numerical qualification. The earlier layer tests supplied reference hidden inputs at the sampled layer boundaries.

Subsequent work made BF16 publication explicit at the shared and routed MLP projection, activation, product and residual boundaries. Complete-layer relative L2 on encoder / decoder was 0.014100 / 0.018413 at layer 0 and 0.003538 / 0.020201 at layer 5. Injecting cancellation during expert execution left the encoder and decoder cache lengths intact, and immediate retries on the same cache passed. These checks exercised the native layer API. HTTP cancellation and finalized text streaming still need serving-level verification.

Tiling self-conditioning across 16 positions bounds the dense host staging allocation to 16 MiB for this vocabulary. The 19-position CUDA comparison, including a short final tile, had relative L2 0.000320 against a single untiled contraction. This bounds one intermediate allocation. Peak request memory remains unmeasured.

On M4 Max, rounding the attention scores, softmax probabilities and value product at BF16 boundaries reduced attention relative L2 against the captured Q/K/V reference from 0.006498 to 0.000138 on sliding attention and from 0.002217 to 0.000066 on full attention. Starting instead from encoder and canvas hidden states, the complete projected decoder outputs measured 0.003996 and 0.002139. Causal encoder outputs matched the same checks for both a single prefill and a 5+6-position chunked prefill.

The packed expert loader also expanded BF16 directly from its mapped slice and restored sequential read advice for that projection. An isolated cold-read test on Glowworm used a disposable replica of the 3,964,928-byte gate projection for expert 0 in layer 0. Before each read, all 968 pages were verified nonresident. Six alternating pairs returned the same SHA-256. Median time to copy the entire slice was 236.7 ms with random-access advice and 3.26 ms with sequential advice. Repeating the complete CUDA layer tests after changing the loader reproduced all four relative errors above. Whole-model cold-start and warm generation times still require measurement.

A subsequent 30-layer CUDA trace compared every encoder and decoder boundary to a Transformers replay that reproduced the original reference logits bit for bit. Final logit relative L2 improved to 0.236635 while argmax agreement fell to 76/256. Hidden-state relative L2 first exceeded 0.03 at encoder layer 7 (0.03611) and decoder layer 3 (0.03435), reaching 0.23035 and 0.14344 at layer 29. First-pass qualification remains open.

Checkpoint-backed complete-layer tests also passed on M4 Max. Starting from reference inputs, encoder / decoder relative L2 was 0.014235 / 0.018398 at layer 0 and 0.004557 / 0.020188 at layer 5.

### Two committed blocks on Glowworm

The native BF16 text request encoded 11 checkpoint fixture prompt IDs and emitted 512 token IDs in two 256-token callbacks. The test used seed 17, disabled EOS stopping and capped refinement at two passes per block. All four passes completed. Each of the 30 caches held 267 positions after the second block was emitted, confirming the first block was encoded before the next canvas completed. The SHA-256 digests of the committed little-endian u32 IDs were `446be6f596108ffe7d0822fcc75e9e23fea36bbcda116feb3bd0642718f1071a` and `ca9b284b6cd9ba8e0c8ca48a6291ba9f9fadfeb4c094fbac6ffeb7dc35bc7527`. The first attempt failed to acquire the CUDA context. The retry passed after the other benchmark finished. This exercises the request API. CLI text output, default refinement, whole-model parity and serving behavior remain open.

### Sensitivity to expert ties and rotary precision

A Transformers CPU control changed only the membership of tied experts at the top-eight cutoff, choosing lower IDs. Among 8,010 token-layer rows, 667 changed membership. The first logits then matched the original reference argmax at 90/256 positions with relative L2 0.277010. A portable descending partition reproduced the reference IDs on all 8,010 rows and on 28,672 synthetic tied rows. With those IDs computed from the **native** probabilities, CUDA matched 163/256 argmax positions while relative L2 rose to 0.275508. Two runs reproduced those native figures.

A second control started each Transformers layer from the native upstream hidden state and used reference attention to form the encoder KV. Median decoder-layer output error against the corresponding native output was 0.017307 with the reference expert tie policy and 0.011830 with lower-ID ties. All 30 decoder layers moved closer under the lower-ID policy. Encoder medians were 0.009075 and 0.004643. [Per-layer comparison](diffusiongemma-local-layer-routing.csv)

Leaving routing untouched in Transformers, computing both rotary products and their sum in F32 before the BF16 store changed the final logits to 25/256 matching argmax and relative L2 0.739929. Keeping the trig tables in F32 as well gave 81/256 and 0.301848. The reference stores the trig values, both products and their sum in BF16. These are controlled changes to the reference and measure full-model sensitivity.

The native BF16 rotary implementation retained F32 inverse frequencies, stored the trig coefficients in BF16 and rounded each product before adding. On M4 Max, using native prefix KV and canvas Q/K/V reduced projected attention relative L2 from 0.003996 to 0.000691 (sliding) and 0.002139 to 0.000786 (global). The 5+6 and single-chunk encoder attention checks passed. With the reference-order selector, the complete CUDA first pass reached 178/256 matching argmax and relative L2 0.250035. This improves both measures over the selector-only run. Relative L2 remains above the earlier 0.236635 run and the target of 0.03. Hidden-state relative L2 first exceeded 0.03 at encoder layer 6 and decoder layer 5.

The updated routing and rotary path also passed the same four-pass, two-block CUDA cache-transition test. Committed ID SHA-256 was `26f8c588887560686c7a2169bf19e754836bc3c7fe8f553e46ff400fb5fa588b` for the first block and `02aa11c5cfff7e80dbb790f00b2b7473b59766329673b3a45c01024868f409ab` for the second.

### Committed output and request timing on Glowworm

Three BF16 runs with the two-pass cap reproduced both committed block hashes. Median time from loaded weights to the first 256-token callback was 41.237 s, and median time through the second callback and request completion was 83.121 s. GNU time recorded a median peak process RSS of 38,462,280 KiB (36.68 GiB). This is process-resident memory on GB10. Separate device allocation peaks remain unmeasured. The reference tokenizer decoded 293 EOS tokens among the 512 IDs. The fixture uses an unformatted prompt and ignores EOS. Its text does not answer the LSM question. [All three timings](diffusiongemma-cuda-commits.csv)

A separate native BF16 request used the checkpoint chat template on “What is the capital of France? Give just the city name.” With seed 17, the default 48-pass maximum, a 256-token output limit and the checkpoint's three EOS IDs, it stopped at EOS after two passes. The five committed IDs were `[100, 45518, 107, 101, 50429]`. The reference tokenizer decoded an empty thought channel followed by **Paris**. The loaded request took 51.937 s, the entire test process 55.88 s, and peak process RSS was 32,424,428 KiB. This is one native text request. CLI, serving and multimodal qualification remain open.

After the rotary and routing changes, the M4 Max complete-layer replay from reference inputs measured encoder / decoder relative L2 of 0.002961 / 0.008837 at layer 0 and 0.002871 / 0.007851 at layer 5. All four improved over the earlier Metal replay. These checks cover two layers in isolation using native encoder KV for decoder refinement.

A longer chat on Glowworm asked for a 500-word explanation of LSM writes, flushes, compaction, reads and tombstones. The pinned tokenizer supplied 45 prompt IDs. With seed 17, the default refinement schedule and EOS enabled, the native BF16 request published two 256-token blocks across 36 decoder passes and stopped at the 512-token output limit. The checkpoint tokenizer decoded an empty thought channel followed by connected prose about the WAL, memtable, SSTables, compaction, Bloom filters and sparse indexes. The response ended mid-sentence before covering tombstones. Committed ID SHA-256 (little-endian u32) was `0ba9663728db0420c2849b0dea32bad1b947bfcac5d278b1667e00d0085a3d58`.

Loaded request latency was 1,547.752 s, whole-process wall time was 1,552.02 s and maximum RSS was 42,602,336 KiB. Host compilation overlapped the run. The timer covered the whole request and did not record the first commit separately. This run exercised the native request API using reference-tokenized input.

### Same-prompt CUDA comparator

The pinned llama.cpp fork's standard chat wrapper produced 29 / 52 prompt tokens where the checkpoint template produced 22 / 45. For the comparison below, a driver linked to the same fork libraries consumed the exact 22 / 45 IDs given to Antfly and stopped on the checkpoint's EOS IDs 1, 106 and 50. The original visual-server source matched upstream SHA-256 `8684bafd43d0fb6e77761012852bacee525c4b553e36da72206c4bef49ae8ce1`. The driver recorded the first cumulative committed answer from the fork's `C` event. Each engine used the same BF16 GGUF, default entropy-bound parameters and request seed 17. The fork seeds each block separately and uses its GPU sampler. Antfly carries its native random state across blocks.

| Request | Native loaded time, one run | llama.cpp loaded time, median of three | llama.cpp first commit | Passes, native / llama.cpp |
|---|---:|---:|---:|---:|
| Paris, 5 output tokens | 51.937 s | 1.155 s | 1.155 s | 2 / 2 |
| LSM, 512 output tokens | 1,547.752 s | 9.629 s | 4.877 s | 36 / 29 |

Both engines answered Paris and produced two committed blocks for the LSM prompt. Their long answers differ. These timings used loaded engines under concurrent host compilation. Native and llama.cpp timings came from separate runs. [Six llama.cpp requests, prompt IDs and output text digests](diffusiongemma-cuda-llama-exact-chat.csv)

### Bounded Metal expert reads

On a qualified M4 Max, the canonical BF16 checkpoint selects the built-in MPS source profile for CLI and resident generation. The selected profile also drives image and video workspace estimates. Set `ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE=0` to disable source arithmetic, or supply a provider path to select it explicitly. The default profile uses the grouped expert path. The separate `ANTFLY_INFERENCE_METAL_PARALLEL_BF16_FILE_READS=1` switch enables four bounded reader workers for eligible batches. [Default Metal media numerics](diffusiongemma-metal-wolf-default-memory-video.json) · [Checkpoint-backed expert replay](diffusiongemma-metal-external-expert-read-replay.json)


The 60 expert banks occupy 45,675,970,560 bytes in the BF16 GGUF. On Darwin the native path now reads the active projection from the open checkpoint descriptor into a request-local buffer. The remaining 4,864,865,536 bytes of the GGUF count toward mapped source residency. Dense device weights, upload staging, expert scratch and KV are accounted for separately.

Three alternating pairs of checkpoint-backed complete-layer replays on M4 Max reduced median peak process RSS from 2.271 GiB to 0.654 GiB. Median wall time increased from 4.102 s to 4.237 s. Encoder and decoder relative errors for layers 0 and 5 agreed to six decimals in all six runs. This measures a two-layer fixture. [Paired memory, time and reference errors](diffusiongemma-metal-expert-read-memory.csv)

The native generate command rendered the checkpoint chat template and reproduced all 22 Paris and all 45 LSM prompt IDs from the pinned tokenizer. This local input check used the actual GGUF metadata with the tensor count set to zero. The command subsequently reported the missing checkpoint weights. It measures template and tokenizer parity only.

On Wolfspider's external BF16 checkpoint, the tied embedding upload took 26.403 s from the mapping and 1.485 s with positional reads in two separate launches. The positional run reproduced the frozen native first-pass logit digest and all five Paris IDs. Both configurations took about 126 s for loaded generation. Use `ANTFLY_DIFFUSIONGEMMA_METAL_EMBEDDING_READ=auto` to opt into a per-chunk residency check and positional reads for cold pages. Set it to `pread` for positional reads throughout or leave it unset for the mapped control. File-cache residency was uncontrolled. [Read spans, projection samples and output hashes](diffusiongemma-metal-tied-embedding-pread-and-expert-profile.json)

On Wolfspider, a lossless BF16 encoding used four bits to index 15 frequent exponents and reserved one index for escaped exponents. It restored every bit of six real expert matrices and reduced their stored bytes by about 25%. Across 48 alternating external SSD read pairs, the median paired saving including unpacking was 6.4%. On the original checkpoint, advising one contiguous span for the next eight experts cut the median exposed second-batch time for gate/up from 76.948 to 12.764 ms. Including the earlier read and advice, the two-batch median moved from 150.944 to 141.872 ms. Down went from 79.230 to 73.781 ms across both batches. Every replayed FP32 projection word matched. Both experiments ended at isolated replay. [Decode, I/O and projection receipts](diffusiongemma-metal-packed-expert-io-screen.json)

### Internal SSD mirror for selected Metal expert banks

On Wolfspider, a temporary internal-SSD mirror used the same BF16 weight bytes as the external T9 checkpoint. With four readers, median time from file reads through completed GPU projection fell from 74.171 to 15.516 ms for gate/up and from 39.391 to 8.471 ms for down. Each shape used 24 alternating trials across six real checkpoint extents. All projected FP32 words matched. This measures reads and projection together with the file buffer cache disabled.

A same-package Paris pilot mirrored 16 expert banks across eight layers, using 12,180,258,816 internal bytes. The first commit arrived at 97.773 s with the mirror and 126.790 s from the external checkpoint alone. Loaded generation took 81.381 vs 109.091 s. Both launches reproduced all 67,108,864 first-pass logit words and all five output IDs. The mirror served 2,290 reads totaling 13,619,527,680 bytes. The one-time mirror copy took 27.996 s, so including it consumed nearly all the fresh-time saving for one request. This diagnostic used the unchanged checkpoint and redirected selected expert reads in one process at a time. It ran the mirror arm first, and does not qualify a native persistent cache. [Per-sample storage and CLI receipts](diffusiongemma-metal-internal-ssd-expert-mirror.json)

The raw invoice PNG pilot used the same 16-bank mirror and ran the external arm first. Loaded generation fell from 150.850 to 120.505 s (20.1%), and launch to first commit fell from 186.867 to 139.933 s before the 21.182 s mirror setup. Both arms matched the reference first-pass logit digest and all 15 output IDs. Peak process RSS went from 9.30 to 8.63 GB, with 10.33 GB of Metal-owned tensors in both arms. Media projection also varied between the two launches, so the loaded-request comparison better isolates the effect of the expert reads. [Raw invoice receipt](diffusiongemma-metal-internal-ssd-expert-mirror.json)

### Command-level CUDA text and transfer profile

Glowworm's inference development binary opened the complete BF16 GGUF from its pathname, rendered and tokenized the Paris question, generated five committed IDs and exited successfully at EOS. The 22 prompt and five output IDs matched the reference-tokenized run. With explicit budgets (65,000 MiB host, 40,000 MiB backend, 95,000 MiB combined and 9,000 MiB scratch), command entry to first commit took 55.174 s. Process wall time was 56.23 s and peak RSS was 32,614,552 KiB. A separate invocation with a 1 MiB backend budget emitted the correct prompt IDs and failed admission. The first development executable printed the thought-channel label before Paris. The subsequent implementation uses the shared public-channel projection. Production-host and two-block command qualification remain open.

A separate Nsight Systems run of the same two-pass Paris request recorded 18,760 host-to-device transfers totaling 116.652 GB and 4,597 device-to-host transfers totaling 2.169 GB, including model load. The driver recorded 18,683 stream synchronizations taking 60.423 s collectively. The profiled loaded request took 160.741 s and reproduced the same five committed IDs. Profiling and concurrent CPU builds affected this run, so these durations are diagnostic. [Driver calls](diffusiongemma-cuda-paris-driver.csv) · [Transfer counts and bytes](diffusiongemma-cuda-paris-transfers.csv)

### CUDA compact BF16 weight uploads

Glowworm ran the same BF16 Paris request in six fresh processes using one CUDA test binary, alternating upload order across the three pairs. The compact path transfers BF16 dense and selected expert weights and widens them to F32 on the GPU. The request timer starts after model loading and includes prompt encoding and both refinement passes. The five committed IDs were identical in all six runs (`100, 45518, 107, 101, 50429`), and all reached EOS in two passes.

| Pair (first path run) | Host widening (s) | GPU widening (s) |
|---|---:|---:|
| 1 (host) | 44.701 | 22.323 |
| 2 (GPU) | 43.264 | 22.697 |
| 3 (host) | 45.306 | 22.278 |

Median loaded-request latency fell from 44.701 s to 22.323 s (2.00×). Process peak RSS across both paths stayed between 32,458,380 and 32,459,748 KiB. CPU builds ran concurrently. The previously measured 1.155 s fork median still leaves a 19.3× latency gap for this short prompt.

The integrated GPU-widening path repeated the complete frozen first refinement on Glowworm. It matched 178/256 reference argmax IDs and measured relative L2 0.250035 across the logits, still above the 0.03 acceptance threshold. The previous host-widening result also matched 178/256.

The public-channel CUDA development executable rejected the default-budget Paris request before generation. The Linux GPU default caps backend allocations at 9 GiB, while the BF16 dense weights alone require 9,652,007,152 bytes. The updated admission path derives its CUDA backend limit from device capacity, applies operator overrides and the shared-memory ceiling, checks current free device memory, and includes temporary BF16 device uploads in the scratch estimate. With the updated CUDA development binary and default budgets, stdout contained exactly `Paris\n`. The CLI processed 22 prompt IDs and reached EOS with five committed IDs in two passes. Command entry to first commit was 67.166 s, first visible text 67.166 s, total 67.166 s and peak RSS 33,396,871,168 bytes. One explicit 1 MiB backend run failed admission. These command-level timings include loading and concurrent build activity.

The integrated compact-upload path also completed the 45-token LSM prompt in 477.047 s, down from 1,547.752 s in the previous loaded-request run. Both runs committed two blocks over 36 refinement passes, and all 512 output IDs matched (SHA-256 of little-endian u32 IDs `0ba9663728db0420c2849b0dea32bad1b947bfcac5d278b1667e00d0085a3d58`). Peak process RSS was 45,683,396 KiB with compact upload, up from 42,602,336 KiB. Each long native configuration ran once. The pinned fork median of 9.629 s remains 49.5× faster than the compact native run.

A separate bounded-residency experiment kept BF16 expert banks for layers 0–7 on the GPU and widened selected slices there. The two loaded Paris requests took 96.313 and 96.954 s. The alternating streamed controls took 24.559 and 77.123 s. Host pressure and builds varied across these runs. The streamed path remains the default.

### Original vision weights and invoice reference

Glowworm produced a BF16 vision GGUF from checkpoint revision `cd40195554d3cfcb56f34b9adfb66efc790ed5b6` using the Gemma 4 projector converter from `1093adc1d29917ea740f5bd21cde3e0d6bda3909`. The conversion selects the checkpoint’s encoder vision tower and language projection, remaps their namespace and preserves the vision configuration. Two conversions yielded the same 1,194,827,616-byte file, SHA-256 `9e95b371306f61563ea439e16c8faa5539b5daae6a8b2628da53513e43fa337e`. Every coefficient and shape in all 356 tensors matched the source after the patch-kernel layout conversion and exact widening of F32 exports. [Conversion and verification](../prepare_diffusiongemma_projector.py)

The checkpoint’s CPU BF16 vision processor, tower and projection produced 270 language-space rows of width 2,816 for the 1,200 × 360 invoice (image SHA-256 `23050ef19787ebc8f5386ffd5a6c322e6001855a108c4c65639cce465262754e`). Two captures produced identical safetensors files, SHA-256 `0f64e8e8aac30ce2f40709d043d515d77262e73bd28652c846cc0abbe1c7122e`. With the invoice question, the processor emitted 287 prompt IDs. Only the 270 image IDs (258880) received media type 1. The leading and trailing markers (255999 and 258882) and all text received type 0. The native comparison opens the GGUF and starts from the original image bytes. [Reference capture](../capture_diffusiongemma_image.py)

On CUDA the default bilinear resize gave invoice embedding relative L2 0.144611. Selecting the checkpoint processor’s torchvision-compatible bicubic resize reduced it to 0.085166. Supplying a PNG reconstructed from the reference processor’s resized patches gave the same 0.085166. Reprocessing that PNG reproduced every input pixel value and patch position exactly in Transformers. The F32 reference tower itself differed from the BF16 tower by 0.080920. Against that F32 reference, native CUDA on the pre-resized PNG reached 0.032126. The BF16 qualification threshold remains 0.03. Metal’s default bilinear path measured 0.144612 and the checkpoint-selected bicubic path measured 0.085169.

### Full-model expert-routing diagnostic

The original CPU BF16 reference captured expert IDs and scaled weights for all 30 encoder and 30 decoder layers and reproduced every stored first-pass logit exactly. A diagnostic CUDA test computed native hidden states and native router outputs, then supplied the captured expert choices and weights before each routed MLP. This raised argmax agreement from 178/256 to 238/256 and reduced relative L2 from 0.250035 to 0.031225. The latter still exceeds 0.03, even with reference routing. The diagnostic uses reference data unavailable to generation. Native runtime qualification continues to use its own routes. [Per-layer membership agreement during replay](diffusiongemma-reference-route-replay.csv)

### Default-budget two-block CUDA CLI

The CUDA development CLI rendered the 45-token LSM prompt and streamed 2,457 bytes of public text in two committed blocks. The first commit occurred at 237.802 s from command entry and total latency was 673.468 s. Generation took 666.307 s after loading and prompt preparation. All 512 IDs matched the previously measured loaded-request output (36 passes, length stop, SHA-256 `0ba9663728db0420c2849b0dea32bad1b947bfcac5d278b1667e00d0085a3d58`). Peak RSS was 46,222,249,984 bytes. This exercised the full development CLI with the native model. The production-host build remains under qualification.

The compact Paris Nsight run recorded 18,760 HtoD copies totaling 59.334 GB and 4,597 DtoH copies totaling 2.169 GB. The earlier host-widening run transferred 116.652 GB to device in the same number of copies. The compact run still made 18,686 driver stream synchronizations, totaling 39.225 s under profiling. This trace recorded memory and driver events only.

### Image-conditioned refinement and ordered video frames

The image-conditioned native CUDA encoder inserts projected rows at the image placeholders and allows bidirectional attention between the soft tokens in each delimited media span. Text and later committed blocks retain causal masking. On the 287-token invoice prompt, all 256 first-pass argmax IDs matched the original checkpoint, including 240 positions predicting EOS. Full-logit relative L2 was 0.353282 against the 0.03 threshold. Process wall time was 79.06 s and peak RSS was 40,932,760 KiB for the checkpoint-backed test.

The four-second, 256 × 256 color clip has one frame at each whole second. FFmpeg decoded identical pixel values in the opposite sequence from the reversed file. The original processor emitted 307 prompt IDs, with four spans of 64 video tokens (ID 258884, media type 2) between image delimiters. The encoder uses a separate span per frame. Native CUDA and Metal reproduced all four timestamps and all four lengths for both files. Against the reference BF16 vision tower and language projector, full embedding relative L2 was 0.111078 on both backends in each order. Recapturing the forward clip from the four decoded PNG frames reproduced all 307 reference IDs and every value in its 256 × 2,816 projected rows. [Video reference capture](../capture_diffusiongemma_video.py)

On Glowworm the native request consumed the real media bytes and reference prompt IDs, projected the inputs, ran the complete model and stopped at EOS on all three cases. The table reports one run per input. Prompt rendering and public CLI streaming are separate checks.

| Input | Decoded answer | Passes | Output IDs | Refinement time | Peak process RSS |
|---|---|---:|---:|---:|---:|
| Invoice | The invoice number is 12345. | 2 | 15 | 75.546 s | 41,658,832 KiB |
| Forward clip | Red, Yellow, Green, Blue | 3 | 27 | 51.569 s | 42,990,624 KiB |
| Reversed clip | Blue, Green, Yellow, Red | 3 | 27 | 48.287 s | 42,874,704 KiB |

The default-budget CUDA development CLI independently rendered the invoice question from the PNG and matched every one of the 287 Transformers prompt IDs. Streamed stdout contained exactly “The invoice number is 12345.” followed by a newline. The model stopped at EOS after 15 IDs and two passes. Loading and prompt preparation took 10.408 s, the request took 41.133 s, first visible text and total time both rounded to 51.541 s, and peak process RSS was 43,927,310,336 bytes. This single run includes model initialization.

### Packed CUDA expert projection and full-model Metal parity

One BF16 GGUF expert stores its gate and up rows contiguously. A CUDA diagnostic used one upload and one projection for both halves, retaining the BF16 rounding boundary before GELU and multiplication. Three interleaved pairs on the Paris chat all reached EOS in two passes and produced the same five IDs. Separate-path times were 35.380, 22.880 and 22.568 s. Packed-path times were 19.291, 19.425 and 19.252 s. The median fell 15.7%. The first control overlapped the invoice benchmark. All 67,108,864 F32 logits from the frozen 256-position first pass were byte-identical across the two paths (SHA-256 `730d9287b0b021cb809ea1549212e563c23dd6f3a4ab7360729f0ab37afe393b`). Both measured 178/256 reference argmax and relative L2 0.250035.

On the local 36 GiB M4 Max, the full BF16 encoder and decoder completed the frozen first refinement with positional reads for expert weights. Native Metal matched 112/256 reference argmax with relative L2 0.283810 (target 0.03). Another full-model process overlapped the initial loading phase and was stopped under memory pressure. End-to-end Metal latency requires a serial run.

### CUDA video CLI and vision reference device

The default-budget CUDA development CLI decoded both original MP4 files. For each clip all 307 expanded prompt IDs matched the Transformers processor, including the four timestamps and the video placeholder spans. Forward stdout listed Red, Yellow, Green, Blue. Reversed stdout listed Blue, Green, Yellow, Red. Each command streamed one finalized block, emitted 27 IDs in three passes and stopped at EOS. The following figures cover one process per clip, including model initialization. Host builds overlapped the runs.

| Clip | Load and prompt | Request | First visible text | Total | Peak process RSS |
|---|---:|---:|---:|---:|---:|
| Forward | 13.116 s | 58.404 s | 71.520 s | 71.520 s | 44,192,989,184 bytes |
| Reversed | 11.769 s | 42.105 s | 53.873 s | 53.873 s | 44,074,303,488 bytes |

The pinned fork's diffusion visual server visualizes the successive text canvases. Its request driver accepts a text prompt and provides no image, video or projector argument. This leaves the comparable multimodal fork latency unmeasured.

The original BF16 Transformers vision tower on Glowworm (PyTorch 2.14.1+cu130) differed from its CPU output by relative L2 0.051130 for the invoice and 0.076631 for the forward clip. Both devices rendered identical video prompt IDs. Against these CUDA reference embeddings, native CUDA measured 0.088870 for the invoice and 0.104672 for the clip. Both exceed the 0.03 qualification threshold. The capture scripts accept `--device cuda:0` to reproduce the GPU references and default to CPU for the frozen fixtures.

### Serial M4 Max development CLI generation

The 36 GiB M4 Max ran the complete BF16 model and projector against the same text, invoice and clips as Glowworm. The invoice and both videos matched every CUDA prompt and committed output ID. The Metal and CUDA clips both used the checkpoint processor’s 307-ID sequence, including timestamps. The largest peak physical footprint reported by macOS time was 30.43 GB. The CLI also records peak RSS. GPU-backed and compressed allocations make these two process metrics differ. Each cell below represents one fresh process. [Media timing receipts and token digests](diffusiongemma-bf16-native-media-cli.csv)

| Input | Verified public output | Passes | First visible text (s) | Total (s) | Peak RSS (GB) | Peak physical footprint (GB) |
|---|---|---:|---:|---:|---:|---:|
| Text | Paris | 2 | 148.397 | 148.398 | 10.76 | 29.77 |
| Invoice | The invoice number is 12345. | 2 | 156.640 | 156.640 | 11.90 | 30.40 |
| Forward video | Red, Yellow, Green, Blue | 3 | 312.318 | 312.324 | 12.44 | 30.23 |
| Reversed video | Blue, Green, Yellow, Red | 3 | 229.682 | 229.685 | 12.10 | 30.43 |

### Request cancellation and output limit on CUDA

A checkpoint-backed CUDA test cancelled a two-block request through its execution control after its sink received the first committed 256-token block. Generation returned `Cancelled`, with exactly one callback and the prompt length retained in every encoder layer cache. A fresh request shared the same loaded model and seed and set the output limit to one token. It reached the length stop, made one callback and reproduced the first ID of the cancelled request. Both requests used a two-pass refinement cap with EOS disabled so their completion boundaries were deterministic. This exercises the native request API. HTTP disconnect handling remains unverified.

### Resident BF16 expert execution

A PyTorch CUDA diagnostic ran the original BF16 gate/up and down weights with real router memberships, scales and input activations from layers 0 and 5. Each paired run compared per-expert matrix multiplies with batched multiplies grouped by the next power of two in selected row count. Both paths rounded the weighted outputs and accumulated them in expert order. Seven interleaved timings per path used CUDA events. Weights, group indices and padded batch schedules were already on the device. The measure excludes grouping and loading costs.

| Fixture | Per-expert / batched median (ms) | Batched relative L2 against checkpoint |
|---|---:|---:|
| Layer 0, encoder | 3.753 / 2.275 | 0.004402 |
| Layer 5, encoder | 6.212 / 4.718 | 0.004228 |
| Layer 0, decoder | 13.969 / 9.869 | 0.004153 |
| Layer 5, decoder | 13.889 / 9.602 | 0.004172 |

Batching changed individual BF16 results. Decoder relative L2 against the per-expert run was 0.001628 at layer 0 and 0.001404 at layer 5. Whole-model generation and reference checks are required before adopting this schedule.

### Locating the invoice vision error

The pinned CPU and CUDA vision towers captured the patch linear output, positioned patch embeddings and all 27 encoder layer outputs for the invoice. The native comparison sampled every 127th flattened coefficient from the 2,430 valid patch rows (22,043 values per stage). Against the CUDA BF16 reference, default native error at layer 23 was 0.018307 and rose to 0.064609 at layer 26. The complete projected image measured 0.088870. Adding BF16 rounding around intermediate operations reduced the discrepancy at the patch projection but increased final invoice error to 0.090752. It reduced forward video error from 0.104672 to 0.097009. The native runtime retains its existing precision policy.

A second diagnostic supplied each of layers 22–26 with the corresponding exact CUDA checkpoint input. In the final layer, relative L2 was 0.008775 after attention, 0.006328 after the MLP and 0.005478 across the complete layer output. The final projected invoice then measured 0.007149, below 0.03. This localizes most of the measured discrepancy to the accumulated encoder states before the last layer. Ordinary generation still produces its own encoder states. [Per-stage diagnostics and precision variants](diffusiongemma-invoice-vision-stages.csv)

The subsequent two-block CUDA trial ran the packed projection first (444.831 s) and the separate projection second (643.235 s). Each emitted the same 512 IDs over 36 passes, with SHA-256 `0ba9663728db0420c2849b0dea32bad1b947bfcac5d278b1667e00d0085a3d58`. Peak RSS was 45,683,156 and 44,804,804 KiB, respectively. Other GPU qualification and build work overlapped this single pair. The output comparison is exact. The timings need isolated repeats to quantify the long-request improvement.

The first local Metal exact-prompt llama.cpp fork run answered Paris in 76.855 s after model loading (22 prompt IDs, five generated IDs, two passes). Native Metal measured 137.577 s for the corresponding CLI request after loading and prompt preparation, and 148.398 s from command entry. These are single observations. The fork logged a fallback from device sampling for this backend.

On the 45-token LSM prompt, the same local Metal fork produced 512 tokens over 24 refinement passes in its first trial. The request observer saw the first 256-token block at 233.240 s and the second at 494.781 s. The fork reported 494.783 s after load. Its context was 1,024 tokens and its canvas was 256. A native Metal measurement on this prompt is still needed for a two-block speed comparison.

### Resident BF16 expert projections on Glowworm

A CUDA trial uploaded the expert banks in BF16 once and used cuBLAS BF16 matrix multiplies for each selected expert. Both projections in each gate/up pair shared one matrix multiply. The packed control expanded the selected weights to F32. Two alternating pairs ran the same seeded Paris prompt from fresh processes. All four emitted IDs 100, 45518, 107, 101 and 50429 in two passes.

| CUDA expert path | Generation after load (s) | Whole process (s) | Peak process RSS (GiB) |
|---|---:|---:|---:|
| Packed, expanded F32 | 43.816, 20.818 | 55.69, 29.54 | 30.96, 30.96 |
| Resident BF16 | 9.380, 11.021 | 92.71, 48.68 | 37.16, 38.65 |

The resident path improved generation time in both pairs. Loading the full expert banks made both fresh-process requests slower. The checkpoint's first CUDA refinement with resident BF16 produced relative L2 0.224400 against the frozen CPU reference and matched 138 of 256 argmax IDs. The packed F32 result was 0.250035 and 178 of 256. Both exceed the 0.03 error limit. Process RSS does not cover all device allocations. [Raw CUDA measurements](diffusiongemma-cuda-bf16-expert-banks.csv)

The refinement capture's `--router-output-dir` option saves the probabilities, selected expert IDs and scaled weights from every encoder and decoder layer on the reference device. A two-layer BF16 Transformers model executed both attention types and produced four verified tables. Hooked and unhooked logits matched bit for bit. These tables let us compare native routing and reference top-eight selection for identical scores.

### Same-device first-pass reference

The official BF16 Transformers model on Glowworm CUDA and the frozen CPU reference received identical prompt and canvas IDs. Their first-pass logits differed by 0.253635 relative L2 and agreed at 152 of 256 argmax positions. Packed native CUDA against Transformers CUDA measured 0.260621 relative L2 and 159 of 256 argmax matches. Same-device evaluation still fails the 0.03 limit.

To isolate expert selection, CPU and CUDA PyTorch received bit-identical FP32 probabilities from four frozen checkpoint layers. In 53 of 534 rows they selected different sets of eight experts. All 53 differences occurred at a tie across the eighth and ninth positions. Selecting lower expert indices first on ties reproduced CUDA's **set** on all 534 rows. That rule reproduced its exact **order** on 293 rows. This separates tie handling from upstream projection drift and leaves their full-model contributions to be measured. [Per-layer results](diffusiongemma-cpu-cuda-router-ties.csv)

### Repeated Metal diffusion baseline

The pinned llama.cpp diffusion fork completed three trials per prompt on the local Mac. It produced the same final callback text in every repetition of each prompt. After load, median latency was 68.235 s for the five-token Paris answer and 494.783 s for the 512-token LSM response. All LSM requests took 24 passes, with a median 233.240 s to the first committed block. Long-request latency ranged from 476.357 to 558.765 s. [All six timings and final callback hashes](diffusiongemma-metal-fork-bf16.csv)

### Expert selection across 60 CUDA router calls

On the official CUDA first refinement, applying CPU and CUDA top-eight selection to the same CUDA probabilities changed expert membership on 21 of 330 encoder rows and 636 of 7,680 decoder rows. Comparing the actual CPU and CUDA model runs, which also accumulate different hidden states, gave 169 and 4,898 changed rows respectively. [Per-layer counts](diffusiongemma-cuda-routing-layers.csv)

Running the full CUDA model again with CPU-selected indices at each router changed the CUDA output substantially. Against the original CUDA run, relative L2 was 0.348551, with 108 of 256 argmax matches. Against the frozen CPU run, error rose from 0.253635 to 0.391102 and argmax agreement fell from 152 to 138. The intervention gathered and renormalized weights on CUDA. Porting CPU selection alone did not reproduce the CPU execution trajectory. [Full-model selector intervention](diffusiongemma-cuda-router-counterfactual.csv)

Spiderbeetle ran PyTorch 2.14.1 on MPS using byte-identical probabilities from the four earlier frozen CPU layers. MPS selected the lower expert indices at the cutoff in all 534 rows, reproducing the CUDA **membership** on this fixture. MPS and the frozen CPU reference selected different sets in 53 rows. Replaying the checkpoint router modules in BF16 on MPS with the original residuals gave relative logit errors of 0.000060 and 0.000066 in the full and sliding decoder layers. Both encoder samples matched the frozen router logits exactly. These measurements cover the four router calls. [Selection on frozen probabilities](diffusiongemma-metal-router-ties.csv) · [Checkpoint module replay](diffusiongemma-metal-router-model.csv)

### Native two-block Metal request

The local Metal development CLI completed the LSM request with the same 45 prompt IDs as all three fork runs. It streamed two finalized blocks, produced 512 output IDs in 25 passes and stopped at the length limit. The native request took 933.615 s after loading and prompt preparation, against the fork median of 494.783 s in 24 passes. The first native block was committed at 586.581 s after preparation, versus 233.240 s for the fork. From CLI entry the first commit was 600.903 s, the first visible text was 600.928 s, and completion was 947.938 s. The process reached 30,058,719,360 bytes of physical footprint and 5,390,745,600 bytes of RSS. The native Metal and CUDA token hashes differ on this prompt. [Native timings and hashes](diffusiongemma-metal-native-two-block.csv)

### Native CUDA refinement with reference routing

All five native runs below used the 11 prompt and 256 canvas IDs of the frozen Transformers CUDA fixture. Forcing CUDA's reference expert IDs and scaled weights at each of the 30 encoder and 30 decoder routers reduced first-logit relative L2 to 0.027166. This passes the 0.03 threshold only with reference routing supplied at runtime. With prior layers using the reference tables, the native selector independently matched 2,545/2,640 encoder and 60,125/61,440 decoder expert memberships before substitution.

| Native CUDA first pass | Matching argmax / 256 | Relative L2 |
|---|---:|---:|
| Packed F32-expanded experts | 159 | 0.260621 |
| Resident BF16 experts | 157 | 0.271825 |
| Lower-index ties, packed experts | 126 | 0.256554 |
| Lower-index ties, resident BF16 experts | 78 | 0.266639 |
| Reference expert IDs and weights, packed experts | 227 | 0.027166 |

A lower-index tie rule matches sampled CUDA expert sets on identical probabilities. Native activations introduce additional score differences. The end-to-end experiment leaves the native first-pass parity gate open.

### Packed Metal and resident CUDA expert projections

On the local M4 Max, combining each expert’s BF16 gate and up projections preserved the full 256 × 262,144 first-logit buffer bit for bit. Both SHA-256 digests were `f86ba4885f2f76d6558f644f44be09837d97371e137b783896cd6c783303da9e`. Both matched 112/256 Transformers CPU argmax positions with relative L2 0.283810.

Glowworm’s GPU gather of expert activations also preserved the complete CUDA resident-BF16 first-logit buffer (SHA-256 `bfe8c93f61172f6338a51d3ed71597a558697b823ce6f8d75e16275ac04b7eaf`). Both paths matched 157/256 Transformers CUDA argmax positions at relative L2 0.271825. Two paired short request timings were 8.783 / 9.530 s and 8.508 / 10.531 s, grouped / ungrouped. Each emitted the same five IDs in two passes. These are loaded model test timings. The first 512-token resident-BF16 development CLI request returned `MemoryBudgetExceeded` during admission with the host file mapping and uploaded banks both charged.

The two-block LSM test on resident BF16 experts took 79.198 s with grouped activations and 113.303 s without them in one pair. Both took 27 passes and emitted the same 512 IDs (SHA-256 `866af3399dfde56810e32f5ba0617b42a4613c2af0473e5d4ba91af5c0a284fe`). Grouped / ungrouped peak process RSS was 42,149,584 / 32,998,012 KiB. The separately measured CUDA fork median was 9.629 s.

Substituting only the decoder’s 30 reference router tables in the native first pass reduced relative L2 to 0.051455 against Transformers CUDA and 0.056720 against Transformers CPU. Encoder-only substitution measured 0.239787 and 0.323545 respectively. Supplying the first 15 layers of both stacks gave 0.119342 / 0.093929, and supplying the first 25 gave 0.046668 / 0.050245. Each reference used its own logits, expert IDs and weights. These interventions identify decoder routing as the larger contributor to the observed error.

On the invoice, the Metal packed gate/up projection preserved every generated ID and returned 12345 on both configurations. In two pairs it cut request time from 346.119 to 226.596 s and from 323.225 to 253.610 s. Peak process RSS increased in both pairs. Local compiler activity overlapped these runs. These timings compare two Antfly implementations. [Invoice timings, peak RSS and token hashes](diffusion-metal-packed-invoice.csv)

Moving the expert sum from the host to CUDA preserved the 512 LSM output IDs and the 27-pass count in one pair. Request time increased from 74.105 to 163.888 s and peak process RSS from 20,808,928 to 34,408,784 KiB. Both reductions retained expert order and rounded after each addition. The host reduction remains the faster measured CUDA configuration. A separate change to perform the router projection with BF16 cuBLAS reduced first-pass agreement to 40/256 argmax positions, with relative L2 0.339767.

Both video fixtures completed two pairs on Metal. Packed gate/up increased forward-video request time from 324.452 to 467.725 s and from 358.672 to 441.462 s. It reduced reverse-video request time from 219.881 to 203.793 s and from 284.968 to 258.114 s. All eight runs correctly identified the four colors in playback order. Within each fixture every prompt and output ID matched across runs. Concurrent local builds limit timing attribution. [Paired times, token hashes, RSS and macOS peak memory footprint](diffusion-metal-packed-video.csv)

### Production CUDA CLI, two committed blocks

Glowworm ran the public `antfly inference generate` binary with the BF16 decoder, the 45-token LSM prompt, streaming enabled and a 512-token limit. The process exited successfully with finish reason `length`. The first committed block arrived after 306.360 s. The second brought the total to 512 tokens over 36 passes, 521.985 s internal elapsed and 522.94 s whole-process wall time. Peak process RSS was 45,847,584 KiB. All 512 IDs matched the earlier compact-upload development run. The preceding attempt was killed after printing part of the answer during concurrent builds. The successful retry waited for the GPU and compiler to clear. [Executable digest, timing and both block hashes](diffusion-cuda-public-cli-two-block.json)

### Two-phase CUDA expert projection

With BF16 expert banks resident on Glowworm, the native trial packed input rows once, ran the gate/up projections for all active experts, applied the activation across those rows, then ran the down projections. Each expert still used a separate cuBLAS GEMM. The full first-pass logit buffer matched the resident control bit for bit. Both Paris runs preserved all five IDs and both LSM runs preserved all 512 IDs. Median loaded-request time fell from 4.959 to 4.807 s for Paris and from 71.762 to 69.231 s for LSM. The two-phase LSM median remains 7.2× the separately measured 9.629 s llama.cpp diffusion-fork median. This trial used the resident-BF16 development path. [All eight request timings, output hashes and peak RSS](diffusion-cuda-two-phase-experts.csv)

The same public CUDA binary read invoice 12345 and identified the four colors in both clip orders. The invoice reached EOS after 15 tokens and two refinement passes in 39.351 s. Forward and reverse clips each took three passes and 27 tokens, in 50.741 and 49.680 s respectively. Each request emitted a single finalized block. The 287 invoice and 307 video prompt IDs and all output IDs matched the corresponding development CLI runs. Peak process RSS ranged from 42,905,976 to 43,168,160 KiB. These are individual CLI runs. [All three public modality results](diffusion-cuda-public-cli-media.csv)

### Resident BF16 expert banks through the CUDA development CLI

On Glowworm, the same development binary ran each request once per mode. It read resident expert banks directly from their file ranges into a staging buffer before uploading them. Admission charged the resident weights to the backend and the largest staging buffer to the host. The trial requested host, backend and combined limits of 64, 80 and 96 GiB respectively.

| Input | First committed text, packed → resident (s) | Loaded request, packed → resident (s) | Total including startup, packed → resident (s) |
|---|---:|---:|---:|
| LSM, two blocks | 197.450 → 83.754 | 399.090 → 73.405 | 406.534 → 119.095 |
| Invoice | 37.835 → 38.043 | 26.570 → 11.147 | 37.835 → 38.043 |
| Forward video | 48.970 → 32.757 | 37.284 → 8.575 | 48.970 → 32.757 |
| Reverse video | 46.428 → 32.270 | 35.462 → 8.676 | 46.428 → 32.270 |

Every packed output reproduced the public CLI token IDs. Resident mode reproduced every image and video output ID. Its LSM output shared the first 42 tokens with packed mode and matched all 512 IDs from the earlier resident run, completing in 27 versus 36 refinement passes. The 73.405 s loaded LSM request still exceeds the separate diffusion-fork median of 9.629 s. On the three media requests, sampled GPU allocation rose from about 15,100 MiB to 56,100–56,500 MiB while peak process RSS fell from about 41 GiB to 7.1 GiB. These metrics cover different allocations on unified memory. GPU samples are lower bounds and resident LSM telemetry was unavailable. [Per-launch data, hashes and memory samples](diffusion-cuda-resident-bank-cli.csv)

A grouped cuBLAS expert projection trial changed the first-pass logit hash to `476d2d63b4b7493dd12414578de5517449fbb32fc608600f8ba48f9ceb6287b5`. Relative L2 against Transformers CUDA was 0.229559, above the 0.03 qualification limit. Argmax agreement fell from 157/256 in the resident control to 49/256. The comparison stopped before timing.

A repeat of the resident two-block LSM CLI run sampled GPU memory from process launch through exit. It reached 55,757 MiB across 429 per-process samples. Peak process RSS was 6,387,253,248 bytes. First committed text arrived at 59.138 s and total latency was 94.898 s, including a 75.085 s loaded request. All 512 output IDs matched the earlier resident run across the same 27 passes.

Nsight Systems traced separate five-token Paris requests. Moving from compact uploads to the resident two-phase development path reduced host-to-device transfer count from 18,760 to 1,250, and device-to-host count from 4,597 to 182. In the resident trace, 30 uploads of 1,015,021,568 bytes and 30 of 507,510,784 bytes accounted for 45.68 GB of the 51.05 GB sent to the device. The two refinement passes each returned a 256 MiB vocabulary-logit buffer. Counts cover preparation and generation. Event duration sums include overlapping host and device activity. [Transfer and synchronization events](diffusion-cuda-paris-transfers.csv)

### HTTP dispatch on Glowworm

A loopback public `antfly inference run` server received text requests at `/ai/v1/generate` with explicit CUDA eager execution, a 16-token cap, and streaming both off and on. With the CLI-qualified decoder and vision projector installed together, both requests returned `INCOMPATIBLE_MODEL` at projector matching. With the decoder alone, both returned `MODEL_RESOURCE_LIMIT`. The generic backend reservation was 113,716,881,216 bytes against the 85,899,345,920-byte limit. Neither request reached the diffusion scheduler. The projector check now recognizes the image-only Gemma 4 projector for both DiffusionGemma architecture spellings. CUDA unit checks cover that pairing and reject audio and unrelated projectors. HTTP generation still requires diffusion-specific admission and dispatch.

Glowworm also validated the real BF16 vision companion through the server's CUDA compatibility function using the 2,816-wide decoder contract. The shared check accepted the image projector. This exercises checkpoint metadata and tensor validation before HTTP dispatch.

### Parallel host sampling on CUDA

An eight-worker host sampler divided the 256 canvas positions into disjoint ranges. It drew uniform variates and noise tokens in the existing order before processing the rows. All four Paris runs emitted the same five IDs in two passes, and all four LSM runs reproduced the resident control's 512 IDs in 27 passes. With the same resident two-phase test executable, the median loaded LSM request fell from 87.701 to 70.699 s across two pairs. Paris increased from 8.761 to 9.198 s. CPU compiler activity overlapped these measurements. [Every timing, peak RSS and output hash](diffusion-cuda-parallel-sampling.csv)

A fused CUDA reduction assigned one thread to each output row and hidden column. It accumulated the eight routed experts in host-reference order, rounding the weighted product and each addition to BF16. It reproduced the complete resident control first-pass logit buffer and all committed Paris and LSM token IDs. Across two pairs per prompt, the loaded Paris median fell from 7.801 to 6.442 s and the loaded LSM median from 76.690 to 64.527 s. The independent first-pass reference error remained 0.271825. [Fused-reduction trial timings](diffusion-cuda-fused-weighted-experts.csv)

A CUDA categorical sampler consumed the full Transformers CUDA first-pass tensor (256 positions by 262,144 logits) at temperatures 0.5, 1.0 and 1.5. For each temperature it matched the scalar CPU oracle's argmax and sampled token at every position and every BF16 self-conditioning entry. Maximum absolute entropy error across the three cases was 2.50e-7. The sampler included zero, 0.5 and the largest FP32 uniform below one among its input quantiles. Median device-kernel time was 17.447, 16.492 and 16.833 ms respectively. The vocabulary logits were already on the device. These measurements exclude the decoder, transfers and self-conditioning projection.

Build the standalone checker with `nvcc -O3 -std=c++17 -arch=sm_121 check_diffusion_cuda_sampling.cu -o check_diffusion_cuda_sampling`. It accepts the safetensors fixture path and the absolute file offset of the F32 `first_logits` tensor. That offset is the eight-byte length prefix plus the JSON header length plus the tensor's first data offset (2,376 bytes for this fixture). [CUDA checker and scalar oracle](../check_diffusion_cuda_sampling.cu) · [Per-launch timings and errors](diffusion-cuda-canvas-sampling.csv)

### Sampling the resident CUDA canvas on device

On Glowworm, keeping the rounded conditioning scores on the GPU and returning only the 256 position outcomes cut median loaded latency for Paris from 5.100 to 4.500 s and for the two-block LSM response from 78.437 to 68.751 s. Each prompt ran twice per configuration in alternating order (device, host, host, device). All eight runs reproduced the frozen native outputs, including all 512 LSM IDs over 27 refinement passes. These measurements compare two experimental native configurations and exclude checkpoint loading. The independent first-pass reference tolerance remains open. [Per-launch timing, process RSS and output digests](diffusion-cuda-device-sampling.csv)


### Native host sampling for CUDA and Metal

The shared block decoder now samples eight disjoint ranges of the 256-position canvas. The calling thread produces each uniform and noise ID in its original order. Each worker reuses its owned logits rows for the categorical distribution. This removes one 1 MiB host scratch allocation per request at this vocabulary size. The calling thread retains cancellation checks and joins all workers before publishing any results.

On the local M4 Max CPU, the full first-pass checkpoint logits (256 × 262,144 F32 values) took a median 171.174 ms in the original serial sampler and 25.726 ms in the production sampling routine across four runs each. Every argmax, sampled ID, entropy bit and BF16 conditioning value matched across all eight launches. The timer covers host sampling after logits are available, with temperature 0.75 and deterministic position quantiles. The earlier Glowworm loaded-request trials measured the same eight-way sampling strategy in the experimental resident path. [M4 Max canvas checks](diffusion-metal-host-canvas.csv) · [Glowworm loaded requests](diffusion-cuda-parallel-sampling.csv)


### Combined CUDA device sampling and fused expert reduction through the CLI

Glowworm ran the same experimental resident BF16 executable with the fused expert reduction and device sampler enabled or disabled together. Each input ran twice per configuration in candidate, control, control, candidate order. All 16 runs matched the earlier resident CLI’s complete prompt and output IDs. The invoice response contained 12345, and both video responses named all four colors in playback order. Both 512-token text runs per configuration committed two blocks in 27 passes.

| Input | Loaded request, control / candidate (s) | First visible text, control / candidate (s) | Total, control / candidate (s) |
|---|---:|---:|---:|
| Invoice | 9.865 / 6.164 | 44.309 / 49.262 | 44.309 / 49.267 |
| Forward video | 7.467 / 4.337 | 32.245 / 29.226 | 32.245 / 29.226 |
| Reverse video | 7.463 / 4.305 | 31.710 / 28.832 | 31.710 / 28.832 |
| Two-block LSM explanation | 67.314 / 42.754 | 62.000 / 45.483 | 94.011 / 65.592 |

The invoice had faster loaded generation and slower median total latency. Startup varied across repetitions. Another native CUDA benchmark overlapped part of the text comparison. The separately measured pinned fork completed the same two-block text prompt in a median 9.629 s after preparation. The CUDA CLI data includes peak process RSS for each launch. [All timings and digests](diffusion-cuda-combined-resident-cli.csv)

### Metal expert grouping and request retry

With the same executable on M4 Max, gathering all routed activations on-device changed the full first-pass logit digest. Grouped execution matched 82/256 reference argmax positions (relative L2 0.296518), while the control reproduced the frozen ungrouped digest and matched 112/256 (0.283810). These single launches took 84.59 and 78.53 s of process time. Both exceeded the 0.03 tolerance. The production Metal path retains its original expert ordering and execution.

A real Metal cancellation test with the parallel host sampler stopped after the first committed block, with exactly one callback and the initial prompt length in every encoder cache. A one-token retry on the same loaded weights completed with one callback and the requested length. Its token was 236772, while the cancelled request’s first ID was 1. Deterministic retry on Metal remains open.

### Metal cancellation and retry with streamed experts

On the M4 Max, the original BF16 runtime twice committed token 1 on the first request and token 236772 on its seeded retry. Serial and parallel sampling agreed on every actual pass. At encoder layer zero the request and retry had identical input embeddings, attention output, residual, router logits and shared feed-forward output. The routed expert output already differed.

Streamed expert projections now bypass the Metal prepared linear slot pool. An isolated run and a repeat both retained 239 prepared slots and produced token 1 on both requests. Forcing all prepared linears to F32 also restored agreement but occupied 1,024 slots. The scoped production change passed the full-checkpoint cancellation test in 183.05 s. Cancellation followed one 256-token callback. The retry reused the loaded weights, honored a one-token limit and emitted the original first token. Cache lengths on both requests remained at the prompt length.

On the frozen 11-token prompt and 256-position canvas, the scoped change matched 165 reference argmax IDs versus 112 previously. Full-logit relative L2 improved from 0.283810 to 0.215644. The independent 0.03 numerical gate still fails.

### Public Metal CLI with image and video input

The public macOS binary built on Stinkbug ran locally on the 36 GiB M4 Max. Using the BF16 decoder, matching projector and default refinement policy, `antfly inference generate` read invoice 12345 and named red, yellow, green and blue in forward and reverse playback order. Each input's complete prompt and output token sequence matched its independently collected public CUDA receipt. The invoice committed one block at EOS after two passes. Both videos committed one block at EOS after three passes.

| Input | First visible text (s) | Request after preparation (s) | Total (s) | Peak physical footprint (GiB) |
|---|---:|---:|---:|---:|
| Invoice | 172.009 | 143.779 | 172.010 | 28.245 |
| Forward video | 218.834 | 200.393 | 218.835 | 28.213 |
| Reverse video | 282.365 | 263.988 | 282.366 | 28.273 |
| Two-block LSM explanation | 1,061.212 | 1,530.935 | 1,545.260 | 28.053 |

The LSM request committed two 256-token blocks over 25 refinement passes and stopped at the length limit. Its 45 prompt IDs, 512 output IDs and streamed stdout bytes matched the earlier Metal development CLI. Time to the first committed block was 1,061.179 s. The separately measured diffusion-fork median was 494.783 s after preparation for the same prompt and output length in 24 passes. Each public CLI input ran once, with CPU compilation on the host. The separately rebuilt retry-corrected CLI requires its own measurement. [Public Metal timings and token digests](diffusiongemma-public-metal.csv)

A three-second macOS stack sample during the public two-block LSM run found 1,155 of 1,231 main-thread samples in the encoder. The three expert projections accounted for 436 samples making F32 weights device-resident, including 320 waiting for Metal upload command buffers. Positional file reads accounted for 144 samples. These counts describe one encoder interval. [Main-thread sample counts](diffusiongemma-metal-encoder-sample.csv)

For new CLI runs, `--json-timing` records `media_projection_ns` within `load_and_prompt_ns`. After preparation, `prompt_prefill_ns` measures encoding the original prompt, `refinement_ns` sums canvas initialization and refinement through each commit decision, and `committed_block_encode_ns` measures encoding finalized blocks into KV before the next block. A one-block request records zero for committed-block encoding. These are host elapsed durations with the synchronization already required by generation.

The retry-corrected Metal development CLI completed all four BF16 inputs on the 36 GiB M4 Max. Its prompt IDs matched the prior public CLI in all four cases. Invoice and both video outputs reproduced every token and visible byte, with 2, 4 and 5 refinement passes. The LSM explanation committed 512 tokens in two blocks and 28 passes, sharing the first 10 output IDs with the prior 25-pass run. Its first commit took 1,548.876 s, and total time was 2,255.719 s. Peak physical footprint was 23.75 GiB versus 28.05 GiB previously. These are single runs with host compilation active. The long result changes the generated text and leaves the latency target open. [Per-input results and output digests](diffusiongemma-streamed-expert-metal.csv)

Glowworm cancelled a BF16 soft-embedding projection between the first and second 16-row tiles, then retried on the same loaded checkpoint. The relative L2 for tiled versus untiled soft embeddings was 0.000320. The measured signal error relative to the reference fixture was 0.000465. This test exercised one projection inside refinement. HTTP disconnect and retry require independent endpoint checks.

On the M4 Max, importing streamed expert slices into shared Metal buffers produced the same complete first-pass logit hash as the original upload in four interleaved runs. Original process times were 61.93 and 65.97 s, compared with 56.09 and 51.51 s for shared buffers. Peak physical footprint increased by about 200 MiB. Both paths still matched 165/256 reference argmax positions with relative L2 0.215644. End-to-end generation with this upload schedule is undergoing separate qualification. [Four checkpoint runs](diffusiongemma-metal-shared-expert-upload.csv)

### Resident serving and Linux expert reads

The first resident BF16 CUDA HTTP run was denied before model construction. The mapped-bank path requested 53,493,626,112 host bytes for loading. Live admission had 47,715,229,696 bytes available after its reserve. The new Linux expert path reads each selected extent from the already-open GGUF descriptor and releases the input staging after upload. Only banks using that path are subtracted from mapped weight residency. On Glowworm, layers 0 and 5 passed the real BF16 encoder and decoder feed-forward checks with routed experts enabled. Routed-output relative L2 was 0.004137–0.004400, and final feed-forward relative L2 was 0.002331–0.002985. The test's peak process RSS was 615,344 KiB. Full serving peak and latency require a complete request. [Layer and route errors](diffusiongemma-linux-streamed-experts.csv)

The resident HTTP adapter now passes finalized blocks to text streaming and reserves KV, scratch and media projection workspace before execution. The projector uses the checkpoint-specific image resampling and video marker formatting from CLI qualification. Focused tests cover projector-dependent image/video discovery, exclusion of audio and the exact video-marker separator. End-to-end HTTP responses and cancellation/retry remain under qualification.

### Resident HTTP admission with the vision companion

The M4 Max development server previously rejected even the Paris text prompt when the real BF16 vision companion was installed. Its HTTP response reported `INCOMPATIBLE_MODEL` because the manifest supplied a fallback hidden width of 768. The selected GGUF instead declares `diffusion-gemma.embedding_length = 2816` and stores `token_embd.weight` with dimensions [2816, 262144]. The companion declares a 1,152-wide vision tower, 2,816-wide projection and stores `mm.input_projection.weight` with dimensions [1152, 2816].

Commit `40f0048466` reads the selected diffusion decoder's width during serving admission. A focused model-manager test presented a 4-wide projector to decoders declaring 4, 8 and 0. Both CUDA and Metal selected the matching pair and rejected both invalid pairs. The rebuilt Metal executable (SHA-256 `6d52b6aa17e022c52f850ef8afe7bcb60e9372cf0feadc4d0fe77d08d5d78de2`) passed the previous geometry check on the real pair. With CPU builds active on the 36 GiB Mac, live model-load admission then returned HTTP 503 `MODEL_RESOURCE_BUSY`. It requested 9,012,483,168 host bytes and 11,943,184,816 backend bytes. The OS reported 17,008,070,492 bytes available and the configured headroom was 9,663,676,416 bytes. This attempt produced no completion or generation latency.

### BF16 token embedding upload on Metal

Commit `0f9c7afb84` widens the 262,144 × 2,816 token table directly into its final shared Metal buffer. Previously the loader widened the mapped BF16 data into a full host F32 table before device upload. CUDA already uploads compact BF16 data and widens it into a separate F32 device buffer. On these backends, the largest remaining host upload charged during loading is 92,274,688 bytes, down from 2,952,790,016. The resulting mixed-checkpoint Metal load estimate is 6,151,967,840 host bytes plus 11,943,184,816 backend bytes. The expert and vision allocations retain their prior charges.

On the 36 GiB M4 Max, four fresh processes opened the real BF16 checkpoint, uploaded its token table, and gathered token IDs 0, 87,654 and 262,143. All 8,448 values matched the corresponding BF16 bits widened to F32 on every launch. The previous path peaked at 12.065 and 12.066 GB of physical footprint. The shared path peaked at 3.214 and 3.208 GB. These values cover checkpoint open, table upload, gather and readback in an otherwise isolated process. The first launch included cold reads. The focused Metal test also overwrote the input buffer before readback and exercised every Zig allocation failure during upload, wrapper publication and readback. [Per-launch paired measurements](diffusiongemma-metal-embedding-upload.csv)

### From decoder Q/K/V projections to the first router decision

A CPU replay used the frozen Transformers encoder/decoder inputs, real BF16 checkpoint weights and the original 11 prompt and 256 canvas IDs. BF16 embedding lookup, embedding scale and initial canvas RMS normalization reproduced all 30,976 encoder input values and 720,896 decoder input values. Starting from each frozen post-attention residual, the BF16 router reproduced the logits and selected experts for all 534 rows in the four sampled layers. Substituting an FP32 router dot and rounding its output to BF16 changed 13 of 68,352 logits and preserved all 534 selected sets.

The replay then computed both decoder attention layouts from the captured encoder and decoder hidden states. It recomputed Q/K/V, attention scores and softmax, the mixed values, output projection, residual and router. Full attention used its shared key/value projection and proportional rotary frequencies. BF16 matrix multiplication reproduced the frozen Q/K/V, attention, residual and logits exactly for all 256 rows in decoder layers 0 and 5. Using FP32 dots with BF16 publication only for Q/K/V changed the selected set at rows 33 and 191 in layer 0 and rows 116 and 198 in layer 5. Widening every dot changed the same four decisions. Keeping Q/K/V in BF16 and widening the downstream dots preserved all 512 selected sets, with residual relative L2 of 0.000145 and 0.000134. These measurements use Torch CPU operations. In the same-device CUDA diagnostic with reference routing supplied upstream, the first native decoder router matched 2,028 of 2,048 memberships. A production numerical correction still requires a same-device intervention that improves the autonomous first pass. [Per-stage errors and changed canvas positions](diffusiongemma-cpu-qkv-router-boundaries.csv)

The final ReleaseFast Metal HTTP server (SHA-256 `3c5dde9539d844b6ef22fe977211cced853a478710cd4eed579a3ba9e479794d`) confirmed the 18,095,152,656-byte mixed-checkpoint request on the real Paris prompt. At 05:55:29 UTC on December 5 the 36 GiB Mac reported 18,554,258,718 available bytes. After 9,663,676,416 bytes of node headroom, 8,890,582,302 bytes were available for admission. The server returned retryable HTTP 503 `MODEL_RESOURCE_BUSY` before model construction.

The same executable tried the existing BF16-dense/Q8_0-expert checkpoint with the BF16 projector. The requested load remained exactly 18,095,152,656 bytes because the compressed expert banks are streamed and already excluded from resident totals. At 05:58:09 UTC it had 6,957,847,019 bytes available after headroom and returned the same HTTP 503. No generation was admitted for this quantization.

The same final Metal executable admitted the 14,609,147,376-byte text-only BF16 model once memory pressure eased. The first Paris request returned HTTP 200 and `Paris` in 187.727 s including the load. A warm streaming request emitted one content event, `Paris`, at 86.741 s, then stop, usage and `[DONE]` at 86.744 s. A separate 512-token LSM request disconnected after its opening role event. A retry on the same worker returned `Paris` in 121.850 s. The connection close and successful retry were observed directly. The server exposed no cancellation reason specific to that request. The final request capped output at one token, returned empty visible text and reported `finish_reason=length`. The serving worker reached a lifetime peak physical footprint of 22,826,968,376 bytes (macOS `proc_pid_rusage` v4). [Per-request counts and timings](diffusiongemma-metal-resident-text-http.csv)

The same-device replay on Glowworm uses the checkpoint's embedding rows for the 11 prompt and 256 canvas IDs. PyTorch CUDA computed layer 0 encoder prefix K/V, decoder Q/K/V, attention and the router directly, with TF32 disabled. Using BF16 matrix multiplication matched all 32,768 probabilities in the original Transformers CUDA router table bit-for-bit and all 2,048 selected memberships. Widening only Q/K/V dots to FP32 with BF16 publication changed one membership at each of positions 184, 209 and 211, at probability relative L2 0.003115. Retaining BF16 Q/K/V and widening downstream dots preserved all 256 selected sets at probability relative L2 0.002270. Widening all dots changed positions 19, 184 and 209. Peak process RSS was 1,559,680 KiB. The CUDA allocator peaked at 156,540,416 allocated and 180,355,072 reserved bytes. This isolates the first decoder router and leaves the 30-layer native first-logit criterion open. [Same-device projection controls](diffusiongemma-cuda-qkv-router-boundary.csv)

The native fixture can select the shared CUDA BF16 source linear operation for Q/K/V with `ANTFLY_DIFFUSIONGEMMA_TEST_BF16_QKV=1`. The switch exists only in test builds. The candidate takes the same inputs and checkpoint weights as the packaged path and explicitly reports `SourceArithmeticUnavailable` if the backend declines. The full-attention value projection still shares its raw key result.

The following pair reproduces one autonomous 30-layer pass in each mode using the same focused CUDA test executable and unmodified Transformers CUDA fixture. Run from the package directory with `test_bin` pointing to the focused test executable built with the filter below, and `fixtures` pointing to the DiffusionGemma fixture directory. Each invocation has a five-minute time limit. A numerical failure returns a nonzero test status and prints the measured relative L2 and argmax agreement.

```sh
filter='DiffusionGemma whole text model first refinement'
for mode in 0 1; do
    status=0
    env ANTFLY_DIFFUSIONGEMMA_FIRST_REFINEMENT="$fixtures/goal-cuda-router-first.safetensors" \
        ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF="$fixtures/text-bf16.gguf" \
        ANTFLY_DIFFUSIONGEMMA_TEST_BF16_QKV="$mode" \
        timeout --kill-after=5s 300s "$test_bin" --test-filter "$filter" \
        >"qkv-first-pass-$mode.log" 2>&1 || status=$?
    echo "QKV mode $mode exited $status"
    cat "qkv-first-pass-$mode.log"
done
```

### Resident public CUDA HTTP on Glowworm

The public CUDA executable `e6a7e6404781f340f339b1db9f491bdf55c7bea97273c42bfa4a3e7fa9dc57b4` served the verified BF16 decoder and BF16 vision companion through `antfly inference run`. The cold Paris request completed in 164.258 s. The warm stream published “Paris” at 15.665 s and finished at 15.674 s. The one-token request returned one completion token, empty visible content and the length finish reason. The invoice request used 287 prompt positions and answered “The invoice number is 12345.” in 27.819 s. The CUDA worker recorded peak process RSS of 5,898,744 KiB. The highest per-process NVIDIA device-memory sample after text warmup was 15,079 MiB. These counters describe different aspects of GB10 unified memory. [Per-request receipts](diffusiongemma-cuda-public-http.csv)

In a separate cold server process, both the admission and active-generation gauges started at zero and reached one at the first committed text of a 512-token request (190.906 s). The client closed the stream there. Both gauges returned to zero within 30.646 s and the same server then answered “Paris” with a stop finish reason. The queued cancellation counter remained at zero throughout this already-running request. The gauges establish release of the request's resources. [Disconnect measurements](diffusiongemma-cuda-public-disconnect.csv)

On this build, a request containing one MP4 and text received HTTP 400 with `INVALID_MEDIA_LAYOUT` in both clip orders. The streaming endpoint sent the same error after opening its event stream. The DiffusionGemma request validator counted video frames as image attachments while checking for mixed inputs. Revision `0a6ee4e8c0` checks for explicit image attachments in that branch.


On Glowworm, the baseline and candidate ran all 30 encoder and decoder layers against the original Transformers CUDA logits using the same focused binary (SHA-256 `3ab1d59538a192b166bac15f6a53c83ad3d168efc5b1a97ca725a2cde537b428`). Each received the 11 prompt IDs and 256 canvas IDs and computed its own routing. The fixture opened the same BF16 cuBLAS handle for both runs. The default reproduced **159/256** argmax and relative L2 **0.260621**. BF16 Q/K/V produced **42/256** and **0.335414**. Both failed the 0.03 first-logit criterion. The local first-router improvement did not carry through the autonomous model. Production retains the original arithmetic. The per-run times include model loading and value comparison, and the public CLI was compiling concurrently. [Per-mode timings, process RSS and numerical results](diffusiongemma-cuda-autonomous-qkv.csv)

### Resident HTTP video layout and media scratch admission

The CUDA HTTP path previously reported `INVALID_MEDIA_LAYOUT` when a request contained one MP4 and a text instruction. Commit `0a6ee4e8c0` checks the actual image attachments in the resident DiffusionGemma session. The shared `hasImages()` method also recognizes video frames and therefore could not distinguish these cases. A focused test with the real BF16 projector and forward MP4 passed media preparation for both Metal and CUDA backend policies. It checked the retained video, absence of image attachments, token allowance and workspace reservation.

The corrected Metal release binary (SHA-256 `82c2274b5fd85e847809e0db67bab1ea65ddd62b8a6f1e9e65500595d90f749b`) loaded the real mixed BF16 checkpoint under default live admission. On the 36 GiB M4 Max, automatic host, backend and combined budgets were each 28,991,029,248 bytes. KV was 3,221,225,472 bytes and scratch was 2,147,483,648 bytes. The forward MP4, reverse MP4 and invoice reached request admission and reported `MODEL_RESOURCE_LIMIT` with budget `scratch`. Their respective scratch requirements were 2,677,308,153, 2,677,308,112 and 2,431,773,817 bytes. The video layout error no longer occurred. These requests stopped before media generation.

Raising only scratch to 4 GiB let the real video request enter projection. A worker stack sample on M4 Max showed `gemma4_video.encodePortable` stopped at the projector's resident-weight probe inside `MetalCompute.loadWeight`. The DiffusionGemma runtime had created a hosted weight store without initializing its prefetch mutex. Commit `8c2190bb4a` uses the existing Metal `BackendContext` constructor and destructor. The hardware regression confirmed a missing resident projection weight now returns `MissingWeight`, allowing lookup in the companion GGUF. A separate device test completed the actual forward MP4 through the full BF16 projector in five seconds including test overhead and produced positive frame-token counts and 2,816-wide projected embeddings.

On the local M4 Max, the corrected ReleaseFast HTTP server (SHA-256 `782fd958037c20b47ab997e380cce681defa892ee8541514c91c3b9d531ae9a5`) served all three media fixtures from one BF16 decoder and companion. Only `--scratch-budget-mb 4096` was set. The cold forward-video request returned headers at 15.188 s, sent one committed content event at 209.582 s and finished at 209.596 s. It correctly named red, yellow, green, blue. The warm invoice returned 12345 in 110.140 s. The reversed clip correctly named blue, green, yellow, red in 235.919 s. All three returned HTTP 200. The worker reached 23,262,391,264 bytes of kernel-reported lifetime peak physical footprint across the requests. These are individual HTTP measurements, with no paired diffusion-fork baseline. [Request durations, counts, exact output and sampled worker footprint](diffusiongemma-metal-resident-media-http.csv)

The same mixed Metal worker then completed a warm Paris request in 76.037 s. Its streaming response sent the single visible delta “Paris” at 74.957 s and finished at 74.965 s. A client opened a 512-token LSM request and disconnected after receiving the role event. The admission gauges were initially zero, read one request and four units while the stream was open, and still held those values 29.957 s after close. They first read zero again at 30.460 s, before a new request was sent. The queued cancellation counter stayed at zero. A retry returned “Paris” in 83.988 s. With a one-token limit the model emitted no visible text, reported one completion token, and stopped with reason `length` in 73.750 s. [Mixed worker text and limit receipts](diffusiongemma-metal-mixed-http-lifecycle.csv)

Wolfspider, a second 36 GiB M4 Max, ran the same executable, inputs and verified BF16 decoder and projector with its weights on an external T9 SSD. Its cold forward stream returned headers at 91.779 s, emitted the expected colors at 572.753 s in one visible delta and completed at 572.762 s. The warm invoice completed in 281.050 s and the reverse clip in 554.500 s. On both Macs the three HTTP responses had identical visible text and usage counts. Wolfspider’s worker reached 23,354,024,816 bytes of lifetime peak physical footprint across the media cases. These host timings each represent one request per fixture. [Measurements from both Macs](diffusiongemma-metal-resident-media-http.csv)

### Corrected public CUDA video endpoint

Glowworm rebuilt the full public ReleaseFast CUDA executable from `0f9c7afb84` plus the video-layout change in `0a6ee4e8c0`. Its SHA-256 was `f45ef16554c5adacf9b01537207e46a91f078b3329a1138e49060c3792a5ab20`. The previously rejected MP4 request bodies each produced HTTP 200 with 307 prompt positions, 27 completion tokens and a stop finish. The cold reverse clip returned blue, green, yellow, red in 75.594 s. The warm forward clip returned red, yellow, green, blue in 36.499 s. Repeating the forward request over SSE published committed text at 35.333 s and finished at 35.346 s, including usage and `[DONE]`. The native CUDA worker's peak process RSS was 6,975,680 KiB. The largest of 72 per-process NVIDIA device memory samples was 16,401 MiB. This is one measured suite with 16 GiB configured scratch. [Three public HTTP receipts](diffusiongemma-cuda-public-video-http.csv)

Wolfspider’s mixed worker also returned “Paris” in 193.100 s, streamed it in 189.331 s, and answered the post-disconnect retry in 165.417 s. After the role-event disconnect, admission held one request and four units at 29.774 s and first read zero for both at 30.425 s. The queued cancellation counter stayed at zero. The one-token request returned HTTP 200 with one completion token, empty visible content and finish reason `length` in 177.190 s. [Lifecycle receipts for both Metal workers](diffusiongemma-metal-mixed-http-lifecycle.csv)

### First Metal divergence from the frozen CPU refinement

On the 36 GiB M4 Max, all 11 encoder and 256 decoder embedding lookups and scaled embedding values exactly matched the frozen BF16 checkpoint. The first encoder mismatch appeared at layer 0 input RMSNorm (5/30,976 BF16 values). The first decoder mismatch appeared earlier, at the self-conditioning RMSNorm immediately after canvas lookup (350/720,896 values). By the layer 0 Q projection, 27,798/1,048,576 decoder values differed. Substituting just the original normalized hidden states reduced that count to 368. The default first encoder router independently matched all 88 expert memberships, while the first decoder router missed eight out of 2,048 over eight rows.

The existing 256-thread SIMD4 RMS reduction was tested at the model’s 2,816-wide RMS boundaries and separately at the first canvas RMS boundary alone. Using it throughout made all 720,896 initial decoder values exact and left two differing after weighted input normalization. The first decoder Q projection then differed at 501 values. Neither change improved autonomous 30-layer logits. All runs used the same ReleaseFast full-pass binary, prompt, canvas and BF16 weights. Production keeps its existing RMS scheduling.

| Metal RMS schedule | First decoder router exact rows / 256 | Full argmax matches / 256 | Full relative L2 |
|---|---:|---:|---:|
| Default | 248 | 165 | 0.215644 |
| Parallel at width 2,816 | 253 | 86 | 0.235768 |
| Parallel at first canvas only | 249 | 100 | 0.258738 |

The logit qualification threshold remains 0.03. The full-pass comparison executable had SHA-256 `52cf8ea882dbefaa2fe99916abd5261d1027c002feaa4cf91a6e54915d2b9b17`. All three first-router measurements included the native encoder prefix. [Per-operation value counts, relative errors and routing differences](diffusiongemma-metal-first-layer-rms.csv)

To reproduce the default boundary check, use the pinned checkpoint, original CPU refinement capture, its sliding-attention projection capture (including encoder hidden states), and layer output directory. The capture script verifies the reference embedding and normalized hidden tensors before forming independent BF16 Q/K/V projections with Torch CPU. Set `ANTFLY_DIFFUSIONGEMMA_FIRST_LAYER_FIXTURES` to its output directory and `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF` to the full BF16 generator, then run the inference test filtered to `DiffusionGemma first layer BF16 projection boundaries`. Qualification used Torch 2.14.1 with two CPU threads; encoder and decoder fixture SHA-256s were `7209a5a657ca444b2a913e5de2b3972ccfc8dcda8bd5b51256cdffbcf6a3decc` and `078e683b0d5a53deaaa6df53bd13bf037b9d1fca90cd830b7a81c1949f3ea88c`. [First-layer reference capture](../capture_diffusiongemma_first_layer.py)

### Metal route margins and propagation through all 30 layers

The stored CPU/CUDA Transformers references have identical prompt and canvas IDs, and each device’s two saved logit captures are bitwise identical. Across 67,108,864 logits, Torch FP32 reproduces the historical relative L2 of 0.253635 against CPU. An independent FP64 sum over eight canvas rows at a time gives 0.253867 against CPU and 0.250929 against CUDA. Their argmax agrees at 152/256 positions. Their first decoder router chooses different top-eight sets in 22/256 rows, all tied at the CUDA cutoff. Across 30 decoder layers, 4,898/7,680 token-layer rows have different sets. Of these, 3,956 have a positive CUDA probability gap between eighth and ninth place. [Reference router counts and margins by layer](diffusiongemma-cpu-cuda-route-margins.csv)

On M4 Max, four ReleaseFast runs of one checkpoint-backed executable recorded the native router’s selected experts, the raw-logit margin between eighth and ninth place, and each layer’s output relative to the frozen CPU hidden state. The route intervention replaces IDs and scaled weights after measuring the native selection. The hidden-state intervention supplies the original hidden state to the following layer. It keeps native normalization, projection and cache computations and leaves the last layer and output head native. Each intervention uses data from the frozen reference.

| Reference intervention | Full-logit relative L2 | Argmax matches / 256 | Different native decoder router rows / 7,680 |
|---|---:|---:|---:|
| None | 0.215644 | 165 | 4,296 |
| Expert IDs and weights | 0.030387 | 243 | 1,080 |
| Hidden states between layers | 0.013079 | 247 | 240 |
| Both | 0.007271 | 250 | 240 |

The autonomous decoder first exceeds 0.03 hidden-state relative L2 at layer 5 (0.040654). Its attention, shared FFN and routed FFN outputs have errors 0.020024, 0.012943 and 0.098629 respectively. Supplying reference routes throughout reduces layer 5 routed FFN error to 0.006423. With only reference hidden inputs, decoder layer 24 has the largest local hidden-state error (0.018710). Supplying the same inputs and exact routes reduces that layer to 0.003379. Of the 240 native decoder route mismatches on reference hidden inputs, 179 occur at tied cutoffs and 61 at positive margins. The production qualification criterion remains 0.03 on autonomous logits. The ReleaseFast trace binary had SHA-256 `22e3195639b7aa7a3751a398541af025ff2e0cf85575f0c504bab6e184abf821`. [All measured native route margins and hidden-state errors, with branch outputs at layers 0 and 5](diffusiongemma-metal-depth-routes.csv)

### Grouped expert reduction on frozen and autonomous activations

The pinned Transformers checkpoint uses eager attention and the `grouped_mm` expert implementation. The latter groups token/expert pairs for the projections, multiplies the BF16 down projection by the FP32 routing weight, restores token/top-eight rank order, sums in FP32, then casts to BF16. Native streamed experts round each product and each partial sum to BF16 in ascending expert-ID order. The reference capture now pins and records both implementations.

An independent CPU replay loaded just the layer 24 weights and the original encoder/decoder layer 23 outputs. It computed the encoder prefix first and supplied this cache to the decoder. Grouped execution reproduced all 30,976 encoder and 720,896 decoder layer 24 output values exactly. Switching the CPU expert implementation to eager already changed 6,833 encoder output values (relative L2 0.002224). This verifies the expert implementation used for this fixture.

On M4 Max, supplying the **same reference residual, eight IDs and eight weights** to the native layer 24 routed branch gives the following errors against the original CPU post-normalized routed output. Each 256-row FP32 rank buffer required 22 MiB. FP32 streaming in expert order required no rank buffer.

| Weighted expert reduction | Layer 24 encoder relative L2 | Layer 24 decoder relative L2 | Autonomous full-logit L2 / argmax matches out of 256 |
|---|---:|---:|---:|
| BF16 product and partial sums, expert order | 0.004441 | 0.004769 | 0.215644 / 165 |
| FP32 product and sum, top-eight rank order | 0.001001 | 0.001113 | 0.222355 / 127 |
| FP32 product and sum, expert order | 0.001001 | 0.001113 | 0.211303 / 149 |

On Metal, supplying the previous reference hidden states and routing throughout reduced the grouped rank-order logit error to 0.007148 (249/256). The same intervention with the native BF16 mix gave 0.007271 (250/256). Independent Glowworm CUDA runs using the original CUDA reference and their own routes gave 0.260621 (159/256) with the BF16 mix and 0.292725 (68/256) with the FP32 rank-order mix. Their process times including loading and comparison were 58.70 and 43.37 seconds and peak RSS was 6,055,940 and 6,056,348 KiB. These single runs qualify numerics. Both devices retain their production reduction.

To check the isolated expert branch, capture the desired layer with `--layer-output-dir` and `--layer-output-index 24`, set `ANTFLY_DIFFUSIONGEMMA_ISOLATED_EXPERT_FIXTURE` to one encoder or decoder layer capture and `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF` to the BF16 generator, then run the inference test filtered to `routed experts on reference residual and routes`. The two verified layer 24 fixture SHA-256s were `23eb0b212a9b5ece5452256a02185c0829178627aa29a6e993f6ba9edb3496a2` (encoder) and `7a915e29dc14b45eebc637dc1c58b567f2d2dbde133096ae15c6d59695792478` (decoder). The Metal and CUDA full-pass mixed-reduction trial executables had SHA-256s `48410987d4bcf978519e4d9b38aa2ac277f27c70f59681dcc46eb4405c22d007` and `b14c7cda56fd9a776557c72072aef2874ed9569f3554c303d8aa006fcff03a7c`, respectively.

### Joint precision and routing on CUDA and Metal

On Glowworm, the joint experiment used cuBLAS BF16 inputs and output for every dense projection, including Q/K/V, the output head, the router and expert projections. It used contiguous BF16 RMS, FP32 expert mixing in top-eight rank order, and the sorted rank order of the pinned CUDA reference. On the original 8,010 CUDA router rows, selecting the lower expert ID at the cutoff reproduced membership in every row. Sorting ties by ID reproduced all eight ordered IDs for 5,196 rows. Gathering experts strictly above the cutoff, then tied experts, then applying a 32-lane bitonic sort reproduced the ordered IDs for all 8,010. All of these router checks used the original probabilities. On the M4 Max, the joint trial used MPSGraph BF16 matrix multiplication, the 2,816-wide SIMD4 RMS reduction, the original CPU reference partition and FP32 rank-order mixing.

| GPU / mode | First-logit relative L2 | Argmax matches / 256 | Test process time (s) | Peak process RSS (MiB) |
|---|---:|---:|---:|---:|
| Glowworm control | 0.260621 | 159 | 59.26 | 5,914 |
| Glowworm joint | 0.586284 | 36 | 79.93 | 6,019 |
| M4 Max control | 0.215644 | 165 | 60.49 | 4,949 |
| M4 Max joint | 0.297927 | 83 | 78.06 | 8,810 |

Each GPU's pair ran the same executable and independently chose all its expert routes. The Metal trial used host staging for the MPSGraph diagnostic. These times cover model startup and comparison. The logit gate remains 0.03. The CUDA pair used binary SHA-256 `0be9015cfcecb0643296f06b439763cba40e860702ce2c72bedb836493d0b44e`, the Metal pair `7433eeacc55648984b366d5ebf82a6cfc7541cad3208ac26aa2f6acc8867f6f9`.

An independent Transformers CUDA layer-zero run reproduced the original full model’s router probabilities, eight ranked IDs and scaled weights exactly in all 11 encoder and 256 decoder rows. The packaged 2,816-wide CUDA RMS kernel exactly matched Torch CUDA on the captured embedding and layer inputs for the 11/256 rows, including the checkpoint’s learned scale. The joint native Q/K/V projections reproduced **every raw encoder and decoder value** on both native and teacher-forced inputs. The first observed difference was further inside attention. Joint decoder attention differed in 31,687/720,896 values (relative L2 0.000537). The control differed in 82,791 (0.000894). The joint selector matched all 256 decoder sets, the control 236. With the original residual and routing supplied directly, joint routed FFN outputs were exact on the encoder and differed at only 32/720,896 decoder values (0.000003388). Both joint shared FFN outputs were bit-exact. The full-pass regression cannot be attributed to a broken layer-zero BF16 Q/K/V implementation. [Paired chain and teacher-forced measurements](diffusiongemma-cuda-joint-first-layer.csv)


### Layer-scalar publication

Transformers multiplies the layer state by its learned scalar in place in BF16. The native `LayerFeedForward.finish` returns the F32 product and `Layer.afterAttention` immediately rounds it to BF16. The layer-zero trace’s `unpublished_scaled_hidden` rows observe the F32 product inside the helper. The independent feed-forward fixture now includes the same final publication as serving.

Using the exact reference sum before scaling and the layer-zero scalar of 0.06884765625, F32 multiplication differed from the source output in 30,277/30,976 encoder values and 707,749/720,896 decoder values on CUDA. Rounding that product to BF16 reproduced all 751,872 values. The independent CPU fixture also reproduced every output after rounding. A duplicate native publication inside the helper reproduced the same autonomous relative L2 and argmax counts as production on both GPUs, with both the default and joint numerical settings.

### First differing attention operations

A hook on the pinned Transformers CUDA call verified eager attention, scaling 1.0, zero dropout and no attention softcap in both stacks. The encoder used its causal mask; the decoder attended to its current canvas and the encoder prefix. Torch repeated K/V across query heads, computed QK in BF16, applied the mask, calculated softmax in FP32 and cast back to BF16 before multiplying values. The captured probability matrix exactly matched an independent application of those operations.

In the joint native encoder, the first differing attention operation was the probability/value dot (1/45,056 output values). In the decoder, the three head normalizations were bit-exact. Each 65,536-entry sine and cosine table differed in 32 places. This changed 220 rotated query values and 117 key values; the value tensor stayed exact. With exact reference operands supplied separately to each operation, the score dot differed in 113/1,093,632 values, softmax publication in 37/1,093,632 and the probability/value dot in 157/1,048,576. The BF16 output projection on an exact reference value mixture reproduced all 720,896 outputs. [Native and jointly changed operation counts and errors](diffusiongemma-cuda-attention-internals.csv)

### Rotary frequency construction

The pinned implementation computes a power in FP32, then takes its FP32 reciprocal. The 256-wide sliding layer uses a base of 10,000. The global layer uses 64 active frequency pairs and a base of 1,000,000, with exponent denominator 512. The native implementation computes its F32 power with Zig and uses an adjusted theta for the 128 active global lanes.

A portable trial evaluated the power in F64 using the original base and physical frequency dimension, rounded the denominator to F32, then performed the F32 reciprocal. It reduced different inverse frequencies from 64/128 to 1/128 in sliding attention and from 19/64 to 1/64 in global attention. At positions 0–266 every resulting BF16 sine and cosine matched the reference for both attention types. Reusing the frozen reference frequencies with Zig’s normal trig functions also reproduced all observed CUDA coefficients at those positions. [Short positions and 14 extended positions](diffusiongemma-rotary-coefficients.csv)

A separate CPU check applied the same Torch trig functions to the current, trial and original frequencies at every position from 0 to 262,143. In sliding attention the number of different BF16 cosines fell from 2,661,683 to 891 and sines from 2,663,048 to 971. In global attention the corresponding counts fell from 2,160,679 to 103,656 and 2,161,123 to 103,664. Counts include each active frequency once, before duplicating the rotary halves. [Counts over the full configured position range](diffusiongemma-rotary-context.csv)

| Backend / arithmetic | Original full-logit L2 / argmax matches | Trial L2 / argmax matches |
|---|---:|---:|
| CUDA production arithmetic | 0.260621 / 159 | 0.267806 / 120 |
| Metal production arithmetic | 0.215644 / 165 | 0.183682 / 140 |
| Metal joint arithmetic | 0.297927 / 83 | 0.281778 / 118 |

All argmax counts are out of 256. The CUDA and Metal production-arithmetic pairs used the same binary per backend. CUDA joint-plus-rotary failed twice during primary-context creation before model load. The portable change remains experimental. The rotary executables had SHA-256s `dd14c9f846dde412638807bb4843f68f3e0b22a7a3ab9d0b80bb73cd9cdcec57` (CUDA) and `54e26ec33d7b552343ab4810a3b55ffba2fe3885effdd5e7f37a305aa1889e2c` (Metal).

#### Metal BF16 batched attention products

The Metal trial used MPSGraph BF16 batched products for both query × key and attention probability × value. Its layer-zero test compared the native path against a CPU Transformers capture that independently reproduced the original ordered router weights, IDs and final layer outputs. All 62 reported layer-zero metrics were identical between joint-plus-rotary arithmetic and that arithmetic with the batched products enabled. The full first pass used the same 11 prompt and 256 canvas tokens.

| Native Metal arithmetic | Relative logit L2 vs Transformers CPU | Argmax matches / 256 |
|---|---:|---:|
| Serving control | 0.215644 | 165 |
| Batched products alone | 0.242059 | 139 |
| Joint plus rotary | 0.281778 | 118 |
| Joint plus rotary plus batched products | 0.261301 | 132 |

Both batched-product trials missed the 0.03 gate. The serving control, standalone trial and combined trial ran from executable SHA-256 `ebb75733e9b18d60ca7e52208ab02a0a67e3fe945e62590fd9283cc52ae9c7e9`. The joint-plus-rotary control is the paired rotary experiment above.

#### First-pass reference on the same Metal device

The M4 Max ran PyTorch 2.14.1 and Transformers 5.25.1 on MPS with eager attention, grouped expert matrix multiplication, BF16 weights and `PYTORCH_ENABLE_MPS_FALLBACK=0`. To fit in 36 GiB, the capture interleaves the upstream encoder and decoder at each of 30 layers. Decoder layer *i* needs only the prefix keys and values from encoder layer *i*. Each layer shares its expert banks between encoder and decoder and loads the checkpoint’s distinct output scalar for each side. The input contains the original 11 prompt and 256 canvas IDs and fits entirely inside the sliding window. [Streamed reference capture](../capture_diffusiongemma_streamed_reference.py)

Both sides' initial scaled embeddings matched the original fixture bitwise. Shapes and source BF16 dtypes matched for all 687 mapped tensor names checked against Google’s safetensors revision `cd40195554d3cfcb56f34b9adfb66efc790ed5b6`. All 4,122 sampled scalar comparisons were exact. Two independent captures of all 67,108,864 first-pass logits produced the same safetensors SHA-256, `4ff9b6c2c26e0cec406d8b583f4b8027e9ccd65e904caf9e15af9a08a02d2b7c`. Capture times were 68.19 and 85.15 seconds. Peak process physical footprints were 4.46 and 4.43 GB. These figures cover the qualification utility.

| Compared logits | Reference | Relative L2 | Argmax matches / 256 |
|---|---|---:|---:|
| Transformers MPS | Transformers CPU | 0.313320 | 118 |
| Native Metal, serving arithmetic | Transformers MPS | 0.227060 | 79 |
| Native Metal, serving arithmetic | Transformers CPU | 0.215644 | 165 |

The native Metal first pass misses the 0.03 gate on both references. Relative L2 uses the norm of the reference column as its denominator.

```sh
PYTORCH_ENABLE_MPS_FALLBACK=0 python capture_diffusiongemma_streamed_reference.py \
    /path/to/checkpoint-config /path/to/text-bf16.gguf \
    /path/to/reference-refinement.safetensors /path/to/reference-mps.safetensors
```

A third capture recorded all 8,010 MPS router rows and every layer output and produced the identical full-logit artifact. Sorting by descending probability with lower expert IDs first on ties reproduced every ordered top-eight selection in the capture, including 1,192 rows with a tied eighth-place cutoff. The following paired native tests use the MPS capture as the reference throughout.

| Native Metal arithmetic | Relative L2 | Argmax matches / 256 |
|---|---:|---:|
| Serving control | 0.227060 | 79 |
| Serving arithmetic with MPS tie ordering | 0.351426 | 173 |
| Joint arithmetic with CPU partition | 0.397090 | 63 |
| Joint arithmetic with MPS tie ordering | 0.324535 | 178 |
| Serving arithmetic with exact MPS expert IDs and weights injected | 0.033284 | 238 |

The four autonomous rows used the same executable, SHA-256 `a97e5020385925f1a6f7739508f217a44efba02c85df69388d9a175815120621`. Joint arithmetic includes the BF16 dense projections and attention products, SIMD4 RMS, tested rotary frequencies and FP32 rank-order expert accumulation. The diagnostic route intervention used executable `48410987d4bcf978519e4d9b38aa2ac277f27c70f59681dcc46eb4405c22d007`. With serving arithmetic the MPS tie rule reduced the layer-zero decoder routed-branch error from 0.046577 to 0.022656. It also raised the full-logit relative L2 despite increasing argmax agreement. All five runs exceed 0.03. [Per-layer route and hidden-state errors](diffusiongemma-mps-reference-depth.csv)

#### Localizing the Metal first-pass error on the MPS reference

Serving arithmetic first diverged at the encoder’s input normalization (5 of 30,976 BF16 values) and the decoder’s unweighted input normalization (350 of 720,896). The pinned PyTorch Metal implementation splits each 2,816-wide reduction over segments, then combines its partials. Reproducing the reduction order matched all 267 FP32 means, inverse scales and every published BF16 weighted output on exact inputs. A diagnostic native implementation eliminated every encoder and decoder input-normalization and Q/K/V projection difference in the joint setting. This control used strict FP32 host arithmetic to isolate the operation. Its SHA-256 was `df19eaf946cce49a342c519f39d061b958620367604a375cf8bba369058871c8`. [PyTorch reduction dispatch](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/mps/operations/ReduceOps.mm) · [PyTorch Metal reduction kernels](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/mps/kernels/ReduceOps.metal)

The next three differences were in normalization of the decoder heads. Of 1,048,576 Q values, 22 differed. Of 524,288 K and V values each, 19 and 17 differed. Applying the dispatch order for these head dimensions eliminated all three. On the resulting exact attention scores, 34 of 1,093,632 decoder probabilities still differed. Applying MPSGraph FP32 softmax with the reference rank and axis eliminated those differences. Every captured layer-zero encoder and decoder attention value, residual, router logit and all 2,136 selected expert memberships then matched the original MPS reference. The shared feed-forward outputs also matched. The first remaining measured discrepancy was the routed branch, with output relative L2 of 0.000004798 for the encoder and 0.000066810 for the decoder. [Paired first-layer measurements](diffusiongemma-mps-layer-zero.csv) · [PyTorch MPS softmax](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/mps/operations/SoftMax.mm)

| Native arithmetic against MPS | Autonomous logit relative L2 | Argmax matches / 256 |
|---|---:|---:|
| Joint with MPS ordering | 0.324535 | 178 |
| Plus split 2,816-wide RMS | 0.240317 | 116 |
| Plus head RMS and reference softmax | 0.311357 | 170 |

Each adjacent pair ran from the same executable. The second binary reproduced the split-RMS control. The local fixes reproduce the measured attention and routing operations at layer zero. All three autonomous passes miss the 0.03 gate.

For a layer-by-layer media comparison, pass the projected embeddings and media token ID to the streamed reference and set `--hidden-output-dir` to a fresh directory. It writes the encoder and decoder outputs as little-endian FP32 files named `encoder-00.f32` through `decoder-29.f32`, using the same layout as the native focused test's `ANTFLY_DIFFUSIONGEMMA_TEST_LAYER_DUMP`. On the 287-token invoice, collecting all 60 outputs preserved every one of the 67,108,864 final logits. Repeating the uninstrumented upstream MPS invocation also reproduced every logit. The existing 29-segment reduction order matched all 287 input-normalization means and all BF16 outputs for layer zero. [Invoice controls](diffusiongemma-metal-upstream-media-controls.json)

The streamed reference accepts `--layer-output-dir` and `--layer-output-index` together. On MPS, selecting layer zero reproduced the same full-logit SHA-256 and all nine independently captured tensors on each side, including the residual, IDs, scaled route weights, routed FFN output and final layer output. The encoder fixture SHA-256 was `6658030f757f6184c8e396c09bf336d12fe4f7ce2c6deb06cbb6c9e659de1d07`. The decoder fixture was `db79d2fa74bd294ca7698aa0ce270775da8c282fc535096e876b5c1fbeca67f4`. Either safetensors file can be supplied directly to `ANTFLY_DIFFUSIONGEMMA_ISOLATED_EXPERT_FIXTURE` to exercise the native expert branch on an exact reference residual and exact routes.

#### Integrated public CUDA two-block repeat

Glowworm ran the complete public binary at revision `79a8a88839` against the same BF16 LSM fixture and default refinement policy. It produced the same 45 prompt IDs, both 256-token blocks and all 2,457 visible bytes as the previous public run. It exited successfully at the 512-token length limit after 36 refinement passes. The first commit arrived at 265.157 s, and visible output grew from zero to 1,156 bytes. The second commit completed generation at 496.115 s. Whole-process wall time was 496.622 s and peak process RSS was 5,833,164 KiB. The product reported 30.537 s of prompt prefill, 444.291 s of refinement and 6.308 s of committed-block encoding. The two native timings are single runs under different host conditions. [Integrated binary, block hashes, streamed event boundaries and stage timings](diffusion-cuda-combined-public-two-block.json) · [Earlier public baseline](diffusion-cuda-public-cli-two-block.json)

#### Same-device Metal first-refinement parity

On the 11-token prompt and 256-position canvas, native Metal qualification arithmetic reached 256/256 argmax agreement with the pinned Transformers MPS reference. Relative L2 across 67,108,864 logits printed as 0.000000 against the existing 0.03 threshold. The model computed its own hidden states and routes. Passive comparisons measured zero relative error to nine decimal places across all 60 encoder/decoder layer outputs, and every one of 8,010 routing rows selected the same expert set.

| Native configuration | Logit relative L2 | Argmax matches / 256 |
|---|---:|---:|
| Serving control | 0.227060 | 79 |
| Joint source arithmetic through head RMS and softmax | 0.311357 | 170 |
| Plus pairwise normalization of the eight selected probabilities | 0.187353 | 181 |
| Plus packed expert gate/up projection | 0.273802 | 166 |
| Plus singleton BF16 matrix-vector projection | 0.000000 | 256 |

The last two measurements used the same binary. PyTorch's MPS grouped matrix multiply dispatches one-row expert groups to a vector kernel. On the layer-zero fixture, reproducing that accumulation order removed all remaining projection differences for the 19 encoder and nine decoder singleton experts. The full layer-zero comparison also covered 21 encoder and 62 decoder experts with multiple rows. The working configuration stages tensors through host memory for precision control. Serving performance and CUDA first-refinement parity remain separately measured. [Per-operation expert measurements](diffusiongemma-mps-first-expert-projections.csv) · [PyTorch grouped matrix multiplication](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/GroupedMMUtils.h) · [MPS vector kernel](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/mps/kernels/Gemv.h)

Removing the layer and routing comparison readers and using the stock Metal backend reproduced all 256 argmaxes. The relative L2 was 1.214443665527166e-7, and the largest absolute difference was 3.814697265625e-6. The native FP32 logit buffer had SHA-256 `409e248eac928afecb55ddd58a81799b3537ac4cf5a124e1b829ecb34256d21a`. The reference logit buffer had SHA-256 `c1866cb9003937ad4ea1b9007720df574b1b89a7cac9e24362a023bf9c08a51a`. Of the 67,108,864 FP32 elements, 51,821,894 had different bit patterns.

To run the native comparison, set `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF` to the absolute BF16 checkpoint path and `ANTFLY_DIFFUSIONGEMMA_FIRST_REFINEMENT` to the absolute MPS fixture path. The fixture contains the prompt IDs, initial canvas IDs and expected first logits. The test opens the expected logits after model execution. Build the qualification provider from the repository root on Apple Silicon and run the standard focused inference test.

```sh
cd zig/pkg/inference
mkdir -p .zig-cache
clang++ -std=c++17 -O2 -fobjc-arc -dynamiclib \
  -framework Foundation -framework Metal -framework MetalPerformanceShaders \
  -framework MetalPerformanceShadersGraph scripts/gemma4/diffusiongemma_mps_reference.mm \
  -o .zig-cache/libdiffusiongemma_reference.dylib
export ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE="$PWD/.zig-cache/libdiffusiongemma_reference.dylib"
zig build test-inference-focused -Doptimize=fast -Dmetal=true -Dpjrt=false \
  -Dtest-filter='DiffusionGemma whole text model first refinement'
```

These measurements selected the provider in the checkpoint qualification test. The public Metal CLI measurement below selected it through the production entry point. [Native arithmetic selection](../../../src/architectures/diffusion_gemma_mps_reference.zig) · [Metal qualification provider](../diffusiongemma_mps_reference.mm) · [Transformers reference capture](../capture_diffusiongemma_streamed_reference.py)

The integrated qualifier reproduced the native and reference logit digests above from an independently linked executable. It completed in 74.60 s with 8,223,227,904 bytes peak RSS and 22,312,338,208 bytes peak physical footprint. These single-process measurements include model load and validation. A short, independent matrix probe briefly shared the device during this repeat.

A second first-pass comparison used the same prompt and rotated the 256 initial canvas IDs left by 37 positions before capturing a fresh Transformers MPS reference. The native qualifier again agreed at all 256 argmax positions. Across 67,108,864 logits, relative L2 was 1.1838398121313111e-7 and maximum absolute error was 3.814697265625e-6. Native and reference raw FP32 SHA-256s were `e6c0b54de88cfb831e28652ae06b875fed3cb85ad7388804166d9ae3664e6663` and `c481e9dca6c0640b81584e6d7a54be70cc821a9265634a0e901523b0ac1acafa`. The reference safetensors SHA-256 was `a1c9ecdb011179349208aaae4cd7db4f53c3e68122c3f1b3afb6c999feb27333`.

The Metal provider can bind native F32 buffers directly for checkpoint projections. It packs the operands to BF16 on-device, executes the BF16 graph and exports the BF16 result before widening it on-device. Singleton groups use the same vector accumulation schedule. A control that fused the operand casts into the MPSGraph matrix changed output values. Separating those operations reproduced every element across the four tested matrix shapes (11×2816×4096, 256×2816×128, 7×2816×1408 and 72×704×2816, totaling 290,432 output values).

On the original full first pass, 2,945 projections used resident input and output buffers and 2,474 used host staging. Native FP32 logits retained SHA-256 `409e248eac928afecb55ddd58a81799b3537ac4cf5a124e1b829ecb34256d21a`, with 256/256 argmax agreement. The resident trial took 65.85 s, reached 8,190,181,376 bytes peak RSS and 12,451,407,040 bytes peak physical footprint. The staged qualifier took 74.60 s and peaked at 22,312,338,208 physical bytes. These are single qualification runs including loading and comparison. This run selected the explicit checkpoint-test provider.

The full projection and RMS trial prepared host-origin operands on the GPU, retained already-resident operands and applied the source normalization reductions there. On the standalone 256-, 512- and 2,816-column validation, all 3,160,576 FP32 values matched the ordered host reduction across eleven matrix shapes. The standard build-and-test command above then passed all 23 build steps on the original full checkpoint. All 5,419 projections and 662 RMS operations used device inputs and outputs, with zero staged arithmetic calls in either family. The FP32 logit digest, 256/256 argmaxes and relative L2 of 1.214443665527166e-7 matched the staged qualification. The focused executable had SHA-256 `80d4110501cea806a77c00b7a32460a05a2bed7ac52911480060309a8c16083c` and the provider had SHA-256 `b2fa75d8968ffcb47d4e38e9a8ad44625536a19ca8dcefa12bc4ae622324e596`. The model still transfers probabilities and expert inputs/outputs for route selection, gathering and accumulation. The attention products and softmax use the existing staged qualification provider.

### CUDA BF16 batched attention products

On Glowworm, the first differing source-arithmetic encoder operation had one mismatching probability × value result among 45,056 entries. The five nonzero BF16 products at head 14, row 4, column 255 sum to −0.3271484225988388. Rounding first to FP32 produces the BF16 midpoint −0.3271484375 and then −0.328125. Rounding the sum directly to BF16 gives the captured CUDA result −0.326171875. In the decoder, the ordinary FP32 products differed from the fixed CUDA reference at 113 of 1,093,632 scores and 157 of 1,048,576 value products. A CPU eight-product, 26-bit common-exponent replay with truncation between groups reduced those counts to 1 and 34. [CPU replay](../replay_diffusiongemma_cuda_attention.py) · [Fixture hashes and counts](diffusiongemma-cuda-attention-dot-rounding.json)

With `ANTFLY_DIFFUSIONGEMMA_CUDA_BF16_ATTENTION=1`, the native CUDA adapter repeats the KV heads into the physical source layout, packs both operands as BF16 and calls `cublasGemmStridedBatchedEx` with FP32 accumulation and BF16 output. It widens the result on the GPU. The same operation worked with an independent cuBLAS handle and the one held by PyTorch. The Zig frozen-input test matched all 2,189,200 encoder and decoder score and value outputs. Set `ANTFLY_DIFFUSIONGEMMA_CUDA_ATTENTION_FIXTURES` to the directory containing the two captured safetensors files and run the focused test with the name `DiffusionGemma source CUDA BF16 batched attention products`.

The same native executable also ran the whole BF16 checkpoint twice on the 11-token prompt and its original random 256-token canvas, with autonomous routing each time. The ordinary configuration had a first-pass relative L2 of 0.260621 and 159/256 matching argmaxes. Selecting the exact batched products in isolation gave 0.356832 and 159/256. The full-checkpoint gate remains 0.03. The measured mode is opt-in. [Native and direct cuBLAS receipts](diffusiongemma-cuda-batched-attention.json)

### Combined public CUDA CLI

The combined public CUDA package (SHA-256 `3b741c3f6ea4efd8cc3df157a3b3a2614666eec3d8d3c6ca377cd573574dcce9`) streamed the BF16 LSM answer through `antfly inference generate` in two finalized 256-token blocks over 36 refinements. First committed text took 281.804 s, the process exited at 546.996 s, and peak process RSS was 5.904 GB. Both block hashes matched the previous public executable. A separate request returned Paris at EOS in two refinements, with first visible text at 42.129 s. The same binary also reproduced 512 frozen ordinary Gemma 4 Q4_0 text IDs and both 24-frame temporal color orders. These single launches exercised the ordinary CUDA diffusion arithmetic. [Combined binary, generation timings, IDs and block digests](a4b-diffusiongemma-combined-public-cuda.json)

### CUDA attention probability reduction

The native CUDA attention softmax can use the existing persistent row kernel for up to 1,024 keys. Set `ANTFLY_DIFFUSIONGEMMA_CUDA_WARP_ATTENTION_SOFTMAX=1` to select it. The kernel matched all 1,936 encoder and 1,093,632 decoder probabilities in the frozen layer-zero input after BF16 publication. A device replay that substituted the fast exponential or fast division differed on 28 or 5 decoder entries respectively. To run the frozen check, use the two attention fixture files and the focused test above with both CUDA attention options enabled.

On the full autonomous 11-prompt-token, 256-canvas-token checkpoint, the warp softmax with ordinary attention products improved relative L2 from 0.260621 to **0.226547** and argmax agreement from 159 to **169/256**. With the BF16 batched products selected too, L2 was 0.293158 with 140/256 matches. The native binaries reproduced all 67,108,864 diagnostic logits for their respective settings. All full-checkpoint results exceed the 0.03 gate. [Native executable, fixture hashes, FP32 errors and output digests](diffusiongemma-cuda-native-warp-softmax.json)

### Public Metal CLI first refinement

The streamed Transformers reference accepts Google's sharded checkpoint directory in place of the BF16 GGUF. It reads the original decoder weights and the separate encoder layer scalars one layer at a time. On Glowworm the 11-token CUDA control reproduced all 67,108,864 FP32 logits from a full-model Transformers forward byte-for-byte (SHA-256 `ed140d4382dabe4bf0d2dea0587ffbd6478cb8eaac5da970301a105c0851ad76`). To replay a public CUDA first pass from original weights, use the capture command below with `--device cuda:0` and pass the Google checkpoint directory as both the config and weight source.

The public CLI can select the source-arithmetic provider for a single `antfly inference generate` invocation. Build the provider with the clang command above and set `provider` to the resulting absolute library path. Set `model_dir` to the native BF16 model directory, `config_dir` to the Google checkpoint configuration directory and `scratch` to a writable directory with space for both 256 MiB logit buffers. Run from the repository root with the Transformers MPS reference environment installed.

```sh
ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE="$provider" \
TERMITE_METAL_DUMP_GENERATE_LOGITS_F32="$scratch/paris" \
  antfly inference generate "$model_dir" 'What is the capital of France? Give just the city name.' \
    --backend metal --max-tokens 16 --print-token-ids --print-prompt-token-ids \
    --print-finish-reason --json-timing "$scratch/timing.json"
PYTORCH_ENABLE_MPS_FALLBACK=0 python3 zig/pkg/inference/scripts/gemma4/capture_diffusiongemma_streamed_reference.py \
  "$config_dir" "$model_dir/model.gguf" "$scratch/paris.0.diffusion-ids.json" \
  "$scratch/reference.safetensors" --native-logits "$scratch/paris.0.diffusion.f32"
```

The CLI captures the tokenized prompt and initial random canvas it used for generation. The reference reconstructs the first refinement independently from those IDs and the BF16 weights. Omitting `ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE` selects the ordinary Metal arithmetic. The resident HTTP endpoint uses its existing implementation.

On an Apple M4 Max, the public Metal package built in 84/84 steps. With the BF16 checkpoint, both modes emitted `Paris`, committed the same five IDs (100, 45518, 107, 101, 50429) on the second refinement and stopped at EOS. The reference was captured by Transformers 5.25.1 and PyTorch 2.14.1 on the same GPU with MPS fallback disabled. The two CLI-generated 22-token prompts and 256-token initial canvases matched exactly. All 256 first-pass argmaxes agreed in both modes.

| Public CLI arithmetic | Relative L2 over 67,108,864 logits | Maximum absolute error | First committed text | Request including load | Peak physical footprint |
|---|---:|---:|---:|---:|---:|
| Ordinary Metal | 0.2592847013 | 13.1849985 | 72.322 s | 72.323 s | 22.823 GB |
| Source-arithmetic opt-in | 1.3933511e-7 | 3.8146973e-6 | 88.536 s | 88.536 s | 13.727 GB |

The opt-in passed the 0.03 logit gate. It used device buffers for all 9,566 projections and 995 RMS operations across the request. The source-arithmetic run was first and the ordinary run followed it, once each. Both timings include first-logit diagnostics. The opt-in’s 52,722,048 differing FP32 elements and exact logit hashes are recorded alongside timings, output IDs and process RSS. [Public CLI and Transformers receipts](diffusiongemma-metal-public-first-pass.json)

### CUDA expert selection and normalization

`ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE_ROUTER=1` selects the persistent FP32 row softmax for 128 experts, CUDA top-eight tie ordering and a strided FP32 reduction of the eight selected probabilities. The eight ranks reduce at strides 4, 2 and 1. Each weight divides by that sum before multiplying by the checkpoint's per-expert scale.

A CPU replay supplied the original Transformers CUDA probabilities to the compiled Zig selection and normalization code, using the scales from the BF16 GGUF. Across all 30 encoder and all 30 decoder layers, the code reproduced all **64,080 ordered expert IDs and all 64,080 FP32 weights** bit-for-bit. With reference IDs fixed, sequential eight-term addition disagreed on 26,061 weights. An adjacent-pairs tree disagreed on 16,355. This replay verifies ranking and normalization for frozen inputs. The first-pass logit gate remains relative L2 below 0.03.

To rerun, capture the pinned CUDA refinement using `capture_diffusiongemma_refinement.py --router-output-dir "$TABLES"` alongside its ordinary arguments. From `zig/pkg/inference`, run the following test with the same GGUF and the absolute path to the 60 router tables. The test reads the checkpoint scales without creating a GPU context.

```sh
ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF="$MODEL" ANTFLY_DIFFUSIONGEMMA_ROUTER_TABLES="$TABLES" \
  zig build test-inference-focused -Dpjrt=false -Doptimize=fast \
  '-Dtest-filter=CUDA reference router weights against captured probabilities'
```

### CUDA grouped expert accumulation

The pinned CUDA grouped-expert implementation multiplies each expert's BF16 output by its FP32 routing weight and reduces eight ranks to a BF16 result. At hidden width 2,816 it computes four FP32 partials from ranks (0, 4), (1, 5), (2, 6) and (3, 7), then adds those partials from left to right. With the actual Transformers CUDA products the native implementation reproduced every published BF16 word, including the sign of zero, across 30,976 encoder and 720,896 decoder values at layer zero. A sequential rank sum disagreed on 2 and 35 words respectively.

Set `ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE_EXPERT_MIX=1` for the native CUDA path. It preserves rank order while expert weights are loaded by expert index. Both standalone generation and resident serving reserve `max(prompt positions, 256) × hidden width × 8 × 4` additional host bytes. This is 22 MiB for 256 positions at the checkpoint's hidden width.

To reproduce the comparison, add `--expert-sum-output-dir "$SUMS"` to the CUDA reference capture. From `zig/pkg/inference`, the following CPU test replays the captured FP32 products and compares the exact output bytes.

```sh
ANTFLY_DIFFUSIONGEMMA_EXPERT_SUMS="$SUMS" \
  zig build test-inference-focused -Dpjrt=false -Doptimize=fast \
  '-Dtest-filter=CUDA grouped expert sums against the reference capture'
```

### Joint CUDA first-refinement arithmetic

The canonical CUDA capture uses the pinned BF16 checkpoint, an 11-token prompt and a 256-token random canvas. On the NVIDIA GB10, the first encoder/decoder layer already reproduced the reference expert gate, up, activation product and down projections with source BF16 dense projections, normalization, rotary frequencies and attention. Matching router softmax, tied expert ordering and selected-probability normalization improved the final first-logit comparison from 55 to 102 matching argmaxes. Matching both the router and grouped-expert reductions raised agreement to 256/256. The instrumented run selected all routes autonomously. All 1,025,280 router probabilities and 64,080 ordered expert IDs and scaled weights matched the reference across the 30 encoder and 30 decoder layers. [Per-layer routing](diffusiongemma-cuda-autonomous-router-depth.csv) · [Layer-zero boundaries](diffusiongemma-cuda-autonomous-layer-zero.csv) · [Selected expert projections](diffusiongemma-cuda-autonomous-layer-zero-experts.csv)

| First-pass configuration | Matching canvas argmaxes | FP32 logit relative L2 |
|---|---:|---:|
| Source projections, RMS, rotary, attention and original expert reduction | 55/256 | 0.272692 |
| Above with reference router ordering and normalization | 102/256 | 0.231278 |
| Above with reference grouped expert reduction | 256/256 | <0.0000005 |
| Ordinary projections, warp attention softmax and reference router | 169/256 | 0.248306 |
| Above with reference grouped expert reduction | 125/256 | 0.261272 |

The model-specific CUDA opt-in is `ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1`. It prepares a cuBLAS BF16 provider when loading the model and selects the combined numerical operations for standalone and resident generation. Its persistent attention softmax handles up to 1,024 keys. Greater widths use the ordinary softmax. The test compares 67,108,864 output logits after the native forward pass. The following commands regenerate the fixture and compare it on the same device. Run from `zig/pkg/inference` with `CHECKPOINT` pointing to the downloaded Google checkpoint at revision `cd40195554d3cfcb56f34b9adfb66efc790ed5b6`, `MODEL` to the corresponding BF16 GGUF and `FIXTURE` to an absolute output path.

```sh
python3 scripts/gemma4/capture_diffusiongemma_refinement.py "$CHECKPOINT" "$FIXTURE" --device cuda:0
ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1 \
ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF="$MODEL" \
ANTFLY_DIFFUSIONGEMMA_FIRST_REFINEMENT="$FIXTURE" \
  zig build test-inference-focused -Dcuda=true -Dpjrt=false -Doptimize=fast \
  '-Dtest-filter=DiffusionGemma whole text model first refinement'
```


The production CUDA model repeated the canonical test using the single opt-in. All 67,108,864 FP32 logits matched Transformers bit-for-bit, including 256/256 matching argmaxes. Both arrays had SHA-256 `ed140d4382dabe4bf0d2dea0587ffbd6478cb8eaac5da970301a105c0851ad76`. The focused test exercised the real model loader, prompt cache and refinement method with native cuBLAS and Antfly CUDA kernels. The whole test process, including checkpoint loading and comparison, took 99.58 s and peaked at 5,378,924 KiB RSS. [Executable and numerical receipt](diffusiongemma-cuda-native-reference.json)

### Public CUDA CLI first refinement

The combined public `antfly` on Glowworm (SHA-256 `d13d40f64b60afed2d09a93add2e0b8045d25ea9e6daaab17c20d5ba57726649`) answered the Paris prompt using native BF16 and source arithmetic. The 22-token prompt and initial 256-token canvas came directly from the CLI. Transformers ran the same IDs through the original sharded Google checkpoint on the same GPU. All **67,108,864 FP32 words** matched (relative L2 0, SHA-256 `0ad7d94c351237c8f046de03b95278424d4e7eef7dd2ffb681ed56cecbf8be70`). The CLI committed five IDs on the second pass and stopped at EOS. Including model load and the 256 MiB diagnostic dump, internal total time was 67.556 s and process peak RSS was 5.607 GB. The preceding public binary on its ordinary path returned the same five IDs and all 256 first-pass argmaxes, with relative logit error 0.235606. [Logit hashes, output IDs, memory and per-stage receipts](diffusiongemma-cuda-public-first-pass.json)

The unified executable repeated the request with ordinary arithmetic: 39.666 s and 5.340 GB peak RSS including the first-logit dump. Its raw FP32 buffer, prompt/canvas JSON and visible text were byte-identical to the preceding public ordinary control. On this one fresh-process comparison the source path took 67.556 s and reduced the relative logit error from 0.235606 to zero.

```sh
ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1 \
TERMITE_METAL_DUMP_GENERATE_LOGITS_F32="$scratch/paris" \
  antfly inference generate "$model_dir" 'What is the capital of France? Give just the city name.' \
    --backend cuda --mode eager --max-tokens 16 --print-token-ids \
    --print-prompt-token-ids --print-finish-reason --json-timing "$scratch/timing.json"
python3 zig/pkg/inference/scripts/gemma4/capture_diffusiongemma_streamed_reference.py \
  "$checkpoint" "$checkpoint" "$scratch/paris.0.diffusion-ids.json" "$scratch/reference.safetensors" \
  --device cuda:0 --native-logits "$scratch/paris.0.diffusion.f32"
```

### Same-device CUDA multimodal first refinements

The source-arithmetic option passed the canonical text check. On the 287-token invoice the complete first-pass error was 0.259109 against the CUDA BF16 oracle, compared with 0.265191 in ordinary mode. Both matched all 256 argmaxes. Substituting the checkpoint's own 270 projected rows reduced the error to 0.192580. All 30 encoder layer outputs then matched bit-for-bit. The first differing decoder output was layer 5, where 17,614 of 720,896 values differed across 35 canvas positions. Within the first encoder layer all measured operands match, including all 1,317,904 attention scores and probabilities. [Reference tensors, hashes and numerical controls](diffusiongemma-cuda-multimodal-first-pass.json)

For video, the pinned Transformers encoder exposes an image entry point. The reference reuses its CUDA vision tower on four ordered frames, inserts the upstream rows at the processor's video IDs and executes the original encoder and decoder layers with one bidirectional peer span per frame. For both clips and the invoice, the complete full and sliding attention masks matched the pinned mask generator byte-for-byte. The two clips have identical 307 prompt IDs and the same 256-token initial canvas. Reversing only the frames changed seven reference argmaxes and produced a forward-to-reverse logit relative L2 of 0.329614. Native CUDA projector relative L2 was 0.104672 in both video orders and 0.088870 for the invoice. Passing the upstream video rows to the native decoder gave first-logit L2 0.180164 for forward and 0.214344 for reverse. The 0.03 gate applies separately to the native projector and full first refinement.

To generate a same-device multimodal reference, first capture the vision embeddings with `capture_diffusiongemma_image.py` or `capture_diffusiongemma_video.py` on CUDA. Supply a fixture containing the matching prompt and initial canvas. The processor placeholder ID is 258880 for these images and 258884 for these video frames.

```sh
python3 scripts/gemma4/capture_diffusiongemma_streamed_reference.py \
  "$CHECKPOINT" "$CHECKPOINT" "$PROMPT_AND_CANVAS" "$REF" --device cuda:0 \
  --media-embeddings "$VISION_REF" --media-token-id "$SOFT_ID"
```

From `zig/pkg/inference`, compare the real media bytes by setting `ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF`, `ANTFLY_DIFFUSIONGEMMA_VISION_GGUF` and `ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1`. For images, the test `DiffusionGemma image conditioned first refinement` reads `ANTFLY_DIFFUSIONGEMMA_VISION_IMAGE` and `ANTFLY_DIFFUSIONGEMMA_IMAGE_FIRST_REFINEMENT`. For video, `DiffusionGemma video conditioned first refinement` reads `ANTFLY_DIFFUSIONGEMMA_VIDEO_CLIP` and `ANTFLY_DIFFUSIONGEMMA_VIDEO_FIRST_REFINEMENT`. To isolate the decoder, the separate test `DiffusionGemma media refinement with source projector rows` reads `ANTFLY_DIFFUSIONGEMMA_SOURCE_VISION_ROWS` and `ANTFLY_DIFFUSIONGEMMA_MEDIA_FIRST_REFINEMENT`. Each fixture supplies its expected logits after the native forward pass.

The first full-attention layer exposed a length-dependent rotary difference in the CUDA source-arithmetic path. The pinned Transformers configuration registers 128 active sliding-attention frequencies and 64 active full-attention frequencies on the aarch64 host. Scalar power in the native position-table constructor rounded two of the 192 entries down by one FP32 ULP. That changed the published BF16 full-attention cosine at absolute positions 278 and 293 and sine at position 556 in these fixtures. On the invoice, one of 556,032 joined keys in decoder layer 5 changed, at head 1, position 278, lane 285. Native produced 0.0225830078125 and Transformers produced 0.0224609375. All query and value words matched. This key difference propagated to 121 attention scores and 96 probabilities. Revision `f8a361ec05` uses the complete registered tables for this checkpoint's exact theta and dimensions in CUDA reference mode. Other configurations compute their frequencies from their own settings. Running the committed production model against the invoice with upstream projected rows matched all 67,108,864 FP32 logits, including all 256 argmaxes. Both tensors have SHA-256 `40da92f4916a07bb419d6e1ce3fd401e68684c9c1dbd37cbaa1c559c63f8c365`.

The following command reproduces both table hashes on the reference host with the pinned Transformers and PyTorch environment.

```sh
python3 - "$CHECKPOINT" <<'PY'
import hashlib
import sys
from transformers import DiffusionGemmaConfig
from transformers.models.diffusion_gemma.modeling_diffusion_gemma import DiffusionGemmaTextRotaryEmbedding

config = DiffusionGemmaConfig.from_pretrained(sys.argv[1], local_files_only=True)
rotary = DiffusionGemmaTextRotaryEmbedding(config.text_config)
for name, count in (("sliding_attention", 128), ("full_attention", 64)):
    frequencies = getattr(rotary, name + "_inv_freq")[:count].detach().cpu()
    data = frequencies.numpy().astype("<f4", copy=False).tobytes()
    print(name, hashlib.sha256(data).hexdigest())
PY
```

#### CUDA first-pass comparison on real media

Each cell gives relative L2 against the same-device checkpoint and the number of matching argmaxes out of 256. All three inputs share a fixed initial canvas. Each real-media run reads the PNG or MP4 and computes its own projected rows. The upstream-row control retains the native encoder, KV cache and decoder and replaces only the vision output.

| Input | Ordinary | E source arithmetic | E with upstream rows | Registered rotary, real media | Registered rotary, upstream rows |
|---|---:|---:|---:|---:|---:|
| Invoice | 0.265191 · 256 | 0.259109 · 256 | 0.192580 · 256 | 0.260294 · 256 | 0.000000 · 256 |
| Forward video | 0.263184 · 253 | 0.245352 · 253 | 0.180164 · 253 | 0.248838 · 254 | 0.000000 · 256 |
| Reverse video | 0.266748 · 255 | 0.253164 · 252 | 0.214344 · 252 | 0.242014 · 255 | 0.000000 · 256 |

E denotes the arithmetic in combined public revision `04756c5a7d`. Registered rotary uses the corrected native model at `f8a361ec05`. The ordinary-mode first logits on the real invoice and both actual video orders matched bit-for-bit across the two revisions. [Binary and fixture hashes, process times, numerical comparisons and per-layer controls](diffusiongemma-cuda-multimodal-first-pass.json)

The combined public CUDA CLI at revision `04756c5a7d` generated the correct invoice number, 12345, and the correct four colors in both playback orders with source arithmetic enabled. All prompt and committed output IDs matched the frozen public regression cases. The cold CLI took 149.142 s for the invoice, 93.030 s for forward video and 131.158 s for reverse video, with four, three and five passes respectively. The CLI's seed-17 initial canvas differs from the canonical focused fixture. Against a separate original CUDA checkpoint capture with the CLI's exact 287 invoice prompt IDs and 256 canvas IDs, first-logit relative L2 was 0.258377 and all 256 argmaxes matched.

On the 45-token LSM-tree prompt, the same public CUDA executable with source arithmetic took 630.194 s from process launch to exit. It committed 256 tokens at 286.087 s and completed two blocks in 31 refinement passes. Refinement consumed 596.023 s. Compared with the ordinary public trajectory, ten leading IDs and 46 of 512 positions matched. Peak process RSS was 6,069,202,944 bytes and excludes device allocations. [Two-block timing, output hashes and stream observations](diffusiongemma-unified-public-cuda-source-two-block.json)

| Combined public input | Ordinary L2 · argmaxes | Source L2 · argmaxes | Ordinary end-to-end (s) | Source end-to-end (s) |
|---|---:|---:|---:|---:|
| Invoice | 0.280593 · 256 | 0.258377 · 256 | 45.819 | 149.142 |
| Forward video | 0.287418 · 250 | 0.244776 · 251 | 68.035 | 93.030 |
| Reverse video | 0.257478 · 249 | 0.336037 · 250 | 61.639 | 131.158 |

The first-pass comparison used the exact public prompt and seed-17 canvas dumped by each invocation. All six generated correct complete answers and matched the frozen committed IDs. The ordinary forward-video run initially reached its automatic memory limit before inference. Both ordinary video controls used a 16 GiB explicit scratch budget with live memory admission. Each timing is one cold request.

### CUDA compact expert weights and exact first refinement

The compact resident BF16 expert path holds 45,675,970,560 additional bytes of expert banks on the backend. Source-arithmetic cuBLAS reads each selected bank range directly. Two alternating pairs on Glowworm compared this path with the standard streamed source. All four launches independently reproduced all 67,108,864 reference FP32 words for the 11-token prompt, with SHA-256 `ed140d4382dabe4bf0d2dea0587ffbd6478cb8eaac5da970301a105c0851ad76`. Both arms used the same Debug-mode focused test executable, SHA-256 `f4cb8770ff4c206d6ac32c56e6b9d6d0234f9b2680e82f32142f4b67597b193e`.

From process start through one refinement, full reference comparison and teardown, the resident arm took 86.863 and 72.863 s. The streamed arm took 63.983 and 63.742 s. The streamed path remains the default. Process RSS excludes device allocations on this host. [All timings, peak RSS, differing-word counts and hashes](diffusiongemma-cuda-resident-bf16-source.csv)

### Resident BF16 experts and grouped activation transfers on GB10

Six isolated GPU launches alternated streamed, resident and resident-with-grouped-transfers execution in opposite orders. Each loaded the same BF16 checkpoint, prefilled the same 11-token prompt and refined the same 256-token canvas twice. All six first passes reproduced all 67,108,864 reference FP32 words. Each repeat reproduced its first pass bit for bit.

| Median phase (s) | Streamed | Resident, serial transfers | Resident, grouped transfers |
|---|---:|---:|---:|
| Load | 8.898 | 52.962 | 43.322 |
| Prompt prefill | 13.295 | 4.917 | 5.091 |
| First refinement | 17.667 | 8.260 | 7.724 |
| Repeat refinement | 14.994 | 7.963 | 7.166 |

The grouped path uploads normalized activation rows together and reads back one expert-output buffer per layer. Keeping the expert banks on the device costs 45,675,970,560 bytes. The load times include the original host-staged upload. This focused debug executable measures individual exact-arithmetic phases. Public request timings, including the sampler and block commitment, are measured separately. [All six launches and full-logit digests](diffusiongemma-cuda-resident-grouped-refinement.csv)

### Actual CUDA vision inputs and first-layer reconstruction

On Glowworm, the BF16 source projector in `8df67ae2e2` applies checkpoint rounding at pixel, projection, normalization, axial rotary and residual boundaries. The matrix uses the original PNG and MP4 bytes, a 256-token canvas, GPU reference logits and the same 0.03 relative L2 gate for projection and refinement. All 1,572,864 decoded RGB bytes across the two clip orders matched the upstream frame inputs. CUDA source arithmetic is selected with `ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1`. [Measured stages, first logits, hashes and timings](diffusiongemma-cuda-vision-source.json)

| Input | Previous projection L2 | Source projection L2 | Source first-logit L2 | Matching argmax |
|---|---:|---:|---:|---:|
| Invoice PNG | 0.088870 | 0.058877 | 0.248613 | 256/256 |
| Forward MP4 | 0.104672 | 0.045351 | 0.249441 | 255/256 |
| Reverse MP4 | 0.104672 | 0.045351 | 0.237244 | 254/256 |

Each source projection and first refinement remains outside the 0.03 gate. Patch, position and rotated Q/K/V inputs matched at every sampled coefficient in layer zero. The first attention mix differed at 3 of 22,043 sampled invoice coefficients and 1 of 20,900 sampled forward-video coefficients. At the final encoder layer, sampled relative L2 reached 0.046986 on the invoice and 0.045315 on the forward video. [Per-stage coefficient counts](diffusiongemma-cuda-vision-source.json)

The invoice reference reduced each 2,520-key row with 1,024 threads and three row-strided registers. Replaying that schedule with the same eager CUDA operations matched all 97,977,600 FP32 probabilities and 2,799,360 mixed coefficients. In the video reference, cropping 630 query rows to 576 changed 1,024 BF16 probabilities and 104 mixed coefficients. Preserving 630 query slots matched all 2,654,208 valid mixed coefficients. The existing native CUDA GELU kernel and the following BF16 product both matched all 10,458,720 invoice coefficients on exact upstream inputs. [Attention, projection and MLP controls](diffusiongemma-cuda-vision-source.json)

For stage capture, pass `--device cuda:0 --stages stages.safetensors` to the image or ordered-frame reference script and set `ANTFLY_DIFFUSIONGEMMA_TEST_VISION_STAGES` to an existing directory for the native projector test. The sample stride is 127 across the valid flattened coefficients of each tensor. [Image capture](../capture_diffusiongemma_image.py) · [Video capture](../capture_diffusiongemma_video.py)

### Fresh processes on the pinned CUDA diffusion fork

Glowworm launched one fork process per request, using the BF16 checkpoint, seed 17 and the same expanded 22-token Paris or 45-token LSM prompt that Antfly consumes. Each prompt ran three times, reversing launch order in the middle pair. Median time from launch through exit was **16.346 s** for five Paris tokens and **21.277 s** for 512 LSM tokens. From the server-ready signal to request completion the medians were **1.036 s** and **9.953 s**. First committed text appeared at 15.327 s and 15.563 s after launch. The finalized text digest was stable across repetitions for each prompt. These isolated GPU runs shared CPU resources with the combined CUDA build. [Per-launch timings and text digests](diffusiongemma-cuda-fork-fresh-process.csv)

### Combined CUDA public server with exact resident experts

The combined ReleaseFast server ran on Glowworm with BF16 expert banks resident and grouped activation transfers. A cold Paris request reported five completion tokens and returned `Paris` in 59.099 s. A warm stream emitted one content event at 26.465 s. On the LSM request the client closed after receiving the first committed text (1,217 bytes) at 245.398 s. The same server then honored a one-token limit and returned `Paris` on retry in 25.403 s. This run checked the observable recovery and output contract. The earlier cancellation-counter qualification measured worker release independently. [Public HTTP observations](diffusiongemma-cuda-combined-resident-public-http.csv) · [Executable digest](a4b-cuda-combined-package.json)

### Complete padded CUDA vision attention

The source CUDA projector preserves the full padded query and key dimensions through cuBLAS attention and the final spatial pool. At 2,520 keys the shared CUDA softmax uses a 1,024-thread register reduction and normalizes the F32 score plane in place. At 630 keys it retains the persistent reduction. Source-mode CLI and serving admission include both the packed BF16 and widened F32 score planes. [Numerical controls, kernel resources and timings](diffusiongemma-cuda-vision-padded.json)

On the actual invoice, the focused native CUDA executable matched all 760,320 projected F32 words and all 83,147,040 coefficients across 24 complete stage tensors. The invoice projection SHA-256 is `8c27e4f97a8660ef37396f0f847f2f9cd61df42811c6c9d8c9ab609b0554fbce` in both Antfly and Transformers. The regenerated CUDA kernel also matched all 97,977,600 upstream attention probabilities before BF16 publication. The previous 32-thread kernel schedule matched the frozen artifact across 7,560,000 comparison words. [Native and upstream word counts](diffusiongemma-cuda-vision-padded.json)

The same focused executable decoded the original PNG and both MP4 files, inserted the native projected rows into each prompt and compared all 256 × 262,144 first-pass logits with Transformers eager CUDA. The invoice passed the 0.03 gate with identical SHA-256 on both sides. The two video orders exceeded the gate. The forward clip matched the full final vision encoder output, then differed at 305 of 294,912 standardized spatially pooled words. [Input hashes, exact word counts, phase timings and peak process RSS](diffusiongemma-cuda-vision-padded.json)

| Actual input | First-logit relative L2 | Different logit words of 67,108,864 | Matching argmax of 256 |
|---|---:|---:|---:|
| Invoice PNG | 0 | 0 | 256 |
| Red, yellow, green, blue MP4 | 0.231932 | 66,456,147 | 251 |
| Blue, green, yellow, red MP4 | 0.248274 | 66,421,854 | 255 |

To save a complete stage, pass `--full-stage embeddings` with `--stages` to the reference capture and set `ANTFLY_DIFFUSIONGEMMA_TEST_VISION_FULL_STAGES=embeddings` on the native test. Comma-separated native stage names select multiple tensors. `--detail-layer` and `ANTFLY_DIFFUSIONGEMMA_TEST_VISION_LAYER` select matching deeper layers. Run the CPU comparison with the saved reference file and native stage directory. [Comparison script](../compare_diffusiongemma_vision_stages.py)

### Four-frame CUDA spatial pooling

The reference pools all four frames with one strided-batched FP32 cuBLAS multiplication. On the same upstream encoder outputs, four separate multiplications reproduced all 305 differences in the native standardized pool. Switching to the source batching matched every word. Across nine pairs of 100 repetitions the batch took a median 0.062 ms versus 0.120 ms for separate calls. These timings cover spatial pooling alone. [Kernel replay and phase timings](diffusiongemma-cuda-video-spatial-pool.json)

With `ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE=1`, the corrected native path decoded each original MP4, matched all 720,896 projected embedding words per clip and matched all 67,108,864 first-pass logits per clip. Reversing the frame order produced a different SHA-256 in both Antfly and Transformers. The previous full-pass relative L2 errors were 0.231932 and 0.248274 respectively. [Per-clip hashes, numeric errors and memory measurements](diffusiongemma-cuda-video-spatial-pool.json)

### Unified CUDA capacity and checkpoint cache

On GB10, CUDA reported 62.942 GB free after reading the BF16 model while Linux reported 124.880 GB available. Releasing only the clean pages of the 50.541 GB checkpoint raised CUDA-reported free capacity to 113.489 GB. Linux available memory stayed within 3 MB of its prior value. A separate public exact-resident Paris request from cold model pages loaded and prepared the prompt in 117.341 s, completed its loaded request in 24.681 s and exited in 143.022 s. All five output IDs and text matched the prior exact-source response. Peak owned CUDA buffers were 60,184,731,760 bytes and peak process RSS was 5,969,035,264 bytes. The CUDA counter excludes library allocations. [Driver, host and request measurements](diffusiongemma-cuda-unified-checkpoint-cache.json)

### Combined v4 public media against the CLI's actual canvas

The public CUDA CLI identified invoice 12345 and correctly named the four colors in both playback orders. On its own seeded canvas, the full first-pass relative errors were 0.293937 for the invoice, 0.300248 for forward video and 0.276724 for reverse video. The invoice matched all 256 argmax positions while exceeding the 0.03 full-logit threshold. The independently captured focused fixtures use a different initial canvas. These measurements are for the combined release preceding the full padded-plane correction. [All three public requests, memory and errors](diffusiongemma-cuda-combined-public-media.csv) · [Compiled binary](a4b-cuda-combined-package.json)
### CUDA grouped expert matrix multiplication

On the first decoder layer's routed inputs, grouping the BF16 gate/up projections into one cuBLAS call changed 199,189 of 2,883,584 output words relative to the individual calls. All three group capacities produced the same mismatch count. The fastest capacity reduced the median projection time from 3.04 to 2.75 ms across four trials. The exact CUDA path retains individual matrix multiplications. [Per-trial measurements](diffusiongemma-cuda-grouped-cublas-projection.csv)

### Warm CUDA refinement with resident BF16 expert banks

Moving the routed output reduction to the GPU lowered median warm refinement time from 7.372 to 5.977 seconds in two alternating pairs. Grouping the elementwise activation across experts lowered the median from 6.430 to 5.835 seconds in a separate two-pair comparison. All eight launches matched every one of the 67,108,864 reference FP32 words, and the second refinement in each process reproduced its first pass. The timings cover one 256-position refinement in the focused executable on Glowworm. The fork used 29 refinements for the public 512-token LSM request, compared with 31 for Antfly's exact-source response. [All eight phase measurements and output hashes](diffusiongemma-cuda-exact-expert-refinement.csv)

### CUDA driver time within one exact warm refinement

On Glowworm, Nsight measured 6.341 seconds from the first CUDA API call of the second refinement to its final stream synchronization. The full output again matched the reference. There were 3,121 driver allocations taking 4.158 seconds and 3,120 frees taking 1.633 seconds. Together those calls occupied 91.3% of the measured interval. Their durations include work the driver waited for. The logits download and its host allocation followed the measured interval. The public release was compiling on the host during this focused trace. [CUDA calls and interval boundaries](diffusiongemma-cuda-warm-refinement-driver-trace.csv)

### Public two-block continuation with resident grouped experts

On the 45-token LSM prompt the combined public CUDA package completed 512 tokens in 27 passes. From cold checkpoint pages it took 117.828 s to load and prepare the prompt, 398.541 s for the loaded request, and 517.293 s through process exit. The previous streamed exact-source release used 31 passes and took 621.888 s for its loaded request. Both generated a coherent LSM explanation. They shared 47 leading IDs and matched at 74 of 512 positions. The runs used different package revisions and checkpoint cache conditions. The reference-equal single refinement on the separate 11-token fixture therefore does not qualify this 512-token sequence. [Public outputs, phase times and memory](diffusiongemma-cuda-streamed-resident-lsm-continuation.csv)

Using contiguous activation and output spans for eight experts at a time preserved all 2,883,584 BF16 gate/up outputs on the captured first-layer routes in four trials. Each expert kept its individual cuBLAS call and original row count. The median device time for the matrix multiplications alone was 9.176 ms with separate buffers and 9.174 ms with packed spans. This check isolates the pointer layout. The native implementation can also share operand conversions and a workspace. [Per-trial counts and device times](diffusiongemma-cuda-packed-serial-expert-projection.csv)

### Conditioning the next pass on the public LSM canvas

For the actual 45-token LSM request and the public seed-17 initial canvas, the streamed and resident grouped CUDA controls each exactly reproduced all 67,108,864 Transformers logits. This localizes their later sequence divergence beyond the initial model pass on this prompt. [Native exact checks on both paths](diffusiongemma-cuda-lsm-public-canvas-first-logits.csv)

The following pass conditions on the previous scores through the tied vocabulary table. In a direct CUDA check, a single 256-row BF16 matrix multiplication matched every one of PyTorch's 720,896 output words. Sixteen 16-row multiplications changed 16,324 of those words on the same operands. Median device time across four trials of each geometry was 8.161 ms for the full canvas and 305.396 ms for the tiled calls. These timings cover the matrix multiplication. The complete native conditioning path also computes the softmax and scales its output. [All eight projections and error counts](diffusiongemma-cuda-full-conditioning-gemm.csv)

### CUDA file-backed BF16 expert banks

Glowworm's coherent SM121 GPU read the original GGUF BF16 gate/up matrices through a read-only file mapping. On 2,048 routed layer-zero rows, all four trials matched every one of the 2,883,584 output words from cuBLAS using uploaded weights. The median matrix multiplication time was 8.645 ms for the mapped source and 9.191 ms for uploaded weights. The mapped path won three pairs. This device timer excludes model construction and initial file reads. [Per-trial cuBLAS timings and full-buffer comparisons](diffusiongemma-cuda-file-mapped-bf16-expert-source.csv)

The public CUDA loader exposes `ANTFLY_DIFFUSIONGEMMA_CUDA_MAPPED_EXPERT_SOURCE=1` alongside `ANTFLY_DIFFUSIONGEMMA_CUDA_RESIDENT_EXPERT_SOURCE=1`. The BF16 checkpoint has 60 eligible banks (45,675,970,560 source bytes). On Glowworm's page size the conservative per-bank page charges total 45,676,216,320 bytes. Each read-only bank remains mapped through its last GPU consumer. The CLI reserves actual mappings before its driver-free-memory preflight and then budgets the remaining uploads. Managed serving reserves either a host-backed model or the ordinary upload plan at construction. A late map failure under a host-backed model requires a separate device reservation for the fallback upload.

Before that matrix multiplication, all 262,144 vocabulary scores in each position need a softmax. The generic CUDA kernel assigned one thread per row and changed 430,974 of the 67,108,864 rounded BF16 probabilities relative to PyTorch. Two trials took 124.18 and 124.42 ms. A 1,024-thread row reduction took 6.24 and 6.23 ms and changed 626 BF16 probabilities. The v7 CUDA artifact reduces four adjacent scores per lane. On the same LSM canvas it matched every PyTorch FP32 probability and every rounded BF16 probability across all 67,108,864 entries in both trials, at 4.745 and 4.823 ms. [v7 device results](diffusiongemma-cuda-v7-canvas-softmax.csv) [Existing schedules and error counts](diffusiongemma-cuda-full-conditioning-softmax.csv) · [Pinned PyTorch implementation](https://github.com/pytorch/pytorch/blob/5c4886908584029761b579af026dcfb627c84070/aten/src/ATen/native/cuda/SoftMax.cu)

### Dense BF16 projection storage across the 30-layer CUDA decoder

The source-arithmetic CUDA candidate can keep the text model's dense projections in checkpoint precision with `ANTFLY_DIFFUSIONGEMMA_CUDA_COMPACT_PROJECTIONS=1`. The BF16 GGUF contains 208 applicable matrices occupying 3,326,574,592 bytes. Keeping them in BF16 saves that many bytes of persistent CUDA storage and removes the conversion from widened F32 weights on each use. The tied embedding has its own conditioning switch.

On Glowworm, a PyTorch CUDA probe applied all 208 real matrices to fixed, seeded 256-row BF16 activations. All 141,721,600 BF16 outputs agreed between compact and repacked weights. Across three alternating pairs, median GPU time was 19.925 ms with compact weights and 60.198 ms with repacking. This measures the dense projections with Torch's GEMMs. The public request includes routed experts, attention, sampling, and loading. [Per-pair measurements](diffusiongemma-cuda-dense-projection-storage.csv)

### Second CUDA refinement on the public LSM prompt

Two independent Transformers launches on Glowworm used the public request's 45 prompt IDs, its 256 starting canvas IDs, and seed 17. They agreed on every first-pass logit, every position on the second canvas, and all 67,108,864 second-pass logits. A forward hook captured all 720,896 values entering the second pass's self-conditioning MLP. They matched the independent full-canvas softmax and tied-embedding projection word for word. These hashes qualify the upstream targets for the native second-pass check. [Per-tensor hashes and comparison counts](diffusiongemma-cuda-lsm-two-pass-reference.csv)

To collect both native test inputs from one upstream execution, use the prompt and canvas IDs emitted with the public first-logit dump:

```sh
python3 capture_diffusiongemma_refinement.py "$CHECKPOINT" two-passes.safetensors \
  --device cuda:0 --seed 17 --input-ids first.0.diffusion-ids.json \
  --soft-embedding-output conditioning.safetensors
```

The existing whole-text-model first-refinement hardware test accepts the absolute path to the two-pass fixture in `ANTFLY_DIFFUSIONGEMMA_FIRST_REFINEMENT`. Set `ANTFLY_DIFFUSIONGEMMA_TEST_FULL_CONDITIONING` to the absolute conditioning fixture path and `ANTFLY_DIFFUSIONGEMMA_TEST_SECOND_REFINEMENT=1` to compare the second canvas against the same encoder cache.

### Packaged CUDA packed experts on the 512-token LSM request

The first v6 run with packed expert rows completed both blocks in 27 passes. It took 244.550 s for the loaded request, with first committed text at 153.268 s and exit at 266.716 s. All 512 output IDs reproduced the preceding grouped-expert run (I32LE SHA-256 `e4cdfd390a666e4c27c3473393d3117ed3927ff078616657f6f94d8ee03b4d5d`). Its loaded request took 398.541 s. The v6 harness warmed the checkpoint pages before launch. Against the streamed-path sequence, 47 leading IDs and 74 positions overall matched. [Packaged v6 request](diffusiongemma-cuda-v6-packed-two-block.json) · [Prior grouped and streamed sequences](diffusiongemma-cuda-streamed-resident-lsm-continuation.csv)

Separately, reusing CUDA linear workspace on the 11-token reference fixture reduced a repeated identical refinement from 2.881 s to 0.698 s with packed rows in both arms. Both first passes matched all 67,108,864 reference logits. One process per arm contributed to this pair. [Workspace reuse timings, counts and hashes](diffusiongemma-cuda-packed-workspace-v6.json)

### Public CUDA source-arithmetic media verification

The packaged v6 CLI decoded the invoice PNG and both MP4 orders from bytes. Across the three independent first-pass references, all 201,326,592 FP32 words matched. The invoice answer contained 12345. The forward answer listed red, yellow, green, blue, and the reverse answer listed blue, green, yellow, red. Forward and reverse used 307 prompt tokens and emitted 27 tokens at EOS. They took seven and three refinement passes, respectively. The first visible text arrived at 155.267 s forward and 132.153 s reverse. [Invoice receipt](diffusiongemma-public-cuda-v6-invoice.json) · [Forward receipt](diffusiongemma-public-cuda-v6-forward-video.json) · [Reverse receipt](diffusiongemma-public-cuda-v6-reverse-video.json)

### Full second-pass CUDA logits and warm refinement cost

On the 45-token LSM request, compact BF16 dense projections matched all 67,108,864 first-pass logits. From the reference temperature-scaled first signal, the native full-canvas soft embedding matched all 720,896 reference words. Feeding that embedding and the upstream second canvas IDs back into the decoder matched all 67,108,864 second-pass logits. The host-signal projection took 300 ms in this run. The independent public generation checks exercise sampling and committed tokens. [Conditioned second pass](diffusiongemma-cuda-v7-conditioned-second-pass.json)

In a separate Nsight run, the synchronized warm v7 refinement took 1.590 s. Within that interval the CUDA driver allocated once, freed no buffers and spent 1.171 s in 65 stream synchronizations. There were 30 device-to-host copies totalling 3,932,160 bytes. The earlier trace recorded 3,121 allocations and 3,120 frees on the 11-token fixture. This v7 trace used the 45-token fixture and reproduced every first-pass logit. Nsight dropped incomplete hardware timestamps, limiting attribution to the driver calls and transfers. [Warm driver trace](diffusiongemma-cuda-v7-warm-refinement-driver-trace.csv)

### Public v7 generation with the mapped expert source

Three matched short requests produced Paris in five tokens on both engines. Median time from launch to exit was 20.136 s for Antfly and 9.877 s for the pinned diffusion-capable fork. For 512 outputs the corresponding medians were 39.152 s and 18.632 s. Native produced three different continuation hashes from the same seed. Starting from PNG/MP4 bytes, all three answers were correct, but only the forward clip matched all first-pass reference words. The public v6 source-arithmetic path remains the verified exact path for these three fixtures. [All v7 pairs and media receipts](diffusiongemma-cuda-v7-public-pairs.json) · [Build and source hashes](a4b-diffusiongemma-cuda-combined-v7-package.json)

Using mapped expert weights admitted 45,675,970,560 bytes across 60 banks under a 32 GiB backend limit. The ordinary upload exceeded that device budget. On the focused 45-token text fixture, uploading the host conditioning signal in compact BF16 reduced projection from 301 and 305 ms to 40 and 40 ms, with no change in the 720,896 embedding words or the 67,108,864 second-pass logits. [Memory and admission controls](a4b-cuda-public-v7-pressure.csv) · [Conditioning comparisons](diffusiongemma-cuda-v7-public-pairs.json)


### Multimodal comparison coverage of the pinned fork

The fork at `1093adc1d29917ea740f5bd21cde3e0d6bda3909` has a Gemma 4 vision projector in `tools/mtmd`. Its diffusion-specific generation API, `diffusion_generate_entropy_bound`, takes an array of token IDs. It constructs a token-only batch, writes the prompt into its own prefix KV store, then runs the canvas against that store. The diffusion encoder masks future keys even when two positions belong to the same image. The upstream checkpoint permits bidirectional attention within each media span. The fork also scales every input row by the word-embedding scale before prefill.

Sending media placeholders to the visual server therefore omits the image content. Passing projected rows via a generic llama batch would still require changes to the diffusion prefill mask, embedding scaling and the driver's ownership of prefix KV. The original text driver supports the text comparison. A companion driver built from the same revision uses the in-process mtmd projector with prepared prompt IDs and the original PNG and MP4 bytes. The invoice number and both frame orders passed in five Glowworm pairs per file. The fork projector's relative L2 against upstream projected rows was 0.093 for the PNG and 0.113 for each MP4. [Raw-file driver and correctness](diffusiongemma-fork-raw-media.json) [Paired CUDA timings](diffusiongemma-cuda-raw-media-fork-pairs.json)
