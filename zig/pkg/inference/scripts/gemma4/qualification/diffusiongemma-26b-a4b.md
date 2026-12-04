# DiffusionGemma 26B-A4B native qualification

The source is Google's BF16 safetensors checkpoint at revision `cd40195554d3cfcb56f34b9adfb66efc790ed5b6`. All eleven shards were downloaded and their SHA-256 digests matched the repository LFS objects. The index declares 51,647,562,456 tensor bytes, including the vision encoder and projector. [Model files](https://huggingface.co/google/diffusiongemma-26B-A4B-it/tree/cd40195554d3cfcb56f34b9adfb66efc790ed5b6)

## Weights

On Glowworm, the converter and quantizer from llama.cpp diffusion branch revision `1093adc1d29917ea740f5bd21cde3e0d6bda3909` produced a BF16 text GGUF and a 14,449,414,400-byte Q4_0 text GGUF. The latter has SHA-256 `c46ebc69ee5fdaeeb13a1c94e765821988070277f21f31d3928d4c6845486a7f`. Conversion preserves the decoder self-conditioning MLP and the encoder's separate per-layer scalars. The GGUF reader reports architecture `diffusion-gemma`, 423 F32 tensors, 268 Q4_0 tensors and one Q6_K tensor. All 60 fused gate/up and down expert tensors are Q4_0. The self-conditioning gate/up matrices have GGUF dimensions [2816, 2112], the down matrix [2112, 2816] and the pre-norm [2816]. The original BF16 shards supply the vision weights. Runtime loading, task accuracy and performance are separate gates. [Converter](https://github.com/danielhanchen/llama.cpp/blob/1093adc1d29917ea740f5bd21cde3e0d6bda3909/conversion/diffusion_gemma.py)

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
