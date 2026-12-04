# Qwen4-35B-A3B native qualification

The official checkpoint accepts text, image and video inputs and generates text. Its 35B model activates 3B parameters per token. File sizing also needs to account for the 20B-parameter n-gram embedding table and the optional 2B MTP head. [Pinned Qwen model card](https://huggingface.co/Qwen/Qwen4-35B-A3B/blob/849378c8db0d4537b7c6731738147378729d8920/README.md)

## Operator evidence

Antfly main merged the residual-stream mixer and pooled-key sparse-index CUDA operators in commit `9fefd3debab97bbccc94cc6208772642d051d0ff`. Running the merged PTX and `check_cuda_qwen4.py` on Glowworm independently passed all 121 numerical and buffer checks on SM121. The PR measured 92 µs for parallel selection versus 978 µs for the single-block kernel at 65,536 pools and top-128. At 4,096 pools the single-block kernel took 45 µs versus 57 µs parallel. Both comparisons time one Antfly mask operation. Checkpoint loading, decoder integration, text generation and image/video projection still require native qualification. [Merged PR and timings](https://github.com/antflydb/antfly/pull/1966)

Glowworm repeated the merged timing harness with its checked-in PTX. With 128 pools retained, single-block / parallel selection took 48.4 / 61.0 µs at 4,096 pools, 125.3 / 77.7 µs at 8,192 and 979.4 / 92.3 µs at 65,536. The largest case reproduced the 10.6× operator speedup. Gemma qualification processes and host builds overlapped parts of this run. [All measured mask schedules](gb10-mask-20261204.csv)

## Weight artifacts

The BF16 GGUF header reports `qwen4exp`. The table pins files from ggml-org revision `139730111990ae9f6dee8c4660d15a3b7a127c95`. The publisher reports about 21.9 GB resident for Q4_K_M with llama.cpp's lazy n-gram table reads. Antfly memory use and 16 GiB Spiderbeetle admission require measurement. [Conversion and precision details](https://huggingface.co/ggml-org/Qwen4-35B-A3B-GGUF/blob/139730111990ae9f6dee8c4660d15a3b7a127c95/README.md)

| File | Bytes | Published SHA-256 |
|---|---:|---|
| BF16 GGUF quantization source | 111,092,612,832 | `6d6bad5e4c8287cef7d90342aa75720cd4eb25ea7c6c3e8a5d906d3cec9ddcbc` |
| Q4_K_M GGUF | 36,007,915,136 | `064e8f1ca0dd253ca8e6ee0120824aec43c005163654e69f7f770bf640197dea` |
| BF16 vision projector | 902,822,368 | `1beaf1fe78ba5a6adfbcf3dd58e40997562f015bb1c126253d55fd11f4d186ab` |

Both the 111,092,612,832-byte BF16 decoder and the 902,822,368-byte vision projector downloaded on Glowworm matched the published SHA-256 digests above.

The custom Q4_0 target uses the pinned BF16 source, Q4_0 routed expert matrices, Q5_0 n-gram embeddings and high-precision hyper-connection, SSM gate and PLE convolution tensors. The recipe verifies the input digest, checks output tensor types and computes an output SHA-256 before publication. Use the quantizer and gguf-py from llama.cpp commit `74e7f44650e264c311e777cd894e24f9847dc050`. The custom artifact awaits conversion and numerical qualification. [Recipe](prepare_q4_0.py) · [Qwen4-capable llama.cpp revision](https://github.com/ggml-org/llama.cpp/commit/74e7f44650e264c311e777cd894e24f9847dc050)

## End-to-end performance

All native Qwen4 performance cells are open. Compare the same decoder file and, for visual inputs, the same projector on both engines. Record greedy output correctness, identical expanded prompt IDs, frame count and timestamps alongside timing. Run text prefill at 29, 870 and 3,750 input tokens and generation at 16, 128 and 512 output tokens. Include invoice and chart questions and forward/reverse video clips. Record prefill, first visible text, sustained decode, total latency and peak memory separately for Glowworm CUDA, each admitted Metal placement and Tailscale multi-Mac. Disable speculative MTP on both engines for the initial comparison. Report memory admission failures as placement results.
