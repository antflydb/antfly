# Gemma 4 text and video on GB10

The native server and vLLM 0.29.0 ran one request at a time on the same NVIDIA GB10, SM 12.1, driver 580.178.04. Both engines used the same Google QAT Q4_0 decoder file for each model, F16 KV, identical integer prompt IDs and 64 greedy output tokens. Results below are medians of three requests after one warm-up. Prefix caching was disabled. Native times come from the server's internal prefill and decode phases. vLLM times span scheduling to first token, then first to last token. Decode throughput counts 63 steps. vLLM used its F16 GGUF route with the model's HF configuration. Its loader reported skipping the unmapped `rope_freqs.weight` tensor on all three models. Native read the GGUF RoPE metadata and used its own projection arithmetic. These are engine timings. Loading, HTTP latency and media preparation have separate measurements.

| Model and setting | Input tokens | Native prefill ms | vLLM prefill ms | Native decode tok/s | vLLM decode tok/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| E2B default | 433 | 38 | 250 | 102.9 | 116.6 |
| E2B explicit F16 Flash | 433 | 31 | 250 | 102.9 | 116.6 |
| E4B default | 433 | 85 | 829 | 58.1 | 62.5 |
| E4B dedicated GB10 profile | 433 | 91 | 829 | 65.1 | 62.5 |
| 26B-A4B resident, default | 437 | 669 | 414 | 59.7 | 69.2 |
| 26B-A4B dedicated short text profile | 437 | 324 | 414 | 76.7 | 69.2 |

An independent rerun with the checked-in vLLM runner measured 788 ms and 64.5 tok/s for E4B. The E4B decode margin is narrow. Default A4B matched all 64 vLLM output IDs on this prompt. Default E2B and E4B first diverged from vLLM at output tokens 32 and 25. Each engine repeated its own continuation within each configuration. The trial CSV includes the warm-up at iteration zero, phase timings, prompt digest and a response digest for every request. Native response digests cover UTF-8 text and vLLM digests cover little-endian output IDs. [Per-request phase measurements](gemma4-gb10-text-phases-20261209.csv)

- **E2B.** Setting `ANTFLY_INFERENCE_CUDA_GQA_PREFILL_PROFILE=required-flash-f16-sm89` admits the existing generated F16 Flash kernel for the GB10 single-KV-head plan at shorter lengths. The automatic short path uses MMA. The first 62 output IDs matched between these paths. Three alternating fresh-process trials per arm measured 333 → 287 ms text prefill and 58 → 50 ms prefill on the synthetic speech WebM. All six speech transcripts had identical IDs. The Flash selection is opt-in. Persistent graph replay with a 1,024-token capacity measured 100.8 decode tok/s. Adding the generated quantized FFN settings measured 78.8 tok/s. Asynchronous token readback with a 512-position graph reached 105.5 tok/s on the same response. Adding split attention and screening the generated Q6 output head and E2B FFN did not close the gap. Six additional tile and projection settings measured 100.8–104.8 tok/s.
- **E4B.** The dedicated profile is `gemma4_e4b_qat_gb10.env`. Its 2,048-token graph capacity covered this request. The first 24 native output IDs matched the default. In fresh processes the median prefill was 297 ms by default and 109 ms with the profile.
- **26B-A4B.** The baseline used a 16 GiB resident expert budget. `gemma4_a4b_qat_gb10.env` with a 1,024-token graph capacity measured 675 ms and 66.2 tok/s. The CUDA settings in `benchmark_a4b_media.LONG_VIDEO_CUDA_ENV` with that capacity measured 526 ms and 65.4 tok/s. A 32 GiB resident preload with those settings measured 503 ms and 67.2 tok/s. Setting `ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES=both` on that preload measured 469 ms and 67.1 tok/s and changed the continuation. The short text profile uses a 512-position graph, a 64-row minimum for cuBLAS Q4 prefill and the qualified text chunk selector. With unpacked weights it measured 354 ms and 68.6 tok/s. With both expert projections packed it measured 326 ms and 68.5 tok/s. Replacing serial score prework with 32-position split attention brought this to 324 ms and 76.7 tok/s. All three short text settings reproduced the default native response. Source `gemma4_a4b_qat_gb10.env` followed by `gemma4_a4b_qat_gb10_short_text.env` for the packed result. Restarting the server with the checked-in environment files reproduced the response and measured 326 ms and 76.3 tok/s. The server executed 256 and 181 rows in that request.

A second run repeated the same prompt sentence 128 times and retained 64 outputs. vLLM used a 2,048-position context. The native A4B profile used a 2,048-position graph for this run. It outperformed vLLM on both phases at both measured prompt lengths. E2B decode remained below the reference.

| Model and setting | Input tokens | Native prefill ms | vLLM prefill ms | Native decode tok/s | vLLM decode tok/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| E2B explicit F16 Flash | 1,681 | 92 | 824 | 104.7 | 118.6 |
| E4B dedicated GB10 profile | 1,681 | 257 | 2,845 | 67.7 | 64.5 |
| 26B-A4B packed, split attention | 1,685 | 1,053 | 1,359 | 72.7 | 68.6 |

## Video and transcription

E2B and E4B returned every word of “The quick brown fox jumps over the lazy dog” from a gray four-frame H.264/AAC MP4 and VP8/Opus WebM. A silent WebM with the same frames produced a no-audio response. The static pictures supply no transcript cues. The Google 26B-A4B QAT checkpoint has a visual projector and no audio tower. It described the static gray video for all three inputs. On the final HTTP path it also identified the first and last frame colors correctly in a red-to-blue MP4 and a blue-to-red WebM with the instruction sent before the video.

The HTTP generation endpoint also received the first four utterances of the pinned LibriSpeech dummy clean validation shard as inline video. Each utterance was encoded with black frames and its original speech as H.264/AAC MP4 and VP8/Opus WebM. The four utterances total 33.055 seconds and 83 reference words from one speaker. Normalization uses the existing transcription scorer. Counts include substitutions, insertions and deletions.

| Model | MP4 word errors | WebM word errors | WER for each encoding |
| --- | ---: | ---: | ---: |
| E2B | 4 / 83 | 4 / 83 | 4.8% |
| E4B | 5 / 83 | 5 / 83 | 6.0% |

An extended HTTP run used the first 16 utterances, 156.08 seconds and 361 reference words from the same speaker. The longest clip was 29.4 seconds. Both models had portable vision batch reuse enabled. E2B also used the explicit F16 Flash prefill route. Each of the 64 requests completed. [Per-utterance word errors and request timings](gemma4-gb10-video-wer-20261209.csv) Separately, a synthetic H.264/ALAC MP4 and a VP8/Vorbis WebM both yielded the full expected sentence on each model.

| Model | H.264/AAC errors and WER | VP8/Opus errors and WER |
| --- | ---: | ---: |
| E2B | 28 / 361 (7.8%) | 29 / 361 (8.0%) |
| E4B | 29 / 361 (8.0%) | 28 / 361 (7.8%) |

The final HTTP parser preserves the position of the video inside the user's content array. Repeating the 16-clip run with the instruction before the video gave E2B 29/361 (8.0%) for MP4 and 28/361 (7.8%) for WebM. E4B had 28/361 (7.8%) and 26/361 (7.2%). Both endpoints accepted H.264/ALAC, VP8/Vorbis and silent WebM, and returned HTTP 400 for truncated WebM. The per-utterance CSV records the order actually rendered in each run.

Dropping the first utterance from each encoding leaves the same 150.225 seconds of speech per model and container. E2B served those 15 MP4 requests in 6.63 s and the 15 WebM requests in 7.01 s. E4B took 11.43 s and 11.70 s. These are serial HTTP round-trip times including frame and audio preparation, decoder prefill and naturally stopped transcripts. The clips contain static black frames. Changing scenes can require more projection work.

All three models completed CUDA generation on HEVC Main MP4, 10-bit AV1 MP4, VP9 WebM, MJPEG MOV and H.264 MPEG-TS fixtures. Each rejected the HEVC 4:2:2 MP4 fixture. On E2B and E4B the rebuilt HTTP server returned 400 `INVALID_VIDEO` for a truncated WebM header. A mixed batch returned that error on the corrupt item and transcribed the valid sibling. The codec matrix checks loading, decoding, projection and generation. Corpus word error rates cover AAC and Opus. The ALAC and Vorbis checks cover the synthetic sentence.

Media preparation dominated the short speech workload. A fresh E4B run on the four-frame Opus clip took 3.70 s to prepare media and 90 ms for decoder prefill. For portable decode, `ANTFLY_INFERENCE_CUDA_VIDEO_REUSE_BATCH=1` also permits reuse when consecutive prepared frame batches match pixel-for-pixel and in geometry. The device copies the projected rows into every required position. On two 16-frame VP8 clips, the E2B projector produced 1,024 rows of width 1,536 in both modes. The per-frame counts, timestamps and SHA-256 over every F32 value matched.

| Clip | Vision batches off → on | Median media preparation ms off → on | Complete embedding SHA-256 |
| --- | ---: | ---: | --- |
| Repeated frames | 4 → 2 | 1,427 → 1,265 | `7d1b768ce5b377b3ba33825de3be81ba96a4c0f8af78ba00cb8593d88f83d74d` |
| Color change halfway | 4 → 3 | 1,515 → 1,461 | `06430f707a33fd4e16c04ea6d4594eae42aecbf3a3b77f0c195ef3c279d2e47b` |

Each time column includes three fresh processes per arm, toggled in order 0, 1, 1, 0, 0, 1. Output token IDs matched every time for each clip. The diagnostic reproduces the hashes with the test named `portable video CUDA projection qualifies complete output rows`, setting `ANTFLY_GEMMA4_VIDEO_TEST_PROJECTOR` and `ANTFLY_GEMMA4_VIDEO_TEST_CLIP` to the projector and clip paths.

## Reproduction

Use the pinned Linux benchmark toolchain from the repo root policy and a ReleaseFast standalone CUDA build. The native text prompt was constructed with the following Python expression.

```python
prompt = "A compiler tracks each variable from its definition to its final use. " * 32 + " Explain how the compiler allocates registers."
```

Capture the native input with `antfly-inference-dev generate "$MODEL_DIR" "$PROMPT" --backend cuda --mode eager --disable-thinking --cache-dtype f16 --temperature 0 --max-tokens 64 --ignore-eos --print-prompt-token-ids`. For native warm measurements, start `antfly-inference-dev run` with `TERMITE_SERVER_GENERATE_TIMING=1` and POST that user message four times to `/ai/v1/generate`. Use `backend=cuda`, `max_tokens=64`, `temperature=0`, `ignore_eos=true`, `cache_dtype=f16`, `prompt_cache=false` and `chat_template_kwargs.enable_thinking=false`. Collect `generate_timing_ms` records and check the prompt and completion counts. The short A4B run used an inference preload with `kind=generator`, `backend=cuda`, `residency_mode=resident` and `memory_budget_mb=32768`. The server had 57,344 MiB backend and 92,160 MiB combined budgets, with `max_idle_prefill_chunk_size=1024` and `max_step_query_tokens=1024`.

From the Gemma 4 scripts directory, run the following with vLLM and its GGUF plugin installed. Keep the reference decoder in a directory by itself because the plugin discovers adjacent projector files. Supply the matching model's tokenizer and HF configuration. Dense references used GPU memory utilization 0.16 and the MoE reference used 0.28, each with context 1,024.

```sh
python benchmark_vllm_prefill.py --gguf "$DECODER" --metadata "$HF_CONFIG_DIR" \
  --native-log "$NATIVE_LOG" --gpu-memory-utilization 0.16 --output vllm.json
```

| Google QAT decoder | GGUF SHA-256 | HF config and tokenizer revision |
| --- | --- | --- |
| E2B | `fa401b55b07ee70a54c6dae3903c783a6e65064312529ea57175cb5f8dec6634` | `unsloth/gemma-4-E2B-it@d36bdd3855c82a6a1a23f7c459b749f5724ae75d` |
| E4B | `676c35070db6dbe52f93e9c864ee0fba4eddea94b9c875d9cb10daff453fbaee` | `unsloth/gemma-4-E4B-it@4e22d7e59e078e63a14f351efdc5232ed366b621` |
| 26B-A4B | `3eca3b8f6d7baf218a7dd6bba5fb59a56ee25fe2d567b6f5f589b4f697eca51d` | `unsloth/gemma-4-26B-A4B-it@60941ad6341d0b7af91277ff25c4175f08b56819` |

The video scorer takes the same SHA-256-verified parquet receipt as `qualify_transcription.py`. The measured shard is `hf-internal-testing/librispeech_asr_dummy`, revision `5be91486e11a2d616f4ec5db8d3fd248585ac07a`, SHA-256 `4e69a06fa5edc90921e5e7e39a7084881f8b3ed9c805c574f4f39c6fde27c603`. It needs PyAV with libx264 and libvpx, NumPy and PyArrow. Point it at a CUDA server with an E2B or E4B generator and its matching audio-vision projector.

```sh
python qualify_video_transcription.py --base-url "$BASE_URL" --model "$MODEL_ID" \
  --corpus-source "$CORPUS_RECEIPT" --limit 16 --check-errors --output video-wer.json
```

The text comparison covers two prompt lengths at single-request concurrency on GB10. Concurrent service, other accelerators, vLLM multimodal latency and long-recording ASR accuracy need separate qualification. Standard E2B/E4B audio inputs cover up to 30 seconds each. Longer transcription uses windowed ASR or bounded clips.
