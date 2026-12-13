# NVIDIA Sortformer: reference outputs and GGUF export

NeMo tooling for the streaming Sortformer diarizers Antfly runs
(`nvidia/diar_streaming_sortformer_4spk-v2` and `-v2.1`). Install with
`uv sync`. The offline `diar_sortformer_4spk-v1` normalizes its features over
the whole recording, which streaming analysis cannot, so Antfly does not run
it.

**Export to GGUF.** NVIDIA publishes a GGUF only for v2. `export_gguf.py`
writes the same layout for any `.nemo` checkpoint: NeMo tensor names, the
configuration as `sortformer.*` metadata, Q8_0 linear weights, F16
convolution kernels and F32 everything else.

```bash
uv run export_gguf.py diar_streaming_sortformer_4spk-v2.1.nemo \
    ~/.antfly/inference/models/nvidia/diar_streaming_sortformer_4spk-v2.1/model.q8_0.gguf
```

`--compare ours.gguf nvidia.gguf` checks an export against NVIDIA's;
`--f32` keeps every tensor in F32 for exact comparisons.
Exporting v2 matches NVIDIA's file in every tensor and metadata key; only the
sinusoidal position table, which no reader uses, rounds differently.

**Reference outputs.** `reference.py <model.nemo> <out_dir>` writes NeMo's
features, embeddings, one full-sequence step and the streaming speaker
probabilities of each latency profile for two test clips, twice: as NeMo runs
it, and with each chunk's embeddings taken from the whole recording. NeMo
pre-encodes each chunk's features alone, so embeddings near chunk edges see
zero padding; Antfly's are exact and match the second run to rounding
(`--f32` exports agree to 1e-5). The native test compares against both:

```bash
ANTFLY_SORTFORMER_MODEL_DIR=<dir with the .gguf> ANTFLY_SORTFORMER_REFERENCE_DIR=<out_dir> \
    zig-out/bin/antfly-inference-tests "sortformer matches the NeMo reference"
```
